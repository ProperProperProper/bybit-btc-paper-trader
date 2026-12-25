//! Production paper adapter for staged `AlternativeGridParams` strategies.
//!
//! The adapter deliberately delegates candle interpretation to the exact
//! replay used by JEPA/staged research.  This prevents a second, subtly
//! different signal implementation in the paper loop.  Only completed 35m
//! candles are accepted; a result observed at candle `n` is exposed for the
//! next candle (`n + 1`).  The returned fills are paper fills and must be
//! submitted through the existing paper-only order boundary.

use crate::alternative_grid::{
    AlternativeGridEvent, AlternativeGridOpenPosition, AlternativeGridParams, GridConstruction,
    GridExitFamily, run_alternative_grid_event_stream_range_incremental,
};
use crate::exits::scale_tp_value;
use crate::model::Trade;
use tr_core::Bar;
use tr_data::PRODUCTION_STRATEGY_INTERVAL_MINUTES;

/// Returns a copy of `params` with all Take-Profit / profit-target thresholds
/// scaled to 70% (`TP_EXECUTION_SCALE`) for paper/live execution.
///
/// The original `params` is never mutated, so repeated reloads or evaluations
/// never compound the 0.70 multiplier.
pub fn scale_alternative_grid_tp(params: &AlternativeGridParams) -> AlternativeGridParams {
    let mut scaled = params.clone();
    scaled.construction = match scaled.construction {
        GridConstruction::Percentage { spacing_pct } => GridConstruction::Percentage {
            spacing_pct: scale_tp_value(spacing_pct),
        },
        GridConstruction::AtrSpaced {
            atr_period,
            multiplier,
        } => GridConstruction::AtrSpaced {
            atr_period,
            multiplier: scale_tp_value(multiplier),
        },
        GridConstruction::VolatilityAdaptive {
            atr_period,
            baseline_period,
            base_spacing_pct,
            min_factor,
            max_factor,
        } => GridConstruction::VolatilityAdaptive {
            atr_period,
            baseline_period,
            base_spacing_pct: scale_tp_value(base_spacing_pct),
            min_factor,
            max_factor,
        },
    };
    scaled.exits = scaled
        .exits
        .into_iter()
        .map(|exit| match exit {
            GridExitFamily::CrossDownFull { min_profit_pct } => GridExitFamily::CrossDownFull {
                min_profit_pct: scale_tp_value(min_profit_pct),
            },
            GridExitFamily::TimedProfit {
                max_hold_bars,
                min_profit_pct,
            } => GridExitFamily::TimedProfit {
                max_hold_bars,
                min_profit_pct: scale_tp_value(min_profit_pct),
            },
            GridExitFamily::Ratchet {
                activation_pct,
                step,
                offset,
                atr_period,
                mode,
                cross_down_override,
            } => GridExitFamily::Ratchet {
                activation_pct: scale_tp_value(activation_pct),
                step,
                offset,
                atr_period,
                mode,
                cross_down_override,
            },
            GridExitFamily::SmartBreakeven {
                atr_period,
                arm_atr_multiple,
                lock_atr_multiple,
            } => GridExitFamily::SmartBreakeven {
                atr_period,
                arm_atr_multiple: scale_tp_value(arm_atr_multiple),
                lock_atr_multiple,
            },
            other => other,
        })
        .collect();
    scaled
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlternativePaperAction {
    Wait,
    SubmitNextCandle,
}

#[derive(Debug, Clone)]
pub struct AlternativePaperAdapter {
    params: AlternativeGridParams,
    capital: f64,
    allocation: f64,
    slippage_bps: f64,
    commission: f64,
    processed_candles: usize,
    emitted_trades: usize,
    last_completed_ts: Option<i64>,
    /// Stable replay cursor. Multiple fills can share one completed-candle
    /// timestamp, so a timestamp-only cursor would silently drop later fills
    /// after a restart or incremental update.
    last_event_cursor: (i64, usize),
}

fn validate_completed_35m_candles(candles: &[Bar]) -> Result<(), String> {
    if candles.len() < 2 || candles.windows(2).any(|w| w[1].ts <= w[0].ts) {
        return Err(
            "alternative paper adapter requires chronological completed 35m candles".into(),
        );
    }
    let Some(last) = candles.last() else {
        return Err(
            "alternative paper adapter requires chronological completed 35m candles".into(),
        );
    };
    if last.ts % (PRODUCTION_STRATEGY_INTERVAL_MINUTES as i64 * 60) != 0 {
        return Err("alternative paper adapter rejected non-35m-aligned candle".into());
    }
    Ok(())
}

impl AlternativePaperAdapter {
    pub fn new(
        params: AlternativeGridParams,
        capital: f64,
        allocation: f64,
        slippage_bps: f64,
        commission: f64,
    ) -> Result<Self, String> {
        params.validate()?;
        Ok(Self {
            params,
            capital,
            allocation,
            slippage_bps,
            commission,
            processed_candles: 0,
            emitted_trades: 0,
            last_completed_ts: None,
            last_event_cursor: (i64::MIN, usize::MAX),
        })
    }

    pub fn params(&self) -> AlternativeGridParams {
        self.params.clone()
    }
    pub fn last_completed_ts(&self) -> Option<i64> {
        self.last_completed_ts
    }
    pub fn emitted_trades(&self) -> usize {
        self.emitted_trades
    }

    /// Public transition API used by the stateful paper loop. It is the same
    /// replay primitive as staged research, including next-candle execution,
    /// fees, slippage, partial exits, and open-position state.
    pub fn on_completed_event_stream(
        &mut self,
        symbol: &str,
        candles: &[Bar],
    ) -> Result<
        (
            Vec<AlternativeGridEvent>,
            Option<AlternativeGridOpenPosition>,
        ),
        String,
    > {
        validate_completed_35m_candles(candles)?;
        let replay = run_alternative_grid_event_stream_range_incremental(
            symbol,
            PRODUCTION_STRATEGY_INTERVAL_MINUTES,
            candles,
            scale_alternative_grid_tp(&self.params),
            self.capital,
            self.allocation,
            self.slippage_bps,
            self.commission,
            1,
            candles.len(),
        )?;
        let replay_events = replay.events;
        let events: Vec<_> = replay_events
            .iter()
            .enumerate()
            .filter(|(ordinal, event)| (event.timestamp, *ordinal) > self.last_event_cursor)
            .map(|(_, event)| event.clone())
            .collect();
        if let Some((ordinal, event)) = replay_events
            .iter()
            .enumerate()
            .rfind(|(ordinal, event)| (event.timestamp, *ordinal) > self.last_event_cursor)
        {
            self.last_event_cursor = (event.timestamp, ordinal);
        }
        self.last_completed_ts = candles.last().map(|bar| bar.ts);
        Ok((
            events,
            replay
                .open_position
                .as_ref()
                .map(|position| AlternativeGridOpenPosition {
                    direction: position.direction,
                    entry_timestamp: position.entry_timestamp,
                    entry_price: position.entry_price,
                    initial_quantity: position.initial_quantity,
                    remaining_quantity: position.remaining_quantity,
                    entry_fee: position.entry_fee,
                }),
        ))
    }

    /// Evaluate exactly the same replay primitive as staged JEPA. `candles`
    /// must contain completed 35m bars only. New exits are returned only after
    /// the next candle is available, matching next-candle fills.
    pub fn on_completed_candles(
        &mut self,
        symbol: &str,
        candles: &[Bar],
    ) -> Result<(AlternativePaperAction, Vec<Trade>), String> {
        validate_completed_35m_candles(candles)?;
        if candles.len() <= self.processed_candles {
            return Ok((AlternativePaperAction::Wait, Vec::new()));
        }
        let scored_end = candles.len();
        let result = run_alternative_grid_event_stream_range_incremental(
            symbol,
            PRODUCTION_STRATEGY_INTERVAL_MINUTES,
            candles,
            scale_alternative_grid_tp(&self.params),
            self.capital,
            self.allocation,
            self.slippage_bps,
            self.commission,
            1,
            scored_end,
        )?
        .result;
        let new_trades = result
            .trades
            .into_iter()
            .skip(self.emitted_trades)
            .collect::<Vec<_>>();
        self.processed_candles = candles.len();
        self.last_completed_ts = candles.last().map(|bar| bar.ts);
        self.emitted_trades += new_trades.len();
        Ok((
            if new_trades.is_empty() {
                AlternativePaperAction::Wait
            } else {
                AlternativePaperAction::SubmitNextCandle
            },
            new_trades,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alternative_grid::run_alternative_grid_backtest;

    fn bars() -> Vec<Bar> {
        (0..80)
            .map(|i| {
                let close = 100.0 + ((i as f64) * 0.07).sin() * 2.0 + i as f64 * 0.03;
                Bar {
                    ts: i * 1800,
                    open: close,
                    high: close + 0.4,
                    low: close - 0.4,
                    close,
                    volume: 10.0,
                }
            })
            .collect()
    }

    #[test]
    fn adapter_uses_same_replay_as_staged_engine() {
        let candles = bars();
        let params = AlternativeGridParams::default();
        let expected = run_alternative_grid_backtest(
            "BTCUSDT",
            30,
            &candles,
            scale_alternative_grid_tp(&params),
            1_000.0,
            0.95,
            2.0,
            0.0006,
        )
        .unwrap();
        let expected_trades: Vec<_> = expected
            .trades
            .iter()
            .filter(|trade| trade.reason != "END_OF_DATA")
            .collect();
        let mut adapter =
            AlternativePaperAdapter::new(params.clone(), 1_000.0, 0.95, 2.0, 0.0006).unwrap();
        let (_, trades) = adapter.on_completed_candles("BTCUSDT", &candles).unwrap();
        assert_eq!(trades.len(), expected_trades.len());
        for (actual, reference) in trades.iter().zip(expected_trades) {
            assert_eq!(
                serde_json::to_value(actual).unwrap(),
                serde_json::to_value(reference).unwrap()
            );
        }
        assert_eq!(
            adapter.last_completed_ts(),
            candles.last().map(|bar| bar.ts)
        );
    }

    #[test]
    fn persisted_allocation_reproduces_legacy_sizing_with_a_different_paper_default() {
        let candles = bars();
        let legacy_json = serde_json::to_value(AlternativeGridParams {
            allocation: None,
            entries: vec![crate::alternative_grid::AlternativeEntry::EmaSlope {
                ema_period: 4,
                slope_bars: 4,
                min_slope_pct: 0.0,
            }],
            ..Default::default()
        })
        .unwrap();
        assert!(legacy_json.get("allocation").is_none());
        let legacy: AlternativeGridParams = serde_json::from_value(legacy_json).unwrap();
        let candidate = AlternativeGridParams {
            allocation: Some(0.25),
            ..legacy.clone()
        };
        let restored = serde_json::from_slice(&serde_json::to_vec(&candidate).unwrap()).unwrap();
        let events = |params, fallback| {
            AlternativePaperAdapter::new(params, 1000.0, fallback, 2.0, 0.0006)
                .unwrap()
                .on_completed_event_stream("BTCUSDT", &candles)
                .unwrap()
                .0
        };
        let expected = events(legacy.clone(), 0.25);
        assert!(!expected.is_empty());
        assert_eq!(events(restored, 0.95), expected);
        assert_ne!(events(legacy, 0.95)[0].quantity, expected[0].quantity);
    }

    #[test]
    fn adapter_does_not_fill_on_signal_only_candle() {
        let candles = bars();
        let params = AlternativeGridParams::default();
        let mut adapter =
            AlternativePaperAdapter::new(params.clone(), 1_000.0, 0.95, 2.0, 0.0006).unwrap();
        let (_, first) = adapter
            .on_completed_candles("BTCUSDT", &candles[..candles.len() - 1])
            .unwrap();
        let (_, second) = adapter.on_completed_candles("BTCUSDT", &candles).unwrap();
        assert!(
            first
                .iter()
                .all(|trade| trade.entry_time != candles.last().unwrap().ts.to_string())
        );
        let expected = run_alternative_grid_backtest(
            "BTCUSDT",
            30,
            &candles,
            scale_alternative_grid_tp(&params),
            1_000.0,
            0.95,
            2.0,
            0.0006,
        )
        .unwrap()
        .trades
        .into_iter()
        .filter(|trade| trade.reason != "END_OF_DATA")
        .count();
        assert_eq!(first.len() + second.len(), expected);
    }

    #[test]
    fn event_stream_exposes_same_transitions_and_open_state() {
        let candles = bars();
        let params = AlternativeGridParams::default();
        let replay = crate::alternative_grid::run_alternative_grid_event_stream_range_incremental(
            "BTCUSDT",
            30,
            &candles,
            scale_alternative_grid_tp(&params),
            1_000.0,
            0.95,
            2.0,
            0.0006,
            1,
            candles.len(),
        )
        .unwrap();
        let mut adapter = AlternativePaperAdapter::new(params, 1_000.0, 0.95, 2.0, 0.0006).unwrap();
        let (events, open) = adapter
            .on_completed_event_stream("BTCUSDT", &candles)
            .unwrap();
        assert_eq!(events, replay.events);
        assert_eq!(open, replay.open_position);
        assert!(
            events
                .iter()
                .all(|event| event.quantity > 0.0 && event.price > 0.0)
        );
    }

    #[test]
    fn event_stream_rejects_non_35m_aligned_candles() {
        let mut candles = Vec::new();
        for i in 0..4 {
            candles.push(Bar::new(1 + i * 1800, 100.0, 101.0, 99.0, 100.0, 1.0));
        }
        let mut adapter = AlternativePaperAdapter::new(
            AlternativeGridParams::default(),
            1_000.0,
            0.95,
            2.0,
            0.0006,
        )
        .unwrap();
        assert!(
            adapter
                .on_completed_event_stream("BTCUSDT", &candles)
                .is_err()
        );
    }

    #[test]
    fn scale_alternative_grid_tp_scales_all_tp_fields_to_70_percent_without_mutating() {
        let params = AlternativeGridParams {
            construction: GridConstruction::Percentage { spacing_pct: 0.02 },
            exits: vec![
                GridExitFamily::CrossDownFull {
                    min_profit_pct: 0.01,
                },
                GridExitFamily::TimedProfit {
                    max_hold_bars: 10,
                    min_profit_pct: 0.03,
                },
                GridExitFamily::Ratchet {
                    activation_pct: 0.05,
                    step: 0.005,
                    offset: 0.005,
                    atr_period: 14,
                    mode: crate::alternative_grid::RatchetMode::Percentage,
                    cross_down_override: crate::alternative_grid::CrossDownOverride::None,
                },
                GridExitFamily::SmartBreakeven {
                    atr_period: 14,
                    arm_atr_multiple: 2.0,
                    lock_atr_multiple: 0.5,
                },
            ],
            ..Default::default()
        };
        let scaled = scale_alternative_grid_tp(&params);
        match scaled.construction {
            GridConstruction::Percentage { spacing_pct } => {
                assert!((spacing_pct - 0.014).abs() < 1e-12);
            }
            other => panic!("unexpected construction: {other:?}"),
        }
        match scaled.exits[0] {
            GridExitFamily::CrossDownFull { min_profit_pct } => {
                assert!((min_profit_pct - 0.007).abs() < 1e-12);
            }
            other => panic!("unexpected exit[0]: {other:?}"),
        }
        match scaled.exits[1] {
            GridExitFamily::TimedProfit { min_profit_pct, .. } => {
                assert!((min_profit_pct - 0.021).abs() < 1e-12);
            }
            other => panic!("unexpected exit[1]: {other:?}"),
        }
        match scaled.exits[2] {
            GridExitFamily::Ratchet { activation_pct, .. } => {
                assert!((activation_pct - 0.035).abs() < 1e-12);
            }
            other => panic!("unexpected exit[2]: {other:?}"),
        }
        match scaled.exits[3] {
            GridExitFamily::SmartBreakeven {
                arm_atr_multiple, ..
            } => {
                assert!((arm_atr_multiple - 1.4).abs() < 1e-12);
            }
            other => panic!("unexpected exit[3]: {other:?}"),
        }
        // Original params must remain completely untouched
        match params.construction {
            GridConstruction::Percentage { spacing_pct } => {
                assert!((spacing_pct - 0.02).abs() < 1e-12);
            }
            other => panic!("unexpected original construction: {other:?}"),
        }
    }
}
