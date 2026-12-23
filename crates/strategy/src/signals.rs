use crate::model::{MarketSessionPhase, StrategyParams, StrategySignal, TradeDirection};
use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, Utc};
use tr_core::Bar;

/// Production exit blueprint constants. These are underlying-price distances;
/// leverage changes margin PnL, never the trigger prices.
pub const EXIT_ATR_PERIOD: usize = 14;
pub const EXIT_STOP_ATR: f64 = 1.5;
pub const EXIT_TARGET_ATR: f64 = 1.5;

/// Minimum underlying move required for a long TP to remain net-positive after
/// one taker fee on entry, one taker fee on exit, and modeled slippage on both
/// marketable fills. The small buffer avoids classifying a fee tie as profit.
pub fn minimum_profitable_tp_pct() -> f64 {
    (2.0 * tr_data::TAKER_FEE_RATE + 0.0004).max(0.0)
}

pub fn profitable_active_tp_pct(grid_ceiling_pct: f64) -> f64 {
    grid_ceiling_pct.max(minimum_profitable_tp_pct())
}

/// Causal ATR14 from completed bars only. The last bar in `bars` is already
/// closed when this function is called by paper and replay.
pub fn completed_atr14(bars: &[Bar]) -> Option<f64> {
    if bars.len() < EXIT_ATR_PERIOD + 1 {
        return None;
    }
    let start = bars.len() - EXIT_ATR_PERIOD;
    let mut total = 0.0;
    for i in start..bars.len() {
        let previous_close = bars[i - 1].close;
        total += (bars[i].high - bars[i].low)
            .max((bars[i].high - previous_close).abs())
            .max((bars[i].low - previous_close).abs());
    }
    let atr = total / EXIT_ATR_PERIOD as f64;
    atr.is_finite().then_some(atr).filter(|v| *v > 0.0)
}

pub fn atr_exit_distances(entry_price: f64, bars: &[Bar]) -> Option<(f64, f64)> {
    let atr = completed_atr14(bars)?;
    if entry_price <= 0.0 {
        return None;
    }
    Some((
        EXIT_STOP_ATR * atr / entry_price,
        EXIT_TARGET_ATR * atr / entry_price,
    ))
}

/// Causal exit geometry for the registered all-out bracket hypotheses.
pub fn hypothesis_exit_distances(
    entry_price: f64,
    bars: &[Bar],
    params: &StrategyParams,
) -> Option<(f64, f64)> {
    let (stop, target) = atr_exit_distances(entry_price, bars)?;
    use crate::model::ExitModel::*;
    Some(match params.exit_model {
        FixedBracket => (params.stop_loss_pct, params.take_profit_pct),
        AtrBracket => (stop, target),
    })
}

fn ema(candles: &[Bar], end: usize, period: usize) -> f64 {
    if candles.is_empty() || period == 0 {
        return 0.0;
    }
    let end = end.min(candles.len() - 1);
    let a = 2.0 / (period as f64 + 1.0);
    let mut v = candles[0].close;
    for b in candles.iter().take(end + 1).skip(1) {
        v = a * b.close + (1.0 - a) * v;
    }
    v
}

/// The registered entry vocabulary; every branch reads candles only through i.
pub fn hypothesis_entry(candles: &[Bar], i: usize, p: &StrategyParams) -> bool {
    hypothesis_entry_direction(candles, i, p, TradeDirection::Long)
}

/// Symmetric causal entry hypothesis. The short branch mirrors every long
/// comparison and uses only bars through the completed signal candle `i`.
pub fn hypothesis_entry_direction(
    candles: &[Bar],
    i: usize,
    p: &StrategyParams,
    direction: TradeDirection,
) -> bool {
    if direction == TradeDirection::Combined {
        return hypothesis_entry_direction(candles, i, p, TradeDirection::Long)
            || hypothesis_entry_direction(candles, i, p, TradeDirection::Short);
    }
    use crate::model::EntryFamily::*;
    if i >= candles.len()
        || p.donchian_lookback == 0
        || p.entry_ema_fast == 0
        || p.entry_ema_slow == 0
        || i < p.donchian_lookback.max(p.entry_ema_slow).max(20)
    {
        return false;
    }
    let prior = &candles[i - p.donchian_lookback..i];
    let breakout = match direction {
        TradeDirection::Long | TradeDirection::Combined => {
            candles[i].close
                > prior
                    .iter()
                    .map(|b| b.high)
                    .fold(f64::NEG_INFINITY, f64::max)
        }
        TradeDirection::Short => {
            candles[i].close < prior.iter().map(|b| b.low).fold(f64::INFINITY, f64::min)
        }
    };
    let avg_vol = candles[i - 20..i].iter().map(|b| b.volume).sum::<f64>() / 20.0;
    let volume = candles[i].volume > 0.0
        && avg_vol > 0.0
        && candles[i].volume >= p.volume_multiplier * p.min_rel_volume * avg_vol;
    let momentum = match direction {
        TradeDirection::Long | TradeDirection::Combined => {
            ema(candles, i, p.entry_ema_fast) > ema(candles, i, p.entry_ema_slow)
                && candles[i].close > candles[i - 1].close
        }
        TradeDirection::Short => {
            ema(candles, i, p.entry_ema_fast) < ema(candles, i, p.entry_ema_slow)
                && candles[i].close < candles[i - 1].close
        }
    };
    let volatility = (candles[i].high - candles[i].low)
        > candles[i - 20..i]
            .iter()
            .map(|b| b.high - b.low)
            .sum::<f64>()
            / 20.0;
    match p.entry_family {
        Donchian => breakout,
        EmaMomentum => momentum,
        VolatilityVolume => volatility && volume,
        DonchianEma => breakout && momentum,
        DonchianVolume => breakout && volume,
        EmaVolume => momentum && volume,
    }
}

/// Returns whether any of the supplied canonical entry families is active.
/// Families are evaluated independently against the same causal candle and
/// combined as a router signal; this does not imply multiple entries.
pub fn hypothesis_router_entry_direction(
    candles: &[Bar],
    i: usize,
    p: &StrategyParams,
    families: &[crate::model::EntryFamily],
    direction: TradeDirection,
) -> bool {
    families.iter().copied().any(|entry_family| {
        let mut family_params = p.clone();
        family_params.entry_family = entry_family;
        hypothesis_entry_direction(candles, i, &family_params, direction)
    })
}

/// Returns the winning family for one completed candle, using deterministic
/// priority when multiple hypotheses agree.  All family evaluation is still
/// delegated to `hypothesis_entry_direction`, so the router inherits its
/// completed-bar and direction semantics.
pub fn hypothesis_entry_router_direction(
    candles: &[Bar],
    i: usize,
    base: &StrategyParams,
    direction: TradeDirection,
) -> Option<crate::model::EntryFamily> {
    crate::model::FIVE_ENTRY_ROUTER_FAMILIES
        .into_iter()
        .find(|family| {
            let mut params = base.clone();
            params.entry_family = *family;
            hypothesis_entry_direction(candles, i, &params, direction)
        })
}

/// Router-backed signal evaluation for the legacy/canonical paper path.
/// Alternative JEPA replay remains a separate canonical event stream.
pub fn evaluate_router_signals(candles: &[Bar], params: &StrategyParams) -> Vec<StrategySignal> {
    let params = params.validated_for_entry();
    let lookback = params.donchian_lookback;
    if candles.len() <= lookback {
        return Vec::new();
    }
    (lookback..candles.len())
        .filter_map(|i| {
            let family = hypothesis_entry_router_direction(candles, i, &params, params.direction)?;
            let bar = candles[i];
            Some(StrategySignal {
                bar_time: bar.ts,
                open: bar.open,
                high: bar.high,
                low: bar.low,
                close: bar.close,
                buy_signal: true,
                close_signal: false,
                long_signal: matches!(params.direction, TradeDirection::Long | TradeDirection::Combined),
                short_signal: matches!(params.direction, TradeDirection::Short | TradeDirection::Combined),
                reverse_signal: false,
                exit_signal: false,
                entry_strategy: format!("ROUTER_{family:?}"),
                exit_mode: format!("{:?}", params.exit_model),
            })
        })
        .collect()
}

/// Translates any UTC timestamp to US Eastern Time (ET), accurately switching between
/// Eastern Daylight Time (EDT: UTC-4) and Eastern Standard Time (EST: UTC-5).
pub fn utc_to_us_eastern(ts: i64) -> Option<DateTime<FixedOffset>> {
    let utc_dt = DateTime::from_timestamp(ts, 0)?;
    let year = utc_dt.year();

    // In the US, DST begins second Sunday in March at 02:00 local (07:00 UTC)
    // and ends first Sunday in November at 02:00 local (06:00 UTC).
    let march_first = NaiveDate::from_ymd_opt(year, 3, 1)?.and_hms_opt(0, 0, 0)?;
    let march_first_weekday = march_first.weekday().num_days_from_sunday();
    let second_sunday_day = if march_first_weekday == 0 {
        8
    } else {
        1 + (7 - march_first_weekday) + 7
    };
    let dst_start_naive =
        NaiveDate::from_ymd_opt(year, 3, second_sunday_day)?.and_hms_opt(7, 0, 0)?;
    let dst_start = DateTime::<Utc>::from_naive_utc_and_offset(dst_start_naive, Utc).timestamp();

    let nov_first = NaiveDate::from_ymd_opt(year, 11, 1)?.and_hms_opt(0, 0, 0)?;
    let nov_first_weekday = nov_first.weekday().num_days_from_sunday();
    let first_sunday_day = if nov_first_weekday == 0 {
        1
    } else {
        1 + (7 - nov_first_weekday)
    };
    let dst_end_naive =
        NaiveDate::from_ymd_opt(year, 11, first_sunday_day)?.and_hms_opt(6, 0, 0)?;
    let dst_end = DateTime::<Utc>::from_naive_utc_and_offset(dst_end_naive, Utc).timestamp();

    let offset_seconds = if ts >= dst_start && ts < dst_end {
        -4 * 3600 // EDT (UTC-4)
    } else {
        -5 * 3600 // EST (UTC-5)
    };

    let offset = FixedOffset::east_opt(offset_seconds)?;
    Some(utc_dt.with_timezone(&offset))
}

/// Returns the current market session phase.
/// Bybit BTCUSDT perpetuals operate 24x7, so the session is always `OpenSessionActive`.
pub fn get_market_session_phase(_ts: i64) -> MarketSessionPhase {
    MarketSessionPhase::OpenSessionActive
}

/// Evaluates the canonical causal entry signals over completed candles.
///
/// Both directions come from the same causal hypothesis evaluator.
pub fn evaluate_signals(candles: &[Bar], params: &StrategyParams) -> Vec<StrategySignal> {
    let mut signals = Vec::with_capacity(candles.len());
    let params = params.validated_for_entry();
    let lookback = params.donchian_lookback;

    if candles.len() <= lookback {
        return signals;
    }

    for i in lookback..candles.len() {
        let cur_bar = &candles[i];
        let (long_signal, short_signal) = match params.direction {
            TradeDirection::Combined => (
                hypothesis_entry_direction(candles, i, &params, TradeDirection::Long),
                hypothesis_entry_direction(candles, i, &params, TradeDirection::Short),
            ),
            TradeDirection::Long => (
                hypothesis_entry_direction(candles, i, &params, TradeDirection::Long),
                false,
            ),
            TradeDirection::Short => (
                false,
                hypothesis_entry_direction(candles, i, &params, TradeDirection::Short),
            ),
        };
        // Exit signals are not generated by the entry evaluator. The canonical
        // The exit state machine owns the fixed STOP_MARKET/target bracket.
        let close_signal = false;
        let entry_signal = long_signal || short_signal;

        signals.push(StrategySignal {
            bar_time: cur_bar.ts,
            open: cur_bar.open,
            high: cur_bar.high,
            low: cur_bar.low,
            close: cur_bar.close,
            buy_signal: entry_signal,
            close_signal,
            long_signal,
            short_signal,
            reverse_signal: false,
            exit_signal: close_signal,
            entry_strategy: format!("{:?}", params.entry_family),
            exit_mode: format!("{:?}", params.exit_model),
        });
    }

    signals
}

/// Evaluates the strategy signal for the latest completed candle.
pub fn strategy_signal_latest(
    candles: &[Bar],
    params: &StrategyParams,
) -> anyhow::Result<StrategySignal> {
    let signals = evaluate_signals(candles, params);
    signals
        .into_iter()
        .last()
        .ok_or_else(|| anyhow::anyhow!("insufficient candles for breakout strategy"))
}
