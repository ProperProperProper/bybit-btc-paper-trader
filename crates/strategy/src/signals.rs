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

/// Hard uptrend detector: returns `true` when fast EMA is above slow EMA and
/// close is above slow EMA (with finiteness checks).
pub fn is_uptrend(close: f64, ema_fast: f64, ema_slow: f64) -> bool {
    close.is_finite()
        && ema_fast.is_finite()
        && ema_slow.is_finite()
        && ema_fast > ema_slow
        && close > ema_slow
}

/// Evaluates `is_uptrend` at bar index `i` given optional precomputed EMA series.
pub fn is_uptrend_at_bar(
    close: f64,
    ema_fast: Option<&[f64]>,
    ema_slow: Option<&[f64]>,
    i: usize,
) -> bool {
    let Some(ef) = ema_fast.and_then(|s| s.get(i).copied()) else {
        return false;
    };
    let Some(es) = ema_slow.and_then(|s| s.get(i).copied()) else {
        return false;
    };
    is_uptrend(close, ef, es)
}

/// Returns `true` when a JEPA/AI regime label indicates an uptrend/bullish
/// regime (case-insensitive check for `"up"` or `"bull"`).
pub fn is_jepa_uptrend(regime: &str) -> bool {
    let lower = regime.to_ascii_lowercase();
    lower.contains("up") || lower.contains("bull")
}

/// Convenience helper evaluating `is_uptrend` on the latest bar of `candles`.
pub fn bars_in_uptrend(candles: &[Bar], fast_period: usize, slow_period: usize) -> bool {
    if candles.is_empty() || fast_period == 0 || slow_period == 0 {
        return false;
    }
    let last = candles.len() - 1;
    let ema_fast = ema(candles, last, fast_period);
    let ema_slow = ema(candles, last, slow_period);
    is_uptrend(candles[last].close, ema_fast, ema_slow)
}

/// Hard downtrend detector: returns `true` when fast EMA is below slow EMA and
/// close is below slow EMA (with finiteness checks).
pub fn is_downtrend(close: f64, ema_fast: f64, ema_slow: f64) -> bool {
    close.is_finite()
        && ema_fast.is_finite()
        && ema_slow.is_finite()
        && ema_fast < ema_slow
        && close < ema_slow
}

/// Evaluates `is_downtrend` at bar index `i` given optional precomputed EMA series.
pub fn is_downtrend_at_bar(
    close: f64,
    ema_fast: Option<&[f64]>,
    ema_slow: Option<&[f64]>,
    i: usize,
) -> bool {
    let Some(ef) = ema_fast.and_then(|s| s.get(i).copied()) else {
        return false;
    };
    let Some(es) = ema_slow.and_then(|s| s.get(i).copied()) else {
        return false;
    };
    is_downtrend(close, ef, es)
}

/// Returns `true` when a JEPA/AI regime label indicates a downtrend/bearish
/// regime (case-insensitive check for `"down"` or `"bear"`).
pub fn is_jepa_downtrend(regime: &str) -> bool {
    let lower = regime.to_ascii_lowercase();
    lower.contains("down") || lower.contains("bear")
}

/// Convenience helper evaluating `is_downtrend` on the latest bar of `candles`.
pub fn bars_in_downtrend(candles: &[Bar], fast_period: usize, slow_period: usize) -> bool {
    if candles.is_empty() || fast_period == 0 || slow_period == 0 {
        return false;
    }
    let last = candles.len() - 1;
    let ema_fast = ema(candles, last, fast_period);
    let ema_slow = ema(candles, last, slow_period);
    is_downtrend(candles[last].close, ema_fast, ema_slow)
}

/// Rolling causal window for adaptive candle conviction percentiles.
pub const CONVICTION_WINDOW: usize = 48;
/// Base causal quantile below which a candle is classified as weak (30th percentile
/// of its own rolling 48-bar distribution), dynamically shifted by JEPA regime.
pub const BASE_WEAK_QUANTILE: f64 = 0.30;

/// Adaptive, distribution-normalized candle conviction assessment (strictly causal).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CandleConvictionAssessment {
    pub score: f64,
    pub adaptive_floor: f64,
    pub is_weak: bool,
    pub body_ratio: f64,
    pub clv_strength: f64,
    pub range_atr: f64,
    pub rel_volume: f64,
}

fn causal_percentile_rank(value: f64, history: &[f64]) -> f64 {
    if history.is_empty() {
        return 0.5;
    }
    let mut less = 0usize;
    let mut equal = 0usize;
    for &x in history {
        if x < value {
            less += 1;
        } else if (x - value).abs() <= 1e-12 {
            equal += 1;
        }
    }
    (less as f64 + 0.5 * equal as f64) / history.len() as f64
}

fn raw_candle_microstructure(candles: &[Bar], i: usize) -> (f64, f64, f64, f64) {
    let Some(bar) = candles.get(i) else {
        return (0.0, 0.0, 0.0, 0.0);
    };
    if !(bar.open.is_finite()
        && bar.high.is_finite()
        && bar.low.is_finite()
        && bar.close.is_finite())
    {
        return (0.0, 0.0, 0.0, 0.0);
    }
    let range = (bar.high - bar.low).max(0.0);
    if !range.is_finite() || range <= 1e-12 {
        return (0.0, 0.0, 0.0, 0.0);
    }
    let body = (bar.close - bar.open).abs();
    let body_ratio = if body.is_finite() {
        (body / range).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let clv_strength = (2.0 * (bar.close - bar.low) / range - 1.0)
        .abs()
        .clamp(0.0, 1.0);

    let atr_start = i.saturating_sub(14);
    let atr_len = i.saturating_sub(atr_start);
    let range_atr = if atr_len >= 5 {
        let tr_sum: f64 = (atr_start..i)
            .map(|k| {
                let prev_c = if k > 0 { candles[k - 1].close } else { candles[k].open };
                (candles[k].high - candles[k].low)
                    .max((candles[k].high - prev_c).abs())
                    .max((candles[k].low - prev_c).abs())
            })
            .sum();
        let prior_atr = tr_sum / atr_len as f64;
        if prior_atr > 1e-12 {
            range / prior_atr
        } else {
            1.0
        }
    } else {
        1.0
    };

    let vol_start = i.saturating_sub(20);
    let vol_len = i.saturating_sub(vol_start);
    let rel_volume = if vol_len >= 5 {
        let vol_sum: f64 = candles[vol_start..i]
            .iter()
            .map(|b| b.volume.max(0.0))
            .sum();
        let avg_vol = vol_sum / vol_len as f64;
        if avg_vol > 1e-12 {
            bar.volume.max(0.0) / avg_vol
        } else {
            1.0
        }
    } else {
        1.0
    };

    (body_ratio, clv_strength, range_atr, rel_volume)
}

/// Evaluates candle conviction at bar `i` using rolling causal percentile ranks
/// over `[i - CONVICTION_WINDOW, i)` and an adaptive quantile floor shifted by
/// `regime_tightening` (positive in chop/anomaly, negative in clean trend).
pub fn assess_candle_conviction(
    candles: &[Bar],
    i: usize,
    regime_tightening: f64,
) -> CandleConvictionAssessment {
    let Some(bar) = candles.get(i) else {
        return CandleConvictionAssessment {
            score: 0.0,
            adaptive_floor: BASE_WEAK_QUANTILE,
            is_weak: true,
            body_ratio: 0.0,
            clv_strength: 0.0,
            range_atr: 0.0,
            rel_volume: 0.0,
        };
    };
    if !(bar.open.is_finite()
        && bar.high.is_finite()
        && bar.low.is_finite()
        && bar.close.is_finite())
    {
        return CandleConvictionAssessment {
            score: 0.0,
            adaptive_floor: BASE_WEAK_QUANTILE,
            is_weak: true,
            body_ratio: 0.0,
            clv_strength: 0.0,
            range_atr: 0.0,
            rel_volume: 0.0,
        };
    }
    let regime_tightening = if regime_tightening.is_finite() {
        regime_tightening
    } else {
        0.0
    };
    let range = bar.high - bar.low;
    if !range.is_finite() || range <= 1e-12 {
        return CandleConvictionAssessment {
            score: 0.0,
            adaptive_floor: BASE_WEAK_QUANTILE,
            is_weak: true,
            body_ratio: 0.0,
            clv_strength: 0.0,
            range_atr: 0.0,
            rel_volume: 0.0,
        };
    }

    let start = i.saturating_sub(CONVICTION_WINDOW);
    let hist_len = i.saturating_sub(start);
    let mut br_hist = Vec::with_capacity(hist_len);
    let mut clv_hist = Vec::with_capacity(hist_len);
    let mut ratr_hist = Vec::with_capacity(hist_len);
    let mut rvol_hist = Vec::with_capacity(hist_len);

    for k in start..i {
        let (br, clv, ratr, rvol) = raw_candle_microstructure(candles, k);
        br_hist.push(br);
        clv_hist.push(clv);
        ratr_hist.push(ratr);
        rvol_hist.push(rvol);
    }

    let (body_ratio, clv_strength, range_atr, rel_volume) = raw_candle_microstructure(candles, i);
    let p_br = causal_percentile_rank(body_ratio, &br_hist);
    let p_clv = causal_percentile_rank(clv_strength, &clv_hist);
    let p_ratr = causal_percentile_rank(range_atr, &ratr_hist);
    let p_rvol = causal_percentile_rank(rel_volume, &rvol_hist);
    let score = (0.35 * p_br + 0.15 * p_clv + 0.25 * p_ratr + 0.25 * p_rvol).clamp(0.0, 1.0);

    let quantile = (BASE_WEAK_QUANTILE + regime_tightening).clamp(0.15, 0.55);
    let adaptive_floor = if hist_len >= 12 {
        let mut hist_scores = Vec::with_capacity(hist_len);
        for idx in 0..hist_len {
            let s = 0.35 * causal_percentile_rank(br_hist[idx], &br_hist)
                + 0.15 * causal_percentile_rank(clv_hist[idx], &clv_hist)
                + 0.25 * causal_percentile_rank(ratr_hist[idx], &ratr_hist)
                + 0.25 * causal_percentile_rank(rvol_hist[idx], &rvol_hist);
            hist_scores.push(s);
        }
        hist_scores.sort_by(|a, b| a.total_cmp(b));
        let q_idx = ((quantile * hist_scores.len() as f64) as usize)
            .min(hist_scores.len().saturating_sub(1));
        hist_scores[q_idx].min(0.48)
    } else {
        quantile
    };

    let is_weak = score + 1e-9 < adaptive_floor;
    CandleConvictionAssessment {
        score,
        adaptive_floor,
        is_weak,
        body_ratio,
        clv_strength,
        range_atr,
        rel_volume,
    }
}

/// Returns `true` when bar `i` is a weak candle relative to its rolling causal
/// microstructure distribution and should NOT trigger a new LONG or SHORT entry.
pub fn is_weak_candle(candles: &[Bar], i: usize) -> bool {
    assess_candle_conviction(candles, i, 0.0).is_weak
}

/// Returns `true` when the latest completed candle is weak.
pub fn latest_candle_is_weak(candles: &[Bar]) -> bool {
    candles
        .len()
        .checked_sub(1)
        .is_none_or(|last| is_weak_candle(candles, last))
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
    // Hard NO-WEAK-CANDLE gate: never enter on doji, tiny-range, or dead-volume candles.
    if is_weak_candle(candles, i) {
        return false;
    }
    // Hard NO-SHORT-IN-UPTREND gate: never allow SHORT entries in an uptrend.
    if direction == TradeDirection::Short
        && is_uptrend(
            candles[i].close,
            ema(candles, i, p.entry_ema_fast),
            ema(candles, i, p.entry_ema_slow),
        )
    {
        return false;
    }
    // Hard NO-LONG-IN-DOWNTREND gate: never allow LONG entries in a downtrend.
    if direction == TradeDirection::Long
        && is_downtrend(
            candles[i].close,
            ema(candles, i, p.entry_ema_fast),
            ema(candles, i, p.entry_ema_slow),
        )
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
            let ema_fast_val = ema(candles, i, params.entry_ema_fast);
            let ema_slow_val = ema(candles, i, params.entry_ema_slow);
            let uptrend = is_uptrend(bar.close, ema_fast_val, ema_slow_val);
            let downtrend = is_downtrend(bar.close, ema_fast_val, ema_slow_val);
            let long_signal = !downtrend
                && matches!(params.direction, TradeDirection::Long | TradeDirection::Combined);
            let short_signal = !uptrend
                && matches!(
                    params.direction,
                    TradeDirection::Short | TradeDirection::Combined
                );
            if !long_signal && !short_signal {
                return None;
            }
            Some(StrategySignal {
                bar_time: bar.ts,
                open: bar.open,
                high: bar.high,
                low: bar.low,
                close: bar.close,
                buy_signal: true,
                close_signal: false,
                long_signal,
                short_signal,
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

#[cfg(test)]
mod uptrend_gate_tests {
    use super::*;
    use crate::model::EntryFamily;

    fn make_bar(ts: i64, open: f64, high: f64, low: f64, close: f64, volume: f64) -> Bar {
        Bar {
            ts,
            open,
            high,
            low,
            close,
            volume,
        }
    }

    #[test]
    fn is_uptrend_and_jepa_helpers() {
        assert!(is_uptrend(105.0, 102.0, 100.0));
        assert!(!is_uptrend(99.0, 102.0, 100.0)); // close <= ema_slow
        assert!(!is_uptrend(105.0, 99.0, 100.0)); // ema_fast <= ema_slow
        assert!(!is_uptrend(f64::NAN, 102.0, 100.0));
        assert!(!is_uptrend(105.0, f64::INFINITY, 100.0));

        assert!(is_jepa_uptrend("Trending-Up"));
        assert!(is_jepa_uptrend("Bullish"));
        assert!(is_jepa_uptrend("strong_uptrend"));
        assert!(!is_jepa_uptrend("Trending-Down"));
        assert!(!is_jepa_uptrend("Ranging"));
        assert!(!is_jepa_uptrend("Bearish"));
    }

    #[test]
    fn short_blocked_in_uptrend_while_long_and_downtrend_short_work() {
        // Build 35 rising bars (clear uptrend: ema_fast > ema_slow && close > ema_slow)
        // followed by a shallow pullback that breaks the 3-bar Donchian low while
        // still above ema_slow.
        let mut up_bars = Vec::new();
        for i in 0..35 {
            let p = 100.0 + i as f64 * 2.0;
            up_bars.push(make_bar(i * 300, p - 0.5, p + 1.0, p - 0.5, p, 100.0));
        }
        // Last bar dips below prior 3-bar low (~163.5) to 160.0, still well above slow EMA (~145)
        up_bars.push(make_bar(35 * 300, 168.0, 168.0, 159.0, 160.0, 200.0));

        let mut p = StrategyParams::default();
        p.entry_family = EntryFamily::Donchian;
        p.donchian_lookback = 3;
        p.entry_ema_fast = 5;
        p.entry_ema_slow = 20;
        p.direction = TradeDirection::Combined;

        let last = up_bars.len() - 1;
        assert!(bars_in_uptrend(&up_bars, p.entry_ema_fast, p.entry_ema_slow));
        // Even though close < prior 3-bar low, SHORT MUST be blocked in uptrend!
        assert!(!hypothesis_entry_direction(
            &up_bars,
            last,
            &p,
            TradeDirection::Short
        ));
        // LONG breakout on bar 34 (rising bar) MUST still work in uptrend!
        assert!(hypothesis_entry_direction(
            &up_bars,
            34,
            &p,
            TradeDirection::Long
        ));

        // Build 35 falling bars (clear downtrend: ema_fast < ema_slow && close < ema_slow)
        let mut down_bars = Vec::new();
        for i in 0..35 {
            let p_val = 200.0 - i as f64 * 2.0;
            down_bars.push(make_bar(
                i * 300,
                p_val + 0.5,
                p_val + 0.5,
                p_val - 1.0,
                p_val,
                100.0,
            ));
        }
        let d_last = down_bars.len() - 1;
        assert!(!bars_in_uptrend(
            &down_bars,
            p.entry_ema_fast,
            p.entry_ema_slow
        ));
        // SHORT breakout in downtrend MUST work!
        assert!(hypothesis_entry_direction(
            &down_bars,
            d_last,
            &p,
            TradeDirection::Short
        ));
    }

    #[test]
    fn is_downtrend_and_jepa_helpers() {
        assert!(is_downtrend(95.0, 98.0, 100.0));
        assert!(!is_downtrend(101.0, 98.0, 100.0)); // close >= ema_slow
        assert!(!is_downtrend(95.0, 101.0, 100.0)); // ema_fast >= ema_slow
        assert!(!is_downtrend(f64::NAN, 98.0, 100.0));
        assert!(!is_downtrend(95.0, f64::NEG_INFINITY, 100.0));

        assert!(is_jepa_downtrend("Trending-Down"));
        assert!(is_jepa_downtrend("Bearish"));
        assert!(is_jepa_downtrend("strong_downtrend"));
        assert!(!is_jepa_downtrend("Trending-Up"));
        assert!(!is_jepa_downtrend("Ranging"));
        assert!(!is_jepa_downtrend("Bullish"));
    }

    #[test]
    fn long_blocked_in_downtrend_while_short_and_uptrend_long_work() {
        // Build 35 falling bars (clear downtrend: ema_fast < ema_slow && close < ema_slow)
        // followed by a shallow bounce that breaks the 3-bar Donchian high while
        // still below ema_slow.
        let mut down_bars = Vec::new();
        for i in 0..35 {
            let p = 200.0 - i as f64 * 2.0;
            down_bars.push(make_bar(i * 300, p + 0.5, p + 0.5, p - 1.0, p, 100.0));
        }
        // Last bar bounces above prior 3-bar high (~136.5) to 140.0, still well below slow EMA (~155)
        down_bars.push(make_bar(35 * 300, 132.0, 141.0, 132.0, 140.0, 200.0));

        let mut p = StrategyParams::default();
        p.entry_family = EntryFamily::Donchian;
        p.donchian_lookback = 3;
        p.entry_ema_fast = 5;
        p.entry_ema_slow = 20;
        p.direction = TradeDirection::Combined;

        let last = down_bars.len() - 1;
        assert!(bars_in_downtrend(
            &down_bars,
            p.entry_ema_fast,
            p.entry_ema_slow
        ));
        // Even though close > prior 3-bar high, LONG MUST be blocked in downtrend!
        assert!(!hypothesis_entry_direction(
            &down_bars,
            last,
            &p,
            TradeDirection::Long
        ));
        // SHORT breakout on bar 34 (falling bar) MUST still work in downtrend!
        assert!(hypothesis_entry_direction(
            &down_bars,
            34,
            &p,
            TradeDirection::Short
        ));

        // Build 35 rising bars (clear uptrend)
        let mut up_bars = Vec::new();
        for i in 0..35 {
            let p_val = 100.0 + i as f64 * 2.0;
            up_bars.push(make_bar(
                i * 300,
                p_val - 0.5,
                p_val + 1.0,
                p_val - 0.5,
                p_val,
                100.0,
            ));
        }
        let u_last = up_bars.len() - 1;
        assert!(!bars_in_downtrend(
            &up_bars,
            p.entry_ema_fast,
            p.entry_ema_slow
        ));
        // LONG breakout in uptrend MUST work!
        assert!(hypothesis_entry_direction(
            &up_bars,
            u_last,
            &p,
            TradeDirection::Long
        ));
    }
}
