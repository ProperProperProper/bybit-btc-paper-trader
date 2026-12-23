//! Single deterministic replay contract for JEPA, staged backtests and paper.

use crate::model::{
    AlternativeGridEvent, AlternativeGridOpenPosition, AlternativeGridParams, BacktestResult,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tr_core::Bar;

/// Canonical persisted source is five-minute candles: seven source bars form
/// each 35-minute strategy candle.
pub const SOURCE_FIVE_MINUTE_BARS: usize = WARMUP_THIRTY_FIVE_MINUTE_BARS * 7 + 5 * 24 * 12;
/// Extra source bars retained by live ingestion so the newest source bucket
/// may still be forming while the replay window contains 2,056 completed 35m
/// candles. Without this margin, an exact-length cache produces only 2,055
/// completed candles at most wall-clock positions.
// Two complete buckets are required here.  One bucket is not sufficient after
// the live path trims the REST result to this exact length: the retained range
// can straddle both the current forming bucket and the oldest partial bucket.
pub const SOURCE_FIVE_MINUTE_BARS_WITH_COMPLETION_MARGIN: usize = SOURCE_FIVE_MINUTE_BARS + 14;
pub const WARMUP_THIRTY_FIVE_MINUTE_BARS: usize = 256;
/// Five calendar days expressed as complete 35-minute candles. The final
/// partial 35-minute bucket is deliberately excluded.
pub const CAMPAIGN_THIRTY_FIVE_MINUTE_BARS: usize = (5 * 24 * 60) / 30;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum StrategySpec {
    AlternativeGrid(AlternativeGridParams),
}

impl StrategySpec {
    pub fn params(self) -> AlternativeGridParams {
        match self {
            Self::AlternativeGrid(p) => p,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayRange {
    pub score_start: usize,
    pub score_end: usize,
    pub activation_ts: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenPositionState {
    pub entry_timestamp: i64,
    pub entry_price: f64,
    pub initial_quantity: f64,
    pub remaining_quantity: f64,
    pub entry_fee: f64,
}

impl From<&AlternativeGridOpenPosition> for OpenPositionState {
    fn from(p: &AlternativeGridOpenPosition) -> Self {
        Self {
            entry_timestamp: p.entry_timestamp,
            entry_price: p.entry_price,
            initial_quantity: p.initial_quantity,
            remaining_quantity: p.remaining_quantity,
            entry_fee: p.entry_fee,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalState {
    pub open_position: Option<OpenPositionState>,
    pub ending_equity: f64,
    pub realized_pnl: f64,
    pub total_fees: f64,
    pub event_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayResult {
    pub spec: StrategySpec,
    pub range: ReplayRange,
    pub result: BacktestResult,
    pub events: Vec<AlternativeGridEvent>,
    pub final_state: FinalState,
    pub event_hash: String,
    pub final_state_hash: String,
}

fn hash<T: Serialize + ?Sized>(value: &T) -> String {
    let digest = Sha256::digest(serde_json::to_vec(value).expect("canonical values serialize"));
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

#[allow(clippy::too_many_arguments)]
pub fn replay(
    symbol: &str,
    candles: &[Bar],
    spec: StrategySpec,
    capital: f64,
    allocation: f64,
    slippage_bps: f64,
    commission: f64,
    range: ReplayRange,
) -> Result<ReplayResult, String> {
    if !capital.is_finite() || capital <= 0.0 {
        return Err("canonical replay requires positive finite capital".into());
    }
    if !allocation.is_finite() || !(0.0..=1.0).contains(&allocation) {
        return Err("canonical replay requires allocation in [0, 1]".into());
    }
    if !slippage_bps.is_finite() || slippage_bps < 0.0 {
        return Err("canonical replay requires finite non-negative slippage".into());
    }
    if !commission.is_finite() || commission < 0.0 {
        return Err("canonical replay requires finite non-negative commission".into());
    }
    let valid_bar = |bar: &Bar| {
        bar.open.is_finite()
            && bar.high.is_finite()
            && bar.low.is_finite()
            && bar.close.is_finite()
            && bar.volume.is_finite()
            && bar.open > 0.0
            && bar.low > 0.0
            && bar.close > 0.0
            && bar.high >= bar.open.max(bar.close).max(bar.low)
            && bar.low <= bar.open.min(bar.close).min(bar.high)
            && bar.volume >= 0.0
    };
    if candles
        .windows(2)
        .any(|window| window[1].ts <= window[0].ts || window[1].ts - window[0].ts != 30 * 60)
        || !candles.iter().all(valid_bar)
    {
        return Err(
            "canonical replay requires valid chronological completed 30-minute candles".into(),
        );
    }
    if range.score_start < 1
        || range.score_start >= range.score_end
        || range.score_end > candles.len()
    {
        return Err("canonical replay received an invalid score range".into());
    }
    if candles.len() > (WARMUP_THIRTY_FIVE_MINUTE_BARS + CAMPAIGN_THIRTY_FIVE_MINUTE_BARS) * 2 {
        return Err("canonical replay received unbounded history".into());
    }
    let score_start = range
        .activation_ts
        .map_or(range.score_start, |activation_ts| {
            range
                .score_start
                .max(candles.partition_point(|bar| bar.ts < activation_ts))
        });
    if score_start >= range.score_end {
        return Err("canonical replay activation is outside the scored range".into());
    }
    let _ = (symbol, spec, capital, allocation, slippage_bps, commission);
    Err("alternative_grid replay removed".to_string())
}

pub fn event_hash(events: &[AlternativeGridEvent]) -> String {
    hash(events)
}
pub fn final_state_hash(state: &FinalState) -> String {
    hash(state)
}
