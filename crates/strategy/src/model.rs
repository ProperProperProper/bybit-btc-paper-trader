use serde::{Deserialize, Serialize};

pub const STRATEGY_INTERVALS: [usize; 3] = [5, 15, 30];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryFamily {
    Donchian,
    EmaMomentum,
    VolatilityVolume,
    DonchianEma,
    DonchianVolume,
    EmaVolume,
}

pub const FIVE_ENTRY_ROUTER_FAMILIES: [EntryFamily; 5] = [
    EntryFamily::DonchianEma,
    EntryFamily::Donchian,
    EntryFamily::DonchianVolume,
    EntryFamily::EmaMomentum,
    EntryFamily::EmaVolume,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitModel {
    FixedBracket,
    AtrBracket,
}

/// Single source of truth for the original long-entry contract.
pub const DONCHIAN_LOOKBACK_BOUNDS: (usize, usize) = (22, 45);
pub const ENTRY_DONCHIAN_LOOKBACK_BOUNDS: (usize, usize) = (2, 45);
pub const ENTRY_EMA_FAST_BOUNDS: (usize, usize) = (2, 8);
pub const ENTRY_EMA_SLOW_BOUNDS: (usize, usize) = (3, 89);
pub const ATR_PERIOD_BOUNDS: (usize, usize) = (4, 14);
pub const ATR_REGIME_PERIOD_BOUNDS: (usize, usize) = (20, 50);
pub const EFFICIENCY_PERIOD_BOUNDS: (usize, usize) = (10, 20);
pub const EMA_PERIOD_BOUNDS: (usize, usize) = (10, 100);
pub const VWAP_WINDOW_BOUNDS: (usize, usize) = (44, 96);
pub const VOLATILITY_BAND_PERIOD_BOUNDS: (usize, usize) = (2, 14);
pub const VOLUME_MULTIPLIER_BOUNDS: (f64, f64) = (0.9, 1.5);
pub const MIN_REL_VOLUME_BOUNDS: (f64, f64) = (0.1, 2.0);

/// Trade direction. Strategy configurations must always be `Combined`
/// (long + short); `Long` and `Short` are reserved for per-position and
/// per-trade side snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TradeDirection {
    #[default]
    #[serde(alias = "both")]
    Combined,
    Long,
    Short,
}

/// Cash impact of one Bybit funding settlement for the long position.
pub fn funding_cashflow(notional: f64, rate: f64) -> f64 {
    -(notional.max(0.0) * rate)
}

/// Market session lifecycle phase:
/// - IdleOffSession: 17:00 ET to 08:30 ET (and weekends) -> Completely idle outside open session.
/// - WakingPreSession: 08:30 ET to 09:30 ET (1 hour before session open) -> Wakes up, pre-market quote/candle prep, flat.
/// - OpenSessionActive: 09:30 ET to 16:00 ET -> Active open session trading (with open delay if configured).
/// - PostSessionWindDown: 16:00 ET to 17:00 ET (1 hour after session close) -> Post-market settlement, closes open positions, idles at 17:00.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MarketSessionPhase {
    #[default]
    IdleOffSession,
    WakingPreSession,
    OpenSessionActive,
    PostSessionWindDown,
}

impl MarketSessionPhase {
    pub fn badge_label(&self) -> &'static str {
        match self {
            Self::IdleOffSession => "🌙 IDLE (OFF-SESSION)",
            Self::WakingPreSession => "🌅 WAKING UP (PRE-SESSION)",
            Self::OpenSessionActive => "⚡ OPEN SESSION (ACTIVE)",
            Self::PostSessionWindDown => "🌆 POST-SESSION (WIND-DOWN)",
        }
    }

    pub fn description(&self) -> &'static str {
        match self {
            Self::IdleOffSession => "Off-session idle state.",
            Self::WakingPreSession => {
                "Pre-session warm-up: ingesting quotes and calculating risk state."
            }
            Self::OpenSessionActive => {
                "Bybit BTCUSDT linear perpetual session active (11x isolated paper mode; fixed 35m candles)."
            }
            Self::PostSessionWindDown => "Post-session wind-down state.",
        }
    }

    pub fn is_active_trading(&self) -> bool {
        matches!(self, Self::OpenSessionActive)
    }

    pub fn is_idle(&self) -> bool {
        matches!(self, Self::IdleOffSession)
    }
}

fn default_stop_loss() -> f64 {
    0.1324
}
fn default_take_profit() -> f64 {
    0.0274
}
fn default_active_symbol() -> String {
    "BTCUSDT".to_string()
}
fn default_mode() -> String {
    "PAPER".to_string()
}
fn default_allocation() -> f64 {
    tr_data::EXECUTION_ALLOCATION
}
fn default_workers() -> usize {
    crate::governor::preferred_research_workers()
}
fn default_max_cpu() -> f64 {
    78.0
}
fn default_interval() -> usize {
    30
}
fn default_min_rel_volume() -> f64 {
    0.25
}
fn default_initial_qty() -> f64 {
    0.0
}
fn default_trailing_activation() -> f64 {
    // The fixed trailing protection is armed immediately at entry.
    0.0
}
fn default_trailing_stop() -> f64 {
    0.003
}
fn default_donchian_lookback() -> usize {
    45
}
fn default_entry_ema_fast() -> usize {
    8
}
fn default_entry_ema_slow() -> usize {
    89
}
fn default_atr_period() -> usize {
    14
}
fn default_atr_regime_period() -> usize {
    50
}
fn default_efficiency_period() -> usize {
    20
}
fn default_ema_period() -> usize {
    100
}
fn default_vwap_window() -> usize {
    96
}
fn default_volatility_band_period() -> usize {
    14
}
fn default_volume_multiplier() -> f64 {
    1.5
}

fn default_entry_family() -> EntryFamily {
    EntryFamily::DonchianEma
}
fn default_exit_model() -> ExitModel {
    ExitModel::AtrBracket
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyParams {
    #[serde(default = "default_entry_family")]
    pub entry_family: EntryFamily,
    #[serde(default = "default_exit_model")]
    pub exit_model: ExitModel,
    #[serde(default)]
    pub direction: TradeDirection,
    #[serde(default = "default_stop_loss")]
    pub stop_loss_pct: f64,
    #[serde(default = "default_take_profit")]
    pub take_profit_pct: f64,
    #[serde(default = "default_trailing_activation")]
    pub trailing_activation_pct: f64,
    #[serde(default = "default_trailing_stop")]
    pub trailing_stop_pct: f64,
    #[serde(default = "default_min_rel_volume")]
    pub min_rel_volume: f64,
    #[serde(default = "default_donchian_lookback")]
    pub donchian_lookback: usize,
    #[serde(default = "default_entry_ema_fast")]
    pub entry_ema_fast: usize,
    #[serde(default = "default_entry_ema_slow")]
    pub entry_ema_slow: usize,
    #[serde(default = "default_atr_period")]
    pub atr_period: usize,
    #[serde(default = "default_atr_regime_period")]
    pub atr_regime_period: usize,
    #[serde(default = "default_efficiency_period")]
    pub efficiency_period: usize,
    #[serde(default = "default_ema_period")]
    pub ema_period: usize,
    #[serde(default = "default_vwap_window")]
    pub vwap_window: usize,
    #[serde(default = "default_volatility_band_period")]
    pub volatility_band_period: usize,
    #[serde(default = "default_volume_multiplier")]
    pub volume_multiplier: f64,
}

impl Default for StrategyParams {
    fn default() -> Self {
        Self {
            entry_family: default_entry_family(),
            exit_model: default_exit_model(),
            direction: TradeDirection::Combined,
            stop_loss_pct: 0.02,
            take_profit_pct: 0.03,
            trailing_activation_pct: default_trailing_activation(),
            trailing_stop_pct: default_trailing_stop(),
            min_rel_volume: default_min_rel_volume(),
            donchian_lookback: default_donchian_lookback(),
            entry_ema_fast: default_entry_ema_fast(),
            entry_ema_slow: default_entry_ema_slow(),
            atr_period: default_atr_period(),
            atr_regime_period: default_atr_regime_period(),
            efficiency_period: default_efficiency_period(),
            ema_period: default_ema_period(),
            vwap_window: default_vwap_window(),
            volatility_band_period: default_volatility_band_period(),
            volume_multiplier: default_volume_multiplier(),
        }
    }
}

impl StrategyParams {}

impl StrategyParams {
    /// Strict execution-boundary validation. Unlike `validated_for_entry`, this
    /// never repairs or clamps data: persisted/API state must already be a
    /// member of the typed search space before it can reach a paper runner.
    pub fn validate_for_execution(&self) -> Result<(), String> {
        if self.direction != TradeDirection::Combined {
            return Err(
                "single-direction strategy is forbidden; direction must be combined".into(),
            );
        }
        let floats = [
            ("stop_loss_pct", self.stop_loss_pct),
            ("take_profit_pct", self.take_profit_pct),
            ("trailing_activation_pct", self.trailing_activation_pct),
            ("trailing_stop_pct", self.trailing_stop_pct),
            ("min_rel_volume", self.min_rel_volume),
            ("volume_multiplier", self.volume_multiplier),
        ];
        for (name, value) in floats {
            if !value.is_finite() {
                return Err(format!("{name} is not finite"));
            }
        }
        let normalized = self.validated_for_entry();
        if normalized != *self {
            return Err("strategy parameters are outside the typed execution bounds".into());
        }
        Ok(())
    }

    /// Clamp persisted or generated parameters to the one supported search space.
    /// This is deliberately shared by optimizer and signal evaluation callers.
    pub fn validated_for_entry(&self) -> Self {
        let mut out = self.clone();
        out.donchian_lookback = out.donchian_lookback.clamp(
            ENTRY_DONCHIAN_LOOKBACK_BOUNDS.0,
            ENTRY_DONCHIAN_LOOKBACK_BOUNDS.1,
        );
        out.entry_ema_fast = out
            .entry_ema_fast
            .clamp(ENTRY_EMA_FAST_BOUNDS.0, ENTRY_EMA_FAST_BOUNDS.1);
        out.entry_ema_slow = out
            .entry_ema_slow
            .clamp(ENTRY_EMA_SLOW_BOUNDS.0, ENTRY_EMA_SLOW_BOUNDS.1);
        if out.entry_ema_slow <= out.entry_ema_fast {
            out.entry_ema_slow = (out.entry_ema_fast + 1).min(ENTRY_EMA_SLOW_BOUNDS.1);
        }
        out.atr_period = out
            .atr_period
            .clamp(ATR_PERIOD_BOUNDS.0, ATR_PERIOD_BOUNDS.1);
        out.atr_regime_period = out
            .atr_regime_period
            .clamp(ATR_REGIME_PERIOD_BOUNDS.0, ATR_REGIME_PERIOD_BOUNDS.1);
        out.efficiency_period = out
            .efficiency_period
            .clamp(EFFICIENCY_PERIOD_BOUNDS.0, EFFICIENCY_PERIOD_BOUNDS.1);
        out.ema_period = out
            .ema_period
            .clamp(EMA_PERIOD_BOUNDS.0, EMA_PERIOD_BOUNDS.1);
        out.vwap_window = out
            .vwap_window
            .clamp(VWAP_WINDOW_BOUNDS.0, VWAP_WINDOW_BOUNDS.1);
        out.volatility_band_period = out.volatility_band_period.clamp(
            VOLATILITY_BAND_PERIOD_BOUNDS.0,
            VOLATILITY_BAND_PERIOD_BOUNDS.1,
        );
        out.volume_multiplier = out
            .volume_multiplier
            .clamp(VOLUME_MULTIPLIER_BOUNDS.0, VOLUME_MULTIPLIER_BOUNDS.1);
        out.min_rel_volume = out
            .min_rel_volume
            .clamp(MIN_REL_VOLUME_BOUNDS.0, MIN_REL_VOLUME_BOUNDS.1);
        out
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradingSystemConfig {
    #[serde(default = "default_active_symbol")]
    pub active_symbol: String,
    #[serde(default)]
    pub active_symbols: Vec<String>,
    #[serde(default)]
    pub market: String,
    #[serde(default)]
    pub minute_intervals: Vec<usize>,
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(default = "default_allocation")]
    pub portfolio_allocation: f64,
    #[serde(default = "default_workers")]
    pub research_workers: usize,
    #[serde(default = "default_max_cpu")]
    pub max_cpu_percent: f64,
}

impl Default for TradingSystemConfig {
    fn default() -> Self {
        Self {
            active_symbol: "BTCUSDT".to_string(),
            active_symbols: vec!["BTCUSDT".into()],
            market: "BYBIT_LINEAR".to_string(),
            minute_intervals: STRATEGY_INTERVALS.to_vec(),
            mode: "PAPER".to_string(),
            portfolio_allocation: tr_data::EXECUTION_ALLOCATION,
            research_workers: crate::governor::preferred_research_workers(),
            max_cpu_percent: 78.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SymbolPaperConfig {
    pub symbol: String,
    #[serde(default = "default_interval")]
    pub interval: usize,
    #[serde(default = "default_mode")]
    pub mode: String,
    pub params: StrategyParams,
    /// Exact staged JEPA winner used by the paper executor.  This is kept
    /// alongside the legacy projection for backward-compatible state files;
    /// new paper entries must prefer this field when present.
    #[serde(default)]
    pub alternative_params: Option<AlternativeGridParams>,
    #[serde(default)]
    pub campaign_replay_origin_ts: Option<i64>,
    #[serde(default)]
    pub campaign_replay_activation_ts: Option<i64>,
    /// Deterministic staged-JEPA evidence identity. Legacy configs without
    /// this value are diagnostic-only and cannot activate paper trading.
    #[serde(default)]
    pub staged_evidence_hash: Option<String>,
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub updated_at: String,
}

/// Active paper position for a single symbol.
/// Hard rule: At most one position can exist per symbol at any time.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PaperPosition {
    pub symbol: String,
    pub qty: f64,
    #[serde(default = "default_initial_qty")]
    pub initial_qty: f64,
    pub entry_price: f64,
    #[serde(default)]
    pub entry_fee: f64,
    pub peak_price: f64,
    pub trailing_armed: bool,
    #[serde(default)]
    pub trailing_stop_price: Option<f64>,
    pub entry_time: String,
    #[serde(default)]
    pub strategy_snapshot: Option<TradeStrategySnapshot>,
    /// Number of adaptive exit tranches already executed for this position.
    #[serde(default)]
    pub exit_stage: u8,
    /// Prevents repeated adaptive exits on repeated quotes for one completed candle.
    #[serde(default)]
    pub last_exit_bar_time: Option<i64>,
    /// Realized values from prior partial fills, persisted for restart/audit parity.
    #[serde(default)]
    pub realized_gross_pnl: f64,
    #[serde(default)]
    pub realized_costs: f64,
    /// Funding settlements already applied to this position. Persisted so a
    /// restart cannot charge the same Bybit event twice.
    #[serde(default)]
    pub applied_funding_ts: Vec<i64>,
    #[serde(default)]
    pub funding_pnl: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum PaperOrderKind {
    StopMarket,
    Tp1Limit,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum PaperOrderStatus {
    Open,
    Filled,
    Amended,
    Cancelled,
}

/// Local paper equivalent of a Bybit reduce-only protective order. These are
/// persisted deliberately: paper mode must survive restart like the exchange
/// order state it emulates, while never submitting a live order.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PaperOrder {
    pub order_id: String,
    pub symbol: String,
    pub kind: PaperOrderKind,
    pub qty: f64,
    pub remaining_qty: f64,
    pub trigger_or_limit_price: f64,
    pub post_only: bool,
    pub reduce_only: bool,
    pub status: PaperOrderStatus,
    pub created_at: i64,
    #[serde(default)]
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PaperOrderEvent {
    pub event_id: String,
    pub order_id: String,
    pub event: String,
    pub ts: i64,
    pub qty: f64,
    pub price: f64,
}

/// A completed-candle entry signal waiting for the first quote in the next
/// aggregate bucket. Persisting the complete signal makes restart behavior
/// deterministic and prevents a historical signal from being re-derived at a
/// later price.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PendingPaperEntry {
    pub symbol: String,
    pub signal_bar_time: i64,
    pub execution_bucket: i64,
    pub params: StrategyParams,
    pub signal: StrategySignal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StrategySignal {
    pub bar_time: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    #[serde(default)]
    pub buy_signal: bool,
    pub close_signal: bool,
    pub long_signal: bool,
    #[serde(default)]
    pub short_signal: bool,
    #[serde(default)]
    pub reverse_signal: bool,
    pub exit_signal: bool,
    pub entry_strategy: String,
    pub exit_mode: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trade {
    pub entry_time: String,
    pub exit_time: String,
    pub entry_price: f64,
    pub exit_price: f64,
    pub qty: f64,
    pub gross_pnl: f64,
    pub costs: f64,
    pub net_pnl: f64,
    pub return_pct: f64,
    pub reason: String,
    #[serde(default)]
    pub strategy_snapshot: Option<TradeStrategySnapshot>,
}

/// Immutable strategy configuration and causal exit inputs used for one trade.
/// This is stored with the trade so chart markers and paper results remain auditable
/// after the active strategy is later changed by optimization.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TradeStrategySnapshot {
    pub symbol: String,
    pub interval: usize,
    pub params: StrategyParams,
    /// Optimized TP ceiling captured at entry. Adaptive management can move
    /// the active target with market evidence, but cannot ratchet its own
    /// previous target into a permanently lower ceiling.
    #[serde(default)]
    pub target_cap_pct: f64,
    /// Optimized SL ceiling captured at entry for the same reason as TP.
    #[serde(default)]
    pub stop_cap_pct: f64,
    /// Completed candle that produced the signal.  This is persisted rather
    /// than reconstructed from the fill time so paper/replay reconciliation
    /// compares the actual causal event.
    #[serde(default)]
    pub signal_time: Option<i64>,
}

/// Historical evidence threshold. Campaign count is soft evidence, not a hard
/// promotion blocker: a market may produce only one or two valid trades.
pub const MIN_BACKTEST_TRADES: usize = 3;
/// Shared hard ceiling for candidate drawdown. The strict inequality is used
/// by every promotion and ranking path, so a result at 5% is rejected.
pub const MAX_FULL_WINDOW_DRAWDOWN_PCT: f64 = 4.99;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestResult {
    pub symbol: String,
    pub interval: usize,
    pub params: StrategyParams,
    pub trades: Vec<Trade>,
    pub total_return_pct: f64,
    pub win_rate: f64,
    pub profit_factor: f64,
    pub max_drawdown: f64,
    pub total_trades: usize,
    pub sharpe: f64,
    pub ending_equity: f64,
    #[serde(default)]
    pub funding_pnl: f64,
    /// Number of causal strategy signals observed in the scored window before
    /// position, sizing, and fill filters. This is opportunity telemetry only.
    #[serde(default)]
    pub opportunity_count: usize,
}

impl BacktestResult {
    /// Gross trading PnL, execution costs, and funding carry. Telemetry only;
    /// this deliberately does not alter candidate eligibility or promotion.
    pub fn pnl_decomposition(&self) -> crate::derivatives::PnlDecomposition {
        crate::derivatives::PnlDecomposition::from_result(self)
    }
}

impl BacktestResult {
    /// Forced liquidation is a hard replay failure. A result that contains a
    /// liquidation must never be promoted, even if later trades recover its
    /// net return or reported drawdown.
    pub fn contains_liquidation(&self) -> bool {
        self.trades
            .iter()
            .any(|trade| trade.reason == "LIQUIDATION")
    }

    /// Number of distinct entry campaigns. Partial exits are fills belonging
    /// to the same campaign and must not be reported as separate trades.
    pub fn entry_campaign_count(&self) -> usize {
        // Older persisted summaries may not contain the trade ledger. Preserve
        // their recorded count for compatibility; new backtests always carry
        // the ledger and therefore use distinct entry campaigns below.
        if self.trades.is_empty() {
            return self.total_trades;
        }
        let mut campaigns: Vec<(&str, u64)> = Vec::new();
        for trade in self
            .trades
            .iter()
            // A tail liquidation is valuation/accounting, not a completed
            // strategy campaign.  Keeping it in the ledger is useful for
            // P&L parity, but it must not satisfy the evidence threshold.
            .filter(|trade| trade.reason != "END_OF_DATA")
        {
            let key = (trade.entry_time.as_str(), trade.entry_price.to_bits());
            if !campaigns.contains(&key) {
                campaigns.push(key);
            }
        }
        campaigns.len()
    }

    /// Number of persisted execution fills.
    pub fn exit_fill_count(&self) -> usize {
        self.trades.len()
    }

    /// Campaign-level performance. All fills sharing an entry timestamp and
    /// entry price belong to one position campaign, even when the exit is
    /// split into multiple fills.
    pub fn campaign_metrics(&self) -> (usize, f64, f64) {
        let mut campaigns: Vec<(String, u64, f64)> = Vec::new();
        for trade in self
            .trades
            .iter()
            // See `entry_campaign_count`: synthetic end-of-data closes are
            // retained for accounting but excluded from validation evidence.
            .filter(|trade| trade.reason != "END_OF_DATA")
        {
            let key = (trade.entry_time.clone(), trade.entry_price.to_bits());
            if let Some(campaign) = campaigns
                .iter_mut()
                .find(|(time, price, _)| *time == key.0 && *price == key.1)
            {
                campaign.2 += trade.net_pnl;
            } else {
                campaigns.push((key.0, key.1, trade.net_pnl));
            }
        }
        let count = campaigns.len();
        let wins = campaigns.iter().filter(|(_, _, pnl)| *pnl > 0.0).count();
        let gross_profit: f64 = campaigns
            .iter()
            .filter(|(_, _, pnl)| *pnl > 0.0)
            .map(|(_, _, pnl)| *pnl)
            .sum();
        let gross_loss: f64 = campaigns
            .iter()
            .filter(|(_, _, pnl)| *pnl < 0.0)
            .map(|(_, _, pnl)| pnl.abs())
            .sum();
        let win_rate = if count > 0 {
            wins as f64 * 100.0 / count as f64
        } else {
            0.0
        };
        let profit_factor = if gross_loss > 0.0 {
            gross_profit / gross_loss
        } else if gross_profit > 0.0 {
            99.9
        } else {
            0.0
        };
        (count, win_rate, profit_factor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromotionGate {
    pub allowed: bool,
    pub reason: String,
    pub beats_baseline: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyMarker {
    pub ts: i64,
    pub price: f64,
    pub is_buy: bool,
    pub label: String,
    pub pnl_pct: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SignalAlertType {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalAlert {
    pub id: String,
    pub timestamp: i64,
    pub time_str: String,
    pub symbol: String,
    pub alert_type: SignalAlertType,
    pub entry_price: f64,
    pub exit_price: Option<f64>,
    pub qty: f64,
    pub pnl_aud: Option<f64>,
    pub return_pct: Option<f64>,
    pub reason: String,
}

/// Audit-only record for a paper execution decision that was blocked or
/// abstained. It never represents a fill and is bounded by the bot runtime.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecutionAuditEvent {
    pub timestamp: i64,
    pub symbol: String,
    pub side: String,
    pub action: String,
    pub category: String,
    pub strategy: Option<String>,
    pub regime: Option<String>,
    pub reason: String,
}

/// Bybit BTCUSDT 24x7 isolated-margin paper portfolio constants ($100.00 USD starting balance).
pub const DEFAULT_MEMBER_DIRECT_BALANCE: f64 = 100.0;
pub const DEFAULT_SUPER_BALANCE: f64 = 100.0;
pub const DEFAULT_CORE_SUPER_BALANCE: f64 = 0.0;
pub const DEFAULT_TESTING_BALANCE: f64 = 100.0;

/// Returns configured interval and persisted BTCUSDT backtest statistics.
/// (interval_min, return_pct, win_rate, profit_factor, total_trades, cumulative_pnl_usd)
pub fn symbol_promoted_stats(_ticker: &str) -> (usize, f64, f64, f64, usize, f64) {
    let root = tr_data::runtime_dir();
    if let Some(stats) = crate::storage::load_promoted_stats(&root, tr_data::BYBIT_SYMBOL) {
        return (
            stats.interval,
            stats.return_pct,
            stats.win_rate,
            stats.profit_factor,
            stats.total_trades,
            stats.cum_pnl_usd,
        );
    }
    (tr_data::PRODUCTION_STRATEGY_INTERVAL_MINUTES, 0.0, 0.0, 0.0, 0, 0.0)
}

pub fn normalize_strategy_interval(interval: usize) -> usize {
    if STRATEGY_INTERVALS.contains(&interval) {
        interval
    } else {
        tr_data::PRODUCTION_STRATEGY_INTERVAL_MINUTES
    }
}

pub fn is_promotion_eligible(result: &BacktestResult) -> bool {
    result.params.direction == TradeDirection::Combined
        && result.total_trades >= MIN_BACKTEST_TRADES
        && result.total_return_pct > 0.0
        && result.profit_factor > 1.0
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum AlternativeEntry {
    /// Legacy persisted entry only. New JEPA populations must not generate or
    /// promote EMA-cross entries; EMA cross-down is reserved for exits.
    EmaCross {
        fast_period: usize,
        slow_period: usize,
    },
    /// Long-term or shorter-range breakout, depending on the sampled lookback.
    Breakout { lookback: usize, buffer_pct: f64 },
    /// Trend continuation based on slope, explicitly not an EMA cross-up.
    EmaSlope {
        ema_period: usize,
        slope_bars: usize,
        min_slope_pct: f64,
    },
    /// Causal bullish range expansion. This catches internal-range V-shaped
    /// recoveries without requiring a new multi-bar high or a moving-average
    /// cross. The signal is evaluated only after the candle is complete.
    VolatilityExpansion {
        atr_period: usize,
        min_range_atr: f64,
        min_close_change_pct: f64,
    },
    /// Causal normalized EMA-spread expression:
    /// `(ema(fast_period) - ema(slow_period)) / atr(atr_period) > threshold`.
    CustomExpression {
        fast_period: usize,
        slow_period: usize,
        atr_period: usize,
        threshold: f64,
    },
    /// Causal RSI pullback/reclaim entry.
    RsiPullback { period: usize, oversold: f64 },
    /// Causal Bollinger lower-band reclaim entry.
    BollingerReclaim { period: usize, std_mult: f64 },
    /// Causal Keltner lower-band reclaim entry.
    KeltnerReclaim { period: usize, atr_mult: f64 },
    /// Causal Supertrend bullish flip entry.
    SupertrendFlip { atr_period: usize, multiplier: f64 },
    /// Causal ADX + DI trend continuation entry.
    AdxTrend { period: usize, min_adx: f64 },
    /// Causal MACD bullish signal-line cross entry.
    MacdCross {
        fast: usize,
        slow: usize,
        signal: usize,
    },
    /// Causal session-VWAP reclaim with volume confirmation.
    VwapReclaim { min_volume_mult: f64 },
    /// Causal OBV breakout over prior `lookback` bars.
    ObvBreakout { lookback: usize },
    /// Causal swing-failure-pattern sweep below prior `lookback` low with reclaim and volume.
    SfpSweep { lookback: usize, min_vol_mult: f64 },
    /// Causal Choppiness Index compression + prior `lookback` high breakout.
    ChoppinessBreakout {
        period: usize,
        max_chop: f64,
        lookback: usize,
    },
    /// Causal Ichimoku cloud breakout with Tenkan > Kijun.
    IchimokuBreakout {
        conversion: usize,
        base: usize,
        span_b: usize,
    },
    /// Causal classic pivot-point reclaim with volume confirmation.
    PivotReclaim { min_vol_mult: f64 },
    /// Causal Money Flow Index oversold reclaim.
    MfiReclaim { period: usize, oversold: f64 },
    /// Causal Stochastic RSI bullish %K/%D cross from oversold.
    StochRsiPop { period: usize, threshold: f64 },
    /// Causal CCI oversold reclaim above `-threshold`.
    CciReclaim { period: usize, threshold: f64 },
    /// Causal Kaufman Efficiency Ratio trend-efficiency breakout.
    EfficiencyBreakout { period: usize, min_efficiency: f64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum GridConstruction {
    /// Equal percentage distance from the entry price at each level.
    Percentage { spacing_pct: f64 },
    /// Equal absolute distance in ATR units at the signal candle.
    AtrSpaced { atr_period: usize, multiplier: f64 },
    /// Percentage distance expands/contracts with causal ATR percentage
    /// relative to its own prior rolling ATR baseline.
    VolatilityAdaptive {
        atr_period: usize,
        baseline_period: usize,
        base_spacing_pct: f64,
        min_factor: f64,
        max_factor: f64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TrancheSizing {
    EqualQuantity,
    /// Each exit tranche targets the same quote-currency notional.  Quantity
    /// is calculated from that tranche's target price and is capped by the
    /// remaining position.
    EqualDollar,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum GridActivation {
    Always,
    /// Only permit new grids while ATR/close remains inside a causal band.
    AtrBand {
        atr_period: usize,
        min_atr_pct: f64,
        max_atr_pct: f64,
    },
    /// Only permit new grids while the recent range and ATR are compressed.
    RangeCompression {
        lookback: usize,
        max_range_pct: f64,
        max_atr_pct: f64,
        confirmations: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum GridExitFamily {
    /// Take equal tranches at grid targets and reduce equal tranches at stops.
    Ladder,
    /// Grid ladder plus bearish-cross full exit when profitable; a losing
    /// bearish cross consumes the first stop tranche.
    CrossDownFull { min_profit_pct: f64 },
    /// Grid ladder plus a causal ATR trailing stop based on the prior bar.
    AtrTrailing { atr_period: usize, multiplier: f64 },
    /// Grid ladder plus a time-based full exit once the trade is profitable.
    TimedProfit {
        max_hold_bars: usize,
        min_profit_pct: f64,
    },
    /// A causal ratchet that never loosens. The stop activates after the
    /// configured profit threshold, then advances only when the new stop is
    /// at least `step` beyond the prior stop. Percentage mode interprets
    /// `step` and `offset` as fractions of entry price; ATR mode interprets
    /// them as ATR multiples using the prior completed candle's ATR.
    Ratchet {
        activation_pct: f64,
        step: f64,
        offset: f64,
        atr_period: usize,
        mode: RatchetMode,
        cross_down_override: CrossDownOverride,
    },
    /// Causal breakeven/profit-lock stop armed once peak close reaches `arm_atr_multiple * ATR`.
    SmartBreakeven {
        atr_period: usize,
        arm_atr_multiple: f64,
        lock_atr_multiple: f64,
    },
    /// Causal Supertrend bearish flip exit.
    SupertrendTrail { atr_period: usize, multiplier: f64 },
    /// Causal Donchian lower-channel breakdown exit.
    DonchianLowTrail { lookback: usize },
    /// Causal RSI overbought roll-over exit.
    RsiOverboughtExit { period: usize, threshold: f64 },
    /// Causal Bollinger upper-band rejection exit.
    BollingerUpperExit { period: usize, std_mult: f64 },
    /// Causal stagnation exit when hold duration exceeds `max_hold_bars` without `min_atr_progress`.
    StagnationExit {
        max_hold_bars: usize,
        min_atr_progress: f64,
        atr_period: usize,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RatchetMode {
    Percentage,
    Atr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrossDownOverride {
    None,
    FullTakeProfit,
    FirstStopTranche,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlternativeGridParams {
    /// Trade direction (Long or Short). Defaults to Long for backwards compatibility.
    #[serde(default)]
    pub direction: TradeDirection,
    /// Fraction of available cash allocated to entry margin. Legacy strategies inherit the caller's allocation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocation: Option<f64>,
    /// Optimized fast EMA used by the mandatory fixed second exit.
    #[serde(default = "default_safety_ema_fast")]
    pub safety_ema_fast: usize,
    /// Optimized slow EMA used by the mandatory fixed second exit.
    #[serde(default = "default_safety_ema_slow")]
    pub safety_ema_slow: usize,
    /// Exactly one long-entry family for production and promotable candidates.
    /// Legacy serialized stacks remain readable, but cannot be promoted or
    /// executed as a multi-entry strategy.
    #[serde(
        rename = "entries",
        alias = "entry",
        deserialize_with = "deserialize_entry_stack"
    )]
    pub entries: Vec<AlternativeEntry>,
    pub construction: GridConstruction,
    pub levels: usize,
    pub sizing: TrancheSizing,
    pub activation: GridActivation,
    #[serde(
        default = "default_exit_stack",
        deserialize_with = "deserialize_exit_stack"
    )]
    pub exits: Vec<GridExitFamily>,
}

impl Default for AlternativeGridParams {
    fn default() -> Self {
        Self {
            direction: TradeDirection::Combined,
            allocation: Some(tr_data::EXECUTION_ALLOCATION),
            safety_ema_fast: 5,
            safety_ema_slow: 12,
            entries: vec![
                AlternativeEntry::Breakout {
                    lookback: 24,
                    buffer_pct: 0.001,
                },
                AlternativeEntry::EmaSlope {
                    ema_period: 21,
                    slope_bars: 4,
                    min_slope_pct: 0.001,
                },
                AlternativeEntry::VolatilityExpansion {
                    atr_period: 14,
                    min_range_atr: 1.5,
                    min_close_change_pct: 0.001,
                },
            ],
            construction: GridConstruction::Percentage { spacing_pct: 0.006 },
            levels: 4,
            sizing: TrancheSizing::EqualQuantity,
            activation: GridActivation::Always,
            exits: default_exit_stack(),
        }
    }
}

/// A causal fill/state transition emitted by the alternative-grid replay.
///
/// The event stream is produced by the same replay loop as
/// [`run_alternative_grid_backtest_range`]. `position_qty` is the quantity
/// remaining immediately after the event, making the stream suitable for
/// paper-account reconstruction and restart snapshots.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlternativeGridEvent {
    pub timestamp: i64,
    pub kind: AlternativeGridEventKind,
    pub price: f64,
    pub quantity: f64,
    pub fee: f64,
    pub slippage: f64,
    pub position_qty: f64,
    pub position_entry_price: Option<f64>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AlternativeGridEventKind {
    Entry,
    PartialExit,
    FullExit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlternativeGridReplay {
    pub result: BacktestResult,
    pub events: Vec<AlternativeGridEvent>,
    pub open_position: Option<AlternativeGridOpenPosition>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlternativeGridOpenPosition {
    pub entry_timestamp: i64,
    pub entry_price: f64,
    pub initial_quantity: f64,
    pub remaining_quantity: f64,
    pub entry_fee: f64,
}
fn default_safety_ema_fast() -> usize {
    2
}

fn default_safety_ema_slow() -> usize {
    3
}

fn default_exit_stack() -> Vec<GridExitFamily> {
    Vec::new()
}

fn deserialize_entry_stack<'de, D>(deserializer: D) -> Result<Vec<AlternativeEntry>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Vec::<AlternativeEntry>::deserialize(deserializer)
}

fn deserialize_exit_stack<'de, D>(deserializer: D) -> Result<Vec<GridExitFamily>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Vec::<GridExitFamily>::deserialize(deserializer)
}

impl AlternativeGridParams {
    pub fn validate(&self) -> Result<(), String> {
        if self.direction != TradeDirection::Combined {
            return Err(
                "single-direction alternative strategy is forbidden; direction must be combined"
                    .into(),
            );
        }
        if self.entries.is_empty() {
            return Err("alternative strategy must define at least one entry".into());
        }
        if self.safety_ema_fast == 0 || self.safety_ema_slow <= self.safety_ema_fast {
            return Err(format!(
                "invalid safety EMA bounds: fast={} slow={}",
                self.safety_ema_fast, self.safety_ema_slow
            ));
        }
        if self.levels == 0 {
            return Err("alternative strategy levels must be greater than zero".into());
        }
        if let Some(alloc) = self.allocation {
            if !alloc.is_finite() || alloc <= 0.0 || alloc > 1.0 {
                return Err(format!("invalid alternative strategy allocation: {alloc}"));
            }
        }
        Ok(())
    }

    pub fn validate_for_promotion(&self) -> Result<(), String> {
        self.validate()
    }
}

pub fn format_interval_label(interval: usize) -> String {
    format!("{interval}m")
}

pub fn strategy_timeframe(interval: usize) -> tr_core::Timeframe {
    match interval {
        1 => tr_core::Timeframe::M1,
        5 => tr_core::Timeframe::M5,
        15 => tr_core::Timeframe::M15,
        30 => tr_core::Timeframe::M30,
        35 => tr_core::Timeframe::M35,
        60 => tr_core::Timeframe::H1,
        _ => tr_core::Timeframe::M30,
    }
}

pub fn merge_bar_series(existing: &[tr_core::Bar], incoming: &[tr_core::Bar]) -> Vec<tr_core::Bar> {
    let mut map = std::collections::BTreeMap::new();
    for b in existing {
        map.insert(b.ts, *b);
    }
    for b in incoming {
        map.insert(b.ts, *b);
    }
    map.into_values().collect()
}

pub fn aggregate_bars(bars: &[tr_core::Bar], interval_minutes: usize) -> Vec<tr_core::Bar> {
    if interval_minutes <= 5 || bars.is_empty() {
        return bars.to_vec();
    }
    let step_secs = (interval_minutes as i64) * 60;
    let mut out: Vec<tr_core::Bar> = Vec::new();
    for b in bars {
        let bucket = (b.ts / step_secs) * step_secs;
        if let Some(last) = out.last_mut()
            && last.ts == bucket
        {
            last.high = last.high.max(b.high);
            last.low = last.low.min(b.low);
            last.close = b.close;
            last.volume += b.volume;
            continue;
        }
        let mut nb = *b;
        nb.ts = bucket;
        out.push(nb);
    }
    out
}
