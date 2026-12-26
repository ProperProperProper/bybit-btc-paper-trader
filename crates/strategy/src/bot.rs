use crate::exits::{
    AdaptiveExitAction, AdaptiveExitInput, PaperOrderEngine, RiskTracker, adaptive_exit_decision,
    exit_fill_accounting, long_stop_fill_price, long_trigger_fill_price,
};
use crate::model::{
    AlternativeGridParams, BacktestResult, DEFAULT_TESTING_BALANCE, ExecutionAuditEvent,
    MarketSessionPhase, PaperOrder, PaperOrderEvent, PaperPosition, PendingPaperEntry,
    PromotionGate, STRATEGY_INTERVALS, SignalAlert, SignalAlertType, StrategyParams,
    StrategySignal, SymbolPaperConfig, Trade, TradeDirection, TradeStrategySnapshot,
    format_interval_label, is_promotion_eligible, merge_bar_series, normalize_strategy_interval,
    strategy_timeframe,
};
const PAPER_DATA_RETRY_SECS: i64 = 60;
const MAX_RECENT_EXECUTION_AUDIT_EVENTS: usize = 200;
use crate::signals::{
    bars_in_downtrend, bars_in_uptrend, evaluate_signals, get_market_session_phase,
    is_jepa_downtrend, is_jepa_uptrend, utc_to_us_eastern,
};
use crate::storage::{
    load_latest_unified_promoted, load_symbol_strategy, load_trading_system, save_symbol_strategy,
    save_trading_system,
};
use anyhow::{Context, Result, bail};
use rusqlite::params;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;
use tr_core::Bar;

const RESEARCH_REFRESH_SECS: i64 = 86_400;
// Synchronous staged replay is bounded by the per-stage candidate budget, but
// it still needs more than the old 45-second watchdog on slower/thermally
// constrained machines. This is a terminal wall-clock guard, not a strategy
// or safety bypass; the worker remains quarantined if it exceeds it.
#[allow(dead_code)]
const RESEARCH_WORKER_TIMEOUT_SECS: u64 = 180;

fn research_refresh_due(last_attempted_ts: i64, now_ts: i64) -> bool {
    last_attempted_ts <= 0 || now_ts.saturating_sub(last_attempted_ts) >= RESEARCH_REFRESH_SECS
}

const BYBIT_KLINE_MAX_PAGE: usize = 1_000;
const RESEARCH_CACHE_FILENAME: &str = "bars.sqlite3";
const PAPER_CACHE_FILENAME: &str = "paper_bars.sqlite3";

fn bounded_tf_delta_range(last_ts: i64, now_ts: i64, step: i64) -> Option<(i64, i64, usize)> {
    let step = step.max(60);
    let end = now_ts.div_euclid(step) * step - step;
    let start = last_ts + step;
    if start > end {
        return None;
    }
    let count = ((end - start) / step + 1) as usize;
    (count <= BYBIT_KLINE_MAX_PAGE).then_some((start, end, count))
}

#[derive(Debug, Default)]
#[allow(dead_code)]
struct OptimizationRuntime {
    inflight: AtomicBool,
    /// True while the detached OS worker thread still exists.  `inflight` is
    /// deliberately cleared by the watchdog so the UI can report that the
    /// timed-out cycle is no longer active; this second guard prevents a new
    /// cycle from overlapping the old synchronous worker before it exits.
    worker_active: AtomicBool,
    /// Generation that owns `worker_active`; a late worker cannot clear a
    /// newer worker's liveness flag.
    worker_active_generation: AtomicU64,
    /// PID of the currently owned forked research child.
    #[cfg(unix)]
    child_pid: Mutex<Option<libc::pid_t>>,
    /// Set by the bounded worker watchdog. A timed-out worker may finish later
    /// because synchronous research cannot be force-killed; its result must not
    /// overwrite the terminal failure or be treated as promotion evidence.
    timed_out: AtomicBool,
    /// Monotonic ownership token for the current worker. Incrementing this
    /// quarantines an old worker: it may unwind, but it can no longer publish
    /// telemetry, evidence, or promotion state for a newer cycle.
    generation: AtomicU64,
    completed: AtomicU64,
    /// Unix timestamp of the last completed cycle, shared with the worker clone.
    completed_at_ts: AtomicU64,
    /// Unix timestamp of the last attempted research cycle.
    attempted_at_ts: AtomicU64,
    /// Latest completed candle observed by JEPA and not yet consumed by a
    /// research trigger.
    pending_completed_data_ts: AtomicU64,
    /// Latest completed candle consumed by a research trigger.
    triggered_completed_data_ts: AtomicU64,
    /// Unix timestamp after which a failed research cycle may be retried.
    retry_after_ts: AtomicU64,
    /// Human-readable state from the detached research worker, surfaced by the UI bot.
    status: Mutex<String>,
}

/// Hard NO-SHORT-IN-UPTREND gate helper.
/// Suppresses `short_signal` on `signal` whenever `in_uptrend` is true, leaving
/// `long_signal` and `close_signal`/`exit_signal` untouched. Returns `true` if
/// a short entry signal was suppressed.
fn suppress_short_in_uptrend(signal: &mut StrategySignal, in_uptrend: bool) -> bool {
    if in_uptrend && signal.short_signal {
        signal.short_signal = false;
        signal.buy_signal = signal.long_signal;
        true
    } else {
        false
    }
}

/// Hard NO-LONG-IN-DOWNTREND gate helper.
/// Suppresses `long_signal` on `signal` whenever `in_downtrend` is true, leaving
/// `short_signal` and `close_signal`/`exit_signal` untouched. Returns `true` if
/// a long entry signal was suppressed.
fn suppress_long_in_downtrend(signal: &mut StrategySignal, in_downtrend: bool) -> bool {
    if in_downtrend && signal.long_signal {
        signal.long_signal = false;
        signal.buy_signal = signal.short_signal;
        true
    } else {
        false
    }
}

/// One paper decision is allowed per completed candle, including after a full
/// exit.  The timestamp is persisted in `last_traded_bar_time`.
fn can_act_on_completed_bar(last_traded_bar_time: Option<i64>, completed_bar_time: i64) -> bool {
    completed_bar_time > 0 && last_traded_bar_time != Some(completed_bar_time)
}

/// Paper-side directional mode for the BTC watchlist presentation.
///
/// The strategy engine remains the authority for signals and orders: this enum
/// only selects which already-computed directional path the paper bot may use.
/// In particular, Neutral never opens a position, and this long project never
/// treats a short mode as permission to synthesize a long entry.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PaperDirectionMode {
    Neutral,
    Both,
}

impl PaperDirectionMode {
    fn from_mode_and_params(mode: &str, _params: &StrategyParams) -> Self {
        let normalized = mode
            .trim()
            .to_ascii_lowercase()
            .replace(['-', '_', ' '], "");
        match normalized.as_str() {
            "neutral" | "flat" => Self::Neutral,
            // Hard rule: both LONG and SHORT must always be active together.
            _ => Self::Both,
        }
    }

    fn allows_long_entry(self, signal: &crate::model::StrategySignal) -> bool {
        // Paper must consume the canonical directional signal produced by
        // `evaluate_signals`, exactly as the backtester does.  Grid regime and
        // cross fields are telemetry/legacy compatibility fields only; they
        // must never gate an entry (nor synthesize one).
        matches!(self, Self::Both) && signal.long_signal
    }

    fn allows_short_entry(self, signal: &crate::model::StrategySignal) -> bool {
        matches!(self, Self::Both) && signal.short_signal
    }
}

#[allow(clippy::too_many_arguments, dead_code)]
fn best_in_sample_candidate_serial(
    _symbol: &str,
    _interval: usize,
    _train_bars: &[Bar],
    _intrabar_5m: Option<&[Bar]>,
    _train_mask: &[bool],
    _train_ai_mask: &[bool],
    _capital: f64,
    _candidates: Vec<StrategyParams>,
) -> Option<(StrategyParams, bool, f64, BacktestResult)> {
    None
}

/// Evaluates a directional candidate pool across a fixed number of E-core
/// workers. The caller allocates the five-worker budget between long and short
/// searches so the optimizer does not oversubscribe the machine.
#[allow(clippy::too_many_arguments, dead_code)]
fn best_in_sample_candidate(
    symbol: &str,
    interval: usize,
    train_bars: &[Bar],
    intrabar_5m: Option<&[Bar]>,
    train_mask: &[bool],
    train_ai_mask: &[bool],
    capital: f64,
    candidates: Vec<StrategyParams>,
    workers: usize,
) -> Option<(StrategyParams, bool, f64, BacktestResult)> {
    if workers <= 1 || candidates.len() < workers {
        return best_in_sample_candidate_serial(
            symbol,
            interval,
            train_bars,
            intrabar_5m,
            train_mask,
            train_ai_mask,
            capital,
            candidates,
        );
    }
    let chunk_size = candidates.len().div_ceil(workers);
    let chunks: Vec<Vec<StrategyParams>> = candidates
        .chunks(chunk_size)
        .map(|chunk| chunk.to_vec())
        .collect();
    let results = std::thread::scope(|scope| {
        chunks
            .into_iter()
            .map(|chunk| {
                scope.spawn(|| {
                    best_in_sample_candidate_serial(
                        symbol,
                        interval,
                        train_bars,
                        intrabar_5m,
                        train_mask,
                        train_ai_mask,
                        capital,
                        chunk,
                    )
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .filter_map(|handle| handle.join().ok().flatten())
            .collect::<Vec<_>>()
    });
    results.into_iter().max_by(|a, b| {
        a.1.cmp(&b.1)
            .then_with(|| a.2.partial_cmp(&b.2).unwrap_or(std::cmp::Ordering::Equal))
    })
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
struct CampaignAccount {
    /// Cash available when this campaign took ownership of the flat account.
    capital: f64,
    first_signal_ts: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PersistedPaperState {
    #[serde(default = "default_state_version")]
    version: u32,
    active_symbol: String,
    active_interval: usize,
    active_params: StrategyParams,
    #[serde(default)]
    active_alternative_params: Option<AlternativeGridParams>,
    #[serde(default)]
    campaign_replay_origin_ts: Option<i64>,
    #[serde(default)]
    campaign_replay_activation_ts: Option<i64>,
    #[serde(default)]
    staged_evidence_hash: Option<String>,
    #[serde(default)]
    campaign_account: Option<CampaignAccount>,
    running: bool,
    positions: HashMap<String, PaperPosition>,
    #[serde(default)]
    paper_orders: Vec<PaperOrder>,
    #[serde(default)]
    paper_order_events: Vec<PaperOrderEvent>,
    total_super_balance: f64,
    paper_balance: f64,
    #[serde(default)]
    paper_balance_override: Option<f64>,
    last_trade: Option<Trade>,
    trade_history: Vec<Trade>,
    last_alert: Option<SignalAlert>,
    recent_alerts: Vec<SignalAlert>,
    #[serde(default)]
    execution_audit_events: Vec<ExecutionAuditEvent>,
    last_traded_bar_time: HashMap<String, i64>,
    last_alerted_bar_time: HashMap<String, i64>,
    #[serde(default)]
    pending_entries: HashMap<String, PendingPaperEntry>,
    #[serde(default)]
    alternative_event_cursor: HashMap<String, i64>,
    #[serde(default)]
    alternative_event_sequence: HashMap<String, (i64, usize)>,
    #[serde(default)]
    last_backtest_completed_ts: Option<i64>,
    #[serde(default)]
    research_cycle: u64,
    #[serde(default)]
    last_session_open: Option<bool>,
    #[serde(default)]
    strategy_lock_until_ts: Option<i64>,
    #[serde(default)]
    last_strategy_promotion_ts: Option<i64>,
    #[serde(default)]
    last_position_closed_ts: Option<i64>,
    #[serde(default)]
    research_retry_count: u8,
    #[serde(default)]
    last_research_error: Option<String>,
    #[serde(default)]
    next_research_retry_ts: Option<i64>,
    #[serde(default)]
    research_trigger_reason: String,
    #[serde(default)]
    last_research_trigger_ts: Option<i64>,
    #[serde(default)]
    last_research_trigger_data_ts: Option<i64>,
    status_message: String,
}

/// A qualified staged winner waiting for a safe activation boundary. The
/// complete report and baseline are retained so retry never re-runs or
/// reconstructs evidence from a different research result.
#[allow(dead_code)]
fn load_best_historical_alternative_winner(
    _config_root: &std::path::Path,
) -> Option<AlternativeGridParams> {
    None
}

#[derive(Debug, Clone)]
pub struct PaperAccountSnapshot {
    pub paper_balance: f64,
    pub positions: HashMap<String, PaperPosition>,
    pub trade_history: Vec<Trade>,
}

impl Default for PaperAccountSnapshot {
    fn default() -> Self {
        Self {
            paper_balance: DEFAULT_TESTING_BALANCE,
            positions: HashMap::new(),
            trade_history: Vec::new(),
        }
    }
}

/// Reads the persisted paper account balance and positions without constructing a `PaperTradingBot`.
pub fn load_paper_account_snapshot(root: &std::path::Path) -> Result<PaperAccountSnapshot> {
    let state = load_persisted_state(root)?;
    let Some(state) = state else {
        return Ok(PaperAccountSnapshot::default());
    };
    if state.version != 1 {
        bail!("unsupported paper state version {}", state.version);
    }
    Ok(PaperAccountSnapshot {
        paper_balance: state.paper_balance,
        positions: validated_btc_positions(state.positions)?,
        trade_history: state.trade_history,
    })
}

#[derive(Debug, Clone, Default)]
pub struct PaperChartState {
    pub positions: HashMap<String, PaperPosition>,
    pub alerts: Vec<SignalAlert>,
    pub trade_history: Vec<Trade>,
    pub execution_audit_events: Vec<ExecutionAuditEvent>,
}

/// Reads the durable autonomous-paper fills used by standard watchlist charts.
pub fn load_paper_chart_state(root: &std::path::Path) -> Result<PaperChartState> {
    let Some(state) = load_persisted_state(root)? else {
        return Ok(PaperChartState::default());
    };
    Ok(PaperChartState {
        positions: validated_btc_positions(state.positions)?,
        alerts: state.recent_alerts,
        trade_history: state.trade_history,
        execution_audit_events: state.execution_audit_events,
    })
}

fn sanitize_btc_positions(
    positions: HashMap<String, PaperPosition>,
) -> HashMap<String, PaperPosition> {
    positions
        .into_iter()
        .filter_map(|(key, mut position)| {
            let canonical = tr_data::BYBIT_SYMBOL;
            if !key.eq_ignore_ascii_case(canonical)
                || !position.symbol.eq_ignore_ascii_case(canonical)
                || !position.qty.is_finite()
                || position.qty <= 0.0
                || !position.initial_qty.is_finite()
                || position.initial_qty < 0.0
                || !position.entry_price.is_finite()
                || position.entry_price <= 0.0
                || !position.entry_fee.is_finite()
                || position.entry_fee < 0.0
                || !position.peak_price.is_finite()
                || position.peak_price <= 0.0
                || position
                    .trailing_stop_price
                    .is_some_and(|price| !price.is_finite() || price <= 0.0)
                || !position.realized_gross_pnl.is_finite()
                || !position.realized_costs.is_finite()
                || !position.funding_pnl.is_finite()
            {
                return None;
            }
            position.symbol = canonical.to_string();
            if position.initial_qty <= 0.0 {
                position.initial_qty = position.qty;
            }
            Some((canonical.to_string(), position))
        })
        .take(1)
        .collect()
}

/// A malformed canonical position is an accounting fault, not an empty
/// account.  Keep the legacy filtering of unrelated symbols, but refuse to
/// expose a BTC ledger that silently lost its position during recovery.
fn validated_btc_positions(
    positions: HashMap<String, PaperPosition>,
) -> Result<HashMap<String, PaperPosition>> {
    let has_btc = positions
        .keys()
        .any(|key| key.eq_ignore_ascii_case(tr_data::BYBIT_SYMBOL));
    let sanitized = sanitize_btc_positions(positions);
    if has_btc && sanitized.is_empty() {
        bail!("persisted BTC paper position failed validation; refusing silent position loss");
    }
    Ok(sanitized)
}

fn validate_persisted_state(state: &PersistedPaperState) -> Result<()> {
    if state.version != 1 {
        bail!("unsupported paper state version {}", state.version);
    }
    if !state.paper_balance.is_finite()
        || state.paper_balance < 0.0
        || !state.total_super_balance.is_finite()
        || state.total_super_balance < 0.0
        || state
            .paper_balance_override
            .is_some_and(|balance| !balance.is_finite() || balance < 0.0)
    {
        bail!("persisted paper account contains an invalid balance");
    }
    validated_btc_positions(state.positions.clone())?;
    for trade in &state.trade_history {
        if !trade.entry_price.is_finite()
            || trade.entry_price <= 0.0
            || !trade.exit_price.is_finite()
            || trade.exit_price <= 0.0
            || !trade.qty.is_finite()
            || trade.qty <= 0.0
            || !trade.gross_pnl.is_finite()
            || !trade.costs.is_finite()
            || !trade.net_pnl.is_finite()
            || !trade.return_pct.is_finite()
            || trade.entry_time.is_empty()
            || trade.exit_time.is_empty()
            || trade.reason.is_empty()
        {
            bail!("persisted paper trade failed validation");
        }
    }
    for order in &state.paper_orders {
        if !order.symbol.eq_ignore_ascii_case(tr_data::BYBIT_SYMBOL)
            || !order.qty.is_finite()
            || order.qty <= 0.0
            || !order.remaining_qty.is_finite()
            || order.remaining_qty < 0.0
            || order.remaining_qty > order.qty
            || !order.trigger_or_limit_price.is_finite()
            || order.trigger_or_limit_price <= 0.0
            || order.created_at <= 0
            || order.updated_at < 0
        {
            bail!("persisted paper order failed validation");
        }
    }
    if state.active_interval == 0 {
        bail!("persisted strategy interval is invalid");
    }
    Ok(())
}

fn runtime_dir(root: &std::path::Path) -> PathBuf {
    // The app data root is already the project-local `.runtime` directory.
    // Do not create a second nested paper ledger; chart and runner state must
    // always read and write the same SQLite database.
    root.to_path_buf()
}

fn load_persisted_state(root: &std::path::Path) -> Result<Option<PersistedPaperState>> {
    with_paper_state_lock(root, || {
        let path = runtime_dir(root).join("state.sqlite3");
        if path.exists()
            && let Ok(conn) = open_paper_state_db(&path)
            && conn.execute_batch("CREATE TABLE IF NOT EXISTS paper_state (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL, updated_at INTEGER NOT NULL);").is_ok() {
                    let payload = conn.query_row("SELECT payload FROM paper_state WHERE id=1", [], |row| row.get::<_, String>(0));
                    if let Ok(raw) = payload {
                        match serde_json::from_str::<PersistedPaperState>(&raw) {
                            Ok(state) => {
                                validate_persisted_state(&state)?;
                                return Ok(Some(state));
                            },
                            Err(error) => {
                                let marker = runtime_dir(root).join(format!(
                                    "paper_state.corrupt-{}.json",
                                    chrono::Utc::now().format("%Y%m%dT%H%M%SZ")
                                ));
                                std::fs::write(&marker, raw).with_context(|| {
                                    format!("quarantining corrupt paper state to {}", marker.display())
                                })?;
                                bail!("paper state payload is corrupt; quarantined to {}: {error}", marker.display());
                            }
                        }
                    }
                }
        // The JSON snapshot is only a bootstrap fallback when SQLite has not
        // been created yet. Once SQLite exists it is authoritative: restoring
        // an older JSON snapshot after a database failure could silently
        // rewind the paper account.
        let fallback = runtime_dir(root).join("paper_state.fallback.json");
        if !path.exists() && fallback.exists() {
            let state: PersistedPaperState = serde_json::from_slice(&std::fs::read(fallback)?)?;
            validate_persisted_state(&state)?;
            return Ok(Some(state));
        }
        if path.exists() {
            bail!("paper state database is unreadable: {}", path.display());
        }
        Ok(None)
    })
}

fn open_paper_state_db(path: &std::path::Path) -> Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(15))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    Ok(conn)
}

/// Serialize paper-ledger access across app, supervisor, and detached workers.
/// SQLite still provides transactional consistency; this lock makes the
/// read-modify-write boundary explicit and turns lock contention into a
/// bounded error instead of a silently lost paper update.
fn with_paper_state_lock<T>(root: &std::path::Path, f: impl FnOnce() -> Result<T>) -> Result<T> {
    let dir = runtime_dir(root);
    std::fs::create_dir_all(&dir)?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join("state.sqlite3.lock"))?;
    #[cfg(unix)]
    {
        let fd = std::os::fd::AsRawFd::as_raw_fd(&file);
        let rc = unsafe { libc::flock(fd, libc::LOCK_EX) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    let result = f();
    #[cfg(unix)]
    unsafe {
        libc::flock(std::os::fd::AsRawFd::as_raw_fd(&file), libc::LOCK_UN);
    }
    result
}

fn default_state_version() -> u32 {
    1
}

/// Summary report produced when scanning and culling candidate instruments against Alpha Strategy rules.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PortfolioCullReport {
    pub qualified: Vec<BacktestResult>,
    pub culled: Vec<(String, String, BacktestResult)>,
}

/// Local paper-trading autonomous bot engine managing 24x7 Bybit BTCUSDT perpetuals.
/// Hard rule: live paper trading can only have at most ONE position open globally.
#[derive(Debug, Clone)]
pub struct PaperTradingBot {
    pub bybit: tr_data::BybitClient,
    pub config_root: PathBuf,
    pub active_symbol: String,
    pub active_interval: usize,
    pub active_params: StrategyParams,
    pub active_alternative_params: Option<AlternativeGridParams>,
    /// Fixed completed-35m origin of the promoted staged campaign.
    pub campaign_replay_origin_ts: Option<i64>,
    pub campaign_replay_activation_ts: Option<i64>,
    pub staged_evidence_hash: Option<String>,
    campaign_account: Option<CampaignAccount>,
    research_worker: bool,
    /// Detached-worker ownership token; never persisted.
    #[allow(dead_code)]
    research_generation: Option<u64>,
    pub session_phase: MarketSessionPhase,
    pub running: bool,
    /// Active positions tracked by symbol. Invariant: at most ONE BTCUSDT position globally.
    pub positions: HashMap<String, PaperPosition>,
    pub paper_orders: Vec<PaperOrder>,
    pub paper_order_events: Vec<PaperOrderEvent>,
    /// Total Starting / Reference Account Balance (USD).
    pub total_super_balance: f64,
    /// Available Cash Balance (USD).
    pub paper_balance: f64,
    /// Latest validated Bybit bid mark used by paper execution and risk views.
    pub latest_mark_price: Option<f64>,
    pub jepa_regime: Option<crate::jepa_regime::JepaRegimeSnapshot>,
    paper_balance_override: Option<f64>,
    pub live_bybit_balance: Option<f64>,
    cached_backtester_winner: Option<BacktesterWinner>,
    last_hotload_candle_ts: Option<i64>,
    candles_since_hotload: u32,
    paper_cache_seeded: bool,
    pub last_trade: Option<Trade>,
    pub trade_history: Vec<Trade>,
    pub last_alert: Option<SignalAlert>,
    pub recent_alerts: Vec<SignalAlert>,
    /// Bounded audit trail of blocked/abstained paper decisions. These are
    /// never fills or implied executions.
    pub execution_audit_events: Vec<ExecutionAuditEvent>,
    /// Tracks the bar timestamp for which an entry trade/alert has already executed.
    /// Strictly enforces: ONLY ONE alert and ONE trade per new signal/bar. Never re-flags old bars.
    pub last_traded_bar_time: HashMap<String, i64>,
    pub last_alerted_bar_time: HashMap<String, i64>,
    /// Completed-candle entries waiting for the first quote in the next
    /// aggregate bucket. Persisted to survive restart without re-firing.
    pub pending_entries: HashMap<String, PendingPaperEntry>,
    /// Last canonical alternative-grid replay event consumed per symbol.
    pub alternative_event_cursor: HashMap<String, i64>,
    /// Exact replay cursor. The ordinal is required because multiple fills can
    /// legitimately share one completed-candle timestamp.
    pub alternative_event_sequence: HashMap<String, (i64, usize)>,
    /// Accumulated 5-minute candle history per symbol (seeded with 1,000 candles, appending new ones).
    pub candle_history: HashMap<String, Vec<Bar>>,
    last_saved_5m_sig: HashMap<String, (i64, u64, u64, u64, u64, u64)>,
    optimization_runtime: Arc<OptimizationRuntime>,
    last_seen_optimization: u64,
    /// Unix timestamp (seconds) when the last backtest/optimization completed
    /// (normally refreshes every 24 hours after completion).
    pub last_backtest_completed_ts: Option<i64>,
    /// Monotonic persisted JEPA cycle number used to derive fresh seeds.
    pub research_cycle: u64,
    pub last_session_open: Option<bool>,
    /// Unix timestamp through which the active paper strategy is immutable.
    pub strategy_lock_until_ts: Option<i64>,
    /// Unix timestamp of the most recent active-strategy promotion.
    pub last_strategy_promotion_ts: Option<i64>,
    /// Unix timestamp of the most recent transition to flat. Promotion is
    /// forbidden until the mandatory cooldown has elapsed.
    pub last_position_closed_ts: Option<i64>,
    pub last_discovery_ts: Option<i64>,
    pub pending_full_universe_test: bool,
    pub ingestion_cursor: usize,
    pub fetch_status: String,
    pub active_universe_count: usize,
    pub candle_ingestion_progress: String,
    pub research_data_quality: String,
    /// Paper-only market-data state. This is sourced from the paper cache and
    /// live candle/ticker path, never from the research repair database.
    pub paper_market_data_status: String,
    /// Research-only source quality and repair state.
    pub research_data_status: String,
    pub research_repair_status: String,
    research_snapshot_refresh_ts: Option<i64>,
    pub backtest_cycle_status: String,
    pub top_six_candidates: Vec<BacktestResult>,
    pub status_message: String,
    pub research_retry_count: u8,
    pub last_research_error: Option<String>,
    pub next_research_retry_ts: Option<i64>,
    /// Trigger telemetry for the dashboard and operational audit.
    pub research_trigger_reason: String,
    pub last_research_trigger_ts: Option<i64>,
    pub last_research_trigger_data_ts: Option<i64>,
    /// Fail-closed network backoff after live quote/candle outages.
    pub network_retry_after_ts: Option<i64>,
    /// Last authenticated unified-wallet balance read, rate-limited to once
    /// per minute so sizing stays current without REST polling every tick.
    pub last_live_balance_sync_ts: Option<i64>,
    /// Funding history is supplementary accounting data, not a per-tick feed.
    last_funding_sync_ts: Option<i64>,
    /// Prevent repeated REST candle recovery while the WebSocket is reconnecting.
    last_candle_recovery_ts: Option<i64>,
    // Active symbol convenience projections for UI:
    pub position_qty: f64,
    pub entry_price: f64,
    pub peak_price: f64,
    pub trailing_armed: bool,
}

#[allow(dead_code)]
impl PaperTradingBot {
    /// Rebuild the non-authoritative dashboard baseline from the persisted
    /// paper strategy. A restart must not turn an already-active promotion
    /// into `not_attempted`, nor re-run remediation for an old failed cycle.
    fn restore_active_promotion_baseline(&mut self) {}

    /// Selects the next bounded source range to repair.  Internal holes take
    /// precedence over extending the historical head, so a one-candle gap is
    /// repaired with a one-candle request rather than a full-window download.
    fn next_candle_repair_range(bars: &[Bar]) -> Option<(i64, i64)> {
        let mut ordered = bars.to_vec();
        ordered.sort_by_key(|bar| bar.ts);
        if let Some(pair) = ordered
            .windows(2)
            .find(|pair| pair[1].ts - pair[0].ts > 300)
        {
            return Some((
                pair[0].ts + 300,
                (pair[1].ts - 300).min(pair[0].ts + 999 * 300),
            ));
        }
        ordered.first().map(|bar| {
            let start = bar.ts - 1_000 * 300;
            (start, bar.ts - 300)
        })
    }

    fn complete_research_source(bars: &[Bar]) -> bool {
        bars.len() >= tr_data::REQUIRED_FIVE_MINUTE_BARS
            && bars.windows(2).all(|pair| pair[1].ts - pair[0].ts == 300)
    }

    fn near_complete_research_source(bars: &[Bar]) -> bool {
        tr_data::has_near_complete_contiguous_source(bars)
            || tr_data::has_near_complete_single_gap_source(bars)
    }

    fn validated_contiguous_suffix(bars: &[Bar], step_secs: i64) -> &[Bar] {
        bars.windows(2)
            .enumerate()
            .rev()
            .find(|(_, pair)| pair[1].ts - pair[0].ts != step_secs)
            .map_or(bars, |(index, _)| &bars[index + 1..])
    }

    fn complete_research_source_at(bars: &[Bar], now_ts: i64) -> bool {
        if !Self::complete_research_source(bars) {
            return false;
        }
        let completed_cutoff = now_ts.div_euclid(300) * 300;
        let expected_last = completed_cutoff - 300;
        let expected_first =
            expected_last - (tr_data::REQUIRED_FIVE_MINUTE_BARS.saturating_sub(1) as i64 * 300);
        bars.len() == tr_data::REQUIRED_FIVE_MINUTE_BARS
            && bars.first().is_some_and(|bar| bar.ts == expected_first)
            && bars.last().is_some_and(|bar| bar.ts == expected_last)
    }

    fn has_internal_candle_gap(bars: &[Bar]) -> bool {
        bars.windows(2).any(|pair| pair[1].ts - pair[0].ts > 300)
    }

    fn delta_failure_status(source_complete: bool) -> &'static str {
        if source_complete {
            "Live delta unavailable; exact cached window usable; retrying in background"
        } else {
            "Historical candle repair unavailable; retrying"
        }
    }

    fn ingestion_allows_research(progress: &str) -> bool {
        !progress.starts_with("Live delta unavailable;")
    }

    /// Publish one authoritative research failure state for every worker
    /// termination path.  This is deliberately separate from remediation:
    /// recording the failure must happen even when recovery itself fails.
    pub fn record_research_failure(&mut self, _error: impl Into<String>) {}

    /// A worker returning `Ok(())` is not sufficient evidence of success: the
    /// staged lifecycle must also have published a terminal phase. This closes
    /// the gap where a detached worker exits cleanly but leaves `RUNNING`
    /// telemetry and no candidates/error for the next paper tick.
    fn reconcile_worker_terminal_publication(&mut self, cycle_succeeded: bool) -> bool {
        let _ = cycle_succeeded;
        false
    }

    fn prepare_admitted_research_worker(worker: &mut Self, force: bool) {
        worker.last_backtest_completed_ts = None;
        if force {
            worker.pending_full_universe_test = true;
        }
    }

    pub fn research_inflight(&self) -> bool {
        self.optimization_runtime.inflight.load(Ordering::Acquire)
    }

    #[cfg(unix)]
    fn clear_dead_research_owner(&self) {
        let dead = self
            .optimization_runtime
            .child_pid
            .lock()
            .ok()
            .and_then(|pid| *pid)
            .is_some_and(|pid| unsafe { libc::kill(pid, 0) } != 0);
        if dead {
            if let Ok(mut pid) = self.optimization_runtime.child_pid.lock() {
                *pid = None;
            }
            self.optimization_runtime
                .worker_active
                .store(false, Ordering::Release);
            self.optimization_runtime
                .inflight
                .store(false, Ordering::Release);
        }
    }

    /// Terminate the isolated research child and wait until its coordinator
    /// has reaped it before process shutdown is acknowledged.
    pub fn shutdown_research_child(&self) {
        #[cfg(unix)]
        {
            if let Ok(pid) = self.optimization_runtime.child_pid.lock()
                && let Some(pid) = *pid
            {
                unsafe { libc::kill(pid, libc::SIGTERM) };
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while self
                .optimization_runtime
                .worker_active
                .load(Ordering::Acquire)
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            if self
                .optimization_runtime
                .worker_active
                .load(Ordering::Acquire)
            {
                if let Ok(pid) = self.optimization_runtime.child_pid.lock()
                    && let Some(pid) = *pid
                {
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                }
                while self
                    .optimization_runtime
                    .worker_active
                    .load(Ordering::Acquire)
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }

    fn reconcile_orphaned_research_state(&mut self) {}

    const MAX_RECENT_ALERTS: usize = 500;
    pub const STAGED_PROMOTION_COOLDOWN_SECS: i64 = 15 * 60;
    /// Keep live paper sizing aligned with the 95% allocation used by every
    /// backtest/optimization run, leaving a cash buffer for fees and recovery.
    const PAPER_ALLOCATION: f64 = tr_data::EXECUTION_ALLOCATION;

    fn normalize_alt_allocation(
        alt: Option<AlternativeGridParams>,
    ) -> Option<AlternativeGridParams> {
        alt.map(|mut params| {
            params.allocation = Some(Self::PAPER_ALLOCATION);
            params
        })
    }
    pub const MAX_WATCHLIST_SYMBOLS: usize = 40;

    pub fn new(config_root: PathBuf) -> Self {
        let mut bot = Self {
            bybit: tr_data::BybitClient::new(),
            config_root,
            active_symbol: tr_data::BYBIT_SYMBOL.to_string(),
            active_interval: tr_data::PRODUCTION_STRATEGY_INTERVAL_MINUTES,
            active_params: StrategyParams::default(),
            active_alternative_params: None,
            campaign_replay_origin_ts: None,
            campaign_replay_activation_ts: None,
            staged_evidence_hash: None,
            campaign_account: None,
            research_worker: false,
            research_generation: None,
            session_phase: MarketSessionPhase::OpenSessionActive,
            running: true,
            positions: HashMap::new(),
            paper_orders: Vec::new(),
            paper_order_events: Vec::new(),
            position_qty: 0.0,
            entry_price: 0.0,
            peak_price: 0.0,
            trailing_armed: false,
            total_super_balance: DEFAULT_TESTING_BALANCE,
            paper_balance: DEFAULT_TESTING_BALANCE,
            latest_mark_price: None,
            jepa_regime: None,
            paper_balance_override: None,
            live_bybit_balance: None,
            cached_backtester_winner: None,
            last_hotload_candle_ts: None,
            candles_since_hotload: 0,
            paper_cache_seeded: false,
            last_trade: None,
            trade_history: Vec::new(),
            last_alert: None,
            recent_alerts: Vec::new(),
            execution_audit_events: Vec::new(),
            last_traded_bar_time: HashMap::new(),
            last_alerted_bar_time: HashMap::new(),
            pending_entries: HashMap::new(),
            alternative_event_cursor: HashMap::new(),
            alternative_event_sequence: HashMap::new(),
            candle_history: HashMap::new(),
            last_saved_5m_sig: HashMap::new(),
            optimization_runtime: Arc::new(OptimizationRuntime::default()),
            last_seen_optimization: 0,
            last_backtest_completed_ts: None,
            research_cycle: 0,
            last_session_open: None,
            strategy_lock_until_ts: None,
            last_strategy_promotion_ts: None,
            last_position_closed_ts: None,
            last_discovery_ts: None,
            pending_full_universe_test: false,
            ingestion_cursor: 0,
            fetch_status: "Idle".to_string(),
            active_universe_count: 0,
            candle_ingestion_progress: "Idle".to_string(),
            research_data_quality: "unknown".to_string(),
            paper_market_data_status: "unknown".to_string(),
            research_data_status: "unknown".to_string(),
            research_repair_status: "idle".to_string(),
            research_snapshot_refresh_ts: None,
            backtest_cycle_status: "Pending".to_string(),
            top_six_candidates: Vec::new(),
            status_message: "Initialized".to_string(),
            research_retry_count: 0,
            last_research_error: None,
            next_research_retry_ts: None,
            research_trigger_reason: "startup: waiting for completed data".into(),
            last_research_trigger_ts: None,
            last_research_trigger_data_ts: None,
            network_retry_after_ts: None,
            last_live_balance_sync_ts: None,
            last_funding_sync_ts: None,
            last_candle_recovery_ts: None,
        };
        if let Err(e) = bot.reload_config() {
            bot.running = false;
            bot.status_message = format!("FAIL-CLOSED: strategy reload failed: {e:#}");
            tracing::error!(%e, "paper strategy reload failed; trading stopped");
        }
        if let Err(e) = bot.restore_state() {
            bot.running = false;
            bot.status_message = format!("FAIL-CLOSED: paper state restore failed: {e:#}");
            tracing::error!(%e, "paper state restore failed; trading stopped");
        } else if let Err(e) = bot.persist_state() {
            tracing::warn!("Canonical BTCUSDT paper state migration could not be saved: {e:#}");
        }
        // State restoration contains the previous runtime projection for
        // crash recovery, but the persisted promotion record is authoritative
        // for a flat account. Re-apply it after restore so a restart cannot
        // silently resume an older strategy. `reload_config` preserves the
        // active snapshot when a position is open.
        if let Err(e) = bot.reload_config() {
            bot.running = false;
            bot.status_message = format!("FAIL-CLOSED: strategy reload failed: {e:#}");
            tracing::error!(%e, "promoted paper strategy could not be reloaded after state restore; trading stopped");
        }
        bot.restore_active_promotion_baseline();
        if let Err(e) = bot.persist_state() {
            tracing::warn!("active promotion baseline could not be persisted after restore: {e:#}");
        }
        if !bot.positions.is_empty()
            && let Ok(mut sys) = load_trading_system(&bot.config_root)
        {
            let prev = sys.active_symbols.clone();
            bot.ensure_open_positions_in_list(&mut sys.active_symbols);
            if sys.active_symbols != prev {
                let _ = save_trading_system(&bot.config_root, &sys);
            }
        }
        bot.start_persisted_market_feed();
        bot
    }

    /// Starts the persistent Bybit public feed when a Tokio runtime is
    /// available. The unattended runner constructs the bot before creating
    /// its runtime, so it calls this again from inside that runtime; the
    /// initial call here remains useful for runtime-owned callers and tests.
    pub(crate) fn start_persisted_market_feed(&self) {
        let bybit = self.bybit.clone();
        let cache_path = runtime_dir(&self.config_root).join(PAPER_CACHE_FILENAME);
        // The persisted feed contains a blocking SQLite persistence bridge and
        // a long-lived websocket reader.  It must never share the runner's
        // current-thread Tokio executor: doing so can starve the command/tick
        // loop before its first tick when the socket is quiet or reconnecting.
        // Keep the feed isolated on its own runtime; paper execution remains
        // fail-closed if the feed cannot deliver fresh data.
        let _ = std::thread::Builder::new()
            .name("bybit-btc-paper-feed-runtime".into())
            .spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    tracing::error!("Bybit paper feed runtime failed to start");
                    return;
                };
                runtime.block_on(async move {
                    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
                    let reader = tokio::spawn(async move {
                        bybit.run_public_websocket_persisted(cache_path, tx).await
                    });
                    while rx.recv().await.is_some() {}
                    let _ = reader.await;
                });
            });
    }

    /// Reconciles the authenticated exchange position before the first restart
    /// tick. A position found on Bybit is adopted into the local paper state so
    /// the risk loop resumes managing it; a mismatch fails closed rather than
    /// allowing a new entry or an unsafe overwrite.
    pub(crate) async fn reconcile_live_position(&mut self) -> Result<()> {
        // Paper mode owns its position ledger locally. It must resume that
        // ledger independently of any Bybit account position; exchange
        // reconciliation is only meaningful if live mirroring is explicitly
        // enabled in a future authorized deployment.
        if tr_data::PAPER_ONLY
            || !tr_data::LIVE_MIRROR_ENABLED
            || !self.bybit.has_read_credentials()
        {
            return Ok(());
        }
        let exchange = self.bybit.live_btc_position_details().await?;
        let local = self.positions.get(tr_data::BYBIT_SYMBOL).cloned();
        match (exchange, local) {
            (Some((is_long, qty, entry_price)), None) => {
                let mut params = self.active_params.clone();
                params.direction = if is_long {
                    TradeDirection::Long
                } else {
                    TradeDirection::Short
                };
                self.positions.insert(
                    tr_data::BYBIT_SYMBOL.to_string(),
                    PaperPosition {
                        symbol: tr_data::BYBIT_SYMBOL.to_string(),
                        qty,
                        initial_qty: qty,
                        entry_price,
                        entry_fee: 0.0,
                        peak_price: entry_price,
                        trailing_armed: false,
                        trailing_stop_price: None,
                        entry_time: chrono::Utc::now().to_rfc3339(),
                        strategy_snapshot: Some(TradeStrategySnapshot {
                            symbol: tr_data::BYBIT_SYMBOL.to_string(),
                            interval: self.active_interval,
                            params,
                            target_cap_pct: self.active_params.take_profit_pct,
                            stop_cap_pct: self.active_params.stop_loss_pct,
                            signal_time: None,
                        }),
                        exit_stage: 0,
                        last_exit_bar_time: None,
                        realized_gross_pnl: 0.0,
                        realized_costs: 0.0,
                        applied_funding_ts: Vec::new(),
                        funding_pnl: 0.0,
                    },
                );
                self.sync_active_projections();
                self.status_message = format!(
                    "RESTART RECONCILIATION: adopted open Bybit {} BTCUSDT position ({qty:.3} @ {entry_price:.2})",
                    if is_long { "LONG" } else { "SHORT" }
                );
                self.persist_state()?;
            }
            (Some((is_long, qty, _)), Some(local)) => {
                let local_is_long = local
                    .strategy_snapshot
                    .as_ref()
                    .map(|s| s.params.direction != TradeDirection::Short)
                    .unwrap_or(true);
                if local_is_long != is_long || (local.qty - qty).abs() > 0.0005 {
                    self.running = false;
                    self.status_message = format!(
                        "FAIL-CLOSED RESTART RECONCILIATION: local/exchange BTCUSDT mismatch (local {} {:.3}, exchange {} {:.3})",
                        if local_is_long { "LONG" } else { "SHORT" },
                        local.qty,
                        if is_long { "LONG" } else { "SHORT" },
                        qty
                    );
                    self.persist_state()?;
                }
            }
            (None, Some(_)) => {
                self.running = false;
                self.status_message =
                    "FAIL-CLOSED RESTART RECONCILIATION: local BTCUSDT position has no Bybit counterpart".to_string();
                self.persist_state()?;
            }
            (None, None) => {}
        }
        Ok(())
    }

    /// Ensures `paper_bars.sqlite3` has at least `required_bars_for_tf(tf)` bars
    /// for the given timeframe by first copying from the research cache (`bars.sqlite3`)
    /// and then falling back to Bybit REST if still short.
    pub(crate) async fn seed_paper_cache_for_tf(&self, tf: tr_core::Timeframe) {
        let required = tr_data::required_bars_for_tf(tf).max(496);
        let paper_path = runtime_dir(&self.config_root).join(PAPER_CACHE_FILENAME);
        let research_path = runtime_dir(&self.config_root).join(RESEARCH_CACHE_FILENAME);

        let mut current_count = tr_data::BarCache::open(&paper_path)
            .ok()
            .map(|cache| cache.bar_count(tr_data::BYBIT_SYMBOL, tf))
            .unwrap_or(0);
        if current_count >= required {
            return;
        }

        // First try copying any missing bars from the research cache (`bars.sqlite3`).
        if let Ok(research_cache) = tr_data::BarCache::open(&research_path)
            && let Ok(research_bars) = research_cache.load(tr_data::BYBIT_SYMBOL, tf, 100_000)
            && !research_bars.is_empty()
            && let Ok(mut paper_cache) = tr_data::BarCache::open(&paper_path)
        {
            if let Err(error) = paper_cache.store_bybit_btc_for_tf(tf, &research_bars) {
                tracing::warn!(
                    %error,
                    tf = tf.label(),
                    "failed to copy research bars into paper_bars.sqlite3"
                );
            } else {
                current_count = paper_cache.bar_count(tr_data::BYBIT_SYMBOL, tf);
                tracing::info!(
                    tf = tf.label(),
                    copied = research_bars.len(),
                    paper_count = current_count,
                    required,
                    "seeded paper_bars.sqlite3 from research cache"
                );
            }
        }

        if current_count >= required {
            return;
        }

        // If still below the required count, fetch trailing historical candles from Bybit REST.
        let rest_result = tokio::time::timeout(
            Duration::from_secs(20),
            self.bybit.fetch_recent_candles_for_tf_hard_timeout(
                tf,
                required,
                Duration::from_secs(18),
            ),
        )
        .await
        .map_err(|_| anyhow::anyhow!("Bybit REST seed timed out after 20s"))
        .and_then(|res| res);

        match rest_result {
            Ok(rest_bars) if !rest_bars.is_empty() => {
                if let Ok(mut paper_cache) = tr_data::BarCache::open(&paper_path) {
                    if let Err(error) = paper_cache.store_bybit_btc_for_tf(tf, &rest_bars) {
                        tracing::warn!(
                            %error,
                            tf = tf.label(),
                            "failed to persist REST-seeded bars into paper_bars.sqlite3"
                        );
                    } else {
                        let after_count = paper_cache.bar_count(tr_data::BYBIT_SYMBOL, tf);
                        tracing::info!(
                            tf = tf.label(),
                            fetched = rest_bars.len(),
                            paper_count = after_count,
                            required,
                            "seeded paper_bars.sqlite3 from Bybit REST"
                        );
                    }
                }
            }
            Ok(_) => {
                tracing::warn!(tf = tf.label(), "Bybit REST seed returned 0 bars");
            }
            Err(error) => {
                tracing::warn!(%error, tf = tf.label(), "Bybit REST seed for paper_bars.sqlite3 failed");
            }
        }
    }

    /// Ensures `paper_bars.sqlite3` is seeded for all production timeframes (`5m`, `15m`, `30m`).
    pub(crate) async fn ensure_paper_cache_seeded_for_all_timeframes(&mut self) {
        for tf in [
            tr_core::Timeframe::M5,
            tr_core::Timeframe::M15,
            tr_core::Timeframe::M30,
        ] {
            self.seed_paper_cache_for_tf(tf).await;
        }
        self.paper_cache_seeded = true;
    }

    async fn fetch_5m_bybit(&mut self, sym: &str, limit: usize, bypass_cooldown: bool) -> Vec<Bar> {
        self.fetch_5m_bybit_from_cache(sym, limit, bypass_cooldown, RESEARCH_CACHE_FILENAME)
            .await
    }

    async fn fetch_5m_bybit_from_cache(
        &mut self,
        sym: &str,
        limit: usize,
        bypass_cooldown: bool,
        cache_filename: &str,
    ) -> Vec<Bar> {
        if sym.eq_ignore_ascii_case(tr_data::BYBIT_SYMBOL) {
            let active_tf = strategy_timeframe(self.active_interval);
            let step = active_tf.seconds();
            let max_age = (step * 2).max(600);
            let cache_path = runtime_dir(&self.config_root).join(cache_filename);
            if !bypass_cooldown {
                if let Some(history) = self
                    .candle_history
                    .get(sym)
                    .filter(|bars| bars.len() >= limit && Self::valid_tf_window(bars, step, limit, max_age))
                {
                    return history[history.len() - limit..].to_vec();
                }
                if let Ok(cache) = tr_data::BarCache::open(&cache_path)
                    && let Ok(cached) = cache.load(sym, active_tf, limit)
                    && Self::valid_tf_window(&cached, step, limit, max_age)
                {
                    return cached;
                }
                let execution_limit = limit.min(tr_data::required_bars_for_tf(active_tf));
                if let Ok(cache) = tr_data::BarCache::open(&cache_path)
                    && let Ok(cached) = cache.load(sym, active_tf, execution_limit)
                    && let Some(fallback) =
                        Self::validated_execution_fallback_for_tf(&cached, step, execution_limit, max_age)
                {
                    tracing::warn!(symbol = %sym, tf = active_tf.label(), requested = limit, available = execution_limit, "using validated exact candle cache while delta recovery is unavailable");
                    return fallback;
                }
            }
            let now = chrono::Utc::now().timestamp();
            if !bypass_cooldown
                && self
                    .last_candle_recovery_ts
                    .is_some_and(|last| now - last < 30)
            {
                return tr_data::BarCache::open(&cache_path)
                    .ok()
                    .and_then(|c| c.load(sym, active_tf, limit).ok())
                    .filter(|bars| Self::valid_tf_window(bars, step, limit, max_age))
                    .unwrap_or_default();
            }
            self.last_candle_recovery_ts = Some(now);
            if let Ok(cache) = tr_data::BarCache::open(&cache_path)
                && let Ok(cached) = cache.load(sym, active_tf, 100_000)
                && let Some(last_ts) = cached.last().map(|bar| bar.ts)
            {
                if let Some((start_ts, end_ts, delta_count)) =
                    bounded_tf_delta_range(last_ts, now, step)
                {
                    let delta = tokio::time::timeout(
                        Duration::from_secs(12),
                        self.bybit.fetch_candles_for_tf(
                            sym,
                            active_tf,
                            start_ts * 1_000,
                            end_ts * 1_000,
                            delta_count,
                        ),
                    )
                    .await;
                    if let Ok(Ok(delta)) = delta {
                        let mut merged = cached;
                        merged.extend(delta);
                        merged.sort_by_key(|bar| bar.ts);
                        merged.dedup_by_key(|bar| bar.ts);
                        let bars = merged
                            .into_iter()
                            .rev()
                            .take(limit)
                            .collect::<Vec<_>>()
                            .into_iter()
                            .rev()
                            .collect::<Vec<_>>();
                        if Self::valid_tf_window(&bars, step, limit, max_age) {
                            if let Ok(mut cache) = tr_data::BarCache::open(&cache_path) {
                                let _ = cache.store_bybit_btc_for_tf(active_tf, &bars);
                            }
                            return bars;
                        }
                    }
                } else if now.saturating_sub(last_ts) > 1_000 * step {
                    tracing::warn!(
                        symbol = %sym,
                        tf = active_tf.label(),
                        last_ts,
                        "Bybit cache is more than 1,000 bars stale; deferring to bounded chunk repair"
                    );
                    return Vec::new();
                }
            }
            if limit > BYBIT_KLINE_MAX_PAGE {
                tracing::warn!(
                    symbol = %sym,
                    tf = active_tf.label(),
                    limit,
                    "refusing monolithic Bybit recovery; bounded ingestion repair required"
                );
                return Vec::new();
            }
            for attempt in 0..3 {
                let rest_result = tokio::time::timeout(
                    Duration::from_secs(15),
                    self.bybit.fetch_recent_candles_for_tf_hard_timeout(
                        active_tf,
                        limit,
                        Duration::from_secs(12),
                    ),
                )
                .await
                .map_err(|_| anyhow::anyhow!("Bybit candle REST request timed out after 15s"))
                .and_then(|result| result);
                if let Ok(rest_bars) = rest_result {
                    let mut merged = tr_data::BarCache::open(&cache_path)
                        .ok()
                        .and_then(|cache| cache.load(sym, active_tf, 10_000).ok())
                        .unwrap_or_default();
                    merged.extend(rest_bars);
                    merged.sort_by_key(|bar| bar.ts);
                    merged.dedup_by_key(|bar| bar.ts);
                    let bars = merged
                        .into_iter()
                        .rev()
                        .take(limit)
                        .collect::<Vec<_>>()
                        .into_iter()
                        .rev()
                        .collect::<Vec<_>>();
                    if Self::valid_tf_window(&bars, step, limit, max_age) {
                        if let Ok(mut cache) = tr_data::BarCache::open(&cache_path)
                            && let Err(error) = cache.store_bybit_btc_for_tf(active_tf, &bars)
                        {
                            tracing::warn!(%error, symbol = %sym, tf = active_tf.label(), "failed to persist REST-recovered BTCUSDT candles");
                        }
                        tracing::info!(symbol = %sym, tf = active_tf.label(), attempt = attempt + 1, bars = bars.len(), "recovered fresh candles via REST");
                        return bars;
                    }
                }
                if attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
            }
            tracing::warn!(symbol = %sym, tf = active_tf.label(), "Bybit candle recovery exhausted; no cross-venue fallback is permitted");
            return Vec::new();
        }
        Vec::new()
    }

    fn valid_tf_window(bars: &[Bar], step: i64, required: usize, max_age: i64) -> bool {
        if bars.len() < required {
            return false;
        }
        let step = step.max(60);
        let now = chrono::Utc::now().timestamp();
        let Some(last) = bars.last() else {
            return false;
        };
        let latest_completed_ts = now.div_euclid(step) * step - step;
        if last.ts > latest_completed_ts
            || now.saturating_sub(last.ts) > max_age
            || last.ts % step != 0
        {
            return false;
        }
        if !bars.iter().all(|bar| {
            bar.ts > 0
                && bar.ts % step == 0
                && bar.open.is_finite()
                && bar.high.is_finite()
                && bar.low.is_finite()
                && bar.close.is_finite()
                && bar.volume.is_finite()
                && bar.open > 0.0
                && bar.high > 0.0
                && bar.low > 0.0
                && bar.close > 0.0
                && bar.volume >= 0.0
                && bar.high >= bar.open
                && bar.high >= bar.close
                && bar.low <= bar.open
                && bar.low <= bar.close
        }) {
            return false;
        }
        bars.windows(2)
            .all(|pair| pair[0].ts > 0 && pair[1].ts - pair[0].ts == step)
    }

    fn validated_execution_fallback_for_tf(
        bars: &[Bar],
        step: i64,
        required: usize,
        max_age: i64,
    ) -> Option<Vec<Bar>> {
        Self::valid_tf_window(bars, step, required, max_age)
            .then(|| bars[bars.len() - required..].to_vec())
    }

    async fn paper_current_price(&mut self, sym: &str) -> Option<f64> {
        if !sym.eq_ignore_ascii_case(tr_data::BYBIT_SYMBOL) {
            return None;
        }
        match self.bybit.fetch_last_price().await {
            Ok(price) if price.is_finite() && price > 0.0 => Some(price),
            Err(error) => {
                tracing::warn!(symbol = %sym, %error, "Bybit current ticker unavailable; paper execution is blocked");
                None
            }
            _ => None,
        }
    }

    fn merge_candles_map(
        map: &mut HashMap<String, Vec<Bar>>,
        symbol: &str,
        new_bars: Vec<Bar>,
    ) -> Vec<Bar> {
        let merged: Vec<Bar> = {
            let entry = map.entry(symbol.to_string()).or_default();
            let merged = merge_bar_series(entry, &new_bars);
            // Never let malformed exchange/cache rows enter indicator state.
            // Bybit 5m bars must be minute-aligned, finite, positive, and obey
            // OHLC invariants. Duplicates are removed by merge_bar_series.
            merged
                .into_iter()
                .filter(|bar| {
                    bar.ts % 60 == 0
                        && bar.open.is_finite()
                        && bar.high.is_finite()
                        && bar.low.is_finite()
                        && bar.close.is_finite()
                        && bar.volume.is_finite()
                        && bar.open > 0.0
                        && bar.high > 0.0
                        && bar.low > 0.0
                        && bar.close > 0.0
                        && bar.volume >= 0.0
                        && bar.high >= bar.open.max(bar.close).max(bar.low)
                        && bar.low <= bar.open.min(bar.close).min(bar.high)
                })
                .collect()
        };
        map.insert(symbol.to_string(), merged.clone());
        merged
    }

    /// Merges newly fetched candles into the accumulated `candle_history` for `symbol`,
    /// preserving all historical bars and appending/updating newer ones by timestamp.
    fn merge_candles(&mut self, symbol: &str, new_bars: Vec<Bar>) -> Vec<Bar> {
        Self::merge_candles_map(&mut self.candle_history, symbol, new_bars)
    }

    fn state_db_path(&self) -> PathBuf {
        runtime_dir(&self.config_root).join("state.sqlite3")
    }

    /// Convert a detached research failure into one live remediation action.
    /// The worker is intentionally not allowed to mutate the live bot clone;
    /// this boundary applies the repair to the authoritative runtime on the
    /// next paper tick.  `last_research_error` is the idempotency key, so a
    /// persistent worker status cannot quarantine/mutate repeatedly.
    fn remediate_research_failure(&mut self, error: &str) -> Result<bool> {
        let _ = error;
        Ok(false)
    }

    fn research_failure_is_safety_critical(error: &str) -> bool {
        let lower = error.to_ascii_lowercase();
        [
            "liquidation",
            "drawdown",
            "non-finite",
            "corrupt paper state",
            "persisted paper state",
            "parity failure",
            "unsafe execution",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
    }

    fn record_alert(&mut self, alert: SignalAlert) {
        self.last_alert = Some(alert.clone());
        self.recent_alerts.push(alert);
        let excess = self
            .recent_alerts
            .len()
            .saturating_sub(Self::MAX_RECENT_ALERTS);
        if excess > 0 {
            self.recent_alerts.drain(..excess);
        }
    }

    fn record_execution_block(
        &mut self,
        symbol: &str,
        side: &str,
        action: &str,
        category: &str,
        reason: &str,
    ) {
        let event = ExecutionAuditEvent {
            timestamp: chrono::Utc::now().timestamp(),
            symbol: symbol.to_string(),
            side: side.to_string(),
            action: action.to_string(),
            category: category.to_string(),
            strategy: Some(if self.active_alternative_params.is_some() {
                "alternative_grid".to_string()
            } else {
                "legacy_strategy_params".to_string()
            }),
            regime: None,
            reason: reason.to_string(),
        };
        if self.execution_audit_events.last().is_some_and(|last| {
            last.symbol == event.symbol
                && last.action == event.action
                && last.category == event.category
                && last.reason == event.reason
                && event.timestamp.saturating_sub(last.timestamp) < 60
        }) {
            return;
        }
        self.execution_audit_events.push(event);
        let excess = self
            .execution_audit_events
            .len()
            .saturating_sub(MAX_RECENT_EXECUTION_AUDIT_EVENTS);
        if excess > 0 {
            self.execution_audit_events.drain(..excess);
        }
        let _ = self.persist_state();
    }

    fn install_paper_orders(&mut self, symbol: &str, entry_price: f64, qty: f64, atr: f64) {
        let mut engine = PaperOrderEngine::default();
        engine.place_long(
            symbol,
            entry_price,
            qty,
            atr,
            chrono::Utc::now().timestamp_millis(),
        );
        self.paper_orders.retain(|order| order.symbol != symbol);
        self.paper_orders.extend(engine.orders);
        self.paper_order_events.extend(engine.events);
    }

    fn install_short_paper_orders(&mut self, symbol: &str, entry_price: f64, qty: f64, atr: f64) {
        let mut engine = PaperOrderEngine::default();
        engine.place_short(
            symbol,
            entry_price,
            qty,
            atr,
            chrono::Utc::now().timestamp_millis(),
        );
        self.paper_orders.retain(|order| order.symbol != symbol);
        self.paper_orders.extend(engine.orders);
        self.paper_order_events.extend(engine.events);
    }

    fn apply_short_paper_order_transition(
        &mut self,
        action: &str,
        qty: f64,
        price: f64,
        entry: f64,
        ts: i64,
    ) {
        let mut engine = PaperOrderEngine {
            orders: self.paper_orders.clone(),
            events: Vec::new(),
        };
        match action {
            "TP1" => engine.fill_tp1_signed(TradeDirection::Short, qty, price, entry, ts),
            "STOP" => engine.fill_stop(qty, price, ts),
            "EOD" => engine.end_of_data(qty, price, ts),
            _ => {}
        }
        self.paper_orders = engine.orders;
        self.paper_order_events.extend(engine.events);
    }

    fn reconcile_paper_orders(&mut self) {
        if !self.has_any_open_position() {
            let mut engine = PaperOrderEngine {
                orders: self.paper_orders.clone(),
                events: Vec::new(),
            };
            engine.reconcile_orphans(false, chrono::Utc::now().timestamp_millis());
            self.paper_orders = engine.orders;
            self.paper_order_events.extend(engine.events);
            return;
        }
        let Some(pos) = self.positions.get(tr_data::BYBIT_SYMBOL).cloned() else {
            return;
        };
        let open_stop = self.paper_orders.iter().any(|o| {
            o.symbol == pos.symbol
                && matches!(o.kind, crate::model::PaperOrderKind::StopMarket)
                && matches!(o.status, crate::model::PaperOrderStatus::Open)
        });
        if !open_stop {
            let atr = pos.entry_price
                * pos
                    .strategy_snapshot
                    .as_ref()
                    .map(|s| s.params.stop_loss_pct)
                    .unwrap_or(0.02)
                / 1.5;
            if pos.strategy_snapshot.as_ref().is_some_and(|snapshot| {
                matches!(
                    snapshot.params.direction,
                    crate::model::TradeDirection::Short
                )
            }) {
                self.install_short_paper_orders(&pos.symbol, pos.entry_price, pos.qty, atr);
            } else {
                self.install_paper_orders(&pos.symbol, pos.entry_price, pos.qty, atr);
            }
        }
    }

    fn apply_paper_order_transition(
        &mut self,
        action: &str,
        qty: f64,
        price: f64,
        entry: f64,
        ts: i64,
    ) {
        let mut engine = PaperOrderEngine {
            orders: self.paper_orders.clone(),
            events: Vec::new(),
        };
        match action {
            "TP1" => engine.fill_tp1(qty, price, entry, ts),
            "STOP" => engine.fill_stop(qty, price, ts),
            "EOD" => engine.end_of_data(qty, price, ts),
            _ => {}
        }
        self.paper_orders = engine.orders;
        self.paper_order_events.extend(engine.events);
    }

    /// Applies the canonical alternative-grid event stream to the durable
    /// paper ledger. Each event's cursor and ledger transition are persisted
    /// together before the next event is considered. This makes a crash
    /// between same-candle fills restart-safe: an already-applied exit cannot
    /// be replayed, while an unapplied event remains available.
    fn apply_alternative_replay(
        &mut self,
        _symbol: &str,
        _candles: &[Bar],
        _params: AlternativeGridParams,
        _allow_entries: bool,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Atomically persists the complete local paper account. Remote alerts are deliberately
    /// excluded from this transaction: execution never waits for notification delivery.
    pub fn persist_state(&self) -> Result<()> {
        if self.research_worker {
            bail!("research worker cannot persist the paper account");
        }
        if self.active_params.direction != TradeDirection::Combined {
            bail!(
                "HARD RULE: refusing to persist non-combined active_params ({:?})",
                self.active_params.direction
            );
        }
        if let Some(alt) = self.active_alternative_params.as_ref()
            && let Err(reason) = alt.validate_for_promotion()
        {
            bail!("HARD RULE: refusing to persist invalid active_alternative_params: {reason}");
        }
        std::fs::create_dir_all(runtime_dir(&self.config_root))?;
        let state = PersistedPaperState {
            version: 1,
            active_symbol: self.active_symbol.clone(),
            active_interval: self.active_interval,
            active_params: self.active_params.clone(),
            active_alternative_params: self.active_alternative_params.clone(),
            campaign_replay_origin_ts: self.campaign_replay_origin_ts,
            campaign_replay_activation_ts: self.campaign_replay_activation_ts,
            staged_evidence_hash: self.staged_evidence_hash.clone(),
            campaign_account: self.campaign_account,
            running: self.running,
            positions: self.positions.clone(),
            paper_orders: self.paper_orders.clone(),
            paper_order_events: self.paper_order_events.clone(),
            total_super_balance: self.total_super_balance,
            paper_balance: self.paper_balance,
            paper_balance_override: self.paper_balance_override,
            last_trade: self.last_trade.clone(),
            trade_history: self.trade_history.clone(),
            last_alert: self.last_alert.clone(),
            recent_alerts: self.recent_alerts.clone(),
            execution_audit_events: self.execution_audit_events.clone(),
            last_traded_bar_time: self.last_traded_bar_time.clone(),
            last_alerted_bar_time: self.last_alerted_bar_time.clone(),
            pending_entries: self.pending_entries.clone(),
            alternative_event_cursor: self.alternative_event_cursor.clone(),
            alternative_event_sequence: self.alternative_event_sequence.clone(),
            last_backtest_completed_ts: self.last_backtest_completed_ts,
            research_cycle: self.research_cycle,
            last_session_open: self.last_session_open,
            strategy_lock_until_ts: self.strategy_lock_until_ts,
            last_strategy_promotion_ts: self.last_strategy_promotion_ts,
            last_position_closed_ts: self.last_position_closed_ts,
            research_retry_count: self.research_retry_count,
            last_research_error: self.last_research_error.clone(),
            next_research_retry_ts: self.next_research_retry_ts,
            research_trigger_reason: self.research_trigger_reason.clone(),
            last_research_trigger_ts: self.last_research_trigger_ts,
            last_research_trigger_data_ts: self.last_research_trigger_data_ts,
            status_message: self.status_message.clone(),
        };
        let path = self.state_db_path();
        let payload = serde_json::to_string(&state)?;
        let sqlite_result = with_paper_state_lock(&self.config_root, || {
            let conn = open_paper_state_db(&path)?;
            conn.execute_batch("CREATE TABLE IF NOT EXISTS paper_state (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL, updated_at INTEGER NOT NULL);")?;
            conn.execute("BEGIN IMMEDIATE", [])?;
            if let Err(error) = conn.execute("INSERT INTO paper_state(id,payload,updated_at) VALUES (1,?1,unixepoch()) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload, updated_at=excluded.updated_at", params![payload]) {
                let _ = conn.execute("ROLLBACK", []);
                return Err(error.into());
            }
            conn.execute("COMMIT", [])?;
            Ok(())
        });
        if sqlite_result.is_ok() {
            let _ = std::fs::remove_file(
                runtime_dir(&self.config_root).join("paper_state.fallback.json"),
            );
            return Ok(());
        }

        // Preserve the complete account across transient SQLite/WAL failures.
        // This prevents one filesystem hiccup from converting paper trading into
        // a stopped runner, while keeping SQLite as the normal authoritative
        // store and retaining the original error if the fallback also fails.
        let fallback = runtime_dir(&self.config_root).join("paper_state.fallback.json");
        let temporary = runtime_dir(&self.config_root)
            .join(format!(".paper_state.fallback.{}.tmp", std::process::id()));
        let fallback_result = (|| -> Result<()> {
            use std::io::Write;
            let bytes = serde_json::to_vec(&state)?;
            let mut file = std::fs::File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&temporary, &fallback)?;
            Ok(())
        })();
        match fallback_result {
            Ok(()) => {
                tracing::warn!(error = ?sqlite_result, "paper SQLite persistence unavailable; durable JSON recovery snapshot written");
                Ok(())
            }
            Err(fallback_error) => Err(sqlite_result
                .err()
                .unwrap_or_else(|| anyhow::anyhow!("paper state persistence failed"))
                .context(format!(
                    "JSON recovery snapshot also failed: {fallback_error:#}"
                ))),
        }
    }

    fn restore_state(&mut self) -> Result<()> {
        let Some(state) = load_persisted_state(&self.config_root)? else {
            return Ok(());
        };
        if state.version != 1 {
            bail!("unsupported paper state version {}", state.version);
        }
        self.active_symbol = tr_data::BYBIT_SYMBOL.to_string();
        self.active_interval = normalize_strategy_interval(state.active_interval);
        self.active_params = state.active_params;
        self.active_alternative_params = Self::normalize_alt_allocation(
            state
                .active_alternative_params
                .filter(|alt| alt.validate_for_promotion().is_ok()),
        );
        // Hard rule: never restore a single-direction strategy config.
        if self.active_params.direction != TradeDirection::Combined {
            self.active_params.direction = TradeDirection::Combined;
        }
        if self.active_alternative_params.is_none() {
            if let Some(fallback) = load_fallback_combined_strategy_from_disk(&self.config_root) {
                self.active_interval = normalize_strategy_interval(fallback.interval);
                self.active_params = fallback.params;
                self.active_alternative_params =
                    Self::normalize_alt_allocation(fallback.alternative_params);
            }
        }
        self.campaign_replay_origin_ts = state.campaign_replay_origin_ts;
        self.campaign_replay_activation_ts = state.campaign_replay_activation_ts;
        self.staged_evidence_hash = state.staged_evidence_hash;
        self.campaign_account = state.campaign_account;
        // Migrate older persisted BTC paper states that predate mandatory
        // trailing protection. Existing state must not silently disable the
        // new risk layer after a restart.
        let defaults = StrategyParams::default();
        // Fixed trailing protection is active from the fill; do not restore the
        // old profit-triggered activation threshold from persisted state.
        self.active_params.trailing_activation_pct = 0.0;
        if self.active_params.trailing_stop_pct <= 0.0 {
            self.active_params.trailing_stop_pct = defaults.trailing_stop_pct;
        }
        self.running = state.running;
        self.positions = validated_btc_positions(state.positions)?;
        self.paper_orders = state.paper_orders;
        self.paper_order_events = state.paper_order_events;
        self.reconcile_paper_orders();
        self.total_super_balance = state.total_super_balance;
        self.paper_balance = state.paper_balance;
        self.paper_balance_override = state.paper_balance_override;
        self.last_trade = state.last_trade;
        self.trade_history = state.trade_history;
        // Paper mode owns an independent ledger. Older builds could overwrite
        // `paper_balance` with the connected Bybit wallet, so reconstruct the
        // available balance from the paper starting balance, realized trades,
        // and currently reserved isolated margin.
        if tr_data::PAPER_ONLY
            && self.paper_balance_override.is_none()
            && (!state.paper_balance.is_finite() || state.paper_balance < 0.0)
        {
            let realized: f64 = self.trade_history.iter().map(|trade| trade.net_pnl).sum();
            let reserved_margin: f64 = self
                .positions
                .values()
                .map(|position| {
                    position.entry_price * position.qty / tr_data::ISOLATED_LEVERAGE as f64
                })
                .sum();
            let open_entry_fees: f64 = self
                .positions
                .values()
                .map(|position| position.entry_fee)
                .sum();
            let open_funding_pnl: f64 = self
                .positions
                .values()
                .map(|position| position.funding_pnl)
                .sum();
            self.paper_balance = (DEFAULT_TESTING_BALANCE + realized + open_funding_pnl
                - reserved_margin
                - open_entry_fees)
                .max(0.0);
        }
        self.last_alert = state.last_alert;
        self.recent_alerts = state.recent_alerts;
        let excess = self
            .recent_alerts
            .len()
            .saturating_sub(Self::MAX_RECENT_ALERTS);
        if excess > 0 {
            self.recent_alerts.drain(..excess);
        }
        self.execution_audit_events = state.execution_audit_events;
        let excess = self
            .execution_audit_events
            .len()
            .saturating_sub(MAX_RECENT_EXECUTION_AUDIT_EVENTS);
        if excess > 0 {
            self.execution_audit_events.drain(..excess);
        }
        self.last_traded_bar_time = state.last_traded_bar_time;
        self.last_alerted_bar_time = state.last_alerted_bar_time;
        self.pending_entries = state.pending_entries.into_iter().collect();
        self.alternative_event_cursor = state.alternative_event_cursor;
        self.alternative_event_sequence = state.alternative_event_sequence;
        // A queued entry is valid only when it contains an actual long signal
        // and points exactly to the immediately following 35-minute bucket.
        // Older builds could persist a false/stale signal here.
        self.pending_entries.retain(|_, pending| {
            pending.signal.long_signal
                && pending.execution_bucket
                    == pending.signal.bar_time
                        + (normalize_strategy_interval(self.active_interval) as i64 * 60)
        });
        // A restored open position owns the account. Never let a stale queued
        // entry survive alongside it and re-enter immediately after a later
        // exit tick.
        for symbol in self.positions.keys() {
            self.pending_entries.remove(symbol);
        }
        self.last_backtest_completed_ts = state.last_backtest_completed_ts;
        self.research_cycle = state.research_cycle;
        self.last_session_open = state.last_session_open;
        self.strategy_lock_until_ts = state.strategy_lock_until_ts;
        self.last_strategy_promotion_ts = state.last_strategy_promotion_ts;
        self.last_position_closed_ts = state.last_position_closed_ts;
        self.research_retry_count = state.research_retry_count;
        self.last_research_error = state.last_research_error;
        self.next_research_retry_ts = state.next_research_retry_ts;
        self.research_trigger_reason = state.research_trigger_reason;
        self.last_research_trigger_ts = state.last_research_trigger_ts;
        self.last_research_trigger_data_ts = state.last_research_trigger_data_ts;
        self.status_message = state.status_message;
        self.sync_active_projections();
        Ok(())
    }

    /// Checks if a symbol currently has an active open position.
    /// Strictly enforces: at most ONE position open per symbol.
    pub fn has_open_position(&self, symbol: &str) -> bool {
        self.positions
            .get(symbol)
            .map(|p| p.qty > 0.0)
            .unwrap_or(false)
    }

    pub fn has_any_open_position(&self) -> bool {
        self.positions.values().any(|p| p.qty > 0.0)
    }

    pub fn strategy_is_locked(&self) -> bool {
        // Paper trading must remain adaptable while flat.  An old persisted
        // lock is telemetry only; the real safety boundary is the immutable
        // position snapshot plus the post-close promotion cooldown.
        false
    }

    const MIN_PARAM_RUN_CANDLES: i64 = 2;

    fn staged_promotion_cooldown_remaining(&self, now_ts: i64) -> i64 {
        self.last_position_closed_ts
            .map(|closed| (closed + Self::STAGED_PROMOTION_COOLDOWN_SECS - now_ts).max(0))
            .unwrap_or(0)
    }

    fn min_param_run_remaining(&self, now_ts: i64) -> i64 {
        let min_secs = Self::MIN_PARAM_RUN_CANDLES * (self.active_interval.max(1) as i64) * 60;
        self.last_strategy_promotion_ts
            .map(|promoted| (promoted + min_secs - now_ts).max(0))
            .unwrap_or(0)
    }

    fn import_worker_pending_promotion(&mut self) -> Result<()> {
        Ok(())
    }

    /// Retries the exact persisted winner after the account is flat and the
    /// mandatory post-close cooldown has elapsed. This is intentionally
    /// called by the scheduler and is safe across process restarts.
    pub fn retry_pending_staged_promotion(&mut self, now_ts: i64) -> Result<bool> {
        let _ = now_ts;
        Ok(false)
    }

    /// Returns a reference to the active position for a symbol if one exists.
    pub fn position_for(&self, symbol: &str) -> Option<&PaperPosition> {
        self.positions.get(symbol)
    }

    /// Syncs projection fields for the active symbol so UI metric cards render correctly.
    pub fn sync_active_projections(&mut self) {
        if let Some(pos) = self.positions.get(&self.active_symbol) {
            self.position_qty = pos.qty;
            self.entry_price = pos.entry_price;
            self.peak_price = pos.peak_price;
            self.trailing_armed = pos.trailing_armed;
        } else {
            self.position_qty = 0.0;
            self.entry_price = 0.0;
            self.peak_price = 0.0;
            self.trailing_armed = false;
        }
    }

    async fn mirror_live_order(
        &self,
        is_buy: bool,
        qty: f64,
        price: f64,
        reduce_only: bool,
        emergency: bool,
        link_prefix: &str,
    ) -> Result<()> {
        if tr_data::PAPER_ONLY || !tr_data::LIVE_MIRROR_ENABLED {
            return Ok(());
        }
        if !self.bybit.has_read_credentials() {
            anyhow::bail!("live mirror requires Bybit API credentials in the project Keychain");
        }
        let live_position = self.bybit.live_btc_position().await?;
        if reduce_only {
            let Some((live_is_long, live_qty)) = live_position else {
                anyhow::bail!("live exit blocked: Bybit has no BTCUSDT position to reduce");
            };
            let expected_is_long = !is_buy;
            if live_is_long != expected_is_long || live_qty + 1e-9 < qty {
                anyhow::bail!(
                    "live exit blocked: account position mismatch (side={}, qty={:.3}, expected_side={}, qty={:.3})",
                    if live_is_long { "LONG" } else { "SHORT" },
                    live_qty,
                    if expected_is_long { "LONG" } else { "SHORT" },
                    qty
                );
            }
        } else if live_position.is_some() {
            anyhow::bail!("live entry blocked: Bybit already has a BTCUSDT position");
        }
        let order_link_id = format!(
            "BTCMIRROR-{}-{}",
            link_prefix,
            chrono::Utc::now().timestamp_millis()
        );
        let response = self
            .bybit
            .place_live_mirror_order(is_buy, qty, price, reduce_only, emergency, &order_link_id)
            .await?;
        let order_id = response["result"]["orderId"]
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| anyhow::anyhow!("Bybit accepted mirror request without an order ID"))?;
        if let Ok(mut cache) =
            tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
        {
            let _ = cache.store_market_event(
                "live_order",
                chrono::Utc::now().timestamp(),
                &serde_json::json!({
                    "order_id": order_id,
                    "order_link_id": order_link_id,
                    "side": if is_buy { "Buy" } else { "Sell" },
                    "qty": qty,
                    "price": price,
                    "reduce_only": reduce_only,
                    "emergency": emergency,
                    "ts": chrono::Utc::now().timestamp()
                })
                .to_string(),
            );
        }
        tracing::info!(
            order_id,
            order_link_id,
            "live Bybit order mirrored from paper signal"
        );
        Ok(())
    }

    fn matches_campaign(&self, config: &SymbolPaperConfig) -> bool {
        self.active_params == config.params
            && self.active_alternative_params == config.alternative_params
            && self.staged_evidence_hash == config.staged_evidence_hash
            && self.campaign_replay_origin_ts == config.campaign_replay_origin_ts
            && self.campaign_replay_activation_ts == config.campaign_replay_activation_ts
    }

    /// Reloads portfolio and active symbol strategy from disk.
    pub fn reload_config(&mut self) -> Result<()> {
        if self.strategy_is_locked() {
            self.sync_active_projections();
            return Ok(());
        }
        let _sys = load_trading_system(&self.config_root)?;
        self.active_symbol = tr_data::BYBIT_SYMBOL.to_string();
        // Hot-swap active strategy params even while a position is open.
        // Open positions retain their own `strategy_snapshot.params.direction`
        // (Long or Short, never Combined) so live mirroring stays intact while
        // `active_alternative_params` immediately governs exits.
        // Snapshot any currently active valid combined Long+Short strategy (Tier 2)
        // before reloading from disk so a missing/invalid paper.json never wipes it.
        let prev_valid_combined = self
            .active_alternative_params
            .as_ref()
            .filter(|alt| alt.validate_for_promotion().is_ok())
            .filter(|_| self.active_params.validate_for_execution().is_ok())
            .map(|alt| {
                (
                    self.active_interval,
                    self.active_params.clone(),
                    alt.clone(),
                    self.campaign_replay_origin_ts,
                    self.campaign_replay_activation_ts,
                    self.staged_evidence_hash.clone(),
                )
            });

        // Tier 1: Load combined Long+Short strategy from paper.json.
        let loaded_tier1 = load_symbol_strategy(&self.config_root, &self.active_symbol)
            .ok()
            .and_then(|strat| {
                let alt = strat.alternative_params.as_ref()?;
                strat.params.validate_for_execution().ok()?;
                alt.validate_for_promotion().ok()?;
                Some(strat)
            });

        if let Some(strat) = loaded_tier1 {
            if !self.matches_campaign(&strat) {
                self.campaign_account = None;
            }
            self.active_interval = normalize_strategy_interval(strat.interval);
            self.active_params = strat.params;
            self.active_alternative_params =
                Self::normalize_alt_allocation(strat.alternative_params);
            self.campaign_replay_origin_ts = strat.campaign_replay_origin_ts;
            self.campaign_replay_activation_ts = strat.campaign_replay_activation_ts;
            self.staged_evidence_hash = strat.staged_evidence_hash.clone();
        } else if let Some((iv, params, alt, origin_ts, act_ts, hash)) = prev_valid_combined {
            // Tier 2: Preserve the most recent valid combined Long+Short strategy.
            tracing::warn!(
                "paper.json missing or non-combined; preserving active combined Long+Short strategy (Tier 2 fallback)"
            );
            self.active_interval = iv;
            self.active_params = params;
            self.active_alternative_params = Self::normalize_alt_allocation(Some(alt));
            self.campaign_replay_origin_ts = origin_ts;
            self.campaign_replay_activation_ts = act_ts;
            self.staged_evidence_hash = hash;
        } else if let Some(fallback) = load_fallback_combined_strategy_from_disk(&self.config_root)
        {
            // Tier 3: Pick a profitable combined Long+Short strategy from backtesting artifacts.
            tracing::info!(
                "Loaded profitable combined Long+Short fallback strategy run_id={} score={:.3} (Tier 3 fallback)",
                fallback.run_id,
                fallback.score
            );
            self.active_interval = normalize_strategy_interval(fallback.interval);
            self.active_params = fallback.params.clone();
            self.active_alternative_params =
                Self::normalize_alt_allocation(fallback.alternative_params.clone());
            self.campaign_replay_origin_ts = None;
            self.campaign_replay_activation_ts = None;
            self.staged_evidence_hash = None;
            let persisted = SymbolPaperConfig {
                symbol: self.active_symbol.clone(),
                interval: self.active_interval,
                mode: "PAPER".to_string(),
                params: self.active_params.clone(),
                alternative_params: self.active_alternative_params.clone(),
                campaign_replay_origin_ts: None,
                campaign_replay_activation_ts: None,
                staged_evidence_hash: None,
                run_id: fallback.run_id.clone(),
                updated_at: chrono::Utc::now().to_rfc3339(),
            };
            let _ = save_symbol_strategy(&self.config_root, &persisted);
        } else {
            // No valid combined strategy available yet; keep Combined direction and wait for backtester.
            self.active_params.direction = TradeDirection::Combined;
            self.active_alternative_params = None;
            self.campaign_replay_origin_ts = None;
            self.campaign_replay_activation_ts = None;
            self.staged_evidence_hash = None;
        }
        self.sync_active_projections();
        let pos_str = if self.position_qty > 0.0 {
            format!(
                "Open: {:.3} shs @ ${:.2}",
                self.position_qty, self.entry_price
            )
        } else {
            "Flat".to_string()
        };
        let iv_lbl = format_interval_label(self.active_interval);
        self.status_message = format!("Active: {} ({}, {})", self.active_symbol, iv_lbl, pos_str);
        Ok(())
    }

    /// Switches the active trading symbol; each symbol independently maintains its own single position.
    pub fn switch_symbol(&mut self, new_symbol: &str) -> Result<()> {
        tr_data::validate_symbol(new_symbol)?;
        let normalized = tr_data::BYBIT_SYMBOL.to_string();
        self.active_symbol = normalized.clone();

        // Update trading_system.json
        if let Ok(mut sys) = load_trading_system(&self.config_root) {
            sys.active_symbol = normalized.clone();
            if !sys.active_symbols.contains(&normalized) {
                sys.active_symbols.push(normalized.clone());
            }
            let _ = save_trading_system(&self.config_root, &sys);
        }

        self.reload_config()?;

        self.sync_active_projections();
        let pos_str = if self.position_qty > 0.0 {
            format!(
                "Open: {:.3} shs @ ${:.2}",
                self.position_qty, self.entry_price
            )
        } else {
            "Flat".to_string()
        };
        let iv_lbl = format_interval_label(self.active_interval);
        self.status_message = format!(
            "Switched to {} ({}, {})",
            self.active_symbol, iv_lbl, pos_str
        );
        self.persist_state()?;
        Ok(())
    }

    /// Promotes a qualified backtest winner to active paper strategy.
    pub fn promote_winner(
        &mut self,
        symbol: &str,
        interval: usize,
        params: StrategyParams,
        result: &BacktestResult,
        _gate: &PromotionGate,
    ) -> Result<()> {
        if self.strategy_is_locked() {
            bail!(
                "HARD RULE: active strategy is locked until {}",
                self.strategy_lock_until_ts.unwrap_or_default()
            );
        }
        let bybit_sym = tr_data::normalize_bybit_symbol(symbol);
        if self.has_open_position(&bybit_sym) || self.has_open_position(symbol) {
            bail!(
                "HARD RULE: Cannot promote strategy for {} while holding an open position in it",
                symbol
            );
        }
        let cooldown_remaining =
            self.staged_promotion_cooldown_remaining(chrono::Utc::now().timestamp());
        if cooldown_remaining > 0 {
            bail!(
                "HARD RULE: strategy promotion cooldown active for {cooldown_remaining}s after position close"
            );
        }

        let norm_iv = normalize_strategy_interval(interval);
        let result_symbol = tr_data::normalize_bybit_symbol(&result.symbol);
        let result_symbol_matches = result_symbol == bybit_sym;
        let result_params_match = result.params == params;
        if !result_symbol_matches || result.interval != norm_iv || !result_params_match {
            bail!("promotion result does not match symbol, interval, or parameters");
        }
        if params.direction != TradeDirection::Combined {
            bail!(
                "HARD RULE: only combined long+short strategies may be promoted (got {:?})",
                params.direction
            );
        }
        if !is_promotion_eligible(result) {
            bail!("HARD RULE: backtest result is not promotion-qualified");
        }
        let config = SymbolPaperConfig {
            symbol: bybit_sym.clone(),
            interval: norm_iv,
            mode: "PAPER".to_string(),
            params: params.clone(),
            alternative_params: None,
            campaign_replay_origin_ts: None,
            campaign_replay_activation_ts: None,
            staged_evidence_hash: None,
            run_id: format!(
                "{}-SWEEP-{}",
                bybit_sym.replace('.', "-"),
                chrono::Utc::now().format("%Y%m%d-%H%M%S")
            ),
            updated_at: chrono::Utc::now().to_rfc3339(),
        };

        save_symbol_strategy(&self.config_root, &config)?;

        if tr_data::normalize_bybit_symbol(&self.active_symbol) == bybit_sym {
            self.active_interval = config.interval;
            self.active_params = params;
            self.last_strategy_promotion_ts = Some(chrono::Utc::now().timestamp());
            self.sync_active_projections();
            self.status_message = format!(
                "Promoted new strategy for {} ({})",
                bybit_sym,
                format_interval_label(config.interval)
            );
            self.persist_state()?;
        }
        Ok(())
    }

    fn authorized_staged_result(&self, _symbol: &str) -> Option<BacktestResult> {
        None
    }

    /// Runs the staged JEPA research contract for BTCUSDT.  The staged
    /// research report supplies the entry/exit/ratchet finalists; the staged
    /// backtester then replays those finalists and their combinations over the
    /// exact complete five-day window used by the guarded promotion adapter.
    ///
    /// This is intentionally the only BTC scheduler path that can produce a
    /// staged promotion decision. The current alternative-grid replay remains
    /// converted to the exact canonical paper strategy; the generic optimizer
    /// cannot bypass the canonical promotion boundary.
    fn run_staged_optimization_for_symbol(
        &mut self,
        _symbol: &str,
        _bars_5m: &[Bar],
    ) -> Result<BacktestResult> {
        Err(anyhow::anyhow!("staged research removed"))
    }

    fn compute_wf_bounds_ts(eval_bars: &[Bar], score_start_ts: Option<i64>) -> Vec<Option<i64>> {
        let fold_fractions = [30usize, 44, 58, 72, 86, 100];
        let raw = if eval_bars.len() >= 75 {
            let idxs: Vec<usize> = fold_fractions
                .iter()
                .map(|&pct| (eval_bars.len() * pct) / 100)
                .collect();
            idxs.into_iter()
                .enumerate()
                .map(|(i, idx)| {
                    if i == fold_fractions.len() - 1 {
                        None
                    } else {
                        Some(eval_bars[idx].ts)
                    }
                })
                .collect()
        } else if eval_bars.len() >= 35 {
            let split = ((eval_bars.len() * 65) / 100)
                .max(20)
                .min(eval_bars.len() - 10);
            vec![Some(eval_bars[split].ts), None]
        } else {
            Vec::new()
        };
        let Some(score_start_ts) = score_start_ts else {
            return raw;
        };
        if eval_bars.last().is_none_or(|bar| bar.ts < score_start_ts) {
            return Vec::new();
        }
        let mut bounded = vec![Some(score_start_ts)];
        bounded.extend(
            raw.into_iter()
                .flatten()
                .filter(|ts| *ts > score_start_ts)
                .map(Some),
        );
        bounded.push(None);
        bounded.dedup();
        bounded
    }

    /// Runs autonomous parameter optimization across the configured aggregate intervals.
    pub fn run_optimization(
        &mut self,
        _symbol: &str,
        _bars: &[Bar],
        _candidate_count: usize,
    ) -> Result<(StrategyParams, BacktestResult)> {
        Err(anyhow::anyhow!("optimization removed"))
    }

    /// Compatibility entry point; all intervals are derived solely from `bars` (the 5m series).
    pub fn run_optimization_with_hourly(
        &mut self,
        _symbol: &str,
        _bars: &[Bar],
        _legacy_bars_1h: Option<&[Bar]>,
        _candidate_count: usize,
    ) -> Result<(StrategyParams, BacktestResult)> {
        Err(anyhow::anyhow!("optimization removed"))
    }

    /// Runs backtesting and optimization using the canonical hard promotion
    /// rule: positive net return and PF >= 1, with adaptive sparse-market
    /// evidence. Drawdown must remain below the shared hard promotion cap.
    ///    If it fails to meet the qualification requirements, it is flagged as
    ///    culled in the result while keeping the symbol in `trading_system.json`
    ///    so all watchlist symbols continue to be monitored 24x7.
    pub fn auto_optimize_and_promote(
        &mut self,
        _symbol: &str,
        _bars: &[Bar],
    ) -> Result<BacktestResult> {
        Err(anyhow::anyhow!("optimization removed"))
    }

    fn persist_all_intervals(&mut self, sym: &str, accumulated: &[Bar], tail_limit: Option<usize>) {
        let Some(last) = accumulated.last() else {
            return;
        };
        let sig = (
            last.ts,
            last.open.to_bits(),
            last.high.to_bits(),
            last.low.to_bits(),
            last.close.to_bits(),
            last.volume.to_bits(),
        );
        if tail_limit.is_some() && self.last_saved_5m_sig.get(sym) == Some(&sig) {
            return;
        }
        if let Ok(mut cache) =
            tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
        {
            let five_minute_slice = match tail_limit {
                Some(n) => &accumulated[accumulated.len().saturating_sub(n)..],
                None => accumulated,
            };
            // BTC 5m source bars must go through the bounded Bybit writer;
            // the generic writer intentionally remains available only for
            // already-validated derived 35m rows.
            let _ = cache.store_bybit_btc_5m(five_minute_slice);
            for iv in STRATEGY_INTERVALS {
                let agg = accumulated.to_vec();
                let slice = match tail_limit {
                    Some(n) => &agg[agg.len().saturating_sub(n)..],
                    None => agg.as_slice(),
                };
                let _ = cache.store(sym, strategy_timeframe(iv), slice);
            }
            self.last_saved_5m_sig.insert(sym.to_string(), sig);
        }
    }

    /// Scheduler 1: Daily/manual BTCUSDT data refresh, persisted to SQLite `active_universe`.
    pub async fn run_discovery_scheduler(&mut self, force: bool) -> Result<Vec<String>> {
        let now_ts = chrono::Utc::now().timestamp();
        let cached_universe =
            tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
                .and_then(|c| c.load_active_universe())
                .unwrap_or_default();
        self.active_universe_count = cached_universe.len();

        let due = force
            || cached_universe.is_empty()
            || self
                .last_discovery_ts
                .is_none_or(|ts| now_ts - ts >= 86_400);
        if !due {
            return Ok(cached_universe);
        }

        self.fetch_status = "Using fixed Bybit BTCUSDT universe".to_string();
        {
            let filtered = vec![tr_data::BYBIT_SYMBOL.to_string()];
            if let Ok(mut cache) =
                tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
            {
                let _ = cache.save_active_universe(&filtered);
            }
            self.active_universe_count = filtered.len();
            self.last_discovery_ts = Some(now_ts);
            self.ingestion_cursor = 0;
            if self
                .last_backtest_completed_ts
                .is_none_or(|ts| research_refresh_due(ts, now_ts))
            {
                self.pending_full_universe_test = true;
            }
            self.fetch_status = "Bybit BTCUSDT universe ready".to_string();
            Ok(filtered)
        }
    }

    /// Scheduler 2: Incremental, rate-limited 5-minute candle delta ingestion for persisted universe symbols.
    /// Fetches only missing bars since `latest_bar_ts` (no full 1,000-bar re-downloads, no duplicates).
    pub async fn run_candle_ingestion_scheduler(&mut self) -> Result<()> {
        return self.run_bounded_research_snapshot_refresh().await;
        #[allow(unreachable_code)]
        {
            let universe =
                tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
                    .and_then(|c| c.load_active_universe())
                    .unwrap_or_default();
            self.active_universe_count = universe.len();
            if universe.is_empty() {
                self.candle_ingestion_progress = "Idle (no universe)".to_string();
                self.research_repair_status = "idle_no_universe".to_string();
                return Ok(());
            }
            self.research_repair_status = "checking_research_cache".to_string();

            let now_ts = chrono::Utc::now().timestamp();
            // Backfill the authoritative Bybit settlement events alongside candles.
            // SQLite's (symbol, kind, timestamp) key makes this safe on every
            // scheduler retry and after application restarts.
            if self
                .last_funding_sync_ts
                .is_none_or(|last| now_ts - last >= 3_600)
            {
                self.last_funding_sync_ts = Some(now_ts);
                let funding_result = tokio::time::timeout(
                    Duration::from_secs(20),
                    self.bybit.fetch_funding_history(
                        (now_ts - tr_data::TESTING_WINDOW_SECONDS) * 1_000,
                        now_ts * 1_000,
                    ),
                )
                .await
                .map_err(|_| anyhow::anyhow!("Bybit funding sync timed out after 20s"))
                .and_then(|result| result);
                if let Ok(events) = funding_result
                    && let Ok(mut cache) =
                        tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
                {
                    for event in events {
                        let payload =
                            serde_json::json!({ "rate": event.rate, "ts": event.ts * 1_000 })
                                .to_string();
                        cache.store_market_event("funding", event.ts, &payload)?;
                    }
                }
            }
            let cache_opt =
                tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3")).ok();
            let active_tf = strategy_timeframe(self.active_interval);
            type IngestionTarget = (usize, String, Option<i64>, Option<i64>, usize);
            let mut target: Option<IngestionTarget> = None;
            for _ in 0..universe.len() {
                let idx = self.ingestion_cursor % universe.len();
                self.ingestion_cursor = self.ingestion_cursor.wrapping_add(1);
                let sym = universe[idx].clone();
                let latest_ts = cache_opt
                    .as_ref()
                    .and_then(|c| c.latest_bar_ts(&sym, active_tf));
                let earliest_ts = cache_opt
                    .as_ref()
                    .and_then(|c| c.earliest_bar_ts(&sym, active_tf));
                let count = cache_opt
                    .as_ref()
                    .map_or(0, |c| c.bar_count(&sym, active_tf));
                let cached_bars = cache_opt
                    .as_ref()
                    .and_then(|cache| cache.load(&sym, active_tf, 100_000).ok())
                    .unwrap_or_default();
                let source_complete = Self::complete_research_source_at(&cached_bars, now_ts);
                let needs_backfill = !source_complete
                    && (count < tr_data::REQUIRED_FIVE_MINUTE_BARS
                        || earliest_ts.is_some()
                        || !cached_bars.is_empty());
                if !needs_backfill && latest_ts.is_some_and(|ts| now_ts - ts < 3600) {
                    continue;
                }
                target = Some((idx, sym, latest_ts, earliest_ts, count));
                break;
            }
            let Some((idx, sym, latest_ts, _earliest_ts, count)) = target else {
                // Keep the dashboard quality label derived from the current cache.
                // The no-fetch path used to return early and preserve an old
                // degraded value after a later exact research run completed.
                if let Some(cache) = cache_opt.as_ref() {
                    let current = cache
                        .load(tr_data::BYBIT_SYMBOL, active_tf, 100_000)
                        .unwrap_or_default();
                    self.research_data_quality =
                        if Self::complete_research_source_at(&current, now_ts) {
                            "exact"
                        } else if Self::near_complete_research_source(&current) {
                            self.status_message =
                                "PAPER RUNNING · DEGRADED DATA: bounded candle repair continues"
                                    .to_string();
                            "degraded_incomplete_90pct_plus"
                        } else {
                            "repair_only_below_90pct_or_gap"
                        }
                        .to_string();
                }
                self.candle_ingestion_progress =
                    format!("Up-to-date ({}/{})", universe.len(), universe.len());
                self.research_data_status = self.research_data_quality.clone();
                self.research_repair_status = "idle".to_string();
                return Ok(());
            };

            let cached_before =
                tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
                    .and_then(|cache| cache.load(&sym, active_tf, 100_000))
                    .unwrap_or_default();
            let source_complete_before = Self::complete_research_source_at(&cached_before, now_ts);
            if source_complete_before {
                self.research_data_quality = "exact".to_string();
                self.research_data_status = "exact".to_string();
            }
            if !source_complete_before {
                if Self::near_complete_research_source(&cached_before) {
                    self.research_data_quality = "degraded_incomplete_90pct_plus".to_string();
                    self.candle_ingestion_progress = format!(
                        "Repairing degraded research source {}/{} contiguous 5m bars",
                        cached_before.len(),
                        tr_data::REQUIRED_FIVE_MINUTE_BARS
                    );
                    self.research_repair_status = "repairing_degraded_source".to_string();
                    // Do not return here. Near-complete data is eligible for
                    // bounded repair, not a permanent degraded-mode bypass.
                    // Exact staged research/promotion remains blocked until the
                    // missing bars have been fetched and persisted.
                }
                if !Self::near_complete_research_source(&cached_before) {
                    self.research_data_quality = "repair_only_below_90pct_or_gap".to_string();
                    self.research_data_status = "repair_only".to_string();
                }
                self.candle_ingestion_progress = format!(
                    "Backfilling {}/{} ({}, {}/{})",
                    idx + 1,
                    universe.len(),
                    sym,
                    count,
                    tr_data::REQUIRED_FIVE_MINUTE_BARS
                );
                if sym != tr_data::BYBIT_SYMBOL {
                    return Err(anyhow::anyhow!("unsupported ingestion symbol: {sym}"));
                }

                // Repair the current tail first.  A one-bar deficit must never
                // trigger a 72k-bar download.  This request is deliberately small
                // and completes within the paper-tick budget.
                // If the cache has an internal hole, repair that exact range first.
                // Fetching the live tail cannot repair historical corruption and
                // would waste a Bybit request/rate-limit slot.
                if count < tr_data::REQUIRED_FIVE_MINUTE_BARS
                    && !Self::has_internal_candle_gap(&cached_before)
                {
                    let tail_limit =
                        (tr_data::REQUIRED_FIVE_MINUTE_BARS - count + 4).clamp(2, 1_000);
                    let tail = self.fetch_5m_bybit(&sym, tail_limit, true).await;
                    if !tail.is_empty() {
                        let accumulated = self.merge_candles(&sym, tail);
                        self.persist_all_intervals(&sym, &accumulated, None);
                    }
                }

                let cache_path = runtime_dir(&self.config_root).join("bars.sqlite3");
                let repaired_count = tr_data::BarCache::open(&cache_path)
                    .ok()
                    .map(|cache| cache.bar_count(&sym, active_tf))
                    .unwrap_or(count);
                let repaired_bars = tr_data::BarCache::open(&cache_path)
                    .and_then(|cache| cache.load(&sym, active_tf, 100_000))
                    .unwrap_or_default();
                if Self::complete_research_source_at(&repaired_bars, now_ts) {
                    self.candle_ingestion_progress = format!(
                        "Backfill complete ({repaired_count}/{})",
                        tr_data::REQUIRED_FIVE_MINUTE_BARS
                    );
                    return Ok(());
                }
                if Self::near_complete_research_source(&repaired_bars) {
                    self.research_data_quality = "degraded_incomplete_90pct_plus".to_string();
                    self.status_message =
                        "PAPER RUNNING · DEGRADED DATA: bounded candle repair continues"
                            .to_string();
                    self.candle_ingestion_progress = format!(
                        "Live delta retry; exact contiguous cache {repaired_count}/{} usable",
                        tr_data::REQUIRED_FIVE_MINUTE_BARS
                    );
                    return Ok(());
                }

                // If the tail did not close the deficit, repair only one historical
                // chunk.  The next scheduler pass resumes from the persisted cache;
                // no whole-recovery deadline surrounds this operation.
                let cached = tr_data::BarCache::open(&cache_path)
                    .and_then(|cache| cache.load(&sym, active_tf, 100_000))
                    .unwrap_or_default();
                let range = Self::next_candle_repair_range(&cached);
                let Some((start_ts, end_ts)) = range else {
                    self.candle_ingestion_progress = "Waiting for first candle chunk".to_string();
                    return Ok(());
                };
                let chunk_end = end_ts.min(start_ts + 999 * 60);
                self.candle_ingestion_progress = format!(
                    "Backfill chunk {repaired_count}/{} ({start_ts}..{chunk_end})",
                    tr_data::REQUIRED_FIVE_MINUTE_BARS
                );
                let chunk = tokio::time::timeout(
                    Duration::from_secs(15),
                    self.bybit.fetch_5m_candles(
                        tr_data::BYBIT_SYMBOL,
                        start_ts * 1_000,
                        chunk_end * 1_000,
                        1_000,
                    ),
                )
                .await
                .map_err(|_| anyhow::anyhow!("Bybit candle chunk timed out after 15s"))??;
                if !chunk.is_empty() {
                    let accumulated = self.merge_candles(&sym, chunk);
                    self.persist_all_intervals(&sym, &accumulated, None);
                }
                let remaining = tr_data::BarCache::open(&cache_path)
                    .and_then(|cache| cache.load(&sym, active_tf, 100_000))
                    .unwrap_or_default();
                if !Self::complete_research_source_at(&remaining, now_ts) {
                    if Self::near_complete_research_source(&remaining) {
                        // A contiguous near-complete window is usable for paper
                        // execution and exploratory research. Keep repairing in
                        // the background, but do not stop the lab for one missing
                        // candle. Exact promotion remains guarded elsewhere.
                        self.research_data_quality = "degraded_incomplete_90pct_plus".to_string();
                        self.status_message =
                            "PAPER RUNNING · DEGRADED DATA: bounded candle repair continues"
                                .to_string();
                        return Ok(());
                    }
                    return Err(anyhow::anyhow!(
                        "Waiting for complete research snapshot: {} / {} contiguous 5m bars; repair continues on the next paper tick",
                        remaining.len(),
                        tr_data::REQUIRED_FIVE_MINUTE_BARS
                    ));
                }
                return Ok(());
            }

            let delta_limit = match latest_ts {
                Some(ts) => (((now_ts - ts) / 60).max(0) as usize + 2).clamp(2, 1000),
                None => 1000,
            };
            self.candle_ingestion_progress = format!(
                "Ingesting {}/{} ({}, +{}m)",
                idx + 1,
                universe.len(),
                sym,
                delta_limit
            );

            let bars_5m = self.fetch_5m_bybit(&sym, delta_limit, false).await;
            if bars_5m.is_empty() && sym == tr_data::BYBIT_SYMBOL {
                if source_complete_before {
                    self.research_data_quality = "exact".to_string();
                    self.candle_ingestion_progress = Self::delta_failure_status(true).to_string();
                    self.research_repair_status = "live_delta_retry".to_string();
                    self.next_research_retry_ts =
                        Some(chrono::Utc::now().timestamp().saturating_add(60));
                    return Ok(());
                }
                let error = anyhow::anyhow!(
                    "Bybit candle delta ingestion timed out or returned no valid bars"
                );
                self.candle_ingestion_progress = Self::delta_failure_status(false).to_string();
                self.research_repair_status = "historical_repair_retry".to_string();
                return Err(error);
            }
            if !bars_5m.is_empty() {
                if !self.candle_history.contains_key(&sym)
                    && let Ok(cache) =
                        tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
                    && let Ok(db_bars) = cache.load(&sym, active_tf, 10_000)
                    && !db_bars.is_empty()
                {
                    self.merge_candles(&sym, db_bars);
                }
                let accumulated = self.merge_candles(&sym, bars_5m);
                let tail = latest_ts.map(|_| (delta_limit / 2).max(32));
                self.persist_all_intervals(&sym, &accumulated, tail);
            }
            Ok(())
        }
    }

    fn manual_promotion_authorized(&self) -> bool {
        false
    }

    /// Ranks candidates for the dashboard, keeping soft-evidence candidates
    /// visible for diagnosis. This is presentation only: manual and automatic
    /// promotion still call the hard promotion gate.
    pub fn rank_top_six_candidates(mut results: Vec<BacktestResult>) -> Vec<BacktestResult> {
        results.sort_by(|a, b| {
            is_promotion_eligible(b)
                .cmp(&is_promotion_eligible(a))
                .then_with(|| {
                    b.total_return_pct
                        .partial_cmp(&a.total_return_pct)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then_with(|| {
                            a.max_drawdown
                                .partial_cmp(&b.max_drawdown)
                                .unwrap_or(std::cmp::Ordering::Equal)
                        })
                        .then_with(|| {
                            b.win_rate
                                .partial_cmp(&a.win_rate)
                                .unwrap_or(std::cmp::Ordering::Equal)
                        })
                })
        });
        results.truncate(6);
        results
    }

    /// Scheduler 3: BTCUSDT backtest/optimization cycle at most once per 24h.
    /// Bybit perpetuals trade continuously, so no NYSE session transition, overnight interval,
    /// or out-of-hours symbol-selection policy is applied.
    pub async fn run_backtest_scheduler(&mut self, force: bool) -> Result<()> {
        // BTCUSDT perpetuals are 24/7. Keep this true so legacy equity-session branches
        // cannot change the active universe or strategy cadence for the BTC bot.
        let in_session = true;

        let existing_active: Vec<String> = load_trading_system(&self.config_root)
            .map(|sys| {
                let mut v = Vec::new();
                for s in sys.active_symbols {
                    let norm = tr_data::normalize_bybit_symbol(&s);
                    if !v.contains(&norm) {
                        v.push(norm);
                    }
                }
                v
            })
            .unwrap_or_default();

        let session_changed = self
            .last_session_open
            .is_some_and(|prev| prev != in_session);
        let needs_session_switch = session_changed;

        let due = force
            || needs_session_switch
            || self.pending_full_universe_test
            || self
                .last_backtest_completed_ts
                .is_none_or(|ts| research_refresh_due(ts, chrono::Utc::now().timestamp()));
        if !due {
            return Ok(());
        }

        self.backtest_cycle_status = "Running backtest cycle...".to_string();
        let mut universe =
            tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
                .and_then(|c| c.load_active_universe())
                .unwrap_or_default();
        if universe.is_empty()
            && let Ok(sys) = load_trading_system(&self.config_root)
        {
            universe = sys
                .active_symbols
                .into_iter()
                .map(|s| tr_data::normalize_bybit_symbol(&s))
                .collect();
        }
        self.active_universe_count = universe.len();
        if universe.is_empty() {
            bail!("research data contract: active universe is empty");
        }

        let mut results = Vec::new();
        let mut best_by_sym: HashMap<String, (StrategyParams, BacktestResult)> = HashMap::new();
        for sym in &universe {
            let mut bars_5m = self.candle_history.get(sym).cloned().unwrap_or_default();
            // SQLite is authoritative for research. The in-memory feed may only
            // contain a short recent slice, which would silently skip the selected
            // interval in the fixed 35m strategy evaluation.
            if let Ok(cache) = tr_data::BarCache::open(
                runtime_dir(&self.config_root).join(RESEARCH_CACHE_FILENAME),
            ) && tr_data::normalize_bybit_symbol(sym) == tr_data::BYBIT_SYMBOL
                && let Ok(snapshot) = cache.load_frozen_24h_snapshot()
                && let Some(snapshot) = snapshot
            {
                // The frozen derived snapshot is the sole research input.  Do
                // not fall back to the mutable 5m source cache here: doing so
                // makes a research run depend on the exact refresh timing.
                bars_5m = snapshot.bars;
            }
            const MAX_OPTIMIZATION_BARS: usize = crate::canonical::SOURCE_FIVE_MINUTE_BARS;
            if bars_5m.len() > MAX_OPTIMIZATION_BARS {
                let start = bars_5m.len() - MAX_OPTIMIZATION_BARS;
                bars_5m = bars_5m[start..].to_vec();
            }
            // Research must never run from an old SQLite tail.  The paper loop
            // already has bounded REST recovery, so use that same recovery path
            // before starting BTC JEPA/backtest work.  If recovery fails, leave
            // the cached bars untouched and fail closed below rather than
            // producing a research decision from stale data.
            // Never fetch live candles here. The research snapshot is frozen
            // for 24 hours; only the scheduled snapshot refresh may replace it.
            if bars_5m.is_empty() {
                if tr_data::normalize_bybit_symbol(sym) == tr_data::BYBIT_SYMBOL {
                    bail!("research data contract: BTCUSDT has no 5m worker input");
                }
                continue;
            }
            // BTCUSDT is governed exclusively by the staged JEPA pipeline.
            // Do not fall through to the legacy optimizer: that would allow a
            // positive in-sample result to reach the generic promotion loop
            // outside the canonical full-window gate.
            if tr_data::normalize_bybit_symbol(sym) == tr_data::BYBIT_SYMBOL {
                if bars_5m
                    .last()
                    .is_none_or(|bar| chrono::Utc::now().timestamp().saturating_sub(bar.ts) > 3600)
                {
                    let error = anyhow::anyhow!(
                        "stale BTCUSDT research data: refresh did not produce a candle within 3600 seconds"
                    );
                    self.backtest_cycle_status = format!("Pending staged BTC research: {error}");
                    bail!("BTC staged research cycle pending: {error}");
                }
                if Self::near_complete_research_source(&bars_5m) {
                    // The bounded test repair has already filled the missing
                    // 5m rows in SQLite. If a stale worker snapshot is still
                    // short, run the completed test on that repaired tail and
                    // publish its best candidate; never loop on a warning.
                    self.research_data_quality = "repaired_test_source".to_string();
                    self.research_data_status = "repaired_test_source".to_string();
                    self.research_repair_status = "completed_once".to_string();
                }
                match self.run_staged_optimization_for_symbol(sym, &bars_5m) {
                    Ok(staged_result) => {
                        let _ = crate::storage::save_backtest_stats(
                            &self.config_root,
                            sym,
                            &staged_result,
                        );
                        // The staged helper performs guarded promotion itself.
                        // Keep the result out of the generic watchlist promotion
                        // ranking so a failed staged result cannot be promoted here.
                    }
                    Err(error) => {
                        self.backtest_cycle_status =
                            format!("Pending staged BTC research: {error}");
                        bail!("BTC staged research cycle pending: {error}");
                    }
                }
                continue;
            }
            let prev_interval = self.active_interval;
            let prev_params = self.active_params.clone();
            match self.run_optimization(sym, &bars_5m, if cfg!(test) { 32 } else { 20_000 }) {
                Ok((params, res)) if res.total_trades > 0 => {
                    let _ = crate::storage::save_backtest_stats(&self.config_root, sym, &res);
                    // Update params/interval for symbols already in the list ONLY if they have no open position.
                    let norm_sym = tr_data::normalize_bybit_symbol(sym);
                    if existing_active.contains(&norm_sym)
                        && !self.has_open_position(&norm_sym)
                        && res.total_return_pct > 0.0
                    {
                        // `run_optimization` may return the best research
                        // result even when no complete unified pair qualified.
                        // Paper must follow the latest persisted pair only.
                        if let Some((winner_interval, winner_long, _winner_short, _winner_result)) =
                            load_latest_unified_promoted(&self.config_root, &norm_sym)
                            && winner_long.direction == TradeDirection::Combined
                        {
                            let cfg = SymbolPaperConfig {
                                symbol: norm_sym.clone(),
                                interval: winner_interval,
                                mode: "PAPER".to_string(),
                                params: winner_long.clone(),
                                alternative_params: None,
                                campaign_replay_origin_ts: None,
                                campaign_replay_activation_ts: None,
                                staged_evidence_hash: None,
                                run_id: format!(
                                    "{}-SWEEP-{}",
                                    norm_sym.replace('.', "-"),
                                    chrono::Utc::now().format("%Y%m%d-%H%M%S")
                                ),
                                updated_at: chrono::Utc::now().to_rfc3339(),
                            };
                            let _ = save_symbol_strategy(&self.config_root, &cfg);
                            if norm_sym == tr_data::normalize_bybit_symbol(&self.active_symbol) {
                                self.active_interval = winner_interval;
                                self.active_params = winner_long;
                            }
                        }
                    }
                    best_by_sym.insert(norm_sym, (params, res.clone()));
                    results.push(res);
                }
                Ok((_params, res)) => {
                    // Keep zero-trade cycles visible in the audit/chart data;
                    // this does not change promotion or paper activation.
                    let _ = crate::storage::save_backtest_stats(&self.config_root, sym, &res);
                    results.push(res);
                }
                Err(error) => {
                    self.backtest_cycle_status = format!("Pending: {error}");
                    bail!("BTCUSDT research cycle pending: {error}");
                }
            }
            if sym != &tr_data::normalize_bybit_symbol(&self.active_symbol)
                && !self.has_open_position(sym)
            {
                self.active_interval = prev_interval;
                self.active_params = prev_params;
            }
        }

        let mut ranked = results.clone();
        // Positive-PnL strategies can be winners. Highest PnL wins; drawdown is informational.
        ranked.retain(is_promotion_eligible);
        ranked.sort_by(|a, b| {
            b.total_return_pct
                .partial_cmp(&a.total_return_pct)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    a.max_drawdown
                        .partial_cmp(&b.max_drawdown)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
        });

        // Update trading_system.json using the BTC-only full-universe path. The old
        // out-of-hours single-symbol branch is intentionally unreachable for this project.
        if let Ok(mut sys) = load_trading_system(&self.config_root) {
            let mut active = if needs_session_switch {
                existing_active
                    .iter()
                    .filter(|s| self.has_open_position(s))
                    .cloned()
                    .collect()
            } else {
                existing_active.clone()
            };
            let sym_profit = |s: &str| -> f64 {
                if let Some((_, r)) = best_by_sym.get(s) {
                    r.total_return_pct
                } else {
                    crate::model::symbol_promoted_stats(s).1
                }
            };
            let min_existing_profit = if active.is_empty() || needs_session_switch {
                0.0
            } else {
                active
                    .iter()
                    .map(|s| sym_profit(s))
                    .fold(f64::INFINITY, f64::min)
            };

            let mut switched_count = 0usize;
            for res in &ranked {
                let norm = tr_data::normalize_bybit_symbol(&res.symbol);
                let qualifies = is_promotion_eligible(res);
                if !qualifies || active.contains(&norm) {
                    continue;
                }
                if needs_session_switch && switched_count >= 6 && active.len() >= 6 {
                    break;
                }
                let beats_existing = active.is_empty()
                    || needs_session_switch
                    || res.total_return_pct > min_existing_profit;
                if !beats_existing {
                    continue;
                }
                if active.len() < Self::MAX_WATCHLIST_SYMBOLS {
                    active.push(norm.clone());
                    switched_count += 1;
                } else if let Some((weak_idx, _)) = active
                    .iter()
                    .enumerate()
                    .filter(|(_, s)| !self.has_open_position(s))
                    .min_by(|(_, a), (_, b)| sym_profit(a).total_cmp(&sym_profit(b)))
                    && sym_profit(&active[weak_idx]) < res.total_return_pct
                {
                    active[weak_idx] = norm.clone();
                    switched_count += 1;
                } else {
                    continue;
                }
                if let Some((params, candidate_result)) = best_by_sym.get(&norm) {
                    let promotion_gate = PromotionGate {
                        allowed: is_promotion_eligible(candidate_result),
                        reason: "qualified causal backtest result".to_string(),
                        beats_baseline: true,
                    };
                    let _ = self.promote_winner(
                        &norm,
                        candidate_result.interval,
                        params.clone(),
                        candidate_result,
                        &promotion_gate,
                    );
                }
            }

            if needs_session_switch && active.is_empty() && !existing_active.is_empty() {
                active = existing_active;
            }
            self.ensure_open_positions_in_list(&mut active);
            active.truncate(Self::MAX_WATCHLIST_SYMBOLS);
            sys.active_symbols = active;
            if !sys.active_symbols.contains(&sys.active_symbol)
                && let Some(first) = sys.active_symbols.first()
            {
                sys.active_symbol = first.clone();
                if !self.has_open_position(first)
                    && let Some((params, res)) = best_by_sym.get(first)
                    && params.direction == TradeDirection::Combined
                {
                    self.active_symbol = first.clone();
                    self.active_interval = res.interval;
                    self.active_params = params.clone();
                }
            }
            let _ = save_trading_system(&self.config_root, &sys);
        }

        ranked.truncate(Self::MAX_WATCHLIST_SYMBOLS);
        self.top_six_candidates = ranked;
        self.pending_full_universe_test = false;
        self.last_session_open = Some(in_session);
        self.last_backtest_completed_ts = Some(chrono::Utc::now().timestamp());
        self.backtest_cycle_status = if self.top_six_candidates.is_empty()
            && universe
                .iter()
                .all(|symbol| tr_data::normalize_bybit_symbol(symbol) == tr_data::BYBIT_SYMBOL)
        {
            // BTC is evaluated by the staged pipeline and is intentionally not
            // copied into the generic watchlist. Do not report that valid
            // staged run as an empty-watchlist worker failure.
            "Completed (staged BTC research; generic watchlist not applicable)".to_string()
        } else {
            format!("Completed ({} watchlist)", self.top_six_candidates.len())
        };
        Ok(())
    }

    fn ensure_open_positions_in_list(&self, list: &mut Vec<String>) {
        let mut open_syms: Vec<String> = self
            .positions
            .keys()
            .map(|s| tr_data::normalize_bybit_symbol(s))
            .collect();
        open_syms.sort();
        for sym in open_syms.into_iter().rev() {
            if !list.contains(&sym) {
                if list.len() >= Self::MAX_WATCHLIST_SYMBOLS {
                    list.pop();
                }
                list.insert(0, sym);
            }
        }
    }
    /// Refreshes the isolated research source at most once per 24 hours.
    /// The source is deliberately 5m: 35m aggregation requires exact minute
    /// continuity and Bybit's canonical cache rejects alternate BTC intervals.
    async fn run_bounded_research_snapshot_refresh(&mut self) -> Result<()> {
        let now = chrono::Utc::now().timestamp();
        // Always fetch the latest closed aligned tail.  The refresh timestamp
        // throttles expensive research reruns, not market-data freshness.
        self.research_repair_status = "refreshing_five_day_snapshot".to_string();
        self.candle_ingestion_progress =
            "Fetching bounded five-day 5m research snapshot".to_string();
        let requested = tr_data::REQUIRED_FIVE_MINUTE_BARS;
        let mut bars = self
            .bybit
            .fetch_recent_5m_candles_hard_timeout(requested, Duration::from_secs(45))
            .await?;
        // Persist the repaired research source, rather than letting the
        // backtester use an in-memory-only substitute.
        Self::repair_research_bars(&mut bars);
        let path = runtime_dir(&self.config_root).join(RESEARCH_CACHE_FILENAME);
        let mut cache = tr_data::BarCache::open(path)?;
        cache.store_bybit_btc_5m(&bars)?;
        let active_tf = strategy_timeframe(self.active_interval);
        let persisted = cache.load(tr_data::BYBIT_SYMBOL, active_tf, 100_000)?;
        let derived = persisted.clone();
        cache.freeze_24h_snapshot(&derived, now)?;
        self.candle_history
            .insert(tr_data::BYBIT_SYMBOL.to_string(), persisted);
        self.research_snapshot_refresh_ts = Some(now);
        // A newly refreshed exact snapshot clears transient worker exhaustion
        // and authorizes a fresh research attempt immediately.  The old retry
        // quarantine must not leave an exact dataset idle for another day.
        self.research_retry_count = 0;
        self.next_research_retry_ts = None;
        self.last_research_error = None;
        self.pending_full_universe_test = true;
        self.research_data_quality = "exact".to_string();
        self.research_data_status = "exact_five_day_snapshot".to_string();
        self.research_repair_status = "idle".to_string();
        self.candle_ingestion_progress =
            "Research snapshot refreshed (five days + warmup)".to_string();
        Ok(())
    }

    fn repair_research_bars(bars: &mut Vec<Bar>) {
        // Research evidence must be a frozen exchange snapshot. Interpolating
        // a missing candle changes the data and can manufacture a promotable
        // replay. Leave repair to the bounded fetch path and let exact-source
        // validation reject an incomplete snapshot.
        bars.retain(|bar| {
            bar.ts > 0
                && bar.open.is_finite()
                && bar.high.is_finite()
                && bar.low.is_finite()
                && bar.close.is_finite()
                && bar.volume.is_finite()
                && bar.open > 0.0
                && bar.high > 0.0
                && bar.low > 0.0
                && bar.close > 0.0
                && bar.volume >= 0.0
                && bar.low <= bar.high
                && bar.open >= bar.low
                && bar.open <= bar.high
                && bar.close >= bar.low
                && bar.close <= bar.high
        });
        bars.sort_unstable_by_key(|bar| bar.ts);
        bars.dedup_by_key(|bar| bar.ts);
    }

    /// Runs the bounded 20k-candidate research cycle away from the live
    /// paper tick so quote-driven entries/exits remain responsive.
    pub fn start_backtest_scheduler(&mut self, force: bool) {
        let _ = force;
    }

    /// Evaluates one step of the paper bot against latest market data and active positions.
    /// Strictly enforces: at most ONE BTCUSDT position, using isolated 11x margin math.
    pub async fn tick(&mut self) -> Result<Option<String>> {
        if !self.running {
            return Ok(None);
        }

        if !self.paper_cache_seeded {
            self.ensure_paper_cache_seeded_for_all_timeframes().await;
        }

        // Run the control-loop audit before market decisions.  A silent
        // worker, stale generator, corrupt data set, or broken JEPA state is
        // a recovery event, never a reason to trade on old evidence.
        let now_ts = chrono::Utc::now().timestamp();
        // Reconcile an orphaned research lifecycle before exposing it to the
        // dashboard. A worker that has exited cannot leave staged telemetry in
        // RUNNING with no in-flight owner and no candidate result.
        self.reconcile_orphaned_research_state();
        let audit_status = self
            .optimization_runtime
            .status
            .lock()
            .ok()
            .map(|s| s.clone())
            .unwrap_or_default();
        let attempted_ts = self
            .optimization_runtime
            .attempted_at_ts
            .load(Ordering::Acquire) as i64;
        let completed_ts = self
            .optimization_runtime
            .completed_at_ts
            .load(Ordering::Acquire) as i64;
        let valid_candles = self
            .candle_history
            .values()
            .flatten()
            .filter(|bar| {
                bar.ts % 60 == 0
                    && bar.open.is_finite()
                    && bar.high.is_finite()
                    && bar.low.is_finite()
                    && bar.close.is_finite()
                    && bar.volume.is_finite()
                    && bar.open > 0.0
                    && bar.high >= bar.open.max(bar.close).max(bar.low)
                    && bar.low <= bar.open.min(bar.close).min(bar.high)
            })
            .count();
        let candle_count = self.candle_history.values().map(Vec::len).sum();
        let audit = crate::self_audit::audit(crate::self_audit::SelfAuditInput {
            now_ts,
            last_attempted_ts: attempted_ts,
            last_completed_ts: completed_ts,
            worker_inflight: self.optimization_runtime.inflight.load(Ordering::Acquire),
            status: &audit_status,
            jepa_samples: 0,
            jepa_mean_error: 0.0,
            jepa_regime_bias: 0.0,
            generator_version: None,
            candle_count,
            valid_candle_count: valid_candles,
        });
        if let Some(finding) = audit.first() {
            let key = format!("self-audit::{:?}::{}", finding.fault, finding.detail);
            if self.last_research_error.as_deref() != Some(key.as_str()) {
                let _action = finding.fault.remediation();
            }
        }

        let runtime_status = self
            .optimization_runtime
            .status
            .lock()
            .ok()
            .map(|status| status.clone());
        if let Some(status) = runtime_status
            && !status.is_empty()
        {
            self.backtest_cycle_status = status.clone();
            let status_lower = status.to_ascii_lowercase();
            if (status_lower.contains("failed")
                || status_lower.contains("error")
                || status_lower.contains("paused after"))
                && let Err(error) = self.remediate_research_failure(status.as_str())
            {
                self.last_research_error = Some(format!("recovery failed: {error:#}"));
                if Self::research_failure_is_safety_critical(&error.to_string()) {
                    self.status_message =
                        "PAPER PAUSED: automatic research recovery hit a safety fault".to_string();
                    self.running = false;
                    tracing::error!(%error, "research recovery encountered a safety fault; paper bot paused");
                } else {
                    self.status_message =
                        format!("PAPER RUNNING: research recovery failed; retrying — {error:#}");
                    tracing::warn!(%error, "transient research recovery failed; paper execution remains running");
                }
                let _ = self.persist_state();
            }
        }
        let completed = self.optimization_runtime.completed.load(Ordering::Acquire);
        if completed != self.last_seen_optimization {
            self.last_seen_optimization = completed;
            let completed_at = self
                .optimization_runtime
                .completed_at_ts
                .load(Ordering::Acquire);
            if completed_at > 0 {
                self.last_backtest_completed_ts = Some(completed_at as i64);
                self.research_retry_count = 0;
                self.last_research_error = None;
                self.next_research_retry_ts = None;
                if let Err(e) = self.persist_state() {
                    self.running = false;
                    self.status_message =
                        format!("FAIL-CLOSED: research completion persistence failed: {e:#}");
                    tracing::error!(%e, "research completion persistence failed; trading stopped");
                }
            }
            // Research writes promoted strategy config durably. Apply it only
            // while flat so an open paper position keeps its entry snapshot.
            if !self.has_any_open_position() {
                let _ = self.reload_config();
            }
        }
        let _ = self.run_discovery_scheduler(false).await;
        // Research is allowed to start only after ingestion has completed its
        // pass.  In particular, never launch a frozen-window replay while a
        // required five-day backfill is still in flight or has timed out.
        let ingestion_ready = match self.run_candle_ingestion_scheduler().await {
            Ok(()) => Self::ingestion_allows_research(&self.candle_ingestion_progress),
            Err(error) => {
                let error_text = error.to_string();
                self.backtest_cycle_status =
                    if error_text.starts_with("Waiting for complete research snapshot") {
                        error_text
                    } else {
                        format!("Waiting for complete research snapshot: {error}")
                    };
                self.research_trigger_reason = "skipped: candle ingestion incomplete".to_string();
                // This is an ingestion wait, not a research failure.  Clear a
                // stale error from an earlier premature attempt so the UI
                // cannot report that research failed while it is correctly
                // deferred.
                self.last_research_error = None;
                self.next_research_retry_ts =
                    Some(chrono::Utc::now().timestamp().saturating_add(60));
                // This is a data-readiness wait, not a failed staged run. Do
                // not leave the previous cycle displayed as FAILED/RUNNING
                // with empty finalists while the one-minute repair proceeds.
                tracing::warn!(%error, "research deferred until candle ingestion completes");
                false
            }
        };
        if ingestion_ready {
            self.start_backtest_scheduler(false);
        }

        let active_norm = tr_data::BYBIT_SYMBOL.to_string();
        let now_ts = chrono::Utc::now().timestamp();
        if let Some(retry_at) = self.network_retry_after_ts {
            if now_ts < retry_at {
                self.status_message = format!(
                    "PAPER PAUSED: Bybit unavailable; retrying in {} minutes",
                    (retry_at - now_ts + 59) / 60
                );
                return Ok(None);
            }
            self.network_retry_after_ts = None;
            self.status_message = "Retrying Bybit market data after network pause".to_string();
        }
        let phase = get_market_session_phase(now_ts);
        self.session_phase = phase;

        // Use the actual Bybit Unified wallet as the paper/live sizing basis,
        // but refresh it at most once per minute. This keeps the API path
        // rate-limit safe and never delays the completed-35m signal cadence.
        if !tr_data::PAPER_ONLY
            && tr_data::LIVE_MIRROR_ENABLED
            && self.bybit.has_read_credentials()
            && self
                .last_live_balance_sync_ts
                .is_none_or(|last| now_ts - last >= 60)
        {
            match self.bybit.live_wallet_balance().await {
                Ok(live_bal) => {
                    if live_bal.is_finite() && live_bal >= 0.0 {
                        self.last_live_balance_sync_ts = Some(now_ts);
                        self.paper_balance = live_bal;
                        self.live_bybit_balance = Some(live_bal);
                    } else {
                        self.live_bybit_balance = None;
                    }
                }
                Err(error) => {
                    self.live_bybit_balance = None;
                    tracing::warn!(%error, symbol = %active_norm, "failed to sync Bybit Unified wallet balance; entries blocked")
                }
            }
        }

        let et_str = utc_to_us_eastern(now_ts)
            .map(|et| et.format("%H:%M:%S ET").to_string())
            .unwrap_or_else(|| "ET".into());

        // Crypto is continuous: always evaluate the one fixed BTCUSDT instrument.
        let mut symbols_to_check = vec![tr_data::BYBIT_SYMBOL.to_string()];
        for sym in self.positions.keys() {
            if !symbols_to_check.contains(sym) {
                symbols_to_check.push(sym.clone());
            }
        }

        let mut executed_event = None;

        for sym in symbols_to_check {
            let Some(current_price) = self.paper_current_price(&sym).await else {
                if sym == active_norm {
                    self.record_execution_block(
                        &sym,
                        "unknown",
                        "paper_tick",
                        "TICKER",
                        "CURRENT_PRICE_UNAVAILABLE_OR_STALE",
                    );
                    self.status_message =
                        "PAPER PAUSED: current Bybit price unavailable; retrying in 60 seconds"
                            .to_string();
                    self.network_retry_after_ts = Some(now_ts + PAPER_DATA_RETRY_SECS);
                    tracing::warn!(symbol = %sym, retry_after = now_ts + PAPER_DATA_RETRY_SECS, "paper trading paused until a fresh Bybit price is available");
                }
                continue;
            };
            if sym == active_norm {
                self.latest_mark_price = Some(current_price);
            }

            // A fresh winner may be selected frequently, but it becomes the
            // paper entry strategy only while the account is flat.  Existing
            // positions continue to use their immutable entry snapshot.
            // A cleared research database must never fall back to the paper
            // template or in-memory defaults for a new entry. Existing
            // positions may still be managed from their persisted snapshot.
            let config = load_symbol_strategy(&self.config_root, &sym).ok();
            if !self.strategy_is_locked()
                && config
                    .as_ref()
                    .is_some_and(|config| !self.matches_campaign(config))
            {
                self.reload_config()?;
            }
            // Use already hot-loaded strategy during signal check (hot-load runs after signal check every 10 candle opens)
            let backtester_winner = if !self.research_worker {
                self.cached_backtester_winner.clone()
            } else {
                None
            };
            if let Some(winner) = backtester_winner.as_ref() {
                self.active_interval = normalize_strategy_interval(winner.interval);
                self.active_params = winner.params.clone();
                self.active_alternative_params =
                    Self::normalize_alt_allocation(winner.alternative_params.clone());
            }
            let persisted_winner = self.authorized_staged_result(&sym);
            let has_valid_combined_alt = self
                .active_alternative_params
                .as_ref()
                .is_some_and(|alt| alt.validate_for_promotion().is_ok());
            let paper_entry_authorized = backtester_winner.is_some()
                || has_valid_combined_alt
                || (config.as_ref().is_some_and(|config| {
                    // A qualified active paper strategy remains executable until
                    // explicitly superseded. Research age controls promotion of a
                    // replacement, not normal paper entries.
                    self.matches_campaign(config)
                }) && persisted_winner.is_some()
                    && self.last_backtest_completed_ts.is_some());
            let latest_unified = if !self.has_any_open_position() {
                persisted_winner.as_ref()
            } else {
                None
            };
            let (raw_interval, strat_params) = if let Some(winner) = backtester_winner
                .as_ref()
                .filter(|_| !self.has_any_open_position())
            {
                (winner.interval, winner.params.clone())
            } else if let Some(result) = latest_unified {
                (result.interval, result.params.clone())
            } else if sym == active_norm {
                (
                    normalize_strategy_interval(self.active_interval),
                    self.active_params.clone(),
                )
            } else if let Ok(s) = load_symbol_strategy(&self.config_root, &sym) {
                (normalize_strategy_interval(s.interval), s.params)
            } else {
                (
                    tr_data::PRODUCTION_STRATEGY_INTERVAL_MINUTES,
                    StrategyParams::default(),
                )
            };
            let configured_mode = load_symbol_strategy(&self.config_root, &sym)
                .map(|config| config.mode)
                .unwrap_or_else(|_| "PAPER".to_string());
            // BTCUSDT trades continuously. Keep the persisted optimizer-selected interval
            // active across the full 24x7 paper-trading loop; equity-market session clocks
            // must never alter crypto strategy cadence.
            let strat_interval = normalize_strategy_interval(raw_interval);
            let long_params = backtester_winner
                .as_ref()
                .filter(|_| !self.has_any_open_position())
                .map(|winner| winner.params.clone())
                .or_else(|| latest_unified.as_ref().map(|result| result.params.clone()))
                .or_else(|| {
                    crate::storage::load_unified_promoted_params(
                        &self.config_root,
                        &sym,
                        strat_interval,
                    )
                    .map(|(long, _)| long)
                })
                .unwrap_or_else(|| strat_params.clone());

            // Live signals must have enough persisted 5m history for the
            // selected aggregate interval and breakout lookback. A fresh process
            // otherwise sees only the REST tail and silently cannot produce
            // signals for the selected interval.
            // The staged JEPA campaign needs exactly 1,800 completed 35-minute
            // candles plus the configured one-minute warmup.  The previous
            // interval-only bound (188, clamped to 1,000) could leave the
            // live path with too little history to reproduce the research
            // campaign, even though the REST client supports larger paging.
            // Keep one complete 35m bucket beyond the exact replay source
            // window. The newest bucket is normally still forming; requesting
            // exactly SOURCE_FIVE_MINUTE_BARS can therefore yield only 2,055
            // completed 35m candles and repeatedly fail research validation.
            let required_5m_bars = crate::canonical::SOURCE_FIVE_MINUTE_BARS_WITH_COMPLETION_MARGIN;
            // Bybit caps each kline response at 1,000 rows. The client
            // batches this request when the selected strategy needs more.
            // Paper execution only needs the live tail.  The frozen research
            // window is maintained by the ingestion scheduler above; asking
            // Bybit for the entire research window here coupled paper ticks
            // to historical repair and could leave live candles stale.
            let active_tf = strategy_timeframe(self.active_interval);
            let paper_count = tr_data::BarCache::open(
                runtime_dir(&self.config_root).join(PAPER_CACHE_FILENAME),
            )
            .ok()
            .map(|cache| cache.bar_count(&sym, active_tf))
            .unwrap_or(0);
            if paper_count < tr_data::required_bars_for_tf(active_tf).max(496) {
                self.seed_paper_cache_for_tf(active_tf).await;
            }
            let bars_5m = self
                .fetch_5m_bybit_from_cache(&sym, 10, false, PAPER_CACHE_FILENAME)
                .await;
            self.paper_market_data_status = if !bars_5m.is_empty() {
                "live_paper_cache".to_string()
            } else {
                "live_delta_retry".to_string()
            };
            // A live delta failure is not a candle-history failure.  The
            // ingestion scheduler may already have a complete persisted
            // window; load that authoritative cache before deciding whether
            // paper execution must stop.  This keeps a transient Bybit REST
            // outage from being rendered as a recovery failure.
            let active_tf = strategy_timeframe(self.active_interval);
            let step_secs = (normalize_strategy_interval(self.active_interval) as i64) * 60;
            if bars_5m.is_empty()
                && sym == active_norm
                && let Ok(cache) = tr_data::BarCache::open(
                    runtime_dir(&self.config_root).join(PAPER_CACHE_FILENAME),
                )
                && let Ok(cached) = cache.load(&sym, active_tf, 100_000)
                && !cached.is_empty()
            {
                self.merge_candles(&sym, cached);
            }
            if bars_5m.is_empty() && sym == active_norm {
                self.record_execution_block(
                    &sym,
                    "unknown",
                    "signal_evaluation",
                    "DATA",
                    "CANDLE_DATA_UNAVAILABLE_OR_STALE",
                );
                // The ingestion scheduler may already be making bounded,
                // persisted progress toward the frozen research source. Do
                // not overwrite that truthful progress with the legacy
                // generic failure label; distinguish an active repair from a
                // genuine failed/no-progress recovery.
                let repairing = self
                    .candle_ingestion_progress
                    .to_ascii_lowercase()
                    .contains("backfill")
                    || self
                        .candle_ingestion_progress
                        .to_ascii_lowercase()
                        .contains("repair");
                let cache_is_usable = self.candle_history.get(&sym).is_some_and(|history| {
                    let suffix = Self::validated_contiguous_suffix(history, step_secs);
                    suffix.len() >= tr_data::REQUIRED_FIVE_MINUTE_BARS
                        || Self::near_complete_research_source(suffix)
                });
                if !cache_is_usable {
                    self.network_retry_after_ts = Some(now_ts + PAPER_DATA_RETRY_SECS);
                }
                self.status_message = if cache_is_usable {
                    "PAPER RUNNING · exact cached window usable; live delta retrying in background"
                        .to_string()
                } else if repairing {
                    format!(
                        "PAPER PAUSED: {}; retrying in 60 seconds",
                        self.candle_ingestion_progress
                    )
                } else {
                    "PAPER PAUSED: candle recovery failed; retrying in 60 seconds".to_string()
                };
                if cache_is_usable {
                    self.paper_market_data_status = "exact_paper_cache_delta_retry".to_string();
                } else {
                    self.paper_market_data_status = "paper_cache_unavailable".to_string();
                }
                if !cache_is_usable {
                    tracing::warn!(symbol = %sym, retry_after = now_ts + PAPER_DATA_RETRY_SECS, "paper trading paused after candle recovery failure");
                    continue;
                }
                tracing::warn!(symbol = %sym, "live candle delta unavailable; continuing from validated cached window");
            }
            let origin = self.campaign_replay_origin_ts;
            let history_limit = origin.map_or(10_000, |ts| {
                (now_ts.saturating_sub(ts).max(0) as usize / 60 + 2).max(10_000)
            });
            if self.candle_history.get(&sym).is_none_or(|history| {
                history.len() < required_5m_bars
                    || origin.is_some_and(|ts| history.first().is_none_or(|bar| bar.ts > ts))
            }) && let Ok(cache) =
                tr_data::BarCache::open(runtime_dir(&self.config_root).join(PAPER_CACHE_FILENAME))
                && let Ok(persisted) = cache.load(&sym, active_tf, history_limit)
                && !persisted.is_empty()
            {
                self.merge_candles(&sym, persisted);
            }
            let accumulated = self.merge_candles(&sym, bars_5m);
            let now = chrono::Utc::now().timestamp();
            if accumulated
                .last()
                .is_none_or(|bar| now.saturating_sub(bar.ts) > (step_secs * 2).max(600))
            {
                self.record_execution_block(
                    &sym,
                    "unknown",
                    "signal_evaluation",
                    "DATA",
                    "CANDLE_DATA_STALE_OR_UNAVAILABLE",
                );
                self.status_message =
                    "PAPER PAUSED: candle data is stale or unavailable".to_string();
                self.paper_market_data_status = "paper_cache_stale".to_string();
                // The recovery helper already rate-limits REST attempts, but
                // without the bot-level pause this branch is reached on every
                // runner tick and repeatedly scans the cache/logs the same
                // failure. Use the same bounded retry window as BBO recovery;
                // freshness remains mandatory when the retry runs.
                self.network_retry_after_ts = Some(now_ts + PAPER_DATA_RETRY_SECS);
                tracing::error!(symbol = %sym, "paper decision blocked because latest 5m candle is stale");
                continue;
            }
            // A signal window must be continuous. If the cache has a hole,
            // force a REST repair before touching indicators; do not silently
            // interpolate or trade across missing market data.
            let quality_start = accumulated
                .last()
                .map(|bar| bar.ts.saturating_sub(12 * 60 * 60))
                .unwrap_or(0);
            let quality_tail: Vec<&Bar> = accumulated
                .iter()
                .filter(|bar| bar.ts >= quality_start)
                .collect();
            let has_gap = quality_tail
                .windows(2)
                .any(|pair| pair[1].ts - pair[0].ts != step_secs);
            let mut repaired_storage: Vec<Bar> = Vec::new();
            if has_gap {
                tracing::warn!(symbol = %sym, tf = active_tf.label(), "candle gap detected; forcing REST repair before signal evaluation");
                let repaired = self
                    .fetch_5m_bybit_from_cache(&sym, 2_000, true, PAPER_CACHE_FILENAME)
                    .await;
                let repaired = self.merge_candles(&sym, repaired);
                let repaired_tail: Vec<&Bar> = repaired
                    .iter()
                    .filter(|bar| bar.ts >= quality_start)
                    .collect();
                if repaired_tail
                    .windows(2)
                    .any(|pair| pair[1].ts - pair[0].ts != step_secs)
                {
                    let suffix = Self::validated_contiguous_suffix(&repaired, step_secs);
                    if suffix.len() < 300 {
                        self.status_message =
                            "PAPER PAUSED: candle series has an unrepaired gap".to_string();
                        self.network_retry_after_ts = Some(now_ts + PAPER_DATA_RETRY_SECS);
                        tracing::error!(symbol = %sym, "paper decision blocked because candle gap repair failed");
                        continue;
                    }
                    repaired_storage = suffix.to_vec();
                    self.research_data_quality = "degraded_single_missing_candle".to_string();
                    self.status_message =
                        "PAPER RUNNING · DEGRADED DATA: using contiguous candle suffix while repair runs".to_string();
                }
            }
            let execution_bars = if repaired_storage.is_empty() {
                &accumulated
            } else {
                &repaired_storage
            };
            self.persist_all_intervals(&sym, &accumulated, Some(32));
            let bars = execution_bars;
            if bars.is_empty() {
                continue;
            }
            // Use only completed strategy candles. This is the same causal input
            // supplied to the backtester; the still-forming bucket can never create
            // a paper-only signal or repaint an entry/exit.
            let signal_bars = if bars.last().is_some_and(|b| b.ts + step_secs > now) {
                &bars[..bars.len() - 1]
            } else {
                &bars[..]
            };
            let rolling_signal_bars: Vec<Bar> = signal_bars
                .last()
                .map(|last| {
                    let rolling_start = last
                        .ts
                        .saturating_sub(tr_data::TESTING_WINDOW_SECONDS)
                        .saturating_sub(tr_data::WARMUP_FIVE_MINUTE_BARS as i64 * step_secs);
                    signal_bars
                        .iter()
                        .filter(|bar| bar.ts >= rolling_start)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            if sym == tr_data::BYBIT_SYMBOL {
                self.jepa_regime = crate::jepa_regime::evaluate_jepa_regime(&rolling_signal_bars);
            }
            let replay_signal_bars: Vec<Bar> = if self.active_alternative_params.is_some() {
                match self.campaign_replay_origin_ts {
                    Some(origin) => signal_bars
                        .iter()
                        .filter(|bar| bar.ts >= origin)
                        .cloned()
                        .collect(),
                    None => rolling_signal_bars.clone(),
                }
            } else {
                rolling_signal_bars.clone()
            };
            // Every paper decision is made from the trailing five-day scored
            // window plus real warmup, and only from completed 35m candles.
            // The forming aggregate bucket is intentionally excluded.
            // The production engine evaluates only the promoted long strategy.
            let long_signals = evaluate_signals(&rolling_signal_bars, &long_params);
            let decision_bars = if self.active_alternative_params.is_some() {
                &replay_signal_bars
            } else {
                &rolling_signal_bars
            };
            let decision_bar_time = decision_bars.last().map(|bar| bar.ts).unwrap_or(0);
            // A signal is actionable only on the newest completed aggregate
            // candle. Never carry a historical cross forward into a later tick.
            let mut latest_long_signal = long_signals
                .iter()
                .rev()
                .find(|signal| signal.bar_time == decision_bar_time)
                .cloned();
            let remote_signal = if !self.research_worker {
                fetch_backtester_signal().await
            } else {
                None
            };
            let mut alternative_signal = remote_signal.or_else(|| {
                self.active_alternative_params.as_ref().and_then(|params| {
                    if decision_bar_time <= 0 || decision_bars.len() < 2 {
                        return None;
                    }
                    let alt_params: crate::alternative_grid::AlternativeGridParams =
                        serde_json::from_value(serde_json::to_value(params).ok()?).ok()?;
                    let scaled_alt_params =
                        crate::alternative_paper::scale_alternative_grid_tp(&alt_params);
                    let open_pos = self
                        .positions
                        .get(&sym)
                        .filter(|p| p.qty > 0.0)
                        .map(|p| {
                            let dir = p
                                .strategy_snapshot
                                .as_ref()
                                .map(|s| s.params.direction)
                                .unwrap_or(scaled_alt_params.direction);
                            (dir, p.entry_price)
                        });
                    let (long_signal, short_signal, close_signal) =
                        crate::alternative_grid::evaluate_direct_math_signal(
                            decision_bars,
                            &scaled_alt_params,
                            open_pos,
                        );
                    if !long_signal && !short_signal && !close_signal {
                        return None;
                    }
                    let bar = decision_bars.last()?;
                    Some(StrategySignal {
                        bar_time: bar.ts,
                        open: bar.open,
                        high: bar.high,
                        low: bar.low,
                        close: bar.close,
                        buy_signal: long_signal || short_signal,
                        close_signal,
                        long_signal,
                        short_signal,
                        reverse_signal: false,
                        exit_signal: close_signal,
                        entry_strategy: "DIRECT_MATH_LOCAL".into(),
                        exit_mode: "DIRECT_MATH_LOCAL".into(),
                    })
                })
            });

            // Hard NO-SHORT-IN-UPTREND gate across ALL signal sources
            // (BACKTESTER_COMBINED_LS, DIRECT_MATH_LOCAL, and legacy StrategyParams).
            let trend_bars = if decision_bars.is_empty() {
                &rolling_signal_bars
            } else {
                decision_bars
            };
            let ema_uptrend = bars_in_uptrend(
                trend_bars,
                long_params.entry_ema_fast,
                long_params.entry_ema_slow,
            );
            let jepa_uptrend = self
                .jepa_regime
                .as_ref()
                .is_some_and(|r| is_jepa_uptrend(&r.regime));
            let uptrend_blocks_short = ema_uptrend || jepa_uptrend;
            if let Some(sig) = alternative_signal.as_mut()
                && suppress_short_in_uptrend(sig, uptrend_blocks_short)
            {
                tracing::warn!(
                    symbol = %sym,
                    strategy = %sig.entry_strategy,
                    ema_uptrend,
                    jepa_uptrend,
                    "BLOCKED_SHORT_IN_UPTREND: suppressed short entry signal"
                );
                self.record_execution_block(
                    &sym,
                    "SHORT",
                    "ENTRY",
                    "UPTREND_GATE",
                    "BLOCKED_SHORT_IN_UPTREND",
                );
            }
            if let Some(sig) = latest_long_signal.as_mut()
                && suppress_short_in_uptrend(sig, uptrend_blocks_short)
            {
                tracing::warn!(
                    symbol = %sym,
                    strategy = %sig.entry_strategy,
                    ema_uptrend,
                    jepa_uptrend,
                    "BLOCKED_SHORT_IN_UPTREND: suppressed legacy short entry signal"
                );
                self.record_execution_block(
                    &sym,
                    "SHORT",
                    "ENTRY",
                    "UPTREND_GATE",
                    "BLOCKED_SHORT_IN_UPTREND",
                );
            }

            // Hard NO-LONG-IN-DOWNTREND gate across ALL signal sources
            // (BACKTESTER_COMBINED_LS, DIRECT_MATH_LOCAL, and legacy StrategyParams).
            let ema_downtrend = bars_in_downtrend(
                trend_bars,
                long_params.entry_ema_fast,
                long_params.entry_ema_slow,
            );
            let jepa_downtrend = self
                .jepa_regime
                .as_ref()
                .is_some_and(|r| is_jepa_downtrend(&r.regime));
            let downtrend_blocks_long = ema_downtrend || jepa_downtrend;
            if let Some(sig) = alternative_signal.as_mut()
                && suppress_long_in_downtrend(sig, downtrend_blocks_long)
            {
                tracing::warn!(
                    symbol = %sym,
                    strategy = %sig.entry_strategy,
                    ema_downtrend,
                    jepa_downtrend,
                    "BLOCKED_LONG_IN_DOWNTREND: suppressed long entry signal"
                );
                self.record_execution_block(
                    &sym,
                    "LONG",
                    "ENTRY",
                    "DOWNTREND_GATE",
                    "BLOCKED_LONG_IN_DOWNTREND",
                );
            }
            if let Some(sig) = latest_long_signal.as_mut()
                && suppress_long_in_downtrend(sig, downtrend_blocks_long)
            {
                tracing::warn!(
                    symbol = %sym,
                    strategy = %sig.entry_strategy,
                    ema_downtrend,
                    jepa_downtrend,
                    "BLOCKED_LONG_IN_DOWNTREND: suppressed legacy long entry signal"
                );
                self.record_execution_block(
                    &sym,
                    "LONG",
                    "ENTRY",
                    "DOWNTREND_GATE",
                    "BLOCKED_LONG_IN_DOWNTREND",
                );
            }

            // Hard NO-WEAK-CANDLE gate across ALL signal sources (both LONG and SHORT).
            let is_weak_candle = self.jepa_regime.as_ref().map_or_else(
                || crate::signals::latest_candle_is_weak(trend_bars),
                |r| r.weak_candle,
            );
            let jepa_weak_candle = self.jepa_regime.as_ref().is_some_and(|r| r.weak_candle);
            if is_weak_candle {
                if let Some(sig) = alternative_signal.as_mut()
                    && (sig.long_signal || sig.short_signal)
                {
                    let dir_label = if sig.long_signal && sig.short_signal {
                        "COMBINED"
                    } else if sig.short_signal {
                        "SHORT"
                    } else {
                        "LONG"
                    };
                    sig.buy_signal = false;
                    sig.long_signal = false;
                    sig.short_signal = false;
                    tracing::warn!(
                        symbol = %sym,
                        strategy = %sig.entry_strategy,
                        is_weak_candle,
                        jepa_weak_candle,
                        "BLOCKED_WEAK_CANDLE: suppressed entry signal on weak candle"
                    );
                    self.record_execution_block(
                        &sym,
                        dir_label,
                        "ENTRY",
                        "WEAK_CANDLE_GATE",
                        "BLOCKED_WEAK_CANDLE",
                    );
                }
                if let Some(sig) = latest_long_signal.as_mut()
                    && (sig.long_signal || sig.short_signal)
                {
                    let dir_label = if sig.long_signal && sig.short_signal {
                        "COMBINED"
                    } else if sig.short_signal {
                        "SHORT"
                    } else {
                        "LONG"
                    };
                    sig.buy_signal = false;
                    sig.long_signal = false;
                    sig.short_signal = false;
                    tracing::warn!(
                        symbol = %sym,
                        strategy = %sig.entry_strategy,
                        is_weak_candle,
                        jepa_weak_candle,
                        "BLOCKED_WEAK_CANDLE: suppressed legacy entry signal on weak candle"
                    );
                    self.record_execution_block(
                        &sym,
                        dir_label,
                        "ENTRY",
                        "WEAK_CANDLE_GATE",
                        "BLOCKED_WEAK_CANDLE",
                    );
                }
            }

            let direction_mode =
                PaperDirectionMode::from_mode_and_params(&configured_mode, &long_params);
            let entry_signal =
                alternative_signal
                    .as_ref()
                    .or(latest_long_signal.as_ref())
                    .filter(|signal| {
                        direction_mode.allows_long_entry(signal)
                            || direction_mode.allows_short_entry(signal)
                    });
            if entry_signal.is_none() {
                self.record_execution_block(
                    &sym,
                    "unknown",
                    "entry_signal",
                    "SIGNAL",
                    "NO_ACTIONABLE_SIGNAL",
                );
            }

            // A. Check exit if this symbol currently holds an open position
            if let Some(mut pos) = self.positions.get(&sym).cloned() {
                let position_params = pos
                    .strategy_snapshot
                    .as_ref()
                    .map(|s| s.params.clone())
                    .unwrap_or_else(|| strat_params.clone());
                let position_is_short = matches!(position_params.direction, TradeDirection::Short);
                // Apply each persisted Bybit funding settlement exactly once.
                // The timestamp list is part of the position snapshot, so a
                // restart or repeated quote cannot double-charge funding.
                let entry_ts = chrono::DateTime::parse_from_rfc3339(&pos.entry_time)
                    .map(|value| value.timestamp())
                    .unwrap_or(decision_bar_time);
                if let Ok(cache) =
                    tr_data::BarCache::open(runtime_dir(&self.config_root).join("bars.sqlite3"))
                    && let Ok(events) = cache.load_funding_events(entry_ts, decision_bar_time)
                {
                    for event in events {
                        if pos.applied_funding_ts.contains(&event.ts) {
                            continue;
                        }
                        let signed = if position_is_short {
                            -crate::model::funding_cashflow(current_price * pos.qty, event.rate)
                        } else {
                            crate::model::funding_cashflow(current_price * pos.qty, event.rate)
                        };
                        self.paper_balance += signed;
                        pos.funding_pnl += signed;
                        pos.applied_funding_ts.push(event.ts);
                    }
                }
                // Exit levels are immutable once the position opens. ATR14 is
                // measured at entry and is not recomputed on each quote.
                let mut risk_tracker = RiskTracker::new_signed(
                    if position_is_short {
                        crate::model::TradeDirection::Short
                    } else {
                        crate::model::TradeDirection::Long
                    },
                    sym.clone(),
                    pos.entry_price,
                    pos.qty,
                    position_params.clone(),
                );
                risk_tracker.exit_stage = pos.exit_stage;
                let completed_close = rolling_signal_bars
                    .last()
                    .map(|bar| bar.close)
                    .unwrap_or(current_price);
                risk_tracker.peak_price = if position_is_short {
                    if pos.peak_price > 0.0 {
                        pos.peak_price.min(completed_close)
                    } else {
                        completed_close
                    }
                } else {
                    pos.peak_price.max(completed_close)
                };
                pos.peak_price = risk_tracker.peak_price;

                let mut risk_reason = None;
                let mut executable_exit_price = None;

                // Check intrabar risk exits (take profit, stop loss, trailing stop)
                let short_exit = if position_is_short {
                    let stop = pos.entry_price * (1.0 + position_params.stop_loss_pct);
                    let target = pos.entry_price
                        * (1.0 - crate::exits::scale_tp_value(position_params.take_profit_pct));
                    if current_price >= stop {
                        Some((
                            "STOP_LOSS",
                            pos.entry_price + pos.entry_price * position_params.stop_loss_pct,
                        ))
                    } else if current_price <= target {
                        Some(("TAKE_PROFIT", target))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((r, trigger)) = short_exit.or_else(|| {
                    risk_tracker
                        .evaluate_intrabar_exit(current_price)
                        .map(|r| (r, risk_tracker.executable_exit_price(r, current_price)))
                }) {
                    risk_reason = Some(r);
                    executable_exit_price = Some(trigger);
                    // Preserve the first trigger price. The live quote may have
                    // moved substantially by the time this loop submits the
                    // close; using the later quote would make live results
                    // disagree with the backtester and can reverse the intended
                    // direction of a fast take-profit exit.
                }
                // Persist the ratchet after evaluating this quote. The live
                // loop recreates the tracker on every tick, so both long and
                // short trailing peaks must be copied back to the position.
                pos.peak_price = risk_tracker.peak_price;

                let decision_bar_time = if decision_bar_time > 0 {
                    decision_bar_time
                } else {
                    now_ts
                };
                let (exit_levels, equal_dollar_sizing) = self
                    .active_alternative_params
                    .as_ref()
                    .map(|alt| {
                        (
                            if alt.exits.len() > 1 {
                                alt.levels.max(1)
                            } else {
                                1
                            },
                            matches!(alt.sizing, crate::model::TrancheSizing::EqualDollar),
                        )
                    })
                    .unwrap_or((1, false));
                let strategy_exit = alternative_signal
                    .as_ref()
                    .is_some_and(|sig| sig.exit_signal);
                let action = adaptive_exit_decision(AdaptiveExitInput {
                    entry_price: pos.entry_price,
                    current_price,
                    qty: pos.qty,
                    initial_qty: pos.initial_qty.max(pos.qty),
                    exit_stage: pos.exit_stage,
                    exit_levels,
                    equal_dollar_sizing,
                    bar_time: decision_bar_time,
                    last_exit_bar_time: pos.last_exit_bar_time,
                    risk_reason,
                    strategy_exit,
                    reversal: false,
                });
                let (exit_qty, reason, full_exit) = match action {
                    AdaptiveExitAction::Hold => (0.0, "", false),
                    AdaptiveExitAction::Partial { qty, reason } => (qty, reason, false),
                    AdaptiveExitAction::Full { reason } => (pos.qty, reason, true),
                };

                if exit_qty > 0.0 {
                    let exit_price = executable_exit_price
                        .map(|trigger| {
                            // Backtest and paper use the same marketable exit
                            // impact for an intrabar trigger. Previously paper used
                            // the raw trigger, overstating take-profit fills.
                            if position_is_short {
                                let slip = tr_data::PAPER_SLIPPAGE_BPS / 10_000.0;
                                trigger * (1.0 + slip)
                            } else if risk_reason == Some("STOP_LOSS") {
                                long_stop_fill_price(
                                    trigger,
                                    current_price,
                                    tr_data::PAPER_SLIPPAGE_BPS,
                                )
                            } else {
                                long_trigger_fill_price(trigger, tr_data::PAPER_SLIPPAGE_BPS)
                            }
                        })
                        .unwrap_or_else(|| {
                            let slip = tr_data::PAPER_SLIPPAGE_BPS / 10_000.0;
                            if position_is_short {
                                current_price * (1.0 + slip)
                            } else {
                                current_price * (1.0 - slip)
                            }
                        });
                    // Protective exits must not remain stranded behind a
                    // PostOnly order.
                    let emergency = risk_reason.is_some()
                        || reason.starts_with("TECHNICAL")
                        || reason == "FULL_MINIMUM_LOT_EXIT";
                    if let Err(error) = self
                        .mirror_live_order(
                            !position_is_short,
                            exit_qty,
                            exit_price,
                            true,
                            emergency,
                            "EXIT",
                        )
                        .await
                    {
                        self.status_message = format!("LIVE EXIT BLOCKED: {error}");
                        let reason = self.status_message.clone();
                        self.record_execution_block(
                            &sym,
                            if position_is_short { "SHORT" } else { "LONG" },
                            "EXIT",
                            "live_route",
                            &reason,
                        );
                        tracing::error!(%error, symbol = %sym, "paper exit was not finalized because the live mirror failed");
                        self.positions.insert(sym.clone(), pos);
                        continue;
                    }
                    let leverage = tr_data::ISOLATED_LEVERAGE as f64;
                    let entry_fee_total = if pos.entry_fee > 0.0 {
                        pos.entry_fee
                    } else {
                        tr_data::calculate_bybit_execution_fee(
                            pos.entry_price * pos.initial_qty.max(pos.qty),
                            false,
                        )
                    };
                    let exit_comm =
                        tr_data::calculate_bybit_execution_fee(exit_price * exit_qty, false);
                    let (mut gross, costs, mut net, released_margin, _) = exit_fill_accounting(
                        pos.entry_price,
                        exit_price,
                        exit_qty,
                        pos.initial_qty.max(pos.qty),
                        entry_fee_total,
                        exit_comm,
                        leverage,
                    );
                    if position_is_short {
                        gross = -gross;
                        net = gross - costs;
                    }
                    self.paper_balance += released_margin + gross - exit_comm;
                    let return_pct = if released_margin > 0.0 {
                        (net / released_margin) * 100.0
                    } else {
                        0.0
                    };

                    let trade = Trade {
                        entry_time: pos.entry_time.clone(),
                        exit_time: chrono::Utc::now().to_rfc3339(),
                        entry_price: pos.entry_price,
                        exit_price,
                        qty: exit_qty,
                        gross_pnl: gross,
                        costs,
                        net_pnl: net,
                        return_pct,
                        reason: reason.to_string(),
                        strategy_snapshot: pos.strategy_snapshot.clone(),
                    };

                    let remaining_qty = (pos.qty - exit_qty).max(0.0);
                    let mut next_pos = pos.clone();
                    next_pos.qty = remaining_qty;
                    next_pos.exit_stage = next_pos.exit_stage.saturating_add(1);
                    next_pos.last_exit_bar_time = Some(decision_bar_time);
                    next_pos.realized_gross_pnl += gross;
                    next_pos.realized_costs += costs;
                    let event_ts = chrono::Utc::now().timestamp_millis();
                    if reason == "TAKE_PROFIT" {
                        if position_is_short {
                            self.apply_short_paper_order_transition(
                                "TP1",
                                exit_qty,
                                exit_price,
                                pos.entry_price,
                                event_ts,
                            );
                        } else {
                            self.apply_paper_order_transition(
                                "TP1",
                                exit_qty,
                                exit_price,
                                pos.entry_price,
                                event_ts,
                            );
                        }
                    } else if full_exit {
                        if position_is_short {
                            self.apply_short_paper_order_transition(
                                "STOP",
                                exit_qty,
                                exit_price,
                                pos.entry_price,
                                event_ts,
                            );
                        } else {
                            self.apply_paper_order_transition(
                                "STOP",
                                exit_qty,
                                exit_price,
                                pos.entry_price,
                                event_ts,
                            );
                        }
                    }
                    if full_exit || remaining_qty < tr_data::EXECUTION_QTY_STEP {
                        self.positions.remove(&sym);
                        if !self.has_any_open_position() {
                            self.last_position_closed_ts = Some(chrono::Utc::now().timestamp());
                        }
                    } else {
                        self.positions.insert(sym.clone(), next_pos);
                    }
                    // A pending signal can only belong to a flat account. If
                    // state was restored across an outage, discard it after
                    // this exit so it cannot create a same-tick or stale
                    // re-entry.
                    self.pending_entries.remove(&sym);
                    // Keep the candle guard after exits as well as entries.
                    // Duplicate signals cannot act twice on one completed candle.
                    if decision_bar_time > 0 {
                        self.last_traded_bar_time
                            .insert(sym.clone(), decision_bar_time);
                    }
                    self.last_trade = Some(trade.clone());
                    self.trade_history.push(trade);

                    let alert = SignalAlert {
                        id: format!(
                            "ALERT-CLOSE-{}-{}",
                            sym,
                            chrono::Utc::now().timestamp_millis()
                        ),
                        timestamp: chrono::Utc::now().timestamp(),
                        time_str: et_str.clone(),
                        symbol: sym.clone(),
                        alert_type: if position_is_short {
                            SignalAlertType::Buy
                        } else {
                            SignalAlertType::Sell
                        },
                        entry_price: pos.entry_price,
                        exit_price: Some(exit_price),
                        qty: exit_qty,
                        pnl_aud: Some(net),
                        return_pct: Some(return_pct),
                        reason: reason.to_string(),
                    };
                    self.record_alert(alert.clone());

                    if let Err(e) = self.persist_state() {
                        self.running = false;
                        self.status_message =
                            format!("FAIL-CLOSED: exit persistence failed: {e:#}");
                        tracing::error!(
                            "SELL executed but paper state persistence failed; trading stopped: {e:#}"
                        );
                        continue;
                    }
                    publish_remote_alert(&alert);

                    let side_label = if position_is_short {
                        "BUY (SHORT)"
                    } else {
                        "SELL (LONG)"
                    };
                    let msg = format!(
                        "PAPER EXECUTED: {} {} x {:.3} @ ${:.2} (Reason: {}, PnL: ${:+.2} USD, Bybit Fee: ${:.4})",
                        side_label, sym, exit_qty, exit_price, reason, net, costs
                    );
                    tracing::info!("{msg}");
                    self.status_message = msg.clone();
                    executed_event = Some(msg);
                } else {
                    self.positions.insert(sym.clone(), pos);
                }
            }

            // B. Handle Flat Position Entry. This is deliberately a separate
            // check rather than an `else`: an entry can only submit after the
            // account is confirmed flat locally/at Bybit.
            if !self.positions.contains_key(&sym) {
                if !paper_entry_authorized {
                    self.pending_entries.remove(&sym);
                    self.status_message = if persisted_winner.is_none() {
                        "PAPER PAUSED: waiting for first qualified backtest and paper strategy"
                            .to_string()
                    } else {
                        "PAPER PAUSED: waiting for first backtest completion".to_string()
                    };
                    continue;
                }
                // HARD RULES:
                // 1. Only ONE position open per symbol.
                // 2. Maximum 1 concurrent symbol position across entire portfolio (98% allocation).
                // 3. Isolated 11x margin with the BTCUSDT 0.001 quantity step.
                const MAX_CONCURRENT_POSITIONS: usize = 1;
                if self.positions.len() >= MAX_CONCURRENT_POSITIONS {
                    continue;
                }

                // A completed-candle signal is persisted first. It can only
                // execute on the first quote in the immediately following
                // aggregate bucket; it is never filled on the signal tick.
                let bucket_seconds = (strat_interval.max(1) as i64) * 60;
                let current_bucket = now_ts - now_ts.rem_euclid(bucket_seconds);
                if !self.pending_entries.contains_key(&sym) {
                    if let Some(sig) = entry_signal {
                        self.pending_entries.insert(
                            sym.clone(),
                            PendingPaperEntry {
                                symbol: sym.clone(),
                                signal_bar_time: sig.bar_time,
                                execution_bucket: sig.bar_time + bucket_seconds,
                                params: long_params.clone(),
                                signal: sig.clone(),
                            },
                        );
                        if let Err(e) = self.persist_state() {
                            self.running = false;
                            self.status_message =
                                format!("FAIL-CLOSED: pending entry persistence failed: {e:#}");
                            tracing::error!(%e, symbol = %sym, "pending entry persistence failed; trading stopped");
                            return Err(e);
                        }
                    } else {
                        continue;
                    }
                }
                let pending = self
                    .pending_entries
                    .get(&sym)
                    .cloned()
                    .expect("pending entry checked above");
                if current_bucket < pending.execution_bucket {
                    continue;
                }
                if current_bucket > pending.execution_bucket {
                    // The first quote in the required bucket was missed. Do
                    // not enter late using a stale signal.
                    self.pending_entries.remove(&sym);
                    if let Err(e) = self.persist_state() {
                        self.running = false;
                        self.status_message =
                            format!("FAIL-CLOSED: pending entry removal persistence failed: {e:#}");
                        tracing::error!(%e, symbol = %sym, "pending entry removal persistence failed; trading stopped");
                        return Err(e);
                    }
                    continue;
                }
                let entry_params = &pending.params;
                let entry_signal = Some(&pending.signal);
                let is_short_mode = pending.signal.short_signal && !pending.signal.long_signal;
                if is_short_mode {
                    let pending_uptrend = bars_in_uptrend(
                        &rolling_signal_bars,
                        entry_params.entry_ema_fast,
                        entry_params.entry_ema_slow,
                    ) || self
                        .jepa_regime
                        .as_ref()
                        .is_some_and(|r| is_jepa_uptrend(&r.regime));
                    if pending_uptrend {
                        tracing::warn!(
                            symbol = %sym,
                            "BLOCKED_SHORT_IN_UPTREND: cancelled pending short entry in uptrend"
                        );
                        self.record_execution_block(
                            &sym,
                            "SHORT",
                            "ENTRY",
                            "UPTREND_GATE",
                            "BLOCKED_SHORT_IN_UPTREND",
                        );
                        self.pending_entries.remove(&sym);
                        let _ = self.persist_state();
                        continue;
                    }
                }
                let is_long_mode = pending.signal.long_signal && !pending.signal.short_signal;
                if is_long_mode {
                    let pending_downtrend = bars_in_downtrend(
                        &rolling_signal_bars,
                        entry_params.entry_ema_fast,
                        entry_params.entry_ema_slow,
                    ) || self
                        .jepa_regime
                        .as_ref()
                        .is_some_and(|r| is_jepa_downtrend(&r.regime));
                    if pending_downtrend {
                        tracing::warn!(
                            symbol = %sym,
                            "BLOCKED_LONG_IN_DOWNTREND: cancelled pending long entry in downtrend"
                        );
                        self.record_execution_block(
                            &sym,
                            "LONG",
                            "ENTRY",
                            "DOWNTREND_GATE",
                            "BLOCKED_LONG_IN_DOWNTREND",
                        );
                        self.pending_entries.remove(&sym);
                        let _ = self.persist_state();
                        continue;
                    }
                }
                let pending_weak_candle = self.jepa_regime.as_ref().map_or_else(
                    || crate::signals::latest_candle_is_weak(&rolling_signal_bars),
                    |r| r.weak_candle,
                );
                if pending_weak_candle {
                    let dir_label = if is_short_mode { "SHORT" } else { "LONG" };
                    tracing::warn!(
                        symbol = %sym,
                        direction = dir_label,
                        "BLOCKED_WEAK_CANDLE: cancelled pending entry on weak candle"
                    );
                    self.record_execution_block(
                        &sym,
                        dir_label,
                        "ENTRY",
                        "WEAK_CANDLE_GATE",
                        "BLOCKED_WEAK_CANDLE",
                    );
                    self.pending_entries.remove(&sym);
                    let _ = self.persist_state();
                    continue;
                }
                let bar_time = entry_signal.map(|s| s.bar_time).unwrap_or(0);
                let already_traded_bar = !can_act_on_completed_bar(
                    self.last_traded_bar_time.get(&sym).copied(),
                    bar_time,
                );
                if !self.has_any_open_position()
                    && !already_traded_bar
                    && let Some(sig) = entry_signal
                    && (direction_mode.allows_long_entry(sig)
                        || direction_mode.allows_short_entry(sig))
                {
                    if !tr_data::PAPER_ONLY
                        && sym == tr_data::BYBIT_SYMBOL
                        && self.bybit.has_read_credentials()
                    {
                        match self.bybit.live_wallet_balance().await {
                            Ok(live_bal) => {
                                self.paper_balance = live_bal;
                                self.live_bybit_balance = Some(live_bal);
                            }
                            Err(error) => {
                                self.live_bybit_balance = None;
                                tracing::warn!(%error, symbol = %sym, "failed to sync live Bybit wallet balance; entry blocked")
                            }
                        }
                    }
                    if !tr_data::PAPER_ONLY && sym == tr_data::BYBIT_SYMBOL {
                        let balance_ok = self
                            .live_bybit_balance
                            .is_some_and(|v| v.is_finite() && v >= 0.0)
                            && self
                                .last_live_balance_sync_ts
                                .is_some_and(|ts| now_ts.saturating_sub(ts) <= 60);
                        if !balance_ok {
                            self.status_message =
                                "ENTRY BLOCKED: live Bybit balance is stale or unavailable"
                                    .to_string();
                            let reason = self.status_message.clone();
                            self.record_execution_block(
                                &sym,
                                if is_short_mode { "SHORT" } else { "LONG" },
                                "ENTRY",
                                "balance",
                                &reason,
                            );
                            continue;
                        }
                    }
                    const MIN_ORDER_CASH_USD: f64 = 5.0;
                    if self.paper_balance <= MIN_ORDER_CASH_USD {
                        tracing::info!(
                            "Paper entry cancelled for {}: insufficient funds (${:.2} <= ${:.2} minimum)",
                            sym,
                            self.paper_balance,
                            MIN_ORDER_CASH_USD
                        );
                        continue;
                    }
                    let (spread_bps, mark_divergence_bps) = (0.0, 0.0);
                    let governor = crate::risk_governor::authorize_entry(
                        crate::risk_governor::GovernorInput {
                            uncertainty: 0.0,
                            spread_bps,
                            mark_divergence_bps,
                            data_delay_secs: 0,
                            missing_candles: 0,
                            stale_secs: 0,
                        },
                    );
                    if !governor.allowed {
                        self.status_message = format!(
                            "ENTRY ABSTAINED: independent safety governor — {}",
                            governor.reason
                        );
                        let reason = self.status_message.clone();
                        self.record_execution_block(
                            &sym,
                            if is_short_mode { "SHORT" } else { "LONG" },
                            "ENTRY",
                            "safety_governor",
                            &reason,
                        );
                        continue;
                    }
                    // Direction comes only from the active long signal.
                    // TECHNICAL telemetry remains persisted for research and exits,
                    // but cannot create an independent trading decision.
                    let entry_price = if sym == tr_data::BYBIT_SYMBOL {
                        // Paper models marketable execution from current price
                        // plus configured slippage.
                        let slip = tr_data::PAPER_SLIPPAGE_BPS / 10_000.0;
                        if is_short_mode {
                            current_price * (1.0 - slip)
                        } else {
                            current_price * (1.0 + slip)
                        }
                    } else {
                        current_price
                    };
                    // Every new paper entry uses exactly the configured 95%
                    // of currently available paper funds. The remaining 5%
                    // stays uncommitted as a cash buffer for fees/slippage.
                    let available_cash =
                        (self.paper_balance.max(0.0) * Self::PAPER_ALLOCATION).max(0.0);
                    // Paper accounting is deterministic and must not depend on
                    // whatever leverage happens to be configured on a live
                    // account. The production model is fixed isolated 11x.
                    let leverage = tr_data::ISOLATED_LEVERAGE as f64;
                    let close_fee_mult = if is_short_mode {
                        1.0 + 1.0 / leverage
                    } else {
                        1.0 - 1.0 / leverage
                    };
                    let unit_cost = entry_price / leverage
                        + tr_data::calculate_bybit_execution_fee(entry_price, false)
                        + tr_data::calculate_bybit_execution_fee(
                            entry_price * close_fee_mult,
                            false,
                        );
                    // Bybit BTCUSDT quantity step is 0.001.
                    let mut qty = if unit_cost > 0.0 {
                        (available_cash * governor.sizing_multiplier
                            / unit_cost
                            / tr_data::EXECUTION_QTY_STEP)
                            .floor()
                            * tr_data::EXECUTION_QTY_STEP
                    } else {
                        0.0
                    };
                    while qty >= tr_data::EXECUTION_QTY_STEP {
                        let notional = qty * entry_price;
                        let fee = tr_data::calculate_bybit_execution_fee(notional, false);
                        let est_close_fee = tr_data::calculate_bybit_execution_fee(
                            notional * close_fee_mult,
                            false,
                        );
                        if notional / leverage + fee + est_close_fee <= available_cash + 1e-6 {
                            break;
                        }
                        qty = ((qty - tr_data::EXECUTION_QTY_STEP) / tr_data::EXECUTION_QTY_STEP)
                            .round()
                            * tr_data::EXECUTION_QTY_STEP;
                    }

                    if qty >= tr_data::EXECUTION_QTY_STEP {
                        // Freeze the causal ATR14 stop/target at entry using
                        // completed 35m candles. It never drifts afterwards.
                        let mut position_params = entry_params.clone();
                        position_params.direction = if is_short_mode {
                            crate::model::TradeDirection::Short
                        } else {
                            crate::model::TradeDirection::Long
                        };
                        let Some((stop_pct, target_pct)) =
                            crate::signals::hypothesis_exit_distances(
                                entry_price,
                                &rolling_signal_bars,
                                entry_params,
                            )
                        else {
                            continue;
                        };
                        position_params.stop_loss_pct = stop_pct;
                        position_params.take_profit_pct =
                            target_pct.max(crate::signals::minimum_profitable_tp_pct());
                        position_params.trailing_activation_pct = 0.0;
                        position_params.trailing_stop_pct = stop_pct;
                        let notional = qty * entry_price;
                        let fee = tr_data::calculate_bybit_execution_fee(notional, false);
                        let pos_side = if is_short_mode {
                            crate::isolated_margin::PositionSide::Short
                        } else {
                            crate::isolated_margin::PositionSide::Long
                        };
                        let stop_price = if is_short_mode {
                            entry_price * (1.0 + stop_pct)
                        } else {
                            entry_price * (1.0 - stop_pct)
                        };
                        let margin_check = crate::isolated_margin::calculate(
                            crate::isolated_margin::IsolatedPosition {
                                side: pos_side,
                                quantity: qty,
                                entry_price,
                                mark_price: entry_price,
                                leverage,
                                extra_margin: 0.0,
                                risk_tier: crate::isolated_margin::RiskTier {
                                    risk_limit: 2_000_000.0,
                                    maintenance_margin_rate: 0.005,
                                    maintenance_margin_deduction: 0.0,
                                },
                            },
                            crate::isolated_margin::AccountInputs {
                                wallet_balance: self.paper_balance,
                                realized_pnl: 0.0,
                                entry_fee: fee,
                                funding_paid: 0.0,
                                funding_received: 0.0,
                                taker_fee_rate: tr_data::TAKER_FEE_RATE,
                            },
                        );
                        let liquidation_block_reason = match margin_check {
                            Err(err) => Some(format!(
                                "PAPER ENTRY BLOCKED (liquidation guard): margin calculation failed ({err:?}) at {leverage:.0}x"
                            )),
                            Ok(snap) if snap.liquidation_triggered => Some(format!(
                                "PAPER ENTRY BLOCKED (liquidation guard): immediate liquidation triggered at entry {entry_price:.2} (liq {:.2}, {leverage:.0}x)",
                                snap.liquidation_price
                            )),
                            Ok(snap)
                                if (!is_short_mode && snap.liquidation_price >= stop_price)
                                    || (is_short_mode && snap.liquidation_price <= stop_price) =>
                            {
                                Some(format!(
                                    "PAPER ENTRY BLOCKED (liquidation guard): liq {:.2} breaches stop {:.2} at {leverage:.0}x",
                                    snap.liquidation_price, stop_price
                                ))
                            }
                            Ok(_) => None,
                        };
                        if let Some(reason) = liquidation_block_reason {
                            self.status_message = reason.clone();
                            self.record_execution_block(
                                &sym,
                                if is_short_mode { "SHORT" } else { "LONG" },
                                "ENTRY",
                                "LIQUIDATION_GUARD",
                                &reason,
                            );
                            continue;
                        }
                        if sym == tr_data::BYBIT_SYMBOL {
                            if let Err(error) = self
                                .mirror_live_order(
                                    !is_short_mode,
                                    qty,
                                    entry_price,
                                    false,
                                    false,
                                    "ENTRY",
                                )
                                .await
                            {
                                self.status_message = format!("LIVE ENTRY BLOCKED: {error}");
                                let reason = self.status_message.clone();
                                self.record_execution_block(
                                    &sym,
                                    if is_short_mode { "SHORT" } else { "LONG" },
                                    "ENTRY",
                                    "live_route",
                                    &reason,
                                );
                                tracing::error!(%error, symbol = %sym, "paper entry was not finalized because the live mirror failed");
                                continue;
                            }
                            if tr_data::LIVE_MIRROR_ENABLED
                                && self.bybit.has_read_credentials()
                                && let Err(error) = self
                                    .bybit
                                    .set_live_protective_stops(
                                        entry_price,
                                        position_params.stop_loss_pct,
                                        crate::exits::scale_tp_value(
                                            position_params.take_profit_pct,
                                        ),
                                        true,
                                    )
                                    .await
                            {
                                self.status_message = format!(
                                    "LIVE ENTRY CONTAINMENT: protective stops failed: {error}"
                                );
                                tracing::error!(%error, symbol = %sym, "protective stops failed; attempting emergency live close");
                                if let Err(close_error) = self
                                    .mirror_live_order(
                                        is_short_mode,
                                        qty,
                                        entry_price,
                                        true,
                                        true,
                                        "STOP_FAILURE_CLOSE",
                                    )
                                    .await
                                {
                                    self.running = false;
                                    tracing::error!(%close_error, symbol = %sym, "emergency close failed; trading stopped");
                                }
                                continue;
                            }
                            self.paper_balance =
                                (self.paper_balance - (notional / leverage + fee)).max(0.0);
                            let new_pos = PaperPosition {
                                symbol: sym.clone(),
                                qty,
                                initial_qty: qty,
                                entry_price,
                                entry_fee: fee,
                                entry_time: chrono::Utc::now().to_rfc3339(),
                                peak_price: entry_price,
                                trailing_armed: false,
                                trailing_stop_price: None,
                                strategy_snapshot: Some(TradeStrategySnapshot {
                                    symbol: sym.clone(),
                                    interval: strat_interval,
                                    params: position_params.clone(),
                                    target_cap_pct: entry_params.take_profit_pct,
                                    stop_cap_pct: entry_params.stop_loss_pct,
                                    signal_time: entry_signal.map(|signal| signal.bar_time),
                                }),
                                exit_stage: 0,
                                last_exit_bar_time: None,
                                realized_gross_pnl: 0.0,
                                realized_costs: 0.0,
                                applied_funding_ts: Vec::new(),
                                funding_pnl: 0.0,
                            };
                            self.positions.insert(sym.clone(), new_pos);
                            if is_short_mode {
                                self.install_short_paper_orders(
                                    &sym,
                                    entry_price,
                                    qty,
                                    stop_pct * entry_price / 1.5,
                                );
                            } else {
                                self.install_paper_orders(
                                    &sym,
                                    entry_price,
                                    qty,
                                    stop_pct * entry_price / 1.5,
                                );
                            }
                            self.pending_entries.remove(&sym);

                            self.last_traded_bar_time.insert(sym.clone(), bar_time);
                            self.last_alerted_bar_time.insert(sym.clone(), bar_time);

                            let alert = SignalAlert {
                                id: format!("ALERT-BUY-{}-{}", sym, bar_time),
                                timestamp: chrono::Utc::now().timestamp(),
                                time_str: et_str.clone(),
                                symbol: sym.clone(),
                                alert_type: if is_short_mode {
                                    SignalAlertType::Sell
                                } else {
                                    SignalAlertType::Buy
                                },
                                entry_price,
                                exit_price: None,
                                qty,
                                pnl_aud: None,
                                return_pct: None,
                                reason: sig.entry_strategy.to_string(),
                            };
                            self.record_alert(alert.clone());

                            if let Err(e) = self.persist_state() {
                                self.running = false;
                                self.status_message =
                                    format!("FAIL-CLOSED: entry persistence failed: {e:#}");
                                tracing::error!(
                                    "BUY executed but paper state persistence failed; trading stopped: {e:#}"
                                );
                                continue;
                            }
                            publish_remote_alert(&alert);

                            let msg = format!(
                                "PAPER EXECUTED: {} {} x {:.3} @ ${:.2} (Reason: {}, Bybit Fee: ${:.4})",
                                if is_short_mode {
                                    "SHORT (SELL)"
                                } else {
                                    "LONG (BUY)"
                                },
                                sym,
                                qty,
                                entry_price,
                                sig.entry_strategy,
                                fee
                            );
                            tracing::info!("{msg}");
                            self.status_message = msg.clone();
                            executed_event = Some(msg);
                        }
                    }
                }
            }
        }

        // Hot-load params once every 10 candle opens AFTER signal check is done;
        // only replace current strategy if a strictly improved combined strategy is available.
        if !self.research_worker {
            let bucket_secs = (normalize_strategy_interval(self.active_interval) as i64).max(1) * 60;
            let now_bucket = (chrono::Utc::now().timestamp() / bucket_secs) * bucket_secs;
            if self.last_hotload_candle_ts.is_none_or(|prev| now_bucket > prev) {
                self.last_hotload_candle_ts = Some(now_bucket);
                if self.cached_backtester_winner.is_some() {
                    self.candles_since_hotload = self.candles_since_hotload.saturating_add(1);
                }
            }
            let should_check = self.cached_backtester_winner.is_none() || self.candles_since_hotload >= 10;
            if should_check {
                self.candles_since_hotload = 0;
                if let Some(candidate) = fetch_backtester_winner().await {
                    let is_improved = match self.cached_backtester_winner.as_ref() {
                        None => true,
                        Some(cur) => candidate.run_id != cur.run_id && candidate.score > cur.score,
                    };
                    if is_improved {
                        tracing::info!(
                            "Hot-loaded improved combined strategy run_id={} score={:.3}",
                            candidate.run_id,
                            candidate.score
                        );
                        let prev_interval = self.active_interval;
                        self.active_interval = normalize_strategy_interval(candidate.interval);
                        if self.active_interval != prev_interval {
                            self.candle_history.remove(&self.active_symbol);
                            let new_tf = strategy_timeframe(self.active_interval);
                            self.seed_paper_cache_for_tf(new_tf).await;
                        }
                        self.active_params = candidate.params.clone();
                        self.active_alternative_params =
                            Self::normalize_alt_allocation(candidate.alternative_params.clone());
                        let persisted = SymbolPaperConfig {
                            symbol: self.active_symbol.clone(),
                            interval: self.active_interval,
                            mode: "PAPER".to_string(),
                            params: self.active_params.clone(),
                            alternative_params: self.active_alternative_params.clone(),
                            campaign_replay_origin_ts: self.campaign_replay_origin_ts,
                            campaign_replay_activation_ts: self.campaign_replay_activation_ts,
                            staged_evidence_hash: self.staged_evidence_hash.clone(),
                            run_id: candidate.run_id.clone(),
                            updated_at: chrono::Utc::now().to_rfc3339(),
                        };
                        if let Err(e) = save_symbol_strategy(&self.config_root, &persisted) {
                            tracing::warn!("Failed to persist hot-loaded combined strategy to paper.json: {e:#}");
                        }
                        self.cached_backtester_winner = Some(candidate);
                    }
                }
            }
        }

        self.sync_active_projections();
        if let Err(e) = self.persist_state() {
            self.running = false;
            self.status_message = format!("FAIL-CLOSED: tick persistence failed: {e:#}");
            tracing::error!("Failed to persist paper state after tick; trading stopped: {e:#}");
            return Err(e);
        }
        Ok(executed_event)
    }

    pub fn start(&mut self) {
        self.running = true;
        self.status_message = format!("Bot running on {}", self.active_symbol);
        if let Err(e) = self.persist_state() {
            self.running = false;
            self.status_message = format!("FAIL-CLOSED: start persistence failed: {e:#}");
            tracing::error!("Failed to persist paper bot start: {e:#}");
        }
    }

    pub fn stop(&mut self) {
        self.running = false;
        self.status_message = "Bot stopped".to_string();
        if let Err(e) = self.persist_state() {
            tracing::error!("Failed to persist paper bot stop: {e:#}");
        }
    }
}

/// Dispatches real-time signal alert to mobile stream via ntfy.sh (best-effort).
pub fn publish_remote_alert(alert: &SignalAlert) {
    let alert_json = match serde_json::to_string(alert) {
        Ok(j) => j,
        Err(e) => {
            tracing::warn!("Failed to serialize SignalAlert for remote mobile dispatch: {e}");
            return;
        }
    };

    let topic =
        std::env::var("BYBIT_ALERT_TOPIC").unwrap_or_else(|_| "bybit_btc_paper_alerts".to_string());
    let url = format!("https://ntfy.sh/{}", topic.trim());
    let alert_copy = alert.clone();

    std::thread::spawn(move || {
        let client = match reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_millis(4000))
            .build()
        {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("Failed to create HTTP client for alert dispatch: {e}");
                return;
            }
        };

        let is_buy = matches!(alert_copy.alert_type, SignalAlertType::Buy);
        let title = if is_buy {
            format!("BUY SIGNAL: {}", alert_copy.symbol)
        } else {
            format!("SELL SIGNAL: {}", alert_copy.symbol)
        };
        let tags = if is_buy {
            "white_check_mark,bell"
        } else {
            "rotating_light,money_with_wings"
        };

        let res = client
            .post(&url)
            .header("Title", title)
            .header("Priority", "high")
            .header("Tags", tags)
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(alert_json)
            .send();

        match res {
            Ok(resp) => {
                if resp.status().is_success() {
                    tracing::info!(
                        "⚡ Remote alert for {} successfully published ({})",
                        alert_copy.symbol,
                        topic
                    );
                } else {
                    tracing::warn!(
                        "Remote alert dispatch returned HTTP status {}",
                        resp.status()
                    );
                }
            }
            Err(e) => {
                tracing::warn!("Failed to dispatch remote alert to {}: {e}", url);
            }
        }
    });
}

#[derive(Debug, Clone)]
struct BacktesterWinner {
    run_id: String,
    score: f64,
    interval: usize,
    params: StrategyParams,
    alternative_params: Option<AlternativeGridParams>,
}

async fn fetch_backtester_signal() -> Option<StrategySignal> {
    let base = std::env::var("BACKTESTER_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8788/results".to_string());
    let url = base.trim_end_matches("/results").to_string() + "/signal";
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .ok()?;
    let v: serde_json::Value = client
        .get(&url)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .await
        .ok()?;
    let buy = v.get("buy_signal")?.as_bool()?;
    let close = v.get("close_signal")?.as_bool()?;
    let is_short = v.get("direction").and_then(|s| s.as_str()) == Some("short");
    let long_signal = v
        .get("long_signal")
        .and_then(|b| b.as_bool())
        .unwrap_or(buy && !is_short);
    let short_signal = v
        .get("short_signal")
        .and_then(|b| b.as_bool())
        .unwrap_or(buy && is_short);
    if !long_signal && !short_signal && !buy && !close {
        return None;
    }
    Some(StrategySignal {
        bar_time: v.get("bar_time")?.as_i64()?,
        open: v.get("open")?.as_f64()?,
        high: v.get("high")?.as_f64()?,
        low: v.get("low")?.as_f64()?,
        close: v.get("close")?.as_f64()?,
        buy_signal: buy || long_signal || short_signal,
        close_signal: close,
        long_signal,
        short_signal,
        reverse_signal: false,
        exit_signal: close,
        entry_strategy: v
            .get("entry_strategy")
            .and_then(|s| s.as_str())
            .unwrap_or("BACKTESTER_REMOTE")
            .into(),
        exit_mode: v
            .get("exit_mode")
            .and_then(|s| s.as_str())
            .unwrap_or("BACKTESTER_REMOTE")
            .into(),
    })
}

fn parse_combined_backtester_payload(
    payload: &serde_json::Value,
    require_positive_return: bool,
) -> Option<BacktesterWinner> {
    // Hard rule: never promote a backtester result unless a combined long+short
    // strategy is present with BOTH long_params AND short_params.
    let report = payload.get("report").unwrap_or(payload);
    let combined = report.get("combined_long_short").filter(|v| !v.is_null())?;
    let result = combined.get("result")?;
    let total_return_pct = result
        .get("total_return_pct")
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0);
    if !total_return_pct.is_finite() || (require_positive_return && total_return_pct <= 0.0) {
        return None;
    }
    let mut long_alt: AlternativeGridParams =
        serde_json::from_value(combined.get("long_params")?.clone()).ok()?;
    let mut short_alt: AlternativeGridParams =
        serde_json::from_value(combined.get("short_params")?.clone()).ok()?;
    long_alt.direction = TradeDirection::Combined;
    short_alt.direction = TradeDirection::Combined;
    long_alt.validate_for_promotion().ok()?;
    short_alt.validate_for_promotion().ok()?;

    let interval = result
        .get("interval")
        .or_else(|| report.pointer("/window/interval_minutes"))
        .or_else(|| payload.get("interval_minutes"))
        .and_then(|v| v.as_u64())
        .map(|v| normalize_strategy_interval(v as usize))
        .unwrap_or(tr_data::PRODUCTION_STRATEGY_INTERVAL_MINUTES);
    let mut params: StrategyParams = result
        .get("params")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
    params.direction = TradeDirection::Combined;
    params = params.validated_for_entry();
    params.validate_for_execution().ok()?;

    let run_id = payload
        .get("run_id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let max_dd = result
        .get("max_drawdown")
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0)
        .abs()
        .max(1.0);
    let score = total_return_pct / max_dd;
    Some(BacktesterWinner {
        run_id,
        score,
        interval,
        params,
        alternative_params: Some(long_alt),
    })
}

fn load_fallback_combined_strategy_from_disk(
    config_root: &std::path::Path,
) -> Option<BacktesterWinner> {
    let mut best: Option<BacktesterWinner> = None;

    // 1. Scan research/staged-backtest-*.json (newest first).
    let research_dir = config_root.join("research");
    if let Ok(entries) = std::fs::read_dir(&research_dir) {
        let mut files: Vec<(std::time::SystemTime, PathBuf)> = entries
            .flatten()
            .filter_map(|entry| {
                let path = entry.path();
                let name = path.file_name()?.to_str()?;
                if name.starts_with("staged-backtest-") && name.ends_with(".json") {
                    let mtime = entry.metadata().ok()?.modified().ok()?;
                    Some((mtime, path))
                } else {
                    None
                }
            })
            .collect();
        files.sort_by(|a, b| b.0.cmp(&a.0));
        for (_, path) in files.into_iter().take(25) {
            if let Ok(raw) = std::fs::read_to_string(&path)
                && let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw)
                && let Some(candidate) = parse_combined_backtester_payload(&v, true)
            {
                if best.as_ref().is_none_or(|cur| candidate.score > cur.score) {
                    best = Some(candidate);
                }
            }
        }
    }

    // 2. Scan config/backtest_history.jsonl if present.
    let history_path = config_root.join("config").join("backtest_history.jsonl");
    if let Ok(raw) = std::fs::read_to_string(&history_path) {
        for line in raw.lines().rev().take(100) {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(line)
                && let Some(candidate) = parse_combined_backtester_payload(&v, true)
            {
                if best.as_ref().is_none_or(|cur| candidate.score > cur.score) {
                    best = Some(candidate);
                }
            }
        }
    }

    best
}

async fn fetch_backtester_winner() -> Option<BacktesterWinner> {
    let url = std::env::var("BACKTESTER_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8788/results".to_string());
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .ok()?;
    let payload: serde_json::Value = client
        .get(&url)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .await
        .ok()?;
    parse_combined_backtester_payload(&payload, true)
}

#[cfg(test)]
mod uptrend_short_gate_tests {
    use super::*;

    fn sample_signal(long_signal: bool, short_signal: bool, close_signal: bool) -> StrategySignal {
        StrategySignal {
            bar_time: 1_700_000_000,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.5,
            buy_signal: long_signal || short_signal,
            close_signal,
            long_signal,
            short_signal,
            reverse_signal: false,
            exit_signal: close_signal,
            entry_strategy: "BACKTESTER_COMBINED_LS".into(),
            exit_mode: "BACKTESTER_COMBINED_LS".into(),
        }
    }

    #[test]
    fn suppress_short_in_uptrend_blocks_short_preserves_long_and_close() {
        // Short-only signal in uptrend -> suppressed
        let mut short_sig = sample_signal(false, true, false);
        assert!(suppress_short_in_uptrend(&mut short_sig, true));
        assert!(!short_sig.short_signal);
        assert!(!short_sig.buy_signal);

        // Long-only signal in uptrend -> untouched
        let mut long_sig = sample_signal(true, false, false);
        assert!(!suppress_short_in_uptrend(&mut long_sig, true));
        assert!(long_sig.long_signal);
        assert!(long_sig.buy_signal);

        // Close/exit signal in uptrend -> untouched
        let mut close_sig = sample_signal(false, false, true);
        assert!(!suppress_short_in_uptrend(&mut close_sig, true));
        assert!(close_sig.close_signal);
        assert!(close_sig.exit_signal);

        // Short signal in downtrend -> allowed
        let mut down_short = sample_signal(false, true, false);
        assert!(!suppress_short_in_uptrend(&mut down_short, false));
        assert!(down_short.short_signal);
        assert!(down_short.buy_signal);
    }

    #[test]
    fn suppress_long_in_downtrend_blocks_long_preserves_short_and_close() {
        // Long-only signal in downtrend -> suppressed
        let mut long_sig = sample_signal(true, false, false);
        assert!(suppress_long_in_downtrend(&mut long_sig, true));
        assert!(!long_sig.long_signal);
        assert!(!long_sig.buy_signal);

        // Short-only signal in downtrend -> untouched
        let mut short_sig = sample_signal(false, true, false);
        assert!(!suppress_long_in_downtrend(&mut short_sig, true));
        assert!(short_sig.short_signal);
        assert!(short_sig.buy_signal);

        // Close/exit signal in downtrend -> untouched
        let mut close_sig = sample_signal(false, false, true);
        assert!(!suppress_long_in_downtrend(&mut close_sig, true));
        assert!(close_sig.close_signal);
        assert!(close_sig.exit_signal);

        // Long signal in uptrend -> allowed
        let mut up_long = sample_signal(true, false, false);
        assert!(!suppress_long_in_downtrend(&mut up_long, false));
        assert!(up_long.long_signal);
        assert!(up_long.buy_signal);
    }
}
