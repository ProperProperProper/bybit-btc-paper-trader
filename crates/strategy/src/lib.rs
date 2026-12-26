//! Bybit BTCUSDT combined long + short strategy engine.
//!
//! Implements causal 35-minute breakout signals from persisted 5-minute Bybit
//! candles, the shared local paper-order state machine, and restart-safe paper
//! execution. Live order adapters remain compiled but disabled by policy.

#[path = "../../../../bybit-btc-backtester/crates/strategy/src/alternative_grid.rs"]
pub mod alternative_grid;
pub mod alternative_paper;
pub mod bot;
pub mod canonical;
pub mod exits;
pub mod governor;
pub mod isolated_margin;
pub mod jepa_regime;
pub mod model;
pub mod risk_governor;
pub mod runner;
pub mod self_audit;
pub mod signals;
pub mod storage;

pub use bot::{
    PaperAccountSnapshot, PaperChartState, PaperTradingBot, PortfolioCullReport,
    load_paper_account_snapshot, load_paper_chart_state, publish_remote_alert,
};
pub use canonical::{
    CAMPAIGN_THIRTY_FIVE_MINUTE_BARS, FinalState, ReplayRange, ReplayResult,
    SOURCE_FIVE_MINUTE_BARS, SOURCE_FIVE_MINUTE_BARS_WITH_COMPLETION_MARGIN, StrategySpec,
    WARMUP_THIRTY_FIVE_MINUTE_BARS, event_hash, final_state_hash, replay as canonical_replay,
};
pub use alternative_paper::scale_alternative_grid_tp;
pub use exits::{
    AdaptiveExitAction, AdaptiveExitInput, PaperOrderEngine, RiskTracker, TP_EXECUTION_SCALE,
    adaptive_exit_decision, exit_fill_accounting, exit_fill_accounting_signed, scale_tp_value,
};
pub use governor::{
    CpuTopology, GovernorState, ThermalStatus, apply_cooling_qos, check_thermal_status,
    detect_cpu_topology, get_governor_state, pace_for_cooling, preferred_research_workers,
};
pub use isolated_margin::{
    AccountInputs as IsolatedAccountInputs, AccountingError, IsolatedMarginSnapshot,
    IsolatedPosition, PositionSide as IsolatedPositionSide, RiskTier, bankruptcy_price,
    calculate as calculate_isolated_margin, liquidation_price,
};
pub use model::{
    AlternativeEntry, AlternativeGridEvent, AlternativeGridEventKind, AlternativeGridOpenPosition,
    AlternativeGridParams, AlternativeGridReplay, BacktestResult, CrossDownOverride,
    DEFAULT_TESTING_BALANCE, EntryFamily, ExitModel, GridActivation, GridConstruction,
    GridExitFamily, MIN_BACKTEST_TRADES, MarketSessionPhase, PaperPosition, PromotionGate,
    RatchetMode, SignalAlert, SignalAlertType, StrategyMarker, StrategyParams, StrategySignal,
    SymbolPaperConfig, Trade, TradeDirection, TradingSystemConfig, TrancheSizing,
    symbol_promoted_stats,
};
pub use runner::{BotCommand, BotSnapshot, PaperTradingRunner};
pub use signals::{
    bars_in_downtrend, bars_in_uptrend, evaluate_router_signals, evaluate_signals,
    get_market_session_phase, hypothesis_entry_router_direction, hypothesis_router_entry_direction,
    is_downtrend, is_downtrend_at_bar, is_jepa_downtrend, is_jepa_uptrend, is_uptrend,
    is_uptrend_at_bar, strategy_signal_latest, utc_to_us_eastern,
};
pub use storage::{
    LiveExecutionFill, LivePositionRisk, LiveRecoverySnapshot, NewResearchTask, ResearchTask,
    ResearchTaskStatus, claim_research_task, enqueue_research_task, finish_research_task,
    latest_live_execution_fill_ts, load_latest_unified_directional_results,
    load_latest_unified_promoted, load_latest_unified_promoted_with_created_at,
    load_live_execution_fills, load_live_position_risk, load_live_recovery_snapshot,
    load_profitable_params, load_promoted_params, load_promoted_params_for_direction,
    load_symbol_strategy, load_trading_system, load_unified_promoted_params,
    save_live_execution_fills, save_live_position_risk, save_live_recovery_snapshot,
    save_symbol_strategy, save_trading_system, symbol_slug,
};
