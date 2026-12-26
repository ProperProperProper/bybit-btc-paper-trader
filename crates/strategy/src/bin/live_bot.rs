use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use serde::Serialize;
use tr_data::{BYBIT_SYMBOL, BybitClient};
use tr_strategy::PaperTradingRunner;

const DASHBOARD_HTML: &str = include_str!("live_bot_dashboard.html");
static ORDER_SEQ: AtomicU64 = AtomicU64::new(1);

struct Config {
    config_root: PathBuf,
    tick_secs: u64,
    port: u16,
    arm_live: bool,
    max_daily_loss_usd: f64,
    once: bool,
}

#[derive(Debug, Clone, Serialize)]
struct LivePositionState {
    side: String,
    is_long: bool,
    qty: f64,
    entry_price: f64,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
struct LiveOrderRecord {
    ts: u64,
    order_link_id: String,
    side: String,
    qty: f64,
    reduce_only: bool,
    dry_run: bool,
    status: String,
    detail: String,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
struct EquityPoint {
    ts: u64,
    equity: f64,
}

#[derive(Debug, Clone, Serialize)]
struct LiveAccountState {
    armed: bool,
    live_enabled: bool,
    circuit_breaker_tripped: bool,
    max_daily_loss_usd: f64,
    daily_realized_pnl: f64,
    wallet_balance: Option<f64>,
    leverage: Option<f64>,
    position: Option<LivePositionState>,
    closed_pnl: Vec<serde_json::Value>,
    orders: Vec<LiveOrderRecord>,
    equity_history: Vec<EquityPoint>,
    last_sync_ts: u64,
    last_error: Option<String>,
}

impl LiveAccountState {
    fn new(armed: bool, max_daily_loss_usd: f64) -> Self {
        Self {
            armed,
            live_enabled: armed,
            circuit_breaker_tripped: false,
            max_daily_loss_usd,
            daily_realized_pnl: 0.0,
            wallet_balance: None,
            leverage: None,
            position: None,
            closed_pnl: Vec::new(),
            orders: Vec::new(),
            equity_history: Vec::new(),
            last_sync_ts: 0,
            last_error: None,
        }
    }
}

struct ActiveGuard(Arc<AtomicUsize>);
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn parse_args() -> Result<Option<Config>, String> {
    let mut config_root = tr_data::runtime_dir().join("live_bot");
    let mut tick_secs = 60_u64;
    let mut port = 8789_u16;
    let mut arm_live = false;
    let mut max_daily_loss_usd = 0.0_f64; // 0.0 = dynamic 20% of wallet balance
    let mut once = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                println!(
                    "usage: live_bot [--config-root PATH] [--tick-secs N] [--port PORT] [--arm-live] [--max-daily-loss-usd USD] [--once]\n\
                     \n\
                     Options:\n\
                     \x20 --config-root PATH        Runtime/state directory (default: {})\n\
                     \x20 --tick-secs N             Tick interval in seconds (default: 60)\n\
                     \x20 --port PORT               Local web GUI port (default: 8789)\n\
                     \x20 --arm-live                ARM real Bybit Mainnet order placement (default: disarmed dry-run)\n\
                     \x20 --max-daily-loss-usd USD  Hard daily realized loss circuit breaker in USD (default: 20% of wallet balance)\n\
                     \x20 --once                    Run one forced tick, sync Bybit account, and exit",
                    config_root.display()
                );
                return Ok(None);
            }
            "--config-root" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--config-root requires a path".to_string())?;
                config_root = PathBuf::from(value);
            }
            "--tick-secs" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--tick-secs requires an integer".to_string())?;
                tick_secs = value
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --tick-secs value: {value}"))?
                    .clamp(5, 3600);
            }
            "--port" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--port requires a port number".to_string())?;
                port = value
                    .parse::<u16>()
                    .map_err(|_| format!("invalid --port value: {value}"))?;
            }
            "--arm-live" => {
                arm_live = true;
            }
            "--max-daily-loss-usd" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--max-daily-loss-usd requires a number".to_string())?;
                max_daily_loss_usd = value
                    .parse::<f64>()
                    .map_err(|_| format!("invalid --max-daily-loss-usd value: {value}"))?;
                if !max_daily_loss_usd.is_finite() || max_daily_loss_usd <= 0.0 {
                    return Err("--max-daily-loss-usd must be positive".to_string());
                }
            }
            "--once" => {
                once = true;
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    Ok(Some(Config {
        config_root,
        tick_secs,
        port,
        arm_live,
        max_daily_loss_usd,
        once,
    }))
}

fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn now_epoch_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn to_milli_lots(qty: f64) -> i64 {
    if !qty.is_finite() || qty <= 0.0 {
        return 0;
    }
    ((qty * 1000.0) + 1e-9).floor() as i64
}

fn round_btc_qty(qty: f64) -> f64 {
    (to_milli_lots(qty) as f64) / 1000.0
}

/// Sizes live orders directly from 95% of live Bybit wallet balance (`EXECUTION_ALLOCATION`)
/// multiplied by live leverage (falling back to `ISOLATED_LEVERAGE`).
fn compute_live_target_qty(
    wallet_balance: Option<f64>,
    leverage: Option<f64>,
    ref_price: f64,
    fallback_qty: f64,
) -> f64 {
    if !ref_price.is_finite() || ref_price <= 0.0 {
        return 0.0;
    }
    let raw_qty = match wallet_balance.filter(|wb| wb.is_finite() && *wb > 0.0) {
        Some(wb) => {
            let lev = leverage
                .filter(|l| l.is_finite() && *l > 0.0)
                .unwrap_or(tr_data::ISOLATED_LEVERAGE as f64);
            let desired_notional = wb * tr_data::EXECUTION_ALLOCATION * lev;
            desired_notional / ref_price
        }
        None => fallback_qty,
    };
    round_btc_qty(raw_qty)
}

fn next_order_link_id(prefix: &str) -> String {
    let seq = ORDER_SEQ.fetch_add(1, Ordering::Relaxed);
    let ms = now_epoch_millis();
    let pid = std::process::id() % 10_000;
    format!("lb-{prefix}-{ms}-{pid}-{seq}")
}

fn sync_strategy_from_paper_root(live_root: &std::path::Path) {
    let src = tr_data::runtime_dir()
        .join("strategies")
        .join("US-BTCUSDT")
        .join("paper.json");
    let dst_dir = live_root.join("strategies").join("US-BTCUSDT");
    let dst = dst_dir.join("paper.json");
    if !src.exists() {
        return;
    }
    if let (Ok(c_src), Ok(c_dst)) = (std::fs::canonicalize(&src), std::fs::canonicalize(&dst)) {
        if c_src == c_dst {
            return;
        }
    }
    if let Ok(bytes) = std::fs::read(&src) {
        if let Ok(existing) = std::fs::read(&dst) {
            if existing == bytes {
                return;
            }
        }
        if serde_json::from_slice::<serde_json::Value>(&bytes).is_ok() {
            let _ = std::fs::create_dir_all(&dst_dir);
            let tmp = dst_dir.join(format!("paper.json.tmp.{}", std::process::id()));
            if std::fs::write(&tmp, &bytes).is_ok() {
                let _ = std::fs::rename(&tmp, &dst);
            }
        }
    }
}

/// Defense-in-depth uptrend detector for `live_bot`: returns `true` if either
/// the latest chart candle satisfies `is_uptrend(close, ema_fast, ema_slow)` OR
/// the JEPA regime label indicates an uptrend/bullish regime.
fn snapshot_is_uptrend(snap: &tr_strategy::BotSnapshot) -> bool {
    let ema_uptrend = snap
        .chart_candles
        .last()
        .and_then(|c| Some((c.close, c.ema_fast?, c.ema_slow?)))
        .is_some_and(|(close, ef, es)| tr_strategy::is_uptrend(close, ef, es));
    let jepa_uptrend = snap
        .jepa_regime
        .as_ref()
        .is_some_and(|r| tr_strategy::is_jepa_uptrend(&r.regime));
    ema_uptrend || jepa_uptrend
}

/// Returns `true` when an opening/scale-in order (`!reduce_only`) must be
/// blocked because it attempts to open or increase a SHORT during an uptrend.
/// Reduce-only closes are NEVER blocked.
fn should_block_opening_short(
    is_buy: bool,
    reduce_only: bool,
    snap: &tr_strategy::BotSnapshot,
) -> bool {
    !reduce_only && !is_buy && snapshot_is_uptrend(snap)
}

/// Defense-in-depth downtrend detector for `live_bot`: returns `true` if either
/// the latest chart candle satisfies `is_downtrend(close, ema_fast, ema_slow)` OR
/// the JEPA regime label indicates a downtrend/bearish regime.
fn snapshot_is_downtrend(snap: &tr_strategy::BotSnapshot) -> bool {
    let ema_downtrend = snap
        .chart_candles
        .last()
        .and_then(|c| Some((c.close, c.ema_fast?, c.ema_slow?)))
        .is_some_and(|(close, ef, es)| tr_strategy::is_downtrend(close, ef, es));
    let jepa_downtrend = snap
        .jepa_regime
        .as_ref()
        .is_some_and(|r| tr_strategy::is_jepa_downtrend(&r.regime));
    ema_downtrend || jepa_downtrend
}

/// Returns `true` when an opening/scale-in order (`!reduce_only`) must be
/// blocked because it attempts to open or increase a LONG during a downtrend.
/// Reduce-only closes are NEVER blocked.
fn should_block_opening_long(
    is_buy: bool,
    reduce_only: bool,
    snap: &tr_strategy::BotSnapshot,
) -> bool {
    !reduce_only && is_buy && snapshot_is_downtrend(snap)
}

/// Defense-in-depth weak-candle gate for `live_bot`: returns `true` when the
/// JEPA regime snapshot flags the latest candle as weak (`weak_candle == true`).
/// Used only on opening / flip-open / scale-in paths; reduce-only closes are
/// NEVER blocked.
fn should_block_opening_weak_candle(snapshot: &tr_strategy::BotSnapshot) -> bool {
    snapshot.jepa_regime.as_ref().is_some_and(|r| r.weak_candle)
}

/// Defense-in-depth climax/exhaustion gate for `live_bot`: returns `true` when
/// the JEPA regime snapshot flags the latest candle as a climax exhaustion spike
/// (`climax_exhaustion == true`). Used only on opening / flip-open / scale-in
/// paths; reduce-only closes are NEVER blocked.
fn should_block_opening_climax_exhaustion(snapshot: &tr_strategy::BotSnapshot) -> bool {
    snapshot
        .jepa_regime
        .as_ref()
        .is_some_and(|r| r.climax_exhaustion)
}

fn desired_position_from_snapshot(snap: &tr_strategy::BotSnapshot) -> Result<Option<(bool, f64, f64)>, String> {
    let Some(pos) = snap.positions.get(BYBIT_SYMBOL).filter(|p| p.qty > 0.0) else {
        return Ok(None);
    };
    let Some(strat) = pos.strategy_snapshot.as_ref() else {
        return Err("open strategy position missing strategy_snapshot direction".to_string());
    };
    let dir_str = format!("{:?}", strat.params.direction);
    let is_long = if dir_str.eq_ignore_ascii_case("long") {
        true
    } else if dir_str.eq_ignore_ascii_case("short") {
        false
    } else {
        return Err(format!("unrecognized strategy direction: {dir_str}"));
    };
    let ref_price = snap
        .mark_price
        .filter(|p| p.is_finite() && *p > 0.0)
        .ok_or_else(|| "missing fresh mark_price for notional cap sizing".to_string())?;
    Ok(Some((is_long, pos.qty, ref_price)))
}

fn compute_daily_realized_pnl(closed_rows: &[serde_json::Value]) -> Result<f64, String> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let day_start_ms = now_ms - (now_ms % 86_400_000);
    let mut sum = 0.0_f64;
    for (idx, row) in closed_rows.iter().enumerate() {
        let updated_ms = row
            .get("updatedTime")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| format!("closed_pnl row {idx} missing valid updatedTime"))?;
        if updated_ms < day_start_ms {
            continue;
        }
        let pnl = row
            .get("closedPnl")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .ok_or_else(|| format!("closed_pnl row {idx} missing valid closedPnl"))?;
        sum += pnl;
    }
    Ok(sum)
}

fn audit_log_path(config_root: &std::path::Path) -> PathBuf {
    config_root.join("live_audit.jsonl")
}

fn append_audit_event(config_root: &std::path::Path, event_type: &str, payload: serde_json::Value) {
    use std::io::Write;
    let ts_iso = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let line = serde_json::json!({
        "ts": ts_iso,
        "event": event_type,
        "data": payload
    });
    let _ = std::fs::create_dir_all(config_root);
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(audit_log_path(config_root))
    {
        let _ = writeln!(f, "{line}");
    }
    println!("[{ts_iso}] [{event_type}] {payload}");
}

fn load_recent_equity_from_audit(config_root: &std::path::Path) -> Vec<EquityPoint> {
    let Ok(raw) = std::fs::read_to_string(audit_log_path(config_root)) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for line in raw.lines() {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
            if v.get("event").and_then(|e| e.as_str()) == Some("EQUITY") {
                if let Some(data) = v.get("data") {
                    if let Ok(pt) = serde_json::from_value::<EquityPoint>(data.clone()) {
                        if pt.equity.is_finite() {
                            out.push(pt);
                        }
                    }
                }
            }
        }
    }
    if out.len() > 720 {
        out.drain(0..out.len() - 720);
    }
    out
}

fn load_recent_orders_from_audit(config_root: &std::path::Path) -> Vec<LiveOrderRecord> {
    let Ok(raw) = std::fs::read_to_string(audit_log_path(config_root)) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for line in raw.lines() {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
            if v.get("event").and_then(|e| e.as_str()) == Some("ORDER") {
                if let Some(data) = v.get("data") {
                    if let Ok(rec) = serde_json::from_value::<LiveOrderRecord>(data.clone()) {
                        out.push(rec);
                    }
                }
            }
        }
    }
    if out.len() > 100 {
        out.drain(0..out.len() - 100);
    }
    out
}

fn record_order(
    config_root: &std::path::Path,
    live_state: &Arc<RwLock<LiveAccountState>>,
    record: LiveOrderRecord,
) {
    append_audit_event(
        config_root,
        "ORDER",
        serde_json::to_value(&record).unwrap_or_else(|_| serde_json::json!({})),
    );
    if let Ok(mut st) = live_state.write() {
        st.orders.push(record);
        if st.orders.len() > 100 {
            let excess = st.orders.len() - 100;
            st.orders.drain(0..excess);
        }
    }
}

async fn execute_or_dry_run_order(
    config_root: &std::path::Path,
    client: &BybitClient,
    armed: &Arc<AtomicBool>,
    live_state: &Arc<RwLock<LiveAccountState>>,
    is_buy: bool,
    qty: f64,
    reduce_only: bool,
    reason: &str,
) -> Result<bool, String> {
    let rounded_qty = round_btc_qty(qty);
    if rounded_qty < 0.001 {
        return Ok(false);
    }
    let ts = now_epoch_secs();
    let side_str = if is_buy { "Buy" } else { "Sell" };
    let link_id = next_order_link_id(if reduce_only { "ro" } else { "en" });
    let is_armed = armed.load(Ordering::SeqCst);
    if !is_armed {
        println!(
            "[live_bot DRY-RUN] {} {:.3} BTC (reduceOnly={}) reason={}",
            side_str, rounded_qty, reduce_only, reason
        );
        record_order(
            config_root,
            live_state,
            LiveOrderRecord {
                ts,
                order_link_id: link_id,
                side: side_str.to_string(),
                qty: rounded_qty,
                reduce_only,
                dry_run: true,
                status: "DRY_RUN".to_string(),
                detail: reason.to_string(),
            },
        );
        return Ok(true);
    }

    match client
        .place_live_market_order(true, is_buy, rounded_qty, reduce_only, &link_id)
        .await
    {
        Ok(resp) => {
            let order_id = resp["result"]["orderId"]
                .as_str()
                .unwrap_or("unknown")
                .to_string();
            println!(
                "[live_bot LIVE FILL] {} {:.3} BTC (reduceOnly={}) orderId={} reason={}",
                side_str, rounded_qty, reduce_only, order_id, reason
            );
            record_order(
                config_root,
                live_state,
                LiveOrderRecord {
                    ts,
                    order_link_id: link_id,
                    side: side_str.to_string(),
                    qty: rounded_qty,
                    reduce_only,
                    dry_run: false,
                    status: "FILLED".to_string(),
                    detail: format!("orderId={order_id} · {reason}"),
                },
            );
            Ok(true)
        }
        Err(err) => {
            let msg = err.to_string();
            eprintln!(
                "[live_bot LIVE ERROR] {} {:.3} BTC (reduceOnly={}): {msg}",
                side_str, rounded_qty, reduce_only
            );
            record_order(
                config_root,
                live_state,
                LiveOrderRecord {
                    ts,
                    order_link_id: link_id,
                    side: side_str.to_string(),
                    qty: rounded_qty,
                    reduce_only,
                    dry_run: false,
                    status: "ERROR".to_string(),
                    detail: msg.clone(),
                },
            );
            Err(msg)
        }
    }
}

fn resolve_effective_max_daily_loss_usd(
    max_daily_loss_usd: f64,
    wallet_balance: Option<f64>,
) -> f64 {
    if max_daily_loss_usd.is_finite() && max_daily_loss_usd > 0.0 {
        max_daily_loss_usd
    } else if let Some(wb) = wallet_balance.filter(|b| b.is_finite() && *b > 0.0) {
        wb * 0.20
    } else {
        f64::INFINITY
    }
}

async fn sync_and_reconcile_once(
    config_root: &std::path::Path,
    client: &BybitClient,
    runner: &PaperTradingRunner,
    armed: &Arc<AtomicBool>,
    live_state: &Arc<RwLock<LiveAccountState>>,
    exec_lock: &Arc<tokio::sync::Mutex<()>>,
    last_strategy_qty: &Arc<RwLock<Option<(String, f64)>>>,
    tick_secs: u64,
    max_daily_loss_usd: f64,
) {
    let _guard = exec_lock.lock().await;
    let mut errors: Vec<String> = Vec::new();

    let wallet_balance = match client.live_wallet_balance().await {
        Ok(b) => Some(b),
        Err(e) => {
            errors.push(format!("wallet_balance: {e}"));
            None
        }
    };
    let (live_pos, leverage) = match client.live_btc_position_and_leverage().await {
        Ok((p, lev)) => (p, lev),
        Err(e) => {
            errors.push(format!("position: {e}"));
            (None, None)
        }
    };
    let (closed_pnl_opt, daily_pnl_opt) = match client.fetch_closed_pnl(50).await {
        Ok(rows) => match compute_daily_realized_pnl(&rows) {
            Ok(dpnl) => (Some(rows), Some(dpnl)),
            Err(e) => {
                errors.push(format!("closed_pnl_parse: {e}"));
                (None, None)
            }
        },
        Err(e) => {
            errors.push(format!("closed_pnl: {e}"));
            (None, None)
        }
    };

    let effective_max_daily_loss_usd =
        resolve_effective_max_daily_loss_usd(max_daily_loss_usd, wallet_balance);

    let mut circuit_tripped = false;
    if let Some(dpnl) = daily_pnl_opt {
        if effective_max_daily_loss_usd.is_finite() && dpnl <= -effective_max_daily_loss_usd {
            circuit_tripped = true;
            if armed.swap(false, Ordering::SeqCst) {
                append_audit_event(
                    config_root,
                    "CIRCUIT_BREAKER",
                    serde_json::json!({
                        "daily_realized_pnl": dpnl,
                        "max_daily_loss_usd": effective_max_daily_loss_usd,
                        "max_daily_loss_pct": 20.0,
                        "action": "DISARMED"
                    }),
                );
            }
        }
    }

    let last_error = if errors.is_empty() {
        None
    } else {
        Some(errors.join(" | "))
    };

    if let Ok(mut st) = live_state.write() {
        st.armed = armed.load(Ordering::SeqCst);
        if effective_max_daily_loss_usd.is_finite() {
            st.max_daily_loss_usd = effective_max_daily_loss_usd;
        }
        st.circuit_breaker_tripped |= circuit_tripped;
        if let Some(dpnl) = daily_pnl_opt {
            st.daily_realized_pnl = dpnl;
        }
        if let Some(wb) = wallet_balance {
            st.wallet_balance = Some(wb);
            let now_ts = now_epoch_secs();
            let should_sample = st
                .equity_history
                .last()
                .map(|last| now_ts.saturating_sub(last.ts) >= 120)
                .unwrap_or(true);
            if should_sample && wb.is_finite() {
                let pt = EquityPoint { ts: now_ts, equity: wb };
                st.equity_history.push(pt.clone());
                if st.equity_history.len() > 720 {
                    let excess = st.equity_history.len() - 720;
                    st.equity_history.drain(0..excess);
                }
                append_audit_event(
                    config_root,
                    "EQUITY",
                    serde_json::to_value(&pt).unwrap_or_else(|_| serde_json::json!({})),
                );
            }
        }
        if let Some(lev) = leverage {
            st.leverage = Some(lev);
        }
        if last_error.is_none() {
            st.position = live_pos.map(|(is_long, qty, entry_price)| LivePositionState {
                side: if is_long { "LONG" } else { "SHORT" }.to_string(),
                is_long,
                qty,
                entry_price,
            });
        }
        if let Some(rows) = closed_pnl_opt {
            st.closed_pnl = rows;
        }
        st.last_sync_ts = now_epoch_secs();
        st.last_error = last_error.clone();
    }

    let snap = runner.get_snapshot();
    let max_stale_secs = tick_secs.saturating_mul(3).max(180);
    let tick_age_secs = now_epoch_secs().saturating_sub(snap.last_tick_ts.max(0) as u64);
    let skip_reason: Option<&str> = if last_error.is_some() {
        Some("sync_error")
    } else if circuit_tripped {
        Some("circuit_breaker")
    } else if !snap.running {
        Some("runner_stopped")
    } else if snap.tick_count == 0 || snap.last_tick_ts <= 0 {
        Some("awaiting_first_tick")
    } else if tick_age_secs > max_stale_secs {
        Some("stale_tick")
    } else if snap.status_message.contains("PAPER PAUSED") {
        Some("paper_paused")
    } else {
        None
    };

    append_audit_event(
        config_root,
        "TICK",
        serde_json::json!({
            "tick_count": snap.tick_count,
            "armed": armed.load(Ordering::SeqCst),
            "wallet_balance": wallet_balance,
            "leverage": leverage,
            "daily_realized_pnl": daily_pnl_opt,
            "live_pos": live_pos.map(|(l, q, p)| serde_json::json!({"side": if l {"LONG"} else {"SHORT"}, "qty": q, "entry": p})),
            "skip_reason": skip_reason,
            "error": last_error
        }),
    );

    if skip_reason.is_some() {
        return;
    }

    let desired = match desired_position_from_snapshot(&snap) {
        Ok(d) => d,
        Err(e) => {
            if let Ok(mut st) = live_state.write() {
                st.last_error = Some(e);
            }
            return;
        }
    };

    match (desired, live_pos) {
        (None, Some((live_is_long, live_qty, _))) if round_btc_qty(live_qty) >= 0.001 => {
            let _ = execute_or_dry_run_order(
                config_root,
                client,
                armed,
                live_state,
                !live_is_long,
                live_qty,
                true,
                "STRATEGY_FLAT_CLOSE",
            )
            .await;
        }
        (Some((want_long, want_qty, ref_price)), None) => {
            if should_block_opening_short(want_long, false, &snap) {
                eprintln!("[live_bot BLOCKED_SHORT_IN_UPTREND] Refused STRATEGY_ENTRY short in uptrend");
                append_audit_event(
                    config_root,
                    "BLOCKED_SHORT_IN_UPTREND",
                    serde_json::json!({
                        "reason": "STRATEGY_ENTRY",
                        "want_qty": want_qty,
                        "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                    }),
                );
                return;
            }
            if should_block_opening_long(want_long, false, &snap) {
                eprintln!("[live_bot BLOCKED_LONG_IN_DOWNTREND] Refused STRATEGY_ENTRY long in downtrend");
                append_audit_event(
                    config_root,
                    "BLOCKED_LONG_IN_DOWNTREND",
                    serde_json::json!({
                        "reason": "STRATEGY_ENTRY",
                        "want_qty": want_qty,
                        "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                    }),
                );
                return;
            }
            if should_block_opening_weak_candle(&snap) {
                eprintln!("[live_bot BLOCKED_WEAK_CANDLE] Refused STRATEGY_ENTRY on weak candle");
                append_audit_event(
                    config_root,
                    "BLOCKED_WEAK_CANDLE",
                    serde_json::json!({
                        "reason": "STRATEGY_ENTRY",
                        "want_qty": want_qty,
                        "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                    }),
                );
                return;
            }
            if should_block_opening_climax_exhaustion(&snap) {
                eprintln!("[live_bot BLOCKED_CLIMAX_EXHAUSTION] Refused STRATEGY_ENTRY on climax exhaustion candle");
                append_audit_event(
                    config_root,
                    "BLOCKED_CLIMAX_EXHAUSTION",
                    serde_json::json!({
                        "reason": "STRATEGY_ENTRY",
                        "want_qty": want_qty,
                        "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                    }),
                );
                return;
            }
            let target_qty = compute_live_target_qty(
                wallet_balance,
                leverage,
                ref_price,
                want_qty,
            );
            if target_qty >= 0.001 {
                if execute_or_dry_run_order(
                    config_root,
                    client,
                    armed,
                    live_state,
                    want_long,
                    target_qty,
                    false,
                    "STRATEGY_ENTRY",
                )
                .await
                .is_ok()
                {
                    let pos_entry_key = snap
                        .positions
                        .get(BYBIT_SYMBOL)
                        .map(|p| p.entry_time.clone())
                        .unwrap_or_default();
                    if let Ok(mut prev) = last_strategy_qty.write() {
                        *prev = Some((pos_entry_key, want_qty));
                    }
                }
            }
        }
        (Some((want_long, want_qty, ref_price)), Some((live_is_long, live_qty, _))) => {
            if want_long != live_is_long {
                // Close existing side first; ONLY open opposite side if close succeeds, exchange confirms flat, & breaker not breached
                let close_was_armed = armed.load(Ordering::SeqCst);
                let close_res = execute_or_dry_run_order(
                    config_root,
                    client,
                    armed,
                    live_state,
                    !live_is_long,
                    live_qty,
                    true,
                    "STRATEGY_FLIP_CLOSE",
                )
                .await;
                if close_res.is_err() {
                    return;
                }
                if close_was_armed && !armed.load(Ordering::SeqCst) {
                    return;
                }
                if armed.load(Ordering::SeqCst) {
                    match client.live_btc_position_details().await {
                        Ok(Some((_, rem, _))) if to_milli_lots(rem) >= 1 => {
                            eprintln!("[live_bot FLIP ABORT] Remaining position {rem:.4} BTC after flip close");
                            return;
                        }
                        Err(e) => {
                            eprintln!("[live_bot FLIP ABORT] Failed to verify flat after flip close: {e}");
                            return;
                        }
                        _ => {}
                    }
                    // Re-check daily loss circuit breaker after flip close
                    match client.fetch_closed_pnl(50).await.and_then(|rows| {
                        compute_daily_realized_pnl(&rows).map_err(|e| anyhow::anyhow!(e))
                    }) {
                        Ok(dpnl)
                            if effective_max_daily_loss_usd.is_finite()
                                && dpnl <= -effective_max_daily_loss_usd =>
                        {
                            armed.store(false, Ordering::SeqCst);
                            if let Ok(mut st) = live_state.write() {
                                st.armed = false;
                                st.circuit_breaker_tripped = true;
                                st.daily_realized_pnl = dpnl;
                            }
                            append_audit_event(
                                config_root,
                                "CIRCUIT_BREAKER",
                                serde_json::json!({
                                    "daily_realized_pnl": dpnl,
                                    "max_daily_loss_usd": effective_max_daily_loss_usd,
                                    "max_daily_loss_pct": 20.0,
                                    "action": "DISARMED_AFTER_FLIP_CLOSE"
                                }),
                            );
                            eprintln!("[live_bot FLIP ABORT] Daily loss ${dpnl:.2} breached -${effective_max_daily_loss_usd:.2} after close — DISARMED");
                            return;
                        }
                        Err(e) => {
                            eprintln!("[live_bot FLIP ABORT] Failed to re-check closed_pnl after close: {e}");
                            return;
                        }
                        _ => {}
                    }
                }
                if should_block_opening_short(want_long, false, &snap) {
                    eprintln!("[live_bot BLOCKED_SHORT_IN_UPTREND] Refused STRATEGY_FLIP_OPEN short in uptrend");
                    append_audit_event(
                        config_root,
                        "BLOCKED_SHORT_IN_UPTREND",
                        serde_json::json!({
                            "reason": "STRATEGY_FLIP_OPEN",
                            "want_qty": want_qty,
                            "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                        }),
                    );
                    return;
                }
                if should_block_opening_long(want_long, false, &snap) {
                    eprintln!("[live_bot BLOCKED_LONG_IN_DOWNTREND] Refused STRATEGY_FLIP_OPEN long in downtrend");
                    append_audit_event(
                        config_root,
                        "BLOCKED_LONG_IN_DOWNTREND",
                        serde_json::json!({
                            "reason": "STRATEGY_FLIP_OPEN",
                            "want_qty": want_qty,
                            "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                        }),
                    );
                    return;
                }
                if should_block_opening_weak_candle(&snap) {
                    eprintln!("[live_bot BLOCKED_WEAK_CANDLE] Refused STRATEGY_FLIP_OPEN on weak candle");
                    append_audit_event(
                        config_root,
                        "BLOCKED_WEAK_CANDLE",
                        serde_json::json!({
                            "reason": "STRATEGY_FLIP_OPEN",
                            "want_qty": want_qty,
                            "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                        }),
                    );
                    return;
                }
                if should_block_opening_climax_exhaustion(&snap) {
                    eprintln!("[live_bot BLOCKED_CLIMAX_EXHAUSTION] Refused STRATEGY_FLIP_OPEN on climax exhaustion candle");
                    append_audit_event(
                        config_root,
                        "BLOCKED_CLIMAX_EXHAUSTION",
                        serde_json::json!({
                            "reason": "STRATEGY_FLIP_OPEN",
                            "want_qty": want_qty,
                            "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                        }),
                    );
                    return;
                }
                let target_qty = compute_live_target_qty(
                    wallet_balance,
                    leverage,
                    ref_price,
                    want_qty,
                );
                if target_qty >= 0.001 {
                    if execute_or_dry_run_order(
                        config_root,
                        client,
                        armed,
                        live_state,
                        want_long,
                        target_qty,
                        false,
                        "STRATEGY_FLIP_OPEN",
                    )
                    .await
                    .is_ok()
                    {
                        let pos_entry_key = snap
                            .positions
                            .get(BYBIT_SYMBOL)
                            .map(|p| p.entry_time.clone())
                            .unwrap_or_default();
                        if let Ok(mut prev) = last_strategy_qty.write() {
                            *prev = Some((pos_entry_key, want_qty));
                        }
                    }
                }
            } else {
                // Only adjust same-side size if the strategy's own position qty changed
                // (prevents fee-churning when BTC price drifts across a 0.001 BTC notional-cap boundary)
                let pos_entry_key = snap
                    .positions
                    .get(BYBIT_SYMBOL)
                    .map(|p| p.entry_time.clone())
                    .unwrap_or_default();
                let strat_qty_changed = last_strategy_qty
                    .read()
                    .ok()
                    .map(|prev| match &*prev {
                        Some((k, q)) => *k != pos_entry_key || (*q - want_qty).abs() >= 1e-6,
                        None => true,
                    })
                    .unwrap_or(true);
                if strat_qty_changed {
                    let full_live_qty = compute_live_target_qty(
                        wallet_balance,
                        leverage,
                        ref_price,
                        want_qty,
                    );
                    let scale = snap
                        .positions
                        .get(BYBIT_SYMBOL)
                        .filter(|p| p.initial_qty.is_finite() && p.initial_qty > 0.0)
                        .map(|p| (p.qty / p.initial_qty).clamp(0.0, 1.0))
                        .unwrap_or(1.0);
                    let want_lots = to_milli_lots(round_btc_qty(full_live_qty * scale));
                    let live_lots = to_milli_lots(live_qty);
                    let delta_lots = want_lots - live_lots;
                    let resize_ok = if delta_lots <= -1 {
                        execute_or_dry_run_order(
                            config_root,
                            client,
                            armed,
                            live_state,
                            !live_is_long,
                            ((-delta_lots) as f64) / 1000.0,
                            true,
                            "STRATEGY_PARTIAL_EXIT",
                        )
                        .await
                        .is_ok()
                    } else if delta_lots >= 1 {
                        if should_block_opening_short(want_long, false, &snap) {
                            eprintln!("[live_bot BLOCKED_SHORT_IN_UPTREND] Refused STRATEGY_SCALE_IN short in uptrend");
                            append_audit_event(
                                config_root,
                                "BLOCKED_SHORT_IN_UPTREND",
                                serde_json::json!({
                                    "reason": "STRATEGY_SCALE_IN",
                                    "delta_btc": (delta_lots as f64) / 1000.0,
                                    "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                                }),
                            );
                            false
                        } else if should_block_opening_long(want_long, false, &snap) {
                            eprintln!("[live_bot BLOCKED_LONG_IN_DOWNTREND] Refused STRATEGY_SCALE_IN long in downtrend");
                            append_audit_event(
                                config_root,
                                "BLOCKED_LONG_IN_DOWNTREND",
                                serde_json::json!({
                                    "reason": "STRATEGY_SCALE_IN",
                                    "delta_btc": (delta_lots as f64) / 1000.0,
                                    "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                                }),
                            );
                            false
                        } else if should_block_opening_weak_candle(&snap) {
                            eprintln!("[live_bot BLOCKED_WEAK_CANDLE] Refused STRATEGY_SCALE_IN on weak candle");
                            append_audit_event(
                                config_root,
                                "BLOCKED_WEAK_CANDLE",
                                serde_json::json!({
                                    "reason": "STRATEGY_SCALE_IN",
                                    "delta_btc": (delta_lots as f64) / 1000.0,
                                    "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                                }),
                            );
                            false
                        } else if should_block_opening_climax_exhaustion(&snap) {
                            eprintln!("[live_bot BLOCKED_CLIMAX_EXHAUSTION] Refused STRATEGY_SCALE_IN on climax exhaustion candle");
                            append_audit_event(
                                config_root,
                                "BLOCKED_CLIMAX_EXHAUSTION",
                                serde_json::json!({
                                    "reason": "STRATEGY_SCALE_IN",
                                    "delta_btc": (delta_lots as f64) / 1000.0,
                                    "jepa_regime": snap.jepa_regime.as_ref().map(|r| r.regime.as_str()),
                                }),
                            );
                            false
                        } else {
                            execute_or_dry_run_order(
                                config_root,
                                client,
                                armed,
                                live_state,
                                want_long,
                                (delta_lots as f64) / 1000.0,
                                false,
                                "STRATEGY_SCALE_IN",
                            )
                            .await
                            .is_ok()
                        }
                    } else {
                        true
                    };
                    if resize_ok {
                        if let Ok(mut prev) = last_strategy_qty.write() {
                            *prev = Some((pos_entry_key, want_qty));
                        }
                    }
                }
            }
        }
        _ => {}
    }
}

fn spawn_web_gui(
    port: u16,
    allow_live_flatten: bool,
    config_root: PathBuf,
    runner: PaperTradingRunner,
    client: Arc<BybitClient>,
    armed: Arc<AtomicBool>,
    live_state: Arc<RwLock<LiveAccountState>>,
    exec_lock: Arc<tokio::sync::Mutex<()>>,
    rt_handle: tokio::runtime::Handle,
) {
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let addr = format!("127.0.0.1:{port}");
        let Ok(listener) = TcpListener::bind(&addr) else {
            eprintln!("live_bot: failed to bind web GUI on http://{addr}");
            return;
        };
        println!("live_bot web GUI listening on http://{addr}");
        let active = Arc::new(AtomicUsize::new(0));
        for stream in listener.incoming().flatten() {
            if active.fetch_add(1, Ordering::Relaxed) >= 32 {
                active.fetch_sub(1, Ordering::Relaxed);
                continue;
            }
            let guard = ActiveGuard(Arc::clone(&active));
            let config_root = config_root.clone();
            let runner = runner.clone();
            let client = Arc::clone(&client);
            let armed = Arc::clone(&armed);
            let live_state = Arc::clone(&live_state);
            let exec_lock = Arc::clone(&exec_lock);
            let rt_handle = rt_handle.clone();
            std::thread::spawn(move || {
                let _guard = guard;
                let mut stream = stream;
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                let mut req_bytes = Vec::with_capacity(2048);
                let mut chunk = [0u8; 1024];
                let mut headers_complete = false;
                let mut oversized = false;
                loop {
                    match stream.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            req_bytes.extend_from_slice(&chunk[..n]);
                            if req_bytes.windows(4).any(|w| w == b"\r\n\r\n") {
                                headers_complete = true;
                                break;
                            }
                            if req_bytes.len() >= 16_384 {
                                oversized = true;
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
                if req_bytes.is_empty() {
                    return;
                }
                let req = String::from_utf8_lossy(&req_bytes);
                let header_block = req.split("\r\n\r\n").next().unwrap_or("");
                let first_line = header_block.lines().next().unwrap_or("");
                let is_post = first_line.starts_with("POST ");
                let expected_origin = format!("http://127.0.0.1:{port}");
                let origins: Vec<&str> = header_block
                    .lines()
                    .skip(1)
                    .filter_map(|line| {
                        let lower = line.to_ascii_lowercase();
                        if lower.starts_with("origin:") {
                            Some(line[7..].trim())
                        } else {
                            None
                        }
                    })
                    .collect();
                let origin_ok = !is_post
                    || origins.is_empty()
                    || (origins.len() == 1 && origins[0].eq_ignore_ascii_case(&expected_origin));

                let (status, ctype, body) = if oversized {
                    (
                        "431 Request Header Fields Too Large",
                        "application/json",
                        r#"{"ok":false,"error":"headers too large"}"#.to_string(),
                    )
                } else if !headers_complete {
                    (
                        "400 Bad Request",
                        "application/json",
                        r#"{"ok":false,"error":"incomplete headers"}"#.to_string(),
                    )
                } else if !origin_ok {
                    (
                        "403 Forbidden",
                        "application/json",
                        r#"{"ok":false,"error":"forbidden origin"}"#.to_string(),
                    )
                } else if first_line.starts_with("POST /api/start ") {
                    runner.start();
                    append_audit_event(&config_root, "CONTROL", serde_json::json!({"action": "start"}));
                    ("200 OK", "application/json", r#"{"ok":true}"#.to_string())
                } else if first_line.starts_with("POST /api/stop ") {
                    runner.stop();
                    append_audit_event(&config_root, "CONTROL", serde_json::json!({"action": "stop"}));
                    ("200 OK", "application/json", r#"{"ok":true}"#.to_string())
                } else if first_line.starts_with("POST /api/disarm ") {
                    armed.store(false, Ordering::SeqCst);
                    if let Ok(mut st) = live_state.write() {
                        st.armed = false;
                    }
                    append_audit_event(&config_root, "CONTROL", serde_json::json!({"action": "disarm"}));
                    ("200 OK", "application/json", r#"{"ok":true,"armed":false}"#.to_string())
                } else if first_line.starts_with("POST /api/flatten ") {
                    armed.store(false, Ordering::SeqCst);
                    if let Ok(mut st) = live_state.write() {
                        st.armed = false;
                    }
                    runner.stop();
                    let flatten_res: Result<String, String> = rt_handle.block_on(async {
                        let _exec = exec_lock.lock().await;
                        match client.live_btc_position_details().await {
                            Ok(Some((is_long, qty, _))) if round_btc_qty(qty) >= 0.001 => {
                                let rounded = round_btc_qty(qty);
                                let link_id = next_order_link_id("flat");
                                if !allow_live_flatten {
                                    record_order(
                                        &config_root,
                                        &live_state,
                                        LiveOrderRecord {
                                            ts: now_epoch_secs(),
                                            order_link_id: link_id,
                                            side: if !is_long { "Buy" } else { "Sell" }.to_string(),
                                            qty: rounded,
                                            reduce_only: true,
                                            dry_run: true,
                                            status: "DRY_RUN".to_string(),
                                            detail: "EMERGENCY_FLATTEN (disarmed)".to_string(),
                                        },
                                    );
                                    return Ok(format!("Dry-run flatten {:.3} BTC (bot was disarmed)", rounded));
                                }
                                match client
                                    .place_live_market_order(true, !is_long, rounded, true, &link_id)
                                    .await
                                {
                                    Ok(resp) => {
                                        let oid = resp["result"]["orderId"].as_str().unwrap_or("unknown");
                                        record_order(
                                            &config_root,
                                            &live_state,
                                            LiveOrderRecord {
                                                ts: now_epoch_secs(),
                                                order_link_id: link_id,
                                                side: if !is_long { "Buy" } else { "Sell" }.to_string(),
                                                qty: rounded,
                                                reduce_only: true,
                                                dry_run: false,
                                                status: "FILLED".to_string(),
                                                detail: format!("orderId={oid} · EMERGENCY_FLATTEN"),
                                            },
                                        );
                                        if let Ok(mut st) = live_state.write() {
                                            st.position = None;
                                        }
                                        Ok(format!("Flattened {:.3} BTC (orderId={oid})", rounded))
                                    }
                                    Err(e) => {
                                        let msg = format!("Flatten order failed (bot is now DISARMED; check Bybit manually): {e}");
                                        record_order(
                                            &config_root,
                                            &live_state,
                                            LiveOrderRecord {
                                                ts: now_epoch_secs(),
                                                order_link_id: link_id,
                                                side: if !is_long { "Buy" } else { "Sell" }.to_string(),
                                                qty: rounded,
                                                reduce_only: true,
                                                dry_run: false,
                                                status: "ERROR".to_string(),
                                                detail: msg.clone(),
                                            },
                                        );
                                        if let Ok(mut st) = live_state.write() {
                                            st.last_error = Some(msg.clone());
                                        }
                                        Err(msg)
                                    }
                                }
                            }
                            Ok(_) => Ok("Already flat".to_string()),
                            Err(e) => {
                                let msg = format!("Failed to query live position (bot is now DISARMED): {e}");
                                if let Ok(mut st) = live_state.write() {
                                    st.last_error = Some(msg.clone());
                                }
                                Err(msg)
                            }
                        }
                    });
                    match flatten_res {
                        Ok(msg) => (
                            "200 OK",
                            "application/json",
                            serde_json::json!({"ok": true, "message": msg}).to_string(),
                        ),
                        Err(err) => (
                            "502 Bad Gateway",
                            "application/json",
                            serde_json::json!({"ok": false, "error": err}).to_string(),
                        ),
                    }
                } else if first_line.starts_with("GET /api/snapshot ")
                    || first_line.starts_with("GET /api/status ")
                {
                    let snap = runner.get_snapshot();
                    let mut v = serde_json::to_value(&snap).unwrap_or_else(|_| serde_json::json!({}));
                    if let Some(obj) = v.as_object_mut() {
                        if let Ok(st) = live_state.read() {
                            obj.insert(
                                "live_account".into(),
                                serde_json::to_value(&*st).unwrap_or_else(|_| serde_json::json!({})),
                            );
                        }
                    }
                    (
                        "200 OK",
                        "application/json",
                        serde_json::to_string(&v).unwrap_or_else(|_| "{}".to_string()),
                    )
                } else if first_line.starts_with("GET / ") {
                    ("200 OK", "text/html; charset=utf-8", DASHBOARD_HTML.to_string())
                } else {
                    ("404 Not Found", "application/json", r#"{"ok":false,"error":"not found"}"#.to_string())
                };

                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            });
        }
    });
}

fn main() {
    let cfg = match parse_args() {
        Ok(Some(cfg)) => cfg,
        Ok(None) => return,
        Err(err) => {
            eprintln!("error: {err}");
            std::process::exit(2);
        }
    };

    sync_strategy_from_paper_root(&cfg.config_root);

    let mode_label = if cfg.arm_live {
        "ARMED (Live Bybit v5 Mainnet orders enabled)"
    } else {
        "DISARMED (DRY-RUN — pass --arm-live to place real orders)"
    };
    println!(
        "Starting live_bot | mode={} | max_daily_loss=${:.2} | port={}",
        mode_label, cfg.max_daily_loss_usd, cfg.port
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    let client = Arc::new(BybitClient::new());
    let armed = Arc::new(AtomicBool::new(cfg.arm_live));
    let mut initial_state = LiveAccountState::new(cfg.arm_live, cfg.max_daily_loss_usd);
    initial_state.orders = load_recent_orders_from_audit(&cfg.config_root);
    initial_state.equity_history = load_recent_equity_from_audit(&cfg.config_root);
    let live_state = Arc::new(RwLock::new(initial_state));
    append_audit_event(
        &cfg.config_root,
        "STARTUP",
        serde_json::json!({
            "armed": cfg.arm_live,
            "max_daily_loss_usd": cfg.max_daily_loss_usd,
            "port": cfg.port,
            "audit_log": audit_log_path(&cfg.config_root).display().to_string()
        }),
    );
    let exec_lock = Arc::new(tokio::sync::Mutex::new(()));
    let last_strategy_qty: Arc<RwLock<Option<(String, f64)>>> = Arc::new(RwLock::new(None));

    let runner = PaperTradingRunner::spawn(cfg.config_root.clone(), cfg.tick_secs);

    if cfg.once {
        runner.force_tick();
        for _ in 0..20 {
            if runner.get_snapshot().tick_count > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        rt.block_on(sync_and_reconcile_once(
            &cfg.config_root,
            &client,
            &runner,
            &armed,
            &live_state,
            &exec_lock,
            &last_strategy_qty,
            cfg.tick_secs,
            cfg.max_daily_loss_usd,
        ));
        if let Ok(st) = live_state.read() {
            println!(
                "live_bot --once: wallet={:?} pos={:?} daily_pnl={:.2} armed={} err={:?}",
                st.wallet_balance, st.position, st.daily_realized_pnl, st.armed, st.last_error
            );
        }
        let _ = runner.shutdown();
        return;
    }

    spawn_web_gui(
        cfg.port,
        cfg.arm_live,
        cfg.config_root.clone(),
        runner.clone(),
        Arc::clone(&client),
        Arc::clone(&armed),
        Arc::clone(&live_state),
        Arc::clone(&exec_lock),
        rt.handle().clone(),
    );

    loop {
        sync_strategy_from_paper_root(&cfg.config_root);
        rt.block_on(sync_and_reconcile_once(
            &cfg.config_root,
            &client,
            &runner,
            &armed,
            &live_state,
            &exec_lock,
            &last_strategy_qty,
            cfg.tick_secs,
            cfg.max_daily_loss_usd,
        ));
        std::thread::sleep(Duration::from_secs(cfg.tick_secs));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tr_strategy::model::{PaperPosition, StrategyParams, TradeDirection, TradeStrategySnapshot};

    fn make_snapshot_with_position(direction: TradeDirection, qty: f64) -> tr_strategy::BotSnapshot {
        let tmp = std::env::temp_dir().join(format!(
            "live-bot-test-{}-{:?}",
            std::process::id(),
            direction
        ));
        let _ = std::fs::create_dir_all(&tmp);
        let bot = tr_strategy::PaperTradingBot::new(tmp.clone());
        let mut snap = tr_strategy::BotSnapshot::from_bot(&bot, 1, 1);
        let _ = std::fs::remove_dir_all(&tmp);
        snap.mark_price = Some(70_000.0);
        let mut params = StrategyParams::default();
        params.direction = direction;
        snap.positions.insert(
            BYBIT_SYMBOL.to_string(),
            PaperPosition {
                symbol: BYBIT_SYMBOL.to_string(),
                qty,
                initial_qty: qty,
                entry_price: 70_000.0,
                entry_fee: 0.0,
                peak_price: 70_000.0,
                trailing_armed: false,
                trailing_stop_price: None,
                entry_time: "2026-01-01T00:00:00Z".to_string(),
                strategy_snapshot: Some(TradeStrategySnapshot {
                    symbol: BYBIT_SYMBOL.to_string(),
                    interval: 35,
                    params,
                    target_cap_pct: 2.0,
                    stop_cap_pct: 1.0,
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
        snap
    }

    #[test]
    fn desired_position_accepts_long_and_short_under_combined_strategy_and_rejects_combined() {
        let long_snap = make_snapshot_with_position(TradeDirection::Long, 0.05);
        let long_res = desired_position_from_snapshot(&long_snap).expect("LONG should be accepted");
        assert_eq!(long_res, Some((true, 0.05, 70_000.0)));

        let short_snap = make_snapshot_with_position(TradeDirection::Short, 0.04);
        let short_res =
            desired_position_from_snapshot(&short_snap).expect("SHORT should be accepted");
        assert_eq!(short_res, Some((false, 0.04, 70_000.0)));

        let combined_snap = make_snapshot_with_position(TradeDirection::Combined, 0.03);
        let err = desired_position_from_snapshot(&combined_snap)
            .expect_err("Combined position direction must be rejected");
        assert!(err.contains("unrecognized strategy direction"));
    }

    #[test]
    fn live_bot_blocks_opening_short_in_uptrend_but_allows_long_downtrend_and_closes() {
        // 1. EMA uptrend blocks opening short, allows long, allows reduce-only close
        let mut up_snap = make_snapshot_with_position(TradeDirection::Short, 0.01);
        up_snap.chart_candles.push(tr_strategy::runner::ChartCandle {
            ts: 1_700_000_000,
            open: 70_000.0,
            high: 70_500.0,
            low: 69_900.0,
            close: 70_400.0,
            ema_fast: Some(70_200.0),
            ema_slow: Some(69_800.0),
        });
        assert!(should_block_opening_short(false, false, &up_snap)); // opening SHORT blocked
        assert!(!should_block_opening_short(true, false, &up_snap)); // opening LONG allowed
        assert!(!should_block_opening_short(false, true, &up_snap)); // reduce-only Sell allowed
        assert!(!should_block_opening_short(true, true, &up_snap)); // reduce-only Buy (close short) allowed

        // 2. JEPA Trending-Up / Bullish regime blocks opening short even without EMA uptrend
        let mut jepa_snap = make_snapshot_with_position(TradeDirection::Short, 0.01);
        jepa_snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            regime: "Trending-Up".to_string(),
            anomaly_alert: false,
            prediction_error: 0.1,
            ..Default::default()
        });
        assert!(should_block_opening_short(false, false, &jepa_snap));
        assert!(!should_block_opening_short(true, false, &jepa_snap));
        assert!(!should_block_opening_short(true, true, &jepa_snap));

        // 3. Downtrend allows opening short
        let mut down_snap = make_snapshot_with_position(TradeDirection::Short, 0.01);
        down_snap.chart_candles.push(tr_strategy::runner::ChartCandle {
            ts: 1_700_000_000,
            open: 70_000.0,
            high: 70_100.0,
            low: 69_400.0,
            close: 69_500.0,
            ema_fast: Some(69_700.0),
            ema_slow: Some(70_100.0),
        });
        down_snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            regime: "Trending-Down".to_string(),
            anomaly_alert: false,
            prediction_error: 0.1,
            ..Default::default()
        });
        assert!(!should_block_opening_short(false, false, &down_snap));
    }

    #[test]
    fn live_bot_blocks_opening_long_in_downtrend_but_allows_short_uptrend_and_closes() {
        // 1. EMA downtrend blocks opening long, allows short, allows reduce-only close
        let mut down_snap = make_snapshot_with_position(TradeDirection::Long, 0.01);
        down_snap.chart_candles.push(tr_strategy::runner::ChartCandle {
            ts: 1_700_000_000,
            open: 70_000.0,
            high: 70_100.0,
            low: 69_400.0,
            close: 69_500.0,
            ema_fast: Some(69_700.0),
            ema_slow: Some(70_100.0),
        });
        assert!(should_block_opening_long(true, false, &down_snap)); // opening LONG blocked
        assert!(!should_block_opening_long(false, false, &down_snap)); // opening SHORT allowed
        assert!(!should_block_opening_long(true, true, &down_snap)); // reduce-only Buy allowed
        assert!(!should_block_opening_long(false, true, &down_snap)); // reduce-only Sell (close long) allowed

        // 2. JEPA Trending-Down / Bearish regime blocks opening long even without EMA downtrend
        let mut jepa_snap = make_snapshot_with_position(TradeDirection::Long, 0.01);
        jepa_snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            regime: "Trending-Down".to_string(),
            anomaly_alert: false,
            prediction_error: 0.1,
            ..Default::default()
        });
        assert!(should_block_opening_long(true, false, &jepa_snap));
        assert!(!should_block_opening_long(false, false, &jepa_snap));
        assert!(!should_block_opening_long(false, true, &jepa_snap));

        // 3. Uptrend allows opening long
        let mut up_snap = make_snapshot_with_position(TradeDirection::Long, 0.01);
        up_snap.chart_candles.push(tr_strategy::runner::ChartCandle {
            ts: 1_700_000_000,
            open: 70_000.0,
            high: 70_500.0,
            low: 69_900.0,
            close: 70_400.0,
            ema_fast: Some(70_200.0),
            ema_slow: Some(69_800.0),
        });
        up_snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            regime: "Trending-Up".to_string(),
            anomaly_alert: false,
            prediction_error: 0.1,
            ..Default::default()
        });
        assert!(!should_block_opening_long(true, false, &up_snap));
    }

    #[test]
    fn live_bot_blocks_opening_on_weak_candle() {
        let mut snap = make_snapshot_with_position(TradeDirection::Long, 0.01);

        // None -> allowed
        snap.jepa_regime = None;
        assert!(!should_block_opening_weak_candle(&snap));

        // weak_candle == false -> allowed
        snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            weak_candle: false,
            ..Default::default()
        });
        assert!(!should_block_opening_weak_candle(&snap));

        // weak_candle == true -> blocked
        snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            weak_candle: true,
            ..Default::default()
        });
        assert!(should_block_opening_weak_candle(&snap));
    }

    #[test]
    fn live_bot_blocks_opening_on_climax_exhaustion() {
        let mut snap = make_snapshot_with_position(TradeDirection::Long, 0.01);

        // None -> allowed
        snap.jepa_regime = None;
        assert!(!should_block_opening_climax_exhaustion(&snap));

        // climax_exhaustion == false -> allowed
        snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            climax_exhaustion: false,
            ..Default::default()
        });
        assert!(!should_block_opening_climax_exhaustion(&snap));

        // climax_exhaustion == true -> blocked
        snap.jepa_regime = Some(tr_strategy::jepa_regime::JepaRegimeSnapshot {
            climax_exhaustion: true,
            ..Default::default()
        });
        assert!(should_block_opening_climax_exhaustion(&snap));
    }

    #[test]
    fn live_bot_dynamic_daily_loss_and_95pct_sizing_edge_cases() {
        // Default 0.0 uses 20% of wallet balance; missing/invalid wallet returns INFINITY
        assert!((resolve_effective_max_daily_loss_usd(0.0, Some(1000.0)) - 200.0).abs() < 1e-9);
        assert!(resolve_effective_max_daily_loss_usd(0.0, None).is_infinite());
        assert!(resolve_effective_max_daily_loss_usd(0.0, Some(f64::NAN)).is_infinite());
        // Explicit positive override is respected
        assert!((resolve_effective_max_daily_loss_usd(50.0, Some(1000.0)) - 50.0).abs() < 1e-9);

        // 95% wallet allocation * leverage / ref_price, rounded down to 0.001 BTC
        let qty = compute_live_target_qty(Some(1000.0), Some(10.0), 100_000.0, 0.01);
        assert!((qty - 0.095).abs() < 1e-9);
        // Invalid ref_price returns 0.0
        assert_eq!(compute_live_target_qty(Some(1000.0), Some(10.0), 0.0, 0.01), 0.0);
        assert_eq!(compute_live_target_qty(Some(1000.0), Some(10.0), f64::NAN, 0.01), 0.0);
    }
}
