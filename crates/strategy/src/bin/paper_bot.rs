use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tr_strategy::PaperTradingRunner;

const STRATEGY_UPDATE_INTERVAL_SECS: u64 = 86_400;

struct Config {
    config_root: PathBuf,
    tick_secs: u64,
    port: u16,
    once: bool,
}

fn parse_args() -> Result<Option<Config>, String> {
    let mut config_root = tr_data::runtime_dir();
    let mut tick_secs = 60_u64;
    let mut port = 8787_u16;
    let mut once = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                println!(
                    "usage: paper_bot [--config-root PATH] [--tick-secs N] [--port PORT] [--once]\n\
                     \n\
                     Options:\n\
                     \x20 --config-root PATH  Runtime/state directory (default: {})\n\
                     \x20 --tick-secs N       Tick interval in seconds (default: 60)\n\
                     \x20 --port PORT         Local web GUI port (default: 8787)\n\
                     \x20 --once              Run one forced tick, print snapshot, and exit",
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
                    .max(1);
            }
            "--port" => {
                let value = args
                    .next()
                    .ok_or_else(|| "--port requires a port number".to_string())?;
                port = value
                    .parse::<u16>()
                    .map_err(|_| format!("invalid --port value: {value}"))?;
            }
            "--once" => {
                once = true;
            }
            other => {
                return Err(format!("unknown argument: {other}"));
            }
        }
    }

    Ok(Some(Config {
        config_root,
        tick_secs,
        port,
        once,
    }))
}

fn print_snapshot(snap: &tr_strategy::BotSnapshot) {
    println!(
        "[tick={}] running={} symbol={} balance={:.2} pos_qty={:.4} status={}",
        snap.tick_count,
        snap.running,
        snap.active_symbol,
        snap.paper_balance,
        snap.position_qty,
        snap.status_message
    );
}

const DASHBOARD_HTML: &str = include_str!("paper_bot_dashboard.html");

fn summarize_variants(items: &[serde_json::Value]) -> String {
    items
        .iter()
        .map(|v| {
            v.as_object()
                .and_then(|o| o.keys().next().cloned())
                .or_else(|| v.as_str().map(str::to_string))
                .unwrap_or_else(|| "?".into())
        })
        .collect::<Vec<_>>()
        .join(" + ")
}

/// Dashboard candidates must represent an observed execution opportunity, not
/// an unevaluated/no-op row emitted by exploratory staged research.  Weak
/// evidence remains useful when it has at least one campaign/trade; zero-trade
/// rows belong in diagnostics only and must never be labelled "Top".
fn is_dashboard_candidate(metrics: &serde_json::Value) -> bool {
    let campaigns = metrics
        .get("campaign_count")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let trades = metrics
        .get("trade_count")
        .and_then(serde_json::Value::as_u64)
        .or_else(|| {
            metrics
                .get("fill_count")
                .and_then(serde_json::Value::as_u64)
        })
        .unwrap_or(0);
    campaigns > 0 && trades > 0
}

#[allow(clippy::collapsible_if)]
fn load_active_and_top_candidates(
    config_root: &std::path::Path,
    show_current_candidates: bool,
) -> (String, Vec<serde_json::Value>) {
    let paper_path = config_root
        .join("strategies")
        .join("US-BTCUSDT")
        .join("paper.json");
    let active_strategy = std::fs::read_to_string(&paper_path)
        .ok()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .and_then(|v| {
            let alt = v.get("alternative_params")?;
            // The UI must not call a malformed/stale paper file active.  The
            // runner applies this same promotion-shape validation on reload;
            // mirror it here so status cannot contradict execution.
            let params: tr_strategy::AlternativeGridParams =
                serde_json::from_value(alt.clone()).ok()?;
            params.validate_for_promotion().ok()?;
            let entries = summarize_variants(alt.get("entries")?.as_array()?);
            let exits = summarize_variants(alt.get("exits")?.as_array()?);
            let fast = alt
                .get("safety_ema_fast")
                .and_then(|x| x.as_u64())
                .unwrap_or(0);
            let slow = alt
                .get("safety_ema_slow")
                .and_then(|x| x.as_u64())
                .unwrap_or(0);
            Some(format!(
                "Entries: [{entries}] · Exits: [{exits}] · Safety EMA: {fast}/{slow}"
            ))
        })
        .unwrap_or_else(|| "No active alternative_params in paper.json".into());

    let research_dir = config_root.join("research");
    let mut latest: Option<(std::time::SystemTime, PathBuf)> = None;
    if let Ok(entries) = std::fs::read_dir(&research_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.starts_with("staged-backtest-BTCUSDT-") && name.ends_with(".json") {
                if let Ok(meta) = entry.metadata() {
                    if let Ok(mtime) = meta.modified() {
                        if latest.as_ref().is_none_or(|(t, _)| mtime > *t) {
                            latest = Some((mtime, path));
                        }
                    }
                }
            }
        }
    }
    let mut top_candidates = Vec::new();
    if !show_current_candidates {
        return (active_strategy, top_candidates);
    }
    if let Some((_, path)) = latest {
        if let Ok(raw) = std::fs::read_to_string(&path) {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) {
                if let Some(arr) = v.get("combination_search").and_then(|x| x.as_array()) {
                    let mut list: Vec<(f64, serde_json::Value)> = arr
                        .iter()
                        .filter_map(|c| {
                            let m = c.get("metrics")?;
                            let ret = m.get("total_return_pct")?.as_f64()?;
                            let dd = m.get("max_drawdown_pct")?.as_f64()?;
                            let pf = m.get("profit_factor")?.as_f64()?;
                            let wr = m.get("win_rate_pct")?.as_f64()?;
                            let camp = m.get("campaign_count")?.as_u64()?;
                            let trades = m
                                .get("trade_count")
                                .and_then(|v| v.as_u64())
                                .or_else(|| m.get("fill_count").and_then(|v| v.as_u64()))
                                .unwrap_or(0);
                            // Preserve weak evidence for diagnosis, but never
                            // put a no-op/zero-trade row in the Top Candidates
                            // API. Those rows remain available in the staged
                            // report for diagnostics.
                            if !is_dashboard_candidate(m) {
                                return None;
                            }
                            // Only hard safety failures are excluded beyond
                            // the no-op filter above.
                            let liquidated = c
                                .get("result")
                                .and_then(|result| result.get("trades"))
                                .and_then(|trades| trades.as_array())
                                .is_some_and(|trades| {
                                    trades.iter().any(|trade| {
                                        trade.get("reason").and_then(|r| r.as_str())
                                            == Some("LIQUIDATION")
                                    })
                                });
                            let structural_invalid = c
                                .get("params")
                                .and_then(|params| {
                                    serde_json::from_value::<tr_strategy::AlternativeGridParams>(
                                        params.clone(),
                                    )
                                    .ok()
                                })
                                .is_none_or(|params| params.validate_for_promotion().is_err());
                            if !ret.is_finite()
                                || !dd.is_finite()
                                || !pf.is_finite()
                                || !(0.0..tr_strategy::model::MAX_FULL_WINDOW_DRAWDOWN_PCT)
                                    .contains(&dd)
                                || liquidated
                                || structural_invalid
                            {
                                return None;
                            }
                            let classification = if ret <= 0.0
                                || pf < 1.0
                                || camp < tr_strategy::MIN_BACKTEST_TRADES as u64
                                || m.get("weak_evidence")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(false)
                            {
                                "SOFT_EVIDENCE"
                            } else {
                                "QUALIFIED_METRICS"
                            };
                            let cum_loss_pct = if pf > 1.0 && ret > 0.0 {
                                ret / (pf - 1.0)
                            } else if pf < 1.0 && ret < 0.0 {
                                ret.abs() / (1.0 - pf)
                            } else {
                                0.0
                            };
                            let p = c.get("params")?;
                            let entries = summarize_variants(p.get("entries")?.as_array()?);
                            let exits = summarize_variants(p.get("exits")?.as_array()?);
                            Some((
                                ret,
                                serde_json::json!({
                                    "return_pct": ret,
                                    "drawdown_pct": dd,
                                    "cum_loss_pct": cum_loss_pct,
                                    "profit_factor": pf,
                                    "win_rate_pct": wr,
                                    "campaigns": camp,
                                    "trades": trades,
                                    "entries": entries,
                                    "exits": exits,
                                    "classification": classification,
                                }),
                            ))
                        })
                        .collect();
                    list.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
                    top_candidates = list.into_iter().take(6).map(|(_, row)| row).collect();
                }
            }
        }
    }
    (active_strategy, top_candidates)
}

fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn has_open_position(snap: &tr_strategy::BotSnapshot) -> bool {
    snap.position_qty > 0.0 || snap.positions.values().any(|p| p.qty > 0.0)
}

fn maybe_update_24h_strategy(
    config_root: &std::path::Path,
    config_root_24h: &std::path::Path,
    snap_24h: &tr_strategy::BotSnapshot,
    last_update_24h: &AtomicU64,
) -> bool {
    if has_open_position(snap_24h) {
        return false;
    }
    let src = config_root
        .join("strategies")
        .join("US-BTCUSDT")
        .join("paper.json");
    if !src.exists() {
        return false;
    }
    let dst = config_root_24h
        .join("strategies")
        .join("US-BTCUSDT")
        .join("paper.json");
    let now = now_epoch_secs();
    let last = last_update_24h.load(Ordering::Relaxed);
    let has_active = dst.exists() && !snap_24h.status_message.contains("waiting for a qualified");
    if !has_active {
        last_update_24h.store(0, Ordering::Relaxed);
    }
    if has_active && last > 0 && now.saturating_sub(last) < STRATEGY_UPDATE_INTERVAL_SECS {
        return false;
    }
    if let Some(parent) = dst.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if std::fs::copy(&src, &dst).is_ok() {
        last_update_24h.store(now, Ordering::Relaxed);
        return true;
    }
    false
}

fn build_trader_24h_status(
    snap_24h: &tr_strategy::BotSnapshot,
    config_root_24h: &std::path::Path,
    last_update_24h: &AtomicU64,
) -> serde_json::Value {
    let reconciled_trades: Vec<serde_json::Value> = snap_24h
        .trade_history
        .iter()
        .map(|trade| {
            // Historical records predate the centralized ledger. Recompute
            // their USDT-linear long PnL from fills and persisted costs so
            // old rows use the same accounting displayed for new rows.
            let is_short = trade
                .strategy_snapshot
                .as_ref()
                .is_some_and(|s| matches!(s.params.direction, tr_strategy::TradeDirection::Short));
            let raw_gross = trade.qty * (trade.exit_price - trade.entry_price);
            let gross = if is_short { -raw_gross } else { raw_gross };
            let costs = if trade.costs.is_finite() && trade.costs >= 0.0 {
                trade.costs
            } else {
                0.0
            };
            let net = gross - costs;
            let margin = trade.qty * trade.entry_price / tr_data::ISOLATED_LEVERAGE as f64;
            serde_json::json!({
                "entry_time": trade.entry_time,
                "exit_time": trade.exit_time,
                "entry_price": trade.entry_price,
                "exit_price": trade.exit_price,
                "qty": trade.qty,
                "gross_pnl": gross,
                "costs": costs,
                "net_pnl": net,
                "return_pct": if margin > 0.0 { net / margin * 100.0 } else { 0.0 },
                "reason": trade.reason,
                "strategy_snapshot": trade.strategy_snapshot,
            })
        })
        .collect();
    let pnl: f64 = reconciled_trades
        .iter()
        .filter_map(|trade| trade.get("net_pnl").and_then(|value| value.as_f64()))
        .sum();
    let open_pos = snap_24h.positions.values().find(|p| p.qty > 0.0);
    let pnl_pct = (pnl / tr_strategy::DEFAULT_TESTING_BALANCE) * 100.0;
    let position_open = open_pos.is_some() || snap_24h.position_qty > 0.0;
    let position_is_short = open_pos
        .and_then(|p| p.strategy_snapshot.as_ref())
        .is_some_and(|s| matches!(s.params.direction, tr_strategy::TradeDirection::Short));
    let position_side = if position_open {
        Some(if position_is_short { "SHORT" } else { "LONG" })
    } else {
        None
    };
    let position_qty = open_pos.map(|p| p.qty).unwrap_or(snap_24h.position_qty);
    let position_entry_price = open_pos.map(|p| p.entry_price).unwrap_or(0.0);
    let (active_strategy, _) = load_active_and_top_candidates(config_root_24h, true);
    let last = last_update_24h.load(Ordering::Relaxed);
    let next_update_secs = if last == 0 {
        0
    } else {
        STRATEGY_UPDATE_INTERVAL_SECS.saturating_sub(now_epoch_secs().saturating_sub(last))
    };

    serde_json::json!({
        "running": snap_24h.running,
        "tick_count": snap_24h.tick_count,
        "wallet_balance": snap_24h
            .margin
            .map(|m| m.wallet_balance_after_costs)
            .or(Some(snap_24h.paper_balance)),
        "available_balance": snap_24h
            .margin
            .map(|m| m.available_balance)
            .or(Some(snap_24h.paper_balance)),
        "position_margin": snap_24h.margin.map(|m| m.isolated_margin),
        "mark_price": snap_24h.mark_price,
        "unrealized_pnl": snap_24h.margin.map(|m| m.unrealized_pnl),
        "maintenance_margin": snap_24h.margin.map(|m| m.maintenance_margin),
        "liquidation_price": snap_24h.margin.map(|m| m.liquidation_price),
        "bankruptcy_price": snap_24h.margin.map(|m| m.bankruptcy_price),
        "pnl": pnl,
        "pnl_pct": pnl_pct,
        "position_open": position_open,
        "position_side": position_side,
        "position_qty": position_qty,
        "position_entry_price": position_entry_price,
        "active_strategy": active_strategy,
        "next_update_secs": next_update_secs,
        "status_message": snap_24h.status_message,
        "regime": snap_24h.jepa_regime.as_ref().map(|j| j.regime.as_str()).unwrap_or("Unknown"),
        "anomaly_alert": snap_24h.jepa_regime.as_ref().map(|j| j.anomaly_alert).unwrap_or(false),
        "prediction_error": snap_24h.jepa_regime.as_ref().map(|j| j.prediction_error).unwrap_or(0.0),
        "trades": reconciled_trades,
    })
}

async fn spawn_intracandle_stop_monitor(runner: PaperTradingRunner) {
    tokio::spawn(async move {
        let mut last_trigger = std::time::Instant::now() - Duration::from_secs(60);
        loop {
            let Ok(mut ws) =
                tr_data::ws::Socket::connect("wss://stream.bybit.com/v5/public/linear").await
            else {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            };
            let sub = r#"{"op":"subscribe","args":["tickers.BTCUSDT"]}"#.to_string();
            if ws.send(sub).await.is_err() {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
            println!("[intracandle-monitor] subscribed to Bybit tickers.BTCUSDT");
            while let Some(Ok(text)) = ws.next().await {
                let Ok(val) = serde_json::from_str::<serde_json::Value>(&text) else {
                    continue;
                };
                let data = val.get("data");
                let price_opt = data
                    .and_then(|d| d.get("markPrice").or_else(|| d.get("lastPrice")))
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|p| p.is_finite() && *p > 0.0);
                let Some(live_price) = price_opt else {
                    continue;
                };
                let snap = runner.get_snapshot();
                if !snap.running || !has_open_position(&snap) {
                    continue;
                }
                let mut breached = false;
                if let Some(m) = snap.margin {
                    let liq = m.liquidation_price;
                    if liq.is_finite() && liq > 0.0 {
                        // Trigger early if live price approaches liquidation within 0.2%
                        let dist = ((live_price - liq).abs() / liq).max(0.0);
                        if dist <= 0.002 {
                            breached = true;
                        }
                    }
                }
                if !breached
                    && let Some(pos) = snap.positions.values().find(|p| p.qty > 0.0)
                    && pos.entry_price > 0.0
                {
                    let adverse_pct = ((live_price - pos.entry_price).abs() / pos.entry_price) * 100.0;
                    if adverse_pct >= 2.5 {
                        breached = true;
                    }
                }
                if breached && last_trigger.elapsed() >= Duration::from_secs(5) {
                    last_trigger = std::time::Instant::now();
                    println!(
                        "[intracandle-monitor] live price {:.2} breached intracandle guard; forcing immediate tick",
                        live_price
                    );
                    runner.force_tick();
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

async fn spawn_web_gui(
    runner: PaperTradingRunner,
    runner_24h: PaperTradingRunner,
    config_root: PathBuf,
    config_root_24h: PathBuf,
    last_update_24h: Arc<AtomicU64>,
    port: u16,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = format!("127.0.0.1:{port}");
    let Ok(listener) = tokio::net::TcpListener::bind(&addr).await else {
        eprintln!("warning: could not bind web GUI on http://{addr}");
        return;
    };
    println!("web GUI listening on http://{addr}");
    // Bound detached request tasks so repeated local polling cannot grow
    // memory without limit when clients stop reading responses.
    let active_requests = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                continue;
            };
            if active_requests.fetch_add(1, Ordering::AcqRel) >= 32 {
                active_requests.fetch_sub(1, Ordering::AcqRel);
                let _ = stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                continue;
            }
            let runner = runner.clone();
            let runner_24h = runner_24h.clone();
            let config_root = config_root.clone();
            let config_root_24h = config_root_24h.clone();
            let last_update_24h = last_update_24h.clone();
            let active_requests = active_requests.clone();
            tokio::spawn(async move {
                struct RequestGuard(Arc<AtomicUsize>);
                impl Drop for RequestGuard {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, Ordering::AcqRel);
                    }
                }
                let _guard = RequestGuard(active_requests);
                let mut buf = [0_u8; 1024];
                let n = match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
                    .await
                {
                    Ok(Ok(n)) if n > 0 => n,
                    Ok(Ok(_)) => return,
                    Ok(Err(error)) => {
                        eprintln!("paper bot HTTP request read failed: {error}");
                        return;
                    }
                    Err(_) => {
                        eprintln!("paper bot HTTP request read timed out");
                        return;
                    }
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let (status, ctype, body) = if req.starts_with("POST /api/start") {
                    runner.start();
                    runner_24h.start();
                    ("200 OK", "application/json", r#"{"ok":true}"#.to_string())
                } else if req.starts_with("POST /api/stop") {
                    runner.stop();
                    runner_24h.stop();
                    ("200 OK", "application/json", r#"{"ok":true}"#.to_string())
                } else if req.starts_with("POST /api/apply-latest-24h") {
                    let snap_24h = runner_24h.get_snapshot();
                    if has_open_position(&snap_24h) {
                        (
                            "409 Conflict",
                            "application/json",
                            r#"{"ok":false,"message":"Close the 24h paper position before applying a new strategy."}"#.to_string(),
                        )
                    } else {
                        last_update_24h.store(0, Ordering::Relaxed);
                        if maybe_update_24h_strategy(
                            &config_root,
                            &config_root_24h,
                            &snap_24h,
                            &last_update_24h,
                        ) {
                            runner_24h.force_tick();
                            (
                                "200 OK",
                                "application/json",
                                r#"{"ok":true,"message":"Latest eligible strategy applied."}"#
                                    .to_string(),
                            )
                        } else {
                            (
                                "404 Not Found",
                                "application/json",
                                r#"{"ok":false,"message":"No latest eligible strategy is available."}"#.to_string(),
                            )
                        }
                    }
                } else if req.starts_with("GET /api/snapshot") || req.starts_with("GET /api/status")
                {
                    let snap = runner.get_snapshot();
                    let snap_24h = runner_24h.get_snapshot();
                    let show_current_candidates = false;
                    let (active_strategy, top_candidates) =
                        load_active_and_top_candidates(&config_root, show_current_candidates);
                    let trader_24h =
                        build_trader_24h_status(&snap_24h, &config_root_24h, &last_update_24h);
                    let mut val =
                        serde_json::to_value(&snap).unwrap_or_else(|_| serde_json::json!({}));
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("active_strategy".into(), serde_json::json!(active_strategy));
                        obj.insert("top_candidates".into(), serde_json::json!(top_candidates));
                        obj.insert("trader_24h".into(), trader_24h);
                    }
                    let json = serde_json::to_string(&val).unwrap_or_else(|_| "{}".into());
                    ("200 OK", "application/json", json)
                } else {
                    (
                        "200 OK",
                        "text/html; charset=utf-8",
                        DASHBOARD_HTML.to_string(),
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ =
                    tokio::time::timeout(Duration::from_secs(5), stream.write_all(resp.as_bytes()))
                        .await;
            });
        }
    });
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let Some(cfg) = parse_args().map_err(|err| format!("{err} (try --help)"))? else {
        return Ok(());
    };

    std::fs::create_dir_all(&cfg.config_root)?;
    let config_root_24h = cfg.config_root.join("paper_24h");
    std::fs::create_dir_all(&config_root_24h)?;
    println!(
        "starting Bybit BTC Strategy Lab Paper Trader (config_root={}, tick_secs={}, paper_only={})",
        cfg.config_root.display(),
        cfg.tick_secs,
        tr_data::PAPER_ONLY
    );

    let runner = PaperTradingRunner::spawn(cfg.config_root.clone(), cfg.tick_secs);
    let runner_24h = PaperTradingRunner::spawn(config_root_24h.clone(), cfg.tick_secs);
    let last_update_24h = Arc::new(AtomicU64::new(0));
    let initial_24h = runner_24h.get_snapshot();
    maybe_update_24h_strategy(
        &cfg.config_root,
        &config_root_24h,
        &initial_24h,
        &last_update_24h,
    );
    let initial = runner.get_snapshot();
    print_snapshot(&initial);

    if cfg.once {
        runner.force_tick();
        runner_24h.force_tick();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let snap = runner.get_snapshot();
        let snap_24h = runner_24h.get_snapshot();
        maybe_update_24h_strategy(
            &cfg.config_root,
            &config_root_24h,
            &snap_24h,
            &last_update_24h,
        );
        print_snapshot(&snap);
        // Wait for both owning workers to checkpoint before exiting.
        let shutdown_15m = runner.shutdown();
        let shutdown_24h = runner_24h.shutdown();
        if !shutdown_15m || !shutdown_24h {
            eprintln!("warning: paper runner shutdown was not acknowledged");
        }
        return Ok(());
    }

    spawn_intracandle_stop_monitor(runner.clone()).await;
    spawn_web_gui(
        runner.clone(),
        runner_24h.clone(),
        cfg.config_root.clone(),
        config_root_24h.clone(),
        last_update_24h.clone(),
        cfg.port,
    )
    .await;

    let mut last_tick_count = initial.tick_count;
    let mut last_status = initial.status_message;
    let mut last_tick_24h = runner_24h.get_snapshot().tick_count;
    let mut poll = tokio::time::interval(Duration::from_secs(1));
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("shutdown requested; stopping paper bot");
                let shutdown_15m = runner.shutdown();
                let shutdown_24h = runner_24h.shutdown();
                if !shutdown_15m || !shutdown_24h {
                    eprintln!("warning: paper runner shutdown was not acknowledged");
                }
                break;
            }
            _ = terminate.recv() => {
                println!("termination requested; stopping paper bot");
                let shutdown_15m = runner.shutdown();
                let shutdown_24h = runner_24h.shutdown();
                if !shutdown_15m || !shutdown_24h {
                    eprintln!("warning: paper runner shutdown was not acknowledged");
                }
                break;
            }
            _ = poll.tick() => {
                let snap = runner.get_snapshot();
                if snap.tick_count != last_tick_count || snap.status_message != last_status {
                    print_snapshot(&snap);
                    last_tick_count = snap.tick_count;
                    last_status = snap.status_message;
                }
                let snap_24h = runner_24h.get_snapshot();
                if snap_24h.running && snap_24h.tick_count != last_tick_24h {
                    last_tick_24h = snap_24h.tick_count;
                    maybe_update_24h_strategy(
                        &cfg.config_root,
                        &config_root_24h,
                        &snap_24h,
                        &last_update_24h,
                    );
                }
            }
        }
    }

    Ok(())
}
