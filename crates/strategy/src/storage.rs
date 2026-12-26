use crate::model::{
    BacktestResult, DEFAULT_TESTING_BALANCE, STRATEGY_INTERVALS, StrategyParams, SymbolPaperConfig,
    TradingSystemConfig, is_promotion_eligible, normalize_strategy_interval,
};
use anyhow::{Context, Result};
use rusqlite::params;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BacktestStatsRecord {
    pub interval: usize,
    pub return_pct: f64,
    pub win_rate: f64,
    pub profit_factor: f64,
    pub total_trades: usize,
    pub cum_pnl_usd: f64,
    #[serde(default)]
    pub campaign_count: usize,
    #[serde(default)]
    pub fill_count: usize,
    #[serde(default)]
    pub build_hash: String,
    #[serde(default)]
    pub config_hash: String,
    #[serde(default)]
    pub recorded_at: i64,
}

fn result_metadata(res: &BacktestResult) -> (String, String) {
    // Package versions are not source provenance; unknown builds must remain
    // visibly unproven rather than masquerading as a current deployment.
    let build_hash = option_env!("GIT_COMMIT_HASH")
        .unwrap_or("unknown")
        .to_string();
    let config_hash = candidate_fingerprint(&res.symbol, res.interval, &res.params);
    (build_hash, config_hash)
}

/// Stable identity of the exact candidate consumed by research and execution.
/// This deliberately uses an explicit versioned record and SHA-256 rather than
/// Rust's `DefaultHasher`, whose output is not a durable cross-process contract.
pub fn candidate_fingerprint(symbol: &str, interval: usize, params: &StrategyParams) -> String {
    use sha2::{Digest, Sha256};
    #[derive(serde::Serialize)]
    struct Candidate<'a> {
        schema_version: u32,
        symbol: &'a str,
        interval: usize,
        params: &'a StrategyParams,
    }
    let bytes = serde_json::to_vec(&Candidate {
        schema_version: 1,
        symbol,
        interval,
        params,
    })
    .expect("candidate identity must serialize");
    format!("{:x}", Sha256::digest(bytes))
}

static INITIALIZED_PARAM_DBS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

fn open_param_db(root: &Path) -> Result<rusqlite::Connection> {
    let path = root.join("bars.sqlite3");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let conn = rusqlite::Connection::open(&path)?;
    conn.busy_timeout(std::time::Duration::from_secs(15))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "foreign_keys", true)?;

    let cache = INITIALIZED_PARAM_DBS.get_or_init(|| Mutex::new(HashSet::new()));
    let already_initialized = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(&path);
    if !already_initialized {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS profitable_strategy_params (
                symbol TEXT NOT NULL, interval INTEGER NOT NULL, params_json TEXT NOT NULL,
                return_pct REAL NOT NULL, total_trades INTEGER NOT NULL, updated_at INTEGER NOT NULL,
                PRIMARY KEY(symbol, interval, params_json)
            );
            CREATE TABLE IF NOT EXISTS best_interval_evidence (
                symbol TEXT PRIMARY KEY, interval INTEGER NOT NULL, return_pct REAL NOT NULL,
                win_rate REAL NOT NULL, profit_factor REAL NOT NULL, total_trades INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS research_runs (
                run_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, interval INTEGER NOT NULL,
                scored_start_ts INTEGER, scored_end_ts INTEGER, input_rows INTEGER NOT NULL,
                scored_rows INTEGER NOT NULL, expected_scored_rows INTEGER NOT NULL,
                data_hash TEXT NOT NULL, manifest_json TEXT NOT NULL, created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS interval_evidence (
                symbol TEXT NOT NULL, interval INTEGER NOT NULL, return_pct REAL NOT NULL,
                win_rate REAL NOT NULL, profit_factor REAL NOT NULL, total_trades INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY(symbol, interval)
            );
            CREATE TABLE IF NOT EXISTS staged_promotion_evidence (
                digest TEXT PRIMARY KEY, evidence BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS winning_strategies (
                id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, interval INTEGER NOT NULL,
                direction TEXT NOT NULL, rank INTEGER NOT NULL, source TEXT NOT NULL,
                params_json TEXT NOT NULL, result_json TEXT NOT NULL, created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS winning_strategies_batch
                ON winning_strategies(symbol, source, interval, rank, created_at, id);
            CREATE TABLE IF NOT EXISTS equation_winning_strategies (
                id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, interval INTEGER NOT NULL,
                strategy_id TEXT NOT NULL, rank INTEGER NOT NULL, source TEXT NOT NULL,
                rewrite_json TEXT NOT NULL, result_json TEXT NOT NULL, evidence_json TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS optimizer_direction_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, interval INTEGER NOT NULL,
                direction TEXT NOT NULL, candidate_count INTEGER NOT NULL, completed_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS live_execution_fills (
                exec_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, ts_ms INTEGER NOT NULL,
                side TEXT NOT NULL, price REAL NOT NULL, qty REAL NOT NULL,
                fee REAL NOT NULL, is_maker INTEGER NOT NULL, stored_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS live_recovery_snapshot (
                id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER NOT NULL,
                cursor_ms INTEGER NOT NULL, risk_json TEXT
            );
            CREATE TABLE IF NOT EXISTS research_tasks (
                id TEXT PRIMARY KEY, hypothesis_type TEXT NOT NULL, params_json TEXT NOT NULL,
                config_json TEXT NOT NULL, source_start_ts INTEGER NOT NULL, source_end_ts INTEGER NOT NULL,
                source_candle_hash TEXT NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL, claimed_at INTEGER, attempt_count INTEGER NOT NULL DEFAULT 0,
                error TEXT, result_manifest_ref TEXT
            );",
        )?;
        conn.execute(
            "DELETE FROM interval_evidence WHERE interval NOT IN (5, 15, 30)",
            [],
        )?;
        conn.execute(
            "DELETE FROM best_interval_evidence WHERE interval NOT IN (5, 15, 30)",
            [],
        )?;
        conn.execute(
            "DELETE FROM profitable_strategy_params WHERE interval NOT IN (5, 15, 30)",
            [],
        )?;
        conn.execute(
            "DELETE FROM winning_strategies WHERE interval NOT IN (5, 15, 30)",
            [],
        )?;
        conn.execute(
            "DELETE FROM equation_winning_strategies WHERE interval NOT IN (5, 15, 30)",
            [],
        )?;
        conn.execute(
            "DELETE FROM optimizer_direction_runs WHERE interval NOT IN (5, 15, 30)",
            [],
        )?;
        cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(path);
    }
    Ok(conn)
}

/// Loads the long-only winner. The tuple return is retained for old callers;
/// both values are the persisted long parameters and no short row is read.
pub fn load_unified_promoted_params(
    root: &Path,
    symbol: &str,
    interval: usize,
) -> Option<(StrategyParams, StrategyParams)> {
    let (stored_interval, long, short, _) = load_latest_unified_promoted(root, symbol)?;
    (stored_interval == normalize_strategy_interval(interval)).then_some((long, short))
}

/// Loads the newest long-only winner for the symbol. The compatibility tuple
/// repeats the long parameters; no short parameters are persisted or loaded.
///
/// This is intentionally not interval-selected: the latest persisted winner
/// is the source of truth for paper trading.  Incomplete or invalid batches
/// are skipped so a transient/legacy row can never activate a one-sided
/// strategy.
pub fn load_latest_unified_promoted_with_created_at(
    root: &Path,
    symbol: &str,
) -> Option<(usize, StrategyParams, StrategyParams, BacktestResult, i64)> {
    let conn = open_param_db(root).ok()?;
    let cutoff = chrono::Utc::now().timestamp() - 24 * 60 * 60;
    // A Combined row closes a batch. Match its preceding Long row within
    // that batch even when consecutive writes have the same timestamp.
    let mut stmt = conn
        .prepare(
            "SELECT c.created_at,c.interval,l.params_json,l.result_json,c.result_json
         FROM winning_strategies c JOIN winning_strategies l ON l.id = (
             SELECT MAX(p.id) FROM winning_strategies p
             WHERE p.id<c.id AND p.symbol=c.symbol AND p.interval=c.interval
               AND p.source=c.source AND p.rank=c.rank AND p.created_at=c.created_at
               AND p.direction IN ('Long','Combined'))
         WHERE c.symbol=?1 AND c.source IN ('unified_long_short_winner','staged_full_window')
           AND c.created_at>=?2 AND c.direction='Combined' AND l.direction='Long'
         ORDER BY c.created_at DESC,c.id DESC",
        )
        .ok()?;
    let mut rows = stmt.query(params![symbol, cutoff]).ok()?;
    while let Some(row) = rows.next().ok()? {
        let interval = usize::try_from(row.get::<_, i64>(1).ok()?).ok()?;
        let parse_result = |index| {
            serde_json::from_str::<BacktestResult>(row.get_ref(index).ok()?.as_str().ok()?).ok()
        };
        let (Some(long), Some(combined)) = (parse_result(3), parse_result(4)) else {
            continue;
        };
        let Ok(params) =
            serde_json::from_str::<StrategyParams>(row.get_ref(2).ok()?.as_str().ok()?)
        else {
            continue;
        };
        if STRATEGY_INTERVALS.contains(&interval)
            && params.direction == crate::model::TradeDirection::Combined
            && long.params == params
            && [&long, &combined]
                .iter()
                .all(|r| r.symbol == symbol && r.interval == interval && is_promotion_eligible(r))
        {
            return Some((interval, params.clone(), params, combined, row.get(0).ok()?));
        }
    }
    None
}

/// Loads the newest promotion-qualified unified winner without exposing the
/// storage timestamp to legacy callers.
pub fn load_latest_unified_promoted(
    root: &Path,
    symbol: &str,
) -> Option<(usize, StrategyParams, StrategyParams, BacktestResult)> {
    load_latest_unified_promoted_with_created_at(root, symbol)
        .map(|(interval, long, short, result, _created_at)| (interval, long, short, result))
}

/// Loads the best currently persisted, promotion-qualified BTCUSDT result.
/// The JSON summary is only a cache; SQLite is authoritative and survives a
/// research-cycle reset of `backtest_stats.json`.
pub fn load_promoted_stats(root: &Path, _symbol: &str) -> Option<BacktestStatsRecord> {
    let conn = open_param_db(root).ok()?;
    let mut stmt = conn
        .prepare(
            "SELECT created_at, result_json FROM winning_strategies
             WHERE symbol = ?1 AND source IN ('unified_long_short_winner','staged_full_window') AND direction = 'Combined'
             ORDER BY created_at DESC, rank ASC",
        )
        .ok()?;
    let rows = stmt
        .query_map(params![tr_data::BYBIT_SYMBOL], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .ok()?;
    let mut best: Option<BacktestStatsRecord> = None;
    let mut latest_batch: Option<i64> = None;
    for (created_at, raw) in rows.flatten() {
        let Ok(result) = serde_json::from_str::<BacktestResult>(&raw) else {
            continue;
        };
        if !is_promotion_eligible(&result) {
            continue;
        }
        // Never reinterpret legacy evidence as current production evidence.
        // Normalizing a historical 7m/other-interval row to 35m makes the
        // dashboard display stale results as if they belonged to the active
        // paper strategy. The raw persisted interval must match exactly.
        if !STRATEGY_INTERVALS.contains(&result.interval) {
            continue;
        }
        latest_batch.get_or_insert(created_at);
        if Some(created_at) != latest_batch {
            break;
        }
        let (_, _, campaign_profit_factor) = result.campaign_metrics();
        let record = BacktestStatsRecord {
            interval: normalize_strategy_interval(result.interval),
            return_pct: result.total_return_pct,
            win_rate: result.win_rate,
            profit_factor: campaign_profit_factor,
            total_trades: result.entry_campaign_count(),
            cum_pnl_usd: result.ending_equity - DEFAULT_TESTING_BALANCE,
            campaign_count: result.entry_campaign_count(),
            fill_count: result.exit_fill_count(),
            build_hash: option_env!("GIT_COMMIT_HASH")
                .unwrap_or("unknown")
                .to_string(),
            config_hash: String::new(),
            recorded_at: created_at,
        };
        let replace = best.as_ref().is_none_or(|current| {
            record.return_pct > current.return_pct
                || (record.return_pct == current.return_pct
                    && record.total_trades > current.total_trades)
        });
        if replace {
            best = Some(record);
        }
    }
    best
}

pub fn save_backtest_stats(root: &Path, symbol: &str, res: &BacktestResult) -> Result<()> {
    let slug = symbol_slug(symbol);
    let dir = root.join("strategies").join(&slug);
    std::fs::create_dir_all(&dir)?;
    let cum_pnl_usd = res.trades.iter().map(|t| t.net_pnl).sum::<f64>() + res.funding_pnl;
    let (campaign_count, _, campaign_profit_factor) = res.campaign_metrics();
    let rec = BacktestStatsRecord {
        interval: res.interval,
        return_pct: res.total_return_pct,
        win_rate: res.win_rate,
        profit_factor: campaign_profit_factor,
        total_trades: campaign_count,
        cum_pnl_usd,
        campaign_count: res.entry_campaign_count(),
        fill_count: res.exit_fill_count(),
        build_hash: result_metadata(res).0,
        config_hash: result_metadata(res).1,
        recorded_at: chrono::Utc::now().timestamp(),
    };
    std::fs::write(
        dir.join("backtest_stats.json"),
        serde_json::to_string_pretty(&rec)?,
    )?;
    std::fs::write(
        dir.join("backtest_result_metadata.json"),
        serde_json::json!({
            "symbol": symbol,
            "interval": res.interval,
            "campaign_count": res.entry_campaign_count(),
            "fill_count": res.exit_fill_count(),
            "total_return_pct": res.total_return_pct,
            "win_rate": res.win_rate,
            "profit_factor": res.profit_factor,
            "build_hash": rec.build_hash,
            "config_hash": rec.config_hash,
            "recorded_at": rec.recorded_at,
        })
        .to_string(),
    )?;
    let conn = open_param_db(root)?;
    conn.execute(
        "INSERT INTO best_interval_evidence(symbol,interval,return_pct,win_rate,profit_factor,total_trades,updated_at)
         VALUES (?1,?2,?3,?4,?5,?6,unixepoch())
         ON CONFLICT(symbol) DO UPDATE SET interval=excluded.interval, return_pct=excluded.return_pct,
         win_rate=excluded.win_rate, profit_factor=excluded.profit_factor, total_trades=excluded.total_trades,
         updated_at=excluded.updated_at
         WHERE excluded.return_pct >= best_interval_evidence.return_pct",
        params![
            tr_data::BYBIT_SYMBOL,
            res.interval as i64,
            res.total_return_pct,
            res.win_rate,
            campaign_profit_factor,
            campaign_count as i64
        ],
    )?;
    Ok(())
}

/// Maps the active BTC symbol to its canonical strategy folder slug.
pub fn symbol_slug(symbol: &str) -> String {
    let _ = symbol;
    "US-BTCUSDT".to_string()
}

pub fn load_trading_system(root: &Path) -> Result<TradingSystemConfig> {
    let path = root.join("trading_system.json");
    if path.exists() {
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        let mut config: TradingSystemConfig = serde_json::from_str(&content)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        let original = config.clone();
        config.active_symbol = tr_data::BYBIT_SYMBOL.to_string();
        config.active_symbols = vec![tr_data::BYBIT_SYMBOL.to_string()];
        config.market = "BYBIT_LINEAR".to_string();
        config.minute_intervals = STRATEGY_INTERVALS.to_vec();
        config.mode = "PAPER".to_string();
        config.research_workers = crate::governor::preferred_research_workers();
        // Rewrite stale installs immediately, but do not rewrite this file on
        // every chart frame when it is already canonical.
        if config != original {
            let _ = save_trading_system(root, &config);
        }
        Ok(config)
    } else {
        Ok(TradingSystemConfig::default())
    }
}

fn atomic_write(path: &Path, content: &[u8]) -> Result<()> {
    use std::io::Write;
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("file");
    let tmp_path = path.with_file_name(format!(".{file_name}.tmp.{}", std::process::id()));
    let write_res = (|| -> Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        file.write_all(content)?;
        file.sync_all()?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

pub fn save_trading_system(root: &Path, config: &TradingSystemConfig) -> Result<()> {
    std::fs::create_dir_all(root)?;
    let path = root.join("trading_system.json");
    let content = serde_json::to_string_pretty(config)?;
    if std::fs::read_to_string(&path).ok().as_deref() != Some(content.as_str()) {
        atomic_write(&path, content.as_bytes())?;
    }
    Ok(())
}

pub fn strategy_path(root: &Path, symbol: &str) -> PathBuf {
    let slug = symbol_slug(symbol);
    root.join("strategies").join(slug).join("paper.json")
}

pub fn load_symbol_strategy(root: &Path, symbol: &str) -> Result<SymbolPaperConfig> {
    let path = strategy_path(root, symbol);
    if path.exists() {
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        let mut config: SymbolPaperConfig = serde_json::from_str(&content)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        let original = config.clone();
        config.symbol = tr_data::BYBIT_SYMBOL.to_string();
        config.mode = "PAPER".to_string();
        config.interval = normalize_strategy_interval(config.interval);
        if config.params.direction != crate::model::TradeDirection::Combined {
            config.params.direction = crate::model::TradeDirection::Combined;
        }
        if config
            .alternative_params
            .as_ref()
            .is_some_and(|alt| alt.validate_for_promotion().is_err())
        {
            config.alternative_params = None;
        }
        if config != original {
            let _ = save_symbol_strategy(root, &config);
        }
        Ok(config)
    } else {
        let combined_params = StrategyParams {
            direction: crate::model::TradeDirection::Combined,
            ..StrategyParams::default()
        };
        Ok(SymbolPaperConfig {
            symbol: tr_data::BYBIT_SYMBOL.to_string(),
            interval: tr_data::PRODUCTION_STRATEGY_INTERVAL_MINUTES,
            mode: "PAPER".to_string(),
            params: combined_params,
            alternative_params: None,
            campaign_replay_origin_ts: None,
            campaign_replay_activation_ts: None,
            staged_evidence_hash: None,
            run_id: "DEFAULT".to_string(),
            updated_at: chrono::Utc::now().to_rfc3339(),
        })
    }
}

pub fn save_symbol_strategy(root: &Path, config: &SymbolPaperConfig) -> Result<()> {
    let mut canonical = config.clone();
    anyhow::ensure!(
        canonical.params.direction == crate::model::TradeDirection::Combined,
        "HARD RULE: refusing to save non-combined strategy ({:?})",
        canonical.params.direction
    );
    if let Some(alt) = canonical.alternative_params.as_ref() {
        alt.validate_for_promotion()
            .map_err(|e| anyhow::anyhow!("HARD RULE: invalid alternative_params: {e}"))?;
    }
    canonical.symbol = tr_data::BYBIT_SYMBOL.to_string();
    canonical.mode = "PAPER".to_string();
    canonical.interval = normalize_strategy_interval(canonical.interval);
    let path = strategy_path(root, tr_data::BYBIT_SYMBOL);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let content = serde_json::to_string_pretty(&canonical)?;
    if std::fs::read_to_string(&path).ok().as_deref() != Some(content.as_str()) {
        atomic_write(&path, content.as_bytes())?;
    }
    Ok(())
}
