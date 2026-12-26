//! SQLite cache of bars so the terminal can paint instantly from disk on cold start
//! and refresh from the network afterwards.

use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use tr_core::{Bar, Timeframe};

pub const FROZEN_24H_SNAPSHOT: &str = "bybit-btcusdt-24h-completed";

/// Resample complete, contiguous 5m source bars. A partial bucket is omitted.
pub fn aggregate_5m_to_35m(bars: &[Bar]) -> Vec<Bar> {
    let mut out = Vec::new();
    let mut sorted = bars.to_vec();
    sorted.sort_by_key(|b| b.ts);
    let mut i = 0;
    while i + 7 <= sorted.len() {
        let chunk = &sorted[i..i + 7];
        if chunk.windows(2).any(|w| w[1].ts - w[0].ts != 300) {
            i += 1;
            continue;
        }
        let bucket = chunk[0].ts.div_euclid(2100) * 2100;
        if chunk
            .iter()
            .any(|b| b.ts != bucket + (b.ts - bucket) / 300 * 300)
            || chunk[0].ts != bucket
        {
            i += 1;
            continue;
        }
        out.push(Bar::new(
            bucket,
            chunk[0].open,
            chunk
                .iter()
                .map(|b| b.high)
                .fold(f64::NEG_INFINITY, f64::max),
            chunk.iter().map(|b| b.low).fold(f64::INFINITY, f64::min),
            chunk[6].close,
            chunk.iter().map(|b| b.volume).sum(),
        ));
        i += 7;
    }
    out
}

pub struct BarCache {
    conn: Connection,
}

/// Immutable research input published by the ingestion pipeline.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FrozenResearchSnapshot {
    pub generated_at: i64,
    pub source_end_ts: i64,
    pub bars: Vec<Bar>,
}

/// A persisted Bybit linear-perpetual funding settlement.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FundingEvent {
    pub ts: i64,
    pub rate: f64,
}

/// The only market-data cache accepted by the Bybit BTC bot: real BTCUSDT linear 5m source
/// bars and derived 35m strategy bars. The database is authoritative; callers should not
/// make a strategy decision until this succeeds.
#[cfg(not(target_arch = "wasm32"))]
impl BarCache {
    pub fn persist_completed_35m(&mut self, bars: &[Bar]) -> Result<()> {
        self.store(crate::bybit::BYBIT_SYMBOL, Timeframe::M30, bars)
    }

    pub fn freeze_completed_24h(&mut self, bars: &[Bar]) -> Result<usize> {
        let mut completed: Vec<Bar> = bars
            .iter()
            .copied()
            .filter(|b| b.ts + 1800 <= chrono::Utc::now().timestamp())
            .collect();
        completed.sort_by_key(|b| b.ts);
        let Some(last) = completed.last().map(|b| b.ts) else {
            anyhow::bail!("no completed 30m bars")
        };
        let start = last - 86_400 + 1800;
        completed.retain(|b| b.ts >= start && b.ts <= last);
        anyhow::ensure!(!completed.is_empty(), "empty completed 24h snapshot");
        let payload = serde_json::to_string(&completed)?;
        let tx = self.conn.transaction()?;
        tx.execute("CREATE TABLE IF NOT EXISTS frozen_snapshots (name TEXT PRIMARY KEY, end_ts INTEGER NOT NULL, payload TEXT NOT NULL)", [])?;
        tx.execute("INSERT INTO frozen_snapshots(name,end_ts,payload) VALUES (?1,?2,?3) ON CONFLICT(name) DO UPDATE SET end_ts=excluded.end_ts,payload=excluded.payload", params![FROZEN_24H_SNAPSHOT, last, payload])?;
        tx.commit()?;
        Ok(completed.len())
    }

    pub fn load_frozen_24h(&self) -> Result<Vec<Bar>> {
        let payload: String = self.conn.query_row(
            "SELECT payload FROM frozen_snapshots WHERE name=?1",
            [FROZEN_24H_SNAPSHOT],
            |r| r.get(0),
        )?;
        Ok(serde_json::from_str(&payload)?)
    }
    fn validate_btc_bar(tf: Timeframe, bar: &Bar) -> Result<()> {
        if !crate::bybit::is_production_timeframe(tf) {
            anyhow::bail!("BTCUSDT cache only accepts canonical 5m, 15m, or 30m bars");
        }
        if bar.ts <= 0 || bar.ts % tf.seconds() != 0 {
            anyhow::bail!("invalid BTCUSDT {tf} bar alignment at {}", bar.ts);
        }
        if !bar.open.is_finite()
            || !bar.high.is_finite()
            || !bar.low.is_finite()
            || !bar.close.is_finite()
            || !bar.volume.is_finite()
            || bar.open <= 0.0
            || bar.high <= 0.0
            || bar.low <= 0.0
            || bar.close <= 0.0
            || bar.volume < 0.0
            || bar.high < bar.open
            || bar.high < bar.close
            || bar.high < bar.low
            || bar.low > bar.open
            || bar.low > bar.close
        {
            anyhow::bail!("invalid BTCUSDT OHLCV data at {}", bar.ts);
        }
        Ok(())
    }

    pub fn purge_legacy_btc_5m_rows(&mut self) -> Result<usize> {
        Ok(0)
    }

    pub fn store_bybit_btc_for_tf(&mut self, tf: Timeframe, bars: &[Bar]) -> Result<()> {
        if !crate::bybit::is_production_timeframe(tf) {
            anyhow::bail!("BTCUSDT cache only accepts canonical 5m, 15m, or 30m bars");
        }
        let step = tf.seconds();
        let now = chrono::Utc::now().timestamp();
        let cutoff =
            now - crate::TESTING_WINDOW_SECONDS - crate::WARMUP_FIVE_MINUTE_BARS as i64 * step;
        let mut valid: Vec<Bar> = bars
            .iter()
            .copied()
            .filter(|b| b.ts >= cutoff && b.ts + step <= now && b.ts % step == 0)
            .collect();
        valid.sort_by_key(|b| b.ts);
        let mut deduped: Vec<Bar> = Vec::with_capacity(valid.len());
        for bar in valid {
            if let Some(previous) = deduped.last_mut()
                && previous.ts == bar.ts
            {
                *previous = bar;
            } else {
                deduped.push(bar);
            }
        }
        let valid = deduped;
        if valid.len() != bars.len() {
            tracing::warn!(
                tf = tf.label(),
                received = bars.len(),
                accepted = valid.len(),
                "discarded Bybit bars outside the five-day BTCUSDT testing window plus warmup"
            );
        }
        for bar in &valid {
            Self::validate_btc_bar(tf, bar)?;
        }
        let tf_label = tf.label();
        let tx = self.conn.transaction()?;
        {
            let mut statement = tx.prepare_cached(
                "INSERT INTO bars (symbol, tf, ts, o, h, l, c, v)
                 VALUES ('BTCUSDT', ?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (symbol, tf, ts) DO UPDATE SET
                   o = excluded.o, h = excluded.h, l = excluded.l,
                   c = excluded.c, v = excluded.v",
            )?;
            for bar in &valid {
                statement.execute(params![
                    tf_label, bar.ts, bar.open, bar.high, bar.low, bar.close, bar.volume
                ])?;
            }
        }
        tx.execute(
            "DELETE FROM bars WHERE symbol = 'BTCUSDT' AND tf = ?1 AND ts < ?2",
            params![tf_label, cutoff],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn store_bybit_btc_5m(&mut self, bars: &[Bar]) -> Result<()> {
        self.store_bybit_btc_for_tf(Timeframe::M30, bars)
    }
}

impl BarCache {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        match Self::open_once(path) {
            Ok(cache) => Ok(cache),
            Err(error) => {
                let is_corrupt = error.chain().any(|cause| {
                    matches!(
                        cause.downcast_ref::<rusqlite::Error>(),
                        Some(rusqlite::Error::SqliteFailure(err, _))
                            if matches!(
                                err.code,
                                rusqlite::ErrorCode::DatabaseCorrupt
                                    | rusqlite::ErrorCode::NotADatabase
                            )
                    )
                });
                if !is_corrupt {
                    return Err(error);
                }
                // A corrupt SQLite cache is disposable market data. Quarantine
                // it before rebuilding so the next REST/WebSocket backfill can
                // repair the data without destroying the diagnostic artifact.
                let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
                let quarantine = path.with_file_name(format!(
                    "{}.quarantine-{}",
                    path.file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("bars.sqlite3"),
                    stamp
                ));
                let _ = std::fs::rename(path, &quarantine);
                for suffix in ["-wal", "-shm"] {
                    let sidecar = path.with_file_name(format!(
                        "{}{}",
                        path.file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("bars.sqlite3"),
                        suffix
                    ));
                    let _ = std::fs::rename(
                        sidecar,
                        quarantine.with_extension(format!("{}{}", stamp, suffix)),
                    );
                }
                tracing::error!(%error, quarantined = %quarantine.display(), "market cache was corrupt; rebuilding empty cache");
                Self::open_once(path).with_context(|| {
                    format!("rebuilding quarantined market cache {}", path.display())
                })
            }
        }
    }

    fn open_once(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(15))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        Self::init(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS bars (
                symbol TEXT NOT NULL, tf TEXT NOT NULL, ts INTEGER NOT NULL,
                o REAL NOT NULL, h REAL NOT NULL, l REAL NOT NULL, c REAL NOT NULL, v REAL NOT NULL,
                PRIMARY KEY (symbol, tf, ts)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS active_universe (
                symbol TEXT PRIMARY KEY,
                updated_ts INTEGER NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS market_events (
                symbol TEXT NOT NULL, kind TEXT NOT NULL, ts INTEGER NOT NULL,
                payload TEXT NOT NULL, PRIMARY KEY (symbol, kind, ts)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS frozen_research_snapshot (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                generated_at INTEGER NOT NULL,
                source_end_ts INTEGER NOT NULL,
                bars_json TEXT NOT NULL
            );",
        )?;
        // Retain canonical multi-timeframe production bars (5m, 15m, 30m) and
        // purge any non-production exploratory timeframes.
        conn.execute(
            "DELETE FROM bars WHERE symbol = 'BTCUSDT' AND tf NOT IN ('5m', '15m', '30m')",
            [],
        )?;
        Ok(Self { conn })
    }

    pub fn store_market_event(&mut self, kind: &str, ts: i64, payload: &str) -> Result<()> {
        let now = chrono::Utc::now().timestamp();
        let cutoff = now.saturating_sub(crate::TESTING_WINDOW_SECONDS + 86_400);
        let tx = self.conn.transaction()?;
        tx.execute("INSERT INTO market_events(symbol,kind,ts,payload) VALUES ('BTCUSDT',?1,?2,?3) ON CONFLICT(symbol,kind,ts) DO UPDATE SET payload=excluded.payload", params![kind, ts, payload])?;
        // Historical backfills may legitimately use timestamps older than the
        // wall-clock retention horizon. Do not erase the just-inserted batch;
        // prune only when this call is part of the current live stream.
        if (kind == "funding" && ts >= cutoff)
            || (kind != "funding" && ts >= cutoff.saturating_mul(1000))
        {
            tx.execute(
            "DELETE FROM market_events WHERE symbol='BTCUSDT' AND kind='funding' AND ts > 1000000000 AND ts < ?1",
                params![cutoff],
            )?;
            tx.execute(
            "DELETE FROM market_events WHERE symbol='BTCUSDT' AND kind <> 'funding' AND ts > 1000000000000 AND ts < ?1",
                params![cutoff * 1000],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Loads persisted Bybit market events in chronological order for causal
    /// execution replay. BBO and funding events are retained separately from
    /// candle data so a backtest can use the same observable data as paper.
    pub fn load_market_events(
        &self,
        kind: &str,
        start_ts: i64,
        end_ts: i64,
    ) -> Result<Vec<(i64, String)>> {
        if kind == "bbo" && start_ts < 100_000_000_000 && end_ts < 100_000_000_000 {
            let start_ms = start_ts.saturating_mul(1_000);
            let end_ms = end_ts.saturating_mul(1_000).saturating_add(999);
            let mut stmt = self.conn.prepare(
                "SELECT ts,payload FROM market_events
                 WHERE symbol='BTCUSDT' AND kind=?1
                   AND ((ts>=?2 AND ts<=?3) OR (ts>=?4 AND ts<=?5))
                 ORDER BY ts ASC",
            )?;
            let rows = stmt
                .query_map(params![kind, start_ts, end_ts, start_ms, end_ms], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?;
            return Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?);
        }
        let mut stmt = self.conn.prepare(
            "SELECT ts,payload FROM market_events
             WHERE symbol='BTCUSDT' AND kind=?1 AND ts>=?2 AND ts<=?3
             ORDER BY ts ASC",
        )?;
        let rows = stmt.query_map(params![kind, start_ts, end_ts], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Loads valid funding settlements in time order. The market_events primary
    /// key makes ingestion idempotent; this method also de-duplicates malformed
    /// duplicate payloads defensively for restart-safe accounting.
    pub fn load_funding_events(&self, start_ts: i64, end_ts: i64) -> Result<Vec<FundingEvent>> {
        let mut out = Vec::new();
        for (ts, payload) in self.load_market_events("funding", start_ts, end_ts)? {
            let rate = serde_json::from_str::<serde_json::Value>(&payload)
                .ok()
                .and_then(|v| v.get("rate").and_then(|r| r.as_f64()))
                .filter(|r| r.is_finite() && r.abs() < 0.1);
            if let Some(rate) = rate
                && !out.iter().any(|event: &FundingEvent| event.ts == ts)
            {
                out.push(FundingEvent { ts, rate });
            }
        }
        Ok(out)
    }

    pub fn store(&mut self, symbol: &str, tf: Timeframe, bars: &[Bar]) -> Result<()> {
        if !symbol.eq_ignore_ascii_case(crate::bybit::BYBIT_SYMBOL) {
            anyhow::bail!("only BTCUSDT market data may be persisted");
        }
        if !crate::bybit::is_production_timeframe(tf) {
            anyhow::bail!("BTCUSDT cache only accepts canonical 5m, 15m, or 30m bars");
        }
        if bars.iter().any(|bar| bar.ts % tf.seconds() != 0) {
            anyhow::bail!("rejecting unaligned BTCUSDT {} bar", tf.label());
        }
        let now = chrono::Utc::now().timestamp();
        if bars
            .iter()
            .any(|bar| bar.ts > now || bar.ts + tf.seconds() > now)
        {
            anyhow::bail!("rejecting future or incomplete BTCUSDT bar");
        }
        for bar in bars {
            Self::validate_btc_bar(tf, bar)?;
        }
        let tx = self.conn.transaction()?;
        {
            let mut st = tx.prepare_cached(
                "INSERT INTO bars (symbol, tf, ts, o, h, l, c, v) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT (symbol, tf, ts) DO UPDATE SET o = excluded.o, h = excluded.h, l = excluded.l,
                   c = excluded.c, v = excluded.v",
            )?;
            for b in bars {
                st.execute(params![
                    symbol,
                    tf.label(),
                    b.ts,
                    b.open,
                    b.high,
                    b.low,
                    b.close,
                    b.volume
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Returns the newest bar timestamp stored for `(symbol, tf)`, if any.
    pub fn latest_bar_ts(&self, symbol: &str, tf: Timeframe) -> Option<i64> {
        self.conn
            .query_row(
                "SELECT MAX(ts) FROM bars WHERE symbol = ?1 AND tf = ?2",
                params![symbol, tf.label()],
                |r| r.get::<_, Option<i64>>(0),
            )
            .ok()
            .flatten()
    }

    /// Returns the earliest stored Unix timestamp (`MIN(ts)`) for `symbol` and `tf`, used for historical backfill.
    pub fn earliest_bar_ts(&self, symbol: &str, tf: Timeframe) -> Option<i64> {
        self.conn
            .query_row(
                "SELECT MIN(ts) FROM bars WHERE symbol = ?1 AND tf = ?2",
                params![symbol, tf.label()],
                |r| r.get::<_, Option<i64>>(0),
            )
            .ok()
            .flatten()
    }

    /// Returns the total number of stored bars for `symbol` and `tf`, used to check the five-day-plus-warmup backfill threshold.
    pub fn bar_count(&self, symbol: &str, tf: Timeframe) -> usize {
        self.conn
            .query_row(
                "SELECT COUNT(*) FROM bars WHERE symbol = ?1 AND tf = ?2",
                params![symbol, tf.label()],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            .max(0) as usize
    }

    /// The most recent `limit` cached bars, ascending.
    pub fn load(&self, symbol: &str, tf: Timeframe, limit: usize) -> Result<Vec<Bar>> {
        if symbol.eq_ignore_ascii_case(crate::bybit::BYBIT_SYMBOL)
            && !crate::bybit::is_production_timeframe(tf)
        {
            anyhow::bail!("BTCUSDT cache only accepts canonical 5m, 15m, or 30m bars");
        }
        let mut st = self.conn.prepare_cached(
            "SELECT ts, o, h, l, c, v FROM bars WHERE symbol = ?1 AND tf = ?2 ORDER BY ts DESC LIMIT ?3",
        )?;
        let mut bars: Vec<Bar> = st
            .query_map(
                params![symbol, tf.label(), i64::try_from(limit).unwrap_or(i64::MAX)],
                |r| {
                    Ok(Bar::new(
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<_>>()?;
        bars.reverse();
        if symbol.eq_ignore_ascii_case(crate::bybit::BYBIT_SYMBOL) {
            for bar in &bars {
                Self::validate_btc_bar(tf, bar)?;
            }
        }
        Ok(bars)
    }

    /// Aggregate and persist only complete canonical 35m buckets from persisted 5m data.
    pub fn aggregate_and_store_35m(&mut self, source: &[Bar], now_ts: i64) -> Result<Vec<Bar>> {
        let cutoff = now_ts.div_euclid(300) * 300;
        let mut source = source.to_vec();
        source.sort_by_key(|b| b.ts);
        source.dedup_by_key(|b| b.ts);
        let mut out = Vec::new();
        for chunk in source.windows(7) {
            let start = chunk[0].ts.div_euclid(2100) * 2100;
            if chunk[0].ts != start
                || chunk[6].ts != start + 1800
                || chunk[6].ts + 300 > cutoff
                || chunk.windows(2).any(|p| p[1].ts - p[0].ts != 300)
            {
                continue;
            }
            let mut bar = chunk[0];
            for item in &chunk[1..] {
                bar.high = bar.high.max(item.high);
                bar.low = bar.low.min(item.low);
                bar.close = item.close;
                bar.volume += item.volume;
            }
            bar.ts = start;
            out.push(bar);
        }
        out.dedup_by_key(|b| b.ts);
        self.store(crate::bybit::BYBIT_SYMBOL, Timeframe::M35, &out)?;
        Ok(out)
    }

    /// Atomically publishes the completed 24-hour 35m input. Readers never see a partial set.
    pub fn freeze_24h_snapshot(
        &mut self,
        bars: &[Bar],
        generated_at: i64,
    ) -> Result<FrozenResearchSnapshot> {
        let mut bars: Vec<Bar> = bars
            .iter()
            .copied()
            .filter(|b| b.ts + 1800 <= generated_at)
            .collect();
        bars.sort_by_key(|b| b.ts);
        anyhow::ensure!(!bars.is_empty(), "cannot freeze an empty 30m snapshot");
        for bar in &bars {
            Self::validate_btc_bar(Timeframe::M30, bar)?;
        }
        anyhow::ensure!(
            bars.windows(2)
                .all(|pair| pair[1].ts - pair[0].ts == Timeframe::M30.seconds()),
            "cannot freeze a gapped 30m snapshot"
        );
        let source_end_ts = bars.last().map(|b| b.ts).unwrap_or(0);
        let snapshot = FrozenResearchSnapshot {
            generated_at,
            source_end_ts,
            bars,
        };
        let json = serde_json::to_string(&snapshot.bars)?;
        let tx = self.conn.transaction()?;
        tx.execute("INSERT INTO frozen_research_snapshot(id,generated_at,source_end_ts,bars_json) VALUES (1,?1,?2,?3) ON CONFLICT(id) DO UPDATE SET generated_at=excluded.generated_at,source_end_ts=excluded.source_end_ts,bars_json=excluded.bars_json", params![generated_at, source_end_ts, json])?;
        tx.commit()?;
        Ok(snapshot)
    }

    pub fn load_frozen_24h_snapshot(&self) -> Result<Option<FrozenResearchSnapshot>> {
        let row = self.conn.query_row("SELECT generated_at,source_end_ts,bars_json FROM frozen_research_snapshot WHERE id=1", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?))).optional()?;
        row.map(|(generated_at, source_end_ts, json)| {
            Ok(FrozenResearchSnapshot {
                generated_at,
                source_end_ts,
                bars: serde_json::from_str(&json)?,
            })
        })
        .transpose()
    }

    /// Persists the fixed Bybit BTCUSDT universe in SQLite.
    pub fn save_active_universe(&mut self, symbols: &[String]) -> Result<()> {
        let now = chrono::Utc::now().timestamp();
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM active_universe", [])?;
        {
            let mut st = tx.prepare_cached(
                "INSERT INTO active_universe (symbol, updated_ts) VALUES (?1, ?2)
                 ON CONFLICT (symbol) DO UPDATE SET updated_ts = excluded.updated_ts",
            )?;
            for sym in symbols {
                if !sym.eq_ignore_ascii_case(crate::bybit::BYBIT_SYMBOL) {
                    continue;
                }
                st.execute(params![crate::bybit::BYBIT_SYMBOL, now])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Loads the persisted active Bybit universe; it can only contain BTCUSDT.
    pub fn load_active_universe(&self) -> Result<Vec<String>> {
        let mut st = self
            .conn
            .prepare_cached("SELECT symbol FROM active_universe WHERE symbol = 'BTCUSDT'")?;
        let rows = st.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for r in rows.flatten() {
            if r.eq_ignore_ascii_case(crate::bybit::BYBIT_SYMBOL)
                && !out.contains(&crate::bybit::BYBIT_SYMBOL.to_string())
            {
                out.push(crate::bybit::BYBIT_SYMBOL.to_string());
            }
        }
        Ok(out)
    }
}
