# bybit-btc-paper-trader

Live bidirectional (**Long + Short**) multi-timeframe (`5m`, `15m`, `30m`) BTCUSDT execution engine featuring `paper_bot` (`http://127.0.0.1:8787`) and `live_bot` (`http://127.0.0.1:8789`).

Part of the [Bybit BTC Strategy Lab](https://github.com/ProperProperProper/bybit-btc-strategy-lab) ecosystem ([Public Site](https://properproperproper.github.io/bybit-btc-strategy-lab/) · [Thesis PDF](https://properproperproper.github.io/bybit-btc-strategy-lab/thesis_paper.pdf)) alongside sibling repository [`ProperProperProper/bybit-btc-backtester`](https://github.com/ProperProperProper/bybit-btc-backtester).

## Key Features
- **Combined Long + Short Execution Only (`BACKTESTER_COMBINED_LS`)**: Hot-loads and executes combined **LONG + SHORT** (`BACKTESTER_COMBINED_LS`) strategies promoted by `bybit-btc-backtester` across its active timeframe (`5m`, `15m`, or `30m`, selected via per-interval staged research and the institutional cross-interval winner formula `Log-Calmar × Wilson Lower-Bound WR × Bayesian Shrinkage (n / (n + 10))`) with standard non-VIP Bybit fees (`0.055%` taker / `0.02%` maker), adaptive weak-candle conviction filtering, JEPA climax/exhaustion gating, isolated-margin liquidation guards, and funding accounting. Both LONG and SHORT sides are always active.
- **JEPA Climax / Exhaustion & Playbook Gates**:
  - **JEPA Climax / Exhaustion Gate**: Blocks vertical top-10% `>= 1.8× ATR` exhaustion spikes in `Mean-Reverting`, `High-Vol Chop`, and anomaly regimes alongside the adaptive weak-candle conviction gate.
  - **JEPA Regime Playbook (`JEPA_PLAYBOOK_GATE`)**: Consumes `GET /playbook` (`jepa_regime_playbook.json` — 4×4 empirical Markov transition matrix, episode duration & switch-hazard analysis, and per-regime specialist strategies from `jepa_playbook.rs`) to enforce `STAND_DOWN` protection in both `paper_bot` and `live_bot`.
- **No BBO Pricing**: Paper execution strictly uses `current_price` (with configured slippage where applicable) — BBO (Best Bid/Offer) is never required, fetched, or used for entries, exits, or risk checks.
- **Hot-Loading & Signal Evaluation**: Polls `BACKTESTER_URL` (default: `http://127.0.0.1:8788/results`) and hot-loads a new combined strategy **every 10 candle opens after the signal check only when strictly improved** (and applies active parameter switches when flat). Evaluates `/signal` (`bar_time`, `direction`, `buy_signal`, `long_signal`, `short_signal`, `close_signal`, `combined_active`) with shared `alternative_grid.rs` math locally as fallback.
- **Real-Time Intracandle Stop Monitor**: Subscribes to Bybit's public `tickers.BTCUSDT` WebSocket stream to trigger immediate stop/liquidation protection between 60s polls without order-book/BBO fetches.
- **JEPA (`DeepTemporalTransformerJEPA` v2) Regime & Anomaly Badges**: Displays live JEPA regime classification and latent prediction error alerts in the dashboard header (non-blocking for execution).
- **Paper Trader Dashboard (`paper_bot`, `:8787`)**: Interactive zoomable candlestick + EMA + Bollinger (20,2) + Supertrend (10,3) chart with a lockstep RSI (14) / MFI (14) oscillator panel, BUY/SELL markers, realized PnL, open position details, live win-rate & drift alerts, and cross-links to Backtester / Strategy Finder (`:8788`) and Live Trader (`:8789`).
- **Live Trader (`live_bot`, `:8789`)**: Bridges the strategy runner to Bybit v5 Mainnet with strict safety controls:
  - **Disarmed Dry-Run by Default**: Requires explicit `--arm-live` to place real Bybit Mainnet orders.
  - **Capital Allocation & Dynamic Circuit Breaker**: Supports `95%` uncapped equity allocation and a dynamic `20%` daily realized loss circuit breaker (with optional `--max-notional-usd` and `--max-daily-loss-usd` CLI overrides).
  - **Defense-in-Depth Order-Boundary Gates**: Enforces `weak_candle`, `climax_exhaustion`, trend, and `JEPA_PLAYBOOK_GATE` (`STAND_DOWN`) checks directly at the live order boundary before submitting any Mainnet order.
  - **One-Way Mode & Read-Only Leverage**: Enforces Bybit BTCUSDT one-way position mode (`positionIdx == 0`) and reads account leverage in read-only mode from Bybit without modifying account leverage settings.
  - **Emergency Flatten (`POST /api/flatten`)**: Immediately disarms `live_bot`, stops the runner, and closes any open live BTCUSDT position with `reduceOnly: true` when started with `--arm-live` (performs a dry-run check otherwise).
  - **Live Equity Curve & Audit Log**: Tracks a 2-minute live equity curve in the `:8789` dashboard and appends structured `STARTUP`, `TICK`, `ORDER`, 2-minute `EQUITY`, `CONTROL`, and `CIRCUIT_BREAKER` audit events to `live_audit.jsonl` inside `--config-root`.

## Build & Run

> **Prerequisite:** `bybit-btc-backtester` must be cloned as a sibling directory (`../bybit-btc-backtester`).

### `paper_bot` (`:8787`)

```bash
# Cleanly stop any existing instance, rebuild release, and start
./scripts/run_paper_bot_latest.sh

# Or build/run directly
cargo build --release --bin paper_bot
cargo run --release --bin paper_bot -- \
  --config-root ./config \
  --tick-secs 60 \
  --port 8787
```

Flags for `paper_bot`:
- `--config-root PATH` — Runtime/state directory
- `--tick-secs N` — Tick interval in seconds (default: `60`)
- `--port PORT` — Local web GUI port (default: `8787`)
- `--once` — Run one forced tick, print snapshot, and exit

### `live_bot` (`:8789`)

```bash
# Dry-run mode (disarmed by default)
cargo run --release --bin live_bot -- \
  --config-root ./config \
  --tick-secs 60 \
  --port 8789

# Armed live Mainnet execution with explicit caps
cargo run --release --bin live_bot -- \
  --config-root ./config \
  --tick-secs 60 \
  --port 8789 \
  --arm-live \
  --max-notional-usd 250 \
  --max-daily-loss-usd 25
```

Flags for `live_bot`:
- `--config-root PATH` — Runtime/state directory (stores `live_audit.jsonl`)
- `--tick-secs N` — Tick interval in seconds (default: `60`)
- `--port PORT` — Local web GUI port (default: `8789`)
- `--arm-live` — Arm real Bybit Mainnet order placement (default: disarmed dry-run)
- `--max-notional-usd USD` — Hard cap per order notional in USD (default: `250.0`)
- `--max-daily-loss-usd USD` — Hard daily realized loss circuit breaker in USD (default: `25.0`)
- `--once` — Run one forced tick, sync Bybit account, and exit

Optional environment variable:
```bash
BACKTESTER_URL=http://127.0.0.1:8788/results cargo run --release --bin paper_bot
```

Open `http://127.0.0.1:8787` for `paper_bot` or `http://127.0.0.1:8789` for `live_bot`.

## Related Links
- **Hub**: [ProperProperProper/bybit-btc-strategy-lab](https://github.com/ProperProperProper/bybit-btc-strategy-lab)
- **Public Site**: [bybit-btc-strategy-lab](https://properproperproper.github.io/bybit-btc-strategy-lab/)
- **Thesis PDF**: [thesis_paper.pdf](https://properproperproper.github.io/bybit-btc-strategy-lab/thesis_paper.pdf)
- **Backtester**: [ProperProperProper/bybit-btc-backtester](https://github.com/ProperProperProper/bybit-btc-backtester)

*Disclaimer: This software is for educational and research purposes only and does not constitute financial advice.*
