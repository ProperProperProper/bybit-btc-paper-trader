# Bybit BTC Strategy Lab — Architecture

## System Overview

```mermaid
flowchart LR
    subgraph BT["Backtester / Strategy Finder (bybit-btc-backtester :8788)"]
        JEPA["DeepTemporalTransformerJEPA v2<br/>& Multi-Timeframe Explorer (5m/15m/30m)"] -->|"Log-Calmar × Wilson LB WR ×<br/>Bayesian Shrinkage (n/(n+10))"| WIN["s.report (BACKTESTER_COMBINED_LS)"]
        PLAYBOOK["jepa_playbook.rs<br/>4×4 Markov Matrix + Switch Hazard<br/>(jepa_regime_playbook.json)"]
        JEPA --> PLAYBOOK
        MATH["alternative_grid.rs<br/>(Shared Math + Weak-Candle &<br/>Climax/Exhaustion Gates)"]
        JEPA -->|"optimizes params"| MATH
        API["GET /results, /signal & /playbook"] --> WIN
        API --> PLAYBOOK
        API --> MATH
    end

    subgraph PT["Paper & Live Trader (bybit-btc-paper-trader :8787 / :8789)"]
        TICK["paper_bot (:8787) / live_bot (:8789)<br/>(60s tick, no internal backtester)"]
        GUARD{"Open Position?"}
        SIG["Signal & Playbook Gate<br/>(GET /signal, /playbook / JEPA_PLAYBOOK_GATE)"]
        EXEC["Paper (state.sqlite3) / Live Execution<br/>(95% alloc, 20% daily CB, boundary gates)"]

        TICK -->|"fetch_backtester_winner()"| GUARD
        GUARD -->|"No: update active strategy"| SIG
        GUARD -->|"Yes: keep current strategy"| SIG
        TICK -->|"fetch_backtester_signal() & /playbook"| API
        SIG -->|"buy / sell (unless STAND_DOWN)"| EXEC
    end

    MATH -.->|"#[path = ...] compiled into both"| PT
```

## Runtime Tick Flow

```mermaid
sequenceDiagram
    participant BT as Backtester / Strategy Finder (:8788)
    participant MATH as alternative_grid.rs (Shared)
    participant PT as Paper / Live Trader (:8787 / :8789)

    Note over BT,MATH: Multi-timeframe (5m/15m/30m) winner via Log-Calmar × Wilson LB WR × n/(n+10) (Combined Long+Short only, no BBO)
    loop Every 60s Tick
        PT->>BT: GET /results & GET /playbook
        alt No Open Position
            PT->>PT: Switch to new winning combined strategy & params
        else Open Position
            PT->>PT: Keep current strategy until flat
        end
        PT->>BT: GET /signal
        alt Backtester Available
            BT->>MATH: Evaluate winning combined formula + weak-candle & climax/exhaustion (>= 1.8x ATR) gates
            BT-->>PT: { buy_signal, long_signal, short_signal, close_signal, combined_active, bar_time }
        else Fallback
            PT->>MATH: Evaluate shared formula locally
        end
        PT->>PT: Apply JEPA_PLAYBOOK_GATE (STAND_DOWN) & live boundary gates (weak_candle + climax_exhaustion + trend)
        PT->>PT: Execute paper (state.sqlite3) or live (95% alloc, 20% daily loss CB) at current_price (no BBO)
    end
```
