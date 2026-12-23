# Bybit BTC Strategy Lab — Architecture

## System Overview

```mermaid
flowchart LR
    subgraph BT["Backtester / Strategy Finder (bybit-btc-backtester :8788)"]
        JEPA["JEPA / AI & Strategy Explorer"] -->|"finds winner & best params"| WIN["s.report & learned_strategies.json"]
        MATH["alternative_grid.rs<br/>(Shared Pure Math Library)"]
        JEPA -->|"saves formulas"| MATH
        API["GET /results & GET /signal"] --> WIN
        API --> MATH
    end

    subgraph PT["Paper Trader (bybit-btc-paper-trader :8787)"]
        TICK["paper_bot<br/>(60s tick, no internal backtester)"]
        GUARD{"Open Position?"}
        SIG["Signal Evaluation<br/>(GET /signal or shared math)"]
        EXEC["Paper Order Execution<br/>(state.sqlite3)"]

        TICK -->|"fetch_backtester_winner()"| GUARD
        GUARD -->|"No: update active strategy"| SIG
        GUARD -->|"Yes: keep current strategy"| SIG
        TICK -->|"fetch_backtester_signal()"| API
        SIG -->|"buy / sell"| EXEC
    end

    MATH -.->|"#[path = ...] compiled into both"| PT
```

## Runtime Tick Flow

```mermaid
sequenceDiagram
    participant BT as Backtester / Strategy Finder (:8788)
    participant MATH as alternative_grid.rs (Shared)
    participant PT as Paper Trader (:8787)

    Note over BT,MATH: JEPA/AI explores & saves pure math + best params
    loop Every 60s Tick
        PT->>BT: GET /results
        alt No Open Position
            PT->>PT: Switch to new winning strategy & params
        else Open Position
            PT->>PT: Keep current strategy until flat
        end
        PT->>BT: GET /signal
        alt Backtester Available
            BT->>MATH: Evaluate winning formula on completed 30m bars (Long or Short)
            BT-->>PT: { buy_signal, close_signal, direction, bar_time }
        else Fallback
            PT->>MATH: Evaluate shared formula locally
        end
        PT->>PT: Execute paper buy/sell in state.sqlite3
    end
```
