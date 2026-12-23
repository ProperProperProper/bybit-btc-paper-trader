//! Explicit boundary for executing generated strategies in paper mode.
//!
//! This is intentionally a constrained candidate DSL, not arbitrary Rust
//! execution. Generated output is data (`StrategyParams` or
//! `AlternativeGridParams`), is validated, and is replayed by the existing
//! causal paper/replay engines. No exchange client, credentials, or live order
//! method is reachable from this module.

use crate::model::{AlternativeGridParams, BacktestResult, PaperOrder};
use serde::{Deserialize, Serialize};
use tr_core::Bar;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionVenue {
    Paper,
    Live,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "candidate")]
pub enum GeneratedPaperCandidate {
    Standard(crate::model::StrategyParams),
    Alternative(AlternativeGridParams),
}

impl GeneratedPaperCandidate {
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Standard(params) => params.validate_for_execution(),
            Self::Alternative(params) => params.validate().map(|_| ()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PaperExecutionResult {
    pub replay: BacktestResult,
    pub orders: Vec<PaperOrder>,
}

/// Safe paper-only execution gateway. It records local paper orders and has no
/// live routing implementation by design.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct PaperExecutionGateway {
    orders: Vec<PaperOrder>,
}

impl PaperExecutionGateway {
    pub fn submit(&mut self, venue: ExecutionVenue, order: PaperOrder) -> Result<(), String> {
        if venue != ExecutionVenue::Paper {
            return Err("live order routing is unavailable in paper execution".into());
        }
        if order.symbol.is_empty()
            || !order.qty.is_finite()
            || order.qty <= 0.0
            || !order.trigger_or_limit_price.is_finite()
            || order.trigger_or_limit_price <= 0.0
            || !order.reduce_only
        {
            return Err("invalid paper order".into());
        }
        self.orders.push(order);
        Ok(())
    }

    pub fn orders(&self) -> &[PaperOrder] {
        &self.orders
    }
}

/// Executes generated candidate data against the same causal model used for
/// research. The result remains paper/replay state until the caller submits
/// local protective orders through [`PaperExecutionGateway`].
// This is the explicit paper-execution boundary: keeping the replay inputs,
// market window, venue, and cost model together makes accidental omission of
// a safety input harder at call sites.
#[allow(clippy::too_many_arguments)]
pub fn execute_generated_paper_candidate(
    candidate: &GeneratedPaperCandidate,
    symbol: &str,
    interval: usize,
    candles: &[Bar],
    capital: f64,
    allocation: f64,
    slippage_bps: f64,
    commission: f64,
) -> Result<PaperExecutionResult, String> {
    candidate.validate()?;
    let _ = (
        symbol,
        interval,
        candles,
        capital,
        allocation,
        slippage_bps,
        commission,
    );
    let _replay: BacktestResult = match candidate {
        GeneratedPaperCandidate::Standard(_) => return Err("backtest removed".to_string()),
        GeneratedPaperCandidate::Alternative(_) => {
            return Err("alternative_grid backtest removed".to_string());
        }
    };
    #[allow(unreachable_code)]
    let replay = _replay;
    if replay.contains_liquidation()
        || !replay.max_drawdown.is_finite()
        || replay.max_drawdown >= 4.99
    {
        return Err("candidate failed paper safety checks".into());
    }
    Ok(PaperExecutionResult {
        replay,
        orders: Vec::new(),
    })
}
