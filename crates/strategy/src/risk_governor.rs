//! Independent execution safety and uncertainty sizing policy.
//!
//! This module is deliberately independent of candidate ranking.  Weak
//! candidates remain visible to research; the governor only controls whether
//! an order may be sent and how much risk it may consume.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GovernorInput {
    pub uncertainty: f64,
    pub spread_bps: f64,
    pub mark_divergence_bps: f64,
    pub data_delay_secs: i64,
    pub missing_candles: usize,
    pub stale_secs: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GovernorDecision {
    pub allowed: bool,
    pub sizing_multiplier: f64,
    pub reason: String,
}

/// Independent order guard.  Uncertainty reduces size continuously; only
/// market-integrity failures abstain.  This does not reject weak research.
pub fn authorize_entry(input: GovernorInput) -> GovernorDecision {
    if !input.uncertainty.is_finite()
        || !input.spread_bps.is_finite()
        || !input.mark_divergence_bps.is_finite()
        || input.stale_secs < 0
        || input.data_delay_secs < 0
        || input.missing_candles > 0
        || input.stale_secs > 180
        || input.data_delay_secs > 30
        || input.spread_bps > 50.0
        || input.mark_divergence_bps > 75.0
    {
        return GovernorDecision {
            allowed: false,
            sizing_multiplier: 0.0,
            reason: "market-integrity safety governor abstained".into(),
        };
    }
    let uncertainty = input.uncertainty.clamp(0.0, 1.0);
    let multiplier = (1.0 - 0.75 * uncertainty)
        * (1.0 - (input.spread_bps / 50.0).clamp(0.0, 1.0) * 0.35)
        * (1.0 - (input.mark_divergence_bps / 75.0).clamp(0.0, 1.0) * 0.35);
    GovernorDecision {
        allowed: multiplier >= 0.10,
        sizing_multiplier: multiplier.clamp(0.0, 1.0),
        reason: if multiplier < 0.10 {
            "uncertainty/cost governor abstained".into()
        } else {
            "authorized with uncertainty-adjusted size".into()
        },
    }
}
