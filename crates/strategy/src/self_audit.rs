//! Runtime self-audit for the paper/research control loop.
//!
//! This is deliberately independent of candidate generation.  It detects
//! faults that can leave the system looking healthy while no trustworthy
//! research is being produced, and returns the existing remediation action
//! rather than changing trading evidence.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemediationAction {
    QuarantineAndRebuildData,
    RebuildJepaFromCompletedCandles,
    QuarantineAndRegenerateCandidate,
    RetainTelemetryAndMutateCandidate,
    MarkUnsafeAndRegenerateCandidate,
}

pub const CURRENT_RESEARCH_GENERATOR_VERSION: &str = "staged-jepa-v2";
pub const MAX_RESEARCH_SILENCE_SECS: i64 = 2 * 60 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditFault {
    UncleanData,
    JepaFault,
    StaleCode,
    ResearchNoOp,
    ResearchFailure,
}

impl AuditFault {
    pub const fn remediation(self) -> RemediationAction {
        match self {
            Self::UncleanData => RemediationAction::QuarantineAndRebuildData,
            Self::JepaFault => RemediationAction::RebuildJepaFromCompletedCandles,
            Self::StaleCode => RemediationAction::QuarantineAndRegenerateCandidate,
            Self::ResearchNoOp => RemediationAction::RetainTelemetryAndMutateCandidate,
            Self::ResearchFailure => RemediationAction::MarkUnsafeAndRegenerateCandidate,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SelfAuditInput<'a> {
    pub now_ts: i64,
    pub last_attempted_ts: i64,
    pub last_completed_ts: i64,
    pub worker_inflight: bool,
    pub status: &'a str,
    pub generator_version: Option<&'a str>,
    pub jepa_samples: u64,
    pub jepa_mean_error: f64,
    pub jepa_regime_bias: f64,
    pub candle_count: usize,
    pub valid_candle_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditFinding {
    pub fault: AuditFault,
    pub detail: String,
}

pub fn audit(input: SelfAuditInput<'_>) -> Vec<AuditFinding> {
    let mut findings = Vec::new();
    if input.valid_candle_count != input.candle_count {
        let detail = if input.valid_candle_count > input.candle_count {
            format!(
                "valid candle count ({}) exceeds total candle count ({})",
                input.valid_candle_count, input.candle_count
            )
        } else {
            format!(
                "{} of {} candles failed runtime OHLC validation",
                input.candle_count.saturating_sub(input.valid_candle_count),
                input.candle_count
            )
        };
        findings.push(finding(AuditFault::UncleanData, detail));
    }
    if !input.jepa_mean_error.is_finite() || !input.jepa_regime_bias.is_finite() {
        findings.push(finding(
            AuditFault::JepaFault,
            "JEPA telemetry is non-finite",
        ));
    }
    if input
        .generator_version
        .is_some_and(|v| v != CURRENT_RESEARCH_GENERATOR_VERSION)
    {
        findings.push(finding(
            AuditFault::StaleCode,
            "persisted research generator version is stale",
        ));
    }
    let status = input.status.to_ascii_lowercase();
    if status.contains("failed") || status.contains("error") || status.contains("panic") {
        findings.push(finding(
            AuditFault::ResearchFailure,
            "research worker reports failure",
        ));
    }
    if !input.worker_inflight
        && input.last_attempted_ts > 0
        && input.now_ts.saturating_sub(input.last_attempted_ts) > MAX_RESEARCH_SILENCE_SECS
        && input.last_completed_ts < input.last_attempted_ts
    {
        findings.push(finding(
            AuditFault::ResearchNoOp,
            "research attempt is stale and produced no completion",
        ));
    }
    findings
}

fn finding(fault: AuditFault, detail: impl Into<String>) -> AuditFinding {
    AuditFinding {
        fault,
        detail: detail.into(),
    }
}
