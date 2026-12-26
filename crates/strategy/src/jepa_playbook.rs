//! Consumer for the JEPA Regime Playbook (`jepa_regime_playbook.json`).
//!
//! Maps the active JEPA market regime label (e.g. `"Trending Up"`, `"Trending Down"`,
//! `"Mean-Reverting"`, `"High-Vol Chop"`) to its recommended action and optional
//! regime-specific parameters.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::model::AlternativeGridParams;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct JepaRegimePlaybook {
    #[serde(default)]
    pub generated_at: Option<String>,
    #[serde(default)]
    pub symbol: Option<String>,
    #[serde(default, alias = "regimes")]
    pub entries: Vec<RegimePlaybookEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RegimePlaybookEntry {
    pub regime: String,
    #[serde(default)]
    pub recommended_action: String,
    #[serde(default)]
    pub avg_duration_bars: f64,
    #[serde(default)]
    pub switch_probability: f64,
    #[serde(default)]
    pub most_likely_next_regime: Option<String>,
    #[serde(default)]
    pub best_params: Option<AlternativeGridParams>,
}

impl RegimePlaybookEntry {
    pub fn is_stand_down(&self) -> bool {
        self.recommended_action
            .trim()
            .eq_ignore_ascii_case("STAND_DOWN")
    }
}

impl JepaRegimePlaybook {
    /// Looks up the playbook entry for `regime_label` using case-insensitive,
    /// separator-normalized matching (e.g. `"Trending Up"` matches `"trending_up"`,
    /// `"Mean-Reverting"` matches `"mean_reverting"`, `"High-Vol Chop"` matches
    /// `"high_vol_chop"`).
    pub fn entry_for_regime<'a>(&'a self, regime_label: &str) -> Option<&'a RegimePlaybookEntry> {
        let target = normalize_regime_label(regime_label);
        if target.is_empty() {
            return None;
        }
        self.entries
            .iter()
            .find(|entry| normalize_regime_label(&entry.regime) == target)
    }

    /// Returns `true` if the playbook explicitly recommends `STAND_DOWN` for `regime_label`.
    pub fn is_stand_down(&self, regime_label: &str) -> bool {
        self.entry_for_regime(regime_label)
            .is_some_and(RegimePlaybookEntry::is_stand_down)
    }
}

/// Loads and parses `jepa_regime_playbook.json` from `path`.
/// Returns `None` if the file does not exist or cannot be parsed.
pub fn load_jepa_regime_playbook(path: &Path) -> Option<JepaRegimePlaybook> {
    let raw = std::fs::read_to_string(path).ok()?;
    serde_json::from_str::<JepaRegimePlaybook>(&raw).ok()
}

fn normalize_regime_label(label: &str) -> String {
    label
        .trim()
        .chars()
        .map(|c| {
            if c == '_' || c == '-' {
                ' '
            } else {
                c.to_ascii_lowercase()
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_for_regime_matches_normalized_labels_and_detects_stand_down() {
        let json = r#"{
            "generated_at": "2026-12-26T13:00:00Z",
            "symbol": "BTCUSDT",
            "entries": [
                {
                    "regime": "trending_up",
                    "recommended_action": "TRADE",
                    "avg_duration_bars": 18.5,
                    "switch_probability": 0.14,
                    "most_likely_next_regime": "Mean-Reverting",
                    "best_params": null
                },
                {
                    "regime": "Trending Down",
                    "recommended_action": "TRADE",
                    "avg_duration_bars": 14.0,
                    "switch_probability": 0.21,
                    "most_likely_next_regime": "High-Vol Chop",
                    "best_params": null
                },
                {
                    "regime": "mean_reverting",
                    "recommended_action": "TRADE",
                    "avg_duration_bars": 22.0,
                    "switch_probability": 0.18,
                    "most_likely_next_regime": "Trending Up",
                    "best_params": null
                },
                {
                    "regime": "high_vol_chop",
                    "recommended_action": "STAND_DOWN",
                    "avg_duration_bars": 9.2,
                    "switch_probability": 0.35,
                    "most_likely_next_regime": "Mean-Reverting",
                    "best_params": null
                }
            ]
        }"#;

        let playbook: JepaRegimePlaybook =
            serde_json::from_str(json).expect("playbook json should deserialize");

        assert!(playbook.entry_for_regime("Trending Up").is_some());
        assert!(playbook.entry_for_regime("trending_up").is_some());
        assert!(playbook.entry_for_regime("Trending Down").is_some());
        assert!(playbook.entry_for_regime("Mean-Reverting").is_some());
        assert!(playbook.entry_for_regime("High-Vol Chop").is_some());
        assert!(playbook.entry_for_regime("Unknown").is_none());

        assert!(!playbook.is_stand_down("Trending Up"));
        assert!(!playbook.is_stand_down("Trending Down"));
        assert!(!playbook.is_stand_down("Mean-Reverting"));
        assert!(playbook.is_stand_down("High-Vol Chop"));
        assert!(playbook.is_stand_down("high_vol_chop"));
    }
}
