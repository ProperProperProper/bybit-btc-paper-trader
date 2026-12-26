//! TP-scaling helper for staged `AlternativeGridParams` strategies.

use crate::alternative_grid::{AlternativeGridParams, GridExitFamily};
use crate::exits::scale_tp_value;

/// Returns a copy of `params` with explicit Take-Profit / profit-target values
/// scaled to 70% (`TP_EXECUTION_SCALE`) for paper/live execution.
///
/// Non-TP exit strategies (e.g. Bollinger exits, Ratchet, SmartBreakeven,
/// CrossDownFull with `min_profit_pct == 0.0`) and grid construction spacing
/// are left untouched. The original `params` is never mutated.
pub fn scale_alternative_grid_tp(params: &AlternativeGridParams) -> AlternativeGridParams {
    let mut scaled = params.clone();
    scaled.exits = scaled
        .exits
        .into_iter()
        .map(|exit| match exit {
            GridExitFamily::CrossDownFull { min_profit_pct } if min_profit_pct > 0.0 => {
                GridExitFamily::CrossDownFull {
                    min_profit_pct: scale_tp_value(min_profit_pct),
                }
            }
            GridExitFamily::TimedProfit {
                max_hold_bars,
                min_profit_pct,
            } if min_profit_pct > 0.0 => GridExitFamily::TimedProfit {
                max_hold_bars,
                min_profit_pct: scale_tp_value(min_profit_pct),
            },
            other => other,
        })
        .collect();
    scaled
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alternative_grid::GridConstruction;

    #[test]
    fn scale_alternative_grid_tp_scales_all_tp_fields_to_70_percent_without_mutating() {
        let params = AlternativeGridParams {
            construction: GridConstruction::Percentage { spacing_pct: 0.02 },
            exits: vec![
                GridExitFamily::CrossDownFull {
                    min_profit_pct: 0.01,
                },
                GridExitFamily::TimedProfit {
                    max_hold_bars: 10,
                    min_profit_pct: 0.03,
                },
                GridExitFamily::Ratchet {
                    activation_pct: 0.05,
                    step: 0.005,
                    offset: 0.005,
                    atr_period: 14,
                    mode: crate::alternative_grid::RatchetMode::Percentage,
                    cross_down_override: crate::alternative_grid::CrossDownOverride::None,
                },
                GridExitFamily::SmartBreakeven {
                    atr_period: 14,
                    arm_atr_multiple: 2.0,
                    lock_atr_multiple: 0.5,
                },
            ],
            ..Default::default()
        };
        let scaled = scale_alternative_grid_tp(&params);
        match scaled.construction {
            GridConstruction::Percentage { spacing_pct } => {
                // Grid spacing is untouched when not an explicit TP value
                assert!((spacing_pct - 0.02).abs() < 1e-12);
            }
            other => panic!("unexpected construction: {other:?}"),
        }
        match scaled.exits[0] {
            GridExitFamily::CrossDownFull { min_profit_pct } => {
                assert!((min_profit_pct - 0.007).abs() < 1e-12);
            }
            other => panic!("unexpected exit[0]: {other:?}"),
        }
        match scaled.exits[1] {
            GridExitFamily::TimedProfit { min_profit_pct, .. } => {
                assert!((min_profit_pct - 0.021).abs() < 1e-12);
            }
            other => panic!("unexpected exit[1]: {other:?}"),
        }
        match scaled.exits[2] {
            GridExitFamily::Ratchet { activation_pct, .. } => {
                // Non-TP Ratchet exit is untouched
                assert!((activation_pct - 0.05).abs() < 1e-12);
            }
            other => panic!("unexpected exit[2]: {other:?}"),
        }
        match scaled.exits[3] {
            GridExitFamily::SmartBreakeven {
                arm_atr_multiple, ..
            } => {
                // Non-TP SmartBreakeven exit is untouched
                assert!((arm_atr_multiple - 2.0).abs() < 1e-12);
            }
            other => panic!("unexpected exit[3]: {other:?}"),
        }
        // Original params must remain completely untouched
        match params.construction {
            GridConstruction::Percentage { spacing_pct } => {
                assert!((spacing_pct - 0.02).abs() < 1e-12);
            }
            other => panic!("unexpected original construction: {other:?}"),
        }
    }
}
