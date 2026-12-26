//! Lightweight JEPA-style latent-embedding market regime & anomaly detector.
//!
//! Strictly informational: surfaces `regime`, `anomaly_alert`, and
//! `prediction_error` for the dashboard without gating or sizing any trades.

use serde::{Deserialize, Serialize};
use tr_core::bar::Bar;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JepaRegimeSnapshot {
    pub regime: String,
    pub anomaly_alert: bool,
    pub prediction_error: f64,
    #[serde(default)]
    pub weak_candle: bool,
    #[serde(default)]
    pub climax_exhaustion: bool,
    #[serde(default)]
    pub candle_conviction_score: f64,
    #[serde(default)]
    pub adaptive_conviction_floor: f64,
    #[serde(default)]
    pub candle_body_ratio: f64,
    #[serde(default)]
    pub candle_range_atr: f64,
    #[serde(default)]
    pub candle_rel_volume: f64,
}

impl Default for JepaRegimeSnapshot {
    fn default() -> Self {
        Self {
            regime: "Unknown".to_string(),
            anomaly_alert: false,
            prediction_error: 0.0,
            weak_candle: false,
            climax_exhaustion: false,
            candle_conviction_score: 0.0,
            adaptive_conviction_floor: 0.0,
            candle_body_ratio: 0.0,
            candle_range_atr: 0.0,
            candle_rel_volume: 0.0,
        }
    }
}

/// Evaluates market regime and latent prediction-error anomaly from closed bars.
/// Returns `None` if fewer than 16 bars are available.
pub fn evaluate_jepa_regime(bars: &[Bar]) -> Option<JepaRegimeSnapshot> {
    const MIN_BARS: usize = 16;
    const WINDOW: usize = 48;
    const EFF_LOOKBACK: usize = 12;

    if bars.len() < MIN_BARS {
        return None;
    }

    let slice = if bars.len() > WINDOW {
        &bars[bars.len() - WINDOW..]
    } else {
        bars
    };

    let n: usize = slice.len();
    let mut returns = Vec::with_capacity(n.saturating_sub(1));
    let mut log_vols = Vec::with_capacity(n);

    for (i, bar) in slice.iter().enumerate() {
        let vol = if bar.volume.is_finite() && bar.volume > 0.0 {
            bar.volume
        } else {
            0.0
        };
        log_vols.push((vol + 1.0).ln());
        if i > 0 {
            let prev = slice[i - 1].close;
            let curr = bar.close;
            let r = if prev.is_finite() && curr.is_finite() && prev > 0.0 && curr > 0.0 {
                (curr / prev).ln()
            } else {
                0.0
            };
            returns.push(r);
        }
    }

    let vol_mean = mean(&log_vols);
    let vol_std = std_dev(&log_vols, vol_mean).max(1e-6);

    // Fixed deterministic encoder matrix (4x4) mapping normalized features
    // [ret_z, vol_local, efficiency, volume_z] -> 4D latent embedding.
    const W_ENC: [[f64; 4]; 4] = [
        [0.65, 0.25, 0.55, 0.15],
        [-0.35, 0.70, -0.25, 0.40],
        [0.45, -0.30, 0.65, -0.20],
        [0.15, 0.50, -0.35, 0.70],
    ];

    let mut prev_z: Option<[f64; 4]> = None;
    let mut z_ema = [0.0_f64; 4];
    let mut errors = Vec::with_capacity(returns.len());
    let mut last_eff = 0.0;
    let mut last_net_ret = 0.0;
    let mut last_local_vol = 0.0;

    for i in 1..n {
        let r = returns[i - 1];
        let start = i.saturating_sub(EFF_LOOKBACK);
        let window_rets = &returns[start..i];
        let r_mean = mean(window_rets);
        let local_vol = std_dev(window_rets, r_mean).max(1e-6);
        let ret_z = (r / local_vol).clamp(-4.0, 4.0);

        let end_close = if slice[i].close.is_finite() { slice[i].close } else { 0.0 };
        let start_close = if slice[start].close.is_finite() { slice[start].close } else { 0.0 };
        let net_move = end_close - start_close;
        let path_len: f64 = (start + 1..=i)
            .map(|k| {
                let c_cur = slice[k].close;
                let c_prev = slice[k - 1].close;
                if c_cur.is_finite() && c_prev.is_finite() {
                    (c_cur - c_prev).abs()
                } else {
                    0.0
                }
            })
            .sum();
        let eff = if path_len > 1e-12 {
            (net_move.abs() / path_len).clamp(0.0, 1.0)
        } else {
            0.0
        };

        let vol_z = ((log_vols[i] - vol_mean) / vol_std).clamp(-4.0, 4.0);
        let x = [
            ret_z / 2.0,
            (local_vol * 100.0).clamp(0.0, 4.0) / 2.0,
            eff * 2.0 - 1.0,
            vol_z / 2.0,
        ];

        let mut z = [0.0_f64; 4];
        for (row, w_row) in W_ENC.iter().enumerate() {
            let dot: f64 = w_row.iter().zip(x.iter()).map(|(w, v)| w * v).sum();
            z[row] = dot.tanh();
        }

        if let Some(pz) = prev_z {
            // Predictor: damped persistence toward EMA latent state
            let mut z_hat = [0.0_f64; 4];
            for d in 0..4 {
                z_hat[d] = 0.65 * pz[d] + 0.35 * z_ema[d];
            }
            let err: f64 = z
                .iter()
                .zip(z_hat.iter())
                .map(|(a, b)| (a - b) * (a - b))
                .sum::<f64>()
                .sqrt();
            errors.push(err);
        }

        for d in 0..4 {
            z_ema[d] = 0.25 * z[d] + 0.75 * z_ema[d];
        }
        prev_z = Some(z);
        last_eff = eff;
        last_net_ret = net_move;
        last_local_vol = local_vol;
    }

    let last_err = *errors.last().unwrap_or(&0.0);
    let err_mean = mean(&errors);
    let err_std = std_dev(&errors, err_mean);
    let anomaly_threshold = (err_mean + 2.0 * err_std).max(0.45);
    let anomaly_alert = errors.len() >= 8 && last_err > anomaly_threshold;

    let regime = if last_eff >= 0.35 {
        if last_net_ret >= 0.0 {
            "Trending Up"
        } else {
            "Trending Down"
        }
    } else if last_local_vol > 0.012 {
        "High-Vol Chop"
    } else {
        "Mean-Reverting"
    };

    let last_idx = bars.len() - 1;
    // Regime-coupled adaptive quantile shift: demand higher conviction in chop/anomaly,
    // allow slightly lower floor in clean directional trends.
    let regime_tightening = if anomaly_alert || regime == "High-Vol Chop" {
        0.12
    } else if regime == "Trending Up" || regime == "Trending Down" {
        -0.05
    } else {
        0.0
    };
    let conviction = crate::signals::assess_candle_conviction(bars, last_idx, regime_tightening);

    Some(JepaRegimeSnapshot {
        regime: regime.to_string(),
        anomaly_alert,
        prediction_error: (last_err * 1000.0).round() / 1000.0,
        weak_candle: conviction.is_weak,
        climax_exhaustion: conviction.is_climax_exhaustion,
        candle_conviction_score: (conviction.score * 1000.0).round() / 1000.0,
        adaptive_conviction_floor: (conviction.adaptive_floor * 1000.0).round() / 1000.0,
        candle_body_ratio: (conviction.body_ratio * 1000.0).round() / 1000.0,
        candle_range_atr: (conviction.range_atr * 1000.0).round() / 1000.0,
        candle_rel_volume: (conviction.rel_volume * 1000.0).round() / 1000.0,
    })
}

fn mean(xs: &[f64]) -> f64 {
    if xs.is_empty() {
        return 0.0;
    }
    xs.iter().sum::<f64>() / xs.len() as f64
}

fn std_dev(xs: &[f64], m: f64) -> f64 {
    if xs.len() < 2 {
        return 0.0;
    }
    let var = xs.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / (xs.len() - 1) as f64;
    var.sqrt()
}
