//! Moving averages and adaptive filters, including John Ehlers' DSP smoothers.

use std::f64::consts::PI;

use super::stats::{change, highest, lowest, sum, windows};
use super::{NAN, Ohlcv, from_first, ratio, zip};

/// Simple moving average over `n` values.
pub fn sma(values: &[f64], n: usize) -> Vec<f64> {
    let k = n as f64;
    sum(values, n).into_iter().map(|s| s / k).collect()
}

/// Exponential smoothing with factor `alpha`, seeded with the SMA of the first `n` finite
/// values. A non-finite input yields NaN at that bar and leaves the state untouched.
pub(super) fn smooth(values: &[f64], n: usize, alpha: f64) -> Vec<f64> {
    let mut out = vec![NAN; values.len()];
    if n == 0 {
        return out;
    }
    let (mut seen, mut acc) = (0usize, 0.0);
    for (i, &v) in values.iter().enumerate() {
        if !v.is_finite() {
            continue;
        }
        if seen < n {
            acc += v;
            seen += 1;
            if seen < n {
                continue;
            }
            acc /= n as f64;
        } else {
            acc = alpha * v + (1.0 - alpha) * acc;
        }
        out[i] = acc;
    }
    out
}

/// Exponential moving average, alpha = 2/(n+1).
pub fn ema(values: &[f64], n: usize) -> Vec<f64> {
    smooth(values, n, 2.0 / (n as f64 + 1.0))
}

/// Wilder's moving average (RMA, SMMA), alpha = 1/n.
pub fn rma(values: &[f64], n: usize) -> Vec<f64> {
    smooth(values, n, 1.0 / n as f64)
}

/// Linearly weighted moving average (newest weight n, oldest 1), O(1) per bar.
pub fn wma(values: &[f64], n: usize) -> Vec<f64> {
    let mut out = vec![NAN; values.len()];
    let nf = n as f64;
    let denom = nf * (nf + 1.0) / 2.0;
    windows(values, n, |i, r, _, w, _| out[i] = w / denom + r);
    out
}

/// Hull moving average: WMA(2·WMA(n/2) − WMA(n), √n).
pub fn hma(values: &[f64], n: usize) -> Vec<f64> {
    if n < 2 {
        return wma(values, n);
    }
    let diff = zip(&wma(values, n / 2), &wma(values, n), |a, b| 2.0 * a - b);
    wma(&diff, ((n as f64).sqrt() as usize).max(1))
}

/// Double EMA: 2·EMA − EMA(EMA).
pub fn dema(values: &[f64], n: usize) -> Vec<f64> {
    let e1 = ema(values, n);
    let e2 = ema(&e1, n);
    zip(&e1, &e2, |a, b| 2.0 * a - b)
}

/// Triple EMA: 3·E1 − 3·E2 + E3.
pub fn tema(values: &[f64], n: usize) -> Vec<f64> {
    let e1 = ema(values, n);
    let e2 = ema(&e1, n);
    let e3 = ema(&e2, n);
    (0..values.len())
        .map(|i| 3.0 * e1[i] - 3.0 * e2[i] + e3[i])
        .collect()
}

/// Triangular moving average: an SMA of an SMA spanning `n` bars in total.
pub fn trima(values: &[f64], n: usize) -> Vec<f64> {
    if n == 0 {
        return vec![NAN; values.len()];
    }
    let (a, b) = if n % 2 == 1 {
        (n.div_ceil(2), n.div_ceil(2))
    } else {
        (n / 2, n / 2 + 1)
    };
    sma(&sma(values, a), b)
}

/// Kaufman adaptive moving average: the smoothing constant moves between the `fast` and
/// `slow` EMA constants with the efficiency ratio over `n` bars.
pub fn kama(values: &[f64], n: usize, fast: usize, slow: usize) -> Vec<f64> {
    from_first(values, |v| {
        let mut out = vec![NAN; v.len()];
        if n == 0 || v.len() < n {
            return out;
        }
        let (fsc, ssc) = (2.0 / (fast as f64 + 1.0), 2.0 / (slow as f64 + 1.0));
        let mut hist = std::collections::VecDeque::with_capacity(n + 1);
        let mut vol = 0.0;
        let mut k = NAN;
        for (i, &x) in v.iter().enumerate() {
            if !x.is_finite() {
                continue;
            }
            hist.push_back(x);
            if hist.len() < n {
                continue;
            }
            if hist.len() == n {
                k = x;
                vol = (1..n).map(|j| (hist[j] - hist[j - 1]).abs()).sum();
                out[i] = k;
            } else {
                vol += (hist[n] - hist[n - 1]).abs();
                let er = ratio((hist[n] - hist[0]).abs(), vol, 0.0).clamp(0.0, 1.0);
                let sc = (er * (fsc - ssc) + ssc).powi(2);
                k += sc * (hist[n] - k);
                out[i] = k;
                vol -= (hist[1] - hist[0]).abs();
                hist.pop_front();
            }
        }
        out
    })
}

/// Zero-lag EMA: an EMA of `2·x − x[lag]` with lag (n−1)/2.
pub fn zlema(values: &[f64], n: usize) -> Vec<f64> {
    let lag = n.saturating_sub(1) / 2;
    let adj: Vec<f64> = (0..values.len())
        .map(|i| {
            if i >= lag {
                2.0 * values[i] - values[i - lag]
            } else {
                NAN
            }
        })
        .collect();
    ema(&adj, n)
}

/// Arnaud Legoux moving average: Gaussian weights centred at `offset` (0..1) across the
/// window, width n/`sigma`.
pub fn alma(values: &[f64], n: usize, offset: f64, sigma: f64) -> Vec<f64> {
    let mut out = vec![NAN; values.len()];
    if n == 0 || !sigma.is_finite() || sigma <= 0.0 || !offset.is_finite() {
        return out;
    }
    let m = offset * (n - 1) as f64;
    let s = n as f64 / sigma;
    let w: Vec<f64> = (0..n)
        .map(|j| (-(j as f64 - m).powi(2) / (2.0 * s * s)).exp())
        .collect();
    let norm: f64 = w.iter().sum();
    for i in n - 1..values.len() {
        let win = &values[i + 1 - n..=i];
        if win.iter().all(|x| x.is_finite()) {
            out[i] = win.iter().zip(&w).map(|(x, w)| x * w).sum::<f64>() / norm;
        }
    }
    out
}

/// Volume-weighted moving average (falls back to the SMA where the window has no volume).
pub fn vwma(values: &[f64], volume: &[f64], n: usize) -> Vec<f64> {
    let pv = zip(values, volume, |c, v| c * v);
    let (spv, sv, sc) = (sum(&pv, n), sum(volume, n), sma(values, n));
    (0..values.len())
        .map(|i| if sv[i] > 0.0 { spv[i] / sv[i] } else { sc[i] })
        .collect()
}

/// Elastic volume-weighted moving average: each bar moves the average by its share of the
/// last `n` bars' volume.
pub fn evwma(values: &[f64], volume: &[f64], n: usize) -> Vec<f64> {
    let sv = sum(volume, n);
    let mut out = vec![NAN; values.len()];
    let mut prev = NAN;
    for i in 0..values.len() {
        if !sv[i].is_finite() || !values[i].is_finite() {
            continue;
        }
        prev = if prev.is_nan() {
            values[i]
        } else if sv[i] > 0.0 {
            ((sv[i] - volume[i]) * prev + volume[i] * values[i]) / sv[i]
        } else {
            prev
        };
        out[i] = prev;
    }
    out
}

/// Tillson T3: six chained EMAs combined with volume factor `v`.
pub fn t3(values: &[f64], n: usize, v: f64) -> Vec<f64> {
    let e1 = ema(values, n);
    let e2 = ema(&e1, n);
    let e3 = ema(&e2, n);
    let e4 = ema(&e3, n);
    let e5 = ema(&e4, n);
    let e6 = ema(&e5, n);
    let (v2, v3) = (v * v, v * v * v);
    let (c1, c2, c3, c4) = (
        -v3,
        3.0 * v2 + 3.0 * v3,
        -6.0 * v2 - 3.0 * v - 3.0 * v3,
        1.0 + 3.0 * v + v3 + 3.0 * v2,
    );
    (0..values.len())
        .map(|i| c1 * e6[i] + c2 * e5[i] + c3 * e4[i] + c4 * e3[i])
        .collect()
}

/// McGinley Dynamic: an EMA-seeded average whose speed adapts to (price/average)^4. The
/// step is capped at the full distance so it never overshoots.
pub fn mcginley(values: &[f64], n: usize) -> Vec<f64> {
    let seed = ema(values, n);
    let mut out = vec![NAN; values.len()];
    let mut md = NAN;
    for i in 0..values.len() {
        let x = values[i];
        if !x.is_finite() {
            continue;
        }
        if md.is_nan() {
            md = seed[i];
        } else {
            let d = n as f64 * (x / md).powi(4);
            md = if md != 0.0 && d.is_finite() {
                md + (x - md) / d.max(1.0)
            } else {
                x
            };
        }
        out[i] = md;
    }
    out
}

/// Chande's variable index dynamic average: an EMA whose factor scales with |CMO(`cmo_n`)|.
pub fn vidya(values: &[f64], n: usize, cmo_n: usize) -> Vec<f64> {
    let ch = change(values, 1);
    let up: Vec<f64> = ch
        .iter()
        .map(|c| if c.is_nan() { NAN } else { c.max(0.0) })
        .collect();
    let dn: Vec<f64> = ch
        .iter()
        .map(|c| if c.is_nan() { NAN } else { (-c).max(0.0) })
        .collect();
    let (su, sd) = (sum(&up, cmo_n), sum(&dn, cmo_n));
    let alpha = 2.0 / (n as f64 + 1.0);
    let mut out = vec![NAN; values.len()];
    let mut v = NAN;
    for i in 0..values.len() {
        if !su[i].is_finite() || !sd[i].is_finite() || !values[i].is_finite() {
            continue;
        }
        let k = alpha * ratio(su[i] - sd[i], su[i] + sd[i], 0.0).abs();
        v = if v.is_nan() {
            values[i]
        } else {
            k * values[i] + (1.0 - k) * v
        };
        out[i] = v;
    }
    out
}

/// Ehlers' fractal adaptive moving average of the median price over `n` (even) bars.
pub fn frama(d: &Ohlcv, n: usize) -> Vec<f64> {
    let n = n.max(2).next_multiple_of(2);
    let h = n / 2;
    let price = d.hl2();
    let (hh1, ll1) = (highest(&d.high, h), lowest(&d.low, h));
    let (hh, ll) = (highest(&d.high, n), lowest(&d.low, n));
    let mut out = vec![NAN; d.len()];
    let (mut dim, mut filt) = (1.0, NAN);
    for i in n - 1..d.len() {
        let n1 = (hh1[i] - ll1[i]) / h as f64;
        let n2 = (hh1[i - h] - ll1[i - h]) / h as f64;
        let n3 = (hh[i] - ll[i]) / n as f64;
        if !(n1.is_finite() && n2.is_finite() && n3.is_finite() && price[i].is_finite()) {
            continue;
        }
        if n1 > 0.0 && n2 > 0.0 && n3 > 0.0 {
            dim = ((n1 + n2).ln() - n3.ln()) / 2f64.ln();
        }
        let alpha = (-4.6 * (dim - 1.0)).exp().clamp(0.01, 1.0);
        filt = if filt.is_nan() {
            price[i]
        } else {
            alpha * price[i] + (1.0 - alpha) * filt
        };
        out[i] = filt;
    }
    out
}

/// Ehlers' two-pole super smoother with critical period `n`.
pub fn super_smoother(values: &[f64], n: usize) -> Vec<f64> {
    if n == 0 {
        return vec![NAN; values.len()];
    }
    from_first(values, |v| {
        let a1 = (-1.414 * PI / n as f64).exp();
        let c2 = 2.0 * a1 * (1.414 * PI / n as f64).cos();
        let c3 = -a1 * a1;
        let c1 = 1.0 - c2 - c3;
        let mut out = vec![NAN; v.len()];
        let (mut prev_v, mut out1, mut out2) = (0.0, 0.0, 0.0);
        let mut finite_count = 0usize;
        for (i, &x) in v.iter().enumerate() {
            if !x.is_finite() {
                continue;
            }
            let cur = if finite_count < 2 {
                x
            } else {
                c1 * (x + prev_v) / 2.0 + c2 * out1 + c3 * out2
            };
            out[i] = cur;
            out2 = out1;
            out1 = cur;
            prev_v = x;
            finite_count += 1;
        }
        out
    })
}

/// Ehlers' simple decycler: the series minus its two-pole high-pass component, which
/// removes cycles shorter than `n` bars with no lag. Cutoffs under 3 bars put the
/// high-pass pole outside the unit circle, so they are blank.
pub fn decycler(values: &[f64], n: usize) -> Vec<f64> {
    if n < 3 {
        return vec![NAN; values.len()];
    }
    from_first(values, |v| {
        let w = 0.707 * 2.0 * PI / n as f64;
        let a = (w.cos() + w.sin() - 1.0) / w.cos();
        let (k1, k2, k3) = ((1.0 - a / 2.0).powi(2), 2.0 * (1.0 - a), (1.0 - a).powi(2));
        let mut out = vec![NAN; v.len()];
        let (mut v1, mut v2) = (0.0, 0.0);
        let (mut hp1, mut hp2) = (0.0, 0.0);
        let mut finite_count = 0usize;
        for (i, &x) in v.iter().enumerate() {
            if !x.is_finite() {
                continue;
            }
            let hp = if finite_count < 2 {
                0.0
            } else {
                k1 * (x - 2.0 * v1 + v2) + k2 * hp1 - k3 * hp2
            };
            out[i] = x - hp;
            v2 = v1;
            v1 = x;
            hp2 = hp1;
            hp1 = hp;
            finite_count += 1;
        }
        out
    })
}

fn at(v: &[f64], i: usize, k: usize) -> f64 {
    if i >= k { v[i - k] } else { 0.0 }
}

/// MESA adaptive moving average and its following average.
#[derive(Debug, Clone)]
pub struct Mama {
    pub mama: Vec<f64>,
    pub fama: Vec<f64>,
}

/// Ehlers' MESA adaptive moving average: a Hilbert-transform phase rate sets the EMA
/// factor between `slow` and `fast` limits.
pub fn mama(values: &[f64], fast: f64, slow: f64) -> Mama {
    let len = values.len();
    let mut out = Mama {
        mama: vec![NAN; len],
        fama: vec![NAN; len],
    };
    let Some(start) = values.iter().position(|v| v.is_finite()) else {
        return out;
    };
    let p = &values[start..];
    let m = p.len();
    let [
        mut smooth,
        mut detr,
        mut i1,
        mut q1,
        mut i2,
        mut q2,
        mut re,
        mut im,
        mut period,
        mut phase,
    ] = std::array::from_fn(|_| vec![0.0; m]);
    let mut px = Vec::with_capacity(m);
    let (mut ma, mut fa) = (p[0], p[0]);
    for (orig_i, &x) in p.iter().enumerate() {
        if !x.is_finite() {
            continue;
        }
        let i = px.len();
        px.push(x);
        let pr = |k: usize| if i >= k { px[i - k] } else { px[0] };
        smooth[i] = (4.0 * pr(0) + 3.0 * pr(1) + 2.0 * pr(2) + pr(3)) / 10.0;
        let adj = 0.075 * at(&period, i, 1) + 0.54;
        let hilbert = |v: &[f64]| {
            (0.0962 * v[i] + 0.5769 * at(v, i, 2) - 0.5769 * at(v, i, 4) - 0.0962 * at(v, i, 6))
                * adj
        };
        detr[i] = hilbert(&smooth);
        q1[i] = hilbert(&detr);
        i1[i] = at(&detr, i, 3);
        let (ji, jq) = (hilbert(&i1), hilbert(&q1));
        i2[i] = 0.2 * (i1[i] - jq) + 0.8 * at(&i2, i, 1);
        q2[i] = 0.2 * (q1[i] + ji) + 0.8 * at(&q2, i, 1);
        let r = i2[i] * at(&i2, i, 1) + q2[i] * at(&q2, i, 1);
        let j = i2[i] * at(&q2, i, 1) - q2[i] * at(&i2, i, 1);
        re[i] = 0.2 * r + 0.8 * at(&re, i, 1);
        im[i] = 0.2 * j + 0.8 * at(&im, i, 1);
        let prev = at(&period, i, 1);
        let mut per = prev;
        if im[i] != 0.0 && re[i] != 0.0 {
            per = 2.0 * PI / (im[i] / re[i]).atan();
        }
        per = per.min(1.5 * prev).max(0.67 * prev).clamp(6.0, 50.0);
        period[i] = 0.2 * per + 0.8 * prev;
        phase[i] = if i1[i] != 0.0 {
            (q1[i] / i1[i]).atan().to_degrees()
        } else {
            at(&phase, i, 1)
        };
        let delta = (at(&phase, i, 1) - phase[i]).max(1.0);
        let alpha = (fast / delta).max(slow);
        ma = alpha * x + (1.0 - alpha) * ma;
        fa = 0.5 * alpha * ma + (1.0 - 0.5 * alpha) * fa;
        if i >= 6 {
            out.mama[start + orig_i] = ma;
            out.fama[start + orig_i] = fa;
        }
    }
    out
}

/// Ehlers' instantaneous trendline and its trigger (2·IT − IT[2]).
pub fn itrend(values: &[f64], alpha: f64) -> (Vec<f64>, Vec<f64>) {
    let it = from_first(values, |p| {
        if p.is_empty() {
            return Vec::new();
        }
        let mut out = vec![NAN; p.len()];
        let a = alpha;
        let mut px = [p[0]; 3];
        let (mut it1, mut it2) = (0.0, 0.0);
        let mut finite_count = 0usize;
        for (i, &x) in p.iter().enumerate() {
            if !x.is_finite() {
                continue;
            }
            px = [x, px[0], px[1]];
            let cur = if finite_count < 7 {
                (px[0] + 2.0 * px[1] + px[2]) / 4.0
            } else {
                (a - a * a / 4.0) * px[0] + 0.5 * a * a * px[1] - (a - 0.75 * a * a) * px[2]
                    + 2.0 * (1.0 - a) * it1
                    - (1.0 - a).powi(2) * it2
            };
            it2 = it1;
            it1 = cur;
            finite_count += 1;
            out[i] = cur;
        }
        out
    });
    let trigger = (0..it.len())
        .map(|i| if i >= 2 { 2.0 * it[i] - it[i - 2] } else { NAN })
        .collect();
    (it, trigger)
}

/// Symmetrically weighted moving average over 4 bars (weights 1, 2, 2, 1).
pub(super) fn swma(values: &[f64]) -> Vec<f64> {
    (0..values.len())
        .map(|i| {
            if i < 3 {
                NAN
            } else {
                (values[i] + 2.0 * values[i - 1] + 2.0 * values[i - 2] + values[i - 3]) / 6.0
            }
        })
        .collect()
}
