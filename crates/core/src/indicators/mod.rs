//! Technical indicators. Every function returns a vector aligned with its input; positions
//! without enough history hold `f64::NAN`. Inputs may themselves start with NaN (the output
//! of another indicator): smoothing starts at the first defined value, and a gap later on
//! blanks only the windows that contain it.
//!
//! Conventions follow the common charting definitions: EMA uses alpha = 2/(n+1) seeded with
//! an SMA, RSI, ATR and ADX use Wilder smoothing, standard deviations are population ones,
//! and VWAP and pivot levels reset each session (a day intraday, a month on daily bars, a
//! year above that).
//!
//! The functions are grouped by family; [`registry`] lists every indicator with its
//! parameters, placement and outputs, and is what the app's command line, picker and chart
//! are driven from.

use crate::Bar;

mod levels;
mod ma;
mod momentum;
pub mod path_signature;
pub mod registry;
mod stats;
mod trend;
mod volatility;
mod volume;

pub use levels::*;
pub use ma::*;
pub use momentum::*;
pub use path_signature::{PathSignatureFeatures, compute_path_signature};
pub use stats::*;
pub use trend::*;
pub use volatility::*;
pub use volume::*;

const NAN: f64 = f64::NAN;

/// Bars split into columns: the input of the bar-based indicators.
#[derive(Debug, Clone, Default)]
pub struct Ohlcv {
    pub ts: Vec<i64>,
    pub open: Vec<f64>,
    pub high: Vec<f64>,
    pub low: Vec<f64>,
    pub close: Vec<f64>,
    pub volume: Vec<f64>,
}

impl Ohlcv {
    pub fn new(bars: &[Bar]) -> Self {
        Self {
            ts: bars.iter().map(|b| b.ts).collect(),
            open: bars.iter().map(|b| b.open).collect(),
            high: bars.iter().map(|b| b.high).collect(),
            low: bars.iter().map(|b| b.low).collect(),
            close: bars.iter().map(|b| b.close).collect(),
            volume: bars.iter().map(|b| b.volume).collect(),
        }
    }

    pub fn len(&self) -> usize {
        self.close.len()
    }

    pub fn is_empty(&self) -> bool {
        self.close.is_empty()
    }

    /// Median price, (high + low) / 2.
    pub fn hl2(&self) -> Vec<f64> {
        zip(&self.high, &self.low, |h, l| (h + l) / 2.0)
    }

    /// Typical price, (high + low + close) / 3.
    pub fn hlc3(&self) -> Vec<f64> {
        (0..self.len())
            .map(|i| (self.high[i] + self.low[i] + self.close[i]) / 3.0)
            .collect()
    }

    /// Average price, (open + high + low + close) / 4.
    pub fn ohlc4(&self) -> Vec<f64> {
        (0..self.len())
            .map(|i| (self.open[i] + self.high[i] + self.low[i] + self.close[i]) / 4.0)
            .collect()
    }

    /// Weighted close, (high + low + 2 × close) / 4.
    pub fn hlcc4(&self) -> Vec<f64> {
        (0..self.len())
            .map(|i| (self.high[i] + self.low[i] + 2.0 * self.close[i]) / 4.0)
            .collect()
    }
}

/// Run `f` on `values` from the first finite one on; leading NaNs stay NaN.
fn from_first(values: &[f64], f: impl FnOnce(&[f64]) -> Vec<f64>) -> Vec<f64> {
    let start = values
        .iter()
        .position(|v| v.is_finite())
        .unwrap_or(values.len());
    let mut out = vec![NAN; start];
    out.extend(f(&values[start..]));
    debug_assert_eq!(out.len(), values.len());
    out
}

fn zip(a: &[f64], b: &[f64], f: impl Fn(f64, f64) -> f64) -> Vec<f64> {
    a.iter().zip(b).map(|(x, y)| f(*x, *y)).collect()
}

/// `a / b`, or `zero` when `b` is 0.
fn ratio(a: f64, b: f64, zero: f64) -> f64 {
    if b == 0.0 { zero } else { a / b }
}

/// `values[i - k]`, NaN before the start.
fn ago(values: &[f64], i: usize, k: usize) -> f64 {
    if i >= k { values[i - k] } else { NAN }
}
