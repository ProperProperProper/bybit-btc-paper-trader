//! Price levels: session keys and pivot points.

use crate::Timeframe;

use super::{NAN, Ohlcv};

/// The session a bar at `ts` belongs to on `tf`, for VWAP and pivots: the Sydney trading date for CustomDaily, else UTC day.
pub fn session_key(tf: Timeframe) -> impl Fn(i64) -> i64 {
    move |ts| {
        if tf == Timeframe::CustomDaily
            && let Some(syd) = crate::bar::utc_to_sydney_time(ts)
        {
            let date = syd.date_naive();
            if let Some(syd_10am) = date.and_hms_opt(10, 0, 0) {
                return syd_10am.and_utc().timestamp() - syd.offset().local_minus_utc() as i64;
            }
        }
        ts.div_euclid(86_400)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PivotKind {
    Classic,
    Fibonacci,
    Camarilla,
    Woodie,
    Demark,
}

/// Open, high, low and close of one session.
#[derive(Debug, Clone, Copy)]
struct Session {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
}

impl PivotKind {
    /// Level names, in the order [`pivots`] returns them.
    pub fn names(self) -> &'static [&'static str] {
        match self {
            PivotKind::Classic | PivotKind::Fibonacci | PivotKind::Woodie => {
                &["P", "R1", "S1", "R2", "S2", "R3", "S3"]
            }
            PivotKind::Camarilla => &["P", "R1", "S1", "R2", "S2", "R3", "S3", "R4", "S4"],
            PivotKind::Demark => &["P", "R1", "S1"],
        }
    }

    /// Levels from the previous session `s`, given the current session's `open`.
    fn levels(self, s: Session, open: f64) -> Vec<f64> {
        let Session {
            open: o,
            high: h,
            low: l,
            close: c,
        } = s;
        let range = h - l;
        let classic = |p: f64| {
            vec![
                p,
                2.0 * p - l,
                2.0 * p - h,
                p + range,
                p - range,
                h + 2.0 * (p - l),
                l - 2.0 * (h - p),
            ]
        };
        match self {
            PivotKind::Classic => classic((h + l + c) / 3.0),
            PivotKind::Woodie => classic((h + l + 2.0 * open) / 4.0),
            PivotKind::Fibonacci => {
                let p = (h + l + c) / 3.0;
                vec![
                    p,
                    p + 0.382 * range,
                    p - 0.382 * range,
                    p + 0.618 * range,
                    p - 0.618 * range,
                    p + range,
                    p - range,
                ]
            }
            PivotKind::Camarilla => {
                let p = (h + l + c) / 3.0;
                let k = 1.1 * range;
                vec![
                    p,
                    c + k / 12.0,
                    c - k / 12.0,
                    c + k / 6.0,
                    c - k / 6.0,
                    c + k / 4.0,
                    c - k / 4.0,
                    c + k / 2.0,
                    c - k / 2.0,
                ]
            }
            PivotKind::Demark => {
                let x = if c < o {
                    h + 2.0 * l + c
                } else if c > o {
                    2.0 * h + l + c
                } else {
                    h + l + 2.0 * c
                };
                vec![x / 4.0, x / 2.0 - l, x / 2.0 - h]
            }
        }
    }
}

/// Pivot levels for each bar from the previous session's prices (`session_of` maps a
/// timestamp to its session); the first session has none.
pub fn pivots(
    o: &Ohlcv,
    session_of: impl Fn(i64) -> i64,
    kind: PivotKind,
) -> Vec<(&'static str, Vec<f64>)> {
    let names = kind.names();
    let len = o.len();
    let mut out = vec![vec![NAN; len]; names.len()];
    let keys: Vec<i64> = o.ts.iter().map(|&t| session_of(t)).collect();
    let mut cur: Option<Session> = None;
    let mut levels: Option<Vec<f64>> = None;
    for i in 0..len {
        let bar = Session {
            open: o.open[i],
            high: o.high[i],
            low: o.low[i],
            close: o.close[i],
        };
        match cur.as_mut() {
            Some(s) if keys[i] == keys[i - 1] => {
                s.high = s.high.max(bar.high);
                s.low = s.low.min(bar.low);
                s.close = bar.close;
            }
            prev => {
                levels = prev.map(|p| kind.levels(*p, bar.open));
                cur = Some(bar);
            }
        }
        if let Some(l) = &levels {
            for (series, v) in out.iter_mut().zip(l) {
                series[i] = *v;
            }
        }
    }
    names.iter().copied().zip(out).collect()
}

/// Candle-open price grid levels: rolling top, 2/4 mid, 1/4 mid, and bottom from prior completed candles.
pub fn price_grid(o: &Ohlcv, lookback: usize) -> Vec<(&'static str, Vec<f64>)> {
    let lookback = lookback.max(2);
    let len = o.len();
    let mut top = vec![NAN; len];
    let mut upper_mid = vec![NAN; len];
    let mut lower_mid = vec![NAN; len];
    let mut bottom = vec![NAN; len];

    if len <= lookback {
        return vec![
            ("Grid Top", top),
            ("Grid Upper Mid", upper_mid),
            ("Grid Lower Mid", lower_mid),
            ("Grid Bottom", bottom),
        ];
    }

    for i in lookback..len {
        let mut prior_h = f64::NEG_INFINITY;
        let mut prior_l = f64::INFINITY;
        let cur_ts = o.ts.get(i).copied().unwrap_or(0);
        let cur_day = cur_ts.div_euclid(86_400);

        for k in (i - lookback)..i {
            // Guard against multi-day / weekend session gaps: if we have bars in the current day,
            // don't let bars from a previous day across a large gap dominate the intraday grid.
            if cur_day > 0
                && o.ts
                    .get(k)
                    .is_some_and(|&kts| kts.div_euclid(86_400) < cur_day)
                && i - k > 2
            {
                continue;
            }
            if o.high[k] > prior_h {
                prior_h = o.high[k];
            }
            if o.low[k] < prior_l {
                prior_l = o.low[k];
            }
        }
        if prior_h.is_finite() && prior_l.is_finite() && prior_h > prior_l {
            let span = prior_h - prior_l;
            top[i] = prior_h;
            upper_mid[i] = prior_l + span * 0.50;
            lower_mid[i] = prior_l + span * 0.25;
            bottom[i] = prior_l;
        }
    }

    vec![
        ("Grid Top", top),
        ("Grid Upper Mid", upper_mid),
        ("Grid Lower Mid", lower_mid),
        ("Grid Bottom", bottom),
    ]
}
