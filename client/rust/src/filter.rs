// SPDX-License-Identifier: Apache-2.0
//! Client-side deadband (including store-on-change) and swinging-door trending filters.
//!
//! These filters run inside the client (or [`Spool`](crate::Spool)) before rows are sent to `tsdbd`.
//! Pair them with [`Client::create_series_filtered`](crate::Client::create_series_filtered) or
//! [`Client::declare_filter`](crate::Client::declare_filter) so the server records the declared filter
//! metadata and surfaces warnings via [`QueryStats::lossy_warning`](crate::QueryStats::lossy_warning).

use crate::error::{Error, Result};
use crate::types::{LossyConfig, LossyMode};
use crate::value::{Bitmap, Column, ColumnRef, Values, ValuesRef};

/// Configuration for a client-side deadband / store-on-change or swinging-door filter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FilterConfig {
    mode: LossyMode,
    band: f64,
    max_gap_ms: i64,
}

impl FilterConfig {
    fn new(mode: LossyMode, band: f64, max_gap_ms: i64) -> Result<Self> {
        if !matches!(mode, LossyMode::Deadband | LossyMode::SwingDoor) {
            return Err(Error::InvalidArgument(format!("lossy mode {mode:?} is not a client-side filter mode")));
        }
        if !band.is_finite() || band < 0.0 {
            return Err(Error::InvalidArgument("filter band must be finite and >= 0.0".into()));
        }
        if max_gap_ms < 0 {
            return Err(Error::InvalidArgument("filter max_gap_ms must be >= 0".into()));
        }
        // Normalize -0.0 to +0.0 so the wire encoding passes validation.
        let band = if band == 0.0 { 0.0 } else { band };
        Ok(Self { mode, band, max_gap_ms })
    }

    /// Store-on-change filter (`LossyMode::Deadband` with `band = 0.0`).
    ///
    /// Keeps a sample whenever it differs from the last kept anchor or when
    /// `max_gap_ms > 0 && ts - anchor_ts >= max_gap_ms`.
    pub fn store_on_change(max_gap_ms: i64) -> Result<Self> {
        Self::new(LossyMode::Deadband, 0.0, max_gap_ms)
    }

    /// Deadband filter (`LossyMode::Deadband`, `band >= 0.0`, `max_gap_ms >= 0`).
    ///
    /// Keeps a sample whenever `|val - anchor_val| > band` or when
    /// `max_gap_ms > 0 && ts - anchor_ts >= max_gap_ms`.
    pub fn deadband(band: f64, max_gap_ms: i64) -> Result<Self> {
        Self::new(LossyMode::Deadband, band, max_gap_ms)
    }

    /// Swinging-door trending (SDT) filter (`LossyMode::SwingDoor`, `band >= 0.0`, `max_gap_ms >= 0`).
    ///
    /// Retains anchor points so piecewise-linear interpolation between kept samples stays
    /// within `±band` of every dropped sample. Call [`SeriesFilter::flush`] at end-of-stream
    /// to emit the final pending point.
    pub fn swing_door(band: f64, max_gap_ms: i64) -> Result<Self> {
        Self::new(LossyMode::SwingDoor, band, max_gap_ms)
    }

    /// Extracts a validated `FilterConfig` from a [`LossyConfig`].
    pub fn from_lossy_config(cfg: &LossyConfig) -> Result<Self> {
        if cfg.exp != 0 {
            return Err(Error::InvalidArgument("filter LossyConfig exp must be 0".into()));
        }
        Self::new(cfg.mode, cfg.band, cfg.max_gap_ms)
    }

    /// Filter mode ([`LossyMode::Deadband`] or [`LossyMode::SwingDoor`]).
    pub const fn mode(&self) -> LossyMode {
        self.mode
    }

    /// Deadband / swinging-door half-width (`>= 0.0`).
    pub const fn band(&self) -> f64 {
        self.band
    }

    /// Forced-write maximum interval in milliseconds (`0` = unbounded).
    pub const fn max_gap_ms(&self) -> i64 {
        self.max_gap_ms
    }

    /// Converts this filter configuration into its wire [`LossyConfig`] representation.
    pub const fn to_lossy_config(&self) -> LossyConfig {
        match self.mode {
            LossyMode::Deadband => LossyConfig::deadband(self.band, self.max_gap_ms),
            LossyMode::SwingDoor => LossyConfig::swingdoor(self.band, self.max_gap_ms),
            _ => LossyConfig::lossless(),
        }
    }
}

/// Counters tracking how many readings a [`SeriesFilter`] processed, emitted, and dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FilterStats {
    /// Total samples passed to `push` / `push_f32` / `filter_*`.
    pub input: u64,
    /// Total samples emitted (including any emitted via `flush`).
    pub kept: u64,
    /// Total samples definitively dropped (excludes a currently pending swinging-door sample).
    pub dropped: u64,
}

/// Stateful per-series deadband (including store-on-change) or swinging-door filter.
#[derive(Debug, Clone)]
pub struct SeriesFilter {
    cfg: FilterConfig,
    has_anchor: bool,
    a_ts: i64,
    a_val: f64,
    last_ts: i64,
    has_pend: bool,
    p_ts: i64,
    p_val: f64,
    slope_hi: f64,
    slope_lo: f64,
    input: u64,
    kept: u64,
    dropped: u64,
}

impl SeriesFilter {
    /// Creates a new filter instance from `config`.
    pub const fn new(config: FilterConfig) -> Self {
        Self {
            cfg: config,
            has_anchor: false,
            a_ts: 0,
            a_val: 0.0,
            last_ts: 0,
            has_pend: false,
            p_ts: 0,
            p_val: 0.0,
            slope_hi: f64::INFINITY,
            slope_lo: f64::NEG_INFINITY,
            input: 0,
            kept: 0,
            dropped: 0,
        }
    }

    /// The filter configuration.
    pub const fn config(&self) -> FilterConfig {
        self.cfg
    }

    /// Counters for samples processed, emitted, and dropped since creation or the last [`reset`](Self::reset).
    pub const fn stats(&self) -> FilterStats {
        FilterStats { input: self.input, kept: self.kept, dropped: self.dropped }
    }

    /// Clears all internal anchor/pending state and counters.
    pub fn reset(&mut self) {
        self.has_anchor = false;
        self.a_ts = 0;
        self.a_val = 0.0;
        self.last_ts = 0;
        self.has_pend = false;
        self.p_ts = 0;
        self.p_val = 0.0;
        self.slope_hi = f64::INFINITY;
        self.slope_lo = f64::NEG_INFINITY;
        self.input = 0;
        self.kept = 0;
        self.dropped = 0;
    }

    /// Pushes one `(ts, val)` sample into the filter and returns 0, 1, or 2 emitted samples.
    pub fn push(&mut self, ts: i64, val: Option<f64>) -> Vec<(i64, Option<f64>)> {
        let mut out = Vec::with_capacity(2);
        self.push_into(ts, val, &mut out);
        out
    }

    /// Pushes one `f32` `(ts, val)` sample into the filter and returns 0, 1, or 2 emitted samples.
    pub fn push_f32(&mut self, ts: i64, val: Option<f32>) -> Vec<(i64, Option<f32>)> {
        let mut out = Vec::with_capacity(2);
        self.push_into(ts, val.map(f64::from), &mut out);
        out.into_iter().map(|(t, v)| (t, v.map(|x| x as f32))).collect()
    }

    fn push_into(&mut self, ts: i64, val: Option<f64>, out: &mut Vec<(i64, Option<f64>)>) {
        self.input += 1;
        match self.cfg.mode {
            LossyMode::Deadband => self.push_deadband(ts, val, out),
            LossyMode::SwingDoor => self.push_swingdoor(ts, val, out),
            _ => unreachable!("FilterConfig only allows Deadband or SwingDoor"),
        }
    }

    fn push_deadband(&mut self, ts: i64, val: Option<f64>, out: &mut Vec<(i64, Option<f64>)>) {
        let v = match val {
            Some(v) if v.is_finite() => v,
            other => {
                out.push((ts, other));
                self.kept += 1;
                self.has_anchor = false;
                return;
            }
        };

        if !self.has_anchor || ts <= self.last_ts {
            out.push((ts, Some(v)));
            self.kept += 1;
            self.has_anchor = true;
            self.a_ts = ts;
            self.a_val = v;
            self.last_ts = ts;
            return;
        }

        self.last_ts = ts;
        let gap_hit = self.cfg.max_gap_ms > 0 && ts.saturating_sub(self.a_ts) >= self.cfg.max_gap_ms;
        if (v - self.a_val).abs() > self.cfg.band || gap_hit {
            out.push((ts, Some(v)));
            self.kept += 1;
            self.a_ts = ts;
            self.a_val = v;
        } else {
            self.dropped += 1;
        }
    }

    fn push_swingdoor(&mut self, ts: i64, val: Option<f64>, out: &mut Vec<(i64, Option<f64>)>) {
        let v = match val {
            Some(v) if v.is_finite() => v,
            other => {
                if self.has_pend {
                    out.push((self.p_ts, Some(self.p_val)));
                    self.kept += 1;
                    self.has_pend = false;
                }
                out.push((ts, other));
                self.kept += 1;
                self.has_anchor = false;
                self.slope_hi = f64::INFINITY;
                self.slope_lo = f64::NEG_INFINITY;
                return;
            }
        };

        if !self.has_anchor {
            out.push((ts, Some(v)));
            self.kept += 1;
            self.a_ts = ts;
            self.a_val = v;
            self.has_anchor = true;
            self.has_pend = false;
            self.slope_hi = f64::INFINITY;
            self.slope_lo = f64::NEG_INFINITY;
            return;
        }

        let prev_ts = if self.has_pend { self.p_ts } else { self.a_ts };
        if ts <= prev_ts {
            if self.has_pend {
                out.push((self.p_ts, Some(self.p_val)));
                self.kept += 1;
                self.has_pend = false;
            }
            out.push((ts, Some(v)));
            self.kept += 1;
            self.a_ts = ts;
            self.a_val = v;
            self.slope_hi = f64::INFINITY;
            self.slope_lo = f64::NEG_INFINITY;
            return;
        }

        let dt = (ts as i128 - self.a_ts as i128) as f64;
        let s = (v - self.a_val) / dt;
        let s_hi = ((v + self.cfg.band) - self.a_val) / dt;
        let s_lo = ((v - self.cfg.band) - self.a_val) / dt;

        if s >= self.slope_lo && s <= self.slope_hi {
            self.slope_hi = self.slope_hi.min(s_hi);
            self.slope_lo = self.slope_lo.max(s_lo);
            if self.cfg.max_gap_ms > 0 && ts.saturating_sub(self.a_ts) >= self.cfg.max_gap_ms {
                if self.has_pend {
                    self.dropped += 1;
                    self.has_pend = false;
                }
                out.push((ts, Some(v)));
                self.kept += 1;
                self.a_ts = ts;
                self.a_val = v;
                self.slope_hi = f64::INFINITY;
                self.slope_lo = f64::NEG_INFINITY;
            } else {
                if self.has_pend {
                    self.dropped += 1;
                }
                self.p_ts = ts;
                self.p_val = v;
                self.has_pend = true;
            }
        } else {
            if self.has_pend {
                out.push((self.p_ts, Some(self.p_val)));
                self.kept += 1;
                self.a_ts = self.p_ts;
                self.a_val = self.p_val;
                self.has_pend = false;
            }
            if self.cfg.max_gap_ms > 0 && ts.saturating_sub(self.a_ts) >= self.cfg.max_gap_ms {
                out.push((ts, Some(v)));
                self.kept += 1;
                self.a_ts = ts;
                self.a_val = v;
                self.slope_hi = f64::INFINITY;
                self.slope_lo = f64::NEG_INFINITY;
            } else {
                let dt2 = (ts as i128 - self.a_ts as i128) as f64;
                self.slope_hi = ((v + self.cfg.band) - self.a_val) / dt2;
                self.slope_lo = ((v - self.cfg.band) - self.a_val) / dt2;
                self.p_ts = ts;
                self.p_val = v;
                self.has_pend = true;
            }
        }
    }

    /// Emits and clears the pending swinging-door sample (if any), advancing the anchor to it.
    /// Always returns `None` for deadband / store-on-change filters.
    pub fn flush(&mut self) -> Option<(i64, f64)> {
        if self.cfg.mode == LossyMode::SwingDoor && self.has_pend {
            let pt = (self.p_ts, self.p_val);
            self.a_ts = self.p_ts;
            self.a_val = self.p_val;
            self.has_pend = false;
            self.slope_hi = f64::INFINITY;
            self.slope_lo = f64::NEG_INFINITY;
            self.kept += 1;
            Some(pt)
        } else {
            None
        }
    }

    /// Emits and clears the pending swinging-door sample as `f32`, if any.
    pub fn flush_f32(&mut self) -> Option<(i64, f32)> {
        self.flush().map(|(t, v)| (t, v as f32))
    }

    /// Filters parallel `f64` timestamp and value slices (without flushing the pending point).
    pub fn filter_f64(&mut self, ts: &[i64], vals: &[f64]) -> Result<(Vec<i64>, Vec<f64>)> {
        if ts.len() != vals.len() {
            return Err(Error::InvalidArgument(format!(
                "timestamps length {} != values length {}",
                ts.len(),
                vals.len()
            )));
        }
        let mut out_ts = Vec::with_capacity(ts.len().min(64));
        let mut out_vals = Vec::with_capacity(vals.len().min(64));
        let mut tmp = Vec::with_capacity(2);
        for (&t, &v) in ts.iter().zip(vals.iter()) {
            tmp.clear();
            self.push_into(t, Some(v), &mut tmp);
            for &(ot, ov) in &tmp {
                out_ts.push(ot);
                out_vals.push(ov.expect("non-null input emits non-null output"));
            }
        }
        Ok((out_ts, out_vals))
    }

    /// Filters parallel `f32` timestamp and value slices (without flushing the pending point).
    pub fn filter_f32(&mut self, ts: &[i64], vals: &[f32]) -> Result<(Vec<i64>, Vec<f32>)> {
        if ts.len() != vals.len() {
            return Err(Error::InvalidArgument(format!(
                "timestamps length {} != values length {}",
                ts.len(),
                vals.len()
            )));
        }
        let mut out_ts = Vec::with_capacity(ts.len().min(64));
        let mut out_vals = Vec::with_capacity(vals.len().min(64));
        let mut tmp = Vec::with_capacity(2);
        for (&t, &v) in ts.iter().zip(vals.iter()) {
            tmp.clear();
            self.push_into(t, Some(f64::from(v)), &mut tmp);
            for &(ot, ov) in &tmp {
                out_ts.push(ot);
                out_vals.push(ov.expect("non-null input emits non-null output") as f32);
            }
        }
        Ok((out_ts, out_vals))
    }

    /// Filters a float32 or float64 column (with optional validity bitmap), optionally flushing
    /// any pending swinging-door sample at the end.
    pub fn filter_column(&mut self, ts: &[i64], col: ColumnRef<'_>, flush: bool) -> Result<(Vec<i64>, Column)> {
        if ts.len() != col.len() {
            return Err(Error::InvalidArgument(format!(
                "timestamps length {} != values length {}",
                ts.len(),
                col.len()
            )));
        }
        if let Some(bm) = col.valid {
            if bm.len() != ts.len() {
                return Err(Error::InvalidArgument(format!(
                    "validity bitmap length {} != timestamps length {}",
                    bm.len(),
                    ts.len()
                )));
            }
        }
        let mut out_ts = Vec::with_capacity(ts.len().min(64));
        let mut valid = Bitmap::default();
        let mut any_null = false;
        let mut tmp = Vec::with_capacity(2);

        match col.values {
            ValuesRef::Float32(vs) => {
                let mut out_vals = Vec::with_capacity(vs.len().min(64));
                for (i, (&t, &v)) in ts.iter().zip(vs.iter()).enumerate() {
                    let is_valid = col.valid.is_none_or(|b| b.get(i));
                    tmp.clear();
                    self.push_into(t, is_valid.then_some(f64::from(v)), &mut tmp);
                    for &(ot, ov) in &tmp {
                        out_ts.push(ot);
                        match ov {
                            Some(x) => {
                                out_vals.push(x as f32);
                                valid.push(true);
                            }
                            None => {
                                out_vals.push(0.0);
                                valid.push(false);
                                any_null = true;
                            }
                        }
                    }
                }
                if flush {
                    if let Some((ot, ov)) = self.flush_f32() {
                        out_ts.push(ot);
                        out_vals.push(ov);
                        valid.push(true);
                    }
                }
                Ok((out_ts, Column { values: Values::Float32(out_vals), valid: any_null.then_some(valid) }))
            }
            ValuesRef::Float64(vs) => {
                let mut out_vals = Vec::with_capacity(vs.len().min(64));
                for (i, (&t, &v)) in ts.iter().zip(vs.iter()).enumerate() {
                    let is_valid = col.valid.is_none_or(|b| b.get(i));
                    tmp.clear();
                    self.push_into(t, is_valid.then_some(v), &mut tmp);
                    for &(ot, ov) in &tmp {
                        out_ts.push(ot);
                        match ov {
                            Some(x) => {
                                out_vals.push(x);
                                valid.push(true);
                            }
                            None => {
                                out_vals.push(0.0);
                                valid.push(false);
                                any_null = true;
                            }
                        }
                    }
                }
                if flush {
                    if let Some((ot, ov)) = self.flush() {
                        out_ts.push(ot);
                        out_vals.push(ov);
                        valid.push(true);
                    }
                }
                Ok((out_ts, Column { values: Values::Float64(out_vals), valid: any_null.then_some(valid) }))
            }
            other => Err(Error::InvalidArgument(format!(
                "SeriesFilter supports float32 and float64 columns only, got {}",
                other.value_type()
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_validation_and_normalization() {
        assert!(FilterConfig::deadband(-0.1, 0).is_err());
        assert!(FilterConfig::deadband(f64::NAN, 0).is_err());
        assert!(FilterConfig::deadband(f64::INFINITY, 0).is_err());
        assert!(FilterConfig::deadband(0.5, -1).is_err());
        assert!(FilterConfig::swing_door(-0.1, 0).is_err());
        assert!(FilterConfig::swing_door(f64::NEG_INFINITY, 0).is_err());
        assert!(FilterConfig::swing_door(0.5, -1).is_err());
        assert!(FilterConfig::store_on_change(-5).is_err());
        assert!(FilterConfig::from_lossy_config(&LossyConfig::lossless()).is_err());
        assert!(FilterConfig::from_lossy_config(&LossyConfig::bound(1.0)).is_err());
        let mut bad_exp = LossyConfig::deadband(0.5, 0);
        bad_exp.exp = 1;
        assert!(FilterConfig::from_lossy_config(&bad_exp).is_err());

        let z = FilterConfig::deadband(-0.0, 0).unwrap();
        assert_eq!(z.band().to_bits(), 0);
        let soc = FilterConfig::store_on_change(1000).unwrap();
        assert_eq!(soc.mode(), LossyMode::Deadband);
        assert_eq!(soc.band(), 0.0);
        assert_eq!(soc.max_gap_ms(), 1000);
        let lc = soc.to_lossy_config();
        assert_eq!(FilterConfig::from_lossy_config(&lc).unwrap(), soc);
    }

    #[test]
    fn non_finite_and_reset_and_stats() {
        let mut f = SeriesFilter::new(FilterConfig::swing_door(0.5, 0).unwrap());
        assert_eq!(f.push(0, Some(1.0)), vec![(0, Some(1.0))]);
        assert_eq!(f.push(1000, Some(1.1)), vec![]);
        assert_eq!(f.push(2000, Some(f64::INFINITY)), vec![(1000, Some(1.1)), (2000, Some(f64::INFINITY))]);
        assert_eq!(f.push(3000, Some(5.0)), vec![(3000, Some(5.0))]);
        assert_eq!(f.push(4000, Some(5.1)), vec![]);
        assert_eq!(f.push(5000, Some(5.2)), vec![]);
        let st = f.stats();
        assert_eq!(st.input, 6);
        assert_eq!(st.kept, 4);
        assert_eq!(st.dropped, 1);
        assert_eq!(f.flush(), Some((5000, 5.2)));
        let st2 = f.stats();
        assert_eq!(st2.input, st2.kept + st2.dropped);
        f.reset();
        assert_eq!(f.stats(), FilterStats::default());
        assert_eq!(f.flush(), None);
    }

    #[test]
    fn f32_preserves_negative_zero() {
        let mut f = SeriesFilter::new(FilterConfig::store_on_change(0).unwrap());
        let out = f.push_f32(1000, Some(1.0));
        assert_eq!(out, vec![(1000, Some(1.0))]);
        let out = f.push_f32(2000, Some(-0.0));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].1.unwrap().to_bits(), (-0.0f32).to_bits());
        assert!(f.push_f32(3000, Some(0.0)).is_empty());
    }
}
