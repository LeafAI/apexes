//! Exact scrape-series admission and interval projection for the native wall.
use super::{MAX_METRICS_BODY, MetricLabels, RawMetrics};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

const MAX_SERIES: usize = 4096;
const MAX_LABEL_BYTES: usize = 128;
const MAX_EXACT_COUNT: f64 = 9_007_199_254_740_991.0;

#[derive(Debug, Clone, Default)]
pub(super) struct Series(BTreeMap<String, f64>);

fn valid_label(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= MAX_LABEL_BYTES && !s.chars().any(char::is_control)
}

fn count(value: f64) -> bool {
    value.is_finite() && (0.0..=MAX_EXACT_COUNT).contains(&value) && value.fract() == 0.0
}

fn one_label<'a>(labels: &'a MetricLabels, key: &str) -> Result<&'a str, String> {
    match labels.as_slice() {
        [(name, value)] if name == key && valid_label(value) => Ok(value),
        _ => Err(format!("invalid {key} label set")),
    }
}

fn no_labels(labels: &MetricLabels) -> Result<(), String> {
    if labels.is_empty() {
        Ok(())
    } else {
        Err("unexpected metric labels".into())
    }
}

fn single(
    slot: &mut Option<f64>,
    labels: &MetricLabels,
    value: f64,
    counter: bool,
) -> Result<(), String> {
    no_labels(labels)?;
    if slot.is_some() || !value.is_finite() || value < 0.0 || (counter && !count(value)) {
        return Err("duplicate or invalid scalar metric".into());
    }
    *slot = Some(value);
    Ok(())
}

impl Series {
    fn insert(&mut self, key: &str, value: f64, counter: bool) -> Result<(), String> {
        if self.0.len() >= MAX_SERIES
            || self.0.contains_key(key)
            || !value.is_finite()
            || value < 0.0
            || (counter && !count(value))
        {
            return Err("duplicate, invalid or oversized metric series".into());
        }
        self.0.insert(key.to_owned(), value);
        Ok(())
    }

    pub(super) fn total(&self) -> Option<f64> {
        if self.0.is_empty() {
            return None;
        }
        let total: f64 = self.0.values().sum();
        count(total).then_some(total)
    }

    fn delta(&self, previous: &Self) -> Option<Self> {
        if self.0.is_empty() || self.0.len() != previous.0.len() {
            return None;
        }
        let mut result = Self::default();
        for (key, current) in &self.0 {
            let prior = previous.0.get(key)?;
            if current < prior {
                return None;
            }
            result.0.insert(key.clone(), current - prior);
        }
        Some(result)
    }

    fn errors(&self, keys: &[&str]) -> Option<f64> {
        let total = self.total()?;
        if total == 0.0 {
            return None;
        }
        let errors: f64 = keys.iter().filter_map(|key| self.0.get(*key)).sum();
        (errors <= total).then_some(errors / total * 100.0)
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct Histogram {
    // finite bounds encoded as bits, +Inf last; sorted numerically during admission.
    buckets: Vec<(f64, f64)>,
    count: Option<f64>,
}

impl Histogram {
    fn bucket(&mut self, labels: &MetricLabels, value: f64) -> Result<(), String> {
        let label = one_label(labels, "le")?;
        let upper = if label == "+Inf" {
            f64::INFINITY
        } else {
            label
                .parse::<f64>()
                .map_err(|_| "invalid histogram bound")?
        };
        if upper <= 0.0
            || (!upper.is_finite() && label != "+Inf")
            || !count(value)
            || self.buckets.len() >= MAX_SERIES
            || self.buckets.iter().any(|(bound, _)| *bound == upper)
        {
            return Err("invalid or duplicate histogram bucket".into());
        }
        self.buckets.push((upper, value));
        Ok(())
    }

    fn validate(&mut self) -> Result<(), String> {
        if self.buckets.is_empty() && self.count.is_none() {
            return Ok(());
        }
        self.buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
        let count = self.count.ok_or("histogram count missing")?;
        let Some(&(last, total)) = self.buckets.last() else {
            return Err("histogram buckets missing".into());
        };
        if last != f64::INFINITY
            || total != count
            || self.buckets.windows(2).any(|pair| pair[0].1 > pair[1].1)
        {
            return Err("inconsistent cumulative histogram".into());
        }
        Ok(())
    }

    fn interval_p95(&self, previous: &Self) -> Option<f64> {
        let count = self.count? - previous.count?;
        if count <= 0.0 || self.buckets.len() != previous.buckets.len() {
            return None;
        }
        let mut prior_delta = 0.0;
        let mut bound = None;
        for ((upper, current), (old_upper, old)) in self.buckets.iter().zip(&previous.buckets) {
            let delta = current - old;
            if upper != old_upper || delta < prior_delta || delta > count {
                return None;
            }
            if bound.is_none() && delta >= count * 0.95 {
                bound = Some(*upper);
            }
            prior_delta = delta;
        }
        if prior_delta != count {
            return None;
        }
        bound
            .filter(|v| v.is_finite())
            .map(|v| v * 1000.0)
            .filter(|v| v.is_finite())
    }
}

const ORDER_RESULTS: &[&str] = &[
    "accepted",
    "rejected",
    "uncertain",
    "risk_rejected",
    "halted",
];
const ORDER_ERRORS: &[&str] = &["rejected", "uncertain", "risk_rejected", "halted"];
const REST_CLASSES: &[&str] = &["2xx", "3xx", "4xx", "5xx", "other"];
const REST_ERRORS: &[&str] = &["4xx", "5xx"];

pub(super) fn recognized(name: &str) -> bool {
    matches!(
        name,
        "apexes_orders_submitted_total"
            | "apexes_fills_total"
            | "apexes_rest_requests_total"
            | "apexes_rest_rate_limited_total"
            | "apexes_order_submit_latency_seconds_bucket"
            | "apexes_order_submit_latency_seconds_count"
            | "apexes_market_data_idle_seconds"
            | "apexes_stream_connected"
            | "apexes_stream_reconnects_total"
            | "apexes_open_orders"
            | "apexes_open_positions"
            | "apexes_kill_switch_engaged"
    )
}

pub(super) fn ingest(
    raw: &mut RawMetrics,
    name: &str,
    labels: &MetricLabels,
    value: f64,
) -> Result<(), String> {
    match name {
        "apexes_orders_submitted_total" => {
            let key = one_label(labels, "result")?;
            if !ORDER_RESULTS.contains(&key) {
                return Err("unknown order outcome".into());
            }
            raw.counters.orders.insert(key, value, true)?;
        }
        "apexes_rest_requests_total" => {
            let key = one_label(labels, "class")?;
            if !REST_CLASSES.contains(&key) {
                return Err("unknown REST status class".into());
            }
            raw.counters.rest.insert(key, value, true)?;
        }
        "apexes_fills_total" => single(&mut raw.counters.fills, labels, value, true)?,
        "apexes_rest_rate_limited_total" => {
            single(&mut raw.counters.rest_rate_limited, labels, value, true)?
        }
        "apexes_order_submit_latency_seconds_bucket" => {
            raw.counters.histogram.bucket(labels, value)?
        }
        "apexes_order_submit_latency_seconds_count" => {
            single(&mut raw.counters.histogram.count, labels, value, true)?
        }
        "apexes_market_data_idle_seconds" => {
            single(&mut raw.market_data_idle_seconds, labels, value, false)?
        }
        "apexes_stream_connected" => {
            if value != 0.0 && value != 1.0 {
                return Err("invalid connection gauge".into());
            }
            raw.stream_values
                .insert(one_label(labels, "family")?, value, false)?;
        }
        "apexes_stream_reconnects_total" => {
            raw.stream_reconnects
                .insert(one_label(labels, "family")?, value, true)?
        }
        "apexes_open_orders" => single(&mut raw.open_orders, labels, value, true)?,
        "apexes_open_positions" => single(&mut raw.open_positions, labels, value, true)?,
        "apexes_kill_switch_engaged" => {
            if value != 0.0 && value != 1.0 {
                return Err("invalid kill-switch gauge".into());
            }
            let mut existing = raw.kill_switch_engaged.map(|v| if v { 1.0 } else { 0.0 });
            single(&mut existing, labels, value, false)?;
            raw.kill_switch_engaged = Some(value == 1.0);
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn finish(raw: &mut RawMetrics) -> Result<(), String> {
    raw.counters.histogram.validate()?;
    for series in [
        &raw.counters.orders,
        &raw.counters.rest,
        &raw.stream_reconnects,
    ] {
        if !series.0.is_empty() && series.total().is_none() {
            return Err("metric count exceeds exact numeric range".into());
        }
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Interval {
    pub orders_rate: Option<f64>,
    pub fills_rate: Option<f64>,
    pub order_errors: Option<f64>,
    pub rest_errors: Option<f64>,
    pub submit_p95: Option<f64>,
}

pub(super) fn interval(
    raw: &RawMetrics,
    previous: Option<(Instant, super::Counters)>,
    now: Instant,
) -> Interval {
    let Some((at, previous)) = previous else {
        return Interval::default();
    };
    let Some(duration) = now
        .checked_duration_since(at)
        .filter(|d| !d.is_zero() && *d <= Duration::from_secs(6))
    else {
        return Interval::default();
    };
    let seconds = duration.as_secs_f64();
    let orders = raw.counters.orders.delta(&previous.orders);
    let rest = raw.counters.rest.delta(&previous.rest);
    let fill_delta = raw
        .counters
        .fills
        .zip(previous.fills)
        .and_then(|(a, b)| (a >= b).then_some(a - b));
    Interval {
        orders_rate: orders
            .as_ref()
            .and_then(Series::total)
            .map(|v| v / seconds)
            .filter(|v| v.is_finite()),
        fills_rate: fill_delta.map(|v| v / seconds).filter(|v| v.is_finite()),
        order_errors: orders.as_ref().and_then(|v| v.errors(ORDER_ERRORS)),
        rest_errors: rest.as_ref().and_then(|v| v.errors(REST_ERRORS)),
        submit_p95: raw.counters.histogram.interval_p95(&previous.histogram),
    }
}

pub(super) fn stream_status(series: &Series) -> Option<super::UserStreamStatus> {
    use super::UserStreamStatus::*;
    if series.0.is_empty() {
        return None;
    }
    let connected = series.0.values().filter(|v| **v == 1.0).count();
    Some(if connected == series.0.len() {
        Connected
    } else if connected == 0 {
        Disconnected
    } else {
        Partial
    })
}

pub(super) fn body_valid(text: &str) -> bool {
    text.len() <= MAX_METRICS_BODY
}
