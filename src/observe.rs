//! Read-only snapshots and Prometheus text. Formatting happens only during a scrape.
use serde_json::{Value, json};
use std::{
    fmt::{Display, Write},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

/// Fixed buckets. Store disjoint counts and accumulate once per scrape.
pub struct Histogram {
    bounds: &'static [u64; 12],
    bins: [AtomicU64; 13],
    sum: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self::latency()
    }
}

impl Histogram {
    pub(crate) fn interval(&self, start: tokio::time::Instant, end: tokio::time::Instant) {
        self.observe(end.duration_since(start).as_micros() as u64);
    }

    /// Microseconds on the hot path, seconds in Prometheus.
    pub fn latency() -> Self {
        Self::new(&[
            100, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000, 250000, 1000000, 10000000,
        ])
    }
    /// Uplink frame bytes per attempt.
    pub fn bytes() -> Self {
        Self::new(&[
            128, 512, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864,
            268435456,
        ])
    }
    fn new(bounds: &'static [u64; 12]) -> Self {
        Self {
            bounds,
            bins: Default::default(),
            sum: AtomicU64::new(0),
        }
    }
    /// Add one sample.
    pub fn observe(&self, value: u64) {
        self.bins[self.bounds.partition_point(|&v| v < value)].fetch_add(1, Relaxed);
        self.sum.fetch_add(value, Relaxed);
    }
    // Disjoint bins and sum for the existing worker stats IPC.
    pub(crate) fn snapshot(&self) -> [u64; 14] {
        std::array::from_fn(|i| self.bins.get(i).unwrap_or(&self.sum).load(Relaxed))
    }
    pub(crate) fn merge(&self, old: &[u64; 14], new: &[u64; 14]) {
        for (i, counter) in self.bins.iter().chain([&self.sum]).enumerate() {
            counter.fetch_add(new[i].saturating_sub(old[i]), Relaxed);
        }
    }
    /// Samples so far.
    #[cfg(test)]
    pub fn count(&self) -> u64 {
        self.bins.iter().map(|b| b.load(Relaxed)).sum()
    }
}

/// Snapshot of one role, containing only aggregate and fixed-category data.
pub struct Report {
    role: &'static str,
    /// Whether this role can currently forward.
    pub ready: bool,
    /// JSON object with live role-specific details.
    pub status: Value,
    /// Prometheus exposition.
    pub text: String,
}

impl Report {
    /// Start an empty snapshot.
    pub fn new(role: &'static str, ready: bool) -> Self {
        Self {
            role,
            ready,
            status: json!({"ready":ready,"budgets":{}}),
            text: String::new(),
        }
    }
    fn declare(&mut self, name: &str, kind: &str) -> String {
        let name = format!("narrows_{}_{name}", self.role);
        writeln!(self.text, "# TYPE {name} {kind}").unwrap();
        name
    }
    /// Record an instantaneous observation.
    pub fn gauge(&mut self, name: &str, v: impl Display) {
        let name = self.declare(name, "gauge");
        writeln!(self.text, "{name} {v}").unwrap();
    }
    /// Record a monotone total.
    pub fn counter(&mut self, name: &str, v: u64) {
        let name = self.declare(name, "counter");
        writeln!(self.text, "{name} {v}").unwrap();
    }
    /// Record the complete finite set of labels, including zeros.
    pub fn series<const N: usize>(
        &mut self,
        name: &str,
        kind: &str,
        label: &str,
        keys: [&'static str; N],
        values: [u64; N],
    ) {
        let name = self.declare(name, kind);
        for (key, v) in keys.into_iter().zip(values) {
            writeln!(self.text, "{name}{{{label}=\"{key}\"}} {v}").unwrap();
        }
    }
    /// Record a counter family over `(outcome, reason)` pairs, zeros included.
    pub(crate) fn reasons(
        &mut self,
        name: &str,
        pairs: impl IntoIterator<Item = (crate::reason::Outcome, &'static str, u64)>,
    ) {
        self.pairs(
            name,
            ["outcome", "reason"],
            pairs.into_iter().map(|(o, r, v)| ([o.as_str(), r], v)),
        );
    }
    /// Record a counter family over the complete set of two-label values.
    pub(crate) fn pairs(
        &mut self,
        name: &str,
        labels: [&str; 2],
        values: impl IntoIterator<Item = ([&'static str; 2], u64)>,
    ) {
        let name = self.declare(name, "counter");
        for ([a, b], v) in values {
            writeln!(
                self.text,
                "{name}{{{}=\"{a}\",{}=\"{b}\"}} {v}",
                labels[0], labels[1]
            )
            .unwrap();
        }
    }
    /// Publish a pool in both representations.
    pub fn budget(&mut self, pool: &str, used: usize, limit: usize) {
        self.status["budgets"][pool] = json!({"used_bytes":used,"limit_bytes":limit});
        self.gauge(&format!("{pool}_used_bytes"), used);
        self.gauge(&format!("{pool}_limit_bytes"), limit);
    }
    /// Publish a histogram, converting microseconds if appropriate.
    pub fn histogram(&mut self, name: &str, h: &Histogram) {
        let seconds = name.ends_with("_seconds");
        let name = self.declare(name, "histogram");
        self.samples(&name, "", h, seconds);
    }
    pub(crate) fn stages<'a>(
        &mut self,
        stages: impl IntoIterator<Item = (&'static str, Option<&'static str>, &'a Histogram)>,
    ) {
        let name = self.declare("stage_seconds", "histogram");
        for (stage, class, h) in stages {
            let mut labels = format!("stage=\"{stage}\"");
            if let Some(class) = class {
                write!(labels, ",class=\"{class}\"").unwrap();
            }
            self.samples(&name, &labels, h, true);
        }
    }
    fn samples(&mut self, name: &str, labels: &str, h: &Histogram, seconds: bool) {
        let (open, comma, close) = if labels.is_empty() {
            ("", "", "")
        } else {
            ("{", ",", "}")
        };
        let scale = |n: u64| if seconds { n as f64 / 1e6 } else { n as f64 };
        let mut count = 0;
        for (i, bin) in h.bins.iter().enumerate() {
            count += bin.load(Relaxed);
            let le = h
                .bounds
                .get(i)
                .map_or_else(|| "+Inf".into(), |&n| scale(n).to_string());
            writeln!(
                self.text,
                "{name}_bucket{{{labels}{comma}le=\"{le}\"}} {count}"
            )
            .unwrap();
        }
        writeln!(
            self.text,
            "{name}_sum{open}{labels}{close} {}\n{name}_count{open}{labels}{close} {count}",
            scale(h.sum.load(Relaxed))
        )
        .unwrap();
    }
}

#[cfg(test)]
mod tests;
