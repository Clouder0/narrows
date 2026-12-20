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

impl Histogram {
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
        let scale = |n: u64| if seconds { n as f64 / 1e6 } else { n as f64 };
        let mut count = 0;
        for (i, bin) in h.bins.iter().enumerate() {
            count += bin.load(Relaxed);
            let le = h
                .bounds
                .get(i)
                .map_or_else(|| "+Inf".into(), |&n| scale(n).to_string());
            writeln!(self.text, "{name}_bucket{{le=\"{le}\"}} {count}").unwrap();
        }
        writeln!(
            self.text,
            "{name}_sum {}\n{name}_count {count}",
            scale(h.sum.load(Relaxed))
        )
        .unwrap();
    }
}

#[cfg(test)]
mod tests;
