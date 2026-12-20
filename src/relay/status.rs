//! Track caller-visible completion separately from producer lifetime and protocol replies.
use super::*;
use crate::observe::{Histogram, Report};
use serde_json::json;

pub(super) struct Outcomes {
    counts: [AtomicU64; 4],
    pub uplink: Histogram,
    first: Histogram,
    end: Histogram,
    added_first: Histogram,
    added_end: Histogram,
}
impl Default for Outcomes {
    fn default() -> Self {
        Self {
            counts: Default::default(),
            uplink: Histogram::bytes(),
            first: Histogram::latency(),
            end: Histogram::latency(),
            added_first: Histogram::latency(),
            added_end: Histogram::latency(),
        }
    }
}

#[derive(Clone, Copy)]
enum Outcome {
    Complete,
    Full,
    Error,
    Cancelled,
}
pub(super) struct Completion {
    totals: Arc<Outcomes>,
    recorded: bool,
    start: Instant,
    pub ready: Instant,
    first: bool,
    remaining: Option<u64>,
    delivered: Option<Instant>,
}
impl Completion {
    pub fn new(totals: Arc<Outcomes>) -> Self {
        let start = Instant::now();
        Self {
            totals,
            recorded: false,
            start,
            ready: start,
            first: false,
            remaining: None,
            delivered: None,
        }
    }
    pub fn fail(&mut self, e: Error) -> Reply {
        self.record(if e == Error::Full {
            Outcome::Full
        } else {
            Outcome::Error
        });
        Err(e)
    }
    fn record(&mut self, outcome: Outcome) {
        if !self.recorded {
            self.totals.counts[outcome as usize].fetch_add(1, Relaxed);
            self.recorded = true;
        }
    }
    pub fn error(&mut self) {
        self.record(Outcome::Error);
    }
    // Hyper can stop polling on the final Content-Length byte, or never
    // poll at all for HEAD, 204 and 304. An early drop still counts as a
    // cancellation. A protocol error observed before drop always wins.
    pub fn head<B>(&mut self, head: bool, response: &http::Response<B>) {
        self.remaining = if head || matches!(response.status().as_u16(), 204 | 304) {
            Some(0)
        } else {
            response
                .headers()
                .get(http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok()?.parse().ok())
        };
        if self.remaining == Some(0) {
            self.delivered = Some(Instant::now());
        }
    }
    // Exclude the remote interval between upload acknowledgement and arrival
    // of the corresponding reply. This is an estimate, not a paired direct run.
    pub fn data(&mut self, arrival: Instant, n: usize) {
        if n == 0 {
            return;
        }
        self.remaining = self.remaining.and_then(|left| left.checked_sub(n as u64));
        self.delivered = (self.remaining == Some(0)).then_some(arrival);
        if !self.first {
            self.first = true;
            let elapsed = self.start.elapsed();
            self.totals.first.observe(elapsed.as_micros() as u64);
            self.totals.added_first.observe(
                elapsed
                    .saturating_sub(arrival.duration_since(self.ready))
                    .as_micros() as u64,
            );
        }
    }
    pub fn finish(&mut self, arrival: Instant) {
        if self.recorded {
            return;
        }
        self.record(Outcome::Complete);
        let elapsed = self.start.elapsed();
        self.totals.end.observe(elapsed.as_micros() as u64);
        self.totals.added_end.observe(
            elapsed
                .saturating_sub(arrival.duration_since(self.ready))
                .as_micros() as u64,
        );
    }
}
impl Drop for Completion {
    fn drop(&mut self) {
        if let Some(arrival) = self.delivered {
            self.finish(arrival);
        } else {
            self.record(Outcome::Cancelled);
        }
    }
}

impl Relay {
    /// Snapshot live link, admission, traffic and completion statistics.
    pub fn report(&self) -> Report {
        let s = &self.shared;
        let connected = s
            .live
            .borrow()
            .as_ref()
            .is_some_and(|c| !c.client.is_closed() && !c.stop.is_cancelled());
        let mut r = Report::new("relay", connected && s.available.load(Relaxed));
        let (used, limit, entries) = s.hints.lock().unwrap().usage();
        let active = MAX_IN_FLIGHT - s.slots.available_permits();
        r.status["peers"] = json!({"outer":connected,"forwarding":r.ready});
        r.status["attempts"] = json!({"active":active,"limit":MAX_IN_FLIGHT});
        r.gauge("outer_connected", connected as u8);
        r.gauge("active_attempts", active);
        r.gauge("hints", entries);
        r.budget("hints", used, limit);
        r.budget("links", s.budget.links.used(), self.limits.links);
        r.budget("work", s.budget.work.used(), self.limits.work);
        r.budget("metadata", s.budget.metadata.used(), self.limits.metadata);
        r.budget("encoded", s.budget.encoded.used(), self.limits.encoded);
        r.budget(
            "responses",
            s.budget.responses.used(),
            self.limits.responses,
        );
        let stats = &s.stats;
        let t = stats.traffic();
        for (name, n) in [
            ("uplink_bytes_total", t.uplink_bytes()),
            ("request_bytes_total", t.request_bytes),
            ("raw_lit_bytes_total", t.raw_lit_bytes),
            ("resend_bytes_total", t.resend_bytes),
            ("before_full_bytes_total", t.before_full_bytes),
            ("hits_total", stats.hits.load(Relaxed)),
            ("misses_total", stats.misses.load(Relaxed)),
            ("bases_total", stats.bases.load(Relaxed)),
            ("refusals_total", stats.full.load(Relaxed)),
            ("stalls_total", stats.outer_stalls.load(Relaxed)),
            ("hint_evictions_total", stats.hint_evictions.load(Relaxed)),
            (
                "snapshot_errors_total",
                stats.snapshots_failed.load(Relaxed),
            ),
            (
                "verification_errors_total",
                stats.verify_failed.load(Relaxed),
            ),
            ("unknown_frames_total", stats.unknown.load(Relaxed)),
            ("disconnects_total", stats.disconnects.load(Relaxed)),
        ] {
            r.counter(name, n);
        }
        r.gauge(
            "refusal_max_seconds",
            stats.max_full_us.load(Relaxed) as f64 / 1e6,
        );
        r.series(
            "connect_errors_total",
            "counter",
            "reason",
            ["tcp", "tls", "protocol"],
            stats.connect_errors.each_ref().map(|v| v.load(Relaxed)),
        );
        r.series(
            "uplink_frame_bytes_total",
            "counter",
            "kind",
            ["lit", "copy", "ask", "control"],
            [t.lit_bytes, t.copy_bytes, t.ask_bytes, t.up_control_bytes],
        );
        r.series(
            "downlink_frame_bytes_total",
            "counter",
            "kind",
            ["base", "response", "control"],
            [t.base_bytes, t.response_bytes, t.down_control_bytes],
        );
        let o = &stats.outcomes;
        r.series(
            "attempts_total",
            "counter",
            "outcome",
            ["complete", "full", "error", "cancelled"],
            o.counts.each_ref().map(|v| v.load(Relaxed)),
        );
        r.histogram("attempt_uplink_bytes", &o.uplink);
        r.histogram("first_byte_seconds", &o.first);
        r.histogram("end_seconds", &o.end);
        r.histogram("added_first_byte_seconds", &o.added_first);
        r.histogram("added_end_seconds", &o.added_end);
        r
    }
}

#[cfg(test)]
mod tests;
