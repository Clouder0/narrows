//! Track caller-visible completion separately from producer lifetime and protocol replies.
use super::*;
use crate::observe::{Histogram, Report};
use crate::reason::Hop;
use serde_json::json;

pub(super) struct Outcomes {
    pub(super) complete: AtomicU64,
    pub(super) cancelled: AtomicU64,
    pub(super) failures: crate::reason::Counts,
    pub prepare: Histogram,
    pub admit: Histogram,
    pub remote: Histogram,
    pub uplink: Histogram,
    first: Histogram,
    end: Histogram,
    added_first: Histogram,
    added_end: Histogram,
}
impl Default for Outcomes {
    fn default() -> Self {
        Self {
            complete: Default::default(),
            cancelled: Default::default(),
            failures: Default::default(),
            prepare: Default::default(),
            admit: Default::default(),
            remote: Default::default(),
            uplink: Histogram::bytes(),
            first: Histogram::latency(),
            end: Histogram::latency(),
            added_first: Histogram::latency(),
            added_end: Histogram::latency(),
        }
    }
}

pub(super) struct Completion {
    totals: Arc<Outcomes>,
    pub attempt: AttemptId,
    tenant: i64,
    // The request may have reached the upstream: END left or HEADERS came.
    pub released: bool,
    recorded: bool,
    pub start: Instant,
    pub ready: Instant,
    first: bool,
    remaining: Option<u64>,
    delivered: Option<Instant>,
}
impl Completion {
    pub fn new(totals: Arc<Outcomes>, attempt: AttemptId, tenant: i64) -> Self {
        let start = Instant::now();
        Self {
            totals,
            attempt,
            tenant,
            released: false,
            recorded: false,
            start,
            ready: start,
            first: false,
            remaining: None,
            delivered: None,
        }
    }
    // Count the attempt once. A protocol error observed before a drop wins.
    fn record(&mut self, outcome: Result<(), Option<Reason>>) -> bool {
        if std::mem::replace(&mut self.recorded, true) {
            return false;
        }
        match outcome {
            Ok(()) => &self.totals.complete,
            Err(None) => &self.totals.cancelled,
            Err(Some(reason)) => {
                self.totals.failures.add(reason);
                return true;
            }
        }
        .fetch_add(1, Relaxed);
        true
    }
    // Count and log a failure, returning the caller's error.
    pub fn error(&mut self, cause: Cause, stream: u64) -> Error {
        let cause = if self.released {
            cause.after_release()
        } else {
            cause
        };
        if self.record(Err(Some(cause.reason))) {
            crate::reason::log_failure(&crate::reason::Failure {
                attempt: self.attempt,
                stream,
                lane: None,
                tenant: self.tenant,
                reason: cause.reason,
                detail: cause.detail,
            });
        }
        Error {
            attempt: self.attempt,
            reason: Some(cause.reason),
            detail: cause.detail,
            stream,
        }
    }
    pub fn fail(&mut self, cause: Cause, stream: u64) -> Reply {
        Err(self.error(cause, stream))
    }
    pub fn cancel(&mut self) -> Reply {
        self.record(Err(None));
        Err(Error {
            attempt: self.attempt,
            reason: None,
            detail: "uplink stopped",
            stream: 0,
        })
    }
    // Hyper can stop polling on the final Content-Length byte, or never
    // poll at all for HEAD, 204 and 304. An early drop still counts as a
    // cancellation. A protocol error observed before drop always wins.
    pub fn head<B>(&mut self, head: bool, response: &http::Response<B>) {
        self.released = true;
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
        if !self.record(Ok(())) {
            return;
        }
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
            self.record(Err(None));
        }
    }
}

impl Outcomes {
    // Every valid (outcome, reason) pair of an attempt, zeros included.
    fn attempts(&self) -> Vec<(Outcome, &'static str, u64)> {
        let mut v = vec![(Outcome::Complete, "none", self.complete.load(Relaxed))];
        v.extend(
            self.failures
                .of(&[Hop::Relay, Hop::Outer, Hop::Inner])
                .map(|(r, n)| (r.outcome(), r.as_str(), n)),
        );
        v.push((Outcome::Cancelled, "none", self.cancelled.load(Relaxed)));
        v
    }
}

/// What an embedding gateway's heartbeat needs from one relay.
#[derive(Clone, Debug, serde::Serialize)]
#[non_exhaustive]
pub struct Snapshot {
    /// A live connection to the outer.
    pub connected: bool,
    /// The outer advertises a bound volume, so attempts are forwarded.
    pub forwarding: bool,
    /// Attempts by outcome and reason, zeros included.
    pub attempts: Vec<Attempts>,
    /// Bytes of all completed attempts.
    pub traffic: Traffic,
    /// Outer-wide stall notifications.
    pub outer_stalls: u64,
    /// Live hints evicted for space.
    pub hint_evictions: u64,
    /// READY replies for uploads using a named base.
    pub hits: u64,
    /// BASE replies that caused replanning.
    pub bases: u64,
    /// MISS replies, including a failed whole-body resend.
    pub misses: u64,
}

/// One `(outcome, reason)` count of [`Snapshot::attempts`].
#[derive(Clone, Debug, serde::Serialize)]
#[non_exhaustive]
pub struct Attempts {
    /// The outcome label.
    pub outcome: &'static str,
    /// The registry reason, or `none` for complete and cancelled.
    pub reason: &'static str,
    /// Attempts ended this way since start.
    pub count: u64,
}

impl Relay {
    fn connected(&self) -> bool {
        self.shared
            .live
            .borrow()
            .as_ref()
            .is_some_and(|c| !c.client.is_closed() && !c.stop.is_cancelled())
    }

    /// The counters a gateway heartbeat reports, including prior connections.
    pub fn snapshot(&self) -> Snapshot {
        let s = &self.shared;
        let connected = self.connected();
        Snapshot {
            connected,
            forwarding: connected && s.available.load(Relaxed),
            attempts: s
                .stats
                .outcomes
                .attempts()
                .into_iter()
                .map(|(o, reason, count)| Attempts {
                    outcome: o.as_str(),
                    reason,
                    count,
                })
                .collect(),
            traffic: s.stats.traffic(),
            outer_stalls: s.stats.outer_stalls.load(Relaxed),
            hint_evictions: s.stats.hint_evictions.load(Relaxed),
            hits: s.stats.hits.load(Relaxed),
            bases: s.stats.bases.load(Relaxed),
            misses: s.stats.misses.load(Relaxed),
        }
    }

    /// Snapshot live link, admission, traffic and completion statistics.
    pub fn report(&self) -> Report {
        let s = &self.shared;
        let connected = self.connected();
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
            ("stalls_total", stats.outer_stalls.load(Relaxed)),
            ("hint_evictions_total", stats.hint_evictions.load(Relaxed)),
            (
                "snapshot_errors_total",
                stats.snapshots_failed.load(Relaxed),
            ),
            ("unknown_frames_total", stats.unknown.load(Relaxed)),
            ("disconnects_total", stats.disconnects.load(Relaxed)),
        ] {
            r.counter(name, n);
        }
        r.series(
            "connect_errors_total",
            "counter",
            "step",
            ["tcp", "tls", "version", "protocol"],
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
        r.reasons("attempts_total", o.attempts());
        r.stages([
            ("prepare", None, &o.prepare),
            ("admit", None, &o.admit),
            ("remote", None, &o.remote),
        ]);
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
