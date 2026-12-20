//! Capture scheduler state once. Build JSON and metrics after releasing the state lock.
use super::*;
use crate::observe::Report;
use serde_json::json;
use std::sync::atomic::Ordering::Relaxed;

impl Outer {
    pub(super) fn report_status(&self) -> Report {
        let s = self.state.lock().unwrap();
        let cap = s.settings.rate_bytes_per_second;
        let rate = s.rate(cap);
        let paced = s.paced(cap);
        let ready = s.available().is_some();
        let peers = s.connections.len();
        let active = s.routes.len();
        let pending = s.queue.pending();
        let failures: Vec<_> = s
            .failures
            .of(&[crate::reason::Hop::Outer, crate::reason::Hop::Inner])
            .map(|(r, n)| (r.outcome(), r.as_str(), n))
            .collect();
        let (up, down, disconnects, stalls) = (s.uplink, s.downlink, s.disconnects, s.stalls);
        let lanes = s.lanes.each_ref().map(|l| {
            l.as_ref().map(|l| {
                (
                    l.estimate.rate(),
                    l.backlog,
                    l.load.map(|at| at.elapsed().as_secs_f64()),
                    l.full,
                )
            })
        });
        drop(s);
        let mut r = Report::new("outer", ready);
        r.status["peers"] = json!({"relays":peers,"inner":lanes.iter().any(Option::is_some)});
        r.status["lanes"]=json!(lanes.map(|l|l.map(|(rate,backlog,age,full)|json!({"rate_bytes_per_second":rate,"backlog_bytes":backlog,"load_age_seconds":age,"full":full}))));
        r.status["rate_bytes_per_second"] = json!({"limit":cap,"estimate":rate,"paced":paced});
        r.status["streams"] = json!({"active":active,"limit":MAX_IN_FLIGHT});
        r.status["pending_bytes"] = json!({"small":pending[0],"large":pending[1]});
        r.budget("relay_queue", self.credit.used(), self.memory.queue);
        r.budget("wan", self.wan.used(), self.memory.wan);
        r.budget(
            "connections",
            self.connections.used(),
            self.memory.connections,
        );
        r.budget("opens", self.opens.used(), self.memory.opens);
        r.budget("parsers", self.parsers.used(), self.memory.parsers);
        r.budget("packed", self.packed.used(), self.memory.packed);
        r.gauge("relays", peers);
        r.gauge("streams", active);
        r.series(
            "lane_online",
            "gauge",
            "lane",
            ["0", "1"],
            lanes.map(|l| l.is_some() as u64),
        );
        r.series(
            "pending_bytes",
            "gauge",
            "class",
            ["small", "large"],
            pending.map(|v| v as u64),
        );
        r.gauge("rate_limit_bytes_per_second", cap);
        r.gauge("paced_bytes_per_second", paced);
        r.gauge("rate_estimate_bytes_per_second", rate);
        r.counter("lane_disconnects_total", disconnects);
        r.counter(
            "relay_handshake_errors_total",
            self.handshake_errors.load(Relaxed),
        );
        r.status["handshakes"] =
            json!({"pending":self.handshakes.pending(),"limit":self.handshakes.capacity});
        r.gauge("handshakes", self.handshakes.pending());
        r.gauge("handshakes_limit", self.handshakes.capacity);
        r.counter(
            "handshakes_evicted_total",
            self.handshakes.evicted.load(Relaxed),
        );
        r.counter("stalls_total", stalls);
        r.counter("uplink_bytes_total", up);
        r.counter("downlink_bytes_total", down);
        r.counter("unknown_frames_total", self.unknown.load(Relaxed));
        r.stages(
            ["small", "large"]
                .into_iter()
                .zip(&self.timing)
                .flat_map(|(class, t)| {
                    [
                        ("queue", Some(class), &t.queue),
                        ("drain", Some(class), &t.drain),
                        ("hold", Some(class), t.hold.as_ref()),
                    ]
                }),
        );
        r.reasons("failures_total", failures);
        r
    }
}
