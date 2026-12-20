//! Worker snapshots are local IPC controls. Sum deltas per socket and retain gauges
//! only for the current generation. Neither JSON nor store metadata crosses the WAN.
use super::*;
use crate::{
    observe::{Histogram, Report},
    store::Usage,
};
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

// The worker and its parent share the host monotonic clock. Only local
// IPC carries these timestamps. Tests use Tokio's paused clock instead.
#[cfg(not(test))]
pub(super) fn micros() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    (t.tv_sec as u64) * 1_000_000 + (t.tv_nsec as u64) / 1000
}

#[cfg(test)]
pub(super) fn micros() -> u64 {
    static EPOCH: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = *EPOCH.get_or_init(std::time::Instant::now);
    tokio::time::Instant::now()
        .into_std()
        .duration_since(start)
        .as_micros() as u64
}

#[derive(Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Sample {
    pub store: Option<Usage>,
    pub uploads: usize,
    pub rebuild: usize,
    pub replies: usize,
    pub connect: [u64; 14],
    pub streams: usize,
    pub readers: usize,
    pub queued: usize,
    // Published, then store errors by op and kind.
    pub counts: [u64; 10],
}
impl Sample {
    pub fn capture(inner: &Inner, queue: &WaitingPool) -> Self {
        let store = &inner.store;
        let (rebuild, replies) = store.pool_usage();
        Self {
            store: store.usage(),
            uploads: inner.uploads.used(),
            rebuild,
            replies,
            connect: inner.upstream.connect.snapshot(),
            readers: super::READERS - inner.readers.available_permits(),
            streams: MAX_IN_FLIGHT - inner.streams.available_permits(),
            queued: queue.used(),
            counts: std::array::from_fn(|i| match i {
                0 => store.published.load(Relaxed),
                i => store.errors[(i - 1) / 3][(i - 1) % 3].load(Relaxed),
            }),
        }
    }

    pub fn encode(self) -> Bytes {
        serde_json::to_vec(&self)
            .expect("fixed numeric worker stats")
            .into()
    }
    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        serde_json::from_slice(bytes).map_err(|_| invalid("invalid worker stats"))
    }
}

#[derive(Default)]
pub(super) struct Counters {
    pub store: [AtomicU64; 10],
    pub connect: Histogram,
    pub rebuild: Histogram,
    pub upstream: Histogram,
    pub hold: Arc<Histogram>,
    pub unknown: Unknown,
    pub received: AtomicU64,
    pub sent: AtomicU64,
    // WAN lane dials that failed, by step: tcp, tls, version, protocol.
    pub connect_errors: [AtomicU64; 4],
    // Established WAN lanes that went offline.
    pub disconnects: AtomicU64,
    pub replies: [AtomicU64; 3],
    pub failures: crate::reason::Counts,
}
impl Counters {
    pub fn merge(&self, previous: &mut Sample, next: Sample) {
        for ((total, prev), value) in self.store.iter().zip(&mut previous.counts).zip(next.counts) {
            total.fetch_add(value.saturating_sub(*prev), Relaxed);
            *prev = value;
        }
        self.connect.merge(&previous.connect, &next.connect);
        previous.connect = next.connect;
    }
    pub fn record(&self, tag: u8, data: &[u8]) {
        let i = match (tag, data) {
            (BASE, _) => 0,
            (MISS, _) => 1,
            (CLOSE, [OK]) => 2,
            _ => return,
        };
        self.replies[i].fetch_add(1, Relaxed);
    }
}

#[derive(Default)]
pub(super) struct Live {
    pub worker: bool,
    pub sample: Sample,
    pub lanes: [bool; 2],
    pub queued: [usize; 2],
    pub ipc: usize,
    pub streams: usize,
}

impl Live {
    pub fn report(
        &self,
        c: &Counters,
        generation: u64,
        draining: bool,
        memory: crate::budget::InnerMemory,
    ) -> Report {
        let online = self.lanes.iter().any(|&v| v);
        let mut r = Report::new("inner", self.worker && online);
        let sample = self.sample;
        let usage = sample.store.unwrap_or_default();
        r.status["generations"] =
            json!({"current":generation,"ready":self.worker,"draining":draining});
        r.status["peers"] = json!({"outer":online});
        r.status["lanes"] = json!(self.lanes);
        r.status["store"] = json!({"segments":usage.segments,"entries":usage.entries});
        r.status["streams"] =
            json!({"active":self.streams,"limit":MAX_IN_FLIGHT,"worker":sample.streams});
        r.budget("store", usage.allocated, usage.capacity);
        r.stages([
            ("rebuild", None, &c.rebuild),
            ("connect", None, &c.connect),
            ("upstream", None, &c.upstream),
            ("hold", None, c.hold.as_ref()),
        ]);
        r.budget("rebuild", sample.rebuild, memory.work);
        r.budget("replies", sample.replies, memory.replies);
        r.budget("uploads", sample.uploads, memory.uploads);
        r.budget("downlink_queue", sample.queued, memory.down);
        r.budget("ipc", self.ipc, memory.ipc);
        r.budget(
            "lane_queues",
            self.queued.iter().sum(),
            self.lanes.iter().filter(|&&v| v).count() * memory.lane,
        );
        r.gauge("store_entries", usage.entries);
        r.gauge("store_segments", usage.segments);
        r.gauge("worker_ready", self.worker as u8);
        r.gauge("worker_generation", generation);
        r.gauge("draining_workers", draining as u8);
        r.gauge("worker_streams", sample.streams);
        r.gauge("readers", sample.readers);
        r.gauge("streams", self.streams);
        r.series(
            "lane_online",
            "gauge",
            "lane",
            ["0", "1"],
            self.lanes.map(|v| v as u64),
        );
        r.counter("stored_total", c.store[0].load(Relaxed));
        r.pairs(
            "store_errors_total",
            ["op", "kind"],
            crate::store::ERROR_OPS
                .iter()
                .enumerate()
                .flat_map(|(o, op)| {
                    crate::store::ERROR_KINDS
                        .iter()
                        .enumerate()
                        .map(move |(k, kind)| ([*op, *kind], c.store[1 + 3 * o + k].load(Relaxed)))
                }),
        );
        r.counter("unknown_frames_total", c.unknown.load(Relaxed));
        r.counter("uplink_bytes_total", c.received.load(Relaxed));
        r.counter("downlink_bytes_total", c.sent.load(Relaxed));
        r.series(
            "connect_errors_total",
            "counter",
            "step",
            ["tcp", "tls", "version", "protocol"],
            c.connect_errors.each_ref().map(|n| n.load(Relaxed)),
        );
        r.counter("disconnects_total", c.disconnects.load(Relaxed));
        r.reasons(
            "failures_total",
            c.failures
                .of(&[crate::reason::Hop::Inner])
                .map(|(r, n)| (r.outcome(), r.as_str(), n)),
        );
        r.series(
            "worker_replies_total",
            "counter",
            "outcome",
            ["base", "miss", "complete"],
            c.replies.each_ref().map(|n| n.load(Relaxed)),
        );
        r
    }
}

#[cfg(test)]
mod tests;
