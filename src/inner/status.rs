//! Worker snapshots are local IPC controls. Sum deltas per socket and retain gauges
//! only for the current generation. Neither JSON nor store metadata crosses the WAN.
use super::*;
use crate::{observe::Report, store::Usage};
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Sample {
    pub store: Option<Usage>,
    pub uploads: usize,
    pub streams: usize,
    pub readers: usize,
    pub queued: usize,
    pub counts: [u64; 4],
}
impl Sample {
    pub fn capture(inner: &Inner, queue: &WaitingPool) -> Self {
        let store = &inner.store;
        Self {
            store: store.usage(),
            uploads: inner.uploads.used(),
            readers: 32 - inner.readers.available_permits(),
            streams: MAX_IN_FLIGHT - inner.streams.available_permits(),
            queued: queue.used(),
            counts: [
                &store.published,
                &store.publish_errors,
                &store.read_errors,
                &store.checkpoint_errors,
            ]
            .map(|n| n.load(Relaxed)),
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
    pub store: [AtomicU64; 4],
    pub unknown: Unknown,
    pub received: AtomicU64,
    pub sent: AtomicU64,
    pub failures: AtomicU64,
    pub replies: [AtomicU64; 5],
}
impl Counters {
    pub fn merge(&self, previous: &mut [u64; 4], next: Sample) {
        for ((total, prev), value) in self.store.iter().zip(previous).zip(next.counts) {
            total.fetch_add(value.saturating_sub(*prev), Relaxed);
            *prev = value;
        }
    }
    pub fn record(&self, tag: u8, data: &[u8]) {
        let i = match (tag, data) {
            (BASE, _) => 0,
            (MISS, _) => 1,
            (CLOSE, [OK]) => 2,
            (CLOSE, [code]) if *code != FAILED => 3,
            (CLOSE, _) => 4,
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
        r.series(
            "store_errors_total",
            "counter",
            "reason",
            ["publish", "read", "checkpoint"],
            [1, 2, 3].map(|i| c.store[i].load(Relaxed)),
        );
        r.counter("unknown_frames_total", c.unknown.load(Relaxed));
        r.counter("uplink_bytes_total", c.received.load(Relaxed));
        r.counter("downlink_bytes_total", c.sent.load(Relaxed));
        r.counter("lane_errors_total", c.failures.load(Relaxed));
        r.series(
            "worker_replies_total",
            "counter",
            "outcome",
            ["base", "miss", "complete", "full", "failed"],
            c.replies.each_ref().map(|n| n.load(Relaxed)),
        );
        r
    }
}

#[cfg(test)]
mod tests;
