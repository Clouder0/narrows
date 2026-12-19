//! One relay attempt can span several upload streams. Sum only h2 body
//! yields and received relay frames, even if the caller has already gone.
use super::Stats;
use crate::{upload::Block, wire::*};
use std::sync::{Arc, Mutex};

/// Cumulative bytes on the relay hop, before shared downlink zstd.
/// LIT, COPY, ASK and other upload frames partition the upload. BASE,
/// response and other download frames partition the download. Resends
/// and bytes sent before FULL are subsets of the upload.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct Traffic {
    /// Attempts whose last producer has finished.
    pub attempts: u64,
    /// Uncompressed bytes supplied by callers.
    pub request_bytes: u64,
    /// Bytes represented by LIT operations before compression.
    pub raw_lit_bytes: u64,
    /// Encoded LIT frame bytes.
    pub lit_bytes: u64,
    /// Encoded COPY frame bytes.
    pub copy_bytes: u64,
    /// OPEN bytes used to ask the inner for a base.
    pub ask_bytes: u64,
    /// Other upload bytes, including reservation and cancellation frames.
    pub up_control_bytes: u64,
    /// Bytes of BASE replies.
    pub base_bytes: u64,
    /// HEADERS, EVENT and CLOSE bytes including apportioned DELTAS framing.
    pub response_bytes: u64,
    /// Other received control bytes attributed to uploads.
    pub down_control_bytes: u64,
    /// Uplink bytes sent on a whole-body resend.
    pub resend_bytes: u64,
    /// Uplink bytes observed when a capacity failure was reported.
    pub before_full_bytes: u64,
}

/// One contribution per attempt, after its last upload/control producer.
pub trait Uplink: Send + Sync {
    /// Record the final relay-hop uplink byte count.
    fn add(&self, bytes: u64);
}

impl Traffic {
    /// Total relay-hop upload bytes, counting each frame once.
    pub fn uplink_bytes(&self) -> u64 {
        self.ask_bytes + self.lit_bytes + self.copy_bytes + self.up_control_bytes
    }
}

impl Stats {
    /// Snapshot the traffic of all completed attempts on this relay.
    pub fn traffic(&self) -> Traffic {
        *self.traffic.lock().unwrap()
    }
}

/// Called once when the last metered producer releases the attempt.
pub type OnFinish = Box<dyn FnOnce(Traffic) + Send + Sync>;

// The h2 body and the cancellation channel can outlive drive(). Publish
// once, after the last producer has yielded or dropped its pending bytes.
pub(super) struct Meter {
    pub size: usize,
    totals: Arc<Mutex<Traffic>>,
    on_finish: Option<OnFinish>,
    attempt: Mutex<Traffic>,
}

impl Meter {
    pub fn new(stats: &Stats, size: usize, on_finish: Option<OnFinish>) -> Arc<Self> {
        Arc::new(Self {
            size,
            on_finish,
            totals: stats.traffic.clone(),
            attempt: Mutex::default(),
        })
    }

    pub fn download(&self, tag: u8, n: usize) {
        let mut t = self.attempt.lock().unwrap();
        let n = n as u64;
        match tag {
            BASE => t.base_bytes += n,
            HEADERS | EVENT | CLOSE => t.response_bytes += n,
            _ => t.down_control_bytes += n,
        }
    }

    pub fn full(&self) {
        let mut t = self.attempt.lock().unwrap();
        t.before_full_bytes = t.uplink_bytes();
    }
}

impl Drop for Meter {
    fn drop(&mut self) {
        let t = self.attempt.get_mut().unwrap();
        t.attempts = 1;
        t.request_bytes = self.size as u64;
        if let Some(report) = self.on_finish.take() {
            report(*t);
        }
        let mut sum = self.totals.lock().unwrap();
        sum.attempts += t.attempts;
        sum.request_bytes += t.request_bytes;
        sum.raw_lit_bytes += t.raw_lit_bytes;
        sum.lit_bytes += t.lit_bytes;
        sum.copy_bytes += t.copy_bytes;
        sum.ask_bytes += t.ask_bytes;
        sum.up_control_bytes += t.up_control_bytes;
        sum.base_bytes += t.base_bytes;
        sum.response_bytes += t.response_bytes;
        sum.down_control_bytes += t.down_control_bytes;
        sum.resend_bytes += t.resend_bytes;
        sum.before_full_bytes += t.before_full_bytes;
    }
}

#[derive(Clone)]
pub(super) struct StreamMeter {
    pub meter: Arc<Meter>,
    pub resend: bool,
}

impl StreamMeter {
    pub fn control(&self, n: usize, ask: bool) {
        let mut t = self.meter.attempt.lock().unwrap();
        if ask {
            t.ask_bytes += n as u64;
        } else {
            t.up_control_bytes += n as u64;
        }
        if self.resend {
            t.resend_bytes += n as u64;
        }
    }

    pub fn block(&self, b: &Block) {
        let mut t = self.meter.attempt.lock().unwrap();
        t.raw_lit_bytes += u64::from(b.raw);
        t.copy_bytes += u64::from(b.copy);
        t.up_control_bytes += u64::from(b.end);
        t.lit_bytes += b.bytes.len() as u64 - u64::from(b.copy + b.end);
        if self.resend {
            t.resend_bytes += b.bytes.len() as u64;
        }
    }
}
