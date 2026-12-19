//! One relay attempt can span several upload streams. Sum only h2 body
//! yields and received relay frames, even if the caller has already gone.
use super::Stats;
use crate::{upload::Block, wire::*};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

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
        self.traffic.snapshot()
    }
}

// Keep the public byte snapshot and relaxed counters in one field order.
macro_rules! counters {
    ($($field:ident),*) => {
        #[derive(Default)]
        pub(super) struct Counters {$( $field:AtomicU64, )*}
        impl Counters {
            fn snapshot(&self)->Traffic{
                Traffic {$( $field:self.$field.load(Relaxed), )*}
            }
            fn add(&self,t:&Traffic){
                $(self.$field.fetch_add(t.$field,Relaxed);)*
            }
        }
    };
}
counters!(
    attempts,
    request_bytes,
    raw_lit_bytes,
    lit_bytes,
    copy_bytes,
    ask_bytes,
    up_control_bytes,
    base_bytes,
    response_bytes,
    down_control_bytes,
    resend_bytes,
    before_full_bytes
);

/// Called once when the last metered producer releases the attempt.
pub type OnFinish = Box<dyn FnOnce(Traffic) + Send + Sync>;

// The h2 body and the cancellation channel can outlive drive(). Publish
// once, after the last producer has yielded or dropped its pending bytes.
pub(super) struct Meter {
    pub size: usize,
    pub limits: super::Limits,
    outcomes: Arc<super::status::Outcomes>,
    totals: Arc<Counters>,
    on_finish: Option<OnFinish>,
    attempt: Counters,
}

impl Meter {
    pub fn new(
        stats: &Stats,
        size: usize,
        on_finish: Option<OnFinish>,
        limits: super::Limits,
    ) -> Arc<Self> {
        Arc::new(Self {
            size,
            limits,
            outcomes: stats.outcomes.clone(),
            on_finish,
            totals: stats.traffic.clone(),
            attempt: Counters::default(),
        })
    }

    pub fn download(&self, tag: u8, n: usize) {
        let t = &self.attempt;
        let n = n as u64;
        match tag {
            BASE => &t.base_bytes,
            HEADERS | EVENT | CLOSE => &t.response_bytes,
            _ => &t.down_control_bytes,
        }
        .fetch_add(n, Relaxed);
    }

    pub fn full(&self) {
        let t = &self.attempt;
        t.before_full_bytes
            .store(t.snapshot().uplink_bytes(), Relaxed);
    }
}

impl Drop for Meter {
    fn drop(&mut self) {
        let mut t = self.attempt.snapshot();
        self.outcomes.uplink.observe(t.uplink_bytes());
        t.attempts = 1;
        t.request_bytes = self.size as u64;
        if let Some(report) = self.on_finish.take() {
            report(t);
        }
        self.totals.add(&t);
    }
}

#[derive(Clone)]
pub(super) struct StreamMeter {
    pub meter: Arc<Meter>,
    pub resend: bool,
}

impl StreamMeter {
    pub fn control(&self, n: usize, ask: bool) {
        let t = &self.meter.attempt;
        if ask {
            t.ask_bytes.fetch_add(n as u64, Relaxed);
        } else {
            t.up_control_bytes.fetch_add(n as u64, Relaxed);
        }
        if self.resend {
            t.resend_bytes.fetch_add(n as u64, Relaxed);
        }
    }

    pub fn block(&self, b: &Block) {
        let t = &self.meter.attempt;
        t.raw_lit_bytes.fetch_add(u64::from(b.raw), Relaxed);
        t.copy_bytes.fetch_add(u64::from(b.copy), Relaxed);
        t.up_control_bytes.fetch_add(u64::from(b.end), Relaxed);
        t.lit_bytes
            .fetch_add(b.bytes.len() as u64 - u64::from(b.copy + b.end), Relaxed);
        if self.resend {
            t.resend_bytes.fetch_add(b.bytes.len() as u64, Relaxed);
        }
    }
}
