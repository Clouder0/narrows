//! One relay attempt can span several upload streams. Sum only h2 body
//! yields and received relay frames, even if the caller has already gone.
use super::Stats;
use crate::{upload::Block, wire::*};
use std::sync::OnceLock;
use std::sync::{
    Arc,
    atomic::{
        AtomicU64,
        Ordering::{AcqRel, Acquire, Relaxed},
    },
};
use tokio::time::Instant;

/// Cumulative bytes on the relay hop, before shared downlink zstd.
/// LIT, COPY, ASK and other upload frames partition the upload. BASE,
/// response and other download frames partition the download. Resends
/// and bytes sent before FULL are subsets of the upload.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
#[non_exhaustive]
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

// One attempt has at most an ASK, a planned upload and one literal
// resend. The high bit is outside even their combined wire bounds.
const STOPPED: u64 = 1 << 63;

/// Live uplink bytes for one attempt, including base queries, resends and CANCEL.
/// Keep the counter in the caller's settlement record. Sum attempts only
/// after rounding any per-attempt transport overhead.
#[derive(Default)]
pub struct UplinkCounter {
    state: AtomicU64,
    stopped: tokio_util::sync::CancellationToken,
}

impl UplinkCounter {
    /// Bytes handed to h2 so far. After stop this is the final value.
    pub fn bytes(&self) -> u64 {
        self.state.load(Acquire) & !STOPPED
    }

    /// Forcibly end this attempt's uplink and return the final byte count.
    /// Synchronous and idempotent even if a producer is stuck behind h2
    /// flow control. Ordinary caller cancellation still permits a bounded tail.
    pub fn stop(&self) -> u64 {
        let previous = self.state.fetch_or(STOPPED, AcqRel);
        self.stopped.cancel();
        previous & !STOPPED
    }

    // The handoff and stop contend on the same word. Only a successful
    // update authorizes a yield. No await separates the two.
    fn publish(&self, bytes: usize) -> bool {
        self.state
            .try_update(AcqRel, Acquire, |n| {
                (n & STOPPED == 0).then(|| n + bytes as u64)
            })
            .is_ok()
    }
}

/// Single-use producer passed to [super::Relay::send_until].
pub struct Uplink {
    counter: Arc<UplinkCounter>,
    _owner: Arc<dyn Send + Sync>,
}

impl Uplink {
    /// Start a fresh attempt. The producer keeps the caller's settlement
    /// owner alive until normal completion, including any queued CANCEL.
    /// The counter itself does not retain the owner.
    pub fn new(owner: Arc<dyn Send + Sync>) -> (Self, Arc<UplinkCounter>) {
        let counter = Arc::<UplinkCounter>::default();
        (
            Self {
                counter: counter.clone(),
                _owner: owner,
            },
            counter,
        )
    }
}

pub(super) enum Reporting {
    Live(Uplink),
    Finish(OnFinish),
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

// The h2 body and the cancellation channel can outlive drive(). The
// standalone access log and aggregate stats still close at last drop.
pub(super) struct Meter {
    start: Instant,
    prepared: OnceLock<()>,
    pub size: usize,
    pub limits: super::Memory,
    outcomes: Arc<super::status::Outcomes>,
    totals: Arc<Counters>,
    reporting: Option<Reporting>,
    attempt: Counters,
    pub id: crate::reason::AttemptId,
    // The upload stream currently carrying the attempt, for its failure line.
    stream: AtomicU64,
    // The current upload has yielded its END: the upstream may have the
    // whole request from here on.
    ended: std::sync::atomic::AtomicBool,
}

impl Meter {
    pub fn new(
        stats: &Stats,
        size: usize,
        reporting: Option<Reporting>,
        limits: super::Memory,
        id: crate::reason::AttemptId,
        start: Instant,
    ) -> Arc<Self> {
        Arc::new(Self {
            start,
            prepared: OnceLock::new(),
            size,
            limits,
            outcomes: stats.outcomes.clone(),
            reporting,
            totals: stats.traffic.clone(),
            attempt: Counters::default(),
            id,
            stream: AtomicU64::new(0),
            ended: Default::default(),
        })
    }

    // A new upload of the attempt: only BASE or MISS start one, and both
    // prove the previous upload released nothing.
    pub fn at(&self, stream: u64) {
        self.stream.store(stream, Relaxed);
        self.ended.store(false, Relaxed);
    }

    pub fn ended(&self) -> bool {
        self.ended.load(Relaxed)
    }

    pub fn stream(&self) -> u64 {
        self.stream.load(Relaxed)
    }

    pub fn counter(&self) -> Option<&UplinkCounter> {
        match &self.reporting {
            Some(Reporting::Live(upload)) => Some(&upload.counter),
            _ => None,
        }
    }

    pub async fn stopped(&self) {
        match self.counter() {
            Some(counter) => counter.stopped.cancelled().await,
            None => std::future::pending().await,
        }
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
        if let Some(Reporting::Finish(report)) = self.reporting.take() {
            report(t);
        }
        self.totals.add(&t);
    }
}

// Per upload: a replan can have its own RESERVE and END.
#[derive(Default)]
pub(super) struct Timing {
    reserve: OnceLock<Instant>,
    end: OnceLock<Instant>,
    first_event: OnceLock<()>,
}

#[derive(Clone)]
pub(super) struct StreamMeter {
    pub meter: Arc<Meter>,
    pub resend: bool,
    pub timing: Arc<Timing>,
}

impl StreamMeter {
    pub fn first(&self, reserve: bool) {
        let now = Instant::now();
        if self.meter.prepared.set(()).is_ok() {
            self.meter.outcomes.prepare.interval(self.meter.start, now);
        }
        if reserve {
            let _ = self.timing.reserve.set(now);
        }
    }
    pub fn received(&self, tag: u8, arrival: Instant) {
        match tag {
            ADMIT => {
                if let Some(&start) = self.timing.reserve.get() {
                    self.meter.outcomes.admit.interval(start, arrival);
                }
            }
            EVENT if self.timing.first_event.get().is_none() => {
                let _ = self.timing.first_event.set(());
                if let Some(&start) = self.timing.end.get() {
                    self.meter.outcomes.remote.interval(start, arrival);
                }
            }
            _ => {}
        }
    }

    // A combined OPEN + BODY is one h2 yield, as is a borrowed raw
    // payload without its header. Never authorize parts of a yield.
    #[must_use]
    pub fn emit(&self, control: usize, ask: bool, block: Option<&Block>) -> bool {
        let bytes = control + block.map_or(0, |b| b.bytes.len());
        if self
            .meter
            .counter()
            .is_some_and(|counter| !counter.publish(bytes))
        {
            return false;
        }
        if control != 0 {
            self.control(control, ask);
        }
        if let Some(block) = block {
            self.block(block);
        }
        true
    }

    fn control(&self, n: usize, ask: bool) {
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

    fn block(&self, b: &Block) {
        if b.end != 0 {
            let _ = self.timing.end.set(Instant::now());
            self.meter.ended.store(true, Relaxed);
        }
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
