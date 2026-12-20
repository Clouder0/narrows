//! The failure reason registry (docs/design/observability.md §1.1). Each
//! reason is created only at its deciding site and fixes its outcome. A
//! reason the outer or inner decides has a one-byte wire code; the relay's
//! own reasons never cross a hop. This module also owns the attempt id,
//! the `failures_total` counters and the rate-limited failure line.
use crate::invalid;
use std::{
    io,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

/// What the caller may do after an attempt ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// The body reached a valid CLOSE or the declared length.
    Complete,
    /// Capacity refusal before the last byte was released. Retry later or elsewhere.
    Full,
    /// Deterministic refusal: policy, limits or an oversized charge. Do not retry.
    Refused,
    /// A peer or link was unavailable or lost. Retry elsewhere.
    Disconnect,
    /// The request may have reached the upstream, or a protocol, decode or
    /// verification failure. Do not retry blindly.
    Error,
    /// The caller dropped or stopped the attempt.
    Cancelled,
}

impl Outcome {
    /// The metric label and log token.
    pub const fn as_str(self) -> &'static str {
        match self {
            Outcome::Complete => "complete",
            Outcome::Full => "full",
            Outcome::Refused => "refused",
            Outcome::Disconnect => "disconnect",
            Outcome::Error => "error",
            Outcome::Cancelled => "cancelled",
        }
    }
}

/// The hop whose site decides a reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hop {
    Relay,
    Outer,
    Inner,
}

macro_rules! registry {
    ($($variant:ident = $code:literal, $name:literal, $outcome:ident;)*) => {
        /// Why an attempt or upload failed, named at the site that decided it.
        /// Later releases add reasons: classify an unknown one by
        /// [`Reason::outcome`].
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[repr(u8)]
        #[non_exhaustive]
        pub enum Reason {
            $(
                #[doc = $name]
                $variant = $code,
            )*
        }
        impl Reason {
            /// Every reason, in code order.
            pub(crate) const ALL: &[Reason] = &[$(Reason::$variant),*];
            /// The metric label and log token.
            pub const fn as_str(self) -> &'static str {
                match self { $(Reason::$variant => $name,)* }
            }
            /// The only outcome this reason has.
            pub const fn outcome(self) -> Outcome {
                match self { $(Reason::$variant => Outcome::$outcome,)* }
            }
            fn from_byte(code: u8) -> Option<Self> {
                match code {
                    $($code => Some(Reason::$variant),)*
                    _ => None,
                }
            }
        }
    };
}

// Wire codes 0x10–0x3f cross a hop. Relay reasons (0x40 and up) are a
// local numbering only; from_code rejects them.
registry! {
    OuterControlQueue = 0x10, "outer_control_queue", Full;
    OuterSmallBacklog = 0x11, "outer_small_backlog", Full;
    OuterLargeBacklog = 0x12, "outer_large_backlog", Full;
    OuterRoutes = 0x13, "outer_routes", Full;
    OuterOpens = 0x14, "outer_opens", Full;
    OuterDeadlineAdmit = 0x15, "outer_deadline_admit", Full;
    OuterDeadlineExpired = 0x16, "outer_deadline_expired", Full;
    OuterDownlink = 0x17, "outer_downlink", Full;
    OuterInnerLoad = 0x18, "outer_inner_load", Full;
    OuterOversize = 0x19, "outer_oversize", Refused;
    OuterNoLane = 0x1a, "outer_no_lane", Disconnect;
    OuterLaneLost = 0x1b, "outer_lane_lost", Disconnect;
    OuterFirstFrame = 0x1c, "outer_first_frame", Full;
    InnerRecovering = 0x20, "inner_recovering", Full;
    InnerRoutes = 0x21, "inner_routes", Full;
    InnerIpc = 0x22, "inner_ipc", Full;
    InnerStreams = 0x23, "inner_streams", Full;
    InnerUploads = 0x24, "inner_uploads", Full;
    InnerReaders = 0x26, "inner_readers", Full;
    InnerRebuildMemory = 0x27, "inner_rebuild_memory", Full;
    InnerReplies = 0x28, "inner_replies", Full;
    InnerUpstreamStall = 0x29, "inner_upstream_stall", Full;
    InnerOversize = 0x2a, "inner_oversize", Refused;
    InnerTarget = 0x2b, "inner_target", Refused;
    InnerUpstreamConnect = 0x2c, "inner_upstream_connect", Error;
    InnerUpstreamWrite = 0x2d, "inner_upstream_write", Error;
    InnerUpstreamRead = 0x2e, "inner_upstream_read", Error;
    InnerInternal = 0x2f, "inner_internal", Error;
    RelaySlots = 0x40, "relay_slots", Full;
    RelayWork = 0x41, "relay_work", Full;
    RelayMetadata = 0x42, "relay_metadata", Full;
    RelayEncoded = 0x43, "relay_encoded", Full;
    RelayResponses = 0x44, "relay_responses", Full;
    RelayOversize = 0x45, "relay_oversize", Refused;
    RelayMethod = 0x46, "relay_method", Refused;
    RelayBodyLimit = 0x47, "relay_body_limit", Refused;
    RelayNoOuter = 0x48, "relay_no_outer", Disconnect;
    RelayUnbound = 0x49, "relay_unbound", Disconnect;
    RelayLinkLost = 0x4a, "relay_link_lost", Disconnect;
    RelayStreamReset = 0x4b, "relay_stream_reset", Disconnect;
    RelayProtocol = 0x4c, "relay_protocol", Error;
    RelayDecode = 0x4d, "relay_decode", Error;
    RelayRestore = 0x4e, "relay_restore", Error;
    RelayResponsesLate = 0x4f, "relay_responses_late", Error;
    RelayVerify = 0x50, "relay_verify", Error;
    RelayInternal = 0x51, "relay_internal", Error;
    RelayAfterRelease = 0x52, "relay_after_release", Error;
    RelaySource = 0x53, "relay_source", Error;
}

impl Reason {
    /// The number of reasons.
    pub(crate) const COUNT: usize = Self::ALL.len();

    /// The wire code. Only outer and inner reasons are sent.
    pub(crate) fn code(self) -> u8 {
        debug_assert!(self.hop() != Hop::Relay, "{}", self.as_str());
        self as u8
    }

    /// Decode a wire code. Peers run the same version, so an unknown
    /// code, or one the relay decides locally, is a protocol error.
    pub(crate) fn from_code(code: u8) -> io::Result<Self> {
        Self::from_byte(code)
            .filter(|r| r.hop() != Hop::Relay)
            .ok_or_else(|| invalid("unknown failure reason code"))
    }

    pub(crate) fn hop(self) -> Hop {
        match self as u8 {
            0x10..0x20 => Hop::Outer,
            0x20..0x40 => Hop::Inner,
            _ => Hop::Relay,
        }
    }

    /// The pool's reason for a failed charge, or the hop's oversize reason
    /// when the charge alone exceeds the pool's whole limit.
    pub(crate) fn or_oversize(self, full: &crate::budget::Full) -> Self {
        match (full.oversize, self.hop()) {
            (false, _) => self,
            (true, Hop::Relay) => Reason::RelayOversize,
            (true, Hop::Outer) => Reason::OuterOversize,
            (true, Hop::Inner) => Reason::InnerOversize,
        }
    }

    fn index(self) -> usize {
        Self::ALL.iter().position(|&r| r == self).unwrap()
    }
}

/// Correlates one relay attempt across the relay, outer and inner logs:
/// 32 random bits per process start and a 32-bit counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AttemptId(pub(crate) u64);

impl AttemptId {
    #[cfg(not(test))]
    pub(crate) fn next() -> Self {
        use std::sync::atomic::AtomicU32;
        static PROCESS: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let high = *PROCESS.get_or_init(rand::random);
        Self(u64::from(high) << 32 | u64::from(COUNTER.fetch_add(1, Relaxed)))
    }

    // Unit tests share a process: one fixed high half and a counter per
    // test thread keep golden vectors byte-exact.
    #[cfg(test)]
    pub(crate) fn next() -> Self {
        thread_local!(static COUNTER: std::cell::Cell<u32> = const { std::cell::Cell::new(0) });
        let n = COUNTER.with(|c| c.replace(c.get() + 1));
        Self(0x6e61_7272 << 32 | u64::from(n))
    }
    /// The id as one integer.
    pub fn get(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for AttemptId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// One counter per reason, for `failures_total{outcome,reason}` and the
/// relay's `attempts_total`.
pub(crate) struct Counts([AtomicU64; Reason::COUNT]);

impl Default for Counts {
    fn default() -> Self {
        Self(std::array::from_fn(|_| AtomicU64::new(0)))
    }
}

impl Counts {
    pub fn add(&self, reason: Reason) {
        self.0[reason.index()].fetch_add(1, Relaxed);
    }
    pub fn get(&self, reason: Reason) -> u64 {
        self.0[reason.index()].load(Relaxed)
    }
    /// Reasons decided at any of `hops`, with their counts, zeros included.
    pub fn of<'a>(&'a self, hops: &'a [Hop]) -> impl Iterator<Item = (Reason, u64)> + 'a {
        Reason::ALL
            .iter()
            .filter(|r| hops.contains(&r.hop()))
            .map(|&r| (r, self.get(r)))
    }
}

/// The fields of one failure line (observability.md D13).
pub(crate) struct Failure<'a> {
    pub attempt: AttemptId,
    pub stream: u64,
    pub lane: Option<usize>,
    pub tenant: i64,
    pub reason: Reason,
    pub detail: &'a str,
}

/// At most `PER_SECOND` failure lines per process each second. The next
/// written line carries the number skipped since the last one (D14).
pub(crate) struct FailureLog {
    window: AtomicU64,
    written: AtomicU64,
    suppressed: AtomicU64,
}

pub(crate) const PER_SECOND: u64 = 20;

pub(crate) static FAILURES: FailureLog = FailureLog::new();

impl FailureLog {
    pub const fn new() -> Self {
        Self {
            window: AtomicU64::new(u64::MAX),
            written: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
        }
    }

    // Some(skipped) when this line may be written. The window is the
    // second of the monotonic process clock; a racing reset may let a
    // line or two more through, never fewer.
    fn admit(&self, second: u64) -> Option<u64> {
        if self.window.swap(second, Relaxed) != second {
            self.written.store(0, Relaxed);
        }
        if self.written.fetch_add(1, Relaxed) < PER_SECOND {
            Some(self.suppressed.swap(0, Relaxed))
        } else {
            self.suppressed.fetch_add(1, Relaxed);
            None
        }
    }

    pub fn write(&self, out: impl std::io::Write, f: &Failure) {
        static EPOCH: std::sync::OnceLock<tokio::time::Instant> = std::sync::OnceLock::new();
        let second = EPOCH
            .get_or_init(tokio::time::Instant::now)
            .elapsed()
            .as_secs();
        self.write_at(out, second, f);
    }

    fn write_at(&self, mut out: impl std::io::Write, second: u64, f: &Failure) {
        let Some(skipped) = self.admit(second) else {
            return;
        };
        let lane = f.lane.map_or("-".to_string(), |l| l.to_string());
        let suppressed = if skipped == 0 {
            String::new()
        } else {
            format!(" suppressed={skipped}")
        };
        let _ = writeln!(
            out,
            "narrows: failed attempt={} stream={} lane={lane} tenant={} outcome={} reason={} detail=\"{}\"{suppressed}",
            f.attempt,
            f.stream,
            f.tenant,
            f.reason.outcome().as_str(),
            f.reason.as_str(),
            f.detail.escape_debug(),
        );
    }
}

/// Write one failure line to stderr under the process-wide limit.
pub(crate) fn log_failure(f: &Failure) {
    FAILURES.write(std::io::stderr().lock(), f);
}

#[cfg(test)]
mod tests;
