//! The failure reason registry (docs/design/observability.md §1.1). Each
//! reason is created only at its deciding site and fixes its outcome and
//! one-byte wire code. Reasons the relay decides locally join in a later
//! slice; this list holds the ones that cross a hop.
use crate::invalid;
use std::io;

/// What the caller may do after a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Capacity refusal before the last byte was released. Retry later or elsewhere.
    Full,
    /// Deterministic refusal. Do not retry.
    Refused,
    /// A peer or link was unavailable or lost. Retry elsewhere.
    Disconnect,
    /// The request may have reached the upstream, or a protocol failure.
    Error,
}

macro_rules! registry {
    ($($variant:ident = $code:literal, $name:literal, $outcome:ident;)*) => {
        /// A failure decided by the outer or the inner.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[repr(u8)]
        pub enum Reason {
            $(
                #[doc = $name]
                $variant = $code,
            )*
        }
        impl Reason {
            /// Every reason, in code order.
            #[cfg(test)]
            pub const ALL: &[Reason] = &[$(Reason::$variant),*];
            /// The metric label and log token.
            pub const fn as_str(self) -> &'static str {
                match self { $(Reason::$variant => $name,)* }
            }
            /// The only outcome this reason has.
            pub fn outcome(self) -> Outcome {
                match self { $(Reason::$variant => Outcome::$outcome,)* }
            }
            /// Decode a wire code. Peers run the same version, so an unknown
            /// code is a protocol error.
            pub fn from_code(code: u8) -> io::Result<Self> {
                match code {
                    $($code => Ok(Reason::$variant),)*
                    _ => Err(invalid("unknown failure reason code")),
                }
            }
        }
    };
}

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
}

impl Reason {
    /// The wire code.
    pub fn code(self) -> u8 {
        self as u8
    }
    /// Position in [`REFUSALS`], for a reason the outer sends in REFUSED.
    pub fn refusal(self) -> Option<usize> {
        REFUSALS.iter().position(|&r| r == self)
    }
}

/// Every reason the outer sends to a relay in REFUSED: its own capacity
/// decisions and the inner's, forwarded unchanged.
pub const REFUSALS: [Reason; 19] = [
    Reason::OuterControlQueue,
    Reason::OuterSmallBacklog,
    Reason::OuterLargeBacklog,
    Reason::OuterRoutes,
    Reason::OuterOpens,
    Reason::OuterDeadlineAdmit,
    Reason::OuterDeadlineExpired,
    Reason::OuterDownlink,
    Reason::OuterInnerLoad,
    Reason::OuterFirstFrame,
    Reason::InnerRecovering,
    Reason::InnerRoutes,
    Reason::InnerIpc,
    Reason::InnerStreams,
    Reason::InnerUploads,
    Reason::InnerReaders,
    Reason::InnerRebuildMemory,
    Reason::InnerReplies,
    Reason::InnerUpstreamStall,
];

/// Names of [`REFUSALS`], for metric labels.
pub const REFUSAL_NAMES: [&str; 19] = {
    let mut names = [""; 19];
    let mut i = 0;
    while i < 19 {
        names[i] = REFUSALS[i].as_str();
        i += 1;
    }
    names
};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn codes_round_trip_and_unknown_codes_are_errors() {
        let mut seen = std::collections::HashSet::new();
        for &reason in Reason::ALL {
            assert_eq!(Reason::from_code(reason.code()).unwrap(), reason);
            assert!(seen.insert(reason.as_str()), "{}", reason.as_str());
        }
        for (i, reason) in REFUSALS.iter().enumerate() {
            assert_eq!(
                (REFUSAL_NAMES[i], reason.refusal()),
                (reason.as_str(), Some(i))
            );
            assert!(
                matches!(reason.outcome(), Outcome::Full),
                "{}",
                reason.as_str()
            );
        }
        let known: Vec<u8> = Reason::ALL.iter().map(|r| r.code()).collect();
        for code in 0..=255u8 {
            assert_eq!(
                Reason::from_code(code).is_ok(),
                known.contains(&code),
                "{code:#x}"
            );
        }
    }
}
