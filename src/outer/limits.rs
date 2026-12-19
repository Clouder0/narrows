//! Configure admission and pacing limits. Queue state belongs to the outer scheduler.
use crate::{RATE, ensure, rate::MIN_RATE};
use std::io;
/// Policy shared by both WAN lanes. Validated by [`crate::OuterConfig::new`].
#[derive(Clone, Copy, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OuterLimits {
    /// Configured WAN cap, 125,000 to 1,250,000,000 bytes per second.
    pub rate_bytes_per_second: usize,
    /// Admission wait threshold in milliseconds, at most 1,000.
    pub max_wait_ms: u32,
    /// Minimum share for large uploads under contention, from 1 to 99 percent.
    pub large_share_percent: usize,
    /// Finish a cancelled upload if the remaining bytes fit this bound or the time bound.
    pub cancel_bytes: usize,
    /// Additional cancellation allowance at the paced rate, up to 120,000 milliseconds.
    pub cancel_ms: u32,
}
impl Default for OuterLimits {
    fn default() -> Self {
        Self {
            rate_bytes_per_second: RATE,
            max_wait_ms: 100,
            large_share_percent: 30,
            cancel_bytes: 1 << 20,
            cancel_ms: 1000,
        }
    }
}
impl OuterLimits {
    pub(crate) fn validate(&self) -> io::Result<()> {
        ensure(
            (MIN_RATE..=1_250_000_000).contains(&self.rate_bytes_per_second)
                && self.max_wait_ms <= 1000
                && (1..100).contains(&self.large_share_percent)
                && self.cancel_ms <= 120_000,
            "invalid outer rate, wait, share or cancellation limit",
        )
    }
}
