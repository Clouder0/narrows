//! Configure admission and pacing limits. Queue state belongs to the outer scheduler.
use crate::{RATE, ensure, rate::MIN_RATE};
use std::io;
/// Policy shared by both WAN lanes. Validated by [`crate::OuterConfig::new`].
/// Start from [`OuterLimits::default`] and set fields; later releases may add some.
#[derive(Clone, Copy, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
#[non_exhaustive]
pub struct OuterLimits {
    /// Total memory budget in bytes: 64 KiB for each place of the pool of
    /// connections that have not authenticated yet (half the open file
    /// limit, at most a quarter of this budget and 4096 places), the rest
    /// for transfers shared by all relay and WAN connections. At least the
    /// minimum the outer computes and names when it refuses. Restart to
    /// change it.
    /// The narrows binary derives it from the unit's memory limit.
    #[serde(skip)]
    pub memory_bytes: usize,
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
            memory_bytes: 1 << 30,
            rate_bytes_per_second: RATE,
            max_wait_ms: 100,
            large_share_percent: 30,
            cancel_bytes: 1 << 20,
            cancel_ms: 1000,
        }
    }
}
/// The transfer budget left after the handshake pool's reserve.
pub(crate) fn transfer(memory_bytes: usize) -> usize {
    let places = super::handshakes::places(memory_bytes);
    memory_bytes.saturating_sub(super::handshakes::reserve(places))
}

/// The smallest `memory_bytes` whose transfer budget holds
/// `OuterMemory::MIN`, in whole MiB, at this process's
/// open file limit. The transfer budget never shrinks as memory grows.
pub(crate) fn min_memory() -> usize {
    let min = crate::budget::OuterMemory::MIN;
    (min.div_ceil(1 << 20)..)
        .map(|mib| mib << 20)
        .find(|&bytes| transfer(bytes) >= min)
        .expect("a quarter at most goes to handshakes")
}

impl OuterLimits {
    /// Check the limits once before serving. Returns the handshake pool's
    /// places at this open file limit: the outer starts with this pool, so
    /// a limit raised later cannot shrink the transfer budget checked here.
    pub(crate) fn validate(&self) -> io::Result<usize> {
        let places = super::handshakes::places(self.memory_bytes);
        let transfer = self
            .memory_bytes
            .saturating_sub(super::handshakes::reserve(places));
        if !(transfer >= crate::budget::OuterMemory::MIN
            && self.memory_bytes <= tokio::sync::Semaphore::MAX_PERMITS)
        {
            let min = min_memory();
            return Err(io::Error::other(format!(
                "outer memory_bytes must be at least {min} ({} MiB): the handshake \
                 pool's reserve and two WAN decoders plus one relay connection",
                min >> 20
            )));
        }
        ensure(
            (MIN_RATE..=1_250_000_000).contains(&self.rate_bytes_per_second)
                && self.max_wait_ms <= 1000
                && (1..100).contains(&self.large_share_percent)
                && self.cancel_ms <= 120_000,
            "invalid outer rate, wait, share or cancellation limit",
        )?;
        Ok(places)
    }
}
