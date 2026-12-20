//! Byte ownership and role limits. Immediate admission uses the caller's
//! snapshot ceiling. FIFO queues wait on a fixed ceiling for their lifetime.
use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

/// The requested bytes do not fit the current ceiling. The site that
/// takes the charge names the pool's reason (crate::reason).
#[derive(Debug)]
pub struct Full {
    /// The charge alone exceeds the pool's whole limit, so waiting cannot help.
    pub oversize: bool,
}

/// Shared byte credit, including charges held by older configuration snapshots.
#[derive(Clone, Default)]
pub struct Pool(Arc<AtomicUsize>);

impl Pool {
    /// Start a charge under the supplied snapshot's ceiling.
    pub fn take(&self, limit: usize, bytes: usize) -> Result<Charge, Full> {
        let mut charge = Charge {
            pool: self.clone(),
            bytes: 0,
        };
        charge.grow(limit, bytes)?;
        Ok(charge)
    }
    /// Live bytes across all snapshots.
    pub fn used(&self) -> usize {
        self.0.load(Relaxed)
    }
}

/// Return credit only after the last owner of the backing memory drops.
pub struct Charge {
    pool: Pool,
    bytes: usize,
}
impl Charge {
    /// Reserve before allocating, even for a body of unknown length.
    pub fn grow(&mut self, limit: usize, bytes: usize) -> Result<(), Full> {
        if bytes != 0 {
            let max = limit
                .checked_sub(self.bytes.saturating_add(bytes))
                .ok_or(Full { oversize: true })?
                + self.bytes;
            self.pool
                .0
                .try_update(Relaxed, Relaxed, |used| (used <= max).then(|| used + bytes))
                .map_err(|_| Full { oversize: false })?;
            self.bytes += bytes;
        }
        Ok(())
    }
    // Transfer a portion without releasing credit between owners.
    pub(crate) fn split(&mut self, bytes: usize) -> Self {
        self.bytes = self.bytes.checked_sub(bytes).expect("reservation exceeded");
        Self {
            pool: self.pool.clone(),
            bytes,
        }
    }

    // Release unused headroom after sizing a scan or completing a diff.
    pub(crate) fn shrink(&mut self, keep: usize) {
        let released = self.bytes.checked_sub(keep).expect("reservation exceeded");
        self.bytes = keep;
        if released != 0 {
            self.pool.0.fetch_sub(released, Relaxed);
        }
    }
    /// Current charge in bytes.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}
impl Drop for Charge {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.pool.0.fetch_sub(self.bytes, Relaxed);
        }
    }
}

// Keep the charge until the last clone or slice releases the backing data.
// The caller decides what to charge and when to take the permit.
pub(crate) fn held_bytes<D: AsRef<[u8]> + Send + 'static, G: Send + 'static>(
    data: D,
    guard: G,
) -> Bytes {
    struct Held<D, G> {
        data: D,
        _guard: G,
    }

    impl<D: AsRef<[u8]>, G> AsRef<[u8]> for Held<D, G> {
        fn as_ref(&self) -> &[u8] {
            self.data.as_ref()
        }
    }

    Bytes::from_owner(Held {
        data,
        _guard: guard,
    })
}

// Unlike admission, waiting must preserve Tokio's FIFO and cancellation
// semantics. The permit travels with the backing bytes in both cases.
#[derive(Clone)]
pub(crate) struct WaitingPool {
    limit: usize,
    credit: Arc<Semaphore>,
}

impl WaitingPool {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            credit: Arc::new(Semaphore::new(limit)),
        }
    }
    pub fn used(&self) -> usize {
        self.limit - self.credit.available_permits()
    }
    pub async fn wait(&self, bytes: usize) -> OwnedSemaphorePermit {
        // Queue items are bounded frames or batches. Even the smallest
        // configured queue must admit a maximum-size item.
        assert!(bytes <= self.limit);
        self.credit
            .clone()
            .acquire_many_owned(bytes.try_into().expect("bounded item"))
            .await
            .expect("private semaphore")
    }
}

// One active worker plus its bridge. A draining generation keeps its
// existing worker credits until its own responses finish.
#[derive(Clone, Copy)]
pub(crate) struct InnerMemory {
    pub work: usize,
    pub maintenance: usize,
    pub replies: usize,
    pub uploads: usize,
    pub down: usize,
    pub ipc: usize,
    pub lane: usize,
    pub control: usize,
}

impl InnerMemory {
    pub const DEFAULT: usize = 532 << 20;
    pub fn new(bytes: usize) -> std::io::Result<Self> {
        // The sequence mutex exclusively owns the fixed checkpoint area.
        // Never lend it to readers, even when all 32 slots are busy.
        // One share must fit a full BASE. Four shares must fit LOAD's u32.
        const MAINTENANCE: usize = 4 << 20;
        let unit = bytes.saturating_sub(MAINTENANCE) / 33;
        crate::ensure(
            (1 << 20..=u32::MAX as usize / 4).contains(&unit),
            "invalid worker.memory_bytes",
        )?;
        Ok(Self {
            work: 20 * unit,
            maintenance: MAINTENANCE,
            replies: unit,
            uploads: 2 * unit,
            down: 4 * unit,
            ipc: 2 * unit,
            lane: 2 * unit,
            control: unit / 16,
        })
    }
}

#[cfg(any(test, fuzzing))]
impl Default for InnerMemory {
    fn default() -> Self {
        Self::new(Self::DEFAULT).unwrap()
    }
}

// Twenty-one shares for relay traffic. Three remain for WAN decoders
// (including reconnects) and slack. Even the smallest budget admits two
// full WAN histories and a maximum BASE packing batch.
#[derive(Clone, Copy)]
pub(crate) struct OuterMemory {
    pub connections: usize,
    pub parsers: usize,
    pub opens: usize,
    pub packed: usize,
    pub queue: usize,
    pub control: usize,
    pub wan: usize,
}

impl OuterMemory {
    pub fn new(bytes: usize) -> Self {
        let unit = bytes / 24;
        let decoder = crate::transport::DECODER_BYTES;
        Self {
            connections: 14 * unit,
            parsers: 2 * unit,
            opens: unit,
            packed: 2 * unit,
            queue: 2 * unit,
            control: unit / 8,
            wan: (2 * unit).clamp(2 * decoder, 4 * decoder),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct RelayMemory {
    pub inbound: usize,
    pub link: usize,
    pub links: usize,
    pub work: usize,
    pub metadata: usize,
    pub encoded: usize,
    pub responses: usize,
    pub hints: usize,
}
impl RelayMemory {
    pub fn new(memory: usize, relays: usize) -> std::io::Result<Self> {
        // At most a quarter for decoder connections, one eighth
        // for work and one eighth for upload/response queues and hints.
        // A decoder must fit the largest valid fragmented BASE and zstd
        // history even if the configured share would otherwise be smaller.
        let unit = memory / 128;
        let link = (memory / 4 / relays.max(1)).min(crate::transport::DECODER_BYTES);
        crate::ensure(
            relays > 0 && link >= crate::transport::DECODER_BYTES,
            "relay memory_bytes must allow 64 MiB per outer",
        )?;
        Ok(Self {
            inbound: memory / 4,
            link,
            links: relays * link,
            work: (memory / 8).min(128 << 20),
            encoded: (13 * unit).min(256 << 20),
            metadata: unit.min(64 << 20),
            responses: unit.min(64 << 20),
            hints: unit / relays,
        })
    }
}

/// One set of credits across all relays. A large upload may use the entire encode pool.
#[derive(Clone)]
pub struct Budget {
    pub(crate) links: Pool,
    pub(crate) work: Pool,
    pub(crate) metadata: Pool,
    pub(crate) encoded: Pool,
    pub(crate) responses: Pool,
    pub(crate) limits: RelayMemory,
}
impl Budget {
    /// Split a node budget in bytes across shared credit pools and per-relay hints.
    /// Create one budget per node and pass it to each relay.
    /// At least one outer and 64 MiB per outer are required.
    pub fn for_node(memory: usize, relays: usize) -> std::io::Result<Self> {
        Ok(Self {
            links: Pool::default(),
            work: Pool::default(),
            metadata: Pool::default(),
            encoded: Pool::default(),
            responses: Pool::default(),
            limits: RelayMemory::new(memory, relays)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn inner_memory_preserves_worker_and_maintenance_limits() {
        assert!(InnerMemory::new((37 << 20) - 1).is_err());
        assert!(InnerMemory::new(usize::MAX).is_err());
        for (mib, unit) in [(37, 1), (268, 8), (532, 16)] {
            let m = InnerMemory::new(mib << 20).unwrap();
            assert_eq!(m.maintenance, 4 << 20);
            assert_eq!(m.work, (20 * unit) << 20);
            assert_eq!(m.replies, unit << 20);
            assert_eq!(m.uploads, (2 * unit) << 20);
            assert_eq!(m.down, (4 * unit) << 20);
            assert_eq!(m.ipc, (2 * unit) << 20);
            assert_eq!(m.lane, (2 * unit) << 20);
            assert_eq!(m.control, unit << 16);
        }
        assert_eq!(InnerMemory::default().work, 320 << 20);
    }

    #[test]
    fn response_outlives_the_reader_without_reacquiring_credit() {
        let pool = Pool::default();
        let mut reader = pool.take(100, 100).unwrap();
        let response = reader.split(20);
        assert_eq!(
            (reader.bytes(), response.bytes(), pool.used()),
            (80, 20, 100)
        );
        assert!(pool.take(100, 1).is_err());
        drop(reader);
        assert_eq!(pool.used(), 20);
        drop(response);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn old_attempts_keep_their_limit_and_still_count_after_shrink() {
        let pool = Pool::default();
        let mut old = pool.take(100, 70).unwrap();
        assert!(pool.take(60, 1).is_err());
        old.grow(100, 30).unwrap();
        assert_eq!(pool.used(), 100);
        drop(old);
        assert!(pool.take(60, 60).is_ok());
    }
}
