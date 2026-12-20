//! The usage counter survives a reload. Each attempt keeps its own ceiling.
use super::Error;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

/// Shared byte credit, including charges held by older configuration snapshots.
#[derive(Clone, Default)]
pub struct Pool(Arc<AtomicUsize>);

impl Pool {
    /// Start a charge under the supplied snapshot's ceiling.
    pub fn take(&self, limit: usize, bytes: usize) -> Result<Charge, Error> {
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
    pub fn grow(&mut self, limit: usize, bytes: usize) -> Result<(), Error> {
        if bytes != 0 {
            let max = limit.checked_sub(bytes).ok_or(Error::Full)?;
            self.pool
                .0
                .try_update(Relaxed, Relaxed, |used| (used <= max).then(|| used + bytes))
                .map_err(|_| Error::Full)?;
            self.bytes += bytes;
        }
        Ok(())
    }
    // Release unused headroom after sizing a scan or completing a diff.
    pub(super) fn shrink(&mut self, keep: usize) {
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

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub link: usize,
    pub links: usize,
    pub work: usize,
    pub metadata: usize,
    pub encoded: usize,
    pub responses: usize,
    pub hints: usize,
}
impl Limits {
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
    pub(super) links: Pool,
    pub(super) work: Pool,
    pub(super) metadata: Pool,
    pub(super) encoded: Pool,
    pub(super) responses: Pool,
    pub(super) limits: Limits,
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
            limits: Limits::new(memory, relays)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
