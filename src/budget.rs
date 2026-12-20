//! Byte ownership and role limits. Immediate admission uses the caller's
//! snapshot ceiling. FIFO queues wait on a fixed ceiling for their lifetime.
use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use std::{collections::HashMap, sync::Mutex};

/// The requested bytes do not fit the current ceiling. The site that
/// takes the charge names the pool's reason (crate::reason).
#[derive(Debug)]
#[non_exhaustive]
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
    /// The smallest budget: maintenance and 33 shares of 1 MiB. The work
    /// pool then holds two rebuild workspaces, one large upload's.
    pub const MIN: usize = (4 << 20) + 33 * (1 << 20);
    pub fn new(bytes: usize) -> std::io::Result<Self> {
        // The sequence mutex exclusively owns the fixed checkpoint area.
        // Never lend it to readers, even when all 32 slots are busy.
        // One share must fit a full BASE. Four shares must fit LOAD's u32.
        const MAINTENANCE: usize = 4 << 20;
        // A share beyond LOAD's bound stays unused (about 33 GiB in all).
        let unit = (bytes.saturating_sub(MAINTENANCE) / 33).min(u32::MAX as usize / 4);
        if unit < 1 << 20 {
            return Err(std::io::Error::other(format!(
                "inner memory_bytes must be at least {} ({} MiB): store \
                 maintenance and 33 shares of 1 MiB",
                Self::MIN,
                Self::MIN >> 20
            )));
        }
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

// Of the transfer budget (memory_bytes less the handshake pool's reserve),
// twenty-one shares for relay traffic. Three remain for WAN decoders
// (including reconnects) and slack. Even the smallest budget admits two
// full WAN histories and a maximum BASE packing batch. Below 256 MiB the
// two decoders outgrow their shares; the relay shares split what they
// leave (T-480).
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
    /// The smallest transfer budget: two WAN decoders and a share of 1 MiB,
    /// so `connections` holds one relay connection at the largest
    /// `window_log` (6 MiB + 8 MiB) and every pool its largest item.
    pub const MIN: usize = 2 * crate::transport::DECODER_BYTES + 21 * (1 << 20);
    pub fn new(bytes: usize) -> Self {
        let decoder = crate::transport::DECODER_BYTES;
        let wan = (2 * (bytes / 24)).clamp(2 * decoder, 4 * decoder);
        let unit = (bytes / 24).min(bytes.saturating_sub(wan) / 21);
        Self {
            connections: 14 * unit,
            parsers: 2 * unit,
            opens: unit,
            packed: 2 * unit,
            queue: 2 * unit,
            control: unit / 8,
            wan,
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
    // Tenant shares of `encoded`.
    pub(crate) encoding: Room,
    // Tenant shares of `metadata`.
    pub(crate) describing: Room,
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
            encoding: Room::default(),
            describing: Room::default(),
            responses: Pool::default(),
            limits: RelayMemory::new(memory, relays)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // At 256 MiB and above the outer's split is the 24 shares it always
    // was; below, the two WAN decoders come first and the relay shares
    // split the rest, down to one relay connection at window_log 23.
    #[test]
    fn outer_memory_fits_its_transfer_budget() {
        let mib = 1 << 20;
        let m = OuterMemory::new(384 * mib);
        assert_eq!(
            [
                m.connections,
                m.wan,
                m.parsers,
                m.packed,
                m.queue,
                m.opens,
                m.control
            ],
            [
                224 * mib,
                32 * mib,
                32 * mib,
                32 * mib,
                32 * mib,
                16 * mib,
                2 * mib
            ]
        );
        assert_eq!(OuterMemory::new(768 * mib).wan, 64 * mib);
        assert_eq!(OuterMemory::MIN, 53 * mib);
        let mut last = 0;
        for t in (OuterMemory::MIN..=1024 * mib).step_by(mib) {
            let m = OuterMemory::new(t);
            let sum = m.connections + m.parsers + m.opens + m.packed + m.queue + m.wan;
            assert!(sum <= t, "{t}");
            assert!(m.wan >= 2 * crate::transport::DECODER_BYTES);
            assert!(m.connections >= 14 * mib && m.control >= 128 << 10, "{t}");
            assert!(m.connections >= last, "{t}");
            last = m.connections;
            if t >= 256 * mib {
                assert_eq!(m.opens, t / 24, "{t}");
            }
        }
    }

    #[test]
    fn inner_memory_preserves_worker_and_maintenance_limits() {
        assert!(InnerMemory::new((37 << 20) - 1).is_err());
        assert!(InnerMemory::new(InnerMemory::MIN).is_ok());
        // Beyond LOAD's bound the shares stop growing.
        let top = InnerMemory::new(usize::MAX).unwrap();
        assert_eq!(top.replies, u32::MAX as usize / 4);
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

    // The relay's encoded pool (uplink.md §8): a waiting tenant counts in the
    // share, so the holder cannot take freed credit back ahead of it.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_tenant_gets_its_share_of_a_room_before_the_holder() {
        let (room, pool) = (Room::default(), Pool::default());
        let first = room.try_take(&pool, 100, 1, 60).unwrap();
        assert!(room.try_take(&pool, 100, 2, 50).is_err());
        let waiter = tokio::spawn({
            let (room, pool) = (room.clone(), pool.clone());
            async move { room.take(&pool, 100, 2, 50).await }
        });
        while room.shares().waiting.is_empty() {
            tokio::task::yield_now().await;
        }
        // Room for 30 more, but tenant 1 already holds beyond half.
        assert!(room.try_take(&pool, 100, 1, 30).is_err());
        drop(first);
        let second = waiter.await.unwrap();
        assert_eq!(pool.used(), 50);
        assert!(room.try_take(&pool, 100, 1, 50).is_ok());
        drop(second);
        let shares = room.shares();
        assert!(shares.total == 0 && shares.tenants.is_empty() && shares.waiting.is_empty());
    }

    // T-434 step 2 review S2-B1: waiters whose share falls below a block.
    // Three tenants wait for 40 of 100 (share 33 each) after the holder
    // leaves; 400 tenants wait for 20 KiB blocks of a 64 MiB relay's pool
    // (share below a block). A tenant that holds nothing takes a block
    // whenever the total fits.
    async fn waiters_all_finish(limit: usize, tenants: i64, block: usize) {
        let (room, pool) = (Room::default(), Pool::default());
        let first = room.try_take(&pool, limit, 0, limit).unwrap();
        let mut tasks = vec![];
        for t in 1..=tenants {
            let (room, pool) = (room.clone(), pool.clone());
            tasks.push(tokio::spawn(async move {
                drop(room.take(&pool, limit, t, block).await)
            }));
        }
        while room.shares().waiting.len() < tenants as usize {
            tokio::task::yield_now().await;
        }
        drop(first);
        tokio::time::timeout(std::time::Duration::from_secs(600), async {
            for t in tasks {
                t.await.unwrap();
            }
        })
        .await
        .expect("waiters stalled with nothing held");
        let shares = room.shares();
        assert!(shares.total == 0 && shares.waiting.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn waiters_whose_share_is_below_a_block_still_finish() {
        waiters_all_finish(100, 3, 40).await;
        waiters_all_finish((64 << 20) * 13 / 128, 400, 20 << 10).await;
    }

    // A waiter that leaves wakes the others, whose shares just grew.
    #[tokio::test(start_paused = true)]
    async fn a_leaving_waiter_wakes_the_others() {
        let (room, pool) = (Room::default(), Pool::default());
        let first = room.try_take(&pool, 100, 1, 50).unwrap();
        let second = room.try_take(&pool, 100, 2, 20).unwrap();
        let spawn = |tenant, bytes| {
            let (room, pool) = (room.clone(), pool.clone());
            tokio::spawn(async move { room.take(&pool, 100, tenant, bytes).await })
        };
        // Tenant 3 waits: 40 more do not fit.
        let third = spawn(3, 40);
        while room.shares().waiting.is_empty() {
            tokio::task::yield_now().await;
        }
        // 20 more for tenant 2 fit, but not within a third.
        let more = spawn(2, 20);
        while room.shares().waiting.len() < 2 {
            tokio::task::yield_now().await;
        }
        third.abort();
        let held = tokio::time::timeout(std::time::Duration::from_secs(1), more)
            .await
            .expect("a waiter whose share grew stays asleep")
            .unwrap();
        drop((first, second, held));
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

/// Holdings of one scarce resource by tenant, under the share rule of
/// uplink.md §3: widened upload windows (T-410 review N3), the readers of
/// large uploads (T-430 review B2) and the relay's encoded and metadata pools.
#[derive(Default)]
pub(crate) struct Shares {
    pub(crate) total: usize,
    pub(crate) tenants: HashMap<i64, usize>,
    // Holders left without the resource and still running, by tenant.
    pub(crate) waiting: HashMap<i64, usize>,
}

impl Shares {
    // Admit if the total stays within the budget and the tenant's own
    // holding within an equal share of it among the tenants holding or
    // waiting, counting this one and `room` more. The budget is a hard
    // limit: windows beyond it would leave initial windows no credit, and
    // readers beyond it do not exist. A waiting tenant gets its share as
    // holdings end, and nobody beyond its share can take a freed one first.
    // A tenant refused a reader cannot wait (its unread relay body would
    // hold the relay connection's window), so readers leave `room` for one
    // tenant that has none yet instead.
    pub(crate) fn admit(&mut self, tenant: i64, extra: usize, budget: usize, room: usize) -> bool {
        let own = self.tenants.get(&tenant).copied().unwrap_or(0);
        let others = self
            .tenants
            .keys()
            .chain(
                self.waiting
                    .keys()
                    .filter(|t| !self.tenants.contains_key(t)),
            )
            .filter(|&&t| t != tenant)
            .count();
        let fits = self.total + extra <= budget && own + extra <= budget / (others + 1 + room);
        if fits {
            self.total += extra;
            *self.tenants.entry(tenant).or_default() += extra;
        }
        fits
    }
    fn release(&mut self, tenant: i64, extra: usize) {
        self.total -= extra;
        if let Some(own) = self.tenants.get_mut(&tenant) {
            *own -= extra;
            if *own == 0 {
                self.tenants.remove(&tenant);
            }
        }
    }
}

/// One tenant's place in a `Shares`: `extra` held, or waiting if None.
/// Dropping it releases the holding or ends the wait.
pub(crate) struct Share {
    shares: Arc<Mutex<Shares>>,
    tenant: i64,
    held: Option<usize>,
}

impl Share {
    pub(crate) fn admit(
        shares: &Arc<Mutex<Shares>>,
        tenant: i64,
        extra: usize,
        budget: usize,
        room: usize,
    ) -> Option<Self> {
        shares
            .lock()
            .unwrap()
            .admit(tenant, extra, budget, room)
            .then(|| Self {
                shares: shares.clone(),
                tenant,
                held: Some(extra),
            })
    }
    /// Admit a tenant that holds nothing whenever the total fits, whatever
    /// its share: with more tenants than the budget has units, a share
    /// could otherwise be below one unit and nobody would ever be admitted.
    pub(crate) fn first(
        shares: &Arc<Mutex<Shares>>,
        tenant: i64,
        extra: usize,
        budget: usize,
    ) -> Option<Self> {
        let mut s = shares.lock().unwrap();
        (!s.tenants.contains_key(&tenant) && s.total + extra <= budget).then(|| {
            s.total += extra;
            s.tenants.insert(tenant, extra);
            Self {
                shares: shares.clone(),
                tenant,
                held: Some(extra),
            }
        })
    }
    pub(crate) fn wait(shares: &Arc<Mutex<Shares>>, tenant: i64) -> Self {
        *shares.lock().unwrap().waiting.entry(tenant).or_default() += 1;
        Self {
            shares: shares.clone(),
            tenant,
            held: None,
        }
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        let mut shares = self.shares.lock().unwrap();
        match self.held {
            Some(extra) => shares.release(self.tenant, extra),
            None => {
                if let Some(n) = shares.waiting.get_mut(&self.tenant) {
                    *n -= 1;
                    if *n == 0 {
                        shares.waiting.remove(&self.tenant);
                    }
                }
            }
        }
    }
}

/// A pool whose holdings follow the share rule by tenant (uplink.md §8).
/// Waiters count in the share and wake as holdings end or waiters leave.
/// A tenant that holds nothing is admitted whenever the total fits.
#[derive(Clone, Default)]
pub(crate) struct Room {
    shares: Arc<Mutex<Shares>>,
    freed: Arc<tokio::sync::Notify>,
}

/// Bytes held in a `Room`'s pool and its tenant share, released on drop.
pub(crate) struct Held {
    _charge: Charge,
    _share: Share,
    // Last, so waiters wake after the bytes are back.
    _wake: Wake,
}

struct Wake(Arc<tokio::sync::Notify>);
impl Drop for Wake {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}

impl Room {
    /// Take `bytes` now, or refuse if the pool or the tenant's share is full.
    pub(crate) fn try_take(
        &self,
        pool: &Pool,
        limit: usize,
        tenant: i64,
        bytes: usize,
    ) -> Result<Held, Full> {
        let oversize = Full {
            oversize: bytes > limit,
        };
        let share = Share::admit(&self.shares, tenant, bytes, limit, 0)
            .or_else(|| Share::first(&self.shares, tenant, bytes, limit))
            .ok_or(oversize)?;
        Ok(Held {
            _charge: pool.take(limit, bytes)?,
            _share: share,
            _wake: Wake(self.freed.clone()),
        })
    }

    /// Wait until `bytes` fit, counting as a waiting tenant meanwhile.
    /// `bytes` must not exceed `limit`.
    pub(crate) async fn take(&self, pool: &Pool, limit: usize, tenant: i64, bytes: usize) -> Held {
        let mut waiting = None;
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if let Ok(held) = self.try_take(pool, limit, tenant, bytes) {
                return held;
            }
            // A waiter that leaves changes the others' shares: wake them.
            waiting.get_or_insert_with(|| {
                (Share::wait(&self.shares, tenant), Wake(self.freed.clone()))
            });
            freed.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn shares(&self) -> std::sync::MutexGuard<'_, Shares> {
        self.shares.lock().unwrap()
    }
}
