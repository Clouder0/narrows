//! Own inbound streams, resource limits and cancellation. Reconstruction and upstream HTTP live in child modules.
pub(crate) mod bridge;
#[cfg(fuzzing)]
pub(crate) mod fuzz;
pub(crate) mod generation;
mod lane;
mod rebuild;
mod status;
mod upstream;
pub(crate) mod worker;
use crate::{
    budget::{Charge, Pool, WaitingPool},
    dedup::Base,
    ensure, invalid,
    queue::MAX_IN_FLIGHT,
    reason::Reason,
    store::Store,
    target::Target,
    wire::*,
};
use bytes::Bytes;
use rebuild::Rebuild;
use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use upstream::Upstream;

pub struct Inner {
    pub store: Store,
    pub ready: AtomicBool,
    pub writes: tokio_util::task::TaskTracker,
    allowed: Arc<HashSet<SocketAddr>>,
    upstream: Upstream,
    uploads: Pool,
    widened: Arc<Mutex<Shares>>,
    streams: Arc<Semaphore>,
    readers: Arc<Semaphore>,
    // Readers held by large uploads, by tenant.
    reading: Arc<Mutex<Shares>>,
}

// Blocking rebuild jobs. Store work credit bounds their scratch.
const READERS: usize = 32;
// Readers large uploads may hold. The rest stay for small uploads and BASE
// queries, which hold one for about a round trip.
const LARGE_READERS: usize = READERS - 4;

// Holdings of one scarce resource by tenant, under the share rule of
// uplink.md §3: widened upload windows (T-410 review N3) and the readers of
// large uploads (T-430 review B2).
#[derive(Default)]
struct Shares {
    total: usize,
    tenants: HashMap<i64, usize>,
    // Holders left without the resource and still running, by tenant.
    waiting: HashMap<i64, usize>,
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
    fn admit(&mut self, tenant: i64, extra: usize, budget: usize, room: usize) -> bool {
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

// One tenant's place in a `Shares`: `extra` held, or waiting if None.
// Dropping it releases the holding or ends the wait.
struct Share {
    shares: Arc<Mutex<Shares>>,
    tenant: i64,
    held: Option<usize>,
}

impl Share {
    fn admit(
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
    fn wait(shares: &Arc<Mutex<Shares>>, tenant: i64) -> Self {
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

// An upload's whole window, reserved from the upload credit when the
// worker accepts its OPEN. Its pieces take from the window, never from the
// shared credit, so a granted upload is never refused mid-transfer.
pub(super) struct Window {
    pub(super) size: usize,
    credit: Pool,
    _reserved: Charge,
    // A large upload's share of widened windows: widened, or waiting at
    // the initial window.
    _share: Option<Share>,
}

impl Inner {
    // Reserve a window for `open`. A large upload is widened to an eighth
    // of the upload credit when the share rule above allows it within half
    // the credit; the other half keeps initial windows for every tenant.
    fn window(&self, open: &Open) -> Result<Window, crate::budget::Full> {
        let limit = self.store.memory.uploads;
        let wide = (limit / 8).max(INITIAL_WINDOW);
        let large = open.size > DIRECT_UPLOAD && wide > INITIAL_WINDOW;
        if large
            && let Some(share) = Share::admit(
                &self.widened,
                open.tenant,
                wide - INITIAL_WINDOW,
                limit / 2,
                0,
            )
            && let Ok(reserved) = self.uploads.take(limit, wide)
        {
            return Ok(Window {
                size: wide,
                credit: Pool::default(),
                _reserved: reserved,
                _share: Some(share),
            });
        }
        let reserved = self.uploads.take(limit, INITIAL_WINDOW)?;
        Ok(Window {
            size: INITIAL_WINDOW,
            credit: Pool::default(),
            _reserved: reserved,
            _share: large.then(|| Share::wait(&self.widened, open.tenant)),
        })
    }

    // A reader for `open`. The readers of large uploads, held for their
    // whole WAN transfer, follow the share rule within LARGE_READERS,
    // leaving room for one more tenant: alone a tenant holds half of them.
    fn reader(&self, open: &Open) -> Option<(tokio::sync::OwnedSemaphorePermit, Option<Share>)> {
        let share = if open.size > DIRECT_UPLOAD && open.base != Base::Ask {
            Some(Share::admit(
                &self.reading,
                open.tenant,
                1,
                LARGE_READERS,
                1,
            )?)
        } else {
            None
        };
        let reader = self.readers.clone().try_acquire_owned().ok()?;
        Some((reader, share))
    }
}

impl Window {
    // One piece's cost, taken from this upload's window.
    fn take(&self, cost: usize) -> Result<Charge, crate::budget::Full> {
        self.credit.take(self.size, cost)
    }
}

impl Inner {
    #[cfg(test)]
    pub(crate) fn new(targets: Vec<SocketAddr>) -> Self {
        let inner = Self::with_store(targets, Store::default());
        inner.ready.store(true, Ordering::Release);
        inner
    }
    #[cfg(test)]
    pub(crate) fn for_vectors(dial: SocketAddr, store: Store) -> (Arc<Self>, Pool) {
        let mut inner = Self::with_store(vec!["127.0.0.1:8123".parse().unwrap()], store);
        inner.upstream.dial = Some(dial);
        inner.ready.store(true, Ordering::Release);
        let uploads = inner.uploads.clone();
        (Arc::new(inner), uploads)
    }

    #[cfg(test)]
    pub(crate) fn with_store(targets: Vec<SocketAddr>, store: Store) -> Self {
        Self::configured(targets, store, worker::write_timeout())
    }

    fn configured(targets: Vec<SocketAddr>, store: Store, write_ms: std::num::NonZeroU32) -> Self {
        Self {
            store,
            ready: AtomicBool::new(false),
            writes: tokio_util::task::TaskTracker::new(),
            // Reader slots limit blocking jobs. Store work credit bounds
            // their scratch and the segments still held by HTTP.
            readers: Arc::new(Semaphore::new(READERS)),
            reading: Default::default(),
            allowed: Arc::new(targets.into_iter().collect()),
            upstream: Upstream::new(write_ms),
            uploads: Pool::default(),
            widened: Default::default(),
            streams: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
        }
    }
}

struct Piece {
    end: bool,
    data: Bytes,
    _budget: Charge,
}
struct Upload {
    // The outer's upload window bounds the queued pieces; each holds part
    // of the window. The receive loop never waits for one upload.
    tx: mpsc::UnboundedSender<Piece>,
    stop: CancellationToken,
    window: Arc<Window>,
}

type Active = Arc<Mutex<HashMap<u64, CancellationToken>>>;
pub struct Receiver {
    allowed: Arc<HashSet<SocketAddr>>,
    upstream: Upstream,
    inner: Arc<Inner>,
    uploads: HashMap<u64, Upload>,
    active: Active,
    data_tx: mpsc::Sender<Frame>,
    control_tx: mpsc::Sender<Frame>,
    shutdown: CancellationToken,
    queued: WaitingPool,
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl Receiver {
    fn allows(&self, target: &Target) -> bool {
        // A configured IP allowlist never authorizes DNS names, even if
        // they happen to resolve to an allowed address.
        self.allowed.is_empty()
            || target
                .socket()
                .is_some_and(|addr| self.allowed.contains(&addr))
    }

    pub fn load_reports(
        &self,
        control_tx: mpsc::Sender<Frame>,
    ) -> impl Future<Output = ()> + Send + 'static {
        let inner = self.inner.clone();
        let queued = self.queued.clone();
        async move {
            let period = Duration::from_millis(100);
            let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let readers = READERS - inner.readers.available_permits();
                // Keep the scheduler's v1 pressure weight per reader.
                let used = inner.uploads.used() + readers * (5 << 20);
                let mut payload = Vec::with_capacity(12);
                for n in [queued.used(), used, readers] {
                    payload.extend_from_slice(&(n as u32).to_le_bytes());
                }
                if control_tx
                    .send(Frame(LOAD, 0, payload.into()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    }

    pub fn new(
        inner: Arc<Inner>,
        data_tx: mpsc::Sender<Frame>,
        control_tx: mpsc::Sender<Frame>,
    ) -> Self {
        Self {
            allowed: inner.allowed.clone(),
            upstream: inner.upstream.clone(),
            queued: WaitingPool::new(inner.store.memory.down),
            inner,
            control_tx,
            data_tx,
            uploads: HashMap::new(),
            active: Active::default(),
            shutdown: CancellationToken::new(),
        }
    }

    // END removes the upload from this map before commit or response
    // streaming. Never cancel a request whose last byte could be released.
    pub fn abort_uploads(&mut self) {
        for (_, upload) in self.uploads.drain() {
            upload.stop.cancel();
        }
    }

    pub async fn receive(&mut self, Frame(tag, id, data): Frame) -> io::Result<()> {
        match tag {
            OPEN => {
                if !self.inner.ready.load(Ordering::Acquire) {
                    return self.close(id, Reason::InnerRecovering).await;
                }
                let open = Open::decode(&data)?;
                ensure(
                    id != 0 && !self.uploads.contains_key(&id),
                    "zero or duplicate OPEN stream id",
                )?;
                // The bridge writes the failure line for inner_target.
                if !self.allows(&open.target) {
                    return self.close(id, Reason::InnerTarget).await;
                }
                let Ok(slot) = self.inner.streams.clone().try_acquire_owned() else {
                    return self.close(id, Reason::InnerStreams).await;
                };
                let header = match self
                    .inner
                    .uploads
                    .take(self.inner.store.memory.uploads, data.len() + 1024)
                {
                    Ok(header) => header,
                    Err(full) => {
                        return self
                            .close(id, Reason::InnerUploads.or_oversize(&full))
                            .await;
                    }
                };
                let window = match self.inner.window(&open) {
                    Ok(window) => Arc::new(window),
                    Err(full) => {
                        return self
                            .close(id, Reason::InnerUploads.or_oversize(&full))
                            .await;
                    }
                };
                let stop = self.shutdown.child_token();
                let active = self.active.clone();
                ensure(
                    active.lock().unwrap().insert(id, stop.clone()).is_none(),
                    "OPEN stream already active",
                )?;
                let (tx, rx) = mpsc::unbounded_channel();
                if !matches!(open.base, Base::Ask) {
                    self.uploads.retain(|_, u| !u.tx.is_closed());
                    self.uploads.insert(
                        id,
                        Upload {
                            tx,
                            stop: stop.clone(),
                            window: window.clone(),
                        },
                    );
                }
                if window.size > INITIAL_WINDOW {
                    let more = ((window.size - INITIAL_WINDOW) as u32).to_le_bytes();
                    self.control_tx
                        .send(Frame(GRANT, id, more.to_vec().into()))
                        .await
                        .map_err(|_| invalid("GRANT channel closed"))?;
                }
                let writing = self.inner.writes.token();
                let rebuild = Rebuild {
                    upstream: self.upstream.clone(),
                    inner: self.inner.clone(),
                    open,
                    id,
                    stop,
                    rx,
                    output: self.data_tx.clone(),
                    queued: self.queued.clone(),
                    control: self.control_tx.clone(),
                    window,
                };
                tokio::spawn(async move {
                    let _slot = slot;

                    let _cleanup = scopeguard::guard(active, |m| {
                        m.lock().unwrap().remove(&id);
                    });
                    rebuild.run(header, writing).await;
                });
            }
            BODY | END => {
                let Some(upload) = self.uploads.get(&id) else {
                    return Ok(());
                };
                // Only an outer sending past its window fails here.
                let charge = upload.window.take(crate::upload::piece_cost(&data));
                let sent = match charge {
                    Ok(permit) => upload
                        .tx
                        .send(Piece {
                            end: tag == END,
                            data,
                            _budget: permit,
                        })
                        // The rebuild already ended and sent its CLOSE.
                        .map_err(|_| None),
                    Err(full) => Err(Some(Reason::InnerUploads.or_oversize(&full))),
                };
                if let Err(Some(reason)) = sent {
                    upload.stop.cancel();
                    self.close(id, reason).await?;
                }
                if tag == END || sent.is_err() {
                    self.uploads.remove(&id);
                }
            }
            CANCEL => {
                if let Some(stop) = self.active.lock().unwrap().get(&id) {
                    stop.cancel();
                }
            }
            _ => return Err(invalid("unexpected upload frame tag")),
        }
        Ok(())
    }

    async fn close(&self, id: u64, reason: Reason) -> io::Result<()> {
        self.control_tx
            .send(Frame(CLOSE, id, Bytes::from(vec![reason.code()])))
            .await
            .map_err(|_| invalid("CLOSE channel closed"))
    }
}

async fn enqueue(
    output: &mpsc::Sender<Frame>,
    budget: &WaitingPool,
    tag: u8,
    id: u64,
    len: usize,
    encode: impl FnOnce() -> Bytes,
) -> io::Result<()> {
    let charge = budget.wait(Frame::encoded_len(id, len)).await;
    let frame = Frame(tag, id, crate::held_bytes(encode(), charge));
    output
        .send(frame)
        .await
        .map_err(|_| invalid("response channel closed"))
}

// One HTTP/1 connection per attempt. The driver is dropped on every abort,
// so a partial body can never be followed by another request on this socket.

#[cfg(test)]
mod cancellation;

#[cfg(test)]
mod lookup;

#[cfg(test)]
mod gate_tests;
