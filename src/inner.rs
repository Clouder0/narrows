//! Own inbound streams, resource limits and cancellation. Reconstruction and upstream HTTP live in child modules.
pub(crate) mod bridge;
pub(crate) mod generation;
mod lane;
mod rebuild;
mod status;
mod upstream;
pub(crate) mod worker;
use crate::{
    dedup::Base, ensure, invalid, queue::MAX_IN_FLIGHT, store::Store, target::Target, wire::*,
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
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use upstream::Upstream;

pub struct Inner {
    pub store: Store,
    pub ready: AtomicBool,
    pub writes: tokio_util::task::TaskTracker,
    allowed: Arc<HashSet<SocketAddr>>,
    upstream: Upstream,
    uploads: Arc<Semaphore>,
    streams: Arc<Semaphore>,
    readers: Arc<Semaphore>,
}

impl Inner {
    #[cfg(test)]
    pub(crate) fn new(targets: Vec<SocketAddr>) -> Self {
        let inner = Self::with_store(targets, Store::default());
        inner.ready.store(true, Ordering::Release);
        inner
    }
    #[cfg(test)]
    pub(crate) fn for_vectors(dial: SocketAddr, store: Store) -> (Arc<Self>, Arc<Semaphore>) {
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
            readers: Arc::new(Semaphore::new(32)),
            allowed: Arc::new(targets.into_iter().collect()),
            upstream: Upstream::new(write_ms),
            uploads: Arc::new(Semaphore::new(32 << 20)),
            streams: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
        }
    }
}

struct Piece {
    end: bool,
    data: Bytes,
    _budget: OwnedSemaphorePermit,
}
struct Upload {
    tx: mpsc::Sender<Piece>,
    stop: CancellationToken,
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
    queued: Arc<Semaphore>,
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

const DOWN_BYTES: usize = 64 << 20;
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
                let readers = 32 - inner.readers.available_permits();
                // Keep the scheduler's v1 pressure weight per reader.
                let used = (32 << 20) - inner.uploads.available_permits() + readers * (5 << 20);
                let mut payload = Vec::with_capacity(12);
                for n in [DOWN_BYTES - queued.available_permits(), used, readers] {
                    payload.extend_from_slice(&(n as u32).to_be_bytes());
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
            inner,
            control_tx,
            data_tx,
            uploads: HashMap::new(),
            active: Active::default(),
            shutdown: CancellationToken::new(),
            queued: Arc::new(Semaphore::new(DOWN_BYTES)),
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
            HELLO => {}
            OPEN => {
                if !self.inner.ready.load(Ordering::Acquire) {
                    return self.close(id, RECOVERING).await;
                }
                let open = Open::decode(&data)?;
                ensure(
                    id != 0 && !self.uploads.contains_key(&id),
                    "zero or duplicate OPEN stream id",
                )?;
                if !self.allows(&open.target) {
                    narrows_log!(Warn, "refused upstream target outside allowlist");
                    return self.close(id, FAILED).await;
                }
                let Ok(slot) = self.inner.streams.clone().try_acquire_owned() else {
                    return self.close(id, FULL).await;
                };
                let Ok(header) = self
                    .inner
                    .uploads
                    .clone()
                    .try_acquire_many_owned((data.len() + 1024) as u32)
                else {
                    return self.close(id, FULL).await;
                };
                let stop = self.shutdown.child_token();
                let active = self.active.clone();
                ensure(
                    active.lock().unwrap().insert(id, stop.clone()).is_none(),
                    "OPEN stream already active",
                )?;
                let (tx, rx) = mpsc::channel(32);
                if !matches!(open.base, Base::Ask) {
                    self.uploads.retain(|_, u| !u.tx.is_closed());
                    self.uploads.insert(
                        id,
                        Upload {
                            tx,
                            stop: stop.clone(),
                        },
                    );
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
                let charge = self
                    .inner
                    .uploads
                    .clone()
                    .try_acquire_many_owned((crate::upload::charge(&data) + 128) as u32);
                let sent = match charge {
                    Ok(permit) => {
                        handoff(
                            &upload.tx,
                            Piece {
                                end: tag == END,
                                data,
                                _budget: permit,
                            },
                        )
                        .await
                    }
                    Err(_) => Err(FULL),
                };
                if sent == Err(FULL) {
                    upload.stop.cancel();
                    self.close(id, FULL).await?;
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

    async fn close(&self, id: u64, code: u8) -> io::Result<()> {
        self.control_tx
            .send(Frame(CLOSE, id, Bytes::from(vec![code])))
            .await
            .map_err(|_| invalid("CLOSE channel closed"))
    }
}

// A highly compressible upload can expand faster than the LAN writer
// gets scheduled. Bound the handoff wait to half the 20 ms queue budget,
// then fail that stream instead of waiting for a stalled upstream.
async fn handoff<T>(tx: &mpsc::Sender<T>, bytes: T) -> Result<(), u8> {
    match tx.try_send(bytes) {
        Ok(()) => Ok(()),
        Err(mpsc::error::TrySendError::Closed(_)) => Err(FAILED),
        Err(mpsc::error::TrySendError::Full(bytes)) => {
            timeout(Duration::from_millis(10), tx.send(bytes))
                .await
                .map_err(|_| FULL)?
                .map_err(|_| FAILED)
        }
    }
}

async fn enqueue(
    output: &mpsc::Sender<Frame>,
    budget: &Arc<Semaphore>,
    tag: u8,
    id: u64,
    len: usize,
    encode: impl FnOnce() -> Bytes,
) -> io::Result<()> {
    let charge = budget
        .clone()
        .acquire_many_owned(Frame::encoded_len(id, len) as u32)
        .await
        .map_err(|_| invalid("response byte budget closed"))?;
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
