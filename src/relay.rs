//! Embedded relay. Only the final scatter/gather bytes participate
//! in dedup. One mTLS connection per outer, shared by all caller runtimes.
use crate::{
    Body, Tls, ensure,
    hints::{Hints, LIMIT},
    invalid, ir,
    queue::MAX_IN_FLIGHT,
    stream_body,
    transport::{Backoff, RESPONSE_BATCH},
    wire::*,
};
use bytes::Bytes;
use http::HeaderMap;
use hyper::client::conn::http2::SendRequest;
use rustls::pki_types::ServerName;
use std::sync::atomic::Ordering::Relaxed;
use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{Arc, Mutex, atomic::AtomicU64},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep},
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

use crate::budget::RelayMemory as Memory;
pub use crate::budget::{Budget, Charge, Full, Pool};
mod status;
mod traffic;
pub use crate::dedup::MAX_BODY;
/// Deadline used by [`Relay::send`], from attempt start to response headers.
pub const DEFAULT_DEADLINE: Duration = crate::MAX_UPLOAD_TIME;
use traffic::{Meter, Reporting, StreamMeter};
pub use traffic::{OnFinish, Traffic, Uplink, UplinkCounter};

pub use crate::target::{Destination, Target, target};

mod connection;
#[cfg(fuzzing)]
pub(crate) mod fuzz;
mod transfer;
pub use crate::headers::strip_hop_headers;
/// Reason an attempt ended before response headers arrived.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// Capacity unavailable locally or on the path through the outer and inner.
    Full,
    /// The relay could not deliver a response, including connection and protocol errors.
    Disconnected,
}
impl From<Full> for Error {
    fn from(_: Full) -> Self {
        Self::Full
    }
}
impl From<io::Error> for Error {
    fn from(_: io::Error) -> Self {
        Self::Disconnected
    }
}

/// A single upstream request after routing and header rewriting.
pub struct Attempt {
    /// Upstream scheme and authority, interpreted by the inner.
    pub target: Target,
    /// Final absolute path and optional query, including any base path.
    pub path: http::uri::PathAndQuery,
    /// End-to-end request fields. Remove hop-by-hop fields before sending.
    pub headers: HeaderMap,
    /// Opaque isolation and scheduling key supplied by the embedding application.
    pub tenant: i64,
    /// Optional opaque session value. It does not participate in base selection.
    pub session: Option<u64>,
    /// Ordered request body slices. The relay may retain them until upload completion.
    pub chunks: Vec<Bytes>,
}

type Reply = Result<http::Response<Body>, Error>;
type Inbox = (mpsc::UnboundedReceiver<Delivery>, Charge);
type Head = Result<(http::Response<Inbox>, Instant), Error>;
struct Delivery {
    first: Frame,
    following: crate::deltas::Tail,
    arrival: Instant,
    _local: Charge,
    _global: Charge,
}
struct Route {
    stream: StreamMeter,
    tx: mpsc::UnboundedSender<Result<Delivery, Error>>,
    credit: Pool,
}
struct Connection {
    client: SendRequest<Body>,
    url: String,
    control: mpsc::Sender<(Bytes, StreamMeter)>,
    routes: Mutex<HashMap<u64, Route>>,
    stop: CancellationToken,
    next: AtomicU64,
}
/// Live relay counters. A request can cause several protocol exchanges.
#[derive(Default)]
pub struct Stats {
    /// Outer-wide stall notifications observed by this relay.
    pub outer_stalls: AtomicU64,
    /// Live hints evicted for space by STORED frames on this relay.
    pub hint_evictions: AtomicU64,
    traffic: Arc<traffic::Counters>,
    snapshots_failed: AtomicU64,
    verify_failed: AtomicU64,
    connect_errors: [AtomicU64; 3],
    disconnects: AtomicU64,
    unknown: Unknown,
    outcomes: Arc<status::Outcomes>,
    /// BASE replies that caused replanning.
    pub bases: AtomicU64,
    /// MISS replies, including a failed full-body resend.
    pub misses: AtomicU64,
    /// READY replies for uploads using a named base, independent of response completion.
    pub hits: AtomicU64,
    /// REFUSED frames received from the outer. Local capacity failures are excluded.
    pub full: AtomicU64,
    /// Maximum microseconds from starting an upload POST to receiving REFUSED.
    pub max_full_us: AtomicU64,
}
struct Shared {
    hints: Arc<Mutex<Hints>>,
    snapshot: Option<PathBuf>,
    saving: Arc<tokio::sync::Mutex<()>>,
    snapshot_limit: std::sync::atomic::AtomicUsize,
    live: watch::Sender<Option<Arc<Connection>>>,
    slots: Arc<Semaphore>,
    budget: Budget,
    available: std::sync::atomic::AtomicBool,
    connector: arc_swap::ArcSwapOption<TlsConnector>,
    stats: Stats,
}
impl Shared {
    fn new(path: Option<PathBuf>, limit: usize, budget: &Budget) -> Self {
        let hints = path
            .as_deref()
            .and_then(|p| {
                let _work = budget
                    .work
                    .take(budget.limits.work, crate::hints::SNAPSHOT_WORK)
                    .ok()?;
                match Hints::read(p, limit) {
                    Ok(hints) => Some(hints),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                    Err(_) => {
                        narrows_log!(Warn, "hint snapshot read failed");
                        None
                    }
                }
            })
            .unwrap_or_else(|| Hints::new(limit));
        Self {
            hints: Arc::new(Mutex::new(hints)),
            snapshot: path,
            saving: Default::default(),
            snapshot_limit: budget.limits.work.into(),
            live: watch::channel(None).0,
            slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            budget: budget.clone(),
            available: Default::default(),
            connector: Default::default(),
            stats: Stats::default(),
        }
    }
    async fn save(&self) {
        let Some(path) = self.snapshot.clone() else {
            return;
        };
        let lock = self.saving.clone().lock_owned().await;
        let hints = self.hints.clone();
        let work = self.budget.work.clone();
        let limit = self.snapshot_limit.load(Relaxed);
        if !matches!(
            tokio::task::spawn_blocking(move || {
                let _lock = lock;
                Hints::snapshot(&hints, &path, crate::now, &work, limit)
            })
            .await,
            Ok(Ok(()))
        ) {
            self.stats.snapshots_failed.fetch_add(1, Relaxed);
            narrows_log!(Error, "hint snapshot write failed");
        }
    }
}
/// A reconnecting client for one outer. Dropping it stops connection maintenance.
pub struct Relay {
    shared: Arc<Shared>,
    limits: Memory,
    _stop: Arc<tokio_util::sync::DropGuard>,
}
impl Relay {
    /// Start on the current Tokio runtime with a dedicated budget. Supply the outer
    /// host and port, certificate name, client identity, optional hint snapshot path
    /// and optional hint limit in bytes. Connection establishment runs in the background.
    pub fn start(
        address: String,
        name: String,
        tls: Tls,
        path: Option<PathBuf>,
        limit: Option<usize>,
    ) -> io::Result<Self> {
        Self::with_connector(
            address,
            name,
            tls.client()?,
            path,
            limit,
            &Budget::for_node(usize::MAX, 1)?,
        )
    }

    /// Multiple outers can share a single loaded client identity.
    pub fn with_connector(
        address: String,
        name: String,
        tls: TlsConnector,
        path: Option<PathBuf>,
        limit: Option<usize>,
        budget: &Budget,
    ) -> io::Result<Self> {
        let name = ServerName::try_from(name).map_err(|_| invalid("invalid outer TLS name"))?;
        let limit = limit.unwrap_or(LIMIT);
        ensure(limit > 0 && limit <= 1 << 30, "invalid hint cache limit")?;
        let shared = Arc::new(Shared::new(path, limit.min(budget.limits.hints), budget));
        let stop = CancellationToken::new();
        shared.connector.store(Some(Arc::new(tls)));
        let relay = Self {
            limits: budget.limits,
            shared: shared.clone(),
            _stop: Arc::new(stop.clone().drop_guard()),
        };
        tokio::spawn(async move {
            let maintain = async {
                let mut backoff = Backoff::new();
                loop {
                    let tls = shared.connector.load_full().unwrap();
                    let result = shared
                        .connect(&address, name.clone(), &tls, &mut backoff)
                        .await;
                    if result.is_err() {
                        narrows_log!(Warn, "outer connection failed or closed");
                    }
                    backoff.wait().await;
                }
            };
            let snapshots = async {
                loop {
                    sleep(Duration::from_secs(60)).await;
                    shared.save().await;
                }
            };
            tokio::select! {_=stop.cancelled()=>{},_=maintain=>{},_=snapshots=>{}}
        });
        Ok(relay)
    }
    /// Standalone relay ceiling for each of incoming bodies and socket windows.
    pub fn inbound_limit(&self) -> usize {
        self.limits.inbound
    }

    /// Reuse the live transport, counters and outstanding charges. The next handshake
    /// uses the new identity. Only standalone relays own their entire node budget.
    pub fn reconfigure(&self, memory: usize, tls: TlsConnector) -> io::Result<Self> {
        let limits = Memory::new(memory, 1)?;
        self.shared
            .hints
            .lock()
            .unwrap()
            .resize(limits.hints.min(LIMIT));
        self.shared.snapshot_limit.store(limits.work, Relaxed);
        self.shared.connector.store(Some(Arc::new(tls)));
        Ok(Self {
            shared: self.shared.clone(),
            limits,
            _stop: self._stop.clone(),
        })
    }
    /// Wait until the relay has a connection to the outer. A WAN lane can still be offline.
    pub async fn ready(&self) -> io::Result<()> {
        self.shared
            .live
            .subscribe()
            .wait_for(|c| c.is_some())
            .await
            .map_err(|_| invalid("relay readiness channel closed"))?;
        Ok(())
    }
    /// Borrow this relay’s counters, including prior connections.
    pub fn stats(&self) -> &Stats {
        &self.shared.stats
    }
    /// Persist hints when a snapshot path is configured. Failures are logged.
    pub async fn save(&self) {
        self.shared.save().await
    }
    /// Send a POST with the default upload deadline. Keep `hold` alive with the body slices.
    /// Dropping the future or unread response cancels the attempt.
    pub async fn send(&self, attempt: Attempt, hold: Arc<dyn Send + Sync>) -> Reply {
        self.send_until(attempt, hold, Instant::now() + DEFAULT_DEADLINE, None)
            .await
    }
    /// Send a POST after stripping reserved `x-narrows-` fields. The deadline informs
    /// large-upload admission. Use [Uplink::new] to meter and stop this attempt
    /// independently of the caller future or an earlier failed route.
    pub async fn send_until(
        &self,
        mut attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        uplink: Option<Uplink>,
    ) -> Reply {
        attempt
            .headers
            .retain(|name, _| !name.as_str().starts_with("x-narrows-"));
        self.send_reported(
            http::Method::POST,
            attempt,
            hold,
            deadline,
            uplink.map(Reporting::Live),
        )
        .await
    }

    /// The standalone relay also carries non-POST methods and empty bodies.
    /// Report per-attempt traffic after the last upload producer has finished.
    pub async fn send_http_until(
        &self,
        method: http::Method,
        attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        on_finish: Option<OnFinish>,
    ) -> Reply {
        self.send_reported(
            method,
            attempt,
            hold,
            deadline,
            on_finish.map(Reporting::Finish),
        )
        .await
    }

    async fn send_reported(
        &self,
        method: http::Method,
        attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        reporting: Option<Reporting>,
    ) -> Reply {
        if method == http::Method::CONNECT {
            return Err(Error::Disconnected);
        }
        let head = method == http::Method::HEAD;
        let shared = self.shared.clone();
        let meter = Meter::new(
            &shared.stats,
            attempt.chunks.iter().map(Bytes::len).sum(),
            reporting,
            self.limits,
        );
        let mut outcome = status::Completion::new(shared.stats.outcomes.clone());
        let Some(conn) = shared.live.borrow().clone() else {
            return outcome.fail(Error::Disconnected);
        };
        // An all-zero HELLO withdraws the route. Do not learn hints against
        // an unbound volume while the worker is recovering.
        if !shared.available.load(Relaxed) {
            return outcome.fail(Error::Disconnected);
        }
        let Ok(slot) = shared.slots.clone().try_acquire_owned() else {
            return outcome.fail(Error::Full);
        };
        let cancel = CancellationToken::new();
        let guard = cancel.clone().drop_guard();
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let _slot = slot;
            let mut reply = Some(tx);
            let result = tokio::select! {
                biased;
                _ = meter.stopped() => Err(Error::Disconnected),
                result = transfer::drive(
                    shared, conn, (method, attempt, hold), meter.clone(), cancel, deadline, &mut reply,
                ) => result,
            };
            if result == Err(Error::Full) {
                meter.full();
            }
            drop(meter);
            if let Some(tx) = reply {
                let _ = tx.send(Err(result.err().unwrap_or(Error::Disconnected)));
            }
        });
        match rx.await.unwrap_or(Err(Error::Disconnected)) {
            Ok((response, ready)) => {
                outcome.ready = ready;
                outcome.head(head, &response);
                Ok(response.map(|rx| {
                    restore(
                        rx,
                        guard,
                        outcome,
                        self.shared.budget.work.clone(),
                        self.limits.work,
                    )
                }))
            }
            Err(e) => outcome.fail(e),
        }
    }
}

// The batch can cross deliveries, and an HTTP consumer may hold many
// small slices. Grow only when the next record would exceed capacity.
struct Restored {
    work: Pool,
    limit: usize,
    bytes: Vec<u8>,
    credit: Option<Charge>,
}

impl Restored {
    fn reserve(&mut self, decoder: &ir::Decoder, input: usize) -> io::Result<()> {
        let needed = self.bytes.len() + decoder.envelope_len() + input;
        if needed <= self.bytes.capacity() {
            return Ok(());
        }
        // One complete record may cross the flush threshold.
        let max = RESPONSE_BATCH + 2 * MAX_RECORD + 32;
        ensure(needed <= max, "oversized restored record")?;
        let capacity = needed.max(1024).next_power_of_two().min(max);
        let charge = self
            .credit
            .get_or_insert_with(|| self.work.take(self.limit, 0).unwrap());
        charge
            .grow(self.limit, capacity - self.bytes.capacity())
            .map_err(|_| invalid("relay restore budget exhausted"))?;
        self.bytes.reserve_exact(capacity - self.bytes.len());
        Ok(())
    }

    fn take(&mut self) -> Bytes {
        crate::held_bytes(std::mem::take(&mut self.bytes), self.credit.take())
    }
}

fn restore(
    (mut rx, template): Inbox,
    guard: tokio_util::sync::DropGuard,
    mut outcome: status::Completion,
    work: Pool,
    limit: usize,
) -> Body {
    stream_body(async_stream::try_stream! {
        let _cancel=guard;
        let _template=template;
        let mut decoder=ir::Decoder::default();
        let mut buf=Restored{work,limit,bytes:vec![],credit:None};
        loop {
            let Some(delivery)=rx.recv().await else {
                outcome.error();
                if !buf.bytes.is_empty(){yield buf.take();}
                Err(invalid("missing response CLOSE"))?;
                break
            };
            let Delivery { first, following, arrival, _local, _global } = delivery;
            if first.0==CLOSE {
                let ok=first.2.as_ref()==[OK];
                if !ok {outcome.error();}
                if !buf.bytes.is_empty(){
                    outcome.data(arrival,buf.bytes.len());
                    yield buf.take();
                }
                ensure(ok, "unsuccessful response CLOSE")?;
                outcome.finish(arrival);
                break
            }
            buf.reserve(&decoder,first.2.len()).inspect_err(|_|outcome.error())?;
            decoder.decode(&first.2,&mut buf.bytes).inspect_err(|_|outcome.error())?;
            for value in following.iter() {
                if buf.bytes.len()>=RESPONSE_BATCH {
                    outcome.data(arrival,buf.bytes.len());
                    yield buf.take();
                }
                buf.reserve(&decoder,value.len()).inspect_err(|_|outcome.error())?;
                decoder.delta(value,&mut buf.bytes).inspect_err(|_|outcome.error())?;
            }
            if buf.bytes.len()>=RESPONSE_BATCH || rx.is_empty(){
                outcome.data(arrival,buf.bytes.len());
                yield buf.take();
            }
        }
    })
}

#[cfg(test)]
mod tests;
