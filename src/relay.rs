//! Embedded relay. Only the final scatter/gather bytes participate
//! in dedup. One mTLS connection per outer, shared by all caller runtimes.
use crate::{
    Body, Tls, ensure,
    hints::{Hints, LIMIT},
    invalid, ir,
    queue::MAX_IN_FLIGHT,
    stream_body,
    transport::RESPONSE_BATCH,
    wire::*,
};
use bytes::Bytes;
use http::HeaderMap;
use hyper::client::conn::http2::SendRequest;
use rustls::pki_types::ServerName;
use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{Arc, Mutex, atomic::AtomicU64},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep},
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

mod traffic;
pub use crate::dedup::MAX_BODY;
use traffic::{Meter, StreamMeter};
pub use traffic::{OnFinish, Traffic, Uplink};

pub use crate::target::{Destination, Target, target};

mod connection;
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
type Head = Result<http::Response<mpsc::UnboundedReceiver<Delivery>>, Error>;
struct Delivery(Frame, OwnedSemaphorePermit, OwnedSemaphorePermit);
struct Route {
    stream: StreamMeter,
    tx: mpsc::UnboundedSender<Delivery>,
    credit: Arc<Semaphore>,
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
    traffic: Arc<Mutex<Traffic>>,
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
/// One set of credits across all relays. A large upload may
/// use the entire encode pool regardless of which relay was selected.
pub struct Budget {
    metadata: Arc<Semaphore>,
    encoded: Arc<Semaphore>,
    responses: Arc<Semaphore>,
    hints: usize,
}

impl Budget {
    /// Split a node budget in bytes across shared credit pools and per-relay hints.
    /// Create one budget per node and pass it to each relay.
    pub fn for_node(memory: usize, relays: usize) -> Self {
        // 16/128 total. 13/128 leaves framing room above the largest
        // native upload admitted by a 3/4 share of the 1/4 request pool.
        let unit = memory / 128;
        Self {
            encoded: Arc::new(Semaphore::new((13 * unit).min(256 << 20))),
            metadata: Arc::new(Semaphore::new(unit.min(64 << 20))),
            responses: Arc::new(Semaphore::new(unit.min(64 << 20))),
            hints: unit / relays.max(1),
        }
    }
}

struct Shared {
    hints: Arc<Mutex<Hints>>,
    snapshot: Option<PathBuf>,
    saving: Arc<tokio::sync::Mutex<()>>,
    live: watch::Sender<Option<Arc<Connection>>>,
    slots: Arc<Semaphore>,
    metadata: Arc<Semaphore>,
    encoded: Arc<Semaphore>,
    responses: Arc<Semaphore>,
    stats: Stats,
}
impl Shared {
    fn new(path: Option<PathBuf>, limit: usize, budget: &Budget) -> Self {
        let hints = path
            .as_deref()
            .and_then(|p| Hints::read(p, limit).ok())
            .unwrap_or_else(|| Hints::new(limit));
        Self {
            hints: Arc::new(Mutex::new(hints)),
            snapshot: path,
            saving: Default::default(),
            live: watch::channel(None).0,
            slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            metadata: budget.metadata.clone(),
            encoded: budget.encoded.clone(),
            responses: budget.responses.clone(),
            stats: Stats::default(),
        }
    }
    async fn save(&self) {
        let Some(path) = self.snapshot.clone() else {
            return;
        };
        let lock = self.saving.clone().lock_owned().await;
        let hints = self.hints.clone();
        if !matches!(
            tokio::task::spawn_blocking(move || {
                let _lock = lock;
                Hints::save(&hints, &path)
            })
            .await,
            Ok(Ok(()))
        ) {
            narrows_log!("hint snapshot write failed");
        }
    }
}
/// A reconnecting client for one outer. Dropping it stops connection maintenance.
pub struct Relay {
    shared: Arc<Shared>,
    _stop: tokio_util::sync::DropGuard,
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
            &Budget::for_node(usize::MAX, 1),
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
        let shared = Arc::new(Shared::new(path, limit.min(budget.hints), budget));
        let stop = CancellationToken::new();
        let relay = Self {
            shared: shared.clone(),
            _stop: stop.clone().drop_guard(),
        };
        tokio::spawn(async move {
            let maintain = async {
                loop {
                    let _ = shared.connect(&address, name.clone(), &tls).await;
                    sleep(Duration::from_millis(100)).await;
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
        self.send_until(attempt, hold, Instant::now() + crate::MAX_UPLOAD_TIME, None)
            .await
    }
    /// Send a POST after stripping reserved `x-narrows-` fields. The deadline informs
    /// large-upload admission. The optional sink receives final uplink usage.
    pub async fn send_until(
        &self,
        mut attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        uplink: Option<Arc<dyn Uplink>>,
    ) -> Reply {
        attempt
            .headers
            .retain(|name, _| !name.as_str().starts_with("x-narrows-"));
        self.send_http_until(
            http::Method::POST,
            attempt,
            hold,
            deadline,
            uplink.map(|sink| Box::new(move |t: Traffic| sink.add(t.uplink_bytes())) as OnFinish),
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
        if method == http::Method::CONNECT {
            return Err(Error::Disconnected);
        }
        let shared = self.shared.clone();
        let meter = Meter::new(
            &shared.stats,
            attempt.chunks.iter().map(Bytes::len).sum(),
            on_finish,
        );
        let conn = shared.live.borrow().clone().ok_or(Error::Disconnected)?;
        let slot = shared
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Full)?;
        let cancel = CancellationToken::new();
        let guard = cancel.clone().drop_guard();
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            let _slot = slot;
            let mut reply = Some(tx);
            let result = transfer::drive(
                shared,
                conn,
                (method, attempt, hold),
                meter.clone(),
                cancel,
                deadline,
                &mut reply,
            )
            .await;
            if result == Err(Error::Full) {
                meter.full();
            }
            drop(meter);
            if let Some(tx) = reply {
                let _ = tx.send(Err(result.err().unwrap_or(Error::Disconnected)));
            }
        });
        let response = rx.await.map_err(|_| Error::Disconnected)??;
        Ok(response.map(|rx| restore(rx, guard)))
    }
}

fn restore(mut rx: mpsc::UnboundedReceiver<Delivery>, guard: tokio_util::sync::DropGuard) -> Body {
    stream_body(async_stream::try_stream! {
        let _cancel=guard;
        let mut decoder=ir::Decoder::default();
        let mut buf=vec![];
        loop{
            let Some(Delivery(Frame(tag,_,payload),_local,_global))=rx.recv().await else{
                if !buf.is_empty(){yield Bytes::from(buf);}
                Err(invalid("missing response CLOSE"))?;
                break
            };
            if tag==CLOSE{
                if !buf.is_empty(){yield Bytes::from(buf);}
                ensure(payload.as_ref()==[OK], "unsuccessful response CLOSE")?;
                break
            }
            decoder.decode(&payload,&mut buf)?;
            if buf.len()>=RESPONSE_BATCH||rx.is_empty(){yield Bytes::from(std::mem::take(&mut buf));}
        }
    })
}

#[cfg(test)]
mod tests;
