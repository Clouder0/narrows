//! In-process gateway relay. Only the final scatter/gather bytes participate
//! in dedup. One mTLS connection per tunnel, across all gateway runtimes.
use crate::{
    Tls,
    carrier::{self, PATH, RESPONSE_BATCH, UPLOAD},
    dedup::{Base, Name, Parts, Plan, Points, read_parts},
    ensure,
    hints::{Hints, LIMIT},
    index::{Volume, now},
    invalid, ir,
    queue::{MAX_IN_FLIGHT, UPLOAD_BLOCK},
    upload::{self, Upload},
    wire::*,
};
use axum::body::Body;
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Request};
use http_body_util::BodyExt;
use hyper::client::conn::http2::{Builder, SendRequest};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rustls::pki_types::ServerName;
use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep, timeout},
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

mod traffic;
pub use crate::dedup::MAX_BODY;
use traffic::{Meter, StreamMeter};
pub use traffic::{OnFinish, Traffic, Uplink};

pub use crate::target::{Destination, Target, target};

/// Remove both the standard hop-by-hop fields and every field nominated
/// by Connection, including in separate header lines.
pub fn strip_hop_headers(headers: &mut HeaderMap) {
    let names: Vec<_> = headers
        .get_all("connection")
        .iter()
        .flat_map(|value| value.as_bytes().split(|&b| b == b','))
        .filter_map(|name| http::HeaderName::from_bytes(name.trim_ascii()).ok())
        .collect();
    for name in names {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

pub(crate) fn is_sse(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.split(';').next())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("text/event-stream"))
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Full,
    Disconnected,
}
impl From<io::Error> for Error {
    fn from(_: io::Error) -> Self {
        Self::Disconnected
    }
}

pub struct Attempt {
    pub target: Target,
    pub path: http::uri::PathAndQuery,
    pub headers: HeaderMap,
    /// Opaque isolation and scheduling key supplied by the embedding application.
    pub tenant: i64,
    pub session: Option<u64>,
    pub chunks: Vec<Bytes>,
}

struct Pending {
    open: Open,
    parts: Parts,
    // The gateway's existing retry charge travels with the slices, even
    // while finishing a cancelled upload or a blocking compression job.
    source: Arc<Vec<Bytes>>,
    _metadata: OwnedSemaphorePermit,
}

struct Hint {
    tenant: i64,
    hash: Name,
    points: Points,
    parts: Parts,
    replaced: Option<Name>,
}

impl Pending {
    fn hint(&self) -> Hint {
        Hint {
            tenant: self.open.tenant,
            hash: self.open.hash,
            points: self.open.points.clone(),
            parts: self.parts.clone(),
            replaced: self.open.base.replaced(),
        }
    }
}

// READY and HEADERS both end the resend window. STORED may arrive
// on either side of that boundary, including an empty acknowledgement.
enum UploadState {
    Resend(Pending),
    StoredEarly(Pending),
    Released(Hint, OwnedSemaphorePermit),
    Complete,
}

impl UploadState {
    fn resend(&self) -> Option<&Pending> {
        match self {
            Self::Resend(p) | Self::StoredEarly(p) => Some(p),
            _ => None,
        }
    }

    fn release(self) -> Self {
        match self {
            Self::Resend(p) => Self::Released(p.hint(), p._metadata),
            Self::StoredEarly(_) => Self::Complete,
            other => other,
        }
    }

    fn stored(self, data: &[u8], shared: &Shared, volume: Volume) -> io::Result<Self> {
        let (hint, _metadata, next) = match self {
            Self::Resend(p) => (p.hint(), None, Self::StoredEarly(p)),
            Self::Released(hint, permit) => (hint, Some(permit), Self::Complete),
            _ => return Err(invalid()),
        };
        if !data.is_empty() {
            ensure(data == hint.hash)?;
            let mut hints = shared.hints.lock().unwrap();
            if hints.volume == volume {
                let evicted = hints.stored(
                    hint.tenant,
                    hint.hash,
                    hint.points,
                    hint.parts,
                    hint.replaced,
                );
                shared.stats.hint_evictions.fetch_add(evicted, Relaxed);
            }
        }
        Ok(next)
    }
}

type Reply = Result<reqwest::Response, Error>;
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
impl Connection {
    fn cancel(&self, id: u64, meter: &StreamMeter) {
        if self
            .control
            .try_send((Frame::control(CANCEL, id, &[]).bytes(), meter.clone()))
            .is_err()
        {
            self.stop.cancel();
        }
    }
    fn receive(&self, frame: Frame, size: usize, shared: &Shared) {
        let mut routes = self.routes.lock().unwrap();
        let id = frame.1;
        let Some(route) = routes.get(&id) else { return };
        route.stream.meter.download(frame.0, size);
        let send = || {
            let n = (frame.len() + 128) as u32;
            let local = route.credit.clone().try_acquire_many_owned(n).ok()?;
            let global = shared.responses.clone().try_acquire_many_owned(n).ok()?;
            route.tx.send(Delivery(frame, local, global)).ok()
        };
        if send().is_none() {
            self.cancel(id, &route.stream);
            routes.remove(&id);
        }
    }
}

#[derive(Default)]
pub struct Stats {
    /// Outer-wide stall notifications observed by this relay.
    pub outer_stalls: AtomicU64,
    /// Live hints evicted for space by STORED frames on this egress.
    pub hint_evictions: AtomicU64,
    traffic: Arc<Mutex<Traffic>>,
    pub bases: AtomicU64,
    pub misses: AtomicU64,
    pub hits: AtomicU64,
    pub full: AtomicU64,
    pub max_full_us: AtomicU64,
}
/// One set of credits across all gateway egresses. A large upload may
/// use the entire encode pool regardless of which egress was selected.
pub struct Budget {
    metadata: Arc<Semaphore>,
    encoded: Arc<Semaphore>,
    responses: Arc<Semaphore>,
    hints: usize,
}

impl Budget {
    pub fn for_node(memory: usize, egresses: usize) -> Self {
        // 16/128 total. 13/128 leaves framing room above the largest
        // native upload admitted by a 3/4 share of the 1/4 request pool.
        let unit = memory / 128;
        Self {
            encoded: Arc::new(Semaphore::new((13 * unit).min(256 << 20))),
            metadata: Arc::new(Semaphore::new(unit.min(64 << 20))),
            responses: Arc::new(Semaphore::new(unit.min(64 << 20))),
            hints: unit / egresses.max(1),
        }
    }
}

#[test]
fn gateway_egresses_share_credits_and_split_hints() {
    for mib in [512, 1536, 5120] {
        let memory = mib << 20;
        let budget = Budget::for_node(memory, 2);
        let a = Shared::new(None, budget.hints, &budget);
        let b = Shared::new(None, budget.hints, &budget);
        let total = a.metadata.available_permits()
            + a.encoded.available_permits()
            + a.responses.available_permits()
            + 2 * budget.hints;
        assert!(total <= memory / 8);
        let upload = (memory / 32 * 3).min(100_000_000) + (1 << 20);
        let _held = a.encoded.try_acquire_many(upload as u32).unwrap();
        assert_eq!(b.encoded.available_permits(), a.encoded.available_permits());
        assert!(Arc::ptr_eq(&a.responses, &b.responses));
        assert!(Arc::ptr_eq(&a.metadata, &b.metadata));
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
            eprintln!("origin-link: hint snapshot write failed");
        }
    }
    async fn connect(
        &self,
        addr: &str,
        name: ServerName<'static>,
        tls: &TlsConnector,
    ) -> io::Result<()> {
        let (conn, mut frames, mut driver) = timeout(Duration::from_secs(10), async {
            let tcp = TcpStream::connect(addr).await?;
            tcp.set_nodelay(true)?;
            socket2::SockRef::from(&tcp).set_tcp_notsent_lowat(32 * 1024)?;
            let stream = tls.connect(name, tcp).await?;
            ensure(stream.get_ref().1.alpn_protocol() == Some(b"h2"))?;
            let (mut client, driver) = Builder::new(TokioExecutor::new())
                .timer(TokioTimer::new())
                .initial_stream_window_size(2 << 20)
                .initial_connection_window_size(2 << 20)
                .max_send_buf_size(32 << 10)
                .keep_alive_interval(Duration::from_secs(1))
                .keep_alive_timeout(Duration::from_secs(3))
                .handshake(TokioIo::new(stream))
                .await
                .map_err(|_| invalid())?;
            let driver = scopeguard::guard(tokio::spawn(driver), |d| d.abort());
            let (control, mut rx) = mpsc::channel::<(Bytes, StreamMeter)>(MAX_IN_FLIGHT);
            let body = Body::from_stream(crate::io_stream(async_stream::try_stream! {
                yield Frame::control(HELLO,0,RELAY).bytes();
                while let Some((bytes,meter))=rx.recv().await{
                    meter.control(bytes.len(),false);
                    drop(meter);
                    yield bytes
                }
            }));
            let request = Request::post(format!("https://{addr}{PATH}"))
                .body(body)
                .map_err(|_| invalid())?;
            let response = client.send_request(request).await.map_err(|_| invalid())?;
            ensure(response.status() == 200)?;
            let mut frames = carrier::decode(
                response
                    .into_body()
                    .into_data_stream()
                    .map(|r| r.map_err(|_| invalid()))
                    .boxed(),
            );
            let volume = carrier::hello(
                frames.by_ref().map(|r| r.map(|(frame, _)| frame)),
                OUTER,
                true,
            )
            .await?;
            if volume[..] != [0; 16] {
                self.hints
                    .lock()
                    .unwrap()
                    .bind(volume[..].try_into().unwrap());
            }
            let conn = Arc::new(Connection {
                client,
                url: format!("https://{addr}{UPLOAD}"),
                control,
                routes: Mutex::default(),
                stop: CancellationToken::new(),
                next: AtomicU64::new(1),
            });
            Ok::<_, io::Error>((conn, frames, driver))
        })
        .await??;
        self.live.send_replace(Some(conn.clone()));
        let _closed = scopeguard::guard((), |_| {
            self.live.send_replace(None);
            conn.stop.cancel();
            conn.routes.lock().unwrap().clear();
        });
        loop {
            let item = tokio::select! {
                item=frames.next()=>item,
                _=&mut *driver=>None,
                _=conn.stop.cancelled()=>None
            };
            let (frame, size) = item.ok_or_else(invalid)??;
            if frame.0 == STALL {
                ensure(frame.1 == 0 && frame.2.is_empty())?;
                self.stats.outer_stalls.fetch_add(1, Relaxed);
            } else if frame.0 == HELLO {
                ensure(frame.1 == 0 && frame.2.starts_with(OUTER) && frame.2.len() == 18)?;
                self.hints
                    .lock()
                    .unwrap()
                    .bind(frame.2[2..].try_into().unwrap());
            } else {
                conn.receive(frame, size, self);
            }
        }
    }
}

pub struct Relay {
    shared: Arc<Shared>,
    _stop: tokio_util::sync::DropGuard,
}
impl Relay {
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
        let name = ServerName::try_from(name).map_err(|_| invalid())?;
        let limit = limit.unwrap_or(LIMIT);
        ensure(limit > 0 && limit <= 1 << 30)?;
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
    pub async fn ready(&self) -> io::Result<()> {
        self.shared
            .live
            .subscribe()
            .wait_for(|c| c.is_some())
            .await
            .map_err(|_| invalid())?;
        Ok(())
    }
    pub fn stats(&self) -> &Stats {
        &self.shared.stats
    }
    pub async fn save(&self) {
        self.shared.save().await
    }
    pub async fn send(&self, attempt: Attempt, hold: Arc<dyn Send + Sync>) -> Reply {
        self.send_until(
            attempt,
            hold,
            Instant::now() + Duration::from_secs(120),
            None,
        )
        .await
    }
    pub async fn send_until(
        &self,
        mut attempt: Attempt,
        hold: Arc<dyn Send + Sync>,
        deadline: Instant,
        uplink: Option<Arc<dyn Uplink>>,
    ) -> Reply {
        attempt
            .headers
            .retain(|name, _| !name.as_str().starts_with("x-bj-link-"));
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
            let result = drive(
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
        Ok(response.map(|rx| restore(rx, guard)).into())
    }
}

struct Retained {
    data: Bytes,
    _charge: Arc<dyn Send + Sync>,
}
impl AsRef<[u8]> for Retained {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

fn prepare(
    method: http::Method,
    mut a: Attempt,
    size: usize,
    hold: Arc<dyn Send + Sync>,
    shared: &Shared,
) -> Result<Pending, Error> {
    let (hash, points, parts) = if size == 0 {
        a.chunks = vec![Bytes::new()];
        (
            *blake3::hash(b"").as_bytes(),
            Points::default(),
            Parts::default(),
        )
    } else {
        upload::scan(&a.chunks)?
    };
    a.headers.retain(|name, _| {
        !matches!(
            name.as_str(),
            "content-length"
                | "host"
                | "expect"
                | "transfer-encoding"
                | "connection"
                | "upgrade"
                | "te"
        )
    });
    let open = Open {
        method,
        tenant: a.tenant,
        session: a.session,
        target: a.target,
        path: a.path,
        size,
        hash,
        headers: a.headers,
        base: Base::None,
        points,
    };
    let cost = open.encode()?.len() + std::mem::size_of_val(&*parts);
    let metadata = shared
        .metadata
        .clone()
        .try_acquire_many_owned(cost as u32)
        .map_err(|_| Error::Full)?;
    Ok(Pending {
        open,
        parts,
        source: Arc::new(
            a.chunks
                .into_iter()
                .map(|data| {
                    Bytes::from_owner(Retained {
                        data,
                        _charge: hold.clone(),
                    })
                })
                .collect(),
        ),
        _metadata: metadata,
    })
}

enum Choice {
    Local,
    Suggested(Bytes),
    Whole,
}
enum Prepared {
    Small(Upload, OwnedSemaphorePermit),
    Large(Plan, u32),
}

fn prepare_upload(
    mut pending: Pending,
    choice: Choice,
    id: u64,
    shared: &Shared,
) -> Result<(Pending, Prepared), Error> {
    let open = &mut pending.open;
    let plan = match choice {
        Choice::Local => {
            let candidate =
                shared
                    .hints
                    .lock()
                    .unwrap()
                    .index
                    .best(open.tenant, &open.points, now());
            Plan::choose(open.hash, &pending.parts, candidate, false)
        }
        Choice::Suggested(data) => {
            let candidate = if data.is_empty() {
                None
            } else {
                Some((
                    *data.first_chunk().ok_or_else(invalid)?,
                    read_parts(&data[32..])?,
                ))
            };
            Plan::choose(open.hash, &pending.parts, candidate, true)
        }
        Choice::Whole => Plan::full(open.size),
    };
    open.base = plan.base;
    let source = &pending.source;
    let bound = upload::bound(open, source.len(), &plan)?;
    if plan.base != Base::Ask && bound as usize > DIRECT_UPLOAD {
        return Ok((pending, Prepared::Large(plan, bound)));
    }
    let permit = shared
        .encoded
        .clone()
        .try_acquire_many_owned(bound)
        .map_err(|_| Error::Full)?;
    let upload = Upload::encode(id, open, source, plan)?;
    Ok((pending, Prepared::Small(upload, permit)))
}

// The same h2 stream carries a compact OPEN, waits for ADMIT on the
// downlink, then carries the real OPEN and upload. Dropping the grant on
// FULL ends the stream without taking encoded credit or starting zstd.
fn reserve_body(
    meter: StreamMeter,
    reserve: Frame,
    grant: oneshot::Receiver<(Open, Arc<Vec<Bytes>>, Plan, OwnedSemaphorePermit)>,
    cancel: CancellationToken,
    stop: CancellationToken,
) -> Body {
    Body::from_stream(crate::io_stream(async_stream::try_stream! {
        let id = reserve.1;
        meter.control(reserve.len(),false);
        yield reserve.bytes();
        let Ok((open, source, plan, permit)) = grant.await else { return };
        let work = stop.clone();
        let result = tokio::task::spawn_blocking(move || {
            Upload::encode_until(id, &open, &source, plan, &work)
        }).await.map_err(|_| invalid())?;
        let mut body = upload_body(meter, id, result?, permit, cancel, Some(stop)).into_data_stream();
        while let Some(bytes) = body.next().await {
            yield bytes.map_err(|_|invalid())?;
        }
    }))
}

fn upload_body(
    meter: StreamMeter,
    id: u64,
    upload: Upload,
    permit: OwnedSemaphorePermit,
    token: CancellationToken,
    stop: Option<CancellationToken>,
) -> Body {
    Body::from_stream(crate::io_stream(async_stream::try_stream! {
        let _permit=permit;
        let stopped = || stop.as_ref().is_some_and(CancellationToken::is_cancelled);
        if stopped() {return}
        meter.control(upload.open.len(),upload.body.is_empty());
        if upload.body.len()==1 && upload.open.len()+upload.body[0].bytes.len()<UPLOAD_BLOCK && !token.is_cancelled(){
            // A typical hit fits in one DATA. Do not make the tunnel
            // wait for a second TLS record to finish that request.
            meter.block(&upload.body[0]);
            yield Bytes::from([&upload.open[..], &upload.body[0].bytes[..]].concat());
            return;
        }
        yield upload.open;
        // Let the h2 writer flush OPEN before polling a bulk body.
        if upload.body.len()>1 {tokio::task::yield_now().await;}
        // Inline only here: a raw literal's header and borrowed bytes can
        // span consecutive chunks. Later cancellations use the control stream.
        if stopped() {return}
        if token.is_cancelled() && !upload.body.is_empty(){
            let bytes=Frame::control(CANCEL,id,&[]).bytes();
            meter.control(bytes.len(),false);
            yield bytes;
        }
        for block in upload.body{
            if stopped() {return}
            meter.block(&block);
            yield block.bytes
        }
    }))
}

async fn drive(
    shared: Arc<Shared>,
    conn: Arc<Connection>,
    (method, attempt, hold): (http::Method, Attempt, Arc<dyn Send + Sync>),
    meter: Arc<Meter>,
    cancel: CancellationToken,
    deadline: Instant,
    reply: &mut Option<oneshot::Sender<Head>>,
) -> Result<(), Error> {
    let state = shared.clone();
    let size = meter.size;
    let mut pending =
        tokio::task::spawn_blocking(move || prepare(method, attempt, size, hold, &state))
            .await
            .map_err(|_| invalid())??;
    let volume = shared.hints.lock().unwrap().volume;
    let mut choice = Choice::Local;
    loop {
        let may_ask = matches!(choice, Choice::Local);
        let whole = matches!(choice, Choice::Whole);
        let stream = StreamMeter {
            meter: meter.clone(),
            resend: whole,
        };
        let id = conn.next.fetch_add(1, Relaxed);
        let state = shared.clone();
        let (next, prepared) =
            tokio::task::spawn_blocking(move || prepare_upload(pending, choice, id, &state))
                .await
                .map_err(|_| invalid())??;
        pending = next;
        let hit = matches!(pending.open.base, Base::Named { .. });
        let (tx, mut rx) = mpsc::unbounded_channel();
        {
            let mut routes = conn.routes.lock().unwrap();
            ensure(!conn.stop.is_cancelled())?;
            routes.insert(
                id,
                Route {
                    stream: stream.clone(),
                    tx,
                    credit: Arc::new(Semaphore::new(1 << 20)),
                },
            );
        }
        let _route = scopeguard::guard((), |_| {
            conn.routes.lock().unwrap().remove(&id);
        });
        let mut grant = None;
        let mut encoding = None;
        let body = match prepared {
            Prepared::Small(upload, permit) => {
                upload_body(stream.clone(), id, upload, permit, cancel.clone(), None)
            }
            Prepared::Large(plan, bound) => {
                let ms = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(120000) as u32;
                let data = [
                    &bound.to_be_bytes()[..],
                    &pending.open.tenant.to_be_bytes(),
                    &ms.to_be_bytes(),
                    &[cancel.is_cancelled() as u8],
                ]
                .concat();
                let (tx, rx) = oneshot::channel();
                grant = Some((tx, plan, bound));
                let stop = CancellationToken::new();
                encoding = Some(stop.clone().drop_guard());
                reserve_body(
                    stream.clone(),
                    Frame(RESERVE, id, data.into()),
                    rx,
                    cancel.clone(),
                    stop,
                )
            }
        };
        let _encoding = encoding;
        let mut client = conn.client.clone();
        let req = Request::post(&conn.url).body(body).map_err(|_| invalid())?;
        let started = Instant::now();
        let ack = client.send_request(req);
        tokio::pin!(ack);
        let mut acked = false;
        let mut cancelled = false;
        let mut events = None;
        let mut state = UploadState::Resend(pending);
        loop {
            let delivery = tokio::select! {
                _=cancel.cancelled(),if !cancelled=>{
                    cancelled=true;
                    conn.cancel(id,&stream);
                    continue
                }
                ack=&mut ack,if !acked=>{
                    ensure(ack.is_ok_and(|r|r.status()==200))?;
                    // A control on another stream may have overtaken OPEN.
                    // After this ACK the tunnel has installed the route.
                    if cancelled{conn.cancel(id,&stream);}
                    acked=true;
                    continue
                }
                item=rx.recv()=>item.ok_or_else(invalid)?
            };
            let Delivery(Frame(tag, _, ref data), _, _) = delivery;
            match tag {
                ADMIT => {
                    let pending = state.resend().ok_or_else(invalid)?;
                    let (tx, plan, bound) = grant.take().ok_or_else(invalid)?;
                    if cancel.is_cancelled() {
                        conn.cancel(id, &stream);
                    }
                    let permit = shared
                        .encoded
                        .clone()
                        .try_acquire_many_owned(bound)
                        .map_err(|_| Error::Full)?;
                    tx.send((pending.open.clone(), pending.source.clone(), plan, permit))
                        .map_err(|_| invalid())?;
                }
                REFUSED => {
                    ensure(data.as_ref() == [1] && state.resend().is_some())?;
                    shared.stats.full.fetch_add(1, Relaxed);
                    shared
                        .stats
                        .max_full_us
                        .fetch_max(started.elapsed().as_micros() as u64, Relaxed);
                    return Err(Error::Full);
                }
                MISS | BASE => {
                    pending = match state {
                        UploadState::Resend(p) | UploadState::StoredEarly(p) => p,
                        _ => continue,
                    };
                    if tag == BASE {
                        ensure(
                            may_ask && matches!(pending.open.base, Base::Ask | Base::Named { .. }),
                        )?;
                        shared.stats.bases.fetch_add(1, Relaxed);
                        choice = Choice::Suggested(data.clone());
                    } else {
                        shared.stats.misses.fetch_add(1, Relaxed);
                        if whole {
                            eprintln!("origin-link: repeated whole-body verification failure");
                        }
                        ensure(!whole && !cancel.is_cancelled())?;
                        choice = Choice::Whole;
                    }
                    break;
                }
                READY => {
                    state = state.release();
                    if hit {
                        shared.stats.hits.fetch_add(1, Relaxed);
                    }
                }
                STORED => state = state.stored(data, &shared, volume)?,
                HEADERS => {
                    state = state.release();
                    let (status, headers) = read_response(data)?;
                    let (tx, body) = mpsc::unbounded_channel();
                    events = Some(tx);
                    let mut response = http::Response::new(body);
                    *response.status_mut() = status;
                    *response.headers_mut() = headers;
                    let _ = reply.take().ok_or_else(invalid)?.send(Ok(response));
                }
                CLOSE | EVENT => {
                    let tx = events.as_ref().ok_or_else(invalid)?;
                    let _ = tx.send(delivery);
                    if tag == CLOSE {
                        return Ok(());
                    }
                }
                _ => return Err(Error::Disconnected),
            }
        }
    }
}

fn restore(
    mut rx: mpsc::UnboundedReceiver<Delivery>,
    guard: tokio_util::sync::DropGuard,
) -> reqwest::Body {
    let stream = async_stream::try_stream! {
        let _cancel=guard;
        let mut decoder=ir::Decoder::default();
        let mut buf=vec![];
        loop{
            let Some(Delivery(Frame(tag,_,payload),_local,_global))=rx.recv().await else{
                if !buf.is_empty(){yield Bytes::from(buf);}
                Err(invalid())?;
                break
            };
            if tag==CLOSE{
                if !buf.is_empty(){yield Bytes::from(buf);}
                ensure(payload.as_ref()==[OK])?;
                break
            }
            decoder.decode(&payload,&mut buf)?;
            if buf.len()>=RESPONSE_BATCH||rx.is_empty(){yield Bytes::from(std::mem::take(&mut buf));}
        }
    };
    reqwest::Body::wrap_stream(crate::io_stream(stream))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dedup::write_parts;
    use bytes::Buf;
    use http::Response;
    use hyper::service::service_fn;
    use std::convert::Infallible;

    // Run the real relay upload and downlink demux against a scripted
    // peer. Explicit frame barriers let cancellation race BASE and READY.
    struct Peer {
        relay: Arc<Relay>,
        conn: Arc<Connection>,
        open: mpsc::Receiver<Vec<Frame>>,
        control: mpsc::Receiver<(Bytes, StreamMeter)>,
        data: Bytes,
    }

    impl Peer {
        async fn new() -> Self {
            Self::with_pause(None).await
        }
        async fn with_pause(
            pause: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
        ) -> Self {
            let (client, server) = tokio::io::duplex(128 << 10);
            let (tx, open) = mpsc::channel(8);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let tx = tx.clone();
                    let pause = pause.clone();
                    async move {
                        let mut stream = carrier::upstream(req.into_body());
                        let mut received = vec![];
                        while let Some(frame) = stream.next().await {
                            let frame = frame.unwrap();
                            if let Some(pause) = &pause
                                && frame.0 == OPEN
                                && frame.2[..4] != [0; 4]
                            {
                                // Hold the real h2 receive window closed until
                                // the test drops this request like Outer::cancel.
                                pause.0.notify_one();
                                pause.1.notified().await;
                                break;
                            }
                            if frame.0 == RESERVE {
                                let _ = tx.send(vec![frame]).await;
                            } else {
                                received.push(frame);
                            }
                        }
                        let _ = tx.send(received).await;
                        Ok::<_, Infallible>(Response::new(Body::empty()))
                    }
                });
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(server), service)
                    .await;
            });
            let (client, driver) = Builder::new(TokioExecutor::new())
                .handshake(TokioIo::new(client))
                .await
                .unwrap();
            tokio::spawn(driver);
            let (cancel, control) = mpsc::channel(8);
            let conn = Arc::new(Connection {
                client,
                url: "https://test/upload".into(),
                control: cancel,
                routes: Default::default(),
                stop: CancellationToken::new(),
                next: AtomicU64::new(1),
            });
            let shared = Arc::new(Shared::new(None, LIMIT, &Budget::for_node(usize::MAX, 1)));
            shared.live.send_replace(Some(conn.clone()));
            let relay = Arc::new(Relay {
                shared,
                _stop: CancellationToken::new().drop_guard(),
            });
            Self {
                relay,
                conn,
                open,
                control,
                data: Bytes::from(format!("[\"{}\"]", "x".repeat(100000))),
            }
        }
        fn attempt(
            &self,
            tenant: i64,
            hold: Arc<dyn Send + Sync>,
        ) -> tokio::task::JoinHandle<Reply> {
            let relay = self.relay.clone();
            let attempt = Attempt {
                target: "127.0.0.1:1".parse().unwrap(),
                path: "/v1/chat/completions".parse().unwrap(),
                headers: HeaderMap::new(),
                tenant,
                session: Some(17),
                chunks: vec![self.data.slice(..121), self.data.slice(121..)],
            };
            tokio::spawn(async move { relay.send(attempt, hold).await })
        }
        async fn next(&mut self) -> (u64, Open, Vec<Frame>) {
            let mut frames = self.open.recv().await.unwrap();
            if frames[0].0 == RESERVE {
                self.reply(ADMIT, frames[0].1, Bytes::new());
                frames = self.open.recv().await.unwrap();
            }
            let Frame(OPEN, id, mut bytes) = frames.remove(0) else {
                panic!()
            };
            assert_eq!(
                bytes.get_u32() as usize,
                frames
                    .iter()
                    .filter(|f| f.0 != CANCEL)
                    .map(Frame::len)
                    .sum::<usize>()
            );
            let count = frames.iter().filter(|f| f.0 != CANCEL).count();
            assert_eq!(
                bytes.get_u32() as usize,
                if count == 0 { self.data.len() } else { count }
            );
            let open = Open::decode(&bytes).unwrap();
            assert_eq!(&bytes[..8], &open.tenant.to_be_bytes());
            assert_eq!(open.hash, *blake3::hash(&self.data).as_bytes());
            assert_eq!(open.session, Some(17));
            assert_eq!(open.size, self.data.len());
            assert_eq!(open.target, "127.0.0.1:1".parse().unwrap());
            assert_eq!(open.path, "/v1/chat/completions");
            (id, open, frames)
        }
        fn reply(&self, tag: u8, id: u64, bytes: impl Into<Bytes>) {
            let frame = Frame(tag, id, bytes.into());
            let n = frame.len();
            self.conn.receive(frame, n, &self.relay.shared);
        }
        fn suggest(&self, id: u64) -> u64 {
            let (hash, _, parts) = upload::scan(std::slice::from_ref(&self.data)).unwrap();
            let mut buf = hash.to_vec();
            write_parts(&parts, &mut buf);
            let frame = Frame(BASE, id, buf.into());
            let n = frame.bytes().len();
            self.conn.receive(frame, n, &self.relay.shared);
            n as u64
        }
        fn headers(&self, id: u64) {
            self.reply(
                HEADERS,
                id,
                response(http::StatusCode::OK, &HeaderMap::new()).unwrap(),
            );
        }
    }

    #[tokio::test]
    async fn colliding_part_misses_once_and_the_repaired_hint_copies() {
        use crate::inner::{Inner, Receiver};
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = listener.local_addr().unwrap();
        let (seen, mut requests) = mpsc::unbounded_channel();
        let app = axum::Router::new().fallback(move |body: Bytes| async move {
            seen.send(body).unwrap();
            "ok"
        });
        tokio::spawn(axum::serve(listener, app).into_future());
        let (tx, mut replies) = mpsc::channel(16);
        let mut inner = Receiver::new(Arc::new(Inner::new(vec![target])), tx.clone(), tx);
        let mut peer = Peer::new().await;
        peer.data = Bytes::from(format!(r#"["{}"]"#, "a".repeat(12000)));
        let tenant = 12;
        let old = *blake3::hash(&peer.data).as_bytes();
        for turn in 0..3 {
            if turn == 1 {
                let mut changed = peer.data.to_vec();
                changed[9000] = b'b';
                peer.data = changed.into();
                // Only falsify the cached fingerprint of the large JSON string.
                // Leave the whole digest, common 4 KiB prefix and store intact.
                let new = crate::fingerprint(&peer.data).unwrap();
                let mut hints = peer.relay.shared.hints.lock().unwrap();
                let entry = hints.index.entries.get_mut(&(tenant, old)).unwrap();
                let part = &mut Arc::make_mut(&mut entry.value)[1];
                assert_eq!(part.len, new[1].len);
                assert_ne!(part.hash, new[1].hash);
                part.hash = new[1].hash;
            }
            let before = peer.relay.stats().traffic();
            let task = peer.attempt(tenant, Arc::new(()));
            let mut missed = false;
            loop {
                // Bridge actual relay frames into the real inner and HTTP gate.
                let (id, mut open, body) = peer.next().await;
                assert_eq!(
                    matches!(open.base, Base::Named { .. }),
                    turn != 0 && !missed
                );
                open.target = target.into();
                inner
                    .receive(Frame(OPEN, id, open.encode().unwrap()))
                    .await
                    .unwrap();
                for frame in body {
                    inner.receive(frame).await.unwrap();
                }
                let terminal = loop {
                    let Frame(tag, stream, data) = timeout(Duration::from_secs(5), replies.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(stream, id);
                    peer.reply(tag, id, data);
                    if matches!(tag, MISS | CLOSE) {
                        break tag;
                    }
                };
                if terminal == CLOSE {
                    break;
                }
                assert_eq!(turn, 1);
                assert!(!missed && requests.try_recv().is_err());
                missed = true;
            }
            assert_eq!(missed, turn == 1);
            assert_eq!(task.await.unwrap().unwrap().bytes().await.unwrap(), "ok");
            assert_eq!(requests.recv().await.unwrap(), peer.data);
            assert!(requests.try_recv().is_err());
            let after = peer.relay.stats().traffic();
            assert_eq!(after.copy_bytes > before.copy_bytes, turn != 0);
            assert_eq!(after.resend_bytes > before.resend_bytes, turn == 1);
            assert_eq!(
                after.raw_lit_bytes - before.raw_lit_bytes,
                if turn == 2 { 0 } else { peer.data.len() as u64 }
            );
        }
        assert_eq!(peer.relay.stats().misses.load(Relaxed), 1);
        assert_eq!(peer.relay.stats().hits.load(Relaxed), 1);
    }

    fn open_bytes(id: u64, open: &Open) -> u64 {
        let data = [&[0; 8][..], &open.encode().unwrap()].concat();
        Frame(OPEN, id, data.into()).bytes().len() as u64
    }

    #[tokio::test(start_paused = true)]
    async fn full_before_compression_does_not_take_encoded_credit_or_send_content() {
        let mut peer = Peer::new().await;
        let hold = Arc::new(());
        let task = peer.attempt(12, hold.clone());
        let (id, open, _) = peer.next().await;
        assert_eq!(open.base, Base::Ask);
        let ask = open_bytes(id, &open);
        tokio::time::advance(Duration::from_secs(41)).await;
        // Make even the smallest speculative encoding fail locally.
        let _all = peer
            .relay
            .shared
            .encoded
            .clone()
            .try_acquire_many_owned(256 << 20)
            .unwrap();
        peer.reply(BASE, id, Bytes::new());
        let mut frames = peer.open.recv().await.unwrap();
        assert_eq!(frames.len(), 1);
        let Frame(RESERVE, id, mut data) = frames.remove(0) else {
            panic!()
        };
        assert_eq!(data.len(), 17);
        assert!(data.get_u32() > 100000);
        assert_eq!(data.get_i64(), 12);
        assert_eq!(data.get_u32(), 79000);
        peer.reply(REFUSED, id, vec![1]);
        assert_eq!(task.await.unwrap().unwrap_err(), Error::Full);
        assert_eq!(peer.relay.stats().full.load(Relaxed), 1);
        let t = peer.relay.stats().traffic();
        assert_eq!((t.attempts, t.ask_bytes, t.base_bytes), (1, ask, 3));
        assert_eq!((t.lit_bytes, t.copy_bytes, t.resend_bytes), (0, 0, 0));
        assert_eq!((t.up_control_bytes, t.down_control_bytes), (20, 4));
        assert_eq!(t.before_full_bytes, ask + 20);
        assert_eq!(Arc::strong_count(&hold), 1);
    }

    #[tokio::test]
    async fn cancellation_under_h2_backpressure_returns_encoded_and_source_credit() {
        let pause = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let mut peer = Peer::with_pause(Some(pause.clone())).await;
        let mut raw = vec![0; 5_000_000];
        blake3::Hasher::new().finalize_xof().fill(&mut raw);
        peer.data = raw.into();
        let source = Arc::new(Semaphore::new(1));
        let hold = source.clone().try_acquire_owned().unwrap();
        let task = peer.attempt(1, Arc::new(hold));
        let (ask, _, _) = peer.next().await;
        peer.reply(BASE, ask, Bytes::new());
        let frames = peer.open.recv().await.unwrap();
        let Frame(RESERVE, id, _) = frames[0] else {
            panic!()
        };
        peer.reply(ADMIT, id, Bytes::new());
        pause.0.notified().await;
        let shared = &peer.relay.shared;
        assert!(shared.encoded.available_permits() < 256 << 20);
        assert_eq!(source.available_permits(), 0);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            peer.control.recv().await.unwrap().0,
            Frame::control(CANCEL, id, &[]).bytes()
        );
        peer.reply(CLOSE, id, vec![FAILED]);
        pause.1.notify_one();
        let _slots = shared
            .slots
            .acquire_many(MAX_IN_FLIGHT as u32)
            .await
            .unwrap();
        let _credit = shared.encoded.acquire_many(256 << 20).await.unwrap();
        assert_eq!(shared.metadata.available_permits(), 64 << 20);
        let _source = source.acquire().await.unwrap();
        let t = peer.relay.stats().traffic();
        assert_eq!(t.attempts, 1);
        assert!(t.lit_bytes < t.request_bytes);
        assert_eq!(t.request_bytes, peer.data.len() as u64);
    }

    #[tokio::test]
    async fn cancelled_small_query_reports_cancel_on_reservation_and_releases_source() {
        let mut peer = Peer::new().await;
        let hold = Arc::new(());
        let task = peer.attempt(5, hold.clone());
        let (ask, _, _) = peer.next().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            peer.control.recv().await.unwrap().0,
            Frame::control(CANCEL, ask, &[]).bytes()
        );
        peer.reply(BASE, ask, Bytes::new());
        let frames = peer.open.recv().await.unwrap();
        let Frame(RESERVE, id, data) = &frames[0] else {
            panic!()
        };
        assert_eq!(data[16], 1);
        peer.reply(CLOSE, *id, vec![FAILED]);
        let _all = peer
            .relay
            .shared
            .slots
            .acquire_many(MAX_IN_FLIGHT as u32)
            .await
            .unwrap();
        assert_eq!(Arc::strong_count(&hold), 1);
        assert_eq!(peer.relay.shared.encoded.available_permits(), 256 << 20);
    }

    #[tokio::test]
    async fn base_one_resend_and_ignores_late_frames() {
        let mut peer = Peer::new().await;
        let hold = Arc::new(());
        let task = peer.attempt(1, hold.clone());
        let (id, open, query) = peer.next().await;
        assert_eq!(open.base, Base::Ask);
        assert!(query.is_empty());
        let ask = open_bytes(id, &open);
        let base = peer.suggest(id);
        let (second, open, upload) = peer.next().await;
        assert!(second > id);
        assert_eq!(
            open.base,
            Base::Named {
                name: open.hash,
                replace: false,
                selected: true
            }
        );
        assert_eq!(upload[0].2[0], 1);
        let copy = upload[0].bytes().len() as u64;
        let controls = open_bytes(second, &open) + upload.last().unwrap().bytes().len() as u64;
        peer.reply(CLOSE, id, vec![FAILED]);
        peer.reply(MISS, second, Bytes::new());
        let (third, open, frames) = peer.next().await;
        assert!(third > second);
        assert_eq!(open.base, Base::None);
        let lit = frames
            .iter()
            .filter(|f| f.0 == BODY)
            .map(|f| f.bytes().len() as u64)
            .sum::<u64>();
        let resend =
            20 + open_bytes(third, &open) + lit + frames.last().unwrap().bytes().len() as u64;
        let mut raw = vec![];
        for frame in frames {
            if frame.0 == BODY {
                let data =
                    upload::expand(frame.2, &raw[raw.len().saturating_sub(LIT_PREFIX)..]).unwrap();
                assert_eq!(data[0], 0);
                raw.extend_from_slice(&data[1..]);
            }
        }
        assert_eq!(raw, peer.data);
        assert!(Arc::strong_count(&hold) > 1);
        peer.reply(MISS, third, Bytes::new());
        assert_eq!(task.await.unwrap().unwrap_err(), Error::Disconnected);
        assert_eq!(Arc::strong_count(&hold), 1);
        assert_eq!(peer.conn.next.load(Relaxed), 4);
        let t = peer.relay.stats().traffic();
        assert_eq!((t.attempts, t.ask_bytes, t.base_bytes), (1, ask, base));
        assert_eq!(
            (t.lit_bytes, t.copy_bytes, t.resend_bytes),
            (lit, copy, resend)
        );
        assert_eq!(t.up_control_bytes, controls + resend - lit);
        assert_eq!(t.down_control_bytes, 9); // two MISS and ADMIT
        assert_eq!(t.request_bytes, peer.data.len() as u64);
        assert_eq!(t.raw_lit_bytes, t.request_bytes);
        assert_eq!(t.response_bytes, 0); // late CLOSE for the retired stream
    }

    #[tokio::test]
    async fn interleaved_full_charges_only_its_own_attempt() {
        let mut peer = Peer::new().await;
        peer.conn.next.store(16383, Relaxed);
        let large = peer.attempt(1, Arc::new(()));
        let (ask, open, _) = peer.next().await;
        let first = open_bytes(ask, &open);

        peer.data = "x".repeat(200).into();
        let small = peer.attempt(2, Arc::new(()));
        let (id, open, frames) = peer.next().await;
        assert_eq!(id, 16384);
        let lit = frames
            .iter()
            .filter(|f| f.0 == BODY)
            .map(|f| f.bytes().len() as u64)
            .sum::<u64>();
        let control = open_bytes(id, &open) + frames.last().unwrap().bytes().len() as u64;

        // BASE went out, but the next upload fails locally after ADMIT.
        let _all = peer
            .relay
            .shared
            .encoded
            .clone()
            .acquire_many_owned(256 << 20)
            .await
            .unwrap();
        peer.reply(BASE, ask, Bytes::new());
        let reserve = peer.open.recv().await.unwrap().remove(0);
        assert_eq!(reserve.0, RESERVE);
        peer.reply(ADMIT, reserve.1, Bytes::new());
        assert_eq!(large.await.unwrap().unwrap_err(), Error::Full);
        peer.headers(id);
        peer.reply(CLOSE, id, vec![OK]);
        small.await.unwrap().unwrap().bytes().await.unwrap();

        let t = peer.relay.stats().traffic();
        assert_eq!(t.attempts, 2);
        assert_eq!(t.before_full_bytes, first + reserve.bytes().len() as u64);
        assert_eq!(t.lit_bytes, lit);
        assert_eq!(t.up_control_bytes, control + reserve.bytes().len() as u64);
        assert_eq!(t.ask_bytes, first);
        assert_eq!(t.raw_lit_bytes, 200);
    }

    #[tokio::test]
    async fn local_full_is_an_attempt_with_no_frame_bytes() {
        let peer = Peer::new().await;
        let _all = peer
            .relay
            .shared
            .slots
            .acquire_many(MAX_IN_FLIGHT as u32)
            .await
            .unwrap();
        assert_eq!(
            peer.attempt(1, Arc::new(())).await.unwrap().unwrap_err(),
            Error::Full
        );
        let t = peer.relay.stats().traffic();
        assert_eq!(t.attempts, 1);
        assert_eq!(t.request_bytes, peer.data.len() as u64);
        assert_eq!(
            t.ask_bytes + t.lit_bytes + t.copy_bytes + t.up_control_bytes,
            0
        );
    }

    #[tokio::test]
    async fn disconnect_after_ready_never_reopens_a_released_request() {
        let mut peer = Peer::new().await;
        peer.data = "released".repeat(32).into();
        let task = peer.attempt(1, Arc::new(()));
        let (id, _, _) = peer.next().await;
        peer.reply(READY, id, Bytes::new());
        peer.reply(MISS, id, Bytes::new());
        // Drop the demux senders as on connection loss, before HEADERS.
        peer.conn.routes.lock().unwrap().clear();
        tokio::select! {
            result=task=>assert_eq!(result.unwrap().unwrap_err(), Error::Disconnected),
            _=peer.open.recv()=>panic!("released request was sent twice"),
        }
        assert_eq!(peer.conn.next.load(Relaxed), id + 1);
        assert_eq!(peer.relay.stats().misses.load(Relaxed), 0);
        assert_eq!(peer.relay.shared.metadata.available_permits(), 64 << 20);
        assert!(
            peer.relay
                .shared
                .hints
                .lock()
                .unwrap()
                .index
                .entries
                .is_empty()
        );
        assert!(peer.open.try_recv().is_err());
    }

    #[tokio::test]
    async fn upstream_415_and_428_are_responses_not_link_retries() {
        let mut peer = Peer::new().await;
        peer.data = "small".repeat(32).into();
        for (i, code) in [415, 428].into_iter().enumerate() {
            let task = peer.attempt(1, Arc::new(()));
            let (id, _, _) = peer.next().await;
            peer.reply(READY, id, Bytes::new());
            peer.reply(
                HEADERS,
                id,
                response(http::StatusCode::from_u16(code).unwrap(), &HeaderMap::new()).unwrap(),
            );
            let reply = task.await.unwrap().unwrap();
            assert_eq!(reply.status(), code);
            peer.reply(EVENT, id, vec![0, 0, b'x']);
            peer.reply(CLOSE, id, vec![OK]);
            assert_eq!(reply.bytes().await.unwrap(), "x");
            let t = peer.relay.stats().traffic();
            assert_eq!(t.attempts, i as u64 + 1);
            assert_eq!(t.response_bytes, t.attempts * (5 + 6 + 4));
            assert_eq!(t.down_control_bytes, t.attempts * 3);
            assert_eq!(t.resend_bytes, 0);
        }
        assert_eq!(peer.conn.next.load(Relaxed), 3);
    }

    #[tokio::test]
    async fn cancellation_between_literal_header_and_slice_preserves_frame() {
        let mut raw = vec![0; 8192];
        blake3::Hasher::new().finalize_xof().fill(&mut raw);
        let data = Bytes::from(raw);
        let (hash, points, _) = upload::scan(std::slice::from_ref(&data)).unwrap();
        let open = Open {
            method: http::Method::POST,
            tenant: 1,
            session: None,
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/".parse().unwrap(),
            headers: Default::default(),
            hash,
            size: data.len(),
            base: Base::None,
            points,
        };
        let upload = Upload::encode(
            1,
            &open,
            std::slice::from_ref(&data),
            Plan::full(data.len()),
        )
        .unwrap();
        assert_eq!(upload.body[1].bytes, data);
        let token = CancellationToken::new();
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let stats = Stats::default();
        let meter = StreamMeter {
            meter: Meter::new(&stats, data.len(), None),
            resend: false,
        };
        let mut body =
            upload_body(meter, 1, upload, permit, token.clone(), None).into_data_stream();
        let mut frames = Frames::default();
        for _ in 0..2 {
            frames.push(&body.next().await.unwrap().unwrap());
        }
        assert_eq!(frames.next().unwrap().unwrap().0, OPEN);
        assert!(frames.next().unwrap().is_none());
        token.cancel();
        while let Some(chunk) = body.next().await {
            frames.push(&chunk.unwrap());
        }
        let Frame(BODY, 1, payload) = frames.next().unwrap().unwrap() else {
            panic!()
        };
        assert!(payload[1..] == data[..]);
        drop(body);
        let t = stats.traffic();
        assert_eq!(t.lit_bytes, Frame(BODY, 1, payload).len() as u64);
        assert_eq!(t.raw_lit_bytes, data.len() as u64);
        assert_eq!(frames.next().unwrap().unwrap().0, END);
        assert!(frames.next().unwrap().is_none());
    }
    #[tokio::test]
    async fn cancellation_while_asking_still_sends_the_body_without_retry() {
        let mut peer = Peer::new().await;
        let task = peer.attempt(1, Arc::new(()));
        let (id, _, _) = peer.next().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            peer.control.recv().await.unwrap().0,
            Frame::control(CANCEL, id, &[]).bytes()
        );
        peer.suggest(id);
        let (id, _, frames) = peer.next().await;
        assert_eq!(
            frames.iter().map(|f| f.0).collect::<Vec<_>>(),
            [CANCEL, BODY, END]
        );
        peer.reply(MISS, id, Bytes::new());
        let _all = peer
            .relay
            .shared
            .slots
            .acquire_many(MAX_IN_FLIGHT as u32)
            .await
            .unwrap();
        assert_eq!(peer.conn.next.load(Relaxed), 3);
    }

    #[tokio::test]
    async fn ready_releases_source_and_only_stored_adds_a_tenant_scoped_hint() {
        let mut peer = Peer::new().await;
        let hold = Arc::new(());
        let task = peer.attempt(1, hold.clone());
        let (id, _, _) = peer.next().await;
        peer.reply(BASE, id, Bytes::new());
        let (id, open, _) = peer.next().await;
        peer.reply(READY, id, Bytes::new());
        peer.reply(MISS, id, Bytes::new());
        peer.headers(id);
        let response = task.await.unwrap().unwrap();
        assert_eq!(Arc::strong_count(&hold), 1);
        assert!(peer.relay.shared.metadata.available_permits() < 64 << 20);
        assert!(
            peer.relay
                .shared
                .hints
                .lock()
                .unwrap()
                .index
                .entries
                .is_empty()
        );
        peer.reply(STORED, id, open.hash.to_vec());
        peer.reply(CLOSE, id, vec![OK]);
        response.bytes().await.unwrap();
        for tenant in [1, 2] {
            let task = peer.attempt(tenant, hold.clone());
            let (id, open, _) = peer.next().await;
            assert_eq!(open.tenant, tenant);
            assert_eq!(open.base == Base::Ask, tenant == 2);
            peer.reply(REFUSED, id, vec![1]);
            assert_eq!(task.await.unwrap().unwrap_err(), Error::Full);
        }
    }

    #[tokio::test]
    async fn stored_releases_metadata_before_close() {
        for order in [
            &[READY, STORED, HEADERS][..],
            &[HEADERS, STORED],
            &[STORED, READY, HEADERS],
            &[STORED, HEADERS],
            &[HEADERS, READY, STORED],
        ] {
            for saved in [true, false] {
                let mut peer = Peer::new().await;
                let task = peer.attempt(1, Arc::new(()));
                let (ask, _, _) = peer.next().await;
                peer.reply(BASE, ask, Bytes::new());
                let (id, open, _) = peer.next().await;
                let pool = peer.relay.shared.metadata.clone();
                let cost = (64 << 20) - pool.available_permits();
                // Leave exactly one upload's metadata in the pool.
                let _rest = pool
                    .try_acquire_many(pool.available_permits() as u32)
                    .unwrap();
                for &tag in order {
                    match tag {
                        HEADERS => peer.headers(id),
                        STORED if saved => peer.reply(tag, id, open.hash.to_vec()),
                        _ => peer.reply(tag, id, Bytes::new()),
                    }
                }
                peer.reply(MISS, id, Bytes::new());
                peer.reply(EVENT, id, vec![0, 0, b'x']);
                let mut response = task.await.unwrap().unwrap();
                assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), b"x");
                assert_eq!(pool.available_permits(), cost, "{order:?} saved={saved}");
                assert_eq!(peer.relay.stats().misses.load(Relaxed), 0);
                for tenant in [1, 2] {
                    let next = peer.attempt(tenant, Arc::new(()));
                    let (second, open, _) = peer.next().await;
                    assert_eq!(open.base == Base::Ask, !saved || tenant == 2);
                    peer.reply(REFUSED, second, vec![1]);
                    assert_eq!(next.await.unwrap().unwrap_err(), Error::Full);
                }
                peer.reply(CLOSE, id, vec![OK]);
                response.bytes().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn stored_reports_only_hints_displaced_for_space() {
        let mut peer = Peer::new().await;
        // Room for just one of the peer's 100 kB requests.
        *peer.relay.shared.hints.lock().unwrap() = Hints::new(1750);
        for (tenant, expected) in [(1, 0), (2, 1), (3, 2)] {
            let task = peer.attempt(tenant, Arc::new(()));
            let (id, _, _) = peer.next().await;
            peer.reply(BASE, id, Bytes::new());
            let (id, open, _) = peer.next().await;
            peer.reply(READY, id, Bytes::new());
            peer.reply(STORED, id, open.hash.to_vec());
            peer.headers(id);
            peer.reply(CLOSE, id, vec![OK]);
            task.await.unwrap().unwrap().bytes().await.unwrap();
            assert_eq!(peer.relay.stats().hint_evictions.load(Relaxed), expected);
        }
    }

    #[tokio::test]
    async fn stalled_reader_loses_only_its_own_stream_and_sequence_gaps_fail() {
        let mut peer = Peer::new().await;
        let task = peer.attempt(1, Arc::new(()));
        let (id, _, _) = peer.next().await;
        peer.reply(BASE, id, Bytes::new());
        let (id, _, _) = peer.next().await;
        peer.headers(id);
        let slow = task.await.unwrap().unwrap();
        for seq in 0..70 {
            let mut data = vec![seq, 0];
            data.resize(MAX_RECORD, 1);
            peer.reply(EVENT, id, data);
        }
        assert_eq!(
            peer.control.recv().await.unwrap().0,
            Frame::control(CANCEL, id, &[]).bytes()
        );
        let task = peer.attempt(2, Arc::new(()));
        let (second, _, _) = peer.next().await;
        peer.reply(BASE, second, Bytes::new());
        let (second, _, _) = peer.next().await;
        peer.headers(second);
        let mut fast = task.await.unwrap().unwrap();
        peer.reply(EVENT, second, vec![0, 0, 1]);
        assert_eq!(fast.chunk().await.unwrap().unwrap().as_ref(), [1]);
        peer.reply(EVENT, second, vec![2, 0, 3]);
        peer.reply(CLOSE, second, vec![OK]);
        assert!(fast.chunk().await.is_err());
        assert!(slow.bytes().await.is_err());
    }
}
