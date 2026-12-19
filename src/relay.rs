//! In-process gateway relay. Only the final scatter/gather bytes participate
//! in dedup. One mTLS connection per tunnel, across all gateway runtimes.
use crate::{
    Body, Tls, Volume,
    carrier::{self, PATH, RESPONSE_BATCH, UPLOAD},
    dedup::{Base, Name, Parts, Plan, Points, read_parts},
    ensure,
    hints::{Hints, LIMIT},
    invalid, ir, now,
    queue::{MAX_IN_FLIGHT, UPLOAD_BLOCK},
    stream_body,
    upload::{self, Upload},
    wire::*,
};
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
            _ => return Err(invalid("unexpected STORED")),
        };
        if !data.is_empty() {
            ensure(data == hint.hash, "STORED digest mismatch")?;
            let mut hints = shared.hints.lock().unwrap();
            if hints.volume == volume {
                let evicted = hints.stored(
                    hint.tenant,
                    hint.hash,
                    hint.points,
                    hint.parts,
                    hint.replaced,
                    now,
                );
                shared.stats.hint_evictions.fetch_add(evicted, Relaxed);
            }
        }
        Ok(next)
    }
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
            link_log!("hint snapshot write failed");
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
            ensure(
                stream.get_ref().1.alpn_protocol() == Some(b"h2"),
                "outer did not negotiate h2",
            )?;
            let (mut client, driver) = Builder::new(TokioExecutor::new())
                .timer(TokioTimer::new())
                .initial_stream_window_size(2 << 20)
                .initial_connection_window_size(2 << 20)
                .max_send_buf_size(32 << 10)
                .keep_alive_interval(Duration::from_secs(1))
                .keep_alive_timeout(Duration::from_secs(3))
                .handshake(TokioIo::new(stream))
                .await
                .map_err(|_| invalid("outer h2 handshake failed"))?;
            let driver = scopeguard::guard(tokio::spawn(driver), |d| d.abort());
            let (control, mut rx) = mpsc::channel::<(Bytes, StreamMeter)>(MAX_IN_FLIGHT);
            let body = stream_body(async_stream::try_stream! {
                yield Frame::control(HELLO,0,RELAY).bytes();
                while let Some((bytes,meter))=rx.recv().await{
                    meter.control(bytes.len(),false);
                    drop(meter);
                    yield bytes
                }
            });
            let request = Request::post(format!("https://{addr}{PATH}"))
                .body(body)
                .map_err(|_| invalid("invalid relay control request"))?;
            let response = client
                .send_request(request)
                .await
                .map_err(|_| invalid("relay control POST failed"))?;
            ensure(response.status() == 200, "relay control POST rejected")?;
            let mut frames = carrier::decode(
                response
                    .into_body()
                    .into_data_stream()
                    .map(|r| r.map_err(|_| invalid("relay downlink read failed")))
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
            let (frame, size) = item.ok_or_else(|| invalid("relay downlink closed"))??;
            if frame.0 == STALL {
                ensure(
                    frame.1 == 0 && frame.2.is_empty(),
                    "invalid STALL stream id or payload",
                )?;
                self.stats.outer_stalls.fetch_add(1, Relaxed);
            } else if frame.0 == HELLO {
                ensure(
                    frame.1 == 0 && frame.2.starts_with(OUTER) && frame.2.len() == 18,
                    "invalid outer HELLO",
                )?;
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
    pub async fn ready(&self) -> io::Result<()> {
        self.shared
            .live
            .subscribe()
            .wait_for(|c| c.is_some())
            .await
            .map_err(|_| invalid("relay readiness channel closed"))?;
        Ok(())
    }
    pub fn stats(&self) -> &Stats {
        &self.shared.stats
    }
    pub async fn save(&self) {
        self.shared.save().await
    }
    pub async fn send(&self, attempt: Attempt, hold: Arc<dyn Send + Sync>) -> Reply {
        self.send_until(attempt, hold, Instant::now() + crate::MAX_UPLOAD_TIME, None)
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
        Ok(response.map(|rx| restore(rx, guard)))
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
                .map(|data| crate::held_bytes(data, hold.clone()))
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
            let candidate = shared
                .hints
                .lock()
                .unwrap()
                .best(open.tenant, &open.points, now());
            Plan::choose(open.hash, &pending.parts, candidate, false)
        }
        Choice::Suggested(data) => {
            let candidate = if data.is_empty() {
                None
            } else {
                Some((
                    *data
                        .first_chunk()
                        .ok_or_else(|| invalid("truncated BASE name"))?,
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
    stream_body(async_stream::try_stream! {
        let id = reserve.1;
        meter.control(reserve.len(),false);
        yield reserve.bytes();
        let Ok((open, source, plan, permit)) = grant.await else { return };
        let work = stop.clone();
        let result = tokio::task::spawn_blocking(move || {
            Upload::encode_until(id, &open, &source, plan, &work)
        }).await.map_err(|_| invalid("upload encoding task failed"))?;
        let mut body = upload_body(meter, id, result?, permit, cancel, Some(stop)).into_data_stream();
        while let Some(bytes) = body.next().await {
            yield bytes?;
        }
    })
}

fn upload_body(
    meter: StreamMeter,
    id: u64,
    upload: Upload,
    permit: OwnedSemaphorePermit,
    token: CancellationToken,
    stop: Option<CancellationToken>,
) -> Body {
    stream_body(async_stream::try_stream! {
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
    })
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
            .map_err(|_| invalid("request preparation task failed"))??;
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
                .map_err(|_| invalid("upload preparation task failed"))??;
        pending = next;
        let hit = matches!(pending.open.base, Base::Named { .. });
        let (tx, mut rx) = mpsc::unbounded_channel();
        {
            let mut routes = conn.routes.lock().unwrap();
            ensure(!conn.stop.is_cancelled(), "relay connection stopped")?;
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
                    .min(crate::MAX_UPLOAD_TIME.as_millis()) as u32;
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
        let req = Request::post(&conn.url)
            .body(body)
            .map_err(|_| invalid("invalid upload POST"))?;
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
                    ensure(ack.is_ok_and(|r|r.status()==200), "upload POST failed or rejected")?;
                    // A control on another stream may have overtaken OPEN.
                    // After this ACK the tunnel has installed the route.
                    if cancelled{conn.cancel(id,&stream);}
                    acked=true;
                    continue
                }
                item=rx.recv()=>item.ok_or_else(|| invalid("upload reply channel closed"))?
            };
            let Delivery(Frame(tag, _, ref data), _, _) = delivery;
            match tag {
                ADMIT => {
                    let pending = state
                        .resend()
                        .ok_or_else(|| invalid("ADMIT after release"))?;
                    let (tx, plan, bound) = grant
                        .take()
                        .ok_or_else(|| invalid("ADMIT without RESERVE"))?;
                    if cancel.is_cancelled() {
                        conn.cancel(id, &stream);
                    }
                    let permit = shared
                        .encoded
                        .clone()
                        .try_acquire_many_owned(bound)
                        .map_err(|_| Error::Full)?;
                    tx.send((pending.open.clone(), pending.source.clone(), plan, permit))
                        .map_err(|_| invalid("ADMIT channel closed"))?;
                }
                REFUSED => {
                    ensure(
                        data.as_ref() == [1] && state.resend().is_some(),
                        "invalid REFUSED payload or state",
                    )?;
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
                            "unexpected BASE",
                        )?;
                        shared.stats.bases.fetch_add(1, Relaxed);
                        choice = Choice::Suggested(data.clone());
                    } else {
                        shared.stats.misses.fetch_add(1, Relaxed);
                        if whole {
                            link_log!("repeated whole-body verification failure");
                        }
                        ensure(
                            !whole && !cancel.is_cancelled(),
                            "MISS after resend or cancellation",
                        )?;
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
                    let _ = reply
                        .take()
                        .ok_or_else(|| invalid("duplicate HEADERS"))?
                        .send(Ok(response));
                }
                CLOSE | EVENT => {
                    let tx = events
                        .as_ref()
                        .ok_or_else(|| invalid("EVENT or CLOSE before HEADERS"))?;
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
