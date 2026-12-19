use crate::{
    Body,
    dedup::{Base, MAX_LITERAL, Op},
    ensure, invalid, ir,
    queue::MAX_IN_FLIGHT,
    relay,
    store::Store,
    stream_body,
    wire::*,
};
use bytes::Bytes;
use http::Request;
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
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
    net::TcpStream,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    time::timeout,
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

pub struct Inner {
    pub store: Store,
    pub ready: AtomicBool,
    pub writes: tokio_util::task::TaskTracker,
    allowed: HashSet<SocketAddr>,
    upstream: Upstream,
    uploads: Arc<Semaphore>,
    streams: Arc<Semaphore>,
    readers: Arc<Semaphore>,
}

#[derive(Clone)]
struct Upstream {
    #[cfg(test)]
    dial: Option<SocketAddr>,
    tls: TlsConnector,
    remote_write: Duration,
}

impl Upstream {
    fn write_budget(&self, https: bool, peer: std::net::IpAddr) -> Duration {
        if https || !crate::carrier::private_address(peer) {
            self.remote_write
        } else {
            Duration::from_millis(10)
        }
    }
}

// Independent of the private link CA and client identity.
fn upstream_tls(roots: RootCertStore) -> TlsConnector {
    let mut config =
        ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()
            .expect("aws-lc supports the default TLS versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    TlsConnector::from(Arc::new(config))
}

impl Inner {
    pub fn set_remote_write(&mut self, ms: &str) -> io::Result<()> {
        let ms = ms
            .parse::<std::num::NonZeroU32>()
            .map_err(|_| io::Error::other("expected positive ORIGIN_UPSTREAM_WRITE_MS"))?;
        self.upstream.remote_write = Duration::from_millis(ms.get().into());
        Ok(())
    }

    fn allows(&self, target: &relay::Target) -> bool {
        // A configured IP allowlist never authorizes DNS names, even if
        // they happen to resolve to an allowed address.
        self.allowed.is_empty()
            || target
                .socket()
                .is_some_and(|addr| self.allowed.contains(&addr))
    }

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

    pub fn with_store(targets: Vec<SocketAddr>, store: Store) -> Self {
        Self {
            store,
            ready: AtomicBool::new(false),
            writes: tokio_util::task::TaskTracker::new(),
            // Reserve 32 x 5 MiB for reconstruction and GPU handoff.
            // Queued frames have a separate share so a pending reader
            // cannot consume all permits needed to finish an active one.
            readers: Arc::new(Semaphore::new(32)),
            allowed: targets.into_iter().collect(),
            upstream: Upstream {
                #[cfg(test)]
                dial: None,
                tls: upstream_tls(RootCertStore::from_iter(
                    webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
                )),
                remote_write: Duration::from_secs(1),
            },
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
struct Gate {
    expected: [u8; 32],
    remaining: usize,
    hash: blake3::Hasher,
    last: Option<u8>,
}
impl Gate {
    fn new(open: &Open) -> Self {
        Self {
            expected: open.hash,
            remaining: open.size,
            hash: blake3::Hasher::new(),
            last: None,
        }
    }

    fn literal(&mut self, mut bytes: Bytes) -> io::Result<Bytes> {
        ensure(
            !bytes.is_empty() && bytes.len() <= MAX_LITERAL && bytes.len() <= self.remaining,
            "invalid literal length or remaining body",
        )?;
        self.hash.update(&bytes);
        self.remaining -= bytes.len();
        if self.remaining == 0 {
            self.last = bytes.last().copied();
            bytes.truncate(bytes.len() - 1);
        }
        Ok(bytes)
    }
    fn end(self) -> io::Result<u8> {
        ensure(
            self.remaining == 0 && self.hash.finalize().as_bytes() == &self.expected,
            "END size or digest mismatch",
        )?;
        self.last.ok_or_else(|| invalid("END without final byte"))
    }
}

struct Upload {
    tx: mpsc::Sender<Piece>,
    stop: CancellationToken,
}

type Active = Arc<Mutex<HashMap<u64, CancellationToken>>>;
pub struct Receiver {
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
                if !self.inner.allows(&open.target) {
                    link_log!("refused upstream target outside allowlist stream={id}");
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
                let worker = Worker {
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
                    worker.run(header, writing).await;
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

struct Worker {
    inner: Arc<Inner>,
    open: Open,
    id: u64,
    stop: CancellationToken,
    rx: mpsc::Receiver<Piece>,
    control: mpsc::Sender<Frame>,
    output: mpsc::Sender<Frame>,
    queued: Arc<Semaphore>,
}

enum ResultFrame {
    Control(u8, Bytes),
    Close(u8),
    Gpu(tokio::task::JoinHandle<Option<io::Result<()>>>),
}

impl Worker {
    async fn run(
        self,
        header: OwnedSemaphorePermit,
        writing: tokio_util::task::task_tracker::TaskTrackerToken,
    ) {
        let budget = self.queued.clone();
        let (id, control, output) = (self.id, self.control.clone(), self.output.clone());
        let admission = self.inner.readers.clone().try_acquire_owned();
        let result = match admission {
            Ok(permit) => tokio::task::spawn_blocking(move || {
                let _reader = permit;
                self.process()
            })
            .await
            .unwrap_or(ResultFrame::Close(FAILED)),
            _ => ResultFrame::Close(FULL),
        };
        drop(writing);
        drop(header);
        match result {
            ResultFrame::Control(tag, data) => {
                let _ = enqueue(&control, &budget, Frame(tag, id, data)).await;
            }
            ResultFrame::Close(code) => {
                let _ = control.send(Frame(CLOSE, id, vec![code].into())).await;
            }
            ResultFrame::Gpu(task) => {
                // The terminal frame must follow STORED even for an
                // upstream that answers immediately.
                let code = if matches!(task.await, Ok(Some(Ok(())))) {
                    OK
                } else {
                    FAILED
                };
                let _ = output.send(Frame(CLOSE, id, vec![code].into())).await;
            }
        }
    }

    fn process(mut self) -> ResultFrame {
        let suggest = || match self.inner.store.best(&self.open) {
            Some(reply) => ResultFrame::Control(BASE, reply),
            None => ResultFrame::Close(FULL),
        };
        let miss = || ResultFrame::Control(MISS, Bytes::new());
        if self.open.base == Base::Ask {
            return suggest();
        }
        // An empty request has no final byte to withhold. Verify END before
        // even starting HTTP, and never put an empty entry in the store.
        let write = if self.open.size == 0 {
            if !self
                .rx
                .blocking_recv()
                .is_some_and(|p| p.end && p.data.is_empty())
            {
                return miss();
            }
            None
        } else {
            match self.inner.store.begin(&self.open) {
                Err(_) => return miss(),
                Ok(None) if matches!(self.open.base, Base::Named { selected: true, .. }) => {
                    return miss();
                }
                Ok(None) => return suggest(),
                Ok(Some(write)) => Some(write),
            }
        };
        let (tx, rx) = mpsc::channel(16);
        let (stop, output, open, id) = (
            self.stop.clone(),
            self.output.clone(),
            self.open.clone(),
            self.id,
        );
        let queued = self.queued.clone();
        let (connected, pending) = oneshot::channel();
        let mut budget = WriteBudget::Connecting(pending);
        let upstream = self.inner.upstream.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                biased;
                _=stop.cancelled()=>None,
                done=gpu(open,id,rx,&output,&queued,upstream,connected)=>Some(done),
            }
        });
        let Some(mut write) = write else {
            drop(tx);
            let _ = self
                .control
                .blocking_send(Frame::control(READY, self.id, &[]));
            return ResultFrame::Gpu(task);
        };
        let abort = scopeguard::guard(self.stop.clone(), |token| token.cancel());
        let mut gate = Gate::new(&self.open);
        let mut prefix = std::collections::VecDeque::with_capacity(LIT_PREFIX);
        let mut failure = None;
        let mut send = |bytes: Bytes| {
            if bytes.is_empty() || self.stop.is_cancelled() {
                return Ok(false);
            }
            let permit = match tx.try_reserve() {
                Ok(permit) => permit,
                Err(mpsc::error::TrySendError::Closed(_)) if self.stop.is_cancelled() => {
                    return Ok(false);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => return Err(FAILED),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    let wait = tokio::runtime::Handle::current().block_on(reserve_gpu(
                        &tx,
                        &self.stop,
                        &mut budget,
                    ))?;
                    let Some(permit) = wait else { return Ok(false) };
                    permit
                }
            };
            // Release point: after all waits, immediately before the
            // infallible handoff. Cancellation during a wait wins.
            if self.stop.is_cancelled() {
                return Ok(false);
            }
            permit.send(bytes);
            Ok(true)
        };
        loop {
            let Some(piece) = self.rx.blocking_recv() else {
                // The upload sender was dropped without END at the
                // handover deadline. No byte can pass the final gate.
                return miss();
            };
            if piece.end {
                if !piece.data.is_empty() {
                    return miss();
                }
                break;
            }
            let Ok(data) = crate::upload::expand(piece.data, prefix.make_contiguous()) else {
                return miss();
            };
            let Ok(op) = Op::decode(&data) else {
                return miss();
            };
            // Only the tail of a long COPY can be referenced by the next LIT.
            let mut skip = match op {
                Op::Copy(_, n) => (n as usize).saturating_sub(LIT_PREFIX),
                Op::Lit(..) => 0,
            };
            let mut emit = |b: &[u8]| -> io::Result<()> {
                let tail = &b[skip.min(b.len())..];
                skip = skip.saturating_sub(b.len());
                prefix.drain(..(prefix.len() + tail.len()).saturating_sub(LIT_PREFIX));
                prefix.extend(tail);
                for chunk in b.chunks(MAX_LITERAL) {
                    if let Err(code) = send(gate.literal(Bytes::copy_from_slice(chunk))?) {
                        failure = Some(code);
                        return Err(invalid("upstream body delivery failed"));
                    }
                }
                Ok(())
            };
            let result = match op {
                Op::Lit(..) => {
                    write.append(&data[1..]);
                    emit(&data[1..])
                }
                Op::Copy(at, len) => write.copy(at, len, emit),
            };
            if result.is_err() {
                return match failure {
                    Some(FULL) => ResultFrame::Close(FULL),
                    Some(_) => {
                        let _ = scopeguard::ScopeGuard::into_inner(abort);
                        ResultFrame::Gpu(task)
                    }
                    None => miss(),
                };
            }
        }
        let Ok(last) = gate.end() else { return miss() };
        if !self.stop.is_cancelled() {
            match send(vec![last].into()) {
                Err(FULL) => return ResultFrame::Close(FULL),
                Err(_) => {
                    let _ = scopeguard::ScopeGuard::into_inner(abort);
                    return ResultFrame::Gpu(task);
                }
                Ok(true) => {
                    let _ = self
                        .control
                        .blocking_send(Frame::control(READY, self.id, &[]));
                }
                _ => {}
            }
        }
        drop(tx);
        let _ = scopeguard::ScopeGuard::into_inner(abort);
        let _ = self
            .control
            .blocking_send(Frame(STORED, self.id, write.commit()));
        ResultFrame::Gpu(task)
    }
}

enum WriteBudget {
    Connecting(oneshot::Receiver<Duration>),
    Ready(Duration),
}

async fn reserve_gpu<'a>(
    tx: &'a mpsc::Sender<Bytes>,
    stop: &CancellationToken,
    budget: &mut WriteBudget,
) -> Result<Option<mpsc::Permit<'a, Bytes>>, u8> {
    // A single COPY can fill all 16 slots before DNS/TCP/TLS completes.
    // Connect already has a deadline. Start timing stalls once the writer
    // can consume HTTP bytes, using the actual peer for named targets.
    let limit = match budget {
        WriteBudget::Ready(limit) => *limit,
        WriteBudget::Connecting(ready) => {
            let limit = tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(None),
                result = ready => match result {
                    Ok(limit) => limit,
                    Err(_) if stop.is_cancelled() => return Ok(None),
                    Err(_) => return Err(FAILED),
                },
            };
            *budget = WriteBudget::Ready(limit);
            limit
        }
    };
    tokio::select! {
        biased;
        _=stop.cancelled()=>Ok(None),
        result=timeout(limit,tx.reserve())=>match result{
            Ok(Ok(permit))=>Ok(Some(permit)),
            _ if stop.is_cancelled()=>Ok(None),
            Ok(Err(_))=>Err(FAILED),
            Err(_)=>Err(FULL)
        }
    }
}

// A highly compressible upload can expand faster than the LAN writer
// gets scheduled. Bound the handoff wait to half the 20 ms queue budget,
// then fail that stream instead of waiting for a stalled GPU.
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
    mut frame: Frame,
) -> io::Result<()> {
    let charge = budget
        .clone()
        .acquire_many_owned(frame.len() as u32)
        .await
        .map_err(|_| invalid("response byte budget closed"))?;
    frame.2 = crate::held_bytes(frame.2, charge);
    output
        .send(frame)
        .await
        .map_err(|_| invalid("response channel closed"))
}

// One HTTP/1 connection per attempt. The driver is dropped on every abort,
// so a partial body can never be followed by another request on this socket.
async fn gpu(
    open: Open,
    id: u64,
    rx: mpsc::Receiver<Bytes>,
    output: &mpsc::Sender<Frame>,
    queued: &Arc<Semaphore>,
    upstream: Upstream,
    connected: oneshot::Sender<Duration>,
) -> io::Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let host = open.target.host();
    let socket = tokio::time::timeout_at(deadline, async {
        #[cfg(test)]
        if let Some(addr) = upstream.dial {
            return TcpStream::connect(addr).await;
        }
        match open.target.socket() {
            Some(addr) => TcpStream::connect(addr).await,
            None => TcpStream::connect((host, open.target.port())).await,
        }
    })
    .await??;
    socket.set_nodelay(true)?;
    // Abort a partial HTTP/1 body with RST, including over TLS.
    socket2::SockRef::from(&socket).set_linger(Some(Duration::ZERO))?;
    let limit = upstream.write_budget(open.target.https(), socket.peer_addr()?.ip());
    if open.target.https() {
        let name = ServerName::try_from(host)
            .map_err(|_| invalid("invalid upstream TLS name"))?
            .to_owned();
        let stream =
            tokio::time::timeout_at(deadline, upstream.tls.connect(name, socket)).await??;
        let _ = connected.send(limit);
        http1(stream, open, id, rx, output, queued).await
    } else {
        let _ = connected.send(limit);
        http1(socket, open, id, rx, output, queued).await
    }
}

async fn http1(
    socket: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    open: Open,
    id: u64,
    mut rx: mpsc::Receiver<Bytes>,
    output: &mpsc::Sender<Frame>,
    queued: &Arc<Semaphore>,
) -> io::Result<()> {
    let (mut client, conn) = hyper::client::conn::http1::Builder::new()
        .max_buf_size(64 * 1024)
        .handshake(TokioIo::new(socket))
        .await
        .map_err(|_| invalid("upstream HTTP/1 handshake failed"))?;
    let body = if open.size == 0 {
        Body::default()
    } else {
        stream_body(async_stream::try_stream! {
            let mut left=open.size;
            while let Some(bytes)=rx.recv().await{
                left-=bytes.len();
                yield bytes;
            }
            ensure(left==0, "truncated upstream request body")?;
        })
    };
    let mut request = Request::builder()
        .method(open.method)
        .uri(open.path.as_str())
        .body(body)
        .map_err(|_| invalid("invalid upstream request"))?;
    *request.headers_mut() = open.headers;
    request.headers_mut().insert(
        "host",
        open.target
            .authority()
            .parse()
            .map_err(|_| invalid("invalid upstream Host header"))?,
    );
    if open.size == 0
        && matches!(
            *request.method(),
            http::Method::GET
                | http::Method::HEAD
                | http::Method::DELETE
                | http::Method::OPTIONS
                | http::Method::TRACE
        )
    {
        request.headers_mut().remove("content-length");
    } else {
        request
            .headers_mut()
            .insert("content-length", open.size.into());
    }
    // Poll the driver and its single consumer together. A completed driver
    // may still have queued response bytes or a body error to deliver.
    let response = async {
        let reply = client
            .send_request(request)
            .await
            .map_err(|_| invalid("upstream HTTP/1 request failed"))?;
        forward(reply, id, output, queued).await
    };
    tokio::pin!(response);
    tokio::select! {
        biased;
        _=conn=>response.await,
        result=&mut response=>result,
    }
}

async fn forward(
    reply: http::Response<hyper::body::Incoming>,
    id: u64,
    output: &mpsc::Sender<Frame>,
    queued: &Arc<Semaphore>,
) -> io::Result<()> {
    let (mut parts, mut body) = reply.into_parts();
    relay::strip_hop_headers(&mut parts.headers);
    let sse = parts.status.is_success() && relay::is_sse(&parts.headers);
    enqueue(
        output,
        queued,
        Frame(HEADERS, id, response(parts.status, &parts.headers)?),
    )
    .await?;
    let mut encoder = ir::Encoder::default();
    let mut records = Vec::new();

    loop {
        let item = body.frame().await;
        match item {
            Some(Ok(frame)) => {
                let Ok(data) = frame.into_data() else {
                    continue;
                };
                for chunk in data.chunks(MAX_RECORD) {
                    encoder.push(chunk, sse, &mut records);
                    for bytes in records.drain(..) {
                        enqueue(output, queued, Frame(EVENT, id, bytes)).await?;
                    }
                }
            }
            end => {
                encoder.flush(&mut records);
                for bytes in records {
                    enqueue(output, queued, Frame(EVENT, id, bytes)).await?;
                }
                return ensure(end.is_none(), "upstream response body failed");
            }
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cancellation;

#[cfg(test)]
mod differential;

#[cfg(test)]
mod lookup;

#[cfg(test)]
mod gate_tests;
