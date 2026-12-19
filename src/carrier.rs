mod generation;
use crate::{
    FLUSH, ensure,
    index::Volume,
    inner::{Inner, Receiver},
    invalid, io_stream,
    outer::{Outer, Session, Settings},
    queue::{MAX_IN_FLIGHT, TEST_SMALL_QUEUES},
    wire::*,
};
use axum::body::Body;
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
pub use generation::{inner_worker, run_inner};
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
};
use std::{
    io::{self, Write},
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc},
    time::{Instant, sleep, timeout},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use zstd::stream::raw::{Decoder, Operation};

pub const PATH: &str = "/link/v7";
pub const RESPONSE_BATCH: usize = if TEST_SMALL_QUEUES { 4096 } else { 64 * 1024 };

const WINDOW: u32 = 2 << 20;
const CONNECT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
pub struct Compression {
    pub level: i32,
    pub window_log: u32,
}
impl Default for Compression {
    fn default() -> Self {
        Self {
            level: 3,
            window_log: 20,
        }
    }
}
impl Compression {
    pub(crate) fn encoder(self) -> io::Result<Encoder> {
        ensure((10..=23).contains(&self.window_log))?;
        let mut z = zstd::stream::write::Encoder::new(Vec::new(), self.level)?;
        z.window_log(self.window_log)?;
        Ok(Encoder(z))
    }
}
pub(crate) struct Encoder(zstd::stream::write::Encoder<'static, Vec<u8>>);
impl Encoder {
    pub fn compress(&mut self, input: &[u8]) -> io::Result<Bytes> {
        self.0.write_all(input)?;
        self.0.flush()?;
        Ok(std::mem::take(self.0.get_mut()).into())
    }
}

pub struct Tls {
    pub roots: RootCertStore,
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
}
impl Tls {
    pub fn load(ca: &str, cert: &str, key: &str) -> io::Result<Self> {
        rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
        let mut roots = RootCertStore::empty();
        for root in CertificateDer::pem_file_iter(ca).map_err(io::Error::other)? {
            roots
                .add(root.map_err(io::Error::other)?)
                .map_err(io::Error::other)?;
        }
        Ok(Self {
            roots,
            chain: CertificateDer::pem_file_iter(cert)
                .map_err(io::Error::other)?
                .collect::<Result<_, _>>()
                .map_err(io::Error::other)?,
            key: PrivateKeyDer::from_pem_file(key).map_err(io::Error::other)?,
        })
    }
    pub fn client(self) -> io::Result<TlsConnector> {
        let mut config = ClientConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_root_certificates(self.roots)
        .with_client_auth_cert(self.chain, self.key)
        .map_err(io::Error::other)?;
        // One OPEN must fit in the initial TCP congestion window even
        // when immediately followed by a 16 KiB literal DATA frame.
        config.max_fragment_size = Some(8192);
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(TlsConnector::from(Arc::new(config)))
    }
    fn server(self) -> io::Result<TlsAcceptor> {
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(self.roots),
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .build()
        .map_err(io::Error::other)?;
        let mut config = ServerConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_client_cert_verifier(verifier)
        .with_single_cert(self.chain, self.key)
        .map_err(io::Error::other)?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(TlsAcceptor::from(Arc::new(config)))
    }
}

fn socket(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    socket2::SockRef::from(stream).set_tcp_notsent_lowat(32 * 1024)
}

fn server() -> hyper::server::conn::http2::Builder<TokioExecutor> {
    let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
    builder
        .timer(TokioTimer::new())
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(WINDOW)
        .max_send_buf_size(32 * 1024)
        .keep_alive_interval(Duration::from_secs(20))
        .keep_alive_timeout(CONNECT);
    builder
}

pub fn charged(data: Bytes, permit: tokio::sync::OwnedSemaphorePermit) -> Bytes {
    struct Charged(Bytes, #[allow(dead_code)] tokio::sync::OwnedSemaphorePermit);
    impl AsRef<[u8]> for Charged {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    Bytes::from_owner(Charged(data, permit))
}

pub fn upstream(body: Incoming) -> BoxStream<'static, io::Result<Frame>> {
    parse(body.into_data_stream().map(|r| r.map_err(|_| invalid())))
}

fn parse(
    mut body: impl futures_util::Stream<Item = io::Result<Bytes>> + Unpin + Send + 'static,
) -> BoxStream<'static, io::Result<Frame>> {
    async_stream::try_stream! {
        let mut frames=Frames::default();
        while let Some(bytes)=body.next().await{
            frames.push(&bytes?);
            while let Some(frame)=frames.next()?{yield frame}
        }
    }
    .boxed()
}

pub fn decode(
    mut body: BoxStream<'static, io::Result<Bytes>>,
) -> BoxStream<'static, io::Result<(Frame, usize)>> {
    async_stream::try_stream! {
        let mut unpack=crate::deltas::Unpack::default();
        let mut decoder=Decoder::new()?;
        decoder.set_parameter(zstd::stream::raw::DParameter::WindowLogMax(23))?;
        let mut buf=vec![0;RESPONSE_BATCH];
        let mut frames=Frames::default();
        while let Some(bytes)=body.next().await {
            let bytes=bytes?;
            let mut data=&bytes[..];
            loop {
                let step=decoder.run_on_buffers(data,&mut buf)?;
                data=&data[step.bytes_read..];
                frames.push(&buf[..step.bytes_written]);
                while let Some(frame)=unpack.next(&mut frames)?{yield frame}
                if data.is_empty() && step.bytes_written<buf.len(){break}
                ensure(step.bytes_read+step.bytes_written>0)?;
                tokio::task::yield_now().await;
            }
        }
    }
    .boxed()
}

pub async fn hello(
    mut stream: impl futures_util::Stream<Item = io::Result<Frame>> + Unpin,
    role: &[u8],
    volume: bool,
) -> io::Result<Bytes> {
    let frame = timeout(CONNECT, stream.next())
        .await?
        .ok_or_else(invalid)??;
    ensure(
        frame.0 == HELLO
            && frame.1 == 0
            && frame.2.starts_with(role)
            && frame.2.len() == if volume { 18 } else { 2 },
    )?;
    Ok(frame.2.slice(2..))
}

struct Downstream {
    control: mpsc::Receiver<Frame>,
    data: mpsc::Receiver<Frame>,
}
impl Downstream {
    async fn next(&mut self) -> Option<Frame> {
        // Only independent controls bypass queued events. A GPU's CLOSE
        // always shares the FIFO of that stream's HEADERS and EVENTs.
        tokio::select! {
            biased;
            Some(frame)=self.control.recv()=>Some(frame),
            Some(frame)=self.data.recv()=>Some(frame),
            else=>None,
        }
    }
}

fn downstream(mut rx: Downstream, config: Compression, volume: Option<Volume>) -> Body {
    Body::from_stream(io_stream(async_stream::try_stream! {
        let mut z=config.encoder()?;
        let mut pack=crate::deltas::Pack::default();
        let mut batch=Vec::new();
        let mut buf=Vec::with_capacity(RESPONSE_BATCH*2);
        if let Some(volume)=volume{
            Frame(HELLO,0,[INNER,&volume].concat().into()).write(&mut buf);
            yield z.compress(&buf)?;
        }
        while let Some(mut frame)=rx.next().await {
            buf.clear();
            let deadline=Instant::now()+FLUSH;
            let mut size=0;
            loop {
                let immediate=matches!(frame.0,REFUSED|HELLO|ADMIT);
                size+=frame.len();
                batch.push(frame);
                if immediate || size>=RESPONSE_BATCH || Instant::now()>=deadline {break}
                let Ok(Some(ready))=tokio::time::timeout_at(deadline,rx.next()).await else{break};
                frame=ready;
            }
            pack.write(&mut batch,&mut buf)?;
            batch.clear();
            yield z.compress(&buf)?;
        }
    }))
}

trait Transport: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Transport for T {}

pub async fn serve_inner(
    addr: SocketAddr,
    targets: Vec<SocketAddr>,
    tls: Option<(Tls, String)>,
    config: Compression,
    root: std::path::PathBuf,
) -> io::Result<()> {
    generation::serve(addr, targets, tls, config, root, false).await
}

pub(crate) fn private_address(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_link_local()
                || v4.is_loopback()
                || matches!(v4.octets(), [100, 64..=127, _, _])
        }
        IpAddr::V6(v6) => v6.is_unique_local() || v6.is_unicast_link_local() || v6.is_loopback(),
    }
}

// --tunnel asserts an encrypted, authenticated path. Also reject accidental
// exposure on public or wildcard addresses, even if the firewall is absent.
fn check_wan(addr: SocketAddr, mtls: bool) -> io::Result<()> {
    let ip = addr.ip().to_canonical();
    if ip.is_unspecified() || addr.port() == 0 || !mtls && !private_address(ip) {
        return Err(io::Error::other(
            "expected a specific WAN IP:port, private tunnel address required for --tunnel",
        ));
    }
    Ok(())
}

fn wan_socket(tcp: &TcpStream) -> io::Result<()> {
    socket(tcp)?;
    let _ = socket2::SockRef::from(tcp).set_tcp_congestion(b"bbr");
    Ok(())
}

fn incoming(mut body: h2::RecvStream) -> BoxStream<'static, io::Result<Bytes>> {
    async_stream::try_stream! {
        while let Some(bytes)=body.data().await {
            let bytes=bytes.map_err(|_|invalid())?;
            body.flow_control().release_capacity(bytes.len()).map_err(|_|invalid())?;
            yield bytes
        }
    }
    .boxed()
}

const LANE: &str = "origin-lane";
const RETRY: Duration = Duration::from_millis(100);
const MAX_RETRY: Duration = Duration::from_secs(2);

async fn dial(
    addr: SocketAddr,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    config: Compression,
    inner: generation::Bridge,
    lane: usize,
) {
    let mut delay = RETRY;
    loop {
        eprintln!("origin-link: WAN lane={lane} dialing {addr}");
        let result = connect(addr, tls.clone(), config, inner.clone(), lane, &mut delay).await;
        eprintln!(
            "origin-link: WAN lane={lane} offline reason={} retry_ms={}",
            result
                .err()
                .map_or_else(|| "closed".into(), |e| e.to_string()),
            delay.as_millis()
        );
        sleep(delay).await;
        delay = (delay * 2).min(MAX_RETRY);
    }
}

// TCP/TLS client, h2 server. Keep the one POST, its heartbeat and its
// session in the same scope so even a stream-only reset forces a redial.
async fn connect(
    addr: SocketAddr,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    config: Compression,
    inner: generation::Bridge,
    lane: usize,
    delay: &mut Duration,
) -> io::Result<()> {
    let (mut driver, mut input, mut output) = timeout(DEAD, async {
        let tcp = TcpStream::connect(addr).await?;
        wan_socket(&tcp)?;
        let stream: Box<dyn Transport> = if let Some((tls, name)) = tls {
            let stream = tls.connect(name, tcp).await?;
            ensure(stream.get_ref().1.alpn_protocol() == Some(b"h2"))?;
            Box::new(stream)
        } else {
            Box::new(tcp)
        };
        let mut driver = h2::server::Builder::new()
            .initial_window_size(WINDOW)
            .initial_connection_window_size(WINDOW)
            .max_send_buffer_size(32 * 1024)
            .max_concurrent_streams(1)
            .handshake(stream)
            .await
            .map_err(|_| invalid())?;
        let (request, mut respond) = driver
            .accept()
            .await
            .ok_or_else(invalid)?
            .map_err(|_| invalid())?;
        ensure(request.uri().path() == PATH && request.method() == http::Method::POST)?;
        let response = Response::builder().header(LANE, lane).body(()).unwrap();
        let output = respond
            .send_response(response, false)
            .map_err(|_| invalid())?;
        Ok::<_, io::Error>((driver, parse(incoming(request.into_body())), output))
    })
    .await??;
    let ping = driver.ping_pong().ok_or_else(invalid)?;
    let (tx, priority, queues) = generation::wan_queues();
    let mut body = downstream(queues, config, Some(inner.volume)).into_data_stream();
    let receive = async {
        timeout(DEAD, hello(&mut input, OUTER, false)).await??;
        *delay = RETRY;
        eprintln!("origin-link: WAN lane={lane} online");
        inner.session(tx, priority).run(input).await
    };
    let send = async {
        while let Some(bytes) = body.next().await {
            let mut bytes = bytes.map_err(|_| invalid())?;
            while !bytes.is_empty() {
                output.reserve_capacity(bytes.len());
                let n = std::future::poll_fn(|cx| output.poll_capacity(cx))
                    .await
                    .ok_or_else(invalid)?
                    .map_err(|_| invalid())?;
                output
                    .send_data(bytes.split_to(n.min(bytes.len())), false)
                    .map_err(|_| invalid())?;
            }
        }
        Ok(())
    };
    tokio::select! {
        _=driver.accept()=>Err(invalid()),
        r=heartbeat(ping)=>r,
        r=receive=>r,
        r=send=>r,
    }
}

const PING: Duration = Duration::from_secs(1);
const DEAD: Duration = Duration::from_secs(3);

async fn heartbeat(mut ping: h2::PingPong) -> io::Result<()> {
    let mut tick = tokio::time::interval_at(Instant::now() + PING, PING);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        timeout(DEAD, ping.ping(h2::Ping::opaque()))
            .await?
            .map_err(|_| invalid())?;
    }
}

async fn accept_inner(
    tcp: TcpStream,
    tls: Option<TlsAcceptor>,
    outer: Arc<Outer>,
) -> io::Result<()> {
    let local = tcp.local_addr()?;
    let addr = tcp.peer_addr()?;
    let (mut driver, ping, stream, mut frames, lane, client) = timeout(DEAD, async {
        wan_socket(&tcp)?;
        let scheme = if tls.is_some() { "https" } else { "http" };
        let stream: Box<dyn Transport> = if let Some(tls) = tls {
            let stream = tls.accept(tcp).await?;
            ensure(stream.get_ref().1.alpn_protocol() == Some(b"h2"))?;
            Box::new(stream)
        } else {
            Box::new(tcp)
        };
        let (mut client, mut driver) = h2::client::Builder::new()
            .initial_window_size(WINDOW)
            .initial_connection_window_size(WINDOW)
            .max_send_buffer_size(crate::outer::SEND_WINDOW)
            .handshake(stream)
            .await
            .map_err(|_| invalid())?;
        let ping = driver.ping_pong().ok_or_else(invalid)?;
        let driver = scopeguard::guard(tokio::spawn(driver), |d| d.abort());
        let request = Request::post(format!("{scheme}://{addr}{PATH}"))
            .body(())
            .unwrap();
        let (response, stream) = client.send_request(request, false).map_err(|_| invalid())?;
        let response = response.await.map_err(|_| invalid())?;
        ensure(response.status() == 200)?;
        let lane = match response.headers().get(LANE).map(|h| h.as_bytes()) {
            Some(b"0") => 0,
            Some(b"1") => 1,
            _ => return Err(invalid()),
        };
        let monitor = outer.clone();
        let frames = decode(
            incoming(response.into_body())
                .inspect(move |bytes| {
                    if let Ok(bytes) = bytes {
                        monitor.downloaded(bytes.len());
                    }
                })
                .boxed(),
        );
        let frames = frames.map(|r| r.map(|(frame, _)| frame));
        Ok::<_, io::Error>((driver, ping, stream, frames, lane, client))
    })
    .await??;
    let _client = client;
    let volume = timeout(DEAD, hello(&mut frames, INNER, true)).await??;
    let active = outer.online(lane, stream, volume[..].try_into().unwrap())?;
    let _offline = scopeguard::guard((), |_| outer.offline(&active));
    let measure = async {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            outer.report();
            if let Ok(rate) = crate::rate::sample(local, addr) {
                outer.sample(&active, rate);
            }
        }
    };
    let receive = async {
        while let Some(frame) = frames.next().await {
            outer.receive(&active, frame?)?;
        }
        Err(invalid())
    };
    tokio::select! {
        r=heartbeat(ping)=>r,
        _=active.stop.cancelled()=>Ok(()),
        _=&mut *driver=>Err(invalid()),
        r=receive=>r,
        _=measure=>unreachable!()
    }
}

async fn listen_wan(
    listener: TcpListener,
    acceptor: Option<TlsAcceptor>,
    outer: Arc<Outer>,
) -> io::Result<()> {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            result=listener.accept()=>{
                let (tcp,addr)=result?;
                // Two active lanes plus room for concurrent reconnects.
                if connections.len()>=4 {continue;}
                let outer=outer.clone();
                let tls=acceptor.clone();
                connections.spawn(async move {
                    if let Err(e)=accept_inner(tcp,tls,outer).await {
                        eprintln!("origin-link: WAN peer={addr} disconnected: {e}");
                    }
                });
            }
            Some(done)=connections.join_next()=>done?,
        }
    }
}

fn edge_server() -> hyper::server::conn::http2::Builder<TokioExecutor> {
    server()
        // Leave headroom above the global admission limit so the next
        // attempt can receive 503 instead of queuing in the h2 client.
        .max_concurrent_streams((MAX_IN_FLIGHT * 2) as u32)
        .initial_stream_window_size(256 * 1024)
        .initial_connection_window_size(4 * 1024 * 1024)
        .clone()
}

async fn request(
    outer: Arc<Outer>,
    session: Arc<Session>,
    down: Arc<std::sync::Mutex<Option<Downstream>>>,
    req: Request<Incoming>,
    config: Compression,
) -> io::Result<Response<Body>> {
    ensure(req.method() == http::Method::POST)?;
    match req.uri().path() {
        PATH => {
            let rx = down.lock().unwrap().take().ok_or_else(invalid)?;
            let mut stream = upstream(req.into_body());
            hello(&mut stream, RELAY, false).await?;
            outer.register(&session)?;
            tokio::spawn(async move {
                let read = async {
                    while let Some(Ok(Frame(CANCEL, id, _))) = stream.next().await {
                        outer.cancel(&session, id)
                    }
                    session.stop.cancel();
                };
                tokio::select! {_=read=>{},_=session.stop.cancelled()=>{}}
            });
            Ok(Response::new(downstream(rx, config, None)))
        }
        UPLOAD => {
            outer.upload(&session, upstream(req.into_body())).await?;
            Ok(Response::new(Body::empty()))
        }
        _ => Err(invalid()),
    }
}

pub const UPLOAD: &str = "/link/v7/upload";
pub async fn serve_outer(
    listener: TcpListener,
    relay: Tls,
    wan: TcpListener,
    tls: Option<Tls>,
    settings: Settings,
) -> io::Result<()> {
    ensure(
        settings.rate >= crate::rate::MIN_RATE
            && settings.rate <= 1_250_000_000
            && settings.max_wait <= Duration::from_secs(1)
            && (1..100).contains(&settings.big_percent)
            && settings.cancel_time <= Duration::from_secs(120),
    )?;
    check_wan(wan.local_addr()?, tls.is_some())?;
    ensure(listener.local_addr()?.port() != wan.local_addr()?.port())?;
    let tls = tls.map(Tls::server).transpose()?;
    let acceptor = relay.server()?;
    let outer = Arc::new(Outer::new(settings));
    tokio::select! {
        r=listen_wan(wan,tls,outer.clone())=>r,
        _=outer.schedule()=>Err(invalid()),
        r=listen_relays(listener,acceptor,outer.clone(),settings)=>r,
    }
}

async fn listen_relays(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    outer: Arc<Outer>,
    settings: Settings,
) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(64));
    loop {
        let (tcp, _) = listener.accept().await?;
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let outer = outer.clone();
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            let _slot = slot;
            if socket(&tcp).is_err() {
                return;
            }
            let Ok(Ok(stream)) = timeout(CONNECT, acceptor.accept(tcp)).await else {
                return;
            };
            let peer = stream.get_ref().1;
            if peer.alpn_protocol() != Some(b"h2") {
                return;
            }
            let Some(cert) = peer.peer_certificates().and_then(|chain| chain.first()) else {
                return;
            };
            let (priority, control) = mpsc::channel(2 * MAX_IN_FLIGHT);
            let (tx, data) = mpsc::channel(8192);
            let down = Arc::new(std::sync::Mutex::new(Some(Downstream { control, data })));
            let session = Arc::new(Session::new(tx, priority, outer.credit.clone()));
            let server = outer.clone();
            let relay = session.clone();
            let service = service_fn(move |req| {
                request(
                    server.clone(),
                    relay.clone(),
                    down.clone(),
                    req,
                    settings.compression,
                )
            });
            let fingerprint = blake3::hash(cert.as_ref());
            let conn = edge_server().serve_connection(TokioIo::new(stream), service);
            tokio::select! {_=conn=>{},_=session.stop.cancelled()=>{}}
            session.stop.cancel();
            outer.disconnect(&session);
            use std::sync::atomic::Ordering::Relaxed;
            eprintln!(
                "origin-link: relay disconnected cert={} small={} peak_us={}",
                &fingerprint.to_hex()[..16],
                session.timing.count.load(Relaxed),
                session.timing.max_us.load(Relaxed)
            );
        });
    }
}

#[cfg(test)]
pub(crate) async fn verify_new_hello(root: std::path::PathBuf, old: Volume) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let inner = tokio::spawn(serve_inner(
        addr,
        vec![addr],
        None,
        Compression::default(),
        root.clone(),
    ));
    let outer = Arc::new(Outer::new(Default::default()));
    let (tx, _data) = mpsc::channel(10);
    let (priority, mut control) = mpsc::channel(10);
    let peer = Arc::new(Session::new(tx, priority, outer.credit.clone()));
    outer.register(&peer).unwrap();
    control.recv().await.unwrap();
    let wan = tokio::spawn(listen_wan(listener, None, outer));
    let Frame(tag, id, payload) = timeout(Duration::from_secs(5), control.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((tag, id), (HELLO, 0));
    assert_ne!(payload[2..], old);
    assert_eq!(
        payload[2..],
        std::fs::read(root.join("volume")).unwrap()[..16]
    );
    wan.abort();
    inner.abort();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn previous_versions_refused_before_the_first_body() {
        for (role, volume) in [(OUTER, false), (OUTER, true), (RELAY, false), (INNER, true)] {
            assert_eq!(role[0], 7);
            for old in [[5, role[1]], [6, role[1]]] {
                for (sent, expected) in [(role, &old[..]), (&old[..], role)] {
                    let mut payload = sent.to_vec();
                    if volume {
                        payload.extend([9; 16]);
                    }
                    let mut stream = futures_util::stream::iter([
                        Ok(Frame(HELLO, 0, payload.into())),
                        Ok(Frame::control(BODY, 1, &[2])),
                    ]);
                    assert_eq!(
                        hello(&mut stream, expected, volume)
                            .await
                            .unwrap_err()
                            .kind(),
                        io::ErrorKind::InvalidData
                    );
                    assert_eq!(stream.next().await.unwrap().unwrap().0, BODY);
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ping_after_one_second_and_three_seconds_without_pong_kills_lane() {
        use tokio::io::AsyncReadExt;
        let (client, mut peer) = tokio::io::duplex(8192);
        let (_tx, mut driver) = h2::client::handshake(client).await.unwrap();
        let ping = driver.ping_pong().unwrap();
        let driver = tokio::spawn(driver);
        let now = Instant::now();
        let beat = tokio::spawn(heartbeat(ping));
        let mut preface = [0; 24];
        peer.read_exact(&mut preface).await.unwrap();
        loop {
            let mut head = [0; 9];
            peer.read_exact(&mut head).await.unwrap();
            let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
            peer.read_exact(&mut vec![0; len]).await.unwrap();
            if head[3] == 6 {
                assert_eq!(len, 8);
                assert_eq!(now.elapsed(), Duration::from_secs(1));
                break;
            }
        }
        assert_eq!(
            beat.await.unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(now.elapsed(), Duration::from_secs(4));
        driver.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn two_millisecond_timer_and_batch_threshold() {
        let (tx, data) = mpsc::channel(10);
        let (_priority, control) = mpsc::channel(10);
        let mut response = downstream(
            Downstream { control, data },
            Compression::default(),
            Some([0; 16]),
        );
        // HELLO is not a request.
        response.frame().await.unwrap().unwrap();
        let now = Instant::now();
        tx.send(Frame::control(EVENT, 1, b"first")).await.unwrap();
        response.frame().await.unwrap().unwrap();
        assert_eq!(Instant::now() - now, FLUSH);
        let now = Instant::now();
        for _ in 0..4 {
            tx.send(Frame(EVENT, 2, Bytes::from(vec![0; MAX_RECORD])))
                .await
                .unwrap();
        }
        response.frame().await.unwrap().unwrap();
        assert_eq!(Instant::now(), now);
    }

    #[tokio::test]
    async fn stall_reaches_relay_stats_outside_request_accounting() {
        use crate::relay::{Attempt, Error, Relay};
        use rustls::pki_types::PrivatePkcs8KeyDer;
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let tls = || {
            let mut roots = RootCertStore::empty();
            roots.add(cert.cert.der().clone()).unwrap();
            Tls {
                roots,
                chain: vec![cert.cert.der().clone()],
                key: PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
            }
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tls().server().unwrap();
        let server = tokio::spawn(async move {
            let socket = accept
                .accept(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let (tx, control) = mpsc::channel(8);
            let (_events, data) = mpsc::channel(8);
            let down = std::sync::Mutex::new(Some(Downstream { control, data }));
            let service = service_fn(move |req: Request<Incoming>| {
                let tx = tx.clone();
                let rx = (req.uri().path() == PATH).then(|| down.lock().unwrap().take().unwrap());
                async move {
                    let mut stream = upstream(req.into_body());
                    let body = if let Some(rx) = rx {
                        hello(&mut stream, RELAY, false).await?;
                        tokio::spawn(async move { while stream.next().await.is_some() {} });
                        tx.send(Frame(HELLO, 0, [OUTER, &[1; 16]].concat().into()))
                            .await
                            .unwrap();
                        downstream(rx, Compression::default(), None)
                    } else {
                        let Frame(OPEN, id, _) = stream.next().await.unwrap()? else {
                            panic!()
                        };
                        // FULL is the barrier following the connection-wide alert.
                        tx.send(Frame::control(STALL, 0, &[])).await.unwrap();
                        tx.send(Frame::full(id)).await.unwrap();
                        Body::empty()
                    };
                    Ok::<_, io::Error>(Response::new(body))
                }
            });
            let _ = edge_server()
                .serve_connection(TokioIo::new(socket), service)
                .await;
        });
        let relay = Relay::start(addr.to_string(), "localhost".into(), tls(), None, None).unwrap();
        relay.ready().await.unwrap();
        let attempt = Attempt {
            target: addr.into(),
            tenant: 1,
            session: None,
            path: "/".parse().unwrap(),
            headers: Default::default(),
            chunks: vec!["abc".into()],
        };
        assert_eq!(
            relay.send(attempt, Arc::new(())).await.unwrap_err(),
            Error::Full
        );
        assert_eq!(
            relay
                .stats()
                .outer_stalls
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(relay.stats().traffic().down_control_bytes, 4);
        server.abort();
    }

    #[tokio::test]
    async fn one_edge_connection_can_open_past_1024_long_responses() {
        // Use a single h2 connection with real flow control. Hold the
        // first 1100 response bodies open without opening any GPU sockets.
        {
            let (client, server) = tokio::io::duplex(1024 * 1024);
            tokio::spawn(async move {
                let service = service_fn(|req: Request<Incoming>| async move {
                    if req.uri().path() == "/hold" {
                        let stream = futures_util::stream::pending::<io::Result<Bytes>>();
                        Ok::<_, std::convert::Infallible>(Response::new(Body::from_stream(stream)))
                    } else {
                        Ok(Response::builder()
                            .status(503)
                            .header("retry-after", "1")
                            .body(Body::empty())
                            .unwrap())
                    }
                });
                edge_server()
                    .serve_connection(TokioIo::new(server), service)
                    .await
                    .unwrap()
            });
            let (mut tx, driver) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(client))
                    .await
                    .unwrap();
            tokio::spawn(driver);
            let mut held = vec![];
            for _ in 0..1100 {
                let request = Request::post("http://edge/hold")
                    .body(Body::empty())
                    .unwrap();
                let response = tx.send_request(request).await.unwrap();
                assert_eq!(response.status(), 200);
                held.push(response);
            }
            let request = Request::post("http://edge/full")
                .body(Body::empty())
                .unwrap();
            let reply = tx.send_request(request).await.unwrap();
            assert_eq!(reply.status(), 503);
            assert_eq!(reply.headers()["retry-after"], "1");
            drop(held);
        };
    }
}

#[cfg(test)]
#[path = "../tests/vectors/mod.rs"]
pub(crate) mod vectors;
