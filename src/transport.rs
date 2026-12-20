//! Shared TLS, h2 socket policy, heartbeat and frame streams. Roles own dialing and routing.
use crate::{Body, FLUSH, Volume, ensure, invalid, queue::TEST_SMALL_QUEUES, stream_body, wire::*};
use bytes::Bytes;
use futures_util::{StreamExt, stream::BoxStream};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{
    io::{self, Write},
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{Instant, timeout},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use zstd::stream::raw::{Decoder, Operation};

pub const PATH: &str = "/narrows/v1";
pub const RESPONSE_BATCH: usize = if TEST_SMALL_QUEUES { 4096 } else { 64 * 1024 };

// One decoder per live hop. Up to 8 MiB zstd history, h2 window,
// fragmented BASE, sequence and DELTAS tables and a decoded batch.
pub(crate) const DECODER_BYTES: usize = 16 << 20;
pub(crate) const WINDOW: u32 = 2 << 20;
pub(crate) const CONNECT: Duration = Duration::from_secs(10);
/// h2 limits set on every hop instead of library defaults: the largest
/// header list a peer may send (narrows' own requests and responses carry a
/// few short fields), and streams a peer may open and reset before they are
/// accepted. Push is refused wherever narrows is the h2 client.
pub(crate) const HEADER_LIST: u32 = 16 << 10;
pub(crate) const RESET_STREAMS: usize = 20;

/// Validated zstd parameters for a downlink. The default targets the WAN hop.
#[derive(Clone, Copy, serde::Deserialize)]
#[serde(try_from = "CompressionFields")]
pub struct Compression {
    level: i32,
    window_log: u32,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CompressionFields {
    level: i32,
    window_log: u32,
}
impl TryFrom<CompressionFields> for Compression {
    type Error = io::Error;
    fn try_from(fields: CompressionFields) -> io::Result<Self> {
        Self::new(fields.level, fields.window_log)
    }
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
    /// Default downlink compression from outer to relay.
    pub fn for_relay() -> Self {
        Self {
            level: 5,
            ..Self::default()
        }
    }

    /// Use a level from −5 to 5 and a base-two window logarithm from 10 to 23.
    pub fn new(level: i32, window_log: u32) -> io::Result<Self> {
        ensure(
            (-5..=5).contains(&level) && (10..=23).contains(&window_log),
            "invalid zstd level or window_log",
        )?;
        Ok(Self { level, window_log })
    }
    pub(crate) fn relay_bytes(self) -> usize {
        // Level <=5 tables, streaming input history, TLS, h2 receive
        // window, control parser, sequence tables and retained pack buffers.
        (6 << 20) + (1 << self.window_log)
    }

    pub(crate) fn encoder(self) -> io::Result<Encoder> {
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

/// Mutual TLS credentials for one hop. Upstream HTTPS uses independent roots.
/// Build it with [`Tls::new`] or [`Tls::load`].
#[non_exhaustive]
pub struct Tls {
    /// Trusted peer certificate authorities.
    pub roots: RootCertStore,
    /// Local certificate chain, leaf first.
    pub chain: Vec<CertificateDer<'static>>,
    /// Private key matching the leaf certificate.
    pub key: PrivateKeyDer<'static>,
}
impl Tls {
    /// Credentials from already parsed roots, chain and key. Unlike
    /// [`Tls::load`], this leaves process dumps as they are.
    pub fn new(
        roots: RootCertStore,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Self {
        Self { roots, chain, key }
    }
    /// Load CA, certificate chain and key from PEM file paths. Disable process dumps.
    pub fn load(ca: &str, cert: &str, key: &str) -> io::Result<Self> {
        rustix::process::set_dumpable_behavior(rustix::process::DumpableBehavior::NotDumpable)?;
        let mut roots = RootCertStore::empty();
        for root in CertificateDer::pem_file_iter(ca).map_err(io::Error::other)? {
            roots
                .add(root.map_err(io::Error::other)?)
                .map_err(io::Error::other)?;
        }
        ensure(!roots.is_empty(), "empty TLS CA")?;
        Ok(Self {
            roots,
            chain: CertificateDer::pem_file_iter(cert)
                .map_err(io::Error::other)?
                .collect::<Result<_, _>>()
                .map_err(io::Error::other)?,
            key: PrivateKeyDer::from_pem_file(key).map_err(io::Error::other)?,
        })
    }
    /// Build an h2 client connector with TLS 1.3 and client authentication.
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
    pub(crate) fn server(self) -> io::Result<TlsAcceptor> {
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

pub(crate) fn socket(stream: &TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    socket2::SockRef::from(stream).set_tcp_notsent_lowat(32 * 1024)
}

pub fn upstream(body: Incoming, unknown: Unknown) -> BoxStream<'static, io::Result<Frame>> {
    parse(
        unknown,
        body.into_data_stream()
            .map(|r| r.map_err(|_| invalid("relay POST body read failed"))),
    )
}

pub(crate) fn parse(
    unknown: Unknown,
    mut body: impl futures_util::Stream<Item = io::Result<Bytes>> + Unpin + Send + 'static,
) -> BoxStream<'static, io::Result<Frame>> {
    async_stream::try_stream! {
        let mut frames=Frames::uplink(unknown);
        while let Some(bytes)=body.next().await{
            frames.push(&bytes?);
            while let Some(frame)=frames.next()?{yield frame}
        }
    }
    .boxed()
}

// Timestamp the h2 input once, before decompression. A DELTAS run can
// yield hundreds of events at the same arrival time.
pub fn decode<T: Copy + Send + 'static>(
    stamp: fn() -> T,
    unknown: Unknown,
    body: BoxStream<'static, io::Result<Bytes>>,
) -> BoxStream<'static, io::Result<(Frame, usize, T)>> {
    decode_with(stamp, unknown, body, |_, frame, n, arrival| {
        Ok((frame, n, arrival))
    })
}

// Group only synchronous decoder output. Polling ahead on the returned
// stream could consume the cooperative yield between decompression blocks.
pub(crate) fn decode_with<T: Copy + Send + 'static, U: Send + 'static>(
    stamp: fn() -> T,
    unknown: Unknown,
    mut body: BoxStream<'static, io::Result<Bytes>>,
    group: fn(&mut crate::deltas::Unpack, Frame, usize, T) -> io::Result<U>,
) -> BoxStream<'static, io::Result<U>> {
    async_stream::try_stream! {
        let mut unpack=crate::deltas::Unpack::default();
        let mut decoder=Decoder::new()?;
        decoder.set_parameter(zstd::stream::raw::DParameter::WindowLogMax(23))?;
        let mut buf=vec![0;RESPONSE_BATCH];
        let mut frames=Frames::observed(unknown);
        while let Some(bytes)=body.next().await {
            let bytes=bytes?;
            let arrival=stamp();
            let mut data=&bytes[..];
            loop {
                let step=decoder.run_on_buffers(data,&mut buf)?;
                data=&data[step.bytes_read..];
                frames.push(&buf[..step.bytes_written]);
                while let Some((frame,n))=unpack.next(&mut frames)?{yield group(&mut unpack,frame,n,arrival)?}
                if data.is_empty() && step.bytes_written<buf.len(){break}
                ensure(step.bytes_read+step.bytes_written>0, "downlink zstd decoder stalled")?;
                tokio::task::yield_now().await;
            }
        }
    }
    .boxed()
}

/// The handshake step a failed connection reached, for `connect_errors_total{step}`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Tcp,
    Tls,
    Version,
    Protocol,
}

impl Step {
    pub(crate) fn as_str(self) -> &'static str {
        ["tcp", "tls", "version", "protocol"][self as usize]
    }
}

/// The HELLO refusal of a peer with another wire format.
pub(crate) fn is_mismatch(e: &io::Error) -> bool {
    crate::context(e, "") == MISMATCH
}

pub async fn hello(
    mut stream: impl futures_util::Stream<Item = io::Result<Frame>> + Unpin,
    role: &[u8],
    volume: bool,
) -> io::Result<Bytes> {
    let frame = timeout(CONNECT, stream.next())
        .await?
        .ok_or_else(|| invalid("missing HELLO"))??;
    hello_fields(&frame, role, volume)
}

const MISMATCH: &str =
    "peer speaks a different narrows wire format; run the same version on relay, outer and inner";

// Check the format fingerprint before anything else, so a peer of another
// version gets one clear refusal. Return the volume, if any.
pub(crate) fn hello_fields(frame: &Frame, role: &[u8], volume: bool) -> io::Result<Bytes> {
    ensure(frame.0 == HELLO && frame.1 == 0, "expected HELLO first")?;
    if !frame.2.starts_with(&FORMAT) {
        // Every hop logs this refusal with both fingerprints; the caller
        // only sees a failed link.
        let hex = |b: &[u8]| {
            b.iter()
                .take(4)
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        narrows_log!(
            Error[role[FORMAT.len()] as usize; 4],
            "connect failed peer={} step=version local={} remote={}: {MISMATCH}",
            peer_name(role),
            hex(&FORMAT),
            hex(&frame.2)
        );
        return Err(invalid(MISMATCH));
    }
    // The fingerprint is checked once, above; the rest is role and volume.
    let fields = frame.2.slice(FORMAT.len()..);
    let role = &role[FORMAT.len()..];
    ensure(
        fields.starts_with(role) && fields.len() == role.len() + if volume { 16 } else { 0 },
        "invalid HELLO role or length",
    )?;
    Ok(fields.slice(role.len()..))
}

fn peer_name(role: &[u8]) -> &'static str {
    match role {
        r if r == OUTER => "outer",
        r if r == INNER => "inner",
        _ => "relay",
    }
}

// Only first EVENTs have a timer. Keep it with the queued frame, then
// with its compressed batch until the actual handoff to h2.
pub(crate) struct Hold {
    start: Instant,
    histogram: Arc<crate::observe::Histogram>,
}
impl Hold {
    pub fn new(start: Instant, histogram: &Arc<crate::observe::Histogram>) -> Self {
        Self {
            start,
            histogram: histogram.clone(),
        }
    }
    pub fn written(self) {
        self.histogram.interval(self.start, Instant::now());
    }
}
pub(crate) struct Queued {
    pub frame: Frame,
    pub hold: Option<Hold>,
}
impl From<Frame> for Queued {
    fn from(frame: Frame) -> Self {
        Self { frame, hold: None }
    }
}
#[cfg(test)]
impl std::ops::Deref for Queued {
    type Target = Frame;
    fn deref(&self) -> &Frame {
        &self.frame
    }
}
pub(crate) struct Downstream<T = Frame> {
    pub(crate) control: mpsc::Receiver<T>,
    pub(crate) data: mpsc::Receiver<T>,
}
impl<T> Downstream<T> {
    pub(crate) fn try_next(&mut self) -> Option<T> {
        self.control
            .try_recv()
            .or_else(|_| self.data.try_recv())
            .ok()
    }

    pub(crate) async fn next(&mut self) -> Option<T> {
        // Only independent controls bypass queued events. An upstream's CLOSE
        // always shares the FIFO of that stream's HEADERS and EVENTs.
        tokio::select! {
            biased;
            Some(frame)=self.control.recv()=>Some(frame),
            Some(frame)=self.data.recv()=>Some(frame),
            else=>None,
        }
    }

    // Only wait for the first frame. Both hops pack the ready backlog,
    // even when it exceeds one Tokio cooperative receive budget.
    fn batch(&mut self, mut item: T, out: &mut Vec<Frame>, holds: &mut Vec<Hold>)
    where
        T: Into<Queued>,
    {
        let mut deadline = None;
        let mut size = 0;
        loop {
            let Queued { frame, hold } = item.into();
            if let Some(hold) = hold {
                holds.push(hold);
            }
            let immediate = matches!(frame.0, REFUSED | HELLO | ADMIT);
            if deadline.is_none() && matches!(frame.0, HEADERS | EVENT) {
                deadline = Some(Instant::now() + FLUSH);
            }
            size += frame.len();
            out.push(frame);
            if immediate
                || size >= RESPONSE_BATCH
                || deadline.is_some_and(|at| Instant::now() >= at)
            {
                break;
            }
            let Some(ready) = self.try_next() else { break };
            item = ready;
        }
    }
}

#[cfg(test)]
pub(crate) fn downstream<T: Into<Queued> + Send + Sync + 'static>(
    rx: Downstream<T>,
    config: Compression,
    volume: Option<Volume>,
) -> Body {
    send_batches(rx, config, volume, None)
}

pub(crate) struct RelayOutput {
    pub connection: Arc<crate::budget::Charge>,
    pub packed: crate::budget::WaitingPool,
}

pub(crate) fn send_batches<T: Into<Queued> + Send + Sync + 'static>(
    rx: Downstream<T>,
    config: Compression,
    volume: Option<Volume>,
    relay: Option<RelayOutput>,
) -> Body {
    stream_body(batches(rx, config, volume, relay).map(|item| {
        item.map(|(bytes, holds)| {
            for hold in holds {
                hold.written();
            }
            bytes
        })
    }))
}

pub(crate) fn batches<T: Into<Queued> + Send + Sync + 'static>(
    mut rx: Downstream<T>,
    config: Compression,
    volume: Option<Volume>,
    relay: Option<RelayOutput>,
) -> impl futures_util::Stream<Item = io::Result<(Bytes, Vec<Hold>)>> + Send + Sync {
    async_stream::try_stream! {
        let mut z=config.encoder()?;
        let mut pack=crate::deltas::Pack::default();
        let mut batch=Vec::new();
        let mut buf=Vec::with_capacity(RESPONSE_BATCH*2);
        // The WAN HELLO precedes compression, so the outer reads it
        // before it spends a decoder on an unauthenticated peer.
        if let Some(volume)=volume{
            yield (Frame(HELLO,0,[INNER,&volume].concat().into()).bytes(), Vec::new());
        }
        while let Some(frame)=rx.next().await {
            buf.clear();
            let mut holds=Vec::new();
            rx.batch(frame,&mut batch, &mut holds);
            // Dequeued frames still own their queue permits. Cover
            // packing, sort scratch and compressed output before copying.
            let charge = if let Some(link) = &relay {
                let bytes = batch.iter().map(Frame::len).sum::<usize>();
                let space = 128*1024 + 8*bytes + batch.len()*size_of::<Frame>();
                Some(link.packed.wait(space).await)
            } else {None};
            pack.write(&mut batch,&mut buf)?;
            batch.clear();
            if let Some(mut permit) = charge {
                let bytes = z.compress(&buf)?;
                // A single large BASE must not inflate steady state.
                if buf.capacity() > RESPONSE_BATCH*2 {buf=Vec::with_capacity(RESPONSE_BATCH*2);}
                if batch.capacity()>1024 {batch=Vec::new();}
                let wire=permit.split(bytes.len()*2+64).unwrap();
                drop(permit);
                yield (crate::held_bytes(bytes, (wire,relay.as_ref().unwrap().connection.clone())),holds);
            } else {
                yield (z.compress(&buf)?,holds);
            }
        }
    }
}

pub(crate) trait Transport:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send
{
}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Transport for T {}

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

// Tunnel mode asserts an encrypted, authenticated path. Also reject accidental
// exposure on public or wildcard addresses, even if the firewall is absent.
pub(crate) fn check_wan(addr: SocketAddr, mtls: bool) -> io::Result<()> {
    let ip = addr.ip().to_canonical();
    if ip.is_unspecified() || addr.port() == 0 || !mtls && !private_address(ip) {
        return Err(io::Error::other(
            "expected a specific WAN IP:port, private tunnel address required for tunnel mode",
        ));
    }
    Ok(())
}

pub(crate) fn wan_socket(tcp: &TcpStream) -> io::Result<()> {
    socket(tcp)?;
    let _ = socket2::SockRef::from(tcp).set_tcp_congestion(b"bbr");
    Ok(())
}

pub(crate) fn incoming(mut body: h2::RecvStream) -> BoxStream<'static, io::Result<Bytes>> {
    async_stream::try_stream! {
        while let Some(bytes)=body.data().await {
            let bytes=bytes.map_err(|_|invalid("WAN h2 DATA read failed"))?;
            body.flow_control().release_capacity(bytes.len()).map_err(|_|invalid("WAN h2 receive window update failed"))?;
            yield bytes
        }
    }
    .boxed()
}

pub(crate) const LANE: &str = "narrows-lane";
// Both hops ping every second and drop a peer silent for three.
pub(crate) const PING: Duration = Duration::from_secs(1);
pub(crate) const DEAD: Duration = Duration::from_secs(3);

/// Redial delay for the relay and inner dialers: 100 ms doubling to 2 s.
/// Reset once the peer's HELLO arrives.
pub(crate) struct Backoff(Duration);
impl Backoff {
    const FIRST: Duration = Duration::from_millis(100);
    const MAX: Duration = Duration::from_secs(2);
    pub fn new() -> Self {
        Self(Self::FIRST)
    }
    pub fn reset(&mut self) {
        self.0 = Self::FIRST;
    }
    pub async fn wait(&mut self) {
        tokio::time::sleep(self.0).await;
        self.0 = (self.0 * 2).min(Self::MAX);
    }
}

pub(crate) async fn heartbeat(mut ping: h2::PingPong) -> io::Result<()> {
    let mut tick = tokio::time::interval_at(Instant::now() + PING, PING);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        timeout(DEAD, ping.ping(h2::Ping::opaque()))
            .await?
            .map_err(|_| invalid("WAN h2 ping failed"))?;
    }
}

pub const UPLOAD: &str = "/narrows/v1/upload";

#[cfg(test)]
mod tests;
