//! Deliver a gated upload over a dedicated HTTP/1 connection and encode its response. No store access.
use super::{WaitingPool, enqueue};
use crate::ensure;
use crate::reason::Reason;
use crate::{Body, invalid, ir, stream_body, wire::*};
use bytes::Bytes;
use http::Request;
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

use http::HeaderMap;
#[derive(Clone)]
pub(super) struct Upstream {
    #[cfg(any(test, fuzzing))]
    pub(super) dial: Option<std::net::SocketAddr>,
    pub(super) tls: TlsConnector,
    pub(super) connect: Arc<crate::observe::Histogram>,
    remote_write: Duration,
}

impl Upstream {
    pub(super) fn new(write_ms: std::num::NonZeroU32) -> Self {
        Upstream {
            #[cfg(any(test, fuzzing))]
            dial: None,
            tls: upstream_tls(RootCertStore::from_iter(
                webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
            )),
            connect: Default::default(),
            remote_write: Duration::from_millis(write_ms.get().into()),
        }
    }
    pub(super) fn set_write_timeout(&mut self, ms: std::num::NonZeroU32) {
        self.remote_write = Duration::from_millis(ms.get().into());
    }
    pub(super) fn write_budget(&self, https: bool, peer: std::net::IpAddr) -> Duration {
        if https || !crate::transport::private_address(peer) {
            self.remote_write
        } else {
            Duration::from_millis(10)
        }
    }
}

// Independent of the private link CA and client identity.
pub(super) fn upstream_tls(roots: RootCertStore) -> TlsConnector {
    let mut config =
        ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()
            .expect("aws-lc supports the default TLS versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    TlsConnector::from(Arc::new(config))
}

fn is_sse(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.split(';').next())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("text/event-stream"))
}

pub(super) enum WriteBudget {
    Connecting(oneshot::Receiver<Duration>),
    Ready(Duration),
}

pub(super) async fn reserve_upstream<'a>(
    tx: &'a mpsc::Sender<Bytes>,
    stop: &CancellationToken,
    budget: &mut WriteBudget,
) -> Result<Option<mpsc::Permit<'a, Bytes>>, Option<Reason>> {
    // A single COPY can fill the queue before DNS/TCP/TLS completes.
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
                    // The upstream task ended; it names the reason.
                    Err(_) => return Err(None),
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
            Ok(Err(_))=>Err(None),
            Err(_)=>Err(Some(Reason::InnerUpstreamStall))
        }
    }
}

pub(super) async fn send_upstream(
    open: Open,
    id: u64,
    rx: mpsc::Receiver<Bytes>,
    output: &mpsc::Sender<Frame>,
    queued: &WaitingPool,
    upstream: Upstream,
    connected: oneshot::Sender<Duration>,
) -> Result<(), Reason> {
    let start = tokio::time::Instant::now();
    let (socket, limit) = connect(&open, &upstream)
        .await
        .map_err(|_| Reason::InnerUpstreamConnect)?;
    upstream
        .connect
        .interval(start, tokio::time::Instant::now());
    match socket {
        Connected::Tls(stream) => {
            let _ = connected.send(limit);
            http1(*stream, open, id, rx, output, queued).await
        }
        Connected::Tcp(socket) => {
            let _ = connected.send(limit);
            http1(socket, open, id, rx, output, queued).await
        }
    }
}

enum Connected {
    Tcp(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

// DNS, TCP and TLS within one deadline: every failure is inner_upstream_connect.
async fn connect(open: &Open, upstream: &Upstream) -> io::Result<(Connected, Duration)> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let host = open.target.host();
    let socket = tokio::time::timeout_at(deadline, async {
        #[cfg(any(test, fuzzing))]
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
        Ok((Connected::Tls(Box::new(stream)), limit))
    } else {
        Ok((Connected::Tcp(socket), limit))
    }
}

pub(super) async fn http1(
    socket: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    open: Open,
    id: u64,
    mut rx: mpsc::Receiver<Bytes>,
    output: &mpsc::Sender<Frame>,
    queued: &WaitingPool,
) -> Result<(), Reason> {
    let (mut client, conn) = hyper::client::conn::http1::Builder::new()
        .max_buf_size(64 * 1024)
        .handshake(TokioIo::new(socket))
        .await
        .map_err(|_| Reason::InnerUpstreamConnect)?;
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
        .map_err(|_| Reason::InnerInternal)?;
    *request.headers_mut() = open.headers;
    request.headers_mut().insert(
        "host",
        open.target
            .authority()
            .parse()
            .map_err(|_| Reason::InnerInternal)?,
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
        // Hyper fails the request before a response when the upstream
        // closes or resets while the body is written.
        let reply = client
            .send_request(request)
            .await
            .map_err(|_| Reason::InnerUpstreamWrite)?;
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
    queued: &WaitingPool,
) -> Result<(), Reason> {
    let internal = |_| Reason::InnerInternal;
    let (mut parts, mut body) = reply.into_parts();
    crate::headers::strip_hop_headers(&mut parts.headers);
    let sse = parts.status.is_success() && is_sse(&parts.headers);
    let headers = response(parts.status, &parts.headers).map_err(internal)?;
    enqueue(output, queued, HEADERS, id, headers.len(), || headers)
        .await
        .map_err(internal)?;
    let mut first = true;
    let mut encoder = ir::Encoder::default();
    let event = async |record: ir::Record<'_>| {
        enqueue(output, queued, EVENT, id, record.len(), || record.encode()).await
    };
    loop {
        match body.frame().await {
            Some(Ok(frame)) => {
                let Ok(data) = frame.into_data() else {
                    continue;
                };
                if first && !data.is_empty() {
                    first = false;
                    // Precede the first EVENT on the same IPC FIFO, including
                    // time waiting for the IR encoder to finish its first record.
                    let at = super::status::micros();
                    enqueue(output, queued, ADMIT, id, 8, || {
                        Bytes::copy_from_slice(&at.to_le_bytes())
                    })
                    .await
                    .map_err(internal)?;
                }
                let mut input = data.as_ref();
                while !input.is_empty() {
                    if let Some(record) = encoder.next(&mut input, sse) {
                        event(record).await.map_err(internal)?;
                    }
                }
            }
            end => {
                if let Some(record) = encoder.tail() {
                    event(record).await.map_err(internal)?;
                }
                return match end {
                    None => Ok(()),
                    Some(_) => Err(Reason::InnerUpstreamRead),
                };
            }
        }
    }
}
