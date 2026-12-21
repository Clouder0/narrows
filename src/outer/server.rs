//! Accept relay mTLS and reverse WAN connections. Outer owns stream IDs and scheduling.
//! A connection takes a relay or lane slot only once authenticated (handshakes.rs).
use super::{Outer, OuterLimits, RelayConnection, handshakes};
use crate::Volume;
use crate::{Body, ensure, invalid, queue::MAX_IN_FLIGHT, transport::*, wire::*};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{Request, Response};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc},
};
use tokio_rustls::TlsAcceptor;
// Read the WAN HELLO, which precedes the compressed downlink, before any
// decoder exists. Return the volume and the bytes after HELLO.
async fn read_hello(body: &mut h2::RecvStream, outer: &Outer) -> io::Result<(Volume, Bytes)> {
    let len = Frame::encoded_len(0, INNER.len() + 16);
    let mut buf = bytes::BytesMut::new();
    while buf.len() < len {
        let bytes = body
            .data()
            .await
            .ok_or_else(|| invalid("WAN closed before HELLO"))?
            .map_err(|_| invalid("WAN h2 DATA read failed"))?;
        body.flow_control()
            .release_capacity(bytes.len())
            .map_err(|_| invalid("WAN h2 receive window update failed"))?;
        outer.downloaded(bytes.len());
        buf.extend_from_slice(&bytes);
    }
    let rest = buf.split_off(len).freeze();
    let mut frames = Frames::uplink(outer.unknown.clone());
    frames.push(&buf);
    let frame = frames.next()?.ok_or_else(|| invalid("missing HELLO"))?;
    let volume = hello_fields(&frame, INNER, true)?;
    Ok((volume[..].try_into().unwrap(), rest))
}

async fn accept_inner(
    tcp: TcpStream,
    tls: Option<TlsAcceptor>,
    outer: Arc<Outer>,
) -> io::Result<()> {
    let local = tcp.local_addr()?;
    let addr = tcp.peer_addr()?;
    // Unauthenticated until HELLO passes: the connection holds a place in
    // the handshake pool and reads at most READ_LIMIT bytes, nothing else.
    wan_socket(&tcp)?;
    let (tcp, lift) = handshakes::capped(tcp);
    let (mut connection, client, stream, body, lane, volume, rest) = outer
        .handshakes
        .enter()
        .run(async {
            let scheme = if tls.is_some() { "https" } else { "http" };
            let stream: Box<dyn Transport> = if let Some(tls) = tls {
                let stream = tls.accept(tcp).await?;
                ensure(
                    stream.get_ref().1.alpn_protocol() == Some(b"h2"),
                    "WAN client did not negotiate h2",
                )?;
                Box::new(stream)
            } else {
                Box::new(tcp)
            };
            // The peer is unauthenticated here in tunnel mode. h2 would buffer
            // a 16 MiB header list by default; the WAN response carries two
            // short fields. h2 would also accept unlimited server pushes,
            // each a stream and a request kept until the connection ends
            // so an unauthenticated peer could pin memory: refuse push and any peer-initiated stream.
            let (mut client, mut connection) = h2::client::Builder::new()
                .max_header_list_size(HEADER_LIST)
                .enable_push(false)
                .max_concurrent_streams(0)
                .max_send_buffer_size(crate::outer::SEND_WINDOW)
                .handshake(stream)
                .await
                .map_err(|_| invalid("WAN h2 client handshake failed"))?;
            let request = Request::post(format!("{scheme}://{addr}{PATH}"))
                .body(())
                .unwrap();
            let open = async {
                let (response, mut stream) = client
                    .send_request(request, false)
                    .map_err(|_| invalid("WAN h2 POST failed"))?;
                let response = response
                    .await
                    .map_err(|_| invalid("WAN h2 response failed"))?;
                ensure(response.status() == 200, "WAN POST rejected")?;
                let lane = match response.headers().get(LANE).map(|h| h.as_bytes()) {
                    Some(b"0") => 0,
                    Some(b"1") => 1,
                    _ => return Err(invalid("invalid WAN lane header")),
                };
                let mut body = response.into_body();
                let (volume, rest) = match read_hello(&mut body, &outer).await {
                    Err(e) if is_mismatch(&e) => {
                        // Drive the connection (under the handshake deadline) until
                        // the peer sees our fingerprint and closes its side.
                        stream
                            .send_data(Frame::control(HELLO, 0, OUTER).bytes(), true)
                            .map_err(|_| invalid("WAN refusal send failed"))?;
                        let _ = std::future::poll_fn(|cx| stream.poll_reset(cx)).await;
                        return Err(e);
                    }
                    other => other?,
                };
                Ok::<_, io::Error>((stream, body, lane, volume, rest))
            };
            let (stream, body, lane, volume, rest) = tokio::select! {
                r=open=>r?,
                _=&mut connection=>return Err(invalid("WAN h2 connection ended")),
            };
            Ok((connection, client, stream, body, lane, volume, rest))
        })
        .await?;
    lift.lift();
    // Authenticated: take a lane slot and a decoder, then open the windows.
    let Ok(_slot) = outer.lanes.clone().try_acquire_owned() else {
        return Err(invalid("WAN lane slots full"));
    };
    let _decoder = outer
        .wan
        .take(outer.memory.wan, DECODER_BYTES)
        .map_err(|_| invalid("WAN connection budget exhausted"))?;
    connection.set_target_window_size(WINDOW);
    connection
        .set_initial_window_size(WINDOW)
        .map_err(|_| invalid("WAN h2 window update failed"))?;
    let ping = connection
        .ping_pong()
        .ok_or_else(|| invalid("WAN h2 client ping unavailable"))?;
    let mut driver = scopeguard::guard(tokio::spawn(connection), |d| d.abort());
    let _client = client;
    let monitor = outer.clone();
    let mut frames = decode(
        tokio::time::Instant::now,
        outer.unknown.clone(),
        futures_util::stream::iter((!rest.is_empty()).then_some(Ok(rest)))
            .chain(incoming(body).inspect(move |bytes| {
                if let Ok(bytes) = bytes {
                    monitor.downloaded(bytes.len());
                }
            }))
            .boxed(),
    );
    let active = outer.online(lane, stream, volume)?;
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
            let (frame, _, arrival) = frame?;
            outer.received(&active, frame, arrival)?;
        }
        Err(invalid("WAN downlink closed"))
    };
    tokio::select! {
        r=heartbeat(ping)=>r,
        _=active.stop.cancelled()=>Ok(()),
        _=&mut *driver=>Err(invalid("WAN h2 connection ended")),
        r=receive=>r,
        _=measure=>unreachable!()
    }
}

async fn listen_wan(listener: TcpListener, outer: Arc<Outer>) -> io::Result<()> {
    loop {
        let tcp = crate::accept(&listener).await;
        let outer = outer.clone();
        let tls = outer
            .state
            .lock()
            .unwrap()
            .config
            .as_ref()
            .and_then(|c| c.wan.clone());
        tokio::spawn(async move {
            if accept_inner(tcp, tls, outer).await.is_err() {
                narrows_log!(Warn, "WAN connection failed or closed");
            }
        });
    }
}

// Authenticated relay connections. Each also takes connection credit.
const RELAY_SLOTS: usize = 64;
// Two active lanes plus room for concurrent reconnects.
pub(super) const LANE_SLOTS: usize = 4;

pub(crate) fn relay_server() -> hyper::server::conn::http2::Builder<TokioExecutor> {
    let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
    builder
        .timer(TokioTimer::new())
        .max_send_buf_size(32 * 1024)
        .keep_alive_interval(Duration::from_secs(20))
        .keep_alive_timeout(CONNECT)
        // Leave headroom above the global admission limit so the next
        // attempt can receive 503 instead of queuing in the h2 client.
        .max_concurrent_streams((MAX_IN_FLIGHT * 2) as u32)
        .max_header_list_size(HEADER_LIST)
        .max_pending_accept_reset_streams(RESET_STREAMS)
        .initial_stream_window_size(256 * 1024)
        .initial_connection_window_size(1024 * 1024);
    builder
}

async fn request(
    outer: Arc<Outer>,
    connection: Arc<RelayConnection>,
    down: Arc<std::sync::Mutex<Option<Downstream<Queued>>>>,
    req: Request<Incoming>,
    config: Compression,
    guard: Arc<crate::budget::Charge>,
) -> io::Result<Response<Body>> {
    ensure(req.method() == http::Method::POST, "expected relay POST")?;
    match req.uri().path() {
        PATH => {
            let rx = down
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| invalid("duplicate relay control stream"))?;
            let mut stream = upstream(req.into_body(), outer.unknown.clone());
            if let Err(e) = hello(&mut stream, RELAY, false).await {
                if !is_mismatch(&e) {
                    return Err(e);
                }
                // Send one unbound HELLO in the usual compressed response.
                // Never register the incompatible relay.
                let hello = Frame(HELLO, 0, [OUTER, &[0; 16]].concat().into());
                let bytes = config.encoder()?.compress(&hello.bytes())?;
                return Ok(Response::new(crate::stream_body(
                    futures_util::stream::once(async move { Ok(bytes) }),
                )));
            }
            outer.register(&connection)?;
            let output = RelayOutput {
                connection: guard,
                packed: outer.packed.clone(),
            };
            tokio::spawn(async move {
                let read = async {
                    while let Some(Ok(Frame(CANCEL, id, _))) = stream.next().await {
                        outer.cancel(&connection, id)
                    }
                    connection.stop.cancel();
                };
                tokio::select! {_=read=>{},_=connection.stop.cancelled()=>{}}
            });
            Ok(Response::new(send_batches(rx, config, None, Some(output))))
        }
        UPLOAD => {
            let refused = outer
                .upload(
                    &connection,
                    upstream(req.into_body(), outer.unknown.clone()),
                )
                .await?;
            Ok(Response::new(match refused {
                None => Body::default(),
                Some(reason) => crate::stream_body(futures_util::stream::once(async move {
                    Ok(Frame(REFUSED, 0, vec![reason.code()].into()).bytes())
                })),
            }))
        }
        _ => Err(invalid("unknown relay path")),
    }
}

/// Validated relay and WAN identities, admission policy and relay downlink compression.
pub struct OuterConfig {
    relay: TlsAcceptor,
    wan: Option<TlsAcceptor>,
    limits: OuterLimits,
    /// Handshake pool places, fixed when the limits were validated.
    places: usize,
    compression: Compression,
}
impl OuterConfig {
    /// Build the two server identities. Omit WAN TLS only inside a trusted encrypted tunnel.
    /// The relay listener always requires a client certificate.
    pub fn new(
        relay: Tls,
        wan: Option<Tls>,
        limits: OuterLimits,
        compression: Compression,
    ) -> io::Result<Self> {
        let places = limits.validate()?;
        Ok(Self {
            relay: relay.server()?,
            wan: wan.map(Tls::server).transpose()?,
            limits,
            places,
            compression,
        })
    }
}

/// Run the outer on distinct bound relay and WAN ports until failure or cancellation.
/// The WAN listener must use a specific address, private for tunnel mode.
pub async fn serve_outer(
    listener: TcpListener,
    wan: TcpListener,
    config: OuterConfig,
) -> io::Result<()> {
    OuterService::new(config).serve(listener, wan).await
}

/// Shared scheduler, listener policy and read-only observations.
#[derive(Clone)]
pub struct OuterService(Arc<Outer>);
impl OuterService {
    /// Install an initial validated configuration.
    pub fn new(config: OuterConfig) -> Self {
        let outer = Outer::sized(config.limits, config.places);
        outer.state.lock().unwrap().config = Some(config);
        Self(Arc::new(outer))
    }
    /// Replace identities for future handshakes and limits for new admissions.
    pub fn reload(&self, config: OuterConfig) -> io::Result<()> {
        let mut state = self.0.state.lock().unwrap();
        crate::require_unchanged(&[
            (
                "tunnel",
                state.config.as_ref().unwrap().wan.is_some() != config.wan.is_some(),
            ),
            (
                "memory_bytes",
                state.settings.memory_bytes != config.limits.memory_bytes,
            ),
        ])?;
        state.settings = config.limits;
        state.config = Some(config);
        let cap = state.settings.rate_bytes_per_second;
        state.accelerate(cap);
        self.0.changed.notify_one();
        Ok(())
    }
    /// Snapshot both lanes and cumulative traffic without formatting under the scheduler lock.
    pub fn report(&self) -> crate::observe::Report {
        self.0.report_status()
    }
    /// Drive both listeners and the scheduler until cancelled.
    pub async fn serve(&self, listener: TcpListener, wan: TcpListener) -> io::Result<()> {
        let outer = &self.0;
        let tls = outer
            .state
            .lock()
            .unwrap()
            .config
            .as_ref()
            .unwrap()
            .wan
            .is_some();
        check_wan(wan.local_addr()?, tls)?;
        ensure(
            listener.local_addr()?.port() != wan.local_addr()?.port(),
            "relay and WAN ports coincide",
        )?;
        tokio::select! {
            r=listen_wan(wan,outer.clone())=>r,
            _=outer.schedule()=>Err(invalid("outer scheduler stopped")),
            r=listen_relays(listener,outer.clone())=>r,
        }
    }
}

async fn listen_relays(listener: TcpListener, outer: Arc<Outer>) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(RELAY_SLOTS));
    loop {
        let tcp = crate::accept(&listener).await;
        let outer = outer.clone();
        let slots = slots.clone();
        let (acceptor, compression) = {
            let state = outer.state.lock().unwrap();
            let config = state.config.as_ref().unwrap();
            (config.relay.clone(), config.compression)
        };
        // Unauthenticated until the mTLS handshake succeeds: only a place
        // in the handshake pool, no relay slot and no connection credit.
        let pending = outer.handshakes.enter();
        tokio::spawn(async move {
            if socket(&tcp).is_err() {
                return;
            }
            let (tcp, lift) = handshakes::capped(tcp);
            let Ok(stream) = pending.run(async { acceptor.accept(tcp).await }).await else {
                outer
                    .handshake_errors
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                narrows_log!(Warn, "relay handshake failed");
                return;
            };
            lift.lift();
            let peer = stream.get_ref().1;
            if peer.alpn_protocol() != Some(b"h2") {
                return;
            }
            let Ok(_slot) = slots.try_acquire_owned() else {
                narrows_log!(Warn, "relay slots full");
                return;
            };
            let Ok(guard) = outer
                .connections
                .take(outer.memory.connections, compression.relay_bytes())
            else {
                narrows_log!(Warn, "relay connection credit exhausted");
                return;
            };
            let guard = Arc::new(guard);

            let (control_tx, control) = mpsc::channel(2 * MAX_IN_FLIGHT);
            let (data_tx, data) = mpsc::channel(8192);
            let down = Arc::new(std::sync::Mutex::new(Some(Downstream { control, data })));
            let connection = Arc::new(RelayConnection::new(data_tx, control_tx, &outer));
            let _disconnect = scopeguard::guard((), |_| {
                connection.stop.cancel();
                outer.disconnect(&connection);
            });
            let server = outer.clone();
            let relay = connection.clone();
            let service = service_fn(move |req| {
                request(
                    server.clone(),
                    relay.clone(),
                    down.clone(),
                    req,
                    compression,
                    guard.clone(),
                )
            });

            let conn = relay_server().serve_connection(TokioIo::new(stream), service);
            tokio::select! {_=conn=>{},_=connection.stop.cancelled()=>{}}
            narrows_log!(Error, "relay disconnected");
        });
    }
}

#[cfg(test)]
pub(crate) mod tests;
