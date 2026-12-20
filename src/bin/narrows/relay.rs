//! Standalone HTTP entry point. One route, one relay attempt, no direct dial.
use crate::config::relay::Config;
use bytes::Bytes;
use futures_util::StreamExt;
use http::{
    Method, Request, Response, StatusCode,
    header::{RETRY_AFTER, UPGRADE},
};
use http_body_util::BodyExt;
use hyper::service::service_fn;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::conn::auto::Builder,
};
use narrows::{
    Body,
    observe::Report,
    relay::{self, Attempt, Budget, Charge, Pool, Relay, Traffic},
};
use std::{
    convert::Infallible,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    time::{Instant, timeout_at},
};

use arc_swap::ArcSwap;
use tokio_rustls::TlsConnector;

#[tokio::main]
pub async fn run(path: &str) -> Result<(), crate::Error> {
    let (control, (config, tls)) =
        crate::admin::Control::open("relay", path, crate::config::relay::parse).await?;
    let listener = TcpListener::bind(config.listen).await?;
    let proxy = Arc::new(ArcSwap::from_pointee(Proxy::start(config, tls)?));
    println!("{}", listener.local_addr()?);
    control.started()?;
    let current = proxy.clone();
    tokio::select! {
        _ = serve(&proxy,listener) => (),
        _ = control.run(move|| current.load().report(),|(next,tls),_| {
            let updated=proxy.load().reload(next,tls)?;
            proxy.store(Arc::new(updated));
            Ok(())
        })=>(),
    }
    proxy.load_full().relay.save().await;
    Ok(())
}

/// The relay's memory and pool limits for `narrows relay capacity`.
pub fn capacity(text: &str) -> Result<(crate::capacity::Memory, Report), crate::Error> {
    let (config, tls) = crate::config::relay::parse(text)?.value;
    let memory = config.memory;
    Ok((memory, Proxy::start(config, tls)?.report()))
}

const SOCKET: usize = 256 << 10;
const WINDOW: usize = 128 << 10;
#[derive(Default)]
struct Inbound {
    bodies: Pool,
    windows: Pool,
    timeouts: AtomicU64,
    refused: AtomicU64,
}
struct Proxy {
    config: Config,
    relay: Relay,
    inbound: Arc<Inbound>,
}

// Time a client connection may wait for a request head before closing.
const HEADER_READ: Duration = Duration::from_secs(30);

async fn serve(current: &Arc<ArcSwap<Proxy>>, listener: TcpListener) {
    loop {
        let socket = narrows::accept(&listener).await;
        // Reserve even before the HTTP/1 vs h2c preface is known.
        let Ok(slot) = current.load().window() else {
            continue;
        };
        let current = current.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let service = service_fn(move |request| {
                let proxy = current.load_full();
                async move { Ok::<_, Infallible>(proxy.handle(request).await) }
            });
            let mut server = Builder::new(TokioExecutor::new());
            // A client that sends no complete request head, also between
            // keep-alive requests, loses its connection and window.
            server
                .http1()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_READ);
            server
                .http2()
                .timer(TokioTimer::new())
                .keep_alive_interval(HEADER_READ / 2)
                .keep_alive_timeout(HEADER_READ / 2)
                // hyper's current defaults, pinned: the listener is on a
                // trusted network, but its limits should not move silently.
                .max_concurrent_streams(200)
                .max_header_list_size(16 << 10)
                .max_pending_accept_reset_streams(20)
                .initial_connection_window_size(WINDOW as u32)
                .initial_stream_window_size(WINDOW as u32)
                .max_send_buf_size(32 << 10);
            let _ = server.serve_connection(TokioIo::new(socket), service).await;
        });
    }
}

impl Proxy {
    fn start(config: Config, tls: TlsConnector) -> Result<Self, crate::Error> {
        let relay = Relay::with_connector(
            config.outer.authority().to_owned(),
            config.outer.host().to_owned(),
            tls,
            config.hints.clone(),
            None,
            &Budget::for_node(config.memory.bytes, 1)?,
        )?;
        Ok(Self {
            config,
            relay,
            inbound: Default::default(),
        })
    }
    fn reload(&self, config: Config, tls: TlsConnector) -> Result<Self, crate::Error> {
        narrows::require_unchanged(&[
            ("listen", self.config.listen != config.listen),
            ("outer", self.config.outer != config.outer),
            ("hints", self.config.hints != config.hints),
        ])?;
        let relay = self.relay.reconfigure(config.memory.bytes, tls)?;
        Ok(Self {
            config,
            relay,
            inbound: self.inbound.clone(),
        })
    }
    fn window(&self) -> Result<Charge, relay::Full> {
        self.inbound
            .windows
            .take(self.relay.inbound_limit(), SOCKET)
    }
    fn report(&self) -> Report {
        let mut r = self.relay.report();
        let memory = self.config.memory.bytes;
        r.budget(
            "bodies",
            self.inbound.bodies.used(),
            self.relay.inbound_limit(),
        );
        r.budget(
            "h2_windows",
            self.inbound.windows.used(),
            self.relay.inbound_limit(),
        );
        r.gauge("memory_limit_bytes", memory);
        r.counter(
            "body_idle_timeouts_total",
            self.inbound.timeouts.load(Relaxed),
        );
        r.counter("body_refusals_total", self.inbound.refused.load(Relaxed));
        r.status["memory_bytes"] = memory.into();
        r.status["max_body_bytes"] = self.config.max_body_bytes.into();
        r
    }
    async fn handle<B: hyper::body::Body<Data = Bytes> + Unpin>(
        &self,
        request: Request<B>,
    ) -> Response<Body> {
        let (mut parts, body) = request.into_parts();
        let config = &self.config;
        let mut log = Access::new(&parts.method, config.log.access);
        if parts.headers.get_all(UPGRADE).iter().any(|v| {
            v.as_bytes()
                .split(|&c| c == b',')
                .any(|s| s.trim_ascii().eq_ignore_ascii_case(b"websocket"))
        }) {
            return log.reject(StatusCode::UPGRADE_REQUIRED);
        }
        if parts.method == Method::CONNECT {
            return log.reject(StatusCode::METHOD_NOT_ALLOWED);
        }
        let Some((index, route)) = config.route(&parts.uri, &parts.headers) else {
            return log.reject(StatusCode::NOT_FOUND);
        };
        log.route = index + 1;
        relay::strip_hop_headers(&mut parts.headers);
        let Some(tenant) = config.tenant(&parts.headers) else {
            return log.reject(StatusCode::UNAUTHORIZED);
        };
        let session = config.session(&parts.headers);
        let Some(path) = parts
            .uri
            .path_and_query()
            .filter(|p| p.as_str().starts_with('/'))
            .cloned()
        else {
            return log.reject(StatusCode::BAD_REQUEST);
        };
        let (chunks, charge) = match self.read(body, &mut log).await {
            Ok(upload) => upload,
            Err(StatusCode::REQUEST_TIMEOUT) => {
                self.inbound.timeouts.fetch_add(1, Relaxed);
                return log.reject(StatusCode::REQUEST_TIMEOUT);
            }
            Err(StatusCode::SERVICE_UNAVAILABLE) => {
                self.inbound.refused.fetch_add(1, Relaxed);
                return log.busy("FULL", config.retry_after_seconds);
            }
            Err(status) => return log.reject(status),
        };
        let attempt = Attempt::new(
            route.target.clone(),
            path,
            parts.headers,
            tenant,
            session,
            Arc::new(chunks),
        );
        let deadline = Instant::now() + relay::DEFAULT_DEADLINE;
        // Link accounting can finish on either side of the HTTP body. Log
        // once both owners have dropped, including on client cancellation.
        if !log.enabled {
            let send =
                self.relay
                    .send_http_until(parts.method, attempt, Arc::new(charge), deadline, None);
            return match timeout_at(deadline, send).await {
                Ok(Ok(reply)) => reply,
                Ok(Err(e)) => log.failed(e.reason(), e.outcome(), config.retry_after_seconds),
                Err(_) => log.busy("DOWN", config.retry_after_seconds),
            };
        }
        let log = Arc::new(Mutex::new(log));
        let meter = log.clone();
        let send = self.relay.send_http_until(
            parts.method,
            attempt,
            Arc::new(charge),
            deadline,
            Some(Box::new(move |traffic| {
                meter.lock().unwrap().traffic = traffic
            })),
        );
        let reply = match timeout_at(deadline, send).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(e)) => {
                return log.lock().unwrap().failed(
                    e.reason(),
                    e.outcome(),
                    config.retry_after_seconds,
                );
            }
            Err(_) => return log.lock().unwrap().busy("DOWN", config.retry_after_seconds),
        };
        log.lock().unwrap().head(reply.status(), None);
        reply.map(|body| {
            let stream = body.into_data_stream().map(move |item| {
                match &item {
                    Ok(bytes) => log.lock().unwrap().output += bytes.len(),
                    Err(_) => log.lock().unwrap().outcome = Some("DOWN"),
                }
                item.map(hyper::body::Frame::data)
            });
            Body::new(http_body_util::StreamBody::new(stream))
        })
    }

    async fn read<B: hyper::body::Body<Data = Bytes> + Unpin>(
        &self,
        body: B,
        log: &mut Access,
    ) -> Result<(Vec<Bytes>, Charge), StatusCode> {
        let limit = self.config.max_body_bytes as u64;
        let size = body.size_hint();
        if size.lower() > limit {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        let max = size.upper().unwrap_or(limit).min(limit) as usize;
        let ceiling = self.relay.inbound_limit();
        let mut charge = self.inbound.bodies.take(ceiling, 0).unwrap();
        let idle = Duration::from_secs(self.config.body_idle_timeout_seconds.get().into());
        let mut deadline = Instant::now() + idle;
        let mut chunks = Vec::new();
        let mut buf = Vec::new();
        let mut stream = body.into_data_stream();
        while let Some(item) = timeout_at(deadline, stream.next())
            .await
            .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
        {
            let data = item.map_err(|_| StatusCode::BAD_REQUEST)?;
            if data.is_empty() {
                continue;
            }
            deadline = Instant::now() + idle;
            log.input += data.len();
            if log.input > max {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            // Coalesce even one-byte HTTP chunks. Charge before allocating,
            // and pass the permit to the relay along with the backing storage.
            let mut left = &data[..];
            while !left.is_empty() {
                if buf.len() == buf.capacity() {
                    if !buf.is_empty() {
                        chunks.push(Bytes::from(buf));
                    }
                    let size = (max - charge.bytes()).min(64 << 10);
                    charge
                        .grow(ceiling, size)
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
                    buf = Vec::with_capacity(size);
                }
                let n = left.len().min(buf.capacity() - buf.len());
                buf.extend_from_slice(&left[..n]);
                left = &left[n..];
            }
        }
        chunks.push(Bytes::from(buf));
        Ok((chunks, charge))
    }
}

struct Access {
    enabled: bool,
    method: &'static str,
    route: usize,
    start: Instant,
    head_us: u128,
    status: u16,
    input: usize,
    output: usize,
    traffic: Traffic,
    outcome: Option<&'static str>,
}

impl Access {
    fn new(method: &Method, enabled: bool) -> Self {
        Self {
            enabled,
            method: match *method {
                Method::POST => "POST",
                Method::GET => "GET",
                Method::PUT => "PUT",
                Method::PATCH => "PATCH",
                Method::DELETE => "DELETE",
                Method::HEAD => "HEAD",
                Method::OPTIONS => "OPTIONS",
                Method::CONNECT => "CONNECT",
                Method::TRACE => "TRACE",
                _ => "OTHER",
            },
            route: 0,
            start: Instant::now(),
            head_us: 0,
            status: 499,
            input: 0,
            output: 0,
            traffic: Traffic::default(),
            outcome: Some("CANCEL"),
        }
    }
    fn head(&mut self, status: StatusCode, outcome: Option<&'static str>) {
        self.head_us = self.start.elapsed().as_micros();
        self.status = status.as_u16();
        self.outcome = outcome;
    }
    fn reject(&mut self, status: StatusCode) -> Response<Body> {
        self.head(status, Some("REJECT"));
        Response::builder()
            .status(status)
            .body(Body::default())
            .unwrap()
    }
    // A body too big for the relay's encode pool fails the same way on
    // every retry: 413, as for one above `max_body_bytes`.
    fn failed(
        &mut self,
        reason: Option<relay::Reason>,
        outcome: relay::Outcome,
        retry: u32,
    ) -> Response<Body> {
        match (reason, outcome) {
            (Some(relay::Reason::RelayOversize), _) => self.reject(StatusCode::PAYLOAD_TOO_LARGE),
            (_, relay::Outcome::Full) => self.busy("FULL", retry),
            _ => self.busy("DOWN", retry),
        }
    }
    fn busy(&mut self, outcome: &'static str, retry: u32) -> Response<Body> {
        self.head(StatusCode::SERVICE_UNAVAILABLE, Some(outcome));
        Response::builder()
            .status(self.status)
            .header(RETRY_AFTER, retry)
            .body(Body::default())
            .unwrap()
    }
}

impl Access {
    /// A local failure, else the costliest path the body took.
    fn outcome(&self) -> &'static str {
        let t = self.traffic;
        self.outcome.unwrap_or(if t.resend_bytes > 0 {
            "MISS"
        } else if t.base_bytes > 0 {
            "BASE"
        } else if t.copy_bytes > 0 {
            "COPY"
        } else {
            "LIT"
        })
    }
}

impl Drop for Access {
    fn drop(&mut self) {
        if !self.enabled {
            return;
        }
        let t = self.traffic;
        let outcome = self.outcome();
        eprintln!(
            "narrows: method={} route={} status={} request_bytes={} http_response_bytes={} uplink_bytes={} copy_bytes={} lit_bytes={} head_us={} total_us={} outcome={}",
            self.method,
            self.route,
            self.status,
            self.input,
            self.output,
            t.uplink_bytes(),
            t.copy_bytes,
            t.lit_bytes,
            self.head_us,
            self.start.elapsed().as_micros(),
            outcome
        );
    }
}

#[cfg(test)]
mod tests;
