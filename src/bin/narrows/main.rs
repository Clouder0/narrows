//! Standalone HTTP entry point. One route, one link attempt, no direct dial.
mod config;
use axum::body::Body;
use bytes::Bytes;
use config::Config;
use futures_util::StreamExt;
use http::{
    Method, Request, Response, StatusCode,
    header::{RETRY_AFTER, UPGRADE},
};
use http_body_util::BodyExt;
use hyper::{
    body::{Body as _, Incoming},
    service::service_fn,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use narrows::{
    Tls,
    relay::{self, Attempt, Budget, Relay, Traffic},
};
use std::{
    convert::Infallible,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout_at},
};

const USAGE: &str = "usage: narrows relay --config relay.toml\nSee examples/relay.toml for listener, mTLS and route settings.";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    narrows::cli::answer(USAGE);
    let args: Vec<_> = std::env::args().skip(1).collect();
    let file = match args.as_slice() {
        [command, flag] if command == "relay" && matches!(flag.as_str(), "-h" | "--help") => {
            println!("{USAGE}");
            return Ok(());
        }
        [command, flag, file] if command == "relay" && flag == "--config" => file,
        _ => return Err(USAGE.into()),
    };
    let config = Config::parse(&std::fs::read_to_string(file)?)?;
    let tls = Tls::load(&config.ca, &config.cert, &config.key)?;
    let listener = TcpListener::bind(config.listen).await?;
    let proxy = Proxy::start(config, tls)?;
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    println!("{}", listener.local_addr()?);
    tokio::select! {
        _ = proxy.serve(listener) => (),
        _ = term.recv() => (),
        _ = interrupt.recv() => (),
    }
    proxy.link.save().await;
    Ok(())
}

struct Proxy {
    config: Config,
    link: Relay,
    bodies: Arc<Semaphore>,
}

impl Proxy {
    fn start(config: Config, tls: Tls) -> io::Result<Arc<Self>> {
        let memory = config.memory_mib << 20;
        let link = Relay::with_connector(
            config.outer.authority().to_owned(),
            config.outer.host().to_owned(),
            tls.client()?,
            config.hints.clone(),
            None,
            &Budget::for_node(memory, 1),
        )?;
        Ok(Arc::new(Self {
            config,
            link,
            bodies: Arc::new(Semaphore::new(memory / 4)),
        }))
    }

    async fn serve(self: &Arc<Self>, mut listener: TcpListener) {
        // Bound live sockets as well as the bodies retained across uploads.
        let sockets = Arc::new(Semaphore::new(self.config.memory_mib * 4));
        loop {
            let slot = sockets.clone().acquire_owned().await.unwrap();
            let (socket, _) = axum::serve::Listener::accept(&mut listener).await;
            let proxy = self.clone();
            tokio::spawn(async move {
                let _slot = slot;
                let service = service_fn(move |request| {
                    let proxy = proxy.clone();
                    async move { Ok::<_, Infallible>(proxy.handle(request).await) }
                });
                let _ = Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    }

    async fn handle(&self, request: Request<Incoming>) -> Response<Body> {
        let (mut parts, body) = request.into_parts();
        let config = &self.config;
        let mut log = Access::new(parts.method.clone());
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
            Err(StatusCode::SERVICE_UNAVAILABLE) => return log.busy("FULL", config.retry_after),
            Err(status) => return log.reject(status),
        };
        let attempt = Attempt {
            target: route.target.clone(),
            path,
            headers: parts.headers,
            tenant,
            session,
            chunks,
        };
        let deadline = Instant::now() + Duration::from_secs(120);
        // Link accounting can finish on either side of the HTTP body. Log
        // once both owners have dropped, including on client cancellation.
        let log = Arc::new(Mutex::new(log));
        let meter = log.clone();
        let send = self.link.send_http_until(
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
            Ok(Err(relay::Error::Full)) => {
                return log.lock().unwrap().busy("FULL", config.retry_after);
            }
            _ => return log.lock().unwrap().busy("DOWN", config.retry_after),
        };
        log.lock().unwrap().head(reply.status(), None);
        let mut response = Response::new(Body::empty());
        *response.status_mut() = reply.status();
        *response.headers_mut() = reply.headers().clone();
        let mut stream = reply.bytes_stream();
        *response.body_mut() = Body::from_stream(async_stream::stream! {
            while let Some(item) = stream.next().await {
                match &item {
                    Ok(bytes) => log.lock().unwrap().output += bytes.len(),
                    Err(_) => log.lock().unwrap().outcome = Some("DOWN"),
                }
                yield item;
            }
        });
        response
    }

    async fn read(
        &self,
        body: Incoming,
        log: &mut Access,
    ) -> Result<(Vec<Bytes>, OwnedSemaphorePermit), StatusCode> {
        let limit = self.config.max_body_bytes as u64;
        let size = body.size_hint();
        if size.lower() > limit {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        let max = size.upper().unwrap_or(limit).min(limit) as usize;
        let mut charge = self.bodies.clone().try_acquire_many_owned(0).unwrap();
        let mut chunks = Vec::new();
        let mut buf = Vec::new();
        let mut stream = body.into_data_stream();
        while let Some(item) = stream.next().await {
            let data = item.map_err(|_| StatusCode::BAD_REQUEST)?;
            log.input += data.len();
            if log.input > max {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            // Coalesce even one-byte HTTP chunks. Charge before allocating,
            // and pass the permit to the link along with the backing storage.
            let mut left = &data[..];
            while !left.is_empty() {
                if buf.len() == buf.capacity() {
                    if !buf.is_empty() {
                        chunks.push(Bytes::from(buf));
                    }
                    let size = (max - charge.num_permits()).min(64 << 10);
                    charge.merge(
                        self.bodies
                            .clone()
                            .try_acquire_many_owned(size as u32)
                            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?,
                    );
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
    method: Method,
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
    fn new(method: Method) -> Self {
        Self {
            method,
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
            .body(Body::empty())
            .unwrap()
    }
    fn busy(&mut self, outcome: &'static str, retry: u32) -> Response<Body> {
        self.head(StatusCode::SERVICE_UNAVAILABLE, Some(outcome));
        Response::builder()
            .status(self.status)
            .header(RETRY_AFTER, retry)
            .body(Body::empty())
            .unwrap()
    }
}

impl Drop for Access {
    fn drop(&mut self) {
        let t = self.traffic;
        let outcome = self.outcome.unwrap_or(if t.resend_bytes > 0 {
            "MISS"
        } else if t.base_bytes > 0 {
            "BASE"
        } else if t.copy_bytes > 0 {
            "COPY"
        } else {
            "LIT"
        });
        eprintln!(
            "method={} route={} status={} in={} out={} up={} copy={} lit={} head_us={} total_us={} outcome={}",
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
