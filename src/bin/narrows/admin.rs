//! Serve bounded read-only HTTP and serialize file reloads with status snapshots.
//! Only the signal handler can publish a new configuration.
use crate::{
    Error, VERSION,
    config::{Admin, Loaded},
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use narrows::observe::Report;
use serde_json::json;
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    signal::unix::{Signal, SignalKind, signal},
    sync::Semaphore,
    time::{Instant, timeout},
};

struct Meta {
    role: &'static str,
    start: Instant,
    digest: String,
    reloads: [u64; 2],
    last: Option<Result<(), String>>,
}

impl Meta {
    fn annotate(&self, r: &mut Report) {
        let uptime = self.start.elapsed().as_secs_f64();
        r.status["role"] = json!(self.role);
        r.status["version"] = json!(VERSION);
        r.status["uptime_seconds"] = json!(uptime);
        r.status["config_digest"] = json!(self.digest);
        r.status["last_reload"] = match &self.last {
            None => json!({"result":"never"}),
            Some(Ok(())) => json!({"result":"success"}),
            Some(Err(reason)) => json!({"result":"error","reason":reason}),
        };
        r.gauge("uptime_seconds", uptime);
        r.gauge("ready", r.ready as u8);
        r.series(
            "config_reloads_total",
            "counter",
            "result",
            ["success", "error"],
            self.reloads,
        );
    }
}

type Parser<T> = fn(&str) -> Result<Loaded<T>, Error>;

pub struct Control<T> {
    path: String,
    admin: Option<Admin>,
    listener: Option<TcpListener>,
    parse: Parser<T>,
    hup: Signal,
    term: Signal,
    interrupt: Signal,
    meta: Arc<Mutex<Meta>>,
}

fn load<T>(path: &str, parse: Parser<T>) -> Result<(Loaded<T>, String), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("read config: {}", e.kind()))?;
    let loaded = parse(&text).map_err(|e| e.to_string())?;
    Ok((loaded, blake3::hash(text.as_bytes()).to_hex().to_string()))
}

impl<T: Send + 'static> Control<T> {
    pub async fn open(
        role: &'static str,
        path: &str,
        parse: Parser<T>,
    ) -> Result<(Self, T), Error> {
        let (loaded, digest) = load(path, parse)?;
        let admin = loaded.admin;
        let listener = match admin {
            Some(a) => Some(TcpListener::bind(a.listen).await?),
            None => None,
        };
        loaded.log.level.install();
        let (files, cores) = crate::capacity::files_and_cores();
        narrows::narrows_log!(
            Event,
            "capacity role={role} {} open_files={} cores={cores}",
            loaded.memory,
            files.map_or("unlimited".into(), |n| n.to_string())
        );
        let meta = Meta {
            role,
            start: Instant::now(),
            digest,
            reloads: [0; 2],
            last: None,
        };
        Ok((
            Self {
                path: path.into(),
                admin,
                listener,
                parse,
                hup: signal(SignalKind::hangup())?,
                term: signal(SignalKind::terminate())?,
                interrupt: signal(SignalKind::interrupt())?,
                meta: Arc::new(Mutex::new(meta)),
            },
            loaded.value,
        ))
    }

    pub fn started(&self) -> Result<(), Error> {
        let m = self.meta.lock().unwrap();
        narrows::narrows_log!(
            Event,
            "start role={} version={VERSION} config_digest={}",
            m.role,
            m.digest
        );
        if let Some(server) = &self.listener {
            println!("admin {}", server.local_addr()?);
        }
        Ok(())
    }

    pub async fn run(
        mut self,
        snapshot: impl Fn() -> Report + Send + Sync + 'static,
        apply: impl Fn(T, bool) -> Result<(), Error>,
    ) {
        let role = self.meta.lock().unwrap().role;
        let _stop = scopeguard::guard((), move |_| {
            narrows::narrows_log!(Event, "stop role={role}")
        });
        let http = serve(self.listener, self.meta.clone(), Arc::new(snapshot));
        let reload = async {
            while self.hup.recv().await.is_some() {
                let path = self.path.clone();
                let parse = self.parse;
                let parsed = tokio::task::spawn_blocking(move || load(&path, parse))
                    .await
                    .unwrap_or_else(|_| Err("config loader failed".into()));
                let mut meta = self.meta.lock().unwrap();
                let result = parsed.and_then(|(config, digest)| {
                    narrows::require_unchanged(&[("admin.listen", self.admin != config.admin)])
                        .map_err(|e| e.to_string())?;
                    apply(config.value, meta.digest == digest).map_err(|e| e.to_string())?;
                    config.log.level.install();
                    meta.digest = digest;
                    Ok(())
                });
                match &result {
                    Ok(()) => {
                        narrows::narrows_log!(Event, "config reload success digest={}", meta.digest)
                    }
                    Err(reason) => {
                        // Fixed categories across repeated attempts. Never key
                        // a limiter by a filename, digest or dynamic message.
                        let kind = if reason.starts_with("read config") {
                            0
                        } else if reason.contains("TOML") {
                            1
                        } else if reason.contains("TLS") {
                            2
                        } else if reason.starts_with("restart required") {
                            3
                        } else {
                            4
                        };
                        narrows::narrows_log!(Error[kind; 5], "config reload error reason={reason}");
                    }
                }
                meta.reloads[result.is_err() as usize] += 1;
                meta.last = Some(result);
            }
        };
        tokio::select! {_=http=>{},_=reload=>{},_=self.term.recv()=>{},_=self.interrupt.recv()=>{}}
    }
}

async fn serve(
    listener: Option<TcpListener>,
    meta: Arc<Mutex<Meta>>,
    snapshot: Arc<impl Fn() -> Report + Send + Sync + 'static>,
) {
    let Some(listener) = listener else {
        return std::future::pending().await;
    };
    let slots = Arc::new(Semaphore::new(16));
    loop {
        let socket = narrows::accept(&listener).await;
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let snapshot = snapshot.clone();
        let meta = meta.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let service = service_fn(move |req: Request<Incoming>| {
                let response = respond(req.method(), req.uri().path(), &meta, &*snapshot);
                std::future::ready(Ok::<_, Infallible>(response))
            });
            let mut builder = hyper::server::conn::http1::Builder::new();
            builder
                .keep_alive(false)
                .max_buf_size(16384)
                .max_headers(32);
            let _ = timeout(
                Duration::from_secs(5),
                builder.serve_connection(TokioIo::new(socket), service),
            )
            .await;
        });
    }
}

fn respond(
    method: &Method,
    path: &str,
    meta: &Mutex<Meta>,
    snapshot: &impl Fn() -> Report,
) -> Response<Full<Bytes>> {
    let plain = "text/plain; charset=utf-8";
    let (status, mime, body) = if *method != Method::GET {
        (StatusCode::METHOD_NOT_ALLOWED, plain, "GET only\n".into())
    } else if path == "/healthz" {
        (StatusCode::OK, plain, "ok\n".into())
    } else if matches!(path, "/readyz" | "/metrics" | "/status") {
        let mut r = {
            let m = meta.lock().unwrap();
            let mut r = snapshot();
            m.annotate(&mut r);
            r
        };
        match path {
            "/readyz" if r.ready => (StatusCode::OK, plain, "ready\n".into()),
            "/readyz" => (StatusCode::SERVICE_UNAVAILABLE, plain, "not ready\n".into()),
            "/metrics" => (
                StatusCode::OK,
                "text/plain; version=0.0.4; charset=utf-8",
                std::mem::take(&mut r.text),
            ),
            _ => (
                StatusCode::OK,
                "application/json",
                r.status.to_string() + "\n",
            ),
        }
    } else {
        (StatusCode::NOT_FOUND, plain, "not found\n".into())
    };
    Response::builder()
        .status(status)
        .header("content-type", mime)
        .header("cache-control", "no-store")
        .body(Full::new(Bytes::from(body)))
        .unwrap()
}

#[tokio::main(flavor = "current_thread")]
pub async fn status(addr: &str) -> Result<(), Error> {
    timeout(Duration::from_secs(5), async {
        let io = TokioIo::new(TcpStream::connect(addr).await?);
        let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await?;
        tokio::spawn(connection);
        let req = Request::get("/status")
            .header("host", addr)
            .body(http_body_util::Empty::<Bytes>::new())?;
        let response = sender.send_request(req).await?;
        if response.status() != 200 {
            return Err::<(), Error>("status request failed".into());
        }
        let data = Limited::new(response.into_body(), 65536)
            .collect()
            .await
            .map_err(|_| "invalid status body")?
            .to_bytes();
        let status: serde_json::Value = serde_json::from_slice(&data)?;
        println!("{}", serde_json::to_string_pretty(&status)?);
        Ok(())
    })
    .await?
}
