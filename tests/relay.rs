//! Exercise the published CLI and its per-request traffic counters over real
//! sockets. All upstream data, keys and TLS identities are local fixtures.
pub mod support;
use bytes::Bytes;
use http::{Request, Response, Version, request::Builder};
use http_body_util::BodyExt;
use hyper::{
    body::Incoming,
    client::conn::{http1, http2},
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use narrows::{Body, Tls, serve_inner, serve_outer};
use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
};
use support::Within;
use support::server::{bytes, full, serve, stream};
use tokio::{
    net::TcpStream,
    sync::{Notify, mpsc},
};

const CHAT: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"one\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"two\"}}]}\n\ndata: [DONE]\n\n";
const MESSAGES: &str = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"text\":\"one\"}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"text\":\"two\"}}\n\n";
const RESPONSES: &str = "data: {\"type\":\"response.output_text.delta\",\"sequence_number\":9,\"delta\":\"a\"}\n\ndata: {\"type\":\"response.output_text.delta\",\"sequence_number\":10,\"delta\":\"b\"}\n\n";

use support::listener;

struct Fixture {
    dir: support::Temp,
    target: SocketAddr,
    outer: SocketAddr,
    cancelled: Arc<Notify>,
}

impl Fixture {
    async fn start() -> Self {
        let dir = support::Temp::create();
        let http = listener().await;
        let target = http.local_addr().unwrap();
        let cancelled = Arc::new(Notify::new());
        let stopped = cancelled.clone();
        serve(http, move |request| {
            let stopped = stopped.clone();
            async move {
                let (parts, data) = request.into_parts();
                assert_eq!(parts.headers["host"], target.to_string());
                assert!(!parts.headers.contains_key("x-remove"));
                assert!(!parts.headers.contains_key("x-also-remove"));
                let mut reply = Response::builder()
                    .header("set-cookie", "first=one")
                    .header("set-cookie", "second=two")
                    .header("connection", "x-local")
                    .header("x-local", "hidden");
                let path = parts.uri.path();
                let content = match path {
                    "/v1/chat/completions" => CHAT,
                    "/v1/messages" => MESSAGES,
                    "/v1/responses" => RESPONSES,
                    "/v1/hang" => {
                        let chunks = async_stream::stream! {
                            let _guard = scopeguard::guard(stopped, |n| n.notify_one());
                            yield Ok::<_,std::io::Error>(Bytes::from_static(b": first\n\n"));
                            std::future::pending::<()>().await;
                        };
                        return reply
                            .header("content-type", "text/event-stream")
                            .body(stream(chunks))
                            .unwrap();
                    }
                    "/v1/error" => {
                        reply = reply.status(429).header("retry-after", "19");
                        " { \"error\" : \"busy\" }\r\n"
                    }
                    "/v1/json" => "{ \"result\": 1.2300, \"raw\": \"\\u0041\" }\n",
                    "/v1/inspect" => {
                        assert!(!parts.headers.contains_key("content-length"));
                        assert!(!parts.headers.contains_key("transfer-encoding"));
                        assert_eq!(parts.headers["authorization"], "Bearer private-fixture");
                        assert_eq!(parts.headers["x-api-key"], "another-private-fixture");
                        assert_eq!(parts.headers["x-narrows-test"], "end-to-end");
                        return reply
                            .body(full(format!(
                                "{} {} {}",
                                parts.method,
                                parts.uri,
                                data.len()
                            )))
                            .unwrap();
                    }
                    _ => return reply.body(full(data)).unwrap(),
                };
                let mime = if matches!(path, "/v1/json" | "/v1/error") {
                    "application/json"
                } else {
                    "text/event-stream; charset=utf-8"
                };
                reply
                    .header("content-type", mime)
                    .body(full(content))
                    .unwrap()
            }
        });
        let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let pem = dir.0.join("cert.pem");
        let key = dir.0.join("key.pem");
        fs::write(&pem, identity.cert.pem()).unwrap();
        fs::write(&key, identity.signing_key.serialize_pem()).unwrap();
        let cert = pem.to_str().unwrap();
        let tls = Tls::load(cert, cert, key.to_str().unwrap()).unwrap();
        let public = listener().await;
        let outer = public.local_addr().unwrap();
        let wan = listener().await;
        let store = dir.0.join("store");
        fs::create_dir(&store).unwrap();
        let worker = narrows::WorkerConfig::new(store, vec![target]);
        let config =
            narrows::InnerConfig::new(wan.local_addr().unwrap(), None, worker, Default::default())
                .unwrap();
        tokio::spawn(serve_inner(config, narrows::WorkerMode::Embedded));
        let config = narrows::OuterConfig::new(
            tls,
            None,
            {
                let mut limits = narrows::OuterLimits::default();
                limits.large_share_percent = 1;
                limits
            },
            narrows::Compression::for_relay(),
        )
        .unwrap();
        tokio::spawn(serve_outer(public, wan, config));
        Self {
            dir,
            target,
            outer,
            cancelled,
        }
    }

    fn relay(&self, name: &str, outer: SocketAddr, extra: &str) -> RelayProcess {
        let path = self.dir.0.join(format!("{name}.toml"));
        fs::write(
            &path,
            format!(
                r#"
listen = "127.0.0.1:0"
outer = "{outer}"
hints = "{name}.hints"
memory_bytes = 268435456
max_body_bytes = 6000000
{extra}
[log]
access = true
[tls]
cert = "cert.pem"
ca = "cert.pem"
key = "key.pem"

[[routes]]
host = "127.0.0.1"
prefix = "/v1/"
target = "http://{}"
"#,
                self.target
            ),
        )
        .unwrap();
        RelayProcess::new(&path)
    }
}

struct RelayProcess {
    child: support::Process,
    url: String,
    logs: mpsc::UnboundedReceiver<String>,
}
impl RelayProcess {
    fn new(path: &Path) -> Self {
        let mut child = support::spawn(
            Command::new(env!("CARGO_BIN_EXE_narrows"))
                .arg("relay")
                .arg(path)
                .current_dir(path.parent().unwrap())
                .env("TOKIO_WORKER_THREADS", "2")
                .stdout(Stdio::piped()),
        );
        let (tx, logs) = mpsc::unbounded_channel();
        let stderr = child.stderr.take().unwrap();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines() {
                let line = line.unwrap();
                assert!(!line.contains("private-fixture") && !line.contains("/v1/"));
                if line.starts_with("narrows: method=") && tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut process = Self {
            child,
            url: String::new(),
            logs,
        };
        let addr = support::Lines::new(process.child.stdout.take().unwrap(), |_| {})
            .next("the relay to print its address");
        process.url = format!("http://{addr}");
        process
    }

    /// Stop like a service manager does and wait for the exit.
    fn terminate(self) {
        let child = scopeguard::ScopeGuard::into_inner(self.child);
        let pid = rustix::process::Pid::from_child(&child);
        rustix::process::kill_process(pid, rustix::process::Signal::TERM).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(child.wait_with_output().unwrap()));
        let exit = rx
            .recv_timeout(support::WAIT)
            .expect("relay to exit on SIGTERM");
        assert!(exit.status.success(), "{exit:?}");
    }

    async fn log(&mut self) -> String {
        let line = self.logs.recv().within("an access log line").await.unwrap();
        assert!(!line.contains("private-fixture") && !line.contains("/v1/"));
        assert!(line.starts_with("narrows: method="));
        line
    }

    async fn ready(&mut self) {
        self.probe().within("the relay to admit a probe").await
    }
    async fn probe(&mut self) {
        loop {
            let request = Request::post(format!("{}/v1/echo", self.url))
                .header("authorization", "Bearer probe");
            let response = send(request, full("probe")).await;
            let status = response.status();
            let data = bytes(response).await;
            self.log().await;
            if status == 200 {
                assert_eq!(data, "probe");
                break;
            }
            assert_eq!(status, 503);
            tokio::task::yield_now().await;
        }
    }

    // Large bodies over HTTP/2 exercise the relay's own receive window.
    async fn echo(&mut self, body: &str, key: &str) -> String {
        let request = Request::post(format!("{}/v1/echo", self.url))
            .version(Version::HTTP_2)
            .header("x-api-key", key);
        let reply = send(request, full(body.to_owned())).await;
        assert_eq!(reply.status(), 200);
        assert_eq!(bytes(reply).await, body);
        let log = self.log().await;
        let sizes = format!(
            "route=1 status=200 request_bytes={0} http_response_bytes={0} ",
            body.len()
        );
        assert!(log.contains(&sizes), "{log}");
        log
    }
}

fn counter(log: &str, name: &str) -> u64 {
    log.split_whitespace()
        .find_map(|s| s.strip_prefix(name))
        .unwrap()
        .parse()
        .unwrap()
}

async fn send(request: Builder, body: Body) -> Response<Incoming> {
    let request = request.body(body).unwrap();
    let stage = format!("the response to {} {}", request.method(), request.uri());
    exchange(request).within(&stage).await
}
async fn exchange(mut request: Request<Body>) -> Response<Incoming> {
    let authority = request.uri().authority().unwrap().clone();
    let io = TokioIo::new(TcpStream::connect(authority.as_str()).await.unwrap());
    if request.version() == Version::HTTP_2 {
        let (mut client, connection) = http2::handshake(TokioExecutor::new(), io).await.unwrap();
        tokio::spawn(connection);
        client.send_request(request).await.unwrap()
    } else {
        request
            .headers_mut()
            .entry("host")
            .or_insert_with(|| authority.as_str().parse().unwrap());
        *request.uri_mut() = request.uri().path_and_query().unwrap().clone().into();
        let (mut client, connection) = http1::handshake(io).await.unwrap();
        tokio::spawn(connection);
        client.send_request(request).await.unwrap()
    }
}

#[tokio::test]
async fn transparent_http_and_disconnect() {
    let f = Fixture::start().await;
    let mut relay = f.relay("one", f.outer, "");
    relay.ready().await;
    for version in [Version::HTTP_11, Version::HTTP_2] {
        for path in ["chat/completions", "messages", "responses", "json", "error"] {
            let request = |base: &str, version| {
                let post = Request::post(format!("{base}/v1/{path}"))
                    .version(version)
                    .header("authorization", "Bearer private-fixture");
                send(post, full("private-fixture"))
            };
            let direct = request(&format!("http://{}", f.target), Version::HTTP_11).await;
            let through = request(&relay.url, version).await;
            assert_eq!(through.version(), version);
            assert_eq!(through.status(), direct.status());
            for name in [
                "content-type",
                "retry-after",
                "set-cookie",
                "content-length",
            ] {
                assert!(
                    through
                        .headers()
                        .get_all(name)
                        .iter()
                        .eq(direct.headers().get_all(name))
                );
            }
            assert!(!through.headers().contains_key("x-local"));
            assert_eq!(bytes(through).await, bytes(direct).await);
            assert!(relay.log().await.contains("outcome=LIT"));
        }
        let mut request = Request::get(format!("{}/v1/inspect?a=%2F+b&b=2", relay.url))
            .version(version)
            .header("authorization", "Bearer private-fixture")
            .header("x-api-key", "another-private-fixture")
            .header("x-narrows-test", "end-to-end");
        if version == Version::HTTP_11 {
            request = request
                .header("connection", "keep-alive, X-Remove")
                .header("connection", "X-Also-Remove")
                .header("x-remove", "private-fixture")
                .header("x-also-remove", "private-fixture");
        }
        let response = send(request, Body::default()).await;
        assert_eq!(response.version(), version);
        assert_eq!(bytes(response).await, "GET /v1/inspect?a=%2F+b&b=2 0");
        relay.log().await;
    }
    let request = Request::post(format!("{}/v1/hang", relay.url))
        .header("authorization", "Bearer private-fixture");
    let mut reply = send(request, full("x")).await;
    let first = reply
        .frame()
        .within("reply.frame()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.into_data().unwrap(), ": first\n\n");
    drop(reply);
    f.cancelled
        .notified()
        .within("f.cancelled.notified()")
        .await;
    relay.log().await;
}

#[tokio::test]
async fn growing_conversation_across_relays_and_tenants() {
    let f = Fixture::start().await;
    let mut a = f.relay("a", f.outer, "");
    a.ready().await;
    let mut text = vec![0; 200_000];
    blake3::Hasher::new().finalize_xof().fill(&mut text);
    let text: String = text.iter().map(|b| (b'a' + b % 26) as char).collect();
    let first = format!(r#"{{"messages":["{text}"]}}"#);
    let second = format!(r#"{{"messages":["{text}","another"]}}"#);
    let third = format!(r#"{{"messages":["{text}","another","third"]}}"#);
    let initial = a.echo(&first, "private-fixture").await;
    let initial_up = counter(&initial, "uplink_bytes=");
    assert!(initial_up > 100_000 && counter(&initial, "copy_bytes=") == 0);
    let next = a.echo(&second, "private-fixture").await;
    assert!(
        next.contains("outcome=COPY")
            && counter(&next, "copy_bytes=") > 0
            && counter(&next, "uplink_bytes=") < initial_up / 20
    );
    // Hints are saved on shutdown and loaded on start: the restarted
    // relay copies from the base it learned before.
    a.terminate();
    let mut a = f.relay("a", f.outer, "");
    a.ready().await;
    let restarted = a.echo(&second, "private-fixture").await;
    assert!(restarted.contains("outcome=COPY"), "{restarted}");
    let mut b = f.relay("b", f.outer, "");
    // Wait only for the mTLS connection. The very first admitted request
    // on B must ask the inner for a base that was stored through A.
    let remote = async {
        loop {
            let request =
                Request::post(format!("{}/v1/echo", b.url)).header("x-api-key", "private-fixture");
            let response = send(request, full(third.clone())).await;
            let status = response.status();
            let data = bytes(response).await;
            let log = b.log().await;
            if status == 200 {
                assert_eq!(data, third);
                break log;
            }
            assert!(
                status == 503
                    && log.contains("outcome=DOWN")
                    && counter(&log, "uplink_bytes=") == 0
            );
        }
    }
    .within("relay b to reach outer")
    .await;
    assert!(
        remote.contains("outcome=BASE")
            && counter(&remote, "copy_bytes=") > 0
            && counter(&remote, "uplink_bytes=") < initial_up / 20
    );
    let isolated = b.echo(&third, "second-private-fixture").await;
    assert_eq!(counter(&isolated, "copy_bytes="), 0);
    assert!(counter(&isolated, "lit_bytes=") > 100_000);
}

#[tokio::test]
async fn local_errors_and_outer_refusal() {
    let f = Fixture::start().await;
    let mut relay = f.relay("full", f.outer, "retry_after_seconds = 17");
    relay.ready().await;
    let url = format!("{}/v1/echo", relay.url);
    let post = || Request::post(&url).header("authorization", "Bearer private-fixture");
    // At the configured 1% large upload share the 120 second deadline
    // cannot accommodate 5 MB, even though it would compress easily.
    // A body of exactly max_body_bytes is admitted locally, then refused
    // as FULL by the outer; one byte more is 413 from its length alone.
    for size in [5_000_000, 6_000_000] {
        let refused = send(post(), full(vec![42; size])).await;
        assert_eq!(refused.status(), 503);
        assert_eq!(refused.headers()["retry-after"], "17");
        let log = relay.log().await;
        assert!(log.contains("outcome=FULL") && counter(&log, "uplink_bytes=") > 0);
    }
    // HTTP/2, so an early refusal cannot race the client's body write.
    let over_h2 = || post().version(Version::HTTP_2);
    assert_eq!(
        send(over_h2(), full(vec![42; 6_000_001])).await.status(),
        413
    );

    let large = stream(futures_util::stream::iter([
        Ok::<_, std::io::Error>(Bytes::from(vec![42; 3_000_000])),
        Ok(Bytes::from(vec![42; 3_000_001])),
    ]));
    assert_eq!(send(over_h2(), large).await.status(), 413);
    assert_eq!(
        send(Request::post(&url), Body::default()).await.status(),
        401
    );
    let upgrade = Request::get(&url)
        .header("connection", "upgrade")
        .header("upgrade", "WebSocket");
    assert_eq!(send(upgrade, Body::default()).await.status(), 426);
    assert_eq!(
        send(post().header("host", "other.invalid"), Body::default())
            .await
            .status(),
        404
    );
    let down = listener().await;
    let mut offline = f.relay("down", down.local_addr().unwrap(), "allow_anonymous = true");
    let r = send(
        Request::post(format!("{}/v1/echo", offline.url)),
        full("private-fixture"),
    )
    .await;
    assert_eq!(r.status(), 503);
    assert_eq!(r.headers()["retry-after"], "5");
    assert!(offline.log().await.contains("outcome=DOWN"));
}
