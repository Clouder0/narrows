//! Real CLI listeners, parent/worker IPC and signal publication under concurrent HTTP.
#[path = "observability/drill.rs"]
mod drill;
pub mod support;
use http::{Request, Response};
use hyper_util::rt::TokioIo;
use rustix::process::{Pid, Signal, kill_process};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use support::Within;
use support::server::{bytes, full, serve};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const BIN: &str = env!("CARGO_BIN_EXE_narrows");
const ADMIN: &str = "[admin]\nlisten='127.0.0.1:0'\n";
const TLS: &str = "[tls]\ncert='node.pem'\nkey='node.key'\nca='node.pem'\n";
struct Node {
    child: support::Process,
    logs: support::Lines,
    path: PathBuf,
    admin: SocketAddr,
    ports: Vec<SocketAddr>,
}

impl Node {
    fn start(root: &Path, role: &str, text: &str) -> Self {
        Self::binary(root, role, text, Path::new(BIN))
    }
    fn binary(root: &Path, role: &str, text: &str, bin: &Path) -> Self {
        let path = root.join(format!("{role}.toml"));
        fs::write(&path, text).unwrap();
        let mut child = support::spawn(
            Command::new(bin)
                .arg(role)
                .arg(&path)
                .current_dir(root)
                .env("TOKIO_WORKER_THREADS", "2")
                .stdout(Stdio::piped()),
        );
        let logs = support::Lines::new(child.stderr.take().unwrap(), |_| {});
        let mut ports = vec![];
        let lines = support::Lines::new(child.stdout.take().unwrap(), |_| {});
        let admin = loop {
            let line = lines.next(&format!("{role} to print its addresses"));
            if let Some(s) = line.strip_prefix("admin ") {
                break s.parse().unwrap();
            }
            ports.push(line.parse().unwrap());
        };
        Self {
            child,
            logs,
            path,
            admin,
            ports,
        }
    }
    async fn get(&self, path: &str) -> (u16, String) {
        http(self.admin, path, None).await
    }
    async fn status(&self) -> Value {
        let (code, data) = self.get("/status").await;
        assert_eq!(code, 200);
        serde_json::from_str(&data).unwrap()
    }
    async fn wait(&self, state: &str, predicate: impl Fn(&Value) -> bool) -> Value {
        async {
            loop {
                let snapshot = self.status().await;
                if predicate(&snapshot) {
                    return snapshot;
                }
                tokio::task::yield_now().await;
            }
        }
        .within(state)
        .await
    }
    async fn ready(&self, expected: bool) {
        self.wait(&format!("ready={expected}"), |s| s["ready"] == expected)
            .await;
        assert_eq!(
            self.get("/readyz").await.0,
            if expected { 200 } else { 503 }
        );
        assert_eq!(self.get("/healthz").await.0, 200);
    }
    async fn reload(&self, text: &str, result: &str) -> Value {
        let count = |s: &str| {
            s.lines()
                .find(|l| l.contains(&format!("config_reloads_total{{result=\"{result}\"}}")))
                .unwrap()
                .split_whitespace()
                .last()
                .unwrap()
                .parse::<u64>()
                .unwrap()
        };
        let before = count(&self.get("/metrics").await.1);
        fs::write(&self.path, text).unwrap();
        kill_process(Pid::from_raw(self.child.id() as i32).unwrap(), Signal::HUP).unwrap();
        async {
            loop {
                let n = count(&self.get("/metrics").await.1);
                if n != before {
                    assert_eq!(n, before + 1);
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        .within("the reload to be counted")
        .await;
        let state = self.status().await;
        assert_eq!(state["last_reload"]["result"], result, "{state}");
        state
    }
}

async fn http(addr: SocketAddr, path: &str, data: Option<&'static str>) -> (u16, String) {
    request(addr, path, data)
        .within(&format!("HTTP {path} on {addr}"))
        .await
}
async fn request(addr: SocketAddr, path: &str, data: Option<&'static str>) -> (u16, String) {
    let io = TokioIo::new(TcpStream::connect(addr).await.unwrap());
    let (mut tx, driver) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(driver);
    let request = if data.is_some() {
        Request::post(path)
    } else {
        Request::get(path)
    };
    let reply = tx
        .send_request(
            request
                .header("host", "localhost")
                .body(full(data.unwrap_or_default()))
                .unwrap(),
        )
        .await
        .unwrap();
    (
        reply.status().as_u16(),
        String::from_utf8(bytes(reply).await.to_vec()).unwrap(),
    )
}

async fn upstream(answer: &'static str) -> SocketAddr {
    let socket = support::listener().await;
    let addr = socket.local_addr().unwrap();
    serve(socket, move |_| async move { Response::new(full(answer)) });
    addr
}

#[tokio::test]
async fn live_configuration_and_metrics() {
    let dir = support::Temp::create();
    let root = &dir.0;
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    fs::write(root.join("node.pem"), cert.cert.pem()).unwrap();
    fs::write(root.join("node.key"), cert.signing_key.serialize_pem()).unwrap();
    fs::create_dir(root.join("store")).unwrap();
    let a = upstream("old").await;
    let b = upstream("new").await;
    let outer_file = format!(
        "listen='127.0.0.1:0'\nwan_listen='127.0.0.1:0'\nmemory_bytes=1073741824\ntunnel=true\n{ADMIN}{TLS}"
    );
    let outer = Node::start(root, "outer", &outer_file);
    let relay_file = format!(
        "listen='127.0.0.1:0'\nouter='{}'\nallow_anonymous=true\nmemory_bytes=134217728\nmax_body_bytes=1024\n{ADMIN}{TLS}[[routes]]\nprefix='/'\ntarget='http://{a}'\n",
        outer.ports[0]
    );
    let relay = Node::start(root, "relay", &relay_file);
    let addr = relay.ports[0];
    relay
        .wait("the relay to see outer", |s| s["peers"]["outer"] == true)
        .await;
    relay.ready(false).within("relay.ready(false)").await;
    outer.ready(false).within("outer.ready(false)").await;
    let inner_file = format!(
        "outer='{}'\ntunnel=true\nmemory_bytes=281018368\n{ADMIN}[worker]\nstore='store'\nallowlist=['{a}','{b}']\n",
        outer.ports[1]
    );
    let inner = Node::start(root, "inner", &inner_file);
    let mut metrics = String::new();
    for node in [&relay, &outer, &inner] {
        node.ready(true).within("node.ready(true)").await;
        assert_eq!(http(node.admin, "/status", Some("")).await.0, 405);
        assert_eq!(node.get("/missing").await.0, 404);
        metrics.push_str(&node.get("/metrics").await.1);
    }
    check_metrics(&metrics);
    let mut held = TcpStream::connect(addr).await.unwrap();
    held.write_all(
        b"POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 6\r\n\r\na",
    )
    .await
    .unwrap();
    relay
        .wait("6 held body bytes", |s| {
            s["budgets"]["bodies"]["used_bytes"] == 6
        })
        .await;
    let updated = relay_file
        .replace(&a.to_string(), &b.to_string())
        .replace("max_body_bytes=1024", "max_body_bytes=4")
        .replace("134217728", "67108864");
    let state = relay.reload(&updated, "success").await;
    let digest = state["config_digest"].clone();
    assert_eq!(state["budgets"]["bodies"]["limit_bytes"], 16777216);
    assert_eq!(state["budgets"]["bodies"]["used_bytes"], 6);
    assert_eq!(http(addr, "/", Some("xyz")).await, (200, "new".into()));
    assert_eq!(http(addr, "/", Some("12345")).await.0, 413);
    held.write_all(b"bcdef").await.unwrap();
    let mut response = String::new();
    held.read_to_string(&mut response)
        .within("the held upload's response")
        .await
        .unwrap();
    assert!(
        response.starts_with("HTTP/1.1 200") && response.contains("old"),
        "{response}"
    );
    for (text, reason) in [
        ("top-secret-canary".to_owned(), "invalid relay TOML"),
        (
            relay_file.replace("listen='127.0.0.1:0'\nouter", "listen='127.0.0.1:1'\nouter"),
            "restart required: listen",
        ),
        (relay_file.replace("key='node.key'", "key='missing'"), "TLS"),
    ] {
        let s = relay.reload(&text, "error").await;
        assert_eq!(s["config_digest"], digest);
        assert!(
            s["last_reload"]["reason"]
                .as_str()
                .unwrap()
                .contains(reason),
            "{s}"
        );
        assert!(!s.to_string().contains("canary"));
        assert_eq!(http(addr, "/", Some("abc")).await, (200, "new".into()));
        assert_eq!(http(addr, "/", Some("12345")).await.0, 413);
    }
    relay.reload(&updated, "success").await;
    let limits = format!("{outer_file}[limits]\nrate_bytes_per_second=5000000\n");
    assert_eq!(
        outer.reload(&limits, "success").await["rate_bytes_per_second"]["limit"],
        5000000
    );
    let rejected = limits
        .replace("wan_listen='127.0.0.1:0'", "wan_listen='127.0.0.1:1'")
        .replace("5000000", "6000000");
    assert_eq!(
        outer.reload(&rejected, "error").await["rate_bytes_per_second"]["limit"],
        5000000
    );
    // At 268 MiB each scalable pool has half its default capacity.
    let snapshot = inner
        .reload(&inner_file.replace("281018368", "557842432"), "error")
        .await;
    assert!(
        snapshot["last_reload"]["reason"]
            .as_str()
            .unwrap()
            .contains("restart required: memory_bytes")
    );
    for (key, mib) in [
        ("uploads", 16),
        ("downlink_queue", 32),
        ("ipc", 16),
        ("rebuild", 160),
        ("replies", 8),
    ] {
        assert_eq!(snapshot["budgets"][key]["limit_bytes"], mib << 20, "{key}");
    }
    let denied = inner_file.replace(&b.to_string(), "127.0.0.1:1");
    inner.reload(&denied, "success").await;
    assert_eq!(http(addr, "/", Some("abc")).await.0, 503);
    let s = inner
        .reload(
            &inner_file.replace("store='store'", "store='other'"),
            "error",
        )
        .await;
    assert!(
        s["last_reload"]["reason"]
            .as_str()
            .unwrap()
            .contains("worker.store")
    );
    assert_eq!(http(addr, "/", Some("abc")).await.0, 503);
    inner.reload(&inner_file, "success").await;
    assert_eq!(http(addr, "/", Some("abc")).await.0, 200);
    let delivered = relay.get("/metrics").await.1;
    assert!(
        delivered
            .contains("narrows_relay_attempts_total{outcome=\"complete\",reason=\"none\"} 6\n"),
        "{delivered}"
    );
    assert!(
        delivered.contains("narrows_relay_end_seconds_count 6\n"),
        "{delivered}"
    );
    // The final stats message precedes release. No timer wait for a worker sample.
    inner.reload(&inner_file, "success").await;
    inner
        .wait("generation 2", |s| s["generations"]["current"] == 2)
        .await;
    let metrics = inner.get("/metrics").await.1;
    assert!(
        metrics.contains("narrows_inner_stored_total 6\n"),
        "{metrics}"
    );
    // Six requests had a nonempty response, two died at the allowlist.
    // All counts (including worker samples) survive handover.
    for stage in ["rebuild", "connect", "upstream", "hold"] {
        assert!(
            metrics.contains(&format!(
                "narrows_inner_stage_seconds_count{{stage=\"{stage}\"}} 6\n"
            )),
            "{stage}: {metrics}"
        );
    }
    assert!(delivered.contains("narrows_relay_stage_seconds_count{stage=\"prepare\"} 8\n"));
    assert!(delivered.contains("narrows_relay_stage_seconds_count{stage=\"remote\"} 6\n"));
    assert!(delivered.contains("narrows_relay_stage_seconds_count{stage=\"admit\"} 0\n"));
    let outer_metrics = outer.get("/metrics").await.1;
    assert!(
        outer_metrics
            .contains("narrows_outer_stage_seconds_count{stage=\"hold\",class=\"small\"} 6\n")
    );
    drop(outer);
    inner.ready(false).within("inner.ready(false)").await;
    relay.ready(false).within("relay.ready(false)").await;
    drop(relay.child);
    let log = relay.logs.collect();
    assert_eq!(log.matches("config reload success").count(), 2, "{log}");
    for reason in [
        "invalid relay TOML",
        "restart required: listen",
        "cannot load TLS",
    ] {
        assert!(log.contains(reason), "{log}");
    }
    assert!(!log.contains("canary") && !log.contains("method="), "{log}");
}

fn check_metrics(body: &str) {
    let names: BTreeSet<_> = body
        .lines()
        .filter_map(|l| l.strip_prefix("# TYPE "))
        .collect();
    let golden = include_str!("metrics.txt").lines().collect::<BTreeSet<_>>();
    assert_eq!(names, golden);
    let listed = include_str!("../docs/metrics.md")
        .lines()
        .filter_map(|line| {
            let fields = line.strip_prefix("| `narrows_")?;
            let (name, rest) = fields.split_once("` | ").unwrap();
            Some(format!(
                "narrows_{name} {}",
                rest.split_once(" | ").unwrap().0
            ))
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        names.iter().copied().collect::<Vec<_>>(),
        listed.iter().map(String::as_str).collect::<Vec<_>>()
    );
}

#[test]
fn dashboard_and_alerts_only_query_documented_samples() {
    let mut series = BTreeSet::new();
    for line in include_str!("metrics.txt").lines() {
        let (name, kind) = line.split_once(' ').unwrap();
        if kind == "histogram" {
            for suffix in ["bucket", "sum", "count"] {
                series.insert(format!("{name}_{suffix}"));
            }
        } else {
            series.insert(name.to_string());
        }
    }
    let check = |expr: &str| {
        let mut found = false;
        for name in expr
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .filter(|s| s.starts_with("narrows_"))
        {
            assert!(series.contains(name), "unknown metric {name}: {expr}");
            found = true;
        }
        assert!(found, "no Narrows series: {expr}");
    };
    let rules = include_str!("../examples/prometheus-rules.yml");
    let mut names = BTreeSet::new();
    for rule in rules.split("- alert: ").skip(1) {
        names.insert(rule.lines().next().unwrap());
        check(
            rule.split_once("expr:")
                .unwrap()
                .1
                .split("annotations:")
                .next()
                .unwrap(),
        );
    }
    assert_eq!(
        names,
        BTreeSet::from([
            "NarrowsFailures",
            "NarrowsRestart",
            "NarrowsDown",
            "NarrowsPeerVersion",
            "NarrowsStore"
        ])
    );
    let dashboard: Value = serde_json::from_str(include_str!("../examples/grafana.json")).unwrap();
    let panels = dashboard["panels"].as_array().unwrap();
    assert!(!panels.is_empty());
    for panel in panels {
        for target in panel["targets"].as_array().unwrap() {
            check(target["expr"].as_str().unwrap());
        }
    }
}
