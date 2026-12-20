//! Failure drills use real CLI processes. Observe only stderr and Prometheus.
use super::*;

struct Stack {
    relay: Node,
    inner: Node,
    outer: Node,
    _dir: support::Temp,
}

fn sample(body: &str, key: &str) -> u64 {
    body.lines()
        .find_map(|line| {
            let (name, n) = line.split_once(' ')?;
            (name == key).then(|| n.parse().unwrap())
        })
        .unwrap_or_else(|| panic!("missing {key}"))
}

impl Node {
    async fn metric(&self, name: &str, expected: impl Fn(u64) -> bool) {
        async {
            loop {
                let value = sample(&self.get("/metrics").await.1, name);
                if expected(value) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        }
        .within(name)
        .await
    }

    async fn failed(&self, series: &str, outcome: &str, reason: &str) -> String {
        self.metric(
            &format!("narrows_{series}_total{{outcome=\"{outcome}\",reason=\"{reason}\"}}"),
            |n| n == 1,
        )
        .await;
        let line = self
            .logs
            .find(&format!("outcome={outcome} reason={reason} "));
        let id = line
            .split_once("failed attempt=")
            .unwrap()
            .1
            .split_once(' ')
            .unwrap()
            .0;
        assert_eq!(id.len(), 16);
        assert_ne!(u64::from_str_radix(id, 16).unwrap(), 0);
        id.to_owned()
    }
}

impl Stack {
    async fn start(allowed: bool, outer_bin: &Path) -> Self {
        let dir = support::Temp::create();
        let root = &dir.0;
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        fs::write(root.join("node.pem"), cert.cert.pem()).unwrap();
        fs::write(root.join("node.key"), cert.signing_key.serialize_pem()).unwrap();
        fs::create_dir(root.join("store")).unwrap();
        let target = upstream("ok").await;
        let outer = Node::binary(
            root,
            "outer",
            &format!(
                "listen='127.0.0.1:0'\nwan_listen='127.0.0.1:0'\nmemory_bytes=1073741824\ntunnel=true\n{ADMIN}{TLS}[limits]\nrate_bytes_per_second=1500000\nmax_wait_ms=1000\nlarge_share_percent=95\n"
            ),
            outer_bin,
        );
        let allow = if allowed { target } else { outer.ports[0] };
        let inner = Node::start(
            root,
            "inner",
            &format!(
                "outer='{}'\nmemory_bytes=557842432\ntunnel=true\n{ADMIN}[worker]\nstore='store'\nallowlist=['{allow}']\n",
                outer.ports[1]
            ),
        );
        let relay = Node::start(
            root,
            "relay",
            &format!(
                "listen='127.0.0.1:0'\nouter='{}'\nallow_anonymous=true\nmemory_bytes=1073741824\nmax_body_bytes=4194304\n{ADMIN}{TLS}[[routes]]\nprefix='/'\ntarget='http://{target}'\n",
                outer.ports[0]
            ),
        );
        Self {
            outer,
            inner,
            relay,
            _dir: dir,
        }
    }

    // Incompressible cold bodies: each is larger than the h2 windows.
    // Hold the clients open while the paced WAN keeps END at the relay.
    async fn uploads(&self, count: usize) -> Vec<TcpStream> {
        self.relay.metric("narrows_relay_ready", |n| n == 1).await;
        let barrier = &tokio::sync::Barrier::new(count);
        futures_util::future::join_all((0..count).map(|i| async move {
            let mut data = vec![0; 2 << 20];
            blake3::Hasher::new()
                .update(&i.to_le_bytes())
                .finalize_xof()
                .fill(&mut data);
            let mut client = TcpStream::connect(self.relay.ports[0]).await.unwrap();
            client
                .write_all(
                    format!(
                        "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
                        data.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            barrier.wait().await;
            client.write_all(&data).await.unwrap();
            client
        }))
        .await
    }
    async fn in_flight(&self) -> Vec<TcpStream> {
        let clients = self.uploads(1).within("cold upload").await;
        self.outer
            .metric(
                "narrows_outer_stage_seconds_count{stage=\"queue\",class=\"large\"}",
                |n| n == 1,
            )
            .await;
        clients
    }
}

#[tokio::test]
async fn stop_outer() {
    let mut stack = Stack::start(true, Path::new(BIN)).await;
    let _clients = stack.in_flight().await;
    stack.outer.child.kill().unwrap();
    stack
        .relay
        .failed("relay_attempts", "disconnect", "relay_link_lost")
        .await;
    stack
        .relay
        .metric("narrows_relay_outer_connected", |n| n == 0)
        .await;
    http(stack.relay.ports[0], "/", Some("new")).await;
    stack
        .relay
        .failed("relay_attempts", "disconnect", "relay_no_outer")
        .await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn kill_worker() {
    let mut stack = Stack::start(true, Path::new(BIN)).await;
    let _clients = stack.in_flight().await;
    // Only the inner we just launched has these children. Its worker is
    // already running and the fixture never starts a handover.
    let pid = stack.inner.child.id();
    let mut children = vec![];
    for task in fs::read_dir(format!("/proc/{pid}/task")).unwrap() {
        let path = task.unwrap().path().join("children");
        if let Ok(s) = fs::read_to_string(path) {
            children.extend(s.split_whitespace().map(|s| s.parse::<i32>().unwrap()));
        }
    }
    let [worker] = children[..] else {
        panic!("expected one worker, got {children:?}")
    };
    kill_process(Pid::from_raw(worker).unwrap(), Signal::KILL).unwrap();
    stack.inner.logs.find("worker lost code=signal signal=9");
    support::wait_while("inner exit", || {
        stack.inner.child.try_wait().unwrap().is_none()
    })
    .await;
    assert!(!stack.inner.child.try_wait().unwrap().unwrap().success());
    let id = stack
        .outer
        .failed("outer_failures", "disconnect", "outer_lane_lost")
        .await;
    assert_eq!(
        stack
            .relay
            .failed("relay_attempts", "disconnect", "outer_lane_lost")
            .await,
        id
    );
}

#[tokio::test]
async fn outside_allowlist() {
    let stack = Stack::start(false, Path::new(BIN)).await;
    stack.relay.metric("narrows_relay_ready", |n| n == 1).await;
    http(stack.relay.ports[0], "/", Some("denied")).await;
    let id = stack
        .relay
        .failed("relay_attempts", "refused", "inner_target")
        .await;
    assert_eq!(
        stack
            .outer
            .failed("outer_failures", "refused", "inner_target")
            .await,
        id
    );
    assert_eq!(
        stack
            .inner
            .failed("inner_failures", "refused", "inner_target")
            .await,
        id
    );
}

#[tokio::test]
async fn one_tenant_saturates_large_readers() {
    let stack = Stack::start(true, Path::new(BIN)).await;
    let _clients = stack.uploads(33).within("33 concurrent cold uploads").await;
    stack
        .inner
        .metric("narrows_inner_readers", |n| {
            assert!(n <= 14, "one tenant held {n} large readers");
            n == 14
        })
        .await;
    for (node, series) in [
        (&stack.inner, "inner_failures"),
        (&stack.relay, "relay_attempts"),
    ] {
        node.metric(
            &format!("narrows_{series}_total{{outcome=\"full\",reason=\"inner_readers\"}}"),
            |n| n > 0,
        )
        .await;
    }
}

#[tokio::test]
#[ignore = "just check builds an outer with a different wire format"]
async fn version_mismatch() {
    let bin = std::env::var_os("NARROWS_SKEW_BIN").unwrap();
    let stack = Stack::start(true, Path::new(&bin)).await;
    for (node, role) in [(&stack.relay, "relay"), (&stack.inner, "inner")] {
        async {
            loop {
                let body = node.get("/metrics").await.1;
                let errors = |step| {
                    sample(
                        &body,
                        &format!("narrows_{role}_connect_errors_total{{step=\"{step}\"}}"),
                    )
                };
                assert_eq!(errors("protocol"), 0, "{role} misclassified the mismatch");
                if errors("version") > 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        .within(&format!("{role} version mismatch"))
        .await;
    }
    let mut peers = BTreeSet::new();
    for _ in 0..2 {
        let line = stack.outer.logs.find("step=version local=");
        let remote = &include_str!("../vectors/format.hex")[..8];
        let local = u32::from_str_radix(remote, 16).unwrap() ^ (1 << 31);
        assert!(
            line.contains(&format!("local={local:08x} remote={remote}")),
            "{line}"
        );
        peers.insert(
            line.split_once("peer=")
                .unwrap()
                .1
                .split_once(' ')
                .unwrap()
                .0
                .to_owned(),
        );
    }
    assert_eq!(
        peers,
        BTreeSet::from(["relay".to_owned(), "inner".to_owned()])
    );
}
