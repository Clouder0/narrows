//! Denial of service by peers without credentials, and by one tenant against
//! another (T-430 review B1, B2). Real sockets and real time: the legitimate
//! peers sit behind a 150 ms RTT, the flooding peer does not.
pub mod support;
use narrows::{relay, serve_inner, serve_outer};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use support::{Within, delay::delayed, listener};
use tokio::net::TcpStream;

const RTT: Duration = Duration::from_millis(150);

// An unauthenticated peer: `streams` loops each open a TCP connection to
// `address` every `every`, hold it for `hold` and never send a byte.
fn flood(address: SocketAddr, streams: usize, every: Duration, hold: Duration) {
    for _ in 0..streams {
        tokio::spawn(async move {
            loop {
                if let Ok(s) = TcpStream::connect(address).await {
                    tokio::spawn(async move {
                        tokio::time::sleep(hold).await;
                        drop(s);
                    });
                }
                tokio::time::sleep(every).await;
            }
        });
    }
}

// Keep the attacker's own descriptors within a quarter of the test
// process's limit, which the outer under test shares.
fn hold(rate: u64, wanted: Duration) -> Duration {
    let files = rustix::process::getrlimit(rustix::process::Resource::Nofile)
        .current
        .unwrap_or(u64::MAX);
    wanted.min(Duration::from_secs_f64((files / 4) as f64 / rate as f64))
}

enum Attack {
    Wan,
    Relay,
}

// Start outer, inner and relay with the legitimate peers behind the RTT,
// flood one outer port from the start, and return the time until the
// first request through the link succeeds.
async fn first_request_under(attack: Attack, mtls: bool) -> Duration {
    let dir = support::Temp::create();
    let tls = support::localhost_tls();
    let upstream = listener().await;
    let target = upstream.local_addr().unwrap();
    support::server::serve(upstream, |_r| async {
        http::Response::new(support::server::full("ok"))
    });
    let wan = listener().await;
    let wan_address = wan.local_addr().unwrap();
    let relays = listener().await;
    let relay_address = relays.local_addr().unwrap();
    let config = narrows::OuterConfig::new(
        tls(),
        mtls.then(&tls),
        Default::default(),
        narrows::Compression::for_relay(),
    )
    .unwrap();
    tokio::spawn(serve_outer(relays, wan, config));
    match attack {
        // The review's rates: 50 connections per second held 5 s, and
        // 400 per second held 12 s.
        Attack::Wan => flood(
            wan_address,
            1,
            Duration::from_millis(20),
            hold(50, Duration::from_secs(5)),
        ),
        Attack::Relay => flood(
            relay_address,
            4,
            Duration::from_millis(10),
            hold(400, Duration::from_secs(12)),
        ),
    }
    // Let the flood reach its steady state before the peers dial.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let start = Instant::now();
    let worker = narrows::WorkerConfig::new(dir.0.clone(), vec![target]);
    let config = narrows::InnerConfig::new(
        delayed(wan_address, RTT).await,
        mtls.then(|| (tls(), "localhost".into())),
        worker,
        Default::default(),
    )
    .unwrap();
    tokio::spawn(serve_inner(config, narrows::WorkerMode::Embedded));
    let client = relay::Relay::start(
        delayed(relay_address, RTT).await.to_string(),
        "localhost".into(),
        tls(),
        None,
        None,
    )
    .unwrap();
    async {
        client.ready().await.unwrap();
        loop {
            let attempt = relay::Attempt {
                tenant: 7,
                session: None,
                headers: Default::default(),
                target: target.into(),
                path: "/probe".parse().unwrap(),
                body: Arc::new(bytes::Bytes::from_static(b"p")),
            };
            if let Ok(r) = client.send(attempt, Arc::new(())).await
                && r.status() == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    .within("the first request through the link under attack")
    .await;
    start.elapsed()
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_connections_to_the_wan_port_do_not_keep_the_inner_out() {
    for mtls in [true, false] {
        let took = first_request_under(Attack::Wan, mtls).await;
        eprintln!("WAN flood, mtls={mtls}: first request after {took:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_connections_to_the_relay_port_do_not_keep_a_relay_out() {
    let took = first_request_under(Attack::Relay, true).await;
    eprintln!("relay flood: first request after {took:?}");
}

// One tenant's concurrent large uploads hold readers for their whole WAN
// transfer. Another tenant's 5-byte request must still find one.
#[tokio::test(flavor = "multi_thread")]
async fn one_tenants_large_uploads_leave_readers_for_another_tenant() {
    let dir = support::Temp::create();
    let tls = support::localhost_tls();
    let upstream = listener().await;
    let target = upstream.local_addr().unwrap();
    support::server::serve(upstream, |_r| async {
        http::Response::new(support::server::full("ok"))
    });
    let wan = listener().await;
    let address = wan.local_addr().unwrap();
    let relays = listener().await;
    let relay_address = relays.local_addr().unwrap();
    // 100 Mbit/s: fast enough that the outer admits more large uploads
    // of one tenant than there are readers (the review's 12.5 MB/s case).
    let limits = narrows::OuterLimits {
        rate_bytes_per_second: 12_500_000,
        ..Default::default()
    };
    let config =
        narrows::OuterConfig::new(tls(), None, limits, narrows::Compression::for_relay()).unwrap();
    tokio::spawn(serve_outer(relays, wan, config));
    let worker = narrows::WorkerConfig::new(dir.0.clone(), vec![target]);
    let config = narrows::InnerConfig::new(address, None, worker, Default::default()).unwrap();
    tokio::spawn(serve_inner(config, narrows::WorkerMode::Embedded));
    let client = Arc::new(
        relay::Relay::start(
            relay_address.to_string(),
            "localhost".into(),
            tls(),
            None,
            None,
        )
        .unwrap(),
    );
    let attempt = move |tenant: i64, body: bytes::Bytes| relay::Attempt {
        tenant,
        session: None,
        headers: Default::default(),
        target: target.into(),
        path: "/x".parse().unwrap(),
        body: Arc::new(body),
    };
    async {
        client.ready().await.unwrap();
        loop {
            if let Ok(r) = client.send(attempt(9, "warm".into()), Arc::new(())).await
                && r.status() == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    .within("a warm link")
    .await;
    let mut large = tokio::task::JoinSet::new();
    for i in 0..40u64 {
        let mut data = vec![0u8; 2_000_000];
        let mut h = blake3::Hasher::new();
        h.update(&i.to_le_bytes());
        h.finalize_xof().fill(&mut data);
        let client = client.clone();
        let a = attempt(1, data.into());
        large.spawn(async move { client.send(a, Arc::new(())).await.map(|r| r.status()) });
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let small = client
        .send(attempt(2, "small".into()), Arc::new(()))
        .within("tenant 2's small request")
        .await;
    let small = small.map(|r| r.status()).map_err(|e| format!("{e:?}"));
    assert_eq!(
        small,
        Ok(http::StatusCode::OK),
        "tenant 2's 5-byte request while tenant 1 uploads 40 x 2 MB"
    );
}

// A tunnel-mode link with the outer paced at `rate` and a relay of `memory`
// bytes; it has carried one request. Returns the relay and an attempt maker.
async fn link(
    rate: usize,
    memory: usize,
) -> (
    Arc<relay::Relay>,
    impl Fn(i64, usize) -> relay::Attempt + Clone,
    support::Temp,
) {
    let dir = support::Temp::create();
    let tls = support::localhost_tls();
    let upstream = listener().await;
    let target = upstream.local_addr().unwrap();
    support::server::serve(upstream, |_r| async {
        http::Response::new(support::server::full("ok"))
    });
    let wan = listener().await;
    let address = wan.local_addr().unwrap();
    let relays = listener().await;
    let relay_address = relays.local_addr().unwrap();
    let limits = narrows::OuterLimits {
        rate_bytes_per_second: rate,
        ..Default::default()
    };
    let config =
        narrows::OuterConfig::new(tls(), None, limits, narrows::Compression::for_relay()).unwrap();
    tokio::spawn(serve_outer(relays, wan, config));
    let worker = narrows::WorkerConfig::new(dir.0.clone(), vec![target]);
    let config = narrows::InnerConfig::new(address, None, worker, Default::default()).unwrap();
    tokio::spawn(serve_inner(config, narrows::WorkerMode::Embedded));
    let client = Arc::new(
        relay::Relay::with_connector(
            relay_address.to_string(),
            "localhost".into(),
            tls().client().unwrap(),
            None,
            None,
            &relay::Budget::for_node(memory, 1).unwrap(),
        )
        .unwrap(),
    );
    let attempt = move |tenant: i64, size: usize| {
        let mut data = vec![0u8; size];
        let mut h = blake3::Hasher::new();
        h.update(&tenant.to_le_bytes());
        h.finalize_xof().fill(&mut data);
        relay::Attempt {
            tenant,
            session: None,
            headers: Default::default(),
            target: target.into(),
            path: "/x".parse().unwrap(),
            body: Arc::new(bytes::Bytes::from(data)),
        }
    };
    async {
        client.ready().await.unwrap();
        loop {
            if let Ok(r) = client.send(attempt(9, 4), Arc::new(())).await
                && r.status() == 200
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    .within("a warm link")
    .await;
    (client, attempt, dir)
}

type Sent = tokio::task::JoinHandle<Result<http::StatusCode, String>>;

fn send(client: &Arc<relay::Relay>, a: relay::Attempt, uplink: Option<relay::Uplink>) -> Sent {
    let client = client.clone();
    tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        client
            .send_until(a, Arc::new(()), deadline, uplink)
            .await
            .map(|r| r.status())
            .map_err(|e| format!("{e:?}"))
    })
}

// T-434 step 2 (T-432's finding): on a slow link one large upload used to
// hold its whole encoded body in the relay's encoded pool for the whole
// transfer, so another tenant's large upload got relay_encoded. A streamed
// body holds only the blocks in flight. Relay of 160 MiB: a 16 MiB pool;
// WAN at 4 MB/s; tenant 1 sends 12 MB and, once it is under way, tenant 2
// sends 6 MB: together more than the pool.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_large_upload_leaves_encoded_credit_for_another_tenant() {
    let (client, attempt, _dir) = link(4_000_000, 160 << 20).await;
    let (uplink, sent) = relay::Uplink::new(Arc::new(()));
    let first = send(&client, attempt(1, 12_000_000), Some(uplink));
    support::wait_while("tenant 1's first megabyte", || sent.bytes() < 1 << 20).await;
    let second = send(&client, attempt(2, 6_000_000), None);
    let limit = Duration::from_secs(30);
    let second = second.within_for(limit, "tenant 2's upload").await.unwrap();
    let first = first.within_for(limit, "tenant 1's upload").await.unwrap();
    assert_eq!(
        second,
        Ok(http::StatusCode::OK),
        "tenant 2 during tenant 1's upload"
    );
    assert_eq!(first, Ok(http::StatusCode::OK), "tenant 1");
}

// The encoded pool no longer limits the body: 18 MB through a 16 MiB pool.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_larger_than_the_encoded_pool_is_sent() {
    let (client, attempt, _dir) = link(1_000_000_000, 160 << 20).await;
    let sent = send(&client, attempt(1, 18_000_000), None);
    let sent = sent
        .within_for(Duration::from_secs(30), "the upload")
        .await
        .unwrap();
    assert_eq!(sent, Ok(http::StatusCode::OK));
}
