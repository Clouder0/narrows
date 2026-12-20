//! Exercise connection lifetimes and flow control independently of scheduling.
use super::*;
use crate::test_support::{Within, wait_while};
use crate::{InnerConfig, Volume, WorkerConfig, WorkerMode, serve_inner, stream_body};
use bytes::Bytes;
#[tokio::test]
async fn stall_reaches_relay_stats_outside_request_accounting() {
    use crate::relay::{Attempt, Relay};
    let tls = crate::test_support::localhost_tls();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept = tls().server().unwrap();
    let server = tokio::spawn(async move {
        let socket = accept
            .accept(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let (tx, control) = mpsc::channel(8);
        let (_events, data) = mpsc::channel(8);
        let down = std::sync::Mutex::new(Some(Downstream { control, data }));
        let uploads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let service = service_fn(move |req: Request<Incoming>| {
            let tx = tx.clone();
            let second = req.uri().path() == UPLOAD
                && uploads.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 1;
            let rx = (req.uri().path() == PATH).then(|| down.lock().unwrap().take().unwrap());
            async move {
                let mut stream = upstream(req.into_body(), Default::default());
                let body = if let Some(rx) = rx {
                    hello(&mut stream, RELAY, false).await?;
                    tokio::spawn(async move { while stream.next().await.is_some() {} });
                    tx.send(Frame(HELLO, 0, [OUTER, &[1; 16]].concat().into()))
                        .await
                        .unwrap();
                    downstream(rx, Compression::default(), None)
                } else if second {
                    // Refused before its first frame: the POST body answers.
                    let reason = crate::reason::Reason::OuterFirstFrame.code();
                    let refused = Frame(REFUSED, 0, vec![reason].into()).bytes();
                    stream_body(futures_util::stream::once(async { Ok(refused) }))
                } else {
                    let Frame(OPEN, id, _) = stream.next().await.unwrap()? else {
                        panic!()
                    };
                    // FULL is the barrier following the connection-wide alert.
                    tx.send(Frame::control(STALL, 0, &[])).await.unwrap();
                    let reason = crate::reason::Reason::OuterSmallBacklog.code();
                    tx.send(Frame(REFUSED, id, vec![reason].into()))
                        .await
                        .unwrap();
                    Body::default()
                };
                Ok::<_, io::Error>(Response::new(body))
            }
        });
        let _ = relay_server()
            .serve_connection(TokioIo::new(socket), service)
            .await;
    });
    let relay = Relay::start(addr.to_string(), "localhost".into(), tls(), None, None).unwrap();
    relay.ready().within("relay.ready()").await.unwrap();
    let attempt = Attempt {
        target: addr.into(),
        tenant: 1,
        session: None,
        path: "/".parse().unwrap(),
        headers: Default::default(),
        body: Arc::new(Bytes::from("abc")),
    };
    assert_eq!(
        relay
            .send(attempt, Arc::new(()))
            .within("relay.send(attempt, Arc::new(()))")
            .await
            .unwrap_err()
            .reason(),
        Some(crate::reason::Reason::OuterSmallBacklog)
    );
    let snapshot = relay.snapshot();
    assert_eq!(snapshot.outer_stalls, 1);
    assert_eq!(snapshot.traffic.down_control_bytes, 4);
    // A refusal in the POST body is capacity too, not a lost link.
    let attempt = Attempt {
        target: addr.into(),
        tenant: 1,
        session: None,
        path: "/".parse().unwrap(),
        headers: Default::default(),
        body: Arc::new(Bytes::from("abc")),
    };
    assert_eq!(
        relay
            .send(attempt, Arc::new(()))
            .within("the attempt refused in the POST body")
            .await
            .unwrap_err()
            .reason(),
        Some(crate::reason::Reason::OuterFirstFrame)
    );
    let full: u64 = relay
        .snapshot()
        .attempts
        .iter()
        .filter(|a| a.outcome == "full")
        .map(|a| a.count)
        .sum();
    assert_eq!(full, 2);
    server.abort();
}

#[tokio::test]
async fn one_relay_connection_can_open_past_1024_long_responses() {
    // Use a single h2 connection with real flow control. Hold the
    // first 1100 response bodies open without opening any upstream sockets.
    {
        let (client, server) = tokio::io::duplex(1024 * 1024);
        tokio::spawn(async move {
            let service = service_fn(|req: Request<Incoming>| async move {
                if req.uri().path() == "/hold" {
                    let stream = futures_util::stream::pending::<io::Result<Bytes>>();
                    Ok::<_, std::convert::Infallible>(Response::new(stream_body(stream)))
                } else {
                    Ok(Response::builder()
                        .status(503)
                        .header("retry-after", "1")
                        .body(Body::default())
                        .unwrap())
                }
            });
            relay_server()
                .serve_connection(TokioIo::new(server), service)
                .await
                .unwrap()
        });
        let (mut tx, driver) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(client))
                .await
                .unwrap();
        tokio::spawn(driver);
        let mut held = vec![];
        for _ in 0..1100 {
            let request = Request::post("http://relay/hold")
                .body(Body::default())
                .unwrap();
            let response = tx
                .send_request(request)
                .within("tx.send_request(request)")
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            held.push(response);
        }
        let request = Request::post("http://relay/full")
            .body(Body::default())
            .unwrap();
        let reply = tx
            .send_request(request)
            .within("tx.send_request(request)")
            .await
            .unwrap();
        assert_eq!(reply.status(), 503);
        assert_eq!(reply.headers()["retry-after"], "1");
        drop(held);
    };
}
pub(crate) async fn verify_new_hello(root: std::path::PathBuf, old: Volume) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let worker = WorkerConfig::new(root.clone(), vec![addr]);
    let config = InnerConfig::new(addr, None, worker, Compression::default()).unwrap();
    let inner = tokio::spawn(serve_inner(config, WorkerMode::Embedded));
    let outer = Arc::new(Outer::new(Default::default()));
    let (data_tx, _data) = mpsc::channel(10);
    let (control_tx, mut control) = mpsc::channel(10);
    let peer = Arc::new(RelayConnection::new(data_tx, control_tx, &outer));
    outer.register(&peer).unwrap();
    control.recv().within("control.recv()").await.unwrap();
    let wan = tokio::spawn(listen_wan(listener, outer));
    let Frame(tag, id, payload) = control
        .recv()
        .within("HELLO with the new volume")
        .await
        .unwrap()
        .frame;
    assert_eq!((tag, id), (HELLO, 0));
    assert_ne!(payload[OUTER.len()..], old);
    assert_eq!(
        payload[OUTER.len()..],
        std::fs::read(root.join("volume")).unwrap()[4..20]
    );
    wan.abort();
    inner.abort();
}

#[tokio::test]
async fn relay_handshake_charges_one_encoder_and_releases_it_on_disconnect() {
    let tls = crate::test_support::localhost_tls();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = OuterService::new(
        OuterConfig::new(
            tls(),
            None,
            OuterLimits::default(),
            Compression::for_relay(),
        )
        .unwrap(),
    );
    let smaller = OuterLimits {
        memory_bytes: 384 << 20,
        ..Default::default()
    };
    assert!(
        service
            .reload(OuterConfig::new(tls(), None, smaller, Compression::for_relay()).unwrap())
            .is_err()
    );
    let outer = service.0;
    let accept = tokio::spawn(listen_relays(listener, outer.clone()));
    let relay =
        crate::relay::Relay::start(address.to_string(), "localhost".into(), tls(), None, None)
            .unwrap();
    relay
        .ready()
        .within_for(CONNECT, "the relay link")
        .await
        .unwrap();

    assert_eq!(outer.connections.used(), outer.memory.connections / 64);
    assert_eq!(outer.connections.used(), 7 << 20);
    assert_eq!(Compression::new(5, 23).unwrap().relay_bytes(), 14 << 20);
    assert_eq!(
        relay.report().status["budgets"]["links"]["used_bytes"],
        16 << 20
    );
    drop(relay);
    wait_while("outer connections in use", || outer.connections.used() != 0).await;

    assert_eq!(outer.credit.used(), 0);
    accept.abort();
}

// T-430 review B1: once the handshake pool is full, a new connection evicts
// the oldest pending one, so a relay 150 ms away still completes its
// handshake while a peer opens idle connections faster than the pool drains
// by timeout. Refusing new connections instead would keep it out.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_handshake_pool_evicts_idle_connections_for_a_relay() {
    use crate::relay::Relay;
    use std::time::Duration;
    let tls = crate::test_support::localhost_tls();
    let config =
        OuterConfig::new(tls(), None, Default::default(), Compression::for_relay()).unwrap();
    let mut outer = Outer::new(config.limits);
    // 32 places: 40 idle connections per second, each held for 12 s, fill
    // it in under a second and keep a pending connection about 0.8 s.
    outer.handshakes = Arc::new(super::super::handshakes::Handshakes::with_capacity(32));
    outer.state.lock().unwrap().config = Some(config);
    let outer = Arc::new(outer);
    let relays = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = relays.local_addr().unwrap();
    tokio::spawn(listen_relays(relays, outer.clone()));
    tokio::spawn(async move {
        loop {
            if let Ok(s) = tokio::net::TcpStream::connect(address).await {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(12)).await;
                    drop(s);
                });
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });
    wait_while("the flood fills the pool", || {
        outer
            .handshakes
            .evicted
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
    })
    .await;
    let near = crate::test_support::delay::delayed(address, Duration::from_millis(150)).await;
    let relay = Relay::start(near.to_string(), "localhost".into(), tls(), None, None).unwrap();
    relay
        .ready()
        .within("a relay behind 150 ms RTT connects through a flooded pool")
        .await
        .unwrap();
}
