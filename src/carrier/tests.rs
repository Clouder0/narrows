use super::*;

#[tokio::test(start_paused = true)]
async fn previous_versions_refused_before_the_first_body() {
    for (role, volume) in [(OUTER, false), (OUTER, true), (RELAY, false), (INNER, true)] {
        assert_eq!(role[0], 7);
        for old in [[5, role[1]], [6, role[1]]] {
            for (sent, expected) in [(role, &old[..]), (&old[..], role)] {
                let mut payload = sent.to_vec();
                if volume {
                    payload.extend([9; 16]);
                }
                let mut stream = futures_util::stream::iter([
                    Ok(Frame(HELLO, 0, payload.into())),
                    Ok(Frame::control(BODY, 1, &[2])),
                ]);
                assert_eq!(
                    hello(&mut stream, expected, volume)
                        .await
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidData
                );
                assert_eq!(stream.next().await.unwrap().unwrap().0, BODY);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn ping_after_one_second_and_three_seconds_without_pong_kills_lane() {
    use tokio::io::AsyncReadExt;
    let (client, mut peer) = tokio::io::duplex(8192);
    let (_tx, mut driver) = h2::client::handshake(client).await.unwrap();
    let ping = driver.ping_pong().unwrap();
    let driver = tokio::spawn(driver);
    let now = Instant::now();
    let beat = tokio::spawn(heartbeat(ping));
    let mut preface = [0; 24];
    peer.read_exact(&mut preface).await.unwrap();
    loop {
        let mut head = [0; 9];
        peer.read_exact(&mut head).await.unwrap();
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        peer.read_exact(&mut vec![0; len]).await.unwrap();
        if head[3] == 6 {
            assert_eq!(len, 8);
            assert_eq!(now.elapsed(), Duration::from_secs(1));
            break;
        }
    }
    assert_eq!(
        beat.await.unwrap().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(now.elapsed(), Duration::from_secs(4));
    driver.abort();
}

#[tokio::test(start_paused = true)]
async fn two_millisecond_timer_and_batch_threshold() {
    let (tx, data) = mpsc::channel(10);
    let (_priority, control) = mpsc::channel(10);
    let mut response = downstream(
        Downstream { control, data },
        Compression::default(),
        Some([0; 16]),
    );
    // HELLO is not a request.
    response.frame().await.unwrap().unwrap();
    let now = Instant::now();
    tx.send(Frame::control(EVENT, 1, b"first")).await.unwrap();
    response.frame().await.unwrap().unwrap();
    assert_eq!(Instant::now() - now, FLUSH);
    let now = Instant::now();
    for _ in 0..4 {
        tx.send(Frame(EVENT, 2, Bytes::from(vec![0; MAX_RECORD])))
            .await
            .unwrap();
    }
    response.frame().await.unwrap().unwrap();
    assert_eq!(Instant::now(), now);
}

#[tokio::test]
async fn stall_reaches_relay_stats_outside_request_accounting() {
    use crate::relay::{Attempt, Error, Relay};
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
        let service = service_fn(move |req: Request<Incoming>| {
            let tx = tx.clone();
            let rx = (req.uri().path() == PATH).then(|| down.lock().unwrap().take().unwrap());
            async move {
                let mut stream = upstream(req.into_body());
                let body = if let Some(rx) = rx {
                    hello(&mut stream, RELAY, false).await?;
                    tokio::spawn(async move { while stream.next().await.is_some() {} });
                    tx.send(Frame(HELLO, 0, [OUTER, &[1; 16]].concat().into()))
                        .await
                        .unwrap();
                    downstream(rx, Compression::default(), None)
                } else {
                    let Frame(OPEN, id, _) = stream.next().await.unwrap()? else {
                        panic!()
                    };
                    // FULL is the barrier following the connection-wide alert.
                    tx.send(Frame::control(STALL, 0, &[])).await.unwrap();
                    tx.send(Frame::full(id)).await.unwrap();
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
    relay.ready().await.unwrap();
    let attempt = Attempt {
        target: addr.into(),
        tenant: 1,
        session: None,
        path: "/".parse().unwrap(),
        headers: Default::default(),
        chunks: vec!["abc".into()],
    };
    assert_eq!(
        relay.send(attempt, Arc::new(())).await.unwrap_err(),
        Error::Full
    );
    assert_eq!(
        relay
            .stats()
            .outer_stalls
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(relay.stats().traffic().down_control_bytes, 4);
    server.abort();
}

#[tokio::test]
async fn one_edge_connection_can_open_past_1024_long_responses() {
    // Use a single h2 connection with real flow control. Hold the
    // first 1100 response bodies open without opening any GPU sockets.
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
            let request = Request::post("http://edge/hold")
                .body(Body::default())
                .unwrap();
            let response = tx.send_request(request).await.unwrap();
            assert_eq!(response.status(), 200);
            held.push(response);
        }
        let request = Request::post("http://edge/full")
            .body(Body::default())
            .unwrap();
        let reply = tx.send_request(request).await.unwrap();
        assert_eq!(reply.status(), 503);
        assert_eq!(reply.headers()["retry-after"], "1");
        drop(held);
    };
}
