//! Exercise connection lifetimes and flow control independently of scheduling.
use super::*;
use crate::{InnerConfig, Volume, WorkerConfig, WorkerMode, serve_inner, stream_body};
use bytes::Bytes;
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
                let mut stream = upstream(req.into_body(), Default::default());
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
            let response = tx.send_request(request).await.unwrap();
            assert_eq!(response.status(), 200);
            held.push(response);
        }
        let request = Request::post("http://relay/full")
            .body(Body::default())
            .unwrap();
        let reply = tx.send_request(request).await.unwrap();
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
    let peer = Arc::new(RelayConnection::new(
        data_tx,
        control_tx,
        outer.credit.clone(),
    ));
    outer.register(&peer).unwrap();
    control.recv().await.unwrap();
    let wan = tokio::spawn(listen_wan(listener, outer));
    let Frame(tag, id, payload) = timeout(Duration::from_secs(5), control.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((tag, id), (HELLO, 0));
    assert_ne!(payload[2..], old);
    assert_eq!(
        payload[2..],
        std::fs::read(root.join("volume")).unwrap()[4..20]
    );
    wan.abort();
    inner.abort();
}
