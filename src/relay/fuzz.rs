//! An outer downlink into one live relay attempt, over in-memory h2:
//! the real zstd and DELTAS decoder, demux, attempt state and body.
use super::*;
use crate::transport;
use connection::ready_events;
use futures_util::StreamExt;
use http_body_util::BodyExt;
use hyper_util::rt::{TokioExecutor, TokioIo};

// The first byte chooses: even compresses the rest as a valid zstd stream,
// odd feeds it unchanged, so the zstd decoder's own guards see garbage too.
pub(crate) fn receive(data: &[u8]) {
    let Some((&select, data)) = data.split_first() else {
        return;
    };
    let compressed = if select & 1 == 0 {
        let Ok(compressed) = zstd::bulk::compress(data, 1) else {
            return;
        };
        compressed
    } else {
        data.to_vec()
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (opened, mut open) = mpsc::channel(8);
        tokio::spawn(async move {
            let service =
                hyper::service::service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let opened = opened.clone();
                    async move {
                        let mut stream = transport::upstream(req.into_body(), Default::default());
                        let _ = opened.send(()).await;
                        while let Some(Ok(_)) = stream.next().await {}
                        Ok::<_, io::Error>(http::Response::new(Body::default()))
                    }
                });
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(server), service)
                .await;
        });
        let (client, driver) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .handshake(TokioIo::new(client))
            .await
            .unwrap();
        tokio::spawn(driver);
        let (control, mut controls) = mpsc::channel(8);
        tokio::spawn(async move { while controls.recv().await.is_some() {} });
        let conn = Arc::new(Connection {
            client,
            url: "https://fuzz/upload".into(),
            control,
            routes: Default::default(),
            stop: CancellationToken::new(),
            next: AtomicU64::new(1),
        });
        let shared = Arc::new(Shared::new(
            None,
            LIMIT,
            &Budget::for_node(1 << 30, 1).unwrap(),
        ));
        shared.available.store(true, Relaxed);
        shared.live.send_replace(Some(conn.clone()));
        let relay = Relay {
            shared: shared.clone(),
            limits: Memory::new(1 << 30, 1).unwrap(),
            _stop: Arc::new(CancellationToken::new().drop_guard()),
        };
        let attempt = Attempt {
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/v1/chat/completions".parse().unwrap(),
            headers: HeaderMap::new(),
            tenant: 1,
            session: None,
            body: Arc::new(Bytes::from_static(b"{\"messages\":[\"fuzz\"]}")),
        };
        let deadline = Instant::now() + DEFAULT_DEADLINE;
        let task = tokio::spawn(async move {
            let reply = relay
                .send_until(attempt, Arc::new(()), deadline, None)
                .await;
            if let Ok(reply) = reply {
                let _ = reply.into_body().collect().await;
            }
        });
        if open.recv().await.is_none() {
            return;
        }
        let mut frames = transport::decode_with(
            Instant::now,
            Default::default(),
            futures_util::stream::iter([Ok(Bytes::from(compressed))]).boxed(),
            ready_events,
        );
        while let Some(Ok((frame, wire, arrival, tail))) = frames.next().await {
            conn.receive(frame, wire, arrival, &shared, tail);
            tokio::task::yield_now().await;
        }
        // End of the downlink: the connection is gone, so a resend fails
        // at once instead of waiting on a new stream. Then a deadline is a hang.
        conn.stop.cancel();
        shared.live.send_replace(None);
        conn.routes.lock().unwrap().clear();
        tokio::time::timeout(DEFAULT_DEADLINE * 2, task)
            .await
            .expect("relay attempt hung after its connection stopped")
            .unwrap();
    });
}
