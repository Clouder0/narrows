use axum::{
    Router,
    body::{Body, Bytes},
    extract::Request,
    response::Response,
};
use http_body_util::BodyExt;
use narrows::{Tls, relay, serve_inner, serve_outer};
use rustls::{RootCertStore, pki_types::PrivatePkcs8KeyDer};
use tokio::net::{TcpListener, TcpStream};

const SSE: &[u8] = b"data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n\
    data: {\"choices\":[{\"delta\":{\"content\":\"second\"}}]}\n\n\
    data: [DONE]\n\n";

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

#[tokio::test]
async fn relay_mtls_h2_http1_roundtrip() {
    roundtrip(true).await;
}
#[tokio::test]
async fn relay_tunnel_http1_roundtrip() {
    roundtrip(false).await;
}
async fn roundtrip(mtls: bool) {
    let root = std::path::PathBuf::from(
        std::env::var_os("BADJACK_TEST_DIR").unwrap_or_else(|| "/var/tmp".into()),
    )
    .join(format!("origin-srv-{:032x}", rand::random::<u128>()));
    std::fs::create_dir(&root).unwrap();
    let _cleanup = scopeguard::guard(&root, |dir| {
        let _ = std::fs::remove_dir_all(dir);
    });
    async {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let tls = || {
            let mut roots = RootCertStore::empty();
            roots.add(cert.cert.der().clone()).unwrap();
            Tls {
                roots,
                chain: vec![cert.cert.der().clone()],
                key: PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
            }
        };
        let gpu = listener().await;
        let target = gpu.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let body_ready = release.clone();
        let app = Router::new().fallback(move |request: Request| {
            let tx = tx.clone();
            let body_ready = body_ready.clone();
            async move {
                let (parts, body) = request.into_parts();
                assert!(!parts.headers.contains_key("x-bj-link-tenant"));
                assert!(parts.headers["authorization"] == "Bearer test");
                assert!(parts.headers["x-api-key"] == "synthetic");
                assert_eq!(parts.headers["anthropic-version"], "2023-06-01");
                let Ok(collected) = body.collect().await else {
                    return Response::new(Body::empty());
                };
                let data = collected.to_bytes();
                tx.send((parts.uri.to_string(), data.clone())).unwrap();
                if parts.uri.path() == "/hang" {
                    let data = async_stream::stream! {
                        yield Ok::<_,std::io::Error>(Bytes::from_static(b": first\n\n"));
                        std::future::pending::<()>().await;
                    };
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from_stream(data))
                        .unwrap()
                } else if parts.uri.path() == "/sse" {
                    Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(Body::from(data))
                        .unwrap()
                } else if parts.uri.path() == "/stream" {
                    Response::builder()
                        .header("content-type", "text/event-stream; charset=utf-8")
                        .body(Body::from(SSE))
                        .unwrap()
                } else if parts.uri.path() == "/busy" {
                    let body = async_stream::stream! {
                        body_ready.notified().await;
                        yield Ok::<_,std::io::Error>(Bytes::from_static(br#"{"error":"busy"}"#));
                    };
                    Response::builder()
                        .status(503)
                        .header("retry-after", "13")
                        .header("content-type", "application/json")
                        .body(Body::from_stream(body))
                        .unwrap()
                } else if parts.uri.path() == "/error" {
                    Response::builder()
                        .status(429)
                        .header("retry-after", "8")
                        .header("content-type", "application/json")
                        .header("x-ratelimit-remaining-requests", "0")
                        .header("request-id", "upstream-id")
                        .body(Body::from("error"))
                        .unwrap()
                } else {
                    Response::new(Body::from(data))
                }
            }
        });
        tokio::spawn(axum::serve(gpu, app).into_future());
        let wan = listener().await;
        let address = wan.local_addr().unwrap();
        // Accept the inner dial before opening the Tokyo side of the forwarder.
        let proxy = listener().await;
        let endpoint = proxy.local_addr().unwrap();
        let relay = || async {
            let (mut front, _) = proxy.accept().await.unwrap();
            let mut back = TcpStream::connect(address).await.unwrap();
            let mut first = [0u8; 1];
            let sender = if mtls { &front } else { &back };
            assert_eq!(sender.peek(&mut first).await.unwrap(), 1);
            // TLS handshake record versus the h2 prior-knowledge preface.
            assert_eq!(first[0], if mtls { 0x16 } else { b'P' });
            tokio::spawn(async move {
                let _ = tokio::io::copy_bidirectional(&mut front, &mut back).await;
            })
            .abort_handle()
        };
        let outer = listener().await;
        let addr = outer.local_addr().unwrap();
        tokio::spawn(serve_inner(
            endpoint,
            vec![target],
            mtls.then(|| (tls(), "localhost".into())),
            Default::default(),
            root.clone(),
        ));
        tokio::spawn(serve_outer(
            outer,
            tls(),
            wan,
            mtls.then(tls),
            narrows::Settings {
                big_percent: 1,
                ..Default::default()
            },
        ));
        let active = relay().await;
        let other = relay().await;
        let client =
            relay::Relay::start(addr.to_string(), "localhost".into(), tls(), None, None).unwrap();
        client.ready().await.unwrap();
        let send = |tenant, path: &str, data: Bytes| {
            let mut headers = http::HeaderMap::new();
            headers.insert("x-bj-link-tenant", "spoof".parse().unwrap());
            headers.insert("authorization", "Bearer test".parse().unwrap());
            headers.insert("x-api-key", "synthetic".parse().unwrap());
            headers.insert("anthropic-version", "2023-06-01".parse().unwrap());
            let attempt = relay::Attempt {
                tenant,
                session: Some(3),
                headers,
                target: target.into(),
                path: format!("/{path}").parse().unwrap(),
                chunks: vec![data.slice(..1), data.slice(1..)],
            };
            client.send(attempt, std::sync::Arc::new(()))
        };
        for id in [12, 13] {
            loop {
                if let Ok(r) = send(id, "probe", "p".into()).await {
                    assert_eq!(r.bytes().await.unwrap(), "p");
                    rx.recv().await.unwrap();
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        let mut data = vec![0; 400_003];
        blake3::Hasher::new().finalize_xof().fill(&mut data);
        let data = Bytes::from(data);
        let r = send(12, "echo?exact=yes", data.clone()).await.unwrap();
        assert_eq!(r.status(), 200);
        assert_eq!(r.bytes().await.unwrap(), data);
        assert_eq!(
            rx.recv().await.unwrap(),
            ("/echo?exact=yes".into(), data.clone())
        );
        let r = send(12, "echo", data.clone()).await.unwrap();
        assert_eq!(r.bytes().await.unwrap(), data);
        assert_eq!(
            client
                .stats()
                .bases
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            client
                .stats()
                .hits
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        // A 1% floor admits the earlier 400 KB but cannot finish 5 MB.
        // This would shrink to a few KB if zstd ran before admission.
        let refused = send(17, "rejected", vec![b'x'; 5_000_000].into()).await;
        assert_eq!(refused.unwrap_err(), relay::Error::Full);
        assert!(
            client
                .stats()
                .full
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0
        );
        // Consume the successful hit, then prove no rejected body reached the GPU.
        assert_eq!(rx.recv().await.unwrap(), ("/echo".into(), data.clone()));
        assert!(rx.try_recv().is_err());
        let (stream, error) = tokio::join!(
            send(12, "stream", "s".into()),
            send(13, "error", "e".into())
        );
        let error = error.unwrap();
        assert_eq!(error.status(), 429);
        assert_eq!(error.headers()["retry-after"], "8");
        assert_eq!(error.headers()["content-type"], "application/json");
        assert_eq!(error.headers()["x-ratelimit-remaining-requests"], "0");
        assert_eq!(error.headers()["request-id"], "upstream-id");
        assert_eq!(error.bytes().await.unwrap(), "error");
        assert_eq!(stream.unwrap().bytes().await.unwrap(), SSE);
        if !mtls {
            for input in stream_corpus() {
                let response = send(12, "sse", input.clone()).await.unwrap();
                assert_eq!(response.bytes().await.unwrap(), input);
                rx.recv().await.unwrap();
            }
        }
        // The upstream cannot produce its first byte until the relay
        // has received the status and routing headers.
        let busy = send(12, "busy", "x".into()).await.unwrap();
        assert_eq!(busy.status(), 503);
        assert_eq!(busy.headers()["retry-after"], "13");
        release.notify_one();
        assert_eq!(busy.bytes().await.unwrap(), r#"{"error":"busy"}"#);
        // Drain the two concurrent responses and the busy response.
        for _ in 0..3 {
            rx.recv().await.unwrap();
        }
        let opposite = (14i64..)
            .find(|i| {
                (blake3::hash(&i.to_be_bytes()).as_bytes()[0]
                    ^ blake3::hash(&12i64.to_be_bytes()).as_bytes()[0])
                    & 1
                    != 0
            })
            .unwrap();
        let mut first = send(12, "hang", "a".into()).await.unwrap();
        let mut second = send(opposite, "hang", "b".into()).await.unwrap();
        for response in [&mut first, &mut second] {
            assert_eq!(response.chunk().await.unwrap().unwrap(), ": first\n\n");
        }
        assert_eq!(rx.recv().await.unwrap().1, "a");
        assert_eq!(rx.recv().await.unwrap().1, "b");
        active.abort();
        tokio::select! {
            r=first.chunk()=>assert!(r.is_err()),
            r=second.chunk()=>assert!(r.is_err())
        }
        let next = send(12, "echo", "live".into()).await.unwrap();
        assert_eq!(next.bytes().await.unwrap(), "live");
        // The surviving lane is usable. Neither released request was replayed.
        assert_eq!(rx.recv().await.unwrap().1, "live");
        assert!(rx.try_recv().is_err());
        other.abort();
    }
    .await
}

fn stream_corpus() -> Vec<Bytes> {
    let mut inputs = vec![];
    for event in [
        SSE,
        b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"ok\"}}\n\n",
        b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n",
    ] {
        let data = Bytes::from(event.repeat(512));
        inputs.push(data.slice(..data.len() / 2 + 3));
        inputs.push(data);
    }
    inputs
}
