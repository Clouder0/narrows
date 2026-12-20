//! Many concurrent large uploads of one tenant through the three library
//! roles. The outer reads every admitted upload, so no upload can wait on
//! h2 window held by another upload's unread body.
pub mod support;
use bytes::Bytes;
use http::Response;
use narrows::{relay, serve_inner, serve_outer};
use support::Within;
use support::server::{bytes, full, serve};

use support::listener;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_tenant_with_many_large_uploads_does_not_stall() {
    let dir = support::Temp::create();
    let tls = support::localhost_tls();
    let upstream = listener().await;
    let target = upstream.local_addr().unwrap();
    serve(upstream, |request| async move {
        let body = request.into_body();
        Response::new(full(body.len().to_string()))
    });
    let wan = listener().await;
    let address = wan.local_addr().unwrap();
    let outer = listener().await;
    let addr = outer.local_addr().unwrap();
    let worker = narrows::WorkerConfig::new(dir.0.clone(), vec![target]);
    let config = narrows::InnerConfig::new(address, None, worker, Default::default()).unwrap();
    tokio::spawn(serve_inner(config, narrows::WorkerMode::Embedded));
    // A slow WAN keeps admitted uploads queued behind the first one.
    let config = narrows::OuterConfig::new(
        tls(),
        None,
        {
            let mut limits = narrows::OuterLimits::default();
            limits.rate_bytes_per_second = 20_000_000;
            limits.max_wait_ms = 1000;
            limits
        },
        narrows::Compression::for_relay(),
    )
    .unwrap();
    tokio::spawn(serve_outer(outer, wan, config));
    let client =
        relay::Relay::start(addr.to_string(), "localhost".into(), tls(), None, None).unwrap();
    client.ready().within("client.ready()").await.unwrap();
    let attempt = |data: Bytes| {
        relay::Attempt::new(
            target.into(),
            "/upload".parse().unwrap(),
            http::HeaderMap::new(),
            7,
            None,
            std::sync::Arc::new(data),
        )
    };
    // The relay is ready before the inner volume reaches it.
    async {
        while client
            .send(attempt("p".into()), std::sync::Arc::new(()))
            .await
            .is_err()
        {
            tokio::task::yield_now().await;
        }
    }
    .within("a probe through the chain")
    .await;
    // Distinct incompressible bodies: every byte crosses the WAN.
    let uploads = (0..12u8).map(|i| {
        let mut data = vec![0; 1 << 20];
        blake3::Hasher::new_derive_key("narrows uplink test")
            .update(&[i])
            .finalize_xof()
            .fill(&mut data);
        let attempt = attempt(data.into());
        let client = &client;
        async move {
            let response = client.send(attempt, std::sync::Arc::new(())).await.unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(bytes(response).await, (1 << 20).to_string());
        }
    });
    futures_util::future::join_all(uploads)
        .within("twelve 1 MiB uploads of one tenant")
        .await;
    // Beyond the widened 4 MiB window: only consumption grants let it finish.
    let mut data = vec![0; 6 << 20];
    blake3::Hasher::new().finalize_xof().fill(&mut data);
    let response = client
        .send(attempt(data.into()), std::sync::Arc::new(()))
        .within("a 6 MiB upload")
        .await
        .unwrap();
    assert_eq!(bytes(response).await, (6 << 20).to_string());
}
