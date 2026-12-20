//! Exercise the actual proxy policy and timers without waiting on the network.
use super::*;
use http_body_util::StreamBody;
use hyper::body::Frame;

fn proxy() -> Proxy {
    let mut config = Config::parse(include_str!("../../../../examples/relay.toml")).unwrap();
    config.hints = None;
    config.memory_bytes = 64 << 20;
    let tls = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let connector = narrows::Tls {
        roots: rustls::RootCertStore::empty(),
        chain: vec![tls.cert.der().clone()],
        key: rustls::pki_types::PrivatePkcs8KeyDer::from(tls.signing_key.serialize_der()).into(),
    }
    .client()
    .unwrap();
    Proxy::start(config, connector).unwrap()
}

#[tokio::test(start_paused = true)]
async fn idle_between_data_chunks_and_window_credit() {
    let proxy = proxy();
    let slots = (0..64).map(|_| proxy.window().unwrap()).collect::<Vec<_>>();
    assert!(proxy.window().is_err());
    assert_eq!(
        proxy.report().status["budgets"]["h2_windows"]["used_bytes"],
        64 * SOCKET
    );
    drop(slots);
    assert_eq!(proxy.inbound.windows.used(), 0);
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(2);
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|data| (data, rx))
    });
    let body = StreamBody::new(Box::pin(stream));
    let request = Request::post("/")
        .header("authorization", "test")
        .body(body)
        .unwrap();
    {
        let read = proxy.handle(request);
        tokio::pin!(read);
        assert!(futures_util::poll!(&mut read).is_pending());
        for n in [29, 29] {
            tokio::time::advance(Duration::from_secs(n)).await;
            tx.send(Ok(Frame::data(Bytes::from_static(b"x"))))
                .await
                .unwrap();
            assert!(futures_util::poll!(&mut read).is_pending());
            assert!(proxy.inbound.bodies.used() > 0);
        }
        tokio::time::advance(Duration::from_secs(29)).await;
        tx.send(Ok(Frame::data(Bytes::new()))).await.unwrap();
        assert!(futures_util::poll!(&mut read).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        let std::task::Poll::Ready(response) = futures_util::poll!(&mut read) else {
            panic!("body timeout did not fire")
        };
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        assert_eq!(proxy.inbound.timeouts.load(Relaxed), 1);
    }
    assert_eq!(proxy.inbound.bodies.used(), 0);
}
