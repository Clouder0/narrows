//! Exercise the actual proxy policy and timers without waiting on the network.
use super::*;
#[path = "../../../../tests/support/wait.rs"]
#[allow(dead_code)]
mod wait;
use http_body_util::StreamBody;
use hyper::body::Frame;
use wait::Within;

fn proxy() -> Proxy {
    let mut config = Config::parse_with(
        include_str!("../../../../examples/relay.toml"),
        Some(1 << 30),
    )
    .unwrap();
    config.hints = None;
    config.memory.bytes = 64 << 20;
    let tls = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let connector = narrows::Tls::new(
        rustls::RootCertStore::empty(),
        vec![tls.cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(tls.signing_key.serialize_der()).into(),
    )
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
        rx.recv().within("rx.recv()").await.map(|data| (data, rx))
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

#[test]
fn access_outcome_names_a_failure_else_the_costliest_path() {
    let mut log = Access::new(&Method::POST, false);
    // A request that never finished is a cancel.
    assert_eq!(log.outcome(), "CANCEL");
    log.outcome = None;
    assert_eq!(log.outcome(), "LIT");
    log.traffic.copy_bytes = 1;
    assert_eq!(log.outcome(), "COPY");
    log.traffic.base_bytes = 1;
    assert_eq!(log.outcome(), "BASE");
    log.traffic.resend_bytes = 1;
    assert_eq!(log.outcome(), "MISS");
    log.outcome = Some("DOWN");
    assert_eq!(log.outcome(), "DOWN");
}

#[tokio::test]
async fn body_buffers_charge_exactly_the_declared_length() {
    let proxy = proxy();
    let mut log = Access::new(&Method::POST, false);
    let body = http_body_util::Full::new(Bytes::from(vec![7; 100_000]));
    let (chunks, charge) = proxy.read(body, &mut log).await.unwrap();
    let lens: Vec<_> = chunks.iter().map(Bytes::len).collect();
    assert_eq!(lens, [65_536, 34_464]);
    assert_eq!(charge.bytes(), 100_000);
    // A chunk that overflows the buffer fills it and continues in the next.
    let frames = [40_000, 40_000].map(|n| {
        Ok::<_, std::convert::Infallible>(hyper::body::Frame::data(Bytes::from(vec![7; n])))
    });
    let body = http_body_util::StreamBody::new(futures_util::stream::iter(frames));
    let (chunks, _) = proxy.read(body, &mut log).await.unwrap();
    let lens: Vec<_> = chunks.iter().map(Bytes::len).collect();
    assert_eq!(lens, [65_536, 14_464]);
}

// A body within max_body_bytes but too big for the encode pool fails the
// same way on every retry: 413, never 503 with Retry-After.
#[test]
fn a_body_too_big_for_the_encode_pool_gets_413() {
    use narrows::relay::{Outcome, Reason};
    let mut log = Access::new(&Method::POST, false);
    let response = log.failed(Some(Reason::RelayOversize), Outcome::Refused, 5);
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(response.headers().get(RETRY_AFTER).is_none());
    for (reason, outcome, access) in [
        (Reason::RelaySlots, Outcome::Full, "FULL"),
        (Reason::RelayNoOuter, Outcome::Disconnect, "DOWN"),
    ] {
        let response = log.failed(Some(reason), outcome, 5);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[RETRY_AFTER], "5");
        assert_eq!(log.outcome, Some(access));
    }
}

// T-430 review N6: an idle client connection, before its first request or
// between keep-alive requests, is closed and returns its window.
#[tokio::test(start_paused = true)]
async fn an_idle_client_connection_is_closed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let current = Arc::new(ArcSwap::from_pointee(proxy()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = current.clone();
    tokio::spawn(async move { serve(&server, listener).await });
    let mut idle = tokio::net::TcpStream::connect(address).await.unwrap();
    idle.write_all(b"GET / HTTP/1.1\r\nHost: x").await.unwrap();
    let start = Instant::now();
    let mut buf = vec![];
    idle.read_to_end(&mut buf)
        .within_for(2 * HEADER_READ, "the relay closes an idle connection")
        .await
        .ok();
    assert!(start.elapsed() >= HEADER_READ);
    assert_eq!(current.load().inbound.windows.used(), 0);
}
