//! Exercise the real relay decoder with a ready backlog.
use super::*;
use crate::test_support::Within;
use futures_util::stream;
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn delivery_keeps_only_same_stream_deltas_and_yields_between_blocks() {
    let mut buf = vec![];
    // Two deltas on stream 1 and one on stream 2. The header is charged once.
    buf.extend_from_slice(&[DELTAS, 3, 9, 1, 0, 1, 1, 1, 1, b'a', b'b', b'c']);
    Frame::control(CLOSE, 2, &[OK]).write(&mut buf);
    for _ in 0..5 {
        Frame::control(EVENT, 3, &[0; MAX_RECORD]).write(&mut buf);
    }
    let bytes = transport::Compression::default()
        .encoder()
        .unwrap()
        .compress(&buf)
        .unwrap();
    let mut frames = transport::decode_with(
        Instant::now,
        Default::default(),
        stream::iter([Ok(bytes)]).boxed(),
        ready_events,
    );
    let (a, n, _, more) = frames
        .next()
        .within("frames.next()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((a.1, n, more.credit), (1, 9, 134));
    assert_eq!(more.iter().collect::<Vec<_>>(), [b"b"]);
    let (b, n, _, more) = frames
        .next()
        .within("frames.next()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((b.1, n, more.iter().len()), (2, 3, 0));
    assert_eq!(
        frames
            .next()
            .within("frames.next()")
            .await
            .unwrap()
            .unwrap()
            .0
            .0,
        CLOSE
    );
    let mut seen = 0;
    while let std::task::Poll::Ready(Some(item)) = futures_util::poll!(frames.next()) {
        seen += 1 + item.unwrap().3.iter().len();
    }
    assert_eq!(seen, (transport::RESPONSE_BATCH - 16) / (MAX_RECORD + 5));
    while let Some(item) = frames.next().within("frames.next()").await {
        seen += 1 + item.unwrap().3.iter().len();
    }
    assert_eq!(seen, 5);
}

#[test]
fn packed_tail_preserves_sequence_credit_and_wire_bytes_across_deliveries() {
    let mut input = String::new();
    for seq in 0..1024 {
        input.push_str(&format!(
            "data: {{\"sequence_number\":{seq},\"type\":\"response.output_text.delta\",\"delta\":\"{seq}\"}}\n\n"
        ));
    }
    input.push_str(": end\n\n");
    let mut records = vec![];
    let mut encoder = crate::ir::Encoder::default();
    encoder.push(input.as_bytes(), true, &mut records);
    encoder.flush(&mut records);
    let mut events = records
        .into_iter()
        .map(|r| Frame(EVENT, 129, r))
        .collect::<Vec<_>>();
    let credit: usize = events.iter().map(|f| f.bytes().len() + 128).sum();
    let mut bytes = vec![];
    crate::deltas::Pack::default()
        .write(&mut events, &mut bytes)
        .unwrap();
    let mut frames = Frames::default();
    frames.push(&bytes);
    let mut unpack = crate::deltas::Unpack::default();
    let mut decoder = crate::ir::Decoder::default();
    let mut output = vec![];
    let mut charged = 0;
    let mut measured = 0;
    let mut batches = 0;
    let mut full = 0;
    while let Some((frame, n)) = unpack.next(&mut frames).unwrap() {
        let (first, size, _, tail) = ready_events(&mut unpack, frame, n, Instant::now()).unwrap();
        decoder.decode(&first.2, &mut output).unwrap();
        let delivery = first.len() + 128 + tail.credit;
        charged += delivery;
        // A delivery stops at the first event that reaches the batch size.
        assert!(delivery < transport::RESPONSE_BATCH + 150);
        full += usize::from(delivery >= transport::RESPONSE_BATCH);
        measured += size;
        if tail.credit > 0 {
            batches += 1;
        }
        for value in tail.iter() {
            decoder.delta(value, &mut output).unwrap();
        }
    }
    assert!(batches >= 2 && full >= 2);
    assert_eq!((charged, measured), (credit, bytes.len()));
    assert_eq!(output, input.as_bytes());
}

#[tokio::test(start_paused = true)]
async fn relay_redials_silent_outer_with_the_shared_backoff() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls = crate::test_support::localhost_tls()();
    let relay = super::super::Relay::start(
        listener.local_addr().unwrap().to_string(),
        "localhost".into(),
        tls,
        None,
        None,
    )
    .unwrap();
    let mut peer = listener.accept().within("listener.accept()").await.unwrap();
    for ms in [100, 200, 400, 800, 1600, 2000] {
        // The peer accepts TCP but never answers the TLS handshake.
        let start = Instant::now();
        let next = listener
            .accept()
            .within_for(Duration::from_secs(60), "the next dial")
            .await
            .unwrap();

        assert_eq!(
            start.elapsed(),
            transport::CONNECT + Duration::from_millis(ms)
        );
        drop(peer);
        peer = next;
    }
    drop(relay);
}

// Answer one relay dial as outer: TLS, h2 and `hello`, then hold the session.
async fn serve_outer_session(
    socket: tokio::net::TcpStream,
    tls: tokio_rustls::TlsAcceptor,
    hello: Bytes,
) {
    serve_outer_session_then(socket, tls, hello, vec![]).await
}

// The same, sending `after` behind the HELLO.
async fn serve_outer_session_then(
    socket: tokio::net::TcpStream,
    tls: tokio_rustls::TlsAcceptor,
    hello: Bytes,
    after: Vec<Frame>,
) {
    let after = Mutex::new(Some(after));
    use crate::outer::server::relay_server;
    use hyper::{body::Incoming, service::service_fn};
    let socket = tls.accept(socket).await.unwrap();
    let (tx, control) = mpsc::channel(8);
    let (_data, data) = mpsc::channel(8);
    let down = Mutex::new(Some(transport::Downstream { control, data }));
    let service = service_fn(move |req: Request<Incoming>| {
        let tx = tx.clone();
        let rx = down.lock().unwrap().take().unwrap();
        let hello = hello.clone();
        let after = after.lock().unwrap().take().unwrap_or_default();
        async move {
            let mut stream = transport::upstream(req.into_body(), Default::default());
            transport::hello(&mut stream, crate::wire::RELAY, false).await?;
            tokio::spawn(async move { while stream.next().await.is_some() {} });
            tx.send(Frame(HELLO, 0, hello)).await.unwrap();
            for frame in after {
                tx.send(frame).await.unwrap();
            }
            let body = transport::downstream(rx, Default::default(), None);
            Ok::<_, io::Error>(http::Response::new(body))
        }
    });
    let _ = relay_server()
        .serve_connection(TokioIo::new(socket), service)
        .await;
}

#[tokio::test(start_paused = true)]
async fn a_session_resets_the_redial_backoff() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls = crate::test_support::localhost_tls();
    let relay = super::super::Relay::start(
        listener.local_addr().unwrap().to_string(),
        "localhost".into(),
        tls(),
        None,
        None,
    )
    .unwrap();
    // Three refused dials grow the backoff to 400 ms.
    drop(listener.accept().within("the first dial").await.unwrap());
    for ms in [100, 200, 400] {
        let start = Instant::now();
        let (socket, _) = listener.accept().within("a redial").await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(ms));
        if ms != 400 {
            drop(socket);
            continue;
        }
        let hello = [OUTER, &[1; 16]].concat().into();
        let session = tokio::spawn(serve_outer_session(socket, tls().server().unwrap(), hello));
        relay.ready().within("the relay session").await.unwrap();
        session.abort();
    }
    // A completed session starts over at the first delay, not 800 ms.
    let start = Instant::now();
    listener
        .accept()
        .within("the redial after a session")
        .await
        .unwrap();
    assert_eq!(start.elapsed(), Duration::from_millis(100));
}

// An outer of another version is refused once at HELLO: the relay never
// becomes ready and counts one failed handshake, with no request sent.
#[tokio::test(start_paused = true)]
async fn relay_refuses_an_outer_of_another_format_at_hello() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls = crate::test_support::localhost_tls();
    let relay = super::super::Relay::start(
        listener.local_addr().unwrap().to_string(),
        "localhost".into(),
        tls(),
        None,
        None,
    )
    .unwrap();
    // The v1 outer HELLO (version 1, role, volume), then one of the current
    // layout whose fingerprint differs, as another build would send it.
    let mut other = crate::wire::OUTER.to_vec();
    other[0] ^= 1;
    let hellos = [
        [&[1, 1][..], &[1; 16]].concat(),
        [&other[..], &[1; 16]].concat(),
    ];
    let (mut socket, _) = listener.accept().within("the first dial").await.unwrap();
    for (refused, hello) in (1..).zip(hellos) {
        let session = tokio::spawn(serve_outer_session(
            socket,
            tls().server().unwrap(),
            hello.into(),
        ));
        (socket, _) = listener.accept().within("the redial").await.unwrap();
        session.abort();
        assert_eq!(relay.shared.stats.connect_errors[2].load(Relaxed), refused);
        assert!(relay.shared.live.borrow().is_none());
        assert_eq!(relay.stats().traffic().attempts, 0);
    }
}

// STALL is a bare connection-level notice; anything else ends the session.
#[tokio::test(start_paused = true)]
async fn only_a_bare_stall_on_stream_zero_is_counted() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls = crate::test_support::localhost_tls();
    let relay = super::super::Relay::start(
        listener.local_addr().unwrap().to_string(),
        "localhost".into(),
        tls(),
        None,
        None,
    )
    .unwrap();
    let hello: Bytes = [OUTER, &[1; 16]].concat().into();
    let stalls = || relay.shared.stats.outer_stalls.load(Relaxed);
    let (mut socket, _) = listener.accept().within("the first dial").await.unwrap();
    for (stall, counted) in [
        (Frame::control(STALL, 0, &[]), true),
        (Frame::control(STALL, 5, &[]), false),
        (Frame::control(STALL, 0, b"x"), false),
    ] {
        let before = stalls();
        let session = tokio::spawn(serve_outer_session_then(
            socket,
            tls().server().unwrap(),
            hello.clone(),
            vec![stall],
        ));
        if counted {
            crate::test_support::wait_while("the STALL to be counted", || stalls() == before).await;
            session.abort();
        }
        (socket, _) = listener.accept().within("the redial").await.unwrap();
        session.abort();
        assert_eq!(stalls(), before + u64::from(counted));
    }
}
