//! Exercise the real relay decoder with a ready backlog.
use super::*;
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
    let (a, n, _, more) = frames.next().await.unwrap().unwrap();
    assert_eq!((a.1, n, more.credit), (1, 9, 134));
    assert_eq!(more.iter().collect::<Vec<_>>(), [b"b"]);
    let (b, n, _, more) = frames.next().await.unwrap().unwrap();
    assert_eq!((b.1, n, more.iter().len()), (2, 3, 0));
    assert_eq!(frames.next().await.unwrap().unwrap().0.0, CLOSE);
    let mut seen = 0;
    while let std::task::Poll::Ready(Some(item)) = futures_util::poll!(frames.next()) {
        seen += 1 + item.unwrap().3.iter().len();
    }
    assert_eq!(seen, (transport::RESPONSE_BATCH - 16) / (MAX_RECORD + 5));
    while let Some(item) = frames.next().await {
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
    while let Some((frame, n)) = unpack.next(&mut frames).unwrap() {
        let (first, size, _, tail) = ready_events(&mut unpack, frame, n, Instant::now()).unwrap();
        decoder.decode(&first.2, &mut output).unwrap();
        charged += first.len() + 128 + tail.credit;
        measured += size;
        if tail.credit > 0 {
            batches += 1;
            assert!(tail.credit < transport::RESPONSE_BATCH + 150);
        }
        for value in tail.iter() {
            decoder.delta(value, &mut output).unwrap();
        }
    }
    assert!(batches >= 2);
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
    let mut peer = listener.accept().await.unwrap();
    for ms in [100, 200, 400, 800, 1600, 2000] {
        // The peer accepts TCP but never answers the TLS handshake.
        let start = Instant::now();
        let next = listener.accept().await.unwrap();
        assert_eq!(
            start.elapsed(),
            transport::CONNECT + Duration::from_millis(ms)
        );
        drop(peer);
        peer = next;
    }
    drop(relay);
}
