//! Check upload cancellation at queue boundaries without a WAN connection.
use super::*;
use crate::test_support::Within;
#[tokio::test(start_paused = true)]
async fn load_reports_actual_queue_and_readers_every_100ms() {
    let inner = Arc::new(Inner::new(vec![]));
    let (tx, _data) = mpsc::channel(1);
    let (control, mut replies) = mpsc::channel(1);
    let receiver = Receiver::new(inner.clone(), tx, control.clone());
    let readers = inner.readers.try_acquire_many(3).unwrap();
    let bytes = inner.uploads.take(inner.store.memory.uploads, 101).unwrap();
    let backlog = receiver
        .queued
        .wait(203)
        .within("receiver.queued.wait(203)")
        .await;
    let mut held = Some((readers, bytes, backlog));
    let reports = receiver.load_reports(control);
    tokio::pin!(reports);
    let start = tokio::time::Instant::now();
    for (ms, expected) in [(100, [203u32, (15 << 20) + 101, 3]), (200, [0, 0, 0])] {
        let Frame(tag, id, payload) = async {
            tokio::select! {
                _ = &mut reports => panic!("LOAD reporter stopped"),
                frame = replies.recv() => frame.unwrap(),
            }
        }
        .within("a LOAD report")
        .await;

        assert_eq!(start.elapsed(), Duration::from_millis(ms));
        assert_eq!((tag, id), (LOAD, 0));
        assert_eq!(payload, expected.map(u32::to_le_bytes).concat());
        drop(held.take());
    }
}
#[tokio::test(start_paused = true)]
async fn a_rebuild_that_takes_nothing_does_not_hold_the_receive_loop() {
    let inner = Arc::new(Inner::new(vec![]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 8);
    // An upload whose rebuild takes no piece: the outer's window, not a
    // timeout in this loop, bounds what it can queue.
    let (tx, mut pieces) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    receiver.uploads.insert(1, Upload { tx, stop });
    let body = Bytes::from(vec![0; 1000]);
    let start = tokio::time::Instant::now();
    for _ in 0..100 {
        receiver
            .receive(Frame(BODY, 1, body.clone()))
            .await
            .unwrap();
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(replies.try_recv().is_err(), "no refusal");
    assert_eq!(inner.uploads.used(), 100 * crate::upload::piece_cost(&body));
    for _ in 0..100 {
        drop(pieces.try_recv().unwrap());
    }
    assert_eq!(inner.uploads.used(), 0);
}

#[tokio::test]
async fn aborted_tail_cannot_commit_even_if_all_literals_arrived() {
    let target = "127.0.0.1:0".parse().unwrap();
    let inner = Arc::new(Inner::new(vec![target]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner, 8);
    let open = Open {
        target: target.into(),
        path: "/v1/messages".parse().unwrap(),
        ..crate::test_support::open(12, b"abc")
    };
    for frame in [
        Frame(OPEN, 1, open.encode().unwrap()),
        Frame::control(CANCEL, 1, &[]),
        Frame::control(BODY, 1, b"\0abc"),
        Frame::control(END, 1, &[1]),
    ] {
        receiver
            .receive(frame)
            .within("receiver.receive(frame)")
            .await
            .unwrap();
    }
    assert_eq!(
        replies.recv().within("replies.recv()").await.unwrap().0,
        MISS
    );
    assert!(receiver.inner.store.read(open.tenant, open.hash).is_none());
    assert!(receiver.uploads.is_empty());
    assert_eq!(receiver.inner.readers.available_permits(), 32);
    assert_eq!(receiver.inner.uploads.used(), 0);
}
#[tokio::test]
async fn cancel_before_release_drains_and_verifies_but_never_sends_the_last_byte() {
    let target: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let inner = Arc::new(Inner::new(vec![target]));
    let (mut receiver, mut data, mut replies) = crate::test_support::receiver(inner, 8);
    let open = Open {
        target: target.into(),
        path: "/v1/messages".parse().unwrap(),
        ..crate::test_support::open(12, b"abc")
    };
    receiver
        .receive(Frame(OPEN, 1, open.encode().unwrap()))
        .await
        .unwrap();
    receiver
        .receive(Frame::control(BODY, 1, b"\0a"))
        .await
        .unwrap();
    receiver
        .receive(Frame::control(CANCEL, 1, &[]))
        .await
        .unwrap();
    receiver
        .receive(Frame::control(BODY, 1, b"\0bc"))
        .await
        .unwrap();
    receiver
        .receive(Frame::control(END, 1, &[]))
        .within("receiver.receive(Frame::control(END, 1, &[]))")
        .await
        .unwrap();
    let Frame(tag, id, name) = replies.recv().within("replies.recv()").await.unwrap();
    assert_eq!((tag, id, name.as_ref()), (STORED, 1, &open.hash[..]));
    assert_eq!(
        receiver.inner.store.read(open.tenant, open.hash).unwrap(),
        b"abc"
    );
    let Frame(tag, id, code) = data.recv().within("data.recv()").await.unwrap();
    assert_eq!((tag, id, code.as_ref()), (CLOSE, 1, &[FAILED][..]));
    assert!(replies.try_recv().is_err() && data.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn event_credit_precedes_encoding_and_survives_slicing() {
    let mut encoder = crate::ir::Encoder::default();
    let dense = b"\n\n".repeat(MAX_RECORD / 2);
    let mut input = dense.as_slice();
    let record = encoder.next(&mut input, true).unwrap();
    assert_eq!(input.len(), MAX_RECORD - 2);
    let cost = Frame::encoded_len(42, record.len());
    let budget = WaitingPool::new(cost);
    let held = budget.wait(1).within("budget.wait(1)").await;
    let (output, mut rx) = mpsc::channel(1);
    let called = std::cell::Cell::new(false);
    let pending = enqueue(&output, &budget, EVENT, 42, record.len(), || {
        called.set(true);
        record.encode()
    });
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    assert!(!called.get());
    drop(held);
    pending.within("pending to finish").await.unwrap();
    let last = rx.try_recv().unwrap().2.slice(1..);
    assert_eq!(budget.used(), cost);
    assert_eq!(last.as_ref(), b"\0\n\n");
    drop(last);
    assert_eq!(budget.used(), 0);
}
#[tokio::test]
async fn open_header_needs_upload_credit_before_any_work() {
    let (target, mut requests, _server) = crate::test_support::upstream(1).await;
    let inner = Arc::new(Inner::new(vec![target]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 8);
    let open = Open {
        target: target.into(),
        ..crate::test_support::open(5, b"abc")
    };
    let encoded = open.encode().unwrap();
    // An OPEN holds its length plus 1 KiB of upload credit. Leave one byte less.
    let limit = inner.store.memory.uploads;
    let mut held = inner
        .uploads
        .take(limit, limit - encoded.len() - 1024 + 1)
        .unwrap();
    receiver
        .receive(Frame(OPEN, 1, encoded.clone()))
        .await
        .unwrap();
    let Frame(tag, id, code) = replies.try_recv().unwrap();
    assert_eq!(
        (tag, id, code.as_ref()),
        (CLOSE, 1, &[crate::reason::Reason::InnerUploads.code()][..])
    );
    assert!(receiver.uploads.is_empty());
    held.shrink(held.bytes() - 1);
    receiver
        .receive(Frame(OPEN, 2, encoded))
        .within("receiver.receive(Frame(OPEN, 2, encoded))")
        .await
        .unwrap();
    assert!(replies.try_recv().is_err());
    assert_eq!(inner.uploads.used(), limit);
    // A BODY holds its expanded size plus 128 bytes of credit.
    held.shrink(held.bytes() - 132);
    receiver
        .receive(Frame::control(BODY, 2, b"\0abc"))
        .within("receiver.receive(BODY)")
        .await
        .unwrap();
    assert!(replies.try_recv().is_err());
    drop(held);
    for frame in [Frame::control(END, 2, &[])] {
        receiver
            .receive(frame)
            .within("receiver.receive(frame)")
            .await
            .unwrap();
    }
    assert_eq!(
        replies.recv().within("replies.recv()").await.unwrap().0,
        READY
    );
    assert_eq!(
        requests.recv().within("requests.recv()").await.unwrap(),
        "abc"
    );
}

#[tokio::test]
async fn dropping_the_receiver_cancels_requests_in_flight() {
    // The upstream accepts the connection but never answers.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = listener.local_addr().unwrap();
    let inner = Arc::new(Inner::new(vec![target]));
    let (mut receiver, _data, _replies) = crate::test_support::receiver(inner.clone(), 8);
    let open = Open {
        target: target.into(),
        ..crate::test_support::open(5, b"abc")
    };
    let encoded = open.encode().unwrap();
    assert!(
        receiver
            .receive(Frame(OPEN, 0, encoded.clone()))
            .await
            .is_err()
    );
    for frame in [
        Frame(OPEN, 1, encoded),
        Frame::control(BODY, 1, b"\0abc"),
        Frame::control(END, 1, &[]),
    ] {
        receiver
            .receive(frame)
            .within("receiver.receive(frame)")
            .await
            .unwrap();
    }
    let _upstream = listener.accept().within("the upstream connection").await;
    assert_eq!(inner.streams.available_permits(), MAX_IN_FLIGHT - 1);
    drop(receiver);
    crate::test_support::wait_while("the request in flight", || {
        inner.streams.available_permits() < MAX_IN_FLIGHT
    })
    .await;
}
