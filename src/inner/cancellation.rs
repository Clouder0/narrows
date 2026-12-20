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
    let large = crate::test_support::open(1, &vec![0; DIRECT_UPLOAD + 1]);
    let window = Arc::new(inner.window(&large).unwrap());
    let reserved = inner.uploads.used();
    assert_eq!(reserved, window.size);
    receiver.uploads.insert(
        1,
        Upload {
            tx,
            stop,
            window: window.clone(),
        },
    );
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
    // Pieces take from the upload's reserved window, not the shared credit.
    assert_eq!(window.credit.used(), 100 * crate::upload::piece_cost(&body));
    assert_eq!(inner.uploads.used(), reserved);
    for _ in 0..100 {
        drop(pieces.try_recv().unwrap());
    }
    assert_eq!(window.credit.used(), 0);
    receiver.uploads.clear();
    drop(window);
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
    assert_eq!((tag, id, code.as_ref()), (CLOSE, 1, &[CANCELLED][..]));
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
    // An OPEN holds its length plus 1 KiB, and reserves its initial
    // window, of upload credit. Leave one byte less.
    let limit = inner.store.memory.uploads;
    let need = encoded.len() + 1024 + INITIAL_WINDOW;
    let mut held = inner.uploads.take(limit, limit - need + 1).unwrap();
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
    assert_eq!(inner.uploads.used(), limit - need + 1);
    held.shrink(held.bytes() - 1);
    receiver
        .receive(Frame(OPEN, 2, encoded))
        .within("receiver.receive(Frame(OPEN, 2, encoded))")
        .await
        .unwrap();
    assert!(replies.try_recv().is_err());
    assert_eq!(inner.uploads.used(), limit);
    // A BODY takes from the upload's own window, not the full shared credit.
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

// T-410 review N3: one tenant's large uploads cannot take every widened
// window. Alone it may widen within half the upload credit. Once another
// tenant has a large upload, widened or waiting at the initial window, each
// keeps to an equal share of that half, so the first tenant cannot take a
// freed window back ahead of the waiting one. Initial windows always find
// the other half.
#[test]
fn a_tenant_alone_widens_within_half_the_credit_and_others_get_a_share() {
    let inner = Inner::new(vec![]);
    let limit = inner.store.memory.uploads;
    let wide = limit / 8;
    let large = |tenant| crate::test_support::open(tenant, &vec![0; DIRECT_UPLOAD + 1]);
    let window = |tenant| inner.window(&large(tenant)).unwrap();
    let sizes = |windows: &[Window]| windows.iter().map(|w| w.size).collect::<Vec<_>>();
    let mut first: Vec<_> = (0..5).map(|_| window(1)).collect();
    assert_eq!(sizes(&first), [wide, wide, wide, wide, INITIAL_WINDOW]);
    // The budget is full: tenant 2 waits at the initial window.
    let waiting = window(2);
    assert_eq!(waiting.size, INITIAL_WINDOW);
    // Two of tenant 1's windows end. It asks first, but beyond its half
    // of the budget it stays at the initial window; tenant 2 widens.
    first.drain(..2);
    assert_eq!(window(1).size, INITIAL_WINDOW);
    let second = window(2);
    assert_eq!(second.size, wide);
    // Four tenants with large uploads; widened windows never reserve more
    // than half.
    first.truncate(1);
    let third = window(3);
    let fourth = window(4);
    assert_eq!((third.size, fourth.size), (wide, wide));
    assert!(inner.widened.lock().unwrap().total <= limit / 2);
    // Initial windows for many more uploads still fit.
    let small: Vec<_> = (0..(limit / 2) / INITIAL_WINDOW - 1)
        .map(|i| {
            inner
                .window(&crate::test_support::open(i as i64, b"small"))
                .unwrap()
        })
        .collect();
    assert!(small.iter().all(|w| w.size == INITIAL_WINDOW));
    // Released windows return both the credit and the tenants' shares.
    drop((first, waiting, second, third, fourth, small));
    assert_eq!(inner.uploads.used(), 0);
    let widened = inner.widened.lock().unwrap();
    assert!(widened.total == 0 && widened.tenants.is_empty() && widened.waiting.is_empty());
    drop(widened);
    assert_eq!(
        sizes(&(0..4).map(|_| window(2)).collect::<Vec<_>>()),
        [wide; 4]
    );
}

// The share alone refuses: the budget has room, the tenant's share has not.
#[test]
fn only_the_equal_share_refuses_a_tenant_holding_more_than_its_share() {
    let inner = Inner::new(vec![]);
    let wide = inner.store.memory.uploads / 8;
    let large = |tenant| crate::test_support::open(tenant, &vec![0; DIRECT_UPLOAD + 1]);
    let first = [
        inner.window(&large(1)).unwrap(),
        inner.window(&large(1)).unwrap(),
    ];
    let second = inner.window(&large(2)).unwrap();
    assert_eq!([first[0].size, first[1].size, second.size], [wide; 3]);
    // Three widened windows leave the budget room for a fourth, but tenant
    // 1 would hold three of two tenants' four.
    assert_eq!(inner.window(&large(1)).unwrap().size, INITIAL_WINDOW);
    assert_eq!(inner.window(&large(2)).unwrap().size, wide);
}

// T-430 review B2: a large upload holds its reader from OPEN to END, for
// its whole WAN transfer. One tenant's 32 slow large uploads take half the
// large-upload readers; the rest are refused with inner_readers. Another
// tenant's small request still gets a reader.
#[tokio::test(flavor = "multi_thread")]
async fn one_tenants_slow_large_uploads_leave_readers_for_another_tenant() {
    use crate::reason::Reason;
    let (target, _requests, _server) = crate::test_support::upstream(64).await;
    let inner = Arc::new(Inner::new(vec![target]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 256);
    let body = vec![b'x'; 200_000];
    for id in 1..=32 {
        let open = Open {
            target: target.into(),
            ..crate::test_support::open(1, &body)
        };
        let frame = Frame(OPEN, id, open.encode().unwrap());
        receiver.receive(frame).await.unwrap();
    }
    // Half the large-upload readers are held; the other uploads were refused.
    let held = LARGE_READERS / 2;
    for _ in held..32 {
        let Frame(tag, _, code) = crate::test_support::reply(&mut replies).await;
        assert_eq!(
            (tag, &code[..]),
            (CLOSE, &[Reason::InnerReaders.code()][..])
        );
    }
    assert_eq!(inner.readers.available_permits(), READERS - held);
    let small = Open {
        target: target.into(),
        ..crate::test_support::open(2, b"hello")
    };
    let frame = Frame(OPEN, 100, small.encode().unwrap());
    receiver.receive(frame).await.unwrap();
    // It holds a reader while it waits for its body.
    crate::test_support::wait_while("tenant 2's small request takes a reader", || {
        inner.readers.available_permits() == READERS - held
    })
    .await;
    assert!(replies.try_recv().is_err(), "tenant 2 refused");
}

// The readers of large uploads leave room for one more tenant, so a tenant
// that has none always finds one, and the first tenant shrinks to its share
// as its uploads end. However tenants arrive, small requests keep readers.
#[test]
fn large_upload_readers_leave_room_for_a_tenant_that_has_none() {
    let inner = Inner::new(vec![]);
    let large = |tenant| crate::test_support::open(tenant, &vec![0; DIRECT_UPLOAD + 1]);
    let take = |tenant| {
        (0..READERS)
            .map_while(|_| inner.reader(&large(tenant)))
            .collect::<Vec<_>>()
    };
    let mut first = take(1);
    assert_eq!(first.len(), LARGE_READERS / 2);
    // Tenant 2 arrives while tenant 1 holds half.
    let second = take(2);
    assert_eq!(second.len(), LARGE_READERS / 3);
    // Tenant 3 arrives before either shrinks: it gets the rest of the
    // large-upload readers, and small requests still find readers.
    let third = take(3);
    assert_eq!(third.len(), LARGE_READERS - first.len() - second.len());
    let small: Vec<_> = (0..READERS)
        .map_while(|i| inner.reader(&crate::test_support::open(i as i64, b"small")))
        .collect();
    assert!(
        !small.is_empty(),
        "three tenants' large uploads hold every reader"
    );
    assert_eq!(small.len(), READERS - LARGE_READERS);
    drop((third, small));
    // Tenant 1 is beyond its share of two tenants plus room: a freed
    // reader does not go back to it, while a new tenant finds one.
    first.truncate(LARGE_READERS / 3);
    assert!(inner.reader(&large(1)).is_none());
    assert!(inner.reader(&large(4)).is_some());
    // BASE queries do not count against the share.
    let ask = Open {
        base: Base::Ask,
        ..large(1)
    };
    assert!(inner.reader(&ask).is_some());
    drop((first, second));
    let reading = inner.reading.lock().unwrap();
    assert!(reading.total == 0 && reading.tenants.is_empty());
}

// One case per reason the worker decides at OPEN: the CLOSE it sends. The
// parent's bridge counts every worker CLOSE by its reason (tests/reasons.rs).
#[tokio::test]
async fn the_worker_names_streams_replies_and_rebuild_memory() {
    use crate::reason::Reason;
    let closed = async |replies: &mut mpsc::Receiver<Frame>, id, reason: Reason| {
        let Frame(tag, got, code) = crate::test_support::reply(replies).await;
        assert_eq!(
            (tag, got, code.as_ref()),
            (CLOSE, id, &[reason.code()][..]),
            "{}",
            reason.as_str()
        );
    };
    let inner = Arc::new(Inner::new(vec!["127.0.0.1:1".parse().unwrap()]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 8);
    // Past the first checkpoint, so a BASE query can find it.
    let body = &[b'k'; 8192][..];
    let open = crate::test_support::open(5, body);
    // Every worker stream slot in use.
    let slots = inner
        .streams
        .clone()
        .try_acquire_many_owned(MAX_IN_FLIGHT as u32)
        .unwrap();
    receiver
        .receive(Frame(OPEN, 1, open.encode().unwrap()))
        .await
        .unwrap();
    closed(&mut replies, 1, Reason::InnerStreams).await;
    drop(slots);
    // No store work credit for the rebuild's scratch.
    let work = inner.store.exhaust(false);
    receiver
        .receive(Frame(OPEN, 2, open.encode().unwrap()))
        .await
        .unwrap();
    closed(&mut replies, 2, Reason::InnerRebuildMemory).await;
    drop(work);
    // A BASE query that finds an entry but no reply credit.
    let mut w = inner.store.begin(&open).unwrap().unwrap();
    w.append(body);
    assert!(!w.commit().is_empty());
    let held = inner.store.exhaust(true);
    let ask = Open {
        base: Base::Ask,
        ..crate::test_support::open(5, body)
    };
    receiver
        .receive(Frame(OPEN, 3, ask.encode().unwrap()))
        .await
        .unwrap();
    closed(&mut replies, 3, Reason::InnerReplies).await;
    drop(held);
}
