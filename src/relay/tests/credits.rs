//! Test credit lifetimes and late frames through a scripted peer.
use super::super::transfer::upload_body;
use super::*;
#[test]
fn relays_share_credits_and_split_hints() {
    assert!(Budget::for_node(1 << 30, 0).is_err());
    assert!(Budget::for_node((128 << 20) - 1, 2).is_err());
    for mib in [128, 512, 1024, 1536, 5120] {
        let memory = mib << 20;
        let budget = Budget::for_node(memory, 2).unwrap();
        let limits = budget.limits;
        let a = Shared::new(None, limits.hints, &budget);
        let b = Shared::new(None, limits.hints, &budget);
        let total = limits.metadata + limits.encoded + limits.responses + 2 * limits.hints;
        assert!(total <= memory / 8);
        assert_eq!(limits.links, 32 << 20);
        assert_eq!(limits.work, (mib / 8).min(128) << 20);
        assert!(total + limits.links + limits.work <= memory / 2);
        let upload = (memory / 32 * 3).min(100_000_000) + (1 << 20);
        for (a, b, limit, n) in [
            (&a.budget.encoded, &b.budget.encoded, limits.encoded, upload),
            (&a.budget.metadata, &b.budget.metadata, limits.metadata, 1),
            (
                &a.budget.responses,
                &b.budget.responses,
                limits.responses,
                1,
            ),
        ] {
            let _held = a.take(limit, n).unwrap();
            assert_eq!(b.used(), n);
            assert!(b.take(limit, limit).is_err());
        }
    }
}

#[tokio::test]
async fn cancellation_between_literal_header_and_slice_preserves_frame() {
    literal_tail(false).await;
    literal_tail(true).await;
}

async fn literal_tail(force: bool) {
    let mut raw = vec![0; 8192];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    let data = Bytes::from(raw);
    let (hash, points, _) = upload::scan(std::slice::from_ref(&data)).unwrap();
    let open = Open {
        method: http::Method::POST,
        tenant: 1,
        attempt: 0,
        session: None,
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        headers: Default::default(),
        hash,
        size: data.len(),
        base: Base::None,
        points,
    };
    let upload = Upload::encode(
        1,
        &open,
        std::slice::from_ref(&data),
        Plan::literal(data.len()),
    )
    .unwrap();
    assert_eq!(upload.body[1].bytes, data);
    let token = CancellationToken::new();
    let pool = Pool::default();
    let permit = transfer::Encoding {
        _wire: None,
        work: pool.take(1 << 20, 1 << 16).unwrap(),
    };
    let stats = Stats::default();
    let (uplink, counter) = Uplink::new(Arc::new(()));
    let meter = StreamMeter {
        meter: Meter::new(
            &stats,
            data.len(),
            Some(Reporting::Live(uplink)),
            Memory::new(usize::MAX, 1).unwrap(),
            AttemptId(0),
            tokio::time::Instant::now(),
        ),
        resend: false,
        timing: Default::default(),
    };
    let mut body = upload_body(meter, 1, upload, permit, token.clone(), None).into_data_stream();
    let mut frames = Frames::default();
    let mut sent = 0;
    for _ in 0..2 {
        let chunk = body.next().within("body.next()").await.unwrap().unwrap();
        sent += chunk.len() as u64;
        frames.push(&chunk);
    }
    assert_eq!(frames.next().unwrap().unwrap().0, OPEN);
    assert!(frames.next().unwrap().is_none());
    token.cancel();
    if force {
        // At settlement even the borrowed raw tail must not be yielded.
        assert_eq!(counter.stop(), sent);
        assert!(body.next().within("body.next()").await.is_none());
        drop(body);
        assert_eq!(counter.bytes(), sent);
        assert_eq!(stats.traffic().uplink_bytes(), sent);
        assert_eq!(pool.used(), 0);
        return;
    }
    let mut tail = None;
    while let Some(chunk) = body.next().within("body.next()").await {
        let bytes = chunk.unwrap();
        frames.push(&bytes);
        tail = Some(bytes.slice(..1));
    }
    assert!(pool.used() > 0, "the tail still holds the upload's credit");
    drop(tail);
    assert_eq!(pool.used(), 0);
    let Frame(BODY, 1, payload) = frames.next().unwrap().unwrap() else {
        panic!()
    };
    assert!(payload[1..] == data[..]);
    drop(body);
    let t = stats.traffic();
    assert_eq!(counter.stop(), t.uplink_bytes());
    assert_eq!(t.lit_bytes, Frame(BODY, 1, payload).len() as u64);
    assert_eq!(t.raw_lit_bytes, data.len() as u64);
    assert_eq!(frames.next().unwrap().unwrap().0, END);
    assert!(frames.next().unwrap().is_none());
}
#[tokio::test]
async fn cancellation_while_asking_still_sends_the_body_without_retry() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    task.abort();
    assert!(
        task.within("task to finish")
            .await
            .unwrap_err()
            .is_cancelled()
    );
    assert_eq!(
        peer.control
            .recv()
            .within("peer.control.recv()")
            .await
            .unwrap()
            .0,
        Frame::control(CANCEL, id, &[]).bytes()
    );
    peer.suggest(id);
    let (id, _, frames) = peer.next().await;
    assert_eq!(
        frames.iter().map(|f| f.0).collect::<Vec<_>>(),
        [CANCEL, BODY, END]
    );
    peer.reply(MISS, id, Bytes::new());
    let _all = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .await
        .unwrap();
    assert_eq!(peer.conn.next.load(Relaxed), 3);
}

#[tokio::test]
async fn ready_releases_source_and_only_stored_adds_a_tenant_scoped_hint() {
    let mut peer = Peer::new().await;
    let hold = Arc::new(());
    let task = peer.attempt(1, hold.clone());
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, open, _) = peer.next().await;
    peer.reply(READY, id, Bytes::new());
    peer.reply(MISS, id, Bytes::new());
    peer.headers(id);
    let response = task.within("task to finish").await.unwrap().unwrap();
    assert_eq!(Arc::strong_count(&hold), 1);
    assert!(peer.relay.shared.budget.metadata.used() > 0);
    assert!(peer.relay.shared.hints.lock().unwrap().is_empty());
    peer.reply(STORED, id, open.hash.to_vec());
    peer.reply(CLOSE, id, vec![OK]);
    bytes(response).await;
    for tenant in [1, 2] {
        let task = peer.attempt(tenant, hold.clone());
        let (id, open, _) = peer.next().await;
        assert_eq!(open.tenant, tenant);
        assert_eq!(open.base == Base::Ask, tenant == 2);
        peer.reply(
            REFUSED,
            id,
            vec![crate::reason::Reason::OuterSmallBacklog.code()],
        );
        assert_eq!(
            task.within("task to finish")
                .await
                .unwrap()
                .unwrap_err()
                .reason(),
            Some(Reason::OuterSmallBacklog)
        );
    }
}

#[tokio::test]
async fn stored_releases_metadata_before_close() {
    for order in [
        &[READY, STORED, HEADERS][..],
        &[HEADERS, STORED],
        &[STORED, READY, HEADERS],
        &[STORED, HEADERS],
        &[HEADERS, READY, STORED],
    ] {
        for saved in [true, false] {
            let mut peer = Peer::new().await;
            let task = peer.attempt(1, Arc::new(()));
            let (ask, _, _) = peer.next().await;
            peer.reply(BASE, ask, Bytes::new());
            let (id, open, _) = peer.next().await;
            let pool = peer.relay.shared.budget.metadata.clone();
            let cost = pool.used();
            // Leave exactly one upload's metadata in the pool.
            let _rest = pool.take(64 << 20, (64 << 20) - cost).unwrap();
            for &tag in order {
                match tag {
                    HEADERS => peer.headers(id),
                    STORED if saved => peer.reply(tag, id, open.hash.to_vec()),
                    _ => peer.reply(tag, id, Bytes::new()),
                }
            }
            peer.reply(MISS, id, Bytes::new());
            peer.reply(EVENT, id, vec![0, 0, b'x']);
            let mut response = task.within("task to finish").await.unwrap().unwrap();
            let frame = response
                .frame()
                .within("response.frame()")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(frame.into_data().unwrap().as_ref(), b"x");
            assert_eq!((64 << 20) - pool.used(), cost, "{order:?} saved={saved}");
            assert_eq!(peer.relay.stats().misses.load(Relaxed), 0);
            for tenant in [1, 2] {
                let next = peer.attempt(tenant, Arc::new(()));
                let (second, open, _) = peer.next().await;
                assert_eq!(open.base == Base::Ask, !saved || tenant == 2);
                peer.reply(
                    REFUSED,
                    second,
                    vec![crate::reason::Reason::OuterSmallBacklog.code()],
                );
                assert_eq!(
                    next.within("next to finish")
                        .await
                        .unwrap()
                        .unwrap_err()
                        .reason(),
                    Some(Reason::OuterSmallBacklog)
                );
            }
            peer.reply(CLOSE, id, vec![OK]);
            bytes(response).await;
        }
    }
}

#[tokio::test]
async fn stored_reports_only_hints_displaced_for_space() {
    let mut peer = Peer::new().await;
    // Room for just one of the peer's 100 kB requests.
    *peer.relay.shared.hints.lock().unwrap() = Hints::new(1750);
    for (tenant, expected) in [(1, 0), (2, 1), (3, 2)] {
        let task = peer.attempt(tenant, Arc::new(()));
        let (id, _, _) = peer.next().await;
        peer.reply(BASE, id, Bytes::new());
        let (id, open, _) = peer.next().await;
        peer.reply(READY, id, Bytes::new());
        peer.reply(STORED, id, open.hash.to_vec());
        peer.headers(id);
        peer.reply(CLOSE, id, vec![OK]);
        bytes(task.within("task to finish").await.unwrap().unwrap()).await;
        assert_eq!(peer.relay.stats().hint_evictions.load(Relaxed), expected);
    }
}

#[tokio::test]
async fn stalled_reader_loses_only_its_own_stream_and_sequence_gaps_fail() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, _, _) = peer.next().await;
    peer.headers(id);
    let slow = task.within("task to finish").await.unwrap().unwrap();
    for seq in 0..70 {
        let mut data = vec![seq, 0];
        data.resize(MAX_RECORD, 1);
        peer.reply(EVENT, id, data);
    }
    assert_eq!(
        peer.control
            .recv()
            .within("peer.control.recv()")
            .await
            .unwrap()
            .0,
        Frame::control(CANCEL, id, &[]).bytes()
    );
    let task = peer.attempt(2, Arc::new(()));
    let (second, _, _) = peer.next().await;
    peer.reply(BASE, second, Bytes::new());
    let (second, _, _) = peer.next().await;
    peer.headers(second);
    let mut fast = task.within("task to finish").await.unwrap().unwrap();
    peer.reply(EVENT, second, vec![0, 0, 1]);
    let frame = fast.frame().within("fast.frame()").await.unwrap().unwrap();
    assert_eq!(frame.into_data().unwrap().as_ref(), [1]);
    peer.reply(EVENT, second, vec![2, 0, 3]);
    peer.reply(CLOSE, second, vec![OK]);
    assert!(fast.frame().within("fast.frame()").await.unwrap().is_err());
    assert!(slow.collect().within("slow.collect()").await.is_err());
    assert_eq!(failures(&peer.relay, Reason::RelayResponsesLate), 1);
    assert_eq!(failures(&peer.relay, Reason::RelayDecode), 1);
}

#[tokio::test]
async fn dropping_an_unread_response_releases_both_credits() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, _, _) = peer.next().await;
    let local = peer.conn.routes.lock().unwrap()[&id].credit.clone();
    let global = peer.relay.shared.budget.responses.clone();
    peer.headers(id);
    let response = task.within("task to finish").await.unwrap().unwrap();
    let mut frames = Frames::default();
    frames.push(&[DELTAS, 2, 7, id as u8, 0, 1, 2, b'x', b'y', b'z']);
    let mut unpack = crate::deltas::Unpack::default();
    let (first, n) = unpack.next(&mut frames).unwrap().unwrap();
    let (first, wire, arrival, tail) =
        connection::ready_events(&mut unpack, first, n, Instant::now()).unwrap();
    peer.conn
        .receive(first, wire, arrival, &peer.relay.shared, tail);
    peer.reply(CLOSE, id, vec![OK]);
    // The attempt returns its slot after forwarding both deliveries.
    let _slots = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .within("every in-flight slot")
        .await
        .unwrap();

    let cost = 2 * 192 + 128 + 6 + 7 + 4;
    assert_eq!(local.used(), cost);
    assert_eq!(global.used(), cost);
    drop(response);
    assert!(
        peer.relay
            .report()
            .text
            .contains("attempts_total{outcome=\"cancelled\",reason=\"none\"} 1\n")
    );
    assert_eq!(local.used(), 0);
    assert_eq!(global.used(), 0);
}

#[tokio::test]
async fn no_work_credit_before_scan_or_no_delivery_credit_before_base_is_full() {
    let mut peer = Peer::new().await;
    let shared = peer.relay.shared.clone();
    let limits = peer.relay.limits;
    // The peer's 100,004-byte scatter input allows 3,127 parts,
    // three prefix points and scan scratch. Short by exactly one byte.
    assert_eq!(peer.data.len(), 100004);
    let mut work = shared
        .budget
        .work
        .take(limits.work, limits.work - 216704 + 1)
        .unwrap();
    let task = peer.attempt(1, Arc::new(()));
    tokio::select! {
        result=task=>assert_eq!(result.unwrap().unwrap_err().reason(),Some(Reason::RelayWork)),
        _=peer.open.recv()=>panic!("sent OPEN without scan credit"),
    }
    assert_eq!(peer.conn.next.load(Relaxed), 1);
    work.shrink(limits.work - 216704);
    let mut task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = tokio::select! {
        opened=peer.next()=>opened,
        result=&mut task=>panic!("exact scan reservation rejected: {result:?}"),
    };
    drop(work);
    let _held = shared
        .budget
        .responses
        .take(limits.responses, limits.responses)
        .unwrap();
    peer.suggest(id);
    assert_eq!(
        task.within("task to finish")
            .await
            .unwrap()
            .unwrap_err()
            .reason(),
        Some(Reason::RelayResponses)
    );
    assert_eq!(
        peer.control
            .recv()
            .within("peer.control.recv()")
            .await
            .unwrap()
            .0,
        Frame::control(CANCEL, id, &[]).bytes()
    );
    assert_eq!(shared.budget.work.used(), 0);
    assert_eq!(shared.budget.metadata.used(), 0);
}

#[tokio::test]
async fn restored_backing_outlives_close_and_both_delivery_queues() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, _, _) = peer.next().await;
    peer.headers(id);
    peer.reply(EVENT, id, vec![0, 0, b'x']);
    peer.reply(CLOSE, id, vec![OK]);
    let mut response = task.within("task to finish").await.unwrap().unwrap();
    let bytes = response
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(&bytes[..], b"x");
    assert!(response.frame().within("response.frame()").await.is_none());
    drop(response);
    let budget = &peer.relay.shared.budget;
    assert_eq!(budget.responses.used(), 0);
    assert_eq!(budget.work.used(), 1024);
    drop(bytes);
    assert_eq!(budget.work.used(), 0);
}

#[tokio::test]
async fn snapshot_skips_a_busy_pool_and_releases_work_after_write() {
    let root = crate::test_support::Temp::create();
    let path = root.0.join("hints");
    let budget = Budget::for_node(64 << 20, 1).unwrap();
    let shared = Shared::new(Some(path.clone()), budget.limits.hints, &budget);
    let all = budget
        .work
        .take(budget.limits.work, budget.limits.work)
        .unwrap();
    shared.save().await;
    assert_eq!(shared.stats.snapshots_failed.load(Relaxed), 1);
    assert!(!path.exists());
    drop(all);
    shared.save().await;
    assert!(Hints::load(&path).unwrap().is_empty());
    assert_eq!(budget.work.used(), 0);
}

#[tokio::test]
async fn reply_pressure_cannot_authorize_a_second_upstream_call() {
    for stage in [READY, HEADERS, EVENT] {
        let mut peer = Peer::new().await;
        peer.data = "released".repeat(32).into();
        let task = peer.attempt(1, Arc::new(()));
        let (id, _, _) = peer.next().await;
        let budget = &peer.relay.shared.budget;
        let limits = peer.relay.limits;
        match stage {
            READY => {
                let _held = budget
                    .responses
                    .take(limits.responses, limits.responses)
                    .unwrap();
                peer.reply(READY, id, Bytes::new());
                assert_eq!(
                    task.within("task to finish")
                        .await
                        .unwrap()
                        .unwrap_err()
                        .reason(),
                    Some(Reason::RelayResponsesLate)
                );
            }
            HEADERS => {
                peer.reply(READY, id, Bytes::new());
                let _held = budget.work.take(limits.work, limits.work).unwrap();
                peer.headers(id);
                assert_eq!(
                    task.within("task to finish")
                        .await
                        .unwrap()
                        .unwrap_err()
                        .reason(),
                    Some(Reason::RelayRestore)
                );
            }
            _ => {
                peer.headers(id);
                let reply = task.within("task to finish").await.unwrap().unwrap();
                let _held = budget
                    .responses
                    .take(limits.responses, limits.responses)
                    .unwrap();
                peer.reply(EVENT, id, vec![0, 0, b'x']);
                let error = reply
                    .into_body()
                    .collect()
                    .within("collect()")
                    .await
                    .unwrap_err();
                assert_eq!(
                    error
                        .get_ref()
                        .and_then(|e| e.downcast_ref::<Error>())
                        .map(Error::reason),
                    Some(Some(Reason::RelayResponsesLate))
                );
            }
        }
        let (cancel, meter) = peer
            .control
            .recv()
            .within("peer.control.recv()")
            .await
            .unwrap();
        assert_eq!(cancel, Frame::control(CANCEL, id, &[]).bytes());
        drop(meter);
        assert_eq!(peer.relay.stats().traffic().before_full_bytes, 0);
    }
}

#[test]
fn packed_delta_reserves_its_restored_envelope_before_growth() {
    let prefix = "p".repeat(1500);
    let input = format!("data: {{\"choices\":[],\"id\":\"{prefix}\",\"content\":\"a\"}}\n\n");
    let mut records = Vec::new();
    let mut encoder = ir::Encoder::default();
    encoder.push(input.as_bytes(), true, &mut records);
    encoder.flush(&mut records);
    let mut decoder = ir::Decoder::default();
    let mut batch = Restored {
        work: Pool::default(),
        limit: 4095,
        bytes: Vec::new(),
        credit: None,
    };
    batch.reserve(&decoder, records[0].len()).unwrap();
    decoder.decode(&records[0], &mut batch.bytes).unwrap();
    assert_eq!(batch.bytes, input.as_bytes());
    assert!(batch.reserve(&decoder, 1).is_err());
    assert_eq!(batch.bytes.capacity(), 2048);
    assert_eq!(batch.work.used(), 2048);
    batch.limit += 1;
    batch.reserve(&decoder, 1).unwrap();
    assert_eq!(batch.bytes.capacity(), 4096);
    decoder.delta(b"a", &mut batch.bytes).unwrap();
    assert_eq!(batch.take(), input.repeat(2));
    assert_eq!(batch.work.used(), 0);
}

#[tokio::test]
async fn restored_events_reach_the_caller_before_a_cooperative_yield() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, _, _) = peer.next().await;
    peer.headers(id);
    let mut response = task.within("response head").await.unwrap().unwrap();
    assert!(futures_util::poll!(response.frame()).is_pending());
    // Enough separate deliveries to exhaust Tokio's receive budget,
    // but not enough bytes to reach the restoration batch limit.
    let expected: Vec<u8> = (0..=255).collect();
    let mut seq = 0;
    for &value in &expected {
        peer.reply(EVENT, id, ir::record(&mut seq, 0, &[value]));
    }
    peer.reply(CLOSE, id, vec![OK]);
    let _all = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .within("all deliveries queued")
        .await
        .unwrap();
    tokio::task::yield_now().await;
    let std::task::Poll::Ready(first) = futures_util::poll!(response.frame()) else {
        panic!("already restored events held across Pending")
    };
    let first = first.unwrap().unwrap().into_data().unwrap();
    assert!((2..expected.len()).contains(&first.len()));
    let mut received = first.to_vec();
    while let Some(frame) = response.frame().within("remaining events").await {
        received.extend_from_slice(&frame.unwrap().into_data().unwrap());
    }
    assert_eq!(received, expected);
}

#[tokio::test]
async fn a_stopped_attempt_keeps_credit_through_the_last_blocking_read() {
    struct Paused {
        data: Bytes,
        entered: tokio::sync::Notify,
        resume: Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl Source for Paused {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            if offset == 0 {
                self.entered.notify_one();
                self.resume
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .expect("resume read");
            }
            self.data.read_at(offset, buf)
        }
    }
    let mut peer = Peer::new().await;
    let (resume, receiver) = std::sync::mpsc::channel();
    let source = Arc::new(Paused {
        data: peer.data.clone(),
        entered: Default::default(),
        resume: Mutex::new(receiver),
    });
    let hold = Arc::new(());
    let (uplink, counter) = Uplink::new(Arc::new(()));
    let task = peer.send_source(1, hold.clone(), Some(uplink), source.clone());
    source.entered.notified().within("first pass read").await;
    // The same scatter scan as no_work_credit_before_scan..., plus
    // one read buffer and two full prefix digests.
    let budget = peer.relay.shared.budget.clone();
    assert_eq!(peer.data.len(), 100004);
    assert_eq!(budget.work.used(), 216704 + (64 << 10) + 2 * 32);
    resume.send(()).unwrap();
    let (ask, open, _) = peer.next().await;
    peer.reply(BASE, ask, Bytes::new());
    let reserve = peer.open.recv().within("RESERVE").await.unwrap();
    peer.reply(ADMIT, reserve[0].1, Bytes::new());
    source.entered.notified().within("second pass read").await;
    let frozen = counter.stop();
    assert_eq!(
        task.within("stopped attempt")
            .await
            .unwrap()
            .unwrap_err()
            .outcome(),
        Outcome::Cancelled
    );
    // The one-op literal plan has the same OPEN length as ASK.
    let plan = 2048 + size_of::<crate::dedup::Op>();
    let codec = (256 << 10) + 4 * open.encoded_len().unwrap() + 2 * crate::queue::UPLOAD_BLOCK;
    assert_eq!(budget.work.used(), plan + codec + (96 << 10));
    assert!(budget.metadata.used() > 0);
    assert!(Arc::strong_count(&hold) > 1);
    resume.send(()).unwrap();
    wait_while("last encoder and source credit", || {
        budget.work.used() + budget.metadata.used() + budget.encoded.used() > 0
            || Arc::strong_count(&hold) > 1
    })
    .await;
    assert_eq!(counter.bytes(), frozen);
}

// A blocking job encodes a batch, each block taking its own credit.
// Here the pool runs out after two blocks of the first batch. Those two
// must reach h2 before the third waits, as only their write returns the
// credit it needs; a batch that held them while waiting would never end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_hands_over_its_credited_blocks_before_waiting_for_credit() {
    struct Positional(Bytes);
    impl Source for Positional {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            self.0.read_at(offset, buf)
        }
    }
    let mut peer = Peer::new().await;
    let mut raw = vec![0; 1 << 20];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    peer.data = raw.into();
    let budget = peer.relay.shared.budget.clone();
    let limit = peer.relay.limits.encoded;
    // Room for two raw 16 KiB blocks, not three.
    let room = 40 << 10;
    let _taken = budget.encoded.take(limit, limit - room).unwrap();
    let task = peer.send_source(
        1,
        Arc::new(()),
        None,
        Arc::new(Positional(peer.data.clone())),
    );
    let (ask, _, _) = peer.next().await;
    peer.reply(BASE, ask, Bytes::new());
    let (id, _, frames) = peer.next().await;
    let (end, body) = frames.split_last().unwrap();
    assert_eq!((end.0, end.1), (END, id));
    // One raw frame per block, so the room ran out at the third block.
    assert!(body[0].len() > room / 3);
    let mut sent = Vec::new();
    for Frame(tag, _, data) in body {
        assert_eq!((*tag, data[0]), (BODY, crate::dedup::LIT_RAW));
        sent.extend_from_slice(&data[1..]);
    }
    assert_eq!(sent, peer.data);
    task.abort();
    let _ = task.await;
    wait_while("encoded credit in use", || {
        budget.encoded.used() != limit - room
    })
    .await;
}

// A read failure ends a batch that already holds credit for the blocks
// before it: they go out, the attempt fails with relay_source, and every
// encoded and work credit comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_failure_mid_batch_reports_relay_source_and_returns_its_credit() {
    struct Failing {
        data: Bytes,
        passes: AtomicU64,
    }
    impl Source for Failing {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            if offset == 0 {
                self.passes.fetch_add(1, Relaxed);
            }
            // Mid third batch of pass two, after two verified windows.
            if self.passes.load(Relaxed) == 2 && offset == 640 << 10 {
                return Err(io::Error::other("private file name"));
            }
            self.data.read_at(offset, buf)
        }
    }
    let mut peer = Peer::new().await;
    let mut raw = vec![0; 1 << 20];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    peer.data = raw.into();
    let source = Arc::new(Failing {
        data: peer.data.clone(),
        passes: AtomicU64::default(),
    });
    let task = peer.send_source(1, Arc::new(()), None, source.clone());
    let (ask, _, _) = peer.next().await;
    peer.reply(BASE, ask, Bytes::new());
    let reserve = peer.open.recv().within("RESERVE").await.unwrap();
    peer.reply(ADMIT, reserve[0].1, Bytes::new());
    let error = task.within("the read failure").await.unwrap().unwrap_err();
    assert_eq!(error.reason(), Some(Reason::RelaySource));
    // Two batches and the third's whole literal frames inside its two
    // verified windows went to h2, nothing after. (h2 may reset the stream
    // before the peer reads all of it.)
    let frame = (crate::wire::MAX_BODY_FRAME - 1) as u64;
    assert_eq!(
        peer.relay.stats().traffic().raw_lit_bytes,
        (640 << 10) / frame * frame
    );
    assert_eq!(source.passes.load(Relaxed), 2);
    let budget = peer.relay.shared.budget.clone();
    wait_while("credit after a read failure", || {
        budget.encoded.used() + budget.work.used() + budget.metadata.used() != 0
    })
    .await;
}
