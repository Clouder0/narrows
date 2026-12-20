//! Bounded lane delivery and route isolation without process handover.
use super::*;
use crate::test_support::Within;
use crate::transport::DEAD;
#[tokio::test]
async fn cancel_at_bridge_capacity_still_terminates_both_routes() {
    let (worker, mut frames) = mpsc::unbounded_channel();
    let bridge = Bridge {
        volume: [1; 16],
        routes: Default::default(),
        budget: Pool::default(),
        memory: InnerMemory {
            ipc: 144,
            ..Default::default()
        },
    };
    bridge.routes.lock().unwrap().current = Some(worker);
    let (tx, mut replies) = mpsc::channel(2);
    let binding = bridge.clone().lane_routes(tx.clone(), tx, 0);
    binding.receive(Frame::control(OPEN, 3, &[0; 16])).unwrap();
    let pending = bridge.snapshot();
    assert_eq!((pending.streams, pending.ipc), (1, 144));
    binding.receive(Frame::control(CANCEL, 3, &[])).unwrap();
    for tag in [OPEN, CANCEL, END] {
        assert_eq!(frames.try_recv().unwrap().0.0, tag);
    }
    let drained = bridge.snapshot();
    assert_eq!((drained.streams, drained.ipc), (0, 0));
    let Frame(tag, id, code) = replies.try_recv().unwrap().frame;
    assert_eq!((tag, id, code.as_ref()), (CLOSE, 3, &[CANCELLED][..]));
}

#[tokio::test(start_paused = true)]
async fn only_current_worker_load_reaches_both_lanes() {
    let (mut worker, socket) = UnixStream::pair().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let routes = Arc::new(Mutex::new(Routes {
        current: Some(tx.clone()),
        next: 0,
        peers: HashMap::new(),
        by_remote: HashMap::new(),
        by_local: HashMap::new(),
        ..Default::default()
    }));
    let (notice, mut markers) = mpsc::channel(1);
    let bridge = Bridge {
        volume: [1; 16],
        routes: routes.clone(),
        budget: Pool::default(),
        memory: InnerMemory::default(),
    };
    let (a, mut a_rx) = mpsc::channel(2);
    let (b, mut b_rx) = mpsc::channel(2);
    let _a = bridge.clone().lane_routes(a.clone(), a, 0);
    let _b = bridge.clone().lane_routes(b.clone(), b, 1);
    let task = tokio::spawn(pump(socket, rx, routes.clone(), notice, tx.downgrade()));
    let sample = Sample {
        counts: [7, 1, 0, 0, 0, 0, 0, 0, 0, 0],
        readers: 2,
        ..Default::default()
    };
    send(&mut worker, Frame(ADMIT, 0, sample.encode()))
        .await
        .unwrap();
    send(&mut worker, Frame::control(LOAD, 0, &[1; 12]))
        .await
        .unwrap();
    for peer in [&mut a_rx, &mut b_rx] {
        let Frame(tag, id, payload) = peer.recv().within("peer.recv()").await.unwrap().frame;
        assert_eq!((tag, id, payload.as_ref()), (LOAD, 0, &[1; 12][..]));
    }
    assert!(bridge.snapshot().worker);
    assert_eq!(bridge.snapshot().sample.readers, 2);
    tokio::time::advance(DEAD).await;
    assert!(!bridge.snapshot().worker);
    let (replacement, _new) = mpsc::unbounded_channel();
    bridge.activate(replacement, Some(Sample::default()));
    send(
        &mut worker,
        Frame(
            ADMIT,
            0,
            Sample {
                counts: [8, 1, 0, 0, 0, 0, 0, 0, 0, 0],
                ..sample
            }
            .encode(),
        ),
    )
    .await
    .unwrap();
    send(&mut worker, Frame::control(LOAD, 0, &[2; 12]))
        .await
        .unwrap();
    send(&mut worker, Frame::control(CLOSE, 0, &[]))
        .await
        .unwrap();
    assert!(matches!(
        markers.recv().within("markers.recv()").await,
        Some(Notice::Released)
    ));
    assert!(a_rx.try_recv().is_err() && b_rx.try_recv().is_err());
    assert_eq!(bridge.snapshot().sample.readers, 0);
    assert_eq!(
        routes.lock().unwrap().counters.store[0].load(std::sync::atomic::Ordering::Relaxed),
        8
    );
    // A worker whose store was invalidated asks for a new generation.
    send(&mut worker, Frame::control(MISS, 0, &[]))
        .await
        .unwrap();
    assert!(
        task.within("the pump to end on MISS")
            .await
            .unwrap()
            .unwrap()
    );
}

#[tokio::test]
async fn wan_frames_on_stream_zero_or_a_later_hello_stop_the_lane() {
    for frame in [Frame::control(OPEN, 0, &[]), Frame::control(HELLO, 3, &[])] {
        let bridge = Bridge {
            volume: [1; 16],
            routes: Default::default(),
            budget: Pool::default(),
            memory: InnerMemory::default(),
        };
        let (tx, _replies) = mpsc::channel(2);
        let binding = bridge.lane_routes(tx.clone(), tx, 0);
        let input = futures_util::stream::iter([Ok(frame)]).boxed();
        let error = binding
            .run(input)
            .within("the lane to stop")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "unexpected WAN stream zero or HELLO");
    }
}

#[tokio::test]
async fn worker_ipc_charges_expanded_bodies_and_full_aborts_only_opened_streams() {
    let body = zstd::bulk::compress(&[b'a'; 1000], 3).unwrap();
    let body = bytes::Bytes::from([&[crate::dedup::LIT_ZSTD][..], &body].concat());
    let charge = crate::upload::charge(&body);
    assert!(charge > body.len());
    let (worker, mut frames) = mpsc::unbounded_channel();
    let bridge = Bridge {
        volume: [1; 16],
        routes: Default::default(),
        budget: Pool::default(),
        memory: InnerMemory {
            ipc: 2 * FRAME_OVERHEAD + 16 + charge,
            ..Default::default()
        },
    };
    bridge.routes.lock().unwrap().current = Some(worker);
    let (tx, mut replies) = mpsc::channel(4);
    let binding = bridge.clone().lane_routes(tx.clone(), tx, 0);
    binding.receive(Frame::control(OPEN, 3, &[0; 16])).unwrap();
    binding.receive(Frame(BODY, 3, body.clone())).unwrap();
    assert_eq!(bridge.snapshot().ipc, 2 * FRAME_OVERHEAD + 16 + charge);
    // Full: a new OPEN never reaches the worker; an opened stream is aborted.
    binding.receive(Frame::control(OPEN, 5, &[0; 16])).unwrap();
    binding.receive(Frame(BODY, 3, body)).unwrap();
    let mut sent = vec![];
    while let Ok((Frame(tag, id, _), _)) = frames.try_recv() {
        sent.push((tag, id));
    }
    // The worker sees the local id of stream 3 only.
    let local = sent[0].1;
    assert_eq!(
        sent,
        [(OPEN, local), (BODY, local), (CANCEL, local), (END, local)]
    );
    for id in [5, 3] {
        let Frame(tag, got, code) = replies.try_recv().unwrap().frame;
        assert_eq!(
            (tag, got, code.as_ref()),
            (CLOSE, id, &[crate::reason::Reason::InnerIpc.code()][..])
        );
    }
    // A policy change pays its bytes and one frame of overhead.
    let (worker, mut frames) = mpsc::unbounded_channel();
    bridge.routes.lock().unwrap().current = Some(worker);
    assert_eq!(bridge.snapshot().ipc, 0);
    bridge
        .configure(bytes::Bytes::from(vec![
            0;
            2 * FRAME_OVERHEAD + 16 + charge
                - FRAME_OVERHEAD
        ]))
        .unwrap();
    assert_eq!(bridge.snapshot().ipc, 2 * FRAME_OVERHEAD + 16 + charge);
    assert!(bridge.configure(bytes::Bytes::new()).is_err());
    assert_eq!(frames.try_recv().unwrap().0.0, ADMIT);
}

#[tokio::test(start_paused = true)]
async fn small_event_burst_fits_the_lane_byte_budget() {
    let (data, control, mut output) = wan_queues(InnerMemory::default());
    // Exactly as many slots as the byte budget pays for at the minimum
    // charge per frame: bytes, not slots, bound a burst of tiny frames.
    let slots = InnerMemory::default().lane / FRAME_OVERHEAD;
    assert_eq!(
        (data.max_capacity(), control.max_capacity()),
        (slots, slots)
    );
    let bridge = Bridge {
        volume: [1; 16],
        routes: Default::default(),
        budget: Pool::default(),
        memory: InnerMemory::default(),
    };
    let binding = bridge.lane_routes(data, control, 0);
    let lane = &binding.lane;
    // Hold the WAN consumer until the whole burst has arrived.
    for seq in 0..4096 {
        let mut payload = vec![];
        varint(seq, &mut payload);
        payload.resize(128, 0);
        lane.deliver(&lane.data, Frame(EVENT, 1, payload.into()));
    }
    lane.deliver(&lane.control, Frame::control(READY, 2, &[]));
    assert!(!lane.stop.is_cancelled());
    assert_eq!(output.data.len(), 4096);
    assert_eq!(
        output.next().within("output.next()").await.unwrap().0,
        READY
    );
    for seq in 0..4096 {
        let Frame(tag, id, bytes) = output.next().within("output.next()").await.unwrap().frame;
        assert_eq!((tag, id), (EVENT, 1));
        assert_eq!(
            number(&mut &bytes[..], "invalid EVENT sequence").unwrap(),
            seq
        );
    }
    assert_eq!(lane.credit.used(), 0);
}

#[tokio::test(start_paused = true)]
async fn slow_lane_exhausts_bytes() {
    slow_lane(8).await;
}

#[tokio::test(start_paused = true)]
async fn slow_lane_exhausts_slots() {
    slow_lane(2).await;
}

async fn slow_lane(slots: usize) {
    let (mut worker, socket) = UnixStream::pair().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let routes = Arc::new(Mutex::new(Routes {
        current: Some(tx.clone()),
        ..Default::default()
    }));
    let (notice, mut markers) = mpsc::channel(2);
    let bridge = Bridge {
        volume: [1; 16],
        routes: routes.clone(),
        budget: Pool::default(),
        memory: InnerMemory::default(),
    };
    let task = tokio::spawn(pump(socket, rx, routes.clone(), notice, tx.downgrade()));
    drop(tx);
    let (data, mut stalled) = mpsc::channel(slots);
    let (control, mut priority) = mpsc::channel(4);
    let a = bridge.clone().lane_routes(data, control, 0);
    let (data, mut healthy) = mpsc::channel(4);
    let (control, mut load) = mpsc::channel(2);
    let b = bridge.lane_routes(data, control, 0);
    let mut frames = Frames::default();
    for binding in [&a, &b] {
        binding.receive(Frame::control(OPEN, 7, &[0; 16])).unwrap();
    }
    let first = frames
        .read(&mut worker)
        .within("frames.read(&mut worker)")
        .await
        .unwrap()
        .unwrap()
        .1;
    let second = frames
        .read(&mut worker)
        .within("frames.read(&mut worker)")
        .await
        .unwrap()
        .unwrap()
        .1;
    a.receive(Frame::control(END, 7, &[])).unwrap();
    assert_eq!(
        frames
            .read(&mut worker)
            .within("frames.read(&mut worker)")
            .await
            .unwrap()
            .unwrap()
            .0,
        END
    );
    let limit = a.lane.limit;
    let reserve = a.lane.control_reserve;
    let credit = a.lane.credit.clone();
    let cost = Frame::control(EVENT, 7, &[1]).len() + 128;
    let held = if slots > 2 {
        // Exhaust byte credit with slots to spare.
        Some(credit.take(limit, limit - reserve - 2 * cost).unwrap())
    } else {
        None
    };
    let stopped = a.lane.stop.clone();
    let slow = tokio::spawn(a.run(futures_util::stream::pending().boxed()));

    // Fill A's data queue exactly. A control must still fit.
    for tag in [HEADERS, EVENT, READY] {
        send(
            &mut worker,
            Frame::control(tag, first, if tag == READY { &[0; 8] } else { &[1] }),
        )
        .await
        .unwrap();
    }
    let ready = priority.recv().within("priority.recv()").await.unwrap();
    assert_eq!(ready.0, READY);
    if held.is_some() {
        assert_eq!(limit - credit.used(), reserve - cost + 1);
    }
    drop(ready);
    assert_eq!(stalled.len(), 2);
    assert!(!slow.is_finished());
    send(&mut worker, Frame::control(EVENT, first, &[2]))
        .await
        .unwrap();
    send(&mut worker, Frame::control(LOAD, 0, &[3; 12]))
        .await
        .unwrap();
    send(&mut worker, Frame::control(CLOSE, 0, &[]))
        .await
        .unwrap();
    assert!(matches!(
        markers.recv().within_for(DEAD, "the Released notice").await,
        Some(Notice::Released)
    ));
    // The notice follows all the preceding frames on the same socket.
    assert!(
        stopped.is_cancelled(),
        "lane accepted data in reserved control space or past the slot limit"
    );
    assert!(
        slow.within_for(DEAD, "the slow lane to stop")
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        load.recv().within("load.recv()").await.unwrap().2.as_ref(),
        &[3; 12]
    );
    assert!(priority.try_recv().is_err());
    assert_eq!(stalled.try_recv().unwrap().0, HEADERS);
    assert_eq!(stalled.try_recv().unwrap().0, EVENT);
    assert!(stalled.try_recv().is_err());
    drop(held);
    assert_eq!(credit.used(), 0);
    {
        let r = routes.lock().unwrap();
        assert_eq!(r.peers.len(), 1);
        assert_eq!(r.by_local.len(), 1);
        assert!(r.by_local.contains_key(&second));
        assert_eq!(r.by_remote.len(), 1);
        assert_eq!(r.by_remote[&(b.peer, 7)], second);
    }
    let frame = frames
        .read(&mut worker)
        .within("frames.read(&mut worker)")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((frame.0, frame.1), (CANCEL, first));

    // The old worker drains B's stream in FIFO order after handover.
    let (replacement, _rx) = mpsc::unbounded_channel();
    routes.lock().unwrap().current = Some(replacement);
    send(&mut worker, Frame::control(LOAD, 0, &[4; 12]))
        .await
        .unwrap();
    let burst = [(HEADERS, 0), (EVENT, 1), (EVENT, 2), (CLOSE, OK)];
    for (tag, payload) in burst {
        send(&mut worker, Frame(tag, second, vec![payload].into()))
            .await
            .unwrap();
    }
    assert!(
        !task
            .within_for(DEAD, "the burst to drain")
            .await
            .unwrap()
            .unwrap()
    );

    for (tag, payload) in burst {
        let frame = healthy.try_recv().unwrap();
        assert_eq!((frame.0, frame.1, frame.2[0]), (tag, 7, payload));
    }
    assert!(load.try_recv().is_err());
    let r = routes.lock().unwrap();
    assert!(r.by_local.is_empty() && r.by_remote.is_empty());
}

// One case per reason the bridge decides: the CLOSE the outer gets and the
// bridge's failures_total.
#[tokio::test]
async fn the_bridge_names_routes_recovering_and_oversize() {
    let count = |bridge: &Bridge, reason: Reason| {
        bridge.routes.lock().unwrap().counters.failures.get(reason)
    };
    let close = |replies: &mut mpsc::Receiver<Queued>, id, reason: Reason| {
        let Frame(tag, got, code) = replies.try_recv().unwrap().frame;
        assert_eq!(
            (tag, got, code.as_ref()),
            (CLOSE, id, &[reason.code()][..]),
            "{}",
            reason.as_str()
        );
    };
    let bridge = Bridge::new([1; 16], Default::default(), InnerMemory::default());
    let (tx, mut replies) = mpsc::channel(4);
    let binding = bridge.clone().lane_routes(tx.clone(), tx, 0);
    // No current worker.
    binding.receive(Frame::control(OPEN, 1, &[0; 16])).unwrap();
    close(&mut replies, 1, Reason::InnerRecovering);
    assert_eq!(count(&bridge, Reason::InnerRecovering), 1);
    // Every route in use.
    let (worker, _frames) = mpsc::unbounded_channel();
    bridge.routes.lock().unwrap().current = Some(worker);
    for id in 0..MAX_IN_FLIGHT as u64 {
        binding
            .receive(Frame::control(OPEN, 100 + id, &[0; 16]))
            .unwrap();
    }
    binding.receive(Frame::control(OPEN, 2, &[0; 16])).unwrap();
    close(&mut replies, 2, Reason::InnerRoutes);
    assert_eq!(count(&bridge, Reason::InnerRoutes), 1);
    // One frame above the whole IPC credit.
    let small = Bridge::new(
        [1; 16],
        Default::default(),
        InnerMemory {
            ipc: 144,
            ..Default::default()
        },
    );
    let (worker, _frames) = mpsc::unbounded_channel();
    small.routes.lock().unwrap().current = Some(worker);
    let (tx, mut replies) = mpsc::channel(4);
    let binding = small.clone().lane_routes(tx.clone(), tx, 0);
    binding.receive(Frame::control(OPEN, 3, &[0; 17])).unwrap();
    close(&mut replies, 3, Reason::InnerOversize);
    assert_eq!(count(&small, Reason::InnerOversize), 1);
}

#[tokio::test(start_paused = true)]
async fn stages_join_worker_marks_across_ipc_and_wait_for_lane_write() {
    use crate::transport::{Compression, batches};
    use std::time::Duration;
    for (rebuild, upstream, hold) in [(13, 0, 0), (0, 23, 0), (0, 0, 31)] {
        let c = Arc::new(Counters::default());
        let memory = InnerMemory::default();
        let bridge = Bridge::new([1; 16], c.clone(), memory);
        let (mut worker, socket) = UnixStream::pair().unwrap();
        let (notice, _rx) = mpsc::channel(1);
        let mut tasks = tokio::task::JoinSet::new();
        let tx = bridge.attach(socket, notice, &mut tasks);
        bridge.activate(tx, None);
        let (data, control, queues) = wan_queues(memory);
        let binding = bridge.lane_routes(data, control, 0);
        binding.receive(Frame::control(OPEN, 5, &[0; 16])).unwrap();
        tokio::time::advance(Duration::from_millis(59)).await;
        binding.receive(Frame::control(END, 5, &[])).unwrap();
        let mut frames = Frames::default();
        let id = frames
            .read(&mut worker)
            .within("IPC OPEN")
            .await
            .unwrap()
            .unwrap()
            .1;
        tokio::time::advance(Duration::from_millis(rebuild)).await;
        let stamp = || bytes::Bytes::copy_from_slice(&super::super::status::micros().to_le_bytes());
        let ready = Frame(READY, id, stamp());
        tokio::time::advance(Duration::from_millis(upstream)).await;
        let first = Frame(ADMIT, id, stamp());
        tokio::time::advance(Duration::from_millis(hold)).await;
        // Both orders are legal on the worker socket.
        let mut marks = [ready, first];
        if upstream > 0 {
            marks.reverse();
        }
        for f in marks.into_iter().chain([
            Frame::control(EVENT, id, b"\0\0x"),
            Frame::control(EVENT, id, b"\x01\0y"),
        ]) {
            send(&mut worker, f).within("worker reply").await.unwrap();
        }
        let mut body = Box::pin(batches(queues, Compression::default(), None, None));
        loop {
            let (_, holds) = body
                .next()
                .within("compressed EVENT")
                .await
                .unwrap()
                .unwrap();
            if !holds.is_empty() {
                assert_eq!(holds.len(), 1);
                assert_eq!(c.hold.count(), 0);
                tokio::time::advance(Duration::from_millis(hold)).await;
                for timer in holds {
                    timer.written();
                }
                break;
            }
        }
        for (h, delay) in [
            (&c.rebuild, rebuild),
            (&c.upstream, upstream),
            (&*c.hold, hold * 2),
        ] {
            assert_eq!(h.count(), 1);
            assert!(
                h.snapshot()[13].abs_diff(delay * 1000) <= 1,
                "expected {delay} ms, got {} us",
                h.snapshot()[13]
            );
        }
        assert_eq!(c.connect.count(), 0);
    }
}
