use super::*;
#[tokio::test(start_paused = true)]
async fn inner_redials_silent_peer_with_bounded_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bridge = Bridge {
        volume: [1; 16],
        routes: Default::default(),
        budget: Arc::new(Semaphore::new(1 << 20)),
    };
    let task = tokio::spawn(dial(
        listener.local_addr().unwrap(),
        None,
        Compression::default(),
        bridge,
        1,
    ));
    let mut peer = listener.accept().await.unwrap();
    for ms in [100, 200, 400, 800, 1600, 2000, 2000] {
        // The peer accepts TCP but never sends an h2 preface.
        let start = Instant::now();
        let next = listener.accept().await.unwrap();
        assert_eq!(start.elapsed(), DEAD + Duration::from_millis(ms));
        drop(peer);
        peer = next;
    }
    task.abort();
}

#[tokio::test]
async fn cancel_at_bridge_capacity_still_terminates_both_routes() {
    let (worker, mut frames) = mpsc::unbounded_channel();
    let bridge = Bridge {
        volume: [1; 16],
        routes: Default::default(),
        budget: Arc::new(Semaphore::new(128)),
    };
    bridge.routes.lock().unwrap().current = Some(worker);
    let (tx, mut replies) = mpsc::channel(2);
    let session = bridge.session(tx.clone(), tx);
    session.receive(Frame::control(OPEN, 3, &[])).unwrap();
    session.receive(Frame::control(CANCEL, 3, &[])).unwrap();
    for tag in [OPEN, CANCEL, END] {
        assert_eq!(frames.try_recv().unwrap().0.0, tag);
    }
    let Frame(tag, id, code) = replies.try_recv().unwrap();
    assert_eq!((tag, id, code.as_ref()), (CLOSE, 3, &[FAILED][..]));
}

#[tokio::test(start_paused = true)]
async fn only_current_worker_load_reaches_both_wan_sessions() {
    let (mut worker, socket) = UnixStream::pair().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let routes = Arc::new(Mutex::new(Routes {
        current: Some(tx.clone()),
        next: 0,
        peers: HashMap::new(),
        by_remote: HashMap::new(),
        by_local: HashMap::new(),
    }));
    let (notice, mut markers) = mpsc::channel(1);
    let bridge = Bridge {
        volume: [1; 16],
        routes: routes.clone(),
        budget: Arc::new(Semaphore::new(1 << 20)),
    };
    let (a, mut a_rx) = mpsc::channel(2);
    let (b, mut b_rx) = mpsc::channel(2);
    let _a = bridge.clone().session(a.clone(), a);
    let _b = bridge.session(b.clone(), b);
    let task = tokio::spawn(relay(socket, rx, routes.clone(), notice, tx.downgrade()));
    send(&mut worker, Frame::control(LOAD, 0, &[1; 12]))
        .await
        .unwrap();
    for peer in [&mut a_rx, &mut b_rx] {
        let Frame(tag, id, payload) = peer.recv().await.unwrap();
        assert_eq!((tag, id, payload.as_ref()), (LOAD, 0, &[1; 12][..]));
    }
    let (replacement, _new) = mpsc::unbounded_channel();
    routes.lock().unwrap().current = Some(replacement);
    send(&mut worker, Frame::control(LOAD, 0, &[2; 12]))
        .await
        .unwrap();
    send(&mut worker, Frame::control(CLOSE, 0, &[]))
        .await
        .unwrap();
    assert!(matches!(markers.recv().await, Some(Notice::Released)));
    assert!(a_rx.try_recv().is_err() && b_rx.try_recv().is_err());
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn small_event_burst_fits_the_lane_byte_budget() {
    let (data, control, mut output) = wan_queues();
    let bridge = Bridge {
        volume: [1; 16],
        routes: Default::default(),
        budget: Arc::new(Semaphore::new(1 << 20)),
    };
    let session = bridge.session(data, control);
    let lane = &session.lane;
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
    assert_eq!(output.next().await.unwrap().0, READY);
    for seq in 0..4096 {
        let Frame(tag, id, bytes) = output.next().await.unwrap();
        assert_eq!((tag, id), (EVENT, 1));
        assert_eq!(
            number(&mut &bytes[..], "invalid EVENT sequence").unwrap(),
            seq
        );
    }
    assert_eq!(lane.credit.available_permits(), LANE_BYTES);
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
        budget: Arc::new(Semaphore::new(1 << 20)),
    };
    let task = tokio::spawn(relay(socket, rx, routes.clone(), notice, tx.downgrade()));
    drop(tx);
    let (data, mut stalled) = mpsc::channel(slots);
    let (control, mut priority) = mpsc::channel(4);
    let a = bridge.clone().session(data, control);
    let (data, mut healthy) = mpsc::channel(4);
    let (control, mut load) = mpsc::channel(2);
    let b = bridge.session(data, control);
    let mut frames = Frames::default();
    for session in [&a, &b] {
        session.receive(Frame::control(OPEN, 7, &[])).unwrap();
    }
    let first = frames.read(&mut worker).await.unwrap().unwrap().1;
    let second = frames.read(&mut worker).await.unwrap().unwrap().1;
    a.receive(Frame::control(END, 7, &[])).unwrap();
    assert_eq!(frames.read(&mut worker).await.unwrap().unwrap().0, END);
    let credit = a.lane.credit.clone();
    let cost = Frame::control(EVENT, 7, &[1]).len() + 128;
    let held = if slots > 2 {
        // Exhaust byte credit with slots to spare.
        Some(
            credit
                .try_acquire_many((LANE_BYTES - CONTROL_RESERVE - 2 * cost) as u32)
                .unwrap(),
        )
    } else {
        None
    };
    let slow = tokio::spawn(a.run(futures_util::stream::pending().boxed()));

    // Fill A's data queue exactly. A control must still fit.
    for tag in [HEADERS, EVENT, READY] {
        send(&mut worker, Frame::control(tag, first, &[1]))
            .await
            .unwrap();
    }
    let ready = priority.recv().await.unwrap();
    assert_eq!(ready.0, READY);
    if held.is_some() {
        assert_eq!(credit.available_permits(), CONTROL_RESERVE - cost);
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
        timeout(DEAD, markers.recv()).await,
        Ok(Some(Notice::Released))
    ));
    assert!(timeout(DEAD, slow).await.unwrap().unwrap().is_err());
    assert_eq!(load.recv().await.unwrap().2.as_ref(), &[3; 12]);
    assert!(priority.try_recv().is_err());
    assert_eq!(stalled.try_recv().unwrap().0, HEADERS);
    assert_eq!(stalled.try_recv().unwrap().0, EVENT);
    assert!(stalled.try_recv().is_err());
    drop(held);
    assert_eq!(credit.available_permits(), LANE_BYTES);
    {
        let r = routes.lock().unwrap();
        assert_eq!(r.peers.len(), 1);
        assert_eq!(r.by_local.len(), 1);
        assert!(r.by_local.contains_key(&second));
        assert_eq!(r.by_remote.len(), 1);
        assert_eq!(r.by_remote[&(b.peer, 7)], second);
    }
    let frame = frames.read(&mut worker).await.unwrap().unwrap();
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
    assert!(!timeout(DEAD, task).await.unwrap().unwrap().unwrap());
    for (tag, payload) in burst {
        let frame = healthy.try_recv().unwrap();
        assert_eq!((frame.0, frame.1, frame.2[0]), (tag, 7, payload));
    }
    assert!(load.try_recv().is_err());
    let r = routes.lock().unwrap();
    assert!(r.by_local.is_empty() && r.by_remote.is_empty());
}

#[tokio::test(start_paused = true)]
async fn drain_deadline_aborts_only_unfinished_uploads() {
    let gpu = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = gpu.local_addr().unwrap();
    let state = Arc::new(Inner::with_store(vec![target], Store::default()));
    state
        .ready
        .store(true, std::sync::atomic::Ordering::Release);
    let (mut receiver, mut data, mut control) = crate::test_support::receiver(state.clone(), 8);
    let (mut client, mut socket) = tokio::io::duplex(4096);
    let (drain, mut draining) = mpsc::channel(1);
    let task = tokio::spawn({
        let state = state.clone();
        async move { dispatch(&mut receiver, &mut socket, &state, drain).await }
    });
    let open = Open {
        target: target.into(),
        ..crate::test_support::open(1, b"abc")
    };
    send(&mut client, Frame(OPEN, 1, open.encode().unwrap()))
        .await
        .unwrap();
    send(&mut client, Frame::control(BODY, 1, b"\0abc"))
        .await
        .unwrap();
    send(&mut client, Frame::control(HELLO, 0, &[]))
        .await
        .unwrap();
    draining.recv().await.unwrap();
    tokio::time::advance(Duration::from_millis(4999)).await;
    assert!(control.try_recv().is_err());
    assert_eq!(state.writes.len(), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    let Frame(tag, id, _) = control.recv().await.unwrap();
    assert_eq!((tag, id), (MISS, 1));
    send(&mut client, Frame::control(END, 1, &[]))
        .await
        .unwrap();
    drop(client);
    task.await.unwrap().unwrap();
    assert!(state.writes.is_empty());
    assert!(state.store.read(1, open.hash).is_none());
    assert!(data.try_recv().is_err() && control.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn maintenance_ticks_without_real_time() {
    let state = Arc::new(Inner::with_store(vec![], Store::default()));
    let (drain, mut draining) = mpsc::channel(1);
    let task = tokio::spawn({
        let state = state.clone();
        async move { maintain(&state, &mut draining).await }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(59)).await;
    assert_eq!(state.store.test_sequence(), 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    while state.store.test_sequence() == 0 {
        assert!(!task.is_finished());
        tokio::task::yield_now().await;
    }
    assert_eq!(state.store.test_sequence(), 1);
    drain.send(()).await.unwrap();
    task.await.unwrap().unwrap();
}
