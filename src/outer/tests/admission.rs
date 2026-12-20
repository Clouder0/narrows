//! Check byte accounting and rejection across connections without a live WAN.
use super::super::admission::wan_bytes;
use super::*;
#[test]
fn charge_the_rewritten_stream_id_on_every_frame() {
    let n = wan_bytes(100, 5, 1, 16384).unwrap();
    assert_eq!(n, 110);
    assert_eq!(wan_bytes(n, 5, 16384, 1).unwrap(), 100);
    assert!(wan_bytes(3, 2, 1, 1).is_err());
}

#[tokio::test(start_paused = true)]
async fn full_is_counted_once_per_cause_including_worker_refusals() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, _rx, mut control) = connection(&outer);
    assert_eq!(control.try_recv().unwrap().0, HELLO);
    for (id, code) in [(1, FULL), (2, RECOVERING)] {
        outer.upload(&relay, request(1, id, 100)).await.unwrap();
        outer
            .receive(&lane, Frame(CLOSE, id, vec![code].into()))
            .unwrap();
        assert_eq!(control.try_recv().unwrap().0, REFUSED);
    }
    outer
        .upload(&relay, request(1, 3, 140_000_000))
        .await
        .unwrap();
    assert_eq!(control.try_recv().unwrap().0, REFUSED);
    outer.upload(&relay, request(1, 4, 500_000)).await.unwrap();
    assert_eq!(control.try_recv().unwrap().0, ADMIT);
    outer.upload(&relay, request(1, 5, 500_000)).await.unwrap();
    assert_eq!(control.try_recv().unwrap().0, REFUSED);
    outer.downloaded(RATE);
    outer.upload(&relay, request(2, 6, 100)).await.unwrap();
    assert_eq!(control.try_recv().unwrap().0, REFUSED);
    assert_eq!(outer.state.lock().unwrap().refusals, [1; 5]);
    outer.report();
    assert_eq!(outer.state.lock().unwrap().refusals, [0; 5]);
}

#[tokio::test(start_paused = true)]
async fn cancelled_base_query_drops_large_source_without_waiting_for_inner() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, mut data, _ctl) = connection(&outer);
    let bytes = [
        &0u32.to_le_bytes()[..],
        &50_000_000u32.to_le_bytes(),
        &1i64.to_le_bytes(),
    ]
    .concat();
    outer
        .upload(
            &relay,
            stream::iter([Ok(Frame(OPEN, 1, bytes.into()))]).boxed(),
        )
        .await
        .unwrap();
    outer.cancel(&relay, 1);
    assert_eq!(data.try_recv().unwrap().0, CLOSE);
    let state = outer.state.lock().unwrap();
    assert!(state.routes.is_empty() && state.ids.is_empty());
    assert!(state.queue.is_empty());
}

#[tokio::test(start_paused = true)]
async fn reservation_charged_before_encoding_and_released_on_abort_timeout_or_bad_open() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, _rx, mut ctl) = connection(&outer);
    assert_eq!(ctl.try_recv().unwrap().0, HELLO);
    let waiting = || {
        request(1, 1, 5_000_000)
            .take(1)
            .chain(stream::pending())
            .boxed()
    };
    {
        let upload = outer.upload(&relay, waiting());
        tokio::pin!(upload);
        assert!(futures_util::poll!(&mut upload).is_pending());
        assert_eq!(ctl.try_recv().unwrap().0, ADMIT);
        outer
            .upload(&relay, request(1, 2, 1_000_000))
            .await
            .unwrap();
        assert_eq!(ctl.try_recv().unwrap().0, REFUSED);
        outer.cancel(&relay, 1);
        assert!(outer.state.lock().unwrap().routes.is_empty());
    }
    outer.upload(&relay, waiting()).await.unwrap();
    assert_eq!(ctl.try_recv().unwrap().0, ADMIT);
    assert_eq!(ctl.try_recv().unwrap().0, REFUSED);
    heartbeat(&outer, &lane);
    for (key, n) in [(2, 100), (1, 6_000_000)] {
        let bad = request(1, 1, 5_000_000)
            .take(1)
            .chain(
                request(key, 1, n)
                    .filter(|frame| std::future::ready(frame.as_ref().unwrap().0 == OPEN)),
            )
            .boxed();
        assert!(outer.upload(&relay, bad).await.is_err());
        assert_eq!(ctl.try_recv().unwrap().0, ADMIT);
        let state = outer.state.lock().unwrap();
        assert!(state.routes.is_empty() && state.ids.is_empty());
        assert!(state.queue.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn duplicate_worker_load_and_completion_cap() {
    let outer = Outer::new(Default::default());
    let lanes = [
        outer.online(0, sender().await, [1; 16]).unwrap(),
        outer.online(1, sender().await, [1; 16]).unwrap(),
    ];
    let (relay, _rx, mut ctl) = connection(&outer);
    assert_eq!(ctl.try_recv().unwrap().0, HELLO);
    for (id, backlog) in [(1, 200000u32), (2, 375001)] {
        for lane in &lanes {
            let load = [backlog, 0, 0].map(u32::to_le_bytes).concat();
            outer.receive(lane, Frame(LOAD, 0, load.into())).unwrap();
        }
        outer.upload(&relay, request(1, id, 100)).await.unwrap();
    }
    assert_eq!(ctl.try_recv().unwrap().0, HELLO);
    let frame = ctl.try_recv().unwrap();
    assert_eq!((frame.0, frame.1), (REFUSED, 2));
    assert!(ctl.try_recv().is_err());
    for lane in &lanes {
        outer
            .receive(lane, Frame::control(LOAD, 0, &[0; 12]))
            .unwrap();
    }
    let now = Instant::now();
    let mut state = outer.state.lock().unwrap();
    let settings = state.settings;
    assert_eq!(
        state.full(2, 100_000_000, settings, now, now + Duration::from_secs(90)),
        Some(Refusal::Deadline)
    );
    assert!(
        state
            .full(
                2,
                100_000_000,
                settings,
                now,
                now + Duration::from_secs(119)
            )
            .is_none()
    );
}

#[tokio::test(start_paused = true)]
async fn cancel_aborts_long_upload_and_finishes_only_a_bounded_tail() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, mut data, _ctl) = connection(&outer);
    let next = || {
        let mut buf = vec![];
        outer.state.lock().unwrap().queue.batch(
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
            [true; 2],
            &mut buf,
            [true; 2],
            30,
        );
        let mut frames = Frames::default();
        frames.push(&buf);
        frames.next().unwrap()
    };
    outer
        .upload(&relay, request(1, 1, 50_000_000))
        .await
        .unwrap();
    assert_eq!(next().unwrap().0, OPEN);
    outer.cancel(&relay, 1);
    assert!(outer.state.lock().unwrap().routes.is_empty());
    assert_eq!(data.try_recv().unwrap().0, CLOSE);
    assert_eq!(next().unwrap().0, CANCEL);
    let Frame(END, 1, invalid) = next().unwrap() else {
        panic!()
    };
    assert!(!invalid.is_empty());
    assert!(next().is_none());
    let mut sample = crate::rate::Sample::default();
    outer.sample(&lane, sample);
    for (id, rate, tail) in [(2, RATE, 3_375_000), (3, 125000, 1 << 20)] {
        sample.rate = rate;
        for _ in 0..2 {
            busy_sample(&outer, &lane, &mut sample).await;
        }
        assert_eq!(outer.state.lock().unwrap().rate(RATE), rate);
        outer.upload(&relay, request(1, id, tail)).await.unwrap();
        assert_eq!(next().unwrap().0, OPEN);
        outer.cancel(&relay, id);
        assert_eq!(next().unwrap().0, CANCEL);
        assert!(outer.state.lock().unwrap().routes.contains_key(&id));
        outer
            .receive(&lane, Frame::control(CLOSE, id, &[FAILED]))
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn measured_rate_download_and_inner_pressure_refuse_at_open() {
    let outer = Outer::new(Default::default());
    let active = ready_lane(&outer).await;
    let (relay, mut data, mut control) = connection(&outer);
    assert_eq!(control.recv().await.unwrap().0, HELLO);
    outer.sample(&active, crate::rate::Sample::default());
    outer.upload(&relay, request(0, 1, 230000)).await.unwrap();
    assert_eq!(control.try_recv().unwrap().0, ADMIT);
    let mut sample = crate::rate::Sample {
        rate: RATE / 2,
        ..Default::default()
    };
    for _ in 0..2 {
        busy_sample(&outer, &active, &mut sample).await;
    }
    let start = Instant::now();
    outer
        .upload(&relay, request(0, 2, DIRECT_UPLOAD as u32 + 1))
        .await
        .unwrap();
    assert_eq!(control.try_recv().unwrap().1, 2);
    outer.upload(&relay, request(1, 3, 2000)).await.unwrap();
    assert!(control.try_recv().is_err());
    outer.downloaded(RATE / 2 * 9 / 10);
    outer.upload(&relay, request(2, 4, 1500)).await.unwrap();
    let frame = control.try_recv().unwrap();
    assert_eq!((frame.0, frame.1, frame.2.as_ref()), (REFUSED, 4, &[][..]));
    assert_eq!(start, Instant::now());
    for _ in 0..10 {
        busy_sample(&outer, &active, &mut sample).await;
    }
    for (i, payload) in [[187501u32, 0, 0], [0, 192 << 20, 0], [0, 0, 32]]
        .into_iter()
        .enumerate()
    {
        outer
            .receive(
                &active,
                Frame(LOAD, 0, payload.map(u32::to_le_bytes).concat().into()),
            )
            .unwrap();
        let id = 5 + i as u64;
        outer.upload(&relay, request(2, id, 1500)).await.unwrap();
        assert_eq!(control.try_recv().unwrap().1, id);
    }
    assert_eq!(outer.state.lock().unwrap().routes.len(), 2);
    outer.offline(&active);
    for _ in 0..2 {
        assert_eq!(data.try_recv().unwrap().0, CLOSE);
    }
    assert!(outer.state.lock().unwrap().routes.is_empty());
}
#[tokio::test]
async fn same_local_id_different_relays_and_disk_change() {
    let outer = Outer::new(Default::default());
    let active = outer.online(0, sender().await, [1; 16]).unwrap();
    // Neither a vacant nor an occupied lane can admit another store.
    for lane in [0, 1] {
        assert!(outer.online(lane, sender().await, [2; 16]).is_err());
    }
    let replacement = outer.online(0, sender().await, [1; 16]).unwrap();
    assert!(active.stop.is_cancelled());
    outer.offline(&active);
    assert!(
        outer
            .receive(&active, Frame::control(LOAD, 0, &[0; 12]))
            .is_err()
    );
    let active = replacement;
    outer
        .receive(&active, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
    let (a, mut a_rx, mut a_control) = connection(&outer);
    let (b, mut b_rx, mut b_control) = connection(&outer);
    for s in [&a, &b] {
        outer.upload(s, request(1, 7, 0)).await.unwrap();
    }
    outer
        .receive(&active, Frame::control(BASE, 2, b"second"))
        .unwrap();
    outer
        .receive(&active, Frame::control(BASE, 1, b"first"))
        .unwrap();
    let left = a_rx.recv().await.unwrap();
    let right = b_rx.recv().await.unwrap();
    assert_eq!((left.1, left.2.as_ref()), (7, b"first".as_slice()));
    assert_eq!((right.1, right.2.as_ref()), (7, b"second".as_slice()));
    outer.offline(&active);
    let lane = outer.online(1, sender().await, [2; 16]).unwrap();
    outer
        .receive(&lane, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
    for rx in [&mut a_control, &mut b_control] {
        for v in [1, 0, 2] {
            let frame = rx.try_recv().unwrap();
            assert_eq!(frame.0, HELLO);
            assert_eq!(frame.2[2..], [v; 16]);
        }
    }
}

#[test]
fn shared_credit_tracks_payload_until_the_last_slice_or_queue_drop() {
    let outer = Outer::new(Default::default());
    let pool = &outer.credit;
    let (first, mut data, hello) = connection(&outer);
    let (second, other, other_hello) = connection(&outer);
    drop((hello, other_hello));
    assert_eq!(pool.used(), 0);
    first.deliver(Frame::control(EVENT, 200, b"abc"));
    let payload = data.try_recv().unwrap().2;
    let tail = payload.clone().slice(1..);
    drop(payload);
    assert_eq!(tail, "bc");
    assert_eq!(pool.used(), 131);
    second.deliver(Frame::control(EVENT, 1, b""));
    assert_eq!(pool.used(), 131 + 128);
    drop(other);
    assert_eq!(pool.used(), 131);
    drop(tail);
    assert_eq!(pool.used(), 0);
}

#[test]
fn limits_reject_invalid_settings_before_service() {
    let tiny = OuterLimits {
        memory_bytes: (256 << 20) - 1,
        ..Default::default()
    };
    assert!(tiny.validate().is_err());
    assert!(toml::from_str::<OuterLimits>("memory_bytes = 402653184").is_err());
    for line in [
        "rate_bytes_per_second = 124999",
        "rate_bytes_per_second = 1250000001",
        "max_wait_ms = 1001",
        "large_share_percent = 0",
        "large_share_percent = 100",
        "cancel_ms = 120001",
    ] {
        assert!(
            toml::from_str::<OuterLimits>(line)
                .unwrap()
                .validate()
                .is_err(),
            "{line}"
        );
    }
    let defaults = toml::from_str::<OuterLimits>("").unwrap();
    defaults.validate().unwrap();
    assert_eq!(defaults.memory_bytes, 768 << 20);
    let small = OuterLimits {
        memory_bytes: 384 << 20,
        ..defaults
    };
    small.validate().unwrap();
    let outer = Outer::new(small);
    let report = outer.report_status();
    for (name, mib) in [
        ("connections", 224),
        ("wan", 32),
        ("parsers", 32),
        ("packed", 32),
        ("relay_queue", 32),
        ("opens", 16),
    ] {
        assert_eq!(
            report.status["budgets"][name]["limit_bytes"],
            mib << 20,
            "{name}"
        );
    }
    assert_eq!(outer.memory.control, 2 << 20);
    assert_eq!(outer.memory.packed - outer.packed.used(), 32 << 20);
    assert_eq!(outer.memory.parsers - outer.parsers.used(), 32 << 20);
}

#[tokio::test(start_paused = true)]
async fn parser_waits_before_poll_and_open_refusal_keeps_control_alive() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, _rx, mut ctl) = connection(&outer);
    assert_eq!(ctl.try_recv().unwrap().0, HELLO);
    let held = outer.parsers.wait(outer.memory.parsers).await;
    let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = polls.clone();
    let stream = request(1, 1, 0)
        .inspect(move |_| {
            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .boxed();
    let upload = outer.upload(&relay, stream);
    tokio::pin!(upload);
    assert!(futures_util::poll!(&mut upload).is_pending());
    assert_eq!(polls.load(std::sync::atomic::Ordering::Relaxed), 0);
    let open = outer
        .opens
        .take(outer.memory.opens, outer.memory.opens - (16 + 256) + 1)
        .unwrap();
    let _queue = outer
        .credit
        .take(
            outer.memory.queue,
            outer.memory.queue - outer.memory.control,
        )
        .unwrap();
    drop(held);
    upload.await.unwrap();
    assert_eq!(ctl.try_recv().unwrap().0, REFUSED);
    assert_eq!(
        outer.memory.parsers - outer.parsers.used(),
        outer.memory.parsers
    );
    assert!(outer.state.lock().unwrap().routes.is_empty());
    drop(open);
    outer.upload(&relay, request(1, 2, 100)).await.unwrap();
    assert_eq!(outer.opens.used(), 272);
    let report = outer.report_status();
    assert_eq!(report.status["budgets"]["parsers"]["used_bytes"], 256 << 10);
    assert_eq!(report.status["budgets"]["wan"]["limit_bytes"], 64 << 20);
    assert_eq!(report.status["budgets"]["packed"]["used_bytes"], 0);
    assert_eq!(report.status["budgets"]["packed"]["limit_bytes"], 64 << 20);
    assert!(outer.memory.parsers - outer.parsers.used() < outer.memory.parsers);
    tokio::time::advance(crate::MAX_UPLOAD_TIME).await;
    outer.report();
    assert_eq!(ctl.try_recv().unwrap().0, REFUSED);
    assert_eq!(ctl.try_recv().unwrap().0, HELLO);
    assert_eq!(outer.opens.used(), 0);
    assert_eq!(
        outer.memory.parsers - outer.parsers.used(),
        outer.memory.parsers
    );
    assert!(!relay.stop.is_cancelled());
    relay.deliver(Frame::control(EVENT, 3, b"x"));
    assert!(relay.stop.is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn disconnect_during_admit_reclaims_parser_without_request_bytes() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, _rx, mut ctl) = connection(&outer);
    assert_eq!(ctl.try_recv().unwrap().0, HELLO);
    let upload = outer.upload(
        &relay,
        request(1, 1, 100000)
            .take(1)
            .chain(stream::pending())
            .boxed(),
    );
    tokio::pin!(upload);
    assert!(futures_util::poll!(&mut upload).is_pending());
    assert_eq!(ctl.try_recv().unwrap().0, ADMIT);
    assert_eq!(outer.opens.used(), MAX_FRAME + 17 + 256);
    outer.offline(&lane);
    assert!(futures_util::poll!(&mut upload).is_ready());
    assert_eq!(outer.opens.used(), 0);
    assert_eq!(
        outer.memory.parsers - outer.parsers.used(),
        outer.memory.parsers
    );
}
