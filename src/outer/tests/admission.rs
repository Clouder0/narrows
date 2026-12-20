//! Check byte accounting and rejection across connections without a live WAN.
use super::super::admission::{checked, wan_bytes};
use super::*;
use crate::test_support::Within;
#[test]
fn charge_the_rewritten_stream_id_on_every_frame() {
    let n = wan_bytes(100, 5, 1, 16384).unwrap();
    assert_eq!(n, 110);
    // A narrower WAN id leaves the bound as it is (uplink.md §8).
    assert_eq!(wan_bytes(n, 5, 16384, 1).unwrap(), 110);
    assert!(wan_bytes(3, 2, 1, 1).is_err());
    // Each frame holds at least a tag, its stream id and a length byte.
    assert_eq!(wan_bytes(6, 2, 1, 1).unwrap(), 6);
    assert!(wan_bytes(5, 2, 1, 1).is_err());
    // A streamed body's bound already allows the widest id.
    assert_eq!(wan_bytes(10, 0, 1, 16384).unwrap(), 10);
}

#[tokio::test]
async fn an_upload_stream_carries_only_its_own_body_frames() {
    let body = Bytes::from(vec![0; MAX_BODY_FRAME]);
    for (frame, ok) in [
        (Frame(BODY, 7, body.clone()), true),
        (Frame::control(END, 7, &[]), true),
        (Frame::control(CANCEL, 7, &[]), true),
        (Frame(BODY, 8, body.clone()), false),
        (Frame::control(OPEN, 7, &[]), false),
        (
            Frame(BODY, 7, Bytes::from(vec![0; MAX_BODY_FRAME + 1])),
            false,
        ),
    ] {
        let tag = frame.0;
        let mut stream = checked(7, stream::iter([Ok(frame)]).boxed());
        let result = stream.next().within("the checked frame").await.unwrap();
        assert_eq!(result.is_ok(), ok, "{tag}");
    }
}

#[tokio::test(start_paused = true)]
async fn full_is_counted_once_per_cause_including_worker_refusals() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (relay, _rx, mut control) = connection(&outer);
    assert_eq!(control.try_recv().unwrap().0, HELLO);
    let refused = |control: &mut mpsc::Receiver<Queued>, id| {
        let Frame(tag, local, data) = control.try_recv().unwrap().frame;
        assert_eq!((tag, local), (REFUSED, id));
        Reason::from_code(data[0]).unwrap()
    };
    // The inner names its refusal and the outer forwards it unchanged.
    for (id, reason) in [(1, Reason::InnerReaders), (2, Reason::InnerRecovering)] {
        outer
            .upload(&relay, request(1, id, 100))
            .within("an upload the inner refuses")
            .await
            .unwrap();
        outer
            .receive(&lane, Frame(CLOSE, id, vec![reason.code()].into()))
            .unwrap();
        assert_eq!(refused(&mut control, id), reason);
    }
    outer
        .upload(&relay, request(1, 3, 140_000_000))
        .await
        .unwrap();
    assert_eq!(refused(&mut control, 3), Reason::OuterDeadlineAdmit);
    // Each queued upload of the same tenant sends at most one frame
    // before a new one: its own reservations fill the 100 ms backlog.
    let turn = Frame::encoded_len(4, MAX_FRAME);
    let limit = RATE * 9 / 10 / 10;
    let fits = limit / turn;
    let mut reserved = vec![];
    for id in 4..5 + fits as u64 {
        let only_reserve = request(1, id, 500_000).take(1).chain(stream::pending());
        let mut upload = Box::pin(outer.upload(&relay, only_reserve.boxed()));
        assert!(futures_util::poll!(&mut upload).is_pending());
        reserved.push(upload);
        let reply = control.try_recv().unwrap();
        assert_eq!((reply.0, reply.1), (ADMIT, id));
    }
    outer
        .upload(&relay, request(1, 5 + fits as u64, 500_000))
        .await
        .unwrap();
    assert_eq!(
        refused(&mut control, 5 + fits as u64),
        Reason::OuterLargeBacklog
    );
    outer.downloaded(RATE);
    outer
        .upload(&relay, request(2, 99, 100))
        .within("outer.upload(&relay, request(2, 99, 100))")
        .await
        .unwrap();
    assert_eq!(refused(&mut control, 99), Reason::OuterDownlink);
    let counted = |state: &State| {
        state
            .failures
            .of(&[crate::reason::Hop::Outer, crate::reason::Hop::Inner])
            .filter(|(_, n)| *n != 0)
            .collect::<Vec<_>>()
    };
    let causes = [
        Reason::OuterLargeBacklog,
        Reason::OuterDeadlineAdmit,
        Reason::OuterDownlink,
        Reason::InnerRecovering,
        Reason::InnerReaders,
    ];
    let mut expected: Vec<_> = causes.iter().map(|&r| (r, 1)).collect();
    expected.sort_by_key(|(r, _)| *r as u8);
    assert_eq!(counted(&outer.state.lock().unwrap()), expected);
    // Totals since start: a report does not reset them.
    outer.report();
    assert_eq!(counted(&outer.state.lock().unwrap()), expected);
    let text = outer.report_status().text;
    assert!(
        text.contains(
            "narrows_outer_failures_total{outcome=\"full\",reason=\"inner_readers\"} 1\n"
        ),
        "{text}"
    );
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
        &0u64.to_le_bytes(),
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
        // Admitted large bytes must drain at the guaranteed share by the
        // deadline: 116 MB fits alone, not after the 5 MB reservation.
        let budget = (RATE * 9 / 10 * 30 / 100) as u64 * 119;
        assert!(116_000_032 < budget && 5_000_032 + 116_000_032 > budget);
        outer
            .upload(&relay, request(1, 2, 116_000_000))
            .await
            .unwrap();
        let reply = ctl.try_recv().unwrap();
        assert_eq!(
            (reply.0, reply.2.as_ref()),
            (REFUSED, &[Reason::OuterDeadlineAdmit.code()][..])
        );
        outer.cancel(&relay, 1);
        assert!(outer.state.lock().unwrap().routes.is_empty());
    }
    outer
        .upload(&relay, waiting())
        .within_for(
            crate::MAX_UPLOAD_TIME,
            "the stalled upload to reach its deadline",
        )
        .await
        .unwrap();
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
        assert!(
            outer
                .upload(&relay, bad)
                .within("outer.upload(&relay, bad)")
                .await
                .is_err()
        );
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
        outer
            .upload(&relay, request(1, id, 100))
            .within("outer.upload(&relay, request(1, id, 100))")
            .await
            .unwrap();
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
        Some(Reason::OuterDeadlineAdmit)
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
        outer
            .upload(&relay, request(1, id, tail))
            .within("outer.upload(&relay, request(1, id, tail))")
            .await
            .unwrap();
        assert_eq!(next().unwrap().0, OPEN);
        outer.cancel(&relay, id);
        assert_eq!(next().unwrap().0, CANCEL);
        assert!(outer.state.lock().unwrap().routes.contains_key(&id));
        outer
            .receive(&lane, Frame::control(CLOSE, id, &[CANCELLED]))
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn measured_rate_download_and_inner_pressure_refuse_at_open() {
    let outer = Outer::new(Default::default());
    let active = ready_lane(&outer).await;
    let (relay, mut data, mut control) = connection(&outer);
    assert_eq!(
        control.recv().within("control.recv()").await.unwrap().0,
        HELLO
    );
    outer.sample(&active, crate::rate::Sample::default());
    outer
        .upload(&relay, request(0, 1, 230000))
        .within("outer.upload(&relay, request(0, 1, 230000))")
        .await
        .unwrap();
    assert_eq!(control.try_recv().unwrap().0, ADMIT);
    let mut sample = crate::rate::Sample {
        rate: RATE / 2,
        ..Default::default()
    };
    for _ in 0..2 {
        busy_sample(&outer, &active, &mut sample).await;
    }
    let start = Instant::now();
    // 80 MB drains by its deadline at the configured rate's guaranteed
    // share, but not at the measured half rate.
    let share = |rate: usize| (rate * 9 / 10 * 30 / 100) as u64 * 119;
    assert!(share(RATE / 2) < 80_000_032 + 230_032 && 80_000_032 + 230_032 < share(RATE));
    outer
        .upload(&relay, request(0, 2, 80_000_000))
        .await
        .unwrap();
    let frame = control.try_recv().unwrap();
    assert_eq!(
        (frame.0, frame.1, frame.2.as_ref()),
        (REFUSED, 2, &[Reason::OuterDeadlineAdmit.code()][..])
    );
    outer
        .upload(&relay, request(1, 3, 2000))
        .within("outer.upload(&relay, request(1, 3, 2000))")
        .await
        .unwrap();
    assert!(control.try_recv().is_err());
    outer.downloaded(RATE / 2 * 9 / 10);
    outer
        .upload(&relay, request(2, 4, 1500))
        .within("outer.upload(&relay, request(2, 4, 1500))")
        .await
        .unwrap();
    let frame = control.try_recv().unwrap();
    assert_eq!(
        (frame.0, frame.1, frame.2.as_ref()),
        (REFUSED, 4, &[Reason::OuterDownlink.code()][..])
    );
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
        outer
            .upload(&relay, request(2, id, 1500))
            .within("outer.upload(&relay, request(2, id, 1500))")
            .await
            .unwrap();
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
        outer
            .upload(s, request(1, 7, 0))
            .within("outer.upload(s, request(1, 7, 0))")
            .await
            .unwrap();
    }
    outer
        .receive(&active, Frame::control(BASE, 2, b"second"))
        .unwrap();
    outer
        .receive(&active, Frame::control(BASE, 1, b"first"))
        .unwrap();
    let left = a_rx.recv().within("a_rx.recv()").await.unwrap();
    let right = b_rx.recv().within("b_rx.recv()").await.unwrap();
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
            assert_eq!(frame.2[OUTER.len()..], [v; 16]);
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
    let payload = data.try_recv().unwrap().frame.2;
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
    use super::super::limits::{min_memory, transfer};
    // The computed minimum, named in the refusal (T-480).
    let min = min_memory();
    let tiny = OuterLimits {
        memory_bytes: min - (1 << 20),
        ..Default::default()
    };
    let error = tiny.validate().unwrap_err().to_string();
    assert!(error.contains(&format!("at least {min} ")), "{error}");
    assert!(transfer(min) >= crate::budget::OuterMemory::MIN);
    OuterLimits {
        memory_bytes: min,
        ..Default::default()
    }
    .validate()
    .unwrap();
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
    assert_eq!(defaults.memory_bytes, 1 << 30);
    // The pools split what the handshake pool's places leave; the split
    // itself is budget.rs's test.
    let small = OuterLimits {
        memory_bytes: 640 << 20,
        ..defaults
    };
    small.validate().unwrap();
    let outer = Outer::new(small);
    let places = outer.handshakes.capacity;
    assert_eq!(transfer(640 << 20), (640 << 20) - places * (64 << 10));
    assert!(places * (64 << 10) <= 160 << 20);
    let split = crate::budget::OuterMemory::new(transfer(640 << 20));
    let report = outer.report_status();
    for (name, bytes) in [
        ("connections", split.connections),
        ("wan", split.wan),
        ("parsers", split.parsers),
        ("packed", split.packed),
        ("relay_queue", split.queue),
        ("opens", split.opens),
    ] {
        assert_eq!(
            report.status["budgets"][name]["limit_bytes"], bytes,
            "{name}"
        );
    }
    assert_eq!(outer.memory.control, split.control);
    assert_eq!(outer.memory.packed - outer.packed.used(), split.packed);
    assert_eq!(outer.memory.parsers - outer.parsers.used(), split.parsers);
}

#[tokio::test(start_paused = true)]
async fn parser_waits_before_poll_and_open_refusal_keeps_control_alive() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, _rx, mut ctl) = connection(&outer);
    assert_eq!(ctl.try_recv().unwrap().0, HELLO);
    let held = outer
        .parsers
        .wait(outer.memory.parsers)
        .within("outer.parsers.wait(outer.memory.parsers)")
        .await;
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
    upload.within("upload to finish").await.unwrap();
    assert_eq!(ctl.try_recv().unwrap().0, REFUSED);
    assert_eq!(
        outer.memory.parsers - outer.parsers.used(),
        outer.memory.parsers
    );
    assert!(outer.state.lock().unwrap().routes.is_empty());
    drop(open);
    outer
        .upload(&relay, request(1, 2, 100))
        .within("outer.upload(&relay, request(1, 2, 100))")
        .await
        .unwrap();
    assert_eq!(outer.opens.used(), 280);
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

fn first(tag: u8, local: u64, payload: Vec<u8>) -> BoxStream<'static, io::Result<Frame>> {
    stream::iter([Ok(Frame(tag, local, payload.into()))])
        .chain(stream::pending())
        .boxed()
}
fn open(remaining: u32, count: u32) -> Vec<u8> {
    [
        &remaining.to_le_bytes()[..],
        &count.to_le_bytes(),
        &1i64.to_le_bytes(),
        &0u64.to_le_bytes(),
    ]
    .concat()
}
fn reserve(remaining: usize, cancelled: u8) -> Vec<u8> {
    let remaining = remaining as u32;
    [
        &remaining.to_le_bytes()[..],
        &1i64.to_le_bytes(),
        &0u64.to_le_bytes(),
        &120000u32.to_le_bytes(),
        &[cancelled],
    ]
    .concat()
}

// A refused first frame returns at once; an admitted RESERVE then waits
// for its OPEN, so still waiting after a virtual second means admitted.
async fn checked_first(
    outer: &Outer,
    relay: &Arc<RelayConnection>,
    stream: BoxStream<'static, io::Result<Frame>>,
) -> Result<(), String> {
    match tokio::time::timeout(Duration::from_secs(1), outer.upload(relay, stream)).await {
        Ok(Ok(None)) | Err(_) => Ok(()),
        Ok(Ok(Some(reason))) => Err(reason.as_str().into()),
        Ok(Err(e)) => Err(e.to_string()),
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_upload_frame_is_checked_before_admission() {
    let tail = {
        let outer = Outer::new(Default::default());
        let state = outer.state.lock().unwrap();
        state.tail(state.settings)
    };
    assert!(tail > DIRECT_UPLOAD);
    // The OPEN frame the outer forwards: tag, one-byte id and length,
    // tenant and attempt.
    let forwarded = 1 + 1 + 1 + 8 + 8;
    let prefix = "invalid OPEN or RESERVE prefix";
    let size = "invalid RESERVE size or length";
    let large = "large OPEN without RESERVE";
    type Case<'a> = (u8, u64, Vec<u8>, Result<(), &'a str>);
    let cases: Vec<Case> = vec![
        (OPEN, 1, open(100, 2), Ok(())),
        (OPEN, 0, open(100, 2), Err(prefix)),
        (OPEN, 1, open(100, 2)[..23].to_vec(), Err(prefix)),
        (BODY, 1, open(100, 2), Err(prefix)),
        (RESERVE, 1, reserve(DIRECT_UPLOAD + 1, 0), Ok(())),
        (RESERVE, 1, reserve(DIRECT_UPLOAD, 0), Err(size)),
        (
            RESERVE,
            1,
            [reserve(DIRECT_UPLOAD + 1, 0), vec![0]].concat(),
            Err(size),
        ),
        // The direct limit counts the forwarded OPEN and the WAN stream ids.
        // Ten frames from local id 200 would lose one id byte each on the
        // WAN, but the size stays a bound: no credit for narrower ids.
        (OPEN, 1, open((DIRECT_UPLOAD - forwarded) as u32, 2), Ok(())),
        (
            OPEN,
            1,
            open((DIRECT_UPLOAD - forwarded + 1) as u32, 2),
            Err(large),
        ),
        (
            OPEN,
            200,
            open((DIRECT_UPLOAD - forwarded) as u32, 10),
            Ok(()),
        ),
        (
            OPEN,
            200,
            open((DIRECT_UPLOAD - forwarded + 1) as u32, 10),
            Err(large),
        ),
    ];
    for (tag, local, payload, expected) in cases {
        let outer = Outer::new(Default::default());
        let _lane = ready_lane(&outer).await;
        let (relay, _data, _ctl) = connection(&outer);
        let len = payload.len();
        let result = checked_first(&outer, &relay, first(tag, local, payload)).await;
        assert_eq!(
            result,
            expected.map_err(str::to_owned),
            "{tag} {local} {len}"
        );
    }
    // The OPEN after a RESERVE keeps its stream id and full prefix.
    let reserved = DIRECT_UPLOAD + 1;
    for (local, payload, ok) in [
        (1, open(reserved as u32, 2), true),
        (2, open(reserved as u32, 2), false),
        (1, open(reserved as u32, 2)[..15].to_vec(), false),
    ] {
        let outer = Outer::new(Default::default());
        let _lane = ready_lane(&outer).await;
        let (relay, _data, _ctl) = connection(&outer);
        let frames = [
            Ok(Frame(RESERVE, 1, reserve(reserved + 32, 0).into())),
            Ok(Frame(OPEN, local, payload.into())),
        ];
        let stream = stream::iter(frames).chain(stream::pending()).boxed();
        let result = checked_first(&outer, &relay, stream).await;
        let expected = Err("invalid reserved OPEN id or length".to_owned());
        assert_eq!(result, if ok { Ok(()) } else { expected }, "{local}");
    }
    // A cancelled reservation is refused only if its tail cannot finish.
    for (remaining, refused) in [(tail, false), (tail + 1, true)] {
        let outer = Outer::new(Default::default());
        let _lane = ready_lane(&outer).await;
        let (relay, mut data, _ctl) = connection(&outer);
        checked_first(&outer, &relay, first(RESERVE, 1, reserve(remaining, 1)))
            .await
            .unwrap();
        let closed = data.try_recv().is_ok_and(|f| f.0 == CLOSE);
        assert_eq!(closed, refused, "{remaining}");
    }
    // An upload id is unique per relay connection.
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, _data, _ctl) = connection(&outer);
    for expected in [true, false] {
        let result = outer
            .upload(&relay, first(OPEN, 1, open(100, 2)))
            .within("the OPEN")
            .await;
        assert_eq!(result.is_ok(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_base_query_within_the_tail_waits_for_the_inner() {
    let tail = {
        let outer = Outer::new(Default::default());
        let state = outer.state.lock().unwrap();
        state.tail(state.settings)
    };
    for (query, closed) in [(tail, false), (tail + 1, true)] {
        let outer = Outer::new(Default::default());
        let _lane = ready_lane(&outer).await;
        let (relay, mut data, _ctl) = connection(&outer);
        outer
            .upload(&relay, first(OPEN, 1, open(0, query as u32)))
            .within("the BASE query")
            .await
            .unwrap();
        outer.cancel(&relay, 1);
        assert_eq!(
            data.try_recv().is_ok_and(|f| f.0 == CLOSE),
            closed,
            "{query}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn an_upload_post_without_its_first_frame_is_refused_in_its_body() {
    let outer = Outer::new(Default::default());
    let _lane = ready_lane(&outer).await;
    let (relay, _rx, mut control) = connection(&outer);
    assert_eq!(control.try_recv().unwrap().0, HELLO);
    // The relay sends nothing within CONNECT.
    let start = Instant::now();
    let refused = outer
        .upload(&relay, stream::pending().boxed())
        .within_for(crate::transport::CONNECT * 2, "the first-frame deadline")
        .await
        .unwrap();
    assert_eq!(refused, Some(Reason::OuterFirstFrame));
    assert_eq!(start.elapsed(), crate::transport::CONNECT);
    // Or every parser is busy for that long.
    let _parsers = outer.parsers.wait(outer.memory.parsers).await;
    let refused = outer
        .upload(&relay, request(1, 1, 100))
        .within_for(crate::transport::CONNECT * 2, "the parser deadline")
        .await
        .unwrap();
    assert_eq!(refused, Some(Reason::OuterFirstFrame));
    assert!(control.try_recv().is_err(), "nothing on control");
    assert_eq!(
        outer
            .state
            .lock()
            .unwrap()
            .failures
            .get(Reason::OuterFirstFrame),
        2
    );
}
