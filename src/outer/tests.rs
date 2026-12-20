//! Drive pacing and stall detection with simulated TCP samples, independent of probing.
use super::*;
use crate::RATE;
use crate::test_support::Within;
use futures_util::stream;
use futures_util::{StreamExt, stream::BoxStream};

async fn busy_sample(outer: &Outer, lane: &Active, sample: &mut crate::rate::Sample) {
    tokio::time::advance(Duration::from_millis(100)).await;
    sample.busy_us += 100_000;
    sample.acked += (sample.rate / 10) as u64;
    outer.report();
    outer.sample(lane, *sample);
}

async fn sender() -> h2::SendStream<Bytes> {
    let (io, peer) = tokio::io::duplex(1 << 20);
    tokio::spawn(async move {
        let mut server = h2::server::handshake(peer).await.unwrap();
        while let Some(Ok(req)) = server.accept().await {
            drop(req);
        }
    });
    let (mut client, driver) = h2::client::handshake(io)
        .within("handshake(io)")
        .await
        .unwrap();
    tokio::spawn(driver);
    client
        .send_request(http::Request::post("/narrows/v1").body(()).unwrap(), false)
        .unwrap()
        .1
}
async fn ready_lane(outer: &Outer) -> Active {
    let active = outer.online(0, sender().await, [1; 16]).unwrap();
    heartbeat(outer, &active);
    active
}
fn heartbeat(outer: &Outer, active: &Active) {
    outer
        .receive(active, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
}
fn connection(
    outer: &Outer,
) -> (
    Arc<RelayConnection>,
    mpsc::Receiver<Frame>,
    mpsc::Receiver<Frame>,
) {
    let (tx, rx) = mpsc::channel(10);
    let (priority, control) = mpsc::channel(10);
    let connection = Arc::new(RelayConnection::new(tx, priority, outer));
    outer.register(&connection).unwrap();
    (connection, rx, control)
}
fn request(tenant: i64, id: u64, n: u32) -> BoxStream<'static, io::Result<Frame>> {
    let mut bytes = n.to_le_bytes().to_vec();
    bytes.extend_from_slice(&(if n == 0 { 100u32 } else { 2 }).to_le_bytes());
    bytes.extend_from_slice(&tenant.to_le_bytes());
    let mut frames = vec![];
    if n as usize > DIRECT_UPLOAD {
        let reserve = [
            &(n + 32).to_le_bytes()[..],
            &tenant.to_le_bytes(),
            &120000u32.to_le_bytes(),
            &[0],
        ]
        .concat();
        frames.push(Ok(Frame(RESERVE, id, reserve.into())));
    }
    frames.push(Ok(Frame(OPEN, id, bytes.into())));
    stream::iter(frames).chain(stream::pending()).boxed()
}

#[tokio::test(start_paused = true)]
async fn sparse_acks_do_not_freeze_admitted_uploads_or_refuse_the_next_open() {
    let outer = Outer::new(OuterLimits::default());
    let active = ready_lane(&outer).await;
    let (relay, _rx, mut control) = connection(&outer);
    assert_eq!(
        control.recv().within("control.recv()").await.unwrap().0,
        HELLO
    );
    outer
        .upload(&relay, request(1, 1, 200_000))
        .within("outer.upload(&relay, request(1, 1, 200_000))")
        .await
        .unwrap();
    assert_eq!(
        control.recv().within("control.recv()").await.unwrap().0,
        ADMIT
    );
    let sample = crate::rate::Sample {
        rate: RATE,
        ..Default::default()
    };
    outer.sample(&active, sample);
    tokio::time::advance(Duration::from_millis(100)).await;
    // A sparse ACK interval on an application-limited TCP flow.
    outer.sample(
        &active,
        crate::rate::Sample {
            acked: 226,
            limited: true,
            queue_us: 12_001,
            ..sample
        },
    );
    let paced = outer.state.lock().unwrap().paced(RATE);
    let wait = Duration::from_secs_f64(12_336.0 / paced as f64);
    outer.downloaded(1024);
    outer
        .upload(&relay, request(2, 2, 100))
        .within("outer.upload(&relay, request(2, 2, 100))")
        .await
        .unwrap();
    let full = control.try_recv().is_ok_and(|f| f.0 == REFUSED);
    assert!(
        wait < Duration::from_millis(10) && !full,
        "paced={paced} wait={wait:?} full={full}"
    );
    for _ in 0..8 {
        tokio::time::advance(Duration::from_millis(100)).await;
        outer.sample(
            &active,
            crate::rate::Sample {
                acked: 226,
                limited: true,
                queue_us: 12_001,
                ..sample
            },
        );
        assert_eq!(outer.state.lock().unwrap().paced(RATE), RATE * 9 / 10);
    }
}

#[tokio::test(start_paused = true)]
async fn shared_floor_never_multiplies_by_lane_or_exceeds_configured_cap() {
    let outer = Outer::new(Default::default());
    let lanes = [
        outer.online(0, sender().await, [1; 16]).unwrap(),
        outer.online(1, sender().await, [1; 16]).unwrap(),
    ];
    let mut sample = crate::rate::Sample {
        rate: RATE,
        queue_us: 12_001,
        ..Default::default()
    };
    let tick = |s| {
        for lane in &lanes {
            outer.sample(lane, s);
        }
    };
    tick(sample);
    for _ in 0..2 {
        tokio::time::advance(Duration::from_millis(100)).await;
        sample.acked += 113;
        sample.busy_us += 100_000;
        tick(sample);
    }
    {
        let mut state = outer.state.lock().unwrap();
        let settings = state.settings;
        assert_eq!(state.paced(RATE), 112500);
        let now = Instant::now();
        // Even the largest batch must leave time for the next turn.
        state.sent(MAX_FRAME + QUANTUM + 16, RATE);
        assert!(state.pacing.as_ref().unwrap().due - now < Duration::from_secs(1));
        assert_eq!(
            state.full(1, 200000, settings, now, now + Duration::from_secs(2)),
            Some(Reason::OuterDeadlineAdmit)
        );
    }
    // A real lower rate on both flows still constrains the aggregate.
    for _ in 0..2 {
        tokio::time::advance(Duration::from_millis(100)).await;
        sample.acked += 25_000;
        sample.busy_us += 100_000;
        tick(sample);
    }
    {
        let state = outer.state.lock().unwrap();
        assert_eq!(state.paced(RATE), 450000);
        assert_eq!(state.paced(MIN_RATE), 112500);
    }
    // Both lanes expire together after a full second of idleness.
    tokio::time::advance(Duration::from_secs(1)).await;
    outer.report();
    assert_eq!(outer.state.lock().unwrap().paced(RATE), RATE * 9 / 10);
}

async fn receiving_lane(outer: &Outer) -> (Active, mpsc::UnboundedReceiver<Frame>) {
    let (io, peer) = tokio::io::duplex(1 << 20);
    let (tx, mut rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut server = h2::server::Builder::new()
            .initial_window_size(1 << 20)
            .initial_connection_window_size(1 << 20)
            .handshake::<_, Bytes>(peer)
            .await
            .unwrap();
        let (req, _response) = server.accept().await.unwrap().unwrap();
        let mut body = req.into_body();
        let read = async move {
            let mut frames = Frames::default();
            while let Some(item) = body.data().await {
                frames.push(&item.unwrap());
                while let Some(f) = frames.next().unwrap() {
                    tx.send(f).unwrap();
                }
            }
        };
        tokio::select! { _=read=>{}, _=server.accept()=>{} }
    });
    let (mut client, driver) = h2::client::handshake(io)
        .within("handshake(io)")
        .await
        .unwrap();
    tokio::spawn(driver);
    let (_response, sender) = client
        .send_request(
            http::Request::post(crate::transport::PATH)
                .body(())
                .unwrap(),
            false,
        )
        .unwrap();
    let active = outer.online(0, sender, [1; 16]).unwrap();
    heartbeat(outer, &active);
    assert_eq!(rx.recv().within("rx.recv()").await.unwrap().0, HELLO);
    (active, rx)
}

#[tokio::test(start_paused = true)]
async fn lone_small_open_reaches_wan_even_when_body_is_pending() {
    let outer = Outer::new(Default::default());
    let (_lane, mut rx) = receiving_lane(&outer).await;
    let (relay, _data, _ctl) = connection(&outer);
    let start = Instant::now();
    outer
        .upload(&relay, request(1, 1, 100))
        .within("outer.upload(&relay, request(1, 1, 100))")
        .await
        .unwrap();
    tokio::select! {
        _=outer.schedule()=>panic!("scheduler stopped"),
        frame=rx.recv()=>{
            let frame = frame.unwrap();
            assert_eq!(frame.0, OPEN);
            assert_eq!(outer.state.lock().unwrap().uplink, frame.len() as u64);
        }
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn recovery_wakes_pacing_sleep_and_finishes_admitted_body_before_deadline() {
    let outer = Outer::new(Default::default());
    let (active, mut rx) = receiving_lane(&outer).await;
    let (relay, _rx, mut ctl) = connection(&outer);
    assert_eq!(ctl.recv().within("ctl.recv()").await.unwrap().0, HELLO);

    let mut sample = crate::rate::Sample {
        rate: 1000,
        ..Default::default()
    };
    outer.sample(&active, sample);
    busy_sample(&outer, &active, &mut sample).await;
    assert_eq!(outer.state.lock().unwrap().rate(RATE), RATE);
    // Reserve a 128 KiB upload with 280 ms after the 1 s safety margin.
    let deadline = Instant::now() + Duration::from_millis(280);
    let mut frames = (0..8)
        .map(|_| Frame(BODY, 1, vec![0; MAX_BODY_FRAME].into()))
        .collect::<Vec<_>>();
    frames.push(Frame::control(END, 1, &[]));
    let n = frames.iter().map(Frame::len).sum::<usize>() as u32;
    let upload = request(1, 1, n)
        .take(2)
        .map(|r| {
            let Frame(tag, id, bytes) = r.unwrap();
            let mut data = bytes.to_vec();
            if tag == RESERVE {
                data[12..16].copy_from_slice(&1280u32.to_le_bytes());
            } else {
                data[4..8].copy_from_slice(&9u32.to_le_bytes());
            }
            Ok(Frame(tag, id, data.into()))
        })
        .chain(stream::iter(frames.into_iter().map(Ok)))
        .boxed();
    outer
        .upload(&relay, upload)
        .within("outer.upload(&relay, upload)")
        .await
        .unwrap();
    assert_eq!(ctl.recv().within("ctl.recv()").await.unwrap().0, ADMIT);
    busy_sample(&outer, &active, &mut sample).await;
    assert_eq!(outer.state.lock().unwrap().rate(RATE), MIN_RATE);

    let verify = async {
        assert_eq!(rx.recv().within("rx.recv()").await.unwrap().0, OPEN);
        assert_eq!(rx.recv().within("rx.recv()").await.unwrap().0, BODY);
        // At the floor the next frame is 145 ms away. A new healthy
        // sample must shorten that wait without gifting a free frame.
        sample.rate = RATE;
        busy_sample(&outer, &active, &mut sample).await;
        let recovered = Instant::now();
        assert_eq!(rx.recv().within("rx.recv()").await.unwrap().0, BODY);
        assert!(Instant::now() > recovered);
        for _ in 0..6 {
            assert_eq!(rx.recv().within("rx.recv()").await.unwrap().0, BODY);
        }
        assert_eq!(rx.recv().within("rx.recv()").await.unwrap().0, END);
        assert!(Instant::now() < deadline);
    };
    tokio::select! {
        _=outer.schedule()=>panic!("scheduler stopped"),
        result=tokio::time::timeout_at(deadline,verify)=>result.unwrap(),
    }
}

#[tokio::test(start_paused = true)]
async fn one_stall_notification_per_inactive_period_across_both_lane_ticks() {
    let outer = Outer::new(Default::default());
    let active = ready_lane(&outer).await;
    let (relay, _rx, mut ctl) = connection(&outer);
    let (other, _data, mut second) = connection(&outer);
    assert_eq!(ctl.recv().within("ctl.recv()").await.unwrap().0, HELLO);
    assert_eq!(
        second.recv().within("second.recv()").await.unwrap().0,
        HELLO
    );
    tokio::time::advance(Duration::from_secs(60)).await;
    heartbeat(&outer, &active);
    outer.report();
    assert!(ctl.try_recv().is_err());
    outer
        .upload(&relay, request(1, 1, 100))
        .within("outer.upload(&relay, request(1, 1, 100))")
        .await
        .unwrap();
    outer
        .upload(&relay, request(2, 2, 200000))
        .within("outer.upload(&relay, request(2, 2, 200000))")
        .await
        .unwrap();
    assert_eq!(ctl.recv().within("ctl.recv()").await.unwrap().0, ADMIT);
    outer.downloaded(RATE);
    outer
        .upload(&relay, request(3, 3, 100))
        .within("outer.upload(&relay, request(3, 3, 100))")
        .await
        .unwrap();
    assert_eq!(ctl.recv().within("ctl.recv()").await.unwrap().0, REFUSED);
    heartbeat(&outer, &active);
    outer.report(); // consume the one-second FULL counters
    tokio::time::advance(Duration::from_secs(10)).await;
    heartbeat(&outer, &active);
    outer.report();
    assert!(ctl.try_recv().is_err());
    tokio::time::advance(Duration::from_millis(1)).await;
    {
        // STALL must bypass exhausted data credit and remain best effort.
        let _held = outer
            .credit
            .take(outer.memory.queue, outer.memory.queue)
            .unwrap();
        let mut state = outer.state.lock().unwrap();
        let stall = state.stall(RATE).unwrap();
        assert_eq!(state.stalls, 1);
        assert!(!relay.stop.is_cancelled() && !other.stop.is_cancelled());
        assert_eq!(stall.paced, RATE * 9 / 10);
        assert_eq!(stall.pending, [111, 200011]);
        let downlink = Reason::OuterDownlink.refusal().unwrap();
        assert!(
            stall
                .full
                .iter()
                .enumerate()
                .all(|(i, &n)| n == u64::from(i == downlink))
        );
    }
    for _ in 0..3 {
        heartbeat(&outer, &active);
        outer.report();
        tokio::time::advance(Duration::from_secs(11)).await;
    }
    for rx in [&mut ctl, &mut second] {
        let f = rx.try_recv().unwrap();
        assert_eq!(f.bytes(), Frame::control(STALL, 0, &[]).bytes());
        assert!(rx.try_recv().is_err());
    }
    outer.state.lock().unwrap().sent(1024, RATE);
    tokio::time::advance(Duration::from_secs(9)).await;
    heartbeat(&outer, &active);
    outer.report();
    assert!(ctl.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(2)).await;
    heartbeat(&outer, &active);
    outer.report();
    heartbeat(&outer, &active);
    outer.report();
    assert_eq!(ctl.try_recv().unwrap().0, STALL);
    assert!(ctl.try_recv().is_err());
    outer
        .receive(&active, Frame::control(CLOSE, 1, &[FAILED]))
        .unwrap();
    outer
        .receive(&active, Frame::control(CLOSE, 2, &[FAILED]))
        .unwrap();
    outer.disconnect(&other);
    outer.state.lock().unwrap().sent(1024, RATE);
    tokio::time::advance(Duration::from_secs(11)).await;
    heartbeat(&outer, &active);
    outer.report();
    assert!(ctl.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn pacing_limited_tcp_cannot_expire_a_busy_link_back_to_the_cap() {
    let outer = Outer::new(OuterLimits::default());
    let active = ready_lane(&outer).await;
    let (relay, _rx, mut control) = connection(&outer);
    assert_eq!(
        control.recv().within("control.recv()").await.unwrap().0,
        HELLO
    );
    outer
        .upload(&relay, request(1, 1, 1_000_000))
        .await
        .unwrap();
    assert_eq!(
        control.recv().within("control.recv()").await.unwrap().0,
        ADMIT
    );
    let mut sample = crate::rate::Sample {
        rate: 625_000,
        ..Default::default()
    };
    outer.sample(&active, sample);
    for _ in 0..2 {
        busy_sample(&outer, &active, &mut sample).await;
    }
    assert_eq!(outer.state.lock().unwrap().rate(RATE), 625_000);
    // Pacing at 90% can itself make TCP report application-limited
    // samples. The upload is still backlogged and ACKs still advance.
    sample.limited = true;
    for _ in 0..11 {
        busy_sample(&outer, &active, &mut sample).await;
    }
    {
        let mut state = outer.state.lock().unwrap();
        let settings = state.settings;
        assert_eq!(state.rate(RATE), 625_000);
        let now = Instant::now();
        assert_eq!(
            state.full(2, 5_000_000, settings, now, now + Duration::from_secs(10)),
            Some(Reason::OuterDeadlineAdmit)
        );
    }
    outer
        .receive(&active, Frame::control(CLOSE, 1, &[FAILED]))
        .unwrap();
    // A stream of short uploads can also leave both classes empty
    // at every sample. Writes between ticks still count as activity.
    for _ in 0..11 {
        outer.state.lock().unwrap().sent(1024, RATE);
        busy_sample(&outer, &active, &mut sample).await;
    }
    assert_eq!(outer.state.lock().unwrap().rate(RATE), 625_000);
    sample.rate = 750_000;
    busy_sample(&outer, &active, &mut sample).await;
    assert_eq!(outer.state.lock().unwrap().rate(RATE), 750_000);
    for _ in 0..11 {
        busy_sample(&outer, &active, &mut sample).await;
    }
    assert_eq!(outer.state.lock().unwrap().rate(RATE), RATE);
}

mod admission;

#[tokio::test(start_paused = true)]
async fn advertise_only_a_live_writer_and_withdraw_the_last_lane() {
    let outer = Outer::new(Default::default());
    let (relay, _data, mut messages) = connection(&outer);
    let hello = |msg: Frame| {
        assert_eq!(msg.0, HELLO);
        msg.2[OUTER.len()..] != [0; 16]
    };
    assert!(!hello(messages.try_recv().unwrap()));
    let a = outer.online(0, sender().await, [1; 16]).unwrap();
    assert!(!outer.report_status().ready);
    outer
        .receive(&a, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
    assert!(hello(messages.try_recv().unwrap()));
    assert!(outer.report_status().ready);
    let b = outer.online(1, sender().await, [1; 16]).unwrap();
    outer
        .receive(&b, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
    outer.offline(&a);
    assert!(outer.report_status().ready);
    assert!(messages.try_recv().is_err());
    outer
        .receive(&b, Frame::control(LOAD, 0, &[255; 12]))
        .unwrap();
    assert!(!hello(messages.try_recv().unwrap()));
    outer
        .receive(&b, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
    assert!(hello(messages.try_recv().unwrap()));
    tokio::time::advance(crate::transport::DEAD).await;
    outer.report();
    assert!(!outer.report_status().ready);
    assert!(!hello(messages.try_recv().unwrap()));
    outer
        .receive(&b, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
    assert!(hello(messages.try_recv().unwrap()));
    outer.offline(&b);
    assert!(!hello(messages.try_recv().unwrap()));
    assert!(!outer.report_status().ready);
    outer.disconnect(&relay);
}

#[tokio::test(start_paused = true)]
async fn registration_between_load_expiry_and_refresh_receives_recovery() {
    let outer = Outer::new(Default::default());
    let lane = ready_lane(&outer).await;
    let (_a, _data, mut first) = connection(&outer);
    assert_eq!(&first.try_recv().unwrap().2[OUTER.len()..], &[1; 16]);
    tokio::time::advance(crate::transport::DEAD).await;
    let (_b, _more, mut second) = connection(&outer);
    heartbeat(&outer, &lane);
    outer.report();
    for rx in [&mut first, &mut second] {
        for volume in [[0; 16], [1; 16]] {
            let frame = rx.try_recv().unwrap();
            assert_eq!(frame.0, HELLO);
            assert_eq!(frame.2[OUTER.len()..], volume);
        }
        assert!(rx.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn stale_lane_neither_routes_new_uploads_nor_applies_old_pressure() {
    let outer = Outer::new(Default::default());
    let a = ready_lane(&outer).await;
    let b = outer.online(1, sender().await, [1; 16]).unwrap();
    heartbeat(&outer, &b);
    let (relay, mut data, mut control) = connection(&outer);
    assert_eq!(control.try_recv().unwrap().0, HELLO);
    let tenant = (1i64..)
        .find(|n| blake3::hash(&n.to_be_bytes()).as_bytes()[0] & 1 == 0)
        .unwrap();
    outer
        .upload(&relay, request(tenant, 1, 100))
        .within("outer.upload(&relay, request(tenant, 1, 100))")
        .await
        .unwrap();
    let pressure = [RATE as u32, 192 << 20, 32].map(u32::to_le_bytes).concat();
    outer.receive(&a, Frame(LOAD, 0, pressure.into())).unwrap();
    tokio::time::advance(crate::transport::DEAD).await;
    heartbeat(&outer, &b);
    outer
        .upload(&relay, request(tenant, 2, 100))
        .within("outer.upload(&relay, request(tenant, 2, 100))")
        .await
        .unwrap();
    {
        let state = outer.state.lock().unwrap();
        assert_eq!(state.routes[&1].lane, 0);
        assert_eq!(state.routes[&2].lane, 1);
    }
    tokio::time::advance(crate::transport::DEAD).await;
    outer
        .upload(&relay, request(tenant, 3, 100))
        .within("outer.upload(&relay, request(tenant, 3, 100))")
        .await
        .unwrap();
    assert_eq!(data.try_recv().unwrap().1, 3);
    assert!(!outer.report_status().ready);
}

#[tokio::test(start_paused = true)]
async fn pacing_recharges_the_unsent_fraction_and_keeps_at_most_flush_credit() {
    let outer = Outer::new(Default::default());
    let due = |state: &State| state.pacing.as_ref().unwrap().due;
    let paced = {
        let mut state = outer.state.lock().unwrap();
        let paced = state.paced(RATE);
        let now = Instant::now();
        // The first send starts now and takes one second at the paced rate.
        state.sent(paced, RATE);
        assert_eq!(due(&state), now + Duration::from_secs(1));
        // Recovering to twice the rate halves the time left.
        state.pacing.as_mut().unwrap().rate = paced / 2;
        assert!(state.accelerate(RATE));
        assert_eq!(due(&state), now + Duration::from_millis(500));
        assert!(!state.accelerate(RATE));
        paced
    };
    // Long after `due`, a send may use only FLUSH of idle credit.
    tokio::time::advance(Duration::from_secs(10)).await;
    let mut state = outer.state.lock().unwrap();
    state.sent(paced, RATE);
    let now = Instant::now();
    assert_eq!(due(&state), now - crate::FLUSH + Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn lane_frames_are_checked_and_only_close_full_refuses() {
    let outer = Outer::new(Default::default());
    let active = ready_lane(&outer).await;
    let (relay, mut data, mut ctl) = connection(&outer);
    assert_eq!(ctl.recv().within("HELLO").await.unwrap().0, HELLO);
    for (id, len) in [(1, 12), (0, 11)] {
        let load = Frame(LOAD, id, vec![0; len].into());
        assert!(outer.receive(&active, load).is_err(), "{id} {len}");
    }
    // A backlog of a tenth of the rate still admits; one byte more is
    // downlink pressure.
    let rate = RATE as u32;
    for (backlog, refusal) in [
        (rate / 10, None),
        (rate / 10 + 1, Some(Reason::OuterDownlink)),
    ] {
        let load = [backlog.to_le_bytes(), [0; 4], [0; 4]].concat();
        outer.receive(&active, Frame(LOAD, 0, load.into())).unwrap();
        let mut state = outer.state.lock().unwrap();
        let (settings, now) = (state.settings, Instant::now());
        let deadline = now + Duration::from_secs(120);
        assert_eq!(state.full(1, 100, settings, now, deadline), refusal);
    }
    heartbeat(&outer, &active);
    outer
        .upload(&relay, request(1, 1, 100))
        .within("outer.upload(&relay, request(1, 1, 100))")
        .await
        .unwrap();
    // An EVENT whose payload is the FULL code is data, not a refusal.
    outer
        .receive(
            &active,
            Frame(EVENT, 1, vec![Reason::InnerIpc.code()].into()),
        )
        .unwrap();
    let event = data.recv().within("the EVENT").await.unwrap();
    assert_eq!(
        (event.0, event.2.as_ref()),
        (EVENT, &[Reason::InnerIpc.code()][..])
    );
    assert!(ctl.try_recv().is_err());
    // An inner never sends OPEN downstream.
    assert!(
        outer
            .receive(&active, Frame::control(OPEN, 1, &[]))
            .is_err()
    );
    outer.downloaded(1000);
    assert_eq!(outer.state.lock().unwrap().downlink, 1000);
}

#[tokio::test(start_paused = true)]
async fn only_uploads_up_to_the_small_limit_are_timed() {
    let outer = Outer::new(Default::default());
    let (_lane, mut rx) = receiving_lane(&outer).await;
    let (relay, _data, _ctl) = connection(&outer);
    // Admission size: the relay bytes plus the 11-byte forwarded OPEN. An
    // upload of exactly SMALL_UPLOAD is timed (anything larger needs RESERVE
    // while SMALL_UPLOAD equals DIRECT_UPLOAD).
    let small = crate::queue::SMALL_UPLOAD - 11;
    for (id, n, timed) in [(1, small, 1)] {
        // BODY frames of 4 bytes framing each, then a 3-byte END.
        let mut frames = vec![];
        let mut left = n - 3;
        while left > 0 {
            let len = if left <= 16004 { left - 4 } else { 16000 };
            frames.push(Frame(BODY, id, vec![0; len].into()));
            left -= len + 4;
        }
        frames.push(Frame::control(END, id, &[]));
        assert_eq!(frames.iter().map(Frame::len).sum::<usize>(), n);
        let count = frames.len() as u32;
        let open = [
            &(n as u32).to_le_bytes()[..],
            &count.to_le_bytes(),
            &1i64.to_le_bytes(),
        ]
        .concat();
        let upload = stream::iter(
            std::iter::once(Frame(OPEN, id, open.into()))
                .chain(frames)
                .map(Ok),
        )
        .boxed();
        outer
            .upload(&relay, upload)
            .within("outer.upload(&relay, upload)")
            .await
            .unwrap();
        let ended = async { while rx.recv().await.unwrap().0 != END {} };
        tokio::select! {
            _ = outer.schedule() => panic!("scheduler stopped"),
            _ = ended.within("the upload END on the WAN") => {}
        }
        let count = outer
            .timing
            .count
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(count, timed, "{n}");
    }
    // The slowest small upload is reported in seconds.
    outer
        .timing
        .max_us
        .store(1_500_000, std::sync::atomic::Ordering::Relaxed);
    let text = outer.report_status().text;
    assert!(text.contains("small_upload_max_seconds 1.5\n"), "{text}");
}

#[test]
fn refusal_counts_list_only_nonzero_reasons() {
    let mut full = [0; REFUSALS.len()];
    full[Reason::OuterLargeBacklog.refusal().unwrap()] = 2;
    full[Reason::InnerIpc.refusal().unwrap()] = 1;
    assert_eq!(counts(&full), " outer_large_backlog=2 inner_ipc=1");
    assert_eq!(counts(&[0; REFUSALS.len()]), "");
}

#[tokio::test(start_paused = true)]
async fn small_uploads_take_lane_0_and_large_ones_lane_1_or_the_other_when_down() {
    let outer = Outer::new(OuterLimits::default());
    let lanes = [
        outer.online(0, sender().await, [1; 16]).unwrap(),
        outer.online(1, sender().await, [1; 16]).unwrap(),
    ];
    for lane in &lanes {
        heartbeat(&outer, lane);
    }
    let (relay, _rx, _control) = connection(&outer);
    let lane_of = |local| {
        let state = outer.state.lock().unwrap();
        let id = state.ids[&(Arc::as_ptr(&relay) as u64, local)];
        state.routes[&id].lane
    };
    // An OPEN of exactly SMALL_UPLOAD bytes is small; a RESERVE is large.
    // The outer forwards the OPEN with only its tenant field.
    let open = Frame::encoded_len(1, 8);
    for (local, n, lane) in [(1, crate::queue::SMALL_UPLOAD - open, 0), (2, 100_000, 1)] {
        outer
            .upload(&relay, request(1, local, n as u32))
            .within("an admitted upload")
            .await
            .unwrap();
        assert_eq!(lane_of(local), lane, "{n}");
    }
    assert_eq!(
        outer.state.lock().unwrap().queue.pending()[0],
        crate::queue::SMALL_UPLOAD
    );
    // Lane 1 stops reporting LOAD: large uploads fall back to lane 0.
    tokio::time::advance(crate::transport::DEAD).await;
    heartbeat(&outer, &lanes[0]);
    outer
        .upload(&relay, request(1, 3, 100_000))
        .within("an upload on the other lane")
        .await
        .unwrap();
    assert_eq!(lane_of(3), 0);
}
