//! Drive pacing and stall detection with simulated TCP samples, independent of probing.
use super::*;
use crate::RATE;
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
    let (mut client, driver) = h2::client::handshake(io).await.unwrap();
    tokio::spawn(driver);
    client
        .send_request(http::Request::post("/narrows/v1").body(()).unwrap(), false)
        .unwrap()
        .1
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
    let connection = Arc::new(RelayConnection::new(tx, priority, outer.credit.clone()));
    outer.register(&connection).unwrap();
    (connection, rx, control)
}
fn request(tenant: i64, id: u64, n: u32) -> BoxStream<'static, io::Result<Frame>> {
    let mut bytes = n.to_be_bytes().to_vec();
    bytes.extend_from_slice(&(if n == 0 { 100u32 } else { 2 }).to_be_bytes());
    bytes.extend_from_slice(&tenant.to_be_bytes());
    let mut frames = vec![];
    if n as usize > DIRECT_UPLOAD {
        let reserve = [
            &(n + 32).to_be_bytes()[..],
            &tenant.to_be_bytes(),
            &120000u32.to_be_bytes(),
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
    let active = outer.online(0, sender().await, [1; 16]).unwrap();
    let (relay, _rx, mut control) = connection(&outer);
    assert_eq!(control.recv().await.unwrap().0, HELLO);
    outer.upload(&relay, request(1, 1, 200_000)).await.unwrap();
    assert_eq!(control.recv().await.unwrap().0, ADMIT);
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
    outer.upload(&relay, request(2, 2, 100)).await.unwrap();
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
        assert_eq!(state.paced(RATE), 112500);
        let now = Instant::now();
        // Even the largest batch must leave time for the next turn.
        state.sent(MAX_FRAME + QUANTUM + 16, RATE);
        assert!(state.pacing.as_ref().unwrap().due - now < Duration::from_secs(1));
        assert_eq!(
            state.full(1, 200000, outer.settings, now, now + Duration::from_secs(2)),
            Some(Refusal::Deadline)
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

#[tokio::test(start_paused = true)]
async fn recovery_wakes_pacing_sleep_and_finishes_admitted_body_before_deadline() {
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
    let (mut client, driver) = h2::client::handshake(io).await.unwrap();
    tokio::spawn(driver);
    let (_response, sender) = client
        .send_request(
            http::Request::post(crate::transport::PATH)
                .body(())
                .unwrap(),
            false,
        )
        .unwrap();
    let outer = Outer::new(Default::default());
    let active = outer.online(0, sender, [1; 16]).unwrap();
    let (relay, _rx, mut ctl) = connection(&outer);
    assert_eq!(ctl.recv().await.unwrap().0, HELLO);
    assert_eq!(rx.recv().await.unwrap().0, HELLO);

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
                data[12..16].copy_from_slice(&1280u32.to_be_bytes());
            } else {
                data[4..8].copy_from_slice(&9u32.to_be_bytes());
            }
            Ok(Frame(tag, id, data.into()))
        })
        .chain(stream::iter(frames.into_iter().map(Ok)))
        .boxed();
    outer.upload(&relay, upload).await.unwrap();
    assert_eq!(ctl.recv().await.unwrap().0, ADMIT);
    busy_sample(&outer, &active, &mut sample).await;
    assert_eq!(outer.state.lock().unwrap().rate(RATE), MIN_RATE);

    let verify = async {
        assert_eq!(rx.recv().await.unwrap().0, OPEN);
        assert_eq!(rx.recv().await.unwrap().0, BODY);
        // At the floor the next frame is 145 ms away. A new healthy
        // sample must shorten that wait without gifting a free frame.
        sample.rate = RATE;
        busy_sample(&outer, &active, &mut sample).await;
        let recovered = Instant::now();
        assert_eq!(rx.recv().await.unwrap().0, BODY);
        assert!(Instant::now() > recovered);
        for _ in 0..6 {
            assert_eq!(rx.recv().await.unwrap().0, BODY);
        }
        assert_eq!(rx.recv().await.unwrap().0, END);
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
    let active = outer.online(0, sender().await, [1; 16]).unwrap();
    let (relay, _rx, mut ctl) = connection(&outer);
    let (other, _data, mut second) = connection(&outer);
    assert_eq!(ctl.recv().await.unwrap().0, HELLO);
    assert_eq!(second.recv().await.unwrap().0, HELLO);
    tokio::time::advance(Duration::from_secs(60)).await;
    outer.report();
    assert!(ctl.try_recv().is_err());
    outer.upload(&relay, request(1, 1, 100)).await.unwrap();
    outer.upload(&relay, request(2, 2, 200000)).await.unwrap();
    assert_eq!(ctl.recv().await.unwrap().0, ADMIT);
    outer.downloaded(RATE);
    outer.upload(&relay, request(3, 3, 100)).await.unwrap();
    assert_eq!(ctl.recv().await.unwrap().0, REFUSED);
    outer.report(); // consume the one-second FULL counters
    tokio::time::advance(Duration::from_secs(10)).await;
    outer.report();
    assert!(ctl.try_recv().is_err());
    tokio::time::advance(Duration::from_millis(1)).await;
    {
        // STALL must bypass exhausted data credit and remain best effort.
        let _held = outer.credit.try_acquire_many(64 << 20).unwrap();
        let mut state = outer.state.lock().unwrap();
        let stall = state.stall(RATE).unwrap();
        assert!(!relay.stop.is_cancelled() && !other.stop.is_cancelled());
        assert_eq!(stall.paced, RATE * 9 / 10);
        assert_eq!(stall.pending, [111, 200011]);
        assert_eq!(stall.full, [0, 1, 0, 0, 0]);
    }
    for _ in 0..3 {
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
    outer.report();
    assert!(ctl.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(2)).await;
    outer.report();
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
    outer.report();
    assert!(ctl.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn pacing_limited_tcp_cannot_expire_a_busy_link_back_to_the_cap() {
    let outer = Outer::new(OuterLimits::default());
    let active = outer.online(0, sender().await, [1; 16]).unwrap();
    let (relay, _rx, mut control) = connection(&outer);
    assert_eq!(control.recv().await.unwrap().0, HELLO);
    outer
        .upload(&relay, request(1, 1, 1_000_000))
        .await
        .unwrap();
    assert_eq!(control.recv().await.unwrap().0, ADMIT);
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
        assert_eq!(state.rate(RATE), 625_000);
        let now = Instant::now();
        assert_eq!(
            state.full(
                2,
                5_000_000,
                outer.settings,
                now,
                now + Duration::from_secs(10)
            ),
            Some(Refusal::Deadline)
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
