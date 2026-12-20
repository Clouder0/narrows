//! Protocol rejection and timing tests without role routing.
use super::*;
use http_body_util::BodyExt;

#[tokio::test(start_paused = true)]
async fn any_other_version_refused_before_the_first_body() {
    for (role, volume) in [(OUTER, false), (OUTER, true), (RELAY, false), (INNER, true)] {
        assert_eq!(role[0], 1);
        for version in (0..=u8::MAX).filter(|&v| v != VERSION) {
            let other = [version, role[1]];
            for (sent, expected) in [(role, &other[..]), (&other[..], role)] {
                let mut payload = sent.to_vec();
                if volume {
                    payload.extend([9; 16]);
                }
                let mut stream = futures_util::stream::iter([
                    Ok(Frame(HELLO, 0, payload.into())),
                    Ok(Frame::control(BODY, 1, &[2])),
                ]);
                assert_eq!(
                    hello(&mut stream, expected, volume)
                        .await
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidData
                );
                assert_eq!(stream.next().await.unwrap().unwrap().0, BODY);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn ping_after_one_second_and_three_seconds_without_pong_kills_lane() {
    use tokio::io::AsyncReadExt;
    let (client, mut peer) = tokio::io::duplex(8192);
    let (_tx, mut driver) = h2::client::handshake(client).await.unwrap();
    let ping = driver.ping_pong().unwrap();
    let driver = tokio::spawn(driver);
    let now = Instant::now();
    let beat = tokio::spawn(heartbeat(ping));
    let mut preface = [0; 24];
    peer.read_exact(&mut preface).await.unwrap();
    loop {
        let mut head = [0; 9];
        peer.read_exact(&mut head).await.unwrap();
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        peer.read_exact(&mut vec![0; len]).await.unwrap();
        if head[3] == 6 {
            assert_eq!(len, 8);
            assert_eq!(now.elapsed(), Duration::from_secs(1));
            break;
        }
    }
    assert_eq!(
        beat.await.unwrap().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(now.elapsed(), Duration::from_secs(4));
    driver.abort();
}

#[tokio::test(start_paused = true)]
async fn controls_and_first_data_flush_as_soon_as_ready() {
    let (tx, data) = mpsc::channel(4);
    let (priority, control) = mpsc::channel(4);
    let body = downstream(Downstream { control, data }, Compression::default(), None);
    let mut frames = decode(|| (), Default::default(), body.into_data_stream().boxed())
        .map(|item| item.unwrap().0.0);
    let start = Instant::now();
    priority.try_send(Frame::control(READY, 1, &[])).unwrap();
    assert_eq!(frames.next().await.unwrap(), READY);
    tx.try_send(Frame::control(EVENT, 1, b"\0\0first")).unwrap();
    assert_eq!(frames.next().await.unwrap(), EVENT);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn continuous_ready_data_fills_one_batch_without_reading_ahead() {
    let n = RESPONSE_BATCH / 16;
    let (tx, data) = mpsc::channel(n + 1);
    let (_priority, control) = mpsc::channel(1);
    let mut body = downstream(Downstream { control, data }, Compression::default(), None);
    for _ in 0..=n {
        tx.try_send(Frame::control(EVENT, 1, &[0; 13])).unwrap();
    }
    let start = Instant::now();
    body.frame().await.unwrap().unwrap();
    assert_eq!(tx.capacity(), n);
    body.frame().await.unwrap().unwrap();
    assert_eq!(tx.capacity(), n + 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn compression_waits_before_pack_and_h2_tail_holds_both_credits() {
    let (tx, data) = mpsc::channel(2);
    let (_tx, control) = mpsc::channel(2);
    let pool = crate::relay::Pool::default();
    let packed = Arc::new(tokio::sync::Semaphore::new(1 << 20));
    let taken = packed.try_acquire_many(1 << 20).unwrap();
    let relay = RelayOutput {
        connection: Arc::new(pool.take(1, 1).unwrap()),
        packed: packed.clone(),
    };
    let mut body = send_batches(
        Downstream { control, data },
        Compression::for_relay(),
        None,
        Some(relay),
    );
    tx.try_send(Frame::full(1)).unwrap();
    assert!(futures_util::poll!(body.frame()).is_pending());
    assert_eq!(tx.capacity(), 2);
    drop(taken);
    let tail = body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap()
        .slice(..1);
    drop(body);
    assert_eq!(pool.used(), 1);
    assert!(packed.available_permits() < 1 << 20);
    drop(tail);
    assert_eq!(pool.used(), 0);
    assert_eq!(packed.available_permits(), 1 << 20);
}
