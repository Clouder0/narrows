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
async fn two_millisecond_timer_and_batch_threshold() {
    let (tx, data) = mpsc::channel(10);
    let (_priority, control) = mpsc::channel(10);
    let mut response = downstream(
        Downstream { control, data },
        Compression::default(),
        Some([0; 16]),
    );
    // HELLO is not a request.
    response.frame().await.unwrap().unwrap();
    let now = Instant::now();
    tx.send(Frame::control(EVENT, 1, b"first")).await.unwrap();
    response.frame().await.unwrap().unwrap();
    assert_eq!(Instant::now() - now, FLUSH);
    let now = Instant::now();
    for _ in 0..4 {
        tx.send(Frame(EVENT, 2, Bytes::from(vec![0; MAX_RECORD])))
            .await
            .unwrap();
    }
    response.frame().await.unwrap().unwrap();
    assert_eq!(Instant::now(), now);
}
