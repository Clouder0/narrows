//! Protocol rejection and timing tests without role routing.
use super::*;
use crate::test_support::Within;
use http_body_util::BodyExt;

// Every HELLO path goes through hello(): relay and inner at outer, outer at
// relay and inner. A v1 peer or any other fingerprint gets the format error.
#[tokio::test(start_paused = true)]
async fn another_format_is_refused_at_hello_before_the_first_body() {
    for (role, volume) in [(OUTER, false), (OUTER, true), (RELAY, false), (INNER, true)] {
        let tail = |payload: &[u8]| {
            let mut payload = payload.to_vec();
            if volume {
                payload.extend([9; 16]);
            }
            payload
        };
        let mut peers = vec![(tail(&[1, role[8]]), "different narrows wire format")];
        for i in 0..8 {
            let mut other = role.to_vec();
            other[i] ^= 1;
            peers.push((tail(&other), "different narrows wire format"));
        }
        for other in [OUTER, RELAY, INNER].into_iter().filter(|r| *r != role) {
            peers.push((tail(other), "invalid HELLO role or length"));
        }
        peers.push((tail(role)[..role.len() - 1].to_vec(), "invalid HELLO role"));
        for (payload, expected) in peers {
            let mut stream = futures_util::stream::iter([
                Ok(Frame(HELLO, 0, payload.into())),
                Ok(Frame::control(BODY, 1, &[2])),
            ]);
            let error = hello(&mut stream, role, volume).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(error.to_string().contains(expected), "{error}");
            assert_eq!(
                stream
                    .next()
                    .within("the frame after HELLO")
                    .await
                    .unwrap()
                    .unwrap()
                    .0,
                BODY
            );
        }
        for (tag, id) in [(HELLO, 1), (BODY, 0)] {
            let mut stream = futures_util::stream::iter([Ok(Frame(tag, id, tail(role).into()))]);
            let error = hello(&mut stream, role, volume).await.unwrap_err();
            assert_eq!(error.to_string(), "expected HELLO first", "{tag} {id}");
        }
        let mut stream = futures_util::stream::iter([Ok(Frame(HELLO, 0, tail(role).into()))]);
        assert_eq!(
            hello(&mut stream, role, volume).await.unwrap().len(),
            tail(&[]).len()
        );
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
    peer.read_exact(&mut preface)
        .within("peer.read_exact(&mut preface)")
        .await
        .unwrap();
    loop {
        let mut head = [0; 9];
        peer.read_exact(&mut head)
            .within("peer.read_exact(&mut head)")
            .await
            .unwrap();
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        peer.read_exact(&mut vec![0; len])
            .within("peer.read_exact(&mut vec![0; len])")
            .await
            .unwrap();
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
    assert_eq!(frames.next().within("frames.next()").await.unwrap(), READY);
    tx.try_send(Frame::control(EVENT, 1, b"\0\0first")).unwrap();
    assert_eq!(frames.next().within("frames.next()").await.unwrap(), EVENT);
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
    body.frame().within("body.frame()").await.unwrap().unwrap();
    assert_eq!(tx.capacity(), n);
    body.frame().within("body.frame()").await.unwrap().unwrap();
    assert_eq!(tx.capacity(), n + 1);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn compression_waits_before_pack_and_h2_tail_holds_both_credits() {
    let (tx, data) = mpsc::channel(2);
    let (_tx, control) = mpsc::channel(2);
    let pool = crate::budget::Pool::default();
    let packed = crate::budget::WaitingPool::new(1 << 20);
    let taken = packed.wait(1 << 20).within("packed.wait(1 << 20)").await;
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
    tx.try_send(Frame::control(REFUSED, 1, &[])).unwrap();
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
    assert!(packed.used() > 0);
    drop(tail);
    assert_eq!(pool.used(), 0);
    assert_eq!(packed.used(), 0);
}

#[tokio::test]
async fn sockets_send_small_writes_at_once_and_queue_at_most_32_kib_unsent() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    // WAN sockets add BBR where the kernel offers it, on top of the rest.
    let setups: [fn(&TcpStream) -> io::Result<()>; 2] = [socket, wan_socket];
    for setup in setups {
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .within("connect")
            .await
            .unwrap();
        setup(&stream).unwrap();
        let sock = socket2::SockRef::from(&stream);
        assert!(sock.tcp_nodelay().unwrap());
        assert_eq!(sock.tcp_notsent_lowat().unwrap(), 32 * 1024);
    }
}

#[test]
fn private_addresses_and_wan_listen_addresses() {
    let private = [
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.0.1",
        "127.0.0.1",
        "100.64.0.1",
        "100.127.255.255",
        "fd00::1",
        "fe80::1",
        "::1",
        "::ffff:10.0.0.1",
    ];
    let public = [
        "100.128.0.1",
        "100.63.255.255",
        "8.8.8.8",
        "2001:db8::1",
        "::ffff:8.8.8.8",
    ];
    for (ips, expected) in [(&private[..], true), (&public[..], false)] {
        for ip in ips {
            assert_eq!(private_address(ip.parse().unwrap()), expected, "{ip}");
        }
    }
    for (addr, mtls, ok) in [
        ("10.0.0.1:443", false, true),
        ("8.8.8.8:443", false, false),
        ("8.8.8.8:443", true, true),
        ("[fd00::1]:443", false, true),
        ("0.0.0.0:443", true, false),
        ("[::]:443", true, false),
        ("10.0.0.1:0", true, false),
    ] {
        assert_eq!(
            check_wan(addr.parse().unwrap(), mtls).is_ok(),
            ok,
            "{addr} {mtls}"
        );
    }
}
