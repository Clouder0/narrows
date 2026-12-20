//! Memory of a full handshake pool (T-468 review n1, T-470). Alone in its
//! binary, so the process RSS is the outer's.
pub mod support;
use std::{net::SocketAddr, time::Duration};
use support::listener;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

// Memory one place may hold (PLACE_BYTES in src/outer/handshakes.rs).
const PLACE_BYTES: u64 = 64 << 10;
// What an unauthenticated peer may send (READ_LIMIT).
const READ_LIMIT: usize = 8 << 10;

fn rss() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
    line.split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        * 1024
}

fn gauge(text: &str, name: &str) -> u64 {
    let line = text
        .lines()
        .find(|l| l.starts_with(&format!("{name} ")))
        .unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let n = payload.len();
    let mut f = vec![(n >> 16) as u8, (n >> 8) as u8, n as u8, kind, flags];
    f.extend_from_slice(&stream.to_be_bytes());
    f.extend_from_slice(payload);
    f
}

// A relay connection that sends a 64 KiB ClientHello up to one byte short
// of the read limit, and then waits.
async fn partial_hello(address: SocketAddr) -> Option<TcpStream> {
    let mut s = TcpStream::connect(address).await.ok()?;
    let mut hello = vec![22, 3, 1, 0x40, 0x00, 1, 0x00, 0xff, 0xff, 3, 3];
    hello.resize(READ_LIMIT - 1, 0);
    s.write_all(&hello).await.ok()?;
    Some(s)
}

// A tunnel-mode WAN peer that answers the POST with most of a header block
// under the read limit, without END_HEADERS, and then waits.
async fn partial_headers(address: SocketAddr) -> Option<TcpStream> {
    let mut s = TcpStream::connect(address).await.ok()?;
    // The outer's client preface comes first.
    let mut preface = [0; 24];
    s.read_exact(&mut preface).await.ok()?;
    let mut sent = frame(4, 0, 0, &[]);
    sent.extend(frame(4, 1, 0, &[]));
    // Literal fields with new names and 1 KiB values.
    let mut block = Vec::new();
    for i in 0..15u8 {
        block.extend_from_slice(&[0x00, 0x02, b'x', b'a' + i, 0x7f, 0x81, 0x07]);
        block.resize(block.len() + 1024, b'v');
    }
    block.truncate(READ_LIMIT - 1 - sent.len() - 9);
    sent.extend(frame(1, 0, 1, &block));
    s.write_all(&sent).await.ok()?;
    Some(s)
}

// Fill the pool with WAN peers stuck in a header block, then evict them all
// with relay connections stuck in a ClientHello. Before the read limit a
// place could hold a 64 KiB ClientHello, 90 KiB in all.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_handshake_pool_stays_within_its_reserve() {
    let tls = support::localhost_tls();
    let wan = listener().await;
    let wan_address = wan.local_addr().unwrap();
    let relays = listener().await;
    let relay_address = relays.local_addr().unwrap();
    let config = narrows::OuterConfig::new(
        tls(),
        None,
        Default::default(),
        narrows::Compression::for_relay(),
    )
    .unwrap();
    let service = narrows::OuterService::new(config);
    let serve = service.clone();
    tokio::spawn(async move { serve.serve(relays, wan).await });
    let places = gauge(&service.report().text, "narrows_outer_handshakes_limit");
    let before = rss();
    let mut held = Vec::new();
    for _ in 0..places {
        held.extend(partial_headers(wan_address).await);
    }
    for _ in 0..places {
        held.extend(partial_hello(relay_address).await);
    }
    let (mut peak, mut pending) = (0, 0);
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        peak = peak.max(rss());
        pending = pending.max(gauge(&service.report().text, "narrows_outer_handshakes"));
    }
    let evicted = gauge(
        &service.report().text,
        "narrows_outer_handshakes_evicted_total",
    );
    assert_eq!(
        (pending, evicted),
        (places, places),
        "the pool did not fill"
    );
    // One byte more closes the connection at once, well before the
    // handshake deadline, which is what keeps every place this small.
    let mut over = TcpStream::connect(relay_address).await.unwrap();
    let mut hello = vec![22, 3, 1, 0x40, 0x00, 1, 0x00, 0xff, 0xff, 3, 3];
    hello.resize(READ_LIMIT + 1, 0);
    over.write_all(&hello).await.unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(1), over.read(&mut [0; 64])).await;
    assert!(
        matches!(closed, Ok(Ok(0) | Err(_))),
        "a ClientHello over the read limit was not refused"
    );
    let grew = peak.saturating_sub(before);
    eprintln!("places={places} RSS grew {} KiB", grew >> 10);
    assert!(
        grew <= places * PLACE_BYTES,
        "RSS grew {} KiB with {places} places, over their {} KiB",
        grew >> 10,
        (places * PLACE_BYTES) >> 10
    );
}
