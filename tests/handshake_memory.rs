//! Memory an unauthenticated WAN peer can pin in tunnel mode (T-434 review
//! R1). Alone in its binary, so the process RSS is the outer's.
pub mod support;
use std::time::Duration;
use support::listener;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

fn rss_mib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with("VmRSS:")).unwrap();
    line.split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        / 1024
}

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let n = payload.len();
    let mut f = vec![(n >> 16) as u8, (n >> 8) as u8, n as u8, kind, flags];
    f.extend_from_slice(&stream.to_be_bytes());
    f.extend_from_slice(payload);
    f
}

// The peer plays the h2 server and answers the outer's POST with a 15 MiB
// header value in CONTINUATION frames that never ends. 16 such peers.
#[tokio::test(flavor = "multi_thread")]
async fn an_endless_header_block_before_hello_pins_little_memory() {
    let tls = support::localhost_tls();
    let wan = listener().await;
    let wan_address = wan.local_addr().unwrap();
    let relays = listener().await;
    let config = narrows::OuterConfig::new(
        tls(),
        None,
        Default::default(),
        narrows::Compression::for_relay(),
    )
    .unwrap();
    tokio::spawn(narrows::serve_outer(relays, wan, config));
    let before = rss_mib();
    const MIB: usize = 15;
    for _ in 0..16 {
        tokio::spawn(async move {
            let mut s = TcpStream::connect(wan_address).await.unwrap();
            let mut buf = vec![0; 4096];
            let _ = s.read(&mut buf).await;
            s.write_all(&frame(4, 0, 0, &[])).await.unwrap();
            s.write_all(&frame(4, 1, 0, &[])).await.unwrap();
            // A literal field with the new name "x" and a 15 MiB value.
            let mut v = MIB * 1024 * 1024 - 127;
            let mut block = vec![0x00, 0x01, b'x', 0x7f];
            while v >= 128 {
                block.push((v as u8 & 0x7f) | 0x80);
                v >>= 7;
            }
            block.push(v as u8);
            block.resize(16384, b'a');
            let _ = s.write_all(&frame(1, 0, 1, &block)).await;
            let chunk = vec![b'a'; 16384];
            for _ in 0..MIB * 64 - 1 {
                if s.write_all(&frame(9, 0, 1, &chunk)).await.is_err() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
    }
    let mut peak = 0;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        peak = peak.max(rss_mib());
    }
    // Buffered, the header blocks alone would be 240 MiB.
    assert!(
        peak - before < 64,
        "RSS grew {} MiB under 16 endless header blocks",
        peak - before
    );
}
