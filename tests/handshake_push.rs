//! An unauthenticated WAN peer (tunnel mode) answers the outer's POST with
//! PUSH_PROMISE frames and never with HEADERS (T-468 review B3). Alone in its
//! binary, so the process RSS is the outer's.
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

// Read the client preface and frames until the POST's HEADERS on stream 1.
async fn post_headers(s: &mut TcpStream) -> bool {
    let mut preface = [0; 24];
    if s.read_exact(&mut preface).await.is_err() {
        return false;
    }
    loop {
        let mut head = [0; 9];
        if s.read_exact(&mut head).await.is_err() {
            return false;
        }
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        let mut payload = vec![0; len];
        if s.read_exact(&mut payload).await.is_err() {
            return false;
        }
        if head[3] == 1 && head[5..9] == [0, 0, 0, 1] {
            return true;
        }
    }
}

// 16 peers each promise 200,000 pushed streams on stream 1: 58 MiB on the
// wire, which grew the outer by 1.7 GiB while h2 accepted push.
#[tokio::test(flavor = "multi_thread")]
async fn push_promises_before_hello_pin_little_memory() {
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
    for _ in 0..16 {
        tokio::spawn(async move {
            let mut s = TcpStream::connect(wan_address).await.unwrap();
            s.write_all(&frame(4, 0, 0, &[])).await.unwrap();
            s.write_all(&frame(4, 1, 0, &[])).await.unwrap();
            if !post_headers(&mut s).await {
                return;
            }
            let mut batch = Vec::new();
            for i in 0..200_000u32 {
                let mut p = (2 * (i + 1)).to_be_bytes().to_vec();
                // :method GET, :scheme http, :path /, :authority a
                p.extend_from_slice(&[0x82, 0x86, 0x84, 0x01, 0x01, b'a']);
                batch.extend_from_slice(&frame(5, 4, 1, &p));
                if batch.len() > 60_000 {
                    if s.write_all(&batch).await.is_err() {
                        return;
                    }
                    batch.clear();
                }
            }
            let _ = s.write_all(&batch).await;
        });
    }
    let mut peak = 0;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        peak = peak.max(rss_mib());
    }
    assert!(
        peak - before < 64,
        "RSS grew {} MiB under PUSH_PROMISE floods",
        peak - before
    );
}
