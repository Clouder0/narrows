//! Test capacity estimates with synthetic samples without querying the kernel.
use super::*;
use crate::test_support::Within;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[tokio::test(start_paused = true)]
async fn idle_or_application_limited_intervals_cannot_confirm_a_low_rate() {
    let mut estimate = Estimate::default();
    let mut sample = Sample {
        rate: MIN_RATE,
        ..Default::default()
    };
    estimate.observe(Instant::now(), sample, crate::RATE);
    for (limited, busy, acked) in [
        (false, 89_999, 2000), // sparse writes below 90% duty
        (true, 100_000, 2000), // application-limited even with a long RTT
        (false, 100_000, 0),   // no new ACK
    ] {
        for _ in 0..3 {
            tokio::time::advance(Duration::from_millis(100)).await;
            sample.limited = limited;
            sample.acked += acked;
            sample.busy_us += busy;
            estimate.observe(Instant::now(), sample, crate::RATE);
            assert_eq!(estimate.rate(), 0);
        }
    }
    // A single low observation between healthy ones cannot cut the rate.
    for rate in [crate::RATE, crate::RATE, MIN_RATE, crate::RATE] {
        tokio::time::advance(Duration::from_millis(100)).await;
        sample.rate = rate;
        sample.acked += (rate / 10) as u64;
        sample.busy_us += 100_000;
        estimate.observe(Instant::now(), sample, crate::RATE);
        assert_ne!(estimate.rate(), MIN_RATE);
    }
    assert_eq!(estimate.rate(), crate::RATE);
}

#[tokio::test]
async fn reads_live_tuple() {
    let listen = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listen.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let (mut peer, _) = listen.accept().within("listen.accept()").await.unwrap();
    client.write_all(&[0; 8192]).await.unwrap();
    peer.read_exact(&mut [0; 8192])
        .within("peer.read_exact(&mut [0; 8192])")
        .await
        .unwrap();
    peer.write_all(&[1]).await.unwrap();
    client.read_u8().within("client.read_u8()").await.unwrap();
    assert!(sample(client.local_addr().unwrap(), addr).unwrap().rate > 0);
}

#[tokio::test]
async fn reads_live_ipv6_tuple() {
    let Ok(listen) = TcpListener::bind("[::1]:0").await else {
        return; // no IPv6 loopback on this host
    };
    let addr = listen.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let (mut peer, _) = listen.accept().within("listen.accept()").await.unwrap();
    client.write_all(&[0; 8192]).await.unwrap();
    peer.read_exact(&mut [0; 8192])
        .within("peer.read_exact")
        .await
        .unwrap();
    assert!(sample(client.local_addr().unwrap(), addr).unwrap().acked > 0);
}

fn reply(attrs: &[&[u8]]) -> Vec<u8> {
    let mut out = vec![0; 88];
    out[4..6].copy_from_slice(&20u16.to_ne_bytes());
    for attr in attrs {
        out.extend_from_slice(attr);
        out.resize(out.len().next_multiple_of(4), 0);
    }
    out
}
fn attr(kind: u16, payload: &[u8]) -> Vec<u8> {
    let len = (4 + payload.len()) as u16;
    [&len.to_ne_bytes()[..], &kind.to_ne_bytes(), payload].concat()
}
fn tcp_info(limited: bool) -> Vec<u8> {
    let mut info = vec![0; 180];
    info[7] = u8::from(limited);
    info[68..72].copy_from_slice(&30_000u32.to_ne_bytes()); // rtt
    info[148..152].copy_from_slice(&10_000u32.to_ne_bytes()); // min rtt
    info[120..128].copy_from_slice(&5u64.to_ne_bytes()); // bytes acked
    info[160..168].copy_from_slice(&7u64.to_ne_bytes()); // delivery rate
    info[168..176].copy_from_slice(&9u64.to_ne_bytes()); // busy time
    info
}

#[test]
fn parses_tcp_info_and_prefers_a_nonzero_bbr_bandwidth() {
    let s = parse(&reply(&[&attr(2, &tcp_info(true))])).unwrap();
    assert_eq!(
        (s.limited, s.queue_us, s.acked, s.rate, s.busy_us),
        (true, 20_000, 5, 7, 9)
    );
    assert!(
        !parse(&reply(&[&attr(2, &tcp_info(false))]))
            .unwrap()
            .limited
    );
    let bbr = |lo: u32, hi: u32| attr(16, &[lo.to_ne_bytes(), hi.to_ne_bytes()].concat());
    let both = reply(&[&bbr(5, 1), &attr(2, &tcp_info(false))]);
    assert_eq!(parse(&both).unwrap().rate, (1 << 32) | 5);
    let zero = reply(&[&bbr(0, 0), &attr(2, &tcp_info(false))]);
    assert_eq!(parse(&zero).unwrap().rate, 7);
    // Short attributes of a known kind are skipped.
    let short = reply(&[&attr(16, &[1; 4]), &attr(2, &[1; 100])]);
    assert_eq!(parse(&short).unwrap().rate, 0);
}

#[test]
fn rejects_malformed_inet_diag_replies() {
    let mut wrong = reply(&[]);
    wrong[4] = 21;
    let long = [&attr(2, &[0; 8])[..2], &[0; 2]].concat(); // kind 0, length 12
    let overrun = [&12u16.to_ne_bytes()[..], &[0; 6]].concat();
    for bad in [
        vec![0; 87],
        wrong,
        reply(&[&[3, 0, 0, 0]]),
        reply(&[&overrun]),
        reply(&[&[&long[..], &[0; 8]].concat()])[..88 + 10].to_vec(),
    ] {
        assert!(parse(&bad).is_err(), "{bad:?}");
    }
}

async fn step(
    e: &mut Estimate,
    s: &mut Sample,
    rate: usize,
    limited: bool,
    queue_us: u32,
    acked: usize,
) -> usize {
    tokio::time::advance(Duration::from_millis(100)).await;
    s.rate = rate;
    s.limited = limited;
    s.queue_us = queue_us;
    s.acked += acked as u64;
    s.busy_us += 100_000;
    e.observe(Instant::now(), *s, crate::RATE);
    e.rate()
}

#[tokio::test(start_paused = true)]
async fn one_busy_sample_raises_two_confirm_a_cut_and_queues_limit_by_acks() {
    const R: usize = 1_000_000;
    let mut e = Estimate::default();
    let mut s = Sample {
        rate: R,
        ..Default::default()
    };
    e.observe(Instant::now(), s, crate::RATE);
    assert_eq!(step(&mut e, &mut s, R, false, 0, R / 10).await, 0);
    assert_eq!(step(&mut e, &mut s, R, false, 0, R / 10).await, R);
    // After an application-limited interval one busy sample may raise...
    step(&mut e, &mut s, R / 2, true, 20_000, R / 20).await;
    assert_eq!(step(&mut e, &mut s, 2 * R, false, 0, R / 5).await, 2 * R);
    // ...but only two consecutive ones may cut.
    step(&mut e, &mut s, R / 2, true, 20_000, R / 20).await;
    assert_eq!(step(&mut e, &mut s, R, false, 0, R / 10).await, 2 * R);
    assert_eq!(step(&mut e, &mut s, R, false, 0, R / 10).await, R);
    // ACKs limit the estimate only above 12 ms of queueing.
    for _ in 0..2 {
        assert_eq!(step(&mut e, &mut s, R, false, 12_000, R / 20).await, R);
    }
    step(&mut e, &mut s, R, false, 12_001, R / 20).await;
    assert_eq!(step(&mut e, &mut s, R, false, 12_001, R / 20).await, R / 2);
}

#[tokio::test(start_paused = true)]
async fn a_stale_interval_restarts_and_ninety_percent_busy_counts_as_busy() {
    const R: usize = 1_000_000;
    let mut e = Estimate::default();
    let mut s = Sample {
        rate: R,
        ..Default::default()
    };
    e.observe(Instant::now(), s, crate::RATE);
    step(&mut e, &mut s, R, false, 0, R / 10).await;
    assert_eq!(step(&mut e, &mut s, R, false, 0, R / 10).await, R);
    // After a one-second gap the sample only starts a new interval.
    tokio::time::advance(Duration::from_secs(1)).await;
    s.rate = 2 * R;
    s.acked += 2 * R as u64;
    s.busy_us += 1_000_000;
    e.observe(Instant::now(), s, crate::RATE);
    assert_eq!(e.rate(), R);
    // Exactly 90 % busy is a busy interval: with a queue above 12 ms the
    // ACKs (here 2R) set the rate; a limited interval would leave R.
    tokio::time::advance(Duration::from_millis(100)).await;
    s.queue_us = 20_000;
    s.acked += 2 * R as u64 / 10;
    s.busy_us += 90_000;
    e.observe(Instant::now(), s, crate::RATE);
    assert_eq!(e.rate(), 2 * R);
}
