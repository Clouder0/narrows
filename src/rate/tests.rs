//! Test capacity estimates with synthetic samples without querying the kernel.
use super::*;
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
    let (mut peer, _) = listen.accept().await.unwrap();
    client.write_all(&[0; 8192]).await.unwrap();
    peer.read_exact(&mut [0; 8192]).await.unwrap();
    peer.write_all(&[1]).await.unwrap();
    client.read_u8().await.unwrap();
    assert!(sample(client.local_addr().unwrap(), addr).unwrap().rate > 0);
}
