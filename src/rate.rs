//! Query one live TCP tuple through Linux SOCK_DIAG. This exposes the
//! same tcp_bbr_info and tcp_info as TCP_CC_INFO and TCP_INFO without
//! raw pointer casts or polling a subprocess.
use crate::{ensure, invalid};
use bytes::Buf;
use rustix::net::{
    self, AddressFamily, RecvFlags, SendFlags, SocketFlags, SocketType, netlink, recv, sendto,
};
use std::{io, net::SocketAddr, time::Duration};
use tokio::time::Instant;

// The smallest supported ORIGIN_MBPS is one. Use this floor ONCE on
// the shared link, before applying the 90% pacing allowance.
pub const MIN_RATE: usize = 125_000;
const MAX_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default, Copy, Clone, Debug)]
pub struct Sample {
    pub rate: usize,
    pub acked: u64,
    pub queue_us: u32,
    pub limited: bool,
    pub busy_us: u64,
}

#[derive(Default)]
pub struct Estimate {
    last: Option<(Instant, Sample)>,
    previous: Option<usize>,
    measured: usize,
}

impl Estimate {
    pub fn rate(&self) -> usize {
        self.measured
    }

    pub fn observe(&mut self, now: Instant, sample: Sample, cap: usize) {
        let Some((at, last)) = self.last.replace((now, sample)) else {
            return;
        };
        let elapsed = now.duration_since(at);
        let micros = elapsed.as_micros();
        let bytes = sample.acked.saturating_sub(last.acked);
        let busy = sample.busy_us.saturating_sub(last.busy_us);
        // A long RTT can survive many idle ticks. During those ticks the
        // ACK delta measures demand (even just h2 PINGs), not bandwidth.
        // Count only fresh intervals busy for at least the pacing share.
        if sample.rate == 0 || bytes == 0 || micros == 0 || elapsed >= MAX_INTERVAL {
            self.previous = None;
            return;
        }
        // Pacing may itself make TCP application-limited for long
        // periods. Hold the last estimate. Allow upward probes when
        // the kernel measures a higher rate without a growing queue.
        if sample.limited || u128::from(busy) * 10 < micros * 9 {
            self.previous = None;
            if self.measured != 0 && sample.queue_us <= 12_000 {
                self.measured = self.measured.max(sample.rate.min(cap));
            }
            return;
        }
        let mut rate = sample.rate.min(cap);
        if sample.queue_us > 12_000 {
            // Limit only this congested flow by its concurrent ACKs. One
            // idle lane must never constrain the other lane's estimate.
            let delivered = u128::from(bytes) * 1_000_000 / micros;
            rate = delivered.min(rate as u128) as usize;
        }
        // Two consecutive busy samples confirm a reduction. This also
        // avoids cutting the rate when ACKs straddle a sample boundary.
        if let Some(previous) = self.previous.replace(rate) {
            self.measured = rate.max(previous);
        } else if self.measured != 0 && rate > self.measured {
            self.measured = rate;
        }
    }
}

pub fn sample(local: SocketAddr, peer: SocketAddr) -> io::Result<Sample> {
    let fd = net::socket_with(
        AddressFamily::NETLINK,
        SocketType::DGRAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        Some(netlink::INET_DIAG),
    )?;
    let mut request = [0u8; 72]; // nlmsghdr + inet_diag_req_v2
    request[..4].copy_from_slice(&72u32.to_ne_bytes());
    request[4..6].copy_from_slice(&20u16.to_ne_bytes()); // SOCK_DIAG_BY_FAMILY
    request[6..8].copy_from_slice(&1u16.to_ne_bytes()); // NLM_F_REQUEST
    request[16] = if local.is_ipv4() { 2 } else { 10 };
    request[17] = 6; // TCP
    request[18] = 6; // INET_DIAG_INFO + INET_DIAG_VEGASINFO (includes BBR)
    request[20..24].fill(255);
    request[24..26].copy_from_slice(&local.port().to_be_bytes());
    request[26..28].copy_from_slice(&peer.port().to_be_bytes());
    for (at, addr) in [(28, local), (44, peer)] {
        match addr {
            SocketAddr::V4(a) => request[at..at + 4].copy_from_slice(&a.ip().octets()),
            SocketAddr::V6(a) => request[at..at + 16].copy_from_slice(&a.ip().octets()),
        }
    }
    request[64..].fill(255); // INET_DIAG_NOCOOKIE
    sendto(
        &fd,
        &request,
        SendFlags::empty(),
        &netlink::SocketAddrNetlink::new(0, 0),
    )?;
    let mut reply = [0; 4096];
    let (_, n) = recv(&fd, &mut reply[..], RecvFlags::empty())?;
    // Skip nlmsghdr and inet_diag_msg, then read aligned attributes.
    ensure(n >= 88 && (&reply[4..]).get_u16_ne() == 20)?;
    let mut attrs = &reply[88..n];
    let mut stats = Sample::default();
    let mut bbr = 0;
    while attrs.len() >= 4 {
        let mut field = attrs;
        let len = field.get_u16_ne() as usize;
        let kind = field.get_u16_ne();
        ensure(len >= 4 && len <= attrs.len())?;
        match kind {
            16 if len >= 12 => {
                let bw = field.get_u32_ne() as u64 | (field.get_u32_ne() as u64) << 32;
                if bw > 0 {
                    bbr = bw as usize;
                }
            }
            2 if len >= 180 => {
                // Linux tcp_info UAPI, through tcpi_busy_time.
                stats.limited = field[7] & 1 != 0;
                let rtt = (&field[68..]).get_u32_ne();
                let min = (&field[148..]).get_u32_ne();
                stats.queue_us = rtt.saturating_sub(min);
                stats.acked = (&field[120..]).get_u64_ne();
                stats.rate = (&field[160..]).get_u64_ne() as usize;
                stats.busy_us = (&field[168..]).get_u64_ne();
            }
            _ => {}
        }
        attrs = attrs.get(len.next_multiple_of(4)..).ok_or_else(invalid)?;
    }
    if bbr > 0 {
        stats.rate = bbr;
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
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
}
