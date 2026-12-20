//! A TCP forwarder that delays each direction by half a round-trip time.
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::mpsc,
};

/// Forward every connection to `target` with `rtt` added. Return the
/// address to dial instead of `target`.
pub async fn delayed(target: SocketAddr, rtt: Duration) -> SocketAddr {
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = proxy.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (near, _) = proxy.accept().await.unwrap();
            let Ok(far) = TcpStream::connect(target).await else {
                continue;
            };
            let (near_read, near_write) = near.into_split();
            let (far_read, far_write) = far.into_split();
            tokio::spawn(pipe(near_read, far_write, rtt / 2));
            tokio::spawn(pipe(far_read, near_write, rtt / 2));
        }
    });
    address
}

async fn pipe(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, delay: Duration) {
    let (tx, mut rx) = mpsc::channel::<(tokio::time::Instant, Vec<u8>)>(1024);
    tokio::spawn(async move {
        while let Some((due, bytes)) = rx.recv().await {
            tokio::time::sleep_until(due).await;
            if to.write_all(&bytes).await.is_err() {
                return;
            }
        }
    });
    let mut buf = vec![0; 64 << 10];
    while let Ok(n @ 1..) = from.read(&mut buf).await {
        let due = tokio::time::Instant::now() + delay;
        if tx.send((due, buf[..n].to_vec())).await.is_err() {
            return;
        }
    }
}
