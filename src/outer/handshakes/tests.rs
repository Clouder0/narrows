//! Eviction and timeout of the unauthenticated handshake pool.
use super::*;

#[tokio::test(start_paused = true)]
async fn a_full_pool_evicts_the_oldest_and_keeps_the_newest() {
    let pool = Arc::new(Handshakes::with_capacity(2));
    let never = || std::future::pending::<io::Result<()>>();
    let first = tokio::spawn(pool.enter().run(never()));
    let second = pool.enter();
    tokio::task::yield_now().await;
    let third = tokio::spawn(pool.enter().run(async { Ok(3) }));
    // The third connection evicted the first and runs to completion.
    assert!(first.await.unwrap().is_err());
    assert_eq!(third.await.unwrap().unwrap(), 3);
    assert_eq!(pool.evicted.load(Relaxed), 1);
    assert_eq!(pool.pending(), 1);
    drop(second);
    assert_eq!(pool.pending(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_pending_connection_times_out() {
    let pool = Arc::new(Handshakes::with_capacity(4));
    let start = tokio::time::Instant::now();
    let r = pool
        .enter()
        .run(std::future::pending::<io::Result<()>>())
        .await;
    assert!(r.is_err());
    assert_eq!(start.elapsed(), HANDSHAKE);
    assert_eq!(pool.pending(), 0);
}

#[test]
fn the_pool_is_half_the_open_files_up_to_its_cap() {
    let gib = 1 << 30;
    assert_eq!(capacity(65536, gib), MAX_PENDING);
    assert_eq!(capacity(4096, gib), 2048);
    assert_eq!(capacity(0, gib), 16);
    assert_eq!(reserve(MAX_PENDING), 256 << 20);
    // A quarter of memory_bytes at most: 256 MiB holds 1024 places.
    assert_eq!(capacity(65536, 256 << 20), 1024);
    assert_eq!(capacity(1024, 256 << 20), 512);
    assert_eq!(capacity(65536, 0), 16);
}

// T-470: an unauthenticated peer reads at most READ_LIMIT bytes; once
// lifted, the socket reads without limit.
#[tokio::test]
async fn reads_stop_at_the_limit_until_lifted() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let limit = READ_LIMIT as usize;
    let (mut peer, io) = tokio::io::duplex(4 * limit);
    let (mut io, lift) = capped(io);
    peer.write_all(&vec![7; 3 * limit]).await.unwrap();
    let mut buf = vec![0; 2 * limit];
    let mut read = 0;
    let error = loop {
        match io.read(&mut buf).await {
            Ok(n) => read += n,
            Err(e) => break e,
        }
    };
    assert_eq!(read, limit);
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    lift.lift();
    io.read_exact(&mut buf).await.unwrap();
    assert_eq!(buf, vec![7; 2 * limit]);
}
