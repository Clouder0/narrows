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
