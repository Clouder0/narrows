//! Retry timing with a silent WAN peer, independent of the worker.
use super::*;
use std::time::Duration;
use tokio::{net::TcpListener, time::Instant};
#[tokio::test(start_paused = true)]
async fn inner_redials_silent_peer_with_bounded_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = crate::InnerConfig::new(
        listener.local_addr().unwrap(),
        None,
        crate::WorkerConfig::new("store".into(), vec![]),
        Compression::default(),
    )
    .unwrap();
    let parent = InnerService::new(config);
    let bridge = bridge::Bridge::new([1; 16], parent.counters.clone(), parent.config().memory);
    let task = tokio::spawn(dial(parent, bridge, 1));
    let mut peer = listener.accept().await.unwrap();
    for ms in [100, 200, 400, 800, 1600, 2000, 2000] {
        // The peer accepts TCP but never sends an h2 preface.
        let start = Instant::now();
        let next = listener.accept().await.unwrap();
        assert_eq!(start.elapsed(), DEAD + Duration::from_millis(ms));
        drop(peer);
        peer = next;
    }
    task.abort();
}
