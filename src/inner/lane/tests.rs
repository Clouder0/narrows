//! Retry timing with a silent WAN peer, independent of the worker.
use super::*;
use crate::test_support::Within;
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
    let mut peer = listener.accept().within("listener.accept()").await.unwrap();
    for ms in [100, 200, 400, 800, 1600, 2000, 2000] {
        // The peer accepts TCP but never sends an h2 preface.
        let start = Instant::now();
        let next = listener.accept().within("listener.accept()").await.unwrap();
        assert_eq!(start.elapsed(), DEAD + Duration::from_millis(ms));
        drop(peer);
        peer = next;
    }
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn only_a_post_to_the_lane_path_opens_a_lane() {
    for (method, path) in [("GET", PATH), ("POST", "/other")] {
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
        let outer = async {
            let (tcp, _) = listener.accept().await.unwrap();
            let (mut client, driver) = h2::client::handshake(tcp).await.unwrap();
            tokio::spawn(driver);
            let request = http::Request::builder()
                .method(method)
                .uri(format!("http://outer{path}"))
                .body(())
                .unwrap();
            let _stream = client.send_request(request, false).unwrap();
            std::future::pending::<()>().await
        };
        let mut backoff = Backoff::new();
        let mut step = Some(Step::Tcp);
        let error = async {
            tokio::select! {
                result = connect(&parent, bridge, 0, &mut backoff, &mut step) => result.unwrap_err(),
                _ = outer => unreachable!(),
            }
        }
        .within("the lane to refuse the request")
        .await;
        assert_eq!(
            (error.to_string().as_str(), step),
            ("unexpected WAN method or path", Some(Step::Protocol)),
            "{method} {path}"
        );
    }
}

// R1 for the inner: a lane that reached HELLO starts the next dial at the
// first delay again, not where the failed dials before it left off.
#[tokio::test(start_paused = true)]
async fn a_lane_session_resets_the_redial_backoff() {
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
    let task = tokio::spawn(dial(parent, bridge.clone(), 0));
    // Three refused dials grow the backoff to 400 ms.
    drop(listener.accept().within("the first dial").await.unwrap());
    for ms in [100, 200, 400] {
        let start = Instant::now();
        let (socket, _) = listener.accept().within("a redial").await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(ms));
        if ms != 400 {
            drop(socket);
            continue;
        }
        // Act as the outer: open the lane POST, send HELLO, hang up once
        // the lane is online.
        let (mut client, driver) = h2::client::handshake(socket).await.unwrap();
        let driver = tokio::spawn(driver);
        let request = http::Request::post(format!("http://outer{PATH}"))
            .body(())
            .unwrap();
        let (_response, mut body) = client.send_request(request, false).unwrap();
        body.send_data(Frame::control(HELLO, 0, OUTER).bytes(), false)
            .unwrap();
        crate::test_support::wait_while("the lane to come online", || !bridge.snapshot().lanes[0])
            .await;
        driver.abort();
    }
    let start = Instant::now();
    listener
        .accept()
        .within("the redial after a session")
        .await
        .unwrap();
    assert_eq!(start.elapsed(), Duration::from_millis(100));
    task.abort();
}
