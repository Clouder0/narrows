//! Drain and checkpoint timing without a WAN connection.
use super::*;
use crate::inner::bridge::send;
use crate::test_support::Within;
use tokio::net::TcpListener;
#[tokio::test(start_paused = true)]
async fn drain_deadline_aborts_only_unfinished_uploads() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = upstream.local_addr().unwrap();
    let state = Arc::new(Inner::with_store(vec![target], Store::default()));
    state
        .ready
        .store(true, std::sync::atomic::Ordering::Release);
    let (mut receiver, mut data, mut control) = crate::test_support::receiver(state.clone(), 8);
    let (mut client, mut socket) = tokio::io::duplex(4096);
    let (drain, mut draining) = mpsc::channel(1);
    let task = tokio::spawn({
        let state = state.clone();
        async move { dispatch(&mut receiver, &mut socket, &state, drain).await }
    });
    let open = Open {
        target: target.into(),
        ..crate::test_support::open(1, b"abc")
    };
    send(&mut client, Frame(OPEN, 1, open.encode().unwrap()))
        .await
        .unwrap();
    send(&mut client, Frame::control(BODY, 1, b"\0abc"))
        .await
        .unwrap();
    send(&mut client, Frame::control(HELLO, 0, &[]))
        .await
        .unwrap();
    draining.recv().within("draining.recv()").await.unwrap();
    tokio::time::advance(Duration::from_millis(4999)).await;
    assert!(control.try_recv().is_err());
    assert_eq!(state.writes.len(), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    let Frame(tag, id, _) = control.recv().within("control.recv()").await.unwrap();
    assert_eq!((tag, id), (MISS, 1));
    send(&mut client, Frame::control(END, 1, &[]))
        .await
        .unwrap();
    drop(client);
    task.within("task to finish").await.unwrap().unwrap();
    assert!(state.writes.is_empty());
    assert!(state.store.read(1, open.hash).is_none());
    assert!(data.try_recv().is_err() && control.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn maintenance_ticks_without_real_time() {
    let state = Arc::new(Inner::with_store(vec![], Store::default()));
    let (drain, mut draining) = mpsc::channel(1);
    let task = tokio::spawn({
        let state = state.clone();
        async move { maintain(&state, &mut draining).await }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(59)).await;
    assert_eq!(state.store.test_sequence(), 0);
    tokio::time::advance(Duration::from_secs(2)).await;
    crate::test_support::wait_while("the first checkpoint", || {
        assert!(!task.is_finished());
        state.store.test_sequence() == 0
    })
    .await;
    assert_eq!(state.store.test_sequence(), 1);
    drain.send(()).within("drain.send(())").await.unwrap();
    task.within("task to finish").await.unwrap().unwrap();
}
