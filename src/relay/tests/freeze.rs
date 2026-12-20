//! Meter actual h2 yields while the control producer is backpressured.
use super::*;

#[tokio::test]
async fn freeze_includes_upload_but_not_queued_cancel_or_later_attempts() {
    let mut peer = Peer::new().await;
    peer.data = "small".repeat(100).into();
    let owner = Arc::new(());
    let (uplink, count) = Uplink::new(owner.clone());
    let task = peer.metered(1, Arc::new(()), Some(uplink));
    let (id, open, frames) = peer.next().await;
    let sent = open_bytes(id, &open) + frames.iter().map(|f| f.len() as u64).sum::<u64>();
    assert!(sent > 0);
    task.abort();
    assert!(
        task.within("task to finish")
            .await
            .unwrap_err()
            .is_cancelled()
    );
    // Keep the actual CANCEL queued. A live owner proves that drop-time
    // aggregation has not run, even after the producer task has stopped.
    wait_while("peer.control.is_empty()", || peer.control.is_empty()).await;
    assert_eq!(count.stop(), sent);
    let slots = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .await
        .unwrap();
    assert_eq!(Arc::strong_count(&owner), 2);
    assert_eq!(peer.relay.stats().traffic().attempts, 0);
    drop(slots);

    let queued = peer.control.len();
    let (uplink, next) = Uplink::new(owner.clone());
    let task = peer.metered(2, Arc::new(()), Some(uplink));
    let (next_id, open, frames) = peer.next().await;
    let second = open_bytes(next_id, &open) + frames.iter().map(|f| f.len() as u64).sum::<u64>();
    assert_eq!(next.bytes(), second);
    task.abort();
    assert!(
        task.within("task to finish")
            .await
            .unwrap_err()
            .is_cancelled()
    );
    wait_while("peer.control.len() == queued", || {
        peer.control.len() == queued
    })
    .await;
    // An ACK racing with cancellation can cause a second CANCEL.
    // End the route and count exactly what the control body yields.
    peer.reply(CLOSE, next_id, vec![CANCELLED]);
    let _slots = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .await
        .unwrap();
    peer.control.close();
    let mut controls = connection::control_body(peer.control).into_data_stream();
    assert_eq!(
        controls
            .next()
            .within("controls.next()")
            .await
            .unwrap()
            .unwrap(),
        Frame::control(HELLO, 0, RELAY).bytes()
    );
    let cancel = Frame::control(CANCEL, next_id, &[]).bytes();
    let mut controls_sent = 0;
    while let Some(bytes) = controls.next().within("controls.next()").await {
        let bytes = bytes.unwrap();
        assert_eq!(bytes, cancel);
        controls_sent += bytes.len() as u64;
    }
    assert!(controls_sent > 0);
    assert_eq!(next.stop(), second + controls_sent);
    assert_eq!(count.stop(), sent);
    assert_eq!(Arc::strong_count(&owner), 1);
    assert_eq!(
        peer.relay.stats().traffic().uplink_bytes(),
        sent + next.bytes()
    );
}

#[tokio::test]
async fn stop_with_reserve_outstanding_closes_without_grant_or_more_bytes() {
    let mut peer = Peer::new().await;
    let owner = Arc::new(Semaphore::new(1));
    let (uplink, count) = Uplink::new(Arc::new(owner.clone().try_acquire_owned().unwrap()));
    let task = peer.metered(3, Arc::new(()), Some(uplink));
    let (ask, open, _) = peer.next().await;
    peer.reply(BASE, ask, Bytes::new());
    let reserve = peer
        .open
        .recv()
        .within("peer.open.recv()")
        .await
        .unwrap()
        .remove(0);
    assert_eq!(reserve.0, RESERVE);
    let sent = open_bytes(ask, &open) + reserve.len() as u64;
    assert_eq!(count.bytes(), sent);
    assert_eq!(count.stop(), sent);
    let stopped = task.within("task to finish").await.unwrap().unwrap_err();
    assert_eq!(
        (stopped.reason(), stopped.outcome()),
        (None, Outcome::Cancelled)
    );
    // Dropping the h2 response future can reset the POST instead of
    // sending EOF. Wait for producer release, not another request.
    let _done = owner.acquire().within("owner.acquire()").await.unwrap();
    assert_eq!(peer.relay.stats().traffic().uplink_bytes(), sent);
    assert_eq!(count.bytes(), sent);
    assert!(peer.conn.routes.lock().unwrap().is_empty());
}
