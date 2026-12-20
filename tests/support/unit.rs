//! Fixtures that need access to crate-private protocol types.
pub(crate) mod delay;
pub(crate) mod server;
mod temp;
pub(crate) use temp::Temp;
mod tls;
pub(crate) use tls::localhost_tls;
mod wait;
pub(crate) use wait::{Lines, Within, wait_while};

use crate::{
    Body, Tls,
    dedup::Base,
    inner::{Inner, Receiver},
    upload::digest_body,
    wire::{Frame, GRANT, Open},
};
use bytes::Bytes;
use std::{net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};

pub(crate) fn open(tenant: i64, body: &[u8]) -> Open {
    let (hash, points) = digest_body(body);
    Open {
        method: http::Method::POST,
        tenant,
        attempt: 0,
        session: None,
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        size: body.len(),
        hash,
        headers: Default::default(),
        base: Base::None,
        points,
    }
}

pub(crate) fn receiver(
    inner: Arc<Inner>,
    capacity: usize,
) -> (Receiver, mpsc::Receiver<Frame>, mpsc::Receiver<Frame>) {
    let (tx, data) = mpsc::channel(capacity);
    let (control, replies) = mpsc::channel(capacity);
    (Receiver::new(inner, tx, control), data, replies)
}

// The next worker reply other than a window GRANT.
pub(crate) async fn reply(replies: &mut mpsc::Receiver<Frame>) -> Frame {
    loop {
        let frame = replies.recv().within("a worker reply").await.unwrap();
        if frame.0 != GRANT {
            return frame;
        }
    }
}

// A handler can only observe the request after the entire body arrived.
pub(crate) async fn upstream(
    capacity: usize,
) -> (SocketAddr, mpsc::Receiver<Bytes>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = listener.local_addr().unwrap();
    let (seen, requests) = mpsc::channel(capacity);
    let server = server::serve(listener, move |request| async move {
        assert_eq!(request.method(), http::Method::POST);
        assert_eq!(request.uri().path(), "/");
        seen.send(request.into_body()).await.unwrap();
        http::Response::new(server::full("ok"))
    });
    (target, requests, server)
}
