//! Inner frames into a live lane and relay uploads into admission, with
//! the scheduler running, over in-memory h2.
use super::*;
use futures_util::{StreamExt, stream};

pub(crate) fn receive(data: &[u8]) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let outer = Arc::new(Outer::new(OuterLimits::default()));
        let (io, peer) = tokio::io::duplex(1 << 20);
        tokio::spawn(async move {
            let mut server = h2::server::handshake(peer).await?;
            while let Some(Ok((request, _))) = server.accept().await {
                let mut body = request.into_body();
                tokio::spawn(async move {
                    while let Some(Ok(chunk)) = body.data().await {
                        let _ = body.flow_control().release_capacity(chunk.len());
                    }
                });
            }
            Ok::<_, h2::Error>(())
        });
        let (mut client, driver) = h2::client::handshake(io).await.unwrap();
        tokio::spawn(driver);
        let request = http::Request::post(crate::transport::PATH)
            .body(())
            .unwrap();
        let (_, lane) = client.send_request(request, false).unwrap();
        let active = outer.online(0, lane, [1; 16]).unwrap();
        let (data_tx, mut data_rx) = mpsc::channel(64);
        let (control_tx, mut control_rx) = mpsc::channel(64);
        tokio::spawn(async move { while data_rx.recv().await.is_some() {} });
        tokio::spawn(async move { while control_rx.recv().await.is_some() {} });
        let relay = Arc::new(RelayConnection::new(data_tx, control_tx, &outer));
        let _ = outer.register(&relay);
        let scheduler = outer.clone();
        let scheduler = tokio::spawn(async move { scheduler.schedule().await });
        let mut frames = Frames::uplink(Default::default());
        frames.push(data);
        let mut upload: Vec<io::Result<Frame>> = vec![];
        let flush = |upload: &mut Vec<io::Result<Frame>>| {
            let frames = stream::iter(std::mem::take(upload)).boxed();
            let outer = outer.clone();
            let relay = relay.clone();
            async move {
                // Virtual time: every upload ends by its own deadline.
                let _ =
                    tokio::time::timeout(Duration::from_secs(600), outer.upload(&relay, frames))
                        .await
                        .expect("outer upload hung");
            }
        };
        while let Ok(Some(frame)) = frames.next() {
            match frame.0 {
                // Relay to outer: one upload per OPEN or RESERVE.
                OPEN | RESERVE => {
                    flush(&mut upload).await;
                    upload.push(Ok(frame));
                }
                BODY | END => upload.push(Ok(frame)),
                CANCEL => outer.cancel(&relay, frame.1),
                // Inner to outer.
                _ => {
                    if outer.receive(&active, frame).is_err() {
                        break;
                    }
                }
            }
        }
        flush(&mut upload).await;
        outer.disconnect(&relay);
        outer.offline(&active);
        scheduler.abort();
    });
}
