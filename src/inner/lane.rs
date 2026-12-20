//! Dial one reverse h2 stream and keep it alive. The bridge owns worker selection.
use super::bridge;
use crate::{ensure, invalid, transport::*, wire::*};
use futures_util::StreamExt;
use http::Response;
use http_body_util::BodyExt;

use super::generation::InnerService;
use std::{io, sync::atomic::Ordering::Relaxed, time::Duration};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
const RETRY: Duration = Duration::from_millis(100);
const MAX_RETRY: Duration = Duration::from_secs(2);

pub(super) async fn dial(parent: InnerService, inner: bridge::Bridge, lane: usize) {
    let mut delay = RETRY;
    loop {
        narrows_log!(Debug, "WAN lane={lane} dialing");
        if connect(&parent, inner.clone(), lane, &mut delay)
            .await
            .is_err()
        {
            parent.counters.failures.fetch_add(1, Relaxed);
            narrows_log!(Warn, "WAN lane={lane} connection failed");
        }
        sleep(delay).await;
        delay = (delay * 2).min(MAX_RETRY);
    }
}

// TCP/TLS client, h2 server. Keep the one POST, its heartbeat and its
// binding in the same scope so even a stream-only reset forces a redial.
async fn connect(
    parent: &InnerService,
    inner: bridge::Bridge,
    lane: usize,
    delay: &mut Duration,
) -> io::Result<()> {
    let config = parent.config();
    let addr = config.outer;
    let (mut driver, mut input, mut output) = timeout(DEAD, async {
        let tcp = TcpStream::connect(addr).await?;
        wan_socket(&tcp)?;
        let stream: Box<dyn Transport> = if let Some((tls, name)) = config.tls.clone() {
            let stream = tls.connect(name, tcp).await?;
            ensure(
                stream.get_ref().1.alpn_protocol() == Some(b"h2"),
                "WAN server did not negotiate h2",
            )?;
            Box::new(stream)
        } else {
            Box::new(tcp)
        };
        let mut driver = h2::server::Builder::new()
            .initial_window_size(WINDOW)
            .initial_connection_window_size(WINDOW)
            .max_send_buffer_size(32 * 1024)
            .max_concurrent_streams(1)
            .handshake(stream)
            .await
            .map_err(|_| invalid("WAN h2 server handshake failed"))?;
        let (request, mut respond) = driver
            .accept()
            .await
            .ok_or_else(|| invalid("WAN closed before POST"))?
            .map_err(|_| invalid("WAN h2 accept failed"))?;
        ensure(
            request.uri().path() == PATH && request.method() == http::Method::POST,
            "unexpected WAN method or path",
        )?;
        let response = Response::builder().header(LANE, lane).body(()).unwrap();
        let output = respond
            .send_response(response, false)
            .map_err(|_| invalid("WAN h2 response send failed"))?;
        Ok::<_, io::Error>((
            driver,
            parse(
                parent.counters.unknown.clone(),
                incoming(request.into_body()).inspect({
                    let c = parent.counters.clone();
                    move |v| {
                        if let Ok(bytes) = v {
                            c.received.fetch_add(bytes.len() as u64, Relaxed);
                        }
                    }
                }),
            ),
            output,
        ))
    })
    .await??;
    let ping = driver
        .ping_pong()
        .ok_or_else(|| invalid("WAN h2 server ping unavailable"))?;
    let (data_tx, control_tx, queues) = bridge::wan_queues(config.memory);
    let mut body = downstream(queues, config.compression, Some(inner.volume)).into_data_stream();
    let receive = async {
        timeout(DEAD, hello(&mut input, OUTER, false)).await??;
        *delay = RETRY;
        if lane == 0 {
            narrows_log!("WAN lane=0 online");
        } else {
            narrows_log!("WAN lane=1 online");
        }
        let _offline = scopeguard::guard((), |_| {
            if lane == 0 {
                narrows_log!("WAN lane=0 offline");
            } else {
                narrows_log!("WAN lane=1 offline");
            }
        });
        inner
            .lane_routes(data_tx, control_tx, lane)
            .run(input)
            .await
    };
    let send = async {
        while let Some(bytes) = body.next().await {
            let mut bytes = bytes.map_err(|_| invalid("WAN downlink encoding failed"))?;
            while !bytes.is_empty() {
                output.reserve_capacity(bytes.len());
                let n = std::future::poll_fn(|cx| output.poll_capacity(cx))
                    .await
                    .ok_or_else(|| invalid("WAN h2 send stream closed"))?
                    .map_err(|_| invalid("WAN h2 capacity failed"))?;
                let n = n.min(bytes.len());
                output
                    .send_data(bytes.split_to(n), false)
                    .map_err(|_| invalid("WAN h2 DATA send failed"))?;
                parent.counters.sent.fetch_add(n as u64, Relaxed);
            }
        }
        Ok(())
    };
    tokio::select! {
        _=driver.accept()=>Err(invalid("WAN h2 accept loop ended or extra request")),
        r=heartbeat(ping)=>r,
        r=receive=>r,
        r=send=>r,
    }
}

#[cfg(test)]
mod tests;
