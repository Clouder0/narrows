//! Dial one reverse h2 stream and keep it alive. The bridge owns worker selection.
use super::bridge;
use crate::{ensure, invalid, transport::*, wire::*};
use futures_util::StreamExt;
use http::Response;
use http_body_util::BodyExt;
use rustls::pki_types::ServerName;
use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_rustls::TlsConnector;
const RETRY: Duration = Duration::from_millis(100);
const MAX_RETRY: Duration = Duration::from_secs(2);

pub(super) async fn dial(
    addr: SocketAddr,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    config: Compression,
    inner: bridge::Bridge,
    lane: usize,
) {
    let mut delay = RETRY;
    loop {
        narrows_log!("WAN lane={lane} dialing {addr}");
        let result = connect(addr, tls.clone(), config, inner.clone(), lane, &mut delay).await;
        narrows_log!(
            "WAN lane={lane} offline reason={} retry_ms={}",
            result
                .err()
                .map_or_else(|| "closed".into(), |e| e.to_string()),
            delay.as_millis()
        );
        sleep(delay).await;
        delay = (delay * 2).min(MAX_RETRY);
    }
}

// TCP/TLS client, h2 server. Keep the one POST, its heartbeat and its
// binding in the same scope so even a stream-only reset forces a redial.
async fn connect(
    addr: SocketAddr,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    config: Compression,
    inner: bridge::Bridge,
    lane: usize,
    delay: &mut Duration,
) -> io::Result<()> {
    let (mut driver, mut input, mut output) = timeout(DEAD, async {
        let tcp = TcpStream::connect(addr).await?;
        wan_socket(&tcp)?;
        let stream: Box<dyn Transport> = if let Some((tls, name)) = tls {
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
        Ok::<_, io::Error>((driver, parse(incoming(request.into_body())), output))
    })
    .await??;
    let ping = driver
        .ping_pong()
        .ok_or_else(|| invalid("WAN h2 server ping unavailable"))?;
    let (data_tx, control_tx, queues) = bridge::wan_queues();
    let mut body = downstream(queues, config, Some(inner.volume)).into_data_stream();
    let receive = async {
        timeout(DEAD, hello(&mut input, OUTER, false)).await??;
        *delay = RETRY;
        narrows_log!("WAN lane={lane} online");
        inner.lane_routes(data_tx, control_tx).run(input).await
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
                output
                    .send_data(bytes.split_to(n.min(bytes.len())), false)
                    .map_err(|_| invalid("WAN h2 DATA send failed"))?;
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
