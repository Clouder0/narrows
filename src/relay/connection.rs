//! Maintain one mTLS connection and route replies. Per-attempt retries belong to transfer.
use super::{Because, Cause, Connection, Delivery, Route, Shared, StreamMeter};
use crate::reason::Reason;
use crate::{
    Body, ensure, invalid,
    queue::MAX_IN_FLIGHT,
    stream_body,
    transport::{self, PATH, UPLOAD},
    wire::*,
};
use bytes::Bytes;
use futures_util::StreamExt;
use http::Request;
use http_body_util::BodyExt;
use hyper::client::conn::http2::Builder;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rustls::pki_types::ServerName;
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{Instant, timeout},
};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

pub(super) fn control_body(mut rx: mpsc::Receiver<(Bytes, StreamMeter)>) -> Body {
    stream_body(async_stream::try_stream! {
        yield Frame::control(HELLO,0,RELAY).bytes();
        while let Some((bytes,meter))=rx.recv().await{
            let allowed=meter.emit(bytes.len(),false,None);
            drop(meter);
            if allowed {yield bytes}
        }
    })
}

impl Connection {
    pub(super) fn next_id(&self) -> u64 {
        self.next.fetch_add(1, Relaxed)
    }

    pub(super) fn register(
        &self,
        id: u64,
        stream: StreamMeter,
    ) -> io::Result<
        impl std::ops::DerefMut<Target = mpsc::UnboundedReceiver<Result<Delivery, Cause>>> + '_,
    > {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut routes = self.routes.lock().unwrap();
        ensure(!self.stop.is_cancelled(), "relay connection stopped")?;
        routes.insert(
            id,
            Route {
                stream,
                tx,
                credit: Default::default(),
            },
        );
        Ok(scopeguard::guard(rx, move |_| {
            self.routes.lock().unwrap().remove(&id);
        }))
    }

    // The outer answers an upload it refuses before its first frame (it
    // cannot address the stream yet) with one REFUSED in the POST body.
    pub(super) fn post(&self, body: Body) -> io::Result<impl Future<Output = Result<(), Cause>>> {
        let req = Request::post(&self.url)
            .body(body)
            .map_err(|_| invalid("invalid upload POST"))?;
        let ack = self.client.clone().send_request(req);
        Ok(async move {
            let response = ack
                .await
                .map_err(|_| invalid("upload POST failed"))
                .because(Reason::RelayStreamReset)?;
            ensure(response.status() == 200, "upload POST rejected")
                .because(Reason::RelayProtocol)?;
            let body = http_body_util::Limited::new(response.into_body(), 16)
                .collect()
                .await
                .map_err(|_| invalid("upload POST response failed"))
                .because(Reason::RelayStreamReset)?
                .to_bytes();
            if body.is_empty() {
                return Ok(());
            }
            let mut frames = Frames::default();
            frames.push(&body);
            let frames = (frames.next(), frames.next());
            match frames {
                (Ok(Some(Frame(REFUSED, 0, data))), Ok(None)) => {
                    Err(super::transfer::refusal(&data)?)
                }
                _ => Err(Cause {
                    reason: Reason::RelayProtocol,
                    detail: "invalid upload POST response",
                }),
            }
        })
    }

    pub(super) fn cancel(&self, id: u64, meter: &StreamMeter) {
        if self
            .control
            .try_send((Frame::control(CANCEL, id, &[]).bytes(), meter.clone()))
            .is_err()
        {
            self.stop.cancel();
        }
    }
    pub(super) fn receive(
        &self,
        frame: Frame,
        size: usize,
        arrival: Instant,
        shared: &Shared,
        following: crate::deltas::Tail,
    ) {
        let mut routes = self.routes.lock().unwrap();
        let id = frame.1;
        let Some(route) = routes.get(&id) else { return };
        route.stream.received(frame.0, arrival);
        route.stream.meter.download(frame.0, size);
        // Only these replies prove that the upstream request has not
        // committed. Losing READY itself must not invite another attempt.
        let retryable = matches!(frame.0, ADMIT | REFUSED | BASE | MISS);
        let send = || {
            // The decoded frame and tail move from link scratch into the
            // same Delivery in both queues. Include the larger channel slot.
            let n = frame.len() + DELIVERY_OVERHEAD + following.credit;
            let local = route.credit.take(1 << 20, n).ok()?;
            let global = shared
                .budget
                .responses
                .take(route.stream.meter.limits.responses, n)
                .ok()?;
            route
                .tx
                .send(Ok(Delivery {
                    first: frame,
                    following,
                    arrival,
                    _local: local,
                    _global: global,
                }))
                .ok()
        };
        // Name the reason before the route goes, so the attempt does not
        // look like link loss. Before release it is retryable.
        if send().is_none() {
            let reason = if retryable {
                Reason::RelayResponses
            } else {
                Reason::RelayResponsesLate
            };
            let _ = route.tx.send(Err(Cause::new(reason)));
            self.cancel(id, &route.stream);
            routes.remove(&id);
        }
    }
}

impl Shared {
    pub(super) async fn connect(
        &self,
        addr: &str,
        name: ServerName<'static>,
        tls: &TlsConnector,
        backoff: &mut transport::Backoff,
    ) -> io::Result<()> {
        let _link = self
            .budget
            .links
            .take(self.budget.limits.links, self.budget.limits.link)
            .map_err(|_| invalid("relay connection budget exhausted"))?;
        let mut step = transport::Step::Tcp;
        let (conn, mut frames, mut driver) = timeout(transport::CONNECT, async {
            let tcp = TcpStream::connect(addr).await?;
            transport::socket(&tcp)?;
            step = transport::Step::Tls;
            let stream = tls.connect(name, tcp).await?;
            ensure(
                stream.get_ref().1.alpn_protocol() == Some(b"h2"),
                "outer did not negotiate h2",
            )?;
            step = transport::Step::Protocol;
            let (mut client, driver) = Builder::new(TokioExecutor::new())
                .timer(TokioTimer::new())
                .initial_stream_window_size(transport::WINDOW)
                .initial_connection_window_size(transport::WINDOW)
                .max_send_buf_size(32 << 10)
                .max_header_list_size(transport::HEADER_LIST)
                .max_pending_accept_reset_streams(transport::RESET_STREAMS)
                .keep_alive_interval(transport::PING)
                .keep_alive_timeout(transport::DEAD)
                .handshake(TokioIo::new(stream))
                .await
                .map_err(|_| invalid("outer h2 handshake failed"))?;
            let driver = scopeguard::guard(tokio::spawn(driver), |d| d.abort());
            let (control, rx) = mpsc::channel::<(Bytes, StreamMeter)>(MAX_IN_FLIGHT);
            let body = control_body(rx);
            let request = Request::post(format!("https://{addr}{PATH}"))
                .body(body)
                .map_err(|_| invalid("invalid relay control request"))?;
            let response = client
                .send_request(request)
                .await
                .map_err(|_| invalid("relay control POST failed"))?;
            ensure(response.status() == 200, "relay control POST rejected")?;
            let mut frames = transport::decode_with(
                Instant::now,
                self.stats.unknown.clone(),
                response
                    .into_body()
                    .into_data_stream()
                    .map(|r| r.map_err(|_| invalid("relay downlink read failed")))
                    .boxed(),
                ready_events,
            );
            let volume = transport::hello(
                frames.by_ref().map(|r| r.map(|(frame, ..)| frame)),
                OUTER,
                true,
            )
            .await
            .inspect_err(|e| {
                if transport::is_mismatch(e) {
                    step = transport::Step::Version;
                }
            })?;
            self.advertised(&volume);
            let conn = Arc::new(Connection {
                client,
                url: format!("https://{addr}{UPLOAD}"),
                control,
                routes: Mutex::default(),
                stop: CancellationToken::new(),
                next: AtomicU64::new(1),
            });
            Ok::<_, io::Error>((conn, frames, driver))
        })
        .await
        .map_err(io::Error::from)
        .and_then(|v| v)
        .inspect_err(|_| {
            self.stats.connect_errors[step as usize].fetch_add(1, Relaxed);
            narrows_log!(Warn, "connect failed peer=outer step={}", step.as_str());
        })?;
        backoff.reset();
        narrows_log!(Error, "outer connected");
        self.live.send_replace(Some(conn.clone()));
        let _closed = scopeguard::guard((), |_| {
            self.live.send_replace(None);
            self.stats.disconnects.fetch_add(1, Relaxed);
            narrows_log!(Error, "outer disconnected");
            conn.stop.cancel();
            conn.routes.lock().unwrap().clear();
        });
        loop {
            let item = tokio::select! {
                item=frames.next()=>item,
                _=&mut *driver=>None,
                _=conn.stop.cancelled()=>None
            };
            let (frame, size, arrival, following) =
                item.ok_or_else(|| invalid("relay downlink closed"))??;
            if frame.0 == STALL {
                ensure(
                    frame.1 == 0 && frame.2.is_empty(),
                    "invalid STALL stream id or payload",
                )?;
                self.stats.outer_stalls.fetch_add(1, Relaxed);
            } else if frame.0 == HELLO {
                self.advertised(&transport::hello_fields(&frame, OUTER, true)?);
            } else {
                conn.receive(frame, size, arrival, self, following);
            }
        }
    }
}

impl Shared {
    // An all-zero volume withdraws the route. Bind hints only to a live volume.
    fn advertised(&self, volume: &[u8]) {
        let ready = volume != [0; 16];
        if ready {
            self.hints.lock().unwrap().bind(volume.try_into().unwrap());
        }
        self.available.store(ready, Relaxed);
    }
}

const EVENT_OVERHEAD: usize = 128;
const DELIVERY_OVERHEAD: usize = 192;
const _: () = assert!(size_of::<Result<Delivery, Cause>>() <= DELIVERY_OVERHEAD);

// Keep already packed same-stream deltas together through both relay queues.
// Limit each delivery by the original credit for the expanded events.
pub(super) fn ready_events(
    unpack: &mut crate::deltas::Unpack,
    first: Frame,
    wire: usize,
    arrival: Instant,
) -> io::Result<(Frame, usize, Instant, crate::deltas::Tail)> {
    let tail = unpack.following(
        first.1,
        transport::RESPONSE_BATCH.saturating_sub(first.len() + EVENT_OVERHEAD),
        EVENT_OVERHEAD,
    )?;
    Ok((first, wire + tail.wire, arrival, tail))
}

#[cfg(test)]
mod tests;
