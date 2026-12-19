//! Golden v1 DATA payloads. Keep transport framing, TLS and socket addresses
//! outside the capture. Never decode and re-encode a frame before comparing it.
use crate::outer::Active;
use crate::{
    Body, Volume,
    inner::{Inner, Receiver},
    outer::{Outer, OuterLimits, RelayConnection},
    queue::TEST_SMALL_QUEUES,
    transport::*,
    wire::*,
};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use std::fmt::Write as _;
use std::fs;
use std::{io, sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};
use zstd::stream::raw::{Decoder, Operation};

mod diff;
mod peer;
mod worker;

pub(crate) const VOLUME: Volume = *b"0123456789abcdef";

pub(crate) fn golden(name: &str, bytes: &[u8]) {
    let path = format!("tests/vectors/{name}.hex");
    let mut hex = String::new();
    for row in bytes.chunks(32) {
        for b in row {
            write!(hex, "{b:02x}").unwrap();
        }
        hex.push('\n');
    }
    if !TEST_SMALL_QUEUES && std::env::var("NARROWS_UPDATE_VECTORS").as_deref() == Ok("1") {
        fs::write(path, hex).unwrap();
    } else {
        let expected = fs::read_to_string(&path).unwrap();
        if hex != expected {
            panic!("{path}: {}", diff::explain(name, &expected, bytes));
        }
    }
}

struct Lane {
    active: Active,
    body: h2::RecvStream,
    bytes: Vec<u8>,
    frames: Frames,
}

impl Lane {
    async fn connect(outer: &Outer, lane: usize) -> Self {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut server = h2::server::Builder::new()
                .initial_window_size(WINDOW)
                .initial_connection_window_size(WINDOW)
                .handshake::<_, Bytes>(server)
                .await
                .unwrap();
            let (req, mut respond) = server.accept().await.unwrap().unwrap();
            let _response = respond.send_response(Response::new(()), false).unwrap();
            tx.send(req.into_body()).unwrap();
            server.accept().await;
        });
        let (mut client, driver) = h2::client::handshake(client).await.unwrap();
        tokio::spawn(driver);
        let (reply, stream) = client
            .send_request(Request::post(PATH).body(()).unwrap(), false)
            .unwrap();
        let _ = reply.await.unwrap();
        let mut lane = Self {
            active: outer.online(lane, stream, VOLUME).unwrap(),
            body: rx.await.unwrap(),
            bytes: vec![],
            frames: Frames::default(),
        };
        lane.until(HELLO, 0).await;
        lane
    }

    async fn until(&mut self, tag: u8, id: u64) {
        loop {
            while let Some(frame) = self.frames.next().unwrap() {
                assert_eq!(frame.1, id);
                if frame.0 == tag {
                    return;
                }
                assert!(matches!(frame.0, OPEN | BODY));
            }
            let data = self.body.data().await.unwrap().unwrap();
            self.body
                .flow_control()
                .release_capacity(data.len())
                .unwrap();
            self.bytes.extend_from_slice(&data);
            self.frames.push(&data);
        }
    }
}

const SSE: &str = concat!(
    "data: {\"choices\":[{\"delta\":{\"content\":\"one\"}}]}\n\n",
    "data: {\"choices\":[{\"delta\":{\"content\":\"two\"}}]}\n\n",
    "data: {\"choices\":[{\"delta\":{\"content\":\"three\"}}]}\n\n",
    "data: [DONE]\n\n: cut"
);

// Drain a predetermined set of frames. No concurrent producers during a
// flush. Capture the actual zstd stream and its packed EVENT/DELTAS bytes.
async fn capture_down(name: &str, body: Body) -> Vec<Frame> {
    tokio::time::pause();
    let compressed = body.collect().await.unwrap().to_bytes();
    tokio::time::resume();
    let mut raw = vec![0; 8192];
    let step = Decoder::new()
        .unwrap()
        .run_on_buffers(&compressed, &mut raw)
        .unwrap();
    assert_eq!(step.bytes_read, compressed.len());
    golden(name, &raw[..step.bytes_written]);
    golden(&format!("{name}-zstd"), &compressed);
    let mut frames = decode(
        || (),
        Default::default(),
        futures_util::stream::iter([Ok(compressed)]).boxed(),
    );
    let mut out = vec![];
    while let Some(item) = frames.next().await {
        out.push(item.unwrap().0);
    }
    out
}

async fn route(capture: peer::Capture) {
    let outer = Arc::new(Outer::new(OuterLimits::default()));
    let mut lanes = [
        Lane::connect(&outer, 0).await,
        Lane::connect(&outer, 1).await,
    ];
    let (tx, data) = mpsc::channel(64);
    let (priority, control) = mpsc::channel(8);
    let connection = Arc::new(RelayConnection::new(tx, priority, outer.credit.clone()));
    // A ready worker has reported its LOAD before the relay connects.
    for lane in &lanes {
        outer
            .receive(&lane.active, Frame::control(LOAD, 0, &[0; 12]))
            .unwrap();
    }
    outer.register(&connection).unwrap();
    // Real relay ids 6,1..5 become WAN ids 1..6. Then replay the
    // selected COPY with fresh local ids for the error paths.
    let upload = |local: usize| {
        let bytes = &capture.uploads[if local > 6 { 3 } else { local - 1 }];
        parse(
            Default::default(),
            futures_util::stream::iter([Ok(Bytes::copy_from_slice(bytes))]),
        )
        .map(move |item| {
            item.map(|mut f| {
                if local > 6 {
                    f.1 = local as u64;
                }
                f
            })
        })
        .boxed()
    };
    // A stalled queue triggers one alert before scheduling starts.
    tokio::time::pause();
    outer.upload(&connection, upload(6)).await.unwrap();
    tokio::time::advance(Duration::from_secs(11)).await;
    // Keep the worker heartbeat live while upload progress alone stalls.
    for lane in &lanes {
        outer
            .receive(&lane.active, Frame::control(LOAD, 0, &[0; 12]))
            .unwrap();
    }
    outer.report();
    let scheduler = outer.clone();
    let driver = tokio::spawn(async move { scheduler.schedule().await });
    lanes[1].until(END, 1).await;
    outer.cancel(&connection, 6);
    lanes[1].until(CANCEL, 1).await;
    for id in 2..=9 {
        let local = if id <= 6 { id - 1 } else { id };
        outer.upload(&connection, upload(local)).await.unwrap();
        lanes[0]
            .until(if matches!(id, 2 | 4) { OPEN } else { END }, id as u64)
            .await;
    }
    driver.abort();
    outer.downloaded(4_000_000);
    outer.upload(&connection, upload(10)).await.unwrap(); // Direct REFUSED.
    tokio::time::resume();
    for (i, lane) in lanes.into_iter().enumerate() {
        golden(&format!("outer-inner-{i}"), &lane.bytes);
        let body = worker::run(&lane.bytes, &capture).await;
        let mut frames = capture_down(&format!("inner-outer-{i}"), body)
            .await
            .into_iter();
        assert_eq!(frames.next().unwrap().0, HELLO);
        for frame in frames {
            outer.receive(&lane.active, frame).unwrap();
        }
    }
    outer.disconnect(&connection);
    drop(connection);
    let body = downstream(Downstream { data, control }, Compression::for_relay(), None);
    let frames = capture_down("outer-relay", body).await;
    assert!(frames.iter().any(|f| f.0 == ADMIT && f.1 == 2));
    let has = |tag, id, payload: &[u8]| {
        frames
            .iter()
            .any(|f| f.0 == tag && f.1 == id && f.2 == payload)
    };
    assert!(has(7, 1, &[]) && has(7, 3, &peer::base(&capture.first)));
    assert!(has(18, 0, &[]) && has(6, 7, &[]) && has(11, 6, &[2]));
    for id in [8, 9, 10] {
        assert!(has(9, id, &[1]));
    }
    for local in [2, 4, 5] {
        let mut decoder = crate::ir::Decoder::default();
        let mut restored = vec![];
        for frame in &frames {
            if frame.0 == EVENT && frame.1 == local {
                decoder.decode(&frame.2, &mut restored).unwrap();
            }
        }
        assert_eq!(restored, SSE.as_bytes());
    }
}

#[tokio::test]
async fn wire_vectors() {
    let capture = timeout(Duration::from_secs(10), peer::capture())
        .await
        .unwrap();
    timeout(Duration::from_secs(30), route(capture))
        .await
        .unwrap();
}

#[test]
fn checkpoint_vectors() {
    // Pin both sides of each discontinuity, including the repeated stride.
    let mut body = vec![0; 131073];
    blake3::Hasher::new()
        .update(b"checkpoints")
        .finalize_xof()
        .fill(&mut body);
    let mut out = vec![];
    for at in [4096, 16384, 65536, 131072] {
        for size in [at - 1, at, at + 1] {
            let (_, points) = crate::upload::digest_body(&body[..size]);
            assert_eq!(points.len(), crate::dedup::point_count(size));
            out.push(points.len() as u8);
            for point in points.iter() {
                out.extend_from_slice(&point.to_le_bytes());
            }
        }
    }
    golden("checkpoints", &out);
}
