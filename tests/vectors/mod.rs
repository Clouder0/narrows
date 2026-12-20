//! Golden v1 DATA payloads. Keep transport framing, TLS and socket addresses
//! outside the capture. Never decode and re-encode a frame before comparing it.
use crate::outer::Active;
use crate::test_support::Within;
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
use tokio::{net::TcpListener, sync::mpsc};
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
        lane.until(HELLO, 0).within("lane.until(HELLO, 0)").await;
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
// A WAN downlink starts with its HELLO frame uncompressed.
async fn capture_down(name: &str, body: Body, hello: bool) -> Vec<Frame> {
    tokio::time::pause();
    let stream = body
        .collect()
        .within("body.collect()")
        .await
        .unwrap()
        .to_bytes();
    tokio::time::resume();
    let raw_hello = if hello {
        Frame::encoded_len(0, INNER.len() + 16)
    } else {
        0
    };
    let compressed = stream.slice(raw_hello..);
    let mut raw = stream[..raw_hello].to_vec();
    let start = raw.len();
    raw.resize(start + 8192, 0);
    let step = Decoder::new()
        .unwrap()
        .run_on_buffers(&compressed, &mut raw[start..])
        .unwrap();
    assert_eq!(step.bytes_read, compressed.len());
    golden(name, &raw[..start + step.bytes_written]);
    golden(&format!("{name}-zstd"), &stream);
    let mut out = vec![];
    if hello {
        let mut frames = Frames::uplink(Default::default());
        frames.push(&stream[..raw_hello]);
        out.push(frames.next().unwrap().unwrap());
    }
    let mut frames = decode(
        || (),
        Default::default(),
        futures_util::stream::iter([Ok(compressed)]).boxed(),
    );
    while let Some(item) = frames.next().within("frames.next()").await {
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
    let connection = Arc::new(RelayConnection::new(tx, priority, &outer));
    // A ready worker has reported its LOAD on lane 1 before the relay
    // connects. Lane 0 has not yet, so the first upload, although small,
    // takes lane 1 and both lane vectors carry frames.
    outer
        .receive(&lanes[1].active, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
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
    // Keep lane 0's worker heartbeat live while upload progress alone
    // stalls. Lane 1 goes stale, so every later upload, large or small,
    // falls back to lane 0.
    outer
        .receive(&lanes[0].active, Frame::control(LOAD, 0, &[0; 12]))
        .unwrap();
    outer.report();
    let scheduler = outer.clone();
    let driver = tokio::spawn(async move { scheduler.schedule().await });
    lanes[1]
        .until(END, 1)
        .within("lanes[1].until(END, 1)")
        .await;
    outer.cancel(&connection, 6);
    lanes[1]
        .until(CANCEL, 1)
        .within("lanes[1].until(CANCEL, 1)")
        .await;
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
        let mut frames = capture_down(&format!("inner-outer-{i}"), body, true)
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
    let frames = capture_down("outer-relay", body, false).await;
    assert!(frames.iter().any(|f| f.0 == ADMIT && f.1 == 2));
    let has = |tag, id, payload: &[u8]| {
        frames
            .iter()
            .any(|f| f.0 == tag && f.1 == id && f.2 == payload)
    };
    use crate::reason::Reason;
    assert!(has(7, 1, &[]) && has(7, 3, &peer::base(&capture.first)));
    assert!(has(18, 0, &[]) && has(6, 7, &[]) && has(11, 6, &[Reason::InnerTarget.code()]));
    for (id, reason) in [
        (8, Reason::InnerRecovering),
        (9, Reason::InnerUploads),
        (10, Reason::OuterDownlink),
    ] {
        assert!(has(9, id, &[reason.code()]), "{id}");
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
    let capture = peer::capture().within("the relay-side capture").await;
    route(capture)
        .within_for(Duration::from_secs(30), "the outer and inner routes")
        .await;
    format_vector();
}

// Uncompressed captures of every hop. HELLO carries the fingerprint, so it
// stays out of the digest; the zstd streams add their frame headers.
const WIRE: [&str; 7] = [
    "relay-control",
    "relay-uploads",
    "outer-inner-0",
    "outer-inner-1",
    "inner-outer-0",
    "inner-outer-1",
    "outer-relay",
];
const ZSTD_HEADER: usize = 6; // magic, frame header descriptor, window

fn read_vector(name: &str) -> Vec<u8> {
    let hex = fs::read_to_string(format!("tests/vectors/{name}.hex")).unwrap();
    let hex: Vec<u8> = hex.bytes().filter(|b| *b != b'\n').collect();
    hex.chunks(2)
        .map(|pair| u8::from_str_radix(str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn format_vector() {
    let mut digest = blake3::Hasher::new();
    for name in WIRE {
        let bytes = read_vector(name);
        let mut frames = Frames::default();
        frames.push(&bytes);
        let mut at = 0;
        while let Some((frame, size)) = frames.next_sized().unwrap() {
            if frame.0 != HELLO {
                digest.update(&bytes[at..at + size]);
            }
            at += size;
        }
        assert_eq!(at, bytes.len(), "{name}: trailing bytes");
    }
    // The WAN downlink's zstd stream follows its uncompressed HELLO.
    let hello = Frame::encoded_len(0, INNER.len() + 16);
    for (name, at) in [
        ("inner-outer-0", hello),
        ("inner-outer-1", hello),
        ("outer-relay", 0),
    ] {
        digest.update(&(at as u64).to_le_bytes());
        digest.update(&read_vector(&format!("{name}-zstd"))[at..at + ZSTD_HEADER]);
    }
    digest.update(&checkpoint_bytes());
    let digest = digest.finalize();
    let fingerprint = &digest.as_bytes()[..8];
    golden("format", fingerprint);

    assert_eq!(
        fingerprint, FORMAT,
        "the wire vectors changed the format fingerprint; run `just vectors-update` \
         again so HELLO carries the new one"
    );
}

#[test]
fn checkpoint_vectors() {
    golden("checkpoints", &checkpoint_bytes());
}

fn checkpoint_bytes() -> Vec<u8> {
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
    out
}
