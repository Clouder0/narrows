use super::*;
use crate::{dedup::write_parts, test_support::server::bytes};
use bytes::Buf;
use http::Response;
use hyper::service::service_fn;
use std::convert::Infallible;

// Run the real relay upload and downlink demux against a scripted
// peer. Explicit frame barriers let cancellation race BASE and READY.
struct Peer {
    relay: Arc<Relay>,
    conn: Arc<Connection>,
    open: mpsc::Receiver<Vec<Frame>>,
    control: mpsc::Receiver<(Bytes, StreamMeter)>,
    data: Bytes,
}

impl Peer {
    async fn new() -> Self {
        Self::with_pause(None).await
    }
    async fn with_pause(pause: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>) -> Self {
        let (client, server) = tokio::io::duplex(128 << 10);
        let (tx, open) = mpsc::channel(8);
        tokio::spawn(async move {
            let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                let tx = tx.clone();
                let pause = pause.clone();
                async move {
                    let mut stream = carrier::upstream(req.into_body());
                    let mut received = vec![];
                    while let Some(frame) = stream.next().await {
                        let frame = frame.unwrap();
                        if let Some(pause) = &pause
                            && frame.0 == OPEN
                            && frame.2[..4] != [0; 4]
                        {
                            // Hold the real h2 receive window closed until
                            // the test drops this request like Outer::cancel.
                            pause.0.notify_one();
                            pause.1.notified().await;
                            break;
                        }
                        if frame.0 == RESERVE {
                            let _ = tx.send(vec![frame]).await;
                        } else {
                            received.push(frame);
                        }
                    }
                    let _ = tx.send(received).await;
                    Ok::<_, Infallible>(Response::new(Body::default()))
                }
            });
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(server), service)
                .await;
        });
        let (client, driver) = Builder::new(TokioExecutor::new())
            .handshake(TokioIo::new(client))
            .await
            .unwrap();
        tokio::spawn(driver);
        let (cancel, control) = mpsc::channel(8);
        let conn = Arc::new(Connection {
            client,
            url: "https://test/upload".into(),
            control: cancel,
            routes: Default::default(),
            stop: CancellationToken::new(),
            next: AtomicU64::new(1),
        });
        let shared = Arc::new(Shared::new(None, LIMIT, &Budget::for_node(usize::MAX, 1)));
        shared.live.send_replace(Some(conn.clone()));
        let relay = Arc::new(Relay {
            shared,
            _stop: CancellationToken::new().drop_guard(),
        });
        Self {
            relay,
            conn,
            open,
            control,
            data: Bytes::from(format!("[\"{}\"]", "x".repeat(100000))),
        }
    }
    fn attempt(&self, tenant: i64, hold: Arc<dyn Send + Sync>) -> tokio::task::JoinHandle<Reply> {
        let relay = self.relay.clone();
        let attempt = Attempt {
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/v1/chat/completions".parse().unwrap(),
            headers: HeaderMap::new(),
            tenant,
            session: Some(17),
            chunks: vec![self.data.slice(..121), self.data.slice(121..)],
        };
        tokio::spawn(async move { relay.send(attempt, hold).await })
    }
    async fn next(&mut self) -> (u64, Open, Vec<Frame>) {
        let mut frames = self.open.recv().await.unwrap();
        if frames[0].0 == RESERVE {
            self.reply(ADMIT, frames[0].1, Bytes::new());
            frames = self.open.recv().await.unwrap();
        }
        let Frame(OPEN, id, mut bytes) = frames.remove(0) else {
            panic!()
        };
        assert_eq!(
            bytes.get_u32() as usize,
            frames
                .iter()
                .filter(|f| f.0 != CANCEL)
                .map(Frame::len)
                .sum::<usize>()
        );
        let count = frames.iter().filter(|f| f.0 != CANCEL).count();
        assert_eq!(
            bytes.get_u32() as usize,
            if count == 0 { self.data.len() } else { count }
        );
        let open = Open::decode(&bytes).unwrap();
        assert_eq!(&bytes[..8], &open.tenant.to_be_bytes());
        assert_eq!(open.hash, *blake3::hash(&self.data).as_bytes());
        assert_eq!(open.session, Some(17));
        assert_eq!(open.size, self.data.len());
        assert_eq!(open.target, "127.0.0.1:1".parse().unwrap());
        assert_eq!(open.path, "/v1/chat/completions");
        (id, open, frames)
    }
    fn reply(&self, tag: u8, id: u64, bytes: impl Into<Bytes>) {
        let frame = Frame(tag, id, bytes.into());
        let n = frame.len();
        self.conn.receive(frame, n, &self.relay.shared);
    }
    fn suggest(&self, id: u64) -> u64 {
        let (hash, _, parts) = upload::scan(std::slice::from_ref(&self.data)).unwrap();
        let mut buf = hash.to_vec();
        write_parts(&parts, &mut buf);
        let frame = Frame(BASE, id, buf.into());
        let n = frame.bytes().len();
        self.conn.receive(frame, n, &self.relay.shared);
        n as u64
    }
    fn headers(&self, id: u64) {
        self.reply(
            HEADERS,
            id,
            response(http::StatusCode::OK, &HeaderMap::new()).unwrap(),
        );
    }
}

#[tokio::test]
async fn colliding_part_misses_once_and_the_repaired_hint_copies() {
    use crate::inner::{Inner, Receiver};
    use tokio::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = listener.local_addr().unwrap();
    let (seen, mut requests) = mpsc::unbounded_channel();
    crate::test_support::server::serve(listener, move |request| async move {
        seen.send(request.into_body()).unwrap();
        http::Response::new(crate::test_support::server::full("ok"))
    });
    let (tx, mut replies) = mpsc::channel(16);
    let mut inner = Receiver::new(Arc::new(Inner::new(vec![target])), tx.clone(), tx);
    let mut peer = Peer::new().await;
    peer.data = Bytes::from(format!(r#"["{}"]"#, "a".repeat(12000)));
    let tenant = 12;
    let old = *blake3::hash(&peer.data).as_bytes();
    for turn in 0..3 {
        if turn == 1 {
            let mut changed = peer.data.to_vec();
            changed[9000] = b'b';
            peer.data = changed.into();
            // Only falsify the cached fingerprint of the large JSON string.
            // Leave the whole digest, common 4 KiB prefix and store intact.
            let new = crate::fingerprint(&peer.data).unwrap();
            let mut hints = peer.relay.shared.hints.lock().unwrap();
            let part = &mut Arc::make_mut(hints.parts_mut(tenant, old))[1];
            assert_eq!(part.len, new[1].len);
            assert_ne!(part.hash, new[1].hash);
            part.hash = new[1].hash;
        }
        let before = peer.relay.stats().traffic();
        let task = peer.attempt(tenant, Arc::new(()));
        let mut missed = false;
        loop {
            // Bridge actual relay frames into the real inner and HTTP gate.
            let (id, mut open, body) = peer.next().await;
            assert_eq!(
                matches!(open.base, Base::Named { .. }),
                turn != 0 && !missed
            );
            open.target = target.into();
            inner
                .receive(Frame(OPEN, id, open.encode().unwrap()))
                .await
                .unwrap();
            for frame in body {
                inner.receive(frame).await.unwrap();
            }
            let terminal = loop {
                let Frame(tag, stream, data) = timeout(Duration::from_secs(5), replies.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(stream, id);
                peer.reply(tag, id, data);
                if matches!(tag, MISS | CLOSE) {
                    break tag;
                }
            };
            if terminal == CLOSE {
                break;
            }
            assert_eq!(turn, 1);
            assert!(!missed && requests.try_recv().is_err());
            missed = true;
        }
        assert_eq!(missed, turn == 1);
        assert_eq!(bytes(task.await.unwrap().unwrap()).await, "ok");
        assert_eq!(requests.recv().await.unwrap(), peer.data);
        assert!(requests.try_recv().is_err());
        let after = peer.relay.stats().traffic();
        assert_eq!(after.copy_bytes > before.copy_bytes, turn != 0);
        assert_eq!(after.resend_bytes > before.resend_bytes, turn == 1);
        assert_eq!(
            after.raw_lit_bytes - before.raw_lit_bytes,
            if turn == 2 { 0 } else { peer.data.len() as u64 }
        );
    }
    assert_eq!(peer.relay.stats().misses.load(Relaxed), 1);
    assert_eq!(peer.relay.stats().hits.load(Relaxed), 1);
}

fn open_bytes(id: u64, open: &Open) -> u64 {
    let data = [&[0; 8][..], &open.encode().unwrap()].concat();
    Frame(OPEN, id, data.into()).bytes().len() as u64
}

#[tokio::test(start_paused = true)]
async fn full_before_compression_does_not_take_encoded_credit_or_send_content() {
    let mut peer = Peer::new().await;
    let hold = Arc::new(());
    let task = peer.attempt(12, hold.clone());
    let (id, open, _) = peer.next().await;
    assert_eq!(open.base, Base::Ask);
    let ask = open_bytes(id, &open);
    tokio::time::advance(Duration::from_secs(41)).await;
    // Make even the smallest speculative encoding fail locally.
    let _all = peer
        .relay
        .shared
        .encoded
        .clone()
        .try_acquire_many_owned(256 << 20)
        .unwrap();
    peer.reply(BASE, id, Bytes::new());
    let mut frames = peer.open.recv().await.unwrap();
    assert_eq!(frames.len(), 1);
    let Frame(RESERVE, id, mut data) = frames.remove(0) else {
        panic!()
    };
    assert_eq!(data.len(), 17);
    assert!(data.get_u32() > 100000);
    assert_eq!(data.get_i64(), 12);
    assert_eq!(data.get_u32(), 79000);
    peer.reply(REFUSED, id, vec![1]);
    assert_eq!(task.await.unwrap().unwrap_err(), Error::Full);
    assert_eq!(peer.relay.stats().full.load(Relaxed), 1);
    let t = peer.relay.stats().traffic();
    assert_eq!((t.attempts, t.ask_bytes, t.base_bytes), (1, ask, 3));
    assert_eq!((t.lit_bytes, t.copy_bytes, t.resend_bytes), (0, 0, 0));
    assert_eq!((t.up_control_bytes, t.down_control_bytes), (20, 4));
    assert_eq!(t.before_full_bytes, ask + 20);
    assert_eq!(Arc::strong_count(&hold), 1);
}

#[tokio::test]
async fn cancellation_under_h2_backpressure_returns_encoded_and_source_credit() {
    let pause = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let mut peer = Peer::with_pause(Some(pause.clone())).await;
    let mut raw = vec![0; 5_000_000];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    peer.data = raw.into();
    let source = Arc::new(Semaphore::new(1));
    let hold = source.clone().try_acquire_owned().unwrap();
    let task = peer.attempt(1, Arc::new(hold));
    let (ask, _, _) = peer.next().await;
    peer.reply(BASE, ask, Bytes::new());
    let frames = peer.open.recv().await.unwrap();
    let Frame(RESERVE, id, _) = frames[0] else {
        panic!()
    };
    peer.reply(ADMIT, id, Bytes::new());
    pause.0.notified().await;
    let shared = &peer.relay.shared;
    assert!(shared.encoded.available_permits() < 256 << 20);
    assert_eq!(source.available_permits(), 0);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        peer.control.recv().await.unwrap().0,
        Frame::control(CANCEL, id, &[]).bytes()
    );
    peer.reply(CLOSE, id, vec![FAILED]);
    pause.1.notify_one();
    let _slots = shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .await
        .unwrap();
    let _credit = shared.encoded.acquire_many(256 << 20).await.unwrap();
    assert_eq!(shared.metadata.available_permits(), 64 << 20);
    let _source = source.acquire().await.unwrap();
    let t = peer.relay.stats().traffic();
    assert_eq!(t.attempts, 1);
    assert!(t.lit_bytes < t.request_bytes);
    assert_eq!(t.request_bytes, peer.data.len() as u64);
}

#[tokio::test]
async fn cancelled_small_query_reports_cancel_on_reservation_and_releases_source() {
    let mut peer = Peer::new().await;
    let hold = Arc::new(());
    let task = peer.attempt(5, hold.clone());
    let (ask, _, _) = peer.next().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        peer.control.recv().await.unwrap().0,
        Frame::control(CANCEL, ask, &[]).bytes()
    );
    peer.reply(BASE, ask, Bytes::new());
    let frames = peer.open.recv().await.unwrap();
    let Frame(RESERVE, id, data) = &frames[0] else {
        panic!()
    };
    assert_eq!(data[16], 1);
    peer.reply(CLOSE, *id, vec![FAILED]);
    let _all = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .await
        .unwrap();
    assert_eq!(Arc::strong_count(&hold), 1);
    assert_eq!(peer.relay.shared.encoded.available_permits(), 256 << 20);
}

#[tokio::test]
async fn base_one_resend_and_ignores_late_frames() {
    let mut peer = Peer::new().await;
    let hold = Arc::new(());
    let task = peer.attempt(1, hold.clone());
    let (id, open, query) = peer.next().await;
    assert_eq!(open.base, Base::Ask);
    assert!(query.is_empty());
    let ask = open_bytes(id, &open);
    let base = peer.suggest(id);
    let (second, open, upload) = peer.next().await;
    assert!(second > id);
    assert_eq!(
        open.base,
        Base::Named {
            name: open.hash,
            replace: false,
            selected: true
        }
    );
    assert_eq!(upload[0].2[0], 1);
    let copy = upload[0].bytes().len() as u64;
    let controls = open_bytes(second, &open) + upload.last().unwrap().bytes().len() as u64;
    peer.reply(CLOSE, id, vec![FAILED]);
    peer.reply(MISS, second, Bytes::new());
    let (third, open, frames) = peer.next().await;
    assert!(third > second);
    assert_eq!(open.base, Base::None);
    let lit = frames
        .iter()
        .filter(|f| f.0 == BODY)
        .map(|f| f.bytes().len() as u64)
        .sum::<u64>();
    let resend = 20 + open_bytes(third, &open) + lit + frames.last().unwrap().bytes().len() as u64;
    let mut raw = vec![];
    for frame in frames {
        if frame.0 == BODY {
            let data =
                upload::expand(frame.2, &raw[raw.len().saturating_sub(LIT_PREFIX)..]).unwrap();
            assert_eq!(data[0], 0);
            raw.extend_from_slice(&data[1..]);
        }
    }
    assert_eq!(raw, peer.data);
    assert!(Arc::strong_count(&hold) > 1);
    peer.reply(MISS, third, Bytes::new());
    assert_eq!(task.await.unwrap().unwrap_err(), Error::Disconnected);
    assert_eq!(Arc::strong_count(&hold), 1);
    assert_eq!(peer.conn.next.load(Relaxed), 4);
    let t = peer.relay.stats().traffic();
    assert_eq!((t.attempts, t.ask_bytes, t.base_bytes), (1, ask, base));
    assert_eq!(
        (t.lit_bytes, t.copy_bytes, t.resend_bytes),
        (lit, copy, resend)
    );
    assert_eq!(t.up_control_bytes, controls + resend - lit);
    assert_eq!(t.down_control_bytes, 9); // two MISS and ADMIT
    assert_eq!(t.request_bytes, peer.data.len() as u64);
    assert_eq!(t.raw_lit_bytes, t.request_bytes);
    assert_eq!(t.response_bytes, 0); // late CLOSE for the retired stream
}

#[tokio::test]
async fn interleaved_full_charges_only_its_own_attempt() {
    let mut peer = Peer::new().await;
    peer.conn.next.store(16383, Relaxed);
    let large = peer.attempt(1, Arc::new(()));
    let (ask, open, _) = peer.next().await;
    let first = open_bytes(ask, &open);

    peer.data = "x".repeat(200).into();
    let small = peer.attempt(2, Arc::new(()));
    let (id, open, frames) = peer.next().await;
    assert_eq!(id, 16384);
    let lit = frames
        .iter()
        .filter(|f| f.0 == BODY)
        .map(|f| f.bytes().len() as u64)
        .sum::<u64>();
    let control = open_bytes(id, &open) + frames.last().unwrap().bytes().len() as u64;

    // BASE went out, but the next upload fails locally after ADMIT.
    let _all = peer
        .relay
        .shared
        .encoded
        .clone()
        .acquire_many_owned(256 << 20)
        .await
        .unwrap();
    peer.reply(BASE, ask, Bytes::new());
    let reserve = peer.open.recv().await.unwrap().remove(0);
    assert_eq!(reserve.0, RESERVE);
    peer.reply(ADMIT, reserve.1, Bytes::new());
    assert_eq!(large.await.unwrap().unwrap_err(), Error::Full);
    peer.headers(id);
    peer.reply(CLOSE, id, vec![OK]);
    bytes(small.await.unwrap().unwrap()).await;

    let t = peer.relay.stats().traffic();
    assert_eq!(t.attempts, 2);
    assert_eq!(t.before_full_bytes, first + reserve.bytes().len() as u64);
    assert_eq!(t.lit_bytes, lit);
    assert_eq!(t.up_control_bytes, control + reserve.bytes().len() as u64);
    assert_eq!(t.ask_bytes, first);
    assert_eq!(t.raw_lit_bytes, 200);
}

#[tokio::test]
async fn local_full_is_an_attempt_with_no_frame_bytes() {
    let peer = Peer::new().await;
    let _all = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .await
        .unwrap();
    assert_eq!(
        peer.attempt(1, Arc::new(())).await.unwrap().unwrap_err(),
        Error::Full
    );
    let t = peer.relay.stats().traffic();
    assert_eq!(t.attempts, 1);
    assert_eq!(t.request_bytes, peer.data.len() as u64);
    assert_eq!(
        t.ask_bytes + t.lit_bytes + t.copy_bytes + t.up_control_bytes,
        0
    );
}

#[tokio::test]
async fn disconnect_after_ready_never_reopens_a_released_request() {
    let mut peer = Peer::new().await;
    peer.data = "released".repeat(32).into();
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    peer.reply(READY, id, Bytes::new());
    peer.reply(MISS, id, Bytes::new());
    // Drop the demux senders as on connection loss, before HEADERS.
    peer.conn.routes.lock().unwrap().clear();
    tokio::select! {
        result=task=>assert_eq!(result.unwrap().unwrap_err(), Error::Disconnected),
        _=peer.open.recv()=>panic!("released request was sent twice"),
    }
    assert_eq!(peer.conn.next.load(Relaxed), id + 1);
    assert_eq!(peer.relay.stats().misses.load(Relaxed), 0);
    assert_eq!(peer.relay.shared.metadata.available_permits(), 64 << 20);
    assert!(peer.relay.shared.hints.lock().unwrap().is_empty());
    assert!(peer.open.try_recv().is_err());
}

#[tokio::test]
async fn upstream_415_and_428_are_responses_not_link_retries() {
    let mut peer = Peer::new().await;
    peer.data = "small".repeat(32).into();
    for (i, code) in [415, 428].into_iter().enumerate() {
        let task = peer.attempt(1, Arc::new(()));
        let (id, _, _) = peer.next().await;
        peer.reply(READY, id, Bytes::new());
        peer.reply(
            HEADERS,
            id,
            response(http::StatusCode::from_u16(code).unwrap(), &HeaderMap::new()).unwrap(),
        );
        let reply = task.await.unwrap().unwrap();
        assert_eq!(reply.status(), code);
        peer.reply(EVENT, id, vec![0, 0, b'x']);
        peer.reply(CLOSE, id, vec![OK]);
        assert_eq!(bytes(reply).await, "x");
        let t = peer.relay.stats().traffic();
        assert_eq!(t.attempts, i as u64 + 1);
        assert_eq!(t.response_bytes, t.attempts * (5 + 6 + 4));
        assert_eq!(t.down_control_bytes, t.attempts * 3);
        assert_eq!(t.resend_bytes, 0);
    }
    assert_eq!(peer.conn.next.load(Relaxed), 3);
}

#[tokio::test]
async fn cancellation_between_literal_header_and_slice_preserves_frame() {
    let mut raw = vec![0; 8192];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    let data = Bytes::from(raw);
    let (hash, points, _) = upload::scan(std::slice::from_ref(&data)).unwrap();
    let open = Open {
        method: http::Method::POST,
        tenant: 1,
        session: None,
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        headers: Default::default(),
        hash,
        size: data.len(),
        base: Base::None,
        points,
    };
    let upload = Upload::encode(
        1,
        &open,
        std::slice::from_ref(&data),
        Plan::full(data.len()),
    )
    .unwrap();
    assert_eq!(upload.body[1].bytes, data);
    let token = CancellationToken::new();
    let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
    let stats = Stats::default();
    let meter = StreamMeter {
        meter: Meter::new(&stats, data.len(), None),
        resend: false,
    };
    let mut body = upload_body(meter, 1, upload, permit, token.clone(), None).into_data_stream();
    let mut frames = Frames::default();
    for _ in 0..2 {
        frames.push(&body.next().await.unwrap().unwrap());
    }
    assert_eq!(frames.next().unwrap().unwrap().0, OPEN);
    assert!(frames.next().unwrap().is_none());
    token.cancel();
    while let Some(chunk) = body.next().await {
        frames.push(&chunk.unwrap());
    }
    let Frame(BODY, 1, payload) = frames.next().unwrap().unwrap() else {
        panic!()
    };
    assert!(payload[1..] == data[..]);
    drop(body);
    let t = stats.traffic();
    assert_eq!(t.lit_bytes, Frame(BODY, 1, payload).len() as u64);
    assert_eq!(t.raw_lit_bytes, data.len() as u64);
    assert_eq!(frames.next().unwrap().unwrap().0, END);
    assert!(frames.next().unwrap().is_none());
}
#[tokio::test]
async fn cancellation_while_asking_still_sends_the_body_without_retry() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(
        peer.control.recv().await.unwrap().0,
        Frame::control(CANCEL, id, &[]).bytes()
    );
    peer.suggest(id);
    let (id, _, frames) = peer.next().await;
    assert_eq!(
        frames.iter().map(|f| f.0).collect::<Vec<_>>(),
        [CANCEL, BODY, END]
    );
    peer.reply(MISS, id, Bytes::new());
    let _all = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .await
        .unwrap();
    assert_eq!(peer.conn.next.load(Relaxed), 3);
}

#[tokio::test]
async fn ready_releases_source_and_only_stored_adds_a_tenant_scoped_hint() {
    let mut peer = Peer::new().await;
    let hold = Arc::new(());
    let task = peer.attempt(1, hold.clone());
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, open, _) = peer.next().await;
    peer.reply(READY, id, Bytes::new());
    peer.reply(MISS, id, Bytes::new());
    peer.headers(id);
    let response = task.await.unwrap().unwrap();
    assert_eq!(Arc::strong_count(&hold), 1);
    assert!(peer.relay.shared.metadata.available_permits() < 64 << 20);
    assert!(peer.relay.shared.hints.lock().unwrap().is_empty());
    peer.reply(STORED, id, open.hash.to_vec());
    peer.reply(CLOSE, id, vec![OK]);
    bytes(response).await;
    for tenant in [1, 2] {
        let task = peer.attempt(tenant, hold.clone());
        let (id, open, _) = peer.next().await;
        assert_eq!(open.tenant, tenant);
        assert_eq!(open.base == Base::Ask, tenant == 2);
        peer.reply(REFUSED, id, vec![1]);
        assert_eq!(task.await.unwrap().unwrap_err(), Error::Full);
    }
}

#[tokio::test]
async fn stored_releases_metadata_before_close() {
    for order in [
        &[READY, STORED, HEADERS][..],
        &[HEADERS, STORED],
        &[STORED, READY, HEADERS],
        &[STORED, HEADERS],
        &[HEADERS, READY, STORED],
    ] {
        for saved in [true, false] {
            let mut peer = Peer::new().await;
            let task = peer.attempt(1, Arc::new(()));
            let (ask, _, _) = peer.next().await;
            peer.reply(BASE, ask, Bytes::new());
            let (id, open, _) = peer.next().await;
            let pool = peer.relay.shared.metadata.clone();
            let cost = (64 << 20) - pool.available_permits();
            // Leave exactly one upload's metadata in the pool.
            let _rest = pool
                .try_acquire_many(pool.available_permits() as u32)
                .unwrap();
            for &tag in order {
                match tag {
                    HEADERS => peer.headers(id),
                    STORED if saved => peer.reply(tag, id, open.hash.to_vec()),
                    _ => peer.reply(tag, id, Bytes::new()),
                }
            }
            peer.reply(MISS, id, Bytes::new());
            peer.reply(EVENT, id, vec![0, 0, b'x']);
            let mut response = task.await.unwrap().unwrap();
            let frame = response.frame().await.unwrap().unwrap();
            assert_eq!(frame.into_data().unwrap().as_ref(), b"x");
            assert_eq!(pool.available_permits(), cost, "{order:?} saved={saved}");
            assert_eq!(peer.relay.stats().misses.load(Relaxed), 0);
            for tenant in [1, 2] {
                let next = peer.attempt(tenant, Arc::new(()));
                let (second, open, _) = peer.next().await;
                assert_eq!(open.base == Base::Ask, !saved || tenant == 2);
                peer.reply(REFUSED, second, vec![1]);
                assert_eq!(next.await.unwrap().unwrap_err(), Error::Full);
            }
            peer.reply(CLOSE, id, vec![OK]);
            bytes(response).await;
        }
    }
}

#[tokio::test]
async fn stored_reports_only_hints_displaced_for_space() {
    let mut peer = Peer::new().await;
    // Room for just one of the peer's 100 kB requests.
    *peer.relay.shared.hints.lock().unwrap() = Hints::new(1750);
    for (tenant, expected) in [(1, 0), (2, 1), (3, 2)] {
        let task = peer.attempt(tenant, Arc::new(()));
        let (id, _, _) = peer.next().await;
        peer.reply(BASE, id, Bytes::new());
        let (id, open, _) = peer.next().await;
        peer.reply(READY, id, Bytes::new());
        peer.reply(STORED, id, open.hash.to_vec());
        peer.headers(id);
        peer.reply(CLOSE, id, vec![OK]);
        bytes(task.await.unwrap().unwrap()).await;
        assert_eq!(peer.relay.stats().hint_evictions.load(Relaxed), expected);
    }
}

#[tokio::test]
async fn stalled_reader_loses_only_its_own_stream_and_sequence_gaps_fail() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, _, _) = peer.next().await;
    peer.headers(id);
    let slow = task.await.unwrap().unwrap();
    for seq in 0..70 {
        let mut data = vec![seq, 0];
        data.resize(MAX_RECORD, 1);
        peer.reply(EVENT, id, data);
    }
    assert_eq!(
        peer.control.recv().await.unwrap().0,
        Frame::control(CANCEL, id, &[]).bytes()
    );
    let task = peer.attempt(2, Arc::new(()));
    let (second, _, _) = peer.next().await;
    peer.reply(BASE, second, Bytes::new());
    let (second, _, _) = peer.next().await;
    peer.headers(second);
    let mut fast = task.await.unwrap().unwrap();
    peer.reply(EVENT, second, vec![0, 0, 1]);
    let frame = fast.frame().await.unwrap().unwrap();
    assert_eq!(frame.into_data().unwrap().as_ref(), [1]);
    peer.reply(EVENT, second, vec![2, 0, 3]);
    peer.reply(CLOSE, second, vec![OK]);
    assert!(fast.frame().await.unwrap().is_err());
    assert!(slow.collect().await.is_err());
}

#[tokio::test]
async fn dropping_an_unread_response_releases_both_credits() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, _, _) = peer.next().await;
    peer.reply(BASE, id, Bytes::new());
    let (id, _, _) = peer.next().await;
    let local = peer.conn.routes.lock().unwrap()[&id].credit.clone();
    let global = peer.relay.shared.responses.clone();
    peer.headers(id);
    let response = task.await.unwrap().unwrap();
    peer.reply(EVENT, id, vec![0, 0, b'x']);
    peer.reply(CLOSE, id, vec![OK]);
    // The attempt returns its slot after forwarding both frames.
    let _slots = timeout(
        Duration::from_secs(5),
        peer.relay.shared.slots.acquire_many(MAX_IN_FLIGHT as u32),
    )
    .await
    .unwrap()
    .unwrap();
    let cost = 2 * 128 + 6 + 4;
    assert_eq!(local.available_permits(), (1 << 20) - cost);
    assert_eq!(global.available_permits(), (64 << 20) - cost);
    drop(response);
    assert_eq!(local.available_permits(), 1 << 20);
    assert_eq!(global.available_permits(), 64 << 20);
}
