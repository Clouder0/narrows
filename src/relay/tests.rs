//! Simulate an outer peer to check relay protocol transitions without WAN scheduling.
use super::*;
use crate::{
    dedup::write_parts,
    test_support::{Within, server::bytes, wait_while},
};
use crate::{
    dedup::{Base, Plan},
    transport,
    upload::{self, Upload},
};
use bytes::Buf;
use futures_util::StreamExt;
use http::Request;
use http::Response;
use http_body_util::BodyExt;
use hyper::client::conn::http2::Builder;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::sync::atomic::Ordering::Relaxed;

const RESET: i64 = -99;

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
                    let mut stream = transport::upstream(req.into_body(), Default::default());
                    let mut received = vec![];
                    while let Some(frame) = stream.next().await {
                        let frame = frame?;
                        // Tenant RESET makes the server reset the upload POST.
                        if frame.0 == OPEN && frame.2[8..16] == RESET.to_le_bytes() {
                            return Err(io::Error::other("reset"));
                        }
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
                    Ok::<_, io::Error>(Response::new(Body::default()))
                }
            });
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(server), service)
                .await;
        });
        let (client, driver) = Builder::new(TokioExecutor::new())
            .handshake(TokioIo::new(client))
            .within("the h2 handshake")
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
        let shared = Arc::new(Shared::new(
            None,
            LIMIT,
            &Budget::for_node(usize::MAX, 1).unwrap(),
        ));
        shared.available.store(true, Relaxed);
        shared.live.send_replace(Some(conn.clone()));
        let relay = Arc::new(Relay {
            shared,
            limits: Memory::new(usize::MAX, 1).unwrap(),
            _stop: Arc::new(CancellationToken::new().drop_guard()),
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
        self.metered(tenant, hold, None)
    }
    fn metered(
        &self,
        tenant: i64,
        hold: Arc<dyn Send + Sync>,
        uplink: Option<Uplink>,
    ) -> tokio::task::JoinHandle<Reply> {
        self.send_source(
            tenant,
            hold,
            uplink,
            Arc::new(vec![self.data.slice(..121), self.data.slice(121..)]),
        )
    }

    fn send_source(
        &self,
        tenant: i64,
        hold: Arc<dyn Send + Sync>,
        uplink: Option<Uplink>,
        body: Arc<dyn Source>,
    ) -> tokio::task::JoinHandle<Reply> {
        let relay = self.relay.clone();
        let attempt = Attempt {
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/v1/chat/completions".parse().unwrap(),
            headers: HeaderMap::new(),
            tenant,
            session: Some(17),
            body,
        };
        tokio::spawn(async move {
            relay
                .send_until(
                    attempt,
                    hold,
                    Instant::now() + crate::MAX_UPLOAD_TIME,
                    uplink,
                )
                .await
        })
    }
    async fn next(&mut self) -> (u64, Open, Vec<Frame>) {
        let mut frames = self
            .open
            .recv()
            .within("an upload from the relay")
            .await
            .unwrap();
        let reserved = frames[0].0 == RESERVE;
        if reserved {
            self.reply(ADMIT, frames[0].1, Bytes::new());
            frames = self.open.recv().within("OPEN after ADMIT").await.unwrap();
        }
        let Frame(OPEN, id, mut bytes) = frames.remove(0) else {
            panic!()
        };
        let sent = frames
            .iter()
            .filter(|f| f.0 != CANCEL)
            .map(Frame::len)
            .sum::<usize>();
        let (size, count) = (bytes.get_u32_le() as usize, bytes.get_u32_le() as usize);
        let frames_sent = frames.iter().filter(|f| f.0 != CANCEL).count();
        if reserved {
            // A streamed body: a bound for the widest id, no frame count.
            assert!(size >= sent, "OPEN bound {size} below {sent} sent");
            assert_eq!(count, 0);
        } else {
            assert_eq!(size, sent);
            assert_eq!(
                count,
                if frames_sent == 0 {
                    self.data.len()
                } else {
                    frames_sent
                }
            );
        }
        let open = Open::decode(&bytes).unwrap();
        assert_eq!(&bytes[..8], &open.tenant.to_le_bytes());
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
        self.conn.receive(
            frame,
            n,
            Instant::now(),
            &self.relay.shared,
            Default::default(),
        );
    }
    fn suggest(&self, id: u64) -> u64 {
        let (hash, _, parts) = upload::scan(std::slice::from_ref(&self.data)).unwrap();
        let mut buf = hash.to_vec();
        write_parts(&parts, &mut buf);
        let frame = Frame(BASE, id, buf.into());
        let n = frame.bytes().len();
        self.conn.receive(
            frame,
            n,
            Instant::now(),
            &self.relay.shared,
            Default::default(),
        );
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
        struct Counting(Bytes, AtomicU64);
        impl Source for Counting {
            fn len(&self) -> u64 {
                self.0.len() as u64
            }
            fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
                assert_eq!(offset, 0);
                self.1.fetch_add(1, Relaxed);
                self.0.read_at(offset, buf)
            }
        }
        let source = Arc::new(Counting(peer.data.clone(), AtomicU64::default()));
        let task = peer.send_source(tenant, Arc::new(()), None, source.clone());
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
                .within("inner to take OPEN")
                .await
                .unwrap();
            for frame in body {
                inner
                    .receive(frame)
                    .within("inner to take the body")
                    .await
                    .unwrap();
            }

            let terminal = loop {
                let Frame(tag, stream, data) =
                    replies.recv().within("a reply from inner").await.unwrap();
                assert_eq!(stream, id);
                if tag != ADMIT {
                    peer.reply(tag, id, if tag == READY { Bytes::new() } else { data });
                }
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
        assert_eq!(source.1.load(Relaxed), if missed { 3 } else { 2 });
        let reply = task.within("the relay response").await.unwrap().unwrap();
        assert_eq!(bytes(reply).await, "ok");
        assert_eq!(
            requests
                .recv()
                .within("the upstream request")
                .await
                .unwrap(),
            peer.data
        );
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
        .budget
        .encoded
        .take(256 << 20, 256 << 20)
        .unwrap();
    peer.reply(BASE, id, Bytes::new());
    let mut frames = peer.open.recv().within("RESERVE").await.unwrap();
    assert_eq!(frames.len(), 1);
    let Frame(RESERVE, id, mut data) = frames.remove(0) else {
        panic!()
    };
    assert_eq!(data.len(), 25);
    assert!(data.get_u32_le() > 100000);
    assert_eq!(data.get_i64_le(), 12);
    assert_eq!(data.get_u64_le() >> 32, AttemptId::next().get() >> 32);
    assert_eq!(data.get_u32_le(), 79000);
    peer.reply(
        REFUSED,
        id,
        vec![crate::reason::Reason::OuterSmallBacklog.code()],
    );
    assert_eq!(
        task.within("the refused attempt")
            .await
            .unwrap()
            .unwrap_err()
            .reason(),
        Some(Reason::OuterSmallBacklog)
    );
    assert_eq!(failures(&peer.relay, Reason::OuterSmallBacklog), 1);
    let t = peer.relay.stats().traffic();
    assert_eq!((t.attempts, t.ask_bytes, t.base_bytes), (1, ask, 3));
    assert_eq!((t.lit_bytes, t.copy_bytes, t.resend_bytes), (0, 0, 0));
    assert_eq!((t.up_control_bytes, t.down_control_bytes), (28, 4));
    assert_eq!(t.before_full_bytes, ask + 28);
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
    let frames = peer.open.recv().within("RESERVE").await.unwrap();
    let Frame(RESERVE, id, _) = frames[0] else {
        panic!()
    };
    peer.reply(ADMIT, id, Bytes::new());
    pause.0.notified().within("the paused second upload").await;
    let shared = &peer.relay.shared;
    assert!(shared.budget.encoded.used() > 0);
    assert_eq!(source.available_permits(), 0);
    task.abort();
    assert!(
        task.within("the aborted attempt")
            .await
            .unwrap_err()
            .is_cancelled()
    );
    assert_eq!(
        peer.control.recv().within("CANCEL").await.unwrap().0,
        Frame::control(CANCEL, id, &[]).bytes()
    );
    peer.reply(CLOSE, id, vec![CANCELLED]);
    pause.1.notify_one();
    let _slots = shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .within("every in-flight slot")
        .await
        .unwrap();
    wait_while("encoded credit in use", || {
        shared.budget.encoded.used() != 0
    })
    .await;

    assert_eq!(shared.budget.metadata.used(), 0);
    let _source = source.acquire().within("the source permit").await.unwrap();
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
    assert!(
        task.within("the aborted attempt")
            .await
            .unwrap_err()
            .is_cancelled()
    );
    assert_eq!(
        peer.control.recv().within("CANCEL").await.unwrap().0,
        Frame::control(CANCEL, ask, &[]).bytes()
    );
    peer.reply(BASE, ask, Bytes::new());
    let frames = peer.open.recv().within("RESERVE").await.unwrap();
    let Frame(RESERVE, id, data) = &frames[0] else {
        panic!()
    };
    assert_eq!(data[24], 1);
    peer.reply(CLOSE, *id, vec![CANCELLED]);
    let _all = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .within("every in-flight slot")
        .await
        .unwrap();
    assert_eq!(Arc::strong_count(&hold), 1);
    assert_eq!(peer.relay.shared.budget.encoded.used(), 0);
}

#[tokio::test]
async fn base_one_resend_and_ignores_late_frames() {
    let mut peer = Peer::new().await;
    let hold = Arc::new(());
    let (uplink, counter) = Uplink::new(Arc::new(()));
    let task = peer.metered(1, hold.clone(), Some(uplink));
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
    peer.reply(CLOSE, id, vec![CANCELLED]);
    peer.reply(MISS, second, Bytes::new());
    let (third, open, frames) = peer.next().await;
    assert!(third > second);
    assert_eq!(open.base, Base::None);
    let lit = frames
        .iter()
        .filter(|f| f.0 == BODY)
        .map(|f| f.bytes().len() as u64)
        .sum::<u64>();
    let resend = 28 + open_bytes(third, &open) + lit + frames.last().unwrap().bytes().len() as u64;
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
    assert_eq!(counter.bytes(), ask + controls + copy + resend);
    assert!(Arc::strong_count(&hold) > 1);
    peer.reply(MISS, third, Bytes::new());
    assert_eq!(
        task.within("the attempt after two MISS")
            .await
            .unwrap()
            .unwrap_err()
            .reason(),
        Some(Reason::RelayVerify)
    );
    assert_eq!(Arc::strong_count(&hold), 1);
    assert_eq!(peer.conn.next.load(Relaxed), 4);
    let t = peer.relay.stats().traffic();
    assert_eq!((t.attempts, t.ask_bytes, t.base_bytes), (1, ask, base));
    assert_eq!(
        (t.lit_bytes, t.copy_bytes, t.resend_bytes),
        (lit, copy, resend)
    );
    assert_eq!(t.up_control_bytes, controls + resend - lit);
    assert_eq!(counter.stop(), t.uplink_bytes());
    assert_eq!(t.down_control_bytes, 9); // two MISS and ADMIT
    assert_eq!(t.request_bytes, peer.data.len() as u64);
    assert_eq!(t.raw_lit_bytes, t.request_bytes);
    assert_eq!(t.response_bytes, 0); // late CLOSE for the retired stream
}

#[tokio::test]
async fn interleaved_full_charges_only_its_own_attempt() {
    let mut peer = Peer::new().await;
    peer.conn.next.store(16383, Relaxed);
    let (producer, large_bytes) = Uplink::new(Arc::new(()));
    let large = peer.metered(1, Arc::new(()), Some(producer));
    let (ask, open, _) = peer.next().await;
    let first = open_bytes(ask, &open);

    peer.data = "x".repeat(200).into();
    let (producer, small_bytes) = Uplink::new(Arc::new(()));
    let small = peer.metered(2, Arc::new(()), Some(producer));
    let (id, open, frames) = peer.next().await;
    assert_eq!(id, 16384);
    let lit = frames
        .iter()
        .filter(|f| f.0 == BODY)
        .map(|f| f.bytes().len() as u64)
        .sum::<u64>();
    let control = open_bytes(id, &open) + frames.last().unwrap().bytes().len() as u64;

    // BASE went out, but the next upload fails locally after ADMIT: its
    // encoder finds no work credit. (A streamed body waits for encoded
    // credit instead of failing, uplink.md §8.)
    peer.reply(BASE, ask, Bytes::new());
    let reserve = peer.open.recv().within("RESERVE").await.unwrap().remove(0);
    assert_eq!(reserve.0, RESERVE);
    let pool = &peer.relay.shared.budget.work;
    let limit = peer.relay.limits.work;
    let all = pool.take(limit, limit - pool.used()).unwrap();
    peer.reply(ADMIT, reserve.1, Bytes::new());
    assert_eq!(
        large
            .within("the large attempt")
            .await
            .unwrap()
            .unwrap_err()
            .reason(),
        Some(Reason::RelayWork)
    );
    drop(all);
    peer.headers(id);
    peer.reply(CLOSE, id, vec![OK]);
    bytes(small.within("the small attempt").await.unwrap().unwrap()).await;

    let t = peer.relay.stats().traffic();
    assert_eq!(t.attempts, 2);
    assert_eq!(t.before_full_bytes, first + reserve.bytes().len() as u64);
    assert_eq!(large_bytes.stop(), t.before_full_bytes);
    assert_eq!(small_bytes.stop(), lit + control);
    assert_eq!(failures(&peer.relay, Reason::RelayWork), 1);
    assert_eq!(t.lit_bytes, lit);
    assert_eq!(t.up_control_bytes, control + reserve.bytes().len() as u64);
    assert_eq!(t.ask_bytes, first);
    assert_eq!(t.raw_lit_bytes, 200);
}

#[tokio::test]
async fn local_full_is_an_attempt_with_no_frame_bytes() {
    let (producer, counter) = Uplink::new(Arc::new(()));
    let peer = Peer::new().await;
    let _all = peer
        .relay
        .shared
        .slots
        .acquire_many(MAX_IN_FLIGHT as u32)
        .within("every in-flight slot")
        .await
        .unwrap();
    assert_eq!(
        peer.metered(1, Arc::new(()), Some(producer))
            .within("the local FULL")
            .await
            .unwrap()
            .unwrap_err()
            .reason(),
        Some(Reason::RelaySlots)
    );
    assert_eq!(counter.stop(), 0);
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
    let (uplink, counter) = Uplink::new(Arc::new(()));
    let task = peer.metered(1, Arc::new(()), Some(uplink));
    let (id, open, frames) = peer.next().await;
    let sent = open_bytes(id, &open) + frames.iter().map(|f| f.len() as u64).sum::<u64>();
    peer.reply(READY, id, Bytes::new());
    peer.reply(MISS, id, Bytes::new());
    // Drop the demux senders as on connection loss, before HEADERS.
    peer.conn.routes.lock().unwrap().clear();
    async {
        tokio::select! {
            result=task=>{
                // Released: the loss must not invite a retry elsewhere.
                let error = result.unwrap().unwrap_err();
                assert_eq!(
                    (error.reason(), error.outcome(), error.detail()),
                    (Some(Reason::RelayAfterRelease), Outcome::Error, "relay_link_lost")
                );
            }
            _=peer.open.recv()=>panic!("released request was sent twice"),
        }
    }
    .within("the disconnected attempt")
    .await;
    assert_eq!(peer.conn.next.load(Relaxed), id + 1);
    assert_eq!(counter.stop(), sent);
    assert_eq!(peer.relay.stats().misses.load(Relaxed), 0);
    assert_eq!(peer.relay.shared.budget.metadata.used(), 0);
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
        let reply = task.within("the upstream status").await.unwrap().unwrap();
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

mod credits;
mod freeze;
mod reasons;

fn failures(relay: &Relay, reason: Reason) -> u64 {
    relay.shared.stats.outcomes.failures.get(reason)
}

#[tokio::test]
async fn refused_carries_exactly_one_capacity_reason() {
    use crate::reason::Reason;
    let mut peer = Peer::new().await;
    peer.data = "small".repeat(100).into();
    // REFUSED carries only full reasons; anything else is a protocol error.
    for (i, (payload, expected)) in [
        (vec![], Reason::RelayProtocol),
        (vec![CANCELLED], Reason::RelayProtocol),
        (vec![0x45], Reason::RelayProtocol),
        (vec![Reason::OuterNoLane.code()], Reason::RelayProtocol),
        (vec![Reason::OuterOversize.code()], Reason::RelayProtocol),
        (
            vec![Reason::OuterLargeBacklog.code(); 2],
            Reason::RelayProtocol,
        ),
        (
            vec![Reason::OuterLargeBacklog.code()],
            Reason::OuterLargeBacklog,
        ),
        (vec![Reason::InnerIpc.code()], Reason::InnerIpc),
    ]
    .into_iter()
    .enumerate()
    {
        let task = peer.attempt(1, Arc::new(()));
        let (id, ..) = peer.next().await;
        peer.reply(REFUSED, id, payload);
        let error = task
            .within("the REFUSED attempt")
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.reason(), Some(expected), "{i}");
        assert_eq!(error.outcome(), expected.outcome());
        let protocol = if expected == Reason::RelayProtocol {
            i as u64 + 1
        } else {
            6
        };
        assert_eq!(failures(&peer.relay, Reason::RelayProtocol), protocol);
    }
    assert_eq!(failures(&peer.relay, Reason::OuterLargeBacklog), 1);
    assert_eq!(failures(&peer.relay, Reason::InnerIpc), 1);
}

#[tokio::test]
async fn hint_cache_limit_must_be_positive_and_at_most_one_gib() {
    let tls = crate::test_support::localhost_tls();
    let start = |limit| {
        Relay::start(
            "127.0.0.1:9".into(),
            "localhost".into(),
            tls(),
            None,
            Some(limit),
        )
    };
    for limit in [0, (1 << 30) + 1] {
        let Err(error) = start(limit) else {
            panic!("limit {limit} accepted")
        };
        assert_eq!(error.to_string(), "invalid hint cache limit", "{limit}");
    }
    for limit in [1, 1 << 30] {
        start(limit).unwrap();
    }
}

#[test]
fn a_restored_batch_holds_one_record_past_the_flush_and_charges_its_capacity() {
    // One complete record may cross the flush threshold: the batch below it,
    // an envelope and the record, each bounded.
    let max = RESPONSE_BATCH + 2 * MAX_RECORD + 32;
    let work = Pool::default();
    let mut restored = Restored {
        work: work.clone(),
        limit: usize::MAX,
        bytes: vec![],
        credit: None,
    };
    let decoder = ir::Decoder::default();
    let error = restored.reserve(&decoder, max + 1).unwrap_err();
    assert_eq!(
        (error.reason, error.detail),
        (Reason::RelayDecode, "oversized restored record")
    );
    assert_eq!(work.used(), 0);
    restored.reserve(&decoder, max).unwrap();
    assert_eq!((restored.bytes.capacity(), work.used()), (max, max));
}

#[tokio::test]
async fn report_counts_held_attempt_slots_and_attempts_by_reason() {
    let tls = crate::test_support::localhost_tls();
    let relay = Relay::start("127.0.0.1:9".into(), "localhost".into(), tls(), None, None).unwrap();
    let _held = relay
        .shared
        .slots
        .clone()
        .try_acquire_many_owned(2)
        .unwrap();
    relay
        .shared
        .stats
        .outcomes
        .failures
        .add(Reason::InnerTarget);
    let report = relay.report();
    assert_eq!(report.status["attempts"]["active"], 2);
    let attempts: Vec<_> = report
        .text
        .lines()
        .filter(|l| l.starts_with("narrows_relay_attempts_total{"))
        .collect();
    assert_eq!(attempts.len(), Reason::COUNT + 2);
    assert!(
        attempts.contains(
            &"narrows_relay_attempts_total{outcome=\"refused\",reason=\"inner_target\"} 1"
        ),
        "{}",
        report.text
    );
    assert_eq!(
        attempts[0],
        "narrows_relay_attempts_total{outcome=\"complete\",reason=\"none\"} 0"
    );
}

// Only the first upload of an attempt may ask; a BASE for its named
// replay is a protocol error, not another round.
#[tokio::test]
async fn a_base_answers_only_the_first_ask() {
    let mut peer = Peer::new().await;
    let task = peer.attempt(1, Arc::new(()));
    let (id, open, _) = peer.next().await;
    assert_eq!(open.base, Base::Ask);
    peer.suggest(id);
    let (second, open, _) = peer.next().await;
    assert!(matches!(open.base, Base::Named { .. }));
    peer.suggest(second);
    let reply = task.within("the attempt to fail").await.unwrap();
    assert_eq!(reply.unwrap_err().reason(), Some(Reason::RelayProtocol));
    assert!(peer.open.try_recv().is_err());
}

#[test]
fn a_close_payload_names_the_deciding_reason() {
    let reason = |data: &[u8]| closed(data).map_err(|c| c.reason);
    assert_eq!(reason(&[OK]), Ok(()));
    assert_eq!(reason(&[CANCELLED]), Err(Reason::RelayStreamReset));
    assert_eq!(
        reason(&[Reason::InnerUpstreamWrite.code()]),
        Err(Reason::InnerUpstreamWrite)
    );
    for bad in [&[][..], &[0x45], &[0x2b, 0], &[0xff]] {
        assert_eq!(reason(bad), Err(Reason::RelayProtocol), "{bad:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn stage_admit_and_remote_exclude_base_and_ready_delays() {
    for (admit, remote) in [(17, 0), (0, 31)] {
        let mut peer = Peer::new().await;
        let task = peer.attempt(12, Arc::new(()));
        let (ask, open, _) = peer.next().await;
        assert_eq!(open.base, Base::Ask);
        tokio::time::advance(Duration::from_millis(43)).await;
        peer.reply(BASE, ask, Bytes::new());
        let reserve = peer.open.recv().within("RESERVE").await.unwrap();
        assert_eq!(reserve[0].0, RESERVE);
        let id = reserve[0].1;
        tokio::time::advance(Duration::from_millis(admit)).await;
        peer.reply(ADMIT, id, Bytes::new());
        let frames = peer.open.recv().within("OPEN after ADMIT").await.unwrap();
        assert_eq!(frames.last().unwrap().0, END);
        tokio::time::advance(Duration::from_millis(remote)).await;
        peer.reply(READY, id, Bytes::new());
        peer.headers(id);
        peer.reply(EVENT, id, Bytes::from_static(b"\0\0x"));
        tokio::time::advance(Duration::from_millis(20)).await;
        peer.reply(EVENT, id, Bytes::from_static(b"\x01\0y"));
        peer.reply(CLOSE, id, vec![OK]);
        let response = task.within("response").await.unwrap().unwrap();
        assert_eq!(bytes(response).await, "xy");
        let t = &peer.relay.shared.stats.outcomes;
        for (h, delay) in [(&t.prepare, 0), (&t.admit, admit), (&t.remote, remote)] {
            assert_eq!(h.count(), 1);
            assert_eq!(h.snapshot()[13], delay * 1000);
        }
    }
}

#[tokio::test]
async fn rejected_window_never_reaches_the_wire_or_ends_the_body() {
    struct Unstable {
        data: Bytes,
        reads: AtomicU64,
        short: bool,
        runtime: std::thread::ThreadId,
    }
    impl Source for Unstable {
        fn len(&self) -> u64 {
            self.data.len() as u64
        }
        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            assert_ne!(std::thread::current().id(), self.runtime);
            let n = self.data.read_at(offset, buf)?;
            if offset == 0 {
                self.reads.fetch_add(1, Relaxed);
            }
            if self.reads.load(Relaxed) == 2 && offset == 65536 {
                if self.short {
                    return Ok(n - 1);
                }
                buf[0] ^= 1;
            }
            Ok(n)
        }
    }
    for short in [true, false] {
        let mut peer = Peer::new().await;
        let mut data = vec![0; 3 * 65536];
        blake3::Hasher::new().finalize_xof().fill(&mut data);
        peer.data = data.into();
        let source = Arc::new(Unstable {
            data: peer.data.clone(),
            reads: AtomicU64::default(),
            short,
            runtime: std::thread::current().id(),
        });
        let task = peer.send_source(1, Arc::new(()), None, source.clone());
        let (ask, _, _) = peer.next().await;
        peer.reply(BASE, ask, Bytes::new());
        let reserve = peer.open.recv().within("RESERVE").await.unwrap();
        assert_eq!(reserve[0].0, RESERVE);
        peer.reply(ADMIT, reserve[0].1, Bytes::new());
        let sent = peer.open.recv().within("truncated POST").await.unwrap();
        assert_eq!(sent[0].0, OPEN);
        let mut n = 0;
        for frame in &sent[1..] {
            assert_eq!(frame.0, BODY);
            n += upload::charge(&frame.2) - 1;
        }
        assert!((1..=65536).contains(&n), "{n} literal bytes escaped");
        let error = task
            .within("second read failure")
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.reason(), Some(Reason::RelaySource));
        assert_eq!(source.reads.load(Relaxed), 2);
        assert_eq!(peer.relay.shared.budget.work.used(), 0);
        assert_eq!(peer.relay.shared.budget.metadata.used(), 0);
    }
}
