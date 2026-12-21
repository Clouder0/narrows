//! Put a counting TCP relay in front of an HTTP application.
//! Synchronize at N-2 on the wire, then try to release the final bytes.
//! Drain each socket to EOF so an erroneous late write cannot pass by luck.
use super::upstream::{WriteBudget, http1, reserve_upstream, send_upstream, upstream_tls};
use super::*;
use crate::dedup::MAX_LITERAL;
use crate::test_support::{Within, wait_while};
use rustls::RootCertStore;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio::{net::TcpStream, sync::oneshot};
use tokio_rustls::TlsConnector;

// The server must receive the entire Content-Length before the handler runs.
async fn upstream() -> (SocketAddr, mpsc::UnboundedReceiver<Bytes>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    crate::test_support::server::serve(listener, move |request| async move {
        assert_eq!(request.method(), http::Method::POST);
        assert_eq!(request.uri().path(), "/v1/messages");
        tx.send(request.into_body()).unwrap();
        http::Response::new(crate::test_support::server::full("ok"))
    });
    (addr, rx)
}

fn test_tls(name: &str) -> (TlsConnector, tokio_rustls::TlsAcceptor) {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;
    let mut ca = CertificateParams::default();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let mut roots = RootCertStore::empty();
    roots
        .add(ca.self_signed(&ca_key).unwrap().der().clone())
        .unwrap();
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec![name.to_owned()])
        .unwrap()
        .signed_by(&key, &Issuer::new(ca, ca_key))
        .unwrap();
    let mut server = rustls::ServerConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
    .unwrap();
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    (
        upstream_tls(roots),
        tokio_rustls::TlsAcceptor::from(Arc::new(server)),
    )
}

async fn relay(
    listener: TcpListener,
    target: SocketAddr,
    n: usize,
    prefix: oneshot::Sender<()>,
    tls: Option<tokio_rustls::TlsAcceptor>,
) -> (usize, bool) {
    let (client, _) = listener.accept().within("listener.accept()").await.unwrap();
    if let Some(tls) = tls {
        let port = client.local_addr().unwrap().port();
        let stream = tls
            .accept(client)
            .within("tls.accept(client)")
            .await
            .unwrap();
        assert_eq!(stream.get_ref().1.server_name(), Some("localhost"));
        assert_eq!(
            stream.get_ref().1.alpn_protocol(),
            Some(b"http/1.1".as_slice())
        );
        count(stream, target, n, prefix, Some(port)).await
    } else {
        count(client, target, n, prefix, None).await
    }
}

async fn count(
    mut client: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    target: SocketAddr,
    n: usize,
    prefix: oneshot::Sender<()>,
    tls_port: Option<u16>,
) -> (usize, bool) {
    let mut server = TcpStream::connect(target).await.unwrap();
    let mut head = vec![];
    while !head.ends_with(b"\r\n\r\n") {
        head.push(client.read_u8().within("client.read_u8()").await.unwrap());
    }
    assert!(
        str::from_utf8(&head)
            .unwrap()
            .contains(&format!("content-length: {n}\r\n"))
    );
    if let Some(port) = tls_port {
        let head = str::from_utf8(&head).unwrap();
        assert!(head.starts_with("POST /v1/messages HTTP/1.1\r\n"));
        assert!(head.contains(&format!("host: localhost:{port}\r\n")));
        assert!(head.contains("authorization: Bearer synthetic\r\n"));
        assert!(head.contains("x-api-key: synthetic-key\r\n"));
        assert!(head.contains("anthropic-version: 2023-06-01\r\n"));
    }
    server.write_all(&head).await.unwrap();
    let mut buf = vec![0; n - 2];
    client
        .read_exact(&mut buf)
        .within("client.read_exact(&mut buf)")
        .await
        .unwrap();
    server.write_all(&buf).await.unwrap();
    prefix.send(()).unwrap();
    let mut bytes = buf.len();
    while let Ok(k) = client.read(&mut buf).within("client.read(&mut buf)").await {
        if k == 0 {
            break;
        }
        bytes += k;
        server.write_all(&buf[..k]).await.unwrap();
        if bytes >= n {
            break;
        }
    }
    if bytes < n {
        server.shutdown().await.unwrap();
    }
    let mut response = vec![];
    while let Ok(k) = server.read(&mut buf).within("server.read(&mut buf)").await {
        if k == 0 {
            break;
        }
        response.extend_from_slice(&buf[..k]);
        if bytes >= n {
            client.write_all(&buf[..k]).await.unwrap();
        }
        if response.ends_with(b"ok") {
            break;
        }
    }
    (bytes, response.starts_with(b"HTTP/1.1 200"))
}

fn copy(id: u64, at: usize, len: usize) -> Frame {
    let mut buf = vec![1];
    buf.extend_from_slice(&(at as u32).to_le_bytes());
    buf.extend_from_slice(&(len as u32).to_le_bytes());
    Frame(BODY, id, buf.into())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Long,
    Short,
    OffByOne,
    Late,
    EarlyMiss,
    Cancel,
    Corrupt,
    BadEnd,
    OutOfBounds,
    Good,
}

#[tokio::test]
async fn counterexamples_never_reach_the_application() {
    for case in [
        Case::Long,
        Case::Short,
        Case::OffByOne,
        Case::Late,
        Case::EarlyMiss,
        Case::Cancel,
        Case::Corrupt,
        Case::BadEnd,
        Case::OutOfBounds,
        Case::Good,
    ] {
        exercise(case, false).await;
    }
}

#[tokio::test]
async fn tls_gate_and_http_identity() {
    for case in [Case::OffByOne, Case::Short, Case::Long, Case::Good] {
        exercise(case, true).await;
    }
}

#[tokio::test]
async fn wrong_name_or_untrusted_ca_fails_before_http() {
    for name in ["wrong.example", "localhost"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tls, server) = test_tls(name);
        let mut inner = Inner::new(vec![]);
        if name != "localhost" {
            inner.upstream.tls = tls;
        }
        let mut open = Open {
            target: format!("https://localhost:{port}").parse().unwrap(),
            ..crate::test_support::open(1, b"a")
        };
        open.headers
            .insert("authorization", "Bearer synthetic".parse().unwrap());
        let (mut receiver, mut data, _replies) = crate::test_support::receiver(Arc::new(inner), 8);
        for f in [
            Frame(OPEN, 1, open.encode().unwrap()),
            Frame::control(BODY, 1, b"\0a"),
            Frame::control(END, 1, b""),
        ] {
            receiver
                .receive(f)
                .within("receiver.receive(f)")
                .await
                .unwrap();
        }
        let (stream, _) = listener.accept().within("listener.accept()").await.unwrap();
        let mut first = [0];
        assert_eq!(stream.peek(&mut first).await.unwrap(), 1);
        assert_eq!(first, [0x16]);
        assert!(
            server
                .accept(stream)
                .within("server.accept(stream)")
                .await
                .is_err()
        );
        let Frame(tag, id, code) = data.recv().within("data.recv()").await.unwrap();
        assert_eq!(
            (tag, id, code.as_ref()),
            (
                CLOSE,
                1,
                &[crate::reason::Reason::InnerUpstreamConnect.code()][..]
            )
        );
    }
}

async fn exercise(case: Case, https: bool) {
    let (addr, mut requests) = upstream().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = listener.local_addr().unwrap();
    let body = format!(r#"{{"field":"{}","n":0}}"#, "s".repeat(48000)).into_bytes();
    let n = body.len();
    let mut open = Open {
        target: target.into(),
        path: "/v1/messages".parse().unwrap(),
        ..crate::test_support::open(2, &body)
    };
    let mut inner = Inner::new(if https { vec![] } else { vec![target] });
    let tls = https.then(|| {
        let (tls, server) = test_tls("localhost");
        inner.upstream.tls = tls;
        open.target = format!("https://localhost:{}", target.port())
            .parse()
            .unwrap();
        for (name, value) in [
            ("host", "wrong.example"),
            ("content-length", "1"),
            ("authorization", "Bearer synthetic"),
            ("x-api-key", "synthetic-key"),
            ("anthropic-version", "2023-06-01"),
        ] {
            open.headers.insert(name, value.parse().unwrap());
        }
        server
    });
    let inner = Arc::new(inner);
    let mut w = inner.store.begin(&open).unwrap().unwrap();
    w.append(&body);
    assert_eq!(w.commit().as_ref(), open.hash);
    if case == Case::Corrupt {
        crate::store::corrupt(&inner.store, 2, open.hash);
    }
    open.base = Base::Named {
        name: if case == Case::EarlyMiss {
            [88; 32]
        } else {
            open.hash
        },
        selected: true,
        replace: false,
    };
    let (mut receiver, mut data, mut replies) = crate::test_support::receiver(inner, 8);
    let id = 12;
    receiver
        .receive(Frame(OPEN, id, open.encode().unwrap()))
        .await
        .unwrap();
    let end = || Frame::control(END, id, b"");
    if case == Case::EarlyMiss {
        assert_eq!(
            replies.recv().within("replies.recv()").await.unwrap().0,
            MISS
        );
        for b in body.chunks(MAX_LITERAL) {
            receiver
                .receive(Frame(BODY, id, [&[0], b].concat().into()))
                .await
                .unwrap();
        }
        receiver
            .receive(end())
            .within("receiver.receive(end())")
            .await
            .unwrap();
        wait_while("!receiver.active.lock().unwrap().is_empty()", || {
            !receiver.active.lock().unwrap().is_empty()
        })
        .await;
        assert_eq!(
            listener.into_std().unwrap().accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(receiver.uploads.is_empty());
        assert!(replies.try_recv().is_err());
        return;
    }
    let (tx, rx) = oneshot::channel();
    let relay = tokio::spawn(relay(listener, addr, n, tx, tls));
    if case == Case::Corrupt {
        for b in body[..n - 2].chunks(MAX_LITERAL) {
            receiver
                .receive(Frame(BODY, id, [&[0], b].concat().into()))
                .await
                .unwrap();
        }
    } else {
        receiver
            .receive(copy(id, 0, n - 2))
            .within("receiver.receive(copy(id, 0, n - 2))")
            .await
            .unwrap();
    }
    rx.await.unwrap();
    if case == Case::Cancel {
        receiver
            .receive(Frame::control(CANCEL, id, b""))
            .await
            .unwrap();
    }
    let frame = match case {
        Case::Short | Case::Late => copy(id, n - 2, 1),
        Case::OffByOne => Frame::control(BODY, id, b"\x001}"),
        Case::OutOfBounds => copy(id, n - 1, 2),
        _ => copy(id, n - 2, 2),
    };
    receiver
        .receive(frame)
        .within("receiver.receive(frame)")
        .await
        .unwrap();
    if case == Case::Long {
        receiver
            .receive(Frame::control(BODY, id, b"\0 "))
            .await
            .unwrap();
    }
    receiver
        .receive(if case == Case::BadEnd {
            Frame::control(END, id, b"x")
        } else {
            end()
        })
        .await
        .unwrap();
    match case {
        Case::Good => {
            assert_eq!(
                replies.recv().within("replies.recv()").await.unwrap().0,
                READY
            );
            assert_eq!(
                replies.recv().within("replies.recv()").await.unwrap().0,
                STORED
            );
            while let Some(Frame(tag, _, payload)) = data.recv().within("data.recv()").await {
                if tag == CLOSE {
                    assert_eq!(payload.as_ref(), [OK]);
                    break;
                }
            }
        }
        Case::Cancel => {
            let Frame(tag, _, name) = replies.recv().within("replies.recv()").await.unwrap();
            assert_eq!(tag, STORED);
            assert_eq!(name.as_ref(), open.hash);
            assert_eq!(data.recv().within("data.recv()").await.unwrap().0, CLOSE);
        }
        _ => assert_eq!(
            replies.recv().within("replies.recv()").await.unwrap().0,
            MISS,
            "{case:?}"
        ),
    }
    assert_eq!(
        receiver.inner.store.errors[crate::store::Op::Read as usize]
            .iter()
            .map(|n| n.load(std::sync::atomic::Ordering::Relaxed))
            .sum::<u64>(),
        u64::from(case == Case::Corrupt),
        "{case:?}"
    );
    if case == Case::Late {
        receiver
            .receive(copy(id, n - 1, 1))
            .within("receiver.receive(copy(id, n - 1, 1))")
            .await
            .unwrap();
        receiver
            .receive(end())
            .within("receiver.receive(end())")
            .await
            .unwrap();
    }
    let (sent, completed) = relay.await.unwrap();
    if case == Case::Good {
        assert_eq!((sent, completed), (n, true));
        assert_eq!(requests.len(), 1);
        assert_eq!(requests.try_recv().unwrap(), body);
    } else {
        assert!(sent < n, "{case:?}");
        assert!(!completed, "{case:?}");
        assert!(requests.is_empty(), "{case:?}");
        assert!(data.try_recv().is_err() && replies.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn recovering_and_busy_readers_refuse_immediately() {
    let target = "127.0.0.1:0".parse().unwrap();
    let inner = Arc::new(Inner::with_store(vec![target], Store::default()));
    let (mut receiver, mut data, mut replies) = crate::test_support::receiver(inner.clone(), 8);
    let open = Open {
        target: target.into(),
        path: "/v1/messages".parse().unwrap(),
        base: Base::Ask,
        ..crate::test_support::open(2, b"a")
    };
    let _all = inner.readers.clone().try_acquire_many_owned(32).unwrap();
    for id in 1..=2 {
        let start = tokio::time::Instant::now();
        receiver
            .receive(Frame(OPEN, id, open.encode().unwrap()))
            .await
            .unwrap();
        let Frame(tag, reply_id, payload) = replies.recv().within("replies.recv()").await.unwrap();
        let code = if id == 1 {
            crate::reason::Reason::InnerRecovering.code()
        } else {
            crate::reason::Reason::InnerReaders.code()
        };
        assert_eq!((tag, reply_id, payload.as_ref()), (CLOSE, id, &[code][..]));
        assert_eq!(start.elapsed(), Duration::ZERO);
        inner.ready.store(true, Ordering::Release);
    }
    assert!(data.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn cancelled_while_waiting_for_the_last_byte_never_reserves_a_slot() {
    let (tx, mut rx) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    tx.send(Bytes::from_static(b"ab"))
        .within("tx.send(Bytes::from_static(b'ab'))")
        .await
        .unwrap();
    let mut budget = WriteBudget::Ready(Duration::from_millis(10));
    let pending = reserve_upstream(&tx, &cancel, &mut budget);
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    cancel.cancel();
    assert_eq!(rx.recv().within("rx.recv()").await.unwrap(), "ab");
    assert!(pending.within("pending to finish").await.unwrap().is_none());
}

#[tokio::test]
async fn failed_append_still_delivers_and_does_not_retire_the_base() {
    let (target, mut requests) = upstream().await;
    let inner = Arc::new(Inner::new(vec![target]));
    let body = format!(r#"{{"field":"{}"}}"#, "x".repeat(5000)).into_bytes();
    let mut open = Open {
        target: target.into(),
        path: "/v1/messages".parse().unwrap(),
        ..crate::test_support::open(2, &body)
    };
    let mut w = inner.store.begin(&open).unwrap().unwrap();
    w.append(&body);
    let stored = w.commit();
    assert_eq!(stored.as_ref(), open.hash);
    crate::store::fail_writes(&inner.store);
    let (mut receiver, mut data, mut replies) = crate::test_support::receiver(inner.clone(), 8);
    let expected = [body.as_slice(), b" "].concat();
    open.base = Base::Named {
        name: open.hash,
        selected: false,
        replace: true,
    };
    open.hash = *blake3::hash(&expected).as_bytes();
    open.size += 1;
    for f in [
        Frame(OPEN, 1, open.encode().unwrap()),
        copy(1, 0, body.len()),
        Frame::control(BODY, 1, b"\0 "),
        Frame::control(END, 1, b""),
    ] {
        receiver
            .receive(f)
            .within("receiver.receive(f)")
            .await
            .unwrap();
    }
    assert_eq!(
        replies.recv().within("replies.recv()").await.unwrap().0,
        READY
    );
    let Frame(tag, _, name) = replies.recv().within("replies.recv()").await.unwrap();
    assert_eq!(tag, STORED);
    assert!(name.is_empty());
    while let Some(Frame(tag, _, payload)) = data.recv().within("data.recv()").await {
        if tag == CLOSE {
            assert_eq!(payload.as_ref(), [OK]);
            break;
        }
    }
    assert_eq!(requests.try_recv().unwrap(), expected);
    assert!(inner.store.read(2, open.hash).is_none());
    assert_eq!(&inner.store.best(&open).unwrap()[..32], stored.as_ref());
}

#[tokio::test(start_paused = true)]
async fn full_copy_queue_waits_for_connect_then_bounds_writer_stalls() {
    let (tx, _rx) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    tx.send(Bytes::from_static(b"ab"))
        .within("tx.send(Bytes::from_static(b'ab'))")
        .await
        .unwrap();
    let (connected, handshake) = oneshot::channel();
    let mut budget = WriteBudget::Connecting(handshake);
    let pending = reserve_upstream(&tx, &cancel, &mut budget);
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(futures_util::poll!(&mut pending).is_pending());
    connected.send(Duration::from_millis(10)).unwrap();
    let start = tokio::time::Instant::now();
    assert!(matches!(
        pending.within("pending to finish").await,
        Err(Some(crate::reason::Reason::InnerUpstreamStall))
    ));
    assert_eq!(start.elapsed(), Duration::from_millis(10));
}

// Upload a small body to a plain-HTTP loopback upstream and return the
// stall limit the writer was given once the connection was ready.
async fn loopback_limit(upstream: Upstream) -> Duration {
    let (addr, mut requests) = self::upstream().await;
    let open = Open {
        target: format!("http://localhost:{}", addr.port()).parse().unwrap(),
        path: "/v1/messages".parse().unwrap(),
        ..crate::test_support::open(1, b"{}")
    };
    let (tx, rx) = mpsc::channel(1);
    let (out, _data) = mpsc::channel(8);
    let (connected, ready) = oneshot::channel();
    let budget = WaitingPool::new(crate::budget::InnerMemory::default().down);
    let request = send_upstream(open, 1, rx, &out, &budget, upstream, connected);
    let upload = async move {
        // No body can be consumed before HTTP setup signals the writer.
        let limit = ready.await.unwrap();
        tx.send(Bytes::from_static(b"{}"))
            .within("tx.send(Bytes::from_static(b'{}'))")
            .await
            .unwrap();
        limit
    };
    let (sent, limit) = tokio::join!(request, upload);
    sent.unwrap();
    assert_eq!(requests.try_recv().unwrap(), "{}");
    limit
}

// Push `items` through the rebuild's two-item queue as the rebuild does,
// to a reader that takes two items, stops for `pause`, then takes the rest.
// Returns how the writer ended and when, and how many items were read.
async fn deliver_with_reader_pause(
    limit: Duration,
    items: usize,
    pause: Duration,
) -> ((Result<(), Option<crate::reason::Reason>>, Duration), usize) {
    let (tx, mut rx) = mpsc::channel::<Bytes>(2);
    let cancel = CancellationToken::new();
    let reader = async move {
        let mut taken = 0;
        while let Some(_item) = rx.recv().await {
            taken += 1;
            if taken == 2 {
                tokio::time::sleep(pause).await;
            }
        }
        taken
    };
    let start = tokio::time::Instant::now();
    let writer = async move {
        let mut budget = WriteBudget::Ready(limit);
        let sent = async {
            for _ in 0..items {
                match reserve_upstream(&tx, &cancel, &mut budget).await? {
                    Some(permit) => permit.send(Bytes::from_static(b"piece")),
                    None => return Err(None),
                }
            }
            Ok(())
        }
        .await;
        (sent, start.elapsed())
    };
    tokio::join!(writer, reader)
}

#[tokio::test]
async fn a_loopback_upstream_that_pauses_mid_body_still_gets_the_whole_body() {
    let limit = loopback_limit(Inner::new(vec![]).upstream).await;
    assert_eq!(limit, Duration::from_secs(1));
    // A Python GC pause or a descheduled reader on a private upstream.
    tokio::time::pause();
    let ((sent, _), taken) = deliver_with_reader_pause(limit, 8, Duration::from_millis(50))
        .within("delivery past a 50 ms pause")
        .await;
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(taken, 8);
}

#[tokio::test]
async fn writer_stalls_use_the_configured_limit_for_every_upstream() {
    for ms in [1000, 275] {
        let limit = loopback_limit(Upstream::new(std::num::NonZeroU32::new(ms).unwrap())).await;
        assert_eq!(limit, Duration::from_millis(ms.into()));
        // HTTPS and public peers take the same value: nothing but the
        // configuration feeds the limit.
        tokio::time::pause();
        let ((sent, failed_at), taken) = deliver_with_reader_pause(limit, 8, 2 * limit)
            .within("a reader stopped past the limit")
            .await;
        assert!(matches!(
            sent,
            Err(Some(crate::reason::Reason::InnerUpstreamStall))
        ));
        // Two items read, two queued: the fifth waits out the limit, and
        // the writer gives up then, not when the reader resumes. The clock
        // left real time mid-millisecond and timers round up to the next.
        assert!(
            failed_at >= limit && failed_at <= limit + Duration::from_millis(1),
            "{failed_at:?}"
        );
        assert_eq!(taken, 4);
        tokio::time::resume();
    }
}

#[tokio::test]
async fn json_and_http_errors_are_literal_even_with_template_fields() {
    // Blank lines are legal trailing whitespace in a JSON body. Feeding
    // this through the SSE encoder would turn the record into START.
    for (status, mime, body) in [
        (
            "200 OK",
            "application/json",
            "{\"choices\":[{\"message\":{\"content\":\"hi\"}}]}\n\n",
        ),
        (
            "400 Bad Request",
            "application/json",
            "{\"error\":{\"choices\":[{\"content\":\"bad\"}]}}\n\n",
        ),
        (
            "503 Unavailable",
            "text/event-stream",
            "data: {\"choices\":[{\"delta\":{\"content\":\"busy\"}}]}\n\n",
        ),
    ] {
        let (socket, mut server) = tokio::io::duplex(4096);
        let reply = format!(
            "HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let respond = async {
            let mut head = vec![];
            while !head.ends_with(b"\r\n\r\n") {
                head.push(server.read_u8().within("server.read_u8()").await.unwrap());
            }
            server.write_all(reply.as_bytes()).await.unwrap();
        };
        let open = Open {
            method: http::Method::POST,
            tenant: 1,
            attempt: 0,
            session: None,
            target: "127.0.0.1:1".parse().unwrap(),
            path: "/".parse().unwrap(),
            size: 0,
            hash: [0; 32],
            points: Default::default(),
            base: Base::None,
            headers: Default::default(),
        };
        let (_, rx) = mpsc::channel(1);
        let (out, mut frames) = mpsc::channel(8);
        let budget = WaitingPool::new(crate::budget::InnerMemory::default().down);
        let (result, ()) = tokio::join!(http1(socket, open, 1, rx, &out, &budget), respond);
        result.unwrap();
        assert_eq!(frames.try_recv().unwrap().0, HEADERS);
        assert_eq!(frames.try_recv().unwrap().0, ADMIT);
        let Frame(kind, _, record) = frames.try_recv().unwrap();
        assert_eq!(kind, EVENT);
        assert_eq!(&record[..2], &[0, 0]); // sequence 0, RAW
        assert_eq!(&record[2..], body.as_bytes());
    }
}

#[tokio::test]
async fn an_empty_post_says_content_length_zero_and_an_empty_get_says_nothing() {
    for (method, expected) in [(http::Method::POST, true), (http::Method::GET, false)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let open = Open {
            method: method.clone(),
            target: format!("http://localhost:{}", listener.local_addr().unwrap().port())
                .parse()
                .unwrap(),
            size: 0,
            hash: *blake3::hash(b"").as_bytes(),
            points: Default::default(),
            ..crate::test_support::open(1, b"a")
        };
        let (_tx, rx) = mpsc::channel(1);
        let (out, _data) = mpsc::channel(8);
        let (connected, _ready) = oneshot::channel();
        let budget = WaitingPool::new(crate::budget::InnerMemory::default().down);
        let inner = Inner::new(vec![]);
        let peer = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut head = vec![];
            while !head.ends_with(b"\r\n\r\n") {
                head.push(socket.read_u8().await.unwrap());
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .unwrap();
            String::from_utf8(head).unwrap()
        };
        let (sent, head) = async {
            tokio::join!(
                send_upstream(open, 1, rx, &out, &budget, inner.upstream, connected),
                peer
            )
        }
        .within("the upstream exchange")
        .await;
        sent.unwrap();
        assert_eq!(head.contains("content-length: 0\r\n"), expected, "{head}");
        assert!(!head.contains("transfer-encoding"), "{head}");
    }
}

#[tokio::test(start_paused = true)]
async fn stage_connect_includes_tls_but_excludes_response_delay() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tls, server) = test_tls("localhost");
    let mut inner = Inner::new(vec![]);
    inner.upstream.tls = tls;
    inner.upstream.dial = Some(addr);
    let open = Open {
        target: format!("https://localhost:{}", addr.port())
            .parse()
            .unwrap(),
        size: 0,
        ..crate::test_support::open(1, b"x")
    };
    let (_tx, rx) = mpsc::channel(1);
    let (out, mut frames) = mpsc::channel(8);
    let (connected, _ready) = oneshot::channel();
    let budget = WaitingPool::new(1 << 20);
    let request = send_upstream(
        open,
        1,
        rx,
        &out,
        &budget,
        inner.upstream.clone(),
        connected,
    );
    let respond = async {
        let (tcp, _) = listener.accept().await.unwrap();
        tokio::time::advance(Duration::from_millis(19)).await;
        let mut stream = server.accept(tcp).await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n")
            .await
            .unwrap();
        tokio::time::advance(Duration::from_millis(47)).await;
        let first = status::micros();
        stream.write_all(b"x").await.unwrap();
        first
    };
    // Keep the virtual clock stationary across OS socket readiness.
    let run = async { tokio::join!(request, respond) };
    tokio::pin!(run);
    let (result, first) = async {
        loop {
            tokio::select! {r=&mut run=>break r, _=tokio::task::yield_now()=>{}}
        }
    }
    .within("TLS and delayed response")
    .await;
    result.unwrap();
    assert_eq!(frames.try_recv().unwrap().0, HEADERS);
    let Frame(ADMIT, 1, mark) = frames.try_recv().unwrap() else {
        panic!("missing first body timestamp")
    };
    assert_eq!(u64::from_le_bytes(mark[..].try_into().unwrap()), first);
    let sample = status::Sample::capture(&inner, &budget);
    let counters = status::Counters::default();
    let mut previous = status::Sample::default();
    for _ in 0..2 {
        counters.merge(&mut previous, sample);
    }
    assert_eq!(counters.connect.count(), 1);
    assert_eq!(counters.connect.snapshot()[13], 19000);
}
