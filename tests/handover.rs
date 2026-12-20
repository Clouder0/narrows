//! Keep a single WAN POST alive through exec of the next worker. Drive
//! actual COPY frames so BASE, MISS, FULL, and silent literal fallbacks
//! cannot be mistaken for successful hits.
pub mod support;
use bytes::Bytes;
use http::Response;
use http_body_util::BodyExt;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustix::process::{Pid, Signal, kill_process};
use std::{
    collections::HashMap,
    io::{self, BufRead, BufReader},
    net::SocketAddr,
};
use support::server::{full, serve, stream};
use support::{Within, wait_while};
use tokio::{net::TcpListener, sync::mpsc};
use zstd::stream::raw::{Decoder, Operation};

fn number(mut n: usize, out: &mut Vec<u8>) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
fn put(b: &[u8], out: &mut Vec<u8>) {
    number(b.len(), out);
    out.extend_from_slice(b);
}
fn frame(tag: u8, id: usize, bytes: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    number(id, out);
    put(bytes, out);
}

fn upload(
    target: SocketAddr,
    id: usize,
    body: &[u8],
    copy: bool,
    path: &str,
    end: bool,
) -> Vec<u8> {
    let mut open = 1i64.to_le_bytes().to_vec();
    open.extend_from_slice(&(id as u64).to_le_bytes());
    open.push(0);
    put(format!("http://{target}").as_bytes(), &mut open);
    put(b"POST", &mut open);
    put(path.as_bytes(), &mut open);
    number(body.len(), &mut open);
    let name = blake3::hash(body);
    open.extend_from_slice(name.as_bytes());
    let mut op = vec![];
    if copy {
        open.push(2);
        open.extend_from_slice(name.as_bytes());
        op.extend_from_slice(&[1, 0, 0, 0, 0]);
        op.extend_from_slice(&(body.len() as u32).to_le_bytes());
    } else {
        open.push(0);
        op.push(0);
        op.extend_from_slice(body);
    }
    if matches!(path, "/hold" | "/refused") {
        put(b"authorization", &mut open);
        put(b"Bearer synthetic-log-canary", &mut open);
        put(b"x-api-key", &mut open);
        put(b"synthetic-log-canary", &mut open);
    }
    let mut out = vec![];
    frame(2, id, &open, &mut out);
    frame(3, id, &op, &mut out);
    if end {
        frame(4, id, &[], &mut out);
    }
    out
}

fn next(buf: &[u8]) -> Option<(u8, usize, Bytes, usize)> {
    let mut i = 1;
    let mut number = || {
        let mut n = 0;
        for shift in (0..63).step_by(7) {
            let b = *buf.get(i)?;
            i += 1;
            n |= ((b & 127) as usize) << shift;
            if b < 128 {
                return Some(n);
            }
        }
        panic!()
    };
    let id = number()?;
    let len = number()?;
    let data = buf.get(i..i + len)?;
    Some((buf[0], id, Bytes::copy_from_slice(data), i + len))
}

async fn link(wan: &TcpListener) -> (mpsc::Sender<Vec<u8>>, mpsc::Receiver<(u8, usize, Bytes)>) {
    let (socket, addr) = wan.accept().within("wan.accept()").await.unwrap();
    let (mut client, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(socket))
            .await
            .unwrap();
    tokio::spawn(connection);
    let (tx, mut requests) = mpsc::channel::<Vec<u8>>(64);
    let body = stream(async_stream::stream! {
        while let Some(bytes)=requests.recv().await {
            yield Ok::<_,io::Error>(Bytes::from(bytes));
        }
    });
    let request = http::Request::post(format!("http://{addr}/narrows/v1"))
        .body(body)
        .unwrap();
    let mut hello = vec![1, 0, 9];
    hello.extend(support::hello(1));
    tx.send(hello)
        .within("the WAN request body to take HELLO")
        .await
        .unwrap();
    let mut body = client.send_request(request).await.unwrap().into_body();
    let (send, mut replies) = mpsc::channel(512);
    tokio::spawn(async move {
        let _keep = client;
        let mut decoder = Decoder::new().unwrap();
        let mut bytes = vec![];
        // The 28-byte HELLO precedes the zstd stream.
        let mut raw = 28;
        while let Some(Ok(frame)) = body.frame().await {
            let Ok(mut chunk) = frame.into_data() else {
                continue;
            };
            let n = raw.min(chunk.len());
            bytes.extend_from_slice(&chunk.split_to(n));
            raw -= n;
            let mut out = vec![0; 65536];
            while !chunk.is_empty() {
                let step = decoder.run_on_buffers(&chunk, &mut out).unwrap();
                bytes.extend_from_slice(&out[..step.bytes_written]);
                chunk = chunk.slice(step.bytes_read..);
            }
            while let Some((tag, id, payload, n)) = next(&bytes) {
                if tag == 14 {
                    assert_eq!((id, payload.len()), (0, 12));
                    bytes.drain(..n);
                    continue;
                }
                // These responses fit in single-byte sequence numbers.
                let payload = if tag == 10 {
                    payload.slice(1..)
                } else {
                    payload
                };
                if send.send((tag, id, payload)).await.is_err() {
                    return;
                }
                bytes.drain(..n);
            }
        }
    });
    let (tag, id, hello) = replies.recv().within("the inner HELLO").await.unwrap();
    assert_eq!((tag, id, &hello[..9]), (1, 0, &support::hello(2)[..]));
    (tx, replies)
}

#[tokio::test]
async fn restart_reads_prefix_literals_by_copy() {
    let dir = support::Temp::create();
    let root = &dir.0;
    let upstream = support::listener().await;
    let target = upstream.local_addr().unwrap();
    serve(upstream, |req| async move {
        Response::new(full(req.into_body()))
    });
    let mut prefix = [0; 1024];
    blake3::Hasher::new().finalize_xof().fill(&mut prefix);
    let body = prefix.repeat(2);
    let mut dict = zstd::zstd_safe::CCtx::default();
    dict.ref_prefix(&prefix).unwrap();
    let mut compressed = vec![2; 1024];
    let len = dict.compress2(&mut compressed[1..], &body[1024..]).unwrap();
    assert!(len < 64);
    compressed.truncate(1 + len);
    let mut volume = None;
    for restart in [false, true] {
        let binary = env!("CARGO_BIN_EXE_narrows");
        let wan = support::listener().await;
        let mut child = support::start_inner(binary, wan.local_addr().unwrap(), root, target);
        let log = support::Lines::new(child.stderr.take().unwrap(), |_| {});
        log.find("ready");
        let uuid = std::fs::read(root.join("volume")).unwrap()[4..20].to_vec();
        assert_eq!(volume.get_or_insert(uuid.clone()), &uuid);
        let (tx, mut rx) = link(&wan).await;
        let mut bytes = upload(target, 1, &body, restart, "/", true);
        if !restart {
            // Keep OPEN, replace the literal with a raw prefix and a
            // prefix-dependent frame. Restart must recover both from disk.
            bytes.truncate(next(&bytes).unwrap().3);
            frame(3, 1, &[&[0], &prefix[..]].concat(), &mut bytes);
            frame(3, 1, &compressed, &mut bytes);
            frame(4, 1, &[], &mut bytes);
        }
        tx.send(bytes)
            .within("the WAN request body to take an upload")
            .await
            .unwrap();
        let mut reply = vec![];
        let mut stored = false;
        loop {
            let (tag, id, payload) = rx.recv().within("rx.recv()").await.unwrap();
            assert_eq!(id, 1);
            match tag {
                5 | 13 => {}
                8 => {
                    assert_eq!(payload.as_ref(), blake3::hash(&body).as_bytes());
                    stored = true;
                }
                10 => reply.extend_from_slice(&payload[1..]),
                11 => {
                    assert_eq!(payload.as_ref(), [0]);
                    assert!(stored && reply == body);
                    break;
                }
                _ => panic!("unexpected {tag}"),
            }
        }
        drop(child);
        // Wait for the worker to see socket EOF and release the volume.
        let volume = std::fs::File::open(root).unwrap();
        wait_while("the volume lock held", || volume.try_lock().is_err()).await;
    }
}

#[tokio::test]
async fn switch_with_inflight_upload_and_unfinished_response() {
    run(false).await;
}
#[tokio::test]
#[ignore = "manual throughput measurement"]
async fn steady() {
    run(true).await;
}

async fn run(measure: bool) {
    let dir = support::Temp::create();
    let root = &dir.0;
    let upstream = support::listener().await;
    let target = upstream.local_addr().unwrap();
    let release = tokio_util::sync::CancellationToken::new();
    let token = release.clone();
    serve(upstream, move |request| {
        let release = token.clone();
        async move {
            let (parts, body) = request.into_parts();
            Response::new(if parts.uri.path() == "/hold" {
                assert_eq!(&body[..], b"old");
                stream(async_stream::stream! {
                    yield Ok::<_,io::Error>(Bytes::from_static(b"first"));
                    release.cancelled().await;
                    yield Ok::<_,io::Error>(Bytes::from_static(b"last"));
                })
            } else {
                full(body)
            })
        }
    });
    let wan = support::listener().await;
    let mut child = support::start_inner(
        env!("CARGO_BIN_EXE_narrows"),
        wan.local_addr().unwrap(),
        root,
        target,
    );
    let (lines, mut log) = mpsc::unbounded_channel();
    let stderr = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            assert!(!line.contains("synthetic-log-canary"));
            eprintln!("{line}");
            // Refusals during the switch are asserted by their CLOSE codes.
            if !line.contains("WAN lane=")
                && !line.contains("reason=inner_recovering")
                && !line.contains("start role=")
                && !line.contains("capacity role=")
                && !line.contains("config reload")
                && lines.send(line).is_err()
            {
                break;
            }
        }
    });
    assert!(
        log.recv()
            .within("a log line")
            .await
            .unwrap()
            .contains("ready")
    );
    let (tx, mut rx) = link(&wan).await;
    let _other = link(&wan).await;
    tx.send(upload(target, 1, b"old", false, "/hold", true))
        .within("the WAN request body to take an upload")
        .await
        .unwrap();
    let mut first = false;
    let mut stored = false;
    while !first || !stored {
        let (tag, id, payload) = rx.recv().within("rx.recv()").await.unwrap();
        assert_eq!(id, 1);
        match tag {
            8 => {
                assert_eq!(payload.as_ref(), blake3::hash(b"old").as_bytes());
                stored = true;
            }
            10 => {
                assert_eq!(&payload[1..], b"first");
                first = true;
            }
            5 | 13 => {}
            _ => panic!("unexpected {tag}"),
        }
    }
    if measure {
        let mut full = 0;
        let mut successes = 0;
        let mut total = 0;
        let t = std::time::Instant::now();
        for id in 2..=641 {
            if id == 320 {
                kill_process(Pid::from_raw(child.id() as i32).unwrap(), Signal::HUP).unwrap();
            }
            tx.send(upload(target, id, b"old", true, "/", true))
                .within("the WAN request body to take an upload")
                .await
                .unwrap();
            let mut reply = vec![];
            let mut stored = false;
            loop {
                let (tag, i, payload) = rx.recv().within("rx.recv()").await.unwrap();
                assert_eq!(i, id);
                match tag {
                    5 | 13 => {}
                    8 => {
                        assert_eq!(payload.as_ref(), blake3::hash(b"old").as_bytes());
                        stored = true;
                    }
                    10 => reply.extend_from_slice(&payload[1..]),
                    11 => {
                        total += 1;
                        if payload.as_ref() == [3] {
                            assert!(reply.is_empty() && !stored && id >= 320);
                            full += 1;
                        } else {
                            assert_eq!(payload.as_ref(), [0]);
                            assert!(stored);
                            assert_eq!(reply, b"old");
                            successes += 1;
                        }
                        break;
                    }
                    _ => panic!("unexpected {tag}"),
                }
            }
        }
        assert!(
            log.recv()
                .within("a log line")
                .await
                .unwrap()
                .contains("switching")
        );
        assert!(
            log.recv()
                .within("a log line")
                .await
                .unwrap()
                .contains("ready")
        );
        assert!(successes > 320);
        println!(
            "elapsed_ms={} total={total} hits={successes} full={full} base=0 miss=0",
            t.elapsed().as_millis()
        );
    } else {
        // Exercise the real binary's refusal and stderr, including a
        // credential on both a successful and a refused OPEN.
        let other = support::listener().await;
        tx.send(upload(
            other.local_addr().unwrap(),
            99,
            b"x",
            false,
            "/refused",
            true,
        ))
        .within("the WAN request body to take an upload")
        .await
        .unwrap();
        let (tag, id, code) = rx.recv().within("rx.recv()").await.unwrap();
        // Refused by the allowlist: inner_target.
        assert_eq!((tag, id, &code[..]), (11, 99, &[0x2b][..]));
        assert!(
            log.recv()
                .within("a log line")
                .await
                .unwrap()
                .contains(" outcome=refused reason=inner_target ")
        );
        assert_eq!(
            other.into_std().unwrap().accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        // Fail the atomic checkpoint replacement on the first attempt.
        // The old generation must continue serving, including the held
        // response. Then perform the real switch on the same connection.
        std::fs::create_dir(root.join("pending")).unwrap();
        kill_process(Pid::from_raw(child.id() as i32).unwrap(), Signal::HUP).unwrap();
        assert!(
            log.recv()
                .within("a log line")
                .await
                .unwrap()
                .contains("switching")
        );
        assert!(
            log.recv()
                .within("a log line")
                .await
                .unwrap()
                .contains("handover aborted")
        );
        assert!(!root.join("index.1").exists());
        std::fs::remove_dir(root.join("pending")).unwrap();
        tx.send(upload(target, 2, b"new", false, "/", false))
            .within("the WAN request body to take an upload")
            .await
            .unwrap();
        // A round trip on the same connection proves OPEN 2 preceded SIGHUP.
        tx.send(upload(target, 3, b"old", true, "/", true))
            .within("the WAN request body to take an upload")
            .await
            .unwrap();
        loop {
            let (tag, id, payload) = rx.recv().within("rx.recv()").await.unwrap();
            assert_eq!(id, 3);
            assert!(matches!(tag, 5 | 8 | 10 | 11 | 13));
            if tag == 11 {
                assert_eq!(payload.as_ref(), [0]);
                break;
            }
        }
        kill_process(Pid::from_raw(child.id() as i32).unwrap(), Signal::HUP).unwrap();
        assert!(
            log.recv()
                .within("a log line")
                .await
                .unwrap()
                .contains("switching")
        );
        for id in 4..=19 {
            tx.send(upload(target, id, b"new", true, "/", true))
                .within("the WAN request body to take an upload")
                .await
                .unwrap();
        }
        for id in 4..=19 {
            let (tag, reply, bytes) = rx.recv().within("rx.recv()").await.unwrap();
            // CLOSE inner_recovering.
            assert_eq!((tag, reply, &bytes[..]), (11, id, &[0x20][..]));
        }
        tx.send(vec![4, 2, 0])
            .within("tx.send(vec![4, 2, 0])")
            .await
            .unwrap();
        assert!(
            log.recv()
                .within("a log line")
                .await
                .unwrap()
                .contains("ready")
        );
        for id in 20..=51 {
            let body = if id < 36 { b"new" } else { b"old" };
            tx.send(upload(target, id, body, true, "/", true))
                .within("the WAN request body to take an upload")
                .await
                .unwrap();
        }
        let mut responses = HashMap::new();
        let mut committed = std::collections::HashSet::new();
        let mut closed = std::collections::HashSet::new();
        while closed.len() < 33 {
            let (tag, id, payload) = rx.recv().within("rx.recv()").await.unwrap();
            assert!(id == 2 || (20..=51).contains(&id));
            let body = if id < 36 { b"new" } else { b"old" };
            match tag {
                5 | 13 => {}
                8 => {
                    assert_eq!(payload.as_ref(), blake3::hash(body).as_bytes());
                    assert!(committed.insert(id));
                }
                10 => responses
                    .entry(id)
                    .or_insert_with(Vec::new)
                    .extend_from_slice(&payload[1..]),
                11 => {
                    assert_eq!(payload.as_ref(), [0]);
                    assert_eq!(responses[&id], body);
                    assert!(committed.contains(&id));
                    assert!(closed.insert(id));
                }
                _ => panic!("extra BASE/MISS or unexpected tag={tag} id={id}"),
            }
        }
    }
    assert!(root.join("index.1").exists());
    release.cancel();
    let (tag, id, bytes) = rx.recv().within("rx.recv()").await.unwrap();
    assert_eq!((tag, id, &bytes[1..]), (10, 1, &b"last"[..]));
    let (tag, id, bytes) = rx.recv().within("rx.recv()").await.unwrap();
    assert_eq!((tag, id, &bytes[..]), (11, 1, &[0][..]));
    assert!(
        log.recv()
            .within("a log line")
            .await
            .unwrap()
            .contains("drained")
    );
}
