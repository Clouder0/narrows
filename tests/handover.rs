//! Keep a single WAN POST alive through exec of the next worker. Drive
//! actual COPY frames so BASE, MISS, FULL, and silent literal fallbacks
//! cannot be mistaken for successful hits.
#[path = "support/server.rs"]
pub mod test_server;
use bytes::Bytes;
use http::Response;
use http_body_util::BodyExt;
use hyper_util::rt::{TokioExecutor, TokioIo};
use narrows::Body;
use rustix::process::{Pid, Signal, kill_process};
use std::{
    collections::HashMap,
    io::{self, BufRead, BufReader},
    net::SocketAddr,
    process::{Command, Stdio},
    time::Duration,
};
use test_server::{full, serve, stream};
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
    let mut open = 1i64.to_be_bytes().to_vec();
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
        open.push(0);
        op.extend_from_slice(&[1, 0, 0, 0, 0]);
        op.extend_from_slice(&(body.len() as u32).to_le_bytes());
    } else {
        open.push(0);
        op.push(0);
        op.extend_from_slice(body);
    }
    open.push(0); // below the first prefix point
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

async fn link(
    wan: &TcpListener,
    version: u8,
) -> (mpsc::Sender<Vec<u8>>, mpsc::Receiver<(u8, usize, Bytes)>) {
    let (socket, addr) = wan.accept().await.unwrap();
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
    let request = http::Request::post(format!("http://{addr}/link/v{version}"))
        .body(body)
        .unwrap();
    tx.send(vec![1, 0, 2, version, 1]).await.unwrap();
    let mut body = client.send_request(request).await.unwrap().into_body();
    let (send, mut replies) = mpsc::channel(512);
    tokio::spawn(async move {
        let _keep = client;
        let mut decoder = Decoder::new().unwrap();
        let mut bytes = vec![];
        while let Some(Ok(frame)) = body.frame().await {
            let Ok(mut chunk) = frame.into_data() else {
                continue;
            };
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
    let (tag, id, hello) = replies.recv().await.unwrap();
    assert_eq!((tag, id, &hello[..2]), (1, 0, &[version, 2][..]));
    (tx, replies)
}

// Build origin-inner at the v5 revision and pass its absolute path in
// ORIGIN_INNER_V5. This test deliberately runs two different binaries.
#[tokio::test]
#[ignore = "requires the v5 origin-inner binary"]
async fn rollback_reads_v6_prefix_literals_by_copy_on_v5() {
    let v5 = std::env::var("ORIGIN_INNER_V5").unwrap();
    let root = std::path::PathBuf::from(std::env::var_os("BADJACK_TEST_DIR").unwrap())
        .join(format!("rollback-{:032x}", rand::random::<u128>()));
    std::fs::create_dir(&root).unwrap();
    let _cleanup = scopeguard::guard(&root, |p| std::fs::remove_dir_all(p).unwrap());
    let gpu = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = gpu.local_addr().unwrap();
    serve(
        gpu,
        |req| async move { Response::new(full(req.into_body())) },
    );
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
    for (binary, version) in [(env!("CARGO_BIN_EXE_origin-inner").to_owned(), 7), (v5, 5)] {
        let wan = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let process = Command::new(binary)
            .arg(wan.local_addr().unwrap().to_string())
            .arg("--tunnel")
            .arg(&root)
            .arg(target.to_string())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut child = scopeguard::guard(process, |mut p| {
            let _ = p.kill();
            let _ = p.wait();
        });
        let mut log = BufReader::new(child.stderr.take().unwrap()).lines();
        assert!(
            log.by_ref()
                .map_while(Result::ok)
                .any(|s| s.contains("ready"))
        );
        let uuid = std::fs::read(root.join("volume")).unwrap()[..16].to_vec();
        assert_eq!(volume.get_or_insert(uuid.clone()), &uuid);
        let (tx, mut rx) = link(&wan, version).await;
        let mut bytes = upload(target, 1, &body, version == 5, "/", true);
        if version == 7 {
            // Keep OPEN, replace the literal with a raw prefix and a
            // prefix-dependent frame. v5 must recover both from disk.
            bytes.truncate(next(&bytes).unwrap().3);
            frame(3, 1, &[&[0], &prefix[..]].concat(), &mut bytes);
            frame(3, 1, &compressed, &mut bytes);
            frame(4, 1, &[], &mut bytes);
        }
        tx.send(bytes).await.unwrap();
        let mut reply = vec![];
        let mut stored = false;
        loop {
            let (tag, id, payload) = rx.recv().await.unwrap();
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
        std::fs::File::open(&root).unwrap().lock().unwrap();
    }
}

#[tokio::test]
async fn switch_with_inflight_upload_and_unfinished_response() {
    tokio::time::timeout(Duration::from_secs(20), run(false))
        .await
        .unwrap();
}
#[tokio::test]
#[ignore = "tools/loadlock only"]
async fn steady() {
    tokio::time::timeout(Duration::from_secs(30), run(true))
        .await
        .unwrap();
}

async fn run(measure: bool) {
    let root = std::path::PathBuf::from(
        std::env::var_os("BADJACK_TEST_DIR").unwrap_or_else(|| "/var/tmp".into()),
    )
    .join(format!("handover-{:032x}", rand::random::<u128>()));
    std::fs::create_dir(&root).unwrap();
    let _cleanup = scopeguard::guard(&root, |path| {
        let _ = std::fs::remove_dir_all(path);
    });
    let gpu = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = gpu.local_addr().unwrap();
    let release = tokio_util::sync::CancellationToken::new();
    let token = release.clone();
    serve(gpu, move |request| {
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
    let mut launch = if measure {
        let mut cmd = Command::new("taskset");
        cmd.args(["-c", "12,14", env!("CARGO_BIN_EXE_origin-inner")]);
        cmd
    } else {
        Command::new(env!("CARGO_BIN_EXE_origin-inner"))
    };
    let wan = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let child = launch
        .arg(wan.local_addr().unwrap().to_string())
        .arg("--tunnel")
        .arg(&root)
        .arg(target.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut child = scopeguard::guard(child, |mut p| {
        let _ = p.kill();
        let _ = p.wait();
    });
    let (lines, mut log) = mpsc::unbounded_channel();
    let stderr = child.stderr.take().unwrap();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            assert!(!line.contains("synthetic-log-canary"));
            eprintln!("{line}");
            if !line.contains("WAN lane=") && lines.send(line).is_err() {
                break;
            }
        }
    });
    assert!(log.recv().await.unwrap().contains("ready"));
    let (tx, mut rx) = link(&wan, 7).await;
    let _other = link(&wan, 7).await;
    tx.send(upload(target, 1, b"old", false, "/hold", true))
        .await
        .unwrap();
    let mut first = false;
    let mut stored = false;
    while !first || !stored {
        let (tag, id, payload) = rx.recv().await.unwrap();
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
                .await
                .unwrap();
            let mut reply = vec![];
            let mut stored = false;
            loop {
                let (tag, i, payload) = rx.recv().await.unwrap();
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
        assert!(log.recv().await.unwrap().contains("switching"));
        assert!(log.recv().await.unwrap().contains("ready"));
        assert!(successes > 320);
        println!(
            "elapsed_ms={} total={total} hits={successes} full={full} base=0 miss=0",
            t.elapsed().as_millis()
        );
    } else {
        // Exercise the real binary's refusal and stderr, including a
        // credential on both a successful and a refused OPEN.
        let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
        tx.send(upload(
            other.local_addr().unwrap(),
            99,
            b"x",
            false,
            "/refused",
            true,
        ))
        .await
        .unwrap();
        let (tag, id, code) = rx.recv().await.unwrap();
        assert_eq!((tag, id, &code[..]), (11, 99, &[2][..]));
        assert!(
            log.recv()
                .await
                .unwrap()
                .contains("refused upstream target")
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
        assert!(log.recv().await.unwrap().contains("switching"));
        assert!(log.recv().await.unwrap().contains("handover aborted"));
        assert!(!root.join("index.1").exists());
        std::fs::remove_dir(root.join("pending")).unwrap();
        tx.send(upload(target, 2, b"new", false, "/", false))
            .await
            .unwrap();
        // A round trip on the same connection proves OPEN 2 preceded SIGHUP.
        tx.send(upload(target, 3, b"old", true, "/", true))
            .await
            .unwrap();
        loop {
            let (tag, id, payload) = rx.recv().await.unwrap();
            assert_eq!(id, 3);
            assert!(matches!(tag, 5 | 8 | 10 | 11 | 13));
            if tag == 11 {
                assert_eq!(payload.as_ref(), [0]);
                break;
            }
        }
        kill_process(Pid::from_raw(child.id() as i32).unwrap(), Signal::HUP).unwrap();
        assert!(log.recv().await.unwrap().contains("switching"));
        for id in 4..=19 {
            tx.send(upload(target, id, b"new", true, "/", true))
                .await
                .unwrap();
        }
        for id in 4..=19 {
            let (tag, reply, bytes) = rx.recv().await.unwrap();
            assert_eq!((tag, reply, &bytes[..]), (11, id, &[3][..]));
        }
        tx.send(vec![4, 2, 0]).await.unwrap();
        assert!(log.recv().await.unwrap().contains("ready"));
        for id in 20..=51 {
            let body = if id < 36 { b"new" } else { b"old" };
            tx.send(upload(target, id, body, true, "/", true))
                .await
                .unwrap();
        }
        let mut responses = HashMap::new();
        let mut committed = std::collections::HashSet::new();
        let mut closed = std::collections::HashSet::new();
        while closed.len() < 33 {
            let (tag, id, payload) = rx.recv().await.unwrap();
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
    let (tag, id, bytes) = rx.recv().await.unwrap();
    assert_eq!((tag, id, &bytes[1..]), (10, 1, &b"last"[..]));
    let (tag, id, bytes) = rx.recv().await.unwrap();
    assert_eq!((tag, id, &bytes[..]), (11, 1, &[0][..]));
    assert!(log.recv().await.unwrap().contains("drained"));
}
