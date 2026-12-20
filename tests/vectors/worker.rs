//! Replay the captured WAN frames through the inner one request at a time.
//! The test dial address never appears in OPEN or the HTTP Host field.
use super::*;
use crate::store::Store;
use crate::test_support::Within;
use std::sync::atomic::Ordering::Release;

async fn upstream(listener: &TcpListener, expected: &[u8]) {
    let (socket, _) = listener.accept().within("listener.accept()").await.unwrap();
    let mut socket = tokio::io::BufReader::new(socket);
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().within("socket.read_u8()").await.unwrap());
    }
    let head = str::from_utf8(&head).unwrap().to_ascii_lowercase();
    assert!(head.contains("\r\nhost: 127.0.0.1:8123\r\n"));
    assert!(head.contains(&format!("\r\ncontent-length: {}\r\n", expected.len())));
    let mut request = vec![0; expected.len()];
    socket
        .read_exact(&mut request)
        .within("socket.read_exact(&mut request)")
        .await
        .unwrap();
    assert!(request == expected);
    let reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{SSE}",
        SSE.len()
    );
    socket.write_all(reply.as_bytes()).await.unwrap();
}

pub(super) async fn run(input: &[u8], capture: &peer::Capture) -> Body {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new_inner = || Inner::for_vectors(listener.local_addr().unwrap(), Store::for_vectors());
    let (mut inner, mut budget) = new_inner();
    let (tx, priority, queues) = crate::inner::bridge::wan_queues(inner.store.memory);
    let mut frames = Frames::default();
    frames.push(input);
    let hello = frames.next().unwrap().unwrap();
    assert_eq!(hello.bytes(), Frame::control(HELLO, 0, OUTER).bytes());
    while let Some(open) = frames.next().unwrap() {
        assert_eq!(open.0, OPEN);
        let id = open.1;
        let ask = matches!(id, 2 | 4);
        // Reuse a selected COPY after eviction, during recovery, then
        // under memory pressure. All three errors must reach the outer.
        if id == 7 {
            (inner, budget) = new_inner();
        }
        inner.ready.store(id != 8, Release);
        let (output, mut replies) = mpsc::channel(32);
        let mut worker = Receiver::new(inner.clone(), output.clone(), output);
        let _held = if id == 9 {
            let held = budget
                .take(inner.store.memory.uploads, (32 << 20) - 1)
                .unwrap();
            tokio::time::pause();
            let (report, mut sample) = mpsc::channel(1);
            let load = async {
                tokio::select! {
                    _ = worker.load_reports(report) => unreachable!(),
                    r = sample.recv() => r.unwrap(),
                }
            }
            .within("a LOAD sample")
            .await;

            tokio::time::resume();
            assert_eq!(
                load.bytes().as_ref(),
                [14, 0, 12, 0, 0, 0, 0, 255, 255, 255, 1, 0, 0, 0, 0]
            );
            priority.try_send(load.into()).unwrap();
            Some(held)
        } else {
            None
        };
        worker
            .receive(open)
            .within("worker.receive(open)")
            .await
            .unwrap();
        if !ask {
            loop {
                let f = frames.next().unwrap().unwrap();
                let end = f.0 == END;
                worker.receive(f).within("worker.receive(f)").await.unwrap();
                if end {
                    break;
                }
            }
        }
        if id == 1 {
            let cancel = frames.next().unwrap().unwrap();
            assert_eq!(cancel.0, CANCEL);
            worker
                .receive(cancel)
                .within("worker.receive(cancel)")
                .await
                .unwrap();
        }
        loop {
            let frame = replies.recv().within("replies.recv()").await.unwrap();
            assert_eq!(frame.1, id);
            let tag = frame.0;
            if tag == CLOSE {
                let expected = match id {
                    1 => crate::reason::Reason::InnerTarget.code(),
                    8 => crate::reason::Reason::InnerRecovering.code(),
                    9 => crate::reason::Reason::InnerUploads.code(),
                    _ => 0,
                };
                assert_eq!(frame.2.as_ref(), [expected]);
            }
            // Strip local worker instrumentation as the bridge does.
            let frame = match tag {
                ADMIT => continue,
                READY => Frame::control(READY, id, &[]),
                _ => frame,
            };
            match tag {
                READY | STORED | BASE | MISS | GRANT => priority.try_send(frame.into()).unwrap(),
                HEADERS | EVENT | CLOSE => tx.try_send(frame.into()).unwrap(),
                _ => panic!("unexpected worker frame {tag}"),
            }
            // Hold the response until STORED so the order cannot depend on disk speed.
            if tag == STORED {
                upstream(
                    &listener,
                    if id == 3 {
                        &capture.first
                    } else {
                        &capture.next
                    },
                )
                .await;
            }
            if matches!(tag, BASE | MISS | CLOSE) {
                break;
            }
        }
    }
    drop((tx, priority));
    downstream(queues, Compression::default(), Some(inner.store.volume))
}
