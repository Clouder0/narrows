//! Exercise COPY and BASE through the receiver without the WAN transport.
use super::*;
use crate::test_support::Within;
use crate::upload::digest_body;
#[tokio::test]
async fn receiver_streams_a_multi_chunk_copy_and_commits_the_verified_result() {
    let (target, mut requests, server) = crate::test_support::upstream(1).await;
    let mut body = vec![0; 90000];
    blake3::Hasher::new().finalize_xof().fill(&mut body);
    let mut open = Open {
        session: Some(9),
        target: target.into(),
        ..crate::test_support::open(1, &body)
    };
    let inner = Arc::new(Inner::new(vec![target]));
    let mut write = inner.store.begin(&open).unwrap().unwrap();
    write.append(&body);
    write.commit();
    let (mut rx, _data, mut replies) = crate::test_support::receiver(inner.clone(), 8);
    let prefix = [b"new".as_slice(), &body[10..], b"gap"].concat();
    let suffix = &body[80000..85000];
    let expected = [&prefix[..], suffix].concat();
    let mut ctx = zstd::zstd_safe::CCtx::default();
    ctx.ref_prefix(&prefix[prefix.len() - LIT_PREFIX..])
        .unwrap();
    let mut lit = vec![2; 256];
    let n = ctx.compress2(&mut lit[1..], suffix).unwrap();
    lit.truncate(n + 1);
    open.base = Base::Named {
        name: open.hash,
        replace: true,
        selected: false,
    };
    (open.hash, open.points) = digest_body(&expected);
    open.size = expected.len();

    let mut copy = vec![1];
    copy.extend_from_slice(&10u32.to_le_bytes());
    copy.extend_from_slice(&89990u32.to_le_bytes());
    // Changing COPY's source still yields valid zstd, but different
    // reconstructed bytes. No READY, commit or complete HTTP body.
    let mut wrong = copy.clone();
    wrong[1] = 9;
    for (id, source) in [(1, wrong), (2, copy)] {
        for frame in [
            Frame(OPEN, id, open.encode().unwrap()),
            Frame::control(BODY, id, b"\0new"),
            Frame(BODY, id, source.into()),
            Frame::control(BODY, id, b"\0gap"),
            Frame(BODY, id, lit.clone().into()),
            Frame::control(END, id, &[]),
        ] {
            rx.receive(frame).within("rx.receive(frame)").await.unwrap();
        }
        if id == 1 {
            let Frame(tag, stream, _) = crate::test_support::reply(&mut replies).await;
            assert_eq!((tag, stream), (MISS, 1));
            assert!(inner.store.read(1, open.hash).is_none());
        }
    }
    assert_eq!(crate::test_support::reply(&mut replies).await.0, READY);
    assert_eq!(crate::test_support::reply(&mut replies).await.0, STORED);
    assert_eq!(inner.store.read(1, open.hash).unwrap(), expected);
    assert_eq!(
        requests
            .recv()
            .within("the upstream request")
            .await
            .unwrap(),
        expected
    );
    server.abort();
}

#[tokio::test]
async fn stale_name_returns_scoped_base_then_miss_without_upstream() {
    let target: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let body = vec![42; 90000];
    let mut open = Open {
        session: Some(9),
        target: target.into(),
        ..crate::test_support::open(1, &body)
    };
    let inner = Arc::new(Inner::new(vec![target]));
    let mut write = inner.store.begin(&open).unwrap().unwrap();
    write.append(&body);
    write.commit();
    let (mut rx, mut data, mut replies) = crate::test_support::receiver(inner, 8);
    let saved = open.hash;
    for (i, (tenant, name, selected)) in
        [(2, saved, false), (1, [9; 32], false), (1, [9; 32], true)]
            .into_iter()
            .enumerate()
    {
        let id = 1 + i as u64;
        open.tenant = tenant;
        open.base = Base::Named {
            name,
            replace: false,
            selected,
        };
        rx.receive(Frame(OPEN, id, open.encode().unwrap()))
            .await
            .unwrap();
        let Frame(tag, reply_id, payload) = crate::test_support::reply(&mut replies).await;
        assert_eq!((tag, reply_id), (if selected { MISS } else { BASE }, id));
        if tenant == 1 && !selected {
            assert_eq!(payload[..32], saved);
        } else {
            assert!(payload.is_empty());
        }
        rx.receive(Frame::control(BODY, id, b"late"))
            .within("rx.receive(Frame::control(BODY, id, b'late'))")
            .await
            .unwrap();
        rx.receive(Frame::control(END, id, &[]))
            .within("rx.receive(Frame::control(END, id, &[]))")
            .await
            .unwrap();
        assert!(rx.uploads.is_empty() && data.try_recv().is_err() && replies.try_recv().is_err());
    }
}

// A JSON array of strings drawn from a small vocabulary, so that relay
// literals match into their prefix as conversation text does, and so
// that fingerprint parts can be COPYed.
fn text(seed: u8, n: usize) -> Vec<String> {
    const WORDS: [&str; 16] = [
        "let", "match", "self", "bytes", "record", "frame", "prefix", "store", "fn", "return",
        "Some", "None", "error", "window", "copy", "literal",
    ];
    let mut raw = vec![0; n * 700];
    blake3::Hasher::new()
        .update(&[seed])
        .finalize_xof()
        .fill(&mut raw);
    raw.chunks(700)
        .map(|c| {
            c.iter()
                .map(|b| WORDS[(b & 15) as usize])
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

// Send one relay-encoded upload as the outer would, within the window.
// Return the relay's compressed literal payloads and the STORED name.
async fn relay(
    rx: &mut Receiver,
    replies: &mut mpsc::Receiver<Frame>,
    id: u64,
    open: &Open,
    body: &[u8],
    plan: crate::dedup::Plan,
) -> (Vec<Vec<u8>>, Bytes) {
    // One chunk: every literal frame but the last is 16,383 bytes long.
    let chunks = [Bytes::copy_from_slice(body)];
    let upload = crate::upload::Upload::encode(id, open, &chunks, plan).unwrap();
    rx.receive(Frame(OPEN, id, open.encode().unwrap()))
        .within("OPEN")
        .await
        .unwrap();
    let mut credit = INITIAL_WINDOW;
    let mut others = vec![];
    let mut frames = Frames::default();
    let mut packed = vec![];
    for block in upload.body {
        frames.push(&block.bytes);
        while let Some(frame) = frames.next().unwrap() {
            let cost = crate::upload::piece_cost(&frame.2);
            while credit < cost {
                let f = replies.recv().within("a GRANT").await.unwrap();
                match f.0 {
                    GRANT => credit += u32::from_le_bytes(f.2[..4].try_into().unwrap()) as usize,
                    _ => others.push(f),
                }
            }
            credit -= cost;
            if frame.0 == BODY && frame.2[0] == crate::dedup::LIT_ZSTD {
                packed.push(frame.2[1..].to_vec());
            }
            rx.receive(frame).within("BODY").await.unwrap();
        }
    }
    while others.len() < 2 {
        others.push(crate::test_support::reply(replies).await);
    }
    let tags: Vec<_> = others.iter().map(|f| f.0).collect();
    assert_eq!(tags, [READY, STORED]);
    (packed, others.pop().unwrap().2)
}

// A cold upload keeps the relay's frames, re-compressing only those whose
// prefix reaches into the previous record: two per 1 MiB boundary, one
// of them split by it. Each record decodes alone. An edited body then
// COPYs from it; a literal after COPY is re-compressed without COPY bytes.
// A shorter prefix often encodes the same bytes, so store::tests::literals
// pins which frames are re-encoded; this checks the real encoder and worker.
#[tokio::test]
async fn relay_frames_are_journaled_as_sent_and_each_record_decodes_alone() {
    use crate::dedup::Plan;
    let (target, mut requests, server) = crate::test_support::upstream(2).await;
    let inner = Arc::new(Inner::new(vec![target]));
    let (mut rx, _data, mut replies) = crate::test_support::receiver(inner.clone(), 64);
    let mut strings = text(0, 790);
    let body = serde_json::to_vec(&strings).unwrap();
    assert!((3 << 20..4 << 20).contains(&body.len()));
    let open = Open {
        target: target.into(),
        ..crate::test_support::open(1, &body)
    };
    let (packed, name) = relay(
        &mut rx,
        &mut replies,
        1,
        &open,
        &body,
        Plan::literal(body.len()),
    )
    .await;
    assert_eq!(name.as_ref(), open.hash);
    assert_eq!(requests.recv().within("upstream").await.unwrap(), body);
    let records = inner.store.records_for_test(1, open.hash);
    assert_eq!(records.len(), 4);
    let mut kept = 0;
    let mut joined = vec![];
    for (range, pieces) in &records {
        joined.extend_from_slice(range);
        kept += pieces.iter().filter(|p| packed.contains(p)).count();
    }
    assert!(joined == body);
    // 3 boundaries, each costing the frame it splits and the next one.
    assert!(
        packed.len() - kept <= 3 * 2,
        "{kept} of {} frames",
        packed.len()
    );
    assert!(inner.store.read(1, open.hash).unwrap() == body);

    // Long enough to compress, against a wire prefix of COPYed bytes.
    strings.insert(400, text(1, 1).remove(0));
    let edited = serde_json::to_vec(&strings).unwrap();
    let (hash, points, parts) =
        crate::upload::scan(std::slice::from_ref(&Bytes::from(edited.clone()))).unwrap();
    let plan = Plan::choose(
        hash,
        &parts,
        Some((open.hash, crate::fingerprint(&body).unwrap())),
        false,
    );
    assert!(matches!(plan.base, Base::Named { .. }) && plan.lit < 8000);
    let next = Open {
        hash,
        points,
        size: edited.len(),
        base: plan.base,
        ..open.clone()
    };
    let (_, name) = relay(&mut rx, &mut replies, 2, &next, &edited, plan).await;
    assert_eq!(name.as_ref(), hash);
    assert!(requests.recv().within("upstream").await.unwrap() == edited);
    let joined: Vec<u8> = inner
        .store
        .records_for_test(1, hash)
        .into_iter()
        .flat_map(|(range, _)| range.to_vec())
        .collect();
    assert!(joined == edited);
    server.abort();
}
