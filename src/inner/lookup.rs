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
            let Frame(tag, stream, _) = replies.recv().within("replies.recv()").await.unwrap();
            assert_eq!((tag, stream), (MISS, 1));
            assert!(inner.store.read(1, open.hash).is_none());
        }
    }
    assert_eq!(
        replies.recv().within("replies.recv()").await.unwrap().0,
        READY
    );
    assert_eq!(
        replies.recv().within("replies.recv()").await.unwrap().0,
        STORED
    );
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
        let Frame(tag, reply_id, payload) = replies.recv().within("replies.recv()").await.unwrap();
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
