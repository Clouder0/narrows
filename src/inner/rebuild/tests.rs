//! Test final-byte release directly, independent of connection timing.
use super::*;
use crate::test_support::Within;
fn gate() -> Gate {
    Gate {
        expected: *blake3::hash(b"abc").as_bytes(),
        remaining: 3,
        hash: blake3::Hasher::new(),
        last: None,
    }
}
#[test]
fn only_a_verified_end_releases_the_last_byte() {
    let mut good = gate();
    assert_eq!(good.accept(b"abc").unwrap(), b"ab");
    assert_eq!(good.end(b"ab").unwrap(), b'c');
    let mut wrong = gate();
    assert_eq!(wrong.accept(b"abd").unwrap(), b"ab");
    assert!(wrong.end(b"ab").is_err());
    let mut short = gate();
    short.accept(b"ab").unwrap();
    assert!(short.end(b"ab").is_err());
    assert!(gate().accept(b"abcd").is_err());
    for expected in [[0; 32], *blake3::hash(b"").as_bytes()] {
        let mut g = Gate { expected, ..gate() };
        assert_eq!(g.accept(b"abc").unwrap(), b"ab");
        assert!(g.end(b"ab").is_err());
    }
}

#[test]
fn the_digest_advances_only_on_batch_boundaries() {
    let store = crate::store::Store::default();
    for (body, valid) in [
        (b"abc", true),
        (b"xbc", false),
        (b"axc", false),
        (b"abx", false),
    ] {
        let mut gate = gate();
        let mut batch = Batch::default();
        let prefix = gate.accept(&body[..1]).unwrap();
        batch
            .push(&store, 3, &mut gate.hash, prefix, |_| unreachable!())
            .unwrap();
        assert_eq!(gate.hash.count(), 0, "queued until idle flush");
        assert_eq!(batch.take(&mut gate.hash).into_bytes(), &body[..1]);
        assert_eq!(gate.hash.count(), 1);
        let tail = gate.accept(&body[1..]).unwrap();
        batch
            .push(&store, 3, &mut gate.hash, tail, |_| unreachable!())
            .unwrap();
        assert_eq!(batch.bytes, &body[1..2]);
        assert_eq!(gate.hash.count(), 1, "tail queued when END arrives");
        let end = gate.end(&batch.bytes);
        if valid {
            assert_eq!(end.unwrap(), b'c');
        } else {
            assert_eq!(end.unwrap_err().to_string(), "END size or digest mismatch");
        }
    }
}

#[test]
fn a_cancel_hashes_the_queued_batch_before_the_new_bytes() {
    let store = crate::store::Store::default();
    let mut gate = gate();
    let mut batch = Batch::default();
    let queued = gate.accept(b"a").unwrap();
    batch
        .push(&store, 3, &mut gate.hash, queued, |_| unreachable!())
        .unwrap();
    // The upstream is cancelled while "a" is still queued.
    let after = gate.accept(b"bc").unwrap();
    batch.discard(&mut gate.hash, after);
    assert!(batch.bytes.is_empty() && batch.charge.is_none());
    assert_eq!(gate.hash.count(), 2);
    assert_eq!(gate.end(&batch.bytes).unwrap(), b'c');
}

#[test]
fn coalesced_segments_stay_charged_through_the_last_http_slice() {
    use crate::store::Store;
    let store = Store::default();
    let held = store.reserve(store.memory.work - BATCH).unwrap();
    let mut batch = Batch::default();
    let mut hash = blake3::Hasher::new();
    let mut sent = Vec::new();
    let data = vec![5; BATCH / 4];
    for _ in 0..4 {
        batch
            .push(&store, 2 * BATCH, &mut hash, &data, |bytes| {
                sent.push(bytes);
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].len(), BATCH);
    let last = sent.pop().unwrap().slice(BATCH - 1..);
    assert_eq!(
        batch.push(&store, 2 * BATCH, &mut hash, b"a", |_| unreachable!()),
        Err(Some(crate::reason::Reason::InnerRebuildMemory))
    );
    assert_eq!(batch.bytes.capacity(), 0);
    drop(last);
    batch
        .push(&store, 2 * BATCH, &mut hash, b"a", |_| unreachable!())
        .unwrap();
    assert_eq!(batch.take(&mut hash).into_bytes(), "a");
    drop(held);
    assert!(store.reserve(store.memory.work).is_some());
}

#[tokio::test(start_paused = true)]
async fn exhausted_workspace_refuses_before_lookup_even_with_free_readers() {
    let inner = Arc::new(Inner::new(vec![]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 4);
    let open = Open {
        base: Base::Ask,
        ..crate::test_support::open(1, b"a")
    };
    let blocker = inner
        .store
        .reserve(inner.store.memory.work - REBUILD - RESPONSE + 1)
        .unwrap();
    receiver
        .receive(Frame(OPEN, 1, open.encode().unwrap()))
        .await
        .unwrap();
    let Frame(tag, id, code) = replies.recv().within("replies.recv()").await.unwrap();
    assert_eq!(
        (tag, id, code.as_ref()),
        (
            CLOSE,
            1,
            &[crate::reason::Reason::InnerRebuildMemory.code()][..]
        )
    );
    assert_eq!(inner.readers.available_permits(), 32);
    drop(blocker);
    receiver
        .receive(Frame(OPEN, 2, open.encode().unwrap()))
        .await
        .unwrap();
    let Frame(tag, id, bytes) = replies.recv().within("replies.recv()").await.unwrap();
    assert_eq!((tag, id, bytes.len()), (BASE, 2, 0));
    assert!(inner.store.reserve(inner.store.memory.work).is_some());
}

#[test]
fn a_piece_crossing_the_batch_limit_fills_it_and_starts_the_next() {
    let store = crate::store::Store::default();
    let mut batch = Batch::default();
    let mut hash = blake3::Hasher::new();
    let mut sent = Vec::new();
    let data = vec![5; BATCH / 4 * 3];
    for _ in 0..2 {
        batch
            .push(&store, 2 * BATCH, &mut hash, &data, |bytes| {
                sent.push(bytes.len());
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(hash.count(), BATCH as u64);
    assert_eq!((sent, batch.bytes.len()), (vec![BATCH], BATCH / 2));
}

#[tokio::test(start_paused = true)]
async fn small_literal_uploads_reserve_half_a_rebuild_workspace() {
    let half = REBUILD / 2 + RESPONSE;
    for (size, available, admitted) in [
        (1, half, true),
        (1, half - 1, false),
        (DIRECT_UPLOAD, half, true),
        (DIRECT_UPLOAD + 1, half, false),
    ] {
        let inner = Arc::new(Inner::new(vec![]));
        let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 4);
        let open = crate::test_support::open(1, &vec![b'a'; size]);
        let blocker = inner
            .store
            .reserve(inner.store.memory.work - available)
            .unwrap();
        receiver
            .receive(Frame(OPEN, 1, open.encode().unwrap()))
            .await
            .unwrap();
        if admitted {
            crate::test_support::wait_while("the rebuild to take the whole workspace", || {
                inner.store.reserve(1).is_some()
            })
            .await;
            assert!(replies.try_recv().is_err(), "{size}");
        } else {
            if size > DIRECT_UPLOAD {
                // A large upload's window widens to its share of upload credit.
                let Frame(tag, id, more) = replies.recv().within("the GRANT").await.unwrap();
                let window = inner.store.memory.uploads / 8;
                assert_eq!((tag, id), (GRANT, 1));
                assert_eq!(more[..], ((window - INITIAL_WINDOW) as u32).to_le_bytes());
            }
            let Frame(tag, id, code) = replies.recv().within("replies.recv()").await.unwrap();
            let code = code.as_ref();
            let refused = crate::reason::Reason::InnerRebuildMemory.code();
            assert_eq!((tag, id, code), (CLOSE, 1, &[refused][..]), "{size}");
        }
        drop(blocker);
    }
}

#[tokio::test(start_paused = true)]
async fn an_empty_request_needs_a_bare_end_before_any_upstream() {
    for (tag, data) in [(END, &[1u8][..]), (BODY, &[][..])] {
        let inner = Arc::new(Inner::new(vec![]));
        let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 4);
        let open = Open {
            size: 0,
            hash: *blake3::hash(b"").as_bytes(),
            points: Default::default(),
            ..crate::test_support::open(1, b"a")
        };
        receiver
            .receive(Frame(OPEN, 1, open.encode().unwrap()))
            .await
            .unwrap();
        receiver
            .receive(Frame(tag, 1, Bytes::copy_from_slice(data)))
            .await
            .unwrap();
        let Frame(reply, id, _) = replies.recv().within("replies.recv()").await.unwrap();
        assert_eq!((reply, id), (MISS, 1), "{tag}");
    }
}

// T-480: the outer may send a granted byte at once, so a piece returns to
// the window only after its work, when its charge is released (a
// descheduled rebuild failed uploads with inner_uploads in tests/source.rs).
// The piece that crosses a quarter of the window fails its work here: the
// rebuild ends with MISS, and no GRANT may precede it. The finished rebuild
// is the end of the exchange, so a single look at the replies decides.
#[tokio::test(start_paused = true)]
async fn a_piece_returns_to_the_window_only_after_its_work() {
    let inner = Arc::new(Inner::new(vec![]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner, 8);
    let body = vec![b'a'; DIRECT_UPLOAD];
    let id = 3;
    receiver
        .receive(Frame(
            OPEN,
            id,
            crate::test_support::open(1, &body).encode().unwrap(),
        ))
        .await
        .unwrap();
    assert_eq!(receiver.uploads[&id].window.size, INITIAL_WINDOW);
    let chunks: Vec<_> = body.chunks(crate::dedup::MAX_LITERAL).collect();
    let (last, valid) = chunks.split_last().unwrap();
    let mut cost = 0;
    for b in valid {
        let data = Bytes::from([&[0], *b].concat());
        cost += crate::upload::piece_cost(&data);
        receiver.receive(Frame(BODY, id, data)).await.unwrap();
    }
    // Not an opcode: its work fails.
    let bad = Bytes::from([&[0xff], *last].concat());
    assert!(
        cost < INITIAL_WINDOW / 4 && cost + crate::upload::piece_cost(&bad) >= INITIAL_WINDOW / 4
    );
    receiver.receive(Frame(BODY, id, bad)).await.unwrap();
    let Frame(tag, reply_id, _) = replies.recv().within("the rebuild's end").await.unwrap();
    assert_eq!(
        (tag, reply_id),
        (MISS, id),
        "a GRANT came before the piece's work"
    );
}
