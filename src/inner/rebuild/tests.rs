//! Test final-byte release directly, independent of connection timing.
use super::*;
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
    assert_eq!(good.end().unwrap(), b'c');
    let mut wrong = gate();
    assert_eq!(wrong.accept(b"abd").unwrap(), b"ab");
    assert!(wrong.end().is_err());
    let mut short = gate();
    short.accept(b"ab").unwrap();
    assert!(short.end().is_err());
    assert!(gate().accept(b"abcd").is_err());
    for expected in [[0; 32], *blake3::hash(b"").as_bytes()] {
        let mut g = Gate { expected, ..gate() };
        assert_eq!(g.accept(b"abc").unwrap(), b"ab");
        assert!(g.end().is_err());
    }
}

#[test]
fn coalesced_segments_stay_charged_through_the_last_http_slice() {
    use crate::store::{Store, WORK_BYTES};
    let store = Store::default();
    let held = store.reserve(WORK_BYTES - BATCH).unwrap();
    let mut batch = Batch::default();
    let mut sent = Vec::new();
    let data = vec![5; BATCH / 4];
    for _ in 0..4 {
        batch
            .push(&store, 2 * BATCH, &data, |bytes| {
                sent.push(bytes);
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].len(), BATCH);
    let last = sent.pop().unwrap().slice(BATCH - 1..);
    assert_eq!(
        batch.push(&store, 2 * BATCH, b"a", |_| unreachable!()),
        Err(FULL)
    );
    assert_eq!(batch.bytes.capacity(), 0);
    drop(last);
    batch
        .push(&store, 2 * BATCH, b"a", |_| unreachable!())
        .unwrap();
    assert_eq!(batch.take(), "a");
    drop(held);
    assert!(store.reserve(WORK_BYTES).is_some());
}

#[tokio::test(start_paused = true)]
async fn exhausted_workspace_refuses_before_lookup_even_with_free_readers() {
    use crate::store::WORK_BYTES;
    let inner = Arc::new(Inner::new(vec![]));
    let (mut receiver, _data, mut replies) = crate::test_support::receiver(inner.clone(), 4);
    let open = Open {
        base: Base::Ask,
        ..crate::test_support::open(1, b"a")
    };
    let blocker = inner
        .store
        .reserve(WORK_BYTES - REBUILD - RESPONSE + 1)
        .unwrap();
    receiver
        .receive(Frame(OPEN, 1, open.encode().unwrap()))
        .await
        .unwrap();
    let Frame(tag, id, code) = replies.recv().await.unwrap();
    assert_eq!((tag, id, code.as_ref()), (CLOSE, 1, &[FULL][..]));
    assert_eq!(inner.readers.available_permits(), 32);
    drop(blocker);
    receiver
        .receive(Frame(OPEN, 2, open.encode().unwrap()))
        .await
        .unwrap();
    let Frame(tag, id, bytes) = replies.recv().await.unwrap();
    assert_eq!((tag, id, bytes.len()), (BASE, 2, 0));
    assert!(inner.store.reserve(WORK_BYTES).is_some());
}
