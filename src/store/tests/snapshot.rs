//! Hold a real checkpoint between the index freeze and writing head ends.
use super::*;
use std::sync::{Barrier, Once, atomic::AtomicUsize};

// Per-store barriers keep unrelated tests independent. Even a writer
// that never parks (broken can_edit) releases the snapshot on exit.
pub(in crate::store) struct Cut {
    start: Barrier,
    resume: Barrier,
    release: Once,
    committed: AtomicUsize,
    parked_at: AtomicUsize,
}

impl Cut {
    pub(in crate::store) fn frozen(&self) {
        self.start.wait();
        self.resume.wait();
        self.parked_at.store(self.committed.load(Relaxed), Relaxed);
    }

    pub(in crate::store) fn waiting(&self) {
        self.release.call_once(|| {
            self.resume.wait();
        });
    }
}

#[test]
fn checkpoint_replays_frozen_head_and_parks_the_next_writer() {
    // A two-key edit fits exactly at 4094 and must park at 4095.
    for singles in [4094, 4095] {
        replay_after_cut(singles);
    }
}

fn replay_after_cut(singles: u32) {
    let dir = Temp::create();
    let mut store = simulated(&dir.0, 0);
    let original = save(&store, 3, &[7; 4096]);
    store.cut = Some(Cut {
        start: Barrier::new(2),
        resume: Barrier::new(2),
        release: Once::new(),
        committed: AtomicUsize::new(0),
        parked_at: AtomicUsize::new(0),
    });
    let cut = store.cut.as_ref().unwrap();
    let mut later = Vec::new();
    let (replacement, tail) = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            cut.start.wait();
            let _release = scopeguard::guard((), |_| cut.waiting());
            for i in 0..singles {
                later.push(save(&store, 3, &i.to_le_bytes()).hash);
                cut.committed.fetch_add(1, Relaxed);
            }
            // Replacing the original needs two free preimages.
            let replacement = child(&store, &original, b"x", true);
            cut.committed.fetch_add(1, Relaxed);
            let tail = save(&store, 3, b"after thaw");
            cut.committed.fetch_add(1, Relaxed);
            (replacement, tail)
        });
        store.checkpoint().unwrap();
        writer.join().unwrap()
    });
    assert_eq!(
        cut.parked_at.load(Relaxed),
        4095,
        "wrong checkpoint admission after {singles} single-key edits"
    );
    assert_eq!(cut.committed.load(Relaxed), singles as usize + 2);
    drop(store);
    let restored = simulated(&dir.0, 0);
    restored.recover().unwrap();
    assert_eq!(restored.test_sequence(), 1);
    assert_eq!(restored.read(3, original.hash).unwrap(), [7; 4096]);
    for (i, key) in later.iter().enumerate() {
        assert_eq!(
            restored.read(3, *key).as_deref(),
            Some((i as u32).to_le_bytes().as_slice()),
            "lost key {i}"
        );
    }
    assert_eq!(
        restored.read(3, replacement.hash).unwrap(),
        [&[7; 4096][..], b"x"].concat()
    );
    assert_eq!(restored.read(3, tail.hash).unwrap(), b"after thaw");
}
