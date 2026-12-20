//! Check retention, relocation and clock reversal separately from journal corruption.
use super::*;
#[test]
fn same_frame_edit_two_rewrites_two_moves_and_downtime_purge() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let x = b"private-marker-X-do-not-carry";
    let mut bytes = vec![b'Y'; 90000];
    let first = save(&store, 1, &[x.as_slice(), &bytes].concat());
    assert!(contains_x(&dir.0, x));
    let mut o = open(1, &bytes);
    o.base = Base::Named {
        name: first.hash,
        replace: true,
        selected: false,
    };
    let mut w = store.begin(&o).unwrap().unwrap();
    w.copy(x.len() as u32, bytes.len() as u32, |_| Ok(()))
        .unwrap();
    assert_eq!(w.commit().as_ref(), o.hash);
    let y = o.clone();
    let mut rewrites = 0;
    for i in 0..70 {
        let extra = [i; 128];
        o = child(&store, &o, &extra, true);
        bytes.extend(extra);
        if store.access((1, o.hash)).unwrap().unwrap().spans.len() == 1 {
            rewrites += 1;
        }
    }
    assert_eq!(rewrites, 2);
    at(&store, 3300);
    assert_eq!(store.read(1, y.hash).unwrap(), bytes[..90000]);
    expect(&store, &o, &bytes);
    store.checkpoint().unwrap();
    assert!(contains_x(&dir.0, x));
    drop(store);
    // The host was down at minute 65. Recover before the first OPEN.
    let store = simulated(&dir.0, 72 * 60);
    store.recover().unwrap();
    assert!(!contains_x(&dir.0, x));
    let first_move = store.access((1, y.hash)).unwrap().unwrap();
    assert!(first_move.moved.is_some());
    assert_eq!(first_move.spans[0].raw, 90000);
    assert_eq!(store.read(1, y.hash).unwrap(), bytes[..90000]);
    expect(&store, &o, &bytes);
    at(&store, 110 * 60);
    assert_eq!(store.read(1, y.hash).unwrap(), bytes[..90000]);
    expect(&store, &o, &bytes);
    at(&store, 120 * 60);
    store.checkpoint().unwrap();
    let second = store.access((1, y.hash)).unwrap().unwrap();
    assert_ne!(second.spans[0].addr.file, first_move.spans[0].addr.file);
    // The checkpoint unlinked the first move's file but keeps the bucket
    // the second move went to.
    let buckets = store.log.lock().unwrap().groups_for_test();
    assert!(buckets.values().any(|&id| id == second.spans[0].addr.file));
    assert_eq!(store.read(1, y.hash).unwrap(), bytes[..90000]);
    expect(&store, &o, &bytes);
    assert!(!contains_x(&dir.0, x));
    drop(store);
    let store = simulated(&dir.0, 192 * 60);
    store.recover().unwrap();
    assert!(store.log.lock().unwrap().ends.is_empty());
    assert!(store.read(1, y.hash).is_none());
    assert!(!contains_x(&dir.0, &[b'Y'; 100]));
}

#[test]
fn watermark_uses_expiry_not_creation_or_file_number() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let body = vec![1; 9000];
    let one = save(&store, 1, &body);
    at(&store, 700);
    expect(&store, &one, &body);
    at(&store, 1800);
    let two = save(&store, 2, &body);
    at(&store, 3900);
    store.checkpoint().unwrap();
    let first = store.access((1, one.hash)).unwrap().unwrap().spans[0]
        .addr
        .file;
    let second = store.access((2, two.hash)).unwrap().unwrap().spans[0]
        .addr
        .file;
    assert!(!store.full());
    let mut log = store.log.lock().unwrap();
    assert!(first > second && log.segments[&first].expires < log.segments[&second].expires);
    log.capacity = log.segments.len();
    let (head, groups) = (log.head_for_test(), log.groups_for_test());
    assert!(head.is_some_and(|h| h != first));
    drop(log);
    assert!(store.full());
    let kept = store.access((2, two.hash)).unwrap().unwrap().spans[0].addr;
    store.checkpoint().unwrap();
    // Only entries in the retired file move.
    assert_eq!(
        store.access((2, two.hash)).unwrap().unwrap().spans[0].addr,
        kept
    );
    let log = store.log.lock().unwrap();
    assert!(!log.segments.contains_key(&first));
    // Unlinking a file keeps the head and every bucket of the others.
    assert_eq!(log.head_for_test(), head);
    for (exp, id) in groups.iter().filter(|(_, id)| **id != first) {
        assert_eq!(log.groups_for_test().get(exp), Some(id));
    }
    assert!(log.groups_for_test().values().all(|id| *id != first));
    assert!(log.segments.contains_key(&second) && log.segments.len() < log.capacity);
    drop(log);
    assert!(store.read(1, one.hash).is_none());
    expect(&store, &two, &body);
}

#[test]
fn retired_files_cannot_be_published_by_inflight_writes() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let body = vec![1; 9000];
    let mut o = save(&store, 1, &body);
    at(&store, 3500);
    o.base = Base::Named {
        name: o.hash,
        replace: false,
        selected: false,
    };
    let copy = || {
        let mut w = store.begin(&o).unwrap().unwrap();
        w.copy(0, body.len() as u32, |_| Ok(())).unwrap();
        w
    };
    let during = copy();
    let after = copy();
    at(&store, 3900);
    store.reclaim(false).unwrap();
    assert_eq!(during.commit().as_ref(), o.hash);
    assert_ne!(
        store.access((1, o.hash)).unwrap().unwrap().spans[0]
            .addr
            .file,
        0
    );
    store.checkpoint().unwrap();
    assert!(after.commit().is_empty());
    expect(&store, &o, &body);
}

#[test]
fn reversed_time_invalidates_live_and_offline_volumes() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 100);
    let id = store.volume;
    let o = save(&store, 1, b"expired");
    store.checkpoint().unwrap();
    at(&store, 95);
    store.clock().unwrap();
    assert_eq!(store.read(1, o.hash).unwrap(), b"expired");
    assert!(!store.invalidated());
    at(&store, 94);
    assert!(store.clock().is_err());
    assert!(store.invalidated());
    assert!(fs::read_dir(&dir.0).unwrap().next().is_none());
    let fresh = simulated(&dir.0, 94);
    assert_ne!(fresh.volume, id);
    assert!(store.read(1, o.hash).is_none());
    assert!(store.checkpoint().is_err());
    let id = fresh.volume;
    save(&fresh, 1, b"expired");
    fresh.checkpoint().unwrap();
    drop(fresh);
    let tolerated = simulated(&dir.0, 89);
    tolerated.recover().unwrap();
    assert_eq!(tolerated.volume, id);
    drop(tolerated);
    let next = simulated(&dir.0, 88);
    next.recover().unwrap();
    assert_ne!(next.volume, id);
    assert!(next.read(1, o.hash).is_none());
}

#[test]
fn torn_group_does_not_gain_new_meaning_after_two_restarts() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let o = save(&store, 1, b"abc");
    at(&store, 3400);
    assert_eq!(store.read(1, o.hash).unwrap(), b"abc");
    store.checkpoint().unwrap();
    at(&store, 3900);
    store.reclaim(false).unwrap();
    let addr = store.access((1, o.hash)).unwrap().unwrap().spans[0].addr;
    corrupt(&store, 1, o.hash);
    drop(store);
    let store = simulated(&dir.0, 3900);
    store.recover().unwrap();
    assert_eq!(store.read(1, o.hash).unwrap(), b"abc");
    assert_ne!(
        store.access((1, o.hash)).unwrap().unwrap().spans[0]
            .addr
            .file,
        addr.file
    );
    // The torn bucket is sealed on disk and never appended to again.
    let log = store.log.lock().unwrap();
    let name = log.path_for_test(addr.file).file_name().unwrap();
    assert!(
        name.to_str()
            .unwrap()
            .starts_with(&format!("{:04}-s", addr.file))
    );
    assert!(log.groups_for_test().values().all(|&id| id != addr.file));
    drop(log);
    drop(store);
    for name in ["index.0", "index.1"] {
        fs::remove_file(dir.0.join(name)).unwrap();
    }
    let store = simulated(&dir.0, 3900);
    store.recover().unwrap();
    assert_eq!(store.read(1, o.hash).unwrap(), b"abc");
    let log = store.log.lock().unwrap();
    assert!(log.groups_for_test().values().all(|&id| id != addr.file));
}

#[test]
fn a_restart_keeps_appending_to_the_head_only_with_more_than_retention_left() {
    // A head opened at 0 expires at 3900: at 100 it has more than an hour
    // left, at 300 exactly an hour.
    for (restart, reused) in [(100, true), (300, false)] {
        let dir = Temp::create();
        let store = simulated(&dir.0, 0);
        save(&store, 1, b"head");
        let head = store.log.lock().unwrap().head_for_test();
        drop(store);
        let store = simulated(&dir.0, restart);
        store.recover().unwrap();
        let after = store.log.lock().unwrap().head_for_test();
        assert_eq!(after == head, reused, "{restart}");
    }
}

#[test]
fn moved_prefix_respects_later_fork_and_republished_parent() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let body = vec![88; 8192];
    let a = save(&store, 1, &body);
    let b = child(&store, &a, b"suffix", true);
    at(&store, 3450);
    assert!(store.read(1, b.hash).is_some());
    save(&store, 1, &body);
    at(&store, 3900);
    store.checkpoint().unwrap();
    expect(&store, &a, &body);
    drop(store);
    fs::remove_file(dir.0.join("index.1")).unwrap();
    let store = simulated(&dir.0, 3900);
    store.recover().unwrap();
    expect(&store, &a, &body);
    assert!(
        store
            .log
            .lock()
            .unwrap()
            .index
            .points
            .contains_key(&(1, b.hash))
    );
}

#[test]
fn slow_move_and_failed_checkpoint_have_different_deletion_barriers() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let old = save(&store, 1, b"keep");
    at(&store, 3500);
    store.read(1, old.hash).unwrap();
    at(&store, 3900);
    fs::create_dir(dir.0.join("pending")).unwrap();
    assert!(store.checkpoint().is_err());

    assert!(store.log.lock().unwrap().segments.contains_key(&0));
    fs::remove_dir(dir.0.join("pending")).unwrap();
    assert!(contains_x(&dir.0, b"keep"));
    store.checkpoint().unwrap();
    assert!(!store.log.lock().unwrap().segments.contains_key(&0));
    assert_eq!(store.read(1, old.hash).unwrap(), b"keep");
    at(&store, 6800);
    assert_eq!(store.read(1, old.hash).unwrap(), b"keep");
    at(&store, 7500);
    store.checkpoint().unwrap();
    assert!(!contains_x(&dir.0, b"keep"));
}

#[test]
fn low_load_keeps_writing_beyond_four_hours_and_file_number_wrap_in_mask() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    for i in 0..80 {
        at(&store, i * 300);
        let o = save(&store, 1, &i.to_le_bytes());
        store.checkpoint().unwrap();
        assert_eq!(store.read(1, o.hash).unwrap(), i.to_le_bytes());
        assert!(store.log.lock().unwrap().ends.len() <= 13);
    }
}

#[tokio::test]
async fn outer_receives_new_hello_uuid_after_offline_clock_reversal() {
    let dir = Temp::create();
    let store = simulated(&dir.0, now());
    let old = store.volume;
    save(&store, 1, b"remove this");
    store.checkpoint().unwrap();
    drop(store);
    crate::outer::server::tests::verify_new_hello(dir.0.clone(), old).await;
    assert!(!contains_x(&dir.0, b"remove this"));
}

#[test]
fn shared_range_uses_only_the_newest_bucket_without_extending_other_bytes() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let common = vec![b'C'; 4096];
    let a = save(&store, 1, &common);
    let b = child(&store, &a, b"old secret", false);
    at(&store, 900);
    store.read(1, b.hash).unwrap();
    at(&store, 3500);
    store.read(1, a.hash).unwrap();
    at(&store, 3900);
    store.checkpoint().unwrap();
    let log = store.log.lock().unwrap();
    let version = |o: &Open| {
        let addr = log.index.entries[&(1, o.hash)].addr;
        Version::decode(&reader::load(&log.file(addr).unwrap(), addr, VERSION).unwrap()).unwrap()
    };
    let first = version(&a);
    let second = version(&b);
    assert_eq!(first.spans[0].addr, second.spans[0].addr);
    assert_eq!(
        log.segments[&first.spans[0].addr.file].expires,
        EPOCH + 7200
    );
    assert_eq!(
        log.segments[&second.spans[1].addr.file].expires,
        EPOCH + 4800
    );
    drop(log);
    at(&store, 4800);
    store.checkpoint().unwrap();
    assert_eq!(store.read(1, a.hash).unwrap(), common);
    assert!(!contains_x(&dir.0, b"old secret"));
}

#[test]
fn in_flight_requests_cannot_starve_expiry() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let marker = [0x35; 260];
    save(&store, 1, &marker);
    assert!(contains_x(&dir.0, &marker));
    let _requests = store.reserve(store.memory.work).unwrap();
    at(&store, SEGMENT_LIFETIME_SECS);
    store.checkpoint().unwrap();
    assert!(!contains_x(&dir.0, &marker));
}

#[test]
fn a_full_head_expires_one_retention_after_it_rotates() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let mut bytes = vec![0; 2_400_000];
    blake3::Hasher::new().finalize_xof().fill(&mut bytes);
    let (first, second) = bytes.split_at(1_200_000);
    save(&store, 1, first);
    let head = store.log.lock().unwrap().head_for_test().unwrap();
    // The next upload does not fit the 2 MiB head: it rotates at 100 s.
    at(&store, 100);
    save(&store, 1, second);
    let log = store.log.lock().unwrap();
    assert_ne!(log.head_for_test(), Some(head));
    let expires = EPOCH + 100 + crate::RETENTION_SECS;
    assert_eq!(log.segments[&head].expires, expires);
    assert_eq!(
        log.path_for_test(head)
            .file_name()
            .unwrap()
            .to_str()
            .unwrap(),
        format!("{head:04}-h{expires}.log")
    );
}

#[test]
fn a_range_shared_by_moved_versions_is_written_once_after_other_ranges() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let common = vec![b'C'; 4096];
    let base = save(&store, 1, &common);
    let b = child(&store, &base, &[b'B'; 300], false);
    let a = child(&store, &base, &[b'A'; 300], false);
    // A moves first (newest use) and moves two ranges; B shares the first.
    at(&store, 900);
    store.read(1, b.hash).unwrap();
    at(&store, 3500);
    store.read(1, a.hash).unwrap();
    at(&store, 3900);
    store.checkpoint().unwrap();
    let log = store.log.lock().unwrap();
    let version = |o: &Open| {
        let addr = log.index.entries[&(1, o.hash)].addr;
        Version::decode(&reader::load(&log.file(addr).unwrap(), addr, VERSION).unwrap()).unwrap()
    };
    let (first, second) = (version(&a), version(&b));
    assert!(first.moved.is_some() && second.moved.is_some());
    assert_eq!(first.spans[0].addr, second.spans[0].addr);
    assert_ne!(first.spans[1].addr, second.spans[1].addr);
}

#[test]
fn recovery_ignores_a_checkpoint_of_another_volume() {
    let (mine, theirs) = (Temp::create(), Temp::create());
    let other = simulated(&theirs.0, 0);
    let foreign = save(&other, 2, b"foreign entry");
    // A later sequence than ours, in both slots.
    for _ in 0..4 {
        other.checkpoint().unwrap();
    }
    drop(other);
    let store = simulated(&mine.0, 0);
    let own = save(&store, 1, b"own entry");
    store.checkpoint().unwrap();
    drop(store);
    let mut copied = 0;
    for entry in fs::read_dir(&theirs.0).unwrap() {
        let name = entry.unwrap().file_name();
        let target = mine.0.join(&name);
        if name.to_str().unwrap().starts_with("index.") && !target.exists() {
            fs::copy(theirs.0.join(&name), target).unwrap();
            copied += 1;
        }
    }
    assert_eq!(copied, 1);
    let store = simulated(&mine.0, 0);
    store.recover().unwrap();
    assert_eq!(store.read(1, own.hash).unwrap(), b"own entry");
    assert!(store.access((2, foreign.hash)).unwrap().is_none());
}

#[test]
fn a_journal_cut_below_its_checkpoint_replays_only_whole_records() {
    let dir = Temp::create();
    let store = simulated(&dir.0, 0);
    let a = save(&store, 1, b"kept entry");
    let (head, cut) = {
        let log = store.log.lock().unwrap();
        let head = log.head_for_test().unwrap();
        (head, log.ends[&head])
    };
    let b = save(&store, 1, b"lost entry");
    store.checkpoint().unwrap();
    let path = store.log.lock().unwrap().path_for_test(head).to_owned();
    drop(store);
    // Lose B and half of the next frame header: the checkpoint now points
    // past the end of the file and the tail ends inside a header.
    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(cut as u64 + HEADER as u64 / 2).unwrap();
    drop(file);
    let store = simulated(&dir.0, 0);
    store.recover().unwrap();
    assert_eq!(store.read(1, a.hash).unwrap(), b"kept entry");
    assert!(store.access((1, b.hash)).unwrap().is_none());
    assert!(
        store.errors[Op::Read as usize]
            .iter()
            .all(|n| n.load(Relaxed) == 0)
    );
}
