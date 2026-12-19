use super::*;
use crate::{dedup::read_parts, fingerprint};
use std::{fs, os::unix::fs::FileExt};

use crate::test_support::open;
fn save(store: &Store, tenant: i64, bytes: &[u8]) -> Open {
    let o = open(tenant, bytes);
    let mut w = store.begin(&o).unwrap().unwrap();
    w.append(bytes);
    assert_eq!(w.commit().as_ref(), o.hash);
    o
}
fn child(store: &Store, parent: &Open, suffix: &[u8], replace: bool) -> Open {
    let prefix = store.read(parent.tenant, parent.hash).unwrap();
    let mut o = open(parent.tenant, &[prefix.as_slice(), suffix].concat());
    o.base = Base::Named {
        name: parent.hash,
        replace,
        selected: false,
    };
    let mut w = store.begin(&o).unwrap().unwrap();
    let mut got = vec![];
    w.copy(0, prefix.len() as u32, |b| {
        got.extend_from_slice(b);
        Ok(())
    })
    .unwrap();
    assert_eq!(got, prefix);
    w.append(suffix);
    assert_eq!(w.commit().as_ref(), o.hash);
    o
}
fn expect(store: &Store, o: &Open, bytes: &[u8]) {
    assert_eq!(store.read(o.tenant, o.hash).unwrap(), bytes);
    let reply = store.best(o).unwrap();
    assert_eq!(reply[..32], o.hash);
    assert_eq!(
        read_parts(&reply[32..]).unwrap(),
        fingerprint(bytes).unwrap()
    );
}

#[test]
fn disk_parts_match_live_checkpoints_and_ws_fingerprints() {
    let store = Store::default();
    let body = format!(
        r#"{{"{}" :["{}{}","{}",{}0]}}"#,
        "k".repeat(4092),
        "a".repeat(WINDOW - 4100),
        r#"\"escaped"#,
        "v".repeat(WINDOW + 1),
        format!("\"{}\",", "x".repeat(64)).repeat(MAX_PARTS)
    );
    let body = Bytes::from(body);
    assert_eq!(body[4096], b':');
    assert_eq!(&body[WINDOW - 1..=WINDOW], br#"\""#);
    let saved = save(&store, 1, &body);
    let (hash, points, parts) = crate::upload::scan(&[
        body.slice(..4096),
        body.slice(4096..WINDOW),
        body.slice(WINDOW..),
    ])
    .unwrap();
    assert_eq!(saved.hash, hash);
    assert_eq!(saved.points, points);
    let reply = store.best(&saved).unwrap();
    assert!(reply.starts_with(&hash));
    assert_eq!(read_parts(&reply[32..]).unwrap(), parts);
    assert_eq!(fingerprint(&body).unwrap(), parts);
}

#[test]
fn lost_checkpoints_preserve_tenants_branches_and_retired_names() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    assert!(Store::open(&dir.0).is_err());
    let volume = store.volume;
    let common = vec![b'p'; 16384];
    let a = save(&store, 1, &common);
    let b = save(&store, 2, &common);
    assert_eq!(a.hash, b.hash);
    store.checkpoint().unwrap();
    let mut versions = vec![];
    for (i, parent) in [&a, &b].into_iter().enumerate() {
        for branch in 0..2 {
            let suffix = vec![b'a' + (2 * i + branch) as u8; 65536];
            let o = child(&store, parent, &suffix, branch == 0);
            versions.push((o, [common.as_slice(), suffix.as_slice()].concat()));
        }
    }
    store.checkpoint().unwrap();
    drop(store);
    for seq in [2, 1, 0] {
        let store = Store::open(&dir.0).unwrap();
        assert_eq!(store.volume, volume);
        assert_eq!(*store.sequence.lock().unwrap(), seq);
        for (o, body) in &versions {
            expect(&store, o, body);
            assert!(store.read(3 - o.tenant, o.hash).is_none());
        }
        for o in [&a, &b] {
            assert_eq!(store.read(o.tenant, o.hash).unwrap(), common);
            assert!(
                !store
                    .log
                    .lock()
                    .unwrap()
                    .index
                    .points
                    .contains_key(&(o.tenant, o.hash))
            );
            let reply = store.best(o).unwrap();
            assert_eq!(reply[..32], versions[o.tenant as usize * 2 - 1].0.hash);
        }
        assert!(store.best(&open(3, &common)).unwrap().is_empty());
        if seq != 0 {
            fs::remove_file(dir.0.join(format!("index.{}", seq % 2))).unwrap();
        }
    }
}

#[test]
fn torn_frame_in_one_file_invalidates_its_successor_in_another() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    let body = vec![42; 75000];
    let first = save(&store, 9, &body);
    let old = store.access((9, first.hash)).unwrap().unwrap().spans[0].addr;
    store.checkpoint().unwrap();
    let mut write = store.begin(&first).unwrap().unwrap();
    write.append(&body);
    write.flush().unwrap();
    let bad = write.v.spans[0].addr;
    store.log.lock().unwrap().rotate_for_test();
    assert_eq!(write.commit().as_ref(), first.hash);
    let after = save(&store, 10, &body);
    let log = store.log.lock().unwrap();
    assert_ne!(log.index.entries[&(9, first.hash)].addr.file, bad.file);
    drop(log);
    corrupt(&store, 9, first.hash);
    drop(store);
    for snapshot in [true, false] {
        let store = Store::open(&dir.0).unwrap();
        assert_eq!(*store.sequence.lock().unwrap(), u64::from(snapshot));
        expect(&store, &first, &body);
        expect(&store, &after, &body);
        assert_eq!(
            store.access((9, first.hash)).unwrap().unwrap().spans[0].addr,
            old
        );
        assert_eq!(store.log.lock().unwrap().ends[&bad.file], bad.offset);
        if snapshot {
            fs::remove_file(dir.0.join("index.1")).unwrap();
        }
    }
}

#[test]
fn torn_checkpoint_torn_tail_reopen_twice_and_ignore_orphan() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    let body = vec![3; WINDOW + 67];
    let first = save(&store, 4, &body);
    store.checkpoint().unwrap();
    let second = child(&store, &first, b"next", true);
    store.checkpoint().unwrap();
    fs::write(dir.0.join("index.0"), b"OL1I").unwrap();
    let third = child(&store, &second, b"valid tail", true);
    let lost = child(&store, &third, b"torn", true);
    let log = store.log.lock().unwrap();
    let addr = log.index.entries[&(4, lost.hash)].addr;
    let f = log.file(addr).unwrap();
    f.write_all_at(&[0xff; 3], addr.end() - 3).unwrap();
    drop(log);
    drop(store);
    let store = Store::open(&dir.0).unwrap();
    assert_eq!(*store.sequence.lock().unwrap(), 1);
    assert!(store.read(4, lost.hash).is_none());
    let expected = [body.as_slice(), b"nextvalid tail"].concat();
    expect(&store, &third, &expected);
    let orphan = open(42, &body);
    let mut w = store.begin(&orphan).unwrap().unwrap();
    w.append(&body);
    assert_eq!(w.lit.len(), 67);
    drop(w);
    let last = child(&store, &third, b"after tear", true);
    drop(store);
    let store = Store::open(&dir.0).unwrap();
    assert!(store.read(42, orphan.hash).is_none());
    assert!(store.read(4, lost.hash).is_none());
    expect(
        &store,
        &last,
        &[expected.as_slice(), b"after tear"].concat(),
    );
}

#[test]
fn compaction_keeps_only_used_ranges_and_bounds_cold_seeks() {
    let store = Store::default();
    let mut bytes = vec![b'Y'; 90000];
    let first = save(
        &store,
        1,
        &[b"never carry X".as_slice(), bytes.as_slice()].concat(),
    );
    let mut o = open(1, &bytes);
    o.base = Base::Named {
        name: first.hash,
        replace: true,
        selected: false,
    };
    let mut w = store.begin(&o).unwrap().unwrap();
    w.copy(13, bytes.len() as u32, |b| {
        assert_eq!(b, bytes);
        Ok(())
    })
    .unwrap();
    assert_eq!(w.commit().as_ref(), o.hash);
    let mut rewrites = 0;
    for i in 0..70 {
        let extra = vec![i; 128];
        o = child(&store, &o, &extra, true);
        bytes.extend_from_slice(&extra);
        let mut r = Reader::new(store.access((1, o.hash)).unwrap().unwrap());
        let mut got = vec![];
        r.all(&store, |b| {
            got.extend_from_slice(b);
            Ok(())
        })
        .unwrap();
        assert_eq!(got, bytes);
        assert!(r.cache.seeks <= 32);
        if r.version.spans.len() == 1 {
            rewrites += 1;
            let s = r.version.spans[0];
            assert_eq!(s.start, 0);
            let f = store.log.lock().unwrap().file(s.addr).unwrap();
            assert_eq!(reader::load(&f, s.addr, DATA).unwrap(), bytes);
        }
    }
    assert_eq!(rewrites, 2);
    assert_eq!(store.read(1, first.hash).unwrap()[..13], *b"never carry X");
}

#[test]
fn repeated_tiny_ranges_trigger_rewrite_without_32_seeks() {
    let store = Store::default();
    let source = vec![b'k'; 100_000];
    let first = save(&store, 1, &source);
    let mut o = open(1, b"kk");
    o.base = Base::Named {
        name: first.hash,
        replace: false,
        selected: true,
    };
    let mut w = store.begin(&o).unwrap().unwrap();
    for _ in 0..2 {
        w.copy(0, 1, |b| {
            assert_eq!(b, b"k");
            Ok(())
        })
        .unwrap();
    }
    assert_eq!(w.base.as_ref().unwrap().cache.seeks, 1);
    assert_eq!(w.commit().as_ref(), o.hash);
    let v = store.access((1, o.hash)).unwrap().unwrap();
    assert_eq!(v.spans.len(), 1);
    assert_eq!(v.spans[0].raw, 2);
}

#[test]
fn more_than_a_fragment_table_of_small_copies_stays_storable() {
    let store = Store::default();
    let source = save(&store, 1, b"ab");
    let bytes = vec![b'a'; MAX_SPANS + 100];
    let mut o = open(1, &bytes);
    o.base = Base::Named {
        name: source.hash,
        replace: false,
        selected: true,
    };
    let mut w = store.begin(&o).unwrap().unwrap();
    for _ in &bytes {
        w.copy(0, 1, |b| {
            assert_eq!(b, b"a");
            Ok(())
        })
        .unwrap();
    }
    assert!(w.v.spans.len() <= MAX_SPANS);
    assert_eq!(w.commit().as_ref(), o.hash);
    expect(&store, &o, &bytes);
}

#[test]
fn full_scan_replays_last_use_and_expires_unused_peers() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    let body = vec![42; 90000];
    let stale = now() - 3700;
    for tenant in [1, 2] {
        let o = open(tenant, &body);
        let mut write = store.begin(&o).unwrap().unwrap();
        write.append(&body);
        write.flush().unwrap();
        write.v.time = stale;
        let mut log = store.log.lock().unwrap();
        let addr = log.append(&write.v.encode().unwrap(), stale).unwrap();
        log.index.publish(addr, write.v);
    }
    let o = open(1, &body);
    {
        let mut log = store.log.lock().unwrap();
        // Last use within one hour of the old version.
        let key = (1, o.hash);
        let used = stale + 1800;
        log.append(&frame(TOUCH, &touch(key, used)).unwrap(), used)
            .unwrap();
        log.index.entries.get_mut(&key).unwrap().used = used;
    }
    expect(&store, &o, &body);
    drop(store);
    let restored = Store::open(&dir.0).unwrap();
    assert!(restored.log.lock().unwrap().index.entries[&(1, o.hash)].used > stale + 1800);
    expect(&restored, &o, &body);
    assert!(restored.read(2, o.hash).is_none());
    assert!(restored.best(&open(2, &body)).unwrap().is_empty());
}

#[test]
fn checkpoint_crc_fallback_preserves_the_post_snapshot_prefix_order() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    let body = vec![7; 4096];
    let o = save(&store, 1, &body);
    store.checkpoint().unwrap();
    child(&store, &o, b"branch one", false);
    store.checkpoint().unwrap();
    let last = child(&store, &o, b"branch two", false);
    drop(store);
    let path = dir.0.join("index.0");
    let mut snapshot = fs::read(&path).unwrap();
    snapshot[31] ^= 1;
    fs::write(&path, snapshot).unwrap();
    let store = Store::open(&dir.0).unwrap();
    assert_eq!(*store.sequence.lock().unwrap(), 1);
    assert_eq!(store.best(&o).unwrap()[..32], last.hash);
    store.checkpoint().unwrap();
    drop(store);
    let store = Store::open(&dir.0).unwrap();
    assert_eq!(*store.sequence.lock().unwrap(), 2);
    assert_eq!(store.best(&o).unwrap()[..32], last.hash);
}

#[test]
fn large_key_and_value_across_windows_and_reordered_slices() {
    let store = Store::default();
    let text =
        serde_json::to_vec(&serde_json::json!({ "k".repeat(WINDOW+3):"s".repeat(3*WINDOW+7) }))
            .unwrap();
    let original = save(&store, 5, &text);
    expect(&store, &original, &text);
    let ranges = [
        (WINDOW - 17, WINDOW + 413),
        (8, 73),
        (WINDOW + 9, WINDOW),
        (WINDOW - 17, WINDOW + 413),
    ];
    let bytes: Vec<_> = ranges
        .iter()
        .flat_map(|&(at, len)| text[at..at + len].iter().copied())
        .collect();
    let mut o = open(5, &bytes);
    o.base = Base::Named {
        name: original.hash,
        replace: false,
        selected: true,
    };
    let mut w = store.begin(&o).unwrap().unwrap();
    let mut cursor = 0;
    for (at, len) in ranges {
        w.copy(at as u32, len as u32, |slice| {
            assert!(bytes[cursor..].starts_with(slice));
            cursor += slice.len();
            Ok(())
        })
        .unwrap();
    }
    assert_eq!(cursor, bytes.len());
    assert_eq!(w.commit().as_ref(), o.hash);
    expect(&store, &o, &bytes);
}

#[test]
fn hundred_mib_literal_and_copy_stay_windowed() {
    let store = Store::default();
    let block = vec![7; WINDOW];
    let size = 100 * WINDOW;
    let (hash, points) =
        crate::upload::digest(std::iter::repeat_n(block.as_slice(), 100), None).unwrap();
    let mut o = Open {
        method: http::Method::POST,
        tenant: 9,
        session: None,
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        size,
        hash,
        headers: Default::default(),
        base: Base::None,
        points,
    };
    let mut write = store.begin(&o).unwrap().unwrap();
    for _ in 0..100 {
        for chunk in block.chunks(crate::dedup::MAX_LITERAL) {
            write.append(chunk);
            assert!(write.lit.capacity() <= WINDOW);
        }
        assert!(write.lit.is_empty());
    }
    assert_eq!(write.commit().as_ref(), o.hash);
    let reply = store.best(&o).unwrap();
    assert_eq!(reply[..32], o.hash);
    assert_eq!(read_parts(&reply[32..]).unwrap()[0].len as usize, size);
    o.base = Base::Named {
        name: o.hash,
        replace: false,
        selected: true,
    };
    let mut write = store.begin(&o).unwrap().unwrap();
    let mut copied = 0;
    write
        .copy(0, size as u32, |data| {
            assert_eq!(data.len(), WINDOW);
            assert!(data == block);
            copied += data.len();
            Ok(())
        })
        .unwrap();
    assert_eq!(copied, size);
    assert!(write.lit.is_empty());
    assert_eq!(write.base.as_ref().unwrap().cache.seeks, 1);
    assert_eq!(write.commit().as_ref(), o.hash);
}

#[test]
fn short_touch_with_valid_crc_ends_the_tail_not_recovery() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    let body = vec![3; 9000];
    let first = save(&store, 4, &body);
    store.checkpoint().unwrap();
    let bad = store
        .log
        .lock()
        .unwrap()
        .append(&frame(TOUCH, b"short").unwrap(), now())
        .unwrap();
    let ignored = save(&store, 5, &body);
    drop(store);
    let restored = Store::open(&dir.0).unwrap();
    assert_eq!(restored.log.lock().unwrap().ends[&bad.file], bad.offset);
    expect(&restored, &first, &body);
    assert!(restored.read(5, ignored.hash).is_none());
}

const EPOCH: u64 = 1_800_000_000;
pub(super) fn simulated(root: &Path, second: u64) -> Store {
    let (volume, mut log) = Log::discover_at(root, Some(EPOCH + second)).unwrap();
    log.file_bytes = 2 << 20;
    Store::from_log(volume, log)
}
pub(super) fn at(store: &Store, second: u64) {
    store.log.lock().unwrap().time = Some(EPOCH + second);
}

fn contains_x(root: &Path, x: &[u8]) -> bool {
    let mut found = false;
    for file in fs::read_dir(root).unwrap() {
        let file = file.unwrap();
        let data = fs::read(file.path()).unwrap();
        found |= memchr::memmem::find(&data, x).is_some();
        if file.path().extension().is_some_and(|s| s == "log") {
            let mut cursor = &data[..];
            while cursor.len() >= HEADER && cursor[..HEADER] != [0; HEADER] {
                let (tag, n, raw) = header(cursor).unwrap();
                let (record, rest) = cursor.split_at(HEADER + n);
                check(record).unwrap();
                if tag == DATA && raw > n {
                    let bytes = zstd::bulk::decompress(&record[HEADER..], raw).unwrap();
                    found |= memchr::memmem::find(&bytes, x).is_some();
                }
                cursor = rest;
            }
        }
    }
    found
}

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
    let mut log = store.log.lock().unwrap();
    assert!(first > second && log.segments[&first].expires < log.segments[&second].expires);
    log.capacity = log.segments.len();
    drop(log);
    store.checkpoint().unwrap();
    let log = store.log.lock().unwrap();
    assert!(!log.segments.contains_key(&first));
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
    at(&store, 94);
    assert!(store.clock().is_err());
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
pub(super) mod power;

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
    drop(store);
    for name in ["index.0", "index.1"] {
        fs::remove_file(dir.0.join(name)).unwrap();
    }
    let store = simulated(&dir.0, 3900);
    store.recover().unwrap();
    assert_eq!(store.read(1, o.hash).unwrap(), b"abc");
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
    crate::carrier::verify_new_hello(dir.0.clone(), old).await;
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

// Keep the real filenames, allocator padding and checksums. Sort directory
// entries only. Catalog::save iterates a HashMap, so checkpoint exactly one
// live version per slot. The snapshot itself is compared verbatim.
fn volume_vector(root: &Path, name: &str) {
    let mut files: Vec<_> = fs::read_dir(root)
        .unwrap()
        .map(|f| f.unwrap().file_name())
        .collect();
    files.sort();
    let mut image = vec![];
    for file in files {
        let data = fs::read(root.join(&file)).unwrap();
        image.extend_from_slice(file.as_encoded_bytes());
        image.push(0);
        image.extend_from_slice(&(data.len() as u64).to_le_bytes());
        image.extend(data);
    }
    crate::carrier::vectors::golden(name, &image);
}

impl Store {
    pub(crate) fn for_vectors() -> Self {
        let dir = Temp::create();
        let mut volume = crate::carrier::vectors::VOLUME.to_vec();
        volume.extend([0; 12]);
        fs::write(dir.0.join("volume"), volume).unwrap();
        let mut store = simulated(&dir.0, 0);
        store.log.lock().unwrap().file_bytes = 1024;
        store.recover().unwrap();
        store._scratch = Some(dir);
        store
    }
}

#[test]
fn store_vectors() {
    let mut store = Store::for_vectors();
    let dir = store._scratch.take().unwrap();
    let root = &dir.0;
    let reopen = |second| {
        let store = simulated(root, second);
        store.log.lock().unwrap().file_bytes = 1024;
        store.recover().unwrap();
        store
    };
    let bytes = vec![b'x'; 131073];
    let parent = save(&store, 42, &bytes);
    store.checkpoint().unwrap();
    at(&store, 300);
    let next = child(&store, &parent, b"suffix", true);
    volume_vector(root, "store-written");
    // Only the child survives. Move the shared range into a group and
    // publish the relocation before unlinking the original head.
    at(&store, 3300);
    let expected = [&bytes[..], b"suffix"].concat();
    expect(&store, &next, &expected);
    at(&store, 3900);
    store.checkpoint().unwrap();
    volume_vector(root, "store-reclaimed");
    drop(store);
    let restored = reopen(3900);
    assert_eq!(restored.test_sequence(), 2);
    assert!(restored.read(42, parent.hash).is_none());
    expect(&restored, &next, &expected);
    let base = restored.best(&next).unwrap();
    crate::carrier::vectors::golden("base", &base);
}

#[test]
fn base_releases_unused_reservation_then_holds_only_encoded_bytes() {
    let store = Store::default();
    let open = save(&store, 42, &[1; 8192]);
    let pool = &store.replies;
    let total = pool.available_permits();
    let reply = store.best(&open).unwrap();
    assert_eq!(&reply[..32], &open.hash);
    let size = reply.len();
    let parts = reply.slice(32..);
    drop(reply);
    assert_eq!(pool.available_permits(), total - size);
    drop(parts);
    assert_eq!(pool.available_permits(), total);
}
