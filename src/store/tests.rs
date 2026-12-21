//! Exercise recovery, compaction and disk vectors independently of HTTP.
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
    fs::write(dir.0.join("index.0"), b"NR2I").unwrap();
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
    assert_eq!(w.lit.raw, 67);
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
fn a_version_interleaving_a_literal_with_base_ranges_is_read_once_and_kept() {
    // Every 8 KiB range of a two-window base followed by 1 KiB of new
    // bytes, as a conversation edited after each message (T-437). The
    // literal frame and the base window it interleaves with stay cached,
    // so a cold read decodes each frame once and publication keeps the
    // ranges in place instead of rewriting the body under the log lock.
    let store = Store::default();
    let mut base = vec![0; 2 * WINDOW];
    blake3::Hasher::new().finalize_xof().fill(&mut base);
    let first = save(&store, 1, &base);
    let piece = 8 << 10;
    let literal = |i: usize| vec![i as u8; 1024];
    let mut body = vec![];
    for i in 0..base.len() / piece {
        body.extend_from_slice(&base[i * piece..][..piece]);
        body.extend_from_slice(&literal(i));
    }
    let mut o = open(1, &body);
    o.base = Base::Named {
        name: first.hash,
        replace: false,
        selected: false,
    };
    let mut w = store.begin(&o).unwrap().unwrap();
    for i in 0..base.len() / piece {
        w.copy((i * piece) as u32, piece as u32, |_| Ok(()))
            .unwrap();
        w.append(&literal(i));
    }
    assert_eq!(w.commit().as_ref(), o.hash);
    let v = store.access((1, o.hash)).unwrap().unwrap();
    let saved = store.access((1, first.hash)).unwrap().unwrap();
    assert_eq!(v.spans.len(), 2 * base.len() / piece);
    assert_eq!(v.spans[0].addr, saved.spans[0].addr);
    let mut r = Reader::new(v);
    let mut got = vec![];
    r.all(&store, |b| {
        got.extend_from_slice(b);
        Ok(())
    })
    .unwrap();
    assert_eq!(got, body);
    assert_eq!(r.cache.read, base.len() + body.len() - base.len());
    assert!(r.cache.seeks <= 3);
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
    // The tiny ranges past the reserve became one literal span; what is
    // left holds a maximum body in WINDOW frames, and no more.
    assert_eq!(MAX_SPANS - w.v.spans.len(), MAX_BODY / WINDOW);
    assert_eq!(w.commit().as_ref(), o.hash);
    expect(&store, &o, &bytes);
}

#[test]
fn usage_counts_whole_preallocated_segments() {
    let store = Store::default();
    let before = store.usage().unwrap();
    save(&store, 1, b"ab");
    let usage = store.usage().unwrap();
    let file = store.log.lock().unwrap().file_bytes as usize;
    assert_eq!(usage.entries, before.entries + 1);
    assert!(usage.segments >= 1 && usage.capacity >= 2 * file);
    assert_eq!(usage.allocated, usage.segments * file);
    assert_eq!(usage.capacity % file, 0);
}

#[test]
fn a_failed_flush_stops_the_append_and_the_publication() {
    let store = Arc::new(Store::default());
    fail_writes(&store);
    let (tx, rx) = std::sync::mpsc::channel();
    let writer = store.clone();
    std::thread::spawn(move || {
        let bytes = vec![b'a'; 3 * WINDOW];
        let mut w = writer.begin(&open(1, &bytes)).unwrap().unwrap();
        w.append(&bytes);
        tx.send((w.failed, w.commit())).unwrap();
    });
    let (failed, name) = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("append to stop after a failed flush");
    assert!(failed && name.is_empty());
    // A write that failed earlier is an I/O failure, not a full store.
    assert_eq!(
        store.errors[Op::Publish as usize]
            .each_ref()
            .map(|n| n.load(Relaxed)),
        [0, 0, 1]
    );
}

#[test]
fn store_errors_separate_the_configured_limit_from_a_full_filesystem() {
    let limit = io::Error::from(io::ErrorKind::StorageFull);
    let enospc = io::Error::from_raw_os_error(28);
    let edquot = io::Error::from_raw_os_error(122);
    let eio = io::Error::from_raw_os_error(5);
    assert_eq!(
        [&limit, &enospc, &edquot, &eio, &crate::invalid("x")].map(super::kind),
        [0, 1, 1, 2, 2]
    );
    assert_eq!(crate::store::ERROR_KINDS, ["limit", "disk_full", "io"]);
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
    // Corrupt only the stored CRC. A damaged length could reject this
    // slot even if the checksum were never verified.
    *snapshot.last_mut().unwrap() ^= 1;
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
    let parent_body = save(&store, 5, &text);
    expect(&store, &parent_body, &text);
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
        name: parent_body.hash,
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
        attempt: 0,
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
            assert!(write.lit.bytes.capacity() <= HEADER + data::bound(WINDOW));
        }
        assert!(write.lit.raw == 0);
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
    assert!(write.lit.raw == 0);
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
    Store::from_log(volume, log, InnerMemory::default())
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
                if tag == DATA {
                    let bytes = data::decode(&mut None, &record[HEADER..], raw).unwrap();
                    found |= memchr::memmem::find(&bytes, x).is_some();
                }
                cursor = rest;
            }
        }
    }
    found
}

pub(super) mod crash;
pub(super) mod power;
mod retention;
mod snapshot;
pub(super) use snapshot::Cut;
// Keep the real filenames, allocator padding and checksums. Sort directory
// entries only. Compare the snapshot itself verbatim.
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
    crate::vectors::golden(name, &image);
}

impl Store {
    pub(crate) fn for_vectors() -> Self {
        let dir = Temp::create();
        let mut volume = [&b"NR2U"[..], &crate::vectors::VOLUME].concat();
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
    // publish the relocation before unlinking the previous head.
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
    crate::vectors::golden("base", &base);
}

#[test]
fn base_releases_unused_reservation_then_holds_only_encoded_bytes() {
    let store = Store::default();
    let open = save(&store, 42, &[1; 8192]);
    let pool = &store.replies;
    let reply = store.best(&open).unwrap();
    assert_eq!(&reply[..32], &open.hash);
    let size = reply.len();
    let parts = reply.slice(32..);
    drop(reply);
    assert_eq!(pool.used(), size);
    drop(parts);
    assert_eq!(pool.used(), 0);
}

#[test]
fn warm_data_is_verified_again_and_released_with_the_log() {
    let store = Store::default();
    let body = vec![41; WINDOW];
    let o = save(&store, 1, &body);
    let load = || {
        let mut reader = Reader::new(store.access((1, o.hash)).unwrap().unwrap());
        let mut ptr = None;
        reader
            .all(&store, |b| {
                assert_eq!(b, body);
                ptr = Some(b.as_ptr());
                Ok(())
            })
            .unwrap();
        (reader, ptr.unwrap())
    };
    let (cold, p) = load();
    let (warm, q) = load();
    assert_eq!(p, q);
    corrupt(&store, 1, o.hash);
    assert!(store.read(1, o.hash).is_none());
    store.release().unwrap();
    assert!(store.reserve(store.memory.work).is_none());
    drop((cold, warm));
    assert!(store.reserve(store.memory.work).is_some());
}

#[test]
fn version_base_byte_drops_selection_and_rejects_relay_only_values() {
    let span = format::Span {
        addr: format::Address {
            file: 0,
            offset: 0,
            bytes: 17,
        },
        raw: 1,
        start: 0,
        len: 1,
    };
    let mut version = Version {
        moved: None,
        key: (1, [2; 32]),
        size: 1,
        base: Base::Named {
            name: [3; 32],
            replace: true,
            selected: true,
        },
        points: Default::default(),
        time: 5,
        spans: vec![span],
    };
    // VERSION frames are stored verbatim after the 16-byte header.
    let raw = version.encode().unwrap()[format::HEADER..].to_vec();
    assert_eq!(raw[52], 6);
    let Base::Named {
        selected, replace, ..
    } = Version::decode(&raw).unwrap().base
    else {
        panic!()
    };
    assert!(replace && !selected);
    for (tag, ok) in [
        (0, false),
        (1, false),
        (2, true),
        (3, false),
        (6, true),
        (7, false),
        (0x86, true),
        (0xc6, true),
    ] {
        let mut bad = raw.clone();
        bad[52] = tag;
        if tag & 0x80 != 0 {
            bad.splice(85..85, 9u64.to_le_bytes());
        }
        // Tag 0 is valid only without a name, so its 32 trailing bytes break the span table.
        assert_eq!(Version::decode(&bad).is_ok(), ok, "base byte {tag:#x}");
    }
    version.base = Base::Ask;
    assert!(version.encode().is_err());
}

fn based(parent: &Open, bytes: &[u8]) -> Open {
    let mut o = open(parent.tenant, bytes);
    o.base = Base::Named {
        name: parent.hash,
        replace: false,
        selected: true,
    };
    o
}

#[test]
fn a_copy_rereading_more_than_twice_its_size_is_rewritten() {
    // The base reader reads the whole 2001-byte frame: at twice the new
    // size the ranges stay where they are, one byte more rewrites them.
    for (base, rewritten) in [(2000, false), (2001, true)] {
        let store = Store::default();
        let source = save(&store, 1, &vec![b'r'; base]);
        let o = based(&source, &[b'r'; 1000]);
        let mut w = store.begin(&o).unwrap().unwrap();
        w.copy(0, 1000, |_| Ok(())).unwrap();
        assert_eq!(w.commit().as_ref(), o.hash);
        let raw = store.access((1, o.hash)).unwrap().unwrap().spans[0].raw;
        assert_eq!(raw as usize, if rewritten { 1000 } else { base }, "{base}");
    }
}

#[test]
fn more_than_32_seeks_rewrite_at_publication() {
    let store = Store::default();
    let mut o = save(&store, 1, &[b'Y'; 90_000]);
    let mut bytes = vec![b'Y'; 90_000];
    // Each child adds one literal frame between version records: 32
    // frames take 32 seeks and are kept as they are.
    for i in 0..31 {
        let extra = [i; 128];
        o = child(&store, &o, &extra, false);
        bytes.extend_from_slice(&extra);
    }
    assert_eq!(store.access((1, o.hash)).unwrap().unwrap().spans.len(), 32);
    // The same frames backwards between two literal bytes take 34 seeks.
    let mut reversed = b"<".to_vec();
    for i in (0..31).rev() {
        reversed.extend_from_slice(&[i; 128]);
    }
    reversed.extend_from_slice(&bytes[..90_000]);
    reversed.push(b'>');
    let next = based(&o, &reversed);
    let mut w = store.begin(&next).unwrap().unwrap();
    w.append(b"<");
    for i in (0..31u32).rev() {
        w.copy(90_000 + i * 128, 128, |_| Ok(())).unwrap();
    }
    w.copy(0, 90_000, |_| Ok(())).unwrap();
    w.append(b">");
    assert_eq!(w.commit().as_ref(), next.hash);
    assert_eq!(
        store.access((1, next.hash)).unwrap().unwrap().spans.len(),
        1
    );
    expect(&store, &next, &reversed);
}

#[test]
fn log_frames_hold_one_to_window_bytes() {
    assert!(frame(TOUCH, &[1]).is_ok());
    assert!(frame(TOUCH, &vec![1; WINDOW]).is_ok());
    for raw in [vec![], vec![1; WINDOW + 1]] {
        let error = frame(TOUCH, &raw).unwrap_err();
        assert_eq!(
            error.to_string(),
            "invalid log payload size",
            "{}",
            raw.len()
        );
    }
}

#[test]
fn log_headers_need_a_known_tag_and_consistent_lengths() {
    let w = WINDOW as u32;
    for (tag, len, raw, ok) in [
        (TOUCH, 10, 10, true),
        (VERSION, 10, 10, true),
        (DATA, 5, 10, true),
        (DATA, w, w, true),
        (0x1234_5678, 10, 10, false),
        (TOUCH, 0, 0, false),
        (DATA, 13, 10, false),
        (DATA, 1, w + 1, false),
        (TOUCH, 5, 10, false),
    ] {
        let mut bytes = vec![0; 4];
        for field in [tag, len, raw] {
            bytes.extend(field.to_le_bytes());
        }
        assert_eq!(header(&bytes).is_ok(), ok, "{tag:x} {len} {raw}");
    }
}

#[test]
fn addresses_are_valid_only_inside_a_written_file() {
    let ends: log::Ends = [(3, 1 << 21)].into();
    let at = |file, offset, bytes| Address {
        file,
        offset,
        bytes,
    };
    let full = (HEADER + data::bound(WINDOW)) as u32;
    for (addr, ok) in [
        (at(3, 0, HEADER as u32 + 1), true),
        (at(3, 0, full), true),
        (at(3, (1 << 21) - full, full), true),
        (at(3, 0, HEADER as u32), false),
        (at(3, 0, full + 1), false),
        (at(3, (1 << 21) - full + 1, full), false),
        (at(4, 0, HEADER as u32 + 1), false),
    ] {
        assert_eq!(addr.valid(&ends), ok, "{addr:?}");
    }
}

#[test]
fn version_records_refuse_truncated_or_inconsistent_tables() {
    let span = |raw, start, len| Span {
        addr: Address {
            file: 0,
            offset: 0,
            bytes: 64,
        },
        raw,
        start,
        len,
    };
    let version = |size: usize, moved, spans: Vec<Span>| Version {
        moved,
        key: (1, [2; 32]),
        size,
        base: Base::None,
        points: vec![9; point_count(size)].into(),
        time: 1,
        spans,
    };
    let payload = |v: &Version| v.encode().unwrap()[HEADER..].to_vec();
    let decode = |bytes: &[u8]| {
        Version::decode(bytes)
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    let moved = Some(Relocation {
        order: 5,
        retired: true,
    });
    let good = version(10, moved, vec![span(20, 0, 4), span(20, 14, 6)]);
    let decoded = Version::decode(&payload(&good)).unwrap();
    assert_eq!(decoded.spans.len(), 2);
    assert!(decoded.moved.is_some_and(|m| m.order == 5 && m.retired));
    // A full span table of one-byte spans is accepted, one more is not.
    let ones = |n| version(n, None, vec![span(1, 0, 1); n]);
    assert_eq!(decode(&payload(&ones(MAX_SPANS))), Ok(()));
    let error = |text: &str| Err(text.to_owned());
    assert_eq!(
        decode(&payload(&ones(MAX_SPANS + 1))),
        error("invalid VERSION span table length")
    );
    let mut cases = vec![];
    // Relocation flag without its order.
    let mut bytes = payload(&version(4, None, vec![]))[..53].to_vec();
    bytes[52] |= 0x80;
    bytes.extend([0; 7]);
    cases.push((bytes, "invalid VERSION relocation"));
    // Checkpoints cut short: a two-checkpoint body with 12 bytes after the flags.
    let size = crate::dedup::SECOND_POINT;
    let mut bytes = payload(&version(size, None, vec![]))[..53].to_vec();
    bytes.extend([0; 12]);
    cases.push((bytes, "truncated VERSION checkpoints"));
    // A span table that is not whole 24-byte rows.
    let mut bytes = payload(&good);
    bytes.pop();
    cases.push((bytes, "invalid VERSION span table length"));
    for bad in [
        span(WINDOW as u32 + 1, 0, 10),
        span(20, 0, 0),
        span(20, 11, 10),
    ] {
        let size = bad.len.max(1) as usize;
        cases.push((
            payload(&version(size, None, vec![bad])),
            "invalid VERSION span range",
        ));
    }
    for (bytes, expected) in cases {
        assert_eq!(decode(&bytes), error(expected), "{expected}");
    }
}

#[test]
fn log_capacity_is_whole_files_in_seventy_percent_less_the_checkpoint_reserve() {
    // Three 104 MiB checkpoints and 1 MiB stay free.
    let reserve: u64 = 3 * (104 << 20) + (1 << 20);
    let file = 256 << 20;
    let need = 2 * file + reserve;
    let bytes = need.div_ceil(7) * 10;
    assert_eq!(log::capacity(bytes, file), 2);
    assert_eq!(log::capacity(bytes - 10, file), 1);
    assert_eq!(log::capacity(reserve * 10 / 7, file), 0);
}

#[test]
fn a_journal_without_its_volume_record_is_not_given_a_new_identity() {
    let dir = crate::test_support::Temp::create();
    let store = Store::open(&dir.0).unwrap();
    save(&store, 1, b"journal");
    drop(store);
    fs::remove_file(dir.0.join("volume")).unwrap();
    let Err(error) = Store::open(&dir.0) else {
        panic!("opened a journal without its volume")
    };
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
}

#[test]
fn file_masks_wrap_at_64_without_clearing_bits() {
    let ids: std::collections::BTreeSet<u32> = [1, 65, 3].into();
    assert_eq!(log::mask(&ids), 0b1010);
}

#[test]
fn copies_need_a_range_inside_the_base_and_only_large_packed_windows_are_kept() {
    let store = Store::default();
    let large = vec![b'w'; WINDOW / 8];
    let source = save(&store, 1, &large);
    let small = save(&store, 2, &large[..1000]);
    for (base, len, windows) in [(&small, 1000, 0), (&source, WINDOW / 8, 1)] {
        let mut o = open(base.tenant, &large[..len]);
        o.base = Base::Named {
            name: base.hash,
            replace: false,
            selected: true,
        };
        let mut w = store.begin(&o).unwrap().unwrap();
        for (at, n) in [(0, 0), (1, len as u32)] {
            let error = w.copy(at, n, |_| Ok(())).unwrap_err();
            assert_eq!(error.to_string(), "COPY outside base");
            w = store.begin(&o).unwrap().unwrap();
        }
        w.copy(0, len as u32, |_| Ok(())).unwrap();
        // Compressed frames of at least WINDOW / 8 raw bytes are kept.
        assert_eq!(store.log.lock().unwrap().windows.len(), windows, "{len}");
    }
}

#[test]
fn literal_appends_fill_each_window_exactly() {
    let store = Store::default();
    let mut bytes = vec![0; WINDOW / 4 * 6];
    blake3::Hasher::new().finalize_xof().fill(&mut bytes);
    let o = open(1, &bytes);
    let mut w = store.begin(&o).unwrap().unwrap();
    let (first, second) = bytes.split_at(WINDOW / 4 * 3);
    w.append(first);
    w.append(second);
    assert_eq!(w.commit().as_ref(), o.hash);
    assert_eq!(store.read(1, o.hash).unwrap(), bytes);
    let raws: Vec<_> = store
        .access((1, o.hash))
        .unwrap()
        .unwrap()
        .spans
        .iter()
        .map(|s| s.raw as usize)
        .collect();
    assert_eq!(raws, [WINDOW, WINDOW / 2]);
}
mod literals;

impl Store {
    // Every span of a version: its range in a DATA record decoded alone
    // (fresh scratch, no window cache), and the record's literal payloads.
    pub(crate) fn records_for_test(&self, tenant: i64, name: Name) -> Vec<(Bytes, Vec<Vec<u8>>)> {
        use bytes::Buf;
        let spans = self.access((tenant, name)).unwrap().unwrap().spans;
        let mut out = vec![];
        for s in spans {
            let file = self.log.lock().unwrap().file(s.addr).unwrap();
            let decoded = reader::load(&file, s.addr, DATA).unwrap();
            let mut disk = vec![0; s.addr.bytes as usize];
            file.read_exact_at(&mut disk, s.addr.offset as u64).unwrap();
            let mut cursor = &disk[HEADER..];
            let mut pieces = vec![];
            while !cursor.is_empty() {
                let len = (cursor.get_u16_le() & 0x7fff) as usize;
                pieces.push(cursor[..len].to_vec());
                cursor = &cursor[len..];
            }
            let range = decoded.slice(s.start as usize..(s.start + s.len) as usize);
            out.push((range, pieces));
        }
        out
    }
}
