//! Check file allocation and discovery separately from record replay.
use super::*;
#[test]
fn preallocates_then_rotates_at_five_minutes_and_before_overflow() {
    let store = Store::default();
    let data = frame(DATA, b"literal").unwrap();
    let mut log = store.log.lock().unwrap();
    let t = now();
    let addr = log.append(&data, t).unwrap();
    assert_eq!(
        log.file(addr).unwrap().metadata().unwrap().len(),
        FILE_BYTES
    );
    assert_eq!(log.append(&data, t + 299).unwrap().file, 0);
    assert_eq!(log.append(&data, t + 300).unwrap().file, 1);
    log.ends.insert(1, (FILE_BYTES - data.len() as u64) as u32);
    let last = log.append(&data, t + 301).unwrap();
    assert_eq!(last.end(), FILE_BYTES);
    assert_eq!(log.append(&data, t + 301).unwrap().file, 2);
}

#[test]
fn segment_names_require_kind_and_expiry() {
    let dir = Temp::create();
    drop(Log::discover_at(&dir.0, Some(100)).unwrap());
    for name in ["0001-s4000.log", "0002-h4001.log", "0003-g4002.log"] {
        fs::write(dir.0.join(name), []).unwrap();
    }
    let (_, log) = Log::discover_at(&dir.0, Some(100)).unwrap();
    for (id, expiry) in [(1, 4000), (2, 4001), (3, 4002)] {
        assert_eq!(log.segments[&id].expires, expiry);
    }
    drop(log);
    fs::write(dir.0.join("0004-100.log"), []).unwrap();
    assert!(Log::discover_at(&dir.0, Some(100)).is_err());
}

#[test]
fn volume_requires_exact_length_and_magic() {
    let dir = Temp::create();
    for len in [16, 28, 32, 33] {
        fs::write(dir.0.join("volume"), vec![1; len]).unwrap();
        assert!(Log::discover_at(&dir.0, Some(100)).is_err());
    }
}

#[test]
fn old_volume_or_log_invalidates_before_announcing_the_uuid() {
    for old in ["volume", "log", "orphan"] {
        let dir = Temp::create();
        let store = Store::open(&dir.0).unwrap();
        let uuid = store.volume;
        let mut log = store.log.lock().unwrap();
        let addr = log.append(&frame(DATA, b"old").unwrap(), now()).unwrap();
        let path = log.path_for_test(addr.file).to_owned();
        drop(log);
        store.checkpoint().unwrap();
        drop(store);
        let volume = dir.0.join("volume");
        if old == "volume" {
            File::options()
                .write(true)
                .open(&volume)
                .unwrap()
                .write_all_at(b"NR1U", 0)
                .unwrap();
        } else {
            File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .write_all_at(b"NR1D", 4)
                .unwrap();
            if old == "orphan" {
                fs::remove_file(&volume).unwrap();
            }
        }
        let next = Store::open(&dir.0).unwrap();
        assert_ne!(uuid, next.volume);
        assert!(fs::read(&volume).unwrap().starts_with(b"NR2U"));
        assert!(!path.exists() && !dir.0.join("index.1").exists());
        assert_eq!(next.test_sequence(), 0);
        let fresh = next.volume;
        drop(next);
        assert_eq!(Store::open(&dir.0).unwrap().volume, fresh);
    }
}

#[test]
fn old_record_in_an_nr2_tail_cannot_be_truncated_and_reused_under_the_same_uuid() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    let uuid = store.volume;
    let mut log = store.log.lock().unwrap();
    log.append(&frame(DATA, b"new").unwrap(), now()).unwrap();
    let old = u32::from_le_bytes(*b"NR1D");
    log.append(&frame(old, b"old").unwrap(), now()).unwrap();
    drop(log);
    drop(store);
    assert!(Store::open(&dir.0).is_err());
    let next = Store::open(&dir.0).unwrap();
    assert_ne!(uuid, next.volume);
    assert!(next.log.lock().unwrap().segments.is_empty());
}
