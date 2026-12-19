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
fn legacy_segment_names_record_creation_instead_of_expiry() {
    let dir = Temp::create();
    fs::write(dir.0.join("volume"), [1; 16]).unwrap();
    for name in ["0001-100.log", "0002-h4001.log", "0003-g4002.log"] {
        fs::write(dir.0.join(name), []).unwrap();
    }
    let (_, log) = Log::discover_at(&dir.0, Some(100)).unwrap();
    for (id, expiry) in [(1, 4000), (2, 4001), (3, 4002)] {
        assert_eq!(log.segments[&id].expires, expiry);
    }
}
