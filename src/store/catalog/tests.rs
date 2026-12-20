//! Check exact and prefix lookups without journal I/O.
use super::*;
#[test]
fn bounded_candidate_slots_released_by_retirement_and_expiry() {
    let mut index = Catalog::default();
    let mut v = Version {
        moved: None,
        key: (1, [0; 32]),
        size: MAX_BODY,
        base: Base::None,
        points: vec![0; point_count(MAX_BODY)].into(),
        time: 1,
        spans: vec![],
    };
    let mut serial = 0;
    while index.room(&v) {
        let next = Version {
            key: (v.key.0 + 1, v.key.1),
            points: v.points.clone(),
            spans: vec![],
            ..v
        };
        serial += 1;
        index.publish(
            Address {
                file: 0,
                offset: serial,
                bytes: 64,
            },
            v,
        );
        v = next;
        assert!(index.slots <= PREFIXES);
    }
    let count = index.entries.len();
    assert_eq!(count, PREFIXES / point_count(MAX_BODY));
    v.key = (1, [1; 32]);
    assert!(!index.room(&v));
    v.base = Base::Named {
        name: [0; 32],
        replace: true,
        selected: false,
    };
    assert!(index.room(&v));
    index.publish(
        Address {
            file: 0,
            offset: serial + 1,
            bytes: 64,
        },
        v,
    );
    assert_eq!(index.points.len(), count);
    assert_eq!(index.entries.len(), count + 1);
    assert_eq!(index.slots, count * point_count(MAX_BODY));
    index.expire(3601);
    assert_eq!(index.slots, 0);
    assert!(index.entries.is_empty() && index.points.is_empty() && index.prefixes.is_empty());
}

#[test]
fn snapshot_keeps_cut_across_touch_retirement_replacement_and_new_names() {
    let mut index = Catalog::default();
    let publish = |index: &mut Catalog, id: u8, time: u64, base| {
        index.publish(
            Address {
                file: 1,
                offset: time as u32,
                bytes: 80,
            },
            Version {
                moved: None,
                key: (1, [id; 32]),
                size: 4096,
                base,
                points: vec![time].into(),
                time,
                spans: vec![],
            },
        );
    };
    for id in [1, 3, 4, 5] {
        publish(&mut index, id, id.into(), Base::None);
    }
    let mut expected = Vec::with_capacity(1024);
    index.freeze();
    assert!(index.save_chunk(&mut expected).unwrap());
    index.thaw();

    index.freeze();
    let mut one = Vec::with_capacity(88);
    assert!(!index.save_chunk(&mut one).unwrap());
    assert_eq!(one.len(), 88);
    let mut result = one.clone();
    publish(
        &mut index,
        2,
        6,
        Base::Named {
            name: [3; 32],
            replace: true,
            selected: false,
        },
    );
    index.touch((1, [4; 32]), 7);
    index.touch((1, [4; 32]), 8);
    publish(&mut index, 5, 9, Base::None);
    publish(&mut index, 1, 10, Base::None);
    loop {
        one.clear();
        let done = index.save_chunk(&mut one).unwrap();
        assert_eq!(one.len(), 88);
        result.extend_from_slice(&one);
        if done {
            break;
        }
    }
    index.thaw();
    assert_eq!(result, expected);
    assert_eq!(index.entries[&(1, [4; 32])].used, 8);
    assert_eq!(index.lookup(1, &[3], 10), None);
    assert_eq!(index.lookup(1, &[6], 10), Some((1, [2; 32])));
}

#[test]
fn room_credits_a_replaced_base_older_than_the_move_and_the_key_itself() {
    let n = point_count(MAX_BODY);
    let version = |tenant: i64, name: u8, base: Base, moved| Version {
        moved,
        key: (tenant, [name; 32]),
        size: MAX_BODY,
        base,
        points: vec![0; n].into(),
        time: 1,
        spans: vec![],
    };
    let mut index = Catalog::default();
    let mut offset = 0;
    let mut publish = |index: &mut Catalog, v| {
        offset += 1;
        let addr = Address {
            file: 0,
            offset,
            bytes: 64,
        };
        index.publish(addr, v);
    };
    // The base of tenant 1 has order 1; then fill every prefix slot.
    publish(&mut index, version(1, 0, Base::None, None));
    let mut tenant = 2;
    while index.room(&version(tenant, 0, Base::None, None)) {
        publish(&mut index, version(tenant, 0, Base::None, None));
        tenant += 1;
    }
    // Republishing a present key reuses its own slots.
    assert!(index.room(&version(2, 0, Base::None, None)));
    // A relocated replacement may count the base's slots only if the base
    // is older than the version it moves.
    let replace = Base::Named {
        name: [0; 32],
        replace: true,
        selected: false,
    };
    for (order, fits) in [(2, true), (1, false), (0, false)] {
        let moved = Some(Relocation {
            order,
            retired: false,
        });
        assert_eq!(index.room(&version(1, 9, replace, moved)), fits, "{order}");
    }
    // Removing a key releases its entry, slots and prefixes.
    let (entries, slots) = (index.entries.len(), index.slots);
    index.remove((2, [0; 32]));
    assert_eq!((index.entries.len(), index.slots), (entries - 1, slots - n));
    assert!(!index.points.contains_key(&(2, [0; 32])));
    assert!(index.prefixes.keys().all(|k| k.0 != 2));
}

#[test]
fn load_refuses_rows_past_the_checkpoint_limits_or_their_file() {
    let max = point_count(MAX_BODY);
    let addr = Address {
        file: 0,
        offset: 1,
        bytes: 64,
    };
    let ends: log::Ends = [(0, 1 << 20)].into();
    let row = |name: u8, files: u64, count: usize| {
        let mut out = vec![];
        out.extend(1i64.to_le_bytes());
        out.extend([name; 32]);
        out.extend(5u64.to_le_bytes());
        addr.put(&mut out);
        out.extend(files.to_le_bytes());
        out.extend(1u64.to_le_bytes());
        out.extend((count as u32).to_le_bytes());
        for hash in 0..count as u64 {
            out.extend(hash.to_le_bytes());
        }
        out
    };
    let load = |rows: &[Vec<u8>]| {
        let mut bytes = (rows.len() as u32).to_le_bytes().to_vec();
        rows.iter().for_each(|r| bytes.extend(r));
        let mut input = &bytes[..];
        Catalog::load(
            |buf| {
                let (head, rest) = input.split_at(buf.len());
                buf.copy_from_slice(head);
                input = rest;
                Ok(())
            },
            &ends,
        )
    };
    let bit = addr.bit();
    let loaded = load(&[row(1, bit, max), row(2, bit, max)]).unwrap();
    assert_eq!((loaded.entries.len(), loaded.slots), (2, 2 * max));
    for rows in [
        vec![row(1, bit, max + 1)],
        vec![row(1, 0, 1)],
        vec![row(1, bit, 1), row(1, bit, 1)],
    ] {
        let Err(error) = load(&rows) else {
            panic!("{} rows loaded", rows.len())
        };
        assert_eq!(
            error.to_string(),
            "invalid catalog key, file mask or checkpoints"
        );
    }
}

#[test]
fn a_snapshot_chunk_stops_before_a_row_would_grow_the_buffer() {
    let mut index = Catalog::default();
    let points = point_count(MAX_BODY);
    index.publish(
        Address {
            file: 0,
            offset: 1,
            bytes: 64,
        },
        Version {
            moved: None,
            key: (1, [0; 32]),
            size: MAX_BODY,
            base: Base::None,
            points: vec![7; points].into(),
            time: 1,
            spans: vec![],
        },
    );
    let row = 80 + 8 * points;
    for (capacity, done) in [(row - 1, false), (row, true)] {
        index.freeze();
        let mut out = Vec::with_capacity(capacity);
        let capacity = out.capacity();
        assert_eq!(index.save_chunk(&mut out).unwrap(), done, "{capacity}");
        assert_eq!(out.len(), if done { row } else { 0 });
        assert_eq!(out.capacity(), capacity);
    }
    // Thawing ends the snapshot; a late chunk is refused.
    index.thaw();
    let error = index.save_chunk(&mut Vec::with_capacity(row)).unwrap_err();
    assert_eq!(error.to_string(), "snapshot invalidated");
}
