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
