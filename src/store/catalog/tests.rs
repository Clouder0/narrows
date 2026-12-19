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
