//! Check packed EVENT order and encoding before downlink compression.
use super::*;
use std::collections::BTreeMap;

fn delta(id: u64, mut seq: u64, value: &[u8]) -> Frame {
    Frame(EVENT, id, record(&mut seq, DELTA, value))
}

#[test]
fn v1_slot_vectors() {
    // Flush each record separately to preserve order. 8193 advances
    // slot 1, forcing the next 1 to be explicit. 4097 must not alias.
    let wire = [
        15, 1, 3, 1, 1, b'a', // DELTAS, stream 1
        15, 1, 4, 0x81, 0x40, 1, b'b', // DELTAS, stream 8193
        10, 1, 3, 1, 2, b'c', // EVENT, explicit sequence 1
        15, 1, 4, 0x81, 0x20, 1, b'd', // DELTAS, stream 4097
    ];
    let mut frames = Frames::default();
    frames.push(&wire);
    let mut pack = Pack::default();
    let mut unpack = Unpack::default();
    let mut bytes = vec![];
    for (id, seq, value) in [(1, 0, b'a'), (8193, 1, b'b'), (1, 1, b'c'), (4097, 0, b'd')] {
        pack.write(&mut [delta(id, seq, &[value])], &mut bytes)
            .unwrap();
        let (Frame(tag, stream, data), _) = unpack.next(&mut frames).unwrap().unwrap();
        assert_eq!((tag, stream), (10, id));
        assert_eq!(data.as_ref(), [seq as u8, 2, value]);
    }
    assert_eq!(bytes, wire);
    assert!(unpack.next(&mut frames).unwrap().is_none());
}

#[test]
fn fragmented_batches_keep_stream_order_collisions_gaps_and_controls() {
    let mut pack = Pack::default();
    let mut unpack = Unpack::default();
    let mut frames = Frames::default();
    let mut expected = BTreeMap::<_, Vec<_>>::new();
    let mut actual = BTreeMap::<_, Vec<_>>::new();
    let alias = 8193;
    for mut batch in [
        vec![
            delta(13, 0, b"hi"),
            delta(1, 0, b""),
            delta(13, 1, b"x"),
            delta(1, 1, b"y"),
        ],
        vec![
            delta(1, 2, b"next"),
            delta(alias, 0, b"collision"),
            delta(13, 9, b"gap"),
        ],
        vec![
            delta(1, 3, &[1; 128]),
            delta(alias, 1, b"more"),
            delta(13, 10, b"end"),
            Frame::control(CLOSE, 13, &[OK]),
            delta(1, 4, b"tool"),
        ],
        vec![
            delta(u64::MAX, 0, b"large id"),
            delta(1, 5, &[0; 127]),
            delta(alias, 2, b""),
        ],
    ] {
        for f in &batch {
            expected.entry(f.1).or_default().push(f.bytes());
        }
        let mut wire = vec![];
        pack.write(&mut batch, &mut wire).unwrap();
        if actual.is_empty() {
            assert_eq!(wire[0], DELTAS);
            assert!(wire.len() < expected.values().flatten().map(Bytes::len).sum());
        }
        let size = wire.len();
        let mut counted = 0;
        for b in wire {
            frames.push(&[b]);
            while let Some((f, n)) = unpack.next(&mut frames).unwrap() {
                counted += n;
                actual.entry(f.1).or_default().push(f.bytes());
            }
        }
        assert_eq!(counted, size);
        assert_eq!(actual, expected);
    }
}

#[test]
fn charge_actual_varints_and_shared_header_once() {
    let mut frames = Frames::default();
    // DELTAS has two records: IDs 1 and 129 (one- and two-byte gaps),
    // value lengths 1 and 2, common header of 3.
    let wire = [CLOSE, 1, 1, OK, DELTAS, 2, 8, 1, 128, 1, 1, 2, 10, 11, 12];
    frames.push(&wire);
    let mut unpack = Unpack::default();
    for (id, expected) in [(1, 4), (1, 6), (129, 5)] {
        let (f, n) = unpack.next(&mut frames).unwrap().unwrap();
        assert_eq!((f.1, n), (id, expected));
    }
    assert!(unpack.next(&mut frames).unwrap().is_none());
}

#[test]
fn reject_invalid_columns_before_emitting_any_delta() {
    let mut overflow = vec![];
    varint(u64::MAX, &mut overflow);
    overflow.extend_from_slice(&[1, 0, 0]);
    for (n, data) in [
        (0, vec![]),
        (u64::MAX, vec![1, 0]),
        (1, vec![0, 0]),
        (2, vec![1, 128]),
        (1, vec![1]),
        (2, vec![1, 1, 0, 1]),
        (1, vec![1, 0, 1]),
        (2, overflow),
    ] {
        let mut frames = Frames::default();
        frames.push(&Frame(DELTAS, n, data.into()).bytes());
        assert!(Unpack::default().next(&mut frames).is_err());
    }
}

#[test]
fn controls_split_runs_and_long_values_stay_events() {
    let mut pack = Pack::default();
    let close = || Frame::control(CLOSE, 1, &[OK]);
    let mut wire = vec![];
    let mut frames = [delta(2, 0, b"b"), close(), delta(1, 0, b"a")];
    pack.write(&mut frames, &mut wire).unwrap();
    // Sorting by stream never moves a delta across the control frame.
    let expected = [
        &[DELTAS, 1, 3, 2, 1, b'b'][..],
        &close().bytes(),
        &[DELTAS, 1, 3, 1, 1, b'a'],
    ];
    assert_eq!(wire, expected.concat());
    for (len, packed) in [(127, true), (128, false)] {
        let event = || delta(3 + len as u64, 0, &vec![7; len]);
        let mut wire = vec![];
        pack.write(&mut [event()], &mut wire).unwrap();
        assert_eq!(wire[0] == DELTAS, packed, "{len}");
        assert_eq!(wire == event().bytes(), !packed, "{len}");
    }
}

#[test]
fn delta_sequences_stop_at_the_maximum_and_tails_at_their_credit() {
    let mut frames = Frames::default();
    frames.push(&delta(5, u64::MAX - 1, b"x").bytes());
    frames.push(&[DELTAS, 1, 3, 5, 1, b'y']);
    let mut unpack = Unpack::default();
    assert_eq!(unpack.next(&mut frames).unwrap().unwrap().0.1, 5);
    assert!(unpack.next(&mut frames).is_err());
    // Three same-stream deltas: the first plus a tail of at most `limit`.
    let run = [DELTAS, 3, 9, 1, 0, 0, 1, 1, 1, b'a', b'b', b'c'];
    let tail = |limit| {
        let mut frames = Frames::default();
        frames.push(&run);
        let mut unpack = Unpack::default();
        unpack.next(&mut frames).unwrap().unwrap();
        let tail = unpack.following(1, limit, 0).unwrap();
        (tail.iter().len(), tail.credit)
    };
    let (n, both) = tail(usize::MAX);
    assert_eq!(n, 2);
    assert_eq!(tail(both / 2), (1, both / 2));
    assert_eq!(tail(both / 2 + 1), (2, both));
}
