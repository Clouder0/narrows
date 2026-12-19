//! Exercise the public IR codec independently of the transport.
use narrows::ir::{Decoder, Encoder};

fn roundtrip(n: usize, sse: bool) {
    // No event terminator. Even an oversized, truncated SSE stream is lossless.
    let input: Vec<_> = (0..n).map(|i| 32 + (i % 201) as u8).collect();
    let mut encoder = Encoder::default();
    let mut records = vec![];
    encoder.push(&input, sse, &mut records);
    encoder.flush(&mut records);
    let mut decoder = Decoder::default();
    let mut decoded = vec![];
    for record in &records {
        decoder.decode(record, &mut decoded).unwrap();
    }
    assert_eq!(decoded, input);
    assert_eq!(records.len(), n.div_ceil(16384));
}

#[test]
fn raw_boundary() {
    roundtrip(16384, false);
    roundtrip(16385, false);
}

#[test]
fn raw_many_records() {
    roundtrip(16384 * 130 + 17, false);
}

#[test]
fn sse_boundaries() {
    for n in [16384, 16385, 16384 * 130 + 17] {
        roundtrip(n, true);
    }
}

#[test]
fn raw_preserves_empty_and_full_records() {
    let mut encoder = Encoder::default();
    let mut records = vec![];
    encoder.push(&[], false, &mut records);
    encoder.push(&[42; 16384], false, &mut records);
    encoder.push(b"x", false, &mut records);
    encoder.flush(&mut records);
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].as_ref(), [0, 0]);
    assert_eq!(records[1].as_ref(), [&[1, 0][..], &[42; 16384]].concat());
    assert_eq!(records[2].as_ref(), [2, 0, b'x']);
}
