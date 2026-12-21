//! Exercise the wire-to-disk handoff and decode windows out of order.
use super::*;
use crate::{
    dedup::{LIT_RAW, LIT_ZSTD},
    upload,
    wire::MAX_BODY_FRAME,
};
use bytes::Buf;

// Use a legal non-default checksum flag so re-encoding a reusable frame
// is observable even when it would have used the same prefix.
fn literal(write: &mut Write<'_>, plain: &[u8], prefix: &[u8]) -> Vec<u8> {
    use zstd::zstd_safe::{CCtx, CParameter};
    let mut ctx = CCtx::default();
    ctx.set_parameter(CParameter::ChecksumFlag(true)).unwrap();
    ctx.ref_prefix(prefix).unwrap();
    let mut packed = Vec::with_capacity(MAX_BODY_FRAME - 1);
    ctx.compress2(&mut packed, plain).unwrap();
    let wire = [&[LIT_ZSTD][..], &packed].concat();
    let mut decoder = upload::Expansion::default();
    let decoded = &decoder.expand(&wire, prefix).unwrap()[1..];
    assert_eq!(decoded, plain);
    write.literal(decoded, &wire, prefix);
    packed
}

#[test]
fn cut_splits_one_frame_and_the_following_prefix_still_crosses_the_cut() {
    let dir = Temp::create();
    let store = Store::open(&dir.0).unwrap();
    const N: usize = MAX_BODY_FRAME - 1;
    let mut pattern = [0; 4096];
    blake3::Hasher::new().finalize_xof().fill(&mut pattern);
    let body = pattern.repeat(3 * WINDOW / pattern.len());
    let o = open(17, &body);
    let mut w = store.begin(&o).unwrap().unwrap();
    let mut packed = vec![];
    for (i, plain) in body.chunks(N).enumerate() {
        let at = i * N;
        let prefix = &body[at.saturating_sub(LIT_PREFIX)..at];
        if plain.len() < 256 {
            w.literal(plain, &[LIT_RAW], prefix);
        } else {
            packed.push(literal(&mut w, plain, prefix));
        }
        assert_eq!(w.tail.capacity(), 0);
        assert!(w.lit.bytes.capacity() <= HEADER + data::bound(WINDOW));
    }
    assert_eq!(w.commit().as_ref(), o.hash);
    drop(store);
    let store = Store::open(&dir.0).unwrap();
    let spans = store.access((17, o.hash)).unwrap().unwrap().spans;
    assert_eq!(spans.len(), 3);
    for (i, s) in spans.iter().enumerate().rev() {
        let file = store.log.lock().unwrap().file(s.addr).unwrap();
        // Fresh scratch, no reader cache, no previous record or COPY.
        let bytes = reader::load(&file, s.addr, DATA).unwrap();
        assert!(bytes == body[i * WINDOW..][..WINDOW]);
        let mut disk = vec![0; s.addr.bytes as usize];
        file.read_exact_at(&mut disk, s.addr.offset as u64).unwrap();
        let mut cursor = &disk[HEADER..];
        let first = i * WINDOW / N;
        for (index, original) in packed.iter().enumerate().skip(first).take(3) {
            let len = cursor.get_u16_le() as usize;
            let (piece, rest) = cursor.split_at(len);
            assert_eq!(
                piece == original,
                i == 0 || index >= first + 2,
                "record {i} frame {index}"
            );
            cursor = rest;
        }
    }
    assert!(store.read(18, o.hash).is_none());
    expect(&store, &o, &body);
}

#[test]
fn copy_bytes_cannot_supply_a_record_prefix_even_after_a_literal() {
    let store = Store::default();
    let mut base = vec![0; LIT_PREFIX];
    blake3::Hasher::new().finalize_xof().fill(&mut base);
    let old = save(&store, 1, &base);
    let first = vec![42; LIT_PREFIX];
    let last = &base[12288..];
    let body = [&first[..], &base, last].concat();
    let o = based(&old, &body);
    let mut w = store.begin(&o).unwrap().unwrap();
    literal(&mut w, &first, &[]);
    w.copy(0, base.len() as u32, |_| Ok(())).unwrap();
    let external = literal(
        &mut w,
        &body[2 * LIT_PREFIX..],
        &body[LIT_PREFIX..2 * LIT_PREFIX],
    );
    assert!(external.len() < 100, "encoded size {}", external.len());
    assert!(!w.lit.bytes.ends_with(&external));
    assert_eq!(w.commit().as_ref(), o.hash);
    expect(&store, &o, &body);
}

#[test]
fn tiny_raw_literals_share_headers_and_cannot_grow_the_record_unboundedly() {
    let mut r = data::Record::default();
    let bytes = [12; 256];
    let mut packed = vec![];
    upload::compress(&[], &bytes, &mut packed).unwrap();
    for _ in 0..WINDOW / 2 {
        r.push(WINDOW, &[42], &[], Some(&[])).unwrap();
    }
    for _ in 0..WINDOW / 2 / 257 {
        r.push(WINDOW, &bytes, &[], Some(&packed)).unwrap();
        r.push(WINDOW, &[42], &[], Some(&[])).unwrap();
    }
    assert!(r.bytes.capacity() <= HEADER + data::bound(WINDOW));
    let decoded = data::decode(&mut None, &r.bytes[HEADER..], r.raw).unwrap();
    assert!(decoded[..WINDOW / 2].iter().all(|&b| b == 42));
    for chunk in decoded[WINDOW / 2..].chunks(257) {
        assert_eq!(&chunk[..256], &bytes);
        assert_eq!(chunk[256], 42);
    }
}

#[test]
fn bad_literal_with_valid_record_crc_fails_base_lookup_and_copy() {
    let store = Store::default();
    let body = vec![23; 42_000];
    let o = save(&store, 1, &body);
    let span = store.access((1, o.hash)).unwrap().unwrap().spans[0];
    let file = store.log.lock().unwrap().file(span.addr).unwrap();
    let mut record = vec![0; span.addr.bytes as usize];
    file.read_exact_at(&mut record, span.addr.offset as u64)
        .unwrap();
    for broken in [0u16, 0xffff, 1] {
        record[HEADER..HEADER + 2].copy_from_slice(&broken.to_le_bytes());
        seal(&mut record, DATA, body.len());
        check(&record).unwrap();
        file.write_all_at(&record, span.addr.offset as u64).unwrap();
        assert!(store.best(&o).unwrap().is_empty());
        let next = based(&o, &body);
        let mut w = store.begin(&next).unwrap().unwrap();
        assert!(w.copy(0, 100, |_| panic!("served corrupt DATA")).is_err());
    }
}

// data::bound's worst case: a relay frame one byte shorter than its
// 256-byte literal, then a 1-byte raw run, repeated to a full window.
#[test]
fn shortest_frames_between_raw_bytes_stay_within_the_bound() {
    let mut r = data::Record::default();
    let plain = [7u8; 256];
    let frame = [9u8; 255];
    while r.raw + 257 <= WINDOW {
        r.push(WINDOW, &plain, &[], Some(&frame)).unwrap();
        r.push(WINDOW, &[1], &[], Some(&[])).unwrap();
        assert!(r.bytes.len() <= HEADER + data::bound(r.raw));
    }
    assert!(r.bytes.capacity() <= HEADER + data::bound(WINDOW));
    // Within 1 % of the bound, so a tighter bound fails here.
    assert!(r.bytes.len() * 100 > (HEADER + data::bound(r.raw)) * 99);
    r.finish();
    header(&r.bytes).unwrap();
}
