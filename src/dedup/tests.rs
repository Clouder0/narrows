//! Compare streaming and contiguous cuts, independent of the upload codec.
use super::*;

fn check_scan(data: &[u8]) -> (Points, Parts) {
    use bytes::Bytes;
    let contiguous = Bytes::copy_from_slice(data);
    let (hash, points, parts) = crate::upload::scan(std::slice::from_ref(&contiguous)).unwrap();
    assert_eq!(hash, *blake3::hash(data).as_bytes());
    assert_eq!(points.len(), point_count(data.len()));
    let checkpoints = [4096, 16384]
        .into_iter()
        .chain((65536..=data.len()).step_by(65536));
    for (&point, n) in points.iter().zip(checkpoints) {
        assert_eq!(
            point.to_le_bytes(),
            blake3::hash(&data[..n]).as_bytes()[..8],
            "prefix {n}"
        );
    }
    let chunks: Vec<_> = (0..data.len())
        .step_by(11777)
        .map(|at| contiguous.slice(at..(at + 11777).min(data.len())))
        .collect();
    let scattered = crate::upload::scan(&chunks).unwrap();
    assert_eq!(scattered.0, hash);
    assert_eq!(scattered.1, points);
    assert_eq!(scattered.2, parts);
    assert_eq!(fingerprint(data).unwrap(), parts);
    (points, parts)
}

#[test]
fn parts_only_matches_streaming_at_boundaries() {
    assert!(fingerprint(b"").unwrap().is_empty());
    for n in [64, 4096, 16384, 65536, PIECE] {
        for len in [n - 1, n, n + 1] {
            let body = format!(r#""{}"  "#, "v".repeat(len));
            let data = body.as_bytes();
            let mut stream = StreamingParts::default();
            for chunk in data.chunks(4093) {
                stream.update(chunk);
            }
            let parts = fingerprint(data).unwrap();
            assert_eq!(parts.as_ref(), stream.finish());
            assert_eq!(
                parts.len(),
                if len < 64 { 1 } else { 2 + len.div_ceil(PIECE) }
            );
        }
    }
}

#[test]
fn raw_string_values_only_across_all_frame_cuts() {
    let value = format!(r#"{}\"{}\\"#, "x".repeat(20), "y".repeat(40));
    assert_eq!(value.len(), 64);
    let body = format!(
        r#"{{"{}"   :["{}","{}","{}"]}}"#,
        "k".repeat(75),
        "x".repeat(63),
        value,
        "a".repeat(65)
    );
    let body = body.as_bytes();
    let parts = fingerprint(body).unwrap();
    assert_eq!(parts.len(), 5);
    assert_eq!(parts[1].hash, xxh3_64(value.as_bytes()));
    assert_eq!(parts[3].len, 65);
    for cut in 0..=body.len() {
        let mut streaming = StreamingParts::default();
        streaming.update(&body[..cut]);
        streaming.update(&body[cut..]);
        assert_eq!(streaming.finish(), parts.as_ref());
    }
}

#[test]
fn checkpoints_depend_on_every_prefix_byte_but_no_lookahead() {
    // The colon deciding whether the second long string is a key comes
    // after checkpoint 1. The next string crosses checkpoints 2 and 3.
    let prefix = format!(r#"["{}","{}" "#, "x".repeat(88), "a".repeat(4001));
    assert_eq!(prefix.len(), 4096);
    let value = format!(r#"{prefix},"{}"]"#, "v".repeat(2 * 65536));
    let data = value.as_bytes();
    let (points, parts) = check_scan(data);
    let key = format!(r#"{prefix}:0"#);
    let (other, key_parts) = check_scan(key.as_bytes());
    assert_eq!(parts[3].len, 4001);
    assert_eq!(key_parts.len(), 3);
    assert_eq!(points[0], other[0]);
    for (i, start) in [0, 4096, 16384, 65536].into_iter().enumerate() {
        let mut altered = data.to_vec();
        altered[start + 5] ^= 1;
        let changed = crate::upload::digest_body(&altered).1;
        assert_eq!(points[..i], changed[..i]);
        for j in i..points.len() {
            assert_ne!(points[j], changed[j]);
        }
    }
}

#[test]
fn long_values_prefixes_and_fixed_tail_are_frame_independent() {
    let body = format!(
        r#"["{}",{}0]"#,
        "a".repeat(PIECE + 8),
        format!("\"{}\",", "z".repeat(64)).repeat(MAX_PARTS)
    );
    let data = body.as_bytes();
    let (_, parts) = check_scan(data);
    assert_eq!((parts[1].len, parts[2].len), (PIECE as u32, 8));
    assert!(parts.len() <= MAX_PARTS);
    // Values stop at the first one after which the parts so far, one glue,
    // its pieces and the rest of a maximal body in 64 KiB tail pieces would
    // exceed MAX_PARTS: 61486 + 1 + 1 + 4048 = 65536 still fits, so value
    // part 61486 is the last; the remaining 2.4 MB become 37 tail pieces.
    assert_eq!(parts.iter().rposition(|p| p.len == 64), Some(61486));
    assert_eq!(parts.len(), 61523);

    assert_eq!(parts[parts.len() - 2].len, 65536);

    assert_eq!(
        parts.iter().map(|p| p.len as usize).sum::<usize>(),
        data.len()
    );
    let mut encoded = vec![];
    write_parts(&parts, &mut encoded);
    assert!(encoded.len() > 65536);
    assert_eq!(read_parts(&encoded).unwrap(), parts);
    encoded.push(0);
    assert!(read_parts(&encoded).is_err());
}

#[test]
fn replacement_counts_distinct_source_bytes_and_ask_is_strict() {
    let a = Part { len: 90, hash: 1 };
    let b = Part { len: 10, hash: 2 };
    let old: Parts = vec![a, b].into();
    let diff = |parts: &[Part]| Plan::choose([9; 32], parts, Some(([8; 32], old.clone())), false);
    assert_eq!(diff(&[a]).base.replaced(), None);
    assert_eq!(diff(&[a, b]).base.replaced(), Some([8; 32]));
    let old: Parts = vec![b, a].into();
    assert_eq!(
        Plan::choose([9; 32], &[a], Some(([8; 32], old)), false)
            .base
            .replaced(),
        Some([8; 32])
    );
    assert_eq!(diff(&[b; 10]).base.replaced(), None);
    assert_eq!(diff(&[a, b]).ops, [Op::Copy(0, 100)]);
    assert_eq!(
        diff(&[
            a,
            Part {
                len: 65536,
                hash: 3
            }
        ])
        .lit,
        65536
    );
    assert_eq!(
        diff(&[
            a,
            Part {
                len: 65536 + 1,
                hash: 3
            }
        ])
        .base,
        Base::Ask
    );
}

#[test]
fn part_tables_and_body_ops_have_exact_bounds() {
    let part = |len: u32| [&7u64.to_le_bytes()[..], &len.to_le_bytes()].concat();
    assert!(read_parts(&part(0)).is_err());
    assert_eq!(read_parts(&part(1)).unwrap()[0], Part { hash: 7, len: 1 });
    let half = (MAX_BODY / 2) as u32;
    assert_eq!(
        read_parts(&[part(half), part(half)].concat())
            .unwrap()
            .len(),
        2
    );
    assert!(read_parts(&[part(half), part(half + 1)].concat()).is_err());
    let literal = |n: usize| [&[LIT_RAW][..], &vec![b'x'; n]].concat();
    assert!(Op::decode(&literal(0)).is_err());
    assert_eq!(Op::decode(&literal(1)).unwrap(), Op::Lit(1, 1));
    assert_eq!(
        Op::decode(&literal(MAX_LITERAL)).unwrap(),
        Op::Lit(1, MAX_LITERAL as u32)
    );
    assert!(Op::decode(&literal(MAX_LITERAL + 1)).is_err());
    let copy = [&[COPY][..], &3u32.to_le_bytes(), &4u32.to_le_bytes()].concat();
    assert_eq!(Op::decode(&copy).unwrap(), Op::Copy(3, 4));
    assert!(Op::decode(&copy[..8]).is_err());
    assert!(Op::decode(&[copy.as_slice(), &[0]].concat()).is_err());
    assert!(Op::decode(&[LIT_ZSTD, 0]).is_err());
}

#[test]
fn escaped_quote_before_the_closing_quote_and_empty_streams() {
    assert!(StreamingParts::default().finish().is_empty());
    // An escaped quote right before the closing one, then a key.
    let body = format!(r#"["{}\"",{{"{}\\":1}}]"#, "q".repeat(70), "k".repeat(70));
    let body = body.as_bytes();
    let parts = fingerprint(body).unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[1].len, 72);
    for cut in 0..=body.len() {
        let mut streaming = StreamingParts::default();
        streaming.update(&body[..cut]);
        streaming.update(&body[cut..]);
        assert_eq!(streaming.finish(), parts.as_ref(), "cut {cut}");
    }
}

#[test]
fn overflow_reserves_one_glue_the_value_pieces_and_a_maximal_tail() {
    let tail = |end: usize| (MAX_BODY - end).div_ceil(TAIL_PIECE);
    // A value of two pieces that starts past the first two pieces.
    let (start, end) = (2 * PIECE, 3 * PIECE + 1);
    let fits = MAX_PARTS - 1 - 2 - tail(end);
    assert!(!overflow(fits, start, end));
    assert!(overflow(fits + 1, start, end));
}
