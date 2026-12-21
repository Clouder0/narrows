//! Check literal compression and scatter/gather boundaries without h2 framing.
use super::*;

#[test]
fn malformed_or_oversized_literals_never_expand_past_one_chunk() {
    for n in [16384, 16385, 8 * 16384] {
        let compressed = zstd::bulk::compress(&vec![42; n], 3).unwrap();
        let bytes = Bytes::from([&[2][..], &compressed].concat());
        assert_eq!(charge(&bytes), 16385);
        assert_eq!(expand(bytes, &[]).is_ok(), n == 16384);
    }
    assert!(expand(Bytes::from_static(b"\x02broken"), &[]).is_err());
    assert!(scan(&[]).is_err());
    assert!(scan(&[Bytes::new()]).is_err());
}

#[test]
fn threshold_uses_last_16k_across_empty_and_short_chunks() {
    let mut bytes = vec![0; 32768];
    blake3::Hasher::new().finalize_xof().fill(&mut bytes);
    let chunks = [
        Bytes::copy_from_slice(&bytes[..16384 + 100]),
        Bytes::new(),
        Bytes::copy_from_slice(&bytes[16384 + 100..]),
        Bytes::from(vec![b'x'; 255]),
        Bytes::copy_from_slice(&bytes[16384 + 500..16384 + 756]),
    ];
    let (hash, points, _) = scan(&chunks).unwrap();
    // Every prefix ends where its literal starts in memory, so zstd never
    // takes the slower extDict path, whether borrowed or gathered.
    let mut scratch = Vec::new();
    for (i, at) in [(0, 16384), (0, 300), (2, 0), (2, 100), (2, 16000), (4, 0)] {
        let n = 256.min(chunks[i].len() - at);
        let prior = [&chunks[..i].concat()[..], &chunks[i][..at]].concat();
        let (dict, raw) = literal(&chunks, i, at, n, &mut scratch);
        assert_eq!(dict, &prior[prior.len().saturating_sub(16384)..]);
        assert_eq!(raw, &chunks[i][at..at + n]);
        assert_eq!(dict.as_ptr_range().end, raw.as_ptr());
    }
    let size = bytes.len() + 511;
    let open = Open {
        method: http::Method::POST,
        tenant: 1,
        attempt: 0,
        session: None,
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        size,
        hash,
        headers: Default::default(),
        points,
        base: Base::None,
    };
    let upload = Upload::encode(1, &open, &chunks, Plan::literal(size)).unwrap();
    let mut frames = Frames::default();
    for block in upload.body {
        frames.push(&block.bytes);
    }
    let mut output = Vec::new();
    while let Some(Frame(BODY, _, data)) = frames.next().unwrap() {
        if output.len() == bytes.len() {
            // Very compressible, but below the threshold.
            assert_eq!((data[0], data.len()), (0, 256));
        } else if output.len() == bytes.len() + 255 {
            assert_eq!(data[0], 2);
            assert!(data.len() < 64);
        }
        let dict = &output[output.len().saturating_sub(LIT_PREFIX)..];
        output.extend_from_slice(&expand(data, dict).unwrap()[1..]);
    }
    assert!(output == chunks.concat());
}

#[test]
fn scattered_digest_checkpoint_and_literal_slices() {
    let mut raw = vec![0; 4 * 65536 + 37];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    let data = Bytes::from(raw);
    let chunks = [
        data.slice(..17),
        data.slice(17..4096),
        data.slice(4096..16384),
        data.slice(16384..),
    ];
    let (hash, points, parts) = scan(&chunks).unwrap();
    let contiguous = scan(std::slice::from_ref(&data)).unwrap();
    assert_eq!(hash, *blake3::hash(&data).as_bytes());
    assert_eq!(points, contiguous.1);
    assert_eq!(parts, contiguous.2);
    let open = Open {
        method: http::Method::POST,
        tenant: 1,
        attempt: 0,
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        session: None,
        headers: Default::default(),
        size: data.len(),
        points,
        hash,
        base: Base::None,
    };
    let upload = Upload::encode(1234, &open, &chunks, Plan::literal(data.len())).unwrap();
    let shared = upload
        .body
        .iter()
        .filter(|b| data.as_ptr_range().contains(&b.bytes.as_ptr()))
        .map(|b| b.bytes.len())
        .sum::<usize>();
    assert!(shared >= data.len() - 8192);
    let mut frames = Frames::default();
    let mut decoded = vec![];
    for chunk in upload.body {
        frames.push(&chunk.bytes);
        while let Some(frame) = frames.next().unwrap() {
            if frame.0 == BODY {
                let bytes = expand(
                    frame.2,
                    &decoded[decoded.len().saturating_sub(LIT_PREFIX)..],
                )
                .unwrap();
                decoded.extend_from_slice(&bytes[1..]);
            }
        }
    }
    assert!(decoded == data);
}

#[test]
fn an_open_header_may_fill_a_frame_up_to_eight_bytes() {
    let mut open = crate::test_support::open(1, b"x");
    let limit = crate::wire::MAX_FRAME - 8;
    let with_path = |open: &mut Open, len: usize| {
        open.path = format!("/{}", "a".repeat(len)).parse().unwrap();
        open.encoded_len().unwrap()
    };
    let start = limit - with_path(&mut open, 0) - 4;
    let len = (start..)
        .find(|&len| with_path(&mut open, len) >= limit)
        .unwrap();
    assert_eq!(with_path(&mut open, len), limit);
    bound(&open, 1, &Plan::literal(1)).unwrap();
    with_path(&mut open, len + 1);
    let error = bound(&open, 1, &Plan::literal(1)).unwrap_err();
    assert_eq!(error.to_string(), "OPEN header exceeds frame limit");
}

#[test]
fn bound_charges_each_frame_and_covers_the_widest_encoding() {
    let mut raw = vec![0; 2 * MAX_BODY_FRAME];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    let data = Bytes::from(raw);
    let chunks = [data.slice(..100), data.slice(100..)];
    let open = crate::test_support::open(1, &data);
    let plan = |ops: Vec<Op>| {
        let lit = ops
            .iter()
            .map(|op| match *op {
                Op::Lit(_, n) => n as usize,
                Op::Copy(..) => 0,
            })
            .sum();
        Plan {
            base: Base::None,
            ops,
            lit,
        }
    };
    let size = |chunks: usize, plan: &Plan| bound(&open, chunks, plan).unwrap() as usize;
    // A COPY frame with a 10-byte stream id is 21 bytes; a literal frame
    // adds 15 bytes of framing per MAX_BODY_FRAME - 1 bytes.
    let copies = |n: u32| plan((0..n).map(|i| Op::Copy(2 * i, 1)).collect());
    assert_eq!(size(1, &copies(2)) - size(1, &copies(1)), 21);
    let full = MAX_BODY_FRAME - 1;
    assert_eq!(
        size(1, &Plan::literal(full + 1)) - size(1, &Plan::literal(full)),
        1 + 15
    );
    // A scatter boundary costs a frame only when a literal can cross it.
    assert_eq!(size(3, &copies(1)), size(1, &copies(1)));
    assert_eq!(
        size(3, &Plan::literal(1)) - size(1, &Plan::literal(1)),
        2 * 15
    );
    let n = data.len() as u32;
    for p in [
        copies(3),
        Plan::literal(data.len()),
        plan(vec![Op::Copy(0, 1), Op::Lit(1, n - 1)]),
    ] {
        let limit = size(chunks.len(), &p);
        let upload = Upload::encode(u64::MAX, &open, &chunks, p).unwrap();
        let encoded = upload.body.iter().map(|b| b.bytes.len()).sum::<usize>();
        // The outer forwards OPEN without the size and count: header and
        // at most 14 bytes of framing.
        let forwarded = open.encoded_len().unwrap() + 14;
        assert!(forwarded + encoded <= limit, "{encoded} {limit}");
    }
    // Small COPY frames share one body block with the END.
    let upload = Upload::encode(1, &open, &chunks, copies(3)).unwrap();
    assert_eq!(upload.body.len(), 1);
    assert_eq!(upload.body[0].copy, 3 * 12);
}

#[test]
fn literals_expand_against_short_and_dictionary_like_prefixes() {
    let mut noise = vec![0; 2000];
    blake3::Hasher::new().finalize_xof().fill(&mut noise);
    let magic = zstd_safe::MAGIC_DICTIONARY.to_le_bytes();
    // zstd would read a prefix starting with its dictionary magic as a
    // formatted dictionary; shorter prefixes are raw content either way.
    let prefixes = [
        vec![],
        noise[..7].to_vec(),
        noise[..8].to_vec(),
        noise[..1000].to_vec(),
        [&magic[..], &noise[..1000]].concat(),
    ];
    for prefix in prefixes {
        let raw = [
            &prefix[prefix.len().saturating_sub(500)..],
            &noise[1000..1500],
            &[b'z'; 300],
        ]
        .concat();
        let mut compressed = vec![];
        compress(&prefix, &raw, &mut compressed).unwrap();
        let data = Bytes::from([&[LIT_ZSTD][..], &compressed].concat());
        let expanded = expand(data, &prefix).unwrap();
        assert_eq!(expanded[1..], raw, "prefix of {} bytes", prefix.len());
    }
}

#[test]
fn a_piece_costs_its_expanded_literal_plus_128() {
    let raw = [&[LIT_RAW][..], &[7; 999]].concat();
    assert_eq!(piece_cost(&raw), 1000 + 128);
    let packed = zstd::bulk::compress(&[0; MAX_LITERAL], 1).unwrap();
    let packed = [&[LIT_ZSTD][..], &packed].concat();
    assert!(packed.len() < 100);
    assert_eq!(piece_cost(&packed), 1 + MAX_LITERAL + 128);
}

struct Positional(Bytes);

impl crate::relay::Source for Positional {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read_at(offset, buf)
    }
}

#[test]
fn positional_scan_and_wire_match_contiguous_across_copy_and_window_boundaries() {
    use crate::relay::Source;
    let mut raw = vec![0; 4 * WINDOW + 17];
    blake3::Hasher::new().finalize_xof().fill(&mut raw);
    // A quoted value straddles the scan window. A LIT crossing the
    // second window compresses against bytes supplied by a COPY.
    raw[..2 * WINDOW].fill(b'x');
    raw[0] = b'"';
    raw[WINDOW + 7] = b'"';
    raw.copy_within(2 * WINDOW - 8000..2 * WINDOW, 2 * WINDOW);
    let bytes = Bytes::from(raw);
    let body = Arc::new(Positional(bytes.clone()));
    let (hash, points, parts, checks) = scan_source(&*body, bytes.len()).unwrap();
    assert_eq!(
        (hash, points, parts),
        scan(std::slice::from_ref(&bytes)).unwrap()
    );
    assert_eq!(checks.len(), 5);
    let backing = Arc::new(Backing {
        body,
        checks,
        guard: Arc::new(()),
    });
    let open = crate::test_support::open(1, &bytes);
    let plan = || Plan {
        base: Base::None,
        ops: vec![
            Op::Copy(117, (2 * WINDOW - 1) as u32),
            Op::Lit((2 * WINDOW - 1) as u32, (2 * WINDOW + 18) as u32),
        ],
        lit: 2 * WINDOW + 18,
    };
    let wire = |upload: Upload| {
        let mut data = upload.open.to_vec();
        for block in upload.body {
            data.extend_from_slice(&block.bytes);
        }
        data
    };
    let contiguous = Upload::encode(7, &open, std::slice::from_ref(&bytes), plan()).unwrap();
    let streamed = Upload::direct(7, &open, backing, plan()).unwrap();
    assert_eq!(wire(streamed), wire(contiguous));

    let scatter = vec![
        bytes.slice(..3),
        Bytes::new(),
        bytes.slice(3..8),
        bytes.slice(8..),
    ];
    let mut buf = [0; 12];
    assert_eq!(Source::len(&scatter), bytes.len() as u64);
    assert_eq!(scatter.read_at(2, &mut buf).unwrap(), 12);
    assert_eq!(buf, bytes[2..14]);
    assert_eq!(
        scatter.read_at(bytes.len() as u64 - 1, &mut buf).unwrap(),
        1
    );
    assert_eq!(scatter.read_at(u64::MAX, &mut buf).unwrap(), 0);
}
