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
    for i in [2, 4] {
        let prior = chunks[..i].concat();
        assert_eq!(&*prefix(&chunks, i, 0), &prior[prior.len() - 16384..]);
    }
    let size = bytes.len() + 511;
    let open = Open {
        method: http::Method::POST,
        tenant: 1,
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
