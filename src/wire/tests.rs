//! Check frame fragmentation and metadata errors without running a transport.
use super::*;
#[test]
fn empty_body_requires_its_digest_and_no_base() {
    let mut open = Open {
        method: http::Method::POST,
        tenant: 1,
        attempt: 0,
        session: None,
        target: "127.0.0.1:1".parse().unwrap(),
        path: "/".parse().unwrap(),
        headers: Default::default(),
        size: 1,
        hash: [0; 32],
        base: Base::None,
        points: Default::default(),
    };
    let bytes = open.encode().unwrap();
    assert_eq!(Open::decode(&bytes).unwrap().hash, [0; 32]);
    // Digest and base tag are the last 33 bytes.
    assert!(Open::decode(&bytes[..bytes.len() - 33]).is_err());
    open.size = 0;
    assert!(Open::decode(&open.encode().unwrap()).is_err());
    open.hash = *blake3::hash(b"").as_bytes();
    open.method = http::Method::GET;
    assert_eq!(
        Open::decode(&open.encode().unwrap()).unwrap().method,
        http::Method::GET
    );
    open.base = Base::Ask;
    assert!(Open::decode(&open.encode().unwrap()).is_err());
}
#[test]
fn fragmented_future_and_truncated() {
    let mut buf = vec![];
    Frame::control(100, 9, b"skip").write(&mut buf);
    Frame(BODY, 98765, Bytes::from(vec![5; MAX_BODY_FRAME])).write(&mut buf);
    let counter = Unknown::default();
    let mut frames = Frames::observed(counter.clone());
    for b in &buf[..buf.len() - 1] {
        frames.push(&[*b]);
        assert!(frames.next().unwrap().is_none());
    }
    frames.push(buf.last_chunk::<1>().unwrap());
    let Frame(tag, id, data) = frames.next().unwrap().unwrap();
    assert_eq!((tag, id, data.len()), (BODY, 98765, MAX_BODY_FRAME));
    assert_eq!(counter.load(Relaxed), 1);
    let mut out = vec![];
    dump(&buf[..], &mut out).unwrap();
    assert_eq!(out, b"BODY stream=98765 bytes=16384\n");
    assert_eq!(counter.load(Relaxed), 1);
    assert!(dump(&buf[..buf.len() - 1], io::sink()).is_err());
    assert!(dump(&[0xff; 12][..], io::sink()).is_err());
}

#[test]
fn errors_identify_the_field_without_echoing_input() {
    let mut payload = vec![0; 17];
    put(b"127.0.0.1:1", &mut payload);
    put(b"bad method synthetic-log-canary", &mut payload);
    let error = Open::decode(&payload).err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid OPEN method");

    let mut headers = 200u16.to_le_bytes().to_vec();
    put(b"x-test", &mut headers);
    put(b"synthetic-log-canary\r\n", &mut headers);
    let error = read_response(&headers).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid header value");
}

#[test]
fn oversized_base_is_only_valid_on_the_downlink() {
    let mut header = vec![BASE, 1];
    varint((MAX_FRAME + 1) as u64, &mut header);
    let mut uplink = Frames::uplink(Unknown::default());
    let mut downlink = Frames::observed(Unknown::default());
    uplink.push(&header);
    downlink.push(&header);
    assert!(uplink.next().is_err());
    assert!(downlink.next().unwrap().is_none());
    header[0] = OPEN;
    let mut downlink = Frames::observed(Unknown::default());
    downlink.push(&header);
    assert!(downlink.next().is_err());
    // A downlink BASE holds a name and at most MAX_PARTS 12-byte parts.
    let largest = 32 + crate::dedup::MAX_PARTS * 12;
    for (len, ok) in [(largest, true), (largest + 1, false)] {
        let mut header = vec![BASE, 1];
        varint(len as u64, &mut header);
        let mut downlink = Frames::observed(Unknown::default());
        downlink.push(&header);
        assert_eq!(downlink.next().is_ok(), ok, "{len}");
    }
}

#[test]
fn admission_size_matches_named_open_with_repeated_headers_at_frame_limit() {
    let size = 128 * crate::dedup::POINT_INTERVAL;
    let mut open = Open {
        method: http::Method::POST,
        tenant: 3,
        attempt: 0,
        session: Some(4),
        target: "https://example.org:443".parse().unwrap(),
        path: "/chat?q=1".parse().unwrap(),
        size,
        hash: [1; 32],
        headers: HeaderMap::new(),
        base: Base::Named {
            name: [3; 32],
            replace: false,
            selected: true,
        },
        points: vec![4; point_count(size)].into(),
    };
    open.headers
        .append("x-a", HeaderValue::from_static("first"));
    open.headers
        .append("x-a", HeaderValue::from_bytes(&[b'a'; 128]).unwrap());
    let len = open.encode().unwrap().len();
    assert_eq!(open.encoded_len().unwrap(), len);
    let padding = MAX_FRAME - len - 5; // one-byte key with length, three-byte value length
    open.headers
        .insert("p", HeaderValue::from_bytes(&vec![b'x'; padding]).unwrap());
    assert_eq!(open.encode().unwrap().len(), MAX_FRAME);
    open.headers.insert(
        "p",
        HeaderValue::from_bytes(&vec![b'x'; padding + 1]).unwrap(),
    );
    assert!(open.encoded_len().is_err());
}

#[test]
fn varints_have_one_encoding() {
    for (bytes, value) in [(&[0][..], 0), (&[0x80, 1], 128)] {
        assert_eq!(number(&mut &bytes[..], "n").unwrap(), value);
    }
    let mut max = vec![];
    varint(u64::MAX, &mut max);
    assert_eq!(number(&mut &max[..], "n").unwrap(), u64::MAX);
    for bytes in [&[0x80, 0][..], &[0x81, 0x80, 0], &max[..9]] {
        assert!(number(&mut &bytes[..], "n").is_err());
    }
}

#[test]
fn open_base_byte_and_checkpoint_table_are_exact() {
    let body = vec![7; crate::dedup::FIRST_POINT];
    let mut open = crate::test_support::open(1, &body);
    let name = [9; 32];
    for (selected, replace) in [(false, false), (true, false), (false, true), (true, true)] {
        open.base = Base::Named {
            name,
            replace,
            selected,
        };
        assert_eq!(
            Open::decode(&open.encode().unwrap()).unwrap().base,
            open.base
        );
    }
    // The base byte sits after the 32-byte digest, with the name and one checkpoint behind it.
    let bytes = open.encode().unwrap().to_vec();
    let at = bytes.len() - 32 - 8 - 1;
    assert_eq!(bytes[at], 7);
    for tag in [8, 10, 255] {
        let mut bad = bytes.clone();
        bad[at] = tag;
        assert_eq!(
            Open::decode(&bad).err().unwrap().to_string(),
            "invalid base tag"
        );
    }
    // Without headers the table is the tail. One byte short must fail, not panic.
    assert_eq!(
        Open::decode(&bytes[..bytes.len() - 1])
            .err()
            .unwrap()
            .to_string(),
        "truncated OPEN checkpoint table"
    );
}

#[test]
fn v1_limits_are_part_of_the_format() {
    // Peers of one FORMAT must agree on these; changing one needs a new
    // tests/vectors/format.hex so that HELLO refuses the old peers.
    assert_eq!(
        [
            MAX_FRAME,
            MAX_BODY_FRAME,
            LIT_PREFIX,
            MAX_RECORD,
            SEQUENCE_SLOTS,
            DIRECT_UPLOAD
        ],
        [65536, 16384, 16384, 16384, 8192, 65536]
    );
}
