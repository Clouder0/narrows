//! Check frame fragmentation and metadata errors without running a transport.
use super::*;
#[test]
fn empty_body_requires_its_digest_and_no_base() {
    let mut open = Open {
        method: http::Method::POST,
        tenant: 1,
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
    // Digest, base tag and checkpoint count are the last 34 bytes.
    assert!(Open::decode(&bytes[..bytes.len() - 34]).is_err());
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
    let mut payload = vec![0; 9];
    put(b"127.0.0.1:1", &mut payload);
    put(b"bad method synthetic-log-canary", &mut payload);
    let error = Open::decode(&payload).err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid OPEN method");

    let mut headers = 200u16.to_be_bytes().to_vec();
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
}

#[test]
fn admission_size_matches_named_open_with_repeated_headers_at_frame_limit() {
    let size = 128 * crate::dedup::POINT_INTERVAL;
    let mut open = Open {
        method: http::Method::POST,
        tenant: 3,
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
