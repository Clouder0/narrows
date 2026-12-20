//! Fuzzing entry points, built only with `--cfg fuzzing` by cargo-fuzz.
//! Each one feeds untrusted bytes to the entry its peer or file reaches.
use crate::{dedup, deltas, ir, wire};
use std::{io, path::PathBuf};

/// Frame bytes from any hop, as `narrows dump` reads them, then every
/// payload decoder on the frames that decode.
pub fn wire(data: &[u8]) {
    let _ = wire::dump(data, io::sink());
    for uplink in [false, true] {
        let mut frames = if uplink {
            wire::Frames::uplink(Default::default())
        } else {
            wire::Frames::default()
        };
        // Split the input in two pushes to cross every header boundary.
        let cut = data.first().map_or(0, |&b| b as usize).min(data.len());
        frames.push(&data[..cut]);
        frames.push(&data[cut..]);
        let mut unpack = deltas::Unpack::default();
        let mut events = ir::Decoder::default();
        let mut out = vec![];
        while let Ok(Some((frame, _))) = unpack.next(&mut frames) {
            payload(&frame, &mut events, &mut out);
        }
    }
}

fn payload(frame: &wire::Frame, events: &mut ir::Decoder, out: &mut Vec<u8>) {
    let data = &frame.2[..];
    match frame.0 {
        wire::OPEN => {
            let _ = wire::Open::decode(data);
        }
        wire::HEADERS => {
            let _ = wire::read_response(data);
        }
        wire::BASE | wire::STORED => {
            let _ = data.get(32..).map(dedup::read_parts);
        }
        wire::BODY if data.first() == Some(&dedup::LIT_ZSTD) => {
            if let Ok(raw) = crate::upload::Expansion::default().expand(data, &[]) {
                let _ = dedup::Op::decode(raw);
            }
        }
        wire::BODY => {
            let _ = dedup::Op::decode(data);
        }

        wire::EVENT => {
            out.clear();
            let _ = events.decode(data, out);
        }
        wire::HELLO => {
            let _ = crate::transport::hello_fields(frame, wire::OUTER, true);
        }
        _ => {}
    }
}

/// What an upstream sends the inner: response fields and a body. Both must
/// cross the WAN byte for byte, through HEADERS and the SSE records.
pub fn upstream(data: &[u8]) {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    // Header lines up to an empty line, as "name: value".
    let split = rest
        .windows(2)
        .position(|w| w == b"\n\n")
        .unwrap_or(rest.len());
    let (head, body) = (&rest[..split], rest.get(split + 2..).unwrap_or_default());
    let mut map = http::HeaderMap::new();
    for line in head.split(|&b| b == b'\n') {
        if let Some(colon) = line.iter().position(|&b| b == b':') {
            let name = http::HeaderName::from_bytes(&line[..colon]);
            let value = http::HeaderValue::from_bytes(line[colon + 1..].trim_ascii());
            if let (Ok(name), Ok(value)) = (name, value) {
                map.append(name, value);
            }
        }
    }
    if let Ok(encoded) = wire::response(http::StatusCode::OK, &map) {
        let (status, decoded) = wire::read_response(&encoded).unwrap();
        assert_eq!(status, http::StatusCode::OK);
        assert_eq!(decoded, map);
    }
    let mut encoder = ir::Encoder::default();
    let mut records = vec![];
    let chunk = 1 + (control as usize & 0x7f) * 37;
    for piece in body.chunks(chunk) {
        encoder.push(piece, control & 0x80 != 0, &mut records);
    }
    encoder.flush(&mut records);
    let mut decoder = ir::Decoder::default();
    let mut decoded = vec![];
    for record in &records {
        decoder.decode(record, &mut decoded).unwrap();
    }
    assert!(decoded == body, "SSE records changed the body");
}

/// WAN frames from the outer into an inner worker.
pub fn inner(data: &[u8]) {
    crate::inner::fuzz::receive(data);
}

/// Inner frames into an outer lane and relay uploads into the outer.
pub fn outer(data: &[u8]) {
    crate::outer::fuzz::receive(data);
}

/// A downlink from the outer into a relay attempt.
pub fn relay(data: &[u8]) {
    crate::relay::fuzz::receive(data);
}

/// A store directory image, as the vectors write it: name, NUL, u64 LE
/// length, bytes, repeated. Opening it restores and recovers.
pub fn store(data: &[u8]) {
    let dir = scratch();
    let mut input = data;
    while let Some(nul) = input.iter().position(|&b| b == 0) {
        let name = String::from_utf8_lossy(&input[..nul]).to_string();
        input = &input[nul + 1..];
        let Some((len, rest)) = input.split_first_chunk::<8>() else {
            break;
        };
        let len = (u64::from_le_bytes(*len) as usize).min(rest.len());
        // Only plain file names; no paths out of the directory.
        let plain = name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b));
        if plain && (1..=64).contains(&name.len()) && !name.starts_with('.') {
            std::fs::write(dir.join(&name), &rest[..len]).unwrap();
        }
        input = &rest[len..];
    }
    crate::store::fuzz::open(&dir);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A relay hint snapshot file.
pub fn hints(data: &[u8]) {
    let dir = scratch();
    let path = dir.join("hints");
    std::fs::write(&path, data).unwrap();
    let _ = crate::hints::Hints::read(&path, crate::hints::LIMIT);
    std::fs::remove_dir_all(&dir).unwrap();
}

pub(crate) fn scratch() -> PathBuf {
    let root = std::env::var_os("NARROWS_FUZZ_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
    let dir = root.join(format!("narrows-fuzz-{:032x}", rand::random::<u128>()));
    std::fs::create_dir(&dir).unwrap();
    dir
}
