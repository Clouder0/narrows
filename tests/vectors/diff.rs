//! Locate the first difference in an expected fixture. Never decode actual
//! bytes to decide equality or include whole payloads in failure output.
use crate::wire::*;
#[cfg(test)]
use bytes::Bytes;

pub(super) fn explain(name: &str, hex: &str, actual: &[u8]) -> String {
    let digits: Vec<_> = hex.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let expected: Option<Vec<_>> = digits
        .chunks(2)
        .map(|pair| {
            let [a, b] = *pair else { return None };
            Some(((a as char).to_digit(16)? * 16 + (b as char).to_digit(16)?) as u8)
        })
        .collect();
    let Some(expected) = expected else {
        return format!("{name}: invalid fixture hex");
    };
    let at = expected
        .iter()
        .zip(actual)
        .take_while(|(a, b)| a == b)
        .count();
    if expected == actual {
        return format!("{name}: hex formatting differs");
    }
    let field = match name {
        "base" => if at < 32 { "BASE.name" } else { "BASE.parts" }.into(),
        "checkpoints" => "prefix checkpoint table".into(),
        "hints" => match at {
            0..4 => "snapshot.magic",
            4..20 => "snapshot.volume",
            _ if at >= expected.len().saturating_sub(32) => "snapshot.checksum",
            _ => "snapshot.hint",
        }
        .into(),
        _ if name.starts_with("store-") => {
            disk(&expected, at).unwrap_or_else(|| "file boundary".into())
        }
        _ if name.ends_with("-zstd") => zstd(&expected, at),
        _ => frame(name, &expected, at),
    };
    let byte = |data: &[u8]| {
        data.get(at)
            .map_or_else(|| "EOF".into(), |b| format!("{b:02x}"))
    };
    format!(
        "{name} {field} at byte {at}, expected {}, got {}",
        byte(&expected),
        byte(actual)
    )
}

fn frame(name: &str, data: &[u8], mut at: usize) -> String {
    let mut frames = Frames::default();
    frames.push(data);
    let mut n = 1;
    while let Ok(Some((f, len))) = frames.next_sized() {
        if at < len {
            let field = if at == 0 {
                "tag"
            } else if at <= width(f.1) {
                "stream_id"
            } else if at < len - f.2.len() {
                "length"
            } else {
                payload(name, &f, at - (len - f.2.len()))
            };
            return format!("frame {n} {}.{field} stream={}", f.name().unwrap(), f.1);
        }
        at -= len;
        n += 1;
    }
    format!("frame {n} boundary")
}

fn payload(name: &str, f: &Frame, at: usize) -> &'static str {
    match (f.0, at) {
        (HELLO, 0) => "version",
        (HELLO, 1) => "role",
        (HELLO, _) => "volume",
        (OPEN, _) if name == "relay-uploads" => match at {
            0..4 => "upload_bytes",
            4..8 => "frame_count_or_size",
            _ => open_field(&f.2[8..], at - 8).unwrap_or("payload"),
        },
        (OPEN, _) => open_field(&f.2, at).unwrap_or("payload"),
        (RESERVE, 0..4) => "bound",
        (RESERVE, 4..12) => "tenant",
        (RESERVE, 12..16) => "deadline_ms",
        (RESERVE, _) => "cancelled",
        (BODY, 0) => "operation",
        (BODY, 1..5) if f.2[0] == 1 => "copy_offset",
        (BODY, _) if f.2[0] == 1 => "copy_length",
        (BODY, _) => "literal",
        (BASE, 0..32) | (STORED, _) => "name",
        (BASE, _) => "parts",
        (CLOSE, _) => "code",
        (HEADERS, 0..2) => "status",
        (HEADERS, _) => "headers",
        (EVENT, _) => "record",
        (DELTAS, _) => "columns",
        _ => "payload",
    }
}

fn open_field(bytes: &[u8], at: usize) -> Option<&'static str> {
    if at < 8 {
        return Some("tenant");
    }
    let session = *bytes.get(8)?;
    let mut rest = bytes.get(if session == 1 { 17 } else { 9 }..)?;
    let left = bytes.len() - at;
    if left > rest.len() {
        return Some("session");
    }
    for label in ["target", "method", "path"] {
        take(&mut rest, label).ok()?;
        if left > rest.len() {
            return Some(label);
        }
    }
    number(&mut rest, "size").ok()?;
    if left > rest.len() {
        return Some("size");
    }
    rest = rest.get(32..)?;
    if left > rest.len() {
        return Some("digest");
    }
    rest = rest.get(if *rest.first()? >= 2 { 34 } else { 1 }..)?;
    if left > rest.len() {
        return Some("base");
    }
    let count = number(&mut rest, "checkpoints").ok()? as usize;
    rest = rest.get(count.checked_mul(8)?..)?;
    Some(if left > rest.len() {
        "checkpoints"
    } else {
        "headers"
    })
}

fn disk(mut data: &[u8], mut at: usize) -> Option<String> {
    while !data.is_empty() {
        let end = data.iter().position(|&b| b == 0)?;
        let file = std::str::from_utf8(&data[..end]).ok()?;
        let size = u64::from_le_bytes(*data.get(end + 1..)?.first_chunk()?) as usize;
        if at < end + 9 {
            return Some(format!("{file} filename or length"));
        }
        at -= end + 9;
        let (mut content, rest) = data.get(end + 9..)?.split_at_checked(size)?;
        if at >= size {
            at -= size;
            data = rest;
            continue;
        }
        if file.ends_with(".log") {
            let mut n = 1;
            while content.len() >= 16 && content[..16] != [0; 16] {
                let len = 16 + u32::from_le_bytes(*content[8..].first_chunk()?) as usize;
                if at < len {
                    let field = match at {
                        0..4 => "crc",
                        4..8 => "magic",
                        8..12 => "length",
                        12..16 => "raw_length",
                        _ => "payload",
                    };
                    return Some(format!("{file} record {n}.{field}"));
                }
                at -= len;
                content = content.get(len..)?;
                n += 1;
            }
            return Some(format!("{file} padding"));
        }
        let field = match at {
            0..4 => "magic",
            4..20 => "volume_id",
            20..28 if file == "volume" => "last_seen",
            _ if file == "volume" => "next_id",
            20..28 => "sequence",
            _ if at >= size.saturating_sub(4) => "crc",
            _ => "index",
        };
        return Some(format!("{file}.{field}"));
    }
    None
}

// Streaming encoder uses a six-byte header with no dictionary or size.
fn zstd(data: &[u8], mut at: usize) -> String {
    // A changed frame descriptor may shift the block boundary. Report the
    // stream offset alone until the new format is reflected here.
    if !data.starts_with(&[0x28, 0xb5, 0x2f, 0xfd, 0]) {
        return "zstd frame".into();
    }
    if at < 6 {
        return "zstd.header".into();
    }
    at -= 6;
    let mut rest = &data[6..];
    let mut n = 1;
    while let [a, b, c, tail @ ..] = rest {
        let header = u32::from_le_bytes([*a, *b, *c, 0]);
        let len = if header & 6 == 2 {
            1
        } else {
            (header >> 3) as usize
        };
        if at < 3 + len {
            break;
        }
        let Some(next) = tail.get(len..) else { break };
        rest = next;
        at -= 3 + len;
        n += 1;
    }
    format!(
        "zstd block {n}.{}",
        if at < 3 { "header" } else { "payload" }
    )
}

#[test]
fn names_first_differing_hop_frame_and_field() {
    let diff = explain(
        "relay-control",
        "01000201030c0600",
        &[1, 0, 2, 1, 3, 12, 8, 0],
    );
    assert!(
        diff.contains("relay-control frame 2 CANCEL.stream_id"),
        "{diff}"
    );
    let diff = explain("outer-inner-0", "0100020101", &[1, 0, 2]);
    assert!(
        diff.contains("frame 1 HELLO.version") && diff.contains("EOF"),
        "{diff}"
    );
    let data = Frame(OPEN, 1, Bytes::from(vec![0; 26]));
    assert_eq!(payload("relay-uploads", &data, 16), "session");
    assert_eq!(payload("outer-inner-1", &data, 2), "tenant");
    assert_eq!(
        disk(b"volume\0\x04\0\0\0\0\0\0\0NR1U", 15).unwrap(),
        "volume.magic"
    );
}
