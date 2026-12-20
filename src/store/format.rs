//! Log v1. All integers little endian. The CRC covers the header (except
//! its CRC field) as well as the payload, including the verbatim fallback.
use super::*;
use bytes::{Buf, BufMut};

pub(super) const WINDOW: usize = 1 << 20;
pub(super) const MAX_SPANS: usize = 8192;
pub(super) const HEADER: usize = 16;
pub(super) const DATA: u32 = u32::from_le_bytes(*b"NR1D");
pub(super) const VERSION: u32 = u32::from_le_bytes(*b"NR1V");
pub(super) const TOUCH: u32 = u32::from_le_bytes(*b"NR1T");
pub(super) use crate::CRC;

pub(super) fn frame(tag: u32, raw: &[u8]) -> io::Result<Vec<u8>> {
    ensure(
        !raw.is_empty() && raw.len() <= WINDOW,
        "invalid log payload size",
    )?;
    let mut out = vec![0; HEADER];
    let packed = if tag == DATA {
        out.resize(HEADER + zstd::zstd_safe::compress_bound(raw.len()), 0);
        // Level 1 beats 3 on both disk bytes and worker CPU for 1 MiB
        // records of request literals (docs/design/uplink.md §6).
        zstd::bulk::compress_to_buffer(raw, &mut out[HEADER..], 1)?
    } else {
        raw.len()
    };
    if packed >= raw.len() {
        out.truncate(HEADER);
        out.extend_from_slice(raw);
    } else {
        out.truncate(HEADER + packed);
    }
    let len = out.len() - HEADER;
    let mut fields = &mut out[4..HEADER];
    fields.put_u32_le(tag);
    fields.put_u32_le(len as u32);
    fields.put_u32_le(raw.len() as u32);
    let crc = CRC.checksum(&out[4..]);
    out[..4].copy_from_slice(&crc.to_le_bytes());
    Ok(out)
}

pub(super) fn header(mut data: &[u8]) -> io::Result<(u32, usize, usize)> {
    ensure(data.len() >= HEADER, "truncated log header")?;
    data.advance(4);
    let tag = data.get_u32_le();
    let len = data.get_u32_le() as usize;
    let raw = data.get_u32_le() as usize;
    ensure(
        matches!(tag, DATA | VERSION | TOUCH)
            && len > 0
            && len <= raw
            && raw <= WINDOW
            && (len == raw || tag == DATA),
        "invalid log frame tag or lengths",
    )?;
    Ok((tag, len, raw))
}

pub(super) fn check(data: &[u8]) -> io::Result<(u32, usize)> {
    let (tag, len, raw) = header(data)?;
    ensure(
        len + HEADER == data.len() && CRC.checksum(&data[4..]) == (&data[..4]).get_u32_le(),
        "log frame length or checksum mismatch",
    )?;
    Ok((tag, raw))
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Address {
    pub file: u32,
    pub offset: u32,
    pub bytes: u32,
}
impl Address {
    pub fn put(self, out: &mut Vec<u8>) {
        out.put_u32_le(self.file);
        out.put_u32_le(self.offset);
        out.put_u32_le(self.bytes);
    }
    pub fn get(data: &mut &[u8]) -> Self {
        Self {
            file: data.get_u32_le(),
            offset: data.get_u32_le(),
            bytes: data.get_u32_le(),
        }
    }
    pub fn end(self) -> u64 {
        self.offset as u64 + self.bytes as u64
    }
    pub fn valid(self, ends: &log::Ends) -> bool {
        self.bytes > HEADER as u32
            && self.bytes <= (HEADER + WINDOW) as u32
            && ends
                .get(&self.file)
                .is_some_and(|&end| self.end() <= end as u64)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Span {
    pub addr: Address,
    pub raw: u32,
    pub start: u32,
    pub len: u32,
}

impl Address {
    pub fn order(self) -> u64 {
        (u64::from(self.file) << 32) | u64::from(self.offset)
    }

    // A negative filter only. The journal can have more than 64 files.
    pub fn bit(self) -> u64 {
        1 << (self.file % 64)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Relocation {
    pub order: u64,
    pub retired: bool,
}

pub(super) struct Version {
    pub moved: Option<Relocation>,
    pub key: Key,
    pub size: usize,
    pub base: Base,
    pub points: Points,
    pub time: u64,
    pub spans: Vec<Span>,
}

pub(super) fn touch((tenant, name): Key, time: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(48);
    buf.put_i64_le(tenant);
    buf.extend_from_slice(&name);
    buf.put_u64_le(time);
    buf
}
pub(super) fn read_touch(data: &mut &[u8]) -> io::Result<(Key, u64)> {
    ensure(data.len() >= 48, "truncated log key or timestamp")?;
    let tenant = data.get_i64_le();
    let mut name = [0; 32];
    data.copy_to_slice(&mut name);
    Ok(((tenant, name), data.get_u64_le()))
}
impl Version {
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut buf = touch(self.key, self.time);
        buf.put_u32_le(self.size as u32);
        // The shared base byte, without the relay's selection flag. The two
        // high bits mark a relocated record.
        match self.base {
            Base::Named { name, replace, .. } => Base::Named {
                name,
                replace,
                selected: false,
            }
            .encode(&mut buf),
            Base::None => buf.push(0),
            Base::Ask => return Err(invalid("unresolved base in VERSION")),
        }
        if let Some(m) = self.moved {
            buf[52] |= if m.retired { 0xc0 } else { 0x80 };
            buf.put_u64_le(m.order);
        }
        for &hash in self.points.iter() {
            buf.put_u64_le(hash);
        }
        for span in &self.spans {
            span.addr.put(&mut buf);
            buf.put_u32_le(span.raw);
            buf.put_u32_le(span.start);
            buf.put_u32_le(span.len);
        }
        frame(VERSION, &buf)
    }

    pub fn decode(mut data: &[u8]) -> io::Result<Self> {
        let (key, time) = read_touch(&mut data)?;
        ensure(data.len() >= 5, "truncated VERSION size or flags")?;
        let size = data.get_u32_le() as usize;
        ensure((1..=MAX_BODY).contains(&size), "invalid VERSION size")?;
        let flags = data.get_u8();
        let base = match Base::decode(flags & 0x3f, &mut data) {
            Ok(
                base @ (Base::None
                | Base::Named {
                    selected: false, ..
                }),
            ) => base,
            _ => return Err(invalid("invalid VERSION base")),
        };
        let moved = match flags >> 6 {
            0 => None,
            2 | 3 if data.len() >= 8 => Some(Relocation {
                order: data.get_u64_le(),
                retired: flags & 0x40 != 0,
            }),
            _ => return Err(invalid("invalid VERSION relocation")),
        };
        let n = point_count(size);
        ensure(data.len() >= 8 * n, "truncated VERSION checkpoints")?;
        let points = (0..n).map(|_| data.get_u64_le()).collect();
        ensure(
            data.len().is_multiple_of(24) && data.len() / 24 <= MAX_SPANS,
            "invalid VERSION span table length",
        )?;
        let mut spans = Vec::with_capacity(data.len() / 24);
        let mut total = 0usize;
        while !data.is_empty() {
            let addr = Address::get(&mut data);
            let raw = data.get_u32_le();
            let start = data.get_u32_le();
            let len = data.get_u32_le();
            ensure(
                raw as usize <= WINDOW && len != 0 && start as u64 + len as u64 <= raw as u64,
                "invalid VERSION span range",
            )?;
            spans.push(Span {
                addr,
                raw,
                start,
                len,
            });
            total += len as usize;
        }
        ensure(total == size, "VERSION spans disagree with size")?;
        Ok(Self {
            moved,
            key,
            size,
            base,
            points,
            time,
            spans,
        })
    }
}
