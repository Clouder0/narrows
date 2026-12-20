//! Encode and validate frames, OPEN metadata and HTTP headers. Roles own stream transitions.
use crate::dedup::{Base, MAX_BODY, MAX_PARTS, Points, point_count};
use crate::target::Target;
use crate::{ensure, invalid};
use bytes::{Buf, Bytes, BytesMut};
use http::{HeaderMap, HeaderName, HeaderValue};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

// v1 limits. BASE has its own larger bound. A BODY includes its tag,
// while a compressed literal may expand to a full MAX_LITERAL bytes.
pub const MAX_FRAME: usize = 64 * 1024;
pub const MAX_BODY_FRAME: usize = 16 * 1024;
pub const LIT_PREFIX: usize = 16 * 1024;
pub const MAX_RECORD: usize = 16 * 1024;
pub const SEQUENCE_SLOTS: usize = 8192;
// A larger upload requires RESERVE. Reserved jobs enter the large queue.
pub const DIRECT_UPLOAD: usize = 64 * 1024;

const READ_BUFFER: usize = 16 * 1024;

pub const VERSION: u8 = 1;
pub const HELLO: u8 = 1;
pub const OPEN: u8 = 2;
pub const BODY: u8 = 3;
pub const END: u8 = 4;
pub const READY: u8 = 5;
pub const MISS: u8 = 6;
pub const BASE: u8 = 7;
pub const STORED: u8 = 8;
// Relay frame displayed as FULL by narrows dump. Distinct from a WAN CLOSE code.
pub const REFUSED: u8 = 9;
pub const LOAD: u8 = 14;
// Compact OPEN and grant on the relay hop only.
pub const RESERVE: u8 = 16;
pub const ADMIT: u8 = 17;
// Outer to relay only, stream zero, no payload.
pub const STALL: u8 = 18;
pub const RELAY: &[u8] = &[VERSION, 3];
pub const EVENT: u8 = 10;
pub const CLOSE: u8 = 11;
pub const CANCEL: u8 = 12;
pub const HEADERS: u8 = 13;
pub const DELTAS: u8 = 15;
pub const OK: u8 = 0;
pub const FULL: u8 = 1;
pub const FAILED: u8 = 2;
pub const RECOVERING: u8 = 3;
pub const OUTER: &[u8] = &[VERSION, 1];
pub const INNER: &[u8] = &[VERSION, 2];
pub type Unknown = std::sync::Arc<AtomicU64>;

pub fn varint(mut n: u64, buf: &mut Vec<u8>) {
    while n >= 128 {
        buf.push(n as u8 | 128);
        n >>= 7;
    }
    buf.push(n as u8);
}

fn partial_number(input: &mut &[u8], field: &'static str) -> io::Result<Option<u64>> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let Some((&b, rest)) = input.split_first() else {
            return Ok(None);
        };
        *input = rest;
        ensure(shift != 63 || b <= 1, field)?;
        n |= u64::from(b & 127) << shift;
        if b < 128 {
            return Ok(Some(n));
        }
    }
    Err(invalid(field))
}

pub fn number(input: &mut &[u8], field: &'static str) -> io::Result<u64> {
    partial_number(input, field)?.ok_or_else(|| invalid(field))
}

pub fn put(value: &[u8], buf: &mut Vec<u8>) {
    varint(value.len() as u64, buf);
    buf.extend_from_slice(value);
}
pub fn take<'a>(input: &mut &'a [u8], field: &'static str) -> io::Result<&'a [u8]> {
    let n = number(input, field)? as usize;
    input.split_off(..n).ok_or_else(|| invalid(field))
}

#[derive(Debug)]
pub struct Frame(pub u8, pub u64, pub Bytes);

pub fn width(n: u64) -> usize {
    (64 - n.leading_zeros() as usize).div_ceil(7).max(1)
}

impl Frame {
    pub fn len(&self) -> usize {
        Self::encoded_len(self.1, self.2.len())
    }
    pub fn encoded_len(id: u64, payload: usize) -> usize {
        1 + width(id) + width(payload as u64) + payload
    }
    pub fn bytes(&self) -> Bytes {
        let mut out = Vec::with_capacity(self.2.len() + 16);
        self.write(&mut out);
        out.into()
    }
    pub fn full(id: u64) -> Self {
        Self::control(REFUSED, id, &[1])
    }

    pub fn control(tag: u8, id: u64, data: &'static [u8]) -> Self {
        Self(tag, id, Bytes::from_static(data))
    }
    pub fn write(&self, out: &mut Vec<u8>) {
        out.push(self.0);
        varint(self.1, out);
        put(&self.2, out);
    }
    pub fn name(&self) -> Option<&'static str> {
        Some(match self.0 {
            HELLO => "HELLO",
            OPEN => "OPEN",
            RESERVE => "RESERVE",
            ADMIT => "ADMIT",
            STALL => "STALL",
            BODY => "BODY",
            END => "END",
            READY => "READY",
            MISS => "MISS",
            BASE => "BASE",
            STORED => "STORED",
            REFUSED => "FULL",
            LOAD => "LOAD",
            EVENT => "EVENT",
            DELTAS => "DELTAS",
            CLOSE => "CLOSE",
            CANCEL => "CANCEL",
            HEADERS => "HEADERS",
            _ => return None,
        })
    }
}

/// Keep only the tail of an incomplete frame. Copy out small payloads so
/// that a slow consumer cannot pin an entire decompression buffer per event.
#[derive(Default, Debug)]
pub struct Frames(BytesMut, Option<Unknown>, bool);
impl Frames {
    pub fn observed(unknown: Unknown) -> Self {
        Self(BytesMut::new(), Some(unknown), false)
    }
    // BASE is the only oversized frame. Reject it from an uplink
    // as soon as its header arrives, before buffering its payload.
    pub fn uplink(unknown: Unknown) -> Self {
        Self(BytesMut::new(), Some(unknown), true)
    }
    pub async fn read(
        &mut self,
        socket: &mut (impl tokio::io::AsyncRead + Unpin),
    ) -> io::Result<Option<Frame>> {
        use tokio::io::AsyncReadExt;
        loop {
            if let Some(frame) = self.next()? {
                return Ok(Some(frame));
            }
            self.0.reserve(READ_BUFFER);
            if socket.read_buf(&mut self.0).await? == 0 {
                return Ok(None);
            }
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        self.0.extend_from_slice(chunk);
    }
    pub fn next(&mut self) -> io::Result<Option<Frame>> {
        Ok(self.next_sized()?.map(|(frame, _)| frame))
    }
    pub fn next_sized(&mut self) -> io::Result<Option<(Frame, usize)>> {
        loop {
            let Some((&tag, mut rest)) = self.0.split_first() else {
                return Ok(None);
            };
            let Some(id) = partial_number(&mut rest, "invalid frame stream id")? else {
                return Ok(None);
            };
            let Some(n) = partial_number(&mut rest, "invalid frame payload length")? else {
                return Ok(None);
            };
            ensure(
                n <= if tag == BASE && !self.2 {
                    (32 + MAX_PARTS * 12) as u64
                } else {
                    MAX_FRAME as u64
                },
                "frame payload too large",
            )?;
            let Some(data) = rest.get(..n as usize) else {
                return Ok(None);
            };
            let frame = Frame(tag, id, Bytes::copy_from_slice(data));
            let size = self.0.len() - rest.len() + data.len();
            self.0.advance(size);
            if frame.name().is_some() {
                return Ok(Some((frame, size)));
            }
            if let Some(n) = &self.1 {
                n.fetch_add(1, Relaxed);
            }
        }
    }
}

fn headers(map: &HeaderMap, buf: &mut Vec<u8>) {
    for (name, value) in map {
        put(name.as_str().as_bytes(), buf);
        put(value.as_bytes(), buf);
    }
}
fn read_headers(mut input: &[u8]) -> io::Result<HeaderMap> {
    let mut map = HeaderMap::new();
    while !input.is_empty() {
        let name = HeaderName::from_bytes(take(&mut input, "invalid header name")?)
            .map_err(|_| invalid("invalid header name"))?;
        let value = HeaderValue::from_bytes(take(&mut input, "invalid header value")?)
            .map_err(|_| invalid("invalid header value"))?;
        map.try_append(name, value)
            .map_err(|_| invalid("too many header fields"))?;
    }
    Ok(map)
}
pub fn response(status: http::StatusCode, map: &HeaderMap) -> io::Result<Bytes> {
    let mut buf = status.as_u16().to_be_bytes().to_vec();
    headers(map, &mut buf);
    ensure(buf.len() <= MAX_FRAME, "HEADERS frame too large")?;
    Ok(buf.into())
}
pub fn read_response(input: &[u8]) -> io::Result<(http::StatusCode, HeaderMap)> {
    ensure(input.len() >= 2, "truncated HEADERS status")?;
    Ok((
        http::StatusCode::from_u16((&input[..2]).get_u16())
            .map_err(|_| invalid("invalid HEADERS status"))?,
        read_headers(&input[2..])?,
    ))
}

#[derive(Clone)]
pub struct Open {
    pub method: http::Method,
    pub tenant: i64,
    pub session: Option<u64>,
    pub target: Target,
    pub path: http::uri::PathAndQuery,
    pub size: usize,
    pub hash: [u8; 32],
    pub headers: HeaderMap,
    pub base: Base,
    pub points: Points,
}

impl Open {
    // Size OPEN without materializing a trial copy before admission.
    pub fn encoded_len(&self) -> io::Result<usize> {
        let field = |len: usize| width(len as u64) + len;
        let target = self.target.authority().len() + if self.target.https() { 8 } else { 7 };
        let mut len = 9
            + 8 * usize::from(self.session.is_some())
            + field(target)
            + field(self.method.as_str().len())
            + field(self.path.as_str().len())
            + width(self.size as u64)
            + 33
            + 33 * usize::from(matches!(self.base, Base::Named { .. }))
            + width(self.points.len() as u64)
            + size_of_val(&*self.points);
        for (name, value) in &self.headers {
            len += field(name.as_str().len()) + field(value.len());
        }
        ensure(len <= MAX_FRAME, "OPEN frame too large")?;
        Ok(len)
    }

    pub fn encode(&self) -> io::Result<Bytes> {
        let len = self.encoded_len()?;
        let mut buf = Vec::with_capacity(len);
        buf.extend_from_slice(&self.tenant.to_be_bytes());
        buf.push(self.session.is_some() as u8);
        if let Some(s) = self.session {
            buf.extend_from_slice(&s.to_be_bytes());
        }
        put(self.target.to_string().as_bytes(), &mut buf);
        put(self.method.as_str().as_bytes(), &mut buf);
        put(self.path.as_str().as_bytes(), &mut buf);
        varint(self.size as u64, &mut buf);
        buf.extend_from_slice(&self.hash);
        match self.base {
            Base::None => buf.push(0),
            Base::Ask => buf.push(1),
            Base::Named {
                name,
                replace,
                selected,
            } => {
                buf.push(if selected { 3 } else { 2 });
                buf.extend_from_slice(&name);
                buf.push(replace as u8);
            }
        }
        varint(self.points.len() as u64, &mut buf);
        for point in self.points.iter() {
            buf.extend_from_slice(&point.to_le_bytes());
        }
        headers(&self.headers, &mut buf);
        debug_assert_eq!(buf.len(), len);
        Ok(buf.into())
    }
    pub fn decode(mut input: &[u8]) -> io::Result<Self> {
        ensure(input.len() >= 17, "truncated OPEN prefix")?;
        let tenant = input.get_i64();
        let session = match input.get_u8() {
            0 => None,
            1 => Some(input.get_u64()),
            _ => return Err(invalid("invalid OPEN session tag")),
        };
        let target = str::from_utf8(take(&mut input, "invalid OPEN target")?)
            .map_err(|_| invalid("non-UTF-8 OPEN target"))?
            .parse()
            .map_err(|_| invalid("invalid OPEN target"))?;
        let method = http::Method::from_bytes(take(&mut input, "invalid OPEN method")?)
            .map_err(|_| invalid("invalid OPEN method"))?;
        ensure(method != http::Method::CONNECT, "CONNECT in OPEN")?;
        let path = http::uri::PathAndQuery::try_from(take(&mut input, "invalid OPEN path")?)
            .map_err(|_| invalid("invalid OPEN path"))?;
        ensure(
            path.as_str().starts_with('/'),
            "OPEN path must start with /",
        )?;
        let size = number(&mut input, "invalid OPEN size")? as usize;
        ensure(input.len() >= 33, "truncated OPEN digest or base tag")?;
        let mut hash = [0; 32];
        input.copy_to_slice(&mut hash);
        let base = match input.get_u8() {
            0 => Base::None,
            1 => Base::Ask,
            tag @ (2 | 3) => {
                ensure(input.len() >= 33, "truncated OPEN base name or flags")?;
                let mut name = [0; 32];
                input.copy_to_slice(&mut name);
                let replace = input.get_u8() != 0;
                Base::Named {
                    name,
                    replace,
                    selected: tag == 3,
                }
            }
            _ => return Err(invalid("invalid OPEN base tag")),
        };
        ensure(
            size != 0 || (base == Base::None && hash == *blake3::hash(b"").as_bytes()),
            "invalid empty OPEN digest or base",
        )?;
        let count = number(&mut input, "invalid OPEN checkpoint count")? as usize;
        ensure(
            size <= MAX_BODY && count == point_count(size) && input.len() >= count * 8,
            "invalid OPEN size or checkpoint table",
        )?;
        let points: Points = (0..count).map(|_| input.get_u64_le()).collect();
        let mut headers = read_headers(input)?;
        // The gate owns HTTP/1 framing. Do not allow a second framing
        // mode even if a relay sends an unexpected OPEN.
        ensure(
            !headers.contains_key("transfer-encoding"),
            "transfer-encoding in OPEN",
        )?;
        for value in headers.values_mut() {
            value.set_sensitive(true);
        }
        Ok(Self {
            method,
            tenant,
            session,
            target,
            path,
            size,
            hash,
            headers,
            base,
            points,
        })
    }
}

/// Read one direction after TLS/h2 and zstd removal. Never print data,
/// tenant identifiers, target addresses, hashes or HTTP headers.
pub fn dump(mut input: impl Read, mut out: impl Write) -> io::Result<()> {
    let mut buf = [0; READ_BUFFER];
    let mut frames = Frames::default();
    let mut unpack = crate::deltas::Unpack::default();
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            return ensure(frames.0.is_empty(), "truncated frame at EOF");
        }
        frames.push(&buf[..n]);
        while let Some((frame, _)) = unpack.next(&mut frames)? {
            writeln!(
                out,
                "{} stream={} bytes={}",
                frame.name().unwrap(),
                frame.1,
                frame.2.len()
            )?;
        }
    }
}

#[cfg(test)]
mod tests;
