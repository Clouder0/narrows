//! Segment original bytes only. Neither a checkpoint nor a segment match is
//! proof of equality: the inner gate always checks the edge's whole digest.
use crate::{ensure, invalid};
use bytes::Buf;
use std::{collections::HashMap, io, sync::Arc};
use xxhash_rust::xxh3::{Xxh3Default, xxh3_64};

pub type Name = [u8; 32];
pub type Points = Arc<[u64]>;
pub const MAX_BODY: usize = 256 << 20;
pub const MAX_LITERAL: usize = 16 * 1024;
pub const MAX_PARTS: usize = 65536;
// OPEN and on-disk versions share these prefix boundaries. Versions
// infer the start of the span table from the body size alone.
pub const FIRST_POINT: usize = 4096;
pub const SECOND_POINT: usize = 16 * 1024;
pub const POINT_INTERVAL: usize = 64 * 1024;
const TAIL_PIECE: usize = 64 * 1024;
const ASK_THRESHOLD: usize = 64 * 1024;
const PIECE: usize = 1 << 20;

#[derive(Clone, Copy, Eq, PartialEq, Hash, Debug)]
pub struct Part {
    pub hash: u64,
    pub len: u32,
}

impl Part {
    fn new(data: &[u8]) -> Self {
        Self {
            hash: xxh3_64(data),
            len: data.len() as u32,
        }
    }
}

pub type Parts = Arc<[Part]>;

/// Fingerprint a contiguous JSON body or an independently appended array
/// suffix. Offsets are implicit in the lengths, including glue between values.
pub fn fingerprint(bytes: &[u8]) -> io::Result<Parts> {
    ensure(bytes.len() <= MAX_BODY)?;
    Ok(Scanner::default().finish(bytes))
}

pub fn point_count(size: usize) -> usize {
    usize::from(size >= FIRST_POINT) + usize::from(size >= SECOND_POINT) + size / POINT_INTERVAL
}

// The whole slice is available, so resolve a key's colon in place and
// hash each completed part directly from the original bytes.
#[derive(Default)]
struct Scanner {
    parts: Vec<Part>,
    covered: usize,
    fixed: bool,
}

impl Scanner {
    fn scan(&mut self, body: &[u8]) {
        let mut start = None;
        let mut pos = 0;
        while !self.fixed {
            let Some(offset) = memchr::memchr(b'"', &body[pos..]) else {
                break;
            };
            let quote = pos + offset;
            pos = quote + 1;
            let Some(begin) = start else {
                start = Some(pos);
                continue;
            };
            let mut before = quote;
            while before > begin && body[before - 1] == b'\\' {
                before -= 1;
            }
            if (quote - before) % 2 == 1 {
                continue;
            }
            start = None;
            if quote - begin >= 64 {
                while pos < body.len() && body[pos].is_ascii_whitespace() {
                    pos += 1;
                }
                if body.get(pos) != Some(&b':') {
                    self.value(body, begin, quote);
                }
            }
        }
    }

    fn part(&mut self, body: &[u8], end: usize) {
        self.parts.push(Part::new(&body[self.covered..end]));
        self.covered = end;
    }

    fn value(&mut self, body: &[u8], start: usize, end: usize) {
        // Reserve enough slots for a fixed-size tail even on a maximum
        // length upload. The cut must be independent of LAN framing.
        if overflow(self.parts.len(), start, end) {
            self.fixed = true;
            return;
        }
        self.part(body, start);
        while self.covered < end {
            self.part(body, end.min(self.covered + PIECE));
        }
    }

    fn finish(mut self, body: &[u8]) -> Parts {
        self.scan(body);
        while self.covered < body.len() {
            let end = if self.fixed {
                body.len().min(self.covered + TAIL_PIECE)
            } else {
                body.len()
            };
            self.part(body, end);
        }
        self.parts.into()
    }
}

fn overflow(parts: usize, start: usize, end: usize) -> bool {
    parts + 1 + (end - start).div_ceil(PIECE) + (MAX_BODY - end).div_ceil(TAIL_PIECE) > MAX_PARTS
}

// BASE reads windows from disk and cannot borrow a complete body. Hash a
// long string both as glue (if a key) and as pieces until the next non-space
// byte resolves the ambiguity. Near the part limit also hash a fixed tail
// from the last accepted cut, since the fallback may need to include glue.
#[derive(Default)]
pub struct StreamingParts {
    parts: Vec<Part>,
    glue: Segment,
    tail: Blocks,
    fixed: bool,
    candidate: Option<Candidate>,
    pos: usize,
}
#[derive(Default)]
struct Blocks {
    segment: Segment,
    parts: Vec<Part>,
}
#[derive(Default)]
struct Segment {
    hash: Xxh3Default,
    len: usize,
}

impl Segment {
    fn update(&mut self, data: &[u8]) {
        self.hash.update(data);
        self.len += data.len();
    }

    fn part(&self) -> Part {
        Part {
            hash: self.hash.digest(),
            len: self.len as u32,
        }
    }
}

impl Blocks {
    fn feed(&mut self, mut bytes: &[u8], limit: usize) {
        while !bytes.is_empty() {
            let n = bytes.len().min(limit - self.segment.len);
            self.segment.update(&bytes[..n]);
            if self.segment.len == limit {
                self.parts.push(self.segment.part());
                self.segment = Segment::default();
            }
            bytes = &bytes[n..];
        }
    }
    fn finish(mut self) -> Vec<Part> {
        if self.segment.len != 0 {
            self.parts.push(self.segment.part());
        }
        self.parts
    }
}
struct Candidate {
    start: usize,
    glue: Part,
    values: Blocks,
    slash: bool,
    end: Option<usize>,
    after: Segment,
    tail: Blocks,
}
impl StreamingParts {
    fn near_limit(&self) -> bool {
        self.parts.len() + 1 + MAX_BODY.div_ceil(PIECE) + MAX_BODY.div_ceil(TAIL_PIECE) > MAX_PARTS
    }
    fn consume(&mut self, b: &[u8]) {
        self.pos += b.len();
        self.glue.update(b);
        if self.near_limit() {
            self.tail.feed(b, TAIL_PIECE);
        }
    }
    fn resolve(&mut self, value: bool) {
        let c = self.candidate.take().unwrap();
        if !value {
            return;
        }
        let end = c.end.unwrap();
        if overflow(self.parts.len(), c.start, end) {
            self.fixed = true;
            return;
        }
        self.parts.push(c.glue);
        self.parts.extend(c.values.finish());
        self.glue = c.after;
        self.tail = c.tail;
    }
    pub fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self.fixed {
                self.tail.feed(data, TAIL_PIECE);
                return;
            }
            if let Some(c) = &mut self.candidate {
                if c.end.is_some() {
                    let n = data
                        .iter()
                        .position(|b| !b.is_ascii_whitespace())
                        .unwrap_or(data.len());
                    c.after.update(&data[..n]);
                    c.tail.feed(&data[..n], TAIL_PIECE);
                    self.consume(&data[..n]);
                    data = &data[n..];
                    if let Some(b) = data.first() {
                        self.resolve(*b != b':');
                    }
                    continue;
                }
                let n = memchr::memchr(b'"', data).unwrap_or(data.len());
                let slashes = data[..n].iter().rev().take_while(|&&b| b == b'\\').count();
                c.slash = (slashes % 2 == 1) ^ (slashes == n && c.slash);
                let closed = n < data.len() && !c.slash;
                let used = (n + 1).min(data.len());
                c.values.feed(&data[..if closed { n } else { used }], PIECE);
                if closed {
                    if self.pos + n - c.start >= 64 {
                        c.end = Some(self.pos + n);
                        c.after.update(b"\"");
                        c.tail.feed(b"\"", TAIL_PIECE);
                    } else {
                        self.candidate = None;
                    }
                } else if n < data.len() {
                    c.slash = false;
                }
                self.consume(&data[..used]);
                data = &data[used..];
            } else {
                let Some(n) = memchr::memchr(b'"', data) else {
                    self.consume(data);
                    return;
                };
                self.consume(&data[..=n]);
                self.candidate = Some(Candidate {
                    start: self.pos,
                    glue: self.glue.part(),
                    values: Blocks::default(),
                    slash: false,
                    end: None,
                    after: Segment::default(),
                    tail: Blocks::default(),
                });
                data = &data[n + 1..];
            }
        }
    }
    pub fn finish(mut self) -> Vec<Part> {
        if self.candidate.as_ref().is_some_and(|c| c.end.is_some()) {
            self.resolve(true);
        }
        if self.fixed {
            self.parts.extend(self.tail.finish());
        } else if self.glue.len > 0 {
            self.parts.push(self.glue.part());
        }
        self.parts
    }
}

pub fn write_parts(parts: &[Part], out: &mut Vec<u8>) {
    for part in parts {
        out.extend_from_slice(&part.hash.to_le_bytes());
        out.extend_from_slice(&part.len.to_le_bytes());
    }
}
pub fn read_parts(mut data: &[u8]) -> io::Result<Parts> {
    ensure(!data.is_empty() && data.len().is_multiple_of(12) && data.len() <= 12 * MAX_PARTS)?;
    let mut total = 0;
    let mut parts = Vec::with_capacity(data.len() / 12);
    while !data.is_empty() {
        let hash = data.get_u64_le();
        let len = data.get_u32_le();
        total += len as usize;
        ensure(len > 0 && total <= MAX_BODY)?;
        parts.push(Part { hash, len });
    }
    Ok(parts.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Base {
    #[default]
    None,
    Ask,
    Named {
        name: Name,
        replace: bool,
        selected: bool,
    },
}

impl Base {
    pub fn replaced(self) -> Option<Name> {
        match self {
            Self::Named {
                name,
                replace: true,
                ..
            } => Some(name),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Op {
    Lit(u32, u32), // source offset, length
    Copy(u32, u32),
}

impl Op {
    pub fn decode(data: &[u8]) -> io::Result<Self> {
        match data.first() {
            Some(0) if (2..=MAX_LITERAL + 1).contains(&data.len()) => {
                Ok(Self::Lit(1, (data.len() - 1) as u32))
            }
            Some(1) if data.len() == 9 => {
                let mut fields = &data[1..];
                Ok(Self::Copy(fields.get_u32_le(), fields.get_u32_le()))
            }
            _ => Err(invalid()),
        }
    }
}

pub struct Plan {
    pub base: Base,
    pub ops: Vec<Op>,
    pub lit: usize,
}

impl Plan {
    pub fn full(len: usize) -> Self {
        Self {
            base: Base::None,
            ops: vec![Op::Lit(0, len as u32)],
            lit: len,
        }
    }

    pub fn choose(
        name: Name,
        parts: &[Part],
        candidate: Option<(Name, Parts)>,
        selected: bool,
    ) -> Self {
        let mut plan = match candidate {
            Some((old, base)) => Self::diff(name, parts, old, &base, selected),
            None => Self::full(parts.iter().map(|p| p.len as usize).sum()),
        };
        if !selected && plan.lit > ASK_THRESHOLD {
            plan = Self {
                base: Base::Ask,
                ops: vec![],
                lit: 0,
            };
        }
        plan
    }

    fn diff(name: Name, parts: &[Part], old: Name, base: &[Part], selected: bool) -> Self {
        // Stay on the current run for repeated glue. Fall back to the
        // fingerprint index only at a discontinuity.
        let mut offsets = HashMap::with_capacity(base.len());
        let mut size = 0;
        for (i, part) in base.iter().enumerate() {
            offsets.insert(*part, (i, size));
            size += part.len;
        }
        let mut seen = vec![false; base.len()];
        let (mut covered, mut lit) = (0u32, 0usize);
        let mut ops = Vec::new();
        let mut next = (0, 0);
        let mut current = 0usize;
        for &part in parts {
            let hit = if base.get(next.0) == Some(&part) {
                Some(next)
            } else {
                offsets.get(&part).copied()
            };
            if let Some((i, at)) = hit {
                if !seen[i] {
                    covered += part.len;
                    seen[i] = true;
                }
                if let Some(Op::Copy(start, len)) = ops.last_mut()
                    && *start + *len == at
                {
                    *len += part.len;
                } else {
                    ops.push(Op::Copy(at, part.len));
                }
                next = (i + 1, at + part.len);
            } else {
                lit += part.len as usize;
                if let Some(Op::Lit(_, len)) = ops.last_mut() {
                    *len += part.len;
                } else {
                    ops.push(Op::Lit(current as u32, part.len));
                }
            }
            current += part.len as usize;
        }
        // Require COPY of the final segment. If it is only short glue,
        // require the preceding block too: siblings often end in the
        // very same JSON delimiters.
        let end = base.len() - 1;
        let continued = seen[end] && (base[end].len >= 64 || end == 0 || seen[end - 1]);
        let base = if covered == 0 {
            Base::None
        } else {
            Base::Named {
                name: old,
                replace: name != old && covered * 10 >= size * 9 && continued,
                selected,
            }
        };
        Self { base, ops, lit }
    }
}

#[cfg(test)]
mod tests {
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
        let diff =
            |parts: &[Part]| Plan::choose([9; 32], parts, Some(([8; 32], old.clone())), false);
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
}
