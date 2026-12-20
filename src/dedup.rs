//! Segment request bytes only. Neither a checkpoint nor a segment match is
//! proof of equality: the inner gate always checks the relay's whole digest.
use crate::{ensure, invalid};
use bytes::Buf;
use std::{collections::HashMap, io, sync::Arc};
use xxhash_rust::xxh3::{Xxh3Default, xxh3_64};

pub type Name = [u8; 32];
pub type Points = Arc<[u64]>;
/// Maximum uncompressed request size in bytes.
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

/// A contiguous request span. Equal fingerprints suggest a COPY candidate.
/// Only the complete body digest establishes equality.
#[derive(Clone, Copy, Eq, PartialEq, Hash, Debug)]
pub struct Part {
    /// XXH3 fingerprint of the exact span bytes.
    pub hash: u64,
    /// Length in bytes. Sum preceding lengths to get the offset.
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
    ensure(bytes.len() <= MAX_BODY, "fingerprint body too large")?;
    Ok(Scanner::default().finish(bytes))
}

pub fn point_count(size: usize) -> usize {
    usize::from(size >= FIRST_POINT) + usize::from(size >= SECOND_POINT) + size / POINT_INTERVAL
}

// The whole slice is available, so resolve a key's colon in place and
// hash each completed part directly from the input bytes.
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
                // A complete token in this slice needs no candidate
                // hashers or lookahead buffers. Leave escaped quotes,
                // split tokens and the fixed-tail transition to the
                // streaming path below.
                let rest = &data[n + 1..];
                if let Some(end) = memchr::memchr(b'"', rest)
                    && !rest[..end].ends_with(b"\\")
                    && !self.near_limit()
                {
                    if end < 64 {
                        self.consume(&rest[..=end]);
                        data = &rest[end + 1..];
                        continue;
                    }
                    if let Some(&next) = rest[end + 1..].trim_ascii_start().first() {
                        if next == b':' {
                            self.consume(&rest[..=end]);
                        } else {
                            self.parts.push(self.glue.part());
                            self.parts.extend(rest[..end].chunks(PIECE).map(Part::new));
                            self.glue = Segment::default();
                            self.pos += end;
                            self.consume(&rest[end..=end]);
                        }
                        data = &rest[end + 1..];
                        continue;
                    }
                }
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
    ensure(
        !data.is_empty() && data.len().is_multiple_of(12) && data.len() <= 12 * MAX_PARTS,
        "invalid part table length",
    )?;
    let mut total = 0;
    let mut parts = Vec::with_capacity(data.len() / 12);
    while !data.is_empty() {
        let hash = data.get_u64_le();
        let len = data.get_u32_le();
        total += len as usize;
        ensure(
            len > 0 && total <= MAX_BODY,
            "invalid part or total body length",
        )?;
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

// One base byte for OPEN and journal VERSION records: none, ask, or a
// named base with two flags. The 32-byte name follows a named base.
const BASE_NONE: u8 = 0;
const BASE_ASK: u8 = 1;
const BASE_NAMED: u8 = 2;
const BASE_SELECTED: u8 = 1;
const BASE_REPLACE: u8 = 4;

impl Base {
    pub fn encoded_len(self) -> usize {
        1 + 32 * usize::from(matches!(self, Self::Named { .. }))
    }
    pub fn encode(self, out: &mut Vec<u8>) {
        match self {
            Self::None => out.push(BASE_NONE),
            Self::Ask => out.push(BASE_ASK),
            Self::Named {
                name,
                replace,
                selected,
            } => {
                let selected = if selected { BASE_SELECTED } else { 0 };
                let replace = if replace { BASE_REPLACE } else { 0 };
                out.push(BASE_NAMED | selected | replace);
                out.extend_from_slice(&name);
            }
        }
    }
    // Read the name that follows an already consumed base byte.
    pub fn decode(tag: u8, input: &mut &[u8]) -> io::Result<Self> {
        Ok(match tag {
            BASE_NONE => Self::None,
            BASE_ASK => Self::Ask,
            tag if tag & !(BASE_SELECTED | BASE_REPLACE) == BASE_NAMED => Self::Named {
                name: *input
                    .split_off(..32)
                    .ok_or_else(|| invalid("truncated base name"))?
                    .as_array()
                    .unwrap(),
                replace: tag & BASE_REPLACE != 0,
                selected: tag & BASE_SELECTED != 0,
            },
            _ => return Err(invalid("invalid base tag")),
        })
    }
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

// BODY payload opcodes. Expand LIT_ZSTD to LIT_RAW before decoding Op.
pub const LIT_RAW: u8 = 0;
pub const COPY: u8 = 1;
pub const LIT_ZSTD: u8 = 2;

impl Op {
    pub fn decode(data: &[u8]) -> io::Result<Self> {
        match data.first() {
            Some(&LIT_RAW) if (2..=MAX_LITERAL + 1).contains(&data.len()) => {
                Ok(Self::Lit(1, (data.len() - 1) as u32))
            }
            Some(&COPY) if data.len() == 9 => {
                let mut fields = &data[1..];
                Ok(Self::Copy(fields.get_u32_le(), fields.get_u32_le()))
            }
            _ => Err(invalid("invalid BODY opcode or length")),
        }
    }
}

pub struct Plan {
    pub base: Base,
    pub ops: Vec<Op>,
    pub lit: usize,
}

impl Plan {
    pub fn literal(len: usize) -> Self {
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
            None => Self::literal(parts.iter().map(|p| p.len as usize).sum()),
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
mod tests;
