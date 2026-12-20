//! Encode on the relay. A literal may only reference earlier bytes of
//! the same request, including bytes represented by COPY.
use crate::{
    dedup::{
        Base, COPY, FIRST_POINT, LIT_RAW, LIT_ZSTD, MAX_BODY, MAX_LITERAL, Name, Op,
        POINT_INTERVAL, Parts, Plan, Points, SECOND_POINT, StreamingParts, fingerprint,
    },
    ensure, invalid,
    queue::UPLOAD_BLOCK,
    wire::*,
};
use bytes::Bytes;
use std::{borrow::Cow, io};
use zstd::zstd_safe::{self, CCtx, DCtx};

// Borrow the common case. A dictionary crossing scatter boundaries is the
// last LIT_PREFIX bytes of *output*, never the source offset of a COPY.
fn prefix(chunks: &[Bytes], index: usize, pos: usize) -> Cow<'_, [u8]> {
    let current = &chunks[index][..pos];
    if index == 0 || pos >= LIT_PREFIX {
        return Cow::Borrowed(&current[pos.saturating_sub(LIT_PREFIX)..]);
    }
    let mut out = vec![0; LIT_PREFIX];
    let mut left = LIT_PREFIX - pos;
    out[left..].copy_from_slice(current);
    for chunk in chunks[..index].iter().rev() {
        let n = left.min(chunk.len());
        out[left - n..left].copy_from_slice(&chunk[chunk.len() - n..]);
        left -= n;
        if left == 0 {
            break;
        }
    }
    out.drain(..left);
    Cow::Owned(out)
}

// Level 1 beats the default 3 on both WAN bytes and relay CPU for 16 KiB
// literals with a 16 KiB prefix (docs/design/uplink.md §6).
fn lit_context<'a>() -> CCtx<'a> {
    let mut ctx = CCtx::default();
    ctx.set_parameter(zstd_safe::CParameter::CompressionLevel(1))
        .expect("level 1 is valid");
    ctx
}

thread_local! {
    // One context per thread, reused across literals and requests.
    static LIT: std::cell::RefCell<CCtx<'static>> = std::cell::RefCell::new(lit_context());
}

// Compress `raw` with the preceding output `dict` as raw-content prefix.
// A prefix that starts with the dictionary magic number would be read as a
// formatted dictionary: use a scoped context in raw prefix mode, as the
// inner's Expansion does.
fn compress(dict: &[u8], raw: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
    out.reserve(zstd_safe::compress_bound(raw.len()));
    let result = if dict.starts_with(&zstd_safe::MAGIC_DICTIONARY.to_le_bytes()) {
        let mut ctx = lit_context();
        ctx.ref_prefix(dict)
            .map_err(|_| invalid("cannot set LIT compression prefix"))?;
        ctx.compress2(out, raw)
    } else {
        LIT.with_borrow_mut(|ctx| ctx.compress_using_dict(out, raw, dict, 1))
    };
    result.map_err(|_| invalid("LIT compression failed"))?;
    Ok(())
}

// The final model/limit edits are scatter/gather slices of the retry buffer.
// Take checkpoints from the same incremental digest as the release hash.
pub fn scan(chunks: &[Bytes]) -> io::Result<(Name, Points, Parts)> {
    let mut scatter = (chunks.len() > 1).then(StreamingParts::default);
    let (hash, points) = digest(chunks.iter().map(Bytes::as_ref), scatter.as_mut())?;
    let parts = match scatter {
        Some(scanner) => scanner.finish().into(),
        None => fingerprint(&chunks[0])?,
    };
    Ok((hash, points, parts))
}

#[cfg(test)]
pub fn digest_body(body: &[u8]) -> (Name, Points) {
    digest([body], None).unwrap()
}

// Feed scattered parts in the same pass, after checking the size limit.
pub(crate) fn digest<'a>(
    chunks: impl IntoIterator<Item = &'a [u8]>,
    mut scatter: Option<&mut StreamingParts>,
) -> io::Result<(Name, Points)> {
    let mut hash = blake3::Hasher::new();
    let mut points = vec![];
    let mut next = FIRST_POINT;
    for mut bytes in chunks {
        ensure(
            hash.count() as usize + bytes.len() <= MAX_BODY,
            "upload exceeds body limit",
        )?;
        if let Some(scanner) = &mut scatter {
            scanner.update(bytes);
        }
        while !bytes.is_empty() {
            let n = bytes.len().min(next - hash.count() as usize);
            hash.update(&bytes[..n]);
            bytes = &bytes[n..];
            if hash.count() as usize == next {
                points.push(u64::from_le_bytes(
                    *hash.finalize().as_bytes().first_chunk().unwrap(),
                ));
                next = match next {
                    FIRST_POINT => SECOND_POINT,
                    SECOND_POINT => POINT_INTERVAL,
                    _ => next + POINT_INTERVAL,
                };
            }
        }
    }
    ensure(hash.count() > 0, "empty upload scan")?;
    Ok((*hash.finalize().as_bytes(), points.into()))
}

pub struct Upload {
    pub open: Bytes,
    pub body: Vec<Block>,
}

// One h2 body yield, possibly containing several frames or only the
// borrowed payload of a raw literal. Account only when actually polled.
#[derive(Default)]
pub struct Block {
    pub bytes: Bytes,
    pub copy: u32,
    pub raw: u32,
    pub end: u32,
}

impl Block {
    fn flush(&mut self, buf: &mut Vec<u8>, out: &mut std::collections::VecDeque<Block>) {
        self.bytes = std::mem::take(buf).into_boxed_slice().into();
        out.push_back(std::mem::take(self));
    }
}

// Upper bound before compression. Even a rewritten 10-byte stream id
// fits in a 14-byte frame header. Each scatter boundary can split at
// most one literal into one extra frame. COPY never sends the range.
pub fn bound(open: &Open, chunks: usize, plan: &Plan) -> io::Result<u32> {
    let header = open.encoded_len()?;
    ensure(header + 8 <= MAX_FRAME, "OPEN header exceeds frame limit")?;
    let mut size = header + 14 + 12; // OPEN and END
    for op in &plan.ops {
        size += match *op {
            Op::Copy(..) => 12 + 9,
            Op::Lit(_, n) => n as usize + 15 * (n as usize).div_ceil(MAX_BODY_FRAME - 1),
        };
    }
    if plan.lit > 0 {
        size += 15 * chunks.saturating_sub(1);
    }
    size.try_into()
        .map_err(|_| invalid("RESERVE size overflow"))
}

/// Encode a body one block at a time (uplink.md §8), so a large upload
/// holds only the blocks in flight. Literals take the preceding 16 KiB of
/// output as prefix and stay raw when compression does not help.
pub struct Encoder {
    id: u64,
    chunks: Vec<Bytes>,
    ops: std::vec::IntoIter<Op>,
    // The literal in progress: next source offset and its end.
    lit: Option<(usize, usize)>,
    // First source offset of chunks[index].
    start: usize,
    index: usize,
    buf: Vec<u8>,
    block: Block,
    out: std::collections::VecDeque<Block>,
    compressed: Vec<u8>,
    end: bool,
    /// Frames and bytes produced so far.
    pub frames: u32,
    pub size: usize,
}

impl Encoder {
    /// The encoded OPEN header and an encoder for the body after it.
    pub fn new(id: u64, open: &Open, chunks: &[Bytes], plan: Plan) -> io::Result<(Bytes, Self)> {
        ensure(!chunks.is_empty(), "missing upload chunks")?;
        Ok((
            open.encode()?,
            Self {
                id,
                chunks: chunks.to_vec(),
                ops: plan.ops.into_iter(),
                lit: None,
                start: 0,
                index: 0,
                buf: Vec::new(),
                block: Block::default(),
                out: Default::default(),
                compressed: Vec::new(),
                end: open.base != Base::Ask,
                frames: 0,
                size: 0,
            },
        ))
    }

    /// The next block, or None after END (or after OPEN for a BASE query).
    pub fn next(&mut self) -> io::Result<Option<Block>> {
        while self.out.is_empty() {
            if !self.step()? {
                break;
            }
        }
        let block = self.out.pop_front();
        if let Some(b) = &block {
            self.size += b.bytes.len();
        }
        Ok(block)
    }

    // Emit one frame. False once everything, END included, is flushed.
    fn step(&mut self) -> io::Result<bool> {
        let id = self.id;
        if let Some((offset, end)) = self.lit {
            while offset >= self.start + self.chunks[self.index].len() {
                self.start += self.chunks[self.index].len();
                self.index += 1;
                ensure(self.index < self.chunks.len(), "LIT exceeds source chunks")?;
            }
            let part = &self.chunks[self.index];
            let n = (end - offset)
                .min(MAX_BODY_FRAME - 1)
                .min(self.start + part.len() - offset);
            let at = offset - self.start;
            let raw = &part[at..at + n];
            self.compressed.clear();
            if n >= 256 {
                let dict = prefix(&self.chunks, self.index, at);
                compress(&dict, raw, &mut self.compressed)?;
            }
            let (tag, data) = if !self.compressed.is_empty() && self.compressed.len() < n {
                (LIT_ZSTD, &self.compressed[..])
            } else {
                (LIT_RAW, raw)
            };
            self.frames += 1;
            self.buf.push(BODY);
            varint(id, &mut self.buf);
            varint((1 + data.len()) as u64, &mut self.buf);
            self.buf.push(tag);
            if tag == LIT_RAW && n >= 4096 {
                // Share large incompressible literals with the caller
                // retry buffer through the h2 write.
                self.block.flush(&mut self.buf, &mut self.out);
                self.out.push_back(Block {
                    bytes: part.slice(at..at + n),
                    raw: n as u32,
                    ..Default::default()
                });
            } else {
                self.block.raw += n as u32;
                self.buf.extend_from_slice(data);
            }
            if self.buf.len() >= UPLOAD_BLOCK {
                self.block.flush(&mut self.buf, &mut self.out);
            }
            self.lit = (offset + n < end).then_some((offset + n, end));
            return Ok(true);
        }
        match self.ops.next() {
            Some(Op::Copy(at, len)) => {
                self.frames += 1;
                let mut data = vec![COPY];
                data.extend_from_slice(&at.to_le_bytes());
                data.extend_from_slice(&len.to_le_bytes());
                let frame = Frame(BODY, id, data.into());
                self.block.copy += frame.len() as u32;
                frame.write(&mut self.buf);
                if self.buf.len() >= UPLOAD_BLOCK {
                    self.block.flush(&mut self.buf, &mut self.out);
                }
            }
            Some(Op::Lit(at, len)) => {
                if len > 0 {
                    self.lit = Some((at as usize, at as usize + len as usize));
                }
            }
            None if self.end => {
                self.end = false;
                self.frames += 1;
                let end = Frame::control(END, id, &[]);
                self.block.end = end.len() as u32;
                end.write(&mut self.buf);
                self.block.flush(&mut self.buf, &mut self.out);
            }
            None => {
                if !self.buf.is_empty() {
                    self.block.flush(&mut self.buf, &mut self.out);
                }
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The relay's OPEN: encoded body bytes after it and their frame count,
/// both upper bounds (uplink.md §8), then the encoded header.
pub fn open_frame(id: u64, size: usize, count: u32, encoded: &[u8]) -> io::Result<Bytes> {
    let size: u32 = size
        .try_into()
        .map_err(|_| invalid("encoded upload size overflow"))?;
    let payload = [&size.to_le_bytes()[..], &count.to_le_bytes(), encoded].concat();
    ensure(payload.len() <= MAX_FRAME, "encoded OPEN too large")?;
    Ok(Frame(OPEN, id, payload.into()).bytes())
}

impl Upload {
    /// Encode the whole body at once, with the exact size and frame count.
    pub fn encode(id: u64, open: &Open, chunks: &[Bytes], plan: Plan) -> io::Result<Self> {
        let (encoded, mut encoder) = Encoder::new(id, open, chunks, plan)?;
        let mut body = vec![];
        while let Some(block) = encoder.next()? {
            body.push(block);
        }
        // Zero means OPEN-only (BASE). Until BASE returns, use the raw
        // size for the outer's cancellation decision. The frame count lets
        // the outer allow for a change of varint width when remapping the
        // relay id to the WAN id.
        let count = if encoder.size == 0 {
            open.size as u32
        } else {
            encoder.frames
        };
        Ok(Self {
            open: open_frame(id, encoder.size, count, &encoded)?,
            body,
        })
    }
}

// Keep the expanded-byte bound on both sides of the worker socket.
// compress2 always records the content size. An invalid frame will fail
// in the worker without allocating more than one literal.
pub fn charge(data: &[u8]) -> usize {
    if let Some(frame) = data.strip_prefix(&[LIT_ZSTD]) {
        let raw = zstd_safe::get_frame_content_size(frame)
            .ok()
            .flatten()
            .unwrap_or(MAX_LITERAL as u64);
        data.len().max(1 + raw.min(MAX_LITERAL as u64) as usize)
    } else {
        data.len()
    }
}

/// Worker memory for one BODY or END piece. The outer's upload window and
/// the worker's upload credit both count it.
pub fn piece_cost(data: &[u8]) -> usize {
    charge(data) + 128
}

// One decoder per reconstruction. Only this request's preceding output
// is a dictionary, even across a COPY or a raw literal.
#[derive(Default)]
pub(crate) struct Expansion {
    ctx: Option<DCtx<'static>>,
    decoded: Vec<u8>,
}

impl Expansion {
    pub fn expand<'a>(&'a mut self, data: &'a [u8], prefix: &[u8]) -> io::Result<&'a [u8]> {
        let Some(frame) = data.strip_prefix(&[LIT_ZSTD]) else {
            return Ok(data);
        };
        self.decoded.resize(MAX_LITERAL + 1, LIT_RAW);
        let dst = &mut self.decoded[1..charge(data).min(MAX_LITERAL + 1)];
        // usingDict auto-detects a formatted dictionary (8 bytes or more
        // starting with its magic number; anything shorter is raw content).
        // Such a magic number can also be arbitrary body data. Force raw
        // prefix mode there, with a context scoped to this borrow.
        let n = if prefix.starts_with(&zstd_safe::MAGIC_DICTIONARY.to_le_bytes()) {
            let mut ctx = DCtx::default();
            ctx.ref_prefix(prefix)
                .map_err(|_| invalid("cannot set LIT decompression prefix"))?;
            ctx.decompress(dst, frame)
        } else {
            self.ctx
                .get_or_insert_default()
                .decompress_using_dict(dst, frame, prefix)
        }
        .map_err(|_| invalid("LIT decompression failed"))?;
        Ok(&self.decoded[..n + 1])
    }
}

#[cfg(test)]
pub fn expand(data: Bytes, prefix: &[u8]) -> io::Result<Bytes> {
    Expansion::default()
        .expand(&data, prefix)
        .map(Bytes::copy_from_slice)
}

#[cfg(test)]
mod tests;
