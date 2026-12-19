//! Encode on the relay. A literal may only reference earlier bytes of
//! the same request, including bytes represented by COPY.
use crate::{
    dedup::{
        Base, FIRST_POINT, MAX_BODY, MAX_LITERAL, Name, Op, POINT_INTERVAL, Parts, Plan, Points,
        SECOND_POINT, StreamingParts, fingerprint,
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

fn compress<'a>(
    ctx: &mut CCtx<'a>,
    dict: &'a [u8],
    raw: &[u8],
    out: &mut Vec<u8>,
) -> io::Result<()> {
    out.reserve(zstd_safe::compress_bound(raw.len()));
    ctx.ref_prefix(dict).map_err(|_| invalid())?;
    ctx.compress2(out, raw).map_err(|_| invalid())?;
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
        ensure(hash.count() as usize + bytes.len() <= MAX_BODY)?;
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
    ensure(hash.count() > 0)?;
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
    fn flush(&mut self, buf: &mut Vec<u8>, body: &mut Vec<Block>) {
        self.bytes = std::mem::take(buf).into();
        body.push(std::mem::take(self));
    }
}

// Upper bound before compression. Even a rewritten 10-byte stream id
// fits in a 14-byte frame header. Each scatter boundary can split at
// most one literal into one extra frame. COPY never sends the range.
pub fn bound(open: &Open, chunks: usize, plan: &Plan) -> io::Result<u32> {
    let header = open.encode()?.len();
    ensure(header + 8 <= MAX_FRAME)?;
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
    size.try_into().map_err(|_| invalid())
}

impl Upload {
    pub fn encode(id: u64, open: &Open, chunks: &[Bytes], plan: Plan) -> io::Result<Self> {
        Self::encode_until(id, open, chunks, plan, &Default::default())
    }
    pub fn encode_until(
        id: u64,
        open: &Open,
        chunks: &[Bytes],
        plan: Plan,
        stop: &tokio_util::sync::CancellationToken,
    ) -> io::Result<Self> {
        let encoded = open.encode()?;
        let mut body = vec![];
        let mut block = Block::default();
        let mut buf = Vec::new();
        let mut start = 0;
        let mut index = 0;
        let mut part = chunks.first().ok_or_else(invalid)?;
        let mut compressor = None;
        let mut compressed = Vec::new();
        let mut frames = 0u32;
        for op in plan.ops {
            match op {
                Op::Copy(at, len) => {
                    frames += 1;
                    let mut data = vec![1];
                    data.extend_from_slice(&at.to_le_bytes());
                    data.extend_from_slice(&len.to_le_bytes());
                    let frame = Frame(BODY, id, data.into());
                    block.copy += frame.len() as u32;
                    frame.write(&mut buf);
                    if buf.len() >= UPLOAD_BLOCK {
                        block.flush(&mut buf, &mut body);
                    }
                }
                Op::Lit(at, len) => {
                    let mut offset = at as usize;
                    let end = offset + len as usize;
                    while offset < end {
                        ensure(!stop.is_cancelled())?;
                        while offset >= start + part.len() {
                            start += part.len();
                            index += 1;
                            part = chunks.get(index).ok_or_else(invalid)?;
                        }
                        let n = (end - offset)
                            .min(MAX_BODY_FRAME - 1)
                            .min(start + part.len() - offset);
                        let raw = &part[offset - start..offset - start + n];
                        compressed.clear();
                        if n >= 256 {
                            // Only input-backed prefixes live long enough to reuse the context.
                            match prefix(chunks, index, offset - start) {
                                Cow::Borrowed(dict) => compress(
                                    compressor.get_or_insert_with(CCtx::default),
                                    dict,
                                    raw,
                                    &mut compressed,
                                )?,
                                Cow::Owned(dict) => {
                                    compress(&mut CCtx::default(), &dict, raw, &mut compressed)?
                                }
                            }
                        }
                        let (tag, data) = if !compressed.is_empty() && compressed.len() < n {
                            (2, &compressed[..])
                        } else {
                            (0, raw)
                        };
                        frames += 1;
                        buf.push(BODY);
                        varint(id, &mut buf);
                        varint((1 + data.len()) as u64, &mut buf);
                        buf.push(tag);
                        if tag == 0 && n >= 4096 {
                            // Share large incompressible literals with the
                            // gateway retry buffer through the h2 write.
                            block.flush(&mut buf, &mut body);
                            body.push(Block {
                                bytes: part.slice(offset - start..offset - start + n),
                                raw: n as u32,
                                ..Default::default()
                            });
                        } else {
                            block.raw += n as u32;
                            buf.extend_from_slice(data);
                        }
                        if buf.len() >= UPLOAD_BLOCK {
                            block.flush(&mut buf, &mut body);
                        }
                        offset += n;
                    }
                }
            }
        }
        if open.base != Base::Ask {
            frames += 1;
            let end = Frame::control(END, id, &[]);
            block.end = end.len() as u32;
            end.write(&mut buf);
            block.flush(&mut buf, &mut body);
        }
        // Zero means OPEN-only (BASE). Until BASE returns, use the raw
        // size for the tunnel's cancellation decision.
        let size: u32 = body
            .iter()
            .map(|b| b.bytes.len())
            .sum::<usize>()
            .try_into()
            .map_err(|_| invalid())?;
        // Frame count lets outer allow for a change of varint width
        // when remapping the relay id to the WAN id.
        let count = if size == 0 { open.size as u32 } else { frames };
        let payload = [&size.to_be_bytes()[..], &count.to_be_bytes(), &encoded].concat();
        ensure(payload.len() <= MAX_FRAME)?;
        Ok(Self {
            open: Frame(OPEN, id, payload.into()).bytes(),
            body,
        })
    }
}

// Keep the expanded-byte bound on both sides of the worker socket.
// compress2 always records the content size. An invalid frame will fail
// in the worker without allocating more than one literal.
pub fn charge(data: &[u8]) -> usize {
    if let Some(frame) = data.strip_prefix(&[2]) {
        let raw = zstd_safe::get_frame_content_size(frame)
            .ok()
            .flatten()
            .unwrap_or(MAX_LITERAL as u64);
        data.len().max(1 + raw.min(MAX_LITERAL as u64) as usize)
    } else {
        data.len()
    }
}

pub fn expand(data: Bytes, prefix: &[u8]) -> io::Result<Bytes> {
    let Some(frame) = data.strip_prefix(&[2]) else {
        return Ok(data);
    };
    let mut ctx = DCtx::default();
    ctx.ref_prefix(prefix).map_err(|_| invalid())?;
    let mut decoded = vec![0; charge(&data).min(MAX_LITERAL + 1)];
    let n = ctx
        .decompress(&mut decoded[1..], frame)
        .map_err(|_| invalid())?;
    decoded.truncate(n + 1);
    Ok(decoded.into())
}
#[cfg(test)]
mod tests {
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
        let upload = Upload::encode(1, &open, &chunks, Plan::full(size)).unwrap();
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
        let upload = Upload::encode(1234, &open, &chunks, Plan::full(data.len())).unwrap();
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
}
