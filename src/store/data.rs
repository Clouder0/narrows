//! NR2 DATA records are independent sequences of literals. Each little-endian
//! u16 is the following payload length, with bit 15 set for a raw run.
//! Compressed literals use the last <=16 KiB decoded in this record.
use super::*;
use crate::{dedup::MAX_LITERAL, upload, wire::LIT_PREFIX};
use bytes::{Buf, BufMut};
use zstd::zstd_safe::DCtx;

const RAW: u16 = 1 << 15;

// Each compressed literal covers >=256 bytes. Coalesce raw runs: apart
// from the last run before each compressed literal or EOF, each run covers
// at least 16 KiB (the next literal did not fit in 15 bits).
pub(super) const fn bound(raw: usize) -> usize {
    raw + 4 * (raw / 256) + 2
}

#[derive(Default)]
pub(super) struct Record {
    pub bytes: Vec<u8>,
    pub raw: usize,
    run: Option<usize>,
    scratch: Vec<u8>,
}

impl Record {
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.raw = 0;
        self.run = None;
    }

    pub fn push(
        &mut self,
        limit: usize,
        plain: &[u8],
        prefix: &[u8],
        relay: Option<&[u8]>,
    ) -> io::Result<()> {
        if self.bytes.is_empty() {
            self.bytes.reserve_exact(HEADER + bound(limit));
            self.bytes.resize(HEADER, 0);
        }
        let packed = match relay {
            Some(data) => data,
            None if plain.len() >= 256 => {
                self.scratch.clear();
                upload::compress(prefix, plain, &mut self.scratch)?;
                &self.scratch
            }
            None => &[],
        };
        if !packed.is_empty() && plain.len() >= 256 && packed.len() < plain.len() {
            self.bytes.put_u16_le(packed.len() as u16);
            self.bytes.extend_from_slice(packed);
            self.run = None;
        } else {
            let at = match self.run {
                Some(at) if self.bytes.len() - at - 2 + plain.len() < RAW as usize => at,
                _ => {
                    let at = self.bytes.len();
                    self.bytes.put_u16_le(0);
                    self.run = Some(at);
                    at
                }
            };
            self.bytes.extend_from_slice(plain);
            let len = (self.bytes.len() - at - 2) as u16;
            self.bytes[at..at + 2].copy_from_slice(&(RAW | len).to_le_bytes());
        }
        self.raw += plain.len();
        debug_assert!(self.bytes.len() <= HEADER + bound(self.raw));
        Ok(())
    }

    pub fn finish(&mut self) {
        seal(&mut self.bytes, DATA, self.raw);
    }
}

// Relocation and compaction have only plaintext, already in one window.
pub(super) fn encode(raw: &[u8]) -> io::Result<Vec<u8>> {
    let mut record = Record::default();
    for piece in raw.chunks(MAX_LITERAL) {
        let at = record.raw;
        record.push(
            raw.len(),
            piece,
            &raw[at.saturating_sub(LIT_PREFIX)..at],
            None,
        )?;
    }
    record.finish();
    Ok(record.bytes)
}

pub(super) fn decode(
    ctx: &mut Option<DCtx<'static>>,
    mut data: &[u8],
    raw: usize,
) -> io::Result<Bytes> {
    let mut out = vec![0; raw];
    let mut at = 0;
    while !data.is_empty() {
        ensure(data.len() >= 2, "short DATA literal header")?;
        let header = data.get_u16_le();
        let size = (header & !RAW) as usize;
        ensure(size != 0 && size <= data.len(), "invalid DATA literal size")?;
        let (piece, rest) = data.split_at(size);
        data = rest;
        let (past, dst) = out.split_at_mut(at);
        if header & RAW != 0 {
            ensure(size <= dst.len(), "oversized DATA raw run")?;
            dst[..size].copy_from_slice(piece);
            at += size;
        } else {
            let limit = dst.len().min(MAX_LITERAL);
            let n = upload::decompress(
                ctx,
                &past[at.saturating_sub(LIT_PREFIX)..],
                &mut dst[..limit],
                piece,
            )?;
            ensure(n >= 256 && n > size, "invalid DATA compressed literal")?;
            at += n;
        }
    }
    ensure(at == raw, "invalid DATA decompressed length")?;
    Ok(out.into())
}
