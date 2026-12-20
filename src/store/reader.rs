//! Read bounded windows of a stored version. Publication and relocation belong to the writer.
use super::*;
use crate::dedup::{Part, StreamingParts};
use std::os::unix::fs::FileExt;

pub(super) fn load(file: &File, addr: Address, expected: u32) -> io::Result<Bytes> {
    Scratch::default().load(file, addr, expected, None)
}

// Retain at most eight large, already checked DATA windows between
// requests. The on-disk frame must still match byte for byte, including
// its checksum. Never reuse a LIT prefix, version or compression history.
#[derive(Clone)]
struct Window {
    tenant: i64,
    addr: Address,
    packed: Bytes,
    decoded: Bytes,
}

#[derive(Default)]
pub(super) struct Windows(std::collections::VecDeque<Window>);

impl Windows {
    fn find(&mut self, tenant: i64, addr: Address) -> Option<Window> {
        let pos = self
            .0
            .iter()
            .position(|w| w.tenant == tenant && w.addr == addr)?;
        let w = self.0.remove(pos)?;
        self.0.push_back(w.clone());
        Some(w)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    fn remember(&mut self, w: Window) {
        // Two concurrent cold readers may finish the same frame.
        self.0
            .retain(|old| old.addr != w.addr || old.tenant != w.tenant);
        if self.0.len() == 8 {
            self.0.pop_front();
        }
        self.0.push_back(w);
    }
}

#[derive(Default)]
struct Scratch {
    input: Vec<u8>,
    decoder: Option<zstd::bulk::Decompressor<'static>>,
}

impl Scratch {
    fn load(
        &mut self,
        file: &File,
        addr: Address,
        expected: u32,
        reuse: Option<(&Store, i64)>,
    ) -> io::Result<Bytes> {
        let size = addr.bytes as usize;
        let buf = &mut self.input;
        if buf.len() < size {
            buf.reserve_exact(size - buf.len());
            buf.resize(size, 0);
        }
        let buf = &mut buf[..size];
        file.read_exact_at(buf, addr.offset as u64)?;
        if let Some((store, tenant)) = reuse {
            let saved = store.log.lock().unwrap().windows.find(tenant, addr);
            if let Some(window) = saved
                && window.packed.as_ref() == buf
            {
                return Ok(window.decoded);
            }
        }
        let (tag, raw) = check(buf)?;
        ensure(tag == expected, "unexpected log frame tag")?;
        if raw + HEADER == buf.len() {
            return Ok(Bytes::copy_from_slice(&buf[HEADER..]));
        }
        let decoder = match &mut self.decoder {
            Some(ctx) => ctx,
            None => self.decoder.insert(zstd::bulk::Decompressor::new()?),
        };
        let mut decoded = Bytes::from(decoder.decompress(&buf[HEADER..], raw)?);
        ensure(decoded.len() == raw, "invalid DATA decompressed length")?;
        if let Some((store, tenant)) = reuse
            && let Some(charge) = store.reserve(size + raw)
        {
            decoded = crate::held_bytes(decoded, charge);
            let window = Window {
                tenant,
                addr,
                packed: Bytes::copy_from_slice(buf),
                decoded: decoded.clone(),
            };
            let mut log = store.log.lock().unwrap();
            if addr.valid(&log.ends) {
                log.windows.remember(window);
            }
        }
        Ok(decoded)
    }
}

// Use exactly the same LRU simulation to decide when to compact as to
// service a cold read. A seek means a discontinuity in file offsets.
// Four frames within two windows: a version that interleaves one
// literal frame with ranges of a base frame, as a conversation edited
// in many places does, decodes each frame once. With one window the two
// evicted each other at every span, and its rewrite under the log lock
// decoded a window per span (T-437: 1,538 windows for a 7 MB body).
pub(super) const CACHED: usize = 2 * WINDOW;

#[derive(Default)]
pub(super) struct Cache {
    scratch: Scratch,
    recent: Vec<(Span, Bytes)>,
    last: Option<Address>,
    pub seeks: usize,
    pub read: usize,
}

impl Cache {
    pub fn visit(&mut self, s: Span) -> bool {
        if let Some(i) = self.recent.iter().position(|(old, _)| old.addr == s.addr) {
            let item = self.recent.remove(i);
            self.recent.push(item);
            return true;
        }
        if self
            .last
            .is_none_or(|a| a.file != s.addr.file || a.end() != s.addr.offset as u64)
        {
            self.seeks += 1;
        }
        self.last = Some(s.addr);
        self.read += s.raw as usize;
        while self.recent.len() >= 4
            || self
                .recent
                .iter()
                .map(|(s, _)| s.raw as usize)
                .sum::<usize>()
                + s.raw as usize
                > CACHED
        {
            self.recent.remove(0);
        }
        self.recent.push((s, Bytes::new()));
        false
    }

    pub fn get(
        &mut self,
        s: Span,
        file: impl FnOnce() -> io::Result<Arc<File>>,
    ) -> io::Result<&[u8]> {
        self.get_with(s, file, None)
    }

    fn get_with(
        &mut self,
        s: Span,
        file: impl FnOnce() -> io::Result<Arc<File>>,
        reuse: Option<(&Store, i64)>,
    ) -> io::Result<&[u8]> {
        let hit = self.visit(s);
        let (_, bytes) = self.recent.last_mut().unwrap();
        if !hit {
            *bytes = self.scratch.load(&*file()?, s.addr, DATA, reuse)?;
        }
        ensure(
            bytes.len() == s.raw as usize,
            "DATA length differs from span",
        )?;
        bytes
            .get(s.start as usize..(s.start + s.len) as usize)
            .ok_or_else(|| invalid("span outside DATA"))
    }
}

pub(super) struct Reader {
    pub(super) version: Version,
    offsets: Vec<u32>,
    pub cache: Cache,
}

impl Reader {
    pub fn new(version: Version) -> Self {
        let mut at = 0;
        let offsets = version
            .spans
            .iter()
            .map(|s| {
                let pos = at;
                at += s.len;
                pos
            })
            .collect();
        Self {
            version,
            offsets,
            cache: Cache::default(),
        }
    }

    pub fn range(
        &mut self,
        store: &Store,
        at: u32,
        len: u32,
        mut emit: impl FnMut(Span, &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        ensure(
            len > 0 && at as u64 + len as u64 <= self.version.size as u64,
            "COPY outside base",
        )?;
        let mut i = self.offsets.partition_point(|&start| start <= at) - 1;
        let mut pos = at;
        while pos < at + len {
            let mut span = self.version.spans[i];
            let skip = pos - self.offsets[i];
            span.start += skip;
            span.len = (span.len - skip).min(at + len - pos);
            let bytes = self
                .cache
                .get_with(
                    span,
                    || store.log.lock().unwrap().file(span.addr),
                    (span.raw as usize >= WINDOW / 8).then_some((store, self.version.key.0)),
                )
                .inspect_err(|e| store.read_error(e))?;
            emit(span, bytes)?;
            pos += span.len;
            i += 1;
        }
        Ok(())
    }

    pub fn all(
        &mut self,
        store: &Store,
        mut emit: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        self.range(store, 0, self.version.size as u32, |_, b| emit(b))
    }

    pub fn parts(mut self, store: &Store) -> io::Result<Vec<Part>> {
        let mut parts = StreamingParts::default();
        let mut hash = blake3::Hasher::new();
        self.all(store, |data| {
            hash.update(data);
            parts.update(data);
            Ok(())
        })?;
        ensure(
            hash.finalize().as_bytes() == &self.version.key.1,
            "stored body digest mismatch",
        )
        .inspect_err(|e| store.read_error(e))?;
        Ok(parts.finish())
    }
}

#[cfg(test)]
mod tests;
