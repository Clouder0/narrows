//! Read bounded windows of a stored version. Publication and relocation belong to the writer.
use super::*;
use crate::dedup::{Part, StreamingParts};
use std::os::unix::fs::FileExt;

pub(super) fn load(file: &File, addr: Address, expected: u32) -> io::Result<Vec<u8>> {
    let mut buf = vec![0; addr.bytes as usize];
    file.read_exact_at(&mut buf, addr.offset as u64)?;
    let (tag, raw) = check(&buf)?;
    ensure(tag == expected, "unexpected log frame tag")?;
    if raw + HEADER == buf.len() {
        buf.copy_within(HEADER.., 0);
        buf.truncate(raw);
        Ok(buf)
    } else {
        let bytes = zstd::bulk::decompress(&buf[HEADER..], raw)?;
        ensure(bytes.len() == raw, "invalid DATA decompressed length")?;
        Ok(bytes)
    }
}

// Use exactly the same LRU simulation to decide when to compact as to
// service a cold read. A seek means a discontinuity in file offsets.
#[derive(Default)]
pub(super) struct Cache {
    recent: Vec<(Span, Vec<u8>)>,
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
                > WINDOW
        {
            self.recent.remove(0);
        }
        self.recent.push((s, vec![]));
        false
    }

    pub fn get(
        &mut self,
        s: Span,
        file: impl FnOnce() -> io::Result<Arc<File>>,
    ) -> io::Result<&[u8]> {
        let hit = self.visit(s);
        let (_, bytes) = self.recent.last_mut().unwrap();
        if !hit {
            *bytes = load(&*file()?, s.addr, DATA)?;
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
                .get(span, || store.log.lock().unwrap().file(span.addr))
                .inspect_err(|_| store.read_error())?;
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
        .inspect_err(|_| store.read_error())?;
        Ok(parts.finish())
    }
}
