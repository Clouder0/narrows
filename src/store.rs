//! Tenant-scoped inner journal. All disk operations run on blocking
//! workers. Only an upload that passes the last-byte gate can publish
//! a version. Disk write failure disables storage, never delivery.
mod catalog;
mod data;
mod format;
#[cfg(fuzzing)]
pub(crate) mod fuzz;
mod log;
mod reader;
mod reclaim;

use crate::budget::{Charge, InnerMemory, Pool};
use crate::{
    RETENTION_SECS, Volume,
    dedup::{Base, MAX_BODY, MAX_PARTS, Name, Points, point_count, write_parts},
    ensure, invalid, is_fresh, now,
    wire::{LIT_PREFIX, Open},
};
use bytes::Bytes;
use catalog::Catalog;
use format::*;
use log::Log;
use reader::{Cache, Reader};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::{
    fs::File,
    io,
    path::Path,
    sync::{Arc, Mutex},
};

// Each log head and relocation bucket can span one rotation interval.
const ROTATION_SECS: u64 = 300;
const SEGMENT_LIFETIME_SECS: u64 = RETENTION_SECS + ROTATION_SECS;
// Time allowed for recovery or relocation after the first file expires.
const RECLAIM_GRACE_SECS: u64 = 300;

type Key = (i64, Name);

#[derive(Default, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub(crate) struct Usage {
    pub allocated: usize,
    pub capacity: usize,
    pub entries: usize,
    pub segments: usize,
}

/// The store operation that failed, for `store_errors_total{op}`.
#[derive(Clone, Copy)]
pub(crate) enum Op {
    Publish,
    Read,
    Checkpoint,
}

// limit: the store at its configured size; disk_full: the filesystem
// (ENOSPC, EDQUOT); io: anything else. Dedup stops in the first two
// while requests still succeed.
fn kind(e: &io::Error) -> usize {
    match (e.raw_os_error(), e.kind()) {
        (Some(28 | 122), _) => 1,
        (None, io::ErrorKind::StorageFull) => 0,
        _ => 2,
    }
}

pub(crate) const ERROR_KINDS: [&str; 3] = ["limit", "disk_full", "io"];
pub(crate) const ERROR_OPS: [&str; 3] = ["publish", "read", "checkpoint"];

pub struct Store {
    pub published: AtomicU64,
    // By [`Op`], then by [`ERROR_KINDS`].
    pub errors: [[AtomicU64; 3]; 3],
    pub volume: Volume,
    log: Mutex<Log>,
    sequence: Mutex<u64>,
    pub(crate) memory: InnerMemory,
    replies: Pool,
    work: Pool,
    #[cfg(test)]
    _scratch: Option<Temp>,
    #[cfg(test)]
    cut: Option<tests::Cut>,
}

impl Store {
    pub(crate) fn reserve(&self, bytes: usize) -> Option<Charge> {
        self.work.take(self.memory.work, bytes).ok()
    }

    pub(crate) fn pool_usage(&self) -> (usize, usize) {
        (self.work.used(), self.replies.used())
    }

    // Take all of the work or reply credit, as a busy store would.
    #[cfg(test)]
    pub(crate) fn exhaust(&self, replies: bool) -> Charge {
        let (pool, limit) = if replies {
            (&self.replies, self.memory.replies)
        } else {
            (&self.work, self.memory.work)
        };
        pool.take(limit, limit - pool.used()).unwrap()
    }

    pub fn usage(&self) -> Option<Usage> {
        let log = self.log.try_lock().ok()?;
        Some(Usage {
            allocated: log.segments.len() * log.file_bytes as usize,
            capacity: log.capacity * log.file_bytes as usize,
            entries: log.index.entries.len(),
            segments: log.segments.len(),
        })
    }
    // Count one failure and return its kind label for the site's line.
    pub fn error(&self, op: Op, e: &io::Error) -> &'static str {
        let kind = kind(e);
        self.errors[op as usize][kind].fetch_add(1, Relaxed);
        ERROR_KINDS[kind]
    }
    pub fn read_error(&self, e: &io::Error) {
        let kind = self.error(Op::Read, e);
        narrows_log!(Error, "store read failed kind={kind}");
    }

    #[cfg(test)]
    pub fn open(root: &Path) -> io::Result<Self> {
        let store = Self::discover(root, InnerMemory::default())?;
        store.recover()?;
        Ok(store)
    }

    pub fn recover(&self) -> io::Result<()> {
        let mut sequence = self.sequence.lock().unwrap();
        *sequence = self.log.lock().unwrap().recover(self.volume)?;
        drop(sequence);
        while self.needs_cleanup()? {
            self.checkpoint_startup()?;
        }
        Ok(())
    }

    pub fn discover(root: &Path, memory: InnerMemory) -> io::Result<Self> {
        let (volume, log) = Log::discover(root)?;
        Ok(Self::from_log(volume, log, memory))
    }

    fn from_log(volume: Volume, log: Log, memory: InnerMemory) -> Self {
        Self {
            volume,
            published: Default::default(),
            errors: Default::default(),
            log: Mutex::new(log),
            sequence: Mutex::new(0),
            memory,
            work: Pool::default(),
            replies: Pool::default(),
            #[cfg(test)]
            _scratch: None,
            #[cfg(test)]
            cut: None,
        }
    }

    // Only publication and last-use updates can race the snapshot. If
    // the bounded preimage table fills, yield to the collector without
    // holding its log lock. Never abandon an expiry pass due to load.
    fn writer(&self) -> std::sync::MutexGuard<'_, Log> {
        loop {
            let log = self.log.lock().unwrap();
            if log.index.can_edit() {
                return log;
            }
            drop(log);
            #[cfg(test)]
            if let Some(cut) = &self.cut {
                cut.waiting();
            }
            drop(self.sequence.lock().unwrap());
        }
    }

    fn access(&self, key: Key) -> io::Result<Option<Version>> {
        self.load_version(key).inspect_err(|e| self.read_error(e))
    }
    fn load_version(&self, key: Key) -> io::Result<Option<Version>> {
        let (file, addr) = {
            let mut log = self.writer();
            let time = log.now();
            ensure(!log.backwards, "store clock went backwards")?;
            let Some(entry) = log.index.entries.get(&key) else {
                return Ok(None);
            };
            if !is_fresh(entry.used, time) {
                return Ok(None);
            }
            let addr = entry.addr;
            if entry.used < time {
                log.index.touch(key, time);
                // Preserve use by BASE and abandoned uploads even when
                // rebuilding without either checkpoint.
                let _ = log.append(&frame(TOUCH, &touch(key, time))?, time);
            }
            (log.file(addr)?, addr)
        };
        let bytes = reader::load(&file, addr, VERSION)?;
        let version = Version::decode(&bytes)?;
        ensure(version.key == key, "VERSION key mismatch")?;
        Ok(Some(version))
    }

    pub fn best(&self, open: &Open) -> Option<Bytes> {
        let key = {
            let mut log = self.log.lock().unwrap();
            let time = log.now();
            log.index.lookup(open.tenant, &open.points, time)
        };
        let Some(key) = key else {
            return Some(Bytes::new());
        };
        let mut charge = self
            .replies
            .take(self.memory.replies, 32 + MAX_PARTS * 12)
            .ok()?;
        let Ok(Some(v)) = self.access(key) else {
            return Some(Bytes::new());
        };
        let Ok(parts) = Reader::new(v).parts(self) else {
            return Some(Bytes::new());
        };
        let mut data = Vec::with_capacity(32 + parts.len() * 12);
        data.extend_from_slice(&key.1);
        write_parts(&parts, &mut data);
        charge.shrink(data.len());
        Some(crate::held_bytes(data, charge))
    }

    pub fn begin(&self, open: &Open) -> io::Result<Option<Write<'_>>> {
        let base = if let Base::Named { name, .. } = open.base {
            let Some(v) = self.access((open.tenant, name))? else {
                return Ok(None);
            };
            Some(Reader::new(v))
        } else {
            None
        };
        Ok(Some(Write {
            store: self,
            base,
            v: Version {
                moved: None,
                key: (open.tenant, open.hash),
                size: open.size,
                base: open.base,
                points: open.points.clone(),
                spans: vec![],
                time: 0,
            },
            lit: data::Record::default(),
            tail: Default::default(),
            consecutive: 0,
            failed: false,
        }))
    }

    #[cfg(any(test, fuzzing))]
    pub fn read(&self, tenant: i64, name: Name) -> Option<Vec<u8>> {
        let version = self.access((tenant, name)).ok()??;
        let mut reader = Reader::new(version);
        let mut out = vec![];
        reader
            .all(self, |b| {
                out.extend_from_slice(b);
                Ok(())
            })
            .ok()?;
        Some(out)
    }
}

pub struct Write<'a> {
    store: &'a Store,
    base: Option<Reader>,
    v: Version,
    lit: data::Record,
    // COPY is absent from DATA. Only a base-dependent request needs a
    // separate record prefix. Cold uploads borrow the reconstruction prefix.
    tail: std::collections::VecDeque<u8>,
    consecutive: usize,
    failed: bool,
}

fn span(addr: Address, n: usize) -> Span {
    Span {
        addr,
        raw: n as u32,
        start: 0,
        len: n as u32,
    }
}

impl Write<'_> {
    pub fn literal(&mut self, plain: &[u8], wire: &[u8], prefix: &[u8]) {
        self.append_pieces(plain, Some(wire), prefix);
    }

    // Materialized COPY ranges and synthetic writes have no relay frame.
    pub(crate) fn append(&mut self, bytes: &[u8]) {
        self.append_pieces(bytes, None, &[]);
    }

    fn append_pieces(&mut self, mut bytes: &[u8], mut wire: Option<&[u8]>, prefix: &[u8]) {
        use crate::dedup::{LIT_RAW, LIT_ZSTD, MAX_LITERAL};
        let separate = self.v.base != Base::None || wire.is_none();
        let limit = self.v.size.min(WINDOW);
        while !bytes.is_empty() && !self.failed {
            let n = bytes.len().min(WINDOW - self.lit.raw).min(MAX_LITERAL);
            let mut s = span(Address::default(), n);
            s.start = self.lit.raw as u32;
            s.raw = 0; // resolved together with every other slice of this record
            self.push(s);
            let plain = &bytes[..n];
            // A split frame needs new payloads on both sides. After COPY
            // or a cut, wait for the full wire prefix to be local again.
            let packed = match wire {
                Some([LIT_RAW, ..]) => Some(&[][..]),
                Some([LIT_ZSTD, frame @ ..])
                    if n == bytes.len() && prefix.len() <= self.consecutive =>
                {
                    Some(frame)
                }
                _ => None,
            };
            let dict = if separate {
                self.tail.make_contiguous()
            } else {
                &prefix[prefix.len().saturating_sub(self.lit.raw)..]
            };
            if self.lit.raw + n > limit || self.lit.push(limit, plain, dict, packed).is_err() {
                self.failed = true;
                return;
            }
            if separate {
                self.tail
                    .drain(..(self.tail.len() + n).saturating_sub(LIT_PREFIX));
                self.tail.extend(plain);
            }
            self.consecutive += n;
            bytes = &bytes[n..];
            wire = wire.filter(|data| data.first() == Some(&LIT_RAW));
            if self.lit.raw == WINDOW {
                self.failed |= self.flush().is_err();
            }
        }
    }

    fn push(&mut self, s: Span) {
        if let Some(last) = self.v.spans.last_mut()
            && last.addr == s.addr
            && last.start + last.len == s.start
        {
            last.len += s.len;
        } else if self.v.spans.len() == MAX_SPANS {
            self.failed = true;
        } else {
            self.v.spans.push(s);
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.lit.raw == 0 {
            return Ok(());
        }
        self.lit.finish();
        let addr = {
            let mut log = self.store.log.lock().unwrap();
            let time = log.now();
            log.append(&self.lit.bytes, time)?
        };
        for s in &mut self.v.spans {
            if s.raw == 0 {
                s.addr = addr;
                s.raw = self.lit.raw as u32;
            }
        }
        self.lit.clear();
        self.tail.clear();
        self.consecutive = 0;
        Ok(())
    }

    pub fn copy(
        &mut self,
        at: u32,
        len: u32,
        mut emit: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut reader = self
            .base
            .take()
            .ok_or_else(|| invalid("COPY without a base"))?;
        reader.range(self.store, at, len, |s, b| {
            emit(b)?;
            // Leave enough entries to finish even a maximum-size body
            // in 1 MiB frames after a long series of tiny COPY ranges.
            if self.v.spans.len() >= MAX_SPANS - MAX_BODY / WINDOW - 1 {
                self.append(b);
            } else {
                self.push(s);
                self.consecutive = 0;
            }
            Ok(())
        })?;
        self.base = Some(reader);
        Ok(())
    }

    pub fn commit(self) -> Bytes {
        let store = self.store;
        match self.publish() {
            Ok(name) => {
                store.published.fetch_add(1, Relaxed);
                name
            }
            Err(e) => {
                let kind = store.error(Op::Publish, &e);
                narrows_log!(Error, "store publication failed kind={kind}");
                Bytes::new()
            }
        }
    }

    fn publish(mut self) -> io::Result<Bytes> {
        ensure(!self.failed, "cannot publish failed write")?;
        let reread = self
            .base
            .take()
            .is_some_and(|r| r.cache.read > self.v.size * 2);
        self.flush()?;
        drop(self.lit);
        drop(self.tail);
        let mut layout = Cache::default();
        for &s in &self.v.spans {
            layout.visit(s);
        }
        let mut log = self.store.writer();
        ensure(log.index.room(&self.v), "catalog capacity exceeded")?;
        // Retirement fences publication even for an upload that obtained
        // its COPY ranges or flushed literals before the move began.
        ensure(
            self.v.spans.iter().all(|s| s.addr.valid(&log.ends)),
            "stale span at publication",
        )?;
        if layout.seeks > 32
            || reread
            || self
                .v
                .spans
                .iter()
                .any(|s| log.retiring.contains(&s.addr.file))
        {
            // Serialize the entire rewrite so that no other append can
            // split it. Never copy a byte outside the referenced ranges.
            self.v.spans = compact(&mut log, self.v.spans, None)?;
        }
        self.v.time = log.now();
        let addr = log.append(&self.v.encode()?, self.v.time)?;
        let name = self.v.key.1;
        log.index.publish(addr, self.v);
        Ok(Bytes::copy_from_slice(&name))
    }
}

fn compact(log: &mut Log, spans: Vec<Span>, group: Option<u64>) -> io::Result<Vec<Span>> {
    let mut cache = Cache::default();
    let mut out = Vec::new();
    let mut buf = Vec::with_capacity(WINDOW);
    let mut flush = |log: &mut Log, buf: &mut Vec<u8>| -> io::Result<()> {
        let bytes = frame(DATA, buf)?;
        let time = log.now();
        let addr = log.write_frame(&bytes, time, group)?;
        out.push(span(addr, buf.len()));
        buf.clear();
        Ok(())
    };
    for s in spans {
        let mut bytes = cache.get(s, || log.file(s.addr))?;
        while !bytes.is_empty() {
            let n = bytes.len().min(WINDOW - buf.len());
            buf.extend_from_slice(&bytes[..n]);
            bytes = &bytes[n..];
            if buf.len() == WINDOW {
                flush(log, &mut buf)?;
            }
        }
    }
    if !buf.is_empty() {
        flush(log, &mut buf)?;
    }
    Ok(out)
}

#[cfg(test)]
use crate::test_support::Temp;
#[cfg(test)]
impl Default for Store {
    fn default() -> Self {
        let dir = Temp::create();
        let mut store = Self::open(&dir.0).unwrap();
        store._scratch = Some(dir);
        store
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) fn fail_writes(store: &Store) {
    store.log.lock().unwrap().disable_writes_for_test();
}

#[cfg(test)]
pub(crate) fn corrupt(store: &Store, tenant: i64, name: Name) {
    use std::os::unix::fs::FileExt;
    let v = store.access((tenant, name)).unwrap().unwrap();
    let addr = v.spans.last().unwrap().addr;
    let file = store.log.lock().unwrap().file(addr).unwrap();
    let at = addr.end() - 1;
    let mut byte = [0];
    file.read_exact_at(&mut byte, at).unwrap();
    byte[0] ^= 1;
    file.write_all_at(&byte, at).unwrap();
}

#[cfg(test)]
impl Store {
    pub(crate) fn test_sequence(&self) -> u64 {
        *self.sequence.lock().unwrap()
    }
}
