//! Verify each range against the scan before it can supply a literal or
//! COPY prefix. Window boundaries never split wire frames.
use super::*;
use crate::relay::Source;

// Keep a full prefix digest at each 64 KiB checkpoint, including the
// final partial window. OPEN still carries only its usual short points.
pub const WINDOW: usize = POINT_INTERVAL;
const CARRY: usize = LIT_PREFIX + MAX_BODY_FRAME;

pub fn check_bytes(size: usize) -> usize {
    size.div_ceil(WINDOW) * size_of::<Name>()
}

// The same handle (including the caller's credit) survives retries and
// blocking jobs. In-memory sources borrow their original scatter table.
pub struct Backing {
    pub body: Arc<dyn Source>,
    pub checks: Box<[Name]>,
    pub guard: Arc<dyn Send + Sync>,
}

impl Backing {
    pub fn slices(&self) -> usize {
        self.body.slices().map_or(1, <[Bytes]>::len)
    }

    pub fn scratch(&self, size: usize) -> usize {
        if self.checks.is_empty() {
            0
        } else {
            size.min(WINDOW + CARRY)
        }
    }
}

// Do not propagate a source error's text (it may include request data).
#[derive(Debug)]
pub struct ReadError;
impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("request source failed or changed")
    }
}
impl std::error::Error for ReadError {}

fn read(body: &dyn Source, offset: usize, dst: &mut [u8]) -> io::Result<()> {
    if matches!(body.read_at(offset as u64, dst), Ok(n) if n == dst.len()) {
        Ok(())
    } else {
        Err(io::Error::other(ReadError))
    }
}

pub fn scan_source(
    body: &dyn Source,
    size: usize,
) -> io::Result<(Name, Points, Parts, Box<[Name]>)> {
    if size == 0 {
        return Ok((
            *blake3::hash(b"").as_bytes(),
            Points::default(),
            Parts::default(),
            Box::default(),
        ));
    }
    if let Some(chunks) = body.slices() {
        let (hash, points, parts) = scan(chunks)?;
        return Ok((hash, points, parts, Box::default()));
    }
    let mut digest = Digest::default();
    let mut parts = StreamingParts::default();
    let mut checks = Vec::with_capacity(size.div_ceil(WINDOW));
    let mut buf = vec![0; size.min(WINDOW)];
    for offset in (0..size).step_by(WINDOW) {
        let data = &mut buf[..WINDOW.min(size - offset)];
        read(body, offset, data)?;
        parts.update(data);
        digest.update(data)?;
        checks.push(*digest.hash.finalize().as_bytes());
    }
    Ok((
        *checks.last().unwrap(),
        digest.points.into(),
        parts.finish().into(),
        checks.into_boxed_slice(),
    ))
}

pub(super) struct Window {
    data: Vec<u8>,
    hash: blake3::Hasher,
    size: usize,
}

impl Window {
    pub fn new(source: &Backing, size: usize) -> Self {
        Self {
            data: Vec::with_capacity(source.scratch(size)),
            hash: blake3::Hasher::new(),
            size,
        }
    }

    // Advance in output order, even over a COPY (its offset addresses
    // the base, not this body). Retain room for one straddling literal
    // and the dictionary immediately preceding it.
    pub fn through(&mut self, source: &Backing, end: usize) -> io::Result<()> {
        while (self.hash.count() as usize) < end {
            let offset = self.hash.count() as usize;
            let keep = offset.min(CARRY);
            let start = self.data.len() - keep;
            self.data.copy_within(start.., 0);
            self.data.resize(keep + WINDOW.min(self.size - offset), 0);
            let dst = &mut self.data[keep..];
            read(&*source.body, offset, dst)?;
            self.hash.update(dst);
            if *self.hash.finalize().as_bytes() != source.checks[offset / WINDOW] {
                return Err(io::Error::other(ReadError));
            }
        }
        Ok(())
    }

    pub fn literal(&self, offset: usize, len: usize) -> (&[u8], &[u8]) {
        let at = offset + self.data.len() - self.hash.count() as usize;
        (
            &self.data[at.saturating_sub(LIT_PREFIX)..at],
            &self.data[at..at + len],
        )
    }
}
