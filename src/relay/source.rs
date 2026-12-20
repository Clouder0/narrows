//! Positional request bodies. The embedding application owns their storage.
use bytes::Bytes;
use std::{any::Any, io};

/// An immutable request body, readable repeatedly from any offset. The
/// relay can make multiple passes, including a fresh pass on a MISS.
/// The blanket `Any` bound (all 'static types) lets the relay borrow
/// `Bytes` and `Vec<Bytes>` directly, preserving their literal boundaries.
#[allow(clippy::len_without_is_empty)]
pub trait Source: Send + Sync + Any {
    /// Stable length in bytes. Must be cheap and nonblocking.
    fn len(&self) -> u64;

    /// Copy bytes starting at `offset`. May block. The relay calls this on a
    /// blocking worker with a range inside `len()`. Fill the entire buffer
    /// or fail the attempt (a short read also fails). For offsets at or
    /// beyond EOF, return zero. Reads can overlap after cancellation.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;
}

impl Source for Bytes {
    fn len(&self) -> u64 {
        self.len() as u64
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let at = offset.min(self.len() as u64) as usize;
        let n = buf.len().min(self.len() - at);
        buf[..n].copy_from_slice(&self[at..at + n]);
        Ok(n)
    }
}

impl Source for Vec<Bytes> {
    fn len(&self) -> u64 {
        self.iter()
            .fold(0, |sum, b| sum.saturating_add(b.len() as u64))
    }

    fn read_at(&self, mut offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let mut used = 0;
        for chunk in self {
            if offset >= chunk.len() as u64 {
                offset -= chunk.len() as u64;
                continue;
            }
            used += chunk.read_at(offset, &mut buf[used..])?;
            if used == buf.len() {
                break;
            }
            offset = 0;
        }
        Ok(used)
    }
}

impl dyn Source {
    pub(crate) fn slices(&self) -> Option<&[Bytes]> {
        let source = self as &dyn Any;
        source
            .downcast_ref::<Bytes>()
            .map(std::slice::from_ref)
            .or_else(|| source.downcast_ref::<Vec<Bytes>>().map(Vec::as_slice))
    }
}
