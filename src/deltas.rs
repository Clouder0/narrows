//! Pack the repeated SSE delta case only on the two ordered downlinks.
//! The worker, tunnel router and relay still see ordinary numbered EVENTs.
//! A run has three columns: stream gaps, value lengths, raw string interiors.
//! Their different distributions compress poorly when interleaved.
use crate::{
    ensure, invalid,
    ir::{DELTA, record},
    wire::*,
};
use bytes::Bytes;
use std::io;

// One bounded predictor per connection. An alias, a gap or a restart
// simply sends an explicit sequence. Peers update in exactly wire order.
struct Sequences(Vec<u64>);
impl Default for Sequences {
    fn default() -> Self {
        Self(vec![0; SEQUENCE_SLOTS])
    }
}
impl Sequences {
    fn slot(&mut self, id: u64) -> &mut u64 {
        &mut self.0[id as usize % SEQUENCE_SLOTS]
    }
}

#[derive(Default)]
pub struct Pack {
    seq: Sequences,
    ids: Vec<u8>,
    lengths: Vec<u8>,
    values: Vec<u8>,
    previous: u64,
}

impl Pack {
    pub fn write(&mut self, frames: &mut [Frame], out: &mut Vec<u8>) -> io::Result<()> {
        for run in frames.chunk_by_mut(|a, b| a.0 == EVENT && b.0 == EVENT) {
            // Stable within a stream. Never move across a control frame.
            run.sort_by_key(|f| f.1);
            for f in run {
                if f.0 == EVENT {
                    let mut bytes = &f.2[..];
                    let n = number(&mut bytes, "invalid EVENT sequence")?;
                    let next = self.seq.slot(f.1);
                    let expected = std::mem::replace(
                        next,
                        n.checked_add(1)
                            .ok_or_else(|| invalid("EVENT sequence overflow"))?,
                    );
                    if let Some(value) = bytes.strip_prefix(&[DELTA])
                        && n == expected
                        && value.len() < 128
                    {
                        varint(f.1 - self.previous, &mut self.ids);
                        self.previous = f.1;
                        self.lengths.push(value.len() as u8);
                        self.values.extend_from_slice(value);
                        continue;
                    }
                }
                self.flush(out);
                f.write(out);
            }
            self.flush(out);
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) {
        if self.lengths.is_empty() {
            return;
        }
        out.push(DELTAS);
        varint(self.lengths.len() as u64, out);
        varint(
            (self.ids.len() + self.lengths.len() + self.values.len()) as u64,
            out,
        );
        out.extend_from_slice(&self.ids);
        out.extend_from_slice(&self.lengths);
        out.extend_from_slice(&self.values);
        self.ids.clear();
        self.lengths.clear();
        self.values.clear();
        self.previous = 0;
    }
}

#[derive(Default)]
pub struct Unpack {
    seq: Sequences,
    ids: Vec<(u64, usize)>,
    data: Bytes,
    at: usize,
    offset: usize,
}

impl Unpack {
    pub fn next(&mut self, frames: &mut Frames) -> io::Result<Option<(Frame, usize)>> {
        if self.at == self.ids.len() {
            let Some((frame, size)) = frames.next_sized()? else {
                return Ok(None);
            };
            match frame.0 {
                DELTAS => self.open(frame, size)?,
                EVENT => {
                    let n = number(&mut &frame.2[..], "invalid EVENT sequence")?;
                    *self.seq.slot(frame.1) = n
                        .checked_add(1)
                        .ok_or_else(|| invalid("EVENT sequence overflow"))?;
                    return Ok(Some((frame, size)));
                }
                _ => return Ok(Some((frame, size))),
            }
        }
        let (id, overhead) = self.ids[self.at];
        let len = self.data[self.at] as usize;
        let end = self.offset + len;
        let next = self.seq.slot(id);
        ensure(*next < u64::MAX, "DELTAS sequence overflow")?;
        let payload = record(next, DELTA, &self.data[self.offset..end]);
        self.offset = end;
        self.at += 1;
        Ok(Some((Frame(EVENT, id, payload), overhead + len)))
    }

    fn open(&mut self, Frame(_, count, payload): Frame, size: usize) -> io::Result<()> {
        ensure(
            count > 0 && count <= (MAX_FRAME / 2) as u64,
            "invalid DELTAS count",
        )?;
        let mut bytes = &payload[..];
        let mut id = 0u64;
        self.ids.clear();
        for _ in 0..count {
            let before = bytes.len();
            let gap = number(&mut bytes, "invalid DELTAS stream gap")?;
            id = id
                .checked_add(gap)
                .ok_or_else(|| invalid("DELTAS stream id overflow"))?;
            ensure(id != 0, "zero DELTAS stream id")?;
            // One gap and one length per record. Charge the shared
            // frame header to the first record exactly once.
            let header = if self.ids.is_empty() {
                size - payload.len()
            } else {
                0
            };
            self.ids.push((id, header + before - bytes.len() + 1));
        }
        let lengths = bytes
            .get(..self.ids.len())
            .ok_or_else(|| invalid("truncated DELTAS lengths"))?;
        ensure(
            lengths.iter().map(|&v| v as usize).sum::<usize>() == bytes.len() - lengths.len(),
            "DELTAS lengths disagree with payload",
        )?;
        self.data = payload.slice(payload.len() - bytes.len()..);
        self.at = 0;
        self.offset = self.ids.len();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
