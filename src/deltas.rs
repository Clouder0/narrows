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
                    let n = number(&mut bytes)?.ok_or_else(invalid)?;
                    let next = self.seq.slot(f.1);
                    let expected = std::mem::replace(next, n.checked_add(1).ok_or_else(invalid)?);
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
                    let n = number(&mut &frame.2[..])?.ok_or_else(invalid)?;
                    *self.seq.slot(frame.1) = n.checked_add(1).ok_or_else(invalid)?;
                    return Ok(Some((frame, size)));
                }
                _ => return Ok(Some((frame, size))),
            }
        }
        let (id, overhead) = self.ids[self.at];
        let len = self.data[self.at] as usize;
        let end = self.offset + len;
        let next = self.seq.slot(id);
        ensure(*next < u64::MAX)?;
        let payload = record(next, DELTA, &self.data[self.offset..end]);
        self.offset = end;
        self.at += 1;
        Ok(Some((Frame(EVENT, id, payload), overhead + len)))
    }

    fn open(&mut self, Frame(_, count, payload): Frame, size: usize) -> io::Result<()> {
        ensure(count > 0 && count <= (MAX_FRAME / 2) as u64)?;
        let mut bytes = &payload[..];
        let mut id = 0u64;
        self.ids.clear();
        for _ in 0..count {
            let before = bytes.len();
            let gap = number(&mut bytes)?.ok_or_else(invalid)?;
            id = id.checked_add(gap).ok_or_else(invalid)?;
            ensure(id != 0)?;
            // One gap and one length per record. Charge the shared
            // frame header to the first record exactly once.
            let header = if self.ids.is_empty() {
                size - payload.len()
            } else {
                0
            };
            self.ids.push((id, header + before - bytes.len() + 1));
        }
        let lengths = bytes.get(..self.ids.len()).ok_or_else(invalid)?;
        ensure(lengths.iter().map(|&v| v as usize).sum::<usize>() == bytes.len() - lengths.len())?;
        self.data = payload.slice(payload.len() - bytes.len()..);
        self.at = 0;
        self.offset = self.ids.len();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn delta(id: u64, mut seq: u64, value: &[u8]) -> Frame {
        Frame(EVENT, id, record(&mut seq, DELTA, value))
    }

    #[test]
    fn v7_slot_vectors() {
        // Flush each record separately to preserve order. 8193 advances
        // slot 1, forcing the next 1 to be explicit. 4097 must not alias.
        let wire = [
            15, 1, 3, 1, 1, b'a', // DELTAS, stream 1
            15, 1, 4, 0x81, 0x40, 1, b'b', // DELTAS, stream 8193
            10, 1, 3, 1, 2, b'c', // EVENT, explicit sequence 1
            15, 1, 4, 0x81, 0x20, 1, b'd', // DELTAS, stream 4097
        ];
        let mut frames = Frames::default();
        frames.push(&wire);
        let mut pack = Pack::default();
        let mut unpack = Unpack::default();
        let mut bytes = vec![];
        for (id, seq, value) in [(1, 0, b'a'), (8193, 1, b'b'), (1, 1, b'c'), (4097, 0, b'd')] {
            pack.write(&mut [delta(id, seq, &[value])], &mut bytes)
                .unwrap();
            let (Frame(tag, stream, data), _) = unpack.next(&mut frames).unwrap().unwrap();
            assert_eq!((tag, stream), (10, id));
            assert_eq!(data.as_ref(), [seq as u8, 2, value]);
        }
        assert_eq!(bytes, wire);
        assert!(unpack.next(&mut frames).unwrap().is_none());
    }

    #[test]
    fn fragmented_batches_keep_stream_order_collisions_gaps_and_controls() {
        let mut pack = Pack::default();
        let mut unpack = Unpack::default();
        let mut frames = Frames::default();
        let mut expected = BTreeMap::<_, Vec<_>>::new();
        let mut actual = BTreeMap::<_, Vec<_>>::new();
        let alias = 8193;
        for mut batch in [
            vec![
                delta(13, 0, b"hi"),
                delta(1, 0, b""),
                delta(13, 1, b"x"),
                delta(1, 1, b"y"),
            ],
            vec![
                delta(1, 2, b"next"),
                delta(alias, 0, b"collision"),
                delta(13, 9, b"gap"),
            ],
            vec![
                delta(1, 3, &[1; 128]),
                delta(alias, 1, b"more"),
                delta(13, 10, b"end"),
                Frame::control(CLOSE, 13, &[OK]),
                delta(1, 4, b"tool"),
            ],
            vec![
                delta(u64::MAX, 0, b"large id"),
                delta(1, 5, &[0; 127]),
                delta(alias, 2, b""),
            ],
        ] {
            for f in &batch {
                expected.entry(f.1).or_default().push(f.bytes());
            }
            let mut wire = vec![];
            pack.write(&mut batch, &mut wire).unwrap();
            if actual.is_empty() {
                assert_eq!(wire[0], DELTAS);
                assert!(wire.len() < expected.values().flatten().map(Bytes::len).sum());
            }
            let size = wire.len();
            let mut counted = 0;
            for b in wire {
                frames.push(&[b]);
                while let Some((f, n)) = unpack.next(&mut frames).unwrap() {
                    counted += n;
                    actual.entry(f.1).or_default().push(f.bytes());
                }
            }
            assert_eq!(counted, size);
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn charge_actual_varints_and_shared_header_once() {
        let mut frames = Frames::default();
        // Non-minimal ID varint on CLOSE. DELTAS has two records:
        // IDs 1 and 129, value lengths 1 and 2, common header of 3.
        let wire = [
            CLOSE, 129, 0, 1, OK, DELTAS, 2, 8, 1, 128, 1, 1, 2, 10, 11, 12,
        ];
        frames.push(&wire);
        let mut unpack = Unpack::default();
        for (id, expected) in [(1, 5), (1, 6), (129, 5)] {
            let (f, n) = unpack.next(&mut frames).unwrap().unwrap();
            assert_eq!((f.1, n), (id, expected));
        }
        assert!(unpack.next(&mut frames).unwrap().is_none());
    }

    #[test]
    fn reject_invalid_columns_before_emitting_any_delta() {
        let mut overflow = vec![];
        varint(u64::MAX, &mut overflow);
        overflow.extend_from_slice(&[1, 0, 0]);
        for (n, data) in [
            (0, vec![]),
            (u64::MAX, vec![1, 0]),
            (1, vec![0, 0]),
            (2, vec![1, 128]),
            (1, vec![1]),
            (2, vec![1, 1, 0, 1]),
            (1, vec![1, 0, 1]),
            (2, overflow),
        ] {
            let mut frames = Frames::default();
            frames.push(&Frame(DELTAS, n, data.into()).bytes());
            assert!(Unpack::default().next(&mut frames).is_err());
        }
    }
}
