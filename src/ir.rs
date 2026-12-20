//! Lossless wire representation of SSE deltas. The opening
//! event defines its part (index, type, tool id etc.) by its exact envelope.
//! A Delta carries just the JSON string interior. All other events, including
//! new upstream extensions, are literals. Never round-trip via a JSON Value.
use crate::{
    ensure, invalid,
    wire::{MAX_RECORD, number, varint, width},
};
use bytes::Bytes;
use memchr::{memchr2, memmem};
use std::io;

const RAW: u8 = 0;
const START: u8 = 1;
pub(crate) const DELTA: u8 = 2;

// A template is an exact prediction, not a JSON parser. Only a byte-for-byte
// match can omit the envelope, even for malformed events and vendor extensions.
struct Part {
    envelope: Vec<u8>,
    split: usize,
    sequence: Option<std::ops::Range<usize>>,
}

fn field<'a>(event: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    let after = &event[memmem::find(event, key)? + key.len()..];
    Some(
        after
            .trim_ascii_start()
            .strip_prefix(b":")?
            .trim_ascii_start(),
    )
}

fn sequence(bytes: &[u8]) -> Option<std::ops::Range<usize>> {
    let digits = field(bytes, br#""sequence_number""#)?;
    let n = digits.iter().take_while(|b| b.is_ascii_digit()).count();
    let start = bytes.len() - digits.len();
    (n > 0).then_some(start..start + n)
}

impl Part {
    fn parse(event: &[u8]) -> Option<Self> {
        let has = |key: &[u8]| memmem::find(event, key).is_some();
        let keys: &[&[u8]] = if has(br#""choices""#) {
            &[
                br#""content""#,
                br#""reasoning_content""#,
                br#""arguments""#,
            ]
        } else if has(br#""content_block_delta""#) {
            &[
                br#""text""#,
                br#""thinking""#,
                br#""partial_json""#,
                br#""signature""#,
            ]
        } else if has(br#""response.output_text.delta""#)
            || has(br#""response.function_call_arguments.delta""#)
            || has(br#""response.reasoning_text.delta""#)
            || has(br#""response.reasoning_summary_text.delta""#)
        {
            &[br#""delta""#]
        } else {
            return None;
        };
        let value = keys
            .iter()
            .find_map(|key| field(event, key)?.strip_prefix(b"\""))?;
        let start = event.len() - value.len();
        let mut end = start;
        loop {
            end += memchr2(b'"', b'\\', event.get(end..)?)?;
            if event[end] == b'"' {
                break;
            }
            end += 2;
        }
        let envelope = [&event[..start], &event[end..]].concat();
        let mut part = Self {
            sequence: sequence(&envelope),
            envelope,
            split: start,
        };
        part.advance();
        Some(part)
    }

    // Responses counts events. Messages index and Responses output_index
    // identify a block: keep those literal and start over when they change.
    // Advance only on START/DELTA, never on a failed match or a RAW record.
    fn advance(&mut self) {
        let Some(range) = &mut self.sequence else {
            return;
        };
        let bytes = &mut self.envelope;
        for digit in bytes[range.clone()].iter_mut().rev() {
            if *digit != b'9' {
                *digit += 1;
                return;
            }
            *digit = b'0';
        }
        bytes.insert(range.start, b'1');
        range.end += 1;
        if range.start < self.split {
            self.split += 1;
        }
    }

    fn delta<'a>(&mut self, event: &'a [u8]) -> Option<&'a [u8]> {
        let (prefix, suffix) = self.envelope.split_at(self.split);
        let value = event.strip_prefix(prefix)?.strip_suffix(suffix)?;
        self.advance();
        Some(value)
    }

    fn render(&mut self, value: &[u8], out: &mut Vec<u8>) {
        let (prefix, suffix) = self.envelope.split_at(self.split);
        out.extend_from_slice(prefix);
        out.extend_from_slice(value);
        out.extend_from_slice(suffix);
        self.advance();
    }
}

// The worker can reserve the exact frame charge before encoding, even
// when thousands of short events share one HTTP read.
pub(crate) struct Record<'a> {
    seq: u64,
    tag: u8,
    value: &'a [u8],
}

impl<'a> Record<'a> {
    fn new(next: &mut u64, tag: u8, value: &'a [u8]) -> Self {
        let seq = *next;
        *next += 1;
        Self { seq, tag, value }
    }
    pub fn len(&self) -> usize {
        width(self.seq) + 1 + self.value.len()
    }
    pub fn encode(self) -> Bytes {
        let mut buf = Vec::with_capacity(self.len());
        varint(self.seq, &mut buf);
        buf.push(self.tag);
        buf.extend_from_slice(self.value);
        buf.into()
    }
}

pub(crate) fn record(seq: &mut u64, tag: u8, value: &[u8]) -> Bytes {
    Record::new(seq, tag, value).encode()
}

/// Encodes one response into ordered, individually numbered records.
///
/// Start a new encoder for each response. Supply chunks of any size with
/// [`push`](Self::push), then call [`flush`](Self::flush) at end of input.
/// Decoding preserves every byte, including escapes, line endings, invalid
/// UTF-8 and unfinished events. Input chunk boundaries are not preserved.
#[derive(Default)]
pub struct Encoder {
    seq: u64,
    part: Option<Part>,
    pending: Vec<u8>,
    consumed: bool,
}

impl Encoder {
    fn clear_record(&mut self) {
        if self.consumed {
            self.pending.clear();
            self.consumed = false;
        }
    }

    /// Append records to `out`. Use the same `sse` mode for the whole response.
    /// SSE mode may buffer a partial event and compact matching envelopes.
    /// Other input is literal, including an empty non-SSE chunk.
    ///
    /// Each payload is at most 16,384 bytes, plus a tag and a sequence
    /// varint. One call can produce many records. For bounded memory, feed
    /// bounded chunks and drain `out` between calls.
    pub fn push(&mut self, mut input: &[u8], sse: bool, out: &mut Vec<Bytes>) {
        loop {
            if let Some(record) = self.next(&mut input, sse) {
                out.push(record.encode());
            }
            if input.is_empty() {
                break;
            }
        }
    }

    pub(crate) fn next<'a, 'b: 'a>(
        &'a mut self,
        input: &mut &'b [u8],
        sse: bool,
    ) -> Option<Record<'a>> {
        self.clear_record();
        if !sse {
            let (chunk, rest) = input.split_at(input.len().min(MAX_RECORD));
            *input = rest;
            return Some(Record::new(&mut self.seq, RAW, chunk));
        }
        // An upstream may send one data line per HTTP chunk. Only skip
        // buffering when the entire envelope matches, including the blank
        // line. A chunk can also contain multiple events, or just a tail.
        if self.pending.is_empty()
            && input.len() <= MAX_RECORD
            && let Some(line) = input.strip_suffix(b"\n\n")
            && line.starts_with(b"data: ")
            && memchr2(b'\n', b'\r', line).is_none()
            && let Some(value) = self.part.as_mut().and_then(|p| p.delta(input))
        {
            *input = &[];
            return Some(Record::new(&mut self.seq, DELTA, value));
        }
        while !input.is_empty() {
            let limit = input.len().min(MAX_RECORD - self.pending.len());
            let n = memchr2(b'\n', b'\r', &input[..limit]).map_or(limit, |i| i + 1);
            self.pending.extend_from_slice(&input[..n]);
            *input = &input[n..];
            if self.pending.ends_with(b"\n\n")
                || self.pending.ends_with(b"\r\n\r\n")
                || self.pending.ends_with(b"\r\r")
            {
                self.consumed = true;
                if let Some(part) = &mut self.part
                    && let Some(value) = part.delta(&self.pending)
                {
                    return Some(Record::new(&mut self.seq, DELTA, value));
                }
                let tag = if let Some(part) = Part::parse(&self.pending) {
                    self.part = Some(part);
                    START
                } else {
                    RAW
                };
                return Some(Record::new(&mut self.seq, tag, &self.pending));
            } else if self.pending.len() == MAX_RECORD {
                return self.tail();
            }
        }
        None
    }

    pub(crate) fn tail(&mut self) -> Option<Record<'_>> {
        self.clear_record();
        if self.pending.is_empty() {
            return None;
        }
        self.consumed = true;
        Some(Record::new(&mut self.seq, RAW, &self.pending))
    }

    /// Emit any pending SSE bytes as a literal, even for a truncated event.
    pub fn flush(&mut self, out: &mut Vec<Bytes>) {
        if let Some(record) = self.tail() {
            out.push(record.encode());
        }
    }
}

/// Decodes the records of one [`Encoder`], in order, starting at sequence zero.
#[derive(Default)]
pub struct Decoder {
    seq: u64,
    part: Option<Part>,
}
impl Decoder {
    // The relay reserves this envelope plus the incoming record before
    // rendering. A START replaces the envelope and only appends its input.
    pub(crate) fn envelope_len(&self) -> usize {
        self.part.as_ref().map_or(0, |part| part.envelope.len())
    }

    // A validated DELTAS run has consecutive sequence numbers.
    pub(crate) fn delta(&mut self, value: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        self.seq += 1;
        self.part
            .as_mut()
            .ok_or_else(|| invalid("EVENT delta without template"))?
            .render(value, out);
        Ok(())
    }

    /// Append the bytes represented by one complete record to `out`.
    /// An expanded SSE event also includes the previously saved envelope.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidData`] for a sequence mismatch, payload
    /// over 16,384 bytes, invalid tag or missing/invalid template. Discard
    /// this decoder after an error.
    pub fn decode(&mut self, mut input: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        ensure(
            number(&mut input, "invalid EVENT sequence")? == self.seq,
            "unexpected EVENT sequence",
        )?;
        ensure(input.len() <= MAX_RECORD + 1, "EVENT record too large")?;
        let (&kind, event) = input
            .split_first()
            .ok_or_else(|| invalid("missing EVENT record tag"))?;
        match kind {
            RAW => out.extend_from_slice(event),
            START => {
                self.part =
                    Some(Part::parse(event).ok_or_else(|| invalid("invalid EVENT template"))?);
                out.extend_from_slice(event);
            }
            DELTA => return self.delta(event, out),
            _ => return Err(invalid("unknown EVENT record tag")),
        }
        self.seq += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
