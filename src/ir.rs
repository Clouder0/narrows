//! Lossless wire representation of SSE deltas. The opening
//! event defines its part (index, type, tool id etc.) by its exact envelope.
//! A Delta carries just the JSON string interior. All other events, including
//! new upstream extensions, are literals. Never round-trip via a JSON Value.
use crate::{
    ensure, invalid,
    wire::{MAX_RECORD, number, varint},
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

pub(crate) fn record(seq: &mut u64, tag: u8, value: &[u8]) -> Bytes {
    let mut buf = Vec::with_capacity(4 + value.len());
    varint(*seq, &mut buf);
    *seq += 1;
    buf.push(tag);
    buf.extend_from_slice(value);
    buf.into()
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
}

impl Encoder {
    fn encode(&mut self) -> Bytes {
        if let Some(part) = &mut self.part
            && let Some(value) = part.delta(&self.pending)
        {
            return record(&mut self.seq, DELTA, value);
        }
        if let Some(part) = Part::parse(&self.pending) {
            self.part = Some(part);
            record(&mut self.seq, START, &self.pending)
        } else {
            record(&mut self.seq, RAW, &self.pending)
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
        if !sse {
            while input.len() > MAX_RECORD {
                let (chunk, rest) = input.split_at(MAX_RECORD);
                out.push(record(&mut self.seq, RAW, chunk));
                input = rest;
            }
            out.push(record(&mut self.seq, RAW, input));
            return;
        }
        // SGLang normally sends one data line per HTTP chunk. Only skip
        // buffering when the entire envelope matches, including the blank
        // line. A chunk can also contain multiple events, or just a tail.
        if self.pending.is_empty()
            && input.len() <= MAX_RECORD
            && let Some(line) = input.strip_suffix(b"\n\n")
            && line.starts_with(b"data: ")
            && memchr2(b'\n', b'\r', line).is_none()
            && let Some(value) = self.part.as_mut().and_then(|p| p.delta(input))
        {
            out.push(record(&mut self.seq, DELTA, value));
            return;
        }
        while !input.is_empty() {
            let limit = input.len().min(MAX_RECORD - self.pending.len());
            let n = memchr2(b'\n', b'\r', &input[..limit]).map_or(limit, |i| i + 1);
            self.pending.extend_from_slice(&input[..n]);
            input = &input[n..];
            if self.pending.ends_with(b"\n\n")
                || self.pending.ends_with(b"\r\n\r\n")
                || self.pending.ends_with(b"\r\r")
            {
                out.push(self.encode());
                self.pending.clear();
            } else if self.pending.len() == MAX_RECORD {
                self.flush(out);
            }
        }
    }

    /// Emit any pending SSE bytes as a literal, even for a truncated event.
    pub fn flush(&mut self, out: &mut Vec<Bytes>) {
        if !self.pending.is_empty() {
            out.push(record(&mut self.seq, RAW, &self.pending));
            self.pending.clear();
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
    /// Append the bytes represented by one complete record to `out`.
    /// An expanded SSE event also includes the previously saved envelope.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidData`] for a sequence mismatch, payload
    /// over 16,384 bytes, invalid tag or missing/invalid template. Discard
    /// this decoder after an error.
    pub fn decode(&mut self, mut input: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        ensure(number(&mut input)? == Some(self.seq))?;
        self.seq += 1;
        ensure(input.len() <= MAX_RECORD + 1)?;
        let (&kind, event) = input.split_first().ok_or_else(invalid)?;
        match kind {
            RAW => out.extend_from_slice(event),
            START => {
                self.part = Some(Part::parse(event).ok_or_else(invalid)?);
                out.extend_from_slice(event);
            }
            DELTA => self.part.as_mut().ok_or_else(invalid)?.render(event, out),
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn roundtrip(input: &[u8], fragment: usize) -> usize {
        let mut encoder = Encoder::default();
        let mut decoder = Decoder::default();
        let mut records = vec![];
        let mut decoded = vec![];
        for chunk in input.chunks(fragment) {
            encoder.push(chunk, true, &mut records);
        }
        encoder.flush(&mut records);
        for record in &records {
            decoder.decode(record, &mut decoded).unwrap();
        }
        assert_eq!(decoded, input);
        records
            .iter()
            .filter(|r| {
                let mut input = &r[..];
                number(&mut input).unwrap();
                input[0] == DELTA
            })
            .count()
    }

    #[test]
    fn fragmented_and_cut_streams() {
        let mut responses = String::new();
        for seq in 0..259 {
            let kind = if seq < 172 {
                "reasoning_text"
            } else {
                "output_text"
            };
            responses.push_str(&format!(
                "data: {{\"sequence_number\":{seq},\"type\":\"response.{kind}.delta\",\"delta\":\"item {seq}\"}}\n\n"
            ));
        }
        for n in [1, 7, 31, 8192] {
            // One complete template per kind.
            assert_eq!(roundtrip(responses.as_bytes(), n), 257);
            roundtrip(&responses.as_bytes()[..responses.len() / 2], n);
        }
        roundtrip(&vec![0xff; MAX_RECORD * 4 + 1], 501);
        roundtrip(b"data: split\r\rdata: next\r\r", 1);
    }

    #[test]
    fn messages_change_template_per_block_and_delta_type() {
        for (kind, key) in [
            ("text_delta", "text"),
            ("thinking_delta", "thinking"),
            ("signature_delta", "signature"),
            ("input_json_delta", "partial_json"),
        ] {
            let mut input = String::new();
            for index in [0, 0, 1, 1] {
                let value =
                    serde_json::to_string(&format!("quote \" \\ ☃ {}", input.len())).unwrap();
                input.push_str(&format!("event: content_block_delta\r\ndata: {{\"type\": \"content_block_delta\", \"index\": {index}, \"delta\": {{\"type\": \"{kind}\", \"{key}\": {value}}}}}\r\n\r\n"));
            }
            assert_eq!(roundtrip(input.as_bytes(), 17), 2, "{kind}");
        }
    }

    #[test]
    fn responses_sequence_changes_width_skips_restarts_and_moves() {
        for kind in [
            "output_text",
            "reasoning_text",
            "reasoning_summary_text",
            "function_call_arguments",
        ] {
            let mut input = String::new();
            for seq in [9, 10, 11, 99, 100, 0, 1] {
                input.push_str(&format!("data: {{\"sequence_number\": {seq}, \"type\":\"response.{kind}.delta\",\"delta\":\"a\\\"{seq}\"}}\n\n"));
            }
            input.push_str(": ping\n\n");
            for seq in [2, 3] {
                input.push_str(&format!("data: {{\"type\":\"response.{kind}.delta\",\"delta\":\"b{seq}\",\"sequence_number\":{seq}}}\n\n"));
            }
            input.push_str(
                "event: response.failed\ndata: {\"type\":\"response.failed\",\"error\":{}}\n\n",
            );
            for fragment in [1, 79, MAX_RECORD] {
                assert_eq!(roundtrip(input.as_bytes(), fragment), 5, "{kind}");
            }
        }
    }

    #[test]
    fn responses_fast_path_does_not_advance_twice_for_coalesced_events() {
        let mut encoder = Encoder::default();
        let mut records = vec![];
        let event = |seq| {
            format!(
                "data: {{\"type\":\"response.output_text.delta\",\"delta\":\"{seq}\",\"sequence_number\":{seq}}}\n\n"
            )
        };
        let chunks = [event(8), event(9), event(10) + &event(11), event(12)];
        for chunk in &chunks {
            encoder.push(chunk.as_bytes(), true, &mut records);
        }
        let mut decoder = Decoder::default();
        let mut decoded = vec![];
        assert_eq!(records.len(), 5);
        for (i, record) in records.iter().enumerate() {
            if i != 0 {
                assert_eq!(record[1], DELTA);
                assert_eq!(&record[2..], (i + 8).to_string().as_bytes());
            }
            decoder.decode(record, &mut decoded).unwrap();
        }
        assert_eq!(decoded, chunks.concat().as_bytes());
    }

    #[test]
    fn fast_path_requires_exactly_one_complete_line() {
        let single = b"data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\n";
        let another = b"data: {\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n\n";
        let mut enc = Encoder::default();
        let mut records = vec![];
        enc.push(single, true, &mut records);
        enc.push(another, true, &mut records);
        assert_eq!(records[1].as_ref(), &[1, DELTA, b'b']);
        enc.push(&[single.as_slice(), another].concat(), true, &mut records);
        assert_eq!(records.len(), 4);
        assert_eq!(records[2].as_ref(), &[2, DELTA, b'a']);
        assert_eq!(records[3].as_ref(), &[3, DELTA, b'b']);
        let changed =
            b"data: {\"choices\":[{\"delta\":{\"content\":\"b\"},\"finish_reason\":\"stop\"}]}\n\n";
        enc.push(&changed[..7], true, &mut records);
        enc.push(&changed[7..], true, &mut records);
        assert_eq!(records[4][1], START);
        let mut decoded = vec![];
        let mut dec = Decoder::default();
        for r in records {
            dec.decode(&r, &mut decoded).unwrap()
        }
        assert_eq!(
            decoded,
            [single.as_slice(), another, single, another, changed].concat()
        );
    }

    proptest! {
        #[test]
        fn generated_deltas_and_extensions(values in prop::collection::vec(".*",2..12), n in 1..400usize, tail in prop::collection::vec(any::<u8>(),0..120)){
            for (head,end) in [
                (r#"data: {"choices":[{"index":1,"delta":{"content":""#,"\"}}]}\n\n"),
                (r#"data: {"choices":[{"delta":{"reasoning_content":""#,"\"}}\r\n\r\n"),
                (r#"data: {"choices":[{"delta":{"arguments":""#,"\"}}]}\n\n"),
            ] {
                let mut stream=vec![];
                for s in &values{
                    let quoted=serde_json::to_string(s).unwrap();
                    let v=&quoted[1..quoted.len()-1];
                    stream.extend_from_slice(format!("{head}{v}{end}").as_bytes());
                }
                stream.extend_from_slice(b"event: error\ndata: {\"odd\":true,\"usage\":null}\n\n: ping\n\n");
                stream.extend_from_slice(&tail);
                prop_assert!(roundtrip(&stream,n)>=values.len()-1);
            }
        }
    }
}
