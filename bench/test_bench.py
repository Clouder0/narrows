"""Small counter-examples for the accounting boundaries."""

import json
import struct
import tempfile
import unittest
from itertools import islice
from pathlib import Path

import machine
import run
import wire
from corpus import TOKENS, Case, session


class BenchTests(unittest.TestCase):
    def test_growth_and_seed(self):
        for shape in ("cc", "image", "codex", "chat"):
            first, second = islice(session(7, 0, shape), 2)
            self.assertEqual(first, next(session(7, 0, shape)))
            self.assertNotEqual(first.body, next(session(8, 0, shape)).body)
            self.assertGreater(len(second.body), len(first.body))
            self.assertIn(b"read", second.body)
            self.assertIn(b"tool_result" if shape in {"cc", "image"} else b"call", second.body)
            self.assertEqual(shape == "image", b"base64" in second.body)
            self.assertNotEqual(first.bursts, second.bursts)

    def test_protocols_share_deltas(self):
        streams = []
        for shape in ("cc", "codex", "chat"):
            case = next(session(7, 0, shape, matched=True))
            text = []
            for line in b"".join(case.bursts).splitlines():
                if not line.startswith(b"data: {"):
                    continue
                obj = json.loads(line[6:])
                if shape == "cc" and obj["type"] == "content_block_delta":
                    text.append(obj["delta"]["text"])
                if shape == "codex" and obj["type"] == "response.output_text.delta":
                    text.append(obj["delta"])
                if shape == "chat":
                    delta = obj["choices"][0]["delta"]
                    if "content" in delta:
                        text.append(delta["content"])
            self.assertEqual(len(text), TOKENS)
            streams.append(text)
        self.assertEqual(streams[0], streams[1])
        self.assertEqual(streams[1], streams[2])

    def test_paired_not_subtracted_percentiles(self):
        samples = [[(0, 0.1, 0.15, 0.15), (1, 0.06, 0.1, 1.1)]]
        direct = [[(2, 0.09, 0.1, 2.1), (3, 0.01, 0.02, 3.02)]]
        actual = run.timing(samples, direct, {}, [{"hits": 1}], 1000)
        self.assertEqual(actual["first_added_ms"], [10.0, 50.0])
        self.assertEqual(actual["end_added_ms"], [50.0, 80.0])

    def test_journal(self):
        def record(tag):
            return struct.pack("<I4sII", 0, tag, 1, 1) + b"x"

        machine.SCRATCH.mkdir(exist_ok=True, mode=0o700)
        with tempfile.TemporaryDirectory(dir=machine.SCRATCH) as tmp:
            root = Path(tmp)
            path = root / "0001.log"
            path.write_bytes(record(b"NR1D") + record(b"NR1V") + record(b"NR1T") + bytes(4096))
            self.assertEqual(machine.journal(root, 1), (34, 17))
            with self.assertRaises(ValueError):
                machine.journal(root, 2)

    def test_interleaved_data(self):
        def data(sid, block):
            return len(block).to_bytes(3) + struct.pack(">BBI", 0, 0, sid) + block

        body = data(1, b"ab") + data(3, b"xy") + data(1, b"cd")
        self.assertEqual(list(wire.h2(body, False)), [b"abcd", b"xy"])
        with self.assertRaises(ValueError):
            wire.h2(body[:-1], False)

    def test_miss_followed_by_full_resend(self):
        def frame(tag, sid, data=b""):
            return bytes([tag, sid, len(data)]) + data

        def h2(block):
            return len(block).to_bytes(3) + struct.pack(">BBI", 0, 0, 1) + block

        case = Case("x", "s", "/", b"x", (b"data: ok\n\n",))
        digest = b"a" * 32
        prefix = bytes(17) + b"\x01t\x04POST\x01/\x01" + digest
        suffix = b"\x07x-bench\x01x"
        upload = (
            frame(wire.OPEN, 1, prefix + b"\x02" + bytes(32) + suffix)
            + frame(wire.BODY, 1, b"\x01" + bytes(8))
            + frame(wire.END, 1)
            + frame(wire.OPEN, 2, prefix + b"\0" + suffix)
            + frame(wire.BODY, 2, b"\0x")
            + frame(wire.END, 2)
        )
        up = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + h2(upload)
        reply = (
            frame(wire.GRANT, 2, bytes(4))
            + frame(wire.MISS, 1)
            + frame(wire.READY, 2)
            + frame(wire.STORED, 2, digest)
            + frame(wire.HEADERS, 2)
            + frame(wire.EVENT, 2, b"\0\0" + case.bursts[0])
            + frame(wire.CLOSE, 2, b"\0")
        )

        hello = frame(wire.HELLO, 0, wire.FORMAT + bytes(17))

        def counters(payload):
            down = h2(hello + wire.zstd.compress(payload))
            return wire.measure([(up, down)], 0, {"x": case}, False)[0]

        counts = counters(reply)
        self.assertEqual(counts["up_bytes"], len(upload))
        self.assertEqual(counts["hits"], 0)
        self.assertEqual(counts["miss"], 1)
        self.assertEqual(counts["full_resends"], 1)
        with self.assertRaises(ValueError):
            counters(reply.replace(digest, b"b" * 32))

    def test_wrong_response(self):
        with self.assertRaises(ValueError):
            wire.verify_events([(wire.DELTAS, b"other")], b'data: "right"\n\n')
        with self.assertRaises(ValueError):
            wire.verify_events([], b'data: "right"\n\n')

    def test_delta_columns(self):
        # Two streams separated by a multi-byte id gap.
        self.assertEqual(
            list(wire.unpack(b"\x01\x80\x01\x01\x02abc", 2)), [(1, b"a"), (129, b"bc")]
        )
        with self.assertRaises(ValueError):
            list(wire.unpack(b"\x01\x02x", 1))
        batch = wire.packed(129, [(wire.DELTAS, b"a"), (wire.DELTAS, b"bc")])
        self.assertEqual(batch, b"\x0f\x02\x08\x81\x01\x00\x01\x02abc")


if __name__ == "__main__":
    unittest.main()
