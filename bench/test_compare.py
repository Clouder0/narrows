"""Loopback correctness checks for both benchmark proxies. No timing thresholds."""

import asyncio
import os
import tempfile
import unittest
from compression import zstd
from contextlib import AsyncExitStack
from dataclasses import replace
from http.client import RemoteDisconnected
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import baseline
import compare
import compare_report
import machine
import run
from corpus import Case
from stack import Stack, manifest


class ComparisonTests(unittest.IsolatedAsyncioTestCase):
    def test_tx_before_loss_and_pairing_by_key(self):
        n = len(baseline.SHAPES) * compare_report.TURNS
        row = dict(
            calls_s={str(i): [0, 0.5, 1] for i in range(n)},
            cpu_ns=dict(
                driver=10 * n * 10**6,
                relay0=3 * n * 10**6,
                outer=2 * n * 10**6,
                inner=n * 10**6,
                worker=4 * n * 10**6,
                upstream=2 * n * 10**6,
            ),
            netlab=dict(
                wan=dict(
                    there=dict(tx_bytes=7 * n, sent_bytes=6 * n),
                    back=dict(tx_bytes=3 * n, sent_bytes=2 * n),
                )
            ),
            hits=93,
        )
        direct = dict(reversed(list(row["calls_s"].items())))
        direct["0"] = [0, 0.1, 0.5]
        row["calls_s"]["0"] = [0, 0.2, 0.7]
        values = compare_report.metrics(row, direct)
        self.assertEqual(values[:2], [7, 3])
        self.assertEqual(values[6:10], [15, 7, 5, 5])
        self.assertEqual(values[12:16], [0, 100, 0, 200])

    async def test_each_burst_can_be_decoded_before_the_next(self):
        reader = asyncio.StreamReader()
        reader.feed_data(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
        reader.feed_data(b"3\r\none\r\n3\r\ntwo\r\n0\r\n\r\n")
        reader.feed_eof()
        output = []
        writer = Mock(write=output.append, drain=AsyncMock())
        await baseline.sse(reader, writer, True)
        decoder = zstd.ZstdDecompressor()
        self.assertIn(b"Content-Encoding: zstd", output[0])
        for chunk, text in zip(output[:2], (b"one", b"two"), strict=True):
            block = chunk.split(b"\r\n\r\n")[-1].split(b"\r\n", 1)[1][:-2]
            self.assertEqual(decoder.decompress(block), text)
            self.assertFalse(decoder.eof)
        self.assertEqual(decoder.decompress(output[2].split(b"\r\n", 1)[1][:-2]), b"")
        self.assertTrue(decoder.eof)

    async def test_body_and_sse_mismatch_abort(self):
        # The same entry points as a measurement, with both ends on loopback.
        lab = SimpleNamespace(addr=lambda *_: machine.HOST, command=lambda _, cmd: cmd)
        cpu = [min(os.sched_getaffinity(0))]
        cores = dict(upstream=cpu, inner=cpu, relay0=cpu)
        cases = [
            Case(str(i), "session", "/", b"hello world" * 100 + bytes([i]), (b"data: ok\n\n",))
            for i in range(4)
        ]
        for arm in ("direct", "zstd", "dictionary"):
            with self.subTest(arm=arm), tempfile.TemporaryDirectory(dir=machine.SCRATCH) as tmp:
                root = Path(tmp)
                stack = Stack(root, cores, None, 1, None, False, lab)
                async with AsyncExitStack() as stack.cleanup, asyncio.timeout(10):
                    host, port = await compare.start(stack, manifest(root, cases), arm)
                    for case in cases[:2]:
                        await asyncio.to_thread(run.call, port, case, host)
                    with self.assertRaisesRegex(ValueError, "wrong response"):
                        wrong = replace(cases[2], bursts=(b"data: no\n\n",))
                        await asyncio.to_thread(run.call, port, wrong, host)
                    with self.assertRaises(RemoteDisconnected):
                        wrong = replace(cases[3], body=cases[3].body[:-1] + b"!")
                        await asyncio.to_thread(run.call, port, wrong, host)
                    # Peer EOF can precede asyncio logging the rejection.
                    while "unexpected upstream request" not in (root / "upstream").read_text():
                        await asyncio.sleep(0)
                    if arm == "dictionary":
                        self.assertEqual(
                            (root / "far").read_text().splitlines()[:3], ["plain", "hit", "hit"]
                        )


if __name__ == "__main__":
    unittest.main()
