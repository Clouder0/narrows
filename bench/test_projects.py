"""Correctness checks for the relay fixtures and the raw result reader."""

import asyncio
import gzip
import hashlib
import json
import unittest
from contextlib import redirect_stderr
from io import BytesIO, StringIO
from unittest.mock import AsyncMock, Mock, patch

import upstream
from corpus import Case
from run import call
from corpus.branches import branches
from project_report import check_run, stats


class ProjectTests(unittest.IsolatedAsyncioTestCase):
    def test_branch_graph(self):
        first, second = branches(335)
        self.assertEqual([sum(map(len, groups)) for groups in (first, second)], [10, 8])
        cases = [c for batch in first + second for c in batch]
        self.assertEqual(len({c.body for c in cases}), 18)
        self.assertEqual(len({c.key for c in cases}), 18)
        self.assertEqual(len({c.body[: 320 * 1024] for c in cases}), 1)
        self.assertEqual(len({c.session for c in cases}), 4)
        self.assertEqual(
            [(a.session, b.session) for a, b in (first[-1], second[4])], [("b", "b"), ("c", "c")]
        )
        history = [json.loads(batch[0].body)["messages"] for batch in first]
        self.assertEqual(history[6][:-2], history[4])
        self.assertEqual(history[7][:-2], history[5])
        self.assertLess(len(history[7]), len(history[6]))
        self.assertEqual(branches(335), [first, second])
        self.assertNotEqual(branches(336)[0][0][0].body, cases[0].body)

    async def test_origin_rejects_changed_chunk_even_without_bench_header(self):
        digest = hashlib.sha256(b"abc").hexdigest()
        for content, code, key in (
            (b"abc", 200, b""),
            (b"abd", 422, b""),
            (b"abd", 422, b"x-bench: test\r\n"),
        ):
            request = asyncio.StreamReader()
            request.feed_data(
                b"POST /v1/messages HTTP/1.1\r\n" + key + b"Transfer-Encoding: chunked\r\n\r\n"
                b"1\r\na\r\n2\r\n" + content[1:] + b"\r\n0\r\n\r\n"
            )
            request.feed_eof()
            writer = Mock(drain=AsyncMock())
            audit = StringIO()
            with (
                patch.multiple(
                    upstream,
                    create=True,
                    audit=True,
                    by_digest={digest: "test"},
                    cases={"test": ("/v1/messages", digest, [b"data: ok\n\n"])},
                ),
                redirect_stderr(audit),
            ):
                await upstream.serve(request, writer)
            self.assertEqual(int(writer.write.call_args_list[0].args[0].split()[1]), code)
            self.assertEqual(audit.getvalue().split()[0], "test" if code == 200 else "INVALID")

    def test_gzip_requires_exact_sse(self):
        class Reply(BytesIO):
            status = 200
            headers = Mock(get_content_type=lambda: "text/event-stream")

            def getheader(self, name):
                self.header = name
                return "gzip"

        case = Case("one", "s", "/", b"{}", (b"data: ok\n\n",))
        conn = Mock()
        conn.getresponse.return_value = Reply(gzip.compress(case.bursts[0]))
        call(1, case, connection=conn)
        conn.getresponse.return_value = Reply(gzip.compress(b"data: no\n\n"))
        with self.assertRaisesRegex(ValueError, "wrong response"):
            call(1, case, connection=conn)

    def test_outcome_and_accounting(self):
        phase = dict(
            calls_s={"a": [0, 0.01, 0.02]},
            errors={},
            cpu_ns=dict(driver=1000000, edge=2000000, far=3000000, caddy=1000000, upstream=4000000),
            tx_bytes=dict(there=100, back=10),
            hits=0,
        )
        second = dict(phase, calls_s={"b": [0, 0.1, 0.2]}, hits=1)
        row = dict(
            netlab={"mismatch": []},
            seed=335,
            arm="narrows",
            git="test",
            revision="test",
            verified=["a", "b"],
            phases=[phase, second],
            passed=True,
        )
        plan = [{"a"}, {"b"}]
        self.assertEqual(check_run(row, plan), 2)
        self.assertEqual(stats(row, 2), [100, 10, 10, 100, 20, 200, 3, 8, 50])
        for bad in (["a"], ["a", "a", "b"], ["INVALID", "b"]):
            with self.assertRaisesRegex(ValueError, "delivery verdict"):
                check_run(dict(row, verified=bad), plan)
        with self.assertRaisesRegex(ValueError, "network profile"):
            check_run(dict(row, netlab={"mismatch": ["lost"]}), plan)
        second.update(errors={"b": "HTTP 502"}, calls_s={})
        self.assertEqual(check_run(dict(row, verified=["a"], passed=False), plan), 2)


if __name__ == "__main__":
    unittest.main()
