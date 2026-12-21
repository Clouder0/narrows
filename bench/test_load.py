"""Small counterexamples for offer scheduling and the printed load results."""

import asyncio
import unittest
from unittest.mock import patch

import load
import load_report


def result(rpm=60, ok=True, end=0.05):
    return dict(
        ok=ok,
        calls={"first": [0, 0, 0.01, end]},
        delivered=["first"],
        netlab=dict(mismatch=[]),
        width=0,
        rpm=rpm,
        body_bytes=20_000_000,
        cpu_ns=dict(
            driver=1_000_000, edge=3_000_000, upstream=2_000_000, far=4_000_000, caddy=2_000_000
        ),
        rss_mib=[dict(edge=20, far=5, caddy=2), dict(edge=16, far=4, caddy=6)],
        cache_bytes=dict(ram=1024),
        tx_bytes=dict(there=70, back=10),
    )


class LoadTests(unittest.IsolatedAsyncioTestCase):
    async def test_offer_schedule_independent_of_completion(self):
        def send(case, due, epoch):
            return round(due - epoch, 5)

        groups = [s[:2] for s in load.workload(2)]
        with patch.object(asyncio, "sleep", return_value=None):
            starts = await load.offer(groups, 120, send)
        self.assertEqual(list(starts.values()), [0, 0.5, 1, 1.5])

    def test_denominators(self):
        row = result()
        self.assertEqual(load.achieved(row), 60)
        self.assertTrue(load.sustained(row))
        self.assertFalse(load.sustained(result(ok=False)))
        self.assertFalse(load.sustained(result(end=2)))
        self.assertEqual(load.achieved(result(end=2)), 30)
        m = load_report.metrics(row)
        self.assertEqual(
            [m[k] for k in ("edge_peak", "far_peak", "edge_cpu", "far_cpu")], [20, 10, 4, 8]
        )
        self.assertEqual(m["end"], [50, 50])
        row.update(
            ok=False, delivered=["INVALID 99 abc"], calls={"first": [0, None, "HTTP 422", 0.2]}
        )
        m = load_report.metrics(row)
        self.assertEqual((m["wrong"], m["errors"], m["rpm"]), (1, 1, 0))
        self.assertEqual(m["end"], [None, None])

    def test_rate_shortfall_precedes_p99_crossing(self):
        groups = {
            ("a", "fast", 16, r): [result(r, end=t)] * 2
            for r, t in ((960, 0.020), (1920, 0.034), (3840, 0.045))
        }
        self.assertEqual(load_report.saturation("a", groups), [960, 960, 20, 1920, 3840])

    def test_crossing(self):
        groups = {
            ("a", "fast", 16, r): [result(r, end=t)] * 2
            for r, t in ((960, 0.003), (1920, 0.004), (3840, 0.006), (7680, 0.012))
        }
        self.assertEqual(load_report.saturation("a", groups), [1920, 1920, 4, 3840, 3840])
        groups["a", "fast", 16, 1920][1]["ok"] = False
        self.assertEqual(load_report.saturation("a", groups), [960, 960, 3, 1920, 1920])


if __name__ == "__main__":
    unittest.main()
