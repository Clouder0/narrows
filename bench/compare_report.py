"""Recompute the Markdown tables from the raw rows of one comparison."""

import json
import sys
from pathlib import Path
from statistics import median

from compare import ARMS, RPM, SEED
from corpus import SHAPES, TURNS
from run import quantiles
from wire import require


def metrics(row, direct):
    calls = row["calls_s"]
    n = len(calls)
    require(calls.keys() == direct.keys() and n == len(SHAPES) * TURNS, "unpaired workload")
    wan = row["netlab"]["wan"]
    cpu = row["cpu_ns"]

    def cost(*roles):
        return sum(cpu.get(role, 0) for role in roles) / n / 1e6

    near = cost("edge", "relay0", "outer")
    far = cost("far", "inner", "worker")

    def latency(i):
        return quantiles(c[i] for c in calls.values())

    def difference(i):
        return quantiles(c[i] - direct[key][i] for key, c in calls.items())

    elapsed = max(start + end for start, _, end in calls.values())
    return [
        wan["there"]["tx_bytes"] / n,
        wan["back"]["tx_bytes"] / n,
        *latency(1),
        *latency(2),
        near + cost("driver"),
        far + cost("upstream"),
        near,
        far,
        60 * n / elapsed,
        row["hits"],
        *difference(1),
        *difference(2),
        *quantiles(abs(c[0] - direct[key][0]) for key, c in calls.items()),
    ]


def tables(rows):
    require(len(rows) == 12, "need one complete three-round comparison")
    for field in ("git", "profile", "plan_sha256", "binary_sha256", "request_bytes"):
        require(len({row[field] for row in rows}) == 1, f"mixed {field}")
    results = {arm: [] for arm in ARMS}
    for i, row in enumerate(rows):
        arm = row["arm"]
        require((row["round"], arm) == (1 + i // 4, ARMS[i % 4]), "wrong run order")
        require(not row["netlab"]["mismatch"], "profile mismatch")
        require(row["seed"] == SEED and row["rpm"] == RPM, "wrong workload")
        results[arm].append(metrics(row, rows[i - i % 4]["calls_s"]))

    def cell(data, digits):
        if all(x is None for x in data):
            return "—"
        mid, lo, hi = (f"{f(data):.{digits}f}" for f in (median, min, max))
        return mid if lo == hi else f"{mid} ({lo}…{hi})"

    def table(headers, start, digits):
        print("| Arm | " + " | ".join(headers) + " |")
        print("|---|" + "---:|" * len(headers))
        for arm, runs in results.items():
            columns = list(zip(*runs, strict=True))
            values = [cell(columns[i], d) for i, d in enumerate(digits, start)]
            print(f"| {arm} | " + " | ".join(values) + " |")
        print()

    table(["Up B", "Down B", "First p50", "p99", "End p50", "p99"], 0, [0] * 6)
    table(
        ["Edge CPU", "Far CPU", "Edge proxy", "Far proxy", "RPM", "Hits / 96"], 6, [2] * 4 + [0, 0]
    )
    table(["Δ first p50", "p99", "Δ end p50", "p99", "Start gap p50", "p99"], 12, [0] * 6)


if __name__ == "__main__":
    for path in sys.argv[1:]:
        tables(list(map(json.loads, Path(path).read_text().splitlines())))
