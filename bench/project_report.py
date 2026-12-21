"""Regenerate the project tables and verify their delivery denominators."""

import json
import sys
from pathlib import Path
from statistics import median

from corpus import SHAPES, TURNS
from corpus.branches import branches
from peers import PROJECTS
from projects import PINS, SEED
from run import quantiles
from wire import require


def check_run(row, plan):
    require(not row["netlab"]["mismatch"], "invalid network profile")
    require(row["seed"] == SEED, "wrong seed")
    arm = row["arm"]
    require(row["revision"] == PINS.get(arm, row["git"]), "wrong revision")
    verified = sorted(row["verified"])
    ok = []
    attempts = 0
    for phase, keys in zip(row["phases"], plan):
        successes = phase["calls_s"]
        failures = phase["errors"]
        require(not successes.keys() & failures.keys(), "conflicting result")
        seen = successes.keys() | failures.keys()
        require(seen <= keys, "foreign request")
        attempts += len(seen)
        ok.extend(successes)
    complete = sorted(ok) == verified == sorted(set.union(*plan))
    require(row["passed"] == complete, "inconsistent delivery verdict")
    if not complete:
        require(attempts and (attempts > len(ok) or sorted(ok) != verified), "missing calls")
    return attempts


def stats(row, n):
    phases = row["phases"]
    calls = [c for p in phases for c in p["calls_s"].values()]
    if not calls:
        return None

    def bytes_per(way):
        return sum(p["tx_bytes"][way] for p in phases) / n

    def cpu(*roles):
        return sum(p["cpu_ns"].get(role, 0) for role in roles for p in phases) / 1e6 / n

    hits = sum(p["hits"] if p["hits"] is not None else p["prefix_lower_bound"] for p in phases)
    require(0 <= hits <= len(calls), "invalid hit count")
    return [
        bytes_per("there"),
        bytes_per("back"),
        *quantiles(c[1] for c in calls),
        *quantiles(c[2] for c in calls),
        cpu("driver", "edge", "relay0", "outer"),
        cpu("upstream", "far", "caddy", "inner", "worker"),
        100 * hits / n,
    ]


def cell(values, decimals=0):
    m, a, b = (f"{f(values):.{decimals}f}" for f in (median, min, max))
    return m if a == b else f"{m} ({a}…{b})"


def table(headers):
    print("| Project | " + " | ".join(headers) + " |")
    print("|---|" + "---:|" * len(headers))


def emit(name, values):
    print(f"| {name} | " + " | ".join(values) + " |")


def report(rows):
    for k in ("corpus", "profile", "plan_sha256", "git"):
        require(len({r[k] for r in rows}) == 1, f"mixed {k}")
    linear = rows[0]["corpus"] == "linear"
    plan = (
        [{f"0-{shape}-{i:03}" for shape in SHAPES for i in range(TURNS)}]
        if linear
        else [{c.key for batch in groups for c in batch} for groups in branches(SEED)]
    )
    require(
        [(r["round"], r["arm"]) for r in rows] == [(i, a) for i in range(1, 4) for a in PROJECTS],
        "missing or reordered run",
    )
    table(
        ["Up B", "Down B", "First p50", "p99", "End p50", "p99", "Edge CPU", "Far CPU", "Reuse %"]
    )
    for arm in PROJECTS:
        group = [r for r in rows if r["arm"] == arm]
        require(all(r["binary_sha256"] == group[0]["binary_sha256"] for r in group), "mixed build")
        counts = [check_run(r, plan) for r in group]
        complete = all(r["passed"] for r in group)
        if complete or (not linear and all(n == 18 for n in counts)):
            runs = [stats(r, n) for r, n in zip(group, counts)]
            columns = [cell(v, d) for v, d in zip(zip(*runs), [0] * 6 + [2, 2, 1], strict=True)]
            if arm == "claude-tx-saver":
                columns[-1] = "≥" + columns[-1]
        else:
            columns = ["—"] * 9
            columns[0] = "incomplete"
        emit(arm + (" †" if not complete and columns[0] != "incomplete" else ""), columns)
    print()
    if not linear:
        table(
            [
                "OK / 18",
                "After / 8",
                "Full retries",
                "Repair frames",
                "First OK after reset",
                "Reset ms",
            ]
        )
        for arm in PROJECTS:
            group = [r for r in rows if r["arm"] == arm]
            correct = [sum(len(p["calls_s"]) for p in r["phases"]) for r in group]
            values = [cell(correct)]
            if all(len(r["phases"]) == 2 for r in group):
                post = [r["phases"][1] for r in group]
                first = [next(iter(p["calls_s"]), "none") for p in post]
                retries = [sum(p["full_resends"] for p in r["phases"]) for r in group]
                values.extend(
                    [
                        cell([len(p["calls_s"]) for p in post]),
                        cell(retries),
                        cell([sum(p["repair_frames"] for p in r["phases"]) for r in group])
                        if arm == "tokzip"
                        else "—",
                        ", ".join(sorted(set(first))),
                        cell([p["restart_s"] * 1000 for p in post]),
                    ]
                )
            else:
                values.extend(["—"] * 5)
            emit(arm, values)
        print()


if __name__ == "__main__":
    for path in sys.argv[1:]:
        report(list(map(json.loads, Path(path).read_text().splitlines())))
