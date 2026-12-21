"""Validate the load grid and regenerate compact and per-pass tables."""

import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean

from load import ARMS, LINKS, TURNS, achieved, end99, sustained, sweep
from run import quantiles
from wire import require

NEAR = ("edge", "outer", "relay0")
FAR = ("far", "inner", "worker", "caddy")


def metrics(row):
    calls = row["calls"]
    valid = [c for c in calls.values() if c[1] is not None]
    errors = len(calls) - len(valid)
    wrong = sum(key.startswith("INVALID ") for key in row["delivered"])
    wrong += sum(c[1] is None and c[2].endswith("wrong response") for c in calls.values())
    require(len(calls) == (row["width"] * TURNS or 1), "missing offers")
    require(
        row["ok"] == (not errors and sorted(calls) == sorted(row["delivered"])), "delivery mismatch"
    )
    require(not row["netlab"]["mismatch"], "network mismatch")
    require(len(row["rss_mib"]) >= 2, "missing RSS")
    require(row["width"] or row["body_bytes"] == 20_000_000, "large body mismatch")

    def memory(sample, roles):
        return sum(sample.get(r, 0) for r in roles)

    def cpu(roles):
        return sum(row["cpu_ns"].get(r, 0) for r in roles) / len(calls) / 1e6

    def times(i):
        return quantiles(c[i] for c in valid) if valid else [None, None]

    values = dict(
        rpm=achieved(row),
        sustained=sustained(row),
        errors=errors,
        wrong=wrong,
        first=times(2),
        end=times(3),
        queue=times(1),
        transmitted=row["tx_bytes"],
        edge_cpu=cpu((*NEAR, "driver")),
        far_cpu=cpu((*FAR, "upstream")),
        state=row["cache_bytes"],
    )
    for side, roles in (("edge", NEAR), ("far", FAR)):
        samples = [memory(r, roles) for r in row["rss_mib"]]
        values[side + "_peak"] = max(samples)
        values[side + "_delta"] = samples[-1] - samples[0]
    return values


def group_by_point(rows):
    groups = defaultdict(list)
    plans = {}
    versions = {}
    for r in rows:
        key = r["arm"], r["profile"], r["width"], r["rpm"]
        require(key[0] in ARMS and key[1] in LINKS, "unknown point")
        require(r["rep"] == len(groups[key]) + 1, "duplicate or reordered pass")
        require(
            plans.setdefault(r["width"], r["plan_sha256"]) == r["plan_sha256"], "mixed workloads"
        )
        require(
            versions.setdefault(key[0], r["binary_sha256"]) == r["binary_sha256"], "mixed binary"
        )
        groups[key].append(r)
    for k, g in groups.items():
        require(len(g) == 2, f"missing repeat {k}")
    return groups


def line(*values):
    print("| " + " | ".join(map(str, values)) + " |")


def heading(*headers, first="Path"):
    line(first, *headers)
    line("---", *(["---:"] * len(headers)))


def middle(pair, k, i=None, digits=0):
    data = [p[k] if i is None else p[k][i] for p in pair]
    return "—" if None in data else f"{mean(data):.{digits}f}"


def saturation(arm, groups):
    points = {}

    def pair(*args):
        points[args[-1]] = groups[args]
        return points[args[-1]]

    sweep(arm, pair)
    low = min(points)
    if not all(map(sustained, points[low])):
        return ["<" + str(low), "—", "—", "—", "—"]
    bound = 2 * mean(map(end99, points[low]))
    good = low
    for rpm in sorted(points):
        if not all(map(sustained, points[rpm])) or mean(map(end99, points[rpm])) >= bound:
            break
        good = rpm
    return [
        good,
        round(mean(map(achieved, points[good]))),
        round(mean(map(end99, points[good]))),
        rpm if rpm > good else "—",
        max(points)
        if (
            not all(r["ok"] for r in points[max(points)])
            or mean(map(end99, points[max(points)])) >= bound
        )
        else "—",
    ]


def summary(groups):
    print("### Throughput at fixed demand\n")
    heading("30 Mbit/s ×1", "×16", "×64", "1 Gbit/s ×1", "×16", "×64")
    for arm in ARMS:
        cells = []
        for profile in LINKS:
            for n in (1, 16, 64):
                pair = list(map(metrics, groups[arm, profile, n, n * 60]))
                cells.append(
                    middle(pair, "rpm") + ("" if all(p["sustained"] for p in pair) else "†")
                )
        line(arm, *cells)
    print("\n### Fast-link saturation at 16 sessions\n")
    heading(
        "Highest offer", "Achieved RPM", "End p99 ms", "First failing offer", "p99 ×2 or errors"
    )
    for arm in ARMS:
        line(arm, *saturation(arm, groups))
    print("\n### Latency at 64 sessions\n")
    heading("30 Mbit/s first", "End", "1 Gbit/s first", "End")
    for arm in ARMS:
        cells = []
        for profile in LINKS:
            pair = list(map(metrics, groups[arm, profile, 64, 3840]))
            for k in ("first", "end"):
                cells.append("/".join(middle(pair, k, i) for i in range(2)))
        line(arm, *cells)
    print("\n### CPU, memory and delivery at 64 sessions\n")
    heading(
        "30 Mbit/s CPU", "Peak RSS", "Errors / wrong", "1 Gbit/s CPU", "Peak RSS", "Errors / wrong"
    )
    for arm in ARMS:
        cells = []
        for profile in LINKS:
            pair = list(map(metrics, groups[arm, profile, 64, 3840]))
            for k in ("cpu", "peak"):
                cells.append(
                    "/".join(
                        middle(pair, side + "_" + k, digits=2 if k == "cpu" else 1)
                        for side in ("edge", "far")
                    )
                )
            cells.append("/".join(str(sum(p[k] for p in pair)) for k in ("errors", "wrong")))
        line(arm, *cells)
    print("\n### One cold 20 MB request on the fast link\n")
    heading("Exact / 2", "First ms", "End ms", "Peak edge MiB", "Peak far MiB")
    for arm in ARMS:
        rows = groups[arm, "fast", 0, 60]
        pair = list(map(metrics, rows))
        line(
            arm,
            sum(r["ok"] for r in rows),
            middle(pair, "first", 0),
            middle(pair, "end", 0),
            middle(pair, "edge_peak", digits=1),
            middle(pair, "far_peak", digits=1),
        )


def detail(groups):
    for (arm, profile, width, rpm), rows in sorted(groups.items()):
        if (profile, width, rpm) == ("fast", 0, 60):
            print(f"\n### {arm}\n")
            heading(
                "Sessions",
                "RPM offered",
                "Pass",
                "RPM done",
                "Held",
                "First ms",
                "End ms",
                "Queue p99",
                "Errors / wrong",
                "CPU",
                "Peak RSS",
                "Far RSS Δ",
                "Cache MiB",
                "Up / down B",
                first="Link",
            )
        for row in rows:
            m = metrics(row)

            def times(key):
                return "/".join("—" if v is None else str(round(v)) for v in m[key])

            cache = ", ".join(f"{key} {n / 2**20:.2f}" for key, n in m["state"].items()) or "—"
            line(
                profile,
                width or "20 MB",
                rpm if width else "—",
                row["rep"],
                round(m["rpm"]) if width else "—",
                ("yes" if m["sustained"] else "no") if width else "—",
                times("first"),
                times("end"),
                times("queue").split("/")[-1],
                f"{m['errors']}/{m['wrong']}",
                f"{m['edge_cpu']:.2f}/{m['far_cpu']:.2f}",
                f"{m['edge_peak']:.1f}/{m['far_peak']:.1f}",
                f"{m['far_delta']:+.1f}",
                cache,
                "/".join(
                    str(round(m["transmitted"][d] / len(row["calls"]))) for d in ("there", "back")
                ),
            )


if __name__ == "__main__":
    groups = group_by_point(list(map(json.loads, Path(sys.argv[1]).read_text().splitlines())))
    (detail if "--detail" in sys.argv else summary)(groups)
