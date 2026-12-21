"""Reproducible Narrows benchmark. Run via just bench."""

import argparse
import asyncio
import contextlib
import hashlib
import json
import math
import platform
import subprocess
import sys
import tempfile
import threading
import time
import zlib
from compression import zstd
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from datetime import UTC, datetime
from http.client import HTTPConnection
from itertools import chain
from pathlib import Path

import machine
import netlab
from corpus import SHAPES, TOKENS, session
from machine import HOST
from stack import HERE, manifest, running
from wire import measure, require

# Both hops and the relay logs are checked against each other during capture.
# Compare each independent count once, using totals before division or rounding.
SHARED_COUNTS = ("hits", "full_resends", "base", "miss", "delta_tokens")
HOP_BYTES = {
    f"{hop}.{key}": (hop, key)
    for hop in ("relay", "wan")
    for key in ("up_bytes", "ir_bytes", "plain_bytes")
}
CHANGEABLE = (*SHARED_COUNTS, *HOP_BYTES, "disk_bytes")


def strict_counters(counters):
    return {
        **{key: counters["relay"][key] for key in SHARED_COUNTS},
        **{name: counters[hop][key] for name, (hop, key) in HOP_BYTES.items()},
        **{
            key: counters[key]
            for key in ("disk_bytes", "requests", "request_bytes", "tokens", "plan_sha256")
        },
    }


def now():
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def call(port, case, host=HOST, *, connection=None, extra=None):
    conn = connection or HTTPConnection(host, port, timeout=20)
    headers = {
        "Host": HOST,
        "Connection": "close",
        "Content-Type": "application/json",
        "x-tenant": "test",
        "x-session": case.session,
        "x-bench": case.key,
        **(extra or {}),
    }
    try:
        start = time.monotonic()
        conn.request("POST", case.path, case.body, headers)
        response = conn.getresponse()
        require(
            response.status == 200 and response.headers.get_content_type() == "text/event-stream",
            f"{case.key}: HTTP {response.status}",
        )
        if response.getheader("Content-Encoding") == "gzip":
            # read1 returns available HTTP data without waiting to fill
            # an 8 KiB gzip input buffer before exposing the first event.
            codec = zlib.decompressobj(31)
            first = b""
            while not first and (chunk := response.read1()):
                first = codec.decompress(chunk)
            head = time.monotonic()
            data = codec.decompress(response.read()) + codec.flush()
            require(codec.eof and not codec.unused_data, f"{case.key}: wrong response")
        else:
            first = response.read(1)
            head = time.monotonic()
            data = response.read()
        end = time.monotonic()
        require(first + data == b"".join(case.bursts), f"{case.key}: wrong response")
        return start, head - start, end - start, end
    finally:
        conn.close()


async def drive(ports, sessions, rpm, replay=None, *, host=HOST, client=call):
    # Fixed offer times. A dependent turn must wait for its own predecessor.
    epoch = time.monotonic()
    if replay:
        first = min(call[0] for calls in replay for call in calls)

    async def stream(index, cases):
        relay = index % len(ports)
        samples = []
        for i, case in enumerate(cases):
            due = epoch + (i * len(sessions) + index) * 60 / (rpm * len(ports))
            if replay:
                due = epoch + (replay[index][i][0] - first)
            await asyncio.sleep(max(0, due - time.monotonic()))
            sample = await asyncio.to_thread(client, ports[relay], case, host)
            if sample is None:
                break
            samples.append(sample)
        return samples

    async with asyncio.TaskGroup() as group:
        jobs = [group.create_task(stream(j, cases)) for j, cases in enumerate(sessions)]
    return [task.result() for task in jobs]


def quantiles(data):
    data = sorted(data)
    return [round(1000 * data[math.ceil(p * len(data)) - 1], 3) for p in (0.5, 0.99)]


def timing(samples, direct, roles, logs, size):
    calls = list(chain.from_iterable(samples))
    baseline = list(chain.from_iterable(direct))
    count = len(logs)

    def duration(batch):
        return max(s[3] for s in batch) - min(s[0] for s in batch)

    elapsed = duration(calls)
    relays = []
    for i, log in enumerate(logs):
        batch = list(chain.from_iterable(samples[i::count]))
        relays.append(
            dict(rpm=60 * len(batch) / duration(batch), hit_rate=log["hits"] / len(batch))
        )
    offsets = [b[0] - a[0] for a, b in zip(calls, baseline, strict=True)]
    skew = quantiles(abs(x - offsets[0]) for x in offsets)
    result = dict(
        replay_start_skew_ms=skew,
        elapsed_s=elapsed,
        rpm=60 * len(calls) / elapsed,
        relays=relays,
        roles=roles,
        rebuild_MiB_s=size / 2**20 / elapsed,
    )
    for i, name in ((1, "first"), (2, "end")):
        result[name + "_direct_ms"] = quantiles(b[i] for b in baseline)
        result[name + "_path_ms"] = quantiles(a[i] for a in calls)
        result[name + "_added_ms"] = quantiles(
            a[i] - b[i] for a, b in zip(calls, baseline, strict=True)
        )
    return result


async def timed(stack, sessions, rpm):
    n = sum(map(len, sessions))
    size = sum(len(c.body) for c in chain.from_iterable(sessions))
    samples = []
    monitor = asyncio.create_task(machine.monitor(stack.pids, samples))
    start = {r: machine.cpu_time(pid) for r, pid in stack.pids.items()}
    try:
        path = await drive(stack.relays, sessions, rpm)
    finally:
        monitor.cancel()
        with suppress(asyncio.CancelledError):
            await monitor
    roles = machine.resources(stack.pids, start, samples, n, stack.count)
    logs = await stack.logs(n)
    disk, touches = machine.journal(stack.store, n)
    # Match the actual call schedule, including backpressure on long turns.
    direct = await drive([stack.upstream] * stack.count, sessions, rpm, path)
    run = timing(path, direct, roles, logs, size)
    run.update(data_version_bytes=disk, touch_bytes=touches, live_disk_B_req=(disk + touches) / n)
    return run, logs


async def capture(stack, sessions, rpm, plan):
    cases = {c.key: c for c in chain.from_iterable(sessions)}
    n = len(cases)
    # A competing write between two DATA records changes the seek count,
    # which can move compaction by a whole turn. Serialize the counter
    # pass, preserving offer order, session placement and exact bytes.
    epoch = time.monotonic()
    for turn, batch in enumerate(zip(*sessions, strict=True)):
        for index, case in enumerate(batch):
            due = epoch + (turn * len(sessions) + index) * 60 / (rpm * stack.count)
            await asyncio.sleep(max(0, due - time.monotonic()))
            await asyncio.to_thread(call, stack.relays[index % stack.count], case)
    logs = await stack.logs(n)
    disk, _ = machine.journal(stack.store, n)
    require(
        len(stack.taps["relay"]) == stack.count and len(stack.taps["wan"]) == 2, "link reconnected"
    )
    stable, live = {}, {}
    for leg, streams in stack.taps.items():
        stable[leg], live[leg] = measure(streams, stack.baseline[leg], cases, leg == "relay")
    for metric in ("hits", "up_bytes", "full_resends"):
        require(
            stable["relay"][metric] == sum(r[metric] for r in logs), f"relay log mismatch: {metric}"
        )
    for metric in SHARED_COUNTS:
        require(stable["relay"][metric] == stable["wan"][metric], f"hop mismatch: {metric}")
    stable.update(
        logs=logs,
        disk_bytes=disk,
        disk_B_req=disk / n,
        requests=n,
        request_bytes=sum(len(c.body) for c in cases.values()),
        tokens=n * TOKENS,
        plan_sha256=hashlib.sha256(plan.read_bytes()).hexdigest(),
    )
    return stable, live


async def run_case(args, root, cores, bins, count, shaping, shapes, rpm, lab):
    sessions = [
        list(session(args.seed, i, shape, matched=args.scenario == "protocols"))
        for shape in shapes
        for i in range(count)
    ]
    plan = manifest(root, chain.from_iterable(sessions))
    rounds = 3 if args.scenario == "quick" else 1
    results = {
        name: dict(variant=name, shapes=shapes, relays=count, target_rpm_each=rpm, rounds=[])
        for name in bins
    }
    totals = {name: [] for name in bins}
    for i in range(rounds + 1):
        for name, path in bins.items():
            result = results[name]
            with tempfile.TemporaryDirectory(dir=root) as tmp:
                async with running(
                    plan, Path(tmp), cores, path, count, shaping, i == rounds, lab
                ) as stack:
                    if i < rounds:
                        run, values = await timed(stack, sessions, rpm)
                        result["rounds"].append(run)
                        totals[name].append(values)
                    else:
                        stable, live = await capture(stack, sessions, rpm, plan)
                        require(
                            all(logs == stable["logs"] for logs in totals[name]),
                            f"timed and captured relay logs differ for {name}: {totals[name]}, capture={stable}",
                        )
                        result.update(counters=stable, live_down_B_tok=live)
                if lab:
                    result.setdefault("netlab", []).append(stack.netlab)
    return list(results.values())


def command(*cmd):
    return subprocess.check_output(cmd, text=True).strip()


async def bench(args, cores, cpus, bins, shaping, lab):
    # One blocking HTTP client per session plus the CPU sampler, even
    # when the driver is pinned to one logical CPU.
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=16))
    facts = dict(
        utc=now(),
        scenario=args.scenario,
        counter_replay="serial",
        seed=args.seed,
        git=command("git", "rev-parse", "HEAD"),
        kernel=platform.release(),
        cpu=next(
            line.split(":")[1].strip()
            for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")
        ),
        ram_KiB=int(Path("/proc/meminfo").read_text().split()[1]),
        python=platform.python_version(),
        zstd=zstd.zstd_version,
        binaries={
            v: {"narrows": hashlib.sha256((path / "narrows").read_bytes()).hexdigest()}
            for v, path in bins.items()
        },
        cores=cores,
        shaping=shaping,
        netlab=lab and dict(link=lab.links["wan"].profile.name, ping=lab.warm()["wan"]),
        busy_cpus=cpus,
        busy=[],
        cases=[],
    )
    configs = [(1, list(SHAPES), 2400)]
    if args.scenario == "scale":
        configs = [(count, list(SHAPES), 3600) for count in (1, 2, 4)]
    if args.scenario == "protocols":
        configs = [(1, [shape], 1800) for shape in ("chat", "cc", "codex")]
    if args.scenario == "link":
        configs = [(1, list(SHAPES), 300)]
    done = threading.Event()
    sampler = asyncio.create_task(asyncio.to_thread(machine.sample, cpus, facts["busy"], done))
    await asyncio.sleep(0)
    try:
        for count, shapes, rate in configs:
            print(
                f"{count} relay(s), {shapes}, target {args.rpm or rate} RPM each",
                file=sys.stderr,
                flush=True,
            )
            with tempfile.TemporaryDirectory(dir=args.scratch) as root:
                data = await run_case(
                    args, Path(root), cores, bins, count, shaping, shapes, args.rpm or rate, lab
                )
                facts["cases"].extend(data)
    finally:
        done.set()
        await sampler
    # A pass on a link that failed netlab's checks measured another network.
    facts["profile_mismatch"] = [
        problem
        for case in facts["cases"]
        for report in case.get("netlab", [])
        for problem in report["mismatch"]
    ]
    facts["end_utc"] = now()
    return facts


def summary(facts):
    print("shaping", facts["shaping"])
    for problem in facts["profile_mismatch"]:
        print("PROFILE MISMATCH", problem)
    if "equal_counters" in facts:
        print("A/B equal counters", facts["equal_counters"])
        for name, change in facts["counter_changes"].items():
            label = "expected" if change["expected"] else "unexpected"
            print(f"  {label} {name}: {change['A']} -> {change['B']}")
    print(
        "variant shape relays RPM/relay hits%  ↑B/req(relay WAN) ↓IR B/tok(relay WAN) ↓plain(relay WAN) disk B/req BASE MISS resend"
    )
    for result in facts["cases"]:
        counters = result["counters"]
        r, w = counters["relay"], counters["wan"]
        names = {"cc": "Messages", "codex": "Responses", "chat": "Chat"}
        label = names[result["shapes"][0]] if len(result["shapes"]) == 1 else "mix"
        relays = result["rounds"][0]["relays"]
        print(
            result["variant"],
            label,
            len(relays),
            "/".join(f"{r['rpm']:.0f}" for r in relays),
            "/".join(f"{r['hit_rate']:.1%}" for r in relays),
            f"{r['up_B_req']:.1f} {w['up_B_req']:.1f}  {r['ir_B_tok']:.3f} {w['ir_B_tok']:.3f}  {r['plain_B_tok']:.3f} {w['plain_B_tok']:.3f}  {counters['disk_B_req']:.1f} {r['base']} {r['miss']} {r['full_resends']}",
        )
        down = result["live_down_B_tok"]
        print(f"  live down B/token relay {down['relay']:.3f} WAN {down['wan']:.3f}")
        for run in result["rounds"]:
            print(
                f"  added first/end ms p50,p99 {run['first_added_ms']} {run['end_added_ms']}  RPM {run['rpm']:.1f}  rebuild MiB/s {run['rebuild_MiB_s']:.1f}  live disk B/req {run['live_disk_B_req']:.1f}"
            )
            print(
                "  CPU s/1k, RSS avg/peak MiB",
                " ".join(
                    f"{role} {v['cpu_s_1k']:.3f},{v['rss_mean_MiB']:.1f}/{v['rss_peak_MiB']:.1f}"
                    for role, v in run["roles"].items()
                ),
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=["quick", "scale", "protocols", "link"])
    parser.add_argument(
        "--baseline", type=Path, help="quick only, directory with a compatible narrows executable"
    )
    parser.add_argument(
        "--expect-change",
        metavar="FIELD[,FIELD]",
        help="allow these A/B differences only: " + ", ".join(CHANGEABLE),
    )
    parser.add_argument("--seed", type=int, default=335)
    parser.add_argument("--rpm", type=int)
    parser.add_argument(
        "--cores",
        action="append",
        default=[],
        metavar="ROLE=LIST",
        help="driver, upstream, outer, inner or relay0..3",
    )
    args = parser.parse_args()
    expected = set()
    if args.expect_change is not None:
        if not args.baseline:
            parser.error("--expect-change requires --baseline")
        expected = set(args.expect_change.split(","))
        if unknown := expected.difference(CHANGEABLE):
            parser.error(f"unknown --expect-change field(s): {sorted(unknown)}")
    require(args.rpm is None or args.rpm > 0, "invalid RPM")
    args.scratch = machine.SCRATCH
    args.scratch.mkdir(mode=0o700, exist_ok=True)
    target = json.loads(command("cargo", "metadata", "--format-version", "1", "--no-deps"))[
        "target_directory"
    ]
    bins = {}
    if args.baseline:
        require(args.scenario == "quick", "--baseline requires quick")
        bins["A"] = args.baseline.resolve()
    bins["B"] = Path(target) / "release"
    cores, cpus = machine.placement(args.cores, 4 if args.scenario == "scale" else 1)
    shaping = lab = None
    with contextlib.ExitStack() as scope:
        if args.scenario == "link":
            lab, shaping = wan(scope)
        with lab.inside("edge") if lab else contextlib.nullcontext():
            facts = asyncio.run(bench(args, cores, cpus, bins, shaping, lab))
    if args.baseline:
        a, b = (strict_counters(case["counters"]) for case in facts["cases"])
        changes = {
            name: {"A": value, "B": b[name], "expected": name in expected}
            for name, value in a.items()
            if value != b[name]
        }
        facts["equal_counters"] = not changes
        facts["counter_changes"] = changes
    path = HERE / "results" / (facts["utc"][:10] + "-" + facts["git"][:12] + ".jsonl")
    path.parent.mkdir(exist_ok=True)
    row = json.dumps(facts, separators=(",", ":"), allow_nan=False)
    with path.open("a") as out:
        print(row, file=out)
    print(row)
    summary(facts)
    print(f"{path}  {facts['utc']} – {facts['end_utc']}", file=sys.stderr)
    unexpected = any(not change["expected"] for change in facts.get("counter_changes", {}).values())
    return 1 if facts["profile_mismatch"] or unexpected else 0


def wan(scope):
    """The link scenario's WAN: netlab hosts edge and inner, or the pacer."""
    try:
        lab = scope.enter_context(netlab.Lab())
    except netlab.LabError as error:
        print(f"{error}; using the in-process pacer (shaping=pacer)", file=sys.stderr)
        return None, "pacer"
    for host in ("edge", "inner"):
        lab.host(host, sysctl=netlab.WAN_ENDS)
    lab.link("wan", "edge", "inner", netlab.symmetric("link-50ms-30mbit", 50, rate_mbit=30))
    return lab, "netem"


if __name__ == "__main__":
    sys.exit(main())
