"""Open-loop offers to private end-to-end relay stacks. See projects.md."""

import asyncio
import hashlib
import http.client
import json
import os
import random
import ssl
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from dataclasses import replace
from itertools import chain, islice
from pathlib import Path

import machine
import netlab
from compare import PROFILES, SEED, start
from corpus import SHAPES, code, encode, session
from peers import ADMIN, DOMAIN, EDGE, FAR, PROJECTS, Peers
from projects import PINS, builds, clocks, drain
from run import call, command, now, quantiles
from stack import HERE, Stack, manifest
from wire import require

LINKS = {"link": PROFILES["link"], "fast": netlab.symmetric("fast", 10, rate_mbit=1000)}
ARMS = ("direct", "zstd", "dictionary", *PROJECTS[:-1])
TURNS = 8


def workload(width):
    if not width:
        case = next(session(SEED, 0, "cc"))
        obj = json.loads(case.body)
        text = code(random.Random(SEED), 20_000_000)
        obj["messages"][0]["content"] = ""
        length = 20_000_000 - len(encode(obj))
        raw = encode(text)[1:-1][:length]
        if raw.endswith(b"\\"):
            raw = raw[:-1] + b"x"
        obj["messages"][0]["content"] = json.loads(b'"' + raw + b'"')
        body = encode(obj)
        require(len(body) == 20_000_000, "wrong large body")
        return [[replace(case, body=body)]]
    shapes = list(SHAPES)
    return [list(islice(session(SEED, i, shapes[i % len(shapes)]), TURNS)) for i in range(width)]


def state(stack, peer, arm, cases, ok, delivered):
    """Called outside timed counters. Cache-specific evidence where exposed."""
    if arm in ("direct", "zstd"):
        return {"none": 0}
    if arm == "dictionary":
        return {"ram": sum(len(group[-1].body) for group in cases)} if ok else {}
    if arm == "narrows":
        return {"journal": sum(machine.journal(stack.store, len(delivered)))}
    if arm in ("reply9842", "llm-dedup-relay"):
        data = peer.dirs["far"]
        folder = data / ("spool/dicts" if arm == "reply9842" else "cache")
        return {
            "disk": sum(
                p.stat().st_size for p in folder.iterdir() if p.is_file() and not p.is_symlink()
            )
        }
    if arm == "claude-tx-saver":
        return {}
    if arm == "ctx-delta-relay":
        body = stack.lab.run(
            "inner",
            "curl",
            "--noproxy",
            "*",
            "-fsS",
            "--max-time",
            "4",
            f"http://{machine.HOST}:{ADMIN}/stats",
        )
        return {"ram": json.loads(body)["lru_bytes"]}
    if arm == "portway":
        conn = http.client.HTTPConnection(peer.remote, FAR, timeout=5)
        conn.request("GET", "/__portway/stats")
        return {"ram": json.loads(conn.getresponse().read())["receiver"]["dictionary_bytes"]}
    if arm == "tokzip":
        tls = ssl.create_default_context(cafile=stack.root / "ca.pem")
        conn = http.client.HTTPSConnection(peer.remote, FAR, context=tls, timeout=5)
        conn.request("GET", "/healthz", headers={"X-Relay-Auth": peer.token})
        return {"ram": json.loads(conn.getresponse().read())["cache_bytes"]}
    raise ValueError(arm)


async def offer(groups, rpm, send):
    """Release every job independently, serializing service per conversation."""
    loop = asyncio.get_running_loop()
    locks = [asyncio.Lock() for _ in groups]
    epoch = time.monotonic()

    async def job(index, turn, case):
        due = epoch + (turn * len(groups) + index) * 60 / rpm
        await asyncio.sleep(max(0, due - time.monotonic()))
        async with locks[index]:
            return await loop.run_in_executor(None, send, case, due, epoch)

    results = await asyncio.gather(
        *(
            job(i, j, c)
            for j, batch in enumerate(zip(*groups, strict=True))
            for i, c in enumerate(batch)
        )
    )
    return dict(
        zip((c.key for batch in zip(*groups, strict=True) for c in batch), results, strict=True)
    )


async def measure(stack, peer, arm, groups, plan, rpm):
    def send(case, due, epoch):
        headers = {
            "Host": DOMAIN,
            "Accept-Encoding": "gzip",
            "x-session-id": case.session,
            "x-tenant": case.session,
            "Authorization": "Bearer fixture-" + case.session,
        }
        try:
            conn = peer.connection() if peer else None
            t, first, _, end = call(port, case, host, connection=conn, extra=headers)
            return [due - epoch, t - due, t + first - due, end - due]
        except (OSError, ValueError, http.client.HTTPException, EOFError) as e:
            label = (
                str(e)
                if type(e) is ValueError and str(e).startswith(case.key + ": ")
                else type(e).__name__
            )
            return [due - epoch, None, label, time.monotonic() - due]

    lab = stack.lab
    async with AsyncExitStack() as stack.cleanup:
        async with asyncio.timeout(45):
            if peer:
                if arm == "ctx-delta-relay" and len(groups[0]) == 1:
                    peer.max_body = 20
                await peer.start(plan)
                host, port = machine.HOST, EDGE
            elif arm == "narrows":
                await stack.start(plan, wan_tls=True)
                host, port = machine.HOST, stack.relays[0]
            else:
                host, port = await start(stack, plan, arm)
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=len(groups)))
        pids = stack.pids

        def rss():
            return {k: machine.rss(v) for k, v in pids.items()}

        samples = [rss()]
        sampler = asyncio.create_task(machine.monitor(pids, samples))
        before = lab.snapshot("wan")
        prior = clocks(stack)
        try:
            calls = await offer(groups, rpm, send)
        finally:
            sampler.cancel()
            await asyncio.gather(sampler, return_exceptions=True)
        cpu = {k: v - prior[k] for k, v in clocks(stack).items()}
        after = lab.snapshot("wan")
        samples.append(rss())
        tx = {d: after[d]["sent"]["bytes"] - before[d]["sent"]["bytes"] for d in ("there", "back")}
        hwm = {
            k: int(
                next(
                    line.split()[1]
                    for line in Path(f"/proc/{pid}/status").read_text().splitlines()
                    if line.startswith("VmHWM:")
                )
            )
            / 1024
            for k, pid in pids.items()
        }
        delivered = (stack.root / "upstream").read_text().splitlines()
        expected = {c.key for group in groups for c in group}
        require(
            all(k in expected or k.startswith("INVALID ") for k in delivered), "fixture failure"
        )
        ok = sorted(delivered) == sorted(expected) and all(v[1] is not None for v in calls.values())
        if arm == "tokzip":
            conn = http.client.HTTPConnection(machine.HOST, ADMIN, timeout=4)
            conn.request("GET", "/stats")
            data = json.loads(conn.getresponse().read())
            require(data["accelerated_requests"] == len(calls) or not ok, "TokZip bypass")
        if arm == "narrows" and ok:
            await stack.logs(len(calls))
        cache = state(stack, peer, arm, groups, ok, delivered)
        stack.check()
    async with asyncio.timeout(10):
        await drain(lab, lab.links["wan"])
    report = lab.verify(carried={"wan": (10000, 1000)} if ok else None)
    require(not report["mismatch"], report["mismatch"])
    return dict(
        calls=calls,
        cpu_ns=cpu,
        rss_mib=samples,
        high_water_mib=hwm,
        tx_bytes=tx,
        cache_bytes=cache,
        delivered=delivered,
        ok=ok,
        netlab=report,
    )


def point(arm, link, width, rpm):
    cores, cpus = machine.placement([], 1)
    groups = workload(width)
    os.environ.update(BENCH_AUDIT="1", BENCH_POOL=str(len(groups)))
    shape = LINKS[link]
    with netlab.Lab() as lab, tempfile.TemporaryDirectory(dir=machine.SCRATCH) as tmp:
        root = Path(tmp)
        plan = manifest(root, chain.from_iterable(groups))
        for h in ("edge", "inner"):
            lab.host(h, sysctl=netlab.WAN_ENDS)
        lab.link("wan", "edge", "inner", shape)
        ping = lab.warm()["wan"]
        stack = Stack(
            root,
            cores,
            Path(os.environ["NARROWS_BINS"]),
            1,
            "netem",
            False,
            lab,
            dict(rate_bytes_per_second=shape.there.rate_mbit * 125_000),
        )
        if arm not in ("direct", "narrows"):
            cores["relay0"] += cores.pop("outer")
        peer = Peers(stack, arm, Path(os.environ["RELAY_SOURCES"])) if arm in PROJECTS[1:] else None
        with lab.inside("edge"):
            done = threading.Event()
            busy = []
            thread = threading.Thread(target=machine.sample, args=(cpus, busy, done))
            thread.start()
            try:
                result = asyncio.run(measure(stack, peer, arm, groups, plan, rpm))
            finally:
                done.set()
                thread.join()
        result.update(
            arm=arm,
            profile=link,
            width=width,
            rpm=rpm,
            cores=cores,
            busy=busy,
            busy_cpus=cpus,
            ping=ping,
            seed=SEED,
            plan_sha256=hashlib.sha256(plan.read_bytes()).hexdigest(),
            body_bytes=sum(len(c.body) for c in chain.from_iterable(groups)),
        )
        return result


def achieved(row):
    calls = list(row["calls"].values())
    seconds = max(due + end for due, _, _, end in calls)
    scheduled = len(calls) * 60 / row["rpm"]
    return 60 * sum(c[1] is not None for c in calls) / max(seconds, scheduled)


def sustained(row):
    return row["ok"] and achieved(row) >= 0.95 * row["rpm"]


def end99(row):
    return quantiles(c[3] for c in row["calls"].values() if c[1] is not None)[1]


def sweep(arm, pair):
    """Bracket sustained service with both passes at each offered rate."""
    rate = 960
    rows = pair(arm, "fast", 16, rate)
    while not all(map(sustained, rows)):
        if rate <= 120:
            return
        rate //= 2
        rows = pair(arm, "fast", 16, rate)
    base = sum(map(end99, rows)) / 2
    for _ in range(7):
        rate *= 2
        rows = pair(arm, "fast", 16, rate)
        if not all(row["ok"] for row in rows) or sum(map(end99, rows)) / 2 >= 2 * base:
            break


def suite():
    git = command("git", "rev-parse", "HEAD")
    path = HERE / "results" / f"{now()[:10]}-{git[:12]}-load.jsonl"
    print(path, file=sys.stderr, flush=True)
    os.environ["NARROWS_BINS"] = str(
        Path(
            json.loads(command("cargo", "metadata", "--format-version", "1", "--no-deps"))[
                "target_directory"
            ]
        )
        / "release"
    )
    fingerprints = builds()
    fd = os.environ.get("NARROWS_LOAD_FD")
    records = {}
    if path.exists():
        for row in map(json.loads, path.read_text().splitlines()):
            require(
                row["git"] == git and row["binary_sha256"] == fingerprints.get(row["arm"], {}),
                "mixed builds",
            )
            key = tuple(row[k] for k in ("arm", "profile", "width", "rpm", "rep"))
            require(key not in records, "duplicate point")
            records[key] = row

    def run(arm, profile, width, rpm, rep):
        key = arm, profile, width, rpm, rep
        if key not in records:
            if "BENCH_FREE_GIB" in os.environ:
                require(
                    shutil.disk_usage(HERE).free >= int(os.environ["BENCH_FREE_GIB"]) * 2**30,
                    "disk below requested free space",
                )
            begin = now()
            print(begin, *key, file=sys.stderr, flush=True)
            out = subprocess.check_output(
                [sys.executable, "-B", __file__, arm, profile, str(width), str(rpm)],
                pass_fds=(int(fd),) if fd else (),
            )
            row = json.loads(out)
            row.update(
                utc=begin,
                end_utc=now(),
                git=git,
                revision=PINS.get(arm, git),
                binary_sha256=fingerprints.get(arm, {}),
                rep=rep,
            )
            with path.open("a") as sink:
                print(json.dumps(row, separators=(",", ":"), allow_nan=False), file=sink)
            records[key] = row
            print("ok", row["ok"], "achieved", round(achieved(row)), file=sys.stderr, flush=True)
        return records[key]

    for width in (0, 1, 16, 64):
        for profile in ["fast"] if not width else LINKS:
            for rep in (1, 2):
                for arm in ARMS:
                    run(arm, profile, width, max(1, width) * 60, rep)
    for arm in ARMS:
        sweep(arm, lambda *args: [run(*args, rep) for rep in (1, 2)])
    return int(any(not row["ok"] for row in records.values())) * 2


if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit(suite())
    arm, profile, width, rpm = sys.argv[1:]
    require(arm in ARMS and profile in LINKS, "unknown project or profile")
    print(json.dumps(point(arm, profile, int(width), int(rpm))))
