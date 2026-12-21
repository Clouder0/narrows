"""Quick production-shaped check, part of `just check`: python3 -B bench/check.py [--derive=SIZE] [BIN_DIR]

Two tenants share one relay over a netlab WAN link (10 ms RTT, 0.1% loss,
200 Mbit/s; the outer paced at 25 MB/s). Tenant a first sends twelve
concurrent 1 MiB uploads, the shape that stalled 3c3c48a, then a 100 MB and
a 20 MB request that nearly fill the outer's deadline budget alone. Tenant b
then sends a 60 MB request that fits only its equal share of that budget,
1 MiB uploads and a slow upload. Both send small requests throughout.
Bodies and responses are synthetic; no badjack data.

Passes when every request returns its exact response and netlab finds no
profile mismatch. It fails on 3c3c48a (uploads stall and time out) and
without the equal-share admission rule (b's 60 MB is refused). Takes about
15 s with a debug build (BIN_DIR, default Cargo's target/debug) and writes
about 200 MB under NARROWS_TEST_DIR (default /var/tmp).

With --derive=SIZE (e.g. 640M) the outer and inner set no memory_bytes;
each starts in a user scope of its own with MemoryHigh=SIZE (systemd-run
--user) and derives its budget from it, as under a unit. The driver,
upstream and relay stay outside: in one shared scope, memory.high
throttling of the driver's bodies stalled everything (T-480 review B1). The
relay keeps its budget: it holds each body whole, so the 100 MB request
alone needs 400 MiB of it. SIZE below derive_minimum() (595 MiB) is refused:
the inner's work pool would not hold tenant a's twelve concurrent rebuilds,
and some of them would return 503 inner_rebuild_memory, which is the
capacity of that size, not a regression.
"""

import asyncio
import base64
import hashlib
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory

import netlab
from corpus import Case
import machine
from machine import HOST
from stack import manifest, running

MIB = 1 << 20
# A short RTT lets the outer's measured lane rate, which its deadline
# budget uses, reach the paced 25 MB/s within the first burst.
LINK = netlab.symmetric("check", 10, 0.001, 200)
SETTINGS = dict(
    rate_bytes_per_second=25_000_000,
    # 22 MB may wait ahead of a new upload: the regime where 3c3c48a stalled.
    max_wait_ms=1000,
    large_share_percent=5,
    # The relay's encode pool (13/128 of memory, at most 256 MiB) holds all
    # three large bodies at once.
    memory_bytes=4 << 30,
    max_body_bytes=128 * MIB,
)
TIMEOUT_S = 30  # per socket operation; a stall shows as a timeout
SMALL_S = 0.25


def derive_minimum():
    """The smallest --derive limit, in MiB, at which the inner's work pool
    holds tenant a's twelve concurrent 1 MiB rebuilds (the plan's peak)."""
    # Per rebuild of a large upload: REBUILD and RESPONSE (src/inner/rebuild.rs)
    # and up to four BATCH buffers of 256 KiB queued toward the upstream.
    rebuild = 9 * MIB + 256 * 1024 + 4 * 256 * 1024
    # The store's shared cache of decoded windows charges the same pool:
    # up to eight of CACHED, 2 MiB each (src/store/reader.rs).
    cache = 8 * 2 * MIB
    # The work pool is 20 of 33 shares after 4 MiB of maintenance
    # (src/budget.rs InnerMemory); a derived worker gets half of the limit
    # less 128 MiB (src/bin/narrows/capacity.rs).
    unit = -(-(12 * rebuild + cache) // 20)
    worker = 4 * MIB + 33 * unit
    return -(-(2 * worker + 128 * MIB) // MIB)


def mib(size):
    """A systemd byte size (K, M, G, T suffixes, base 1024) in MiB."""
    scale = dict(K=1 / 1024, M=1, G=1024, T=1 << 20)
    if size[-1:].upper() in scale:
        return float(size[:-1]) * scale[size[-1:].upper()]
    return int(size) / MIB


def body(rng, size, key):
    if size > 8 * MIB:
        # Incompressible, so the wire carries every byte of the backlog.
        return rng.randbytes(size)
    # JSON around base64 noise: compresses like encoded media, not like text.
    head = json.dumps(dict(model="check", stream=True, key=key)).encode()[:-1] + b',"data":"'
    pad = size - len(head) - 2
    return head + base64.b64encode(rng.randbytes(pad * 3 // 4 + 3))[:pad] + b'"}'


def plan(seed=432):
    """(start s, tenant, kind, case) in start order."""
    rng = random.Random(seed)
    rows = []

    def add(at, tenant, kind, size):
        key = f"{tenant}-{kind}-{len(rows):03}"
        reply = tuple(f"data: {key} {i}\n\n".encode() * 32 for i in range(4))
        case = Case(key, f"{tenant}-session", "/v1/messages", body(rng, size, key), reply)
        rows.append((at, tenant, kind, case))

    # Twelve concurrent incompressible 1 MiB uploads of one tenant: 3c3c48a
    # polled only the oldest, and the others' unread bodies filled the relay
    # connection's h2 window (narrows tests/uplink.rs, at the WAN rate).
    for i in range(12):
        add(0.0, "a", "1mib", MIB)
    # a alone nearly fills the deadline budget (119 s at the 5% large share
    # of 25 MB/s, about 134 MB); b's 60 MB then fits only its equal share.
    add(2.0, "a", "100mb", 100_000_000)
    add(2.2, "a", "20mb", 20_000_000)
    add(2.8, "b", "60mb", 60_000_000)
    # b's other uploads while a's backlog drains.
    for i in range(6):
        add(3.0 + i * 0.4, "b", "1mib", MIB)
    add(3.0, "b", "slow", 512 << 10)
    for i in range(int(12 / SMALL_S)):
        for tenant in ("a", "b"):
            add(i * SMALL_S, tenant, "small", rng.randrange(1 << 10, 60 << 10))
    return sorted(rows, key=lambda row: row[0])


def call(port, tenant, kind, case):
    conn = HTTPConnection(HOST, port, timeout=TIMEOUT_S)
    try:
        start = time.monotonic()
        conn.putrequest("POST", case.path)
        for name, value in (
            ("Content-Type", "application/json"),
            ("Content-Length", str(len(case.body))),
            ("x-tenant", tenant),
            ("x-session", case.session),
            ("x-bench", case.key),
        ):
            conn.putheader(name, value)
        conn.endheaders()
        if kind == "slow":
            # A client that trickles its body: 32 KiB every 0.5 s.
            for i in range(0, len(case.body), 32 << 10):
                conn.send(case.body[i : i + (32 << 10)])
                time.sleep(0.5)
        else:
            conn.send(case.body)
        response = conn.getresponse()
        data = response.read()
        ok = response.status == 200 and data == b"".join(case.bursts)
        return dict(ok=ok, status=response.status, seconds=time.monotonic() - start)
    except OSError as error:
        return dict(ok=False, status=type(error).__name__, seconds=time.monotonic() - start)
    finally:
        conn.close()


def drive(port, rows):
    results = [None] * len(rows)
    epoch = time.monotonic()

    def one(i, at, tenant, kind, case):
        time.sleep(max(0, epoch + at - time.monotonic()))
        results[i] = dict(tenant=tenant, kind=kind, key=case.key, **call(port, tenant, kind, case))

    threads = [threading.Thread(target=one, args=(i, *row)) for i, row in enumerate(rows)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return results, time.monotonic() - epoch


def verdict(results, mismatch):
    problems = [
        f"{r['key']}: {r['status']} after {r['seconds']:.1f} s" for r in results if not r["ok"]
    ]
    return problems + [f"profile mismatch: {p}" for p in mismatch]


def table(results):
    rows = {}
    for r in results:
        rows.setdefault((r["tenant"], r["kind"]), []).append(r)
    for (tenant, kind), group in sorted(rows.items()):
        seconds = sorted(r["seconds"] for r in group)
        ok = sum(r["ok"] for r in group)
        print(
            f"{tenant} {kind:6} {ok}/{len(group)} ok  s p50 {seconds[len(seconds) // 2]:.2f}"
            f" max {seconds[-1]:.2f}",
            file=sys.stderr,
        )


async def run(lab, bins, rows, root):
    cores = {role: sorted(os.sched_getaffinity(0)) for role in ("upstream", "outer", "inner")}
    cores["relay0"] = cores["upstream"]
    cases = [row[3] for row in rows]
    async with running(
        manifest(root, cases), root, cores, bins, 1, "netem", False, lab, SETTINGS
    ) as stack:
        log = root / "relay0"
        startup = len(log.read_text().splitlines())  # readiness probes
        results, elapsed = await asyncio.to_thread(drive, stack.relays[0], rows)
        # Why requests failed, as the relay logged it (keys are not logged).
        reasons = {}
        for line in log.read_text().splitlines()[startup:]:
            if line.startswith("narrows: failed ") and "reason=" in line:
                reason = line.split("reason=")[1].split()[0]
                reasons[reason] = reasons.get(reason, 0) + 1
    return results, elapsed, stack.netlab, reasons


def main():
    # SIGTERM unwinds like an error: the stack, the lab and the scratch go.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    args = sys.argv[1:]
    derive = [a.split("=", 1)[1] for a in args if a.startswith("--derive=")]
    args = [a for a in args if not a.startswith("--derive=")]
    if derive:
        if mib(derive[0]) < derive_minimum():
            raise SystemExit(
                f"--derive={derive[0]}: below {derive_minimum()}M the inner's work pool cannot"
                " hold this plan's twelve concurrent 1 MiB rebuilds, so some return 503"
                " inner_rebuild_memory. That is the capacity of the size, not a regression."
            )
        SETTINGS.update(outer_memory_bytes=None, inner_memory_bytes=None, memory_high=derive[0])
    if args:
        bins = Path(args[0]).resolve()
    else:
        metadata = subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"]
        )
        bins = Path(json.loads(metadata)["target_directory"]) / "debug"
    binary = bins / "narrows"
    if not binary.exists():
        raise SystemExit(f"no {binary}: build it first")
    rows = plan()
    started = time.monotonic()
    try:
        with (
            netlab.Lab() as lab,
            TemporaryDirectory(dir=machine.SCRATCH) as root,
        ):
            for host in ("edge", "inner"):
                lab.host(host, sysctl=netlab.WAN_ENDS)
            lab.link("wan", "edge", "inner", LINK)
            ping = lab.warm()["wan"]
            with lab.inside("edge"):
                results, elapsed, report, reasons = asyncio.run(run(lab, bins, rows, Path(root)))
    except netlab.LabError as error:
        raise SystemExit(f"netlab: {error}") from None
    table(results)
    problems = verdict(results, report["mismatch"])
    print(
        json.dumps(
            dict(
                binary=hashlib.sha256(binary.read_bytes()).hexdigest(),
                ping=ping,
                drive_s=round(elapsed, 1),
                total_s=round(time.monotonic() - started, 1),
                requests=len(results),
                relay_failures=reasons,
                wan=report["wan"],
                problems=problems,
            )
        )
    )
    for problem in problems:
        print("FAIL", problem, file=sys.stderr)
    if problems:
        print("relay failure reasons", reasons, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
