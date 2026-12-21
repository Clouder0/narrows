"""Run the pinned two-ended relays. See comparison.md for prerequisites."""

import asyncio
import hashlib
import http.client
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import AsyncExitStack
from itertools import chain
from pathlib import Path

import machine
import netlab
from compare import PROFILES, RPM, SEED
from corpus import SHAPES, session
from corpus.branches import branches
from peers import DOMAIN, EDGE, PROJECTS, Peers
from run import call, command, drive, now
from stack import HERE, Stack, manifest, probe, stop
from wire import require


async def replace_inner(stack):
    await stop(stack.children.pop("inner"), stack.store)
    stack.store.rename(stack.root / "retired")
    stack.store.mkdir(mode=0o700)
    await stack.launch("inner", stack.bins / "narrows", "inner", "inner.toml", inner=True)
    while (
        (stack.root / "inner").read_text().count(" online") < 2
        or "ready in" not in (stack.root / "inner").read_text()
        or not await asyncio.to_thread(probe, stack.relays[0])
    ):
        stack.check()
        await asyncio.sleep(0.02)
    pid = stack.pids["inner"] = stack.children["inner"].pid
    (worker,) = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
    stack.pids["worker"] = int(worker)


async def drain(lab, link):
    previous = None
    while True:
        sample = lab.snapshot(link)
        counts = [sample[d]["sent"]["packets"] for d in ("there", "back")]
        if counts == previous and not any(
            q.get("qlen", 0) for d in ("there", "back") for q in sample[d]["router"]
        ):
            return
        previous = counts
        await asyncio.sleep(0.02)


def clocks(stack):
    return {k: machine.cpu_time(pid) for k, pid in dict(stack.pids, driver=os.getpid()).items()}


async def measure(stack, peer, plan, phases, linear):
    async with AsyncExitStack() as stack.cleanup:
        async with asyncio.timeout(60):
            if peer:
                await peer.start(plan)
            else:
                await stack.start(plan, wan_tls=True)
        lab = stack.lab
        link = lab.links["wan"]
        before = lab.snapshot(link)
        summary = []
        total = 0
        last = [0, 0]
        for index, groups in enumerate(phases):
            restart = None
            if index:
                start = time.monotonic()
                async with asyncio.timeout(45):
                    await (peer.restart() if peer else replace_inner(stack))
                restart = time.monotonic() - start
            cases = list(chain.from_iterable(groups))
            calls, errors = {}, {}

            def send(port, case, host=machine.HOST):
                if errors and not index:
                    return None
                extra = {
                    "Host": DOMAIN,
                    "Accept-Encoding": "gzip",
                    "x-session-id": case.session,
                    "Authorization": "Bearer fixture",
                }
                try:
                    conn = peer.connection() if peer else None
                    result = call(port, case, host, connection=conn, extra=extra)
                    calls[case.key] = result[:3]
                    return result
                except (ValueError, OSError, EOFError, http.client.HTTPException) as error:
                    errors[case.key] = (
                        str(error)
                        if type(error) is ValueError and str(error).startswith(case.key + ": ")
                        else type(error).__name__
                    )
                    return None

            port = EDGE if peer else stack.relays[0]
            prior = clocks(stack)
            if linear:
                await drive([port], groups, RPM, client=send)
            else:
                for group in groups:
                    await asyncio.gather(*(asyncio.to_thread(send, port, c) for c in group))
                    if errors and not index:
                        break
            cpu = {k: n - prior[k] for k, n in clocks(stack).items()}
            after = lab.snapshot(link)
            tx = {
                way: after[way]["sent"]["bytes"] - before[way]["sent"]["bytes"]
                for way in ("there", "back")
            }
            before = after
            total += len(cases)
            epoch = min((c[0] for c in calls.values()), default=0)
            row = dict(
                calls_s={k: [t - epoch, first, end] for k, (t, first, end) in calls.items()},
                errors=errors,
                cpu_ns=cpu,
                tx_bytes=tx,
                restart_s=restart,
            )
            summary.append(row)
            if errors and not index:
                break
            require(min(tx.values()) > 10000, "empty link")
            if peer:
                hits, resends = peer.counters(total)
                if peer.arm == "tokzip":
                    row["repair_frames"] = (stack.root / "far").read_text().count("[RELAY-428]")
            else:
                (log,) = await stack.logs(total)
                hits, resends = log["hits"], log["full_resends"]
            if peer and peer.arm == "claude-tx-saver":
                # No hit counter. Count confirmed common first chunks only.
                # A cut occurs by 32 KiB. Only earlier completed turns qualify.
                seen = set()
                successes = 0
                batches = zip(*groups, strict=True) if linear else groups
                for batch in batches:
                    prefixes = [c.body[:32768] for c in batch if c.key in calls]
                    successes += sum(p in seen for p in prefixes)
                    seen.update(prefixes)
                row["prefix_lower_bound"] = successes if resends - last[1] == index else None
            if peer and peer.arm in ("llm-dedup-relay", "reply9842"):
                row.update(hits=hits, full_resends=resends)
            else:
                row.update(
                    hits=None if hits is None else hits - last[0], full_resends=resends - last[1]
                )
                last = [hits, resends]
            stack.check()

        verified = (stack.root / "upstream").read_text().splitlines()
        keys = sorted(c.key for groups in phases for group in groups for c in group)
        delivered = sorted(k for row in summary for k in row["calls_s"])
        passed = sorted(verified) == keys == delivered and all(not row["errors"] for row in summary)
        require(all(k in keys or k.startswith("INVALID ") for k in verified), "fixture error")
    # Stop all producers before testing for quiescence. Narrows emits
    # periodic control traffic even while no user requests are in flight.
    # The interface and qdisc reads in verify() are sequential. On a
    # short pass even a single late burst between reads can invalidate
    # the profile. Wait for the pipeline to empty outside the timed TX
    # snapshots. Never retry or suppress a failed network check.
    async with asyncio.timeout(10):
        await drain(lab, link)
    report = lab.verify(carried={"wan": (10000, 10000)} if passed else None)
    require(not report["mismatch"], report["mismatch"])
    return dict(phases=summary, passed=passed, verified=verified, netlab=report)


def one(name, profile, arm):
    os.environ["BENCH_AUDIT"] = "1"
    cores, cpus = machine.placement([], 1)
    linear = name == "linear"
    phases = [[list(session(SEED, 0, shape)) for shape in SHAPES]] if linear else branches(SEED)
    shape = PROFILES[profile]
    external = Path(os.environ["RELAY_SOURCES"]).resolve()
    bins = Path(os.environ["NARROWS_BINS"]).resolve()
    with netlab.Lab() as lab, tempfile.TemporaryDirectory(dir=machine.SCRATCH) as tmp:
        root = Path(tmp)
        plan = manifest(root, (c for groups in phases for group in groups for c in group))
        for host in ("edge", "inner"):
            lab.host(host, sysctl=netlab.WAN_ENDS)
        lab.link("wan", "edge", "inner", shape)
        ping = lab.warm()["wan"]
        stack = Stack(
            root,
            cores,
            bins,
            1,
            "netem",
            False,
            lab,
            dict(rate_bytes_per_second=shape.there.rate_mbit * 125_000),
        )
        if arm != "narrows":
            cores["relay0"] += cores.pop("outer")
        peer = None if arm == "narrows" else Peers(stack, arm, external)
        done = threading.Event()
        busy = []
        with lab.inside("edge"):
            sampler = threading.Thread(target=machine.sample, args=(cpus, busy, done))
            sampler.start()
            try:
                row = asyncio.run(measure(stack, peer, plan, phases, linear))
            finally:
                done.set()
                sampler.join()
        row.update(
            arm=arm,
            profile=profile,
            corpus=name,
            seed=SEED,
            ping=ping,
            cores=cores,
            busy_cpus=cpus,
            busy=busy,
            plan_sha256=hashlib.sha256(plan.read_bytes()).hexdigest(),
        )
        return row


PINS = {
    "reply9842": "fd7ebaa323bb26c53e1f120d017919b4e74d4564",
    "portway": "2490a97ae36f8b60c85e60ada9bfa86352895fd1",
    "tokzip": "7111119e77870d9a4ab89d9c978f6e7d95cd12e7",
    "claude-tx-saver": "a705c184aad3cc46e8b90013b0ad2868fb821c65",
    "ctx-delta-relay": "a3390afe7c5536a6b0f1b1e98e8b5eb212bdd041",
    "llm-dedup-relay": "410b70ceafb5a8a0cda0d8c9b564b014ba96a9a0",
    "magpie": "f6d5f6f0cf9f27937165b0674e0c38ff4d387947",
}


def builds():
    fingerprints = {}
    for arm in PROJECTS:
        if arm == "narrows":
            files = [Path(os.environ["NARROWS_BINS"]) / "narrows"]
        else:
            src = Path(os.environ["RELAY_SOURCES"]) / arm
            require(
                command("git", "-C", src, "rev-parse", "HEAD") == PINS[arm],
                f"wrong revision: {arm}",
            )
            require(
                not command("git", "-C", src, "status", "--short", "-uno"),
                f"modified source: {arm}",
            )
            if arm == "llm-dedup-relay":
                files = [
                    src / "client/dedup_relay.py",
                    src / "server/dedup_svc.py",
                    Path(shutil.which("caddy")),
                ]
            else:
                files = sorted((src / "bin").iterdir())
        fingerprints[arm] = {
            file.name: hashlib.sha256(file.read_bytes()).hexdigest() for file in files
        }
    return fingerprints


def run(name, profile):
    git = command("git", "rev-parse", "HEAD")
    path = HERE / "results" / f"{now()[:10]}-{git[:12]}-{name}-{profile}.jsonl"
    print(path, file=sys.stderr)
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
    failed = False
    saved = list(map(json.loads, path.read_text().splitlines())) if path.exists() else []
    for r in range(1, 4):
        for arm in PROJECTS:
            i = (r - 1) * len(PROJECTS) + PROJECTS.index(arm)
            if i < len(saved):
                old = saved[i]
                require(
                    (old["git"], old["round"], old["arm"], old["binary_sha256"])
                    == (git, r, arm, fingerprints[arm]),
                    "incompatible unfinished comparison",
                )
                failed |= not old["passed"]
                continue
            if "BENCH_FREE_GIB" in os.environ:
                require(
                    shutil.disk_usage(HERE).free >= int(os.environ["BENCH_FREE_GIB"]) * 2**30,
                    "disk below requested free space",
                )
            start = now()
            print(start, r, name, profile, arm, file=sys.stderr, flush=True)
            data = subprocess.check_output(
                [sys.executable, "-B", __file__, name, profile, arm],
                pass_fds=(int(fd),) if fd else (),
            )
            row = json.loads(data)
            row.update(
                utc=start,
                end_utc=now(),
                git=git,
                revision=PINS.get(arm, git),
                binary_sha256=fingerprints[arm],
                round=r,
                python=platform.python_version(),
                kernel=platform.release(),
            )
            with path.open("a") as out:
                print(json.dumps(row, separators=(",", ":"), allow_nan=False), file=out)
            if not row["passed"]:
                failed = True
                print("FAILED delivery", arm, [p["errors"] for p in row["phases"]], file=sys.stderr)

    return 2 if failed else 0


if __name__ == "__main__":
    if (
        len(sys.argv) not in (3, 4)
        or sys.argv[1] not in ("linear", "branches")
        or sys.argv[2] not in PROFILES
    ):
        sys.exit("usage: projects.py linear|branches link|loss")
    if len(sys.argv) == 4:
        require(sys.argv[3] in PROJECTS, "unknown arm")
        print(json.dumps(one(*sys.argv[1:])))
    else:
        sys.exit(run(*sys.argv[1:]))
