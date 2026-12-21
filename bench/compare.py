"""Compare four paths over the same netem profile. See comparison.md."""

import asyncio
import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
import threading
from compression import zstd
from contextlib import AsyncExitStack
from itertools import chain
from pathlib import Path

import machine
import netlab
from corpus import SHAPES, session
from run import command, drive, now
from stack import HERE, Stack, manifest
from wire import require

PROFILES = {
    "link": netlab.symmetric("link", 50, rate_mbit=30),
    "loss": netlab.symmetric("loss", 150, loss=0.01, rate_mbit=10),
}
ARMS = ("direct", "zstd", "dictionary", "narrows")
SEED, RPM = 335, 300


async def start(stack, plan, arm):
    if arm == "narrows":
        await stack.start(plan)
        return machine.HOST, stack.relays[0]
    remote = stack.lab.addr("wan", "inner")
    bind = remote if arm == "direct" else machine.HOST
    server = await stack.launch(
        "upstream", sys.executable, "-B", HERE / "upstream.py", plan, bind, inner=True
    )
    port = await server()
    if arm != "direct":
        proxy = sys.executable, "-B", HERE / "baseline.py"
        far = await stack.launch(
            "far", *proxy, "far", arm, remote, str(port), inner=True, cores="inner"
        )
        edge = await stack.launch(
            "edge", *proxy, "edge", arm, remote, str(await far()), cores="relay0"
        )
        port = await edge()
    stack.pids = {name: child.pid for name, child in stack.children.items()}
    return bind, port


async def measure(stack, plan, sessions, arm):
    async with AsyncExitStack() as stack.cleanup:
        async with asyncio.timeout(30):
            host, port = await start(stack, plan, arm)
        lab = stack.lab
        link = lab.links["wan"]
        # Count at sender TX before random loss. Use the very same snapshots
        # as verify(), including ACKs, retransmissions and transport headers.
        link.base = before = lab.snapshot(link)
        pids = dict(stack.pids, driver=os.getpid())
        cpu = {k: machine.cpu_time(pid) for k, pid in pids.items()}
        samples = await drive([port], sessions, RPM, host=host)
        cpu = {k: machine.cpu_time(pid) - cpu[k] for k, pid in pids.items()}
        report = lab.verify(carried={"wan": (100_000, 100_000)})
        require(not report["mismatch"], report["mismatch"])
        for way in ("there", "back"):
            report["wan"][way]["tx_bytes"] = (
                link.base[way]["sent"]["bytes"] - before[way]["sent"]["bytes"]
            )
        t0 = min(s[0] for s in chain.from_iterable(samples))
        calls = {
            case.key: [t - t0, first, end]
            for cases, times in zip(sessions, samples, strict=True)
            for case, (t, first, end, _) in zip(cases, times, strict=True)
        }
        hits = None
        if arm == "narrows":
            hits = (await stack.logs(len(calls)))[0]["hits"]
        elif arm != "direct":
            entries = (stack.root / "far").read_text().splitlines()
            require(len(entries) == len(calls) and set(entries) <= {"plain", "hit"}, entries)
            if arm == "dictionary":
                hits = entries.count("hit")
                require(hits == len(calls) - len(sessions), "missed a previous body")
        stack.check()
        return dict(calls_s=calls, cpu_ns=cpu, hits=hits, netlab=report)


def one(profile, arm, bins):
    cores, cpus = machine.placement([], 1)
    sessions = [list(session(SEED, 0, shape)) for shape in SHAPES]
    with netlab.Lab() as lab, tempfile.TemporaryDirectory(dir=machine.SCRATCH) as tmp:
        root = Path(tmp)
        plan = manifest(root, chain.from_iterable(sessions))
        for name in ("edge", "inner"):
            lab.host(name, sysctl=netlab.WAN_ENDS)
        shape = PROFILES[profile]
        lab.link("wan", "edge", "inner", shape)
        ping = lab.warm()["wan"]
        settings = dict(rate_bytes_per_second=shape.there.rate_mbit * 125_000)
        stack = Stack(root, cores, bins, 1, "netem", False, lab, settings)
        with lab.inside("edge"):
            done = threading.Event()
            busy = []
            sampler = threading.Thread(target=machine.sample, args=(cpus, busy, done))
            sampler.start()
            try:
                result = asyncio.run(measure(stack, plan, sessions, arm))
            except BaseException:
                for role in stack.children:
                    print(role, (root / role).read_text()[-500:], file=sys.stderr)
                raise
            finally:
                done.set()
                sampler.join()
        return dict(
            result,
            arm=arm,
            profile=profile,
            ping=ping,
            cores=cores,
            busy_cpus=cpus,
            busy=busy,
            plan_sha256=hashlib.sha256(plan.read_bytes()).hexdigest(),
            request_bytes=sum(len(c.body) for c in chain.from_iterable(sessions)),
        )


def compare(profile):
    bins = (
        Path(
            json.loads(command("cargo", "metadata", "--format-version", "1", "--no-deps"))[
                "target_directory"
            ]
        )
        / "release"
    )
    git = command("git", "rev-parse", "HEAD")
    path = HERE / "results" / f"{now()[:10]}-{git[:12]}-compare-{profile}.jsonl"
    facts = dict(
        git=git,
        kernel=platform.release(),
        python=platform.python_version(),
        cpu=next(
            line.split(":")[1].strip()
            for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")
        ),
        zstd=zstd.zstd_version,
        seed=SEED,
        rpm=RPM,
        binary_sha256=hashlib.sha256((bins / "narrows").read_bytes()).hexdigest(),
    )
    print(path, file=sys.stderr)
    fd = os.environ.get("NARROWS_LOAD_FD")
    for i in range(3):
        for arm in ARMS:
            start = now()
            print(start, profile, i + 1, arm, file=sys.stderr, flush=True)
            # New namespaces for each pass, so even late retransmissions from
            # tearing down the preceding stack cannot enter its counters.
            row = json.loads(
                subprocess.check_output(
                    [sys.executable, "-B", __file__, profile, arm, bins],
                    pass_fds=(int(fd),) if fd else (),
                )
            )
            row.update(facts, utc=start, end_utc=now(), round=i + 1)
            with path.open("a") as out:
                print(json.dumps(row, separators=(",", ":"), allow_nan=False), file=out)


if __name__ == "__main__":
    if len(sys.argv) == 4:
        print(json.dumps(one(sys.argv[1], sys.argv[2], Path(sys.argv[3]))))
    elif len(sys.argv) == 2 and sys.argv[1] in PROFILES:
        compare(sys.argv[1])
    else:
        sys.exit("usage: python3 -B bench/compare.py link|loss")
