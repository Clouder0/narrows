"""Linux placement, isolation and process measurements."""

import asyncio
import json
import os
import shutil
import struct
import subprocess
import sys
import time
from pathlib import Path
from statistics import mean

from wire import require

LOCK = Path.home() / "GitRepos/badjack/tools/loadlock"
HOST = "127.0.0.1"
SCRATCH = Path("/var/tmp/badjack-narrows-bench" if LOCK.exists() else "/var/tmp")


def cpus(spec):
    result = []
    for span in spec.split(","):
        first, _, last = span.partition("-")
        result.extend(range(int(first), int(last or first) + 1))
    return result


def placement(options, count):
    allowed = os.sched_getaffinity(0)
    if LOCK.exists():
        allowed &= set(cpus(subprocess.check_output([LOCK, "cpus", "load"], text=True).strip()))
    physical = {}
    for cpu in sorted(allowed):
        siblings = cpus(
            Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text()
        )
        physical[cpu] = tuple(siblings)
    roles = ["driver", "upstream", "outer", "inner"] + [f"relay{i}" for i in range(count)]
    chosen = {}
    reserved = set()

    def assign(role, ids):
        require(role in roles and role not in chosen and ids, f"invalid role: {role}")
        for cpu in ids:
            require(
                cpu in allowed and physical[cpu] not in reserved,
                f"unavailable or shared core: {cpu}",
            )
            reserved.add(physical[cpu])
        chosen[role] = ids

    for option in options:
        role, spec = option.split("=")
        assign(role, cpus(spec))
    for role in roles:
        if role not in chosen:
            assign(role, [next((c for c in physical if physical[c] not in reserved), -1)])
    print(f"cores {chosen}", file=sys.stderr)
    os.sched_setaffinity(0, chosen["driver"])
    return chosen, sorted(set().union(*physical.values()))


def busy(cpus):
    lines = Path("/proc/stat").read_text().splitlines()
    values = []
    for cpu in cpus:
        label, *fields = lines[cpu + 1].split()
        require(label == f"cpu{cpu}", "missing CPU")
        ticks = list(map(int, fields[:8]))
        values.append((sum(ticks), ticks[3] + ticks[4]))
    return values


def sample(cpus, rows, done):
    previous = busy(cpus)
    while True:
        finished = done.wait(1)
        current = busy(cpus)
        rows.append(
            [round(time.time(), 3)]
            + [
                round(100 * (1 - (d - b) / (c - a)), 1) if c > a else None
                for (a, b), (c, d) in zip(previous, current, strict=True)
            ]
        )
        if finished:
            return
        previous = current


def cpu_time(pid):
    # Linux MAKE_PROCESS_CPUCLOCK(pid, CPUCLOCK_SCHED), all threads.
    return time.clock_gettime_ns((~pid << 3) | 2)


def rss(pid):
    return (
        int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 2**20
    )


async def monitor(pids, samples):
    while True:
        samples.append({role: rss(pid) for role, pid in pids.items()})
        await asyncio.sleep(0.05)


def resources(pids, start, samples, n, relays):
    rows = {}
    for role, pid in pids.items():
        seconds = (cpu_time(pid) - start[role]) / 1e9
        usage = [s[role] for s in samples]
        require(seconds > 0 and min(usage) > 0, "missing process measurement")
        calls = n // relays if role.startswith("relay") else n
        rows[role] = dict(
            cpu_s=seconds,
            cpu_s_1k=1000 * seconds / calls,
            rss_mean_MiB=mean(usage),
            rss_peak_MiB=max(usage),
        )
    return rows


def journal(directory, n):
    # Count appended records, not fallocate capacity or page-cache writeback.
    total = versions = touches = 0
    for path in directory.glob("*.log"):
        with path.open("rb") as f:
            while header := f.read(16):
                if not any(header):
                    break
                _, tag, length, raw = struct.unpack("<I4sII", header)
                require(
                    tag in (b"OL1D", b"OL1V", b"OL1T") and 0 < length <= raw <= 1 << 20,
                    "bad journal record",
                )
                if tag == b"OL1T":
                    touches += length + 16
                else:
                    total += length + 16
                versions += tag == b"OL1V"
                f.seek(length, 1)
    require(versions == n, "missing journal versions")
    return total, touches


def netem():
    # Probe ONLY in a throw-away user + network namespace. Never touch host lo.
    if all(shutil.which(tool) for tool in ("unshare", "ip", "tc")):
        result = subprocess.run(
            [
                "unshare",
                "-Urn",
                "sh",
                "-ec",
                "ip link set lo up; tc qdisc add dev lo root netem delay 25ms rate 30mbit",
            ],
            capture_output=True,
            check=False,
        )
        if result.returncode == 0:
            return True
        print(result.stderr.decode(), file=sys.stderr)
    print("no private tc netem available, using in-process pacer", file=sys.stderr)
    return False


def shape(port):
    # One prio band per WAN direction. All other traffic stays on band 1.
    def tc(*args):
        subprocess.run(["tc", *args], check=True)

    tc(
        "qdisc",
        "add",
        "dev",
        "lo",
        "root",
        "handle",
        "1:",
        "prio",
        "bands",
        "3",
        "priomap",
        *(["0"] * 16),
    )
    for band, field in (("2", "sport"), ("3", "dport")):
        tc(
            "qdisc",
            "add",
            "dev",
            "lo",
            "parent",
            "1:" + band,
            "handle",
            band + "0:",
            "netem",
            "delay",
            "25ms",
            "rate",
            "30mbit",
        )
        tc(
            "filter",
            "add",
            "dev",
            "lo",
            "parent",
            "1:",
            "protocol",
            "ip",
            "prio",
            band,
            "u32",
            "match",
            "ip",
            field,
            str(port),
            "0xffff",
            "flowid",
            "1:" + band,
        )


def isolate():
    uid, gid = os.getuid(), os.getgid()
    os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNET)
    Path("/proc/self/setgroups").write_text("deny")
    Path("/proc/self/uid_map").write_text(f"0 {uid} 1")
    Path("/proc/self/gid_map").write_text(f"0 {gid} 1")
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)


def check_netem():
    stats = json.loads(subprocess.check_output(["tc", "-j", "-s", "qdisc", "show", "dev", "lo"]))
    bands = [q for q in stats if q["kind"] == "netem"]
    require(len(bands) == 2 and all(q["bytes"] > 0 for q in bands), "missing shaped traffic")
