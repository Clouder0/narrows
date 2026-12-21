"""Per-role CPU per byte, per event and per request, optionally with call stacks.

Run under the host load lock after `cargo build --release --bin narrows`:

    python3 -B bench/profile/profile.py SHAPE [--bins DIR] [--out DIR] [--perf | --strace]

SHAPE is one of:
  upload  5 cold 32 MiB bodies of generated code, one at a time, short replies
  hits    corpus sessions (cc, codex, image; 2 each, 32 turns), mostly COPY
  small   2,999 cold 32 KiB bodies, 8 concurrent, 32 events per reply
  long    31 replies at once, 2,052 SSE events each, one HTTP chunk every 4 ms
  sparse  2 replies at once, so events mostly travel alone

Without a mode flag it reads each role's CPU clock, faults and context
switches around the measured window (after any warm-up call; the relay
log totals in the JSON include it) and prints them per MB of request body,
per event and per request. --perf reruns this script under one `perf record
-g` (cpu-clock, user and kernel; perf_event_mlock_kb leaves room for only one
unprivileged recorder), which samples every process it starts but only
during the measured window; `stacks.py` assigns samples to roles by pid and
to stages by stack. For stacks, build a copy with frame pointers and line
tables (`CARGO_TARGET_DIR=DIR RUSTFLAGS="-C force-frame-pointers=yes"
CARGO_PROFILE_RELEASE_DEBUG=line-tables-only cargo build --release --bin
narrows`) and pass `--bins DIR/release`. --strace starts each narrows process
under `strace -f -c` (the inner's file includes its worker); those counts
cover the whole process lifetime, including startup. Both start the
processes: narrows marks itself non-dumpable, so a profiler cannot attach.
"""

import argparse
import asyncio
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import machine  # noqa: E402
from corpus import Case, code, encode, session  # noqa: E402
from run import call  # noqa: E402
from stack import Stack, manifest, running  # noqa: E402


def sse(tag, **fields):
    return b"event: " + tag.encode() + b"\ndata: " + encode(dict(type=tag, **fields)) + b"\n\n"


def body(rng, size):
    return encode(dict(model="bench", stream=True, messages=[dict(role="user", content=code(rng, size))]))


def long_case(i, events=2048):
    # One event per upstream chunk; the fixture sleeps 4 ms between chunks.
    rng = random.Random(f"long/{i}")
    text = code(rng, 16 * events)
    start = dict(id=f"m{i}", type="message", role="assistant", content=[])
    pieces = [
        sse("message_start", message=start),
        sse("content_block_start", index=0, content_block=dict(type="text", text="")),
    ]
    for j in range(events):
        delta = dict(type="text_delta", text=text[16 * j : 16 * j + 16])
        pieces.append(sse("content_block_delta", index=0, delta=delta))
    pieces += [sse("content_block_stop", index=0), sse("message_stop")]
    return Case(f"long-{i}", f"long-{i}", "/v1/messages", body(rng, 32 << 10), tuple(pieces))


def upload_case(i):
    rng = random.Random(f"upload/{i}")
    return Case(f"up-{i}", f"up-{i}", "/v1/messages", body(rng, 32 << 20), (sse("message_stop"),))


def small_case(i):
    rng = random.Random(f"small/{i}")
    events = b"".join(
        sse("content_block_delta", index=0, delta=dict(type="text_delta", text=f"tok{j:04}"))
        for j in range(32)
    )
    return Case(f"small-{i}", f"small-{i}", "/v1/messages", body(rng, 32 << 10), (events,))


# Each shape: sessions (lists run in order), whether the first case only
# warms the stack, and how many sessions run at once.
SHAPES = {
    "upload": lambda: ([[upload_case(i)] for i in range(6)], True, 1),
    "hits": lambda: (
        [list(session(335, i, s)) for s in ("cc", "codex", "image") for i in range(2)],
        False,
        6,
    ),
    "small": lambda: ([[small_case(i)] for i in range(3000)], True, 8),
    "long": lambda: ([[long_case(i)] for i in range(32)], True, 32),
    "sparse": lambda: ([[long_case(i)] for i in range(3)], True, 2),
}


def counters(pid):
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    switches = 0
    for task in Path(f"/proc/{pid}/task").iterdir():
        try:
            lines = (task / "status").read_text().splitlines()
        except FileNotFoundError:
            continue
        switches += sum(
            int(line.split()[1]) for line in lines if line.startswith("voluntary_ctxt_switches")
        )
    return dict(cpu_ns=machine.cpu_time(pid), minflt=int(stat[7]), switches=switches)


def child(pid):
    (only,) = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
    return int(only)


async def measure(args, cases, sessions, warm, concurrency, out):
    original = Stack.launch

    async def launch(self, role, *cmd, cores=None, inner=False):
        if str(cmd[0]).endswith("/narrows") and args.strace:
            path = out / f"{args.shape}.{role}.strace"
            cmd = ("strace", "--kill-on-exit", "-f", "-c", "-o", str(path), *cmd)
        return await original(self, role, *cmd, cores=cores, inner=inner)

    Stack.launch = launch
    with tempfile.TemporaryDirectory(dir=machine.SCRATCH) as tmp:
        root = Path(tmp)
        plan = manifest(root, cases)
        (root / "s").mkdir()
        cores, _ = args.placement
        async with running(plan, root / "s", cores, args.bins, 1, None, False, None) as stack:
            port = stack.relays[0]
            if warm:
                await asyncio.to_thread(call, port, sessions[0][0])
                sessions = sessions[1:]
            pids = {r: p for r, p in stack.pids.items() if r != "upstream"}
            if args.strace:
                # The wrapper is the launched child; narrows is its child.
                pids = {r: child(stack.children[r].pid) for r in ("outer", "inner", "relay0")}
                pids["worker"] = child(pids["inner"])
            control = open(os.environ["NARROWS_PROFILE_CONTROL"], "w") if args.perf else None
            if control:
                control.write("enable\n")
                control.flush()
            before = {r: counters(p) for r, p in pids.items()}
            start = time.monotonic()
            gate = asyncio.Semaphore(concurrency)

            async def run(cases):
                async with gate:
                    for case in cases:
                        await asyncio.to_thread(call, port, case)

            await asyncio.gather(*(run(s) for s in sessions))
            elapsed = time.monotonic() - start
            after = {r: counters(p) for r, p in pids.items()}
            if control:
                control.write("disable\n")
                control.close()
            logs = await stack.logs(len(cases))
            if args.strace:
                # Stop narrows itself so each wrapper writes its data and exits.
                for role in ("relay0", "outer", "inner"):
                    os.kill(pids[role], 15)
                for role in ("relay0", "outer", "inner"):
                    async with asyncio.timeout(10):
                        await stack.children[role].wait()
    Stack.launch = original
    done = [c for s in sessions for c in s]
    roles = {r: {k: after[r][k] - before[r][k] for k in after[r]} for r in pids}
    return dict(
        shape=args.shape,
        requests=len(done),
        up_bytes=sum(len(c.body) for c in done),
        events=sum(b"".join(c.bursts).count(b"\n\n") for c in done),
        elapsed_s=elapsed,
        pids=pids,
        logs=logs,
        roles=roles,
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shape", choices=SHAPES)
    parser.add_argument("--bins", type=Path, help="directory holding narrows (default: target/release)")
    parser.add_argument("--out", type=Path, default=Path(machine.SCRATCH) / "narrows-profile")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--perf", action="store_true")
    mode.add_argument("--strace", action="store_true")
    args = parser.parse_args()
    if args.bins is not None:
        args.bins = args.bins.resolve()  # the stack starts roles in a scratch cwd
    args.out.mkdir(parents=True, exist_ok=True)
    if args.perf and "NARROWS_PROFILE_CONTROL" not in os.environ:
        # One perf for the whole run: perf_event_mlock_kb (516 KiB by
        # default) leaves no room for a second unprivileged recorder.
        control = args.out / f"{args.shape}.ctl"
        control.unlink(missing_ok=True)
        os.mkfifo(control)
        os.environ["NARROWS_PROFILE_CONTROL"] = str(control)
        data = args.out / f"{args.shape}.perf.data"
        perf = ["perf", "record", "-q", "-e", "cpu-clock", "-F", "2999", "-g", "-D", "-1",
                "--control", f"fifo:{control}", "-o", str(data), "--"]
        fd = os.environ.get("NARROWS_LOAD_FD")
        sys.exit(subprocess.run([*perf, sys.executable, "-B", *sys.argv],
                                pass_fds=(int(fd),) if fd else ()).returncode)
    if args.bins is None:
        target = json.loads(
            subprocess.check_output(["cargo", "metadata", "--format-version", "1", "--no-deps"])
        )["target_directory"]
        args.bins = Path(target) / "release"
    args.placement = machine.placement([], 1)
    _, cpus = args.placement
    sessions, warm, concurrency = SHAPES[args.shape]()
    cases = [c for s in sessions for c in s]
    done, busy = threading.Event(), []
    sampler = threading.Thread(target=machine.sample, args=(cpus, busy, done), daemon=True)
    sampler.start()

    async def go():
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=40))
        return await measure(args, cases, sessions, warm, concurrency, args.out)

    try:
        result = asyncio.run(go())
    finally:
        done.set()
        sampler.join()
    result["busy"] = {
        cpu: round(sum(row[i + 1] or 0 for row in busy) / max(1, len(busy)), 1)
        for i, cpu in enumerate(cpus)
    }
    suffix = ".perf" if args.perf else ".strace" if args.strace else ""
    (args.out / f"{args.shape}{suffix}.json").write_text(json.dumps(result, indent=1))
    mb, n, events = result["up_bytes"] / 1e6, result["requests"], result["events"]
    print(f"{args.shape}: {n} requests, {mb:.1f} MB up, {events} events, {result['elapsed_s']:.2f} s")
    print(f"busy % per CPU (others' load included): {result['busy']}")
    print(f"{'role':7} {'core-ms':>8} {'ms/MB':>7} {'µs/event':>9} {'ms/req':>7} {'minflt':>7} {'switches':>8}")
    for role, d in result["roles"].items():
        ms = d["cpu_ns"] / 1e6
        print(
            f"{role:7} {ms:8.1f} {ms / mb:7.3f} {1000 * ms / events:9.2f} {ms / n:7.3f}"
            f" {d['minflt']:7} {d['switches']:8}"
        )


if __name__ == "__main__":
    main()
