"""Sample an embedded relay uploading a file. Run python3 -B bench/source.py
under the load lock after cargo test --release --test source --no-run.
"""

import asyncio
import hashlib
import json
import os
import random
import subprocess
import tempfile
import threading
from pathlib import Path

import machine
import netlab
from stack import running


async def measure(root, lab, cores, binary, bins):
    rng = random.Random(335)
    cases = {}
    for key, size in (("warm", 1 << 20), ("measured", 100_000_000)):
        digest = hashlib.sha256()
        with (root / key).open("wb") as f:
            while size:
                block = rng.randbytes(min(65536, size)).replace(b'"', b'_')
                f.write(block)
                digest.update(block)
                size -= len(block)
        cases[key] = ["/upload", digest.hexdigest(), ["verified"]]
    plan = root / "cases.json"
    plan.write_text(json.dumps(cases))
    async with running(plan, root, cores, bins, 0, "netem", False, lab) as stack:
        await stack.launch(
            "client", "env", f"OUTER=127.0.0.1:{stack.relay_port}",
            f"TARGET=127.0.0.1:{stack.target}", binary,
            "--ignored", "--exact", "sampled_source_rss", "--nocapture", cores="relay0"
        )
        client = stack.children["client"]
        stdout, _ = await asyncio.wait_for(client.communicate(), 150)
        print(stdout.decode(), (root / "client").read_text(), flush=True)
        if client.returncode:
            raise SystemExit(client.returncode)
    print(stack.netlab)
    if stack.netlab["mismatch"]:
        raise SystemExit("netlab profile mismatch")


def main():
    build = subprocess.check_output([
        "cargo", "test", "--release", "--locked", "--test", "source",
        "--no-run", "--message-format=json"
    ])
    binary, = (row["executable"] for row in map(json.loads, build.splitlines())
               if row.get("executable") and row["target"]["name"] == "source")
    bins = Path(json.loads(subprocess.check_output(
        ["cargo", "metadata", "--format-version", "1", "--no-deps"]
    ))["target_directory"]) / "release"
    cores, cpus = machine.placement([], 1)
    with netlab.Lab() as lab, tempfile.TemporaryDirectory(dir=machine.SCRATCH) as tmp:
        for host in ("edge", "inner"):
            lab.host(host, sysctl=netlab.WAN_ENDS)
        lab.link("wan", "edge", "inner", netlab.symmetric("source", 50, rate_mbit=30))
        print(lab.warm())
        with lab.inside("edge"):
            done = threading.Event()
            busy = []
            sampler = threading.Thread(target=machine.sample, args=(cpus, busy, done))
            sampler.start()
            try:
                asyncio.run(measure(Path(tmp), lab, cores, binary, bins))
            finally:
                done.set()
                sampler.join()
                print(json.dumps(dict(cpus=cpus, busy=busy)))


if __name__ == "__main__":
    main()
