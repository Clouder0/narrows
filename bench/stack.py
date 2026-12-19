"""Start real binaries with a private upstream and a fresh journal per pass."""

import asyncio
import fcntl
import hashlib
import json
import os
import subprocess
import sys
from contextlib import AsyncExitStack, asynccontextmanager
from http.client import HTTPConnection
from pathlib import Path

import machine
from machine import HOST
from wire import h2, require, tap

HERE = Path(__file__).resolve().parent
ADDR = HOST + ":0"


def credentials(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, check=True, capture_output=True)

    for name in ("ca", "node"):
        openssl(
            "genpkey",
            "-algorithm",
            "EC",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-out",
            name + ".key",
        )
    openssl(
        "req",
        "-new",
        "-x509",
        "-key",
        "ca.key",
        "-subj",
        "/CN=bench-ca",
        "-days",
        "1",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign",
        "-addext",
        "subjectKeyIdentifier=hash",
        "-out",
        "ca.pem",
    )
    openssl("req", "-new", "-key", "node.key", "-subj", "/CN=bench", "-out", "node.csr")
    (root / "ext").write_text(
        "basicConstraints=critical,CA:FALSE\nauthorityKeyIdentifier=keyid:always\nsubjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n"
    )
    openssl(
        "x509",
        "-req",
        "-in",
        "node.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-days",
        "1",
        "-extfile",
        "ext",
        "-out",
        "node.pem",
    )


def manifest(root, cases):
    expected = {
        c.key: (c.path, hashlib.sha256(c.body).hexdigest(), [b.decode() for b in c.bursts])
        for c in cases
    }
    path = root / "cases.json"
    path.write_text(json.dumps(expected))
    return path


async def stop(child, store=None):
    if child.returncode is None:
        child.terminate()
        try:
            await asyncio.wait_for(child.wait(), 5)
        except TimeoutError:
            child.kill()
            await child.wait()
    if store is not None:
        # Worker exits on parent socket EOF. Wait for its volume lock.
        fd = os.open(store, os.O_RDONLY)
        try:
            async with asyncio.timeout(5):
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        await asyncio.sleep(0.01)
        finally:
            os.close(fd)


def probe(port):
    conn = HTTPConnection(HOST, port, timeout=5)
    try:
        conn.request("GET", "/ready", headers={"x-bench": "probe", "x-tenant": "test"})
        response = conn.getresponse()
        return response.status == 200 and response.read() == b"ready"
    finally:
        conn.close()


class Stack:
    def __init__(self, root, cores, bins, count, shaping, capture):
        self.root, self.cores, self.bins = root, cores, bins
        self.count, self.shaping, self.capture = count, shaping, capture
        self.children = {}
        self.store = root / "store"
        self.taps = {"wan": [], "edge": []}
        self.relays = []

    async def launch(self, role, *cmd):
        with (self.root / role).open("wb") as log:
            env = {k: v for k, v in os.environ.items() if not k.startswith("ORIGIN_")}
            # Simulate a fast LAN in unshaped runs. Keep 30 Mbps for link.
            if role == "outer" and not self.shaping:
                env["ORIGIN_MBPS"] = "1000"
            fd = os.environ.get("BADJACK_LOAD_FD")
            child = await asyncio.create_subprocess_exec(
                "taskset",
                "-c",
                ",".join(map(str, self.cores[role])),
                *cmd,
                cwd=self.root,
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=log,
                pass_fds=(int(fd),) if fd else (),
            )
            self.children[role] = child
            self.cleanup.push_async_callback(stop, child, self.store if role == "inner" else None)

        async def port():
            line = await child.stdout.readline()
            require(line, f"{role} failed: {(self.root / role).read_text()[-500:]}")
            return int(line.decode().strip().split(":")[-1])

        return port

    async def start(self, manifest):
        self.store.mkdir(mode=0o700)
        credentials(self.root)
        upstream = await self.launch(
            "upstream", sys.executable, "-B", HERE / "upstream.py", manifest
        )
        self.upstream = await upstream()
        outer = await self.launch(
            "outer",
            self.bins / "origin-outer",
            ADDR,
            "ca.pem",
            "node.pem",
            "node.key",
            ADDR,
            "--tunnel",
        )
        edge, wan = await outer(), await outer()
        if self.shaping == "netem":
            machine.shape(wan)
            self.cleanup.callback(
                subprocess.run, ["tc", "qdisc", "del", "dev", "lo", "root"], check=True
            )
        if self.capture or self.shaping == "pacer":
            connections = self.taps["wan"] if self.capture else None
            wan = await self.links.enter_async_context(
                tap(wan, connections, paced=self.shaping == "pacer")
            )
        if self.capture:
            edge = await self.links.enter_async_context(tap(edge, self.taps["edge"], self.root))
        await self.launch(
            "inner",
            self.bins / "origin-inner",
            f"{HOST}:{wan}",
            "--tunnel",
            "store",
            f"{HOST}:{self.upstream}",
        )
        while (self.root / "outer").read_text().count(" online") < 2 or "ready in" not in (
            self.root / "inner"
        ).read_text():
            self.check()
            await asyncio.sleep(0.01)
        for i in range(self.count):
            name = f"relay{i}"
            config = self.root / (name + ".toml")
            config.write_text(f'''listen = "{ADDR}"
outer = "{HOST}:{edge}"
ca = "ca.pem"
cert = "node.pem"
key = "node.key"
memory_mib = 1024
max_body_bytes = 67108864
tenant_header = "x-tenant"
session_header = "x-session"
[[routes]]
prefix = "/"
target = "http://{HOST}:{self.upstream}"
''')
            relay = await self.launch(name, self.bins / "narrows", "relay", "--config", config)
            port = await relay()
            while not await asyncio.to_thread(probe, port):
                self.check()
                await asyncio.sleep(0.01)
            self.relays.append(port)

        self.pids = {r: p.pid for r, p in self.children.items()}
        parent = self.pids["inner"]
        (worker,) = Path(f"/proc/{parent}/task/{parent}/children").read_text().split()
        self.pids["worker"] = int(worker)
        self.baseline = {
            k: sum(len(b) for _, d in v for b in h2(d, False)) for k, v in self.taps.items()
        }

    def check(self):
        for role, child in self.children.items():
            require(
                child.returncode is None, f"{role} exited: {(self.root / role).read_text()[-500:]}"
            )

    async def logs(self, n):
        rows = []
        for i in range(self.count):
            async with asyncio.timeout(5):
                while True:
                    lines = (self.root / f"relay{i}").read_text().splitlines()
                    entries = [
                        dict(field.split("=", 1) for field in line.split())
                        for line in lines
                        if line.startswith("method=POST ") and "outcome=" in line
                    ]
                    if len(entries) >= n // self.count:
                        break
                    await asyncio.sleep(0.01)
            require(
                len(entries) == n // self.count and all(e["status"] == "200" for e in entries),
                "incomplete relay logs",
            )
            rows.append(
                dict(
                    hits=sum(int(e["copy"]) > 0 and e["outcome"] != "MISS" for e in entries),
                    up_bytes=sum(int(e["up"]) for e in entries),
                    full_resends=sum(e["outcome"] == "MISS" for e in entries),
                )
            )
        self.check()
        return rows


@asynccontextmanager
async def running(manifest, *args):
    stack = Stack(*args)
    # Check and close the taps before terminating either peer.
    async with AsyncExitStack() as stack.cleanup, AsyncExitStack() as stack.links:
        async with asyncio.timeout(20):
            await stack.start(manifest)
        yield stack
        if stack.shaping == "netem":
            machine.check_netem()
