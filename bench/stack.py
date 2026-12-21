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

from machine import HOST
from wire import h2, require, tap

HERE = Path(__file__).resolve().parent
ADDR = HOST + ":0"


def credentials(root, wan_host, extra_san=""):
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
        f"basicConstraints=critical,CA:FALSE\nauthorityKeyIdentifier=keyid:always\nsubjectAltName=IP:127.0.0.1,IP:{wan_host}{extra_san}\nextendedKeyUsage=serverAuth,clientAuth\n"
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
    """With a netlab `lab` (link scenario), inner and its upstream run in
    host "inner", across the shaped link "wan" from everything else."""

    def __init__(self, root, cores, bins, count, shaping, capture, lab, settings=None):
        """settings overrides relay `memory_bytes`/`max_body_bytes`, the outer's and
        inner's `outer_memory_bytes`/`inner_memory_bytes` and outer [limits]. A
        memory of None leaves the role to derive it from its cgroup limit;
        `memory_high` (e.g. "384M") starts the outer and inner each in a user
        scope of their own with that MemoryHigh, as systemd units would."""
        self.root, self.cores, self.bins = root, cores, bins
        self.settings = settings
        self.count, self.shaping, self.capture = count, shaping, capture
        self.lab = lab
        self.wan_host = lab.addr("wan", "edge") if lab else HOST
        self.children = {}
        self.store = root / "store"
        self.taps = {"wan": [], "relay": []}
        self.relays = []

    async def launch(self, role, *cmd, cores=None, inner=False):
        if inner and self.lab:
            cmd = self.lab.command("inner", cmd)
        high = (self.settings or {}).get("memory_high")
        if high and role in ("outer", "inner"):
            # Only the role in the scope: a driver or upstream sharing it
            # would be throttled with it and stall every request.
            unit = os.environ.get("NARROWS_SCOPE_PREFIX")
            name = ["--unit", f"{unit}-{role}-{os.getpid()}"] if unit else []
            scope = ["systemd-run", "--user", "--scope", "--quiet", *name]
            cmd = (*scope, "-p", f"MemoryHigh={high}", "--", *cmd)
        with (self.root / role).open("wb") as log:
            fd = os.environ.get("NARROWS_LOAD_FD")
            # Killed with the driver, even when it dies without cleaning up.
            child = await asyncio.create_subprocess_exec(
                "setpriv",
                "--pdeathsig",
                "KILL",
                "--",
                "taskset",
                "-c",
                ",".join(map(str, self.cores[cores or role])),
                *cmd,
                cwd=self.root,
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

    async def start(self, manifest, *, wan_tls=False):
        self.store.mkdir(mode=0o700)
        credentials(self.root, self.wan_host)
        serve = (sys.executable, "-B", HERE / "upstream.py", manifest)
        # The worker's upstream sits beside inner. Direct replays reach their
        # own copy without crossing the link; both run only one at a time.
        upstream = await self.launch("upstream", *serve, inner=True)
        target = await upstream()
        self.upstream = target
        if self.lab:
            direct = await self.launch("direct", *serve, cores="upstream")
            self.upstream = await direct()
        binary = self.bins / "narrows"
        # The unshaped scenarios simulate a 1 Gbit/s LAN.
        rate = 3_750_000 if self.shaping else 125_000_000
        # The outer's and inner's budgets the bench was calibrated with (the
        # 0.1.0 defaults): explicit, as this host's cgroup sets no limit.
        settings = dict(
            memory_bytes=1 << 30,
            max_body_bytes=64 << 20,
            rate_bytes_per_second=rate,
            outer_memory_bytes=1 << 30,
            inner_memory_bytes=532 << 20,
        ) | (self.settings or {})
        own = (
            "memory_bytes",
            "max_body_bytes",
            "outer_memory_bytes",
            "inner_memory_bytes",
            "memory_high",
        )
        limits = "".join(f"{k} = {v}\n" for k, v in settings.items() if k not in own)

        def memory(key):
            value = settings[key]
            return "" if value is None else f"memory_bytes = {value}\n"

        tunnel = "" if wan_tls else "tunnel = true\n"
        certs = 'ca = "ca.pem"\ncert = "node.pem"\nkey = "node.key"\n'
        wan_certs = "[wan_tls]\n" + certs if wan_tls else ""
        name = f'server_name = "{self.wan_host}"\n' if wan_tls else ""
        (self.root / "outer.toml").write_text(f'''listen = "{ADDR}"
wan_listen = "{self.wan_host}:0"
{memory("outer_memory_bytes")}{tunnel}[tls]
{certs}{wan_certs}[limits]
{limits}''')
        outer = await self.launch("outer", binary, "outer", "outer.toml")
        relay_port, wan = await outer(), await outer()
        if self.capture or self.shaping == "pacer":
            connections = self.taps["wan"] if self.capture else None
            wan = await self.links.enter_async_context(
                tap(wan, connections, paced=self.shaping == "pacer", host=self.wan_host)
            )
        if self.capture:
            relay_port = await self.links.enter_async_context(
                tap(relay_port, self.taps["relay"], self.root)
            )
        self.relay_port, self.target = relay_port, target
        (self.root / "inner.toml").write_text(f'''outer = "{self.wan_host}:{wan}"
{memory("inner_memory_bytes")}{tunnel}{name}[worker]
store = "store"
allowlist = ["{HOST}:{target}"]
{wan_certs}''')
        await self.launch("inner", binary, "inner", "inner.toml", inner=True)
        while (self.root / "outer").read_text().count(" online") < 2 or "ready in" not in (
            self.root / "inner"
        ).read_text():
            self.check()
            await asyncio.sleep(0.01)
        for i in range(self.count):
            name = f"relay{i}"
            config = self.root / (name + ".toml")
            config.write_text(f'''listen = "{ADDR}"
outer = "{HOST}:{relay_port}"
{memory("memory_bytes")}max_body_bytes = {settings["max_body_bytes"]}
tenant_header = "x-tenant"
session_header = "x-session"
[log]
access = true
[tls]
ca = "ca.pem"
cert = "node.pem"
key = "node.key"
[[routes]]
prefix = "/"
target = "http://{HOST}:{target}"
''')
            relay = await self.launch(name, binary, "relay", config)
            port = await relay()
            while not await asyncio.to_thread(probe, port):
                self.check()
                await asyncio.sleep(0.01)
            self.relays.append(port)

        self.pids = {r: p.pid for r, p in self.children.items() if r != "direct"}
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
                        dict(field.split("=", 1) for field in line.split()[1:])
                        for line in lines
                        if line.startswith("narrows: method=POST ") and "outcome=" in line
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
                    hits=sum(int(e["copy_bytes"]) > 0 and e["outcome"] != "MISS" for e in entries),
                    up_bytes=sum(int(e["uplink_bytes"]) for e in entries),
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
        if stack.lab:
            # This pass's window: netlab checks the link since the last verify.
            # A pass moves megabytes each way; setup and pings only kilobytes.
            stack.netlab = stack.lab.verify(carried={"wan": (100_000, 100_000)})
