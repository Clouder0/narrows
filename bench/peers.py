"""Two-sided relay setups for projects.py. All addresses are private netlab peers."""

import asyncio
import hashlib
import json
import os
import secrets
import shutil
import ssl
import subprocess
from http.client import HTTPConnection, HTTPSConnection
from pathlib import Path

from machine import HOST
from stack import HERE, credentials, stop
from wire import require

DOMAIN = "fixture.test"
EDGE, FAR, ADMIN = 18899, 18443, 18081
PROJECTS = (
    "narrows",
    "reply9842",
    "portway",
    "tokzip",
    "claude-tx-saver",
    "ctx-delta-relay",
    "llm-dedup-relay",
    "magpie",
)


def sandbox(binary, data, hosts, env):
    # bwrap's one child (PID 1) is the measured program. Do not mount the
    # checkout, the user's home, the other peer's state or any host sockets.
    args = [
        "bwrap",
        "--unshare-all",
        "--share-net",
        "--as-pid-1",
        "--die-with-parent",
        "--new-session",
        "--clearenv",
        "--ro-bind",
        "/usr",
        "/usr",
        "--symlink",
        "usr/lib",
        "/lib",
        "--symlink",
        "usr/lib",
        "/lib64",
        "--symlink",
        "usr/bin",
        "/bin",
        "--proc",
        "/proc",
        "--dev",
        "/dev",
        "--tmpfs",
        "/tmp",
        "--ro-bind",
        str(binary),
        "/program",
        "--ro-bind",
        str(hosts),
        "/etc/hosts",
        "--bind",
        str(data),
        "/data",
        "--chdir",
        "/data",
    ]
    for name, value in dict(
        HOME="/data", PATH="/usr/bin", SSL_CERT_FILE="/data/ca.pem", **env
    ).items():
        args.extend(["--setenv", name, value])
    return args


class LocalTLS(HTTPConnection):
    """Connect only to the fixture's local endpoint, with the fixture's SNI."""

    def __init__(self, context):
        super().__init__(HOST, EDGE, timeout=20)
        self.context = context

    def connect(self):
        super().connect()
        self.sock = self.context.wrap_socket(self.sock, server_hostname=DOMAIN)


class Peers:
    def __init__(self, stack, arm, external):
        self.stack, self.arm = stack, arm
        self.root = stack.root
        self.source = external / arm
        self.remote = stack.lab.addr("wan", "inner")
        self.token = secrets.token_hex(32)
        self.context = None
        self.max_body = None
        self.dirs = {}
        self.env = {}
        self.key = None

    def directory(self, role, phase=0):
        path = self.root / f"{role}-{phase}"
        path.mkdir(mode=0o700)
        for name in ("ca.pem", "node.key", "node.pem"):
            shutil.copy(self.root / name, path / name)
        (path / "token").write_text(self.token)
        self.dirs[role] = path
        return path

    def command(self, role, exe, *args):
        program = self.source / "bin" / exe
        if exe == "python":
            program = self.source / ("client" if role == "edge" else "server")
            args = (
                "python3",
                "-B",
                "/program/dedup_relay.py" if role == "edge" else "/program/dedup_svc.py",
                *args,
            )
        else:
            args = ("/program", *args)
        return sandbox(
            program, self.dirs[role], self.root / (role + ".hosts"), self.env.get(role, {})
        ) + list(args)

    def setup(self, role, exe, *args):
        cmd = self.command(role, exe, *args)
        if role == "far":
            cmd = self.stack.lab.command("inner", cmd)
        out = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, timeout=30)
        require(not out.returncode, f"{exe} setup failed ({out.returncode})")
        return out.stdout

    async def launch(self, role, port, *cmd):
        stack = self.stack
        far = role != "edge"
        ns = "inner" if far else "edge"
        await stack.launch(role, *cmd, inner=far, cores="inner" if far else "relay0")
        child = stack.children[role]
        async with asyncio.timeout(15):
            while not stack.lab.run(ns, "ss", "-Hln", "-t", "sport", "=", f":{port}").strip():
                stack.check()
                await asyncio.sleep(0.02)
        pid = child.pid
        if cmd[0] == "bwrap":
            (actual,) = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
            pid = int(actual)
        require(stack.lab.where(pid) == ns, f"{role} outside {ns}")
        stack.pids[role] = pid

    async def start(self, plan):
        credentials(self.root, self.remote, f",DNS:{DOMAIN}")
        tls = ["env", "BENCH_TLS=1"] if self.arm == "tokzip" else []
        server = await self.stack.launch(
            "upstream", *tls, "python3", "-B", HERE / "upstream.py", plan, inner=True
        )
        self.target = await server()
        self.stack.pids = {"upstream": self.stack.children["upstream"].pid}
        for role in ("edge", "far"):
            addr = self.remote if role == "edge" else HOST
            (self.root / (role + ".hosts")).write_text(f"{HOST} localhost\n{addr} {DOMAIN}\n")
        await self.side("far")
        await self.side("edge")

    async def side(self, role, phase=0):
        far = role == "far"
        port = FAR if far else EDGE
        host = self.remote if far else HOST
        addr = f"{host}:{port}"
        remote = f"{self.remote}:{FAR}"
        origin = f"http://{HOST}:{self.target}"
        data = self.directory(role, phase)
        exe = self.arm
        if exe == "reply9842":
            if far:
                exe, args = (
                    "server",
                    [
                        "-listen",
                        addr,
                        "-upstream",
                        origin,
                        "-uphost",
                        HOST,
                        "-cert",
                        "node.pem",
                        "-key",
                        "node.key",
                        "-spool-dir",
                        "/data/spool",
                        "-log",
                        "/data/events",
                    ],
                )
            else:
                exe, args = (
                    "cli",
                    [
                        "-listen",
                        addr,
                        "-server",
                        remote,
                        "-server-name",
                        DOMAIN,
                        "-transport",
                        "tcp",
                    ],
                )
        elif exe == "portway":
            target = origin if far else f"http://{remote}"
            (data / "config.toml").write_text(
                f'host = "{host}"\nport = {port}\nupstream = "{target}"\n'
            )
            args = (["receive"] if far else []) + ["--config", "config.toml", "--data-dir", "state"]
        elif exe == "ctx-delta-relay":
            self.env[role] = {"DELTA_SECRET": self.token}
            args = [
                "receiver" if far else "sender",
                "--listen",
                addr,
                "--admin-listen",
                f"{HOST}:{ADMIN}",
            ]
            if self.max_body:
                args += ["--max-body-mb", str(self.max_body)]
            args += ["--upstream-url", origin] if far else ["--receiver-url", f"http://{remote}"]
        elif exe == "claude-tx-saver":
            args = ["server" if far else "client", "--port", str(port), "--token-file", "token"]
            args += (
                ["--cert", "node.pem", "--key", "node.key", "--upstream", origin]
                if far
                else ["--relay", f"https://{remote}/v1/relay", "--relay-ca", "ca.pem"]
            )
        elif exe == "tokzip":
            if far:
                exe, args = (
                    "tokzip-server",
                    [
                        "-listen",
                        addr,
                        "-cert",
                        "node.pem",
                        "-key",
                        "node.key",
                        "-psk-file",
                        "token",
                        "-allowed-domains",
                        DOMAIN,
                    ],
                )
            else:
                exe, args = "tokzip-client", ["-data-dir", "/data"]
                cert = ssl.PEM_cert_to_DER_cert((data / "node.pem").read_text())
                relay = dict(
                    name="lab",
                    relay_url=f"https://{remote}/v1/relay",
                    relay_psk=self.token,
                    relay_cert_sha256=hashlib.sha256(cert).hexdigest(),
                    broadband_dedup=True,
                    direct_relay=True,
                    default=True,
                )
                config = dict(
                    listen_addr=addr,
                    admin_addr=f"{HOST}:{ADMIN}",
                    upstream_socks5="direct",
                    direct_relay=True,
                    target_domains=[DOMAIN],
                    image_slim_enabled=False,
                    relays=[relay],
                )
                (data / "config.json").write_text(json.dumps(config))
                (data / "mode.override").write_text("satellite-lossless")
                self.setup(role, exe, *args, "-gen-ca", "-domains", DOMAIN)
                self.context = ssl.create_default_context(cafile=data / "certs/ca.cer")
        elif exe == "llm-dedup-relay":
            exe, args = "python", []
            if far:
                port = 18543
                shutil.copytree(self.source / ".build/zstandard", data / "zstandard")
                self.env[role] = dict(DEDUP_SVC_CONFIG="/data/config.json", PYTHONPATH="/data")
                config = dict(
                    port=port, upstream_port=self.target, cache_dir="cache", log_file="events"
                )
                caddy = self.directory("caddy", phase)
                (caddy / "Caddyfile").write_text(
                    "{\n admin off\n auto_https off\n}\n" + DOMAIN + " {\n tls node.pem node.key\n"
                    " encode gzip zstd\n @dedup header X-Dedup-Orig *\n"
                    f" reverse_proxy @dedup {HOST}:{port}\n reverse_proxy {HOST}:{self.target}\n}}\n"
                )
                await self.launch(
                    "caddy",
                    443,
                    "env",
                    "-i",
                    "PATH=/usr/bin",
                    f"HOME={caddy}",
                    "sh",
                    "-c",
                    'cd "$HOME" && exec caddy run --config Caddyfile',
                )
            else:
                self.env[role] = dict(DEDUP_RELAY_CONFIG="/data/config.json")
                config = dict(
                    listen_port=port,
                    upstream_host=DOMAIN,
                    proxy_host=None,
                    cert_file="node.pem",
                    key_file="node.key",
                    cache_dir="cache",
                    log_file="events",
                    inject_service_tier=None,
                )
                self.context = ssl.create_default_context(cafile=data / "ca.pem")
            (data / "config.json").write_text(json.dumps(config))
        elif exe == "magpie":
            self.env[role] = dict(MAGPIE_ADDR=addr)
            if far:
                self.setup(
                    role,
                    exe,
                    "provider",
                    "add",
                    "fixture",
                    f"url={origin}/v1",
                    f"anthropic={origin}",
                    f"responses={origin}/v1",
                    "key=fixture",
                    "models=bench",
                    "codex=as-sent",
                )
                self.setup(
                    role,
                    exe,
                    "model",
                    "spec",
                    "fixture/bench",
                    "--vision",
                    "on",
                    "--context",
                    "1024k",
                )
                key = self.setup(role, exe, "gateway-key", "add", "lab")
                self.key = next(w.decode() for w in key.split() if w.startswith(b"sk-magpie-key-"))
            else:
                self.setup(
                    role,
                    exe,
                    "provider",
                    "add",
                    "remote-magpie",
                    self.key,
                    f"url=http://{remote}",
                    "id=office",
                    "codex=as-sent",
                )
                self.setup(
                    role,
                    exe,
                    "group",
                    "add",
                    "bench",
                    "models=office/fixture/bench",
                    "routing=order",
                )
            args = ["serve"]
        else:
            raise ValueError(exe)
        await self.launch(role, port, *self.command(role, exe, *args))

    async def restart(self):
        for role in ("caddy", "far"):
            if role in self.stack.children:
                await stop(self.stack.children.pop(role))
        # Test state loss once the sender has received the old TCP close.
        while self.stack.lab.run(
            "edge", "ss", "-Htn", "state", "established", "dst", self.remote
        ).strip():
            await asyncio.sleep(0.02)
        await self.side("far", 1)

    def connection(self):
        if self.arm == "tokzip":
            conn = HTTPSConnection(HOST, EDGE, context=self.context, timeout=20)
            conn.set_tunnel(DOMAIN, 443)
            return conn
        if self.arm == "llm-dedup-relay":
            return LocalTLS(self.context)

    def counters(self, count):
        """Cumulative edge counters, or current far counters after each phase."""

        def stats(port, path):
            conn = HTTPConnection(HOST, port, timeout=3)
            try:
                conn.request("GET", path)
                return json.loads(conn.getresponse().read())
            finally:
                conn.close()

        if self.arm == "ctx-delta-relay":
            data = stats(ADMIN, "/stats")
            require(data["requests_total"] == count, "missing ctx stats")
            return data["mode_delta_total"], data["miss_retries_total"]
        if self.arm == "portway":
            (data,) = stats(EDGE, "/__portway/stats")["upstreams"].values()
            require(data["requests"] == count, "missing Portway stats")
            return data["dict_hits"], data["dict_misses"]
        if self.arm == "tokzip":
            data = stats(ADMIN, "/stats?limit=all")
            entries = data["recent"]
            require(
                len(entries) == count and data["accelerated_requests"] == count, "TokZip bypass"
            )
            return sum(e["reused_chunks"] > 0 for e in entries), 0
        if self.arm == "claude-tx-saver":
            return None, (self.root / "edge").read_text().count("resending full chunk set")
        path = self.dirs["far"] / "events"
        with open(path, opener=lambda p, f: os.open(p, f | os.O_NOFOLLOW)) as log:
            lines = log.read().splitlines()
        if self.arm == "llm-dedup-relay":
            return sum("| dedup base=" in s for s in lines), sum("409-fallback" in s for s in lines)
        if self.arm == "reply9842":
            rows = list(map(json.loads, lines))
            return sum(r["base_hit"] for r in rows), sum(r["enc"] == "delta-miss" for r in rows)
        raise ValueError(self.arm)
