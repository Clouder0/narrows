"""Network lab: kernel netem between network namespaces, without root.

The calling process becomes root of a private user namespace and moves into an
empty network namespace. Each simulated host is one more network namespace.
Each link between two hosts is a routing namespace with one veth pair to each
host; netem on the router's two egress interfaces shapes the two directions.
Every veth has MTU 1500 and no TSO/GSO, the router's no GRO, so netem sees
wire-sized packets.

    with Lab() as lab:
        lab.host("edge")
        lab.host("inner", sysctl={"net.ipv4.tcp_congestion_control": "bbr"})
        lab.link("wan", "edge", "inner", PROFILES["l4-prod"])
        lab.warm()                      # ping RTT within 5% of the profile
        server = lab.popen("inner", ["iperf3", "-s"])
        ...
        report = lab.verify()           # report["mismatch"] empty or the run is void

A run whose `mismatch` list is not empty is a profile mismatch: the network
was not the one named, so its results must not count. verify() checks, per
link and direction: netem sits only on the router (not on a host's sending
interface), its options read back as configured, every packet entering the
router went through it, no veth dropped a packet (loss netem did not
decide), netem handled packets one by one (no offload aggregation), random
loss falls inside a binomial interval (at most 1e-4 false rejection risk
across all directions per verify()), no queue overflow and the data rate
stays under the set bandwidth. warm() checks the RTT, calibrate() the rate.
When tc omits netem's extended counters, each direction lists the checks
it could not make under `skipped`. Packet accounting still uses qdisc totals.

Faults act on one connection: blackhole() steers a 4-tuple into a
`loss 100%` band of the router's prio qdisc (u32 match), reset() kills
sockets with `ss -K` inside one host. Nothing here touches the host network:
the user namespace owns none of the host's network namespaces, so the kernel
refuses any change there.

`python3 -B bench/test_netlab.py` runs the checks and their counter-examples;
`python3 -B bench/netlab.py calibrate PROFILE` measures the cubic and BBR
receiver throughput of a link: its TCP ceiling.
"""

import argparse
import contextlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field

# Both ends of a narrows WAN link, as a deployment sets them with sysctl.
# net.core.{r,w}mem_max and default_qdisc are host-wide: the lab keeps the
# host's (no fq: BBR paces itself).
WAN_ENDS = {
    "net.ipv4.tcp_congestion_control": "bbr",
    "net.ipv4.tcp_slow_start_after_idle": "0",
    "net.ipv4.tcp_rmem": "4096 131072 16777216",
    "net.ipv4.tcp_wmem": "4096 65536 16777216",
    "net.ipv4.tcp_mtu_probing": "1",
}
LIMIT = 100_000  # netem queue packets: large enough that overflow stays 0
MTU = 1500
TOOLS = ("ip", "tc", "ethtool", "nsenter", "unshare", "ping", "ss", "sysctl")


@dataclass(frozen=True)
class Way:
    """One direction of a link."""

    delay_ms: float = 0.0
    jitter_ms: float = 0.0
    loss: float = 0.0  # fraction of packets, 0..1
    rate_mbit: float | None = None

    def netem(self):
        args = ["delay", f"{self.delay_ms}ms"]
        if self.jitter_ms:
            args.append(f"{self.jitter_ms}ms")
        if self.loss:
            args += ["loss", "random", f"{self.loss * 100:.6g}%"]
        if self.rate_mbit:
            args += ["rate", f"{self.rate_mbit}mbit"]
        return args + ["limit", str(LIMIT)]


@dataclass(frozen=True)
class Profile:
    """A link as seen from its first host (a) to its second (b)."""

    name: str
    there: Way  # a -> b
    back: Way  # b -> a

    @property
    def rtt_ms(self):
        return self.there.delay_ms + self.back.delay_ms


def symmetric(name, rtt_ms, loss=0.0, rate_mbit=None, jitter_ms=0.0):
    """Both directions alike; each gets half the RTT and half the jitter."""
    way = Way(rtt_ms / 2, jitter_ms / 2, loss, rate_mbit)
    return Profile(name, way, way)


def _profiles():
    # Named by RTT ms and loss %; `there` runs from host a to host b.
    # l4-prod models a symmetric 30 Mbit/s WAN with 75 ms RTT and 0.1% loss
    # per direction.
    up10 = Profile("wan300-l1-up10", Way(150, 0, 0.01, 10), Way(150, 0, 0.01))
    table = [
        symmetric("lan", 1),
        symmetric("wan50", 50),
        symmetric("wan150", 150),
        symmetric("wan300", 300),
        symmetric("wan150-l0.1", 150, 0.001),
        symmetric("wan150-l1", 150, 0.01),
        up10,
        symmetric("city4", 4),
        symmetric("l4-prod", 75, 0.001, 30),
        symmetric("l4-peak", 150, 0.01, 15, jitter_ms=10),
    ]
    return {p.name: p for p in table}


PROFILES = _profiles()


class LabError(Exception):
    pass


def _unavailable(error):
    hints = []
    if threading.active_count() > 1:
        hints.append("enter the lab before starting any thread")
    for path, bad, good in (
        ("/proc/sys/kernel/unprivileged_userns_clone", "0", "1"),
        ("/proc/sys/user/max_user_namespaces", "0", "a positive number"),
        ("/proc/sys/kernel/apparmor_restrict_unprivileged_userns", "1", "0"),
    ):
        try:
            value = open(path).read().strip()
        except OSError:
            continue
        if value == bad:
            hints.append(f"sysctl {path[10:].replace('/', '.')} is {value}; set it to {good}")
    return f"no private user and network namespace ({error}): " + (
        "; ".join(hints) or "user namespaces are disabled for this user"
    )


def _enter():
    """Become root of a fresh user namespace inside an empty network namespace."""
    missing = [t for t in TOOLS if not shutil.which(t)]
    if missing:
        raise LabError("missing tools: " + " ".join(missing))
    uid, gid = os.getuid(), os.getgid()
    try:
        os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNET)
    except OSError as error:
        raise LabError(_unavailable(error)) from None
    try:
        # AppArmor's unprivileged-userns restriction lets unshare succeed but
        # denies these writes.
        with open("/proc/self/setgroups", "w") as f:
            f.write("deny")
        with open("/proc/self/uid_map", "w") as f:
            f.write(f"0 {uid} 1")
        with open("/proc/self/gid_map", "w") as f:
            f.write(f"0 {gid} 1")
    except OSError as error:
        raise LabError(_unavailable(error)) from None


@dataclass
class Link:
    name: str
    a: str
    b: str
    index: int
    profile: Profile
    base: dict = field(default_factory=dict)
    faults: list = field(default_factory=list)
    faulted: bool = False  # a blackhole was in place since the last verify()

    def addr(self, host):
        """The address of `host` on this link."""
        return {self.a: f"10.{self.index}.0.1", self.b: f"10.{self.index}.1.1"}[host]

    def router(self, host):
        return {self.a: f"10.{self.index}.0.254", self.b: f"10.{self.index}.1.254"}[host]

    def directions(self):
        # (name, way, router ingress, router egress, sending host). Router
        # interfaces are named after the host they face; the sending host's
        # interface after the link.
        return (
            ("there", self.profile.there, self.a, self.b, self.a),
            ("back", self.profile.back, self.b, self.a, self.b),
        )


class Lab:
    def __init__(self):
        self.fds = {}  # namespace name -> fd
        self.routers = set()
        self.links = {}
        self.children = []
        self.mismatch = []

    # -- namespaces ---------------------------------------------------------

    def __enter__(self):
        _enter()
        self.base = os.open("/proc/self/ns/net", os.O_RDONLY | os.O_CLOEXEC)
        return self

    def __exit__(self, *exc):
        for child in self.children:
            if child.poll() is None:
                child.kill()
            child.wait()
        for fd in self.fds.values():
            os.close(fd)
        self.fds.clear()
        os.close(self.base)

    def path(self, name):
        """A path to the namespace that tools such as nsenter can open."""
        if name not in self.fds:
            raise LabError(f"no namespace {name}")
        return f"/proc/{os.getpid()}/fd/{self.fds[name]}"

    def where(self, pid):
        """The lab namespace a process is in, or None."""
        inode = os.stat(f"/proc/{pid}/ns/net").st_ino
        return next((n for n, fd in self.fds.items() if os.fstat(fd).st_ino == inode), None)

    def _netns(self, name, sysctl):
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,11}", name) or name in self.fds:
            raise LabError(f"bad or duplicate namespace name {name!r}")
        previous = os.open("/proc/thread-self/ns/net", os.O_RDONLY | os.O_CLOEXEC)
        try:
            os.unshare(os.CLONE_NEWNET)
            self.fds[name] = os.open("/proc/thread-self/ns/net", os.O_RDONLY | os.O_CLOEXEC)
        finally:
            os.setns(previous, os.CLONE_NEWNET)
            os.close(previous)
        # No IPv6: no router solicitations or DAD on the links, so every
        # packet a router receives is traffic it forwards.
        quiet = {"net.ipv6.conf.all.disable_ipv6": "1", "net.ipv6.conf.default.disable_ipv6": "1"}
        self.sysctl(name, quiet | sysctl)
        self.run(name, "ip", "link", "set", "lo", "up")

    def host(self, name, sysctl=None):
        """A simulated host: its own network namespace with only lo."""
        self._netns(name, sysctl or {})

    def sysctl(self, name, values):
        """Set per-namespace sysctls and read them back."""
        for key, value in values.items():
            self.run(name, "sysctl", "-q", "-w", f"{key}={value}")
            got = self.run(name, "sysctl", "-n", key).strip()
            if got.split() != str(value).split():
                raise LabError(f"{name}: sysctl {key} reads {got!r}, not {value!r}")

    def run(self, name, *argv):
        """Run a command in a namespace and return its stdout."""
        result = subprocess.run(
            ["nsenter", f"--net={self.path(name)}", *argv], capture_output=True, text=True
        )
        if result.returncode:
            raise LabError(f"{name}: {' '.join(argv)}: {result.stderr.strip()}")
        return result.stdout

    def command(self, name, argv, uid=None, cpus=None):
        """argv prefixed to run in host `name`, as `uid` in a nested user namespace."""
        prefix = ["nsenter", f"--net={self.path(name)}"]
        if uid is not None:
            prefix += ["unshare", "--user", f"--map-user={uid}", f"--map-group={uid}", "--"]
        if cpus is not None:
            prefix += ["taskset", "-c", cpus]
        return prefix + list(map(str, argv))

    def popen(self, name, argv, uid=None, cpus=None, **kwargs):
        """Start a process in host `name`; the lab kills it on exit."""
        child = subprocess.Popen(self.command(name, argv, uid, cpus), **kwargs)
        self.children.append(child)
        return child

    @contextlib.contextmanager
    def inside(self, name):
        """Move the calling thread into a host, e.g. to open sockets there."""
        previous = os.open("/proc/thread-self/ns/net", os.O_RDONLY | os.O_CLOEXEC)
        self.path(name)  # raises for an unknown name
        os.setns(self.fds[name], os.CLONE_NEWNET)
        try:
            yield
        finally:
            os.setns(previous, os.CLONE_NEWNET)
            os.close(previous)

    # -- links --------------------------------------------------------------

    def link(self, name, a, b, profile):
        """Connect hosts a and b through a routing namespace shaped by profile."""
        if a not in self.fds or b not in self.fds or a in self.routers or b in self.routers:
            raise LabError(f"link {name}: unknown host")
        if len(self.links) >= 250:
            raise LabError("at most 250 links")
        self.routers.add(name)
        self._netns(name, {"net.ipv4.ip_forward": "1"})
        link = Link(name, a, b, len(self.links) + 1, profile)
        # A host's interface is named after the link, the router's after the host.
        for host in (a, b):
            self.run(
                host,
                "ip",
                "link",
                "add",
                "name",
                name,
                "type",
                "veth",
                "peer",
                "name",
                host,
                "netns",
                self.path(name),
            )
            self._wire(host, name, link.addr(host))
            self._wire(name, host, link.router(host))
        for host in (a, b):
            other = b if host == a else a
            self.run(host, "ip", "route", "add", link.addr(other), "via", link.router(host))
            self._neighbour(host, name, link.router(host), name, host)
            self._neighbour(name, host, link.addr(host), host, name)
        for _, way, _, egress, _ in link.directions():
            tc = ["tc", "qdisc", "add", "dev", egress]
            self.run(
                name, *tc, "root", "handle", "1:", "prio", "bands", "2", "priomap", *["0"] * 16
            )
            self.run(name, *tc, "parent", "1:1", "handle", "10:", "netem", *way.netem())
            self.run(name, *tc, "parent", "1:2", "handle", "20:", "netem", "loss", "100%")
        self.links[name] = link
        link.base = self.snapshot(link)
        return link

    def _wire(self, ns, dev, address):
        self.run(ns, "ip", "link", "set", "dev", dev, "mtu", str(MTU))
        # Nothing before netem aggregates: no TSO/GSO on any veth, no GRO on
        # the router. A host receives with GRO, which puts its veth in NAPI
        # mode: a full ring then backs packets up into the router's qdisc
        # instead of overflowing the CPU backlog (netdev_max_backlog, global)
        # in bursts that netem never saw.
        gro = "off" if ns in self.routers else "on"
        self.run(ns, "ethtool", "-K", dev, "tso", "off", "gso", "off", "gro", gro)
        self.run(ns, "ip", "addr", "add", address + "/24", "dev", dev)
        self.run(ns, "ip", "link", "set", "dev", dev, "up")

    def _neighbour(self, ns, dev, address, peer_ns, peer_dev):
        # Static neighbours: no ARP on the links either.
        mac = json.loads(self.run(peer_ns, "ip", "-j", "link", "show", "dev", peer_dev))[0][
            "address"
        ]
        self.run(
            ns, "ip", "neigh", "replace", address, "lladdr", mac, "dev", dev, "nud", "permanent"
        )

    def addr(self, link, host):
        return self.links[link].addr(host)

    def change(self, link, profile):
        """Reshape a link; verify() then measures from this point."""
        link = self.links[link]
        for (_, _, _, egress, _), way in zip(link.directions(), (profile.there, profile.back)):
            self.run(
                link.name,
                "tc",
                "qdisc",
                "change",
                "dev",
                egress,
                "parent",
                "1:1",
                "handle",
                "10:",
                "netem",
                *way.netem(),
            )
        link.profile = profile
        link.base = self.snapshot(link)

    # -- faults -------------------------------------------------------------

    def blackhole(self, link, a_port=None, b_port=None):
        """Drop one connection (or the whole link) silently, both directions.

        Ports are the connection's port on host a and on host b of the link;
        None matches any. Other connections keep the link's profile."""
        link = self.links[link]
        ends = {"there": (link.a, a_port, link.b, b_port), "back": (link.b, b_port, link.a, a_port)}
        for direction, _, _, egress, _ in link.directions():
            src, sport, dst, dport = ends[direction]
            match = [
                "match",
                "ip",
                "src",
                link.addr(src) + "/32",
                "match",
                "ip",
                "dst",
                link.addr(dst) + "/32",
            ]
            if sport is not None or dport is not None:
                match += ["match", "ip", "protocol", "6", "0xff"]
            if sport is not None:
                match += ["match", "ip", "sport", str(sport), "0xffff"]
            if dport is not None:
                match += ["match", "ip", "dport", str(dport), "0xffff"]
            self.run(
                link.name,
                "tc",
                "filter",
                "add",
                "dev",
                egress,
                "parent",
                "1:",
                "protocol",
                "ip",
                "prio",
                "1",
                "u32",
                *match,
                "flowid",
                "1:2",
            )
        link.faults.append((a_port, b_port))
        link.faulted = True

    def restore(self, link):
        """Remove every blackhole on a link."""
        link = self.links[link]
        for _, _, _, egress, _ in link.directions():
            self.run(link.name, "tc", "filter", "del", "dev", egress, "parent", "1:")
        link.faults.clear()

    def reset(self, host, local_port=None, remote_port=None):
        """Kill established TCP sockets in a host with ss -K; returns how many."""
        terms = [f"sport = :{local_port}"] if local_port is not None else []
        terms += [f"dport = :{remote_port}"] if remote_port is not None else []
        if not terms:
            raise LabError("reset needs a port")
        out = self.run(
            host, "ss", "-K", "-H", "-tn", "state", "established", "( " + " and ".join(terms) + " )"
        )
        return len(out.splitlines())

    # -- verification -------------------------------------------------------

    def warm(self, count=20):
        """Ping across each link after a warm-up; RTT must be within 5%."""
        result = {}
        for link in self.links.values():
            if link.faults:
                raise LabError(f"{link.name}: warm() with a blackhole")
            target = link.addr(link.b)
            self.run(link.a, "ping", "-q", "-c", "3", "-i", "0.05", "-W", "2", target)
            out = self.run(link.a, "ping", "-q", "-c", str(count), "-i", "0.05", "-W", "5", target)
            rtt = float(re.search(r"= [\d.]+/([\d.]+)/", out).group(1))
            want = link.profile.rtt_ms
            result[link.name] = dict(rtt_ms=rtt, profile_rtt_ms=want)
            if abs(rtt - want) > max(0.05 * want, 0.1):
                self.mismatch.append(f"{link.name}: ping RTT {rtt} ms, profile {want} ms")
        return result

    def _qdiscs(self, ns, dev):
        return json.loads(self.run(ns, "tc", "-s", "-j", "qdisc", "show", "dev", dev))

    def _iface(self, ns, dev):
        return json.loads(self.run(ns, "ip", "-s", "-j", "link", "show", "dev", dev))[0]["stats64"]

    def snapshot(self, link):
        """Counters of a link: router interfaces, router and host qdiscs."""
        link = self.links[link] if isinstance(link, str) else link
        snap = dict(t=time.monotonic())
        for direction, _, ingress, egress, sender in link.directions():
            snap[direction] = dict(
                sent=self._iface(sender, link.name)["tx"],
                ingress=self._iface(link.name, ingress)["rx"],
                egress=self._iface(link.name, egress)["tx"],
                received=self._iface(egress, link.name)["rx"],
                router=self._qdiscs(link.name, egress),
                sender=self._qdiscs(sender, link.name),
            )
        return snap

    def verify(self, carried=None):
        """Check every link since it was built, changed or last verified; see
        the module doc. The report's `mismatch` lists every problem found by
        warm(), calibrate() and verify() since the previous verify().

        carried maps a link to the bytes its netem must have sent in this
        window, (there, back): traffic that took another path (lo, a wrong
        address) is a mismatch, not a clean pass."""
        carried = carried or {}
        unknown = set(carried) - set(self.links)
        if unknown:
            raise LabError(f"carried names unknown links {sorted(unknown)}")
        # Bonferroni across both directions of every link in this run.
        # The union bound holds even if the checks are dependent.
        checks = 2 * len(self.links)
        report = {}
        for link in self.links.values():
            now = self.snapshot(link)
            report[link.name] = {}
            floors = carried.get(link.name, (0, 0))
            for (direction, way, _, egress, sender), floor in zip(link.directions(), floors):
                rows, problems = _check(
                    link.base[direction], now[direction], way, now["t"] - link.base["t"], checks
                )
                if rows.get("sent_bytes", 0) < floor:
                    problems.append(f"carried {rows.get('sent_bytes', 0)} bytes, expected {floor}")
                if rows.get("blackholed") and not link.faulted:
                    problems.append(f"{rows['blackholed']} packets blackholed without a fault")
                report[link.name][direction] = rows
                self.mismatch += [f"{link.name} {direction}: {p}" for p in problems]
            link.base = now
            link.faulted = bool(link.faults)
            self.mismatch += [f"{link.name}: {p}" for p in self._offload_problems(link)]
            if link.profile.there.jitter_ms or link.profile.back.jitter_ms:
                report[link.name]["sack_reorder"] = {
                    h: _netstat(self.run(h, "cat", "/proc/net/netstat")).get("TCPSACKReorder")
                    for h in (link.a, link.b)
                }
        # Each verify() reports the problems found since the previous one.
        report["mismatch"], self.mismatch = self.mismatch, []
        return report

    def _offload_problems(self, link):
        problems = []
        ends = ((link.a, link.name), (link.name, link.a), (link.name, link.b), (link.b, link.name))
        for ns, dev in ends:
            info = json.loads(self.run(ns, "ip", "-j", "link", "show", "dev", dev))[0]
            if info["mtu"] != MTU:
                problems.append(f"{ns}/{dev} MTU {info['mtu']}")
            features = self.run(ns, "ethtool", "-k", dev)
            names = ["tcp-segmentation-offload", "generic-segmentation-offload"]
            names += ["generic-receive-offload"] if ns in self.routers else []
            for name in names:
                if not re.search(rf"^{name}: off", features, re.M):
                    problems.append(f"{ns}/{dev} {name} on")
        return problems

    # -- calibration --------------------------------------------------------

    def calibrate(self, link, seconds=8, cpus=None):
        """Receiver throughput of one iperf3 flow per direction, cubic and BBR."""
        link = self.links[link]
        result = {}
        for direction, reverse in (("there", False), ("back", True)):
            for cc in ("cubic", "bbr"):
                server = self.popen(
                    link.b,
                    ["iperf3", "-s", "-1", "-B", link.addr(link.b), "--forceflush"],
                    cpus=cpus,
                    stdout=subprocess.PIPE,
                    text=True,
                )
                while "listening" not in server.stdout.readline():
                    if server.poll() is not None:
                        raise LabError("iperf3 server did not start")
                pin = ["taskset", "-c", cpus] if cpus else []
                out = self.run(
                    link.a,
                    *pin,
                    "iperf3",
                    "-c",
                    link.addr(link.b),
                    "-t",
                    str(seconds),
                    "-C",
                    cc,
                    "-J",
                    *(["-R"] if reverse else []),
                )
                server.wait(10)
                end = json.loads(out)["end"]
                mbit = end["sum_received"]["bits_per_second"] / 1e6
                result.setdefault(direction, {})[cc] = round(mbit, 2)
                way = link.profile.there if direction == "there" else link.profile.back
                if way.rate_mbit and mbit > way.rate_mbit * 1.01:
                    self.mismatch.append(
                        f"{link.name} {direction}: {cc} received {mbit:.1f} Mbit/s over "
                        f"the {way.rate_mbit} Mbit/s rate"
                    )
        return result


def _netstat(text):
    lines = [line.split() for line in text.splitlines()]
    values = {}
    for keys, nums in zip(lines[::2], lines[1::2]):
        values.update(zip(keys[1:], map(int, nums[1:])))
    return values


def _netem(qdiscs, handle=None):
    return [q for q in qdiscs if q["kind"] == "netem" and handle in (None, q["handle"])]


def _delta(new, old, key):
    return new[key] - old[key]


def _loss_tail(n, k, p):
    """Inclusive binomial tail on the observed side of the mean."""
    if p in (0, 1):
        return float(k == n * p)
    # Above the mean, count survivors so both tails sum downwards.
    q = 1 - p
    if k > n * p:
        k, p, q = n - k, q, p
    # Start at the observation: starting at zero can underflow on long runs.
    mass = math.exp(
        math.lgamma(n + 1)
        - math.lgamma(k + 1)
        - math.lgamma(n - k + 1)
        + k * math.log(p)
        + (n - k) * math.log(q)
    )
    tail = mass
    # P(X = k-1) / P(X = k) decreases as we move away from the mean.
    while k:
        mass *= k * q / ((n - k + 1) * p)
        if tail + mass == tail:
            break
        tail += mass
        k -= 1
    return tail


def _check(old, new, way, seconds, checks):
    """Rows and problems for one direction between two snapshots."""
    problems = []
    shaped = {}
    for q in _netem(new["sender"]):
        problems.append("netem on the sending host's interface")
        shaped = dict(sender_netem={k: q[k] for k in ("packets", "delayed", "dropped") if k in q})
    ingress = _delta(new["ingress"], old["ingress"], "packets")
    bands = {}
    for handle in ("10:", "20:"):
        (q1,) = _netem(old["router"], handle) or [None]
        (q2,) = _netem(new["router"], handle) or [None]
        if q2 is None or q1 is None:
            problems.append(f"router netem {handle} missing")
            return dict(ingress_packets=ingress), problems
        delta = {k: _delta(q2, q1, k) for k in ("packets", "bytes", "drops", "qlen")}
        for key in ("delayed", "dropped"):
            if key in q1 and key in q2:
                delta[key] = _delta(q2, q1, key)
        # Without netem skb counts, count packets sent plus the change in
        # queue depth. Generic drops include both random loss and overflow.
        delta["handled"] = delta.get("delayed", delta["packets"] + delta["qlen"]) + delta["drops"]
        bands[handle] = q2, delta
    q, d = bands["10:"]
    _, f = bands["20:"]
    # Packets lost on a veth were lost outside netem: the profile did not
    # decide them. Each hop must also deliver what the previous one sent.
    hops = [
        (k, {x: _delta(new[k], old[k], x) for x in ("packets", "dropped")})
        for k in ("sent", "ingress", "egress", "received")
    ]
    for name, hop in hops:
        if hop["dropped"]:
            problems.append(f"{hop['dropped']} packets dropped at {name} (outside netem)")
    for (a, x), (b, y) in (hops[0:2], hops[2:4]):
        if not _near(x["packets"], y["packets"]):
            problems.append(f"{x['packets']} packets {a}, {y['packets']} {b}")
    problems += _options(q["options"], way)
    delayed, dropped = d.get("delayed"), d.get("dropped")
    overflow = d["drops"] - dropped if dropped is not None else None
    handled = d["handled"] + f["handled"]
    rows = dict(
        seconds=round(seconds, 3),
        ingress_packets=ingress,
        sent_packets=d["packets"],
        delayed=delayed,
        dropped=dropped,
        overflow=overflow,
        backlog_packets=q["qlen"],
        sent_bytes=d["bytes"],
        egress_bytes=_delta(new["egress"], old["egress"], "bytes"),
        blackholed=f["handled"],
        **shaped,
    )
    # Every packet the router received went through one of its netem bands.
    if not _near(ingress, handled):
        problems.append(f"{ingress} packets entered the router, netem handled {handled}")
    # netem segments an aggregated skb after its loss draw: delayed counts
    # skbs, sent counts packets. Equal only when it saw single packets.
    skipped = []
    if delayed is None:
        skipped.append("aggregation check needs tc netem delayed")
    elif not _near(delayed, d["packets"] + d["qlen"]):
        problems.append(f"netem delayed {delayed} skbs but sent {d['packets']} packets")
    if overflow is None:
        skipped.append("queue overflow check needs tc netem dropped")
        if not way.loss and d["drops"]:
            problems.append(f"{d['drops']} drops on a lossless link")
    elif overflow:
        problems.append(f"{overflow} packets overflowed the netem queue")
    if delayed is None or dropped is None:
        skipped.append("random loss check needs tc netem delayed and dropped")
        rows.update(drops=d["drops"], skipped=skipped)
    else:
        trials = delayed + dropped
        tail = _loss_tail(trials, dropped, way.loss)
        cutoff = 1e-4 / checks / 2
        if tail <= cutoff:
            problems.append(
                f"loss {dropped}/{trials} outside profile {way.loss:.4%} "
                f"(binomial tail {tail:.3g} <= {cutoff:.3g})"
            )
    if way.rate_mbit and d["bytes"] * 8 / 1e6 > way.rate_mbit * 1.01 * seconds + 0.1:
        problems.append(f"{d['bytes']} bytes in {seconds:.1f} s exceed {way.rate_mbit} Mbit/s")
    return rows, problems


def _near(a, b):
    return abs(a - b) <= max(2, 1e-3 * max(a, b))


def _options(options, way):
    """Read-back of the profile netem: delay, jitter, loss, rate, limit."""
    got = dict(
        delay_ms=options.get("delay", {}).get("delay", 0) * 1e3,
        jitter_ms=options.get("delay", {}).get("jitter", 0) * 1e3,
        loss=options.get("loss-random", {}).get("loss", 0),
        rate_mbit=options.get("rate", {}).get("rate", 0) * 8 / 1e6 or None,
        limit=options.get("limit"),
    )
    want = dict(
        delay_ms=way.delay_ms,
        jitter_ms=way.jitter_ms,
        loss=way.loss,
        rate_mbit=way.rate_mbit,
        limit=LIMIT,
    )
    problems = []
    for key, value in want.items():
        # The delay tolerance would let a 0.1% loss profile read back as zero.
        tolerance = 1e-6 if key == "loss" else 1e-3
        if (value is None) != (got[key] is None) or (
            value is not None and not math.isclose(value, got[key], rel_tol=1e-3, abs_tol=tolerance)
        ):
            problems.append(f"netem {key} reads {got[key]}, profile {value}")
    return problems


def main():
    parser = argparse.ArgumentParser(description="iperf3 cubic and BBR over one netlab link")
    parser.add_argument("command", choices=["calibrate"])
    parser.add_argument("profile", help="a name in PROFILES, or RTT_MS[/LOSS%%[/MBIT]]")
    parser.add_argument("--seconds", type=int, default=8)
    parser.add_argument("--cpus", help="taskset list for iperf3")
    args = parser.parse_args()
    if args.profile in PROFILES:
        profile = PROFILES[args.profile]
    else:
        rtt, loss, rate = (args.profile.split("/") + [None, None])[:3]
        profile = symmetric(args.profile, float(rtt), float(loss or 0) / 100, rate and float(rate))
    if not shutil.which("iperf3"):
        raise SystemExit("missing iperf3")
    try:
        with Lab() as lab:
            lab.host("client")
            lab.host("server")
            lab.link("link", "client", "server", profile)
            result = dict(profile=profile.name, ping=lab.warm()["link"])
            result["receiver_mbit"] = lab.calibrate("link", args.seconds, args.cpus)
            report = lab.verify()
            result.update(link=report["link"], mismatch=report["mismatch"])
    except LabError as error:
        raise SystemExit(f"netlab: {error}") from None
    print(json.dumps(result))
    return 1 if result["mismatch"] else 0


if __name__ == "__main__":
    sys.exit(main())
