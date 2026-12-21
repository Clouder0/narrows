"""netlab checks, each with the counter-example it must catch.

Run: python3 -B bench/test_netlab.py (about a minute, a few MB per transfer).
Loss simulates counters. Network tests use fresh labs, watched from outside
by the isolation test.
"""

import functools
import json
import math
import os
import random
import socket
import subprocess
import sys
import traceback
import unittest
from pathlib import Path

import netlab
from netlab import Lab, symmetric

HERE = Path(__file__).resolve().parent


def transfer(lab, link, size="8M"):
    """One iperf3 upload of `size` from the link's host a to host b."""
    link = lab.links[link]
    server = lab.popen(
        link.b,
        ["iperf3", "-s", "-1", "-B", link.addr(link.b), "--forceflush"],
        stdout=subprocess.PIPE,
        text=True,
    )
    while "listening" not in server.stdout.readline():
        assert server.poll() is None, "iperf3 server did not start"
    lab.run(link.a, "iperf3", "-c", link.addr(link.b), "-n", size)
    server.wait(10)
    server.stdout.close()


def pair(test, lab, link):
    """Two TCP connections from host a to one server port on host b, as a
    pool dials one database: [(client, server, a_port, b_port)]."""
    link = lab.links[link]
    with lab.inside(link.b):
        listener = socket.create_server((link.addr(link.b), 0))
    port = listener.getsockname()[1]
    connections = []
    for _ in range(2):
        with lab.inside(link.a):
            client = socket.create_connection((link.addr(link.b), port), timeout=5)
        server, _ = listener.accept()
        test.addCleanup(client.close)
        test.addCleanup(server.close)
        connections.append((client, server, client.getsockname()[1], port))
    listener.close()
    return connections


def silent(test, sock, timeout=1):
    sock.settimeout(timeout)
    with test.assertRaises(TimeoutError):
        sock.recv(1)


def forked(method):
    """Run a test in a forked child. A lab's user namespace is for good, so
    the test process itself stays in the host's namespaces (Isolation needs
    that) and labs never nest."""

    @functools.wraps(method)
    def run(self):
        read, write = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(read)
            status = 0
            try:
                try:
                    method(self)
                finally:
                    self.doCleanups()
            except BaseException:
                os.write(write, traceback.format_exc().encode())
                status = 1
            os._exit(status)
        os.close(write)
        with os.fdopen(read, "rb") as pipe:
            error = pipe.read().decode()
        _, status = os.waitpid(pid, 0)
        if status:
            self.fail(error or f"test child exited with status {status}")

    return run


# One bench/check.py run at 12e07ee0: one verify(), one WAN link.
# Sample sizes are netem delayed + dropped (including the warm-up).
PACKETS = (153_365, 62_158)
LOSS = 0.001


def snapshot(packets, dropped):
    """Consistent counters with the requested loss draws and correct tc options."""

    def direction(n, k):
        before = dict(packets=n, dropped=0)
        after = dict(packets=n - k, dropped=0, bytes=0)
        options = {"limit": netlab.LIMIT, "loss-random": {"loss": LOSS}}
        band = dict(kind="netem", packets=0, delayed=0, dropped=0, drops=0, bytes=0, qlen=0)
        shaped = dict(band, handle="10:", options=options, packets=n - k, delayed=n - k)
        router = [dict(shaped, dropped=k, drops=k), dict(band, handle="20:")]
        return dict(
            sent=before, ingress=before, egress=after, received=after, router=router, sender=[]
        )

    return dict(
        t=0, there=direction(packets[0], dropped[0]), back=direction(packets[1], dropped[1])
    )


class Counters(unittest.TestCase):
    def setUp(self):
        self.old = snapshot((0, 0), (0, 0))["there"]
        self.new = snapshot(PACKETS, (153, 62))["there"]

    def check(self, *missing, loss=LOSS):
        for snap in (self.old, self.new):
            for band in snap["router"]:
                for key in missing:
                    del band[key]
        return netlab._check(self.old, self.new, netlab.Way(loss=loss), 1, 2)

    def test_generic_stats(self):
        # Older tc reports only qdisc totals. Count queued packets and both
        # bands, but do not call every drop a random loss.
        shaped, fault = self.new["router"]
        shaped.update(packets=shaped["packets"] - 30, qlen=20)
        fault["drops"] = 10
        rows, problems = self.check("delayed", "dropped")
        self.assertEqual(problems, [])
        self.assertEqual(rows["blackholed"], 10)
        self.assertEqual(rows["drops"], 153)
        for key in ("delayed", "dropped", "overflow"):
            self.assertIsNone(rows[key])
        for check in ("aggregation", "overflow", "random loss"):
            self.assertIn(check, " ".join(rows["skipped"]))

    def test_generic_stats_still_catch_mismatches(self):
        self.new["router"][0]["packets"] -= 1000
        self.new["sender"] = [dict(kind="netem", handle="1:", packets=1)]
        _, problems = self.check("delayed", "dropped")
        self.assertIn("netem on the sending host's interface", problems)
        self.assertTrue(any("netem handled" in p for p in problems), problems)

    def test_partial_stats(self):
        self.new["router"][0]["drops"] += 1
        _, problems = self.check("delayed")
        self.assertIn("1 packets overflowed the netem queue", problems)

    def test_lossless_link_rejects_any_drop(self):
        del self.new["router"][0]["options"]["loss-random"]
        _, problems = self.check("delayed", "dropped", loss=0)
        self.assertEqual(problems, ["153 drops on a lossless link"])

    def test_aggregation_needs_only_delayed(self):
        self.new["router"][0]["delayed"] -= 1000
        _, problems = self.check("dropped")
        self.assertTrue(any("skbs but sent" in p for p in problems), problems)

    def test_full_stats(self):
        rows, problems = self.check()
        self.assertEqual(problems, [])
        self.assertNotIn("skipped", rows)
        self.assertEqual(rows["dropped"], 153)
        self.assertEqual(rows["overflow"], 0)


class Loss(unittest.TestCase):
    def setUp(self):
        self.lab = Lab()
        self.lab.links["wan"] = netlab.Link("wan", "a", "b", 1, symmetric("check", 0, LOSS))
        self.lab._offload_problems = lambda link: []
        self.base = snapshot((0, 0), (0, 0))

    def fails(self, drops):
        for link in self.lab.links.values():
            link.base = self.base
        now = snapshot(PACKETS, drops)
        self.lab.snapshot = lambda link: now
        return bool(self.lab.verify()["mismatch"])

    def test_run_probability(self):
        # Independently sum the binomial mass from zero for these fixed n.
        # Hold the other direction at its mean to isolate each rejection set.
        before, after = [], []
        for i, n in enumerate(PACKETS):
            mean = n * LOSS
            bound = 3 * math.sqrt(mean * (1 - LOSS)) + 1
            drops = [round(m * LOSS) for m in PACKETS]
            mass = math.exp(n * math.log1p(-LOSS))
            old, new = [], []
            for k in range(n + 1):
                drops[i] = k
                if abs(k - mean) > bound:
                    old.append(mass)
                if self.fails(drops):
                    new.append(mass)
                mass *= (n - k) * LOSS / ((k + 1) * (1 - LOSS))
                if not mass:
                    break
            before.append(math.fsum(old))
            after.append(math.fsum(new))
            print(
                f"{n} packets: {before[-1]:.9g} -> {after[-1]:.9g} (limit {1e-4 / len(PACKETS):g})"
            )
        # Independence gives the typical rate. The union bound needs none.
        old_run = 1 - math.prod(1 - p for p in before)
        new_run = 1 - math.prod(1 - p for p in after)
        print(f"check.py {PACKETS} p={LOSS}: false failure {old_run:.9g} -> {new_run:.9g}")
        self.assertGreater(old_run, 0.003)
        self.assertLessEqual(max(after), 1e-4 / len(PACKETS))
        self.assertLessEqual(sum(after), 1e-4)

    def test_seeded_runs(self):
        for rate in (LOSS, 0, 2 * LOSS, 0.01):
            with self.subTest(rate=rate):
                rng = random.Random(484)
                failures = sum(
                    self.fails([rng.binomialvariate(n, rate) for n in PACKETS])
                    for _ in range(10_000)
                )
                print(f"check.py loss {rate:.2%}: {failures}/10000 rejected")
                if rate == LOSS:
                    self.assertLessEqual(failures, 1)
                else:
                    self.assertEqual(failures, 10_000)

    def test_loss_tail_edges(self):
        # Even a single loss is impossible on a lossless link.
        self.assertEqual(netlab._loss_tail(100, 1, 0), 0)
        self.assertEqual(netlab._loss_tail(100, 99, 1), 0)
        self.assertEqual(netlab._loss_tail(0, 0, LOSS), 1)
        # P(X=0) underflows for this run, but the mean is still plausible.
        self.assertGreater(netlab._loss_tail(1_000_000, 1000, LOSS), 0.49)

    def test_all_directions_share_the_budget(self):
        # P(X <= 105) lies between the per-tail budgets for four and two checks.
        self.assertTrue(self.fails((105, 62)))
        self.lab.links["other"] = netlab.Link("other", "c", "d", 2, symmetric("t", 0, LOSS))
        self.assertFalse(self.fails((105, 62)))
        self.assertTrue(self.fails((103, 62)))


class Netlab(unittest.TestCase):
    def lab(self, profile):
        lab = self.enterContext(Lab())
        lab.host("a")
        lab.host("b")
        lab.link("ab", "a", "b", profile)
        return lab

    def test_router_shaping_counts_every_packet(self):
        # Positive control: loss on the router's egress is per packet and
        # inside the acceptance interval. Account for every incoming packet.
        lab = self.lab(symmetric("t", 4, 0.01, 200))
        self.assertEqual(lab.warm()["ab"]["profile_rtt_ms"], 4)
        transfer(lab, "ab")
        report = lab.verify()
        self.assertEqual(report["mismatch"], [])
        there = report["ab"]["there"]
        if "skipped" in there:
            self.assertIn("random loss", " ".join(there["skipped"]))
            self.assertGreater(there["drops"], 0)
            self.assertEqual(
                there["ingress_packets"],
                there["sent_packets"] + there["backlog_packets"] + there["drops"],
            )
        else:
            self.assertGreater(there["dropped"], 0)
            self.assertEqual(there["ingress_packets"], there["delayed"] + there["dropped"])

    def test_sender_shaping_is_a_mismatch(self):
        # Counter-example: the old placement, netem on the sender's interface.
        # TCP sees those drops locally and backs off before losing packets,
        # so the loss rate is not the profile's.
        lab = self.lab(symmetric("t", 4, 0.01, 200))
        lab.run(
            "ab",
            "tc",
            "qdisc",
            "change",
            "dev",
            "b",
            "parent",
            "1:1",
            "handle",
            "10:",
            "netem",
            "delay",
            "2ms",
            "rate",
            "200mbit",
            "limit",
            str(netlab.LIMIT),
        )
        lab.run(
            "a",
            "tc",
            "qdisc",
            "add",
            "dev",
            "ab",
            "root",
            "netem",
            "loss",
            "1%",
            "limit",
            str(netlab.LIMIT),
        )
        transfer(lab, "ab")
        report = lab.verify()
        mismatch = report["mismatch"]
        self.assertIn("ab there: netem on the sending host's interface", mismatch)
        if "skipped" in report["ab"]["there"]:
            self.assertIn("ab there: netem loss reads 0, profile 0.01", mismatch)
        else:
            self.assertTrue(any(p.startswith("ab there: loss 0/") for p in mismatch), mismatch)

    def test_changed_loss_is_a_mismatch_without_traffic(self):
        # Even with no draws, tc read-back must catch disabled or doubled loss.
        lab = self.lab(symmetric("t", 10, LOSS))
        change = ["tc", "qdisc", "change", "dev", "b", "parent", "1:1", "handle", "10:", "netem"]
        for rate in (0, 2 * LOSS, 0.01):
            lab.run("ab", *change, *netlab.Way(5, loss=rate).netem())
            mismatch = lab.verify()["mismatch"]
            self.assertIn(f"ab there: netem loss reads {rate}, profile {LOSS}", mismatch)

    def test_changed_delay_is_a_mismatch(self):
        # Counter-example: one direction's delay differs from the profile.
        lab = self.lab(symmetric("t", 40))
        lab.run(
            "ab",
            "tc",
            "qdisc",
            "change",
            "dev",
            "a",
            "parent",
            "1:1",
            "handle",
            "10:",
            "netem",
            "delay",
            "10ms",
            "limit",
            str(netlab.LIMIT),
        )
        lab.warm()
        mismatch = lab.verify()["mismatch"]
        self.assertTrue(any(p.startswith("ab: ping RTT 30.") for p in mismatch), mismatch)
        self.assertIn("ab back: netem delay_ms reads 10.0, profile 20.0", mismatch)
        self.assertEqual(len(mismatch), 2, mismatch)

    def test_offload_is_a_mismatch(self):
        # Counter-example: GRO on the router's ingress hands netem large
        # skbs, which it drops or keeps whole.
        lab = self.lab(symmetric("t", 4, 0.01, 200))
        lab.run("ab", "ethtool", "-K", "a", "gro", "on")
        lab.run("a", "ethtool", "-K", "ab", "tso", "on", "gso", "on")
        transfer(lab, "ab")
        report = lab.verify()
        mismatch = report["mismatch"]
        self.assertIn("ab: ab/a generic-receive-offload on", mismatch)
        self.assertIn("ab: a/ab generic-segmentation-offload on", mismatch)
        there = report["ab"]["there"]
        if there["delayed"] is None:
            self.assertIn("aggregation", " ".join(there["skipped"]))
        else:
            self.assertTrue(any("skbs but sent" in p for p in mismatch), mismatch)

    def test_drop_after_the_router_is_a_mismatch(self):
        # Counter-example: a packet lost on a veth behind netem is loss the
        # profile did not decide (in bursts: the CPU backlog, without GRO).
        lab = self.lab(symmetric("t", 2))
        lab.run("b", "ip", "link", "set", "dev", "ab", "mtu", "1400")
        ping = lab.command(
            "a",
            [
                "ping",
                "-q",
                "-c",
                "3",
                "-i",
                "0.05",
                "-W",
                "1",
                "-M",
                "do",
                "-s",
                "1472",
                lab.addr("ab", "b"),
            ],
        )
        subprocess.run(ping, capture_output=True)
        mismatch = lab.verify()["mismatch"]
        self.assertIn("ab there: 3 packets dropped at egress (outside netem)", mismatch)
        self.assertIn("ab: b/ab MTU 1400", mismatch)

    def test_overflow_is_a_mismatch(self):
        # Counter-example: a queue too short for the BDP drops by overflow,
        # which is not the profile's random loss.
        self.addCleanup(setattr, netlab, "LIMIT", netlab.LIMIT)
        netlab.LIMIT = 20
        lab = self.lab(symmetric("t", 20, 0, 10))
        transfer(lab, "ab", "2M")
        report = lab.verify()
        expected = (
            "drops on a lossless link"
            if report["ab"]["there"]["overflow"] is None
            else "overflowed the netem queue"
        )
        self.assertTrue(any(expected in p for p in report["mismatch"]), report)

    def test_blackhole_drops_only_its_connection(self):
        # Both connections share the server port: only the 4-tuple tells
        # them apart, in both directions.
        lab = self.lab(symmetric("t", 2))
        (c1, s1, a1, b1), (c2, s2, _, _) = pair(self, lab, "ab")
        lab.blackhole("ab", a_port=a1, b_port=b1)
        for sock, data in ((c1, b"x"), (s1, b"w"), (c2, b"y"), (s2, b"z")):
            sock.sendall(data)
        s2.settimeout(2)
        c2.settimeout(2)
        self.assertEqual((s2.recv(1), c2.recv(1)), (b"y", b"z"))
        silent(self, s1)
        silent(self, c1, 0.1)
        report = lab.verify()
        self.assertGreater(report["ab"]["there"]["blackholed"], 0)
        self.assertGreater(report["ab"]["back"]["blackholed"], 0)
        lab.restore("ab")
        s1.settimeout(5)
        c1.settimeout(5)
        # Retransmitted after the restore.
        self.assertEqual((s1.recv(1), c1.recv(1)), (b"x", b"w"))
        self.assertEqual(report["mismatch"] + lab.verify()["mismatch"], [])

    def test_whole_link_blackhole(self):
        lab = self.lab(symmetric("t", 2))
        connections = pair(self, lab, "ab")
        lab.blackhole("ab")
        for client, server, _, _ in connections:
            client.sendall(b"x")
            server.sendall(b"y")
        for client, server, _, _ in connections:
            silent(self, server, 0.5)
            silent(self, client, 0.1)

    def test_blackholed_traffic_without_a_fault_is_a_mismatch(self):
        # Counter-example: a filter added behind the lab's back.
        lab = self.lab(symmetric("t", 2))
        lab.run("ab", "tc", "filter", "add", "dev", "b", "parent", "1:", "protocol", "ip",
                "prio", "1", "u32", "match", "u32", "0", "0", "flowid", "1:2")  # fmt: skip
        subprocess.run(lab.command("a", ["ping", "-c", "2", "-i", "0.05", "-W", "1",
                                         lab.addr("ab", "b")]), capture_output=True)  # fmt: skip
        mismatch = lab.verify()["mismatch"]
        self.assertIn("ab there: 2 packets blackholed without a fault", mismatch)

    def test_traffic_off_the_link_is_a_mismatch(self):
        # Counter-example: a peer in the same host talks over lo, so the
        # profile shapes nothing; carried= says how much the link must see.
        lab = self.lab(symmetric("t", 20))
        with lab.inside("a"):
            listener = self.enterContext(socket.create_server((lab.addr("ab", "a"), 0)))
            client = self.enterContext(socket.create_connection(listener.getsockname()))
        server, _ = listener.accept()
        self.addCleanup(server.close)
        client.sendall(bytes(1 << 20))
        report = lab.verify(carried={"ab": (1 << 20, 0)})
        self.assertIn("ab there: carried 0 bytes, expected 1048576", report["mismatch"])
        transfer(lab, "ab", "2M")
        self.assertEqual(lab.verify(carried={"ab": (2 << 20, 0)})["mismatch"], [])

    def test_reset_kills_only_its_connection(self):
        lab = self.lab(symmetric("t", 2))
        (c1, s1, a1, b1), (c2, s2, _, _) = pair(self, lab, "ab")
        self.assertEqual(lab.reset("a", local_port=a1, remote_port=b1), 1)
        s1.settimeout(2)
        try:
            self.assertEqual(s1.recv(1), b"")
        except ConnectionResetError:
            pass
        c2.sendall(b"y")
        s2.settimeout(2)
        self.assertEqual(s2.recv(1), b"y")
        self.assertEqual(lab.reset("a", remote_port=1), 0)

    def test_processes_run_in_their_host(self):
        lab = self.lab(symmetric("t", 2))
        probe = ["sh", "-c", "id -u; stat -L -c %i /proc/self/ns/net"]
        inode = str(os.fstat(lab.fds["b"]).st_ino)
        out = subprocess.check_output(lab.command("b", probe), text=True)
        self.assertEqual(out.split(), ["0", inode])
        # PostgreSQL refuses root: a nested user namespace maps it to 1000.
        out = subprocess.check_output(lab.command("b", probe, uid=1000), text=True)
        self.assertEqual(out.split(), ["1000", inode])
        child = lab.popen("b", ["sleep", "30"])
        while Path(f"/proc/{child.pid}/comm").read_text() != "sleep\n":
            pass
        self.assertEqual(lab.where(child.pid), "b")
        self.assertIsNone(lab.where(os.getpid()))

    def test_unavailable_names_the_sysctl(self):
        script = "import netlab\ntry:\n netlab.Lab().__enter__()\nexcept netlab.LabError as e:\n print(e)"
        out = subprocess.run(
            [
                "unshare",
                "-Ur",
                "sh",
                "-c",
                f"echo 0 > /proc/sys/user/max_user_namespaces && exec {sys.executable} -B -c '{script}'",
            ],
            cwd=HERE,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        self.assertIn("sysctl user.max_user_namespaces is 0; set it to a positive number", out)


for _name, _test in list(vars(Netlab).items()):
    if _name.startswith("test_"):
        setattr(Netlab, _name, forked(_test))

HOST_NET = os.stat("/proc/self/ns/net").st_ino

ISOLATED = """
import json, os, socket, sys
from netlab import Lab, symmetric
with Lab() as lab:
    lab.host("a"); lab.host("b"); lab.link("ab", "a", "b", symmetric("t", 2))
    lab.popen("a", ["sleep", "30"])
    seen = {}
    with lab.inside("a"):
        for name, target in json.loads(sys.argv[1]).items():
            try:
                socket.create_connection(tuple(target), timeout=1).close()
                seen[name] = "connected"
            except OSError as error:
                seen[name] = type(error).__name__
        seen["routes"] = sorted(r["dst"] for r in json.loads(lab.run("a", "ip", "-j", "route")))
    seen["root"] = os.stat("/proc/self/ns/net").st_ino
    print(json.dumps(seen), flush=True)
    sys.stdin.readline()
"""


class Isolation(unittest.TestCase):
    def test_lab_does_not_touch_or_reach_the_host_network(self):
        def host_state():
            # What a lab could leave behind; other users of the machine may
            # change the rest (and IPv6 lifetimes tick), so compare these.
            def show(*cmd):
                return json.loads(subprocess.check_output(cmd, text=True) or "[]")

            return dict(
                links={i["ifname"] for i in show("ip", "-j", "link")},
                addrs={
                    (i["ifname"], a["local"])
                    for i in show("ip", "-j", "addr")
                    for a in i["addr_info"]
                },
                routes={r["dst"] for r in show("ip", "-j", "route")},
                qdiscs={(q["dev"], q["kind"], q["handle"]) for q in show("tc", "-j", "qdisc")},
            )

        # Seen from the host's own namespace, not from a lab of another test.
        self.assertEqual(os.stat("/proc/self/ns/net").st_ino, HOST_NET)
        before = host_state()
        listener = self.enterContext(socket.create_server(("127.0.0.1", 0)))
        targets = {"host_loopback": ["127.0.0.1", listener.getsockname()[1]]}
        for ifname, addr in before["addrs"]:
            if "." in addr and ifname != "lo":
                targets[f"host_{ifname}_{addr}"] = [addr, 22]
        child = subprocess.Popen(
            [sys.executable, "-B", "-c", ISOLATED, json.dumps(targets)],
            cwd=HERE,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(child.wait)
        self.addCleanup(child.stdout.close)
        self.addCleanup(child.stdin.close)
        seen = json.loads(child.stdout.readline())
        during = host_state()
        self.assertEqual(seen.pop("host_loopback"), "ConnectionRefusedError")
        self.assertEqual(seen.pop("routes"), ["10.1.0.0/24", "10.1.1.1"])
        self.assertNotEqual(seen.pop("root"), os.stat("/proc/self/ns/net").st_ino)
        self.assertTrue(all(v == "OSError" for v in seen.values()), seen)  # ENETUNREACH
        for key, items in during.items():
            self.assertEqual(items - before[key], set(), key)
        self.assertFalse(any(dev in ("a", "b", "ab") for dev in during["links"]))
        self.assertFalse(any(addr.startswith("10.1.") for _, addr in during["addrs"]))


if __name__ == "__main__":
    unittest.main()
