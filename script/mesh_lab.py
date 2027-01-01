#!/usr/bin/env python3
"""Real Linux links inside disposable namespaces. Never edit host interfaces."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import shutil
import signal
import subprocess as sp
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
from cluster import BIN, Lab, wait
from mesh import route


def command(*args):
    sp.run(args, check=True)


def address(i):
    return f"10.203.0.{i}"


def mac(i, j):
    return f"02:00:00:00:{i:02x}:{j:02x}"


class Network:
    def __init__(self, stack, count, delay, rate):
        self.delay = delay
        self.rate = rate
        self.prefix = {}
        self.pids = {}
        parent = os.readlink("/proc/self/ns/net")
        for i in range(1, count + 1):
            # EOF on the pipe also releases the keeper if the parent dies.
            child = stack.enter_context(sp.Popen(["unshare", "--net", "cat"], stdin=sp.PIPE))
            ns = f"/proc/{child.pid}/ns/net"
            wait(lambda: child.poll() is not None or os.readlink(ns) != parent)
            if child.poll() is not None:
                raise RuntimeError("Cannot create isolated node namespace")
            self.pids[i] = child.pid
            self.prefix[i] = ["nsenter", "--net=" + ns, "--"]
            self.ip(i, "link", "set", "lo", "up")
            self.ip(i, "addr", "add", address(i) + "/32", "dev", "lo")

    def ip(self, i, *args):
        command(*self.prefix[i], "ip", *args)

    def connect(self, a, b):
        # No default route. A daemon can address only immediate neighbors.
        self.ip(a, "link", "add", f"edge{b}", "type", "veth", "peer", "name",
                f"edge{a}", "netns", str(self.pids[b]))
        for i, j in [(a, b), (b, a)]:
            dev = f"edge{j}"
            self.ip(i, "link", "set", dev, "address", mac(i, j))
            self.ip(i, "link", "set", dev, "up")
            self.ip(i, "route", "add", address(j) + "/32", "dev", dev, "src", address(i))
            self.ip(i, "neigh", "replace", address(j), "lladdr", mac(j, i), "nud", "permanent", "dev", dev)
            command(*self.prefix[i], "tc", "qdisc", "add", "dev", dev, "root", "netem",
                    "delay", f"{self.delay}ms", "rate", f"{self.rate}mbit")


def experiment(lab, net, peer):
    last = lab.count
    tick = max(60, (net.delay + 2) * last * 4)
    for i in range(1, last):
        net.connect(i, i + 1)
    for i in range(1, last + 1):
        neighbors = range(1, last + 1) if not peer else [i, i - 1 if i > 1 else last]
        lines = [f"{'node' if j == i else 'peer'} {j} {address(j)} 47600" for j in neighbors]
        if peer:
            lines += ["domain peer 1", "capacity 255", "topic 255 1 lab/high", "reclaim 1000",
                      "policy lab/* 100 50 1000", "aggregate window 4000"]
        else:
            lines.append("domain 1 1")
        lines += ["mesh auto", "aggregate compact", "export 1 lab/*",
                  "sync 2000 200", f"timer {tick} {8 * tick}"]
        cfg = lab.path / f"{i}.conf"
        cfg.write_text("\n".join(lines) + "\n")
        with (lab.path / f"{i}.log").open("w") as log:
            lab.nodes[i] = sp.Popen([*net.prefix[i], BIN, "--net", cfg], env=lab.env(i),
                                    stdout=log, stderr=sp.STDOUT)
        wait(lambda: lab.nodes[i].poll() is not None or "network=ready" in lab.log(i))
        assert lab.nodes[i].poll() is None, lab.log(i)
    timeout = max(8, tick * 20 / 1000)
    wait(lambda: all(f"members={(1 << last) - 1:x} " in lab.log(i) for i in lab.nodes), timeout)
    tx, rx = lab.app(1), lab.app(last)
    assert rx("subscribe", "lab/*") > 0 and tx("init", "lab/x") == 0

    if peer:
        assert tx("init", "lab/high") == 0

    def send(hops, tag):
        topic = "lab/high" if peer and tag > 1 else "lab/x"
        wait(lambda: route(lab, 1, last) == (last if hops == 1 else 2, hops)
             and route(lab, last, 1) == (1 if hops == 1 else last - 1, hops), timeout)
        assert tx("publish", topic, tag, 32) == 0
        item = rx("poll", 3000)[1][0]
        assert item[0] == topic and item[2] == bytes([tag] * 32).hex()
        start = time.monotonic()
        assert tx("set", topic, tag, 64, 0) == tx("wait", topic, 3000) == 0
        elapsed = (time.monotonic() - start) * 1000
        item = rx("poll", 3000)[1][0]
        assert item[0] == topic and item[2] == bytes([tag] * 32).hex()
        print(f"PASS {last} namespaces, hops={hops}, PUB + SET, receipt in {elapsed:.1f} ms", flush=True)

    send(last - 1, 1)
    net.connect(1, last)
    send(1, 2)
    net.ip(1, "link", "set", f"edge{last}", "down")
    send(last - 1, 3)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--peer", action="store_true", help="one seed per node, scheduling and 255 slots")
    parser.add_argument("--nodes", type=int, default=5)
    parser.add_argument("--delay-ms", type=int, default=1)
    parser.add_argument("--rate-mbit", type=int, default=100)
    args = parser.parse_args()
    if not (4 <= args.nodes <= 64 and 0 <= args.delay_ms <= 20 and 1 <= args.rate_mbit <= 10000):
        parser.error("nodes 4..64, delay 0..20 ms, rate 1..10000 Mbit/s")
    if not __debug__ or not BIN.is_file():
        parser.error("Run make debug first and use Python without -O")
    for tool in ("unshare", "nsenter", "ip", "tc", "cat"):
        if not shutil.which(tool):
            parser.error(f"{tool} missing")
    # Always isolate the outer namespace before creating either veth end.
    parent = os.environ.pop("PLX_LAB_PARENT_NETNS", None)
    if not parent:
        os.environ["PLX_LAB_PARENT_NETNS"] = os.readlink("/proc/self/ns/net")
        os.execvp("unshare", ["unshare", "-Urn", "--", sys.executable, "-B", __file__, *sys.argv[1:]])
    if os.readlink("/proc/self/ns/net") == parent:
        parser.error("Expected an isolated network namespace")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        lab = Lab(Path(tmp), args.nodes)
        net = Network(stack, args.nodes, args.delay_ms, args.rate_mbit)
        try:
            experiment(lab, net, args.peer)
        except BaseException:
            for i in lab.nodes:
                print(lab.log(i)[-1200:], file=sys.stderr)
            raise
        finally:
            lab.cleanup()


if __name__ == "__main__":
    main()
