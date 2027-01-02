"""Local end-to-end checks with one OS process per daemon and per client."""
import ctypes as c
import json
import os
import re
from pathlib import Path
import signal
import select
import struct
import threading
import socket
import subprocess as sp
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
BUILD = Path(os.environ.get("PLX_BUILD", ROOT / "build")).resolve()
BIN = Path(os.environ.get("PLX_DAEMON", BUILD / "bin" / "plexusd"))
if not __debug__:
    raise RuntimeError("Run these tests without -O")
PMD = "--memif" in sys.argv
P = c.c_void_p
S = c.c_char_p
Z = c.c_size_t
I = c.c_int
U = c.c_uint64


class Message(c.Structure):
    _fields_ = [("topic", S), ("data", P), ("size", Z), ("kind", c.c_uint32),
                ("remote", c.c_uint32), ("version", U), ("source", U),
                ("stamp", U), ("age", U), ("delivery", U)]


class Snapshot(c.Structure):
    _fields_ = [("version", U), ("source", U), ("age", U),
                ("size", c.c_uint32), ("remote", c.c_uint32)]


def client_loop():
    lib = c.CDLL(str(BUILD / "lib/libplexus.so"))
    callback = c.CFUNCTYPE(None, c.POINTER(Message), P)
    received = []
    pin_test = hold = metadata = False

    @callback
    def record(msg, _):
        m = msg.contents
        if metadata:
            received.append([m.kind, m.remote, m.version, m.source, m.stamp, m.age, m.delivery])
            return
        if hold:
            print(json.dumps("in callback"), flush=True)
            sys.stdin.readline()
        if pin_test:
            for i in range(10):
                data = bytes([i]) * 65536
                if pub(ctx, m.topic, data, len(data)):
                    received.append("pin test failed to publish")
        received.append([m.topic.decode(), m.size, c.string_at(m.data, min(m.size, 32)).hex(),
                         c.string_at(m.data + m.size - 1, 1).hex() if m.size else ""])

    def bind(name, result, *args):
        f = getattr(lib, "plx_" + name)
        f.restype, f.argtypes = result, [P, *args]
        return f

    ctx = bind("open", P)(None)
    init = bind("topic_init", I, S, Z)
    small = bind("topic_init_small", I, S, Z)
    targets = bind("topic_targets", I, S)
    sub = bind("subscribe", I, S, callback, P)
    unsub = bind("unsubscribe", I, I)
    pub = bind("pub", I, S, P, Z)
    publish_set = bind("set", I, S, P, Z, I)
    wait_set = bind("set_wait", I, S, I)
    poll = bind("poll", I, I)
    snap = bind("snapshot", I, S, P, Z, P)
    for line in sys.stdin:
        op, topic, *args = json.loads(line)
        name = str(topic).encode()
        if op == "init":
            result = init(ctx, name, args[0] if args else 65536)
        elif op == "targets":
            result = targets(ctx, name)
        elif op == "small":
            result = small(ctx, name, args[0])
        elif op == "subscribe":
            result = sub(ctx, name, record, None)
        elif op == "unsubscribe":
            result = unsub(ctx, topic)
        elif op == "wait":
            result = wait_set(ctx, name, args[0])
        elif op == "set":
            payload = bytes([args[0]]) * args[1]
            result = publish_set(ctx, name, payload, len(payload), args[2])
        elif op in ("poll", "pin", "hold", "meta"):
            metadata = op == "meta"
            hold = op == "hold"
            pin_test = op == "pin"
            received.clear()
            result = [poll(ctx, topic), received]
        elif op == "snapshot":
            b = c.create_string_buffer(4096)
            info = Snapshot()
            rc = snap(ctx, name, b, len(b), c.byref(info))
            result = [rc, b.raw[:min(32, info.size)].hex(), info.version, info.source,
                      info.age, info.remote, info.size]
        elif op == "publish":
            payload = bytes([args[0]]) * args[1]
            result = pub(ctx, name, payload, len(payload))
        elif op == "burst":
            for k in range(args[0]):
                result = pub(ctx, name, bytes([k % 256]) * 128, 128)
                if result:
                    break
        print(json.dumps(result), flush=True)
    bind("close", None)(ctx)


def wait(check, timeout=5):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if check():
            return
        time.sleep(0.01)
    raise AssertionError(f"timeout at {check.__code__.co_filename}:{check.__code__.co_firstlineno}")


class Lab:
    def __init__(self, path, count):
        self.path, self.count = path, count
        self.clients, self.nodes = [], {}
        self.proxies = {}
        self.tag = f"plx{os.getpid()}_{count}_"
        # Wire and faults allocate proxy sockets before the daemons start.
        # Keep each endpoint bound so bind(..., 0) cannot select its port.
        self.reserved = {}
        self.ports = [0]
        for i in range(1, count + 1):
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.bind(("127.0.0.1", 0))
            self.reserved[i] = sock
            self.ports.append(sock.getsockname()[1])

    def env(self, i):
        return dict(os.environ, PLX_INSTANCE=self.tag + str(i))

    def log(self, i):
        return (self.path / f"{i}.log").read_text()

    def start(self, i, mask=1, demo=False, control=False, routes=None, exports=(), network=False,
              extra=(), candidates=None, timer=(40, 280), authority=1, config=None, **kw):
        cfg = self.path / f"{i}.conf"
        lines = []
        for j in range(1, self.count + 1):
            if j != i and candidates is not None and j not in candidates:
                if authority != "peer":
                    lines.append(f"member {j}")
                continue
            mac = f"02:00:00:00:00:0{j}"
            kind = "node" if i == j else "peer"
            ip = f"192.168.77.{j}" if PMD else "127.0.0.1"
            port = self.proxies.get((i, j), self.proxies.get(i, self.ports[j])) if i != j else self.ports[j]
            lines.append(f"{kind} {j} {ip} {port}" + (f" {mac}" if PMD and i != j else ""))
        if routes is None:
            routes = [(1, "x"), (1, "y"), (2, "z")]
        lines += [f"domain {authority} {mask}", f"timer {timer[0]} {timer[1]}"]
        lines += [f"topic {idx} {owner} {topic}" for idx, (owner, topic) in enumerate(routes, 1)]
        lines += [f"export {owner} {pattern}" for owner, pattern in exports]
        if not control:
            lines.append("sync 10000 100")
        if demo:
            example = (ROOT / "examples" / ("a.conf" if i == 1 else "b.conf")).read_text()
            lines = lines[:self.count] + [line for line in example.splitlines()
                                          if not line.startswith(("node ", "peer "))]
        if PMD:
            role = "server" if i == 1 else "client"
            cpu = sorted(os.sched_getaffinity(0))[i - 1]
            lines.append(f"dpdk {cpu} net_memif0,role={role},socket={self.tag},mac=02:00:00:00:00:0{i}")
        if config is not None:
            lines.insert(0, "network " + config)
        lines.extend(extra)
        cfg.write_text("\n".join(lines) + "\n")
        args = [BIN] if kw and not network else [BIN, "--net", cfg]
        if config is not None:
            args = [BIN, "--config", cfg]
        for k, v in kw.items():
            args += ["--" + k.replace("_", "-"), str(v)]
        with (self.path / f"{i}.log").open("w") as log:
            if i in self.reserved:
                self.reserved.pop(i).close()
            node = sp.Popen(args, env=self.env(i), stdout=log, stderr=sp.STDOUT)
        self.nodes[i] = node
        wait(lambda: node.poll() is not None or "arena ready" in self.log(i))
        assert node.poll() is None, self.log(i)

    def app(self, i):
        p = sp.Popen([sys.executable, __file__, "--client"], stdin=sp.PIPE, stdout=sp.PIPE,
                     text=True, env=self.env(i))
        self.clients.append(p)

        def begin(*args):
            p.stdin.write(json.dumps(args) + "\n")
            p.stdin.flush()

        def finish():
            assert select.select([p.stdout], [], [], 5)[0], "no client response"
            return json.loads(p.stdout.readline())

        def rpc(*args):
            begin(*args)
            return finish()

        rpc.begin = begin
        rpc.finish = finish
        rpc.ready = lambda: bool(select.select([p.stdout], [], [], 0.03)[0])
        rpc.process = p
        return rpc

    def stop(self, i, crash=False):
        p = self.nodes.pop(i)
        if p.poll() is None:
            p.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        try:
            rc = p.wait(timeout=6)
        except sp.TimeoutExpired:
            p.kill()
            p.wait()
            raise
        assert rc == (-9 if crash else 0), (rc, self.log(i))

    def cleanup(self):
        for sock in self.reserved.values():
            sock.close()
        self.reserved.clear()
        for p in self.clients:
            p.stdin.close()
            p.wait(timeout=3)
        # The memif client depends on the server's control socket. Disconnect
        # it first and let the server observe the loss before closing the port.
        # Always stop the remaining daemons even if one exit is abnormal.
        errors = []
        order = sorted(self.nodes, reverse=True) if PMD else list(self.nodes)
        for i in order:
            try:
                if PMD and i == 1 and self.nodes[i].poll() is None:
                    def detached():
                        log = self.log(1)
                        # The admission lease can expire just before the
                        # heartbeat lease. Both paths reset the peer.
                        down = max(log.rfind("peer=2 link=down"), log.rfind("peer=2 up=0 allowed=0"))
                        return self.nodes[1].poll() is not None or down >= log.rfind("peer=2 link=up")
                    wait(detached, 5)
            except AssertionError as error:
                errors.append(error)
            try:
                self.stop(i)
            except (AssertionError, sp.TimeoutExpired) as error:
                errors.append(error)
        if errors:
            raise errors[0]


def pair(lab):
    lab.start(1, demo=True)
    lab.start(2, demo=True)
    app = BUILD / "bin/plxsync"
    b = sp.Popen([app, "b"], stdout=sp.PIPE, env=lab.env(2), text=True)
    try:
        assert select.select([b.stdout], [], [], 4)[0]
        assert "B ready" in b.stdout.readline()
        a = sp.run([app, "a"], env=lab.env(1), timeout=15, text=True, capture_output=True)
        assert not a.returncode and "final=10000 " in a.stdout, (a.stdout, a.stderr)
        output = b.communicate(timeout=5)[0]
        assert not b.returncode and "final=10000 " in output, output
        print(a.stdout.strip(), output.strip(), sep="\n")
    finally:
        if b.poll() is None:
            b.kill()
            b.wait()
    lab.cleanup()
    row = lab.log(1).split("plexusd: net")[-1].splitlines()[0]
    stats = {k: int(v) for k, v in re.findall(r"(packets|bytes|items|skipped)=(\d+)", row)}
    assert 0 < stats["packets"] < stats["items"] <= 2 * stats["packets"]
    assert stats["skipped"] > 0
    assert 2 <= int(re.search(r"offers=(\d+)", row)[1]) < 100
    assert lab.log(1).count("owner=1 name=imu.") == 2
    print("PASS pair", stats)


def basic(lab):
    lab.start(1)
    lab.start(2, 3)
    a, b = lab.app(1), lab.app(2)
    for client in (a, b):
        for name in "xyz":
            assert client("init", name) == 0
    assert a("publish", "x", 1, 256) == 0
    assert a("publish", "y", 2, 256) == 0
    assert b("publish", "x", 7, 1) == -1
    assert b("publish", "z", 3, 1) == 0
    assert a("subscribe", "z") > 0
    wait(lambda: "members=3 " in lab.log(2))
    wait(lambda: a("snapshot", "z")[1] == "03")
    assert b("snapshot", "x")[0] == -5
    first = b("subscribe", "x")
    second = b("subscribe", "x")
    assert first > 0 and second > first and b("subscribe", "y") > 0
    wait(lambda: b("snapshot", "y")[1] == "02" * 32)
    snap = b("snapshot", "x")
    assert snap[:4] == [0, "01" * 32, 1, 1] and snap[5:] == [1, 256], snap
    assert b("poll", 80) == a("poll", 80) == [0, []]
    assert b("poll", 250) == [0, []]
    assert b("snapshot", "x")[4] > snap[4] + 150000000
    assert b("unsubscribe", first) == 0
    assert a("burst", "x", 15000) == 0
    wait(lambda: b("snapshot", "x")[3] == 15001)
    assert b("snapshot", "x")[2] < 100
    assert b("unsubscribe", second) == 0
    time.sleep(0.16)
    assert a("publish", "x", 77, 1) == 0
    time.sleep(0.25)
    assert b("snapshot", "x")[3] == 15001
    assert b("subscribe", "x") > 0
    wait(lambda: b("snapshot", "x")[1] == "4d")
    assert b("poll", 50) == [0, []]
    assert a("publish", "x", 9, 1092) == 0
    wait(lambda: b("snapshot", "x")[6] == 1092)
    assert a("publish", "x", 9, 1093) == 0
    time.sleep(0.13)
    assert b("snapshot", "x")[6] == 1092
    assert a("publish", "x", 0, 0) == 0
    wait(lambda: b("snapshot", "x")[6] == 0)
    wait(lambda: "filter=3 " in lab.log(1))
    print("PASS bidirectional, interest, siblings, coalescing, rate, age, refresh, MTU, empty payload")
    if PMD:
        return
    lab.stop(1, crash=True)
    wait(lambda: "partition peer=1" in lab.log(2))
    assert b("publish", "z", 8, 1) == 0
    lab.start(1)
    a = lab.app(1)
    assert a("init", "x") == a("publish", "x", 99, 1) == 0
    wait(lambda: b("snapshot", "x")[1] == "63")
    assert b("snapshot", "x")[3] == 1
    b.process.kill()
    b.process.wait()
    time.sleep(0.15)
    lab.stop(2)
    lab.start(2)
    b = lab.app(2)
    assert b("init", "x") == 0 and b("subscribe", "x") > 0
    wait(lambda: b("snapshot", "x")[1] == "63")
    print("PASS sender restart, client crash, receiver restart and static final value")


def mesh(lab):
    lab.start(1)
    lab.start(2, 2)
    lab.start(3)
    wait(lambda: "members=5 " in lab.log(3))
    wait(lambda: any("denied=0 " not in row for row in lab.log(2).split("plexusd: net")[1:]))
    assert "members=7 " not in lab.log(1)
    lab.stop(2)
    lab.start(2)
    wait(lambda: all("members=7 " in lab.log(i) for i in (1, 2, 3)))
    b, d = lab.app(2), lab.app(3)
    assert b("init", "z") == d("init", "z") == 0
    assert d("subscribe", "z") > 0
    a = lab.app(1)
    assert a("init", "z") == 0 and a("subscribe", "z") > 0
    wait(lambda: all(re.search(rf"peer={i} up=1 allowed=1 filter=4 ", lab.log(2)) for i in (1, 3)))
    assert b("set", "z", 13, 1, 0) == b("wait", "z", 1500) == 0
    assert a("poll", 500) == d("poll", 500) == [1, [["z", 1, "0d", "0d"]]]
    assert b("publish", "z", 5, 1) == 0
    wait(lambda: d("snapshot", "z")[1] == "05")
    lab.nodes[1].send_signal(signal.SIGSTOP)
    try:
        wait(lambda: all("partition peer=1" in lab.log(i) for i in (2, 3)))
        assert b("set", "z", 14, 1, 500) == b("wait", "z", 0) == 0
        assert b("publish", "z", 6, 1) == 0
        time.sleep(0.3)
        assert d("snapshot", "z")[1] == "05"
    finally:
        lab.nodes[1].send_signal(signal.SIGCONT)
    wait(lambda: d("snapshot", "z")[1] == "06")
    wait(lambda: a("snapshot", "z")[1] == "06")
    assert b("set", "z", 15, 1, 0) == b("wait", "z", 1500) == 0
    assert a("poll", 500) == d("poll", 500) == [1, [["z", 1, "0f", "0f"]]]
    print("PASS three nodes, SET fanout, deny, grant, partition with peers alive, rejoin")


def faults(lab):
    # A transparent test relay on loopback. Decode independently of the C
    # implementation and delay/lose only the selected protocol records.
    ends = {}
    seen = []
    blocked = set()
    stop = threading.Event()
    header = struct.Struct("<4sBBHHBBQQQQQ")
    for node in (1, 2):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind(("127.0.0.1", 0))
        lab.proxies[node] = s.getsockname()[1]
        ends[node] = s

    def deliver(dst, packet):
        ends[dst].sendto(packet, ("127.0.0.1", lab.ports[dst]))

    def forward():
        while not stop.is_set():
            for sock in select.select(list(ends.values()), [], [], 0.02)[0]:
                packet = sock.recv(2048)
                seen.append((time.monotonic(), packet))
                if packet[5] not in blocked:
                    deliver(packet[11], packet)

    def frames():
        return [(t, p) for t, p in seen.copy() if p[5] == 17 and p[10] == 1]

    thread = threading.Thread(target=forward)
    thread.start()
    try:
        lab.start(1, exports=[(1, "late/*")])
        lab.start(2, exports=[(1, "late/*")])
        a, b = lab.app(1), lab.app(2)
        for name in "xy":
            assert a("init", name) == b("init", name) == 0
            assert a("publish", name, 41, 32) == 0
        # Deliver both filter bits together. Otherwise two independent
        # refresh clocks can stay offset and never form a two-item frame.
        blocked.update((5, 17))
        assert b("subscribe", "x") > 0 and b("subscribe", "y") > 0
        blocked.remove(5)
        wait(lambda: any(len(p) == 164 for _, p in frames()))
        frame = next(p for _, p in frames() if len(p) == 164)
        assert frame[60] == 1 and frame[112] == 2
        # A malformed second record must also prevent the first from applying.
        for pos, byte in [(4, 9), (6, 1), (10, 2), (11, 1), (112, 1), (115, 255)]:
            bad = bytearray(frame)
            bad[pos] = byte
            deliver(2, bad)
        deliver(2, frame[:51])
        deliver(2, frame + bytes(1500))
        time.sleep(0.06)
        assert b("snapshot", "x")[0] == -5
        blocked.remove(17)
        wait(lambda: b("snapshot", "x")[1] == "29" * 32)
        assert b("snapshot", "y")[1] == "29" * 32
        assert b("poll", 0) == [0, []]
        assert a("publish", "x", 42, 32) == 0
        wait(lambda: b("snapshot", "x")[1] == "2a" * 32)
        assert b("snapshot", "x")[2:4] == [2, 2]
        deliver(2, frame)
        time.sleep(0.05)
        assert b("snapshot", "x")[2:4] == [2, 2]
        # Withhold the authority view only. HELLO/WELCOME still flow.
        blocked.add(4)
        wait(lambda: "members=0 " in lab.log(2).split("members=3 ")[-1])
        assert a("publish", "x", 43, 32) == 0
        time.sleep(0.20)
        assert b("snapshot", "x")[1] == "2a" * 32
        blocked.remove(4)
        wait(lambda: b("snapshot", "x")[1] == "2b" * 32)
        # Reboot the source. Its new sequence starts at 1. Old session
        # datagrams are invalid even with a higher source version.
        old = [p for _, p in frames() if p[60] == 1 and p[80] == 43][-1]
        lab.stop(1)
        lab.start(1, exports=[(1, "late/*")])
        a = lab.app(1)
        assert a("init", "x") == a("publish", "x", 44, 32) == 0
        wait(lambda: b("snapshot", "x")[1] == "2c" * 32)
        deliver(2, old)
        time.sleep(0.05)
        assert b("snapshot", "x")[1] == "2c" * 32
        # Drop the request first, then drop receipts. Injecting old receipts
        # and replaying an accepted SET cannot complete a different delivery.
        assert b("poll", 500)[0] == 1
        # A dropped FILTER alone must not make an online subscriber disappear.
        blocked.add(5)
        time.sleep(0.42)
        blocked.update((18, 19))
        assert a("set", "x", 45, 1, 0) == 0
        assert a("set", "x", 99, 1, 25) == -13
        a.begin("wait", "x", 2200)
        wait(lambda: sum(p[5] == 18 for _, p in seen.copy()) >= 2)
        assert not select.select([a.process.stdout], [], [], 0)[0]
        assert b("poll", 0) == [0, []]
        blocked.remove(18)
        blocked.remove(5)
        wait(lambda: sum(p[5] == 19 for _, p in seen.copy()) >= 2)
        command = next(p for _, p in seen.copy() if p[5] == 18)
        receipt = next(p for _, p in seen.copy() if p[5] == 19)
        assert len(command) == 73 and command[60:64] == bytes([1, 0, 1, 0])
        assert int.from_bytes(command[64:72], "little") > 0 and command[72] == 45
        assert len(receipt) == 72 and receipt[36:44] == command[36:44]
        assert receipt[64:] == command[64:72]
        wrong_revision = bytearray(receipt)
        wrong_revision[64] ^= 128
        deliver(1, wrong_revision)
        assert b("poll", 500) == [1, [["x", 1, "2d", "2d"]]]
        # Wait for the duplicate's receipt instead of spending most of the
        # 280 ms retry window sleeping in poll and readiness checks.
        before = len(seen)
        deliver(2, command)
        wait(lambda: any(p[5] == 19 for _, p in seen.copy()[before:]))
        assert b("poll", 0) == [0, []]
        assert not select.select([a.process.stdout], [], [], 0)[0]
        blocked.remove(19)
        deliver(1, receipt)
        assert a.finish() == 0
        blocked.add(19)
        assert a("set", "x", 46, 1, 0) == 0
        a.begin("wait", "x", 2200)
        assert b("poll", 500)[1][0][2] == "2e"
        deliver(1, receipt)
        deliver(2, command)
        assert not a.ready() and b("poll", 80) == [0, []]
        blocked.remove(19)
        assert a.finish() == 0
        # A healthy heartbeat must not keep an unconfirmed SET alive.
        blocked.add(19)
        before = len(seen)
        assert a("set", "x", 56, 1, 0) == 0
        assert b("poll", 500) == [1, [["x", 1, "38", "38"]]]
        assert a("wait", "x", 1500) == -14
        assert b("poll", 60) == [0, []]
        attempts = sum(p[5] == 18 for _, p in seen.copy()[before:])
        assert 1 < attempts < 30, attempts
        blocked.remove(19)
        # Lose every copy of a command. A best-effort retirement marker
        # can reject the delayed copy without tearing down the route.
        blocked.add(18)
        before = len(seen)
        assert a("set", "x", 57, 1, 0) == 0
        assert a("wait", "x", 1500) == -14
        wait(lambda: any(p[5] == 20 for _, p in seen.copy()[before:]))
        delayed = next(p for _, p in seen.copy()[before:] if p[5] == 18)
        deliver(2, delayed)
        assert b("poll", 100) == [0, []]
        blocked.remove(18)
        assert a("set", "x", 58, 1, 0) == a("wait", "x", 500) == 0
        assert b("poll", 500) == [1, [["x", 1, "3a", "3a"]]]
        print("PASS bounded SET and ACK loss, retirement, no duplicate, next write")
        # Delay only the registration receipt past the discovery deadline.
        # The old sample belongs to snapshots. The replayed ACK must still
        # carry the original cutoff and wake an already sleeping poll.
        blocked.add(6)
        c = lab.app(2)
        assert c("init", "y") == a("init", "y") == 0
        assert a("publish", "y", 52, 1) == 0
        wait(lambda: c("snapshot", "y")[1] == "34")
        assert c("subscribe", "y") > 0
        assert a("publish", "y", 53, 1) == 0
        wait(lambda: c("snapshot", "y")[1] == "35")
        # An unrelated X registration while Y's receipt is lost must
        # never move Y's original cutoff beyond the second publication.
        extra = lab.app(2)
        before = len(seen)
        assert extra("subscribe", "x") > 0
        wait(lambda: any(p[5] == 6 and p[10] == 1 for _, p in seen.copy()[before:]))
        c.begin("poll", 1500)
        assert not c.ready()
        blocked.remove(6)
        assert c.finish() == [1, [["y", 1, "35", "35"]]]
        extra.process.stdin.close()
        extra.process.wait(timeout=2)
        print("PASS FILTER_ACK loss, independent topic watermarks and wakeup")
        # Delay a SET past process replacement while a sibling keeps the
        # interest bit high. Only the original surviving slot may execute it.
        sibling = lab.app(2)
        assert sibling("init", "x") == 0
        assert sibling("subscribe", "x") > 0
        blocked.add(18)
        before = len(seen)
        assert a("set", "x", 50, 1, 0) == 0
        wait(lambda: any(p[5] == 18 for _, p in seen.copy()[before:]))
        delayed = next(p for _, p in seen.copy()[before:] if p[5] == 18)
        b.process.kill()
        b.process.wait(timeout=2)
        b = lab.app(2)
        assert b("init", "x") == 0 and b("subscribe", "x") > 0
        blocked.remove(18)
        assert a("wait", "x", 1000) == 0
        assert sibling("poll", 500) == [1, [["x", 1, "32", "32"]]]
        deliver(2, delayed)
        assert b("poll", 80) == sibling("poll", 0) == [0, []]
        assert a("set", "x", 51, 1, 0) == 0
        assert b("poll", 500) == sibling("poll", 500) == [1, [["x", 1, "33", "33"]]]
        assert a("wait", "x", 1000) == 0
        print("PASS delayed SET across subscriber restart with a live sibling")
        # HELLO and WELCOME survive, but the authority lease expires.
        # Release an old, never accepted datagram after re-admission.
        blocked.add(18)
        before = len(seen)
        assert a("set", "x", 54, 1, 0) == 0
        wait(lambda: any(p[5] == 18 for _, p in seen.copy()[before:]))
        delayed = next(p for _, p in seen.copy()[before:] if p[5] == 18)
        blocked.update((3, 4, 20))
        assert a("wait", "x", 1800) == -14
        wait(lambda: "members=0 " in lab.log(2).split("members=3 ")[-1])
        before = len(seen)
        blocked.difference_update((3, 4, 18, 20))
        wait(lambda: any(p[5] == 6 and p[10] == 1 and p[60] & 1
                         for _, p in seen.copy()[before:]))
        deliver(2, delayed)
        assert b("poll", 100) == sibling("poll", 0) == [0, []]
        assert a("set", "x", 55, 1, 0) == a("wait", "x", 1000) == 0
        assert b("poll", 500) == sibling("poll", 500) == [1, [["x", 1, "37", "37"]]]
        print("PASS grant expiry with live heartbeat, late SET rejected after re-admission")
        # Drop the first route announcements. After the receiver confirms
        # its mapping, a sustained burst must use only existing route IDs.
        listener = lab.app(2)
        assert listener("subscribe", "late/*") > 0
        blocked.add(7)
        before = len(seen)
        a.begin("init", "late/7")
        wait(lambda: sum(p[5] == 7 for _, p in seen.copy()[before:]) >= 2)
        blocked.remove(7)
        assert a.finish() == 0
        assert a("set", "late/7", 70, 1, 0) == a("wait", "late/7", 800) == 0
        assert listener("poll", 800) == [1, [["late/7", 1, "46", "46"]]]
        before = len(seen)
        assert a("burst", "late/7", 10000) == 0
        wait(lambda: listener("snapshot", "late/7")[3] == 10000)
        window = seen.copy()[before:]
        assert any(p[5] == 17 for _, p in window)
        assert not any(p[5] == 7 or b"late/7" in p for _, p in window)
        print("PASS routing OFFER loss, 10000 writes, no new OFFERs or inline names")
        # Before receipt, a disappearing target must fail the current SET.
        blocked.add(18)
        before = len(seen)
        assert a("set", "x", 47, 1, 0) == 0
        a.begin("wait", "x", 2000)
        wait(lambda: any(p[5] == 18 for _, p in seen.copy()[before:]))
        after = len(lab.log(1))
        lab.stop(2)
        assert a.finish() == -14
        # The command deadline can precede the last heartbeat's lease.
        # Verify loss of membership before testing the empty-target fast path.
        wait(lambda: "members=1 " in lab.log(1)[after:])
        assert a("set", "x", 48, 1, 200) == a("wait", "x", 0) == 0
        for _, packet in seen.copy():
            assert 52 <= len(packet) <= 1172
            magic, version, kind, flags, size, src, dst, *_ = header.unpack_from(packet)
            assert magic == b"PLX1" and version == 3 and kind in (1, 2, 3, 4, 5, 6, 7, 17, 18, 19, 20)
            assert flags == 0 and size == len(packet) - 52 and src + dst == 3
        print("PASS 52-byte wire, combined frame, malformed batch, final loss, stale session, grant timeout")
        print("PASS SET loss, ACK loss, deduplication, old receipts and target offline")
    finally:
        stop.set()
        thread.join()
        for sock in ends.values():
            sock.close()


def admission_only(lab):
    lab.start(1, control=True)
    lab.start(2, control=True)
    a, b = lab.app(1), lab.app(2)
    assert a("init", "x") == b("init", "x") == 0
    assert b("subscribe", "x") > 0
    assert a("publish", "x", 4, 33) == 0
    wait(lambda: "allowed=1 filter=1 " in lab.log(1))
    assert b("snapshot", "x")[0] == -5
    b.process.kill()
    b.process.wait()
    wait(lambda: "allowed=1 filter=0 " in lab.log(1).split("allowed=1 filter=1 ")[-1])
    print("PASS control-only mode, subscription propagation and disconnect cleanup")


def routing(lab):
    # Force different local IDs by pre-mapping in reverse order. No full
    # dynamic name appears in either config.
    rules = [(1, "node-info/*"), (2, "reply/*"), (2, "node-info/conflict*")]
    args = dict(routes=[(1, "fixed")], exports=rules)
    lab.start(1, **args)
    lab.start(2, **dict(args, exports=list(reversed(rules))))
    a, b = lab.app(1), lab.app(2)
    first, second = "node-info/7", "node-info/cpu/rate"
    assert b("subscribe", "node-info/*") > 0
    assert a("subscribe", "reply/ok") > 0
    assert b("init", second) == 0
    assert b("publish", second, 1, 1) == b("set", second, 1, 1, 0) == -1
    assert a("init", "node-info/conflict") == -1
    assert a("init", first, 32768) == -1
    # First SET must discover the existing wildcard and use the legacy layout.
    assert a("set", first, 7, 1, 0) == a("wait", first, 1000) == 0
    assert a("init", first) == 0
    assert a("publish", first, 9, 2) == a("set", first, 9, 0, 0) == -1
    assert b("poll", 1000) == [1, [[first, 1, "07", "07"]]]
    assert a("publish", second, 8, 1) == a("init", second) == 0
    assert b("poll", 1000) == [1, [[second, 1, "08", "08"]]]
    assert b("init", "reply/ok") == b("set", "reply/ok", 9, 1, 0) == 0
    assert a("poll", 1000) == [1, [["reply/ok", 1, "09", "09"]]]
    assert b("wait", "reply/ok", 500) == 0
    assert a("init", "fixed") == 0 and b("subscribe", "fixed") > 0
    assert a("set", "fixed", 10, 1, 0) == 0
    assert b("poll", 1000) == [1, [["fixed", 1, "0a", "0a"]]]
    # Publisher first. A late subscription only sees the next write.
    c = lab.app(2)
    assert c("subscribe", second) > 0 and c("poll", 50) == [0, []]
    assert a("set", second, 11, 1, 0) == 0
    assert b("poll", 1000) == c("poll", 1000) == [1, [[second, 1, "0b", "0b"]]]
    assert a("wait", second, 1000) == 0
    assert a("init", "private") == a("publish", "private", 12, 1) == 0
    assert c("subscribe", "private") > 0 and c("poll", 60) == [0, []]
    assert c("snapshot", "private")[0] == -5
    assert a("publish", "fixed", 13, 1) == 0
    status, messages = b("meta", 1000)
    assert status == 1 and len(messages) == 1, messages
    meta = messages[0]
    assert meta[:4] == [1, 1, 1, 1] and meta[4] > 0 and meta[5] >= 0 and meta[6] == 0, meta
    assert a("set", "fixed", 14, 1, 0) == 0
    status, messages = b("meta", 1000)
    assert status == 1 and len(messages) == 1, messages
    assert messages[0][:6] == [2, 1, 0, 0, 0, 0] and messages[0][6] > 0
    print("PASS routing", "memif" if PMD else "UDP", "auto discovery, reverse slot order, SET/PUB, exact, static, owner conflict, local isolation")


def routing_late_poll(lab):
    # The first subscriber does not poll while bindings, versions and
    # another subscription overtake its original registration receipt.
    for node in (1, 2):
        lab.start(node, routes=[], exports=[(1, "dev/*")])
    a, b, late = lab.app(1), lab.app(2), lab.app(2)
    assert b("subscribe", "dev/*") > 0
    names = [f"dev/{i}" for i in range(3)]
    for i, name in enumerate(names):
        assert a("init", name) == a("publish", name, i + 1, 1) == 0
    assert late("subscribe", "dev/*") > 0
    for name in names:
        wait(lambda: late("snapshot", name)[0] == 0)
    assert late("poll", 60) == [0, []]
    assert sorted(b("poll", 800)[1]) == [[name, 1, f"0{i+1}", f"0{i+1}"]
                                        for i, name in enumerate(names)]
    assert a("publish", names[0], 4, 1) == 0
    assert late("poll", 800) == b("poll", 800) == [1, [[names[0], 1, "04", "04"]]]
    print("PASS routing late first poll, independent registration cutoffs")


def routing_restart(lab):
    args = dict(routes=[], exports=[(1, "sensor/*")])
    lab.start(2, **args)
    b = lab.app(2)
    assert b("subscribe", "sensor/*") > 0
    for generation, order in enumerate((("x", "y"), ("y", "x"))):
        lab.start(1, **args)
        a = lab.app(1)
        for i, key in enumerate(order):
            name = "sensor/" + key
            value = generation * 10 + i + 1
            assert a("init", name) == 0
            for op in ("set", "publish"):
                extra = [0] if op == "set" else []
                assert a(op, name, value, 1, *extra) == 0
                assert b("poll", 1000) == [1, [[name, 1, f"{value:02x}", f"{value:02x}"]]]
                assert a("wait", name, 1000) == 0
        if not generation:
            lab.stop(1, crash=True)
            wait(lambda: "partition peer=1" in lab.log(2))
    print("PASS routing source reboot with reversed IDs, surviving wildcard and first SET/PUB")


def routing_full(lab):
    # All 64 bits, including the sign bit. Each snapshot fills a datagram.
    for node in (1, 2):
        lab.start(node, routes=[], exports=[(1, "full/*")])
    a, b = lab.app(1), lab.app(2)
    sub = b("subscribe", "full/*")
    assert sub > 0
    names = [f"full/{i}" for i in range(64)]
    for name in names:
        assert a("init", name) == 0
    assert a("init", "full/overflow") == -7
    assert a("init", "private") == 0
    for i, name in enumerate(names):
        assert a("publish", name, i, 1092) == 0
    seen = set()
    end = time.monotonic() + 4
    while len(seen) < 64 and time.monotonic() < end:
        status, rows = b("poll", 300)
        assert status >= 0
        for name, length, _, last in rows:
            assert length == 1092 and names[int(last, 16)] == name
            seen.add(name)
    assert seen == set(names), set(names) - seen
    assert a("set", names[-1], 64, 1, 0) == a("wait", names[-1], 500) == 0
    assert b("poll", 500) == [1, [[names[-1], 1, "40", "40"]]]
    assert b("unsubscribe", sub) == 0
    wait(lambda: "allowed=1 filter=0 " in lab.log(1).split("name=full/63")[-1])
    assert a("set", names[-1], 65, 1, 0) == a("wait", names[-1], 0) == 0
    print("PASS routing 64 slots, quota, MTU rotation, high bit SET and withdrawal")


def routing_mesh(lab):
    rules = [(1, "dev/a/*"), (2, "dev/b/*")]
    for node in range(1, 4):
        lab.start(node, routes=[], exports=rules)
    a, b, c = [lab.app(i) for i in range(1, 4)]
    assert c("subscribe", "dev/*") > 0
    for sender, name, value in [(a, "dev/a/3", 1), (b, "dev/b/9", 2)]:
        assert sender("init", name) == sender("set", name, value, 1, 0) == 0
        assert c("poll", 1000) == [1, [[name, 1, f"0{value}", f"0{value}"]]]
        assert sender("wait", name, 500) == 0
    # Both destinations should use the same source read in a sampling tick.
    assert b("subscribe", "dev/a/3") > 0
    assert a("publish", "dev/a/3", 5, 1) == 0
    assert b("poll", 1000) == c("poll", 1000) == [1, [["dev/a/3", 1, "05", "05"]]]
    wait(lambda: re.search(r"reused=[1-9]", lab.log(1)))
    print("PASS routing three nodes, two owners, shared snapshot for two peers")


def wildcard(lab):
    # One registration, several concrete owners, separate PUB cursors and SET ACKs.
    remote = lab.count == 2
    routes = [(1, "node-info"), (1, "node-info/1"), (1, "node-info/2/rate"),
              (lab.count, "node-info/3"), (1, "node-info2"), (1, "unrelated")]
    if remote:
        for i in (1, 2):
            lab.start(i, routes=routes)
    else:
        lab.start(1, arena_bytes=67108864)
    a, b, d = lab.app(1), lab.app(lab.count), lab.app(lab.count)
    for owner, name in routes:
        assert (a if owner == 1 else d)("init", name) == 0
    assert a("publish", "node-info/1", 99, 1) == 0
    watch = b("subscribe", "node-info*")
    assert watch > 0
    wait(lambda: b("snapshot", "node-info/1")[1] == "63")
    assert b("poll", 60) == [0, []]  # registration excludes an older PUB

    def expect(*items):
        got = []
        end = time.monotonic() + 2
        while len(got) < len(items) and time.monotonic() < end:
            status, received = b("poll", 200)
            assert status >= 0
            got.extend((item[0], int(item[2], 16)) for item in received)
        assert sorted(got) == sorted(items), (got, items)

    publishers = {name: a if owner == 1 else d for owner, name in routes}
    for op in ("set", "publish"):
        for i, (_, name) in enumerate(routes):
            args = [i + 1, 1] + ([0] if op == "set" else [])
            assert publishers[name](op, name, *args) == 0
        expect(*[(name, i + 1) for i, (_, name) in enumerate(routes[:-1])])
        for _, name in routes:
            assert publishers[name]("wait", name, 800) == 0
        assert b("poll", 50) == [0, []]

    # Overlapping subscriptions have independent IDs. Removing one keeps
    # the exact subscription and its SET receipts alive.
    assert b("init", "node-info/1") == 0
    exact = b("subscribe", "node-info/1")
    assert exact > watch
    assert a("set", "node-info/1", 17, 1, 0) == 0
    expect(("node-info/1", 17), ("node-info/1", 17))
    assert a("wait", "node-info/1", 1000) == 0
    assert b("unsubscribe", watch) == 0 and b("unsubscribe", watch) == -5
    assert a("publish", "node-info/2/rate", 12, 1) == 0
    assert a("set", "node-info/1", 18, 1, 0) == 0
    expect(("node-info/1", 18))
    assert b("poll", 60) == [0, []]
    assert b("unsubscribe", exact) == 0
    paths = b("subscribe", "node-info/*")
    assert paths > exact
    for name in ("node-info", "node-info2", "node-info/1", "node-info/2/rate"):
        assert a("publish", name, 19, 1) == 0
    expect(("node-info/1", 19), ("node-info/2/rate", 19))
    assert b("poll", 60) == [0, []]
    assert b("unsubscribe", paths) == 0
    assert b("init", "node-info") == 0
    assert b("subscribe", "node-info") > 0
    assert a("publish", "node-info/1", 20, 1) == 0
    assert a("publish", "node-info", 21, 1) == 0
    expect(("node-info", 21))
    assert b("poll", 60) == [0, []]
    b.process.kill()
    b.process.wait(timeout=2)
    b = lab.app(lab.count)
    assert b("subscribe", "node-info*") > 0
    assert a("set", "node-info/1", 22, 1, 1000) == 0
    expect(("node-info/1", 22))
    assert b("poll", 50) == [0, []]
    print("PASS wildcard", "memif" if PMD else "UDP" if remote else "local",
          "mixed owners, PUB, SET, exact, overlap, unsubscribe, restart")


def wildcard_late(lab):
    lab.start(1, arena_bytes=67108864)
    a, b = lab.app(1), lab.app(1)
    watch = b("subscribe", "node-info*")
    assert watch > 0
    b.begin("poll", 1800)
    assert not b.ready()
    assert a("init", "other") == a("publish", "other", 12, 1) == 0
    assert not b.ready()
    assert a("init", "node-info/1", 17088) == 0
    assert a("publish", "node-info/1", 1, 1) == 0
    assert b.finish() == [1, [["node-info/1", 1, "01", "01"]]]
    # Even before the next poll, SET waits for this concrete subscription.
    assert a("init", "node-info/2", 32768) == 0
    assert a("set", "node-info/2", 2, 1, 0) == 0
    assert a("wait", "node-info/2", 0) == -11
    assert a("set", "node-info/1", 3, 1, 0) == 0
    assert a("wait", "node-info/1", 0) == -11
    assert a("init", "barrier") == 0
    assert sorted(b("poll", 500)[1]) == [["node-info/1", 1, "03", "03"],
                                          ["node-info/2", 1, "02", "02"]]
    for i in (1, 2):
        assert a("wait", f"node-info/{i}", 500) == 0
    assert a("init", "node-info/3", 2100000) == 0
    assert a("publish", "node-info/3", 4, 8000) == 0
    assert b("poll", 500)[1] == [["node-info/3", 8000, "04" * 32, "04"]]
    assert a("set", "node-info/3", 5, 1, 0) == 0
    assert b("unsubscribe", watch) == 0
    assert a("wait", "node-info/3", 500) == -14
    assert a("set", "node-info/3", 6, 1, 0) == a("wait", "node-info/3", 0) == 0
    print("PASS wildcard empty start, wakeup, late SET, independent backpressure, pinned data")


def wildcard_many(lab):
    lab.start(1, arena_bytes=67108864)
    a, b = lab.app(1), lab.app(1)
    assert a("init", "bad*") == a("publish", "bad*", 1, 1) == a("set", "*", 1, 1, 0) == -1
    missing = b("subscribe", "missing")
    assert missing > 0 and b("poll", 0) == [0, []]
    assert b("unsubscribe", missing) == 0
    names = [f"sensor/{i}/rate" for i in range(193)]
    for name in names + ["sensor/1/rate2", "sensor/1/state", "not-sensor/1/rate"]:
        assert a("init", name, 17088) == 0
    sub = b("subscribe", "sen**or/*/ra*e")
    assert sub > 0
    for name in names + ["sensor/1/rate2", "sensor/1/state", "not-sensor/1/rate"]:
        assert a("publish", name, 27, 1) == 0
    received = []
    while len(received) < len(names):
        status, rows = b("poll", 500)
        assert status == 1 and rows
        received.extend(row[0] for row in rows)
    assert sorted(received) == sorted(names) and b("poll", 0) == [0, []]
    # The first member is beyond the kernel wait-vector limit in this order.
    b.begin("poll", 1500)
    assert not b.ready()
    assert a("set", names[0], 31, 1, 0) == 0
    assert b.finish() == [1, [[names[0], 1, "1f", "1f"]]]
    assert a("wait", names[0], 500) == 0
    assert b("unsubscribe", sub) == 0
    assert b("subscribe", "*") > 0
    assert a("publish", "sensor/1/state", 1, 1) == 0
    assert b("poll", 500) == [1, [["sensor/1/state", 1, "01", "01"]]]
    print("PASS wildcard 193 topics, paged discovery, batch rotation and multiple stars")


def wildcard_quota(lab):
    lab.start(1, client_bytes=65536, arena_bytes=524288)
    a, b, d = (lab.app(1) for _ in range(3))
    assert a("init", "quota/1", 32768) == d("init", "quota/2", 65536) == 0
    assert b("subscribe", "quota/*") == -7
    # Rollback leaves room for a different match and no orphan SET recipient.
    assert a("set", "quota/1", 1, 1, 0) == a("wait", "quota/1", 0) == 0
    assert b("subscribe", "quota/1*") > 0
    assert a("init", "quota/11", 32768) == 0
    e = lab.app(1)
    assert e("init", "quota/12", 32768) == 0
    assert b("poll", 0) == [-7, []]
    assert e("set", "quota/12", 4, 1, 0) == e("wait", "quota/12", 0) == 0
    assert a("set", "quota/11", 3, 1, 0) == 0
    assert b("poll", 1000) == [1, [["quota/11", 1, "03", "03"]]]
    assert a("wait", "quota/11", 500) == 0
    print("PASS wildcard quota rollback and existing delivery after expansion limit")


def wildcard_rejoin(lab):
    # Register all routes while the owner is absent, then keep the same
    # context across an owner reboot. No explicit topic initialization on B.
    routes = [(1, f"node-info/{i}") for i in range(1, 5)]
    lab.start(2, routes=routes)
    b = lab.app(2)
    assert b("subscribe", "node-info/*") > 0
    for value in (8, 9):
        lab.start(1, routes=routes)
        a = lab.app(1)
        assert a("init", "node-info/4") == 0
        assert a("set", "node-info/4", value, 1, 0) == 0
        assert b("poll", 1500) == [1, [["node-info/4", 1, f"{value:02x}", f"{value:02x}"]]]
        assert a("wait", "node-info/4", 500) == 0
        assert a("publish", "node-info/4", value, 1) == 0
        assert b("poll", 1500) == [1, [["node-info/4", 1, f"{value:02x}", f"{value:02x}"]]]
        lab.stop(1, crash=True)
    print("PASS wildcard subscriber first and owner daemon restart")


def wildcard_mesh(lab):
    routes = [(i, f"node-info/{i}") for i in (1, 2, 3)]
    for i in (1, 2, 3):
        lab.start(i, routes=routes)
    apps = [lab.app(i) for i in (1, 2, 3)]
    for app, (_, name) in zip(apps, routes):
        assert app("init", name) == 0
    reader = lab.app(3)
    assert reader("subscribe", "node-info/*") > 0
    for app, (owner, name) in zip(apps, routes):
        assert app("set", name, owner, 1, 0) == 0
    got = []
    while len(got) < 3:
        status, rows = reader("poll", 1000)
        assert status == 1
        got += [(row[0], int(row[2], 16)) for row in rows]
    assert sorted(got) == [(name, owner) for owner, name in routes]
    for app, (_, name) in zip(apps, routes):
        assert app("wait", name, 1000) == 0
    print("PASS wildcard three nodes, one subscription across two remote owners and a local owner")


def exact_discovery(lab):
    # No RX init. The publisher chooses a size only once the full name is known.
    lab.start(1, arena_bytes=67108864)
    tx, rx = lab.app(1), lab.app(1)
    name = "node-info/1"
    watch = rx("subscribe", name)
    assert watch > 0 and rx("poll", 0) == [0, []]
    assert tx("targets", name) == tx("wait", name, 0) == -5
    rx.begin("poll", 1800)
    assert not rx.ready()
    for other in ("node-info", "node-info/10", "node-info/1/child"):
        assert tx("init", other) == tx("publish", other, 99, 1) == 0
    assert not rx.ready()
    assert tx("init", name, 32768) == tx("publish", name, 1, 1) == 0
    assert rx.finish() == [1, [[name, 1, "01", "01"]]]
    big = "node-info/2"
    assert rx("subscribe", big) > 0
    assert tx("init", big, 2100000) == 0
    assert tx("set", big, 2, 1, 0) == 0
    assert tx("wait", big, 0) == -11
    assert rx("poll", 500) == [1, [[big, 1, "02", "02"]]]
    assert tx("wait", big, 500) == 0
    assert tx("publish", big, 3, 8000) == 0
    assert rx("poll", 500) == [1, [[big, 8000, "03" * 32, "03"]]]
    assert rx("unsubscribe", watch) == 0
    assert tx("set", name, 4, 1, 0) == tx("wait", name, 0) == 0
    assert rx("poll", 25) == [0, []]
    print("PASS exact discovery, no RX init, sizes, first PUB/SET, wakeup, precision and unsubscribe")


def lifecycle(lab):
    # No polls of daemon logs, membership or sleeps between registration and SET.
    remote = lab.count == 2
    target = lab.count

    def start(node):
        if remote:
            lab.start(node)
        else:
            lab.start(node, arena_bytes=67108864)

    def publisher(node):
        client = lab.app(node)
        for name in "xy":
            assert client("init", name) == 0
        return client

    def subscribe(client):
        assert client("subscribe", "y") > 0
        assert client("subscribe", "x") > 0

    def kill(client):
        client.process.kill()
        assert client.process.wait(timeout=2) == -9

    def deliver(value):
        rc = a("set", "x", value, 1, 1000)
        assert rc == 0, (value, rc)
        assert a("publish", "y", value, 1) == 0
        expected = f"{value:02x}"
        got = []
        end = time.monotonic() + 2
        while len(got) < 2 and time.monotonic() < end:
            count, rows = b("poll", 200)
            assert count >= 0
            got.extend((row[0], row[2]) for row in rows)
        assert sorted(got) == [("x", expected), ("y", expected)], (value, got)
        assert a("wait", "x", 1000) == 0

    # Start with a subscriber, including a completely absent owner daemon on UDP.
    if PMD:
        start(1)  # memif server must exist before its client starts
    start(target)
    b = lab.app(target)
    subscribe(b)
    if remote and not PMD:
        start(1)
    a = publisher(1)
    deliver(1)

    # Keep both the subscription and its polling context across a writer crash.
    kill(a)
    a = publisher(1)
    deliver(2)
    if remote and not PMD:
        kill(a)
        lab.stop(1, crash=True)
        start(1)
        a = publisher(1)
        deliver(3)

    # The old process exits inside an unacknowledged callback. Its replacement
    # must neither acknowledge this SET nor inherit it.
    assert a("set", "x", 4, 1, 0) == 0
    b.begin("hold", 1000)
    assert b.finish() == "in callback"
    if not remote:
        a.begin("set", "x", 5, 1, 2000)
        assert not a.ready()
    kill(b)
    if not remote:
        assert a.finish() == 0
    assert a("wait", "x", 1500) == 0
    b = lab.app(target)
    subscribe(b)
    deliver(6)

    # Same publisher, drop and re-add the subscriber repeatedly.
    for value in range(7, 11):
        kill(b)
        b = lab.app(target)
        subscribe(b)
        deliver(value)

    if remote and not PMD:
        kill(b)
        lab.stop(target, crash=True)
        start(target)
        b = lab.app(target)
        subscribe(b)
        deliver(11)
    # Publisher first, reverse direction. Zero recipients consume SET
    # immediately. An older PUB is available only through the snapshot API.
    assert b("init", "z") == 0
    assert b("publish", "z", 12, 1) == 0
    for _ in range(32):
        assert b("set", "z", 13, 1, 0) == b("wait", "z", 0) == 0
    assert a("subscribe", "z") > 0
    wait(lambda: a("snapshot", "z")[1] == "0c")
    assert a("poll", 50) == [0, []]
    assert b("set", "z", 14, 1, 0) == 0
    assert a("poll", 1000) == [1, [["z", 1, "0e", "0e"]]]
    assert b("wait", "z", 500) == 0
    assert b("publish", "z", 15, 1) == 0
    assert a("poll", 1000) == [1, [["z", 1, "0f", "0f"]]]
    print("PASS lifecycle", "memif" if PMD else "UDP" if remote else "local",
          "subscriber first, publisher first, publisher restart, subscriber restart")


def set_local(lab):
    lab.start(1, arena_bytes=67108864)
    a, b, d, e = (lab.app(1) for _ in range(4))
    assert a("targets", "cmd") == a("wait", "cmd", 0) == -5
    for app in (a, b, d, e):
        assert app("init", "cmd") == 0
    # The first topic starts one page into this isolated arena. Inspect
    # bytes independently while the daemon is stopped and no targets exist.
    assert a("set", "cmd", 1, 0, 100) == a("wait", "cmd", 0) == 0
    daemon = lab.nodes[1]
    daemon.send_signal(signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(daemon.pid, os.WUNTRACED)[1])
        assert a("set", "cmd", 171, 4096, 0) == a("wait", "cmd", 0) == 0
        assert a("snapshot", "cmd")[0] == -5
        arena = Path(f"/dev/shm/plx-{os.getuid()}-arena-v29-{lab.tag}1")
        with arena.open("rb") as f:
            start = os.sysconf("SC_PAGE_SIZE")
            # v29 stores header_size and payload_capacity as adjacent uint16_t.
            f.seek(start + 16)
            header, capacity = struct.unpack("=HH", f.read(4))
            assert (header, capacity) == (128, 4096)
            f.seek(start + header + 4 * (64 + capacity))
            assert f.read(4100) == struct.pack("=I", 4096) + bytes([171]) * 4096
    finally:
        daemon.send_signal(signal.SIGCONT)
    print("PASS SET without receivers writes shared memory and completes immediately")
    assert a("set", "cmd", 1, 1, -1) == a("wait", "cmd", -1) == -1
    assert a("set", "cmd", 1, 4097, 100) == -7
    first = b("subscribe", "cmd")
    second = b("subscribe", "cmd")
    assert 0 < first < second and d("subscribe", "cmd") > 0
    assert a("wait", "cmd", 0) == 0

    # Even stopping the daemon cannot delay the initial nonblocking submit.
    daemon.send_signal(signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(daemon.pid, os.WUNTRACED)[1])
        assert a("set", "cmd", 42, 4096, 0) == 0
        assert a("set", "cmd", 10, 1, 0) == a("wait", "cmd", 0) == -11
        assert e("set", "cmd", 11, 1, 70) == a("wait", "cmd", 30) == -13
    finally:
        daemon.send_signal(signal.SIGCONT)

    # A slow callback keeps the previous message live. Neither the timed-out
    # value nor the pending second write may overwrite it.
    d.begin("hold", 2000)
    assert d.finish() == "in callback"
    a.begin("set", "cmd", 43, 1, 2500)
    assert e("publish", "cmd", 99, 1) == 0
    assert b("snapshot", "cmd")[1] == "63"
    assert b("poll", 500) == [1, [["cmd", 4096, "2a" * 32, "2a"]] * 2]
    assert not a.ready()
    d.begin("release")
    assert d.finish()[1][0][1] == 4096
    # B returns before any subscription consumes B.
    assert a.finish() == 0
    # Round-trip on the same connection before comparing SET and PUB. The
    # two independent paths do not impose an order on the daemon and ring.
    assert a("init", "barrier") == 0
    assert a("wait", "cmd", 0) == -11
    assert b("poll", 500)[1] == [["cmd", 1, "2b", "2b"]] * 2
    assert e("set", "cmd", 12, 1, 60) == -13
    assert d("poll", 500)[1] == [["cmd", 1, "2b", "2b"]]
    assert a("wait", "cmd", 500) == 0
    assert b("poll", 0)[1] == [["cmd", 1, "63", "63"]] * 2
    assert d("poll", 0)[1] == [["cmd", 1, "63", "63"]]
    assert b("poll", 0) == d("poll", 0) == [0, []]

    assert a("set", "cmd", 1, 0, 0) == 0
    assert d("poll", 500)[1] == [["cmd", 0, "", ""]]
    assert b("unsubscribe", first) == 0
    assert b("subscribe", "cmd") > second
    assert b("poll", 100)[1] == [["cmd", 0, "", ""]]
    assert a("wait", "cmd", 500) == -14
    assert a("set", "cmd", 3, 1, 0) == 0
    assert len(b("poll", 500)[1]) == 2
    d.process.kill()
    d.process.wait()
    assert a("wait", "cmd", 1500) == -14

    # The publisher can close immediately. Drain queued SETs before POLLHUP.
    daemon.send_signal(signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(daemon.pid, os.WUNTRACED)[1])
        assert e("set", "cmd", 10, 1, 0) == 0
        e.process.stdin.close()
        assert e.process.wait(timeout=2) == 0
    finally:
        daemon.send_signal(signal.SIGCONT)
    assert b("poll", 500)[1] == [["cmd", 1, "0a", "0a"]] * 2
    assert a("wait", "cmd", 500) == 0
    print("PASS SET nonblocking submit, write-side backpressure, timeout isolation, close and crash")


def set_writers(lab):
    lab.start(1, arena_bytes=67108864)
    a, b, c = (lab.app(1) for _ in range(3))
    for app in (a, b, c):
        assert app("init", "x") == app("init", "y") == 0
    assert c("subscribe", "x") > 0 and c("subscribe", "y") > 0
    # Two publishers waiting on one topic must not both acquire it.
    assert a("set", "x", 1, 1, 0) == a("set", "y", 4, 1, 0) == 0
    assert a("init", "barrier") == 0
    a.begin("set", "x", 2, 1, 2000)
    b.begin("set", "x", 3, 1, 2000)
    assert not a.ready() and not b.ready()
    assert sorted(row[2] for row in c("poll", 500)[1]) == ["01", "04"]
    wait(lambda: a.ready() or b.ready())
    early, late = (a, b) if a.ready() else (b, a)
    assert early.finish() == 0 and not late.ready()
    one = c("poll", 500)[1][0][2]
    assert late.finish() == 0
    two = c("poll", 500)[1][0][2]
    assert sorted([one, two]) == ["02", "03"]
    assert a("wait", "x", 500) == 0
    # Exercise many consecutive wakeups. The value in flight survives
    # exactly until the reader returns, independent of the next timeout.
    assert a("set", "x", 0, 1, 0) == 0
    for value in range(1, 65):
        a.begin("set", "x", value, 1, 1500)
        assert c("poll", 500)[1][0][2] == f"{value - 1:02x}"
        assert a.finish() == 0
    assert c("poll", 500)[1][0][2] == "40"
    assert a("wait", "x", 500) == 0
    # A self-subscriber can now submit first, then poll its own copy.
    assert c("set", "x", 9, 1, 0) == 0
    assert c("poll", 500)[1] == [["x", 1, "09", "09"]]
    assert c("wait", "x", 500) == 0
    print("PASS SET independent topics, competing writers, self subscription and explicit drain")


def set_bridge(lab):
    lab.start(1, control=True)
    lab.start(2, control=True)
    a, b, d = lab.app(1), lab.app(2), lab.app(2)
    for app in (a, b, d):
        assert app("init", "x") == 0
    assert b("subscribe", "x") > 0
    assert d("subscribe", "x") > 0
    wait(lambda: "allowed=1 filter=1 " in lab.log(1))
    assert b("set", "x", 5, 1, 200) == -1
    assert a("set", "x", 1, 1093, 500) == -7
    # Source can finish before either remote client polls. A stopped consumer
    # cannot cause the daemon to overwrite a previously accepted command.
    for i in range(16):
        size = 1092 if i == 0 else 1
        assert a("set", "x", i, size, 1000) == 0
        row = b("poll", 500)[1][0]
        assert row[1:] == [size, f"{i:02x}" * min(size, 32), f"{i:02x}"]
    # The 17th message is in flight at the source. It must survive the
    # caller's timeout on the 18th and retry once the target has space.
    assert a("set", "x", 77, 1, 1000) == 0
    # Longer than one lease. Repeated BUSY acknowledgements keep it live.
    assert a("wait", "x", 350) == a("set", "x", 78, 1, 90) == -13
    assert b("snapshot", "x")[0] == -5 and b("poll", 0) == [0, []]
    assert d("poll", 200)[1][0][3] == "00"
    assert a("wait", "x", 1500) == 0
    assert b("poll", 500)[1][0][2] == "4d"
    for i in range(1, 16):
        assert d("poll", 200)[1][0][3] == f"{i:02x}"
    assert d("poll", 200)[1][0][3] == "4d"
    assert a("set", "x", 5, 0, 0) == a("wait", "x", 1000) == 0
    assert b("poll", 200) == d("poll", 200) == [1, [["x", 0, "", ""]]]
    local = lab.app(1)
    assert local("init", "x") == 0 and local("subscribe", "x") > 0
    assert a("set", "x", 89, 1, 0) == 0
    assert d("poll", 500)[1][0][2] == "59"
    a.begin("set", "x", 90, 1, 1800)
    assert not a.ready()
    assert local("poll", 500)[1][0][2] == "59" and a.finish() == 0
    assert local("poll", 500)[1][0][2] == "5a"
    assert a("wait", "x", 1000) == 0
    # Completion requires remote takeover, never remote callback completion.
    assert b("poll", 500)[1][0][2] == "59"
    assert b("poll", 500)[1][0][2] == "5a"
    d.process.kill()
    d.process.wait()
    wait(lambda: "SET accepted=20 delivered=19 pending=0 abandoned=1" in lab.log(2))
    print("PASS SET remote takeover, independent FIFO, queue limit, local plus remote")


def handshake(lab):
    # A standalone peer checks the wire format independently of the daemon.
    header = struct.Struct("<4sBBHHBBQQQQQ")
    with lab.reserved.pop(2) as peer:
        peer.settimeout(2)
        lab.start(1)

        def reply(version=3, wrong_session=False):
            hello, addr = peer.recvfrom(1500)
            assert addr == ("127.0.0.1", lab.ports[1])
            fields = header.unpack_from(hello)
            assert fields[:7] == (b"PLX1", 3, 1, 0, 2, 1, 2)
            assert hello[header.size:] == b"\x03\x03"
            catalog, challenge, dest, seq, boot = fields[7:]
            assert challenge and not dest and seq and boot
            echo = challenge ^ int(wrong_session)
            frame = header.pack(b"PLX1", version, 2, 0, 1, 2, 1, catalog, 1234, echo, seq, 987)
            peer.sendto(frame + b"\x03", addr)

        reply(version=1)
        reply(wrong_session=True)
        reply(version=1)
        wait(lambda: re.search(r"invalid=[3-9]\d* ", lab.log(1)))
        assert "link=up" not in lab.log(1)
        for _ in range(50):
            reply()
            if "peer=2 link=up" in lab.log(1):
                break
        wait(lambda: "peer=2 link=up" in lab.log(1))
        wait(lambda: "partition peer=2 link=down" in lab.log(1))
    print("PASS UDP framing, version and session checks, valid WELCOME and expiry")


def reconnect(lab):
    lab.start(1)
    lab.start(2)
    wait(lambda: "peer=2 link=up" in lab.log(1) and "peer=1 link=up" in lab.log(2))
    lab.stop(2)
    wait(lambda: "partition peer=2 link=down" in lab.log(1))
    lab.start(2)
    wait(lambda: lab.log(1).count("peer=2 link=up") >= 2 and "peer=1 link=up" in lab.log(2))
    print("PASS bidirectional heartbeat, disconnect and reconnection")


def domain_view(lab):
    lab.start(1)
    lab.start(2, 2)
    lab.start(3, 3)
    wait(lambda: "members=5 " in lab.log(3))
    wait(lambda: re.search(r"denied=[1-9]", lab.log(2)))
    assert "members=7 " not in lab.log(1)
    lab.stop(2)
    lab.start(2)
    wait(lambda: all("members=7 " in lab.log(i) for i in (1, 2, 3)))
    lab.nodes[1].send_signal(signal.SIGSTOP)
    try:
        wait(lambda: all("members=0 " in lab.log(i).split("members=7 ")[-1] for i in (2, 3)))
    finally:
        lab.nodes[1].send_signal(signal.SIGCONT)
    wait(lambda: all("members=7 " in lab.log(i).split("members=0 ")[-1] for i in (2, 3)))
    print("PASS domain intersection, denial, full view, authority timeout and recovery")


def growth(lab):
    lab.start(1, arena_bytes=67108864)
    a, b, reader = lab.app(1), lab.app(1), lab.app(1)
    assert reader("init", "g0", 17088) == 0
    assert reader("subscribe", "g0") > 0
    for i in range(1537):
        client = a if i < 1024 else b
        assert client("init", f"g{i}", 17088) == 0
        if i in (0, 768, 1024, 1536):
            assert client("init", f"g{i}", 17089) == -1
            assert client("init", f"g{i}", 17088) == 0
            assert a("publish", "g0", 17, 7) == 0
            assert reader("poll", 500)[1][0][2] == "11" * 7
    if c.sizeof(P) == 8:
        # Allocate sparse capacity above 1 GiB, touching only a 64 KiB sample.
        assert reader("init", "huge", 1073741825) == 0
        assert b("init", "huge", 1073741825) == 0
        assert reader("subscribe", "huge") > 0
        assert b("publish", "huge", 83, 65536) == 0
        assert reader("poll", 500)[1][0][1] == 65536
    print("PASS growth through 1537 topics, held mappings, large capacity")


def review_disconnect(lab):
    lab.start(1, arena_bytes=67108864)
    a, b = lab.app(1), lab.app(1)
    assert a("init", "cmd") == 0 and b("subscribe", "cmd") > 0
    lab.stop(1, crash=True)
    assert a("set", "cmd", 1, 1, 0) == -12
    assert a("publish", "cmd", 2, 1) == a("wait", "cmd", 0) == -9
    lab.start(1, arena_bytes=67108864)
    assert a("init", "cmd") == -9
    print("PASS disconnected SET invalidates the old context")


def review_quota(lab):
    lab.start(1, client_bytes=65536)
    rx, a, b = lab.app(1), lab.app(1), lab.app(1)
    assert a("init", "a") == b("init", "b") == 0
    x = rx("subscribe", "a*")
    y = rx("subscribe", "a")
    assert 0 < x < y and rx("unsubscribe", x) == 0
    assert rx("subscribe", "b") == -7
    assert a("publish", "a", 9, 1) == 0
    assert rx("poll", 200) == [1, [["a", 1, "09", "09"]]]
    assert rx("unsubscribe", y) == 0
    for name in ("b", "a") * 8:
        sub = rx("subscribe", name)
        assert sub > 0 and rx("unsubscribe", sub) == 0, (name, sub)
    sub = rx("subscribe", "a")
    assert sub > 0 and rx("init", "a") == rx("unsubscribe", sub) == 0
    assert rx("publish", "a", 1, 1) == 0 and rx("subscribe", "b") == -7
    print("PASS automatic mapping release, overlap and explicit pin")


def review_unpolled(lab):
    lab.start(1, client_bytes=65536)
    rx, a = lab.app(1), lab.app(1)
    sub = rx("subscribe", "new/*")
    assert sub > 0
    assert a("init", "new/1") == a("publish", "new/1", 1, 1) == 0
    assert rx("snapshot", "new/1")[:2] == [0, "01"]
    assert rx("poll", 0) == [1, [["new/1", 1, "01", "01"]]]
    assert rx("unsubscribe", sub) == 0 and rx("snapshot", "new/1")[0] == -5
    assert rx("init", "next") == 0
    print("PASS first snapshot before poll does not advance watch cursor")


def review_overflow(lab):
    # The receiver has one extra local name, so it cannot accept the last OFFER.
    args = dict(routes=[(1, f"fixed/{i}") for i in range(63)], exports=[(1, "f/*")])
    lab.start(2, **args)
    b = lab.app(2)
    assert b("init", "f/occupied") == 0
    lab.start(1, **args)
    a = lab.app(1)
    wait(lambda: "allowed=1" in lab.log(1))
    assert a("init", "f/overflow") == a("publish", "f/overflow", 1, 1) == 0
    wait(lambda: any(3 <= int(v) for v in re.findall(r"offers=(\d+)", lab.log(1))))
    offers = int(re.findall(r"offers=(\d+)", lab.log(1))[-1])
    assert offers <= 8, offers
    assert b("subscribe", "fixed/0") > 0
    assert a("init", "fixed/0") == a("set", "fixed/0", 8, 1, 0) == 0
    assert b("poll", 600) == [1, [["fixed/0", 1, "08", "08"]]]
    print("PASS full remote table, OFFER backoff and existing route delivery", offers)


def review_offline(lab):
    args = dict(routes=[], exports=[(1, "s/*")])
    for i in (1, 2):
        lab.start(i, **args)
    a, b = lab.app(1), lab.app(2)
    assert b("subscribe", "s/*") > 0
    wait(lambda: "allowed=1" in lab.log(1))
    assert a("init", "s/0") == 0
    start = time.monotonic()
    for i in range(1, 5):
        assert a("init", f"s/{i}") == 0
    elapsed = time.monotonic() - start
    assert elapsed < 0.85, elapsed  # four full leases would take 1.12 s
    assert a("set", "s/4", 9, 1, 0) == 0
    assert b("poll", 800) == [1, [["s/4", 1, "09", "09"]]]
    print("PASS offline third peer, four registrations in", round(elapsed, 3), "s")


def review_worker(lab):
    args = dict(routes=[], exports=[(1, "w/*")], network=True, client_bytes=65536)
    for i in (1, 2):
        lab.start(i, **args)
    for i in range(3):
        a, b = lab.app(1), lab.app(2)
        name = f"w/{i}"
        assert b("subscribe", name) > 0 and a("init", name) == 0
        assert a("set", name, 5, 1, 0) == 0
        assert b("poll", 600) == [1, [[name, 1, "05", "05"]]]
        assert a("init", "other") == -7
    print("PASS network worker independent of per-client quota")


def config_network(lab):
    # The same entry point selects a Linux device or the memif PMD.
    extra = [] if PMD else ["device lo"]
    for i in (1, 2):
        lab.start(i, config="on", extra=extra)
    tx, rx = lab.app(1), lab.app(2)
    wait(lambda: all("allowed=1" in lab.log(i) for i in (1, 2)))
    assert rx("subscribe", "x") > 0
    assert tx("publish", "x", 5, 4) == 0
    assert rx("poll", 1500) == [1, [["x", 4, "05" * 4, "05"]]]
    assert tx("set", "x", 8, 4, 0) == tx("wait", "x", 1000) == 0
    assert rx("poll", 1500) == [1, [["x", 4, "08" * 4, "08"]]]
    assert tx("set", "x", 8, 3, 0) == -1
    print("PASS --config network on", "DPDK memif" if PMD else "UDP device lo", "PUB and SET")


def review_coalescing(lab):
    lab.start(1, config="off", extra=["notify-coalesce 2"])
    tx, a, b = [lab.app(1) for _ in range(3)]
    proc = lab.nodes[1]
    assert tx("publish", "fan", 0, 128) == 0
    assert a("subscribe", "fan") > 0
    assert a("subscribe", "f*") > 0
    # Two IDs on one connection still use direct notification.
    assert a("poll", 0) == [0, []]
    proc.send_signal(signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(proc.pid, os.WUNTRACED)[1])
        assert tx("publish", "fan", 1, 128) == 0
        assert [row[-1] for row in a("poll", 300)[1]] == ["01", "01"]
    finally:
        proc.send_signal(signal.SIGCONT)
    sub = b("subscribe", "fan")
    assert sub > 0 and b("poll", 0) == [0, []]
    # The daemon cannot drain the first wake until the entire burst has committed.
    proc.send_signal(signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(proc.pid, os.WUNTRACED)[1])
        assert tx("burst", "fan", 255) == 0
        assert tx("snapshot", "fan")[1] == "fe" * 32
    finally:
        proc.send_signal(signal.SIGCONT)
    assert tx("init", "barrier") == 0
    proc.send_signal(signal.SIGUSR1)
    wait(lambda: "notify_threshold=2 notify_batches=1" in lab.log(1))
    for app, n in ((a, 2), (b, 1)):
        assert [r[-1] for r in app("poll", 500)[1]] == ["fe"] * n
    assert tx("set", "fan", 80, 128, 0) == 0
    assert len(a("poll", 500)[1]) == 2 and tx("wait", "fan", 0) == -11
    assert len(b("poll", 500)[1]) == 1 and tx("wait", "fan", 500) == 0
    assert not b("unsubscribe", sub)
    assert tx("publish", "fan", 81, 128) == 0
    assert [r[-1] for r in a("poll", 500)[1]] == ["51", "51"]
    print("PASS direct below threshold, 255 PUB commits in one notification, independent SET and withdrawal")


def review_config(lab):
    cfg = lab.path / "invalid.conf"
    for text in ("", "network maybe", "network off\nnotify-coalesce 0", "network off\nnotify-coalesce 4097", "network off\0tail", "network on", "network off\nnetwork on",
                 "network off\nunknown value", "network off\nclient-topics 0",
                 "network off\nquiet on\nquiet off", "network off\ndevice lo\ndpdk 0 test",
                 "network off\nclient-bytes -1", "network off\narena-bytes 99999999999",
                 "network on\nnode 1 127.0.0.1 1\npeer 2 127.0.0.1 2\ndomain 1 1\ndevice plx-no-port",
                 "network on\nnode 1 192.0.2.1 1\npeer 2 127.0.0.1 2\ndomain 1 1\ndevice lo"):
        cfg.write_text(text + "\n")
        result = sp.run([BIN, "--config", cfg], env=lab.env(1), capture_output=True, timeout=3)
        assert result.returncode == 1 and b"arena ready" not in result.stdout, (text, result)
    cfg.write_text("network off\n")
    for args in (["--net", cfg, "--config", cfg], ["--config", lab.path / "missing.conf"]):
        result = sp.run([BIN, *args], env=lab.env(1), capture_output=True, timeout=3)
        assert result.returncode == 1, (args, result)
    # The disabled network must not access the missing interface or bind a port.
    with lab.reserved.pop(1):
        lab.start(1, config="off", extra=["device plx-no-port", "client-topics 1",
                   "client-bytes 8", "arena-bytes 131072", "quiet on"], client_topics=2)
        assert "network=off" in lab.log(1)
        tx, rx = lab.app(1), lab.app(1)
        assert rx("subscribe", "x") > 0 and tx("publish", "x", 7, 4) == 0
        assert rx("poll", 500) == [1, [["x", 4, "07" * 4, "07"]]]
        assert tx("publish", "y", 1, 5) == -7
        assert tx("publish", "y", 1, 4) == 0 and tx("publish", "z", 1, 4) == -7
    print("PASS --config network off, no port access, local limits, CLI overrides and invalid files")


def memory(lab):
    lab.start(1, client_bytes=2200000, arena_bytes=131072)
    a, b = lab.app(1), lab.app(1)
    for p in (a, b):
        assert p("init", "big", 2100000) == 0
    assert b("subscribe", "big") > 0
    assert a("init", "limit", 120000) == -7
    assert a("init", "small") == 0
    assert a("publish", "small", 2, 4097) == -1
    assert a("publish", "big", 42, 2100001) == -1
    assert a("publish", "big", 42, 2100000) == 0
    assert b("snapshot", "big")[0] == -7
    assert b("pin", 1000) == [1, [["big", 2100000, "2a" * 32, "2a"]]]
    assert b("init", "another") == -2
    assert a("publish", "big", 11, 1) == 0
    assert b("snapshot", "big")[1] == "0b"
    lab.nodes[1].send_signal(signal.SIGUSR1)
    wait(lambda: "local_topic=big bytes=2100000" in lab.log(1))
    print("PASS memfd, callback pin, size validation, quotas, live mappings and stats")


if __name__ == "__main__":
    if "--client" in sys.argv:
        client_loop()
    else:
        cases = [(config_network, 2), (routing, 2), (routing_late_poll, 2), (wildcard, 2), (lifecycle, 2), (basic, 2), (pair, 2), (set_bridge, 2)]
        if not PMD:
            cases.extend([(review_config, 2), (review_coalescing, 1), (routing_restart, 2), (routing_full, 2), (routing_mesh, 3), (wildcard, 1), (wildcard_late, 1), (wildcard_many, 1),
                          (wildcard_quota, 1), (wildcard_mesh, 3), (wildcard_rejoin, 2),
                          (exact_discovery, 1), (lifecycle, 1), (set_local, 1), (set_writers, 1), (handshake, 2), (reconnect, 2), (domain_view, 3),
                          (mesh, 3), (faults, 2), (review_disconnect, 1), (review_quota, 1), (review_offline, 3),
                          (review_worker, 2), (review_unpolled, 1), (review_overflow, 2), (memory, 1), (admission_only, 2), (growth, 1)])
        if "--config" in sys.argv:
            cases = [(case, count) for case, count in cases if case in (config_network, review_config, review_coalescing)]
        if "--virtual" in sys.argv:
            cases = [(case, count) for case, count in cases
                     if case.__name__.startswith("routing") or
                     case in (faults, pair, lifecycle, set_bridge, wildcard) and count == 2]
        if "--routing" in sys.argv:
            cases = [(case, count) for case, count in cases if case.__name__.startswith("routing")]
        if "--wildcard" in sys.argv:
            cases = [(case, count) for case, count in cases if case.__name__.startswith("wildcard")]
        if "--lifecycle" in sys.argv:
            cases = [(case, count) for case, count in cases if case in (lifecycle, exact_discovery)]
        if "--set" in sys.argv:
            cases = [(case, count) for case, count in cases if case in (lifecycle, set_local, set_writers, set_bridge, faults, mesh)]
        if "--review" in sys.argv:
            cases = [(case, count) for case, count in cases
                     if case.__name__.startswith("review_") or case == faults]
        for case, count in cases:
            with tempfile.TemporaryDirectory() as tmp:
                lab = Lab(Path(tmp), count)
                try:
                    case(lab)
                except BaseException:
                    for idx in lab.nodes:
                        print(lab.log(idx)[-2500:], file=sys.stderr)
                    raise
                finally:
                    lab.cleanup()
