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
    _fields_ = [("topic", S), ("data", P), ("size", Z)]


class Snapshot(c.Structure):
    _fields_ = [("version", U), ("source", U), ("age", U),
                ("size", c.c_uint32), ("remote", c.c_uint32)]


def client_loop():
    lib = c.CDLL(str(BUILD / "lib/libplexus.so"))
    callback = c.CFUNCTYPE(None, c.POINTER(Message), P)
    received = []
    pin_test = False

    @callback
    def record(msg, _):
        m = msg.contents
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
    sub = bind("subscribe", I, S, callback, P)
    unsub = bind("unsubscribe", I, I)
    pub = bind("pub", I, S, P, Z)
    poll = bind("poll", I, I)
    snap = bind("snapshot", I, S, P, Z, P)
    for line in sys.stdin:
        op, topic, *args = json.loads(line)
        name = str(topic).encode()
        if op == "init":
            result = init(ctx, name, args[0] if args else 65536)
        elif op == "subscribe":
            result = sub(ctx, name, record, None)
        elif op == "unsubscribe":
            result = unsub(ctx, topic)
        elif op in ("poll", "pin"):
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
        sockets = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(count)]
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        self.ports = [0] + [s.getsockname()[1] for s in sockets]
        for s in sockets:
            s.close()

    def env(self, i):
        return dict(os.environ, PLX_INSTANCE=self.tag + str(i))

    def log(self, i):
        return (self.path / f"{i}.log").read_text()

    def start(self, i, mask=1, demo=False, control=False, **kw):
        cfg = self.path / f"{i}.conf"
        lines = []
        for j in range(1, self.count + 1):
            mac = f"02:00:00:00:00:0{j}"
            kind = "node" if i == j else "peer"
            ip = f"192.168.77.{j}" if PMD else "127.0.0.1"
            port = self.proxies.get(i, self.ports[j]) if i != j else self.ports[j]
            lines.append(f"{kind} {j} {ip} {port}" + (f" {mac}" if PMD and i != j else ""))
        lines += [f"domain 1 {mask}", "timer 40 280", "topic 1 1 x", "topic 2 1 y",
                  "topic 3 2 z", "sync 10000 100"]
        if control:
            lines.pop()
        if demo:
            example = (ROOT / "examples" / ("a.conf" if i == 1 else "b.conf")).read_text()
            lines = lines[:self.count] + [line for line in example.splitlines()
                                          if not line.startswith(("node ", "peer "))]
        if PMD:
            role = "server" if i == 1 else "client"
            cpu = sorted(os.sched_getaffinity(0))[i - 1]
            lines.append(f"dpdk {cpu} net_memif0,role={role},socket={self.tag},mac=02:00:00:00:00:0{i}")
        cfg.write_text("\n".join(lines) + "\n")
        args = [BIN] if kw else [BIN, "--net", cfg]
        for k, v in kw.items():
            args += ["--" + k.replace("_", "-"), str(v)]
        with (self.path / f"{i}.log").open("w") as log:
            node = sp.Popen(args, env=self.env(i), stdout=log, stderr=sp.STDOUT)
        self.nodes[i] = node
        wait(lambda: node.poll() is not None or "arena ready" in self.log(i))
        assert node.poll() is None, self.log(i)

    def app(self, i):
        p = sp.Popen([sys.executable, __file__, "--client"], stdin=sp.PIPE, stdout=sp.PIPE,
                     text=True, env=self.env(i))
        self.clients.append(p)

        def rpc(*args):
            p.stdin.write(json.dumps(args) + "\n")
            p.stdin.flush()
            assert select.select([p.stdout], [], [], 4)[0], args
            return json.loads(p.stdout.readline())

        rpc.process = p
        return rpc

    def stop(self, i, crash=False):
        p = self.nodes.pop(i)
        if p.poll() is None:
            p.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        rc = p.wait(timeout=6)
        assert rc == (-9 if crash else 0), self.log(i)

    def cleanup(self):
        for p in self.clients:
            p.stdin.close()
            p.wait(timeout=3)
        for i in list(self.nodes):
            self.stop(i)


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
    lab.stop(1)
    lab.stop(2)
    row = lab.log(1).split("plexusd: net")[-1].splitlines()[0]
    stats = {k: int(v) for k, v in re.findall(r"(packets|bytes|items|skipped)=(\d+)", row)}
    assert 0 < stats["packets"] < stats["items"] <= 2 * stats["packets"]
    assert stats["skipped"] > 0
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
    assert len(b("poll", 500)[1]) == 3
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
    assert b("publish", "z", 5, 1) == 0
    wait(lambda: d("snapshot", "z")[1] == "05")
    lab.nodes[1].send_signal(signal.SIGSTOP)
    try:
        wait(lambda: all("partition peer=1" in lab.log(i) for i in (2, 3)))
        assert b("publish", "z", 6, 1) == 0
        time.sleep(0.3)
        assert d("snapshot", "z")[1] == "05"
    finally:
        lab.nodes[1].send_signal(signal.SIGCONT)
    wait(lambda: d("snapshot", "z")[1] == "06")
    print("PASS three nodes, deny, grant, partition with peers alive, rejoin")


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
        lab.start(1)
        lab.start(2)
        a, b = lab.app(1), lab.app(2)
        for name in "xy":
            assert a("init", name) == b("init", name) == 0
            assert a("publish", name, 41, 32) == 0
        blocked.add(17)
        assert b("subscribe", "x") > 0 and b("subscribe", "y") > 0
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
        lab.start(1)
        a = lab.app(1)
        assert a("init", "x") == a("publish", "x", 44, 32) == 0
        wait(lambda: b("snapshot", "x")[1] == "2c" * 32)
        deliver(2, old)
        time.sleep(0.05)
        assert b("snapshot", "x")[1] == "2c" * 32
        for _, packet in seen.copy():
            assert 52 <= len(packet) <= 1172
            magic, version, kind, flags, size, src, dst, *_ = header.unpack_from(packet)
            assert magic == b"PLX1" and version == 1 and kind in (1, 2, 3, 4, 5, 17)
            assert flags == 0 and size == len(packet) - 52 and src + dst == 3
        print("PASS 52-byte wire, combined frame, malformed batch, final loss, stale session, grant timeout")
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


def handshake(lab):
    # A standalone peer checks the wire format independently of the daemon.
    header = struct.Struct("<4sBBHHBBQQQQQ")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind(("127.0.0.1", lab.ports[2]))
        peer.settimeout(2)
        lab.start(1)

        def reply(version=1, wrong_session=False):
            hello, addr = peer.recvfrom(1500)
            assert addr == ("127.0.0.1", lab.ports[1])
            fields = header.unpack_from(hello)
            assert fields[:7] == (b"PLX1", 1, 1, 0, 2, 1, 2)
            assert hello[header.size:] == b"\x01\x01"
            catalog, challenge, dest, seq, boot = fields[7:]
            assert challenge and not dest and seq and boot
            echo = challenge ^ int(wrong_session)
            frame = header.pack(b"PLX1", version, 2, 0, 1, 2, 1, catalog, 1234, echo, seq, 987)
            peer.sendto(frame + b"\x01", addr)

        reply(version=2)
        reply(wrong_session=True)
        reply(version=2)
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
        cases = [(basic, 2), (pair, 2)]
        if not PMD:
            cases.extend([(handshake, 2), (reconnect, 2), (domain_view, 3),
                          (mesh, 3), (faults, 2), (memory, 1), (admission_only, 2), (growth, 1)])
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
