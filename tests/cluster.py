"""Local end-to-end checks with one OS process per daemon and per client."""
import ctypes as c
import json
import os
import re
from pathlib import Path
import signal
import select
import struct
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

    def start(self, i, mask=1, **kw):
        cfg = self.path / f"{i}.conf"
        lines = []
        for j in range(1, self.count + 1):
            kind = "node" if i == j else "peer"
            lines.append(f"{kind} {j} 127.0.0.1 {self.ports[j]}")
        lines.append("timer 40 280")
        lines.append(f"domain 1 {mask}")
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
        cases = [(memory, 1), (growth, 1), (handshake, 2), (reconnect, 2), (domain_view, 3)]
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
