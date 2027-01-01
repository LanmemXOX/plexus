"""Wire-level tests for packing and path changes. All traffic stays on loopback."""
import select
import socket
import tempfile
import threading
import time
from pathlib import Path

from cluster import Lab, PMD, wait


class Wire:
    """One pair of UDP sockets per intercepted edge, independent of Plexus routing."""
    def __init__(self, lab, *edges):
        self.lab, self.ends, self.seen = lab, {}, []
        self.blocked = set()
        self.stop = threading.Event()
        for a, b in edges:
            for i, j in ((a, b), (b, a)):
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                sock.bind(("127.0.0.1", 0))
                lab.proxies[i, j] = sock.getsockname()[1]
                self.ends[i, j] = sock
        self.thread = threading.Thread(target=self.forward)
        self.thread.start()

    def forward(self):
        edges = {sock: key for key, sock in self.ends.items()}
        while not self.stop.is_set():
            for sock in select.select(list(edges), [], [], 0.01)[0]:
                a, b = edges[sock]
                data = sock.recv(2048)
                self.seen.append((time.monotonic(), a, b, data))
                if (a, b) not in self.blocked and (a, b, data[5]) not in self.blocked:
                    self.inject(a, b, data)

    def inject(self, a, b, data):
        self.ends[b, a].sendto(data, ("127.0.0.1", self.lab.ports[b]))

    def frames(self, a, b, kind, start=0):
        return [(t, data) for t, i, j, data in self.seen[start:]
                if (i, j, data[5]) == (a, b, kind)]

    def close(self):
        self.stop.set()
        self.thread.join()
        for sock in self.ends.values():
            sock.close()


def records(frame):
    assert frame[5] == 17 and len(frame) <= 1172
    pos = 60
    result = []
    while pos < len(frame):
        topic, flags = frame[pos:pos + 2]
        if flags:
            assert flags >> 6 == 2
            v, a = 1 + (flags >> 3 & 7), 1 + (flags & 7)
            size = frame[pos + 2]
            header = 3 + v + a
            version = int.from_bytes(frame[pos + 3:pos + 3 + v], "little")
        else:
            header = 20
            size = int.from_bytes(frame[pos + 2:pos + 4], "little")
            version = int.from_bytes(frame[pos + 4:pos + 12], "little")
        assert version
        result.append((topic, version, frame[pos + header:pos + header + size]))
        pos += header + size
    assert pos == len(frame)
    return result


def packing(lab, size):
    wire = Wire(lab, (1, 2))
    names = [f"small/{i}" for i in range(64)]
    try:
        for i in (1, 2):
            lab.start(i, routes=[(1, name) for name in names], extra=["aggregate compact"])
        a, b = lab.app(1), lab.app(2)
        for i, name in enumerate(names):
            assert a("init", name) == a("publish", name, i, size) == 0
        wire.blocked.add((1, 2, 17))
        assert b("subscribe", "small/*") > 0
        wait(lambda: sum(len(records(f)) for _, f in wire.frames(1, 2, 17)) >= 64)
        frames, received = [], []
        for _, frame in wire.frames(1, 2, 17):
            frames.append(frame)
            received.extend(records(frame))
            if len(received) >= 64:
                break
        assert received == [(i + 1, 1, bytes([i]) * size) for i in range(64)]
        assert len(frames) <= {8: 1, 32: 3, 64: 5}[size], len(frames)
        # Truncation at the end must invalidate the entire batch.
        bad = bytearray(frames[0][:-1])
        bad[8:10] = (len(bad) - 52).to_bytes(2, "little")
        wire.inject(1, 2, bad)
        bad = bytearray(frames[0])
        bad[61] |= 0x40
        wire.inject(1, 2, bad)
        time.sleep(0.04)
        assert b("snapshot", names[0])[0] == -5
        for frame in frames:
            wire.inject(1, 2, frame)
        wait(lambda: b("snapshot", names[-1])[3] == 1)
        for i, name in enumerate(names):
            assert b("snapshot", name)[1] == (bytes([i]) * min(size, 32)).hex()
        assert b("poll", 0) == [0, []]
        print(f"PASS compact 64 x {size} B: {len(frames)} datagrams, {sum(map(len, frames))} UDP bytes")
    finally:
        wire.close()


def mixed(lab):
    names = [f"mix/{i}" for i in range(5)]
    for i in (1, 2):
        lab.start(i, routes=[(1, name) for name in names],
                  extra=["aggregate compact", f"bandwidth {3-i} 10000"])
    a, b = lab.app(1), lab.app(2)
    assert b("subscribe", "mix/*") > 0
    for i, (name, size) in enumerate(zip(names, (0, 8, 255, 256, 1092))):
        assert a("init", name) == a("publish", name, i, size) == 0
        wait(lambda: b("snapshot", name)[6] == size and b("snapshot", name)[0] == 0)
    assert a("burst", names[1], 300) == 0
    wait(lambda: b("snapshot", names[1])[3] == 301)
    print("PASS compact mixed lengths, full MTU and multi-byte source version")


def failover(lab):
    wire = Wire(lab, (1, 2), (1, 3), (2, 3))
    common = ["aggregate compact", "backup 1 2 3"]
    args = dict(routes=[], exports=[(1, "imu/*"), (2, "reply")])
    try:
        for i, limits in [(1, ["bandwidth 2 10000", "bandwidth 3 4000"]),
                          (2, []), (3, ["bandwidth 2 128"])]:
            lab.start(i, extra=common + limits, **args)
        wait(lambda: all("members=7 " in lab.log(i) for i in (1, 2, 3)))
        a, b = lab.app(1), lab.app(2)
        assert b("subscribe", "imu/*") > 0 and a("init", "imu/x") == 0
        assert a("publish", "imu/x", 1, 8) == 0
        assert b("poll", 800)[1][0][2] == "01" * 8
        wait(lambda: wire.frames(1, 2, 17) and wire.frames(3, 1, 9))
        # B has taken the SET, but A cannot see its ACK until failover.
        wire.blocked.add((2, 1, 19))
        assert a("set", "imu/x", 2, 8, 0) == 0
        wait(lambda: wire.frames(2, 1, 19))
        old = wire.frames(1, 2, 18)[-1][1]
        cut = len(wire.seen)
        begin = time.monotonic()
        wire.blocked.update(((1, 2), (2, 1)))
        assert a("wait", "imu/x", 1500) == 0
        elapsed = (time.monotonic() - begin) * 1000
        assert b("poll", 500)[1] == [["imu/x", 8, "02" * 8, "02"]]
        assert b("poll", 0) == [0, []]
        retry = wire.frames(3, 2, 18, cut)[0][1]
        ack = wire.frames(3, 1, 19, cut)[0][1]
        assert retry[6:8] == ack[6:8] == bytes([3, 2])
        assert retry[10:12] == bytes([1, 2]) and ack[10:12] == bytes([2, 1])
        assert retry[36:44] == old[36:44] == ack[36:44]
        assert not wire.frames(3, 2, 7, cut), "existing route should survive"
        assert a("init", "imu/y") == a("publish", "imu/y", 3, 1092) == 0
        assert b("poll", 900)[1][0][1:3] == [1092, "03" * 32]
        assert a("subscribe", "reply") > 0 and b("init", "reply") == 0
        assert b("set", "reply", 4, 1092, 0) == b("wait", "reply", 1200) == 0
        assert a("poll", 600)[1][0][1:3] == [1092, "04" * 32]
        wait(lambda: "flow peer=2 via=3 kbps=128 " in lab.log(1))
        assert "partition peer=2" not in lab.log(1)
        # Reinject a forwarded frame at the relay: it cannot take another hop.
        mark = len(wire.seen)
        wire.inject(1, 3, retry)
        time.sleep(0.06)
        assert not wire.frames(3, 2, 18, mark)
        wire.blocked.clear()
        wait(lambda: "path peer=2 via=0" in lab.log(1))
        mark = len(wire.seen)
        assert a("publish", "imu/x", 5, 64) == 0
        assert b("poll", 600)[1][0][2] == "05" * 32
        assert wire.frames(1, 2, 17, mark)
        wire.inject(3, 2, retry)
        assert b("poll", 80) == [0, []]
        # Removing both paths really does revoke the end-to-end lease.
        after = len(lab.log(1))
        wire.blocked.update(((1, 2), (2, 1), (2, 3), (3, 2)))
        # Either GRANT or WELCOME may expire first. Both revoke node 2.
        wait(lambda: "members=5 " in lab.log(1)[after:])
        assert a("set", "imu/x", 6, 8, 0) == a("wait", "imu/x", 500) == 0
        mark = len(wire.seen)
        wire.blocked.difference_update(((2, 3), (3, 2)))
        wait(lambda: any(p[10] == 1 and p[60] & 1 for _, p in wire.frames(3, 2, 6, mark)))
        assert a("publish", "imu/x", 7, 8) == 0
        assert b("poll", 1200)[1] == [["imu/x", 8, "07" * 8, "07"]]
        assert b("poll", 0) == [0, []]
        print(f"PASS failover SET ack {elapsed:.1f} ms, no duplicate, bidirectional relay, failback, full outage and rejoin")
    finally:
        wire.close()


def backup_only(lab):
    # Start with A-B unavailable. Neither node has direct session state.
    wire = Wire(lab, (1, 2), (1, 3), (2, 3))
    wire.blocked.update(((1, 2), (2, 1)))
    try:
        for i in (2, 3, 1):
            lab.start(i, extra=["backup 1 2 3"])
        wait(lambda: all("members=7 " in lab.log(i) for i in (1, 2, 3)))
        a, b = lab.app(1), lab.app(2)
        assert a("init", "x") == 0 and b("subscribe", "x") > 0
        # A relay can't claim delivery when B's receipt is held back.
        wire.blocked.add((3, 1, 19))
        assert a("set", "x", 19, 8, 0) == 0
        wait(lambda: wire.frames(3, 1, 19))
        assert b("poll", 500)[1] == [["x", 8, "13" * 8, "13"]]
        assert a("wait", "x", 0) == -11
        wire.blocked.remove((3, 1, 19))
        assert a("wait", "x", 800) == 0 and b("poll", 30) == [0, []]
        print("PASS backup-only startup, authority over relay and end-to-end SET receipt")
    finally:
        wire.close()


def pacing(lab):
    wire = Wire(lab, (1, 2))
    names = [f"flow/{i}" for i in range(10)]
    try:
        for i in (1, 2):
            lab.start(i, routes=[(1, name) for name in names],
                      extra=["bandwidth 2 80"] if i == 1 else [])
        a, b = lab.app(1), lab.app(2)
        for name in names:
            assert a("init", name) == 0
        assert b("subscribe", "flow/*") > 0
        # Each 900 B command occupies 100 ms at 80 kbit/s including IP/UDP.
        # The last one waits longer than one lease before its first send.
        for i, name in enumerate(names):
            assert a("set", name, i, 900, 0) == 0
        assert a("publish", names[0], 91, 128) == 0
        for name in names:
            assert a("wait", name, 1800) == 0
        wait(lambda: wire.frames(1, 2, 17))
        cmds = wire.frames(1, 2, 18)
        assert len(cmds) == 10 and len({p[60] for _, p in cmds}) == 10
        assert cmds[-1][0] - cmds[0][0] >= 0.89
        # Continuous commands must leave space for the pending PUB.
        first_pub = wire.frames(1, 2, 17)[0][0]
        assert cmds[7][0] < first_pub < cmds[8][0]
        received = []
        while len(received) < 11:
            count, items = b("poll", 600)
            assert count > 0
            received.extend(items)
        assert sorted((item[0], item[2]) for item in received if item[1] == 900) == [
            (name, (bytes([i]) * 32).hex()) for i, name in enumerate(names)]
        print(f"PASS bandwidth shared SET/PUB: 10 commands span {cmds[-1][0]-cmds[0][0]:.3f} s at 80 kbit/s")
    finally:
        wire.close()


def quality(lab):
    wire = Wire(lab, (1, 2))
    try:
        lab.start(1, extra=["bandwidth 2 2000"])
        lab.start(2)
        a, b = lab.app(1), lab.app(2)
        assert a("init", "x") == 0 and b("subscribe", "x") > 0

        def load(duration):
            start = len(wire.seen)
            end = time.monotonic() + duration
            while time.monotonic() < end:
                assert a("publish", "x", 5, 64) == 0
                time.sleep(0.002)
            return len(wire.frames(1, 2, 17, start))

        initial = load(0.5)
        # Suppress only the payload, so healthy probes cannot mask data loss.
        wire.blocked.add((1, 2, 17))
        load(0.32)
        degraded = load(0.5)
        wire.blocked.clear()
        load(0.38)
        recovered = load(0.5)
        assert initial > 20 and degraded < initial * 0.7 and recovered > degraded * 1.4, (
            initial, degraded, recovered)
        assert a("publish", "x", 42, 8) == 0
        wait(lambda: b("snapshot", "x")[1] == "2a" * 8)
        assert "partition peer=2" not in lab.log(1)
        print("PASS adaptive PUB frames per 500 ms (healthy/loss/recovery)", initial, degraded, recovered)
    finally:
        wire.close()


def policy(lab):
    wire = Wire(lab, (1, 2))
    names = ["q/slow", "q/fast", "q/stale", "q/spacer"]
    try:
        # One full-size PUB consumes 120 ms of budget. Hold the egress
        # while the other priorities become ready, then inspect the wire.
        for i in (1, 2):
            extra = ["sync 5000 2000"]
            if i == 1:
                extra += ["bandwidth 2 80", "policy q/fast 10 0 0", "policy q/stale 20 0 30",
                          "policy q/* 1 0 0"]
            lab.start(i, control=True, routes=[], exports=[(1, "q/*")], extra=extra)
        a, b = lab.app(1), lab.app(2)
        assert b("subscribe", "q/*") > 0
        for name in names:
            assert a("init", name) == 0
        assert a("publish", names[3], 8, 1092) == 0
        wait(lambda: wire.frames(1, 2, 17))
        for i, name in enumerate(names[:3]):
            assert a("publish", name, i + 1, 1092) == 0
        wait(lambda: len(wire.frames(1, 2, 17)) >= 3)
        assert [f[60] for _, f in wire.frames(1, 2, 17)[:3]] == [4, 2, 1]
        assert a("snapshot", names[2])[1].startswith("03")
        for i, name in enumerate(names[:3]):
            assert a("set", name, 5 + i, 1024, 0) == 0
        for name in names[:3]:
            assert a("wait", name, 1600) == 0
        assert [f[60] for _, f in wire.frames(1, 2, 18)[:3]] == [3, 2, 1]
        assert all(f[60] != 3 for _, f in wire.frames(1, 2, 17))
        print("PASS policy order, PUB age at constrained egress, local snapshot, independent SETs")
    finally:
        wire.close()


def window(lab):
    wire = Wire(lab, (1, 2))
    try:
        for i in (1, 2):
            opts = ["sync 5000 1000", "aggregate compact"]
            if i == 1:
                opts += ["aggregate window 160000", "policy x 8 20 0"]
            lab.start(i, control=True, routes=[(1, "x"), (1, "y"), (1, "z")], extra=opts)
        a, b = lab.app(1), lab.app(2)
        for name in "xyz":
            assert a("init", name) == 0 and b("subscribe", name) > 0
        assert a("publish", "y", 1, 8) == 0
        time.sleep(0.02)
        assert a("publish", "z", 2, 32) == a("publish", "y", 3, 8) == 0
        assert a("set", "z", 5, 8, 0) == a("wait", "z", 700) == 0
        wait(lambda: wire.frames(1, 2, 17))
        first = wire.frames(1, 2, 17)[0]
        assert records(first[1]) == [(2, 2, bytes([3])*8), (3, 1, bytes([2])*32)]
        assert wire.frames(1, 2, 18)[0][0] < first[0]
        assert a("publish", "x", 4, 8) == 0
        wait(lambda: len(wire.frames(1, 2, 17)) >= 6)
        frames = wire.frames(1, 2, 17)[1:6]
        elapsed = frames[-1][0] - frames[0][0]
        assert all(f[60] == 1 for _, f in frames) and 0.18 <= elapsed < 0.6
        print(f"PASS bounded aggregation across ticks, latest only, SET bypass, 4 refresh periods {elapsed:.3f}s")
    finally:
        wire.close()


def run(case, count, *args):
    with tempfile.TemporaryDirectory() as tmp:
        lab = Lab(Path(tmp), count)
        try:
            case(lab, *args)
        except BaseException:
            for idx in lab.nodes:
                print(lab.log(idx)[-2000:])
            raise
        finally:
            lab.cleanup()


if __name__ == "__main__":
    run(mixed, 2)
    if not PMD:
        for length in (8, 32, 64):
            run(packing, 2, length)
        run(failover, 3)
        run(backup_only, 3)
        run(pacing, 2)
        run(quality, 2)
        run(policy, 2)
        run(window, 2)
