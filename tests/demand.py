"""Demand-driven imports, independent source IDs and per-target SET receipts."""
import time

from cluster import wait
from flow import Wire, run


def start(lab, node, exports, limits, neighbors=None, timer=(60, 900), extra=()):
    lab.start(node, authority="peer", routes=[], exports=exports, candidates=neighbors,
              timer=timer, extra=["mesh auto", "demand %d %d" % limits, *extra])


def targets(lab, node, count):
    return f" targets={count} " in lab.log(node).split("plexusd: demand ")[-1]


def first_write(lab):
    # The source already has both subscriptions, but no concrete names.
    exports = [(1, "auto/*")]
    wire = Wire(lab, (1, 3))
    try:
        for i in range(1, 4):
            start(lab, i, exports, (4, 4))
        tx, b, c = [lab.app(i) for i in range(1, 4)]
        assert b("subscribe", "auto/*") > 0 and c("subscribe", "auto/*") > 0
        # A separate pre-initialized name proves both interests are installed.
        assert tx("small", "auto/ready", 64) == 0
        wait(lambda: tx("targets", "auto/ready") == 2)
        assert b("publish", "auto/command", 1, 8) == -1
        wire.blocked.add((3, 1, 24))
        mark = len(wire.seen)
        tx.begin("set", "auto/command", 17, 8, 0)
        wait(lambda: wire.frames(3, 1, 24, mark))
        assert not tx.ready()
        # A different source with no targets can still start immediately.
        other = lab.app(1)
        assert other("publish", "private", 9, 1) == 0
        wire.blocked.clear()
        assert tx.finish() == 0 and tx("targets", "auto/command") == 2
        assert tx("wait", "auto/command", 1000) == 0
        for client in (b, c):
            assert client("poll", 1000) == [1, [["auto/command", 8, "11" * 8, "11"]]]
        assert tx("publish", "auto/state", 18, 513) == 0
        for client in (b, c):
            assert client("poll", 1000) == [1, [["auto/state", 513, "12" * 32, "12"]]]
        assert other("publish", "auto/state", 19, 8) == -1
        assert other("small", "auto/state", 1152) == 0
        assert other("set", "auto/state", 19, 512, 0) == -1
        assert tx("publish", "auto/flags", 0x55, 4) == 0
        assert other("set", "auto/flags", 0, 3, 0) == -1
        for client in (b, c):
            assert client("poll", 1000) == [1, [["auto/flags", 4, "55" * 4, "55"]]]
        assert other("set", "auto/flags", 0xaa, 4, 0) == 0
        assert other("wait", "auto/flags", 1000) == 0
        for client in (b, c):
            assert client("poll", 1000) == [1, [["auto/flags", 4, "aa" * 4, "aa"]]]
            assert client("snapshot", "auto/flags")[1] == "55" * 4
        print("PASS first automatic PUB/SET, two targets, delayed binding and existing size")
    finally:
        wire.close()


def bidirectional(lab):
    wire = Wire(lab, (1, 3))
    try:
        verify_receipts(lab, wire)
    finally:
        wire.close()


def verify_receipts(lab, wire):
    names = ["demo_topic", "demo_topic_B", "demo_topic_C"]
    exports = list(enumerate(names, 1))
    for node in range(1, 4):
        start(lab, node, exports, (1, 2))
    tx = [lab.app(i) for i in range(1, 4)]
    a, b, c = [lab.app(i) for i in range(1, 4)]
    # All three owners allocate local ID 1. Registration order is independent.
    for client, name in zip(tx, names):
        assert client("small", name, 64) == 0
    assert b("subscribe", names[0]) > 0
    sub = c("subscribe", names[0])
    assert sub > 0 and a("subscribe", "demo_topic*") > 0
    wait(lambda: [client("targets", name) for client, name in zip(tx, names)] == [2, 1, 1])
    # Withhold only C's takeover receipt. The other two ACKs must not release A.
    wire.blocked.add((3, 1, 27))
    for i, (client, name) in enumerate(zip(tx, names)):
        assert client("set", name, i + 1, 8, 0) == 0
    # B and C can complete before A polls. A also has one local consumer.
    for i in (1, 2):
        assert tx[i]("wait", names[i], 1000) == 0
    assert tx[0]("set", names[0], 99, 8, 30) == -13
    rows = []
    while len(rows) < 3:
        rc, batch = a("poll", 500)
        assert rc == 1
        rows.extend(batch)
    assert sorted((r[0], int(r[3], 16)) for r in rows) == list(zip(names, [1, 2, 3]))
    wait(lambda: len(wire.frames(3, 1, 27)) >= 2)
    assert tx[0]("wait", names[0], 30) == -13
    wire.blocked.clear()
    assert tx[0]("wait", names[0], 500) == 0
    for client in (b, c):
        assert client("poll", 500)[1] == [[names[0], 8, "01" * 8, "01"]]
        assert client("poll", 0) == [0, []]
    assert c("unsubscribe", sub) == 0
    wait(lambda: tx[0]("targets", names[0]) == 1)
    assert tx[0]("set", names[0], 4, 8, 0) == 0
    for client in (a, b):
        assert client("poll", 500)[1][0][2] == "04" * 8
    assert c("subscribe", names[0]) > 0
    wait(lambda: tx[0]("targets", names[0]) == 2)
    assert c("poll", 50) == [0, []]
    assert tx[0]("publish", names[0], 5, 8) == 0
    assert c("poll", 500)[1][0][2] == "05" * 8
    for client in (a, b):
        assert client("poll", 500)[1][0][2] == "05" * 8
    # Application process restarts preserve the daemon route on the source
    # and remove just the disconnected receiver on the destination.
    tx[0].process.kill()
    tx[0].process.wait(timeout=3)
    tx[0] = lab.app(1)
    assert tx[0]("small", names[0], 64) == 0
    assert tx[0]("targets", names[0]) == 2
    c.process.kill()
    c.process.wait(timeout=3)
    wait(lambda: tx[0]("targets", names[0]) == 1)
    assert tx[0]("set", names[0], 6, 8, 0) == 0
    for client in (a, b):
        assert client("poll", 500)[1][0][2] == "06" * 8
    c = lab.app(3)
    assert c("subscribe", names[0]) > 0
    wait(lambda: tx[0]("targets", names[0]) == 2)
    assert c("poll", 80) == [0, []]
    assert tx[0]("set", names[0], 7, 8, 500) == 0
    for client in (a, b, c):
        assert client("poll", 500)[1][0][2] == "07" * 8
    assert tx[0]("wait", names[0], 500) == 0
    print("PASS A->B,C SET, B+C->A wildcard SET, independent local ACK, withdrawal and application restarts")


def selective(lab):
    exports = [(1, "plant/*")]
    start(lab, 1, exports, (10000, 0), {2})
    start(lab, 2, exports, (0, 0), {1, 3})
    start(lab, 3, exports, (0, 64), {2})
    tx, rx = lab.app(1), lab.app(3)
    assert rx("subscribe", "plant/hot/*") > 0
    for i in range(9936):
        assert tx("small", f"plant/cold/{i}", 64) == 0
    for i in range(64):
        assert tx("small", f"plant/hot/{i}", 64) == 0
    assert tx("small", "plant/overflow", 64) == -7
    wait(lambda: targets(lab, 1, 64), 8)
    wait(lambda: "exports=0 imports=64 " in lab.log(3))
    assert "exports=0 imports=0 " in lab.log(2)
    assert rx("subscribe", "plant/cold/0") > 0
    wait(lambda: any(int(row.split(" rejected=")[1].split()[0]) for row in lab.log(1).splitlines() if " rejected=" in row))
    for i in range(64):
        assert tx("publish", f"plant/hot/{i}", i, 32) == 0
    expected = {f"plant/hot/{i}": i for i in range(64)}
    while expected:
        rc, batch = rx("poll", 2500)
        assert rc == 1, len(expected)
        for name, length, _, value in batch:
            assert length == 32 and expected.pop(name) == int(value, 16)
    assert tx("set", "plant/hot/63", 22, 8, 0) == 0
    assert tx("wait", "plant/hot/63", 500) == 0
    assert rx("poll", 500)[1][0][0] == "plant/hot/63"
    print("PASS 10000 exports, relay 0 mirrors, 64 imports, isolated overflow, high-ID PUB and SET")


def batch(lab):
    exports = [(1, "bulk/*")]
    wire = Wire(lab, (1, 2))
    try:
        start(lab, 1, exports, (1200, 0), extra=["bandwidth 2 12000"])
        start(lab, 2, exports, (0, 1200))
        tx, rx = lab.app(1), lab.app(2)
        for i in range(1200):
            assert tx("small", f"bulk/{i}", 64) == 0
        # The first batch is installed but its acknowledgements are lost.
        wire.blocked.add((2, 1, 24))
        assert rx("subscribe", "bulk/*") > 0
        wait(lambda: len(wire.frames(2, 1, 24)) >= 8)
        wire.blocked.clear()
        wait(lambda: targets(lab, 1, 1200), 10)
        assert any(len(p) > 800 for _, p in wire.frames(1, 2, 23))
        assert rx("poll", 0) == [0, []]
        marker = len(wire.seen)
        # One more logical registration. Its acknowledged base is reused.
        sub = rx("subscribe", "unmatched/*")
        assert sub > 0
        wait(lambda: wire.frames(1, 2, 22, marker))
        delta = wire.frames(2, 1, 21, marker)[-1][1]
        assert int.from_bytes(delta[68:76], "little") and b"bulk/*" not in delta
        assert rx("unsubscribe", sub) == 0
        time.sleep(0.3)
        marker = len(wire.seen)
        wire.blocked.add((1, 2, 25))
        for i in range(1200):
            assert tx("publish", f"bulk/{i}", i % 256, 8) == 0
        wait(lambda: any(len(p) >= 1100 for _, p in wire.frames(1, 2, 25, marker)))
        frames = wire.frames(1, 2, 25, marker)
        assert all(len(p) <= 1172 for _, p in frames)
        assert any(t2 - t1 < 0.008 for (t1, _), (t2, _) in zip(frames, frames[1:]))
        invalid = bytearray(next(p for _, p in frames if len(p) >= 1100))
        invalid[106:108] = b"\xff\xff"  # second item declares an impossible length
        wire.inject(1, 2, invalid)
        assert rx("poll", 50) == [0, []]
        wire.blocked.clear()
        remaining = {f"bulk/{i}": i % 256 for i in range(1200)}
        while remaining:
            rc, rows = rx("poll", 2500)
            assert rc == 1, len(remaining)
            for name, length, _, value in rows:
                assert length == 8 and int(value, 16) == remaining.pop(name)
        assert not wire.frames(2, 1, 21, marker)
        wire.blocked.update(((1, 2), (2, 1)))
        wait(lambda: targets(lab, 1, 0))
        assert tx("set", "bulk/1199", 55, 8, 0) == tx("wait", "bulk/1199", 0) == 0
        wire.blocked.clear()
        wait(lambda: targets(lab, 1, 1200), 10)
        assert rx("poll", 100) == [0, []]
        assert tx("set", "bulk/1199", 56, 8, 0) == tx("wait", "bulk/1199", 1000) == 0
        assert rx("poll", 500)[1][0][2] == "38" * 8
        print("PASS 1200 bulk registrations, lost ACK, delta, multi-frame PUB, malformed suffix, partition and rejoin")
    finally:
        wire.close()


def shared_interest(lab):
    wire = Wire(lab, (1, 2))
    try:
        for i in (1, 2):
            start(lab, i, [(1, "flags*")], (4, 4))
        tx, name = lab.app(1), "flags_tags/1"
        clients = [lab.app(2) for _ in range(8)]
        assert tx("small", name, 4) == 0
        assert clients[0]("subscribe", "flags*") > 0
        wait(lambda: tx("targets", name) == 1)

        def deliver(value, counts, check_idle=False):
            mark = len(wire.seen)
            assert tx("targets", name) == 1
            assert tx("set", name, value, 4, 0) == tx("wait", name, 1500) == 0
            for client, count in zip(clients, counts):
                rows = []
                while len(rows) < count:
                    rc, batch = client("poll", 1000)
                    assert rc == 1
                    rows.extend(batch)
                assert rows == [[name, 4, f"{value:02x}" * 4, f"{value:02x}"]] * count
                if count or check_idle:
                    assert client("poll", 0) == [0, []]
            serials = {int.from_bytes(p[64:72], "little") for _, p in wire.frames(1, 2, 26, mark)}
            assert len(serials) == 1
            return serials.pop()

        original = [1] + [0] * 7
        old = deliver(1, original)
        wire.blocked.add((2, 1, 24))
        mark = len(wire.seen)
        ids = []
        for i, client in enumerate(clients):
            for _ in range(4 - original[i]):
                sub = client("subscribe", "flags*")
                assert sub > 0
                ids.append((client, sub))

        def confirmed(start, serial):
            return any(int.from_bytes(p[64:72], "little") == serial and not p[72]
                       for _, p in wire.frames(2, 1, 24, start))

        new = old + len(ids)
        wait(lambda: confirmed(mark, new))
        assert old == deliver(2, original, check_idle=True)
        wire.blocked.clear()
        mark = len(wire.seen)
        wait(lambda: confirmed(mark, new))
        time.sleep(0.08)
        assert new == deliver(3, [4] * 8)
        mark = len(wire.seen)
        for client, sub in ids:
            assert client("unsubscribe", sub) == 0
        wait(lambda: confirmed(mark, old))
        time.sleep(0.08)
        assert old == deliver(4, original)
        assert {int.from_bytes(p[60:62], "little") for _, p in wire.frames(2, 1, 21)} == {1}
        print("PASS 8 processes, 32 subscriptions, one expression and one target, late joins and withdrawal")
    finally:
        wire.close()


def pacing(lab):
    # 128 kbit/s over 10 ms fits 160 B including IP/UDP and the 60 B envelope.
    wire = Wire(lab, (1, 2))
    try:
        for i in (1, 2):
            lab.start(i, control=True, authority="peer", routes=[], exports=[(1, "bus/*")],
                      timer=(60, 1500), extra=["mesh auto", "demand 64 64", "sync 10000 5000",
                                              f"bandwidth {3-i} 128"])
        tx, rx = lab.app(1), lab.app(2)
        assert rx("subscribe", "bus/*") > 0
        names = [f"bus/{i}" for i in range(36)]
        for name in names:
            assert tx("small", name, 4) == 0
        assert tx("small", "bus/large", 256) == 0
        wait(lambda: all(tx("targets", n) == 1 for n in names + ["bus/large"]))
        mark = len(wire.seen)
        for name in names:
            assert tx("publish", name, 5, 4) == 0
        assert tx("publish", "bus/large", 6, 200) == 0
        assert tx("set", names[0], 7, 4, 0) == tx("wait", names[0], 1500) == 0
        rows = []
        while len(rows) < 38:
            rc, batch = rx("poll", 2000)
            assert rc == 1
            rows.extend((name, size, last) for name, size, _, last in batch)
        expected = [(n, 4, "05") for n in names] + [("bus/large", 200, "06"), (names[0], 4, "07")]
        assert sorted(rows) == sorted(expected)
        frames = wire.frames(1, 2, 25, mark)
        sizes = [len(p) for _, p in frames]
        assert set(sizes) <= {84, 108, 132, 280} and 132 in sizes and 280 in sizes, sizes
        assert frames[-1][0] - frames[0][0] > 0.075
        assert wire.frames(1, 2, 26, mark)
        print("PASS 128 kbit/s paced PUB, 3 x 4 B per slot, oversized single item and separate SET")
    finally:
        wire.close()


def overlap(lab):
    # Three clients on node 1. Topic origin and delivery kind vary independently.
    cases = [(1, "flags/1", "A"), (2, "flags_tags/1", "ABC"),
             (3, "flags/with-tags", "AC"), (2, "misc/tags", "C"),
             (1, "flags_tags/2", "ABC"), (3, "noise", "")]
    exports = [(node, name) for node, name, _ in cases]
    for node in range(1, 4):
        start(lab, node, exports, (16, 16))
    tx = {i: lab.app(i) for i in range(1, 4)}
    apps = {name: lab.app(1) for name in "ABC"}
    for key, pattern in zip("ABC", ("flags*", "flags_tags*", "*tags*")):
        assert apps[key]("subscribe", pattern) > 0

    def drain(app, count, op="poll"):
        rows = []
        while len(rows) < count:
            rc, batch = app(op, 1500)
            assert rc == 1, (rows, count)
            rows.extend(batch)
        assert len(rows) == count, (rows, count)
        return rows

    def command(node, name, value):
        assert tx[node]("set", name, value, 4, 0) == 0
        if node != 1:
            assert tx[node]("wait", name, 1500) == 0

    def verify(app, name, value, count=1):
        byte = f"{value:02x}"
        assert drain(app, count) == [[name, 4, byte * 4, byte]] * count

    for node, name, _ in cases:
        assert tx[node]("publish", name, 1, 4) == 0
    for node, name, group in cases:
        if node != 1:
            wait(lambda: tx[node]("targets", name) == int(bool(group)))
    for key, app in apps.items():
        for _, name, group in cases:
            if key in group:
                wait(lambda: app("snapshot", name)[1] == "01" * 4)
        while app("poll", 40)[0] == 1:
            pass

    # Exchange the role of PUB and SET on each topic, with both in flight.
    for turn in (0, 1):
        expected = {key: [] for key in apps}
        for i, (node, name, group) in enumerate(cases):
            value = 10 + turn * 10 + i
            if (turn + i) % 2:
                command(node, name, value)
            else:
                assert tx[node]("publish", name, value, 4) == 0
            for key in group:
                expected[key].append((name, value))
        for key, app in apps.items():
            batch = drain(app, len(expected[key]))
            actual = [(name, int(last, 16)) for name, _, _, last in batch]
            assert sorted(actual) == sorted(expected[key])
            assert app("poll", 30) == [0, []]
        for i, (node, name, _) in enumerate(cases):
            if (turn + i) % 2:
                assert tx[node]("wait", name, 1500) == 0

    # SET must not overwrite the PUB snapshot. Verify the callback metadata.
    for node, name, group in cases:
        for kind in (1, 2):
            if kind == 1:
                assert tx[node]("publish", name, 42, 4) == 0
            else:
                command(node, name, 43)
            for key, app in apps.items():
                if key in group:
                    meta = drain(app, 1, "meta")[0]
                    assert meta[:2] == [kind, int(node != 1)]
                    assert (meta[-1] > 0) == (kind == 2)
                    assert app("snapshot", name)[1] == "2a" * 4
                else:
                    assert app("poll", 20) == [0, []]
            if kind == 2:
                assert tx[node]("wait", name, 1500) == 0

    a, b, c = apps.values()
    full, pair, alone = "flags_tags/1", "flags/with-tags", "misc/tags"
    # Two independent IDs on A. Slow C blocks only the next local SET on this topic.
    extra = a("subscribe", "*tags*")
    assert extra > 0
    local = "flags_tags/2"
    command(1, local, 76)
    verify(a, local, 76, 2)
    verify(b, local, 76)
    assert tx[1]("set", local, 77, 4, 20) == -13
    assert tx[1]("publish", local, 78, 4) == 0
    command(1, "flags/1", 79)
    assert sorted(row[3] for row in drain(a, 3)) == ["4e", "4e", "4f"]
    assert tx[1]("wait", "flags/1", 500) == 0
    verify(b, local, 78)
    assert sorted(row[3] for row in drain(c, 2)) == ["4c", "4e"]
    assert tx[1]("wait", local, 1000) == 0
    assert a("unsubscribe", extra) == 0

    # Kill C after remote takeover and before its callback. The other subscriptions survive.
    command(2, full, 82)
    verify(a, full, 82)
    verify(b, full, 82)
    c.process.kill()
    c.process.wait(timeout=2)
    wait(lambda: tx[2]("targets", alone) == 0)
    assert tx[2]("targets", full) == tx[3]("targets", pair) == 1
    command(2, full, 83)
    verify(a, full, 83)
    verify(b, full, 83)
    command(3, pair, 84)
    verify(a, pair, 84)
    command(2, alone, 85)
    c = lab.app(1)
    assert c("subscribe", "*tags*") > 0
    wait(lambda: tx[2]("targets", alone) == 1)
    assert c("poll", 100) == [0, []]
    command(2, full, 86)
    for app in (a, b, c):
        verify(app, full, 86)
    command(2, alone, 87)
    verify(c, alone, 87)
    assert all(app("poll", 40) == [0, []] for app in (a, b, c))
    print("PASS flags*, flags_tags*, *tags*, mixed local/remote PUB and SET, restart after takeover")


if __name__ == "__main__":
    run(first_write, 3)
    run(bidirectional, 3)
    run(selective, 3)
    run(batch, 2)
    run(shared_interest, 2)
    run(pacing, 2)
    run(overlap, 3)
