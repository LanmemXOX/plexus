"""Virtual links controlled independently of the daemon's topology database."""
from itertools import combinations
import re
import time

from cluster import PMD, wait
from flow import Wire, run


def topology(lab, edges):
    pairs = list(combinations(range(1, lab.count + 1), 2))
    wire = Wire(lab, *pairs)
    for a, b in set(pairs) - set(edges):
        wire.blocked.update(((a, b), (b, a)))
    return wire


def route(lab, src, dst):
    rows = re.findall(rf"mesh dst={dst} next=(\d+) hops=(\d+) ", lab.log(src))
    return tuple(map(int, rows[-1])) if rows else None


def observe(lab):
    # All endpoints have the same candidate list. Only the test controls
    # connectivity. Intermediate daemons do not forward application data.
    wire = topology(lab, [(i, i + 1) for i in range(1, 6)])
    try:
        for i in range(1, 7):
            lab.start(i, extra=["mesh observe"])
        wait(lambda: route(lab, 1, 6) == (2, 5) and route(lab, 6, 1) == (5, 5))
        assert not any(p[10] == 1 and p[11] == 6 for _, p in wire.frames(2, 3, 1))
        old = next(p for _, p in wire.frames(2, 1, 10) if p[10] == 6)
        assert old[6] == 2 and old[7] == 59
        wire.blocked.difference_update(((1, 5), (5, 1)))
        wait(lambda: route(lab, 1, 6) == (5, 2))
        wire.blocked.add((1, 5))
        wait(lambda: route(lab, 1, 6) == (2, 5))
        # Isolate one origin's advertisements but keep its direct probes up.
        # Repeated old and malformed packets must not refresh that row.
        wire.blocked.add((6, 5, 10))
        bad = bytearray(old)
        bad[36:44] = (2**64 - 1).to_bytes(8, "little")
        bad[52:60] = (1 << 5).to_bytes(8, "little")
        for _ in range(12):
            wire.inject(2, 1, old)
            wire.inject(2, 1, bad)
            time.sleep(0.04)
        wait(lambda: route(lab, 1, 6) == (0, 0))
        wire.blocked.remove((6, 5, 10))
        wait(lambda: route(lab, 1, 6) == (2, 5))
        lab.stop(6)
        wait(lambda: route(lab, 1, 6) == (0, 0))
        lab.start(6, extra=["mesh observe"])
        wait(lambda: route(lab, 1, 6) == (2, 5))
        print("PASS six nodes, 5->2->5 hops, asymmetric loss, stale/invalid LSA, expiry, reboot")
    finally:
        wire.close()


def weighted(lab):
    wire = topology(lab, [(1, 2), (2, 3), (1, 3)])
    try:
        lab.start(1, extra=["mesh observe", "bandwidth 3 64"])
        lab.start(2, extra=["mesh observe", "bandwidth 3 4000"])
        lab.start(3, extra=["mesh observe"])
        wait(lambda: route(lab, 1, 3) == (2, 2) and route(lab, 3, 1) == (1, 1))
        assert "kbps=4000" in lab.log(1)
        wire.blocked.add((2, 3))
        wait(lambda: route(lab, 1, 3) == (3, 1))
        print("PASS weighted asymmetric path, discovered bottleneck and alternate path")
    finally:
        wire.close()


def multihop(lab):
    # Both possible paths have multiple intermediates. Keep the two branches
    # edge-disjoint so losing the middle link exercises network-wide flooding.
    primary = [1, 2, 3, 7]
    alternate = [1, 4, 5, 6, 7]
    edges = list(zip(primary, primary[1:])) + list(zip(alternate, alternate[1:]))
    wire = topology(lab, edges)
    args = dict(routes=[], exports=[(1, "imu/*"), (7, "return")],
                timer=(40, 800), extra=["aggregate compact", "mesh auto"])

    def packets(edge, kind, src, dst, start=0):
        return [p for _, p in wire.frames(*edge, kind, start) if p[10:12] == bytes([src, dst])]

    def converged(path):
        return (route(lab, 1, 7) == (path[1], len(path) - 1) and
                route(lab, 7, 1) == (path[-2], len(path) - 1))

    try:
        for i in range(7, 0, -1):
            lab.start(i, **args)
        wait(lambda: all("members=7f " in lab.log(i) for i in lab.nodes))
        wait(lambda: converged(primary))
        a, b = lab.app(1), lab.app(7)
        assert b("subscribe", "imu/*") > 0
        assert a("init", "imu/1") == 0
        # The first hop may not forward a packet missing a valid distance
        # or a packet naming the wrong immediate neighbor.
        wire.blocked.add((1, 2, 17))
        assert a("publish", "imu/1", 1, 1092) == 0
        wait(lambda: packets((1, 2), 17, 1, 7))
        sample = packets((1, 2), 17, 1, 7)[0]
        assert len(sample) == 1172
        for prev, hops in ((1, 0), (1, 1), (1, 2), (1, 64), (3, 3)):
            bad = bytearray(sample)
            bad[6:8] = bytes([prev, hops])
            wire.inject(1, 2, bad)
        assert b("poll", 80) == [0, []] and not packets((2, 3), 17, 1, 7)
        wire.blocked.remove((1, 2, 17))
        assert b("poll", 1400)[1] == [["imu/1", 1092, "01" * 32, "01"]]
        for j, edge in enumerate(zip(primary, primary[1:])):
            assert packets(edge, 17, 1, 7)[-1][6:8] == bytes([edge[0], 3 - j])
        # Suppress the final target's ACK. The original delivery ID must
        # survive a change of transit path and execute exactly once.
        wire.blocked.add((7, 3, 19))
        assert a("set", "imu/1", 2, 8, 0) == 0
        wait(lambda: packets((7, 3), 19, 7, 1))
        first = packets((7, 3), 19, 7, 1)[0]
        assert a("wait", "imu/1", 0) == -11
        cut = len(wire.seen)
        start = time.monotonic()
        wire.blocked.update(((2, 3), (3, 2)))
        assert a("wait", "imu/1", 1800) == 0
        elapsed = (time.monotonic() - start) * 1000
        assert converged(alternate)
        for j, edge in enumerate(zip(alternate, alternate[1:])):
            frame = packets(edge, 18, 1, 7, cut)[-1]
            assert frame[6:8] == bytes([edge[0], 4 - j]) and frame[36:44] == first[36:44]
        assert packets((4, 1), 19, 7, 1, cut)[-1][36:44] == first[36:44]
        assert not packets((1, 4), 7, 1, 7, cut)
        assert b("poll", 500)[1] == [["imu/1", 8, "02" * 8, "02"]]
        assert b("poll", 60) == [0, []]
        assert a("subscribe", "return") > 0 and b("init", "return") == 0
        assert b("set", "return", 3, 1092, 0) == b("wait", "return", 1200) == 0
        assert a("poll", 500)[1][0][1:3] == [1092, "03" * 32]
        assert a("init", "imu/2") == a("publish", "imu/2", 4, 32) == 0
        assert b("poll", 900)[1][0][:3] == ["imu/2", 32, "04" * 32]
        wire.blocked.difference_update(((2, 3), (3, 2), (7, 3, 19)))
        wait(lambda: converged(primary))
        assert a("publish", "imu/1", 5, 8) == 0
        assert b("poll", 900)[1][0][2] == "05" * 8
        print(f"PASS seven nodes, 3->4->3 hops, strict hop decrease, full MTU, wildcard, "
              f"bidirectional SET, pending ACK in {elapsed:.1f} ms, no duplicate")
    finally:
        wire.close()


def chain(lab):
    # Only peers with actual addresses are probed. Nobody knows the other
    # sites' neighbor lists. The authority is at the far end of the chain.
    n = lab.count
    for i in range(1, n + 1):
        lab.start(i, candidates={i - 1, i + 1}, timer=(80, 960), extra=["mesh auto"])
    wait(lambda: route(lab, 1, n) == (2, n - 1) and route(lab, n, 1) == (n - 1, n - 1), 8)
    wait(lambda: all(f"members={(1 << n) - 1:x} " in lab.log(i) for i in lab.nodes), 10)
    tx, rx = lab.app(1), lab.app(n)
    assert tx("init", "x") == 0 and rx("subscribe", "x") > 0
    assert tx("publish", "x", 6, 8) == 0
    assert rx("poll", 1500)[1] == [["x", 8, "06" * 8, "06"]]
    assert tx("set", "x", 7, 8, 0) == tx("wait", "x", 1500) == 0
    assert rx("poll", 700)[1] == [["x", 8, "07" * 8, "07"]]
    print(f"PASS sparse neighbor addresses, {n} nodes, {n - 1} hops, authority, PUB, SET")
    if not PMD:
        # A failed relay disconnects both halves. Check actual membership
        # expiry before verifying absence of command replay on rejoin.
        mid = n // 2
        mark = len(lab.log(1))
        lab.stop(mid, crash=True)
        wait(lambda: f"members={(1 << (mid-1)) - 1:x} " in lab.log(1)[mark:])
        wait(lambda: route(lab, 1, n) == (0, 0))
        assert tx("set", "x", 8, 8, 0) == tx("wait", "x", 0) == 0
        mark = len(lab.log(1))
        lab.start(mid, candidates={mid - 1, mid + 1}, timer=(80, 960), extra=["mesh auto"])
        wait(lambda: f"peer={n} up=1 allowed=1 filter=1 " in lab.log(1)[mark:], 10)
        assert tx("set", "x", 9, 8, 0) == tx("wait", "x", 1500) == 0
        assert rx("poll", 900)[1] == [["x", 8, "09" * 8, "09"]]
        assert rx("poll", 80) == [0, []]
        print("PASS relay crash, partition, automatic rejoin without offline SET replay")


def peers(lab):
    # Every newcomer has exactly one seed. The seed has no entry for the
    # newcomer, and the two ends of the chain never exchange addresses.
    wire = Wire(lab, (1, 2), (2, 3), (3, 4))
    opts = dict(authority="peer", extra=["mesh auto"], timer=(40, 440),
                routes=[], exports=[(1, "left/*"), (3, "right/*")])

    def join(i, mask=1):
        lab.start(i, mask=mask, candidates={i - 1}, **opts)

    def members(i):
        return re.findall(r"members=([0-9a-f]+) ", lab.log(i))[-1]

    def command(tx, rx, topic, value):
        assert tx("set", topic, value, 8, 0) == tx("wait", topic, 1200) == 0
        assert rx("poll", 900)[1] == [[topic, 8, f"{value:02x}" * 8, f"{value:02x}"]]

    try:
        join(1)
        join(2, 2)
        time.sleep(0.55)
        assert members(1) == "1" and members(2) == "2"
        lab.stop(2)
        for i in (2, 3, 4):
            join(i)
        wait(lambda: all(members(i) == "f" for i in lab.nodes))
        assert not any(p[5] in (3, 4) for _, _, _, p in wire.seen)
        a, b, c, d = (lab.app(i) for i in range(1, 5))
        assert b("subscribe", "left/*") > 0 and d("subscribe", "*") > 0
        assert a("init", "left/x") == c("init", "right/y") == 0
        assert a("publish", "left/x", 1, 8) == 0
        for rx in (b, d):
            assert rx("poll", 1200)[1][0][2] == "01" * 8
        wire.blocked.update(((2, 3), (3, 2)))
        wait(lambda: [members(i) for i in range(1, 5)] == ["3", "3", "c", "c"])
        command(a, b, "left/x", 2)
        command(c, d, "right/y", 3)
        mark = len(lab.log(1))
        wire.blocked.clear()
        wait(lambda: "peer=4 up=1 allowed=1 filter=1 " in lab.log(1)[mark:])
        assert d("poll", 80) == [0, []]
        command(a, d, "left/x", 4)
        lab.stop(1, crash=True)
        wait(lambda: members(4) == "e")
        command(c, d, "right/y", 5)
        print("PASS peer join via one seed, domain isolation, both partitions live, merge, seed loss")
    finally:
        wire.close()


def peer_memif(lab):
    for i in (1, 2):
        lab.start(i, authority="peer", extra=["mesh auto"])
    wait(lambda: all("members=3 " in lab.log(i) for i in lab.nodes))
    tx, rx = lab.app(1), lab.app(2)
    assert tx("init", "x") == 0 and rx("subscribe", "x") > 0
    assert tx("set", "x", 6, 8, 0) == tx("wait", "x", 1500) == 0
    assert rx("poll", 900)[1][0][2] == "06" * 8
    print("PASS peer admission and SET on configured memif pair")


if __name__ == "__main__":
    if PMD:
        run(chain, 2)
        run(peer_memif, 2)
    else:
        run(observe, 6)
        run(weighted, 3)
        run(multihop, 7)
        run(chain, 10)
        run(peers, 4)
