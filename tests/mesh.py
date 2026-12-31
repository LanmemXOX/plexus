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


if __name__ == "__main__" and not PMD:
    run(observe, 6)
    run(weighted, 3)
