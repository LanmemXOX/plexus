"""Page boundaries, independent numbering, slot retirement and delayed packets."""
import time

from cluster import PMD, wait
from flow import Wire, run


def pages(lab):
    names = [f"sample/{i}" for i in range(1, 256)]
    wire = None if PMD else Wire(lab, (1, 2))
    try:
        for i in (1, 2):
            lab.start(i, routes=[], exports=[(1, "sample/*")],
                      extra=["capacity 255", "aggregate compact", "reclaim 1000",
                             "policy sample/255 5 0 0"], timer=(60, 780))
        tx, rx = lab.app(1), lab.app(2)
        for name in reversed(names):
            assert rx("init", name) == 0
        sub = rx("subscribe", "sample/*")
        assert sub > 0
        for name in names:
            assert tx("init", name) == 0
        assert tx("init", "sample/overflow") == -7
        assert tx("init", "private") == 0
        for i, name in enumerate(names, 1):
            assert tx("publish", name, i, 8) == 0
        seen = set()
        end = time.monotonic() + 5
        while len(seen) < len(names) and time.monotonic() < end:
            status, rows = rx("poll", 300)
            assert status >= 0
            for name, length, _, last in rows:
                assert length == 8 and name == f"sample/{int(last, 16)}" and name not in seen
                seen.add(name)
        assert seen == set(names), set(names) - seen
        edges = [1, 64, 65, 128, 129, 192, 193, 255]
        for i in edges:
            assert tx("set", names[i - 1], i, 1092, 0) == 0
        for i in edges:
            assert tx("wait", names[i - 1], 1200) == 0
        commands = []
        while len(commands) < len(edges):
            rows = rx("poll", 1000)[1]
            assert rows
            commands.extend(rows)
        assert sorted((name, size, last) for name, size, _, last in commands) == sorted(
            (names[i - 1], 1092, f"{i:02x}") for i in edges)
        if wire:
            receipts = [f for _, f in wire.frames(1, 2, 6)]
            assert {f[75] >> 6 for f in receipts} == set(range(4))
            assert max(map(len, receipts)) == 1108
            assert max(len(f) for _, _, _, f in wire.seen) <= 1172
        assert rx("unsubscribe", sub) == 0
        time.sleep(0.25)
        assert tx("set", names[-1], 1, 8, 0) == tx("wait", names[-1], 0) == 0
        print("PASS 255 reverse-order routes, wildcard PUB, 4 receipt pages, SET boundary IDs, quota")
    finally:
        if wire:
            wire.close()


def recycle(lab):
    wire = Wire(lab, (1, 2))
    try:
        for i in (1, 2):
            lab.start(i, routes=[(1, "fixed")], exports=[(1, "tmp/*")],
                      extra=["capacity 2", "reclaim 150", "mesh auto"], authority="peer",
                      timer=(40, 600))
        fixed, rx, tx = lab.app(1), lab.app(2), lab.app(1)
        assert fixed("init", "fixed") == 0 and rx("subscribe", "fixed") > 0
        sub = rx("subscribe", "tmp/*")
        assert sub > 0 and tx("init", "tmp/old") == 0
        assert tx("set", "tmp/old", 7, 8, 0) == tx("wait", "tmp/old", 1000) == 0
        assert rx("poll", 500)[1][0][2] == "07" * 8
        wire.blocked.add((1, 2, 17))
        assert tx("publish", "tmp/old", 8, 8) == 0
        wait(lambda: wire.frames(1, 2, 17))
        delayed = [wire.frames(1, 2, kind)[0][1] for kind in (7, 17, 18)]
        tx.process.stdin.close()
        tx.process.wait(timeout=2)
        time.sleep(0.35)
        assert fixed("init", "tmp/overflow") == -7  # live remote subscriber pins the slot
        wire.blocked.update(((1, 2, 11), (2, 1, 19)))
        assert fixed("set", "fixed", 9, 8, 0) == 0
        assert rx("poll", 500)[1][0][0] == "fixed"
        assert rx("unsubscribe", sub) == 0
        wait(lambda: wire.frames(1, 2, 11))
        assert fixed("wait", "fixed", 0) == -11
        wire.blocked.clear()
        assert fixed("wait", "fixed", 1000) == 0
        wait(lambda: all("reclaimed route=2 name=tmp/old" in lab.log(i) for i in (1, 2)))
        assert rx("subscribe", "tmp/*") > 0
        assert fixed("init", "tmp/new") == 0
        for packet in delayed:
            wire.inject(1, 2, packet)
        assert rx("poll", 140) == [0, []]
        assert rx("snapshot", "tmp/new")[0] == -5
        assert fixed("set", "tmp/new", 10, 8, 0) == fixed("wait", "tmp/new", 900) == 0
        assert rx("poll", 500)[1] == [["tmp/new", 8, "0a" * 8, "0a"]]
        assert fixed("publish", "tmp/new", 11, 8) == 0
        assert rx("poll", 500)[1] == [["tmp/new", 8, "0b" * 8, "0b"]]
        print("PASS idle reclamation, live reference pinning, delayed OFFER/PUB/SET, unrelated SET")
    finally:
        wire.close()


def generation(lab):
    # The source reuses a full name during a partition. The consumer keeps
    # its original high watermark and application context throughout.
    wire = Wire(lab, (1, 2))
    try:
        for i in (1, 2):
            lab.start(i, routes=[], exports=[(1, "item/*")], timer=(40, 360),
                      extra=["capacity 255", "topic 254 1 fixed", "reclaim 100"])
        a, b = lab.app(1), lab.app(2)
        assert a("init", "fixed") == 0 and b("subscribe", "fixed") > 0
        assert a("set", "fixed", 3, 8, 0) == a("wait", "fixed", 700) == 0
        assert b("poll", 500)[1][0][2] == "03" * 8
        name = "item/x"
        assert a("init", name) == a("burst", name, 12) == 0
        assert b("subscribe", name) > 0
        assert a("publish", name, 12, 8) == 0
        assert b("poll", 800)[1][0][2] == "0c" * 8
        wire.blocked.update(((1, 2), (2, 1)))
        a.process.stdin.close()
        a.process.wait(timeout=2)
        wait(lambda: "reclaimed route=1 name=item/x" in lab.log(1))
        a = lab.app(1)
        assert a("init", name) == 0
        mark = len(lab.log(1))
        wire.blocked.clear()
        wait(lambda: "peer=2 up=1 allowed=1 filter=1 " in lab.log(1)[mark:])
        assert a("publish", name, 13, 8) == 0
        assert b("poll", 1000)[1] == [[name, 8, "0d" * 8, "0d"]]
        print("PASS static slot 254, same-name recreation in isolation, retained subscriber")
    finally:
        wire.close()


if __name__ == "__main__":
    run(pages, 2)
    if not PMD:
        run(recycle, 2)
        run(generation, 2)
