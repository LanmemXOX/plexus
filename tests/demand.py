"""Demand-driven imports, independent source IDs and per-target SET receipts."""
from cluster import wait
from flow import Wire, run


def start(lab, node, exports, limits, neighbors=None, timer=(60, 900), extra=()):
    lab.start(node, authority="peer", routes=[], exports=exports, candidates=neighbors,
              timer=timer, extra=["mesh auto", "demand %d %d" % limits, *extra])


def targets(lab, node, count):
    return f" targets={count} " in lab.log(node).split("plexusd: demand ")[-1]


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
    wait(lambda: all(targets(lab, i, 2 if i == 1 else 1) for i in range(1, 4)))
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
    wait(lambda: targets(lab, 1, 1))
    assert tx[0]("set", names[0], 4, 8, 0) == 0
    for client in (a, b):
        assert client("poll", 500)[1][0][2] == "04" * 8
    assert c("subscribe", names[0]) > 0
    wait(lambda: targets(lab, 1, 2))
    assert c("poll", 50) == [0, []]
    assert tx[0]("publish", names[0], 5, 8) == 0
    assert c("poll", 500)[1][0][2] == "05" * 8
    print("PASS A->B,C SET, B+C->A wildcard SET, independent local ACK, withdrawal and rejoin")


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


if __name__ == "__main__":
    run(bidirectional, 3)
    run(selective, 3)
