"""One publisher context, one subscriber context, one wildcard."""
import os
import time
from pathlib import Path

from flow import run


def local(lab):
    lab.start(1, client_bytes=1 << 30)
    tx, rx = lab.app(1), lab.app(1)
    names = [f"scale/{i}" for i in range(10000)]
    for name in names[:-1]:
        assert tx("init", name) == 0
    sub = rx("subscribe", "scale/*")
    assert sub > 0
    assert tx("init", names[-1]) == 0
    for i, name in enumerate(names):
        assert tx("publish", name, i % 256, 8) == 0
    expected = set(names)
    while expected:
        status, rows = rx("poll", 500)
        assert status == 1 and rows
        for name, length, _, value in rows:
            expected.remove(name)
            assert length == 8 and int(value, 16) == int(name.split("/")[1]) % 256
    assert rx("poll", 0) == [0, []]
    assert tx("set", names[-1], 42, 8, 0) == 0
    assert rx("poll", 500)[1][0][0] == names[-1]
    assert tx("wait", names[-1], 500) == 0
    assert rx("unsubscribe", sub) == 0
    assert rx("subscribe", names[0]) > 0
    assert tx("publish", names[0], 91, 8) == 0
    assert rx("poll", 500)[1][0][2] == "5b" * 8
    print("PASS single context, 10000 topics, one wildcard, late expansion, SET, unsubscribe and remap")


def compact(lab):
    lab.start(1, client_topics=30000)
    tx, rx = lab.app(1), lab.app(1)
    for i in range(20000):
        assert tx("small", f"tiny/{i}", 64) == 0
    arena = Path(f"/dev/shm/plx-{os.getuid()}-arena-v29-{lab.tag}1").stat()
    page = os.sysconf("SC_PAGE_SIZE")
    assert arena.st_size == page * (1 + (20000 * 1024 + page - 1) // page)
    assert rx("subscribe", "tiny/*") > 0
    assert rx("poll", 0) == [0, []]
    start = time.monotonic()
    for i in range(100):
        name = f"tiny/{i * 199}"
        assert tx("publish", name, i, 64) == 0
        assert rx("poll", 0)[1][0][0] == name
    elapsed = time.monotonic() - start
    for i in range(80):
        assert tx("publish", f"tiny/{i}", 44, 64) == 0
    assert tx("set", "tiny/0", 11, 64, 0) == 0
    rows = []
    while len(rows) < 81:
        rc, batch = rx("poll", 200)
        assert rc == 1 and batch
        rows.extend(batch)
    assert len({(row[0], row[2]) for row in rows}) == 81
    assert tx("wait", "tiny/0", 500) == 0
    for limit in (64, 256, 512, 1152, 2048):
        name = f"edge/{limit}"
        assert tx("small", name, limit) == 0
        assert tx("publish", name, 111, limit) == 0
        assert tx("snapshot", name)[-1] == limit
        assert tx("publish", name, 0, limit + 1) == -1
        assert tx("set", name, 0, limit + 1, 0) == -1
    assert tx("init", "invalid", 64) == tx("small", "invalid", 65) == -1
    print(f"PASS 20000 compact topics, arena {arena.st_size} B, 100 sparse PUB/poll RPCs {elapsed:.3f}s")


def flags(lab):
    page = os.sysconf("SC_PAGE_SIZE")
    count = 20000
    per_page = page // 192
    expected = page * (1 + (count + per_page - 1) // per_page)
    lab.start(1, client_topics=count, arena_bytes=expected)
    tx, rx = lab.app(1), lab.app(1)
    sub = rx("subscribe", "flags/*")
    assert sub > 0
    for i in range(count):
        assert tx("publish", f"flags/{i}", i % 256, 4) == 0
    arena = Path(f"/dev/shm/plx-{os.getuid()}-arena-v29-{lab.tag}1").stat()
    assert arena.st_size == expected
    seen = set()
    while len(seen) < count:
        rc, rows = rx("poll", 500)
        assert rc == 1
        for name, length, data, _ in rows:
            i = int(name.split("/")[1])
            assert i not in seen and length == 4 and data == f"{i % 256:02x}" * 4
            seen.add(i)
    assert rx("unsubscribe", sub) == 0
    assert rx("subscribe", "flags/0") > 0 and rx("poll", 0) == [0, []]
    assert tx("set", "flags/0", 11, 4, 0) == 0
    assert rx("poll", 500) == [1, [["flags/0", 4, "0b" * 4, "0b"]]]
    assert tx("wait", "flags/0", 500) == 0
    assert tx("snapshot", "flags/0")[1] == "00" * 4
    print(f"PASS {count} automatic 4 B topics, arena {arena.st_size} B, allocated {arena.st_blocks * 512} B")


def page_tail(lab):
    # After freeing tiny slots, the page tail must be available to a
    # larger region. Keep the second page mapped throughout.
    page = os.sysconf("SC_PAGE_SIZE")
    lab.start(1, arena_bytes=3 * page)
    per_page = page // 192
    first, second = lab.app(1), lab.app(1)
    for i in range(per_page):
        assert first("small", f"row/{i}", 8) == 0
    tail = f"row/{per_page - 1}"
    assert second("publish", "next", 17, 4) == 0
    other = lab.app(1)
    sub = other("subscribe", tail)
    assert sub > 0
    for length in (0, 1, 4, 8, 3):
        for op, value in (("publish", 42), ("set", 43)):
            args = (0,) if op == "set" else ()
            assert first(op, tail, value, length, *args) == 0
            byte = f"{value:02x}"
            assert other("poll", 500) == [1, [[tail, length, byte * length, byte if length else ""]]]
        assert first("wait", tail, 500) == 0
        assert first("snapshot", tail)[1] == "2a" * length
    assert other("unsubscribe", sub) == 0
    first.process.stdin.close()
    assert first.process.wait(timeout=3) == 0
    from cluster import wait
    wait(lambda: second("small", "half-a", 256) == 0)
    # Clear all remaining 2 KiB regions. A lost tail would cost one.
    for i in range(1, page // 2048 + (page - 192) // 2048):
        assert second("small", f"half-{i}", 256) == 0
    assert second("small", "one-too-many", 256) == -2
    assert second("snapshot", "next")[1] == "11" * 4
    print("PASS tiny page tail, variable PUB/SET lengths and reuse by larger slots")


def reuse(lab):
    page = os.sysconf("SC_PAGE_SIZE")
    lab.start(1, arena_bytes=2 * page)
    a, b, rx = [lab.app(1) for _ in range(3)]
    assert a("publish", "keep", 65, 4) == 0
    assert b("publish", "replace", 66, 4) == 0
    for i in range(2, page // 192):
        assert a("publish", f"pad/{i}", i % 256, 4) == 0
    keep = rx("subscribe", "keep")
    other = rx("subscribe", "replace")
    assert keep > 0 and other > 0 and rx("snapshot", "keep")[1] == "41" * 4
    assert rx("unsubscribe", other) == 0
    assert a("publish", "overflow", 0, 4) == -2
    b.process.kill()
    b.process.wait(timeout=3)
    # A new generation can use a different length, even at the same offset.
    from cluster import wait
    wait(lambda: a("publish", "replace", 88, 8) == 0)
    assert rx("subscribe", "replace") > 0
    assert rx("snapshot", "replace")[1] == "58" * 8
    assert a("publish", "keep", 99, 4) == 0
    assert rx("poll", 500) == [1, [["keep", 4, "63" * 4, "63"]]]
    assert rx("unsubscribe", keep) == 0 and rx("snapshot", "replace")[1] == "58" * 8
    print("PASS packed page remains valid across unsubscribe, crash, quota failure and reuse")


def quota(lab):
    lab.start(1, client_topics=2)
    tx, extra, rx = (lab.app(1) for _ in range(3))
    assert tx("init", "q/1") == tx("init", "q/2") == 0
    assert tx("init", "q/3") == -7 and extra("init", "q/3") == 0
    assert rx("subscribe", "q/*") == -7
    assert rx("init", "private") == 0 and rx("init", "q/3") == 0
    print("PASS configured reference limit and wildcard rollback")


def names(lab):
    lab.start(1, client_topics=512)
    rx = lab.app(1)
    for prefix in ("x", "y"):
        tx = lab.app(1)
        watch = rx("subscribe", prefix + "*")
        assert watch > 0
        for n in range(1, 65):
            assert tx("publish", prefix * n, n, 4) == 0
        got = []
        while len(got) < 64:
            rc, rows = rx("poll", 500)
            assert rc == 1
            got.extend((item[0], int(item[3], 16)) for item in rows)
        assert sorted(got) == [(prefix * n, n) for n in range(1, 65)]
        tx.process.stdin.close()
        assert tx.process.wait(timeout=3) == 0
        assert rx("unsubscribe", watch) == 0
    print("PASS pooled names at all lengths, wildcard references and reuse")


if __name__ == "__main__":
    run(names, 1)
    run(local, 1)
    run(quota, 1)
    run(compact, 1)
    run(flags, 1)
    run(reuse, 1)
    run(page_tail, 1)
