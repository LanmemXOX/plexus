"""One publisher context, one subscriber context, one wildcard."""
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


def quota(lab):
    lab.start(1, client_topics=2)
    tx, extra, rx = (lab.app(1) for _ in range(3))
    assert tx("init", "q/1") == tx("init", "q/2") == 0
    assert tx("init", "q/3") == -7 and extra("init", "q/3") == 0
    assert rx("subscribe", "q/*") == -7
    assert rx("init", "private") == 0 and rx("init", "q/3") == 0
    print("PASS configured reference limit and wildcard rollback")


if __name__ == "__main__":
    run(local, 1)
    run(quota, 1)
