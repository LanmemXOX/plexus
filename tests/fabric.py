"""Loopback acceptance. Use --full for 56 daemons and 120,000 unique sources."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import select
import subprocess as sp
import tempfile
import time

from cluster import BUILD, ROOT, Lab
from footprint import sample


def emit(**values):
    print(json.dumps(values), flush=True)


def call(procs, command, timeout):
    deadline = time.monotonic() + timeout
    for p in procs:
        if command:
            p.stdin.write(command + "\n")
            p.stdin.flush()
    results = []
    for p in procs:
        assert select.select([p.stdout], [], [], max(0, deadline - time.monotonic()))[0], p.pid
        line = p.stdout.readline()
        assert line, (p.pid, p.poll())
        results.append([int(x) for x in line.split()] if command else line.strip())
    return results


def quantile(hist, fraction):
    rank = max(1, math.ceil(sum(hist) * fraction))
    for i, count in enumerate(hist):
        rank -= count
        if rank <= 0:
            return i if i < 8 else ((5 + i % 4) << (i // 4 - 1)) - 1
    return None


def latest(lab, node, key):
    with (lab.path / f"{node}.log").open("rb") as f:
        f.seek(max(f.seek(0, 2) - 131072, 0))
        lines = f.read().decode().splitlines()
    for line in reversed(lines):
        if line.startswith("plexusd: " + key):
            return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)(?: |$)", line + " ")}
    return {}


def run(lab, sources, width, hot, full, clients, tiny):
    program = lab.path / "fabric_client"
    flags = ["-DPLX_FABRIC_TINY"] if tiny else []
    sp.run(["cc", "-Wall", "-Wextra", "-Werror", "-O2", "-std=c11", *flags,
            "-I", ROOT / "inc", ROOT / "tests/fabric_client.c", "-L", BUILD / "lib",
            f"-Wl,-rpath,{BUILD / 'lib'}", "-lplexus", "-o", program], check=True)

    endpoints = {}

    def app(node, source, first, count, limit):
        args = [int(source), first, count, limit, width, hot]
        p = sp.Popen([program, *map(str, args)], env=lab.env(node),
                     stdin=sp.PIPE, stdout=sp.PIPE, text=True)
        clients.append(p)
        endpoints[node] = p
        return p

    ends = {}
    for step, size in [(4, width), (2, width // 2), (2, hot)]:
        for i in range(1, sources + 1, step):
            ends[sources + len(ends) + 1] = (i, step if size != hot else 1, size)
    total = sum(count * size for _, count, size in ends.values())
    relays = [lab.count - 1, lab.count]
    assert relays[0] == max(ends) + 1
    exports = [(i, f"f{i:02}/*") for i in range(1, sources + 1)]
    graph = {i: {relays[i % 2]} for i in range(1, relays[0])}
    for r in relays:
        graph[r] = {i for i in range(1, relays[0]) if r in graph[i]} | (set(relays) - {r})
    started = time.monotonic()
    tx, rx = [], []
    for node in [*relays, *ends, *range(1, sources + 1)]:
        pub = node <= sources
        first, count, size = ends.get(node, (node, 1, 0))
        limit = width if pub else 0
        lab.start(node, authority="peer", routes=[], exports=exports, candidates=graph[node],
                  control=True, timer=(500, 15000) if full else (60, 1200),
                  extra=["mesh auto", "sync 10000 400", f"demand {limit} {count * size}"])
        if pub:
            tx.append(app(node, True, node, 1, width))
        elif node in ends:
            rx.append(app(node, False, first, count, size))
    assert all(r == "ready" for r in call(clients, None, 120))
    emit(stage="initialized", nodes=lab.count, topics=width * sources, edges=total,
         payload_bytes=4 if tiny else 32,
         elapsed_s=round(time.monotonic() - started, 3))
    deadline = time.monotonic() + (150 if full else 25)
    status = -1
    while True:
        ready = sum(r[0] for r in call(tx, "0 0 0 0 0 0", 10))
        if ready == sources:
            break
        if ready != status:
            emit(stage="routing", ready=ready, elapsed_s=round(time.monotonic() - started, 3))
            status = ready
        assert time.monotonic() < deadline, [latest(lab, i, "demand ") for i in lab.nodes]
        time.sleep(0.25)
    assert all(r == [1] for r in call(rx, "0 0 0 0 0 0", 120))
    arenas = [Path(f"/dev/shm/plx-{os.getuid()}-arena-v29-{lab.tag}{i}").stat().st_size
              for i in range(1, lab.count + 1)]
    page = os.sysconf("SC_PAGE_SIZE")
    assert arenas[-2:] == [page, page], arenas
    # Each daemon has a header page. No ring can straddle two pages.
    per_page = page // (192 if tiny else 1024)
    counts = [width] * sources + [count * size for _, count, size in ends.values()] + [0, 0]
    assert arenas == [(1 + (n + per_page - 1) // per_page) * page for n in counts], arenas
    emit(stage="bound", ready=ready, elapsed_s=round(time.monotonic() - started, 3),
         arena_bytes=sum(arenas), relay_data_bytes=sum(arenas[-2:]) - 2 * page)
    trials = [(1, 3 if full else 1, width), (0, 1, 1)]
    if full:
        trials.extend([(10, 20, width), (100, 200, hot)])
    for phase, (hz, rounds, live) in enumerate(trials, 1):
        begin = time.monotonic_ns() + 300000000
        duration = (rounds - 1) * 1000000000 // max(hz, 1) + 6000000000
        command = f"{phase} {hz} {rounds} {live} {begin} {duration}"
        results = call(tx + rx, command, duration / 1e9 + 12)
        elapsed = (time.monotonic_ns() - begin) / 1e9
        publishers, sinks = results[:sources], results[sources:]
        errors = sum(r[0] for r in results)
        received, final, skipped, commands = [sum(r[i] for r in sinks) for i in range(1, 5)]
        expected = sum(count * min(live, size) for _, count, size in ends.values())
        hist = [sum(r[i] for r in sinks) for i in range(5, 133)]
        emit(stage="SET" if not hz else "PUB", hz=hz, rounds=rounds, names=sources * live,
             expected=expected * rounds, callbacks=received if hz else commands, latest=final,
             skipped=skipped, errors=errors, elapsed_s=round(elapsed, 4),
             worst_source_round_ms=round(max(r[1] for r in publishers) / 1e6, 3),
             age_us_upper=None if tiny else [quantile(hist, q) for q in (0.50, 0.95, 0.99)])
        assert not errors
        if hz:
            assert final == expected and received + skipped == expected * rounds
            if phase == 1:
                assert received == expected * rounds
        else:
            assert commands == expected
    time.sleep(1.2)
    reports = [latest(lab, i, "net node=") for i in lab.nodes]
    routing = [latest(lab, i, "demand ") for i in lab.nodes]
    emit(stage="counters", **{k: sum(row[k] for row in reports)
         for k in ("packets", "items", "bytes", "applied", "expired", "errors", "congested", "delayed")},
         routing_frames=sum(row["control"] for row in routing),
         **{k: sum(row[k] for row in routing) for k in ("data_errors", "control_errors", "no_path", "receipts")},
         relayed=[latest(lab, r, "net node=")["forwarded"] for r in relays])
    assert sum(row["targets"] for row in routing) == total
    elapsed = time.monotonic() - started
    links = {(node, dst): latest(lab, node, f"egress dst={dst} ")
             for node in graph for dst in graph[node]}
    frames = sum(row["frames"] for row in links.values())
    volume = sum(row["bytes"] for row in links.values())
    emit(stage="links", elapsed_s=round(elapsed, 2), frames=frames, bytes=volume,
         control_pct=round(100 * sum(r["control_bytes"] for r in links.values()) / volume, 2),
         mean_pps={f"{a}->{b}": round(row["frames"] / elapsed) for (a, b), row in links.items()})
    # All endpoints are still connected. Sum each daemon and its local
    # native client once, excluding the external Python test runner.
    roles = {}
    for node in range(1, lab.count + 1):
        pids = [lab.nodes[node].pid]
        if node in endpoints:
            pids.append(endpoints[node].pid)
        role = "source" if node <= sources else "relay" if node in relays else "sink"
        roles.setdefault((role, counts[node - 1]), []).append(sample(pids, None))
    for (role, names), samples in roles.items():
        emit(stage="footprint", role=role, names=names, nodes=len(samples),
             pss_kib=[row["Pss"] for row in samples], page_table_kib=[row["VmPTE"] for row in samples])
    print(f"PASS {lab.count} daemon fabric, {width * sources} unique topics, {total} remote relationships")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--tiny", action="store_true", help="pack each value into four bytes without a timestamp")
    args = parser.parse_args()
    sources, width, hot = (24, 5000, 64) if args.full else (4, 320, 8)
    clients = []
    with tempfile.TemporaryDirectory() as tmp:
        lab = Lab(Path(tmp), sources * 9 // 4 + 2)
        try:
            run(lab, sources, width, hot, args.full, clients, args.tiny)
        finally:
            for p in clients:
                p.stdin.close()
            for p in clients:
                try:
                    p.wait(timeout=15)
                except sp.TimeoutExpired:
                    p.kill()
                    p.wait()
            lab.cleanup()
