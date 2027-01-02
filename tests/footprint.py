"""Measure the native local stack inside a temporary user cgroup, without charging Python."""
import argparse
import json
import os
from pathlib import Path
import select
from statistics import median
import subprocess as sp
import tempfile
import time

from cluster import BUILD, ROOT

# Keep the compiler and sampler outside the measured scope. The small shell
# which waits for the three processes is charged to the cgroup, not their PSS.
LAUNCH = r"""
set -eu
cd "$1"
"$2" --config local.conf >daemon.log 2>&1 &
daemon=$!
trap 'kill "$daemon" 2>/dev/null || true; wait "$daemon" || true' EXIT
./client <tx &
tx=$!
./client <rx &
rx=$!
echo "$daemon $tx $rx"
wait "$tx"
wait "$rx"
"""


DENSE = r"""
set -eu
cd "$1"
./client "$2" <admin &
admin=$!
./client "$2" <tx &
tx=$!
./client "$2" <rx &
rx=$!
echo "$admin $tx $rx"
wait "$admin"
wait "$tx"
wait "$rx"
"""


def sample(pids, group):
    totals = {}
    for pid in pids:
        for name in ("smaps_rollup", "status"):
            for line in Path(f"/proc/{pid}/{name}").read_text().splitlines():
                key = line.split(":")[0]
                if key in ("Pss", "Pss_Anon", "Pss_Shmem", "Pss_File", "VmPTE", "VmSwap", "VmSize"):
                    totals[key] = totals.get(key, 0) + int(line.split()[1])
    if group is None:
        return totals
    totals["charged"] = int((group / "memory.current").read_text()) // 1024
    totals["peak"] = int((group / "memory.peak").read_text()) // 1024
    return totals


def measure(path, proc, pipes, limit, rounds):
    def read():
        assert select.select([proc.stdout], [], [], 90)[0], "native client timeout"
        line = proc.stdout.readline()
        assert line, (proc.poll(), (path / "daemon.log").read_text()[-500:] if len(pipes) == 2 else "dense")
        return line.strip()

    def step(handle, op):
        start = time.perf_counter_ns()
        os.write(handle, op + b"\n")
        status, cpu = read().split()
        assert status == b"ok"
        return (time.perf_counter_ns() - start) / 20000, int(cpu) / 20000

    dense = len(pipes) == 3
    lines = [read() for _ in range(len(pipes) + 1)]
    assert lines.count(b"ok") == len(pipes), lines
    pids = list(map(int, next(line for line in lines if line != b"ok").split()))
    assert len(pids) == 3
    group = None
    if limit:
        groups = {Path(f"/proc/{pid}/cgroup").read_text().strip() for pid in pids}
        assert len(groups) == 1
        group = Path("/sys/fs/cgroup") / groups.pop().split("::/")[1]
        assert int((group / "memory.max").read_text()) == limit << 20
        assert int((group / "memory.swap.max").read_text()) == 0
    if not dense:
        deadline = time.monotonic() + 10
        while "arena ready" not in (path / "daemon.log").read_text():
            assert time.monotonic() < deadline, (path / "daemon.log").read_text()
            time.sleep(0.01)
    tx, rx = pipes[:2]
    baseline = sample(pids, group)
    if dense:
        step(pipes[2], b"i")
    step(rx, b"s")
    if dense:
        # Exercise the direct futex path before starting the timed batches.
        os.write(rx, b"d\n")
        assert read() == b"waiting"
        os.write(tx, b"p\n")
        assert all(read().startswith(b"ok ") for _ in range(2))
    else:
        step(tx, b"p")
    step(rx, b"r")
    active = sample(pids, group)
    times = [step(tx, b"p") + step(rx, b"r") for _ in range(rounds)]
    step(tx, b"c")
    step(rx, b"a")
    step(tx, b"w")
    final = sample(pids, group)
    events = {}
    if group:
        events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
        assert not int(events["oom"]) and not final["VmSwap"], events
    print(json.dumps(dict(dense=dense, limit_mib=limit, topics=20000, rounds=rounds, open_kib=baseline,
                          active_kib=active, final_kib=final, events=events,
                          median_ns_per_topic=dict(zip(("pub_wall", "pub_cpu", "rx_wall", "rx_cpu"),
                                                       [round(median(t), 1) for t in zip(*times)])))), flush=True)


def run(path, limit, rounds, shared):
    (path / "local.conf").write_text("network off\narena-bytes 8388608\nclient-topics 20000\n")
    flags = ["cc", "-O2", "-Wall", "-Wextra", "-Werror", "-std=c11"]
    if shared:
        flags += [ROOT / "tests/dense_client.c"]
    else:
        flags += ["-DPLX_FOOTPRINT_TIMING", "-I", ROOT / "inc", ROOT / "tests/memory_client.c",
                  "-L", BUILD / "lib", f"-Wl,-rpath,{BUILD / 'lib'}", "-lplexus"]
    sp.run([*flags, "-o", path / "client"], check=True)
    command = []
    if limit:
        command = ["systemd-run", "--user", "--scope", "--quiet", "-p", f"MemoryMax={limit}M",
                   "-p", "MemorySwapMax=0"]
    command += ["sh", "-c", DENSE if shared else LAUNCH, "footprint", path, shared or BUILD / "bin/plexusd"]
    pipes = []
    proc = None
    try:
        for name in (("tx", "rx", "admin") if shared else ("tx", "rx")):
            os.mkfifo(path / name)
            pipes.append(os.open(path / name, os.O_RDWR))
        proc = sp.Popen(command, env=dict(os.environ, PLX_INSTANCE=f"limit{os.getpid()}"),
                        stdout=sp.PIPE, bufsize=0)
        measure(path, proc, pipes, limit, rounds)
    finally:
        for fd in pipes:
            os.close(fd)
        if proc is not None:
            proc.wait(timeout=30)
    assert proc.returncode == 0, proc.returncode


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mib", type=int, choices=(0, 32, 64, 128), default=64,
                        help="use 0 for a smoke test without systemd or a memory cap")
    parser.add_argument("--rounds", type=int, choices=range(1, 201), default=21, metavar="1..200")
    parser.add_argument("--dense", action="store_true", help="run the standalone static layout experiment")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        if args.dense:
            with tempfile.NamedTemporaryFile(dir="/dev/shm") as shared:
                run(Path(tmp), args.mib, args.rounds, shared.name)
        else:
            run(Path(tmp), args.mib, args.rounds, None)
