"""Linux PSS deltas for a daemon, one native publisher and one wildcard receiver."""
import argparse
import json
import os
from pathlib import Path
import select
import subprocess as sp
import tempfile
import time

from cluster import BUILD, ROOT, Lab


def step(proc, command=None):
    if command:
        print(command, file=proc.stdin, flush=True)
    assert select.select([proc.stdout], [], [], 90)[0], (proc.pid, command)
    assert proc.stdout.readline().strip() == "ok", (proc.pid, command, proc.poll())


def snapshot(lab, late, stage, baseline=None):
    time.sleep(0.075)
    daemon = lab.nodes[1]
    memory = []
    for proc in (daemon, *lab.clients):
        lines = Path(f"/proc/{proc.pid}/smaps_rollup").read_text().splitlines()[1:]
        values = {row.split(":")[0]: int(row.split()[1]) for row in lines}
        memory.append([values[key] for key in ("Pss", "Pss_Anon", "Pss_Shmem", "Pss_File")])
    fds = Path(f"/proc/{daemon.pid}/fd")
    meta = next(f.stat() for f in fds.iterdir() if "memfd:plx-meta" in os.readlink(f))
    arena = Path(f"/dev/shm/plx-{os.getuid()}-arena-v29-{lab.tag}1").stat()
    total = [sum(col) for col in zip(*memory)]
    print(json.dumps(dict(stage=stage, late=late, pss_kib=total, per_process=memory,
                          delta_kib=total[0] - (baseline[0] if baseline else total[0]),
                          arena=arena.st_blocks * 512, meta=meta.st_blocks * 512)), flush=True)
    return total[0], meta.st_blocks * 512


def run(directory, program, late, topics):
    lab = Lab(directory, 1)
    try:
        lab.start(1, config="off", extra=["arena-bytes 1073741824", "client-topics 65536"])
        for _ in range(2):
            proc = sp.Popen([program], env=lab.env(1), stdin=sp.PIPE, stdout=sp.PIPE, text=True)
            lab.clients.append(proc)
            step(proc)
        tx, rx = lab.clients
        baseline = snapshot(lab, late, "open")
        # No client has requested a mapping. The 4096 reserved connection
        # indices must not imply physical allocation for idle connections.
        assert baseline[1] <= 4 * os.sysconf("SC_PAGE_SIZE"), baseline
        if late:
            step(tx, "p")
            snapshot(lab, late, "pub only", baseline)
        step(rx, "l" if late else "s")
        step(tx, "p")
        step(rx, "r")
        _, metadata = snapshot(lab, late, "published and received", baseline)
        if os.sysconf("SC_PAGE_SIZE") == 4096:
            # One directory row, one connection segment and one <= 16 B name.
            # Allow for the ends of the sparse name classes and partial pages.
            assert metadata - baseline[1] <= topics * (64 + 24 + 16) + 8 * 4096
        step(tx, "c")
        step(rx, "a")
        step(tx, "w")
        snapshot(lab, late, "after SET", baseline)
    finally:
        lab.cleanup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--full", action="store_true", help="fill all 65536 slots, then check overflow and last SET")
    full = parser.parse_args().full
    flags = ["-DPLX_TEST_FULL_DIRECTORY"] if full else []
    with tempfile.TemporaryDirectory() as tmp:
        program = Path(tmp) / "memory_client"
        sp.run(["cc", "-Wall", "-Wextra", "-Werror", "-O2", "-std=c11", *flags,
                "-I", ROOT / "inc", ROOT / "tests/memory_client.c", "-L", BUILD / "lib",
                f"-Wl,-rpath,{BUILD / 'lib'}", "-lplexus", "-o", program], check=True)
        for late in (False, True):
            run(Path(tmp), program, late, 65536 if full else 20000)
