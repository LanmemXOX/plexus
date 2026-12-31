"""Stop a test daemon exactly when its network worker awaits a topic mapping."""
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

with tempfile.TemporaryDirectory() as tmp, socket.socket(type=socket.SOCK_DGRAM) as peer:
    peer.bind(("127.0.0.1", 0))
    with socket.socket(type=socket.SOCK_DGRAM) as local:
        local.bind(("127.0.0.1", 0))
        port = local.getsockname()[1]
    path = Path(tmp) / "net.conf"
    path.write_text(f"node 1 127.0.0.1 {port}\npeer 2 127.0.0.1 {peer.getsockname()[1]}\n"
                    "domain 1 1\ntopic 1 1 test\n")
    env = dict(os.environ, PLX_TEST_EXIT_DURING_MAP="1", PLX_INSTANCE=f"exit_{os.getpid()}")
    start = time.monotonic()
    subprocess.run([sys.argv[1], "--net", path], timeout=1.5, check=True, env=env)
    print(f"worker waiting for mapping, SIGTERM exit in {time.monotonic() - start:.3f}s")
