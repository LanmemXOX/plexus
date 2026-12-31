#!/bin/sh
# Build the selected transport and run the virtual protocol checks.
# The memif PMD uses no PCI device. Each daemon has its own PLX_INSTANCE.
set -eu
cd "$(dirname "$0")/.."
mode=${1:-udp}
case "$mode" in
    udp|memif|all) ;;
    *) echo "usage: $0 [udp|memif|all]" >&2; exit 2 ;;
esac
if [ "$mode" != memif ]; then
    make -j4 debug
    PLX_BUILD=build python3 -B -u tests/cluster.py --virtual
    PLX_BUILD=build python3 -B -u tests/flow.py
    PLX_BUILD=build python3 -B -u tests/mesh.py
fi
if [ "$mode" != udp ]; then
    make -j4 dpdk
    PLX_BUILD=build-dpdk python3 -B -u tests/cluster.py --virtual --memif
    PLX_BUILD=build-dpdk python3 -B -u tests/flow.py --memif
    PLX_BUILD=build-dpdk python3 -B -u tests/mesh.py --memif
fi
