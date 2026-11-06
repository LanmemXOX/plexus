#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
BIN="$ROOT/build/bin"
RX_LOG="$ROOT/build/procRX.log"
TX_LOG="$ROOT/build/procTX.log"
RX_PID=""

for executable in procRX procTX; do
    if [ ! -x "$BIN/$executable" ]; then
        echo "Missing $BIN/$executable; run make clean && make debug first." >&2
        exit 1
    fi
done

cleanup() {
    if [ -n "$RX_PID" ]; then
        kill "$RX_PID" 2>/dev/null || true
        wait "$RX_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

# RX 的 bind 和 epoll_ctl 已在 plx_subscribe 中同步完成，无 daemon 注册步骤。
"$BIN/procRX" >"$RX_LOG" 2>&1 &
RX_PID=$!
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
    if grep -q "subscribed to" "$RX_LOG"; then
        break
    fi
    if ! kill -0 "$RX_PID" 2>/dev/null; then
        echo "procRX exited before subscription became ready." >&2
        cat "$RX_LOG" >&2
        exit 1
    fi
    sleep 0.05
done
if ! grep -q "subscribed to" "$RX_LOG"; then
    echo "Timed out waiting for procRX subscription." >&2
    exit 1
fi

# TX 退出后等待 RX 回调完成；退出码会校验 topic、长度和 payload。
"$BIN/procTX" >"$TX_LOG" 2>&1
set +e
wait "$RX_PID"
RX_STATUS=$?
set -e
RX_PID=""

cat "$RX_LOG"
cat "$TX_LOG"
if [ "$RX_STATUS" -ne 0 ]; then
    echo "procRX failed with status $RX_STATUS." >&2
    exit "$RX_STATUS"
fi
echo "Plexus direct-delivery demo passed."
