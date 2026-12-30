#!/bin/sh
export PLX_INSTANCE="demo_$$"
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
BIN="$ROOT/build/bin"
DAEMON_LOG="$ROOT/build/plexusd.log"
RX_LOG="$ROOT/build/procRX.log"
TX_LOG="$ROOT/build/procTX.log"
DAEMON_PID=""
RX_PID=""

for executable in plexusd procRX procTX; do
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
    if [ -n "$DAEMON_PID" ]; then
        kill "$DAEMON_PID" 2>/dev/null || true
        wait "$DAEMON_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

# daemon 只创建全局 arena 并处理 topic_init，不转发任何业务消息。
"$BIN/plexusd" >"$DAEMON_LOG" 2>&1 &
DAEMON_PID=$!
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
    if grep -q "arena ready" "$DAEMON_LOG"; then
        break
    fi
    if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
        echo "plexusd exited before the arena became ready." >&2
        cat "$DAEMON_LOG" >&2
        exit 1
    fi
    sleep 0.05
done
if ! grep -q "arena ready" "$DAEMON_LOG"; then
    echo "Timed out waiting for plexusd arena." >&2
    exit 1
fi

# RX 先初始化两个固定大小的 topic 并注册订阅，避免 TX 发布时还没有读者。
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

# TX 对两个 topic 重复初始化同一大小是幂等操作，随后直接写 daemon 分配的 ring。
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
echo "Plexus demo passed."
