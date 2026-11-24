#!/bin/sh
# 创建日期: 2026-11-16
# 功能: 构建 shared memory 后端并运行 257/769/1025/1537 topic 扩容测试。
# 历史:
#   2026-11-16 新增评审要求的动态 topic 边界验证。

set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
BIN="$ROOT/build/bin"
TEST_BIN="$BIN/test_shm_topic_growth"
LOG_DIR="$ROOT/build/test-logs"
DAEMON_LOG="$LOG_DIR/plexusd.log"
DAEMON_PID=""

cleanup()
{
    if [ -n "$DAEMON_PID" ]; then
        kill "$DAEMON_PID" 2>/dev/null || true
        wait "$DAEMON_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

usage()
{
    echo "usage: $0" >&2
}

if [ "$#" -ne 0 ]; then
    usage
    exit 2
fi

make -C "$ROOT" clean
make -C "$ROOT" debug CC=gcc \
    CPPFLAGS='-DPLX_BACKEND=PLX_BACKEND_IO_URING' \
    CFLAGS='-std=c11 -O0 -g3 -Wall -Wextra -Wpedantic -Werror -fPIC -pthread' \
    LDFLAGS='-Wl,--fatal-warnings'

mkdir -p "$LOG_DIR"
cc -std=c11 -O2 -g -Wall -Wextra -Wpedantic -Werror -Wconversion \
    -Wsign-conversion -I"$ROOT/inc" -I"$ROOT/src" "$ROOT/test/shm_topic_growth.c" \
    -L"$ROOT/build/lib" -lplexus -Wl,-rpath,"$ROOT/build/lib" \
    -pthread -lrt -o "$TEST_BIN"

run_case()
{
    count=$1
    DAEMON_LOG="$LOG_DIR/plexusd-$count.log"
    "$BIN/plexusd" >"$DAEMON_LOG" 2>&1 &
    DAEMON_PID=$!
    for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
        if grep -q "arena ready" "$DAEMON_LOG"; then
            break
        fi
        if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
            echo "plexusd exited before arena ready for $count topics." >&2
            cat "$DAEMON_LOG" >&2
            exit 1
        fi
        sleep 0.05
    done
    if ! grep -q "arena ready" "$DAEMON_LOG"; then
        echo "timed out waiting for arena ready for $count topics." >&2
        exit 1
    fi
    if ! "$TEST_BIN" "$count" >"$LOG_DIR/test-$count.log" 2>&1; then
        echo "topic growth test failed for $count topics." >&2
        cat "$LOG_DIR/test-$count.log" >&2
        exit 1
    fi
    cat "$LOG_DIR/test-$count.log"
    kill "$DAEMON_PID" 2>/dev/null || true
    wait "$DAEMON_PID" 2>/dev/null || true
    DAEMON_PID=""
}

run_case 257
run_case 769
run_case 1025
run_case 1537
echo "shared-memory topic growth tests passed."
