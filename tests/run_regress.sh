#!/bin/sh
# 一键回归入口：构建带停顿钩子的测试库与 daemon，逐个运行回归用例。
# 任何用例失败、daemon 异常退出或回收计数缺失，都以非零状态退出。
set -u
export PLX_INSTANCE="regress_$$"

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
TESTS_DIR="$ROOT/tests"
BIN="$TESTS_DIR/build/bin"
LOG="$TESTS_DIR/build/plexusd-regress.log"
DAEMON_PID=""
FAILED=0

cleanup() {
    if [ -n "$DAEMON_PID" ]; then
        kill "$DAEMON_PID" 2>/dev/null || true
        wait "$DAEMON_PID" 2>/dev/null || true
        DAEMON_PID=""
    fi
}
trap cleanup EXIT INT TERM

make -C "$TESTS_DIR" clean >/dev/null 2>&1 || true
if ! make -C "$TESTS_DIR" CC="${CC:-gcc}" >"$TESTS_DIR/build.log" 2>&1; then
    tail -20 "$TESTS_DIR/build.log" >&2
    echo "regress: build failed" >&2
    exit 1
fi

# 纯定时任务在该实例启动 daemon 前也能完成。
timeout 5 "$BIN/regress_loop" timer-only || exit 1

PLX_TEST_REPLIES=1 "$BIN/plexusd" --client-topics 1024 >"$LOG" 2>&1 &
DAEMON_PID=$!
for _ in $(seq 1 100); do
    if grep -q "arena ready" "$LOG" 2>/dev/null; then
        break
    fi
    if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
        echo "regress: plexusd exited before arena ready" >&2
        cat "$LOG" >&2
        exit 1
    fi
    sleep 0.05
done
if ! grep -q "arena ready" "$LOG" 2>/dev/null; then
    echo "regress: plexusd not ready" >&2
    exit 1
fi

run_case() {
    name=$1
    shift
    if timeout 60 "$@" >"$TESTS_DIR/build/$name.log" 2>&1; then
        echo "PASS $name: $(tail -1 "$TESTS_DIR/build/$name.log")"
    else
        status=$?
        echo "FAIL $name (exit=$status): $(tail -3 "$TESTS_DIR/build/$name.log" | tr '\n' ' ')"
        FAILED=1
    fi
}

run_case mesh "$BIN/regress_mesh"
run_case baseline "$BIN/regress_baseline"
run_case loop "$BIN/regress_loop"
run_case segments "$BIN/regress_segments"
run_case review "$BIN/regress_review"
run_case shutdown python3 -B "$TESTS_DIR/shutdown.py" "$BIN/plexusd"
run_case writers_tiny_recovery "$BIN/regress_writers" "rg.w.tiny" tiny_recovery
run_case writers_reserved_pause "$BIN/regress_writers" "rg.w.reserved" reserved_pause
run_case writers_out_of_order "$BIN/regress_writers" "rg.w.order" out_of_order
run_case writers_kill "$BIN/regress_writers" "rg.w.kill" kill_writer
run_case writers_lengths "$BIN/regress_writers" "rg.w.len" lengths
run_case writers_last_sample "$BIN/regress_writers" "rg.w.last" last_sample
run_case writers_leak_advance "$BIN/regress_writers" "rg.w.leak" leak_advance
run_case writers_half_written "$BIN/regress_writers" "rg.w.half" half_written
run_case writers_wake_fallback "$BIN/regress_writers" "rg.w.wake" wake_fallback
run_case writers_subscribe_pending "$BIN/regress_writers" "rg.w.sub.pending" subscribe_pending
run_case writers_unpublished_reuse "$BIN/regress_writers" "rg.w.reuse" unpublished_reuse
run_case waiters "$BIN/regress_waiters" "rg.waiters" waiters 8
run_case waiters_dual "$BIN/regress_waiters" "rg.waiters" dual
run_case waiters_disconnect_dual "$BIN/regress_waiters" "rg.waiters.disconnect" disconnect_dual
run_case waiters_reentry "$BIN/regress_waiters" "rg.waiters" reentry
run_case waiters_concurrent "$BIN/regress_waiters" "rg.waiters" concurrent
run_case notify_missed_wake "$BIN/regress_notify" "rg.notify" missed_wake
run_case notify_direct_waiter "$BIN/regress_notify" "rg.direct" direct_waiter
run_case notify_no_topic "$BIN/regress_notify" "rg.notify" no_topic
run_case notify_business_error "$BIN/regress_notify" "rg.notify" business_error
run_case topic_registration "$BIN/regress_notify" "rg.register" topic_registration
run_case notify_timeout "$BIN/regress_notify" "rg.notify" timeout
run_case notify_poll_return "$BIN/regress_notify" "rg.notify" poll_return
run_case notify_slow_resubscribe "$BIN/regress_notify" "rg.notify" slow_resubscribe
run_case notify_subscription_siblings "$BIN/regress_notify" "rg.notify.siblings" subscription_siblings
run_case daemon_singleton "$BIN/regress_notify" "rg.singleton" singleton "$BIN/plexusd"

# 真实扇出：N 个独立订阅进程同步就绪后，发布者发布最终序号，
# 每个进程必须实际收到并通过完整性校验。默认 150，最多 255（给发布者预留一个连接）。
FANOUT_N=${FANOUT_N:-150}
case "$FANOUT_N" in
    ''|*[!0-9]*)
        echo "FAIL fanout_arg: FANOUT_N must be a positive integer"
        exit 1
        ;;
esac
if ! [ "$FANOUT_N" -ge 1 ] 2>/dev/null || ! [ "$FANOUT_N" -le 255 ] 2>/dev/null; then
    echo "FAIL fanout_arg: FANOUT_N out of range (1..255)"
    exit 1
fi
if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
    echo "FAIL daemon_dead: plexusd exited before fanout"
    exit 1
fi
FANOUT_DIR="$TESTS_DIR/build/fanout"
rm -rf "$FANOUT_DIR"
mkdir -p "$FANOUT_DIR"
fanout_pids=""
fanout_i=0
while [ "$fanout_i" -lt "$FANOUT_N" ]; do
    "$BIN/regress_fanout" sub "rg.fanout" "$fanout_i" 1 20000 \
        >"$FANOUT_DIR/s$fanout_i.log" 2>&1 &
    fanout_pids="$fanout_pids $!"
    fanout_i=$((fanout_i + 1))
done
ready=0
waited=0
while [ "$waited" -lt 400 ]; do
    ready=$(grep -l '^READY ' "$FANOUT_DIR"/s*.log 2>/dev/null | wc -l)
    if [ "$ready" -ge "$FANOUT_N" ]; then
        break
    fi
    sleep 0.1
    waited=$((waited + 1))
done
if [ "$ready" -lt "$FANOUT_N" ]; then
    echo "FAIL fanout_ready: ready=$ready of $FANOUT_N"
    FAILED=1
fi
if ! timeout 60 "$BIN/regress_fanout" pub "rg.fanout" 2000 2000 \
        >"$FANOUT_DIR/pub.log" 2>&1; then
    echo "FAIL fanout_pub: $(tail -2 "$FANOUT_DIR/pub.log" | tr '\n' ' ')"
    FAILED=1
fi
fanout_wait_failed=0
for pid in $fanout_pids; do
    if ! wait "$pid"; then
        fanout_wait_failed=1
    fi
done
if [ "$fanout_wait_failed" -ne 0 ]; then
    echo "FAIL fanout_exit: 至少一个订阅进程以非零状态退出"
    FAILED=1
fi
reported=$(cat "$FANOUT_DIR"/s*.log | awk '/^SUB / { c++ } END { print c+0 }')
worst_lat=$(cat "$FANOUT_DIR"/s*.log | awk '/^SUB / { for (i=1;i<=NF;i++) if ($i ~ /^max_lat_us=/) { split($i,kv,"="); if (kv[2]+0 > m) m = kv[2]+0 } } END { print m+0 }')
pub_seq=$(sed -n 's/.*final_seq=\([0-9][0-9]*\).*/\1/p' "$FANOUT_DIR/pub.log" | tail -1)
if [ -z "$pub_seq" ]; then
    echo "FAIL fanout_pub_seq: 发布者未输出 final_seq"
    FAILED=1
    pub_seq=0
fi
# 每个订阅者的 final_seq 必须与发布者一致且非空，final=1 且完整性无错。
bad=$(cat "$FANOUT_DIR"/s*.log | awk -v want="$pub_seq" '
/^SUB / {
    n++;
    final = 0; clean = 0; seq = "";
    for (i = 1; i <= NF; i++) {
        if ($i == "final=1") final = 1;
        if ($i == "integrity_errors=0") clean = 1;
        if ($i ~ /^final_seq=/) { split($i, kv, "="); seq = kv[2] }
    }
    if (!final || !clean || seq == "" || seq != want) bad++;
}
END { printf "%d %d\n", n + 0, bad + 0 }')
bad_count=$(echo "$bad" | awk '{print $2}')
if [ "$reported" -ne "$FANOUT_N" ] || [ "$bad_count" -ne 0 ]; then
    echo "FAIL fanout: n=$FANOUT_N reported=$reported bad=$bad_count pub_seq=$pub_seq"
    FAILED=1
else
    echo "PASS fanout: n=$FANOUT_N final_seq=$pub_seq all_match=1 worst_max_lat_us=$worst_lat"
fi
if ! kill -0 "$DAEMON_PID" 2>/dev/null; then
    echo "FAIL daemon_dead: plexusd exited during fanout"
    FAILED=1
fi

# 崩溃写者的 claim 必须被 daemon 回收，否则该用例的连续发布会在绕环后失败。
# daemon 每 5 秒输出一条统计，这里等待下一条统计出现再判定。
reclaim_seen=0
for _ in $(seq 1 120); do
    if grep -q "reclaimed_slots=[1-9]" "$LOG" 2>/dev/null; then
        reclaim_seen=1
        break
    fi
    sleep 0.1
done
if [ "$reclaim_seen" -ne 1 ]; then
    echo "FAIL reclaim_stat: daemon 未记录任何 claim 回收"
    FAILED=1
else
    echo "PASS reclaim_stat: $(grep -o 'reclaimed_slots=[0-9]*' "$LOG" | tail -1)"
fi

cleanup
if [ "$FAILED" -ne 0 ]; then
    echo "regress: FAILED"
    exit 1
fi
echo "regress: all passed"
exit 0
