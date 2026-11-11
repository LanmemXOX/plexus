#!/usr/bin/env bash
#
# 创建日期: 2026-11-10
# 功能: 启动 perfRX 与 perfTX，传入包速和包长，并输出延迟/吞吐对比表。
# 历史:
#   2026-11-10 新增 perf 延迟与吞吐对比 demo 的启动脚本。

set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PERF_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
BIN_DIR="$PERF_DIR/build/bin"

topic="perf.demo"
rate=1000
size=256
duration=5
timeout_ms=""
do_build=1

usage()
{
    cat <<'EOF'
Usage: run_perf.sh [options]

  --topic NAME        topic, 1..64 bytes, default perf.demo
  --rate PPS          TX target packet rate, 1..1000000, default 1000
  --size BYTES        payload bytes including 32-byte header, 32..4096, default 256
  --duration SEC      TX duration, 1..3600, default 5
  --timeout-ms MS     RX wait limit, 1000..3600000, default duration*1000+5000
  --no-build          skip make, use existing perf/build binaries
  -h, --help          show this help
EOF
}

is_uint()
{
    case "$1" in
        ''|*[!0-9]*)
            return 1
            ;;
        *)
            return 0
            ;;
    esac
}

fail()
{
    printf 'perf: %s\n' "$1" >&2
    if [ -f "$rx_log" ]; then
        printf '\n--- perfRX log ---\n' >&2
        cat "$rx_log" >&2
    fi
    if [ -f "$tx_log" ]; then
        printf '\n--- perfTX log ---\n' >&2
        cat "$tx_log" >&2
    fi
    keep_logs=1
    exit 1
}

while [ $# -gt 0 ]; do
    case "$1" in
        --topic)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            topic=$2
            shift 2
            ;;
        --rate)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            rate=$2
            shift 2
            ;;
        --size)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            size=$2
            shift 2
            ;;
        --duration)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            duration=$2
            shift 2
            ;;
        --timeout-ms)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            timeout_ms=$2
            shift 2
            ;;
        --no-build)
            do_build=0
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            printf 'perf: unknown option %s\n' "$1" >&2
            usage
            exit 2
            ;;
    esac
done

if ! is_uint "$rate" || [ "$rate" -lt 1 ] || [ "$rate" -gt 1000000 ]; then
    printf 'perf: --rate must be 1..1000000\n' >&2
    exit 2
fi
if ! is_uint "$size" || [ "$size" -lt 32 ] || [ "$size" -gt 4096 ]; then
    printf 'perf: --size must be 32..4096\n' >&2
    exit 2
fi
if ! is_uint "$duration" || [ "$duration" -lt 1 ] || [ "$duration" -gt 3600 ]; then
    printf 'perf: --duration must be 1..3600\n' >&2
    exit 2
fi
if [ -z "$timeout_ms" ]; then
    timeout_ms=$((duration * 1000 + 5000))
    if [ "$timeout_ms" -gt 3600000 ]; then
        timeout_ms=3600000
    fi
fi
if ! is_uint "$timeout_ms" || [ "$timeout_ms" -lt 1000 ] || \
        [ "$timeout_ms" -gt 3600000 ]; then
    printf 'perf: --timeout-ms must be 1000..3600000\n' >&2
    exit 2
fi
if [ "${#topic}" -lt 1 ] || [ "${#topic}" -gt 64 ]; then
    printf 'perf: --topic must be 1..64 bytes\n' >&2
    exit 2
fi

if [ "$do_build" -eq 1 ]; then
    if ! make -C "$PERF_DIR"; then
        printf 'perf: build failed\n' >&2
        exit 1
    fi
fi
if [ ! -x "$BIN_DIR/perfTX" ] || [ ! -x "$BIN_DIR/perfRX" ]; then
    printf 'perf: binaries missing; run make -C %s\n' "$PERF_DIR" >&2
    exit 1
fi

LOG_DIR=$(mktemp -d "${TMPDIR:-/tmp}/plexus-perf.XXXXXX") || exit 1
rx_log="$LOG_DIR/perf_rx.log"
tx_log="$LOG_DIR/perf_tx.log"
rx_pid=""
keep_logs=0

cleanup()
{
    if [ -n "$rx_pid" ] && kill -0 "$rx_pid" 2>/dev/null; then
        kill "$rx_pid" 2>/dev/null
        wait "$rx_pid" 2>/dev/null
    fi
    if [ "$keep_logs" -eq 0 ]; then
        rm -rf "$LOG_DIR"
    fi
}
trap cleanup EXIT

printf 'config: topic=%s rate=%s size=%s duration=%s timeout_ms=%s\n' \
    "$topic" "$rate" "$size" "$duration" "$timeout_ms"
printf 'starting perfRX...\n'

"$BIN_DIR/perfRX" --topic "$topic" --rate "$rate" --size "$size" \
    --duration "$duration" --timeout-ms "$timeout_ms" >"$rx_log" 2>&1 &
rx_pid=$!

ready=0
wait_count=0
while [ "$wait_count" -lt 100 ]; do
    if grep -q '^PERF_RX_READY ' "$rx_log" 2>/dev/null; then
        ready=1
        break
    fi
    if ! kill -0 "$rx_pid" 2>/dev/null; then
        break
    fi
    sleep 0.1
    wait_count=$((wait_count + 1))
done

if [ "$ready" -ne 1 ]; then
    fail "perfRX did not become ready"
fi

printf 'starting perfTX...\n'
"$BIN_DIR/perfTX" --topic "$topic" --rate "$rate" --size "$size" \
    --duration "$duration" >"$tx_log" 2>&1
tx_status=$?

if [ "$tx_status" -ne 0 ]; then
    kill "$rx_pid" 2>/dev/null
    wait "$rx_pid" 2>/dev/null
    rx_pid=""
    fail "perfTX failed with status $tx_status"
fi

wait "$rx_pid"
rx_status=$?
rx_pid=""

if [ "$rx_status" -ne 0 ]; then
    fail "perfRX failed with status $rx_status"
fi

perf_awk_status=0
awk -v topic="$topic" -v rate="$rate" -v size="$size" \
    -v duration="$duration" -v timeout="$timeout_ms" '
function field(line, key,    i, n, parts, prefix) {
    prefix = key "=";
    n = split(line, parts, " ");
    for (i = 1; i <= n; i++) {
        if (index(parts[i], prefix) == 1) {
            return substr(parts[i], length(prefix) + 1);
        }
    }
    return "";
}
$0 ~ /^perf_tx / { tx = $0 }
$0 ~ /^perf_rx / { rx = $0 }
END {
    if (tx == "" || rx == "") {
        print "ERROR: missing perf_tx or perf_rx output";
        exit 2;
    }
    tp = field(tx, "packets");
    tb = field(tx, "bytes");
    tpps = field(tx, "actual_pps");
    tthr = field(tx, "throughput_mbps");
    tend = field(tx, "end_sent");
    terr = field(tx, "pub_errors");
    rp = field(rx, "packets");
    rb = field(rx, "bytes");
    rpps = field(rx, "actual_pps");
    rthr = field(rx, "throughput_mbps");
    rmin = field(rx, "min_latency_us");
    ravg = field(rx, "avg_latency_us");
    rp50 = field(rx, "p50_latency_us");
    rp95 = field(rx, "p95_latency_us");
    rp99 = field(rx, "p99_latency_us");
    rmax = field(rx, "max_latency_us");
    rgaps = field(rx, "seq_gaps");
    rorder = field(rx, "out_of_order");
    rbad = field(rx, "malformed");
    rtime = field(rx, "time_errors");
    rdone = field(rx, "done");
    rvalid = field(rx, "valid");
    if (tp == "" || rp == "" || rpps == "" || rthr == "" || rvalid == "") {
        print "ERROR: incomplete perf output";
        exit 2;
    }
    printf "\n=== perf comparison (topic=%s rate=%spps size=%sB duration=%ss) ===\n", topic, rate, size, duration;
    printf "%-24s %14s %14s\n", "metric", "perfTX", "perfRX";
    printf "%-24s %14s %14s\n", "packets", tp, rp;
    printf "%-24s %14s %14s\n", "bytes", tb, rb;
    printf "%-24s %14s %14s\n", "actual_pps", tpps, rpps;
    printf "%-24s %14s %14s\n", "throughput_mbps", tthr, rthr;
    printf "%-24s %14s %14s\n", "seq_gaps", "-", rgaps;
    printf "%-24s %14s %14s\n", "out_of_order", "-", rorder;
    printf "%-24s %14s %14s\n", "malformed", "-", rbad;
    printf "%-24s %14s %14s\n", "time_errors", "-", rtime;
    printf "%-24s %14s %14s\n", "done", "-", rdone;
    printf "%-24s %14s %14s\n", "valid", "-", rvalid;
    printf "\nRX latency (us): min=%s avg=%s p50=%s p95=%s p99=%s max=%s\n", rmin, ravg, rp50, rp95, rp99, rmax;
    if ((tpps + 0) > 0) {
        printf "actual_pps delta: %.2f%%\n", ((rpps + 0) - (tpps + 0)) / (tpps + 0) * 100;
    }
    if ((tthr + 0) > 0) {
        printf "throughput delta: %.2f%%\n", ((rthr + 0) - (tthr + 0)) / (tthr + 0) * 100;
    }
    if (tend != "1") {
        print "ERROR: perfTX end frame was not sent";
        exit 3;
    }
    if (terr != "0") {
        printf "ERROR: perfTX pub_errors=%s\n", terr;
        exit 3;
    }
    if (rdone != "1" || rvalid != "1") {
        printf "ERROR: perfRX done=%s valid=%s\n", rdone, rvalid;
        exit 3;
    }
    if ((rp + 0) != (tp + 0)) {
        printf "WARN: packet count mismatch, TX=%s RX=%s\n", tp, rp;
    }
    if ((rgaps + 0) != 0 || (rbad + 0) != 0 || (rtime + 0) != 0) {
        printf "WARN: seq_gaps=%s malformed=%s time_errors=%s\n", rgaps, rbad, rtime;
    }
    exit 0;
}' "$tx_log" "$rx_log"
perf_awk_status=$?

if [ "$perf_awk_status" -ne 0 ]; then
    keep_logs=1
    printf 'perf: comparison failed; logs kept in %s\n' "$LOG_DIR" >&2
    exit 1
fi

printf 'perf comparison passed; logs removed\n'
keep_logs=0
