#!/usr/bin/env bash
#
# 创建日期: 2026-11-10
# 功能: 启动一组或多组 perfRX/perfTX 进程，支持单进程多 topic 与多组进程并发
#       压测，并输出逐 topic、逐进程与全局汇总的对比表和各项指标。
# 历史:
#   2026-11-10 新增 perf 延迟与吞吐对比 demo 的启动脚本。
#   2026-11-11 支持 --topics 多 topic；新增 --groups 并发进程组、
#              --topics-per-group 与 --spin-us，输出多进程多 topic 汇总。

set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PERF_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
BIN_DIR="$PERF_DIR/build/bin"

topic=""
topics="perf.demo"
explicit_topics=0
tpg_given=0
groups=1
topics_per_group=1
rate=1000
size=256
duration=5
timeout_ms=""
spin_us=""
do_build=1

usage()
{
    cat <<'EOF'
Usage: run_perf.sh [options]

  --topic NAME            single topic, 1..64 bytes
  --topics A,B,C          comma separated topics per process, up to 256
  --groups N              concurrent TX/RX process groups, 1..32, default 1
  --topics-per-group M    auto generated topics per group, 1..256, default 1;
                          used when --topic/--topics is not given
  --rate PPS              TX target packet rate per topic, 1..1000000, default 1000
  --size BYTES            payload bytes incl 32-byte header, 32..4096, default 256
  --duration SEC          TX duration, 1..3600, default 5
  --timeout-ms MS         RX wait limit, 1000..3600000, default duration*1000+5000
  --spin-us US            TX tail spin window, 0..5000, default: auto-calibrated
  --no-build              skip make, use existing perf/build binaries
  -h, --help              show this help

With --groups > 1 each group publishes and subscribes on its own topic names,
suffixed with ".g<N>", so groups stay isolated from each other.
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
    for log in "$LOG_DIR"/*.log; do
        [ -f "$log" ] || continue
        printf '\n--- %s ---\n' "$log" >&2
        cat "$log" >&2
    done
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
            explicit_topics=1
            shift 2
            ;;
        --topics)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            topics=$2
            explicit_topics=1
            shift 2
            ;;
        --groups)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            groups=$2
            shift 2
            ;;
        --topics-per-group)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            topics_per_group=$2
            tpg_given=1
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
        --spin-us)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            spin_us=$2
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

if ! is_uint "$groups" || [ "$groups" -lt 1 ] || [ "$groups" -gt 32 ]; then
    printf 'perf: --groups must be 1..32\n' >&2
    exit 2
fi
if ! is_uint "$topics_per_group" || [ "$topics_per_group" -lt 1 ] || \
        [ "$topics_per_group" -gt 256 ]; then
    printf 'perf: --topics-per-group must be 1..256\n' >&2
    exit 2
fi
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
if [ -n "$spin_us" ]; then
    if ! is_uint "$spin_us" || [ "$spin_us" -gt 5000 ]; then
        printf 'perf: --spin-us must be 0..5000\n' >&2
        exit 2
    fi
fi
if [ -n "$topic" ]; then
    if [ "${#topic}" -lt 1 ] || [ "${#topic}" -gt 64 ]; then
        printf 'perf: --topic must be 1..64 bytes\n' >&2
        exit 2
    fi
    topics=$topic
fi

# 按组生成 topic 列表：显式 topic 时多组各自加 ".g<N>" 后缀，否则自动编号。
# 每组一个 TX 进程与一个 RX 进程，多组之间并行压测，互不干扰。
build_topic_list()
{
    list=""
    slot=1
    while [ "$slot" -le "$topics_per_group" ]; do
        if [ "$explicit_topics" -eq 1 ]; then
            base=$(awk -v list="$topics" -v n="$slot" 'BEGIN {
                tot = split(list, parts, ",");
                print parts[(n - 1) % tot + 1];
            }')
            if [ "$groups" -gt 1 ]; then
                name="${base}.g$1"
            else
                name="$base"
            fi
        else
            name="perf.g$1t$slot"
        fi
        if [ -n "$list" ]; then
            list="$list,"
        fi
        list="${list}${name}"
        slot=$((slot + 1))
    done
    printf '%s' "$list"
}

topic_lists=""
group=1
while [ "$group" -le "$groups" ]; do
    group_list=$(build_topic_list "$group")
    if [ -n "$topic_lists" ]; then
        topic_lists="$topic_lists|"
    fi
    topic_lists="${topic_lists}${group_list}"
    group=$((group + 1))
done

group_topic_list()
{
    printf '%s' "$topic_lists" | awk -v n="$1" -F'|' '{ print $n }'
}

# 未显式指定 --topics-per-group 时，单组场景沿用 --topics 给出的全部 topic。
if [ "$explicit_topics" -eq 1 ] && [ "$tpg_given" -eq 0 ]; then
    topics_per_group=$(printf '%s' "$topics" | awk -F',' '{ print NF }')
    topic_lists=""
    group=1
    while [ "$group" -le "$groups" ]; do
        group_list=$(build_topic_list "$group")
        if [ -n "$topic_lists" ]; then
            topic_lists="$topic_lists|"
        fi
        topic_lists="${topic_lists}${group_list}"
        group=$((group + 1))
    done
fi

if [ "$explicit_topics" -eq 0 ]; then
    displayed=$(printf '%s' "$topic_lists" | sed 's/|/ | /g')
else
    displayed=$(printf '%s' "$topic_lists" | sed 's/|/ | /g')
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
keep_logs=0
rx_pids=""
tx_pids=""

cleanup()
{
    for pid in $rx_pids $tx_pids; do
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null
            wait "$pid" 2>/dev/null
        fi
    done
    if [ "$keep_logs" -eq 0 ]; then
        rm -rf "$LOG_DIR"
    else
        printf 'perf: logs kept in %s\n' "$LOG_DIR" >&2
    fi
}
trap cleanup EXIT

group_topics()
{
    group_topic_list "$1"
}

printf 'config: groups=%s topics="%s" rate=%spps/topic size=%sB duration=%ss timeout_ms=%s\n' \
    "$groups" "$displayed" "$rate" "$size" "$duration" "$timeout_ms"

# 第一轮：并行启动所有 RX，等待全部进入就绪状态。
group=1
while [ "$group" -le "$groups" ]; do
    name=$(group_topics "$group")
    if [ -n "$spin_us" ]; then
        "$BIN_DIR/perfRX" --topics "$name" --rate "$rate" --size "$size" \
            --duration "$duration" --timeout-ms "$timeout_ms" \
            >"$LOG_DIR/g${group}_rx.log" 2>&1 &
    else
        "$BIN_DIR/perfRX" --topics "$name" --rate "$rate" --size "$size" \
            --duration "$duration" --timeout-ms "$timeout_ms" \
            >"$LOG_DIR/g${group}_rx.log" 2>&1 &
    fi
    rx_pids="$rx_pids $!"
    group=$((group + 1))
done

group=1
while [ "$group" -le "$groups" ]; do
    wait_count=0
    while [ "$wait_count" -lt 200 ]; do
        if grep -q '^PERF_RX_READY ' "$LOG_DIR/g${group}_rx.log" 2>/dev/null; then
            break
        fi
        sleep 0.05
        wait_count=$((wait_count + 1))
    done
    group=$((group + 1))
done

group=1
while [ "$group" -le "$groups" ]; do
    if ! grep -q '^PERF_RX_READY ' "$LOG_DIR/g${group}_rx.log" 2>/dev/null; then
        fail "perfRX group $group did not become ready"
    fi
    group=$((group + 1))
done

# 第二轮：并行启动所有 TX，让各组压力真正重叠。
group=1
while [ "$group" -le "$groups" ]; do
    name=$(group_topics "$group")
    if [ -n "$spin_us" ]; then
        "$BIN_DIR/perfTX" --topics "$name" --rate "$rate" --size "$size" \
            --duration "$duration" --spin-us "$spin_us" \
            >"$LOG_DIR/g${group}_tx.log" 2>&1 &
    else
        "$BIN_DIR/perfTX" --topics "$name" --rate "$rate" --size "$size" \
            --duration "$duration" \
            >"$LOG_DIR/g${group}_tx.log" 2>&1 &
    fi
    tx_pids="$tx_pids $!"
    group=$((group + 1))
done

tx_status=0
for pid in $tx_pids; do
    if ! wait "$pid"; then
        tx_status=1
    fi
done
tx_pids=""
if [ "$tx_status" -ne 0 ]; then
    fail "perfTX failed"
fi

rx_status=0
for pid in $rx_pids; do
    if ! wait "$pid"; then
        rx_status=1
    fi
done
rx_pids=""
if [ "$rx_status" -ne 0 ]; then
    fail "perfRX failed"
fi

cat >"$LOG_DIR/report.awk" <<'AWK'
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

function group_of(name,    base) {
    base = name;
    sub(/^.*\//, "", base);
    sub(/^g/, "", base);
    sub(/_.*$/, "", base);
    return base;
}

/^perf_tx_topic / {
    grp = group_of(FILENAME);
    tkey = grp ":" field($0, "topic");
    tx_packets[tkey] = field($0, "packets");
    tx_bytes[tkey] = field($0, "bytes");
    tx_errors[tkey] = field($0, "pub_errors");
    tx_end[tkey] = field($0, "end_sent");
    seen_tx[tkey] = 1;
    next;
}

/^perf_rx_topic / {
    grp = group_of(FILENAME);
    tkey = grp ":" field($0, "topic");
    rx_packets[tkey] = field($0, "packets");
    rx_bytes[tkey] = field($0, "bytes");
    rx_pps[tkey] = field($0, "actual_pps");
    rx_mbps[tkey] = field($0, "throughput_mbps");
    rx_min[tkey] = field($0, "min_latency_us");
    rx_avg[tkey] = field($0, "avg_latency_us");
    rx_p50[tkey] = field($0, "p50_latency_us");
    rx_p95[tkey] = field($0, "p95_latency_us");
    rx_p99[tkey] = field($0, "p99_latency_us");
    rx_max[tkey] = field($0, "max_latency_us");
    rx_gaps[tkey] = field($0, "seq_gaps");
    rx_order[tkey] = field($0, "out_of_order");
    rx_bad[tkey] = field($0, "malformed");
    rx_time[tkey] = field($0, "time_errors");
    rx_done[tkey] = field($0, "done");
    rx_valid[tkey] = field($0, "valid");
    seen_rx[tkey] = 1;
    next;
}

/^perf_tx / {
    grp = group_of(FILENAME);
    proc_tx_packets[grp] = field($0, "packets");
    proc_tx_bytes[grp] = field($0, "bytes");
    proc_tx_pps[grp] = field($0, "actual_pps");
    proc_tx_mbps[grp] = field($0, "throughput_mbps");
    proc_tx_errors[grp] = field($0, "pub_errors");
    proc_tx_topics[grp] = field($0, "topics");
    next;
}

/^perf_rx / {
    grp = group_of(FILENAME);
    proc_rx_packets[grp] = field($0, "packets");
    proc_rx_bytes[grp] = field($0, "bytes");
    proc_rx_pps[grp] = field($0, "actual_pps");
    proc_rx_mbps[grp] = field($0, "throughput_mbps");
    proc_rx_min[grp] = field($0, "min_latency_us");
    proc_rx_avg[grp] = field($0, "avg_latency_us");
    proc_rx_p50[grp] = field($0, "p50_latency_us");
    proc_rx_p95[grp] = field($0, "p95_latency_us");
    proc_rx_p99[grp] = field($0, "p99_latency_us");
    proc_rx_max[grp] = field($0, "max_latency_us");
    proc_rx_gaps[grp] = field($0, "seq_gaps");
    proc_rx_bad[grp] = field($0, "malformed");
    proc_rx_done[grp] = field($0, "done");
    proc_rx_valid[grp] = field($0, "valid");
    proc_rx_topics[grp] = field($0, "topics");
    next;
}

END {
    failures = 0;
    ntopic = 0;
    for (key in seen_rx) {
        ntopic++;
    }
    for (key in seen_tx) {
        if (!(key in seen_rx)) {
            ntopic++;
        }
    }

    printf "\n=== per topic (group:topic) ===\n";
    printf "%-4s %-18s %9s %9s %7s %10s %8s %8s %8s %10s %6s %5s %5s\n",
        "grp", "topic", "tx_pkts", "rx_pkts", "loss", "rx_pps",
        "p50_us", "p95_us", "p99_us", "max_us", "gaps", "bad", "ok";
    for (key in seen_rx) {
        split(key, kv, ":");
        tp = (key in tx_packets) ? tx_packets[key] + 0 : 0;
        rp = rx_packets[key] + 0;
        loss = (tp > 0) ? tp - rp : 0;
        ok = ((key in rx_valid) && rx_valid[key] == 1 &&
              (key in rx_done) && rx_done[key] == 1 &&
              (key in rx_gaps) && rx_gaps[key] + 0 == 0 &&
              (key in rx_bad) && rx_bad[key] + 0 == 0 &&
              loss == 0) ? "yes" : "no";
        printf "%-4s %-18s %9d %9d %7d %10s %8s %8s %8s %10s %6s %5s %5s\n",
            kv[1], kv[2], tp, rp, loss, rx_pps[key], rx_p50[key],
            rx_p95[key], rx_p99[key], rx_max[key], rx_gaps[key],
            rx_bad[key], ok;
    }

    printf "\n=== per process ===\n";
    printf "%-4s %6s %10s %10s %10s %10s %8s %8s %8s %10s\n",
        "grp", "topics", "tx_pkts", "rx_pkts", "tx_pps", "rx_pps",
        "p50_us", "p99_us", "max_us", "verdict";
    for (grp in proc_rx_packets) {
        ok = ((proc_rx_done[grp] == 1) && (proc_rx_valid[grp] == 1) &&
              (proc_rx_gaps[grp] + 0 == 0) && (proc_rx_bad[grp] + 0 == 0) &&
              (proc_tx_errors[grp] + 0 == 0) &&
              (proc_tx_packets[grp] + 0) == (proc_rx_packets[grp] + 0)) ? "pass" : "FAIL";
        if (ok != "pass") {
            failures++;
        }
        printf "%-4s %6s %10s %10s %10s %10s %8s %8s %8s %10s\n",
            grp, proc_rx_topics[grp], proc_tx_packets[grp],
            proc_rx_packets[grp], proc_tx_pps[grp], proc_rx_pps[grp],
            proc_rx_p50[grp], proc_rx_p99[grp], proc_rx_max[grp], ok;
    }

    total_tx = 0;
    total_rx = 0;
    total_bytes = 0;
    total_err = 0;
    total_gaps = 0;
    total_bad = 0;
    g_min = 1e18;
    g_max = 0;
    g_p99 = 0;
    g_p95 = 0;
    g_p50 = 0;
    weighted = 0;
    for (grp in proc_rx_packets) {
        total_tx += proc_tx_packets[grp] + 0;
        total_rx += proc_rx_packets[grp] + 0;
        total_bytes += proc_rx_bytes[grp] + 0;
        total_err += proc_tx_errors[grp] + 0;
        total_gaps += proc_rx_gaps[grp] + 0;
        total_bad += proc_rx_bad[grp] + 0;
        if (proc_rx_min[grp] + 0 < g_min) {
            g_min = proc_rx_min[grp] + 0;
        }
        if (proc_rx_max[grp] + 0 > g_max) {
            g_max = proc_rx_max[grp] + 0;
        }
        if (proc_rx_p99[grp] + 0 > g_p99) {
            g_p99 = proc_rx_p99[grp] + 0;
        }
        if (proc_rx_p95[grp] + 0 > g_p95) {
            g_p95 = proc_rx_p95[grp] + 0;
        }
        if (proc_rx_p50[grp] + 0 > g_p50) {
            g_p50 = proc_rx_p50[grp] + 0;
        }
        weighted += (proc_rx_avg[grp] + 0) * (proc_rx_packets[grp] + 0);
    }
    g_avg = (total_rx > 0) ? weighted / total_rx : 0;

    printf "\n=== aggregate (%d process groups, %d topics) ===\n", length(proc_rx_packets), ntopic;
    printf "%-24s %14s\n", "metric", "total";
    printf "%-24s %14d\n", "tx_packets", total_tx;
    printf "%-24s %14d\n", "rx_packets", total_rx;
    printf "%-24s %14d\n", "loss", total_tx - total_rx;
    printf "%-24s %14d\n", "rx_bytes", total_bytes;
    printf "%-24s %14d\n", "tx_pub_errors", total_err;
    printf "%-24s %14d\n", "seq_gaps", total_gaps;
    printf "%-24s %14d\n", "malformed", total_bad;
    printf "RX latency (us) worst-of-processes: min=%d avg=%.3f p50=%d p95=%d p99=%d max=%d\n",
        g_min, g_avg, g_p50, g_p95, g_p99, g_max;

    if (failures > 0) {
        printf "ERROR: %d process group(s) failed validation\n", failures;
        exit 3;
    }
    if (total_rx != total_tx) {
        printf "WARN: aggregate packet mismatch, tx=%d rx=%d\n", total_tx, total_rx;
    }
    exit 0;
}
AWK

awk -f "$LOG_DIR/report.awk" "$LOG_DIR"/g*_tx.log "$LOG_DIR"/g*_rx.log
report_status=$?

if [ "$report_status" -ne 0 ]; then
    keep_logs=1
    printf 'perf: comparison failed\n' >&2
    exit 1
fi

printf 'perf comparison passed; logs removed\n'
keep_logs=0
