#!/usr/bin/env bash
#
# 创建日期: 2026-11-10
# 功能: 启动一组或多组 perfRX/perfTX 进程，支持单进程多 topic 与多组进程并发
#       压测，并输出逐 topic、逐进程与全局汇总的对比表和各项指标。
# 历史:
#   2026-11-10 新增 perf 延迟与吞吐对比 demo 的启动脚本。
#   2026-11-11 支持 --topics 多 topic；新增 --groups 并发进程组、
#              --topics-per-group 与 --spin-us，输出多进程多 topic 汇总。
#   2026-11-16 新增 --backend/--topic-size 与 daemon 托管；每进程上限
#              1024 topic，解除 shared memory 全局 256 topic 限制。
#   2026-11-24 --topic-size 下限改为读取 perfTX --print-topic-size-min，
#              由 shm_protocol.h 布局决定，不再硬编码 12288。
#   2026-11-25 测量稳定性改造：新增 --repeat/--csv/--warmup-ms/--rx-idle-mode，
#              每轮独立采样并给出中位数与极差；输出环境指纹；启用 -e 与
#              pipefail；删除重复的 if/else 死分支。

# 用 sh 调用时切换到 bash：脚本使用数组与 pipefail，dash 不支持。
if [ -z "${BASH_VERSION:-}" ]; then
    exec bash "$0" "$@"
fi

set -u -e -o pipefail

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
topic_size=65536
duration=5
timeout_ms=""
spin_us=""
warmup_ms=""
rx_idle_mode=""
backend=epoll
repeat=3
csv_path=""
do_build=1
daemon_pid=""
LOG_DIR=""
keep_logs=0
rx_pids=""
tx_pids=""

usage()
{
    cat <<'EOF'
Usage: run_perf.sh [options]

  --topic NAME            single topic, 1..64 bytes
  --topics A,B,C          comma separated topics per process, up to 1024
  --groups N              concurrent TX/RX process groups, 1..32, default 1
  --topics-per-group M    auto generated topics per group, 1..1024, default 1;
                          used when --topic/--topics is not given
  --rate PPS              TX target packet rate per topic, 1..1000000, default 1000
  --size BYTES            payload bytes incl 32-byte header, 32..4096, default 256
  --topic-size BYTES      shared-memory region per topic, MIN..1073741824,
                          default 65536; MIN is derived from the
                          shm_protocol.h layout (see --print-topic-size-min)
  --backend NAME          epoll or shm, default epoll; shm requires plexusd
  --duration SEC          TX duration, 1..3600, default 5
  --timeout-ms MS         RX wait limit, 1000..3600000, default duration*1000+5000
  --spin-us US            TX tail spin window, 0..5000, default: auto-calibrated
  --warmup-ms MS          TX warm-up before timing, 0..60000, default 200
  --rx-idle-mode MODE     RX idle policy, block or spin, default block
  --repeat N              independent rounds, 1..50, default 3
  --csv PATH              write machine readable per-round rows to PATH
  --no-build              skip make, use existing perf/build binaries
  -h, --help              show this help

With --groups > 1 each group publishes and subscribes on its own topic names,
suffixed with ".g<N>", so groups stay isolated from each other.

Every round runs the full send/receive cycle and is reported separately; the
summary table gives the median and the min..max range over rounds. Aggregate
pps is the sum of the per-process pps, so it reflects concurrent throughput
rather than a single clock window.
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
    if [ -n "$LOG_DIR" ] && [ -d "$LOG_DIR" ]; then
        for log in "$LOG_DIR"/*.log; do
            [ -f "$log" ] || continue
            printf '\n--- %s ---\n' "$log" >&2
            cat "$log" >&2
        done
        printf 'perf: logs kept in %s\n' "$LOG_DIR" >&2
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
        --topic-size)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            topic_size=$2
            shift 2
            ;;
        --backend)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            backend=$2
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
        --warmup-ms)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            warmup_ms=$2
            shift 2
            ;;
        --rx-idle-mode)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            rx_idle_mode=$2
            shift 2
            ;;
        --repeat)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            repeat=$2
            shift 2
            ;;
        --csv)
            if [ $# -lt 2 ]; then
                usage
                exit 2
            fi
            csv_path=$2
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
        [ "$topics_per_group" -gt 1024 ]; then
    printf 'perf: --topics-per-group must be 1..1024\n' >&2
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
if ! is_uint "$topic_size" || [ "$topic_size" -lt 1 ]; then
    printf 'perf: --topic-size must be a positive integer\n' >&2
    exit 2
fi
case "$backend" in
    epoll|shm)
        ;;
    *)
        printf 'perf: --backend must be epoll or shm\n' >&2
        exit 2
        ;;
esac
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
if [ -n "$warmup_ms" ]; then
    if ! is_uint "$warmup_ms" || [ "$warmup_ms" -gt 60000 ]; then
        printf 'perf: --warmup-ms must be 0..60000\n' >&2
        exit 2
    fi
fi
if [ -n "$rx_idle_mode" ]; then
    case "$rx_idle_mode" in
        block|spin)
            ;;
        *)
            printf 'perf: --rx-idle-mode must be block or spin\n' >&2
            exit 2
            ;;
    esac
fi
if ! is_uint "$repeat" || [ "$repeat" -lt 1 ] || [ "$repeat" -gt 50 ]; then
    printf 'perf: --repeat must be 1..50\n' >&2
    exit 2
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

build_topic_lists()
{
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
}

# 未显式指定 --topics-per-group 时，单组场景沿用 --topics 给出的全部 topic。
if [ "$explicit_topics" -eq 1 ] && [ "$tpg_given" -eq 0 ]; then
    topics_per_group=$(printf '%s' "$topics" | awk -F',' '{ print NF }')
fi
build_topic_lists
displayed=$(printf '%s' "$topic_lists" | sed 's/|/ | /g')

if [ "$do_build" -eq 1 ]; then
    if ! make -C "$PERF_DIR" clean; then
        printf 'perf: clean failed\n' >&2
        exit 1
    fi
    if [ "$backend" = "shm" ]; then
        if ! make -C "$PERF_DIR" \
                CPPFLAGS='-DPLX_BACKEND=PLX_BACKEND_IO_URING'; then
            printf 'perf: shared-memory build failed\n' >&2
            exit 1
        fi
    else
        if ! make -C "$PERF_DIR"; then
            printf 'perf: epoll build failed\n' >&2
            exit 1
        fi
    fi
fi
for binary in perfTX perfRX; do
    if [ ! -x "$BIN_DIR/$binary" ]; then
        printf 'perf: %s missing; run make -C %s\n' \
            "$binary" "$PERF_DIR" >&2
        exit 1
    fi
done
if [ "$backend" = "shm" ] && [ ! -x "$BIN_DIR/plexusd" ]; then
    printf 'perf: plexusd missing; run make -C %s\n' "$PERF_DIR" >&2
    exit 1
fi

# 下限由 perf 二进制按 shm_protocol.h 布局自报，脚本不再硬编码常量。
topic_size_min=$("$BIN_DIR/perfTX" --print-topic-size-min 2>/dev/null) || \
    topic_size_min=""
if [ -z "$topic_size_min" ] || ! is_uint "$topic_size_min"; then
    printf 'perf: perfTX did not report the topic size minimum\n' >&2
    exit 1
fi
if [ "$topic_size" -lt "$topic_size_min" ] || \
        [ "$topic_size" -gt 1073741824 ]; then
    printf 'perf: --topic-size must be %s..1073741824\n' "$topic_size_min" >&2
    exit 2
fi

# 环境指纹：与物理机数据对比时必须能说明这些条件。
print_environment()
{
    env_kernel=$(uname -r)
    env_cpu=$(awk -F': ' '/^model name/ { print $2; exit }' /proc/cpuinfo \
        2>/dev/null || true)
    env_nproc=$(nproc 2>/dev/null || echo unknown)
    env_governor=$(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor \
        2>/dev/null | sort -u | paste -sd, - || true)
    if [ -z "$env_governor" ]; then
        env_governor="unavailable"
    fi
    env_shm=$(df -h /dev/shm 2>/dev/null | awk 'NR == 2 { print $2 }')
    if [ -z "$env_shm" ]; then
        env_shm="unavailable"
    fi
    env_ulimit=$(ulimit -n)
    env_cpus=$(awk -F'\t' '/^Cpus_allowed_list/ { print $2 }' \
        /proc/self/status 2>/dev/null || true)
    if [ -z "$env_cpus" ]; then
        env_cpus="unknown"
    fi

    printf 'env: kernel=%s cpu="%s" nproc=%s governor=%s shm=%s ' \
        "$env_kernel" "$env_cpu" "$env_nproc" "$env_governor" "$env_shm"
    printf 'ulimit_n=%s cpus_allowed=%s\n' "$env_ulimit" "$env_cpus"
}

cleanup()
{
    for pid in $rx_pids $tx_pids; do
        if kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    if [ -n "$daemon_pid" ] && kill -0 "$daemon_pid" 2>/dev/null; then
        kill "$daemon_pid" 2>/dev/null || true
        wait "$daemon_pid" 2>/dev/null || true
    fi
    if [ -n "$LOG_DIR" ] && [ -d "$LOG_DIR" ] && [ "$keep_logs" -eq 0 ]; then
        rm -rf "$LOG_DIR" || true
    fi
}

group_topic_list()
{
    printf '%s' "$topic_lists" | awk -v n="$1" -F'|' '{ print $n }'
}

start_daemon()
{
    if [ "$backend" != "shm" ]; then
        return 0
    fi
    "$BIN_DIR/plexusd" >"$LOG_DIR/plexusd.log" 2>&1 &
    daemon_pid=$!
    wait_count=0
    while [ "$wait_count" -lt 200 ]; do
        if grep -q "arena ready" "$LOG_DIR/plexusd.log" 2>/dev/null; then
            return 0
        fi
        if ! kill -0 "$daemon_pid" 2>/dev/null; then
            fail "plexusd exited before the arena became ready"
        fi
        sleep 0.05
        wait_count=$((wait_count + 1))
    done
    fail "timed out waiting for plexusd arena"
}

stop_daemon()
{
    if [ -n "$daemon_pid" ] && kill -0 "$daemon_pid" 2>/dev/null; then
        kill "$daemon_pid" 2>/dev/null || true
        wait "$daemon_pid" 2>/dev/null || true
    fi
    daemon_pid=""
}

# 单轮：起 daemon、起 RX、等就绪、起 TX、等待结束、产出报告。
run_round()
{
    round=$1
    LOG_DIR=$(mktemp -d "${TMPDIR:-/tmp}/plexus-perf.XXXXXX") || exit 1
    rx_pids=""
    tx_pids=""
    start_daemon

    group=1
    while [ "$group" -le "$groups" ]; do
        name=$(group_topic_list "$group")
        "$BIN_DIR/perfRX" --topics "$name" --rate "$rate" --size "$size" \
            --topic-size "$topic_size" \
            --duration "$duration" --timeout-ms "$timeout_ms" \
            "${extra_rx_args[@]}" \
            >"$LOG_DIR/g${group}_rx.log" 2>&1 &
        rx_pids="$rx_pids $!"
        group=$((group + 1))
    done

    group=1
    while [ "$group" -le "$groups" ]; do
        wait_count=0
        while [ "$wait_count" -lt 200 ]; do
            if grep -q '^PERF_RX_READY ' "$LOG_DIR/g${group}_rx.log" \
                    2>/dev/null; then
                break
            fi
            if grep -q 'plx_topic_init failed' \
                    "$LOG_DIR/g${group}_rx.log" 2>/dev/null; then
                fail "perfRX group $group failed during topic init"
            fi
            if grep -q '^perfRX:' "$LOG_DIR/g${group}_rx.log" 2>/dev/null; then
                fail "perfRX group $group failed during startup"
            fi
            sleep 0.05
            wait_count=$((wait_count + 1))
        done
        group=$((group + 1))
    done

    group=1
    while [ "$group" -le "$groups" ]; do
        if ! grep -q '^PERF_RX_READY ' "$LOG_DIR/g${group}_rx.log" \
                2>/dev/null; then
            fail "perfRX group $group did not become ready"
        fi
        group=$((group + 1))
    done

    group=1
    while [ "$group" -le "$groups" ]; do
        name=$(group_topic_list "$group")
        "$BIN_DIR/perfTX" --topics "$name" --rate "$rate" --size "$size" \
            --topic-size "$topic_size" --duration "$duration" \
            "${extra_tx_args[@]}" \
            >"$LOG_DIR/g${group}_tx.log" 2>&1 &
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
        fail "perfTX failed in round $round"
    fi

    rx_status=0
    for pid in $rx_pids; do
        if ! wait "$pid"; then
            rx_status=1
        fi
    done
    rx_pids=""
    if [ "$rx_status" -ne 0 ]; then
        fail "perfRX failed in round $round"
    fi

    stop_daemon
}

extra_rx_args=()
extra_tx_args=()
if [ -n "$spin_us" ]; then
    extra_tx_args+=(--spin-us "$spin_us")
fi
if [ -n "$warmup_ms" ]; then
    extra_tx_args+=(--warmup-ms "$warmup_ms")
fi
if [ -n "$rx_idle_mode" ]; then
    extra_rx_args+=(--rx-idle-mode "$rx_idle_mode")
fi

print_environment
printf 'config: backend=%s groups=%s topics="%s" rate=%spps/topic ' \
    "$backend" "$groups" "$displayed" "$rate"
printf 'size=%sB topic_size=%sB duration=%ss timeout_ms=%s ' \
    "$size" "$topic_size" "$duration" "$timeout_ms"
printf 'repeat=%s warmup_ms=%s rx_idle_mode=%s spin_us=%s\n' \
    "$repeat" "${warmup_ms:-default}" \
    "${rx_idle_mode:-default}" "${spin_us:-auto}"

ROUND_METRICS_FILE=""
trap 'cleanup; if [ -n "$ROUND_METRICS_FILE" ]; then rm -f "$ROUND_METRICS_FILE"; fi' EXIT
ROUND_METRICS_FILE=$(mktemp "${TMPDIR:-/tmp}/plexus-perf-metrics.XXXXXX") || \
    exit 1
if [ -n "$csv_path" ]; then
    # 表头只在文件不存在或为空时写一次，便于同一路径跨速率档追加。
    if [ ! -s "$csv_path" ]; then
        printf '%s\n' \
            'backend,groups,topics_per_group,size,rate,round,duration_s,'\
'tx_packets,rx_packets,loss,pps,p50_us,p95_us,p99_us,max_us,tx_cpu_pct,rx_cpu_pct' \
            > "$csv_path" || {
            printf 'perf: cannot write CSV to %s\n' "$csv_path" >&2
            exit 1
        }
    fi
fi

cat >"$PERF_DIR/build/report.awk" <<'AWK'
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
    proc_tx_cpu[grp] = field($0, "cpu_pct");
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
    proc_rx_cpu[grp] = field($0, "cpu_pct");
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
    printf "%-4s %6s %10s %10s %10s %10s %8s %8s %8s %8s %8s %10s\n",
        "grp", "topics", "tx_pkts", "rx_pkts", "tx_pps", "rx_pps",
        "p50_us", "p99_us", "max_us", "tx_cpu%", "rx_cpu%", "verdict";
    for (grp in proc_rx_packets) {
        ok = ((proc_rx_done[grp] == 1) && (proc_rx_valid[grp] == 1) &&
              (proc_rx_gaps[grp] + 0 == 0) && (proc_rx_bad[grp] + 0 == 0) &&
              (proc_tx_errors[grp] + 0 == 0) &&
              (proc_tx_packets[grp] + 0) == (proc_rx_packets[grp] + 0)) ? "pass" : "FAIL";
        if (ok != "pass") {
            failures++;
        }
        printf "%-4s %6s %10s %10s %10s %10s %8s %8s %8s %8.1f %8.1f %10s\n",
            grp, proc_rx_topics[grp], proc_tx_packets[grp],
            proc_rx_packets[grp], proc_tx_pps[grp], proc_rx_pps[grp],
            proc_rx_p50[grp], proc_rx_p99[grp], proc_rx_max[grp],
            proc_tx_cpu[grp] + 0, proc_rx_cpu[grp] + 0, ok;
    }

    total_tx = 0;
    total_rx = 0;
    total_bytes = 0;
    total_err = 0;
    total_gaps = 0;
    total_bad = 0;
    total_tx_cpu = 0;
    total_rx_cpu = 0;
    total_pps = 0;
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
        total_tx_cpu += proc_tx_cpu[grp] + 0;
        total_rx_cpu += proc_rx_cpu[grp] + 0;
        total_pps += proc_rx_pps[grp] + 0;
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
    printf "%-24s %14.1f\n", "aggregate_rx_pps", total_pps;
    printf "%-24s %13.1f%%\n", "tx_cpu_pct", total_tx_cpu;
    printf "%-24s %13.1f%%\n", "rx_cpu_pct", total_rx_cpu;
    printf "RX latency (us) worst-of-processes: min=%d avg=%.3f p50=%d p95=%d p99=%d max=%d\n",
        g_min, g_avg, g_p50, g_p95, g_p99, g_max;

    printf "ROUND_METRICS tx_packets=%d rx_packets=%d loss=%d pps=%.3f " \
        "p50_us=%d p95_us=%d p99_us=%d max_us=%d tx_cpu_pct=%.3f rx_cpu_pct=%.3f\n",
        total_tx, total_rx, total_tx - total_rx, total_pps,
        g_p50, g_p95, g_p99, g_max, total_tx_cpu, total_rx_cpu;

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

cat >"$PERF_DIR/build/summary.awk" <<'AWK'
{
    rows++;
    for (i = 1; i <= NF; i++) {
        split($i, kv, "=");
        value[kv[1], rows] = kv[2] + 0;
    }
}

function median(key,    i, j, t, n, v) {
    n = 0;
    for (i = 1; i <= rows; i++) {
        n++;
        v[n] = value[key, i];
    }
    for (i = 2; i <= n; i++) {
        t = v[i];
        j = i - 1;
        while (j >= 1 && v[j] > t) {
            v[j + 1] = v[j];
            j--;
        }
        v[j + 1] = t;
    }
    if (n == 0) {
        return 0;
    }
    if (n % 2 == 1) {
        return v[(n + 1) / 2];
    }
    return (v[n / 2] + v[n / 2 + 1]) / 2;
}

function minimum(key,    i, best) {
    best = value[key, 1];
    for (i = 2; i <= rows; i++) {
        if (value[key, i] < best) {
            best = value[key, i];
        }
    }
    return best;
}

function maximum(key,    i, best) {
    best = value[key, 1];
    for (i = 2; i <= rows; i++) {
        if (value[key, i] > best) {
            best = value[key, i];
        }
    }
    return best;
}

END {
    keys = "pps p50_us p95_us p99_us max_us loss tx_cpu_pct rx_cpu_pct";
    n = split(keys, parts, " ");
    printf "\n=== repeat summary (%d round(s)) ===\n", rows;
    printf "%-12s %12s %12s %12s %14s\n", "metric", "median", "min", "max", "range";
    for (i = 1; i <= n; i++) {
        key = parts[i];
        med = median(key);
        lo = minimum(key);
        hi = maximum(key);
        printf "%-12s %12.3f %12.3f %12.3f %14.3f\n", key, med, lo, hi, hi - lo;
    }
}
AWK

round=1
while [ "$round" -le "$repeat" ]; do
    run_round "$round"
    printf '\n########## round %d/%d ##########\n' "$round" "$repeat"
    round_status=0
    awk -f "$PERF_DIR/build/report.awk" "$LOG_DIR"/g*_tx.log \
        "$LOG_DIR"/g*_rx.log > "$LOG_DIR/report.txt" 2>&1 || round_status=$?
    cat "$LOG_DIR/report.txt"
    if [ "$round_status" -ne 0 ]; then
        keep_logs=1
        printf 'perf: comparison failed in round %d\n' "$round" >&2
        exit 1
    fi
    grep '^ROUND_METRICS ' "$LOG_DIR/report.txt" >> "$ROUND_METRICS_FILE" || {
        printf 'perf: round %d produced no metrics\n' "$round" >&2
        exit 1
    }
    if [ -n "$csv_path" ]; then
        csv_row=$(awk -v tag="$backend" -v grp="$groups" \
            -v tpg="$topics_per_group" -v bytes="$size" -v pps="$rate" \
            -v rnd="$round" -v dur="$duration" '
            function field(line, key,    i, n, parts, prefix) {
                prefix = key "=";
                n = split(line, parts, " ");
                for (i = 1; i <= n; i++) {
                    if (index(parts[i], prefix) == 1) {
                        return substr(parts[i], length(prefix) + 1);
                    }
                }
                return "0";
            }
            /^ROUND_METRICS / {
                printf "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n",
                    tag, grp, tpg, bytes, pps, rnd, dur,
                    field($0, "tx_packets"), field($0, "rx_packets"),
                    field($0, "loss"), field($0, "pps"),
                    field($0, "p50_us"), field($0, "p95_us"),
                    field($0, "p99_us"), field($0, "max_us"),
                    field($0, "tx_cpu_pct"), field($0, "rx_cpu_pct");
            }' "$LOG_DIR/report.txt")
        if [ -z "$csv_row" ]; then
            printf 'perf: round %d produced no CSV row\n' "$round" >&2
            exit 1
        fi
        printf '%s\n' "$csv_row" >> "$csv_path" || {
            printf 'perf: cannot append to CSV %s\n' "$csv_path" >&2
            exit 1
        }
        printf 'perf: CSV row written (round %d)\n' "$round"
    fi
    rm -rf "$LOG_DIR" || true
    LOG_DIR=""
    round=$((round + 1))
done

awk -f "$PERF_DIR/build/summary.awk" "$ROUND_METRICS_FILE"

printf '\nperf comparison passed (%d round(s)); logs removed\n' "$repeat"
keep_logs=0
