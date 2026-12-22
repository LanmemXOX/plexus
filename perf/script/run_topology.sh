#!/usr/bin/env bash
# 拓扑压测入口：多写者 / 多订阅者 / 指定 CPU 集与绑核。
# 与 run_perf.sh 的分工：run_perf.sh 负责"单写者单订阅者、多 topic 分组"的
# 常规口径；本脚本负责拓扑维度（writers/subscribers/cpus/pin），并把每个
# 订阅者进程单独写一行 CSV。
#
# 历史:
#   2026-11-26 本分支只保留共享内存后端，删除 --backend 与 epoll 构建分支；
#              daemon 托管改为无条件执行，epoll 端点 socket 清理随之删除。
#   2026-12-04 支持 --subscribers 0、--daemon-cpu 和不限速 rate，
#              用于单核 TX/RX/TX+RX 上限测试。
if [ -z "${BASH_VERSION:-}" ]; then exec bash "$0" "$@"; fi
set -u -e -o pipefail

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PERF_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
ROOT_DIR=$(CDPATH= cd -- "$PERF_DIR/.." && pwd)
BIN_DIR="$PERF_DIR/build/bin"
SHM_HEADER="$ROOT_DIR/src/lib/shm_protocol.h"

cpus=""
writers=1
subscribers=1
topics=1
pin=round-robin
rate=1000
size=256
topic_size=65536
topic_size_given=0
duration=5
timeout_ms=60000
spin_us=0
warmup_ms=200
rx_idle_mode=block
again_mode=stall
subscribe_mode=auto
daemon_cpu=""
repeat=1
csv_path=""
do_build=1
keep_logs=0
daemon_pid=""
LOG_DIR=""
cpu_list=()

usage()
{
    cat <<'EOF'
Usage: run_topology.sh [options]

  --cpus LIST               CPU set, e.g. 0 | 0,1 | 0-3; default: allowed CPUs
  --writers N               publisher processes, 1..16, default 1
  --subscribers N           subscriber processes, 0..256, default 1
  --topics N                topics per writer, default 1
  --subscribe-mode MODE     auto|all|single, default auto
  --daemon-cpu CPU          pin plexusd to one CPU (optional; default inherits)
  --pin round-robin|none    bind processes over the CPU list, default round-robin
  --rate PPS                target packets/s per writer per topic, default 1000
  --size BYTES              payload bytes, 32..4096, default 256
  --topic-size BYTES        shm arena per topic, default auto by topology
  --duration SECONDS        measurement window, default 5
  --timeout-ms MS           subscriber overall timeout, default 60000
  --spin-us US              TX hybrid-wait floor, default 0
  --warmup-ms MS            warmup window, default 200
  --rx-idle-mode MODE       block|spin, default block
  --again-mode MODE         stall|drop, default stall
  --repeat N                rounds, 1..50, default 1
  --csv PATH                append CSV rows (one per subscriber per round)
  --no-build                reuse existing binaries
  --keep-logs               keep per-process logs on success
  -h, --help                show this message

All processes of one round are launched under the same CPU set. With
--pin round-robin the i-th process (writers first, then subscribers)
is bound to cpu_list[i % len].
EOF
}

fail()
{
    printf 'perf-topology: %s\n' "$1" >&2
    exit 1
}

is_uint()
{
    case $1 in
        ''|*[!0-9]*) return 1 ;;
        *) return 0 ;;
    esac
}

cleanup()
{
    local pid
    for pid in "${tx_pids[@]:-}"; do
        kill "$pid" 2>/dev/null || true
    done
    for pid in "${rx_pids[@]:-}"; do
        kill "$pid" 2>/dev/null || true
    done
    if [ -n "$daemon_pid" ] && kill -0 "$daemon_pid" 2>/dev/null; then
        kill "$daemon_pid" 2>/dev/null || true
        wait "$daemon_pid" 2>/dev/null || true
    fi
    if [ "$keep_logs" -eq 0 ] && [ -n "$LOG_DIR" ] && [ -d "$LOG_DIR" ]; then
        rm -rf "$LOG_DIR"
    elif [ -n "$LOG_DIR" ] && [ -d "$LOG_DIR" ]; then
        printf 'perf-topology: logs kept in %s\n' "$LOG_DIR"
    fi
    LOG_DIR=""
}

tx_pids=()
rx_pids=()

while [ $# -gt 0 ]; do
    case $1 in
        --cpus) cpus=$2; shift 2 ;;
        --writers) writers=$2; shift 2 ;;
        --subscribers) subscribers=$2; shift 2 ;;
        --topics) topics=$2; shift 2 ;;
        --pin) pin=$2; shift 2 ;;
        --rate) rate=$2; shift 2 ;;
        --size) size=$2; shift 2 ;;
        --topic-size) topic_size=$2; topic_size_given=1; shift 2 ;;
        --duration) duration=$2; shift 2 ;;
        --timeout-ms) timeout_ms=$2; shift 2 ;;
        --spin-us) spin_us=$2; shift 2 ;;
        --warmup-ms) warmup_ms=$2; shift 2 ;;
        --rx-idle-mode) rx_idle_mode=$2; shift 2 ;;
        --again-mode) again_mode=$2; shift 2 ;;
        --subscribe-mode) subscribe_mode=$2; shift 2 ;;
        --daemon-cpu) daemon_cpu=$2; shift 2 ;;
        --repeat) repeat=$2; shift 2 ;;
        --csv) csv_path=$2; shift 2 ;;
        --no-build) do_build=0; shift ;;
        --keep-logs) keep_logs=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; fail "unknown option $1" ;;
    esac
done

case $pin in
    round-robin|none) ;;
    *) fail "--pin must be round-robin or none" ;;
esac
case $rx_idle_mode in
    block|spin) ;;
    *) fail "--rx-idle-mode must be block or spin" ;;
esac
case $again_mode in
    stall|drop) ;;
    *) fail "--again-mode must be stall or drop" ;;
esac
case $subscribe_mode in
    auto|all|single) ;;
    *) fail "--subscribe-mode must be auto, all or single" ;;
esac
for pair in "writers:$writers" "subscribers:$subscribers" "topics:$topics" \
            "repeat:$repeat" "rate:$rate" "size:$size" "duration:$duration" \
            "topic-size:$topic_size" "timeout-ms:$timeout_ms" \
            "spin-us:$spin_us" "warmup-ms:$warmup_ms"; do
    name=${pair%%:*}
    value=${pair#*:}
    if ! is_uint "$value"; then
        fail "--$name must be a non-negative integer"
    fi
done
if [ "$writers" -lt 1 ] || [ "$writers" -gt 16 ]; then
    fail "--writers must be 1..16"
fi
if [ "$repeat" -lt 1 ] || [ "$repeat" -gt 50 ]; then
    fail "--repeat must be 1..50"
fi
if [ "$topics" -lt 1 ] || [ "$topics" -gt 1024 ]; then
    fail "--topics must be 1..1024"
fi
if [ "$size" -lt 32 ] || [ "$size" -gt 4096 ]; then
    fail "--size must be 32..4096"
fi

# 订阅者上限来自库协议头，不在脚本里写死；库宏本身不改。
# 协议 v10 起共享订阅槽已移除，宏不存在即表示单 topic 订阅数不再受限。
shm_max_subscribers=$(awk '/^#define[ \t]+PLX_SHM_MAX_SUBSCRIBERS[ \t]+/ {
    value = $3; sub(/[uUlL]+$/, "", value); print value + 0; exit
}' "$SHM_HEADER" 2>/dev/null || true)
# awk 在宏不存在时输出空串，必须先归一化，否则 [ "" -lt 1 ] 会报整数错误并走错分支。
case "$shm_max_subscribers" in
    ''|*[!0-9]*) shm_max_subscribers=0 ;;
esac
no_slot=0
if [ "$shm_max_subscribers" -lt 1 ]; then
    no_slot=1
fi
if [ -n "$daemon_cpu" ] && ! is_uint "$daemon_cpu"; then
    fail "--daemon-cpu must be a non-negative integer"
fi
if [ "$no_slot" -eq 1 ]; then
    # v10：无槽位上限，不做任何订阅数校验；single 模式仍按 topic 数向上取整统计。
    if [ "$subscribe_mode" = "auto" ]; then
        subscribe_mode=all
    fi
    if [ "$subscribe_mode" = "single" ]; then
        subs_per_topic=$(( (subscribers + topics - 1) / topics ))
    else
        subs_per_topic=$subscribers
    fi
else
    if [ "$subscribe_mode" = "auto" ]; then
        if [ "$subscribers" -gt "$shm_max_subscribers" ]; then
            subscribe_mode=single
        else
            subscribe_mode=all
        fi
    fi
    if [ "$subscribe_mode" = "single" ]; then
        subs_per_topic=$(( (subscribers + topics - 1) / topics ))
        if [ "$subs_per_topic" -gt "$shm_max_subscribers" ]; then
            fail "--subscribers $subscribers over --topics $topics exceeds $shm_max_subscribers per topic; raise --topics or use --subscribe-mode all with <=$shm_max_subscribers"
        fi
    else
        if [ "$subscribers" -gt "$shm_max_subscribers" ]; then
            fail "--subscribe-mode all supports at most $shm_max_subscribers subscribers; use single with more topics"
        fi
        subs_per_topic=$subscribers
    fi
fi

# 拓扑默认区域大小：历史背压模型下，12512 名义值只有 2 槽；多订阅者或多写者时
# 最慢游标会把 ring 顶满，发布端持续返回旧错误 PLX_ERR_AGAIN。
# v0.1.2 起发布路径不再返回 busy，订阅者只取最新值；perf 待 v0.1.5 适配。
# 这里仍按拓扑自动放大：
#   subscribers>=2 或 writers>=2 -> 1048576（253 槽）
#   subscribers>=16             -> 4194304（1018 槽）
# 显式 --topic-size 时不改，由调用方自行负责；CSV 里记录实际值与推导槽数。
if [ "$topic_size_given" -eq 0 ]; then
    if [ "$subs_per_topic" -ge 16 ]; then
        topic_size=4194304
    elif [ "$subs_per_topic" -ge 2 ] || [ "$writers" -ge 2 ]; then
        topic_size=1048576
    else
        topic_size=65536
    fi
fi

# 单个 topic 区域上限是 PLXD_MAX_ARENA_BYTES（1 GiB），且所有 topic 的区域在同一个
# arena 里依次排布。topics 与 topic_size 同时放大时，多个区域叠加会耗尽总预算，
# 那要等运行期才由 daemon 返回 PLX_ERR_NOMEM；这里在参数阶段就拦下，避免跑到一半
# 才失败。区域大小按 daemon 的 plxd_region_layout 口径取"页对齐后的 topic_size"。
arena_max=0
if [ -f "$SHM_HEADER" ]; then
    arena_max=$(awk '/^#define[ \t]+PLXD_MAX_ARENA_BYTES[ \t]+/ {
        value = $3;
        sub(/^UINT64_C\(/, "", value);
        sub(/\)$/, "", value);
        sub(/[uUlL]+$/, "", value);
        print value + 0;
        exit
    }' "$SHM_HEADER")
fi
page_size=$(getconf PAGESIZE 2>/dev/null || echo 4096)
if ! is_uint "$page_size" || [ "$page_size" -lt 1 ]; then
    fail "cannot determine page size for the arena budget check"
fi
region_size=$(( topic_size / page_size * page_size ))
if [ $(( topic_size % page_size )) -ne 0 ]; then
    region_size=$(( region_size + page_size ))
fi
if [ "$arena_max" -le 0 ]; then
    fail "cannot read PLXD_MAX_ARENA_BYTES from $SHM_HEADER"
fi
if [ "$region_size" -gt "$arena_max" ]; then
    fail "--topic-size $topic_size exceeds PLXD_MAX_ARENA_BYTES $arena_max"
fi
if [ "$topics" -gt $(( arena_max / region_size )) ]; then
    fail "--topics $topics x ${region_size}B regions exceed PLXD_MAX_ARENA_BYTES $arena_max"
fi

# CPU 列表：默认取本进程可用集合，显式值支持 0 / 0,1 / 0-3 混合写法。
expand_cpus()
{
    local text=$1
    local part start end value
    local IFS=','
    for part in $text; do
        case $part in
            *-*)
                start=${part%%-*}
                end=${part#*-}
                if ! is_uint "$start" || ! is_uint "$end"; then
                    return 1
                fi
                if [ "$start" -gt "$end" ]; then
                    return 1
                fi
                value=$start
                while [ "$value" -le "$end" ]; do
                    printf '%s\n' "$value"
                    value=$((value + 1))
                done
                ;;
            *)
                if ! is_uint "$part"; then
                    return 1
                fi
                printf '%s\n' "$part"
                ;;
        esac
    done
}

if [ -n "$cpus" ]; then
    mapfile -t cpu_list < <(expand_cpus "$cpus") || fail "invalid --cpus $cpus"
else
    allowed=$(awk '/^Cpus_allowed_list:/ { print $2; exit }' /proc/self/status)
    mapfile -t cpu_list < <(expand_cpus "$allowed") || \
        fail "cannot parse allowed CPUs: $allowed"
    cpus=$allowed
fi
if [ "${#cpu_list[@]}" -eq 0 ]; then
    fail "CPU list is empty"
fi
if [ "$pin" = "round-robin" ] && [ "${#cpu_list[@]}" -lt 1 ]; then
    fail "--pin round-robin needs at least one CPU"
fi

cpu_text=$(printf '%s' "${cpu_list[*]}" | tr ' ' ',')

if command -v make >/dev/null 2>&1; then
    :
fi
if [ "$do_build" -eq 1 ]; then
    make -C "$PERF_DIR" clean >/dev/null 2>&1 || true
    build_log=$(mktemp "${TMPDIR:-/tmp}/plexus-topology-build.XXXXXX")
    build_status=0
    make -C "$PERF_DIR" >"$build_log" 2>&1 || build_status=$?
    if [ "$build_status" -ne 0 ]; then
        tail -20 "$build_log" >&2
        rm -f "$build_log"
        fail "build failed"
    fi
    if grep -qE ': (warning|error):' "$build_log"; then
        grep -E ': (warning|error):' "$build_log" >&2
        rm -f "$build_log"
        fail "build produced warnings"
    fi
    rm -f "$build_log"
fi
for binary in perfTX perfRX; do
    if [ ! -x "$BIN_DIR/$binary" ]; then
        fail "$BIN_DIR/$binary missing; build first or drop --no-build"
    fi
done
if [ ! -x "$BIN_DIR/plexusd" ]; then
    fail "$BIN_DIR/plexusd missing; build first or drop --no-build"
fi

# 每个 writer 都发布同一组 topic 名；默认订阅者订阅全部 topic，按 writer_id 分桶。
# 订阅进程数超过单 ring 槽位时，auto 模式改为每个订阅者只订阅一个 topic。
topic_csv=""
topic_names=()
t=0
while [ "$t" -lt "$topics" ]; do
    topic_names+=("perf.t${t}")
    if [ -z "$topic_csv" ]; then
        topic_csv="perf.t${t}"
    else
        topic_csv="$topic_csv,perf.t${t}"
    fi
    t=$((t + 1))
done

print_environment()
{
    local kernel cpu_model nproc governor shm_size ulimit_n cpus_allowed
    # 容器内通常没有 cpufreq 目录，管道会返回非零；显式容忍并标记为 unavailable。
    kernel=$(uname -r 2>/dev/null || echo unknown)
    cpu_model=$(awk -F': ' '/^model name/ { print $2; exit }' /proc/cpuinfo \
        2>/dev/null || true)
    nproc=$(nproc 2>/dev/null || echo unknown)
    governor=$(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor \
        2>/dev/null | sort -u | paste -sd, - || true)
    if [ -z "$governor" ]; then
        governor="unavailable"
    fi
    shm_size=$(df -h /dev/shm 2>/dev/null | awk 'NR == 2 { print $2 }' || true)
    if [ -z "$shm_size" ]; then
        shm_size="unavailable"
    fi
    ulimit_n=$(ulimit -n)
    cpus_allowed=$(awk -F'\t' '/^Cpus_allowed_list/ { print $2; exit }' \
        /proc/self/status 2>/dev/null || true)
    if [ -z "$cpus_allowed" ]; then
        cpus_allowed="unknown"
    fi
    printf 'env: kernel=%s cpu="%s" nproc=%s governor=%s shm=%s ulimit_n=%s cpus_allowed=%s\n' \
        "$kernel" "$cpu_model" "$nproc" "$governor" "$shm_size" \
        "$ulimit_n" "$cpus_allowed"
}

start_daemon()
{
    if [ -n "$daemon_cpu" ]; then
        taskset -c "$daemon_cpu" "$BIN_DIR/plexusd" >"$LOG_DIR/plexusd.log" 2>&1 &
    else
        "$BIN_DIR/plexusd" >"$LOG_DIR/plexusd.log" 2>&1 &
    fi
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

# 进程启动：按 pin 设置决定是否用 taskset 预先绑核，并把实际亲和性记录到日志。
# 后台 pid 通过全局 spawned_pid 返回：用 $(...) 取 pid 会让子进程挂在命令替换的
# 子 shell 下，主 shell 就无法 wait 它（报 "not a child of this shell"）。
spawned_pid=""
spawn_pinned()
{
    local slot=$1
    local role=$2
    local log=$3
    shift 3
    local cpu=""
    if [ "$pin" = "round-robin" ]; then
        cpu=${cpu_list[$((slot % ${#cpu_list[@]}))]}
        printf 'pin: role=%s cpu=%s cmd=%s\n' "$role" "$cpu" "$1" >>"$LOG_DIR/pin.log"
        taskset -c "$cpu" "$@" >"$log" 2>&1 &
    else
        printf 'pin: role=%s cpu=all cmd=%s\n' "$role" "$1" >>"$LOG_DIR/pin.log"
        "$@" >"$log" 2>&1 &
    fi
    spawned_pid=$!
}

csv_header='writer_id,subscriber_id,cpu_set,size,rate,round,duration_s'
csv_header+=",topic_size,topic_slots,again_mode,again_count,again_wait_ms"
csv_header+=",duplicates,gaps"
csv_header+=",tx_packets,rx_packets,loss,pps,p50_us,p95_us,p99_us,max_us"
csv_header+=",tx_cpu_pct,rx_cpu_pct"

if [ -n "$csv_path" ]; then
    if [ ! -s "$csv_path" ]; then
        printf '%s\n' "$csv_header" > "$csv_path" || fail "cannot write CSV $csv_path"
    fi
fi

print_environment
printf 'config: cpus=%s pin=%s writers=%s subscribers=%s topics=%s subscribe_mode=%s daemon_cpu=%s\n' \
    "$cpu_text" "$pin" "$writers" "$subscribers" "$topics" "$subscribe_mode" "${daemon_cpu:-inherit}"
printf 'config: size=%sB topic_size=%sB rate=%spps/writer/topic duration=%ss ' \
    "$size" "$topic_size" "$rate" "$duration"
printf 'repeat=%s warmup_ms=%s rx_idle_mode=%s spin_us=%s again_mode=%s\n' \
    "$repeat" "$warmup_ms" "$rx_idle_mode" "$spin_us" "$again_mode"

cleanup_stale()
{
    pkill -x perfRX 2>/dev/null || true
    pkill -x perfTX 2>/dev/null || true
    pkill -x plexusd 2>/dev/null || true
    rm -f /dev/shm/plx-* 2>/dev/null || true
    rm -f /tmp/plx-*-daemon-v*.sock /tmp/plx-*-daemon-v*.lock 2>/dev/null || true
}

trap 'cleanup' EXIT

run_round()
{
    local round=$1
    local writer_i subscriber_i slot pid index wait_count status
    local writer_pid_list=()
    local subscriber_pid_list=()
    # pin=none 时不向进程传 --cpu，否则二进制会自己再调 sched_setaffinity，
    # 让“none”变成“又绑了一次核”。空数组展开后不产生任何实参。
    local cpu_args=()
    local barrier_args=()
    local barrier_expect=$((writers + subscribers))

    LOG_DIR=$(mktemp -d "${TMPDIR:-/tmp}/plexus-topology.XXXXXX") || fail "mktemp failed"
    : >"$LOG_DIR/pin.log"
    if [ "$subscribers" -eq 0 ]; then
        # TX-only：放一个空订阅日志，避免 aggregate 的 glob 指向不存在的文件。
        : >"$LOG_DIR/s0_rx.log"
    fi
    tx_pids=()
    rx_pids=()
    start_daemon

    # 启动栅栏：所有写者与订阅者先把标签写进同一个文件，全部到齐后由最先
    # 完成登记的一方写入统一时间戳，其它进程据此对齐窗口起点。这样既不会
    # 出现「TX 早于 RX 注册、发布被静默丢弃」，也不依赖固定 sleep。
    BARRIER_FILE="$LOG_DIR/barrier.txt"
    : >"$BARRIER_FILE"
    rm -f "$BARRIER_FILE.start"
    barrier_args=(--barrier-path "$BARRIER_FILE" --barrier-expect "$barrier_expect")

    slot=0
    subscriber_i=0
    while [ "$subscriber_i" -lt "$subscribers" ]; do
        if [ "$pin" = "round-robin" ]; then
            cpu_args=(--cpu "${cpu_list[$(((writers + subscriber_i) % ${#cpu_list[@]}))]}")
        else
            cpu_args=()
        fi
        if [ "$subscribe_mode" = "single" ]; then
            sub_topic_csv=${topic_names[$((subscriber_i % topics))]}
        else
            sub_topic_csv=$topic_csv
        fi
        spawn_pinned "$((writers + subscriber_i))" "perfRX sub=$subscriber_i" \
            "$LOG_DIR/s${subscriber_i}_rx.log" \
            "$BIN_DIR/perfRX" --topics "$sub_topic_csv" --writers "$writers" \
            --subscriber-id "$subscriber_i" --rate "$rate" --size "$size" \
            --topic-size "$topic_size" --duration "$duration" \
            --timeout-ms "$timeout_ms" --warmup-ms "$warmup_ms" \
            --rx-idle-mode "$rx_idle_mode" \
            "${barrier_args[@]}" --barrier-tag "rx-$subscriber_i" \
            "${cpu_args[@]}"
        pid=$spawned_pid
        rx_pids+=("$pid")
        subscriber_pid_list+=("$pid")
        subscriber_i=$((subscriber_i + 1))
        slot=$((slot + 1))
    done

    subscriber_i=0
    for pid in "${rx_pids[@]}"; do
        wait_count=0
        while [ "$wait_count" -lt 400 ]; do
            if grep -q '^PERF_RX_READY ' "$LOG_DIR/s${subscriber_i}_rx.log" 2>/dev/null; then
                break
            fi
            if grep -qE '^perfRX:' "$LOG_DIR/s${subscriber_i}_rx.log" 2>/dev/null; then
                tail -5 "$LOG_DIR/s${subscriber_i}_rx.log" >&2
                fail "perfRX subscriber $subscriber_i failed during startup"
            fi
            sleep 0.05
            wait_count=$((wait_count + 1))
        done
        if ! grep -q '^PERF_RX_READY ' "$LOG_DIR/s${subscriber_i}_rx.log" 2>/dev/null; then
            tail -5 "$LOG_DIR/s${subscriber_i}_rx.log" >&2
            fail "perfRX subscriber $subscriber_i did not become ready"
        fi
        subscriber_i=$((subscriber_i + 1))
    done

    writer_i=0
    while [ "$writer_i" -lt "$writers" ]; do
        if [ "$pin" = "round-robin" ]; then
            cpu_args=(--cpu "${cpu_list[$((writer_i % ${#cpu_list[@]}))]}")
        else
            cpu_args=()
        fi
        spawn_pinned "$writer_i" "perfTX writer=$writer_i" \
            "$LOG_DIR/w${writer_i}_tx.log" \
            "$BIN_DIR/perfTX" --topics "$topic_csv" --writers "$writers" \
            --writer-id "$writer_i" --rate "$rate" --size "$size" \
            --topic-size "$topic_size" --duration "$duration" \
            --spin-us "$spin_us" --warmup-ms "$warmup_ms" \
            --again-mode "$again_mode" \
            "${barrier_args[@]}" --barrier-tag "tx-$writer_i" \
            "${cpu_args[@]}"
        pid=$spawned_pid
        tx_pids+=("$pid")
        writer_pid_list+=("$pid")
        writer_i=$((writer_i + 1))
    done

    # 实际 pid→cpu 映射：直接从 /proc 读亲和性，不信任配置意图。
    : >"$LOG_DIR/affinity.txt"
    writer_i=0
    for pid in "${writer_pid_list[@]}"; do
        affinity=$(awk '/^Cpus_allowed_list:/ { print $2; exit }' \
            "/proc/$pid/status" 2>/dev/null || true)
        printf 'tx %s %s\n' "$writer_i" "${affinity:-gone}" >>"$LOG_DIR/affinity.txt"
        printf 'pid=%-6s role=perfTX  writer=%-2s affinity=%-6s\n' \
            "$pid" "$writer_i" "${affinity:-gone}"
        writer_i=$((writer_i + 1))
    done
    subscriber_i=0
    for pid in "${subscriber_pid_list[@]}"; do
        affinity=$(awk '/^Cpus_allowed_list:/ { print $2; exit }' \
            "/proc/$pid/status" 2>/dev/null || true)
        printf 'rx %s %s\n' "$subscriber_i" "${affinity:-gone}" >>"$LOG_DIR/affinity.txt"
        printf 'pid=%-6s role=perfRX  sub=%-5s affinity=%-6s\n' \
            "$pid" "$subscriber_i" "${affinity:-gone}"
        subscriber_i=$((subscriber_i + 1))
    done

    status=0
    for pid in "${tx_pids[@]}"; do
        if ! wait "$pid"; then
            status=1
        fi
    done
    tx_pids=()
    if [ "$status" -ne 0 ]; then
        for writer_i in 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
            if [ -f "$LOG_DIR/w${writer_i}_tx.log" ]; then
                tail -3 "$LOG_DIR/w${writer_i}_tx.log" >&2
            fi
        done
        fail "perfTX failed in round $round"
    fi

    status=0
    for pid in "${rx_pids[@]}"; do
        if ! wait "$pid"; then
            status=1
        fi
    done
    rx_pids=()
    if [ "$status" -ne 0 ]; then
        for subscriber_i in 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
            if [ -f "$LOG_DIR/s${subscriber_i}_rx.log" ]; then
                tail -3 "$LOG_DIR/s${subscriber_i}_rx.log" >&2
            fi
        done
        fail "perfRX failed in round $round"
    fi

    stop_daemon
}

# 聚合：发布流 pps 取各 writer 之和；订阅者 pps/p99 只做 min/median/max，
# 绝不把多订阅者的 pps 相加（它们看到的是同一份发布流）。
aggregate_round()
{
    local round=$1
    awk -v round="$round" -v cpu_text="$cpu_text" \
        -v size="$size" -v rate="$rate" -v duration="$duration" \
        -v writers="$writers" -v subscribers="$subscribers" \
        -v topics="$topics" -v csv="$csv_path" -v logdir="$LOG_DIR" \
        -v affinity_file="$LOG_DIR/affinity.txt" '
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
    function median(arr, n,    i, j, t, tmp) {
        for (i = 1; i <= n; i++) {
            tmp[i] = arr[i] + 0;
        }
        for (i = 1; i <= n; i++) {
            for (j = i + 1; j <= n; j++) {
                if (tmp[j] < tmp[i]) {
                    t = tmp[i]; tmp[i] = tmp[j]; tmp[j] = t;
                }
            }
        }
        if (n % 2 == 1) {
            return tmp[(n + 1) / 2];
        }
        return (tmp[n / 2] + tmp[n / 2 + 1]) / 2.0;
    }
    function min_of(arr, n,    i, best) {
        best = arr[1] + 0;
        for (i = 2; i <= n; i++) {
            if ((arr[i] + 0) < best) {
                best = arr[i] + 0;
            }
        }
        return best;
    }
    function max_of(arr, n,    i, best) {
        best = arr[1] + 0;
        for (i = 2; i <= n; i++) {
            if ((arr[i] + 0) > best) {
                best = arr[i] + 0;
            }
        }
        return best;
    }
    # CSV 24 列：writer_id,subscriber_id,cpu_set,size,rate,round,duration_s,
    # topic_size,topic_slots,again_mode,again_count,again_wait_ms,duplicates,
    # gaps,tx_packets,rx_packets,loss,pps,p50_us,p95_us,p99_us,max_us,
    # tx_cpu_pct,rx_cpu_pct。writer 行只填发布侧，subscriber 行只填接收侧；
    # again_* 是发布侧指标，订阅者行填全部写者的合计值。duplicates 是同一
    # seq 的重复投递数，gaps 是发布端放弃过的序号数（不等于漏收）。
    function writer_csv(wid, ts, slots, am, ac, aw, packets, pps, cpu, cpuset) {
        printf "%s,,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,0,0,%d,0,0,%s,,,,,%s,\n", \
            wid, cpuset, size, rate, round, duration, ts, slots, am, \
            ac, aw, packets, pps, cpu >> csv;
    }
    function subscriber_csv(sid, ts, slots, am, ac, aw, dup, gaps, tx_total, \
                            packets, pps, p50, p95, p99, mx, cpu, cpuset, \
                            unique) {
        # loss 用去重后的唯一包数衡量；重复投递单独记在 duplicates 列，
        # 否则会把重复算成负数丢包，误导成"收得比发得多"。
        printf ",%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%d,%d,%d,%d,%d,%s,%s,%s,%s,%s,,%s\n", \
            sid, cpuset, size, rate, round, duration, ts, slots, am, \
            ac, aw, dup, gaps, tx_total, packets, tx_total - unique, pps, \
            p50, p95, p99, mx, cpu >> csv;
    }
    BEGIN {
        ntx = 0;
        nrx = 0;
        tx_total = 0;
        tx_cpu = 0;
        tx_pps = 0;
        rx_total = 0;
        rx_cpu_total = 0;
        errors = 0;
        completeness_errors = 0;
        consistency_errors = 0;
        clock_errors = 0;
        dup_total = 0;
        gaps_total = 0;
        pub_errors_total = 0;
        rx_unique_total = 0;
        again_count_total = 0;
        again_wait_total = 0.0;
        topic_size_seen = "";
        topic_slots_seen = "";
        again_mode_seen = "";
        # 读入每个进程的实际 CPU 亲和性（来自 /proc），CSV 的 cpu_set 列用它，
        # 而不是配置意图；多核时形如 "0-1"，逗号会破坏 CSV，故用分号。
        while ((getline aff_line < affinity_file) > 0) {
            n = split(aff_line, aff_parts, " ");
            if (n >= 3) {
                gsub(/,/, ";", aff_parts[3]);
                if (aff_parts[1] == "tx") {
                    tx_cpu_set[aff_parts[2]] = aff_parts[3];
                } else if (aff_parts[1] == "rx") {
                    rx_cpu_set[aff_parts[2]] = aff_parts[3];
                }
            }
        }
        close(affinity_file);
    }
    /^perf_tx / {
        p = field($0, "packets") + 0;
        pps = field($0, "actual_pps") + 0;
        c = field($0, "cpu_pct") + 0;
        wid = field($0, "writer_id");
        err = field($0, "pub_errors") + 0;
        ac = field($0, "again_count") + 0;
        aw = field($0, "again_wait_ms") + 0;
        ts = field($0, "topic_size");
        slots = field($0, "topic_slots");
        am = field($0, "again_mode");
        tx_total += p;
        tx_pps += pps;
        tx_cpu += c;
        again_count_total += ac;
        again_wait_total += aw;
        topic_size_seen = ts;
        topic_slots_seen = slots;
        again_mode_seen = am;
        ntx++;
        printf "WRITER writer_id=%s packets=%d pps=%.3f cpu=%.3f pub_errors=%d " \
            "again_count=%d again_wait_ms=%.3f slots=%s\n", \
            wid, p, pps, c, err, ac, aw, slots;
        # packets 是成功发布数（只在 PLX_OK 后自增），pub_errors 是失败尝试数，
        # 二者互斥，所以不同把 pub_errors 计入包数或 loss。
        if (err != 0) {
            pub_errors_total += err;
            if (again_mode_seen == "drop") {
                # drop 模式会主动放弃，属于预期内的非零值。
                printf "WARN writer_id=%s pub_errors=%d (again-mode=drop)\n", \
                    wid, err;
            } else {
                printf "WARN writer_id=%s pub_errors=%d (again-mode=stall, 需排查)\n", \
                    wid, err;
            }
        }
        if (csv != "") {
            writer_csv(wid, ts, slots, am, ac, aw, p, pps, c, tx_cpu_set[wid]);
        }
        next;
    }
    /^perf_rx / {
        p = field($0, "packets") + 0;
        pps = field($0, "actual_pps") + 0;
        sid = field($0, "subscriber_id");
        done = field($0, "done") + 0;
        valid = field($0, "valid") + 0;
        bad = field($0, "malformed") + 0;
        gaps = field($0, "seq_gaps") + 0;
        ooo = field($0, "out_of_order") + 0;
        dup = field($0, "duplicates") + 0;
        p50 = field($0, "p50_latency_us") + 0;
        p95 = field($0, "p95_latency_us") + 0;
        p99 = field($0, "p99_latency_us") + 0;
        mx = field($0, "max_latency_us") + 0;
        c = field($0, "cpu_pct") + 0;
        time_err = field($0, "time_errors") + 0;
        rts = field($0, "topic_size");
        rslots = field($0, "topic_slots");
        if (rts != "") { topic_size_seen = rts; }
        if (rslots != "") { topic_slots_seen = rslots; }
        rx_pps[++nrx] = pps;
        rx_p99[nrx] = p99;
        rx_cpu_total += c;
        rx_total += p;
        unique = p - dup;
        if (unique < 0) {
            unique = 0;
        }
        rx_unique_total += unique;
        dup_total += dup;
        gaps_total += gaps;
        printf "SUBSCRIBER subscriber_id=%s packets=%d unique=%d duplicates=%d " \
            "gaps=%d pps=%.3f p99=%.3f cpu=%.3f done=%d valid=%d malformed=%d ooo=%d\n", \
            sid, p, unique, dup, gaps, pps, p99, c, done, valid, bad, ooo;
        # 最新值模型允许跳过中间消息：unique != tx_total 和 gaps 都只作信息。
        # 完整性只要求收到 END、没有畸形帧；一致性只要求没有重复投递。
        if ((bad != 0) || (done != 1)) {
            completeness_errors++;
            printf "INCOMPLETE subscriber_id=%s unique=%d tx_total=%d malformed=%d done=%d\n", \
                sid, unique, tx_total, bad, done;
        }
        if (dup != 0) {
            consistency_errors++;
        }
        if (time_err != 0) {
            clock_errors++;
        }
        if (csv != "") {
            subscriber_csv(sid, rts, rslots, again_mode_seen, again_count_total, \
                again_wait_total, dup, gaps, tx_total, p, pps, p50, p95, p99, \
                mx, c, rx_cpu_set[sid], unique);
        }
        next;
    }
    /^perf_rx_topic / {
        ef = field($0, "end_frames") + 0;
        dw = field($0, "done_writers") + 0;
        expect = field($0, "writers") + 0;
        if (expect > 0 && ef < 1) {
            printf "ERROR end_frames topic=%s end_frames=%d done_writers=%d expect=%d\n", \
                field($0, "topic"), ef, dw, expect;
            errors++;
        } else if (expect > 0 && dw < expect) {
            printf "WARN end_frames topic=%s end_frames=%d done_writers=%d expect=%d (latest-value overwrite)\n", \
                field($0, "topic"), ef, dw, expect;
        }
        next;
    }
    END {
        printf "\n=== topology summary round %s ===\n", round;
        printf "stream: writers=%d topics=%d target_pps=%.0f published_pps=%.3f\n", \
            writers, topics, rate * writers * topics, tx_pps;
        if (nrx > 0) {
            printf "subscriber_pps: min=%.3f median=%.3f max=%.3f\n", \
                min_of(rx_pps, nrx), median(rx_pps, nrx), max_of(rx_pps, nrx);
            printf "subscriber_p99_us: min=%.3f median=%.3f max=%.3f\n", \
                min_of(rx_p99, nrx), median(rx_p99, nrx), max_of(rx_p99, nrx);
            printf "cpu: tx_total=%.3f%% rx_total=%.3f%% all=%.3f%% of one core\n", \
                tx_cpu, rx_cpu_total, tx_cpu + rx_cpu_total;
            printf "packets: tx_total=%d rx_per_subscriber=%d rx_unique_per_subscriber=%d loss=%d\n", \
                tx_total, rx_total / nrx, rx_unique_total / nrx, \
                tx_total - rx_unique_total / nrx;
        }
        printf "ring: topic_size=%s slots=%s again_mode=%s again_count=%.0f again_wait_ms=%.3f\n", \
            topic_size_seen, topic_slots_seen, again_mode_seen, \
            again_count_total, again_wait_total;
        printf "duplicates_total=%.0f gaps_total=%.0f pub_errors_total=%.0f\n", \
            dup_total, gaps_total, pub_errors_total;
        printf "completeness: %s (errors=%d)\n", \
            (completeness_errors > 0) ? "FAIL" : "pass", completeness_errors;
        printf "consistency: %s (errors=%d duplicates=%.0f gaps=%.0f)\n", \
            (consistency_errors > 0) ? "fail" : "pass", consistency_errors, \
            dup_total, gaps_total;
        if (clock_errors > 0) {
            printf "clock: WARN errors=%d (time_errors counted separately)\n", \
                clock_errors;
        }
        printf "validation: completeness_errors=%d consistency_errors=%d\n", \
            completeness_errors, consistency_errors;
        if (csv != "") {
            printf "CSV_ROWS round=%.0f writers=%d subscribers=%d\n", round, ntx, nrx;
        }
        # 最新值模型允许漏收中间消息；完整性、一致性任一类失败都让脚本失败。
        exit (completeness_errors > 0 || consistency_errors > 0) ? 2 : 0;
    }
    ' "$LOG_DIR"/w*_tx.log "$LOG_DIR"/s*_rx.log
}

round=1
while [ "$round" -le "$repeat" ]; do
    cleanup_stale
    run_round "$round"
    printf '\n########## topology round %d/%d ##########\n' "$round" "$repeat"
    status=0
    aggregate_round "$round" || status=$?
    if [ "$status" -ne 0 ]; then
        keep_logs=1
        printf 'perf-topology: validation failed in round %d (logs: %s)\n' \
            "$round" "$LOG_DIR" >&2
        exit 1
    fi
    if [ "$keep_logs" -eq 0 ] && [ -n "$LOG_DIR" ]; then
        rm -rf "$LOG_DIR"
        LOG_DIR=""
    fi
    round=$((round + 1))
done

printf 'perf-topology passed (%d round(s))\n' "$repeat"
