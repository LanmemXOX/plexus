#!/bin/bash
# 功能: 运行 v0.3.0 开发期的可重复 baseline 场景。
# 说明: 8 核场景按 --cpus 绑核；2 核场景用 taskset -c 0,1 包住整个拓扑脚本。
if [ -z "${BASH_VERSION:-}" ]; then exec bash "$0" "$@"; fi
set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PERF_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
BIN_DIR="$PERF_DIR/build/bin"
DEFAULT_OUT="$PERF_DIR/build/baseline"
OUT="$DEFAULT_OUT"
DURATION=3
WARMUP_MS=200
DO_BUILD=1
CASE_TIMEOUT=300

usage()
{
    cat <<'USAGE'
usage: run_baseline.sh [--out DIR] [--duration SEC] [--warmup-ms MS] [--no-build]

Runs a fixed set of 8-core and 2-core topology cases and writes:
  <out>/<case>.log
  <out>/summary.tsv
USAGE
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --out) OUT=$2; shift 2 ;;
        --duration) DURATION=$2; shift 2 ;;
        --warmup-ms) WARMUP_MS=$2; shift 2 ;;
        --no-build) DO_BUILD=0; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "run_baseline: unknown option $1" >&2; usage >&2; exit 2 ;;
    esac
done

if ! command -v taskset >/dev/null 2>&1; then
    echo "run_baseline: taskset is required" >&2
    exit 1
fi
if ! command -v timeout >/dev/null 2>&1; then
    echo "run_baseline: timeout is required" >&2
    exit 1
fi
if [ "$DO_BUILD" -eq 1 ]; then
    make -C "$PERF_DIR" >/dev/null || exit 1
fi
for binary in perfTX perfRX plexusd; do
    if [ ! -x "$BIN_DIR/$binary" ]; then
        echo "run_baseline: $BIN_DIR/$binary missing; run make -C perf" >&2
        exit 1
    fi
done

mkdir -p "$OUT" || exit 1
SUMMARY="$OUT/summary.tsv"
printf 'case\tmatrix\tstatus\toffered\tpublished\tsub_min\tsub_med\tsub_max\tp99_min\tp99_med\tp99_max\tdup\n' > "$SUMMARY"
{
    printf 'date=%s\n' "$(date -Iseconds)"
    printf 'kernel=%s\n' "$(uname -r)"
    printf 'nproc=%s\n' "$(nproc 2>/dev/null || echo unknown)"
    printf 'gcc=%s\n' "$(gcc --version 2>/dev/null | head -1 || echo unknown)"
    printf 'commit=%s\n' "$(git -C "$PERF_DIR/.." rev-parse HEAD 2>/dev/null || echo unknown)"
} > "$OUT/environment.txt"

# case|matrix|writers|topics|subscribers|rate|size|rx_idle
CASES='
1w1s-1k-block|8c|1|1|1|1000|256|block
1w1s-10k-block|8c|1|1|1|10000|256|block
1w1s-50k-block|8c|1|1|1|50000|256|block
1w1s-100k-block|8c|1|1|1|100000|256|block
1w1s-1m-block|8c|1|1|1|1000000|256|block
1w1s-1m-spin|8c|1|1|1|1000000|256|spin
4w4s-1m-block|8c|4|1|4|1000000|256|block
1w16t16s-10k-block|8c|1|16|16|10000|256|block
1w16t16s-100k-block|8c|1|16|16|100000|256|block
1w16t50s-60k-block|8c|1|16|50|60000|256|block
1w16t150s-60k-block|8c|1|16|150|60000|256|block
4w16t150s-25k-block|8c|4|16|150|25000|256|block
1w1s-4kb-50k-spin|8c|1|1|1|50000|4096|spin
2c-1w1s-1k-block|2c|1|1|1|1000|256|block
2c-1w1s-10k-block|2c|1|1|1|10000|256|block
2c-1w1s-50k-block|2c|1|1|1|50000|256|block
2c-1w1s-100k-block|2c|1|1|1|100000|256|block
2c-1w1s-1m-block|2c|1|1|1|1000000|256|block
2c-1w1s-1m-spin|2c|1|1|1|1000000|256|spin
2c-1w16t16s-10k-block|2c|1|16|16|10000|256|block
2c-1w16t16s-100k-block|2c|1|16|16|100000|256|block
2c-1w16t150s-60k-block|2c|1|16|150|60000|256|block
2c-4w16t150s-25k-block|2c|4|16|150|25000|256|block
'

extract_stream()
{
    awk '/^stream:/ {
        for (i = 1; i <= NF; i++) {
            if ($i ~ /^published_pps=/) { sub(/^published_pps=/, "", $i); print $i; exit }
        }
    }' "$1" | tail -1
}

extract_triplet()
{
    awk -v p="$1" '
        $0 ~ "^" p ":" {
            for (i = 1; i <= NF; i++) {
                if ($i ~ /^min=/)    { sub(/^min=/, "", $i); mn = $i }
                if ($i ~ /^median=/) { sub(/^median=/, "", $i); md = $i }
                if ($i ~ /^max=/)    { sub(/^max=/, "", $i); mx = $i }
            }
        }
        END { if (mn == "") mn = "NA"; if (md == "") md = "NA"; if (mx == "") mx = "NA";
              print mn "\t" md "\t" mx }' "$2"
}

extract_dup()
{
    grep -o 'duplicates_total=[0-9]*' "$1" | tail -1 | cut -d= -f2
}

while IFS='|' read -r case_id matrix writers topics subscribers rate size rx_idle; do
    [ -z "$case_id" ] && continue
    log="$OUT/$case_id.log"
    rm -f "$log"
    if [ "$matrix" = "2c" ]; then
        run_prefix=(taskset -c 0,1)
        cpus=0,1
    else
        run_prefix=()
        cpus=0-7
    fi
    printf '[%s] %s ... ' "$matrix" "$case_id"
    timeout "$CASE_TIMEOUT" "${run_prefix[@]}" \
        sh "$SCRIPT_DIR/run_topology.sh" --no-build --cpus "$cpus" \
        --writers "$writers" --topics "$topics" --subscribers "$subscribers" \
        --rate "$rate" --size "$size" --duration "$DURATION" --repeat 1 \
        --warmup-ms "$WARMUP_MS" --rx-idle-mode "$rx_idle" \
        > "$log" 2>&1
    rc=$?
    if grep -q 'perf-topology passed' "$log"; then
        status=pass
    else
        status=fail
    fi
    published=$(extract_stream "$log")
    subs=$(extract_triplet subscriber_pps "$log")
    p99=$(extract_triplet subscriber_p99_us "$log")
    dup=$(extract_dup "$log")
    offered=$((writers * topics * rate))
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$case_id" "$matrix" "$status" "$offered" "${published:-NA}" \
        $subs $p99 "${dup:-NA}" >> "$SUMMARY"
    printf 'published=%s %s\n' "${published:-NA}" "$status"
    if [ "$rc" -ne 0 ] && [ "$status" = "pass" ]; then
        printf 'WARN: %s exited %d but passed\n' "$case_id" "$rc" >&2
    fi
done <<EOF
$(printf '%s\n' "$CASES" | sed '/^$/d')
EOF

echo
echo "baseline summary: $SUMMARY"
