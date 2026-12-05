#!/usr/bin/env bash
# The ADR-0050 layout spike: every engine variant × layout × dimension count,
# loaded once, then read and updated. See README.md.
#
#   ./run.sh                       warm runs, any OS
#   COLD=1 ./run.sh                Linux: each read phase starts after a
#                                  page-cache drop, in a memory-limited cgroup
#                                  (needs passwordless sudo)
#
# Environment (defaults in brackets):
#   DATA       directory for the data sets            [/tmp/vector-layout]
#   VARIANTS   engine:page-KiB pairs, 0 = default      ["lmdb:0 zerodb:0 zerodb:4"]
#   DIMS       dimension counts                        ["768 1024"]
#   RECORDS    records per data set                    [500000]
#   CHUNK      records per chunk                       [64]
#   SECS       seconds per read or update phase        [10]
#   MEM_CAP    memory limit of a cold read phase       [1G]
#   KEEP=1     keep the data sets afterwards
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
TARGET=$(cd "$HERE" && cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
BIN=${BIN:-$TARGET/release/vector-layout}
DATA=${DATA:-/tmp/vector-layout}
VARIANTS=(${VARIANTS:-lmdb:0 zerodb:0 zerodb:4})
DIMS=(${DIMS:-768 1024})
RECORDS=${RECORDS:-500000}
CHUNK=${CHUNK:-64}
SECS=${SECS:-10}
MEM_CAP=${MEM_CAP:-1G}
COLD=${COLD:-0}
OUT=${OUT:-$HERE/results/run-$(date -u +%Y-%m-%dT%H%MZ)}

mkdir -p "$OUT" "$DATA"
{
    echo "date: $(date -u +%FT%TZ)"
    echo "variants: ${VARIANTS[*]}  dims: ${DIMS[*]}  records: $RECORDS  chunk: $CHUNK  secs: $SECS  cold: $COLD"
    echo "zerodb: $(git -C "$HERE/../.." log --oneline -1)"
    echo "rustc: $(rustc --version)"
    echo "os: $(uname -srm)"
    if [ "$(uname)" = Darwin ]; then
        sysctl -n machdep.cpu.brand_string hw.memsize
    else
        lscpu | grep -E 'Model name|^CPU\(s\)'
        free -g | head -2
    fi
    echo "os page: $(getconf PAGESIZE)"
} > "$OUT/config.txt"

run() {
    echo "$(date -u +%T) $*" >> "$OUT/STATUS"
    "$BIN" "$@" --out "$OUT/results.jsonl" >> "$OUT/run.log" 2>&1 \
        || echo "$(date -u +%T) FAILED $*" >> "$OUT/STATUS"
}

# A read phase: warm, or (COLD=1) after a cache drop under a memory limit.
read_phase() {
    if [ "$COLD" = 1 ]; then
        sync
        if ! sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'; then
            echo "$(date -u +%T) SKIPPED cold $* (page-cache drop failed)" >> "$OUT/STATUS"
            return
        fi
        echo "$(date -u +%T) cold $*" >> "$OUT/STATUS"
        sudo -E systemd-run --scope -q -p MemoryMax="$MEM_CAP" -p MemorySwapMax=0 \
            "$BIN" "$@" --label cold --out "$OUT/results.jsonl" >> "$OUT/run.log" 2>&1 \
            || echo "$(date -u +%T) FAILED $*" >> "$OUT/STATUS"
    else
        run "$@" --warmup 2 --label warm
    fi
}

for dims in "${DIMS[@]}"; do
    for variant in "${VARIANTS[@]}"; do
        IFS=: read -r eng page <<< "$variant"
        for layout in item chunk; do
            dir="$DATA/$eng-p$page-d$dims-$layout"
            rm -rf "$dir"
            common=(--engine "$eng" --layout "$layout" --dir "$dir" --records "$RECORDS"
                    --dims "$dims" --chunk "$CHUNK" --page-kib "$page")
            run load "${common[@]}"
            read_phase get "${common[@]}" --seconds "$SECS"
            read_phase search "${common[@]}" --seconds "$SECS" --per-txn 200
            run update "${common[@]}" --seconds "$SECS" --batch 1
            run update "${common[@]}" --seconds "$SECS" --batch 100
            [ "${KEEP:-0}" = 1 ] || rm -rf "$dir"
        done
    done
done
echo "$(date -u +%T) done" >> "$OUT/STATUS"
