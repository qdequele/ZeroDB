#!/usr/bin/env bash
# ADR-0050 steady state: random reads under a memory limit, long enough for
# the page cache to settle, for the item and chunk layouts. Linux only, needs
# passwordless sudo. See README.md.
#
# Environment (defaults in brackets):
#   DATA      directory for the data sets                [/tmp/vector-layout]
#   CASES     dims:memory-limit pairs                    ["768:1G 1024:1536M"]
#   ZIPFS     read distributions, 0 = uniform            ["0 0.99"]
#   RECORDS   records per data set                       [500000]
#   PAGE_KIB  ZeroDB page size                           [4]
#   THREADS   reader threads                             [4]
#   WARMUP    seconds before measuring                   [300]
#   SECS      seconds measured                           [60]
#   INTERVAL  seconds per interval line                  [30]
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
TARGET=$(cd "$HERE" && cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
BIN=${BIN:-$TARGET/release/vector-layout}
DATA=${DATA:-/tmp/vector-layout}
CASES=(${CASES:-768:1G 1024:1536M})
ZIPFS=(${ZIPFS:-0 0.99})
RECORDS=${RECORDS:-500000}
PAGE_KIB=${PAGE_KIB:-4}
THREADS=${THREADS:-4}
WARMUP=${WARMUP:-300}
SECS=${SECS:-60}
INTERVAL=${INTERVAL:-30}
OUT=${OUT:-$HERE/results/steady-$(date -u +%Y-%m-%dT%H%MZ)}

mkdir -p "$OUT" "$DATA"
{
    echo "date: $(date -u +%FT%TZ)"
    echo "cases: ${CASES[*]}  zipfs: ${ZIPFS[*]}  records: $RECORDS  page: $PAGE_KIB KiB  threads: $THREADS  warmup: $WARMUP  secs: $SECS"
    echo "zerodb: $(git -C "$HERE/../.." log --oneline -1)"
    echo "rustc: $(rustc --version)"
    echo "os: $(uname -srm)"
    lscpu | grep -E 'Model name|^CPU\(s\)'
    free -g | head -2
} > "$OUT/config.txt"

for case in "${CASES[@]}"; do
    IFS=: read -r dims cap <<< "$case"
    for layout in item chunk; do
        dir="$DATA/d$dims-$layout"
        common=(--engine zerodb --layout "$layout" --dir "$dir" --records "$RECORDS"
                --dims "$dims" --page-kib "$PAGE_KIB")
        rm -rf "$dir"
        echo "$(date -u +%T) load $dims $layout" >> "$OUT/STATUS"
        "$BIN" load "${common[@]}" --out "$OUT/results.jsonl" >> "$OUT/run.log" 2>&1
        for zipf in "${ZIPFS[@]}"; do
            sync
            if ! sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'; then
                echo "$(date -u +%T) SKIPPED $dims $layout zipf=$zipf (page-cache drop failed)" >> "$OUT/STATUS"
                continue
            fi
            echo "$(date -u +%T) get $dims $layout zipf=$zipf cap=$cap" >> "$OUT/STATUS"
            sudo -E systemd-run --scope -q -p MemoryMax="$cap" -p MemorySwapMax=0 \
                "$BIN" get "${common[@]}" --threads "$THREADS" --zipf "$zipf" \
                --warmup "$WARMUP" --seconds "$SECS" --interval "$INTERVAL" \
                --label "steady-$cap" --out "$OUT/results.jsonl" >> "$OUT/run.log" 2>&1 \
                || echo "$(date -u +%T) FAILED $dims $layout $zipf" >> "$OUT/STATUS"
        done
        rm -rf "$dir"
    done
done
echo "$(date -u +%T) done" >> "$OUT/STATUS"
