# Task runner — install: cargo install just

# fmt, clippy and the test suite: the first three checks of CONTRIBUTING.md.
check:
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace

# Under miri (nightly): the core; the I/O layer's unit tests (the lock-file
# views over an anonymous map, the grow-only map cell over heap mappings, the
# fault-injection backend), skipping the tests that open real files; and the
# heed adapter's unit tests over the heap-backed writable map. The integration
# tests of zerodb-io and heed open real files and are left to `sanitize`.
miri:
    cargo +nightly miri test -p zerodb-core
    cargo +nightly miri test -p zerodb-io --all-features --lib
    cargo +nightly miri test -p heed --lib

# Example: just sanitize thread
#
# The I/O layer's, the engine's and the heed adapter's tests under a sanitizer
# (`thread` or `address`; nightly, Linux or macOS). Short stress runs keep it
# within an hour.
sanitize SANITIZER:
    #!/usr/bin/env bash
    set -euo pipefail
    target="$(rustc +nightly -vV | sed -n 's/^host: //p')"
    export RUSTFLAGS="-Zsanitizer={{SANITIZER}}"
    export RUSTDOCFLAGS="$RUSTFLAGS"
    export CARGO_TARGET_DIR="target-sanitize-{{SANITIZER}}"
    export ZERODB_STRESS_SECS=20
    # Halt on the first report, so a race fails the job.
    export TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1"
    export ASAN_OPTIONS="detect_leaks=1 detect_stack_use_after_return=1"
    cargo +nightly test -Zbuild-std --target "$target" -p zerodb-io --all-features
    cargo +nightly test -Zbuild-std --target "$target" -p zerodb
    cargo +nightly test -Zbuild-std --target "$target" -p heed

# Only the loom_* tests run; the rest of the lib is compiled but filtered under
# --cfg loom (loom primitives panic outside a model). --release per ADR-0006,
# with debug assertions forced on: the pin path's slot ≤ snap debug_assert is
# one of the suite's publish-inversion detectors.
#
# Loom model check of the reader table, nested read txns, the stamp cache,
# the handle memo, and the in-process and cross-process writer locks
# (ADR-0006).
loom:
    RUSTFLAGS="--cfg loom" CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true cargo test -p zerodb-core --lib --release loom_

# Page access tracing (`--cfg zerodb_page_trace`): the engine's tests with the
# hooks compiled in, then the test that checks the trace file. Builds that
# measure page accesses set the same cfg and ZERODB_PAGE_TRACE.
page-trace:
    #!/usr/bin/env bash
    set -euo pipefail
    export CARGO_TARGET_DIR=target-page-trace
    export RUSTFLAGS="--cfg zerodb_page_trace"
    cargo test -p zerodb-core -p zerodb-io -p zerodb -- --skip reads_are_traced_against_their_mapping
    trace="$CARGO_TARGET_DIR/page-trace-test.log"
    rm -f "$trace"
    ZERODB_PAGE_TRACE="$PWD/$trace" cargo test -p zerodb --test page_trace

# The free-list save with its pool draws cut off from the first round, then
# after one round (ADR-0044, SPEC 05 GC-13a), over the engine's tests and the
# crash smoke. The two skipped tests assert a file size and page numbers that
# hold only when the save reuses pool pages.
save-no-draw:
    #!/usr/bin/env bash
    set -euo pipefail
    export CARGO_TARGET_DIR=target-save-no-draw
    for rounds in 0 1; do
        export RUSTFLAGS="--cfg zerodb_save_draw_rounds=\"$rounds\""
        cargo test -p zerodb-core -p zerodb -- \
            --skip over_cap_freed_set_spills_whole_to_gc_tree \
            --skip delete_rebalance_logical_images_match_golden
        cargo run -p zerodb-oracle --bin crash-harness -- --cycles 200
    done

# Unoptimized on purpose: debug assertions keep the writer-side GC shadow gate
# armed. A ~5 s variant runs in the normal `cargo test` suite; this one runs
# nightly in CI and before a consumer integration gate (ADR-0006).
#
# 3-minute reader/writer stress, in one process and across processes.
stress:
    ZERODB_STRESS_SECS=180 cargo test -p zerodb --test reader_stress -- --nocapture stress_
    ZERODB_STRESS_SECS=180 cargo test -p zerodb --test multi_process_stress -- --nocapture stress_

# cargo-fuzz needs nightly. 10 min LMDB vs ZeroDB, then 2 min each of page
# decoding, hostile-image open, and LMDB vs ZeroDB through the heed adapter,
# 3 min of the generated scenarios (comparators and `delete_range`, live
# readers at several snapshots, reopen and read-only sequences, `MapFull`),
# 2 min of sorted-run scripts against `mdb_put` loops, then 200 generated
# multi-process sequences.
#
# Fuzz gate for every change (CI runs it on every PR).
fuzz-quick:
    cargo +nightly fuzz run diff_ops -- -max_total_time=600
    cargo +nightly fuzz run fuzz_page_decode -- -max_total_time=120
    cargo +nightly fuzz run fuzz_image_open -- -max_total_time=120
    ZERODB_FUZZ_PAIR=heed cargo +nightly fuzz run diff_ops -- -max_total_time=120
    cargo +nightly fuzz run diff_sorted -- -max_total_time=120
    cargo +nightly fuzz run diff_scenarios -- -max_total_time=180 -max_len=1200 -len_control=0
    ZERODB_MP_CASES=200 cargo test --release -p zerodb-oracle --test multi_process mp_generated

# Nightly CI runs `just fuzz-long 12600` to fit GitHub's 6 h job cap; the 24 h
# soak a consumer integration gate asks for needs a self-hosted box.
#
# Long differential fuzz: SECS native, then SECS/8 through the heed adapter,
# SECS/8 of the generated scenarios and 2000 multi-process sequences.
fuzz-long SECS='21600':
    cargo +nightly fuzz run diff_ops -- -max_total_time={{SECS}}
    ZERODB_FUZZ_PAIR=heed cargo +nightly fuzz run diff_ops -- -max_total_time=$(({{SECS}} / 8))
    cargo +nightly fuzz run diff_scenarios -- -max_total_time=$(({{SECS}} / 8)) -max_len=1200 -len_control=0
    ZERODB_MP_CASES=2000 cargo test --release -p zerodb-oracle --test multi_process mp_generated

# Example: just fuzz-decode fuzz/artifacts/diff_ops/crash-…
#
# Print the engine mode and op sequence a diff_ops fuzz artifact decodes to.
fuzz-decode ARTIFACT:
    cargo run -q -p zerodb-oracle --example decode_artifact -- '{{ARTIFACT}}'

# Example: just fuzz-decode-scenario fuzz/artifacts/diff_scenarios/crash-…
#
# Print the scenario a diff_scenarios fuzz artifact decodes to, and its
# minimized divergence.
fuzz-decode-scenario ARTIFACT:
    cargo run -q -p zerodb-oracle --example scenario_explore -- '{{ARTIFACT}}'

# Crash-consistency smoke, run by CI on every PR.
crash-test-quick:
    cargo run -p zerodb-oracle --bin crash-harness -- --cycles 200
    cargo run -p zerodb-oracle --bin crash-harness -- --mechanism mp --cycles 50

# Multi-process crash cycles: writer killed mid-commit, reader live (ADR-0023).
crash-test-mp CYCLES='500':
    cargo run -p zerodb-oracle --bin crash-harness -- --mechanism mp --cycles {{CYCLES}}

# The full crash run, nightly in CI.
crash-test-full:
    cargo run -p zerodb-oracle --bin crash-harness -- --cycles 10000

# Power loss below the file system: dm-log-writes on ext4 and XFS. Linux and
# root only; settings through the environment (docs/maintainers/POWER-LOSS.md).
power-loss:
    sudo -E scripts/power-loss/run.sh

# Needs a dedicated machine; docs/maintainers/HARDENING-RUNS.md says which and
# how to record the result. HOURS, OUT and the worker counts are documented in
# the header of scripts/soak.sh.
#
# Hardening soak: fuzz targets, crash harness and stress side by side for HOURS.
soak HOURS='24':
    HOURS={{HOURS}} scripts/soak.sh

# Meant for a 64 KiB-page (or 16 KiB-page) kernel; see
# docs/maintainers/HARDENING-RUNS.md. Options are in scripts/page-size-matrix.sh.
#
# Test suite, crash harness at 4/16/64 KiB DB pages, stress and fuzz, on this kernel.
page-size-matrix:
    scripts/page-size-matrix.sh

# --- Engine comparison: zerodb vs the LMDB fork (heed), both in one binary ---
#
# The bench is a LADDER: adjacent rungs differ by exactly one mechanism, so a
# ratio that jumps between two rungs names the cost. docs/PERFORMANCE.md maps
# every rung to the mechanism it isolates and the docs/PERFORMANCE.md item it
# implicates. macOS numbers are indicative; Graviton + EBS gp3 is the referee.
#
#   just bench            the whole ladder
#   just bench get        one suite (`just bench-list` for the names)
#   just bench-report     the LMDB-vs-ZeroDB ratio table from the last run

# Run the comparison ladder; pass a suite name to run only that suite.
bench SUITE='':
    cargo bench -p zerodb-oracle --bench engine_comparison -- '^{{SUITE}}'

# List the suite names `just bench <suite>` accepts.
bench-list:
    @echo "env get scan seek put del commit mixed concurrent maint"

# The ladder plus the long tier: the 1M-entry depth rung and the concurrent suite.
bench-long SUITE='':
    ZERODB_BENCH_TIER=long cargo bench -p zerodb-oracle --bench engine_comparison -- '^{{SUITE}}'

# Fast indicative pass (criterion --quick): checks a rung runs, proves no number.
bench-quick SUITE='':
    cargo bench -p zerodb-oracle --bench engine_comparison -- --quick '^{{SUITE}}'

# Ratio table from the last run: zerodb/lmdb per rung, plus ladder-family deltas.
bench-report *ARGS:
    scripts/bench-report.py {{ARGS}}

# --- Before/after: the perf-iteration loop ---
#
#   just bench-ab '^del/'        ZeroDB at BASE (default HEAD) vs the working tree,
#                                interleaved ROUNDS (default 3), LMDB as drift control;
#                                prints the three-column table, writes verdict.json
#   just bench-gate              the whole ladder vs the merge base with main
#   just bench-profile del/range/half [lmdb]    where the time goes, one rung
#   just perf-ledger show        prior attempts; read before picking a lever

# Before/after A/B on a criterion regex (env: BASE ROUNDS TARGET MIN_EFFECT MAX_DRIFT).
bench-ab FILTER='':
    scripts/bench-ab.sh '{{FILTER}}'

# Branch-level gate: every rung, before = merge base with main, one round.
bench-gate:
    BASE="$(git merge-base HEAD main)" ROUNDS="${ROUNDS:-1}" scripts/bench-ab.sh ''

# Profile one rung on one engine (samply, else macOS `sample`, else perf).
bench-profile RUNG ENGINE='zerodb':
    scripts/bench-profile.sh '{{RUNG}}' '{{ENGINE}}'

# The perf-attempt ledger (benches/results/perf-ledger.jsonl).
perf-ledger *ARGS:
    scripts/perf-ledger.py {{ARGS}}

# MEILISEARCH_REF, MEILISEARCH_SRC, WORKLOADS and ROUNDS are documented in the
# header of scripts/consumer.sh.
#
# Consumer gate: milli and index-scheduler build on ZeroDB, with no C LMDB left.
consumer-check:
    scripts/consumer.sh check

# consumer-check, plus the milli and index-scheduler test suites on ZeroDB.
consumer-suites:
    scripts/consumer.sh suites

# Same workloads, two binaries (stock LMDB vs ZeroDB), spans compared per run.
consumer-bench:
    scripts/consumer.sh bench

# hannoy (HNSW vector index) test suite on ZeroDB.
hannoy-suites:
    scripts/hannoy.sh suites

# hannoy divan build/search benches on both engines.
hannoy-bench:
    scripts/hannoy.sh bench
