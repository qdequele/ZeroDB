# Packed overflow on 100 GiB of values

ADR-0055 is a disposable-file experiment. Build with
`RUSTFLAGS="--cfg zerodb_packed_overflow"` in a separate target directory.
Use a fresh environment. Never share it with a normal build or use it for
upgrades. A packed extent has no independent type, transaction stamp or page
count. v3 remains the default.

## Direct engine workload

23–24 December 2026, AWS c6id.2xlarge, 8 vCPU, 16 GiB RAM, local NVMe,
ext4 noatime, Linux x86-64, Rust 1.100.1 release. Each fill writes 6,553,600
increasing big-endian u64 keys with deterministic 16 KiB values, in 6,400
transactions of 1,024 puts. Each random pass gets 200,000 keys and touches
one byte per 4 KiB inside the timer. Total durations also include regeneration
and byte-for-byte comparison. A second pass repeats the same keys without
purging caches. The dataset exceeds RAM. The sequential pass gets every key
in order and verifies every value.

Separate VMs, one fill and scan each, median of three random passes per
phase. LMDB uses heed 0.23.0 and lmdb-master-sys 0.2.6 from Meilisearch
94a613c. Both ZeroDB builds use 3e1a34b as the base.

| Metric | LMDB | ZeroDB v3 | ZeroDB packed |
|---|---:|---:|---:|
| Fill (s) | 455.58 | 462.89 | 382.19 |
| Process output (GiB) | 133.200 | 126.734 | 101.720 |
| Sequential verification (s) | 211.144 | 211.220 | 167.449 |
| Cold p50 / p95 / p99 (µs) | 203.642 / 413.689 / 423.500 | 203.618 / 413.745 / 423.728 | 203.312 / 413.622 / 424.229 |
| Repeat p50 / p95 / p99 (µs) | 197.352 / 292.791 / 413.997 | 197.910 / 298.867 / 415.055 | 194.138 / 322.172 / 421.283 |

A separate run of the initial prototype had a cold median of 257.289 µs.
Host variation and the repeat p95 prevent a claim of unchanged latency.
A same-device check filled v3 first and the final experimental build second.
The files measured 125.162 and 100.162 GiB respectively, exactly one page
saved per key. Fill times were 466.70 and 362.62 s. Process output uses
Linux GNU time file-system outputs in 512-byte units. It estimates writes
charged to the process, excluding SSD-internal amplification.

## Local read control

Apple silicon, macOS, three interleaved rounds of
`just bench-ab '^get/val/v2page'` with only the candidate built under the
experimental cfg. The LMDB control drifted beyond the 3% limit on both
rungs. The local timing comparison is invalid. No extrapolation to full
search indexing, production key sizes or in-cache read speed is warranted.
