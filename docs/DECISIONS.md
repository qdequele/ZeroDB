# ADR index

ADRs are historical records. Older ones cite milestone numbers of the original
roadmap (such as 1.4 or 3.1, grouped into Phases 0–3) and the original project
plan and engineering log, which are no longer in the tree. Planned work is
tracked in GitHub issues. To propose a decision, copy
[`adr/0000-template.md`](adr/0000-template.md) and add a row to the right
group below.

The groups follow each ADR's own status line; the Status column repeats it in
short.

## Shipped

Approved or accepted, and in `main`.

| # | Title | Status | Area |
|---|-------|--------|------|
| 0001 | [Oracle crate links heed =0.22.1 (Meilisearch LMDB fork)](adr/0001-oracle-links-heed.md) | Approved | Testing |
| 0002 | [On-disk format principles](adr/0002-on-disk-format.md) | Approved | On-disk format |
| 0003 | [heed integration strategy (standalone heed-zerodb crate)](adr/0003-heed-integration-strategy.md) | Approved | heed integration |
| 0004 | [Write path — single-writer RwTxn, COW dirty store, commit pipeline](adr/0004-write-path.md) | Approved | Write path |
| 0005 | [GC implementation — in-txn structures, free-list save, reclaim wiring](adr/0005-gc.md) | Approved | Page reclamation |
| 0006 | [MVCC reader table](adr/0006-reader-table.md) | Approved | Concurrency |
| 0007 | [Nested read transactions over a write txn](adr/0007-nested-read-txns.md) | Approved | Concurrency |
| 0008 | [Crash harness — fault-injection write backend](adr/0008-crash-harness.md) | Approved | Testing |
| 0010 | [Env data-file name (`zerodb.dat` vs heed's `data.mdb`)](adr/0010-env-file-naming.md) | Approved; implemented | heed integration |
| 0014 | [Opt-in trusted-file mode](adr/0014-trusted-file-mode.md) | Accepted | Performance (reads) |
| 0015 | [Opt-in sequential-writes fast path](adr/0015-sequential-writes-option.md) | Accepted | Performance (writes) |
| 0017 | [Bounded dirty-page memory in large write transactions (spilling)](adr/0017-bounded-dirty-memory.md) | Accepted | Memory |
| 0018 | [Env-wide validated-pages cache across transactions](adr/0018-cross-txn-validation-cache.md) | Accepted | Performance (reads) |
| 0021 | [True in-place WRITE_MAP](adr/0021-writemap-in-place.md) | Accepted, implemented; amendment 1 approved (Option A), benchmark pending | Performance (writes), `unsafe` policy |
| 0022 | [Meta free-list annex (format v2)](adr/0022-meta-freelist-annex.md) | Accepted, implemented | On-disk format, page reclamation |
| 0023 | [Multi-process access: lock file, shared reader table, cross-process writer lock](adr/0023-multi-process.md) | Accepted, implemented | Concurrency |
| 0024 | [Database handle lifetime: stale handles after abort and remove](adr/0024-database-handle-lifetime.md) | Accepted (Option A), implemented | API, LMDB parity |
| 0026 | [Ranged `msync` for `WRITE_MAP` commits](adr/0026-writemap-ranged-msync.md) | Accepted (Option B), implemented | Durability |
| 0027 | [The API of Meilisearch's heed fork, behind a feature](adr/0027-heed-fork-unique-txns.md) | Accepted (Option B), implemented | API, consumer compatibility |
| 0028 | [Delete rebalance moves cells page to page, as LMDB](adr/0028-delete-rebalance-node-move.md) | Accepted (Option A), implemented | Performance (deletes), B+tree |
| 0029 | [Free-page run search across freed-page records](adr/0029-free-page-run-search.md) | Accepted (Option C), implemented | Page reclamation, LMDB parity |
| 0030 | [A copy-on-write copies only a page's used bytes, as LMDB](adr/0030-cow-copies-used-bytes.md) | Accepted (Option A), implemented | Performance (writes), bytes on disk |
| 0031 | [Hardware CRC32C for the meta checksum](adr/0031-hardware-crc32c.md) | Accepted (Option B), implemented; amends the `unsafe` policy | Performance (commit), `unsafe` policy |
| 0034 | [Trust page contents by default, as LMDB does](adr/0034-trusted-pages-by-default.md) | Accepted | Page validation, LMDB parity, `unsafe` policy |
| 0036 | [Grow the memory map on demand, behind an option](adr/0036-map-growth-on-demand.md) | Accepted (Option A-min), implemented | Memory map, concurrency, beyond LMDB |
| 0037 | [Bounded free-page records](adr/0037-bounded-free-page-records.md) | Accepted (Option C), implemented | On-disk format, page reclamation |
| 0044 | [The round limit of the free-list save has no derivation](adr/0044-freelist-save-round-bound.md) | Accepted (Option C), implemented | Page reclamation, commit |
| 0047 | [What the environment does after a failed meta write or commit barrier](adr/0047-failed-meta-write-policy.md) | Accepted (Option A), implemented (#176) | Durability |
| 0053 | [The sequential-writes finger serves any leaf, not only the rightmost one](adr/0053-leaf-finger.md) | Accepted (2026-12-10), implemented (#202, back-off #203); no regression on the quiet-machine put ladder | Write path, performance |
| 0054 | [A sorted-run append path for puts past a tree's last key](adr/0054-sorted-run-append.md) | Accepted (2026-12-13, Option B), implemented; put path about 0.53× an `APPEND`-put loop, bench verdict pending a quiet machine | Write path, performance, beyond LMDB |
| 0055 | [Packed overflow experiment](adr/0055-packed-overflow-experiment.md) | Approved for isolated tests only | File format |

## Shipped, approval not recorded

In `main`, but the ADR does not record the maintainer's approval. CONTRIBUTING rule 5 asks for that approval before the implementation; these four are the known exceptions.

| # | Title | Status | Area |
|---|-------|--------|------|
| 0009 | [`copy_to_file` design and the `zerodb-tools` shape](adr/0009-copy-and-tools.md) | Implemented; approval not recorded | Tools |
| 0013 | [Release and versioning policy for the 0.x line](adr/0013-release-and-versioning.md) | Followed for 0.2.0; approval not recorded | Release |
| 0032 | [Raw environment copy from the data file: clone or in-kernel copy](adr/0032-raw-copy-block-clone.md) | Implemented; approval not recorded | Env copy, beyond LMDB |
| 0033 | [A standalone benchmark crate comparing ZeroDB with other key-value stores](adr/0033-kv-compare-bench.md) | Implemented; approval not recorded | Benchmarks, dependencies |

## Accepted, not implemented or parked

The decision stands, but the code is not in `main`.

| # | Title | Status | Area |
|---|-------|--------|------|
| 0011 | [DUPSORT / DUPFIXED](adr/0011-dupsort.md) | Approved; implementation parked, never merged | Features |
| 0019 | [Durable meta write through an O_DSYNC descriptor](adr/0019-meta-write-dsync.md) | Accepted; implementation parked (no measured gain) | Durability |
| 0020 | [Shrink the 32-byte common page header](adr/0020-compact-page-header.md) | Spike approved; format change pending its numbers | On-disk format |

## Draft or proposed

Awaiting a decision. Nothing here is implemented in `main`.

| # | Title | Status | Area |
|---|-------|--------|------|
| 0012 | [Prefetch and access hints (`will_need` / `advise`)](adr/0012-prefetch-access-hints.md) | Draft | Features |
| 0025 | [Nested write transactions](adr/0025-nested-write-txns.md) | Draft, awaiting approval (#71) | Concurrency |
| 0035 | [One atomic word for the in-process writer lock](adr/0035-writer-lock-cell.md) | Proposed | Concurrency, performance (commit), `unsafe` policy |
| 0038 | [Bounded relaxed durability: steady and weak metas, a durable watermark](adr/0038-bounded-relaxed-durability.md) | Proposed | Durability, page reclamation, on-disk format |
| 0039 | [Group commit: start the next write transaction during the previous commit's sync](adr/0039-group-commit.md) | Proposed (recommends not building it now) | Durability, concurrency, beyond LMDB |
| 0040 | [Refuse unknown persisted flag bits at open](adr/0040-refuse-unknown-flag-bits.md) | Accepted (Option B), not implemented | On-disk format, open protocol, beyond LMDB |
| 0041 | [A new tree page is not zero-filled when its memory is reused, as LMDB](adr/0041-fresh-page-zero-fill.md) | Proposed | Performance (writes), bytes on disk |
| 0042 | [Streaming and incremental environment export](adr/0042-streaming-and-incremental-export.md) | Draft, awaiting approval | Env copy, beyond LMDB |
| 0043 | [Adopt `bitflags` for the flag types and `tempfile` for test directories](adr/0043-bitflags-and-tempfile.md) | Proposed | Dependencies, heed API |
| 0045 | [On-disk format stability: when `format_version` may change, and what a user is promised](adr/0045-format-stability-policy.md) | Draft, awaiting approval (#182); the policy is not in force. The format 2 reader and `zerodb-tools upgrade` it relies on are tooling, in `main` | On-disk format, release, tools |
| 0046 | [Windows support](adr/0046-windows-support.md) | Draft, awaiting approval (#183) | Platforms, concurrency, durability, dependencies, `unsafe` policy |
| 0048 | [heed 0.23 support in the heed adapter](adr/0048-heed-0-23-adapter.md) | Proposed (spike only) | heed integration, consumers |
| 0049 | [A typed layer over the native API (`zerodb-typed`)](adr/0049-typed-native-api.md) | Proposed (spike only) | Public API, dependencies |
| 0050 | [Dense, offset-addressed storage for fixed-width records (vectors)](adr/0050-fixed-width-record-arrays.md) | Proposed; steady state: chunking wins 2.4–2.6× at 1024 dims, loses 0.69–0.87× at 768 (page-crossing records); at 16 KiB, chunks beat items but items on 4 KiB pages stay fastest at 768; layout per record size open; no format change approved | Vectors, hannoy, on-disk format |
| 0051 | [Aligned value reads, for zero-copy vectors](adr/0051-aligned-values.md) | Proposed: Option A in full; offset 5 costs 31–71 % in cache on Graviton4 and x86-64 (AVX2); no format change | Vectors, hannoy, dirty pages |
| 0052 | [A lazy backing: pages fetched on demand, with asynchronous prefetch](adr/0052-lazy-backing.md) | Draft, awaiting approval | Read path, concurrency, `unsafe` policy, beyond LMDB |

## Measured and not adopted

Tried, measured, and left out.

| # | Title | Status | Area |
|---|-------|--------|------|
| 0016 | [Lazy (read-time) cell validation](adr/0016-lazy-validation.md) | Measured, not adopted (parked) | Performance (reads) |
