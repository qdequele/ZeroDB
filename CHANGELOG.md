# Changelog

All notable changes to ZeroDB. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
the release workflow publishes the section matching the tag as the GitHub release notes
(see `docs/maintainers/RELEASING.md`). Versioning policy: ADR-0013.

## [Unreleased]

**On-disk format 4.** Close all users of a v2 or v3 environment and run
`zerodb-tools upgrade <old-env-dir> <new-env-dir>` before switching to the new
directory. Keep the source for rollback. The engine rejects older files.

### Added

- **Packed overflow** (ADR-0055). The engine omits a 32-byte overflow
  header when that saves a page. The leaf describes the contiguous value.
  Packed runs lack independent type, length and writer stamp checks.

- **Sorted-run append** (ADR-0054; LMDB has no such call).
  `Database::put_sorted(txn, entries)` and `Database::sorted_writer(txn)`,
  native, typed and through the heed adapter, put a run of entries with the
  semantics of `put`; keys that sort after the database's last key are
  appended at the right edge of the tree from a held path, without a descent
  per put, and leave the file a loop of `APPEND` puts leaves (SPEC 03 §6.7).
  A caller that does not call them sees no change.
- **Map growth on demand** (ADR-0036, opt-in; LMDB has no such option).
  `EnvOpenOptions::initial_map_size(bytes)`, native and through the heed
  adapter, maps only `bytes` at open and, under `WRITE_MAP`, sets the data
  file to that length; write transactions grow both up to `map_size`, which
  becomes a ceiling. `MapFull` comes only at the ceiling, at the same point as
  with a fixed map of that size, and `info().map_size` reports the ceiling. A
  begin follows another process's growth instead of returning `MapResized`,
  unless the snapshot lies past this process's ceiling. An initial size above
  `map_size` is refused at open with `InvalidInput`. Off by default: without
  the option the map is fixed, as in LMDB (SPEC 04 TXN-75, D-031).
- **Power-loss harness below the file system** (`power-loss` binary,
  `scripts/power-loss/`, docs/maintainers/POWER-LOSS.md). The workload runs on
  ext4 and XFS over a `dm-log-writes` device; each flush point of the log is
  rebuilt, mounted and checked: the env opens, `zerodb-tools check` passes,
  every acknowledged commit of a durable mode is present and no later commit
  is partly visible. Linux and root only; a CI job runs it nightly and on pull
  requests that touch it.
- **Hardening runners**: `just soak` runs the fuzz targets,
  the crash harness and the stress tests side by side for 24 hours and
  collects sequence counts and findings; `just page-size-matrix` runs the
  suite, the crash harness at DB pages of 4, 16 and 64 KiB, the stress tests
  and the fuzz gate on the host's kernel, for a 64 KiB-page aarch64 machine.
  `docs/maintainers/HARDENING-RUNS.md` says which machines to use. The crash
  harness takes `ZERODB_CRASH_PAGE_SIZE` to pin every cycle's page size, and
  `crates/zerodb/tests/os_page_size.rs` exercises the OS-page-rounding paths
  at each DB page size. Neither long run has been recorded yet.
- **I/O-error injection** in the fault-injecting backend (`IoFault`): a test
  can fail the `n`th write, sync or file-growth call with `EIO`, `ENOSPC` or a
  short write. Tests fail every such call of a commit, of a spill, of the
  `WRITE_MAP` ranged `msync`, of file growth and of `copy_to_file` and
  compaction; SPEC 06 REC-23 states the behavior they pin.
- **Multi-process access** (ADR-0023). Several processes can open one
  environment and read or write it, as with LMDB. A lock file is created next
  to the data file by default: `lock.mdb` through heed, `zerodb.lock`
  natively. Its format is ZeroDB's own, not LMDB's. `NO_LOCK` (natively
  `EnvOpenOptions::lock_file(false)`) keeps the single-process mode. This
  retires divergence D-001.
- **`Env::resize`** (heed's `unsafe fn resize`), as `mdb_env_set_mapsize`:
  `0` adopts the size another process recorded. Live read transactions and
  their borrowed values stay valid across a resize. In a lock-file env it waits
  for the cross-process writer lock (D-023).
- **`MdbError::MapResized`**, returned at transaction begin when another
  process has committed past this process's map. Call `resize(0)` and begin
  again.
- **Meilisearch v1.55's heed fork** (ADR-0027): the heed adapter's
  `unique-txns` feature gives the fork's API (`UniqueRwTxn`, `UniqueRoTxn`, `AsUniqueTxnRef`,
  `Env::unique_write_txn` and friends, `non_free_page_size`). Without the
  feature nothing changes. Meilisearch v1.55.0's milli and index-scheduler
  suites pass on it (447 tests).
- **Consumer gate in CI.** A nightly, manually dispatchable job runs
  Meilisearch v1.55.1's milli and index-scheduler suites and hannoy v0.2.0's
  suite on ZeroDB through `scripts/consumer.sh` and `scripts/hannoy.sh`, and a
  green run is required before a release. Run on 2026-11-20 at `c7e1abf`:
  448 and 59 tests passed, none failed.
- Read transactions and nested read transactions gain `commit`: as in LMDB,
  committing one keeps the databases it opened.
- `ReaderEntry::pid`: `Env::reader_list()` reports each slot's owner process.
  Code that builds or exhaustively destructures `ReaderEntry` must add the
  field.
- Native API: `EnvOpenOptions::lock_file` and `lock_file_name` with their
  getters, `derived_lock_file_name`, `Env::has_lock_file`,
  `Env::opened_exclusively` and `ExclusiveLock`.
- `zerodb-core`: `Cursor::advance_by` and `Cursor::retreat_by`.
- New error variant `MdbError::BadDbi`.
- A runnable example, `cargo run -p zerodb --example basic`.
- **`zerodb-tools upgrade <old-env-dir> <new-env-dir>`** copies a format 2
  or 3 environment into a fresh current-format one, keeping its data-file
  name and page size, and checks entry counts and invariants. `dump` also reads
  formats 2 and 3.
- `zerodb_core::page::MetaPage::validate_version`: SPEC 02 §3.2's meta-slot
  check against a given format version, for tools that read an older file.
- `zerodb::EnvFlags::from_bits_truncate`.
- `zerodb_core::check::check_image_with_key_order` and
  `check_snapshot_with_key_order`: a caller that holds a database's custom
  comparator can have key order checked under it, or skipped. `check_image`,
  `check_snapshot` and `zerodb-tools check` are unchanged.
- Verification of the `unsafe` code: miri now also runs `zerodb-io`'s
  file-free unit tests and `heed-zerodb`'s unit tests (`just miri`); loom
  models the in-process writer lock and the Linux cross-process writer word,
  whose protocol moved unchanged into `zerodb_core::writer_word`; a nightly CI
  job runs the tests under ThreadSanitizer and AddressSanitizer
  (`just sanitize`). A brief for an outside review is in
  `docs/maintainers/UNSAFE-AUDIT.md`.
- **More of the heed surface compared with LMDB by generated tests.** The
  oracle's `scenario` module generates sequences with `delete_range`, custom
  key comparators, several read transactions at different snapshots while a
  writer commits, reopens with `READ_ONLY`, `PREV_SNAPSHOT`, `NO_LOCK` and
  `WRITE_MAP`, and the `MapFull` property (the `diff_scenarios` fuzz
  target). Its `mp` module generates multi-process sequences: reader slots,
  growth past another process's map, `resize`, `MapResized`, killed readers
  and stale-reader cleanup. Both run in the PR fuzz gate.

### Changed

- `zerodb-core` lends the map as `zerodb_core::page::MapPages`, a view that
  hands out page-bounded slices, instead of a whole-map `&[u8]` (ADR-0021
  amendment 1). Breaking for `zerodb-core` callers: `RoTxn::map_bytes` is now
  `RoTxn::map_pages`, `check::check_snapshot` and
  `check_snapshot_with_key_order` take a `MapPages`, `MapView::bytes` is now
  `MapView::pages` and `Backing::bytes` is now `Backing::pages`. The heed
  adapter and the `zerodb` API are unchanged.
- **Pages are trusted by default, as in LMDB** (ADR-0034). An environment
  no longer validates every page it reads unless opened with
  `file_trust(FileTrust::VALIDATE)`; a corrupt file is then undefined
  behaviour, as with LMDB. Breaking for the native API:
  `zerodb::EnvOpenOptions::open` is now `unsafe`, with heed's contract (only
  ZeroDB writes the file), and `get_file_trust` returns `Option<FileTrust>`,
  `None` for the default. `zerodb-tools` always validates. Divergence D-019
  now records validation as the opt-in.
- **On-disk `format_version` 3: bounded free-page records** (ADR-0037). A
  transaction that frees many pages stores its list as several records of at
  most 249 ids (4 KiB pages; 1,017 at 16 KiB), keyed by its transaction id and
  the low end of each record's page range, instead of one record on a long
  overflow run. A later commit that draws pages from that list reads and
  rewrites only the records it draws from, not the whole list. Format-2
  files are refused at open: migrate with `zerodb-tools upgrade <old-env>
  <new-env>` from this release, one command and one tool version. `zerodb-tools stat` reports the free-page
  records, and `check` verifies their bound and ranges (INV-29).
- **The heed adapter is the `[patch]` target itself.** `crates/heed-zerodb`'s
  package is now named `heed` (version 0.22.1), and the `crates/heed-shim` and
  `crates/heed-shim-unique-txns` re-export crates are removed. The one-line
  `[patch.crates-io] heed = { git = "…ZeroDB" }` gives heed 0.22.1's API. A
  consumer on Meilisearch's heed fork adds `"unique-txns"` to the features of
  one of its own `heed` dependencies, since a `[patch]` cannot enable features
  (docs/USING.md). In cargo commands, select the adapter with `-p heed`.
- **Database handles follow LMDB's lifetime** (ADR-0024). A handle opened in
  a transaction that ends without committing, or whose database was removed,
  is refused with `EINVAL`, or `MDB_BAD_DBI` for a read transaction that began
  while it was valid. Before, a write through a handle from an aborted
  `create_database` re-created the database. Freed slots are reused, and
  `max_dbs` counts the databases open now. Two cases are stricter than LMDB
  (D-026).
- **`zerodb-tools` work on live environments.** `stat`, `dump` and `check`
  attach read-only through the lock file and read one pinned snapshot while
  other processes write. `check` walks the raw file only when the env does not
  open, and only while it holds the lock file exclusively. `load` and
  `migrate-from-lmdb` refuse a destination another process has open.
- **`zerodb-tools load` streams its input** (#63): memory stays at about one
  64 MiB batch whatever the dump's size (a 1.4 GB dump: 2,420 → 157 MiB), and
  the loaded file is denser (379 instead of 619 MiB for a 0.7 GB dump; LMDB
  367).
- **`zerodb-tools check` walks large environments on up to 16 threads**
  (#65); findings and their order do not depend on the thread count.
- **Multi-page values reuse runs freed by different transactions** (ADR-0029):
  under churn, files stay within 1.06–1.10× of LMDB's size instead of growing
  to 1.6–2.4×. Divergence D-027 (b) is resolved.
- **Branch and leaf pages split at the end on ascending inserts**, as LMDB
  does, so ascending loads build LMDB's page counts (20,000 ascending keys at
  4 KiB: 480 branch pages instead of 949).
- `Env::clear_stale_readers` frees the slots of dead processes and returns how
  many, as `mdb_reader_check` does.
- `Env::info()` and `Env::stat()` include other processes' commits, and
  `info().num_readers` counts their readers, as LMDB's high-water mark does.
- `PREV_SNAPSHOT` with a lock file behaves as in LMDB: other processes wait
  for the opener's first commit, which is durable but not published. A
  writable `PREV_SNAPSHOT` open fails with `EAGAIN` while another process has
  the env open. Two cases differ (D-025).
- `NO_LOCK` is honored by the heed adapter (it was ignored), and
  `Env::flags()` reports it.
- A `READ_ONLY` open on read-only media runs without a lock file.
- `max_readers` and `max_dbs` are checked before the lock file is created,
  and a joining process adopts the lock file's reader count.
- Opening with a map smaller than the data rounds it up, as LMDB does; a map
  above 2^47 bytes is refused.
- A durable `WRITE_MAP` commit flushes only the used part of the file, as
  LMDB does (ADR-0026).
- Copy-on-write copies only a page's used bytes, as `mdb_page_copy` does
  (ADR-0030). The format is unchanged, but files written in heap and in-place
  `WRITE_MAP` modes can now differ in unused bytes.
- Raw (non-compacting) copies read the data file: an APFS clone on macOS and
  `copy_file_range` on Linux XFS, btrfs and bcachefs (ADR-0032). A 3.2 GiB
  copy on APFS went from 20 s to 0.19 s. The output is unchanged.
- `zerodb-core`: `DirtyStore::sorted_pgnos` is replaced by
  `sorted_pgnos_into`, which fills a caller's buffer.
- `zerodb-tools dump` streams each database to its output instead of
  holding the whole environment in memory, and `migrate-from-lmdb` commits
  about every 64 MiB and grows the map when it fills, as `load` does.
- `zerodb-tools` rejects an option with a missing or unparseable value (such
  as `--page-size abc`) instead of treating it as a path.

### Performance

Ratios are ZeroDB time ÷ LMDB time on Graviton4 unless stated; details in
[docs/PERFORMANCE.md](docs/PERFORMANCE.md).

- Small commits after a large delete no longer pay for the size of the delete
  (ADR-0037, format 3). On a macOS laptop with 16 KiB pages, the median
  single-put no-sync commit after a 192,000-page delete went from 513 µs
  (22.8×) to 25 µs (1.12×), and after a 6,000-page delete from 32.5 µs
  (1.90×) to 21.8 µs (1.27×). A durable commit after a 96,000-page delete costs
  the same as with no delete.

- Commit writes carry at most 256 KiB per `pwritev` call, LMDB's 64 pages
  at 4 KiB (#135). Larger calls left the file in 2 MiB page-cache folios on
  kernels that use large folios (XFS, recent ext4), and every later commit
  rewriting one page inside one paid far more kernel time. After a 10M-key
  load, a single-put no-sync commit's p50 went from 12.1–12.6 µs to 8.7–8.8 µs
  (LMDB 7.6–7.9 µs); Meilisearch v1.55.0's hackernews additions 1.00× → 0.92×,
  movies indexing and search flat. Bulk commits of fresh large values pay for
  the extra calls: `put/val/v4k` 0.99× → 1.10×.
- `WRITE_MAP` bulk writes find dirty pages with two bits per page instead of
  a hash probe, and read them at their own offset in the map, as LMDB does
  under `MDB_WRITEMAP` (#13). With `WRITE_MAP`: `put/order/seq` 1.12× →
  0.99×, `commit/batch/n10k` 1.11× → 1.00×, `put/api/reserved` 1.30× → 1.12×;
  nothing changes without `WRITE_MAP`.
- Write transactions reuse the previous one's containers, as LMDB's
  `me_txn0` (#8): 5 heap allocations per single-put commit instead of 19.
  `commit/batch/n1` 1.26× → 1.17×.
- The write transaction handle is 424 bytes instead of 888, and a read
  transaction 208 instead of 384 (#146): state most transactions never touch
  lives in the env's reused write-txn carry, and the validated-pages memo's
  upper levels behind one lazily allocated box, so beginning and committing a
  transaction copies less. An empty write txn takes 3.0 % fewer cycles
  (laptop).
- Cursor deletes step in place and keep their path across left-sibling
  rebalances (#137): `del/cursor/drain` 2.41× → 1.66×, `del/cursor/rev`
  3.06× → 1.50×, `del/clear/all` 1.73× → 1.43×.
- Rebalances move cells byte for byte and rewrite separators in place
  (ADR-0028): `del/bulk/half` 2.46× → 1.30× (laptop).
- Write-cursor puts keep their position, including across splits (#7, #138):
  `put/cursor/rewrite` 2.50× → 1.37×; `APPEND` puts 1.26× → 1.21×.
- The validated-pages cache has one slot per page of the file: random gets on
  a 10M-key file 1.32 → 1.23 µs p50.
- Full scans read entries from the leaf in hand, and trusted mode no longer
  records leaves: `scan/full/fwd` 2.25× → 1.45×, and about 1.0× in trusted
  mode.
- `first` and `last` descend without building a cursor, as point gets do
  (#147): 61.9 → 41.7 ns per call against LMDB's 54.5 (1.14× → 0.77×,
  laptop).
- `skip` crosses whole leaves without decoding the entries it passes.
- Short read transactions reuse their memory on the same thread (#25).
- The meta checksum uses the ARMv8 `crc32c` instructions on aarch64
  (ADR-0031), elsewhere slicing-by-8 tables.
- The lock file costs about +30 ns per write commit and +7 ns per read txn;
  reopening an env is at parity with LMDB (36.4 vs 37.8 µs), since the lock
  file is rebuilt in place.

### Fixed

- **`clear` of the main database now commits a new transaction** even when
  the database was already empty, as LMDB's `mdb_drop` does: the commit takes
  a new txnid and writes a meta (SPEC 04 TXN-74).
- **heed adapter: `get_greater_than` on a database with a custom key
  comparator** returns heed's result. heed seeks in the database's order but
  then compares the found key with memcmp, so with a custom comparator it can
  skip an entry; the adapter returned the least entry strictly greater.
- **heed adapter: an empty key as a range's seek bound** (the start of
  `range` and `range_mut`, the end of `rev_range` and `rev_range_mut`) now
  yields `BadValSize` before the entries, and `delete_range` with an empty
  start bound returns `Io(InvalidInput)` without deleting anything, as heed
  does on LMDB. The adapter treated the empty key as the smallest key.
  `del_current` on a write iterator that has not yet sought (before its
  first item, or right after that error) returns `Io(InvalidInput)`
  (`EINVAL`) as LMDB does, instead of `Ok(false)`.
- **heed adapter: `Env::info().number_of_readers` is 0 with `NO_LOCK`**, as
  in LMDB, which has no reader table then.
- A failed meta write (commit step C4) or meta barrier (C5) now writes the
  meta slot's previous bytes back and poisons the environment, as LMDB marks
  its environment fatal (SPEC 06 REC-13, ADR-0047). Before, a failed meta
  write left the environment writable, and a short write that carried the
  whole meta, followed by a write transaction interrupted between its page
  writes and its meta write, could leave the file corrupt. Read transactions
  keep working on the poisoned environment; LMDB refuses them.
- `zerodb-tools check` on a file it walks raw no longer reports INV-3 for a
  partial page past the high-water. A write that extended the file and failed
  part-way (a short write on a full device) leaves one; no snapshot reads it.

- **A commit no longer fails when the free-list save converges slowly**
  (ADR-0044). The save loop was limited to 64 rounds, a number its
  termination proof did not give; past it the commit panicked, and a retry
  of the same batch was likely to panic again. After 8 rounds the save now
  stops reusing free pages and extends the file by a few pages, which ends
  it. The remaining guard is computed from the proof (SPEC 05 GC-13,
  GC-13a). No test, crash or stress run has needed more than 3 rounds.
- `LeafRef::new` and `BranchRef::new` reject a buffer shorter than the page
  size, and `LeafMut::lookup` bounds-checks its reads. Both could read out of
  bounds from safe code when called directly; the engine always passed whole
  pages.
- `zerodb-tools check` no longer reads the whole data file into memory when
  the environment cannot be opened; it walks a read-only map.
- A `pwritev` interrupted by a signal is retried, not reported as an error.
- `remove_span` leaves the page unmodified when it returns an error.
- `zerodb-tools` rejects unexpected extra arguments.
- heed adapter: `Database::put_reserved` returns `Io(UnexpectedEof)` when the
  closure writes fewer bytes than it reserved, as heed does. It returned `Ok`
  with a zeroed tail.
- heed adapter: the write cursor's `put_current_reserved_with_flags` now
  reserves the value inside the page and runs the closure on it, as heed does
  (`mdb_cursor_put` with `MDB_RESERVE`), instead of filling a heap buffer and
  copying it in. A put rejected by its flags or size checks no longer runs the
  closure; a short write returns `Io(UnexpectedEof)` and a failing closure its
  `Io` error, both with the reserved entry in place; a same-size overwrite
  hands the closure the old value's bytes; and a rejected `NO_OVERWRITE` or
  `APPEND` leaves the cursor where LMDB does. The native API gains
  `RwCursor::put_reserved`.
- The write cursor's `put_current_with_options` (natively `RwCursor::put`)
  leaves the cursor where LMDB does when it returns `KeyExist`: on the existing
  key under `NO_OVERWRITE`, on the last entry under `APPEND`. It left the
  cursor where it was, so the next `next()` yielded a different entry.
- A commit no longer panics with "freelist_save failed to reach a fixed
  point" when the committing transaction's freed-page record sits at an
  overflow page-count boundary.
- An environment whose directory was deleted while open no longer makes an
  unrelated open fail with `EnvAlreadyOpened` on filesystems that reuse inode
  numbers at once (#123).
- Under corruption, a page error met while `skip` crosses leaves is returned
  as an item instead of ending the iterator silently.

- A read transaction in one thread no longer holds a borrow of the whole
  map while the writer of the same process stores into free pages of it
  (in place under `WRITE_MAP`, by `pwrite` otherwise). The bytes read were
  never written, but the borrow covered bytes that changed, which Rust's
  aliasing rules forbid; miri reported it. Every borrow now covers only the
  page, overflow run or value read, and the raw `Env::copy` writes the map to
  the file with `pwrite` from the map's address (ADR-0021 amendment 1).
- The safety contract of the heed adapter's write-iterator `unsafe fn`s
  (`del_current`, `put_current` and the other cursor writes) now matches
  heed's: no key or value the iterator yielded may be held across the call,
  not only the current entry's.

### Removed

- Re-exports from `zerodb` that were internals: `build_multi_db_image`,
  `EnvStream`, `NamedDbData`, `PageSink`, `DEFAULT_FILL_PERMILLE`, `KeyCmp`
  and `FIRST_DATA_PGNO`; and the `EnvOpenOptions` getters
  `get_sequential_writes`, `get_max_dirty_bytes`, `get_max_dbs` and
  `get_max_readers`.
- `zerodb-io` exports only `probe_page_size` among its file helpers; `Mmap`,
  `MmapWritable` and the page read and write helpers are now private.
- The `crossbeam-utils` dependency.
- The heed adapter's unreleased `lock_file(bool)` setter: `NO_LOCK` is the
  opt-out.

### Known limits

- Using an `Env` in a child after `fork()`, and sharing an environment across
  PID namespaces, are unsupported. `Env::sync` only serializes with this
  process's commits. On macOS, a writer that takes over from a dead writer
  does not free dead readers' slots, where LMDB does (D-028, proposed); call
  `clear_stale_readers` (SPEC 04 §12.1).
- **Platforms:** Linux (x86-64, aarch64) and macOS (aarch64) are tested in
  CI. Windows is not supported: the crates stop at a `compile_error!` there,
  instead of dozens of unresolved Unix imports. ADR-0046 proposes the Windows
  design (draft). The tiers are in `docs/USING.md#platform-support`.

## [0.2.0] - 2026-10-05

First published release. **On-disk `format_version` 2.** Files are not LMDB
files, and files written by development builds before 2026-10-05
(`format_version` 1) are refused at open: migrate with `zerodb-tools dump` built
from the older tree, then `zerodb-tools load` from this release. LMDB
environments migrate with `zerodb-tools migrate-from-lmdb` (an opt-in build
feature that links C LMDB).

### What ZeroDB is

A pure-Rust, transactional, memory-mapped key-value engine with LMDB's
architecture: a single writer, MVCC readers that never wait on a write
transaction (beginning one takes a short mutex to pin the snapshot),
copy-on-write B+trees,
double-buffered CRC32C meta pages and reader-gated free-page reuse. It ships
behind a 1:1 re-implementation of the API of heed 0.22.1 (the Rust LMDB wrapper
Meilisearch uses), and its behavior is checked against the LMDB fork
Meilisearch runs.

- **Use the engine directly:** `zerodb = "0.2"` from crates.io (with
  `zerodb-core` and `zerodb-io`). `zerodb-tools` (`stat`, `dump`, `load`,
  `check`, `migrate-from-lmdb`) installs with `cargo install zerodb-tools` or
  from the binaries attached to this release (linux x86-64, linux aarch64,
  macOS aarch64).
- **Drop it under a heed consumer:** `[patch.crates-io] heed = { git =
  "https://github.com/qdequele/ZeroDB", tag = "v0.2.0" }`. The heed adapter is
  git-only because cargo needs a crate named `heed` for the patch. Meilisearch
  and hannoy build against it with no source changes.

The full coverage matrix of heed items and LMDB features is
[`docs/LMDB-COMPATIBILITY.md`](docs/LMDB-COMPATIBILITY.md); intentional differences from
LMDB are in [`docs/LMDB-COMPATIBILITY.md#behavior-differences`](docs/LMDB-COMPATIBILITY.md#behavior-differences).

### Features

- The heed 0.22.1 surface, including nested read transactions inside a write
  transaction (the LMDB-fork feature milli depends on), `PREV_SNAPSHOT`,
  read-only environments, `copy_to_file`/`copy_to_path` with and without
  compaction, and the `NO_SYNC`/`NO_META_SYNC`/`MAP_ASYNC` durability modes.
- **In-place `WRITE_MAP`**: a write transaction's dirty pages live directly in
  the writable map, as with LMDB's `MDB_WRITEMAP` — no heap staging and no copy
  at commit (ADR-0021).
- **Bounded write-transaction memory**: past a dirty-page limit
  (`EnvOpenOptions::max_dirty_bytes`, by default LMDB's 131,072 pages) a write
  transaction spills dirty pages to the file, as LMDB does (ADR-0017).
- `NO_READ_AHEAD` is honored as in LMDB (`madvise(MADV_RANDOM)` on the map).
- Opt-in, default off: trusted-file mode (`FileTrust::trust_contents()`), which
  skips read-path page validation as LMDB does (ADR-0014), and a
  sequential-writes fast path with a per-database override (ADR-0015).
- Extensions beyond heed: `Env::sync(force)`, `Env::reader_list()`,
  `Env::live_readers()`, `EnvOpenOptions::page_size` (4 KiB–64 KiB, chosen at
  creation), `copy_to_path_with_progress`, safe custom key comparators on named
  databases, and compaction that streams with memory bounded by tree depth ×
  page size.
- `zerodb-tools`: `stat`, `dump` (mdb_dump-shaped logical format), `load`,
  `check` (invariant checker), `migrate-from-lmdb`.

### Performance

ZeroDB runs its consumers at LMDB-level performance (ratios are ZeroDB time ÷
LMDB time; below 1 is faster):

- **Meilisearch v1.53.1**, on this release's code (2026-10-05, x86-64 bench
  server): movies indexing 1.01×, incremental hackernews additions 0.99×, movies
  search 0.94× (2026-10-05 run).
- **hannoy v0.1.7-nested-rtxns** (2026-09-28): HNSW build 0.84–0.89×, search
  0.95× (2026-09-28 run).
- **YCSB** (rust-storage-bench, Graviton4 NVMe): durable YCSB B at 1.08× LMDB's
  throughput; with `WRITE_MAP`, no-sync YCSB at 1.6–1.7× default LMDB's
  throughput, still behind LMDB's own `WRITE_MAP`. The cross-engine results are
  from the 2026-09-30 public-suite run.

Where ZeroDB stands per area, which LMDB techniques closed each gap, and what
remains: [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md). Every
performance experiment, kept or reverted, is a line in
[`benches/results/perf-ledger.jsonl`](benches/results/perf-ledger.jsonl).

### Verification

- **Differential testing** against the exact LMDB fork Meilisearch ships: every
  PR runs the workspace suite (653 tests at this release), a 10-minute
  differential fuzz on x86-64 and aarch64, `miri` on the core, `loom` on the
  reader table and a crash-injection smoke; nightly runs add a 4-hour fuzz,
  10,000 crash cycles and a reader/writer stress test.
- **Consumers**: Meilisearch v1.53.1 and hannoy run on this release with no
  source changes
  (the benchmarks above). Their own test suites (milli 271 lib + 92 integration
  tests, index-scheduler 80 tests, hannoy) last passed on ZeroDB on 2026-09-09,
  before spilling, in-place `WRITE_MAP` and `format_version` 2; they were not
  re-run for this release.
- **Hostile or corrupt files** fail with typed errors instead of crashing: open
  refuses page references beyond the file, the read path refuses pages above
  the snapshot's high-water mark instead of `SIGBUS`, the free list is validated
  before reuse, and files are created `0600` and never through a planted
  symlink. A fuzz target feeds arbitrary bytes to `open`. Scope:
  [`SECURITY.md`](SECURITY.md).

### Requirements

- **MSRV 1.98** (the toolchain Meilisearch pins). Developing ZeroDB itself
  (oracle, benches, fuzzers) needs a current stable toolchain.
- **Platforms**: linux-aarch64 (primary), linux-x86_64, macOS aarch64.

### Known gaps

- Not supported: `DUPSORT`/`DUPFIXED` and the other `DatabaseFlags`, nested
  *write* transactions, multi-process access (no lock file), `Env::resize`,
  `Env::set_flags`, `get_or_put*`, `MDB_NOSUBDIR` (refused at open),
  encryption. Each is a documented entry in `docs/LMDB-COMPATIBILITY.md#behavior-differences` or a row in
  `docs/LMDB-COMPATIBILITY.md`; none is used by Meilisearch or hannoy.
- Not yet run: the 24-hour fuzz soak and a 64 KiB-page kernel.
- heed's `WithTls` read transactions compile but are not thread-pinned;
  `clear_stale_readers` returns 0 (correct for a single-process engine).

[Unreleased]: https://github.com/qdequele/ZeroDB/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/qdequele/ZeroDB/releases/tag/v0.2.0
