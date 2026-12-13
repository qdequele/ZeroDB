# Using ZeroDB

There are two ways to use ZeroDB:

- **The native API, crate `zerodb`.** It is heed-shaped and works on byte
  slices. Use it for new code.
- **The heed drop-in.** A consumer that already uses `heed` 0.22 switches
  engines with one `[patch]` line and no source changes. Meilisearch and
  hannoy run this way; Meilisearch 1.55 and later needs two more manifest
  edits, described [below](#as-a-heed-replacement).

The defaults match LMDB. Every option below that trades safety for speed is
opt-in on purpose, and each section states what it costs next to what it gains.

## Getting started

<!-- BEGIN main-vs-release note: delete this block at the next release. -->
> **This page describes `main`, which is ahead of the 0.2.0 release.** The
> `0.2` crates and the `v0.2.0` tag used in the install lines below differ
> from it: in 0.2.0 `open` is a safe `fn`, pages are validated by default, an
> environment belongs to one process (there is no lock file and no
> `Env::resize`, so [Multiple processes](#multiple-processes) does not
> apply), the on-disk format version is 2 where `main` writes 3, and
> the `unique-txns` feature does not exist. To build against `main`, replace
> `"0.2"` with `{ git = "https://github.com/qdequele/ZeroDB", rev = "<commit>" }`
> and `tag = "v0.2.0"` with `rev = "<commit>"`, where `<commit>` is a commit
> of `main`. The [README](../README.md) has the same list as a table.
<!-- END main-vs-release note -->

### Native API

```toml
[dependencies]
zerodb = "0.2"
```

```rust
use zerodb::EnvOpenOptions;

// SAFETY: only ZeroDB writes this environment's files (see `open`'s
// contract, the same as heed's and LMDB's).
let env = unsafe {
    EnvOpenOptions::new()
        .map_size(1 << 30) // largest size the data file may grow to
        .max_dbs(8)
        .open("my-env")?   // a directory; it must exist
};

let mut wtxn = env.write_txn()?;
let db = env.create_database(&mut wtxn, Some(&b"users"[..]))?;
db.put(&mut wtxn, b"alice", b"admin")?;
wtxn.commit()?;

let rtxn = env.read_txn()?;
assert_eq!(db.get(&rtxn, b"alice")?, Some(&b"admin"[..]));
```

A runnable version is in
[`crates/zerodb/examples/basic.rs`](../crates/zerodb/examples/basic.rs):
`cargo run -p zerodb --example basic`.

### As a heed replacement

```toml
[patch.crates-io]
heed = { git = "https://github.com/qdequele/ZeroDB", tag = "v0.2.0" }
```

The patch target is `crates/heed-zerodb`, ZeroDB's heed adapter, whose package
is named `heed`. It gives heed 0.22.1's API.

Meilisearch v1.55 builds against Meilisearch's heed fork, whose API
differs (unique transactions, ADR-0027). The adapter has it behind the
`unique-txns` feature. A `[patch]` cannot turn on a feature, so also add it to
one of your own `heed` dependencies, milli's in Meilisearch:

```toml
heed = { version = "0.22.1", default-features = false, features = ["unique-txns", "serde-json", "serde-bincode"] }
```

Meilisearch patches heed to its fork under `[patch.crates-io]`; replace that
line with the ZeroDB one, and add a `[patch."https://github.com/meilisearch/heed"]`
table with the same line for crates that take heed from the fork's git
repository. `scripts/consumer.sh` does all of this on a Meilisearch checkout.

Meilisearch v1.56 and later depend on heed 0.23, which the adapter does not
provide: a `[patch]` on it is ignored and the build keeps C LMDB.

Two things change underneath:

- **The data file is not an LMDB file.** Migrate existing environments with
  `zerodb-tools migrate-from-lmdb`, or with `mdb_dump` followed by
  `zerodb-tools load` ([TOOLS.md](TOOLS.md)).
- **Some LMDB features are not supported**, such as `DUP_SORT`, nested write
  transactions and `NO_SUB_DIR`. The full list is in
  [LMDB-COMPATIBILITY.md](LMDB-COMPATIBILITY.md).

## Durability

By default every commit is durable when `commit()` returns, as in LMDB: the
data pages are flushed, then the meta page.

| Option | A commit pays | A crash can lose |
|---|---|---|
| default | two flushes (data, then meta) | nothing committed |
| `NO_META_SYNC` | one flush (data) | the last commit's meta update |
| `NO_SYNC` | no flush | every commit since the last explicit sync |
| `WRITE_MAP` with `MAP_ASYNC` | an asynchronous `msync` | as `NO_SYNC` |

With the default and `NO_META_SYNC`, a crash always leaves a consistent file:
the engine reopens on the newest meta page that is fully on disk. With
`NO_SYNC` or `MAP_ASYNC`, the file stays consistent only if the filesystem
writes data before the meta that points at it. An OS crash or power loss on a
filesystem that reorders writes can corrupt the file, as with LMDB (SPEC 06,
REC-11).

**Checkpoints.** A program that makes many small commits can open with
`NO_META_SYNC` or `NO_SYNC` and make the environment durable at points it
chooses, such as once per batch or per scheduler tick:

- `Env::force_sync()` is the heed call: `mdb_env_sync(env, 1)`, a real barrier.
- `Env::sync(force)` is the full `mdb_env_sync` (a ZeroDB extension). With
  `force = false` it does nothing on a `NO_SYNC` env, and issues an
  asynchronous `msync` under `MAP_ASYNC`.

## Performance options

### `NO_READ_AHEAD`: random reads bigger than memory

The map is advised `MADV_RANDOM`, so the kernel stops reading ahead around page
faults, exactly as LMDB does with `MDB_NORDAHEAD`. It matters when the data does
not fit in memory and reads are random. In one bigger-than-RAM test, an env
without the flag read about 10 GB from disk in 60 s for a 1.5 GB database,
because every fault pulled in a readahead window nobody needed
(2026-09-29 benchmark run).

The flag applies to the whole environment. If one environment holds both
random-access data (such as a vector graph) and data read in sequential scans,
check that the scans do not slow down. The flag does not replace explicit
prefetching (`MADV_WILLNEED` on pages the application knows it will read); the
two are complementary.

### `WRITE_MAP`: write dirty pages in the map

Dirty pages are written straight into a writable map, instead of being staged
on the heap and copied in at commit (ADR-0021). On YCSB with no-sync writes
(Graviton4, local NVMe, 10 M × 128-byte records), it makes ZeroDB 1.6–1.7×
faster than default LMDB, while still trailing LMDB's own `WRITE_MAP`.

**Cost:** a stray write through a dangling pointer anywhere in the process can
corrupt the database file directly. This is the same trade LMDB's
`MDB_WRITEMAP` makes.

### Page validation

By default ZeroDB trusts the pages it reads from the data file, as LMDB does
(ADR-0034): `open` is `unsafe`, and its contract is that the file was written
by ZeroDB and nothing else modifies it. Page-number bounds checks stay, so
reads never leave the map, and the meta pages are always checked at open.

`EnvOpenOptions::file_trust(FileTrust::VALIDATE)` checks every page the first
time a transaction reads it, so a corrupt or hostile data file yields a typed
error instead of undefined behavior (ADR-0014). Use it for files of uncertain
origin, such as an imported snapshot, or run `zerodb-tools check` on them
first. `zerodb-tools` always validates.

**Cost:** full scans take 1.4–1.55× as long as with trusted pages, and
random point gets about 10 % longer (Graviton4, 2026-10-31).

### Sequential writes

`EnvOpenOptions::sequential_writes(true)` sets an env-wide default, and
`Env::set_sequential_writes(&db, Some(bool))` overrides it per database
(ADR-0015). A put whose key sorts after the last key goes straight to the
rightmost leaf instead of descending from the root. Results and files are
identical either way.

**Cost:** ascending and `APPEND` loads get 14–24 % faster, but random-key puts
get 3–5 % slower. Turn it on for tables whose keys only grow (internal ids,
timestamps), and leave it off for random keys.

### Sorted runs

When you already hold entries sorted by key, as an indexer's merge produces
them, write them as one run instead of one `put` each (ADR-0054, beyond
LMDB):

```rust
// heed adapter; the native and typed `Database`s have the same two calls.
db.put_sorted(&mut wtxn, entries.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))?;

// Or entry by entry, when the entries arrive one at a time:
{
    let mut w = db.sorted_writer(&mut wtxn)?;
    for (k, v) in &entries {
        w.put(k, v)?;
    }
} // drop the writer before using `wtxn` again
```

Every entry is a plain `put`: it inserts or replaces, and nothing is refused
for being out of order. Entries whose keys sort after the database's last key
are appended at the right edge of the tree from a path the writer holds, with
no descent per entry; the others go through the ordinary put. A run whose
keys all sort past the previous last key leaves the file a loop of `APPEND`
puts would write; for keys inside the tree, where `APPEND` would refuse,
the result is that of `put`. `put_sorted` stops at the first error, with the
entries before it applied.

**Cost:** none for callers that do not use it. For runs past the last key,
a profile puts the put path at about 0.53× an `APPEND`-put loop with
`sequential_writes`, an estimate from profile samples; whole transactions,
commit included, measured 0.54–0.68×, in two A/B runs that are not valid
verdicts because the LMDB control drifted (Apple M6, 2026-12-13, ADR-0054).
Entries that land inside the tree cost what `put` costs.
Use it for loads into new databases and for the tail of sorted updates.

### Dirty memory bound

A write transaction keeps its modified pages in memory until it commits. Past
a limit (by default LMDB's 131,072 pages), it spills them to the file and keeps
going, as LMDB does. `EnvOpenOptions::max_dirty_bytes(bytes)` sets the limit in
bytes (ADR-0017). Lower it to bound the memory of very large transactions;
results and files never depend on it.

### Map growth

By default `map_size` is fixed, as in LMDB: the whole size is mapped at open
(and, under `WRITE_MAP`, the data file is set to it), and a write that needs
more fails with `MdbError::MapFull`. `EnvOpenOptions::initial_map_size(bytes)`
maps only `bytes` at open and lets write transactions grow the map, and the
file under `WRITE_MAP`, up to `map_size` (ADR-0036). `map_size` becomes a
ceiling: `MapFull` comes only there, at the same point as with a fixed map of
that size, and `info().map_size` reports it. Opening fails with
`InvalidInput` when `bytes` is above `map_size`. The address space mapped then
follows the data, so a generous ceiling costs nothing up front: each new
mapping is at most twice the previous one, earlier mappings stay mapped until
the environment closes, and together they stay below about four times the
data. `map_size` caps the logical size, not the length of a mapping, so the
last mapping can be longer than it. An existing data file longer than `bytes`
is mapped whole at open, whatever the data needs; a file once opened with
`WRITE_MAP` and a fixed map is that long. Under `WRITE_MAP`, the first
process to open the environment sets the file's length at open; a process
that joins later grows the file when it begins a write transaction. The file
is never shrunk; give space back with a compacting copy.

## Multiple processes

The lock file is on by default, so several processes can open one environment
at once, each with any number of readers and one writer at a time across all of
them (ADR-0023).

- `NO_LOCK` (heed), or `lock_file(false)` natively, creates no lock file. The
  environment is then single-process, and keeping other processes out is up to
  you, as with `MDB_NOLOCK`.
- `Env::clear_stale_readers()` frees reader slots that dead processes left
  behind, as `mdb_reader_check` does. `Env::reader_list()` shows who holds
  slots.
- If another process grows the map, a txn begin returns
  `MdbError::MapResized`. Call `resize(0)` to adopt the new size, then begin
  again. With `initial_map_size`, the begin follows the growth itself, up to
  this process's `map_size`.
- Do not use an `Env` in a child after `fork()`, and do not share an
  environment across PID namespaces.

## Platform support

| Tier | Targets | What runs |
|---|---|---|
| Tested, supported | Linux x86-64; Linux aarch64 with 4 KiB pages | Every PR: the full CI (fmt, clippy, tests, differential fuzz; miri, loom and the crash smoke on x86-64). Nightly: long fuzz, full crash run, stress |
| Tested, supported | macOS aarch64 (Apple silicon, 16 KiB pages) | Every PR: clippy, the test suite and the crash smoke. No fuzz, miri, loom or nightly runs |
| Builds, best effort | Linux aarch64 with 64 KiB pages (such as RHEL for ARM); macOS x86-64; Linux on other 64-bit architectures | Same code paths as a tested target, but no CI runs them |
| Unsupported | Windows | Fails to build with a `compile_error!`. A design is proposed in [ADR-0046](adr/0046-windows-support.md), awaiting approval |
| Unsupported | Other Unix systems (FreeBSD and others); 32-bit targets | Never built or tested |

The primary target is Linux aarch64 (AWS Graviton). The database page size is
independent of the OS page size, so a store created on one platform opens on
another.

### What differs on macOS

| Difference | ZeroDB on macOS | Covered by |
|---|---|---|
| Durability barrier | `File::sync_data`, which Rust implements with `fcntl(F_FULLFSYNC)` on Apple systems; macOS has no `fdatasync`. LMDB also uses `F_FULLFSYNC` there. Under `WRITE_MAP`, a synchronous `msync` is followed by the same call, since `msync` alone is not a durability barrier on macOS (SPEC 06 REC-12) | Every committing test runs the call. No test can observe which system call std issues without tracing privileges, and the crash harness models barriers in its fault backing rather than on a device |
| Cross-process writer lock | An `fcntl` record lock on byte 1 of the lock file instead of a futex word (SPEC 04 LCK-4); the kernel releases it if the owner dies | `zerodb/tests/multi_process.rs`: `writers_in_two_processes_exclude_each_other`, `killed_writer_lock_is_taken_over`, `writer_lock_released_on_another_thread_admits_another_process`; the `mp` crash mechanism (`just crash-test-quick`) |
| Dead readers at a writer takeover | Not freed: a record lock does not report its previous owner, so a takeover looks like an ordinary acquisition. LMDB on macOS does free them, as on Linux ([D-028](LMDB-COMPATIBILITY.md#d-028), awaiting a decision). Run `Env::clear_stale_readers` to free them (see below) | `lmdb_reaping_observation.rs::observe_writer_takeover` pins LMDB's behavior on both systems; `multi_process_differential.rs::killed_writer_takeover_matches_lmdb` runs on Linux only, because ZeroDB differs on macOS |
| 16 KiB OS pages (Apple silicon) | A database page can be smaller than an OS page. The heed adapter creates stores at the OS page size, 16 KiB, as LMDB does; the map length and ranged `msync` round to 16 KiB | `heed-zerodb/tests/apple_silicon.rs` (4 KiB and 8 KiB stores with and without `WRITE_MAP`, the 16 KiB default, and a check that the runner has 16 KiB pages); `heed-zerodb/tests/extensions.rs::omitting_page_size_defaults_to_the_os_page_size`; `heed-zerodb/tests/boundary.rs` |
| Read-ahead hint | `NO_READ_AHEAD` applies `madvise(MADV_RANDOM)` on both systems | `zerodb/tests/no_read_ahead.rs` runs on both; only Linux exposes the advice (`/proc/self/smaps`), so only there does it check that the hint took effect |
| Raw environment copy | `copy_to_file` clones the data file with `fclonefileat` where Linux uses `copy_file_range` (ADR-0032) | `zerodb/src/copy_tests.rs`, which checks each system's path |

On macOS, a writer that follows a writer process that died does not free the
reader slots of other dead processes, where LMDB does. Those slots hold back
page reuse, and the file grows, until `Env::clear_stale_readers` runs or
every process has closed the environment and the next one opens it. A long-running multi-process
deployment on macOS should call `clear_stale_readers` after a crash.

## Build settings

Cargo applies `[profile]` settings only from the final binary's workspace, so
build tuning belongs to the consumer, not to ZeroDB.

- **`codegen-units = 1` is ZeroDB's worst case relative to LMDB**, not its best:
  it measured slower than the default 16 on most read benchmarks. ZeroDB marks
  its hot read-path helpers `#[inline(always)]`, so a `codegen-units = 1` build
  still inlines them without any flag. That change improved 37 benchmarks at
  `codegen-units = 1` and 31 at 16, with no regressions.
- **Fat LTO** also speeds up heed's own wrapper around LMDB, so it does not
  change the comparison between the two engines.
- **`target-cpu`** (`neoverse-v1` on Graviton3, `neoverse-v2` on Graviton4) and
  **PGO/BOLT** have not been measured yet. To measure them, build the
  benchmark ladder (`just bench`) three ways on one commit: the LMDB control,
  ZeroDB's default build, and ZeroDB with the flag. Compare the flag build with
  ZeroDB's own default build, not only with LMDB: LMDB's C core never sees
  `RUSTFLAGS`, so a win over LMDB may just be a win any Rust code gets on that
  CPU.

Each benchmark report in [`benches/results/`](../benches/results/README.md)
records the build setting its run used.

## Not available yet

| Feature | Use case | Tracking |
|---|---|---|
| Bounded relaxed durability | A crash loses at most a configured window of commits, never consistency. It would replace the `NO_SYNC` plus checkpoint pattern | [#35](https://github.com/qdequele/ZeroDB/issues/35) |

## See also

- [LMDB-COMPATIBILITY.md](LMDB-COMPATIBILITY.md): every heed item and LMDB
  feature, with its status.
- [TOOLS.md](TOOLS.md): `zerodb-tools` (`stat`, `check`, `dump`, `load`,
  `migrate-from-lmdb`).
- [PERFORMANCE.md](PERFORMANCE.md): how ZeroDB compares with LMDB, and why.
- [ARCHITECTURE.md](ARCHITECTURE.md): how the engine works.
