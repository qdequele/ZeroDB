# ADR-0050: A lazy backing: pages fetched on demand, with asynchronous prefetch

- Status: Draft, awaiting approval. Nothing is implemented.
- Related: [LIRA design 09](https://github.com/meilisearch/irbench/pull/17)
  (serverless LIRA, pages served from object storage); the measurements in
  [meilisearch/irbench#19](https://github.com/meilisearch/irbench/pull/19);
  the trace hook of [#197](https://github.com/qdequele/ZeroDB/pull/197);
  ADR-0012 (`will_need`), ADR-0021 amendment 1 (`MapPages`), ADR-0042
  (streaming and incremental export).
- Date: 2026-12-05

## Context

LIRA design 09 proposes serving indexes from object storage. The image of an
environment is published as immutable objects (ADR-0042). A reader opens a
version without downloading it and fetches only the pages its queries read,
keeping them in a local cache file. This ADR covers the engine side of that
read path: a read-only environment whose pages arrive on demand.

**What the measurements say.** IRBench traced every page that ZeroDB's
B+tree read path lends while LIRA answers keyword queries. It then replayed
the traces against a fetch model (30 ms to first byte, 100 MiB/s per GET,
128 KiB fetch units, each query alone on an empty cache):

| Index | GETs per query p50 / p99 | Dependent GETs (critical path) p50 / p99 | One fetch at a time, p50 | 16 in flight, p50 | No limit, p50 / p99 |
|---|---|---|---|---|---|
| 69 MiB (NFCorpus) | 73 / 151 | 5 / 6 | 2.3 s | 281 ms | 156 / 188 ms |
| 522 MiB (FiQA) | 319 / 443 | 6 / 7 | 10.0 s | 1.06 s | 188 / 220 ms |
| 4.1 GiB (ESCI) | 315 / 716 | 6 / 9 | 9.9 s | 1.16 s | 189 / 282 ms |

Three consequences shape this ADR:

1. A read path that blocks on each miss in turn is 10–50 times too slow.
   A lazy backing that only fetches on demand is not worth building on its
   own.
2. The chains of dependent fetches are short, 5–9 GETs, and their length
   does not grow with the index: each lookup is a short B+tree descent.
   Latency is set by how many fetches are in flight at once.
3. The "no limit" model starts each GET as soon as the page pointing to it
   is resident. To get close to it, the engine must be able to start
   many descents at once, before the caller reads their results.

**What the engine offers today.**

- Reads go through the memory map. `MapPages` (ADR-0021 amendment 1) lends
  page-bounded slices. Its soundness rests on one rule: only the single
  writer stores into the region, and only into pages that no slice lent to
  another thread covers.
- Every B+tree read of a map page goes through one function,
  `btree::map_pages`. A writer's in-map dirty page is the one other path,
  `Source::bytes_from_classified`, `Resolved::MapPage`; a read-only
  environment never takes it. Meta slots are read as copies
  (`Backing::read_meta_copy`). `MapPages::whole` serves the environment
  copy only.
- `Backing` is the trait the engine uses to reach the file. `zerodb-io`
  implements it with `MmapBacking`.
- ADR-0012 (Draft) proposes `RoTxn::will_need(bytes)`, a `madvise` hint
  over bytes the caller already holds. A lazy backing needs a hint that
  works *before* the caller holds the bytes. ADR-0012 rejected a key-level
  prefetch (its Option B) because no consumer needed one. This consumer
  needs one.

**Requirements.**

- R1. No slice is ever lent over bytes that are not resident. Reading a
  hole in a sparse file returns zeros, and the engine would treat those
  zeros as a page.
- R2. A file-backed environment's read path keeps its cost. Its warm
  latency must not change beyond the noise of `just bench-ab`.
- R3. A failed fetch is an ordinary `Err` from `get`, from a cursor step,
  or from a prefetch. It is never a signal or a hang.
- R4. Two readers that need the same fetch unit share one fetch
  (single-flight).
- R5. A caller can start many fetches without blocking a thread per fetch.
- R6. No network client and no async runtime in the engine. The consumer
  supplies the bytes through a trait. CONTRIBUTING's dependency allowlist
  is unchanged.
- R7. Scope: one process, a read-only environment, one immutable image.
  Writers keep a full local file. Moving a cache to a new version (design
  09, section 3.3.1) is the consumer's job: it opens a new environment.

## Options

### Option A: a residency method on `Backing`

`Backing` gains `ensure_resident(first_pg, count) -> io::Result<()>`, with a
default that returns `Ok(())`. `Source::Map` carries `&dyn Backing` next to
its `MapPages`, and `map_pages` calls the method before `MapPages::get`.

- Pro: one trait. The file backing's default is empty.
- Con: every page read pays a virtual call, even for a file backing. That
  is a risk to R2 on the hottest path in the engine. The cost must be
  measured, and the call cannot be inlined away.
- Con: `Source` grows by a pointer. `Source` values are built on every
  read entry point.

### Option B: residency carried by `MapPages` (recommended)

`MapPages` gains an optional reference, `resident: Option<&'a Residency>`.
`Residency` is a concrete struct in `zerodb-core`, not a trait object: a
bitmap of atomic words, one bit per fetch unit, plus a pointer to the
fetcher (`&dyn PageFetcher`). `MapPages::get` is unchanged. `map_pages`
calls a new `MapPages::get_resident(off, len) -> Result<&[u8], FetchError>`:

1. If `resident` is `None` (a file backing), it is `get`: one branch on a
   field the CPU predicts, and no call.
2. Otherwise it loads the bits of the units the range covers, with
   `Acquire`. If all are set, it returns the slice.
3. Otherwise it waits on, or starts, the fetch of each missing unit
   (single-flight, below). When the fetch is done, it returns the slice or
   the error.

The lazy backing (`zerodb-io`, `LazyBacking`) owns:

- the sparse cache file, set to the image's length with `set_len`, and its
  `MAP_SHARED` read mapping;
- the `Residency`;
- a pool of fetch threads.

A fetch writes the unit's bytes into the file with `pwrite`, then sets the
unit's bit with `Release`. No slice covers a non-resident unit (R1), so no
reader sees bytes change. This is the `MapPages` contract, with the fetch
thread in the writer's role. A unit is written once and never again for
the life of the environment.

The fetcher is the consumer's code:

```rust
pub trait PageFetcher: Send + Sync {
    /// Fill `buf` with the image bytes at `offset..offset + buf.len()`.
    /// Called on the backing's fetch threads, never on a reader's thread.
    fn fetch(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<()>;
}
```

The S3 client, retries and credentials live behind it, outside ZeroDB (R6).

- Pro: a file backing pays one predicted branch (R2). The residency check
  sits next to the bounds check it extends, at the one choke point that
  already exists. `Source` does not change.
- Pro: `MapPages` is already the type whose contract governs who stores
  where. Residency is the same kind of rule.
- Con: `MapPages` is no longer two words. It is `Copy` and passed by value
  through the read path, so the extra word must be measured with the rest.
- Con: `Residency` is concrete. A second residency policy, such as a cache
  that evicts units, would need this ADR to be amended. Eviction under a
  live map is out of scope anyway: it would break R1 for a slice already
  lent.

### Option C: a separate read path, generic over residency

Make the B+tree read path generic over a `Residency` type parameter,
monomorphized to a no-op for files.

- Pro: zero cost for files, by construction.
- Con: the parameter spreads through `Source`, the cursors, `RoTxn`,
  `Database` and the public API, for one consumer. Every read entry point
  would be compiled twice. That blast radius is out of proportion to the
  one predicted branch of Option B.

### Option D: page faults resolved below the engine (userfaultfd, FUSE)

The engine keeps a plain map, and the kernel or a FUSE daemon fetches on
fault.

- Con: a failed fetch becomes `SIGBUS` or a hang, not an `Err` (R3).
  `userfaultfd` is Linux-only. FUSE adds a context switch per fault and an
  operational dependency. Prefetch would still need its own API.
- Rejected, as in design 09, section 2.

### Prefetch: how the many fetches get started (needed by A, B or C)

All three options above make a read *correct* on a lazy backing. None
makes it fast. Fast needs fetches started ahead of the reads. Two levels:

- **P1. Range hint.** `RoTxn::will_need_pages(pgno, count)` and the
  ADR-0012 `will_need(bytes)` start fetches of the units covering the
  range and return at once. On a file backing they are `madvise`, as in
  ADR-0012. This serves callers that know page numbers or hold bytes. One
  example is hannoy's graph prefetch, which walks values it has already
  read.
- **P2. Lookup prefetch.** `RoTxn::prefetch(db, keys)` and
  `RoTxn::prefetch_range(db, range)` return at once. The backing's fetch
  threads then run each descent in the background: they fetch the root's
  unit, read the branch, fetch the child's unit, and so on to the leaf and
  any overflow run. Independent descents proceed in parallel, up to the
  in-flight budget. The caller's later `get` finds the pages resident, or
  waits on the fetch already in flight (R4). This is the mechanism the "no
  limit" model above assumes. It needs the consumer to know its lookups
  early: a query's words, the posting lists they name, the documents of a
  result page. On a file backing `prefetch` does nothing and returns.

  A background descent reads pages, so it needs a pinned snapshot. It runs
  under the caller's `RoTxn`, borrowed by a handle the caller must keep
  until the prefetch is done or dropped. Dropping the handle cancels the
  descents that have not started. Fetches already in flight complete and
  stay resident.

**Single-flight and budget.** An in-flight table maps a unit to its
waiters, held under a mutex and a condition variable. It is touched only
on a miss, never on the resident path. The budget caps the GETs in flight
per environment (default 64: the 16-in-flight model misses the target on
every dataset measured). A unit that a reader waits on goes ahead of
prefetches still queued.

## Decision

Proposed:

- **Option B** for residency.
- **P1 and P2** for prefetch.
- A fetch-thread pool inside `LazyBacking`, with no async runtime.

Option B meets R1–R3 with one predicted branch on the file path, at the
choke point the engine already has. P2 is the only proposal that reaches
the parallelism the measurements require. Option C's cost in code and
Option D's error model are out of proportion to the gain.

Following CONTRIBUTING rule 6, the work starts with a **spike that tests the
riskiest assumption first**: that Option B's branch and wider `MapPages`
leave the file backing's warm read path unchanged. The spike adds
`Residency` with a heap test fetcher, and nothing else. It is measured with
`just bench-ab` (LMDB, ZeroDB before, ZeroDB after). If the warm path
regresses beyond noise, Option B is reconsidered before any fetch machinery
is written.

## Consequences

**Easier.** An environment can be opened over an image that is not local,
and the cost of a cold query follows the pages it reads. Prefetch becomes a
first-class, cross-platform API, which also gives ADR-0012's consumer
(hannoy) a home.

**Harder.**

- The read path gains its first error that is not about page contents.
  `PageError` gains a fetch variant, or `map_pages` returns
  `zerodb_core::Error`. That choice is open (question 3).
- A lazy environment has new failure modes that need tests:
  - a fetch that fails, is slow or is cancelled;
  - a reader that waits while a prefetch for the same unit is in flight;
  - a prefetch handle dropped mid-descent.
- Pages fetched from object storage are trusted like local pages
  (ADR-0034). Integrity rests on the object store's checksums unless a
  checksum per unit is added (question 5).

**SPEC.**

- SPEC 04 gains rules for the lazy read path (new IDs after TXN-75):
  - a map read lends bytes only for resident units;
  - a unit becomes resident once its bytes are written, and is never
    written again;
  - a fetch error is returned from the read that needed it.
- SPEC 00 gains the open options, `PageFetcher`, `will_need_pages`,
  `prefetch` and `prefetch_range`, as extensions beyond heed.

**Tests.**

- A heap `Residency` with a scripted fetcher, under miri: no lent slice
  over a non-resident unit, and errors surfaced as `Err`.
- Single-flight under loom (`cfg(loom)`, already allowed in `zerodb-core`).
- Differential tests: every read on a lazy environment returns what the
  same image returns on a file backing, for the existing differential
  workloads.
- `just bench-ab` for the file path, required before merge.

**Unsafe.** No new `unsafe` outside `zerodb-io`'s mmap area. `pwrite` into
the cache file is safe code. The rule that makes it sound for concurrent
readers is the `MapPages` contract, extended by the residency bit.

## Open questions for human review

1. Is a fetch-thread pool inside `zerodb-io` acceptable, or should the
   consumer drive fetches (an async trait, with the engine only
   registering wake-ups)? The pool keeps the engine free of a runtime. It
   also means a blocking S3 client, or a bridge from the consumer's
   runtime.
2. Should P2 run descents on the fetch threads, borrowing the caller's
   snapshot, or should the caller run them on its own threads with a
   non-blocking `get` that returns "not resident yet"?
3. Fetch errors: a new `PageError` variant, or `map_pages` returning
   `Error`, with the `Io` variant carrying the fetcher's error?
4. Fetch unit size: fixed at open (128 KiB from the measurements; 256 KiB
   cuts serial time by 7–20% more), or a power of two chosen per image by
   the publisher?
5. Integrity: a CRC32C per unit, published with the image manifest
   (ADR-0042) and checked before the bit is set? The CRC32C code already
   exists (ADR-0031).
6. Pinning: design 09 pins whole databases (hannoy's graphs, the upper
   levels of the main tree) when a version opens. Is that
   `prefetch_range(db, ..)` with a high priority, or a separate call?
7. Multi-process: the bitmap lives in one process. Is one reader process
   per cache file enough? Design 09 has one multi-tenant reader per node,
   so it would be.
