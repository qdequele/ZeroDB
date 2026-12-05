# ADR-0050: Dense, offset-addressed storage for fixed-width records (vectors)

- Status: Proposed. A storage-layout spike is asked for first (CONTRIBUTING
  rule 6); no option that changes the on-disk format is approved.
- Related: ADR-0011 (DUPSORT/DUPFIXED, parked; `P_LEAF2` and `leaf2_ksize`
  are reserved for it), ADR-0012 (prefetch hints, the hannoy consumer),
  ADR-0049 (typed native API), ADR-0051 (aligned values), ADR-0002 §D8 and
  ADR-0045 (format version).
- Date: 2026-12-05

## Context

### The consumer and its access pattern

hannoy, the HNSW index Meilisearch uses, keeps every vector of an index in
one database, in the default (main) tree:

- the key is 8 bytes: `BE(index: u16) ‖ mode: u8 ‖ BE(item: u32) ‖ layer: u8`
  (hannoy 0.3.0 `src/key.rs`), so the items of one index sort by item id and
  are contiguous in the tree;
- the value of an item is `tag: u8 ‖ header ‖ vector` (`src/node.rs`), where
  the header is a distance-specific `Pod` (4 bytes, the norm, for cosine), and
  the vector is `dimensions × 4` bytes of `f32`, or the packed bits of a
  binary-quantized vector;
- every value of one index has the same length.

A search reads vectors at graph-scattered ids, one `get` each, many hundreds
per query. Building reads and writes them in id-ordered batches.

The data is a fixed-width array indexed by a dense `u32`, stored in a structure
built for variable-width, arbitrary keys.

### What the B+tree costs this shape

At 4 KiB pages, `max_node_size` is 2030 (SPEC 02 §4.2). A hannoy cosine item
with key 8 and value `5 + 4d` bytes is inline only while `d ≤ 502`. Above it,
each vector is its own overflow run of `ceil((32 + 5 + 4d) / 4096)` pages
(SPEC 02 §5), never shared (INV-11):

| Dimensions | Value bytes | Pages per vector | Bytes used of bytes allocated |
|---:|---:|---:|---:|
| 384 | 1,541 (inline, at most 2 per leaf) | — | about 77 % of the leaf body |
| 768 | 3,077 | 1 | 75 % |
| 1,024 | 4,101 | 2 | 50 % |
| 1,536 | 6,149 | 2 | 75 % |
| 3,072 | 12,293 | 4 | 75 % |

On top of that, the tree keeps a leaf cell (`8 + 8 + 8` bytes plus a 2-byte
pointer) per vector, and a `get` descends 3 or 4 levels for a million items
before it touches the vector. The upper levels stay cached; the leaf and the
overflow page usually do not.

For an index larger than RAM, the 25–50 % of every vector's pages that hold
no data is page cache the vectors cannot use. That is the main cost, more
than the comparisons of the descent, which the integer compare for 8-byte
keys already makes cheap (`docs/PERFORMANCE.md`).

### Prior art

- **Qdrant** stores dense vectors in a chunked, memory-mapped array: vector
  `i` is at offset `i × size` within a chunk file, with no index structure on
  the read path, and deletions live in a separate bitmap. Its updates are not
  copy-on-write; durability comes from a write-ahead log replayed onto the
  chunks.
- **LMDB** `MDB_DUPFIXED` packs fixed-size items without per-item headers in
  `P_LEAF2` pages, but only as duplicate values under one key, still behind a
  tree descent (ADR-0011).
- **FAISS** flat and IVF indexes keep vectors in one contiguous array per
  list, addressed by offset.

The part of Qdrant's design that fits a copy-on-write engine is the layout
(dense, offset-addressed records in large contiguous runs), not the
write-ahead log or the in-place updates: ZeroDB's crash safety comes from never
overwriting a page a snapshot can see (TXN-62, SPEC 06).

## Options

All options keep ZeroDB's transaction model: a record write copies what it
changes to fresh pages, and readers keep their snapshot.

### Option A — Status quo

Gains: nothing to build. Loses: the density in the table above.

### Option B — Chunking in the consumer, over ordinary values

hannoy stores `C` consecutive items of an index as **one value** under a chunk
key (`index ‖ mode ‖ BE(item / C)`), records at offset `(item mod C) × R`
inside it, with a presence bitmap at the head of the value. At `C = 64`, a
768-dimension chunk is about 197 KB: one overflow run of 49 pages, 98 % used,
instead of 64 runs at 75 %. The 1,024-dimension case goes from 50 % to about
99 %.

- **Engine change:** none. Works on LMDB too.
- **Read path:** a `get` on a tree 64 times smaller, then an offset. Records
  start at a fixed offset from the overflow payload, which is 32-byte aligned
  (ADR-0051), so a consumer that pads `R` gets aligned records.
- **Write cost:** changing one record rewrites its whole chunk value: 197 KB of
  copy-on-write instead of 4 KB. hannoy writes in id-ordered batches, so a
  batch amortizes it; a single-vector update does not. `put_reserved` avoids
  one copy but not the rewrite. `C` sets the trade-off.
- **Crash safety, ARM, GC:** unchanged; these are ordinary values.

### Option C — A fixed-width array type in ZeroDB's API, over ordinary databases

Option B's layout, owned by ZeroDB instead of each consumer:
`ArrayDatabase<R, C>` with `get(&txn, u32) -> Option<&[u8]>`, `put`,
`delete`, `len`, `iter`, built on a normal named database in the native or
typed API (ADR-0049).

- **Engine change:** a public API, so an ADR; no format change.
- **Consumer reach:** hannoy speaks heed, not the native API. It would need
  either a store abstraction or the type exposed through the heed adapter
  behind a feature, as ADR-0027 did for the Meilisearch fork's API. Option B
  needs neither.

### Option D — A native array database in the engine

A new database kind, flagged in `DBRecord.flags`, with the record size in
`DBRecord.leaf2_ksize` (both reserved today, INV-21):

- **Chunk pages:** contiguous runs, like overflow runs, holding `C` records
  each. The head page has the common header and a presence bitmap; the record
  area starts 64-byte aligned.
- **Directory pages:** a radix tree of chunk head page numbers,
  `(psize − 32) / 8` per page (508 at 4 KiB). Depth 1 covers 508 chunks;
  depth 2 covers 258,064 chunks, which is 16.5 million records at `C = 64`.
- **Lookup:** `item / C` walks the directory, then `item mod C` gives the
  offset. There is no key comparison anywhere.
- **Copy-on-write:** a record write copies its chunk and the directory path to
  it, as a B+tree copies a leaf and its ancestors. Chunk runs and directory
  pages go through the existing free list. Runs need `N` contiguous free pages
  (ADR-0029 already searches for them).

Costs:

- A format change. Two new page types take reserved flag bits, and the
  meaning of two reserved DBRecord fields changes. An older reader would
  misinterpret the file, so `format_version` goes to 4 (ADR-0002 §D8,
  ADR-0045).
- New code in every place that walks pages: the B+tree descent's dispatch,
  `zerodb-tools check` / `dump` / `copy`, the GC accounting, the crash
  harness and the fuzzers. ADR-0011's risk register (DUPSORT is the most
  defect-prone area of LMDB) applies in kind.
- No LMDB counterpart, so no oracle. This is a capability beyond LMDB, behind
  an explicit option, and the differential tests cannot cover it.
- Its only gain over Options B and C is the descent of a tree that is already
  64 times smaller and hot in cache.

### Option E — Records in a side file outside the environment

Qdrant's literal layout: an append-only chunk file next to `zerodb.dat`.
Rejected: a commit would span two files, which breaks the single meta-page
commit point (SPEC 06), `copy_to_file`, and the crash harness's model.

## Decision

Proposed: **test the layout first, then choose between B and C; do not build D
unless the spike shows the remaining descent matters.**

1. **Spike (the riskiest assumption).** Is the density win real for hannoy's
   reads, on an index that does not fit in RAM? Add a benchmark to the
   criterion ladder (`crates/zerodb-oracle/benches/engine_comparison/`) that
   stores hannoy-shaped records two ways, one value per item (today) and
   chunked (Option B), at 768 and 1,024 dimensions and one million items. It
   should measure:
   - random `get` at hot cache and at a cache smaller than the data (the
     `cold.sh` setup in `benches/kv-compare`);
   - file size;
   - the commit cost of updating 1 record and 10,000 records.

   Run it on LMDB and ZeroDB, on Graviton4 and macOS. The spike changes no
   engine code.
2. **If chunking wins clearly on cold reads**, decide where it lives (open
   question 1). Write that decision as an amendment here.
3. **Option D is reconsidered only** if, with chunking in place, profiles show
   the descent of the chunk tree as a significant share of a hannoy search.

## Consequences

- No format change and no spec change from this ADR as proposed.
- The spike adds one benchmark group and a `benches/results/` report, and a
  `perf-ledger.jsonl` entry whatever the outcome.
- Option C, if chosen, adds a public type; its ADR amendment names the API,
  the crate, and how hannoy reaches it.
- Option D, if ever chosen, needs its own SPEC sections (new page types,
  directory rules, invariants) and the format-version bump, approved before
  any code.

## Open questions for human review

1. If chunking wins, where should it live: in hannoy (Option B, works on LMDB
   too) or in ZeroDB (Option C, one implementation, ZeroDB only)?
2. Chunk size: a fixed `C`, or a target byte size per chunk (such as 128 KiB)
   that adapts to the record size?
3. Should the presence bitmap be in the chunk, or should deletions stay in
   hannoy's existing structures (the `Updated` mode and its roaring bitmaps)?
4. Is a single-vector update (a 197 KB rewrite at `C = 64`) acceptable for
   Meilisearch's document-update pattern, or does the spike need a
   small-update workload of its own?
