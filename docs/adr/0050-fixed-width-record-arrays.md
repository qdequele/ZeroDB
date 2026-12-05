# ADR-0050: Dense, offset-addressed storage for fixed-width records (vectors)

- Status: Proposed. A storage-layout spike is asked for first (CONTRIBUTING
  rule 6); no option that changes the on-disk format is approved.
- Spike (2026-12-05): warm on macOS,
  [benches/results/2026-12-05-vector-layout-macos.md](../../benches/results/2026-12-05-vector-layout-macos.md),
  and cold on Graviton4,
  [benches/results/2026-12-05-vector-layout-ec2.md](../../benches/results/2026-12-05-vector-layout-ec2.md);
  summarized under "Spike results" below. Chunking wins warm; once the cache
  settles on a data set larger than memory it wins at 1,024 dimensions
  (2.4–2.6×) and loses at 768 (0.69–0.87×): it pays only where the item
  layout wastes space.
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
key (`index ‖ mode ‖ BE(item / C)`), with a presence bitmap at the head of
the value padded to `H` bytes (32 in the spike), and record `item` at offset
`H + (item mod C) × R` inside it. At `C = 64`, a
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
   reads, on an index that does not fit in RAM? `benches/vector-layout` (a
   standalone crate, like `kv-compare`) stores hannoy-shaped records two ways,
   one value per item (today) and chunked (Option B), at 768 and 1,024
   dimensions, and measures:
   - random `get`, and 200-record read transactions, warm and (`COLD=1`, on
     Linux) after a page-cache drop under a memory limit below the data size;
   - file size;
   - the commit cost of updating 1 record and 100 records.

   It runs on LMDB and ZeroDB, on Graviton4 and macOS, and changes no engine
   code. The macOS warm run is done (see "Spike results").
2. **If chunking wins clearly on cold reads**, decide where it lives (open
   question 1). Write that decision as an amendment here.
   The cold run (2026-12-05) did not show that: chunking costs a miss more at
   768 dimensions and the same at 1,024. The steady-state run shows a clear
   win only where the item layout wastes pages (1,024 dimensions at 4 KiB
   pages), and a loss where it does not (768). So chunking, wherever it lives,
   must be chosen per record size, not always on: open question 7.
3. **Option D is reconsidered only** if, with chunking in place, profiles show
   the descent of the chunk tree as a significant share of a hannoy search.

## Spike results (2026-12-05)

`benches/vector-layout` stores 500,000 hannoy-shaped records one per value
(`item`) and 64 per value (`chunk`, Option B), on LMDB and ZeroDB, on an Apple
M6 laptop with 16 KiB OS pages, ZeroDB also at 4 KiB. Warm cache only. Full
numbers in the report linked above.

| | Item layout | Chunk layout |
|---|---|---|
| Data share of the file, 768 dimensions | 75 % | 92–98 % |
| Data share of the file, 1,024 dimensions | 50 % | 94–99 % |
| Random gets, warm | 1× | 1.21–1.54× |
| 200-record read transactions, warm | 1× | 1.26–1.81× |
| 1 record per commit, 768 dimensions | 1× | 0.40–0.43× |
| 100 random records per commit, 768 dimensions | 1× | 0.13–0.25× |
| Value bytes written per record updated (batch 100) | 3 KiB | 191 KiB |

What this settles:

- **The density gain is real and larger than estimated:** hannoy's own
  layout wastes half of the file at 1,024 dimensions on either page size, for
  two different reasons. At 4 KiB a 4,101-byte item is an overflow value that
  takes two pages, the second almost empty. At 16 KiB it is inline, and a
  load in key order leaves the leaves half full.
- **Reads get faster even warm**, before any cold-cache effect: the tree is
  64 times smaller.
- **Writes pay for it.** Random updates rewrite a whole chunk each: 4 to 8
  times fewer records per second in batches of 100. This is the cost
  Qdrant avoids by writing to small mutable segments and building immutable,
  dense ones in the background (its optimizer).
- **LMDB and ZeroDB show the same ratios**, so the effect is the layout, and
  Option B would help Meilisearch on either engine.
- **Nothing here points at Option D.** The remaining descent is over a tree
  of 7,813 chunk keys and stays in cache.

### Cold cache (Graviton4, EBS gp3, 1 GiB memory limit, ZeroDB 4 KiB pages)

| | Item layout | Chunk layout |
|---|---|---|
| Random gets, 768 dimensions | 1,727/s, 1.01 disk reads per record | 958/s (0.55×), 1.88 disk reads |
| Random gets, 1,024 dimensions | 842/s, 2.09 disk reads | 802/s (0.95×), 2.24 disk reads |
| Updates not in cache, records/s | 20,600–88,500, no disk read | 33–55, 32–55 disk reads per record |

LMDB showed the same cold ratios (0.71× and 0.94× for gets).

What this changes:

- **Density does not make a missed read cheaper.** At 768 dimensions a
  3,077-byte record packed at a 3,080-byte stride crosses a 4 KiB page
  boundary three times in four, so a miss costs nearly two disk reads where
  the item layout, one record per overflow page, costs one. The 25 % of each
  item page that holds no data is what keeps a record in one page.
- **The gain from chunking is cache capacity only**: 24 % (768) to 49 %
  (1,024) fewer pages for the same vectors, so 31 % to 98 % more vectors in
  the same memory. Whether more hits outweigh dearer
  misses depends on the hit rate, which this run, cold for 30 s over uniform
  random ids, does not reach. At 1,024 dimensions, where misses cost about the
  same in both layouts (802 against 842 cold gets/s), more hits should favour
  chunks unless other costs outweigh them; at 768 it can lose.
- **A chunk update reads the chunk** when it is not cached: three orders of
  magnitude fewer records/s than the item layout. Open question 5 (chunk only
  what the build has settled) becomes a requirement, not an option.
- **Records should not cross pages.** A chunk layout that pads the stride to
  avoid page crossings (at 768 dimensions, one record per 4 KiB page) costs a
  miss one read but gives back the density. A dense stride avoids crossings
  for any chunk length when the record size divides the 4 KiB OS page (128 or
  512 bytes, say) and the record area starts at a multiple of that size
  within the page; today's chunk starts its records 64 bytes in (32-byte
  overflow header, 32-byte bitmap area), so 128-byte records would need that
  start padded to 128. That condition is sufficient, not necessary: small
  records can also avoid crossings by luck of offset and chunk length (64
  records of 60 or 96 bytes from offset 64 cross nothing). In general
  crossings depend on the stride, the start offset and the chunk's length;
  for kilobyte-sized vector records at 64 per chunk most records cross (three
  in four at 768 dimensions), and page-aware padding to avoid it costs
  density in proportion. Chunking pays most where
  the item layout wastes most: 1,024 dimensions, and inline values in
  half-full leaves.

### Steady state (Graviton4, ZeroDB 4 KiB pages, cache settled)

300 s of reads from a cold start under a memory limit below both file sizes
(1 GiB at 768 dimensions, 1.5 GiB at 1,024), then 60 s measured, 4 threads.

| | Item layout | Chunk layout |
|---|---|---|
| 768 dimensions, uniform | 6,083 gets/s, 0.49 disk reads per record | 5,288 (0.87×), 0.57 |
| 768 dimensions, Zipf 0.99 | 31,399, 0.096 | 21,770 (0.69×), 0.138 |
| 1,024 dimensions, uniform | 2,433, 1.23 | 6,412 (2.64×), 0.47 |
| 1,024 dimensions, Zipf 0.99 | 11,464, 0.26 | 27,987 (2.44×), 0.11 |

What this settles:

- **Chunking pays exactly where the item layout wastes pages.** A
  1,024-dimension record (4,101 bytes) takes two 4 KiB overflow pages in the
  item layout, so chunks cache 98 % more records and win 2.4–2.6×. A
  768-dimension record fills 75 % of one page; chunks cache only 31 % more and
  each miss reads 1.88 pages, so they lose.
- **A skewed workload does not change the winner**: Zipf reads cut every miss
  rate, though not by the same factor (at 768 dimensions, 5.1× for items and
  4.1× for chunks).
- **The winner can be estimated from the geometry.** With uniform reads,
  disk reads per record are `(1 − memory ÷ file size) × pages read per miss`
  within 10 % in all four cases, so a consumer can pick the layout per record
  size and page size from file sizes it can compute.

### 16 KiB ZeroDB pages, 768 dimensions (Graviton4)

| | Item, 4 KiB | Item, 16 KiB | Chunk, 4 KiB | Chunk, 16 KiB |
|---|---|---|---|---|
| Cold gets/s (disk reads per record) | 1,727 (1.01) | 100 (3.41) | 958 (1.88) | 948 (1.88) |
| Steady gets/s, uniform | 6,083 (0.49) | 1,966 (1.53) | 5,288 (0.57) | 5,283 (0.57) |
| Steady gets/s, Zipf 0.99 | 31,399 | 6,819 | 21,770 | 21,749 |

The chunk layout does not change: a chunk is one contiguous overflow run,
read through the map in 4 KiB OS pages. The item layout gets three times
worse, because a 768-dimension record becomes an inline leaf value that
crosses OS pages and needs its leaf and branch pages read too. At 16 KiB,
chunks therefore beat items (2.7× uniform, 3.2× Zipf), but items on 4 KiB
pages beat both: the best 768-dimension layout is still items on 4 KiB
pages.

Still unmeasured: hannoy's own access pattern (graph layers and links as well
as vectors).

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
   Meilisearch's document-update pattern? The spike measured 0.13–0.25× the
   record rate for random batches of 100 warm, and 33–55 records/s when the
   chunk must be read from disk.
5. Should hannoy chunk only what its build has settled (the cold run argues
   yes), as Qdrant splits
   mutable and immutable segments: new and updated items in the item layout
   (already tracked by hannoy's `Updated` mode), folded into chunks when the
   index is built? That would keep the read and space gains without the
   write amplification, at the cost of a second read path.
6. Should a chunk pad its stride so no record crosses a page, trading back
   some density for one disk read per miss? At 768 dimensions that gives the
   item layout's density; it matters for the dimension counts whose record
   size does not divide the page.
7. Given the steady-state result, should the layout be chosen per index from
   the record and page sizes (chunk when an item wastes a large share of its
   pages, as at 1,024 dimensions on 4 KiB pages; items otherwise), and who
   makes that choice: hannoy at index creation, or ZeroDB under Option C?
