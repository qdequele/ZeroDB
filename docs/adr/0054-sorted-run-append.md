# ADR-0054: A sorted-run append path for puts past a tree's last key

- Status: Accepted (2026-12-13, Option B, built without the c8gd profile gate); implemented
- Related issue: none yet; follows ADR-0053 (#202, #203)
- Date: 2026-12-13
- Extends: ADR-0015 (sequential-writes option), ADR-0053 (leaf finger), SPEC 03 §6.3, §6.4, §6.6

## Context

Meilisearch writes its word and facet databases from a single writer thread.
With LIRA's `--experimental-ordered-index-writes`, the merge sends the writer
each database's entries in strictly increasing key order, grouped in batched
frames of up to 64 KiB. One frame can hold entries of several databases, and
puts and deletes, in the order the merge produced them. The writer applies each
entry with one `Database::put` (or `delete`) through heed.

On an AWS c8gd.8xlarge, the 1M-document hackernews import into a new index is
limited by that writer: one core, with about 30 % of its time spent descending
the tree on each put. Many of the databases start empty. On an update, a part
of each sorted run lands past the tree's last key (about 15 % of the puts per
word database, counted 2026-12-09 by an instrumented LIRA writer before the
ordered merge), and the rest lands between existing keys.

What the engine already does for such puts:

- **ADR-0015 and ADR-0053.** With `sequential_writes` on, a put whose key falls
  in the range of the last leaf a put reached skips the descent. On an empty or
  growing tree, every put of an ascending stream takes this path (the right
  spine). It still re-verifies the cached path against the live tree on every
  put (SPEC 03 §6.6 F1: every frame dirty, every branch frame decoded, the
  child pointers re-walked), because nothing else guarantees that the tree did
  not change between two puts.
- **`APPEND` (SPEC 03 §6.3, §6.4).** A put with `APPEND` at the end of a full
  leaf puts the new key alone on a fresh right page, so an ascending load fills
  every leaf to 100 %, as LMDB's `MDB_APPEND` does. A plain put at the end of a
  full leaf moves the old last cell to the right page with the new one, so a
  plain ascending load is one cell per leaf less dense.
- **The bottom-up builder** (`zerodb-core/src/builder.rs`, `TreeStream`), used
  by compacting copy, packs a pre-sorted stream into leaves at a fill factor,
  builds the branch levels upward, and emits pages through a `PageSink`. It
  builds a whole new tree on fresh pages; it cannot extend an existing tree or
  run inside a write transaction.

Each sorted put therefore still pays a fixed cost that has nothing to do with
where the key goes: the entry validation, the F1 re-verification of 2 to 4
frames, a lookup of each frame in the dirty store, the per-put bookkeeping,
and on every full leaf a split decision and a cell move. A bulk path removes
those costs for keys that sort after the tree's last key, which is the case of
every put into a new database and of the tail of every sorted run on an update.

### Probe: the room left on an empty tree (Measured, 2026-12-13)

A throwaway test (not committed) loaded 2,000,000 ascending entries into an
empty main database in one write transaction: 10-byte keys, values of 16 to
112 bytes (avg 64), 4 KiB pages, release build, on an Apple M6 MacBook with
other work running (load average 6 to 15). It timed the put loop and the
commit separately, and the same stream pushed into `TreeStream` writing into a
`Vec` (no transaction, no dirty store, no file). Generating the keys and values
alone takes 0.120 s; it is included in every row below and subtracted in the
last column. Three rounds, the spread was under 10 %.

| path | loop time | pages | engine time per entry |
|---|---:|---:|---:|
| plain put, `sequential_writes` off | 0.41–0.43 s | 43,195 | ~150 ns |
| plain put, `sequential_writes` on | 0.23–0.25 s | 43,195 | ~60 ns |
| `APPEND` put, `sequential_writes` on | 0.24 s | 42,208 | ~60 ns |
| `TreeStream`, fill 1000 ‰ | 0.15–0.16 s | 42,206 | ~15–20 ns |
| `TreeStream`, fill 900 ‰ (its default) | 0.16–0.17 s | 47,023 | ~20–25 ns |

The commit took 0.09–0.12 s in all three put rows. It writes the same number of
pages either way, so a bulk path does not change it.

What this says:

- On an empty tree, the finger already removed the descent: the put costs
  about 60 ns of engine time. Packing the same entries without the per-put work
  costs 15 to 20 ns. An in-transaction append path adds page allocation and
  dirty-store bookkeeping per page (not per entry) on top of the builder, so
  the expected per-entry cost is between the two, around 25 to 35 ns: about a
  2× cut of the engine part of a sorted put past the last key.
- The fill factor gains nothing over `APPEND`: `APPEND` leaves are already as
  full as the builder's at 1000 ‰ (42,208 against 42,206 pages), and plain puts
  are 2.3 % larger. A 90 % fill makes the file 11 % larger than `APPEND`.

This is an upper bound on one machine, for one shape of entries. It does not
say how much of the c8gd writer's time is still the put after ADR-0053, which
the measurement plan below must establish before the implementation is kept.

## Options

### Option A — Nothing new: `APPEND` puts with the finger

LIRA passes `PutFlags::APPEND` when the key is past the last key it sent for
that database, and keeps `sequential_writes` on. Leaves are filled to 100 %.
The per-put fixed cost stays (the probe: `APPEND` and plain puts cost the
same). No engine change; the gain over today is the 2.3 % fewer pages only.

### Option B — `put_sorted`: one call applies a run, appends past the last key

A new method on a database:

```rust
/// Puts every entry, in order, with plain-put semantics. Entries whose keys
/// sort strictly after the tree's last key are appended to the right edge of
/// the tree without a descent and without a split; the others go through the
/// ordinary put.
pub fn put_sorted<'e, I>(&self, txn: &mut RwTxn, entries: I) -> Result<()>
where
    I: IntoIterator<Item = (&'e [u8], &'e [u8])>;
```

The effect is exactly that of calling `put` for each entry in order, stopping
at the first error, which is returned (the entries before it stay applied, as
with a caller's loop). The order is a hint, not a precondition: an entry whose
key is not past the tree's last key (equal to it, or inside the tree) goes
through the ordinary put, so it replaces or inserts as `put` would, with the
finger if the database has `sequential_writes` on. The next entry past the last
key resumes the append. Nothing is refused for being out of order.

The append works on the right spine only. The call holds `&mut RwTxn` for its
whole duration, so no other operation (put, delete, cursor, nested read
transaction, commit) can touch the tree while it runs. The right spine is
verified once when the call enters append mode (the F1 walk of SPEC 03 §6.6,
after COW of the spine), and is then trusted until the call leaves append mode
or returns: the borrow checker gives the guarantee that ADR-0053 has to buy
with a re-verification on every put.

### Option C — `bulk_load`: build a whole tree into an empty database

`bulk_load(txn, iter)` requires an empty database and strictly ascending keys,
runs `TreeStream` with a `PageSink` over the transaction's allocator, and sets
the database's root. The fastest path (the probe's 15–20 ns) and the least new
code. It does not apply to an update. It needs one iterator per database per
call: LIRA's frames interleave databases, so the writer would have to buffer a
whole database before loading it, and it cannot continue a load across calls.

### Option D — `put_sorted` as one entry per call, with the run kept in the transaction

As B, but each call takes one entry and the transaction keeps an open run per
tree between calls (the trusted spine). Any other operation on the transaction
must close the run first: every put, delete, cursor operation, nested read
transaction, spill and commit gets a hook, like the finger's F3. It fits
single-entry frames. It brings back the problem ADR-0053 avoided, trusting
cached tree state across calls, with more hooks than the finger has.

### Option E — Cut the fixed cost of the ordinary put first

Profile the put of a sorted stream with the finger on, and remove what can be
removed from the shared path (the validation, the dirty-store lookups, the
per-put bookkeeping). Benefits every caller, needs no new API, but cannot
skip the F1 re-verification, which is the price of not trusting state across
calls. Compatible with B and worth doing in any case.

### Option F — Also splice runs between existing keys

Extend B so that a run landing in a gap between two existing keys splits the
leaf at the gap once, appends whole new leaves there, and inserts their
separators in the parent. Covers the update case (most of its puts), but it is
a multi-way split of a page in the middle of the tree with its own split
policy, separator handling and rebalance questions. Left for a later ADR, once
B is measured and an update replay shows how long the runs between existing
keys are.

## Decision

**Option B, with Option E pursued separately.** B fits how LIRA's writer
receives entries (it groups each frame's consecutive puts to one database into
one call), gives the gain both to new databases and to the tail of every
sorted run on an update, keeps no state between calls, and adds no
invalidation hook. C is a special case of B that LIRA cannot feed without
buffering. D trades B's borrow-checker guarantee for hooks. F waits for data.

### B1 — API and semantics

- `put_sorted` on `zerodb::Database`, `zerodb-typed`'s `Database` (with its key
  and value codecs) and the heed adapter's `Database`, as an extension beyond
  heed 0.22.1 (listed in `docs/LMDB-COMPATIBILITY.md`). Nothing changes for a
  caller that does not call it.
- Plain-put semantics per entry, no flags. A value too large or a key of the
  wrong size fails with the same error `put` returns for that entry. The
  logical content after the call equals that of the same entries put one by
  one. The page layout differs from plain puts: the appended part has
  `APPEND`'s layout (B3).
- Not offered on a `DUP_SORT` database (parked, ADR-0011) or on the GC tree.
- Independent of `sequential_writes`: the call is the hint. The setting still
  decides whether the entries that fall back to the ordinary put use the
  finger.

### B2 — Append mode

Per call, per tree:

1. **Entering.** For the current entry, read the tree's last key (the right
   spine's last leaf, or none for an empty tree). If the key sorts strictly
   after it under the tree's comparator (SPEC 03 §2.0), COW the right spine
   (`touch_path`, as any put does), verify it as F1 does, drop the tree's
   finger, and keep the spine as a stack of `(pgno, page buffer)` frames.
2. **Appending.** For each entry while in append mode: validate it as `put`
   does; if its value goes to an overflow run (SPEC 02 §4.2), allocate the run
   first, as `put` does; then append the cell at the end of the rightmost leaf
   if it fits (SPEC 03 §6.2 fit test). If it does not fit, close the leaf: start
   a new leaf from the transaction's allocator holding the cell alone, and push
   `(first key of the new leaf, pgno)` into the right-spine branch above.
   A full branch is closed the same way, and a full root grows the tree
   (SPEC 03 §9). The record counters (entries, page counts, depth) are kept in
   the frame stack and written to the working record when the call leaves
   append mode.
3. **Leaving.** An entry whose key does not sort strictly after the last
   appended key leaves append mode: the counters are written, the spine is
   released, and the entry goes through the ordinary put. A later entry past
   the tree's last key enters again (step 1). At the end of the call, if the
   database has `sequential_writes` on, the finger is set on the right spine
   (F2), so ordinary puts that follow keep the fast path.
4. **Errors.** An entry refused before any mutation (a size error) is returned
   with the tree valid. A failure during a mutation (`MapFull` while
   allocating) poisons the transaction as the same failure in `put` does. In
   both cases every leaf is linked into its parent as soon as it is started, so
   the tree is valid at every entry boundary, and an abort discards everything.

### B3 — Layout: byte-identical to `APPEND` puts

A leaf or branch closes exactly where an `APPEND` put of the same entries
would split it (SPEC 03 §6.4): a full leaf keeps all its cells and the new
cell starts the next leaf; a full branch follows the two-children end rule
(the old last child moves to the new branch with the new one). Pages are
allocated in the order `APPEND` puts allocate them (overflow run, then the new
leaf, then any branch, then a new root). So when the transaction does not
spill, the committed file is byte-identical to the one the same entries give
with `PutFlags::APPEND` put by put, and its page counts match LMDB's
`MDB_APPEND` model (the `ascending_fill_parity` tests). This identity is the
main test oracle (B5). The probe shows the fill factor would gain nothing (B6
keeps a fill below 100 % as an open question).

### B4 — Interaction with the rest of the engine

- **Overflow pages.** Allocated per entry from the ordinary overflow allocator
  (GC run search, annex, end of file), before the cell, as `put` does.
- **Free list and GC (SPEC 05).** No change. New pages come from the ordinary
  allocator (loose pages, reusable GC pages, the annex pool, then end of file);
  the only pages freed are the old right-spine pages its first COW replaces,
  as in any put. No new free-list record, no change to `freelist_save`.
- **Transactions and abort.** All pages are dirty pages of the transaction;
  abort drops them, commit writes them through the unchanged pipeline (SPEC 04
  §9). Nested read transactions (ADR-0007) cannot exist during the call (they
  borrow the transaction) and see a valid tree after it.
- **Spilling (ADR-0017).** The spine frames are kept out of the spill victims
  while in append mode, as the finger's pages are. A spill makes the file
  differ from `APPEND` puts in the same way it does for the finger (ADR-0053
  point 6); the logical content does not change.
- **Readers.** Readers only see committed trees. No change to the reader table.
- **Crash safety.** No new on-disk state: the commit writes the dirty pages and
  the meta as for any transaction. Every REC-6 cut point recovers as before.
- **Format.** No change. No new `unsafe`.

### B5 — Tests and the oracle

- **Differential, against LMDB (`zerodb-oracle`).** LMDB has no batch put; its
  closest semantics is a loop of `mdb_put`, and for a run past the last key, a
  loop of `MDB_APPEND`. Two tests: `put_sorted` of arbitrary runs (sorted,
  unsorted, duplicates, keys equal to the last key, keys inside the tree) must
  leave the same logical content as a loop of plain `mdb_put` in the fork; and
  `put_sorted` of a strictly ascending run into an empty database must give
  the leaf count, branch count and depth the fork gives with `MDB_APPEND`.
- **Internal identity.** For runs past the last key without spill, the
  committed image equals the one from a loop of `APPEND` puts in ZeroDB.
- **Model tests and proptest.** Calls of `put_sorted` interleaved with puts,
  deletes, range deletes, cursor writes, commits and aborts, against a
  `BTreeMap`; `check_image` clean after every commit.
- **Fuzz.** `diff_ops` gains a `put_sorted` operation with an arbitrary run.
- **Debug cross-check.** In debug builds, each closed leaf is checked against
  a fresh descent for its first key, as F4 checks a finger hit.
- **Crash harness.** One load through `put_sorted` under the fault-injection
  backend, every cut point.

### B6 — What stays LMDB-compatible

Everything: `put_sorted` is a new method, off the heed 0.22.1 surface, and the
default path of every existing call is unchanged. A caller that uses it gets
the same logical content as with `put`, and an `APPEND`-shaped layout that LMDB
also produces with `MDB_APPEND`.

## Consequences

- SPEC 03 gains §6.7 (sorted-run append: B2, B3); §6 lists `put_sorted` next to
  `put`. SPEC 00 gains a row for the method. SPEC 05 does not change.
  `docs/LMDB-COMPATIBILITY.md` lists the extension.
- `zerodb-core` gains an append loop next to the put path; it may share the
  leaf-packing and branch-closing code with `TreeStream`, whose `PageSink`
  already separates page production from where pages go.
- LIRA can call it later, behind its own flag: the writer groups each frame's
  consecutive puts to one database into one `put_sorted` call. That wiring is a
  separate change.
- A caller that sends keys in no order pays a comparison against the last key
  per entry and falls back to `put`: no worse than its own loop, by a compare.

### Expected gain and how to measure it

- **Engine.** The probe bounds the saving at about 40 ns per entry past the
  last key on the M6 (60 ns per put down to 15–20 ns for the builder, with the
  allocator and dirty store between the two). For the writer, the saving is
  that number times the count of such entries, which the LIRA replay must give
  per database before the implementation is judged.
- **Gate before implementing in full.** Profile the c8gd hackernews import with
  ordered writes on and ADR-0053 in place. B is worth building only if the
  writer is still the bottleneck there and `put` (without the descent) is a
  large part of its time. Otherwise the gain would not reach the import time.
- **Bench, three columns.** New rungs `put/sorted/empty` (2M ascending entries
  into an empty database), `put/sorted/beyond` (an ascending run past the last
  key of a populated tree), and `put/sorted/mixed` (runs that alternate between
  existing keys and the tail, to show the fallback costs nothing).
  `ZERODB_BENCH_SEQUENTIAL_WRITES=1 CAND_ENV=ZERODB_BENCH_PUT_SORTED=1 ROUNDS=5 just bench-ab '^put/sorted/'`:
  LMDB is a loop of `MDB_APPEND` (or plain `mdb_put` for `mixed`), ZeroDB
  before is a loop of `APPEND` puts with the finger, ZeroDB after is
  `put_sorted`. The acceptance target: after ÷ before at or below 0.6 on
  `empty` and `beyond`, flat on `mixed`, and no regression on the `^put/`
  ladder.
- **End to end.** LIRA through a local `[patch]`, hackernews 1M on the c8gd,
  ordered writes on: the import time, the time the indexing threads wait on the
  writer, and the writer's CPU time, three alternated runs before and after;
  plus the update half, which only gains on the tail of each run.

## Risks

- **The gain may not reach the import.** If ADR-0053 already moved the c8gd
  bottleneck off the writer, B saves CPU that nobody waits for. The gate above
  is there to find out before the full implementation.
- **A second insert path.** B duplicates part of the leaf insert and split
  code. The byte identity with `APPEND` puts and the debug cross-check keep the
  two in step; sharing code with `TreeStream` limits the duplication.
- **Trusting the spine within a call** relies on the `&mut RwTxn` borrow. A
  future API that lets a callback run inside the iterator with access to the
  transaction would break it; the iterator type cannot borrow the transaction,
  so this holds as long as the signature does.
- **Spill choice.** As with the finger, the files with and without the call can
  differ after a spill.

## Open questions for human review (answered 2026-12-13)

1. **API shape.** B (one call per run, no state between calls), C (empty
   database only), or D (one entry per call, run kept in the transaction)?
2. **Layout.** Byte-identical to `APPEND` puts (100 % fill, B3), or a
   configurable fill factor that leaves room for later inserts at the cost of
   identity and an 11 % larger file at 90 %?
3. **Order of work.** Run the c8gd profile gate and Option E first, then B; or
   build B directly behind its new method?
4. **Option F** (splicing runs between existing keys) as a later ADR once an
   update replay gives the run lengths: agreed?

Answers, given in chat on 2026-12-13 ("B, build directly"): Option B; build it
directly, without the c8gd profile gate first; the layout stays byte-identical
to `APPEND` puts, as proposed; Option F is left to a later ADR.

## Implementation (2026-12-13)

What was built differs from B1, B2, B4 and B5 in the points below; each keeps
the decision's guarantees. SPEC 03 §6.7 states the result.

- **API: a writer handle, and `put_sorted` on top.** `Database::sorted_writer`
  returns a `SortedWriter` that holds `&mut RwTxn` until dropped, with one
  `put(key, value)` per entry; `put_sorted(txn, entries)` feeds an iterator
  through one writer. The handle lets the typed crate and the heed adapter
  encode each entry with their codecs, and lets a caller feed a run entry by
  entry without collecting it. It keeps B's guarantee: the borrow, not a
  hook, is what makes the held path safe between puts. The state between
  puts lives in the handle, not in the transaction (unlike Option D).
- **Append mode reuses the `APPEND` put's code.** Entering append mode takes
  the right spine with `rightmost_path_into` and inserts with the `APPEND`
  put's own apply step (which touches the path); each later entry inserts at
  the next slot of the held leaf with the `APPEND` end-of-page split, and the
  split and root-grow code keeps the path. There is no separate frame-stack
  builder and no F1-style verification: the spine is freshly descended when
  taken, then held under the borrow. The record counters are updated per
  entry by that code. B3 holds by construction, and the tests check it.
- **Spills.** Instead of keeping the spine out of the spill victims (B4), the
  writer leaves append mode when a spill is due, lets the spill run as an
  ordinary put's entry would, and takes the spine again on the next append.
  Spill points fall exactly where a loop of puts puts them, and the spill
  code is unchanged.
- **Finger.** Entering append mode drops the tree's finger; leaving it (a key
  not past the last one, a spill, the drop of the writer) offers the path to
  the finger on a tree with sequential writes on.
- **Debug cross-check.** Every append, not every closed leaf, re-descends and
  compares with the held path (SPEC 03 §6.7 S5).
- **Tests.** `zerodb/tests/sorted_run.rs`: byte identity with an `APPEND`-put
  loop (empty and populated tree, overflow values, sequential writes on and
  off), seeded random runs (keys equal to the last key, inside the tree, out
  of order) mixed with puts, deletes, range deletes, commits and aborts
  against a `BTreeMap` with `check_image` after every commit, refused
  entries, `MapFull` poisoning, a reversed comparator, mid-run spills, and
  plain puts after a run. The oracle's `sorted_run_differential` compares
  runs against a loop of `mdb_put` in the fork after every step, commit and
  abort, natively and through the heed adapter (a scripted case and a
  proptest). Page counts against `MDB_APPEND` follow from the byte identity
  with `APPEND` puts, whose counts `ascending_fill_parity` checks against the
  end-of-page model; no separate test was added. The fuzz coverage is a new
  target, `diff_sorted`, rather than a `diff_ops` operation, so the `Op`
  encoding and its recorded seeds stay unchanged; `just fuzz-quick` runs it
  for 2 minutes. Crash coverage is the run variant of the H0–H4 kill matrix
  in `zerodb/tests/crash_smoke.rs` rather than a fault-injection case: the
  commit pipeline is unchanged and the run only changes which dirty pages it
  writes.

### Measured (2026-12-13)

Apple M6, 4 KiB pages, `ZERODB_BENCH_SEQUENTIAL_WRITES=1`. "Before" is a
loop of `APPEND` puts with the finger (plain puts for `mixed`), "after" is
`put_sorted`, from one bench binary with
`CAND_ENV=ZERODB_BENCH_PUT_SORTED=1`; LMDB is a loop of `MDB_APPEND` (plain
`mdb_put` for `mixed`). Every timed transaction includes its commit.

| rung | LMDB | ZeroDB before | ZeroDB after | after ÷ before (run 1, 5 rounds) | after ÷ before (run 2, 7 rounds) |
|---|---:|---:|---:|---:|---:|
| `put/sorted/empty` (50k entries) | 3.19 ms | 4.50 ms | 2.60 ms | 0.54 (±0.26) | 0.68 (±0.16) |
| `put/sorted/beyond` (25k past 25k) | 1.32 ms | 2.05 ms | 1.52 ms | 0.68 (±0.30) | 0.66 (±0.09) |
| `put/sorted/mixed` (25k, half inside) | 5.62 ms | 3.74 ms | 3.34 ms | 0.86 (±0.20) | 0.86 (±0.26) |

Times are run 2's. **Both runs are invalid as verdicts:** the LMDB control
moved 4–34 % between halves on a loaded machine (another process at up to
580 % CPU during run 1, load 3.5 during run 2). The two runs agree on the
ratios. `mixed` does not regress.

`empty` and `beyond` sit just above the 0.6 target. A `sample` profile of
`put/sorted/beyond` (10 s each side) splits the timed transaction: the commit
takes the same samples on both sides (291 and 303), and the put loop goes
from 2.53 times the commit's samples to 1.33 times. The put path alone is
therefore at about 0.53 × before, and the transaction at
(1.33 + 1) ÷ (2.53 + 1) = 0.66, which is the bench's number: the commit's
fixed cost, not the append path, keeps these rungs above 0.6. The 2M-entry
probe without the commit in the timed part gave 0.45 (0.058–0.065 s against
0.129–0.135 s, files byte-identical).

Still to measure: the A/B on a quiet machine for a valid verdict, and the
end-to-end LIRA import on the c8gd once LIRA calls `put_sorted`.
