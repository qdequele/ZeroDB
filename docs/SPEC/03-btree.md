# SPEC 03 — B+tree algorithms

Algorithmic source of truth for
the read path, the write path, and the check tool. Formats
are in [SPEC 02](02-pages.md); this document defines the operations over them.
Pseudocode is illustrative, not code to transliterate; the LMDB fork was read to
understand the *algorithms* (CONTRIBUTING.md rule 4), and the semantics below are
pinned to the oracle (SPEC 00/01), not to LMDB's C.

> Read §2.0 first — everything
> after it that says "memcmp" means "the tree's ordering", which is memcmp for
> every tree except a named database with a registered comparator.

---

## §2.0 — Key ordering

**Phase 1 (superseded).** Ordering was **unsigned lexicographic byte
comparison** of keys everywhere (`memcmp`; SPEC 00 row 53, SPEC 01 Table 2).
"`k1 < k2`", "ascending", "greater" all meant memcmp order. No custom
comparator existed, and that single invariant underpinned every operation here.

**Phase 2.4 (current).** Every tree carries an ordering, `cmp`, and every
comparison in this document is `cmp`-relative. The rest of the spec continues
to be written in memcmp language because memcmp is the default and the only
ordering any consumer uses (SPEC 00 row 53); substitute `cmp` throughout.

| Tree | Ordering | Settable? |
|---|---|---|
| A **named** database | `DefaultComparator` (memcmp) unless one is registered | yes — `Env::{create,open}_database_with_comparator` |
| The **main / unnamed** database | memcmp, **always** | no — refused with `Io(InvalidInput)` |
| The **GC / free** database | memcmp, **always** | not reachable from the public API |

**BT-1 (amended).** Within one tree, the ordering is total, deterministic, and
fixed for the tree's lifetime. All of §2, §4, §6, §7, §10 and the INV-5/INV-6
invariants of §11 hold with respect to *that tree's* ordering, not with respect
to byte order.

**Default-ordering fast path (commit ef61096, kept).** The default comparison
(`KeyCmp::Default`) compares two *equal-length* 8- or 4-byte keys as single
big-endian integers instead of calling `memcmp` (milli/hannoy key the hot trees
on fixed-width big-endian u32/u64 ids; performance item B13). For equal-length slices,
big-endian integer order **is** memcmp order — the most significant differing
byte decides both — so the result is exactly `a.cmp(b)` for every input; every
other length pair falls through to the plain slice comparison. This is a
code-path choice, not an ordering change; it is pinned by a proptest over all
length pairs and an end-to-end binary-search equivalence test
(`cmp.rs::fast_path_equals_slice_cmp_all_lengths`,
`lookup_over_be_keys_matches_binary_search`).

Why the main DB is excluded: it doubles as the named-DB **catalog** (SPEC 02
§6). Its keys are database names and its `F_SUBDATA` values are engine-internal
`DBRecord` bytes, so making its order caller-defined would put engine metadata
under user code — and a single misbehaving comparator would corrupt the catalog
rather than one database. Why the GC tree is excluded: its keys are big-endian
txnids (SPEC 05 §1), for which memcmp order *is* numeric order, and the
oldest-reader gate depends on that.

### Consequences elsewhere in the engine

- **Prefix iteration (§4 "prefix iteration") is byte-defined.** It is realized
  as the range `[prefix, prefix_successor(prefix))`, and `prefix_successor` is a
  byte-increment. Under a custom comparator that range is still a well-defined
  *comparator* range between those two byte strings, but it is **not** "the keys
  starting with `prefix`" — prefix containment is not a property an arbitrary
  order preserves. heed reaches the same conclusion from the other direction:
  its prefix iterators require `C: LexicographicComparator`, not merely
  `Comparator`. Callers using a custom comparator should use explicit ranges.
- **The compacting copy refuses.** `Env::copy_to_file(CompactionOption::Enabled)`
  returns `Io(InvalidInput)` on an environment with any registered comparator.
  The bulk builder (SPEC 02, `build_multi_db_image`) sorts and debug-asserts in
  memcmp, and the `zerodb-tools` dump format records no comparator identity, so
  a comparator-aware compaction is a separate piece of work spanning the
  builder, the dump format and the tools. `CompactionOption::Disabled` (the raw
  page copy) is byte-level and unaffected.
- **`check` / `zerodb-tools check` is memcmp-defined.** It walks a file, or a
  live env's pinned snapshot through the map, and neither carries a
  comparator, so INV-5 (ascending keys in a page) and INV-6 (separator
  bounds) are evaluated in byte order and a custom-comparator
  database legitimately reports violations of exactly those two. Every other
  invariant — page typing, reachability, depth uniformity, counter accuracy,
  GC structure — is ordering-independent and must still pass. A caller that
  holds the comparators can pass each named database's key order to
  `check_image_with_key_order` / `check_snapshot_with_key_order`: INV-5 and
  INV-6 are then evaluated under that order, or skipped for a database whose
  order the caller declares unknown. The main database and the free-page tree
  are always byte-ordered.
- **The comparator is not persisted.** See §2.0.1.

### §2.0.1 — Non-persistence hazard (D-014)

The comparator lives in process memory (`ComparatorRegistry`, keyed by dbi) and
is **never written to the file**. Reopening a database under a different
ordering than the one that built it silently yields wrong results and, once
written to, permanent corruption. LMDB has the identical hazard with
`mdb_set_compare`, and neither engine detects it.

ZeroDB detects the *in-process* case: a second registration for the same dbi
with a different `Comparator::name` is refused (`Io(InvalidInput)`). The
*cross-open* case is **not** detected. A stored comparator fingerprint checked
at open is the natural fix and there is nowhere to put one: `DBRecord` is
exactly 48 bytes with every offset assigned (SPEC 02 §3.1), and its only two
unused *values* — `flags` (offset 42) and `leaf2_ksize` (offset 44) — are
already reserved for DUPSORT/DUPFIXED in milestone 2.8 (parked 2026-07-20, §12). Widening the record or
repurposing those fields is an on-disk **format** change, which CONTRIBUTING.md rule 5
puts behind an ADR and human approval. **Deliberately not taken in 2.4**; the
hazard is documented, filed as D-014, and left for a maintainer decision.

---

## §1 — Tree shape and terminology

- A database is a B+tree: internal **branch** pages hold `(separator key →
  child pgno)`; **leaf** pages hold `(key → value)`. All values live at the leaf
  level (values too large to inline hang off leaves via overflow runs, SPEC 02
  §5). The tree is rooted at a `DBRecord.root` (SPEC 02 §3.1); an empty tree has
  `root = PGNO_INVALID` and `depth = 0`.
- Every branch page's node 0 has an **empty separator key** and points to the
  subtree containing all keys `<` node 1's key. For `i ≥ 1`, node `i`'s
  separator is the smallest key present anywhere in child `i`'s subtree. Thus in
  a branch, child `i` covers `[sep(i), sep(i+1))` with `sep(0) = −∞`.
- **All leaves are at the same depth** (`= DBRecord.depth`); the tree grows/
  shrinks only at the root (§9).
- A **cursor** is a root-to-leaf path: arrays `page[0..top]` (pages from root to
  current leaf) and `ki[0..top]` (the chosen child/entry index at each level),
  plus flags `INITIALIZED` and `EOF`. `top` is the leaf level.

---

## §2 — Search (descend to a key)

`search(tree, key) -> Cursor` positions a cursor at the leaf that would contain
`key`, with `ki[top]` = the index of the first entry `≥ key` (the *lower-bound*
slot; may equal `NUMKEYS(leaf)` if `key` is greater than every entry on that
leaf). It does **not** decide membership — the caller compares.

```
search(tree, key):
    if tree.root == PGNO_INVALID: return EMPTY cursor (INITIALIZED=false)
    pg = tree.root; depth = 0; cursor.clear()
    loop:
        cursor.page[depth] = pg
        node = load(pg)
        if node.is_leaf:
            i = node_lower_bound(node, key)   # first entry with entrykey >= key
            cursor.ki[depth] = i
            cursor.top = depth
            cursor.INITIALIZED = true
            return cursor
        else: # branch
            i = branch_child_index(node, key)
            cursor.ki[depth] = i
            pg = child_pgno(node, i)
            depth += 1
```

- `node_lower_bound(leaf, key)`: binary search over the sorted node-pointer
  array; returns the least `i` with `entrykey(i) >= key`, else `NUMKEYS`.
- `branch_child_index(branch, key)`: the child whose range contains `key`.
  Binary-search the separators (node 0 = `−∞`): return the greatest `i` with
  `sep(i) <= key` (node 0 always qualifies). Equivalent: `upper_bound(key) − 1`.
- **Empty tree**: returns an uninitialized cursor; `get` → `None`, first/last →
  EOF, set/set_range → NotFound/EOF as per §4.

`get(tree, key)`: `c = search(tree, key)`; if `c` initialized and
`c.ki[top] < NUMKEYS(leaf)` and `entrykey(c.ki[top]) == key` → return value
(inline slice, or read the overflow run for BIGDATA); else `None` (heed maps a
missing key to `Ok(None)`, never an error — SPEC 00 rows 14/30).

*(Realization note, perf track 2026-09-27: the engine implements point `get` as
a cursor-free exact descent, `Tree::find_exact` — no path stack is built, and
exactness comes straight from the leaf's binary search rather than a second
compare of the found key, as LMDB's `mdb_node_search` reports it. Semantics,
the error taxonomy and the §4 depth bound (`depth + 2` capped at
`CURSOR_STACK`) are identical to the cursor form above; cursor-based `get`
paths are unchanged.)*

### §2.1 — Key-size validation on reads vs. writes (observed via the oracle, M1.3)

The engine surfaces the same `search`, but LMDB validates key size differently
depending on the entry point — pinned by `zerodb-oracle` differential tests
(`read_differential.rs`) and replicated in Phase 1:

| Operation | empty key (len 0) | oversized key (len > 511) |
|-----------|-------------------|---------------------------|
| `put` / `put_with_flags` / `put_reserved` | `BadValSize` | `BadValSize` (maxkey checked up front — SPEC 01 §S4) |
| `get` / `set` (exact) | `BadValSize` | **`Ok(None)`** — search finds nothing, no error |
| `del` | `BadValSize` | **`Ok(false)`** — search finds nothing (del does **not** check maxkey up front, unlike put) |
| `set_range` / `get_greater_than` / `get_lower_than_or_equal_to` | `BadValSize` (an explicit `MDB_SET_RANGE` with a zero-size key is rejected) | `None`/last per the seek — no error |
| `prefix_iter` / `prefix_iter_mut` (forward) | `BadValSize` (realized as `set_range(prefix)`; the adapter applies it to both the read and the write-cursor variant — 2026-09-09) | empty scan — no error |
| `rev_prefix_iter` (reverse) | **works** — full reverse iteration (its successor is unbounded, so it seeks via `last`, not `set_range`) | empty scan — no error |
| `range` / `range_mut` (forward) with an empty **start** bound; `rev_range` / `rev_range_mut` with an empty **end** bound | `BadValSize` as the **first item** (heed seeks that bound with `MDB_SET_RANGE`); the failed seek leaves the cursor unpositioned, so the next items iterate from the first (forward) or last (reverse) entry, still bounded by the other bound. An empty key as the *other* bound is only compared, never an error (generated scenarios, `scenario_regressions.rs`, 2026-11-20) | `None`/last per the seek — no error |
| `delete_range` with an empty start bound | **`Io(InvalidInput)`** (`EINVAL`), nothing deleted: heed's delete loop calls `del_current` on the failed seek's unpositioned cursor, which LMDB refuses; the adapter's write iterators refuse `del_current` before their first seek the same way | as `range_mut` |

The unifying rule: **write ops** (`put*`) validate `maxkey` before searching, so
both an empty and an oversized key are `BadValSize`; **read/search ops** reject
only the *empty* key (an explicit zero-size `MDB_SET`/`MDB_SET_RANGE` fails),
while an *oversized* key is not an error — it simply matches nothing. The one
asymmetry is `rev_prefix_iter` of an empty prefix, which seeks via `last` rather
than a zero-size set-range and therefore succeeds.

---

## §3 — Reading a value (zero-copy + overflow)

- Inline value: return `&[u8]` borrowed from the mapped page (RoTxn) or from the
  dirty page (RwTxn) — the borrow lifetime and dirty-page stability rules are
  SPEC 04's value-borrow contract. This doc assumes those hold.
- `F_BIGDATA` value: read `dsize` bytes starting at `head*psize + HEADER_SIZE`
  where `head` = the 8-byte pgno in the leaf cell (SPEC 02 §5). Still zero-copy:
  the overflow run is contiguous in the map. A run read from the map is
  borrowed as exactly the `⌈(HEADER_SIZE + dsize) / psize⌉` pages the value
  needs, never further (SPEC 04 TXN-37/38, ADR-0021 amendment 1).
- `Database::len` reads `DBRecord.entries`; `is_empty` = `entries == 0`
  (SPEC 00 rows 39/40).

---

## §4 — Cursor state machine (read positioning)

Each operation below states exact positioning and the empty-DB / EOF edges.
`NUMKEYS(p)` is entries on page `p`. A cursor at EOF has `INITIALIZED=true`,
`EOF=true` and yields `None` until repositioned. Ops map to SPEC 01 Table 5
`MDB_cursor_op`s (slug in parentheses) and to SPEC 00 rows.

**Path bound.** A cursor's root-to-leaf frame stack is inline with capacity
**32** (LMDB's `CURSOR_STACK`). With the minimum branch fanout of 2, depth 32
already addresses 2^31 leaf pages — beyond any representable env — so the
bound is unreachable for a well-formed tree; a descent that would exceed it
(a corrupt `depth` or a page cycle) fails with the same typed structural
error as the per-descent iteration guard (INV-7), never unbounded growth.

### first (`MDB_FIRST`) — SPEC 00 r41/r43

Descend taking child 0 at every branch level to the leftmost leaf; `ki[top]=0`.
Empty tree → `None`, cursor stays uninitialized. Sets `EOF=false`.

### last (`MDB_LAST`) — SPEC 00 r42

Descend taking the last child (`NUMKEYS−1`) at every branch to the rightmost
leaf; `ki[top]=NUMKEYS(leaf)−1`. Empty tree → `None`.

### next (`MDB_NEXT`) — SPEC 00 r43/r44/r45

- If not `INITIALIZED`: behave as **first** (LMDB starts an uninitialized
  forward iterator at the beginning).
- Else `ki[top] += 1`. If `ki[top] < NUMKEYS(leaf)` → done. Otherwise ascend:
  walk up while the parent's child index is the last child; if the root is
  reached that way → set `EOF`, return `None`. Else advance the parent's child
  index by 1 and descend child-0 to the new leftmost leaf, `ki[top]=0`.
- At EOF, `next` keeps returning `None`.

### prev (`MDB_PREV`) — SPEC 00 r44/r46

- If not `INITIALIZED`: behave as **last**.
- Else if `ki[top] > 0` → `ki[top] -= 1`, done. Otherwise ascend while the
  parent's child index is 0; if root reached → `None` (before-begin; cursor
  becomes uninitialized/at-begin, a subsequent `next` yields first). Else
  decrement the parent's child index and descend to the *rightmost* leaf of that
  child, `ki[top]=NUMKEYS(leaf)−1`.

### set (`MDB_SET`) — SPEC 00 r30 (get-by-cursor), SPEC 01 `cursor_set_exact`

Exact match. `c = search(tree,key)`; if positioned on an entry with
`entrykey == key` → position there, return it. Else → `NotFound`
(`MDB_NOTFOUND`); cursor is left *unpositioned for iteration* (LMDB leaves it
usable only via a fresh op). Used by existence checks.

### set_key (`MDB_SET_KEY`) — SHOULD, SPEC 01 `cursor_set_key`

As **set**, but returns the found key+value. Same machinery; included for
completeness (no Phase-1 consumer, SPEC 01 Table 5).

### set_range (`MDB_SET_RANGE`, `≥`) — SPEC 00 r44/r45/r47/r48

Lower-bound seek. `c = search(tree,key)`. If `ki[top] < NUMKEYS(leaf)` → the
entry there is the first `≥ key`; return it. If `ki[top] == NUMKEYS(leaf)` (key
is past the end of that leaf) → perform **next**'s ascend-and-descend to land on
the first entry of the following leaf; if none → `EOF`/`None`. Empty tree →
`None`. This is the workhorse behind ranges, prefix scans, and both neighbor
seeks.

### get_greater_than (`>`) — SPEC 00 r47 (milli facet tree)

```
get_greater_than(key):
    r = set_range(key)                 # first entry >= key
    if r is None: return None          # nothing >= key
    if current_key == key: return next()   # skip the equal one
    return r                            # already strictly greater
```

Positioning: on the least entry with `entrykey > key`. Empty/no-such → `None`.

### get_lower_than_or_equal_to (`≤`) — SPEC 00 r48 (milli facet tree)

```
get_lower_than_or_equal_to(key):
    r = set_range(key)                 # first entry >= key
    if r is None:                      # key is greater than everything
        return last()                  # the max entry is <= key (if any)
    if current_key == key: return r    # exact hit is <= key
    return prev()                      # first >= key was strictly >, step back
```

Positioning: on the greatest entry with `entrykey <= key`. If the tree is empty,
or `key <` the minimum entry (so `set_range` hit the first entry which is `>`
key and `prev` runs off the front) → `None`.

### prefix iteration — SPEC 00 r45/r46 (`prefix_iter`, `rev_prefix_iter`)

Prefix `P` is realized as a bounded range, **no** special comparator:

```
prefix_iter(P):
    start at set_range(P)
    while current is Some and current_key.starts_with(P):
        yield current; next()
    stop at the first key that does not start with P (or EOF)
```

`rev_prefix_iter(P)`: seek to the first key `> P·0xFF…` (the least key strictly
greater than every key with prefix `P`) via set_range of the prefix's successor,
step `prev`, then iterate `prev` while `current_key.starts_with(P)`. Concretely
LMDB/heed compute the smallest key greater than all `P`-prefixed keys
(`prefix_successor(P)` = increment the last non-`0xFF` byte, dropping trailing
`0xFF`s; if `P` is all `0xFF` there is no successor and iteration starts at
`last`). Empty result if no key has prefix `P`.

### range / rev_range — SPEC 00 r44

Forward: `set_range(lower_bound)` then `next` while `current_key` satisfies the
upper bound (inclusive/exclusive per the `Bound`), respecting an excluded lower
bound by skipping an equal first key. Reverse: start at the upper bound
(`set_range(upper)` adjusted for inclusive/exclusive, or `last` for an unbounded
upper) and step `prev` while the lower bound holds. Bounds semantics mirror
Rust `RangeBounds`; the engine only provides the primitive seeks (set_range,
next, prev, first, last) and the iterator adapter enforces the bounds.

### get_current (`MDB_GET_CURRENT`) — SPEC 00 r33/r34/r43

Return key+value at the current position without moving. Requires
`INITIALIZED` and not `EOF`, else `MDB_NOTFOUND`/`EINVAL` (mirrors LMDB;
underlies `iter_mut`/`prefix_iter_mut` rewrite and the write-cursor ops §7).

### advance_by / retreat_by (skip `n`) — SPEC 00 r43–r46 (`Iterator::nth`, `skip`)

No LMDB counterpart: LMDB's C cursor moves one entry per call, so heed over
LMDB implements `skip(n)` as `n` calls to `MDB_NEXT`/`MDB_PREV`. ZeroDB's read
iterators override `Iterator::nth` (which `skip` calls) with a cursor skip that
lands on the same entry without visiting the ones in between.

- `advance_by(n)` reaches the position `n` calls to **next** reach. While
  `n <= NUMKEYS(leaf) − 1 − ki[top]`, set `ki[top] += n` and stop. Otherwise
  subtract the `NUMKEYS(leaf) − ki[top]` steps that reach the next leaf's first
  entry, perform **next**'s ascend-and-descend to that leaf (`ki[top]=0`), and
  repeat. Running out of leaves sets `EOF` and yields `None`, as **next** does.
- `retreat_by(n)` mirrors it with **prev**: `ki[top] -= n` while `n <= ki[top]`,
  otherwise subtract `ki[top] + 1` and move to the previous leaf's last entry.
  Running out of leaves goes before-begin.
- Bounds: before the walk leaves a leaf, the iterator's terminating bound is
  tested against that leaf's last key (first key in reverse). If it fails, the
  skip stops with `None`, since every later entry is past the bound too, so an
  overshooting skip over a range or prefix never walks past the bound's leaf.
  After landing, the landing key gets the same bound test **next** applies;
  keys are sorted, so a landing key in bounds means every skipped key was.
- An unpositioned or `EOF` cursor has no leaf to count from and takes `n`
  single steps. A range iterator's first item is always its seek.

`nth(n)` therefore yields exactly what `n` calls to `next` followed by one more
yield, at the cost of one leaf-header read per crossed leaf instead of one key,
value and bound test per skipped entry. The one difference is under corruption:
a skipped entry's value is never resolved, so a damaged overflow page behind a
skipped entry goes unnoticed, and a page error met while crossing leaves (each
crossed leaf goes through the normal leaf read, validated unless the env trusts
the file) is yielded as the item rather than consumed as a skipped one.

**EOF/empty summary.** Empty tree: first/last/set_range/get_current → `None`;
next/prev → `None`; set → `NotFound`. Non-empty at the boundary: `next` past the
max → `EOF`+`None` (idempotent); `prev` past the min → before-begin (`next`
resumes at first).

---

## §5 — Copy-on-write (COW) rules

The write path mutates a private, shadow copy of every page it touches.
The rules (SPEC 04 owns dirty-set *storage*; this section owns *when* pages are
copied and how pgnos propagate):

1. **First-touch copy.** Before modifying page `P` reachable from the committed
   root, allocate a fresh page `P'` (a new pgno, §8), copy `P`'s contents,
   stamp `P'.txnid = current_txnid`, and add `P'` to the txn's dirty set.
   *(Amended 2026-10-19, ADR-0030.)* The copy moves only `P`'s used bytes, the
   header and pointer array `[0, HEADER + lower)` and the cell heap
   `[HEADER + upper, psize)`, as LMDB's `mdb_page_copy` does; the free gap
   between them keeps whatever `P'`'s frame or map page held. No reader,
   checker or recovery path reads a gap. A source whose bounds do not check is
   copied whole, and a freshly allocated heap frame is always filled whole. All
   further edits in this txn hit `P'`. `P` (the old version) is scheduled for
   the GC DB at commit (SPEC 05) — readers on the old root still see it.
2. **Already-dirty pages** (created or copied earlier in this same txn, i.e.
   `P.txnid == current_txnid` and present in the dirty set) are edited in place;
   no re-copy.
3. **Parent-chain dirtying / pgno remapping.** When `P` is copied to `P'`, the
   parent branch node that pointed at `P`'s old pgno must be updated to `P'`.
   Because search descends root→leaf, COW is applied top-down along the cursor
   path: copying a leaf forces copying its parent to rewrite the child pgno,
   which forces copying its parent, up to the root. The new root pgno is
   recorded in the txn's working `DBRecord.root` and written to the meta at
   commit (SPEC 02 §3). A consequence the write path uses: while the txn has
   spilled nothing (SPEC 04 TXN-69), a path whose last page is already dirty
   is dirty at every level, so the whole path is left as is after that one
   test (LMDB's `mdb_cursor_touch` finds such a path with nothing to copy, one
   `P_DIRTY` test per level).
4. **Cursor fix-up.** After a page is copied/split/merged, every live cursor in
   the same txn positioned on the affected page(s) must still point at the
   logically-same entry. *(Clarified 2026-07-16, M1.4 / ADR-0004 D5; mechanism
   de-mandated 2026-09-10 — see §5.4a.)* LMDB tracks and repairs **sibling**
   cursors because C permits many live cursors in one write txn; under ZeroDB's
   borrow model **at most one cursor can exist across a mutation** — mutations
   reach the tree through `&mut RwTxn` or through the single write cursor
   holding it exclusively — so fix-up reduces to the *acting* cursor's own
   position. No sibling-cursor tracking infrastructure exists. If a later phase
   exposes concurrent write cursors, that requires a new ADR.

5. **Overflow pages are COW'd as whole runs**: modifying a BIGDATA value frees
   the old run and allocates a new one (§8); overflow pages are never edited in
   place across txns. This holds in every mode — there is no same-run-length
   in-place overwrite (see §6.1).

**Where dirty bytes live (ADR-0017, ADR-0021 — storage is SPEC 04's; noted here
because §5's rules survive it).** By default dirty frames are heap-staged and
written to the file at commit. Under `WRITE_MAP` the first-touch copy lands
**in place in the map at the new pgno** (ADR-0021) — safe
mid-txn because `allocate` only returns pages no live snapshot references
(SPEC 04 TXN-62) — and commit writes no tree pages back. Independently, a large
txn may **spill** dirty tree pages to the file mid-txn (ADR-0017, SPEC 04
TXN-68..71); a spilled page that is touched again is **unspilled** into a frame
at the **same** pgno (TXN-72, LMDB `mdb_page_unspill`) — no new pgno, no
parent-pointer rewrite, no free. Rules 1–4 are therefore unaffected: COW
identity is the pgno, which spill/unspill never changes; a retained cursor path
(§5.4a) keys on pgnos and stays valid; the §6.6 finger re-verifies per-frame
dirtiness at use time, so a spilled frame is an ordinary miss.

miri must exercise get-then-put sequences: a `&[u8]` obtained by
`get` before a `put` must not dangle — enforced by SPEC 04's dirty-page
stability contract; this doc requires only that COW never *moves* an
already-dirty page's backing storage while a borrow into it is live.

### §5.4a — Position preservation is a contract, not a mechanism 

The M1.4 rule read: *"The M1.4 write cursor tracks its position **by key** and
re-seeks after each of its own mutations, which is trivially stable across
splits/merges."* That described the implementation and, by sitting in a
normative list, **mandated** it. It is hereby demoted to one permitted
mechanism among others.

**The requirement.** After any mutation performed *through* a cursor, that
cursor's **logical** position MUST be unchanged — the entry a subsequent
`next` / `prev` / `get_current` yields MUST be the one the pre-mutation
position defines (§4, and §7 for the post-delete case). Nothing else is
required. In particular the spec does **not** require that the position be
*recomputed*, only that it be *correct*.

**Permitted mechanisms.** An implementation MAY:

- re-derive the position by key on the next access (the M1.4 mechanism); or
- **retain the physical path** (`(pgno, ki)` per level) across the mutation
  and resume from it; or
- retain it in the cases where it provably survives and re-derive otherwise.

**Obligations if a path is retained.** The retained path MUST be discarded, or
repaired, whenever the mutation could have moved the entry it names. At minimum:

| event | effect on a retained path |
|---|---|
| COW of any page on the path (§5.1–§5.3) | pgnos on the path change; the path MUST be remapped to the new pgnos |
| cell removal/insertion on the cursor's own leaf | `ki` on that leaf shifts; MUST be adjusted |
| borrow from a sibling (§10) | entries move between two leaves and a parent separator is rewritten; the path MUST be adjusted or discarded |
| merge (§10) | one leaf is freed and its entries move to the sibling; the path MUST be repaired to the surviving page or discarded |
| root shrink (§9) | tree depth changes; the path MUST be truncated or discarded |
| any error that poisons the txn (SPEC 04) | the cursor is unusable; no obligation |

Discarding is always a correct implementation of "repair"; it costs a re-seek,
which is exactly the M1.4 mechanism applied selectively.

**Implemented repair table (2026-09-27, c4ab096, 17fdb24; extended to the
left pairing 2026-10-31, issue #137).** This table covers deletes; puts
through the write cursor follow §5.4b. The engine retains the path across
`del_current` and repairs it for the structural cases below; everything else
discards. The rebalance reports one of *unchanged* (no structural change — the
path is valid as-is), *kept* (repaired per this table), *kept + root pop* (as
kept, plus frame 0 must be dropped), or *invalidated* (discard and re-seek).
The table follows LMDB's cursor fix-ups in `mdb_node_move` (a cursor on the
page receiving a node from the left moves up one slot) and `mdb_page_merge`
(a cursor on the merged-away page moves to the left page, its slot past the
left page's own entries). Before 2026-10-31 only the leftmost pairing (P =
child 0, paired with its RIGHT sibling: every delete of a front-to-back
drain) was repaired, and the left pairing invalidated.

| §10 event at a level (page P on the path) | per-level repair |
|---|---|
| borrow from the right sibling (P = child 0; leaf or branch), no ancestor split | keep every frame as-is: P keeps its pgno (it is already dirty), the moved entry is *appended* at/after the vacated `ki` (so the slot still holds the successor when the tail was deleted), and the parent's separator rewrite at child 1 moves no lower-indexed child |
| borrow from the left sibling (P = child ≥ 1; leaf or branch), no ancestor split | P's frame `ki` += 1: the moved entry (leaf) or child (branch) becomes P's slot 0 and every slot shifts up one; P keeps its pgno and the parent's separator rewrite at P's own index moves no child |
| merge with the right sibling (right into left = P), right sibling non-empty | keep every frame as-is: P survives with its pgno, the sibling's cells land at/after the vacated `ki`, the parent only loses child 1; the parent level then re-enters this table (merge cascade) |
| merge with the left sibling (P into the left sibling L), L non-empty | P's frame moves to L, `ki` += L's entry count before the merge; the parent frame's `ki` −= 1 (P's index is gone, L's is one less); the parent level then re-enters this table |
| root shrink to the remaining branch child (§9) | pop frame 0: the surviving child is the single-child root's child 0, which is exactly the path's frame 1 |
| any ancestor **split** during a separator rewrite (a longer separator can split the parent, up to a root grow) | invalidate — splits move sibling frames and can add a level; not followed |
| root shrink to empty (last entry deleted) | invalidate — the path names a freed page |
| sibling with zero cells (hostile image) | invalidate — the vacated slot could sit past an empty page |

After a kept delete the cursor sits on the vacated slot (LMDB's `C_DEL`):
`next` reads the slot as is (it holds the successor, or is one past the last
cell when the tail was deleted, and then steps to the next leaf); `prev` steps
back from it to the predecessor (LMDB's `mdb_cursor_prev` after `C_DEL`).
Every other positioning op re-derives from the deleted key. A step that stays
inside the parked leaf reads its slot straight from the parked path, as
`mdb_cursor_next`/`mdb_cursor_prev` move `mc_ki` in the page the cursor
holds.

**Debug shadow check (mandatory while a path is retained).** In debug builds
(`debug_assertions`), after every delete that keeps the path — repaired or
untouched — the engine re-runs a fresh root-to-leaf search for the deleted key
and asserts it reproduces the kept path exactly: same `pgno` and same `ki` at
every level (the deleted key's insertion slot IS the vacated slot), the key
absent, and, when the vacated slot is live, the entry it holds strictly greater
than the deleted key under the tree's ordering. Every `cargo test`, fuzz and
stress run therefore re-derives every kept path; a repair bug fails loudly
instead of silently skipping or repeating entries in a cursor drain.

**Why this was changed.** The mandate cost two full root-to-leaf descents per
entry on `del_current` (one for the delete, one for the following re-seek),
which made ZeroDB's cursor-delete loop **4.2×** the fork's — where LMDB's is
*cheaper* than its own point delete because `C_DEL` resumes in place. That is
`del_current`'s dominant cost and it is paid at nine `del_current` call sites in
milli, four of them in the current indexer. Measured on the real server, the
`prefix_iter_mut` + `del_current` loop in
`post_processing::prefix::delete_prefixes` runs at **3.63×**
(performance item **B8a**; the 2026-09-10 "meilisearch delete heavy macos" run).
The contract above is what the fork actually guarantees; the re-seek was never
part of it.

### §5.4b — Retained path across a cursor put (2026-10-19)

A write-cursor put whose key is byte-equal to the key of the entry under the
cursor — `put_current`, and the plain (no-flag) general cursor put that heed's
`put_current` maps to, reserved (§7 `RESERVE` form) or not — is an overwrite
**at the cursor's position**: the
engine applies the §6.1 replace at the parked root-to-leaf path, without
searching for the key. LMDB's `MDB_CURRENT` put likewise writes at
`mc_pg[top]`/`mc_ki[top]` with no search.

| outcome of the replace | effect on the retained path |
|---|---|
| same-size inline value on a leaf the txn already owns (dirty) | keep, untouched: the value bytes are overwritten in place. Every ancestor of a dirty page is the txn's own page too (a page is copied only below a touched parent, §5.3), so no level needs a COW — LMDB's `mdb_page_touch` skips such pages on `P_DIRTY` |
| fits in its leaf (same-size in place, or remove + reinsert at the same slot) | keep: `touch_path` remapped every pgno during COW, and the entry is back at the same `ki` with the same key, so no separator above it changed |
| leaf split (§6.2; may cascade to branch splits and a root grow) | keep, repaired (2026-10-31): the leaf frame names the half that received the cell — slot `newindx` on the left page or `newindx - s` on the right one, for the general split; slot 0 (APPEND-style) or 1 (end pair) of the right page, for an end split (§6.4). Each branch level the separator rises into then follows the child holding the cell: `ki` itself, or `ki + 1` when the cell went right; when that branch splits at `s` too (§6.5), index `x` becomes `x` on the left page or `x - s` on the right (index `s`, the rising cell's child, is the right page's node 0). A root grow puts the new root's frame on top: child 0 or 1, whichever is the half below. LMDB fixes up the splitting cursor the same way at the end of `mdb_page_split` |
| error that poisons the txn | no obligation |

The cursor checks the key under it while it views the leaf for the replace;
when it differs the put changes nothing and the keyed put runs instead. The
keyed put is taken — and the path dropped, as before — for every other cursor
put: any put flag (`NO_OVERWRITE`, `APPEND`,
…), a key other than the current one (including one equal only under a custom
comparator), a cursor sitting on a slot a delete just vacated, and trees with
the sequential-writes setting (their §6.6 finger bookkeeping lives on the keyed
path).

A reserved put then hands out the slot at the kept path's leaf frame: the
inline value there, or the overflow run its cell names. When the path could not
be kept it locates the key by search.

**Debug shadow check.** As for deletes: after every put that keeps the path, a
debug build re-runs a fresh search for the key and asserts it is found at
exactly the kept path, same `pgno` and `ki` at every level — splits and root
grows included.

*(Amended 2026-10-31, issue #138: a split used to discard the path, the next
access re-seeking by key. The repair follows the split instead; it is
confined to the put path — a delete's separator rewrite that splits an
ancestor still invalidates, §5.4a.)*

---

## §6 — Insert with page split (put)

`put(tree, key, value, flags)` (SPEC 00 r31/r32/r35, SPEC 01 Table 3):

```
put(key, value, flags):
    validate: 1 <= key.len <= 511 else BadValSize (empty key rejected)   # SPEC01 §S4
              value.len <= MAX_DATA_SIZE else BadValSize
    if the tree's sequential-writes setting is on and its rightmost-leaf finger
        hits: insert there, skip the descent (§6.6; ADR-0015)
    if flags has APPEND: see §6.3
    c = search(tree, key)                       # COW along the descent path (§5)
    if c positioned on entrykey == key:         # key exists
        if flags has NO_OVERWRITE:              # SPEC01 §S2
            return KeyExist, exposing the existing value in the caller buffer
        replace value at c (§6.1)
    else:
        insert new node at c.ki[top] (§6.2)
    update DBRecord stats (entries, page counts, depth)
```

### §6.1 — Replace an existing value

- Same encoded cell size, **inline↔inline same length only**: overwrite the
  value bytes in place on the (dirtied) leaf. This is the `MDB_RESERVE` /
  `put_current` same-size fast path (SPEC 01 §S3). *(Scoped to inline values
  2026-10-05 to match the code: an earlier revision also claimed an in-place
  overwrite for a BIGDATA→BIGDATA replace of the same run length, which was
  never implemented and contradicted §5 rule 5 — `put_apply` has only the
  inline arm.)*
- Anything else — different size, or an old/new BIGDATA value of **any** run
  length: delete the old node (freeing an old overflow run if any, §8 and §5
  rule 5) and insert the new one at the same slot; may trigger a split (§6.2)
  or, if it shrinks the page below threshold, is left to the caller's next
  rebalance (put itself never merges — only delete does, §8/§10).

*(Single-descent RESERVE, 3cee9aa / issue #10: every no-split insert arm carries
the settled `(leaf pgno, slot)` out of the insert (`ReserveLoc`), so
`put_reserved` hands the caller its slice without a second descent; only a split
falls back to a re-search by key, and in debug builds every carried position is
cross-checked against a fresh descent.)*

### §6.2 — Insert into a leaf; split when full

Compute the new cell size (§SPEC 02 §4.2 inline rule decides inline vs BIGDATA;
allocate the overflow run first if BIGDATA). If it fits in the leaf's free space
(`upper − lower ≥ cell_size + 2` for the new pointer) → insert: shift the
node-pointer array to open slot `ki[top]`, write the pointer, place the cell in
the heap (decrement `upper`), bump `lower += 2`. Done.

Otherwise **split** the leaf:

```
split(page P at insertion index newindx, new cell):
    allocate right sibling R (new pgno)
    choose split_indx (§6.4)
    move entries [split_indx .. NUMKEYS) from P to R (in order)
    insert the new cell into whichever of P / R now owns newindx
    sepkey = first key of R                     # smallest key in the right page
    propagate (sepkey -> R.pgno) into the parent branch at ki[top-1]+1:
        if the parent has room: insert there
        else: split the parent recursively (branch split, §6.5), which may
              propagate up to a root split (§9 grow)
```

### §6.3 — APPEND-optimized insert (SPEC 01 §S1)

`put(..., APPEND)` does **not** do a normal search. It positions at the
**last** entry (`last()`), compares `key` against the last key:

- `key > last_key` (the tree's ordering, §2.0; memcmp by default): insert at the end — at
  slot `nkeys`, one past the last cell the positioning read, with no second view of
  the leaf (LMDB bumps `mc_ki` after `mdb_cursor_last`). When every page on the
  rightmost path is already the txn's own (an append load between two splits), the
  §5.3 COW pass has nothing to copy and is skipped, as LMDB's `mdb_page_touch` skips
  `P_DIRTY` pages. If the rightmost leaf is full,
  split with the **end-of-page insert-point policy** (§6.4): put the *new* key
  alone on a fresh right page instead of splitting the full page in half — this
  keeps sequentially-loaded pages ~100 % full and avoids repeated half-empty
  pages (milli facet bulk / arroy item append). *(A plain put at the end of a
  full leaf also avoids the median split, but moves the old last entry to the
  right page with the new one, §6.4; only APPEND puts the new key alone.)*
- `key == last_key` or `key < last_key`: `KeyExist` (`MDB_KEYEXIST` → heed
  `KeyExist` → arroy `InvalidItemAppend`). Equal-to-last is an error, **not** a
  silent overwrite (contrast plain put).
- APPEND into an **empty** tree always succeeds (root is `PGNO_INVALID`; create
  the first leaf, §9). Only the last key is validated, not full order (but since
  every prior append was strictly ascending, the tree stays sorted).

### §6.4 — Split-point policy (ADR-0002 §D6; end-of-page rule ADR-0005 D5)

**[Amended by ADR-0005 D5. The end-of-page insert-point rule below now governs *any* insert
that lands at `newindx == nkeys` (plain puts included), not just APPEND; the
median-fit-adjust rule is scoped to non-end inserts. The pre-amendment text is
preserved for the record at the end of this section.]**

Setup. The full page holds `nkeys` cells; the new cell is inserted at position
`newindx` (`0 ≤ newindx ≤ nkeys`). Consider the **post-insert sequence** of
`nkeys + 1` cells, indices `0 .. nkeys`, with the new cell occupying slot
`newindx`. A split point `s` sends post-insert indices `[0, s)` to the **left**
page `L` and `[s, nkeys+1)` to the **right** page `R` (half-open: index `s`
belongs to `R`). Let `C = psize − HEADER_SIZE` be the body capacity and, for a
page holding a set of cells, `used = Σ(cell_size + 2)` (each cell plus its 2-byte
pointer). A split is **feasible** at `s` iff `used(L) ≤ C` **and** `used(R) ≤ C`.

- **End-of-page split, leaves (`newindx == nkeys`) — MUST (AMENDED
  2026-10-17, issue #105).** When the new cell lands at the very end of a full
  leaf (`newindx == nkeys`; the new key is greater than every existing key on
  the page), the split point depends on how the cell was put, as in the
  fork's `mdb_page_split`:
  - **APPEND (§6.3):** force `s = nkeys`. **All** `nkeys` existing cells stay
    on `L`, and the new cell alone starts `R`.
  - **Plain put:** force `s = nkeys − 1`. The old last cell and the new cell
    form `R`; the first `nkeys − 1` cells stay on `L`. If the full page holds
    fewer than two cells, or the two cells do not fit on one page (not
    reachable: `max_node_size` guarantees two entries fit, SPEC 02 §4.2), the
    APPEND form applies instead.

  Observed through the oracle (`crates/zerodb-oracle/tests/differential/ascending_fill_parity.rs`,
  `*_leaf_model*` tests): an ascending load of `n` entries over leaves of
  `cap` entries builds `ceil(n / cap)` leaves with APPEND and
  `1 + ceil((n − cap) / (cap − 1))` with plain puts, in both engines. Both
  forms keep sequentially loaded leaves nearly full, where the median rule
  would leave a cascade of ~50 %-full leaves (ADR-0005 D5: 400 ascending
  ~500 B puts gave ~132 leaves under the median rule against ~68 for the
  fork). Branch splits apply the rule in the two-children form described in
  the branch-split note below.

  Pre-amendment text (superseded 2026-10-17, preserved for the record): the
  rule forced `s = nkeys` for every end insert, plain puts included, and
  described that as the fork's behavior. The fork does that only for APPEND;
  on a plain end put it moves the old last cell too, so zerodb's leaves were
  one entry denser than the fork's (4 KiB pages, 20 000 ascending 500 B puts:
  2858 leaves against the fork's 3334).

- **Normal split — median then fit-adjust (exact) — non-end inserts
  (`newindx < nkeys`):**

  ```
  choose_split(nkeys, newindx, newcell):
      s = (nkeys + 1) / 2            # integer division; median of the post-insert seq
      loop:
          if used(L(s)) <= C and used(R(s)) <= C:
              return s               # feasible
          if used(L(s)) > C:         # left overfull  -> move boundary left
              s -= 1
          else:                      # right overfull -> move boundary right
              s += 1
  ```

  - **Direction & tie-break.** `used(L(s))` is monotonically **non-decreasing**
    in `s` and `used(R(s))` monotonically **non-increasing** in `s` (moving the
    boundary right adds cells to `L`, removes them from `R`). Because index `s`
    belongs to `R` (half-open `[s, …)`), the tie case `newindx == s` places the
    **new cell as the first entry of `R`** — this is the deterministic tie-break
    (no ambiguity about which side the boundary cell lands on).
  - **Termination.** The feasible set of `s` is a contiguous, **non-empty**
    interval (non-empty because a single cell `≤ max_node_size` and
    `max_node_size` guarantees two entries fit on a page, SPEC 02 §4.2, and a key
    is `≤ MAX_KEY_SIZE = 511 ≪ max_node_size`; oversized values are already on
    overflow so the inline cell is small). By the monotonicity above, `used(L) >
    C` means `s` is *above* the feasible interval (so `s -= 1` steps toward it) and
    `used(R) > C` means `s` is *below* it (so `s += 1` steps toward it); both
    cannot hold at once. Each iteration strictly reduces the distance to the
    interval, so the loop reaches a feasible `s` in `≤ nkeys` steps and never
    oscillates.
  - **Observable page-count parity.** This median-plus-fit-adjust follows the
    **same policy shape** as LMDB's split decision (`mdb_page_split`'s
    `split_indx`/`newindx` refinement); it is **not** claimed to pick a
    byte-identical boundary in every case. The gate is the **M1.5 tolerance
    band**: page counts must track the oracle within that band, not exactly.

- **Branch splits — end-of-page rule, two-children form (extends ADR-0005 D5 to
  branches) — MUST.** When the new cell
  lands at the end of a full **branch** (`newindx == nkeys`), force
  `s = nkeys − 1`: the old last cell is the rising separator (§6.5), its child
  becomes node 0 of `R`, and the new cell is node 1 of `R` — exactly **two
  children on `R`**; the first `nkeys − 1` children stay on `L`. A literal
  "new cell alone on `R`" would leave the right branch with a single child,
  violating the branch two-children minimum (INV-8). This is the fork's
  `mdb_page_split` split point for an end insert on a branch (observed via
  the oracle: `crates/zerodb-oracle/tests/differential/ascending_fill_parity.rs`, whose
  `*_branch_parity` tests check both engines' branch counts and heights
  against this rule at 4 KiB and 16 KiB pages). Both sides are feasible by
  construction: `L` is a subset of the full page, and `R` holds a key-less
  node 0 plus one cell of at most `MAX_KEY_SIZE` bytes. If the full page holds
  fewer than three children (not reachable at supported page sizes, where a
  full branch holds at least seven), the median-fit-adjust rule applies
  instead so `L` keeps two children. Non-end branch inserts
  (`newindx < nkeys`) keep the median-fit-adjust `choose_split`.

  Why it matters: every leaf split of an ascending load inserts its separator
  at the end of the parent branch, so under the median rule branches settled
  about half full (roughly twice the fork's branch count and, on narrow
  fanouts, one extra tree level). Under this rule a non-rightmost branch on an
  ascending load holds one child fewer than a full page — measured at 4 KiB
  pages with 500-byte keys over 20 000 ascending puts: 949 branch pages,
  depth 7 before; 480, depth 6 after (fork: 558, depth 6, over more leaves).

  Pre-amendment text (superseded 2026-10-17, preserved for the record):

  > *Branch-split scope (ADR-0005 D5).* The end-of-page insert-point rule is
  > applied to **leaf splits only** in Phase 1. Branch splits (§6.5) keep the
  > median-fit-adjust `choose_split` for every `newindx`, including
  > `newindx == nkeys`. Rationale: a literal "new cell alone on `R`" would
  > leave the right branch with a single child (node 0 only), violating the
  > branch `min_keys = 2` occupancy invariant (INV-8) — the fork itself does
  > not put the new child alone but lands its end-insert split at `nkeys − 1`
  > (two children on `R`) via a fit loop, a different computation from the
  > leaf "new alone" case. Leaves carry essentially all of the
  > ascending-workload fill-factor effect (there are far more leaves than
  > branches; ADR-0005 D5's ~2× ratio is a leaf phenomenon), so leaves-only
  > captures the benefit without the branch-occupancy hazard. The M1.5
  > tolerance band and the oracle page-count parity tests gate the resulting
  > counts either way.

- **Rising separator.** For a **leaf** split the separator promoted to the parent
  is the first key of `R` (the key at post-insert index `s`: the new key for
  an APPEND end split, the old last key for a plain end split); for a **branch** split it is the key at
  `s`, removed from both pages (§6.5) — the split-point key under the
  median rule, or the old last key under the end-of-page rule.

**Pre-amendment text (superseded 2026-07-16, ADR-0005 D5 — preserved for the
record).** Before the ratified end-of-page rule, the median-fit-adjust
`choose_split` governed **every** non-APPEND insert (including end inserts,
`newindx == nkeys`), and only APPEND forced the insert-point split:

> - *Normal split — median then fit-adjust (exact):* applied for every
>   `newindx` regardless of position; `s = (nkeys + 1) / 2` then fit-adjust as
>   above.
> - *Append split* (APPEND at the rightmost position, §6.3): force `s = nkeys`,
>   i.e. `newindx = nkeys` and the new cell is the sole entry of `R`; all
>   `nkeys` existing cells stay on `L`. This keeps sequentially-loaded pages
>   ~100 % full (the point of APPEND).

The amendment generalizes the APPEND split behavior to any end-of-page insert;
the measured consequence (ADR-0005 D5) is the ~2× leaf-fill improvement on
ascending plain-put workloads.

### §6.5 — Branch split

A branch splits like a leaf, except the **separator that rises to the parent is
removed from both children** (a branch separator is not duplicated — the classic
B+tree "the median key moves up, it does not stay down"). Concretely: pick
`split_indx`, the key at `split_indx` becomes the parent separator; children
`[0..split_indx)` stay left, `(split_indx..nkeys)` go right, and the rising
key's *child pointer* becomes right page's node-0 (empty-key) child. Contrast
leaf split, where the split key stays in the right leaf (leaves hold data, so no
key is discarded).

### §6.6 — Leaf finger (writer-private fast path; roadmap #6, 2026-09-28; any leaf: ADR-0053, 2026-12-10)

A pure in-memory write-txn optimization for sequential and APPEND loads
(milli's sorted bulk pattern): **nothing observable changes** — not the on-disk
format, not the put semantics, not the split policy — only which descent code
computes the target leaf. This is PostgreSQL 11 nbtree's rightmost-leaf
fastpath (commit `2b272734`) adapted to COW txns; LMDB has no equivalent to
mirror (`mdb_put` initializes a fresh cursor per call, and even `MDB_APPEND`
re-descends via `mdb_cursor_last`), so this is a documented non-LMDB lever.

**Opt-in (ADR-0015, 2026-09-28).** The finger runs only for trees whose
sequential-writes setting is on: the env option `sequential_writes` (default
off) or a per-database override. A write txn resolves the setting once per
tree (the main DB at begin, a named DB when first touched); the GC tree never
has a finger. For a tree with the setting off, `put` neither tests nor
establishes a finger, and the invalidation hooks below are no-ops on an empty
finger table. On valid inputs the committed file is byte-identical with the
setting on or off.

**What is cached.** Per tree touched by the write txn, at most one *finger*:
the full root-to-leaf descent path of the last put that did not split
(`(pgno, ki)` per level — full so a hit can run the ordinary §6.1 replace or
§6.2 insert, §6.4 split included, against it). Branch `ki`s name the child the
path takes; on the right spine they are `num_keys − 1` at every level. The
leaf `ki` is not trusted (the slot is recomputed from the live leaf at use
time). The finger is writer-private: readers, nested read children
and the commit pipeline never consult it, and it dies with the txn.

**F1 — hit rule.** A put takes the fast path iff ALL of:
1. the tree has a live finger, and every frame on it is **dirty in this txn**
   — verified at use time, never assumed from establishment — so the put
   needs no COW (`touch_path` would no-op on every frame);
2. the path re-verifies against the **current** working record: `path[0] ==
   rec.root`, `len == rec.depth`, every branch frame decodes as a branch with
   `ki < num_keys` and `child(ki)` naming the next frame, and the last frame
   decodes as a non-empty leaf. A passing walk re-proves the path through live
   child pointers, so a hit's correctness rests on this re-verification, not
   on F3's completeness;
3. `key` lies in the key range of that leaf under the tree's comparator
   (§2.0): at every branch level, `sep(ki) <= key` when `ki > 0` and
   `key < sep(ki + 1)` when `ki + 1 < num_keys`. A key between the leaf's
   first and last keys is inside that range already (§11), so the separators
   are not compared for it; a key that sorts strictly after the leaf's last
   key on the right spine needs no compare either.

With `APPEND`, rule 3 is APPEND's §6.3 validation instead: the path must be the
right spine and `key` must sort strictly greater than the leaf's last key.

On a hit the leaf alone is searched, and the put does what the descent would
have done at the returned slot: a §6.1 replace for a present key, `KeyExist`
for `NO_OVERWRITE` on a present key (no mutation, the finger kept), or the
§6.2 insert (BIGDATA/RESERVE arms and the §6.4 split included), with only the
descent and `touch_path` skipped. Anything else — no finger, any failed check
— is a **miss**: the finger is dropped and the put proceeds through §6/§6.3
unchanged.

**F2 — establishment.** After a put through the normal descent that inserted
or replaced, the finger is set from the op's final (fully-COWed) path iff the
op provably left that path valid: no depth or page count moved (no split — a
split relocates the leaf and leaves the path frames stale) and the path passes
the F1 walk. `APPEND` puts establish the same way; an `APPEND` put only hits a
finger on the right spine (F1). A fast-path hit that did not split
keeps the finger as is.

*Back-off.* A miss after the finger served at least one hit is a sorted stream
leaving its leaf, and the next descent re-establishes at once. A miss before
any hit means the puts arrive in no order: the next `b` establishments are
skipped, where `b` is 1 after the first such miss and doubles on each further
one, up to 64; any hit resets it to 0. Puts in no order then pay one failed hit
test and one establishment per 64 puts instead of one each. A sorted stream
that follows has at most 64 establishment attempts skipped; puts that attempt
none (a `NO_OVERWRITE` put on a present key, a put that splits) do not count
down, so its first hit can come later. Invalidation (F3) does not
touch the back-off: a structural change says nothing about the order of the
puts. The back-off changes when a finger exists, never what a hit does. The GC (Free)
tree is deliberately never fingered: it is written almost solely inside
`freelist_save` (GC-11..13), whose rewrite/delete interleaving would
invalidate a finger at every step.

**F3 — invalidation.** The finger is dropped (the tree's entry stays, with
its back-off state and buffer, but no put may test it until F2 re-establishes
it) by:
- any fast-path **miss** (the slow put may restructure the tree; its descent
  re-establishes per F2) and any fast-path insert that **split**;
- every **delete entry** on its tree: point delete (`delete_at_path`, which
  also serves the write cursor's `del_current`), each `delete_range` splice
  and its deferred settle pass, `clear`, `drop`;
- `free_page`/`free_run` for **any page a finger names** (all fingers, all
  trees): a freed page can be re-served by `allocate` to another tree while
  staying dirty, so a finger naming it would pass per-frame checks under the
  wrong tree. This ownership hook makes the freed-then-reused hazard
  impossible by construction; F1's spine walk independently protects against
  it, so the two are redundant on purpose.
- an errored (poisoned) txn cannot reach the fast path at all: `guard_ok`
  precedes it on every mutating entry, and the failing op itself dropped its
  tree's finger before mutating (miss/entry invalidation above).

**F4 — debug cross-check.** In every `debug_assertions` build (tests, fuzz,
stress), every hit first runs the normal §2 descent for the key and asserts it
lands on the finger's exact frames — same `(pgno, ki)` at every level, same
slot, same presence of the key — so a finger bug fails loudly instead of
corrupting the tree.

**Crash safety.** None of this state reaches disk: a hit produces exactly the
dirty frames the slow path would have produced (same bytes, same pgnos), and
the commit pipeline (SPEC 04 §9) is untouched. Every REC-6 cut point recovers
as before.

### §6.7 — Sorted-run append (beyond LMDB; ADR-0054, 2026-12-13)

`Database::sorted_writer(txn)` returns a `SortedWriter` that holds the write
txn mutably until dropped; `Database::put_sorted(txn, entries)` feeds one run
through such a writer. The typed crate and the heed adapter expose both, with
their codecs. LMDB has no counterpart; a caller that never uses them sees no
change.

**S1 — semantics.** Every `SortedWriter::put(key, value)` is a
`Database::put`: it inserts or replaces, refuses nothing for being out of
order, and validates sizes the same way (`BadValSize` leaves the tree as it
was). `put_sorted` stops at the first error, with the entries before it
applied. `MapFull` poisons the txn as a plain put does; a poisoned txn
refuses with `BadTxn`.

**S2 — the append path.** A key that sorts strictly after the tree's last key
(under the tree's comparator, §2.0) is appended at the right edge. The first
such key takes the right spine (`rightmost_path_into`), touches it (§5) and
inserts with the `APPEND` rules (§6.3), exactly as an `APPEND` put; the
writer then keeps that path, its leaf frame on the new cell. Each further
key past the last one inserts at the next slot of the held leaf with the
`APPEND` end-of-page split (§6.4); a split leaves the path on the new right
page (§6.5), and a root grow adds the new root frame (§9). No per-put
descent or path check runs: the `&mut` borrow means nothing else can change
the tree while the writer holds the path, and the writer drops the path
before anything that could (S4). Any other key (at or before the last key)
goes through the ordinary put, finger included (§6.6), which cannot change
the last key.

**S3 — layout.** With no spill between them, a run past the tree's last key
leaves the same pages, the same bytes and the same page numbers as a loop of
`APPEND` puts of the same entries, with the sequential-writes setting on or
off. The entry count, page counts and depth in the tree record follow the
same rules.

**S4 — spills and the finger.** Before an append the writer checks the spill
condition of SPEC 04 TXN-68; when a spill is due it drops the path, runs the
spill as an ordinary put's entry would, and takes the spine again on the next
append. Spill points therefore fall where they fall for a loop of puts. When
it stops appending (a key not past the last one, a spill, or the drop of the
writer) on a tree with sequential writes on, the writer offers its path to
the finger (§6.6 F2), so plain puts that follow the run hit it. Entering
append mode drops the tree's finger first (F3).

**S5 — debug cross-check.** In `debug_assertions` builds each append
re-descends to the key with §2 and asserts it lands on the held path, finds
the key, and that every frame is dirty in this txn.

**Crash safety.** As for the finger, nothing reaches disk but the dirty
frames a loop of puts would produce; the commit pipeline (SPEC 04 §9) is
unchanged.

Tests: `zerodb/tests/sorted_run.rs` (byte identity with `APPEND` puts,
random runs against a model with deletes, range deletes and aborts, errors,
a custom comparator, spills, puts after a run), the oracle's
`sorted_run_differential` against a loop of `mdb_put` (native and through
the adapter), the `diff_sorted` fuzz target, and the run variant of
`zerodb/tests/crash_smoke.rs`.

---

## §7 — Write-cursor ops: put_current / del_current

These mutate at the cursor's current position during `iter_mut` /
`prefix_iter_mut` passes (SPEC 00 rows 33/34; SPEC 01 §S3). They are `unsafe` in
heed because no live `&[u8]` borrow of the current entry may span the call.

### put_current (`MDB_CURRENT`) — SPEC 00 r33

Requires `INITIALIZED` and not `EOF`, else `EINVAL` (SPEC 01 §S3). Rewrites the
value of the entry at `ki[top]` **keeping the key**:

- Same encoded size → in-place overwrite (fast path; **inline values only**, as
  §6.1 — a BIGDATA value always takes the free+reinsert arm per §5 rule 5; the
  `_with_options` codec-swap form re-encodes the value first, then must land
  the same or a new size).
- Different size → delete+reinsert at the same key (may split, §6.2).
- **`APPEND` via `put_current_with_options`** (milli facet bulk): heed passes the
  caller's `PutFlags` straight to the underlying put with **no forced
  `MDB_CURRENT`**, so `APPEND` here behaves exactly like a plain `MDB_APPEND`
  (§6.3): the engine does its own **last-key compare** and **ignores the cursor's
  current position**. If `key > last_key` (the tree's ordering, §2.0) it appends at the end
  (append-split policy, §6.4), *wherever* the iterator happens to be parked; if
  `key ≤ last_key` (equal included) it returns `KeyExist` **even when the cursor
  is sitting on the last entry**, and does not overwrite. The cursor position is
  irrelevant to the outcome.

  > Confirmed via oracle self-test 2026-07-15
  > (`crates/zerodb-oracle/tests/differential/flag_semantics.rs`:
  > `cursor_put_current_append_ignores_position_when_greater` — key `>` last
  > succeeds while the cursor is parked at the *first* entry;
  > `cursor_put_current_append_not_greater_is_keyexist` — key `<` last and key
  > `==` last both `KeyExist` while the cursor is parked at the *last* entry, and
  > the stored value is left unmodified. Verified against the fork through heed
  > 0.22.1, matching SPEC 01 §S1.)
- **Position after a rejected flagged put.** A `put_current_with_options` that
  returns `KeyExist` still moves the cursor, as LMDB's `mdb_cursor_put` does:
  under `NO_OVERWRITE` onto the existing key it found (so `next` yields that
  key's successor, wherever the cursor was parked); under `APPEND` onto the last
  entry, which the key was compared with (so `next` yields `None`, and `prev`
  through `rev_iter_mut` the entry before the last). Nothing is written.

  > Pinned by `crates/zerodb-oracle/tests/differential/cursor_put_position.rs`
  > (`rejected_no_overwrite_*`, `rejected_append_*`; fork through heed 0.22.1
  > against `heed-zerodb`, forward and backward).
- `RESERVE` form (`RwCursor::put_reserved`, heed's
  `put_current_reserved_with_flags`): places the value first, then hands the
  caller the reserved bytes inside the dirty leaf (or the overflow run's head)
  to fill in place; those bytes MUST be written before any op that could
  move/split/free the page (SPEC 04 TXN-47, SPEC 01 §S3). ZeroDB must not zero
  the reserved region (parity with writemap peek). Observed against the fork,
  with and without `WRITE_MAP`, and matched:
  - A same-size overwrite of an inline value hands back the old value's bytes
    (LMDB's `olddata.mv_data`); any other size gets unspecified bytes.
  - The caller's closure runs only after a successful placement: a put
    rejected by the up-front checks (`BadValSize`) or by its flags
    (`KeyExist`) never runs it.
  - After the placement the cursor sits on the reserved entry, whatever the
    closure then does (a short write or a closure error leaves the entry in
    place, with the reserved length).
  - A put rejected with `KeyExist` moves the cursor as LMDB's
    `mdb_cursor_put` does: under `NO_OVERWRITE` onto the existing key; under
    `APPEND` onto the last entry, which the key was compared with.

  A plain (no-flag) reserve of the key under the cursor is placed at the
  parked path (§5.4b); every other reserve takes the keyed put.

  > Pinned by `crates/zerodb-oracle/tests/differential/cursor_put_reserved_parity.rs`
  > (fork through heed 0.22.1 against `heed-zerodb`).

### del_current (`MDB_cursor_del`) — SPEC 00 r34

Delete the entry at `ki[top]`. Frees an associated overflow run (§8). Then
**rebalance** the leaf (§10) if it fell below threshold. The cursor is left
positioned so that a following `next` yields the entry that followed the deleted
one (LMDB leaves `ki[top]` pointing at the successor slot; if the page was
merged/rebalanced, the cursor is fixed up per §5.4). `delete(key)` (SPEC 00 r36)
= `set(key)` then `del_current`, returning whether the key existed; `clear`
(r38) is a whole-tree reset.

**`delete_range` (r37) is leaf-granular (2026-09-27).** heed over LMDB
realizes r37 as a `range_mut` walk with one `mdb_cursor_del` per entry; LMDB
has no bulk range-delete primitive, so there is no LMDB technique to mirror
here. ZeroDB instead deletes one **leaf span** at a time: position at the
first covered key with the same seek + bound tests as `range` (§2.0/§4 —
every `Bound` combination, inverted bounds and custom comparators behave
exactly as the per-entry walk did), then for each leaf intersecting the
range: COW its root-to-leaf path once (§5.3), free the covered `F_BIGDATA`
runs (§8, decrementing `overflow_pages`), splice the whole covered cell span
out in one heap compaction (`LeafMut::remove_span`, equivalent to that many
single removes), decrement `entries` by the span, and rebalance that leaf
once through the ordinary §10 path. A span that ran to the leaf's end may
leave covered keys in later leaves: the walk re-descends at the first key
after the last deleted one — no cursor path is trusted across the rebalance
(§5.4a). A span that stopped mid-leaf hit the upper bound and ends the walk.
One exception to “rebalance once per leaf”: the **range-start** leaf — the
only leaf that can keep uncovered survivors *in front of* its span — defers
its rebalance to the **end of the walk** when covered keys continue past it
(rebalanced mid-walk, a below-threshold boundary leaf would borrow the next
leaf's still-covered entries back one at a time). Deferring is sound: the
survivors keep it non-empty, and the fill threshold is a delete-time trigger,
not a committed invariant (§11 INV-8); the walk settles it with one
re-descent to a surviving key once the range is gone.
The observable result (returned count, surviving entries, bound semantics,
stat counters) is identical to the per-entry walk; only the page-touch
pattern differs — one COW + one rebalance per covered leaf, and no
materialized key list.

**Position after the delete (PINNED 2026-09-10).** The contract above was
asserted from M1.4 onward but never differentially observed: the oracle's
`Op::IterMutDelCurrent` deletes and *stops*, so only the surviving content was
compared, never the surviving position. It is now pinned against the fork
through the heed surface consumers actually use:

| case | observed on the fork, and matched by ZeroDB |
|---|---|
| delete mid-page, then `next` | yields the immediate successor |
| delete the last entry of a leaf, then `next` | yields the successor — the first entry of the next leaf |
| delete the final entry of the tree, then `next` | yields `None` |
| drain the whole tree (`while next { del_current }`) | visits every key exactly once, strictly ascending, tree ends empty |
| drain only the tail | visits exactly the tail; the head survives unchanged |
| delete every *other* entry | the cursor stays aligned across alternating delete/advance |
| drain a `prefix_iter_mut` range | visits exactly the prefix's keys; the rest survives |

> Observed against the fork 2026-09-10:
> `crates/zerodb-oracle/tests/differential/cursor_delete_position.rs` (7 cases) drives
> `iter_mut` / `prefix_iter_mut` on both engines from one macro body and
> requires an identical event trace **and** identical surviving content. The
> drain cases span ~2 000 entries at the OS page size, so they cross leaf
> boundaries and force merges mid-walk — the case a retained path is most
> likely to get wrong.

**Mechanism is unconstrained.** How the cursor is left in that position — a
re-seek by key, a retained physical path, or a retained path repaired on the
structural events that invalidate it — is an implementation choice governed by
§5.4a, not by this section. The table above is the whole obligation, and the
test above is its guard: an optimization that changes any row is a divergence,
not a speed-up.

---

## §8 — Page allocation and overflow chain alloc/free

- **Single page**: serve the txn's loose list first, else obtain a pgno from
  the GC DB's reusable set, else from the base meta's **free-list annex pool**
  (format v2, ADR-0022; SPEC 05 §2a — drawn after the tree, GC-16 step 2b, so
  the oldest-first reclaim order holds). Reuse is gated on the oldest live
  reader (SPEC 05; the oldest reader comes from the M1.8 lock-free reader
  table, ADR-0006 — the interim mutexed registry of SPEC 04 TXN-21 / ADR-0005
  OQ1 is retired), so only pages freed at-or-before the oldest live reader's
  snapshot are reusable. If nothing is reusable, bump `next_pgno`
  (`= last_pg + 1`), growing the file, and
  fail with `MapFull` if it would exceed `map_size / psize` (SPEC 02 §8).
- **Overflow run of N pages** needs `N` *contiguous* free pages. Try the GC DB,
  then the annex pool, for a contiguous run of length `≥ N` (SPEC 05; the loose
  list serves runs only inside `freelist_save`, GC-12 note); else allocate `N`
  fresh contiguous pages at end-of-file.
  `N = ceil((HEADER_SIZE + dsize) / psize)` (SPEC 02 §5).
- **Free**: a page removed from the tree (COW-obsoleted, split donor emptied,
  merged-away, or an overflow run of a replaced/deleted BIGDATA value) is
  recorded in the txn's freed-page list and persisted at commit **into the
  committing meta's free-list annex** when it fits (`fl_count`/`fl_ids`,
  SPEC 02 §3), with the GC DB — keyed by the txn's id — as the spill/cold path
  (format v2, ADR-0022; SPEC 05 §2a GC-29..33; SPEC 02 §7). A whole overflow
  run frees all `N` of its pgnos.
- The freed page is **not** reusable within the same txn by default (a reader on
  the pre-txn root may still reach it); the loose-page fast path (SPEC 05) is the
  narrow exception for pages allocated *and* freed inside the current txn.

---

## §9 — Root grow / shrink

- **Grow** (empty → 1 leaf): first insert into an empty tree allocates a leaf,
  sets `DBRecord.root = leaf.pgno`, `depth = 1`.
- **Grow** (root split): when the root page splits (§6.5), allocate a new branch
  page with two children (old root's two halves), set it as `root`, `depth += 1`.
  The tree only gets taller here.
- **Shrink** (root collapse): after a delete-driven rebalance, if the root is a
  **branch with a single child**, replace the root with that child and
  `depth -= 1` (free the old root, §8). If the root is a **leaf that became
  empty**, set `root = PGNO_INVALID`, `depth = 0` (free the leaf).

---

## §10 — Delete with rebalance / merge / borrow

After `del_current` removes an entry, if the leaf is a non-root page below the
fill threshold it is rebalanced. Thresholds (ADR-0002 §D6; match LMDB for Phase
1 parity, SPEC 02 §1):

- **Leaf**: `min_keys = 1`, must stay `≥ FILL_THRESHOLD` (25.0 %, 250 permille)
  of page-body fill.
- **Branch**: `min_keys = 2` (a branch must always have ≥ 2 children), fill
  threshold effectively `> 0` (any underful branch with < 2 keys triggers).
- A page at/above threshold **and** with `≥ min_keys` needs no rebalance.

```
rebalance(page P at cursor):
    if P is the root: handle root shrink (§9) and return
    choose a sibling:
        if P is the leftmost child of its parent: sibling = right neighbor (fromleft=false)
        else: sibling = left neighbor (fromleft=true)
    if P is an EMPTY leaf (0 keys) AND this is delete_range's walk:
        MERGE (below) — never borrow into it
    if sibling is above threshold AND has > min_keys:
        BORROW one entry from the sibling across the parent separator (node_move)
        update the parent separator key accordingly
    else:
        MERGE P and the sibling into one page (page_merge):
            move all entries of the right page into the left page (in order)
            drop the parent's separator node that pointed at the right page
            free the now-empty right page (§8)
        then rebalance the PARENT branch (the merge removed a parent entry,
        which may push the parent below its own threshold) — recurse up,
        possibly collapsing the root (§9).
```

- **Borrow** (a.k.a. rotate / `node_move`): moves the boundary entry from the
  fuller sibling into `P` and rewrites the parent separator so ordering holds.
  Preferred when it avoids a merge (keeps height stable).
- **Empty page, walk mode** (2026-09-27): inside `delete_range`'s leaf walk
  (only), a leaf left with **zero** entries always takes the merge arm,
  whatever the sibling's fill — the combination trivially fits. The outcome
  mirrors LMDB's `mdb_rebalance`, which *unlinks* an empty page from its
  parent rather than feeding it: merging nothing-plus-sibling through the
  left-absorbs-right rule leaves exactly that tree (one surviving page of the
  pair under the parent). Without it, borrowing into an emptied leaf would
  trickle a still-covered right sibling across, one separator rewrite per
  entry. Point/cursor deletes keep the neighbor policy above unconditionally:
  they can only reach an empty page from a 1-entry-above-threshold leaf (a
  rare wide-entry corner), and their steady-state churn shape is pinned by
  the reclamation flatness tests.
- **Merge** direction: LMDB always merges the *right* page into the *left* one
  (when the underful page is the right sibling it merges itself into the left;
  when it is the left it merges the right into itself). ZeroDB follows the same
  left-absorbs-right rule so cursor fix-up (§5.4) is deterministic.
- Merges can cascade: merging leaves removes a branch separator, which may make
  the branch underful, recursing to the root. A root branch left with one child
  collapses (§9), reducing depth.

### §10.1 — Rebalance rules (ADR-0028, 2026-10-18)

Numbered so code and tests can cite them. The algorithm above is unchanged;
these rules fix how entries move, matching LMDB's technique (observed in the
fork's rebalance, node-move, page-merge and key-update steps; ADR-0028).

- **REB-1** — Trigger and pairing are as written above and as in LMDB: a
  non-root leaf rebalances below 25.0 % fill or below 1 entry, a non-root
  branch below 2 children; child 0 pairs with its right sibling, any other
  child with its left; the sibling gives up one entry when it is at or above
  the threshold and holds more than the minimum, otherwise the right page of
  the pair merges into the left.
- **REB-2** — A leaf borrow moves exactly one entry, and moves its **encoded
  cell verbatim**: node header (flags, key size, data size), key, inline value
  bytes or overflow head pgno, and pad byte are copied unchanged into the
  underfull page, then the cell is removed from the sibling. An overflow run
  is neither copied nor freed by a move. A branch borrow moves one child; the
  moved node takes the parent separator as its key (from the right), or the
  underfull page's node 0 is re-keyed with it (from the left).
- **REB-3** — A parent separator is rewritten **in place** when the new key's
  padded cell growth fits the parent's free space (same padded size: only key
  bytes and key size change; otherwise the heap below the cell slides by the
  difference). When it does not fit, the separator node is removed and the
  new one inserted through the splitting branch insert (§6.5). Both need
  `new_cell_len − old_cell_len ≤ free`, so the in-place rewrite succeeds in
  exactly the cases a remove + insert would not split.
- **REB-4** — A merge appends the right page's entries to the left page in
  order: leaf cells verbatim (as REB-2); branch cells with the right page's
  node 0 re-keyed by the parent separator being dropped.
- **REB-5** — The order of cells inside a page's heap is not part of any
  contract. What is: each page's ordered entries, its free-space count, and
  its pgno. REB-3 leaves a rewritten separator where it was in the heap,
  where a remove + insert would have moved it to the top.

Separator values differ from LMDB's in one place, deliberately: when LMDB
moves or merges a branch node it re-derives the node's key as the lowest key
of the moved subtree (one extra descent); ZeroDB reuses the parent separator.
Both are valid lower bounds (INV-6) and route every search identically; only
the stored separator bytes, and so branch fill under variable-length keys,
can differ. Not observable through the API (ADR-0028).

---

## §11 — Tree invariants (enforced by `check`, M1.12)

Numbered so tests and the check tool can cite them (`INV-n`). "Reachable" = on
some DB tree walked from a meta root. Applies to the live meta's snapshot.

- **INV-1** — Live meta validity: chosen meta has `magic == MAGIC`,
  `format_version == FORMAT_VERSION`, and `page_size` a power of two in
  `[4096,65536]` (SPEC 02 §3.2).
- **INV-2** — Meta CRC: the live meta's `meta_crc` matches CRC32C over `[0,168)`;
  header `txnid` == body `txnid`; on a torn slot the older intact slot is used
  (SPEC 02 §3.3).
- **INV-3** — Page-size uniformity: every page is exactly `psize` bytes; the file
  length is a whole multiple of `psize`, except for a partial page past the
  high-water `(last_pg + 1) × psize`. A positioned write that extended the file
  and failed part-way (a short write on a full device, SPEC 06 REC-23) leaves
  such a tail; no snapshot references it, and a later write of that page
  completes it.
- **INV-4** — Self pgno (**written pages only**): every page that is *reachable*
  through a DB tree (a leaf/branch/overflow-head of the main, named, or GC trees)
  has a header `pgno` equal to its file index (`file_offset / psize`). A page that
  is **free** (listed in the GC free set, SPEC 05) is **exempt**: a page that was
  allocated (bumping `next_pgno`) and then freed within a txn without ever being
  written — a mid-file "hole" — may be entirely zero on disk and carries no valid
  header. Only written pages self-identify. (Overflow *interior* pages are also
  exempt: they are raw payload, SPEC 02 §5.)
- **INV-5** — Intra-page key order: within any leaf/branch page the node-pointer
  array is strictly ascending by key (the tree's ordering, §2.0 — the file-level
  `check` tool evaluates this in memcmp, so a custom-comparator DB reports
  INV-5/INV-6 by design); no duplicate keys within a page
  (Phase 1 has no DUPSORT).
- **INV-6** — Separator bounds: for every branch, child `i`'s subtree keys all
  lie in `[sep(i), sep(i+1))` (with `sep(0) = −∞`, `sep(last+1) = +∞`); node 0's
  separator is empty. For `i ≥ 1`, `sep(i) ≤` the minimum key of child `i`
  (**not** necessarily equality): a delete that removes the former minimum key of
  child `i` does **not** rewrite the parent separator, so `sep(i)` may be strictly
  *less* than child `i`'s current minimum. This is LMDB parity — separators are
  only guaranteed to be valid *lower bounds* that route search correctly, not to
  equal the child minimum. The routing/ordering guarantee (every key of child `i`
  is `≥ sep(i)` and `< sep(i+1)`) is what the check tool enforces; equality holds
  only for freshly built/split branches.
- **INV-7** — Uniform depth: all leaves are at depth `DBRecord.depth`; the tree
  is height-balanced.
- **INV-8** — Minimum occupancy (the algorithms' guarantee, **not** a fill-ratio
  invariant): every non-root page has `≥ min_keys` (leaf 1, branch 2). The 25.0 %
  `FILL_THRESHOLD` is a **delete-time rebalance *trigger*** (§10), **not** a
  steady-state property of committed pages. A `put` that replaces a value with a
  shorter one (§6.1), or a delete that borrows/merges and lands a page just above
  `min_keys`, may legally leave a committed page **below** 25 % full — matching
  LMDB, which likewise does not re-pack pages after value-shrinking puts. The
  check tool therefore asserts only `≥ min_keys` on non-root pages (and the bounds
  of INV-9), **not** `≥ FILL_THRESHOLD`. The root is exempt from `min_keys`. The
  threshold governs *when delete rebalances*, and is verified indirectly by the
  file-size tolerance band, not as a per-page assertion.
  **Decode-level floor (added 2026-09-09, security review H2):** independent of
  the invariant, the *decoder* rejects a branch page with **zero** children
  (`PageError::EmptyBranch`, SPEC 02 §4.1) — even a root branch — because
  every descent dereferences child 0 unconditionally. A one-child branch
  (legal only mid-collapse in a writer's dirty frames, and as the pre-shrink
  root) still decodes; the checker flags it off-root via this INV-8.
  **Depth ceiling:** any traversal driven by an on-disk `depth` (the cursor's
  `CURSOR_STACK`, the write path's `search_path`/`rightmost_path`, the check
  tool's recursive walk) bounds it at 32 — with the minimum branch fanout of
  2, depth 32 already addresses 2^31 leaves, so a deeper `depth` is corrupt
  and fails typed (`MdbError::Invalid` / a checker violation), never by stack
  overflow.
- **INV-9** — Bounds consistency: `HEADER_SIZE`-body offsets satisfy
  `0 ≤ lower ≤ upper ≤ psize − HEADER_SIZE`; `num_keys = lower/2`; cells do not
  overlap the pointer array or each other; every pointer targets a cell fully
  inside `[upper, bodysize)`.
- **INV-10** — Reachability XOR freeness: every page in `[2, last_pg]` is either
  reachable exactly once through some DB tree (main, its named sub-DBs, or the
  GC DB), or listed exactly once in the GC DB's free set — never both, never
  neither (SPEC 02 §7/§8).
- Under ADR-0055, the packed case of INV-11 uses the leaf length and
  address as its sole descriptor (SPEC 02 §5). Bounds, contiguous allocation,
  unique ownership and accounting still apply. INV-20 only checks pages
  carrying stamps. Packed data cannot independently detect a bad head type,
  transaction stamp or page count.
- **INV-11** — Overflow integrity: every `F_BIGDATA` leaf node points to a
  `P_OVERFLOW` head with `ovf_pages == ceil((HEADER_SIZE + dsize)/psize)`; the
  run's `ovf_pages` pages are contiguous, reachable only through that one node
  (no sharing), and none is independently in any tree or free set.
- **INV-12** — Key size: every stored key has length `1..=511`; no empty keys.
- **INV-13** — Value size: every `dsize ≤ MAX_DATA_SIZE` (`0xFFFF_FFFF`).
- **INV-14** — GC well-formedness: GC entries are `(16-byte (txnid, seq) key →
  page-id-list value)` (format v3, SPEC 05 GC-1/GC-5); every listed page number is in `[2, last_pg]`; no page
  appears in two GC entries (subsumed by INV-10 but checked directly).
- **INV-15** — Catalog consistency: each named-DB catalog entry (main DB,
  `F_SUBDATA`) holds a 48-byte DBRecord with a valid `root` (`PGNO_INVALID` or a
  reachable branch/leaf) and a `depth` consistent with its tree.
- **INV-16** — Single parent: no page is referenced as a child by two different
  branch nodes (no aliasing in the reachable graph).
- **INV-17** — High-water: `last_pg ≥` every reachable/free pgno; the file is at
  least `(last_pg + 1) * psize` bytes. Trailing never-written pages do **not**
  inflate `last_pg`: at commit, loose pages that sit at the very end of the file
  and were never written are dropped from the high-water so `next_pgno` shrinks
  back (SPEC 05 GC-10 extend-then-loose rule) — the file does not grow by holes at
  its tail. Mid-file holes (free, never-written pages below `last_pg`) are
  permitted and are covered by INV-4's free-page exemption.
- **INV-18** — Stat accuracy: each `DBRecord`'s `entries`, `leaf_pages`,
  `branch_pages`, `overflow_pages`, and `depth` equal the values obtained by
  walking the tree.
- **INV-19** — Root shape: if `depth == 0` then `root == PGNO_INVALID`
  (empty); if `depth == 1` the root is a leaf; if `depth ≥ 2` the root is a
  branch with `≥ 2` children.
- **INV-20** — txnid monotonicity: every page's writer-stamp `txnid ≤` the live
  meta's `txnid`; no page claims a future txn.
- **INV-21** — Reserved fields zero: in Phase 1, `reserved*` header fields,
  `checksum` (data-page, §2), `leaf2_ksize`, DBRecord `flags`/`leaf2_ksize`, and
  the `P_LEAF2`/`P_SUBP`/`F_SUBDATA`(non-catalog)/`F_DUPDATA` bits are all zero/
  unset (a page setting a Phase-2.8 hook is not a valid Phase-1 page).

---

## §12 — DUPSORT trees (PARKED — milestone 2.8, D-004 APPROVED)

No consumer uses duplicates (SPEC 00 §B.1; D-004 APPROVED — DUPSORT/DUPFIXED
remain **unsupported**). Milestone 2.8 (ADR-0011, approved) was **parked
2026-07-20**: stage 2.8a was implemented and reviewed but never merged or
pushed — local work only, preserved outside the repository along with the
resume preconditions. The design below is kept, not deleted; other documents
(SPEC 02 §10, ADR-0011, divergence D-004) reference it. If revived, 2.8 would
add, against the format hooks reserved in SPEC 02 §10:

- **Sub-page** encoding for small duplicate sets: the dup values live in an
  embedded `P_SUBP` mini-page inside the leaf value area; cursor dup-ops
  (`FIRST_DUP`/`NEXT_DUP`/`GET_BOTH`/…) walk it.
- **Sub-tree** promotion for large dup sets: the leaf value becomes an
  `F_SUBDATA|F_DUPDATA` DBRecord rooting a secondary B+tree of the duplicate
  values; the same §2–§10 algorithms recurse one level down.
- **DUPFIXED** (`P_LEAF2`): packed fixed-size dup keys, enabling
  `GET_MULTIPLE`/`MULTIPLE` bulk ops.
- Dup-aware cursor ops and `APPEND_DUP` (SPEC 01 Table 3/5 dup rows).

The engine MUST NOT emit any of these structures; INV-21 rejects them. The
differential-fuzz budget for this area (≥ 2 h clean) is deferred with the
parked 2.8.

### §12.1 — 2.8a pinned fork observations (2026-07-20; ADR-0011 Q5 first act)

Observed against the oracle (heed =0.22.1 / lmdb-master-sys 0.2.6, fork
`mdb.master.nested-rtxns`, macOS aarch64) by
`crates/zerodb-oracle/tests/lmdb_observations/dup_pin_semantics.rs` and `dup_pin_ffi.rs` —
**before any zerodb dup code exists**. These tables are the normative record
a revived 2.8 implementation must match; the tests are the executable form and
remain committed and green (the park kept exactly this pinning work,
2026-07-20). Items marked ⚠ contradict previously written spec/ADR text — the
observation is the truth about the fork; whether zerodb replicates or diverges
is an open decision **for whoever resumes the parked 2.8** (the 2.8a
stop-report led to the 2026-07-20 park).

**O1 — dup value size bound.** In a DUPSORT DB the value is bounded exactly
like a key: len 0..=511 → `Ok` (empty dup values are legal), len ≥ 512 →
`BadValSize`. Key 511 + value 511 together → `Ok`. Non-dup DBs accept the same
lengths (inline/overflow). Confirms ADR-0011 Decision 1 (dup values are
sub-tree keys; no `F_BIGDATA` inside dup structures).

**O2 — `Database::stat` folding and growth.** `entries` counts **pairs**
(so does `len`). `depth`/`branch_pages`/`leaf_pages`/`overflow_pages` cover
the **main tree only**: growing one key's dup set from 3 pairs to 403 pairs
(~40 KiB, well past sub-page capacity → promoted sub-tree) leaves
`depth=1 branch=0 leaf=1` unchanged. Deleting back down restores nothing to
observe (counters never moved). A key reduced to a single dup reads back
normally. Consequence for zerodb: the parent `DBRecord`'s page counters and
`depth` must **not** fold dup sub-tree pages; `entries` is Σ pairs.

**O3 — GET_BOTH / GET_BOTH_RANGE** (FFI; dup set `k1 → [d1,d3,d5]`,
`k2 → [e1]`):

| Probe | Observed |
|---|---|
| GET_BOTH exact (k1,d3) | `OK key=k1 data=d3` |
| GET_BOTH absent dup (below/between/above) | `NOTFOUND` |
| GET_BOTH missing key | `NOTFOUND` |
| GET_BOTH empty data | `BAD_VALSIZE` (dup data validated like a key on the read path — asymmetric with put, which accepts empty) |
| GET_BOTH_RANGE (k1,d2) | `OK key=k1 data=d3` (first dup ≥ given) |
| GET_BOTH_RANGE exact (k1,d5) | `OK key=k1 data=d5` |
| GET_BOTH_RANGE empty data | `BAD_VALSIZE` |
| GET_BOTH_RANGE (k1,d9) past last dup | `NOTFOUND`; afterwards `GET_CURRENT` → `NOTFOUND` (position invalidated) but `NEXT` → `OK k2/e1` (the main position survives at k1, stepping on) |
| GET_BOTH_RANGE missing key | `NOTFOUND` (no ≥-key fallback: the KEY match is exact) |

**O4 — dup cursor-op taxonomy** (FFI): on a **non-dup** DB:
`FIRST_DUP`/`LAST_DUP`/`GET_BOTH`/`GET_BOTH_RANGE` → `MDB_INCOMPATIBLE`
(⚠ Table 5 / ADR-0011 guessed `EINVAL`); `NEXT_DUP`/`PREV_DUP` **degenerate to
plain `NEXT`/`PREV`** (they cross keys!); `NEXT_NODUP`/`PREV_NODUP` behave as
`NEXT`/`PREV` (Table 5 already said so). On a **dup** DB with an unpositioned
cursor: `FIRST_DUP` → `EINVAL`, `NEXT_DUP` → first entry (inherits
NEXT-from-scratch = FIRST), `PREV_DUP` → `NOTFOUND`. Positioned:
`NEXT_DUP` at the last dup of a key → `NOTFOUND` (never crosses keys);
`NEXT` at the last dup → next key's first dup; `NEXT_NODUP` → next key's
**first** dup; `PREV_NODUP` from key b → previous key's **last** dup.

**O5 — put-flag semantics on a dup DB.** Plain put of an exactly-existing
pair → `Ok`, `entries` unchanged (idempotent no-op). `NODUPDATA`: new pair
`Ok`; exact pair → `KeyExist`, and (FFI) the out-data still points at the
caller's bytes (no §S2-style rewrite — trivially, the existing item equals the
input). `NOOVERWRITE` on an existing key with a NEW value → `KeyExist`, and
(FFI) out-data is rewritten to the **first dup** of the key (the §S2 contract,
dup flavor). `delete(key)` (no value) removes **all** dups (`entries` -= dup
count). `delete_one_duplicate(k,v)`: exact pair → `true`, absent pair →
`false`. RESERVE (`put_reserved`): ⚠ lmdb.h says "must not be specified with
DUPSORT" (SPEC 01 Table 3 repeated it) but the fork **accepts** it and stores
the reserved bytes as an ordinary dup value.

**O6 — APPENDDUP / APPEND.** `APPENDDUP` compares only against the current
**last dup of that key** under the dup ordering: first dup of any key → `Ok`
(the key need **not** be the DB's last key — an earlier key's dup set can be
appended to); `new > last` → `Ok`; `new ≤ last` (equal included) → `KeyExist`.
`APPEND` on a dup DB: `key > last key` → `Ok`; **equal key → `KeyExist`
regardless of the dup value and regardless of `APPENDDUP` also being set**
(the fork refuses equal keys under APPEND even for dup insertion;
`APPEND|APPENDDUP` only helps for fresh keys).

**O7 — dup-only put flags on a NON-dup DB are silently IGNORED.** ⚠
`NODUPDATA` and `APPENDDUP` on a non-dup DB behave as a plain overwrite put:
no error, no KeyExist, no order check (out-of-order APPENDDUP keys accepted,
values silently overwritten). `mdb_del` with a data argument on a non-dup DB
ignores the data bytes and deletes the key (lmdb.h documents this one). heed's
`get_duplicates` on a non-dup DB returns an iterator whose first step
(`FIRST_DUP`) yields `Err(Incompatible)`; on a missing key it returns `None`
(the `MDB_SET` fails first).

**O8 — persisted-flag handling at open.** ⚠⚠ **The fork's `mdb_dbi_open`
performs NO persistent-flags mismatch check** (read directly in the vendored
`mdb.c`: on an existing named DB the persisted `MDB_db` — including
`md_flags` — is copied into the slot and the caller's flag bits are silently
**ignored**). Observed: a DUPSORT DB opened with no flags behaves DUPSORT; a
plain DB opened with `DUP_SORT` requested behaves plain (double-put keeps 1
entry); extra flags on reopen → `Ok`; **no `MDB_INCOMPATIBLE` on any
mismatch, same-process or across env reopen**. This **falsifies SPEC 01 §S8
item 8** and the ADR-0011 assumption "mismatch → Incompatible". Persistence
itself is real: flags live in the on-disk record and survive reopen (O9).
Unknown flag bits (outside `VALID_FLAGS`) → `EINVAL`; `REVERSEDUP` or
`DUPFIXED` **without** `DUPSORT` are accepted at open (no combination check).

**O9 — main-DB DUPSORT (§S8 items 3/4).** `create_database(None)` with
`DUP_SORT` → `Ok`; the unnamed root becomes a working dup DB; its flags are
OR'd into the main record, **persisted**, and survive env reopen (a later
flag-less unnamed open behaves DUPSORT). While the main DB carries
`DUPSORT`: named `create` → `Incompatible`, named `open` → `NotFound`
(`None`) — exactly §S8 item 4, confirmed live.

**O10 — DUPFIXED size discipline.** ⚠ The fork does **not** enforce item-size
uniformity: after two 4-byte items, a 5-byte and a 3-byte put both return
`Ok` and the stored dup set becomes garbage (4 items, wrong bytes — silent
corruption; neither a clean `BadValSize` nor an un-fixing of the page). The
per-key first item fixes the accepted size *per DB record*... observably the
corruption is immediate. A different key may still start at another size
(2-byte item on a fresh key → `Ok`, reads back clean). 2.8c must adjudicate
replicate-vs-diverge before any DUPFIXED code.

**O11 — built-in orderings.** `INTEGERDUP`/`INTEGERKEY` on same-size items:
numeric order for native-endian 4-byte and 8-byte values (`mdb_cmp_cint`
family). Mixed sizes are accepted and, on little-endian, an 8-byte 7 sorts
numerically among 4-byte items (`[1,2,7,300,70000]`) — formally undefined per
lmdb.h, pinned as observed on LE (all target platforms are LE).
`REVERSEDUP`/`REVERSEKEY`: bytes compared from the **end** toward the front
(`c < ax < by < az`).

**O12 — iteration shape.** Full iteration of a dup DB yields one entry per
**pair**, the key repeated, dups in dup order (`[a=1,a=5,a=9,b=2]`);
`rev_iter` is the exact reverse; `first`/`last` return (first key, first dup)
/ (last key, last dup); `get` returns the **first** dup of the key.
