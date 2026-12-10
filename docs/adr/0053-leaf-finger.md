# ADR-0053: The sequential-writes finger serves any leaf, not only the rightmost one

- Status: Accepted (2026-12-10), implemented (#202, back-off #203); the put ladder on a quiet machine shows no regression (Measured, 2026-12-10)
- Milestone: Phase 3 (performance)
- Date: 2026-12-09
- Extends: ADR-0015 (sequential-writes option), SPEC 03 §6.6

## Context

ADR-0015 added a writer-private finger that remembers the root-to-rightmost-leaf
path of a tree and lets a put skip the descent when its key sorts after the
last key of that leaf. It serves loads into an empty or growing tree.

Meilisearch can send every word and facet database its keys in ascending
order. On an empty index the rightmost finger then takes almost every put. On
an update of a populated index it takes almost none: the keys land inside the
tree, between existing keys, and most of them replace an existing value. A
profile of such an update (a replay of the puts of one indexing batch into a
populated index) shows most of the put time in `search_path_into` and its key
compares, although the keys are sorted.

Consecutive puts of a sorted stream into a populated tree land in the same
leaf until they pass its last key. The path to that leaf is the same for all
of them.

## Options

- **A — Keep the rightmost finger only.** Updates keep paying one full descent
  per put.
- **B — A finger on the leaf of the last put, at any position.** The finger
  keeps the path of the last put that went through the descent, wherever its
  leaf is. A put whose key falls inside the key range of that leaf searches the
  leaf only. Inserts and replaces both take it.
- **C — B plus moving the finger to the next leaf on a miss.** When a key
  passes the leaf's upper bound, step to the right sibling through the parent
  instead of descending from the root. More code (sibling walk across branch
  levels, COW of the new leaf) for a miss that already costs one descent per
  leaf.
- **D — B behind a separate option** next to `sequential_writes`.

## Decision

**Option B, under the existing `sequential_writes` setting.** The setting
already means "this tree is written in key order"; B extends what the finger
does for such trees and changes nothing for trees with the setting off.

1. **What is cached.** Per tree, at most one finger: the full root-to-leaf path
   `(pgno, ki)` of the last put that went through the descent and did not
   split, whether it inserted or replaced, at any position. Branch `ki`s name the child the
   path takes; the leaf `ki` is not trusted.
2. **Hit rule.** A put takes the fast path iff:
   1. every frame on the path is dirty in this txn (checked at use time);
   2. the path re-verifies against the live tree: `path[0] == rec.root`,
      `len == rec.depth`, every branch frame decodes as a branch with
      `ki < num_keys` and `child(ki)` naming the next frame, and the last frame
      decodes as a non-empty leaf;
   3. the key lies in the range of the path at every branch level:
      `sep(ki) <= key` when `ki > 0`, and `key < sep(ki + 1)` when
      `ki + 1 < num_keys`. A key between the leaf's first and last keys is
      inside that range already (a valid tree stores a leaf's keys inside its
      range, SPEC 03 §11), so the separators are not compared for it. A key
      that sorts after the leaf's last key on the right spine needs no compare
      either (the ADR-0015 case).

   With `APPEND`, the ADR-0015 rule applies unchanged: the right spine and a
   key strictly greater than the last key.
3. **On a hit** the leaf alone is searched, and the put does what the descent
   would have done: an insert at the returned slot (§6.2, splits included), a
   §6.1 replace, or `KeyExist` for `NO_OVERWRITE` on a present key (no
   mutation, the finger kept).
4. **Establishment** after every put through the descent that did not split,
   whether it inserted or replaced. **Invalidation** as in §6.6 F3: any miss, any put that
   split, every delete on the tree, and any freed page the finger names.
5. **Debug cross-check** (§6.6 F4) on every hit: a fresh descent must give the
   same path, the same slot and the same presence of the key.
6. **No format change, no `unsafe`, no change to put semantics.** The logical
   content is identical with the setting on or off, and with this finger or the
   rightmost one. The file is byte-identical only when the txn does not spill:
   `spill` keeps the pages a finger names out of its victims, so a finger at
   another position spills other pages. ADR-0015's rightmost finger already
   has this property. Seen on the update replay: same dump, same page counts,
   `check` clean, 119 of 521 361 pages with a different cell layout. The spill
   is the likely cause, not yet confirmed.

## Consequences

- SPEC 03 §6.6 is rewritten from "rightmost-leaf finger" to "leaf finger": F1
  gains the range rule, F2 drops the end-of-tree condition and includes
  replaces.
- A random-key tree with the setting on pays a finger establishment after
  every put and a miss on almost every put. The setting stays opt-in, and
  ADR-0015 already advises leaving random-key trees off.
- Tests: the existing finger model and proptest suites, plus a test of sorted
  inserts and replaces through the middle of a multi-level tree, interleaved
  with random puts, `NO_OVERWRITE` puts and deletes, against a model.
- Bench: a new rung `put/over/sorted_insert` (ascending inserts between the
  keys of a populated tree). `put/over/same_size` and `put/over/grow` already
  time sorted replaces into a populated tree.

## Measured

`ZERODB_BENCH_SEQUENTIAL_WRITES=1 ROUNDS=3 just bench-ab '^put/'`, 2026-12-09,
MacBook (Apple silicon, 12 cores) with other work running. Before is `462d66f`,
after is this change. The script judged the run invalid as a whole: LMDB itself
drifted by more than 3% between rounds on 11 of the 19 rungs, so only the rungs
it marks flat or faster are usable.

| rung | LMDB | ZeroDB before | ZeroDB after | after ÷ before | verdict |
|---|---:|---:|---:|---:|---|
| `put/over/sorted_insert` | 1.921 ms | 2.811 ms | 2.101 ms | 0.755 (±0.077) | faster |
| `put/order/append` | 2.825 ms | 4.788 ms | 4.672 ms | 0.967 (±0.115) | flat |
| `put/order/seq` | 6.899 ms | 5.256 ms | 5.023 ms | 0.956 (±0.394) | flat |
| `put/over/grow` | 3.910 ms | 4.243 ms | 3.750 ms | 0.881 (±0.885) | flat |
| `put/cursor/rewrite` | 605.965 µs | 2.808 ms | 2.501 ms | 0.877 (±0.560) | flat |
| `put/val/v256` | 1.133 ms | 1.444 ms | 1.806 ms | 1.222 (±0.229) | flat |
| `put/val/v4k` | 45.261 ms | 23.282 ms | 33.078 ms | 0.999 (±0.819) | flat |
| `put/val/v8` | 862.219 µs | 1.789 ms | 1.422 ms | 0.795 (±1.445) | flat |

- `put/over/same_size` (sorted overwrites of existing keys) measured 0.684
  (±0.062), but with LMDB drift, so it is not counted.
- `put/val/v256` moved by 1.22 within its noise band; it does not touch the
  new path (an append into an empty tree), but it needs a rerun on a quiet
  machine to keep the finger.
- End to end, through a local `[patch]` in LIRA (TREC-COVID, 171,331
  documents, the update half: the even lines added to an index of the odd
  lines), the time the indexing threads wait on the writer fell from
  1.81–1.82 s to 1.13–1.21 s and the batch from 8.67–8.93 s to 7.38–7.80 s,
  three alternated runs. The import into an empty index did not change. Peak
  memory footprint rose by about 30 MB (2,794–2,800 MB to 2,825–2,831 MB);
  the cause is not known.
- The condition of the acceptance: the full write ladder on a quiet machine,
  with enough rounds for LMDB to stay inside its 3% band. Recorded below.

### Quiet-machine ladder, 2026-12-10

`ZERODB_BENCH_SEQUENTIAL_WRITES=1 BASE=462d66f ROUNDS=5 just bench-ab '^put/'`,
same MacBook with less load. Before is `462d66f`.

The first run, on the prototype as merged in #202 (`7b41aef`), found a
regression that the drift had hidden before: `put/order/rand` measured 1.207
(±0.256) with LMDB drifting 4.8%, and alone with 7 rounds 1.164 (±0.155),
LMDB drift 0.981, judged slower. With puts in no order the finger missed on
every put and was set again after every descent. The back-off of SPEC 03 §6.6
F2 (`827c0fa`) fixes it; rerun alone with 7 rounds, `put/order/rand` measured
0.975 (±0.148), LMDB drift 0.999, flat.

The full ladder with the back-off (`827c0fa`): improved 3, regressed 0,
flat 9, unreliable 7 (LMDB drift above 3%).

| rung | LMDB | ZeroDB before | ZeroDB after | after ÷ before | LMDB drift | verdict |
|---|---:|---:|---:|---:|---:|---|
| `put/cursor/rewrite` | 609.837 µs | 2.840 ms | 2.485 ms | 0.875 (±0.057) | 0.984 | faster |
| `put/cursor/rewrite_reserved` | 681.393 µs | 3.154 ms | 2.634 ms | 0.848 (±0.089) | 0.982 | faster |
| `put/over/grow` | 3.788 ms | 4.148 ms | 3.702 ms | 0.890 (±0.042) | 0.989 | faster |
| `put/over/sorted_insert` | 1.907 ms | 2.652 ms | 2.102 ms | 0.795 (±0.073) | 0.959 | drift |
| `put/over/same_size` | 1.534 ms | 1.678 ms | 1.296 ms | 0.788 (±0.114) | 0.968 | drift |
| `put/order/seq` | 6.972 ms | 4.728 ms | 4.830 ms | 0.993 (±0.120) | 0.971 | flat |
| `put/order/append` | 2.796 ms | 4.686 ms | 4.717 ms | 0.976 (±2.989) | 1.010 | flat |
| `put/order/rand`, 7 rounds alone | 12.750 ms | 12.796 ms | 12.419 ms | 0.975 (±0.148) | 0.999 | flat |
| `put/api/plain` | 6.920 ms | 4.639 ms | 4.753 ms | 1.045 (±0.051) | 0.995 | flat |
| `put/api/reserved` | 7.102 ms | 5.402 ms | 5.373 ms | 0.988 (±0.102) | 0.981 | flat |
| `put/val/v256` | 1.100 ms | 1.433 ms | 1.654 ms | 1.087 (±0.404) | 0.986 | flat |
| `put/val/v2page_abort` | 1.584 ms | 2.974 ms | 3.042 ms | 0.994 (±0.067) | 0.994 | flat |
| `put/val/v4k` | 46.696 ms | 35.038 ms | 33.685 ms | 1.067 (±0.885) | 1.023 | flat |
| `put/val/v8` | 872.380 µs | 1.592 ms | 1.693 ms | 0.880 (±0.801) | 0.996 | flat |
| `put/gc/drain_big` | 23.808 ms | 18.695 ms | 17.753 ms | 1.140 (±1.327) | 0.970 | flat |

- `put/over/sorted_insert` and `put/over/same_size` drifted in this run, but
  the run on `7b41aef` judged them faster with LMDB inside its band: 0.802
  (±0.111) and 0.786 (±0.039).
- `put/val/v256`, the open point of the first measurement, is flat.
- The other unreliable rungs (`put/cursor/rewrite_reserved_ovf`,
  `put/gc/ovf_across`, `put/gc/ovf_miss`, `put/val/v2page`) do not reach the
  finger's code with keys in no order; none was judged slower in either run.
- Not measured: the Graviton server.
