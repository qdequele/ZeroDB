# ADR-0049: A typed layer over the native API (`zerodb-typed`)

- Status: Proposed, awaiting maintainer approval. A spike is in
  `crates/zerodb-typed` on branch `qdequele/zerodb-typed-spike`; nothing is in
  `main`.
- Related issue: none yet. Consumer: LIRA, an experimental fork of
  Meilisearch v1.60.0 that moves from heed to ZeroDB's own API (IRBench
  `docs/lira/05-storage-zerodb-native.md`).
- Date: 2026-12-04

## Context

ZeroDB has two public surfaces today:

- `zerodb` (re-exporting `zerodb-core`): the native API. Keys and values are
  byte slices, reads borrow from the map, every read transaction is `Send`,
  write cursors are safe, and database handles are checked at each use
  (ADR-0024).
- `heed-zerodb`: heed 0.22.1's API, typed with heed's codecs, for consumers
  that swap LMDB through `[patch.crates-io]` (ADR-0003). ADR-0048 proposes a
  heed 0.23 version of it.

A consumer that wants to leave heed, and so follow ZeroDB's API instead of
heed's, has only the untyped native API. Meilisearch-derived code (milli and
its stores hannoy, arroy and cellulite) is written against typed databases:
`Database<KC, DC>` with `BytesEncode`/`BytesDecode` codecs, `remap_*`,
typed range and prefix iterators, and `Encoding`/`Decoding` errors. Rewriting
it against byte slices would touch every storage call; a heed-shaped layer
would make it a dependency rename plus the places where the native API is
deliberately different.

The codec traits do not depend on LMDB. `heed-traits` 0.20.0 has no
dependencies; `heed-types` 0.21.0 depends on `heed-traits`, `byteorder` and
serde crates. heed 0.22.1 and 0.23.0 both use these exact versions.

CONTRIBUTING rule 5 asks for an ADR for a public API shape, and the
dependency allowlist permits `heed-traits`, `heed-types` and `byteorder` in
`heed-zerodb` only (CONTRIBUTING, "No new dependency without an ADR").

This ADR changes no file format, durability rule, GC rule, reader table or
concurrency protocol: the layer calls the native API only.

## Options

### Option A — a new crate `zerodb-typed` over `zerodb` (proposed)

A thin, safe crate in the workspace:

- provides heed's codec traits (`BytesEncode`, `BytesDecode`, `BoxedError`)
  and codecs (`types`), and re-exports `byteorder`, at the same paths as
  heed, so codecs written for heed compile unchanged (decision 5);
- re-exports the native environment and transaction types (`Env`,
  `EnvOpenOptions`, `RoTxn`, `RwTxn`, `NestedRoTxn`, `TxnRead`, …) without
  wrapping them;
- adds `Database<KC, DC>`, a `Copy` handle over `zerodb::Database`, with the
  typed read, iteration and write methods, `remap_*` and
  `lazily_decode_data`;
- adds typed iterators over `RoRange`, with heed's names (`RoIter`,
  `RoRange`, `RoPrefix`, `RoRevIter`, `RoRevRange`, `RoRevPrefix`);
- re-exports `zerodb::Error` as its `Error` (decision 6), with a `Result`
  alias;
- adds a `ReservedSpace` writer for `put_reserved`.

Read methods take any `T: TxnRead`, so a write transaction reads through the
same methods. Database creation and opening are associated functions,
`Database::create(&env, &mut wtxn, name)` and `Database::open(&env, &txn,
name)`, over the native `Env::create_database`/`open_database`: no closure,
no commit token. A handle from an aborted transaction is refused at use, by
ADR-0024's generation check, not by the type system as heed 0.23's
`OnCommit` does.

Pros: one byte-level engine, one typed surface owned by ZeroDB that can grow
(batched reads, prefetch hints, appendable values) without following heed.
A consumer migrates by renaming its dependency
(`heed = { package = "zerodb-typed", … }`) and fixing the deliberate
differences. Cons: a third public surface to document and keep consistent;
the heed-shaped names can suggest heed semantics where they differ, so the
differences must be listed.

### Option B — typed methods inside `zerodb`

The same API in the `zerodb` crate behind a feature. Avoids a crate, but
puts the codec dependencies in the engine's public crate and mixes typed
and untyped `Database` types in one namespace.

### Option C — consumers keep their own typed layer

Each consumer writes the layer. LIRA's stores (hannoy, arroy, cellulite)
cannot depend on milli, so each would need its own copy, or a shared crate
outside ZeroDB. Duplicates Option A without the compatibility tests.

## Decision

Option A, pending approval.

Decisions inside Option A, each open for review:

1. **No lifetime on `Database`.** heed 0.23's `Database<'t, KC, DC>`
   lifetime exists for its commit-token checks; ADR-0024 makes it
   unnecessary. Consumers drop `'static` (mechanical).
2. **No TLS marker.** Native read transactions are always `Send`.
3. **Read methods are generic over `TxnRead`**, instead of a `RwTxn` that
   dereferences to `RoTxn`. A consumer function typed `&RoTxn` that is
   called with a write transaction must become generic. The alternative, a
   wrapper `RwTxn` with `Deref`, would wrap every native transaction type.
4. **Mutable iteration is a lending iterator.** `iter_mut`,
   `rev_iter_mut`, `range_mut`, `rev_range_mut`, `prefix_iter_mut` and
   `rev_prefix_iter_mut` take `&mut RwTxn` and return one type, `RwRange`
   (heed's six names are aliases), over the native `RwCursor`. Its `next` is
   an inherent method whose items borrow the iterator, not the transaction,
   so `del_current`, `put_current`, `put_current_with_options` (flags, other
   value codec) and `put_current_reserved_with_flags` are safe: the borrow
   checker ends an item's borrow before a write. heed marks these writes
   `unsafe` because its items outlive them. The cost: `next` is not
   `Iterator::next`, so a consumer loops with `while let`, not `for`, and
   copies what it keeps across a write. LIRA's loops (milli
   `words_prefix_integer_docids`, the indexer's prefix delete, the vector
   store, facet bulk APPEND, index-scheduler's reverse range, hannoy's
   writer) already have that shape.
   - The end bound is tested by byte order in the layer, after the cursor
     step, because the entry and the database's comparator cannot be
     borrowed together. A bounded write walk on a database with a custom
     comparator is therefore refused with `Io(Unsupported)`; an unbounded
     walk is allowed. Reading the comparator kind needs
     `KeyCmp::is_default`, made public in `zerodb-core` (a read-only
     accessor, no behavior change).
   - When a walk ends on an entry past its bound, the cursor still stands
     on that entry; the iterator records that it stands on no entry of its
     own, so `del_current` returns `false` there instead of deleting it.
     After a put, the iterator stands on the written key.
   - A same-size reserved overwrite through the iterator starts from the
     old bytes, not zeroes (the native `put_reserved` of an existing inline
     value); `ReservedSpace::fill_zeroes` clears what was not written.
5. **The codecs are part of the crate.** `src/codec.rs` and `src/types/`
   are copies of `heed-traits` 0.20.0 (the two codec traits and
   `BoxedError`, without the comparator traits, which the layer does not
   use) and `heed-types` 0.21.0 (without `SerdeRmp`), under heed's MIT
   license (`LICENSE-MIT-codecs`). A consumer then depends on no crate of
   heed's, and its code need not name heed (LIRA's case). The copies differ
   from heed in one place: `SerdeJson` and `SerdeBincode` hold
   `PhantomData<fn() -> T>`, which is `Send` and `Sync`, in place of heed's
   `unsafe impl Send/Sync`, so the crate keeps no `unsafe`. The cost: a
   codec implemented against `heed-traits` is not a codec of this crate
   (nor of `heed-zerodb`, which keeps `heed-traits`), so a consumer moves
   its codec impls to these traits. This supersedes the first version of
   this decision, which re-exported `heed-traits` and `heed-types` pinned to
   `=0.20.0` and `=0.21.0`.
6. **One error type.** `zerodb::Error` gains `Encoding(BoxedError)` and
   `Decoding(BoxedError)`, which the engine never returns, and the typed
   layer re-exports it as its `Error`. The native `Env` and transaction
   methods (`read_txn`, `write_txn`, `commit`, `nested_read_txn`) then
   return the same type as the typed database methods, so a consumer with
   one `From<heed::Error>` conversion uses `?` on both, as with heed. With
   two error types, `?` on `env.read_txn()` in a function returning a
   consumer error needs two conversions and does not compile: the hannoy
   port hit it (`parallel.rs:26`, `reader.rs:650`), and LIRA has about 190
   such calls (96 `read_txn()?`, 50 `write_txn()?`, 42 `commit()?` in milli,
   index-scheduler and meilisearch at `94a613c79`). The change adds two
   variants to a `#[non_exhaustive]` enum; `heed-zerodb` maps them to
   heed's `Encoding`/`Decoding`.

## Consequences

- The allowlist in CONTRIBUTING extends `byteorder` to `zerodb-typed`, and
  adds `serde`, `serde_json` and `bincode` in `zerodb-typed` only, behind the
  `serde-json` and `serde-bincode` features (both default), for the copied
  codecs (decision 5).
- The crate contains no `unsafe`.
- Tests: the spike's integration tests cover typed get/put, codecs, range,
  prefix and reverse iteration, remapping, lazy decoding, `put_reserved`,
  `delete_range`, and reads through a write transaction; and the write
  iterators: delete while iterating on a test of the borrowed key, a whole
  prefix delete that stops at the bound, a reverse range that deletes or
  rewrites with a size change, rewrites under another value codec, APPEND
  and its `KeyExist`, reserved puts, excluded and all-`0xFF` bounds, and
  the custom-comparator refusal. Before approval of
  an implementation beyond the spike: a differential test in
  `zerodb-oracle` comparing typed results with heed on LMDB for the same
  operations, and a compile test of LIRA's codec module.
- `docs/USING.md` gains a section on the typed API and its differences from
  heed: no lifetime, no TLS marker, no `OnCommit`, run-time handle checks,
  zero-filled unwritten `put_reserved` bytes (D-015).
- No SPEC section changes: the layer adds no engine behavior.

## Open questions for human review

1. Option A as a separate crate, or B, in `zerodb`?
2. Keep a phantom lifetime on `Database` to cut consumer edits? The hannoy
   port kept its own `Database<'t, D>` alias with an unused `'t` (a type
   alias may ignore a parameter) and `PhantomData<&'e ()>` on `Reader` and
   `Writer`, so milli's `hannoy::Database<'static, _>` and
   `hannoy::Reader<'a, D>` compile unchanged. A consumer can make that
   choice itself; the layer need not carry the lifetime.
3. Should `RwTxn` dereference to a read view (a wrapper type) instead of
   generic read methods?
4. Lending `next` (safe writes, no `for`) or heed's `Iterator` with
   `unsafe` writes (drop-in loops)? A consumer could have both if the
   layer also implemented `Iterator` for a read-only walk of `RwRange`.
5. Bounded write walks on custom-comparator databases: refuse (now), or
   expose the comparator from `RwCursor` alongside the entry so the layer
   can test bounds in the database's order?
6. Version and publication: does `zerodb-typed` follow `zerodb`'s version
   (0.2.0) and publish with it?
