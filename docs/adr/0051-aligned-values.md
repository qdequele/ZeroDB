# ADR-0051: Aligned value reads, for zero-copy vectors

- Status: Proposed. Option A changes no format; Option B is a format change
  and is not approved.
- Measurement (2026-12-05, aarch64 only):
  [benches/results/2026-12-05-vector-layout-macos.md](../../benches/results/2026-12-05-vector-layout-macos.md).
  On Apple M6 (NEON), offset 5 costs 0.5–1.5 % over offset 0 on seven of
  eight kernel and cache combinations and 5 % on the eighth; offset 4 equals
  offset 0. Within the decision's "noise" branch for aarch64; the x86-64
  (AVX2) run is still owed.
- Related: ADR-0050 (dense fixed-width records), ADR-0002 §D8 and ADR-0045
  (format version), ADR-0017 (spilled dirty pages), ADR-0021 (in-place
  `WRITE_MAP`).
- Date: 2026-12-05

## Context

### Where a value starts today

- **Inline values** (SPEC 02 §4.2) start at `cell + 8 + ksize`. Cells are
  2-byte aligned (§2.2), so an inline value is at best 2-byte aligned, and
  unaligned when `ksize` is odd.
- **Overflow values** (SPEC 02 §5) start at `head × psize + 32`. Pages are
  `psize`-aligned in the file, and the map starts on an OS page boundary, so
  an overflow value read through the map is **32-byte aligned**. No rule
  states this; it follows from `HEADER_SIZE` and would change with ADR-0020's
  24-byte header.
- **Dirty pages** in a write transaction are `Box<[u8]>` frames
  (`zerodb-core::dirty`), whose alignment is whatever the allocator gives a
  byte slice: 1 in principle, usually 16 for large blocks. A write
  transaction reading back a value it wrote does not get the map's alignment.
  Spilled pages (ADR-0017) and in-place `WRITE_MAP` pages (ADR-0021) are read
  through the map and do.

### What the consumer does with it

hannoy prefixes each vector with a 1-byte tag and a distance header (4 bytes
for cosine), so even in an overflow run its `f32`s start at offset 37: aligned
to 1. It copes:

- `UnalignedVector` wraps the bytes without assuming alignment, and its
  scalar path copies each `f32` out with `read_f32`;
- the SIMD kernels use unaligned loads (`_mm256_loadu_ps`, `_mm_loadu_ps`, and
  `vld1q_f32` over `read_unaligned`), hannoy 0.3.0 `src/spaces/`.

So alignment is not needed for correctness, and SIMD does not require it. What
it would buy:

1. **Fewer split loads.** A 32-byte AVX load at offset 5 mod 32 crosses a
   64-byte cache line on every other load; a 16-byte NEON load at offset 5
   crosses one load in four. On recent x86 and Neoverse cores a split load
   costs roughly one extra cycle when the data is in L1, and nothing
   measurable when the search waits on memory, which is the usual case for
   large indexes.
2. **Zero-copy typed views.** A consumer can view the bytes as `&[f32]`
   (`bytemuck::cast_slice`) instead of going through an unaligned wrapper.
   Other consumers, and other vector libraries, want this.

### Prior art

Qdrant's chunked vector storage allocates vectors at fixed offsets in
page-aligned chunks, so every vector of a 4-byte type is naturally aligned,
and it reads `&[f32]` directly. LMDB promises no alignment for values;
`MDB_DUPFIXED` items are packed at their size.

## Options

### Option A — State the alignment the format already gives, and make dirty frames keep it

1. Add a SPEC 02 §5 rule: an overflow value starts `HEADER_SIZE` bytes into
   its head page, so it is aligned to `HEADER_SIZE` (32) bytes in a read
   transaction. State that a header change (ADR-0020) must
   keep that alignment or amend the rule.
2. Allocate dirty frames with a 64-byte-aligned `Layout` instead of
   `vec![0u8; n].into_boxed_slice()`, so a write transaction sees the same
   alignment as the map.
3. Document in `docs/USING.md` that a consumer wanting aligned records puts
   them in overflow-sized values with its own header padded to the alignment.
   That is also the layout ADR-0050 Option B uses.

- **Format:** no change. Files are byte-identical.
- **Cost:** for item 2, the frame type changes from `Box<[u8]>` to an aligned
  buffer type in `zerodb-core::dirty`. That takes `unsafe` allocation code
  (`alloc_zeroed` / `dealloc` with a `Layout`) in a module that today holds
  `unsafe` only for the `WRITE_MAP` path, so it amends the `unsafe` policy.
  An alternative without `unsafe`: allocate `Box<[AlignedBlock]>` with
  `#[repr(align(64))] struct AlignedBlock([u8; 64])` and view it as bytes
  through a safe helper. This ADR prefers the safe form.
- **Inline values stay unaligned.** Vectors of 502 dimensions or fewer at
  4 KiB pages are inline in hannoy's layout today (ADR-0050). They are only
  aligned under ADR-0050's chunking, where they become part of a large
  overflow value.

### Option B — A per-database alignment for inline values

A database created with `value_align(n)`, for `n` in {4, 8, 16, 32}, pads each
leaf cell between key and value so the value starts `n`-aligned relative to
the page. The setting is persisted in `DBRecord.flags`.

- **Format:** an older reader would read the padding as value bytes, so
  `format_version` goes to 4 (ADR-0002 §D8). INV-21 changes for that field.
- **Cost:** up to `n − 2` bytes per entry, and the inline threshold
  (`max_node_size`) and the split and merge size accounting (SPEC 03) take the
  padding into account. Every cell writer and the `check` walker change.
- **No LMDB counterpart:** off by default, outside the oracle.

### Option C — Force overflow storage per database

Every value of the database goes to an overflow run, and gets 32-byte
alignment for free. Rejected: a 96-byte binary-quantized vector would use a
whole page, a 40-fold loss, and this undoes ADR-0050's density goal.

## Decision

Proposed: **Option A**, after one measurement. **Option B is not pursued**
unless that measurement shows inline alignment matters.

The riskiest assumption is that alignment makes any measurable difference to
a hannoy search. Before item 2 of Option A (the only code change), run a
microbenchmark (`vector-align` in `benches/vector-layout`) of kernels that
load like hannoy's dot-product and Euclidean kernels, on
vectors at offset 0 and offset 5 of a page-aligned buffer, at 768 and 1,536
dimensions, on Graviton4 (NEON) and x86-64 (AVX2), with the data in L1 and
out of cache. Record the numbers in `benches/results/`.

- If the gap is within noise: adopt items 1 and 3 (documentation only), and
  skip item 2.
- If it is measurable: adopt all three.

## Consequences

- SPEC 02 §5 gains a numbered rule on overflow value alignment. ADR-0020's
  header change gains a constraint.
- If item 2 lands: a test that every dirty frame and every value returned by
  `get` in a write transaction is 32-byte aligned for overflow values, run
  under miri. The dirty-frame recycling (`spare` frames) keeps the aligned
  type.
- No format-version change. Option B, if ever revisited, needs its own
  approval and the version bump.

## Open questions for human review

1. Should the promise be 32 bytes (what the header gives today) or 64 (a
   cache line, which would need padding if ADR-0020 shrinks the header)?
2. Is the safe `#[repr(align(64))]` block buffer acceptable for dirty frames,
   or is the `unsafe` aligned allocation preferred for its simpler type?
3. Should this be promised in the heed adapter's documentation too, given
   that LMDB makes no such promise and heed users may run on either engine?
