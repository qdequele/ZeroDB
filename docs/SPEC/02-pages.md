# SPEC 02 — On-disk page formats

The source of truth for the encode/decode implementation in
`zerodb-core::page` and for the meta protocol. **This is our own format** (D-002): it is *not* byte-compatible with LMDB
0.9/1.0. Migration between LMDB and ZeroDB is logical (dump/load), never by
sharing a file. Algorithms that consume these layouts live in
[SPEC 03](03-btree.md); the format-defining rationale is
[ADR-0002](../adr/0002-on-disk-format.md).

Reading note: the LMDB fork sources were read to understand *what information a
page must carry and why* (clean-room, CONTRIBUTING.md rule 4). The layouts below are
ZeroDB's own design; where a field mirrors an LMDB idea it is called out, but no
LMDB struct is transliterated.

---

## §0 — Conventions binding the whole document

- **Endianness: little-endian only.** Every multi-byte integer field is stored
  little-endian, on every target platform. There is no big-endian on-disk
  variant. (Consumer *keys* are frequently big-endian — SPEC 00 row 52 — but
  that is codec-level key content, opaque to the engine; it does not change how
  the engine stores its own integer fields.)
- **No `#[repr(C)]` casting of possibly-unaligned data** (CONTRIBUTING.md unsafe
  policy). Every field is defined by an explicit byte **offset** and **width**
  and is read/written with `read_unaligned`-style accessors. The layouts below
  are chosen to keep the load-bearing integers **naturally aligned relative to
  the page start** (u64 fields on 8-byte offsets, u32 on 4-byte, u16 on 2-byte)
  so that, because pages themselves are page-size-aligned in the mmap, the
  common-header reads are in practice aligned; the code must nonetheless never
  *rely* on it and must use unaligned accessors. Cell (node) contents are only
  2-byte aligned and MUST use unaligned reads for their u32/u64 fields.
- **Page size** is a runtime value `psize`, chosen at env creation, a power of
  two in `[4096, 65536]` (4 KiB – 64 KiB). It is stored in the meta page and is
  **independent of the OS page size** (ARM distros often use 64 KiB OS pages;
  the DB page size is its own knob). Phase 1 exposed no selector through heed
  (SPEC 01 §S4). **Milestone 2.6 (2026-07-20) promotes it to a public knob:**
  `zerodb::EnvOpenOptions::page_size(u32)` and the new
  `heed_zerodb::EnvOpenOptions::page_size(u32)` (a ZeroDB extension — heed/LMDB
  0.9 have no equivalent). Bounds are the constants `zerodb::MIN_PAGE_SIZE` /
  `MAX_PAGE_SIZE`; a value outside them, or not a power of two, is rejected at
  `open` with `Io(InvalidInput)`. Selection applies **only when creating** a
  store — reopening adopts the persisted `psize` from the meta page (§3.2) and
  silently ignores the request, exactly as for `map_size`.
- **What does depend on the OS page size.** Nothing in the format does. The
  I/O layer does, in four places, none of which may assume the OS page equals
  `psize` or is 4 KiB: a map may extend past the end of the file, and only
  OS pages wholly past the end fault, so a store is read through the map only
  within the file (§3.2 rejects a file shorter than `2 * psize` before
  mapping it); the ranged `msync` of SPEC 06 REC-12 starts on an OS-page
  boundary at or below the first page it flushes; `MADV_RANDOM` applies to
  whole OS pages; and the heed adapter, as LMDB, requires `map_size` to be a
  multiple of the OS page size and, unless `page_size` is set, gives a new
  store the OS page size as its `psize`. `crates/zerodb/tests/os_page_size.rs`
  runs these paths at `psize` 4, 16 and 64 KiB on whatever kernel runs the
  suite.
- **Page number** (`pgno`) is a `u64` index into the file: byte offset of a
  page = `pgno * psize`. `PGNO_INVALID = u64::MAX` (`0xFFFF_FFFF_FFFF_FFFF`)
  denotes "no page" (empty tree / end of chain).
- **Body-relative offsets.** All intra-page offsets (the node-pointer array and
  the `lower`/`upper` free-space bounds) are measured **from the first byte
  after the common header** (i.e. from absolute offset `HEADER_SIZE = 32`), not
  from the page start. This is a deliberate divergence from LMDB (which
  measures from the page start and needs the `PAGEBASE` hack to represent a
  65536-byte page in a `u16`). With body-relative `u16` offsets the largest
  representable offset is `65536 − 32 = 65504`, so 64 KiB pages need no special
  case. See ADR-0002 §D3.

---

## §1 — Constants

| Name | Value | Meaning |
|------|-------|---------|
| `MAGIC` | bytes `5A 44 42 31` (ASCII `"ZDB1"`) | 4-byte file identifier, stored as a byte array (endianness-free). |
| `FORMAT_VERSION` | `3` (`u32`) | On-disk format version. Bumped only on an incompatible change (ADR-0002 §D8). Version 2 (ADR-0022) adds the meta free-list annex: `fl_count` at offset 168, `meta_crc` moved to 172 with split coverage, annex ids at 176 (§3/§3.3). Version 3 (ADR-0037) makes the GC key 16 bytes, `BE(txnid) ‖ BE(seq)`, and bounds every GC value so it is always inline (§7). A file of an earlier version is refused at open (§3.2 step 2) and never converted in place; migration is logical. `zerodb-tools upgrade` reads a version 2 file and writes a fresh version 3 environment, and `zerodb-tools dump` reads version 2 too (ADR-0045 draft): they run §3.2's slot predicate with version 2 (`MetaPage::validate_version`), since the meta layout is the same in versions 2 and 3, and read only the main and named databases, whose pages did not change. Version 1 was never released and is not read. |
| `HEADER_SIZE` | `32` | Size of the common page header, bytes. |
| `PGNO_INVALID` | `0xFFFF_FFFF_FFFF_FFFF` | Sentinel "no page". |
| `META_A_PGNO` / `META_B_PGNO` | `0` / `1` | The two fixed meta-page slots. |
| `FIRST_DATA_PGNO` | `2` | Lowest page number a tree/overflow page may occupy. |
| `MAX_KEY_SIZE` | `511` | Max key length in bytes (Phase 1 parity, SPEC 01 §S4). Empty key (len 0) is invalid. |
| `MAX_DATA_SIZE` | `0xFFFF_FFFF` (`u32::MAX`) | Max value length in bytes (~4 GiB), matches LMDB `MAXDATASIZE`. |
| `MAX_DB_NAME` | `511` | Max named-DB name length (a catalog key; = `MAX_KEY_SIZE`). ADR-0002 §D7. |
| `FILL_THRESHOLD_PERMILLE` | `250` | 25.0 % — below this a page is a merge/borrow candidate (SPEC 03). |
| `MIN_KEYS_LEAF` | `1` | Min entries a non-root leaf may hold after delete. |
| `MIN_KEYS_BRANCH` | `2` | Min children a non-root branch may hold. |
| `META_CONTENT_LEN` | `172` | Number of leading bytes of a meta page covered by its CRC, before the annex ids (see §3/§3.3; format v2, ADR-0022). |
| `META_ANNEX_OFF` | `176` | Absolute byte offset of the meta free-list annex ids (§3; format v2, ADR-0022). Annex capacity = `(psize − META_ANNEX_OFF) / 8` ids (`zerodb_core::page::meta_annex_cap`). |

**Page-type flags** (`u16`, in the common header `flags` field; a page has
exactly one of the first four structural bits set):

| Bit | Name | Meaning |
|-----|------|---------|
| `0x0001` | `P_LEAF` | Leaf page (key → value entries). |
| `0x0002` | `P_BRANCH` | Branch (internal) page (separator key → child pgno). |
| `0x0004` | `P_OVERFLOW` | Overflow page: head of a contiguous run holding one large value. |
| `0x0008` | `P_META` | Meta page (slots 0 and 1 only). |
| `0x0020` | `P_LEAF2` | **Reserved — DUPFIXED packed-key leaf** (Phase 2.8, parked 2026-07-20; §10). Never set; the decoder rejects it. |
| `0x0040` | `P_SUBP` | **Reserved — DUPSORT embedded sub-page** (Phase 2.8, parked 2026-07-20; §10). Never set; the decoder rejects it. |

Bits `0x0010`, `0x0080`–`0x8000` are reserved and MUST be zero in Phase 1. (In-
memory-only markers such as LMDB's `P_DIRTY`/`P_LOOSE`/`P_KEEP` are **not**
on-disk state in ZeroDB; dirty tracking lives in the txn, SPEC 04.)

---

## §2 — Common page header (32 bytes)

Every page — leaf, branch, overflow, meta — begins with this fixed 32-byte
header. A meta page's `P_META`-specific content follows it (§3); tree pages use
the variant tail (§2.1).

| Off | Size | Name | Type | Meaning |
|----:|-----:|------|------|---------|
| 0 | 8 | `pgno` | u64 | This page's own number. Self-identifying; the check tool asserts `pgno == file_offset / psize` (INV-4). |
| 8 | 8 | `txnid` | u64 | txnid of the write transaction that last wrote this page (the "writer stamp", LMDB-1.0 idea). Feeds Phase 3.10 incremental page shipping. Always `≤` the live meta's txnid (INV-20). |
| 16 | 2 | `flags` | u16 | Page-type bitfield (§1). |
| 18 | 2 | `reserved0` | u16 | Reserved, MUST be 0 in Phase 1. |
| 20 | 4 | `checksum` | u32 | **Reserved** — data-page CRC32C over the page body, a **Phase 3.9** item not yet started. MUST be written as `0` and is ignored on read (still the case as of 2026-10-05; `CommonHeader::write` zero-fills it). (The *meta* page uses a separate mandatory CRC in §3; this field stays 0 even on meta pages.) |
| 24 | 8 | *variant tail* | — | Interpreted per page type; see §2.1. |

`checksum` deliberately occupies a fixed slot now so enabling Phase 3.9 is a
behavior flag, not a format-version bump.

### §2.1 — Variant tail (offsets 24–31)

**Branch / Leaf pages** — free-space bounds (both *body-relative*, §0):

| Off | Size | Name | Type | Meaning |
|----:|-----:|------|------|---------|
| 24 | 2 | `lower` | u16 | Body-relative offset of the end of the node-pointer array. `num_keys = lower / 2`. Grows **up** as entries are added. |
| 26 | 2 | `upper` | u16 | Body-relative offset of the start of the cell heap. Cells grow **down** from `psize − HEADER_SIZE`. Free space = `upper − lower`. |
| 28 | 2 | `leaf2_ksize` | u16 | **Reserved** (DUPFIXED fixed key size; Phase 2.8, parked — §10). MUST be 0; a non-zero value is rejected at decode (`check_reserved_tail_fields`). |
| 30 | 2 | `reserved1` | u16 | Reserved, MUST be 0. |

**Overflow pages** — run length instead of bounds:

| Off | Size | Name | Type | Meaning |
|----:|-----:|------|------|---------|
| 24 | 4 | `ovf_pages` | u32 | Number of contiguous pages in this overflow run, `≥ 1`. The head page carries this; interior pages of the run are raw payload and are never decoded independently. |
| 28 | 4 | `reserved2` | u32 | Reserved, MUST be 0. |

**Meta pages** — bytes 24–31 are `reserved` (MUST be 0) and are covered by the
meta CRC; the meta body proper begins at absolute offset 32 (§3).

### §2.2 — Node-pointer array and cell heap (branch/leaf)

Immediately after the header (absolute offset `HEADER_SIZE = 32`, body-relative
0) lies the **node-pointer array**: `num_keys` entries of `u16`, each a
body-relative offset to a cell, **kept sorted by key ascending** (pointer[i]
points at the i-th smallest key). The array grows upward; `lower` is its end.

Cells (nodes) are packed in the **cell heap** growing downward from the body
end. `upper` marks the lowest occupied cell. Each cell is padded so its length
is a multiple of 2 (2-byte cell alignment; matches LMDB's `EVEN`). Node bodies
use unaligned reads for their u32/u64 fields (§0).

```
absolute offset:
0        32                 32+lower        32+upper                   32+bodysize
| header | ptr0 ptr1 ... ptrN |  free space  | cellK ... cell1 cell0 |
           (u16 each, sorted)                 (heap, grows downward)
```

---

## §3 — Meta page (slots 0 and 1)

Pages 0 and 1 are the two meta slots. A write transaction with id `N` writes
slot `N & 1` (double buffer; SPEC 04 owns the commit sequence, this doc owns the
format and the selection rule §3.2). The meta page begins with the common
header (§2) with `flags = P_META`, `pgno = 0` or `1`, and `txnid` = the txnid
this meta commits. Bytes 18–31 of the header are `reserved` (0). The **meta
body** begins at offset 32:

| Off | Size | Name | Type | Meaning |
|----:|-----:|------|------|---------|
| 0 | 8 | *(common header `pgno`)* | u64 | 0 or 1. |
| 8 | 8 | *(common header `txnid`)* | u64 | Commit point of this meta (duplicated at body offset 64 for a uniform decode; both MUST agree — INV-2). |
| 16 | 2 | *(common header `flags`)* | u16 | `P_META` (0x0008). |
| 18 | 14 | reserved | — | MUST be 0; covered by the meta CRC. |
| 32 | 4 | `magic` | \[u8;4] | `MAGIC` = `5A 44 42 31`. |
| 36 | 4 | `format_version` | u32 | `FORMAT_VERSION`. |
| 40 | 4 | `page_size` | u32 | `psize` (4096–65536, power of two). The authoritative record of the DB's page size. |
| 44 | 4 | `env_flags` | u32 | Persistent env flags (reserved; 0 in Phase 1). Durability flags (SPEC 01 §S6) are *runtime* open flags, not persisted here in Phase 1. |
| 48 | 8 | `map_size` | u64 | Configured map size in bytes (SPEC 00 row 20; `Env::info().map_size`). See §5. |
| 56 | 8 | `last_pg` | u64 | Highest page number allocated as of this txn (file high-water). Next allocation starts at `last_pg + 1`. See "SPEC 04 interface" note below. |
| 64 | 8 | `txnid` | u64 | Commit txnid (== header `txnid`). |
| 72 | 48 | `free_db` | DBRecord | Root/stats of the free (GC) DB — `FREE_DBI`. §3.1. |
| 120 | 48 | `main_db` | DBRecord | Root/stats of the main/catalog DB — `MAIN_DBI`. §3.1. |
| 168 | 4 | `fl_count` | u32 | **Free-list annex** id count (ADR-0022, format v2): `0 ≤ fl_count ≤ (psize − 176) / 8`. See the annex row below and SPEC 05 §2a. |
| 172 | 4 | `meta_crc` | u32 | **Mandatory CRC32C** over bytes `[0, 172) ∪ [176, 176 + 8·fl_count)` of this page (see §3.3). |
| 176 | 8·fl_count | `fl_ids` | u64[] | The annex: page ids freed by **this meta's txnid** (the PIL format v1 stored in the GC tree under `BE(txnid)`), little-endian, strictly ascending, unique, each in `[FIRST_DATA_PGNO, last_pg]`. Semantics are owned by SPEC 05 §2a (GC-29..33). |
| 176+8·fl_count | to psize | reserved | — | MUST be 0; **not** covered by the CRC. |

> **SPEC 04 interface note.** This layout fixes the fields the commit pipeline
> reads/writes: `txnid`, `last_pg`, `map_size`, `free_db.root`, `main_db.root`.
> Whether the writer tracks `next_pgno` as a separate in-memory value and
> persists `last_pg = next_pgno − 1` (this doc's assumption) versus persisting
> `next_pgno` directly is a SPEC 04 choice; the *format* stores `last_pg` (last
> allocated), and SPEC 04 must not add a persisted meta field without amending
> this table. The commit **ordering** (write data pages → fsync → write meta →
> fsync) and the write-txn value-borrow contract are SPEC 04/06, not here.

### §3.1 — DBRecord (48 bytes)

A DBRecord captures one B+tree's root and statistics. Two live in every meta
(`free_db`, `main_db`); further named DBs get one DBRecord each, stored as the
*value* of their catalog entry in the main DB (§6, M1.6).

| Off | Size | Name | Type | Meaning |
|----:|-----:|------|------|---------|
| 0 | 8 | `root` | u64 | Root page number, or `PGNO_INVALID` for an empty tree. |
| 8 | 8 | `branch_pages` | u64 | Count of branch pages in the tree. |
| 16 | 8 | `leaf_pages` | u64 | Count of leaf pages. |
| 24 | 8 | `overflow_pages` | u64 | Count of overflow pages (sum of all runs). |
| 32 | 8 | `entries` | u64 | Number of key/value pairs (`Database::len`, SPEC 00 row 39). |
| 40 | 2 | `depth` | u16 | Tree height (0 = empty, 1 = root-is-leaf). |
| 42 | 2 | `flags` | u16 | Persistent DB flags — **reserved** (D-004; DUPSORT/INTEGERKEY/… would land here; Phase 2.8, parked — §10). Always 0 today. |
| 44 | 4 | `leaf2_ksize` | u32 | **Reserved** (DUPFIXED; Phase 2.8, parked — §10). Always 0 today. |

### §3.2 — Double-buffer selection (open protocol)

**Step 0 (amended 2026-07-21) — minimum-length gate, before mapping.** A store
holds both meta slots in its first `2 * page_size` bytes (page size = the
probed value from slot 0's `page_size` field, else the requested/default page
size when the probe fails). Any existing non-empty file shorter than
`2 * page_size` cannot be an env and is rejected with `MdbError::Invalid`
**before the mmap is created**. This is load-bearing, not cosmetic: slot 1 is
read at `[psize, 2*psize)` *through the map*, and OS pages wholly past EOF
fault (SIGBUS) rather than erroring — reachable with a garbage or truncated
file whenever the file ends at least one OS page before `2 * psize`. LMDB
never faults here because it `pread`s the header before mapping; the parity
outcome for both engines is a clean invalid-store error.

At env open the engine reads both slots and validates each independently:

1. `magic == MAGIC`, else the file is not a ZeroDB env → `MdbError::Invalid`
   (SPEC 00 row 56).
2. `format_version == FORMAT_VERSION`, else `MdbError::Invalid` (version
   mismatch; ADR-0002 §D8). The engine always checks against
   `FORMAT_VERSION`; only `zerodb-tools` runs this predicate with an older
   version, to read a file it upgrades (§0, `FORMAT_VERSION` row).
3. `page_size` is a power of two in `[4096, 65536]`, else `MdbError::Invalid`.
4. Header `txnid` (offset 8) equals body `txnid` (offset 64), else the slot is
   inconsistent and is **discarded** (INV-2). This guards a torn write that
   updated one copy but not the other.
5. `fl_count ≤ (psize − 176) / 8` (the annex fits the page; checked **before**
   the CRC so a hostile count cannot drive an out-of-bounds CRC read). Here
   `psize` is the **env's expected page size** (the one validation is called
   with), not the slot's own `page_size` field — using the expected size is
   conservative even when a hostile slot claims a larger `page_size`, since the
   CRC read stays within the buffer the env actually mapped. Else
   the slot is discarded; then `meta_crc` matches the recomputed CRC32C over
   `[0, 172) ∪ [176, 176 + 8·fl_count)` (§3.3). A slot that fails either is
   **torn** and is discarded. (The annex *ids*' ordering/range are validated
   where they are consumed — the writer's parse and the checker, SPEC 05
   GC-33 — not here; a CRC-valid slot with hostile ids must fail typed at
   draw, exactly like a hostile tree PIL.)

This numbered list is the **single owner** of the meta-slot validation
predicate; SPEC 06 REC-1 references it rather than restating it.

6. **Geometry validation of the selected slot** (added 2026-09-09, security
   review H1; SPEC 06 REC-1a). After selection, the winning meta's geometry is
   validated against the **real on-disk file length** (`fstat`), with checked
   arithmetic (a hostile `last_pg` near `u64::MAX` must not wrap the multiply):
   `(last_pg + 1) * page_size <= file length`, each of `main_db.root` /
   `free_db.root` is `PGNO_INVALID` or within `[FIRST_DATA_PGNO, last_pg]`,
   and `txnid` is below the reader-table sentinel band (SPEC 06 REC-1a /
   SPEC 04 TXN-14). Failure → `MdbError::Invalid`. Rationale: the mapping covers the full
   `map_size` (ADR-0004 D4), so a CRC-valid slot naming a page inside the map
   but past EOF would otherwise hand readers unbacked bytes — a SIGBUS on
   first touch, not an error. Under `WRITE_MAP`, without a lock file or for
   the lock file's initializer, the file is grown to `map_size` before this
   check, so the length half is trivially satisfied there; a joining process
   does not grow the file at open (ADR-0023 amendment 15), so for it the
   length half is a real check. The root-range half always applies. This step validates only the
   slot actually selected (a discarded slot's geometry is irrelevant).

Selection among the *CRC-valid* slots:

- Normal open: pick the slot with the **higher `txnid`** — the most recent
  committed snapshot — and use its `main_db.root` / `free_db.root`.
- If exactly one slot is CRC-valid (the other torn by a power-cut mid-write),
  the valid one wins **regardless of txnid** — this is the torn-meta recovery
  guarantee. Because a writer only ever overwrites the *older* slot,
  the surviving slot is always a complete, consistent earlier snapshot.
- If **both** slots fail validation → `MdbError::Invalid` (unrecoverable;
  M1.11 must never produce this from a single torn write).
- `PREV_SNAPSHOT` (SPEC 01 §S5, SPEC 00 row 9): pick the **lower-txnid** valid
  slot instead — milli's `Index::rollback`. Formally the selected index is
  `(txnid[0] < txnid[1]) XOR prev_snapshot`, restricted to CRC-valid slots.
- **Exactly one valid slot + `PREV_SNAPSHOT`**: this layer reports the single
  valid slot as a typed one-valid outcome regardless of the flag; the **env
  layer** maps that combination to `MdbError::Invalid` per SPEC 06
  REC-2† (ratified 2026-07-16) — there are not two committed snapshots to
  identify an older from.

### §3.3 — CRC32C coverage (exact byte range)

`meta_crc` = CRC32C (Castagnoli, polynomial `0x1EDC6F41`, reflected input/
output, init `0xFFFFFFFF`, final XOR `0xFFFFFFFF`) computed over **the first
`META_CONTENT_LEN = 172` bytes of the meta page followed by the annex ids** —
absolute offsets `[0, 172) ∪ [176, 176 + 8·fl_count)`, as one CRC stream in
that byte order (ADR-0022, format v2; v1 covered `[0, 168)`). The covered
prefix spans the common header (including the reserved bytes 18–31, which
MUST be 0), the meta body through `main_db`, and `fl_count`; the `meta_crc`
field itself (offset 172) and the reserved tail past the annex are
**excluded**. Covering `fl_count` inside the main CRC is load-bearing: a torn
meta write cannot silently zero the annex (which would leak its free pages)
without tearing the slot as a whole — the torn-meta guarantee (REC-8) extends
to the annex. Validation reads `fl_count` *before* the CRC is checked, so it
is bounds-checked first (`fl_count ≤ (psize − 176) / 8`, else the slot is
invalid) to bound the CRC read. Reserved bytes inside the covered range MUST
be zero so the CRC is deterministic. Implementation of CRC32C is ADR-0002 §D1
(software slicing-by-8 tables in Phase 1, bit-identical to the byte-wise
table algorithm; ARMv8 `crc32c` instructions in Phase 3.9).

### §3.4 — Env-creation protocol (both slots initialised, empty DB)

Creating a new env writes **both** meta slots (pages 0 and 1) as valid, identical
**empty** metas at **txnid 0**, then fsyncs, before the env is usable:

1. Allocate the file to `2 * psize` bytes (the two meta slots only; no data page).
2. Write slot 0 and slot 1 identically: `txnid = 0`, `magic`, `format_version`,
   `page_size`, `map_size`, `env_flags = 0`, `last_pg = 1` (pages 0 and 1 exist;
   no data page yet), `free_db` and `main_db` both **empty**
   (`root = PGNO_INVALID`, all stats 0, `depth = 0`), `fl_count = 0` (empty
   free-list annex), fresh `meta_crc` on each.
3. `fsync(data)` so both slots are durable.
4. `fsync(parent dir)` so the data file's **directory entry** is durable
   (added 2026-07-22, issue #46): without it, a crash shortly after creation
   can lose the file's *name* while its content was already durable —
   durable-but-unreachable. One fsync per env lifetime; commits never repeat
   it (the entry exists from here on).

After creation the live snapshot is txnid 0 (both slots valid; the higher-txnid
rule §3.2 is a tie broken to either — they are identical). The **first commit**
is txn 1, which per the slot rule (a txn `N` writes slot `N & 1`, §3/SPEC 04 §9)
writes **slot 1** (`1 & 1 = 1`), leaving slot 0 as the intact txnid-0 fallback.
A fresh DB therefore reports `depth = 0`, `leaf_pages = 0`, `entries = 0` for both
DBs (stat parity with the oracle: an empty env has **no** root leaf allocated —
the first inserted key allocates the root leaf, SPEC 03 §9 grow).

### §3.5 — Worked example: creation meta, slot 0 (page size 4096, txnid 0, empty)

The slot-0 meta of a just-created env, `map_size = 1 MiB`. Slot 1 is byte-
identical (also txnid 0). Bytes shown by absolute offset; unshown ranges are 0.

```
off 0   : 00 00 00 00 00 00 00 00   pgno = 0
off 8   : 00 00 00 00 00 00 00 00   txnid = 0  (common header stamp)
off 16  : 08 00                     flags = P_META (0x0008)
off 18  : 00 00                     reserved0
off 20  : 00 00 00 00               checksum (data-page CRC; unused, 0)
off 24  : 00 00 00 00 00 00 00 00   reserved (meta variant tail)
off 32  : 5A 44 42 31               magic "ZDB1"
off 36  : 03 00 00 00               format_version = 3
off 40  : 00 10 00 00               page_size = 4096 (0x1000)
off 44  : 00 00 00 00               env_flags = 0
off 48  : 00 00 10 00 00 00 00 00   map_size = 1 MiB (0x100000)
off 56  : 01 00 00 00 00 00 00 00   last_pg = 1  (only metas 0,1; no data page)
off 64  : 00 00 00 00 00 00 00 00   txnid = 0  (body copy)
off 72  : FF FF FF FF FF FF FF FF   free_db.root = PGNO_INVALID (empty GC DB)
off 80  : 00 * 40                   free_db stats all 0, depth 0
off 120 : FF FF FF FF FF FF FF FF   main_db.root = PGNO_INVALID (empty)
off 128 : 00 00 00 00 00 00 00 00   main_db.branch_pages = 0
off 136 : 00 00 00 00 00 00 00 00   main_db.leaf_pages = 0
off 144 : 00 00 00 00 00 00 00 00   main_db.overflow_pages = 0
off 152 : 00 00 00 00 00 00 00 00   main_db.entries = 0
off 160 : 00 00                     main_db.depth = 0  (empty)
off 162 : 00 00                     main_db.flags = 0
off 164 : 00 00 00 00               main_db.leaf2_ksize = 0
off 168 : 00 00 00 00               fl_count = 0  (empty free-list annex)
off 172 : <c0 c1 c2 c3>             meta_crc = CRC32C over bytes [0,172)
                                    (fl_count = 0: no annex ids follow)
off 176 .. 4096 : 00                reserved tail (excluded from CRC)
```

If the first commit (txn 1) then inserts one key, it allocates the root leaf at
`pgno 2`, and slot 1 records `main_db.root = 2`, `depth = 1`, `leaf_pages = 1`,
`entries = 1`, `last_pg = 2`. Open thereafter picks slot 1 (higher txnid, valid
CRC); slot 0 (txnid 0) remains the double-buffer fallback.

---

## §4 — Tree pages: nodes (cells)

Cells live in the heap of branch/leaf pages (§2.2). There are two cell shapes.
Both use unaligned little-endian reads.

### §4.1 — Branch node (10-byte header + key)

Points to a child subtree. The leftmost node of a branch (index 0) has an
**empty key** (`ksize = 0`); it is the "≤ everything to its right" child. All
other nodes carry the separator key (the smallest key reachable in that child).

| Off (in cell) | Size | Name | Type | Meaning |
|----:|-----:|------|------|---------|
| 0 | 8 | `child_pgno` | u64 | Child page number. |
| 8 | 2 | `ksize` | u16 | Separator key length (0 for index 0; else 1–511). |
| 10 | `ksize` | `key` | bytes | Separator key. |

Cell length = `10 + ksize`, rounded up to even. ZeroDB stores the full 8-byte
child pgno (ADR-0002 §D4) rather than LMDB's packed 48-bit lo/hi/flags encoding.

**A branch page always holds at least one node.** A decoded branch with
`num_keys == 0` is structural corruption and is rejected at view construction
(`PageError::EmptyBranch`; added 2026-09-09, security review H2): every
descent dereferences `child_pgno(child_index(key))` unconditionally, and
`child_index` on an empty branch would name the nonexistent node 0. The
occupancy *invariant* (≥ 2 children off-root) remains SPEC 03 INV-8; this
decode rule only pins the weaker ≥ 1 bound that keeps the accessors total.

### §4.2 — Leaf node (8-byte header + key + value-or-pointer)

| Off (in cell) | Size | Name | Type | Meaning |
|----:|-----:|------|------|---------|
| 0 | 2 | `flags` | u16 | Leaf-node flags (below). |
| 2 | 2 | `ksize` | u16 | Key length, 1–511. |
| 4 | 4 | `dsize` | u32 | Value length in bytes (the *logical* length, even when stored on overflow pages). ≤ `MAX_DATA_SIZE`. |
| 8 | `ksize` | `key` | bytes | Key. |
| 8+ksize | (see below) | `value` | bytes | Inline value, **or** an 8-byte overflow head pgno if `F_BIGDATA`. |

Leaf-node flags:

| Bit | Name | Meaning |
|-----|------|---------|
| `0x0001` | `F_BIGDATA` | Value is stored on an overflow run. The leaf cell's value area is exactly 8 bytes: the `u64` head pgno of the run. `dsize` still gives the true value length. |
| `0x0002` | `F_SUBDATA` | **Active in Phase 1** — the leaf value is a 48-byte sub-DB `DBRecord`, i.e. a named-DB catalog entry (M1.6; see §6). Only its *DUPSORT* interaction (`F_SUBDATA\|F_DUPDATA`, §10) is deferred to Phase 2.8; the plain catalog use is Phase 1. |
| `0x0004` | `F_DUPDATA` | **Reserved** — value is a DUPSORT sub-page/sub-tree (D-004; Phase 2.8, parked — §10). Never set; rejected at decode. |

- Inline: cell length = `8 + ksize + dsize`, rounded up to even.
- BIGDATA: cell length = `8 + ksize + 8`, rounded up to even; the 8-byte value
  area holds `child`/head `pgno` of the overflow run.

**Inline-vs-overflow rule (value-size threshold).** Let

```
max_node_size = ((psize − HEADER_SIZE) / 2) rounded DOWN to even, − 2
```

(the largest cell that still guarantees two entries fit on a page — this is
ZeroDB's analogue of LMDB's `me_nodemax`, using `HEADER_SIZE = 32`). A value is
stored **inline** iff the inline leaf cell `8 + ksize + dsize` (before even-
rounding) is `≤ max_node_size`; otherwise the value goes to an **overflow run**
and the leaf holds a BIGDATA pointer. (Worked numbers: for `psize = 4096`,
`max_node_size = ((4096−32)/2 even) − 2 = 2030`; for `psize = 65536`,
`max_node_size = ((65536−32)/2 even) − 2 = 32750`.) ADR-0002 §D5.

### §4.3 — Worked example: leaf page (psize 4096, two entries)

Root leaf `pgno = 2`, `txnid = 1`, entries `("aa" → "X")`, `("bb" → "YZ")`.
Body size = `4096 − 32 = 4064`. Cells packed from the top; `"aa"` inserted
first at body offset `4064 − 12 = 4052`, `"bb"` at `4052 − 12 = 4040`. Node
pointers sorted by key: ptr\[0]→"aa"(4052), ptr\[1]→"bb"(4040). `lower = 4`
(two u16 pointers), `upper = 4040`.

```
Common header:
off 0   : 02 00 00 00 00 00 00 00   pgno = 2
off 8   : 01 00 00 00 00 00 00 00   txnid = 1
off 16  : 01 00                     flags = P_LEAF (0x0001)
off 18  : 00 00                     reserved0
off 20  : 00 00 00 00               checksum = 0
off 24  : 04 00                     lower = 4     (num_keys = 2)
off 26  : C8 0F                     upper = 4040  (0x0FC8)
off 28  : 00 00                     leaf2_ksize = 0
off 30  : 00 00                     reserved1

Node-pointer array (body-relative, at absolute 32):
off 32  : D4 0F                     ptr[0] = 4052 (0x0FD4)  -> "aa"
off 34  : C8 0F                     ptr[1] = 4040 (0x0FC8)  -> "bb"

Cell "aa" at absolute 32+4052 = 4084:
off 4084: 00 00                     flags = 0 (inline)
off 4086: 02 00                     ksize = 2
off 4088: 01 00 00 00               dsize = 1
off 4092: 61 61                     key  = "aa"
off 4094: 58                        value = "X"
off 4095: 00                        even-pad byte

Cell "bb" at absolute 32+4040 = 4072:
off 4072: 00 00                     flags = 0
off 4074: 02 00                     ksize = 2
off 4076: 02 00 00 00               dsize = 2
off 4080: 62 62                     key  = "bb"
off 4082: 59 5A                     value = "YZ"   (cell length 12, no pad)
```

### §4.4 — Worked example: branch page (psize 4096, two children)

Branch `pgno = 5`, `txnid = 7`, two children: index 0 (empty key) → child
`pgno 2`; index 1 (separator "m") → child `pgno 3`. Cell 0 length =
`10 + 0 = 10`; cell 1 length = `10 + 1 = 11 → 12`. Placed from top: cell0 at
`4064 − 10 = 4054`, cell1 at `4054 − 12 = 4042`. Pointers sorted by key: empty
key sorts first, so ptr\[0]→cell0(4054), ptr\[1]→cell1(4042). `lower = 4`,
`upper = 4042`.

```
off 0   : 05 00 00 00 00 00 00 00   pgno = 5
off 8   : 07 00 00 00 00 00 00 00   txnid = 7
off 16  : 02 00                     flags = P_BRANCH (0x0002)
off 24  : 04 00                     lower = 4
off 26  : CA 0F                     upper = 4042 (0x0FCA)
off 32  : D6 0F                     ptr[0] = 4054 (0x0FD6) -> child 2, empty key
off 34  : CA 0F                     ptr[1] = 4042 (0x0FCA) -> child 3, key "m"

Cell 0 at absolute 32+4054 = 4086:
off 4086: 02 00 00 00 00 00 00 00   child_pgno = 2
off 4094: 00 00                     ksize = 0   (leftmost, empty key)

Cell 1 at absolute 32+4042 = 4074:
off 4074: 03 00 00 00 00 00 00 00   child_pgno = 3
off 4082: 01 00                     ksize = 1
off 4084: 6D                        key = "m"
off 4085: 00                        even-pad
```

---

## §5 — Overflow pages and value chains

A value that fails the inline rule (§4.2) is stored on a **contiguous run** of
`N` pages. The **head** page (lowest pgno of the run) carries the common header
with `flags = P_OVERFLOW`, its own `pgno`, the writer `txnid`, and
`ovf_pages = N` in the variant tail. The value bytes occupy the run *densely*:
they begin at the head page's body (absolute offset `HEADER_SIZE` within the
head page) and continue through the full extent of the remaining `N−1` pages —
i.e. interior pages have **no** header; they are pure payload. Therefore:

```
capacity(N) = N * psize − HEADER_SIZE
N           = ceil( (HEADER_SIZE + dsize) / psize )
```

The leaf node with `F_BIGDATA` stores `dsize` (true length) and, in its 8-byte
value area, the head `pgno`. To read the value: fetch head page, read `dsize`
bytes starting at `head*psize + HEADER_SIZE`.

Overflow runs are never shared between entries (INV-11); an overwrite that
changes the size frees the old run (to the GC DB, SPEC 05) and allocates a new
one. Allocation of a run requires `N` *contiguous* free pages, else the run is
allocated fresh from end-of-file (SPEC 03 §overflow, SPEC 05 for reuse policy).

**Isolated ADR-0055 experiment.** Only a build compiled with
`RUSTFLAGS="--cfg zerodb_packed_overflow"` uses format bytes `50 30 5a 21`
at offset 36 in each meta slot, covered by the usual CRC. A default build
opens v3 only. The experimental build opens its own format only. Use fresh,
disposable files and never run an upgrade into this format.

For nonzero overflow lengths where `ceil(dsize/psize)` is one less than
`ceil((32+dsize)/psize)`, the leaf's existing head pgno and logical size
describe a contiguous payload starting at byte zero, occupying the smaller
number of pages. There is no head stamp or type in those pages. The rule is
deterministic for every supported page size. All other lengths retain the
header. Reserved writes use the requested size before any bytes are filled.
Insert, compact copy, lookup, replacement, range deletion and tree drop
derive the same extent from this rule. The free DB remains inline.

### §5.1 — Worked example: overflow head (psize 4096, value length 5000)

`N = ceil((32 + 5000) / 4096) = ceil(5032/4096) = 2`. Run occupies pgno 8 and 9.
Value bytes fill `8*4096 + 32 .. 8*4096 + 32 + 5000`. The referencing leaf node
carries `F_BIGDATA`, `dsize = 5000`, value area = `08 00 00 00 00 00 00 00`.

```
Head page (pgno 8):
off (8*4096)+0  : 08 00 00 00 00 00 00 00   pgno = 8
off (8*4096)+8  : <txnid>
off (8*4096)+16 : 04 00                      flags = P_OVERFLOW (0x0004)
off (8*4096)+24 : 02 00 00 00                ovf_pages = 2
off (8*4096)+28 : 00 00 00 00                reserved2
off (8*4096)+32 : <first 4064 payload bytes> ...
Page 9 (interior, no header):
off (9*4096)+0  : <remaining 936 payload bytes> <then unused to end of page>
```

---

## §6 — The catalog (main DB) and named databases

Named databases are entries in the **main DB** (the tree rooted at
`meta.main_db.root`). A catalog entry is an ordinary leaf node whose **key** is
the DB name (1–`MAX_DB_NAME` bytes) and whose **value** is a 48-byte DBRecord
(§3.1), flagged `F_SUBDATA` (Phase 2.8 activates the flag's DUP interactions;
in Phase 1 `F_SUBDATA` marks "this leaf value is a sub-DB DBRecord, not user
data"). The unnamed/default DB *is* the main DB itself: consumers that
`create_database(None)` (arroy/hannoy) use `main_db` directly, and its user
entries and its catalog entries coexist in one tree — a name collision with a
real user key is possible only if a consumer both stores plain keys in the main
DB and opens named sub-DBs, which milli does not do (SPEC 00). `FREE_DBI` (the
GC DB) is **not** a catalog entry; its DBRecord lives directly in the meta
(`free_db`) because it must be reachable before any tree walk.

Reserved for Phase 2.8: `DBRecord.flags` carries persistent DB flags; opening a
name with mismatched flags → `MdbError::Incompatible` (SPEC 01 §S8). All the
`DatabaseFlags` bits are 0 in Phase 1 (D-004).

### §6.1 — M1.6 implementation notes (open/create/clear/drop, write-back)

- **dbi table.** A named `Database` handle carries a slot index and the
  slot's generation, into the env-level slot table (`EnvInner::handles`,
  ZeroDB's analogue of LMDB's `me_dbxs` and `me_dbflags`). The table maps
  slot → name and tracks each slot's lifetime: a handle opened in a txn that
  ends without committing, or whose database was removed, is refused with
  LMDB's `EINVAL` or `MDB_BAD_DBI` (SPEC 04 §13, DBI-1..10; ADR-0024). The
  record always resolves lazily from the transaction's catalog view (SPEC 04
  TXN-10 step 3): `open_database` searches the main tree for the name;
  `create_database` inserts an empty `F_SUBDATA` record eagerly (LMDB
  `MDB_CREATE` semantics) so it is visible in-txn and discarded with the
  dirty set on abort. Freed slots are reused, as LMDB reuses dbis, and
  `max_dbs` counts slots in use; the `max_dbs+1`-th → `MdbError::DbsFull`.
  (Before ADR-0024 the table was append-only and kept no lifetime, which let
  a write through a handle from an aborted create re-create the database.)
- **`F_SUBDATA` preservation.** A catalog value is always a 48-byte inline
  record, never `F_BIGDATA`. The `F_SUBDATA` node flag is threaded through the
  write path (`OwnedLeafCell.flags`) so it survives leaf splits, merges, and
  rebalances — the `check` walker (§below / SPEC 03 §11) relies on it to
  distinguish sub-DB records from user keys and to follow every named-DB tree.
- **Write-back timing (chosen mechanics).** A named DB's working record is held
  per-txn (`RwTxn::open`) and mutated in place during ops. Dirty records are
  written back into the main catalog at **commit step C1a — immediately before
  `freelist_save`** (SPEC 04 §9, matching LMDB's sub-DB flush order in
  `mdb_txn_commit`): the write-back is a same-size 48-byte overwrite of the
  existing `F_SUBDATA` entry, but it COWs main-tree leaves and may free pages,
  which the subsequent `freelist_save` must capture. (Rejected alternative:
  write-back on every mutation — it would touch the main tree on every named
  put/del and complicate the interleaving for no benefit.)
- **clear vs drop.** `clear` (`mdb_drop(_, 0)`) frees the tree's pages and
  resets the record to empty but keeps the catalog entry (rewritten empty at
  commit). `drop` (`mdb_drop(_, 1)`) additionally deletes the catalog entry
  (decrementing `main_db.entries`); for the **main** DB there is no entry to
  remove, so `drop` degrades to `clear` (LMDB: the main dbi is a core DB).
- **clear/drop leaf-skipping walk (LMDB `mdb_drop0` parity).** The page
  collection behind both ops first gathers every pgno, then frees; an error
  during collection frees **nothing** and poisons the txn. When the tree's
  working record says `overflow_pages == 0`, only the branch levels are read:
  the children of the lowest branch level (and a root-is-leaf root) are freed
  **without reading the leaf pages**. Every pgno freed unread MUST first be
  classified — dirty in this txn (a this-txn allocation, legitimately past
  the committed high-water) or within `[FIRST_DATA_PGNO, committed last_pg]`
  — else the clear returns `MdbError::Invalid` exactly as the full walk's
  page loader would: a crafted branch must never feed a meta slot (page 0/1)
  or an unbacked pgno to the freelist. The collected set is also refused if it
  contains a duplicate pgno (an aliasing branch would otherwise double-free an
  unread page; the reading walk only meets that shape after a page load).
  Unread pgnos are not type-checked: a record that understates the depth frees
  the mis-typed page (in-bounds, so non-corrupting) and leaks its subtree,
  where the reading walk returned `Invalid` — accepted, matching LMDB, which
  trusts the record's depth. When `overflow_pages > 0` the walk reads every
  leaf to collect the overflow runs (LMDB's early exit once the running
  overflow count hits zero is NOT replicated: an understated count would
  silently leak the remaining runs; rejected 2026-09-27). The record's
  `overflow_pages` is trustworthy here because the write path maintains it and
  `check` verifies it against a full walk on every committed image.
- **Name = byte string.** A DB name is a leaf key (1–`MAX_DB_NAME` bytes),
  arbitrary bytes including `0x00`. heed's C-string names are a stricter
  adapter-boundary rule imposed in M1.13 (divergence D-008).

---

## §7 — GC / freelist pages

The free (GC) DB is a normal B+tree rooted at `meta.free_db.root`; its pages are
ordinary `P_LEAF`/`P_BRANCH` pages — there is **no** distinct freelist page
type. What is special is the *content* of its entries (the encoding SPEC 05
owns; the *page* format is exactly §2/§4):

- **Key** (format v3, ADR-0037): 16 bytes, two `u64`s stored **big-endian**:
  `BE(txnid) ‖ BE(seq)`. `txnid` is the id of the write txn that freed the pages
  (SPEC 05 GC-1); `seq` is the low end of the page-id range this entry covers
  within that txn's list, 0 for its first entry (SPEC 05 GC-1/GC-5). Big-endian
  is the **one** engine-internal integer encoding that is not little-endian: the
  GC tree is ordered by memcmp, and SPEC 05's reclamation scan needs
  `(txnid, seq)`-ascending order, for which memcmp order must equal numeric
  order. A key of any other length is a corrupt entry. SPEC 05 §1 owns the byte
  order and chose big-endian (GC-2, resolving ADR-0002 OQ1).
- **Value**: a page-id list (PIL) — a `u64` count `c` followed by `c` `u64`
  page numbers, with `1 ≤ c ≤ K` where `K = (max_node_size − 32) / 8` (249 at
  4 KiB pages, 1,017 at 16 KiB, 4,089 at 64 KiB): the longest list whose leaf
  cell `8 + 16 + 8 + 8c` stays inline (§4.2). A GC value is **never** stored on
  an overflow run; a longer list is several entries (SPEC 05 GC-5). The
  ordering of the ids within the list is SPEC 05's choice.

Since format v2 (ADR-0022) the **newest** freeing-txn's PIL normally rides in
the live meta's free-list annex (§3, SPEC 05 §2a) instead of this tree; the
tree holds the spill/cold entries. The check tool treats GC entries **plus the
selected meta's annex ids** as the authority for "free" in the
reachability-xor-freeness invariant (INV-10, INV-14, INV-28).

---

## §8 — File geometry and growth (map_size, MAP_FULL)

- **Layout.** The env is a single regular data file (SPEC 00 row 22 depends on
  it) inside the env **directory** (the directory-env convention, SPEC 00 row 7;
  the path passed to `open` is the directory, not the file). Page 0 = meta A,
  page 1 = meta B, pages `≥ 2` = tree/overflow/GC pages. The file length is
  always a whole number of pages.
- **Data-file name (amended M2.x, ADR-0010 — approved; D-012).** The file is
  **named by the opener**: the native default is **`zerodb.dat`**
  (`zerodb::DATA_FILE_NAME`), and it is **`data.mdb`**
  (`zerodb::HEED_DATA_FILE_NAME`) when the env is opened through `heed-zerodb`,
  which sets `EnvOpenOptions::data_file_name` unconditionally. The name is
  chosen via that option and resolved **once, at open**, before any write, so it
  is outside the on-disk format (`format_version` is unaffected) and no SPEC 06
  invariant depends on it.
  - Rationale: LMDB's `data.mdb` is not private to LMDB — Meilisearch hardcodes
    it in production compaction and snapshot paths, so the adapter must present
    it or those paths break (silently, on snapshot restore). The core keeps the
    honest name because a `ZDB1`-format file should not wear LMDB's extension in
    contexts that never touch heed. This is the D-006/D-008/D-010
    adapter-boundary re-imposition pattern applied to the filesystem surface.
  - **No fallback probing in the engine**: `open` uses exactly the configured
    name. A directory holding both names is two independent databases.
    `zerodb-tools`, which only reads, probes both and treats both-present as a
    hard error.
  - **A lock file is created unless `NO_LOCK`** (amended 2026-10-13,
    ADR-0023 amendment 17). Every open creates or joins the lock file next to
    the data file (SPEC 04 §12), so other processes can open the env at the
    same time. `EnvOpenOptions::lock_file(false)`, or heed's `NO_LOCK`
    through the adapter, creates none and runs the env single-process
    (`OBS_NOLOCK_CREATES_LOCK_FILE = false`). A `READ_ONLY` open whose lock
    file cannot be created or opened for writing because the filesystem is
    read-only (`EROFS`) proceeds without one, as LMDB does
    (`OBS_RDONLY_LOCK_READONLY_FS = 0`); any other lock-file error fails the
    open. *(Before stage 3 of ADR-0023 the lock file was opt-in, and before
    ADR-0023 no lock file existed at all, D-001, now retired.)*
  - **Lock-file name (ADR-0023 amendment 16).** The lock file lives next to
    the data file and its default name is derived from the data-file name
    (`zerodb::derived_lock_file_name`): `zerodb.dat` → `zerodb.lock`,
    `data.mdb` → `lock.mdb` (so the adapter gets LMDB's name without setting
    it), and any other name `<data_file_name>-lock` (LMDB's `MDB_NOSUBDIR`
    convention). Two data names in one directory therefore never share a lock
    file. `EnvOpenOptions::lock_file_name` overrides the derived name; the
    explicit name must be a single path component and differ from the
    data-file name. On a case-insensitive filesystem a case variant of a
    default data name (e.g. `ZERODB.DAT`) derives a different lock name
    (`ZERODB.DAT-lock`), so two processes that spell one data file
    differently do not share a lock file; this is the same class as reaching
    one file through two paths, which LMDB does not guard against either.
  - **Lock-file guards (ADR-0023 amendment 16).** The lock-file initializer
    overwrites the file (in place, ADR-0023 amendment 20; SPEC 04 LCK-2), so
    two guards keep it from destroying data. Both fail the open with
    `Io(InvalidInput)` and modify neither file.
    - *Same file:* before anything is written, every opener compares the
      lock descriptor's `(st_dev, st_ino)` with a `stat` of the data path; a
      match (hard link; a case variant on a case-insensitive filesystem) is
      refused. A missing data file skips the check. The open tries
      `create_new` first, and if it created the lock file and the file is
      still empty, the refusal unlinks it; otherwise the name is left alone,
      since it designates the data file.
    - *Foreign file:* the initializer accepts the existing file only if it is
      empty, carries the final lock magic or the initializing magic (the
      initializer's first write, with `pwrite`, replaced by the final magic
      when the open completes), or its header (the first 256 bytes, or the
      whole file if shorter) is all zero and its length is one an
      initializer can leave: 8 (the initializing magic in a file that was
      empty) or 256 + 128·k for k ≥ 1 (header plus k reader slots). Nothing
      fsyncs the lock file, so a power loss can keep such a length and lose
      the magic block. Everything else is refused, including a stale LMDB
      `lock.mdb` (`0xBEEFC0DE` at byte 0). This refuses every *initialized*
      ZeroDB or LMDB data file (non-zero bytes at 32 and 16 respectively),
      but not every foreign file: a file with a zero header and one of those
      lengths is accepted and overwritten, and so is a data file caught
      between its creation and its first meta write (the residual window of
      amendment 16). Joiners treat anything but the final magic as
      unfinished.
  - The layout remains ZeroDB's own, never LMDB's, regardless of file name
    (D-002); the `ZDB1` magic at byte 32 (§3) is the authoritative
    discriminator, and `zerodb-tools stat` reports it.
- **map_size.** `meta.map_size` is the size of the mmap region and the ceiling
  on the data file. It is set at env creation and read back via
  `Env::info().map_size` (SPEC 00 row 20). By default growth beyond it is
  *not* automatic, as in LMDB: callers grow with `Env::resize` (below) or by
  reopening with a larger `map_size` after a `MapFull` (SPEC 00 rows 3, 55).
  - **Map growth on demand (added 2026-11-02, ADR-0036; opt-in).** With
    `EnvOpenOptions::initial_map_size(n)`, `map_size` is the **ceiling**: the
    size `MapFull` is measured against and the one `Env::info().map_size`
    reports. The **logical map size** starts at `n` (raised to what the data
    needs, as any open size is): it is what the open maps and, under
    `WRITE_MAP`, the length the data file is set to, and a write txn grows it
    up to the ceiling where an allocation would pass it (SPEC 04 TXN-75). An
    initial size above the ceiling, or a ceiling above `MAX_MAP_SIZE`, is
    refused at open with `Io(InvalidInput)`, before the data file is created.
    A commit records `max(base meta map_size, logical size)` in the meta, so
    a process without the option that adopts it with `resize(0)` maps only
    what the data needs, unless an earlier commit recorded a larger map: that
    size is kept. `resize` with a
    non-zero size sets the ceiling and keeps the logical size within it
    (lowering it when the new ceiling is below it, but never below what the
    data needs); `resize(0)` adopts the meta's size as the logical size, as
    without the option, and raises the ceiling to it if it is lower. A
    `resize` that fails leaves the ceiling as it was. A begin of an environment with the option follows another
    process's growth instead of returning `MapResized` (TXN-75). The file
    is never shrunk.
  - **Runtime `map_size` selection.** At open the effective `map_size` is
    the caller's `EnvOpenOptions::map_size` when set, else the persisted
    `meta.map_size`. It is then raised to `(last_pg + 1) · psize` of the newest
    valid meta when smaller, as LMDB does (ADR-0023 amendment 15;
    `OBS_OPEN_BELOW_LAST_PG = "minsize"`). A size that is smaller but still
    holds the data is kept (`OBS_OPEN_SMALLER_THAN_META`).
  - **Map size cap (ADR-0023 amendment 15, decision 6).** `MAX_MAP_SIZE` is
    2^47 bytes. Before any file is created, grown or mapped, a requested
    `map_size` above it fails the open with `Io(InvalidInput)` and a persisted
    one above it with `MdbError::Invalid` (the meta is corrupt).
  - **Persisted `map_size` on commit (ADR-0023 amendment 15).** A commit writes
    `max(base snapshot's meta map_size, the committing env's map_size)`: a
    process with a smaller map never lowers the recorded size
    (`OBS_COMMIT_PERSISTS_OWN_MAPSIZE = false`).
  - **Logical size and `MapResized` (ADR-0023 amendment 15).** The runtime
    `map_size` lives with the mapping in one published view (one `Acquire`
    load gives a consistent pair). A txn begin whose snapshot needs
    `(last_pg + 1) · psize` bytes beyond it fails with `MdbError::MapResized`
    (another process with a larger map committed past this one); a larger
    `meta.map_size` alone does not. Beyond the mapped bytes but within the
    logical size, or beyond the file, is `MdbError::Invalid`.
  - **Cross-process `Env::info()`/`Env::stat()` (ADR-0023 §4).** `last_pgno`, `last_txnid` (`Env::info()`) and the main-DB counts
    (`Env::stat()`) are read from the snapshot at the shared published txnid
    `T` (`EnvInner::current_snapshot`, SPEC 04 TXN-18), not this process's
    own cached snapshot, so another process's commit is visible as soon as it
    publishes — `OBS_INFO_SEES_OTHER_COMMIT`/`OBS_STAT_SEES_OTHER_COMMIT`
    (both `true`, `crates/zerodb-oracle/tests/multi_process/lmdb_stage3_observation.rs`).
    `map_size`, `max_readers`, `num_readers` and `live_readers` already come
    from the backing's published view and the shared reader table (above;
    SPEC 04 §4). `num_readers` is LMDB's shared high-water mark, counting
    every process's readers (`OBS_NUMREADERS_OTHER_PROCESS`); with a lock
    file it is derived from the slots (one past the last slot ever claimed
    since the lock file was initialized; SPEC 04 TXN-73), so the lock file
    holds no counter. Both calls stay infallible: if the read at `T` fails
    (for example `MdbError::MapResized`, when `T` has moved past a commit that grew
    the map beyond this process's current mapping), they fall back to this
    process's own cached snapshot rather than surfacing the error — a
    deliberate trade-off that can transiently under-report a page/txnid
    another process already published, preferred over turning two previously
    infallible accessors into fallible ones. That fallback has no dedicated
    test. (These two accessors live here because `info().map_size` belongs to
    this cluster; SPEC 04 TXN-18 points here.)
  - **`Env::resize` (ADR-0023 amendment 15; heed's `unsafe fn resize`,
    `mdb_env_set_mapsize` on an open env).** It refuses with `Io` and raw OS
    error `EINVAL` while a write txn of this env is live
    (`OBS_SET_MAPSIZE_WITH_WRITE_TXN`); live read txns do not block it. In a
    lock-file environment it takes the cross-process writer lock, so no
    commit lands while it reads the newest snapshot. LMDB takes none: its
    `mdb_env_set_mapsize` returns while another process holds a write txn
    (`OBS_SET_MAPSIZE_OTHER_PROCESS_WRITER`; D-023). The size is
    `meta.map_size` of the newest snapshot for `0`
    (`OBS_SET_MAPSIZE_ZERO_ADOPTS`), else the requested size, then raised to
    `(last_pg + 1) · psize` (checked arithmetic; overflow is `Invalid`). Above
    `MAX_MAP_SIZE` a requested size is `Io(InvalidInput)` and an adopted one
    `MdbError::Invalid`. The new size is published through the backing's
    grow-only mappings (below); a smaller size lowers only the logical size.
    With map growth on, a non-zero size sets the ceiling instead (above).
  - **Mapping strategy (amended M1.4, ADR-0004 D4/OQ2 — approved; amended by
    ADR-0023 amendment 15).** The read mmap covers `max(map_size, file length)`
    from open. A mapping is **never remapped in place**: when `resize` needs
    more than the current mapping, a new mapping of `max(new size, 2 × current
    length)` bytes is added (retried at exactly the new size on `ENOMEM`) and
    published with the new logical size, the decision and the publication
    made under the backing's regions mutex (so a reader raising the size,
    ADR-0036, is serialized with every growth); every earlier mapping stays mapped
    until the env closes, so no borrow is ever invalidated, and the retained
    address space stays below twice the largest mapping. Within a mapping,
    file growth happens *underneath* the `MAP_SHARED` mapping via the commit's
    positioned writes. Pages beyond EOF are mapped but never dereferenced: a
    committed meta only references pages made durable before it (SPEC 06
    REC-7/REC-14), and the writer reads its own new pages from the dirty set,
    never the map (SPEC 04 TXN-38). *(Supersedes the M1.2 map-the-file-length
    wording; the earlier "grows … and remaps" plan is retired.)*
  - **`map_size` value leniency vs heed (D-006, APPROVED).** heed rejects a
    `map_size` that is not a multiple of the **OS** page size; ZeroDB does not
    (its DB page size is independent of the OS page size, §0), so it accepts any
    `map_size ≥ 2·psize` — the kernel rounds the mapping length internally, and
    the reported `map_size`/`MapFull` boundary use the exact configured value.
    Unobservable to consumers, which always clamp before the call (SPEC 00
    row 3). See `docs/LMDB-COMPATIBILITY.md#behavior-differences` D-006 (approved 2026-07-16 via ADR-0004
    OQ2).
- **Allocation.** New pages are taken first from the GC DB (SPEC 05; where a
  reader still pins them, from end-of-file), otherwise by bumping `last_pg`.
  A single-page allocation needs one free page; an `N`-page overflow run needs
  `N` contiguous pages.
- **MAP_FULL condition.** Let `map_pages = map_size / psize` (the number of pages
  the map can hold; valid page numbers are `0 .. map_pages − 1`). Allocating a run
  of `n` pages by extending the file hands out `[next_pgno .. next_pgno + n)` and
  would make the new high-water `next_pgno + n`. If the GC DB cannot satisfy the
  request from already-allocated free pages **and**
  `next_pgno + n > map_pages` (the run would **end past** the map), the write fails
  (with map growth on, `map_size` here is the ceiling, and a run past the
  logical size but within the ceiling grows the map instead, SPEC 04 TXN-75)
  with `MdbError::MapFull` (SPEC 00 row 55 → heed `MdbError::MapFull` →
  `MaxDatabaseSizeReached`). The txn aborts cleanly with no partial state.
  Equivalently: the last page of the run, `next_pgno + n − 1`, must be
  `≤ map_pages − 1`; a request whose last page would be `map_pages` (one past the
  end) is rejected. (SPEC 05 GC-17 states the same boundary for the allocator.)
  - **Worked boundary (map_size 1 MiB, psize 4096).** `map_pages = 1048576 / 4096
    = 256`, so valid pages are `0..255`. With `next_pgno = 256` (pages 0..255 all
    allocated), a single-page allocation (`n = 1`) has `next_pgno + n = 257 > 256`
    → **`MapFull`**. The last usable data page is `pgno 255`; requesting `pgno 256`
    fails. (A run allocated earlier, e.g. `next_pgno = 254, n = 2`, gives pages
    254,255 with `254 + 2 = 256 ≤ 256` → **allowed**, exactly filling the map.)
- **real_disk_size** (SPEC 00 row 18) = actual on-disk file length (`fstat`),
  `= (last_pg + 1) * psize` for a freshly grown file. **non_free_pages_size**
  (SPEC 00 row 19; definition amended 2026-09-29, SPEC 05 GC-23) = the sum of
  `(branch + leaf + overflow pages) × psize` over the main DB and every named
  DB's DBRecord — heed's definition, computed from ZeroDB's own catalog
  records. It excludes meta, GC-tree and free pages and is independent of the
  file length (the original `real_disk_size − free-page count × psize` formula
  was retired: it misreported under `WRITE_MAP` and walked the whole GC tree
  per call).

---

## §9 — Alignment guarantees (summary)

- The common header's `pgno`/`txnid` (`u64`) sit at page-relative offsets 0 and
  8; because a page starts on a `psize`-aligned mmap boundary and `psize ≥ 4096`,
  these are 8-byte aligned in practice — but code MUST still use unaligned
  accessors (§0), never `#[repr(C)]` casts.
- The node-pointer array is `u16` at a 2-byte-aligned body position (body starts
  at offset 32).
- Cell (node) contents are only **2-byte** aligned. `child_pgno` (u64) and
  `dsize` (u32) inside cells are read with `read_unaligned`. This is the primary
  reason `#[repr(C)]` casting is forbidden here (CONTRIBUTING.md).
- Phase 3.6 (hannoy) will add an *opt-in* value-alignment table type; the Phase
  1 B+tree makes **no** value-alignment promise beyond 2-byte cell alignment.

---

## §10 — DUPSORT format hooks (reserved — D-004; Phase 2.8 **parked**)

No consumer uses duplicates (SPEC 00 §B.1, D-004). A staged DUPSORT
implementation was built, reviewed and **parked on 2026-07-20**
(the scope rule, CONTRIBUTING.md rule 6) — the engine-side work is not merged;
only the oracle observation pins landed (`zerodb-oracle/tests/lmdb_observations/dup_pin_semantics.rs`
/ `dup_pin_ffi.rs`, SPEC 03 §12.1). The format still reserves, but does not
implement:

- Leaf-node flags `F_DUPDATA` (0x04) and `F_SUBDATA` (0x02) combined → the leaf
  value is either an **embedded sub-page** (`P_SUBP`, small dup sets packed in
  the leaf's value area) or a **sub-tree** DBRecord (large dup sets, own B+tree
  of the duplicate values). SPEC 03 §12 owns the sub-tree algorithms.
- Page flag `P_LEAF2` (0x20) + `leaf2_ksize` (header offset 28; DBRecord offset
  44) → DUPFIXED packed-key leaves (no per-key node headers; keys contiguous,
  `LEAF2KEY(p,i) = body + i*leaf2_ksize`).
- DBRecord.flags (offset 42) → persistent `DUP_SORT`/`DUP_FIXED`/… bits.

All these fields MUST be zero and the flags MUST never be set; the decoder
MUST reject a page that sets them (defensive; today it does:
`PageError::ReservedFlagSet` for `P_LEAF2`/`P_SUBP`, `ReservedFieldNonZero`
for `leaf2_ksize`, and the leaf-cell flag mask `LEAF_FLAGS_PHASE1_MASK` for
`F_DUPDATA`). Cross-reference SPEC 01 Table 2 (all DB flags WON'T, parked) and
SPEC 03 §12.

---

## §11 — Cross-reference index (layout → SPEC 01 flag/behavior)

| Layout element | Implements / enables | SPEC 01 ref |
|----------------|----------------------|-------------|
| Meta double buffer + `meta_crc` (§3.2/§3.3) | torn-meta recovery; `PREV_SNAPSHOT` older-meta open | §S5, Table 1 `MDB_PREVSNAPSHOT` |
| `env_flags` reserved (meta §3) | durability flags are runtime, not persisted (Phase 1) | §S6 |
| BIGDATA + overflow run (§4.2/§5) | large values (roaring bitmaps, vectors); `put_reserved` target | §S3, Table 3 `MDB_RESERVE` |
| `max_node_size` inline rule (§4.2) | where value bytes live (map vs overflow); interacts with `WRITE_MAP` | §S7 |
| `MAX_KEY_SIZE = 511`, empty-key invalid (§1) | `BadValSize` bounds | §S4 |
| `MAX_DATA_SIZE` (§1) | `BadValSize` on oversized value | §S4 |
| Catalog `F_SUBDATA` entries + DBRecord.flags (§6) | `mdb_dbi_open` precedence, `Incompatible`/`DbsFull` | §S8, Table 2 |
| GC DB tree pages (§7) | `non_free_pages_size` native walk | Table 1 note; SPEC 00 row 19 |
| Reserved DUP hooks (§10) | all DUPSORT/DUPFIXED/DatabaseFlags | Table 2, Table 3 dup rows |
| `checksum` header field (§2) | Phase 3.9 data-page checksums | (Phase 3.9) |
| `txnid` writer stamp (§2) | Phase 3.10 incremental page shipping | (Phase 3.10) |
