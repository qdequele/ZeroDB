//! On-disk page formats — the byte-level codec for ZeroDB.
//!
//! This module implements [SPEC 02](../../../../docs/SPEC/02-pages.md) exactly:
//! the common 32-byte page header, meta pages (with the mandatory CRC32C), the
//! branch/leaf node-pointer-array + cell-heap layout, overflow runs, and the
//! file-geometry helpers. It is the sole source of truth for how bytes are laid
//! out; the B+tree algorithms that consume these layouts live in `super` /
//! SPEC 03.
//!
//! # Conventions (SPEC 02 §0)
//!
//! - **Little-endian only** for every engine integer field. The one exception
//!   is the GC-DB key, which is big-endian (SPEC 05); see
//!   [`geometry::gc_key_encode`].
//! - **No `#[repr(C)]` casts of unaligned data.** All fields are read/written by
//!   explicit offset through `raw`. The field readers in
//!   `raw` are unchecked `read_unaligned` behind the validated-view contract
//!   (`#[allow(unsafe_code)]` on that one module); the rest of this module is
//!   safe code.
//! - **Body-relative offsets:** intra-page offsets (`lower`, `upper`, node
//!   pointers) are measured from the first byte after the header (absolute
//!   offset [`HEADER_SIZE`]).
//! - **Runtime page size** `psize`, a power of two in `[4096, 65536]`, chosen at
//!   env creation and stored in the meta page.

mod crc32c;
pub mod geometry;
mod header;
// Sanctioned `unsafe` home (unsafe policy: mmap access in
// `zerodb-core::page`): the page-bounded view of the map (ADR-0021
// amendment 1).
#[allow(unsafe_code)]
mod map;
pub mod meta;
mod overflow;
// Sanctioned `unsafe` home (unsafe policy: page casting in
// `zerodb-core::page`): the unchecked little-endian field readers used by the
// validated/trusted view accessors.
#[allow(unsafe_code)]
mod raw;
mod resident;
mod tree;
// ADR-0014: declares the one `unsafe fn` that opts an env out of cell
// validation; it contains no unsafe operation.
mod trust;

pub use crc32c::{crc32c, crc32c_concat};
pub(crate) use header::read_flags;
pub(crate) use header::read_page_txnid;
pub use header::{CommonHeader, PageRef};
pub use map::MapPages;
pub use meta::{
    meta_annex_cap, select as select_meta, DBRecord, MetaChoice, MetaPage, MetaValidity,
    DBRECORD_LEN,
};
pub use overflow::{write_overflow_head, OverflowRef};
pub use resident::{Residency, UnitSource};
pub(crate) use tree::{
    copy_tree_page, even, BIGDATA_VALUE_LEN, BRANCH_NODE_HEADER, LEAF_NODE_HEADER,
};
pub use tree::{BranchMut, BranchRef, LeafMut, LeafRef, LeafValue};
pub use trust::FileTrust;

// ---------------------------------------------------------------------------
// §1 — Constants
// ---------------------------------------------------------------------------

/// File identifier, ASCII `"ZDB1"`. Stored as a byte array (endianness-free).
pub const MAGIC: [u8; 4] = *b"ZDB1";

/// On-disk format version. Bumped only on an incompatible change (ADR-0002
/// §D8). Version 2 (ADR-0022): the meta free-list annex — `fl_count` at
/// offset 168, `meta_crc` moved to 172 with split coverage, annex ids at 176.
/// Version 3 (ADR-0037): 16-byte GC keys `BE(txnid) ‖ BE(seq)`, every GC
/// record inline and at most [`geometry::gc_chunk_cap`] ids long.
pub const FORMAT_VERSION: u32 = 3;

/// Size of the common page header, in bytes.
pub const HEADER_SIZE: usize = 32;

/// Sentinel page number meaning "no page" (empty tree / end of chain).
pub const PGNO_INVALID: u64 = 0xFFFF_FFFF_FFFF_FFFF;

/// Fixed page number of meta slot A.
pub const META_A_PGNO: u64 = 0;

/// Fixed page number of meta slot B.
pub const META_B_PGNO: u64 = 1;

/// Lowest page number a tree/overflow page may occupy.
pub const FIRST_DATA_PGNO: u64 = 2;

/// Maximum key length, in bytes (LMDB parity, SPEC 01 §S4). An empty key
/// (length 0) is invalid for leaf/user keys.
pub const MAX_KEY_SIZE: usize = 511;

/// Maximum value length, in bytes (~4 GiB); matches LMDB `MAXDATASIZE`.
pub const MAX_DATA_SIZE: u32 = u32::MAX;

/// Maximum named-DB name length (a catalog key; equals [`MAX_KEY_SIZE`]).
pub const MAX_DB_NAME: usize = 511;

/// Fill threshold in permille (25.0 %): below this a page is a merge/borrow
/// candidate (SPEC 03).
pub const FILL_THRESHOLD_PERMILLE: u32 = 250;

/// Minimum entries a non-root leaf may hold after a delete.
pub const MIN_KEYS_LEAF: usize = 1;

/// Minimum children a non-root branch may hold.
pub const MIN_KEYS_BRANCH: usize = 2;

/// Number of leading bytes of a meta page covered by its CRC, before the
/// free-list annex ids (SPEC 02 §3.3, ADR-0022: the full
/// coverage is `[0, META_CONTENT_LEN) ∪ [META_ANNEX_OFF, … + 8·fl_count)`).
pub const META_CONTENT_LEN: usize = 172;

/// Absolute byte offset of the meta free-list annex ids (SPEC 02 §3,
/// ADR-0022). The annex capacity is `(psize - META_ANNEX_OFF) / 8` ids.
pub const META_ANNEX_OFF: usize = 176;

/// Smallest permitted page size, in bytes.
pub const MIN_PAGE_SIZE: u32 = 4096;

/// Largest permitted page size, in bytes.
pub const MAX_PAGE_SIZE: u32 = 65536;

// ---------------------------------------------------------------------------
// Page-type flags (§1). A page has exactly one of the first four structural
// bits set.
// ---------------------------------------------------------------------------

/// Leaf page: key → value entries.
pub const P_LEAF: u16 = 0x0001;
/// Branch (internal) page: separator key → child pgno.
pub const P_BRANCH: u16 = 0x0002;
/// Overflow page: head of a contiguous run holding one large value.
pub const P_OVERFLOW: u16 = 0x0004;
/// Meta page (slots 0 and 1 only).
pub const P_META: u16 = 0x0008;
/// **Reserved for DUPFIXED** — packed-key leaf. Never set today.
pub const P_LEAF2: u16 = 0x0020;
/// **Reserved for DUPSORT** — embedded sub-page. Never set today.
pub const P_SUBP: u16 = 0x0040;

/// Mask of the four structural page-type bits.
pub const STRUCTURAL_MASK: u16 = P_LEAF | P_BRANCH | P_OVERFLOW | P_META;

// ---------------------------------------------------------------------------
// Leaf-node flags (§4.2).
// ---------------------------------------------------------------------------

/// Value is stored on an overflow run; the leaf cell's value area is the 8-byte
/// head pgno of the run. `dsize` still holds the true logical value length.
pub const F_BIGDATA: u16 = 0x0001;
/// Leaf value is a 48-byte sub-DB [`DBRecord`] (a named-DB catalog entry).
pub const F_SUBDATA: u16 = 0x0002;
/// **Reserved for DUPSORT** — value is a DUPSORT sub-page/sub-tree
/// (unsupported, see docs/LMDB-COMPATIBILITY.md).
pub const F_DUPDATA: u16 = 0x0004;

/// Mask of leaf-node flags that are valid to *see set* today. `F_DUPDATA`
/// and all higher bits are rejected by the leaf decoder (SPEC 02 §10).
pub const LEAF_FLAGS_PHASE1_MASK: u16 = F_BIGDATA | F_SUBDATA;

// ---------------------------------------------------------------------------
// Page-type classification
// ---------------------------------------------------------------------------

/// The structural type of a page, derived from its `flags` field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageType {
    /// Leaf page ([`P_LEAF`]).
    Leaf,
    /// Branch page ([`P_BRANCH`]).
    Branch,
    /// Overflow head page ([`P_OVERFLOW`]).
    Overflow,
    /// Meta page ([`P_META`]).
    Meta,
}

/// Classify a `flags` field into a [`PageType`], enforcing the current rule:
/// exactly one structural bit set and no reserved bit (including the DUPSORT/DUPFIXED
/// `P_LEAF2`/`P_SUBP` hooks) set (SPEC 02 §1, §10).
///
/// # Errors
///
/// - [`PageError::NoPageType`] if no structural bit is set.
/// - [`PageError::MultiplePageTypes`] if more than one structural bit is set.
/// - [`PageError::ReservedFlagSet`] if any non-structural bit is set.
pub fn page_type_of(flags: u16) -> Result<PageType, PageError> {
    let structural = flags & STRUCTURAL_MASK;
    if flags & !STRUCTURAL_MASK != 0 {
        return Err(PageError::ReservedFlagSet { flags });
    }
    match structural {
        0 => Err(PageError::NoPageType { flags }),
        P_LEAF => Ok(PageType::Leaf),
        P_BRANCH => Ok(PageType::Branch),
        P_OVERFLOW => Ok(PageType::Overflow),
        P_META => Ok(PageType::Meta),
        _ => Err(PageError::MultiplePageTypes { flags }),
    }
}

// ---------------------------------------------------------------------------
// Error taxonomy
// ---------------------------------------------------------------------------

/// Errors produced while decoding or validating a page.
///
/// Every fallible decode path returns one of these rather than panicking, so
/// that untrusted bytes (a corrupt or truncated file, or fuzz input) can never
/// crash the decoder.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PageError {
    /// The provided page size is not a power of two in `[4096, 65536]`.
    #[error("invalid page size {0}: must be a power of two in [4096, 65536]")]
    InvalidPageSize(u32),

    /// The backing buffer is smaller than one page.
    #[error("buffer of {got} bytes is smaller than the page size {psize}")]
    BufferTooSmall {
        /// Bytes available in the buffer.
        got: usize,
        /// Required page size.
        psize: usize,
    },

    /// No structural page-type bit is set in `flags`.
    #[error("no page-type bit set in flags {flags:#06x}")]
    NoPageType {
        /// The offending flags value.
        flags: u16,
    },

    /// More than one structural page-type bit is set.
    #[error("multiple page-type bits set in flags {flags:#06x}")]
    MultiplePageTypes {
        /// The offending flags value.
        flags: u16,
    },

    /// A reserved flag bit (including the DUPSORT/DUPFIXED hooks) is set.
    #[error("reserved flag bit set in flags {flags:#06x}")]
    ReservedFlagSet {
        /// The offending flags value.
        flags: u16,
    },

    /// A page was decoded as the wrong type (e.g. a leaf parser on a branch).
    #[error("expected {expected:?} page, found {found:?}")]
    WrongPageType {
        /// The type the caller asked for.
        expected: PageType,
        /// The type actually present.
        found: PageType,
    },

    /// A reserved header/body field that must currently be zero was non-zero.
    #[error("reserved field {field} must be zero, found {value:#x}")]
    ReservedFieldNonZero {
        /// A short name of the field.
        field: &'static str,
        /// The non-zero value observed.
        value: u64,
    },

    /// The free-space bounds (`lower`/`upper`) are inconsistent.
    #[error("bad free-space bounds: lower={lower}, upper={upper}, body_size={body_size}")]
    BadBounds {
        /// End of the node-pointer array (body-relative).
        lower: u16,
        /// Start of the cell heap (body-relative).
        upper: u16,
        /// Usable body size, `psize - HEADER_SIZE`.
        body_size: usize,
    },

    /// A node pointer or cell extends outside the page body.
    #[error(
        "cell out of bounds at body offset {offset}: needs {needed} bytes, body_size={body_size}"
    )]
    CellOutOfBounds {
        /// Body-relative offset of the cell.
        offset: usize,
        /// Bytes the cell needs from that offset.
        needed: usize,
        /// Usable body size.
        body_size: usize,
    },

    /// A key length is out of the valid range for its context.
    #[error("bad key size {ksize} (valid range for this context is documented in SPEC 02)")]
    BadKeySize {
        /// The offending key size.
        ksize: usize,
    },

    /// A value length exceeds [`MAX_DATA_SIZE`].
    #[error("value size {0} exceeds MAX_DATA_SIZE")]
    BadValueSize(u64),

    /// An overflow run declares fewer than one page.
    #[error("overflow run must span at least 1 page, found {0}")]
    BadOverflowRun(u32),

    /// The page did not fit the requested insertion (page-full).
    #[error("page full: need {needed} bytes, have {available} free")]
    PageFull {
        /// Bytes required (cell + pointer slot).
        needed: usize,
        /// Free bytes available.
        available: usize,
    },

    /// A branch page decodes with zero children. A well-formed branch always
    /// holds at least one child (SPEC 02 §4.1, SPEC 03 INV-8), so this is
    /// structural corruption; rejecting it at decode keeps `child_pgno(0)`
    /// total for every constructed view.
    #[error("branch page has zero children (a branch always holds >= 1 child)")]
    EmptyBranch,

    /// A page number lies beyond the transaction snapshot's committed
    /// high-water (`last_pg`). Bytes past the high-water may be unbacked by
    /// the file even though the mapping covers them (the map spans the full
    /// `map_size`), so dereferencing them could fault; a corrupt/hostile
    /// reference is refused with this typed error instead (SPEC 06 REC-14).
    #[error("page {pgno} beyond the snapshot high-water last_pg={last_pg}")]
    PageOutOfBounds {
        /// The out-of-bounds page number.
        pgno: u64,
        /// The snapshot's committed high-water.
        last_pg: u64,
    },

    /// A tree descent ran deeper than the tree's recorded depth: a cycle or
    /// a corrupt `depth` (SPEC 03 INV-7). Refused instead of looping.
    #[error("tree descent deeper than the recorded depth (cycle or corrupt depth)")]
    TreeTooDeep,

    /// A page of a region filled on demand (ADR-0050) could not be made
    /// resident: its fetch failed. Not corruption; a later read may succeed.
    #[error("page {pgno} could not be fetched: {kind}")]
    FetchFailed {
        /// The first page of the read that needed the fetch.
        pgno: u64,
        /// The kind of the fetch error.
        kind: std::io::ErrorKind,
    },

    /// A tree page (leaf or branch) was expected; the page has another type.
    #[error("expected a leaf or branch page, found {found:?}")]
    NotATreePage {
        /// The page type actually found.
        found: PageType,
    },
}
