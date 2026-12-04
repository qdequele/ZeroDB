//! Database statistics in heed's shape (design 05 N3).

/// A database's tree statistics, with heed's fields.
///
/// ZeroDB's own [`zerodb::DatabaseStat`] has no page size, so the typed layer
/// takes it from the transaction. The page counts are ZeroDB's, not LMDB's:
/// the same data can use another number of pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseStat {
    /// The size of a page, in bytes. It is the same for all databases.
    pub page_size: u32,
    /// The depth (height) of the B-tree.
    pub depth: u32,
    /// The number of internal (non-leaf) pages.
    pub branch_pages: usize,
    /// The number of leaf pages.
    pub leaf_pages: usize,
    /// The number of overflow pages.
    pub overflow_pages: usize,
    /// The number of entries.
    pub entries: usize,
}

impl DatabaseStat {
    pub(crate) fn from_native(stat: zerodb::DatabaseStat, page_size: u32) -> DatabaseStat {
        // Page and entry counts fit in `usize` on the 64-bit targets ZeroDB
        // supports.
        let count = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        DatabaseStat {
            page_size,
            depth: u32::from(stat.depth),
            branch_pages: count(stat.branch_pages),
            leaf_pages: count(stat.leaf_pages),
            overflow_pages: count(stat.overflow_pages),
            entries: count(stat.entries),
        }
    }

    /// The bytes of the pages this database uses, free pages excluded.
    #[must_use]
    pub fn non_free_page_size(&self) -> usize {
        (self.leaf_pages + self.branch_pages + self.overflow_pages) * self.page_size as usize
    }
}
