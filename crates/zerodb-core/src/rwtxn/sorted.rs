//! Sorted-run append (SPEC 03 §6.7, ADR-0054): puts of a run whose keys
//! sort after the tree's last key are appended at the right edge of the
//! tree from one held root-to-leaf path, without a descent per put.

use super::spill::SPILL_NEED;
use super::*;

/// A run of puts into one database (SPEC 03 §6.7, ADR-0054), from
/// [`Database::sorted_writer`].
///
/// Each [`put`](SortedWriter::put) has the semantics of
/// [`Database::put`]: it inserts or replaces, and nothing is refused for
/// being out of order. A key that sorts strictly after the tree's last key
/// is appended at the right edge of the tree with `APPEND`'s layout, from a
/// right-spine path the writer holds between puts. Any other key goes
/// through the ordinary put.
///
/// The writer borrows the transaction mutably for its whole life, so no
/// other operation can change the tree while it holds the path: the path is
/// verified once when the writer starts appending, then trusted. Dropping
/// the writer ends the run; there is nothing to flush, since every put has
/// already updated the tree.
pub struct SortedWriter<'t, 'env> {
    txn: &'t mut RwTxn<'env>,
    tree: TreeId,
    /// The tree's last key, once read; `None` before the first read or when
    /// the tree is empty (`last_known` tells the two apart).
    last: Vec<u8>,
    /// Whether `last` holds the tree's last key (or, with an empty `last`,
    /// that the tree is empty).
    last_known: bool,
    /// While appending: the right-spine path, every frame dirty in this txn,
    /// the leaf frame on the last cell.
    path: Path,
    /// Whether `path` is held (append mode).
    appending: bool,
}

impl Database {
    /// Start a run of puts into this database (SPEC 03 §6.7, ADR-0054). See
    /// [`SortedWriter`]. Beyond LMDB: a caller that does not use it sees no
    /// change.
    ///
    /// # Errors
    ///
    /// As [`Database::put`] for a poisoned txn or a stale handle.
    pub fn sorted_writer<'t, 'env>(
        &self,
        txn: &'t mut RwTxn<'env>,
    ) -> Result<SortedWriter<'t, 'env>> {
        let tree = txn.ensure_open(self)?;
        Ok(SortedWriter {
            txn,
            tree,
            last: Vec::new(),
            last_known: false,
            path: Path::new(),
            appending: false,
        })
    }

    /// Put every entry of `entries`, in order, with the semantics of
    /// [`Database::put`] (SPEC 03 §6.7, ADR-0054). Entries whose keys sort
    /// strictly after the tree's last key are appended at the right edge of
    /// the tree without a descent; the others go through the ordinary put.
    /// Stops at the first error and returns it; the entries before it stay
    /// applied, as with a loop of `put`.
    ///
    /// # Errors
    ///
    /// As [`Database::put`].
    pub fn put_sorted<'e, I>(&self, txn: &mut RwTxn<'_>, entries: I) -> Result<()>
    where
        I: IntoIterator<Item = (&'e [u8], &'e [u8])>,
    {
        let mut w = self.sorted_writer(txn)?;
        for (k, v) in entries {
            w.put(k, v)?;
        }
        Ok(())
    }
}

impl SortedWriter<'_, '_> {
    /// Insert or replace `key`, as [`Database::put`] does.
    ///
    /// # Errors
    ///
    /// As [`Database::put`]: [`MdbError::BadValSize`] (the tree is left as it
    /// was), [`MdbError::MapFull`] (which poisons the txn, as in `put`), and
    /// [`MdbError::BadTxn`] once the txn is poisoned.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.txn.guard_ok()?;
        if key.is_empty() || key.len() > MAX_KEY_SIZE {
            return Err(Error::Mdb(MdbError::BadValSize));
        }
        if value.len() as u64 > MAX_DATA_SIZE as u64 {
            return Err(Error::Mdb(MdbError::BadValSize));
        }
        if self.appending {
            // The run stops holding its path before a spill, which writes
            // dirty frames out and may take the path's pages (SPEC 04
            // TXN-69); the next append re-takes the spine.
            let spill_due = self.txn.dirty.pages() + SPILL_NEED > self.txn.dirty_limit;
            if !spill_due && self.after_last(key) {
                return self.append(key, value);
            }
            self.stop_appending();
        }
        // The entry point of an ordinary put (SPEC 04 TXN-68).
        self.txn.maybe_spill()?;
        if !self.last_known {
            self.read_last()?;
        }
        if self.after_last(key) {
            self.start_appending(key, value)
        } else {
            // A key at or before the tree's last key leaves the last key as
            // it is: an ordinary put, the finger included.
            self.txn
                .put_tree(self.tree, key, PutFlags::EMPTY, ValSrc::Val(value))
                .map(|_| ())
        }
    }

    /// Whether `key` sorts strictly after the tree's last key, which must be
    /// known. Every key does on an empty tree.
    fn after_last(&self, key: &[u8]) -> bool {
        debug_assert!(self.last_known);
        self.last.is_empty()
            || self.txn.tree_comparator(self.tree).compare(key, &self.last) == Ordering::Greater
    }

    /// Read the tree's last key into `self.last` (empty for an empty tree).
    fn read_last(&mut self) -> Result<()> {
        self.last.clear();
        let rec = *self.txn.record(self.tree);
        if rec.root != PGNO_INVALID {
            let mut path = std::mem::take(&mut self.path);
            let res = self.txn.rightmost_path_into(self.tree, &[], &mut path);
            let leaf = path.last().copied();
            self.path = path;
            res?;
            let (lpg, ki) = leaf.ok_or(Error::Mdb(MdbError::Invalid))?;
            let txn = &*self.txn;
            match node_view(txn.source(), txn.psize, lpg, Some(&txn.validated))
                .map_err(map_page_err)?
            {
                NodeView::Leaf(l) => self.last.extend_from_slice(l.key(ki)),
                NodeView::Branch(_) => return Err(Error::Mdb(MdbError::Invalid)),
            }
        }
        self.last_known = true;
        Ok(())
    }

    /// Enter append mode with the first entry past the last key: take the
    /// right spine (copying it on write, §5.3) and insert as an `APPEND` put
    /// does. On an empty tree the first leaf is allocated (§9).
    fn start_appending(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let tree = self.tree;
        // The run's appends change the right spine: a finger on this tree
        // would no longer name it.
        self.txn.finger_invalidate(tree);
        if self.txn.record(tree).root == PGNO_INVALID {
            match self.txn.insert_first(tree, key, ValSrc::Val(value), 0) {
                Ok(_) => sat_add(&mut self.txn.record_mut(tree).entries, 1),
                Err(e) => {
                    self.txn.errored = true;
                    return Err(e);
                }
            }
            self.path.clear();
            self.path.push((self.txn.record(tree).root, 0));
        } else {
            let mut path = std::mem::take(&mut self.path);
            let res = (|| {
                let owned = self
                    .txn
                    .rightmost_path_into(tree, key, &mut path)?
                    .ok_or(Error::Mdb(MdbError::Invalid))?;
                // The same insert as an APPEND put (§6.3), split policy
                // included.
                self.txn
                    .append_apply(tree, &mut path, owned, key, ValSrc::Val(value))?;
                Ok::<_, Error>(())
            })();
            self.path = path;
            if let Err(e) = res {
                // `rightmost_path_into` only reads; a failure after it is a
                // mid-mutation failure, as in `append_tree`.
                self.txn.errored = true;
                return Err(e);
            }
            self.fix_path_after_insert();
        }
        self.set_last(key);
        self.appending = true;
        #[cfg(debug_assertions)]
        self.shadow_check(key);
        Ok(())
    }

    /// Append one entry past the last key on the held path (SPEC 03 §6.7).
    fn append(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let tree = self.tree;
        let (_, ki) = *self.path.last().expect("append mode holds a path");
        let slot = ki + 1;
        let leaves = self.txn.record(tree).leaf_pages;
        let res =
            self.txn
                .insert_into_leaf(tree, &mut self.path, slot, key, ValSrc::Val(value), true, 0);
        if let Err(e) = res {
            self.appending = false;
            self.txn.errored = true;
            return Err(e);
        }
        let rec = self.txn.record_mut(tree);
        sat_add(&mut rec.entries, 1);
        if rec.leaf_pages == leaves {
            // No split: the cell is at `slot` of the same leaf. A split
            // already moved the leaf frame to the new right page
            // ([`RwTxn::rise_leaf_split`]).
            self.path.last_mut().expect("non-empty path").1 = slot;
        }
        self.fix_path_after_insert();
        self.set_last(key);
        #[cfg(debug_assertions)]
        self.shadow_check(key);
        Ok(())
    }

    /// After an insert at the end of the right spine: a root split grew the
    /// tree by one level without adding the new root to the path
    /// ([`RwTxn::rise_leaf_split`]); add it, on its last child.
    fn fix_path_after_insert(&mut self) {
        let rec = *self.txn.record(self.tree);
        if rec.depth as usize == self.path.len() + 1 {
            let frame = self.txn.dirty.bytes(rec.root).expect("new root is dirty");
            let n = BranchRef::new_prevalidated(frame, self.txn.psize)
                .map(|b| b.num_keys())
                .expect("new root is a branch");
            self.path.insert(0, (rec.root, n - 1));
        }
        debug_assert_eq!(rec.depth as usize, self.path.len(), "path spans the tree");
    }

    fn set_last(&mut self, key: &[u8]) {
        self.last.clear();
        self.last.extend_from_slice(key);
        self.last_known = true;
    }

    /// Leave append mode. On a sequential-writes tree, the held spine
    /// becomes the tree's finger (§6.6 F2), so ordinary puts that follow keep
    /// the fast path.
    fn stop_appending(&mut self) {
        if !self.appending {
            return;
        }
        self.appending = false;
        if self.txn.seq_writes_on(self.tree) && !self.txn.errored {
            let rec = *self.txn.record(self.tree);
            let path = std::mem::take(&mut self.path);
            self.txn.finger_consider(self.tree, &path, &rec);
            self.path = path;
        }
    }

    /// Debug-build cross-check (SPEC 03 §6.7): the held path must equal a
    /// fresh descent for the key just appended, which must be found there.
    #[cfg(debug_assertions)]
    fn shadow_check(&self, key: &[u8]) {
        let (fresh, found) = self
            .txn
            .search_path(self.tree, key)
            .expect("sorted-run shadow re-descent failed");
        assert!(found, "appended key missing");
        assert_eq!(
            fresh.as_slice(),
            self.path.as_slice(),
            "sorted-run path diverges from a fresh descent"
        );
        assert!(
            self.path.iter().all(|&(pg, _)| self.txn.dirty.contains(pg)),
            "sorted-run path holds a page that is not dirty"
        );
    }
}

impl Drop for SortedWriter<'_, '_> {
    fn drop(&mut self) {
        self.stop_appending();
    }
}
