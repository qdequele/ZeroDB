//! The leaf finger (SPEC 03 §6.6, ADR-0015, ADR-0053): puts of a sorted
//! stream reuse the cached descent to the leaf of the previous put instead of
//! searching from the root.

use super::*;

/// One tree's **leaf finger** (SPEC 03 §6.6): the full root-to-leaf descent
/// path of the tree's last put that went through the descent and did not
/// split. The leaf may be anywhere in the tree. Every branch frame's `ki` names
/// the child the path takes; the leaf frame's `ki` is **not** trusted at use
/// time (the slot is recomputed from the live leaf). Valid only while every
/// page on the path is dirty in this txn — so a hit needs no COW — which
/// [`RwTxn::finger_spine`] re-verifies at use time, never assumes from
/// establishment.
///
/// On the right spine this is PostgreSQL 11 nbtree's rightmost-leaf fastpath
/// (commit `2b272734`) transplanted to the write txn. Elsewhere it serves the
/// puts of a sorted stream into a populated tree, which land in the same leaf
/// until they pass its last key. LMDB has no equivalent technique to mirror
/// here — `mdb_put` initializes a fresh cursor per call and even `MDB_APPEND`
/// re-descends via `mdb_cursor_last` — so this is a deliberate departure from
/// LMDB's technique (the observable put semantics are unchanged).
pub(super) struct Finger {
    pub(super) tree: TreeId,
    /// The cached descent; meaningful only while `live`. Kept when the finger
    /// dies so that re-establishing it reuses the allocation.
    pub(super) path: Path,
    /// Whether `path` is a finger the next put may test. A dead entry only
    /// carries the back-off state and the buffer.
    pub(super) live: bool,
    /// Whether the finger served a hit since it was last established.
    pub(super) hit: bool,
    /// Establishments to skip after a miss that came before any hit: 0 after
    /// a hit, then 1, 2, 4 … up to [`FINGER_MAX_BACKOFF`] on each further
    /// such miss.
    pub(super) backoff: u32,
    /// Establishments still to skip before the next attempt.
    pub(super) skip: u32,
}

/// The longest back-off (SPEC 03 §6.6 F2): when puts arrive in no order, the
/// finger is tried again once every this many establishment attempts, so its
/// cost stays small, and a sorted stream that starts later has at most this
/// many attempts skipped before the finger is set again.
pub(super) const FINGER_MAX_BACKOFF: u32 = 64;

impl<'env> RwTxn<'env> {
    /// Index of `tree`'s entry in the table, live or not.
    pub(super) fn finger_pos(&self, tree: TreeId) -> Option<usize> {
        work!(self).fingers.iter().position(|f| f.tree == tree)
    }

    /// Drop `tree`'s finger (SPEC 03 §6.6 F3). Called at the head of every
    /// structural mutation of `tree` that does not itself re-prove the
    /// finger: point deletes, `delete_range`'s splices and settle pass,
    /// `clear`/`drop` — and by the put path on any fast-path miss, whose
    /// descent then re-establishes it ([`RwTxn::finger_consider`]).
    #[inline(always)]
    pub(super) fn finger_invalidate(&mut self, tree: TreeId) {
        // The table is empty for every tree with the setting off (ADR-0015):
        // one load and a branch, the body out of line.
        if !work_mut!(self).fingers.is_empty() {
            self.finger_invalidate_slow(tree);
        }
    }

    /// A structural change is no sign that the puts lost their order, so the
    /// entry and its back-off state stay; only the finger dies.
    #[inline(never)]
    pub(super) fn finger_invalidate_slow(&mut self, tree: TreeId) {
        for f in &mut work_mut!(self).fingers {
            if f.tree == tree {
                f.live = false;
            }
        }
    }

    /// Ownership-change hook (SPEC 03 §6.6 F3, the load-bearing one): a page
    /// freed into the loose list can be re-served by `allocate` to ANOTHER
    /// tree while staying dirty, so a finger naming it would still pass every
    /// per-frame check — under the wrong tree. Dropping every finger that
    /// names a freed page (`head .. head + n`) makes that reuse hazard
    /// impossible by construction, not by call-site audit. (Normally
    /// unreachable: a finger page is live in its tree, so only an op on that
    /// tree frees it, and every such op invalidates first — but "normally" is
    /// exactly what a refactor breaks.)
    #[inline(always)]
    pub(super) fn finger_forget(&mut self, head: u64, n: u64) {
        // Empty for every tree with the setting off (ADR-0015); see
        // `finger_invalidate`.
        if !work_mut!(self).fingers.is_empty() {
            self.finger_forget_slow(head, n);
        }
    }

    #[inline(never)]
    pub(super) fn finger_forget_slow(&mut self, head: u64, n: u64) {
        for f in &mut work_mut!(self).fingers {
            if f.live && f.path.iter().any(|&(pg, _)| (head..head + n).contains(&pg)) {
                f.live = false;
            }
        }
    }

    /// Verify a candidate finger path against the live working tree (SPEC 03
    /// §6.6 F1, structural half): every frame is **dirty in this txn**
    /// (checked now, at use time — a hit must need no COW, and a non-dirty
    /// frame may be any committed page), each branch frame's `ki` names one
    /// of its children and that child pointer names the next frame, down from
    /// the record's **current** root, and the last frame is a non-empty leaf.
    /// Returns the leaf's `(pgno, num_keys)` and whether the path is the right
    /// spine (`ki == num_keys - 1` at every branch).
    ///
    /// When `key` is given, the walk also checks at every branch level that
    /// `key` lies in the range of the child the path takes: `sep(ki) <= key`
    /// when `ki > 0`, and `key < sep(ki + 1)` when `ki + 1 < num_keys`. A path
    /// that passes is exactly the descent `search_path_into` would build for
    /// `key` down to the leaf.
    ///
    /// The walk re-proves the path from `rec.root` through live child
    /// pointers, so a hit's correctness rests on this re-verification, not on
    /// the completeness of the F3 invalidation hooks.
    pub(super) fn finger_spine(
        &self,
        rec: &DBRecord,
        path: &[(u64, usize)],
        key: Option<(&[u8], crate::cmp::KeyCmp<'_>)>,
    ) -> Option<(u64, usize, bool)> {
        if rec.root == PGNO_INVALID
            || path.is_empty()
            || path.len() != rec.depth as usize
            || path[0].0 != rec.root
        {
            return None;
        }
        let mut right_spine = true;
        for lvl in 0..path.len() - 1 {
            let (pg, ki) = path[lvl];
            let frame = self.dirty.bytes(pg)?;
            // A dirty frame is engine-authored: O(1) structural checks only
            // (the `page_stats` convention). A reused frame of another type
            // (leaf, overflow run) fails the type check and misses.
            let br = BranchRef::new_prevalidated(frame, self.psize).ok()?;
            let n = br.num_keys();
            if ki >= n || br.child_pgno(ki) != path[lvl + 1].0 {
                return None;
            }
            right_spine &= ki + 1 == n;
            if let Some((key, cmp)) = key {
                if ki > 0 && cmp.compare(key, br.key(ki)) == Ordering::Less {
                    return None;
                }
                if ki + 1 < n && cmp.compare(key, br.key(ki + 1)) != Ordering::Less {
                    return None;
                }
            }
        }
        let (lpg, _) = *path.last()?;
        let frame = self.dirty.bytes(lpg)?;
        let leaf = LeafRef::new_prevalidated(frame, self.psize).ok()?;
        let n = leaf.num_keys();
        if n == 0 {
            return None;
        }
        Some((lpg, n, right_spine))
    }

    /// The finger fast path's hit test (SPEC 03 §6.6 F1). A hit needs a live
    /// finger for `tree` whose path still verifies ([`RwTxn::finger_spine`]).
    ///
    /// - With `APPEND`, the path must be the right spine and `key` must sort
    ///   **strictly greater** than the leaf's last key (APPEND's §6.3
    ///   validation): the hit is an end insert.
    /// - Otherwise `key` must lie in the key range of the fingered leaf, and
    ///   the leaf alone is searched: the hit is an insert at the slot the
    ///   search returns, or a replace when the key is present.
    ///
    /// On a hit `path` is loaded with the finger's frames, the leaf `ki` set
    /// to the slot, and `Some(found)` is returned. On a miss the finger dies:
    /// the normal path may restructure the tree, and its own descent
    /// re-establishes the finger (F2), at once when the finger had served a
    /// hit, after the back-off otherwise.
    pub(super) fn finger_hit(
        &mut self,
        tree: TreeId,
        key: &[u8],
        append: bool,
        path: &mut Path,
    ) -> Option<bool> {
        let i = self.finger_pos(tree)?;
        if !work!(self).fingers[i].live {
            return None;
        }
        let hit = (|| {
            let cmp = self.tree_comparator(tree);
            let rec = *self.record(tree);
            let finger = &work!(self).fingers[i].path;
            // The leaf is read first: where `key` falls against its first and
            // last keys decides how much of the path must be compared. This
            // read proves nothing on its own (the frame may since belong to
            // another tree); the spine walk below is what makes a hit correct.
            let (lpg, _) = *finger.last()?;
            let frame = self.dirty.bytes(lpg)?;
            let leaf = LeafRef::new_prevalidated(frame, self.psize).ok()?;
            let n = leaf.num_keys();
            if n == 0 {
                return None;
            }
            let after_last = cmp.compare(key, leaf.key(n - 1)) == Ordering::Greater;
            if after_last {
                // An end insert on the right spine needs no separator: the
                // key sorts after every key of the tree.
                let (_, _, right_spine) = self.finger_spine(&rec, finger, None)?;
                if right_spine {
                    return Some((n, false));
                }
                if append {
                    return None;
                }
            } else if append {
                return None;
            }
            // Keys between the leaf's first and last keys are inside the range
            // of every child on the path (a valid tree stores a leaf's keys
            // inside its range), so only the structure is walked; a key
            // before the first or after the last is compared with the
            // separators.
            let inside = !after_last && cmp.compare(key, leaf.key(0)) != Ordering::Less;
            let bound = (!inside).then_some((key, cmp));
            self.finger_spine(&rec, finger, bound)?;
            Some(match leaf.lookup_with(key, cmp) {
                Ok(slot) => (slot, true),
                Err(slot) => (slot, false),
            })
        })();
        match hit {
            Some((slot, found)) => {
                let f = &mut work_mut!(self).fingers[i];
                f.hit = true;
                f.backoff = 0;
                path.clear();
                path.extend_from_slice(&work_mut!(self).fingers[i].path);
                path.last_mut().expect("finger path is non-empty").1 = slot;
                Some(found)
            }
            None => {
                let f = &mut work_mut!(self).fingers[i];
                f.live = false;
                // A miss after hits is a sorted stream leaving its leaf;
                // a miss before any hit means the puts are not in order.
                f.backoff = if f.hit {
                    0
                } else {
                    (f.backoff * 2).clamp(1, FINGER_MAX_BACKOFF)
                };
                f.skip = f.backoff;
                None
            }
        }
    }

    /// Establish `tree`'s finger from a just-completed put (SPEC 03 §6.6
    /// F2), an insert or a replace. `path` is the op's final descent — fully
    /// touched, so every frame is dirty — and `before` the tree's record from
    /// before the mutation. The finger is set only when the op provably left
    /// `path` valid: no depth or page count moved (no split — a split moves
    /// cells between leaves and leaves `path`'s frames stale), and the path
    /// re-verifies frame by frame. Anything unprovable establishes nothing:
    /// the next put pays its one descent and tries again. While the tree's
    /// back-off runs, the attempt is skipped (F2).
    pub(super) fn finger_consider(
        &mut self,
        tree: TreeId,
        path: &[(u64, usize)],
        before: &DBRecord,
    ) {
        // Only sequential-writes trees reach here, and the GC tree is never
        // one (`seq_writes_on`): `freelist_save`'s rewrites would invalidate
        // a finger at every step.
        debug_assert_ne!(tree, TreeId::Free, "the GC tree is never fingered");
        let pos = self.finger_pos(tree);
        if let Some(i) = pos {
            let f = &mut work_mut!(self).fingers[i];
            debug_assert!(
                !f.live,
                "establishing over a live finger (op entry must have dropped it)"
            );
            if f.skip > 0 {
                f.skip -= 1;
                return;
            }
        }
        let rec = *self.record(tree);
        if rec.depth != before.depth
            || rec.leaf_pages != before.leaf_pages
            || rec.branch_pages != before.branch_pages
        {
            return;
        }
        if self.finger_spine(&rec, path, None).is_none() {
            return;
        }
        #[cfg(debug_assertions)]
        {
            self.finger_sets += 1;
        }
        match pos {
            Some(i) => {
                let f = &mut work_mut!(self).fingers[i];
                f.path.clear();
                f.path.extend_from_slice(path);
                f.live = true;
                f.hit = false;
            }
            None => work_mut!(self).fingers.push(Finger {
                tree,
                path: path.to_vec(),
                live: true,
                hit: false,
                backoff: 0,
                skip: 0,
            }),
        }
    }

    /// Mandated fast-path cross-check (SPEC 03 §6.6 F4), on **every** hit in
    /// every debug build (tests, fuzz, stress): the normal descent for `key`
    /// must land exactly on the finger's frames — same `(pgno, ki)` at every
    /// level, and the same presence of the key as the fast path found. A finger bug fails loudly here instead of corrupting the tree.
    #[cfg(debug_assertions)]
    pub(super) fn finger_shadow_check(
        &self,
        tree: TreeId,
        key: &[u8],
        path: &[(u64, usize)],
        hit_found: bool,
    ) {
        let (fresh, found) = self
            .search_path(tree, key)
            .expect("finger shadow re-descent failed");
        assert_eq!(
            found, hit_found,
            "finger fast path disagrees on the key's presence"
        );
        assert_eq!(
            fresh.as_slice(),
            path,
            "finger path diverges from a fresh descent"
        );
    }

    /// Whether `tree` keeps a leaf finger in this txn (ADR-0015).
    /// The GC tree never does (see [`RwTxn::finger_consider`]).
    #[inline]
    pub(super) fn seq_writes_on(&self, tree: TreeId) -> bool {
        match tree {
            TreeId::Main => self.seq_main,
            TreeId::Free => false,
            TreeId::Named(dbi) => work!(self).open.get(dbi).is_some_and(|t| t.seq),
        }
    }

    /// The finger half of [`RwTxn::put_tree_flagged`] (SPEC 03 §6.6,
    /// ADR-0015): `Some(result)` when the put took the fast path, `None` on a
    /// miss (the finger is dropped and the caller runs the normal path, whose
    /// descent re-establishes it). Out of line so that trees with the setting
    /// off keep the put path's shape (the hot path sits at LLVM's inlining
    /// threshold).
    #[inline(never)]
    pub(super) fn put_finger(
        &mut self,
        tree: TreeId,
        key: &[u8],
        flags: PutFlags,
        val: ValSrc<'_>,
        node_flags: u16,
    ) -> Option<Result<ReserveLoc>> {
        let mut path = std::mem::take(&mut work_mut!(self).path_buf);
        let append = flags.contains(PutFlags::APPEND);
        let Some(found) = self.finger_hit(tree, key, append, &mut path) else {
            work_mut!(self).path_buf = path;
            return None;
        };
        #[cfg(debug_assertions)]
        self.finger_shadow_check(tree, key, &path, found);
        if found && flags.contains(PutFlags::NO_OVERWRITE) {
            // §S2: no mutation, nothing dirtied; the finger stays valid.
            work_mut!(self).path_buf = path;
            return Some(Err(Error::Mdb(MdbError::KeyExist)));
        }
        let before = *self.record(tree);
        let ki = path.last().expect("finger path is non-empty").1;
        // The SAME leaf code as the descent paths — entries and
        // overflow_pages bookkeeping, F_BIGDATA runs, RESERVE, the §6.1
        // replace and the §6.4 splits all included; only the descent is
        // skipped, and `touch_path` finds every frame already dirty.
        let res = if found {
            // `touch_path` finds every frame already dirty and returns at once.
            self.put_apply(tree, &mut path, true, key, val, node_flags)
        } else {
            self.insert_into_leaf(tree, &mut path, ki, key, val, append, node_flags)
                .inspect(|_| sat_add(&mut self.record_mut(tree).entries, 1))
        };
        match &res {
            Ok(_) => {
                let after = *self.record(tree);
                if after.depth != before.depth
                    || after.leaf_pages != before.leaf_pages
                    || after.branch_pages != before.branch_pages
                {
                    // The put split: the fingered leaf lost cells to a new
                    // page. Drop the finger; the next put re-descends and
                    // re-establishes it (§6.6 F3).
                    self.finger_invalidate(tree);
                }
                #[cfg(debug_assertions)]
                {
                    self.finger_hits += 1;
                }
            }
            Err(_) => {
                // Mid-mutation failure: poison, exactly as the descent path
                // does (TXN-59 clean abort is the only exit).
                self.finger_invalidate(tree);
                self.errored = true;
            }
        }
        work_mut!(self).path_buf = path;
        Some(res)
    }
}
