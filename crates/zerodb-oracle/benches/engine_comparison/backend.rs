//! The two backends, generated from ONE macro body.
//!
//! Fairness is structural: every operation below exists exactly once in source
//! and is expanded over the two API-identical crate paths (`heed` = the
//! Meilisearch LMDB fork, `heed_zerodb` = the zerodb adapter). Neither engine
//! can be given a hand-tuned body, because there is only one body.
//!
//! `$setpage` is the single unavoidable asymmetry: LMDB derives its page size
//! from the OS and exposes no selector, so zerodb is *pinned* to that same
//! value. Without it a 4 KiB-vs-16 KiB geometry gap would swamp everything.

/// Generate one `mod` per backend with an identical op surface.
macro_rules! bench_backend {
    ($mod:ident, $heed:ident, $setpage:tt) => {
        pub mod $mod {
            use std::fs::File;
            use std::hint::black_box;
            use std::io::Write as _;
            use std::ops::Bound;
            use std::path::Path;
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            use std::time::{Duration, Instant};

            use $heed::types::Bytes;
            use $heed::{
                CompactionOption, Database, Env, EnvFlags, EnvOpenOptions, PutFlags, WithoutTls,
            };

            pub type Db = Database<Bytes, Bytes>;
            pub type BEnv = Env<WithoutTls>;

            // ---------------------------------------------------------------
            // env / database lifecycle
            // ---------------------------------------------------------------

            // ---------------------------------------------------------------
            // write path
            // ---------------------------------------------------------------

            // ---------------------------------------------------------------
            // read path
            // ---------------------------------------------------------------

            // ---------------------------------------------------------------
            // composite / maintenance
            // ---------------------------------------------------------------

            /// A single forward scan that checks `stop` every `chunk` entries
            /// instead of only at end-of-scan, so a reader notices the writer is
            /// done within a fraction of a full scan rather than up to one whole
            /// scan late. Not part of `Backend`: it exists only to give
            /// `writer_under_readers`'s reader threads a responsive stop
            /// condition.
            fn scan_chunked_until_stop(
                env: &BEnv,
                db: Db,
                stop: &AtomicBool,
                chunk: usize,
                ready: Option<(&AtomicUsize, &AtomicBool)>,
            ) {
                let r = env.read_txn().expect("read_txn");
                // Signal only once the read txn is open, then hold it until the
                // writer has started its timer, so every reader is live at t0
                // (a spawned thread has not necessarily opened anything yet, and
                // one that finished its first scan early would sit between txns).
                if let Some((ready, started)) = ready {
                    ready.fetch_add(1, Ordering::Release);
                    while !started.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                }
                let mut n = 0usize;
                for kv in db.iter(&r).expect("iter") {
                    let _ = kv.expect("entry");
                    n += 1;
                    if n % chunk == 0 && stop.load(Ordering::Relaxed) {
                        return;
                    }
                }
            }

            /// Zero-sized marker so the generic rung shapes in `harness.rs` can
            /// name this backend as a type parameter.
            pub struct Marker;

            /// One write txn of `keys`: ZeroDB's `put_sorted` when asked for
            /// (`ZERODB_BENCH_PUT_SORTED=1`), else a loop of puts, with
            /// `MDB_APPEND` when `append`.
            fn sorted_run(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8], append: bool) {
                let mut w = env.write_txn().expect("write_txn");
                if !bench_backend!(@put_sorted db, w, keys, val, $setpage) {
                    for k in keys {
                        if append {
                            db.put_with_flags(&mut w, PutFlags::APPEND, k.as_slice(), val)
                                .expect("put append");
                        } else {
                            db.put(&mut w, k.as_slice(), val).expect("put");
                        }
                    }
                }
                w.commit().expect("commit");
            }

            impl crate::harness::Backend for Marker {
                const NAME: &'static str = stringify!($mod);
                type Env = BEnv;
                type Db = Db;

                /// Open (creating if absent) an env at `dir`.
                fn open(dir: &Path, map_size: usize, no_sync: bool, page: u32) -> BEnv {
                    let mut opts = EnvOpenOptions::new().read_txn_without_tls();
                    opts.map_size(map_size);
                    opts.max_dbs(16);
                    bench_backend!(@setpage opts, page, $setpage);
                    let mut flags = EnvFlags::empty();
                    if no_sync {
                        flags |= EnvFlags::NO_SYNC;
                    }
                    bench_backend!(@nolock flags, $setpage);
                    // `ZERODB_BENCH_WRITE_MAP=1` opens every env, LMDB's and
                    // zerodb's alike, with `WRITE_MAP`: the writable-map write
                    // path and its `msync` commit barriers (SPEC 06 REC-12).
                    if crate::backend::bench_knob("ZERODB_BENCH_WRITE_MAP") {
                        flags |= EnvFlags::WRITE_MAP;
                    }
                    // SAFETY: single-process, private temp dir; the flags are
                    // NO_SYNC and WRITE_MAP (durability and write path, not
                    // cross-process behaviors) and, on the zerodb side with
                    // `ZERODB_BENCH_NO_LOCK=1`, NO_LOCK, whose contract (no other
                    // process opens the env) a private temp dir in one process
                    // meets.
                    unsafe {
                        if flags != EnvFlags::empty() {
                            opts.flags(flags);
                        }
                        opts.open(dir)
                    }
                    .expect("open env")
                }

                /// Create one database. `None` = the unnamed root DB.
                fn create_db(env: &BEnv, name: Option<&str>) -> Db {
                    let mut w = env.write_txn().expect("write_txn");
                    let db = env
                        .create_database::<Bytes, Bytes>(&mut w, name)
                        .expect("create_database");
                    w.commit().expect("commit");
                    db
                }

                /// Create every named database in one txn, in order.
                fn create_dbs(env: &BEnv, names: &[String]) -> Vec<Db> {
                    let mut w = env.write_txn().expect("write_txn");
                    let dbs = names
                        .iter()
                        .map(|n| {
                            env.create_database::<Bytes, Bytes>(&mut w, Some(n.as_str()))
                                .expect("create_database")
                        })
                        .collect();
                    w.commit().expect("commit");
                    dbs
                }

                /// Create one env per directory in `dirs`, with one named DB, and
                /// close it — env setup cost per lifetime.
                ///
                /// One directory per env, not one directory reused: reopening the
                /// same path is a *reopen*, and that is `reopen`'s rung. The
                /// directories are made in the caller's untimed setup so only the
                /// engine work is measured.
                fn open_create_close(dirs: &[std::path::PathBuf], map_size: usize, page: u32) {
                    for d in dirs {
                        let e = Self::open(d, map_size, true, page);
                        let _ = Self::create_db(&e, Some("bench"));
                        drop(e);
                    }
                }

                /// Reopen an already-populated env `n` times (no create) — the cost
                /// of mapping and validating an existing image.
                fn reopen(dir: &Path, map_size: usize, page: u32, n: usize) {
                    for _ in 0..n {
                        let e = Self::open(dir, map_size, true, page);
                        drop(e);
                    }
                }

                /// `n` read txns begun and dropped — reader-table slot pin/unpin.
                fn rotxn_churn(env: &BEnv, n: usize) -> usize {
                    let mut live = 0usize;
                    for _ in 0..n {
                        let r = env.read_txn().expect("read_txn");
                        live += 1;
                        drop(r);
                    }
                    live
                }

                /// `n` empty write txns begun and committed — the commit floor.
                fn empty_commit_churn(env: &BEnv, n: usize) {
                    for _ in 0..n {
                        let w = env.write_txn().expect("write_txn");
                        w.commit().expect("commit");
                    }
                }

                /// Insert every key in ONE write txn, then commit (bulk-write shape).
                fn bulk_put(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    let mut w = env.write_txn().expect("write_txn");
                    for k in keys {
                        db.put(&mut w, k.as_slice(), val).expect("put");
                    }
                    w.commit().expect("commit");
                }

                /// Insert every key in ONE write txn, then abort: the put path
                /// (descent, page and overflow-frame setup, value copy) without
                /// the commit's file writes.
                fn bulk_put_abort(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    let mut w = env.write_txn().expect("write_txn");
                    for k in keys {
                        db.put(&mut w, k.as_slice(), val).expect("put");
                    }
                    w.abort();
                }

                /// Same, with `MDB_APPEND` — keys MUST be ascending.
                fn bulk_put_append(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    let mut w = env.write_txn().expect("write_txn");
                    for k in keys {
                        db.put_with_flags(&mut w, PutFlags::APPEND, k.as_slice(), val)
                            .expect("put append");
                    }
                    w.commit().expect("commit");
                }

                fn bulk_put_sorted_append(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    sorted_run(env, db, keys, val, true);
                }

                fn bulk_put_sorted_plain(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    sorted_run(env, db, keys, val, false);
                }

                /// Same, through `MDB_RESERVE` (milli's document-serialization path).
                fn bulk_put_reserved(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    let mut w = env.write_txn().expect("write_txn");
                    for k in keys {
                        db.put_reserved(&mut w, k.as_slice(), val.len(), |space| {
                            space.write_all(val)
                        })
                        .expect("put_reserved");
                    }
                    w.commit().expect("commit");
                }

                /// `per_txn` puts per committed txn — isolates commit / barrier cost
                /// and, as `per_txn` grows, dirty-page write amplification.
                fn commit_churn(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8], per_txn: usize) {
                    for chunk in keys.chunks(per_txn.max(1)) {
                        let mut w = env.write_txn().expect("write_txn");
                        for k in chunk {
                            db.put(&mut w, k.as_slice(), val).expect("put");
                        }
                        w.commit().expect("commit");
                    }
                }

                /// Delete every listed key in one txn; returns the hit count.
                fn delete_keys(env: &BEnv, db: Db, keys: &[Vec<u8>]) -> usize {
                    let mut w = env.write_txn().expect("write_txn");
                    let mut hits = 0usize;
                    for k in keys {
                        if db.delete(&mut w, k.as_slice()).expect("delete") {
                            hits += 1;
                        }
                    }
                    w.commit().expect("commit");
                    hits
                }

                /// `delete_range` over `[lo, hi)` in one txn.
                fn delete_range(env: &BEnv, db: Db, lo: &[u8], hi: &[u8]) -> usize {
                    let mut w = env.write_txn().expect("write_txn");
                    // `Range<&[u8]>` cannot implement `RangeBounds<[u8]>` (the impl
                    // requires `Sized`); the `Bound` tuple is the unsized-key form,
                    // and it states the half-open interval outright.
                    let span = (Bound::Included(lo), Bound::Excluded(hi));
                    let n = db.delete_range(&mut w, &span).expect("delete_range");
                    w.commit().expect("commit");
                    n
                }

                /// Drop every entry (`MDB_DROP` with the handle kept).
                fn clear_db(env: &BEnv, db: Db) {
                    let mut w = env.write_txn().expect("write_txn");
                    db.clear(&mut w).expect("clear");
                    w.commit().expect("commit");
                }

                /// Drain `[keys.first(), keys.last())` through the WRITE CURSOR —
                /// `range_mut` + `del_current`, the loop milli writes at each of
                /// its nine `del_current` call sites. Distinct from
                /// `delete_range`, which materialises the key set and issues point
                /// deletes: this is the path the `del_current` re-descent item in
                /// docs/PERFORMANCE.md is about, and the only
                /// rung that exercises post-delete cursor position (SPEC 03 §5.4a).
                fn cursor_drain(env: &BEnv, db: Db, keys: &[Vec<u8>], _val: &[u8]) {
                    let (Some(lo), Some(hi)) = (keys.first(), keys.last()) else {
                        return;
                    };
                    let mut w = env.write_txn().expect("write_txn");
                    {
                        let span = (
                            Bound::Included(lo.as_slice()),
                            Bound::Excluded(hi.as_slice()),
                        );
                        let mut it = db.range_mut(&mut w, &span).expect("range_mut");
                        while it.next().is_some() {
                            // SAFETY: the entry borrow from `next` is dropped with
                            // the condition's temporary, before this call.
                            unsafe { it.del_current() }.expect("del_current");
                        }
                    }
                    w.commit().expect("commit");
                }

                /// The same span as [`cursor_drain`], drained BACKWARD through the
                /// write cursor (`rev_range_mut` + `del_current`). Every leaf it
                /// empties is its parent's child >= 1 until the walk reaches the
                /// span's first leaf, so its rebalances pair with the LEFT
                /// sibling, and each step after a delete is a `prev` from the
                /// vacated slot (SPEC 03 §5.4a).
                fn cursor_rev_drain(env: &BEnv, db: Db, keys: &[Vec<u8>], _val: &[u8]) {
                    let (Some(lo), Some(hi)) = (keys.first(), keys.last()) else {
                        return;
                    };
                    let mut w = env.write_txn().expect("write_txn");
                    {
                        let span = (
                            Bound::Included(lo.as_slice()),
                            Bound::Excluded(hi.as_slice()),
                        );
                        let mut it = db.rev_range_mut(&mut w, &span).expect("rev_range_mut");
                        while it.next().is_some() {
                            // SAFETY: the entry borrow from `next` is dropped with
                            // the condition's temporary, before this call.
                            unsafe { it.del_current() }.expect("del_current");
                        }
                    }
                    w.commit().expect("commit");
                }

                /// Rewrite every value in `[keys.first(), keys.last()]` through the
                /// WRITE CURSOR — `range_mut` + `put_current`, the read-modify-write
                /// loop milli and hannoy run over stored entries. Distinct from
                /// `bulk_put` over existing keys, which reaches each entry by key:
                /// this is the only rung where the cursor's position after a put
                /// costs anything.
                fn cursor_rewrite(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    let (Some(lo), Some(hi)) = (keys.first(), keys.last()) else {
                        return;
                    };
                    let mut w = env.write_txn().expect("write_txn");
                    {
                        let span = (
                            Bound::Included(lo.as_slice()),
                            Bound::Included(hi.as_slice()),
                        );
                        let mut it = db.range_mut(&mut w, &span).expect("range_mut");
                        let mut key = Vec::new();
                        while let Some(kv) = it.next() {
                            let (k, _) = kv.expect("entry");
                            key.clear();
                            key.extend_from_slice(k);
                            // SAFETY: the key was copied out and the entry borrow
                            // from `next` is dead before this call.
                            unsafe { it.put_current(&key, val) }.expect("put_current");
                        }
                    }
                    w.commit().expect("commit");
                }

                /// `cursor_rewrite` through the cursor's `MDB_RESERVE` form,
                /// `put_current_reserved_with_flags`: the value is written into
                /// the space the put reserved.
                fn cursor_rewrite_reserved(env: &BEnv, db: Db, keys: &[Vec<u8>], val: &[u8]) {
                    let (Some(lo), Some(hi)) = (keys.first(), keys.last()) else {
                        return;
                    };
                    let mut w = env.write_txn().expect("write_txn");
                    {
                        let span = (
                            Bound::Included(lo.as_slice()),
                            Bound::Included(hi.as_slice()),
                        );
                        let mut it = db.range_mut(&mut w, &span).expect("range_mut");
                        let mut key = Vec::new();
                        while let Some(kv) = it.next() {
                            let (k, _) = kv.expect("entry");
                            key.clear();
                            key.extend_from_slice(k);
                            // SAFETY: as in `cursor_rewrite`.
                            unsafe {
                                it.put_current_reserved_with_flags(
                                    PutFlags::empty(),
                                    &key,
                                    val.len(),
                                    |space| space.write_all(val),
                                )
                            }
                            .expect("put_current_reserved_with_flags");
                        }
                    }
                    w.commit().expect("commit");
                }

                /// Delete then re-insert the same keys, one committed txn each way,
                /// `rounds` times — freelist / GC churn (pages must be reclaimed and
                /// handed back out).
                fn delete_reinsert(
                    env: &BEnv,
                    db: Db,
                    keys: &[Vec<u8>],
                    val: &[u8],
                    rounds: usize,
                ) {
                    for _ in 0..rounds {
                        let mut w = env.write_txn().expect("write_txn");
                        for k in keys {
                            db.delete(&mut w, k.as_slice()).expect("delete");
                        }
                        w.commit().expect("commit");
                        let mut w = env.write_txn().expect("write_txn");
                        for k in keys {
                            db.put(&mut w, k.as_slice(), val).expect("put");
                        }
                        w.commit().expect("commit");
                    }
                }

                /// Point lookups; returns the hit count so the reads can't be elided.
                fn point_get(env: &BEnv, db: Db, keys: &[Vec<u8>]) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut hits = 0usize;
                    for k in keys {
                        if db.get(&r, k.as_slice()).expect("get").is_some() {
                            hits += 1;
                        }
                    }
                    hits
                }

                /// One read txn per lookup: begin, one `get`, drop — the shape of
                /// one search request, and of rust-storage-bench's YCSB reads.
                fn point_get_txn_each(env: &BEnv, db: Db, keys: &[Vec<u8>]) -> usize {
                    let mut hits = 0usize;
                    for k in keys {
                        let r = env.read_txn().expect("read_txn");
                        if db.get(&r, k.as_slice()).expect("get").is_some() {
                            hits += 1;
                        }
                    }
                    hits
                }

                /// Point lookups that also READ the returned value's first and last
                /// byte through `black_box` — unlike `point_get`, this cannot let an
                /// overflow-value rung (`v4k`, `v2page`) skip the actual page-chase
                /// and memcpy of the value bytes.
                fn point_get_touch(env: &BEnv, db: Db, keys: &[Vec<u8>]) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut hits = 0usize;
                    for k in keys {
                        if let Some(v) = db.get(&r, k.as_slice()).expect("get") {
                            if !v.is_empty() {
                                black_box(v[0]);
                                black_box(v[v.len() - 1]);
                            }
                            hits += 1;
                        }
                    }
                    hits
                }

                /// Point lookups spread over `dbs` round-robin — the multi-named-DB
                /// rung (catalog resolution repeated against different records).
                fn point_get_multi(env: &BEnv, dbs: &[Db], keys: &[Vec<u8>]) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut hits = 0usize;
                    for (i, k) in keys.iter().enumerate() {
                        if dbs[i % dbs.len()]
                            .get(&r, k.as_slice())
                            .expect("get")
                            .is_some()
                        {
                            hits += 1;
                        }
                    }
                    hits
                }

                /// The same key `n` times in one txn — pure per-call overhead with
                /// every page already resident and every memo warm.
                fn point_get_hot(env: &BEnv, db: Db, key: &[u8], n: usize) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut bytes = 0usize;
                    for _ in 0..n {
                        bytes += db.get(&r, key).expect("get").map_or(0, |v| v.len());
                    }
                    bytes
                }

                /// Full forward cursor scan; returns the entry count.
                fn scan(env: &BEnv, db: Db) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut n = 0usize;
                    for kv in db.iter(&r).expect("iter") {
                        let _ = kv.expect("entry");
                        n += 1;
                    }
                    n
                }

                /// Full reverse cursor scan.
                fn rev_scan(env: &BEnv, db: Db) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut n = 0usize;
                    for kv in db.rev_iter(&r).expect("rev_iter") {
                        let _ = kv.expect("entry");
                        n += 1;
                    }
                    n
                }

                /// `iter.skip(skip).take(take)`, touching each yielded key and
                /// value — the paged-listing shape (`OFFSET … LIMIT …`). `skip`
                /// reaches the iterator's `nth`.
                fn skip_take(env: &BEnv, db: Db, skip: usize, take: usize) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut n = 0usize;
                    for kv in db.iter(&r).expect("iter").skip(skip).take(take) {
                        let (k, v) = kv.expect("entry");
                        black_box((k, v));
                        n += 1;
                    }
                    n
                }

                /// [`skip_take`] over the reverse iterator.
                fn rev_skip_take(env: &BEnv, db: Db, skip: usize, take: usize) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut n = 0usize;
                    for kv in db.rev_iter(&r).expect("rev_iter").skip(skip).take(take) {
                        let (k, v) = kv.expect("entry");
                        black_box((k, v));
                        n += 1;
                    }
                    n
                }

                /// Bounded range scan over `[lo, hi)`.
                fn range_scan(env: &BEnv, db: Db, lo: &[u8], hi: &[u8]) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut n = 0usize;
                    let span = (Bound::Included(lo), Bound::Excluded(hi));
                    for kv in db.range(&r, &span).expect("range") {
                        let _ = kv.expect("entry");
                        n += 1;
                    }
                    n
                }

                /// Prefix scan.
                fn prefix_scan(env: &BEnv, db: Db, prefix: &[u8]) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut n = 0usize;
                    for kv in db.prefix_iter(&r, prefix).expect("prefix_iter") {
                        let _ = kv.expect("entry");
                        n += 1;
                    }
                    n
                }

                /// `first` + `last`, `n` times — leftmost / rightmost descent only.
                fn first_last(env: &BEnv, db: Db, n: usize) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut bytes = 0usize;
                    for _ in 0..n {
                        bytes += db.first(&r).expect("first").map_or(0, |(k, _)| k.len());
                        bytes += db.last(&r).expect("last").map_or(0, |(k, _)| k.len());
                    }
                    bytes
                }

                /// `len`, `n` times — the DB-record read, no tree walk.
                fn db_len(env: &BEnv, db: Db, n: usize) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut total = 0usize;
                    for _ in 0..n {
                        total = total.wrapping_add(db.len(&r).expect("len") as usize);
                    }
                    total
                }

                /// `MDB_SET_RANGE`-shaped seeks: a fresh positioned descent per probe
                /// with no sequential locality for a leaf memo to exploit.
                fn seek_ge(env: &BEnv, db: Db, probes: &[Vec<u8>]) -> usize {
                    let r = env.read_txn().expect("read_txn");
                    let mut hits = 0usize;
                    for k in probes {
                        if db
                            .get_greater_than_or_equal_to(&r, k.as_slice())
                            .expect("seek")
                            .is_some()
                        {
                            hits += 1;
                        }
                    }
                    hits
                }

                /// milli-shaped: one write txn touching every named DB round-robin,
                /// each put immediately read back (extractor → write_db pattern).
                fn mixed_rw(env: &BEnv, dbs: &[Db], keys: &[Vec<u8>], val: &[u8]) -> usize {
                    let mut hits = 0usize;
                    let mut w = env.write_txn().expect("write_txn");
                    for (i, k) in keys.iter().enumerate() {
                        let db = dbs[i % dbs.len()];
                        db.put(&mut w, k.as_slice(), val).expect("put");
                        if db.get(&w, k.as_slice()).expect("get").is_some() {
                            hits += 1;
                        }
                    }
                    w.commit().expect("commit");
                    hits
                }

                /// `readers` threads full-scanning in a loop (polling `stop` every
                /// 1024 entries) while this thread commits `batches` write txns.
                /// Returns the ELAPSED TIME OF THE WRITER LOOP ONLY — from the first
                /// `write_txn` to the last `commit` — so the caller's criterion
                /// `iter_custom` times exactly the writer's work under concurrent
                /// reader pressure, not the reader threads' join tail or the
                /// fixture's drop.
                fn writer_under_readers(
                    env: &BEnv,
                    db: Db,
                    keys: &[Vec<u8>],
                    val: &[u8],
                    readers: usize,
                    batches: usize,
                    per_batch: usize,
                ) -> Duration {
                    const READER_STOP_POLL_CHUNK: usize = 1024;
                    let stop = AtomicBool::new(false);
                    let ready = AtomicUsize::new(0);
                    let started = AtomicBool::new(false);
                    std::thread::scope(|s| {
                        for _ in 0..readers {
                            s.spawn(|| {
                                let mut first = Some((&ready, &started));
                                while !stop.load(Ordering::Relaxed) {
                                    scan_chunked_until_stop(
                                        env,
                                        db,
                                        &stop,
                                        READER_STOP_POLL_CHUNK,
                                        first.take(),
                                    );
                                }
                            });
                        }
                        // Time the writer only once every reader holds a read txn.
                        while ready.load(Ordering::Acquire) < readers {
                            std::thread::yield_now();
                        }
                        let start = Instant::now();
                        // Release the readers only after t0: each still holds the
                        // read txn it opened, so all of them are live when timing
                        // begins.
                        started.store(true, Ordering::Release);
                        for b in 0..batches {
                            let lo = (b * per_batch) % keys.len();
                            let hi = (lo + per_batch).min(keys.len());
                            let mut w = env.write_txn().expect("write_txn");
                            for k in &keys[lo..hi] {
                                db.put(&mut w, k.as_slice(), val).expect("put");
                            }
                            w.commit().expect("commit");
                        }
                        let elapsed = start.elapsed();
                        stop.store(true, Ordering::Relaxed);
                        elapsed
                    })
                }

                /// `non_free_pages_size()` — the used-bytes figure milli reads
                /// before every register write txn and after every batch. Neither
                /// engine touches the free list: LMDB sums `mdb_stat` per database
                /// (`mdb_env_stat` + one `mdb_stat` per DB), zerodb sums the same
                /// page counts from its catalog records (SPEC 05 GC-23). Returned so
                /// neither engine's call can be elided.
                fn non_free_size(env: &BEnv) -> u64 {
                    env.non_free_pages_size().expect("non_free_pages_size")
                }

                /// Build an env whose free DB holds MANY small entries — the regime
                /// a free-list walk in `non_free_size` would pay for. Fill one named DB,
                /// then delete it in `commits` separate committed txns while a reader
                /// pinned at the just-filled snapshot blocks reclamation (the
                /// oldest-reader gate): every commit's freed pages accumulate as
                /// their own GC entry instead of recycling the previous one, so the
                /// free list ends fragmented into ~`commits` PILs. Untimed setup for
                /// the `env/stat/non_free` rung; returns the env with the DB loaded.
                fn build_fragmented_free(
                    dir: &Path,
                    map_size: usize,
                    page: u32,
                    keys: &[Vec<u8>],
                    val: &[u8],
                    commits: usize,
                ) -> BEnv {
                    let env = Self::open(dir, map_size, true, page);
                    let db = Self::create_db(&env, Some("bench"));
                    Self::bulk_put(&env, db, keys, val);
                    let pin = env.read_txn().expect("read_txn");
                    let commits = commits.max(1);
                    let per = keys.len().div_ceil(commits).max(1);
                    for chunk in keys.chunks(per) {
                        let mut w = env.write_txn().expect("write_txn");
                        for k in chunk {
                            db.delete(&mut w, k.as_slice()).expect("delete");
                        }
                        w.commit().expect("commit");
                    }
                    // The pin has done its job: the freed pages are committed and,
                    // with no further writer, stay un-reclaimed. Drop it so the
                    // timed reads open against an empty reader table.
                    drop(pin);
                    env
                }

                /// `mdb_env_copy2` into `dest`, compacting or raw.
                fn copy_to(env: &BEnv, dest: &Path, compact: bool) {
                    let mut f = File::create(dest).expect("create copy dest");
                    let opt = if compact {
                        CompactionOption::Enabled
                    } else {
                        CompactionOption::Disabled
                    };
                    env.copy_to_file(&mut f, opt).expect("copy_to_file");
                }
            }
        }
    };
    (@setpage $opts:ident, $page:ident, set) => {
        $opts.page_size($page);
        // `ZERODB_BENCH_TRUST_FILE=1` opens every zerodb env with the trusting
        // page policy explicitly. Trusting is the default (ADR-0034), so the
        // knob only matters when benching a revision whose default validates.
        if crate::backend::trust_file_requested() {
            // SAFETY: the bench envs are fresh temp directories written only
            // by zerodb in this process — the `trust_contents` contract.
            $opts.file_trust(unsafe { heed_zerodb::FileTrust::trust_contents() });
        }
        // `ZERODB_BENCH_VALIDATE=1` opens every zerodb env with the
        // validating page policy, to measure it against the trusting default.
        if crate::backend::bench_knob("ZERODB_BENCH_VALIDATE") {
            $opts.file_trust(heed_zerodb::FileTrust::VALIDATE);
        }
        // ADR-0015 bench axis: `ZERODB_BENCH_SEQUENTIAL_WRITES=1` turns the
        // sequential-writes fast path on for every zerodb env.
        if crate::backend::bench_knob("ZERODB_BENCH_SEQUENTIAL_WRITES") {
            $opts.sequential_writes(true);
        }
        // ADR-0036 bench axis: `ZERODB_BENCH_INITIAL_MAP=<bytes>` opens every
        // zerodb env with map growth from that initial size, under the
        // rung's map size as the ceiling.
        if let Some(n) = crate::backend::bench_bytes("ZERODB_BENCH_INITIAL_MAP") {
            // In scope for a base build without the option; unused otherwise.
            #[allow(unused_imports)]
            use crate::backend::InitialMapSizeShim as _;
            $opts.initial_map_size(n);
        }
    };
    (@setpage $opts:ident, $page:ident, noset) => {
        // LMDB derives its page size from the OS; nothing to set.
        let _ = $page;
    };
    (@put_sorted $db:ident, $w:ident, $keys:ident, $val:ident, set) => {{
        // ADR-0054 bench axis: `ZERODB_BENCH_PUT_SORTED=1` writes the run
        // with `put_sorted` instead of a loop of puts.
        if crate::backend::bench_knob("ZERODB_BENCH_PUT_SORTED") {
            // In scope for a base build without the method; unused otherwise.
            #[allow(unused_imports)]
            use crate::backend::PutSortedShim as _;
            $db.put_sorted(&mut $w, $keys.iter().map(|k| (k.as_slice(), $val)))
                .expect("put_sorted");
            true
        } else {
            false
        }
    }};
    (@put_sorted $db:ident, $w:ident, $keys:ident, $val:ident, noset) => {{
        // LMDB has no batch put: the loop of puts is its form.
        let _ = (&$db, &mut $w, $keys, $val);
        false
    }};
    (@nolock $flags:ident, set) => {
        // ADR-0023 bench axis: the lock file is on by default, as in LMDB.
        // `ZERODB_BENCH_NO_LOCK=1` opens every zerodb env with heed's
        // `NO_LOCK` (the engine's `lock_file(false)`), to measure the
        // single-process cost of the lock file against the default.
        if crate::backend::bench_knob("ZERODB_BENCH_NO_LOCK") {
            $flags |= EnvFlags::NO_LOCK;
        }
    };
    (@nolock $flags:ident, noset) => {
        // The LMDB side always runs with its default lock file.
        let _ = &mut $flags;
    };
}

/// Whether `ZERODB_BENCH_TRUST_FILE=1` asks for the ADR-0014 trusting policy
/// (read once per process).
pub fn trust_file_requested() -> bool {
    static REQ: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *REQ.get_or_init(|| bench_knob("ZERODB_BENCH_TRUST_FILE"))
}

/// The bench env variable `name` as a byte count, if set.
///
/// # Panics
///
/// If the variable is set to anything but a decimal byte count: a run whose
/// option was silently dropped would be reported as a run with the option.
pub fn bench_bytes(name: &str) -> Option<usize> {
    let value = std::env::var(name).ok()?;
    match value.parse() {
        Ok(n) => Some(n),
        Err(_) => panic!("{name}={value:?} is not a byte count (decimal digits only)"),
    }
}

/// `initial_map_size` for a ZeroDB build that has no such option.
///
/// `scripts/bench-ab.sh` builds this harness over a base worktree too, and a
/// base from before ADR-0036 has no `EnvOpenOptions::initial_map_size`. Where
/// the inherent method exists it is the one called; this one only lets the
/// harness compile where it does not.
#[allow(dead_code)]
pub trait InitialMapSizeShim {
    /// Refuses: this build cannot grow its map.
    fn initial_map_size(&mut self, size: usize) -> &mut Self;
}

impl<T: heed_zerodb::TlsUsage> InitialMapSizeShim for heed_zerodb::EnvOpenOptions<T> {
    fn initial_map_size(&mut self, _size: usize) -> &mut Self {
        panic!("ZERODB_BENCH_INITIAL_MAP is set, but this ZeroDB build has no map growth")
    }
}

/// `put_sorted` for a ZeroDB build that predates it (ADR-0054).
///
/// As [`InitialMapSizeShim`]: where the inherent method exists it is the one
/// called; this one only lets the harness compile over an older base.
#[allow(dead_code)]
pub trait PutSortedShim {
    /// Refuses: this build has no sorted-run append.
    fn put_sorted<'a, I>(
        &self,
        txn: &mut heed_zerodb::RwTxn,
        entries: I,
    ) -> heed_zerodb::Result<()>
    where
        I: IntoIterator<Item = (&'a [u8], &'a [u8])>;
}

impl PutSortedShim for heed_zerodb::Database<heed_zerodb::types::Bytes, heed_zerodb::types::Bytes> {
    fn put_sorted<'a, I>(
        &self,
        _txn: &mut heed_zerodb::RwTxn,
        _entries: I,
    ) -> heed_zerodb::Result<()>
    where
        I: IntoIterator<Item = (&'a [u8], &'a [u8])>,
    {
        panic!("ZERODB_BENCH_PUT_SORTED is set, but this ZeroDB build has no put_sorted")
    }
}

/// Whether the bench env variable `name` is set to `1`.
pub fn bench_knob(name: &str) -> bool {
    std::env::var(name).as_deref() == Ok("1")
}

bench_backend!(lmdb, heed, noset);
bench_backend!(zerodb, heed_zerodb, set);
