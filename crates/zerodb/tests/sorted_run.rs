//! Sorted-run append (SPEC 03 §6.7, ADR-0054) end to end on real files.
//!
//! - A run past the tree's last key gives the file a loop of `APPEND` puts
//!   gives, byte for byte, with the sequential-writes setting on or off.
//! - Any run (unsorted, duplicates, keys equal to the last key or inside the
//!   tree) leaves the content a loop of plain puts leaves, interleaved with
//!   puts, deletes, range deletes, commits and aborts, against a `BTreeMap`
//!   model, with every committed image invariant-clean.
//! - Errors: a refused entry leaves the run usable; a poisoned txn refuses.
//! - Custom comparators and dirty-page spills.
//!
//! In debug builds every append also re-descends and checks the held path
//! inside the engine.

mod common;
use common::TempDir;

use std::collections::BTreeMap;
use std::path::Path;

use zerodb::check::{self, KeyOrder};
use zerodb::{
    Comparator, Database, Env, EnvOpenOptions, FnComparator, MdbError, PutFlags, TxnRead,
};

const PS: u32 = 4096;
const MAP: usize = 256 << 20;

fn open(dir: &Path, seq: bool) -> Env {
    open_opts(dir, seq, None)
}

fn open_opts(dir: &Path, seq: bool, dirty: Option<usize>) -> Env {
    let mut opts = EnvOpenOptions::new();
    opts.map_size(MAP);
    opts.page_size(PS);
    opts.max_dbs(4);
    opts.sequential_writes(seq);
    if let Some(b) = dirty {
        opts.max_dirty_bytes(b);
    }
    // SAFETY: only ZeroDB writes this environment's files.
    unsafe { opts.open(dir) }.expect("open env")
}

fn key(i: u32) -> Vec<u8> {
    format!("k{i:08}").into_bytes()
}

/// Mostly small values, an overflow value every 97th entry.
fn val(i: u32, tag: u8) -> Vec<u8> {
    let len = if i % 97 == 13 {
        3 * PS as usize + (i as usize % 500)
    } else {
        8 + (i as usize * 31 % 200)
    };
    vec![tag.wrapping_add(i as u8); len]
}

/// The committed data file, `check_image`-clean.
fn image(dir: &Path) -> Vec<u8> {
    let bytes = std::fs::read(dir.join(zerodb::DATA_FILE_NAME)).expect("read data file");
    let v = check::check_image(&bytes, PS);
    assert!(v.is_empty(), "invariant violations: {v:#?}");
    bytes
}

fn dump<T: TxnRead>(db: &Database, rtxn: &T) -> Vec<(Vec<u8>, Vec<u8>)> {
    db.iter(rtxn)
        .map(|r| {
            let (k, v) = r.unwrap();
            (k.to_vec(), v.to_vec())
        })
        .collect()
}

fn model_vec(m: &BTreeMap<Vec<u8>, Vec<u8>>) -> Vec<(Vec<u8>, Vec<u8>)> {
    m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

/// Load `pre` with plain puts and commit, then `run` in one txn: through
/// `put_sorted` (`sorted`) or a loop of `APPEND` puts. Returns the file.
fn load(
    seq: bool,
    sorted: bool,
    pre: &[(Vec<u8>, Vec<u8>)],
    run: &[(Vec<u8>, Vec<u8>)],
) -> Vec<u8> {
    let dir = TempDir::new();
    let env = open(dir.path(), seq);
    let db = env.main_database();
    if !pre.is_empty() {
        let mut txn = env.write_txn().unwrap();
        for (k, v) in pre {
            db.put(&mut txn, k, v).unwrap();
        }
        txn.commit().unwrap();
    }
    let mut txn = env.write_txn().unwrap();
    if sorted {
        db.put_sorted(
            &mut txn,
            run.iter().map(|(k, v)| (k.as_slice(), v.as_slice())),
        )
        .unwrap();
    } else {
        for (k, v) in run {
            db.put_with_flags(&mut txn, PutFlags::APPEND, k, v).unwrap();
        }
    }
    txn.commit().unwrap();
    image(dir.path())
}

/// A run past the last key is byte-identical to `APPEND` puts: into an empty
/// tree, and past the last key of a populated one, deep enough for several
/// root grows and with overflow values.
#[test]
fn run_past_last_key_matches_append_puts() {
    let run: Vec<_> = (1000..21_000).map(|i| (key(i), val(i, 1))).collect();
    let pre: Vec<_> = (0..1000).map(|i| (key(i), val(i, 2))).collect();
    for seq in [false, true] {
        assert_eq!(
            load(seq, true, &[], &run),
            load(seq, false, &[], &run),
            "empty, seq {seq}"
        );
        assert_eq!(
            load(seq, true, &pre, &run),
            load(seq, false, &pre, &run),
            "populated, seq {seq}"
        );
    }
}

/// Two writers in one txn, on the main database and a named one, with
/// commits and an abort between: each run continues the right edge the
/// previous one left, and the content equals the model.
#[test]
fn runs_across_writers_and_txns() {
    let dir = TempDir::new();
    let env = open(dir.path(), true);
    let main = env.main_database();
    let mut txn = env.write_txn().unwrap();
    // The catalog entry lives in the main tree; "a" sorts before every
    // generated key, so the main database's runs append past it.
    let named = env.create_database(&mut txn, Some(b"a")).unwrap();
    txn.commit().unwrap();
    let mut mm = BTreeMap::new();
    let mut mn = BTreeMap::new();
    let mut next = 0u32;
    for round in 0..6u8 {
        let mut txn = env.write_txn().unwrap();
        let (mut a, mut b) = (BTreeMap::new(), BTreeMap::new());
        for chunk in 0..4 {
            let mut w = if chunk % 2 == 0 {
                main.sorted_writer(&mut txn).unwrap()
            } else {
                named.sorted_writer(&mut txn).unwrap()
            };
            for _ in 0..700 {
                let (k, v) = (key(next), val(next, round));
                w.put(&k, &v).unwrap();
                if chunk % 2 == 0 { &mut a } else { &mut b }.insert(k, v);
                next += 1;
            }
        }
        if round == 3 {
            txn.abort();
        } else {
            txn.commit().unwrap();
            mm.extend(a);
            mn.extend(b);
        }
        image(dir.path());
        let r = env.read_txn().unwrap();
        assert_eq!(
            dump(&main, &r).len(),
            mm.len() + 1,
            "main holds the catalog entry"
        );
        assert_eq!(dump(&named, &r), model_vec(&mn));
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Random runs (ascending with gaps, keys equal to the last key, keys inside
/// the tree, out of order, duplicates) interleaved with plain puts, deletes,
/// range deletes, commits and aborts: the content always equals a model of
/// plain puts.
#[test]
fn random_runs_match_plain_put_model() {
    for seed in 1..=24u64 {
        for seq in [false, true] {
            random_runs(seed, seq);
        }
    }
}

fn random_runs(seed: u64, seq: bool) {
    let dir = TempDir::new();
    let env = open(dir.path(), seq);
    let db = env.main_database();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut top = 0u32;
    for txn_no in 0..8 {
        let mut txn = env.write_txn().unwrap();
        let mut m = model.clone();
        for _ in 0..12 {
            match rng.below(6) {
                0..=2 => {
                    let mut w = db.sorted_writer(&mut txn).unwrap();
                    for _ in 0..rng.below(400) {
                        let i = match rng.below(10) {
                            0 => top,                                  // equal to the last key
                            1 => rng.below(u64::from(top) + 1) as u32, // inside the tree
                            _ => {
                                top += 1 + rng.below(3) as u32;
                                top
                            }
                        };
                        let v = val(i, rng.below(256) as u8);
                        w.put(&key(i), &v).unwrap();
                        m.insert(key(i), v);
                    }
                }
                3 => {
                    for _ in 0..rng.below(50) {
                        let i = rng.below(u64::from(top) + 10) as u32;
                        let v = val(i, 7);
                        db.put(&mut txn, &key(i), &v).unwrap();
                        m.insert(key(i), v);
                    }
                }
                4 => {
                    for _ in 0..rng.below(50) {
                        let i = rng.below(u64::from(top) + 1) as u32;
                        let had = m.remove(&key(i)).is_some();
                        assert_eq!(db.delete(&mut txn, &key(i)).unwrap(), had);
                    }
                }
                _ => {
                    let lo = rng.below(u64::from(top) + 1) as u32;
                    let hi = lo + rng.below(300) as u32;
                    let (lk, hk) = (key(lo), key(hi));
                    let n = db
                        .delete_range(
                            &mut txn,
                            std::ops::Bound::Included(lk.as_slice()),
                            std::ops::Bound::Excluded(hk.as_slice()),
                        )
                        .unwrap();
                    let before = m.len();
                    m.retain(|k, _| *k < lk || *k >= hk);
                    assert_eq!(n as usize, before - m.len());
                }
            }
        }
        assert_eq!(
            dump(&db, &txn),
            model_vec(&m),
            "seed {seed} seq {seq} txn {txn_no}"
        );
        if rng.below(4) == 0 {
            txn.abort();
        } else {
            txn.commit().unwrap();
            model = m;
        }
        image(dir.path());
        let r = env.read_txn().unwrap();
        assert_eq!(dump(&db, &r), model_vec(&model));
        assert_eq!(db.len(&r).unwrap(), model.len() as u64, "entry count");
    }
}

/// A refused entry (empty key, oversized key) leaves the tree as it was and
/// the writer usable; the run continues past it.
#[test]
fn refused_entry_keeps_the_run_usable() {
    let dir = TempDir::new();
    let env = open(dir.path(), false);
    let db = env.main_database();
    let mut txn = env.write_txn().unwrap();
    {
        let mut w = db.sorted_writer(&mut txn).unwrap();
        for i in 0..500 {
            w.put(&key(i), b"v").unwrap();
        }
        assert!(matches!(
            w.put(b"", b"v"),
            Err(zerodb::Error::Mdb(MdbError::BadValSize))
        ));
        let long = vec![b'z'; zerodb::MAX_KEY_SIZE + 1];
        assert!(matches!(
            w.put(&long, b"v"),
            Err(zerodb::Error::Mdb(MdbError::BadValSize))
        ));
        for i in 500..1000 {
            w.put(&key(i), b"v").unwrap();
        }
    }
    let rows = dump(&db, &txn);
    assert_eq!(rows.len(), 1000);
    txn.commit().unwrap();
    image(dir.path());
}

/// A full map poisons the txn as a plain put does; the writer then refuses.
#[test]
fn map_full_poisons() {
    let dir = TempDir::new();
    let mut opts = EnvOpenOptions::new();
    opts.map_size(1 << 20);
    opts.page_size(PS);
    // SAFETY: only ZeroDB writes this environment's files.
    let env = unsafe { opts.open(dir.path()) }.expect("open env");
    let db = env.main_database();
    let mut txn = env.write_txn().unwrap();
    let mut w = db.sorted_writer(&mut txn).unwrap();
    let mut err = None;
    for i in 0..100_000 {
        if let Err(e) = w.put(&key(i), &[1u8; 100]) {
            err = Some(e);
            break;
        }
    }
    assert!(
        matches!(err, Some(zerodb::Error::Mdb(MdbError::MapFull))),
        "{err:?}"
    );
    assert!(matches!(
        w.put(&key(200_000), b"v"),
        Err(zerodb::Error::Mdb(MdbError::BadTxn))
    ));
}

/// Under a reversed comparator, "past the last key" is decided by that
/// order: descending byte keys append, and the content matches the model.
#[test]
fn custom_comparator_orders_the_run() {
    let dir = TempDir::new();
    let env = open(dir.path(), true);
    let mut txn = env.write_txn().unwrap();
    let rev = env
        .create_database_with_comparator(
            &mut txn,
            Some(b"rev"),
            Box::new(FnComparator::new(
                "test.reverse.v1",
                |a: &[u8], b: &[u8]| b.cmp(a),
            )),
        )
        .unwrap();
    let mut keys: Vec<u32> = (0..5000).collect();
    keys.reverse();
    rev.put_sorted(
        &mut txn,
        keys.iter()
            .map(|&i| (key(i), val(i, 3)))
            .collect::<Vec<_>>()
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice())),
    )
    .unwrap();
    // Keys inside the tree and in byte order fall back to plain puts.
    rev.put_sorted(
        &mut txn,
        [
            (key(10).as_slice(), b"x".as_slice()),
            (key(4000).as_slice(), b"y".as_slice()),
        ],
    )
    .unwrap();
    let got: Vec<_> = rev.iter(&txn).map(|r| r.unwrap().0.to_vec()).collect();
    let mut want: Vec<_> = (0..5000).map(key).collect();
    want.sort_by(|a, b| b.cmp(a));
    assert_eq!(got, want);
    assert_eq!(rev.get(&txn, &key(10)).unwrap(), Some(b"x".as_slice()));
    let st = rev.stat(&txn).unwrap();
    assert!(st.depth >= 2 && st.branch_pages >= 1, "{st:?}");
    txn.commit().unwrap();
    let bytes = std::fs::read(dir.path().join(zerodb::DATA_FILE_NAME)).unwrap();
    let reverse = FnComparator::new("test.reverse.v1", |a: &[u8], b: &[u8]| b.cmp(a));
    let order_of = |name: &[u8]| match name {
        b"rev" => KeyOrder::Custom(&reverse as &dyn Comparator),
        _ => KeyOrder::Bytewise,
    };
    let v = check::check_image_with_key_order(&bytes, PS, &order_of);
    assert!(v.is_empty(), "invariant violations: {v:#?}");
}

/// A run larger than the dirty-page limit spills mid-run: the content is
/// right and every committed image is clean.
#[test]
fn run_spills_mid_way() {
    for seq in [false, true] {
        let dir = TempDir::new();
        let env = open_opts(dir.path(), seq, Some(128 * PS as usize));
        let db = env.main_database();
        let mut txn = env.write_txn().unwrap();
        let mut m = BTreeMap::new();
        {
            let mut w = db.sorted_writer(&mut txn).unwrap();
            for i in 0..40_000 {
                let v = val(i, 9);
                w.put(&key(i), &v).unwrap();
                m.insert(key(i), v);
                if i % 5000 == 4999 {
                    // A key inside the tree, then the run resumes.
                    let v = val(i / 2, 4);
                    w.put(&key(i / 2), &v).unwrap();
                    m.insert(key(i / 2), v);
                }
            }
        }
        assert_eq!(dump(&db, &txn), model_vec(&m));
        txn.commit().unwrap();
        image(dir.path());
        let r = env.read_txn().unwrap();
        assert_eq!(dump(&db, &r), model_vec(&m));
    }
}

/// After a run on a sequential-writes tree, plain puts past the last key
/// still land (the run hands its spine to the finger).
#[test]
fn plain_puts_after_a_run() {
    let dir = TempDir::new();
    let env = open(dir.path(), true);
    let db = env.main_database();
    let mut txn = env.write_txn().unwrap();
    db.put_sorted(
        &mut txn,
        (0..3000)
            .map(key)
            .collect::<Vec<_>>()
            .iter()
            .map(|k| (k.as_slice(), b"a".as_slice())),
    )
    .unwrap();
    for i in 3000..6000 {
        db.put(&mut txn, &key(i), b"b").unwrap();
    }
    for i in (0..6000).step_by(3) {
        db.put(&mut txn, &key(i), b"c").unwrap();
    }
    assert_eq!(db.len(&txn).unwrap(), 6000);
    txn.commit().unwrap();
    image(dir.path());
}
