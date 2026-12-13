//! Differential scripts for sorted-run puts (SPEC 03 §6.7, ADR-0054).
//!
//! LMDB has no batch put: the closest semantics of ZeroDB's `put_sorted` is
//! a loop of `mdb_put`. A [`Script`] is a sequence of write transactions
//! whose steps are runs, single puts and deletes. The fork applies each run
//! as a loop of plain puts; ZeroDB applies it with `put_sorted`, natively or
//! through the heed adapter. The contents must agree inside every
//! transaction and after every commit or abort.
//!
//! The script has its own decoder, so the `Op` model and the seeds recorded
//! for it are unchanged.

use arbitrary::Unstructured;
use heed::types::Bytes;
use heed::WithoutTls;

use crate::tempdir::TempDir;

const MAP: usize = 256 << 20;

/// One step of a write transaction.
#[derive(Debug, Clone)]
pub enum Step {
    /// A run: `put_sorted` in ZeroDB, a loop of plain puts in the fork.
    Run(Vec<(Vec<u8>, Vec<u8>)>),
    /// A plain put.
    Put(Vec<u8>, Vec<u8>),
    /// A delete.
    Del(Vec<u8>),
}

/// One write transaction.
#[derive(Debug, Clone)]
pub struct Txn {
    /// Its steps, in order.
    pub steps: Vec<Step>,
    /// Commit (`true`) or abort at the end.
    pub commit: bool,
}

/// A sequence of write transactions on one database.
pub type Script = Vec<Txn>;

/// The ZeroDB side of a comparison.
#[derive(Debug, Clone, Copy)]
pub enum Candidate {
    /// The native `zerodb` API.
    Native,
    /// The heed adapter (`heed-zerodb`).
    HeedAdapter,
}

fn key(n: u32) -> Vec<u8> {
    format!("k{n:06}").into_bytes()
}

/// Decode a script from fuzz or proptest bytes. Keys are drawn mostly
/// ascending past the highest key drawn so far, with keys equal to it,
/// inside the range drawn so far, and out of order mixed in; values are
/// small, with an occasional overflow value.
pub fn decode(data: &[u8]) -> Script {
    let mut u = Unstructured::new(data);
    let mut script = Vec::new();
    let mut top = 0u32;
    let n_txn = u.int_in_range(1..=6u8).unwrap_or(1);
    for _ in 0..n_txn {
        let mut steps = Vec::new();
        let n_steps = u.int_in_range(1..=8u8).unwrap_or(1);
        for _ in 0..n_steps {
            let kind = u.int_in_range(0..=5u8).unwrap_or(0);
            match kind {
                0..=2 => {
                    let len = u.int_in_range(0..=255u8).unwrap_or(0) as usize * 4;
                    let mut run = Vec::with_capacity(len);
                    for _ in 0..len {
                        let n = draw_key(&mut u, &mut top);
                        run.push((key(n), draw_val(&mut u)));
                    }
                    steps.push(Step::Run(run));
                }
                3 | 4 => {
                    let n = draw_key(&mut u, &mut top);
                    steps.push(Step::Put(key(n), draw_val(&mut u)));
                }
                _ => {
                    let n = u.int_in_range(0..=top).unwrap_or(0);
                    steps.push(Step::Del(key(n)));
                }
            }
        }
        let commit = u.int_in_range(0..=3u8).unwrap_or(1) != 0;
        script.push(Txn { steps, commit });
    }
    script
}

fn draw_key(u: &mut Unstructured<'_>, top: &mut u32) -> u32 {
    match u.int_in_range(0..=9u8).unwrap_or(9) {
        0 => *top,
        1 => u.int_in_range(0..=*top).unwrap_or(0),
        2 => top.saturating_sub(u.int_in_range(0..=40u32).unwrap_or(0)),
        _ => {
            *top = top.saturating_add(1 + u.int_in_range(0..=3u32).unwrap_or(0));
            *top
        }
    }
}

fn draw_val(u: &mut Unstructured<'_>) -> Vec<u8> {
    let tag = u.arbitrary::<u8>().unwrap_or(0);
    let len = match u.int_in_range(0..=31u8).unwrap_or(0) {
        0 => 5000 + u.int_in_range(0..=9000usize).unwrap_or(0),
        n => usize::from(n) * 9,
    };
    vec![tag; len]
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

trait Side {
    fn begin(&mut self);
    fn step(&mut self, step: &Step);
    fn rows(&self) -> Rows;
    fn end(&mut self, commit: bool);
    fn committed(&self) -> Rows;
}

// In the three sides below `txn` is declared before `env`: fields drop in
// declaration order, so an open transaction drops before its environment,
// also when a failed assertion unwinds mid-transaction.
struct Fork {
    txn: Option<heed::RwTxn<'static>>,
    env: heed::Env<WithoutTls>,
    db: heed::Database<Bytes, Bytes>,
}

impl Fork {
    fn new(dir: &std::path::Path) -> Fork {
        let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
        opts.map_size(MAP);
        // SAFETY: a private temp dir, opened once, by this thread only.
        let env = unsafe { opts.open(dir) }.expect("open lmdb env");
        let mut w = env.write_txn().expect("wtxn");
        let db = env.create_database(&mut w, None).expect("create db");
        w.commit().expect("commit");
        Fork { env, db, txn: None }
    }
}

impl Side for Fork {
    fn begin(&mut self) {
        let txn = self.env.write_txn().expect("wtxn");
        // SAFETY: the txn is dropped in `end`, or on unwind before `self.env`,
        // which is declared after it in the same struct.
        self.txn =
            Some(unsafe { std::mem::transmute::<heed::RwTxn<'_>, heed::RwTxn<'static>>(txn) });
    }
    fn step(&mut self, step: &Step) {
        let txn = self.txn.as_mut().expect("in a txn");
        match step {
            Step::Run(run) => {
                for (k, v) in run {
                    self.db.put(txn, k, v).expect("put");
                }
            }
            Step::Put(k, v) => self.db.put(txn, k, v).expect("put"),
            Step::Del(k) => {
                self.db.delete(txn, k).expect("delete");
            }
        }
    }
    fn rows(&self) -> Rows {
        let txn = self.txn.as_ref().expect("in a txn");
        let it = self.db.iter(txn).expect("iter");
        it.map(|r| {
            let (k, v) = r.expect("row");
            (k.to_vec(), v.to_vec())
        })
        .collect()
    }
    fn end(&mut self, commit: bool) {
        let txn = self.txn.take().expect("in a txn");
        if commit {
            txn.commit().expect("commit");
        } else {
            txn.abort();
        }
    }
    fn committed(&self) -> Rows {
        let r = self.env.read_txn().expect("rtxn");
        let it = self.db.iter(&r).expect("iter");
        it.map(|row| {
            let (k, v) = row.expect("row");
            (k.to_vec(), v.to_vec())
        })
        .collect()
    }
}

struct Native {
    txn: Option<zerodb::RwTxn<'static>>,
    env: zerodb::Env,
    dir: std::path::PathBuf,
    psize: u32,
}

impl Side for Native {
    fn begin(&mut self) {
        let txn = self.env.write_txn().expect("wtxn");
        // SAFETY: the txn is dropped in `end`, or on unwind before `self.env`,
        // which is declared after it in the same struct.
        self.txn =
            Some(unsafe { std::mem::transmute::<zerodb::RwTxn<'_>, zerodb::RwTxn<'static>>(txn) });
    }
    fn step(&mut self, step: &Step) {
        let db = self.env.main_database();
        let txn = self.txn.as_mut().expect("in a txn");
        match step {
            Step::Run(run) => db
                .put_sorted(txn, run.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
                .expect("put_sorted"),
            Step::Put(k, v) => db.put(txn, k, v).expect("put"),
            Step::Del(k) => {
                db.delete(txn, k).expect("delete");
            }
        }
    }
    fn rows(&self) -> Rows {
        let db = self.env.main_database();
        let txn = self.txn.as_ref().expect("in a txn");
        db.iter(txn)
            .map(|r| {
                let (k, v) = r.expect("row");
                (k.to_vec(), v.to_vec())
            })
            .collect()
    }
    fn end(&mut self, commit: bool) {
        let txn = self.txn.take().expect("in a txn");
        if commit {
            txn.commit().expect("commit");
            let bytes = std::fs::read(self.dir.join(zerodb::DATA_FILE_NAME)).expect("read");
            let v = zerodb::check::check_image(&bytes, self.psize);
            assert!(v.is_empty(), "invariant violations: {v:#?}");
        } else {
            txn.abort();
        }
    }
    fn committed(&self) -> Rows {
        let db = self.env.main_database();
        let r = self.env.read_txn().expect("rtxn");
        db.iter(&r)
            .map(|row| {
                let (k, v) = row.expect("row");
                (k.to_vec(), v.to_vec())
            })
            .collect()
    }
}

struct Adapter {
    txn: Option<heed_zerodb::RwTxn<'static>>,
    env: heed_zerodb::Env<heed_zerodb::WithoutTls>,
    db: heed_zerodb::Database<heed_zerodb::types::Bytes, heed_zerodb::types::Bytes>,
}

impl Side for Adapter {
    fn begin(&mut self) {
        let txn = self.env.write_txn().expect("wtxn");
        // SAFETY: the txn is dropped in `end`, or on unwind before `self.env`,
        // which is declared after it in the same struct.
        self.txn = Some(unsafe {
            std::mem::transmute::<heed_zerodb::RwTxn<'_>, heed_zerodb::RwTxn<'static>>(txn)
        });
    }
    fn step(&mut self, step: &Step) {
        let txn = self.txn.as_mut().expect("in a txn");
        match step {
            Step::Run(run) => self
                .db
                .put_sorted(txn, run.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
                .expect("put_sorted"),
            Step::Put(k, v) => self.db.put(txn, k, v).expect("put"),
            Step::Del(k) => {
                self.db.delete(txn, k).expect("delete");
            }
        }
    }
    fn rows(&self) -> Rows {
        let txn = self.txn.as_ref().expect("in a txn");
        self.db
            .iter(txn)
            .expect("iter")
            .map(|r| {
                let (k, v) = r.expect("row");
                (k.to_vec(), v.to_vec())
            })
            .collect()
    }
    fn end(&mut self, commit: bool) {
        let txn = self.txn.take().expect("in a txn");
        if commit {
            txn.commit().expect("commit");
        } else {
            txn.abort();
        }
    }
    fn committed(&self) -> Rows {
        let r = self.env.read_txn().expect("rtxn");
        self.db
            .iter(&r)
            .expect("iter")
            .map(|row| {
                let (k, v) = row.expect("row");
                (k.to_vec(), v.to_vec())
            })
            .collect()
    }
}

/// Run `script` on the fork and on `candidate`, with the sequential-writes
/// setting `seq` on the ZeroDB side, and compare the contents after every
/// step group, commit and abort. Panics on the first divergence.
pub fn compare(script: &Script, candidate: Candidate, seq: bool) {
    let fdir = TempDir::new().expect("tempdir");
    let zdir = TempDir::new().expect("tempdir");
    let mut fork = Fork::new(fdir.path());
    let psize = 4096;
    let mut zside: Box<dyn Side> = match candidate {
        Candidate::Native => {
            let mut opts = zerodb::EnvOpenOptions::new();
            opts.map_size(MAP);
            opts.page_size(psize);
            opts.sequential_writes(seq);
            // SAFETY: only ZeroDB writes this environment's files.
            let env = unsafe { opts.open(zdir.path()) }.expect("open zerodb env");
            Box::new(Native {
                env,
                dir: zdir.path().to_path_buf(),
                psize,
                txn: None,
            })
        }
        Candidate::HeedAdapter => {
            let mut opts = heed_zerodb::EnvOpenOptions::new().read_txn_without_tls();
            opts.map_size(MAP);
            opts.sequential_writes(seq);
            // SAFETY: only ZeroDB writes this environment's files.
            let env = unsafe { opts.open(zdir.path()) }.expect("open adapter env");
            let mut w = env.write_txn().expect("wtxn");
            let db = env.create_database(&mut w, None).expect("create db");
            w.commit().expect("commit");
            Box::new(Adapter { env, db, txn: None })
        }
    };
    for (t, txn) in script.iter().enumerate() {
        fork.begin();
        zside.begin();
        for (s, step) in txn.steps.iter().enumerate() {
            fork.step(step);
            zside.step(step);
            assert!(
                fork.rows() == zside.rows(),
                "contents diverge in txn {t} after step {s} ({candidate:?}, seq {seq})"
            );
        }
        fork.end(txn.commit);
        zside.end(txn.commit);
        assert!(
            fork.committed() == zside.committed(),
            "committed contents diverge after txn {t} ({candidate:?}, seq {seq})"
        );
    }
}
