//! vector-layout: the storage-layout spike of ADR-0050. One phase of one
//! engine and one layout per invocation, one JSON line out.
//!
//! ```text
//! vector-layout <load|get|search|update> --engine <lmdb|zerodb> --layout <item|chunk> --dir <path> [options]
//! ```
//!
//! The records have the shape of hannoy's items for the cosine distance: a
//! 1-byte tag, a 4-byte header and `dims` 4-byte floats, all random bytes.
//! The two layouts:
//!
//! - `item`: one value per record under hannoy's 8-byte key
//!   (`BE(index: u16) ‖ mode ‖ BE(item: u32) ‖ layer`), as hannoy stores them.
//! - `chunk`: `--chunk` consecutive records per value, under the same key
//!   shape with the chunk number in place of the item. The value is a
//!   presence bitmap padded to 32 bytes, then the records at a fixed stride
//!   (the record length rounded up to 4 bytes).
//!
//! Phases:
//!
//! - `load`   write records `0..records`, `--batch` records per commit, then sync
//! - `get`    `--threads` threads; each operation is one read transaction
//!   reading one random record
//! - `search` as `get`, with `--per-txn` random records per read transaction,
//!   the shape of one hannoy query
//!
//! Reads pick records uniformly, or with `--zipf S` from a Zipf law of
//! exponent `S` over a fixed random order of the records, so the popular
//! records are scattered over the file and not packed in a few chunks. With
//! `--interval S` a read phase also writes one `interval` line every `S`
//! seconds (records read and device reads in that interval), to show when a
//! cache-limited run reaches its steady state.
//! - `update` one thread overwrites `--batch` random records per commit
//!
//! A read returns after it has read every byte of the record, and only those
//! bytes: in the chunk layout the rest of the chunk is not touched.

#[path = "../../kv-compare/src/stats.rs"]
#[allow(dead_code)]
mod stats;

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Barrier;
use std::time::{Duration, Instant};

use stats::{Histogram, Rng, Values};

/// hannoy's `NodeMode::Item`.
const MODE_ITEM: u8 = 3;
/// Bytes of the presence bitmap area at the head of a chunk value.
const CHUNK_HEAD_ALIGN: usize = 32;

/// The 8-byte hannoy key of item (or chunk) `id` in index 0.
fn key(id: u32) -> [u8; 8] {
    let mut k = [0u8; 8];
    k[2] = MODE_ITEM;
    k[3..7].copy_from_slice(&id.to_be_bytes());
    k
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Item,
    Chunk,
}

/// Where record `id` lives.
#[derive(Clone, Copy)]
struct Geometry {
    layout: Layout,
    /// Record bytes: tag, header, vector.
    record: usize,
    /// Records per chunk.
    chunk: usize,
    /// Distance between two records of a chunk.
    stride: usize,
    /// Offset of the first record in a chunk value.
    head: usize,
}

impl Geometry {
    fn new(layout: Layout, dims: usize, chunk: usize) -> Geometry {
        let record = 1 + 4 + 4 * dims;
        Geometry {
            layout,
            record,
            chunk,
            stride: record.next_multiple_of(4),
            head: chunk.div_ceil(8).next_multiple_of(CHUNK_HEAD_ALIGN),
        }
    }

    fn chunk_len(&self) -> usize {
        self.head + self.chunk * self.stride
    }

    /// The key holding record `id`, and the record's offset in its value.
    fn locate(&self, id: u64) -> ([u8; 8], usize) {
        match self.layout {
            Layout::Item => (key(id as u32), 0),
            Layout::Chunk => {
                let c = id / self.chunk as u64;
                let slot = (id % self.chunk as u64) as usize;
                (key(c as u32), self.head + slot * self.stride)
            }
        }
    }

    /// Whether the chunk value `v` holds record `id`, from its bitmap.
    fn present(&self, v: &[u8], id: u64) -> bool {
        let slot = (id % self.chunk as u64) as usize;
        v[slot / 8] & (1 << (slot % 8)) != 0
    }
}

/// Read every byte of a record, as a distance computation would.
fn touch(record: &[u8]) -> usize {
    std::hint::black_box(record.iter().fold(0u8, |acc, b| acc ^ b));
    record.len()
}

/// One write: whole values to store, or byte ranges to patch in place of
/// part of an existing value (read, modify, write back the whole value).
enum Write {
    Put(Vec<u8>, Vec<u8>),
    Patch(Vec<u8>, Vec<(usize, Vec<u8>)>),
}

trait Store: Sync {
    /// Apply every write in one commit.
    fn write(&self, writes: &[Write]);
    /// In one read transaction, call `f` with the value of each key.
    fn read(&self, keys: &[[u8; 8]], f: &mut dyn FnMut(usize, &[u8]));
    fn sync(&self);
}

// LMDB and ZeroDB: one body over the two API-identical heed crates.
macro_rules! heed_store {
    ($module:ident, $heed:ident, $zerodb:tt) => {
        mod $module {
            use std::path::Path;

            use $heed::types::Bytes;
            use $heed::{Database, Env, EnvFlags, EnvOpenOptions, WithoutTls};

            use super::Write;

            pub struct Heed {
                env: Env<WithoutTls>,
                db: Database<Bytes, Bytes>,
            }

            impl Heed {
                #[allow(unused_variables, unused_mut)]
                pub fn open(dir: &Path, map: usize, page: Option<u32>, read_ahead: bool) -> Heed {
                    std::fs::create_dir_all(dir).expect("create dir");
                    let mut opts = EnvOpenOptions::new().read_txn_without_tls();
                    opts.map_size(map);
                    heed_store!(@page opts, page, $zerodb);
                    let mut flags = EnvFlags::NO_SYNC;
                    if !read_ahead {
                        flags |= EnvFlags::NO_READ_AHEAD;
                    }
                    // SAFETY: one process opens this private benchmark
                    // directory, whose file this benchmark created with the
                    // same engine; NO_SYNC and NO_READ_AHEAD change durability
                    // and I/O hints only.
                    let env = unsafe {
                        opts.flags(flags);
                        opts.open(dir)
                    }
                    .expect("open env");
                    let mut w = env.write_txn().expect("write_txn");
                    let db = env.create_database(&mut w, None).expect("create_database");
                    w.commit().expect("commit");
                    Heed { env, db }
                }
            }

            impl super::Store for Heed {
                fn write(&self, writes: &[Write]) {
                    let mut w = self.env.write_txn().expect("write_txn");
                    for op in writes {
                        match op {
                            Write::Put(k, v) => self.db.put(&mut w, k, v).expect("put"),
                            Write::Patch(k, edits) => {
                                let mut v = self
                                    .db
                                    .get(&w, k)
                                    .expect("get")
                                    .expect("patched value exists")
                                    .to_vec();
                                for (off, bytes) in edits {
                                    v[*off..*off + bytes.len()].copy_from_slice(bytes);
                                }
                                self.db.put(&mut w, k, &v).expect("put");
                            }
                        }
                    }
                    w.commit().expect("commit");
                }

                fn read(&self, keys: &[[u8; 8]], f: &mut dyn FnMut(usize, &[u8])) {
                    let r = self.env.read_txn().expect("read_txn");
                    for (i, k) in keys.iter().enumerate() {
                        let v = self.db.get(&r, &k[..]).expect("get").expect("record exists");
                        f(i, v);
                    }
                }

                fn sync(&self) {
                    self.env.force_sync().expect("force_sync");
                }
            }
        }
    };
    (@page $opts:ident, $page:ident, no) => {
        assert!($page.is_none(), "LMDB always uses the OS page size");
    };
    (@page $opts:ident, $page:ident, yes) => {
        if let Some(size) = $page {
            $opts.page_size(size);
        }
    };
}

heed_store!(lmdb, heed, no);
heed_store!(zerodb, heed_zerodb, yes);

struct Args {
    phase: String,
    engine: String,
    layout: Layout,
    dir: PathBuf,
    records: u64,
    dims: usize,
    chunk: usize,
    threads: usize,
    seconds: u64,
    warmup: u64,
    batch: usize,
    per_txn: usize,
    page_kib: u64,
    read_ahead: bool,
    map_gib: u64,
    label: String,
    out: Option<PathBuf>,
    /// Zipf exponent of the read distribution; 0 is uniform.
    zipf: f64,
    interval: u64,
}

fn usage() -> ! {
    eprintln!(
        "usage: vector-layout <load|get|search|update> --engine <lmdb|zerodb> --layout <item|chunk> --dir <path>\n\
         \x20 [--records N] [--dims D] [--chunk C] [--threads T] [--seconds S] [--warmup S]\n\
         \x20 [--batch K] [--per-txn P] [--page-kib K] [--read-ahead] [--map-gib G] [--label X] [--out FILE]\n\
         \x20 [--zipf S] [--interval S]"
    );
    std::process::exit(2)
}

fn parse() -> Args {
    let mut it = std::env::args().skip(1);
    let phase = it.next().unwrap_or_else(|| usage());
    let mut a = Args {
        phase,
        engine: String::new(),
        layout: Layout::Item,
        dir: PathBuf::new(),
        records: 500_000,
        dims: 768,
        chunk: 64,
        threads: 1,
        seconds: 20,
        warmup: 0,
        batch: 0,
        per_txn: 200,
        page_kib: 0,
        read_ahead: false,
        map_gib: 256,
        label: String::new(),
        out: None,
        zipf: 0.0,
        interval: 0,
    };
    while let Some(flag) = it.next() {
        if flag == "--read-ahead" {
            a.read_ahead = true;
            continue;
        }
        let v = it.next().unwrap_or_else(|| usage());
        let num = || {
            v.replace('_', "")
                .parse::<u64>()
                .unwrap_or_else(|_| usage())
        };
        match flag.as_str() {
            "--engine" => a.engine = v.clone(),
            "--layout" => {
                a.layout = match v.as_str() {
                    "item" => Layout::Item,
                    "chunk" => Layout::Chunk,
                    _ => usage(),
                }
            }
            "--dir" => a.dir = PathBuf::from(&v),
            "--records" => a.records = num(),
            "--dims" => a.dims = num() as usize,
            "--chunk" => a.chunk = num() as usize,
            "--threads" => a.threads = num() as usize,
            "--seconds" => a.seconds = num(),
            "--warmup" => a.warmup = num(),
            "--batch" => a.batch = num() as usize,
            "--per-txn" => a.per_txn = num() as usize,
            "--page-kib" => a.page_kib = num(),
            "--map-gib" => a.map_gib = num(),
            "--label" => a.label = v.clone(),
            "--out" => a.out = Some(PathBuf::from(&v)),
            "--zipf" => a.zipf = v.parse().unwrap_or_else(|_| usage()),
            "--interval" => a.interval = num(),
            _ => usage(),
        }
    }
    if a.engine.is_empty() || a.dir.as_os_str().is_empty() || a.chunk == 0 {
        usage();
    }
    if a.batch == 0 {
        a.batch = if a.phase == "load" { 10_240 } else { 100 };
    }
    a
}

/// What one phase measured.
#[derive(Default)]
struct Outcome {
    secs: f64,
    /// Latency of one read operation (one read transaction).
    reads: Histogram,
    /// Records read.
    records_read: u64,
    /// Latency of one commit.
    commits: Histogram,
    records_written: u64,
    /// Bytes handed to `put`: what the commits had to write as values.
    value_bytes_written: u64,
    /// Device reads over the measured part of a read phase (after warm-up).
    device_reads: Option<(u64, u64)>,
}

/// The record ids a read phase picks.
enum Picker {
    Uniform(u64),
    /// Cumulative Zipf weights by rank; rank `r` is record `scatter(r)`.
    Zipf(Vec<f64>),
}

impl Picker {
    fn new(records: u64, s: f64) -> Picker {
        if s == 0.0 {
            return Picker::Uniform(records);
        }
        let mut acc = 0.0;
        let mut cdf: Vec<f64> = (1..=records)
            .map(|r| {
                acc += (r as f64).powf(-s);
                acc
            })
            .collect();
        for c in &mut cdf {
            *c /= acc;
        }
        Picker::Zipf(cdf)
    }

    fn pick(&self, rng: &mut Rng) -> u64 {
        match self {
            Picker::Uniform(n) => rng.below(*n),
            Picker::Zipf(cdf) => {
                let u = (rng.next() >> 11) as f64 / (1u64 << 53) as f64;
                let rank = cdf.partition_point(|&c| c < u).min(cdf.len() - 1) as u64;
                scatter(rank, cdf.len() as u64)
            }
        }
    }
}

/// A fixed bijection of `0..n` that spreads neighbouring ranks over the
/// whole id range: `rank × m + 7 mod n`, with `m` coprime to `n`.
fn scatter(rank: u64, n: u64) -> u64 {
    let mut m = (n as f64 * 0.618_033_988_7) as u64 | 1;
    while gcd(m, n) != 1 {
        m += 2;
    }
    ((rank as u128 * m as u128 + 7) % n as u128) as u64
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

/// The writes that store records `ids` with fresh contents (`salt`).
fn writes_for(g: &Geometry, values: &Values, ids: &[u64], salt: u64, fresh: bool) -> Vec<Write> {
    let rec = |id: u64| {
        values
            .get(id.wrapping_mul(0x9e37_79b9).wrapping_add(salt))
            .to_vec()
    };
    match g.layout {
        Layout::Item => ids
            .iter()
            .map(|&id| Write::Put(key(id as u32).to_vec(), rec(id)))
            .collect(),
        Layout::Chunk => {
            // Group by chunk, in key order.
            let mut by_chunk: std::collections::BTreeMap<u64, Vec<u64>> = Default::default();
            for &id in ids {
                by_chunk.entry(id / g.chunk as u64).or_default().push(id);
            }
            by_chunk
                .into_iter()
                .map(|(c, ids)| {
                    let k = key(c as u32).to_vec();
                    if fresh {
                        // A new chunk: bitmap plus every record it holds.
                        let mut v = vec![0u8; g.chunk_len()];
                        for id in ids {
                            let (_, off) = g.locate(id);
                            let slot = (id % g.chunk as u64) as usize;
                            v[slot / 8] |= 1 << (slot % 8);
                            v[off..off + g.record].copy_from_slice(&rec(id));
                        }
                        Write::Put(k, v)
                    } else {
                        let edits = ids.iter().map(|&id| (g.locate(id).1, rec(id))).collect();
                        Write::Patch(k, edits)
                    }
                })
                .collect()
        }
    }
}

fn value_bytes(g: &Geometry, writes: &[Write]) -> u64 {
    writes
        .iter()
        .map(|w| match w {
            Write::Put(_, v) => v.len() as u64,
            Write::Patch(..) => g.chunk_len() as u64,
        })
        .sum()
}

/// `threads` readers for `warmup` then `seconds` seconds; each operation
/// reads `per_op` random records in one read transaction.
fn read_phase(a: &Args, g: &Geometry, store: &dyn Store, per_op: usize) -> Outcome {
    let stop = AtomicBool::new(false);
    let measuring = AtomicBool::new(a.warmup == 0);
    let done = AtomicU64::new(0);
    let picker = Picker::new(a.records, a.zipf);
    // Readers start together, after the main thread has taken the baseline
    // of a phase with no warm-up.
    let go = Barrier::new(a.threads + 1);
    let mut out = Outcome::default();
    let mut start = Instant::now();
    let mut reads_start = None;
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..a.threads)
            .map(|t| {
                let (stop, measuring, done, picker, go) = (&stop, &measuring, &done, &picker, &go);
                s.spawn(move || {
                    let mut rng = Rng::new(0x1000 + t as u64);
                    let mut h = Histogram::new();
                    let mut n = 0u64;
                    let mut ids = vec![0u64; per_op];
                    let mut keys = vec![[0u8; 8]; per_op];
                    let mut offs = vec![0usize; per_op];
                    go.wait();
                    // Relaxed: the flags only need to be seen eventually.
                    while !stop.load(Ordering::Relaxed) {
                        for i in 0..per_op {
                            ids[i] = picker.pick(&mut rng);
                            (keys[i], offs[i]) = g.locate(ids[i]);
                        }
                        let t0 = Instant::now();
                        store.read(&keys, &mut |i, v| {
                            let rec = match g.layout {
                                Layout::Item => v,
                                Layout::Chunk => {
                                    assert!(g.present(v, ids[i]), "record missing from its chunk");
                                    &v[offs[i]..offs[i] + g.record]
                                }
                            };
                            assert_eq!(touch(rec), g.record);
                        });
                        done.fetch_add(per_op as u64, Ordering::Relaxed);
                        if measuring.load(Ordering::Relaxed) {
                            h.record(t0.elapsed().as_nanos() as u64);
                            n += per_op as u64;
                        }
                    }
                    (h, n)
                })
            })
            .collect();
        // Sleep until `until`, writing an interval line every `a.interval`
        // seconds on the way.
        let t_begin = Instant::now();
        let mut last = (Instant::now(), 0u64, stats::device_reads());
        let mut wait = |until: Instant| loop {
            let now = Instant::now();
            if now >= until {
                return;
            }
            if a.interval == 0 {
                std::thread::sleep(until - now);
                return;
            }
            let next = (last.0 + Duration::from_secs(a.interval)).min(until);
            std::thread::sleep(next.saturating_duration_since(now));
            if next - last.0 >= Duration::from_secs(a.interval) {
                let n = done.load(Ordering::Relaxed);
                let reads = stats::device_reads();
                let dt = next.duration_since(last.0).as_secs_f64();
                let ios = reads.zip(last.2).map(|(r, b)| r.0 - b.0);
                interval_line(
                    a,
                    t_begin.elapsed().as_secs_f64(),
                    (n - last.1) as f64 / dt,
                    ios.map(|i| i as f64 / (n - last.1).max(1) as f64),
                );
                last = (next, n, reads);
            }
        };
        if a.warmup > 0 {
            go.wait();
            wait(Instant::now() + Duration::from_secs(a.warmup));
            start = Instant::now();
            reads_start = stats::device_reads();
            measuring.store(true, Ordering::Relaxed);
        } else {
            // `measuring` is already set: take the baseline, then release.
            start = Instant::now();
            reads_start = stats::device_reads();
            go.wait();
        }
        wait(start + Duration::from_secs(a.seconds));
        stop.store(true, Ordering::Relaxed);
        for h in handles {
            let (h, n) = h.join().expect("reader thread");
            out.reads.merge(&h);
            out.records_read += n;
        }
    });
    // After the joins: the transactions in flight at `stop` are counted in
    // records, time and device reads alike.
    out.secs = start.elapsed().as_secs_f64();
    out.device_reads = reads_start
        .zip(stats::device_reads())
        .map(|(b, a)| (a.0 - b.0, a.1 - b.1));
    out
}

/// `v` as a JSON string literal, quotes included.
fn json_str(v: &str) -> String {
    let mut out = String::with_capacity(v.len() + 2);
    out.push('"');
    for c in v.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => write!(out, "\\u{:04x}", c as u32).unwrap(),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// One `interval` line on stdout and in `--out`.
fn interval_line(a: &Args, t: f64, records_per_sec: f64, ios_per_record: Option<f64>) {
    let line = format!(
        "{{\"phase\":\"interval\",\"of\":\"{}\",\"layout\":\"{}\",\"dims\":{},\"zipf\":{},\"label\":{},\
         \"t\":{:.1},\"records_read_per_sec\":{:.1},\"device_read_ios_per_record\":{}}}",
        a.phase,
        if a.layout == Layout::Item { "item" } else { "chunk" },
        a.dims,
        a.zipf,
        json_str(&a.label),
        t,
        records_per_sec,
        ios_per_record.map_or("null".to_string(), |v| format!("{v:.3}")),
    );
    println!("{line}");
    append(a, &line);
}

fn append(a: &Args, line: &str) {
    if let Some(path) = &a.out {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open --out");
        writeln!(f, "{line}").expect("write --out");
    }
}

fn main() {
    let a = parse();
    let g = Geometry::new(a.layout, a.dims, a.chunk);
    let page = (a.page_kib > 0).then_some((a.page_kib << 10) as u32);
    let map = (a.map_gib << 30) as usize;
    let store: Box<dyn Store> = match a.engine.as_str() {
        "lmdb" => Box::new(lmdb::Heed::open(&a.dir, map, page, a.read_ahead)),
        "zerodb" => Box::new(zerodb::Heed::open(&a.dir, map, page, a.read_ahead)),
        _ => usage(),
    };
    let values = Values::new(g.record);
    let written_before = stats::written_bytes();
    let reads_before = stats::device_reads();

    let out = match a.phase.as_str() {
        "load" => {
            // Batches are whole chunks, so every chunk is written once.
            let batch = (a.batch as u64).next_multiple_of(g.chunk as u64);
            let mut out = Outcome::default();
            let t = Instant::now();
            let mut lo = 0;
            while lo < a.records {
                let hi = (lo + batch).min(a.records);
                let ids: Vec<u64> = (lo..hi).collect();
                let writes = writes_for(&g, &values, &ids, 0, true);
                out.value_bytes_written += value_bytes(&g, &writes);
                let t0 = Instant::now();
                store.write(&writes);
                out.commits.record(t0.elapsed().as_nanos() as u64);
                out.records_written += ids.len() as u64;
                lo = hi;
            }
            store.sync();
            out.secs = t.elapsed().as_secs_f64();
            out
        }
        "get" => read_phase(&a, &g, store.as_ref(), 1),
        "search" => read_phase(&a, &g, store.as_ref(), a.per_txn),
        "update" => {
            let mut rng = Rng::new(0x0bad_5eed ^ a.batch as u64);
            let mut out = Outcome::default();
            let t = Instant::now();
            let deadline = t + Duration::from_secs(a.seconds);
            let mut salt = 1u64;
            while Instant::now() < deadline {
                let ids: Vec<u64> = (0..a.batch).map(|_| rng.below(a.records)).collect();
                let writes = writes_for(&g, &values, &ids, salt, false);
                salt += 1;
                out.value_bytes_written += value_bytes(&g, &writes);
                let t0 = Instant::now();
                store.write(&writes);
                out.commits.record(t0.elapsed().as_nanos() as u64);
                out.records_written += ids.len() as u64;
            }
            out.secs = t.elapsed().as_secs_f64();
            out
        }
        _ => usage(),
    };

    let device_reads = out.device_reads.or_else(|| {
        reads_before
            .zip(stats::device_reads())
            .map(|(b, a)| (a.0 - b.0, a.1 - b.1))
    });
    let disk = stats::disk_bytes(&a.dir);
    drop(store);
    let written = written_before
        .zip(stats::written_bytes())
        .map(|(b, a)| a - b);
    let line = report(&a, &g, &out, disk, written, device_reads);
    println!("{line}");
    append(&a, &line);
}

fn report(
    a: &Args,
    g: &Geometry,
    o: &Outcome,
    disk: u64,
    written: Option<u64>,
    device_reads: Option<(u64, u64)>,
) -> String {
    let us = |ns: u64| ns as f64 / 1000.0;
    let opt = |v: Option<u64>| v.map_or("null".to_string(), |v| v.to_string());
    let layout = match a.layout {
        Layout::Item => "item",
        Layout::Chunk => "chunk",
    };
    let mut s = String::new();
    write!(
        s,
        "{{\"engine\":\"{}\",\"layout\":\"{}\",\"phase\":\"{}\",\"label\":{},\"records\":{},\
         \"dims\":{},\"record_bytes\":{},\"chunk\":{},\"page_kib\":{},\"read_ahead\":{},\
         \"threads\":{},\"batch\":{},\"per_txn\":{},\"zipf\":{},\"warmup\":{},\"secs\":{:.3},",
        a.engine,
        layout,
        a.phase,
        json_str(&a.label),
        a.records,
        a.dims,
        g.record,
        a.chunk,
        a.page_kib,
        a.read_ahead,
        a.threads,
        a.batch,
        a.per_txn,
        a.zipf,
        a.warmup,
        o.secs
    )
    .unwrap();
    write!(
        s,
        "\"ops\":{},\"ops_per_sec\":{:.1},\"records_read_per_sec\":{:.1},\"op_p50_us\":{:.2},\
         \"op_p99_us\":{:.2},\"op_p999_us\":{:.2},",
        o.reads.count(),
        o.reads.count() as f64 / o.secs,
        o.records_read as f64 / o.secs,
        us(o.reads.quantile(0.50)),
        us(o.reads.quantile(0.99)),
        us(o.reads.quantile(0.999)),
    )
    .unwrap();
    write!(
        s,
        "\"commits\":{},\"records_written\":{},\"records_written_per_sec\":{:.1},\
         \"commit_p50_us\":{:.2},\"commit_p99_us\":{:.2},\"value_bytes_written\":{},",
        o.commits.count(),
        o.records_written,
        o.records_written as f64 / o.secs,
        us(o.commits.quantile(0.50)),
        us(o.commits.quantile(0.99)),
        o.value_bytes_written,
    )
    .unwrap();
    write!(
        s,
        "\"data_bytes\":{},\"disk_bytes\":{},\"written_bytes\":{},\"device_read_ios\":{},\
         \"device_read_bytes\":{},\"peak_rss_bytes\":{}}}",
        a.records * g.record as u64,
        disk,
        opt(written),
        opt(device_reads.map(|r| r.0)),
        opt(device_reads.map(|r| r.1)),
        stats::peak_rss(),
    )
    .unwrap();
    s
}
