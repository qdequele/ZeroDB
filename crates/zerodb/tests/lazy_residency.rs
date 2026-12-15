//! A read-only environment over a region filled on demand (ADR-0052,
//! spike): the image is written by a normal environment, then opened over a
//! heap region that starts empty except for the meta pages. Every read must
//! return what the image holds, fill only the fetch units it touches, and
//! report a failed fill as an I/O error.

mod common;
use common::TempDir;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use zerodb::EnvOpenOptions;
use zerodb_core::env::{open_with_backing, Backing, DurabilityFlags, Env, MapPages, MapView};
use zerodb_core::error::Error;
use zerodb_core::page::{Residency, UnitSource};

const PS: u32 = 4096;
const MAP: usize = 16 << 20;
const UNIT: usize = 64 << 10;
const KEYS: u32 = 4000;

fn key(i: u32) -> [u8; 4] {
    i.to_be_bytes()
}

/// Values of 300 bytes, and every 97th one 20 000 bytes (an overflow run).
fn value(i: u32) -> Vec<u8> {
    let len = if i.is_multiple_of(97) { 20_000 } else { 300 };
    (0..len).map(|j| (i as usize + j) as u8).collect()
}

/// The data file of an environment holding `KEYS` entries.
fn image() -> Vec<u8> {
    let dir = TempDir::new();
    let mut opts = EnvOpenOptions::new();
    opts.map_size(MAP);
    opts.page_size(PS);
    // SAFETY: only ZeroDB writes this environment's files.
    let env = unsafe { opts.open(dir.path()) }.expect("open env");
    let db = env.main_database();
    let mut wtxn = env.write_txn().unwrap();
    for i in 0..KEYS {
        db.put(&mut wtxn, &key(i), &value(i)).unwrap();
    }
    wtxn.commit().unwrap();
    drop(env);
    std::fs::read(dir.path().join(zerodb::DATA_FILE_NAME)).expect("read the data file")
}

/// A heap region, written only by fills of units no lent slice covers.
struct Region {
    ptr: *mut u8,
    len: usize,
    image: Vec<u8>,
    fills: AtomicU64,
    fail: AtomicBool,
}

// SAFETY: the region is written only through `fill`, under the residency
// rule: a unit is stored to once, before any slice covering it is lent.
unsafe impl Send for Region {}
// SAFETY: as for `Send`.
unsafe impl Sync for Region {}

impl Region {
    fn new(image: Vec<u8>) -> Region {
        let buf = vec![0u8; MAP].into_boxed_slice();
        let len = buf.len();
        Region {
            ptr: Box::into_raw(buf).cast::<u8>(),
            len,
            image,
            fills: AtomicU64::new(0),
            fail: AtomicBool::new(false),
        }
    }

    /// Copy the image bytes of `unit` into the region.
    fn copy_unit(&self, unit: u64) {
        let start = unit as usize * UNIT;
        let end = (start + UNIT).min(self.image.len());
        if start < end {
            // SAFETY: `[start, end)` lies inside both buffers, which do not
            // overlap, and no slice of the region covers the unit yet.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.image.as_ptr().add(start),
                    self.ptr.add(start),
                    end - start,
                );
            }
        }
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `len` come from `Box::into_raw` of a boxed slice.
        drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(self.ptr, self.len)) });
    }
}

struct Filler(Arc<Region>);

impl UnitSource for Filler {
    fn fill(&self, unit: u64) -> std::io::Result<()> {
        if self.0.fail.load(Ordering::Relaxed) {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        self.0.copy_unit(unit);
        self.0.fills.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct LazyHeap {
    region: Arc<Region>,
    residency: Residency,
}

impl Backing for LazyHeap {
    fn view(&self) -> MapView<'_> {
        // SAFETY: the region lives as long as `self` and is written only
        // under the residency rule (see `Region`).
        let pages = unsafe { MapPages::from_raw_parts(self.region.ptr, self.region.len) };
        MapView {
            pages: pages.with_residency(&self.residency),
            map_size: MAP as u64,
        }
    }
    fn real_disk_size(&self) -> std::io::Result<u64> {
        Ok(self.region.image.len() as u64)
    }
    fn try_clone_file(&self) -> std::io::Result<std::fs::File> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

fn open_lazy(tag: &str) -> (Env, Arc<Region>) {
    let region = Arc::new(Region::new(image()));
    let residency = Residency::new(UNIT, MAP, Box::new(Filler(region.clone())));
    // The meta pages are in unit 0: present from the start, as a lazy
    // backing writes them from the manifest when it is created.
    region.copy_unit(0);
    residency.mark_resident(0);
    let backing = LazyHeap {
        region: region.clone(),
        residency,
    };
    let path = PathBuf::from(format!("/virtual/lazy-{tag}-{}", std::process::id()));
    let env = open_with_backing(
        path,
        Box::new(backing),
        PS,
        false,
        16,
        126,
        DurabilityFlags::default(),
    )
    .expect("open over the lazy region");
    (env, region)
}

#[test]
fn reads_fill_only_the_units_they_touch() {
    let (env, region) = open_lazy("touch");
    let db = env.main_database();
    let units = region.image.len().div_ceil(UNIT) as u64;

    let rtxn = env.read_txn().unwrap();
    assert_eq!(db.get(&rtxn, &key(1234)).unwrap(), Some(&value(1234)[..]));
    let after_one = region.fills.load(Ordering::Relaxed);
    assert!(after_one >= 1, "a cold read fills something");
    assert!(
        after_one < units,
        "one lookup filled {after_one} of {units} units"
    );

    for i in 0..KEYS {
        assert_eq!(
            db.get(&rtxn, &key(i)).unwrap(),
            Some(&value(i)[..]),
            "key {i}"
        );
    }
    let after_all = region.fills.load(Ordering::Relaxed);
    assert!(after_all <= units, "{after_all} fills for {units} units");

    // Everything read is resident now: reading again fills nothing.
    for i in (0..KEYS).step_by(7) {
        assert_eq!(db.get(&rtxn, &key(i)).unwrap(), Some(&value(i)[..]));
    }
    assert_eq!(region.fills.load(Ordering::Relaxed), after_all);
}

#[test]
fn a_failed_fill_is_an_io_error_and_a_later_read_succeeds() {
    let (env, region) = open_lazy("fail");
    let db = env.main_database();
    let rtxn = env.read_txn().unwrap();
    region.fail.store(true, Ordering::Relaxed);
    match db.get(&rtxn, &key(42)) {
        Err(Error::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::TimedOut),
        other => panic!("expected an I/O error, got {other:?}"),
    }
    region.fail.store(false, Ordering::Relaxed);
    assert_eq!(db.get(&rtxn, &key(42)).unwrap(), Some(&value(42)[..]));
}

#[test]
fn concurrent_readers_fill_each_unit_once() {
    let (env, region) = open_lazy("concurrent");
    let env = Arc::new(env);
    let units = region.image.len().div_ceil(UNIT) as u64;
    std::thread::scope(|s| {
        for t in 0..4u32 {
            let env = env.clone();
            s.spawn(move || {
                let db = env.main_database();
                let rtxn = env.read_txn().unwrap();
                for i in (t..KEYS).step_by(3) {
                    assert_eq!(db.get(&rtxn, &key(i)).unwrap(), Some(&value(i)[..]));
                }
            });
        }
    });
    let fills = region.fills.load(Ordering::Relaxed);
    assert!(fills <= units, "{fills} fills for {units} units");
}
