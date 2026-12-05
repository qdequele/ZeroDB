//! Page access tracing, compiled only under
//! `RUSTFLAGS="--cfg zerodb_page_trace"` (`just page-trace`).
//!
//! It answers one question: which pages of a data file a workload reads,
//! as a reader that fetches pages on demand would have to fetch them. It is
//! never part of a normal build, and with the cfg set it records nothing
//! unless the `ZERODB_PAGE_TRACE` environment variable names a file.
//!
//! What is recorded, as text lines appended to that file:
//!
//! - `M <unix_ns> <base> <len> <path>`: a mapping of the first `len` bytes of
//!   the data file at `path` starts at address `base` (hexadecimal). Every
//!   mapping of every environment the process opens gets one line.
//! - `R <unix_ns> <thread> <base> <pgno> <pages> <psize>`: the B+tree read
//!   path lent `pages` pages of `psize` bytes, from page `pgno`, of the
//!   mapping at `base`. `thread` numbers the process's threads from 0 in
//!   the order they first read a page.
//!
//! The meta pages, which environment open reads with `MapPages::get`
//! directly, are not recorded. Pages a writer reads from the map are, and
//! pages it reads from its own dirty frames are not.
//!
//! Lines are buffered in memory and appended by a background thread every
//! 50 ms, so a reader of the file waits at least that long after the last
//! access it wants to see. `unix_ns` is the system clock, so the lines can
//! be matched against times another process recorded on the same machine.

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The environment variable naming the trace file.
pub const TRACE_FILE_VAR: &str = "ZERODB_PAGE_TRACE";

/// How often the background thread appends the buffered lines.
const FLUSH_EVERY: Duration = Duration::from_millis(50);

/// Lines not yet appended to the file.
static PENDING: Mutex<String> = Mutex::new(String::new());

/// Whether tracing is on: decided once, at the first recorded event, by
/// opening the file `ZERODB_PAGE_TRACE` names and starting the flusher.
fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let Some(path) = std::env::var_os(TRACE_FILE_VAR) else {
            return false;
        };
        let mut file = match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
        {
            Ok(file) => file,
            Err(e) => {
                eprintln!("zerodb page trace: cannot open {path:?}: {e}; tracing is off");
                return false;
            }
        };
        let flusher = std::thread::Builder::new()
            .name("zerodb-page-trace".into())
            .spawn(move || loop {
                std::thread::sleep(FLUSH_EVERY);
                let chunk =
                    std::mem::take(&mut *PENDING.lock().unwrap_or_else(PoisonError::into_inner));
                if !chunk.is_empty() {
                    if let Err(e) = file.write_all(chunk.as_bytes()) {
                        eprintln!("zerodb page trace: write failed: {e}");
                    }
                }
            });
        match flusher {
            Ok(_) => true,
            Err(e) => {
                eprintln!("zerodb page trace: cannot start the flusher: {e}; tracing is off");
                false
            }
        }
    })
}

/// Nanoseconds since the Unix epoch, 0 if the clock is before it.
fn unix_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

/// This thread's number, assigned at its first recorded read.
fn thread_no() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    thread_local! {
        static NO: u64 = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    NO.with(|n| *n)
}

/// Append one line built by `line` to the pending buffer.
fn record(line: impl FnOnce(&mut String) -> std::fmt::Result) {
    let mut pending = PENDING.lock().unwrap_or_else(PoisonError::into_inner);
    // Writing to a `String` cannot fail.
    let _ = line(&mut pending);
}

/// Record that the first `len` bytes of the data file at `path` are mapped
/// at `base`.
pub fn mapped(base: *const u8, len: usize, path: &Path) {
    if !enabled() {
        return;
    }
    let ts = unix_ns();
    let base = base as usize;
    record(|s| writeln!(s, "M {ts} {base:x} {len} {}", path.display()));
}

/// Record that the read path lent `pages` pages from `pgno` of the mapping
/// at `base`.
pub(crate) fn pages_read(base: *const u8, pgno: u64, pages: u64, psize: u32) {
    if !enabled() {
        return;
    }
    let ts = unix_ns();
    let thread = thread_no();
    let base = base as usize;
    record(|s| writeln!(s, "R {ts} {thread} {base:x} {pgno} {pages} {psize}"));
}
