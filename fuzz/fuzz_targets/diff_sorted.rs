#![no_main]
//! Differential fuzz target for sorted-run puts (SPEC 03 §6.7, ADR-0054):
//! decode a script of write transactions (runs, puts, deletes, commits and
//! aborts) and compare ZeroDB's `put_sorted` with a loop of `mdb_put` in
//! the fork. The first byte picks the candidate (native or heed adapter)
//! and the sequential-writes setting.

use libfuzzer_sys::fuzz_target;
use zerodb_oracle::sorted_runs::{compare, decode, Candidate};

fuzz_target!(|data: &[u8]| {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    let candidate = if mode & 1 == 0 {
        Candidate::Native
    } else {
        Candidate::HeedAdapter
    };
    compare(&decode(rest), candidate, mode & 2 != 0);
});
