//! Sorted-run puts (SPEC 03 §6.7, ADR-0054) against a loop of `mdb_put`
//! in the fork: the contents agree after every step, commit and abort,
//! natively and through the heed adapter, with the sequential-writes
//! setting on and off. The fuzz target `diff_sorted` drives the same
//! comparison from arbitrary bytes.

use proptest::prelude::*;
use zerodb_oracle::sorted_runs::{compare, decode, Candidate, Step, Txn};

fn k(n: u32) -> Vec<u8> {
    format!("k{n:06}").into_bytes()
}

/// A long run into an empty tree, a run continuing it in a second txn, a
/// run mixing keys inside the tree, then an aborted run.
#[test]
fn scripted_runs() {
    let run = |r: std::ops::Range<u32>, len: usize| -> Step {
        Step::Run(r.map(|i| (k(i), vec![i as u8; len])).collect())
    };
    let script = vec![
        Txn {
            steps: vec![run(0..3000, 40)],
            commit: true,
        },
        Txn {
            steps: vec![
                run(3000..4000, 6000),
                Step::Del(k(3500)),
                run(3500..3600, 10),
                Step::Put(k(9999), b"x".to_vec()),
                run(9000..10_500, 20),
            ],
            commit: true,
        },
        Txn {
            steps: vec![run(20_000..22_000, 30)],
            commit: false,
        },
        Txn {
            steps: vec![run(10_500..11_000, 30)],
            commit: true,
        },
    ];
    for seq in [false, true] {
        compare(&script, Candidate::Native, seq);
        compare(&script, Candidate::HeedAdapter, seq);
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 96, ..ProptestConfig::default() })]

    #[test]
    fn decoded_scripts(bytes in proptest::collection::vec(any::<u8>(), 0..4096), seq: bool, adapter: bool) {
        let cand = if adapter { Candidate::HeedAdapter } else { Candidate::Native };
        compare(&decode(&bytes), cand, seq);
    }
}
