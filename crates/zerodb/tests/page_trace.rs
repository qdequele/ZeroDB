//! Page access tracing (`--cfg zerodb_page_trace`): a read records the pages
//! it is lent, against a mapping line that names the data file. Run by
//! `just page-trace`, which sets the cfg and `ZERODB_PAGE_TRACE`.
#![cfg(zerodb_page_trace)]

mod common;
use common::TempDir;

use std::time::Duration;

use zerodb::{EnvOpenOptions, RoTxn};

const PS: u32 = 4096;

#[test]
fn reads_are_traced_against_their_mapping() {
    let trace =
        std::env::var_os("ZERODB_PAGE_TRACE").expect("just page-trace sets ZERODB_PAGE_TRACE");
    let dir = TempDir::new();
    let mut opts = EnvOpenOptions::new();
    opts.map_size(8 << 20);
    opts.page_size(PS);
    // SAFETY: only ZeroDB writes this environment's files.
    let env = unsafe { opts.open(dir.path()) }.expect("open env");
    let db = env.main_database();

    let mut wtxn = env.write_txn().unwrap();
    for i in 0u32..2000 {
        db.put(&mut wtxn, &i.to_be_bytes(), &[7u8; 64]).unwrap();
    }
    wtxn.commit().unwrap();

    let rtxn: RoTxn<'_> = env.read_txn().unwrap();
    assert_eq!(
        db.get(&rtxn, &1234u32.to_be_bytes()).unwrap(),
        Some(&[7u8; 64][..])
    );
    drop(rtxn);

    // The flusher appends every 50 ms.
    std::thread::sleep(Duration::from_millis(300));
    let text = std::fs::read_to_string(&trace).expect("read the trace file");
    // The env records its data file under the canonical path.
    let data_path = dir
        .path()
        .join(zerodb::DATA_FILE_NAME)
        .canonicalize()
        .unwrap();

    let bases: Vec<&str> = text
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.splitn(5, ' ').collect();
            (f[0] == "M" && std::path::Path::new(f[4]) == data_path).then_some(f[2])
        })
        .collect();
    assert!(!bases.is_empty(), "no mapping line for {data_path:?}");

    let reads: Vec<Vec<&str>> = text
        .lines()
        .map(|l| l.split(' ').collect::<Vec<_>>())
        .filter(|f| f[0] == "R" && bases.contains(&f[3]))
        .collect();
    assert!(!reads.is_empty(), "no read line for the env's mapping");
    for f in &reads {
        assert_eq!(f.len(), 7, "malformed read line {f:?}");
        let pgno: u64 = f[4].parse().unwrap();
        let pages: u64 = f[5].parse().unwrap();
        assert!(pgno >= 2, "meta page {pgno} traced");
        assert!(pages >= 1);
        assert_eq!(f[6], PS.to_string());
    }
}
