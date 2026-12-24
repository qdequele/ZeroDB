//! Offline conversion of an actual v3 file, including a packed boundary.
mod common;
use common::TempDir;
use zerodb::{EnvOpenOptions, Error, FileTrust, MdbError, DATA_FILE_NAME};
use zerodb_tools::commands::{cmd_check, cmd_dump};
use zerodb_tools::legacy::{cmd_upgrade, LegacyEnv};
const V3: &[u8] = include_bytes!("fixtures/format-v3/zerodb.dat");
const MAP: u64 = 64 << 20;

#[test]
fn upgrade_preserves_bytes_and_repacks_only_the_eligible_run() {
    let src = TempDir::new("source3");
    let dst = TempDir::new("dest4");
    let file = src.join(DATA_FILE_NAME);
    std::fs::write(&file, V3).unwrap();
    let mut opts = EnvOpenOptions::new();
    opts.map_size(MAP as usize).file_trust(FileTrust::VALIDATE);
    // SAFETY: validation is enabled for this private copy of a legacy file.
    let old = unsafe { opts.open(&*src) };
    assert!(matches!(old, Err(Error::Mdb(MdbError::Invalid))));
    let legacy = LegacyEnv::open(&file).unwrap();
    assert_eq!(legacy.meta().format_version, 3);
    assert_eq!(legacy.meta().main_db.overflow_pages, 7);
    drop(legacy);
    let dump = cmd_dump(&src).unwrap();
    let report = cmd_upgrade(&src, &dst, None, MAP).unwrap();
    assert!(
        report.contains("(format 3)") && report.contains("(format 4)"),
        "{report}"
    );
    assert_eq!(cmd_dump(&dst).unwrap(), dump);
    assert_eq!(std::fs::read(&file).unwrap(), V3);
    let (msg, clean) = cmd_check(&dst).unwrap();
    assert!(clean, "{msg}");
    // SAFETY: validation is enabled for this fresh destination.
    let e = unsafe { opts.open(&*dst) }.unwrap();
    let db = e.main_database();
    let r = e.read_txn().unwrap();
    assert_eq!(db.stat(&r).unwrap().overflow_pages, 6);
    assert_eq!(db.get(&r, b"inline").unwrap(), Some(&b"v3"[..]));
    assert_eq!(db.get(&r, b"packed").unwrap().unwrap(), vec![0xab; 16384]);
    assert_eq!(db.get(&r, b"regular").unwrap().unwrap(), vec![0xcd; 4097]);
}

#[test]
fn refuse_mixed_versions_and_disposable_experiment() {
    for versions in [[2, 3], [3, 2], [u32::from_le_bytes(*b"P0Z!"); 2]] {
        let src = TempDir::new("mixed");
        let dst = TempDir::new("unused");
        let mut bytes = V3.to_vec();
        for (page, version) in bytes.as_chunks_mut::<4096>().0.iter_mut().zip(versions) {
            page[36..40].copy_from_slice(&version.to_le_bytes());
        }
        std::fs::write(src.join(DATA_FILE_NAME), &bytes).unwrap();
        assert!(cmd_upgrade(&src, &dst, None, MAP).is_err());
        assert!(!dst.join(DATA_FILE_NAME).exists());
        assert!(cmd_dump(&src).is_err());
    }
}
