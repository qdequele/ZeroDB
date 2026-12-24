//! Exercise the full lifecycle of values at overflow page boundaries.
mod common;
use common::{assert_clean, TempDir};
use zerodb::{CompactionOption, CopyToFile, EnvOpenOptions, FileTrust, DATA_FILE_NAME};

#[test]
fn overflow_boundaries() {
    for ps in [4096u32, 16384, 65536] {
        let dir = TempDir::new();
        let copy = TempDir::new();
        let open = |path: &std::path::Path| {
            let mut opts = EnvOpenOptions::new();
            opts.page_size(ps)
                .map_size(128 << 20)
                .file_trust(FileTrust::VALIDATE);
            // SAFETY: only this test writes the files and validation is enabled.
            unsafe { opts.open(path) }.unwrap()
        };
        let env = open(dir.path());
        let db = env.main_database();
        let values: Vec<_> = [1, 4]
            .into_iter()
            .flat_map(|n| {
                let end = n * ps as usize;
                [end - 33, end - 32, end - 31, end - 1, end, end + 1]
            })
            .enumerate()
            .map(|(i, len)| (i as u8, vec![0x80 + i as u8; len]))
            .collect();
        let mut w = env.write_txn().unwrap();
        for (k, v) in &values {
            if k % 2 == 0 {
                db.put(&mut w, &[*k], v).unwrap();
            } else {
                db.put_reserved(&mut w, &[*k], v.len(), |buf| buf.copy_from_slice(v))
                    .unwrap();
            }
            assert_eq!(db.get(&w, &[*k]).unwrap().unwrap(), v);
        }
        w.commit().unwrap();
        assert_clean(dir.path(), ps);
        env.copy_to_file(copy.path().join(DATA_FILE_NAME), CompactionOption::Enabled)
            .unwrap();
        let pinned = env.read_txn().unwrap();
        let mut w = env.write_txn().unwrap();
        for (k, v) in &values {
            if k % 2 == 0 {
                assert!(db.delete(&mut w, &[*k]).unwrap());
            } else {
                db.put(&mut w, &[*k], &vec![42; v.len() + 32]).unwrap();
            }
        }
        w.commit().unwrap();
        for (k, v) in &values {
            assert_eq!(db.get(&pinned, &[*k]).unwrap().unwrap(), v);
        }
        drop(pinned);
        drop(env);
        for (path, original) in [(dir.path(), false), (copy.path(), true)] {
            assert_clean(path, ps);
            let env = open(path);
            let db = env.main_database();
            let r = env.read_txn().unwrap();
            for (k, v) in &values {
                let found = db.get(&r, &[*k]).unwrap();
                if original {
                    assert_eq!(found.unwrap(), v);
                } else if k % 2 == 0 {
                    assert!(found.is_none());
                } else {
                    assert_eq!(found.unwrap(), vec![42; v.len() + 32]);
                }
            }
        }
    }
}

/// Opaque bytes may imitate a stamped leaf. Publishing them as validated
/// could let a subsequent tree lookup bypass structural checks.
#[cfg(zerodb_packed_overflow)]
#[test]
fn packed_bytes_do_not_seed_the_page_cache() {
    use zerodb::EnvFlags;
    for flags in [EnvFlags::EMPTY, EnvFlags::WRITE_MAP] {
        let dir = TempDir::new();
        let mut opts = EnvOpenOptions::new();
        opts.page_size(4096)
            .map_size(8 << 20)
            .flags(flags)
            .file_trust(FileTrust::VALIDATE);
        // SAFETY: this test owns a fresh directory and enables validation.
        let env = unsafe { opts.open(dir.path()) }.unwrap();
        let db = env.main_database();
        let mut w = env.write_txn().unwrap();
        let mut data = vec![0x5a; 4096];
        data[8..16].copy_from_slice(&1u64.to_le_bytes());
        data[16..18].copy_from_slice(&1u16.to_le_bytes());
        db.put(&mut w, b"k", &data).unwrap();
        w.commit().unwrap();
        let image = std::fs::read(dir.path().join(DATA_FILE_NAME)).unwrap();
        let page = image
            .as_chunks::<4096>()
            .0
            .iter()
            .position(|p| p.as_slice() == data.as_slice())
            .unwrap() as u64;
        assert!(!env.stamp_cache_has(page, false, 1));
        assert!(!env.stamp_cache_has(page, true, 1));
        let r = env.read_txn().unwrap();
        let value = db.get(&r, b"k").unwrap().unwrap();
        assert_eq!(value, data);
        assert_eq!(value.as_ptr().align_offset(4096), 0);
        assert_eq!(db.stat(&r).unwrap().overflow_pages, 1);
        assert_clean(dir.path(), 4096);
    }
}
