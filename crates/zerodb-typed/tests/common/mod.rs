//! Shared test helpers.

use std::path::PathBuf;

use zerodb_typed::{Env, EnvOpenOptions};

/// A fresh directory under the system temp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(tag: &str) -> TempDir {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let p =
            std::env::temp_dir().join(format!("zerodb-typed-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn open(dir: &TempDir) -> Env {
    // SAFETY: the directory is fresh and only this test writes it.
    unsafe {
        EnvOpenOptions::new()
            .map_size(16 << 20)
            .max_dbs(8)
            .open(&dir.0)
            .unwrap()
    }
}
