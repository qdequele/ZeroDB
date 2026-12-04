//! The typed layer's error is the engine's: `zerodb::Error`.
//!
//! `zerodb::Error` carries the codec variants (`Encoding`, `Decoding`) next
//! to the engine's, so the native environment and transaction methods, which
//! this crate re-exports unwrapped, return the same error type as the typed
//! database methods. A consumer with one `From<heed::Error>` conversion can
//! then use `?` on both (`env.read_txn()?`, `db.get(&rtxn, k)?`), as with
//! heed.

pub use zerodb::Error;

/// `Result` with the typed layer's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;
