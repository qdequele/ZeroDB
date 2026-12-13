//! Typed databases over ZeroDB's native API (ADR-0049).
//!
//! This crate adds heed's codec model to [`zerodb`]: a [`Database<KC, DC>`]
//! encodes keys with `KC` and values with `DC`, both implementing heed's
//! [`BytesEncode`] / [`BytesDecode`] traits (re-exported verbatim from
//! `heed-traits`, with `heed-types` as [`types`]), so codecs written for heed
//! compile here unchanged.
//!
//! The environment and transactions are ZeroDB's own types, re-exported
//! without a wrapper: [`Env`], [`RoTxn`], [`RwTxn`], [`NestedRoTxn`]. Read
//! methods accept any [`TxnRead`], so a write transaction reads through the
//! same methods as a read transaction.
//!
//! Differences from heed that a consumer moving from heed meets:
//!
//! - `Database` has no lifetime parameter and no comparator parameters.
//! - There is no TLS marker: every read transaction is `Send`.
//! - Databases are created and opened with [`Database::create`] and
//!   [`Database::open`]; there is no closure, `OnCommit` or `CommitToken`.
//!   A handle used in a transaction it is not valid in is refused when used
//!   (ADR-0024), not at compile time.
//! - [`Database::put_reserved`] leaves unwritten bytes zeroed (D-015).
//! - [`DatabaseStat`] has heed's fields, but its page counts are ZeroDB's.
//! - Write iterators ([`Database::iter_mut`] and its range and prefix forms)
//!   lend their items: [`RwRange::next`] is an inherent method whose items
//!   borrow the iterator, so `del_current` and `put_current` are safe and
//!   need no `unsafe` block.
//!
//! ```rust,no_run
//! use zerodb_typed::types::{Str, U32};
//! use zerodb_typed::{byteorder::BE, Database, EnvOpenOptions};
//!
//! # fn main() -> zerodb_typed::Result<()> {
//! // SAFETY: only ZeroDB writes this environment's files.
//! let env = unsafe { EnvOpenOptions::new().max_dbs(1).open("books.db")? };
//! let mut wtxn = env.write_txn()?;
//! let db: Database<Str, U32<BE>> = Database::create(&env, &mut wtxn, Some("years"))?;
//! db.put(&mut wtxn, "1984", &1949)?;
//! wtxn.commit()?;
//!
//! let rtxn = env.read_txn()?;
//! assert_eq!(db.get(&rtxn, "1984")?, Some(1949));
//! # Ok(())
//! # }
//! ```

#![deny(missing_docs)]
#![forbid(unsafe_code)]

mod codec;
mod database;
mod error;
mod iter;
mod reserved;
mod rw_iter;
mod stat;
pub mod types;

pub use byteorder;
pub use codec::{BoxedError, BytesDecode, BytesEncode};

pub use zerodb::{
    CompactionOption, CopyToFile, Env, EnvClosingEvent, EnvFlags, EnvInfo, EnvOpenOptions,
    FileTrust, MdbError, NestedRoTxn, PutFlags, RoTxn, RwTxn, TxnRead, DATA_FILE_NAME,
    LOCK_FILE_NAME, MAX_KEY_SIZE,
};

pub use database::{Database, SortedWriter};
pub use error::{Error, Result};
pub use iter::{RoIter, RoPrefix, RoRange, RoRevIter, RoRevPrefix, RoRevRange};
pub use reserved::ReservedSpace;
pub use rw_iter::{RwIter, RwPrefix, RwRange, RwRevIter, RwRevPrefix, RwRevRange};
pub use stat::DatabaseStat;

/// A type with no value, for a database whose key or value type is not
/// fixed: remap it before use, as with heed's `Unspecified`.
pub enum Unspecified {}
