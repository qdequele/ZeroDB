//! The engine error taxonomy, shaped like heed's (SPEC 00 rows 54–58).
//!
//! [`Error`] mirrors `heed::Error`: an [`Error::Io`] wrapper, an [`Error::Mdb`]
//! LMDB-code variant, and [`Error::EnvAlreadyOpened`] for the same-process
//! registry (SPEC 04 TXN-51), plus the codec variants [`Error::Encoding`] and
//! [`Error::Decoding`] that only the typed layer returns (ADR-0049 decision
//! 6). The `heed-zerodb` adapter maps these 1:1
//! onto `heed::Error`; the public `zerodb` crate re-exports them
//! verbatim.
//!
//! Several distinct open-time failures (bad magic, wrong `format_version`,
//! bad `page_size`, a torn or CRC-failed meta, both meta slots invalid) all
//! map to [`MdbError::Invalid`], as SPEC 02 §3.2 and SPEC 06 REC-1..5 require
//! (SPEC 00 row 56). There is no separate `VersionMismatch` or
//! `PageSizeMismatch` variant.

/// The top-level engine error, mirroring `heed::Error`'s shape.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An I/O error from the underlying file/mmap layer.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// An LMDB-shaped engine error code (SPEC 00 rows 55–58).
    #[error(transparent)]
    Mdb(#[from] MdbError),

    /// The same-process env registry already holds a live handle for this
    /// canonical path (SPEC 04 TXN-51; heed `Error::EnvAlreadyOpened`).
    #[error("environment already opened for this path in this process")]
    EnvAlreadyOpened,

    /// A key or value codec failed to encode. The engine never returns it:
    /// the typed layer (`zerodb-typed`, ADR-0049) does, so that one error
    /// type covers both the engine and the codecs, as `heed::Error` does.
    #[error("error while encoding: {0}")]
    Encoding(BoxedError),

    /// A key or value codec failed to decode. As [`Error::Encoding`], only
    /// the typed layer returns it.
    #[error("error while decoding: {0}")]
    Decoding(BoxedError),
}

/// A boxed codec error, the same type as `heed_traits::BoxedError`.
pub type BoxedError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// LMDB-code-shaped errors (`heed::MdbError` subset in the SPEC 00 surface).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum MdbError {
    /// `MDB_INVALID` — not a valid store file (bad magic/version/page-size, a
    /// torn/CRC-failed meta, or both meta slots invalid). SPEC 00 row 56.
    #[error("invalid store file")]
    Invalid,

    /// `MDB_MAP_FULL` — the configured `map_size` cannot hold the request.
    /// SPEC 00 row 55.
    #[error("environment map is full")]
    MapFull,

    /// `MDB_BAD_VALSIZE` — a key/value violates the size bounds (SPEC 00
    /// row 57). Returned by reads and writes.
    #[error("key or value size is out of bounds")]
    BadValSize,

    /// `MDB_KEYEXIST` — key already present (`APPEND`/`NO_OVERWRITE`). SPEC 00
    /// row 58. Returned by writes.
    #[error("key already exists")]
    KeyExist,

    /// `MDB_NOTFOUND` — key not found. No operation in this crate returns it;
    /// the heed adapter maps it to `heed::MdbError::NotFound`.
    #[error("key not found")]
    NotFound,

    /// `MDB_DBS_FULL` — the named-DB catalog is full (`create_database` beyond
    /// `max_dbs`; SPEC 00 row 4, SPEC 01 §S8). Its `Debug` renders as `DbsFull`,
    /// matching `heed::MdbError::DbsFull`.
    #[error("environment maxdbs reached")]
    DbsFull,

    /// `MDB_INCOMPATIBLE` — a name is opened with flags/shape incompatible with
    /// the existing entry: currently this is a `create_database`/`open_database`
    /// on a name that already exists in the main tree as a **plain user key**
    /// (not an `F_SUBDATA` sub-DB record). SPEC 01 §S8; SPEC 02 §6. `Debug`
    /// renders as `Incompatible`, matching `heed::MdbError::Incompatible`.
    #[error("database is incompatible with the requested operation")]
    Incompatible,

    /// `MDB_READERS_FULL` — every reader-table slot is occupied at
    /// `read_txn`/`static_read_txn` begin (SPEC 04 TXN-16; the table is sized
    /// by `EnvOpenOptions::max_readers`, default 126). Raised immediately,
    /// without first reaping slots left by dead processes, as in the LMDB
    /// fork (ADR-0023). `Debug` renders as `ReadersFull`, matching
    /// `heed::MdbError::ReadersFull`.
    #[error("environment maxreaders limit reached")]
    ReadersFull,

    /// `MDB_BAD_TXN` — the transaction encountered a mid-operation failure
    /// (e.g. `MapFull` inside a split cascade) and must be aborted; further
    /// operations and `commit` refuse to run on it (LMDB `MDB_TXN_ERROR`
    /// parity; SPEC 04 TXN-59 clean-abort guarantee).
    #[error("transaction must abort")]
    BadTxn,

    /// `MDB_MAP_RESIZED` (LMDB code `-30785`) — a transaction begin found the
    /// newest committed snapshot past this environment's logical map size:
    /// another process grew the database beyond it (ADR-0023).
    /// A larger map size recorded in the meta alone does not raise it.
    /// `Debug` renders as `MapResized`, matching `heed::MdbError::MapResized`.
    #[error("database contents grew beyond environment mapsize")]
    MapResized,

    /// `MDB_BAD_DBI` (LMDB code `-30780`) — the database handle was valid when
    /// this transaction began, and its database has since been removed or its
    /// handle slot reused (ADR-0024). `Debug` renders as `BadDbi`, matching
    /// `heed::MdbError::BadDbi`.
    #[error("the specified DBI handle was closed/changed unexpectedly")]
    BadDbi,
}

/// `EINVAL` as heed surfaces it (`Error::Io`, raw OS error 22): LMDB's answer
/// for a handle that is not valid in a transaction, and for
/// `mdb_env_set_mapsize` while a write txn is live. `zerodb-core` has no
/// `libc`; 22 is `EINVAL` on Linux and macOS, the supported targets.
pub(crate) fn einval() -> Error {
    Error::Io(std::io::Error::from_raw_os_error(22))
}

/// `EACCES` as heed surfaces it (`Error::Io(PermissionDenied)`, raw OS error
/// 13): what the LMDB fork's `mdb_txn_begin` returns for a write attempt on
/// a read-only env (SPEC 01 Table 1, TXN-8).
pub(crate) fn eacces() -> Error {
    Error::Io(std::io::Error::from_raw_os_error(13))
}

/// A convenience result alias for engine operations.
pub type Result<T> = std::result::Result<T, Error>;
