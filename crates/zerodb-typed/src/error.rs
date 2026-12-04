//! The typed layer's error: `zerodb::Error` plus the codec failures.

use crate::{BoxedError, MdbError};

/// An error of the typed API, the shape of `heed::Error`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An I/O error from the engine.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// An LMDB-shaped engine error code.
    #[error(transparent)]
    Mdb(#[from] MdbError),
    /// A key or value codec failed to encode.
    #[error("error while encoding: {0}")]
    Encoding(BoxedError),
    /// A key or value codec failed to decode.
    #[error("error while decoding: {0}")]
    Decoding(BoxedError),
    /// This process already holds an environment for this path.
    #[error("environment already opened for this path in this process")]
    EnvAlreadyOpened,
}

/// `Result` with the typed layer's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<zerodb::Error> for Error {
    fn from(error: zerodb::Error) -> Error {
        match error {
            zerodb::Error::Io(e) => Error::Io(e),
            zerodb::Error::Mdb(e) => Error::Mdb(e),
            zerodb::Error::EnvAlreadyOpened => Error::EnvAlreadyOpened,
            // `zerodb::Error` is `#[non_exhaustive]`; a variant added there
            // reaches callers as an I/O error carrying its message until it
            // gets its own variant here.
            other => Error::Io(std::io::Error::other(other)),
        }
    }
}
