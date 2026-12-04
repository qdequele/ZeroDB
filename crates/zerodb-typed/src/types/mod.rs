// Copied from heed-traits 0.20.0 and heed-types 0.21.0
// (https://github.com/meilisearch/heed), MIT license, Copyright (c) Clément
// Renault. See `LICENSE-MIT-codecs` next to this crate's manifest.

//! Types that can be used to serialize and deserialize types inside databases.

mod bytes;
mod decode_ignore;
mod integer;
mod lazy_decode;
mod str;
mod unit;

#[cfg(feature = "serde-bincode")]
mod serde_bincode;

#[cfg(feature = "serde-json")]
mod serde_json;

pub use self::bytes::Bytes;
pub use self::decode_ignore::DecodeIgnore;
pub use self::integer::*;
pub use self::lazy_decode::{Lazy, LazyDecode};
#[cfg(feature = "serde-bincode")]
pub use self::serde_bincode::SerdeBincode;
#[cfg(feature = "serde-json")]
pub use self::serde_json::SerdeJson;
pub use self::str::Str;
pub use self::unit::Unit;
