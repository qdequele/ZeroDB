// Copied from heed-traits 0.20.0 and heed-types 0.21.0
// (https://github.com/meilisearch/heed), MIT license, Copyright (c) Clément
// Renault. See `LICENSE-MIT-codecs` next to this crate's manifest.

use crate::codec::BoxedError;

/// A convenient struct made to ignore the type when decoding it.
///
/// For example, it is appropriate to be used to count keys or to ensure that an
/// entry exists.
pub enum DecodeIgnore {}

impl crate::codec::BytesDecode<'_> for DecodeIgnore {
    type DItem = ();

    fn bytes_decode(_bytes: &[u8]) -> Result<Self::DItem, BoxedError> {
        Ok(())
    }
}
