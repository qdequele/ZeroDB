// Copied from heed-traits 0.20.0 and heed-types 0.21.0
// (https://github.com/meilisearch/heed), MIT license, Copyright (c) Clément
// Renault. See `LICENSE-MIT-codecs` next to this crate's manifest.

use std::borrow::Cow;

use crate::codec::{BoxedError, BytesDecode, BytesEncode};
use serde::{Deserialize, Serialize};

/// Describes a type that is [`Serialize`]/[`Deserialize`] and uses `serde_json` to do so.
///
/// It can borrow bytes from the original slice.
///
/// `PhantomData<fn() -> T>` makes the codec `Send` and `Sync` whatever `T`
/// is: it is a type-level marker and holds no `T`.
pub struct SerdeJson<T>(std::marker::PhantomData<fn() -> T>);

impl<'a, T: 'a> BytesEncode<'a> for SerdeJson<T>
where
    T: Serialize,
{
    type EItem = T;

    fn bytes_encode(item: &Self::EItem) -> Result<Cow<'_, [u8]>, BoxedError> {
        serde_json::to_vec(item).map(Cow::Owned).map_err(Into::into)
    }
}

impl<'a, T: 'a> BytesDecode<'a> for SerdeJson<T>
where
    T: Deserialize<'a>,
{
    type DItem = T;

    fn bytes_decode(bytes: &'a [u8]) -> Result<Self::DItem, BoxedError> {
        serde_json::from_slice(bytes).map_err(Into::into)
    }
}
