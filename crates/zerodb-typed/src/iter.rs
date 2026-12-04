//! Typed iterators over the native `zerodb::RoRange`.

use std::marker::PhantomData;

use crate::types::LazyDecode;
use crate::{BytesDecode, Error, Result};

/// A typed iterator over a database's entries, in key order or in reverse.
///
/// Every heed read iterator name is an alias of this one type: the
/// direction and the bounds are fixed when the iterator is created.
pub struct RoRange<'txn, KC, DC> {
    inner: zerodb::RoRange<'txn>,
    marker: PhantomData<fn() -> (KC, DC)>,
}

/// A forward iterator over a whole database.
pub type RoIter<'txn, KC, DC> = RoRange<'txn, KC, DC>;
/// A reverse iterator over a whole database.
pub type RoRevIter<'txn, KC, DC> = RoRange<'txn, KC, DC>;
/// A reverse iterator over a key range.
pub type RoRevRange<'txn, KC, DC> = RoRange<'txn, KC, DC>;
/// A forward iterator over the keys that start with a prefix.
pub type RoPrefix<'txn, KC, DC> = RoRange<'txn, KC, DC>;
/// A reverse iterator over the keys that start with a prefix.
pub type RoRevPrefix<'txn, KC, DC> = RoRange<'txn, KC, DC>;

impl<'txn, KC, DC> RoRange<'txn, KC, DC> {
    pub(crate) fn new(inner: zerodb::RoRange<'txn>) -> RoRange<'txn, KC, DC> {
        RoRange {
            inner,
            marker: PhantomData,
        }
    }

    /// The same iterator with other key and value codecs.
    #[must_use]
    pub fn remap_types<KC2, DC2>(self) -> RoRange<'txn, KC2, DC2> {
        RoRange::new(self.inner)
    }

    /// The same iterator with another key codec.
    #[must_use]
    pub fn remap_key_type<KC2>(self) -> RoRange<'txn, KC2, DC> {
        RoRange::new(self.inner)
    }

    /// The same iterator with another value codec.
    #[must_use]
    pub fn remap_data_type<DC2>(self) -> RoRange<'txn, KC, DC2> {
        RoRange::new(self.inner)
    }

    /// The same iterator, with values decoded only on demand.
    #[must_use]
    pub fn lazily_decode_data(self) -> RoRange<'txn, KC, LazyDecode<DC>> {
        RoRange::new(self.inner)
    }
}

impl<'txn, KC, DC> Iterator for RoRange<'txn, KC, DC>
where
    KC: BytesDecode<'txn>,
    DC: BytesDecode<'txn>,
{
    type Item = Result<(KC::DItem, DC::DItem)>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(match self.inner.next()? {
            Ok((k, v)) => decode_pair::<KC, DC>(k, v),
            Err(e) => Err(e.into()),
        })
    }
}

/// Decode one entry with the database's codecs.
pub(crate) fn decode_pair<'txn, KC, DC>(
    key: &'txn [u8],
    value: &'txn [u8],
) -> Result<(KC::DItem, DC::DItem)>
where
    KC: BytesDecode<'txn>,
    DC: BytesDecode<'txn>,
{
    let k = KC::bytes_decode(key).map_err(Error::Decoding)?;
    let v = DC::bytes_decode(value).map_err(Error::Decoding)?;
    Ok((k, v))
}
