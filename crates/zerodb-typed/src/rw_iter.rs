//! Typed write iterators over the native `zerodb::RwCursor`.
//!
//! heed's `RwIter` is a standard [`Iterator`] whose items borrow the
//! transaction, so writing through it (`del_current`, `put_current`) is
//! `unsafe`: the write may rewrite the bytes an earlier item points at. Here
//! the items borrow the iterator instead, so the borrow checker ends every
//! item's borrow before a write through the same iterator, and the writes
//! are safe. The price is that [`RwRange::next`] is an inherent method, not
//! [`Iterator::next`]: loop with `while let Some(item) = iter.next()`, not
//! `for`, and copy what an item must keep across a write.

use std::cmp::Ordering;
use std::marker::PhantomData;
use std::ops::Bound;

use zerodb::RwCursor;

use crate::iter::decode_pair;
use crate::types::LazyDecode;
use crate::{BytesDecode, BytesEncode, Error, PutFlags, ReservedSpace, Result};

#[derive(Debug, Clone, Copy)]
pub(crate) enum Dir {
    Fwd,
    Rev,
}

/// A typed write iterator: walks a database, or a key range of it, and
/// rewrites or deletes the entry it stands on.
///
/// Every heed write iterator name is an alias of this one type.
pub struct RwRange<'t, 'env, KC, DC> {
    cursor: RwCursor<'t, 'env>,
    dir: Dir,
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    started: bool,
    /// The cursor stands on an in-range entry that `del_current` may delete.
    on_entry: bool,
    marker: PhantomData<fn() -> (KC, DC)>,
}

/// A forward write iterator over a whole database.
pub type RwIter<'t, 'env, KC, DC> = RwRange<'t, 'env, KC, DC>;
/// A reverse write iterator over a whole database.
pub type RwRevIter<'t, 'env, KC, DC> = RwRange<'t, 'env, KC, DC>;
/// A reverse write iterator over a key range.
pub type RwRevRange<'t, 'env, KC, DC> = RwRange<'t, 'env, KC, DC>;
/// A forward write iterator over the keys that start with a prefix.
pub type RwPrefix<'t, 'env, KC, DC> = RwRange<'t, 'env, KC, DC>;
/// A reverse write iterator over the keys that start with a prefix.
pub type RwRevPrefix<'t, 'env, KC, DC> = RwRange<'t, 'env, KC, DC>;

/// The smallest byte string greater than every string that starts with
/// `prefix`, or `None` when there is none (`prefix` is empty or all `0xFF`).
pub(crate) fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut s = prefix.to_vec();
    while let Some(last) = s.pop() {
        if last != u8::MAX {
            s.push(last + 1);
            return Some(s);
        }
    }
    None
}

impl<'t, 'env, KC, DC> RwRange<'t, 'env, KC, DC> {
    /// A write iterator over `[lower, upper]` in direction `dir`.
    ///
    /// The end bound is tested by byte order, so a bounded walk is refused
    /// on a database with a custom comparator: such a database is ordered
    /// by its comparator, and testing its keys by byte order would stop the
    /// walk at an arbitrary point.
    pub(crate) fn new(
        cursor: RwCursor<'t, 'env>,
        dir: Dir,
        lower: Bound<Vec<u8>>,
        upper: Bound<Vec<u8>>,
    ) -> Result<RwRange<'t, 'env, KC, DC>> {
        let bounded = !matches!((&lower, &upper), (Bound::Unbounded, Bound::Unbounded));
        if bounded && !cursor.key_cmp().is_default() {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "a bounded write iterator needs a database in byte order",
            )));
        }
        Ok(RwRange {
            cursor,
            dir,
            lower,
            upper,
            started: false,
            on_entry: false,
            marker: PhantomData,
        })
    }

    fn retype<KC2, DC2>(self) -> RwRange<'t, 'env, KC2, DC2> {
        RwRange {
            cursor: self.cursor,
            dir: self.dir,
            lower: self.lower,
            upper: self.upper,
            started: self.started,
            on_entry: self.on_entry,
            marker: PhantomData,
        }
    }

    /// The same iterator with other key and value codecs.
    #[must_use]
    pub fn remap_types<KC2, DC2>(self) -> RwRange<'t, 'env, KC2, DC2> {
        self.retype()
    }

    /// The same iterator with another key codec.
    #[must_use]
    pub fn remap_key_type<KC2>(self) -> RwRange<'t, 'env, KC2, DC> {
        self.retype()
    }

    /// The same iterator with another value codec.
    #[must_use]
    pub fn remap_data_type<DC2>(self) -> RwRange<'t, 'env, KC, DC2> {
        self.retype()
    }

    /// The same iterator, with values decoded only on demand.
    #[must_use]
    pub fn lazily_decode_data(self) -> RwRange<'t, 'env, KC, LazyDecode<DC>> {
        self.retype()
    }

    /// Step to the next entry in range and return its raw bytes.
    fn step(&mut self) -> Option<Result<(&[u8], &[u8])>> {
        let first = !self.started;
        self.started = true;
        let res = match (self.dir, first) {
            (Dir::Fwd, true) => match &self.lower {
                Bound::Unbounded => self.cursor.seek_first(),
                Bound::Included(l) => self.cursor.seek_ge(l),
                Bound::Excluded(l) => self.cursor.seek_gt(l),
            },
            (Dir::Fwd, false) => self.cursor.move_next(),
            (Dir::Rev, true) => match &self.upper {
                Bound::Unbounded => self.cursor.seek_last(),
                Bound::Included(h) => self.cursor.seek_le(h),
                Bound::Excluded(h) => self.cursor.seek_lt(h),
            },
            (Dir::Rev, false) => self.cursor.move_prev(),
        };
        self.on_entry = false;
        let (k, v) = match res {
            Err(e) => return Some(Err(e.into())),
            Ok(None) => return None,
            Ok(Some(kv)) => kv,
        };
        // Byte order, checked in `new` for a bounded walk.
        let in_range = match self.dir {
            Dir::Fwd => match &self.upper {
                Bound::Unbounded => true,
                Bound::Included(h) => k.cmp(h.as_slice()) != Ordering::Greater,
                Bound::Excluded(h) => k.cmp(h.as_slice()) == Ordering::Less,
            },
            Dir::Rev => match &self.lower {
                Bound::Unbounded => true,
                Bound::Included(l) => k.cmp(l.as_slice()) != Ordering::Less,
                Bound::Excluded(l) => k.cmp(l.as_slice()) == Ordering::Greater,
            },
        };
        // Past the end bound the cursor still stands on an entry, which is
        // not the iterator's to delete.
        self.on_entry = in_range;
        in_range.then_some(Ok((k, v)))
    }

    /// The next entry in range, decoded, or `None` at the end.
    ///
    /// The item borrows the iterator: drop it (or copy what you need) before
    /// writing through the iterator.
    #[allow(
        clippy::should_implement_trait,
        reason = "a lending iterator: items borrow the iterator, which `Iterator` cannot express"
    )]
    pub fn next<'a>(
        &'a mut self,
    ) -> Option<
        Result<(
            <KC as BytesDecode<'a>>::DItem,
            <DC as BytesDecode<'a>>::DItem,
        )>,
    >
    where
        KC: BytesDecode<'a>,
        DC: BytesDecode<'a>,
    {
        Some(match self.step()? {
            Ok((k, v)) => decode_pair::<KC, DC>(k, v),
            Err(e) => Err(e),
        })
    }

    /// Delete the entry the iterator stands on. The next call to
    /// [`RwRange::next`] yields the entry after it in the iteration order.
    /// Returns `false` when the iterator stands on no entry: before the first
    /// `next`, right after a delete, or once `next` returned `None` (the
    /// entry past the end bound is not deleted).
    ///
    /// # Errors
    ///
    /// Engine errors of the delete.
    pub fn del_current(&mut self) -> Result<bool> {
        if !self.on_entry {
            return Ok(false);
        }
        self.on_entry = false;
        Ok(self.cursor.del_current()?)
    }

    /// Write `key` with `data` and leave the iterator on `key`. Used with the
    /// current key, it rewrites the current entry's value.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], or engine errors of the write.
    pub fn put_current<'a>(&mut self, key: &'a KC::EItem, data: &'a DC::EItem) -> Result<bool>
    where
        KC: BytesEncode<'a>,
        DC: BytesEncode<'a>,
    {
        self.put_current_with_options::<DC>(PutFlags::EMPTY, key, data)?;
        Ok(true)
    }

    /// As [`RwRange::put_current`], with flags and another value codec, as
    /// heed's `put_current_with_options`.
    ///
    /// # Errors
    ///
    /// As [`RwRange::put_current`], plus [`crate::MdbError::KeyExist`] when a
    /// flag refuses the key.
    pub fn put_current_with_options<'a, NDC>(
        &mut self,
        flags: PutFlags,
        key: &'a KC::EItem,
        data: &'a NDC::EItem,
    ) -> Result<()>
    where
        KC: BytesEncode<'a>,
        NDC: BytesEncode<'a>,
    {
        let k = KC::bytes_encode(key).map_err(Error::Encoding)?;
        let v = NDC::bytes_encode(data).map_err(Error::Encoding)?;
        self.cursor.put(flags, &k, &v)?;
        // The cursor now stands on the written key.
        self.on_entry = true;
        Ok(())
    }

    /// Reserve `data_size` bytes for `key` and let `write_func` write them in
    /// place; the iterator is left on `key`. Bytes it leaves unwritten are
    /// zero only when the value was newly placed: a same-size overwrite of an
    /// inline value starts from the old value's bytes.
    ///
    /// # Errors
    ///
    /// As [`RwRange::put_current_with_options`], plus [`Error::Io`] for an
    /// error `write_func` returns.
    pub fn put_current_reserved_with_flags<'a, F>(
        &mut self,
        flags: PutFlags,
        key: &'a KC::EItem,
        data_size: usize,
        write_func: F,
    ) -> Result<bool>
    where
        KC: BytesEncode<'a>,
        F: FnOnce(&mut ReservedSpace<'_>) -> std::io::Result<()>,
    {
        let k = KC::bytes_encode(key).map_err(Error::Encoding)?;
        let mut outcome = Ok(());
        self.cursor.put_reserved(flags, &k, data_size, |bytes| {
            outcome = write_func(&mut ReservedSpace::new(bytes));
        })?;
        self.on_entry = true;
        outcome?;
        Ok(true)
    }
}
