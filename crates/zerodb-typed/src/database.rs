//! `Database<KC, DC>`: a typed handle over `zerodb::Database`.

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};

use crate::iter::{decode_pair, RoRange};
use crate::rw_iter::{prefix_successor, Dir, RwRange};
use crate::types::LazyDecode;
use crate::{
    BytesDecode, BytesEncode, DatabaseStat, Env, Error, PutFlags, ReservedSpace, Result, RwTxn,
    TxnRead,
};

/// A typed database handle: keys go through the codec `KC`, values through
/// `DC`. `Copy`, like the native handle it wraps.
///
/// Unlike `heed::Database`, it has no lifetime: whether the handle may be
/// used in a transaction is checked when it is used (ADR-0024).
pub struct Database<KC, DC> {
    inner: zerodb::Database,
    marker: PhantomData<fn() -> (KC, DC)>,
}

impl<KC, DC> Clone for Database<KC, DC> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<KC, DC> Copy for Database<KC, DC> {}

impl<KC, DC> fmt::Debug for Database<KC, DC> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Database")
            .field("inner", &self.inner)
            .finish()
    }
}

/// Encode one bound of a typed range.
fn encode_bound<'a, KC>(bound: Bound<&'a KC::EItem>) -> Result<Bound<Cow<'a, [u8]>>>
where
    KC: BytesEncode<'a>,
{
    Ok(match bound {
        Bound::Included(k) => Bound::Included(KC::bytes_encode(k).map_err(Error::Encoding)?),
        Bound::Excluded(k) => Bound::Excluded(KC::bytes_encode(k).map_err(Error::Encoding)?),
        Bound::Unbounded => Bound::Unbounded,
    })
}

fn as_bytes_bound<'b>(bound: &'b Bound<Cow<'_, [u8]>>) -> Bound<&'b [u8]> {
    match bound {
        Bound::Included(k) => Bound::Included(k.as_ref()),
        Bound::Excluded(k) => Bound::Excluded(k.as_ref()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn encode_key<'a, KC>(key: &'a KC::EItem) -> Result<Cow<'a, [u8]>>
where
    KC: BytesEncode<'a>,
{
    KC::bytes_encode(key).map_err(Error::Encoding)
}

/// An encoded `(lower, upper)` pair a write iterator owns.
type OwnedBounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

/// Encode a typed range into owned byte bounds.
fn owned_bounds<'a, KC, R>(range: &'a R) -> Result<OwnedBounds>
where
    KC: BytesEncode<'a>,
    R: RangeBounds<KC::EItem>,
{
    let own = |b: Bound<Cow<'a, [u8]>>| match b {
        Bound::Included(k) => Bound::Included(k.into_owned()),
        Bound::Excluded(k) => Bound::Excluded(k.into_owned()),
        Bound::Unbounded => Bound::Unbounded,
    };
    let lo = own(encode_bound::<KC>(range.start_bound())?);
    let hi = own(encode_bound::<KC>(range.end_bound())?);
    Ok((lo, hi))
}

/// The byte bounds of the keys that start with the encoded `prefix`.
fn prefix_bounds<'a, KC>(prefix: &'a KC::EItem) -> Result<OwnedBounds>
where
    KC: BytesEncode<'a>,
{
    let p = encode_key::<KC>(prefix)?.into_owned();
    let hi = match prefix_successor(&p) {
        Some(s) => Bound::Excluded(s),
        None => Bound::Unbounded,
    };
    Ok((Bound::Included(p), hi))
}

fn decode_entry<'txn, KC, DC>(
    entry: zerodb::Result<Option<(&'txn [u8], &'txn [u8])>>,
) -> Result<Option<(KC::DItem, DC::DItem)>>
where
    KC: BytesDecode<'txn>,
    DC: BytesDecode<'txn>,
{
    match entry? {
        Some((k, v)) => decode_pair::<KC, DC>(k, v).map(Some),
        None => Ok(None),
    }
}

impl<KC, DC> Database<KC, DC> {
    /// A typed view of a native handle.
    #[must_use]
    pub fn from_native(inner: zerodb::Database) -> Database<KC, DC> {
        Database {
            inner,
            marker: PhantomData,
        }
    }

    /// The native handle, for the byte-level API.
    #[must_use]
    pub fn as_native(&self) -> zerodb::Database {
        self.inner
    }

    /// Create the database `name` (`None`: the main database), or open it if
    /// it exists, in `wtxn`.
    ///
    /// # Errors
    ///
    /// As `zerodb::Env::create_database`: [`crate::MdbError::DbsFull`] past
    /// `max_dbs`, [`crate::MdbError::Incompatible`] if `name` is a plain key
    /// of the main database.
    pub fn create(env: &Env, wtxn: &mut RwTxn<'_>, name: Option<&str>) -> Result<Self> {
        let db = env.create_database(wtxn, name.map(str::as_bytes))?;
        Ok(Database::from_native(db))
    }

    /// Open the database `name` (`None`: the main database), or `None` if it
    /// does not exist in `txn`'s snapshot.
    ///
    /// # Errors
    ///
    /// As `zerodb::Env::open_database`.
    pub fn open<T: TxnRead>(env: &Env, txn: &T, name: Option<&str>) -> Result<Option<Self>> {
        let db = env.open_database(txn, name.map(str::as_bytes))?;
        Ok(db.map(Database::from_native))
    }

    /// The same database with other key and value codecs.
    #[must_use]
    pub fn remap_types<KC2, DC2>(&self) -> Database<KC2, DC2> {
        Database::from_native(self.inner)
    }

    /// The same database with another key codec.
    #[must_use]
    pub fn remap_key_type<KC2>(&self) -> Database<KC2, DC> {
        Database::from_native(self.inner)
    }

    /// The same database with another value codec.
    #[must_use]
    pub fn remap_data_type<DC2>(&self) -> Database<KC, DC2> {
        Database::from_native(self.inner)
    }

    /// The same database, with values decoded only on demand.
    #[must_use]
    pub fn lazily_decode_data(&self) -> Database<KC, LazyDecode<DC>> {
        Database::from_native(self.inner)
    }

    /// The number of entries.
    ///
    /// # Errors
    ///
    /// Engine errors of the read.
    pub fn len<T: TxnRead>(&self, txn: &T) -> Result<u64> {
        self.inner.len(txn)
    }

    /// Whether the database has no entry.
    ///
    /// # Errors
    ///
    /// Engine errors of the read.
    pub fn is_empty<T: TxnRead>(&self, txn: &T) -> Result<bool> {
        self.inner.is_empty(txn)
    }

    /// The database's tree statistics, in heed's shape. Page counts are
    /// ZeroDB's.
    ///
    /// # Errors
    ///
    /// Engine errors of the read.
    pub fn stat<T: TxnRead>(&self, txn: &T) -> Result<DatabaseStat> {
        Ok(DatabaseStat::from_native(
            self.inner.stat(txn)?,
            txn.page_size(),
        ))
    }

    /// Remove every entry.
    ///
    /// # Errors
    ///
    /// Engine errors of the write.
    pub fn clear(&self, txn: &mut RwTxn<'_>) -> Result<()> {
        self.inner.clear(txn)
    }

    /// The value of `key`.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], [`Error::Decoding`], or engine errors.
    pub fn get<'a, 'txn, T: TxnRead>(
        &self,
        txn: &'txn T,
        key: &'a KC::EItem,
    ) -> Result<Option<DC::DItem>>
    where
        KC: BytesEncode<'a>,
        DC: BytesDecode<'txn>,
    {
        let k = encode_key::<KC>(key)?;
        match self.inner.get(txn, &k)? {
            Some(v) => Ok(Some(DC::bytes_decode(v).map_err(Error::Decoding)?)),
            None => Ok(None),
        }
    }

    /// The first entry in key order.
    ///
    /// # Errors
    ///
    /// [`Error::Decoding`], or engine errors.
    pub fn first<'txn, T: TxnRead>(&self, txn: &'txn T) -> Result<Option<(KC::DItem, DC::DItem)>>
    where
        KC: BytesDecode<'txn>,
        DC: BytesDecode<'txn>,
    {
        decode_entry::<KC, DC>(self.inner.first(txn))
    }

    /// The last entry in key order.
    ///
    /// # Errors
    ///
    /// [`Error::Decoding`], or engine errors.
    pub fn last<'txn, T: TxnRead>(&self, txn: &'txn T) -> Result<Option<(KC::DItem, DC::DItem)>>
    where
        KC: BytesDecode<'txn>,
        DC: BytesDecode<'txn>,
    {
        decode_entry::<KC, DC>(self.inner.last(txn))
    }

    /// The first entry whose key is `>= key`.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], [`Error::Decoding`], or engine errors.
    pub fn get_greater_than_or_equal_to<'a, 'txn, T: TxnRead>(
        &self,
        txn: &'txn T,
        key: &'a KC::EItem,
    ) -> Result<Option<(KC::DItem, DC::DItem)>>
    where
        KC: BytesEncode<'a> + BytesDecode<'txn>,
        DC: BytesDecode<'txn>,
    {
        let k = encode_key::<KC>(key)?;
        decode_entry::<KC, DC>(self.inner.get_greater_than_or_equal_to(txn, &k))
    }

    /// The first entry whose key is `> key`.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], [`Error::Decoding`], or engine errors.
    pub fn get_greater_than<'a, 'txn, T: TxnRead>(
        &self,
        txn: &'txn T,
        key: &'a KC::EItem,
    ) -> Result<Option<(KC::DItem, DC::DItem)>>
    where
        KC: BytesEncode<'a> + BytesDecode<'txn>,
        DC: BytesDecode<'txn>,
    {
        let k = encode_key::<KC>(key)?;
        decode_entry::<KC, DC>(self.inner.get_greater_than(txn, &k))
    }

    /// The last entry whose key is `<= key`.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], [`Error::Decoding`], or engine errors.
    pub fn get_lower_than_or_equal_to<'a, 'txn, T: TxnRead>(
        &self,
        txn: &'txn T,
        key: &'a KC::EItem,
    ) -> Result<Option<(KC::DItem, DC::DItem)>>
    where
        KC: BytesEncode<'a> + BytesDecode<'txn>,
        DC: BytesDecode<'txn>,
    {
        let k = encode_key::<KC>(key)?;
        decode_entry::<KC, DC>(self.inner.get_lower_than_or_equal_to(txn, &k))
    }

    /// The last entry whose key is `< key`.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], [`Error::Decoding`], or engine errors.
    pub fn get_lower_than<'a, 'txn, T: TxnRead>(
        &self,
        txn: &'txn T,
        key: &'a KC::EItem,
    ) -> Result<Option<(KC::DItem, DC::DItem)>>
    where
        KC: BytesEncode<'a> + BytesDecode<'txn>,
        DC: BytesDecode<'txn>,
    {
        let k = encode_key::<KC>(key)?;
        decode_entry::<KC, DC>(self.inner.get_lower_than(txn, &k))
    }

    /// Every entry, in key order.
    ///
    /// # Errors
    ///
    /// None at creation; the iterator yields engine and codec errors.
    pub fn iter<'txn, T: TxnRead>(&self, txn: &'txn T) -> Result<RoRange<'txn, KC, DC>> {
        Ok(RoRange::new(self.inner.iter(txn)))
    }

    /// Every entry, in reverse key order.
    ///
    /// # Errors
    ///
    /// None at creation; the iterator yields engine and codec errors.
    pub fn rev_iter<'txn, T: TxnRead>(&self, txn: &'txn T) -> Result<RoRange<'txn, KC, DC>> {
        Ok(RoRange::new(self.inner.rev_iter(txn)))
    }

    /// The entries whose keys are in `range`, in key order.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`] for a bound; the iterator yields engine and codec
    /// errors.
    pub fn range<'a, 'txn, T, R>(&self, txn: &'txn T, range: &'a R) -> Result<RoRange<'txn, KC, DC>>
    where
        T: TxnRead,
        KC: BytesEncode<'a>,
        R: RangeBounds<KC::EItem>,
    {
        let lo = encode_bound::<KC>(range.start_bound())?;
        let hi = encode_bound::<KC>(range.end_bound())?;
        Ok(RoRange::new(self.inner.range(
            txn,
            as_bytes_bound(&lo),
            as_bytes_bound(&hi),
        )))
    }

    /// The entries whose keys are in `range`, in reverse key order.
    ///
    /// # Errors
    ///
    /// As [`Database::range`].
    pub fn rev_range<'a, 'txn, T, R>(
        &self,
        txn: &'txn T,
        range: &'a R,
    ) -> Result<RoRange<'txn, KC, DC>>
    where
        T: TxnRead,
        KC: BytesEncode<'a>,
        R: RangeBounds<KC::EItem>,
    {
        let lo = encode_bound::<KC>(range.start_bound())?;
        let hi = encode_bound::<KC>(range.end_bound())?;
        Ok(RoRange::new(self.inner.rev_range(
            txn,
            as_bytes_bound(&lo),
            as_bytes_bound(&hi),
        )))
    }

    /// The entries whose encoded keys start with the encoded `prefix`, in key
    /// order.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`]; the iterator yields engine and codec errors.
    pub fn prefix_iter<'a, 'txn, T: TxnRead>(
        &self,
        txn: &'txn T,
        prefix: &'a KC::EItem,
    ) -> Result<RoRange<'txn, KC, DC>>
    where
        KC: BytesEncode<'a>,
    {
        let p = encode_key::<KC>(prefix)?;
        Ok(RoRange::new(self.inner.prefix_iter(txn, &p)))
    }

    /// The entries whose encoded keys start with the encoded `prefix`, in
    /// reverse key order.
    ///
    /// # Errors
    ///
    /// As [`Database::prefix_iter`].
    pub fn rev_prefix_iter<'a, 'txn, T: TxnRead>(
        &self,
        txn: &'txn T,
        prefix: &'a KC::EItem,
    ) -> Result<RoRange<'txn, KC, DC>>
    where
        KC: BytesEncode<'a>,
    {
        let p = encode_key::<KC>(prefix)?;
        Ok(RoRange::new(self.inner.rev_prefix_iter(txn, &p)))
    }

    fn rw_range<'t, 'env>(
        &self,
        txn: &'t mut RwTxn<'env>,
        dir: Dir,
        lower: Bound<Vec<u8>>,
        upper: Bound<Vec<u8>>,
    ) -> Result<RwRange<'t, 'env, KC, DC>> {
        RwRange::new(self.inner.rw_cursor(txn), dir, lower, upper)
    }

    /// A write iterator over every entry, in key order.
    ///
    /// # Errors
    ///
    /// None at creation; the iterator yields engine and codec errors.
    pub fn iter_mut<'t, 'env>(
        &self,
        txn: &'t mut RwTxn<'env>,
    ) -> Result<RwRange<'t, 'env, KC, DC>> {
        self.rw_range(txn, Dir::Fwd, Bound::Unbounded, Bound::Unbounded)
    }

    /// A write iterator over every entry, in reverse key order.
    ///
    /// # Errors
    ///
    /// As [`Database::iter_mut`].
    pub fn rev_iter_mut<'t, 'env>(
        &self,
        txn: &'t mut RwTxn<'env>,
    ) -> Result<RwRange<'t, 'env, KC, DC>> {
        self.rw_range(txn, Dir::Rev, Bound::Unbounded, Bound::Unbounded)
    }

    /// A write iterator over the entries whose keys are in `range`, in key
    /// order.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`] for a bound; [`Error::Io`] (`Unsupported`) on a
    /// database with a custom comparator.
    pub fn range_mut<'a, 't, 'env, R>(
        &self,
        txn: &'t mut RwTxn<'env>,
        range: &'a R,
    ) -> Result<RwRange<'t, 'env, KC, DC>>
    where
        KC: BytesEncode<'a>,
        R: RangeBounds<KC::EItem>,
    {
        let (lo, hi) = owned_bounds::<KC, R>(range)?;
        self.rw_range(txn, Dir::Fwd, lo, hi)
    }

    /// A write iterator over the entries whose keys are in `range`, in
    /// reverse key order.
    ///
    /// # Errors
    ///
    /// As [`Database::range_mut`].
    pub fn rev_range_mut<'a, 't, 'env, R>(
        &self,
        txn: &'t mut RwTxn<'env>,
        range: &'a R,
    ) -> Result<RwRange<'t, 'env, KC, DC>>
    where
        KC: BytesEncode<'a>,
        R: RangeBounds<KC::EItem>,
    {
        let (lo, hi) = owned_bounds::<KC, R>(range)?;
        self.rw_range(txn, Dir::Rev, lo, hi)
    }

    /// A write iterator over the entries whose encoded keys start with the
    /// encoded `prefix`, in key order.
    ///
    /// # Errors
    ///
    /// As [`Database::range_mut`].
    pub fn prefix_iter_mut<'a, 't, 'env>(
        &self,
        txn: &'t mut RwTxn<'env>,
        prefix: &'a KC::EItem,
    ) -> Result<RwRange<'t, 'env, KC, DC>>
    where
        KC: BytesEncode<'a>,
    {
        let (lo, hi) = prefix_bounds::<KC>(prefix)?;
        self.rw_range(txn, Dir::Fwd, lo, hi)
    }

    /// A write iterator over the entries whose encoded keys start with the
    /// encoded `prefix`, in reverse key order.
    ///
    /// # Errors
    ///
    /// As [`Database::range_mut`].
    pub fn rev_prefix_iter_mut<'a, 't, 'env>(
        &self,
        txn: &'t mut RwTxn<'env>,
        prefix: &'a KC::EItem,
    ) -> Result<RwRange<'t, 'env, KC, DC>>
    where
        KC: BytesEncode<'a>,
    {
        let (lo, hi) = prefix_bounds::<KC>(prefix)?;
        self.rw_range(txn, Dir::Rev, lo, hi)
    }

    /// Insert or replace the value of `key`.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], or engine errors such as
    /// [`crate::MdbError::BadValSize`] and [`crate::MdbError::MapFull`].
    pub fn put<'a>(
        &self,
        txn: &mut RwTxn<'_>,
        key: &'a KC::EItem,
        data: &'a DC::EItem,
    ) -> Result<()>
    where
        KC: BytesEncode<'a>,
        DC: BytesEncode<'a>,
    {
        self.put_with_flags(txn, PutFlags::EMPTY, key, data)
    }

    /// Insert with flags: [`PutFlags::APPEND`] (key greater than every key)
    /// or [`PutFlags::NO_OVERWRITE`].
    ///
    /// # Errors
    ///
    /// As [`Database::put`], plus [`crate::MdbError::KeyExist`] when a flag
    /// refuses the key.
    pub fn put_with_flags<'a>(
        &self,
        txn: &mut RwTxn<'_>,
        flags: PutFlags,
        key: &'a KC::EItem,
        data: &'a DC::EItem,
    ) -> Result<()>
    where
        KC: BytesEncode<'a>,
        DC: BytesEncode<'a>,
    {
        let k = encode_key::<KC>(key)?;
        let v = DC::bytes_encode(data).map_err(Error::Encoding)?;
        self.inner.put_with_flags(txn, flags, &k, &v)
    }

    /// Reserve `data_size` bytes for the value of `key` and let `write_func`
    /// write them in place. Bytes it leaves unwritten are zero (D-015).
    ///
    /// # Errors
    ///
    /// As [`Database::put`], plus [`Error::Io`] for an error `write_func`
    /// returns. The entry is in the transaction even when `write_func` fails;
    /// abort the transaction to discard it.
    pub fn put_reserved<'a, F>(
        &self,
        txn: &mut RwTxn<'_>,
        key: &'a KC::EItem,
        data_size: usize,
        write_func: F,
    ) -> Result<()>
    where
        KC: BytesEncode<'a>,
        F: FnOnce(&mut ReservedSpace<'_>) -> std::io::Result<()>,
    {
        let k = encode_key::<KC>(key)?;
        let mut outcome = Ok(());
        self.inner.put_reserved(txn, &k, data_size, |bytes| {
            outcome = write_func(&mut ReservedSpace::new(bytes));
        })?;
        Ok(outcome?)
    }

    /// Put every entry of `entries`, in order, as [`Database::put`] does.
    /// Entries whose keys sort strictly after the database's last key are
    /// appended at the right edge of the tree without a descent; the others
    /// go through the ordinary put (SPEC 03 §6.7, ADR-0054). Stops at the
    /// first error and returns it; the entries before it stay applied.
    ///
    /// # Errors
    ///
    /// As [`Database::put`].
    pub fn put_sorted<'a, I>(&self, txn: &mut RwTxn<'_>, entries: I) -> Result<()>
    where
        KC: BytesEncode<'a> + 'a,
        DC: BytesEncode<'a> + 'a,
        I: IntoIterator<Item = (&'a KC::EItem, &'a DC::EItem)>,
    {
        let mut w = self.sorted_writer(txn)?;
        for (k, v) in entries {
            w.put(k, v)?;
        }
        Ok(())
    }

    /// Start a run of puts into this database: a [`SortedWriter`] that holds
    /// the transaction until dropped (SPEC 03 §6.7, ADR-0054).
    ///
    /// # Errors
    ///
    /// Engine errors, such as [`crate::MdbError::BadTxn`] on a poisoned
    /// transaction.
    pub fn sorted_writer<'t, 'env>(
        &self,
        txn: &'t mut RwTxn<'env>,
    ) -> Result<SortedWriter<'t, 'env, KC, DC>> {
        Ok(SortedWriter {
            inner: self.inner.sorted_writer(txn)?,
            marker: PhantomData,
        })
    }

    /// Delete `key`; whether it existed.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], or engine errors.
    pub fn delete<'a>(&self, txn: &mut RwTxn<'_>, key: &'a KC::EItem) -> Result<bool>
    where
        KC: BytesEncode<'a>,
    {
        let k = encode_key::<KC>(key)?;
        self.inner.delete(txn, &k)
    }

    /// Delete every entry whose key is in `range`; how many were deleted.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`] for a bound, or engine errors.
    pub fn delete_range<'a, R>(&self, txn: &mut RwTxn<'_>, range: &'a R) -> Result<usize>
    where
        KC: BytesEncode<'a>,
        R: RangeBounds<KC::EItem>,
    {
        let lo = encode_bound::<KC>(range.start_bound())?;
        let hi = encode_bound::<KC>(range.end_bound())?;
        let n = self
            .inner
            .delete_range(txn, as_bytes_bound(&lo), as_bytes_bound(&hi))?;
        // A count of entries in one map fits in `usize` on 64-bit targets,
        // the only ones ZeroDB supports.
        Ok(usize::try_from(n).unwrap_or(usize::MAX))
    }
}

/// A run of puts into one database, from [`Database::sorted_writer`]. Each
/// [`put`](SortedWriter::put) inserts or replaces as [`Database::put`] does;
/// keys past the database's last key are appended at the right edge of the
/// tree without a descent (SPEC 03 §6.7, ADR-0054).
pub struct SortedWriter<'t, 'env, KC, DC> {
    inner: zerodb::SortedWriter<'t, 'env>,
    marker: PhantomData<fn() -> (KC, DC)>,
}

impl<KC, DC> SortedWriter<'_, '_, KC, DC> {
    /// Insert or replace `key`, as [`Database::put`] does.
    ///
    /// # Errors
    ///
    /// [`Error::Encoding`], or engine errors such as
    /// [`crate::MdbError::BadValSize`] and [`crate::MdbError::MapFull`].
    pub fn put<'a>(&mut self, key: &'a KC::EItem, data: &'a DC::EItem) -> Result<()>
    where
        KC: BytesEncode<'a>,
        DC: BytesEncode<'a>,
    {
        let k = encode_key::<KC>(key)?;
        let v = DC::bytes_encode(data).map_err(Error::Encoding)?;
        self.inner.put(&k, &v)
    }
}
