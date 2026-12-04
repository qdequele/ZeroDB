//! The writer handed to [`Database::put_reserved`](crate::Database::put_reserved).

use std::io;

/// A value's reserved bytes, written in place through [`io::Write`].
///
/// Through [`Database::put_reserved`](crate::Database::put_reserved) the
/// region starts zeroed (D-015): bytes the closure does not write stay zero,
/// where LMDB leaves them undefined. Through a write iterator, a same-size
/// overwrite of an inline value starts from the old value's bytes; call
/// [`ReservedSpace::fill_zeroes`] to clear what was not written.
pub struct ReservedSpace<'a> {
    bytes: &'a mut [u8],
    written: usize,
}

impl<'a> ReservedSpace<'a> {
    pub(crate) fn new(bytes: &'a mut [u8]) -> ReservedSpace<'a> {
        ReservedSpace { bytes, written: 0 }
    }

    /// The reserved size, in bytes.
    #[must_use]
    pub fn size(&self) -> usize {
        self.bytes.len()
    }

    /// The bytes not yet written.
    #[must_use]
    pub fn remaining(&self) -> usize {
        self.bytes.len() - self.written
    }

    /// The bytes written so far.
    pub fn written_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[..self.written]
    }

    /// Mark the rest of the region as written. It is already zero.
    pub fn fill_zeroes(&mut self) {
        self.bytes[self.written..].fill(0);
        self.written = self.bytes.len();
    }
}

impl io::Write for ReservedSpace<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = buf.len().min(self.remaining());
        if n == 0 && !buf.is_empty() {
            return Err(io::Error::from(io::ErrorKind::WriteZero));
        }
        self.bytes[self.written..self.written + n].copy_from_slice(&buf[..n]);
        self.written += n;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
