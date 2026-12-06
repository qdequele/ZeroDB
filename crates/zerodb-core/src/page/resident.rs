//! [`Residency`]: which fetch units of a lazily filled region hold their
//! bytes (ADR-0052, spike).
//!
//! A lazy backing maps a region whose bytes arrive on demand. The region is
//! cut into fetch units of a power-of-two size. A unit is *resident* once
//! its bytes are in the region; before that, reading it would return
//! whatever the region holds there (zeros, for a hole in a sparse file).
//! [`MapPages`](super::MapPages) checks residency before it lends a slice,
//! so no slice ever covers a unit that is not resident yet.
//!
//! Making a unit resident is the [`UnitSource`]'s job. It stores the unit's
//! bytes into the region and returns; only then is the unit's bit set, with
//! `Release`, and a reader that loads the bit with `Acquire` sees the bytes.
//! The store is sound under the `MapPages` contract because no lent slice
//! covers the unit while it happens. A unit is filled once and never stored
//! to again.
//!
//! This spike fills units on the reading thread, one at a time under one
//! lock, which is enough for every reader that needs a unit to share one
//! fill. Fetching in parallel and prefetch are later steps of ADR-0052.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

/// Stores the bytes of one fetch unit into the region (ADR-0052).
pub trait UnitSource: Send + Sync {
    /// Make unit `unit` resident: store the bytes at
    /// `[unit * unit_bytes, (unit + 1) * unit_bytes)` (clipped to the
    /// region's end) into the region.
    ///
    /// Called at most once per unit that succeeds, never while a slice
    /// lent from the region covers the unit.
    ///
    /// # Errors
    ///
    /// The fetch or store error. The unit stays non-resident and a later
    /// read tries again.
    fn fill(&self, unit: u64) -> std::io::Result<()>;
}

/// The residency of every fetch unit of a region, one bit per unit.
pub struct Residency {
    unit_shift: u32,
    region_len: usize,
    bits: Box<[AtomicU64]>,
    source: Box<dyn UnitSource>,
    fill_lock: Mutex<()>,
}

impl Residency {
    /// No unit of a region of `region_len` bytes resident yet, with fetch
    /// units of `unit_bytes` filled by `source`.
    ///
    /// # Panics
    ///
    /// If `unit_bytes` is not a power of two.
    #[must_use]
    pub fn new(unit_bytes: usize, region_len: usize, source: Box<dyn UnitSource>) -> Residency {
        assert!(
            unit_bytes.is_power_of_two(),
            "fetch unit {unit_bytes} is not a power of two"
        );
        let units = region_len.div_ceil(unit_bytes);
        Residency {
            unit_shift: unit_bytes.trailing_zeros(),
            region_len,
            bits: (0..units.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            source,
            fill_lock: Mutex::new(()),
        }
    }

    /// The fetch unit size in bytes.
    #[must_use]
    pub fn unit_bytes(&self) -> usize {
        1 << self.unit_shift
    }

    /// The length in bytes of the region this residency covers.
    #[must_use]
    #[inline(always)]
    pub fn region_len(&self) -> usize {
        self.region_len
    }

    /// Whether unit `unit` is resident.
    #[must_use]
    #[inline(always)]
    pub fn is_resident(&self, unit: u64) -> bool {
        let Some(word) = self.bits.get((unit / 64) as usize) else {
            return false;
        };
        word.load(Ordering::Acquire) & (1 << (unit % 64)) != 0
    }

    /// Mark unit `unit` resident without filling it: its bytes are already
    /// in the region (the meta pages a lazy backing writes when it is
    /// created).
    pub fn mark_resident(&self, unit: u64) {
        if let Some(word) = self.bits.get((unit / 64) as usize) {
            word.fetch_or(1 << (unit % 64), Ordering::Release);
        }
    }

    /// Make every unit covering `[off, off + len)` resident, filling the
    /// ones that are not. `len` is not zero.
    ///
    /// # Errors
    ///
    /// The first fill that fails.
    #[inline(always)]
    pub(crate) fn ensure(&self, off: usize, len: usize) -> std::io::Result<()> {
        let first = (off >> self.unit_shift) as u64;
        let last = ((off + len - 1) >> self.unit_shift) as u64;
        if (first..=last).all(|u| self.is_resident(u)) {
            return Ok(());
        }
        self.fill_missing(first, last)
    }

    #[cold]
    #[inline(never)]
    fn fill_missing(&self, first: u64, last: u64) -> std::io::Result<()> {
        let _held = self
            .fill_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for unit in first..=last {
            // Another reader may have filled it while this one waited.
            if !self.is_resident(unit) {
                self.source.fill(unit)?;
                self.mark_resident(unit);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Residency, UnitSource};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    struct Counting(Arc<AtomicU64>);
    impl UnitSource for Counting {
        fn fill(&self, _unit: u64) -> std::io::Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[test]
    fn ensure_fills_each_missing_unit_once() {
        let fills = Arc::new(AtomicU64::new(0));
        let r = Residency::new(8192, 10 * 8192, Box::new(Counting(fills.clone())));
        r.mark_resident(0);
        r.ensure(0, 4096).unwrap();
        assert_eq!(fills.load(Ordering::Relaxed), 0, "unit 0 was marked");
        // Bytes 4096..20480 cover units 0, 1 and 2.
        r.ensure(4096, 16384).unwrap();
        assert_eq!(fills.load(Ordering::Relaxed), 2);
        r.ensure(8192, 8192).unwrap();
        assert_eq!(fills.load(Ordering::Relaxed), 2, "already resident");
        assert!(r.is_resident(2) && !r.is_resident(3));
        assert!(!r.is_resident(1_000), "past the region");
    }

    #[test]
    fn a_failed_fill_leaves_the_unit_missing() {
        struct Failing;
        impl UnitSource for Failing {
            fn fill(&self, _unit: u64) -> std::io::Result<()> {
                Err(std::io::ErrorKind::TimedOut.into())
            }
        }
        let r = Residency::new(4096, 4 * 4096, Box::new(Failing));
        let e = r.ensure(4096, 4096).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::TimedOut);
        assert!(!r.is_resident(1));
    }
}
