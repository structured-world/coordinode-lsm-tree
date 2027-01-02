// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::byteview::ByteView;
#[cfg(not(feature = "std"))]
use alloc::{string::String, vec::Vec};

pub use crate::byteview::Builder;

/// A [`Slice`] allocated and not written yet, for a read to fill.
pub(crate) struct UnfilledSlice(ByteView);

impl UnfilledSlice {
    pub(crate) fn new(len: usize) -> Self {
        // SAFETY: the bytes are reached only as `MaybeUninit` until
        // `assume_filled`, whose caller promises they were written.
        Self(unsafe { ByteView::with_size_unzeroed(len) })
    }

    /// [`Self::new`] for a value of a batched read, in the memory of one an
    /// earlier batch handed out and its caller let go of.
    pub(crate) fn recycled(len: usize) -> Self {
        // SAFETY: as in `new`.
        Self(unsafe { ByteView::with_size_recycled(len) })
    }

    /// [`Self::new`] for a value read alone. One of a page or more is recycled:
    /// the allocator may give its memory back to the system, and the next read
    /// then waits for as much to be zeroed. It does for a large value each time
    /// (10 values of 128 KiB out of the page cache took 1.4 ms so, against 0.24
    /// ms), and for many smaller ones a caller lets go of together, where
    /// nothing lies above them in its heap (1,000 of 16 KiB took 28 ms, against
    /// 10 ms).
    pub(crate) fn for_value(len: usize) -> Self {
        if len < Self::PAGE {
            return Self::new(len);
        }
        Self::recycled(len)
    }

    /// The length from which a value has pages of its own to be zeroed: a
    /// shorter one shares its page, and none is kept of it.
    const PAGE: usize = 4 << 10;

    /// Memory for what the bytes of `source` decode to: recycled if theirs is,
    /// or if they decode to a page or more, however few they are themselves.
    pub(crate) fn decoded_from(source: &Slice, len: usize) -> Self {
        if len >= Self::PAGE || source.0.is_recycled() {
            Self::recycled(len)
        } else {
            Self::new(len)
        }
    }

    /// The whole allocation as a read target.
    pub(crate) fn target(&mut self) -> crate::fs::ReadBuf<'_> {
        crate::fs::ReadBuf::uninit(self.0.unfilled_mut())
    }

    /// The whole allocation, as memory that may be uninitialized.
    pub(crate) fn uninit_mut(&mut self) -> &mut [core::mem::MaybeUninit<u8>] {
        self.0.unfilled_mut()
    }

    /// [`Self::uninit_mut`], shared.
    pub(crate) fn uninit(&self) -> &[core::mem::MaybeUninit<u8>] {
        self.0.unfilled()
    }

    /// Whether the bytes move when this value does: a short slice is held
    /// inline, so a read in flight into it must not see it moved.
    pub(crate) fn bytes_move_with_it(&self) -> bool {
        self.0.holds_bytes_inline()
    }

    /// The slice.
    ///
    /// # Safety
    ///
    /// Every byte must have been written.
    pub(crate) unsafe fn assume_filled(mut self) -> Slice {
        self.0.update_prefix();
        Slice(self.0)
    }
}

/// Memory set aside for an [`UnfilledSlice`] of a batch, not touched yet.
#[cfg(all(feature = "std", target_os = "linux"))]
pub(crate) struct ReservedSlice(crate::byteview::ReservedView);

#[cfg(all(feature = "std", target_os = "linux"))]
impl ReservedSlice {
    /// Memory for slices of `lens` bytes, in their order: what earlier batches
    /// left first, then new. The new lies in huge pages the slices share, where
    /// the system has them, if the slices are to be let go of `together`.
    pub(crate) fn for_batch(lens: impl Iterator<Item = usize>, together: bool) -> Vec<Self> {
        ByteView::reserve(lens, together)
            .into_iter()
            .map(Self)
            .collect()
    }

    pub(crate) fn open(self) -> UnfilledSlice {
        // SAFETY: as in `UnfilledSlice::new`.
        UnfilledSlice(unsafe { self.0.open() })
    }
}

/// An immutable byte slice that can be cloned without additional heap allocation
///
/// There is no guarantee of any sort of alignment for zero-copy (de)serialization.
#[derive(Debug, Clone, Eq, Hash, Ord)]
pub struct Slice(pub(super) ByteView);

impl Slice {
    /// Construct a [`Slice`] from a byte slice.
    #[must_use]
    pub fn new(bytes: &[u8]) -> Self {
        Self(bytes.into())
    }

    #[doc(hidden)]
    #[must_use]
    pub fn empty() -> Self {
        Self(ByteView::new(&[]))
    }

    /// Wraps an existing [`ByteView`] without copying (e.g. a zero-copy view
    /// into an arena block).
    #[must_use]
    pub(crate) fn from_view(view: ByteView) -> Self {
        Self(view)
    }

    #[doc(hidden)]
    #[must_use]
    pub unsafe fn builder_unzeroed(len: usize) -> Builder {
        // SAFETY: callers opt into the uninitialized builder contract via this
        // unsafe API and must fully initialize the returned buffer before any read.
        unsafe { ByteView::builder_unzeroed(len) }
    }

    /// [`Self::builder_unzeroed`] for what this slice's bytes decode to, in the
    /// memory [`UnfilledSlice::decoded_from`] picks.
    #[cfg(any(feature = "lz4", zstd_any))]
    pub(crate) unsafe fn builder_for_decoded(&self, len: usize) -> Builder {
        Builder::new(UnfilledSlice::decoded_from(self, len).0)
    }

    pub(crate) fn slice(&self, range: impl core::ops::RangeBounds<usize>) -> Self {
        Self(self.0.slice(range))
    }

    pub(crate) fn fused(left: &[u8], right: &[u8]) -> Self {
        Self(ByteView::fused(left, right))
    }

    /// Whether both hold the same bytes. Unlike a comparison of the byte
    /// slices, it rules out most different keys on the length and the first
    /// bytes held inline, without reaching the bytes behind a pointer.
    #[inline]
    pub(crate) fn same_bytes(&self, other: &Self) -> bool {
        self.0 == other.0
    }

    /// The allocation the slice's bytes lie in.
    pub(crate) fn allocation(&self) -> super::Allocation {
        match self.0.heap_allocation() {
            Some((id, len)) => super::Allocation::Shared { id, len },
            None => super::Allocation::Own,
        }
    }

    /// Whether no other slice shares its bytes.
    pub(crate) fn is_unique(&self) -> bool {
        self.0.is_unique()
    }

    #[doc(hidden)]
    #[cfg(feature = "std")]
    pub fn from_reader<R: std::io::Read>(reader: &mut R, len: usize) -> std::io::Result<Self> {
        ByteView::from_reader(reader, len).map(Self)
    }

    /// `no_std` mirror of [`Slice::from_reader`] over [`crate::io::Read`].
    ///
    /// # Errors
    ///
    /// Returns an error if an I/O error occurred.
    #[doc(hidden)]
    #[cfg(not(feature = "std"))]
    pub fn from_reader<R: crate::io::Read>(reader: &mut R, len: usize) -> crate::io::Result<Self> {
        ByteView::from_reader(reader, len).map(Self)
    }
}

// Arc::from<Vec<u8>> is specialized
impl From<Vec<u8>> for Slice {
    fn from(value: Vec<u8>) -> Self {
        Self(ByteView::from(value))
    }
}

// Arc::from<Vec<String>> is specialized
impl From<String> for Slice {
    fn from(value: String) -> Self {
        Self(ByteView::from(value.into_bytes()))
    }
}

impl From<ByteView> for Slice {
    fn from(value: ByteView) -> Self {
        Self(value)
    }
}

impl From<Slice> for ByteView {
    fn from(value: Slice) -> Self {
        value.0
    }
}
