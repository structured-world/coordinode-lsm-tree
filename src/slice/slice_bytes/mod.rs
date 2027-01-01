// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

#[cfg(not(feature = "std"))]
use alloc::{string::String, vec::Vec};
use bytes::Bytes;

pub use bytes::BytesMut as Builder;

/// A [`Slice`] allocated and not written yet, for a read to fill.
pub(crate) struct UnfilledSlice {
    builder: Builder,
    len: usize,
}

impl UnfilledSlice {
    pub(crate) fn new(len: usize) -> Self {
        Self {
            builder: Builder::with_capacity(len),
            len,
        }
    }

    /// [`Self::new`]: `Bytes` frees its memory itself, so none is kept.
    pub(crate) fn recycled(len: usize) -> Self {
        Self::new(len)
    }

    /// [`Self::new`] for a value read alone.
    pub(crate) fn for_value(len: usize) -> Self {
        Self::new(len)
    }

    /// Memory for what the bytes of `_source` decode to.
    pub(crate) fn decoded_from(_source: &Slice, len: usize) -> Self {
        Self::new(len)
    }

    /// The whole allocation as a read target.
    pub(crate) fn target(&mut self) -> crate::fs::ReadBuf<'_> {
        crate::fs::ReadBuf::uninit(self.uninit_mut())
    }

    /// The whole allocation, as memory that may be uninitialized.
    pub(crate) fn uninit_mut(&mut self) -> &mut [core::mem::MaybeUninit<u8>] {
        let (target, _) = self.builder.spare_capacity_mut().split_at_mut(self.len);
        target
    }

    /// [`Self::uninit_mut`], shared.
    pub(crate) fn uninit(&self) -> &[core::mem::MaybeUninit<u8>] {
        // SAFETY: the builder owns at least `len` bytes past its (empty)
        // length, `with_capacity(len)` having allocated them; they are read
        // here only as `MaybeUninit`.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            core::slice::from_raw_parts(self.builder.as_ptr().cast(), self.len)
        }
    }

    /// Whether the bytes move when this value does: never, they are on the
    /// heap.
    #[expect(
        clippy::unused_self,
        reason = "the other slice backend inlines short slices"
    )]
    pub(crate) fn bytes_move_with_it(&self) -> bool {
        false
    }

    /// The slice.
    ///
    /// # Safety
    ///
    /// Every byte must have been written.
    pub(crate) unsafe fn assume_filled(mut self) -> Slice {
        // SAFETY: the caller promises the first `len` bytes were written.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            self.builder.set_len(self.len);
        }
        Slice(self.builder.freeze())
    }
}

/// The length of an [`UnfilledSlice`] of a batch: `Bytes` frees its memory
/// itself, so each is allocated on its own.
#[cfg(all(feature = "std", target_os = "linux"))]
pub(crate) struct ReservedSlice(usize);

#[cfg(all(feature = "std", target_os = "linux"))]
impl ReservedSlice {
    pub(crate) fn for_batch(lens: impl Iterator<Item = usize>, _together: bool) -> Vec<Self> {
        lens.map(Self).collect()
    }

    pub(crate) fn open(self) -> UnfilledSlice {
        UnfilledSlice::new(self.0)
    }
}

/// An immutable byte slice that can be cloned without additional heap allocation
///
/// There is no guarantee of any sort of alignment for zero-copy (de)serialization.
#[derive(Debug, Clone, Eq, Hash, Ord)]
pub struct Slice(pub(super) Bytes);

impl Slice {
    /// Construct a [`Slice`] from a byte slice.
    #[must_use]
    pub fn new(bytes: &[u8]) -> Self {
        Self(Bytes::copy_from_slice(bytes))
    }

    #[doc(hidden)]
    #[must_use]
    pub fn empty() -> Self {
        Self(Bytes::from_static(&[]))
    }

    #[doc(hidden)]
    #[must_use]
    pub unsafe fn builder_unzeroed(len: usize) -> Builder {
        // Use `with_capacity` & `set_len`` to avoid zeroing the buffer
        let mut builder = Builder::with_capacity(len);

        // SAFETY: we just allocated `len` bytes, and `read_exact` will fail if
        // it doesn't fill the buffer, subsequently dropping the uninitialized
        // BytesMut object
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            builder.set_len(len);
        }

        builder
    }

    /// [`Self::builder_unzeroed`] for what this slice's bytes decode to.
    #[cfg(any(feature = "lz4", zstd_any))]
    #[expect(
        clippy::unused_self,
        reason = "the other slice backend recycles memory"
    )]
    pub(crate) unsafe fn builder_for_decoded(&self, len: usize) -> Builder {
        // SAFETY: the caller promises the same.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            Self::builder_unzeroed(len)
        }
    }

    #[doc(hidden)]
    #[must_use]
    pub fn slice(&self, range: impl core::ops::RangeBounds<usize>) -> Self {
        Self(self.0.slice(range))
    }

    /// Whether both hold the same bytes.
    #[inline]
    pub(crate) fn same_bytes(&self, other: &Self) -> bool {
        self.0 == other.0
    }

    /// The allocation the slice's bytes lie in: `Bytes` does not tell its
    /// size, nor whether a sibling shares it.
    #[expect(
        clippy::unused_self,
        reason = "the other slice backend tells the allocation"
    )]
    pub(crate) fn allocation(&self) -> super::Allocation {
        super::Allocation::Unknown
    }

    /// Whether no other slice shares its bytes.
    pub(crate) fn is_unique(&self) -> bool {
        self.0.is_unique()
    }

    #[doc(hidden)]
    #[must_use]
    pub fn fused(left: &[u8], right: &[u8]) -> Self {
        let mut builder = Builder::with_capacity(left.len() + right.len());
        builder.extend_from_slice(left);
        builder.extend_from_slice(right);
        Self(builder.freeze())
    }

    /// Constructs a [`Slice`] from an I/O reader by pulling in `len` bytes.
    ///
    /// The buffer is zeroed: `R` is any safe reader, free to look at it.
    #[doc(hidden)]
    #[cfg(feature = "std")]
    pub fn from_reader<R: std::io::Read>(reader: &mut R, len: usize) -> std::io::Result<Self> {
        let mut builder = Builder::zeroed(len);
        reader.read_exact(&mut builder)?;
        Ok(Self(builder.freeze()))
    }

    /// `no_std` mirror of [`Slice::from_reader`] over [`crate::io::Read`].
    ///
    /// # Errors
    ///
    /// Returns an error if an I/O error occurred.
    #[doc(hidden)]
    #[cfg(not(feature = "std"))]
    pub fn from_reader<R: crate::io::Read>(reader: &mut R, len: usize) -> crate::io::Result<Self> {
        let mut builder = Builder::zeroed(len);
        reader.read_exact(&mut builder)?;
        Ok(Self(builder.freeze()))
    }
}

impl From<Bytes> for Slice {
    fn from(value: Bytes) -> Self {
        Self(value)
    }
}

impl From<Slice> for Bytes {
    fn from(value: Slice) -> Self {
        value.0
    }
}

// Bytes::from<Vec<u8>> is zero-copy optimized
impl From<Vec<u8>> for Slice {
    fn from(value: Vec<u8>) -> Self {
        Self(Bytes::from(value))
    }
}

// Bytes::from<String> is zero-copy optimized
impl From<String> for Slice {
    fn from(value: String) -> Self {
        Self(Bytes::from(value))
    }
}
