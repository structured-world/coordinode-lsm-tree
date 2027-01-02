// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The destination of a queued block read, which becomes the block's
//! [`Slice`] once filled.

use super::{BlockBuf, BlockProgress, FsFile};
use crate::Slice;
use crate::slice::UnfilledSlice;
use alloc::boxed::Box;
use core::mem::MaybeUninit;

/// The destination of one [`QueuedRead`](super::QueuedRead): memory allocated
/// unzeroed, which a read fills in place and which then becomes the block's
/// [`Slice`] without a copy.
///
/// The memory is taken when the read reaches the buffer, not when the buffer
/// is made: a queue that reads one block after the other then reads each into
/// the memory the one before gave back, which is still in the processor's
/// cache, and holds no memory for the reads still waiting.
///
/// It keeps count of how much of it is initialized and how much was filled,
/// as a [`BlockBuf`] does, and fills only through one: see
/// [`fill_with`](Self::fill_with).
///
/// # Examples
///
/// ```
/// use lsm_tree::fs::QueuedBuf;
///
/// let mut buf = QueuedBuf::new(5);
/// buf.fill_with(|block| block.append(b"hello"));
/// assert!(buf.is_full());
/// assert_eq!(buf.into_slice().as_deref(), Some(&b"hello"[..]));
/// ```
pub struct QueuedBuf {
    /// `None` until something asks to write the bytes.
    storage: Option<Storage>,
    /// Makes them.
    memory: fn(usize) -> UnfilledSlice,
    len: usize,
    /// The bytes from the start known to be initialized.
    init: usize,
    filled: usize,
}

/// Where the bytes are. A short slice holds its bytes inline, so it is boxed
/// here: a read in flight writes through a pointer taken at submission, and
/// the buffer moves between the queue's lists meanwhile.
enum Storage {
    Direct(UnfilledSlice),
    Boxed(Box<UnfilledSlice>),
}

impl Storage {
    fn of(slice: UnfilledSlice) -> Self {
        if slice.bytes_move_with_it() {
            Self::Boxed(Box::new(slice))
        } else {
            Self::Direct(slice)
        }
    }

    fn get(&self) -> &UnfilledSlice {
        match self {
            Self::Direct(slice) => slice,
            Self::Boxed(slice) => slice,
        }
    }

    fn get_mut(&mut self) -> &mut UnfilledSlice {
        match self {
            Self::Direct(slice) => slice,
            Self::Boxed(slice) => slice,
        }
    }
}

impl QueuedBuf {
    /// A destination of `len` bytes, none of them written.
    #[must_use]
    pub const fn new(len: usize) -> Self {
        Self::in_memory_of(UnfilledSlice::new, len)
    }

    /// [`Self::new`] for a value a batched read hands out: its memory serves
    /// a later batch once the value is let go of.
    pub(crate) const fn recycled(len: usize) -> Self {
        Self::in_memory_of(UnfilledSlice::recycled, len)
    }

    const fn in_memory_of(memory: fn(usize) -> UnfilledSlice, len: usize) -> Self {
        Self {
            storage: None,
            memory,
            len,
            init: 0,
            filled: 0,
        }
    }

    /// How many bytes the read wants.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.len
    }

    /// How many bytes have been written so far.
    #[must_use]
    pub fn filled(&self) -> usize {
        self.filled
    }

    /// Whether the read has been filled completely.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.filled == self.capacity()
    }

    /// The bytes written so far: the whole block once [`is_full`](Self::is_full).
    #[must_use]
    pub fn filled_bytes(&self) -> &[u8] {
        let Some(storage) = &self.storage else {
            return &[];
        };
        let bytes = storage.get().uninit();
        // SAFETY: the first `filled` bytes are initialized (`filled <= init`),
        // and `MaybeUninit<u8>` has the layout of `u8`.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            core::slice::from_raw_parts(bytes.as_ptr().cast::<u8>(), self.filled)
        }
    }

    /// Lends the buffer to `fill` as a [`BlockBuf`], and counts here what
    /// `fill` wrote and counted there.
    ///
    /// A [`BlockBuf`] that comes back over memory other than this buffer's
    /// (`fill` swapped in one of its own) counts nothing.
    pub fn fill_with<R>(&mut self, fill: impl FnOnce(&mut BlockBuf<'_>) -> R) -> R {
        let mut buf = self.block_buf();
        let result = fill(&mut buf);
        let progress = buf.progress();
        self.settle(&progress);
        result
    }

    /// Fills what is left of the buffer from `file`, starting `filled()`
    /// bytes past `offset`, with one [`FsFile::read_at_buf`]: unzeroed where
    /// the file only writes.
    ///
    /// # Errors
    ///
    /// The read's error; a file ending before the buffer is full is
    /// [`ErrorKind::UnexpectedEof`](crate::io::ErrorKind::UnexpectedEof).
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::fs::{Fs, FsFile, FsOpenOptions, MemFs, QueuedBuf};
    /// use std::io::Write;
    /// use std::path::Path;
    ///
    /// let fs = MemFs::new();
    /// fs.create_dir_all(Path::new("/d"))?;
    /// let path = Path::new("/d/f");
    /// fs.open(path, &FsOpenOptions::new().write(true).create(true))?
    ///     .write_all(b"hello, world")?;
    /// let file = fs.open(path, &FsOpenOptions::new().read(true))?;
    ///
    /// let mut buf = QueuedBuf::new(5);
    /// buf.read_from(file.as_ref(), 7)?;
    /// assert_eq!(buf.filled_bytes(), b"world");
    /// # Ok::<(), lsm_tree::io::Error>(())
    /// ```
    pub fn read_from(&mut self, file: &dyn FsFile, offset: u64) -> crate::io::Result<()> {
        let at = offset.checked_add(self.filled as u64).ok_or_else(|| {
            crate::io::Error::new(
                crate::io::ErrorKind::InvalidInput,
                "QueuedBuf::read_from: offset past the largest file position",
            )
        })?;
        self.fill_with(|block| block.fill_unfilled(|target| file.read_at_buf(target, at)))?;
        if !self.is_full() {
            return Err(crate::io::Error::new(
                crate::io::ErrorKind::UnexpectedEof,
                "QueuedBuf::read_from: the file ends before the block does",
            ));
        }
        Ok(())
    }

    /// [`Self::read_from`] for a buffer none of which is filled yet, which
    /// calls `waits` before it waits for the device, as
    /// [`crate::file::read_exact_or`] does.
    ///
    /// # Errors
    ///
    /// As [`Self::read_from`].
    pub(crate) fn read_from_or(
        &mut self,
        file: &dyn FsFile,
        offset: u64,
        waits: impl FnOnce(bool),
    ) -> crate::io::Result<()> {
        debug_assert_eq!(self.filled, 0, "the read starts at the first byte");
        self.fill_with(|block| {
            block.fill_unfilled(|target| crate::file::fill_or(file, offset, target, waits))
        })?;
        if !self.is_full() {
            return Err(crate::io::Error::new(
                crate::io::ErrorKind::UnexpectedEof,
                "QueuedBuf::read_from_or: the file ends before the block does",
            ));
        }
        Ok(())
    }

    /// Fills the buffer, none of it filled yet, as a single read takes a large
    /// value or block: in `parts` parts if the page cache does not hold it, and
    /// otherwise as [`Self::read_from`] does.
    ///
    /// # Errors
    ///
    /// As [`Self::read_from`].
    #[cfg(feature = "std")]
    pub(crate) fn read_large_from(
        &mut self,
        file: &dyn FsFile,
        offset: u64,
        parts: u8,
    ) -> crate::io::Result<()> {
        debug_assert_eq!(self.filled, 0, "a large read starts at its first byte");
        if !crate::file::is_cold(file, offset) {
            return self.read_from(file, offset);
        }
        crate::file::fill_split(file, offset, self.uninit_mut(), parts)?;
        self.filled = self.capacity();
        self.init = self.filled;
        Ok(())
    }

    /// The buffer as a [`BlockBuf`], from where it stands. What is filled
    /// through it counts here once [`Self::settle`] is given its progress.
    pub(crate) fn block_buf(&mut self) -> BlockBuf<'_> {
        let (init, filled) = (self.init, self.filled);
        BlockBuf::resume(self.uninit_mut(), init, filled)
    }

    /// Counts what a [`BlockBuf`] from [`Self::block_buf`] was filled with,
    /// if it is still over this buffer's memory.
    pub(crate) fn settle(&mut self, progress: &BlockProgress) {
        let Some(storage) = &self.storage else {
            return;
        };
        let bytes = storage.get().uninit();
        if progress.at != bytes.as_ptr() || progress.len != bytes.len() {
            return;
        }
        self.init = progress.init;
        self.filled = progress.filled;
    }

    /// The unfilled part, whether initialized or not, for a read that only
    /// writes it, such as one a kernel ring carries out.
    ///
    /// # Safety
    ///
    /// The caller must not read a byte of it before writing that byte, and
    /// must not use the pointer once this buffer is dropped or turned into a
    /// slice.
    #[cfg(all(feature = "std", target_os = "linux"))]
    pub(crate) unsafe fn unfilled_ptr(&mut self) -> (*mut u8, usize) {
        let filled = self.filled;
        let rest = self.uninit_mut().get_mut(filled..).unwrap_or_default();
        (rest.as_mut_ptr().cast::<u8>(), rest.len())
    }

    /// Counts `n` more bytes as filled.
    ///
    /// # Safety
    ///
    /// The `n` bytes after those filled so far must have been written.
    #[cfg(all(feature = "std", target_os = "linux"))]
    pub(crate) unsafe fn assume_written(&mut self, n: usize) {
        let remaining = self.capacity() - self.filled;
        self.filled += n.min(remaining);
        self.init = self.init.max(self.filled);
    }

    /// The address of the bytes, which stays put while the buffer moves: a
    /// queue tells its reads apart by it.
    #[cfg(feature = "std")]
    pub(crate) fn addr(&mut self) -> usize {
        self.uninit_mut().as_ptr() as usize
    }

    /// The block, once the buffer is filled; `None` while it is not.
    #[must_use]
    pub fn into_slice(self) -> Option<Slice> {
        if !self.is_full() {
            return None;
        }
        // Full with no memory taken only when it wants no byte.
        let storage = self
            .storage
            .unwrap_or_else(|| Storage::of((self.memory)(self.len)));
        let slice = match storage {
            Storage::Direct(slice) => slice,
            Storage::Boxed(slice) => *slice,
        };
        // SAFETY: every byte was filled, and a filled byte is initialized.
        #[expect(unsafe_code, reason = "see safety")]
        Some(unsafe { slice.assume_filled() })
    }

    fn uninit_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        self.storage
            .get_or_insert_with(|| Storage::of((self.memory)(self.len)))
            .get_mut()
            .uninit_mut()
    }
}

impl core::fmt::Debug for QueuedBuf {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("QueuedBuf")
            .field("capacity", &self.capacity())
            .field("init", &self.init)
            .field("filled", &self.filled)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[expect(clippy::expect_used, reason = "test code")]
mod tests;
