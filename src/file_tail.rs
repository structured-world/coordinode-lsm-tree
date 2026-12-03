// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The end of a file, read in one request when the file is opened.
//!
//! An archive's trailer, table of contents and the sections an open reads of
//! a blob file or a table lie together at its end. Read one by one, each a
//! request of its own and some of them more than once, they cost an open a
//! request per section, a seek each on rotating storage. A [`FileTail`] reads
//! the end once and serves the archive's table of contents and those sections
//! from memory.

use crate::Slice;
use crate::fs::FsFile;

/// How much of a file's end one request reads: a blob file's table of
/// contents, metadata, frame index and dictionary, a table's trailing
/// sections, and all of a small file.
pub(crate) const TAIL_PREFETCH: u64 = 256 * 1024;

/// The bytes of a file from `start` to its end.
pub(crate) struct FileTail {
    /// Where the bytes held start in the file.
    start: u64,
    bytes: alloc::vec::Vec<u8>,
}

impl FileTail {
    /// The last [`TAIL_PREFETCH`] bytes of `file`, or all of a shorter one,
    /// in one request.
    ///
    /// # Errors
    ///
    /// The file's length or its read failing.
    pub(crate) fn read(file: &dyn FsFile) -> crate::io::Result<Self> {
        let len = file.metadata()?.len;
        // All of a file shorter than the prefetch: its start, not a wrap.
        let start = len.saturating_sub(TAIL_PREFETCH);
        let bytes = read_range(file, start, len)?;
        Ok(Self { start, bytes })
    }

    /// The file's length.
    pub(crate) fn file_len(&self) -> u64 {
        self.start + self.bytes.len() as u64
    }

    /// The archive `file` holds, its trailer and table of contents parsed
    /// from the bytes held, extended once down to the table of contents when
    /// it starts before them.
    ///
    /// # Errors
    ///
    /// As [`crate::sfa::Reader::from_reader`].
    pub(crate) fn archive(&mut self, file: &dyn FsFile) -> crate::sfa::Result<crate::sfa::Reader> {
        let mut cursor = TailCursor::new(self);
        match crate::sfa::Reader::from_reader(&mut cursor) {
            Ok(reader) => Ok(reader),
            Err(error) => {
                let Some(below) = cursor.below else {
                    return Err(error);
                };
                self.cover(file, below)?;
                crate::sfa::Reader::from_reader(&mut TailCursor::new(self))
            }
        }
    }

    /// The `len` bytes of `file` at `pos`, copied out of the bytes held when
    /// they lie there, the bytes held first extended down to `pos` when it
    /// lies at most [`TAIL_PREFETCH`] before them, and read by a request of
    /// their own otherwise.
    ///
    /// # Errors
    ///
    /// As [`crate::file::read_exact`].
    pub(crate) fn read_at(
        &mut self,
        file: &dyn FsFile,
        pos: u64,
        len: usize,
    ) -> crate::io::Result<Slice> {
        let Some(end) = pos.checked_add(len as u64) else {
            return crate::file::read_exact(file, pos, len);
        };
        if end > self.file_len() || self.start.saturating_sub(pos) > TAIL_PREFETCH {
            return crate::file::read_exact(file, pos, len);
        }
        if pos < self.start {
            self.cover(file, pos)?;
        }
        let from = usize::try_from(pos - self.start).map_err(|_| beyond_memory())?;
        // Within the bytes held: `end` is at most the file's length, which
        // they reach, and `pos` at least their start.
        let held = from
            .checked_add(len)
            .and_then(|to| self.bytes.get(from..to))
            .ok_or_else(beyond_memory)?;
        Ok(Slice::from(held))
    }

    /// Extends the bytes held down to `from` with one request.
    fn cover(&mut self, file: &dyn FsFile, from: u64) -> crate::io::Result<()> {
        if from >= self.start {
            return Ok(());
        }
        let mut bytes = read_range(file, from, self.start)?;
        bytes.extend_from_slice(&self.bytes);
        self.bytes = bytes;
        self.start = from;
        Ok(())
    }
}

/// The bytes of `file` in `[from, to)`, in one request.
fn read_range(file: &dyn FsFile, from: u64, to: u64) -> crate::io::Result<alloc::vec::Vec<u8>> {
    let len = usize::try_from(to - from).map_err(|_| beyond_memory())?;
    Ok(crate::file::read_exact(file, from, len)?.to_vec())
}

/// A span of the file larger than memory can address.
fn beyond_memory() -> crate::io::Error {
    crate::io::Error::other("a file span past what memory addresses")
}

/// A reader over a [`FileTail`] at the file's own offsets. A read before the
/// bytes held fails and records where it was asked, so the caller can cover
/// it and parse again.
struct TailCursor<'a> {
    tail: &'a FileTail,
    pos: u64,
    below: Option<u64>,
}

impl<'a> TailCursor<'a> {
    fn new(tail: &'a FileTail) -> Self {
        Self {
            tail,
            pos: 0,
            below: None,
        }
    }

    fn read_into(&mut self, buf: &mut [u8]) -> crate::io::Result<usize> {
        if self.pos < self.tail.start {
            self.below = Some(self.below.map_or(self.pos, |below| below.min(self.pos)));
            return Err(crate::io::Error::other("read before the file tail held"));
        }
        let at = usize::try_from(self.pos - self.tail.start).map_err(|_| beyond_memory())?;
        let held = self.tail.bytes.get(at..).unwrap_or_default();
        let n = held.len().min(buf.len());
        if let (Some(to), Some(from)) = (buf.get_mut(..n), held.get(..n)) {
            to.copy_from_slice(from);
        }
        self.pos += n as u64;
        Ok(n)
    }

    fn seek_to(&mut self, to: Option<u64>) -> crate::io::Result<u64> {
        let to = to.ok_or_else(|| crate::io::Error::other("seek outside the file"))?;
        self.pos = to;
        Ok(to)
    }
}

#[cfg(feature = "std")]
impl std::io::Read for TailCursor<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.read_into(buf).map_err(Into::into)
    }
}

#[cfg(feature = "std")]
impl std::io::Seek for TailCursor<'_> {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        let to = match pos {
            std::io::SeekFrom::Start(n) => Some(n),
            std::io::SeekFrom::End(off) => self.tail.file_len().checked_add_signed(off),
            std::io::SeekFrom::Current(off) => self.pos.checked_add_signed(off),
        };
        self.seek_to(to).map_err(Into::into)
    }
}

#[cfg(not(feature = "std"))]
impl crate::io::Read for TailCursor<'_> {
    fn read(&mut self, buf: &mut [u8]) -> crate::io::Result<usize> {
        self.read_into(buf)
    }
}

#[cfg(not(feature = "std"))]
impl crate::io::Seek for TailCursor<'_> {
    fn seek(&mut self, pos: crate::io::SeekFrom) -> crate::io::Result<u64> {
        let to = match pos {
            crate::io::SeekFrom::Start(n) => Some(n),
            crate::io::SeekFrom::End(off) => self.tail.file_len().checked_add_signed(off),
            crate::io::SeekFrom::Current(off) => self.pos.checked_add_signed(off),
        };
        self.seek_to(to)
    }
}

#[cfg(test)]
mod tests;
