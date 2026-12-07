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
    /// The bytes held, read into this allocation itself.
    bytes: Slice,
    /// Whether a read just before the bytes held extends them; off for a
    /// tail whose read failed, so each section is read alone.
    extends: bool,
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
        let bytes = crate::file::read_exact(
            file,
            start,
            usize::try_from(len - start).map_err(|_| beyond_memory())?,
        )?;
        Ok(Self {
            start,
            bytes,
            extends: true,
        })
    }

    /// [`Self::read`], or, when that read fails on the bytes themselves, a
    /// tail holding nothing, through which the archive's trailer and table of
    /// contents and each section are read by requests of their own: damage
    /// in the tail then fails only the read that reaches it, as it did before
    /// the tail was read whole, and need not lie in a section an open reads.
    ///
    /// # Errors
    ///
    /// The file's length failing, or a transient read error (one a retry
    /// could read through), which is the caller's to see.
    pub(crate) fn open(file: &dyn FsFile) -> crate::io::Result<Self> {
        match Self::read(file) {
            Ok(tail) => Ok(tail),
            Err(error) if error.kind().is_environmental() => Err(error),
            Err(_) => Ok(Self {
                start: file.metadata()?.len,
                bytes: Slice::from(&[][..]),
                extends: false,
            }),
        }
    }

    /// The file's length.
    pub(crate) fn file_len(&self) -> u64 {
        self.start + self.bytes.len() as u64
    }

    /// The archive `file` holds, its trailer and table of contents parsed
    /// from the bytes held, extended once down to the table of contents when
    /// it starts at most [`TAIL_PREFETCH`] before them. One further away,
    /// where only a damaged trailer points on a file the prefetch covers, is
    /// read from `file` in the parser's own chunks, so the pointer costs no
    /// read of the file up to the tail before its magic is checked.
    ///
    /// # Errors
    ///
    /// As [`crate::sfa::Reader::from_reader`].
    pub(crate) fn archive(&mut self, file: &dyn FsFile) -> crate::sfa::Result<crate::sfa::Reader> {
        // At most the trailer and then the table of contents are missing.
        for _ in 0..2 {
            let mut cursor = TailCursor::new(self, file);
            match crate::sfa::Reader::from_reader(&mut cursor) {
                Ok(reader) => return Ok(reader),
                Err(error) => {
                    let Some(below) = cursor.below else {
                        return Err(error);
                    };
                    self.cover(file, below)?;
                }
            }
        }
        crate::sfa::Reader::from_reader(&mut TailCursor::new(self, file))
    }

    /// `decode` of the `len` bytes of `file` at `pos`: borrowed out of the
    /// bytes held when they lie there, the bytes held first extended down to
    /// `pos` when the range runs into them or starts at most
    /// [`TAIL_PREFETCH`] before them, and read by a request of their own
    /// otherwise. The sections an open reads are decoded and dropped, so a
    /// held one is not copied out.
    ///
    /// # Errors
    ///
    /// As [`crate::file::read_exact`].
    pub(crate) fn with_at<R>(
        &mut self,
        file: &dyn FsFile,
        pos: u64,
        len: usize,
        decode: impl FnOnce(&[u8]) -> R,
    ) -> crate::io::Result<R> {
        match self.held(file, pos, len)? {
            Some(held) => Ok(decode(held)),
            None => Ok(decode(&crate::file::read_exact(file, pos, len)?)),
        }
    }

    /// Fills `buf` from `pos` as [`FsFile::read_at`] does, out of the bytes
    /// held under the same rule as [`Self::read_at`], and from `file` by a
    /// request of its own otherwise.
    fn copy_at(&mut self, file: &dyn FsFile, pos: u64, buf: &mut [u8]) -> crate::io::Result<usize> {
        let file_len = self.file_len();
        if pos >= file_len {
            return Ok(0);
        }
        // Fill-or-EOF: a read reaching past the end returns what lies before it.
        let len = usize::try_from(file_len - pos).map_or(buf.len(), |rest| rest.min(buf.len()));
        match self.held(file, pos, len)? {
            Some(held) => {
                if let Some(to) = buf.get_mut(..len) {
                    to.copy_from_slice(held);
                }
                Ok(len)
            }
            None => file.read_at(buf, pos),
        }
    }

    /// Fills `buf` from `pos` as [`FsFile::read_at_buf`] does, uninitialized
    /// memory and all: out of the bytes held under the rule of
    /// [`Self::read_at`], and through `file`'s own `read_at_buf` otherwise.
    fn fill_at(
        &mut self,
        file: &dyn FsFile,
        pos: u64,
        buf: &mut crate::fs::ReadBuf<'_>,
    ) -> crate::io::Result<()> {
        let file_len = self.file_len();
        if pos >= file_len {
            return buf.set_filled(0);
        }
        // Fill-or-EOF, as `copy_at`.
        let capacity = buf.capacity();
        let len = usize::try_from(file_len - pos).map_or(capacity, |rest| rest.min(capacity));
        match self.held(file, pos, len)? {
            // SAFETY: the closure writes the held bytes, initialized, at the
            // start of the memory, and returns how many; none when they do
            // not fit, which `len` at most the capacity rules out.
            #[expect(unsafe_code, reason = "see safety")]
            Some(held) => unsafe {
                buf.fill_with(|memory| {
                    let Some(to) = memory.get_mut(..held.len()) else {
                        return Ok(0);
                    };
                    to.write_copy_of_slice(held);
                    Ok(held.len())
                })
            },
            None => file.read_at_buf(buf, pos),
        }
    }

    /// The `len` bytes at `pos` out of the bytes held, extended down to `pos`
    /// first when it lies at most [`TAIL_PREFETCH`] before them; `None` when
    /// they are to be read by a request of their own.
    fn held(
        &mut self,
        file: &dyn FsFile,
        pos: u64,
        len: usize,
    ) -> crate::io::Result<Option<&[u8]>> {
        let Some(end) = pos.checked_add(len as u64) else {
            return Ok(None);
        };
        let before = pos < self.start && !self.extends;
        // A section running into the bytes held lacks only what lies before
        // them, however far it starts; one ending before them is extended to
        // only from within the prefetch.
        let far = end <= self.start && self.start.saturating_sub(pos) > TAIL_PREFETCH;
        if before || end > self.file_len() || far {
            return Ok(None);
        }
        if pos < self.start
            && let Err(error) = self.cover(file, pos)
        {
            // The extension reads what lies between the section and the bytes
            // held; damage there is not the section's, which is read alone.
            if error.kind().is_environmental() {
                return Err(error);
            }
            return Ok(None);
        }
        let from = usize::try_from(pos - self.start).map_err(|_| beyond_memory())?;
        // Within the bytes held: `end` is at most the file's length, which
        // they reach, and `pos` at least their start.
        from.checked_add(len)
            .and_then(|to| self.bytes.get(from..to))
            .map(Some)
            .ok_or_else(beyond_memory)
    }

    /// Extends the bytes held down to `from` with one request, read into the
    /// allocation the extended bytes are held in.
    fn cover(&mut self, file: &dyn FsFile, from: u64) -> crate::io::Result<()> {
        if from >= self.start {
            return Ok(());
        }
        let below = usize::try_from(self.start - from).map_err(|_| beyond_memory())?;
        let total = below
            .checked_add(self.bytes.len())
            .ok_or_else(beyond_memory)?;
        let mut extended = crate::slice::UnfilledSlice::new(total);
        let mut target = extended.target();
        let read = {
            let mut lower = target.portion(0, below);
            file.read_at_buf(&mut lower, from)?;
            lower.filled()
        };
        if read != below {
            return Err(crate::io::Error::new(
                crate::io::ErrorKind::UnexpectedEof,
                "the file ended before the bytes held",
            ));
        }
        target.extend_from_portion(read);
        target.append(&self.bytes);
        if target.filled() != total {
            return Err(beyond_memory());
        }
        // SAFETY: `target` counted every one of the `total` bytes filled: the
        // read filled the first `below`, and the bytes held were copied after.
        #[expect(unsafe_code, reason = "see safety")]
        let bytes = unsafe { extended.assume_filled() };
        self.bytes = bytes;
        self.start = from;
        Ok(())
    }
}

/// A file being opened, its reads served out of its [`FileTail`] where they
/// lie in it, or each by a request of its own without one: what an open
/// passes to the code that reads the sections of a table, which reads
/// through a file.
pub(crate) struct TailFile<'a> {
    file: &'a dyn FsFile,
    tail: spin::Mutex<Option<FileTail>>,
}

impl<'a> TailFile<'a> {
    pub(crate) fn new(file: &'a dyn FsFile, tail: Option<FileTail>) -> Self {
        Self {
            file,
            tail: spin::Mutex::new(tail),
        }
    }
}

/// An open reads through a [`TailFile`] by position only.
#[cfg(feature = "std")]
fn positioned_only<T>() -> std::io::Result<T> {
    Err(std::io::Error::other(
        "a file being opened is read by position",
    ))
}

#[cfg(not(feature = "std"))]
impl crate::io::Read for TailFile<'_> {
    fn read(&mut self, _buf: &mut [u8]) -> crate::io::Result<usize> {
        Err(crate::io::Error::other(
            "a file being opened is read by position",
        ))
    }
}

#[cfg(not(feature = "std"))]
impl crate::io::Write for TailFile<'_> {
    fn write(&mut self, _buf: &[u8]) -> crate::io::Result<usize> {
        Err(crate::io::Error::other(
            "a file being opened is read by position",
        ))
    }

    fn flush(&mut self) -> crate::io::Result<()> {
        Err(crate::io::Error::other(
            "a file being opened is read by position",
        ))
    }
}

#[cfg(not(feature = "std"))]
impl crate::io::Seek for TailFile<'_> {
    fn seek(&mut self, _pos: crate::io::SeekFrom) -> crate::io::Result<u64> {
        Err(crate::io::Error::other(
            "a file being opened is read by position",
        ))
    }
}

#[cfg(feature = "std")]
impl std::io::Read for TailFile<'_> {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        positioned_only()
    }
}

#[cfg(feature = "std")]
impl std::io::Write for TailFile<'_> {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        positioned_only()
    }

    fn flush(&mut self) -> std::io::Result<()> {
        positioned_only()
    }
}

#[cfg(feature = "std")]
impl std::io::Seek for TailFile<'_> {
    fn seek(&mut self, _pos: std::io::SeekFrom) -> std::io::Result<u64> {
        positioned_only()
    }
}

impl FsFile for TailFile<'_> {
    fn sync_all(&self) -> crate::io::Result<()> {
        self.file.sync_all()
    }

    fn sync_data(&self) -> crate::io::Result<()> {
        self.file.sync_data()
    }

    fn metadata(&self) -> crate::io::Result<crate::fs::FsMetadata> {
        self.file.metadata()
    }

    fn set_len(&self, size: u64) -> crate::io::Result<()> {
        self.file.set_len(size)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> crate::io::Result<usize> {
        match self.tail.lock().as_mut() {
            Some(tail) => tail.copy_at(self.file, offset, buf),
            None => self.file.read_at(buf, offset),
        }
    }

    fn read_at_buf(&self, buf: &mut crate::fs::ReadBuf<'_>, offset: u64) -> crate::io::Result<()> {
        match self.tail.lock().as_mut() {
            Some(tail) => tail.fill_at(self.file, offset, buf),
            None => self.file.read_at_buf(buf, offset),
        }
    }

    fn lock_exclusive(&self) -> crate::io::Result<()> {
        self.file.lock_exclusive()
    }

    fn backing_fd(&self) -> Option<i32> {
        self.file.backing_fd()
    }
}

/// A span of the file larger than memory can address.
fn beyond_memory() -> crate::io::Error {
    crate::io::Error::other("a file span past what memory addresses")
}

/// A reader over a [`FileTail`] at the file's own offsets. A read before the
/// bytes held, within [`TAIL_PREFETCH`] of them, fails and records where it
/// was asked, so the caller can cover it and parse again; one further away is
/// read from the file as asked.
struct TailCursor<'a> {
    tail: &'a FileTail,
    file: &'a dyn FsFile,
    pos: u64,
    below: Option<u64>,
}

impl<'a> TailCursor<'a> {
    fn new(tail: &'a FileTail, file: &'a dyn FsFile) -> Self {
        Self {
            tail,
            file,
            pos: 0,
            below: None,
        }
    }

    fn read_into(&mut self, buf: &mut [u8]) -> crate::io::Result<usize> {
        if self.pos < self.tail.start {
            if self.tail.start - self.pos > TAIL_PREFETCH {
                // Fill-or-EOF up to the bytes held, which this read must not
                // run into: they are served from memory on the next read.
                let room = usize::try_from(self.tail.start - self.pos).unwrap_or(usize::MAX);
                let to = buf.len().min(room);
                let n = self
                    .file
                    .read_at(buf.get_mut(..to).unwrap_or_default(), self.pos)?;
                self.pos += n as u64;
                return Ok(n);
            }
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
