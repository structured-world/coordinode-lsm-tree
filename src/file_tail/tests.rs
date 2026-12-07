// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

#![expect(
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "test code over in-memory fixtures"
)]

use super::*;
use crate::fs::{Fs, FsMetadata, FsOpenOptions, MemFs};
use core::sync::atomic::{AtomicUsize, Ordering};

/// A file on [`MemFs`] read through a wrapper that counts the reads made of
/// it and fails those that reach a damaged range.
struct Counted {
    inner: alloc::boxed::Box<dyn FsFile>,
    reads: AtomicUsize,
    /// The most bytes one read asked for.
    largest: AtomicUsize,
    /// Bytes a read fails on as damaged, `[from, to)`.
    damaged: Option<(u64, u64)>,
    /// The bytes all reads asked for together.
    total: AtomicUsize,
}

impl Counted {
    #[expect(clippy::expect_used, reason = "test fixture setup")]
    fn new(bytes: &[u8]) -> Self {
        use std::io::Write as _;

        let fs = MemFs::new();
        let path = std::path::Path::new("/tail");
        let mut file = fs
            .open(path, &FsOpenOptions::new().write(true).create(true))
            .expect("create the fixture");
        file.write_all(bytes).expect("write the fixture");
        let inner = fs
            .open(path, &FsOpenOptions::new().read(true))
            .expect("open the fixture");
        Self {
            inner,
            reads: AtomicUsize::new(0),
            largest: AtomicUsize::new(0),
            damaged: None,
            total: AtomicUsize::new(0),
        }
    }

    fn total(&self) -> usize {
        self.total.load(Ordering::SeqCst)
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn largest(&self) -> usize {
        self.largest.load(Ordering::SeqCst)
    }
}

fn no_stream<T>() -> std::io::Result<T> {
    Err(std::io::Error::other("positioned reads only"))
}

impl std::io::Read for Counted {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        no_stream()
    }
}

impl std::io::Write for Counted {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        no_stream()
    }

    fn flush(&mut self) -> std::io::Result<()> {
        no_stream()
    }
}

impl std::io::Seek for Counted {
    fn seek(&mut self, _pos: std::io::SeekFrom) -> std::io::Result<u64> {
        no_stream()
    }
}

impl FsFile for Counted {
    fn sync_all(&self) -> crate::io::Result<()> {
        Ok(())
    }

    fn sync_data(&self) -> crate::io::Result<()> {
        Ok(())
    }

    fn metadata(&self) -> crate::io::Result<FsMetadata> {
        self.inner.metadata()
    }

    fn set_len(&self, _size: u64) -> crate::io::Result<()> {
        Err(crate::io::Error::other("read only"))
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> crate::io::Result<usize> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.largest.fetch_max(buf.len(), Ordering::SeqCst);
        self.total.fetch_add(buf.len(), Ordering::SeqCst);
        if let Some((bad_from, bad_to)) = self.damaged
            && offset < bad_to
            && offset + buf.len() as u64 > bad_from
        {
            return Err(crate::io::Error::new(
                crate::io::ErrorKind::InvalidData,
                "damaged bytes",
            ));
        }
        self.inner.read_at(buf, offset)
    }

    fn lock_exclusive(&self) -> crate::io::Result<()> {
        Ok(())
    }
}

/// The `len` bytes at `pos` through `tail`, copied out to compare.
fn read(
    tail: &mut FileTail,
    file: &dyn FsFile,
    pos: u64,
    len: usize,
) -> crate::io::Result<alloc::vec::Vec<u8>> {
    tail.with_at(file, pos, len, <[u8]>::to_vec)
}

/// Bytes that differ at every offset, so a misplaced copy shows.
fn pattern(len: usize) -> alloc::vec::Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// An archive of a `data` section of `data_len` bytes followed by small
/// `meta` and `index` sections, as a blob file lays out its own.
fn archive(data_len: usize) -> crate::Result<alloc::vec::Vec<u8>> {
    use std::io::Write as _;

    let mut writer = crate::sfa::Writer::from_writer(std::io::Cursor::new(alloc::vec::Vec::new()));
    writer.start("data")?;
    writer.write_all(&pattern(data_len))?;
    writer.start("meta")?;
    writer.write_all(b"the metadata")?;
    writer.start("index")?;
    writer.write_all(&[7; 2_000])?;
    Ok(writer.into_inner()?.into_inner())
}

/// A file no longer than the prefetch is read whole by one request, and
/// every read of it after that is served from memory, as the file holds it.
#[test]
fn a_short_file_is_read_once_and_served_from_memory() -> crate::Result<()> {
    let bytes = pattern(10_000);
    let file = Counted::new(&bytes);
    let mut tail = FileTail::read(&file)?;
    assert_eq!(file.reads(), 1);
    assert_eq!(tail.file_len(), 10_000);
    for (pos, len) in [(0, 100), (4_096, 35), (9_900, 100), (0, 10_000)] {
        assert_eq!(
            &*read(&mut tail, &file, pos, len)?,
            &bytes[pos as usize..pos as usize + len]
        );
    }
    assert_eq!(file.reads(), 1, "no read after the tail's");
    Ok(())
}

/// A read into uninitialized memory through a file being opened fills it with
/// the file's bytes: out of the tail without a request, far below it through
/// the file, and up to the end only where it reaches past the end.
#[test]
fn a_read_into_uninitialized_memory_through_the_tail_fills_it() -> crate::Result<()> {
    let len = 1 << 20;
    let bytes = pattern(len);
    let file = Counted::new(&bytes);
    let tail = TailFile::new(&file, Some(FileTail::read(&file)?));
    assert_eq!(file.reads(), 1);

    let read = |pos: u64, capacity: usize| -> crate::Result<alloc::vec::Vec<u8>> {
        let mut memory = alloc::vec![core::mem::MaybeUninit::<u8>::uninit(); capacity];
        let mut buf = crate::fs::ReadBuf::uninit(&mut memory);
        tail.read_at_buf(&mut buf, pos)?;
        let filled = buf.filled();
        Ok(buf.init_mut()[..filled].to_vec())
    };

    let held = len as u64 - 10_000;
    assert_eq!(
        read(held, 4_000)?,
        &bytes[held as usize..held as usize + 4_000]
    );
    assert_eq!(file.reads(), 1, "served out of the tail");
    assert_eq!(
        read(len as u64 - 100, 4_000)?,
        &bytes[len - 100..],
        "fill-or-EOF"
    );
    assert!(read(len as u64, 16)?.is_empty(), "nothing past the end");
    assert_eq!(read(64, 4_000)?, &bytes[64..4_064]);
    assert_eq!(file.reads(), 2, "a far read goes to the file");
    Ok(())
}

/// An archive's trailer, table of contents and its trailing sections are
/// served by the one request that read the tail, with the bytes the file
/// holds; guards an open against a request per section.
#[test]
fn an_archive_and_its_trailing_sections_take_one_request() -> crate::Result<()> {
    let bytes = archive(4 << 20)?;
    let file = Counted::new(&bytes);
    let mut tail = FileTail::read(&file)?;
    let toc = tail.archive(&file)?;
    for name in [&b"meta"[..], b"index"] {
        let Some(entry) = toc.toc().section(name) else {
            panic!("the archive lists its sections");
        };
        let len = usize::try_from(entry.len()).unwrap_or(usize::MAX);
        let at = usize::try_from(entry.pos()).unwrap_or(usize::MAX);
        assert_eq!(
            &*read(&mut tail, &file, entry.pos(), len)?,
            &bytes[at..at + len]
        );
    }
    assert_eq!(file.reads(), 1, "the tail's request alone");
    Ok(())
}

/// A section that starts before the bytes held, within the prefetch of them,
/// extends them with one request and is served whole; one further away is
/// read by a request of its own and leaves them as they were.
#[test]
fn a_read_before_the_tail_extends_it_only_when_near() -> crate::Result<()> {
    let len = 4 << 20;
    let bytes = pattern(len);
    let file = Counted::new(&bytes);
    let mut tail = FileTail::read(&file)?;
    let start = len as u64 - TAIL_PREFETCH;

    let near = start - 1_000;
    assert_eq!(
        &*read(&mut tail, &file, near, 3_000)?,
        &bytes[near as usize..near as usize + 3_000]
    );
    assert_eq!(file.reads(), 2, "one request extends the tail");
    assert_eq!(
        &*read(&mut tail, &file, near, 10)?,
        &bytes[near as usize..near as usize + 10]
    );
    assert_eq!(file.reads(), 2, "then held");

    assert_eq!(&*read(&mut tail, &file, 0, 64)?, &bytes[..64]);
    assert_eq!(file.reads(), 3, "a far read is a request of its own");
    assert_eq!(&*read(&mut tail, &file, 0, 64)?, &bytes[..64]);
    assert_eq!(file.reads(), 4, "and is not held");
    Ok(())
}

/// A trailer whose table of contents position was damaged to the file's
/// start fails the open without reading the file up to its tail: the table of
/// contents far below the tail is read in the parser's own chunks. Guards
/// against a damaged pointer costing a read, and a buffer, the size of the
/// file before the magic check rejects it.
#[test]
fn a_damaged_toc_position_far_below_the_tail_reads_no_more_than_chunks() -> crate::Result<()> {
    let mut bytes = archive(8 << 20)?;
    let len = bytes.len();
    // The trailer ends with the table of contents' position and length.
    bytes[len - 16..len - 8].copy_from_slice(&0_u64.to_le_bytes());
    let file = Counted::new(&bytes);
    let mut tail = FileTail::read(&file)?;
    assert!(tail.archive(&file).is_err(), "the damaged trailer fails");
    assert!(
        file.largest() <= TAIL_PREFETCH as usize,
        "no read past the tail's own: largest {}",
        file.largest()
    );
    assert_eq!(tail.file_len(), len as u64);
    Ok(())
}

/// A section that starts further than the prefetch before the bytes held but
/// runs into them reads only the part it lacks: the held part is not asked
/// of the file again. Guards an open against reading a range twice.
#[test]
fn a_section_running_into_the_tail_reads_only_what_it_lacks() -> crate::Result<()> {
    let len = 4 << 20;
    let bytes = pattern(len);
    let file = Counted::new(&bytes);
    let mut tail = FileTail::read(&file)?;
    let start = len as u64 - TAIL_PREFETCH;
    let before = file.total();

    let pos = start - TAIL_PREFETCH - 1_000;
    let section = (TAIL_PREFETCH + 1_000 + 5_000) as usize;
    assert_eq!(
        &*read(&mut tail, &file, pos, section)?,
        &bytes[pos as usize..pos as usize + section]
    );
    assert_eq!(
        file.total() - before,
        (start - pos) as usize,
        "only the bytes before the tail are read"
    );
    Ok(())
}

/// Damage between a section and the bytes held fails neither the section's
/// read nor the next one: the extension that would reach it falls back to a
/// read of the section alone, and the bytes held stay as they were. Guards
/// against an intact section failing on damage it does not hold.
#[test]
fn damage_between_a_section_and_the_tail_fails_only_the_extension() -> crate::Result<()> {
    let len = 4 << 20;
    let bytes = pattern(len);
    let start = len as u64 - TAIL_PREFETCH;
    let mut file = Counted::new(&bytes);
    let mut tail = FileTail::read(&file)?;
    file.damaged = Some((start - 100, start - 50));

    let pos = start - 10_000;
    assert_eq!(
        &*read(&mut tail, &file, pos, 1_000)?,
        &bytes[pos as usize..pos as usize + 1_000]
    );
    assert_eq!(tail.file_len(), len as u64);
    assert_eq!(
        &*read(&mut tail, &file, start, 64)?,
        &bytes[start as usize..start as usize + 64],
        "the bytes held still serve"
    );
    Ok(())
}

/// A read past the file's end fails as it does read from the file.
#[test]
fn a_read_past_the_end_fails() -> crate::Result<()> {
    let file = Counted::new(&pattern(1_000));
    let mut tail = FileTail::read(&file)?;
    assert!(read(&mut tail, &file, 990, 20).is_err());
    Ok(())
}
