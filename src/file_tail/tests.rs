// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

#![allow(
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "test code over in-memory fixtures"
)]

use super::*;
use crate::fs::FsMetadata;
use core::sync::atomic::{AtomicUsize, Ordering};

/// A file held in memory that counts the reads made of it.
struct Counted {
    bytes: alloc::vec::Vec<u8>,
    reads: AtomicUsize,
}

impl Counted {
    fn new(bytes: alloc::vec::Vec<u8>) -> Self {
        Self {
            bytes,
            reads: AtomicUsize::new(0),
        }
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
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
        Ok(FsMetadata {
            len: self.bytes.len() as u64,
            is_dir: false,
            is_file: true,
        })
    }

    fn set_len(&self, _size: u64) -> crate::io::Result<()> {
        Err(crate::io::Error::other("read only"))
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> crate::io::Result<usize> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let from = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(self.bytes.len());
        let n = buf.len().min(self.bytes.len() - from);
        buf[..n].copy_from_slice(&self.bytes[from..from + n]);
        Ok(n)
    }

    fn lock_exclusive(&self) -> crate::io::Result<()> {
        Ok(())
    }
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
    let file = Counted::new(bytes.clone());
    let mut tail = FileTail::read(&file)?;
    assert_eq!(file.reads(), 1);
    assert_eq!(tail.file_len(), 10_000);
    for (pos, len) in [(0, 100), (4_096, 35), (9_900, 100), (0, 10_000)] {
        assert_eq!(
            &*tail.read_at(&file, pos, len)?,
            &bytes[pos as usize..pos as usize + len]
        );
    }
    assert_eq!(file.reads(), 1, "no read after the tail's");
    Ok(())
}

/// An archive's trailer, table of contents and its trailing sections are
/// served by the one request that read the tail, with the bytes the file
/// holds; guards an open against a request per section.
#[test]
fn an_archive_and_its_trailing_sections_take_one_request() -> crate::Result<()> {
    let bytes = archive(4 << 20)?;
    let file = Counted::new(bytes.clone());
    let mut tail = FileTail::read(&file)?;
    let toc = tail.archive(&file)?;
    for name in [&b"meta"[..], b"index"] {
        let Some(entry) = toc.toc().section(name) else {
            panic!("the archive lists its sections");
        };
        let len = usize::try_from(entry.len()).unwrap_or(usize::MAX);
        let at = usize::try_from(entry.pos()).unwrap_or(usize::MAX);
        assert_eq!(
            &*tail.read_at(&file, entry.pos(), len)?,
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
    let file = Counted::new(bytes.clone());
    let mut tail = FileTail::read(&file)?;
    let start = len as u64 - TAIL_PREFETCH;

    let near = start - 1_000;
    assert_eq!(
        &*tail.read_at(&file, near, 3_000)?,
        &bytes[near as usize..near as usize + 3_000]
    );
    assert_eq!(file.reads(), 2, "one request extends the tail");
    assert_eq!(
        &*tail.read_at(&file, near, 10)?,
        &bytes[near as usize..near as usize + 10]
    );
    assert_eq!(file.reads(), 2, "then held");

    assert_eq!(&*tail.read_at(&file, 0, 64)?, &bytes[..64]);
    assert_eq!(file.reads(), 3, "a far read is a request of its own");
    assert_eq!(&*tail.read_at(&file, 0, 64)?, &bytes[..64]);
    assert_eq!(file.reads(), 4, "and is not held");
    Ok(())
}

/// A read past the file's end fails as it does read from the file.
#[test]
fn a_read_past_the_end_fails() -> crate::Result<()> {
    let file = Counted::new(pattern(1_000));
    let mut tail = FileTail::read(&file)?;
    assert!(tail.read_at(&file, 990, 20).is_err());
    Ok(())
}
