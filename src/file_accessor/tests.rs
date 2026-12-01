// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::*;
use crate::fs::FsMetadata;
use crate::io;
use std::sync::Mutex;

/// A file that records the hints it is given and serves nothing else.
#[derive(Default)]
struct HintSpy {
    hints: Mutex<Vec<FileHint>>,
}

impl HintSpy {
    fn hints(&self) -> Vec<FileHint> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<FileHint>> {
        self.hints
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn unsupported<T>() -> io::Result<T> {
    Err(io::Error::other("the spy serves no I/O"))
}

fn no_stream<T>() -> std::io::Result<T> {
    Err(std::io::Error::other("the spy serves no I/O"))
}

impl std::io::Read for HintSpy {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        no_stream()
    }
}

impl std::io::Write for HintSpy {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        no_stream()
    }

    fn flush(&mut self) -> std::io::Result<()> {
        no_stream()
    }
}

impl std::io::Seek for HintSpy {
    fn seek(&mut self, _pos: std::io::SeekFrom) -> std::io::Result<u64> {
        no_stream()
    }
}

impl FsFile for HintSpy {
    fn sync_all(&self) -> io::Result<()> {
        unsupported()
    }

    fn sync_data(&self) -> io::Result<()> {
        unsupported()
    }

    fn metadata(&self) -> io::Result<FsMetadata> {
        unsupported()
    }

    fn set_len(&self, _size: u64) -> io::Result<()> {
        unsupported()
    }

    fn read_at(&self, _buf: &mut [u8], _offset: u64) -> io::Result<usize> {
        unsupported()
    }

    fn lock_exclusive(&self) -> io::Result<()> {
        unsupported()
    }

    fn hint(&self, hint: FileHint) -> io::Result<()> {
        self.lock().push(hint);
        Ok(())
    }
}

/// A blob file whose values average the large size or more on disk is read
/// with the kernel's readahead off; one of smaller values, or of none, keeps
/// it.
#[test]
fn read_ahead_for_values_turns_off_at_the_large_mean() {
    let large = ReadAhead::LARGE_VALUE_BYTES;

    assert_eq!(ReadAhead::for_values(16, 16 * large), ReadAhead::Off);
    assert_eq!(ReadAhead::for_values(1, 64 * large), ReadAhead::Off);
    assert_eq!(ReadAhead::for_values(16, 16 * large - 1), ReadAhead::Kernel);
    assert_eq!(ReadAhead::for_values(1_000, 256_000), ReadAhead::Kernel);
    assert_eq!(ReadAhead::for_values(0, 0), ReadAhead::Kernel);
}

/// A descriptor pinned for a file of large values is advised random access:
/// left on the kernel's default, each lookup would wait for readahead past
/// its value.
#[test]
fn pinned_blob_file_of_large_values_is_advised_random() {
    let spy = Arc::new(HintSpy::default());
    let accessor = FileAccessor::pinned_blob_file(spy.clone(), ReadAhead::Off);

    assert!(matches!(accessor, FileAccessor::File(_)));
    assert_eq!(spy.hints(), [FileHint::Random]);
}

/// A descriptor pinned for a file of small values is left on the kernel's
/// policy: its readahead brings in the values the next lookups read.
#[test]
fn pinned_blob_file_of_small_values_is_not_advised() {
    let spy = Arc::new(HintSpy::default());
    let accessor = FileAccessor::pinned_blob_file(spy.clone(), ReadAhead::Kernel);

    assert!(matches!(accessor, FileAccessor::File(_)));
    assert_eq!(spy.hints(), []);
}

/// A blob file descriptor placed in the cache every lookup shares is advised
/// by the file's values, as a pinned one is.
#[test]
fn cached_blob_descriptor_is_advised_by_its_values() {
    let descriptors = Arc::new(DescriptorTable::new(4));
    let accessor = FileAccessor::DescriptorTable {
        table: Arc::clone(&descriptors),
        fs: Arc::new(crate::fs::StdFs),
        read_ahead: ReadAhead::Kernel,
    };
    let (large, small) = (Arc::new(HintSpy::default()), Arc::new(HintSpy::default()));
    let (large_id, small_id) = (GlobalTableId::from((0, 7)), GlobalTableId::from((0, 8)));

    accessor.insert_for_blob_file(large_id, large.clone(), ReadAhead::Off);
    accessor.insert_for_blob_file(small_id, small.clone(), ReadAhead::Kernel);

    assert!(
        descriptors
            .access_for_blob_file(&large_id, ReadAhead::Off)
            .is_some()
    );
    assert!(
        descriptors
            .access_for_blob_file(&small_id, ReadAhead::Kernel)
            .is_some()
    );
    assert_eq!(large.hints(), [FileHint::Random]);
    assert_eq!(small.hints(), []);
}

/// A file of large values keeps a descriptor for each way it is read: the
/// one its lookups are advised through is not the one a scan reads through,
/// which the kernel reads ahead of, and closing the file's descriptors closes
/// both.
#[test]
fn a_scan_reads_a_file_of_large_values_through_a_descriptor_of_its_own() {
    let descriptors = Arc::new(DescriptorTable::new(8));
    let (lookup, scan) = (Arc::new(HintSpy::default()), Arc::new(HintSpy::default()));
    let id = GlobalTableId::from((0, 7));

    descriptors.insert_for_blob_file(id, lookup, ReadAhead::Off);
    assert!(
        descriptors
            .access_for_blob_file(&id, ReadAhead::Kernel)
            .is_none(),
        "the lookups' descriptor is not handed to a scan"
    );
    let accessor = FileAccessor::DescriptorTable {
        table: Arc::clone(&descriptors),
        fs: Arc::new(crate::fs::StdFs),
        read_ahead: ReadAhead::Off,
    };
    accessor.insert_for_blob_file(id, scan.clone(), ReadAhead::Kernel);

    assert_eq!(scan.hints(), [], "the scan's descriptor is not advised");
    assert_eq!(descriptors.len(), 2);
    accessor.remove_for_blob_file(&id);
    assert_eq!(descriptors.len(), 0, "both descriptors are closed");
}

/// A table descriptor put into the cache as it is keeps the kernel's
/// readahead: a lookup's block brings in the blocks beside it.
#[test]
fn table_descriptor_is_not_advised() {
    let spy = Arc::new(HintSpy::default());
    let descriptors = DescriptorTable::new(4);
    let id = GlobalTableId::from((0, 7));

    descriptors.insert_for_table(id, spy.clone());

    assert!(descriptors.access_for_table(&id).is_some());
    assert_eq!(spy.hints(), []);
}

/// A table pinned for its lookups is advised as its data blocks say: one of
/// large blocks (large values kept in the table) random access, as a blob
/// file of large values is, one of small blocks not. Guards against a lookup
/// of a large block waiting for the kernel to read as much again past it.
#[test]
fn pinned_table_is_advised_by_its_blocks() {
    let (large, small) = (Arc::new(HintSpy::default()), Arc::new(HintSpy::default()));
    let block = ReadAhead::LARGE_VALUE_BYTES;

    let _ = FileAccessor::pinned_table(large.clone(), ReadAhead::for_values(16, 16 * block));
    let _ = FileAccessor::pinned_table(small.clone(), ReadAhead::for_values(4_096, 4_096 * 4_096));

    assert_eq!(large.hints(), [FileHint::Random]);
    assert_eq!(small.hints(), []);
}
