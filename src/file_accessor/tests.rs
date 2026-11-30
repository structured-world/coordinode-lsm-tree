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

/// A descriptor pinned for a file's lookups is advised random access: left on
/// the kernel's default, each lookup would wait for readahead past its bytes.
#[test]
fn pinned_descriptor_is_advised_random() {
    let spy = Arc::new(HintSpy::default());
    let accessor = FileAccessor::pinned(spy.clone());

    assert!(matches!(accessor, FileAccessor::File(_)));
    assert_eq!(spy.hints(), [FileHint::Random]);
}

/// A table descriptor entering the cache every lookup shares is advised
/// random access, whoever opened it.
#[test]
fn cached_table_descriptor_is_advised_random() {
    let spy = Arc::new(HintSpy::default());
    let descriptors = DescriptorTable::new(4);
    let id = GlobalTableId::from((0, 7));

    descriptors.insert_for_table(id, spy.clone());

    assert!(descriptors.access_for_table(&id).is_some());
    assert_eq!(spy.hints(), [FileHint::Random]);
}

/// A blob file descriptor entering the cache is advised the same way: a
/// value's read takes its frames and nothing after them.
#[test]
fn cached_blob_descriptor_is_advised_random() {
    let spy = Arc::new(HintSpy::default());
    let descriptors = DescriptorTable::new(4);
    let id = GlobalTableId::from((0, 7));

    descriptors.insert_for_blob_file(id, spy.clone());

    assert!(descriptors.access_for_blob_file(&id).is_some());
    assert_eq!(spy.hints(), [FileHint::Random]);
}
