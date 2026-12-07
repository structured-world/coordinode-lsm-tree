// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::*;
use crate::fs::{FsMetadata, MemFs};
use crate::io;
use std::sync::Mutex;

/// The hints the spies sharing it were given, in order.
type Hints = Arc<Mutex<Vec<FileHint>>>;

/// The path of the file every spy here opens on its [`MemFs`].
const FIXTURE: &str = "/t/7";

/// A [`MemFs`] holding the one file the spies open.
#[expect(clippy::expect_used, reason = "test fixture setup")]
fn fixture_fs() -> MemFs {
    use std::io::Write as _;

    let fs = MemFs::new();
    fs.create_dir_all(Path::new("/t"))
        .expect("create the fixture's folder");
    let mut file = fs
        .open(
            Path::new(FIXTURE),
            &FsOpenOptions::new().write(true).create(true),
        )
        .expect("create the fixture");
    file.write_all(&[7; 4_096]).expect("write the fixture");
    fs
}

/// A file on [`MemFs`] read through a wrapper that records the hints it is
/// given and passes everything to the file; its copies are handles of their
/// own on the same file and record into the same list.
struct HintSpy {
    fs: MemFs,
    inner: Box<dyn FsFile>,
    hints: Hints,
}

impl HintSpy {
    fn new() -> Self {
        Self::on(fixture_fs(), Hints::default())
    }

    /// A spy over a new handle on `fs`'s fixture, recording into `hints`.
    #[expect(clippy::expect_used, reason = "test fixture setup")]
    fn on(fs: MemFs, hints: Hints) -> Self {
        let inner = fs
            .open(Path::new(FIXTURE), &FsOpenOptions::new().read(true))
            .expect("open the fixture");
        Self { fs, inner, hints }
    }

    fn hints(&self) -> Vec<FileHint> {
        lock(&self.hints).clone()
    }

    /// A spy over another handle on the same file, recording into this one's
    /// list.
    fn copy(&self) -> Self {
        Self::on(self.fs.clone(), Arc::clone(&self.hints))
    }
}

fn lock(hints: &Hints) -> std::sync::MutexGuard<'_, Vec<FileHint>> {
    hints
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl std::io::Read for HintSpy {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf)
    }
}

impl std::io::Write for HintSpy {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl std::io::Seek for HintSpy {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(pos)
    }
}

impl FsFile for HintSpy {
    fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all()
    }

    fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    fn metadata(&self) -> io::Result<FsMetadata> {
        self.inner.metadata()
    }

    fn set_len(&self, size: u64) -> io::Result<()> {
        self.inner.set_len(size)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.inner.read_at(buf, offset)
    }

    fn lock_exclusive(&self) -> io::Result<()> {
        self.inner.lock_exclusive()
    }

    fn hint(&self, hint: FileHint) -> io::Result<()> {
        lock(&self.hints).push(hint);
        self.inner.hint(hint)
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
    let spy = Arc::new(HintSpy::new());
    let accessor = FileAccessor::pinned_blob_file(spy.clone(), ReadAhead::Off);

    assert!(matches!(accessor, FileAccessor::File(_)));
    assert_eq!(spy.hints(), [FileHint::Random]);
}

/// A descriptor pinned for a file of small values is left on the kernel's
/// policy: its readahead brings in the values the next lookups read.
#[test]
fn pinned_blob_file_of_small_values_is_not_advised() {
    let spy = Arc::new(HintSpy::new());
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
    let (large, small) = (Arc::new(HintSpy::new()), Arc::new(HintSpy::new()));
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
    let (lookup, scan) = (Arc::new(HintSpy::new()), Arc::new(HintSpy::new()));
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
        read_ahead: ReadAhead::Kernel,
    };
    accessor.insert_for_blob_file(id, scan.clone(), ReadAhead::Kernel);

    assert_eq!(scan.hints(), [], "the scan's descriptor is not advised");
    assert_eq!(descriptors.len(), 2);
    accessor.remove_for_blob_file(&id);
    assert_eq!(descriptors.len(), 0, "both descriptors are closed");
}

/// [`MemFs`] behind a wrapper whose every opened file is a spy recording
/// into `spy`'s list.
struct SpyFs {
    spy: HintSpy,
}

impl crate::fs::Fs for SpyFs {
    fn open(&self, path: &Path, opts: &FsOpenOptions) -> io::Result<Box<dyn FsFile>> {
        Ok(Box::new(HintSpy {
            fs: self.spy.fs.clone(),
            inner: self.spy.fs.open(path, opts)?,
            hints: Arc::clone(&self.spy.hints),
        }))
    }
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.spy.fs.create_dir_all(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<crate::fs::FsDirEntry>> {
        self.spy.fs.read_dir(path)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.spy.fs.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.spy.fs.remove_dir_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.spy.fs.rename(from, to)
    }
    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        crate::fs::Fs::metadata(&self.spy.fs, path)
    }
    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        self.spy.fs.sync_directory(path)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.spy.fs.exists(path)
    }
}

/// A table descriptor is advised by its table's blocks: one of large blocks
/// random access, whether pinned, opened through the descriptor cache on a
/// miss, or opened for one caller alone, with a hit handing out the advised
/// one without advising it again; one of small blocks is left on the
/// kernel's policy. Guards against a lookup of a large block waiting for the
/// kernel to read as much again past it (1.09-1.28 of `RocksDB`'s time
/// cold), and against small-block lookups losing the neighbours the kernel
/// reads for reads that follow one another (0.80 of `RocksDB`'s time cold
/// left on its policy, 0.98-1.02 advised random).
#[test]
fn a_table_descriptor_is_advised_by_its_blocks() -> crate::Result<()> {
    for (read_ahead, advised) in [
        (ReadAhead::Off, &[FileHint::Random][..]),
        (ReadAhead::Kernel, &[][..]),
    ] {
        let pinned = HintSpy::new();
        let _ = FileAccessor::pinned_table(Arc::new(pinned.copy()), read_ahead);
        assert_eq!(pinned.hints(), advised, "pinned, {read_ahead:?}");

        let spy = HintSpy::new();
        let accessor = FileAccessor::DescriptorTable {
            table: Arc::new(DescriptorTable::new(4)),
            fs: Arc::new(SpyFs { spy: spy.copy() }),
            read_ahead,
        };
        let path = Path::new(FIXTURE);
        let (id, other) = (GlobalTableId::from((0, 7)), GlobalTableId::from((0, 8)));
        let (_, opened) = accessor.get_or_open_table(&id, path)?;
        assert_eq!(opened, Some(false));
        assert_eq!(spy.hints(), advised, "opened on a miss, {read_ahead:?}");
        let (_, hit) = accessor.get_or_open_table(&id, path)?;
        assert_eq!(hit, Some(true));
        assert_eq!(spy.hints(), advised, "a hit, {read_ahead:?}");
        let _ = accessor.peek_or_open_table(&other, path)?;
        assert_eq!(
            spy.hints(),
            [advised, advised].concat(),
            "opened for one caller, {read_ahead:?}"
        );
    }
    Ok(())
}

/// A table whose data blocks average the large size or more on disk is read
/// with the kernel's readahead off, one of smaller blocks with it on: the
/// bound blob files of large values use.
#[test]
fn a_table_of_large_blocks_reads_with_readahead_off() {
    let large = ReadAhead::LARGE_VALUE_BYTES;
    assert_eq!(ReadAhead::for_values(64, 64 * (1 << 20)), ReadAhead::Off);
    assert_eq!(ReadAhead::for_values(4, 4 * large), ReadAhead::Off);
    assert_eq!(ReadAhead::for_values(4, 4 * large - 1), ReadAhead::Kernel);
    assert_eq!(
        ReadAhead::for_values(4_096, 4_096 * 4_096),
        ReadAhead::Kernel
    );
}
