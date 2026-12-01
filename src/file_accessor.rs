// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::GlobalTableId;
use crate::descriptor_table::DescriptorTable;
use alloc::sync::Arc;

use crate::fs::{FileHint, Fs, FsFile, FsOpenOptions};
use crate::path::Path;

/// Who reads ahead of a read of a blob file: what its descriptor is advised.
///
/// A lookup reads a file of large values with the kernel's readahead off, as
/// `RocksDB` reads every file; a scan reads every blob file with it on. A
/// table is always read with it off ([`FileAccessor::get_or_open_table`]).
///
/// A scan reads a file's values in the order they lie, so the kernel's window
/// brings in what it reads next, in folios that grow as the window does; a
/// warm read then copies out of them a third faster than out of the single
/// pages a read with no readahead leaves.
///
/// The kernel reads ahead of a read that lands away from the one before it by
/// a window sized from the request, up to the device's readahead limit: twice
/// the request once it is a quarter of the limit, the whole limit past half
/// of it. Around a small value that brings in its neighbours, which the next
/// lookups and a scan read. Around a value the size of the window it reads as
/// much again that nothing asked for, and the next lookup's read waits behind
/// it: with an 8 MiB limit a cold 4 MiB value took 14 ms at p99 against 9 ms
/// read alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadAhead {
    /// The kernel, by its own policy.
    Kernel,
    /// Nobody: a read takes its own bytes.
    Off,
}

impl ReadAhead {
    /// The mean on-disk bytes of a file's values from which a lookup reads
    /// them with the kernel's readahead off.
    pub(crate) const LARGE_VALUE_BYTES: u64 = 256 * 1024;

    /// For a blob file of `items` values taking `on_disk_bytes` in all.
    #[must_use]
    pub(crate) const fn for_values(items: u64, on_disk_bytes: u64) -> Self {
        if items > 0 && on_disk_bytes / items >= Self::LARGE_VALUE_BYTES {
            Self::Off
        } else {
            Self::Kernel
        }
    }

    /// Advises `file`, just opened for lookups. Advisory: a backend that
    /// refuses the hint keeps its default policy.
    pub(crate) fn advise(self, file: &dyn FsFile) {
        if self == Self::Off
            && let Err(e) = file.hint(FileHint::Random)
        {
            log::debug!("file accessor: random-access hint refused: {e}");
        }
    }
}

/// Allows accessing a file (either cached or pinned)
#[derive(Clone)]
pub enum FileAccessor {
    /// Pinned file descriptor
    ///
    /// This is used in case file descriptor cache is `None` (to skip cache lookups)
    File(Arc<dyn FsFile>),

    /// Access to file descriptor cache with [`Fs`]-based fallback for
    /// cache misses.
    DescriptorTable {
        /// The FD cache.
        table: Arc<DescriptorTable>,
        /// Filesystem backend for opening files on cache miss.
        fs: Arc<dyn Fs>,
    },

    /// Sentinel used during [`Drop`] to move ownership of the file handle
    /// before deleting the underlying file. Not constructed outside `Drop`.
    #[doc(hidden)]
    Closed,
}

impl FileAccessor {
    /// A pinned descriptor of a blob file: `file` held open for every lookup
    /// of it, advised as `read_ahead` says.
    #[must_use]
    pub(crate) fn pinned_blob_file(file: Arc<dyn FsFile>, read_ahead: ReadAhead) -> Self {
        read_ahead.advise(file.as_ref());
        Self::File(file)
    }

    /// A pinned descriptor of a table: `file` held open for every read of
    /// it, advised random access as every table descriptor is (see
    /// [`Self::get_or_open_table`]).
    #[must_use]
    pub(crate) fn pinned_table(file: Arc<dyn FsFile>) -> Self {
        ReadAhead::Off.advise(file.as_ref());
        Self::File(file)
    }

    #[must_use]
    pub fn as_descriptor_table(&self) -> Option<&DescriptorTable> {
        match self {
            Self::DescriptorTable { table, .. } => Some(table),
            Self::File(_) | Self::Closed => None,
        }
    }

    /// Whether later accesses can be RETARGETED at a replacement inode:
    /// the descriptor-table variant re-resolves the path after a cache
    /// eviction, while a pinned FD is bound to its inode for the table's
    /// lifetime (the in-place heal's unshare must refuse the detach then —
    /// a rename would leave every later read on the dead inode).
    #[must_use]
    pub fn can_retarget(&self) -> bool {
        matches!(self, Self::DescriptorTable { .. })
    }

    /// The descriptor cache's table epoch: a descriptor resolved under it
    /// stays current until it changes. A pinned FD never changes.
    pub(crate) fn table_epoch(&self) -> u64 {
        match self {
            Self::DescriptorTable { table, .. } => table.table_epoch(),
            Self::File(_) | Self::Closed => 0,
        }
    }

    /// Returns a table FD, opening via [`Fs`] on descriptor-table cache miss.
    ///
    /// A table descriptor is advised random access, as `RocksDB` advises
    /// every file: a lookup reads its block and nothing past it, and a scan
    /// reads ahead itself, a window it grows as it goes on. Left to the
    /// kernel, a lookup of a block of a large value waited for as much again
    /// read past it.
    ///
    /// Returns `(fd, None)` for pinned FDs (no cache involved),
    /// `(fd, Some(true))` for descriptor-table cache hit,
    /// `(fd, Some(false))` for cache miss (freshly opened and cached).
    pub fn get_or_open_table(
        &self,
        table_id: &GlobalTableId,
        path: &Path,
    ) -> crate::io::Result<(Arc<dyn FsFile>, Option<bool>)> {
        match self {
            Self::File(fd) => Ok((fd.clone(), None)),
            Self::DescriptorTable { table, fs } => {
                if let Some(fd) = table.access_for_table(table_id) {
                    return Ok((fd, Some(true)));
                }
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                ReadAhead::Off.advise(fd.as_ref());
                table.insert_for_table(*table_id, fd.clone());
                Ok((fd, Some(false)))
            }
            Self::Closed => Err(crate::io::Error::other("file accessor closed")),
        }
    }

    /// Returns a table FD without touching the descriptor cache: a cached one
    /// is used without being promoted, and a miss opens the file for this
    /// caller alone rather than caching it, so the read leaves no trace a
    /// later caller could see.
    pub(crate) fn peek_or_open_table(
        &self,
        table_id: &GlobalTableId,
        path: &Path,
    ) -> crate::io::Result<Arc<dyn FsFile>> {
        match self {
            Self::File(fd) => Ok(fd.clone()),
            Self::DescriptorTable { table, fs } => {
                if let Some(fd) = table.peek_for_table(table_id) {
                    return Ok(fd);
                }
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                ReadAhead::Off.advise(fd.as_ref());
                Ok(fd)
            }
            Self::Closed => Err(crate::io::Error::other("file accessor closed")),
        }
    }

    /// Returns a blob file FD read as `read_ahead` says, opening via [`Fs`]
    /// on descriptor-table cache miss and advising what it opens. A pinned
    /// descriptor is the only one the file has, advised when it was pinned.
    ///
    /// See [`get_or_open_table`](Self::get_or_open_table) for
    /// semantics of the `Option<bool>` cache-hit indicator.
    pub(crate) fn get_or_open_blob_file(
        &self,
        table_id: &GlobalTableId,
        path: &Path,
        read_ahead: ReadAhead,
    ) -> crate::io::Result<(Arc<dyn FsFile>, Option<bool>)> {
        match self {
            Self::File(fd) => Ok((fd.clone(), None)),
            Self::DescriptorTable { table, fs } => {
                if let Some(fd) = table.access_for_blob_file(table_id, read_ahead) {
                    return Ok((fd, Some(true)));
                }
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                read_ahead.advise(fd.as_ref());
                table.insert_for_blob_file(*table_id, fd.clone(), read_ahead);
                Ok((fd, Some(false)))
            }
            Self::Closed => Err(crate::io::Error::other("file accessor closed")),
        }
    }

    /// Pre-populates the blob file FD cache after creating a new blob file,
    /// its descriptor advised as `read_ahead` says.
    pub(crate) fn insert_for_blob_file(
        &self,
        table_id: GlobalTableId,
        fd: Arc<dyn FsFile>,
        read_ahead: ReadAhead,
    ) {
        if let Self::DescriptorTable { table, .. } = self {
            read_ahead.advise(fd.as_ref());
            table.insert_for_blob_file(table_id, fd, read_ahead);
        }
    }

    /// Removes a table FD from the descriptor cache.
    ///
    /// No-op for pinned `Self::File` variant (no cache to evict from).
    pub fn remove_for_table(&self, table_id: &GlobalTableId) {
        if let Self::DescriptorTable { table, .. } = self {
            table.remove_for_table(table_id);
        }
    }

    /// Removes a blob file FD from the descriptor cache.
    ///
    /// No-op for pinned `Self::File` variant (no cache to evict from).
    pub fn remove_for_blob_file(&self, table_id: &GlobalTableId) {
        if let Self::DescriptorTable { table, .. } = self {
            table.remove_for_blob_file(table_id);
        }
    }
}

#[cfg(test)]
mod tests;

impl core::fmt::Debug for FileAccessor {
    fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
        match self {
            Self::File(_) => write!(f, "FileAccessor::Pinned"),
            Self::DescriptorTable { .. } => {
                write!(f, "FileAccessor::DescriptorTable")
            }
            Self::Closed => write!(f, "FileAccessor::Closed"),
        }
    }
}
