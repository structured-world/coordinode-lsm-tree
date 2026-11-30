// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::GlobalTableId;
use crate::descriptor_table::DescriptorTable;
use alloc::sync::Arc;

use crate::fs::{FileHint, Fs, FsFile, FsOpenOptions};
use crate::path::Path;

/// Tells the kernel `file` is read where a lookup lands, never onward from
/// there: a block or a value, at an offset the read before it says nothing
/// about. Left on its default the kernel reads ahead of each such read, by up
/// to the device's readahead window, and the lookup waits for bytes nothing
/// asked for. A scan reads ahead by its own requests and a compaction reads
/// through a descriptor of its own, so neither loses anything.
///
/// Advisory: a backend that refuses the hint keeps its default policy.
pub(crate) fn advise_lookups(file: &dyn FsFile) {
    if let Err(e) = file.hint(FileHint::Random) {
        log::debug!("file accessor: random-access hint refused: {e}");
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
    /// A pinned descriptor: `file` held open for every lookup of its table or
    /// blob file, advised as lookups read it.
    #[must_use]
    pub(crate) fn pinned(file: Arc<dyn FsFile>) -> Self {
        advise_lookups(file.as_ref());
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
                advise_lookups(fd.as_ref());
                Ok(fd)
            }
            Self::Closed => Err(crate::io::Error::other("file accessor closed")),
        }
    }

    /// Returns a blob file FD, opening via [`Fs`] on descriptor-table cache miss.
    ///
    /// See [`get_or_open_table`](Self::get_or_open_table) for
    /// semantics of the `Option<bool>` cache-hit indicator.
    pub fn get_or_open_blob_file(
        &self,
        table_id: &GlobalTableId,
        path: &Path,
    ) -> crate::io::Result<(Arc<dyn FsFile>, Option<bool>)> {
        match self {
            Self::File(fd) => Ok((fd.clone(), None)),
            Self::DescriptorTable { table, fs } => {
                if let Some(fd) = table.access_for_blob_file(table_id) {
                    return Ok((fd, Some(true)));
                }
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                table.insert_for_blob_file(*table_id, fd.clone());
                Ok((fd, Some(false)))
            }
            Self::Closed => Err(crate::io::Error::other("file accessor closed")),
        }
    }

    /// Pre-populates the blob file FD cache after creating a new blob file.
    pub fn insert_for_blob_file(&self, table_id: GlobalTableId, fd: Arc<dyn FsFile>) {
        if let Self::DescriptorTable { table, .. } = self {
            table.insert_for_blob_file(table_id, fd);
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
