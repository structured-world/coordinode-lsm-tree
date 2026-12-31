// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::GlobalTableId;
use crate::descriptor_table::DescriptorTable;
use alloc::sync::Arc;

use crate::fs::{FileHint, Fs, FsFile, FsOpenOptions};
use crate::path::Path;

/// Who reads ahead of a read of a table or blob file: what its descriptor
/// is advised.
///
/// A lookup, single or batched, reads every table and blob file through a
/// descriptor advised random access and asks for only its own bytes, as
/// `RocksDB` reads every file; the advice is a hint the kernel may weigh, not
/// a bound on what it reads. With a descriptor cache a scan reads through a
/// descriptor of its own on the kernel's readahead; a pinned descriptor is
/// the only one its file has, and scans read through it as lookups do.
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
///
/// Reading a large value alone has a price warm: the kernel builds large
/// folios only in windows that grow past the request, so the single pages a
/// read of only its own bytes leaves copy out 1 to 5% slower, on pages that
/// cold lookups brought in; and a pass over every value in turn finds no
/// neighbour already read, so its median 4 MiB read took 3 ms against 1 ms
/// with readahead. Readahead buys both with the bytes it reads past every
/// value, which is what holds a cold lookup's p99 at 1.15 to 1.5 of
/// `RocksDB`'s against 0.82 to 0.93 alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadAhead {
    /// The kernel, by its own policy.
    Kernel,
    /// Nobody: a read takes its own bytes.
    Off,
}

impl ReadAhead {
    /// The mean on-disk bytes of a file's values from which a lookup reads
    /// them with the kernel's readahead off.
    pub(crate) const LARGE_VALUE_BYTES: u64 = 256 * 1024;

    /// For a blob file of `items` values taking `on_disk_bytes` in all, or a
    /// table of `items` data blocks taking `on_disk_bytes`.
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
        /// What a table descriptor opened on a miss is advised. A blob file's
        /// reads name theirs on each call, since its scans read it otherwise.
        read_ahead: ReadAhead,
    },

    /// Sentinel used during [`Drop`] to move ownership of the file handle
    /// before deleting the underlying file. Not constructed outside `Drop`.
    #[doc(hidden)]
    Closed,
}

impl FileAccessor {
    /// A pinned descriptor of a blob file: `file` held open for every read of
    /// it, advised random access as a lookup's descriptor is, whatever the
    /// size of its values, since its lookups read through it.
    #[must_use]
    pub(crate) fn pinned_blob_file(file: Arc<dyn FsFile>) -> Self {
        ReadAhead::Off.advise(file.as_ref());
        Self::File(file)
    }

    /// A pinned descriptor of a table: `file` held open for every read of
    /// it, advised as `read_ahead` says.
    #[must_use]
    pub(crate) fn pinned_table(file: Arc<dyn FsFile>, read_ahead: ReadAhead) -> Self {
        read_ahead.advise(file.as_ref());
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

    /// The descriptor every read goes through, when it is a pinned one.
    #[cfg(feature = "std")]
    pub(crate) fn pinned(&self) -> Option<&dyn FsFile> {
        match self {
            Self::File(file) => Some(&**file),
            Self::DescriptorTable { .. } | Self::Closed => None,
        }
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
    /// A descriptor opened here is advised as the accessor's `read_ahead`
    /// says: random access for a table of large blocks, whose lookups the
    /// kernel would otherwise read as much again past, the kernel's policy
    /// for one of small blocks.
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
            Self::DescriptorTable {
                table,
                fs,
                read_ahead,
            } => {
                if let Some(fd) = table.access_for_table(table_id) {
                    return Ok((fd, Some(true)));
                }
                let epoch = table.table_epoch();
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                read_ahead.advise(fd.as_ref());
                table.cache_opened_table(table_id, fd.clone(), epoch);
                Ok((fd, Some(false)))
            }
            Self::Closed => Err(crate::io::Error::other("file accessor closed")),
        }
    }

    /// [`Self::get_or_open_table`] for a scan when `scan` is set: a table
    /// whose lookups read with the kernel's readahead off is scanned through
    /// a descriptor of its own, which the kernel reads ahead of, as a blob
    /// file is. The kernel's readahead brings a scan's next blocks into the
    /// page cache in large folios; a descriptor advised random access leaves
    /// single pages, out of which a warm scan of 1 MiB blocks ran at 0.63 of
    /// `RocksDB`'s time against 0.50. A pinned descriptor is the only one the
    /// table has.
    pub(crate) fn get_or_open_table_for(
        &self,
        table_id: &GlobalTableId,
        path: &Path,
        scan: bool,
    ) -> crate::io::Result<(Arc<dyn FsFile>, Option<bool>)> {
        match self {
            Self::DescriptorTable {
                table,
                fs,
                read_ahead: ReadAhead::Off,
            } if scan => {
                if let Some(fd) = table.access_for_table_scan(table_id) {
                    return Ok((fd, Some(true)));
                }
                let epoch = table.table_epoch();
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                table.cache_opened_table_scan(table_id, fd.clone(), epoch);
                Ok((fd, Some(false)))
            }
            _ => self.get_or_open_table(table_id, path),
        }
    }

    /// [`Self::peek_or_open_table`] for a scan when `scan` is set, as
    /// [`Self::get_or_open_table_for`] picks the descriptor.
    pub(crate) fn peek_or_open_table_for(
        &self,
        table_id: &GlobalTableId,
        path: &Path,
        scan: bool,
    ) -> crate::io::Result<Arc<dyn FsFile>> {
        match self {
            Self::DescriptorTable {
                table,
                fs,
                read_ahead: ReadAhead::Off,
            } if scan => {
                if let Some(fd) = table.peek_for_table_scan(table_id) {
                    return Ok(fd);
                }
                Ok(Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?))
            }
            _ => self.peek_or_open_table(table_id, path),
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
            Self::DescriptorTable {
                table,
                fs,
                read_ahead,
            } => {
                if let Some(fd) = table.peek_for_table(table_id) {
                    return Ok(fd);
                }
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                read_ahead.advise(fd.as_ref());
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
            Self::DescriptorTable { table, fs, .. } => {
                if let Some(fd) = table.access_for_blob_file(table_id, read_ahead) {
                    return Ok((fd, Some(true)));
                }
                let epoch = table.blob_epoch();
                let fd: Arc<dyn FsFile> =
                    Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
                read_ahead.advise(fd.as_ref());
                table.cache_opened_blob_file(table_id, fd.clone(), read_ahead, epoch);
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
