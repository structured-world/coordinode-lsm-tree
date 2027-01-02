// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Pluggable filesystem abstraction for I/O backends.
//!
//! The [`Fs`] trait is intended to abstract the filesystem operations
//! that lsm-tree performs, allowing alternative backends such as
//! `io_uring`, in-memory filesystems for deterministic testing, or cloud
//! blob storage. Call-site migration is tracked in separate issues.
//!
//! The default implementation [`StdFs`] delegates to [`std::fs`] and
//! is a zero-sized type, so it adds no runtime overhead when used as a
//! monomorphized generic parameter.
//!
//! # Platform-specific backends
//!
//! - **Linux 5.6+**: `IoUringFs` - batched SQE submission via `io_uring`, the
//!   default backend where a ring can be created (feature-gated: `io-uring`,
//!   on by default); [`StdFs`] otherwise
//! - **Windows**: IOCP (`IoCompletionPort`) could provide similar batched
//!   completion semantics - not yet implemented, tracked for when Windows
//!   becomes a production target
//! - **macOS / BSD**: no batched I/O API exists (`dispatch_io` and `kqueue`
//!   do not help for storage I/O patterns); [`StdFs`] is the correct choice

mod aligned_buf;
mod counting_fs;
// `direct_io` is std-only (touches `std::fs::OpenOptions`). It is
// gated behind the `std` feature so a `no_std + alloc` build of
// this crate does not even attempt to compile it. The wider
// `fs::*` backend (Fs / FsFile traits, std_fs, io_uring_fs)
// still depends on `std::io::{Read, Write, Seek}` + `std::path::Path`
// - those have no `core::*` equivalents, so feature-gating just
// this submodule does not yet make a no-std build work end-to-end.
// Porting the traits off std::io / std::path is tracked as #311
// (prerequisite); the wider no-std migration epic is #274. This
// gate is the first concrete step.
#[cfg(feature = "std")]
mod open_flags;
// `std_fs` (std::fs) is genuinely std-bound and gated out of a `no_std` build.
// `mem_fs` is the no_std-capable reference backend (spin + hashbrown over the
// `crate::io` `Fs` trait): it stays unconditional so a `no_std` consumer has a
// working `Fs` implementation to use and to copy for a real backend.
mod mem_fs;
mod queued_buf;
mod read_buf;
// Programmable fault-injection backend for crash / error-path testing.
// std-gated test/dev surface: it wraps an inner Fs and implements the std
// `io::{Read, Write, Seek}` traits on its file handle (which under `std` ARE
// the `crate::io` trait aliases), so it does not participate in a no_std build.
#[cfg(feature = "std")]
mod fault_fs;
// Power-loss crash simulator: rolls files back to their last-synced content on
// `crash()`. Same std-gated test/dev rationale as `fault_fs`.
#[cfg(feature = "std")]
mod crash_fs;
#[cfg(feature = "std")]
mod std_fs;

pub use aligned_buf::AlignedBuf;
pub use counting_fs::{
    CountingFs, DirectoryWrites, FileWrites, WriteIoSnapshot, WriteIoStats, WriteOrigin,
};

#[cfg(io_uring_fs)]
mod io_uring_fs;

// Pure-Rust `no_std` io_uring driver core on raw Linux syscalls (#346).
#[cfg(all(target_os = "linux", feature = "io-uring-raw"))]
mod io_uring_raw;

// The batched-read tests every backend that reads by descriptor passes.
#[cfg(all(
    test,
    feature = "std",
    any(io_uring_fs, all(target_os = "linux", feature = "io-uring-raw"))
))]
mod batch_conformance;

#[cfg(feature = "std")]
pub use crash_fs::CrashFs;
#[cfg(all(test, feature = "std"))]
pub(crate) use fault_fs::ReadHook;
#[cfg(feature = "std")]
pub use fault_fs::{Fault, FaultFs, FaultInjector, FaultOp, FaultRule, SyncKind};
pub use mem_fs::MemFs;
pub use queued_buf::QueuedBuf;
pub use read_buf::{ReadBuf, ReadResult};
#[cfg(feature = "std")]
pub use std_fs::StdFs;
#[cfg(feature = "std")]
pub(crate) use std_fs::is_cross_device;
#[cfg(all(feature = "std", target_os = "linux"))]
pub(crate) use std_fs::{is_cached, read_cached, read_cached_into};

#[cfg(io_uring_fs)]
pub use io_uring_fs::{IoUringFs, is_io_uring_available};

// Raw-syscall `no_std` io_uring driver (#346): the driver core (`IoUringRaw`),
// the [`FsFile`] handle (`IoUringRawFile`), and the [`Fs`] backend
// (`IoUringRawFs`) that opens files on a shared ring and handles directory
// operations via plain blocking syscalls — all pure syscalls, no `io-uring`
// crate and no `std::fs`.
#[cfg(all(target_os = "linux", feature = "io-uring-raw"))]
pub use io_uring_raw::{
    IoUringRaw, IoUringRawFile, IoUringRawFs, O_CREAT, O_RDONLY, O_RDWR, O_TRUNC, O_WRONLY,
    close_raw, open_raw,
};

/// The backend a [`Config`](crate::Config) starts with: `io_uring` where the
/// kernel and the process limits allow a ring, [`StdFs`] everywhere else.
///
/// Every default config shares one ring and its thread, so a process with many
/// trees still holds one. The probe runs once: a process that cannot create a
/// ring stays on [`StdFs`] rather than failing to open a tree.
#[cfg(feature = "std")]
pub(crate) fn default_fs() -> alloc::sync::Arc<dyn Fs> {
    #[cfg(io_uring_fs)]
    {
        static SHARED: std::sync::OnceLock<Option<alloc::sync::Arc<IoUringFs>>> =
            std::sync::OnceLock::new();
        if let Some(fs) = SHARED.get_or_init(|| IoUringFs::new().ok().map(alloc::sync::Arc::new)) {
            return alloc::sync::Arc::clone(fs) as alloc::sync::Arc<dyn Fs>;
        }
    }
    alloc::sync::Arc::new(StdFs)
}

// `Read` / `Write` / `Seek` come from `crate::io`, the local mirror
// of `std::io` that compiles under `no_std + alloc`. Under `feature =
// "std"` the blanket impls in `crate::io` forward to `std::io::*`, so
// existing std-backed backends (`std_fs`, `io_uring_fs`) satisfy
// these bounds without any change to their own impls.
//
// `io::{Result, Error, ErrorKind}` come from `crate::io` (the local mirror of
// `std::io`): under `std` they bridge to/from `std::io` via `From`, so std
// backends' `?`-chains convert transparently; under `no_std` they are the
// native types. `Path`/`PathBuf` come from `crate::path` (a re-export of
// `std::path` under `std`, a `str`-key newtype under `no_std`).
use crate::io::{self, Read, Seek, Write};
use crate::path::{Path, PathBuf};
#[cfg(not(feature = "std"))]
use alloc::{boxed::Box, string::String, vec::Vec};
use core::mem::MaybeUninit;

/// Options for opening a file through the [`Fs`] trait.
///
/// Mirrors the builder API of [`std::fs::OpenOptions`].
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors std::fs::OpenOptions which uses bool flags for each mode"
)]
// `non_exhaustive` paired with the `direct_io` field landing in the
// same release. The new field already breaks struct-literal
// callers; bundling `non_exhaustive` in the same semver-major bump
// confines the break to one release and lets every future field
// land as semver-minor. Builder methods (`.read()`, `.write()`, …,
// `.direct_io()`) cover every field, so callers using the builder
// API are unaffected.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct FsOpenOptions {
    /// Open for reading.
    pub read: bool,
    /// Open for writing.
    pub write: bool,
    /// Create the file if it does not exist.
    pub create: bool,
    /// Create a new file and fail if it already exists.
    pub create_new: bool,
    /// Truncate the file to zero length on open.
    pub truncate: bool,
    /// Open in append mode, so writes go to the end of the file.
    pub append: bool,
    /// Bypass the kernel page cache for this file (`O_DIRECT` on Linux).
    ///
    /// When set, the caller is responsible for issuing reads and writes
    /// at offsets aligned to the filesystem's logical block size, with
    /// userspace buffers aligned to the same boundary and lengths that
    /// are a multiple of that block size.
    ///
    /// `direct_io` is a HINT, not a guarantee. The flag is honoured only
    /// on Linux and Android, with the target architecture's own `O_DIRECT`
    /// bit, and the raw `io_uring` backend does not wire it. Other
    /// platforms - macOS (would need `F_NOCACHE` post-open via `fcntl`, not
    /// wired here), Windows (would need `FILE_FLAG_NO_BUFFERING` at
    /// `CreateFile` time, not wired here), other Unixes - silently drop the
    /// flag.
    ///
    /// Callers must therefore treat `direct_io` as best-effort:
    /// correctness must not depend on cache bypass being in effect, and
    /// any alignment requirements imposed by the kernel only apply when
    /// the flag is actually honoured (you cannot tell from this API
    /// alone whether it was). See [`AlignedBuf`] for an aligned heap
    /// buffer suitable for `O_DIRECT` reads and writes when the flag is
    /// honoured.
    pub direct_io: bool,
    /// Do not follow a symbolic link at the path's last component. On Unix
    /// the open fails (`O_NOFOLLOW`); on Windows the link itself is opened
    /// (`FILE_FLAG_OPEN_REPARSE_POINT`), which is not a regular file. A
    /// backend without symbolic links has nothing to follow.
    pub no_follow: bool,
    /// Do not wait in the open itself: a named pipe at the path with no
    /// reader fails the open on Unix rather than block it (`O_NONBLOCK`,
    /// cleared once the file is open, so its reads and writes block as
    /// usual). A backend without named pipes has nothing to wait for.
    pub no_wait: bool,
    /// What the file is written for, so a counting backend such as
    /// [`CountingFs`] charges its writes to that origin. Advisory: it never
    /// changes what the open or the file does.
    pub write_origin: Option<WriteOrigin>,
}

impl Default for FsOpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl FsOpenOptions {
    /// Creates a new set of options with everything disabled.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            read: false,
            write: false,
            create: false,
            create_new: false,
            truncate: false,
            append: false,
            direct_io: false,
            no_follow: false,
            no_wait: false,
            write_origin: None,
        }
    }

    /// Sets the `read` flag.
    #[must_use]
    pub const fn read(mut self, read: bool) -> Self {
        self.read = read;
        self
    }

    /// Sets the `write` flag.
    #[must_use]
    pub const fn write(mut self, write: bool) -> Self {
        self.write = write;
        self
    }

    /// Sets the `create` flag.
    #[must_use]
    pub const fn create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    /// Sets the `create_new` flag.
    #[must_use]
    pub const fn create_new(mut self, create_new: bool) -> Self {
        self.create_new = create_new;
        self
    }

    /// Sets the `truncate` flag.
    #[must_use]
    pub const fn truncate(mut self, truncate: bool) -> Self {
        self.truncate = truncate;
        self
    }

    /// Sets the `append` flag.
    #[must_use]
    pub const fn append(mut self, append: bool) -> Self {
        self.append = append;
        self
    }

    /// Sets the `direct_io` flag.
    #[must_use]
    pub const fn direct_io(mut self, direct_io: bool) -> Self {
        self.direct_io = direct_io;
        self
    }

    /// Sets the `no_follow` flag.
    #[must_use]
    pub const fn no_follow(mut self, no_follow: bool) -> Self {
        self.no_follow = no_follow;
        self
    }

    /// Sets the `no_wait` flag.
    #[must_use]
    pub const fn no_wait(mut self, no_wait: bool) -> Self {
        self.no_wait = no_wait;
        self
    }

    /// Sets what the file is written for (see [`Self::write_origin`]).
    #[must_use]
    pub const fn write_origin(mut self, origin: WriteOrigin) -> Self {
        self.write_origin = Some(origin);
        self
    }
}

/// Metadata about a file or directory.
#[derive(Clone, Debug)]
pub struct FsMetadata {
    /// Size in bytes. For directories the value is platform-dependent.
    pub len: u64,
    /// Whether this entry is a directory.
    pub is_dir: bool,
    /// Whether this entry is a regular file.
    pub is_file: bool,
}

/// Static capability profile of a filesystem backend.
///
/// Different filesystems offer different guarantees - per-block integrity
/// checks, copy-on-write semantics, O(1) reflink clones, native snapshots.
/// The storage engine queries [`Fs::capabilities`] to make FS-aware decisions
/// (skip redundant checksums where the FS already verifies, disable `CoW` on
/// write-once SST files, prefer reflink over hard-link for checkpoints).
///
/// The [`Default`] is conservative: every field `false`, i.e. "assume the
/// backend offers no special guarantees". A backend opts into an optimization
/// only by reporting the corresponding capability `true`, so an unknown or
/// third-party backend is always treated safely.
//
// no-std: pure data type - `Copy` struct of `bool`s, no allocator needed.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a capability profile is a flat set of independent yes/no FS guarantees; \
              each flag is queried on its own, so distinct bools read clearer than \
              bitflags or a state machine (same rationale as FsOpenOptions)"
)]
pub struct FsCapabilities {
    /// The filesystem detects single-byte corruption on read and returns an
    /// I/O error (EIO) rather than silently handing back wrong bytes. True for
    /// ZFS, Btrfs, `ReFS`, and S3-backed backends (service-side validation).
    ///
    /// When set, the engine may skip computing its own file checksum on the
    /// read path and rely on the FS surfacing corruption.
    pub per_block_integrity_on_read: bool,

    /// The filesystem has a background scrub mechanism (`zfs scrub`,
    /// `btrfs scrub`) that detects and repairs latent corruption out-of-band.
    pub background_scrub: bool,

    /// The filesystem is inherently copy-on-write (Btrfs, ZFS, APFS). Implies
    /// atomic full-file rewrite, but a fragmentation penalty on the
    /// append-then-read SST access pattern - the engine can disable per-file
    /// `CoW` on write-once SSTs to recover throughput.
    pub copy_on_write: bool,

    /// The filesystem supports an O(1) reflink data clone (`FICLONE` on Linux,
    /// `clonefile(2)` on macOS/APFS, block cloning on `ReFS`). A reflinked file
    /// shares blocks copy-on-write yet has an independent inode.
    pub reflink: bool,

    /// The filesystem supports instant native snapshots (Btrfs subvolume
    /// snapshot, ZFS snapshot, APFS snapshot).
    pub native_snapshot: bool,

    /// The filesystem can deallocate a byte range *inside* a file, freeing its
    /// physical blocks while leaving the logical length unchanged (a hole that
    /// reads back as zeros): `fallocate(FALLOC_FL_PUNCH_HOLE)` on Linux,
    /// `fcntl(F_PUNCHHOLE)` on macOS/APFS. True for ext4 / xfs / btrfs / zfs /
    /// tmpfs / apfs; false for network mounts and any backend that cannot
    /// reclaim mid-file extents.
    ///
    /// Enables the opt-in tight-space incremental-reclaim compaction mode, which
    /// frees consumed input extents in place as the merged output grows. When
    /// false the mode is unavailable and the engine falls back to whole-output
    /// compaction.
    pub punch_hole: bool,

    /// Syncing a directory does nothing on this backend (Windows has no
    /// directory fsync; an entry is as durable as the platform makes it
    /// without one). Work whose only gain is a directory sync it saves, such
    /// as the table file pool, is then skipped: it would cost and save
    /// nothing.
    pub directory_sync_noop: bool,

    /// Syncs of separate files issued at the same time take longer here than
    /// the same syncs one after another (NTFS: each file's flush writes the
    /// volume's log, and two at once wait out each other). The engine then
    /// syncs a flush's files and its manifest edit one after another instead
    /// of side by side.
    pub serial_syncs: bool,
}

/// A directory entry returned by [`Fs::read_dir`].
#[derive(Clone, Debug)]
pub struct FsDirEntry {
    /// Full path to the entry.
    pub path: PathBuf,
    /// File name component (without parent path).
    // String (not OsString) - lsm-tree uses numeric file names for tables/blobs.
    // StdFs::read_dir returns InvalidData for non-UTF-8 names (not lossy) since
    // any such name indicates filesystem corruption for this crate's usage.
    pub file_name: String,
    /// Whether this entry is a directory.
    pub is_dir: bool,
}

/// Access-pattern hint passed to [`FsFile::hint`].
///
/// Backends translate it to the platform's nearest equivalent
/// (`posix_fadvise` on Linux, no-op on macOS / Windows for now). The
/// hint is advisory - backends are free to ignore it - and only
/// influences kernel readahead / page-cache eviction heuristics, not
/// correctness.
///
/// Used at SST/blob open sites to tell the OS what we're about to do
/// with the file (sequential scan, random point read, write-once-and-
/// evict, …). Picking the right hint cuts page-cache double-buffering
/// on cold-path compaction reads and prevents readahead waste on
/// point-read SST files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileHint {
    /// No hint - leave the kernel's default caching / readahead policy in
    /// place. Use when the access pattern is unknown or genuinely mixed.
    #[default]
    Default,

    /// File will be read mostly forward, in order
    /// (`POSIX_FADV_SEQUENTIAL`). Tells the kernel to ramp up readahead
    /// and evict already-read pages aggressively. Use for compaction
    /// input files and full-range scans.
    Sequential,

    /// File will be read at scattered offsets with no useful prefetch
    /// pattern (`POSIX_FADV_RANDOM`). Tells the kernel to disable
    /// readahead so it doesn't waste bandwidth speculatively loading
    /// pages we won't touch. Use for SST files opened for point-read
    /// service.
    Random,

    /// File is being written and we won't need it cached afterwards -
    /// drop pages from the page cache when the write completes
    /// (`POSIX_FADV_DONTNEED`). Use only for a file no read will follow,
    /// such as an export: a table holds live data, and dropping its pages
    /// sends its reads to the device.
    WriteOnce,
}

/// How long the data written through a file is expected to live before it is
/// overwritten or deleted.
///
/// Passed to [`FsFile::set_write_lifetime`] so a device that groups data by
/// lifetime (`NVMe` streams or flexible data placement) keeps data that dies
/// together in the same erase units. Advisory: it changes where a device
/// places data, never what a read returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WriteLifetime {
    /// Expected to be overwritten soon.
    Short,
    /// Between short and long.
    Medium,
    /// Expected to outlive most other data.
    Long,
    /// Expected to be kept for the life of the store.
    Extreme,
}

/// Durability level for a sync (fsync) operation.
///
/// The distinction is only observable on macOS, where Rust's
/// [`std::fs::File::sync_all`] / [`sync_data`](std::fs::File::sync_data)
/// both issue `fcntl(F_FULLFSYNC)` - a full hardware barrier that flushes
/// the drive's write cache to the platters (~4 ms on a modern SSD). On
/// every other platform `sync_all` is already a plain `fsync` and both
/// variants behave identically.
///
/// [`Self::Normal`] is the default: it matches the durability that
/// `RocksDB` and `SQLite` give out of the box (plain `fsync`, which on macOS
/// reaches the drive cache but not necessarily the platters). [`Self::Full`]
/// opts into `F_FULLFSYNC` on macOS for callers that need power-loss
/// durability at the cost of a much slower flush.
//
// no-std: pure data type - `Copy` enum, no allocator needed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncMode {
    /// Plain `fsync` on every platform. On macOS this does NOT issue
    /// `F_FULLFSYNC`, so it is dramatically faster but only guarantees the
    /// data reached the drive's write cache (same as `RocksDB` / `SQLite`
    /// defaults). The default.
    #[default]
    Normal,

    /// Full durability. On macOS this issues `fcntl(F_FULLFSYNC)` so the
    /// data survives power loss; elsewhere it is identical to
    /// [`Self::Normal`]. Slower - opt in only when the workload needs
    /// power-loss durability without an external journal.
    Full,

    /// Ordered durability. On macOS this issues `fcntl(F_BARRIERFSYNC)`
    /// (about 0.7 ms against `F_FULLFSYNC`'s 5.7 ms): the writes synced on a
    /// device reach its medium in the order they were synced, and all of them
    /// are durable once a later [`Fs::sync_device`] of that device returns
    /// `Ok`. The last sync of a transition on one device before a step on
    /// another is issued as [`Self::Full`], so a step never outlives one on
    /// another device it depends on. Elsewhere it is identical to
    /// [`Self::Normal`], where `fsync` already reaches the medium.
    Barrier,
}

/// One sync of a batch [`Fs::sync_many`] makes.
// no-std: pure data type - borrowed paths, no allocator needed.
#[derive(Clone, Copy)]
pub enum SyncTarget<'a> {
    /// The data and size of the file at `path`, opened for writing as
    /// `origin`'s, synced as [`FsFile::sync_data_with`] syncs them.
    FileData {
        /// The file.
        path: &'a Path,
        /// What the file is written for, as its open names it.
        origin: WriteOrigin,
        /// The durability the sync reaches.
        mode: SyncMode,
    },
    /// The data and size of the file at `path`, synced through `file`, a
    /// handle open since the file was written: it reports every writeback
    /// error of the file, which a handle opened later reports only while the
    /// kernel keeps the file's inode in memory.
    OpenFile {
        /// The handle the file was written through.
        file: &'a dyn FsFile,
        /// The file's path, which names its folder and device.
        path: &'a Path,
        /// What the file is written for.
        origin: WriteOrigin,
        /// The durability the sync reaches.
        mode: SyncMode,
    },
    /// The entries of the folder at `path`, synced as
    /// [`Fs::sync_directory_with`] syncs them.
    Folder {
        /// The folder.
        path: &'a Path,
        /// The durability the sync reaches.
        mode: SyncMode,
    },
}

impl core::fmt::Debug for SyncTarget<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::FileData { path, origin, mode } => f
                .debug_struct("FileData")
                .field("path", path)
                .field("origin", origin)
                .field("mode", mode)
                .finish(),
            Self::OpenFile {
                path, origin, mode, ..
            } => f
                .debug_struct("OpenFile")
                .field("path", path)
                .field("origin", origin)
                .field("mode", mode)
                .finish_non_exhaustive(),
            Self::Folder { path, mode } => f
                .debug_struct("Folder")
                .field("path", path)
                .field("mode", mode)
                .finish(),
        }
    }
}

impl<'a> SyncTarget<'a> {
    /// The path of the file or folder this target syncs.
    #[must_use]
    pub const fn path(&self) -> &'a Path {
        match *self {
            Self::FileData { path, .. }
            | Self::OpenFile { path, .. }
            | Self::Folder { path, .. } => path,
        }
    }

    /// What the file this target syncs is written for; `None` for a folder.
    #[must_use]
    pub const fn origin(&self) -> Option<WriteOrigin> {
        match *self {
            Self::FileData { origin, .. } | Self::OpenFile { origin, .. } => Some(origin),
            Self::Folder { .. } => None,
        }
    }

    /// Syncs this target alone through `fs`.
    ///
    /// # Errors
    ///
    /// The error the open or the sync returned.
    pub fn sync_alone<F: Fs + ?Sized>(&self, fs: &F) -> io::Result<()> {
        self.sync_noting(fs).map_err(|(error, _)| error)
    }

    /// [`Self::sync_alone`], failing as a batch whose target at `at` is this
    /// one fails (see [`SyncFailure`]): spent when its sync ran, not when its
    /// open failed.
    pub(crate) fn sync_at<F: Fs + ?Sized>(&self, fs: &F, at: usize) -> Result<(), SyncFailure> {
        self.sync_noting(fs).map_err(|(error, ran)| SyncFailure {
            error,
            spent: if ran { alloc::vec![at] } else { Vec::new() },
        })
    }

    /// [`Self::sync_alone`], with whether a failure came from the sync
    /// itself (`true`) rather than from the open before it.
    fn sync_noting<F: Fs + ?Sized>(&self, fs: &F) -> Result<(), (io::Error, bool)> {
        self.sync_unless(fs, || false).map(|_| ())
    }

    /// [`Self::sync_noting`], leaving the target unsynced (`Ok(false)`) when
    /// `stopped` says so once its file is open: an open can block, and a batch
    /// that recorded a failure meanwhile leaves the file unsynced.
    fn sync_unless<F: Fs + ?Sized>(
        &self,
        fs: &F,
        stopped: impl Fn() -> bool,
    ) -> Result<bool, (io::Error, bool)> {
        match *self {
            Self::FileData { path, origin, mode } => {
                let file = fs
                    .open(path, &FsOpenOptions::new().write(true).write_origin(origin))
                    .map_err(|e| (e, false))?;
                if stopped() {
                    return Ok(false);
                }
                file.sync_data_with(mode).map_err(|e| (e, true))?;
            }
            Self::OpenFile { file, mode, .. } => {
                file.sync_data_with(mode).map_err(|e| (e, true))?;
            }
            Self::Folder { path, mode } => {
                fs.sync_directory_with(path, mode).map_err(|e| (e, true))?;
            }
        }
        Ok(true)
    }
}

/// A batch of [`Fs::sync_many`] that did not sync every target.
///
/// A sync that fails consumes the writeback error it reports: Linux reports
/// a file's error once, so a later sync of it through a new handle may
/// succeed with the data never on disk. The targets such a sync ran on are
/// named here; a caller must not take a later sync of them for proof. A
/// target whose open failed, or that the batch did not reach, was not
/// synced and may be synced again.
#[derive(Debug)]
pub struct SyncFailure {
    /// The first error of the batch.
    pub error: io::Error,
    /// The indices, into the batch's targets, of every target a sync ran on
    /// and did not report synced: it failed, or its outcome was lost.
    pub spent: Vec<usize>,
}

impl SyncFailure {
    /// A failure of no target's sync: an open or a setup failed.
    #[must_use]
    pub const fn unspent(error: io::Error) -> Self {
        Self {
            error,
            spent: Vec::new(),
        }
    }
}

impl From<SyncFailure> for io::Error {
    fn from(failure: SyncFailure) -> Self {
        failure.error
    }
}

impl From<SyncFailure> for crate::Error {
    fn from(failure: SyncFailure) -> Self {
        Self::Io(failure.error)
    }
}

/// A target of a batch with its index in it.
type Indexed<'t, 'p> = (usize, &'t SyncTarget<'p>);

/// A file a writer kept open for the install that syncs it, by the id of
/// what it holds.
pub(crate) type Kept<Id> = (Id, alloc::boxed::Box<dyn FsFile>);

/// The most files one writer keeps open for the install that syncs them.
///
/// A kept handle only spares the install an open: a file past the limit
/// closes as a deferred flush's does, and the install syncs it through a
/// handle of its own, which still sees its writeback errors (see
/// `Tree::flush_to_tables`). Without the limit a flush cut into thousands of
/// files would hold a descriptor for each until its install, and fail at the
/// process's limit on every retry.
pub(crate) const KEEP_OPEN_LIMIT: usize = 16;

/// Keeps `file`, which holds `id`, in `kept` for the install that syncs it,
/// unless `kept` already holds [`KEEP_OPEN_LIMIT`] files: `file` is handed
/// back then, for the caller to close, synced first where nothing else holds
/// its inode in memory.
#[must_use = "a file not kept is handed back to be synced or closed"]
pub(crate) fn keep_open<Id>(
    kept: &mut alloc::vec::Vec<Kept<Id>>,
    id: Id,
    file: alloc::boxed::Box<dyn FsFile>,
) -> Option<alloc::boxed::Box<dyn FsFile>> {
    if kept.len() < KEEP_OPEN_LIMIT {
        kept.push((id, file));
        return None;
    }
    Some(file)
}

/// [`Fs::sync_many`] by one call per target: the files side by side on
/// threads of their own (one after another without `std`), then the folders.
///
/// # Errors
///
/// The first error a target's sync returned, once every file sync under way
/// has ended: no file claimed after it is synced, and no folder.
pub(crate) fn sync_each_target<F: Fs + ?Sized>(
    fs: &F,
    targets: &[SyncTarget<'_>],
) -> Result<(), SyncFailure> {
    let (files, folders): (Vec<Indexed<'_, '_>>, Vec<Indexed<'_, '_>>) = targets
        .iter()
        .enumerate()
        .partition(|(_, target)| !matches!(target, SyncTarget::Folder { .. }));
    sync_side_by_side(fs, &files)?;
    for (at, folder) in folders {
        folder.sync_at(fs, at)?;
    }
    Ok(())
}

#[cfg(all(test, feature = "std"))]
std::thread_local! {
    /// The flag a batch [`sync_side_by_side`] runs from this thread sets once
    /// it recorded a failure and set its stop flag: what a test waits on to
    /// order a sync after it. Per calling thread, so a batch another test
    /// runs at the same time does not set it.
    pub(crate) static FAILURE_RECORDED: core::cell::RefCell<
        Option<alloc::sync::Arc<core::sync::atomic::AtomicBool>>,
    > = const { core::cell::RefCell::new(None) };
}

/// Syncs `files`, each with its index in the batch, on threads of their own,
/// at most a few at once.
#[cfg(feature = "std")]
fn sync_side_by_side<F: Fs + ?Sized>(
    fs: &F,
    files: &[(usize, &SyncTarget<'_>)],
) -> Result<(), SyncFailure> {
    /// Syncs in flight at once: enough for a journal commit to fold a
    /// barrier's worth of them, few enough to stay a handful of threads.
    const IN_FLIGHT: usize = 16;

    if let [(at, file)] = files {
        return file.sync_at(fs, *at);
    }
    let next = core::sync::atomic::AtomicUsize::new(0);
    let failed: parking_lot::Mutex<Option<SyncFailure>> = parking_lot::Mutex::new(None);
    // Set once a failure is recorded: a worker that sees it syncs nothing
    // more. A sync whose check passed just before may still enter after the
    // record; nothing short of serializing the syncs closes that window, and
    // its outcome is reported as any other.
    let stop = core::sync::atomic::AtomicBool::new(false);
    #[cfg(test)]
    let recorded = FAILURE_RECORDED.with_borrow(Clone::clone);
    let work = || {
        while let Some((at, file)) =
            files.get(next.fetch_add(1, core::sync::atomic::Ordering::Relaxed))
        {
            // Checked once the file is claimed, and again once it is open,
            // right before its sync: a file claimed and not synced is left
            // unspent, for the next batch.
            let stopped = || stop.load(core::sync::atomic::Ordering::Acquire);
            if stopped() {
                return;
            }
            match file.sync_unless(fs, stopped) {
                Ok(true) => {}
                Ok(false) => return,
                Err((error, ran)) => {
                    let mut failed = failed.lock();
                    let failure = failed.get_or_insert_with(|| SyncFailure::unspent(error));
                    if ran {
                        failure.spent.push(*at);
                    }
                    stop.store(true, core::sync::atomic::Ordering::Release);
                    #[cfg(test)]
                    if let Some(recorded) = &recorded {
                        recorded.store(true, core::sync::atomic::Ordering::SeqCst);
                    }
                    drop(failed);
                    return;
                }
            }
        }
    };
    let work = &work;
    std::thread::scope(|scope| {
        // The calling thread is one of the syncers: a thread that cannot be
        // started leaves the files to the ones that run, down to this one.
        for _ in 1..files.len().min(IN_FLIGHT) {
            if std::thread::Builder::new()
                .spawn_scoped(scope, work)
                .is_err()
            {
                break;
            }
        }
        work();
    });
    failed.into_inner().map_or(Ok(()), Err)
}

/// Syncs `files` one after another: no threads without `std`.
#[cfg(not(feature = "std"))]
fn sync_side_by_side<F: Fs + ?Sized>(
    fs: &F,
    files: &[(usize, &SyncTarget<'_>)],
) -> Result<(), SyncFailure> {
    for (at, file) in files {
        file.sync_at(fs, *at)?;
    }
    Ok(())
}

/// Filesystem operations on an open file handle.
///
/// Extends [`Read`] + [`Write`] + [`Seek`] with persistence and
/// metadata operations needed by the storage engine.
pub trait FsFile: Read + Write + Seek + Send + Sync {
    /// Flushes all OS-internal buffers and metadata to durable storage.
    ///
    /// Equivalent to [`sync_all_with`](Self::sync_all_with) with
    /// [`SyncMode::Full`] - the strongest durability the platform offers
    /// (`F_FULLFSYNC` on macOS).
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the sync operation fails.
    fn sync_all(&self) -> io::Result<()>;

    /// Flushes file data, and the metadata a later read of that data needs
    /// (the file size), to durable storage; other metadata (timestamps) need
    /// not be. This is POSIX `fdatasync` (IEEE Std 1003.1, "synchronized I/O
    /// data integrity completion"), and the engine relies on it: an appended
    /// log is synced this way, and a size left behind would lose the append.
    ///
    /// Equivalent to [`sync_data_with`](Self::sync_data_with) with
    /// [`SyncMode::Full`].
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the sync operation fails.
    fn sync_data(&self) -> io::Result<()>;

    /// Flushes all buffers and metadata at the requested durability
    /// [`SyncMode`].
    ///
    /// The default implementation ignores `mode` and delegates to
    /// [`sync_all`](Self::sync_all) (full durability); backends where the
    /// mode is observable (the std `File` backend on macOS) override this.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the sync operation fails.
    fn sync_all_with(&self, mode: SyncMode) -> io::Result<()> {
        let _ = mode;
        self.sync_all()
    }

    /// Flushes file data, and the file size, at the requested durability
    /// [`SyncMode`], with the same contract as [`sync_data`](Self::sync_data).
    ///
    /// The default implementation ignores `mode` and delegates to
    /// [`sync_data`](Self::sync_data).
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the sync operation fails.
    fn sync_data_with(&self, mode: SyncMode) -> io::Result<()> {
        let _ = mode;
        self.sync_data()
    }

    /// Returns metadata for this open file handle.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if metadata cannot be retrieved.
    fn metadata(&self) -> io::Result<FsMetadata>;

    /// Returns the number of directory entries (hard links) referring to this
    /// file's underlying object.
    ///
    /// In-place mutation paths consult this before writing through a path:
    /// a count above 1 means another name (typically a checkpoint) shares the
    /// same bytes, and writing in place would silently rewrite that snapshot
    /// too.
    ///
    /// Backends with no hard-link concept ([`MemFs`], whose
    /// [`Fs::hard_link`] copies) override this to return 1. The Unix file
    /// backends report the real count from the inode's link field (`StdFs` via
    /// `nlink`, the raw `io_uring` backend via `statx` `stx_nlink`). Backends that
    /// CAN share inodes but cannot determine the count keep the default error, so
    /// in-place mutation paths fail closed (treat the file as shared) instead
    /// of overwriting a snapshot through an unrecognized link.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the link count cannot be retrieved; the
    /// default returns [`ErrorKind::Unsupported`](crate::io::ErrorKind).
    fn hard_link_count(&self) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "hard-link count unavailable",
        ))
    }

    /// Truncates or extends the file to the specified length.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the length change fails.
    fn set_len(&self, size: u64) -> io::Result<()>;

    /// Reads bytes from the file at the given offset without changing the
    /// file cursor position.
    ///
    /// Equivalent to `pread(2)` on Unix. Multiple threads can call this
    /// concurrently on the same file handle without synchronization.
    ///
    /// Implementations must provide *fill-or-EOF* semantics: on success,
    /// this method either fills `buf` completely and returns
    /// `Ok(buf.len())`, or returns `Ok(n)` with `n < buf.len()` only if
    /// the read has reached EOF. Callers may rely on a short read
    /// indicating EOF and therefore do not need a retry loop.
    ///
    /// Implementations are responsible for handling OS-level short reads
    /// and interrupts internally (for example, by retrying on `EINTR`)
    /// so that the above guarantee holds unless an error is returned.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the read fails.
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;

    /// Reads several disjoint `(offset, buf)` regions in one batched operation,
    /// filling each `buf` completely (the regions are block reads of known size,
    /// so a short read is treated as an error, not EOF).
    ///
    /// The default implementation reads the regions serially via
    /// [`read_at`](Self::read_at). Backends with batched / asynchronous I/O
    /// override this to submit every read at once and wait for all completions,
    /// so a multi-block read (a `multi_get` over cold SST blocks) overlaps in
    /// flight and costs one submission instead of one blocking read per block.
    ///
    /// # Errors
    ///
    /// Returns the first failing region's I/O error (a partial read of any region
    /// is reported as [`io::ErrorKind::UnexpectedEof`]). On error the contents of
    /// every `buf` are unspecified.
    fn read_many(&self, regions: &mut [(u64, &mut [u8])]) -> io::Result<()> {
        for (offset, buf) in regions.iter_mut() {
            let n = self.read_at(buf, *offset)?;
            if n != buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "read_many: short read on a fixed-size block region",
                ));
            }
        }
        Ok(())
    }

    /// [`read_at`](Self::read_at) into a buffer that may be uninitialized,
    /// recording what it filled in `buf`.
    ///
    /// The default zeroes `buf` first, because `read_at` is free to read the
    /// slice it gets. A backend whose read only writes overrides this with
    /// [`ReadBuf::fill_with`] and spares that.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the read fails.
    fn read_at_buf(&self, buf: &mut ReadBuf<'_>, offset: u64) -> io::Result<()> {
        let filled = self.read_at(buf.init_mut(), offset)?;
        buf.set_filled(filled)
    }

    /// [`read_many`](Self::read_many) into buffers that may be uninitialized;
    /// see [`read_at_buf`](Self::read_at_buf).
    ///
    /// # Errors
    ///
    /// As [`read_many`](Self::read_many).
    fn read_many_buf(&self, regions: &mut [(u64, ReadBuf<'_>)]) -> io::Result<()> {
        let mut bytes: alloc::vec::Vec<(u64, &mut [u8])> = regions
            .iter_mut()
            .map(|(offset, buf)| (*offset, buf.init_mut()))
            .collect();
        self.read_many(&mut bytes)?;
        drop(bytes);
        for (_, buf) in regions {
            buf.set_filled(buf.capacity())?;
        }
        Ok(())
    }

    /// The raw OS file descriptor backing this handle, or `None`.
    ///
    /// `None` for backends with no descriptor (in-memory) or where it is not
    /// meaningful. [`Fs::read_blocks_batched`] uses it to submit reads across
    /// several files to one shared `io_uring` ring, and [`Fs::sync_many`] to
    /// sync handles kept open since their writes through one; a handle
    /// returning `None` is read and synced through its own calls instead.
    ///
    /// A single read may go through the descriptor as well, for the bytes the
    /// page cache holds, and then [`read_at`](Self::read_at) is not called for
    /// them. A backend whose reads do more than return the file's bytes (a
    /// check, a count, a transformation) returns `None`.
    fn backing_fd(&self) -> Option<i32> {
        None
    }

    /// Acquires an exclusive (write) lock on this file.
    ///
    /// Blocks until the lock is acquired.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if locking fails or is unsupported.
    fn lock_exclusive(&self) -> io::Result<()>;

    /// Tries to acquire an exclusive (write) lock on this file WITHOUT blocking.
    ///
    /// Returns `Ok(true)` if the lock was acquired, `Ok(false)` if another holder
    /// (typically another process) currently owns it. Used for the cross-process
    /// directory lock acquired at [`Config::open`](crate::Config::open) /
    /// [`Config::repair`](crate::Config::repair): a second opener must fail fast
    /// (`Ok(false)` → `Error::Locked`), not hang on a blocking acquire.
    ///
    /// The default implementation **fails closed**: it returns an
    /// [`io::ErrorKind::Unsupported`] error so a backend that has not opted in
    /// cannot silently bypass the cross-process directory lock. A disk-backed
    /// backend that forgot to override this would otherwise let two processes
    /// race on the same tree's manifest. Real on-disk backends override this
    /// with a non-blocking OS lock (`flock` `LOCK_NB` / `LockFileEx`
    /// `LOCKFILE_FAIL_IMMEDIATELY`); intentionally single-process backends
    /// (e.g. in-memory) override it to return `Ok(true)` (exclusivity is
    /// vacuous when there is only one process).
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::Unsupported`] from the default (un-opted-in) impl, or an
    /// I/O error if a real lock operation fails (a held lock is reported as
    /// `Ok(false)`, not an error).
    fn try_lock_exclusive(&self) -> io::Result<bool> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "FsFile::try_lock_exclusive is not implemented for this backend; \
             override it (real lock, or Ok(true) for single-process backends) \
             or disable the directory lock via Config::with_directory_lock(false)",
        ))
    }

    /// Advise the kernel about the expected access pattern for this file.
    ///
    /// Implementations translate the [`FileHint`] to the platform's
    /// closest primitive (`posix_fadvise` on Linux, no-op on macOS /
    /// Windows / in-memory backends for now). The default trait impl
    /// is a no-op so backends that have nothing useful to do here
    /// don't need to override it.
    ///
    /// The hint is advisory - backends may ignore it - and only
    /// influences kernel readahead / page-cache eviction heuristics, not
    /// correctness.
    ///
    /// # Errors
    ///
    /// Returns an I/O error only if the underlying syscall fails with a
    /// non-`EINVAL` error. A backend that doesn't support the requested
    /// hint should treat the call as a no-op and return `Ok(())` rather
    /// than fail - the hint is a performance lever, not a correctness
    /// requirement.
    fn hint(&self, _hint: FileHint) -> io::Result<()> {
        Ok(())
    }

    /// Asks for the `len` bytes at `offset` to be read into the page cache
    /// in the background, so a read of them that follows does not wait on
    /// the device. Nothing is waited for and nothing is returned to read.
    ///
    /// Advisory like [`Self::hint`]: the default is a no-op; the std backend
    /// issues `posix_fadvise(POSIX_FADV_WILLNEED)` on Linux.
    ///
    /// # Errors
    ///
    /// Returns the error of the system call.
    fn prefetch(&self, offset: u64, len: u64) -> io::Result<()> {
        let _ = (offset, len);
        Ok(())
    }

    /// Starts writing back the `len` bytes written at `offset` without
    /// waiting for them: a later sync then has little left to write, and a
    /// large file does not hold the device for one long flush at its end.
    ///
    /// It makes nothing durable; only a sync does. The default is a no-op;
    /// the std backend issues `sync_file_range(SYNC_FILE_RANGE_WRITE)` on
    /// Linux.
    ///
    /// # Errors
    ///
    /// Returns the error of the system call.
    fn start_writeback(&self, offset: u64, len: u64) -> io::Result<()> {
        let _ = (offset, len);
        Ok(())
    }

    /// Reserves the device's blocks for the `len` bytes at `offset`, ahead of
    /// writing them, without changing the file's size: a file written back a
    /// range at a time while other files are written beside it is otherwise
    /// placed a range at a time, between theirs, and a read across two of its
    /// ranges seeks on rotating storage.
    ///
    /// The default is a no-op; the std backend issues
    /// `fallocate(FALLOC_FL_KEEP_SIZE)` on Linux, and skips a reservation
    /// that would leave less free space than it takes: on a nearly full
    /// device the blocks a file has not filled yet would be taken from the
    /// files written beside it, which then run out of space.
    ///
    /// # Errors
    ///
    /// Returns the error of the system call. A reservation is advisory, so
    /// a caller treats a refusal as "no reservation", never as a failed write.
    fn reserve(&self, offset: u64, len: u64) -> io::Result<()> {
        let _ = (offset, len);
        Ok(())
    }

    /// Gives back blocks [`Self::reserve`] took past the file's end, the
    /// `len` bytes at `offset`, without changing its size.
    ///
    /// The default is a no-op; the std backend issues
    /// `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)` on Linux.
    ///
    /// # Errors
    ///
    /// Returns the error of the system call.
    fn release_reserved(&self, offset: u64, len: u64) -> io::Result<()> {
        let _ = (offset, len);
        Ok(())
    }

    /// Tells the device how long the data written through this handle is
    /// expected to live (see [`WriteLifetime`]).
    ///
    /// The default is a no-op; the std backend issues
    /// `fcntl(F_SET_RW_HINT)` on Linux.
    ///
    /// # Errors
    ///
    /// Returns the error of the system call. The hint is advisory, so a
    /// caller treats a refusal as "no hint", never as a failed write.
    fn set_write_lifetime(&self, lifetime: WriteLifetime) -> io::Result<()> {
        let _ = lifetime;
        Ok(())
    }
}

/// How a file's writer asks for writeback as it writes: every `bytes` it
/// wrote (`0` for never), until a request is refused.
///
/// A file written back a range at a time is placed on the device a range at
/// a time, between the ranges of the files written beside it (a flush writes
/// a table and a blob file at once): a 64 MiB file came out in 46 to 63
/// pieces against one without writeback, and a cold 1 MiB read across two
/// of them seeked on rotating storage. So the file's blocks are reserved
/// ahead of each request, `reserve` bytes at a time (the size the file is
/// cut at), and what it did not fill is given back when it is finished
/// ([`Self::release`]), as `RocksDB` does for its outputs.
pub(crate) struct Writeback {
    /// The bytes written between two requests, `0` for no requests.
    pub(crate) bytes: u64,
    /// The bytes reserved at a time, `0` for no reservation.
    reserve: u64,
    /// The end of what is reserved, as asked (a reservation made on a
    /// worker is asked here first).
    reserved: u64,
    /// Set by a refused request made on the calling thread.
    refused: bool,
    /// Set by a refused request made on a worker: made once the writer hands
    /// its buffers to workers, so a writer that writes on its own thread
    /// allocates nothing and touches no atomic.
    #[cfg(feature = "std")]
    refused_on_worker: Option<alloc::sync::Arc<core::sync::atomic::AtomicBool>>,
}

/// Whether reserving `len` bytes leaves at least as much free as it takes,
/// of `free` bytes free: a reservation's unfilled blocks must not take the
/// space the files written beside it need. Every backend that reserves asks
/// this first.
#[cfg_attr(
    not(any(target_os = "linux", test)),
    expect(dead_code, reason = "only Linux backends reserve")
)]
pub(crate) const fn leaves_room(free: u64, len: u64) -> bool {
    match len.checked_mul(2) {
        Some(need) => free >= need,
        None => false,
    }
}

impl Writeback {
    /// Requests every `bytes` written, `0` for none, reserving nothing.
    pub(crate) const fn every(bytes: u64) -> Self {
        Self {
            bytes,
            reserve: 0,
            reserved: 0,
            refused: false,
            #[cfg(feature = "std")]
            refused_on_worker: None,
        }
    }

    /// Precedes each request by reserving the file's blocks `reserve` bytes
    /// at a time past what is reserved, `0` for none.
    pub(crate) const fn set_reserve(&mut self, reserve: u64) {
        self.reserve = reserve;
    }

    /// The range to reserve before a request for the bytes up to `end`:
    /// whole steps of [`Self::reserve`] past what is reserved, or none.
    fn reservation(&mut self, end: u64) -> Option<(u64, u64)> {
        if self.reserve == 0 || end <= self.reserved {
            return None;
        }
        let to = end.div_ceil(self.reserve).checked_mul(self.reserve)?;
        let from = core::mem::replace(&mut self.reserved, to);
        Some((from, to - from))
    }

    /// Whether anything is reserved past `end`: without it a finished file
    /// has nothing to give back, and is not handed over to [`Self::release`]
    /// (which on a writer that hands its buffers to workers waits for them).
    pub(crate) const fn reserved_past(&self, end: u64) -> bool {
        self.reserved > end
    }

    /// Gives back what was reserved past `end`, the file's length once it
    /// is finished, on `file`, which every write has reached. A refusal is
    /// logged and costs only the space until the file is removed.
    pub(crate) fn release(&self, file: &dyn FsFile, end: u64) {
        if !self.reserved_past(end) {
            return;
        }
        if let Err(error) = file.release_reserved(end, self.reserved - end) {
            log::warn!("blocks reserved past a finished file's end not given back: {error}");
        }
    }

    /// Asks the file to start writing back the `len` bytes `writer` took at
    /// `offset`, once they have reached it: on a worker when the writer
    /// hands its buffers to one, so the request, which a filesystem may
    /// serve by placing the range's blocks, is not waited for here.
    ///
    /// The request is a hint: a refusal turns the requests off from the next
    /// one on instead of failing the write, since the file's final sync
    /// still writes it and reports a failed write. On Linux
    /// `sync_file_range` without `SYNC_FILE_RANGE_WAIT_AFTER` does not
    /// consume the file's writeback error, so that sync still sees it.
    ///
    /// # Errors
    ///
    /// Returns the failure of an earlier write of `writer`.
    #[cfg(feature = "std")]
    pub(crate) fn hint(
        &mut self,
        writer: &mut crate::io::FileWriter<alloc::boxed::Box<dyn FsFile>>,
        offset: u64,
        len: u64,
    ) -> crate::Result<()> {
        use core::sync::atomic::Ordering::Relaxed;

        if self.refused {
            self.bytes = 0;
            return Ok(());
        }
        let reservation = offset
            .checked_add(len)
            .and_then(|end| self.reservation(end));
        if writer.writes_here() {
            // Made here, once what was written before it reached the file.
            let refused = writer.with_inner(|file| {
                if let Some((from, size)) = reservation {
                    reserve_blocks(&**file, from, size);
                }
                file.start_writeback(offset, len)
            })?;
            if let Err(error) = refused {
                log::warn!(
                    "writeback hint refused, the file is written back by its final sync: {error}"
                );
                self.refused = true;
            }
            return Ok(());
        }
        let refused = self
            .refused_on_worker
            .get_or_insert_with(alloc::sync::Arc::default);
        if refused.load(Relaxed) {
            self.refused = true;
            self.bytes = 0;
            return Ok(());
        }
        let refused = alloc::sync::Arc::clone(refused);
        writer.after_writes(move |file| {
            if let Some((from, size)) = reservation {
                reserve_blocks(&**file, from, size);
            }
            // A request queued before an earlier one was refused is not made.
            if refused.load(Relaxed) {
                return;
            }
            if let Err(error) = file.start_writeback(offset, len) {
                log::warn!(
                    "writeback hint refused, the file is written back by its final sync: {error}"
                );
                refused.store(true, Relaxed);
            }
        })?;
        Ok(())
    }

    /// As the `std` hint; the request is made on this thread before the
    /// call returns.
    ///
    /// # Errors
    ///
    /// Returns the failure of an earlier write of `writer`.
    #[cfg(not(feature = "std"))]
    pub(crate) fn hint(
        &mut self,
        writer: &mut crate::io::FileWriter<alloc::boxed::Box<dyn FsFile>>,
        offset: u64,
        len: u64,
    ) -> crate::Result<()> {
        if self.refused {
            self.bytes = 0;
            return Ok(());
        }
        let reservation = offset
            .checked_add(len)
            .and_then(|end| self.reservation(end));
        let refused = &mut self.refused;
        writer.after_writes(|file| {
            if let Some((from, size)) = reservation {
                reserve_blocks(&**file, from, size);
            }
            if let Err(error) = file.start_writeback(offset, len) {
                log::warn!(
                    "writeback hint refused, the file is written back by its final sync: {error}"
                );
                *refused = true;
            }
        })?;
        Ok(())
    }
}

/// Reserves `len` bytes of `file`'s blocks at `from` ([`FsFile::reserve`]).
/// Advisory: a file system that cannot, or a device too full to, leaves the
/// file placed as its writes come.
fn reserve_blocks(file: &dyn FsFile, from: u64, len: u64) {
    if let Err(error) = file.reserve(from, len) {
        log::debug!("blocks not reserved ahead of a file's writeback: {error}");
    }
}

/// One block-read request for [`Fs::read_blocks_batched`]: fill `buf` with
/// `buf.len()` bytes from `file` at `offset`.
///
/// Different requests may target different files (different SSTs, and on a
/// multi-device layout different devices), which is the point: one batched
/// submission across all of them.
pub struct BlockRead<'a> {
    /// File to read from.
    pub file: &'a dyn FsFile,
    /// Byte offset within `file`.
    pub offset: u64,
    /// Destination; filled completely on success.
    pub buf: BlockBuf<'a>,
}

impl BlockRead<'_> {
    /// Where the read resumes: `offset` plus the bytes `buf` already holds,
    /// which a partly filled destination owns. Refused past the largest file
    /// offset (`i64::MAX`), which no file reaches.
    pub(crate) fn resume_offset(&self) -> io::Result<u64> {
        self.offset
            .checked_add(self.buf.filled() as u64)
            .filter(|&at| i64::try_from(at).is_ok())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "block read offset past the largest file offset",
                )
            })
    }
}

/// The destination of one [`BlockRead`]: the bytes to fill, plus a count of how
/// much of it an implementation actually filled.
///
/// The count exists because `Fs` is a public, SAFE trait. "Fills every request
/// or fails" is a documented promise, and an implementation that reports
/// success having written nothing is wrong but not `unsafe`; a caller that
/// decoded whatever was in the buffer would be taking its results on that
/// promise. So the count is not something an implementation asserts, it is
/// something it does: it advances by writing, through [`append`](Self::append),
/// or by filling [`unfilled_mut`](Self::unfilled_mut) and saying how much with
/// [`advance`](Self::advance). The caller checks [`is_full`](Self::is_full) and
/// refuses a short request.
///
/// The memory may start uninitialized: a [`QueuedBuf`] hands its allocation
/// out unzeroed, and the block is read straight into the slice it becomes.
/// Safe code only ever sees initialized bytes: [`unfilled_mut`](Self::unfilled_mut)
/// zeroes what was never written the first time it is asked for, because
/// [`FsFile::read_at`] takes a `&mut [u8]` and a safe implementation of it is
/// entitled to read that slice. A backend whose read only writes (a `pread`,
/// a kernel ring read) skips the zeroing through
/// [`unfilled_uninit_mut`](Self::unfilled_uninit_mut) and says what it wrote
/// with [`assume_written`](Self::assume_written).
pub struct BlockBuf<'a> {
    buf: &'a mut [MaybeUninit<u8>],
    /// The bytes from the start known to be initialized, never fewer than
    /// `filled`.
    init: usize,
    filled: usize,
}

/// Where a [`BlockBuf`] over a [`QueuedBuf`]'s allocation ended: which
/// memory it was over, and how far it was initialized and filled.
pub(crate) struct BlockProgress {
    at: *const MaybeUninit<u8>,
    len: usize,
    init: usize,
    filled: usize,
}

impl<'a> BlockBuf<'a> {
    /// Wraps a buffer as an empty destination.
    #[must_use]
    pub fn new(buf: &'a mut [u8]) -> Self {
        let init = buf.len();
        // SAFETY: `MaybeUninit<u8>` has the layout of `u8`, and nothing here
        // ever writes an uninitialized byte, so the bytes stay initialized
        // for the caller who lent them.
        #[expect(unsafe_code, reason = "see safety")]
        let buf = unsafe {
            core::slice::from_raw_parts_mut(buf.as_mut_ptr().cast::<MaybeUninit<u8>>(), buf.len())
        };
        Self {
            buf,
            init,
            filled: 0,
        }
    }

    /// A destination over memory of which the first `init` bytes are
    /// initialized and the first `filled` of those filled.
    pub(crate) fn resume(buf: &'a mut [MaybeUninit<u8>], init: usize, filled: usize) -> Self {
        debug_assert!(
            filled <= init && init <= buf.len(),
            "progress past the buffer"
        );
        Self { buf, init, filled }
    }

    /// How many bytes the request wants.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.buf.len()
    }

    /// How many bytes have been written so far.
    #[must_use]
    pub fn filled(&self) -> usize {
        self.filled
    }

    /// Whether the request has been filled completely.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.filled == self.buf.len()
    }

    /// The bytes written so far: the whole block once [`is_full`](Self::is_full).
    #[must_use]
    pub fn filled_bytes(&self) -> &[u8] {
        // SAFETY: the first `filled` bytes are initialized (`filled <= init`
        // is the type's invariant), and `MaybeUninit<u8>` has the layout of
        // `u8`.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            core::slice::from_raw_parts(self.buf.as_ptr().cast::<u8>(), self.filled)
        }
    }

    /// Copies `bytes` into the unfilled part and counts them.
    ///
    /// The safe way to fill a request. Returns the number of bytes taken, which
    /// is `bytes.len()` unless the request had less room left.
    pub fn append(&mut self, bytes: &[u8]) -> usize {
        let room = self.buf.len() - self.filled;
        let n = room.min(bytes.len());
        for (slot, byte) in self
            .buf
            .iter_mut()
            .skip(self.filled)
            .zip(bytes.iter().take(n))
        {
            slot.write(*byte);
        }
        self.filled += n;
        self.init = self.init.max(self.filled);
        n
    }

    /// The part still to be filled, initialized.
    ///
    /// For an implementation that reads into the destination rather than
    /// through a buffer of its own: read into this, then say how much arrived
    /// with [`advance`](Self::advance). Both the pointer and the length of a
    /// read must come from THIS slice; taking the length from
    /// [`capacity`](Self::capacity) instead would describe a region starting at
    /// the fill point and running to the end of the whole buffer, which is
    /// longer than what is left whenever anything has been written.
    ///
    /// Bytes never written are zeroed here the first time, so a read that
    /// looks at its buffer before writing it sees zeroes.
    pub fn unfilled_mut(&mut self) -> &mut [u8] {
        // `init` never passes the end, so the rest is always there.
        let rest = self.buf.get_mut(self.init..).unwrap_or_default();
        rest.fill(MaybeUninit::new(0));
        self.init = self.buf.len();
        let rest = self.buf.get_mut(self.filled..).unwrap_or_default();
        // SAFETY: every byte from the fill point on is initialized as of the
        // zeroing above, and `MaybeUninit<u8>` has the layout of `u8`.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            core::slice::from_raw_parts_mut(rest.as_mut_ptr().cast::<u8>(), rest.len())
        }
    }

    /// The part still to be filled, whether initialized or not, for a read
    /// that only writes it: a kernel read given its pointer writes the bytes
    /// in place, nothing zeroes them first.
    ///
    /// Not a `&mut [u8]`: a byte slice over memory never written is not one,
    /// whether or not anything reads it.
    ///
    /// # Safety
    ///
    /// The caller must not write `MaybeUninit::uninit()` into it: the bytes
    /// counted initialized must stay so, as [`advance`](Self::advance) and
    /// the memory a [`BlockBuf::new`] was lent rely on them.
    #[must_use]
    pub unsafe fn unfilled_uninit_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        // `filled` never passes the end, so the rest is always there.
        self.buf.get_mut(self.filled..).unwrap_or_default()
    }

    /// Counts `n` more bytes as filled, written through
    /// [`unfilled_uninit_mut`](Self::unfilled_uninit_mut). Clamped at the
    /// capacity.
    ///
    /// # Safety
    ///
    /// The `n` bytes after those filled so far must have been written.
    pub unsafe fn assume_written(&mut self, n: usize) {
        let remaining = self.buf.len() - self.filled;
        self.filled += n.min(remaining);
        self.init = self.init.max(self.filled);
    }

    /// Counts `n` more bytes as filled, written through
    /// [`unfilled_mut`](Self::unfilled_mut).
    ///
    /// Over-counting cannot break memory safety here: the count stops at the
    /// bytes known initialized. It makes the request look complete when it is
    /// not, and the block decoded from it then fails its checksum. Clamped at
    /// the capacity so the fill point stays inside the buffer.
    pub fn advance(&mut self, n: usize) {
        // Clamp BEFORE adding: `filled + n` computed first would panic in
        // debug builds and wrap `filled` backwards in release builds for an
        // oversized `n`.
        let remaining = self.init - self.filled;
        self.filled += n.min(remaining);
    }

    /// Fills the unfilled part through `read`, given it as a [`ReadBuf`], and
    /// counts what `read` filled there: one [`FsFile::read_at_buf`] reads it
    /// without zeroing where the file only writes.
    ///
    /// # Errors
    ///
    /// The error of `read`.
    pub(crate) fn fill_unfilled(
        &mut self,
        read: impl FnOnce(&mut ReadBuf<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        let filled = self.filled;
        let init = self.init - filled;
        #[expect(
            clippy::indexing_slicing,
            reason = "filled <= buf.len() is the type's invariant"
        )]
        let mut target = ReadBuf::partly_init(&mut self.buf[filled..], init);
        let result = read(&mut target);
        let (got, now_init) = (target.filled(), target.initialized());
        self.init = self.init.max(filled + now_init);
        // SAFETY: `ReadBuf` counts filled only bytes it holds initialized,
        // which the line above counts here.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            self.assume_written(got);
        }
        result
    }

    /// Where this destination ended, for the [`QueuedBuf`] it was lent from.
    pub(crate) fn progress(&self) -> BlockProgress {
        BlockProgress {
            at: self.buf.as_ptr(),
            len: self.buf.len(),
            init: self.init,
            filled: self.filled,
        }
    }
}

/// One read handed to a [`ReadQueue`]: `buf.capacity()` bytes of `file` from
/// `offset`.
///
/// The queue owns the buffer from [`submit`](ReadQueue::submit) until it hands
/// the read back in a [`ReadDone`], so a read still in flight can never have
/// its destination freed under it.
pub struct QueuedRead {
    /// The caller's name for the read, handed back with its completion.
    pub tag: usize,
    /// File to read from.
    pub file: alloc::sync::Arc<dyn FsFile>,
    /// Byte offset within `file`.
    pub offset: u64,
    /// Destination, exactly as long as the read; it becomes the block's
    /// [`Slice`](crate::Slice) without a copy.
    pub buf: QueuedBuf,
}

/// A [`QueuedRead`] the queue is done with: its buffer, and whether every byte
/// of it arrived.
pub struct ReadDone {
    /// The tag the read was submitted with.
    pub tag: usize,
    /// The destination; the whole block when `result` is `Ok`.
    pub buf: QueuedBuf,
    /// `Ok` once every byte was read; a short read is
    /// [`io::ErrorKind::UnexpectedEof`].
    pub result: io::Result<()>,
}

/// Reads submitted one after another and handed back as they finish, so a
/// caller can issue a read that depends on a finished one while others are
/// still in flight. Obtained from [`Fs::read_queue`].
///
/// # Examples
///
/// ```
/// use lsm_tree::fs::{Fs, FsFile, FsOpenOptions, MemFs, QueuedBuf, QueuedRead};
/// use std::io::Write;
/// use std::path::Path;
/// use std::sync::Arc;
///
/// let fs = MemFs::new();
/// fs.create_dir_all(Path::new("/d"))?;
/// let path = Path::new("/d/f");
/// fs.open(path, &FsOpenOptions::new().write(true).create(true))?
///     .write_all(b"hello, world")?;
/// let file: Arc<dyn FsFile> = Arc::from(fs.open(path, &FsOpenOptions::new().read(true))?);
///
/// let mut queue = fs.read_queue();
/// queue.submit(QueuedRead { tag: 7, file, offset: 7, buf: QueuedBuf::new(5) });
/// let mut read = Vec::new();
/// queue.wait(1, &mut |done| read.push((done.tag, done.buf.into_slice(), done.result.is_ok())));
/// assert_eq!(read, [(7, Some(lsm_tree::Slice::from(b"world")), true)]);
/// # Ok::<(), lsm_tree::io::Error>(())
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a read queue",
    label = "this type does not implement `ReadQueue`",
    note = "`Fs::read_queue` provides one for every backend; implement `ReadQueue` only for a backend that can take reads while others are in flight"
)]
pub trait ReadQueue {
    /// Tells the queue that `reads` more are about to be submitted, so it can
    /// make room for them at once rather than as they come. It is told nothing
    /// by a caller that does not know, and may be given more or fewer.
    ///
    /// The default does nothing.
    fn reserve(&mut self, reads: usize) {
        let _ = reads;
    }

    /// Queues `read`. A backend may issue it at once or hold it until the
    /// next [`wait`](Self::wait); either way the reads submitted between two
    /// waits travel together.
    fn submit(&mut self, read: QueuedRead);

    /// Reads submitted and not yet handed back.
    fn outstanding(&self) -> usize;

    /// Reads among the [`outstanding`](Self::outstanding) ones that only a
    /// [`wait`](Self::wait) for at least one read carries out: none of them
    /// finishes on its own, so a caller does not sleep on a
    /// [`ReadWake`] for them. The default counts every outstanding read, as
    /// for a queue that reads only while it is waited on.
    fn held(&self) -> usize {
        self.outstanding()
    }

    /// Whether a [`wait`](Self::wait) for none issues the reads submitted
    /// since the last wait, rather than leave them for a wait for some. A
    /// wrapper that takes each read through checks of its own as it is issued
    /// passes the reads on at such a wait only when this is `true`.
    ///
    /// The default, `false`, matches a queue that reads only while it is
    /// waited on for at least one read. `io_uring` answers `true`.
    fn issues_at_wait_for_none(&self) -> bool {
        false
    }

    /// Hands back the reads the last [`wait`](Self::wait) for none was given
    /// and kept rather than issued (a ring with no room for them), in the
    /// order they were submitted: the queue no longer holds them. A wrapper
    /// that takes each read through checks of its own as it is issued takes
    /// these back and passes them on again at a later wait, the one that
    /// issues them.
    ///
    /// The default hands back none, as for a queue that issues at a wait for
    /// none every read it is given there.
    fn take_kept(&mut self) -> Vec<QueuedRead> {
        Vec::new()
    }

    /// Issues every read not yet issued, then hands reads to `on_done` as they
    /// finish, each once, until at least `min` have been handed over in this
    /// call or none is left outstanding. A read that has finished by then is
    /// handed over too, so `min = 0` collects what is ready without waiting.
    fn wait(&mut self, min: usize, on_done: &mut dyn FnMut(ReadDone));

    /// Asks the queue to call `wake` each time a read it issued finishes off
    /// the calling thread, after the read is ready for [`wait`](Self::wait)
    /// to hand over, so a caller reading through several queues can sleep
    /// until any of them has a read back. Returns whether it will, for every
    /// read it issues: a queue may decline once reads are in flight.
    ///
    /// The default declines: a queue that reads only while it is waited on
    /// has nothing finishing in between.
    fn set_wake(&mut self, wake: alloc::sync::Arc<dyn ReadWake>) -> bool {
        drop(wake);
        false
    }
}

/// Told by a [`ReadQueue`] that one of its reads is back: see
/// [`ReadQueue::set_wake`]. Called from whatever thread finished the read.
///
/// That thread can be a backend's I/O thread (the `io_uring` ring thread), so
/// an implementation returns promptly and does not panic: a blocking `wake`
/// stalls every read of the backend, and a panic on the ring thread aborts the
/// process.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be woken by a read queue",
    label = "this type does not implement `ReadWake`",
    note = "a caller waiting on several `ReadQueue`s implements `ReadWake` to learn that one of them has a read back"
)]
pub trait ReadWake: Send + Sync {
    /// A read is ready to be handed over.
    fn wake(&self);
}

/// The [`ReadQueue`] of a backend that has no batched read of its own: a wait
/// reads as many as it was asked for, one after another in the order they were
/// submitted, and hands each over before it reads the next, while the
/// processor still caches its bytes, with those one call brought along.
///
/// The first read the page cache does not hold asks the device for all those
/// behind it before it waits, so their requests overlap its own; reads the
/// page cache holds pay nothing for that.
#[derive(Default)]
struct ReadsInTurn {
    submitted: alloc::collections::VecDeque<QueuedRead>,
    /// How many of `submitted`, from the front, the device was asked for.
    asked: usize,
    /// Whether a read told not to wait was refused, as every other one would
    /// be: none is told any more, as each costs a call that says nothing. Kept
    /// for the queue, not for a file: a backend's files mostly share a system,
    /// and where they do not only the overlap of this queue's reads is lost.
    refused: bool,
}

/// The most bytes of reads that lie one after another brought at once out of
/// the page cache: half the 256 KiB a core's own cache holds on the smallest
/// servers, for the first of them to still be there when it is handed over.
#[cfg(all(feature = "std", target_os = "linux"))]
const HELD_RUN_BYTES: usize = 128 << 10;

/// The most reads in such a run: as many blocks of 4 KiB as it has bytes for.
#[cfg(all(feature = "std", target_os = "linux"))]
const HELD_RUN_READS: usize = HELD_RUN_BYTES / (4 << 10);

/// Reads what the page cache holds of `first` and of the reads `behind` that
/// lie one after another right behind it, none of them begun, with one call
/// that waits for nothing. Returns whether the file's system refuses such
/// reads; `None` if nothing lies right behind `first` or it has no descriptor,
/// and nothing was read.
///
/// Told for `first` alone, the kernel would ask the device for its bytes at
/// once, and for those right behind it in a request of their own: two where
/// one serves, which a device charges for far more than for the bytes.
#[cfg(all(feature = "std", target_os = "linux"))]
fn read_held_run(
    first: &mut QueuedRead,
    behind: &mut alloc::collections::VecDeque<QueuedRead>,
) -> Option<bool> {
    let fd = first.file.backing_fd()?;
    let mut len = first.buf.capacity();
    let mut count = 1;
    for next in behind.iter().take(HELD_RUN_READS - 1) {
        // No overflow: the run so far is within its bound, or is `first` alone,
        // a buffer that fits memory.
        let longer = len.checked_add(next.buf.capacity())?;
        if longer > HELD_RUN_BYTES
            || next.buf.filled() != 0
            || !alloc::sync::Arc::ptr_eq(&first.file, &next.file)
            || first.offset.checked_add(len as u64) != Some(next.offset)
        {
            break;
        }
        len = longer;
        count += 1;
    }
    if count == 1 {
        return None;
    }

    let mut spans = [libc::iovec {
        iov_base: core::ptr::null_mut(),
        iov_len: 0,
    }; HELD_RUN_READS];
    let run = core::iter::once(&mut *first).chain(behind.iter_mut());
    for (span, read) in spans.iter_mut().zip(run.take(count)) {
        // SAFETY: the kernel only writes the bytes, and they are counted
        // filled below, as many as it reports written.
        #[expect(unsafe_code, reason = "see safety")]
        let (bytes, len) = unsafe { read.buf.unfilled_ptr() };
        *span = libc::iovec {
            iov_base: bytes.cast(),
            iov_len: len,
        };
    }
    // SAFETY: each span is the memory of a buffer of its own, which outlives
    // the call.
    #[expect(unsafe_code, reason = "see safety")]
    let (mut got, refused) = unsafe { read_cached_into(fd, spans.get(..count)?, first.offset) };
    for read in core::iter::once(first).chain(behind).take(count) {
        let filled = got.min(read.buf.capacity());
        // SAFETY: the kernel fills the spans in their order, and reports it
        // wrote this many bytes of this one.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            read.buf.assume_written(filled);
        }
        got -= filled;
    }
    Some(refused)
}

/// Elsewhere nothing tells.
#[cfg(not(all(feature = "std", target_os = "linux")))]
fn read_held_run(
    _first: &mut QueuedRead,
    _behind: &mut alloc::collections::VecDeque<QueuedRead>,
) -> Option<bool> {
    None
}

impl ReadQueue for ReadsInTurn {
    fn reserve(&mut self, reads: usize) {
        self.submitted.reserve(reads);
    }

    fn submit(&mut self, read: QueuedRead) {
        self.submitted.push_back(read);
    }

    fn outstanding(&self) -> usize {
        self.submitted.len()
    }

    fn wait(&mut self, min: usize, on_done: &mut dyn FnMut(ReadDone)) {
        let mut handed = 0;
        while let Some(mut read) = self
            .submitted
            .pop_front_if(|read| handed < min || read.buf.is_full())
        {
            handed += 1;
            let Self {
                submitted,
                asked,
                refused: refuses,
            } = self;
            // Whether those behind it are still to be asked for.
            let first_to_wait = *asked == 0 && !*refuses && !submitted.is_empty();
            *asked = asked.checked_sub(1).unwrap_or_default();
            if read.buf.is_full() {
                // Brought with one before it, or wanting no byte.
                on_done(ReadDone {
                    tag: read.tag,
                    buf: read.buf,
                    result: Ok(()),
                });
                continue;
            }
            let told = if !first_to_wait {
                None
            } else if read.buf.filled() == 0 {
                read_held_run(&mut read, submitted)
            } else {
                // Brought in part, with one before it: it waits for the rest.
                Some(false)
            };
            let QueuedRead {
                tag,
                file,
                offset,
                mut buf,
            } = read;
            let size = buf.capacity() as u64;
            let mut ask = |refused: bool| {
                // A system that cannot say what it holds would be asked at
                // every read, held or not.
                *refuses = refused;
                if !refused {
                    crate::file::ask_ahead_of(
                        (&file, offset, size),
                        submitted
                            .iter()
                            .map(|read| (&read.file, read.offset, read.buf.capacity() as u64)),
                    );
                    *asked = submitted.len();
                }
            };
            let result = if buf.is_full() {
                // Brought just now, with those right behind it.
                Ok(())
            } else if let Some(refused) = told {
                ask(refused);
                buf.read_from(file.as_ref(), offset)
            } else if first_to_wait {
                buf.read_from_or(file.as_ref(), offset, ask)
            } else {
                buf.read_from(file.as_ref(), offset)
            };
            on_done(ReadDone { tag, buf, result });
        }
    }
}

/// The [`ReadQueue`] of a backend that cannot take reads while others are in
/// flight: the reads submitted since the last wait for at least one are read
/// in one [`Fs::read_blocks_batched_each`] call, which a backend overriding
/// it still batches.
struct BatchedReadQueue<'a, F: Fs + ?Sized> {
    fs: &'a F,
    submitted: Vec<QueuedRead>,
}

impl<F: Fs + ?Sized> ReadQueue for BatchedReadQueue<'_, F> {
    fn submit(&mut self, read: QueuedRead) {
        self.submitted.push(read);
    }

    fn outstanding(&self) -> usize {
        self.submitted.len()
    }

    fn wait(&mut self, min: usize, on_done: &mut dyn FnMut(ReadDone)) {
        // Nothing finishes between waits here, so a wait for none has
        // nothing to hand over, and reading would block the caller polling.
        if min == 0 || self.submitted.is_empty() {
            return;
        }
        let mut reads = core::mem::take(&mut self.submitted);
        let mut filled = alloc::vec![false; reads.len()];
        let (outcome, progress) = {
            let mut reqs: Vec<BlockRead<'_>> = reads
                .iter_mut()
                .map(|read| {
                    let QueuedRead {
                        ref file,
                        offset,
                        ref mut buf,
                        ..
                    } = *read;
                    BlockRead {
                        file: file.as_ref(),
                        offset,
                        buf: buf.block_buf(),
                    }
                })
                .collect();
            let outcome = self
                .fs
                .read_blocks_batched_each(&mut reqs, &mut |index, _| {
                    if let Some(slot) = filled.get_mut(index) {
                        *slot = true;
                    }
                });
            let progress: Vec<BlockProgress> = reqs.iter().map(|req| req.buf.progress()).collect();
            (outcome, progress)
        };
        for (read, progress) in reads.iter_mut().zip(&progress) {
            read.buf.settle(progress);
        }
        // A read not handed over failed: a failed call leaves the contents of
        // every buffer it did not hand over unspecified, even one it filled.
        // The first such read carries the call's error, the others its kind.
        // With no error, a read not handed over was reported read without
        // being filled.
        let (mut failure, kind, message) = match outcome {
            Ok(()) => (
                None,
                io::ErrorKind::UnexpectedEof,
                "read queue: a read reported done was left unfilled",
            ),
            Err(error) => {
                let kind = error.kind();
                (
                    Some(error),
                    kind,
                    "read queue: a read of a batch that failed",
                )
            }
        };
        for (read, filled) in reads.into_iter().zip(filled) {
            // A request filled through a buffer other than its own counts
            // nothing here, and is short.
            let result = if filled && read.buf.is_full() {
                Ok(())
            } else {
                Err(failure
                    .take()
                    .unwrap_or_else(|| io::Error::new(kind, message)))
            };
            on_done(ReadDone {
                tag: read.tag,
                buf: read.buf,
                result,
            });
        }
    }
}

/// Pluggable filesystem abstraction.
///
/// Intended to cover all filesystem operations that lsm-tree performs.
/// The default implementation [`StdFs`] delegates to [`std::fs`].
///
/// # Object safety
///
/// `Fs` is object-safe and can be used as `Arc<dyn Fs>` directly:
/// ```
/// # use lsm_tree::fs::{Fs, StdFs};
/// # use std::sync::Arc;
/// let _: Arc<dyn Fs> = Arc::new(StdFs);
/// ```
pub trait Fs: Send + Sync + 'static {
    /// Opens a file at `path` with the given options.
    ///
    /// Returns a boxed file handle. For syscall-backed implementations
    /// like [`StdFs`], the allocation and dynamic dispatch overhead is
    /// typically negligible compared to the underlying I/O operations.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be opened.
    // Box<dyn FsFile> is intentionally 'static (the default) - file handles are
    // owned values that do not borrow from the Fs instance that created them.
    fn open(&self, path: &Path, opts: &FsOpenOptions) -> io::Result<Box<dyn FsFile>>;

    /// Reads several blocks, possibly from DIFFERENT files, in one batched
    /// operation. The default reads each serially via [`FsFile::read_at_buf`];
    /// `io_uring` overrides it to submit every read across all the files to its
    /// one shared ring, so reads from many SSTs (and, on a multi-device layout,
    /// many devices) coalesce into one submission and overlap in flight, with
    /// the kernel fanning each read out to its file's underlying device.
    ///
    /// Fills each [`BlockBuf`] completely (block reads are fixed-size); a short
    /// read on any block is an error, leaving every buffer's contents
    /// unspecified. A destination that arrives partly filled is COMPLETED: it
    /// already owns the block's first `filled` bytes, so the read covers the
    /// unfilled suffix starting at `offset + filled` in the file.
    ///
    /// The destination's fill count starts at zero, so an implementation that
    /// reports success without filling a request leaves that request short
    /// rather than making stale bytes look read: see [`BlockBuf`]. The caller
    /// rejects a short request, which is why this contract does not have to
    /// be trusted. The memory may be uninitialized: read it through
    /// [`BlockBuf::unfilled_mut`], or, for a read that only writes, through
    /// [`BlockBuf::unfilled_uninit_mut`].
    ///
    /// # Errors
    ///
    /// Returns the first failing block's I/O error (a partial read of any block
    /// is reported as [`io::ErrorKind::UnexpectedEof`]).
    fn read_blocks_batched(&self, reqs: &mut [BlockRead<'_>]) -> io::Result<()> {
        for req in reqs.iter_mut() {
            // A destination that arrives partly filled already owns the
            // block's first `filled` bytes; the read owes the unfilled
            // suffix, which starts `filled` bytes into the block on disk.
            let offset = req.resume_offset()?;
            let file = req.file;
            req.buf
                .fill_unfilled(|target| file.read_at_buf(target, offset))?;
            if !req.buf.is_full() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "read_blocks_batched: short read on a fixed-size block",
                ));
            }
        }
        Ok(())
    }

    /// [`read_blocks_batched`](Self::read_blocks_batched), handing each
    /// request to `on_read` with its index as soon as it has been filled, so
    /// the caller can work on a finished block while others are still being
    /// read.
    ///
    /// `on_read` sees only completely filled requests, each once, in the order
    /// they finish; when a request fails it is not called for it. Calls can
    /// arrive while the reads of other requests are still in flight, so the
    /// order is the implementation's: the default fills the whole batch first
    /// and then hands the requests over in index order; `io_uring` hands each
    /// over as its read completes.
    ///
    /// # Errors
    ///
    /// Returns the error of the lowest-indexed request whose read failed. A
    /// request handed to `on_read` has succeeded whatever the call returns.
    fn read_blocks_batched_each(
        &self,
        reqs: &mut [BlockRead<'_>],
        on_read: &mut dyn FnMut(usize, &BlockRead<'_>),
    ) -> io::Result<()> {
        self.read_blocks_batched(reqs)?;
        // An implementation can report success without filling a request (see
        // `BlockBuf`); such a request is not handed over, and the caller finds
        // it short.
        for (index, req) in reqs.iter().enumerate().filter(|(_, r)| r.buf.is_full()) {
            on_read(index, req);
        }
        Ok(())
    }

    /// A queue that takes reads one after another and hands each back when it
    /// finishes, so a read that depends on a finished one can be issued while
    /// others are still in flight: see [`ReadQueue`].
    ///
    /// The default queue reads what was submitted since the last wait in one
    /// [`read_blocks_batched_each`](Self::read_blocks_batched_each) call, so a
    /// backend that overrides only the batched read keeps its batching.
    /// `io_uring` issues each read to its ring as the queue is waited on and
    /// hands it back the moment it completes.
    fn read_queue(&self) -> Box<dyn ReadQueue + '_> {
        Box::new(BatchedReadQueue {
            fs: self,
            submitted: Vec::new(),
        })
    }

    /// Whether [`read_blocks_batched`](Self::read_blocks_batched),
    /// [`read_blocks_batched_each`](Self::read_blocks_batched_each) and
    /// [`read_queue`](Self::read_queue) read a file whose
    /// [`FsFile::backing_fd`] is `Some` through that descriptor, never calling
    /// its [`FsFile::read_at`]. A wrapper that observes reads at `read_at`
    /// (fault injection, accounting) has to observe these in the batch call
    /// instead.
    ///
    /// The default, `false`, matches the default batched read, which reads
    /// every request through `read_at`. `io_uring` answers `true`.
    ///
    /// A backend answering `true` validates every descriptor-backed request
    /// of a batch (its `offset` plus the bytes already filled is a file
    /// offset, at most `i64::MAX`) before it issues any descriptor read: a
    /// wrapper screens the batch as a whole, and a batch it would refuse must
    /// read nothing.
    fn reads_by_descriptor(&self) -> bool {
        false
    }

    /// Refuses `reqs` as a backend that reads by descriptor refuses a batch
    /// whole, before it reads any of it: the error it would return for the
    /// first request it cannot take by descriptor, judged as that request
    /// stands now. A wrapper that takes each read through checks of its own
    /// asks this first, so no check is spent on a batch that reads nothing.
    ///
    /// The default refuses nothing. `io_uring` refuses an offset past the
    /// largest file offset and a request longer than one read submits.
    ///
    /// # Errors
    ///
    /// Returns the error the batch would fail with.
    fn check_descriptor_batch(&self, reqs: &[BlockRead<'_>]) -> io::Result<()> {
        let _ = reqs;
        Ok(())
    }

    /// Recursively creates all directories leading to `path`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if directory creation fails.
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;

    /// Atomically creates a single directory at `path`.
    ///
    /// Unlike [`create_dir_all`](Self::create_dir_all), this method must
    /// FAIL with [`io::ErrorKind::AlreadyExists`] when `path` already
    /// exists - it is the POSIX `mkdir(2)` primitive used by
    /// [`AbstractTree::create_checkpoint`](crate::AbstractTree::create_checkpoint) to
    /// claim its target directory without a TOCTOU window.
    ///
    /// The parent directory must already exist; this method does not
    /// recurse.
    ///
    /// # Default implementation
    ///
    /// Returns [`io::ErrorKind::Unsupported`]. Backends that want to be
    /// usable as a checkpoint target MUST override this method.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::AlreadyExists`] if `path` already exists,
    /// [`io::ErrorKind::NotFound`] if the parent directory does not
    /// exist, or another I/O error if creation fails for backend-specific
    /// reasons.
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        let _ = path;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Fs::create_dir is not implemented for this backend",
        ))
    }

    /// Returns all entries in a directory (order is unspecified).
    ///
    /// Returns a `Vec` rather than a streaming iterator because
    /// `read_dir` is a cold-path operation (recovery, compaction file
    /// listing) where directory sizes are expected to remain small.
    /// Callers that need a specific order must sort the result.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the directory cannot be read or if any
    /// individual entry fails.
    fn read_dir(&self, path: &Path) -> io::Result<Vec<FsDirEntry>>;

    /// Removes a single file.
    ///
    /// If the file does not exist, implementations must return
    /// [`io::ErrorKind::NotFound`]. Callers such as version GC rely on
    /// this to perform idempotent deletes.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be removed.
    fn remove_file(&self, path: &Path) -> io::Result<()>;

    /// Recursively removes a directory and all of its contents.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the directory cannot be removed.
    fn remove_dir_all(&self, path: &Path) -> io::Result<()>;

    /// Removes an empty directory, and only an empty one: unlike
    /// [`Fs::remove_dir_all`] it never takes what someone else put there.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::NotFound`] if the directory does not exist,
    /// and an error if it holds anything or cannot be removed. The default
    /// returns [`io::ErrorKind::Unsupported`]: a backend without it keeps
    /// every directory.
    fn remove_dir(&self, path: &Path) -> io::Result<()> {
        let _ = path;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this backend cannot remove a single empty directory",
        ))
    }

    /// Whether `a` and `b` name the SAME physical file within this backend's
    /// namespace (aliases: symlinked spellings, `..` traversals, case folding).
    ///
    /// The default is literal path equality — correct for virtual backends
    /// ([`MemFs`]), whose distinct path strings are distinct files by
    /// construction; resolving them through the HOST filesystem would let a
    /// host symlink alias two unrelated virtual files. Kernel-backed backends
    /// ([`StdFs`]) override this with filesystem OBJECT identity (Unix
    /// device + inode) — canonical spellings alone miss bind-mount aliases,
    /// which keep their two mount-point spellings over one underlying file.
    ///
    /// # Errors
    ///
    /// A probe that cannot DECIDE (an identity stat failure on either side)
    /// must return the error rather than guessing: callers use `false` to
    /// authorize duplicate deletion, so a fabricated "distinct" verdict lets
    /// a transient fault delete the alias of a file the caller keeps —
    /// unlinking the very directory entry it retained.
    fn same_file(&self, a: &Path, b: &Path) -> io::Result<bool> {
        Ok(a == b)
    }

    /// The target named by `path` when `path` is itself a symbolic link, read
    /// without following it; `None` when `path` is anything else or does not
    /// exist. A relative target is returned as stored, relative to the
    /// directory holding `path`.
    ///
    /// The default answers `None`: a backend without symbolic links
    /// ([`MemFs`]) has nothing to report.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `path` cannot be inspected.
    fn read_link(&self, path: &Path) -> io::Result<Option<PathBuf>> {
        let _ = path;
        Ok(None)
    }

    /// Makes `link` a symbolic link to `target`, stored as given: the inverse
    /// of [`read_link`](Self::read_link), for a backend that reports links.
    /// `to_dir` is the kind a platform that tells links to directories from
    /// links to files (Windows) records, as
    /// [`symlink_to_dir`](Self::symlink_to_dir) reports it; others ignore it.
    ///
    /// The default refuses with [`io::ErrorKind::Unsupported`]: a backend
    /// without symbolic links ([`MemFs`]) has none to make.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the link cannot be made.
    fn symlink(&self, target: &Path, link: &Path, to_dir: bool) -> io::Result<()> {
        let _ = (target, link, to_dir);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this backend has no symbolic links",
        ))
    }

    /// Whether the symbolic link `path` was made as a link to a directory,
    /// the kind Windows records with the link whatever its target is now;
    /// `false` on a platform that records no kind.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `path` cannot be inspected.
    fn symlink_to_dir(&self, path: &Path) -> io::Result<bool> {
        let _ = path;
        Ok(false)
    }

    /// Renames a file from `from` to `to`.
    ///
    /// If `to` already exists as a regular file, it is atomically replaced —
    /// on EVERY supported platform. `std::fs::rename` (the [`StdFs`] backend)
    /// honors this on Windows too via replace-existing semantics; only a
    /// destination DIRECTORY fails there, and a destination file that other
    /// handles hold open is still replaceable because the standard library
    /// opens files with full sharing (including delete). Every temp-then-rename
    /// publish in the crate (restriction sidecars, heal attestations, detached
    /// heal copies, salvaged blobs) relies on this contract; implementations
    /// must preserve it. This is required by
    /// [`rewrite_atomic`](crate::file::rewrite_atomic).
    ///
    /// lsm-tree only renames files (table files, sidecars), never
    /// directories. [`MemFs`] rejects directory renames with `InvalidInput`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the rename fails.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Returns metadata for the file or directory at `path`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if metadata cannot be retrieved.
    fn metadata(&self, path: &Path) -> io::Result<FsMetadata>;

    /// Ensures directory metadata is persisted to durable storage.
    ///
    /// On platforms that do not support directory fsync (e.g. Windows),
    /// this may be a no-op.
    ///
    /// Implementations must accept `.` (the current / implicit root
    /// directory): callers syncing the new entry of a bare relative file pass
    /// it, because an empty [`Path::parent`] is not a syncable name. A
    /// backend that admits a file creation must be able to sync the entry it
    /// created.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the sync operation fails.
    fn sync_directory(&self, path: &Path) -> io::Result<()>;

    /// Ensures directory metadata is persisted at the requested durability
    /// [`SyncMode`].
    ///
    /// The default implementation ignores `mode` and delegates to
    /// [`sync_directory`](Self::sync_directory); backends where the mode is
    /// observable (the std backend on macOS) override this.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the sync operation fails.
    fn sync_directory_with(&self, path: &Path, mode: SyncMode) -> io::Result<()> {
        let _ = mode;
        self.sync_directory(path)
    }

    /// Makes durable everything synced on the device holding `path` before
    /// the call, including what [`SyncMode::Barrier`] synced only in order.
    ///
    /// The default is a no-op, for a backend whose syncs already reach the
    /// medium; the std backend issues one `fcntl(F_FULLFSYNC)` on macOS.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `path` cannot be opened or the flush fails.
    fn sync_device(&self, path: &Path) -> io::Result<()> {
        let _ = path;
        Ok(())
    }

    /// [`Self::sync_device`], telling whether a failure came after the flush
    /// began: one before it (`path` did not open) flushed nothing and leaves
    /// what was synced to the device as it was, for a later flush to prove.
    ///
    /// The default takes every failure for one of the flush itself.
    ///
    /// # Errors
    ///
    /// The error of [`Self::sync_device`], with whether the flush began.
    fn sync_device_noting(&self, path: &Path) -> Result<(), (io::Error, bool)> {
        self.sync_device(path).map_err(|error| (error, true))
    }

    /// Makes every target of `targets` durable, as one call per target would
    /// ([`FsFile::sync_data_with`] on the file opened for writing,
    /// [`Fs::sync_directory_with`] on the folder), and returns once all of
    /// them are. The targets are independent: none waits for another.
    ///
    /// The default syncs the files side by side on threads of their own,
    /// then the folders. The std backend on Linux submits all of them from
    /// the calling thread to one `io_uring`: they run side by side all the
    /// same, and an I/O scheduler that serves each thread's I/O in turn (BFQ)
    /// does not idle between them. A tree hands its syncs to this batch only
    /// on a device whose scheduler does so; elsewhere it syncs them on
    /// threads, which the ring is slower than there.
    ///
    /// # Errors
    ///
    /// The first error any target's sync returned, once every sync under way
    /// has ended, with every target a sync ran on and did not report synced
    /// (see [`SyncFailure`]). Targets not yet reached may be left unsynced.
    fn sync_many(&self, targets: &[SyncTarget<'_>]) -> Result<(), SyncFailure> {
        sync_each_target(self, targets)
    }

    /// Returns `Ok(true)` if a file or directory exists at `path`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the existence of `path` cannot be determined
    /// (for example, due to permission issues or transient backend failures).
    fn exists(&self, path: &Path) -> io::Result<bool>;

    /// Creates a hard link `dst` that refers to the same inode as `src`.
    ///
    /// Used by [`AbstractTree::create_checkpoint`](crate::AbstractTree::create_checkpoint)
    /// to snapshot SST and blob files in O(1) per file without duplicating
    /// data on disk. After the link is created, deleting either path leaves
    /// the other intact; the inode is reclaimed only after the last link
    /// is removed.
    ///
    /// # Cross-filesystem behaviour
    ///
    /// Hard links cannot span filesystems. `hard_link` is a PURE link: on a
    /// cross-device situation (Unix `EXDEV` / [`io::ErrorKind::CrossesDevices`])
    /// implementations surface the error rather than silently byte-copying.
    /// Callers that want a cross-filesystem copy use the checkpoint driver's
    /// `link_or_copy_cross_fs`, which detects the cross-device (and
    /// `Unsupported` / `NotFound`) error and performs a `SyncMode`-aware
    /// streamed copy. Keeping the copy in one place means the copied file's
    /// durability honors `Config::sync_mode` instead of an unconditional
    /// barrier hidden inside `hard_link`.
    ///
    /// In-memory backends ([`MemFs`]) have no inodes; they implement this
    /// as a byte copy that produces an independent file with the same
    /// contents (their "link" semantics).
    ///
    /// # Default implementation
    ///
    /// Returns [`io::ErrorKind::Unsupported`]. Backends are free to leave
    /// this default in place: the checkpoint driver's
    /// `link_or_copy_cross_fs` helper treats `Unsupported` (and `NotFound`)
    /// as a signal to fall back to a streamed byte copy, so snapshots
    /// still succeed - they just lose the O(1) hard-link optimisation
    /// and pay full-bytes worth of disk on the target volume. Backends
    /// that DO support real hard links (most kernel filesystems) should
    /// override this for the inode-sharing benefit.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `src` does not exist, `dst` already exists,
    /// the destination's parent directory is missing, or `src` and `dst`
    /// are on different filesystems (cross-device - surfaced, not copied).
    fn hard_link(&self, src: &Path, dst: &Path) -> io::Result<()> {
        let _ = (src, dst);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Fs::hard_link is not implemented for this backend",
        ))
    }

    /// Identifies the **path namespace** this backend resolves against.
    ///
    /// Two `Fs` values may safely participate in a cross-backend
    /// [`Fs::hard_link`] call only if their `backend_id()` values are
    /// both `Some` and equal: that contract states "we resolve paths
    /// against the same underlying inode table, so a hard link from
    /// `src` here to `dst` there links the SAME file we'd see by
    /// reading `src` through `Self`."
    ///
    /// Examples of equal backend IDs:
    /// - All [`crate::fs::StdFs`] instances on the same host (one
    ///   shared kernel filesystem).
    /// - An `IoUringFs` and a [`crate::fs::StdFs`] on the
    ///   same host (the uring backend delegates path resolution to the
    ///   kernel).
    ///
    /// Examples of distinct backend IDs:
    /// - Two independent [`crate::fs::MemFs`] instances (each has its
    ///   own in-memory tree).
    /// - A [`crate::fs::MemFs`] vs any kernel-backed backend (a
    ///   hard-link attempt would resolve `src` against the host
    ///   filesystem and silently capture an unrelated file if one
    ///   happens to exist at the same path - a checkpoint correctness
    ///   bug).
    ///
    /// The default returns `None`, meaning "no shared-namespace
    /// guarantee" - safe-by-default for third-party backends that have
    /// not opted in. Callers MUST treat `None` as a veto on
    /// cross-backend [`Fs::hard_link`] and stream-copy instead, even
    /// when both sides return `None`.
    fn backend_id(&self) -> Option<u64> {
        None
    }

    /// Identifies the **physical volume** (free-space pool) backing `path`.
    ///
    /// Distinct from [`backend_id`](Self::backend_id), which identifies the path
    /// *namespace* (inode table) and is therefore the SAME for every `StdFs`
    /// path on a host even across different mounts. This instead identifies the
    /// *mount / device* `path` lives on (Unix `st_dev`), so two paths can be
    /// compared for sharing one free-space pool.
    ///
    /// The storage-admission gate uses it to decide whether a routed SST
    /// destination and the blob folder land on independent volumes (budget each
    /// separately) or the same filesystem (budget their combined transient peak,
    /// or it can `ENOSPC`). `level_routes` maps levels to paths but does NOT
    /// prove a separate mount.
    ///
    /// Two paths with the same `Some(id)` share a volume; two with different
    /// `Some(id)` are provably independent. `None` means the backend cannot
    /// prove independence — callers MUST conservatively assume the paths share a
    /// volume (combine budgets), even when both sides return `None`.
    ///
    /// # Default implementation
    ///
    /// Returns `None` (independence unknown → callers combine).
    fn volume_id(&self, path: &Path) -> Option<u64> {
        let _ = path;
        None
    }

    /// Reports the [`FsCapabilities`] of the filesystem backing `path`.
    ///
    /// Capabilities are a property of the *mount* `path` lives on, not of the
    /// backend as a whole: one [`StdFs`] can serve a data directory on Btrfs and
    /// a WAL on ext4. Callers pass the directory whose mount they care about
    /// (typically the tree's data dir).
    ///
    /// The default is conservative - every capability `false`, i.e. "assume no
    /// special FS guarantees". A backend overrides this to opt into FS-aware
    /// optimizations (skip redundant checksums, disable `CoW` on SSTs, reflink
    /// checkpoints). Unknown / third-party backends keep the safe default.
    fn capabilities(&self, path: &Path) -> FsCapabilities {
        let _ = path;
        FsCapabilities::default()
    }

    /// Whether the I/O scheduler of the device under `path` serves each
    /// queue in turn and idles for its next request (BFQ), which rewards
    /// other choices on the flush path than a scheduler that does not
    /// (`mq-deadline`, `none`): see [`crate::IoPolicy`].
    ///
    /// Asked once per location by an [`IoPolicy`](crate::IoPolicy), when the
    /// first tree given it opens there, and again by its refresh: answering
    /// can read the system's mount table and the disks' queues, which is why
    /// it is not part of
    /// [`Self::capabilities`], asked on the write path. The default is
    /// `false`: nothing known about the device.
    fn idles_between_io_queues(&self, path: &Path) -> bool {
        let _ = path;
        false
    }

    /// Whether the device under `path` rotates, where the backend can tell:
    /// requests issued side by side queue behind one another's seeks on a
    /// device that does, so a cold read of a large value is issued in parts
    /// only on one that does not, and there only under a scheduler that
    /// overlaps them (see [`crate::IoPolicy`]).
    ///
    /// Asked with [`Self::idles_between_io_queues`], once per location. The
    /// default is `None`: nothing known about the device, which reads a value
    /// in one request.
    fn device_rotates(&self, path: &Path) -> Option<bool> {
        let _ = path;
        None
    }

    /// Requests that per-file copy-on-write be disabled for the file at `path`.
    ///
    /// On `CoW` filesystems (Btrfs) write-once SST files gain no benefit from `CoW`
    /// and suffer a fragmentation penalty; clearing the per-file `CoW` flag
    /// (`FS_NOCOW_FL` via `FS_IOC_SETFLAGS`) recovers throughput. The flag only
    /// takes effect on a file with no data blocks yet, so callers invoke this
    /// immediately after creating the (empty) SST file and before writing.
    ///
    /// Path-based (rather than handle-based) so the trait stays object-safe and
    /// portable: backends with no fd concept ([`MemFs`], a future Windows
    /// backend) implement it as a no-op.
    ///
    /// # Default implementation
    ///
    /// No-op returning `Ok(())`. Backends on non-`CoW` filesystems, or that
    /// cannot express the request, correctly leave this default in place -
    /// disabling `CoW` is a throughput optimization, never a correctness
    /// requirement.
    ///
    /// # Errors
    ///
    /// Returns an I/O error only if the backend supports the operation and the
    /// underlying syscall fails for a reason other than "not applicable".
    fn try_disable_cow(&self, path: &Path) -> io::Result<()> {
        let _ = path;
        Ok(())
    }

    /// Deallocates `len` bytes starting at `offset` inside the file at `path`,
    /// freeing the physical blocks while leaving the file's logical length
    /// unchanged: the punched range reads back as zeros. `fallocate(fd,
    /// FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, ...)` on Linux,
    /// `fcntl(F_PUNCHHOLE)` on macOS/APFS.
    ///
    /// This is the in-place reclaim primitive for tight-space incremental
    /// compaction: as merged output becomes durable, the consumed input prefix
    /// is punched to return its extents to the filesystem without rewriting or
    /// truncating the input file (which concurrent readers may still hold).
    ///
    /// Callers MUST gate this on [`FsCapabilities::punch_hole`] for the mount
    /// (via [`capabilities`](Self::capabilities)); a backend that cannot punch
    /// returns [`io::ErrorKind::Unsupported`] from the default below.
    ///
    /// # Default implementation
    ///
    /// Returns [`io::ErrorKind::Unsupported`]. Only backends whose
    /// `capabilities().punch_hole` is true override it.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the backend does not support hole punching, or if
    /// the underlying syscall fails (e.g. the mount reports `EOPNOTSUPP`).
    fn punch_hole(&self, path: &Path, offset: u64, len: u64) -> io::Result<()> {
        let _ = (path, offset, len);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "punch_hole is not supported by this backend",
        ))
    }

    /// Clones the file at `src` to `dst` with O(1) reflink semantics when the
    /// backend supports it (`FICLONE` on Linux, `clonefile(2)` on macOS/APFS,
    /// `ReFS` block cloning on Windows).
    ///
    /// A reflinked clone shares data blocks copy-on-write but has an
    /// independent inode: later modifications to either path do not affect the
    /// other, and there is no max-links-per-inode constraint. This makes it a
    /// safer, cheaper alternative to [`hard_link`](Self::hard_link) for
    /// checkpoint / backup tooling.
    ///
    /// # Default implementation
    ///
    /// Falls back to a streamed byte copy through this backend's own
    /// [`open`](Self::open) - correct on every backend, just without the O(1)
    /// block-sharing benefit. `dst` is created with `create_new`, so the call
    /// fails if it already exists. Backends that support real reflink override
    /// this for the O(1) path.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `src` cannot be read, `dst` already exists or
    /// cannot be created, or the clone / copy fails.
    fn reflink_file(&self, src: &Path, dst: &Path) -> io::Result<()> {
        copy_file_streamed(self, src, dst)
    }

    /// Returns the data blocks of the file at `path` to the filesystem,
    /// leaving a zero-length file in place.
    ///
    /// This is the synchronous half of obsolete-file reclaim: it frees the
    /// space immediately (so a `walkdir + sum(len)` footprint scan reflects the
    /// reclaim at once) and is O(1) — a metadata operation, not a data rewrite
    /// — while the directory-entry `unlink` can be deferred to a background
    /// deleter. Reclaim is split this way so a caller measuring disk usage
    /// right after a logical delete sees the drop without the foreground thread
    /// blocking on the unlink.
    ///
    /// # Default implementation
    ///
    /// Opens the file for writing and sets its length to zero. Portable across
    /// every backend. A backend MAY override with a filesystem-specific
    /// primitive when one is genuinely cheaper (none beats `set_len(0)` for the
    /// length-based footprint today; the hook exists so an FS that grows one —
    /// reported via [`Fs::capabilities`] — can plug it in without touching the
    /// call sites). [`MemFs`] truncates its in-memory buffer.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be opened or truncated.
    fn truncate_file(&self, path: &Path) -> io::Result<()> {
        self.open(path, &FsOpenOptions::new().write(true))?
            .set_len(0)
    }

    /// The counters what is written through this backend is counted into,
    /// when it counts (see [`CountingFs`]): a tree records there the bytes of
    /// the files it installs on this backend.
    ///
    /// # Default implementation
    ///
    /// `None`: a backend that counts nothing. A backend wrapping another
    /// returns the inner one's, so a counting backend under it is still
    /// found.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::fs::{CountingFs, Fs, MemFs};
    /// use std::sync::Arc;
    ///
    /// assert!(MemFs::new().write_io_stats().is_none());
    /// let counted = CountingFs::new(Arc::new(MemFs::new()));
    /// assert!(counted.write_io_stats().is_some());
    /// ```
    fn write_io_stats(&self) -> Option<&alloc::sync::Arc<WriteIoStats>> {
        None
    }

    /// The write budget of the medium this backend writes to, when one is set
    /// (see [`CountingFs::with_budget`]): a compaction writing its output
    /// here reserves the bytes it expects from it before it runs.
    ///
    /// # Default implementation
    ///
    /// `None`: no budget. A backend wrapping another returns the inner one's.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::fs::{CountingFs, Fs, MemFs, WriteIoStats};
    /// use lsm_tree::write_budget::{Allowance, WriteBudget};
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// let budget = Arc::new(WriteBudget::new(
    ///     Arc::new(WriteIoStats::default()),
    ///     Allowance::new(8 << 30, Duration::from_secs(86_400)),
    /// ));
    /// let medium = CountingFs::with_budget(Arc::new(MemFs::new()), Arc::clone(&budget));
    /// assert!(medium.write_budget().is_some_and(|b| Arc::ptr_eq(b, &budget)));
    /// // It counts into the budget's ledger.
    /// assert!(medium.write_io_stats().is_some_and(|s| Arc::ptr_eq(s, budget.ledger())));
    /// ```
    fn write_budget(&self) -> Option<&alloc::sync::Arc<crate::write_budget::WriteBudget>> {
        None
    }

    /// Number of hard links to the file at `path` (the inode's link count).
    ///
    /// Used to keep [`Self::truncate_file`] safe: truncation frees the inode's
    /// blocks for **every** hard link, so a file a checkpoint has linked (via
    /// [`Self::hard_link`]) must not be truncated — only unlinked. A caller
    /// truncates only when this returns `Ok(1)` (it owns the sole link).
    ///
    /// # Default implementation
    ///
    /// Returns an `Unsupported` error so a backend that cannot report link
    /// counts makes callers conservatively skip truncation (correctness over
    /// the reclaim optimization). [`StdFs`] overrides it on Unix via `nlink`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the count cannot be determined (including the
    /// `Unsupported` default).
    fn hard_link_count(&self, path: &Path) -> io::Result<u64> {
        let _ = path;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "hard_link_count is not supported by this backend",
        ))
    }

    /// Best-effort free space, in bytes, on the filesystem backing `path`.
    ///
    /// Reports bytes available to an unprivileged process (Unix `statvfs`
    /// `f_bavail * f_frsize`), which the storage-admission gate uses to defend
    /// against the *physical* disk filling, alongside any configured byte
    /// quota. Best-effort by nature: the disk is shared with other processes,
    /// so the figure is a reservation hint, not a guarantee — the atomic
    /// single-transaction commit model still prevents corruption if a physical
    /// `ENOSPC` slips through. Callers should sample it (e.g. at flush /
    /// compaction boundaries) and cache it, never probe per write.
    ///
    /// # Default implementation
    ///
    /// Returns `u64::MAX` ("treat as unbounded"), so a backend that cannot
    /// report free space never drives the tree read-only on a phantom
    /// disk-pressure signal. Real backends override it.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the underlying probe fails on a backend that
    /// supports it.
    fn available_space(&self, path: &Path) -> io::Result<u64> {
        let _ = path;
        Ok(u64::MAX)
    }

    /// Physically ALLOCATED bytes of the file at `path` (blocks actually backed
    /// by storage), or `None` when the backend cannot report it.
    ///
    /// Differs from the file's logical length ([`FsMetadata::len`]) when the
    /// file is SPARSE: a hole-punched range (via [`punch_hole`](Self::punch_hole))
    /// frees physical blocks while the logical length is unchanged, so
    /// `allocated_size < len`. Manifest repair uses this to recognize a
    /// tight-space-punched SST (whose consumed prefix data blocks were reclaimed)
    /// that a rebuilt manifest would otherwise open as an unrestricted table,
    /// letting reads traverse the punched (zero-reading) blocks and fail.
    ///
    /// # Default implementation
    ///
    /// Returns `Ok(None)` ("cannot tell"): a backend that does not track physical
    /// allocation (and thus never punches) reports nothing, and repair treats the
    /// file as unpunched — its current behaviour. Backends that support hole
    /// punching override it.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the underlying probe fails on a backend that
    /// supports it.
    fn allocated_size(&self, path: &Path) -> io::Result<Option<u64>> {
        let _ = path;
        Ok(None)
    }

    /// Whether `[offset, offset + len)` of `path` is entirely a HOLE — an
    /// unallocated range that reads back as zeros.
    ///
    /// This is the extent-local counterpart to [`allocated_size`](Self::allocated_size),
    /// and the only one of the two that can attribute a hole to a specific
    /// range. A file-wide allocation total says nothing about WHERE the missing
    /// bytes are, and it is not even proof of a hole: a filesystem with
    /// transparent compression reports an ordinary, fully-written file as using
    /// fewer physical bytes than its length. Manifest repair uses this to tell a
    /// reclaimed (punched) data block from one destroyed by corruption — both
    /// read as zeros, and only the first may be skipped.
    ///
    /// # Default implementation
    ///
    /// Returns `Ok(None)` ("cannot tell"). A backend that cannot answer leaves
    /// the hole unproven, and a caller that needs the proof must treat the zeros
    /// as content. Backends that support hole punching override it.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the underlying probe fails on a backend that
    /// supports it.
    fn extent_is_hole(&self, path: &Path, offset: u64, len: u64) -> io::Result<Option<bool>> {
        let _ = (path, offset, len);
        Ok(None)
    }

    /// Whether `[offset, offset + len)` CONTAINS a filesystem hole —
    /// `Some(true)` if any part of the range is unallocated, `Some(false)` if
    /// the whole range is backed by allocated blocks, `None` if the backend
    /// cannot tell.
    ///
    /// The companion of [`extent_is_hole`](Self::extent_is_hole) for punches
    /// whose extents are NOT filesystem-block-aligned: `punch_hole` on such a
    /// range deallocates only the wholly-contained blocks and zero-fills the
    /// edges, so the punched range is a hole in its interior while its
    /// boundary pages stay allocated — an `extent_is_hole` over the full range
    /// answers `false` there. Manifest repair probes a zeroed run with this to
    /// prove the run was reclaimed rather than destroyed; the implicit
    /// all-files-end-in-a-hole EOF state must NOT count as a contained hole.
    ///
    /// # Default implementation
    ///
    /// Returns `Ok(None)` ("cannot tell"), leaving the punch unproven exactly
    /// like the default [`extent_is_hole`](Self::extent_is_hole).
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the underlying probe fails on a backend that
    /// supports it.
    fn extent_contains_hole(&self, path: &Path, offset: u64, len: u64) -> io::Result<Option<bool>> {
        let _ = (path, offset, len);
        Ok(None)
    }
}

/// Bytes available to an unprivileged process on the filesystem backing
/// `path`, via POSIX `statvfs(3)`: `f_bavail * f_frsize`.
///
/// `f_bavail` (blocks free to non-root) is used rather than `f_bfree` (total
/// free, including the root reserve) so the figure matches what a normal write
/// can actually consume. Shared by the std and `io_uring` (libc) backends; the
/// raw `io_uring` backend uses a direct `statfs` syscall instead (no libc).
#[cfg(all(unix, feature = "std"))]
#[allow(
    clippy::unnecessary_cast,
    clippy::cast_lossless,
    reason = "statvfs field widths vary by platform (e.g. fsblkcnt_t is u32 on \
              macOS, u64 on Linux); `as u64` is the portable widening that is a \
              no-op where the field is already u64"
)]
pub(crate) fn statvfs_available_space(path: &Path) -> std::io::Result<u64> {
    use core::mem::MaybeUninit;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path contains an interior NUL byte",
        )
    })?;
    let mut buf = MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `c` is a valid NUL-terminated C string; on success (rc == 0)
    // the kernel fully initializes the `statvfs` buffer.
    #[expect(unsafe_code, reason = "statvfs FFI to read filesystem free space")]
    let rc = unsafe { libc::statvfs(c.as_ptr(), buf.as_mut_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: statvfs returned 0, so `buf` is initialized.
    #[expect(unsafe_code, reason = "read initialized statvfs fields")]
    let st = unsafe { buf.assume_init() };
    // Saturate the product so an implausible value can never wrap.
    let frsize = st.f_frsize as u64;
    let bavail = st.f_bavail as u64;
    Ok(bavail.saturating_mul(frsize))
}

/// The [`Fs::backend_id`] of every backend that resolves paths against the host
/// kernel's file system table: `StdFs` and the `io_uring` backends. Two such
/// backends can hard-link across instances because both resolve their paths
/// through the same kernel namespace.
#[cfg(any(feature = "std", all(target_os = "linux", feature = "io-uring-raw")))]
pub(crate) const KERNEL_BACKEND_ID: u64 = 0x4b45_524e_454c_5f46; // "KERNEL_F"

/// The capabilities of a Linux file system by its `statfs(2)` `f_type` magic,
/// shared by every backend that reads it. Btrfs / ZFS get the full profile;
/// XFS gets copy-on-write plus reflink (reflink is only present on
/// `reflink=1` volumes, which a clone handles by falling back to a copy).
/// `fallocate(PUNCH_HOLE)` is supported by every common local file system
/// (ext4 / xfs / btrfs / zfs / tmpfs); unknown and network mounts get the
/// conservative default, so a runtime `EOPNOTSUPP` never surprises the
/// tight-space compaction gate.
///
/// Built where a backend reads `f_type`: 64-bit `StdFs`, and the raw backend
/// on the targets whose `statfs` layout it declares.
#[cfg(all(
    target_os = "linux",
    any(
        all(feature = "std", target_pointer_width = "64"),
        all(
            feature = "io-uring-raw",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )
    )
))]
pub(crate) fn linux_fs_type_capabilities(f_type: i64) -> FsCapabilities {
    // statfs f_type magic numbers (stable kernel ABI, arch-independent).
    const BTRFS: i64 = 0x9123_683E;
    const ZFS: i64 = 0x2FC1_2FC1;
    const XFS: i64 = 0x5846_5342;
    const EXT_FAMILY: i64 = 0x0000_EF53; // ext2/3/4 share this magic
    const TMPFS: i64 = 0x0102_1994;

    match f_type {
        BTRFS | ZFS => FsCapabilities {
            per_block_integrity_on_read: true,
            background_scrub: true,
            copy_on_write: true,
            reflink: true,
            native_snapshot: true,
            punch_hole: true,
            ..FsCapabilities::default()
        },
        XFS => FsCapabilities {
            copy_on_write: true,
            reflink: true,
            punch_hole: true,
            ..FsCapabilities::default()
        },
        EXT_FAMILY | TMPFS => FsCapabilities {
            punch_hole: true,
            ..FsCapabilities::default()
        },
        _ => FsCapabilities::default(),
    }
}

/// The device id (`st_dev`) of the mount backing `path`, the
/// [`Fs::volume_id`] basis for the std and `io_uring` (libc) backends. Two
/// paths on the same mount share `st_dev` (one free-space pool); different
/// mounts have different `st_dev`. `None` if `path` cannot be stat-ed (e.g. it
/// does not exist yet) — independence is then unproven and callers combine.
#[cfg(all(unix, feature = "std"))]
pub(crate) fn unix_volume_id(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| m.dev())
}

/// Physically allocated bytes of `path` via `stat(2)`'s `st_blocks`
/// (`blocks * 512`, the POSIX-fixed block unit — unrelated to the filesystem's
/// I/O block size). Less than the logical length for a sparse / hole-punched
/// file. Shared by the std and `io_uring` (libc) backends.
///
/// A stat FAILURE is PROPAGATED as `Err`, never mapped to `None`: manifest
/// repair reads `Ok(None)` as "allocation-unaware backend" and hence "unpunched",
/// so swallowing the error on a genuinely punched file would drop its restriction
/// and expose the zeroed prefix. Every unix file has `st_blocks`, so a successful
/// stat always yields `Ok(Some(_))`.
#[cfg(all(unix, feature = "std"))]
pub(crate) fn unix_allocated_size(path: &Path) -> std::io::Result<Option<u64>> {
    use std::os::unix::fs::MetadataExt;
    // `st_blocks` is always in 512-byte units per POSIX, regardless of the
    // filesystem block size; multiply to bytes. `blocks()` is u64.
    Ok(Some(std::fs::metadata(path)?.blocks() * 512))
}

/// Streamed independent copy of `src` to `dst` through `fs`'s own [`Fs::open`].
///
/// The fallback for [`Fs::reflink_file`] on backends without O(1) reflink, and
/// the slow path a real reflink takes when the FS declines the clone (non-CoW
/// mount, cross-device). `dst` is created with `create_new`, so an existing
/// target is an error rather than a silent overwrite. The copy is fsynced so a
/// clone is durable on return.
pub(crate) fn copy_file_streamed<F: Fs + ?Sized>(fs: &F, src: &Path, dst: &Path) -> io::Result<()> {
    let mut src_file = fs.open(src, &FsOpenOptions::new().read(true))?;
    let mut dst_file = fs.open(dst, &FsOpenOptions::new().write(true).create_new(true))?;
    // Heap buffer (not a 64 KiB stack array) - keeps the cold-path clone off
    // the stack and satisfies the large-stack-array lint.
    let mut buf = vec![0u8; 64 * 1024].into_boxed_slice();

    // Run the copy in a closure so any failure leaves the original error AND
    // lets us best-effort remove the partial `dst` before propagating —
    // otherwise a mid-copy ENOSPC/EIO leaves a partial file and a retry trips
    // `create_new`'s AlreadyExists for an unrelated reason. Reads retry on
    // EINTR so a signal during the copy doesn't spuriously fail it. Mirrors
    // `checkpoint::link_or_copy_cross_fs`'s streamed-copy contract.
    let result: io::Result<()> = (|| {
        loop {
            let n = match src_file.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                #[cfg(feature = "std")]
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                #[cfg(not(feature = "std"))]
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            };
            let chunk = buf.get(..n).ok_or_else(|| {
                io::Error::other("read returned more bytes than the buffer holds")
            })?;
            dst_file.write_all(chunk)?;
        }
        dst_file.sync_all()?;
        Ok(())
    })();

    if let Err(e) = result {
        drop(dst_file);
        let _ = fs.remove_file(dst);
        return Err(e);
    }
    Ok(())
}

#[cfg(test)]
mod block_buf_tests;

#[cfg(test)]
mod read_queue_tests;

#[cfg(all(test, feature = "std"))]
mod sync_tests;

#[cfg(all(
    test,
    target_os = "linux",
    any(
        all(feature = "std", target_pointer_width = "64"),
        all(
            feature = "io-uring-raw",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )
    )
))]
mod fs_type_tests;
