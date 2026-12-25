// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::{
    MAX_SEQNO, SeqNo, SharedSequenceNumberGenerator,
    comparator::SharedComparator,
    fs::{Fs, SyncMode},
    memtable::Memtable,
    tree::sealed::SealedMemtables,
    version::{Version, VersionId, edit_log},
};

/// Removes `path`, treating an already-absent file as success — a prior crash
/// (or a racing rotation) may have removed it already.
fn remove_if_present(fs: &dyn Fs, path: &Path) -> crate::Result<()> {
    match fs.remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == crate::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Syncs, once each, the directories holding the tables `next` adds over
/// `prior`: a new table's name is durable only once its directory is, and the
/// manifest edit that names it must not outlive it. The table writers sync
/// only their files, so a transition writing N tables to one directory syncs
/// that directory once, not N times. A directory whose new tables were all
/// written into files whose entries were durable already (pooled files) is
/// not synced for them.
///
/// Under [`SyncMode::Barrier`] a folder on another device than the manifest
/// at `tree_path` is synced in full, pooled entries or not: it is the last
/// sync of the transition on that device, and a barrier orders writes on its
/// own device only, so the manifest edit on the other one could otherwise
/// outlive the tables it names.
fn sync_new_table_directories(
    prior: &Version,
    next: &Version,
    tree_path: &Path,
    manifest_fs: &dyn Fs,
    sync_mode: SyncMode,
) -> crate::Result<()> {
    let known: crate::HashSet<crate::TableId> = prior.iter_tables().map(crate::Table::id).collect();
    // Each folder holding a new table, with whether it needs a sync.
    let mut folders: Vec<(&Arc<dyn Fs>, &Path, bool)> = Vec::new();
    for table in next.iter_tables() {
        if known.contains(&table.id()) {
            continue;
        }
        let Some(folder) = table.path.parent() else {
            continue;
        };
        let needs_sync = !table.entry_durable();
        if let Some(seen) = folders
            .iter_mut()
            .find(|(fs, at, _)| Arc::ptr_eq(fs, &table.fs) && *at == folder)
        {
            seen.2 |= needs_sync;
        } else {
            folders.push((&table.fs, folder, needs_sync));
        }
    }
    for (fs, folder, needs_sync) in folders {
        let flushes_device =
            sync_mode == SyncMode::Barrier && !same_device(&**fs, folder, manifest_fs, tree_path);
        if flushes_device {
            crate::file::fsync_directory(folder, &**fs, SyncMode::Full)?;
        } else if needs_sync {
            crate::file::fsync_directory(folder, &**fs, sync_mode)?;
        }
    }
    Ok(())
}

/// Whether `path` on `fs` and `other` on `other_fs` provably lie on one
/// device; a backend that cannot tell answers no.
fn same_device(fs: &dyn Fs, path: &Path, other_fs: &dyn Fs, other: &Path) -> bool {
    matches!(
        (fs.volume_id(path), other_fs.volume_id(other)),
        (Some(a), Some(b)) if a == b
    )
}

/// The folder whose device a sync of `target` reaches.
fn device_folder<'a>(target: &crate::fs::SyncTarget<'a>) -> &'a Path {
    match *target {
        crate::fs::SyncTarget::Folder { path, .. } => path,
        crate::fs::SyncTarget::FileData { path, .. }
        | crate::fs::SyncTarget::OpenFile { path, .. } => crate::file::entry_directory(path),
    }
}

/// The device of each sync in `syncs`, by its place, as its backend tells it.
fn device_volumes(syncs: &[(&Arc<dyn Fs>, crate::fs::SyncTarget<'_>)]) -> Vec<Option<u64>> {
    syncs
        .iter()
        .map(|(fs, target)| fs.volume_id(device_folder(target)))
        .collect()
}

/// Whether the sync at `at` in `syncs` went to the device the sync at `of`
/// went to, as [`flush_other_devices`] grouped them with `volumes`. The
/// devices asked before the flush: a device whose flush failed may no longer
/// tell its id, which would leave a file on it out of the failure.
fn same_flushed_device(
    syncs: &[(&Arc<dyn Fs>, crate::fs::SyncTarget<'_>)],
    volumes: &[Option<u64>],
    at: usize,
    of: usize,
) -> bool {
    let (Some((fs, target)), Some((of_fs, of_target))) = (syncs.get(at), syncs.get(of)) else {
        return false;
    };
    let (folder, of_folder) = (device_folder(target), device_folder(of_target));
    let volume = volumes.get(at).copied().flatten();
    Arc::ptr_eq(fs, of_fs)
        && (volume.is_some() && volume == volumes.get(of).copied().flatten() || folder == of_folder)
}

/// Flushes, once each, every device `syncs` reached that is not provably the
/// one `step` lies on: barrier syncs there are ordered apart from `step`'s
/// device, so the write `step` makes next could outlast them. A device whose
/// id a backend cannot tell is flushed per folder.
///
/// # Errors
///
/// The error of a flush, with the index in `syncs` of the sync whose device
/// it was, and whether the flush began (see [`Fs::sync_device_noting`]): every
/// sync to a device whose flush began and failed is unproven, while one that
/// never began left them to a later flush.
pub(crate) fn flush_other_devices(
    syncs: &[(&Arc<dyn Fs>, crate::fs::SyncTarget<'_>)],
    step: (&dyn Fs, &Path),
) -> Result<(), (crate::io::Error, usize, bool)> {
    flush_devices_of(syncs, &device_volumes(syncs), step)
}

/// [`flush_other_devices`], with the device of each sync in `volumes`.
fn flush_devices_of(
    syncs: &[(&Arc<dyn Fs>, crate::fs::SyncTarget<'_>)],
    volumes: &[Option<u64>],
    (step_fs, step_path): (&dyn Fs, &Path),
) -> Result<(), (crate::io::Error, usize, bool)> {
    let step_volume = step_fs.volume_id(step_path);
    let mut flushed: Vec<(&Arc<dyn Fs>, Option<u64>, &Path)> = Vec::new();
    for (at, (fs, target)) in syncs.iter().enumerate() {
        let folder = device_folder(target);
        let volume = volumes.get(at).copied().flatten();
        if volume.is_some() && volume == step_volume {
            continue;
        }
        if flushed.iter().any(|&(on, known, seen)| {
            Arc::ptr_eq(on, fs) && (volume.is_some() && known == volume || seen == folder)
        }) {
            continue;
        }
        fs.sync_device_noting(folder)
            .map_err(|(error, began)| (error, at, began))?;
        flushed.push((fs, volume, folder));
    }
    Ok(())
}

/// The sync mode the manifest edit from `prior` to `next` is persisted with.
/// Under [`SyncMode::Barrier`] an edit that drops a table or a blob file on
/// another device than the manifest at `tree_path`, or narrows one there (a
/// table's restriction, a blob file's live data start), is synced in full: the
/// file is removed or its consumed prefix punched once the edit is installed,
/// and a barrier on the manifest's device would not keep that change from
/// reaching the file's own device first. The same holds for `kept_outputs`,
/// outputs of an install of unknown outcome that the rotation this edit makes
/// removes, and for `retained`, the tables and blob files deferred merges
/// consumed that the edit lets go of.
fn manifest_sync_mode(
    prior: &Version,
    next: &Version,
    kept_outputs: &[crate::compaction::output_ledger::KeptOutputs],
    retained: (&[crate::Table], &[crate::vlog::BlobFile]),
    tree_path: &Path,
    manifest_fs: &dyn Fs,
    sync_mode: SyncMode,
) -> SyncMode {
    if sync_mode != SyncMode::Barrier {
        return sync_mode;
    }
    let elsewhere = |fs: &dyn Fs, path: &Path| {
        path.parent()
            .is_none_or(|folder| !same_device(fs, folder, manifest_fs, tree_path))
    };
    let kept: crate::HashMap<crate::TableId, Option<&crate::UserKey>> = next
        .iter_tables()
        .map(|table| (table.id(), table.restrict_lower_bound()))
        .collect();
    let mutates_table_elsewhere = prior.iter_tables().any(|table| {
        kept.get(&table.id())
            .is_none_or(|&bound| bound != table.restrict_lower_bound())
            && elsewhere(&*table.fs, &table.path)
    });
    let mutates_blob_file_elsewhere = || {
        prior.blob_files.iter().any(|blob_file| {
            next.blob_files
                .get(blob_file.id())
                .is_none_or(|kept| kept.live_data_start() != blob_file.live_data_start())
                && elsewhere(&*blob_file.0.fs, &blob_file.0.path)
        })
    };
    let removes_kept_elsewhere = || {
        kept_outputs
            .iter()
            .flat_map(crate::compaction::output_ledger::KeptOutputs::files)
            .any(|(file_fs, path)| elsewhere(file_fs, path))
    };
    let releases_retained_elsewhere = || {
        retained
            .0
            .iter()
            .any(|table| elsewhere(&*table.fs, &table.path))
            || retained
                .1
                .iter()
                .any(|blob_file| elsewhere(&*blob_file.0.fs, &blob_file.0.path))
    };
    if mutates_table_elsewhere
        || mutates_blob_file_elsewhere()
        || removes_kept_elsewhere()
        || releases_retained_elsewhere()
    {
        SyncMode::Full
    } else {
        sync_mode
    }
}

use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
#[cfg(feature = "std")]
use arc_swap::ArcSwap;

use crate::path::Path;

/// A file a deferred flush or compaction wrote and no sync has made durable
/// yet, with what it was written for: the install that persists the version
/// naming it syncs it first. Held only until that install, or until an
/// install stops naming it, so holding it keeps no file on disk longer.
#[derive(Clone)]
pub(crate) enum UnsyncedFile {
    /// A table.
    Table(crate::Table, crate::fs::WriteOrigin),
    /// A blob file.
    Blob(crate::vlog::BlobFile, crate::fs::WriteOrigin),
}

/// Whether a tree's backend syncs files one at a time
/// ([`FsCapabilities::serial_syncs`](crate::fs::FsCapabilities::serial_syncs)),
/// asked once, of the tree's own folder, and read without a lock after: the
/// backend does not change under a tree. A level routed to a mount that
/// answers otherwise is synced as the tree folder's mount asks, which changes
/// how fast the syncs go, not what they make durable.
#[derive(Default)]
pub(crate) struct SerialSyncs(once_cell::race::OnceBool);

impl SerialSyncs {
    /// The answer, asked of `fs` at `tree_path` the first time.
    pub(crate) fn get(&self, fs: &dyn Fs, tree_path: &Path) -> bool {
        self.0
            .get_or_init(|| fs.capabilities(tree_path).serial_syncs)
    }
}

/// What the install that syncs a file a flush wrote has of it.
#[derive(Clone, Copy)]
pub(crate) enum Written<'a> {
    /// Nothing: the file closed unsynced and is synced through a new handle.
    Closed,
    /// The handle it was written through, kept open for its sync.
    Open(&'a dyn crate::fs::FsFile),
    /// Its data, synced through that handle before it closed.
    Synced,
}

/// The syncs a barrier makes, worked out before any begins: each target with
/// the backend it goes to, the files first, and whether its data was synced
/// already (it keeps its place, and is not synced again).
pub(crate) struct SyncPlan<'a> {
    syncs: Vec<(&'a Arc<dyn Fs>, crate::fs::SyncTarget<'a>)>,
    presynced: Vec<bool>,
}

/// A file a flush or a compaction wrote, borrowed: what syncing it takes,
/// with what the install has of it and what it was written for, as the open
/// that syncs it names it.
#[derive(Clone, Copy)]
pub(crate) enum FlushFile<'a> {
    /// A table.
    Table(&'a crate::Table, Written<'a>, crate::fs::WriteOrigin),
    /// A blob file.
    Blob(
        &'a crate::vlog::BlobFile,
        Written<'a>,
        crate::fs::WriteOrigin,
    ),
}

impl<'a> FlushFile<'a> {
    /// The file's backend and path.
    fn location(self) -> (&'a Arc<dyn Fs>, &'a Path) {
        match self {
            Self::Table(table, ..) => (&table.fs, &table.path),
            Self::Blob(blob_file, ..) => (&blob_file.0.fs, &blob_file.0.path),
        }
    }

    /// What the file was written for, as the open that syncs it names it.
    const fn origin(self) -> crate::fs::WriteOrigin {
        match self {
            Self::Table(_, _, origin) | Self::Blob(_, _, origin) => origin,
        }
    }

    /// What the install has of the file.
    const fn written(self) -> Written<'a> {
        match self {
            Self::Table(_, written, _) | Self::Blob(_, written, _) => written,
        }
    }
}

impl UnsyncedFile {
    /// The file, borrowed: a deferred install keeps no handle open for the
    /// persist that syncs it, which may come much later.
    pub(crate) const fn as_flush_file(&self) -> FlushFile<'_> {
        match self {
            Self::Table(table, origin) => FlushFile::Table(table, Written::Closed, *origin),
            Self::Blob(blob_file, origin) => FlushFile::Blob(blob_file, Written::Closed, *origin),
        }
    }

    /// Whether a sync of the file failed, locked across each sync of it
    /// (see `table::Inner::sync_failed`).
    fn sync_failed(&self) -> &crate::table::SyncFailed {
        match self {
            Self::Table(table, _) => &table.sync_failed,
            Self::Blob(blob_file, _) => &blob_file.0.sync_failed,
        }
    }

    /// The order the sync locks of several files are taken in, the same for
    /// every barrier, so two holding some of the same files never wait on
    /// each other.
    fn lock_order(&self) -> (bool, u64) {
        match self {
            Self::Table(table, _) => (false, table.id()),
            Self::Blob(blob_file, _) => (true, blob_file.id()),
        }
    }

    /// Whether `other` is the same file.
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Table(a, _), Self::Table(b, _)) => a.id() == b.id(),
            (Self::Blob(a, _), Self::Blob(b, _)) => a.id() == b.id(),
            _ => false,
        }
    }

    /// Whether a version naming the tables `tables` and its blob files still
    /// names the file.
    fn named_by(&self, tables: &crate::HashSet<crate::TableId>, version: &Version) -> bool {
        match self {
            Self::Table(table, _) => tables.contains(&table.id()),
            Self::Blob(blob_file, _) => version.blob_files.get(blob_file.id()).is_some(),
        }
    }
}

/// Who syncs the files an install adds.
pub(crate) enum NewFiles {
    /// Their writers did, before the install, which writes the manifest.
    Synced,
    /// None yet: the version is installed in memory only, and the next
    /// install that persists, or [`SuperVersions::persist_current`], syncs
    /// them and writes it to the manifest (a flush under
    /// [`FlushDurability::Deferred`](crate::config::FlushDurability::Deferred),
    /// a move under
    /// [`CompactionDurability::Deferred`](crate::config::CompactionDurability::Deferred)).
    /// The version only adds files to the one it replaces.
    Deferred(Vec<UnsyncedFile>),
    /// As [`Self::Deferred`], for a version that also stops naming files
    /// (a merge under
    /// [`CompactionDurability::Deferred`](crate::config::CompactionDurability::Deferred)):
    /// what the persist would still need of them is kept until it.
    DeferredReplacing(Vec<UnsyncedFile>),
    /// Their writers did, and the files describe themselves: the version is
    /// installed in memory only, and the next install that persists writes
    /// it to the manifest, while an open until then finds the files by their
    /// own description (a synced flush, see [`super::FlushSeqs`]).
    SelfDescribed,
}

/// A super version is a point-in-time snapshot of memtables and a [`Version`] (list of disk files)
#[derive(Clone)]
pub struct SuperVersion {
    /// Active memtable that is being written to
    #[doc(hidden)]
    pub active_memtable: Arc<Memtable>,

    /// Frozen memtables that are being flushed
    pub(crate) sealed_memtables: Arc<SealedMemtables>,

    /// Current tree version
    pub(crate) version: Version,

    pub(crate) seqno: SeqNo,
}

/// The [`SuperVersion`] one point read runs against.
///
/// A point read does not need its own copy of the snapshot: every snapshot
/// above the retention floor is served by the current version, and holding the
/// mirror's `arc-swap` load guard keeps it alive without the history lock or a
/// clone (three `Arc` bumps per call).
///
/// The guard is short-lived by design: held across a long scan it would delay
/// the mirror's writers, so iterators keep cloning, and so does a read a
/// caller suspends for as long as it likes. The mirror needs `arc-swap`, so
/// under no-std a read always clones the current version out of the locked
/// history.
pub(crate) enum SnapshotRef {
    /// The current snapshot, pinned by the mirror's load guard.
    #[cfg(feature = "std")]
    Latest(arc_swap::Guard<Arc<SuperVersion>>),
    /// A snapshot of the read's own.
    Owned(SuperVersion),
}

impl core::ops::Deref for SnapshotRef {
    type Target = SuperVersion;

    fn deref(&self) -> &SuperVersion {
        match self {
            #[cfg(feature = "std")]
            Self::Latest(guard) => guard,
            Self::Owned(version) => version,
        }
    }
}

/// What an installed version does to the snapshots older than it, which is
/// what decides whether the install raises the persisted retention floor
/// (see [`Version::retention_floor`]).
///
/// The floor is the read boundary, live and after a reopen alike: every
/// snapshot above it is answered from the latest version, so an install that
/// loses what an older snapshot read has to raise it, or that snapshot would be
/// answered from data that is gone.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RetentionEffect {
    /// Every snapshot the prior version served stays servable after a
    /// reopen: the install only adds or moves data (flush, ingest, trivial
    /// move, checksum refresh, blob relocation).
    Keep,
    /// The install ran MVCC garbage collection below this watermark: versions
    /// a snapshot below it depended on may have been dropped, so after a
    /// reopen every snapshot below the watermark (capped at the install's own
    /// seqno) is unservable. `0` means no GC ran and is the same as
    /// [`Self::Keep`].
    GcBelow(SeqNo),
    /// The install physically removes or rewrites user-visible data
    /// regardless of any watermark (a `clear`, a table drop, a compaction
    /// whose filter transformed rows): every snapshot at or below the
    /// install's own seqno is unservable after a reopen.
    DropsData,
}

impl RetentionEffect {
    /// The watermark a flush or a compaction asked for `watermark` collects
    /// under: a watermark of 1 collects nothing.
    ///
    /// It could only collect records at seqno 0, which would leave the floor
    /// at 0, the floor of a tree that lost nothing: a question about the
    /// history since 0 would then be answered from what is left of it. Nor can
    /// the floor be 1 instead, since snapshot 1, which reads the folded
    /// records, is still served. A higher watermark collects them later.
    pub(crate) fn recordable_watermark(watermark: SeqNo) -> SeqNo {
        if watermark == 1 { 0 } else { watermark }
    }

    /// What an install owes older snapshots, from what its run actually did.
    ///
    /// Every install that runs a merge stream derives its effect here rather
    /// than restating the rule: a flush and a compaction disagreeing about it
    /// is how a floor came to promise data the output no longer held.
    ///
    /// `collected_below_watermark` says the run lost or rewrote a version
    /// because of `watermark`. Deriving the effect from the watermark at all
    /// rests on an invariant the callers uphold: everything they report
    /// happens STRICTLY BELOW the watermark. (The floor this yields is safe,
    /// not tight: the report is one boolean with no seqno in it, so a run that
    /// collected at seqno 10 under a watermark of 100 still refuses up to the
    /// cap. Refusing more than was lost costs an error; refusing less would
    /// answer from data that is gone.) The fold, merge
    /// resolution, weak-delete annihilation and bottom-level eviction are each
    /// gated on the head's own seqno; applied range tombstones are strictly
    /// below it and so are the entries they cover; bottommost seqno zeroing
    /// rewrites only below it. A run that reports a loss at or above the
    /// watermark would break that and needs `DropsData`, not this.
    ///
    /// A user compaction filter is the one thing that acts regardless of any
    /// watermark, since a removal at watermark 0 still drops the row, so its
    /// verdict outranks everything else.
    pub(crate) fn of_run(
        filter_transformed: bool,
        collected_below_watermark: bool,
        watermark: SeqNo,
    ) -> Self {
        if filter_transformed {
            Self::DropsData
        } else if collected_below_watermark {
            Self::GcBelow(watermark)
        } else {
            Self::Keep
        }
    }
}

/// The tree's current [`SuperVersion`], and the manifest persistence that
/// installs its successors.
///
/// Only the latest version is kept. Every snapshot above the retention floor
/// is answered from it, since the compaction folds keep every key version such
/// a snapshot reads and every loss they report raises the floor; an older
/// version is needed only by a reader that already resolved it, and that
/// reader holds its own clone, which keeps its tables on disk until it drops.
pub struct SuperVersions {
    current: SuperVersion,

    /// The version the manifest on disk holds: `current`'s, unless deferred
    /// flushes installed versions after it in memory only. Every install
    /// that persists writes the change from this one.
    persisted: Version,

    /// The files deferred flushes wrote since the last persist and no sync
    /// has made durable: the persist that next names them syncs them first.
    unsynced: Vec<UnsyncedFile>,

    /// Tables a deferred merge consumed that no manifest names and that are
    /// durable all the same: a synced flush's, which an open installs from
    /// their own description. Kept until the next persist writes a manifest
    /// that supersedes them, so a power loss before it still finds them.
    retained_tables: Vec<crate::Table>,

    /// The blob files of [`Self::retained_tables`]' flushes a deferred merge
    /// let go of, kept with them.
    retained_blobs: Vec<crate::vlog::BlobFile>,

    /// The bytes on disk the next persist lets go of: the files
    /// [`Self::persisted`] names and the current version does not (the
    /// inputs of deferred merges), and the retained ones. Shared with the
    /// tree's metrics (see `with_held`).
    held: Arc<portable_atomic::AtomicU64>,

    /// Stable comparator identity persisted in every version file.
    comparator_name: Arc<str>,

    /// Durability level (`Config::sync_mode`) applied to every manifest /
    /// version persist this history performs. Immutable for the tree's life.
    sync_mode: SyncMode,

    /// Whether the backend syncs files one at a time, shared with the tree,
    /// which reads it without this history's lock.
    serial_syncs: Arc<SerialSyncs>,

    /// The tree's synced-flush numbers: every manifest this history writes
    /// records the highest it decides.
    flush_seqs: Arc<super::FlushSeqs>,

    /// The flush watermark the last manifest write recorded, at least: the
    /// one the open recovered until this history writes one.
    recorded_watermark: u64,

    /// Version id of the installed on-disk snapshot. Each version upgrade
    /// appends a [`VersionEdit`](crate::version::edit::VersionEdit) to the log
    /// `edits-{snapshot_id}` instead of rewriting the whole manifest; once that
    /// log grows past [`Self::log_rotate_bytes`] the next upgrade rotates —
    /// writes and installs a fresh snapshot with an empty log — and this id
    /// advances to the new snapshot's.
    snapshot_id: VersionId,

    /// Edit-log size (bytes) past which the next upgrade rotates instead of
    /// appending (`Config::manifest_log_rotate_bytes`, default 1 MiB). Immutable
    /// for the tree's life.
    log_rotate_bytes: u64,

    /// Cached size of the current `edits-{snapshot_id}` log in bytes. `None`
    /// until first measured (a recovered log may be non-empty) or after an
    /// append error left the on-disk size uncertain. Kept exact by adding each
    /// appended record's size: every install runs under the version write
    /// lock, so this history is the log's only writer. Saves an `open` +
    /// `seek` syscall pair on every flush / compaction install.
    log_bytes: Option<u64>,

    /// Whether an install failed since the last rotation that succeeded. A
    /// failed rotation may still have installed its snapshot on disk (its
    /// rename made before the failure can survive), and recovery would then
    /// replay that snapshot's log, not the current one: an edit appended to
    /// the current log would be lost. A failed append may have left its record
    /// in the log, which the next append's sync would make durable. So the
    /// next persist rotates, writing a snapshot of the whole state that
    /// supersedes either outcome.
    rotation_pending: bool,

    /// Outputs installs of unknown outcome left on disk. Holding one sets
    /// [`Self::rotation_pending`]: the next rotation that succeeds supersedes
    /// every edit that may name them, and removes them.
    kept_outputs: Vec<crate::compaction::output_ledger::KeptOutputs>,

    /// Reusable payload-assembly buffer for edit appends — the scratch
    /// `edit_log::append_edit` documents as reusable; allocating it per
    /// install defeated that.
    edit_scratch: Vec<u8>,

    /// Lock-free mirror of the current `SuperVersion`, shared with the `Tree`
    /// so a read can load it without taking the history `RwLock`. Kept in
    /// sync under the same write lock at every site that changes the current
    /// version (construction, [`append_version`](Self::append_version),
    /// [`replace_latest_version`](Self::replace_latest_version)). Recent
    /// inserts remain visible through it because they mutate the shared
    /// `active_memtable` behind a stable `Arc`; the current version only
    /// changes on rotation, flush and compaction.
    ///
    /// `std`-only: `arc-swap` is not `#![no_std]`. A no-std build (where
    /// `SuperVersions` is already std-bound for other reasons) simply does
    /// without the lock-free mirror.
    #[cfg(feature = "std")]
    latest: Arc<ArcSwap<SuperVersion>>,

    /// The current version's L0 run count, written at every publish: a writer
    /// pacing itself against L0 reads it with one load, without the history
    /// lock or a version clone, whose cache lines the readers share.
    l0_runs: Arc<crate::memtable::own_line::OwnLine<core::sync::atomic::AtomicUsize>>,

    /// What inserts hold instead of the history lock, and where they get the
    /// active memtable from: the gate's own copy, not [`Self::latest`]. Only
    /// [`Self::publish`] replaces it, through a closed gate, so no insert lands
    /// in a memtable once it is sealed; `latest` is the readers' mirror.
    #[cfg(feature = "std")]
    insert_gate: Arc<super::insert_gate::InsertGate>,

    /// The tree's filter budget, when it allocates filter memory by probe
    /// load: every version this history publishes updates the filter bytes
    /// it holds.
    filter_budget: Option<Arc<crate::filter_budget::FilterBudget>>,

    /// The blob objects installs released, for the references reads handed
    /// out before them. Reads register under this history's read lock and
    /// installs record under its write lock.
    released: Arc<crate::blob_tree::released::ReleasedObjects>,

    /// The tree's level routes, as every snapshot a rotation writes records
    /// them (see [`super::routes`]).
    routes: Vec<alloc::string::String>,

    /// Fired by an install after its seqno is taken and before the version is
    /// persisted, so a test can act inside that window.
    #[cfg(test)]
    pub(crate) before_persist: Option<Box<dyn Fn() + Send + Sync>>,
}

/// The runs `version` holds in L0.
fn l0_run_count(version: &Version) -> usize {
    version.level(0).map_or_default(|level| level.run_count())
}

impl SuperVersions {
    /// Builds the in-memory version history. `snapshot_id` is the version id of
    /// the installed on-disk snapshot, whose log the persist that installed it
    /// made durable by name: `version.id()`, since a create and an open both
    /// install the version they start from.
    ///
    /// The seed version's seqno is the recovered
    /// [`retention_floor`](Version::retention_floor), below which the data a
    /// snapshot saw may be gone (`0` on a fresh create).
    pub(crate) fn new(
        version: Version,
        comparator: &SharedComparator,
        sync_mode: SyncMode,
        snapshot_id: VersionId,
        log_rotate_bytes: u64,
        flush_seqs: Arc<super::FlushSeqs>,
    ) -> Self {
        let comparator_name: Arc<str> = comparator.name().into();

        let initial = SuperVersion {
            active_memtable: Arc::new(Memtable::new(0, comparator.clone())),
            sealed_memtables: Arc::default(),
            seqno: version.retention_floor(),
            version: version.clone(),
        };

        Self {
            l0_runs: Arc::new(crate::memtable::own_line::OwnLine(
                core::sync::atomic::AtomicUsize::new(l0_run_count(&initial.version)),
            )),
            #[cfg(feature = "std")]
            latest: Arc::new(ArcSwap::from_pointee(initial.clone())),
            #[cfg(feature = "std")]
            insert_gate: Arc::new(super::insert_gate::InsertGate::new(Arc::clone(
                &initial.active_memtable,
            ))),
            current: initial,
            persisted: version,
            unsynced: Vec::new(),
            retained_tables: Vec::new(),
            retained_blobs: Vec::new(),
            held: Arc::default(),
            comparator_name,
            sync_mode,
            serial_syncs: Arc::default(),
            // The numbers start after the watermark the installed snapshot
            // records, and no flush has taken one yet.
            recorded_watermark: flush_seqs.decided(),
            flush_seqs,
            snapshot_id,
            log_rotate_bytes,
            log_bytes: None,
            rotation_pending: false,
            kept_outputs: Vec::new(),
            edit_scratch: Vec::new(),
            filter_budget: None,
            released: Arc::default(),
            routes: Vec::new(),
            #[cfg(test)]
            before_persist: None,
        }
    }

    /// Records `routes`, the tree's level routes as [`super::routes::of`]
    /// names them, in every snapshot a rotation writes.
    #[must_use]
    pub(crate) fn with_routes(mut self, routes: Vec<alloc::string::String>) -> Self {
        self.routes = routes;
        self
    }

    /// Appends the edit a clean close writes once every flush is in the
    /// manifest: an open whose log ends with it finds no flush beyond what the
    /// manifest names (see [`super::routes`]). Nothing when the current
    /// version is not the persisted one, or a rotation is due (the log may end
    /// in a torn record): that close is not clean. Nothing either for a tree
    /// whose snapshots record no level route, unless a flush failed since the
    /// last manifest write: the mark only lets the next open skip the check
    /// of those routes, which passes with none, and its sync would be a
    /// close's only one. A failed flush still needs the edit's watermark: a
    /// whole table of it that could not be removed is taken in by an open
    /// until a manifest decides it. Unsynced the edit is no option: a torn
    /// mark fails an open under the default recovery mode.
    ///
    /// # Errors
    ///
    /// The error of the append; the close then reads as unclean, which only
    /// makes the next open check its routes.
    pub(crate) fn record_clean_close(
        &mut self,
        tree_path: &Path,
        fs: &dyn Fs,
    ) -> crate::Result<()> {
        if (self.routes.is_empty() && !self.flush_seqs.failed_above(self.recorded_watermark))
            || self.persisted.id() != self.current.version.id()
            || self.rotation_pending
        {
            return Ok(());
        }
        let decided = self.flush_seqs.decided();
        let persisted = &self.persisted;
        let mut edit = persisted.diff(persisted)?;
        edit.flush_watermark = Some(decided);
        edit.retention_floor = Some(persisted.retention_floor());
        edit.dicts = Some(persisted.dicts().to_vec());
        edit.clean_close = true;
        let log_path = edit_log::log_path(tree_path, self.snapshot_id);
        match edit_log::append_edit(fs, &log_path, &edit, &mut self.edit_scratch, self.sync_mode) {
            Ok(Some(appended)) => {
                if let Some(bytes) = &mut self.log_bytes {
                    *bytes += appended;
                }
                self.recorded_watermark = decided;
                Ok(())
            }
            // An edit with no change always fits a record.
            Ok(None) => Ok(()),
            Err(e) => {
                self.log_bytes = None;
                self.rotation_pending = true;
                Err(e)
            }
        }
    }

    /// The blob objects installs released, for the references reads handed
    /// out before them (see [`crate::blob_tree::released`]).
    pub(crate) fn released(&self) -> &Arc<crate::blob_tree::released::ReleasedObjects> {
        &self.released
    }

    /// Holds `kept`, the outputs of a flush or compaction whose install had an
    /// unknown outcome, until a rotation removes them, whichever install
    /// makes it.
    ///
    /// The next install rotates even when another one rotated since the
    /// failure: only a rotation that counts these files syncs its snapshot in
    /// full when they lie on another device than the manifest, so their
    /// removal cannot reach that device before the snapshot superseding the
    /// failed edit is durable.
    ///
    /// The removal runs under the history's lock. It is rare, after a failed
    /// install only, and what it takes (the descriptor cache, the space pool)
    /// never waits on the history.
    pub(crate) fn keep_outputs(&mut self, kept: crate::compaction::output_ledger::KeptOutputs) {
        self.rotation_pending = true;
        self.kept_outputs.push(kept);
    }

    /// Makes every version this history publishes, the current one first,
    /// update `budget`'s held filter bytes.
    #[must_use]
    pub(crate) fn with_filter_budget(
        mut self,
        budget: Arc<crate::filter_budget::FilterBudget>,
    ) -> Self {
        budget.publish(&self.current.version);
        self.filter_budget = Some(budget);
        self
    }

    /// Modifies the level manifest atomically.
    ///
    /// The function accepts a transition function that receives the current version
    /// and returns a new version.
    ///
    /// The function takes care of persisting the version changes on disk.
    /// `retention` names what the install does to older snapshots; a GC
    /// compaction or a data drop raises the persisted retention floor with
    /// the same version edit (see [`RetentionEffect`]).
    // Takes &SharedSequenceNumberGenerator (not &dyn SequenceNumberGenerator)
    // because Config stores Arc<dyn ...> and all callers already have that type.
    #[expect(
        clippy::too_many_arguments,
        reason = "version upgrade threads tree_path, mutator closure, two seqno gens, fs, \
                  runtime, encryption, retention effect: every parameter is load-bearing \
                  per the manifest-persist contract"
    )]
    pub(crate) fn upgrade_version<F: FnOnce(&SuperVersion) -> crate::Result<SuperVersion>>(
        &mut self,
        tree_path: &Path,
        f: F,
        seqno: &SharedSequenceNumberGenerator,
        visible_seqno: &SharedSequenceNumberGenerator,
        fs: &dyn Fs,
        runtime: Arc<crate::runtime_config::RuntimeConfig>,
        encryption: Option<Arc<dyn crate::encryption::EncryptionProvider>>,
        retention: RetentionEffect,
    ) -> crate::Result<()> {
        self.install(
            tree_path,
            f,
            || seqno.next(),
            visible_seqno,
            fs,
            runtime,
            encryption,
            retention,
            NewFiles::Synced,
        )
    }

    /// Like `upgrade_version`, but takes an already-allocated sequence number,
    /// and publishes it: the install of an ingestion that adds to the tree,
    /// whose tables are recovered with the same seqno.
    ///
    /// The ingested rows are a write the engine makes at a seqno it took
    /// itself, which no caller can publish for it, so the visible seqno is
    /// moved past that seqno here. A write in flight across the ingestion is
    /// published with it, as across an install that drops data.
    #[expect(
        clippy::too_many_arguments,
        reason = "version upgrade with pre-allocated seqno: tree_path, mutator, seqno, \
                  visible_seqno, fs, runtime, encryption, retention effect; same \
                  load-bearing surface as the auto-allocating sibling above"
    )]
    pub(crate) fn upgrade_version_with_seqno<
        F: FnOnce(&SuperVersion) -> crate::Result<SuperVersion>,
    >(
        &mut self,
        tree_path: &Path,
        f: F,
        seqno: SeqNo,
        visible_seqno: &SharedSequenceNumberGenerator,
        fs: &dyn Fs,
        runtime: Arc<crate::runtime_config::RuntimeConfig>,
        encryption: Option<Arc<dyn crate::encryption::EncryptionProvider>>,
        retention: RetentionEffect,
    ) -> crate::Result<()> {
        self.install(
            tree_path,
            f,
            || seqno,
            visible_seqno,
            fs,
            runtime,
            encryption,
            retention,
            NewFiles::Synced,
        )?;
        visible_seqno.fetch_max(seqno.saturating_add(1).min(MAX_SEQNO));
        Ok(())
    }

    /// Like `upgrade_version`, with `files` saying who syncs the files the
    /// new version adds (see [`NewFiles`]).
    #[expect(
        clippy::too_many_arguments,
        reason = "the same load-bearing surface as `upgrade_version`, plus the new files"
    )]
    pub(crate) fn upgrade_version_adding<
        F: FnOnce(&SuperVersion) -> crate::Result<SuperVersion>,
    >(
        &mut self,
        tree_path: &Path,
        f: F,
        seqno: &SharedSequenceNumberGenerator,
        visible_seqno: &SharedSequenceNumberGenerator,
        fs: &dyn Fs,
        runtime: Arc<crate::runtime_config::RuntimeConfig>,
        encryption: Option<Arc<dyn crate::encryption::EncryptionProvider>>,
        retention: RetentionEffect,
        files: NewFiles,
    ) -> crate::Result<()> {
        self.install(
            tree_path,
            f,
            || seqno.next(),
            visible_seqno,
            fs,
            runtime,
            encryption,
            retention,
            files,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the install's own surface: see `upgrade_version_with_seqno`"
    )]
    fn install<F: FnOnce(&SuperVersion) -> crate::Result<SuperVersion>>(
        &mut self,
        tree_path: &Path,
        f: F,
        // Taken only once the next version is known: see the insert gate below.
        seqno: impl FnOnce() -> SeqNo,
        visible_seqno: &SharedSequenceNumberGenerator,
        fs: &dyn Fs,
        runtime: Arc<crate::runtime_config::RuntimeConfig>,
        encryption: Option<Arc<dyn crate::encryption::EncryptionProvider>>,
        retention: RetentionEffect,
        files: NewFiles,
    ) -> crate::Result<()> {
        let prior = self.latest_version();
        let mut next_version = f(&prior)?;
        // A version that replaces the active memtable takes its seqno with the
        // insert gate closed, and keeps it closed until it is published: an
        // insert either took its seqno before (it is in the replaced memtable,
        // covered by this install) or waits and lands in the new one. Open,
        // an insert with a later seqno could land in the replaced memtable
        // and be dropped with it, above the floor a clear raises. The `Arc`
        // clone lets the guard outlive the `&mut self` persist below.
        #[cfg(feature = "std")]
        let gate = (!Arc::ptr_eq(&prior.active_memtable, &next_version.active_memtable))
            .then(|| Arc::clone(&self.insert_gate));
        #[cfg(feature = "std")]
        let closed = gate.as_deref().map(super::insert_gate::InsertGate::close);
        // Install seqnos are non-decreasing. The counter is caller-owned, and a
        // deployment that reopens with it reset would otherwise install below
        // the current version: a drop or a filtering compaction there raises
        // the floor only to that smaller seqno, leaving snapshots above it
        // answered by the current version without the rows it removed. Under
        // the seqno contract (monotone counter) this clamp is a no-op.
        let seqno = seqno().max(prior.seqno);
        // Every install is a transition to a new id. A rotation persists the
        // installed version as a fresh `v{id}` snapshot, created exclusively,
        // so one under the prior id would fail on the snapshot that id names.
        debug_assert!(
            next_version.version.id() > prior.version.id(),
            "an install must advance the version id ({} -> {})",
            prior.version.id(),
            next_version.version.id(),
        );
        // A checkpoint carries only the dictionaries a version registers, so a
        // file naming one the version does not register would travel without it.
        debug_assert!(
            next_version
                .version
                .referenced_dicts()
                .iter()
                .all(|id| next_version.version.dicts().contains(id)),
            "every dictionary a file references is registered ({:?} of {:?})",
            next_version.version.referenced_dicts(),
            next_version.version.dicts(),
        );
        next_version.seqno = seqno;
        log::trace!("Next version seqno={}", next_version.seqno);

        // Raise the persisted retention floor for an install that discards
        // what older snapshots saw; it rides in the same version edit, so a
        // crash cannot separate the data loss from the boundary that records
        // it. A GC watermark `w` invalidates every snapshot below `w`, i.e.
        // the floor (highest unservable snapshot) is `w - 1`; a data drop
        // invalidates everything up to and including the install itself.
        //
        // Neither exceeds the install's own seqno: a snapshot taken after the
        // install (any seqno above it, since the counter is monotone) sees the
        // installed, complete data. A watermark far above the counter, such
        // as `SeqNo::MAX` to collect all existing history, must therefore not
        // push the floor past the install, or every snapshot the counter can
        // still hand out would be refused after a reopen.
        let floor = match retention {
            RetentionEffect::Keep | RetentionEffect::GcBelow(0) => None,
            RetentionEffect::GcBelow(watermark) => Some((watermark - 1).min(seqno)),
            RetentionEffect::DropsData => Some(seqno),
        };
        if let Some(floor) = floor {
            next_version.version.set_retention_floor(floor);
        }

        #[cfg(test)]
        if let Some(hook) = &self.before_persist {
            hook();
        }
        match files {
            // A failed install may have left a torn record at the end of the
            // edit log, which an open in the default recovery mode refuses the
            // store over: the install persists past it, as below.
            NewFiles::Deferred(files) | NewFiles::DeferredReplacing(files)
                if self.rotation_pending =>
            {
                // The files are this install's to sync; an install that fails
                // publishes nothing, and its writer removes them, so they come
                // off the list again rather than reach a later persist.
                let before = self.unsynced.len();
                self.unsynced.extend(files);
                if let Err(e) =
                    self.persist_version(tree_path, &next_version.version, fs, runtime, encryption)
                {
                    self.unsynced.truncate(before);
                    return Err(e);
                }
            }
            // The floor rides in the version too: lost with it in a crash,
            // together with the flush or compaction whose collection raised
            // it. A version that only adds files lets go of nothing, and
            // holds what the one before it held.
            NewFiles::Deferred(files) => self.unsynced.extend(files),
            NewFiles::DeferredReplacing(files) => {
                self.defer_replacing(&next_version.version, files)?;
            }
            // An append that failed may have left a torn record at the end of
            // the edit log, which an open in the default recovery mode refuses
            // the store over: the flush rotates past it before it returns, as
            // a manifest-writing install would.
            NewFiles::SelfDescribed if self.rotation_pending => {
                self.persist_version(tree_path, &next_version.version, fs, runtime, encryption)?;
            }
            // The floor rides in the tables' description as well, which an
            // open reads back with them.
            NewFiles::SelfDescribed => {}
            NewFiles::Synced => {
                self.persist_version(tree_path, &next_version.version, fs, runtime, encryption)?;
            }
        }
        self.publish(
            next_version,
            #[cfg(feature = "std")]
            closed.as_ref(),
        );
        #[cfg(feature = "std")]
        drop(closed);

        // The visible seqno is the caller's to advance: it publishes a write
        // once every part of it is applied, and a snapshot at the visible
        // seqno then reads the whole write or none of it. An install that
        // keeps the tree's content needs no publication, since the current
        // version serves every snapshot above the floor; advancing the visible
        // seqno to its own, taken after a write still being applied took its
        // seqno, would publish the part of that write already applied.
        //
        // An install that raises the floor is another matter: a snapshot at
        // or below the floor is refused, so the visible seqno is moved past
        // the floor when the floor reaches it. A drop (a clear, a replacing
        // ingestion, a dropped range) always does, and so publishes with it a
        // write in flight across it; a collection does only under a watermark
        // above the visible seqno, which the caller chose.
        if let Some(floor) = floor {
            // The floor is an install seqno at most, below the reserved range.
            visible_seqno.fetch_max(floor.saturating_add(1).min(MAX_SEQNO));
        }

        Ok(())
    }

    /// Makes `next` the version on disk: the files deferred flushes left
    /// unsynced that it still names are synced, then the folders of the
    /// tables it adds over the persisted version, then the change from that
    /// version is written. A file a deferred flush wrote and `next` no longer
    /// names (a compaction consumed it) never reaches the manifest and is not
    /// synced.
    fn persist_version(
        &mut self,
        tree_path: &Path,
        next: &Version,
        fs: &dyn Fs,
        runtime: Arc<crate::runtime_config::RuntimeConfig>,
        encryption: Option<Arc<dyn crate::encryption::EncryptionProvider>>,
    ) -> crate::Result<()> {
        let persisted = self.persisted.clone();
        if !self.unsynced.is_empty() {
            let schedule = runtime
                .io
                .sync_schedule(false, self.serial_syncs.get(fs, tree_path));
            // Kept until the persist succeeds. A file whose sync failed fails
            // every later persist naming it (see `Self::sync_unsynced`).
            Self::sync_unsynced(
                &self.unsynced_named_by(next),
                self.sync_mode,
                schedule,
                (fs, tree_path),
            )?;
        }
        sync_new_table_directories(&persisted, next, tree_path, fs, self.sync_mode)?;
        // Outputs are kept only while the next persist rotates, which removes
        // them. What the install retires is judged against the version in
        // memory and against the manifest's: a self-described flush's files
        // are named by no manifest yet, and durable all the same, while the
        // inputs of a deferred compaction are named only by the manifest, and
        // go once this edit replaces it, as the retained synced flushes such a
        // compaction consumed do. No removal may reach its device before this
        // edit does.
        let manifest_mode = [&self.current.version, &persisted]
            .into_iter()
            .map(|prior| {
                manifest_sync_mode(
                    prior,
                    next,
                    &self.kept_outputs,
                    (&self.retained_tables, &self.retained_blobs),
                    tree_path,
                    fs,
                    self.sync_mode,
                )
            })
            .find(|&mode| mode == SyncMode::Full)
            .unwrap_or(self.sync_mode);
        self.persist_change(
            tree_path,
            &persisted,
            next,
            fs,
            runtime,
            encryption,
            manifest_mode,
        )?;
        self.unsynced.clear();
        self.persisted = next.clone();
        // `next` becomes the current version too, and the manifest names
        // every flush the retained tables came from: nothing is held.
        self.retained_tables.clear();
        self.retained_blobs.clear();
        self.held.store(0, core::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// What a deferred install of `next`, a version that stops naming files
    /// of the current one, keeps and lets go of, with `files` the unsynced
    /// files it adds:
    ///
    /// - a file the persisted version names stays with it;
    /// - a file an earlier deferred install wrote and `next` no longer names
    ///   is named by no persisted version either, and goes now;
    /// - a durable file no manifest names (a synced flush's, found by an open
    ///   from its own description) is retained until the next persist, which
    ///   supersedes it.
    ///
    /// Everything is worked out before anything changes, so a failure leaves
    /// the history as it was.
    ///
    /// # Errors
    ///
    /// A stat of a held file that fails: the install is refused rather than
    /// counting less than the persist would let go of.
    fn defer_replacing(&mut self, next: &Version, files: Vec<UnsyncedFile>) -> crate::Result<()> {
        let prior = &self.current.version;
        let named: crate::HashSet<crate::TableId> =
            next.iter_tables().map(crate::Table::id).collect();
        let persisted: crate::HashSet<crate::TableId> =
            self.persisted.iter_tables().map(crate::Table::id).collect();
        let mut unsynced_tables = crate::HashSet::<crate::TableId>::default();
        let mut unsynced_blobs = crate::HashSet::<crate::vlog::BlobFileId>::default();
        for file in &self.unsynced {
            match file {
                UnsyncedFile::Table(table, _) => unsynced_tables.insert(table.id()),
                UnsyncedFile::Blob(blob_file, _) => unsynced_blobs.insert(blob_file.id()),
            };
        }
        // What this install starts to hold, the files `prior` names and `next`
        // does not: those the persisted version names stay with it, and only
        // a table that describes its flush is one an open finds without the
        // manifest (a deferred flush's table a failed barrier synced and took
        // off the unsynced list is durable data no open installs). A file an
        // earlier install already held is not in `prior`, so each is counted
        // once, and none changes size while held.
        let mut newly_held_tables: Vec<crate::Table> = Vec::new();
        let mut newly_retained_tables: Vec<crate::Table> = Vec::new();
        for table in prior
            .iter_tables()
            .filter(|table| !named.contains(&table.id()))
        {
            if persisted.contains(&table.id()) {
                newly_held_tables.push(table.clone());
            } else if table.metadata.flush.is_some() && !unsynced_tables.contains(&table.id()) {
                newly_retained_tables.push(table.clone());
            }
        }
        let mut newly_held_blobs: Vec<crate::vlog::BlobFile> = Vec::new();
        let mut newly_retained_blobs: Vec<crate::vlog::BlobFile> = Vec::new();
        for blob_file in prior
            .blob_files
            .iter()
            .filter(|blob_file| next.blob_files.get(blob_file.id()).is_none())
        {
            if self.persisted.blob_files.get(blob_file.id()).is_some() {
                newly_held_blobs.push(blob_file.clone());
            } else if !unsynced_blobs.contains(&blob_file.id()) {
                newly_retained_blobs.push(blob_file.clone());
            }
        }
        // Measured before anything changes: a stat that fails refuses the
        // install. Bounded by the disk, so the sum cannot overflow.
        let held = self.held.load(core::sync::atomic::Ordering::Acquire)
            + crate::storage_stats::files_on_disk_bytes(&newly_held_tables, &newly_held_blobs)?
            + crate::storage_stats::files_on_disk_bytes(
                &newly_retained_tables,
                &newly_retained_blobs,
            )?;
        let mut retained_tables = self.retained_tables.clone();
        retained_tables.extend(newly_retained_tables);
        let mut retained_blobs = self.retained_blobs.clone();
        retained_blobs.extend(newly_retained_blobs);
        let unsynced: Vec<UnsyncedFile> = self
            .unsynced
            .iter()
            .cloned()
            .chain(files)
            .filter(|file| file.named_by(&named, next))
            .collect();

        self.unsynced = unsynced;
        self.retained_tables = retained_tables;
        self.retained_blobs = retained_blobs;
        self.held.store(held, core::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Keeps on disk, past this history, every file the manifest on disk names
    /// and every retained one: a close whose persist failed leaves the
    /// manifest it falls back to, which an open reads with those files, while
    /// the files no manifest names are its to remove as orphaned.
    pub(crate) fn keep_what_an_open_needs(&self) {
        for table in self.persisted.iter_tables().chain(&self.retained_tables) {
            table.keep_on_drop();
        }
        for blob_file in self.persisted.blob_files.iter().chain(&self.retained_blobs) {
            blob_file.keep_on_drop();
        }
    }

    /// The bytes on disk the next persist lets go of (see `held`).
    pub(crate) fn held_bytes(&self) -> u64 {
        self.held.load(core::sync::atomic::Ordering::Acquire)
    }

    /// Returns the figure [`Self::held_bytes`] reads, for the tree and its
    /// compactions to read without this history's lock.
    pub(crate) fn held_handle(&self) -> Arc<portable_atomic::AtomicU64> {
        Arc::clone(&self.held)
    }

    /// Keeps the figure [`Self::held_bytes`] reads in `held`, which the
    /// tree's metrics report as it changes.
    #[cfg(feature = "metrics")]
    #[must_use]
    pub(crate) fn with_held(mut self, held: Arc<portable_atomic::AtomicU64>) -> Self {
        held.store(self.held_bytes(), core::sync::atomic::Ordering::Release);
        self.held = held;
        self
    }

    /// The tree's answer to whether its backend syncs files one at a time,
    /// for the tree to read without this history's lock.
    pub(crate) fn serial_syncs(&self) -> Arc<SerialSyncs> {
        Arc::clone(&self.serial_syncs)
    }

    /// Syncs `files`, each folder their blob files lie in, and `folders`
    /// (each on the backend given with it), every one once. A deferred
    /// table's folder is synced by the persist, with the folders of every
    /// table it adds (`sync_new_table_directories`).
    ///
    /// The syncs run side by side unless `schedule` says one at a time:
    /// syncs of separate files on one file system are committed together (a
    /// journaling file system folds them into one journal commit), so a
    /// barrier over many deferred flushes waits about as long as for one.
    /// Side by side, the syncs on one backend go either on threads or to it as
    /// one batch ([`Fs::sync_many`]), as `schedule` says.
    ///
    /// `step` is where the write that depends on these files goes: the
    /// tables of a self-described flush, or the manifest. Under
    /// [`SyncMode::Barrier`] a device other than its own orders its syncs
    /// apart from it, so each such device is flushed once
    /// ([`Fs::sync_device`]) before this returns.
    ///
    /// # Errors
    ///
    /// The first error of a sync, with the indices, into `files`, of each
    /// file a sync ran on and did not report synced (see
    /// [`crate::fs::SyncFailure`]).
    pub(crate) fn sync_files<'a>(
        files: impl IntoIterator<Item = FlushFile<'a>>,
        folders: &[(&'a Arc<dyn Fs>, &'a Path)],
        sync_mode: SyncMode,
        schedule: crate::io_policy::SyncSchedule,
        step: (&dyn Fs, &Path),
    ) -> Result<(), crate::fs::SyncFailure> {
        let plan = Self::plan_syncs(files, folders, sync_mode);
        Self::run_syncs(&plan, sync_mode, schedule, step)
    }

    /// The syncs [`Self::sync_files`] makes, in their order, worked out before
    /// any of them begins: working them out asks the backends about folders,
    /// which may panic, and no file's sync has begun then.
    fn plan_syncs<'a>(
        files: impl IntoIterator<Item = FlushFile<'a>>,
        folders: &[(&'a Arc<dyn Fs>, &'a Path)],
        sync_mode: SyncMode,
    ) -> SyncPlan<'a> {
        // Every sync, with the backend it goes to. A file whose data was
        // synced before it closed keeps its place, for the device flush below
        // and the indices of a failure, but is not synced again.
        let mut syncs: Vec<(&Arc<dyn Fs>, crate::fs::SyncTarget<'_>)> = Vec::new();
        // Whether each sync in `syncs` already ran, by its place.
        let mut presynced: Vec<bool> = Vec::new();
        let mut named_folders: Vec<(&Arc<dyn Fs>, &Path)> = Vec::new();
        for file in files {
            let (file_fs, path) = file.location();
            let origin = file.origin();
            let target = match file.written() {
                // The handle open since the write reports every writeback
                // error; a new one would only while the inode stays in
                // memory, and costs an open.
                Written::Open(open) => crate::fs::SyncTarget::OpenFile {
                    file: open,
                    path,
                    origin,
                    mode: sync_mode,
                },
                Written::Closed | Written::Synced => crate::fs::SyncTarget::FileData {
                    path,
                    origin,
                    mode: sync_mode,
                },
            };
            presynced.push(matches!(file.written(), Written::Synced));
            syncs.push((file_fs, target));
            if matches!(file, FlushFile::Blob(..))
                && let Some(folder) = path.parent()
            {
                named_folders.push((file_fs, folder));
            }
        }
        named_folders.extend_from_slice(folders);
        let mut synced_folders: Vec<(&Arc<dyn Fs>, &Path)> = Vec::new();
        for (fs, folder) in named_folders {
            if synced_folders
                .iter()
                .any(|(known, at)| Arc::ptr_eq(known, fs) && *at == folder)
            {
                continue;
            }
            synced_folders.push((fs, folder));
            presynced.push(false);
            syncs.push((
                fs,
                crate::fs::SyncTarget::Folder {
                    path: folder,
                    mode: crate::file::folder_sync_mode(&**fs, folder, sync_mode),
                },
            ));
        }
        SyncPlan { syncs, presynced }
    }

    /// Makes the syncs of `plan`, as [`Self::sync_files`] describes.
    fn run_syncs(
        plan: &SyncPlan<'_>,
        sync_mode: SyncMode,
        schedule: crate::io_policy::SyncSchedule,
        step: (&dyn Fs, &Path),
    ) -> Result<(), crate::fs::SyncFailure> {
        let (syncs, presynced) = (plan.syncs.as_slice(), plan.presynced.as_slice());
        // The files come first in `syncs`, so an index of a sync below their
        // count is the file's.
        if schedule == crate::io_policy::SyncSchedule::OneAtATime {
            // Each target synced on its own, with no batch built around it.
            for (at, ((fs, target), &ran)) in syncs.iter().zip(presynced).enumerate() {
                if !ran {
                    target.sync_at(&***fs, at)?;
                }
            }
        } else {
            // One batch per backend, in the order the backends are first named.
            let mut done: Vec<&Arc<dyn Fs>> = Vec::new();
            for (fs, _) in syncs {
                if done.iter().any(|known| Arc::ptr_eq(known, fs)) {
                    continue;
                }
                done.push(fs);
                let (members, targets): (Vec<usize>, Vec<crate::fs::SyncTarget<'_>>) = syncs
                    .iter()
                    .zip(presynced)
                    .enumerate()
                    .filter(|(_, ((on, _), ran))| Arc::ptr_eq(on, fs) && !**ran)
                    .map(|(at, ((_, target), _))| (at, *target))
                    .unzip();
                if targets.is_empty() {
                    continue;
                }
                let synced = if schedule == crate::io_policy::SyncSchedule::Batched {
                    fs.sync_many(&targets)
                } else {
                    crate::fs::sync_each_target(&***fs, &targets)
                };
                synced.map_err(|mut failure| {
                    for spent in &mut failure.spent {
                        *spent = members.get(*spent).copied().unwrap_or(usize::MAX);
                    }
                    failure
                })?;
            }
        }
        if sync_mode == SyncMode::Barrier {
            // A device whose cache failed to flush leaves every barrier sync
            // to it unproven, the files' as well: each is marked as a failed
            // one. A flush that never began (its folder did not open) asked
            // the device nothing: the files' syncs consumed no error, and a
            // later persist syncs them and flushes the device again.
            let volumes = device_volumes(syncs);
            flush_devices_of(syncs, &volumes, step).map_err(|(error, failed_at, began)| {
                crate::fs::SyncFailure {
                    error,
                    spent: (0..syncs.len())
                        .filter(|&at| {
                            began
                                && syncs
                                    .get(at)
                                    .is_some_and(|(_, target)| target.origin().is_some())
                                && same_flushed_device(syncs, &volumes, at, failed_at)
                        })
                        .collect(),
                }
            })?;
        }
        Ok(())
    }

    /// Syncs `files` deferred flushes wrote, as [`Self::sync_files`] does,
    /// each under the lock of its sync state, taken in one order by every
    /// barrier so that two syncs of a file run one at a time.
    ///
    /// A sync that failed consumed the file's writeback error, so a later
    /// sync of it through a new handle may succeed with the data never on
    /// disk: the file's state records it, and no later sync of it is taken
    /// for proof. A failed open syncs nothing and leaves the file to sync
    /// again. Every install whose version still names a failed file fails, a
    /// tight-space slice of the table included: the slice keeps the table's
    /// id, so its restricted suffix is the same unacknowledged data and
    /// reclaims nothing until a compaction consumes the table or the tree
    /// reopens.
    ///
    /// # Errors
    ///
    /// A file whose earlier sync failed, or the error of a sync.
    pub(crate) fn sync_unsynced(
        files: &[UnsyncedFile],
        sync_mode: SyncMode,
        schedule: crate::io_policy::SyncSchedule,
        step: (&dyn Fs, &Path),
    ) -> crate::Result<()> {
        let mut order: Vec<&UnsyncedFile> = files.iter().collect();
        order.sort_unstable_by_key(|file| file.lock_order());
        order.dedup_by_key(|file| file.lock_order());
        // Held across the whole batch: a sync of one of the files by another
        // barrier waits for this one's outcome rather than racing it.
        let mut held: Vec<_> = order
            .into_iter()
            .map(|file| (file, file.sync_failed().lock()))
            .collect();
        if held.iter().any(|(_, failed)| **failed) {
            return Err(crate::Error::Io(crate::io::Error::other(
                "a file a deferred install wrote failed to sync, so no persist can name it",
            )));
        }
        // Worked out before the latch: a panic while asking the backends about
        // folders comes before any sync, and leaves every file to sync again.
        let plan = Self::plan_syncs(
            files.iter().map(UnsyncedFile::as_flush_file),
            &[],
            sync_mode,
        );
        // Latched before the first sync, so a sync that panics after consuming
        // an error leaves every file of the batch set; the outcome then clears
        // what it may.
        for (_, failed) in &mut held {
            **failed = true;
        }
        let synced = Self::run_syncs(&plan, sync_mode, schedule, step);
        for (file, failed) in &mut held {
            **failed = synced.as_ref().is_err_and(|failure| {
                failure
                    .spent
                    .iter()
                    .any(|&at| files.get(at).is_some_and(|spent| spent.same(file)))
            });
        }
        drop(held);
        Ok(synced?)
    }

    /// The highest seqno a power loss now keeps: of the tables the manifest
    /// names, and of the self-described ones the current version holds, which
    /// an open installs from their own description, the retained ones a
    /// deferred merge consumed among them. A deferred flush's tables count
    /// only once a persist names them, synced or not before it.
    pub(crate) fn durable_highest_seqno(&self) -> Option<crate::SeqNo> {
        self.persisted
            .iter_tables()
            .chain(
                self.current
                    .version
                    .iter_tables()
                    .filter(|table| table.metadata.flush.is_some()),
            )
            .chain(self.retained_tables.iter())
            .map(crate::Table::get_highest_seqno)
            .max()
    }

    /// The files deferred flushes left unsynced, for a caller to sync before
    /// it takes the write lock to persist (see [`Self::forget_synced`]).
    pub(crate) fn unsynced_files(&self) -> Vec<UnsyncedFile> {
        self.unsynced.clone()
    }

    /// Whether a deferred install left any blob file unsynced.
    pub(crate) fn has_unsynced_blobs(&self) -> bool {
        self.unsynced
            .iter()
            .any(|file| matches!(file, UnsyncedFile::Blob(..)))
    }

    /// The unsynced blob files among `ids`, cloned once filtered: a synced
    /// flush's tables link them (see `Tree::register_tables`).
    pub(crate) fn unsynced_blobs_in(
        &self,
        ids: &crate::HashSet<crate::vlog::BlobFileId>,
    ) -> Vec<UnsyncedFile> {
        self.unsynced
            .iter()
            .filter(|file| matches!(file, UnsyncedFile::Blob(blob_file, _) if ids.contains(&blob_file.id())))
            .cloned()
            .collect()
    }

    /// The blob files among `ids` the current version names, already synced,
    /// on another device than `step`. Under [`SyncMode::Barrier`] a sync
    /// ordered against the manifest leaves such a file only ordered on its
    /// device, never flushed: a synced flush whose tables link it, with
    /// `step` the next write on their device, flushes that device first.
    pub(crate) fn synced_blobs_apart_from(
        &self,
        ids: &crate::HashSet<crate::vlog::BlobFileId>,
        (step_fs, step_path): (&dyn Fs, &Path),
    ) -> Vec<UnsyncedFile> {
        self.current
            .version
            .blob_files
            .iter()
            .filter(|blob_file| {
                ids.contains(&blob_file.id())
                    && !self.unsynced.iter().any(|file| {
                        matches!(file, UnsyncedFile::Blob(pending, _) if pending.id() == blob_file.id())
                    })
                    && blob_file.0.path.parent().is_none_or(|folder| {
                        !same_device(&*blob_file.0.fs, folder, step_fs, step_path)
                    })
            })
            .map(|blob_file| {
                UnsyncedFile::Blob(blob_file.clone(), crate::fs::WriteOrigin::CompactionBlob)
            })
            .collect()
    }

    /// The files deferred flushes left unsynced that `version` names.
    pub(crate) fn unsynced_named_by(&self, version: &Version) -> Vec<UnsyncedFile> {
        if self.unsynced.is_empty() {
            return Vec::new();
        }
        let tables: crate::HashSet<crate::TableId> =
            version.iter_tables().map(crate::Table::id).collect();
        self.unsynced
            .iter()
            .filter(|file| file.named_by(&tables, version))
            .cloned()
            .collect()
    }

    /// Takes `synced`, which [`Self::sync_files`] made durable, off the files
    /// a persist still has to sync.
    pub(crate) fn forget_synced(&mut self, synced: &[UnsyncedFile]) {
        self.unsynced
            .retain(|file| !synced.iter().any(|done| done.same(file)));
    }

    /// Writes the current version to the manifest when flushes installed it
    /// in memory only (deferred or self-described); a no-op otherwise.
    ///
    /// After a rotation that failed, the snapshot it left may lie under the
    /// id after the current one, naming files the failure kept: a snapshot
    /// under the current id would sit below it, and a reopen would take that
    /// one once the kept files are gone. The current version is installed
    /// under that next id then, replacing what the failed rotation left, as
    /// any other install would.
    ///
    /// # Errors
    ///
    /// Propagates a sync or manifest write error; the current version stays
    /// installed in memory and the next persist retries.
    pub(crate) fn persist_current(
        &mut self,
        tree_path: &Path,
        fs: &dyn Fs,
        runtime: Arc<crate::runtime_config::RuntimeConfig>,
        encryption: Option<Arc<dyn crate::encryption::EncryptionProvider>>,
    ) -> crate::Result<()> {
        if self.persisted.id() == self.current.version.id() {
            return Ok(());
        }
        if !self.rotation_pending {
            let next = self.current.version.clone();
            return self.persist_version(tree_path, &next, fs, runtime, encryption);
        }
        let current = &self.current.version;
        // Ids stay below the top half of the range (see
        // `Version::is_renumbered_on_open`): one more never overflows.
        let next = current.with_id_and_dicts(current.id() + 1, current.dicts().to_vec());
        self.persist_version(tree_path, &next, fs, runtime, encryption)?;
        let mut installed = self.current.clone();
        installed.version = next;
        self.publish(
            installed,
            #[cfg(feature = "std")]
            None,
        );
        Ok(())
    }

    /// Persists the transition from `prior` to `next` to disk, durably, the
    /// incremental way: append one [`VersionEdit`](crate::version::edit::VersionEdit)
    /// to the current snapshot's log (the common, O(changed-levels) path), or
    /// rotate when that log has grown past [`Self::log_rotate_bytes`] or the
    /// edit is too large for one log record.
    ///
    /// Rotation writes a fresh full snapshot for `next` under a temporary name,
    /// syncs it, and installs it by renaming it (all inside [`persist_version`]);
    /// only after the install is durable does it delete the previous snapshot
    /// file and its log. Crash points: before the rename is durable, the old
    /// snapshot is the highest one and its log is intact (recover old +
    /// replay); once it is, the new snapshot is complete and its log is empty
    /// (recover new, no edits). A torn trailing edit
    /// from an interrupted append is dropped on replay — the operation that wrote
    /// it was never acknowledged upward.
    ///
    /// `sync_mode` is the mode this transition is persisted with (see
    /// `manifest_sync_mode`).
    ///
    /// Every edit and snapshot records how far the synced flushes are decided
    /// (see [`super::FlushSeqs`]).
    #[expect(
        clippy::too_many_arguments,
        reason = "the transition, where it goes, how it is encoded and how durably: \
                  every parameter is the install's own"
    )]
    fn persist_change(
        &mut self,
        tree_path: &Path,
        prior: &Version,
        next: &Version,
        fs: &dyn Fs,
        runtime: Arc<crate::runtime_config::RuntimeConfig>,
        encryption: Option<Arc<dyn crate::encryption::EncryptionProvider>>,
        sync_mode: SyncMode,
    ) -> crate::Result<()> {
        let log_path = edit_log::log_path(tree_path, self.snapshot_id);

        // Cached log size when available; measure once otherwise (fresh open
        // with a recovered log, or after an append error of unknown extent).
        let log_size = if let Some(n) = self.log_bytes {
            n
        } else {
            let n = edit_log::log_size(fs, &log_path)?;
            self.log_bytes = Some(n);
            n
        };

        // An owed repair report lives in the snapshot alone, so a transition
        // that changes it is written as one.
        if log_size < self.log_rotate_bytes
            && !self.rotation_pending
            && prior.repair_report() == next.repair_report()
        {
            // Common path: append the delta and fsync. No snapshot rewrite.
            let mut edit = next.diff(prior)?;
            // Every edit says how far the synced flushes are decided. The
            // watermark is positional after the floor and the dictionary set,
            // which it states in full.
            let decided = self.flush_seqs.decided();
            edit.flush_watermark = Some(decided);
            edit.retention_floor
                .get_or_insert_with(|| next.retention_floor());
            edit.dicts.get_or_insert_with(|| next.dicts().to_vec());
            let appended =
                edit_log::append_edit(fs, &log_path, &edit, &mut self.edit_scratch, sync_mode);
            match appended {
                Ok(Some(appended)) => {
                    self.log_bytes = Some(log_size + appended);
                    self.recorded_watermark = decided;
                    return Ok(());
                }
                // The edit is too large for one record and nothing was
                // written: rotate below, since a snapshot holds a level of
                // any size. The scratch grew to the oversized payload; give
                // that back so the history does not hold a manifest-sized
                // buffer for the rest of the tree's life.
                Ok(None) => {
                    self.edit_scratch.clear();
                    self.edit_scratch
                        .shrink_to(crate::version::framing::MAX_FRAME_PAYLOAD as usize);
                }
                Err(e) => {
                    // A failed append may have written a record, whole or
                    // partial: the on-disk size is unknown, so drop the cache
                    // and re-measure on the next install. A later append
                    // would land after that record and its sync would make
                    // it durable, so the next install rotates instead.
                    self.log_bytes = None;
                    self.rotation_pending = true;
                    return Err(e);
                }
            }
        }

        // Rotation: write `next` as a fresh full snapshot and install it.
        let old_snapshot = self.snapshot_id;
        let decided = self.flush_seqs.decided();
        if let Err(e) = super::persist_version_with(
            tree_path,
            next,
            &self.comparator_name,
            fs,
            runtime,
            encryption,
            sync_mode,
            decided,
            &self.routes,
        ) {
            self.rotation_pending = true;
            return Err(e);
        }
        self.rotation_pending = false;
        self.recorded_watermark = decided;
        // The snapshot on disk names none of the kept outputs, and no version
        // in memory ever did.
        for kept in self.kept_outputs.drain(..) {
            kept.remove();
        }
        self.snapshot_id = next.id();
        // The new generation starts with the empty log the persist created,
        // its name durable under the persist's directory sync.
        self.log_bytes = Some(0);

        // The durable commit point of a rotation is the install inside
        // `persist_version` above (its log, synced into the directory) — past
        // it, the rotation has SUCCEEDED. Deleting the old generation's log +
        // snapshot is pure garbage collection, so it is best-effort: a failure
        // here must NOT propagate, or the caller (`upgrade_version_with_seqno`)
        // would skip `append_version` / `fetch_max` and keep stale in-memory
        // state while the new snapshot is installed on disk — an on-disk /
        // in-memory divergence. A leaked old generation is never chosen (its id
        // is lower) and is swept by `cleanup_orphaned_version` on the next open.
        if let Err(e) = remove_if_present(fs, &log_path) {
            log::warn!(
                "rotation: failed to remove old edit log {}: {e}",
                log_path.display()
            );
        }
        if old_snapshot != self.snapshot_id {
            let old_path = tree_path.join(format!("v{old_snapshot}"));
            if let Err(e) = remove_if_present(fs, &old_path) {
                log::warn!(
                    "rotation: failed to remove old snapshot {}: {e}",
                    old_path.display()
                );
            }
        }
        Ok(())
    }

    /// Makes `version` the current one. The replaced version stays alive only
    /// in the readers that already hold it.
    pub fn append_version(&mut self, version: SuperVersion) {
        self.publish(
            version,
            #[cfg(feature = "std")]
            None,
        );
    }

    /// [`Self::append_version`], given the insert gate when the caller
    /// already holds it closed.
    fn publish(
        &mut self,
        version: SuperVersion,
        #[cfg(feature = "std")] closed: Option<&super::insert_gate::Closed<'_>>,
    ) {
        if let Some(budget) = &self.filter_budget {
            budget.publish(&version.version);
        }
        self.l0_runs.store(
            l0_run_count(&version.version),
            core::sync::atomic::Ordering::Release,
        );
        // A new active memtable is handed to inserts with the insert gate
        // closed: the inserts already into the old one finish first, and the
        // ones after land in the new one. The gate is closed here unless the
        // caller holds it closed already.
        #[cfg(feature = "std")]
        let own_closed = if Arc::ptr_eq(&self.current.active_memtable, &version.active_memtable) {
            None
        } else if let Some(closed) = closed {
            closed.set_active(Arc::clone(&version.active_memtable));
            None
        } else {
            let own = self.insert_gate.close();
            own.set_active(Arc::clone(&version.active_memtable));
            Some(own)
        };
        // Mirror it into the lock-free pointer so reads see it without taking
        // the history lock.
        #[cfg(feature = "std")]
        self.latest.store(Arc::new(version.clone()));
        self.current = version;
        #[cfg(feature = "std")]
        drop(own_closed);
    }

    /// Replaces the current version with one that changes only its memtables
    /// (a rotation, a cleared active memtable), which the manifest does not
    /// record.
    pub fn replace_latest_version(&mut self, version: SuperVersion) {
        self.append_version(version);
    }

    /// Returns a handle to the lock-free latest-`SuperVersion` mirror.
    ///
    /// The `Tree` stores a clone of this handle and reads it on the point-read
    /// hot path (`get` at `MAX_SEQNO`) to avoid the history `RwLock`. The
    /// handle stays valid for the tree's lifetime; the pointee is swapped by
    /// [`append_version`](Self::append_version) /
    /// [`replace_latest_version`](Self::replace_latest_version) under the
    /// history write lock.
    ///
    /// Crate-internal: exposing the `ArcSwap` publicly would let a downstream
    /// caller `store()` into it without the version-history write lock,
    /// breaking the "mirror only changes at back-changing sites" invariant.
    ///
    /// `std`-only: the mirror exists only when `arc-swap` is available.
    #[cfg(feature = "std")]
    #[must_use]
    pub(crate) fn latest_handle(&self) -> Arc<ArcSwap<SuperVersion>> {
        Arc::clone(&self.latest)
    }

    /// Returns the current version's L0 run count as every publish writes it
    /// (see `l0_runs`).
    #[must_use]
    pub(crate) fn l0_runs_handle(
        &self,
    ) -> Arc<crate::memtable::own_line::OwnLine<core::sync::atomic::AtomicUsize>> {
        Arc::clone(&self.l0_runs)
    }

    /// Returns the gate inserts pass instead of taking the history lock (see
    /// `insert_gate`).
    #[cfg(feature = "std")]
    #[must_use]
    pub(crate) fn insert_gate_handle(&self) -> Arc<super::insert_gate::InsertGate> {
        Arc::clone(&self.insert_gate)
    }

    pub fn latest_version(&self) -> SuperVersion {
        self.latest_version_ref().clone()
    }

    /// Borrows the newest super-version. This is the write hot path's
    /// accessor: a clone bumps and later drops three `Arc`s (active
    /// memtable, sealed memtables, version), which is pure overhead when
    /// the caller only needs one field for the duration of the lock guard.
    pub fn latest_version_ref(&self) -> &SuperVersion {
        &self.current
    }

    /// Every dictionary id the current version registers.
    ///
    /// The collection boundary: a file may be unlinked only once it is absent
    /// from this set. A reader holding a replaced version needs no file: its
    /// tables and blob files pinned their dictionaries when they were opened.
    #[must_use]
    pub fn registered_dicts(&self) -> Vec<crate::file::DictId> {
        self.current.version.dicts().to_vec()
    }

    /// Resolves the super-version that serves a read at snapshot `seqno`: the
    /// current one, for every snapshot above the retention floor.
    ///
    /// The current version answers such a snapshot as the version installed
    /// just below it would have: a fold keeps every key version a snapshot at
    /// or above its watermark reads (the newest below the watermark included),
    /// and an install that loses or rewrites anything a lower snapshot read
    /// raises the floor past it (see [`RetentionEffect`]). What is not covered
    /// by the floor is therefore never gone, and what is gone is refused. A
    /// reopened tree already reads this way, so a live one and a reopened one
    /// draw the same boundary.
    ///
    /// Snapshot `0` is served: no entry has a seqno below `0`, so nothing is
    /// visible at it whatever the file set.
    ///
    /// # Errors
    ///
    /// [`Error::SnapshotBelowRetention`](crate::Error::SnapshotBelowRetention)
    /// when `0 < seqno <= retention_floor`: an install collected what
    /// the snapshot read, and answering from what survived would return data
    /// the snapshot never saw.
    pub fn get_version_for_snapshot(&self, seqno: SeqNo) -> crate::Result<SuperVersion> {
        self.current.check_serves(seqno)?;
        Ok(self.current.clone())
    }
}

impl SuperVersion {
    /// The retention check every snapshot read goes through: the current
    /// version serves `seqno` iff it is `0` or above its retention floor.
    ///
    /// # Errors
    ///
    /// [`Error::SnapshotBelowRetention`](crate::Error::SnapshotBelowRetention)
    /// when `0 < seqno <= floor`.
    #[inline]
    pub(crate) fn check_serves(&self, seqno: SeqNo) -> crate::Result<()> {
        let floor = self.version.retention_floor();
        // The common case first: a read above the floor.
        if seqno > floor || seqno == 0 {
            Ok(())
        } else {
            Err(below_retention(seqno, floor))
        }
    }

    /// Whether every record written at or after `from` is still held: what a
    /// question about the history since `from` needs, as opposed to one
    /// snapshot of it. A floor below `from` lost only what came before it.
    ///
    /// Unlike a snapshot, `from` 0 has no exemption: it asks for all of it.
    ///
    /// # Errors
    ///
    /// [`Error::SnapshotBelowRetention`](crate::Error::SnapshotBelowRetention)
    /// when an install collected or dropped such a record.
    pub(crate) fn check_holds_since(&self, from: SeqNo) -> crate::Result<()> {
        let floor = self.version.retention_floor();
        if from > floor || floor == 0 {
            Ok(())
        } else {
            Err(below_retention(from, floor))
        }
    }

    /// Bytes held by the active and the sealed memtables: the memory flushes
    /// have not yet released.
    pub(crate) fn unflushed_bytes(&self) -> u64 {
        // Each memtable's size is bytes in memory, so the sum is bounded by the
        // process's memory and cannot overflow u64.
        self.active_memtable.size()
            + self
                .sealed_memtables
                .iter()
                .map(|memtable| memtable.size())
                .sum::<u64>()
    }

    /// The memtables flushes have yet to write: the sealed ones, and the
    /// active one unless it holds nothing. Its size says so without its
    /// range-tombstone lock, which `is_empty` takes and a tombstone insert
    /// holds across the tree's comparator.
    #[cfg(feature = "std")]
    pub(crate) fn unflushed_memtables(&self) -> u64 {
        self.sealed_memtables.len() as u64 + u64::from(self.active_memtable.size() > 0)
    }

    /// Whether a cell row in the active or a sealed memtable references
    /// `blob_file_id`: such a row links the file from no table until its
    /// flush, so the file must stay.
    pub(crate) fn memtables_reference_blob_file(
        &self,
        blob_file_id: crate::vlog::BlobFileId,
    ) -> bool {
        self.active_memtable.references_blob_file(blob_file_id)
            || self
                .sealed_memtables
                .iter()
                .any(|memtable| memtable.references_blob_file(blob_file_id))
    }

    /// The blob files cell rows in the active and the sealed memtables
    /// reference: each stays when its last table goes.
    pub(crate) fn memtable_blob_files(&self) -> crate::HashSet<crate::vlog::BlobFileId> {
        let mut files = crate::HashSet::default();
        self.active_memtable.collect_blob_files(&mut files);
        for memtable in self.sealed_memtables.iter() {
            memtable.collect_blob_files(&mut files);
        }
        files
    }
}

/// Kept out of line so the check inlined into every read stays a load and two
/// compares.
#[cold]
#[inline(never)]
fn below_retention(requested: SeqNo, floor: SeqNo) -> crate::Error {
    crate::Error::SnapshotBelowRetention {
        requested,
        oldest_retained: floor,
    }
}

#[cfg(test)]
mod tests;
