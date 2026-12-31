// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

pub(crate) mod frame;
pub(crate) mod lost_frames;
pub(crate) mod merge;
pub(crate) mod meta;
pub(crate) mod multi_writer;
pub(crate) mod packed;
pub(crate) mod reader;
pub(crate) mod scanner;
pub(crate) mod writer;

use crate::path::{Path, PathBuf};
use crate::{
    Checksum, GlobalTableId, TreeId, blob_tree::FragmentationMap, deletion_pause::DeletionPause,
    file_accessor::FileAccessor, fs::Fs, vlog::BlobFileId,
};
#[cfg(not(feature = "std"))]
use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::AtomicBool;
pub(crate) use meta::Metadata;

/// The unreadable frames a compaction found, replaced whole by the next
/// search.
#[cfg(feature = "std")]
pub(crate) type LostFramesFound = parking_lot::Mutex<Option<Arc<lost_frames::LostFrames>>>;
/// The unreadable frames a compaction found, replaced whole by the next
/// search.
#[cfg(not(feature = "std"))]
pub(crate) type LostFramesFound = spin::Mutex<Option<Arc<lost_frames::LostFrames>>>;

/// A blob file is an immutable, sorted, contiguous file that contains large key-value pairs (blobs)
//
// `#[derive(Debug)]` cannot be used because [`Fs`] is not `Debug` (trait
// objects without an explicit `Debug` bound would require boxing through
// `dyn Debug`). A manual impl that prints stable identifiers gives the
// same operational ergonomics as the previous derived `Debug` without
// pulling `Debug` into the `Fs` trait bound (which would cascade through
// every backend).
pub(crate) struct Inner {
    /// Blob file ID
    pub id: BlobFileId,

    pub tree_id: TreeId,

    /// File path
    pub path: PathBuf,

    /// Statistics
    pub meta: Metadata,

    /// Whether this blob file is deleted (logically)
    pub is_deleted: AtomicBool,

    /// Tight-space punch-on-drop offset, or [`u64::MAX`] (default) for "no
    /// punch". When tight-space blob relocation rewrites this file's live
    /// entries below an offset into a fresh compact file, the PRIOR view is
    /// marked here with that absolute data-section offset; once every reader
    /// holding it drops, this view's [`Drop`] reclaims the consumed
    /// `[data_start, offset)` data frames via
    /// [`Fs::punch_hole`] and LEAVES the file in
    /// place (the restricted view still serves the suffix). Mirrors
    /// `table::Inner::punch_on_drop`. Distinct from [`Self::is_deleted`].
    #[cfg_attr(
        not(feature = "std"),
        allow(
            dead_code,
            reason = "tight-space punch-on-drop frontier; the punch consumer is std-gated, so unread under no_std"
        )
    )]
    pub(crate) punch_on_drop: portable_atomic::AtomicU64,

    /// How far this file's data section is known punched, shared by the views
    /// of the file a tight-space relocation restricts it to one after another:
    /// each view punches only above what an earlier one finished. Raised only
    /// by a punch that completed. Mirrors `table::Inner::punched_through`.
    #[cfg_attr(
        not(feature = "std"),
        allow(
            dead_code,
            reason = "tight-space punch frontier; the punch consumer is std-gated, so unread under no_std"
        )
    )]
    pub(crate) punched_through: once_cell::race::OnceBox<Arc<portable_atomic::AtomicU64>>,

    pub checksum: Checksum,

    /// First LIVE byte of this view, or `0` for a whole file. Set on the
    /// RESTRICTED view a tight-space relocation installs: everything below it
    /// was relocated into a fresh file and its frames are punched out (they
    /// read back as zeros). [`Self::checksum`] then covers only
    /// `[live_data_start, end)`, so integrity checks must hash from here —
    /// whole-file hashing would fold in the punched prefix and report a healthy
    /// file as corrupt. Persisted per version edit, the blob analogue of a
    /// table's restriction bound.
    pub(crate) live_data_start: u64,

    /// Where each frame starts, then where the data ends: one more entry than
    /// the file has frames. A handle names a frame by its number, and this is
    /// how a read finds its bytes.
    pub(crate) frames: writer::FrameIndex,

    pub(crate) file_accessor: FileAccessor,

    /// Filesystem backend used by [`Drop`] for the physical removal.
    /// Carries the same `Fs` instance the file was opened through so that
    /// in-memory and routed-tier backends behave consistently with the
    /// rest of the tree.
    pub(crate) fs: Arc<dyn Fs>,

    /// Held across each sync of a file a deferred flush wrote, and set once
    /// one failed. See `table::Inner::sync_failed`.
    pub(crate) sync_failed: crate::table::SyncFailed,

    /// The frames a failed compaction found unreadable, for its next run.
    /// Read by compactions alone.
    pub(crate) lost_frames: LostFramesFound,

    /// Tree-wide file-deletion gate. Installed once by
    /// [`BlobFile::install_deletion_pause`] after the file is registered
    /// with a tree. When `Some` and active, the [`Drop`] impl defers the
    /// underlying `remove_file` so an in-progress checkpoint can hard-link
    /// the file before it disappears.
    // `once_cell::race::OnceBox` — see Table::Inner::deletion_pause
    // for the rationale (no-std-friendly one-shot slot).
    pub(crate) deletion_pause: once_cell::race::OnceBox<Arc<DeletionPause>>,

    /// The dictionary this file's blobs were compressed against, resolved once
    /// when the handle is built and held for its life. `None` when
    /// [`Metadata::compression`] is not
    /// [`ZstdDict`](crate::CompressionType::ZstdDict), or when the tree did not
    /// hold the id the file records.
    ///
    /// Pinned here rather than looked up per read, exactly as a table pins
    /// its own: the handle that keeps a blob file readable has to keep the
    /// bytes that decode it readable too. A reader captures a version, and
    /// that capture defers the file's deletion past any install that replaces
    /// it; a dictionary resolved from the LIVE registry instead would be
    /// collected out from under that reader, since collection only spares what
    /// the current version still names.
    #[cfg(zstd_any)]
    pub(crate) zstd_dictionary: Option<Arc<crate::compression::ZstdDictionary>>,

    /// Whether [`Self::zstd_dictionary`] is the file's own, built from its
    /// values and stored in it: its frames decode with no other file's, so a
    /// copy of them into another file is a copy of the values, not the frames.
    #[cfg(zstd_any)]
    pub(crate) dictionary_in_file: bool,

    /// Tree-wide background file deleter. See
    /// [`Table::install_background_deleter`](crate::Table) for the contract:
    /// when present (and no checkpoint pause is active) the [`Drop`] impl frees
    /// the blob file's blocks synchronously via
    /// [`Fs::truncate_file`] and hands the
    /// directory-entry `unlink` to this deleter, off the foreground path.
    // std-only (the deleter spawns a thread); see Table::Inner for rationale.
    #[cfg(feature = "std")]
    pub(crate) background_deleter: once_cell::race::OnceBox<Arc<crate::BackgroundDeleter>>,
}

impl Inner {
    pub(crate) fn global_id(&self) -> GlobalTableId {
        GlobalTableId::from((self.tree_id, self.id))
    }
}

impl core::fmt::Debug for Inner {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("blob_file::Inner")
            .field("id", &self.id)
            .field("tree_id", &self.tree_id)
            .field("path", &self.path)
            .field(
                "is_deleted",
                &self.is_deleted.load(core::sync::atomic::Ordering::Relaxed),
            )
            .field("meta", &self.meta)
            .finish_non_exhaustive()
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        if self.is_deleted.load(core::sync::atomic::Ordering::Acquire) {
            log::trace!(
                "Cleanup deleted blob file {:?} at {}",
                self.id,
                self.path.display(),
            );

            // Move the accessor out and drop it FIRST so every pinned
            // Arc<dyn FsFile> the file_accessor holds is released before
            // we try to unlink. On Windows (and any other platform where
            // an open handle blocks unlink) a live handle here would
            // make remove_file fail silently, leaking the blob file's
            // disk space — the same hazard already handled in
            // table::Inner::drop. Eviction from the descriptor table
            // happens through the same accessor before the drop.
            let global_id = self.global_id();
            let file_accessor = core::mem::replace(&mut self.file_accessor, FileAccessor::Closed);
            file_accessor
                .as_descriptor_table()
                .inspect(|d| d.remove_for_blob_file(&global_id));
            drop(file_accessor);

            // The frames and records the file left in the block cache go
            // with it, by the deleter's walk, off this thread.
            #[cfg(feature = "std")]
            if let Some(deleter) = self.background_deleter.get() {
                deleter.evict_blob_file(self.id);
            }

            // A pin may list the file through another view of it (the one
            // before a tight-space relocation): it stays until that pin drops.
            // Checked before the checkpoint below, whose release would
            // otherwise remove the file while the pin still lists it; the
            // pin's release hands the removal to a checkpoint open then.
            #[cfg(feature = "std")]
            if let Some(pause) = self.deletion_pause.get()
                && pause.defer_removal_if_pinned(
                    &self.fs,
                    &self.path,
                    crate::deletion_pause::PinnedKind::BlobFile,
                )
            {
                return;
            }

            // If a checkpoint is active, defer the physical deletion so the
            // file remains hard-linkable until the checkpoint releases its
            // pause. Short-circuit on the common no-checkpoint path: skip
            // the Arc<dyn Fs> bump and PathBuf clone unless a pause is
            // both installed AND currently active. `try_enqueue` still
            // re-checks `is_active()` under the queue lock to close the
            // publish-then-release race, so the outer check is pure perf.
            let deferred = match self.deletion_pause.get() {
                Some(pause) if pause.is_active() => {
                    pause.try_enqueue(Arc::clone(&self.fs), self.path.clone())
                }
                _ => false,
            };

            if deferred {
                log::trace!(
                    "Deferred deletion of blob file {:?} at {} (checkpoint active)",
                    self.id,
                    self.path.display(),
                );
                return;
            }

            // Off-foreground reclaim: free the blocks synchronously (accurate
            // footprint scan) and hand the unlink to the background deleter.
            // Falls through to a synchronous remove_file when none installed.
            #[cfg(feature = "std")]
            if let Some(deleter) = self.background_deleter.get() {
                // Truncate only when we own the sole hard link — a checkpoint
                // may have hard-linked this blob file, and truncating the shared
                // inode would zero the checkpoint's copy. Otherwise skip the
                // truncate and just unlink (data survives via the other link).
                if self.fs.hard_link_count(&self.path).is_ok_and(|n| n <= 1)
                    && let Err(e) = self.fs.truncate_file(&self.path)
                {
                    log::warn!(
                        "Failed to truncate deleted blob file {:?} at {}: {e:?}",
                        self.id,
                        self.path.display(),
                    );
                }
                deleter.enqueue(Arc::clone(&self.fs), self.path.clone());
                return;
            }

            if let Err(e) = self.fs.remove_file(&self.path) {
                log::warn!(
                    "Failed to cleanup deleted blob file {:?} at {}: {e:?}",
                    self.id,
                    self.path.display(),
                );
            }
        } else {
            // Not deleted, but possibly marked for tight-space prefix reclaim:
            // this (old) view's last Arc is dropping, so no reader can touch the
            // relocated prefix anymore. Punch the consumed data frames
            // `[data_start, offset)` and LEAVE the file — the restricted view (a
            // distinct Inner) still serves the suffix. A blob file is an SFA
            // archive, so the punch must start at the `data` section (skip the
            // header); the TOC sits at the tail and stays intact. `offset` is an
            // absolute data-section position (a frame boundary from the
            // relocation scanner). Re-read the data-section start from the TOC
            // here rather than carrying it on every blob-file Inner — the punch
            // is a rare, tight-space-only path.
            //
            // Hole punching is a std-only capability (the tight-space relocation
            // loop that arms it is itself `#[cfg(feature = "std")]`), so the punch
            // action is gated. The atomic load is no-std-safe but pointless when
            // nothing can arm it.
            #[cfg(feature = "std")]
            {
                let off = self
                    .punch_on_drop
                    .load(core::sync::atomic::Ordering::Acquire);
                // Reclaim only what this tree exclusively owns. A checkpoint
                // hard-links blob files, and its captured SSTs still reference
                // values in the prefix being reclaimed — punching a shared
                // inode would zero live data inside an immutable snapshot. Same
                // guard the delete path applies before truncating; a link-count
                // probe that FAILS is treated as shared (fail closed), losing
                // only reclaimable space. An ACTIVE deletion pause additionally
                // defers the reclaim: the pause covers the checkpoint's whole
                // copy/link pass, so standing down removes the probe-then-punch
                // window in which the checkpoint could link this inode after
                // the probe read 1 — mirroring the table-prefix punch.
                //
                // The residual window (a checkpoint whose pause lands after
                // this check) is closed by lifetimes, not by a lock: the
                // checkpoint captures its version UNDER the held link window
                // and that version holds an Arc on every blob handle it links,
                // so a capture that still sees the pre-relocation view keeps
                // THIS Inner alive (this drop cannot run concurrently), and a
                // capture of the post-relocation view records the restricted
                // frontier, whose digest never covers the prefix punched here.
                // Blocking on the mutation gate instead is not an option in a
                // Drop impl: the checkpoint drops its captured version while
                // holding the gate's write half, and if that drop releases the
                // last Arc of an armed Inner, taking the read half here would
                // self-deadlock.
                //
                // Deferral does not DISCARD the reclaim: the intent lives in
                // this dropping view, so it is handed to the pause, which
                // re-probes the link count and punches once the checkpoint's
                // window closes.
                if off != u64::MAX {
                    let extent = match reclaimable_prefix(&*self.fs, &self.path, off) {
                        Ok(extent) => extent,
                        Err(e) => {
                            log::warn!(
                                "Skipping tight-space punch of blob file {:?} at {}: could not read data section: {e:?}",
                                self.id,
                                self.path.display(),
                            );
                            None
                        }
                    };
                    // An earlier view of this file punched everything below the
                    // floor; from the aligned edge under it, as a table's views do.
                    let floor = self.punched_through.get().map_or(0, |punched| {
                        punched.load(core::sync::atomic::Ordering::Acquire)
                    });
                    let floor = floor - floor % crate::table::PUNCH_ALIGN;
                    let extent = extent.and_then(|(data_start, _)| {
                        let start = data_start.max(floor);
                        (start < off).then(|| (start, off - start))
                    });
                    if let Some((data_start, len)) = extent {
                        let deferred = self.deletion_pause.get().is_some_and(|pause| {
                            pause.is_active()
                                && pause.try_enqueue_punch(
                                    Arc::clone(&self.fs),
                                    self.path.clone(),
                                    alloc::vec![(data_start, len)],
                                )
                        });
                        // A shared inode (a COMPLETED checkpoint's surviving
                        // link), an unanswerable probe, or a failed punch does
                        // not DISCARD the reclaim: this dropping view holds its
                        // only record, so it is RETAINED for
                        // `retry_pending_reclaims` — mirroring the table-prefix
                        // punch. A bare retention, never a blocking re-probe:
                        // this is a Drop impl (see `retain_reclaim`).
                        if deferred {
                            return;
                        }
                        // A pinned file keeps its bytes until its last pin
                        // drops, which retries the retained reclaim; a pin
                        // being taken waits for this punch to finish.
                        let _unpinned = if let Some(pause) = self.deletion_pause.get() {
                            let Some(guard) = pause.begin_mutation(&self.path) else {
                                pause.retain_reclaim(
                                    Arc::clone(&self.fs),
                                    self.path.clone(),
                                    alloc::vec![(data_start, len)],
                                );
                                return;
                            };
                            Some(guard)
                        } else {
                            None
                        };
                        let exclusively_owned = match self.fs.hard_link_count(&self.path) {
                            Ok(n) => n <= 1,
                            Err(e) if e.kind() == crate::io::ErrorKind::NotFound => {
                                // The file is gone: its space is already back.
                                return;
                            }
                            Err(e) => {
                                log::debug!(
                                    "Retaining tight-space punch of blob file {:?} at {} for a retry: link-count probe failed: {e:?}",
                                    self.id,
                                    self.path.display(),
                                );
                                false
                            }
                        };
                        let punch_failed = exclusively_owned
                            && match self.fs.punch_hole(&self.path, data_start, len) {
                                Ok(()) => false,
                                Err(e) => {
                                    log::warn!(
                                        "Failed to punch tight-space data [{data_start}, {off}) of blob file {:?} at {}; retaining it for a retry: {e:?}",
                                        self.id,
                                        self.path.display(),
                                    );
                                    true
                                }
                            };
                        if exclusively_owned
                            && !punch_failed
                            && let Some(punched) = self.punched_through.get()
                        {
                            punched.fetch_max(off, core::sync::atomic::Ordering::Release);
                        }
                        if (!exclusively_owned || punch_failed)
                            && let Some(pause) = self.deletion_pause.get()
                        {
                            pause.retain_reclaim(
                                Arc::clone(&self.fs),
                                self.path.clone(),
                                alloc::vec![(data_start, len)],
                            );
                        }
                    }
                }
            }
        }
    }
}

/// Byte offset where a blob file's `data` section begins, read from its SFA TOC.
/// Used by the tight-space punch so it reclaims only data frames and never the
/// SFA header that precedes them.
/// The extent a reclaim frees when everything below `live_up_to` is consumed:
/// `[data section start, live_up_to)`, or `None` when nothing lies below it.
///
/// The two callers are the punch-on-drop of a superseded view and recovery's
/// re-derivation of a reclaim a previous session could not finish; sharing the
/// arithmetic keeps them from disagreeing about where the reclaimable region
/// begins.
///
/// # Errors
///
/// Propagates the TOC read of `path`.
#[cfg(feature = "std")]
fn reclaimable_prefix(
    fs: &dyn Fs,
    path: &Path,
    live_up_to: u64,
) -> crate::Result<Option<(u64, u64)>> {
    let data_start = data_section_start(fs, path)?;
    Ok((live_up_to > data_start).then(|| (data_start, live_up_to - data_start)))
}

#[cfg(feature = "std")]
fn data_section_start(fs: &dyn Fs, path: &Path) -> crate::Result<u64> {
    let mut file = fs.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
    let reader = crate::sfa::Reader::from_reader(&mut file)?;
    let data = reader
        .toc()
        .section(b"data")
        .ok_or(crate::Error::InvalidHeader("BlobFile"))?;
    Ok(data.pos())
}

/// A blob file stores large values and is part of the value log
#[derive(Clone)]
pub struct BlobFile(pub(crate) Arc<Inner>);

impl Eq for BlobFile {}

impl PartialEq for BlobFile {
    fn eq(&self, other: &Self) -> bool {
        self.id().eq(&other.id())
    }
}

impl core::hash::Hash for BlobFile {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id().hash(state);
    }
}

impl BlobFile {
    pub(crate) fn mark_as_deleted(&self) {
        self.0
            .is_deleted
            .store(true, core::sync::atomic::Ordering::Release);
    }

    /// Withdraws [`Self::mark_as_deleted`]: the file stays on disk when its
    /// last handle drops, for an open to keep or remove as orphaned.
    pub(crate) fn keep_on_drop(&self) {
        self.0
            .is_deleted
            .store(false, core::sync::atomic::Ordering::Release);
    }

    /// Marks this view to punch the consumed `[data_start, offset)` data frames
    /// when its last `Arc` drops (see [`Inner::punch_on_drop`]). `offset` is an
    /// absolute data-section position. Set on the PRIOR view once a tight-space
    /// relocation slice has moved its `[data_start, offset)` live entries into a
    /// fresh compact file and that move is durably installed.
    #[cfg(feature = "std")]
    pub(crate) fn mark_punch_on_drop(&self, offset: u64) {
        self.0
            .punch_on_drop
            .store(offset, core::sync::atomic::Ordering::Release);
    }

    /// A handle that tells whether this view's file is still held: its
    /// punch runs only once no handle is left.
    #[cfg(feature = "std")]
    pub(crate) fn downgrade(&self) -> alloc::sync::Weak<Inner> {
        Arc::downgrade(&self.0)
    }

    /// Re-opens this blob file as a DISTINCT [`Inner`] (its own file handle and
    /// a fresh punch-on-drop atomic) restricted to `[frontier, end)`: the
    /// tight-space relocation loop installs this view in the new version and
    /// arms the PRIOR view to punch everything below the frontier once its
    /// readers drain, so a stale blob file is reclaimed in place while the
    /// suffix keeps serving the not-yet-relocated entries — the blob analog of
    /// [`Table::reopen_restricted`](crate::Table::reopen_restricted).
    ///
    /// The digest is re-computed over that LIVE SUFFIX now, while the file is
    /// still whole — the punch is what makes a whole-file digest unusable, and
    /// reading the suffix fresh also folds in anything the relocation just
    /// wrote. The frontier rides on the view, so `diff` / the snapshot encoder
    /// persist it and integrity checks hash from there.
    ///
    /// With `past_damage` a file whose frames from `frontier` on are damaged is
    /// re-opened all the same: the digest is the one the file has once those
    /// frames are punched out, whose places are returned with the view for the
    /// caller to punch when the view is installed.
    ///
    /// # Errors
    ///
    /// [`crate::Error::CutOverDamage`] when a frame from `frontier` on, or what
    /// follows the frames, does not check, whose damage the digest would record
    /// as the file's content; any other error from re-opening the file or
    /// hashing it.
    #[cfg(feature = "std")]
    pub(crate) fn reopen_restricted(
        &self,
        frontier: u64,
        past_damage: bool,
    ) -> crate::Result<(Self, alloc::vec::Vec<(u64, u64)>)> {
        let mut excised = alloc::vec::Vec::new();
        let (recorded, mut rest) = crate::repair::compute_checksums_from_and_past(
            &*self.0.fs,
            &self.0.path,
            self.live_data_start(),
            frontier,
        )?;
        // The frames are looked at only when the bytes are not the recorded
        // ones. With every frame of the rest intact the damage lies in the
        // consumed prefix, or past the frames, where the re-open below checks
        // each section it reads.
        let changed = crate::Checksum::from_raw(recorded) != self.checksum();
        if changed {
            let file = self
                .0
                .fs
                .open(&self.0.path, &crate::fs::FsOpenOptions::new().read(true))?;
            if let Some((offset, damage)) =
                crate::vlog::first_damaged_frame(&*file, &self.0.frames, frontier)?
            {
                if past_damage {
                    self.find_lost_frames()?;
                    excised = self.lost_extents_from(frontier);
                }
                if excised.is_empty() {
                    log::error!(
                        "blob file {} is not cut at {frontier}: its frame at {offset} is \
                         damaged: {damage}",
                        self.id(),
                    );
                    return Err(crate::Error::CutOverDamage {
                        file: crate::TreeFile::BlobFile(self.id()),
                        offset,
                    });
                }
                rest = crate::file::checksum_from_with_zeroed(
                    &*self.0.fs,
                    &self.0.path,
                    frontier,
                    &excised,
                )?;
            }
        }
        let checksum = crate::Checksum::from_raw(rest);
        // The restricted view is the SAME file, so its dictionary is the one
        // already pinned here. Carrying it over re-resolves nothing and cannot
        // disagree with the descriptor the view keeps.
        #[cfg(zstd_any)]
        let dicts = self
            .0
            .zstd_dictionary
            .clone()
            .map_or_else(crate::compression::ZstdDictionaries::new, |d| {
                crate::compression::ZstdDictionaries::new().with(d)
            });
        let reopened = super::recover_blob_file_from(
            &self.0.path,
            self.0.id,
            checksum,
            self.0.tree_id,
            &self.0.fs,
            frontier,
            #[cfg(zstd_any)]
            &dicts,
        )
        .map_err(|e| {
            if !changed || e.is_environmental() {
                return e;
            }
            log::error!(
                "blob file {} is not cut at {frontier}: it is damaged past its frames: {e}",
                self.id(),
            );
            crate::Error::CutOverDamage {
                file: crate::TreeFile::BlobFile(self.id()),
                offset: frontier,
            }
        })?;
        // How far the file is punched is the file's, not a view's.
        let punched = self
            .0
            .punched_through
            .get_or_init(|| Box::new(Arc::new(portable_atomic::AtomicU64::new(0))));
        reopened
            .0
            .punched_through
            .get_or_init(|| Box::new(Arc::clone(punched)));
        reopened.keep_lost_frames_of(self);
        Ok((reopened, excised))
    }

    /// Installs the tree-wide deletion pause used by checkpoints.
    /// Idempotent: a second call is a no-op.
    pub(crate) fn install_deletion_pause(&self, pause: Arc<DeletionPause>) {
        let _ = self.0.deletion_pause.set(Box::new(pause));
    }

    /// Installs the tree-wide background file deleter. Idempotent.
    #[cfg(feature = "std")]
    pub(crate) fn install_background_deleter(&self, deleter: Arc<crate::BackgroundDeleter>) {
        let _ = self.0.background_deleter.set(Box::new(deleter));
    }

    /// Binds this freshly created blob file to the tree's shared machinery.
    ///
    /// **Every path that makes a new blob file reachable must call this**, for
    /// the same reason its table counterpart exists
    /// ([`Table::bind_to_tree`](crate::Table::bind_to_tree)): a file that
    /// skips it looks healthy and fails silently later. Without the deletion
    /// pause its `Drop` can unlink the file while a checkpoint is capturing —
    /// before the checkpoint links it — and a tight-space prefix punch can
    /// zero bytes the checkpoint has already hard-linked.
    ///
    /// Idempotent per sink, so re-binding is harmless.
    pub(crate) fn bind_to_tree(&self, sinks: &crate::table::TableSinks<'_>) {
        self.install_deletion_pause(Arc::clone(sinks.deletion_pause));
        #[cfg(feature = "std")]
        self.install_background_deleter(Arc::clone(sinks.background_deleter));
    }

    /// The installed deletion pause, so tests can assert that every path
    /// publishing a blob file binds it.
    #[cfg(test)]
    pub(crate) fn deletion_pause_for_test(&self) -> Option<Arc<DeletionPause>> {
        self.0.deletion_pause.get().cloned()
    }

    /// Returns the blob file ID.
    #[must_use]
    pub fn id(&self) -> BlobFileId {
        self.0.id
    }

    /// First LIVE byte of this view: `0` for a whole file, or the frontier a
    /// tight-space relocation left after reclaiming the consumed prefix. The
    /// recorded [`checksum`](Self::checksum) covers `[live_data_start, end)`,
    /// so integrity checks hash from here rather than over the punched prefix.
    #[must_use]
    pub fn live_data_start(&self) -> u64 {
        self.0.live_data_start
    }

    /// The extent this view's committed frontier declares consumed, or `None`
    /// when nothing is.
    ///
    /// Recovery uses it to re-derive a reclaim a previous session could not
    /// finish: the punch intent lived only in that session's queue, and the
    /// superseded view able to re-arm it is gone after a restart, so a blob
    /// prefix a checkpoint's link once deferred would otherwise stay allocated
    /// for the life of the recovered file. Nothing is persisted for this; the
    /// extent follows from `live_data_start`.
    ///
    /// # Errors
    ///
    /// Propagates the TOC read of the file.
    #[cfg(feature = "std")]
    pub(crate) fn committed_reclaimable_prefix(&self) -> crate::Result<Option<(u64, u64)>> {
        reclaimable_prefix(&*self.0.fs, &self.0.path, self.0.live_data_start)
    }

    /// Returns the full blob file checksum.
    #[must_use]
    pub fn checksum(&self) -> Checksum {
        self.0.checksum
    }

    /// Where frame `frame` lies: its first byte and the byte past it, or
    /// `None` for a frame the file does not have.
    #[must_use]
    pub(crate) fn frame_span(&self, frame: u32) -> Option<(u64, u64)> {
        let at = frame as usize;
        let start = *self.0.frames.get(at)?;
        let end = *self.0.frames.get(at + 1)?;
        Some((start, end))
    }

    /// Whether this view still holds frame `frame`: the file has it, and it
    /// lies at or past the live start, not in a reclaimed prefix.
    #[must_use]
    pub(crate) fn holds_frame(&self, frame: u32) -> bool {
        self.frame_span(frame)
            .is_some_and(|(start, _)| start >= self.0.live_data_start)
    }

    /// How many frames the file holds.
    #[must_use]
    pub(crate) fn frame_count(&self) -> usize {
        // The index always ends with the data end: a written and a decoded one
        // both carry it, so it holds at least that one entry.
        self.0.frames.len() - 1
    }

    /// Whether a frame of this file starts at `offset`, or its data ends
    /// there. A chunk is no frame of its own: where one starts is the middle
    /// of its value.
    #[must_use]
    pub(crate) fn is_frame_boundary(&self, offset: u64) -> bool {
        self.0
            .frames
            .binary_search(&offset)
            .is_ok_and(|at| !self.0.frames.is_chunk(at))
    }

    /// The number of the frame that starts at `offset`, if one does: a head,
    /// a single or a block, never a chunk.
    #[cfg(feature = "std")]
    #[must_use]
    pub(crate) fn frame_at_offset(&self, offset: u64) -> Option<u32> {
        let starts = self.0.frames.get(..self.frame_count())?;
        let at = starts.binary_search(&offset).ok()?;
        if self.0.frames.is_chunk(at) {
            return None;
        }
        u32::try_from(at).ok()
    }

    /// The compression applied to this blob file's values (the descriptor a
    /// reader uses to decode each record's on-disk bytes).
    #[must_use]
    pub(crate) fn compression(&self) -> crate::CompressionType {
        self.0.meta.compression
    }

    /// Whether this file decodes with a dictionary of its own, which no other
    /// file holds: its values are copied out decoded, never as its frames.
    #[must_use]
    #[cfg_attr(
        not(zstd_any),
        expect(
            clippy::unused_self,
            reason = "without zstd no file holds a dictionary of its own"
        )
    )]
    pub(crate) fn has_own_dictionary(&self) -> bool {
        #[cfg(zstd_any)]
        return self.0.dictionary_in_file;
        #[cfg(not(zstd_any))]
        false
    }

    /// The bytes of the dictionary of its own this file holds, which a file
    /// its frames are copied into holds too; `0` for none.
    #[cfg(feature = "std")]
    #[must_use]
    #[cfg_attr(
        not(zstd_any),
        expect(
            clippy::unused_self,
            reason = "without zstd no file holds a dictionary of its own"
        )
    )]
    pub(crate) fn own_dictionary_bytes(&self) -> u64 {
        #[cfg(zstd_any)]
        return self
            .0
            .zstd_dictionary
            .as_ref()
            .filter(|_| self.has_own_dictionary())
            .map_or(0, |dict| dict.raw().len() as u64);
        #[cfg(not(zstd_any))]
        0
    }

    /// The lifetime class this file's values were written under; `0` is the
    /// shortest-lived. See
    /// [`KvSeparationOptions::lifetime_groups`](crate::KvSeparationOptions::lifetime_groups).
    ///
    /// It decides only where a relocation writes the values, never whether
    /// the file may be collected.
    #[must_use]
    pub fn lifetime_class(&self) -> u8 {
        self.0.meta.lifetime_class
    }

    /// The file's decoded metadata block (counters, key range, compression).
    #[must_use]
    pub(crate) fn meta(&self) -> &Metadata {
        &self.0.meta
    }

    /// Returns the blob file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.0.path
    }

    /// Returns the blob file accessor.
    #[must_use]
    pub(crate) fn file_accessor(&self) -> &FileAccessor {
        &self.0.file_accessor
    }

    /// Returns the number of items in the blob file.
    #[must_use]
    #[expect(clippy::len_without_is_empty)]
    pub fn len(&self) -> u64 {
        self.0.meta.item_count
    }

    /// Physical on-disk file size in bytes, including the per-entry framing
    /// (V4 header + key) and the metadata block / trailer — not just the
    /// compressed payload (`meta.total_compressed_bytes`). Used as a
    /// conservative upper bound on the transient output of a blob relocation:
    /// the rewritten file re-emits the same framing, so the source file's
    /// physical size bounds the output (and includes the dead blobs a relocation
    /// drops, making it strictly conservative).
    ///
    /// # Errors
    ///
    /// Returns an error if the blob file's size cannot be stat-ed.
    pub(crate) fn physical_size(&self) -> crate::Result<u64> {
        Ok(self.0.fs.metadata(&self.0.path)?.len)
    }

    /// Returns `true` if the blob file is stale (based on the given staleness threshold).
    pub(crate) fn is_stale(&self, frag_map: &FragmentationMap, threshold: f32) -> bool {
        frag_map.get(&self.id()).is_some_and(|x| {
            #[expect(
                clippy::cast_precision_loss,
                reason = "ok to lose precision as this is an approximate calculation"
            )]
            let stale_bytes = x.bytes as f32;
            #[expect(
                clippy::cast_precision_loss,
                reason = "ok to lose precision as this is an approximate calculation"
            )]
            let all_bytes = self.0.meta.total_uncompressed_bytes as f32;
            let ratio = stale_bytes / all_bytes;
            ratio >= threshold
        })
    }

    /// Returns `true` if the blob file has no more incoming references, and can be safely removed from a Version.
    ///
    /// Every object of the file is charged: counted by objects, not bytes, so
    /// a live object of zero bytes keeps its file alive.
    pub(crate) fn is_dead(&self, frag_map: &FragmentationMap) -> bool {
        frag_map
            .get(&self.id())
            .is_some_and(|x| x.len as u64 == self.0.meta.item_count)
    }

    /// [`Self::is_dead`] against `stats` with `pass`, the charges of an
    /// install not merged into them yet, added: whether the install that lands
    /// `pass` leaves the file dead. Reads the two maps in place, with no merged
    /// copy made.
    pub(crate) fn is_dead_after(&self, stats: &FragmentationMap, pass: &FragmentationMap) -> bool {
        let (before, now) = (stats.get(&self.id()), pass.get(&self.id()));
        if before.is_none() && now.is_none() {
            return false;
        }
        // Each count is at most the file's objects, far below `u64::MAX`, so
        // the sum cannot overflow.
        let charged = before.map_or(0, |e| e.len as u64) + now.map_or(0, |e| e.len as u64);
        charged == self.0.meta.item_count
    }
}
