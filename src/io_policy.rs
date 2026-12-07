// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What a flush does on the device under a tree, chosen from the device's I/O
//! scheduler.
//!
//! An I/O scheduler that serves each queue in turn and idles for its next
//! request (BFQ) and one that does not (`mq-deadline`, `none`) reward opposite
//! choices on the flush path: what halves a flush's syncs on one doubles them
//! on the other. Which one a device runs is a property of its physical
//! location, so an [`IoPolicy`] asks it once per location (a backend's volume)
//! and keeps the answer with the trees open on it. A tree takes the strategy
//! into its [`RuntimeConfig`](crate::runtime_config::RuntimeConfig) when it
//! opens, and [`IoPolicy::refresh`] asks the location again and hands every
//! tree open on it the strategy for what it runs now. A flush finds the
//! strategy in the runtime configuration it loads anyway: it never asks.

use crate::fs::Fs;
use crate::path::Path;
use crate::runtime_config::handle::RuntimeConfigHandle;
use alloc::sync::Arc;

/// What a flush does on the device under its tree.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct IoStrategy {
    /// A flush one of whose files started writeback while written syncs its
    /// files one after another rather than side by side.
    ///
    /// BFQ serves the writeback such a file started from its asynchronous
    /// queue and idles between the queues of syncs issued side by side: a
    /// flush of 2.5 MB synced its table and blob file 25% faster one after
    /// the other, one of 18 MB 15% faster. A flush of 256 KB, which started
    /// no writeback, synced them 6% faster side by side, as every flush does
    /// under a scheduler that does not idle.
    serial_after_writeback: bool,
    /// The refill of a table file pool that a write's claim starts waits
    /// until the write's install has synced, rather than run beside it.
    ///
    /// Under BFQ the batch's files and folder sync, issued from another
    /// thread beside a new tree's first flush, took that flush to 105 ms at
    /// p99 against 7 with the batch after it. Under `mq-deadline` the same
    /// refill beside the flush made the flush's table name durable before
    /// its install synced the folder: the first flush of a new tree took
    /// 0.7 ms longer (1.4 ms with a blob file) with the batch held.
    refill_after_install: bool,
    /// Syncs issued side by side go to the backend as one batch
    /// ([`Fs::sync_many`]), which the std backend on Linux submits from one
    /// thread to an `io_uring`, rather than on threads of their own.
    ///
    /// A scheduler that serves each thread's queue in turn idles between the
    /// threads' syncs; one queue it does not. Elsewhere the ring costs: a
    /// flush syncing its table and folder took 0.45-0.5 ms longer through it
    /// than on threads, on ext4 and on Btrfs (`mq-deadline`).
    batch_syncs: bool,
    /// A cold read of a large value with frames of its own is issued as
    /// several requests at once, each on a thread started for it.
    ///
    /// Under a scheduler that serves each queue in turn (BFQ), on a device
    /// that does not rotate, the requests of threads just started overlap: a
    /// cold 1 MiB value read in 0.86 ms against 1.25 ms in one request, a
    /// 4 MiB one in 3.1 ms against 4.5 ms, at p99 2.6 against 3.4 and 7.5
    /// against 9.7. Everywhere else measured the parts lost: under
    /// `mq-deadline` on the same kind of device a 1 MiB value took 1.6 to
    /// 1.8 times one request, and under BFQ on rotating disks 1.4 to 1.7
    /// times. So does a device nothing is known about read in one request.
    cold_read: ColdRead,
    /// A cold table block of 4 MiB or more is read as requests one after
    /// another through a descriptor on the kernel's readahead.
    ///
    /// On a device that does not rotate the kernel reads ahead of each
    /// request while the next is asked and leaves the block in large folios:
    /// against `RocksDB` a cold 4 MiB value read at 0.54-0.56 of its time
    /// against 0.82, p99 0.78-0.79 against 0.81, and warm reads of it after
    /// at 0.67 against 0.78. On rotating disks the window it reads past the
    /// block held the p99 at 1.02-1.05 against 0.98-1.01.
    large_cold_read: LargeColdRead,
}

/// How a cold table block of 4 MiB or more is read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum LargeColdRead {
    /// As the smaller ones are ([`ColdRead`]).
    #[default]
    AsOthers,
    /// As requests one after another on the kernel's readahead.
    InOrder,
}

/// How a cold read of a large value with frames of its own is issued.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ColdRead {
    /// As one request.
    #[default]
    Whole,
    /// As several requests at once.
    InParts,
}

/// How a batch of syncs is issued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SyncSchedule {
    /// One after another, on the calling thread.
    OneAtATime,
    /// Side by side, each file on a thread of its own.
    SideBySide,
    /// Side by side, as one batch to the backend ([`Fs::sync_many`]).
    Batched,
}

impl IoStrategy {
    /// Syncs side by side and refills beside the write: a device whose
    /// scheduler does not idle between queues, or one nothing is known about.
    pub(crate) const NONE: Self = Self {
        serial_after_writeback: false,
        refill_after_install: false,
        batch_syncs: false,
        cold_read: ColdRead::Whole,
        large_cold_read: LargeColdRead::AsOthers,
    };

    /// The strategy for a device whose I/O scheduler idles between queues
    /// (`idles`), or does not, with nothing known of the device itself.
    pub(crate) const fn for_scheduler(idles: bool) -> Self {
        Self {
            serial_after_writeback: idles,
            refill_after_install: idles,
            batch_syncs: idles,
            cold_read: ColdRead::Whole,
            large_cold_read: LargeColdRead::AsOthers,
        }
    }

    /// This strategy on a device that rotates (`Some(true)`), does not, or
    /// does not say: a cold read is issued in parts only under a scheduler
    /// that idles between queues on a device known not to rotate, the one
    /// pairing it measured faster on, and a cold large table block is read
    /// in order only on a device known not to rotate.
    #[must_use]
    pub(crate) const fn on_device(mut self, rotates: Option<bool>) -> Self {
        let solid = matches!(rotates, Some(false));
        self.cold_read = if self.batch_syncs && solid {
            ColdRead::InParts
        } else {
            ColdRead::Whole
        };
        self.large_cold_read = if solid {
            LargeColdRead::InOrder
        } else {
            LargeColdRead::AsOthers
        };
        self
    }

    /// The strategy for the device under `path` on `fs`, asked now.
    fn ask(fs: &dyn Fs, path: &Path) -> Self {
        Self::for_scheduler(fs.idles_between_io_queues(path)).on_device(fs.device_rotates(path))
    }

    /// Whether a cold read of a large value with frames of its own is issued
    /// in parts.
    pub(crate) const fn splits_cold_reads(self) -> bool {
        matches!(self.cold_read, ColdRead::InParts)
    }

    /// Whether a cold table block of 4 MiB or more is read in order on the
    /// kernel's readahead.
    pub(crate) const fn reads_cold_in_order(self) -> bool {
        matches!(self.large_cold_read, LargeColdRead::InOrder)
    }

    /// How a lookup takes a cold large block or value under this strategy.
    pub(crate) const fn cold_reads(self) -> crate::table::util::ColdReads {
        crate::table::util::ColdReads {
            splits: self.splits_cold_reads(),
            in_order: self.reads_cold_in_order(),
        }
    }

    /// Whether the scheduler this strategy was chosen for idles between
    /// queues.
    #[cfg(feature = "std")]
    const fn idles(self) -> bool {
        self.batch_syncs
    }

    /// How a batch of syncs is issued, given whether one of its files started
    /// writeback while it was written and whether the backend syncs one file
    /// at a time ([`FsCapabilities::serial_syncs`](crate::fs::FsCapabilities::serial_syncs)).
    pub(crate) const fn sync_schedule(
        self,
        started_writeback: bool,
        backend_serial: bool,
    ) -> SyncSchedule {
        if backend_serial || self.serial_syncs(started_writeback) {
            SyncSchedule::OneAtATime
        } else if self.batch_syncs {
            SyncSchedule::Batched
        } else {
            SyncSchedule::SideBySide
        }
    }

    /// Whether a pool refill a write's claim starts waits for the write's
    /// install.
    pub(crate) const fn refill_after_install(self) -> bool {
        self.refill_after_install
    }

    /// Whether a flush syncs its files one after another, given whether one
    /// of them started writeback while it was written.
    pub(crate) const fn serial_syncs(self, started_writeback: bool) -> bool {
        self.serial_after_writeback && started_writeback
    }
}

/// What the I/O schedulers of the devices trees open on do, asked once per
/// location (a backend's volume), with the trees open on each.
///
/// A tree takes it from its [`Config`](crate::Config)
/// ([`use_io_policy`](crate::Config::use_io_policy)); one shared by the trees
/// a process opens asks each device once for all of them, and
/// [`Self::refresh`] reaches every one of them. A location stays after its
/// last tree closes, holding only its answer (a few dozen bytes per volume):
/// asking a device took up to 0.47 ms, and its answer changes only with its
/// scheduler.
///
/// Without `std` it keeps nothing: there is no scheduler to ask, and every
/// tree runs the configured writeback and syncs.
///
/// # Examples
///
/// ```
/// use lsm_tree::{AbstractTree, Config, IoPolicy, SequenceNumberCounter};
/// use std::sync::Arc;
///
/// let policy = Arc::new(IoPolicy::new());
/// let folder = tempfile::tempdir()?;
/// let tree = Config::new(
///     folder.path().join("a"),
///     SequenceNumberCounter::default(),
///     SequenceNumberCounter::default(),
/// )
/// .use_io_policy(Arc::clone(&policy))
/// .open()?;
/// // After a device's scheduler changed, every tree on it follows.
/// let _idles = policy.refresh(&lsm_tree::fs::StdFs, folder.path());
/// # drop(tree);
/// # Ok::<(), lsm_tree::Error>(())
/// ```
#[derive(Default)]
pub struct IoPolicy {
    /// Every location a tree given this policy opened on. Its lock covers
    /// only finding a location; nothing is asked under it.
    #[cfg(feature = "std")]
    locations: registry::Locations,
}

impl core::fmt::Debug for IoPolicy {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("IoPolicy").finish_non_exhaustive()
    }
}

impl IoPolicy {
    /// A policy that has asked no device yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes the strategy for the location of `path` on `fs` into the
    /// runtime configuration `handle` holds, and keeps `handle` with the
    /// location so a later [`Self::refresh`] reaches it. The location is
    /// asked only when no tree has asked about it before.
    pub(crate) fn attach(&self, fs: &dyn Fs, path: &Path, handle: &Arc<RuntimeConfigHandle>) {
        #[cfg(feature = "std")]
        registry::attach(&self.locations, fs, path, handle);
        #[cfg(not(feature = "std"))]
        handle.set_io_strategy(IoStrategy::ask(fs, path));
    }

    /// Switches every tree open with this policy on the location of `path` to
    /// the strategy for the I/O scheduler its device runs now.
    ///
    /// Call it after the scheduler of a device has been changed (for example
    /// through `/sys/block/<disk>/queue/scheduler`): trees opened before keep
    /// the strategy they opened with until then.
    ///
    /// A tree reaches a refresh through the volume [`Fs::volume_id`] names
    /// for its folder. A tree opened on a backend that names none, and every
    /// tree in a build without `std`, keeps the strategy it opened with:
    /// reopen it to take a new one.
    ///
    /// Returns whether the device's scheduler idles between queues (BFQ).
    pub fn refresh(&self, fs: &dyn Fs, path: &Path) -> bool {
        #[cfg(feature = "std")]
        return registry::refresh(&self.locations, fs, path);
        #[cfg(not(feature = "std"))]
        fs.idles_between_io_queues(path)
    }
}

/// The locations a policy asked about, with the trees open on each.
#[cfg(feature = "std")]
mod registry {
    use super::IoStrategy;
    use crate::fs::Fs;
    use crate::path::Path;
    use crate::runtime_config::handle::RuntimeConfigHandle;
    use alloc::sync::{Arc, Weak};
    use alloc::vec::Vec;

    /// The locations of one policy.
    pub(super) type Locations = parking_lot::Mutex<Vec<Arc<Location>>>;

    /// One physical location: a backend's volume, what its scheduler was
    /// found to do, and the runtime configurations of the trees open on it
    /// (a closed one's is let go at the next attach).
    pub(super) struct Location {
        backend: Option<u64>,
        volume: u64,
        /// Its own lock, under which the location is asked and its answer
        /// set in its trees: a slow device holds up only the trees on it.
        state: parking_lot::Mutex<State>,
    }

    struct State {
        /// The strategy for what the device and its scheduler do; `None`
        /// until the first tree's ask.
        strategy: Option<IoStrategy>,
        trees: Vec<Weak<RuntimeConfigHandle>>,
    }

    /// The location `backend` names `volume`, made when none was before: an
    /// attach and a refresh of one location meet at one entry and its lock.
    fn location(locations: &Locations, backend: Option<u64>, volume: u64) -> Arc<Location> {
        let mut held = locations.lock();
        if let Some(known) = held
            .iter()
            .find(|at| at.backend == backend && at.volume == volume)
        {
            return Arc::clone(known);
        }
        let location = Arc::new(Location {
            backend,
            volume,
            state: parking_lot::Mutex::new(State {
                strategy: None,
                trees: Vec::new(),
            }),
        });
        held.push(Arc::clone(&location));
        drop(held);
        location
    }

    /// Sets in `handle` the strategy for the location of `path`, asking it
    /// only when no tree has before, and keeps `handle` with it. A backend
    /// that names no volume for `path` is asked each time and kept nowhere.
    ///
    /// The strategy is set under the location's lock, as a refresh sets its
    /// own: the one a tree runs is always the one its location records.
    pub(super) fn attach(
        locations: &Locations,
        fs: &dyn Fs,
        path: &Path,
        handle: &Arc<RuntimeConfigHandle>,
    ) {
        let Some(volume) = fs.volume_id(path) else {
            handle.set_io_strategy(IoStrategy::ask(fs, path));
            return;
        };
        let location = location(locations, fs.backend_id(), volume);
        let mut state = location.state.lock();
        state.trees.retain(|tree| tree.strong_count() > 0);
        state.trees.push(Arc::downgrade(handle));
        // Asked under the location's lock: two trees opening on one new
        // location ask it once.
        let strategy = *state
            .strategy
            .get_or_insert_with(|| IoStrategy::ask(fs, path));
        handle.set_io_strategy(strategy);
        drop(state);
    }

    /// Asks the location of `path` what it does now and sets the strategy for
    /// it in every tree still open on it, both under the location's lock: of
    /// two refreshes, the one that asked last is the one the trees run, and a
    /// tree attaching meanwhile takes the answer of whichever asks after the
    /// other. Returns what the location does.
    pub(super) fn refresh(locations: &Locations, fs: &dyn Fs, path: &Path) -> bool {
        let Some(volume) = fs.volume_id(path) else {
            return fs.idles_between_io_queues(path);
        };
        // Two custom backends that both name no backend and report the same
        // volume share one entry, as they do on attach: the answer only picks
        // a write batching policy, so a wrong one costs speed, never data.
        let location = location(locations, fs.backend_id(), volume);
        let mut state = location.state.lock();
        let strategy = IoStrategy::ask(fs, path);
        state.strategy = Some(strategy);
        state.trees.retain(|tree| tree.strong_count() > 0);
        for tree in state.trees.iter().filter_map(Weak::upgrade) {
            tree.set_io_strategy(strategy);
        }
        drop(state);
        strategy.idles()
    }
}

#[cfg(test)]
mod tests;
