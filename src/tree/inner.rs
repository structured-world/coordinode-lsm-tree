// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::{
    SequenceNumberCounter, TableId,
    compaction::state::CompactionState,
    config::Config,
    deletion_pause::DeletionPause,
    runtime_config::handle::RuntimeConfigHandle,
    stop_signal::StopSignal,
    version::{SuperVersions, Version},
};
use alloc::sync::Arc;
use portable_atomic::AtomicU64;
// no-std: parking_lot is std-only; spin provides the same Mutex/RwLock API
// without an allocator. parking_lot wins on the std hot path (8-byte,
// userspace fast path), so keep it for std and fall back to spin for no_std.
#[cfg(feature = "std")]
use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
#[cfg(not(feature = "std"))]
use spin::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

// RwLock guard aliases: parking_lot's and spin's read/write guards both take
// `<'a, T>` (spin defaults its relax-strategy param to `Spin`), so one alias
// per guard covers both backends.
/// Write guard over the tree's version history. Backend-specific guard type
/// (`parking_lot` under std, `spin` under `no_std`), aliased so
/// [`crate::AbstractTree`] and its impls share one signature.
pub(crate) type VersionsWriteGuard<'a> = RwLockWriteGuard<'a, SuperVersions>;
/// Read guard over the tree's version history. See [`VersionsWriteGuard`].
pub(crate) type VersionsReadGuard<'a> = RwLockReadGuard<'a, SuperVersions>;

// spin's `MutexGuard` (unlike its RwLock guards) has no default relax-strategy
// param, so the Mutex-based aliases name the backend guard explicitly.
/// Guard over the tree's compaction state. See [`VersionsWriteGuard`].
#[cfg(feature = "std")]
pub(crate) type CompactionGuard<'a> = parking_lot::MutexGuard<'a, CompactionState>;
/// Guard over the tree's compaction state. See [`VersionsWriteGuard`].
#[cfg(not(feature = "std"))]
pub(crate) type CompactionGuard<'a> = spin::MutexGuard<'a, CompactionState, spin::Spin>;
/// Guard over the tree's flush-serialization mutex. See [`VersionsWriteGuard`].
#[cfg(feature = "std")]
pub(crate) type FlushGuard<'a> = parking_lot::MutexGuard<'a, ()>;
/// Guard over the tree's flush-serialization mutex. See [`VersionsWriteGuard`].
#[cfg(not(feature = "std"))]
pub(crate) type FlushGuard<'a> = spin::MutexGuard<'a, (), spin::Spin>;

#[cfg(feature = "metrics")]
use crate::metrics::Metrics;

/// Unique tree ID
///
/// Tree IDs are monotonically increasing integers.
pub type TreeId = u64;

/// Unique memtable ID
///
/// Memtable IDs map one-to-one to some table.
pub type MemtableId = u64;

/// Hands out a unique (monotonically increasing) tree ID.
pub(crate) fn get_next_tree_id() -> TreeId {
    static TREE_ID_COUNTER: AtomicU64 = AtomicU64::new(0);
    TREE_ID_COUNTER.fetch_add(1, core::sync::atomic::Ordering::Relaxed)
}

/// A test seam: a callback fired at a coordination point inside the tree.
#[cfg(test)]
pub(crate) type TestHook = Box<dyn Fn() + Send>;

/// Per-tree test seams, fired at lock-coordination points so a test can prove
/// a lock-scope invariant deterministically instead of racing it. They are
/// per-tree fields rather than process statics on purpose: a plain
/// `cargo test` run executes many tests in one process, where a leftover
/// global hook fires inside unrelated tests.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestHooks {
    /// Fired while the CDC scan holds the version-history write guard, so a
    /// test can prove a writer is excluded for that window.
    pub(crate) scan_freeze: std::sync::Mutex<Option<TestHook>>,
    /// Fired by `remove_range` between obtaining the active memtable and
    /// inserting the tombstone, so a test can prove the version-history read
    /// guard spans the whole insert.
    pub(crate) range_write: std::sync::Mutex<Option<TestHook>>,
    /// Fired by `WeakTree::upgrade` between taking its strong handle and
    /// reading the closing flag, so a test can order it against `close`.
    pub(crate) upgrade: std::sync::Mutex<Option<TestHook>>,
}

#[cfg(test)]
impl TestHooks {
    /// Runs the hook in `slot`, if any.
    pub(crate) fn fire(slot: &std::sync::Mutex<Option<TestHook>>) {
        #[expect(clippy::unwrap_used, reason = "test-only seam")]
        let guard = slot.lock().unwrap();
        if let Some(hook) = guard.as_ref() {
            hook();
        }
    }

    /// Installs `hook` into `slot`, replacing any previous one.
    pub(crate) fn install(slot: &std::sync::Mutex<Option<TestHook>>, hook: TestHook) {
        #[expect(clippy::unwrap_used, reason = "test-only seam")]
        slot.lock().unwrap().replace(hook);
    }
}

pub struct TreeInner {
    /// Unique tree ID
    pub id: TreeId,

    /// The tree's liveness, which every tree handle holds through this, and
    /// with it the directory lock, released once the tree is closed.
    pub(crate) life: Arc<crate::close::Life>,

    /// Set by `close`: no weak handle raises the tree from then on.
    pub(crate) closing: core::sync::atomic::AtomicBool,

    /// Hands out a unique (monotonically increasing) memtable ID
    #[doc(hidden)]
    pub memtable_id_counter: SequenceNumberCounter,

    /// Hands out a unique (monotonically increasing) table ID
    #[doc(hidden)]
    pub table_id_counter: SequenceNumberCounter,

    /// The empty table files each tables folder keeps ahead of its tables,
    /// their ids taken from [`Self::table_id_counter`].
    pub(crate) table_files: Arc<crate::table::file_pool::TableFilePools>,

    // This is not really used in the normal tree, but we need it in the blob tree
    /// Hands out a unique (monotonically increasing) blob file ID
    pub(crate) blob_file_id_counter: SequenceNumberCounter,

    pub(crate) version_history: Arc<RwLock<SuperVersions>>,

    /// Lock-free mirror of the latest `SuperVersion` (shared with
    /// [`version_history`](Self::version_history) via
    /// [`SuperVersions::latest_handle`]). The point-read hot path loads this
    /// for `MAX_SEQNO` reads instead of taking the history `RwLock`.
    ///
    /// `std`-only: `arc-swap` is not `#![no_std]`, so the lock-free mirror is
    /// absent under no-std and point reads fall back to the history `RwLock`.
    #[cfg(feature = "std")]
    pub(crate) latest_super_version: Arc<arc_swap::ArcSwap<crate::version::SuperVersion>>,

    /// The gate inserts pass instead of the history lock (shared with
    /// [`version_history`](Self::version_history) via
    /// [`SuperVersions::insert_gate_handle`]).
    #[cfg(feature = "std")]
    pub(crate) insert_gate: Arc<crate::version::insert_gate::InsertGate>,

    /// The current version's L0 run count (shared with
    /// [`version_history`](Self::version_history) via
    /// [`SuperVersions::l0_runs_handle`]).
    pub(crate) l0_runs: Arc<crate::memtable::own_line::OwnLine<core::sync::atomic::AtomicUsize>>,

    /// The bytes the next persist lets go of (shared with
    /// [`version_history`](Self::version_history) via
    /// [`SuperVersions::held_handle`]).
    pub(crate) held_bytes: Arc<portable_atomic::AtomicU64>,

    pub(crate) compaction_state: Arc<Mutex<CompactionState>>,

    /// Tree configuration
    pub config: Arc<Config>,

    /// Compaction may take a while; setting the signal to `true`
    /// will interrupt the compaction and kill the worker.
    pub(crate) stop_signal: StopSignal,

    /// Used by major compaction to be the exclusive compaction going on.
    ///
    /// Minor compactions use `major_compaction_lock.read()` instead, so they
    /// can be concurrent next to each other.
    pub(crate) major_compaction_lock: RwLock<()>,

    /// Serializes flush operations.
    pub(crate) flush_lock: Mutex<()>,

    /// The sequence numbers of synced flushes, shared with the version
    /// history, which records in every manifest how far they are decided.
    pub(crate) flush_seqs: Arc<crate::version::FlushSeqs>,

    /// Whether the backend syncs files one at a time, shared with the version
    /// history and read here without its lock.
    pub(crate) serial_syncs: Arc<crate::version::SerialSyncs>,

    /// Tree-wide gate that defers SST / blob-file deletions while a
    /// [`Tree::create_checkpoint`](crate::AbstractTree::create_checkpoint) is in
    /// flight. Acquired by checkpoint code via
    /// [`DeletionPause::acquire`]; consulted by [`Drop`] impls on
    /// [`Table`](crate::Table) and [`BlobFile`](crate::BlobFile).
    pub(crate) deletion_pause: Arc<DeletionPause>,

    /// Tree-wide background file deleter. Installed into every table / blob
    /// file so an obsolete file's directory-entry `unlink` runs off the
    /// foreground path (its blocks are freed synchronously at the Drop site).
    /// Held here so the deleter — and its worker thread — outlives every table
    /// (each table holds a clone, so the worker drains and joins only once the
    /// last reference, including this one, is dropped).
    // std-only: the deleter spawns a thread. A no_std build keeps the
    // synchronous Drop path and never constructs one.
    #[cfg(feature = "std")]
    pub(crate) background_deleter: Arc<crate::BackgroundDeleter>,

    /// Tree-wide ECC heal-hint sink. A block read that recovers a payload from
    /// its Page-ECC parity, and confirms the on-disk fault is persistent via a
    /// cache-bypassing re-read, records the SST id here. The compaction picker
    /// drains it to rewrite the faulty file clean. Installed into every table so
    /// the read path can record without a back-reference to the tree.
    pub(crate) heal_hints: Arc<crate::heal_hints::HealHints>,

    /// Whether the tree's filters exceed the budget its filter advisor
    /// allocates, shared with its flushes and compactions.
    pub(crate) filter_budget: Arc<crate::filter_budget::FilterBudget>,

    /// The tree's compaction I/O budget, shared by every compaction this tree
    /// runs: the limiter supplied through
    /// [`Config::compaction_rate_limiter`](crate::Config::compaction_rate_limiter),
    /// which other trees may hold too, or one built once from
    /// [`Config::compaction_rate_limit`](crate::Config::compaction_rate_limit).
    ///
    /// It lives here, rather than being built per invocation, because the
    /// configured figure is bytes per second for the TREE: a bucket per
    /// compaction would multiply the rate by however many run at once (a
    /// regular compaction takes only `major_compaction_lock.read()`, so
    /// several do), and would hand out the constructor's one-second burst
    /// again on every invocation — a burst the bucket is meant to earn by
    /// idling.
    ///
    /// The bucket is `no_std`-clean (`spin` + `portable_atomic` + `core`), but
    /// under `no_std` it does not throttle: there is no ambient monotonic clock
    /// there, so
    /// [`request_interruptible`](crate::rate_limiter::RateLimiter::request_interruptible)
    /// and
    /// [`request_abortable`](crate::rate_limiter::RateLimiter::request_abortable)
    /// only honour the stop signal. Holding the bucket per tree is what makes
    /// the rate correct once a caller-provided clock is wired in.
    pub(crate) compaction_rate_limiter: Arc<crate::rate_limiter::RateLimiter>,

    /// The pool this tree's compactions reserve the room for their outputs
    /// in: the one supplied through
    /// [`Config::compaction_capacity`](crate::Config::compaction_capacity),
    /// which other trees may hold too, or one of its own. Held here, as the
    /// rate limiter is, so every compaction of the tree reserves in one pool.
    pub(crate) compaction_capacity: Arc<crate::CapacityPool>,

    /// The budget writes paced under backpressure slowdown draw on: the
    /// limiter supplied through
    /// [`Config::write_rate_limiter`](crate::Config::write_rate_limiter), or
    /// one built once from
    /// [`Config::write_rate_limit`](crate::Config::write_rate_limit). Held
    /// for the tree's life for the reason the compaction limiter is.
    pub(crate) write_rate_limiter: Arc<crate::rate_limiter::RateLimiter>,

    /// Runtime-toggleable configuration. Lockless atomic snapshot.
    ///
    /// Reachable through the public Tree API
    /// ([`crate::Tree::runtime_config`] /
    /// [`crate::Tree::update_runtime_config`]). Manifest-touching
    /// write paths — `version::persist_version`,
    /// `compaction::worker::Options`, and the flush /
    /// ingestion sites that drive them — load a snapshot of this
    /// handle to pick the manifest writer's `BlockTransform`
    /// variant (footer mirror on/off, `page_ecc`, encryption). SST
    /// data-block write paths still consume the static
    /// `Config::page_ecc` only — wiring through the SST writer
    /// is a follow-up. Read paths stay config-independent: each
    /// Block self-describes via its own header.
    //
    // no-std: Tree itself is std-bound. For no_std consumers needing
    // runtime-toggleable config, use spin::RwLock<RuntimeConfig> as
    // alternative (slower hot path, but compiles under alloc-only).
    pub(crate) runtime_config: Arc<RuntimeConfigHandle>,

    /// Insert-time per-KV digest gate, mirrored from the runtime config so
    /// the write hot path reads one relaxed byte instead of taking an
    /// `ArcSwap` guard per insert. `0` = no insert-time digest (`Off` or
    /// `AtBlockCompile`); otherwise the algorithm's `wire_tag() + 1`. See
    /// [`kv_digest_at_insert_gate`]. Rewritten by
    /// [`crate::Tree::update_runtime_config`], the only runtime-config
    /// mutation point.
    pub(crate) kv_digest_at_insert: portable_atomic::AtomicU8,

    /// Storage-admission used-bytes cache, stamped with the version it was
    /// computed for. The admission gate (`Tree::compute_write_admission`) must
    /// not re-stat every live file on each gated write — that would make
    /// admission O(file count). The live file set only changes when a new
    /// version is installed (flush / compaction), so the physical footprint is
    /// computed once per version and reused until the version id moves.
    ///
    /// The `(version_id, used_bytes, disk_free)` triple is kept behind a single
    /// `Mutex` so the stamp and the two byte counts are always read and
    /// published together as one coherent snapshot — independent atomics could
    /// let a reader pair a matching stamp with values from a different
    /// computation. `None` is the unset state (no sentinel `version_id`, since
    /// every `u64` is a valid id); also reset on `update_runtime_config` to
    /// force a fresh disk-free probe when an operator changes the budget.
    ///
    /// `used_bytes` is recomputed only on a version change (it is version-
    /// stable); `disk_free` is also re-probed when the sample's age exceeds a
    /// short TTL, so a disk filled by another process between flushes is seen
    /// within that window — without a `statfs`/`statvfs` syscall per write. The
    /// trailing `Instant` is the sample time; `update_runtime_config` resets the
    /// whole entry to `None` for an immediate re-probe.
    pub(crate) admission_used_cache: Mutex<Option<(u64, u64, u64, crate::time::Instant)>>,

    #[doc(hidden)]
    #[cfg(feature = "metrics")]
    pub metrics: Arc<Metrics>,

    /// Per-tree test seams (see [`TestHooks`]).
    #[cfg(test)]
    pub(crate) test_hooks: TestHooks,
}

impl TreeInner {
    /// Makes every flush installed so far durable (see
    /// [`AbstractTree::persist_flushes`](crate::AbstractTree::persist_flushes)).
    ///
    /// The files the deferred flushes wrote are synced without the version
    /// lock, so flushes and reads go on meanwhile; under the lock only the
    /// files flushed in between are synced before the manifest is written.
    pub(crate) fn persist_flushes(&self) -> crate::Result<()> {
        let pending = self.version_history.read().unsynced_files();
        if !pending.is_empty() {
            SuperVersions::sync_unsynced(
                &pending,
                self.config.sync_mode,
                self.runtime_config.load().io.sync_schedule(
                    false,
                    self.serial_syncs.get(&*self.config.fs, &self.config.path),
                ),
                (&*self.config.fs, &self.config.path),
            )?;
        }
        let mut versions = self.version_history.write();
        versions.forget_synced(&pending);
        versions.persist_current(
            &self.config.path,
            &*self.config.fs,
            self.runtime_config.load_full(),
            self.config.encryption.clone(),
        )
    }

    /// The current version and the files deferred flushes left unsynced that
    /// it names, read under one lock: a flush installed between two reads
    /// would be named by the version and missing from the files.
    #[cfg(feature = "std")]
    pub(crate) fn current_version_and_unsynced(
        &self,
    ) -> (Version, Vec<crate::version::UnsyncedFile>) {
        let versions = self.version_history.read();
        let version = versions.latest_version_ref().version.clone();
        let unsynced = versions.unsynced_named_by(&version);
        drop(versions);
        (version, unsynced)
    }

    pub(crate) fn create_new(
        mut config: Config,
        // The cross-process directory lock acquired by `Tree::open` before the
        // manifest probe; held by the tree's `Life` until it is closed.
        #[cfg(feature = "std")] directory_lock: Option<Box<dyn crate::fs::FsFile>>,
    ) -> crate::Result<Self> {
        let version = Version::new(
            0,
            if config.kv_separation_opts.is_some() {
                crate::TreeType::Blob
            } else {
                crate::TreeType::Standard
            },
        );
        // Seed the runtime snapshot for the first persist from the
        // Config-supplied initial RuntimeConfig (defaults to
        // `RuntimeConfig::default()` when the caller never touched
        // `Config::with_runtime_config`). Reused below to initialize
        // the Tree's `RuntimeConfigHandle` so the on-disk manifest
        // bytes and the live runtime handle agree on byte zero.
        let initial_runtime = Arc::new(config.initial_runtime_config.clone());
        let routes = crate::version::routes::of(&config);
        crate::version::persist_version_with(
            &config.path,
            &version,
            config.comparator.name(),
            &*config.fs,
            Arc::clone(&initial_runtime),
            config.encryption.clone(),
            config.sync_mode,
            0,
            &routes,
        )?;

        let comparator = config.comparator.clone();
        let sync_mode = config.sync_mode;
        let life = crate::close::Life::new(
            #[cfg(feature = "std")]
            directory_lock,
        );
        let table_id_counter = SequenceNumberCounter::default();
        let table_files = Arc::new(crate::table::file_pool::TableFilePools::for_tree(
            table_id_counter.clone(),
            config.table_file_pool,
            sync_mode,
            config.table_file_refill,
            Arc::clone(&life),
        ));
        // Built before `config` is moved into the Arc below.
        let compaction_rate_limiter = config.tree_compaction_rate_limiter();
        // A strategy reads the compaction budget from the config: given the
        // live limiter, it sees a rate changed after open.
        config.live_compaction_rate_limiter = Some(Arc::clone(&compaction_rate_limiter));
        let compaction_capacity = config.tree_compaction_capacity();
        let write_rate_limiter = config.tree_write_rate_limiter();
        // A compaction throttled by the limiter sleeps until its deadline;
        // dropping the tree has to wake it.
        let stop_signal = StopSignal::default();
        #[cfg(feature = "std")]
        stop_signal.wake_on_stop(&compaction_rate_limiter);

        // The first persist above wrote and installed the full snapshot
        // `v{version.id()}`, so that id is the initial manifest snapshot.
        let snapshot_id = version.id();
        let filter_budget = Arc::<crate::filter_budget::FilterBudget>::default();
        let flush_seqs = Arc::<crate::version::FlushSeqs>::default();
        let mut super_versions = SuperVersions::new(
            version,
            &comparator,
            sync_mode,
            snapshot_id,
            config.manifest_log_rotate_bytes,
            Arc::clone(&flush_seqs),
        )
        .with_routes(routes);
        if config.filter_advisor.is_some() {
            super_versions = super_versions.with_filter_budget(Arc::clone(&filter_budget));
        }
        #[cfg(feature = "std")]
        let latest_super_version = super_versions.latest_handle();
        #[cfg(feature = "std")]
        let insert_gate = super_versions.insert_gate_handle();
        let l0_runs = super_versions.l0_runs_handle();
        let serial_syncs = super_versions.serial_syncs();
        #[cfg(feature = "metrics")]
        let metrics = Metrics::default();
        #[cfg(feature = "metrics")]
        let super_versions = super_versions.with_held(Arc::clone(&metrics.held_bytes));
        let held_bytes = super_versions.held_handle();
        #[cfg(feature = "std")]
        if let Some(budget) = &config.write_buffer_budget {
            budget.register(Arc::downgrade(&latest_super_version));
        }

        let id = get_next_tree_id();
        Ok(Self {
            id,
            deletion_pause: DeletionPause::for_tree(Arc::clone(&life)),
            #[cfg(feature = "std")]
            background_deleter: Arc::new(crate::BackgroundDeleter::for_tree(
                None,
                Arc::clone(&life),
                Arc::clone(&config.cache),
                id,
            )),
            life,
            closing: core::sync::atomic::AtomicBool::new(false),
            memtable_id_counter: SequenceNumberCounter::new(1),
            table_id_counter,
            table_files,
            blob_file_id_counter: SequenceNumberCounter::default(),
            config: Arc::new(config),
            version_history: Arc::new(RwLock::new(super_versions)),
            #[cfg(feature = "std")]
            latest_super_version,
            #[cfg(feature = "std")]
            insert_gate,
            l0_runs,
            held_bytes,
            stop_signal,
            major_compaction_lock: RwLock::default(),
            flush_lock: Mutex::default(),
            flush_seqs,
            serial_syncs,
            compaction_state: Arc::new(Mutex::new(CompactionState::default())),
            heal_hints: crate::heal_hints::HealHints::new_shared(initial_runtime.auto_heal),
            filter_budget,
            compaction_rate_limiter,
            compaction_capacity,
            write_rate_limiter,
            kv_digest_at_insert: portable_atomic::AtomicU8::new(kv_digest_at_insert_gate(
                &initial_runtime,
            )),
            runtime_config: Arc::new(RuntimeConfigHandle::new((*initial_runtime).clone())),
            admission_used_cache: Mutex::new(None),

            #[cfg(feature = "metrics")]
            metrics: metrics.into(),

            #[cfg(test)]
            test_hooks: TestHooks::default(),
        })
    }

    pub fn get_next_table_id(&self) -> TableId {
        self.table_id_counter.next()
    }
}

/// Encodes the insert-time per-KV digest gate for
/// [`TreeInner::kv_digest_at_insert`]: `0` when inserts carry no digest
/// (`KvChecksumComputePoint::AtBlockCompile`, or checksums `Off`),
/// otherwise the configured algorithm's `wire_tag() + 1`. Decode with
/// [`kv_digest_algo_from_gate`].
pub(crate) fn kv_digest_at_insert_gate(rc: &crate::runtime_config::RuntimeConfig) -> u8 {
    use crate::runtime_config::{KvChecksumComputePoint, KvChecksumPolicy};
    if matches!(
        rc.kv_checksum_compute_point,
        KvChecksumComputePoint::AtInsert
    ) && !matches!(rc.kv_checksums, KvChecksumPolicy::Off)
    {
        rc.kv_checksum_algo.wire_tag() + 1
    } else {
        0
    }
}

/// Inverse of [`kv_digest_at_insert_gate`]: the algorithm an insert must
/// digest with, or `None` when inserts carry no digest.
#[inline]
pub(crate) fn kv_digest_algo_from_gate(
    gate: u8,
) -> Option<crate::runtime_config::ChecksumAlgorithm> {
    // `gate - 1` is a wire tag this process wrote itself, so the decode
    // cannot fail; a `None` here would only mean a corrupt byte.
    gate.checked_sub(1)
        .and_then(crate::runtime_config::ChecksumAlgorithm::from_wire_tag)
}

impl Drop for TreeInner {
    fn drop(&mut self) {
        log::debug!("Dropping TreeInner");

        log::trace!("Sending stop signal to compactors");
        self.stop_signal.send();

        // The cache outlives the tree where trees share it: its row gate for
        // this tree's id goes with the tree.
        self.config.cache.forget_tree(self.id);

        // A tree closing persists its flushes: deferred ones, so a reopen
        // needs no replay of them; self-described ones, so the manifest names
        // their tables and a reopen that misses one refuses rather than takes
        // it for a flush that never returned. A failure loses nothing: what a
        // deferred flush held is still in the caller's log, and a
        // self-described flush is durable without the manifest.
        // Once the manifest names every flush, the close says so, and the next
        // open needs no route of this one to find a flush (see
        // `version::routes`).
        match self.persist_flushes() {
            Ok(()) => {
                let recorded = self
                    .version_history
                    .write()
                    .record_clean_close(&self.config.path, &*self.config.fs);
                if let Err(e) = recorded {
                    log::warn!("closing tree: could not record the clean close: {e}");
                }
            }
            Err(e) => {
                log::warn!("closing tree: could not persist its flushes: {e}");
                // The manifest on disk stays the one an open reads: the files
                // it names, which deferred compactions let go of in memory,
                // and the retained flushes stay with it.
                self.version_history.read().keep_what_an_open_needs();
            }
        }

        // A pool shared by trees that come and go would keep every one's
        // account otherwise.
        self.compaction_capacity.forget(self.id);
    }
}
