// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::Tree;
use crate::{
    BlobIndirection, SeqNo, UserKey, UserValue, compaction::output_ledger::OutputLedger,
    config::FilterPolicyEntry, fs::Fs, rate_limiter::RateLimiter, table::multi_writer::MultiWriter,
    version::SuperVersions,
};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::{string::ToString, vec::Vec};
use core::cmp::Ordering;

use crate::path::PathBuf;

pub(crate) const INITIAL_CANONICAL_LEVEL: usize = 1;

/// The files an ingestion has created that no version names, removed when this
/// drops: an ingestion that ends in any way but its install gives their room
/// back at once rather than at the next open.
pub(crate) struct UninstalledFiles<'a> {
    tree: &'a Tree,
    ledger: OutputLedger,
}

impl<'a> UninstalledFiles<'a> {
    fn new(tree: &'a Tree) -> Self {
        Self {
            tree,
            ledger: OutputLedger::for_cleanup(),
        }
    }

    /// The ledger the ingestion's writers record their files in.
    pub(crate) fn ledger(&self) -> OutputLedger {
        self.ledger.clone()
    }

    /// Installs the files into `versions` by `install`: once installed, or if
    /// a power loss may still make them so, they are no longer the ingestion's
    /// to remove.
    pub(crate) fn install<T>(
        &self,
        versions: &mut SuperVersions,
        install: impl FnOnce(&mut SuperVersions) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let installed = self.ledger.install_with(|| install(versions));
        if let Err(crate::Error::InstallOutcomeUnknown(_)) = &installed {
            versions.keep_outputs(
                self.ledger
                    .keep_uninstalled(self.tree.id, self.tree.config.descriptor_table.clone()),
            );
        }
        installed
    }
}

impl Drop for UninstalledFiles<'_> {
    fn drop(&mut self) {
        self.ledger
            .remove_uninstalled(self.tree.id, self.tree.config.descriptor_table.as_deref());
    }
}

/// What the install of a replacing ingestion takes the files it wrote on.
#[derive(Clone, Copy)]
pub(crate) enum PreparedFiles {
    /// The writes having succeeded.
    TrustedAsWritten,
    /// Each file reading back with the digest taken while it was written.
    ReadBack,
}

/// Reads every file an ingestion wrote whole, each through the file system it
/// was written through, and compares it with the digest taken while it was
/// written: `tables` in `folder` on `level_fs`, and `blob_files`.
///
/// Every byte read is charged to `limiter`, whose rate the reads keep to, so
/// the caller holds no lock a reader or a writer needs.
///
/// # Errors
///
/// [`PreparedFileMismatch`](crate::Error::PreparedFileMismatch) or
/// [`PreparedFileUnreadable`](crate::Error::PreparedFileUnreadable) for the
/// first file that fails.
pub(crate) fn read_back(
    folder: &crate::path::Path,
    level_fs: &dyn Fs,
    tables: &[(crate::TableId, crate::Checksum)],
    blob_files: &[crate::BlobFile],
    limiter: &RateLimiter,
) -> crate::Result<()> {
    let mut buf = alloc::vec![0; crate::file::DIGEST_CHUNK];
    let mut check = |file: crate::TreeFile, fs: &dyn Fs, path: &crate::path::Path, expected| {
        // Under a rate, a portion at a time, as every paced read: the other
        // users of a shared limiter are served between the portions.
        let chunk_len = if limiter.rate() > 0 {
            buf.len().min(crate::table::util::PACE_PORTION)
        } else {
            buf.len()
        };
        let (chunk, _) = buf.split_at_mut(chunk_len);
        let got = fs
            .open(path, &crate::fs::FsOpenOptions::new().read(true))
            .map_err(crate::Error::from)
            .and_then(|opened| digest_paced(&*opened, chunk, limiter))
            .map_err(|cause| crate::Error::PreparedFileUnreadable {
                file,
                cause: alloc::boxed::Box::new(cause),
            })?;
        if got == expected {
            Ok(())
        } else {
            Err(crate::Error::PreparedFileMismatch {
                file,
                got,
                expected,
            })
        }
    };
    for (id, digest) in tables {
        check(
            crate::TreeFile::Table(*id),
            level_fs,
            &folder.join(id.to_string()),
            *digest,
        )?;
    }
    for blob_file in blob_files {
        check(
            crate::TreeFile::BlobFile(blob_file.id()),
            &*blob_file.0.fs,
            blob_file.path(),
            blob_file.checksum(),
        )?;
    }
    Ok(())
}

/// The digest of `file`, read into `chunk` at a time, each read charged to
/// `limiter` and waited for before the next.
///
/// # Errors
///
/// Propagates a failed read.
fn digest_paced(
    file: &dyn crate::fs::FsFile,
    chunk: &mut [u8],
    limiter: &RateLimiter,
) -> crate::Result<crate::Checksum> {
    // The time a read takes is what a latency backoff on the limiter steers
    // by; the wait for the limiter is not part of it. Hashing the portion is,
    // microseconds beside a ceiling of milliseconds. Without a backoff to steer
    // the clock is not read.
    // no-std: a caller-provided monotonic clock passed to record_read_latency_at
    #[cfg(feature = "std")]
    let start = || limiter.steers_by_latency().then(std::time::Instant::now);
    #[cfg(feature = "std")]
    let mut started = start();
    crate::file::digest_from(file, 0, chunk, |read| {
        #[cfg(feature = "std")]
        if let Some(started) = started {
            limiter.record_read_latency(started.elapsed());
        }
        // The ingestion borrows the tree, which is therefore not stopped.
        let stopped = limiter.request_interruptible(read.len() as u64, || false);
        debug_assert!(!stopped, "a read back is never stopped midway");
        #[cfg(feature = "std")]
        {
            started = start();
        }
        Ok(())
    })
}

/// Bulk ingestion
///
/// Items NEED to be added in ascending key order.
///
/// Ingested data bypasses memtables and is written directly into new tables,
/// using the same table writer configuration that is used for flush and compaction.
///
/// Dropping an ingestion without finishing it removes the files it wrote.
pub struct Ingestion<'a> {
    pub(crate) folder: PathBuf,
    /// Level-routed filesystem backend for the target level.
    pub(crate) level_fs: Arc<dyn Fs>,
    tree: &'a Tree,
    pub(crate) writer: MultiWriter,
    /// The hold on the snapshot this ingestion writes under, kept until
    /// `finish` has installed what it wrote (see
    /// [`WritePin`](crate::runtime_config::WritePin)). It covers the blob
    /// files of a blob ingestion too, which share the snapshot.
    pub(crate) write_pin: crate::runtime_config::WritePin,
    seqno: SeqNo,
    last_key: Option<UserKey>,
    /// Set when `finish` replaces the tree's content rather than adding to it
    /// (see [`AnyTree::replacing_ingestion`](crate::AnyTree::replacing_ingestion)):
    /// the id this ingestion took for itself, which its tables and the mark of
    /// its install name (see [`crate::replace_mark`]).
    pub(crate) replacing: Option<crate::TableId>,
    /// Successive columnar batches with the same layout accumulate here into one
    /// rowgroup, flushed to a block once they reach the target row group size or
    /// the layout changes, so many small ingest batches become few large blocks.
    #[cfg(feature = "columnar")]
    pending_columnar: Option<PendingRowGroup>,
    /// Last, so it drops after the writer: a backend can refuse to remove a
    /// file still open.
    pub(crate) uninstalled: UninstalledFiles<'a>,
}

/// The columnar batches an ingestion has accepted for its next row group, kept
/// apart and joined once when the group is written: joining each batch into
/// the pending group as it arrived would re-copy the whole group per batch.
#[cfg(feature = "columnar")]
struct PendingRowGroup {
    batches: Vec<crate::table::columnar::ColumnBatch>,
    /// The bytes the batches' rows add between them, counted as the group's
    /// row pages count them, so the group is cut where one batch of all its
    /// rows would be.
    rows_bytes: u64,
}

impl<'a> Ingestion<'a> {
    /// Creates a new ingestion.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn new(tree: &'a Tree) -> crate::Result<Self> {
        Self::with_runtime_snapshot(tree, &tree.0.runtime_config.load_full(), false)
    }

    /// Creates an ingestion whose [`finish`](Self::finish) replaces the tree's
    /// whole content: see
    /// [`AnyTree::replacing_ingestion`](crate::AnyTree::replacing_ingestion).
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn new_replacing(tree: &'a Tree) -> crate::Result<Self> {
        Self::with_runtime_snapshot(tree, &tree.0.runtime_config.load_full(), true)
    }

    /// Creates a new ingestion whose writer is configured from `rc`, so an
    /// ingestion that writes more than tables (a blob ingestion) takes one
    /// snapshot for all of its files. A `replacing` one replaces the tree's
    /// content when it finishes.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs, or if the snapshot's policy
    /// names a dictionary the tree does not hold.
    pub(crate) fn with_runtime_snapshot(
        tree: &'a Tree,
        rc: &Arc<crate::runtime_config::RuntimeConfig>,
        replacing: bool,
    ) -> crate::Result<Self> {
        // Ingested tables are placed at L0 (via with_new_l0_run), so use
        // the level-routed folder for level 0.
        let (folder, level_fs) = tree.config.tables_folder_for_level(0);
        log::debug!("Ingesting into tables in {}", folder.display());

        let index_partitioning = tree
            .config
            .index_block_partitioning_policy
            .get(INITIAL_CANONICAL_LEVEL);

        let filter_partitioning = tree
            .config
            .filter_block_partitioning_policy
            .get(INITIAL_CANONICAL_LEVEL);

        // Ingested tables are an L0 run; their canonical config level is
        // INITIAL_CANONICAL_LEVEL, the same level every per-level policy
        // below is read at. The writer's level only feeds the per-block
        // policy decisions (e.g. `PerLevel` kv-checksums) — `meta.initial_level`
        // is write-only and placement is forced to L0 by `with_new_l0_run`
        // regardless — so this keeps kv-checksum level-gating consistent with
        // the compression / filter / restart policies applied to ingested
        // tables.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "INITIAL_CANONICAL_LEVEL is 1, well within u8"
        )]
        let ingest_level = INITIAL_CANONICAL_LEVEL as u8;

        // One runtime-config snapshot for the whole ingestion writer setup, so
        // a concurrent `update_runtime_config` can't leave the ingested SST
        // with its compression from one snapshot and `seqno_in_index` or the
        // checksum settings from another. `Off` (default) emits no per-KV
        // footer and leaves the data-block payload encoding unchanged; the
        // index format follows the policy in force at ingestion.
        let data_block_compression = rc
            .data_block_compression_policy
            .get(INITIAL_CANONICAL_LEVEL);

        let bloom_policy = if tree.config.expect_point_read_hits {
            crate::config::BloomConstructionPolicy::BitsPerKey(0.0)
        } else if let FilterPolicyEntry::Bloom(p) =
            tree.config.filter_policy.get(INITIAL_CANONICAL_LEVEL)
        {
            p
        } else {
            crate::config::BloomConstructionPolicy::BitsPerKey(0.0)
        };
        // The caller streams the entries in, so their count is known only
        // once it tells it (`AnyIngestion::expected_entries`).
        let filter_sizing = tree.new_data_filter_sizing(
            INITIAL_CANONICAL_LEVEL,
            bloom_policy,
            crate::filter_budget::FilterCount::default(),
            rc.ecc_scheme,
        );

        // Carried in the write pin to the install. The flush `finish` runs
        // first starts only its own refills, so these never run beside the
        // ingestion's syncs.
        let refills = rc
            .io
            .refill_after_install()
            .then(|| tree.table_files.hold());
        // Before the writer, so a failure below drops it after.
        let uninstalled = UninstalledFiles::new(tree);
        // TODO: maybe create a PrepareMultiWriter that can be used by flush, ingest and compaction worker
        let mut writer = MultiWriter::from_pool(
            folder.clone(),
            crate::table::multi_writer::TableFiles::new(
                Arc::clone(&tree.table_files),
                None,
                crate::fs::WriteOrigin::IngestTable,
                refills
                    .as_ref()
                    .map(crate::table::file_pool::RefillHold::id),
            ),
            tree.config.table_target_size,
            ingest_level,
            level_fs.clone(),
        )?
        .use_output_ledger(uninstalled.ledger())
        .set_comparator(tree.config.comparator.clone())
        .use_bloom_policy(bloom_policy)
        .use_filter_sizing(filter_sizing.clone())
        .use_data_block_size(
            tree.config
                .data_block_size_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_index_partition_size(
            tree.config
                .index_block_partition_size_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_filter_partition_size(
            tree.config
                .filter_block_partition_size_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_row_group_size(
            tree.config
                .columnar_row_group_size_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_columnar_page_size(
            tree.config
                .columnar_page_size_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_column_encoding(
            tree.config
                .column_encoding_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_data_block_hash_ratio(
            tree.config
                .data_block_hash_ratio_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_data_block_compression(data_block_compression)
        .use_index_block_compression(
            rc.index_block_compression_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_data_block_restart_interval(
            tree.config
                .data_block_restart_interval_policy
                .get(INITIAL_CANONICAL_LEVEL),
        )
        .use_index_block_restart_interval(
            tree.config
                .index_block_restart_interval_policy
                .get(INITIAL_CANONICAL_LEVEL),
        );

        if index_partitioning {
            // Size-adaptive index: single-level for small SSTs, spill to
            // partitioned only past the threshold (see flush path).
            // Level 0, unlike the settings around it: pinning follows where
            // the table is installed, an L0 run.
            writer = writer.use_adaptive_index(
                tree.config
                    .index_spill_threshold(0, rc.index_partition_spill_threshold),
            );
        }
        if filter_partitioning {
            writer = writer.use_partitioned_filter();
        } else if let Some(limit) = tree.config.whole_filter_limit(0) {
            writer = writer.use_whole_filter_up_to(limit);
        }

        writer = writer.use_prefix_extractor(tree.config.prefix_extractor.clone());
        writer = writer.use_key_domains(tree.config.key_domains.clone());
        writer = writer.use_encryption(tree.config.encryption.clone());
        writer = writer.use_clock(tree.config.clock.clone());
        // ECC scheme from the same live snapshot as `seqno_in_index` /
        // `kv_checksums` below, so an ingestion started after a scheme change
        // writes its SST with the current scheme rather than the startup one.
        writer = writer.use_page_ecc(tree.config.page_ecc, rc.ecc_scheme);
        writer = writer
            .use_sync_mode(tree.config.sync_mode)
            .use_writeback_bytes(tree.config.writeback_bytes);

        writer = writer.use_seqno_in_index(rc.seqno_in_index);
        writer = writer.use_zone_map(rc.zone_map);
        // Match the flush writer: when the columnar layout is enabled, ingested
        // tables are columnar too (a row ingest is transposed at spill, a
        // columnar batch is stored directly via `write_columnar_batch`).
        writer = writer.use_columnar(rc.columnar);
        // The index of a blob tree takes rows written as cells, which its
        // columnar tables split into the columns of their fields.
        writer = writer.use_cell_rows(rc.columnar && tree.config.kv_separation_opts.is_some());
        // Flag every ingestion's SST: its entries are written at local seqno 0
        // and take their place in the tree (the `global_seqno` and the L0
        // recency) from the install, so a repair without a manifest must not
        // mistake the table for a flush at seqno 0. A replacing ingestion's
        // tables name it too, by an id of its own: its install leaves a mark
        // under that id (see `replace_mark`), which gives a repair their place
        // back, and a table whose ingestion has no mark was never installed.
        let replacing = replacing.then(|| tree.table_id_counter.next());
        writer = writer.use_bulk_ingested(true).use_replacing(replacing);
        writer = writer.use_disable_cow_on_sst(rc.disable_cow_on_sst_files);
        writer = writer.use_kv_checksums(rc.kv_checksums, rc.kv_checksum_algo);
        writer = writer.use_locator(tree.config.locator_policy.get(INITIAL_CANONICAL_LEVEL));

        // Resolved from `rc`, which the ingestion holds until `finish` has
        // installed its tables, as in the flush.
        #[cfg(zstd_any)]
        {
            writer = writer
                .use_zstd_dictionary(
                    tree.config
                        .current_zstd_dictionaries()
                        .for_compression(data_block_compression)?,
                )
                .use_zstd_two_pass_seed(rc.zstd_two_pass_seed);
        }

        Ok(Self {
            folder,
            level_fs,
            tree,
            writer,
            write_pin: crate::runtime_config::WritePin::new(rc)
                .with_filter_sizing(filter_sizing)
                .with_refills(refills),
            seqno: 0,
            last_key: None,
            replacing,
            #[cfg(feature = "columnar")]
            pending_columnar: None,
            uninstalled,
        })
    }

    /// Writes a key-value pair.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub(crate) fn write_indirection(
        &mut self,
        key: UserKey,
        indirection: BlobIndirection,
    ) -> crate::Result<()> {
        use crate::coding::Encode;

        if let Some(prev) = &self.last_key {
            assert!(
                self.tree.config.comparator.compare(prev, &key) == Ordering::Less,
                "next key in ingestion must be ordered after last key by configured comparator"
            );
        }

        let cloned_key = key.clone();
        self.write_row(crate::InternalValue::from_components(
            key,
            indirection.encode_into_vec(),
            self.seqno,
            crate::ValueType::Indirection,
        ))?;

        self.writer.register_blob(indirection);

        // Remember the last user key to validate the next call's ordering
        self.last_key = Some(cloned_key);

        Ok(())
    }

    /// Writes an encoded cell row and links the blob files it references.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs or `row` is not a well-formed
    /// cell row.
    pub(crate) fn write_cell_row(&mut self, key: UserKey, row: &UserValue) -> crate::Result<()> {
        if let Some(prev) = &self.last_key {
            assert!(
                self.tree.config.comparator.compare(prev, &key) == Ordering::Less,
                "next key in ingestion must be ordered after last key by configured comparator"
            );
        }

        self.write_row(crate::InternalValue::from_components(
            key.clone(),
            row.clone(),
            self.seqno,
            crate::ValueType::CellRow,
        ))?;
        self.writer.register_cell_row(row)?;

        self.last_key = Some(key);

        Ok(())
    }

    /// Writes a key-value pair.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write(&mut self, key: UserKey, value: UserValue) -> crate::Result<()> {
        if let Some(prev) = &self.last_key {
            assert!(
                self.tree.config.comparator.compare(prev, &key) == Ordering::Less,
                "next key in ingestion must be ordered after last key by configured comparator"
            );
        }

        #[cfg(feature = "metrics")]
        self.accept(1, (key.len() + value.len()) as u64);
        self.write_row(crate::InternalValue::from_components(
            key.clone(),
            value,
            self.seqno,
            crate::ValueType::Value,
        ))?;

        // Remember the last user key to validate the next call's ordering
        self.last_key = Some(key);

        Ok(())
    }

    /// Charges `records` taken in, of `payload` bytes, to the payload the
    /// tree's writes are measured against.
    #[cfg(feature = "metrics")]
    pub(crate) fn accept(&self, records: u64, payload: u64) {
        self.tree.0.metrics.accepted_ingestion(records, payload);
    }

    /// Writes a tombstone for a key.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write_tombstone(&mut self, key: UserKey) -> crate::Result<()> {
        if let Some(prev) = &self.last_key {
            assert!(
                self.tree.config.comparator.compare(prev, &key) == Ordering::Less,
                "next key in ingestion must be ordered after last key by configured comparator"
            );
        }

        #[cfg(feature = "metrics")]
        self.accept(1, key.len() as u64);
        self.write_row(crate::InternalValue::from_components(
            key.clone(),
            crate::UserValue::empty(),
            self.seqno,
            crate::ValueType::Tombstone,
        ))?;

        // Remember the last user key to validate the next call's ordering
        self.last_key = Some(key);

        Ok(())
    }

    /// Writes a weak tombstone for a key.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write_weak_tombstone(&mut self, key: UserKey) -> crate::Result<()> {
        if let Some(prev) = &self.last_key {
            assert!(
                self.tree.config.comparator.compare(prev, &key) == Ordering::Less,
                "next key in ingestion must be ordered after last key by configured comparator"
            );
        }

        #[cfg(feature = "metrics")]
        self.accept(1, key.len() as u64);
        self.write_row(crate::InternalValue::from_components(
            key.clone(),
            crate::UserValue::empty(),
            self.seqno,
            crate::ValueType::WeakTombstone,
        ))?;

        // Remember the last user key to validate the next call's ordering
        self.last_key = Some(key);

        Ok(())
    }

    /// Writes a consumer-provided columnar batch (its value sub-columns) as
    /// columnar row groups: small batches of one layout share a group, and a
    /// batch past the row group size is cut into groups of that size.
    ///
    /// The batch carries the three intrinsic columns ([key, seqno, value-type])
    /// plus one or more value sub-columns. Its keys must be strictly increasing
    /// (by the tree comparator) within the batch and after any previously written
    /// data, and every per-row seqno must be `0`: the ingestion assigns the atomic
    /// global sequence number at [`finish`](Self::finish), shared by every
    /// ingested table.
    ///
    /// Requires the columnar layout (enable `columnar` in the runtime config
    /// before opening the ingestion); a row-mode ingestion rejects the batch.
    /// Batches and rows (via [`write`](Self::write)) may follow each other in
    /// key order: a table holds one value layout, so a switch between them
    /// starts the next table.
    ///
    /// # Errors
    ///
    /// Returns an error if the batch shape is invalid, the keys are not strictly
    /// increasing, any row carries a non-zero seqno, the layout is not columnar,
    /// or a block write fails.
    #[cfg(feature = "columnar")]
    pub fn write_columnar_batch(
        &mut self,
        batch: &crate::table::columnar::ColumnBatch,
    ) -> crate::Result<()> {
        // Cross-call ordering guard, like the row write methods: the batch's
        // first key must strictly follow the last key written through this
        // ingestion. The inner writer also rejects unsorted keys, but its running
        // key resets on table rotation, so this `last_key` check (which persists
        // across rotations) is what catches a batch that interleaves out of order
        // with a previous write or batch.
        if let Some(prev) = &self.last_key
            && let Some(first) = batch.first_user_key()?
            && self.tree.config.comparator.compare(prev, first) != Ordering::Less
        {
            return Err(crate::Error::InvalidHeader(
                "columnar batch ingest: first key must follow the last written key",
            ));
        }
        // Validate the batch eagerly (layout, shape, seqno, within-batch order) so
        // a malformed batch is rejected on the call that submits it, even though
        // the block emission is deferred by the accumulation below.
        self.writer.validate_columnar_batch(batch)?;
        // Accumulate into the pending rowgroup. A batch with the same column
        // layout extends the current rowgroup; a different layout (or none yet)
        // flushes what is pending and starts a fresh rowgroup. The block is
        // emitted lazily, once the rowgroup reaches the target data-block size
        // (below) or at `finish`, so a stream of small batches becomes a few
        // large columnar blocks instead of one block per call.
        // Counted per row rather than as the batch's column bytes: those carry
        // one offset more per `Bytes` column than the batch has rows, which a
        // stream of small batches would add up into groups cut short.
        let rows_bytes = batch.rows_bytes()?;
        #[cfg(feature = "metrics")]
        self.accept(u64::from(batch.row_count), rows_bytes);
        match &mut self.pending_columnar {
            Some(pending)
                if pending
                    .batches
                    .first()
                    .is_some_and(|first| first.same_layout(batch)) =>
            {
                pending.rows_bytes += rows_bytes;
                pending.batches.push(batch.clone());
            }
            _ => {
                self.flush_pending_columnar()?;
                self.pending_columnar = Some(PendingRowGroup {
                    batches: alloc::vec![batch.clone()],
                    rows_bytes,
                });
            }
        }
        // Carry the batch's last key forward: it both records the ordering
        // boundary for any later write and signals `finish` that data was
        // written (it installs nothing when `last_key` is `None`).
        if let Some(last) = batch.last_user_key()? {
            self.last_key = Some(crate::UserKey::from(last));
        }
        let target = u64::from(
            self.tree
                .config
                .columnar_row_group_size_policy
                .get(INITIAL_CANONICAL_LEVEL),
        );
        if self
            .pending_columnar
            .as_ref()
            .is_some_and(|p| p.rows_bytes >= target)
        {
            self.flush_pending_columnar()?;
        }
        Ok(())
    }

    /// Writes `item` as a row, after the columnar row group still pending, so
    /// the tables are written in the order of their keys.
    fn write_row(&mut self, item: crate::InternalValue) -> crate::Result<()> {
        #[cfg(feature = "columnar")]
        self.flush_pending_columnar()?;
        self.writer.write(item)
    }

    /// Writes the accumulated columnar rowgroup as one block, if any is pending.
    /// The inner writer reports the last key it wrote, but the ingestion already
    /// tracks `last_key` per accepted batch, so the return value is discarded.
    #[cfg(feature = "columnar")]
    fn flush_pending_columnar(&mut self) -> crate::Result<()> {
        if let Some(pending) = self.pending_columnar.take() {
            let rows_bytes = pending.rows_bytes;
            let batch = crate::table::columnar::ColumnBatch::concat(pending.batches)?;
            // Restore the pending rowgroup if the write fails, so the buffered
            // rows are not silently dropped from ingestion state.
            if let Err(e) = self.writer.write_columnar_batch(&batch) {
                self.pending_columnar = Some(PendingRowGroup {
                    batches: alloc::vec![batch],
                    rows_bytes,
                });
                return Err(e);
            }
        }
        Ok(())
    }

    /// Finishes the ingestion: adds what it wrote to the tree, or, for one
    /// created by [`new_replacing`](Self::new_replacing), replaces the tree's
    /// content with it.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs. The files the ingestion wrote
    /// are removed by then, unless the error is
    /// [`InstallOutcomeUnknown`](crate::Error::InstallOutcomeUnknown): a
    /// reopen after a power loss may find them installed, so they stay until a
    /// later install supersedes this one. A file the filesystem refuses to
    /// remove stays until the next open sweeps it.
    #[allow(clippy::significant_drop_tightening)]
    pub fn finish(mut self) -> crate::Result<()> {
        use crate::AbstractTree;

        if let Some(run) = self.replacing {
            return self.finish_replacing(run, PreparedFiles::TrustedAsWritten);
        }
        if self.last_key.is_none() {
            log::trace!("No data written to Ingestion, returning early");
            // The writer still gives up the file it took and wrote nothing
            // into: left empty where it lies, a repair without a manifest
            // would read it as a table that lost its bytes once a later
            // table is finished above it.
            self.writer.finish()?;
            return Ok(());
        }

        // Emit the final accumulated columnar rowgroup (if any) before the
        // writer is finalized below.
        #[cfg(feature = "columnar")]
        self.flush_pending_columnar()?;

        // CRITICAL SECTION: Atomic flush + seqno allocation + registration
        //
        // We must ensure no concurrent writes interfere between flushing the
        // active memtable and registering the ingested tables. The sequence is:
        //   1. Acquire flush lock (prevents concurrent flushes)
        //   2. Flush active memtable (ensures no pending writes)
        //   3. Finish ingestion writer (creates table files)
        //   4. Allocate next global seqno (atomic timestamp)
        //   5. Recover tables with that seqno
        //   6. Register version with same seqno
        //
        // Why not flush in new()?
        // If we flushed in new(), there would be a race condition:
        //   new() -> flush -> [TIME PASSES + OTHER WRITES] -> finish() -> seqno
        // The seqno would be disconnected from the flush, violating MVCC.
        //
        // By holding the flush lock throughout, we guarantee atomicity.
        let flush_lock = self.tree.get_flush_lock();

        // Flush any pending memtable writes to ensure ingestion sees a
        // consistent snapshot and lookup order remains correct.
        // We call rotate + flush directly because we already hold the lock.
        self.tree.rotate_memtable();
        self.tree.flush(&flush_lock, 0)?;

        // Finalize the ingestion writer, writing all buffered data to disk. The
        // hold on its dictionary stays here until the tables are installed.
        let write_pin = core::mem::take(&mut self.write_pin);
        let written = self.writer.finish()?;
        let entries_durable = written.entries_durable;

        log::info!("Finished ingestion writer");

        #[cfg(all(test, feature = "std"))]
        self.tree.config.fire_before_output_install();

        // Acquire locks for version registration. We must hold both the
        // compaction state lock and version history lock to safely modify
        // the tree's version.
        let mut _compaction_state = self.tree.compaction_state.lock();

        let mut version_lock = self.tree.version_history.write();

        // Allocate the next global sequence number. This seqno will be shared
        // by all ingested tables and the version that registers them, ensuring
        // consistent MVCC snapshots.
        let global_seqno = self.tree.config.seqno.next();
        // The tables' L0 recency is taken now, at the install, not from the
        // ids they were written under: those were allocated when the
        // ingestion started, and every flush or ingestion installed since,
        // the flush just above included, holds newer data. Flushes and
        // installs are serialized by the flush lock, so this id is above
        // every table already installed and below every one installed later.
        let recency = self.tree.table_id_counter.next();

        // Recover all created tables, assigning them the global_seqno we just
        // allocated. This ensures all ingested tables share the same sequence
        // number, which is critical for MVCC correctness.
        let created_tables = Self::recover_run(
            self.tree,
            &self.folder,
            &self.level_fs,
            written.tables,
            global_seqno,
            recency,
            entries_durable,
        )?;

        // Upgrade the version with our ingested tables, using the global_seqno
        // we allocated earlier. This ensures the version and all tables share
        // the same sequence number.
        //
        // We use upgrade_version_with_seqno (instead of upgrade_version) because
        // we need precise control over the seqno: it must match the seqno we
        // already assigned to the recovered tables.
        let mut installed = crate::tree::InstalledCharge::default();
        installed.add(
            &created_tables,
            &[],
            crate::fs::WriteOrigin::IngestTable,
            crate::fs::WriteOrigin::IngestBlob,
        )?;
        self.uninstalled.install(&mut version_lock, |versions| {
            versions.upgrade_version_with_seqno(
                &self.tree.config.path,
                |current| {
                    let mut copy = current.clone();
                    let ctx =
                        crate::version::TransformContext::new(self.tree.config.comparator.as_ref());
                    copy.version = copy
                        .version
                        .with_new_l0_run(&created_tables, None, None, &ctx);
                    Ok(copy)
                },
                global_seqno,
                &self.tree.config.visible_seqno,
                &*self.tree.config.fs,
                self.tree.0.runtime_config.load_full(),
                self.tree.0.config.encryption.clone(),
                // Ingestion only adds tables: older snapshots keep everything.
                crate::version::RetentionEffect::Keep,
            )
        })?;
        installed.charge();
        // The installed tables name their dictionary from here on.
        drop(write_pin);

        Ok(())
    }

    /// Finishes a replacing ingestion as [`finish`](Self::finish) does, once
    /// every table it wrote reads back with the digest taken while it was
    /// written (see
    /// [`AnyIngestion::finish_verified`](crate::AnyIngestion::finish_verified)).
    ///
    /// # Errors
    ///
    /// As [`AnyIngestion::finish_verified`](crate::AnyIngestion::finish_verified).
    pub fn finish_verified(self) -> crate::Result<()> {
        match self.replacing {
            Some(run) => self.finish_replacing(run, PreparedFiles::ReadBack),
            None => Err(crate::Error::VerifiedFinishOfAddingIngestion),
        }
    }

    /// Finishes a replacing ingestion: replaces the tree's whole content with
    /// what it wrote, in one version install (see
    /// [`AnyTree::replacing_ingestion`](crate::AnyTree::replacing_ingestion)).
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs or `prepared` asks for a check
    /// that a file fails; the tree then keeps its earlier content.
    fn finish_replacing(
        mut self,
        run: crate::TableId,
        prepared: PreparedFiles,
    ) -> crate::Result<()> {
        use crate::AbstractTree;

        // The hold on the ingestion's dictionaries stays here until its
        // tables are installed.
        let write_pin = core::mem::take(&mut self.write_pin);
        #[cfg(feature = "columnar")]
        if self.last_key.is_some() {
            self.flush_pending_columnar()?;
        }
        // Finished with nothing written too: the writer then gives up the
        // file it took, which would otherwise lie empty below later tables.
        let written = self.writer.finish()?;
        log::info!("Finished replacing ingestion writer");
        let written =
            (!written.tables.is_empty()).then_some((written.tables, written.entries_durable));

        #[cfg(all(test, feature = "std"))]
        self.tree.config.fire_before_output_install();

        // Before the install's locks: reading takes as long as the files are
        // large and the limiter's rate allows, and writes and flushes go on
        // meanwhile.
        if let (PreparedFiles::ReadBack, Some((tables, _))) = (prepared, &written) {
            read_back(
                &self.folder,
                &*self.level_fs,
                tables,
                &[],
                &self.tree.compaction_rate_limiter,
            )?;
        }

        let prior = {
            // The locks of an ingestion's install. The flush lock keeps the
            // run's L0 recency below every flush installed after it: no flush
            // is between taking its tables' ids and installing them while it
            // is held. The memtables are not flushed first: their content is
            // what this install drops.
            let _flush_lock = self.tree.get_flush_lock();
            let _compaction_state = self.tree.compaction_state.lock();
            let mut versions = self.tree.version_history.write();

            // Taken with no flush under way: every table already in the tree
            // has a recency below it, and every one written from here on a
            // recency above it.
            let recency = self.tree.table_id_counter.next();
            let tables = match written {
                Some((tables, entries_durable)) => Self::recover_run(
                    self.tree,
                    &self.folder,
                    &self.level_fs,
                    tables,
                    0,
                    recency,
                    entries_durable,
                )?,
                None => Vec::new(),
            };
            let mut installed = crate::tree::InstalledCharge::default();
            installed.add(
                &tables,
                &[],
                crate::fs::WriteOrigin::IngestTable,
                crate::fs::WriteOrigin::IngestBlob,
            )?;
            let prior = self.uninstalled.install(&mut versions, |versions| {
                self.tree.install_replacing(versions, &tables, &[])
            })?;
            drop(versions);
            installed.charge();
            let marked = self.tree.mark_replaced(run, recency);
            (prior, marked)
        };
        // The installed tables name their dictionary from here on.
        drop(write_pin);
        // Unmarked, the install reads to a repair as never made: the earlier
        // files stay for it until the next open.
        let (prior, marked) = prior;
        if marked {
            crate::tree::reclaim_replaced(&prior);
        }
        Ok(())
    }

    /// Recovers `tables`, which this ingestion's writer finished, at
    /// `global_seqno` as an L0 run of recency `recency`, each bound to the tree
    /// so it can queue a healing rewrite and pause its deletion for a
    /// checkpoint.
    ///
    /// The run is installed in L0, so the tables pin their filter and index
    /// blocks by the L0 policy, as a flushed table does.
    ///
    /// # Errors
    ///
    /// A table that does not open.
    pub(crate) fn recover_run(
        tree: &Tree,
        folder: &crate::path::Path,
        level_fs: &Arc<dyn Fs>,
        tables: Vec<(crate::TableId, crate::Checksum)>,
        global_seqno: SeqNo,
        recency: crate::TableId,
        entries_durable: bool,
    ) -> crate::Result<Vec<crate::Table>> {
        let pin_filter = tree.config.filter_block_pinning_policy.get(0);
        let pin_index = tree.config.index_block_pinning_policy.get(0);
        let tables = tables
            .into_iter()
            .map(|(table_id, checksum)| -> crate::Result<crate::Table> {
                let mut params = crate::table::RecoverParams::new(
                    folder.join(table_id.to_string()),
                    checksum,
                    table_id,
                    level_fs.clone(),
                    tree.config.comparator.clone(),
                    tree.config.cache.clone(),
                );
                params.global_seqno = global_seqno;
                params.recency = Some(recency);
                params.tree_id = tree.id;
                params.pin_filter = pin_filter;
                params.pin_index = pin_index;
                params
                    .descriptor_table
                    .clone_from(&tree.config.descriptor_table);
                params.encryption.clone_from(&tree.config.encryption);
                params
                    .prefix_extractor
                    .clone_from(&tree.config.prefix_extractor);
                #[cfg(zstd_any)]
                {
                    params.zstd_dictionaries = tree.config.current_zstd_dictionaries();
                }
                #[cfg(feature = "metrics")]
                {
                    params.metrics = tree.metrics.clone();
                }
                let table = crate::Table::recover(params)?;
                if entries_durable {
                    table.mark_entry_durable();
                }
                Ok(table)
            })
            .collect::<crate::Result<Vec<_>>>()?;

        // Bound BEFORE the version edit makes them reachable. Ingest builds
        // and publishes its tables itself rather than going through
        // `register_tables`, so without this an ingested SST could never queue
        // itself for a healing rewrite (its bitrot would be re-corrected on
        // every read but never repaired on disk) and its in-place heal could
        // race a checkpoint hard-link.
        for table in &tables {
            table.bind_to_tree(&crate::table::TableSinks {
                deletion_pause: &tree.deletion_pause,
                heal_hints: &tree.heal_hints,
                read_budget: tree.config.columnar_read_budget,
                runtime_config: &tree.runtime_config,
                #[cfg(feature = "std")]
                background_deleter: &tree.background_deleter,
                track_filter_probes: tree.config.filter_advisor.is_some(),
            });
        }
        Ok(tables)
    }
}
