// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::{
    AnyTree, UserKey, UserValue, blob_tree::ingest::BlobIngestion, tree::ingest::Ingestion,
};

/// Unified ingestion builder over `AnyTree`
///
/// Dropping an ingestion without [finishing](Self::finish) it, as after a
/// failed write, removes the files it wrote, as an error of
/// [`finish`](Self::finish) does.
// Keep zero allocations and direct dispatch; boxing introduces heap indirection and `dyn` adds virtual dispatch.
// Ingestion calls use `&mut self` in tight loops; the active variant is stable and branch prediction makes the match cheap.
// Allowing this lint preserves hot-path performance at the cost of a larger enum size.
#[expect(clippy::large_enum_variant)]
pub enum AnyIngestion<'a> {
    /// Ingestion for a standard LSM-tree
    Standard(Ingestion<'a>),

    /// Ingestion for a [`BlobTree`](crate::BlobTree) with KV separation
    Blob(BlobIngestion<'a>),
}

impl AnyIngestion<'_> {
    /// Tells the ingestion how many entries it will write in all, an upper
    /// bound. An ingestion streams its entries, so without it the filters of
    /// its first tables can take the room a filter budget
    /// ([`Config::filter_advisor`](crate::Config::filter_advisor)) has left
    /// and push the later tables' filters past it; with it, each filter keeps
    /// room for the entries still to come, as a flush's do. Without a filter
    /// advisor it changes nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::Config;
    /// # let folder = tempfile::tempdir()?;
    /// # let tree = Config::new(folder, Default::default(), Default::default()).open()?;
    /// #
    /// let mut ingestion = tree.ingestion()?.expected_entries(2);
    /// ingestion.write("a", "abc")?;
    /// ingestion.write("b", "def")?;
    /// ingestion.finish()?;
    /// #
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    #[must_use]
    pub fn expected_entries(self, entries: u64) -> Self {
        let table = match &self {
            Self::Standard(i) => i,
            Self::Blob(b) => &b.table,
        };
        if let Some(sizing) = table.writer.filter_sizing() {
            sizing.expect_keys(entries);
        }
        self
    }

    /// Writes a key-value pair.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write<K: Into<UserKey>, V: Into<UserValue>>(
        &mut self,
        key: K,
        value: V,
    ) -> crate::Result<()> {
        match self {
            Self::Standard(i) => i.write(key.into(), value.into()),
            Self::Blob(b) => b.write(key.into(), value.into()),
        }
    }

    /// Writes a tombstone for a key.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write_tombstone<K: Into<UserKey>>(&mut self, key: K) -> crate::Result<()> {
        match self {
            Self::Standard(i) => i.write_tombstone(key.into()),
            Self::Blob(b) => b.write_tombstone(key.into()),
        }
    }

    /// Writes a weak tombstone for a key.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::Config;
    /// # let folder = tempfile::tempdir()?;
    /// # let tree = Config::new(folder, Default::default(), Default::default()).open()?;
    /// #
    /// let mut ingestion = tree.ingestion()?;
    /// ingestion.write("a", "abc")?;
    /// ingestion.write_weak_tombstone("b")?;
    /// ingestion.finish()?;
    /// #
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write_weak_tombstone<K: Into<UserKey>>(&mut self, key: K) -> crate::Result<()> {
        match self {
            Self::Standard(i) => i.write_weak_tombstone(key.into()),
            Self::Blob(b) => b.write_weak_tombstone(key.into()),
        }
    }

    /// Writes a consumer-provided columnar batch (its value sub-columns) as
    /// columnar row groups, stored directly without re-transposing the value.
    /// Small batches of one layout share a group; a batch past the row group
    /// size is cut into groups of that size.
    ///
    /// The batch carries the three intrinsic columns (`[key, seqno, value-type]`)
    /// plus one or more value sub-columns. Its keys must be strictly increasing
    /// (by the tree comparator) within the batch and after any previously written
    /// data, and every per-row seqno must be `0`: [`finish`](Self::finish) assigns
    /// the atomic global sequence number. The columnar layout must be enabled
    /// (`columnar` in the runtime config) on a standard tree; a row-mode or blob
    /// tree rejects the batch.
    ///
    /// # Errors
    ///
    /// Returns an error if the batch shape is invalid, the keys are not strictly
    /// increasing, any row carries a non-zero seqno, the layout is not columnar,
    /// a block write fails, or the tree is a blob tree (columnar ingest does not
    /// support KV separation).
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::table::columnar::{Column, TypeTag, entries_to_column_batch};
    /// use lsm_tree::{AnyTree, Config, InternalValue, ValueType};
    ///
    /// let folder = tempfile::tempdir()?;
    /// let any = Config::new(folder, Default::default(), Default::default()).open()?;
    /// if let AnyTree::Standard(tree) = &any {
    ///     tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    /// }
    ///
    /// // One row whose value is a single fixed-4 sub-column (id 3).
    /// let mut batch = entries_to_column_batch(&[InternalValue::from_components(
    ///     b"k0".to_vec(),
    ///     b"x".to_vec(),
    ///     0,
    ///     ValueType::Value,
    /// )])?;
    /// batch.columns.pop();
    /// batch.columns.push(Column {
    ///     column_id: 3,
    ///     type_tag: TypeTag::Fixed(4),
    ///     validity: None,
    ///     data: vec![1, 0, 0, 0].into(),
    /// });
    ///
    /// let mut ingestion = any.ingestion()?;
    /// ingestion.write_columnar_batch(&batch)?;
    /// ingestion.finish()?;
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    #[cfg(feature = "columnar")]
    pub fn write_columnar_batch(
        &mut self,
        batch: &crate::table::columnar::ColumnBatch,
    ) -> crate::Result<()> {
        match self {
            Self::Standard(i) => i.write_columnar_batch(batch),
            Self::Blob(_) => Err(crate::Error::FeatureUnsupported(
                "columnar batch ingest is not supported for blob trees",
            )),
        }
    }

    /// Finalizes ingestion and registers created tables (and blob files if
    /// present): added to the tree's content, or, for an ingestion started by
    /// [`AnyTree::replacing_ingestion`], replacing it.
    ///
    /// Either way the install moves the visible seqno past its own seqno, so
    /// the ingested rows read at the visible seqno once this returns: the
    /// rows of an adding ingestion sit at a seqno the tree took for them,
    /// which no caller could publish. A write that took its seqno before and
    /// is still being applied is published with the install.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs; a replacing ingestion then
    /// leaves the tree with its earlier content. The files the ingestion wrote
    /// are removed by then, so a retry has their room, unless the error is
    /// [`InstallOutcomeUnknown`](crate::Error::InstallOutcomeUnknown): a
    /// reopen after a power loss may find them installed, so they stay until a
    /// later install supersedes this one.
    ///
    /// The removal is best effort: a file the filesystem refuses to remove is
    /// logged, not reported in the error, and keeps its room until the next
    /// open sweeps it.
    pub fn finish(self) -> crate::Result<()> {
        match self {
            Self::Standard(i) => i.finish(),
            Self::Blob(b) => b.finish(),
        }
    }

    /// Finalizes an ingestion started by [`AnyTree::replacing_ingestion`] as
    /// [`finish`](Self::finish) does, once every file it wrote reads back as
    /// it was written.
    ///
    /// Each table and blob file of this ingestion, and no other, is read whole
    /// through the file system it was written through and compared with the
    /// digest taken while it was written. The tree takes writes, flushes and
    /// compacts meanwhile: the files are read before the install, which then
    /// is that of `finish`, as atomic and with no sync more. The cost is one
    /// read of the ingested data, charged to the tree's
    /// [`compaction_rate_limiter`](crate::AbstractTree::compaction_rate_limiter):
    /// with a rate set the call waits to keep to it, sharing it with the
    /// compactions that hold the same limiter. Waiting holds no lock.
    ///
    /// The check covers the bytes the file system returns. They may come from
    /// its page cache, which the check does not drop, so it does not tell
    /// that the storage medium holds them. For that, verify the tree after the
    /// cache is gone (see [`verify`](crate::verify)).
    ///
    /// # Errors
    ///
    /// With one of these nothing was installed: the tree has its earlier
    /// content, no reader has seen any of the new, and the files the ingestion
    /// wrote are removed as after an error of `finish`.
    ///
    /// - [`PreparedFileMismatch`](crate::Error::PreparedFileMismatch): a file
    ///   reads with another digest. The ingestion may be repeated.
    /// - [`PreparedFileUnreadable`](crate::Error::PreparedFileUnreadable): a
    ///   file does not open or read. The ingestion may be repeated.
    /// - [`VerifiedFinishOfAddingIngestion`](crate::Error::VerifiedFinishOfAddingIngestion):
    ///   the ingestion was started by [`AnyTree::ingestion`].
    ///
    /// Any other error is one of [`finish`](Self::finish) and means the same,
    /// [`InstallOutcomeUnknown`](crate::Error::InstallOutcomeUnknown)
    /// included.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::{AbstractTree, Config, Error, SeqNo};
    ///
    /// let folder = tempfile::tempdir()?;
    /// let tree = Config::new(folder, Default::default(), Default::default()).open()?;
    /// tree.insert("old", "gone", 0);
    ///
    /// let mut ingestion = tree.replacing_ingestion()?;
    /// ingestion.write("a", "1")?;
    /// match ingestion.finish_verified() {
    ///     Ok(()) => {}
    ///     Err(Error::PreparedFileMismatch { file, .. }) => {
    ///         // `old` still reads; the snapshot can be ingested again.
    ///         eprintln!("{file:?} was damaged before the install");
    ///     }
    ///     Err(e) => return Err(e),
    /// }
    ///
    /// assert!(tree.get("old", SeqNo::MAX)?.is_none());
    /// assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(b"1".as_slice()));
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    pub fn finish_verified(self) -> crate::Result<()> {
        match self {
            Self::Standard(i) => i.finish_verified(),
            Self::Blob(b) => b.finish_verified(),
        }
    }
}

impl AnyTree {
    /// Starts an ingestion whose [`finish`](AnyIngestion::finish) replaces the
    /// tree's whole content with what it wrote, in one version install.
    ///
    /// The install drops the active and sealed memtables and every table and
    /// blob file the tree held, and makes the ingested data its only content.
    /// A reader sees the tree's earlier content or this ingestion's, never
    /// neither: a key in both reads present throughout. A read already under
    /// way keeps the earlier content until it ends, and the earlier files are
    /// deleted once nothing holds them.
    ///
    /// The ingested rows are placed at seqno 0, below every write the tree
    /// takes afterwards, whatever seqno that write carries: a write at a seqno
    /// above 0 and below the tree's current seqno, as when entries applied
    /// after a snapshot install keep their commit timestamps, reads over the
    /// ingested row. The install drops data, as
    /// [`clear`](crate::AbstractTree::clear) does: a read at or below its
    /// seqno is refused with
    /// [`Error::SnapshotBelowRetention`](crate::Error::SnapshotBelowRetention)
    /// afterwards, after a reopen too.
    ///
    /// An ingestion that wrote nothing leaves the tree empty, as `clear` does.
    /// A write that took its seqno before the install is dropped with the
    /// memtable it went into; the caller orders its writes after this call.
    /// After a crash the tree opens with either the earlier content or this
    /// ingestion's, never a mix: once `finish` returned, nothing of the
    /// earlier content comes back, a flush of the dropped memtables included.
    ///
    /// The mode is chosen here, before the first row, because it is written
    /// into every table. Once the install is durable it leaves one mark in
    /// the tables folder, and a repair that rebuilds a lost manifest
    /// ([`Config::repair`](crate::Config::repair)) reads the install from
    /// it: it keeps the ingested tables at seqno 0, all of them or none,
    /// leaves out an earlier table a crash left on disk before its deletion,
    /// and leaves out the tables of a replacing ingestion that never
    /// installed. An ingestion that wrote nothing leaves its mark too.
    ///
    /// [`finish_verified`](AnyIngestion::finish_verified) reads the ingested
    /// files back before the install and refuses to replace the earlier
    /// content with damaged ones.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::{AbstractTree, Config, SeqNo};
    ///
    /// let folder = tempfile::tempdir()?;
    /// let tree = Config::new(folder, Default::default(), Default::default()).open()?;
    /// tree.insert("old", "gone", 0);
    ///
    /// let mut ingestion = tree.replacing_ingestion()?;
    /// ingestion.write("a", "1")?;
    /// ingestion.finish()?;
    ///
    /// assert!(tree.get("old", SeqNo::MAX)?.is_none());
    /// assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(b"1".as_slice()));
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    pub fn replacing_ingestion(&self) -> crate::Result<AnyIngestion<'_>> {
        match self {
            Self::Standard(t) => Ok(AnyIngestion::Standard(Ingestion::new_replacing(t)?)),
            Self::Blob(b) => Ok(AnyIngestion::Blob(BlobIngestion::new_replacing(b)?)),
        }
    }
    /// Starts an ingestion for any tree type (standard or blob).
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn ingestion(&self) -> crate::Result<AnyIngestion<'_>> {
        match self {
            Self::Standard(t) => Ok(AnyIngestion::Standard(Ingestion::new(t)?)),
            Self::Blob(b) => Ok(AnyIngestion::Blob(BlobIngestion::new(b)?)),
        }
    }

    /// Runs a projected columnar scan across the tree.
    ///
    /// Delegates to [`Tree::columnar_scan`](crate::Tree::columnar_scan) on a
    /// standard tree and to [`BlobTree::columnar_scan`](crate::BlobTree::columnar_scan)
    /// on a blob tree: reads the memtables and every table intersecting
    /// `range` at `seqno`, and yields projected
    /// [`ColumnBatch`](crate::table::columnar::ColumnBatch)es in key order, one
    /// row per key, its newest visible version. See
    /// [`Tree::columnar_scan`](crate::Tree::columnar_scan) for the full contract.
    ///
    /// # Errors
    ///
    /// As [`Tree::columnar_scan`](crate::Tree::columnar_scan) and
    /// [`BlobTree::columnar_scan`](crate::BlobTree::columnar_scan).
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::table::columnar::{Column, TypeTag, entries_to_column_batch};
    /// use lsm_tree::{AnyTree, Config, InternalValue, SeqNo, ValueType};
    ///
    /// let folder = tempfile::tempdir()?;
    /// let any = Config::new(folder, Default::default(), Default::default()).open()?;
    /// if let AnyTree::Standard(tree) = &any {
    ///     tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    /// }
    ///
    /// // Ingest one row whose value is a single fixed-4 sub-column (id 3).
    /// let mut batch = entries_to_column_batch(&[InternalValue::from_components(
    ///     b"k0".to_vec(),
    ///     b"x".to_vec(),
    ///     0,
    ///     ValueType::Value,
    /// )])?;
    /// batch.columns.pop();
    /// batch.columns.push(Column {
    ///     column_id: 3,
    ///     type_tag: TypeTag::Fixed(4),
    ///     validity: None,
    ///     data: vec![1, 0, 0, 0].into(),
    /// });
    /// let mut ingestion = any.ingestion()?;
    /// ingestion.write_columnar_batch(&batch)?;
    /// ingestion.finish()?;
    ///
    /// // Scan projecting only sub-column 3 across the whole tree.
    /// let mut rows = 0;
    /// for batch in any.columnar_scan(&[3], None, SeqNo::MAX, ..)? {
    ///     rows += batch?.row_count;
    /// }
    /// assert_eq!(rows, 1);
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    #[cfg(feature = "columnar")]
    pub fn columnar_scan<R: core::ops::RangeBounds<crate::UserKey>>(
        &self,
        projection: impl Into<crate::Projection>,
        predicate: Option<&crate::table::columnar_predicate::ColumnRangePredicate>,
        seqno: crate::SeqNo,
        range: R,
    ) -> crate::Result<crate::tree::columnar_scan::ColumnarScan> {
        match self {
            Self::Standard(t) => t.columnar_scan(projection, predicate, seqno, range),
            Self::Blob(t) => t.columnar_scan(projection, predicate, seqno, range),
        }
    }
}
