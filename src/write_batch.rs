// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Write batch for bulk memtable insertion with shared seqno.
//!
//! A [`WriteBatch`] collects multiple write operations (insert, remove, merge)
//! and applies them to the active memtable with a single seqno.
//! This reduces per-operation overhead:
//!
//! - **One version-history lock** acquisition instead of N
//! - **Batch size accounting**: single `fetch_add` for total size
//! - **Shared seqno**: all entries in a batch share the same sequence number
//!
//! **Visibility contract:** entries are inserted into the memtable one at a time
//! and become individually visible to concurrent readers as they are written.
//! Atomic batch visibility requires the **caller** to publish the batch seqno
//! (via `visible_seqno.fetch_max(batch_seqno + 1)`) only **after**
//! [`AbstractTree::apply_batch`](crate::AbstractTree::apply_batch) returns. This is the same pattern used by
//! fjall's keyspace for single-writer batches.
//!
//! The tree leaves the visible seqno to the caller meanwhile: a flush or a
//! compaction that installs while a batch is being applied does not move it.
//! Only an install that changes what a reader sees does (a clear, an
//! ingestion, a dropped range), and a collection under a watermark above the
//! visible seqno, which raises the retention floor past it.

use crate::blob_tree::field_row;
use crate::{UserKey, UserValue, ValueType, value::InternalValue};
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

/// A single entry in a [`WriteBatch`].
#[derive(Clone, Debug)]
enum WriteBatchEntry {
    /// Insert or update a key-value pair.
    Insert { key: UserKey, value: UserValue },

    /// Delete a key (standard tombstone).
    Remove { key: UserKey },

    /// Delete a key (weak/single-delete tombstone).
    RemoveWeak { key: UserKey },

    /// Write a merge operand for a key.
    Merge { key: UserKey, value: UserValue },

    /// Write a row of cells, validated and encoded when it was added.
    CellRow {
        key: UserKey,
        row: UserValue,
        /// The caller's bytes in the row's fields, which the tree's write
        /// accounting counts as `insert_cells` does, not the encoding.
        #[cfg(feature = "metrics")]
        payload: usize,
    },
}

impl WriteBatchEntry {
    /// The entry's key and the type it is written as.
    fn key_and_type(&self) -> (&[u8], ValueType) {
        match self {
            Self::Insert { key, .. } => (key, ValueType::Value),
            Self::Remove { key } => (key, ValueType::Tombstone),
            Self::RemoveWeak { key } => (key, ValueType::WeakTombstone),
            Self::Merge { key, .. } => (key, ValueType::MergeOperand),
            Self::CellRow { key, .. } => (key, ValueType::CellRow),
        }
    }
}

/// Batch of write operations applied with a shared seqno.
///
/// **Duplicate keys:** all entries receive the same seqno. The memtable
/// skiplist orders by `(user_key, Reverse(seqno))` — `value_type` does NOT
/// break ties. Two entries with the same `(user_key, seqno)` compare equal
/// regardless of operation type, so one may silently overwrite the other.
///
/// - **Repeated `merge()` on the same key:** safe. All merge operands are
///   collected during reads regardless of skiplist position.
/// - **Mixed ops on the same key** (e.g. `insert` + `remove`): not allowed.
///   [`AbstractTree::apply_batch`](crate::AbstractTree::apply_batch) refuses
///   these batches with [`Error::MixedOperationBatch`](crate::Error::MixedOperationBatch)
///   in all builds, before any entry is written. A row added with
///   [`Self::insert_cells`] is a put of its own kind: with an `insert`, a
///   `remove`, a `remove_weak` or a `merge` of the same key the batch is
///   refused too. Callers must canonicalize mixed-op duplicates into a
///   single final operation before batching.
///
/// # Examples
///
/// ```
/// use lsm_tree::WriteBatch;
///
/// let mut batch = WriteBatch::new();
/// batch.insert("key1", "value1");
/// batch.insert("key2", "value2");
/// batch.remove("key3");
///
/// assert_eq!(batch.len(), 3);
/// assert!(!batch.is_empty());
/// ```
#[derive(Clone, Debug, Default)]
pub struct WriteBatch {
    entries: Vec<WriteBatchEntry>,
}

impl WriteBatch {
    /// Creates an empty write batch.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Creates an empty write batch with the given capacity.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Vec::with_capacity(capacity),
        }
    }

    /// Inserts a key-value pair into the batch.
    pub fn insert<K: Into<UserKey>, V: Into<UserValue>>(&mut self, key: K, value: V) {
        self.entries.push(WriteBatchEntry::Insert {
            key: key.into(),
            value: value.into(),
        });
    }

    /// Adds a delete (tombstone) for a key.
    pub fn remove<K: Into<UserKey>>(&mut self, key: K) {
        self.entries
            .push(WriteBatchEntry::Remove { key: key.into() });
    }

    /// Adds a weak delete (single-delete tombstone) for a key.
    pub fn remove_weak<K: Into<UserKey>>(&mut self, key: K) {
        self.entries
            .push(WriteBatchEntry::RemoveWeak { key: key.into() });
    }

    /// Adds a merge operand for a key.
    ///
    /// Multiple `merge()` calls for the same key within one batch are supported:
    /// they produce distinct merge operands that are resolved together during
    /// reads (via the configured [`MergeOperator`](crate::MergeOperator)).
    /// The duplicate-key warning in the struct doc applies to mixed operation
    /// types (e.g. `insert` + `remove` on the same key), not to multiple merges.
    pub fn merge<K: Into<UserKey>, V: Into<UserValue>>(&mut self, key: K, value: V) {
        self.entries.push(WriteBatchEntry::Merge {
            key: key.into(),
            value: value.into(),
        });
    }

    /// Adds `key` written as a row of `fields`, as
    /// [`BlobTree::insert_cells`](crate::BlobTree::insert_cells) writes one,
    /// to be applied with the rest of the batch at its seqno.
    ///
    /// The row is validated and encoded here, so a malformed one never enters
    /// the batch. Its fields carry new bytes only: a
    /// [`Cell::Ref`](field_row::Cell::Ref) keeps an object only while the
    /// key's latest version still holds it, a check made when the row is
    /// written, which a batch built ahead of its apply cannot make. Write a
    /// row with references through `insert_cells`.
    ///
    /// The batch then applies only to a [`BlobTree`](crate::BlobTree). With an
    /// `insert`, a `remove`, a `remove_weak` or a `merge` of the same key it
    /// is refused as a mixed-operation batch: all of them take the batch's
    /// seqno, and neither entry would shadow the other.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::BlobRef`] for a field holding a
    /// [`Cell::Ref`](field_row::Cell::Ref); [`crate::Error::CellRow`] if a
    /// column is not a field id, two fields share a column or a fixed-width
    /// field is not its type's width; and an error if the row has more than
    /// `u16::MAX` fields or a cell exceeds `u32::MAX` bytes. The batch is
    /// unchanged then.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter, WriteBatch};
    /// # use lsm_tree::blob_tree::field_row::Field;
    /// # let folder = lsm_tree::get_tmp_folder();
    /// let tree = Config::new(folder.path(), SequenceNumberCounter::default(), SequenceNumberCounter::default())
    ///     .with_kv_separation(Some(KvSeparationOptions::default()))
    ///     .open()?;
    /// let mut batch = WriteBatch::new();
    /// batch.insert_cells("doc", &[Field::bytes(3, b"draft"), Field::bytes(4, b"body")])?;
    /// batch.insert("doc-count", "1");
    /// tree.apply_batch(batch, 0)?;
    ///
    /// let value = tree.get("doc", 1)?.expect("written");
    /// assert_eq!(&*value, b"\x05\0\0\0draft\x04\0\0\0body");
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    pub fn insert_cells<K: Into<UserKey>>(
        &mut self,
        key: K,
        fields: &[field_row::Field<'_>],
    ) -> crate::Result<()> {
        let mut row = Vec::with_capacity(fields.len());
        for field in fields {
            let field_row::Cell::Value(bytes) = field.cell else {
                return Err(crate::Error::BlobRef(
                    "a reference is written by insert_cells, not in a batch",
                ));
            };
            row.push(field_row::RowField {
                column: field.column,
                tag: field.tag,
                cell: field_row::RowCell::Value(bytes),
            });
        }
        field_row::order_fields(&mut row)?;
        let encoded = field_row::encode_row(&row)?;
        // The fields may share their bytes, so memory does not bound the sum:
        // the row just encoded, which holds each of them, does.
        #[cfg(feature = "metrics")]
        let payload = row
            .iter()
            .map(|field| match field.cell {
                field_row::RowCell::Value(bytes) => bytes.len(),
                _ => 0,
            })
            .sum();
        self.entries.push(WriteBatchEntry::CellRow {
            key: key.into(),
            row: encoded.into(),
            #[cfg(feature = "metrics")]
            payload,
        });
        Ok(())
    }

    /// Returns the number of operations in the batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if the batch contains no operations.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Clears the batch, removing all entries.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Refuses a batch that writes one key as two kinds of entry, or a row of
    /// cells where `cell_rows` says the tree cannot store one.
    ///
    /// # Errors
    ///
    /// Returns [`Error::FeatureUnsupported`](crate::Error::FeatureUnsupported)
    /// for a row added with [`Self::insert_cells`] when `cell_rows` is false,
    /// and [`Error::MixedOperationBatch`](crate::Error::MixedOperationBatch)
    /// if any user key appears with differing operation types (e.g. insert + remove),
    /// which would make equal-key entries with different operation types ambiguous
    /// to later reads and merges.
    pub(crate) fn check_operations(&self, cell_rows: bool) -> crate::Result<()> {
        // Reject mixed-op duplicates unconditionally — `InternalKey` ordering
        // ties on `(user_key, seqno)` without `value_type` as tie-breaker,
        // making the read/compaction outcome ambiguous.
        let mut seen: crate::HashMap<&[u8], ValueType> =
            crate::HashMap::with_capacity_and_hasher(self.entries.len(), rustc_hash::FxBuildHasher);
        for entry in &self.entries {
            let (key_bytes, vtype) = entry.key_and_type();
            if !cell_rows && vtype == ValueType::CellRow {
                return Err(crate::Error::FeatureUnsupported(
                    "a row of cells is written only to a blob tree",
                ));
            }
            if let Some(&prev_type) = seen.get(key_bytes) {
                if prev_type != vtype {
                    return Err(crate::Error::MixedOperationBatch);
                }
            } else {
                seen.insert(key_bytes, vtype);
            }
        }
        Ok(())
    }

    /// What the tree's write accounting charges for the batch: `(values,
    /// point deletions, payload bytes)`, a deletion charged its key, anything
    /// else its key and value, and a row of cells its fields' bytes, as
    /// `insert_cells` charges them, not its encoding. Taken before the
    /// entries are built and charged after, so a batch whose entries cannot
    /// be built charges nothing.
    #[cfg(feature = "metrics")]
    pub(crate) fn accepted(&self) -> (u64, u64, u64) {
        let (mut values, mut deletions, mut payload) = (0_u64, 0_u64, 0_u64);
        for entry in &self.entries {
            let key = entry.key_and_type().0.len();
            let charged = match entry {
                WriteBatchEntry::Insert { value, .. } | WriteBatchEntry::Merge { value, .. } => {
                    values += 1;
                    key + value.len()
                }
                WriteBatchEntry::CellRow { payload, .. } => {
                    values += 1;
                    key + payload
                }
                WriteBatchEntry::Remove { .. } | WriteBatchEntry::RemoveWeak { .. } => {
                    deletions += 1;
                    key
                }
            };
            payload += charged as u64;
        }
        (values, deletions, payload)
    }

    /// The entries as [`InternalValue`]s at `seqno`, in the order added. The
    /// caller has checked them with [`Self::check_operations`].
    pub(crate) fn into_values(self, seqno: crate::SeqNo) -> Vec<InternalValue> {
        self.entries
            .into_iter()
            .map(|entry| match entry {
                WriteBatchEntry::Insert { key, value } => {
                    InternalValue::from_components(key, value, seqno, ValueType::Value)
                }
                WriteBatchEntry::Remove { key } => InternalValue::new_tombstone(key, seqno),
                WriteBatchEntry::RemoveWeak { key } => {
                    InternalValue::new_weak_tombstone(key, seqno)
                }
                WriteBatchEntry::Merge { key, value } => {
                    InternalValue::new_merge_operand(key, value, seqno)
                }
                WriteBatchEntry::CellRow { key, row, .. } => {
                    InternalValue::from_components(key, row, seqno, ValueType::CellRow)
                }
            })
            .collect()
    }
}
