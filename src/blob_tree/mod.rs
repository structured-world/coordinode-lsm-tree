// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

#[cfg(feature = "std")]
mod ahead;
pub mod field_row;
mod gc;
pub mod handle;
pub mod ingest;
pub(crate) mod links;
pub(crate) mod overwritten;
pub(crate) mod released;

#[doc(hidden)]
pub use gc::{FragmentationEntry, FragmentationMap};

use crate::path::PathBuf;
use crate::tree::inner::{FlushGuard, VersionsWriteGuard};
use crate::{
    Config, Memtable, ScanSinceEvent, SeqNo, TableId, TreeId, UserKey, UserValue,
    abstract_tree::{AbstractTree, RangeItem},
    iter_guard::{IterGuard, IterGuardImpl},
    table::Table,
    tree::inner::MemtableId,
    value::InternalValue,
    version::Version,
    vlog::{Accessor, BlobFile, BlobFileWriter},
};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::{boxed::Box, string::ToString, vec::Vec};
use core::ops::RangeBounds;
use handle::BlobIndirection;

/// Iterator value guard
pub struct Guard {
    /// The tree and the version a value still to be read is read through.
    /// `None` for an item that reads nothing more: one whose value is inline,
    /// or an indirection whose value the scan read ahead. Such a guard, the
    /// usual one of a scan, holds no reference to either, so handing it out
    /// and resolving it bumps no shared count.
    source: Option<(crate::BlobTree, Version)>,
    /// Whether resolving the value caches it, as the tree said when the scan
    /// began.
    fill: crate::config::BlobCacheFill,
    /// The values of this item the scan read ahead for it, when it does not
    /// cache them: resolved from here, not read again.
    prefetched: AheadValues,
    kv: crate::Result<InternalValue>,
    /// Present when this guard came from a scan that can read ahead; resolving
    /// a value through it is what arms that read-ahead.
    prefetch: Option<Arc<ScanPrefetch>>,
    /// Whether a forward scan already reading its values handed this guard
    /// out: its value is then read as the scan's next one in its file, with
    /// the kernel's readahead, not as a lookup reads it.
    scan: bool,
}

/// The values a scan read ahead for one item.
enum AheadValues {
    None,
    /// An indirection's value: no allocation per guard.
    One([(crate::vlog::ValueHandle, UserValue); 1]),
    /// A cell row's objects.
    Many(Vec<(crate::vlog::ValueHandle, UserValue)>),
}

impl AheadValues {
    fn as_slice(&self) -> &[(crate::vlog::ValueHandle, UserValue)] {
        match self {
            Self::None => &[],
            Self::One(value) => value,
            Self::Many(values) => values,
        }
    }
}

impl IterGuard for Guard {
    fn into_inner_if(
        self,
        pred: impl Fn(&UserKey) -> bool,
    ) -> crate::Result<(UserKey, Option<UserValue>)> {
        let kv = self.kv?;

        // Deliberately does NOT arm the scan's read-ahead, even on a match.
        // This method exists so a caller can decide per key whether the value
        // is worth reading, and a sparse predicate is the case it exists for.
        // Arming on the first match would read ahead for every later item
        // before its own predicate could reject it, which is exactly the I/O
        // the caller asked to avoid: one match in a thousand would turn a
        // selective scan into a full read of the value log. A caller that
        // wants every value uses `into_inner`, and that is what arms it.
        if pred(&kv.key.user_key) {
            resolve(self.source, self.fill, self.prefetched, self.scan, kv)
                .map(|(k, v)| (k, Some(v)))
        } else {
            Ok((kv.key.user_key, None))
        }
    }

    fn key(self) -> crate::Result<UserKey> {
        self.kv.map(|kv| kv.key.user_key)
    }

    fn size(self) -> crate::Result<u32> {
        let kv = self.kv?;

        if kv.key.value_type.is_indirection() {
            Ok(BlobIndirection::decode_slice(&kv.value)?.size)
        } else if kv.key.value_type.is_cell_row() {
            field_row::logical_len(&kv.value)
        } else if kv.key.value_type.is_damaged() {
            Err(kv.key.damaged())
        } else {
            #[expect(clippy::cast_possible_truncation, reason = "values are u32 max length")]
            Ok(kv.value.len() as u32)
        }
    }

    fn into_inner(self) -> crate::Result<(UserKey, UserValue)> {
        if let Some(p) = &self.prefetch {
            p.note_resolved();
        }
        resolve(self.source, self.fill, self.prefetched, self.scan, self.kv?)
    }
}

/// The key and value of a guard's item `kv`: the value read ahead for an
/// indirection as it is, with no second decode of its pointer; a value read
/// through `source`; or, with no source, the inline value the item holds
/// (see [`Guard::source`]).
fn resolve(
    source: Option<(crate::BlobTree, Version)>,
    fill: crate::config::BlobCacheFill,
    prefetched: AheadValues,
    scan: bool,
    kv: InternalValue,
) -> RangeItem {
    match (prefetched, source) {
        // Taken for this very item, under its key, by its own pointer.
        (AheadValues::One([(_, value)]), _) => Ok((kv.key.user_key, value)),
        (prefetched, Some((tree, version))) => resolve_value_handle(
            tree.id(),
            &tree.index.config.cache,
            fill,
            // A guard a scan has not armed yet reads its value as a lookup
            // of the scan's own, in one request: it is the scan's first.
            if scan {
                crate::vlog::ValueRead::Scan
            } else {
                crate::vlog::ValueRead::Lookup {
                    cold: crate::table::util::ColdReads::default(),
                }
            },
            prefetched.as_slice(),
            &version,
            #[cfg(feature = "metrics")]
            tree.metrics(),
            kv,
        ),
        (_, None) if kv.key.value_type.is_damaged() => Err(kv.key.damaged()),
        (_, None) => Ok((kv.key.user_key, kv.value)),
    }
}

/// The tree and version a guard of `item` reads its value through, when it
/// has one to read: a cell row's objects, or an indirection's value the scan
/// did not read ahead (see [`Guard::source`]).
fn guard_source(
    tree: &crate::BlobTree,
    version: &Version,
    item: &crate::Result<InternalValue>,
    prefetched: &AheadValues,
) -> Option<(crate::BlobTree, Version)> {
    let kv = item.as_ref().ok()?;
    let value_type = kv.key.value_type;
    // The usual item of a scan falls through: an inline value, or an
    // indirection read ahead.
    if value_type.is_cell_row()
        || (value_type.is_indirection() && !matches!(prefetched, AheadValues::One(_)))
    {
        return Some((tree.clone(), version.clone()));
    }
    None
}

/// Writes `value` under `key` to the blob file, compressed ahead as `pre` when
/// it was, and its indirection to the table.
fn write_separated(
    blob_writer: &mut BlobFileWriter,
    table_writer: &mut crate::table::multi_writer::MultiWriter,
    mut key: crate::key::InternalKey,
    value: &[u8],
    pre: Option<crate::vlog::blob_file::writer::PreCompressed>,
) -> crate::Result<()> {
    let indirection = blob_writer.write_pre(&key.user_key, key.seqno, value, pre)?;
    let mut encoded = [0; BlobIndirection::ENCODED_CAP];
    let pointer = indirection.encode_in(&mut encoded);
    key.value_type = crate::ValueType::Indirection;
    table_writer.write(InternalValue::new(key, UserValue::new(pointer)))?;
    table_writer.register_blob(indirection);
    Ok(())
}

/// Writes the oldest value `ahead` holds, `false` when it holds none.
#[cfg(feature = "std")]
fn write_ahead(
    ahead: &mut ahead::ValuesAhead,
    blob_writer: &mut BlobFileWriter,
    table_writer: &mut crate::table::multi_writer::MultiWriter,
) -> crate::Result<bool> {
    let Some(next) = ahead.take() else {
        return Ok(false);
    };
    let (separated, pre) = next?;
    blob_writer.select_lifetime_class(separated.class)?;
    write_separated(
        blob_writer,
        table_writer,
        separated.key,
        &separated.value,
        Some(pre),
    )?;
    Ok(true)
}

/// The value `prefetched` holds for `vhandle`: read ahead for this very item,
/// under its key, so its place and declared size are what identify it.
fn prefetched_value(
    prefetched: &[(crate::vlog::ValueHandle, UserValue)],
    vhandle: &crate::vlog::ValueHandle,
) -> Option<UserValue> {
    prefetched
        .iter()
        .find(|(held, _)| held == vhandle)
        .map(|(_, value)| value.clone())
}

/// Finishes a flush's blob and table outputs side by side. Neither syncs (the
/// install does), but a blob writer's finish still compresses its last frames,
/// which is work the table's finish need not wait for.
fn finish_flush(
    blob_writer: BlobFileWriter,
    table_writer: crate::table::multi_writer::MultiWriter,
) -> (
    crate::Result<FinishedBlobs>,
    crate::Result<crate::table::multi_writer::Written>,
) {
    // With no value in a blob file there is nothing to compress beside the
    // table's finish, and a thread would cost more than the empty finish.
    if !blob_writer.holds_values() {
        return (blob_writer.finish_keeping_files(), table_writer.finish());
    }
    #[cfg(feature = "std")]
    {
        std::thread::scope(|scope| {
            let blob = scope.spawn(|| blob_writer.finish_keeping_files());
            let table = table_writer.finish();
            let blob = blob
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            (blob, table)
        })
    }
    #[cfg(not(feature = "std"))]
    {
        (blob_writer.finish_keeping_files(), table_writer.finish())
    }
}

/// A flush's blob files, with those written through a handle kept open for
/// the install's sync, by id.
type FinishedBlobs = (
    Vec<BlobFile>,
    Vec<(
        crate::vlog::BlobFileId,
        alloc::boxed::Box<dyn crate::fs::FsFile>,
    )>,
);

/// The change event `entry` stands for in `version`, as both change scans of
/// a blob tree emit it: a row written as cells keeps its fields, each kept in
/// a blob file read; any other value is resolved whole.
fn change_event(
    tree_id: TreeId,
    cache: &crate::Cache,
    fill: crate::config::BlobCacheFill,
    read: crate::vlog::ValueRead,
    version: &Version,
    #[cfg(feature = "metrics")] metrics: &crate::metrics::Metrics,
    entry: InternalValue,
) -> crate::Result<ScanSinceEvent> {
    let seqno = entry.key.seqno;
    if entry.key.value_type.is_cell_row() {
        let accessor = Accessor::new(
            &version.blob_files,
            fill,
            #[cfg(feature = "metrics")]
            Some(metrics),
        )
        .reading(read);
        let mut cells = Vec::new();
        for field in field_row::decode_row(&entry.value)? {
            let value = match field.cell {
                field_row::RowCell::Lost { .. } => return Err(entry.key.damaged()),
                field_row::RowCell::Value(bytes) => UserValue::from(bytes),
                field_row::RowCell::Ref { indirection, .. } => {
                    let object = accessor
                        .get_stored(
                            tree_id,
                            &entry.key.user_key,
                            &indirection.vhandle,
                            indirection.stored,
                            cache,
                        )?
                        .ok_or_else(missing_field_row_blob)?;
                    if object.len() != indirection.size as usize {
                        return Err(crate::Error::InvalidHeader(
                            "field row: referenced object differs from its recorded size",
                        ));
                    }
                    object
                }
            };
            cells.push(crate::ScanSinceCell {
                column: field.column,
                tag: field.tag,
                value,
            });
        }
        return Ok(ScanSinceEvent::InsertCells {
            key: entry.key.user_key,
            cells,
            seqno,
        });
    }
    let (key, value) = resolve_value_handle(
        tree_id,
        cache,
        fill,
        read,
        &[],
        version,
        #[cfg(feature = "metrics")]
        metrics,
        entry,
    )?;
    Ok(ScanSinceEvent::Insert { key, value, seqno })
}

/// The error of a field row's reference into a blob file the version does
/// not hold, built only when it is returned.
#[cold]
fn missing_field_row_blob() -> crate::Error {
    crate::Error::InvalidHeader(
        "field row: a reference names a blob file the version does not hold",
    )
}

/// The error of an indirection into a blob file the version does not hold,
/// built only when it is returned.
#[cold]
fn missing_indirection_blob() -> crate::Error {
    crate::Error::InvalidHeader(
        "blob tree: an indirection names a blob file the version does not hold",
    )
}

/// The key and value `item` stands for in `version`: a value in a blob file
/// read through `cache` under `fill` as `read` says, unless `prefetched`
/// holds it.
#[cfg_attr(
    feature = "metrics",
    expect(
        clippy::too_many_arguments,
        reason = "where a value is read from, how, what is already read of it, and where it is counted"
    )
)]
pub(crate) fn resolve_value_handle(
    tree_id: TreeId,
    cache: &crate::Cache,
    fill: crate::config::BlobCacheFill,
    read: crate::vlog::ValueRead,
    prefetched: &[(crate::vlog::ValueHandle, UserValue)],
    version: &Version,
    #[cfg(feature = "metrics")] metrics: &crate::metrics::Metrics,
    item: InternalValue,
) -> RangeItem {
    if item.key.value_type.is_cell_row() {
        let accessor = Accessor::new(
            &version.blob_files,
            fill,
            #[cfg(feature = "metrics")]
            Some(metrics),
        )
        .reading(read);
        let value = field_row::resolve_row(&item.key, &item.value, |vptr| {
            if let Some(value) = prefetched_value(prefetched, &vptr.vhandle) {
                return Ok(value);
            }
            // A reference to an object the version no longer holds is damage,
            // reported as such rather than read as an empty field.
            accessor
                .get_stored(
                    tree_id,
                    &item.key.user_key,
                    &vptr.vhandle,
                    vptr.stored,
                    cache,
                )?
                .ok_or_else(missing_field_row_blob)
        })?;
        return Ok((item.key.user_key, UserValue::from(value)));
    }
    if item.key.value_type.is_indirection() {
        let vptr = BlobIndirection::decode_slice(&item.value)?;
        if let Some(value) = prefetched_value(prefetched, &vptr.vhandle) {
            return Ok((item.key.user_key, value));
        }

        // Resolve indirection using value log. No dictionary passed: each blob
        // file carries the one its own descriptor names, pinned for as long as
        // this version keeps the file alive.
        let accessor = Accessor::new(
            &version.blob_files,
            fill,
            #[cfg(feature = "metrics")]
            Some(metrics),
        )
        .reading(read);

        // An indirection naming a blob file the version does not hold is
        // damage, reported as such, the way a cell row's dangling reference is.
        let value = accessor
            .get_stored(
                tree_id,
                &item.key.user_key,
                &vptr.vhandle,
                vptr.stored,
                cache,
            )?
            .ok_or_else(missing_indirection_blob)?;
        Ok((item.key.user_key, value))
    } else if item.key.value_type.is_damaged() {
        Err(item.key.damaged())
    } else {
        let k = item.key.user_key;
        let v = item.value;
        Ok((k, v))
    }
}

/// How a batched read gets one separated value: see [`BlobSource::plan_value`].
pub(crate) enum ValuePlan<'v> {
    /// The value, from the cache.
    Ready(UserValue),
    /// One record to read.
    Read(ValueRead<'v>),
    /// Read on the value's own path.
    Alone,
}

/// What a batched read reads for one value: the `len` bytes of `blob_file`
/// at `offset` that hold the frame the handle names, or the value's record
/// alone when `record` says it is packed.
pub(crate) struct ValueRead<'v> {
    pub(crate) blob_file: &'v BlobFile,
    pub(crate) vhandle: crate::vlog::ValueHandle,
    pub(crate) offset: u64,
    pub(crate) len: usize,
    pub(crate) record: bool,
    /// Whether it reads a block, which may hold other values of the batch.
    pub(crate) in_block: bool,
    /// What a read of the value on its own claims its load as; `None` where
    /// it claims none, and this read then has nobody to share with.
    pub(crate) shared_as: Option<crate::cache::LoadIdentity>,
}

/// What a batched read does with a value whose read it is about to issue: see
/// [`BlobSource::claim_read`].
pub(crate) enum ValueTurn<'c> {
    /// Issue it, leading its load where there is a lead.
    Read(Option<crate::cache::BlobLead<'c>>),
    /// Another read has the value or is reading it: take it from there, by
    /// [`BlobSource::value_shared`], once the batch leads no load.
    Later(crate::cache::SharedBlob),
}

/// The value a batched read's bytes hold: where it lies, and whether they are
/// its packed record alone.
#[derive(Clone, Copy)]
pub(crate) struct ValueAt<'v> {
    pub(crate) blob_file: &'v BlobFile,
    pub(crate) vhandle: crate::vlog::ValueHandle,
    pub(crate) record: bool,
}

impl<'v> ValueRead<'v> {
    /// The value this read is for.
    pub(crate) fn value_at(&self) -> ValueAt<'v> {
        ValueAt {
            blob_file: self.blob_file,
            vhandle: self.vhandle,
            record: self.record,
        }
    }
}

/// Where a blob tree's values kept in the value log are read from: the tree
/// they belong to and the cache their blocks go through.
#[derive(Clone)]
pub(crate) struct BlobSource {
    pub(crate) tree_id: TreeId,
    pub(crate) cache: Arc<crate::Cache>,
    /// Whether the values read through it go into the cache, as the tree's
    /// runtime config said when the read began.
    pub(crate) fill: crate::config::BlobCacheFill,
    /// How a cold read of a large value is issued (in parts, in order), as
    /// the device under the tree rewards, by the tree's runtime config when
    /// the read began.
    pub(crate) cold: crate::table::util::ColdReads,
    /// The most threads one read runs on, by the tree's runtime config when
    /// the read began.
    #[cfg(all(feature = "std", target_os = "linux"))]
    pub(crate) read_threads: usize,
    #[cfg(feature = "metrics")]
    pub(crate) metrics: Arc<crate::metrics::Metrics>,
}

impl BlobSource {
    /// The source of a read beginning now, under `runtime`: one snapshot of it
    /// for every setting.
    pub(crate) fn new(
        tree_id: TreeId,
        cache: &Arc<crate::Cache>,
        runtime: &crate::runtime_config::RuntimeConfig,
        #[cfg(feature = "metrics")] metrics: &Arc<crate::metrics::Metrics>,
    ) -> Self {
        Self {
            tree_id,
            cache: Arc::clone(cache),
            fill: runtime.blob_cache_fill,
            cold: runtime.cold_reads(),
            #[cfg(all(feature = "std", target_os = "linux"))]
            read_threads: runtime.read_threads,
            #[cfg(feature = "metrics")]
            metrics: Arc::clone(metrics),
        }
    }

    /// How a lookup through this source reads a value.
    const fn lookup(&self) -> crate::vlog::ValueRead {
        crate::vlog::ValueRead::Lookup { cold: self.cold }
    }

    /// The value `item` stands for in `version`: read from the value log when
    /// it is an indirection, its own bytes otherwise.
    pub(crate) fn value(&self, version: &Version, item: InternalValue) -> crate::Result<UserValue> {
        resolve_value_handle(
            self.tree_id,
            &self.cache,
            self.fill,
            self.lookup(),
            &[],
            version,
            #[cfg(feature = "metrics")]
            &self.metrics,
            item,
        )
        .map(|(_, value)| value)
    }

    /// Bytes `range` of the value `item` stands for in `version`: of a value
    /// in the value log only the frames the range covers are read, any other
    /// value is resolved whole and cut.
    ///
    /// # Errors
    ///
    /// [`crate::Error::ValueRange`] for a range outside the value, and as
    /// [`Self::value`].
    pub(crate) fn value_range(
        &self,
        version: &Version,
        item: InternalValue,
        range: core::ops::Range<u64>,
    ) -> crate::Result<UserValue> {
        if !item.key.value_type.is_indirection() {
            let value = self.value(version, item)?;
            return crate::vlog::accessor::slice_range(&value, &range);
        }
        let vptr = BlobIndirection::decode_slice(&item.value)?;
        Accessor::new(
            &version.blob_files,
            self.fill,
            #[cfg(feature = "metrics")]
            Some(&self.metrics),
        )
        .get_range(
            self.tree_id,
            &item.key.user_key,
            &vptr.vhandle,
            vptr.stored,
            range,
            &self.cache,
        )?
        .ok_or_else(missing_indirection_blob)
    }

    /// How a batched read gets the value the indirection `item` of `key` stands
    /// for in `version`: from the cache, by reading the one frame of a blob file
    /// that holds it, or on its own path through [`Self::value`] (a cell row,
    /// a chunked value, a reference the version does not hold, a malformed
    /// one), which also reports what is wrong with it. Nothing here blocks on
    /// I/O.
    ///
    /// Each value plans a read of its own frame; the batch issues one for all
    /// its values of a frame.
    pub(crate) fn plan_value<'v>(
        &self,
        version: &'v Version,
        key: &[u8],
        item: &crate::value::KeyVersion,
    ) -> ValuePlan<'v> {
        use crate::cache::LoadIdentity;
        use crate::vlog::blob_file::{frame::FrameKind, reader};

        if !item.value_type.is_indirection() {
            return ValuePlan::Alone;
        }
        let Ok(indirection) = BlobIndirection::decode_slice(&item.value) else {
            return ValuePlan::Alone;
        };
        let vhandle = indirection.vhandle;
        // A value with frames of its own that this read does not cache is
        // kept by the page cache alone: the cache is not asked for it.
        let own = matches!(
            indirection.stored,
            crate::blob_tree::handle::Stored::Frames(_)
        );
        let cached = if own && !self.fill.fills() {
            None
        } else {
            self.cache.get_blob_frame(self.tree_id, vhandle.frame_at())
        };
        if let Some(frame) = &cached
            && frame.header.kind != FrameKind::Head
        {
            return match reader::value_in(frame, vhandle.index, key) {
                Ok(value) => ValuePlan::Ready(value),
                Err(_) => ValuePlan::Alone,
            };
        }
        let Some(blob_file) = version.blob_files.get(vhandle.blob_file_id) else {
            return ValuePlan::Alone;
        };
        // A packed value is its record alone, as a single read reads it: its
        // block is read only by a scan or a fill.
        if let crate::blob_tree::handle::Stored::Packed(len) = indirection.stored {
            if let Some(record) =
                self.cache
                    .get_blob_record(self.tree_id, vhandle.frame_at(), vhandle.index)
            {
                return match crate::vlog::blob_file::packed::cached_value(&record, key) {
                    Ok(value) => ValuePlan::Ready(value),
                    Err(_) => ValuePlan::Alone,
                };
            }
            let Ok(offset) = crate::vlog::accessor::record_offset(blob_file, &vhandle, len) else {
                return ValuePlan::Alone;
            };
            return ValuePlan::Read(ValueRead {
                blob_file,
                vhandle,
                offset,
                len: len as usize,
                record: true,
                in_block: false,
                shared_as: Some(LoadIdentity::BlobFrame),
            });
        }
        // A cached head holds none of its value: a range read left it, or the
        // value is too heavy to be cached whole. Its chunks all cached, the
        // value's own path assembles it from them with no read; one missing
        // any is read whole, head and chunks, in the one queued read below,
        // not chunk by chunk on that path.
        if let Some(head) = &cached
            && let Ok(chunks) = reader::chunk_frames(head, vhandle.frame, blob_file.frame_count())
            && chunks.into_iter().all(|frame| {
                self.cache.contains_blob_frame(
                    self.tree_id,
                    crate::cache::BlobFrameAt {
                        blob_file_id: vhandle.blob_file_id,
                        frame,
                    },
                )
            })
        {
            return ValuePlan::Alone;
        }
        let Ok((offset, frame_len)) = reader::Reader::frame_span(blob_file, vhandle.frame) else {
            return ValuePlan::Alone;
        };
        // A chunked value's frames lie one after the other, its head first,
        // and take what it is charged: read in one go, head and chunks, when
        // that charge ends at a frame of the file.
        let len = match indirection.stored {
            crate::blob_tree::handle::Stored::Frames(stored)
                if stored as usize > frame_len
                    && blob_file.is_frame_boundary(offset + u64::from(stored)) =>
            {
                stored as usize
            }
            _ => frame_len,
        };
        let shared_as = if own && !self.fill.fills() {
            None
        } else if len == frame_len {
            Some(LoadIdentity::BlobFrame)
        } else {
            // One too heavy to be cached whole is read chunk by chunk on its
            // own, each its own load.
            ((len - frame_len) as u64 <= self.cache.max_entry_weight())
                .then_some(LoadIdentity::BlobValue)
        };
        ValuePlan::Read(ValueRead {
            blob_file,
            vhandle,
            offset,
            len,
            record: false,
            in_block: matches!(
                indirection.stored,
                crate::blob_tree::handle::Stored::InBlock(_)
            ),
            shared_as,
        })
    }

    /// Claims the load of what `read` is about to read, so a read missing it
    /// meanwhile waits for it instead of reading it again. Never waits: a
    /// value another read has in flight is left for [`ValueTurn::Later`].
    pub(crate) fn claim_read(&self, read: &ValueRead<'_>) -> ValueTurn<'_> {
        use crate::cache::BatchedBlobClaim;

        let Some(identity) = read.shared_as else {
            return ValueTurn::Read(None);
        };
        let record = read.record.then_some(read.vhandle.index);
        let at = read.vhandle.frame_at();
        match self
            .cache
            .claim_batched_blob(self.tree_id, at, record, identity)
        {
            BatchedBlobClaim::Lead(lead) => ValueTurn::Read(Some(lead)),
            BatchedBlobClaim::Elsewhere(shared) => ValueTurn::Later(shared),
            BatchedBlobClaim::Alone => ValueTurn::Read(None),
        }
    }

    /// The values of `later`, which other reads are loading (see
    /// [`Self::claim_read`]), each with the key index it is for, as they come:
    /// those whose read offers what it read first, decoded here for every read
    /// waiting on them, then those whose read has ended, which stay there to
    /// take. With neither, it waits for the first of them. Every pass takes
    /// all there is, so values that are all there cost one pass, not one each.
    pub(crate) fn take_shared(
        &self,
        version: &Version,
        mut later: Vec<(usize, InternalValue, crate::cache::SharedBlob)>,
    ) -> Vec<(usize, crate::Result<UserValue>)> {
        let mut taken = Vec::with_capacity(later.len());
        loop {
            let before = taken.len();
            let mut at = 0;
            while let Some((_, _, shared)) = later.get(at) {
                if !shared.is_offered() {
                    at += 1;
                    continue;
                }
                let (idx, item, shared) = later.swap_remove(at);
                match self.decode_offered(version, &item, shared) {
                    Ok(Some(value)) => taken.push((idx, Ok(value))),
                    Ok(None) => taken.push((idx, self.value(version, item))),
                    // Another read took it first: left for a later pass.
                    Err(shared) => {
                        later.push((idx, item, shared));
                        let last = later.len() - 1;
                        later.swap(at, last);
                        at += 1;
                    }
                }
            }
            let ended = later.extract_if(.., |(_, _, shared)| shared.is_ready());
            taken.extend(
                ended.map(|(idx, item, shared)| (idx, self.value_shared(version, item, shared))),
            );
            let Some((_, _, first)) = later.first() else {
                return taken;
            };
            if taken.len() == before {
                first.wait_for_offer();
            }
        }
    }

    /// The value `item`, an indirection, stands for in `version`, decoded
    /// from the bytes the read `shared` waits on offers, and handed on to the
    /// other reads waiting on it: `None` when they do not check out, or `item`
    /// names nothing `version` holds, and the value is then read on its own
    /// path, which reports what is wrong. `shared` back when nothing is offered
    /// any more.
    fn decode_offered(
        &self,
        version: &Version,
        item: &InternalValue,
        shared: crate::cache::SharedBlob,
    ) -> Result<Option<UserValue>, crate::cache::SharedBlob> {
        let Ok(indirection) = BlobIndirection::decode_slice(&item.value) else {
            return Ok(None);
        };
        let vhandle = indirection.vhandle;
        let record = matches!(
            indirection.stored,
            crate::blob_tree::handle::Stored::Packed(_)
        );
        let (lead, bytes) = self.cache.lead_offered_blob(
            self.tree_id,
            vhandle.frame_at(),
            record.then_some(vhandle.index),
            shared,
        )?;
        let Some(blob_file) = version.blob_files.get(vhandle.blob_file_id) else {
            return Ok(None);
        };
        let read = ValueAt {
            blob_file,
            vhandle,
            record,
        };
        Ok(self
            .finish_offered(version, &item.key.user_key, read, &bytes, lead)
            .0)
    }

    /// As [`Self::finish_value`], for bytes that were offered: decoded apart
    /// from the read that brought them, so the decode is timed here for the
    /// estimate that decides whether misses share loads. Bytes that do not
    /// check out give no value.
    // Out of line, as `finish_value` lies in the path of a value nobody waits
    // on, and is to be inlined there alone.
    #[inline(never)]
    pub(crate) fn finish_offered(
        &self,
        version: &Version,
        key: &[u8],
        read: ValueAt<'_>,
        bytes: &crate::Slice,
        lead: crate::cache::BlobLead<'_>,
    ) -> (Option<UserValue>, Option<crate::vlog::accessor::HeldFrame>) {
        let timer = crate::Cache::time_load();
        let finished = self
            .finish_value(version, key, read, bytes, Some(lead))
            .unwrap_or((None, None));
        let at = read.vhandle.frame_at();
        if read.record {
            self.cache
                .record_blob_record_load(self.tree_id, at, read.vhandle.index, timer);
        } else {
            self.cache.record_blob_load(self.tree_id, at, timer);
        }
        finished
    }

    /// The value `item`, an indirection, stands for in `version`, out of
    /// `shared`, another read of it (see [`Self::claim_read`]), waited for if
    /// it has not ended; read as [`Self::value`] reads it when that one failed.
    ///
    /// # Errors
    ///
    /// As [`Self::value`].
    fn value_shared(
        &self,
        version: &Version,
        item: InternalValue,
        shared: crate::cache::SharedBlob,
    ) -> crate::Result<UserValue> {
        let vhandle = BlobIndirection::decode_slice(&item.value)?.vhandle;
        let accessor = Accessor::new(
            &version.blob_files,
            self.fill,
            #[cfg(feature = "metrics")]
            Some(&self.metrics),
        );
        match accessor.value_shared(
            self.tree_id,
            &item.key.user_key,
            &vhandle,
            &self.cache,
            shared,
        )? {
            Some(value) => Ok(value),
            None => self.value(version, item),
        }
    }

    /// `blob_file` open for a batched lookup, from the descriptor cache or
    /// opened now, advised random access as a single lookup's is: it may
    /// block, so a batched read calls it from a job.
    pub(crate) fn open_blob_file(
        &self,
        blob_file: &BlobFile,
    ) -> crate::Result<Arc<dyn crate::fs::FsFile>> {
        let id = crate::GlobalTableId::from((self.tree_id, blob_file.id()));
        Ok(blob_file
            .file_accessor()
            .get_or_open_blob_file(&id, &blob_file.0.path, crate::file_accessor::ReadAhead::Off)?
            .0)
    }

    /// The value `read` planned, from the frame's `bytes` as read: checked as
    /// a single read checks it, counted, and the frame cached when the read
    /// caches what it reads. A chunked value read whole, head and chunks, is
    /// assembled out of them; `None` for one read only as far as its head,
    /// whose chunks are read on the value's own path, which finds the head
    /// cached. The frame comes back beside the value when it holds values of
    /// its own (a block or a single), for the other values of the batch in it.
    /// `lead` hands what was read to the reads waiting on it.
    ///
    /// # Errors
    ///
    /// The frame fails its checks or lists another key at the handle's index;
    /// the caller then reads the value on its own path, which reports the
    /// failure as a single read would.
    pub(crate) fn finish_value(
        &self,
        version: &Version,
        key: &[u8],
        read: ValueAt<'_>,
        bytes: &crate::Slice,
        lead: Option<crate::cache::BlobLead<'_>>,
    ) -> crate::Result<(Option<UserValue>, Option<crate::vlog::accessor::HeldFrame>)> {
        use crate::vlog::blob_file::{frame::FrameKind, reader};

        let accessor = Accessor::new(
            &version.blob_files,
            self.fill,
            #[cfg(feature = "metrics")]
            Some(&self.metrics),
        );
        if read.record {
            let value = accessor.record_read(
                self.tree_id,
                read.blob_file,
                key,
                &read.vhandle,
                bytes,
                &self.cache,
                lead,
            )?;
            return Ok((Some(value), None));
        }
        let malformed = || crate::Error::InvalidHeader("Blob");
        let (start, end) = read
            .blob_file
            .frame_span(read.vhandle.frame)
            .ok_or_else(malformed)?;
        let frame_bytes = |start_at: u64, end_at: u64| -> crate::Result<crate::Slice> {
            let from = usize::try_from(start_at - start).map_err(|_| malformed())?;
            let to = usize::try_from(end_at - start).map_err(|_| malformed())?;
            if to > bytes.len() {
                return Err(malformed());
            }
            Ok(bytes.slice(from..to))
        };
        let mut decoded = 0;
        let parsed = reader::Reader::decode_at(
            read.blob_file,
            read.vhandle.frame,
            &frame_bytes(start, end)?,
            &mut decoded,
        );
        accessor.count_decoded(decoded);
        let frame = parsed?;
        let head_len = usize::try_from(end - start).map_err(|_| malformed())?;
        // A chunked value read whole is cached whole, as a single read caches
        // it, unless it is heavier than the cache keeps an entry of.
        if self.fill.fills()
            && frame.header.kind == FrameKind::Head
            && bytes.len() > head_len
            && frame.whole_weight() <= self.cache.max_entry_weight()
        {
            reader::check_key(&frame, read.vhandle.index, key)?;
            let at = read.vhandle.frame_at();
            let (whole, chunks) =
                accessor.whole_read(read.blob_file, frame, at, bytes, head_len)?;
            let value = whole.payload.clone();
            Accessor::keep_read(self.tree_id, at, &self.cache, lead, whole, true);
            self.cache.evict_chunks_of_whole(self.tree_id, at, chunks);
            return Ok((Some(value), None));
        }
        // Shared only with the cache and the reads waiting on it: the batch's
        // other values in the frame are taken out of it here, by reference.
        let at = read.vhandle.frame_at();
        let fills = crate::vlog::accessor::caches(self.fill, &self.cache, self.tree_id, at, &frame);
        // Read with the chunks after it, a head decoded as a view would keep
        // the whole value's read alive in the cache, which charges it only its
        // own bytes: it is cached detached. A frame read alone is the whole
        // read and is shared as it is; a head is not the value the reads
        // waiting on a chunked one asked for, and they read it themselves.
        let alone = bytes.len() == head_len;
        let frame = if alone || !fills {
            frame
        } else {
            let (owned, copied) = crate::vlog::accessor::own_frame(frame, bytes, true);
            accessor.count_gather(copied);
            owned
        };
        let lead = lead.filter(|_| alone);
        let frame = Accessor::keep_read(self.tree_id, at, &self.cache, lead, frame, fills);
        if frame.header.kind != FrameKind::Head {
            let value = reader::value_in(&frame, read.vhandle.index, key)?;
            return Ok((Some(value), Some(frame)));
        }
        reader::check_key(&frame, read.vhandle.index, key)?;
        if bytes.len() == head_len {
            return Ok((None, None));
        }
        let area = frame_bytes(end, start + bytes.len() as u64)?;
        // The chunks follow the head back to back: a value stored as it is
        // is handed out of the read as it lies, any other decoded into place.
        // Those of one too heavy to be cached whole are not cached apart, as a
        // read of it alone caches them: each would take a copy of its own,
        // measured at 40% more time for a value of 10 MiB whose chunks are gone
        // before it is read again, against 27% less where they are not.
        let value = accessor.stored_chunks(read.blob_file, &frame, &area)?;
        Ok((Some(value), None))
    }

    /// The value of `key` at `index` of `frame`, which a batch read for
    /// another of its values and `key`'s indirection names too: `None` when
    /// the entry there is not `key`'s, and then it is read on its own path.
    pub(crate) fn value_in_frame(
        frame: &crate::vlog::blob_file::frame::DecodedFrame,
        index: u16,
        key: &[u8],
    ) -> Option<UserValue> {
        crate::vlog::blob_file::reader::value_in(frame, index, key).ok()
    }

    /// The value of `key` that `read` reads through `file`, if the system
    /// holds all of it in memory: read without waiting, and decoded, cached
    /// and shared as a queued read of it is. A read that fails or does not
    /// check out is `None` too, for the queued one to meet it again. A block read
    /// is left in `block`, for the other values of the batch in it: the cache
    /// may not keep it.
    pub(crate) fn value_in_memory(
        &self,
        version: &Version,
        key: &[u8],
        read: &ValueRead<'_>,
        file: &dyn crate::fs::FsFile,
        held: &mut crate::held_reads::HeldReads,
        block: &mut Option<crate::vlog::accessor::HeldFrame>,
    ) -> Option<UserValue> {
        let timer = Self::time_read(read);
        let bytes = held.read(
            self.cache.held_streak(),
            self.cold.solid,
            file,
            read.offset,
            read.len,
            crate::slice::UnfilledSlice::recycled,
        )?;
        self.finish_in_memory(version, key, read, &bytes, timer, block)
    }

    /// [`Self::value_in_memory`] for a large value, read into what `memory`
    /// makes: asking whether the system holds it is a small part of its read.
    /// Not for a value in a block, which this does not hand back.
    #[cfg(all(feature = "std", target_os = "linux"))]
    pub(crate) fn large_value_in_memory(
        &self,
        version: &Version,
        key: &[u8],
        read: &ValueRead<'_>,
        file: &dyn crate::fs::FsFile,
        memory: impl FnOnce() -> crate::slice::UnfilledSlice,
    ) -> Option<UserValue> {
        let timer = Self::time_read(read);
        let bytes = crate::file::read_if_held(file, read.offset, read.len, |_| memory())?;
        self.finish_in_memory(version, key, read, &bytes, timer, &mut None)
    }

    /// Times `read` from here on, for the estimate that decides whether misses
    /// share loads: one that nobody shares is not timed, as a single read of
    /// its value is not.
    #[inline]
    fn time_read(read: &ValueRead<'_>) -> Option<crate::inflight::LoadTimer> {
        read.shared_as.map(|_| crate::Cache::time_load())
    }

    /// The value of `key` out of `bytes`, which `read` read out of memory. A
    /// block goes to `block`, not back with the value: most values lie in none,
    /// and the pair would be copied for each of them.
    #[inline]
    fn finish_in_memory(
        &self,
        version: &Version,
        key: &[u8],
        read: &ValueRead<'_>,
        bytes: &crate::Slice,
        timer: Option<crate::inflight::LoadTimer>,
        block: &mut Option<crate::vlog::accessor::HeldFrame>,
    ) -> Option<UserValue> {
        self.count_issued(version, read);
        let Some(timer) = timer else {
            return self.finish_unshared(version, key, read.value_at(), bytes);
        };
        let lead = match self.claim_read(read) {
            ValueTurn::Read(lead) => lead,
            // The bytes are here: nothing is left to wait on another read for.
            ValueTurn::Later(_) => None,
        };
        let (value, frame) = self
            .finish_value(version, key, read.value_at(), bytes, lead)
            .ok()?;
        self.cache.record_batch_poll(timer, 1);
        if read.in_block {
            *block = frame;
        }
        value
    }

    /// [`Self::finish_value`] for bytes nobody shares and the cache does not
    /// keep: a value alone in its frame is taken out of it where it is
    /// decoded, with no frame handed on.
    #[inline]
    fn finish_unshared(
        &self,
        version: &Version,
        key: &[u8],
        read: ValueAt<'_>,
        bytes: &crate::Slice,
    ) -> Option<UserValue> {
        use crate::vlog::blob_file::reader;

        let (start, end) = read.blob_file.frame_span(read.vhandle.frame)?;
        if bytes.len() as u64 != end - start {
            // A head and the chunks after it.
            return self.finish_value(version, key, read, bytes, None).ok()?.0;
        }
        let mut decoded = 0;
        let frame =
            reader::Reader::decode_at(read.blob_file, read.vhandle.frame, bytes, &mut decoded);
        Accessor::new(
            &version.blob_files,
            self.fill,
            #[cfg(feature = "metrics")]
            Some(&self.metrics),
        )
        .count_decoded(decoded);
        // A head read alone holds no value: it is read on its own path.
        reader::value_in(&frame.ok()?, read.vhandle.index, key).ok()
    }

    /// Counts the read of `read`'s record as issued.
    pub(crate) fn count_issued(&self, version: &Version, read: &ValueRead<'_>) {
        Accessor::new(
            &version.blob_files,
            self.fill,
            #[cfg(feature = "metrics")]
            Some(&self.metrics),
        )
        .count_request(read.len);
    }

    /// The object `indirection` names under `key`, read from `version`'s blob
    /// files.
    ///
    /// # Errors
    ///
    /// Returns an error if the object cannot be read, or `version` holds no
    /// blob file of that id: a reference that names nothing is damage, never
    /// an empty value.
    pub(crate) fn object(
        &self,
        version: &Version,
        key: &[u8],
        indirection: &BlobIndirection,
    ) -> crate::Result<UserValue> {
        self.object_read(version, key, indirection, self.lookup())
    }

    /// [`Self::object`], read as `read` says: a lookup's descriptor, or a
    /// scan's, which the kernel reads ahead of.
    fn object_read(
        &self,
        version: &Version,
        key: &[u8],
        indirection: &BlobIndirection,
        read: crate::vlog::ValueRead,
    ) -> crate::Result<UserValue> {
        Accessor::new(
            &version.blob_files,
            self.fill,
            #[cfg(feature = "metrics")]
            Some(&self.metrics),
        )
        .reading(read)
        .get_stored(
            self.tree_id,
            key,
            &indirection.vhandle,
            indirection.stored,
            &self.cache,
        )?
        .ok_or_else(missing_field_row_blob)
    }

    /// [`Self::object`] for a scan, taken from `local` when [`Self::prefetch`]
    /// read it ahead there, and read through a scan's descriptor otherwise.
    #[cfg(feature = "columnar")]
    pub(crate) fn object_prefetched(
        &self,
        version: &Version,
        key: &[u8],
        indirection: &BlobIndirection,
        local: &crate::vlog::Prefetched,
    ) -> crate::Result<UserValue> {
        match local.get(key, &indirection.vhandle) {
            Some(object) => Ok(object),
            None => self.object_read(version, key, indirection, crate::vlog::ValueRead::Scan),
        }
    }

    /// Reads the objects `items` name (each its key, handle and a slot the
    /// read fills) in as few requests as their places in the blob files
    /// allow, for [`Self::object_prefetched`] to find them: into the cache
    /// when the read caches what it reads, else into `local`. A run of objects
    /// close together in one file is one read, through a scan's descriptor.
    /// Best effort: an object it does not read is read on its own when asked
    /// for.
    #[cfg(feature = "columnar")]
    pub(crate) fn prefetch(
        &self,
        version: &Version,
        items: &mut Vec<(&[u8], crate::vlog::ValueHandle, handle::Stored)>,
        local: &mut crate::vlog::Prefetched,
    ) {
        let into = if self.fill.fills() {
            crate::vlog::PrefetchInto::Cache
        } else {
            crate::vlog::PrefetchInto::Local(local)
        };
        Accessor::new(
            &version.blob_files,
            self.fill,
            #[cfg(feature = "metrics")]
            Some(&self.metrics),
        )
        .reading(crate::vlog::ValueRead::Scan)
        .prefetch(
            self.tree_id,
            items,
            &self.cache,
            PREFETCH_MAX_GAP,
            PREFETCH_MAX_READ,
            into,
        );
    }
}

/// A key-value-separated log-structured merge tree
///
/// This tree is a composite structure, consisting of an
/// index tree (LSM-tree) and a log-structured value log
/// to reduce write amplification.
///
/// Closed like a [`Tree`](crate::Tree): once the [`TreeClose`](crate::TreeClose)
/// of [`close`](Self::close) fires, the tree writes nothing into its directory,
/// its blob folder included.
#[derive(Clone)]
pub struct BlobTree {
    /// Index tree that holds value handles or small inline values
    #[doc(hidden)]
    pub index: crate::Tree,

    pub(crate) blobs_folder: Arc<PathBuf>,
}

impl BlobTree {
    /// A handle that does not keep the tree open; see [`WeakTree`](crate::WeakTree).
    #[must_use]
    pub fn downgrade(&self) -> crate::WeakTree {
        crate::WeakTree::of(&self.index, Some(Arc::clone(&self.blobs_folder)))
    }

    /// Gives up this handle and returns the signal of the tree being closed;
    /// see [`Tree::close`](crate::Tree::close). A blob file an iterator or a
    /// snapshot still holds keeps the tree open, as a table does.
    pub fn close(self) -> crate::TreeClose {
        crate::close::close(self.index)
    }

    /// Physical footprint of the stale blob files a full compaction would
    /// relocate: the linked, stale, non-dead subset across every live table (the
    /// SAME set the merge gate budgets via `pick_blob_files_to_rewrite`), summed
    /// by on-disk size. Zero when KV separation is unconfigured.
    fn full_compaction_blob_need(&self, version: &crate::version::Version) -> crate::Result<u64> {
        let Some(blob_opts) = &self.index.config.kv_separation_opts else {
            return Ok(0);
        };
        let all_tables: crate::HashSet<TableId> = version.iter_tables().map(Table::id).collect();
        crate::compaction::worker::pick_blob_files_to_rewrite(&all_tables, version, blob_opts)?
            .iter()
            .try_fold(0u64, |acc, bf| bf.physical_size().map(|size| acc + size))
    }

    /// Opens the tree, coming by the directory lock as `lock` says; see
    /// [`Tree::open`](crate::Tree::open), and when this open made it, what
    /// takes it back.
    pub(crate) fn open(
        config: Config,
        #[cfg(feature = "std")] lock: crate::config::DirectoryLock,
        names: crate::tree::NewFolderNames,
    ) -> crate::Result<(Self, Option<crate::tree::Creation>)> {
        use crate::file::BLOBS_FOLDER;

        let (index, creation) = crate::Tree::open(
            config,
            #[cfg(feature = "std")]
            lock,
            names,
        )?;

        // The folder's name is an entry of the tree folder, and a blob file in
        // it must not be named by the manifest before that entry is durable.
        // A new tree made the folder before its first snapshot, whose
        // directory sync covered the name, and an opened one syncs the tree
        // folder at its first edit append (the log found at open is not
        // trusted to have a durable name), which is the only way a blob file
        // comes to be named. A name found here may not be durable yet (a
        // process that died before its sync leaves one the page cache still
        // shows), and that first append covers it. A folder this open makes,
        // though, may come after the first append: the open itself installs
        // an edit when it registers a dictionary. Its name is synced here.
        let blobs_folder = index.config.path.join(BLOBS_FOLDER);
        let folder = (|| -> crate::Result<()> {
            let made = !(*index.config.fs).exists(&blobs_folder)?;
            (*index.config.fs).create_dir_all(&blobs_folder)?;
            if made {
                crate::file::fsync_directory(
                    &index.config.path,
                    &*index.config.fs,
                    index.config.sync_mode,
                )?;
            }
            Ok(())
        })();
        // A tree this open made, whose open then fails, is taken back: the
        // caller is told it was not opened, and a retry makes it anew.
        if let Err(e) = folder {
            if let Some(creation) = creation {
                creation.take_back(index);
            }
            return Err(e);
        }

        let blob_file_id_to_continue_with = index
            .current_version()
            .blob_files
            .list_ids()
            .max()
            .map_or_default(|x| x + 1);

        index
            .0
            .blob_file_id_counter
            .set(blob_file_id_to_continue_with);

        Ok((
            Self {
                index,
                blobs_folder: Arc::new(blobs_folder),
            },
            creation,
        ))
    }

    /// Resolves a single key against a pre-acquired [`SuperVersion`](crate::version::SuperVersion),
    /// reading its value through `source`, taken as the read began, so every
    /// key of one read caches as the tree said then.
    fn resolve_key(
        &self,
        super_version: &crate::version::SuperVersion,
        source: &BlobSource,
        key: &[u8],
        seqno: SeqNo,
    ) -> crate::Result<Option<UserValue>> {
        let Some(item) = crate::Tree::get_internal_entry_from_version(
            super_version,
            key,
            seqno,
            self.index.config.comparator.as_ref(),
        )?
        else {
            return Ok(None);
        };
        // The newest version is an operand: the key's value is its operands
        // merged onto its base, as a batch of keys resolves it. Without a
        // merge operator the operand is the value.
        if item.key.value_type.is_merge_operand()
            && let Some(merge_operator) = &self.index.config.merge_operator
        {
            return crate::Tree::resolve_point_merge(
                super_version,
                key,
                seqno,
                merge_operator,
                Some(source),
            );
        }

        source.value(&super_version.version, item).map(Some)
    }

    /// Reads bytes `range` of `key`'s value as of `seqno`, without reading
    /// the rest of it: of a large value kept in the value log, only the
    /// chunks the range covers are read and decompressed. `None` when the key
    /// has no value.
    ///
    /// Ranges of one value read in order are read ahead of: the filesystem is
    /// asked to bring in the chunks that follow, up to 1 MiB of them or one
    /// chunk where that is more, and the call does not wait for them. A range
    /// that does not go on from the one before it asks for nothing beyond its
    /// own chunks.
    ///
    /// The bytes returned may be a view of the chunk they lie in, or of the
    /// whole value where the cache holds it whole, and keep that in memory
    /// while they are held, evicted from the cache or not. A caller that holds
    /// many small ranges for long copies them out.
    ///
    /// What a reader of part of an object wants (a file system reading one
    /// extent of a file, a client resuming a download): a whole-value read of
    /// a value split into chunks reads every chunk.
    ///
    /// # Errors
    ///
    /// [`crate::Error::ValueRange`] when `range` is not within the value, and
    /// what [`get`](crate::AbstractTree::get) returns.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    /// # let folder = lsm_tree::get_tmp_folder();
    /// # let tree = Config::new(folder.path(), SequenceNumberCounter::default(), SequenceNumberCounter::default())
    /// #     .with_kv_separation(Some(KvSeparationOptions::default()))
    /// #     .open()?;
    /// # let lsm_tree::AnyTree::Blob(tree) = tree else { unreachable!() };
    /// tree.insert("file", vec![7_u8; 1 << 20], 0);
    /// tree.flush_active_memtable(0)?;
    /// let part = tree.get_range("file", 4096..8192, 1)?.expect("the key has a value");
    /// assert_eq!(&*part, &[7_u8; 4096][..]);
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    pub fn get_range<K: AsRef<[u8]>>(
        &self,
        key: K,
        range: core::ops::Range<u64>,
        seqno: SeqNo,
    ) -> crate::Result<Option<UserValue>> {
        let key = key.as_ref();
        let super_version = self.index.snapshot_for_read(seqno)?;
        super_version.version.read_mix().note_points(1);
        let source = self.blob_source();
        let Some(item) = crate::Tree::get_internal_entry_from_version(
            &super_version,
            key,
            seqno,
            self.index.config.comparator.as_ref(),
        )?
        else {
            return Ok(None);
        };
        // A merged value exists only whole, as its operands fold onto the base:
        // merged from the lookup above, not a second one.
        if item.key.value_type.is_merge_operand()
            && let Some(merge_operator) = &self.index.config.merge_operator
        {
            return crate::Tree::resolve_point_merge(
                &super_version,
                key,
                seqno,
                merge_operator,
                Some(&source),
            )?
            .map(|value| crate::vlog::accessor::slice_range(&value, &range))
            .transpose();
        }
        source
            .value_range(&super_version.version, item, range)
            .map(Some)
    }

    /// Iterate change events with `seqno >= target_seqno`, resolving
    /// KV-separated values.
    ///
    /// Same change-data-capture contract as [`Tree::scan_since_seqno`](crate::Tree::scan_since_seqno),
    /// but a blob-indirected value is resolved from its blob file into a
    /// [`ScanSinceEvent::Insert`] carrying the real value, so a downstream
    /// consumer can replicate without access to the source's blob files.
    /// Block-skip, seqno ordering, and tombstone handling are identical to the
    /// standard-tree path (the same shared aggregation backs both).
    ///
    /// # Panics
    ///
    /// Panics if the internal version-history lock is poisoned.
    ///
    /// # Errors
    ///
    /// Returns `Err` if reading the index, a data block, or a referenced blob
    /// fails, and [`Error::Damaged`](crate::Error::Damaged) when a compaction
    /// recorded as lost what may have been written since `target_seqno`.
    pub fn scan_since_seqno(
        &self,
        target_seqno: SeqNo,
    ) -> crate::Result<impl Iterator<Item = ScanSinceEvent> + use<>> {
        let fill = self.blob_cache_fill();
        // Change events come in sequence order, not in the order their
        // values lie in the blob files: each is a lookup.
        let read = self.value_lookup();
        self.index
            .scan_since_seqno_with(target_seqno, true, |version, entry| {
                change_event(
                    self.id(),
                    &self.index.config.cache,
                    fill,
                    read,
                    version,
                    #[cfg(feature = "metrics")]
                    self.metrics(),
                    entry,
                )
            })
    }

    /// Starts a multi-get of `keys` at `seqno` that its caller drives, as
    /// [`Tree::start_multi_get`](crate::Tree::start_multi_get) does; a value
    /// kept in the value log is read by a job the read hands out.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::SnapshotBelowRetention`] when `seqno` is below
    /// what the tree retains.
    pub fn start_multi_get<K: Into<UserKey>>(
        &self,
        keys: impl IntoIterator<Item = K>,
        seqno: SeqNo,
    ) -> crate::Result<crate::resumable::Step> {
        let snapshot = self.index.snapshot_for_read(seqno)?;
        let seqno = crate::Tree::read_ceiling(&snapshot, seqno);
        let keys: Vec<UserKey> = keys.into_iter().map(Into::into).collect();
        // Each key a point lookup, counted once as the read starts, not on
        // every resume.
        snapshot
            .version
            .read_mix()
            .note_points(u64::try_from(keys.len()).unwrap_or(u64::MAX));
        // One source for the whole read: every key caches as the tree said
        // when the read began.
        let source = self.blob_source();
        Ok(crate::resumable::ResumableMultiGet::start(
            crate::tree::read_job::ReadCtx {
                super_version: crate::version::SnapshotRef::Owned((*snapshot).clone()),
                keys,
                seqno,
                comparator: Arc::clone(&self.index.config.comparator),
                merge_operator: self.index.config.merge_operator.clone(),
                merge_base: Some(source.clone()),
                values: crate::tree::read_job::Values::Blob(source),
                metadata_budget: self.index.config.multi_get_metadata_budget,
            },
        ))
    }

    /// Whether a read beginning now caches the values it reads from blob
    /// files.
    fn blob_cache_fill(&self) -> crate::config::BlobCacheFill {
        self.index.runtime_config.load().blob_cache_fill
    }

    /// How a lookup beginning now reads a value from a blob file: in parts or
    /// in order when it is large and cold and the device under the tree
    /// rewards it.
    fn value_lookup(&self) -> crate::vlog::ValueRead {
        crate::vlog::ValueRead::Lookup {
            cold: self.index.runtime_config.load().cold_reads(),
        }
    }

    /// Where this tree's values kept in the value log are read from.
    fn blob_source(&self) -> BlobSource {
        BlobSource::new(
            self.id(),
            &self.index.config.cache,
            &self.index.runtime_config.load(),
            #[cfg(feature = "metrics")]
            self.metrics(),
        )
    }

    /// Range-scoped variant of [`Self::scan_since_seqno`], with the same
    /// contract as
    /// [`Tree::scan_since_seqno_in_range`](crate::Tree::scan_since_seqno_in_range):
    /// point events only for keys inside `range`, range deletions when their
    /// span overlaps it, and index SSTs outside the bounds skipped unread.
    ///
    /// # Panics
    ///
    /// Panics if the internal version-history lock is poisoned.
    ///
    /// # Errors
    ///
    /// Same as [`Self::scan_since_seqno`].
    pub fn scan_since_seqno_in_range<K: AsRef<[u8]>, R: core::ops::RangeBounds<K>>(
        &self,
        target_seqno: SeqNo,
        range: R,
    ) -> crate::Result<impl Iterator<Item = ScanSinceEvent> + use<K, R>> {
        let bounds = crate::tree::range_to_user_bounds(&range);
        let fill = self.blob_cache_fill();
        let read = self.value_lookup();
        self.index.scan_since_seqno_scoped(
            target_seqno,
            true,
            |version, entry| {
                change_event(
                    self.id(),
                    &self.index.config.cache,
                    fill,
                    read,
                    version,
                    #[cfg(feature = "metrics")]
                    self.metrics(),
                    entry,
                )
            },
            Some(&bounds),
        )
    }

    /// Does the tree hold a record in `range` with a seqno in `[from, end)`
    /// that `predicate` counts as a change?
    ///
    /// Same contract as [`Tree::has_changed_in_range`](crate::Tree::has_changed_in_range),
    /// the closed window and the retained history included. A KV-separated
    /// value comes as `None`, and no blob file is opened for it unless
    /// `predicate` answers [`ReadValue`](crate::ChangeVerdict::ReadValue):
    /// then it is read and `predicate` asked again with it.
    ///
    /// # Errors
    ///
    /// Same as [`Tree::has_changed_in_range`](crate::Tree::has_changed_in_range).
    pub fn has_changed_in_range<K, R, F>(
        &self,
        range: R,
        from: SeqNo,
        end: SeqNo,
        predicate: F,
    ) -> crate::Result<bool>
    where
        K: AsRef<[u8]>,
        R: core::ops::RangeBounds<K>,
        F: FnMut(&crate::ChangeRecord<'_>) -> crate::Result<crate::ChangeVerdict>,
    {
        let fill = self.blob_cache_fill();
        let read = self.value_lookup();
        self.index
            .has_changed_in_range_with(&range, from, end, predicate, |version, item| {
                resolve_value_handle(
                    self.id(),
                    &self.index.config.cache,
                    fill,
                    read,
                    &[],
                    version,
                    #[cfg(feature = "metrics")]
                    self.metrics(),
                    item,
                )
                .map(|(_key, value)| value)
            })
    }

    /// Writes `key` as a row of `fields` at `seqno`.
    ///
    /// Each [`Field`](field_row::Field) names its column and physical type,
    /// and both are stored with the row, so a stored row always reads with
    /// the layout it was written with. A column id is a field id of the
    /// columnar format (from [`FIRST_FIELD_COLUMN`](field_row::FIRST_FIELD_COLUMN)
    /// up to, not including, [`RESERVED_COLUMNS`](field_row::RESERVED_COLUMNS)),
    /// so a columnar table can store the
    /// field as that column. The row keeps its fields in ascending column
    /// order, whatever order they are given in. Plain reads of the key return
    /// the fields in that order, framed as the columnar format frames a row's value
    /// sub-columns (a variable-width field as a little-endian `u32` length and
    /// its bytes, a fixed-width one as its bytes), with every
    /// [`Cell::Ref`](field_row::Cell::Ref) replaced by its object. A
    /// [`Cell::Value`](field_row::Cell::Value) at or above its column's
    /// threshold
    /// ([`KvSeparationOptions::cell_separation_threshold`](crate::KvSeparationOptions::cell_separation_threshold),
    /// else the tree's separation threshold) is stored in a blob file when the
    /// row is flushed.
    ///
    /// A [`Cell::Ref`](field_row::Cell::Ref) keeps an object the key already
    /// holds without rewriting it, which is how a metadata-only update leaves
    /// a large field in place. Take the references from the key's latest
    /// version and write this row above it.
    ///
    /// Returns the added item's size and the new memtable size, as
    /// [`AbstractTree::insert`] does.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::BlobRef`] if a reference was read from another
    /// key or tree, two fields name one object, or a reference is stale (its
    /// object was moved or let go of since the read: read the key again);
    /// [`crate::Error::CellRow`] if a column is not a field id, two fields
    /// share a column or a fixed-width field is not its type's width; and an
    /// error if the row has
    /// more than `u16::MAX` fields or a cell exceeds `u32::MAX` bytes. Nothing
    /// is written then.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    /// # use lsm_tree::blob_tree::field_row::Field;
    /// # let folder = lsm_tree::get_tmp_folder();
    /// let tree = Config::new(folder.path(), SequenceNumberCounter::default(), SequenceNumberCounter::default())
    ///     .with_kv_separation(Some(KvSeparationOptions::default()))
    ///     .open()?;
    /// # let lsm_tree::AnyTree::Blob(tree) = tree else { unreachable!() };
    /// // Given out of order, stored and read in column order.
    /// tree.insert_cells("doc", &[Field::bytes(4, b"body"), Field::bytes(3, b"draft")], 0)?;
    /// let value = tree.get("doc", 1)?.expect("written");
    /// assert_eq!(&*value, b"\x05\0\0\0draft\x04\0\0\0body");
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    pub fn insert_cells<K: Into<UserKey>>(
        &self,
        key: K,
        fields: &[field_row::Field<'_>],
        seqno: SeqNo,
    ) -> crate::Result<(u64, u64)> {
        let key = key.into();
        let mut row = Vec::with_capacity(fields.len());
        for field in fields {
            let cell = match &field.cell {
                field_row::Cell::Value(bytes) => field_row::RowCell::Value(bytes),
                field_row::Cell::Ref(reference) => {
                    if reference.tree != self.id() {
                        return Err(crate::Error::BlobRef("reference read from another tree"));
                    }
                    if !crate::comparator::same_user_key(reference.key, &key) {
                        return Err(crate::Error::BlobRef("reference read from another key"));
                    }
                    // Written back by a caller, a reference never owns its
                    // object: the version that wrote the object, or the one a
                    // compaction moved ownership to, still does.
                    field_row::RowCell::Ref {
                        indirection: reference.indirection,
                        owner: false,
                    }
                }
            };
            row.push(field_row::RowField {
                column: field.column,
                tag: field.tag,
                cell,
            });
        }
        field_row::order_fields(&mut row)?;
        let refs = fields.iter().filter_map(|field| match &field.cell {
            field_row::Cell::Ref(reference) => Some(reference),
            field_row::Cell::Value(_) => None,
        });
        for (i, a) in refs.clone().enumerate() {
            if refs.clone().skip(i + 1).any(|b| a == b) {
                return Err(crate::Error::BlobRef("one object in two fields"));
            }
        }
        let value = field_row::encode_row(&row)?;
        let sourced: Vec<(BlobIndirection, u64)> = refs
            .map(|reference| (reference.indirection, reference.source))
            .collect();
        // The caller's bytes, as an ingested row counts them: the key and the
        // value fields, not the row's encoding; a reference brings none.
        #[cfg(feature = "metrics")]
        let payload = key.len()
            + fields
                .iter()
                .map(|field| match &field.cell {
                    field_row::Cell::Value(bytes) => bytes.len(),
                    field_row::Cell::Ref(_) => 0,
                })
                .sum::<usize>();
        let written = self.index.append_cell_row(
            InternalValue::from_components(key, value, seqno, crate::ValueType::CellRow),
            &sourced,
        )?;
        // Charged once the row is in: a row refused for a stale reference is
        // written again, and counted, by the retry.
        #[cfg(feature = "metrics")]
        self.index.0.metrics.accepted_value(payload);
        Ok(written)
    }

    /// The fields of `key` as of `seqno`, references included as references:
    /// the read a metadata-only update starts from. No blob object is read,
    /// except one a cell merge operator asks for (below).
    ///
    /// Returns `None` when the key is absent at `seqno`. References to write
    /// back must come from the key's latest version; a reference read at an
    /// older `seqno` may name an object a newer version already let go of.
    ///
    /// Merge operands over the row are merged field by field when the tree's
    /// operator [`merges_cells`](crate::MergeOperator::merges_cells): the
    /// merged row holds the references of the columns the merge kept. Keeping a column
    /// reads nothing; an operator that reads a cell through
    /// [`BaseCells::cell`](field_row::BaseCells::cell) reads that object, and
    /// a failure to read it fails this read.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::SnapshotBelowRetention`] when `seqno` is below
    /// what the tree retains, and [`crate::Error::BlobRef`] when the key's
    /// version at `seqno` was not written as cells, nor merged into a row
    /// written as cells; and what the merge returns.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    /// # use lsm_tree::blob_tree::field_row::{Cell, Field};
    /// # let folder = lsm_tree::get_tmp_folder();
    /// # let tree = Config::new(folder.path(), SequenceNumberCounter::default(), SequenceNumberCounter::default())
    /// #     .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(16)))
    /// #     .open()?;
    /// # let lsm_tree::AnyTree::Blob(tree) = tree else { unreachable!() };
    /// let body = vec![b'x'; 1_000];
    /// tree.insert_cells("doc", &[Field::bytes(3, b"draft"), Field::bytes(4, &body)], 0)?;
    /// tree.flush_active_memtable(0)?;
    ///
    /// // Change the status, keep the body where it is.
    /// let row = tree.get_cells("doc", 1)?.expect("written");
    /// let mut fields = row.fields()?;
    /// assert!(matches!(fields[1].cell, Cell::Ref(_)));
    /// fields[0].cell = Cell::Value(b"final");
    /// tree.insert_cells("doc", &fields, 1)?;
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    pub fn get_cells<K: AsRef<[u8]>>(
        &self,
        key: K,
        seqno: SeqNo,
    ) -> crate::Result<Option<field_row::RowCells>> {
        let read = self.cell_read(seqno)?;
        read.version.version.read_mix().note_points(1);
        let Some(item) = crate::Tree::get_internal_entry_from_version(
            &read.version,
            key.as_ref(),
            seqno,
            self.index.config.comparator.as_ref(),
        )?
        else {
            return Ok(None);
        };
        // Operands over the row merge field by field into a row that keeps
        // the base's references, from the same read's version. The merge
        // walks the key's sources again, as a plain read's merge does after
        // its lookup found an operand; the lookup's blocks are cached by then.
        // Walking every key that way instead costs a row without operands five
        // times its lookup and saves a tenth on a row with them. A base
        // stored whole is refused unread.
        let item = if item.key.value_type.is_merge_operand()
            && self.index.config.merges_cells()
            && let Some(merge_operator) = &self.index.config.merge_operator
        {
            let Some(merged) = crate::range::resolve_point_merge_cells(
                &read.version,
                key.as_ref(),
                seqno,
                merge_operator,
                &read.source,
            )?
            else {
                return Ok(None);
            };
            merged
        } else {
            item
        };
        if !item.key.value_type.is_cell_row() {
            return Err(if item.key.value_type.is_damaged() {
                item.key.damaged()
            } else {
                crate::Error::BlobRef("the key's version is not a cell row")
            });
        }
        Ok(Some(field_row::RowCells {
            key: item.key.user_key,
            row: item.value,
            read: Arc::new(read),
        }))
    }

    /// The rows written as cells in `range` as of `seqno`, in key order, each
    /// with its references as references, as [`Self::get_cells`] reads one.
    ///
    /// A key whose version at `seqno` is stored whole rather than as cells is
    /// passed over: read it with a plain range read. Every row comes from one
    /// read, which keeps its objects readable and its references writable as
    /// [`RowCells`](field_row::RowCells) describes, for as long as any of its
    /// rows is held.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::SnapshotBelowRetention`] when `seqno` is below
    /// what the tree retains; the iterator yields an error for a row it
    /// cannot read.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::{AbstractTree, Config, KvSeparationOptions, SeqNo, SequenceNumberCounter};
    /// # use lsm_tree::blob_tree::field_row::{Cell, Field};
    /// # let folder = lsm_tree::get_tmp_folder();
    /// # let tree = Config::new(folder.path(), SequenceNumberCounter::default(), SequenceNumberCounter::default())
    /// #     .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(16)))
    /// #     .open()?;
    /// # let lsm_tree::AnyTree::Blob(tree) = tree else { unreachable!() };
    /// let body = vec![b'x'; 1_000];
    /// for key in ["a", "b"] {
    ///     tree.insert_cells(key, &[Field::bytes(3, b"draft"), Field::bytes(4, &body)], 0)?;
    /// }
    /// tree.insert("plain", "value", 0);
    /// tree.flush_active_memtable(0)?;
    ///
    /// // Publish every draft, keeping each body where it is.
    /// let rows: Vec<_> = tree.range_cells::<&str, _>(.., 1)?.collect::<lsm_tree::Result<_>>()?;
    /// assert_eq!(rows.len(), 2);
    /// for row in &rows {
    ///     let mut fields = row.fields()?;
    ///     fields[0].cell = Cell::Value(b"final");
    ///     tree.insert_cells(row.key().clone(), &fields, 1)?;
    /// }
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    pub fn range_cells<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        range: R,
        seqno: SeqNo,
    ) -> crate::Result<
        Box<dyn DoubleEndedIterator<Item = crate::Result<field_row::RowCells>> + Send + 'static>,
    > {
        let read = Arc::new(self.cell_read(seqno)?);
        let rows = crate::Tree::create_internal_range_with_prefix_hash(
            read.version.clone(),
            &range,
            seqno,
            None,
            self.index.config.merge_operator.clone(),
            self.index.config.comparator.clone(),
            None,
            Some(self.blob_source()),
        );
        Ok(Box::new(rows.filter_map(move |item| match item {
            Ok(item) if item.key.value_type.is_cell_row() => Some(Ok(field_row::RowCells {
                key: item.key.user_key,
                row: item.value,
                read: Arc::clone(&read),
            })),
            // Whether it was written as cells is lost with the value.
            Ok(item) if item.key.value_type.is_damaged() => Some(Err(item.key.damaged())),
            Ok(_) => None,
            Err(e) => Some(Err(e)),
        })))
    }

    /// A reference-aware read as of `seqno`: the latest version and the
    /// read's registration, taken together under the history's read lock. An
    /// install records its releases under the write lock, so none newer than
    /// this version can go unrecorded.
    fn cell_read(&self, seqno: SeqNo) -> crate::Result<field_row::CellRead> {
        let history = self.index.version_history.read();
        let version = history.latest_version_ref().clone();
        version.check_serves(seqno)?;
        let token = history.released().register(version.version.id());
        drop(history);
        Ok(field_row::CellRead {
            tree: self.id(),
            version,
            source: self.blob_source(),
            token,
        })
    }

    /// Runs a projected columnar scan across the tree, as
    /// [`Tree::columnar_scan`](crate::Tree::columnar_scan) does, reading each
    /// row's declared fields as late as it can.
    ///
    /// The rows are decided first on their keys, seqnos and value types; only
    /// the rows the scan returns have their fields read. A field of a row
    /// written as cells is read out of the row (or, in a columnar table, out
    /// of the field's own column), and its object is read from its blob file
    /// only when the field is projected: a projection of compact fields reads
    /// no blob at all. A row stored whole has its fields read through the
    /// projection's [`ValueProjector`](crate::ValueProjector), its value read
    /// from the value log first when it is kept there. When the predicate
    /// runs on a projected field, that field is read first and the objects of
    /// the other fields are read only for the rows it keeps.
    ///
    /// A field is projected as a declared field, with its type and what its
    /// absence means; the intrinsic key, seqno and value-type columns may be
    /// projected by id. A field holds its value, not how the tree stores it,
    /// so a row's value type reads as a value.
    ///
    /// # Errors
    ///
    /// Returns [`crate::Error::Projection`] when a value column is projected
    /// by id alone or the predicate runs on one no field declares, and
    /// otherwise as [`Tree::columnar_scan`](crate::Tree::columnar_scan), and,
    /// lazily, when a field is stored under another type than declared or an
    /// object cannot be read.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::{AbstractTree, Config, KvSeparationOptions, SeqNo, SequenceNumberCounter};
    /// use lsm_tree::blob_tree::field_row::{Field, TypeTag};
    /// use lsm_tree::{Absent, ProjectedField, Projection};
    /// # let folder = lsm_tree::get_tmp_folder();
    /// # let tree = Config::new(folder.path(), SequenceNumberCounter::default(), SequenceNumberCounter::default())
    /// #     .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(16)))
    /// #     .open()?;
    /// # let lsm_tree::AnyTree::Blob(tree) = tree else { unreachable!() };
    /// let body = vec![b'x'; 1_000];
    /// tree.insert_cells("doc", &[Field::bytes(3, b"draft"), Field::bytes(4, &body)], 0)?;
    /// tree.flush_active_memtable(0)?;
    ///
    /// // The status alone: the body stays in its blob file, unread.
    /// let status = Projection::new().field(ProjectedField::new(3, TypeTag::Bytes, Absent::Null)?);
    /// let mut batches = tree.columnar_scan(status, None, SeqNo::MAX, ..)?;
    /// let batch = batches.next().expect("one batch")?;
    /// assert_eq!(batch.row_count, 1);
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    #[cfg(feature = "columnar")]
    pub fn columnar_scan<R: core::ops::RangeBounds<UserKey>>(
        &self,
        projection: impl Into<crate::Projection>,
        predicate: Option<&crate::table::columnar_predicate::ColumnRangePredicate>,
        seqno: SeqNo,
        range: R,
    ) -> crate::Result<crate::tree::columnar_scan::ColumnarScan> {
        self.index
            .columnar_scan(projection, predicate, seqno, range)
    }

    /// Updates the live [`RuntimeConfig`](crate::runtime_config::RuntimeConfig),
    /// as [`Tree::update_runtime_config`](crate::Tree::update_runtime_config)
    /// does for the index tree.
    ///
    /// The blob files share the snapshot: a change of
    /// [`blob_compression`](crate::runtime_config::RuntimeConfig::blob_compression)
    /// applies to the next blob file written, and every earlier one keeps the
    /// codec it recorded.
    ///
    /// # Errors
    ///
    /// Same as [`Tree::update_runtime_config`](crate::Tree::update_runtime_config),
    /// including a blob compression that names a dictionary the tree does not
    /// hold.
    pub fn update_runtime_config<F>(&self, mutator: F) -> crate::Result<()>
    where
        F: FnOnce(&mut crate::runtime_config::RuntimeConfig),
    {
        self.index.update_runtime_config(mutator)
    }

    /// Snapshot of the current runtime config, shared by the index and the
    /// blob files.
    #[must_use]
    pub fn runtime_config(&self) -> Arc<crate::runtime_config::RuntimeConfig> {
        self.index.runtime_config()
    }

    /// Stores `dict` in the tree, as
    /// [`Tree::register_zstd_dictionary`](crate::Tree::register_zstd_dictionary)
    /// does. The step before a blob compression that names it: an update
    /// naming a dictionary the tree does not hold is refused.
    ///
    /// # Errors
    ///
    /// Same as [`Tree::register_zstd_dictionary`](crate::Tree::register_zstd_dictionary).
    #[cfg(zstd_any)]
    pub fn register_zstd_dictionary(
        &self,
        dict: Arc<crate::compression::ZstdDictionary>,
    ) -> crate::Result<()> {
        self.index.register_zstd_dictionary(dict)
    }
}

impl crate::abstract_tree::sealed::Sealed for BlobTree {}

/// Wasted bytes between two blob records worth reading through to merge their
/// reads. One record's header plus a short key is under a hundred bytes, so a
/// gap this size means the records are effectively adjacent: the skipped bytes
/// cost less than the second read's setup would.
const PREFETCH_MAX_GAP: u64 = 4 * 1_024;

/// Cap on a single coalesced prefetch read. Bounds the transient buffer a scan
/// holds regardless of how large the configured window is or how big the values
/// in it turn out to be.
const PREFETCH_MAX_READ: usize = 4 * 1_024 * 1_024;

impl BlobTree {
    /// Read-ahead state for one scan, seeded from the tree's configuration,
    /// caching under `fill` as the scan's source does.
    fn scan_prefetch_state(&self, fill: crate::config::BlobCacheFill) -> Arc<ScanPrefetch> {
        let window = self
            .index
            .config
            .kv_separation_opts
            .as_ref()
            .map_or(0, |o| o.scan_prefetch as usize);

        Arc::new(ScanPrefetch {
            resolving: core::sync::atomic::AtomicBool::new(false),
            fill,
            window,
            max_gap: PREFETCH_MAX_GAP,
            max_read: PREFETCH_MAX_READ,
        })
    }
}

/// The values `kv` reads from blob files that a scan read ahead into `local`,
/// for `kv`'s guard: its own value, or its cells' objects. Each is a view into
/// its frame's payload, which is how the scan sees what kept guards still hold.
fn take_prefetched(local: &crate::vlog::Prefetched, kv: &InternalValue) -> AheadValues {
    let key = &kv.key.user_key;
    if kv.key.value_type.is_cell_row() {
        let Ok(refs) = field_row::row_refs(&kv.value) else {
            return AheadValues::None;
        };
        let values: Vec<_> = refs
            .into_iter()
            .filter_map(|(vptr, _)| {
                local
                    .get(key, &vptr.vhandle)
                    .map(|value| (vptr.vhandle, value))
            })
            .collect();
        return AheadValues::Many(values);
    }
    if !kv.key.value_type.is_indirection() {
        return AheadValues::None;
    }
    // Off the bytes on the scan's two decodes, here and at the window's fill:
    // measured faster there than the cursor, which a point read keeps, where
    // it measured faster.
    let Ok(vptr) = BlobIndirection::decode_slice(&kv.value) else {
        return AheadValues::None;
    };
    match local.get(key, &vptr.vhandle) {
        Some(value) => AheadValues::One([(vptr.vhandle, value)]),
        None => AheadValues::None,
    }
}

/// Maps a raw merge-pipeline item into a KV-separated iterator guard that
/// resolves the blob handle lazily against `version`.
fn blob_guard(
    tree: &crate::BlobTree,
    version: &Version,
    fill: crate::config::BlobCacheFill,
    item: crate::Result<InternalValue>,
) -> IterGuardImpl {
    IterGuardImpl::Blob(Guard {
        source: guard_source(tree, version, &item, &AheadValues::None),
        fill,
        prefetched: AheadValues::None,
        kv: item,
        prefetch: None,
        scan: false,
    })
}

/// Whether a scan's caller is actually resolving separated values, shared
/// between the scan iterator and the guards it has handed out.
///
/// A guard resolves its value only if the caller asks: `key()` never touches
/// the blob file, and `into_inner_if` can reject an item on its key first.
/// Reading ahead unconditionally would therefore charge a key-only scan for
/// values nobody wants. So the guards report the first resolution, and only
/// then does the iterator start reading ahead: a scan that never asks for a
/// value never pays, and one that asks for every value pays a solo read just
/// for the first.
pub(crate) struct ScanPrefetch {
    resolving: core::sync::atomic::AtomicBool,
    /// Whether the scan caches the values it reads, as the tree said when the
    /// scan began; when it does not, it keeps what it reads ahead itself.
    fill: crate::config::BlobCacheFill,
    /// How many upcoming items to gather per read-ahead.
    window: usize,
    /// Wasted bytes between two records worth swallowing to merge their reads.
    max_gap: u64,
    /// Cap on one coalesced read.
    max_read: usize,
}

impl ScanPrefetch {
    /// Records that the caller resolved a value, arming the read-ahead.
    pub(crate) fn note_resolved(&self) {
        self.resolving
            .store(true, core::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the next item should come from a read-ahead window. A zero
    /// window is checked here so a disabled knob costs one load per item
    /// instead of an empty refill.
    fn armed(&self) -> bool {
        self.window > 0 && self.resolving.load(core::sync::atomic::Ordering::Relaxed)
    }
}

/// A KV-separated scan that reads its upcoming values ahead in coalesced runs.
///
/// Sits between the merge pipeline and the guards: it buffers a window of
/// upcoming items, warms their blobs through
/// [`Accessor::prefetch`](crate::vlog::Accessor::prefetch), and hands them out
/// one at a time. Guards resolve exactly as they always did, and hit the cache
/// instead of the disk.
struct PrefetchScan<I> {
    inner: I,
    /// Items pulled from the FRONT of `inner` and not yet handed out.
    buf: alloc::collections::VecDeque<crate::Result<InternalValue>>,
    /// Set once `inner` has yielded its last item from the back, which is when
    /// reverse iteration has to start draining `buf` instead.
    inner_back_done: bool,
    /// Latched copy of [`ScanPrefetch::armed`]. The shared flag only ever goes
    /// false to true, so once this iterator has seen it there is no reason to
    /// keep loading the atomic for every item it yields.
    armed: bool,
    state: Arc<ScanPrefetch>,
    tree: crate::BlobTree,
    version: Version,
    /// The values of the window read ahead when the scan does not cache
    /// them, until the guards of their items take them.
    local: crate::vlog::Prefetched,
}

impl<I: Iterator<Item = crate::Result<InternalValue>>> PrefetchScan<I> {
    /// Pulls the next window into `buf` and warms the values it points at.
    fn fill(&mut self) {
        // Sized here rather than at construction: a scan that never resolves a
        // value never refills, and should not pay for a window it will not use.
        // After the first refill the capacity persists, so this is a no-op.
        self.buf.reserve(self.state.window);
        for _ in 0..self.state.window {
            match self.inner.next() {
                Some(item) => self.buf.push_back(item),
                None => break,
            }
        }

        // Decode the handles of the items that actually carry one. A window is
        // usually all-indirection or all-inline (separation is by value size),
        // so this is either the whole window or nothing. Sized up front: the
        // window is the only allocation a refill makes, and `prefetch` filters
        // and sorts it in place rather than building its own copy.
        //
        // The indirection is decoded from a BORROWED view of the value. Cloning
        // it would bump a refcount per item on the scan's hottest loop, for a
        // cursor that is dropped three lines later.
        let mut handles: Vec<(&[u8], crate::vlog::ValueHandle, handle::Stored)> =
            Vec::with_capacity(self.buf.len());
        for item in &self.buf {
            let Ok(kv) = item else { continue };
            if kv.key.value_type.is_cell_row() {
                // A cell row's references are read when the row resolves, as
                // an indirection is; warming them is the same read-ahead.
                if let Ok(refs) = field_row::row_refs(&kv.value) {
                    for (vptr, _) in refs {
                        handles.push((&kv.key.user_key, vptr.vhandle, vptr.stored));
                    }
                }
                continue;
            }
            if !kv.key.value_type.is_indirection() {
                continue;
            }
            let Ok(vptr) = BlobIndirection::decode_slice(&kv.value) else {
                continue;
            };
            handles.push((&kv.key.user_key, vptr.vhandle, vptr.stored));
        }

        // Of what the window before read ahead, only a block this one shares
        // is of use to it: kept, it is not read again.
        self.local.retain_for(&handles);
        if handles.len() < 2 {
            return;
        }

        let accessor = Accessor::new(
            &self.version.blob_files,
            self.state.fill,
            #[cfg(feature = "metrics")]
            Some(self.tree.metrics()),
        )
        .scanning(true);

        // Into the cache when the scan caches what it reads, else into its own
        // store, where the guards of the window's items take their values.
        // While the guards handed out still hold a read's worth unresolved (a
        // caller keeping them, say), the scan reads nothing more ahead: its
        // memory stays bounded by two reads, not by the scan, and the guards
        // that follow read their values when resolved.
        let into = if self.state.fill.fills() {
            crate::vlog::PrefetchInto::Cache
        } else if self.local.held_bytes() >= self.state.max_read {
            return;
        } else {
            crate::vlog::PrefetchInto::Local(&mut self.local)
        };
        accessor.prefetch(
            self.tree.id(),
            &mut handles,
            &self.tree.index.config.cache,
            self.state.max_gap,
            self.state.max_read,
            into,
        );
    }

    /// The guard of `item`, handed out from the scan's front when `forward`
    /// is set.
    fn guard(&self, item: crate::Result<InternalValue>, forward: bool) -> IterGuardImpl {
        let prefetched = match &item {
            Ok(kv) if !self.local.is_empty() => take_prefetched(&self.local, kv),
            _ => AheadValues::None,
        };
        IterGuardImpl::Blob(Guard {
            source: guard_source(&self.tree, &self.version, &item, &prefetched),
            fill: self.state.fill,
            prefetched,
            kv: item,
            // Only until the read-ahead is armed, and never with the window
            // disabled. The guards exist to report the FIRST resolution; once
            // that has happened (or can change nothing, because a zero window
            // ignores it), handing every guard a counted reference would be an
            // atomic bump per item of the scan for no effect, plus an atomic
            // store when the guard resolves.
            prefetch: if self.armed || self.state.window == 0 {
                None
            } else {
                Some(self.state.clone())
            },
            // Armed, the scan is reading its values, front to back as they
            // lie in their files: the order the kernel reads ahead of. Its
            // first value, and a walk from the back, are read as lookups.
            scan: forward && self.armed,
        })
    }
}

impl<I: Iterator<Item = crate::Result<InternalValue>>> Iterator for PrefetchScan<I> {
    type Item = IterGuardImpl;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            if !self.armed {
                self.armed = self.state.armed();
            }
            if self.armed {
                self.fill();
            }
        }

        let item = match self.buf.pop_front() {
            Some(item) => item,
            None => self.inner.next()?,
        };
        Some(self.guard(item, true))
    }
}

impl<I: DoubleEndedIterator<Item = crate::Result<InternalValue>>> DoubleEndedIterator
    for PrefetchScan<I>
{
    fn next_back(&mut self) -> Option<Self::Item> {
        // Latch the shared armed state here too: read-ahead stays forward-only
        // (no fill from this end), but once a reverse guard has resolved there
        // is nothing left for later guards to report, and without the latch
        // every one of them would carry a counted reference (an atomic bump on
        // emit, an atomic store on resolve) for no effect.
        if !self.armed {
            self.armed = self.state.armed();
        }
        // `buf` holds the EARLIEST remaining items (they were pulled off the
        // front), so the back of the scan is still inside `inner` until `inner`
        // runs out; only then does the buffer's own back become the last item.
        // Read-ahead stays a forward-only optimization: a reverse scan walks
        // `inner` directly and reads its values one at a time, as before.
        if !self.inner_back_done {
            if let Some(item) = self.inner.next_back() {
                return Some(self.guard(item, false));
            }
            self.inner_back_done = true;
        }

        let item = self.buf.pop_back()?;
        Some(self.guard(item, false))
    }
}

/// Wraps a [`SeekableTreeIter`](crate::range::SeekableTreeIter) over the index
/// tree so a KV-separated tree can expose it as a [`SeekableGuardIter`](crate::iter_guard::SeekableGuardIter).
struct BlobSeekable {
    inner: crate::range::SeekableTreeIter,
    tree: crate::BlobTree,
    version: Version,
    /// Whether its values are cached, as the tree said when it was opened.
    fill: crate::config::BlobCacheFill,
}

impl Iterator for BlobSeekable {
    type Item = IterGuardImpl;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .next()
            .map(|item| blob_guard(&self.tree, &self.version, self.fill, item))
    }
}

impl DoubleEndedIterator for BlobSeekable {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.inner
            .next_back()
            .map(|item| blob_guard(&self.tree, &self.version, self.fill, item))
    }
}

impl crate::iter_guard::SeekableGuardIter for BlobSeekable {
    fn seek_to(&mut self, key: &[u8]) {
        self.inner.seek_to(key);
    }

    fn seek_to_for_prev(&mut self, key: &[u8]) {
        self.inner.seek_to_for_prev(key);
    }

    fn peek_key(&mut self) -> Option<crate::Result<crate::UserKey>> {
        // The key lives in the index tree (blob separation only moves the value),
        // so the inner seekable's peek already yields the right user key.
        self.inner.peek_key()
    }
}

impl AbstractTree for BlobTree {
    #[cfg(feature = "std")]
    fn create_checkpoint(
        &self,
        target_path: &crate::path::Path,
    ) -> crate::Result<crate::CheckpointInfo> {
        crate::checkpoint::run_checkpoint(
            self,
            &crate::checkpoint::CheckpointParams {
                target_root: target_path,
                target_fs: &self.index.config.fs,
                src_root: &self.index.config.path,
                src_fs: &self.index.config.fs,
                deletion_pause: &self.index.deletion_pause,
                visible_seqno: &self.index.config.visible_seqno,
                include_blobs: true,
                runtime_config: self.index.0.runtime_config.load_full(),
                encryption: self.index.0.config.encryption.clone(),
                source: &self.index.0,
            },
        )
    }

    #[cfg(feature = "std")]
    fn pin(&self) -> crate::PinnedVersion {
        crate::PinnedVersion::take(&self.index)
    }

    #[cfg(feature = "std")]
    fn acknowledge_repair_report(&self, id: u128) -> crate::Result<bool> {
        self.index.acknowledge_repair_report(id)
    }

    fn print_trace(&self, key: &[u8]) -> crate::Result<()> {
        self.index.print_trace(key)
    }

    fn table_file_cache_size(&self) -> usize {
        self.index.table_file_cache_size()
    }

    fn get_version_history_lock(&self) -> VersionsWriteGuard<'_> {
        self.index.get_version_history_lock()
    }

    fn persist_flushes(&self) -> crate::Result<()> {
        self.index.persist_flushes()
    }

    fn held_bytes(&self) -> u64 {
        self.index.held_bytes()
    }

    fn next_table_id(&self) -> TableId {
        self.index.next_table_id()
    }

    fn id(&self) -> crate::TreeId {
        self.index.id()
    }

    fn get_internal_entry(&self, key: &[u8], seqno: SeqNo) -> crate::Result<Option<InternalValue>> {
        self.index.get_internal_entry(key, seqno)
    }

    fn current_version(&self) -> Version {
        self.index.current_version()
    }

    #[cfg(feature = "std")]
    fn refresh_table_checksum(
        &self,
        table_id: crate::TableId,
        checksum: crate::checksum::Checksum,
        expected_restriction: Option<&crate::UserKey>,
    ) -> crate::Result<crate::abstract_tree::ChecksumRefreshOutcome> {
        // Tables live in the index tree's version; blob files carry no
        // manifest digest.
        self.index
            .refresh_table_checksum(table_id, checksum, expected_restriction)
    }

    fn sync_mode(&self) -> crate::fs::SyncMode {
        // SSTs live in the index tree; its durability mode governs them.
        self.index.sync_mode()
    }

    fn wait_for_table_file_refills(&self) {
        self.index.wait_for_table_file_refills();
    }

    fn prefix_extractor(&self) -> Option<alloc::sync::Arc<dyn crate::prefix::PrefixExtractor>> {
        // The prefix filter is built over the index tree's SST keys.
        self.index.prefix_extractor()
    }

    fn storage_stats(&self) -> crate::Result<crate::StorageStats> {
        // Forward the index tree's compaction state (the default impl would
        // always report idle), and mark value bytes as NOT user values: large
        // values are KV-separated into blob files, so the SST records only
        // indirection pointers. One version snapshot is reused for both the
        // footprint and the blob-headroom sum below: a second `current_version()`
        // could race a concurrent flush / compaction and mix two snapshots.
        let version = self.current_version();
        // What a full compaction writes to its tables, as the space gate
        // bounds it; its blob relocation is counted below.
        let (sst_need, _) =
            crate::compaction::worker::full_compaction_demand(&self.index, &version)?;
        let mut stats = crate::storage_stats::compute_storage_stats(
            &version,
            self.index.is_compacting(),
            false,
            sst_need,
        )?;
        // Capacity is disk-aware and driven by the index tree's runtime config;
        // its footprint basis (`compute_used_bytes`) already stats blob files, so
        // `used_bytes` here is the blob-inclusive figure capacity is measured
        // against.
        let (capacity, available, compaction_possible) =
            self.index.admission_capacity(stats.used_bytes);
        stats.capacity_bytes = capacity;
        stats.available_bytes = available;
        stats.compaction_possible = compaction_possible;
        // A full compaction of a blob tree also relocates STALE blob files, which
        // the merge gate budgets via `pick_blob_files_to_rewrite` (linked, stale,
        // non-dead). Estimate the same subset across every table — NOT the whole
        // live blob footprint, which would overstate the need (large non-stale
        // blobs are not rewritten) and report tight while the gate would admit
        // the merge. Fold it into the gauge figure.
        let blob_need = self.full_compaction_blob_need(&version)?;
        stats.full_compaction_bytes += blob_need;
        // Surface full-vs-tight compaction availability through the SAME two-layer
        // check the compaction space gate enforces (logical quota + physical free
        // per destination volume), so the status matches what the gate admits.
        if self.index.storage_admission_enabled()
            && capacity.is_some()
            && stats.status == crate::StorageStatus::Healthy
        {
            // SST output lands in the LAST configured level's volume
            // (`level_count - 1`), stale blob relocation in the primary blobs
            // volume. The per-volume gate (not `available >=
            // full_compaction_bytes` against the min-volume free) keeps the
            // status from reporting tight when the SST and blob outputs each fit
            // their own volume — see the gate's two-layer model.
            // `saturating_sub`: `level_count >= 1` always (the clamp only guards a
            // degenerate zero-level config) → the last level index.
            let sst_dest_level = self.index.config.level_count.saturating_sub(1);
            let quota_headroom = self.index.quota_headroom(stats.used_bytes);
            let full_fits = crate::compaction::worker::merge_would_fit(
                &self.index.compaction_capacity,
                self.index.id,
                &self.index.config,
                quota_headroom,
                (sst_need, blob_need),
                sst_dest_level,
            );
            stats.status = if full_fits {
                crate::StorageStatus::FullCompactionAvailable
            } else {
                crate::StorageStatus::TightCompactionAvailable
            };
        }
        // Admission is driven by the index tree's runtime config / footprint;
        // a closed gate is the operator-actionable state (see the standard
        // tree's override for the precedence rationale).
        if self.index.is_read_only() {
            stats.status = crate::StorageStatus::ReadOnlyOutOfSpace;
        }
        Ok(stats)
    }

    fn write_admission(&self) -> crate::Result<()> {
        // Admission state lives on the index tree (which holds the runtime
        // config). The forward is blob-aware: the index tree's version IS this
        // blob tree's version (current_version() delegates here), and the gate's
        // footprint basis (`storage_stats::compute_used_bytes`) stats live
        // tables AND blob files, so blob bytes count toward the budget.
        self.index.write_admission()
    }

    fn write_backpressure(
        &self,
        strategy: &dyn crate::compaction::CompactionStrategy,
    ) -> crate::Backpressure {
        // Same delegation as write_admission: the index tree holds the runtime
        // config and its version is this blob tree's version, so the L0 run
        // count and pending-compaction-bytes signals are computed on the right
        // state.
        self.index.write_backpressure(strategy)
    }

    #[cfg(feature = "metrics")]
    fn cache_stats(&self) -> crate::CacheStats {
        self.index.cache_stats()
    }

    #[cfg(feature = "metrics")]
    fn metrics(&self) -> &Arc<crate::Metrics> {
        self.index.metrics()
    }

    fn prefix<K: AsRef<[u8]>>(
        &self,
        prefix: K,
        seqno: SeqNo,
        index: Option<(Arc<Memtable>, SeqNo)>,
    ) -> Box<dyn DoubleEndedIterator<Item = IterGuardImpl> + Send + 'static> {
        use crate::prefix::compute_prefix_hash;
        use crate::range::prefix_to_range;

        let prefix_bytes = prefix.as_ref();

        let prefix_hash =
            compute_prefix_hash(self.index.config.prefix_extractor.as_ref(), prefix_bytes);

        // Resolved once, and the scan keeps the version alive in the guard it
        // returns: an indirection this iterator yields is resolved against the
        // blob files of the same version that held the pointer, so a blob GC
        // running concurrently cannot reclaim the file the pointer names.
        let super_version = match self.index.get_version_for_snapshot(seqno) {
            Ok(super_version) => super_version,
            Err(e) => return Box::new(core::iter::once(crate::tree::error_guard(e))),
        };
        let tree = self.clone();
        // One source for the scan: its read-ahead and its merges cache as the
        // tree said when it began.
        let source = self.blob_source();
        let state = self.scan_prefetch_state(source.fill);

        let range = prefix_to_range(prefix_bytes);

        Box::new(PrefetchScan {
            inner: crate::Tree::create_internal_range_with_prefix_hash(
                super_version.clone(),
                &range,
                seqno,
                index,
                self.index.config.merge_operator.clone(),
                self.index.config.comparator.clone(),
                prefix_hash,
                Some(source),
            ),
            buf: alloc::collections::VecDeque::new(),
            inner_back_done: false,
            armed: false,
            state,
            version: super_version.version,
            tree,
            local: crate::vlog::Prefetched::default(),
        })
    }

    fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        range: R,
        seqno: SeqNo,
        index: Option<(Arc<Memtable>, SeqNo)>,
    ) -> Box<dyn DoubleEndedIterator<Item = IterGuardImpl> + Send + 'static> {
        // One version for the traversal and for resolving the pointers it
        // yields, as in `prefix` above; the range bounds only narrow which of
        // that version's tables are opened.
        let super_version = match self.index.get_version_for_snapshot(seqno) {
            Ok(super_version) => super_version,
            Err(e) => return Box::new(core::iter::once(crate::tree::error_guard(e))),
        };
        let tree = self.clone();
        // One source for the scan, as in `prefix` above.
        let source = self.blob_source();
        let state = self.scan_prefetch_state(source.fill);

        Box::new(PrefetchScan {
            inner: crate::Tree::create_internal_range_with_prefix_hash(
                super_version.clone(),
                &range,
                seqno,
                index,
                self.index.config.merge_operator.clone(),
                self.index.config.comparator.clone(),
                None,
                Some(source),
            ),
            buf: alloc::collections::VecDeque::new(),
            inner_back_done: false,
            armed: false,
            state,
            version: super_version.version,
            tree,
            local: crate::vlog::Prefetched::default(),
        })
    }

    fn range_seekable<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        range: R,
        seqno: SeqNo,
        index: Option<(Arc<Memtable>, SeqNo)>,
    ) -> Box<dyn crate::iter_guard::SeekableGuardIter + 'static> {
        let (lo, hi) = crate::tree::range_to_user_bounds(&range);
        // One source for the iterator, its merges and its values alike.
        let source = self.blob_source();
        let fill = source.fill;
        let inner =
            match self
                .index
                .create_seekable_range_bounds_with(lo, hi, seqno, index, Some(source))
            {
                Ok(inner) => inner,
                Err(e) => return Box::new(crate::iter_guard::FailedSeekable::new(e)),
            };
        let version = inner.version();
        Box::new(BlobSeekable {
            inner,
            tree: self.clone(),
            version,
            fill,
        })
    }

    fn batch_range_scan<K: AsRef<[u8]>, R: RangeBounds<K> + 'static, I: IntoIterator<Item = R>>(
        &self,
        intervals: I,
        seqno: SeqNo,
        index: Option<(Arc<Memtable>, SeqNo)>,
    ) -> Box<dyn Iterator<Item = IterGuardImpl> + Send + 'static>
    where
        I::IntoIter: Send + 'static,
    {
        // One source for the scan, as in `prefix` above.
        let source = self.blob_source();
        let state = self.scan_prefetch_state(source.fill);
        let inner = match self.index.create_seekable_range_bounds_with(
            core::ops::Bound::Unbounded,
            core::ops::Bound::Unbounded,
            seqno,
            index,
            Some(source),
        ) {
            Ok(inner) => inner,
            Err(e) => return Box::new(core::iter::once(crate::tree::error_guard(e))),
        };
        let version = inner.version();
        let tree = self.clone();
        let intervals = intervals
            .into_iter()
            .map(|r| crate::tree::range_to_user_bounds(&r));
        Box::new(PrefetchScan {
            inner: crate::range::BatchRangeScan::new(inner, intervals),
            buf: alloc::collections::VecDeque::new(),
            inner_back_done: false,
            armed: false,
            state,
            version,
            tree,
            local: crate::vlog::Prefetched::default(),
        })
    }

    fn tombstone_count(&self) -> u64 {
        self.index.tombstone_count()
    }

    fn weak_tombstone_count(&self) -> u64 {
        self.index.weak_tombstone_count()
    }

    fn weak_tombstone_reclaimable_count(&self) -> u64 {
        self.index.weak_tombstone_reclaimable_count()
    }

    fn clear(&self) -> crate::Result<()> {
        // The index's clear drops the blob files with its tables, and keeps
        // the blob dictionary the next blob file is compressed against: the
        // index counts the blob policy among the ones still written against.
        self.index.clear()
    }

    fn major_compact(
        &self,
        target_size: u64,
        gc_watermark: SeqNo,
    ) -> crate::Result<crate::compaction::CompactionResult> {
        self.index.major_compact(target_size, gc_watermark)
    }

    fn clear_active_memtable(&self) {
        self.index.clear_active_memtable();
    }

    fn l0_run_count(&self) -> usize {
        self.index.l0_run_count()
    }

    fn blob_file_count(&self) -> usize {
        self.current_version().blob_file_count()
    }

    // NOTE: We skip reading from the value log
    // because the vHandles already store the value size
    fn size_of<K: AsRef<[u8]>>(&self, key: K, seqno: SeqNo) -> crate::Result<Option<u32>> {
        let key = key.as_ref();
        let super_version = self.index.snapshot_for_read(seqno)?;
        super_version.version.read_mix().note_points(1);
        let Some(item) = crate::Tree::get_internal_entry_from_version(
            &super_version,
            key,
            seqno,
            self.index.config.comparator.as_ref(),
        )?
        else {
            return Ok(None);
        };

        // An operand's size is not the key's: the value is the operands
        // merged onto the base, which only the merge itself knows. Merged from
        // the same read, which counted this lookup already. A merge into a
        // row written as cells is sized from the row, as a stored one is,
        // without reading the objects it keeps.
        let item = if item.key.value_type.is_merge_operand()
            && let Some(merge_operator) = &self.index.config.merge_operator
        {
            let Some(merged) = crate::range::resolve_point_merge(
                &super_version,
                key,
                seqno,
                merge_operator,
                Some(&self.blob_source()),
            )?
            else {
                return Ok(None);
            };
            merged
        } else {
            item
        };

        Ok(Some(if item.key.value_type.is_indirection() {
            BlobIndirection::decode_slice(&item.value)?.size
        } else if item.key.value_type.is_cell_row() {
            field_row::logical_len(&item.value)?
        } else if item.key.value_type.is_damaged() {
            return Err(item.key.damaged());
        } else {
            #[expect(clippy::cast_possible_truncation, reason = "values are u32 length max")]
            {
                item.value.len() as u32
            }
        }))
    }

    fn stale_blob_bytes(&self) -> u64 {
        let version = self.current_version();
        version.gc_stats().stale_bytes(&version.blob_files)
    }

    fn filter_size(&self) -> u64 {
        self.index.filter_size()
    }

    fn pinned_filter_size(&self) -> usize {
        self.index.pinned_filter_size()
    }

    fn filter_memory(&self) -> crate::FilterMemory {
        self.index.filter_memory()
    }

    fn pinned_block_index_size(&self) -> usize {
        self.index.pinned_block_index_size()
    }

    fn sealed_memtable_count(&self) -> usize {
        self.index.sealed_memtable_count()
    }

    fn get_flush_lock(&self) -> FlushGuard<'_> {
        self.index.get_flush_lock()
    }

    fn begin_synced_flush(&self) -> Option<(u64, u64)> {
        self.index.begin_synced_flush()
    }

    fn end_synced_flush(&self, seq: u64) {
        self.index.end_synced_flush(seq);
    }

    fn take_flush_recency(&self) -> TableId {
        self.index.table_id_counter.next()
    }

    #[expect(clippy::too_many_lines, reason = "flush logic is inherently complex")]
    fn flush_to_tables_with_rt(
        &self,
        stream: impl Iterator<Item = crate::Result<InternalValue>>,
        range_tombstones: Vec<crate::range_tombstone::RangeTombstone>,
        keys: u64,
        hashes: u64,
        overwritten: Option<&overwritten::OverwrittenKeys>,
        self_described: Option<&crate::abstract_tree::FlushSelf>,
        recency: Option<TableId>,
    ) -> crate::Result<Option<crate::abstract_tree::FlushToTablesResult>> {
        use crate::{file::BLOBS_FOLDER, table::multi_writer::MultiWriter};

        let start = crate::time::Instant::now();

        let (table_folder, level_fs) = self.index.config.tables_folder_for_level(0);

        let data_block_size = self.index.config.data_block_size_policy.get(0);

        let data_block_restart_interval =
            self.index.config.data_block_restart_interval_policy.get(0);
        let index_block_restart_interval =
            self.index.config.index_block_restart_interval_policy.get(0);

        // Live runtime snapshot, one for the whole flush: the compression
        // policies (tables and blob files alike) and the per-flush SST options
        // below all come from it, so a concurrent `update_runtime_config`
        // cannot give one flush two configurations.
        let rc = self.index.0.runtime_config.load_full();

        let data_block_compression = rc.data_block_compression_policy.get(0);
        let index_block_compression = rc.index_block_compression_policy.get(0);

        let data_block_hash_ratio = self.index.config.data_block_hash_ratio_policy.get(0);

        let index_partitioning = self.index.config.index_block_partitioning_policy.get(0);
        let filter_partitioning = self.index.config.filter_block_partitioning_policy.get(0);

        log::debug!(
            "Flushing memtable(s) and performing key-value separation, data_block_restart_interval={data_block_restart_interval}, index_block_restart_interval={index_block_restart_interval}, data_block_size={data_block_size}, data_block_compression={data_block_compression:?}, index_block_compression={index_block_compression:?}"
        );
        log::debug!("=> to table(s) in {}", table_folder.display());
        log::debug!("=> to blob file(s) at {}", self.blobs_folder.display());

        // Every table and blob file the flush makes, until it hands them over:
        // a flush that fails removes them, as the standard tree's does.
        let outputs = crate::compaction::output_ledger::OutputLedger::for_cleanup();
        // Carried in the write pin to the install, as the standard tree's.
        let refills = rc
            .io
            .refill_after_install()
            .then(|| self.index.table_files.hold());
        let table_writer = MultiWriter::from_pool(
            table_folder.clone(),
            crate::table::multi_writer::TableFiles::new(
                Arc::clone(&self.index.table_files),
                None,
                crate::fs::WriteOrigin::FlushTable,
                refills
                    .as_ref()
                    .map(crate::table::file_pool::RefillHold::id),
            )
            // As the standard tree's flush: a file made for the first table
            // takes the recency the flush took already as its id.
            .first_made_as(recency),
            self.index.config.table_target_size,
            0,
            level_fs.clone(),
        )?
        .use_output_ledger(outputs.clone());
        // A synced flush's tables describe themselves (see `register_tables`).
        let table_writer = match self_described {
            Some(flush) => table_writer.use_flush_seq(flush.seq, flush.returned_through),
            None => table_writer,
        };
        let written = (|| -> crate::Result<_> {
            // The flush's L0 recency, taken as the standard tree's flush takes
            // it: a pooled file's id says nothing about when it was written, a
            // file made now carries an id taken now.
            let recency = recency.unwrap_or_else(|| {
                table_writer
                    .first_made_now()
                    .unwrap_or_else(|| self.index.table_id_counter.next())
            });
            let mut table_writer = table_writer
                .set_comparator(self.index.config.comparator.clone())
                .use_recency(Some(recency))
                .use_data_block_restart_interval(data_block_restart_interval)
                .use_index_block_restart_interval(index_block_restart_interval)
                .use_data_block_compression(data_block_compression)
                .use_index_block_compression(index_block_compression)
                .use_data_block_size(data_block_size)
                .use_index_partition_size(
                    self.index.config.index_block_partition_size_policy.get(0),
                )
                .use_filter_partition_size(
                    self.index.config.filter_block_partition_size_policy.get(0),
                )
                .use_row_group_size(self.index.config.columnar_row_group_size_policy.get(0))
                .use_columnar_page_size(self.index.config.columnar_page_size_policy.get(0))
                .use_column_encoding(self.index.config.column_encoding_policy.get(0))
                .use_data_block_hash_ratio(data_block_hash_ratio);

            let bloom_policy = {
                use crate::config::FilterPolicyEntry::{Bloom, None};
                use crate::table::filter::BloomConstructionPolicy;

                match self.index.config.filter_policy.get(0) {
                    Bloom(policy) => policy,
                    None => BloomConstructionPolicy::BitsPerKey(0.0),
                }
            };
            table_writer = table_writer.use_bloom_policy(bloom_policy);
            let filter_sizing = self.index.new_data_filter_sizing(
                0,
                bloom_policy,
                crate::filter_budget::FilterCount { keys, hashes },
                rc.ecc_scheme,
            );
            table_writer = table_writer.use_filter_sizing(filter_sizing.clone());

            if index_partitioning {
                // Size-adaptive index: single-level for small SSTs, spill to
                // partitioned only past the threshold (see flush path).
                table_writer = table_writer.use_adaptive_index(
                    self.index
                        .config
                        .index_spill_threshold(0, rc.index_partition_spill_threshold),
                );
            }
            if filter_partitioning {
                table_writer = table_writer.use_partitioned_filter();
            } else if let Some(limit) = self.index.config.whole_filter_limit(0) {
                table_writer = table_writer.use_whole_filter_up_to(limit);
            }

            table_writer =
                table_writer.use_prefix_extractor(self.index.config.prefix_extractor.clone());
            table_writer = table_writer.use_key_domains(self.index.config.key_domains.clone());
            table_writer = table_writer.use_encryption(self.index.config.encryption.clone());
            table_writer = table_writer.use_clock(self.index.config.clock.clone());
            // Runtime-driven SST options, mirroring the standard tree's flush so a
            // blob tree's index honors columnar, zone maps, ECC, seqno-in-index,
            // per-KV checksums, locator policy, sync mode, and CoW disable.
            table_writer = table_writer.use_page_ecc(self.index.config.page_ecc, rc.ecc_scheme);
            // The install syncs a flush's files, whatever the tree's flush
            // durability (see the index tree's `register_tables`); a synced
            // flush through the handles they were written through.
            let keep_open =
                self.index.config.flush_durability == crate::config::FlushDurability::Synced;
            let writeback = self.index.config.writeback_for(!keep_open);
            table_writer = table_writer
                .use_sync_mode(self.index.config.sync_mode)
                .use_durability(crate::config::FlushDurability::Deferred)
                .use_keep_open(keep_open)
                .use_writeback_bytes(writeback);
            table_writer = table_writer.use_seqno_in_index(rc.seqno_in_index);
            table_writer = table_writer.use_zone_map(rc.zone_map);
            table_writer = table_writer
                .use_columnar(rc.columnar)
                .use_cell_rows(rc.columnar);
            table_writer = table_writer.use_disable_cow_on_sst(rc.disable_cow_on_sst_files);
            table_writer = table_writer.use_kv_checksums(rc.kv_checksums, rc.kv_checksum_algo);
            table_writer = table_writer.use_locator(self.index.config.locator_policy.get(0));

            // Resolved from `rc`, which the flush holds until the install, as in
            // the standard flush; one snapshot covers the tables and the blob files.
            #[cfg(zstd_any)]
            let dicts = self.index.config.current_zstd_dictionaries();
            #[cfg(zstd_any)]
            {
                table_writer = table_writer
                    .use_zstd_dictionary(dicts.for_compression(data_block_compression)?)
                    .use_zstd_two_pass_seed(rc.zstd_two_pass_seed);
            }
            let write_pin = crate::runtime_config::WritePin::new(&rc)
                .with_filter_sizing(filter_sizing)
                .with_refills(refills);

            // Parallel block compression for the flush writer, mirroring the
            // standard tree's flush: engaged only when the per-block transform does
            // real CPU work (codec / encryption / page ECC). See the standard
            // flush for why this is safe wherever the host runs the flush (the
            // pipeline's help-first drain, see `parallel_compressor`).
            #[cfg(feature = "std")]
            let table_on_pool = data_block_compression != crate::CompressionType::None
                || self.index.config.encryption.is_some()
                || self.index.config.page_ecc;
            #[cfg(feature = "std")]
            if table_on_pool {
                table_writer =
                    table_writer.use_parallel_compression(self.index.config.parallel_compression());
            }
            // The workers write the buffers of the flush's files when they have
            // nothing of it to compress, table blocks or values: beside either,
            // the writes cost the flush more than they save.
            #[cfg(feature = "std")]
            let file_workers =
                if !table_on_pool && rc.blob_compression == crate::CompressionType::None {
                    self.index
                        .config
                        .parallel_compression()
                        .map(|parallel| parallel.spawner)
                } else {
                    None
                };
            #[cfg(feature = "std")]
            {
                table_writer = table_writer.use_file_workers(file_workers.clone());
            }

            #[expect(
                clippy::expect_used,
                reason = "cannot create blob tree without defining kv separation options"
            )]
            let kv_opts = self
                .index
                .config
                .kv_separation_opts
                .as_ref()
                .expect("kv separation options should exist");

            let mut blob_writer = {
                let w = BlobFileWriter::new_for(
                    self.index.0.blob_file_id_counter.clone(),
                    self.index.config.path.join(BLOBS_FOLDER),
                    self.id(),
                    self.index.config.descriptor_table.clone(),
                    self.index.config.fs.clone(),
                    crate::fs::WriteOrigin::FlushBlob,
                )?
                .use_target_size(kv_opts.file_target_size)
                .use_compression(rc.blob_compression)
                .use_sync_mode(self.index.config.sync_mode)
                .use_durability(crate::config::FlushDurability::Deferred)
                .use_keep_open(keep_open)
                .use_writeback_bytes(writeback)
                .use_lifetime_groups(kv_opts.lifetime_groups)
                .use_frame_sizes(kv_opts.frame_sizes())
                .use_dictionary_classes(kv_opts.dictionary_classes)
                .use_clock(self.index.config.clock.clone())
                .use_key_domains(
                    self.index.config.key_domains.clone(),
                    self.index.config.comparator.clone(),
                );
                #[cfg(zstd_any)]
                let w = w
                    .use_zstd_dictionary(dicts.for_compression(rc.blob_compression)?)
                    .use_zstd_two_pass_seed(rc.zstd_two_pass_seed)
                    .use_zstd_dictionaries(dicts)
                    .use_file_dictionary(kv_opts.file_dictionary);
                #[cfg(feature = "std")]
                let w = w
                    .use_parallel_compression(self.index.config.parallel_compression())
                    .use_file_workers(file_workers);
                w.use_output_ledger(outputs.clone())
            };

            let separation_threshold = kv_opts.separation_threshold;
            let lifetime = kv_opts.lifetime_classifier();
            let comparator = &self.index.config.comparator;

            // Set range tombstones BEFORE writing KV items so that if MultiWriter
            // rotates to a new table during the write loop, earlier tables already
            // carry the RT metadata.
            table_writer.set_range_tombstones(range_tombstones);

            // A key domain picks the file, and so the dictionary, of the values
            // under it as the writer enters it: those stay on the writer's thread.
            #[cfg(feature = "std")]
            let mut ahead = if self.index.config.key_domains.is_none()
                && rc.blob_compression != crate::CompressionType::None
            {
                ahead::ValuesAhead::for_flush(
                    self.index.config.parallel_compression(),
                    table_on_pool,
                )
            } else {
                None
            };

            for item in stream {
                let item = item?;

                // Asked for every key, separated or not, so the queue forgets each
                // key once the flush has passed it.
                let overwritten = overwritten
                    .is_some_and(|keys| keys.take_before_and_check(&item.key.user_key, comparator));

                #[expect(clippy::cast_possible_truncation, reason = "values are u32 length max")]
                let value_size = item.value.len() as u32;
                // Only a value is separated: an indirection reads as a put, so an
                // operand stored as one would stop merging onto its base. Its
                // lifetime class is asked once, and only for it.
                let class = (item.key.value_type == crate::ValueType::Value
                    && value_size >= separation_threshold)
                    .then(|| lifetime.class_of(&item.key.user_key, overwritten));

                #[cfg(feature = "std")]
                if let Some(ahead) = &mut ahead {
                    if let Some((class, codec)) = class.and_then(|class| {
                        blob_writer
                            .value_codec(class, value_size, ahead.queued_bytes())
                            .map(|codec| (class, codec))
                    }) {
                        if ahead.has_ready() {
                            write_ahead(ahead, &mut blob_writer, &mut table_writer)?;
                        }
                        let separated = ahead::Separated {
                            key: item.key,
                            value: item.value,
                            class,
                        };
                        ahead.submit(separated, codec);
                        continue;
                    }
                    // Anything else follows the values before it into the files.
                    while write_ahead(ahead, &mut blob_writer, &mut table_writer)? {}
                }

                if item.is_tombstone() {
                    // NOTE: Still need to add tombstone to index tree
                    // But no blob to blob writer
                    table_writer.write(InternalValue::new(item.key, UserValue::empty()))?;
                    continue;
                }

                let value = item.value;

                if item.key.value_type.is_cell_row() {
                    let class = lifetime.class_of(&item.key.user_key, overwritten);
                    // Each cell is weighed on its own: the large ones go to the
                    // blob file and the row keeps owning references to them.
                    let row = field_row::separate_row(
                        &value,
                        |column| kv_opts.cell_threshold(column),
                        |bytes| {
                            blob_writer.select_lifetime_class(class)?;
                            blob_writer.write(&item.key.user_key, item.key.seqno, bytes)
                        },
                    )?
                    .map_or(value, UserValue::from);
                    table_writer.write(InternalValue::new(item.key, row.clone()))?;
                    table_writer.register_cell_row(&row)?;
                    continue;
                }

                if let Some(class) = class {
                    blob_writer.select_lifetime_class(class)?;
                    write_separated(&mut blob_writer, &mut table_writer, item.key, &value, None)?;
                } else {
                    table_writer.write(InternalValue::new(item.key, value))?;
                }
            }

            #[cfg(feature = "std")]
            if let Some(ahead) = &mut ahead {
                while write_ahead(ahead, &mut blob_writer, &mut table_writer)? {}
            }
            // The stream is drained: whether it collected history is known.
            if let Some(flush) = self_described {
                table_writer.set_flush_floor(flush.raised_floor());
            }

            let (blobs, written) = finish_flush(blob_writer, table_writer);
            let (blob_files, kept_blobs) = blobs?;
            let written = written?;
            let entries_durable = written.entries_durable;
            let kept = crate::abstract_tree::KeptFiles {
                tables: written.kept,
                blobs: kept_blobs,
                // Each writer kept open, it syncs every file it closes.
                rest_synced: keep_open,
            };

            log::debug!("Flushed memtable(s) in {:?}", start.elapsed());

            let pin_filter = self.index.config.filter_block_pinning_policy.get(0);
            let pin_index = self.index.config.index_block_pinning_policy.get(0);

            // Load tables
            let tables = written
                .tables
                .into_iter()
                .map(|(table_id, checksum)| -> crate::Result<Table> {
                    let mut params = crate::table::RecoverParams::new(
                        table_folder.join(table_id.to_string()),
                        checksum,
                        table_id,
                        level_fs.clone(),
                        self.index.config.comparator.clone(),
                        self.index.config.cache.clone(),
                    );
                    params.tree_id = self.index.id;
                    params
                        .descriptor_table
                        .clone_from(&self.index.config.descriptor_table);
                    params.pin_filter = pin_filter;
                    params.pin_index = pin_index;
                    params.encryption.clone_from(&self.index.config.encryption);
                    params
                        .prefix_extractor
                        .clone_from(&self.index.config.prefix_extractor);
                    #[cfg(zstd_any)]
                    {
                        params.zstd_dictionaries = self.index.config.current_zstd_dictionaries();
                    }
                    #[cfg(feature = "metrics")]
                    {
                        params.metrics = self.index.metrics.clone();
                    }
                    let table = Table::recover(params)?;
                    if entries_durable {
                        table.mark_entry_durable();
                    }
                    Ok(table)
                })
                .collect::<crate::Result<Vec<_>>>()?;
            Ok((tables, blob_files, write_pin, kept))
        })();

        match written {
            // Return Some even when tables is empty (RT-only flush): the
            // caller (AbstractTree::flush) handles empty tables by
            // re-inserting RTs into the active memtable and still needs to
            // delete sealed memtables.
            Ok((tables, blob_files, write_pin, kept)) => {
                outputs.hand_over();
                Ok(Some((tables, Some(blob_files), write_pin, kept)))
            }
            Err(e) => {
                outputs.remove_uninstalled(
                    self.index.id,
                    self.index.config.descriptor_table.as_deref(),
                );
                Err(e)
            }
        }
    }

    fn register_tables(
        &self,
        tables: &[Table],
        blob_files: Option<&[BlobFile]>,
        frag_map: Option<FragmentationMap>,
        sealed_memtables_to_delete: &[MemtableId],
        gc_watermark: SeqNo,
        collected_below_watermark: bool,
        kept: &crate::abstract_tree::KeptFiles,
    ) -> crate::Result<()> {
        self.index.register_tables(
            tables,
            blob_files,
            frag_map,
            sealed_memtables_to_delete,
            gc_watermark,
            collected_below_watermark,
            kept,
        )
    }

    fn compact(
        &self,
        strategy: Arc<dyn crate::compaction::CompactionStrategy>,
        gc_watermark: SeqNo,
    ) -> crate::Result<crate::compaction::CompactionResult> {
        self.index.compact(strategy, gc_watermark)
    }

    fn get_next_table_id(&self) -> TableId {
        self.index.get_next_table_id()
    }

    fn tree_config(&self) -> &Config {
        &self.index.config
    }

    fn get_highest_seqno(&self) -> Option<SeqNo> {
        self.index.get_highest_seqno()
    }

    fn active_memtable(&self) -> Arc<Memtable> {
        self.index.active_memtable()
    }

    fn active_memtable_is_empty(&self) -> bool {
        self.index.active_memtable_is_empty()
    }

    fn rotate_memtable(&self) -> Option<Arc<Memtable>> {
        self.index.rotate_memtable()
    }

    fn seal_active_memtable(&self, min_bytes: u64) -> Option<crate::MemtableId> {
        self.index.seal_active_memtable(min_bytes)
    }

    fn table_count(&self) -> usize {
        self.index.table_count()
    }

    fn level_table_count(&self, idx: usize) -> Option<usize> {
        self.index.level_table_count(idx)
    }

    fn approximate_len(&self) -> usize {
        self.index.approximate_len()
    }

    // NOTE: Override the default implementation to not fetch
    // data from the value log, so we get much faster key reads
    fn is_empty(&self, seqno: SeqNo, index: Option<(Arc<Memtable>, SeqNo)>) -> crate::Result<bool> {
        self.index.is_empty(seqno, index)
    }

    // NOTE: Override the default implementation to not fetch
    // data from the value log, so we get much faster key reads
    fn contains_key<K: AsRef<[u8]>>(&self, key: K, seqno: SeqNo) -> crate::Result<bool> {
        self.index.contains_key(key, seqno)
    }

    // NOTE: Override the default implementation to delegate directly
    // to the index tree, avoiding extra iterator/guard overhead for
    // prefix checks
    fn contains_prefix<K: AsRef<[u8]>>(
        &self,
        prefix: K,
        seqno: SeqNo,
        index: Option<(Arc<Memtable>, SeqNo)>,
    ) -> crate::Result<bool> {
        self.index.contains_prefix(prefix, seqno, index)
    }

    // NOTE: Override the default implementation to not fetch
    // data from the value log, so we get much faster scans
    fn len(&self, seqno: SeqNo, index: Option<(Arc<Memtable>, SeqNo)>) -> crate::Result<usize> {
        self.index.len(seqno, index)
    }

    fn disk_space(&self) -> u64 {
        let version = self.current_version();
        self.index.disk_space() + version.blob_files.on_disk_size()
    }

    fn approximate_range_stats<K: AsRef<[u8]>, R: core::ops::RangeBounds<K>>(
        &self,
        range: R,
        seqno: SeqNo,
    ) -> crate::Result<crate::ApproximateRangeStats> {
        // The index tree's SSTs record their referenced blob bytes per-SST (at
        // both flush and compaction), so its estimate already apportions the
        // blob bytes by the in-range fraction. Delegating keeps the
        // KV-separated estimate unified with the standard path.
        //
        // The figure tracks the value's CURRENT physical location: an unflushed
        // value still lives inline in the index memtable, so the memtable share
        // counts its full size there; once flushed it is separated into a blob
        // file and counted via the SST's referenced-blob bytes. Both reflect the
        // real footprint at the requested snapshot.
        self.index.approximate_range_stats(range, seqno)
    }

    fn approximate_range_cardinality<K: AsRef<[u8]>, R: core::ops::RangeBounds<K>>(
        &self,
        range: R,
        seqno: SeqNo,
    ) -> crate::Result<crate::RangeCardinality> {
        // Cardinality counts rows (index entries) and their key ranges, both of
        // which live entirely in the index tree; blob files hold only the
        // separated values, so the index tree's zone map and counts are authoritative.
        self.index.approximate_range_cardinality(range, seqno)
    }

    fn get_highest_memtable_seqno(&self) -> Option<SeqNo> {
        self.index.get_highest_memtable_seqno()
    }

    fn get_highest_persisted_seqno(&self) -> Option<SeqNo> {
        self.index.get_highest_persisted_seqno()
    }

    fn damaged_ranges(&self) -> crate::Result<Vec<crate::DamagedRange>> {
        // Where a value lost with its blob frame is listed too: at its entry.
        self.index.damaged_ranges()
    }

    fn oldest_retained_seqno(&self) -> SeqNo {
        // Snapshots are resolved through the index tree's history.
        self.index.oldest_retained_seqno()
    }

    fn retention_floor(&self) -> SeqNo {
        self.index.retention_floor()
    }

    fn lower_retention_floor(&self, floor: SeqNo) -> crate::Result<()> {
        // The blob files share the index tree's version, and its floor.
        self.index.lower_retention_floor(floor)
    }

    fn compaction_rate_limiter(&self) -> alloc::sync::Arc<crate::rate_limiter::RateLimiter> {
        // Compactions run through the index tree, so its limiter is the one.
        self.index.compaction_rate_limiter()
    }

    fn write_rate_limiter(&self) -> alloc::sync::Arc<crate::rate_limiter::RateLimiter> {
        // Writes land in the index tree's memtables, so its limiter is the one.
        self.index.write_rate_limiter()
    }

    fn apply_batch(&self, batch: crate::WriteBatch, seqno: SeqNo) -> crate::Result<(u64, u64)> {
        // Rows of cells land in the index tree as `insert_cells` writes them.
        self.index.apply_batch_of(batch, seqno, true)
    }

    fn insert<K: Into<UserKey>, V: crate::InsertValue>(
        &self,
        key: K,
        value: V,
        seqno: SeqNo,
    ) -> (u64, u64) {
        self.index.insert(key, value, seqno)
    }

    fn get<K: AsRef<[u8]>>(&self, key: K, seqno: SeqNo) -> crate::Result<Option<crate::UserValue>> {
        // The index entry and the blob it points at are read from the same
        // version: `resolve_key` follows the indirection through this
        // `super_version`, never through the current one, so the pointer and the
        // blob file it names cannot come from different points in time.
        let super_version = self.index.snapshot_for_read(seqno)?;
        super_version.version.read_mix().note_points(1);
        self.resolve_key(&super_version, &self.blob_source(), key.as_ref(), seqno)
    }

    fn multi_get<K: AsRef<[u8]>>(
        &self,
        keys: impl IntoIterator<Item = K>,
        seqno: SeqNo,
    ) -> crate::Result<Vec<Option<crate::UserValue>>> {
        // The snapshot is validated BEFORE the empty-batch return: the
        // retention contract is per read, not per key, and the standard tree
        // refuses an empty batch below retention the same way.
        let super_version = self.index.snapshot_for_read(seqno)?;

        let keys: Vec<_> = keys.into_iter().collect();
        let n = keys.len();
        if n == 0 {
            return Ok(Vec::new());
        }

        // For small batches, use the simple per-key path
        if n <= 2 {
            super_version
                .version
                .read_mix()
                .note_points(u64::try_from(n).unwrap_or(u64::MAX));
            let source = self.blob_source();
            return keys
                .iter()
                .map(|key| self.resolve_key(&super_version, &source, key.as_ref(), seqno))
                .collect();
        }

        // The read shared with `Tree::multi_get`, which follows a blob
        // indirection into this version's value log. One source for the whole
        // read, so every key caches as the tree said when it began.
        let source = self.blob_source();
        crate::Tree::read_many(&crate::tree::read_job::ReadCtx {
            super_version,
            keys,
            seqno,
            comparator: Arc::clone(&self.index.config.comparator),
            merge_operator: self.index.config.merge_operator.clone(),
            merge_base: Some(source.clone()),
            values: crate::tree::read_job::Values::Blob(source),
            metadata_budget: self.index.config.multi_get_metadata_budget,
        })
    }

    fn merge<K: Into<UserKey>, V: crate::InsertValue>(
        &self,
        key: K,
        operand: V,
        seqno: SeqNo,
    ) -> (u64, u64) {
        self.index.merge(key, operand, seqno)
    }

    fn remove<K: Into<UserKey>>(&self, key: K, seqno: SeqNo) -> (u64, u64) {
        self.index.remove(key, seqno)
    }

    fn remove_weak<K: Into<UserKey>>(&self, key: K, seqno: SeqNo) -> (u64, u64) {
        self.index.remove_weak(key, seqno)
    }

    fn remove_range<K: Into<UserKey>>(&self, start: K, end: K, seqno: SeqNo) -> u64 {
        self.index.remove_range(start, end, seqno)
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "std"))]
#[expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test code"
)]
mod cell_merge_tests;
