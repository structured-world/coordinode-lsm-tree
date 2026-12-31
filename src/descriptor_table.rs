// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::sharded_cache::{ShardedCache, UnitWeighter, shards_of_at_least};
use alloc::sync::Arc;

use crate::{GlobalTableId, file_accessor::ReadAhead, fs::FsFile};

const TAG_BLOCK: u8 = 0;
/// A blob file's descriptor the kernel reads ahead of.
const TAG_BLOB: u8 = 1;
/// A blob file's descriptor advised random access.
const TAG_BLOB_RANDOM: u8 = 2;
/// A table's descriptor for its scans, which the kernel reads ahead of, kept
/// beside the lookups' descriptor advised random access.
const TAG_TABLE_SCAN: u8 = 3;

type Item = Arc<dyn FsFile>;

#[derive(Clone, Copy, Eq, core::hash::Hash, PartialEq)]
struct CacheKey(u8, u64, u64);

/// Most shards of the FD cache. Fewer than the block cache's: the FD cache
/// holds at most a few thousand descriptors, so a large shard array would leave
/// most shards empty.
const FD_CACHE_SHARDS: usize = 16;

/// The least descriptors a shard has room for where the cache is split at
/// all. Descriptors fall on shards unevenly, so shards of one or two evict
/// while others stand empty, and a cache of fewer descriptors than shards
/// leaves some with room for none.
const FD_SHARD_MIN: u64 = 16;

/// Caches file descriptors to tables and blob files
pub struct DescriptorTable {
    inner: ShardedCache<CacheKey, Item, UnitWeighter, rustc_hash::FxBuildHasher>,
    /// Advanced after every table descriptor removed: a scan reading through
    /// a descriptor it resolved under an earlier epoch takes it afresh, so a
    /// descriptor removed because its path now names another inode (an
    /// in-place heal's detached copy) is not read through again.
    ///
    /// Advanced before the removal too, for [`Self::cache_opened`].
    table_epoch: portable_atomic::AtomicU64,
    /// Advanced before every blob file descriptor removed, for
    /// [`Self::cache_opened`].
    blob_epoch: portable_atomic::AtomicU64,
}

impl DescriptorTable {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        // Unit weight → the byte capacity is a max entry count. `est_items`
        // seeds the ghost-queue sizing; the descriptor count is the natural
        // estimate.
        let inner = ShardedCache::with_weighter(
            capacity as u64,
            shards_of_at_least(FD_SHARD_MIN, capacity as u64, FD_CACHE_SHARDS),
            capacity,
            UnitWeighter,
            rustc_hash::FxBuildHasher,
        );

        Self {
            inner,
            table_epoch: portable_atomic::AtomicU64::new(0),
            blob_epoch: portable_atomic::AtomicU64::new(0),
        }
    }

    /// Caches `item`, opened by path after `epoch` read `seen`, unless a
    /// descriptor was removed since: the path may name another inode by now,
    /// and the removal that followed its replacement would have missed this
    /// entry.
    ///
    /// The epoch advances before the removal takes the shard's lock, and is
    /// read here under that lock. Unchanged, it therefore puts the insert
    /// before the removal, which takes the entry with it.
    fn cache_opened(
        &self,
        key: CacheKey,
        item: Item,
        epoch: &portable_atomic::AtomicU64,
        seen: u64,
    ) {
        self.inner.insert_merged(key, |_| {
            (epoch.load(portable_atomic::Ordering::Acquire) == seen).then_some(item)
        });
    }

    /// The blob file descriptor epoch, see [`Self::cache_opened`].
    pub(crate) fn blob_epoch(&self) -> u64 {
        self.blob_epoch.load(portable_atomic::Ordering::Acquire)
    }

    /// The table descriptor epoch, see [`Self::remove_for_table`].
    pub(crate) fn table_epoch(&self) -> u64 {
        self.table_epoch.load(portable_atomic::Ordering::Acquire)
    }

    /// Advances the table descriptor epoch after a removal. Release, so a
    /// read that sees the new epoch also sees the entry gone and takes the
    /// descriptor the path names now.
    fn advance_table_epoch(&self) {
        self.table_epoch
            .fetch_add(1, portable_atomic::Ordering::Release);
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    /// The most descriptors the cache keeps open.
    pub(crate) fn capacity(&self) -> u64 {
        self.inner.capacity()
    }

    /// Closes the cached descriptors of every tree whose id is `first` or
    /// later, tables and blob files alike.
    #[cfg(feature = "std")]
    pub(crate) fn remove_trees_from(&self, first: crate::tree::inner::TreeId) {
        self.inner.remove_where(|key| key.1 >= first);
        self.advance_table_epoch();
    }

    #[must_use]
    pub fn access_for_table(&self, id: &GlobalTableId) -> Option<Arc<dyn FsFile>> {
        let key = CacheKey(TAG_BLOCK, id.tree_id(), id.table_id());
        self.inner.get(&key)
    }

    /// Like [`Self::access_for_table`], but without promoting the entry, for
    /// a read that must leave the table as it found it.
    #[must_use]
    pub(crate) fn peek_for_table(&self, id: &GlobalTableId) -> Option<Arc<dyn FsFile>> {
        let key = CacheKey(TAG_BLOCK, id.tree_id(), id.table_id());
        self.inner.peek(&key)
    }

    pub fn insert_for_table(&self, id: GlobalTableId, item: Item) {
        let key = CacheKey(TAG_BLOCK, id.tree_id(), id.table_id());
        self.inner.insert(key, item);
    }

    /// Caches the lookups' descriptor of a table, opened after
    /// [`Self::table_epoch`] read `seen`, unless one was removed since.
    pub(crate) fn cache_opened_table(&self, id: &GlobalTableId, item: Item, seen: u64) {
        let key = CacheKey(TAG_BLOCK, id.tree_id(), id.table_id());
        self.cache_opened(key, item, &self.table_epoch, seen);
    }

    /// The descriptor a scan of the table reads through, the kernel reading
    /// ahead of it, when the table's lookups read through one advised random
    /// access.
    #[must_use]
    pub(crate) fn access_for_table_scan(&self, id: &GlobalTableId) -> Option<Arc<dyn FsFile>> {
        self.inner
            .get(&CacheKey(TAG_TABLE_SCAN, id.tree_id(), id.table_id()))
    }

    /// Like [`Self::access_for_table_scan`], without promoting the entry.
    #[must_use]
    pub(crate) fn peek_for_table_scan(&self, id: &GlobalTableId) -> Option<Arc<dyn FsFile>> {
        self.inner
            .peek(&CacheKey(TAG_TABLE_SCAN, id.tree_id(), id.table_id()))
    }

    /// [`Self::cache_opened_table`] for the scans' descriptor.
    pub(crate) fn cache_opened_table_scan(&self, id: &GlobalTableId, item: Item, seen: u64) {
        let key = CacheKey(TAG_TABLE_SCAN, id.tree_id(), id.table_id());
        self.cache_opened(key, item, &self.table_epoch, seen);
    }

    /// The key of a blob file's descriptor read as `read_ahead` says: a file
    /// read both ways keeps a descriptor for each, since the advice a
    /// descriptor carries is for every read through it.
    fn blob_key(id: &GlobalTableId, read_ahead: ReadAhead) -> CacheKey {
        let tag = match read_ahead {
            ReadAhead::Kernel => TAG_BLOB,
            ReadAhead::Off => TAG_BLOB_RANDOM,
        };
        CacheKey(tag, id.tree_id(), id.table_id())
    }

    #[must_use]
    pub(crate) fn access_for_blob_file(
        &self,
        id: &GlobalTableId,
        read_ahead: ReadAhead,
    ) -> Option<Arc<dyn FsFile>> {
        self.inner.get(&Self::blob_key(id, read_ahead))
    }

    pub(crate) fn insert_for_blob_file(
        &self,
        id: GlobalTableId,
        item: Item,
        read_ahead: ReadAhead,
    ) {
        self.inner.insert(Self::blob_key(&id, read_ahead), item);
    }

    /// Caches a blob file's descriptor, opened after [`Self::blob_epoch`]
    /// read `seen`, unless one was removed since.
    pub(crate) fn cache_opened_blob_file(
        &self,
        id: &GlobalTableId,
        item: Item,
        read_ahead: ReadAhead,
        seen: u64,
    ) {
        let key = Self::blob_key(id, read_ahead);
        self.cache_opened(key, item, &self.blob_epoch, seen);
    }

    /// Closes the table's cached descriptors, its lookups' and its scans',
    /// and advances the table descriptor epoch, so no scan reads through
    /// either again.
    pub fn remove_for_table(&self, id: &GlobalTableId) {
        self.advance_table_epoch();
        for tag in [TAG_BLOCK, TAG_TABLE_SCAN] {
            self.inner
                .remove(&CacheKey(tag, id.tree_id(), id.table_id()));
        }
        self.advance_table_epoch();
    }

    /// Closes the blob file's cached descriptors, however they are read.
    pub fn remove_for_blob_file(&self, id: &GlobalTableId) {
        self.blob_epoch
            .fetch_add(1, portable_atomic::Ordering::Release);
        for read_ahead in [ReadAhead::Kernel, ReadAhead::Off] {
            self.inner.remove(&Self::blob_key(id, read_ahead));
        }
    }
}

#[cfg(test)]
mod tests;
