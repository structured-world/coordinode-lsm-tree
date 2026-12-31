// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::KeyedBlockHandle;
use crate::{
    Cache, CompressionType, GlobalTableId, SeqNo, UserKey,
    comparator::SharedComparator,
    encryption::EncryptionProvider,
    file_accessor::FileAccessor,
    table::{
        BlockHandle, IndexBlock,
        block::BlockType,
        block_index::{BlockIndexIter, iter::OwnedIndexBlockIter},
        util::{BlockRef, LookupFd, ReadCharge, load_block_held, load_block_paced},
    },
};
use alloc::sync::Arc;

use crate::path::PathBuf;

#[cfg(feature = "metrics")]
use crate::Metrics;

/// Index that translates item keys to data block handles
///
/// The index is loaded on demand.
pub struct VolatileBlockIndex {
    pub(crate) table_id: GlobalTableId,
    pub(crate) path: Arc<PathBuf>,
    pub(crate) file_accessor: FileAccessor,
    pub(crate) cache: Arc<Cache>,
    pub(crate) handle: BlockHandle,
    pub(crate) compression: CompressionType,
    pub(crate) encryption: Option<Arc<dyn EncryptionProvider>>,
    /// Per-SST Page-ECC scheme from table metadata; the block reader needs
    /// it to size + recover index-block parity. `None` = no parity.
    pub(crate) ecc: Option<crate::table::block::EccParams>,
    pub(crate) comparator: SharedComparator,

    #[cfg(feature = "metrics")]
    pub(crate) metrics: Arc<Metrics>,
}

impl VolatileBlockIndex {
    pub fn forward_reader(&self, needle: &[u8], seqno: SeqNo) -> Iter {
        let mut iter = Iter::new(self);
        iter.seek_lower(needle, seqno);
        iter
    }

    pub fn iter(&self) -> Iter {
        Iter::new(self)
    }

    /// The index block for a point read, held in place in the cache when it
    /// is there, read through `fd` when not.
    pub(super) fn point_read_block(&self, fd: &LookupFd) -> crate::Result<BlockRef<'_>> {
        load_block_held(
            self.table_id,
            &self.path,
            &self.file_accessor,
            &self.cache,
            &self.handle,
            BlockType::Index,
            self.compression,
            self.encryption.as_deref(),
            self.ecc,
            #[cfg(zstd_any)]
            None,
            // As for `Iter::init_inner`: index-block ECC corrections are
            // healed on read, not scheduled for recompaction.
            None,
            #[cfg(feature = "metrics")]
            &self.metrics,
            ReadCharge::Foreground,
            None,
            fd,
        )
    }
}

pub struct Iter {
    inner: Option<OwnedIndexBlockIter>,
    table_id: GlobalTableId,
    path: Arc<PathBuf>,
    file_accessor: FileAccessor,
    cache: Arc<Cache>,
    handle: BlockHandle,
    compression: CompressionType,
    encryption: Option<Arc<dyn EncryptionProvider>>,
    ecc: Option<crate::table::block::EccParams>,
    comparator: SharedComparator,

    lo: Option<(UserKey, SeqNo)>,
    hi: Option<(UserKey, SeqNo)>,

    #[cfg(feature = "metrics")]
    metrics: Arc<Metrics>,
    /// Whose walk this is, for the index block it loads.
    pub(crate) charge: ReadCharge,
    /// Told the bytes of the index block when the walk reads it from the file.
    pub(crate) pace: Option<crate::table::util::Pacer>,

    poisoned: bool,
}

impl Iter {
    fn new(index: &VolatileBlockIndex) -> Self {
        Self {
            inner: None,
            table_id: index.table_id,
            path: index.path.clone(),
            file_accessor: index.file_accessor.clone(),
            cache: index.cache.clone(),
            handle: index.handle,
            compression: index.compression,
            encryption: index.encryption.clone(),
            ecc: index.ecc,
            comparator: index.comparator.clone(),

            lo: None,
            hi: None,

            #[cfg(feature = "metrics")]
            metrics: index.metrics.clone(),
            charge: ReadCharge::Foreground,
            pace: None,
            poisoned: false,
        }
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "matches Iterator::next return type"
    )]
    fn poison<E: Into<crate::Error>>(&mut self, err: E) -> Option<crate::Result<KeyedBlockHandle>> {
        self.poisoned = true;
        Some(Err(err.into()))
    }

    /// Lazily loads the index block and initialises the bounded iterator.
    ///
    /// On `Ok(None)` (empty range) the iterator is marked exhausted so
    /// subsequent `next()` / `next_back()` calls return `None` without
    /// re-loading the block from disk. The block is read through `fd`.
    fn init_inner(&mut self, fd: &LookupFd) -> crate::Result<Option<OwnedIndexBlockIter>> {
        let block = load_block_paced(
            self.table_id,
            &self.path,
            &self.file_accessor,
            &self.cache,
            &self.handle,
            BlockType::Index,
            self.compression,
            self.encryption.as_deref(),
            self.ecc,
            #[cfg(zstd_any)]
            None,
            // Index-block ECC corrections are healed-on-read but not yet
            // scheduled for recompaction (the heal sink is threaded through the
            // data-block paths only). An index fault resurfaces on the next read
            // and is rewritten whenever the SST is otherwise recompacted.
            None,
            #[cfg(feature = "metrics")]
            &self.metrics,
            self.charge,
            self.pace.as_deref(),
            fd,
        )?;
        let index_block = IndexBlock::new(block);
        let lo = self.lo.as_ref().map(|(k, s)| (k.as_ref(), *s));
        let hi = self.hi.as_ref().map(|(k, s)| (k.as_ref(), *s));

        let iter = OwnedIndexBlockIter::from_block_with_bounds(
            index_block,
            self.comparator.clone(),
            lo,
            hi,
        )?;

        if iter.is_none() {
            // Empty range: mark exhausted to prevent repeated I/O.
            self.poisoned = true;
        }

        Ok(iter)
    }

    /// [`Iterator::next`], the index block read through `fd`, which the
    /// lookup's other block reads share.
    pub(crate) fn next_with(&mut self, fd: &LookupFd) -> Option<crate::Result<KeyedBlockHandle>> {
        if self.poisoned {
            return None;
        }

        if let Some(inner) = &mut self.inner {
            inner.next()
        } else {
            let mut iter = match self.init_inner(fd) {
                Ok(Some(it)) => it,
                Ok(None) => return None,
                Err(e) => return self.poison(e),
            };

            let next_item = iter.next();
            self.inner = Some(iter);
            next_item
        }
    }
}

impl BlockIndexIter for Iter {
    fn rewind(&mut self) {
        self.poisoned = false;
        self.lo = None;
        self.hi = None;
        if let Some(inner) = &mut self.inner {
            inner.rewind();
        }
    }

    fn seek_lower(&mut self, key: &[u8], seqno: SeqNo) -> bool {
        self.poisoned = false;
        // A walk that has its block moves within it; one that has not is told
        // its bounds when it loads the block.
        if let Some(inner) = &mut self.inner {
            return inner.seek_lower(key, seqno);
        }
        self.lo = Some((key.into(), seqno));
        self.hi = None;
        true
    }

    fn seek_upper(&mut self, key: &[u8], seqno: SeqNo) -> bool {
        if let Some(inner) = &mut self.inner {
            return inner.seek_upper(key, seqno);
        }
        self.hi = Some((key.into(), seqno));
        true
    }
}

impl Iterator for Iter {
    type Item = crate::Result<KeyedBlockHandle>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_with(&LookupFd::default())
    }
}

impl DoubleEndedIterator for Iter {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.next_back_with(&LookupFd::default())
    }
}

impl Iter {
    /// [`DoubleEndedIterator::next_back`], the index block read through `fd`,
    /// which the scan's other block reads share.
    pub(crate) fn next_back_with(
        &mut self,
        fd: &LookupFd,
    ) -> Option<crate::Result<KeyedBlockHandle>> {
        if self.poisoned {
            return None;
        }

        if let Some(inner) = &mut self.inner {
            inner.next_back()
        } else {
            let mut iter = match self.init_inner(fd) {
                Ok(Some(it)) => it,
                Ok(None) => return None,
                Err(e) => return self.poison(e),
            };

            let next_item = iter.next_back();
            self.inner = Some(iter);
            next_item
        }
    }
}
