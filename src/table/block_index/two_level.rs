// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::SeqNo;
use crate::comparator::SharedComparator;
use crate::encryption::EncryptionProvider;
use crate::file_accessor::FileAccessor;
use crate::table::{BlockHandle, IndexBlock, KeyedBlockHandle};
use crate::{
    Cache, CompressionType, GlobalTableId, UserKey,
    table::{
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
/// Only the top-level index is loaded into memory.
pub struct TwoLevelBlockIndex {
    pub(crate) top_level_index: IndexBlock,
    /// The top-level index's trailer, parsed by the first point read and
    /// kept for the rest. Not at open, where a malformed trailer would fail
    /// the open rather than the read.
    pub(crate) top_level_layout: crate::table::block::TrailerLayout,
    pub(crate) table_id: GlobalTableId,
    pub(crate) path: Arc<PathBuf>,
    pub(crate) file_accessor: FileAccessor,
    pub(crate) cache: Arc<Cache>,
    pub(crate) compression: CompressionType,
    pub(crate) encryption: Option<Arc<dyn EncryptionProvider>>,
    /// Per-SST Page-ECC scheme from table metadata; the block reader needs
    /// it to size + recover index-block parity. `None` = no parity.
    pub(crate) ecc: Option<crate::table::block::EccParams>,
    pub(crate) comparator: SharedComparator,

    #[cfg(feature = "metrics")]
    pub(crate) metrics: Arc<Metrics>,
}

impl TwoLevelBlockIndex {
    pub fn iter(&self) -> Iter {
        Iter {
            tli_block: self.top_level_index.clone(),
            tli: None,
            lo_consumer: None,
            hi_consumer: None,
            lo: None,
            hi: None,
            table_id: self.table_id,
            path: self.path.clone(),
            file_accessor: self.file_accessor.clone(),
            cache: self.cache.clone(),
            compression: self.compression,
            encryption: self.encryption.clone(),
            ecc: self.ecc,
            comparator: self.comparator.clone(),

            #[cfg(feature = "metrics")]
            metrics: self.metrics.clone(),
            charge: ReadCharge::Foreground,
            pace: None,
            poisoned: false,
        }
    }

    /// The index partition at `handle` for a point read, held in place in
    /// the cache when it is there, read through `fd` when not.
    pub(super) fn point_read_partition(
        &self,
        handle: &BlockHandle,
        fd: &LookupFd,
    ) -> crate::Result<BlockRef<'_>> {
        load_block_held(
            self.table_id,
            &self.path,
            &self.file_accessor,
            &self.cache,
            handle,
            BlockType::Index,
            self.compression,
            self.encryption.as_deref(),
            self.ecc,
            #[cfg(zstd_any)]
            None,
            // As for `Iter::next_with`: index-block ECC corrections are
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
    tli_block: IndexBlock,
    tli: Option<OwnedIndexBlockIter>,

    lo_consumer: Option<OwnedIndexBlockIter>,
    hi_consumer: Option<OwnedIndexBlockIter>,

    lo: Option<(UserKey, SeqNo)>,
    hi: Option<(UserKey, SeqNo)>,

    table_id: GlobalTableId,
    path: Arc<PathBuf>,
    file_accessor: FileAccessor,
    cache: Arc<Cache>,
    compression: CompressionType,
    encryption: Option<Arc<dyn EncryptionProvider>>,
    ecc: Option<crate::table::block::EccParams>,
    comparator: SharedComparator,

    #[cfg(feature = "metrics")]
    metrics: Arc<Metrics>,
    /// Whose walk this is, for the partitions it loads.
    pub(crate) charge: ReadCharge,
    /// Told the bytes of each partition the walk reads from the file.
    pub(crate) pace: Option<crate::table::util::Pacer>,

    poisoned: bool,
}

impl Iter {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "matches Iterator::next return type"
    )]
    fn poison<E: Into<crate::Error>>(&mut self, err: E) -> Option<crate::Result<KeyedBlockHandle>> {
        self.poisoned = true;
        Some(Err(err.into()))
    }

    /// What a partition yielded, as this walk's next item: its error ends the
    /// walk, which would otherwise go on past the entries lost to it.
    fn hand_out(
        &mut self,
        item: crate::Result<KeyedBlockHandle>,
    ) -> Option<crate::Result<KeyedBlockHandle>> {
        match item {
            Ok(handle) => Some(Ok(handle)),
            Err(e) => self.poison(e),
        }
    }

    fn init_tli(&mut self) -> crate::Result<bool> {
        let lo = self.lo.as_ref().map(|(k, s)| (k.as_ref(), *s));
        let hi = self.hi.as_ref().map(|(k, s)| (k.as_ref(), *s));

        if let Some(it) = OwnedIndexBlockIter::from_block_with_bounds(
            self.tli_block.clone(),
            self.comparator.clone(),
            lo,
            hi,
        )? {
            self.tli = Some(it);
            Ok(true)
        } else {
            // Empty range: mark exhausted to prevent repeated rebuilds.
            self.poisoned = true;
            Ok(false)
        }
    }
}

impl BlockIndexIter for Iter {
    fn rewind(&mut self) {
        // The walk before this is over: its partitions hold neither the new
        // bounds nor, behind its cursors, the entries it passed.
        self.tli = None;
        self.lo_consumer = None;
        self.hi_consumer = None;
        self.poisoned = false;
        self.lo = None;
        self.hi = None;
    }

    fn seek_lower(&mut self, key: &[u8], seqno: SeqNo) -> bool {
        self.rewind();
        self.lo = Some((key.into(), seqno));
        true
    }

    fn seek_upper(&mut self, key: &[u8], seqno: SeqNo) -> bool {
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

impl Iter {
    /// [`Iterator::next`], the index partitions read through `fd`, which the
    /// lookup's other block reads share.
    pub(crate) fn next_with(&mut self, fd: &LookupFd) -> Option<crate::Result<KeyedBlockHandle>> {
        if self.poisoned {
            return None;
        }

        if let Some(lo_block) = &mut self.lo_consumer
            && let Some(item) = lo_block.next()
        {
            return self.hand_out(item);
        }

        if self.tli.is_none() {
            match self.init_tli() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => return self.poison(e),
            }
        }

        if let Some(tli) = &mut self.tli {
            loop {
                let handle = match tli.next() {
                    Some(Ok(handle)) => handle,
                    Some(Err(e)) => return self.poison(e),
                    None => break,
                };

                let block = match load_block_paced(
                    self.table_id,
                    &self.path,
                    &self.file_accessor,
                    &self.cache,
                    &handle.into_inner(),
                    BlockType::Index,
                    self.compression,
                    self.encryption.as_deref(),
                    self.ecc,
                    #[cfg(zstd_any)]
                    None,
                    // Index-block ECC corrections are healed-on-read but not yet
                    // scheduled for recompaction (the heal sink is threaded
                    // through the data-block paths only). An index fault
                    // resurfaces on the next read and is rewritten whenever the
                    // SST is otherwise recompacted.
                    None,
                    #[cfg(feature = "metrics")]
                    &self.metrics,
                    self.charge,
                    self.pace.as_deref(),
                    fd,
                ) {
                    Ok(b) => b,
                    Err(e) => return self.poison(e),
                };
                let index_block = IndexBlock::new(block);
                let lo = self.lo.as_ref().map(|(k, s)| (k.as_ref(), *s));
                let hi = self.hi.as_ref().map(|(k, s)| (k.as_ref(), *s));

                let mut iter = match OwnedIndexBlockIter::from_block_with_bounds(
                    index_block,
                    self.comparator.clone(),
                    lo,
                    hi,
                ) {
                    Ok(Some(it)) => it,
                    Ok(None) => continue,
                    Err(e) => return self.poison(e),
                };

                let next_item = iter.next();

                self.lo_consumer = Some(iter);

                if let Some(item) = next_item {
                    return self.hand_out(item);
                }
            }
        }

        // Nothing more found, consume from hi consumer
        if let Some(hi_block) = &mut self.hi_consumer
            && let Some(item) = hi_block.next()
        {
            return self.hand_out(item);
        }

        None
    }
}

impl DoubleEndedIterator for Iter {
    fn next_back(&mut self) -> Option<Self::Item> {
        // The partitions this one step reads, until it finds an entry, share
        // the file.
        self.next_back_with(&LookupFd::default())
    }
}

impl Iter {
    /// [`DoubleEndedIterator::next_back`], the index partitions read through
    /// `fd`, which the scan's other block reads share.
    pub(crate) fn next_back_with(
        &mut self,
        fd: &LookupFd,
    ) -> Option<crate::Result<KeyedBlockHandle>> {
        if self.poisoned {
            return None;
        }

        if let Some(hi_block) = &mut self.hi_consumer
            && let Some(item) = hi_block.next_back()
        {
            return self.hand_out(item);
        }

        if self.tli.is_none() {
            match self.init_tli() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => return self.poison(e),
            }
        }

        if let Some(tli) = &mut self.tli {
            loop {
                let handle = match tli.next_back() {
                    Some(Ok(handle)) => handle,
                    Some(Err(e)) => return self.poison(e),
                    None => break,
                };

                let block = match load_block_paced(
                    self.table_id,
                    &self.path,
                    &self.file_accessor,
                    &self.cache,
                    &handle.into_inner(),
                    BlockType::Index,
                    self.compression,
                    self.encryption.as_deref(),
                    self.ecc,
                    #[cfg(zstd_any)]
                    None,
                    // Index-block ECC corrections are healed-on-read but not yet
                    // scheduled for recompaction (the heal sink is threaded
                    // through the data-block paths only). An index fault
                    // resurfaces on the next read and is rewritten whenever the
                    // SST is otherwise recompacted.
                    None,
                    #[cfg(feature = "metrics")]
                    &self.metrics,
                    self.charge,
                    self.pace.as_deref(),
                    fd,
                ) {
                    Ok(b) => b,
                    Err(e) => return self.poison(e),
                };
                let index_block = IndexBlock::new(block);
                let lo = self.lo.as_ref().map(|(k, s)| (k.as_ref(), *s));
                let hi = self.hi.as_ref().map(|(k, s)| (k.as_ref(), *s));

                let mut iter = match OwnedIndexBlockIter::from_block_with_bounds(
                    index_block,
                    self.comparator.clone(),
                    lo,
                    hi,
                ) {
                    Ok(Some(it)) => it,
                    Ok(None) => continue,
                    Err(e) => return self.poison(e),
                };

                let next_item = iter.next_back();

                self.hi_consumer = Some(iter);

                if let Some(item) = next_item {
                    return self.hand_out(item);
                }
            }
        }

        // Nothing more found, consume from lo consumer
        if let Some(lo_block) = &mut self.lo_consumer
            && let Some(item) = lo_block.next_back()
        {
            return self.hand_out(item);
        }

        None
    }
}
