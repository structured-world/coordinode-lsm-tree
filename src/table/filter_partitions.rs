// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! The partition index of a partitioned filter, decoded once when the table
//! opens: each partition's last key and its handle, in key order. A point
//! read or a prefix scan finds its partition by a binary search over keys at
//! hand rather than by parsing the index block, as both did on every call.

use super::{BlockHandle, IndexBlock};
use crate::comparator::{DefaultUserComparator, SharedComparator, UserComparator};
use alloc::vec::Vec;

/// A partitioned filter's partitions, each as its last key and its handle.
#[derive(Debug)]
pub(crate) struct FilterPartitions {
    /// The partitions' last keys, one after another.
    keys: Vec<u8>,
    /// Where each partition's last key ends in `keys`.
    ends: Vec<u32>,
    handles: Vec<BlockHandle>,
}

impl FilterPartitions {
    /// Decodes every entry of `index`. An entry that does not decode, which
    /// the block's iterator ends at as it ends past the last one, fails it:
    /// the count of entries decoded falls short of the trailer's.
    pub(crate) fn decode(index: &IndexBlock, comparator: SharedComparator) -> crate::Result<Self> {
        let count = index.len();
        let mut keys = Vec::new();
        // Grown from the entries decoded, never reserved from the trailer's
        // count: a damaged count could ask for tens of gigabytes before the
        // check below sees that the block holds fewer entries.
        let mut ends = Vec::new();
        let mut handles = Vec::new();
        let bytes: &[u8] = index.as_slice();
        for item in index.iter(comparator) {
            // The key's bytes are copied straight from the block, its shared
            // prefix first: no owned key is built only to be copied and dropped.
            if let Some(prefix) = &item.prefix {
                let shared = bytes
                    .get(prefix.0..prefix.1)
                    .ok_or(crate::Error::InvalidTrailer)?;
                keys.extend_from_slice(shared);
            }
            let rest = bytes
                .get(item.end_key.0..item.end_key.1)
                .ok_or(crate::Error::InvalidTrailer)?;
            keys.extend_from_slice(rest);
            ends.push(u32::try_from(keys.len()).map_err(|_| crate::Error::InvalidTrailer)?);
            handles.push(BlockHandle::new(item.offset, item.size).with_row_group(item.row_group));
        }
        if handles.len() != count {
            return Err(crate::Error::InvalidTrailer);
        }
        Ok(Self {
            keys,
            ends,
            handles,
        })
    }

    /// How many partitions there are.
    pub(crate) fn len(&self) -> usize {
        self.handles.len()
    }

    /// The last key of partition `at`.
    pub(crate) fn end_key(&self, at: usize) -> Option<&[u8]> {
        let end = *self.ends.get(at)? as usize;
        let start = match at.checked_sub(1) {
            Some(before) => *self.ends.get(before)? as usize,
            None => 0,
        };
        self.keys.get(start..end)
    }

    /// The handle of partition `at`.
    pub(crate) fn handle(&self, at: usize) -> Option<BlockHandle> {
        self.handles.get(at).copied()
    }

    /// Every partition's handle, in key order.
    pub(crate) fn handles(&self) -> &[BlockHandle] {
        &self.handles
    }

    /// The first partition whose last key is at or past `key`: the one that
    /// holds `key` if any does, or [`Self::len`] when `key` sorts past them
    /// all.
    pub(crate) fn seek(&self, key: &[u8], comparator: &dyn UserComparator) -> usize {
        // Asked once for the search, in place of a call for every comparison.
        if comparator.is_lexicographic() {
            self.search(key, &DefaultUserComparator)
        } else {
            self.search(key, comparator)
        }
    }

    /// The search of [`Self::seek`].
    #[inline]
    fn search<C: UserComparator + ?Sized>(&self, key: &[u8], comparator: &C) -> usize {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let middle = low + (high - low) / 2;
            let below = self
                .end_key(middle)
                .is_some_and(|end| comparator.compare(end, key) == core::cmp::Ordering::Less);
            if below {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
}

#[cfg(test)]
mod tests;
