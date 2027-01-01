// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Damaged ranges in an order that finds those near a key without a look at
//! every one: a tree may list many, and each of its reads asks.

use super::DamagedRange;
use crate::{SeqNo, comparator::UserComparator};
use alloc::vec::Vec;
use core::{cmp::Ordering, ops::Bound};

struct Entry<T> {
    range: DamagedRange,
    /// Where the farthest reaching range of those up to this one is.
    farthest: usize,
    beside: T,
}

/// Damaged ranges ordered by their first keys, each with a `T` beside it.
pub(crate) struct SortedRanges<T = ()>(Vec<Entry<T>>);

impl<T> SortedRanges<T> {
    pub(crate) fn new(
        ranges: impl Iterator<Item = (DamagedRange, T)>,
        comparator: &dyn UserComparator,
    ) -> Self {
        let mut entries: Vec<_> = ranges
            .map(|(range, beside)| Entry {
                range,
                farthest: 0,
                beside,
            })
            .collect();
        entries.sort_by(|a, b| comparator.compare(&a.range.start, &b.range.start));
        let mut farthest = 0;
        for at in 0..entries.len() {
            if let (Some(entry), Some(before)) = (entries.get(at), entries.get(farthest))
                && entry.range.cmp_end(&before.range, comparator) == Ordering::Greater
            {
                farthest = at;
            }
            if let Some(entry) = entries.get_mut(at) {
                entry.farthest = farthest;
            }
        }
        Self(entries)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Where each range is, ordered by where they end, the last first.
    pub(crate) fn by_end(&self, comparator: &dyn UserComparator) -> Vec<usize> {
        let mut order: Vec<_> = self.0.iter().enumerate().collect();
        order.sort_by(|(_, a), (_, b)| b.range.cmp_end(&a.range, comparator));
        order.into_iter().map(|(at, _)| at).collect()
    }

    /// The range at `at`, counted from the first to start, and what is beside
    /// it.
    pub(crate) fn get_mut(&mut self, at: usize) -> Option<(&DamagedRange, &mut T)> {
        self.0
            .get_mut(at)
            .map(|entry| (&entry.range, &mut entry.beside))
    }

    /// The ranges that may hold a key within `bounds`: every one that does,
    /// and some that do not. The last to start comes first.
    pub(crate) fn near<'a>(
        &'a self,
        bounds: (Bound<&'a [u8]>, Bound<&'a [u8]>),
        comparator: &'a dyn UserComparator,
    ) -> impl Iterator<Item = &'a DamagedRange> {
        let started = self
            .0
            .partition_point(|entry| entry.range.starts_by(bounds.1, comparator));
        self.0
            .iter()
            .take(started)
            .rev()
            .take_while(move |entry| {
                self.0
                    .get(entry.farthest)
                    .is_some_and(|farthest| farthest.range.reaches(bounds.0, comparator))
            })
            .map(|entry| &entry.range)
    }

    /// The highest seqno a lost version of `key` can have, `None` when none of
    /// its versions was lost.
    pub(crate) fn highest_lost_of(
        &self,
        key: &[u8],
        comparator: &dyn UserComparator,
    ) -> Option<SeqNo> {
        self.near((Bound::Included(key), Bound::Included(key)), comparator)
            .filter_map(|range| range.highest_lost_of(key, comparator))
            .max()
    }
}

#[cfg(test)]
mod tests;
