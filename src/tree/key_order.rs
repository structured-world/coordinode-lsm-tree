// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The key order of a batch, found once for the whole read: every level then
//! takes its keys in order and each of them once, so a table is chosen, an
//! index walked and a block opened for a stretch of keys rather than for one.
//!
//! Under byte order the keys themselves are compared only where the numbers
//! made of their first differing bytes are equal: the sort moves and compares
//! integers, and never reads a key through its pointer.

use crate::comparator::UserComparator;
use crate::table::util::longest_shared_prefix_length;
use alloc::vec::Vec;
use core::cmp::Ordering;

/// A key a batch asks again: it is read once, for the first of its places, so
/// of several keys that fail the batch reports the one it asked first.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Twin {
    /// The place in the batch that is not read.
    pub(super) idx: usize,
    /// The place of the equal key that is.
    pub(super) read_as: usize,
}

/// A key being sorted: the eight bytes after what all share, as a number.
#[derive(Clone, Copy)]
struct Headed {
    head: u64,
    key: (usize, u64),
}

/// Sorts `batch` (indices into `keys` with their filter hashes) under
/// `comparator` and leaves each key in it once, returning the keys asked
/// again. A batch already in order costs one comparison a key.
pub(super) fn sort_unique<K: AsRef<[u8]>>(
    batch: &mut Vec<(usize, u64)>,
    keys: &[K],
    comparator: &dyn UserComparator,
) -> Vec<Twin> {
    let key = |idx: usize| keys.get(idx).map_or(&[][..], AsRef::as_ref);
    if batch.is_sorted_by(|a, b| comparator.compare(key(a.0), key(b.0)) == Ordering::Less) {
        return Vec::new();
    }
    let mut twins = Vec::new();
    if !comparator.is_lexicographic() {
        batch.sort_unstable_by(|a, b| {
            comparator
                .compare(key(a.0), key(b.0))
                .then_with(|| a.0.cmp(&b.0))
        });
        batch.dedup_by(|again, kept| {
            let equal = key(again.0) == key(kept.0);
            if equal {
                twins.push(Twin {
                    idx: again.0,
                    read_as: kept.0,
                });
            }
            equal
        });
        return twins;
    }

    let mut headed: Vec<Headed> = batch.iter().map(|&key| Headed { head: 0, key }).collect();
    // As an introsort bounds its depth: past it the comparison sort's own
    // bound holds, whatever the keys.
    sort_by_heads(&mut headed, &key, None, batch.len().ilog2());
    batch.clear();
    let mut last: Option<Headed> = None;
    for item in headed {
        // Keys of one stretch of equal heads lie together, and only they can
        // be equal; a head is of its stretch's own depth, so unequal ones say
        // nothing across stretches but that the keys differ there or before.
        if let Some(last) = last
            && last.head == item.head
            && key(last.key.0) == key(item.key.0)
        {
            twins.push(Twin {
                idx: item.key.0,
                read_as: last.key.0,
            });
            continue;
        }
        batch.push(item.key);
        last = Some(item);
    }
    twins
}

/// Sorts `items` in byte order by the eight bytes after the prefix all of
/// them share, and each stretch left equal by the bytes after it, down to
/// `depth` times. `past` is the shared length the caller sorted at.
fn sort_by_heads<'k>(
    items: &mut [Headed],
    key: &impl Fn(usize) -> &'k [u8],
    past: Option<usize>,
    depth: u32,
) {
    let first = items.first().map_or(&[][..], |item| key(item.key.0));
    let mut shared = first.len();
    for item in items.iter().skip(1) {
        // Only what is still shared is looked at, so an early difference
        // makes the rest of the pass cheap.
        let head = first.get(..shared).unwrap_or(first);
        shared = longest_shared_prefix_length(head, key(item.key.0));
    }
    // No byte gained: the keys differ in their length alone, which the zeros
    // a short key's head is filled with do not tell.
    if past == Some(shared) || depth == 0 {
        // Every key with an equal one ends up here, as no head tells them.
        items.sort_unstable_by(|a, b| {
            key(a.key.0)
                .cmp(key(b.key.0))
                .then_with(|| a.key.0.cmp(&b.key.0))
        });
        return;
    }
    for item in &mut *items {
        item.head = head_at(key(item.key.0), shared);
    }
    items.sort_unstable_by_key(|item| item.head);
    for equal in items.chunk_by_mut(|a, b| a.head == b.head) {
        if equal.len() > 1 {
            sort_by_heads(equal, key, Some(shared), depth - 1);
        }
    }
}

/// The eight bytes of `key` from `at` as a number that orders as they do, the
/// ones past its end zero.
fn head_at(key: &[u8], at: usize) -> u64 {
    let tail = key.get(at..).unwrap_or_default();
    if let Some(head) = tail.first_chunk::<8>() {
        return u64::from_be_bytes(*head);
    }
    let mut head = [0; 8];
    for (to, from) in head.iter_mut().zip(tail) {
        *to = *from;
    }
    u64::from_be_bytes(head)
}

#[cfg(test)]
mod tests;
