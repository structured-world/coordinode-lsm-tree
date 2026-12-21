// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What a cache did with the entries offered to it: kept or refused, how heavy
//! the refused ones were, and how full each shard is.
//!
//! Compiled under `metrics` only. A hit counts nowhere: an insert, which comes
//! after a miss and its read, adds to atomics no lookup touches.

use alloc::vec::Vec;
use core::sync::atomic::Ordering::Relaxed;
// `core` has no 64-bit atomics on targets without them (thumbv7em); the
// portable one falls back to a lock there and is the native one elsewhere.
use portable_atomic::AtomicU64;

/// Buckets of the [`AdmissionCensus::refused_sizes`] histogram.
pub const CENSUS_BUCKETS: usize = 32;

/// The bucket of `value`: its bit length, so bucket `n` holds values below
/// `2^n` and at least `2^(n-1)`. The last bucket takes everything above.
fn bucket(value: u64) -> usize {
    (value.bit_width() as usize).min(CENSUS_BUCKETS - 1)
}

/// The counts of one cache, added to by its inserts.
#[derive(Default)]
pub(super) struct Tally {
    offered: AtomicU64,
    offered_bytes: AtomicU64,
    refused: AtomicU64,
    refused_bytes: AtomicU64,
    refused_sizes: [AtomicU64; CENSUS_BUCKETS],
}

impl Tally {
    /// Counts an entry of `weight` offered to the cache, and refused unless
    /// it was `kept`.
    #[expect(
        clippy::indexing_slicing,
        reason = "bucket() is below CENSUS_BUCKETS, the array's length"
    )]
    pub(super) fn offered(&self, weight: u64, kept: bool) {
        self.offered.fetch_add(1, Relaxed);
        self.offered_bytes.fetch_add(weight, Relaxed);
        if !kept {
            self.refused.fetch_add(1, Relaxed);
            self.refused_bytes.fetch_add(weight, Relaxed);
            self.refused_sizes[bucket(weight)].fetch_add(1, Relaxed);
        }
    }

    /// The census so far; the shards' contents are the caller's.
    pub(super) fn census(
        &self,
        shard_capacity: u64,
        large_bytes: u64,
        shards: Vec<u64>,
    ) -> AdmissionCensus {
        let mut refused_sizes = [0; CENSUS_BUCKETS];
        for (total, count) in refused_sizes.iter_mut().zip(&self.refused_sizes) {
            *total = count.load(Relaxed);
        }
        AdmissionCensus {
            offered: self.offered.load(Relaxed),
            offered_bytes: self.offered_bytes.load(Relaxed),
            refused: self.refused.load(Relaxed),
            refused_bytes: self.refused_bytes.load(Relaxed),
            refused_sizes,
            shard_capacity,
            large_bytes,
            shards,
        }
    }
}

/// What a [`Cache`](crate::Cache) did with the entries offered to it since it
/// was created, from [`Cache::admission_census`](crate::Cache::admission_census).
///
/// An entry is refused when the cache does not hold it after the insert: too
/// heavy for it, a large entry (heavier than half a shard) it has no room
/// for, or one its own insert's eviction takes out again. Entries a caller
/// did not build because they would be too heavy count as offered and
/// refused. An entry the admission policy leaves to its second miss, and
/// one a caller that does not wait drops for a shard's lock taken, is not
/// offered: the cache was not asked to hold it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionCensus {
    /// Entries offered.
    pub offered: u64,
    /// Their weight.
    pub offered_bytes: u64,
    /// Entries refused.
    pub refused: u64,
    /// Their weight.
    pub refused_bytes: u64,
    /// Refused entries by weight in bytes, by bit length: bucket `n` counts
    /// weights below `2^n` and at least `2^(n-1)`, the last bucket everything
    /// above.
    pub refused_sizes: [u64; CENSUS_BUCKETS],
    /// What one shard holds of its own: an entry heavier than half of it is
    /// kept as a large one.
    pub shard_capacity: u64,
    /// The weight of the large entries resident.
    pub large_bytes: u64,
    /// Each shard's resident weight, large entries aside.
    pub shards: Vec<u64>,
}

impl AdmissionCensus {
    /// The share of the entries offered that were refused.
    #[must_use]
    #[expect(
        clippy::cast_precision_loss,
        reason = "a ratio for a report: counts past 2^52 lose digits it does not show"
    )]
    pub fn refused_ratio(&self) -> f64 {
        if self.offered == 0 {
            return 0.0;
        }
        self.refused as f64 / self.offered as f64
    }

    /// The share of the bytes offered that were refused.
    #[must_use]
    #[expect(
        clippy::cast_precision_loss,
        reason = "a ratio for a report: counts past 2^52 lose digits it does not show"
    )]
    pub fn refused_bytes_ratio(&self) -> f64 {
        if self.offered_bytes == 0 {
            return 0.0;
        }
        self.refused_bytes as f64 / self.offered_bytes as f64
    }

    /// The fullest shard over the mean of all of them: 1 is an even spread,
    /// 0 an empty cache.
    #[must_use]
    #[expect(
        clippy::cast_precision_loss,
        reason = "a ratio for a report: counts past 2^52 lose digits it does not show"
    )]
    pub fn occupancy_skew(&self) -> f64 {
        let total: u64 = self.shards.iter().sum();
        match self.shards.iter().max() {
            Some(&fullest) if total > 0 => fullest as f64 * self.shards.len() as f64 / total as f64,
            _ => 0.0,
        }
    }
}

#[cfg(test)]
mod tests;
