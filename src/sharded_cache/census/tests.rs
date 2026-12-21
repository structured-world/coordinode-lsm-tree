// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::*;

/// A weight lands in the bucket of its bit length, and one past the last
/// bucket's range stays in the last.
#[test]
fn a_refused_weight_is_bucketed_by_its_bit_length() {
    assert_eq!(bucket(0), 0);
    assert_eq!(bucket(1), 1);
    assert_eq!(bucket(4095), 12);
    assert_eq!(bucket(4096), 13);
    assert_eq!(bucket(u64::MAX), CENSUS_BUCKETS - 1);
}

/// Kept entries count as offered only; refused ones as offered and refused,
/// with their weight and size bucket.
#[test]
fn a_census_counts_kept_entries_apart_from_refused_ones() {
    let tally = Tally::default();
    tally.offered(100, true);
    tally.offered(300, true);
    tally.offered(4096, false);
    let census = tally.census(1024, 0, Vec::new());
    assert_eq!(census.offered, 3);
    assert_eq!(census.offered_bytes, 4496);
    assert_eq!(census.refused, 1);
    assert_eq!(census.refused_bytes, 4096);
    assert_eq!(census.refused_sizes[13], 1);
    assert_eq!(census.refused_sizes.iter().sum::<u64>(), 1);
    assert!((census.refused_ratio() - 1.0 / 3.0).abs() < 1e-9);
    assert!((census.refused_bytes_ratio() - 4096.0 / 4496.0).abs() < 1e-9);
}

/// An empty cache reports no refusals and no skew, rather than dividing by 0.
#[test]
fn an_empty_census_reports_zero_ratios() {
    let census = Tally::default().census(1024, 0, vec![0, 0]);
    assert_eq!(census.refused_ratio(), 0.0);
    assert_eq!(census.refused_bytes_ratio(), 0.0);
    assert_eq!(census.occupancy_skew(), 0.0);
}

/// The skew is the fullest shard over the mean: an even spread is 1.
#[test]
fn occupancy_skew_is_the_fullest_shard_over_the_mean() {
    let even = Tally::default().census(1024, 0, vec![100, 100, 100, 100]);
    assert!((even.occupancy_skew() - 1.0).abs() < 1e-9);
    let uneven = Tally::default().census(1024, 0, vec![300, 100, 0, 0]);
    assert!((uneven.occupancy_skew() - 3.0).abs() < 1e-9);
}
