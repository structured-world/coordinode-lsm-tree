use super::*;
use crate::{UserKey, comparator::default_comparator};
use test_log::test;

fn key(i: u32) -> UserKey {
    UserKey::from(format!("{i:02}"))
}

/// Ranges that nest, overlap, touch and stand apart, in no order, each with a
/// seqno of its own.
fn ranges() -> Vec<DamagedRange> {
    [
        (30, 32),
        (2, 20),
        (4, 5),
        (8, 9),
        (9, 12),
        (25, 25),
        (4, 40),
    ]
    .into_iter()
    .zip(1..)
    .map(|((from, to), seqno)| DamagedRange::new(key(from), key(to), seqno, seqno))
    .collect()
}

/// Whatever is asked, the ranges found are those a look at each one finds, a
/// long one that starts far before the key among them.
#[test]
fn near_misses_no_range_that_overlaps() {
    let comparator = default_comparator();
    let comparator = comparator.as_ref();
    // The last range covers most others: the index is asked with and without.
    for all in [ranges(), ranges().into_iter().take(6).collect()] {
        let sorted = SortedRanges::new(all.iter().map(|r| (r.clone(), ())), comparator);
        let mut asked = 0;
        for (lo, hi) in (0..45).flat_map(|lo| (lo..45).map(move |hi| (key(lo), key(hi)))) {
            for from in [
                Bound::Included(&*lo),
                Bound::Excluded(&*lo),
                Bound::Unbounded,
            ] {
                for to in [
                    Bound::Included(&*hi),
                    Bound::Excluded(&*hi),
                    Bound::Unbounded,
                ] {
                    let mut found: Vec<_> = sorted
                        .near((from, to), comparator)
                        .filter(|range| range.overlaps((from, to), comparator))
                        .map(DamagedRange::lowest_seqno)
                        .collect();
                    found.sort_unstable();
                    let expected: Vec<_> = all
                        .iter()
                        .filter(|range| range.overlaps((from, to), comparator))
                        .map(DamagedRange::lowest_seqno)
                        .collect();
                    assert_eq!(found, expected, "{from:?}..{to:?}");
                    asked += 1;
                }
            }
            let expected = all
                .iter()
                .filter_map(|range| range.highest_lost_of(&lo, comparator))
                .max();
            assert_eq!(sorted.highest_lost_of(&lo, comparator), expected);
        }
        assert!(asked > 9_000);
    }
}

/// A key past every range that starts before it is told so without a look at
/// them: only those a farther one reaches over are met.
#[test]
fn near_stops_where_no_range_before_reaches() {
    let comparator = default_comparator();
    let comparator = comparator.as_ref();
    let apart = (0..40).map(|i| (DamagedRange::new(key(i * 2), key(i * 2), 1, 1), ()));
    let sorted = SortedRanges::new(apart, comparator);
    let met = |i: u32| {
        let key = key(i);
        let bounds = (Bound::Included(&*key), Bound::Included(&*key));
        sorted.near(bounds, comparator).count()
    };
    assert_eq!(met(61), 0);
    assert_eq!(met(62), 1);
}

#[test]
fn by_end_orders_from_the_last_end() {
    let comparator = default_comparator();
    let comparator = comparator.as_ref();
    let mut sorted = SortedRanges::new(ranges().into_iter().map(|r| (r, ())), comparator);
    let ends: Vec<_> = sorted
        .by_end(comparator)
        .into_iter()
        .filter_map(|at| Some(sorted.get_mut(at)?.0.end_key().clone()))
        .collect();
    assert_eq!(ends, [40, 32, 25, 20, 12, 9, 5].map(key));
}
