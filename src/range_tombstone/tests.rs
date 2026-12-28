use super::*;

fn rt(start: &[u8], end: &[u8], seqno: SeqNo) -> RangeTombstone {
    RangeTombstone::new(UserKey::from(start), UserKey::from(end), seqno)
}

#[test]
fn contains_key_inclusive_start() {
    let t = rt(b"b", b"d", 10);
    assert!(t.contains_key(b"b"));
}

#[test]
fn contains_key_exclusive_end() {
    let t = rt(b"b", b"d", 10);
    assert!(!t.contains_key(b"d"));
}

#[test]
fn contains_key_middle() {
    let t = rt(b"b", b"d", 10);
    assert!(t.contains_key(b"c"));
}

#[test]
fn contains_key_before_start() {
    let t = rt(b"b", b"d", 10);
    assert!(!t.contains_key(b"a"));
}

#[test]
fn not_visible_at_equal() {
    // Exclusive boundary: tombstone@10 is NOT visible at read_seqno=10
    let t = rt(b"a", b"z", 10);
    assert!(!t.visible_at(10));
}

#[test]
fn visible_at_higher() {
    let t = rt(b"a", b"z", 10);
    assert!(t.visible_at(20));
}

#[test]
fn not_visible_at_lower() {
    let t = rt(b"a", b"z", 10);
    assert!(!t.visible_at(9));
}

#[test]
fn should_suppress_yes() {
    let t = rt(b"b", b"d", 10);
    // read_seqno=11 (exclusive: tombstone@10 visible at 11)
    assert!(t.should_suppress(b"c", 5, 11));
}

#[test]
fn should_suppress_no_at_equal_seqno() {
    let t = rt(b"b", b"d", 10);
    // read_seqno=10: tombstone@10 NOT visible (exclusive boundary)
    assert!(!t.should_suppress(b"c", 5, 10));
}

#[test]
fn should_suppress_no_newer_kv() {
    let t = rt(b"b", b"d", 10);
    assert!(!t.should_suppress(b"c", 15, 20));
}

#[test]
fn should_suppress_no_not_visible() {
    let t = rt(b"b", b"d", 10);
    assert!(!t.should_suppress(b"c", 5, 9));
}

#[test]
fn should_suppress_no_outside_range() {
    let t = rt(b"b", b"d", 10);
    assert!(!t.should_suppress(b"e", 5, 11));
}

#[test]
fn ordering_by_start_asc() {
    let a = rt(b"a", b"z", 10);
    let b = rt(b"b", b"z", 10);
    assert!(a < b);
}

#[test]
fn ordering_by_seqno_desc() {
    let a = rt(b"a", b"z", 20);
    let b = rt(b"a", b"z", 10);
    assert!(a < b); // higher seqno comes first
}

#[test]
fn ordering_by_end_asc_tiebreaker() {
    let a = rt(b"a", b"m", 10);
    let b = rt(b"a", b"z", 10);
    assert!(a < b);
}

#[test]
fn intersect_overlap() {
    let t = rt(b"b", b"y", 10);
    let clipped = t.intersect_opt(b"d", b"g").unwrap();
    assert_eq!(clipped.start.as_ref(), b"d");
    assert_eq!(clipped.end.as_ref(), b"g");
    assert_eq!(clipped.seqno, 10);
}

#[test]
fn intersect_no_overlap() {
    let t = rt(b"b", b"d", 10);
    assert!(t.intersect_opt(b"e", b"g").is_none());
}

#[test]
fn intersect_partial_left() {
    let t = rt(b"b", b"f", 10);
    let clipped = t.intersect_opt(b"a", b"d").unwrap();
    assert_eq!(clipped.start.as_ref(), b"b");
    assert_eq!(clipped.end.as_ref(), b"d");
}

#[test]
fn intersect_partial_right() {
    let t = rt(b"b", b"f", 10);
    let clipped = t.intersect_opt(b"d", b"z").unwrap();
    assert_eq!(clipped.start.as_ref(), b"d");
    assert_eq!(clipped.end.as_ref(), b"f");
}

#[test]
fn fully_covers_yes() {
    let t = rt(b"a", b"z", 10);
    assert!(t.fully_covers(b"b", b"y"));
}

#[test]
fn fully_covers_exact_start() {
    let t = rt(b"a", b"z", 10);
    assert!(t.fully_covers(b"a", b"y"));
}

#[test]
fn fully_covers_no_end_equal() {
    let t = rt(b"a", b"z", 10);
    assert!(!t.fully_covers(b"a", b"z"));
}

#[test]
fn fully_covers_no_start_before() {
    let t = rt(b"b", b"z", 10);
    assert!(!t.fully_covers(b"a", b"y"));
}

#[test]
fn covering_rt_covers_table() {
    let crt = CoveringRt {
        start: UserKey::from(b"a" as &[u8]),
        end: UserKey::from(b"z" as &[u8]),
        seqno: 100,
    };
    assert!(crt.covers_table(b"b", b"y", 50));
}

#[test]
fn covering_rt_no_cover_seqno_too_low() {
    let crt = CoveringRt {
        start: UserKey::from(b"a" as &[u8]),
        end: UserKey::from(b"z" as &[u8]),
        seqno: 50,
    };
    assert!(!crt.covers_table(b"b", b"y", 100));
}

/// Lookups in a table's tombstones answer as a look at every one of them does,
/// for tombstones apart, nested, overlapping, sharing a start or an end, at
/// every key, floor and snapshot. Guards against a walk that stops before a
/// tombstone that still reaches the key.
#[test]
fn table_tombstones_lookup_over_any_layout_matches_a_look_at_every_one() {
    let comparator = crate::comparator::DefaultUserComparator;
    // Every layout of three tombstones over five positions, each order of
    // seqnos.
    let spans: Vec<(u8, u8)> = (0..5)
        .flat_map(|start| (start + 1..=5).map(move |end| (start, end)))
        .collect();
    for a in &spans {
        for b in &spans {
            for c in &spans {
                for seqnos in [[1, 2, 3], [3, 2, 1], [2, 3, 1], [2, 1, 2]] {
                    let all: Vec<_> = [a, b, c]
                        .into_iter()
                        .zip(seqnos)
                        .map(|(&(start, end), seqno)| rt(&[start], &[end], seqno))
                        .collect();
                    let table = TableTombstones::new(all.clone(), &comparator);
                    for key in 0..=5 {
                        for read_seqno in 1..=4 {
                            for floor in 0..=3 {
                                let expected = all
                                    .iter()
                                    .filter(|rt| rt.should_suppress(&[key], floor, read_seqno))
                                    .map(|rt| rt.seqno)
                                    .max();
                                let case = || format!("{all:?} key {key} {floor}..{read_seqno}");
                                assert_eq!(
                                    table.newest_over(&[key], Some(floor), read_seqno, &comparator),
                                    expected,
                                    "{}",
                                    case()
                                );
                                assert_eq!(
                                    table.hides(&[key], floor, read_seqno, &comparator),
                                    expected.is_some(),
                                    "{}",
                                    case()
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Compares bytes and counts the comparisons.
#[derive(Default)]
struct Counting(core::sync::atomic::AtomicUsize);

impl UserComparator for Counting {
    fn name(&self) -> &'static str {
        "counting"
    }

    fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
        self.0.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        a.cmp(b)
    }
}

/// A key no tombstone holds is answered by a search, not by a look at every
/// tombstone that starts before it, also under a wide one that ended before
/// the key. Guards a point read against a table of many deletions.
#[test]
fn table_tombstones_lookup_of_a_key_in_a_gap_does_not_walk_the_list() {
    let mut all: Vec<_> = (0_u32..4_096)
        .map(|i| rt(&(i * 4).to_be_bytes(), &(i * 4 + 1).to_be_bytes(), 9))
        .collect();
    all.push(rt(&1_u32.to_be_bytes(), &8_000_u32.to_be_bytes(), 9));
    let comparator = Counting::default();
    let table = TableTombstones::new(all, &comparator);

    let key = (4_000_u32 * 4 + 2).to_be_bytes();
    comparator.0.store(0, core::sync::atomic::Ordering::Relaxed);
    assert!(!table.hides(&key, 1, 10, &comparator));
    assert_eq!(table.newest_over(&key, None, 10, &comparator), None);
    let compared = comparator.0.load(core::sync::atomic::Ordering::Relaxed);
    assert!(compared < 64, "{compared} comparisons over 4097 tombstones");
}

/// No bound is compared with the key twice in one lookup. A point read asks
/// every table that holds tombstones, so with few of them in each a repeated
/// comparison is a noticeable part of the read.
#[test]
fn table_tombstones_lookup_over_few_compares_each_bound_once() {
    let comparator = Counting::default();
    let compared_by = |all: Vec<RangeTombstone>, key: u8, expected: bool| {
        let table = TableTombstones::new(all, &comparator);
        comparator.0.store(0, core::sync::atomic::Ordering::Relaxed);
        assert_eq!(table.hides(&[key], 1, 10, &comparator), expected);
        comparator.0.load(core::sync::atomic::Ordering::Relaxed)
    };

    // Its start and its end.
    assert_eq!(compared_by(vec![rt(&[1], &[5], 9)], 3, true), 2);
    // In the gap between two: both starts and both ends.
    let gap = vec![rt(&[1], &[2], 9), rt(&[5], &[6], 9)];
    assert_eq!(compared_by(gap, 3, false), 4);
}

/// The tombstones near a range are all of those over it, for every layout of
/// three and every kind of bound. Guards against a search that leaves out one
/// reaching into the range from before it, which would bring its rows back.
#[cfg(feature = "columnar")]
#[test]
fn table_tombstones_near_any_range_leaves_out_none_over_it() {
    use core::ops::Bound;

    let comparator = crate::comparator::DefaultUserComparator;
    let spans: Vec<(u8, u8)> = (0..5)
        .flat_map(|start| (start + 1..=5).map(move |end| (start, end)))
        .collect();
    let kinds = |at: u8| {
        let key = UserKey::from([at]);
        [Bound::Included(key.clone()), Bound::Excluded(key)]
    };
    let mut ranges = Vec::new();
    for lo in (0..=5).flat_map(kinds).chain([Bound::Unbounded]) {
        for hi in (0..=5).flat_map(kinds).chain([Bound::Unbounded]) {
            ranges.push((lo.clone(), hi));
        }
    }
    for a in &spans {
        for b in &spans {
            for c in &spans {
                let table = TableTombstones::new(
                    [a, b, c]
                        .into_iter()
                        .map(|&(start, end)| rt(&[start], &[end], 1))
                        .collect(),
                    &comparator,
                );
                for range in &ranges {
                    let over = |all: &[RangeTombstone]| -> Vec<RangeTombstone> {
                        all.iter()
                            .filter(|rt| {
                                crate::range::range_tombstone_overlaps_bounds(
                                    rt,
                                    range,
                                    &comparator,
                                )
                            })
                            .cloned()
                            .collect()
                    };
                    assert_eq!(
                        over(
                            table
                                .as_slice()
                                .get(table.near(range, &comparator))
                                .unwrap_or_default()
                        ),
                        over(table.as_slice()),
                        "{:?} over {range:?}",
                        table.as_slice()
                    );
                }
            }
        }
    }
}

/// A scan of a narrow range finds its tombstones by a search. It asks every
/// table with tombstones, also those far from the range, so a look at each one
/// would make a short scan pay for every deletion in the tree.
#[cfg(feature = "columnar")]
#[test]
fn table_tombstones_near_a_narrow_range_does_not_walk_the_list() {
    use core::ops::Bound;

    let all: Vec<_> = (0_u32..4_096)
        .map(|i| rt(&(i * 4).to_be_bytes(), &(i * 4 + 1).to_be_bytes(), 9))
        .collect();
    let comparator = Counting::default();
    let table = TableTombstones::new(all, &comparator);

    let at = |key: u32| UserKey::from(key.to_be_bytes());
    comparator.0.store(0, core::sync::atomic::Ordering::Relaxed);
    let near = table.near(
        &(Bound::Included(at(8_000)), Bound::Excluded(at(8_008))),
        &comparator,
    );
    assert_eq!(near.len(), 2);
    let compared = comparator.0.load(core::sync::atomic::Ordering::Relaxed);
    assert!(compared < 32, "{compared} comparisons over 4096 tombstones");
}

#[test]
fn upper_bound_exclusive_appends_zero() {
    let key = b"hello";
    let result = upper_bound_exclusive(key).unwrap();
    assert_eq!(result.as_ref(), b"hello\x00");
}

#[test]
fn upper_bound_exclusive_max_length_non_max_key_has_successor() {
    let key = vec![0xAA; usize::from(u16::MAX)];
    let successor = upper_bound_exclusive(&key).expect("non-max key should have successor");
    assert!(key.as_slice() < successor.as_ref());
    assert!(u16::try_from(successor.len()).is_ok());
}

#[test]
fn upper_bound_exclusive_true_max_returns_none() {
    let key = vec![0xFF; usize::from(u16::MAX)];
    assert!(upper_bound_exclusive(&key).is_none());
}
