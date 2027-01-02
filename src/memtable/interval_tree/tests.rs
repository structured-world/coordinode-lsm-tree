use super::*;

fn rt(start: &[u8], end: &[u8], seqno: SeqNo) -> RangeTombstone {
    RangeTombstone::new(UserKey::from(start), UserKey::from(end), seqno)
}

/// `for_each_containing` visits every tombstone holding the key, whatever its
/// seqno, and none that ends at it (the end is exclusive) or starts past it.
#[test]
fn for_each_containing_visits_the_tombstones_holding_the_key() {
    let mut tree = IntervalTree::new();
    for tombstone in [
        rt(b"a", b"f", 10),
        rt(b"d", b"m", 20),
        rt(b"b", b"e", 1),
        rt(b"e", b"z", 5),
        rt(b"p", b"z", 7),
    ] {
        tree.insert(tombstone);
    }

    let mut seqnos = Vec::new();
    tree.for_each_containing(b"e", |rt| seqnos.push(rt.seqno));
    seqnos.sort_unstable();
    assert_eq!(
        seqnos,
        [5, 10, 20],
        "[b, e) ends at the key, [p, z) starts past it"
    );

    let mut visited = 0;
    tree.for_each_containing(b"0", |_| visited += 1);
    assert_eq!(visited, 0, "a key before every tombstone is held by none");
}

#[test]
fn empty_tree_no_suppression() {
    let tree = IntervalTree::new();
    assert!(!tree.query_suppression(b"key", 5, 100));
}

#[test]
fn single_tombstone_suppresses() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"b", b"y", 10));
    assert!(tree.query_suppression(b"c", 5, 100));
}

#[test]
fn single_tombstone_no_suppress_newer_kv() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"b", b"y", 10));
    assert!(!tree.query_suppression(b"c", 15, 100));
}

#[test]
fn single_tombstone_exclusive_end() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"b", b"y", 10));
    assert!(!tree.query_suppression(b"y", 5, 100));
}

#[test]
fn single_tombstone_before_start() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"b", b"y", 10));
    assert!(!tree.query_suppression(b"a", 5, 100));
}

#[test]
fn tombstone_not_visible() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"b", b"y", 10));
    assert!(!tree.query_suppression(b"c", 5, 9));
}

#[test]
fn multiple_tombstones() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"a", b"f", 10));
    tree.insert(rt(b"d", b"m", 20));
    tree.insert(rt(b"p", b"z", 5));

    assert!(tree.query_suppression(b"e", 15, 100));
    assert!(tree.query_suppression(b"e", 5, 100));
    assert!(!tree.query_suppression(b"e", 25, 100));

    assert!(tree.query_suppression(b"q", 3, 100));
    assert!(!tree.query_suppression(b"q", 10, 100));
}

#[test]
fn covering_rt_found() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"a", b"z", 50));
    tree.insert(rt(b"c", b"g", 10));

    let crt = tree.query_covering_rt_for_range(b"b", b"y", 100);
    assert!(crt.is_some());
    let crt = crt.unwrap();
    assert_eq!(crt.seqno, 50);
}

#[test]
fn covering_rt_not_found_partial() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"c", b"g", 10));

    let crt = tree.query_covering_rt_for_range(b"b", b"y", 100);
    assert!(crt.is_none());
}

#[test]
fn covering_rt_highest_seqno() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"a", b"z", 50));
    tree.insert(rt(b"a", b"z", 100));

    let crt = tree.query_covering_rt_for_range(b"b", b"y", 200);
    assert!(crt.is_some());
    assert_eq!(crt.unwrap().seqno, 100);
}

#[test]
fn iter_sorted_empty() {
    let tree = IntervalTree::new();
    assert_eq!(tree.iter_sorted(), Vec::new());
}

#[test]
fn iter_sorted_multiple() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"d", b"f", 10));
    tree.insert(rt(b"a", b"c", 20));
    tree.insert(rt(b"m", b"z", 5));

    let sorted = tree.iter_sorted();
    assert_eq!(sorted.len(), 3);
    assert_eq!(sorted[0].start.as_ref(), b"a");
    assert_eq!(sorted[1].start.as_ref(), b"d");
    assert_eq!(sorted[2].start.as_ref(), b"m");
}

/// Over every window of small bounds and seqnos, inverted ones included, the
/// walk hands out what a look at each tombstone keeps, in order, and the walk
/// one step at a time the same. A subtree left out wrongly would lose a
/// deletion, and bring deleted rows back.
#[test]
fn for_each_in_any_window_matches_a_look_at_each_tombstone() {
    use core::ops::Bound::{Excluded, Included, Unbounded};

    let mut tree = IntervalTree::new();
    // Overlapping spans of several lengths, seqnos out of step with the keys,
    // and starts shared by tombstones of different seqnos and ends.
    for i in 0_u8..40 {
        let start = i.wrapping_mul(7) % 10;
        let end = start + 1 + i % 4;
        tree.insert(rt(&[start], &[end], u64::from(i.wrapping_mul(13) % 8)));
    }
    let all = tree.iter_sorted();
    let comparator = crate::comparator::default_comparator();

    let keys: Vec<[u8; 1]> = (0..14).map(|key| [key]).collect();
    let bounds: Vec<core::ops::Bound<&[u8]>> = core::iter::once(Unbounded)
        .chain(
            keys.iter()
                .flat_map(|key| [Included(key.as_slice()), Excluded(key.as_slice())]),
        )
        .collect();
    let seqnos = [(0, SeqNo::MAX), (0, 3), (3, 5), (7, 7), (8, 20), (5, 3)];

    for &lo in &bounds {
        for &hi in &bounds {
            for (from, last) in seqnos {
                let window = Window {
                    lo,
                    hi,
                    from,
                    last,
                    comparator: comparator.as_ref(),
                };
                let expected: Vec<_> = all
                    .iter()
                    .filter(|tombstone| window.meets_tombstone(tombstone))
                    .cloned()
                    .collect();

                let mut walked = Vec::new();
                tree.for_each_in(&window, |tombstone| walked.push(tombstone.clone()));
                assert_eq!(walked, expected, "{lo:?} to {hi:?} at {from} to {last}");

                let stepped: Vec<_> = core::iter::successors(tree.next_in(None, &window), |met| {
                    tree.next_in(Some(met), &window)
                })
                .collect();
                assert_eq!(stepped, expected, "{lo:?} to {hi:?} at {from} to {last}");
            }
        }
    }
}

/// A narrow window over many tombstones looks at few of them, and the first
/// step of a wide one no further than the first: the cost of a read does not
/// grow with the deletions elsewhere in the memtable.
#[test]
fn for_each_in_narrow_window_looks_at_few_tombstones() {
    use core::ops::Bound;
    use core::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    struct Counting(AtomicUsize);

    impl crate::comparator::UserComparator for Counting {
        fn name(&self) -> &'static str {
            "counting"
        }

        fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
            self.0.fetch_add(1, Relaxed);
            a.cmp(b)
        }
    }

    let key = |i: u32| i.to_be_bytes();
    let mut tree = IntervalTree::new();
    for i in 0..4_096 {
        tree.insert(rt(&key(i * 2), &key(i * 2 + 1), u64::from(i)));
    }

    let counting = Counting(AtomicUsize::new(0));
    let (lo, hi) = (key(4_000), key(4_004));
    let narrow = Window {
        lo: Bound::Included(&lo),
        hi: Bound::Excluded(&hi),
        from: 0,
        last: SeqNo::MAX,
        comparator: &counting,
    };
    let mut met = Vec::new();
    tree.for_each_in(&narrow, |tombstone| met.push(tombstone.seqno));
    assert_eq!(met, [2_000, 2_001]);
    let compared = counting.0.swap(0, Relaxed);
    assert!(compared < 100, "{compared} comparisons for 2 of 4096");

    let wide = Window {
        lo: Bound::Included(&[]),
        hi: Bound::Unbounded,
        ..narrow
    };
    assert_eq!(tree.next_in(None, &wide).unwrap().seqno, 0);
    let compared = counting.0.load(Relaxed);
    assert!(compared < 100, "{compared} comparisons for the first");
}

#[test]
fn avl_balance_maintained() {
    let mut tree = IntervalTree::new();
    for i in 0u8..20 {
        let s = vec![i];
        let e = vec![i + 1];
        tree.insert(rt(&s, &e, u64::from(i)));
    }
    assert_eq!(tree.len(), 20);
    if let Some(ref root) = tree.root {
        assert!(root.height <= 6, "AVL height too large: {}", root.height);
    }
}

#[test]
fn seqno_pruning() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"a", b"z", 100));
    tree.insert(rt(b"b", b"y", 200));

    assert!(!tree.query_suppression(b"c", 5, 50));
}

#[test]
fn max_end_pruning() {
    let mut tree = IntervalTree::new();
    tree.insert(rt(b"a", b"c", 10));
    tree.insert(rt(b"b", b"d", 10));

    assert!(!tree.query_suppression(b"e", 5, 100));
}
