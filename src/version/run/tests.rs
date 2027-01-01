use super::*;
use test_log::test;

use crate::comparator::DefaultUserComparator;

#[derive(Clone, Debug)]
struct FakeTable {
    id: u64,
    key_range: KeyRange,
    tombstones: bool,
    damaged: bool,
}

impl Ranged for FakeTable {
    fn key_range(&self) -> &KeyRange {
        &self.key_range
    }
}

impl HoldsRanges for FakeTable {
    fn holds_range_tombstones(&self) -> bool {
        self.tombstones
    }

    fn holds_damaged_ranges(&self) -> bool {
        self.damaged
    }
}

fn s(id: u64, min: &str, max: &str) -> FakeTable {
    FakeTable {
        id,
        key_range: KeyRange::new((min.as_bytes().into(), max.as_bytes().into())),
        tombstones: false,
        damaged: false,
    }
}

/// A table like [`s`] that holds a range tombstone.
fn with_tombstone(id: u64, min: &str, max: &str) -> FakeTable {
    FakeTable {
        tombstones: true,
        ..s(id, min, max)
    }
}

/// A run of `items` as given, empty or not.
fn run(items: Vec<FakeTable>) -> Run<FakeTable> {
    Run {
        items,
        range_tombstones: OnceBool::new(),
        damaged_ranges: OnceBool::new(),
    }
}

/// The run answers whether an item holds a damaged range, and every change of
/// its items asks again rather than serving the cached answer.
#[test]
fn run_holds_damaged_ranges_follows_its_items() {
    let mut run = run(vec![s(0, "a", "d")]);
    assert!(!run.holds_damaged_ranges());

    run.push_lexicographic(FakeTable {
        damaged: true,
        ..s(1, "e", "j")
    });
    assert!(run.holds_damaged_ranges(), "after a push");
    assert!(run.clone().holds_damaged_ranges(), "in a copy");

    run.retain(|t| t.id != 1);
    assert!(!run.holds_damaged_ranges(), "after a retain");
}

/// The run answers whether an item holds a range tombstone, and every change
/// of its items asks again rather than serving the cached answer.
#[test]
fn run_holds_range_tombstones_follows_its_items() {
    let mut run = run(vec![s(0, "a", "d"), s(1, "e", "j")]);
    assert!(!run.holds_range_tombstones());

    run.push_lexicographic(with_tombstone(2, "k", "o"));
    assert!(run.holds_range_tombstones(), "after a push");

    run.retain(|t| t.id != 2);
    assert!(!run.holds_range_tombstones(), "after a retain");

    run.extend(vec![with_tombstone(3, "p", "z")]);
    assert!(run.holds_range_tombstones(), "after an extend");

    run.remove(2);
    assert!(!run.holds_range_tombstones(), "after a remove");

    run.insert_sorted_cmp(with_tombstone(4, "p", "z"), &DefaultUserComparator);
    assert!(run.holds_range_tombstones(), "after an insert");

    for table in run.inner_mut() {
        table.tombstones = false;
    }
    assert!(!run.holds_range_tombstones(), "after a change in place");

    let clone = run.clone();
    assert!(
        !clone.holds_range_tombstones(),
        "a clone asks its own items"
    );
}

/// A run prints as its items alone: the cached answer is not part of what
/// the run is, so a run that was asked and one that was not print the same.
#[test]
fn run_debug_shows_its_items_not_the_cache() {
    let items = vec![s(0, "a", "d"), with_tombstone(1, "e", "j")];
    let expected = format!("Run({items:?})");
    let asked = run(items.clone());
    assert!(asked.holds_range_tombstones());
    assert_eq!(expected, format!("{asked:?}"));
    assert_eq!(expected, format!("{:?}", run(items)));
}

/// Reverse comparator for testing non-lexicographic ordering.
struct ReverseCmp;

impl UserComparator for ReverseCmp {
    fn name(&self) -> &'static str {
        "reverse"
    }

    fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
        b.cmp(a)
    }
}

#[test]
fn run_aggregate_key_range() {
    let items = vec![
        s(0, "a", "d"),
        s(1, "e", "j"),
        s(2, "k", "o"),
        s(3, "p", "z"),
    ];
    let run = run(items);

    assert_eq!(
        KeyRange::new((b"a".into(), b"z".into())),
        run.aggregate_key_range(),
    );
}

#[test]
fn run_point_lookup() {
    let items = vec![
        s(0, "a", "d"),
        s(1, "e", "j"),
        s(2, "k", "o"),
        s(3, "p", "z"),
    ];
    let run = run(items);

    assert_eq!(0, run.get_for_key(b"a").unwrap().id);
    assert_eq!(0, run.get_for_key(b"aaa").unwrap().id);
    assert_eq!(0, run.get_for_key(b"b").unwrap().id);
    assert_eq!(0, run.get_for_key(b"c").unwrap().id);
    assert_eq!(0, run.get_for_key(b"d").unwrap().id);
    assert_eq!(1, run.get_for_key(b"e").unwrap().id);
    assert_eq!(1, run.get_for_key(b"j").unwrap().id);
    assert_eq!(2, run.get_for_key(b"k").unwrap().id);
    assert_eq!(2, run.get_for_key(b"o").unwrap().id);
    assert_eq!(3, run.get_for_key(b"p").unwrap().id);
    assert_eq!(3, run.get_for_key(b"z").unwrap().id);
    assert!(run.get_for_key(b"zzz").is_none());
}

/// A run ordered by a comparator of its own is searched by it, and one that
/// says it orders as bytes do is searched without a call for each comparison.
#[test]
fn a_run_is_searched_in_the_order_its_comparator_says() {
    struct Bytes;
    impl UserComparator for Bytes {
        fn name(&self) -> &'static str {
            "bytes"
        }
        fn compare(&self, _: &[u8], _: &[u8]) -> core::cmp::Ordering {
            panic!("compared as bytes")
        }
        fn is_lexicographic(&self) -> bool {
            true
        }
    }

    let descending = run(vec![s(0, "z", "p"), s(1, "o", "k"), s(2, "j", "e")]);
    let ascending = run(vec![s(0, "a", "d"), s(1, "e", "j"), s(2, "p", "z")]);
    let reverse: &dyn UserComparator = &ReverseCmp;
    let bytes: &dyn UserComparator = &Bytes;
    for (key, index, from) in [
        ("z", Some(0), 0),
        ("m", Some(1), 1),
        ("e", Some(2), 2),
        ("a", None, 3),
    ] {
        assert_eq!(
            descending.index_for_key_cmp(key.as_bytes(), reverse),
            index,
            "{key}"
        );
        assert_eq!(
            descending.seek_from(key.as_bytes(), 0, 1, reverse),
            from,
            "{key}"
        );
    }
    for (key, index, from) in [
        ("a", Some(0), 0),
        ("j", Some(1), 1),
        ("m", None, 2),
        ("zz", None, 3),
    ] {
        assert_eq!(
            ascending.index_for_key_cmp(key.as_bytes(), bytes),
            index,
            "{key}"
        );
        assert_eq!(
            ascending.seek_from(key.as_bytes(), 0, 1, bytes),
            from,
            "{key}"
        );
    }
}

/// A run of `n` tables, table `i` holding the keys from `10 * i` to
/// `10 * i + 5`, so there is a gap behind each.
fn run_with_gaps(n: u64) -> Run<FakeTable> {
    run((0..n)
        .map(|i| s(i, &format!("{:06}", 10 * i), &format!("{:06}", 10 * i + 5)))
        .collect())
}

/// Seeking on from any place before a key finds the table a search of the
/// whole run finds, whatever the stride: in a table, on its last key, in the
/// gap behind it and past the last table.
#[test]
fn seek_from_any_place_before_the_key_finds_the_first_table_not_ending_before_it() {
    let run = run_with_gaps(23);
    for key in 0..240 {
        let bytes = format!("{key:06}");
        let expected = (0..23).filter(|i| 10 * i + 5 < key).count();
        for from in 0..=expected {
            for stride in [0, 1, 2, 7, 23, 100] {
                assert_eq!(
                    expected,
                    run.seek_from(bytes.as_bytes(), from, stride, &DefaultUserComparator),
                    "key {key} from {from} by {stride}",
                );
            }
        }
    }
}

/// Keys in order are found in the comparisons the method promises, spread
/// over the run or crowded at one end of it, and in fewer than a search of the
/// whole run for each takes.
#[test]
fn seek_from_for_keys_in_order_compares_less_than_a_search_for_each() {
    use core::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    struct Counting(AtomicUsize);
    impl UserComparator for Counting {
        fn name(&self) -> &'static str {
            "counting"
        }
        fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
            self.0.fetch_add(1, Relaxed);
            a.cmp(b)
        }
    }

    const TABLES: usize = 1024;
    const KEYS: usize = 64;
    let run = run_with_gaps(TABLES as u64);
    let spread: Vec<usize> = (0..KEYS).map(|i| i * TABLES / KEYS).collect();
    let at_the_front: Vec<usize> = (0..KEYS).collect();
    let at_the_back: Vec<usize> = (TABLES - KEYS..TABLES).collect();
    for tables in [spread, at_the_front, at_the_back] {
        let counting = Counting(AtomicUsize::new(0));
        let mut from = 0;
        for &table in &tables {
            let key = format!("{:06}", 10 * table);
            let pos = run.seek_from(key.as_bytes(), from, TABLES / KEYS, &counting);
            assert_eq!(table, pos);
            from = pos + 1;
        }
        // Per key: log2 of the stride, one step that ends the walk, and what
        // doubling adds, which is below two a key over the whole run.
        let most = KEYS * ((TABLES / KEYS).ilog2() as usize + 3);
        let taken = counting.0.load(Relaxed);
        assert!(taken <= most, "{taken} comparisons, at most {most}");
        assert!(taken < KEYS * TABLES.ilog2() as usize);
    }
}

#[test]
fn run_range_culling() {
    let items = vec![
        s(0, "a", "d"),
        s(1, "e", "j"),
        s(2, "k", "o"),
        s(3, "p", "z"),
    ];
    let run = run(items);

    assert_eq!(Some((0, 3)), run.range_overlap_indexes::<&[u8], _>(&..));
    assert_eq!(
        Some((0, 0)),
        run.range_overlap_indexes(&(b"a" as &[u8]..=b"a"))
    );
    assert_eq!(
        Some((0, 0)),
        run.range_overlap_indexes(&(b"a" as &[u8]..=b"b"))
    );
    assert_eq!(
        Some((0, 0)),
        run.range_overlap_indexes(&(b"a" as &[u8]..=b"d"))
    );
    assert_eq!(
        Some((0, 0)),
        run.range_overlap_indexes(&(b"d" as &[u8]..=b"d"))
    );
    assert_eq!(
        Some((0, 0)),
        run.range_overlap_indexes(&(b"a" as &[u8]..b"d"))
    );
    assert_eq!(
        Some((0, 1)),
        run.range_overlap_indexes(&(b"a" as &[u8]..=b"g"))
    );
    assert_eq!(
        Some((1, 1)),
        run.range_overlap_indexes(&(b"j" as &[u8]..=b"j"))
    );
    assert_eq!(
        Some((0, 3)),
        run.range_overlap_indexes(&(b"a" as &[u8]..=b"z"))
    );
    assert_eq!(
        Some((3, 3)),
        run.range_overlap_indexes(&(b"z" as &[u8]..=b"zzz"))
    );
    assert_eq!(Some((3, 3)), run.range_overlap_indexes(&(b"z" as &[u8]..)));
    assert!(
        run.range_overlap_indexes(&(b"zzz" as &[u8]..=b"zzzzzzz"))
            .is_none()
    );
}

#[test]
fn run_range_contained() {
    use crate::TableId;

    let items = vec![
        s(0, "a", "d"),
        s(1, "e", "j"),
        s(2, "k", "o"),
        s(3, "p", "z"),
    ];
    let run = run(items);

    assert_eq!(
        &[] as &[TableId],
        &*run
            .get_contained(&KeyRange::new((b"a".into(), b"a".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0],
        &*run
            .get_contained(&KeyRange::new((b"a".into(), b"d".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0, 1],
        &*run
            .get_contained(&KeyRange::new((b"a".into(), b"j".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0, 1],
        &*run
            .get_contained(&KeyRange::new((b"a".into(), b"k".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0, 1],
        &*run
            .get_contained(&KeyRange::new((b"a".into(), b"l".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0, 1, 2, 3],
        &*run
            .get_contained(&KeyRange::new((b"a".into(), b"z".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );
}

#[test]
fn run_range_contained_cmp_reverse() {
    use crate::TableId;
    use crate::comparator::UserComparator;

    struct ReverseCmp;
    impl UserComparator for ReverseCmp {
        fn name(&self) -> &'static str {
            "reverse"
        }
        fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
            b.cmp(a)
        }
    }

    // Reverse comparator: tables store (comparator_min, comparator_max).
    // In reverse order "z" < "p" < "o" < ... < "a", so key ranges are
    // (z,p), (o,k), (j,e), (d,a) — matching production SST metadata.
    let items = vec![
        s(0, "z", "p"),
        s(1, "o", "k"),
        s(2, "j", "e"),
        s(3, "d", "a"),
    ];
    let run = run(items);
    let cmp = ReverseCmp;

    // Full range contains all
    assert_eq!(
        &[0, 1, 2, 3],
        &*run
            .get_contained_cmp(&KeyRange::new((b"z".into(), b"a".into())), &cmp)
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    // Partial: z..k contains tables 0 and 1
    assert_eq!(
        &[0, 1],
        &*run
            .get_contained_cmp(&KeyRange::new((b"z".into(), b"k".into())), &cmp)
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    // Exact match: single table
    assert_eq!(
        &[2 as TableId],
        &*run
            .get_contained_cmp(&KeyRange::new((b"j".into(), b"e".into())), &cmp)
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    // No table fully contained
    assert_eq!(
        &[] as &[TableId],
        &*run
            .get_contained_cmp(&KeyRange::new((b"z".into(), b"z".into())), &cmp)
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );
}

#[test]
fn run_range_overlaps() {
    let items = vec![
        s(0, "a", "d"),
        s(1, "e", "j"),
        s(2, "k", "o"),
        s(3, "p", "z"),
    ];
    let run = run(items);

    assert_eq!(
        &[0],
        &*run
            .get_overlapping(&KeyRange::new((b"a".into(), b"a".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0],
        &*run
            .get_overlapping(&KeyRange::new((b"d".into(), b"d".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0],
        &*run
            .get_overlapping(&KeyRange::new((b"a".into(), b"d".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0, 1],
        &*run
            .get_overlapping(&KeyRange::new((b"a".into(), b"f".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[0, 1, 2, 3],
        &*run
            .get_overlapping(&KeyRange::new((b"a".into(), b"zzz".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );

    assert_eq!(
        &[] as &[u64],
        &*run
            .get_overlapping(&KeyRange::new((b"zzz".into(), b"zzzz".into())))
            .iter()
            .map(|x| x.id)
            .collect::<Vec<_>>(),
    );
}

#[test]
fn push_lexicographic_sorts_by_min_key() {
    let mut run = Run::new(vec![s(0, "e", "j")]).unwrap();

    // Insert a table whose min key is lexicographically before "e"
    run.push_lexicographic(s(1, "a", "d"));
    assert_eq!(1, run[0].id); // "a" sorts first
    assert_eq!(0, run[1].id); // "e" sorts second
}

#[test]
fn push_cmp_sorts_by_comparator() {
    let mut run = Run::new(vec![s(0, "a", "d")]).unwrap();

    // With default (lexicographic) comparator, "e" > "a" → appended after
    run.push_cmp(s(1, "e", "j"), &DefaultUserComparator);
    assert_eq!(0, run[0].id);
    assert_eq!(1, run[1].id);

    // With reverse comparator, "k" is "smaller" than "e" → sorted before
    let mut rev_run = Run::new(vec![s(0, "e", "j")]).unwrap();
    rev_run.push_cmp(s(1, "k", "o"), &ReverseCmp);
    // Reverse order: k > e lexicographically, but ReverseCmp reverses → k < e
    assert_eq!(1, rev_run[0].id); // "k" sorts first in reverse
    assert_eq!(0, rev_run[1].id); // "e" sorts second in reverse
}

#[test]
fn get_overlapping_cmp_reverse() {
    // With reverse comparator, SST key ranges store (comparator-min, comparator-max).
    // Reverse comparator-min is the lexicographic max, so min > max lexicographically.
    // Run sorted by comparator-min: z, o, j, d (descending lexicographic).
    let items = vec![
        s(3, "z", "p"),
        s(2, "o", "k"),
        s(1, "j", "e"),
        s(0, "d", "a"),
    ];
    let run = run(items);

    let result = run
        .get_overlapping_cmp(&KeyRange::new((b"j".into(), b"j".into())), &ReverseCmp)
        .iter()
        .map(|x| x.id)
        .collect::<Vec<_>>();
    assert_eq!(&[1], &*result);

    let result = run
        .get_overlapping_cmp(&KeyRange::new((b"o".into(), b"e".into())), &ReverseCmp)
        .iter()
        .map(|x| x.id)
        .collect::<Vec<_>>();
    assert_eq!(&[2, 1], &*result);
}

#[test]
fn range_overlap_indexes_cmp_reverse() {
    let items = vec![
        s(3, "z", "p"),
        s(2, "o", "k"),
        s(1, "j", "e"),
        s(0, "d", "a"),
    ];
    let run = run(items);
    let cmp = ReverseCmp;

    assert_eq!(
        Some((0, 3)),
        run.range_overlap_indexes_cmp::<&[u8], _, _>(&.., &cmp)
    );

    // Inclusive range covering one table (z..=p in reverse = first table)
    assert_eq!(
        Some((0, 0)),
        run.range_overlap_indexes_cmp(&(b"z" as &[u8]..=b"p"), &cmp)
    );

    // Inclusive range covering two tables (z..=k)
    assert_eq!(
        Some((0, 1)),
        run.range_overlap_indexes_cmp(&(b"z" as &[u8]..=b"k"), &cmp)
    );

    // Out of range (beyond last table in reverse order)
    assert!(
        run.range_overlap_indexes_cmp(&(b"\x00" as &[u8]..=b"\x00"), &cmp)
            .is_none()
    );

    // Exclusive start bound: skip first table (z..p), start from second (o..k)
    let bounds_excl_start: (Bound<&[u8]>, Bound<&[u8]>) =
        (Bound::Excluded(b"p"), Bound::Included(b"a"));
    assert_eq!(
        Some((1, 3)),
        run.range_overlap_indexes_cmp::<&[u8], _, _>(&bounds_excl_start, &cmp)
    );

    // Exclusive end bound: include first table only
    let bounds_excl_end: (Bound<&[u8]>, Bound<&[u8]>) =
        (Bound::Included(b"z"), Bound::Excluded(b"o"));
    assert_eq!(
        Some((0, 0)),
        run.range_overlap_indexes_cmp::<&[u8], _, _>(&bounds_excl_end, &cmp)
    );

    // Semi-open range (start..): Included start, Unbounded end
    assert_eq!(
        Some((2, 3)),
        run.range_overlap_indexes_cmp(&(b"j" as &[u8]..), &cmp)
    );
}

#[test]
fn get_for_key_cmp_reverse() {
    let items = vec![
        s(3, "z", "p"),
        s(2, "o", "k"),
        s(1, "j", "e"),
        s(0, "d", "a"),
    ];
    let run = run(items);
    let cmp = ReverseCmp;

    assert_eq!(3, run.get_for_key_cmp(b"z", &cmp).unwrap().id);
    assert_eq!(3, run.get_for_key_cmp(b"p", &cmp).unwrap().id);
    assert_eq!(2, run.get_for_key_cmp(b"k", &cmp).unwrap().id);
    assert_eq!(1, run.get_for_key_cmp(b"e", &cmp).unwrap().id);
    assert_eq!(0, run.get_for_key_cmp(b"a", &cmp).unwrap().id);
    assert!(run.get_for_key_cmp(b"\x00", &cmp).is_none());
}
