use super::*;
use crate::comparator::default_comparator;
use test_log::test;

fn range(start: &str, end: &str, lowest: SeqNo, highest: SeqNo) -> DamagedRange {
    DamagedRange::new(UserKey::from(start), UserKey::from(end), lowest, highest)
}

fn tombstone(start: &str, end: &str, seqno: SeqNo) -> RangeTombstone {
    RangeTombstone::new(UserKey::from(start), UserKey::from(end), seqno)
}

fn lost_of(range: &DamagedRange, key: &str) -> Option<SeqNo> {
    range.highest_lost_of(key.as_bytes(), default_comparator().as_ref())
}

/// Every key from the first through the last is lost, none outside.
#[test]
fn highest_lost_of_a_key_is_the_ranges_within_its_bounds_alone() {
    let marked = range("b", "d", 3, 9);
    assert_eq!(lost_of(&marked, "a"), None);
    assert_eq!(lost_of(&marked, "b"), Some(9));
    assert_eq!(lost_of(&marked, "c"), Some(9));
    assert_eq!(lost_of(&marked, "d"), Some(9));
    assert_eq!(lost_of(&marked, "da"), None);
}

/// Of a first key the block before still holds versions of, only those below
/// them are lost, and none when the lowest lost seqno is not below them.
#[test]
fn highest_lost_of_the_first_key_stays_below_the_versions_read_back() {
    let marked = |below| range("b", "d", 3, 9).with_start_below(below);
    assert_eq!(lost_of(&marked(10), "b"), Some(9));
    assert_eq!(lost_of(&marked(9), "b"), Some(8));
    assert_eq!(lost_of(&marked(4), "b"), Some(3));
    assert_eq!(lost_of(&marked(3), "b"), None);
    assert_eq!(lost_of(&marked(0), "b"), None);
    assert_eq!(lost_of(&marked(3), "c"), Some(9));
}

/// Bounds meet a range at their own ends only when both include the key.
#[test]
fn overlaps_respects_how_the_bounds_end() {
    let comparator = default_comparator();
    let marked = range("b", "d", 3, 9);
    let overlaps = |lo: Bound<&'static str>, hi: Bound<&'static str>| {
        marked.overlaps(
            (lo.map(str::as_bytes), hi.map(str::as_bytes)),
            comparator.as_ref(),
        )
    };
    assert!(overlaps(Bound::Unbounded, Bound::Unbounded));
    assert!(overlaps(Bound::Unbounded, Bound::Included("b")));
    assert!(!overlaps(Bound::Unbounded, Bound::Excluded("b")));
    assert!(overlaps(Bound::Included("d"), Bound::Unbounded));
    assert!(!overlaps(Bound::Excluded("d"), Bound::Unbounded));
    assert!(!overlaps(Bound::Included("e"), Bound::Unbounded));

    let open_ended = marked
        .part_before_key(&UserKey::from("d"), comparator.as_ref())
        .unwrap();
    assert_eq!(open_ended.end(), Bound::Excluded(&UserKey::from("d")));
    assert!(!open_ended.overlaps(
        (Bound::Included(b"d"), Bound::Unbounded),
        comparator.as_ref()
    ));
}

/// A range reports where it ends, and an error naming it says so.
#[test]
fn range_names_its_keys_and_seqnos_with_how_it_ends() {
    let marked = range("b", "d", 3, 9);
    assert_eq!(marked.end(), Bound::Included(&UserKey::from("d")));
    let (b, d) = (UserKey::from("b"), UserKey::from("d"));
    assert_eq!(marked.to_string(), format!("{b:?}..={d:?} at seqnos 3..=9"));
    let open_ended = marked
        .part_before_key(&d, default_comparator().as_ref())
        .unwrap();
    let named = format!("{b:?}..{d:?} at seqnos 3..=9");
    assert_eq!(open_ended.to_string(), named);
    let error = crate::Error::Damaged(open_ended.into());
    assert!(error.to_string().ends_with(&named), "{error}");
}

/// Bounds that hold no key meet no range, whatever it covers.
#[test]
fn overlaps_of_bounds_without_a_key_is_false() {
    let comparator = default_comparator();
    let marked = range("b", "d", 3, 9);
    let overlaps = |lo: Bound<&'static [u8]>, hi: Bound<&'static [u8]>| {
        marked.overlaps((lo, hi), comparator.as_ref())
    };
    assert!(overlaps(Bound::Included(b"c"), Bound::Included(b"c")));
    assert!(!overlaps(Bound::Included(b"c"), Bound::Excluded(b"c")));
    assert!(!overlaps(Bound::Excluded(b"c"), Bound::Included(b"c")));
    assert!(!overlaps(Bound::Excluded(b"c"), Bound::Excluded(b"c")));
    assert!(!overlaps(Bound::Included(b"d"), Bound::Included(b"b")));
}

/// The one key a range holds within bounds is named; where another may lie
/// between, none is.
#[test]
fn only_key_within_names_a_key_that_is_alone() {
    let comparator = default_comparator();
    let marked = range("b", "d", 3, 9);
    let only = |lo: Bound<&'static [u8]>, hi: Bound<&'static [u8]>| {
        marked
            .only_key_within((lo, hi), comparator.as_ref())
            .map(<[u8]>::to_vec)
    };
    assert_eq!(
        only(Bound::Unbounded, Bound::Included(b"b")),
        Some(b"b".to_vec())
    );
    assert_eq!(
        only(Bound::Included(b"c"), Bound::Included(b"c")),
        Some(b"c".to_vec())
    );
    assert_eq!(
        only(Bound::Included(b"d"), Bound::Unbounded),
        Some(b"d".to_vec())
    );
    assert_eq!(only(Bound::Unbounded, Bound::Unbounded), None);
    assert_eq!(only(Bound::Excluded(b"b"), Bound::Included(b"c")), None);
}

/// Cutting a range leaves the two sides without a key between them, and keeps
/// what is known of the first key only for the side that has it.
#[test]
fn parts_of_a_cut_range_cover_it_once() {
    let comparator = default_comparator();
    let marked = range("b", "f", 3, 9).with_start_below(5);
    let at = UserKey::from("d");
    let before = marked.part_before_key(&at, comparator.as_ref()).unwrap();
    let after = marked.part_from_key(&at, comparator.as_ref()).unwrap();
    assert_eq!(lost_of(&before, "b"), Some(4));
    assert_eq!(lost_of(&before, "c"), Some(9));
    assert_eq!(lost_of(&before, "d"), None);
    assert_eq!(lost_of(&after, "c"), None);
    assert_eq!(lost_of(&after, "d"), Some(9));
    assert_eq!(lost_of(&after, "f"), Some(9));

    assert_eq!(
        marked.part_before_key(&UserKey::from("b"), comparator.as_ref()),
        None
    );
    assert_eq!(
        marked.part_from_key(&UserKey::from("g"), comparator.as_ref()),
        None
    );
}

/// A tombstone clears what it covers when it is newer than everything lost,
/// and nothing when a lost version may be as new as it.
#[test]
fn not_deleted_by_a_tombstone_keeps_what_it_does_not_hide() {
    let comparator = default_comparator();
    let left = |tombstones: &[RangeTombstone]| {
        range("b", "f", 3, 9).not_deleted_by(tombstones.iter(), comparator.as_ref())
    };
    assert_eq!(left(&[tombstone("a", "z", 9)]), [range("b", "f", 3, 9)]);
    assert_eq!(left(&[tombstone("a", "z", 10)]), []);
    assert_eq!(left(&[tombstone("g", "z", 10)]), [range("b", "f", 3, 9)]);
    // Its end is not deleted.
    assert_eq!(left(&[tombstone("a", "f", 10)]), [range("f", "f", 3, 9)]);

    let parts = left(&[tombstone("c", "d", 10)]);
    let [before, after] = parts.as_slice() else {
        panic!("a range on each side of the tombstone, not {parts:?}");
    };
    assert_eq!(lost_of(before, "b"), Some(9));
    assert_eq!(lost_of(before, "c"), None);
    assert_eq!(lost_of(after, "d"), Some(9));
    assert_eq!(
        left(&[tombstone("a", "d", 10), tombstone("d", "g", 11)]),
        []
    );
}

/// The first key's lost versions end below the ones read back, so a tombstone
/// newer than them deletes the key, older than the rest of the range or not.
#[test]
fn not_deleted_by_a_tombstone_over_the_first_key_counts_its_own_versions() {
    let comparator = default_comparator();
    let left = |marked: DamagedRange, rt: RangeTombstone| {
        marked.not_deleted_by(core::iter::once(&rt), comparator.as_ref())
    };
    let marked = || range("b", "f", 3, 9).with_start_below(5);

    for (seqno, of_first) in [(4, Some(4)), (5, None), (9, None)] {
        let parts = left(marked(), tombstone("a", "z", seqno));
        let [part] = parts.as_slice() else {
            panic!("the range stays one, not {parts:?}");
        };
        assert_eq!(lost_of(part, "b"), of_first, "at {seqno}");
        assert_eq!(lost_of(part, "c"), Some(9), "at {seqno}");
        assert_eq!(lost_of(part, "f"), Some(9), "at {seqno}");
    }
    // Neither reaches the first key.
    assert_eq!(left(marked(), tombstone("c", "z", 9)), [marked()]);
    assert_eq!(left(marked(), tombstone("a", "b", 9)), [marked()]);

    // Nothing is left of a range of that key alone.
    let alone = || range("b", "b", 3, 9).with_start_below(5);
    assert_eq!(left(alone(), tombstone("a", "c", 5)), []);
    assert_eq!(left(alone(), tombstone("a", "c", 4)), [alone()]);
}

/// The row of a table with nothing but a range lies at the range's first key,
/// where the table's reads look, past every snapshot.
#[test]
fn stand_in_row_is_past_every_snapshot() {
    let row = range("b", "d", 3, 9).with_start_below(3).stand_in_row();
    assert_eq!(row.key.user_key.as_ref(), b"b");
    assert_eq!(row.key.seqno, SeqNo::MAX);
}

/// An ingested table's offset moves every seqno of a range but the one that
/// says nothing of the first key.
#[test]
fn raised_by_an_offset_moves_the_known_seqnos() {
    let raised = range("b", "d", 0, 2).raised_by(10);
    assert_eq!(raised, range("b", "d", 10, 12));
    let raised = range("b", "d", 0, 2).with_start_below(1).raised_by(10);
    assert_eq!(raised, range("b", "d", 10, 12).with_start_below(11));
}

/// Ranges come back from a section as they were written.
#[test]
fn decode_all_gives_back_what_was_encoded() {
    let comparator = default_comparator();
    let written = [
        range("b", "d", 3, 9).with_start_below(5),
        range("d", "g", 0, SeqNo::MAX - 1)
            .part_before_key(&UserKey::from("g"), comparator.as_ref())
            .unwrap(),
        range("", "", 0, 0),
    ];
    let mut bytes = Vec::new();
    for range in &written {
        range.encode_into(&mut bytes).unwrap();
    }
    assert_eq!(
        DamagedRange::decode_all(&bytes, 0, comparator.as_ref()).unwrap(),
        written
    );
}

/// A table is read at its seqnos raised by its base: one that leaves the seqno
/// space there is refused, and the mark for no bound of the first key is none.
#[test]
fn decode_all_refuses_a_seqno_past_the_seqno_space() {
    let comparator = default_comparator();
    let decoded = |range: &DamagedRange, offset: SeqNo| {
        let mut bytes = Vec::new();
        range.encode_into(&mut bytes).unwrap();
        DamagedRange::decode_all(&bytes, offset, comparator.as_ref())
    };
    let unbounded = range("b", "d", 3, 9);
    assert!(decoded(&unbounded, SeqNo::MAX - 9).is_ok());
    assert!(matches!(
        decoded(&unbounded, SeqNo::MAX - 8),
        Err(crate::Error::InvalidHeader(_))
    ));
    let bounded = range("b", "d", 3, 9).with_start_below(20);
    assert!(decoded(&bounded, SeqNo::MAX - 20).is_ok());
    assert!(matches!(
        decoded(&bounded, SeqNo::MAX - 19),
        Err(crate::Error::InvalidHeader(_))
    ));
}

/// The room set aside for the parts of a range is enough for those any of the
/// tombstones leave.
#[test]
fn room_of_parts_covers_what_any_of_the_tombstones_leave() {
    let comparator = default_comparator();
    let marked = range("b", "yyyy", 3, 9);
    let tombstones = [
        tombstone("a", "bb", 10),
        tombstone("cccccc", "d", 11),
        tombstone("e", "ffffff", 12),
        tombstone("eee", "g", 9),
        tombstone("z", "zz", 13),
    ];
    let size = |ranges: &[DamagedRange]| -> usize {
        ranges
            .iter()
            .map(|range| range.start().len() + range.end_key().len())
            .sum()
    };
    let room = marked.room_of_parts(tombstones.iter(), comparator.as_ref());
    // Itself, and one for each that is newer and meets it.
    assert_eq!(room.len(), 4);
    for chosen in 0..1u32 << tombstones.len() {
        let chosen = tombstones
            .iter()
            .enumerate()
            .filter(|(at, _)| chosen & (1 << at) != 0)
            .map(|(_, rt)| rt);
        let parts = marked.clone().not_deleted_by(chosen, comparator.as_ref());
        assert!(parts.len() <= room.len(), "{parts:?}");
        assert!(size(&parts) <= size(&room), "{parts:?}");
    }
}

/// A section that is empty, cut anywhere, carries an unknown flag or bounds
/// out of order is refused, never read as fewer ranges.
#[test]
fn decode_all_refuses_a_malformed_section() {
    let comparator = default_comparator();
    let refused = |bytes: &[u8]| {
        matches!(
            DamagedRange::decode_all(bytes, 0, comparator.as_ref()),
            Err(crate::Error::InvalidHeader(_))
        )
    };
    let encoded = |range: &DamagedRange| {
        let mut bytes = Vec::new();
        range.encode_into(&mut bytes).unwrap();
        bytes
    };
    let whole = encoded(&range("b", "d", 3, 9));
    for cut in 0..whole.len() {
        assert!(refused(whole.get(..cut).unwrap()), "cut to {cut} bytes");
    }
    let mut unknown_flag = whole;
    // The flags follow the two keys of one byte each.
    *unknown_flag.get_mut(6).unwrap() |= 0x80;
    assert!(refused(&unknown_flag));
    assert!(refused(&encoded(&range("d", "b", 3, 9))));
    assert!(refused(&encoded(&range("b", "d", 9, 3))));

    // One key, not included: a range of nothing.
    let mut nothing = encoded(&range("b", "b", 3, 9));
    *nothing.get_mut(6).unwrap() = 0;
    assert!(refused(&nothing));
}

/// A key longer than the format can say is an error, not a cut key.
#[test]
fn encode_into_refuses_a_key_too_long_for_its_length() {
    let long = "k".repeat(usize::from(u16::MAX) + 1);
    let result = range("b", &long, 3, 9).encode_into(&mut Vec::new());
    assert!(matches!(result, Err(crate::Error::Io(_))), "{result:?}");
}

/// A sweep over keys in order answers as asking each range does, overlapping
/// ranges and one inside another included.
#[test]
fn damage_sweep_answers_as_the_ranges_do() {
    let ranges = vec![
        range("d", "e", 1, 20),
        range("b", "h", 3, 9),
        range("h", "h", 1, 4).with_start_below(3),
        range("k", "m", 2, 6),
    ];
    let mut sweep = DamageSweep::new(ranges.clone(), default_comparator());
    for key in ["a", "b", "b", "c", "d", "e", "ea", "h", "i", "k", "m", "n"] {
        let expected = ranges.iter().filter_map(|range| lost_of(range, key)).max();
        assert_eq!(sweep.highest_lost_of(key.as_bytes()), expected, "{key}");
    }
}
