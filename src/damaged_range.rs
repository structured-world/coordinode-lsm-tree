// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The keys a compaction could not read back: what a damaged block may have
//! held, recorded so that a read of it fails instead of answering with an
//! older version or with nothing.

use crate::{
    InternalValue, SeqNo, UserKey,
    comparator::{SharedComparator, UserComparator},
    range_tombstone::RangeTombstone,
};
use alloc::vec::Vec;
use core::{cmp::Ordering, ops::Bound};

pub(crate) mod scan;
pub(crate) mod sorted;

/// A range of keys whose versions within a range of seqnos were lost to
/// damage.
///
/// Which of the keys held a version, and what it was, is not known: a read of
/// any of them that would have to answer with one of those versions, or with
/// something older, fails with [`Error::Damaged`](crate::Error::Damaged).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DamagedRange {
    start: UserKey,
    /// Versions of `start` itself at or above this seqno were read back from
    /// the block before the damaged one, so only those below it are lost.
    start_below: SeqNo,
    end: UserKey,
    end_included: bool,
    lowest: SeqNo,
    highest: SeqNo,
}

const END_INCLUDED: u8 = 1;

impl DamagedRange {
    /// The keys from `start` through `end`, whose lost versions have seqnos
    /// from `lowest` through `highest`.
    pub(crate) fn new(start: UserKey, end: UserKey, lowest: SeqNo, highest: SeqNo) -> Self {
        Self {
            start,
            start_below: SeqNo::MAX,
            end,
            end_included: true,
            lowest,
            highest,
        }
    }

    /// Of the first key only the versions below `seqno` are lost.
    #[must_use]
    pub(crate) fn with_start_below(mut self, seqno: SeqNo) -> Self {
        self.start_below = seqno;
        self
    }

    /// The range with `highest`, no lower than the lowest, as the highest seqno
    /// a lost version can have.
    #[must_use]
    pub(crate) fn with_highest(mut self, highest: SeqNo) -> Self {
        self.highest = highest;
        self
    }

    /// The first key of the range.
    #[must_use]
    pub fn start(&self) -> &UserKey {
        &self.start
    }

    /// Where the range ends: at its last key, or before a key that is no
    /// longer part of it.
    #[must_use]
    pub fn end(&self) -> Bound<&UserKey> {
        if self.end_included {
            Bound::Included(&self.end)
        } else {
            Bound::Excluded(&self.end)
        }
    }

    /// The key the range ends at or before.
    pub(crate) fn end_key(&self) -> &UserKey {
        &self.end
    }

    /// The lowest seqno a lost version can have.
    #[must_use]
    pub fn lowest_seqno(&self) -> SeqNo {
        self.lowest
    }

    /// The highest seqno a lost version can have.
    #[must_use]
    pub fn highest_seqno(&self) -> SeqNo {
        self.highest
    }

    /// Whether the range ends before `key`.
    pub(crate) fn ends_before(&self, key: &[u8], comparator: &dyn UserComparator) -> bool {
        match comparator.compare(&self.end, key) {
            Ordering::Less => true,
            Ordering::Equal => !self.end_included,
            Ordering::Greater => false,
        }
    }

    /// The highest seqno a lost version of `key` can have, `None` when none of
    /// its versions was lost.
    pub(crate) fn highest_lost_of(
        &self,
        key: &[u8],
        comparator: &dyn UserComparator,
    ) -> Option<SeqNo> {
        match comparator.compare(key, &self.start) {
            Ordering::Less => return None,
            Ordering::Equal => {
                // Lost are those from `lowest` up to, not at, `start_below`.
                if self.start_below <= self.lowest {
                    return None;
                }
                if self.start_below <= self.highest {
                    // Above `lowest`, so above zero.
                    return Some(self.start_below - 1);
                }
            }
            Ordering::Greater => {}
        }
        (!self.ends_before(key, comparator)).then_some(self.highest)
    }

    /// Whether the range holds a key within `bounds`.
    pub(crate) fn overlaps(
        &self,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        comparator: &dyn UserComparator,
    ) -> bool {
        if let (
            Bound::Included(lo) | Bound::Excluded(lo),
            Bound::Included(hi) | Bound::Excluded(hi),
        ) = bounds
        {
            let holds_no_key = match comparator.compare(lo, hi) {
                Ordering::Less => false,
                Ordering::Equal => !matches!(bounds, (Bound::Included(_), Bound::Included(_))),
                Ordering::Greater => true,
            };
            if holds_no_key {
                return false;
            }
        }
        self.starts_by(bounds.1, comparator) && self.reaches(bounds.0, comparator)
    }

    /// Whether the range starts before what `to` bounds ends.
    fn starts_by(&self, to: Bound<&[u8]>, comparator: &dyn UserComparator) -> bool {
        match to {
            Bound::Included(hi) => comparator.compare(&self.start, hi) != Ordering::Greater,
            Bound::Excluded(hi) => comparator.compare(&self.start, hi) == Ordering::Less,
            Bound::Unbounded => true,
        }
    }

    /// Whether the range ends past where what `from` bounds starts.
    fn reaches(&self, from: Bound<&[u8]>, comparator: &dyn UserComparator) -> bool {
        match from {
            Bound::Included(lo) => !self.ends_before(lo, comparator),
            Bound::Excluded(lo) => comparator.compare(&self.end, lo) == Ordering::Greater,
            Bound::Unbounded => true,
        }
    }

    /// The one key the range holds within `bounds`, `None` when more may lie
    /// between its ends there. The range overlaps `bounds`.
    pub(crate) fn only_key_within<'k>(
        &'k self,
        bounds: (Bound<&'k [u8]>, Bound<&'k [u8]>),
        comparator: &dyn UserComparator,
    ) -> Option<&'k [u8]> {
        let first: &[u8] = match bounds.0 {
            Bound::Included(lo) if comparator.compare(lo, &self.start) == Ordering::Greater => lo,
            Bound::Excluded(lo) if comparator.compare(lo, &self.start) != Ordering::Less => {
                return None;
            }
            _ => &self.start,
        };
        let ends_at_first = |last: &[u8]| comparator.compare(last, first) == Ordering::Equal;
        ((self.end_included && ends_at_first(&self.end))
            || matches!(bounds.1, Bound::Included(hi) if ends_at_first(hi)))
        .then_some(first)
    }

    /// Orders ranges by where they end.
    pub(crate) fn cmp_end(&self, other: &Self, comparator: &dyn UserComparator) -> Ordering {
        comparator
            .compare(&self.end, &other.end)
            .then(self.end_included.cmp(&other.end_included))
    }

    /// The one row of a table that lists the range and has no other, at a seqno
    /// no snapshot reaches: the first key may have been read back and lie in
    /// another table, on any level, which this one must not hide.
    pub(crate) fn stand_in_row(&self) -> InternalValue {
        InternalValue::new_weak_tombstone(self.start.clone(), SeqNo::MAX)
    }

    /// The part of the range at or past `from`.
    pub(crate) fn part_from_key(
        &self,
        from: &UserKey,
        comparator: &dyn UserComparator,
    ) -> Option<Self> {
        if self.ends_before(from, comparator) {
            return None;
        }
        let mut part = self.clone();
        if comparator.compare(&self.start, from) == Ordering::Less {
            part.start = from.clone();
            part.start_below = SeqNo::MAX;
        }
        Some(part)
    }

    /// The part of the range before `before`.
    pub(crate) fn part_before_key(
        &self,
        before: &UserKey,
        comparator: &dyn UserComparator,
    ) -> Option<Self> {
        if comparator.compare(&self.start, before) != Ordering::Less {
            return None;
        }
        let mut part = self.clone();
        if comparator.compare(&self.end, before) != Ordering::Less {
            part.end = before.clone();
            part.end_included = false;
        }
        Some(part)
    }

    /// Whether `part` is the range or was cut out of it.
    pub(crate) fn has_part(&self, part: &Self, comparator: &dyn UserComparator) -> bool {
        (self.lowest, self.highest) == (part.lowest, part.highest)
            && comparator.compare(&self.start, &part.start) != Ordering::Greater
            && part.cmp_end(self, comparator) != Ordering::Greater
    }

    /// The range with its seqnos raised by `offset`, that of the ingested
    /// table holding it.
    #[must_use]
    pub(crate) fn raised_by(mut self, offset: SeqNo) -> Self {
        // None of the sums overflows: `decode_all` refused the table else.
        self.lowest += offset;
        self.highest += offset;
        if self.start_below != SeqNo::MAX {
            self.start_below += offset;
        }
        self
    }

    /// Extends the range over `next`, the damaged block right after it.
    pub(crate) fn extend_over(&mut self, next: Self) {
        self.end = next.end;
        self.end_included = next.end_included;
        self.lowest = self.lowest.min(next.lowest);
        self.highest = self.highest.max(next.highest);
    }

    /// The parts of the range no tombstone of `tombstones` deletes: one newer
    /// than every lost version hides whatever they were. Of the first key those
    /// are the ones below the versions read back, so one no newer than the rest
    /// of the range may still delete that key.
    pub(crate) fn not_deleted_by<'t>(
        self,
        tombstones: impl Iterator<Item = &'t RangeTombstone>,
        comparator: &dyn UserComparator,
    ) -> Vec<Self> {
        let highest = self.highest;
        let mut parts = alloc::vec![self];
        for rt in tombstones {
            if rt.seqno <= highest {
                parts.retain_mut(|part| {
                    let below = part.start_below;
                    let deletes_start = part.lowest < below
                        && below <= rt.seqno
                        && rt.contains_key_with(&part.start, comparator);
                    !deletes_start || part.forget_start(comparator)
                });
                continue;
            }
            parts = parts
                .into_iter()
                .flat_map(|part| {
                    if !part.is_cut_by(rt, comparator) {
                        return [Some(part), None];
                    }
                    [
                        part.part_before_key(&rt.start, comparator),
                        part.part_from_key(&rt.end, comparator),
                    ]
                })
                .flatten()
                .collect();
        }
        parts
    }

    /// Whether `rt` deletes keys of the range whole: it meets the range and is
    /// newer than every lost version.
    fn is_cut_by(&self, rt: &RangeTombstone, comparator: &dyn UserComparator) -> bool {
        rt.seqno > self.highest
            && !self.ends_before(&rt.start, comparator)
            && comparator.compare(&self.start, &rt.end) == Ordering::Less
    }

    /// Ranges that take no less room than the parts [`Self::not_deleted_by`]
    /// leaves, whichever of `tombstones` it is given: the range itself, and for
    /// each tombstone that cuts it one more, with the two keys the cut adds.
    pub(crate) fn room_of_parts<'t>(
        &self,
        tombstones: impl Iterator<Item = &'t RangeTombstone>,
        comparator: &dyn UserComparator,
    ) -> Vec<Self> {
        let cuts = tombstones
            .filter(|rt| self.is_cut_by(rt, comparator))
            .map(|rt| {
                // The part after the cut starts at the tombstone's end, and the
                // one before it ends at the tombstone's start.
                Self::new(rt.end.clone(), rt.start.clone(), self.lowest, self.highest)
            });
        core::iter::once(self.clone()).chain(cuts).collect()
    }

    /// Takes the versions of the first key out of what was lost. Returns
    /// whether the range has another key.
    fn forget_start(&mut self, comparator: &dyn UserComparator) -> bool {
        self.start_below = self.lowest;
        comparator.compare(&self.start, &self.end) == Ordering::Less
    }

    /// Appends the range to `out`:
    /// `[start_len:u16_le][start][end_len:u16_le][end][flags:u8]`
    /// `[start_below:u64_le][lowest:u64_le][highest:u64_le]`.
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) -> crate::Result<()> {
        for key in [&self.start, &self.end] {
            let len = u16::try_from(key.len()).map_err(|_| {
                crate::io::Error::new(
                    crate::io::ErrorKind::InvalidData,
                    "damaged range key length exceeds u16::MAX",
                )
            })?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(key);
        }
        out.push(if self.end_included { END_INCLUDED } else { 0 });
        for seqno in [self.start_below, self.lowest, self.highest] {
            out.extend_from_slice(&seqno.to_le_bytes());
        }
        Ok(())
    }

    /// Decodes the ranges of a table's section, which is written only when it
    /// has one. The seqnos stay as written; the table is read at them raised by
    /// `offset`.
    ///
    /// # Errors
    ///
    /// Fails when the bytes are not ranges written by [`Self::encode_into`], or
    /// a seqno raised by `offset` is past the seqno space.
    pub(crate) fn decode_all(
        mut bytes: &[u8],
        offset: SeqNo,
        comparator: &dyn UserComparator,
    ) -> crate::Result<Vec<Self>> {
        if bytes.is_empty() {
            return Err(crate::Error::InvalidHeader("damaged_ranges: empty section"));
        }
        let mut ranges = Vec::new();
        while !bytes.is_empty() {
            let (range, rest) = Self::decode_one(bytes).ok_or(crate::Error::InvalidHeader(
                "damaged_ranges: truncated entry",
            ))?;
            let ordered = match comparator.compare(&range.start, &range.end) {
                Ordering::Less => true,
                Ordering::Equal => range.end_included,
                Ordering::Greater => false,
            };
            if !ordered || range.lowest > range.highest {
                return Err(crate::Error::InvalidHeader(
                    "damaged_ranges: an entry's bounds are out of order",
                ));
            }
            // `lowest` is no higher than `highest`.
            let raised = range.highest.checked_add(offset).is_some()
                && (range.start_below == SeqNo::MAX
                    || range.start_below.checked_add(offset).is_some());
            if !raised {
                return Err(crate::Error::InvalidHeader(
                    "damaged_ranges: an entry's seqno overflows at the table's base",
                ));
            }
            ranges.push(range);
            bytes = rest;
        }
        Ok(ranges)
    }

    fn decode_one(bytes: &[u8]) -> Option<(Self, &[u8])> {
        fn key(bytes: &[u8]) -> Option<(UserKey, &[u8])> {
            let (len, rest) = bytes.split_first_chunk::<2>()?;
            let (key, rest) = rest.split_at_checked(usize::from(u16::from_le_bytes(*len)))?;
            Some((UserKey::from(key), rest))
        }
        fn seqno(bytes: &[u8]) -> Option<(SeqNo, &[u8])> {
            let (seqno, rest) = bytes.split_first_chunk::<8>()?;
            Some((SeqNo::from_le_bytes(*seqno), rest))
        }
        let (start, rest) = key(bytes)?;
        let (end, rest) = key(rest)?;
        let (&flags, rest) = rest.split_first()?;
        // A flag this build does not know changes what the entry means.
        if flags & !END_INCLUDED != 0 {
            return None;
        }
        let (start_below, rest) = seqno(rest)?;
        let (lowest, rest) = seqno(rest)?;
        let (highest, rest) = seqno(rest)?;
        Some((
            Self {
                start,
                start_below,
                end,
                end_included: flags & END_INCLUDED != 0,
                lowest,
                highest,
            },
            rest,
        ))
    }
}

/// Answers what was lost of each key of a stream in key order.
pub(crate) struct DamageSweep {
    /// Ordered by their first keys.
    ranges: Vec<DamagedRange>,
    /// The first range the stream has not reached.
    next: usize,
    /// The ranges reached that do not end before the last key asked about.
    active: Vec<usize>,
    comparator: SharedComparator,
}

impl DamageSweep {
    pub(crate) fn new(mut ranges: Vec<DamagedRange>, comparator: SharedComparator) -> Self {
        ranges.sort_by(|a, b| comparator.compare(&a.start, &b.start));
        Self {
            ranges,
            next: 0,
            active: Vec::new(),
            comparator,
        }
    }

    /// The highest seqno a lost version of `key` can have, `None` when none of
    /// its versions was lost. No key asked about before comes after `key`.
    pub(crate) fn highest_lost_of(&mut self, key: &[u8]) -> Option<SeqNo> {
        let Self {
            ranges,
            next,
            active,
            comparator,
        } = self;
        while let Some(range) = ranges.get(*next) {
            if comparator.compare(&range.start, key) == Ordering::Greater {
                break;
            }
            active.push(*next);
            *next += 1;
        }
        active.retain(|&at| {
            ranges
                .get(at)
                .is_some_and(|range| !range.ends_before(key, comparator.as_ref()))
        });
        active
            .iter()
            .filter_map(|&at| ranges.get(at)?.highest_lost_of(key, comparator.as_ref()))
            .max()
    }
}

impl core::fmt::Display for DamagedRange {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "{:?}..{}{:?} at seqnos {}..={}",
            self.start,
            if self.end_included { "=" } else { "" },
            self.end,
            self.lowest,
            self.highest,
        )
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "test code")]
mod tests;
