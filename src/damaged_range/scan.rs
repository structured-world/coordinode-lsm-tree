// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A scan over key ranges listed as lost to damage: it fails where a range
//! begins, then goes on with the rows newer than anything lost of their keys.

use super::sorted::SortedRanges;
use crate::{
    Error, InternalValue, SeqNo, UserKey,
    comparator::UserComparator,
    range::IterState,
    range_tombstone::RangeTombstone,
    tree::{
        Tree,
        lost_versions::{ReadDepth, lost_versions_of},
    },
    version::Version,
};
use alloc::{boxed::Box, vec::Vec};
use core::{cmp::Ordering, ops::Bound};

/// The end of a scan a row is asked for from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Front,
    Back,
}

/// A row read ahead of the failure that comes before it.
struct Held {
    row: InternalValue,
    /// Whether the row is newer than every lost version of its key.
    readable: bool,
}

/// What a scan fails with where it reaches a range.
struct Failure {
    error: Error,
    /// Something newer than the loss was found over the range's one key, so it
    /// fails only a scan that comes with an older row: that one began before.
    overwritten: bool,
}

/// What was lost under the merge chains of a scan, for the pipeline to tell by
/// where each chain it read ended.
pub(crate) struct LostUnderMerges {
    version: Version,
    seqno: SeqNo,
}

impl LostUnderMerges {
    /// Of a scan of `state` at `seqno`, `None` when it merges nothing or
    /// nothing was lost.
    pub(crate) fn of(state: &IterState, seqno: SeqNo) -> Option<Box<Self>> {
        let version = &state.version.version;
        (state.merge_operator.is_some() && version.holds_damaged_ranges()).then(|| {
            Box::new(Self {
                version: version.clone(),
                seqno,
            })
        })
    }

    /// The highest seqno a version lost of `key` that the scan would see can
    /// have, tombstones over it not looked at.
    pub(crate) fn highest_of(&self, key: &[u8], comparator: &dyn UserComparator) -> Option<SeqNo> {
        lost_versions_of(&self.version, key, self.seqno, comparator)
            .map(|(highest, _)| highest)
            .max()
    }
}

/// The damaged ranges a scan meets, applied to the rows of its pipeline.
pub(crate) struct LostInScan<'a> {
    comparator: &'a dyn UserComparator,
    /// The ranges the scan passes over, of which it can say nothing but that,
    /// beside each what it fails with where it reaches the range, until it has.
    lost: SortedRanges<Option<Failure>>,
    /// `lost` ordered by where they end, the last first, once the scan is asked
    /// for a row from the back.
    by_end: Option<Vec<usize>>,
    /// How many of `lost`, and of `by_end`, the scan has failed over.
    passed: [usize; 2],
    held: [Option<Held>; 2],
}

impl<'a> LostInScan<'a> {
    /// What a scan of `bounds` at `seqno` over `state` meets, `None` when it
    /// meets nothing lost. `tombstones` are the scan's, each with its cutoff.
    /// Boxed, so that a scan that meets nothing carries a word for it.
    #[inline]
    pub(crate) fn of(
        state: &'a IterState,
        tombstones: &[(RangeTombstone, SeqNo)],
        bounds: (&Bound<UserKey>, &Bound<UserKey>),
        seqno: SeqNo,
    ) -> Option<Box<Self>> {
        if state.version.version.holds_damaged_ranges() {
            Self::collect(state, tombstones, bounds, seqno)
        } else {
            None
        }
    }

    #[cold]
    fn collect(
        state: &'a IterState,
        tombstones: &[(RangeTombstone, SeqNo)],
        bounds: (&Bound<UserKey>, &Bound<UserKey>),
        seqno: SeqNo,
    ) -> Option<Box<Self>> {
        let comparator = state.comparator.as_ref();
        let within = (
            bounds.0.as_ref().map(core::convert::AsRef::as_ref),
            bounds.1.as_ref().map(core::convert::AsRef::as_ref),
        );
        let visible = || {
            tombstones
                .iter()
                .filter(|(rt, cutoff)| rt.visible_at(*cutoff))
                .map(|(rt, _)| rt)
        };
        let listed = state.version.version.sorted_damaged_ranges(comparator);
        let parts = listed
            .near(within, comparator)
            .filter(|range| range.lowest_seqno() < seqno && range.overlaps(within, comparator))
            .flat_map(|range| {
                // What was lost at the snapshot or above it the scan would not
                // have seen: a row or a deletion of an overlay with a cutoff
                // of its own, newer than the rest, ends the loss.
                // `seqno` is above the lowest, so above zero.
                let highest = range.highest_seqno();
                let seen = range.clone().with_highest(highest.min(seqno - 1));
                seen.not_deleted_by(visible(), comparator)
                    .into_iter()
                    .map(move |part| (part, highest))
            })
            // A tombstone may have left only a part outside the bounds.
            .filter(|(range, _)| range.overlaps(within, comparator))
            .filter_map(|(range, highest)| {
                // Whether anything of a range of one key is lost to the scan
                // can be told: a deletion over it, which yields no row, too.
                let overwritten = match range.only_key_within(within, comparator) {
                    Some(key) => {
                        let lost = range.highest_lost_of(key, comparator)?;
                        ends_above(state, key, seqno, lost)
                    }
                    None => Ok(false),
                };
                let failure = match overwritten {
                    Ok(overwritten) => Failure {
                        error: Error::Damaged(Box::new(range.clone().with_highest(highest))),
                        overwritten,
                    },
                    Err(error) => Failure {
                        error,
                        overwritten: false,
                    },
                };
                Some((range, Some(failure)))
            });
        let lost = SortedRanges::new(parts, comparator);
        (!lost.is_empty()).then(|| {
            Box::new(Self {
                comparator,
                lost,
                by_end: None,
                passed: [0; 2],
                held: [None, None],
            })
        })
    }

    /// The scan's next item from `side`, `pull` giving its pipeline's.
    pub(crate) fn next(
        &mut self,
        side: Side,
        mut pull: impl FnMut() -> Option<crate::Result<InternalValue>>,
    ) -> Option<crate::Result<InternalValue>> {
        let (own, other) = match side {
            Side::Front => (0, 1),
            Side::Back => (1, 0),
        };
        loop {
            let held = match self.take_held(own) {
                Some(held) => held,
                None => match pull() {
                    Some(Ok(row)) => Held {
                        readable: self.is_readable(&row),
                        row,
                    },
                    Some(Err(e)) => return Some(Err(e)),
                    // The pipeline is out of rows but for the one read ahead
                    // from the other side.
                    None => match self.take_held(other) {
                        Some(held) => held,
                        None => return self.fail_before(side, None).map(Err),
                    },
                },
            };
            if let Some(failure) = self.fail_before(side, Some(&held)) {
                if let Some(slot) = self.held.get_mut(own) {
                    *slot = Some(held);
                }
                return Some(Err(failure));
            }
            if held.readable {
                return Some(Ok(held.row));
            }
        }
    }

    fn take_held(&mut self, side: usize) -> Option<Held> {
        self.held.get_mut(side)?.take()
    }

    /// The failure of the next range from `side` that the scan has not failed
    /// over, when it comes before `row`, or whichever it is without one.
    fn fail_before(&mut self, side: Side, row: Option<&Held>) -> Option<Error> {
        let comparator = self.comparator;
        let [front, back] = &mut self.passed;
        loop {
            let (passed, at) = match side {
                Side::Front => {
                    let at = *front;
                    (&mut *front, at)
                }
                Side::Back => {
                    let by_end = self
                        .by_end
                        .get_or_insert_with(|| self.lost.by_end(comparator));
                    let at = *by_end.get(*back)?;
                    (&mut *back, at)
                }
            };
            let (range, failure) = self.lost.get_mut(at)?;
            if failure.is_some()
                && let Some(Held { row, readable }) = row
            {
                let key = row.key.user_key.as_ref();
                let reached = match side {
                    Side::Front => match comparator.compare(range.start(), key) {
                        Ordering::Less => true,
                        Ordering::Equal => !readable,
                        Ordering::Greater => false,
                    },
                    Side::Back => match comparator.compare(range.end_key(), key) {
                        Ordering::Greater => true,
                        Ordering::Equal => !readable && !range.ends_before(key, comparator),
                        Ordering::Less => false,
                    },
                };
                if !reached {
                    return None;
                }
            }
            *passed += 1;
            // Failed over from the other side already when there is none.
            if let Some(Failure { error, overwritten }) = failure.take() {
                let met_older = || {
                    row.is_some_and(|Held { row, readable }| {
                        !readable
                            && range
                                .highest_lost_of(&row.key.user_key, comparator)
                                .is_some()
                    })
                };
                if !overwritten || met_older() {
                    return Some(error);
                }
            }
        }
    }

    /// Whether `row`, which the pipeline has just resolved its key to, is newer
    /// than every version lost of the key. A merged row has the seqno of its
    /// newest operand, and one below may be lost: for such a chain the pipeline
    /// yields a row at the seqno of the lost version instead
    /// ([`LostUnderMerges`]).
    fn is_readable(&self, row: &InternalValue) -> bool {
        self.lost
            .highest_lost_of(&row.key.user_key, self.comparator)
            .is_none_or(|highest| row.key.seqno > highest)
    }
}

/// Whether what `state` holds for `key` at `seqno` ends a read above `lost`.
fn ends_above(state: &IterState, key: &[u8], seqno: SeqNo, lost: SeqNo) -> crate::Result<bool> {
    Tree::read_ends_above(
        &state.version,
        state.ephemeral.as_ref(),
        key,
        seqno,
        state.comparator.as_ref(),
        if state.merge_operator.is_some() {
            ReadDepth::ThroughOperands
        } else {
            ReadDepth::NewestVersion
        },
        lost,
    )
}

/// A scan's pipeline with the damaged ranges it meets.
pub(crate) struct ScanPastLost<'a, I> {
    pub(crate) rows: I,
    pub(crate) lost: Box<LostInScan<'a>>,
}

impl<I: DoubleEndedIterator<Item = crate::Result<InternalValue>>> Iterator for ScanPastLost<'_, I> {
    type Item = crate::Result<InternalValue>;

    fn next(&mut self) -> Option<Self::Item> {
        self.lost.next(Side::Front, || self.rows.next())
    }
}

impl<I: DoubleEndedIterator<Item = crate::Result<InternalValue>>> DoubleEndedIterator
    for ScanPastLost<'_, I>
{
    fn next_back(&mut self) -> Option<Self::Item> {
        self.lost.next(Side::Back, || self.rows.next_back())
    }
}
