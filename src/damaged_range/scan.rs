// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A scan over key ranges listed as lost to damage: it fails where a range
//! begins, then goes on with the rows newer than anything lost of their keys.

use super::DamagedRange;
use crate::{
    Error, InternalValue, MergeOperator, SeqNo, UserKey, UserValue,
    blob_tree::field_row::{BaseCells, MergedCell},
    range::IterState,
    range_tombstone::RangeTombstone,
    tree::{Tree, lost_versions::ReadDepth},
};
use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{cmp::Ordering, ops::Bound, panic::AssertUnwindSafe};

/// The end of a scan a row is asked for from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Front,
    Back,
}

/// A range the scan passes over, of which it can say nothing but that.
struct Lost {
    range: DamagedRange,
    /// What the scan fails with where it reaches the range, until it has.
    failure: Option<Error>,
}

/// A row read ahead of the failure that comes before it.
struct Held {
    row: InternalValue,
    /// Whether the row is newer than every lost version of its key.
    readable: bool,
}

/// The damaged ranges a scan meets, applied to the rows of its pipeline.
pub(crate) struct LostInScan<'a> {
    state: &'a IterState,
    seqno: SeqNo,
    /// Ordered by their first keys.
    lost: Vec<Lost>,
    /// Beside each of `lost`, which of those up to it reaches farthest.
    farthest: Vec<usize>,
    /// `lost` ordered by where they end, the last first.
    by_end: Vec<usize>,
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
        let mut lost: Vec<Lost> = state
            .version
            .version
            .listed_damaged_ranges()
            .filter(|range| range.lowest_seqno() < seqno && range.overlaps(within, comparator))
            .flat_map(|range| range.not_deleted_by(visible(), comparator))
            // A tombstone may have left only a part outside the bounds.
            .filter(|range| range.overlaps(within, comparator))
            .filter_map(|range| {
                // A range of one key is known whole: whether anything of it is
                // lost to the scan is answered as a read of the key answers.
                let failure = match range.only_key_within(within, comparator) {
                    Some(key) => check_versions(state, key, seqno).err()?,
                    None => Error::Damaged(Box::new(range.clone())),
                };
                Some(Lost {
                    range,
                    failure: Some(failure),
                })
            })
            .collect();
        if lost.is_empty() {
            return None;
        }
        lost.sort_by(|a, b| comparator.compare(a.range.start(), b.range.start()));

        let ends = |a: usize, b: usize| match (lost.get(a), lost.get(b)) {
            (Some(a), Some(b)) => a.range.cmp_end(&b.range, comparator),
            _ => Ordering::Equal,
        };
        let mut farthest = Vec::with_capacity(lost.len());
        for at in 0..lost.len() {
            let before = farthest.last().copied().unwrap_or(at);
            farthest.push(if ends(before, at) == Ordering::Less {
                at
            } else {
                before
            });
        }
        let mut by_end: Vec<usize> = (0..lost.len()).collect();
        by_end.sort_by(|&a, &b| ends(b, a));

        Some(Box::new(Self {
            state,
            seqno,
            lost,
            farthest,
            by_end,
            passed: [0; 2],
            held: [None, None],
        }))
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
                    Some(Ok(row)) => match self.is_readable(&row) {
                        Ok(readable) => Held { row, readable },
                        Err(e) => return Some(Err(e)),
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
        let comparator = self.state.comparator.as_ref();
        let [front, back] = &mut self.passed;
        loop {
            let (passed, at) = match side {
                Side::Front => {
                    let at = *front;
                    (&mut *front, at)
                }
                Side::Back => {
                    let at = *self.by_end.get(*back)?;
                    (&mut *back, at)
                }
            };
            let Lost { range, failure } = self.lost.get_mut(at)?;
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
            if let Some(failure) = failure.take() {
                return Some(failure);
            }
        }
    }

    /// Whether `row`, what the pipeline resolved its key to, is newer than
    /// every version lost of the key.
    fn is_readable(&self, row: &InternalValue) -> crate::Result<bool> {
        let key = row.key.user_key.as_ref();
        let Some(highest) = self.highest_lost_of(key) else {
            return Ok(true);
        };
        if row.key.seqno <= highest {
            return Ok(false);
        }
        // A merged row has the seqno of its newest operand: one below may be
        // lost.
        if self.state.merge_operator.is_none() {
            return Ok(true);
        }
        match check_versions(self.state, key, self.seqno) {
            Ok(()) => Ok(true),
            Err(Error::Damaged(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn highest_lost_of(&self, key: &[u8]) -> Option<SeqNo> {
        let comparator = self.state.comparator.as_ref();
        let started = self.lost.partition_point(|lost| {
            comparator.compare(lost.range.start(), key) != Ordering::Greater
        });
        self.lost
            .iter()
            .zip(&self.farthest)
            .take(started)
            .rev()
            .take_while(|(_, farthest)| {
                self.lost
                    .get(**farthest)
                    .is_some_and(|lost| !lost.range.ends_before(key, comparator))
            })
            .filter_map(|(lost, _)| lost.range.highest_lost_of(key, comparator))
            .max()
    }
}

/// Fails when what the scan of `state` at `seqno` resolves `key` to rests on a
/// version lost to damage.
fn check_versions(state: &IterState, key: &[u8], seqno: SeqNo) -> crate::Result<()> {
    Tree::check_versions_not_lost(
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
    )
}

/// The merge operator of a scan over damaged ranges. A chain that reaches a
/// lost version would be merged onto the wrong base, which an operator may
/// refuse with an error of its own, so it is not asked: the scan drops the
/// empty row returned instead, as [`LostInScan`] asks the same of its key.
struct UnlessLost {
    operator: Arc<dyn MergeOperator>,
    /// Only read, so an unwind leaves nothing of it half-changed.
    state: AssertUnwindSafe<IterState>,
    seqno: SeqNo,
}

impl UnlessLost {
    fn is_lost(&self, key: &[u8]) -> crate::Result<bool> {
        match check_versions(&self.state, key, self.seqno) {
            Ok(()) => Ok(false),
            Err(Error::Damaged(_)) => Ok(true),
            Err(e) => Err(e),
        }
    }
}

impl MergeOperator for UnlessLost {
    fn merge(
        &self,
        key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<UserValue> {
        if self.is_lost(key)? {
            return Ok(UserValue::empty());
        }
        self.operator.merge(key, base_value, operands)
    }

    fn merges_cells(&self) -> bool {
        self.operator.merges_cells()
    }

    fn merge_cells(
        &self,
        key: &[u8],
        base: Option<&BaseCells<'_>>,
        operands: &[&[u8]],
    ) -> crate::Result<Vec<MergedCell>> {
        if self.is_lost(key)? {
            return Ok(Vec::new());
        }
        self.operator.merge_cells(key, base, operands)
    }
}

/// The operator a scan of `state` at `seqno`, whose rows pass through
/// [`LostInScan`], merges with.
pub(crate) fn scan_operator(state: &IterState, seqno: SeqNo) -> Option<Arc<dyn MergeOperator>> {
    let operator = Arc::clone(state.merge_operator.as_ref()?);
    if !state.version.version.holds_damaged_ranges() {
        return Some(operator);
    }
    Some(Arc::new(UnlessLost {
        operator,
        state: AssertUnwindSafe(state.clone()),
        seqno,
    }))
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
