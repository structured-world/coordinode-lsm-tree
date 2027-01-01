// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A scan over key ranges listed as lost to damage: it fails where a range
//! begins, then goes on with the rows newer than anything lost of their keys.

use super::sorted::SortedRanges;
use crate::{
    Error, InternalValue, MergeOperator, SeqNo, UserKey, UserValue,
    blob_tree::field_row::{BaseCells, MergedCell},
    comparator::UserComparator,
    range::IterState,
    range_tombstone::RangeTombstone,
    tree::{Tree, lost_versions::ReadDepth},
};
use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{cmp::Ordering, ops::Bound, panic::AssertUnwindSafe};
// no-std: spin mirrors parking_lot's Mutex API without an allocator.
#[cfg(feature = "std")]
use parking_lot::Mutex;
#[cfg(not(feature = "std"))]
use spin::Mutex;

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

/// The key of the last merge chain of a scan that reached a lost version, as
/// the scan's operator ([`scan_operator`]) found when it was asked to merge it.
/// Empty for a scan whose operator does not look.
#[derive(Clone, Default)]
pub(crate) struct LostChain(Option<Arc<Mutex<Option<UserKey>>>>);

impl LostChain {
    /// Whether the chain of `key` was it. Asked of the row the pipeline has
    /// just resolved: a chain of another key it merged before, and dropped,
    /// does not count against the row.
    fn is_of(&self, key: &UserKey) -> bool {
        self.0
            .as_ref()
            .is_some_and(|last| last.lock().as_ref() == Some(key))
    }

    /// Forgets the chain, for a scan moved to where it may meet its key again:
    /// a row written over the chain since then is not merged, so the operator
    /// would not be asked about it.
    pub(crate) fn clear(&self) {
        if let Some(last) = &self.0 {
            *last.lock() = None;
        }
    }

    fn note(&self, key: &[u8]) {
        if let Some(last) = &self.0 {
            *last.lock() = Some(UserKey::from(key));
        }
    }
}

/// The damaged ranges a scan meets, applied to the rows of its pipeline.
pub(crate) struct LostInScan<'a> {
    comparator: &'a dyn UserComparator,
    /// What the operator merging the pipeline's rows found.
    chain: LostChain,
    /// The ranges the scan passes over, of which it can say nothing but that,
    /// beside each what it fails with where it reaches the range, until it has.
    lost: SortedRanges<Option<Error>>,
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
    /// `chain` came with the operator of the scan's pipeline. Boxed, so that a
    /// scan that meets nothing carries a word for it.
    #[inline]
    pub(crate) fn of(
        state: &'a IterState,
        tombstones: &[(RangeTombstone, SeqNo)],
        bounds: (&Bound<UserKey>, &Bound<UserKey>),
        seqno: SeqNo,
        chain: &LostChain,
    ) -> Option<Box<Self>> {
        if state.version.version.holds_damaged_ranges() {
            Self::collect(state, tombstones, bounds, seqno, chain)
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
        chain: &LostChain,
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
                // A range of one key is known whole: whether anything of it is
                // lost to the scan is answered as a read of the key answers.
                let failure = match range.only_key_within(within, comparator) {
                    Some(key) => check_versions(state, key, seqno).err()?,
                    None => Error::Damaged(Box::new(range.clone().with_highest(highest))),
                };
                Some((range, Some(failure)))
            });
        let lost = SortedRanges::new(parts, comparator);
        (!lost.is_empty()).then(|| {
            Box::new(Self {
                comparator,
                chain: chain.clone(),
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
            if let Some(failure) = failure.take() {
                return Some(failure);
            }
        }
    }

    /// Whether `row`, which the pipeline has just resolved its key to, is newer
    /// than every version lost of the key. A merged row has the seqno of its
    /// newest operand, and one below may be lost: that the operator has looked
    /// for.
    fn is_readable(&self, row: &InternalValue) -> bool {
        let key = &row.key.user_key;
        self.lost
            .highest_lost_of(key, self.comparator)
            .is_none_or(|highest| row.key.seqno > highest && !self.chain.is_of(key))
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
/// refuse with an error of its own, so it is not asked: [`LostInScan`] drops
/// the empty row returned instead, told of it by the [`LostChain`].
struct UnlessLost {
    operator: Arc<dyn MergeOperator>,
    /// Only read, so an unwind leaves nothing of it half-changed.
    state: AssertUnwindSafe<IterState>,
    seqno: SeqNo,
    /// Replaced whole, so an unwind leaves the old key or the new one.
    chain: AssertUnwindSafe<LostChain>,
}

impl UnlessLost {
    fn is_lost(&self, key: &[u8]) -> crate::Result<bool> {
        match check_versions(&self.state, key, self.seqno) {
            Ok(()) => Ok(false),
            Err(Error::Damaged(_)) => {
                self.chain.note(key);
                Ok(true)
            }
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
/// [`LostInScan`], merges with, and where it leaves what it finds for that.
pub(crate) fn scan_operator(
    state: &IterState,
    seqno: SeqNo,
) -> (Option<Arc<dyn MergeOperator>>, LostChain) {
    let operator = state.merge_operator.clone();
    match operator {
        Some(operator) if state.version.version.holds_damaged_ranges() => {
            let chain = LostChain(Some(Arc::default()));
            let operator = UnlessLost {
                operator,
                state: AssertUnwindSafe(state.clone()),
                seqno,
                chain: AssertUnwindSafe(chain.clone()),
            };
            (Some(Arc::new(operator)), chain)
        }
        operator => (operator, LostChain::default()),
    }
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
