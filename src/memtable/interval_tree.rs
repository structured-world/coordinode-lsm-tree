// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

//! AVL-balanced interval tree for efficient range tombstone queries in memtables.
//!
//! Keyed by `start`, augmented with `subtree_max_end`, `subtree_max_seqno`,
//! and `subtree_min_seqno` for pruning during queries.

use crate::changed_in_range::Window;
use crate::range_tombstone::CoveringRt;
use crate::range_tombstone::RangeTombstone;
use crate::{SeqNo, UserKey, comparator::SharedComparator};
#[cfg(not(feature = "std"))]
use alloc::{boxed::Box, vec::Vec};
use core::cmp::Ordering;
use core::ops::ControlFlow;

/// An AVL-balanced BST keyed by range tombstone `start`, augmented with
/// subtree-level metadata for efficient interval queries.
pub(crate) struct IntervalTree {
    comparator: SharedComparator,
    root: Option<Box<Node>>,
    len: usize,
}

struct Node {
    tombstone: RangeTombstone,

    // AVL metadata
    height: i32,
    left: Option<Box<Self>>,
    right: Option<Box<Self>>,

    // Augmented metadata
    subtree_max_end: UserKey,
    subtree_max_seqno: SeqNo,
    subtree_min_seqno: SeqNo,
}

impl Node {
    fn new(tombstone: RangeTombstone) -> Self {
        let subtree_max_end = tombstone.end.clone();
        let seqno = tombstone.seqno;
        Self {
            tombstone,
            height: 1,
            left: None,
            right: None,
            subtree_max_end,
            subtree_max_seqno: seqno,
            subtree_min_seqno: seqno,
        }
    }

    fn update_augmentation(&mut self, comparator: &dyn crate::comparator::UserComparator) {
        self.subtree_max_end = self.tombstone.end.clone();
        self.subtree_max_seqno = self.tombstone.seqno;
        self.subtree_min_seqno = self.tombstone.seqno;
        self.height = 1;

        if let Some(ref left) = self.left {
            if comparator.compare(&left.subtree_max_end, &self.subtree_max_end) == Ordering::Greater
            {
                self.subtree_max_end = left.subtree_max_end.clone();
            }
            if left.subtree_max_seqno > self.subtree_max_seqno {
                self.subtree_max_seqno = left.subtree_max_seqno;
            }
            if left.subtree_min_seqno < self.subtree_min_seqno {
                self.subtree_min_seqno = left.subtree_min_seqno;
            }
            self.height = left.height + 1;
        }

        if let Some(ref right) = self.right {
            if comparator.compare(&right.subtree_max_end, &self.subtree_max_end)
                == Ordering::Greater
            {
                self.subtree_max_end = right.subtree_max_end.clone();
            }
            if right.subtree_max_seqno > self.subtree_max_seqno {
                self.subtree_max_seqno = right.subtree_max_seqno;
            }
            if right.subtree_min_seqno < self.subtree_min_seqno {
                self.subtree_min_seqno = right.subtree_min_seqno;
            }
            let rh = right.height + 1;
            if rh > self.height {
                self.height = rh;
            }
        }
    }

    fn balance_factor(&self) -> i32 {
        let lh = self.left.as_ref().map_or(0, |n| n.height);
        let rh = self.right.as_ref().map_or(0, |n| n.height);
        lh - rh
    }
}

#[expect(
    clippy::expect_used,
    reason = "rotation invariant: left child must exist"
)]
// NOTE: #[allow] not #[expect] — this lint only fires on some Rust versions
// (present locally but absent on CI), so #[expect] causes unfulfilled-lint-expectation errors.
#[allow(
    clippy::unnecessary_box_returns,
    reason = "tree rotations pass Box<Node> through; unboxing would add needless allocation"
)]
fn rotate_right(
    mut node: Box<Node>,
    comparator: &dyn crate::comparator::UserComparator,
) -> Box<Node> {
    let mut new_root = node.left.take().expect("rotate_right requires left child");
    node.left = new_root.right.take();
    node.update_augmentation(comparator);
    new_root.right = Some(node);
    new_root.update_augmentation(comparator);
    new_root
}

#[expect(
    clippy::expect_used,
    reason = "rotation invariant: right child must exist"
)]
// NOTE: #[allow] not #[expect] — this lint only fires on some Rust versions
// (present locally but absent on CI), so #[expect] causes unfulfilled-lint-expectation errors.
#[allow(
    clippy::unnecessary_box_returns,
    reason = "tree rotations pass Box<Node> through; unboxing would add needless allocation"
)]
fn rotate_left(
    mut node: Box<Node>,
    comparator: &dyn crate::comparator::UserComparator,
) -> Box<Node> {
    let mut new_root = node.right.take().expect("rotate_left requires right child");
    node.right = new_root.left.take();
    node.update_augmentation(comparator);
    new_root.left = Some(node);
    new_root.update_augmentation(comparator);
    new_root
}

#[expect(
    clippy::expect_used,
    reason = "balance factor guarantees child existence"
)]
// NOTE: #[allow] not #[expect] — this lint only fires on some Rust versions
// (present locally but absent on CI), so #[expect] causes unfulfilled-lint-expectation errors.
#[allow(
    clippy::unnecessary_box_returns,
    reason = "tree rotations pass Box<Node> through; unboxing would add needless allocation"
)]
fn balance(mut node: Box<Node>, comparator: &dyn crate::comparator::UserComparator) -> Box<Node> {
    node.update_augmentation(comparator);
    let bf = node.balance_factor();

    if bf > 1 {
        // Left-heavy
        if let Some(ref left) = node.left
            && left.balance_factor() < 0
        {
            // Left-Right case
            node.left = Some(rotate_left(
                node.left.take().expect("just checked"),
                comparator,
            ));
        }
        return rotate_right(node, comparator);
    }

    if bf < -1 {
        // Right-heavy
        if let Some(ref right) = node.right
            && right.balance_factor() > 0
        {
            // Right-Left case
            node.right = Some(rotate_right(
                node.right.take().expect("just checked"),
                comparator,
            ));
        }
        return rotate_left(node, comparator);
    }

    node
}

/// Returns `(node, was_new)` — `was_new` is false when a duplicate was replaced.
fn insert_node(
    node: Option<Box<Node>>,
    tombstone: RangeTombstone,
    comparator: &dyn crate::comparator::UserComparator,
) -> (Box<Node>, bool) {
    let Some(mut node) = node else {
        return (Box::new(Node::new(tombstone)), true);
    };

    let was_new = match tombstone.cmp_with_comparator(&node.tombstone, comparator) {
        Ordering::Less => {
            let (child, new) = insert_node(node.left.take(), tombstone, comparator);
            node.left = Some(child);
            new
        }
        Ordering::Greater => {
            let (child, new) = insert_node(node.right.take(), tombstone, comparator);
            node.right = Some(child);
            new
        }
        Ordering::Equal => {
            // Duplicate — replace (shouldn't normally happen)
            node.tombstone = tombstone;
            node.update_augmentation(comparator);
            return (node, false);
        }
    };

    (balance(node, comparator), was_new)
}

/// Like `collect_overlapping`, but returns `true` as soon as any overlapping
/// tombstone with `seqno > key_seqno` is found. Avoids Vec allocation on the
/// hot read path.
fn any_overlapping_suppresses(
    node: Option<&Node>,
    key: &[u8],
    key_seqno: SeqNo,
    read_seqno: SeqNo,
    comparator: &dyn crate::comparator::UserComparator,
) -> bool {
    let Some(n) = node else { return false };

    if n.subtree_min_seqno >= read_seqno {
        return false;
    }

    if comparator.compare(&n.subtree_max_end, key) != Ordering::Greater {
        return false;
    }

    if any_overlapping_suppresses(n.left.as_deref(), key, key_seqno, read_seqno, comparator) {
        return true;
    }

    if comparator.compare(&n.tombstone.start, key) != Ordering::Greater {
        if n.tombstone.contains_key_with(key, comparator)
            && n.tombstone.visible_at(read_seqno)
            && n.tombstone.seqno > key_seqno
        {
            return true;
        }
        return any_overlapping_suppresses(
            n.right.as_deref(),
            key,
            key_seqno,
            read_seqno,
            comparator,
        );
    }

    false
}

/// Hands `visit` the tombstones whose interval holds `key`, whatever their
/// seqno, in order.
fn visit_containing(
    node: Option<&Node>,
    key: &[u8],
    visit: &mut impl FnMut(&RangeTombstone),
    comparator: &dyn crate::comparator::UserComparator,
) {
    let Some(n) = node else { return };

    if comparator.compare(&n.subtree_max_end, key) != Ordering::Greater {
        return;
    }

    visit_containing(n.left.as_deref(), key, visit, comparator);

    if comparator.compare(&n.tombstone.start, key) != Ordering::Greater {
        if n.tombstone.contains_key_with(key, comparator) {
            visit(&n.tombstone);
        }
        visit_containing(n.right.as_deref(), key, visit, comparator);
    }
}

/// Hands `visit` the tombstones that come after `after` and that `window`
/// meets, in order, until it breaks. A subtree is left out whole by its seqno
/// bounds, by its greatest end, and, right of a tombstone starting past the
/// window, by its starts.
fn visit_in_window<B>(
    node: Option<&Node>,
    after: Option<&RangeTombstone>,
    window: &Window<'_>,
    visit: &mut impl FnMut(&RangeTombstone) -> ControlFlow<B>,
    comparator: &dyn crate::comparator::UserComparator,
) -> ControlFlow<B> {
    let Some(n) = node else {
        return ControlFlow::Continue(());
    };
    if n.subtree_max_seqno < window.from
        || n.subtree_min_seqno > window.last
        || !window.reached_by_end(&n.subtree_max_end)
    {
        return ControlFlow::Continue(());
    }

    let is_after = after.is_none_or(|after| {
        n.tombstone.cmp_with_comparator(after, comparator) == Ordering::Greater
    });
    if is_after {
        // Everything left of a tombstone at or before `after` is before it too.
        visit_in_window(n.left.as_deref(), after, window, visit, comparator)?;
    }
    if !window.reached_by_start(&n.tombstone.start) {
        return ControlFlow::Continue(());
    }
    if is_after && window.holds_seqno(n.tombstone.seqno) && window.reached_by_end(&n.tombstone.end)
    {
        visit(&n.tombstone)?;
    }
    // Everything right of a tombstone past `after` is past it too.
    let after = if is_after { None } else { after };
    visit_in_window(n.right.as_deref(), after, window, visit, comparator)
}

/// In-order traversal to produce sorted output.
fn inorder(node: Option<&Node>, result: &mut Vec<RangeTombstone>) {
    let Some(n) = node else { return };
    inorder(n.left.as_deref(), result);
    result.push(n.tombstone.clone());
    inorder(n.right.as_deref(), result);
}

/// Collects tombstones that fully cover `[min, max]` and are visible at `read_seqno`.
fn collect_covering(
    node: Option<&Node>,
    min: &[u8],
    max: &[u8],
    read_seqno: SeqNo,
    best: &mut Option<CoveringRt>,
    comparator: &dyn crate::comparator::UserComparator,
) {
    let Some(n) = node else { return };

    // Prune: no tombstone visible at this read_seqno
    if n.subtree_min_seqno >= read_seqno {
        return;
    }

    // Prune: max_end <= max means no interval in subtree can fully cover [min, max]
    // (need end > max, i.e., max_end > max for half-open covering)
    if comparator.compare(&n.subtree_max_end, max) != Ordering::Greater {
        return;
    }

    // Recurse left
    collect_covering(n.left.as_deref(), min, max, read_seqno, best, comparator);

    // Check current node: must have start <= min AND max < end
    if comparator.compare(&n.tombstone.start, min) != Ordering::Greater
        && n.tombstone.fully_covers_with(min, max, comparator)
        && n.tombstone.visible_at(read_seqno)
    {
        let dominated = best.as_ref().is_some_and(|b| n.tombstone.seqno <= b.seqno);
        if !dominated {
            *best = Some(CoveringRt::from(&n.tombstone));
        }
    }

    // Only go right if some right-subtree entry might have start <= min
    if comparator.compare(&n.tombstone.start, min) != Ordering::Greater {
        collect_covering(n.right.as_deref(), min, max, read_seqno, best, comparator);
    }
}

impl IntervalTree {
    /// Creates a new empty interval tree.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::new_with_comparator(crate::comparator::default_comparator())
    }

    /// Creates a new empty interval tree with the given comparator.
    #[must_use]
    pub(crate) fn new_with_comparator(comparator: SharedComparator) -> Self {
        Self {
            comparator,
            root: None,
            len: 0,
        }
    }

    /// Inserts a range tombstone into the tree. O(log n).
    pub(crate) fn insert(&mut self, tombstone: RangeTombstone) {
        let (root, was_new) = insert_node(self.root.take(), tombstone, self.comparator.as_ref());
        self.root = Some(root);
        if was_new {
            self.len += 1;
        }
    }

    /// Returns `true` if the given key at the given seqno is suppressed by
    /// any range tombstone visible at `read_seqno`.
    ///
    /// O(log n + k) where k is the number of overlapping tombstones.
    /// Uses early-exit traversal to avoid allocating a Vec.
    pub(crate) fn query_suppression(
        &self,
        key: &[u8],
        key_seqno: SeqNo,
        read_seqno: SeqNo,
    ) -> bool {
        any_overlapping_suppresses(
            self.root.as_deref(),
            key,
            key_seqno,
            read_seqno,
            self.comparator.as_ref(),
        )
    }

    /// Hands `visit` the tombstones holding `key`. O(log n + k) where k is
    /// the number of overlapping tombstones.
    pub(crate) fn for_each_containing(&self, key: &[u8], mut visit: impl FnMut(&RangeTombstone)) {
        visit_containing(
            self.root.as_deref(),
            key,
            &mut visit,
            self.comparator.as_ref(),
        );
    }

    /// The first tombstone after `after`, or the first of all, that `window`
    /// meets.
    pub(crate) fn next_in(
        &self,
        after: Option<&RangeTombstone>,
        window: &Window<'_>,
    ) -> Option<RangeTombstone> {
        visit_in_window(
            self.root.as_deref(),
            after,
            window,
            &mut |tombstone| ControlFlow::Break(tombstone.clone()),
            self.comparator.as_ref(),
        )
        .break_value()
    }

    /// Hands `visit` the tombstones `window` meets, in order. Those outside it
    /// are passed over by whole subtrees, and none is copied.
    pub(crate) fn for_each_in(&self, window: &Window<'_>, mut visit: impl FnMut(&RangeTombstone)) {
        let _: ControlFlow<core::convert::Infallible> = visit_in_window(
            self.root.as_deref(),
            None,
            window,
            &mut |tombstone| {
                visit(tombstone);
                ControlFlow::Continue(())
            },
            self.comparator.as_ref(),
        );
    }

    /// Returns the highest-seqno visible tombstone that fully covers `[min, max]`,
    /// or `None` if no such tombstone exists.
    ///
    /// Used for table-skip decisions.
    #[cfg_attr(not(test), expect(dead_code, reason = "used for table-skip decisions"))]
    pub(crate) fn query_covering_rt_for_range(
        &self,
        min: &[u8],
        max: &[u8],
        read_seqno: SeqNo,
    ) -> Option<CoveringRt> {
        let mut best = None;
        collect_covering(
            self.root.as_deref(),
            min,
            max,
            read_seqno,
            &mut best,
            self.comparator.as_ref(),
        );
        best
    }

    /// Returns all tombstones in sorted order (by `RangeTombstone::Ord`).
    ///
    /// Used for flush.
    pub(crate) fn iter_sorted(&self) -> Vec<RangeTombstone> {
        let mut result = Vec::with_capacity(self.len);
        inorder(self.root.as_deref(), &mut result);
        result
    }

    /// Returns the number of tombstones in the tree.
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.len
    }
}

impl Default for IntervalTree {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "tests intentionally use direct unwraps and indexing for compact fixtures"
)]
mod tests;
