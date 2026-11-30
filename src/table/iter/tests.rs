// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::Iter;
use crate::table::{BlockHandle, BlockOffset};
use test_log::test;

fn handle(offset: u64, size: u32) -> BlockHandle {
    BlockHandle::new(BlockOffset(offset), size)
}

/// A window goes on to the next block only when that block starts where the
/// window ends and fits in what the window has room for.
#[test]
fn a_window_goes_on_to_a_block_that_follows_and_fits() {
    assert_eq!(
        Iter::follows(4_000, 8_000, &handle(4_000, 1_000)),
        Some(5_000)
    );
    assert_eq!(
        Iter::follows(4_000, 8_000, &handle(4_000, 4_000)),
        Some(8_000)
    );
    assert_eq!(
        Iter::follows(4_000, 8_000, &handle(4_000, 4_001)),
        None,
        "no room"
    );
    assert_eq!(
        Iter::follows(4_000, 8_000, &handle(4_100, 1_000)),
        None,
        "a gap"
    );
    assert_eq!(
        Iter::follows(4_000, 8_000, &handle(3_000, 1_000)),
        None,
        "behind"
    );
}

/// A handle an index names past the end of any file is not a block the
/// window goes on to, and its end is not summed past the largest offset: a
/// damaged index stops the window, it does not overflow the sum.
#[test]
fn a_handle_past_the_largest_offset_ends_the_window() {
    assert_eq!(
        Iter::follows(u64::MAX - 10, u64::MAX, &handle(u64::MAX - 10, 1_000)),
        None,
    );
    assert_eq!(Iter::follows(4_000, 8_000, &handle(u64::MAX, 1)), None);
    assert_eq!(
        Iter::follows(4_000, 8_000, &handle(u64::MAX - 5, u32::MAX)),
        None
    );
}
