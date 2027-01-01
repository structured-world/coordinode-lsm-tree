// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! A shard for each thread, of whatever is cut so threads do not meet in it.

use core::cell::Cell;
use core::sync::atomic::{AtomicUsize, Ordering};

/// Shards: more than the threads that usually run at once, so two of them
/// seldom share one.
pub(crate) const SHARDS: usize = 64;

/// Gives each thread its shard, in the order threads first ask.
static NEXT: AtomicUsize = AtomicUsize::new(0);

std::thread_local! {
    /// The shard of this thread; `usize::MAX` until it first asks.
    static SHARD: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// Gives the calling thread, which has not asked for its shard yet, that of the
/// thread it works for: what it leaves there is found by the one that stays.
#[cfg(target_os = "linux")]
pub(crate) fn work_in(shard: usize) {
    SHARD.with(|own| {
        debug_assert_eq!(own.get(), usize::MAX, "a thread keeps its shard");
        own.set(shard);
    });
}

/// The calling thread's shard, below [`SHARDS`], the same for its whole life.
pub(crate) fn this_threads_shard() -> usize {
    SHARD.with(|shard| {
        let mut index = shard.get();
        if index == usize::MAX {
            index = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
            shard.set(index);
        }
        index
    })
}
