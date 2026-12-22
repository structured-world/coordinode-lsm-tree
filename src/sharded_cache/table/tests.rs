// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::*;

/// A reader waiting for a rebuild of the buckets leaves the table's lock
/// alone: a writer that does not wait finds it free. A reader that held it
/// for a moment had such a writer pass over the table, and let go of it with
/// nobody to do what was passed over.
#[cfg(feature = "std")]
#[test]
fn a_reader_waiting_for_a_rebuild_leaves_the_lock_free() {
    let table: Table<u64, u64, ()> = Table::new(());
    let started = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let gate = table.rebuilding.lock();
        table.rebuilds.fetch_add(1, Ordering::AcqRel);
        let reader = scope.spawn(|| {
            started.wait();
            table.pin(1, &1, true).is_some()
        });
        started.wait();
        let until = std::time::Instant::now() + std::time::Duration::from_millis(100);
        let mut taken = 0_u32;
        while std::time::Instant::now() < until {
            taken += u32::from(table.try_lock().is_none());
        }
        table.rebuilds.fetch_add(1, Ordering::Release);
        drop(gate);
        assert!(
            matches!(reader.join(), Ok(false)),
            "the table is empty, and the reader says so"
        );
        assert_eq!(taken, 0, "the reader held the lock");
    });
}
