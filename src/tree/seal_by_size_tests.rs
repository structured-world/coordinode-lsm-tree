// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Sealing the active memtable by size while other callers rotate it.

use crate::{AbstractTree, AnyTree, Config, SequenceNumberCounter};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Concurrent rotations and writers never make a sealing by size seal a
/// memtable below its threshold: every memtable it seals holds at least the
/// threshold. Guards against the size check and the seal running under
/// separate locks, where a rotation in between installs a fresh memtable, a
/// writer puts a little into it, and that small memtable is then sealed.
#[test]
fn concurrent_rotations_never_seal_below_the_threshold() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?
    else {
        panic!("expected a standard tree");
    };
    let tree = Arc::new(tree);
    let threshold = 8 * 1024;
    let value = vec![b'v'; 128];

    // Alone, a memtable below the threshold stays active and one that
    // reached it is sealed.
    let mut seqno = 0u64;
    while tree.active_memtable().size() < threshold {
        assert_eq!(
            tree.seal_active_memtable(threshold),
            None,
            "below the threshold"
        );
        tree.insert(format!("solo{seqno:06}"), value.clone(), seqno);
        seqno += 1;
    }
    let sealed = tree
        .seal_active_memtable(threshold)
        .expect("a memtable at the threshold is sealed");
    assert_eq!(
        tree.active_memtable().size(),
        0,
        "a fresh memtable is active"
    );
    assert!(
        tree.version_history
            .read()
            .latest_version()
            .sealed_memtables
            .iter()
            .any(|mt| mt.id() == sealed),
        "the memtable sealed alone is sealed"
    );

    // Then two writers seal by size while a rotator seals whatever is active.
    // The rotator checks the sealed memtables as it goes and flushes the ones
    // it checked, so their arenas are released: every memtable holds a whole
    // arena block, and thousands of them left sealed exhaust the address
    // space of a 32-bit test process.
    let stop = Arc::new(AtomicBool::new(false));
    let rotator = {
        let tree = Arc::clone(&tree);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || -> crate::Result<()> {
            let mut rotated = BTreeSet::new();
            while !stop.load(Ordering::Relaxed) {
                if let Some(mt) = tree.rotate_memtable() {
                    rotated.insert(mt.id());
                }
                if tree.sealed_memtable_count() >= 32 {
                    let through = check_sealed(&tree, &rotated, threshold);
                    if let Some(through) = through {
                        let lock = tree.get_flush_lock();
                        while tree
                            .flush_oldest_within(&lock, 0, u64::MAX, through)?
                            .is_some()
                        {}
                    }
                }
                std::thread::yield_now();
            }
            check_sealed(&tree, &rotated, threshold);
            Ok(())
        })
    };
    let writers: Vec<_> = (0..2u64)
        .map(|writer| {
            let tree = Arc::clone(&tree);
            let value = value.clone();
            std::thread::spawn(move || {
                for i in 0..4_000u64 {
                    let seqno = 1_000_000 * (writer + 1) + i;
                    tree.insert(format!("w{writer}-{i:06}"), value.clone(), seqno);
                    tree.seal_active_memtable(threshold);
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().expect("writer");
    }
    stop.store(true, Ordering::Relaxed);
    rotator.join().expect("rotator")
}

/// Checks that every sealed memtable the rotator did not seal holds at least
/// `threshold`, and returns the newest id checked. Only the rotator and
/// sealing by size seal in the test, so those were sealed by size.
fn check_sealed(
    tree: &crate::Tree,
    rotated: &BTreeSet<crate::MemtableId>,
    threshold: u64,
) -> Option<crate::MemtableId> {
    let latest = tree.version_history.read().latest_version();
    for mt in latest.sealed_memtables.iter() {
        if !rotated.contains(&mt.id()) {
            assert!(
                mt.size() >= threshold,
                "memtable {} sealed by size holds {} bytes",
                mt.id(),
                mt.size()
            );
        }
    }
    latest.sealed_memtables.newest_id()
}
