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

    // Then two writers seal by size while a rotator seals whatever is active.
    let stop = Arc::new(AtomicBool::new(false));
    let rotator = {
        let tree = Arc::clone(&tree);
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let mut rotated = BTreeSet::new();
            while !stop.load(Ordering::Relaxed) {
                if let Some(mt) = tree.rotate_memtable() {
                    rotated.insert(mt.id());
                }
                std::thread::yield_now();
            }
            rotated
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
    let rotated = rotator.join().expect("rotator");

    // Only the rotator and sealing by size seal here, so every sealed
    // memtable the rotator did not seal was sealed by size.
    let latest = tree.version_history.read().latest_version();
    assert!(
        latest.sealed_memtables.iter().any(|mt| mt.id() == sealed),
        "the memtable sealed alone is still sealed"
    );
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
    Ok(())
}
