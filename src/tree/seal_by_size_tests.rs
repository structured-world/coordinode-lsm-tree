// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Sealing the active memtable by size while other callers rotate it.

use crate::{AbstractTree, AnyTree, Config, SequenceNumberCounter};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Concurrent rotations never make a sealing by size seal a memtable below
/// its threshold: every memtable it seals holds at least the threshold.
/// Guards against the size check and the seal running under separate locks,
/// where a rotation in between leaves a small memtable that is then sealed.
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
    let stop = Arc::new(AtomicBool::new(false));

    // Rotates whatever is active and remembers what it sealed.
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
    let mut by_size = BTreeSet::new();
    let mut newest = None;
    for seqno in 0..4_000u64 {
        tree.insert(format!("key{seqno:06}"), vec![b'v'; 128], seqno);
        let sealed = tree.seal_active_memtable(threshold);
        // Read under the lock that sealed: a newest id that moved is the
        // memtable this call or the rotator sealed since the last call.
        if sealed != newest {
            by_size.extend(sealed);
            newest = sealed;
        }
    }
    stop.store(true, Ordering::Relaxed);
    let rotated = rotator.join().expect("rotator");

    let latest = tree.version_history.read().latest_version();
    let mut checked = 0;
    for mt in latest.sealed_memtables.iter() {
        if by_size.contains(&mt.id()) && !rotated.contains(&mt.id()) {
            assert!(
                mt.size() >= threshold,
                "memtable {} sealed by size holds {} bytes",
                mt.id(),
                mt.size()
            );
            checked += 1;
        }
    }
    assert!(
        checked > 0,
        "self-check: some memtables were sealed by size"
    );
    Ok(())
}
