// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Flushing the oldest sealed memtables in portions: on a size-limited L0
//! device two sealed memtables that fit one at a time but not together can
//! only reach the disk one flush each.

#![cfg(feature = "std")]

use lsm_tree::config::LevelRoute;
use lsm_tree::fs::{Fs, MemFs};
use lsm_tree::io::ErrorKind;
use lsm_tree::{AbstractTree, AnyTree, Config, Guard as _, MAX_SEQNO, SequenceNumberCounter};
use rand::RngExt as _;
use std::sync::Arc;

const VALUE_LEN: usize = 1024;

/// The free bytes left on the L0 device after open: room for either sealed
/// memtable below, not for both.
const FREE: u64 = 420 * 1024;

fn key(memtable: u8, i: u32) -> String {
    format!("m{memtable}-{i:06}")
}

fn storage_full(e: &lsm_tree::Error) -> bool {
    matches!(e, lsm_tree::Error::Io(io) if io.kind() == ErrorKind::StorageFull)
}

/// Opens a tree whose L0 lives on a `MemFs` that refuses growth once
/// `FREE` bytes past what the open wrote are taken, and whose other levels
/// live on an unbounded one.
fn open_on_tight_l0() -> lsm_tree::Result<(lsm_tree::Tree, MemFs)> {
    let l0 = MemFs::with_capacity(64 * 1024 * 1024);
    l0.set_full_refuses_growth(true);
    let rest = MemFs::new();
    let any = Config::new(
        "/db",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(l0.clone()))
    .level_routes(vec![LevelRoute {
        levels: 1..7,
        path: "/cold".into(),
        fs: Arc::new(rest),
    }])
    .open()?;
    let AnyTree::Standard(tree) = any else {
        panic!("expected a standard tree");
    };
    let available = l0.available_space(std::path::Path::new("/db"))?;
    let stored = 64 * 1024 * 1024 - available;
    l0.set_capacity(stored + FREE);
    Ok((tree, l0))
}

/// Writes `count` keys of memtable `memtable` with incompressible values, so
/// a table written from them is about as large as the memtable.
fn write(tree: &lsm_tree::Tree, memtable: u8, count: u32, seqno: &mut u64) -> Vec<Vec<u8>> {
    let mut rng = rand::rng();
    (0..count)
        .map(|i| {
            let mut value = vec![0; VALUE_LEN];
            rng.fill(&mut value[..]);
            tree.insert(key(memtable, i), value.clone(), *seqno);
            *seqno += 1;
            value
        })
        .collect()
}

/// Sealed A waits, a pin seals B, and A and B fit the L0 device one at a time
/// but not together: a full flush fails every attempt, flushing the oldest
/// one at a time and compacting it off the device flushes both. Guards
/// against a flush whose combined output exceeds the free space staying
/// stuck for good.
#[test]
fn flushing_the_oldest_one_at_a_time_gets_past_a_full_l0_device() -> lsm_tree::Result<()> {
    let (tree, _l0) = open_on_tight_l0()?;
    let mut seqno = 0;
    let a = write(&tree, 0, 320, &mut seqno);
    tree.rotate_memtable();
    let b = write(&tree, 1, 240, &mut seqno);
    drop(tree.pin());
    assert_eq!(tree.sealed_memtable_count(), 2, "A waits, the pin sealed B");

    for attempt in 0..3 {
        let lock = tree.get_flush_lock();
        match tree.flush(&lock, 0) {
            Err(e) => assert!(storage_full(&e), "attempt {attempt}: {e:?}"),
            Ok(flushed) => panic!("attempt {attempt}: A and B do not fit together: {flushed:?}"),
        }
        assert_eq!(tree.sealed_memtable_count(), 2, "attempt {attempt}");
    }

    let through = tree
        .seal_active_memtable(u64::MAX)
        .expect("A and B are sealed");
    let mut flushes = 0;
    loop {
        let lock = tree.get_flush_lock();
        let Some(flushed) = tree.flush_oldest_within(&lock, 0, 1, through)? else {
            break;
        };
        drop(lock);
        assert!(flushed > 0);
        flushes += 1;
        assert!(flushes <= 2, "one memtable per flush");
        // Moves the flushed table off the L0 device, freeing its room.
        tree.major_compact(u64::MAX, 0)?;
    }
    assert_eq!(flushes, 2);
    assert_eq!(tree.sealed_memtable_count(), 0);

    for (memtable, values) in [(0, &a), (1, &b)] {
        for (i, value) in (0u32..).zip(values.iter()) {
            assert_eq!(
                tree.get(key(memtable, i), MAX_SEQNO)?.as_deref(),
                Some(value.as_slice()),
                "key {i} of memtable {memtable}",
            );
        }
    }
    Ok(())
}

fn open() -> lsm_tree::Result<(lsm_tree::Tree, tempfile::TempDir)> {
    let folder = tempfile::tempdir()?;
    let any = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    let AnyTree::Standard(tree) = any else {
        panic!("expected a standard tree");
    };
    Ok((tree, folder))
}

/// Seals a memtable holding `count` keys of memtable `memtable` and returns
/// its size.
fn seal(tree: &lsm_tree::Tree, memtable: u8, count: u32, seqno: &mut u64) -> u64 {
    write(tree, memtable, count, seqno);
    tree.rotate_memtable()
        .expect("the memtable holds keys")
        .size()
}

/// The memtables sealed after the bound stay sealed, and the call returns
/// `None` once the bounded set is flushed. Guards against a bounded flush
/// chasing memtables sealed after its barrier.
#[test]
fn flushing_stops_at_the_bound() -> lsm_tree::Result<()> {
    let (tree, _folder) = open()?;
    let mut seqno = 0;
    seal(&tree, 0, 10, &mut seqno);
    seal(&tree, 1, 10, &mut seqno);
    let through = tree.seal_active_memtable(1).expect("two are sealed");
    seal(&tree, 2, 10, &mut seqno);
    seal(&tree, 3, 10, &mut seqno);
    assert_eq!(tree.sealed_memtable_count(), 4);

    let lock = tree.get_flush_lock();
    assert!(
        tree.flush_oldest_within(&lock, 0, u64::MAX, through)?
            .is_some()
    );
    assert_eq!(
        tree.sealed_memtable_count(),
        2,
        "only the two sealed up to the bound are flushed"
    );
    assert_eq!(
        tree.flush_oldest_within(&lock, 0, u64::MAX, through)?,
        None,
        "nothing up to the bound is left"
    );
    assert_eq!(tree.sealed_memtable_count(), 2, "the later two stay sealed");
    assert!(tree.flush(&lock, 0)?.is_some());
    assert_eq!(tree.sealed_memtable_count(), 0);
    Ok(())
}

/// A smaller budget on the same sealed list flushes a prefix starting at the
/// same oldest memtable and never a longer one; a budget below the oldest
/// memtable still flushes it alone. Guards against a budget that skips the
/// oldest memtable or stalls below its size.
#[test]
fn a_smaller_budget_flushes_a_shorter_oldest_prefix() -> lsm_tree::Result<()> {
    // Budget, and how many of the three memtables (sizes s0, s1, s2) it
    // flushes: the sum of the oldest ones within it, and at least one.
    type Budget = fn(u64, u64, u64) -> u64;
    let cases: [(Budget, usize); 6] = [
        (|s0, s1, s2| s0 + s1 + s2, 3),
        (|s0, s1, s2| s0 + s1 + s2 - 1, 2),
        (|s0, s1, _| s0 + s1, 2),
        (|s0, _, _| s0, 1),
        (|_, _, _| 1, 1),
        (|_, _, _| 0, 1),
    ];
    for (budget, flushed) in cases {
        let (tree, _folder) = open()?;
        let mut seqno = 0;
        let s0 = seal(&tree, 0, 10, &mut seqno);
        let s1 = seal(&tree, 1, 20, &mut seqno);
        let s2 = seal(&tree, 2, 30, &mut seqno);
        let through = tree.seal_active_memtable(1).expect("three are sealed");
        let budget = budget(s0, s1, s2);

        let lock = tree.get_flush_lock();
        let size = tree.flush_oldest_within(&lock, 0, budget, through)?;
        let expected: u64 = [s0, s1, s2].iter().take(flushed).sum();
        assert_eq!(size, Some(expected), "budget {budget}");
        assert_eq!(tree.sealed_memtable_count(), 3 - flushed, "budget {budget}");
        // The oldest memtables went: each of their keys reads from a table,
        // the rest from a memtable still sealed.
        for memtable in 0..3u8 {
            assert!(
                tree.get(key(memtable, 0), MAX_SEQNO)?.is_some(),
                "budget {budget}, memtable {memtable}"
            );
        }
        assert!(
            tree.table_count() > 0,
            "budget {budget}: the flush wrote a table"
        );
    }
    Ok(())
}

/// An empty active memtable or one below the threshold stays active, and the
/// newest sealed id comes back either way; one at the threshold is sealed.
/// Guards against a writer whose threshold check raced another rotation
/// sealing the next, small memtable.
#[test]
fn sealing_by_size_leaves_a_small_active_memtable() -> lsm_tree::Result<()> {
    let (tree, _folder) = open()?;
    assert_eq!(
        tree.seal_active_memtable(0),
        None,
        "an empty one stays active"
    );
    assert_eq!(tree.sealed_memtable_count(), 0);

    let mut seqno = 0;
    write(&tree, 0, 10, &mut seqno);
    let size = tree.active_memtable().size();
    assert_eq!(
        tree.seal_active_memtable(size + 1),
        None,
        "below the threshold"
    );
    assert_eq!(tree.sealed_memtable_count(), 0);
    let first = tree
        .seal_active_memtable(size)
        .expect("at the threshold it is sealed");
    assert_eq!(tree.sealed_memtable_count(), 1);

    // The race: a writer saw the active memtable pass its threshold, and
    // another caller rotated it before the writer seals. The writer's seal
    // finds the next, small memtable and leaves it.
    write(&tree, 1, 10, &mut seqno);
    let threshold = tree.active_memtable().size();
    tree.rotate_memtable().expect("another caller rotated");
    write(&tree, 2, 1, &mut seqno);
    let newest = tree
        .seal_active_memtable(threshold)
        .expect("two are sealed");
    assert!(newest > first);
    assert_eq!(
        tree.sealed_memtable_count(),
        2,
        "the small memtable stays active"
    );
    assert!(!tree.active_memtable().is_empty());
    Ok(())
}

/// Reads after a partial flush see the newest version of every key: keys
/// overwritten in the memtable left sealed, and a range tombstone there,
/// win over the flushed table. Guards against the remaining memtable losing
/// to a table that holds older data.
#[test]
fn reads_after_a_partial_flush_see_the_newest_versions() -> lsm_tree::Result<()> {
    let (tree, _folder) = open()?;
    for i in 0..10u32 {
        tree.insert(key(0, i), "old", u64::from(i));
    }
    tree.rotate_memtable();
    for i in 0..5u32 {
        tree.insert(key(0, i), "new", 100 + u64::from(i));
    }
    tree.remove_range(key(0, 5), key(0, 8), 200);
    let through = tree.seal_active_memtable(1).expect("two are sealed");

    let check = |stage: &str| -> lsm_tree::Result<()> {
        for i in 0..10u32 {
            let expected = match i {
                0..5 => Some("new"),
                5..8 => None,
                _ => Some("old"),
            };
            assert_eq!(
                tree.get(key(0, i), MAX_SEQNO)?.as_deref(),
                expected.map(str::as_bytes),
                "{stage}: key {i}"
            );
        }
        let scanned: Vec<_> = tree
            .iter(MAX_SEQNO, None)
            .map(|item| item.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())))
            .collect::<Result<_, _>>()?;
        assert_eq!(scanned.len(), 7, "{stage}: the scan");
        Ok(())
    };

    let lock = tree.get_flush_lock();
    assert!(tree.flush_oldest_within(&lock, 0, 1, through)?.is_some());
    assert_eq!(tree.sealed_memtable_count(), 1, "only the older one went");
    check("after the partial flush")?;
    assert!(tree.flush_oldest_within(&lock, 0, 1, through)?.is_some());
    assert_eq!(tree.flush_oldest_within(&lock, 0, 1, through)?, None);
    check("after both")?;
    drop(lock);
    tree.major_compact(u64::MAX, 0)?;
    check("after a compaction")
}
