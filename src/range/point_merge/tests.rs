// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::take_versions;
use crate::{InternalValue, ValueType};

fn version(seqno: u64, value_type: ValueType) -> InternalValue {
    InternalValue::from_components(b"k" as &[u8], b"v" as &[u8], seqno, value_type)
}

/// A source's versions are taken down to its first base; the older ones it
/// hides are left unread.
#[test]
fn take_versions_stops_at_the_first_base() -> crate::Result<()> {
    let mut entries = Vec::new();
    let read = core::cell::Cell::new(0);
    take_versions(
        [
            version(9, ValueType::MergeOperand),
            version(8, ValueType::MergeOperand),
            version(7, ValueType::Tombstone),
            version(6, ValueType::Value),
        ]
        .into_iter()
        .inspect(|_| read.set(read.get() + 1))
        .map(crate::Result::Ok),
        4,
        &mut entries,
    )?;
    let seqnos: Vec<u64> = entries.iter().map(|(_, e)| e.key.seqno).collect();
    assert_eq!(seqnos, [9, 8, 7]);
    assert!(
        entries.iter().all(|&(rank, _)| rank == 4),
        "each version keeps its source's rank"
    );
    assert_eq!(read.get(), 3, "the version below the base is not read");
    Ok(())
}

/// A version of as many levels as its `u8` count allows is walked to its end.
/// Guards against the level number being counted once past the last level.
#[test]
fn merge_walk_over_the_most_levels_ends_without_overflow() {
    use crate::version::{BlobFileList, Level, SuperVersion, Version};
    use alloc::sync::Arc;

    let super_version = SuperVersion {
        active_memtable: Arc::new(crate::Memtable::new(
            0,
            crate::comparator::default_comparator(),
        )),
        sealed_memtables: Arc::default(),
        version: Version::from_levels(
            0,
            crate::TreeType::Standard,
            (0..u8::MAX).map(|_| Level::empty()).collect(),
            BlobFileList::default(),
            crate::blob_tree::FragmentationMap::default(),
        ),
        seqno: 0,
    };
    let mut walk = super::MergeWalk::new(&super_version, b"k", crate::SeqNo::MAX);
    assert!(walk.next_table().is_none(), "no level holds a table");
}

/// A source holding only operands is taken whole.
#[test]
fn take_versions_takes_every_operand_without_a_base() -> crate::Result<()> {
    let mut entries = Vec::new();
    take_versions(
        [
            version(3, ValueType::MergeOperand),
            version(2, ValueType::MergeOperand),
        ]
        .into_iter()
        .map(crate::Result::Ok),
        0,
        &mut entries,
    )?;
    assert_eq!(entries.len(), 2);
    Ok(())
}

/// A failed read ends the take with its error, keeping what came before.
#[test]
fn take_versions_returns_the_error_of_a_failed_read() {
    let mut entries = Vec::new();
    let result = take_versions(
        [
            Ok(version(5, ValueType::MergeOperand)),
            Err(crate::Error::Unrecoverable),
            Ok(version(3, ValueType::Value)),
        ]
        .into_iter(),
        0,
        &mut entries,
    );
    assert!(matches!(result, Err(crate::Error::Unrecoverable)));
    assert_eq!(entries.len(), 1);
}
