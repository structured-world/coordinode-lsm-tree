// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::*;
use crate::fs::{Fs, FsOpenOptions, MemFs};
use crate::path::Path;

fn descriptor() -> crate::Result<Item> {
    let file = MemFs::new().open(
        Path::new("/file"),
        &FsOpenOptions::new().read(true).write(true).create(true),
    )?;
    Ok(Arc::from(file))
}

/// A cache of any size keeps as many descriptors as it was given room for:
/// split into more shards than it has room for descriptors, one of a single
/// descriptor refused every one offered, and those of a few evicted one
/// another with room to spare.
#[test]
fn a_small_table_keeps_as_many_descriptors_as_its_capacity() -> crate::Result<()> {
    let item = descriptor()?;
    for capacity in 1..=16 {
        let table = DescriptorTable::new(capacity);
        let ids = (0..capacity as u64).map(|id| GlobalTableId::from((0, id)));
        for id in ids.clone() {
            table.insert_for_table(id, Arc::clone(&item));
        }
        let kept = ids
            .filter(|id| table.access_for_table(id).is_some())
            .count();
        assert_eq!(kept, capacity, "a table of {capacity}");
    }
    Ok(())
}

/// Descriptors past the capacity take the place of others, whatever the
/// number of shards: the table never holds more open than it was told to.
#[test]
fn a_table_holds_no_more_descriptors_than_its_capacity() -> crate::Result<()> {
    let item = descriptor()?;
    for capacity in [0, 1, 7, 31, 32, 100, 256, 1_000] {
        let table = DescriptorTable::new(capacity);
        for id in 0..=4 * capacity as u64 {
            table.insert_for_table(GlobalTableId::from((0, id)), Arc::clone(&item));
            assert!(table.len() <= capacity, "{} of {capacity}", table.len());
        }
    }
    Ok(())
}
