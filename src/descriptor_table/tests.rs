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

/// A descriptor opened before its file was replaced and offered after the
/// replacement's removal is not kept: later reads would go on through the old
/// file. One opened after the removal is.
#[test]
fn cache_opened_descriptor_from_before_a_removal_is_not_kept() -> crate::Result<()> {
    let item = descriptor()?;
    let table = DescriptorTable::new(16);
    let id = GlobalTableId::from((0, 1));

    let seen = table.table_epoch();
    table.remove_for_table(&id);
    table.cache_opened_table(&id, Arc::clone(&item), seen);
    assert!(table.access_for_table(&id).is_none());
    table.cache_opened_table_scan(&id, Arc::clone(&item), seen);
    assert!(table.access_for_table_scan(&id).is_none());

    let seen = table.table_epoch();
    table.cache_opened_table(&id, Arc::clone(&item), seen);
    table.cache_opened_table_scan(&id, Arc::clone(&item), seen);
    assert!(table.access_for_table(&id).is_some());
    assert!(table.access_for_table_scan(&id).is_some());

    for read_ahead in [ReadAhead::Kernel, ReadAhead::Off] {
        let seen = table.blob_epoch();
        table.remove_for_blob_file(&id);
        table.cache_opened_blob_file(&id, Arc::clone(&item), read_ahead, seen);
        assert!(table.access_for_blob_file(&id, read_ahead).is_none());

        let seen = table.blob_epoch();
        table.cache_opened_blob_file(&id, Arc::clone(&item), read_ahead, seen);
        assert!(table.access_for_blob_file(&id, read_ahead).is_some());
    }
    Ok(())
}

/// A descriptor from before its file was replaced leaves the replacement's,
/// opened meanwhile, cached: it is judged before it is put in, so no read gets
/// it even for a moment.
#[test]
fn cache_opened_descriptor_from_before_a_removal_leaves_a_later_one_cached() -> crate::Result<()> {
    let (old, new) = (descriptor()?, descriptor()?);
    let table = DescriptorTable::new(16);
    let id = GlobalTableId::from((0, 1));
    let is_new = |kept: Option<Item>| kept.is_some_and(|kept| Arc::ptr_eq(&kept, &new));

    let seen = table.table_epoch();
    table.remove_for_table(&id);
    table.cache_opened_table(&id, Arc::clone(&new), table.table_epoch());
    table.cache_opened_table(&id, Arc::clone(&old), seen);
    assert!(is_new(table.access_for_table(&id)));
    table.cache_opened_table_scan(&id, Arc::clone(&new), table.table_epoch());
    table.cache_opened_table_scan(&id, Arc::clone(&old), seen);
    assert!(is_new(table.access_for_table_scan(&id)));

    for read_ahead in [ReadAhead::Kernel, ReadAhead::Off] {
        let seen = table.blob_epoch();
        table.remove_for_blob_file(&id);
        table.cache_opened_blob_file(&id, Arc::clone(&new), read_ahead, table.blob_epoch());
        table.cache_opened_blob_file(&id, Arc::clone(&old), read_ahead, seen);
        assert!(is_new(table.access_for_blob_file(&id, read_ahead)));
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
