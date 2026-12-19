// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Point reads of a key whose versions span several partitions of a
//! two-level block index.

use super::{Table, Writer};
use crate::table::RecoverParams;
use crate::{Cache, InternalValue, SeqNo, ValueType, fs::StdFs, hash::hash64};
use alloc::sync::Arc;
use tempfile::tempdir;

/// Keys `a`, `m` and `z`; `m` has versions 1..=`VERSIONS`, newest first, so
/// with tiny data blocks and index partitions its versions fill many blocks
/// across several partitions.
const VERSIONS: u64 = 400;

fn table(dir: &std::path::Path) -> crate::Result<Table> {
    let file = dir.join("table");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let mut writer = Writer::new(file.clone(), 0, 0, Arc::clone(&fs))?
        .use_data_block_size(64)
        .use_partitioned_index()
        .use_index_partition_size(64);
    writer.write(InternalValue::from_components(
        b"a".to_vec(),
        b"va".to_vec(),
        1,
        ValueType::Value,
    ))?;
    for seqno in (1..=VERSIONS).rev() {
        writer.write(InternalValue::from_components(
            b"m".to_vec(),
            format!("v{seqno:04}").into_bytes(),
            seqno,
            ValueType::Value,
        ))?;
    }
    writer.write(InternalValue::from_components(
        b"z".to_vec(),
        b"vz".to_vec(),
        5,
        ValueType::Value,
    ))?;
    let (_, checksum) = writer.finish()?.expect("the keys make a table");
    Table::recover(RecoverParams::new(
        file,
        checksum,
        0,
        fs,
        crate::comparator::default_comparator(),
        Arc::new(Cache::with_capacity_bytes(1 << 20)),
    ))
}

/// A version in a later index partition than the key's newest is found: the
/// walk goes on into the next partition when one ends inside the key.
#[test]
fn a_version_in_a_later_partition_is_found() -> crate::Result<()> {
    let dir = tempdir()?;
    let table = table(dir.path())?;
    let key = b"m";
    for seqno in [VERSIONS + 1, VERSIONS / 2, 2] {
        let found = table
            .get(key, seqno, hash64(key))?
            .expect("a version below the snapshot");
        assert_eq!(
            found.key.seqno,
            seqno - 1,
            "the newest version below {seqno}"
        );
        assert_eq!(&*found.value, format!("v{:04}", seqno - 1).as_bytes());
    }
    Ok(())
}

/// The last key of the table, read at a snapshot that sees none of its
/// versions, walks to the end of the last partition and finds nothing; so
/// does a key past the last one.
#[test]
fn a_key_unseen_through_the_last_partition_is_not_found() -> crate::Result<()> {
    let dir = tempdir()?;
    let table = table(dir.path())?;
    assert!(table.get(b"z", 5, hash64(b"z"))?.is_none(), "z is newer");
    assert!(table.get(b"m", 1, hash64(b"m"))?.is_none(), "m is newer");
    assert!(table.get(b"zz", SeqNo::MAX, hash64(b"zz"))?.is_none());
    assert_eq!(
        &*table.get(b"z", SeqNo::MAX, hash64(b"z"))?.expect("z").value,
        b"vz"
    );
    Ok(())
}
