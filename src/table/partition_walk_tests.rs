// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Point reads through a two-level block index, of a key whose versions
//! span several of its partitions among others.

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
/// seek by seqno lands on the partition that holds it, past the ones holding
/// only newer versions.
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

/// A cached block of another role at a data block's offset is refused by the
/// point read that reaches it, rather than searched as data.
#[test]
fn a_cached_block_of_another_role_fails_the_read() -> crate::Result<()> {
    use crate::table::block::{BlockType, Header};
    use crate::table::block_index::BlockIndex as _;

    let dir = tempdir()?;
    let table = table(dir.path())?;
    let last = table
        .block_index
        .iter()
        .filter_map(Result::ok)
        .last()
        .expect("the table has data blocks");
    table.cache.insert_block(
        table.global_id(),
        last.offset(),
        crate::table::Block {
            header: Header::test_dummy(BlockType::Index),
            data: crate::Slice::from(&[0u8; 64][..]),
        },
    );
    assert!(matches!(
        table.get(b"z", SeqNo::MAX, hash64(b"z")),
        Err(crate::Error::InvalidTag(("BlockType", _)))
    ));
    Ok(())
}

/// A data block that fails its checksum under a partition fails the point
/// read that walks into it, rather than reading as a key not found.
#[test]
fn a_damaged_block_under_a_partition_fails_the_read() -> crate::Result<()> {
    use crate::table::block_index::BlockIndex as _;
    use std::io::{Read, Seek, SeekFrom, Write};

    let dir = tempdir()?;
    let table = table(dir.path())?;
    let last = table
        .block_index
        .iter()
        .filter_map(Result::ok)
        .last()
        .expect("the table has data blocks");
    let (offset, size) = (*last.offset(), u64::from(last.size()));

    // Damaged under the open table: no read has cached the block yet.
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.path().join("table"))?;
    let mut bytes = [0u8; 4];
    file.seek(SeekFrom::Start(offset + size / 2))?;
    file.read_exact(&mut bytes)?;
    file.seek(SeekFrom::Start(offset + size / 2))?;
    file.write_all(&bytes.map(|b| !b))?;
    file.sync_all()?;
    drop(file);

    assert!(
        table.get(b"z", SeqNo::MAX, hash64(b"z")).is_err(),
        "a damaged block is not read as an absent key"
    );
    Ok(())
}
