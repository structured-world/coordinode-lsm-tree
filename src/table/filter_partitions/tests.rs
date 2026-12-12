use super::FilterPartitions;
use crate::comparator::default_comparator;
use crate::table::block::{Block, BlockType, Header};
use crate::table::{BlockHandle, BlockOffset, IndexBlock, KeyedBlockHandle};

/// An index of partitions ending at `ends`, each 100 bytes long.
fn partitions(ends: &[&[u8]]) -> crate::Result<FilterPartitions> {
    let handles: Vec<KeyedBlockHandle> = ends
        .iter()
        .zip(0u64..)
        .map(|(end, i)| {
            KeyedBlockHandle::new(
                (*end).into(),
                0,
                BlockHandle::new(BlockOffset(i * 100), 100),
            )
        })
        .collect();
    let mut bytes = Vec::new();
    IndexBlock::encode_into(&mut bytes, &handles)?;
    let index = IndexBlock::new(Block {
        data: bytes.into(),
        header: Header::test_dummy(BlockType::Index),
    });
    FilterPartitions::decode(&index, default_comparator())
}

/// Every entry decodes to its last key and handle, in order.
#[test]
fn decoding_keeps_each_partitions_last_key_and_handle() -> crate::Result<()> {
    let decoded = partitions(&[b"b", b"dd", b"f"])?;
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded.end_key(0), Some(&b"b"[..]));
    assert_eq!(decoded.end_key(1), Some(&b"dd"[..]));
    assert_eq!(decoded.end_key(2), Some(&b"f"[..]));
    assert_eq!(decoded.end_key(3), None);
    let second = decoded.handle(1).map(|h| (*h.offset(), h.size()));
    assert_eq!(second, Some((100, 100)));
    assert!(decoded.handle(3).is_none());
    assert_eq!(decoded.handles().len(), 3);
    Ok(())
}

/// An index written with restart points apart stores the keys between them as
/// a prefix shared with the restart key and their own rest: the decode joins
/// the two into each partition's whole last key.
#[test]
fn keys_stored_with_a_shared_prefix_decode_whole() -> crate::Result<()> {
    let ends: [&[u8]; 4] = [b"user:0001", b"user:0002", b"user:0010", b"user:0100"];
    let handles: Vec<KeyedBlockHandle> = ends
        .iter()
        .zip(0u64..)
        .map(|(end, i)| {
            KeyedBlockHandle::new(
                (*end).into(),
                0,
                BlockHandle::new(BlockOffset(i * 100), 100),
            )
        })
        .collect();
    let mut bytes = Vec::new();
    IndexBlock::encode_into_with_restart_interval(&mut bytes, &handles, 4)?;
    let index = IndexBlock::new(Block {
        data: bytes.into(),
        header: Header::test_dummy(BlockType::Index),
    });
    let decoded = FilterPartitions::decode(&index, default_comparator())?;
    assert_eq!(decoded.len(), ends.len());
    for (at, end) in ends.iter().enumerate() {
        assert_eq!(decoded.end_key(at), Some(*end), "partition {at}");
    }
    assert_eq!(decoded.seek(b"user:0003", default_comparator().as_ref()), 2);
    Ok(())
}

/// A trailer that claims every entry a u32 can count fails the decode, and
/// reserves nothing for the entries the block does not hold: reserving from
/// the trailer would ask for some 80 GB before the count check.
#[test]
fn an_inflated_entry_count_fails_without_reserving_for_it() -> crate::Result<()> {
    let handles = [KeyedBlockHandle::new(
        (*b"b").into(),
        0,
        BlockHandle::new(BlockOffset(0), 100),
    )];
    let mut bytes = Vec::new();
    IndexBlock::encode_into(&mut bytes, &handles)?;
    // The trailer ends with the entry count, a little-endian u32.
    let count_at = bytes.len() - core::mem::size_of::<u32>();
    bytes
        .get_mut(count_at..)
        .ok_or(crate::Error::InvalidTrailer)?
        .copy_from_slice(&u32::MAX.to_le_bytes());
    let index = IndexBlock::new(Block {
        data: bytes.into(),
        header: Header::test_dummy(BlockType::Index),
    });
    assert!(matches!(
        FilterPartitions::decode(&index, default_comparator()),
        Err(crate::Error::InvalidTrailer)
    ));
    Ok(())
}

/// An entry with a marker no build writes (2 and 3 were never released) fails
/// the decode with an error in every build: bytes read from a table are never
/// asserted on, so a checksum-valid but stale index cannot panic an open.
#[test]
fn a_stale_entry_marker_fails_the_decode_in_every_build() -> crate::Result<()> {
    let handles = [KeyedBlockHandle::new(
        (*b"b").into(),
        0,
        BlockHandle::new(BlockOffset(0), 100),
    )];
    let mut bytes = Vec::new();
    IndexBlock::encode_into(&mut bytes, &handles)?;
    *bytes.first_mut().ok_or(crate::Error::InvalidTrailer)? = 2;
    let index = IndexBlock::new(Block {
        data: bytes.into(),
        header: Header::test_dummy(BlockType::Index),
    });
    assert!(matches!(
        FilterPartitions::decode(&index, default_comparator()),
        Err(crate::Error::InvalidTrailer)
    ));
    Ok(())
}

/// A key finds the first partition whose last key is at or past it: the one
/// holding it, or the count when it sorts past every partition.
#[test]
fn a_key_seeks_the_first_partition_ending_at_or_past_it() -> crate::Result<()> {
    let decoded = partitions(&[b"b", b"dd", b"f"])?;
    let cmp = default_comparator();
    let cmp = cmp.as_ref();
    assert_eq!(decoded.seek(b"a", cmp), 0);
    assert_eq!(decoded.seek(b"b", cmp), 0, "a partition's own last key");
    assert_eq!(decoded.seek(b"c", cmp), 1);
    assert_eq!(decoded.seek(b"dd", cmp), 1);
    assert_eq!(decoded.seek(b"de", cmp), 2);
    assert_eq!(decoded.seek(b"f", cmp), 2);
    assert_eq!(decoded.seek(b"g", cmp), 3, "past the last partition");
    Ok(())
}
