#![expect(
    clippy::expect_used,
    reason = "a fixture without the table or the loss it is about fails the test"
)]

use crate::{
    InternalValue, Table, ValueType,
    blob_tree::handle::{BlobIndirection, Stored},
    coding::Encode,
    fs::StdFs,
    table::{RecoverParams, Writer, writer::LinkedFile},
    vlog::ValueHandle,
};
use alloc::sync::Arc;
use test_log::test;

const ROWS: u32 = 200;

fn key(i: u32) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn indirection(i: u32) -> BlobIndirection {
    BlobIndirection {
        vhandle: ValueHandle {
            blob_file_id: 7,
            frame: i,
            index: 0,
        },
        size: 1_000,
        stored: Stored::Frames(500),
    }
}

/// A table of [`ROWS`] rows in many small blocks that lists a blob file, with
/// `value` giving each row its type and bytes.
fn table_of(
    dir: &std::path::Path,
    value: impl Fn(u32) -> (ValueType, Vec<u8>),
) -> crate::Result<Table> {
    table_linking(dir, value, ROWS)
}

/// [`table_of`], its link recording `values` values of the blob file.
fn table_linking(
    dir: &std::path::Path,
    value: impl Fn(u32) -> (ValueType, Vec<u8>),
    values: u32,
) -> crate::Result<Table> {
    let path = dir.join("1");
    let writer = Writer::new(path.clone(), 1, 0, Arc::new(StdFs))?.use_data_block_size(256);
    let (_, checksum) = write_linking(writer, value, values)?;
    open(path, checksum)
}

/// Writes [`ROWS`] rows and the link of `values` values to `writer`'s table.
fn write_linking(
    mut writer: Writer,
    value: impl Fn(u32) -> (ValueType, Vec<u8>),
    values: u32,
) -> crate::Result<(crate::TableId, crate::Checksum)> {
    for i in 0..ROWS {
        let (value_type, bytes) = value(i);
        writer.write(InternalValue::from_components(key(i), bytes, 1, value_type))?;
    }
    writer.link_blob_file(LinkedFile {
        blob_file_id: 7,
        len: values as usize,
        bytes: u64::from(values) * 1_000,
        on_disk_bytes: u64::from(values) * 500,
        block_bytes: 0,
        first_key: key(0).into(),
        last_key: key(ROWS - 1).into(),
    });
    Ok(writer.finish()?.expect("the table is written"))
}

fn open(path: std::path::PathBuf, checksum: crate::Checksum) -> crate::Result<Table> {
    Table::recover(RecoverParams::new(
        path,
        checksum,
        1,
        Arc::new(StdFs),
        crate::comparator::default_comparator(),
        Arc::new(crate::Cache::with_capacity_bytes(0)),
    ))
}

/// Checks that the block holding `i` alone was found lost, and names it.
fn assert_lost_alone(table: &Table, i: u32) -> crate::Result<()> {
    let lost = table.find_lost_blocks()?.expect("a block is lost");
    assert_eq!(lost.ranges.len(), 1);
    assert!(lost.contains(table.punch_offset_for(&key(i))?));
    assert!(!lost.contains(table.punch_offset_for(&key(i / 2))?));
    let comparator = crate::comparator::default_comparator();
    let ranges = table.damaged_ranges_with(Some(&lost));
    assert!(
        ranges.iter().any(|range| range
            .highest_lost_of(&key(i), comparator.as_ref())
            .is_some()),
        "{ranges:?}"
    );
    Ok(())
}

/// A row whose blob reference does not decode loses its block, whichever way
/// it is malformed: the compaction could not follow the reference either.
#[test]
fn block_with_a_malformed_reference_is_lost() -> crate::Result<()> {
    let whole = indirection(100).encode_into_vec();
    let mut cut = whole.clone();
    cut.pop();
    // The stored word, two bytes, has its kind in the low bits of the first.
    let mut unknown_kind = whole;
    *unknown_kind
        .iter_mut()
        .nth_back(1)
        .expect("a reference has a stored word") |= 3;
    let malformed = [
        (ValueType::Indirection, cut),
        (ValueType::Indirection, unknown_kind),
        (ValueType::Indirection, Vec::new()),
        // A row of one field, its descriptor cut off.
        (ValueType::CellRow, vec![1, 0, 1, 1]),
    ];
    for bad in malformed {
        let dir = tempfile::tempdir()?;
        let table = table_of(dir.path(), |i| {
            if i == 100 {
                bad.clone()
            } else {
                (ValueType::Indirection, indirection(i).encode_into_vec())
            }
        })?;
        assert_lost_alone(&table, 100)?;
    }
    Ok(())
}

/// The values the blocks found lost in `table` held, as its links tell.
fn lost_values(table: &Table) -> crate::Result<usize> {
    let lost = table.find_lost_blocks()?.expect("a block is lost");
    Ok(lost.references.garbage.get(&7).map_or(0, |entry| entry.len))
}

/// Counts the bytes read from the file, and paces nothing.
#[derive(Default)]
struct Counted(core::sync::atomic::AtomicU64);

impl crate::table::util::ReadPacer for Counted {
    fn active(&self) -> bool {
        false
    }

    fn pace(&self, _offset: u64, _len: u64) {}

    fn read_bytes(&self, len: u64) {
        self.0.fetch_add(len, core::sync::atomic::Ordering::Relaxed);
    }
}

/// The search tells every byte it reads and no other: a row group whose
/// directory is damaged costs the two reads of the directory, not its pages,
/// an intact one its directory twice, and the blob links are read too.
#[test]
fn search_tells_the_bytes_it_reads_and_no_other() -> crate::Result<()> {
    let columnar: &[bool] = if cfg!(feature = "columnar") {
        &[false, true]
    } else {
        &[false]
    };
    for &columnar in columnar {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("1");
        let writer = Writer::new(path.clone(), 1, 0, Arc::new(StdFs))?.use_data_block_size(1_024);
        #[cfg(feature = "columnar")]
        let writer = writer.use_columnar(columnar);
        let (_, checksum) = write_linking(writer, reference, ROWS)?;
        let table = open(path, checksum)?;
        assert_eq!(table.metadata.columnar, columnar);

        let damaged = table.punch_offset_for(&key(100))?;
        let mut expected = u64::from(table.regions.linked_blob_files.expect("links").size());
        for unit in table.untraced_index_walk() {
            let unit = unit?;
            let blocks = table.data_unit_blocks(unit.as_ref())?;
            let sizes = blocks.iter().map(|(block, _)| u64::from(block.size()));
            // A row block is its unit's only one.
            let first = sizes.clone().next().expect("a unit has a block");
            expected += if unit.offset().0 == damaged {
                2 * first
            } else if columnar {
                first + sizes.sum::<u64>()
            } else {
                first
            };
        }
        invert(&table.path, damaged + 10)?;

        let counted = Arc::new(Counted::default());
        let pacer: crate::table::util::Pacer = counted.clone();
        let lost = table.find_lost_blocks_paced(Some(&pacer), &|_| Ok(true))?;
        assert!(lost.is_some_and(|lost| lost.contains(damaged)));
        let read = counted.0.load(core::sync::atomic::Ordering::Relaxed);
        assert_eq!(read, expected, "columnar: {columnar}");
    }
    Ok(())
}

/// Inverts 40 bytes at `offset`: more than the parity of a block recovers.
fn invert(path: &std::path::Path, offset: u64) -> std::io::Result<()> {
    let mut bytes = std::fs::read(path)?;
    let at = usize::try_from(offset).expect("a small file");
    for byte in bytes.iter_mut().skip(at).take(40) {
        *byte ^= 0xFF;
    }
    std::fs::write(path, bytes)
}

fn reference(i: u32) -> (ValueType, Vec<u8>) {
    (ValueType::Indirection, indirection(i).encode_into_vec())
}

/// What a lost block referenced is told by the table's links less the rows
/// read back. Links that are damaged too, or that record less than those rows
/// hold, tell nothing: the values stay counted as live. A refused read of them
/// fails the search.
#[test]
fn references_of_a_lost_block_are_unknown_where_the_links_do_not_tell() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};

    let dir = tempfile::tempdir()?;
    let table = table_of(dir.path(), reference)?;
    let block = table.punch_offset_for(&key(100))?;
    let held = (0..ROWS)
        .map(|i| table.punch_offset_for(&key(i)))
        .collect::<crate::Result<Vec<_>>>()?
        .into_iter()
        .filter(|&at| at == block)
        .count();
    invert(&table.path, block + 40)?;
    assert_eq!(lost_values(&table)?, held);

    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    let mut params = RecoverParams::new(
        (*table.path).clone(),
        table.checksum(),
        1,
        Arc::new(fault),
        crate::comparator::default_comparator(),
        Arc::new(crate::Cache::with_capacity_bytes(0)),
    );
    params.tree_id = 1;
    let refusing = Table::recover(params)?;
    let links = refusing
        .regions
        .linked_blob_files
        .expect("links")
        .offset()
        .0;
    injector.arm(
        FaultRule::new(
            FaultOp::ReadAt,
            Fault::Error(crate::io::ErrorKind::PermissionDenied),
        )
        .at_offset(links)
        .once(),
    );
    let refused = refusing.find_lost_blocks().map(|_| ());
    assert!(
        matches!(&refused, Err(crate::Error::Io(e))
            if e.kind() == crate::io::ErrorKind::PermissionDenied),
        "{refused:?}"
    );
    assert!(refusing.lost_blocks().is_none());

    invert(&table.path, links + 20)?;
    let damaged = open((*table.path).clone(), table.checksum())?;
    assert_eq!(lost_values(&damaged)?, 0);

    // Each row names a frame of its own, of which the table records fewer.
    let dir = tempfile::tempdir()?;
    let short = table_linking(dir.path(), reference, 10)?;
    invert(&short.path, short.punch_offset_for(&key(100))? + 40)?;
    assert_eq!(lost_values(&short)?, 0);
    Ok(())
}

/// Lost from its first block on, a view cut to a key has lost nothing below
/// that key, and leaves the values its lost blocks held counted as live.
#[test]
fn first_block_lost_of_a_cut_view_marks_from_the_cut_on() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let table = table_of(dir.path(), reference)?;
    let block = table.punch_offset_for(&key(100))?;
    // Within the block, so that the view starts inside it.
    let bound = (0..ROWS)
        .rev()
        .find(|&i| {
            table
                .punch_offset_for(&key(i))
                .is_ok_and(|offset| offset == block)
        })
        .expect("a key of the block");
    let view = table.reopen_restricted(key(bound).into())?;
    invert(&table.path, block + 40)?;
    let lost = view.find_lost_blocks()?.expect("a block is lost");
    let starts: Vec<_> = lost.ranges.iter().map(crate::DamagedRange::start).collect();
    assert_eq!(starts, [&crate::UserKey::from(key(bound))]);
    assert_eq!(lost_values(&view)?, 0);
    Ok(())
}

/// A block that fails once and then reads is not lost.
#[test]
fn block_that_reads_the_second_time_is_not_lost() -> crate::Result<()> {
    use core::sync::atomic::{AtomicU32, Ordering};

    let dir = tempfile::tempdir()?;
    let written = table_of(dir.path(), |_| (ValueType::Value, vec![b'v'; 20]))?;
    let fault = crate::fs::FaultFs::new(StdFs);
    let injector = fault.injector();
    let table = Table::recover(RecoverParams::new(
        (*written.path).clone(),
        written.checksum(),
        1,
        Arc::new(fault),
        crate::comparator::default_comparator(),
        Arc::new(crate::Cache::with_capacity_bytes(0)),
    ))?;
    let block = table.punch_offset_for(&key(100))?;
    let reads = Arc::new(AtomicU32::new(0));
    let (path, seen) = ((*written.path).clone(), Arc::clone(&reads));
    injector.hook_read_at(
        "1",
        block,
        Arc::new(move || {
            // Damaged for the first read, and as written again for the second.
            if seen.fetch_add(1, Ordering::SeqCst) < 2 {
                invert(&path, block + 40).expect("the table is live");
            }
        }),
    );
    assert!(table.find_lost_blocks()?.is_none());
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    Ok(())
}

/// A table put back while a search reads it is searched again: what the search
/// found is no longer in the file.
#[test]
fn search_during_which_the_table_is_put_back_starts_over() -> crate::Result<()> {
    use core::sync::atomic::{AtomicU32, Ordering};

    let dir = tempfile::tempdir()?;
    let written = table_of(dir.path(), |_| (ValueType::Value, vec![b'v'; 20]))?;
    let fault = crate::fs::FaultFs::new(StdFs);
    let injector = fault.injector();
    let table = Table::recover(RecoverParams::new(
        (*written.path).clone(),
        written.checksum(),
        1,
        Arc::new(fault),
        crate::comparator::default_comparator(),
        Arc::new(crate::Cache::with_capacity_bytes(0)),
    ))?;
    let block = table.punch_offset_for(&key(100))?;
    invert(&written.path, block + 40)?;
    let reads = Arc::new(AtomicU32::new(0));
    let (path, seen) = ((*written.path).clone(), Arc::clone(&reads));
    let searched = table.clone();
    injector.hook_read_at(
        "1",
        block,
        Arc::new(move || match seen.fetch_add(1, Ordering::SeqCst) {
            // The two reads of the first search see the damage, which the
            // second one does not.
            0 => {
                searched.0.lost_blocks.forget();
            }
            2 => invert(&path, block + 40).expect("the table is live"),
            _ => {}
        }),
    );
    assert!(table.find_lost_blocks()?.is_none());
    assert!(table.lost_blocks().is_none());
    assert_eq!(reads.load(Ordering::SeqCst), 3);
    // The hook holds the table.
    injector.clear();
    Ok(())
}

/// A damaged block without parity has no frame to write back in its place.
#[test]
fn damaged_block_without_parity_has_no_recovered_frame() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let table = table_of(dir.path(), reference)?;
    let block = table.punch_offset_for(&key(100))?;
    invert(&table.path, block + 40)?;
    assert_eq!(crate::verify::recovered_frame(&table, block)?, None);
    Ok(())
}

/// Lost rows that pointed at no blob file charge none: every value the links
/// record was read back.
#[test]
fn lost_block_of_plain_values_releases_no_blob_value() -> crate::Result<()> {
    let plain = |i| {
        if (80..120).contains(&i) {
            (ValueType::Value, vec![b'v'; 20])
        } else {
            reference(i)
        }
    };
    let dir = tempfile::tempdir()?;
    let table = table_linking(dir.path(), plain, ROWS - 40)?;
    invert(&table.path, table.punch_offset_for(&key(100))? + 40)?;
    let lost = table.find_lost_blocks()?.expect("a block is lost");
    assert!(lost.references.garbage.get(&7).is_none());
    Ok(())
}

/// Only damaged data blocks can be given up: a cut is refused over damage to
/// another section, with a damaged data block beside it or without.
#[test]
fn cut_past_damage_is_refused_when_another_section_is_damaged() -> crate::Result<()> {
    for block_too in [false, true] {
        let dir = tempfile::tempdir()?;
        let table = table_of(dir.path(), reference)?;
        let links = table.regions.linked_blob_files.expect("links").offset().0;
        invert(&table.path, links + 20)?;
        if block_too {
            invert(&table.path, table.punch_offset_for(&key(150))? + 40)?;
        }
        assert_cut_refused(&table);
    }
    Ok(())
}

fn assert_cut_refused(table: &Table) {
    let refused = table
        .cut_to(key(50).into(), Some(&|_| Ok(true)))
        .map(|_| ());
    assert!(
        matches!(
            refused,
            Err(crate::Error::CutOverDamage {
                file: crate::TreeFile::Table(1),
                ..
            })
        ),
        "{refused:?}"
    );
}

/// Blob links carry no checksum, so damage to one that still parses shows only
/// against the rows: a cut past a damaged block, whose digest would name the
/// links as the table's content, is refused when they name another blob file,
/// fewer values or a narrower span of keys than the readable rows do, and made
/// when they are whole.
#[test]
fn cut_past_damage_is_refused_when_blob_links_miss_what_rows_reference() -> crate::Result<()> {
    // Of the one record after the count: nothing, the lowest byte of the blob
    // file's id, that of the number of values, and the last of its first key,
    // which follows five numbers and the key's length.
    let first_key_end = 4 + 5 * 8 + 2 + key(0).len() - 1;
    // 7 becomes 6, 200 becomes 72, and `key00000` becomes `key00001`.
    for changed in [
        None,
        Some((4, 1)),
        Some((4 + 8, 0x80)),
        Some((first_key_end, 1)),
    ] {
        let dir = tempfile::tempdir()?;
        let table = table_of(dir.path(), reference)?;
        let links = table.regions.linked_blob_files.expect("links").offset().0;
        if let Some((at, bits)) = changed {
            let mut bytes = std::fs::read(&*table.path)?;
            let at = usize::try_from(links).expect("a small file") + at;
            *bytes.get_mut(at).expect("within the record") ^= bits;
            std::fs::write(&*table.path, bytes)?;
        }
        invert(&table.path, table.punch_offset_for(&key(150))? + 40)?;
        if changed.is_some() {
            assert_cut_refused(&table);
        } else {
            let (_, excised) = table.cut_to(key(50).into(), Some(&|_| Ok(true)))?;
            assert_eq!(excised.len(), 1);
        }
    }
    Ok(())
}

/// A walk past lost blocks leaves them out from either end, wherever it is
/// started over, and gives every other block once.
#[test]
fn walk_past_lost_blocks_leaves_them_out_from_both_ends() -> crate::Result<()> {
    use crate::table::block_index::{BlockIndex, BlockIndexIter};

    let dir = tempfile::tempdir()?;
    let table = table_of(dir.path(), |_| (ValueType::Value, vec![b'v'; 20]))?;
    let block = usize::try_from(table.punch_offset_for(&key(100))?).expect("a small file");
    crate::test_forge::forge_undecodable_last_entry(&table.path, block, 0xEE)?;
    let lost = table.find_lost_blocks()?.expect("a block is lost");

    let offsets =
        |walk: &mut dyn Iterator<Item = crate::Result<crate::table::KeyedBlockHandle>>| {
            walk.map(|handle| handle.map(|handle| handle.offset().0))
                .collect::<crate::Result<Vec<_>>>()
        };
    let every = offsets(&mut table.block_index.iter())?;
    let mut readable = every.clone();
    readable.retain(|&offset| !lost.contains(offset));
    assert_eq!(readable.len() + 1, every.len());

    let mut walk = table
        .block_index
        .iter()
        .past_lost(Arc::clone(&lost))
        .with_charge(crate::table::util::ReadCharge::Maintenance);
    assert_eq!(offsets(&mut walk)?, readable);
    walk.rewind();
    let mut backward = offsets(&mut walk.by_ref().rev())?;
    backward.reverse();
    assert_eq!(backward, readable);
    walk.rewind();
    let fd = crate::table::util::LookupFd::default();
    let mut through_fd = offsets(&mut core::iter::from_fn(|| walk.next_back_with(&fd)))?;
    through_fd.reverse();
    assert_eq!(through_fd, readable);

    // Between the keys the lost block held there is no block to read.
    walk.rewind();
    assert!(walk.seek_lower(&key(100), crate::SeqNo::MAX));
    assert!(walk.seek_upper(&key(100), crate::SeqNo::MAX));
    assert!(!offsets(&mut walk)?.contains(&(block as u64)));
    Ok(())
}

/// A block whose last entry does not decode under a valid checksum is lost:
/// taken for the end of the block, the entry would be gone without a mark.
#[test]
fn block_with_an_undecodable_entry_is_lost() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let table = table_of(dir.path(), |_| (ValueType::Value, vec![b'v'; 20]))?;
    let block = usize::try_from(table.punch_offset_for(&key(100))?).expect("a small file");
    // A value type no row has.
    crate::test_forge::forge_undecodable_last_entry(&table.path, block, 0xEE)?;
    assert_lost_alone(&table, 100)
}
