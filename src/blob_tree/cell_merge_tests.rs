// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Merge operands over rows written as cells, folded through a cell merge
//! operator: the objects of the columns a merge keeps are never read, by a
//! projected read or by the compaction that folds the operands.

use super::field_row::{BaseCells, FIRST_FIELD_COLUMN, Field, MergedCell};
use super::*;
use crate::fs::{Fs, FsDirEntry, FsFile, FsMetadata, FsOpenOptions, StdFs};
use crate::{AbstractTree, SeqNo, UserValue};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use test_log::test;

/// A small field kept in the row.
const STATUS: u16 = FIRST_FIELD_COLUMN;
/// A large field kept in a blob file.
const BODY: u16 = FIRST_FIELD_COLUMN + 1;
/// Cells at or above this many bytes go to a blob file.
const THRESHOLD: u32 = 64;

/// Merges rows written as cells field by field: an operand names the column
/// it sets by its first byte (`S` the status, `B` the body) and carries the
/// new value after it; every other column of the base is kept. Over no base
/// the row starts empty. Two operands read the base: `A` appends its bytes to
/// the base's status, `L` sets the status to the base body's length in
/// decimal. A base stored whole merges as [`Concat`] does.
struct SetColumns;

impl crate::MergeOperator for SetColumns {
    fn merge(
        &self,
        key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<UserValue> {
        crate::MergeOperator::merge(&Concat, key, base, operands)
    }

    fn merges_cells(&self) -> bool {
        true
    }

    fn merge_cells(
        &self,
        _key: &[u8],
        base: Option<&BaseCells<'_>>,
        operands: &[&[u8]],
    ) -> crate::Result<Vec<MergedCell>> {
        // A column as the operands so far left it, else as the base has it:
        // the chain folded in parts gives what it gives whole.
        let read = |set: &[(u16, UserValue)], column| -> crate::Result<Vec<u8>> {
            if let Some((_, value)) = set.iter().find(|(c, _)| *c == column) {
                return Ok(value.to_vec());
            }
            Ok(match base {
                Some(base) => base.cell(column)?.map_or_else(Vec::new, |v| v.to_vec()),
                None => Vec::new(),
            })
        };
        let mut set: Vec<(u16, UserValue)> = Vec::new();
        for operand in operands {
            let (column, value) = match operand.split_first() {
                Some((b'S', value)) => (STATUS, value.to_vec()),
                Some((b'B', value)) => (BODY, value.to_vec()),
                Some((b'A', value)) => (STATUS, [read(&set, STATUS)?, value.to_vec()].concat()),
                Some((b'L', _)) => (STATUS, read(&set, BODY)?.len().to_string().into_bytes()),
                _ => return Err(crate::Error::MergeOperator),
            };
            set.retain(|(c, _)| *c != column);
            set.push((column, UserValue::from(value)));
        }
        let mut merged: Vec<MergedCell> = base
            .into_iter()
            .flat_map(BaseCells::columns)
            .filter(|column| set.iter().all(|(c, _)| *c != column.column))
            .map(|column| MergedCell::Kept(column.column))
            .collect();
        merged.extend(set.into_iter().map(|(column, bytes)| MergedCell::Value {
            column,
            tag: crate::table::column_type::TypeTag::Bytes,
            bytes,
        }));
        Ok(merged)
    }
}

/// Merges cells as [`SetColumns`] does and refuses a base stored whole, as an
/// operator with no meaning for whole values would.
struct CellsOnly;

impl crate::MergeOperator for CellsOnly {
    fn merge(
        &self,
        _key: &[u8],
        _base: Option<&[u8]>,
        _operands: &[&[u8]],
    ) -> crate::Result<UserValue> {
        Err(crate::Error::MergeOperator)
    }

    fn merges_cells(&self) -> bool {
        true
    }

    fn merge_cells(
        &self,
        key: &[u8],
        base: Option<&BaseCells<'_>>,
        operands: &[&[u8]],
    ) -> crate::Result<Vec<MergedCell>> {
        crate::MergeOperator::merge_cells(&SetColumns, key, base, operands)
    }
}

/// Appends each operand to the whole value it merges onto.
struct Concat;

impl crate::MergeOperator for Concat {
    fn merge(
        &self,
        _key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<UserValue> {
        let mut out = base.map_or_else(Vec::new, <[u8]>::to_vec);
        for operand in operands {
            out.extend_from_slice(operand);
        }
        Ok(out.into())
    }
}

/// Bytes read from each file, by path.
#[derive(Clone, Default)]
struct Reads(Arc<Mutex<HashMap<PathBuf, u64>>>);

impl Reads {
    /// Bytes read from blob file `id` since the last reset.
    fn of_blob_file(&self, id: crate::vlog::BlobFileId) -> u64 {
        let name = id.to_string();
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(path, _)| path.file_name().is_some_and(|n| n.to_str() == Some(&name)))
            .filter(|(path, _)| path.parent().is_some_and(|p| p.ends_with("blobs")))
            .map(|(_, bytes)| *bytes)
            .sum()
    }

    fn reset(&self) {
        self.0.lock().unwrap().clear();
    }
}

/// A backend over [`StdFs`] that counts the bytes read from every file.
struct CountingReads(Reads);

/// A file of a [`CountingReads`]: no descriptor is handed out, so every read
/// goes through [`FsFile::read_at`] and is counted.
struct CountedFile {
    inner: Box<dyn FsFile>,
    path: PathBuf,
    reads: Reads,
}

impl CountedFile {
    fn count(&self, bytes: usize) {
        *self
            .reads
            .0
            .lock()
            .unwrap()
            .entry(self.path.clone())
            .or_default() += bytes as u64;
    }
}

impl std::io::Read for CountedFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.count(n);
        Ok(n)
    }
}

impl std::io::Write for CountedFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl std::io::Seek for CountedFile {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(pos)
    }
}

impl FsFile for CountedFile {
    fn sync_all(&self) -> crate::io::Result<()> {
        self.inner.sync_all()
    }
    fn sync_data(&self) -> crate::io::Result<()> {
        self.inner.sync_data()
    }
    fn sync_all_with(&self, mode: crate::fs::SyncMode) -> crate::io::Result<()> {
        self.inner.sync_all_with(mode)
    }
    fn sync_data_with(&self, mode: crate::fs::SyncMode) -> crate::io::Result<()> {
        self.inner.sync_data_with(mode)
    }
    fn metadata(&self) -> crate::io::Result<FsMetadata> {
        self.inner.metadata()
    }
    fn hard_link_count(&self) -> crate::io::Result<u64> {
        self.inner.hard_link_count()
    }
    fn set_len(&self, size: u64) -> crate::io::Result<()> {
        self.inner.set_len(size)
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> crate::io::Result<usize> {
        let n = self.inner.read_at(buf, offset)?;
        self.count(n);
        Ok(n)
    }
    fn lock_exclusive(&self) -> crate::io::Result<()> {
        self.inner.lock_exclusive()
    }
    fn try_lock_exclusive(&self) -> crate::io::Result<bool> {
        self.inner.try_lock_exclusive()
    }
}

impl Fs for CountingReads {
    fn open(&self, path: &Path, opts: &FsOpenOptions) -> crate::io::Result<Box<dyn FsFile>> {
        Ok(Box::new(CountedFile {
            inner: StdFs.open(path, opts)?,
            path: path.to_path_buf(),
            reads: self.0.clone(),
        }))
    }
    fn create_dir_all(&self, path: &Path) -> crate::io::Result<()> {
        StdFs.create_dir_all(path)
    }
    fn read_dir(&self, path: &Path) -> crate::io::Result<Vec<FsDirEntry>> {
        StdFs.read_dir(path)
    }
    fn remove_file(&self, path: &Path) -> crate::io::Result<()> {
        StdFs.remove_file(path)
    }
    fn remove_dir_all(&self, path: &Path) -> crate::io::Result<()> {
        StdFs.remove_dir_all(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> crate::io::Result<()> {
        StdFs.rename(from, to)
    }
    fn metadata(&self, path: &Path) -> crate::io::Result<FsMetadata> {
        StdFs.metadata(path)
    }
    fn sync_directory(&self, path: &Path) -> crate::io::Result<()> {
        StdFs.sync_directory(path)
    }
    fn exists(&self, path: &Path) -> crate::io::Result<bool> {
        StdFs.exists(path)
    }
}

/// How a test tree merges.
#[derive(Clone, Copy)]
enum Merging {
    /// Cells field by field, whole values by concatenation ([`SetColumns`]).
    Both,
    /// Cells field by field, whole values refused ([`CellsOnly`]).
    CellsOnly,
    /// Whole values only, a row onto its logical value ([`Concat`]).
    ValuesOnly,
}

/// A blob tree in `path` over a backend counting its reads, caching nothing
/// it reads from blob files, so every object read reaches the backend.
fn open(path: &Path, merging: Merging, reads: &Reads) -> crate::Result<BlobTree> {
    open_with(path, merging, reads, crate::KvSeparationOptions::default())
}

/// [`open`] with the blob options `opts`, its threshold set.
fn open_with(
    path: &Path,
    merging: Merging,
    reads: &Reads,
    opts: crate::KvSeparationOptions,
) -> crate::Result<BlobTree> {
    let config = crate::Config::new(
        path,
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(CountingReads(reads.clone())))
    .use_cache(Arc::new(crate::Cache::with_capacity_bytes(0)))
    .blob_cache_fill(crate::config::BlobCacheFill::Never)
    .blob_compression(crate::CompressionType::None)
    .with_kv_separation(Some(opts.separation_threshold(THRESHOLD)));
    let operator: Arc<dyn crate::MergeOperator> = match merging {
        Merging::Both => Arc::new(SetColumns),
        Merging::CellsOnly => Arc::new(CellsOnly),
        Merging::ValuesOnly => Arc::new(Concat),
    };
    let config = config.with_merge_operator(Some(operator));
    let crate::AnyTree::Blob(tree) = config.open()? else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    Ok(tree)
}

/// The logical value of a row of byte fields.
fn framed(cells: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for cell in cells {
        out.extend_from_slice(&u32::try_from(cell.len()).unwrap().to_le_bytes());
        out.extend_from_slice(cell);
    }
    out
}

/// The body field of `row`'s object: its blob file and its handle.
fn body_object(
    row: &field_row::RowCells,
) -> crate::Result<(crate::vlog::BlobFileId, crate::vlog::ValueHandle)> {
    let fields = row.fields()?;
    let Some(field_row::Cell::Ref(body)) = fields
        .iter()
        .find(|field| field.column == BODY)
        .map(|field| field.cell)
    else {
        panic!("the body is a reference");
    };
    Ok((body.blob_file_id(), body.indirection.vhandle))
}

/// The type of the version of `key` the tree stores newest.
fn stored_type(tree: &BlobTree, key: &str) -> crate::Result<crate::ValueType> {
    let version = tree.index.snapshot_for_read(SeqNo::MAX)?;
    let item = crate::Tree::get_internal_entry_from_version(
        &version,
        key.as_bytes(),
        SeqNo::MAX,
        tree.index.config.comparator.as_ref(),
    )?
    .expect("the key has a version");
    Ok(item.key.value_type)
}

/// Every table's links to blob files agree with its rows.
fn links_hold(tree: &BlobTree) -> crate::Result<()> {
    for table in tree.index.current_version().iter_tables() {
        table.verify_blob_links()?;
    }
    Ok(())
}

/// A document with its status in the row and its body in a blob file, on
/// disk, and an operand over it that sets only the status, in a table of its
/// own above it.
fn document_with_status_operand(tree: &BlobTree, body: &[u8]) -> crate::Result<()> {
    tree.insert_cells(
        "doc",
        &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, body)],
        0,
    )?;
    tree.flush_active_memtable(0)?;
    tree.merge("doc", "Sfinal", 1);
    tree.flush_active_memtable(0)?;
    Ok(())
}

/// An operand that changes only the inline status is merged and folded
/// without reading the body's object, by a projected read before the fold, by
/// the fold, and by a projected read after it; the folded version is a row
/// written as cells whose body is the very object the base held, and every
/// read agrees with the one before the fold.
#[test]
fn a_status_operand_never_reads_the_body() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    document_with_status_operand(&tree, &body)?;
    let (body_file, body_handle) = body_object(&tree.get_cells("doc", 1)?.expect("written"))?;

    // The counter sees the body's file: a plain read of the base reads it.
    reads.reset();
    assert_eq!(
        tree.get("doc", 1)?.as_deref(),
        Some(&framed(&[b"draft", &body])[..])
    );
    assert!(
        reads.of_blob_file(body_file) >= 1_000,
        "the counter sees the body read"
    );

    // Before the fold: the merged row keeps the body by reference.
    reads.reset();
    let merged = tree.get_cells("doc", SeqNo::MAX)?.expect("written");
    assert_eq!(merged.resolve(STATUS)?.as_deref(), Some(&b"final"[..]));
    assert_eq!(body_object(&merged)?, (body_file, body_handle));
    assert_eq!(
        reads.of_blob_file(body_file),
        0,
        "a projected read of the status"
    );
    assert_eq!(stored_type(&tree, "doc")?, crate::ValueType::MergeOperand);
    // The read holds its version; the fold must not wait on it.
    drop(merged);

    // The fold reads no body either.
    reads.reset();
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_eq!(
        reads.of_blob_file(body_file),
        0,
        "the fold keeps the body unread"
    );
    assert_eq!(stored_type(&tree, "doc")?, crate::ValueType::CellRow);

    // After the fold: the same object, read only when asked for.
    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("written");
    assert_eq!(body_object(&row)?, (body_file, body_handle));
    assert_eq!(row.resolve(STATUS)?.as_deref(), Some(&b"final"[..]));
    assert_eq!(
        reads.of_blob_file(body_file),
        0,
        "a projected read of the status"
    );
    assert_eq!(row.resolve(BODY)?.as_deref(), Some(&body[..]));
    assert_eq!(
        tree.get("doc", SeqNo::MAX)?.as_deref(),
        Some(&framed(&[b"final", &body])[..])
    );
    links_hold(&tree)?;
    assert_eq!(
        tree.blob_file_count(),
        1,
        "the body's file stays, owned by the fold"
    );

    // A reopen reads the body, and the folded row needs no operator to read.
    drop(row);
    // Background work may still hold the directory lock past the last drop.
    tree.close().wait();
    let tree = open(folder.path(), Merging::ValuesOnly, &reads)?;
    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("written");
    assert_eq!(row.resolve(BODY)?.as_deref(), Some(&body[..]));
    assert_eq!(row.resolve(STATUS)?.as_deref(), Some(&b"final"[..]));
    Ok(())
}

/// The one row's cell in `column` of a scan that returns one row.
#[cfg(feature = "columnar")]
fn scanned(scan: crate::tree::columnar_scan::ColumnarScan, column: u16) -> crate::Result<Vec<u8>> {
    let mut cells = Vec::new();
    for batch in scan {
        let batch = batch?;
        assert_eq!(batch.row_count, 1, "one row");
        let data = &batch
            .columns
            .iter()
            .find(|c| c.column_id == column)
            .expect("the column is projected")
            .data;
        // One variable-width cell: two offsets, then its bytes.
        let end = u32::from_le_bytes(data[4..8].try_into().unwrap()) as usize;
        cells.push(data[8..8 + end].to_vec());
    }
    assert_eq!(cells.len(), 1, "one batch");
    Ok(cells.remove(0))
}

/// A columnar scan reads a merged row's fields as late as a stored row's: a
/// projection of the status reads no body, before the fold or after it, and
/// a projection of the body reads it.
#[cfg(feature = "columnar")]
#[test]
fn a_scan_of_a_merged_row_reads_only_the_projected_objects() -> crate::Result<()> {
    use crate::table::column_type::TypeTag;
    use crate::{Absent, ProjectedField, Projection};

    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    document_with_status_operand(&tree, &body)?;
    let (body_file, _) = body_object(&tree.get_cells("doc", 1)?.expect("written"))?;
    let projection = |column| {
        Projection::new().field(ProjectedField::new(column, TypeTag::Bytes, Absent::Null).unwrap())
    };

    for fold in [false, true] {
        if fold {
            tree.major_compact(64_000_000, SeqNo::MAX)?;
        }
        reads.reset();
        let status = scanned(
            tree.columnar_scan(projection(STATUS), None, SeqNo::MAX, ..)?,
            STATUS,
        )?;
        assert_eq!(status, b"final", "fold={fold}");
        assert_eq!(
            reads.of_blob_file(body_file),
            0,
            "fold={fold}: no body read"
        );
        let scanned_body = scanned(
            tree.columnar_scan(projection(BODY), None, SeqNo::MAX, ..)?,
            BODY,
        )?;
        assert_eq!(scanned_body, body, "fold={fold}");
        assert!(
            reads.of_blob_file(body_file) >= 1_000,
            "fold={fold}: the body is read"
        );
    }
    Ok(())
}

/// Sets the status to the little-endian `u32` an operand carries, a type the
/// base's status may not have; keeps every other column.
#[cfg(feature = "columnar")]
struct NumberStatus;

#[cfg(feature = "columnar")]
fn u32_le() -> crate::table::column_type::TypeTag {
    use crate::table::column_type::{ByteOrder, Number, NumberKind, TypeTag};
    TypeTag::Number(Number::new(NumberKind::Unsigned, 4, ByteOrder::Little).unwrap())
}

#[cfg(feature = "columnar")]
impl crate::MergeOperator for NumberStatus {
    fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<UserValue> {
        Err(crate::Error::MergeOperator)
    }

    fn merges_cells(&self) -> bool {
        true
    }

    fn merge_cells(
        &self,
        _key: &[u8],
        base: Option<&BaseCells<'_>>,
        operands: &[&[u8]],
    ) -> crate::Result<Vec<MergedCell>> {
        let mut merged: Vec<MergedCell> = base
            .into_iter()
            .flat_map(BaseCells::columns)
            .filter(|column| column.column != STATUS)
            .map(|column| MergedCell::Kept(column.column))
            .collect();
        if let Some(number) = operands.last() {
            merged.push(MergedCell::Value {
                column: STATUS,
                tag: u32_le(),
                bytes: UserValue::from(*number),
            });
        }
        Ok(merged)
    }
}

/// A merge that changes a field's type is read as the merged row has it: in
/// a scan of overlapping columnar tables, a table storing the field under the
/// base's type does not fail the merged row.
#[cfg(feature = "columnar")]
#[test]
fn a_scan_reads_a_merged_field_under_its_new_type() -> crate::Result<()> {
    use crate::{Absent, ProjectedField, Projection};

    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(THRESHOLD),
    ))
    .with_merge_operator(Some(Arc::new(NumberStatus)))
    .open()?
    else {
        panic!("a blob tree");
    };
    tree.index.update_runtime_config(|rc| rc.columnar = true)?;
    // The base and its operand in one table, which stores the status as
    // bytes; a flush leaves the chain to a compaction.
    tree.insert_cells("doc", &[Field::bytes(STATUS, b"draft")], 0)?;
    tree.merge("doc", 7u32.to_le_bytes(), 1);
    tree.flush_active_memtable(0)?;
    // A table spanning the key, so the scan merges the two.
    tree.insert("a", "x", 2);
    tree.insert("z", "x", 2);
    tree.flush_active_memtable(0)?;

    let projection = Projection::new().field(ProjectedField::new(STATUS, u32_le(), Absent::Null)?);
    let batches: Vec<_> = tree
        .columnar_scan(
            projection,
            None,
            SeqNo::MAX,
            crate::UserKey::from("d")..crate::UserKey::from("e"),
        )?
        .collect::<crate::Result<_>>()?;
    let rows: u32 = batches.iter().map(|b| b.row_count).sum();
    assert_eq!(rows, 1, "the merged row");
    let status = batches
        .iter()
        .flat_map(|b| b.columns.iter())
        .find(|c| c.column_id == STATUS)
        .expect("the status");
    assert_eq!(&status.data[..4], &7u32.to_le_bytes());
    Ok(())
}

/// Before the fold, a read at the snapshot under the operand returns the
/// base, and a full read the merge; the same reads after a fold that keeps
/// the snapshot's version agree.
#[test]
fn reads_at_every_snapshot_agree_before_and_after_the_fold() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    document_with_status_operand(&tree, &body)?;

    let expect = |tree: &BlobTree| -> crate::Result<()> {
        assert_eq!(
            tree.get("doc", 1)?.as_deref(),
            Some(&framed(&[b"draft", &body])[..])
        );
        assert_eq!(
            tree.get("doc", 2)?.as_deref(),
            Some(&framed(&[b"final", &body])[..])
        );
        // A scan, both ways, merges the same row.
        let forward: Vec<_> = tree
            .iter(2, None)
            .map(|guard| guard.into_inner().map(|(_, v)| v))
            .collect::<crate::Result<_>>()?;
        let backward: Vec<_> = tree
            .iter(2, None)
            .rev()
            .map(|guard| guard.into_inner().map(|(_, v)| v))
            .collect::<crate::Result<_>>()?;
        assert_eq!(forward, [UserValue::from(framed(&[b"final", &body]))]);
        assert_eq!(forward, backward);
        let rows: Vec<_> = tree
            .range_cells::<&str, _>(.., 2)?
            .collect::<crate::Result<_>>()?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].resolve(STATUS)?.as_deref(), Some(&b"final"[..]));
        Ok(())
    };
    expect(&tree)?;
    // The watermark keeps the base for the snapshot under the operand.
    tree.major_compact(64_000_000, 1)?;
    expect(&tree)?;
    links_hold(&tree)?;
    Ok(())
}

/// An operand that sets the body may read it, and the fold writes the new
/// body to a blob file of its own, owned by the folded row; the old body's
/// object is released once no version holds it, and its file goes.
#[test]
fn a_body_operand_owns_a_new_object_and_releases_the_old() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    tree.insert_cells(
        "doc",
        &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
        0,
    )?;
    tree.flush_active_memtable(0)?;
    let (old_file, _) = body_object(&tree.get_cells("doc", 1)?.expect("written"))?;
    let mut operand = b"B".to_vec();
    operand.extend_from_slice(&[b'n'; 2_000]);
    tree.merge("doc", operand, 1);
    tree.flush_active_memtable(0)?;

    tree.major_compact(64_000_000, SeqNo::MAX)?;
    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("written");
    let (new_file, _) = body_object(&row)?;
    assert_ne!(new_file, old_file, "the new body is written on its own");
    assert_eq!(row.resolve(BODY)?.as_deref(), Some(&[b'n'; 2_000][..]));
    assert_eq!(row.resolve(STATUS)?.as_deref(), Some(&b"draft"[..]));
    assert_eq!(stored_type(&tree, "doc")?, crate::ValueType::CellRow);
    drop(row);
    assert_eq!(
        tree.blob_file_count(),
        1,
        "the old body's file went with its object"
    );
    links_hold(&tree)?;
    Ok(())
}

/// A chain of operands, a chain over a tombstone (no base), and a chain over
/// a value stored whole each merge as specified, and the fold agrees with
/// the read at every snapshot the watermark keeps.
#[test]
fn chains_over_every_kind_of_base_fold_as_they_read() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    let long = vec![b'L'; 500];

    // Several operands over a row.
    tree.insert_cells(
        "chain",
        &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
        0,
    )?;
    tree.flush_active_memtable(0)?;
    tree.merge("chain", "Sone", 1);
    tree.merge("chain", "Stwo", 2);
    tree.flush_active_memtable(0)?;
    tree.merge("chain", "Sthree", 3);

    // Operands over a deleted key: the row is built from nothing.
    tree.insert("deleted", "whole", 0);
    tree.remove("deleted", 1);
    tree.merge("deleted", "Sfresh", 2);
    let mut body_operand = b"B".to_vec();
    body_operand.extend_from_slice(&long);
    tree.merge("deleted", body_operand, 3);

    // Operands over a value stored whole go through the value operator.
    tree.insert("plain", "base:", 0);
    tree.merge("plain", "x", 1);
    tree.merge("plain", "y", 2);
    tree.flush_active_memtable(0)?;

    let snapshots: [(SeqNo, [Option<Vec<u8>>; 3]); 3] = [
        (
            2,
            [
                Some(framed(&[b"one", &body])),
                None,
                Some(b"base:x".to_vec()),
            ],
        ),
        (
            3,
            [
                Some(framed(&[b"two", &body])),
                Some(framed(&[b"fresh"])),
                Some(b"base:xy".to_vec()),
            ],
        ),
        (
            SeqNo::MAX,
            [
                Some(framed(&[b"three", &body])),
                Some(framed(&[b"fresh", &long])),
                Some(b"base:xy".to_vec()),
            ],
        ),
    ];
    let check = |tree: &BlobTree, from: usize| -> crate::Result<()> {
        for (seqno, values) in snapshots.iter().skip(from) {
            for (key, value) in ["chain", "deleted", "plain"].iter().zip(values) {
                assert_eq!(
                    tree.get(key, *seqno)?.as_deref(),
                    value.as_deref(),
                    "{key} at {seqno}"
                );
            }
        }
        Ok(())
    };
    check(&tree, 0)?;
    // Folding with the snapshot at 3 kept, then with none.
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, 3)?;
    check(&tree, 1)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    check(&tree, 2)?;
    assert_eq!(stored_type(&tree, "chain")?, crate::ValueType::CellRow);
    assert_eq!(stored_type(&tree, "deleted")?, crate::ValueType::CellRow);
    assert_eq!(stored_type(&tree, "plain")?, crate::ValueType::Value);
    // The row built from nothing separated its body as a flush would.
    let row = tree.get_cells("deleted", SeqNo::MAX)?.expect("merged");
    body_object(&row)?;
    drop(row);
    links_hold(&tree)?;
    Ok(())
}

/// A flush holds no reader of blob objects, so a chain over a tombstone that
/// the cell operator folds waits for a compaction: the flush does not fold
/// it through the value operator into a value a read would not return.
#[test]
fn a_flush_leaves_a_chain_over_a_tombstone_to_the_cell_operator() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    tree.remove("doc", 0);
    tree.merge("doc", "Snew", 1);
    tree.flush_active_memtable(SeqNo::MAX)?;
    assert_eq!(
        tree.get("doc", SeqNo::MAX)?.as_deref(),
        Some(&framed(&[b"new"])[..])
    );
    assert_eq!(stored_type(&tree, "doc")?, crate::ValueType::MergeOperand);
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_eq!(stored_type(&tree, "doc")?, crate::ValueType::CellRow);
    assert_eq!(
        tree.get("doc", SeqNo::MAX)?.as_deref(),
        Some(&framed(&[b"new"])[..])
    );
    Ok(())
}

/// A relocation after the fold copies the kept body once, the folded row
/// owning the copy, and the links of every table hold; so do they after a
/// whole-table drop of the table the base was in.
#[test]
fn ownership_holds_through_relocation() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open_with(
        folder.path(),
        Merging::Both,
        &reads,
        crate::KvSeparationOptions::default().age_cutoff(1.0),
    )?;
    let body = vec![b'b'; 4_096];
    // The body and a filler share one blob file; the filler dies, so the
    // file is worth relocating once the fold has taken the body over.
    tree.insert_cells(
        "doc",
        &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
        0,
    )?;
    tree.insert("filler", vec![b'f'; 4_096], 0);
    tree.flush_active_memtable(0)?;
    tree.merge("doc", "Sfinal", 1);
    tree.insert("filler", "small", 1);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    links_hold(&tree)?;
    let (before, _) = body_object(&tree.get_cells("doc", SeqNo::MAX)?.expect("written"))?;

    tree.major_compact(64_000_000, SeqNo::MAX)?;
    links_hold(&tree)?;
    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("written");
    let (after, _) = body_object(&row)?;
    assert_ne!(after, before, "the relocation moved the body");
    assert_eq!(row.resolve(BODY)?.as_deref(), Some(&body[..]));
    assert_eq!(row.resolve(STATUS)?.as_deref(), Some(&b"final"[..]));
    drop(row);
    assert_eq!(tree.blob_file_count(), 1, "the relocated file went");

    // The copy has an owner: dropping the row charges it, and its file goes.
    tree.remove("doc", 2);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_eq!(tree.blob_file_count(), 0, "the copy was owned and charged");
    Ok(())
}

/// The folded row owns the body it kept: the whole-table drop of its table,
/// which releases exactly the objects the table's rows own, releases the body
/// and its file goes.
#[test]
fn a_whole_table_drop_releases_the_kept_body() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    document_with_status_operand(&tree, &body)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_eq!(tree.blob_file_count(), 1);

    tree.remove_range("doc", "doe", 2);
    tree.flush_active_memtable(0)?;
    tree.compact(Arc::new(crate::compaction::Fifo::new(u64::MAX, None)), 3)?;
    assert_eq!(tree.get("doc", SeqNo::MAX)?, None);
    assert_eq!(
        tree.blob_file_count(),
        0,
        "the dropped table owned the body"
    );
    links_hold(&tree)?;
    Ok(())
}

/// A repair of a tree holding a folded row keeps the row, its body and the
/// file it borrows from, and the body is still owned: dropping the row
/// afterwards releases it.
#[test]
fn a_repair_keeps_the_folded_row_and_its_owned_body() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let body = vec![b'b'; 1_000];
    {
        let tree = open(folder.path(), Merging::Both, &reads)?;
        document_with_status_operand(&tree, &body)?;
        tree.major_compact(64_000_000, SeqNo::MAX)?;
        tree.close().wait();
    }
    crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(THRESHOLD),
    ))
    .repair()?;

    let tree = open(folder.path(), Merging::Both, &reads)?;
    links_hold(&tree)?;
    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("kept");
    assert_eq!(row.resolve(BODY)?.as_deref(), Some(&body[..]));
    assert_eq!(row.resolve(STATUS)?.as_deref(), Some(&b"final"[..]));
    drop(row);
    tree.remove("doc", 3);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_eq!(tree.blob_file_count(), 0, "the body was owned and charged");
    Ok(())
}

/// A merged row's size comes from the row, which records every field's
/// length: the body it keeps is not read for it.
#[test]
fn a_merged_row_is_sized_without_reading_its_body() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    document_with_status_operand(&tree, &body)?;
    let (body_file, _) = body_object(&tree.get_cells("doc", 1)?.expect("written"))?;
    reads.reset();
    assert_eq!(
        tree.size_of("doc", SeqNo::MAX)?,
        Some(u32::try_from(framed(&[b"final", &body]).len()).unwrap())
    );
    assert_eq!(reads.of_blob_file(body_file), 0, "the body is not read");
    Ok(())
}

/// A cells read of a key stored whole under an operand is refused without
/// reading the value or merging it.
#[test]
fn get_cells_refuses_a_whole_base_unread() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    tree.insert("plain", vec![b'w'; 1_000], 0);
    tree.flush_active_memtable(0)?;
    tree.merge("plain", "Sx", 1);
    reads.reset();
    let refused = tree.get_cells("plain", SeqNo::MAX);
    assert!(
        matches!(refused, Err(crate::Error::BlobRef(_))),
        "{refused:?}"
    );
    let blob_bytes: u64 = tree
        .current_version()
        .blob_files
        .iter()
        .map(|file| reads.of_blob_file(file.id()))
        .sum();
    assert_eq!(blob_bytes, 0, "the whole value was not read");
    Ok(())
}

/// A standard tree has no rows written as cells: with an operator that merges
/// cells, a chain over no base still merges through the whole-value merge,
/// before a fold and in it.
#[test]
fn a_standard_tree_merges_whole_values_only() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let tree = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_merge_operator(Some(Arc::new(SetColumns)))
    .open()?;
    tree.remove("doc", 0);
    tree.merge("doc", "Sx", 1);
    assert_eq!(tree.get("doc", SeqNo::MAX)?.as_deref(), Some(&b"Sx"[..]));
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_eq!(tree.get("doc", SeqNo::MAX)?.as_deref(), Some(&b"Sx"[..]));
    Ok(())
}

/// An operator that refuses whole values refuses a chain over one rather than
/// read it as the merged value; rows written as cells still merge.
#[test]
fn a_cell_operator_alone_refuses_a_whole_base() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::CellsOnly, &reads)?;
    tree.insert("plain", "base", 0);
    tree.merge("plain", "Sx", 1);
    assert!(matches!(
        tree.get("plain", SeqNo::MAX),
        Err(crate::Error::MergeOperator)
    ));
    tree.insert_cells("doc", &[Field::bytes(STATUS, b"draft")], 0)?;
    tree.merge("doc", "Sfinal", 1);
    assert_eq!(
        tree.get("doc", SeqNo::MAX)?.as_deref(),
        Some(&framed(&[b"final"])[..])
    );
    Ok(())
}

/// A merged row the operator gets wrong is refused with what is wrong: a kept
/// column the base does not hold.
#[test]
fn a_kept_column_missing_from_the_base_is_refused() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    tree.remove("doc", 0);
    tree.merge("doc", "Sx", 1);
    // A valid chain merges.
    assert!(tree.get("doc", SeqNo::MAX)?.is_some());

    struct KeepsAbsent;
    impl crate::MergeOperator for KeepsAbsent {
        fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<UserValue> {
            Err(crate::Error::MergeOperator)
        }
        fn merge_cells(
            &self,
            _key: &[u8],
            _base: Option<&BaseCells<'_>>,
            _operands: &[&[u8]],
        ) -> crate::Result<Vec<MergedCell>> {
            Ok(vec![MergedCell::Kept(STATUS)])
        }
    }
    let row = field_row::merge_cells(&KeepsAbsent, b"doc", None, &[b"x"], &NoObjects);
    assert!(matches!(row, Err(crate::Error::CellRow(_))), "{row:?}");
    Ok(())
}

/// Objects nothing can read: a merge that asks for one fails.
struct NoObjects;

impl field_row::ObjectSource for NoObjects {
    fn object(&self, _key: &[u8], _indirection: &BlobIndirection) -> crate::Result<UserValue> {
        Err(crate::Error::Unrecoverable)
    }
}

/// Without a cell operator, a chain over a row folds onto the row's logical
/// value as before: the cell operator changes nothing for a tree without one.
#[test]
fn without_a_cell_operator_a_row_folds_onto_its_logical_value() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::ValuesOnly, &reads)?;
    let body = vec![b'b'; 1_000];
    tree.insert_cells(
        "doc",
        &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
        0,
    )?;
    tree.flush_active_memtable(0)?;
    tree.merge("doc", "!", 1);
    let mut expected = framed(&[b"draft", &body]);
    expected.push(b'!');
    assert_eq!(tree.get("doc", SeqNo::MAX)?.as_deref(), Some(&expected[..]));
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_ne!(stored_type(&tree, "doc")?, crate::ValueType::CellRow);
    assert_eq!(tree.get("doc", SeqNo::MAX)?.as_deref(), Some(&expected[..]));
    Ok(())
}

/// An operator may read the base's cells: an inline one costs no blob read,
/// a referenced one reads its object, before the fold and in it, and both
/// agree.
#[test]
fn an_operator_reads_the_cells_it_asks_for() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    for key in ["append", "length"] {
        tree.insert_cells(
            key,
            &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
            0,
        )?;
    }
    tree.flush_active_memtable(0)?;
    let (body_file, _) = body_object(&tree.get_cells("append", 1)?.expect("written"))?;
    tree.merge("append", "A!", 1);
    tree.merge("length", "L", 1);

    reads.reset();
    let appended = tree.get_cells("append", SeqNo::MAX)?.expect("merged");
    assert_eq!(appended.resolve(STATUS)?.as_deref(), Some(&b"draft!"[..]));
    assert_eq!(reads.of_blob_file(body_file), 0, "the status is inline");
    drop(appended);
    let length = tree.get_cells("length", SeqNo::MAX)?.expect("merged");
    assert_eq!(length.resolve(STATUS)?.as_deref(), Some(&b"1000"[..]));
    assert!(
        reads.of_blob_file(body_file) >= 1_000,
        "the body was asked for"
    );
    drop(length);

    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    for (key, status) in [("append", &b"draft!"[..]), ("length", &b"1000"[..])] {
        let row = tree.get_cells(key, SeqNo::MAX)?.expect("folded");
        assert_eq!(row.resolve(STATUS)?.as_deref(), Some(status), "{key}");
        assert_eq!(row.resolve(BODY)?.as_deref(), Some(&body[..]), "{key}");
    }
    links_hold(&tree)?;
    Ok(())
}

/// A chain folded in parts merges as it does whole: two operands reading the
/// status, one folded before the other is written.
#[test]
fn a_chain_folded_in_parts_merges_as_it_does_whole() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    for key in ["whole", "parts"] {
        tree.insert_cells(key, &[Field::bytes(STATUS, b"draft")], 0)?;
    }
    tree.merge("whole", "A!", 1);
    tree.merge("whole", "A?", 2);
    tree.merge("parts", "A!", 1);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    tree.merge("parts", "A?", 2);
    for key in ["whole", "parts"] {
        assert_eq!(
            tree.get(key, SeqNo::MAX)?.as_deref(),
            Some(&framed(&[b"draft!?"])[..]),
            "{key}"
        );
    }
    Ok(())
}

/// A range tombstone over the base ends the chain at the last level: the
/// operands fold onto no base, as a read merges them. One over the operands
/// takes the key away. Both agree with the read before the fold.
#[test]
fn range_tombstones_bound_a_cell_chain() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    for key in ["over-base", "over-chain"] {
        tree.insert_cells(
            key,
            &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
            0,
        )?;
    }
    // A key past the deleted ranges keeps the base's table from being dropped
    // whole.
    tree.insert("zz", "kept", 0);
    tree.flush_active_memtable(0)?;
    tree.remove_range("over-base", "over-basf", 1);
    tree.merge("over-base", "Snew", 2);
    tree.merge("over-chain", "Snew", 2);
    tree.remove_range("over-chain", "over-chaio", 3);
    tree.flush_active_memtable(0)?;

    let check = |tree: &BlobTree| -> crate::Result<()> {
        assert_eq!(
            tree.get("over-base", SeqNo::MAX)?.as_deref(),
            Some(&framed(&[b"new"])[..])
        );
        assert_eq!(tree.get("over-chain", SeqNo::MAX)?, None);
        Ok(())
    };
    check(&tree)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    check(&tree)?;
    assert_eq!(stored_type(&tree, "over-base")?, crate::ValueType::CellRow);
    assert_eq!(tree.blob_file_count(), 0, "both bodies were released");
    links_hold(&tree)?;
    Ok(())
}

/// A fold in a compaction that relocates writes the merged row's new body
/// beside the frames it moves, owned by the row.
#[test]
fn a_relocating_fold_separates_the_new_body() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open_with(
        folder.path(),
        Merging::Both,
        &reads,
        crate::KvSeparationOptions::default().age_cutoff(1.0),
    )?;
    let body = vec![b'b'; 4_096];
    tree.insert_cells(
        "doc",
        &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
        0,
    )?;
    tree.insert("filler", vec![b'f'; 4_096], 0);
    tree.flush_active_memtable(0)?;
    tree.insert("filler", "small", 1);
    tree.flush_active_memtable(0)?;
    // The filler dies, so the shared file is relocated by the next pass.
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    let (old_file, _) = body_object(&tree.get_cells("doc", SeqNo::MAX)?.expect("written"))?;

    let mut operand = b"B".to_vec();
    operand.extend_from_slice(&[b'n'; 2_000]);
    tree.merge("doc", operand, 2);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;

    let row = tree.get_cells("doc", SeqNo::MAX)?.expect("folded");
    let (new_file, _) = body_object(&row)?;
    assert_ne!(new_file, old_file);
    assert_eq!(row.resolve(BODY)?.as_deref(), Some(&[b'n'; 2_000][..]));
    drop(row);
    links_hold(&tree)?;
    tree.remove("doc", 3);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, SeqNo::MAX)?;
    assert_eq!(
        tree.blob_file_count(),
        0,
        "the new body was owned and charged"
    );
    Ok(())
}

/// Only a blob tree's value log holds rows written as cells; a stream without
/// one refuses a cell merge rather than read the operands as a value, and an
/// operator that does not merge cells refuses one through the default.
#[test]
fn a_stream_without_a_value_log_refuses_a_cell_merge() -> crate::Result<()> {
    use crate::mvcc_stream::{NoValueLog, SeparatedBase, ValueLog};

    let folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let tree = open(folder.path(), Merging::ValuesOnly, &reads)?;
    let source = tree.blob_source();
    let version = tree.current_version();
    let with_log = Some(ValueLog {
        source: &source,
        version: &version,
    });
    let without_log: Option<ValueLog<'_>> = None;
    assert!(!NoValueLog.holds_cells());
    assert!(!without_log.holds_cells());
    assert!(with_log.holds_cells());
    for refused in [
        NoValueLog.merge_cells(&SetColumns, b"k", None, &[b"S"]),
        without_log.merge_cells(&SetColumns, b"k", None, &[b"S"]),
        with_log.merge_cells(&Concat, b"k", None, &[b"S"]),
    ] {
        assert!(
            matches!(refused, Err(crate::Error::MergeOperator)),
            "{refused:?}"
        );
    }
    Ok(())
}

/// Objects of a fixed size, whatever is asked: a reference recording another
/// size is damage.
struct WrongSize;

impl field_row::ObjectSource for WrongSize {
    fn object(&self, _key: &[u8], _indirection: &BlobIndirection) -> crate::Result<UserValue> {
        Ok(UserValue::from(&b"short"[..]))
    }
}

/// Keeps the body and reads it.
struct ReadsBody;

impl crate::MergeOperator for ReadsBody {
    fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<UserValue> {
        Err(crate::Error::MergeOperator)
    }

    fn merge_cells(
        &self,
        _key: &[u8],
        base: Option<&BaseCells<'_>>,
        _operands: &[&[u8]],
    ) -> crate::Result<Vec<MergedCell>> {
        let base = base.ok_or(crate::Error::MergeOperator)?;
        assert!(base.cell(BODY + 7)?.is_none(), "no such column");
        assert!(format!("{base:?}").contains("BaseCells"));
        base.cell(BODY)?;
        Ok(vec![MergedCell::Kept(BODY)])
    }
}

/// The merged row: a kept reference never owns its object, a cell read with
/// the wrong size is refused, and a row naming one column twice is refused.
#[test]
fn merge_cells_keeps_references_unowned_and_refuses_bad_rows() -> crate::Result<()> {
    use field_row::{RowCell, RowField, decode_row, encode_row};

    let reference = BlobIndirection {
        vhandle: crate::vlog::ValueHandle {
            blob_file_id: 1,
            frame: 0,
            index: 0,
        },
        size: 9,
        stored: super::handle::Stored::Frames(9),
    };
    let base = encode_row(&[RowField {
        column: BODY,
        tag: crate::table::column_type::TypeTag::Bytes,
        cell: RowCell::Ref {
            indirection: reference,
            owner: true,
        },
    }])?;

    struct Keeps;
    impl crate::MergeOperator for Keeps {
        fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<UserValue> {
            Err(crate::Error::MergeOperator)
        }
        fn merge_cells(
            &self,
            _key: &[u8],
            _base: Option<&BaseCells<'_>>,
            _operands: &[&[u8]],
        ) -> crate::Result<Vec<MergedCell>> {
            Ok(vec![MergedCell::Kept(BODY)])
        }
    }
    let merged = field_row::merge_cells(&Keeps, b"k", Some(&base), &[b"x"], &NoObjects)?;
    let fields = decode_row(&merged)?;
    assert!(matches!(
        fields[0].cell,
        RowCell::Ref { owner: false, indirection } if indirection.vhandle == reference.vhandle
    ));

    let short = field_row::merge_cells(&ReadsBody, b"k", Some(&base), &[b"x"], &WrongSize);
    assert!(
        matches!(short, Err(crate::Error::InvalidHeader(_))),
        "{short:?}"
    );

    struct Twice;
    impl crate::MergeOperator for Twice {
        fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<UserValue> {
            Err(crate::Error::MergeOperator)
        }
        fn merge_cells(
            &self,
            _key: &[u8],
            _base: Option<&BaseCells<'_>>,
            _operands: &[&[u8]],
        ) -> crate::Result<Vec<MergedCell>> {
            let cell = || MergedCell::Value {
                column: STATUS,
                tag: crate::table::column_type::TypeTag::Bytes,
                bytes: UserValue::from(&b"x"[..]),
            };
            Ok(vec![cell(), cell()])
        }
    }
    let twice = field_row::merge_cells(&Twice, b"k", None, &[b"x"], &NoObjects);
    assert!(matches!(twice, Err(crate::Error::CellRow(_))), "{twice:?}");
    Ok(())
}

/// Replays `events` into `replica` through its public writes.
fn replay(replica: &BlobTree, events: &[crate::ScanSinceEvent]) -> crate::Result<()> {
    use crate::ScanSinceEvent;

    for event in events {
        match event {
            ScanSinceEvent::Insert { key, value, seqno } => {
                replica.insert(key.clone(), value.clone(), *seqno);
            }
            ScanSinceEvent::InsertCells { key, cells, seqno } => {
                let fields: Vec<Field<'_>> =
                    cells.iter().map(crate::ScanSinceCell::field).collect();
                replica.insert_cells(key.clone(), &fields, *seqno)?;
            }
            ScanSinceEvent::MergeOperand {
                key,
                operand,
                seqno,
            } => {
                replica.merge(key.clone(), operand.clone(), *seqno);
            }
            ScanSinceEvent::PointTombstone { key, seqno } => {
                replica.remove(key.clone(), *seqno);
            }
            other => panic!("not written here: {other:?}"),
        }
    }
    Ok(())
}

/// A change scan carries a row written as cells as such a row, its kept-away
/// fields resolved, so a replica replaying it keeps the row's shape and merges
/// a later operand onto it field by field, as the source does; both scans
/// carry the same events.
#[test]
fn a_change_scan_replays_a_row_written_as_cells() -> crate::Result<()> {
    use crate::ScanSinceEvent;

    let source_folder = crate::get_tmp_folder();
    let replica_folder = crate::get_tmp_folder();
    let reads = Reads::default();
    let source = open(source_folder.path(), Merging::Both, &reads)?;
    let replica = open(replica_folder.path(), Merging::Both, &reads)?;
    let body = vec![b'b'; 1_000];
    source.insert_cells(
        "doc",
        &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
        1,
    )?;
    source.insert("plain", "whole", 1);
    source.flush_active_memtable(0)?;
    source.merge("doc", "Sfinal", 2);

    let events: Vec<ScanSinceEvent> = source.scan_since_seqno(0)?.collect();
    let in_range: Vec<ScanSinceEvent> = source
        .scan_since_seqno_in_range::<&str, _>(0, ..)?
        .collect();
    assert_eq!(events, in_range, "both scans carry the same events");
    let cells = events.iter().find_map(|event| match event {
        ScanSinceEvent::InsertCells { key, cells, .. } if &**key == b"doc" => Some(cells),
        _ => None,
    });
    let cells = cells.expect("the row comes as cells");
    assert_eq!(
        cells
            .iter()
            .map(|cell| (cell.column, &*cell.value))
            .collect::<Vec<_>>(),
        [(STATUS, &b"draft"[..]), (BODY, &body[..])],
        "the body is resolved from its blob file"
    );

    replay(&replica, &events)?;
    for key in ["doc", "plain"] {
        assert_eq!(
            replica.get(key, SeqNo::MAX)?,
            source.get(key, SeqNo::MAX)?,
            "{key}"
        );
    }
    assert_eq!(
        replica.get("doc", SeqNo::MAX)?.as_deref(),
        Some(&framed(&[b"final", &body])[..])
    );
    let row = replica
        .get_cells("doc", SeqNo::MAX)?
        .expect("merged on the replica");
    assert_eq!(row.resolve(STATUS)?.as_deref(), Some(&b"final"[..]));
    Ok(())
}
