// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The three read-path byte counters, asserted against their definitions.
//!
//! `bytes_read`, `bytes_decoded` and `bytes_copied` are the instrument the
//! mixed-layout work states its acceptance in, so what they MEAN has to be
//! pinned by a test rather than by a doc comment alone. Each of these asserts
//! one clause of the definition:
//!
//! * read counts what was asked of the `Fs` trait, so a read served from the
//!   block cache adds nothing;
//! * decoded counts what the block transform produced, so it too is a
//!   property of the uncached path — and it exceeds read exactly when the
//!   bytes were compressed, which is what separates a physical projection
//!   from a cosmetic one;
//! * copied counts gathers, so a path that streams its input untouched
//!   reports zero and one that folds batches together reports more than it
//!   returns.
//!
//! A change that moves one of these without moving the behaviour it stands
//! for makes the whole instrument lie, which is why they are tested at all.

#![cfg(all(feature = "metrics", feature = "columnar"))]

use lsm_tree::table::columnar::{
    COL_SEQNO, COL_USER_KEY, COL_VALUE, Column, ColumnBatch, TypeTag, entries_to_column_batch,
};
use lsm_tree::table::columnar_predicate::{ColumnRangePredicate, PredicateApply};
use lsm_tree::{
    AbstractTree, AnyTree, Cache, CompressionType, Config, Guard, InternalValue, SeqNo,
    SequenceNumberCounter, Tree, UserKey, ValueType,
    config::{BlobCacheFill, CompressionPolicy},
    get_tmp_folder,
};
use std::sync::Arc;
use tempfile::TempDir;
use test_log::test;

fn key(i: u32) -> Vec<u8> {
    format!("k{i:06}").into_bytes()
}

/// A tree of `n` rows with `value_len`-byte values, flushed, under the given
/// compression. The directory comes back with the tree: the caller holds it
/// for as long as it reads, and dropping it afterwards removes the files.
fn filled_tree(n: u32, value_len: usize, compression: CompressionType) -> (TempDir, AnyTree) {
    let folder = get_tmp_folder();
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(compression))
    .open()
    .expect("open");
    for i in 0..n {
        tree.insert(key(i), vec![b'v'; value_len], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");
    (folder, tree)
}

/// A columnar tree holding `n` unique keys in one flushed segment, so every
/// scan below takes the single-segment path.
fn columnar_segment(n: u32, value_len: usize) -> (TempDir, Tree) {
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()
    .expect("open") else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.zone_map = true;
    })
    .expect("enable columnar");
    for i in 0..n {
        tree.insert(key(i), vec![b'v'; value_len], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");
    (folder, tree)
}

/// Bytes a caller holds after a scan: every column's data plus its validity
/// bitmap, the same measure the gather counter charges per built batch.
fn batch_bytes(batch: &ColumnBatch) -> u64 {
    batch
        .columns
        .iter()
        .map(|c| (c.data.len() + c.validity.as_ref().map_or(0, Vec::len)) as u64)
        .sum()
}

#[test]
fn a_read_served_from_the_block_cache_counts_no_bytes() {
    // The clause: read and decoded are both properties of the UNCACHED path.
    // Read is what was asked of the filesystem, and a cache hit asks for
    // nothing; decoded is what the transform produced, and a cached block is
    // already decoded so no transform runs. A counter that ticked on a cache
    // hit would report a tree that never touches disk as doing I/O.
    let (_folder, tree) = filled_tree(2_000, 64, CompressionType::None);
    let m = tree.metrics();

    for i in 0..2_000 {
        let _ = tree.get(key(i), SeqNo::MAX).expect("get");
    }
    let (read_cold, decoded_cold) = (m.bytes_read(), m.bytes_decoded());
    assert!(read_cold > 0, "a cold pass must report bytes read");
    assert!(decoded_cold > 0, "a cold pass must report bytes decoded");

    // Same pass again, now entirely from cache.
    for i in 0..2_000 {
        let _ = tree.get(key(i), SeqNo::MAX).expect("get");
    }
    assert_eq!(
        m.bytes_read(),
        read_cold,
        "a cached read asked the filesystem for nothing, so read must not move",
    );
    assert_eq!(
        m.bytes_decoded(),
        decoded_cold,
        "a cached block is already decoded, so decoded must not move",
    );
}

#[test]
#[cfg(feature = "lz4")]
fn compression_makes_decoded_exceed_read() {
    // The clause that gives the pair its purpose. Read alone cannot tell a
    // 4 KiB block that holds 4 KiB from one that expands to 64 KiB, and it is
    // the second that a projection loading a whole wide block pays for. The
    // ratio between the two IS the compression the read paid for.
    let compressible = 4_096_usize;

    let (_plain_folder, plain) = filled_tree(4_000, compressible, CompressionType::None);
    for i in 0..4_000 {
        let _ = plain.get(key(i), SeqNo::MAX).expect("get");
    }
    let plain_m = plain.metrics();
    let (plain_read, plain_decoded) = (plain_m.bytes_read(), plain_m.bytes_decoded());

    // Uncompressed: the transform is the identity, so decoded is the payload
    // inside what was read — never more than it.
    assert!(
        plain_decoded <= plain_read,
        "an identity transform cannot produce more than it was given: \
         decoded {plain_decoded} > read {plain_read}",
    );

    let (_lz4_folder, lz4) = filled_tree(4_000, compressible, CompressionType::Lz4);
    for i in 0..4_000 {
        let _ = lz4.get(key(i), SeqNo::MAX).expect("get");
    }
    let lz4_m = lz4.metrics();
    let (lz4_read, lz4_decoded) = (lz4_m.bytes_read(), lz4_m.bytes_decoded());

    // Runs of one byte compress hard, so the expansion is unmistakable.
    assert!(
        lz4_decoded > lz4_read,
        "compressed blocks must decode to more than was read: \
         decoded {lz4_decoded} vs read {lz4_read}",
    );
    assert!(
        lz4_read < plain_read,
        "compression must reduce what is asked of the filesystem: \
         {lz4_read} vs {plain_read}",
    );
}

#[test]
fn resolving_a_separated_value_counts_the_blob_it_read() {
    // The clause that stops a key-value-separated tree from reading gigabytes
    // while reporting only its indirections. A separated value leaves the
    // filesystem through the blob path, not through a block, so if the blob
    // read went uncounted, a change that moved work into it would look like an
    // improvement.
    let folder = get_tmp_folder();
    let value_len = 4_096;
    let n = 200_u32;
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(CompressionType::None))
    .with_kv_separation(Some(Default::default()))
    // The second pass below reads from the blob cache.
    .blob_cache_fill(BlobCacheFill::Always)
    .open()
    .expect("open");
    for i in 0..n {
        tree.insert(key(i), vec![b'v'; value_len], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");

    let m = tree.metrics();
    let before = (m.bytes_read(), m.blob_bytes_read(), m.bytes_decoded());
    let requests_before = m.blob_read_count();

    for i in 0..n {
        let got = tree.get(key(i), SeqNo::MAX).expect("get").expect("present");
        assert_eq!(got.len(), value_len, "the whole value must come back");
    }

    // A point read resolves its value on its own. With a compressor two 4 KiB
    // values share an 8 KiB block, and the second of them finds the block in
    // the blob cache its neighbour's read filled: one request per cold block.
    // A file that compresses nothing packs them as records, each read alone.
    let expected = if cfg!(feature = "lz4") {
        n as usize / 2
    } else {
        n as usize
    };
    assert_eq!(
        m.blob_read_count() - requests_before,
        expected,
        "each cold block or packed record of separated values is one blob read request",
    );

    let blob_read = m.blob_bytes_read() - before.1;
    let total_read = m.bytes_read() - before.0;
    let decoded = m.bytes_decoded() - before.2;
    let payload = u64::from(n) * value_len as u64;

    // Read is the ON-DISK span asked of the filesystem, decoded is what came
    // out of it. A blob file compresses when a compressor is compiled in, and
    // a run of one byte compresses hard, so the two must then sit on opposite
    // sides of the payload: anything that reported them as equal would be
    // measuring the same number twice under two names. Without one, a record
    // is its payload plus a header, and only the lower bounds apply.
    assert!(
        blob_read > 0,
        "resolving a separated value read no blob bytes"
    );
    #[cfg(feature = "lz4")]
    assert!(
        blob_read < payload,
        "blob reads {blob_read} B for {payload} B of values; a compressed blob \
         file cannot be asked for more than it holds",
    );
    assert!(
        decoded >= payload,
        "decoded {decoded} B is less than the {payload} B of values returned",
    );
    assert!(
        total_read > blob_read,
        "the total must also carry the indirection blocks: {total_read} vs {blob_read}",
    );

    // Reading the same keys again is served from the blob cache, which asks
    // the filesystem for nothing — the same clause the block path is held to.
    let cached_from = m.blob_bytes_read();
    let cached_requests = m.blob_read_count();
    for i in 0..n {
        let _ = tree.get(key(i), SeqNo::MAX).expect("get");
    }
    assert_eq!(
        m.blob_bytes_read(),
        cached_from,
        "a cached blob read asked the filesystem for nothing, so read must not move",
    );
    assert_eq!(
        m.blob_read_count(),
        cached_requests,
        "a cached blob read issues no request",
    );
}

#[test]
fn a_block_read_rejected_as_corrupt_still_counts_its_bytes() {
    // The block-path twin of the blob clause below: a data block that fails
    // its checksum was still asked of the filesystem, so read must move even
    // though the get fails.
    let (folder, tree) = filled_tree(200, 64, CompressionType::None);
    let tables = folder.path().join("tables");
    // The empty files the folder keeps for tables to come are no tables.
    let table = std::fs::read_dir(&tables)
        .expect("tables dir")
        .map(|e| e.expect("entry").path())
        .find(|p| p.is_file() && std::fs::metadata(p).is_ok_and(|m| m.len() > 0))
        .expect("one table file");
    let mut bytes = std::fs::read(&table).expect("read table");
    // The data blocks come first; a byte a little way in lands in one of them.
    bytes[64] ^= 0xFF;
    std::fs::write(&table, &bytes).expect("write table");

    let m = tree.metrics();
    let before = m.bytes_read();
    let failed = (0..200).any(|i| tree.get(key(i), SeqNo::MAX).is_err());
    assert!(failed, "a corrupt data block must fail some read");
    assert!(
        m.bytes_read() > before,
        "the corrupt block was read from the filesystem, so read must move",
    );
}

#[test]
fn a_block_read_rejected_as_corrupt_is_not_counted_as_a_load() {
    // Bytes are charged when the read is issued; a *load* is a block that came
    // back usable. Counting the rejected read as a load would inflate
    // `block_load_io_count` and pull every cache hit rate down for a block
    // that was never loaded.
    let (folder, tree) = filled_tree(200, 64, CompressionType::None);
    let tables = folder.path().join("tables");
    // The empty files the folder keeps for tables to come are no tables.
    let table = std::fs::read_dir(&tables)
        .expect("tables dir")
        .map(|e| e.expect("entry").path())
        .find(|p| p.is_file() && std::fs::metadata(p).is_ok_and(|m| m.len() > 0))
        .expect("one table file");
    let mut bytes = std::fs::read(&table).expect("read table");
    bytes[64] ^= 0xFF;
    std::fs::write(&table, &bytes).expect("write table");

    let m = tree.metrics();
    let loaded = || m.data_block_load_count() - m.data_block_load_cached_count();
    let mut failed = 0;
    for i in 0..200 {
        let (loads, read) = (loaded(), m.bytes_read());
        if tree.get(key(i), SeqNo::MAX).is_err() {
            failed += 1;
            assert_eq!(
                loaded(),
                loads,
                "key {i}: the rejected block was counted as loaded"
            );
            assert!(
                m.bytes_read() > read,
                "key {i}: the rejected read must still count its bytes"
            );
        }
    }
    assert!(failed > 0, "a corrupt data block must fail some read");
}

#[test]
fn a_batched_multi_get_counts_the_blocks_it_prewarmed() {
    // multi_get reads a level's cold blocks in one batched request and decodes
    // them into the cache, outside the per-block load path. The later lookups
    // then hit the cache, so if the batched read went uncounted, a multi_get
    // would report reading almost nothing for the same bytes a loop of point
    // reads is charged for.
    let n = 2_000;
    let (_a_folder, point) = filled_tree(n, 64, CompressionType::None);
    for i in 0..n {
        let _ = point.get(key(i), SeqNo::MAX).expect("get");
    }
    let point_read = point.metrics().bytes_read();

    let (_b_folder, batched) = filled_tree(n, 64, CompressionType::None);
    let keys: Vec<Vec<u8>> = (0..n).map(key).collect();
    let got = batched.multi_get(&keys, SeqNo::MAX).expect("multi_get");
    assert!(got.iter().all(Option::is_some), "every key is present");
    assert_eq!(
        batched.metrics().bytes_read(),
        point_read,
        "the same blocks were asked of the filesystem either way",
    );
}

#[test]
fn a_multi_get_too_large_to_prewarm_counts_its_chunked_reads() {
    // When a level's cold blocks exceed half the cache, multi_get skips the
    // prewarm and reads them in chunks into scratch buffers it decodes
    // itself, bypassing both the cache and the per-block load path. Those
    // reads and decodes must be charged like any other.
    let n = 2_000;
    let small_cache = || std::sync::Arc::new(lsm_tree::Cache::with_capacity_bytes(32 * 1024));
    let open = |folder: &TempDir| {
        let tree = Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_compression_policy(CompressionPolicy::all(CompressionType::None))
        .use_cache(small_cache())
        .open()
        .expect("open");
        for i in 0..n {
            tree.insert(key(i), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0).expect("flush");
        tree
    };

    let keys: Vec<Vec<u8>> = (0..n).map(key).collect();
    let folder = get_tmp_folder();
    let batched = open(&folder);
    let got = batched.multi_get(&keys, SeqNo::MAX).expect("multi_get");
    assert!(got.iter().all(Option::is_some), "every key is present");
    let m = batched.metrics();
    assert!(
        m.bytes_read() >= 100_000,
        "~140 KB of data blocks were read, but only {} B were charged",
        m.bytes_read(),
    );
    assert!(
        m.bytes_decoded() >= 100_000,
        "~140 KB of data blocks were decoded, but only {} B were charged",
        m.bytes_decoded(),
    );
}

#[test]
fn a_blob_read_rejected_as_corrupt_still_counts_its_bytes() {
    // Read is what was asked of the filesystem, and a record that fails its
    // checksum was asked for all the same. Charging it only after the record
    // validates would hide exactly the reads a failing disk makes, and would
    // disagree with the prefetch path, which charges its span before parsing.
    let folder = get_tmp_folder();
    let value_len = 8_192;
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(Default::default()))
    .open()
    .expect("open");
    // Incompressible, so the record fills most of the blob file and the byte
    // flipped below lands in its payload rather than in the file's metadata.
    let mut state = 0x9E37_79B9_u32;
    let value: Vec<u8> = (0..value_len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .collect();
    tree.insert(key(0), value, 0);
    tree.flush_active_memtable(0).expect("flush");

    // Flip one byte inside the only blob record's payload.
    let blob_dir = folder.path().join("blobs");
    let blob_file = std::fs::read_dir(&blob_dir)
        .expect("blob dir")
        .map(|e| e.expect("entry").path())
        .find(|p| p.is_file())
        .expect("one blob file");
    let mut bytes = std::fs::read(&blob_file).expect("read blob file");
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xFF;
    std::fs::write(&blob_file, &bytes).expect("write blob file");

    let m = tree.metrics();
    let before = m.blob_bytes_read();
    assert!(
        tree.get(key(0), SeqNo::MAX).is_err(),
        "a corrupt blob record must fail the read",
    );
    assert!(
        m.blob_bytes_read() > before,
        "the corrupt record was read from the filesystem, so read must move",
    );
}

/// A key-value-separated tree of `n` 8 KiB values over a filesystem whose
/// faults the returned injector arms, flushed so every value is in a blob file,
/// each in a frame of its own: a block a point read decodes is cached, and the
/// next value of it would not reach the filesystem.
fn faultable_blob_tree(
    n: u32,
) -> (
    TempDir,
    AnyTree,
    std::sync::Arc<lsm_tree::fs::FaultInjector>,
) {
    let folder = get_tmp_folder();
    let injector = std::sync::Arc::new(lsm_tree::fs::FaultInjector::new());
    let fs: std::sync::Arc<dyn lsm_tree::fs::Fs> = std::sync::Arc::new(
        lsm_tree::fs::FaultFs::with_injector(lsm_tree::fs::StdFs, std::sync::Arc::clone(&injector)),
    );
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs)
    .with_kv_separation(Some(lsm_tree::KvSeparationOptions::default().block_size(0)))
    .open()
    .expect("open");
    for i in 0..n {
        tree.insert(key(i), vec![b'v'; 8_192], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");
    (folder, tree, injector)
}

/// Makes every read of a blob file fail, leaving the tables readable, so a
/// lookup reaches the blob read and fails there.
fn refuse_blob_reads(injector: &lsm_tree::fs::FaultInjector) {
    injector.arm(
        lsm_tree::fs::FaultRule::new(
            lsm_tree::fs::FaultOp::ReadAt,
            lsm_tree::fs::Fault::Error(lsm_tree::io::ErrorKind::PermissionDenied),
        )
        .on_path("blobs"),
    );
}

/// The blob bytes one successful point read of `key(0)` asks for.
fn one_blob_record() -> u64 {
    let (_folder, tree, _) = faultable_blob_tree(1);
    let before = tree.metrics().blob_bytes_read();
    tree.get(key(0), SeqNo::MAX).expect("get").expect("present");
    tree.metrics().blob_bytes_read() - before
}

#[test]
fn a_blob_read_the_filesystem_refuses_still_counts_its_bytes() {
    // Read is what was asked of the filesystem, and a request the filesystem
    // then fails was asked all the same, exactly as a block read is charged
    // before its I/O. Charging after the read returns would drop every
    // failing request from the figure.
    let record = one_blob_record();
    assert!(record > 0);

    let (_folder, tree, injector) = faultable_blob_tree(1);
    refuse_blob_reads(&injector);
    let before = tree.metrics().blob_bytes_read();
    assert!(
        tree.get(key(0), SeqNo::MAX).is_err(),
        "a refused blob read must fail the lookup",
    );
    assert_eq!(
        tree.metrics().blob_bytes_read() - before,
        record,
        "the refused record was asked of the filesystem, so it is charged",
    );
}

#[test]
fn a_blob_prefetch_the_filesystem_refuses_still_counts_its_span() {
    // A scan asks for a run of neighbouring records in one coalesced read
    // before resolving the first of them. When the filesystem refuses that
    // read the scan falls back to the record alone, which fails too; both
    // requests were issued, so both are charged, and the figure exceeds the
    // one record the fallback asked for.
    let record = one_blob_record();

    let (_folder, tree, injector) = faultable_blob_tree(50);
    let mut scan = tree.iter(SeqNo::MAX, None);
    // The read-ahead arms on the first value a scan resolves, so the first
    // row is read alone and succeeds; the refusal starts after it.
    scan.next()
        .expect("the tree holds rows")
        .into_inner()
        .expect("the first row reads before any fault is armed");
    refuse_blob_reads(&injector);
    let before = tree.metrics().blob_bytes_read();
    assert!(
        scan.next()
            .expect("the tree holds more rows")
            .into_inner()
            .is_err(),
        "a refused blob read must fail the scan",
    );
    let charged = tree.metrics().blob_bytes_read() - before;
    assert!(
        charged > record,
        "the refused prefetch span went uncharged: {charged} B against the \
         {record} B record the fallback asked for",
    );
}

/// A key-value-separated tree of `n` 8 KiB values, blob files written with
/// `compression`, caching what it reads from them over a cache with the row
/// cache off, so no lookup copies a row into it.
fn blob_tree_without_row_cache(
    n: u32,
    compression: CompressionType,
) -> lsm_tree::Result<(TempDir, AnyTree)> {
    let folder = get_tmp_folder();
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(std::sync::Arc::new(
        lsm_tree::Cache::with_capacity_bytes(64 << 20).with_row_cache(false),
    ))
    .blob_compression(compression)
    .with_kv_separation(Some(Default::default()))
    .blob_cache_fill(BlobCacheFill::Always)
    .open()?;
    for i in 0..n {
        tree.insert(key(i), vec![b'v'; 8_192], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    Ok((folder, tree))
}

#[test]
fn a_blob_admitted_to_the_blob_cache_copies_nothing() -> lsm_tree::Result<()> {
    // The blob cache keeps each frame read under its place in its file, the
    // frame its own read's bytes, and a value is handed out as a view into
    // it: a point read that misses copies nothing into the cache, and one
    // served from the cache copies nothing either.
    let (_folder, tree) = blob_tree_without_row_cache(20, CompressionType::None)?;
    let m = tree.metrics();

    let before = m.bytes_copied();
    for i in 0..10 {
        assert!(tree.get(key(i), SeqNo::MAX)?.is_some());
    }
    assert_eq!(
        m.bytes_copied(),
        before,
        "a frame read for one value is cached as it was read",
    );

    let before = m.bytes_copied();
    for i in 0..10 {
        assert!(tree.get(key(i), SeqNo::MAX)?.is_some());
    }
    assert_eq!(m.bytes_copied(), before, "a blob-cache hit copies nothing");
    Ok(())
}

/// Reads 50 small values of a file that compresses nothing, packed and so
/// each read as its record alone, twice under `fill`, and returns the blob
/// bytes each pass read.
fn packed_reads(fill: BlobCacheFill) -> lsm_tree::Result<(u64, u64)> {
    let folder = get_tmp_folder();
    let cache =
        std::sync::Arc::new(lsm_tree::Cache::with_capacity_bytes(64 << 20).with_row_cache(false));
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(std::sync::Arc::clone(&cache))
    .blob_compression(CompressionType::None)
    .with_kv_separation(Some(
        lsm_tree::KvSeparationOptions::default().separation_threshold(1),
    ))
    .blob_cache_fill(fill)
    .open()?;
    for i in 0..50 {
        tree.insert(key(i), vec![b'v'; 200], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let m = tree.metrics();
    let pass = || -> lsm_tree::Result<u64> {
        let before = m.blob_bytes_read();
        for i in 0..50 {
            assert_eq!(
                tree.get(key(i), SeqNo::MAX)?.as_deref(),
                Some(vec![b'v'; 200].as_slice())
            );
        }
        Ok(m.blob_bytes_read() - before)
    };
    let cold = pass()?;
    Ok((cold, pass()?))
}

#[test]
fn a_packed_value_read_again_is_served_from_the_cache_that_fills() -> lsm_tree::Result<()> {
    // A small value packed beside others is read as its record alone. Under
    // `Always` it is cached as every value read is, and read again comes
    // from the cache. Under the default it stays out of a cache that has not
    // filled, which would grow on the reads' path for it, so read again it
    // reads its record again.
    for (fill, cached) in [
        (BlobCacheFill::Always, true),
        (BlobCacheFill::default(), false),
    ] {
        let (cold, again) = packed_reads(fill)?;
        assert!(cold > 0, "{fill:?}: the first reads read the blob file");
        assert!(
            cold < 50 * 300,
            "{fill:?}: {cold} B read for 50 values of 200 B"
        );
        let expected = if cached { 0 } else { cold };
        assert_eq!(again, expected, "{fill:?}: what a read again reads");
    }
    Ok(())
}

#[test]
fn a_range_within_one_chunk_copies_nothing() -> lsm_tree::Result<()> {
    // A range of a chunked value within one chunk is a view into that chunk,
    // so it copies nothing; a range across two chunks gathers them into a
    // buffer of its own and copies exactly what it returns.
    const CHUNK: u64 = 16 * 1_024;
    let folder = get_tmp_folder();
    let AnyTree::Blob(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .blob_compression(CompressionType::None)
    .with_kv_separation(Some(
        lsm_tree::KvSeparationOptions::default()
            .separation_threshold(1)
            .chunk_size(core::num::NonZeroU32::new(CHUNK as u32).expect("non-zero")),
    ))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    tree.insert("big", vec![7_u8; 4 * CHUNK as usize], 0);
    tree.flush_active_memtable(0)?;
    let m = tree.metrics();
    // The key's first lookup reads its table cold; only the ranges are
    // measured.
    tree.get_range("big", 0..1, SeqNo::MAX)?.expect("present");

    let before = m.bytes_copied();
    let within = tree
        .get_range("big", CHUNK + 10..CHUNK + 4_106, SeqNo::MAX)?
        .expect("present");
    assert_eq!(within.len(), 4_096);
    assert_eq!(
        m.bytes_copied(),
        before,
        "a range within one chunk is a view"
    );

    let before = m.bytes_copied();
    let across = tree
        .get_range("big", CHUNK - 100..CHUNK + 100, SeqNo::MAX)?
        .expect("present");
    assert_eq!(across.len(), 200);
    assert_eq!(
        m.bytes_copied() - before,
        200,
        "a range across two chunks copies what it returns"
    );
    Ok(())
}

#[test]
#[cfg(feature = "lz4")]
fn a_compressed_blob_prefetch_copies_only_its_entries() -> lsm_tree::Result<()> {
    // A scan's read-ahead caches each frame it decodes out of its coalesced
    // read. Over a compressed blob file a frame's values decompress into a
    // buffer of their own; only its list of entries, a view into the read,
    // is copied out so the cache does not keep the read alive. No value byte
    // is copied.
    let n = 50;
    let (_folder, tree) = blob_tree_without_row_cache(n, CompressionType::Lz4)?;
    let m = tree.metrics();

    let before = m.bytes_copied();
    let mut rows = 0;
    for guard in tree.iter(SeqNo::MAX, None) {
        guard.into_inner()?;
        rows += 1;
    }
    assert_eq!(rows, n);
    // An entry is 14 bytes and its key.
    let entries: u64 = (0..n).map(|i| 14 + key(i).len() as u64).sum();
    let copied = m.bytes_copied() - before;
    assert!(
        copied <= entries,
        "{copied} B copied, more than the {entries} B of entries"
    );
    Ok(())
}

/// A tree of 50 values of 8 KiB, blob files uncompressed, reading with
/// `fill`.
fn uncompressed_blob_tree(fill: BlobCacheFill) -> (TempDir, AnyTree) {
    let folder = get_tmp_folder();
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .blob_compression(CompressionType::None)
    .with_kv_separation(Some(Default::default()))
    .blob_cache_fill(fill)
    .open()
    .expect("open");
    for i in 0..50 {
        tree.insert(key(i), vec![b'v'; 8_192], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");
    (folder, tree)
}

#[test]
fn an_uncached_blob_prefetch_detaches_the_values_it_hands_out() {
    // Not cached, a scan's read-ahead still hands its values to the caller,
    // who may keep them as long as it likes. An uncompressed frame kept as a
    // view of the coalesced read would pin that whole read for as long as the
    // caller keeps a value of it, so each frame is copied out: a copy the
    // gather counter has to show.
    let (_folder, tree) = uncompressed_blob_tree(BlobCacheFill::Never);
    let value_len = 8_192_usize;
    let m = tree.metrics();
    let before = m.bytes_copied();
    let mut rows = 0_u32;
    for guard in tree.iter(SeqNo::MAX, None) {
        let (_, value) = guard.into_inner().expect("row");
        assert_eq!(value.len(), value_len);
        rows += 1;
    }
    assert_eq!(rows, 50);
    assert!(m.blob_bytes_prefetched() > 0, "the scan read ahead");
    assert!(
        m.bytes_copied() - before >= value_len as u64,
        "the read-ahead handed out views of its span, copying only {} B",
        m.bytes_copied() - before,
    );
}

#[test]
fn an_uncompressed_blob_prefetch_counts_the_records_it_copies_out() {
    // A scan's read-ahead reads a run of neighbouring frames in one buffer.
    // An uncompressed frame would otherwise be cached as a view that pins the
    // whole run, so each is copied into a buffer of its own: a copy the scan
    // performed, and one the gather counter has to show.
    let (_folder, tree) = uncompressed_blob_tree(BlobCacheFill::Always);
    let value_len = 8_192_usize;

    let m = tree.metrics();
    let before = m.bytes_copied();
    let mut rows = 0_usize;
    for guard in tree.iter(SeqNo::MAX, None) {
        let (_, value) = guard.into_inner().expect("row");
        assert_eq!(value.len(), value_len);
        rows += 1;
    }
    assert_eq!(rows, 50);
    assert!(
        m.bytes_copied() - before >= value_len as u64,
        "the read-ahead copied records out of its span but charged {} B",
        m.bytes_copied() - before,
    );
}

#[test]
fn a_multi_get_of_chunked_values_reads_them_into_place() -> lsm_tree::Result<()> {
    // A value in chunks stored as they are lies in one range of its file, so
    // a batch that reads its frames in one go hands the value out of that
    // read as it is. Chunks with frame headers between them would leave the
    // batch to copy every byte of the value once more to join them.
    let (value_len, n) = (1 << 20, 4_u32);
    let folder = get_tmp_folder();
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .blob_compression(CompressionType::None)
    .with_kv_separation(Some(Default::default()))
    .blob_cache_fill(BlobCacheFill::Never)
    // A row it admits is copied, key and handle, and counted as well.
    .use_cache(Arc::new(
        Cache::with_capacity_bytes(1 << 20).with_row_cache(false),
    ))
    .open()?;
    for i in 0..n {
        tree.insert(key(i), vec![b'v'; value_len], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let keys: Vec<Vec<u8>> = (0..n).map(key).collect();

    let m = tree.metrics();
    let before = m.bytes_copied();
    let got = tree.multi_get(&keys, SeqNo::MAX)?;
    assert!(
        got.iter()
            .all(|value| value.as_ref().map(|v| v.len()) == Some(value_len)),
        "every value is read whole",
    );
    assert_eq!(
        m.bytes_copied() - before,
        0,
        "the chunked values were assembled out of another buffer",
    );
    Ok(())
}

#[test]
fn a_point_read_admitted_to_the_row_cache_counts_the_row_it_detaches() -> lsm_tree::Result<()> {
    // A point read that misses the row cache copies the key and value it
    // resolved out of the data block, so the cached row owns its bytes rather
    // than pinning the block. That copy is a gather like any other: both
    // lookup paths (value-only and full entry) charge it, and the later hit,
    // served from the cached row, copies nothing.
    let value_len = 200;
    let (_folder, tree) = filled_tree(100, value_len, CompressionType::None);
    let m = tree.metrics();
    let row = |i: u32| (key(i).len() + value_len) as u64;

    let before = m.bytes_copied();
    assert!(tree.get(key(5), SeqNo::MAX)?.is_some());
    assert_eq!(
        m.bytes_copied() - before,
        row(5),
        "the value-only lookup detached one row into the row cache",
    );

    let before = m.bytes_copied();
    assert!(tree.get(key(5), SeqNo::MAX)?.is_some());
    assert_eq!(m.bytes_copied(), before, "a row-cache hit copies nothing",);

    let before = m.bytes_copied();
    assert!(tree.get_internal_entry(&key(7), SeqNo::MAX)?.is_some());
    assert_eq!(
        m.bytes_copied() - before,
        row(7),
        "the full-entry lookup detached one row into the row cache",
    );
    Ok(())
}

#[test]
fn streaming_a_single_segment_copies_nothing() {
    // The clause: copied counts GATHERS — building a new buffer from bytes
    // that already exist in another. A scan over one segment whose rows are
    // returned untouched builds nothing, so the counter must stay at zero.
    // If it moves here, the path is materialising something it does not need
    // to, which is precisely what the counter exists to expose.
    let (_folder, tree) = filled_tree(1_000, 32, CompressionType::None);
    let m = tree.metrics();
    let before = m.bytes_copied();

    let scanned = tree.range(key(0)..key(1_000_000), SeqNo::MAX, None).count();
    assert_eq!(scanned, 1_000, "the scan must see every row");

    assert_eq!(
        m.bytes_copied(),
        before,
        "a straight range scan gathers nothing and must not move the counter",
    );
}

#[test]
fn a_narrow_projection_over_wide_rows_copies_nothing() {
    // A key-only projection over rows carrying a large value: each column is
    // its own page, so the key column comes back as a view of the key page
    // alone, which pins no value bytes, and nothing has to be detached to
    // avoid holding the group. Without a predicate, delete mask or range bound
    // no later stage gathers either. A copy charged here would be one the
    // read did not make, or a view the reader started detaching again.
    let (_folder, tree) = columnar_segment(1_000, 4_096);
    let m = tree.metrics();
    let before = m.bytes_copied();

    let mut returned = 0;
    for batch in tree
        .columnar_scan(&[COL_USER_KEY], None, SeqNo::MAX, ..)
        .expect("scan")
    {
        returned += batch_bytes(&batch.expect("batch"));
    }
    assert!(returned > 0, "the scan must return the keys");

    let copied = m.bytes_copied() - before;
    assert_eq!(
        copied, 0,
        "the projection returned {returned} B of keys as page views but charged {copied} B",
    );
}

/// A columnar segment whose row groups hold many rows: 128 KiB groups, the
/// geometry pages are for. At a 4 KiB group of 4 KiB rows every group is one
/// row and one device read, and no page layout can make a projection cheaper.
fn wide_columnar_segment(n: u32, value_len: usize) -> (TempDir, Tree) {
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(128 * 1_024))
    .open()
    .expect("open") else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.zone_map = true;
    })
    .expect("enable columnar");
    for i in 0..n {
        tree.insert(key(i), vec![b'v'; value_len], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");
    (folder, tree)
}

/// Bytes read and decoded by one pass of `projection` over a fresh
/// [`wide_columnar_segment`], so no pass is served by another's cache.
fn projection_cost(n: u32, value_len: usize, projection: &[u16]) -> (u64, u64) {
    let (_folder, tree) = wide_columnar_segment(n, value_len);
    let m = tree.metrics();
    let (read, decoded) = (m.bytes_read(), m.bytes_decoded());
    let mut rows = 0;
    for batch in tree
        .columnar_scan(projection, None, SeqNo::MAX, ..)
        .expect("scan")
    {
        rows += batch.expect("batch").row_count;
    }
    assert_eq!(rows, n, "the projection must return every row");
    (m.bytes_read() - read, m.bytes_decoded() - decoded)
}

#[test]
fn a_narrow_projection_over_wide_rows_reads_and_decodes_only_its_pages() {
    // The acceptance the page layout exists for: projecting the keys out of
    // rows that carry a 4 KiB value must not pay for the values. A smaller
    // returned batch with the same bytes read would be a cosmetic projection,
    // so both counters are held to it, against a pass that reads the values.
    let (keys_read, keys_decoded) = projection_cost(1_000, 4_096, &[COL_USER_KEY]);
    let (all_read, all_decoded) = projection_cost(1_000, 4_096, &[COL_USER_KEY, COL_VALUE]);
    assert!(
        keys_read > 0 && keys_decoded > 0,
        "the key pass must read its pages",
    );
    assert!(
        keys_read * 20 < all_read,
        "a key-only projection read {keys_read} B against {all_read} B for keys and values",
    );
    assert!(
        keys_decoded * 20 < all_decoded,
        "a key-only projection decoded {keys_decoded} B against {all_decoded} B for keys and \
         values",
    );
}

#[test]
fn a_columnar_point_read_that_misses_reads_a_fraction_of_its_group() {
    // A point read asks the key page before anything else, so a key the group
    // does not hold costs the directory prefix and the key page, not the
    // group. Without a filter the miss reaches the group; with 128 KiB groups
    // of 4 KiB rows the rest of the group is the values, which a miss never
    // needs.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .filter_policy(lsm_tree::config::FilterPolicy::disabled())
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(128 * 1_024))
    .open()
    .expect("open") else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)
        .expect("enable columnar");
    for i in 0..200 {
        tree.insert(key(2 * i), vec![b'v'; 4_096], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");

    let m = tree.metrics();
    let before = m.bytes_read();
    assert!(
        tree.get(key(7), SeqNo::MAX).expect("get").is_none(),
        "an odd key was never written",
    );
    let miss = m.bytes_read() - before;
    assert!(
        miss > 0 && miss < 16 * 1_024,
        "a miss read {miss} B of a 128 KiB group; it needs only the directory and key page",
    );
}

#[test]
fn a_columnar_point_read_that_hits_reads_only_the_row_page_holding_its_key() {
    // A hit reads the key pages to find the key, then only the row page that
    // holds it: with 128 KiB groups of 4 KiB rows cut into 4 KiB row pages,
    // that is one row's value, not the group's.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .filter_policy(lsm_tree::config::FilterPolicy::disabled())
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(128 * 1_024))
    .columnar_page_size_policy(lsm_tree::config::BlockSizePolicy::all(4 * 1_024))
    .open()
    .expect("open") else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)
        .expect("enable columnar");
    for i in 0..200 {
        tree.insert(key(i), vec![b'v'; 4_096], u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");

    let m = tree.metrics();
    let before = m.bytes_read();
    let got = tree
        .get(key(7), SeqNo::MAX)
        .expect("get")
        .expect("a written key");
    assert_eq!(got.len(), 4_096);
    let hit = m.bytes_read() - before;
    assert!(
        hit > 4_096 && hit < 16 * 1_024,
        "a hit read {hit} B of a 128 KiB group; it needs the key pages and one row page",
    );
}

/// Row `i`'s value in [`zoned_tree`]: distinct, ascending with the key.
fn zoned_value(i: u32) -> Vec<u8> {
    let mut value = format!("val{i:06}").into_bytes();
    value.resize(100, b'v');
    value
}

/// A columnar tree of `n` rows with [`zoned_value`]s in 128 KiB groups of
/// 4 KiB row pages: some thirty row pages a group, each with its zones.
fn zoned_tree(n: u32) -> (TempDir, Tree) {
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .filter_policy(lsm_tree::config::FilterPolicy::disabled())
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(128 * 1_024))
    .columnar_page_size_policy(lsm_tree::config::BlockSizePolicy::all(4 * 1_024))
    .open()
    .expect("open") else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.zone_map = true;
    })
    .expect("enable columnar");
    for i in 0..n {
        tree.insert(key(i), zoned_value(i), u64::from(i));
    }
    tree.flush_active_memtable(0).expect("flush");
    (folder, tree)
}

/// Bytes read and rows returned by one predicate scan of `predicate` over a
/// fresh [`zoned_tree`] of 2000 rows.
fn predicate_cost(predicate: &ColumnRangePredicate) -> (u64, u32) {
    let (_folder, tree) = zoned_tree(2_000);
    let m = tree.metrics();
    let before = m.bytes_read();
    let mut rows = 0;
    for batch in tree
        .columnar_scan(&[COL_USER_KEY, COL_VALUE], Some(predicate), SeqNo::MAX, ..)
        .expect("scan")
    {
        rows += batch.expect("batch").row_count;
    }
    (m.bytes_read() - before, rows)
}

#[test]
fn a_key_predicate_reads_the_row_pages_its_zones_admit_not_the_group() {
    // The zone map admits the one group holding the keys; the key zones in
    // its directory admit the one or two row pages holding them. What is read
    // is the directory and those pages, not the group's 128 KiB.
    let (read, rows) = predicate_cost(&ColumnRangePredicate {
        column_id: COL_USER_KEY,
        lower: Some(key(500)),
        upper: Some(key(520)),
        apply: PredicateApply::Filter,
    });
    assert_eq!(rows, 21, "the predicate selects 21 keys");
    assert!(
        read < 24 * 1_024,
        "a 21-row key range read {read} B; it needs the directory and a couple of row pages",
    );
}

#[test]
fn a_value_predicate_reads_its_zone_block_and_the_row_pages_it_admits() {
    // Zones of the value column are in the zone block after the pages, so a
    // predicate on it reads that block, then only the row pages whose value
    // zones admit it.
    let (read, rows) = predicate_cost(&ColumnRangePredicate {
        column_id: COL_VALUE,
        lower: Some(zoned_value(500)),
        upper: Some(zoned_value(520)),
        apply: PredicateApply::Filter,
    });
    assert_eq!(rows, 21, "the predicate selects 21 values");
    assert!(
        read < 32 * 1_024,
        "a 21-row value range read {read} B; it needs the directory, the zone block and a \
         couple of row pages",
    );
}

#[test]
fn a_columnar_point_read_that_hits_reads_one_key_page_not_every_one() {
    // The key zones name the row page that can hold the key, so a hit reads
    // that row page's key page and its other pages, not the key pages of the
    // whole group.
    let (_folder, tree) = zoned_tree(2_000);
    let m = tree.metrics();
    let before = m.bytes_read();
    let got = tree
        .get(key(700), SeqNo::MAX)
        .expect("get")
        .expect("a written key");
    assert_eq!(&*got, zoned_value(700).as_slice());
    let hit = m.bytes_read() - before;
    assert!(
        hit < 12 * 1_024,
        "a hit read {hit} B; it needs the directory, one key page and one row page",
    );
}

#[test]
fn a_projection_repeated_from_the_cache_reads_nothing_and_a_wider_one_only_new_pages() {
    // Pages are cached one by one, so a second projection over the same rows
    // is served from the cache, and a wider one reads only the pages the first
    // did not: the directory and the key pages are already there.
    let (_folder, tree) = wide_columnar_segment(1_000, 4_096);
    let m = tree.metrics();
    let scan = |projection: &[u16]| {
        for batch in tree
            .columnar_scan(projection, None, SeqNo::MAX, ..)
            .expect("scan")
        {
            batch.expect("batch");
        }
    };

    scan(&[COL_USER_KEY]);
    let after_keys = m.bytes_read();
    scan(&[COL_USER_KEY]);
    assert_eq!(
        m.bytes_read(),
        after_keys,
        "a repeated projection must be served from the cache",
    );

    scan(&[COL_USER_KEY, COL_VALUE]);
    let widened = m.bytes_read() - after_keys;
    let (all_read, _) = projection_cost(1_000, 4_096, &[COL_USER_KEY, COL_VALUE]);
    assert!(
        widened > 0 && widened < all_read,
        "widening the projection read {widened} B; a cold pass for the same columns reads \
         {all_read} B, and the cached directory and key pages must not be read again",
    );
}

#[test]
fn a_range_bounded_columnar_scan_of_one_segment_counts_its_filter_gather() {
    // A bounded range over a single segment masks the rows outside it, which
    // builds a new batch from the decoded one. That is a gather whether or not
    // other segments overlap, so it must be charged exactly as the overlapping
    // merge's filter is; otherwise a singleton layout reports zero copies for
    // the same work and wins every comparison by not being instrumented.
    let (_folder, tree) = columnar_segment(1_000, 32);
    let m = tree.metrics();
    let before = m.bytes_copied();

    let mut returned = 0;
    let mut rows = 0;
    for batch in tree
        .columnar_scan(
            &[COL_USER_KEY, COL_VALUE],
            None,
            SeqNo::MAX,
            UserKey::from(key(100))..UserKey::from(key(200)),
        )
        .expect("scan")
    {
        let batch = batch.expect("batch");
        rows += batch.row_count;
        returned += batch_bytes(&batch);
    }
    assert_eq!(rows, 100, "the range holds exactly 100 rows");

    // The projection is exactly what the mask needs, so every returned batch
    // is one the mask built. A block wholly outside the range is masked too and
    // builds an empty batch (its offset arrays still exist), so the charge may
    // exceed what came back, never fall short of it.
    let copied = m.bytes_copied() - before;
    assert!(
        copied >= returned,
        "the range mask built {returned} B of returned batches but charged {copied} B",
    );
}

/// The bytes a scan batch of `keys` holds for the key, seqno and value
/// columns: two offset tables of `rows + 1` entries, the keys, one 8-byte
/// seqno per row and the values.
fn key_seqno_value_bytes(keys: core::ops::Range<u32>, value_len: usize) -> u64 {
    let rows = keys.len() as u64;
    let key_bytes: u64 = keys.map(|i| key(i).len() as u64).sum();
    2 * (rows + 1) * 4 + key_bytes + 8 * rows + rows * value_len as u64
}

#[test]
fn a_merged_columnar_scan_counts_the_seqno_column_it_rewrites() -> lsm_tree::Result<()> {
    // Overlapping segments carry different seqno offsets, so the merge writes
    // each chosen row's effective seqno rather than the stored one. It builds
    // every output column straight from the source batches its rows sit in,
    // the seqno column from the effective seqnos, so what it copies is the
    // output and nothing else: no join of the source batches, no second
    // buffer for the seqnos. Each segment is one block of one row page, so
    // every gather of the merge is known.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(1 << 20))
    .columnar_page_size_policy(lsm_tree::config::BlockSizePolicy::all(1 << 20))
    .open()?
    else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    for i in 0..1_000 {
        tree.insert(key(i), vec![b'v'; 32], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    for i in 500..1_500 {
        tree.insert(key(i), vec![b'w'; 32], 2_000 + u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let m = tree.metrics();
    let before = m.bytes_copied();

    let mut returned = 0;
    let mut rows = 0_u64;
    for batch in tree.columnar_scan(&[COL_USER_KEY, COL_SEQNO, COL_VALUE], None, SeqNo::MAX, ..)? {
        let batch = batch?;
        rows += u64::from(batch.row_count);
        returned += batch_bytes(&batch);
    }
    assert_eq!(rows, 1_500, "the merge yields every key once");

    assert_eq!(
        m.bytes_copied() - before,
        returned,
        "the merge copies the rows it returns, their effective seqnos included, \
         and nothing else",
    );
    Ok(())
}

#[test]
fn a_merged_columnar_scan_over_many_row_pages_copies_each_row_a_bounded_number_of_times()
-> lsm_tree::Result<()> {
    // The merge joins every visible row page of the overlapping segments into
    // one batch. Joined once, that is one more copy of the rows; folded page by
    // page into an accumulator, it re-copies everything gathered so far for
    // each page, and a segment of many small row pages multiplies the copies.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(1 << 20))
    .columnar_page_size_policy(lsm_tree::config::BlockSizePolicy::all(1_024))
    .open()?
    else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    for i in 0..1_000 {
        tree.insert(key(i), vec![b'v'; 32], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    for i in 500..1_500 {
        tree.insert(key(i), vec![b'w'; 32], 2_000 + u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let m = tree.metrics();
    let before = m.bytes_copied();

    let mut returned = 0;
    let mut rows = 0_u64;
    for batch in tree.columnar_scan(&[COL_USER_KEY, COL_SEQNO, COL_VALUE], None, SeqNo::MAX, ..)? {
        let batch = batch?;
        rows += u64::from(batch.row_count);
        returned += batch_bytes(&batch);
    }
    assert_eq!(rows, 1_500, "the merge yields every key once");

    // The gathers of one row page per segment, plus an offset table's worth
    // for each of the row pages the segments hold (a 1 KiB page holds about
    // twenty of these rows).
    let rows_per_page = 20;
    let pages = (1_000 + 1_000) / rows_per_page;
    let first = key_seqno_value_bytes(0..1_000, 32);
    let second = key_seqno_value_bytes(500..1_500, 32);
    let linear = 2 * (first + second) + returned + 8 * rows + 2 * 2 * 4 * pages;
    let copied = m.bytes_copied() - before;
    assert!(
        copied <= linear,
        "the merge copied {copied} B; joining its row pages once copies at most {linear} B",
    );
    Ok(())
}

#[test]
fn a_scan_of_one_ingested_segment_counts_the_seqno_column_it_globalizes() -> lsm_tree::Result<()> {
    // A bulk-ingested segment stores its rows at local seqno 0 and carries its
    // place in the tree as a per-segment offset. Returning its seqno column
    // therefore writes each row's effective seqno into a new column, even on
    // the path that otherwise streams the segment untouched: that rewrite is a
    // gather, 8 bytes per row, and the only one this scan performs.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::new(100),
        SequenceNumberCounter::default(),
    )
    .open()?
    else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    let n = 1_000;
    let entries: Vec<InternalValue> = (0..n)
        .map(|i| InternalValue::from_components(key(i), b"vv", 0, ValueType::Value))
        .collect();
    let any = AnyTree::Standard(tree.clone());
    let mut ingest = any.ingestion()?;
    ingest.write_columnar_batch(&entries_to_column_batch(&entries)?)?;
    ingest.finish()?;
    let m = tree.metrics();
    let before = m.bytes_copied();

    let mut rows = 0_u64;
    for batch in tree.columnar_scan(&[COL_USER_KEY, COL_SEQNO, COL_VALUE], None, SeqNo::MAX, ..)? {
        let batch = batch?;
        let seqnos = batch
            .columns
            .iter()
            .find(|c| c.column_id == COL_SEQNO)
            .expect("seqno column");
        assert!(
            seqnos.data.as_chunks::<8>().0.iter().all(|s| *s != [0; 8]),
            "the returned seqnos are the segment's effective ones, not its local zeros",
        );
        rows += u64::from(batch.row_count);
    }
    assert_eq!(rows, u64::from(n), "the scan yields every ingested row");
    assert_eq!(
        m.bytes_copied() - before,
        8 * rows,
        "the globalized seqno column is one gather of 8 bytes per row",
    );
    Ok(())
}

/// A columnar tree holding `n` rows ingested with the value split into one
/// fixed-width sub-column, so a row read has to rebuild each value.
fn subcolumn_segment(n: u32) -> (TempDir, Tree) {
    let (folder, tree) = columnar_segment(0, 0);
    let entries: Vec<InternalValue> = (0..n)
        .map(|i| InternalValue::from_components(key(i), b"ignored", 0, ValueType::Value))
        .collect();
    let mut batch = entries_to_column_batch(&entries).expect("transpose");
    batch.columns.pop();
    batch.columns.push(Column {
        column_id: 3,
        type_tag: TypeTag::Fixed(4),
        validity: None,
        data: (0..n)
            .flat_map(u32::to_le_bytes)
            .collect::<Vec<u8>>()
            .into(),
    });
    let any = AnyTree::Standard(tree.clone());
    let mut ingest = any.ingestion().expect("ingestion");
    ingest.write_columnar_batch(&batch).expect("write batch");
    ingest.finish().expect("finish");
    (folder, tree)
}

/// A columnar tree of `n` rows whose value is split into a 1000-byte bytes
/// sub-column and a fixed-width one, with the framed value a row read rebuilds
/// from them. The wide cell keeps the rebuilt value far larger than a row
/// block's own framing, so a copy of it is unmistakable in the counter.
fn wide_subcolumn_segment(n: u32) -> (TempDir, Tree, Vec<u8>) {
    let (folder, tree) = columnar_segment(0, 0);
    let cell = vec![b'w'; 1_000];
    let entries: Vec<InternalValue> = (0..n)
        .map(|i| InternalValue::from_components(key(i), cell.as_slice(), 0, ValueType::Value))
        .collect();
    let mut batch = entries_to_column_batch(&entries).expect("transpose");
    batch.columns.push(Column {
        column_id: COL_VALUE + 1,
        type_tag: TypeTag::Fixed(4),
        validity: None,
        data: (0..n)
            .flat_map(u32::to_le_bytes)
            .collect::<Vec<u8>>()
            .into(),
    });
    let any = AnyTree::Standard(tree.clone());
    let mut ingest = any.ingestion().expect("ingestion");
    ingest.write_columnar_batch(&batch).expect("write batch");
    ingest.finish().expect("finish");
    // Every row frames the same two cells, so every rebuilt value is this long.
    let framed = lsm_tree::table::columnar::frame_value_cells(&[
        (TypeTag::Bytes, &cell),
        (TypeTag::Fixed(4), &[0; 4]),
    ])
    .expect("frame");
    (folder, tree, framed)
}

#[test]
fn a_point_read_of_a_split_value_counts_the_value_it_frames_and_the_cached_row() {
    // A columnar point read of a value split over sub-columns frames the
    // value from its cells, and the row cache keeps its own copy of the row.
    // Two copies, each charged at the size of what it built, and no third:
    // the row found is not encoded into a block to be read again.
    let n = 200;
    let (_folder, tree, framed) = wide_subcolumn_segment(n);
    let m = tree.metrics();

    let before = m.bytes_copied();
    for i in 0..n {
        let got = tree.get(key(i), SeqNo::MAX).expect("get").expect("present");
        // Rows differ in their fixed-width cell, not in their framed length.
        assert_eq!(
            got.len(),
            framed.len(),
            "the read rebuilds the framed value"
        );
    }
    let framing = u64::from(n) * framed.len() as u64;
    let cached_rows = u64::from(n) * (key(0).len() + framed.len()) as u64;
    assert_eq!(
        m.bytes_copied() - before,
        framing + cached_rows,
        "each value is framed once ({framing} B) and each row copied into the row \
         cache once ({cached_rows} B)",
    );
}

#[test]
fn a_multi_get_caching_a_chunked_head_detaches_it_from_the_whole_value_read() {
    // A cold multi-get reads a chunked value's head and chunks in one buffer.
    // Cached as a view of that buffer, the head would keep the whole value's
    // read alive while the cache charges it a few bytes. The cache here is too
    // small to keep a value whole, so it keeps the head, and a multi-get that
    // caches what it reads copies the head out: a copy the gather counter
    // shows beside the value it assembles, which a multi-get caching nothing
    // makes too.
    let value_len = 1 << 20;
    // Keys long enough that a head's entries are not held inline; three, so
    // the multi-get takes its batched path rather than reading key by key.
    let keys = [vec![b'k'; 64], vec![b'l'; 64], vec![b'm'; 64]];
    let copied = |fill: BlobCacheFill| {
        let folder = get_tmp_folder();
        let config = || {
            Config::new(
                folder.path(),
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .blob_compression(CompressionType::None)
            // Each value is a head and four chunks.
            .with_kv_separation(Some(
                lsm_tree::KvSeparationOptions::default()
                    .chunk_size(core::num::NonZeroU32::new(256 * 1024).expect("non-zero")),
            ))
            .blob_cache_fill(fill)
            .use_cache(std::sync::Arc::new(lsm_tree::Cache::with_capacity_bytes(
                512 * 1024,
            )))
        };
        {
            let tree = config().open().expect("open");
            for (seqno, key) in (0..).zip(&keys) {
                tree.insert(key, vec![b'v'; value_len], seqno);
            }
            tree.flush_active_memtable(0).expect("flush");
        }
        // Reopened, so nothing is cached and the multi-get reads cold.
        let tree = config().open().expect("reopen");
        let m = tree.metrics();
        let before = m.bytes_copied();
        let got = tree.multi_get(&keys, SeqNo::MAX).expect("multi_get");
        for value in got {
            assert_eq!(value.expect("every value").len(), value_len);
        }
        m.bytes_copied() - before
    };
    let cached = copied(BlobCacheFill::Always);
    let uncached = copied(BlobCacheFill::Never);
    assert!(
        cached > uncached,
        "caching the head copied nothing beyond the value ({cached} B against \
         {uncached} B uncached): it is a view of the whole value's read",
    );
}

#[test]
fn a_multi_get_of_a_split_value_counts_the_values_it_frames_and_nothing_else() {
    // A batch read of a value split over sub-columns frames each value from
    // its cells, once, and that is all it copies: the group is read through
    // its pages and not rebuilt into a row block.
    let n = 200;
    let (_folder, tree, framed) = wide_subcolumn_segment(n);
    let m = tree.metrics();

    let keys: Vec<Vec<u8>> = (0..n).map(key).collect();
    let before = m.bytes_copied();
    let got = tree.multi_get(&keys, SeqNo::MAX).expect("multi_get");
    assert!(got.iter().all(Option::is_some), "every key is present");
    let values = u64::from(n) * framed.len() as u64;
    assert_eq!(
        m.bytes_copied() - before,
        values,
        "each value is framed once and nothing else is copied",
    );
}

#[test]
fn scanning_rows_of_a_single_value_column_copies_nothing() {
    // A columnar segment whose value is one plain bytes column hands every
    // row its key and value as views into the decoded column buffers. Nothing
    // is built, so a row scan over it must leave the counter where it was;
    // charging the row lengths would report a zero-copy scan as copying the
    // whole dataset.
    let (_folder, tree) = columnar_segment(1_000, 32);
    let m = tree.metrics();

    let before = m.bytes_copied();
    let scanned = tree.range(key(0)..key(1_000_000), SeqNo::MAX, None).count();
    assert_eq!(scanned, 1_000, "the scan must see every row");
    assert_eq!(
        m.bytes_copied(),
        before,
        "a scan of view-backed rows gathers nothing",
    );
}

#[test]
fn scanning_rows_of_a_split_value_counts_their_reconstruction() {
    // A value stored as sub-columns has no contiguous copy on disk: each row
    // read builds it into a fresh buffer. That rebuild is the gather a row
    // reader pays for the split layout, and it must be charged.
    let (_folder, tree) = subcolumn_segment(1_000);
    let m = tree.metrics();

    let before = m.bytes_copied();
    let mut value_bytes = 0;
    for kv in tree.range(key(0)..key(1_000_000), SeqNo::MAX, None) {
        let (_, v) = kv.into_inner().expect("row");
        value_bytes += v.len() as u64;
    }
    assert!(value_bytes > 0, "the scan must return values");
    assert_eq!(
        m.bytes_copied() - before,
        value_bytes,
        "every rebuilt value is one gather, sized as what it built",
    );
}

#[test]
fn a_point_read_of_a_columnar_segment_copies_only_the_row_it_caches() {
    // A columnar point read of a value one column stores whole hands the
    // value out as a view of its page: the only copy is the row cache's own
    // of the row. Guards against the read copying the rows it found into a
    // block of their own to search it.
    let (_folder, tree) = columnar_segment(1_000, 32);
    let m = tree.metrics();

    let before = m.bytes_copied();
    let got = tree.get(key(7), SeqNo::MAX).expect("get").expect("present");
    assert_eq!(got.len(), 32, "the point read returns the whole value");
    assert_eq!(
        m.bytes_copied() - before,
        (key(7).len() + 32) as u64,
        "the row cache's copy of the row is the read's only one",
    );
}

#[test]
fn a_predicate_scan_of_one_segment_counts_its_filter_gather() {
    // The predicate is pushed into the table scan on the single-segment path,
    // and the table filters each block into a new batch there. The same
    // predicate over overlapping segments is charged in the merge; charging
    // it here too keeps the two layouts comparable.
    let (_folder, tree) = columnar_segment(1_000, 32);
    let m = tree.metrics();
    let before = m.bytes_copied();

    let pred = ColumnRangePredicate {
        column_id: COL_USER_KEY,
        lower: Some(key(100)),
        upper: Some(key(199)),
        apply: PredicateApply::Filter,
    };
    let mut returned = 0;
    let mut rows = 0;
    for batch in tree
        .columnar_scan(&[COL_USER_KEY, COL_VALUE], Some(&pred), SeqNo::MAX, ..)
        .expect("scan")
    {
        let batch = batch.expect("batch");
        rows += batch.row_count;
        returned += batch_bytes(&batch);
    }
    assert_eq!(rows, 100, "the predicate selects exactly 100 rows");

    assert_eq!(
        m.bytes_copied() - before,
        returned,
        "the predicate mask built the returned batch, so its bytes are the gather",
    );
}

/// A columnar tree whose two flushed segments overlap on keys 500..1000, so a
/// scan over them takes the merge. Each segment is one block of one row page,
/// so every gather of the merge is known.
fn overlapping_segments() -> lsm_tree::Result<(TempDir, Tree)> {
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(1 << 20))
    .columnar_page_size_policy(lsm_tree::config::BlockSizePolicy::all(1 << 20))
    .open()?
    else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)?;
    for i in 0..1_000 {
        tree.insert(key(i), vec![b'v'; 32], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    for i in 500..1_500 {
        tree.insert(key(i), vec![b'w'; 32], 2_000 + u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    Ok((folder, tree))
}

/// Scans `tree` with `projection` and `pred` at `seqno`, returning the rows,
/// the bytes of the batches it yields, and the batches.
fn scan_cost(
    tree: &Tree,
    projection: &[u16],
    pred: Option<&ColumnRangePredicate>,
    seqno: SeqNo,
) -> lsm_tree::Result<(u64, u64, Vec<ColumnBatch>)> {
    let mut rows = 0_u64;
    let mut returned = 0;
    let mut batches = Vec::new();
    for batch in tree.columnar_scan(projection, pred, seqno, ..)? {
        let batch = batch?;
        rows += u64::from(batch.row_count);
        returned += batch_bytes(&batch);
        batches.push(batch);
    }
    Ok((rows, returned, batches))
}

/// The cells of column `id` across `batches`, in order: a bytes column's
/// values, or a fixed-width column's cells.
fn cells(batches: &[ColumnBatch], id: u16) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for batch in batches {
        let col = batch
            .columns
            .iter()
            .find(|c| c.column_id == id)
            .expect("the column is returned");
        let rows = batch.row_count as usize;
        if let Some(width) = col.type_tag.fixed_width() {
            out.extend(
                col.data
                    .chunks_exact(usize::from(width))
                    .map(<[u8]>::to_vec),
            );
            continue;
        }
        let off = |i: usize| {
            let b: [u8; 4] = col.data[i * 4..i * 4 + 4].try_into().expect("an offset");
            u32::from_le_bytes(b) as usize
        };
        let payload = &col.data[(rows + 1) * 4..];
        out.extend((0..rows).map(|i| payload[off(i)..off(i + 1)].to_vec()));
    }
    out
}

#[test]
fn a_merged_scan_with_a_selective_predicate_copies_only_the_rows_it_keeps() -> lsm_tree::Result<()>
{
    // The merge's predicate judges each decided row in the batch the row was
    // taken from, so a predicate keeping 1% of the rows gathers that 1% and
    // nothing else: not every decided row first and the kept ones again.
    let (_folder, tree) = overlapping_segments()?;
    let pred = ColumnRangePredicate {
        column_id: COL_USER_KEY,
        lower: Some(key(700)),
        upper: Some(key(714)),
        apply: PredicateApply::Filter,
    };
    let m = tree.metrics();
    let before = m.bytes_copied();

    let (rows, returned, batches) = scan_cost(
        &tree,
        &[COL_USER_KEY, COL_SEQNO, COL_VALUE],
        Some(&pred),
        SeqNo::MAX,
    )?;
    assert_eq!(rows, 15, "the predicate keeps keys 700 to 714");
    assert_eq!(
        cells(&batches, COL_USER_KEY),
        (700..=714).map(key).collect::<Vec<_>>(),
        "the rows kept are exactly the keys the predicate selects",
    );
    assert_eq!(
        m.bytes_copied() - before,
        returned,
        "the merge copies the rows the predicate keeps, and nothing else",
    );
    Ok(())
}

#[test]
fn a_merged_scan_with_a_seqno_predicate_judges_the_effective_seqnos() -> lsm_tree::Result<()> {
    // The merge returns each row with its effective seqno, and a predicate on
    // the seqno column judges that one, here the second segment's rows from
    // seqno 2_700 on, before anything is gathered.
    let (_folder, tree) = overlapping_segments()?;
    let pred = ColumnRangePredicate {
        column_id: COL_SEQNO,
        lower: Some(2_700_u64.to_be_bytes().to_vec()),
        upper: None,
        apply: PredicateApply::Filter,
    };
    let m = tree.metrics();
    let before = m.bytes_copied();

    let (rows, returned, batches) =
        scan_cost(&tree, &[COL_SEQNO, COL_VALUE], Some(&pred), SeqNo::MAX)?;
    assert_eq!(
        rows, 800,
        "keys 700 to 1499 were written at seqno 2_700 or later"
    );
    assert_eq!(
        cells(&batches, COL_SEQNO),
        (2_700_u64..3_500)
            .map(|s| s.to_le_bytes().to_vec())
            .collect::<Vec<_>>(),
        "each kept row is the newest version of its key, at its effective seqno",
    );
    assert_eq!(
        m.bytes_copied() - before,
        returned,
        "the merge copies the rows the predicate keeps, and nothing else",
    );
    Ok(())
}

#[test]
fn a_deduped_segment_scan_with_a_selective_predicate_copies_only_the_rows_it_keeps()
-> lsm_tree::Result<()> {
    // A segment that records deletions is deduped key by key, and the
    // predicate judges each key's surviving row in the same pass, so the rows
    // it keeps are gathered once, without the key and value-type columns the
    // scan decoded only for the dedup and the predicate.
    let (_folder, tree) = columnar_segment(0, 0);
    for i in 0..1_000 {
        tree.insert(key(i), vec![b'v'; 32], u64::from(i));
    }
    for i in 0..10 {
        tree.remove(key(i), 1_000 + u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let pred = ColumnRangePredicate {
        column_id: COL_USER_KEY,
        lower: Some(key(500)),
        upper: Some(key(514)),
        apply: PredicateApply::Filter,
    };
    let m = tree.metrics();
    let before = m.bytes_copied();

    let (rows, returned, _) = scan_cost(&tree, &[COL_VALUE], Some(&pred), SeqNo::MAX)?;
    assert_eq!(rows, 15, "the predicate keeps keys 500 to 514");
    assert_eq!(
        m.bytes_copied() - before,
        returned,
        "the dedup copies the projected cells of the rows the predicate keeps, \
         and nothing else",
    );
    Ok(())
}

#[test]
fn a_snapshot_straddling_one_segment_copies_only_the_projected_rows_it_sees() -> lsm_tree::Result<()>
{
    // A snapshot inside a segment's seqnos masks the rows it cannot see. The
    // seqno column is decoded for the mask alone, so the visible rows are
    // gathered without it, and a page whose rows are all visible is handed on
    // as decoded: only the page the snapshot cuts through is copied.
    let (_folder, tree) = columnar_segment(1_000, 32);
    let m = tree.metrics();
    let before = m.bytes_copied();

    let (rows, returned, _) = scan_cost(&tree, &[COL_VALUE], None, 500)?;
    assert_eq!(rows, 500, "the rows written below seqno 500 are visible");
    let copied = m.bytes_copied() - before;
    assert!(
        copied > 0 && copied < returned,
        "the mask copied {copied} bytes of the {returned} it returned: the cut page's \
         visible cells alone",
    );
    Ok(())
}

#[test]
fn a_columnar_point_read_that_misses_decodes_only_the_key_page() {
    // A point read looks the key up in the key page before it reads anything
    // else, so a miss never decodes the value page and never copies its
    // validity; a hit then reads the value page and copies it. With no filter,
    // a key absent from the segment but inside its key range reaches the
    // group.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .filter_policy(lsm_tree::config::FilterPolicy::disabled())
    .open()
    .expect("open") else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| cfg.columnar = true)
        .expect("enable columnar");
    let n = 64_u32;
    let entries: Vec<InternalValue> = (0..n)
        .map(|i| InternalValue::from_components(key(2 * i), b"ignored", 0, ValueType::Value))
        .collect();
    let mut batch = entries_to_column_batch(&entries).expect("transpose");
    batch.columns.pop();
    let rows = n as usize;
    batch.columns.push(Column {
        column_id: 3,
        type_tag: TypeTag::Fixed(4),
        validity: Some(vec![0b0101_0101; rows.div_ceil(8)]),
        data: vec![0; rows * 4].into(),
    });
    let any = AnyTree::Standard(tree.clone());
    let mut ingest = any.ingestion().expect("ingestion");
    ingest.write_columnar_batch(&batch).expect("write batch");
    ingest.finish().expect("finish");

    let m = tree.metrics();
    let before = m.bytes_copied();
    assert!(
        tree.get(key(3), SeqNo::MAX).expect("get").is_none(),
        "an odd key was never written",
    );
    assert_eq!(
        m.bytes_copied(),
        before,
        "a miss must not decode the nullable value page",
    );

    assert!(
        tree.get(key(2), SeqNo::MAX).expect("get").is_some(),
        "an even key was written",
    );
    assert!(
        m.bytes_copied() > before,
        "a hit decoded the value page and copied its validity, but charged nothing",
    );
}

#[test]
fn a_compaction_counts_nothing_it_reads_or_opens() -> lsm_tree::Result<()> {
    // Compaction reads its inputs and then opens its outputs, and opening a
    // table walks its index to build the table's locator. Neither is a read a
    // caller made, so neither may move the read counters: a background
    // compaction running beside a measured read would otherwise inflate it.
    let folder = get_tmp_folder();
    let config = || {
        Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    {
        let tree = config().open()?;
        for i in 0..8 {
            tree.insert(key(i), vec![b'b'; 64 * 1024], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
        tree.insert(key(100), b"x", 100);
        tree.flush_active_memtable(0)?;
    }

    let tree = config().open()?;
    let m = tree.metrics();
    let (read, decoded) = (m.bytes_read(), m.bytes_decoded());
    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(m.bytes_read(), read, "the compaction's reads were counted");
    assert_eq!(
        m.bytes_decoded(),
        decoded,
        "the compaction's decoding was counted"
    );
    Ok(())
}

/// A standard tree whose tables keep a partitioned index that is neither
/// pinned nor cached, so every walk of it reads index blocks from disk: the
/// shape in which a maintenance walk that forgot to detach from the tree's
/// metrics shows up in the read counters.
fn cold_index_tree(folder: &TempDir) -> lsm_tree::Result<Tree> {
    use lsm_tree::config::{BlockSizePolicy, PinningPolicy};
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(BlockSizePolicy::all(512))
    .index_block_partitioning_policy(PinningPolicy::all(true))
    .index_block_pinning_policy(PinningPolicy::disabled())
    .use_cache(std::sync::Arc::new(lsm_tree::Cache::with_capacity_bytes(0)))
    .open()?
    else {
        panic!("expected a standard tree");
    };
    Ok(tree)
}

#[test]
fn a_patrol_scrub_over_a_cold_index_counts_nothing() -> lsm_tree::Result<()> {
    // A patrol scrub is maintenance: it walks each table's index to find the
    // blocks it verifies. With an index that is read from disk on every walk,
    // that walk must stay out of the read counters like the blocks it reads.
    let folder = get_tmp_folder();
    let tree = cold_index_tree(&folder)?;
    for i in 0..5_000 {
        tree.insert(key(i), vec![b'v'; 64], u64::from(i));
    }
    tree.flush_active_memtable(0)?;

    let m = tree.metrics();
    let (read, decoded) = (m.bytes_read(), m.bytes_decoded());
    let report =
        lsm_tree::scrub::patrol_scrub(&tree, &lsm_tree::scrub::PatrolScrubOptions::default());
    assert!(
        report.is_ok(),
        "the scrub must find nothing wrong: {report:?}"
    );
    assert_eq!(m.bytes_read(), read, "the scrub's index walk was counted");
    assert_eq!(
        m.bytes_decoded(),
        decoded,
        "the scrub's index decoding was counted"
    );
    Ok(())
}

#[test]
fn a_compaction_over_a_cold_index_counts_nothing() -> lsm_tree::Result<()> {
    // The serial compaction scanner walks each input's index too; with a cold
    // index that walk reads from disk, and it is maintenance all the same.
    let folder = get_tmp_folder();
    let tree = cold_index_tree(&folder)?;
    for round in 0..2_u32 {
        for i in 0..2_500 {
            tree.insert(key(i), vec![b'v'; 64], u64::from(round * 2_500 + i));
        }
        tree.flush_active_memtable(0)?;
    }

    let m = tree.metrics();
    let (read, decoded) = (m.bytes_read(), m.bytes_decoded());
    tree.major_compact(u64::MAX, 5_000)?;
    assert_eq!(
        m.bytes_read(),
        read,
        "the compaction's index walk was counted"
    );
    assert_eq!(
        m.bytes_decoded(),
        decoded,
        "the compaction's index decoding was counted"
    );
    Ok(())
}

#[test]
fn a_parallel_sub_compaction_counts_nothing_it_reads() -> lsm_tree::Result<()> {
    // A compaction split across threads reads each input through a key-bounded
    // table iterator rather than the serial scanner. It is the same maintenance
    // either way, so the read counters must not move for it.
    let folder = get_tmp_folder();
    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(lsm_tree::config::BlockSizePolicy::all(512))
    .compaction_threads(4)
    .subcompaction_min_bytes(0)
    .open()?;

    let n = 2_000;
    // A bottom level of several tables, the boundaries the split follows.
    for i in 0..n {
        tree.insert(key(i), vec![b'a'; 64], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    tree.major_compact(4_096, 0)?;
    let bottom_tables = tree.table_count();
    assert!(bottom_tables > 1, "the split needs several bottom tables");

    for i in 0..n {
        tree.insert(key(i), vec![b'b'; 64], u64::from(n + i));
    }
    tree.flush_active_memtable(0)?;

    let m = tree.metrics();
    let (read, decoded, copied) = (m.bytes_read(), m.bytes_decoded(), m.bytes_copied());
    tree.major_compact(u64::MAX, 0)?;
    assert!(
        tree.table_count() > 1,
        "the compaction must have split for the bounded path to run",
    );
    assert_eq!(
        m.bytes_read(),
        read,
        "the sub-compactions' reads were counted"
    );
    assert_eq!(
        m.bytes_decoded(),
        decoded,
        "the sub-compactions' decoding was counted"
    );
    assert_eq!(
        m.bytes_copied(),
        copied,
        "the sub-compactions' copies were counted"
    );
    Ok(())
}

#[test]
fn a_parallel_sub_compaction_of_columnar_segments_counts_nothing_it_reads() -> lsm_tree::Result<()>
{
    // The columnar twin of the test above. A columnar input is read one row
    // group at a time, directory and pages in one request, through a loader of
    // its own; it has to carry the maintenance charge exactly as the row-major
    // loader does, or a compaction beside a measured read would count its
    // whole input.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .columnar_row_group_size_policy(lsm_tree::config::BlockSizePolicy::all(512))
    .compaction_threads(4)
    .subcompaction_min_bytes(0)
    .open()?
    else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.zone_map = true;
    })?;

    let n = 2_000;
    for i in 0..n {
        tree.insert(key(i), vec![b'a'; 64], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    tree.major_compact(4_096, 0)?;
    assert!(
        tree.table_count() > 1,
        "the split needs several bottom tables"
    );

    for i in 0..n {
        tree.insert(key(i), vec![b'b'; 64], u64::from(n + i));
    }
    tree.flush_active_memtable(0)?;

    let m = tree.metrics();
    let (read, decoded, copied) = (m.bytes_read(), m.bytes_decoded(), m.bytes_copied());
    tree.major_compact(u64::MAX, 0)?;
    assert!(
        tree.table_count() > 1,
        "the compaction must have split for the bounded path to run",
    );
    assert_eq!(
        m.bytes_read(),
        read,
        "the sub-compactions' row-group reads were counted"
    );
    assert_eq!(
        m.bytes_decoded(),
        decoded,
        "the sub-compactions' page decoding was counted"
    );
    assert_eq!(
        m.bytes_copied(),
        copied,
        "the sub-compactions' page copies were counted"
    );
    Ok(())
}

#[test]
fn a_columnar_read_served_from_the_block_cache_counts_no_bytes() {
    // The columnar twin of the first test. A row group's directory and pages
    // are cached as blocks of their own, and a group served whole from them
    // asks the filesystem for nothing and runs no transform.
    let (_folder, tree) = columnar_segment(2_000, 64);
    let m = tree.metrics();

    for i in 0..2_000 {
        let _ = tree.get(key(i), SeqNo::MAX).expect("get");
    }
    let (read_cold, decoded_cold) = (m.bytes_read(), m.bytes_decoded());
    assert!(read_cold > 0, "a cold pass must report bytes read");
    assert!(decoded_cold > 0, "a cold pass must report bytes decoded");

    for i in 0..2_000 {
        let _ = tree.get(key(i), SeqNo::MAX).expect("get");
    }
    assert_eq!(
        m.bytes_read(),
        read_cold,
        "a cached row group asked the filesystem for nothing, so read must not move",
    );
    assert_eq!(
        m.bytes_decoded(),
        decoded_cold,
        "a cached row group is already decoded, so decoded must not move",
    );
}

#[test]
fn a_compaction_writing_a_delete_bitmap_counts_nothing_it_opens() -> lsm_tree::Result<()> {
    // Opening a columnar table whose rows carry a positional delete bitmap
    // walks its index a second time, to map each data block to its first row.
    // That walk is part of opening the table, like the locator's, so a
    // compaction that writes such a table must not move the read counters.
    let folder = get_tmp_folder();
    let AnyTree::Standard(tree) = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?
    else {
        panic!("expected a standard tree");
    };
    tree.update_runtime_config(|cfg| {
        cfg.columnar = true;
        cfg.zone_map = true;
        cfg.delete_strategy = lsm_tree::config::DeleteStrategyPolicy::all(
            lsm_tree::config::DeleteStrategy::MergeOnRead,
        );
    })?;
    for i in 0..200 {
        tree.insert(key(i), vec![b'v'; 64], u64::from(i));
    }
    tree.remove_range(
        UserKey::from(&key(0)[..]),
        UserKey::from(&key(50)[..]),
        1000,
    );
    tree.flush_active_memtable(0)?;

    let m = tree.metrics();
    let (read, decoded) = (m.bytes_read(), m.bytes_decoded());
    tree.major_compact(64 * 1024 * 1024, 5000)?;
    assert!(
        tree.current_version()
            .iter_tables()
            .any(|t| !t.delete_bitmap().is_empty()),
        "the compaction must write a delete bitmap for the walk to run",
    );
    assert_eq!(
        m.bytes_read(),
        read,
        "opening the output was counted as a read"
    );
    assert_eq!(
        m.bytes_decoded(),
        decoded,
        "opening the output was counted as a decode",
    );
    Ok(())
}

#[test]
fn a_compaction_filter_reading_a_blob_counts_nothing() -> lsm_tree::Result<()> {
    // Compaction is maintenance: its input reads and decoding stay outside the
    // read counters. A filter that resolves a separated value runs inside that
    // compaction, so its blob read is maintenance too, and counting it would
    // let a background compaction inflate what foreground reads report.
    use lsm_tree::KvSeparationOptions;
    use lsm_tree::compaction::filter::{CompactionFilter, Context, Factory, ItemAccessor, Verdict};
    use std::sync::Arc;

    struct ReadsValues;
    impl CompactionFilter for ReadsValues {
        fn filter_item(
            &mut self,
            item: ItemAccessor<'_>,
            _ctx: &Context,
        ) -> lsm_tree::Result<Verdict> {
            let _ = item.value()?;
            Ok(Verdict::Keep)
        }
    }
    struct ReadsValuesFactory;
    impl Factory for ReadsValuesFactory {
        fn name(&self) -> &str {
            "reads-values"
        }
        fn make_filter(&self, _ctx: &Context) -> Box<dyn CompactionFilter> {
            Box::new(ReadsValues)
        }
    }

    let folder = get_tmp_folder();
    let config = || {
        Config::new(
            folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(KvSeparationOptions::default()))
        .with_compaction_filter_factory(Some(Arc::new(ReadsValuesFactory)))
    };
    {
        let tree = config().open()?;
        for i in 0..8 {
            tree.insert(key(i), vec![b'b'; 64 * 1024], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Reopened, so no blob is cached and the filter's reads go to the files.
    let tree = config().open()?;
    let m = tree.metrics();
    let (read, blob, decoded) = (m.bytes_read(), m.blob_bytes_read(), m.bytes_decoded());
    tree.major_compact(u64::MAX, 0)?;
    assert_eq!(
        m.blob_bytes_read(),
        blob,
        "the filter's blob reads were counted"
    );
    assert_eq!(m.bytes_read(), read, "the compaction's reads were counted");
    assert_eq!(
        m.bytes_decoded(),
        decoded,
        "the compaction's decoding was counted"
    );
    Ok(())
}
