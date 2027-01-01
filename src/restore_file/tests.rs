// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What the integration tests cannot reach from outside: files whose consumed
//! prefix was reclaimed, and tables a heal left ahead of the manifest.

#![expect(
    clippy::expect_used,
    reason = "a fixture without the file it is about fails the test"
)]

use super::*;
use crate::config::{BlockSizePolicy, PinningPolicy};
use crate::fs::{CrashFs, Fault, FaultFs, FaultInjector, FaultOp, FaultRule, MemFs};
use crate::io::ErrorKind;
use crate::table::BlockHandle;
use crate::{AnyTree, KvSeparationOptions, SeqNo, SequenceNumberCounter};
use test_log::test;

const KEYS: u32 = 2_000;
const WHOLE: &str = "/whole";
const WATERMARK: SeqNo = 4 * KEYS as SeqNo;

/// The tree's folder as the config spells it, with a drive on Windows: the
/// tree's paths are compared to paths made from it.
fn root() -> PathBuf {
    std::path::absolute("/db").expect("a current directory")
}

fn key(i: u32) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

fn value(i: u32, generation: u8) -> Vec<u8> {
    let mut v = alloc::vec![generation; 200];
    for (byte, id) in v.iter_mut().zip(i.to_le_bytes()) {
        *byte = id;
    }
    v
}

/// The generation key `i` reads: with KV separation the odd keys are left to
/// the first one, whose blob files are half dead then.
fn latest(i: u32, blobs: bool) -> u8 {
    if blobs && i % 2 == 1 { 1 } else { 2 }
}

fn config_on(fs: &Arc<dyn Fs>, blobs: bool) -> Config {
    let config = Config::new(
        root(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(BlockSizePolicy::all(1_024))
    .use_cache(Arc::new(crate::Cache::with_capacity_bytes(0)))
    .with_shared_fs(Arc::clone(fs));
    if blobs {
        config.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(64)
                .age_cutoff(1.0)
                .staleness_threshold(0.1)
                .file_target_size(48 * 1_024),
        ))
    } else {
        config
    }
}

fn read(fs: &dyn Fs, path: &Path) -> crate::Result<Vec<u8>> {
    let mut file = fs.open(path, &FsOpenOptions::new().read(true))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn write(fs: &dyn Fs, path: &Path, bytes: &[u8]) -> crate::Result<()> {
    let options = FsOpenOptions::new().write(true).create(true).truncate(true);
    let mut file = fs.open(path, &options)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

/// Flips the byte at `offset` of the file at `path`.
fn damage(fs: &dyn Fs, path: &Path, offset: u64) -> crate::Result<()> {
    let mut bytes = read(fs, path)?;
    let at = usize::try_from(offset).expect("a small file");
    *bytes.get_mut(at).expect("an offset in the file") ^= 0xFF;
    write(fs, path, &bytes)
}

fn damage_blocks(fs: &dyn Fs, path: &Path, blocks: &[BlockHandle]) -> crate::Result<()> {
    for block in blocks {
        damage(fs, path, block.offset().0 + u64::from(block.size()) / 2)?;
    }
    Ok(())
}

/// The index of `table` and its mirror, which is read for a damaged one.
fn index_copies(table: &Table) -> Vec<BlockHandle> {
    let regions = &table.regions;
    core::iter::once(regions.tli)
        .chain(regions.tli_tail)
        .collect()
}

fn assert_latest(tree: &AnyTree, blobs: bool) -> crate::Result<()> {
    for i in 0..KEYS {
        assert_eq!(
            tree.get(key(i), SeqNo::MAX)?.as_deref(),
            Some(value(i, latest(i, blobs)).as_slice()),
            "key {i}",
        );
    }
    Ok(())
}

/// A tree reopened after a power loss amid a tight-space pass, which left one
/// of its files cut: its consumed prefix is punched out and the manifest
/// records the digest of the rest.
struct Cut {
    fs: Arc<dyn Fs>,
    /// Records what is written through `fs`.
    injector: Arc<FaultInjector>,
    tree: AnyTree,
    file: TreeFile,
    path: PathBuf,
    /// Where the recorded part starts.
    start: u64,
}

/// The first file of `tree` whose recorded digest starts past its beginning.
fn cut_file(tree: &AnyTree, blobs: bool) -> crate::Result<Option<(TreeFile, PathBuf, u64)>> {
    let version = tree.current_version();
    if blobs {
        return Ok(version
            .blob_files
            .iter()
            .find(|blob| blob.live_data_start() > 0)
            .map(|blob| {
                (
                    TreeFile::BlobFile(blob.id()),
                    blob.path().to_path_buf(),
                    blob.live_data_start(),
                )
            }));
    }
    for table in version.iter_tables() {
        if let Some(bound) = table.restrict_lower_bound() {
            let start = table.punch_offset_for(bound)?;
            if start > 0 {
                return Ok(Some((
                    TreeFile::Table(table.id()),
                    (*table.path).clone(),
                    start,
                )));
            }
        }
    }
    Ok(None)
}

/// Lets the next major compaction of `tree` run as a tight-space pass.
fn make_space_tight(tree: &AnyTree) -> crate::Result<()> {
    let used = tree.storage_stats()?.used_bytes;
    let limit = |c: &mut crate::runtime_config::RuntimeConfig| {
        c.storage_admission_check = true;
        c.storage_limit_bytes = Some(used + used / 4);
        c.tight_space_compaction = true;
    };
    match tree {
        AnyTree::Standard(tree) => tree.update_runtime_config(limit),
        AnyTree::Blob(tree) => tree.update_runtime_config(limit),
    }
}

/// A tight-space pass opens a file anew, with a descriptor of its own, before
/// it installs that view. A restore that replaces the file in between, or finds
/// it replaced from outside, must not report success: the view goes on reading
/// the damaged file.
#[test]
fn restore_file_while_a_pass_installs_a_view_of_it_reports_no_false_success() -> crate::Result<()> {
    for (blobs, replaced_outside) in [(false, false), (false, true), (true, false), (true, true)] {
        let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
        let tree = config_on(&fs, blobs).open()?;
        let mut seqno = 0;
        for generation in [1, 2] {
            for i in (0..KEYS).filter(|i| generation == 1 || latest(*i, blobs) == 2) {
                tree.insert(key(i), value(i, generation), seqno);
                seqno += 1;
            }
            tree.flush_active_memtable(0)?;
        }
        if blobs {
            tree.major_compact(64 * 1024 * 1024, WATERMARK)?;
        }
        make_space_tight(&tree)?;

        let version = tree.current_version();
        let files: Vec<(TreeFile, PathBuf)> = if blobs {
            version
                .blob_files
                .iter()
                .map(|blob| (TreeFile::BlobFile(blob.id()), blob.path().to_path_buf()))
                .collect()
        } else {
            version
                .iter_tables()
                .map(|table| (TreeFile::Table(table.id()), (*table.path).clone()))
                .collect()
        };
        drop(version);

        let (send, restores) = std::sync::mpsc::channel();
        let (hook_fs, hook_tree) = (Arc::clone(&fs), tree.clone());
        tree.tree_config().arm_before_output_install(move || {
            // The views are open and not installed yet.
            let mut started = Vec::new();
            for (at, (file, path)) in files.into_iter().enumerate() {
                let copy = PathBuf::from(format!("/copy{at}"));
                let bytes = read(&*hook_fs, &path).expect("a live file");
                write(&*hook_fs, &copy, &bytes).expect("a copy");
                let last = bytes.len() as u64 * 3 / 4;
                damage(&*hook_fs, &path, last).expect("a live file");
                if replaced_outside {
                    let intact = PathBuf::from(format!("/outside{at}"));
                    write(&*hook_fs, &intact, &bytes).expect("a second copy");
                    hook_fs.rename(&intact, &path).expect("a live file");
                }
                let tree = hook_tree.clone();
                started.push(std::thread::spawn(move || {
                    (file, tree.restore_file(file, &copy))
                }));
            }
            // One that does not wait for the install is done well before this.
            let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
            let mut waiting = true;
            while waiting && std::time::Instant::now() < until {
                std::thread::sleep(std::time::Duration::from_millis(5));
                waiting = !started.iter().all(std::thread::JoinHandle::is_finished);
            }
            send.send((started, waiting)).expect("the test waits");
        });
        // It may meet the damage of a file not put back.
        let _compacted = tree.major_compact(64 * 1024 * 1024, WATERMARK);

        let (started, waited) = restores.recv().expect("the pass installs a slice");
        for restore in started {
            let (file, outcome) = restore.join().expect("no panic");
            match outcome {
                Ok(_) => {
                    let version = tree.current_version();
                    let pinned_is_intact = match file {
                        TreeFile::Table(id) => version
                            .iter_tables()
                            .find(|table| table.id() == id)
                            .map(|table| {
                                view_is_intact(
                                    &table.file_accessor,
                                    table
                                        .restrict_lower_bound()
                                        .map_or(Ok(0), |bound| table.punch_offset_for(bound))?,
                                    table.checksum(),
                                )
                            }),
                        TreeFile::BlobFile(id) => version.blob_files.get(id).map(|blob| {
                            view_is_intact(
                                &blob.0.file_accessor,
                                blob.live_data_start(),
                                blob.0.checksum,
                            )
                        }),
                    };
                    assert!(
                        pinned_is_intact.transpose()?.unwrap_or(true),
                        "{file:?} is reported restored and read from the damaged file",
                    );
                }
                Err(Error::DescriptorPinned(at) | Error::FileNotInTree(at)) => {
                    assert_eq!(file, at);
                }
                Err(e) => return Err(e),
            }
        }
        assert!(
            waited,
            "no restore waits for the views (blobs: {blobs}, outside: {replaced_outside})",
        );
    }
    Ok(())
}

/// Every table, or every blob file, of `tree` by id, and where its last data
/// block or its last frame starts: a cut leaves that in the rest.
fn files_of(tree: &AnyTree, blobs: bool) -> crate::Result<Vec<(TreeFile, PathBuf, u64)>> {
    let version = tree.current_version();
    let mut files = Vec::new();
    if blobs {
        for blob in version.blob_files.iter() {
            let frames = &blob.0.frames;
            let last = frames.len().checked_sub(2).and_then(|at| frames.get(at));
            files.push((
                blob.id(),
                TreeFile::BlobFile(blob.id()),
                blob.path().to_path_buf(),
                *last.expect("a frame"),
            ));
        }
    } else {
        for table in version.iter_tables() {
            files.push((
                table.id(),
                TreeFile::Table(table.id()),
                (*table.path).clone(),
                table.punch_offset_for(&key(KEYS - 1))?,
            ));
        }
    }
    files.sort_by_key(|(id, ..)| *id);
    Ok(files
        .into_iter()
        .map(|(_, file, path, last)| (file, path, last))
        .collect())
}

/// A tree of two generations whose next major compaction is a tight-space pass.
fn tree_short_of_space(config: impl FnOnce() -> Config, blobs: bool) -> crate::Result<AnyTree> {
    let tree = config().open()?;
    let mut seqno = 0;
    for generation in [1, 2] {
        for i in (0..KEYS).filter(|i| generation == 1 || latest(*i, blobs) == 2) {
            tree.insert(key(i), value(i, generation), seqno);
            seqno += 1;
        }
        tree.flush_active_memtable(0)?;
    }
    if blobs {
        tree.major_compact(64 * 1024 * 1024, WATERMARK)?;
    }
    make_space_tight(&tree)?;
    Ok(tree)
}

/// A pass that cuts a file records the digest of the rest it keeps. Taken over
/// a damaged block, that digest would name the damage as the file's content,
/// and an intact copy would be turned away for good: the pass stops instead.
#[test]
fn tight_pass_over_a_file_damaged_past_the_cut_leaves_it_restorable() -> crate::Result<()> {
    for blobs in [false, true] {
        let mut refused = 0;
        let mut at = 0;
        loop {
            let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
            let tree = tree_short_of_space(|| config_on(&fs, blobs), blobs)?;
            let Some((file, path, last)) = files_of(&tree, blobs)?.into_iter().nth(at) else {
                break;
            };
            at += 1;
            write(&*fs, Path::new(WHOLE), &read(&*fs, &path)?)?;
            damage(&*fs, &path, last + 60)?;

            // A file the pass reads to its end is not cut: the merge itself
            // meets the damage.
            if let Err(Error::CutOverDamage {
                file: named,
                offset,
            }) = tree.major_compact(64 * 1024 * 1024, WATERMARK)
            {
                refused += 1;
                assert_eq!((file, last), (named, offset));
            }
            drop(tree);

            match config_on(&fs, blobs).restore_file(file, Path::new(WHOLE)) {
                Ok(replaced) => {
                    assert!(
                        replaced,
                        "the damage of {file:?} is recorded as its content"
                    );
                    assert_latest(&config_on(&fs, blobs).open()?, blobs)?;
                }
                // The pass was done with the file.
                Err(Error::FileNotInTree(named)) => assert_eq!(file, named),
                Err(e) => return Err(e),
            }
        }
        assert!(refused > 0, "no pass was refused (blobs: {blobs})");
    }
    Ok(())
}

/// Bytes of a table no block checksum covers are part of its content as well.
#[test]
fn tight_pass_over_a_table_damaged_outside_its_blocks_is_refused() -> crate::Result<()> {
    refused_outside_the_blocks(|fs| config_on(fs, false))
}

/// Nor does the parity cover them.
#[cfg(feature = "page_ecc")]
#[test]
fn tight_pass_over_an_ecc_table_damaged_outside_its_blocks_is_refused() -> crate::Result<()> {
    refused_outside_the_blocks(|fs| config_on(fs, false).page_ecc(true))
}

fn refused_outside_the_blocks(config: impl Fn(&Arc<dyn Fs>) -> Config) -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = tree_short_of_space(|| config(&fs), false)?;
    let (file, path, _) = files_of(&tree, false)?.pop().expect("a table");
    write(&*fs, Path::new(WHOLE), &read(&*fs, &path)?)?;
    let mut opened = fs.open(&path, &FsOpenOptions::new().read(true))?;
    let padding = crate::sfa::Reader::from_reader(&mut opened)?
        .toc()
        .section(b"meta_separator")
        .expect("between the two copies of the metadata")
        .pos();
    drop(opened);
    damage(&*fs, &path, padding + 10)?;

    let refused = tree.major_compact(64 * 1024 * 1024, WATERMARK);
    assert!(
        matches!(refused, Err(Error::CutOverDamage { file: named, .. }) if named == file),
        "{refused:?}",
    );
    drop(tree);
    assert!(config(&fs).restore_file(file, Path::new(WHOLE))?);
    assert_latest(&config(&fs).open()?, false)
}

/// Where the table of contents and the trailer after it start in the file at
/// `path`, and where its section `name` does, if it has one.
fn catalogue(fs: &dyn Fs, path: &Path, name: &[u8]) -> crate::Result<(u64, u64, Option<u64>)> {
    // Its magic, two flag bytes, and the checksum, the position and the length
    // of the table of contents.
    const TRAILER_LEN: u64 = 4 + 2 + 16 + 8 + 8;
    let mut file = fs.open(path, &FsOpenOptions::new().read(true))?;
    let reader = crate::sfa::Reader::from_reader(&mut file)?;
    let section = reader.toc().section(name).map(crate::sfa::TocEntry::pos);
    Ok((
        reader.toc_pos(),
        fs.metadata(path)?.len - TRAILER_LEN,
        section,
    ))
}

/// Damage a cut finds is named by its file and its place whatever it hit: a
/// block, a section, or the catalogue that tells where they lie, whose damage
/// lies in none of them.
#[test]
fn cut_over_a_damaged_catalogue_or_section_names_the_file_and_the_place() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = tree_short_of_space(|| config_on(&fs, true), true)?;
    let version = tree.current_version();

    let table = version.iter_tables().next().expect("a table");
    let bound = UserKey::from(key(KEYS / 2));
    let cut = table.punch_offset_for(&bound)?;
    let last = table.punch_offset_for(&key(KEYS - 1))?;
    assert!(cut < last, "self-check: the cut leaves blocks");
    let (toc, trailer, links) = catalogue(&*fs, &table.path, b"linked_blob_files")?;
    let links = links.expect("the table refers to blob files");
    let whole = read(&*fs, &table.path)?;
    for (at, named) in [
        (toc, cut),
        (trailer, cut),
        (links, links),
        // In the header of the block.
        (last + 5, last),
    ] {
        damage(&*fs, &table.path, at)?;
        let refused = table.cut_to(bound.clone(), None).map(|_| ());
        assert!(
            matches!(
                refused,
                Err(Error::CutOverDamage { file: TreeFile::Table(id), offset })
                    if id == table.id() && offset == named
            ),
            "table damaged at {at}, expected {named}: {refused:?}",
        );
        write(&*fs, &table.path, &whole)?;
    }
    table.cut_to(bound, None)?;

    let blob = version.blob_files.iter().next().expect("a blob file");
    let frames = &blob.0.frames;
    let cut = *frames.get(frames.len() / 2).expect("a frame");
    let (toc, trailer, meta) = catalogue(&*fs, blob.path(), b"meta")?;
    let whole = read(&*fs, blob.path())?;
    for at in [toc, trailer, meta.expect("the metadata") + 5] {
        damage(&*fs, blob.path(), at)?;
        let refused = blob.reopen_restricted(cut, false).map(|_| ());
        assert!(
            matches!(
                refused,
                Err(Error::CutOverDamage { file: TreeFile::BlobFile(id), offset })
                    if id == blob.id() && offset == cut
            ),
            "blob file damaged at {at}: {refused:?}",
        );
        write(&*fs, blob.path(), &whole)?;
    }
    blob.reopen_restricted(cut, false)?;
    Ok(())
}

/// A read the environment refuses says nothing about the bytes, whichever of
/// the reads it is: the check of the rest passes the failure on as it is.
#[test]
fn check_of_the_rest_takes_no_refused_read_for_damage() -> crate::Result<()> {
    let fault = FaultFs::new(MemFs::new());
    let injector = fault.injector();
    let fs: Arc<dyn Fs> = Arc::new(fault);
    let tree = tree_short_of_space(|| config_on(&fs, false), false)?;
    let version = tree.current_version();
    let table = version.iter_tables().next().expect("a table");
    let refuse = |op, skip| {
        injector.arm(
            FaultRule::new(op, Fault::Error(ErrorKind::PermissionDenied))
                .skip(skip)
                .once(),
        );
    };

    let mut refused = 0;
    loop {
        refuse(FaultOp::Read, refused);
        let checked = crate::verify::check_rest(table, 0);
        injector.clear();
        match checked {
            Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied => refused += 1,
            Ok(crate::verify::RestBlocks::Readable(_)) => break,
            Ok(crate::verify::RestBlocks::Damaged(at)) => {
                panic!("read {refused} is taken for damage at {at:?}")
            }
            Err(e) => return Err(e),
        }
    }
    assert!(refused > 2, "the catalogue and blocks, not {refused} reads");

    // The digest before it is read on past an interrupted read, and passes a
    // refused one on.
    let bound = UserKey::from(key(KEYS / 2));
    let intact = table.cut_to(bound.clone(), None)?.0.checksum();
    injector.arm(FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Interrupted)).once());
    assert_eq!(intact, table.cut_to(bound.clone(), None)?.0.checksum());
    injector.clear();
    refuse(FaultOp::Read, 0);
    let cut = table.cut_to(bound, None).map(|_| ());
    assert!(
        matches!(&cut, Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied),
        "{cut:?}",
    );
    Ok(())
}

/// Nor is a refused read taken for damage of a blob file to cut, also where its
/// consumed prefix is damaged, for which each frame of the rest is looked at.
#[test]
fn reopen_of_a_cut_blob_file_takes_no_refused_read_for_damage() -> crate::Result<()> {
    let fault = FaultFs::new(MemFs::new());
    let injector = fault.injector();
    let fs: Arc<dyn Fs> = Arc::new(fault);
    let tree = tree_short_of_space(|| config_on(&fs, true), true)?;
    let version = tree.current_version();
    let blob = version.blob_files.iter().next().expect("a blob file");
    let frames = &blob.0.frames;
    let first = *frames.first().expect("a frame");
    let cut = *frames.get(frames.len() / 2).expect("a frame");
    assert!(first < cut, "self-check: the cut leaves a prefix");
    let intact = blob.reopen_restricted(cut, false)?.0.checksum();

    for prefix_damaged in [false, true] {
        if prefix_damaged {
            damage(&*fs, blob.path(), first + 60)?;
        }
        let mut refused = 0;
        for op in [FaultOp::Read, FaultOp::ReadAt] {
            for skip in 0.. {
                injector.arm(
                    FaultRule::new(op, Fault::Error(ErrorKind::PermissionDenied))
                        .skip(skip)
                        .once(),
                );
                let reopened = blob
                    .reopen_restricted(cut, false)
                    .map(|(blob, _)| blob.checksum());
                injector.clear();
                match reopened {
                    Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied => refused += 1,
                    // Past the last read of this kind.
                    Ok(checksum) => {
                        assert_eq!(intact, checksum);
                        break;
                    }
                    Err(e) => panic!("{op:?} {skip} is taken for damage: {e:?}"),
                }
            }
        }
        assert!(
            refused > 1,
            "the digest and the end of the file, not {refused} reads"
        );
    }
    Ok(())
}

/// A block its parity recovers reads as written, so the pass goes on over it,
/// and stops over one the parity does not recover.
#[cfg(feature = "page_ecc")]
#[test]
fn tight_pass_is_refused_only_over_a_block_its_parity_does_not_recover() -> crate::Result<()> {
    for recoverable in [true, false] {
        let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
        let tree = tree_short_of_space(|| config_on(&fs, false).page_ecc(true), false)?;
        let version = tree.current_version();
        let table = version.iter_tables().next().expect("a table");
        let (id, path) = (table.id(), (*table.path).clone());
        let block = table.punch_offset_for(&key(KEYS - 100))?;
        drop(version);
        // The parity corrects one flipped bit of a word, not a flipped byte.
        let flipped = if recoverable { 0x01 } else { 0xFF };
        let mut bytes = read(&*fs, &path)?;
        let at = usize::try_from(block + 100).expect("a small file");
        *bytes.get_mut(at).expect("in the block") ^= flipped;
        write(&*fs, &path, &bytes)?;

        let outcome = tree.major_compact(64 * 1024 * 1024, WATERMARK);
        if recoverable {
            assert!(outcome.is_ok(), "{outcome:?}");
            assert_latest(&tree, false)?;
        } else {
            assert!(
                matches!(
                    outcome,
                    Err(Error::CutOverDamage { file: TreeFile::Table(named), offset })
                        if named == id && offset == block
                ),
                "{outcome:?}",
            );
        }
    }
    Ok(())
}

/// Flips the lowest bit of the byte at `offset`, which the parity corrects.
#[cfg(feature = "page_ecc")]
fn flip_bit(fs: &dyn Fs, path: &Path, offset: u64) -> crate::Result<()> {
    let mut bytes = read(fs, path)?;
    let at = usize::try_from(offset).expect("a small file");
    *bytes.get_mut(at).expect("an offset in the file") ^= 0x01;
    write(fs, path, &bytes)
}

/// The digest a cut records over a block its parity recovers, or over one
/// whose parity alone is damaged, is that of the intact bytes: with the
/// damaged ones, an intact copy would not be taken any more once the block
/// decays past recovery. The block lies in the rest the cut keeps, or in what
/// the pass has read and gives up.
#[cfg(feature = "page_ecc")]
#[test]
fn cut_over_a_recoverable_block_records_the_digest_of_the_intact_file() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = tree_short_of_space(|| config_on(&fs, false).page_ecc(true), false)?;
    let version = tree.current_version();
    let table = version.iter_tables().next().expect("a table");
    let bound = UserKey::from(key(KEYS / 2));
    let intact = table.cut_to(bound.clone(), None)?.0.checksum();
    let whole = read(&*fs, &table.path)?;

    for damaged in [100, KEYS - 100] {
        let block = table.punch_offset_for(&key(damaged))?;
        let mut next = block;
        for i in damaged..KEYS {
            next = table.punch_offset_for(&key(i))?;
            if next != block {
                break;
            }
        }
        assert!(next > block, "a block after the damaged one");
        // The parity trails the payload: its last byte is the block's.
        for (part, at) in [("payload", block + 100), ("parity", next - 1)] {
            flip_bit(&*fs, &table.path, at)?;
            assert_eq!(
                intact,
                table.cut_to(bound.clone(), None)?.0.checksum(),
                "{part} of the block of key {damaged}",
            );
            write(&*fs, &table.path, &whole)?;
        }
    }

    // A metadata block names its parity in its own header. This one is the
    // mirror, which an open does not read while the other is intact.
    let mirror = table.regions.metadata_mid.expect("a mirror");
    flip_bit(
        &*fs,
        &table.path,
        mirror.offset().0 + u64::from(mirror.size()) / 2,
    )?;
    assert_eq!(intact, table.cut_to(bound, None)?.0.checksum());
    Ok(())
}

/// So is the one of a cut that punches a lost block out, on either side of that
/// block and past the data: a heal of the recoverable bytes would leave the
/// file with another digest than recorded.
#[cfg(feature = "page_ecc")]
#[test]
fn cut_past_a_lost_block_records_the_recoverable_bytes_as_written() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = tree_short_of_space(|| config_on(&fs, false).page_ecc(true), false)?;
    let version = tree.current_version();
    let table = version.iter_tables().next().expect("a table");
    let bound = UserKey::from(key(KEYS / 2));
    let cut = table.punch_offset_for(&bound)?;
    let lost = table.punch_offset_for(&key(KEYS * 3 / 4))?;
    let after = table.punch_offset_for(&key(KEYS - 1))?;
    assert!(cut < lost && lost < after, "self-check: three blocks");
    let mirror = table.regions.metadata_mid.expect("a mirror");
    let whole = read(&*fs, &table.path)?;

    // In the payload, and in the header, which says where the next one starts.
    for at in [lost + 100, lost + 5] {
        write(&*fs, &table.path, &whole)?;
        damage(&*fs, &table.path, at)?;
        let damaged = read(&*fs, &table.path)?;
        let (view, excised) = table.cut_to(bound.clone(), Some(&|_| Ok(true)))?;
        assert_eq!(excised.first().map(|&(at, _)| at), Some(lost));
        assert_eq!(excised.len(), 1);
        for (part, at) in [
            ("block before", cut + 100),
            ("parity before", lost - 1),
            ("block after", after + 100),
            ("mirror", mirror.offset().0 + u64::from(mirror.size()) / 2),
        ] {
            flip_bit(&*fs, &table.path, at)?;
            assert_eq!(
                view.checksum(),
                table
                    .cut_to(bound.clone(), Some(&|_| Ok(true)))?
                    .0
                    .checksum(),
                "{part}",
            );
            write(&*fs, &table.path, &damaged)?;
        }
    }
    Ok(())
}

/// A row group is several blocks, its directory and its pages, each with a
/// parity of its own: beside a lost group those of the others are recorded as
/// written, whichever of them is damaged.
#[cfg(all(feature = "page_ecc", feature = "columnar"))]
#[test]
fn cut_past_a_lost_row_group_records_every_page_of_the_others_as_written() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let runtime = crate::runtime_config::RuntimeConfig {
        columnar: true,
        ..Default::default()
    };
    let tree = config_on(&fs, false)
        .page_ecc(true)
        .columnar_row_group_size_policy(BlockSizePolicy::all(8_192))
        .with_runtime_config(runtime)
        .open()?;
    for i in 0..KEYS {
        tree.insert(key(i), value(i, 1), SeqNo::from(i));
    }
    tree.flush_active_memtable(0)?;
    let version = tree.current_version();
    let table = version.iter_tables().next().expect("a table");
    let bound = UserKey::from(key(KEYS / 2));
    let cut = table.punch_offset_for(&bound)?;
    let groups: Vec<BlockHandle> = table
        .untraced_index_walk()
        .map(|keyed| keyed.map(|keyed| *keyed.as_ref()))
        .filter(|group| group.as_ref().map_or(true, |group| group.offset().0 >= cut))
        .collect::<crate::Result<_>>()?;
    let [_, lost, .., last] = groups.as_slice() else {
        panic!("self-check: {} groups past the cut", groups.len());
    };
    let pages = table.data_unit_blocks(last)?;
    assert!(pages.len() > 2, "self-check: a directory and pages");

    damage(&*fs, &table.path, lost.offset().0 + 5)?;
    let damaged = read(&*fs, &table.path)?;
    let (view, excised) = table.cut_to(bound.clone(), Some(&|_| Ok(true)))?;
    assert_eq!(excised, [(lost.offset().0, u64::from(lost.size()))]);
    for (page, role) in pages {
        // The first byte of its payload, and the last of its parity.
        let start = page.offset().0;
        let header = u64::try_from(crate::table::block::Header::header_len(role)).expect("small");
        for at in [start + header, start + u64::from(page.size()) - 1] {
            flip_bit(&*fs, &table.path, at)?;
            assert_eq!(
                view.checksum(),
                table
                    .cut_to(bound.clone(), Some(&|_| Ok(true)))?
                    .0
                    .checksum(),
                "{role:?} at {start}, byte {at}",
            );
            write(&*fs, &table.path, &damaged)?;
        }
    }
    Ok(())
}

/// Bytes other than the recorded ones are those of a heal only when its
/// attestation says so.
#[cfg(feature = "page_ecc")]
#[test]
fn cut_takes_other_content_only_from_an_attested_heal() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = tree_short_of_space(|| config_on(&fs, false).page_ecc(true), false)?;
    let version = tree.current_version();
    let table = version.iter_tables().next().expect("a table");
    let (start, bound) = (UserKey::from(key(KEYS / 4)), UserKey::from(key(KEYS / 2)));
    let healed = table.reopen_restricted(start.clone())?.checksum();
    let intact = table.cut_to(bound.clone(), None)?.0.checksum();

    // A view whose recorded digest was taken before the block was healed.
    let block = table.punch_offset_for(&key(KEYS - 100))?;
    flip_bit(&*fs, &table.path, block + 100)?;
    let view = table.reopen_restricted(start)?;
    flip_bit(&*fs, &table.path, block + 100)?;
    assert_ne!(healed, view.checksum());

    let refused = view.cut_to(bound.clone(), None).map(|_| ());
    assert!(
        matches!(
            refused,
            Err(Error::CutOverDamage { file: TreeFile::Table(id), .. }) if id == table.id()
        ),
        "{refused:?}",
    );
    crate::scrub::heal_attest::write(&*fs, &table.path, None, table.id(), view.checksum(), healed)?;
    assert_eq!(intact, view.cut_to(bound, None)?.0.checksum());
    Ok(())
}

/// Whether the descriptor a view keeps for good, if it keeps one, reads the
/// content its version records from `start` on.
fn view_is_intact(
    accessor: &crate::file_accessor::FileAccessor,
    start: u64,
    recorded: Checksum,
) -> crate::Result<bool> {
    accessor.pinned().map_or(Ok(true), |pinned| {
        let digest = digest_from(pinned, start, &mut alloc::vec![0; DIGEST_CHUNK], |_| Ok(()))?;
        Ok(digest == recorded)
    })
}

/// Cuts the pass at each of its syncs until one leaves such a file, whose
/// whole content from before the pass is then at [`WHOLE`].
fn tree_with_cut_file(blobs: bool) -> crate::Result<Cut> {
    for kept in 0..200 {
        let crash = CrashFs::new(MemFs::new());
        let fault = Arc::new(FaultFs::new(crash.clone()));
        let fs: Arc<dyn Fs> = fault.clone();
        let tree = config_on(&fs, blobs).open()?;
        let mut seqno = 0;
        for generation in [1, 2] {
            for i in (0..KEYS).filter(|i| generation == 1 || latest(*i, blobs) == 2) {
                tree.insert(key(i), value(i, generation), seqno);
                seqno += 1;
            }
            tree.flush_active_memtable(0)?;
        }
        if blobs {
            tree.major_compact(64 * 1024 * 1024, WATERMARK)?;
        }
        make_space_tight(&tree)?;

        let mut before = Vec::new();
        for folder in ["tables", "blobs"] {
            let folder = root().join(folder);
            if crash.exists(&folder)? {
                for entry in crash.read_dir(&folder)? {
                    let path = folder.join(&entry.file_name);
                    // The inputs of the compaction above go in the background.
                    match read(&crash, &path) {
                        Ok(bytes) => before.push((path, bytes)),
                        Err(Error::Io(e)) if e.kind() == ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }
            }
        }

        fault.injector().power_off_after_syncs(kept);
        let finished = tree.major_compact(64 * 1024 * 1024, WATERMARK).is_ok();
        drop(tree);
        crash.crash();

        let reopened = Arc::new(FaultFs::new(crash.clone()));
        let fs: Arc<dyn Fs> = reopened.clone();
        let tree = config_on(&fs, blobs).open()?;
        if let Some((file, path, start)) = cut_file(&tree, blobs)? {
            let (_, whole) = before
                .iter()
                .find(|(at, _)| *at == path)
                .expect("the pass cuts a file from before it");
            write(&crash, Path::new(WHOLE), whole)?;
            return Ok(Cut {
                fs,
                injector: reopened.injector(),
                tree,
                file,
                path,
                start,
            });
        }
        assert!(!finished, "no sync of the pass leaves a cut file");
    }
    panic!("the pass makes more syncs than expected");
}

/// A cut file is judged and put back by its recorded part: from the whole file
/// of a checkpoint made before the cut, with the prefix left as the live file
/// had it, so no reclaimed space is taken again.
#[test]
fn restore_cut_file_takes_the_whole_copy_and_keeps_the_prefix_reclaimed() -> crate::Result<()> {
    for blobs in [false, true] {
        let Cut {
            fs,
            tree,
            file,
            path,
            start,
            ..
        } = tree_with_cut_file(blobs)?;
        let cut = read(&*fs, &path)?;
        let whole = read(&*fs, Path::new(WHOLE))?;
        assert!(cut != whole, "self-check: the prefix is reclaimed");
        assert!(
            !tree.restore_file(file, Path::new(WHOLE))?,
            "the reclaimed prefix is no damage",
        );

        damage(&*fs, &path, start + 40)?;
        assert!(tree.restore_file(file, Path::new(WHOLE))?);
        assert!(cut == read(&*fs, &path)?, "blobs: {blobs}");
        assert_latest(&tree, blobs)?;

        // The closed form finds where the recorded part starts by itself.
        drop(tree);
        damage(&*fs, &path, start + 40)?;
        assert!(config_on(&fs, blobs).restore_file(file, Path::new(WHOLE))?);
        assert!(cut == read(&*fs, &path)?, "blobs: {blobs}");
        assert_latest(&config_on(&fs, blobs).open()?, blobs)?;
    }
    Ok(())
}

/// A block left in the reclaimed prefix, as the header of a blob file always
/// is, is carried over without the holes around it, which would take up space
/// again.
///
/// On a table: the blob file the fixture cuts has a prefix shorter than a page.
#[test]
fn restore_cut_file_writes_no_hole_beside_a_block_kept_in_the_prefix() -> crate::Result<()> {
    let cut = tree_with_cut_file(false)?;
    let mut bytes = read(&*cut.fs, &cut.path)?;
    let start = usize::try_from(cut.start).expect("a small file");
    let kept = 2 * PAGE;
    assert!(
        start > 4 * PAGE,
        "self-check: {start} leaves room for holes"
    );
    bytes
        .get_mut(kept..kept + 100)
        .expect("in the prefix")
        .fill(7);
    write(&*cut.fs, &cut.path, &bytes)?;
    damage(&*cut.fs, &cut.path, cut.start + 40)?;

    assert!(cut.tree.restore_file(cut.file, Path::new(WHOLE))?);
    assert!(bytes == read(&*cut.fs, &cut.path)?);
    let written: usize = cut.injector.writes_for(".healtmp-").iter().sum();
    // The page of the kept block, and the one the cut falls in.
    let most = bytes.len() - start + 2 * PAGE;
    assert!(written <= most, "{written} bytes written, {most} expected");
    Ok(())
}

/// A cut file that is gone, or whose own index no longer tells where the
/// recorded part starts, is listed and put back whole.
#[test]
fn restore_cut_file_that_keeps_the_tree_closed_lets_it_open() -> crate::Result<()> {
    for blobs in [false, true] {
        for missing in [false, true] {
            let Cut {
                fs,
                tree,
                file,
                path,
                ..
            } = tree_with_cut_file(blobs)?;
            drop(tree);
            if missing {
                fs.remove_file(&path)?;
            } else {
                let bytes = read(&*fs, &path)?;
                write(&*fs, &path, bytes.get(..bytes.len() / 2).expect("half"))?;
            }

            let listed = config_on(&fs, blobs).unreadable_files()?;
            let files: Vec<_> = listed.iter().map(|entry| entry.file).collect();
            assert_eq!(alloc::vec![file], files, "missing: {missing}");
            assert!(config_on(&fs, blobs).restore_file(file, Path::new(WHOLE))?);
            assert_latest(&config_on(&fs, blobs).open()?, blobs)?;
        }
    }
    Ok(())
}

/// Damage past the cut in the copy is refused as in any other file.
#[test]
fn restore_cut_file_refuses_a_copy_damaged_past_the_cut() -> crate::Result<()> {
    for blobs in [false, true] {
        let cut = tree_with_cut_file(blobs)?;
        damage(&*cut.fs, &cut.path, cut.start + 40)?;
        damage(&*cut.fs, Path::new(WHOLE), cut.start + 40)?;
        assert!(matches!(
            cut.tree.restore_file(cut.file, Path::new(WHOLE)),
            Err(Error::CopyMismatch { .. })
        ));
    }
    Ok(())
}

/// A copy that ends before the recorded part is other content, also where the
/// prefix has to come from it for want of a live file.
///
/// On a blob file: where the part starts is recorded, not read from the copy.
#[test]
fn restore_missing_cut_file_refuses_a_copy_that_ends_before_the_cut() -> crate::Result<()> {
    let Cut {
        fs,
        tree,
        file,
        path,
        start,
        ..
    } = tree_with_cut_file(true)?;
    drop(tree);
    fs.remove_file(&path)?;
    let whole = read(&*fs, Path::new(WHOLE))?;
    let half = usize::try_from(start / 2).expect("a small file");
    for len in [0, half] {
        let copy = Path::new("/short");
        write(&*fs, copy, whole.get(..len).expect("in the file"))?;
        let refused = config_on(&fs, true).restore_file(file, copy);
        assert!(
            matches!(refused, Err(Error::CopyMismatch { .. })),
            "{len} bytes: {refused:?}",
        );
        assert!(!fs.exists(&path)?);
    }
    Ok(())
}

/// An open reads the index of a cut table only to reclaim its prefix, and goes
/// on without that where the index is damaged: such a table is not listed.
#[test]
fn unreadable_files_leaves_out_a_cut_table_the_open_takes() -> crate::Result<()> {
    let Cut {
        fs,
        tree,
        file,
        path,
        ..
    } = tree_with_cut_file(false)?;
    let version = tree.current_version();
    let index = version
        .iter_tables()
        .find(|table| TreeFile::Table(table.id()) == file)
        .map(index_copies)
        .expect("the cut table");
    drop(version);
    drop(tree);
    damage_blocks(&*fs, &path, &index)?;

    let config = || {
        config_on(&fs, false)
            .use_cache(Arc::new(crate::Cache::with_capacity_bytes(16 << 20)))
            .index_block_pinning_policy(PinningPolicy::all(false))
    };
    drop(config().open()?);
    let listed = config().unreadable_files()?;
    assert!(listed.is_empty(), "{listed:?}");
    Ok(())
}

/// A filter or an index is read by an open only where it is pinned, so its
/// damage is listed there and nowhere else.
#[test]
fn unreadable_files_lists_a_damaged_filter_or_index_where_the_open_pins_it() -> crate::Result<()> {
    for pinned in [false, true] {
        for of_filter in [false, true] {
            let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
            let config = || {
                config_on(&fs, false)
                    .use_cache(Arc::new(crate::Cache::with_capacity_bytes(16 << 20)))
                    .filter_block_partitioning_policy(PinningPolicy::all(false))
                    .index_block_partitioning_policy(PinningPolicy::all(false))
                    .filter_block_pinning_policy(PinningPolicy::all(pinned))
                    .index_block_pinning_policy(PinningPolicy::all(pinned))
            };
            let tree = config().open()?;
            for i in 0..KEYS {
                tree.insert(key(i), value(i, 2), SeqNo::from(i));
            }
            tree.flush_active_memtable(0)?;
            let version = tree.current_version();
            let table = version.iter_tables().next().expect("a table");
            let (id, path) = (table.id(), (*table.path).clone());
            let blocks = if of_filter {
                alloc::vec![table.regions.filter.expect("a full filter")]
            } else {
                index_copies(table)
            };
            drop(version);
            drop(tree);
            damage_blocks(&*fs, &path, &blocks)?;

            let context = format!("pinned: {pinned}, filter: {of_filter}");
            assert_eq!(pinned, config().open().is_err(), "{context}");
            let listed: Vec<_> = config()
                .unreadable_files()?
                .iter()
                .map(|entry| entry.file)
                .collect();
            let expected: &[TreeFile] = if pinned { &[TreeFile::Table(id)] } else { &[] };
            assert_eq!(expected, listed, "{context}");
        }
    }
    Ok(())
}

/// An interrupted repair left its replacement, which the manifest already
/// names, beside the table it replaces: an open swaps it in, so the table is
/// not listed, and the call itself swaps nothing. A replacement that is damaged
/// as well keeps the tree closed, and the table is listed.
#[test]
fn unreadable_files_leaves_out_a_table_whose_committed_replacement_is_intact() -> crate::Result<()>
{
    for restricted in [false, true] {
        for live_missing in [false, true] {
            for intact in [true, false] {
                let (fs, file, path) = if restricted {
                    let cut = tree_with_cut_file(false)?;
                    drop(cut.tree);
                    (cut.fs, cut.file, cut.path)
                } else {
                    let (fs, id, path, _) = one_table()?;
                    (fs, TreeFile::Table(id), path)
                };
                let bytes = read(&*fs, &path)?;
                let half = bytes.get(..bytes.len() / 2).expect("half");
                let TreeFile::Table(id) = file else {
                    panic!("{file:?} is no table");
                };
                let replacement = path.with_file_name(format!("{id}.repair-tmp"));
                write(&*fs, &replacement, if intact { &bytes } else { half })?;
                if live_missing {
                    fs.remove_file(&path)?;
                } else {
                    write(&*fs, &path, half)?;
                }

                let context =
                    format!("restricted: {restricted}, missing: {live_missing}, intact: {intact}");
                let listed: Vec<_> = config_on(&fs, false)
                    .unreadable_files()?
                    .iter()
                    .map(|entry| entry.file)
                    .collect();
                let expected: &[TreeFile] = if intact { &[] } else { &[file] };
                assert_eq!(expected, listed, "{context}");
                assert!(fs.exists(&replacement)?, "{context}");
                assert_eq!(!live_missing, fs.exists(&path)?, "{context}");
                match config_on(&fs, false).open() {
                    Ok(tree) if intact => assert_latest(&tree, false)?,
                    Err(_) if !intact => {}
                    other => panic!("{context}: opened: {}", other.is_ok()),
                }
            }
        }
    }
    Ok(())
}

/// The replacement an open puts in the place of a missing table is told from a
/// file of the same id and other content by its digest, as two files found from
/// the start are: the open does not take the other one for the only one.
#[test]
fn open_takes_a_committed_replacement_over_a_twin_of_the_missing_table() -> crate::Result<()> {
    let (fs, id, path, _) = one_table()?;
    let bytes = read(&*fs, &path)?;
    write(
        &*fs,
        &path.with_file_name(format!("{id}.repair-tmp")),
        &bytes,
    )?;
    let twin = path.with_file_name(format!("0{id}"));
    write(&*fs, &twin, &bytes)?;
    damage(&*fs, &twin, 300)?;
    fs.remove_file(&path)?;

    let listed = config_on(&fs, false).unreadable_files()?;
    assert!(listed.is_empty(), "{listed:?}");
    assert_latest(&config_on(&fs, false).open()?, false)?;
    assert!(bytes == read(&*fs, &path)?);
    Ok(())
}

/// What lies beside the blob files under other names stands for none of them: a
/// missing one is listed though a salvage left its unfinished output there.
#[test]
fn unreadable_files_takes_no_other_file_for_a_missing_blob_file() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = tree_short_of_space(|| config_on(&fs, true), true)?;
    let (file, path, _) = files_of(&tree, true)?.pop().expect("a blob file");
    drop(tree);

    let bytes = read(&*fs, &path)?;
    let mut unfinished = path.clone().into_os_string();
    unfinished.push(crate::file::BLOB_SALVAGE_TMP_SUFFIX);
    write(&*fs, Path::new(&unfinished), &bytes)?;
    write(&*fs, &path.with_file_name("notes"), &bytes)?;
    assert!(config_on(&fs, true).unreadable_files()?.is_empty());

    fs.remove_file(&path)?;
    let listed: Vec<_> = config_on(&fs, true)
        .unreadable_files()?
        .into_iter()
        .map(|listed| (listed.file, listed.path))
        .collect();
    assert_eq!(listed, [(file, path)]);
    Ok(())
}

/// A folder that cannot be listed says nothing about the files in it: the call
/// fails, and none is reported missing.
#[test]
fn unreadable_files_fails_over_a_folder_that_does_not_list() -> crate::Result<()> {
    let (fs, ..) = one_table()?;
    let folder = root().join(BLOBS_FOLDER);
    if fs.exists(&folder)? {
        fs.remove_dir(&folder)?;
    }
    assert!(config_on(&fs, false).unreadable_files()?.is_empty());

    write(&*fs, &folder, b"a file in the folder's place")?;
    let listed = config_on(&fs, false).unreadable_files();
    assert!(
        matches!(&listed, Err(Error::Io(e)) if e.kind() != ErrorKind::NotFound),
        "{listed:?}",
    );
    Ok(())
}

/// A blob file that stores its dictionary needs none of the tree's to open.
#[cfg(zstd_any)]
#[test]
fn unreadable_files_asks_no_dictionary_for_a_blob_file_with_its_own() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = config_on(&fs, false)
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(1)
                .file_dictionary(4 * 1_024),
        ))
        .blob_compression(crate::CompressionType::Zstd(3))
        .open()?;
    for i in 0..KEYS {
        tree.insert(key(i), value(i, 2), SeqNo::from(i));
    }
    tree.flush_active_memtable(0)?;
    let own = tree
        .current_version()
        .blob_files
        .iter()
        .filter(|blob| blob.has_own_dictionary())
        .count();
    assert!(own > 0, "self-check: a blob file stores its dictionary");
    drop(tree);

    let listed = config_on(&fs, true).unreadable_files()?;
    assert!(listed.is_empty(), "{listed:?}");
    assert_latest(&config_on(&fs, true).open()?, false)
}

/// A blob file whose dictionary the tree no longer holds keeps it closed, and
/// is itself intact: the error names the dictionary, no copy of the file being
/// of use.
#[cfg(zstd_any)]
#[test]
fn unreadable_files_reports_a_missing_dictionary_of_an_intact_blob_file() -> crate::Result<()> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let dictionary = Arc::new(crate::ZstdDictionary::new(
        &b"a dictionary for blob values ".repeat(40),
    ));
    let written = config_on(&fs, false)
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(1)
                .dict(Arc::clone(&dictionary)),
        ))
        .blob_compression(crate::CompressionType::zstd_dict(3, dictionary.id())?);
    let tree = written.open()?;
    for i in 0..KEYS {
        tree.insert(key(i), value(i, 2), SeqNo::from(i));
    }
    tree.flush_active_memtable(0)?;
    assert!(
        tree.blob_file_count() > 0,
        "self-check: values lie in blob files"
    );
    drop(tree);
    assert!(config_on(&fs, true).unreadable_files()?.is_empty());

    let stored = crate::dicts::path_of(&root().join(crate::file::DICTS_FOLDER), dictionary.id());
    fs.remove_file(&stored)?;
    assert!(matches!(
        config_on(&fs, true).open(),
        Err(Error::ZstdDictMismatch { .. })
    ));
    let listed = config_on(&fs, true).unreadable_files();
    assert!(
        matches!(listed, Err(Error::ZstdDictMismatch { .. })),
        "{listed:?}"
    );
    Ok(())
}

/// A closed tree of one table, in memory, with the digest its manifest has.
fn one_table() -> crate::Result<(Arc<dyn Fs>, TableId, PathBuf, Checksum)> {
    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let tree = config_on(&fs, false).open()?;
    for i in 0..KEYS {
        tree.insert(key(i), value(i, 2), SeqNo::from(i));
    }
    tree.flush_active_memtable(0)?;
    let version = tree.current_version();
    let table = version.iter_tables().next().expect("a table");
    let found = (table.id(), (*table.path).clone(), table.checksum());
    drop(version);
    drop(tree);
    let (id, path, checksum) = found;
    Ok((fs, id, path, checksum))
}

/// A heal left the table ahead of the manifest and attests its new digest: the
/// healed content is the one taken, and a copy from before the heal, which the
/// stale digest would let through, is refused.
#[test]
fn restore_healed_table_goes_by_its_attestation() -> crate::Result<()> {
    let (fs, id, path, recorded) = one_table()?;
    let original = read(&*fs, &path)?;
    let (before, after) = (Path::new("/before"), Path::new("/after"));
    write(&*fs, before, &original)?;
    write(&*fs, after, &original)?;
    damage(&*fs, after, 300)?;
    let healed = Checksum::from_raw(crate::file::checksum_from_with_overrides(
        &*fs,
        after,
        0,
        &[],
    )?);
    crate::scrub::heal_attest::write(&*fs, &path, None, id, recorded, healed)?;
    damage(&*fs, &path, 900)?;

    let file = TreeFile::Table(id);
    match config_on(&fs, false).restore_file(file, before) {
        Err(Error::CopyMismatch { got, expected, .. }) => {
            assert_eq!((recorded, healed), (got, expected));
        }
        other => panic!("expected CopyMismatch, got {other:?}"),
    }
    assert!(config_on(&fs, false).restore_file(file, after)?);
    assert!(read(&*fs, after)? == read(&*fs, &path)?);
    assert!(!config_on(&fs, false).restore_file(file, before)?);
    Ok(())
}

/// The open form goes by the attestation as well.
#[test]
fn restore_healed_table_of_an_open_tree_goes_by_its_attestation() -> crate::Result<()> {
    let (fs, id, path, recorded) = one_table()?;
    let before = Path::new("/before");
    write(&*fs, before, &read(&*fs, &path)?)?;
    let tree = config_on(&fs, false).open()?;
    let healed = Checksum::from_raw(1);
    crate::scrub::heal_attest::write(&*fs, &path, None, id, recorded, healed)?;
    assert!(matches!(
        tree.restore_file(TreeFile::Table(id), before),
        Err(Error::CopyMismatch { expected, .. }) if expected == healed
    ));
    Ok(())
}

/// An attestation of some other digest says nothing about the recorded one.
#[test]
fn restore_table_ignores_an_attestation_of_another_digest() -> crate::Result<()> {
    let (fs, id, path, recorded) = one_table()?;
    let copy = Path::new("/copy");
    write(&*fs, copy, &read(&*fs, &path)?)?;
    let other = Checksum::from_raw(recorded.into_u128() ^ 1);
    crate::scrub::heal_attest::write(&*fs, &path, None, id, other, Checksum::from_raw(7))?;
    damage(&*fs, &path, 900)?;
    assert!(config_on(&fs, false).restore_file(TreeFile::Table(id), copy)?);
    Ok(())
}

/// An attestation that does not read may be a valid one: neither digest is
/// known to be current, so nothing is replaced.
#[test]
fn restore_table_with_an_unreadable_attestation_changes_nothing() -> crate::Result<()> {
    let (fs, id, path, _) = one_table()?;
    let copy = Path::new("/copy");
    write(&*fs, copy, &read(&*fs, &path)?)?;
    let marker = crate::scrub::heal_attest::attest_path(&path);
    write(&*fs, &marker, b"torn")?;
    damage(&*fs, &path, 900)?;
    let damaged = read(&*fs, &path)?;
    assert!(matches!(
        config_on(&fs, false).restore_file(TreeFile::Table(id), copy),
        Err(Error::Io(e)) if e.kind() == ErrorKind::InvalidData
    ));
    assert!(damaged == read(&*fs, &path)?);
    Ok(())
}
