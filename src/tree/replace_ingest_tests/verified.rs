// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! `finish_verified`: the files of a replacing ingestion are read back before
//! its install. Damage is done at the hook that fires once the writers are
//! finished and before the check.

use super::*;
use crate::fs::{Fs, FsOpenOptions, MemFs};
use crate::path::PathBuf;
use crate::{Error, TreeFile};
use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Mutex;
use std::time::Duration;

const ROWS: u64 = 64;

/// Where a byte is damaged: inside the first data block of a table, and
/// inside the first record of a blob file.
const DAMAGED_BYTE: u64 = 100;

type Faulty = FaultFs<MemFs>;

fn key(x: u64) -> String {
    format!("k{x:04}")
}

/// A value of 1 KiB no codec shrinks.
fn payload(x: u64) -> Vec<u8> {
    let mut state = x + 1;
    (0..1_024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

/// A replacing ingestion holding [`ROWS`] rows, not finished yet.
fn prepared(tree: &AnyTree) -> crate::Result<crate::AnyIngestion<'_>> {
    let mut ingestion = tree.replacing_ingestion()?;
    for x in 0..ROWS {
        ingestion.write(key(x), payload(x))?;
    }
    Ok(ingestion)
}

/// The folder of `tree` that holds its tables, or its blob files.
fn folder_of(tree: &AnyTree, blobs: bool) -> PathBuf {
    if blobs {
        tree.tree_config().path.join(crate::file::BLOBS_FOLDER)
    } else {
        tree.tree_config().tables_folder_for_level(0).0
    }
}

/// The files in `folder` that hold bytes.
fn filled_files(fs: &dyn Fs, folder: &std::path::Path) -> crate::Result<BTreeSet<PathBuf>> {
    let mut files = BTreeSet::new();
    if fs.exists(folder)? {
        for entry in fs.read_dir(folder)? {
            if fs.metadata(&entry.path)?.len > 0 {
                files.insert(entry.path);
            }
        }
    }
    Ok(files)
}

/// Every filled table and blob file of `tree`.
fn all_files(fs: &dyn Fs, tree: &AnyTree) -> crate::Result<BTreeSet<PathBuf>> {
    let mut files = filled_files(fs, &folder_of(tree, false))?;
    files.extend(filled_files(fs, &folder_of(tree, true))?);
    Ok(files)
}

fn digest(fs: &dyn Fs, path: &std::path::Path) -> crate::Result<crate::Checksum> {
    let file = fs.open(path, &FsOpenOptions::new().read(true))?;
    crate::file::digest_from(&*file, 0, &mut [0; 4_096], |_| Ok(()))
}

fn flip_byte(fs: &dyn Fs, path: &std::path::Path) -> crate::Result<()> {
    let mut file = fs.open(path, &FsOpenOptions::new().read(true).write(true))?;
    let mut byte = [0];
    file.seek(SeekFrom::Start(DAMAGED_BYTE))?;
    file.read_exact(&mut byte)?;
    file.seek(SeekFrom::Start(DAMAGED_BYTE))?;
    file.write_all(&[byte[0] ^ 1])?;
    Ok(())
}

/// What [`damage_when_written`] damaged.
#[derive(Clone, Copy, Debug)]
struct Damage {
    file: TreeFile,
    written: crate::Checksum,
    damaged: crate::Checksum,
}

/// Flips a byte of the file the next ingestion prepares in the folder of
/// tables, or of blob files, on `fs`, once its writers are finished.
fn damage_when_written(
    tree: &AnyTree,
    fs: &Arc<dyn Fs>,
    blobs: bool,
) -> crate::Result<Arc<Mutex<Option<Damage>>>> {
    let folder = folder_of(tree, blobs);
    let earlier = filled_files(&**fs, &folder)?;
    let done = Arc::new(Mutex::new(None));
    let (fs, out) = (fs.clone(), done.clone());
    tree.tree_config().arm_before_output_install(move || {
        let files = filled_files(&*fs, &folder).expect("list the prepared files");
        let path = files.difference(&earlier).next().expect("a prepared file");
        let id = path
            .file_name()
            .and_then(|name| name.to_string_lossy().parse().ok())
            .expect("a file named by its id");
        let written = digest(&*fs, path).expect("digest");
        flip_byte(&*fs, path).expect("damage");
        *out.lock().expect("no panic") = Some(Damage {
            file: if blobs {
                TreeFile::BlobFile(id)
            } else {
                TreeFile::Table(id)
            },
            written,
            damaged: digest(&*fs, path).expect("digest"),
        });
    });
    Ok(done)
}

/// Fails unless `tree` holds the two rows [`open_with_old`] wrote and nothing
/// else.
fn assert_old(tree: &AnyTree, context: &str) -> crate::Result<()> {
    for key in ["a", "k0000"] {
        assert_eq!(
            value(tree, key)?.as_deref(),
            Some(b"old".as_slice()),
            "{key}, {context}"
        );
    }
    assert_eq!(tree.iter(SeqNo::MAX, None).count(), 2, "{context}");
    Ok(())
}

fn assert_new(tree: &AnyTree, context: &str) -> crate::Result<()> {
    for x in 0..ROWS {
        assert_eq!(value(tree, &key(x))?, Some(payload(x)), "{context}");
    }
    assert_eq!(
        tree.iter(SeqNo::MAX, None).count() as u64,
        ROWS,
        "{context}"
    );
    Ok(())
}

/// A tree on `fs` holding two flushed rows, one of them under a key the
/// ingestion writes too.
fn open_with_old(fs: &Arc<Faulty>, blob: bool) -> crate::Result<AnyTree> {
    let tree = config_on(fs.clone(), blob).open()?;
    tree.insert("a", "old", 1);
    tree.insert("k0000", "old", 2);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    Ok(tree)
}

/// A byte changed in a prepared table's data block, or in a prepared blob
/// file's record, fails the call with both digests and the file's name. The
/// earlier content reads at once and after a reopen, no version was installed,
/// the prepared files are gone, and the same ingestion then succeeds.
#[test]
fn verified_finish_over_a_damaged_file_keeps_the_earlier_content() -> crate::Result<()> {
    for (blob, in_blob_file) in [(false, false), (true, false), (true, true)] {
        let context = format!("blob tree: {blob}, blob file: {in_blob_file}");
        let fs = Arc::new(FaultFs::new(MemFs::new()));
        let shared: Arc<dyn Fs> = fs.clone();
        let tree = open_with_old(&fs, blob)?;
        let files = all_files(&*fs, &tree)?;
        let version = tree.current_version().id();

        let damage = damage_when_written(&tree, &shared, in_blob_file)?;
        let result = prepared(&tree)?.finish_verified();
        let damage = damage.lock().expect("no panic").expect("a damaged file");
        assert!(
            matches!(
                result,
                Err(Error::PreparedFileMismatch { file, got, expected })
                    if file == damage.file
                        && got == damage.damaged
                        && expected == damage.written
            ),
            "{context}: {result:?}, damaged: {damage:?}"
        );

        assert_old(&tree, &context)?;
        assert_eq!(tree.current_version().id(), version, "{context}");
        assert_eq!(all_files(&*fs, &tree)?, files, "{context}");
        assert!(marks_on(&*fs, &tree)?.is_empty(), "{context}");
        close(tree);

        let tree = config_on(fs.clone(), blob).open()?;
        assert_old(&tree, &context)?;
        prepared(&tree)?.finish_verified()?;
        assert_new(&tree, &context)?;
        close(tree);
        assert_new(&config_on(fs, blob).open()?, &context)?;
    }
    Ok(())
}

/// `finish` does not look for that damage: it installs the file, and the read
/// of the damaged row is what fails. Shows the damage above is one only the
/// check finds.
#[test]
fn plain_finish_over_a_damaged_file_installs_it() -> crate::Result<()> {
    for (blob, in_blob_file) in [(false, false), (true, false), (true, true)] {
        let context = format!("blob tree: {blob}, blob file: {in_blob_file}");
        let fs = Arc::new(FaultFs::new(MemFs::new()));
        let shared: Arc<dyn Fs> = fs.clone();
        let tree = open_with_old(&fs, blob)?;
        damage_when_written(&tree, &shared, in_blob_file)?;
        prepared(&tree)?.finish()?;
        assert!(value(&tree, "k0000").is_err(), "{context}");
    }
    Ok(())
}

/// A prepared file that does not open or read fails the call with an error of
/// its own naming the file, not as a mismatch; nothing is installed.
#[test]
fn verified_finish_over_an_unreadable_file_keeps_the_earlier_content() -> crate::Result<()> {
    for (blob, in_blob_file) in [(false, false), (true, false), (true, true)] {
        for op in [FaultOp::Open, FaultOp::ReadAt] {
            let context = format!("blob tree: {blob}, blob file: {in_blob_file}, {op:?}");
            let fs = Arc::new(FaultFs::new(MemFs::new()));
            let tree = open_with_old(&fs, blob)?;
            let files = all_files(&*fs, &tree)?;

            let injector = fs.clone();
            tree.tree_config().arm_before_output_install(move || {
                injector.injector().arm(
                    FaultRule::new(op, Fault::Error(crate::io::ErrorKind::PermissionDenied))
                        .on_path(if in_blob_file {
                            crate::file::BLOBS_FOLDER
                        } else {
                            crate::file::TABLES_FOLDER
                        }),
                );
            });
            let result = prepared(&tree)?.finish_verified();
            fs.injector().clear();
            assert!(
                matches!(
                    &result,
                    Err(Error::PreparedFileUnreadable { file, cause })
                        if matches!(file, TreeFile::BlobFile(_)) == in_blob_file
                            && matches!(
                                &**cause,
                                Error::Io(e)
                                    if e.kind() == crate::io::ErrorKind::PermissionDenied
                            )
                ),
                "{context}: {result:?}"
            );

            assert_old(&tree, &context)?;
            assert_eq!(all_files(&*fs, &tree)?, files, "{context}");
            prepared(&tree)?.finish_verified()?;
            assert_new(&tree, &context)?;
        }
    }
    Ok(())
}

/// A file cut short reads to its end without an error: its digest is what
/// tells, so it is a mismatch.
#[test]
fn verified_finish_over_a_truncated_file_reports_a_mismatch() -> crate::Result<()> {
    let fs = Arc::new(FaultFs::new(MemFs::new()));
    let tree = open_with_old(&fs, false)?;
    let folder = folder_of(&tree, false);
    let earlier = filled_files(&*fs, &folder)?;
    tree.tree_config().arm_before_output_install(move || {
        let files = filled_files(&*fs, &folder).expect("list");
        let path = files.difference(&earlier).next().expect("a prepared table");
        let len = Fs::metadata(&*fs, path).expect("metadata").len;
        Fs::open(&*fs, path, &FsOpenOptions::new().write(true))
            .and_then(|file| file.set_len(len - 1))
            .expect("truncate");
    });
    let result = prepared(&tree)?.finish_verified();
    assert!(
        matches!(result, Err(Error::PreparedFileMismatch { .. })),
        "{result:?}"
    );
    assert_old(&tree, "truncated")
}

/// An install that fails after the check passed is an install of unknown
/// outcome as with `finish`, not a failed check, and the prepared files stay.
#[test]
fn verified_finish_whose_install_syncs_badly_keeps_the_files() -> crate::Result<()> {
    for blob in [false, true] {
        let fs = Arc::new(FaultFs::new(MemFs::new()));
        let tree = open_with_old(&fs, blob)?;
        let files = all_files(&*fs, &tree)?;
        fs.injector().arm(
            FaultRule::new(FaultOp::SyncData, Fault::Error(crate::io::ErrorKind::Other))
                .on_path("edits-")
                .once(),
        );
        let result = prepared(&tree)?.finish_verified();
        assert!(
            matches!(result, Err(Error::InstallOutcomeUnknown(_))),
            "blob: {blob}: {result:?}"
        );
        let kept = all_files(&*fs, &tree)?;
        assert!(kept.is_superset(&files), "blob: {blob}");
        assert_eq!(
            kept.len(),
            files.len() + 1 + usize::from(blob),
            "blob: {blob}"
        );
    }
    Ok(())
}

/// The files of a level routed to another file system are read there: damage
/// there is found, and an intact ingestion installs.
#[test]
fn verified_finish_reads_a_routed_level_through_its_own_file_system() -> crate::Result<()> {
    for blob in [false, true] {
        let context = format!("blob: {blob}");
        let routed = Arc::new(FaultFs::new(MemFs::new()));
        let shared: Arc<dyn Fs> = routed.clone();
        let tree = config_on(Arc::new(MemFs::new()), blob)
            .level_routes(vec![crate::config::LevelRoute {
                levels: 0..1,
                path: PathBuf::from("/routed"),
                fs: routed.clone(),
            }])
            .open()?;
        tree.insert("a", "old", 1);
        tree.insert("k0000", "old", 2);
        tree.flush_active_memtable(0)?;
        let files = filled_files(&*routed, &folder_of(&tree, false))?;
        assert!(!files.is_empty(), "self-check: tables on the route");

        let damage = damage_when_written(&tree, &shared, false)?;
        let result = prepared(&tree)?.finish_verified();
        let damage = damage.lock().expect("no panic").expect("a damaged file");
        assert!(
            matches!(result, Err(Error::PreparedFileMismatch { file, .. }) if file == damage.file),
            "{context}: {result:?}"
        );
        assert_old(&tree, &context)?;
        assert_eq!(
            filled_files(&*routed, &folder_of(&tree, false))?,
            files,
            "{context}"
        );

        prepared(&tree)?.finish_verified()?;
        assert_new(&tree, &context)?;
    }
    Ok(())
}

/// Nothing written: the content is replaced with nothing, as by `finish`.
#[test]
fn verified_finish_of_an_empty_ingestion_leaves_the_tree_empty() -> crate::Result<()> {
    for blob in [false, true] {
        let fs = Arc::new(FaultFs::new(MemFs::new()));
        let tree = open_with_old(&fs, blob)?;
        tree.replacing_ingestion()?.finish_verified()?;
        assert_eq!(tree.iter(SeqNo::MAX, None).count(), 0, "blob: {blob}");
        assert_eq!(marks_on(&*fs, &tree)?.len(), 1, "blob: {blob}");
    }
    Ok(())
}

/// An ingestion that adds to the tree is refused, installs nothing and leaves
/// no file behind.
#[test]
fn verified_finish_of_an_adding_ingestion_is_refused() -> crate::Result<()> {
    for blob in [false, true] {
        let context = format!("blob: {blob}");
        let fs = Arc::new(FaultFs::new(MemFs::new()));
        let tree = open_with_old(&fs, blob)?;
        let files = all_files(&*fs, &tree)?;
        let mut ingestion = tree.ingestion()?;
        for x in 0..ROWS {
            ingestion.write(key(x), payload(x))?;
        }
        let result = ingestion.finish_verified();
        assert!(
            matches!(result, Err(Error::VerifiedFinishOfAddingIngestion)),
            "{context}: {result:?}"
        );
        assert_old(&tree, &context)?;
        assert_eq!(all_files(&*fs, &tree)?, files, "{context}");
    }
    Ok(())
}

/// What an ingestion asked of the file system from its first row on.
#[derive(Debug, PartialEq, Eq)]
struct Asked {
    opens: usize,
    reads: usize,
    changes: usize,
    syncs: usize,
}

/// The check adds one open and the reads of each prepared file, and no write
/// or sync: that is all `finish_verified` does beyond `finish`, which reads no
/// prepared file whole.
#[test]
fn verified_finish_adds_only_the_reads_of_the_prepared_files() -> crate::Result<()> {
    for blob in [false, true] {
        let asked = |verified: bool| -> crate::Result<Asked> {
            let fs = Arc::new(FaultFs::new(MemFs::new()));
            // No pool: its thread makes files at times of its own.
            let tree = config_on(fs.clone(), blob).table_file_pool(0).open()?;
            tree.insert("a", "old", 1);
            tree.flush_active_memtable(0)?;
            tree.persist_flushes()?;
            fs.injector().clear();
            let ingestion = prepared(&tree)?;
            if verified {
                ingestion.finish_verified()?;
            } else {
                ingestion.finish()?;
            }
            // Waits for the removal of the replaced files, made on a thread.
            close(tree);
            Ok(Asked {
                opens: fs.injector().open_count(),
                reads: fs.injector().read_count(),
                changes: fs.injector().change_count(),
                syncs: fs.injector().take_syncs().len(),
            })
        };
        let plain = asked(false)?;
        let files = 1 + usize::from(blob);
        assert_eq!(
            asked(true)?,
            Asked {
                opens: plain.opens + files,
                // Each file fits one chunk; a second read finds its end.
                reads: plain.reads + 2 * files,
                ..plain
            },
            "blob: {blob}"
        );
    }
    Ok(())
}

/// The lengths of the files the next ingestion prepares, taken once its
/// writers are finished.
fn lengths_when_written(tree: &AnyTree, fs: &Arc<Faulty>) -> crate::Result<Arc<Mutex<Vec<u64>>>> {
    let earlier = all_files(&**fs, tree)?;
    let folders = [folder_of(tree, false), folder_of(tree, true)];
    let lengths = Arc::new(Mutex::new(Vec::new()));
    let (fs, out) = (fs.clone(), lengths.clone());
    tree.tree_config().arm_before_output_install(move || {
        let mut lengths = out.lock().expect("no panic");
        for folder in &folders {
            for path in filled_files(&*fs, folder).expect("list the prepared files") {
                if !earlier.contains(&path) {
                    lengths.push(Fs::metadata(&*fs, &path).expect("metadata").len);
                }
            }
        }
    });
    Ok(lengths)
}

/// With a rate set, the check charges the tree's limiter the bytes of the
/// prepared tables and blob files, no more and no less. `finish` makes no
/// check and charges nothing, and neither do reads of the installed content,
/// nor a check made while no rate is set.
#[test]
fn verified_finish_under_a_rate_charges_the_bytes_of_the_prepared_files() -> crate::Result<()> {
    // Far above what the check reads, so that nothing here waits.
    const RATE: u64 = 1 << 30;
    for blob in [false, true] {
        for (verified, rate) in [(true, RATE), (false, RATE), (true, 0)] {
            let context = format!("blob: {blob}, verified: {verified}, rate: {rate}");
            let fs = Arc::new(FaultFs::new(MemFs::new()));
            let tree = open_with_old(&fs, blob)?;
            let limiter = tree.compaction_rate_limiter();
            limiter.set_rate(rate);
            let lengths = lengths_when_written(&tree, &fs)?;

            let ingestion = prepared(&tree)?;
            if verified {
                ingestion.finish_verified()?;
            } else {
                ingestion.finish()?;
            }
            let lengths = lengths.lock().expect("no panic").clone();
            assert_eq!(lengths.len(), 1 + usize::from(blob), "{context}");
            let expected = if verified && rate > 0 {
                lengths.iter().copied().map(u128::from).sum()
            } else {
                0
            };
            assert_eq!(limiter.charged(), expected, "{context}");

            assert_new(&tree, &context)?;
            assert_eq!(limiter.charged(), expected, "after reads, {context}");
        }
    }
    Ok(())
}

/// Under a rate the check reads, and so charges, at most a paced portion at a
/// time: one charge for a whole chunk would hold up the other users of a
/// shared limiter for as long as the chunk takes to repay.
#[test]
fn verified_finish_under_a_rate_reads_in_paced_portions() -> crate::Result<()> {
    for blob in [false, true] {
        let reads = |verified: bool| -> crate::Result<(usize, Vec<u64>)> {
            let fs = Arc::new(FaultFs::new(MemFs::new()));
            let tree = config_on(fs.clone(), blob)
                .table_file_pool(0)
                .compaction_rate_limit(1 << 30)
                .open()?;
            let lengths = lengths_when_written(&tree, &fs)?;
            fs.injector().clear();
            let ingestion = prepared(&tree)?;
            if verified {
                ingestion.finish_verified()?;
            } else {
                ingestion.finish()?;
            }
            close(tree);
            let lengths = lengths.lock().expect("no panic").clone();
            Ok((fs.injector().read_count(), lengths))
        };
        let (plain, _) = reads(false)?;
        let (verified, lengths) = reads(true)?;
        let portion = crate::table::util::PACE_PORTION as u64;
        assert!(
            lengths.iter().any(|len| *len > portion),
            "self-check: a file of several portions, {lengths:?}"
        );
        // One read more per file finds its end.
        let expected: u64 = lengths.iter().map(|len| len.div_ceil(portion) + 1).sum();
        assert_eq!((verified - plain) as u64, expected, "blob: {blob}");
    }
    Ok(())
}

/// The check reports how long its reads take, as every reader the limiter
/// paces does: fast ones lift the rate a latency backoff had lowered, rather
/// than the whole check running at the lowered one.
#[test]
fn verified_finish_reads_lift_a_lowered_backoff() -> crate::Result<()> {
    use crate::rate_limiter::LatencyBackoff;

    for blob in [false, true] {
        for verified in [false, true] {
            let fs = Arc::new(FaultFs::new(MemFs::new()));
            let tree = open_with_old(&fs, blob)?;
            let limiter = tree.compaction_rate_limiter();
            limiter.set_rate(1 << 30);
            limiter.set_latency_backoff(Some(
                LatencyBackoff::new(Duration::from_secs(10))
                    .with_hysteresis(0.0)
                    .with_period(Duration::ZERO),
            ));
            // Just above the ceiling: one fast read brings it below.
            limiter.record_read_latency(Duration::from_secs(11));
            let lowered = limiter.effective_rate();
            assert!(lowered < limiter.rate(), "self-check: the rate is lowered");

            let ingestion = prepared(&tree)?;
            if verified {
                ingestion.finish_verified()?;
            } else {
                ingestion.finish()?;
            }
            assert_eq!(
                limiter.effective_rate() > lowered,
                verified,
                "blob: {blob}, verified: {verified}"
            );
        }
    }
    Ok(())
}

/// Neither the flush lock nor the version history's write lock is held while
/// the files are read: a write and a flush made during the check of a table,
/// and of a blob file, complete, and a reader has the earlier content.
#[test]
fn verified_finish_lets_a_write_and_a_flush_through_during_the_check() -> crate::Result<()> {
    for (blob, folder) in [
        (false, crate::file::TABLES_FOLDER),
        (true, crate::file::TABLES_FOLDER),
        (true, crate::file::BLOBS_FOLDER),
    ] {
        let fs = Arc::new(FaultFs::new(MemFs::new()));
        let tree = open_with_old(&fs, blob)?;
        let entered = Arc::new(AtomicBool::new(false));
        let passed = Arc::new(AtomicBool::new(false));

        let (injector, target) = (fs.clone(), tree.clone());
        let (once, out) = (entered.clone(), passed.clone());
        tree.tree_config().arm_before_output_install(move || {
            injector.injector().hook_read_at(
                folder,
                0,
                Arc::new(move || {
                    // The first read is the check's; the flush reads too.
                    if once.swap(true, Ordering::SeqCst) {
                        return;
                    }
                    let (done, finished) = std::sync::mpsc::channel();
                    let tree = target.clone();
                    std::thread::spawn(move || {
                        let old = value(&tree, "k0000").expect("read");
                        tree.insert("during", "x", 50);
                        tree.flush_active_memtable(0).expect("flush");
                        // The receiver is gone once the wait below ran out.
                        done.send(old).ok();
                    });
                    let old = finished.recv_timeout(Duration::from_secs(20));
                    out.store(
                        old.is_ok_and(|old| old.as_deref() == Some(b"old")),
                        Ordering::SeqCst,
                    );
                }),
            );
        });
        prepared(&tree)?.finish_verified()?;
        fs.injector().clear();
        assert!(
            entered.load(Ordering::SeqCst),
            "self-check: a file was read, blob: {blob}, {folder}"
        );
        assert!(
            passed.load(Ordering::SeqCst),
            "a write and a flush waited for the check, blob: {blob}, {folder}"
        );
        assert_eq!(value(&tree, &key(1))?, Some(payload(1)), "blob: {blob}");
    }
    Ok(())
}
