// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! An ingestion that ends without installing what it wrote leaves none of its
//! files on disk, finished or not, without waiting for the orphan sweep of the
//! next open. A consumer that retries one refused by a full volume gets back
//! the room of every attempt.

#![cfg(feature = "std")]

use lsm_tree::config::{BlockSizePolicy, KvSeparationOptions};
use lsm_tree::fs::{
    Fault, FaultFs, FaultInjector, FaultOp, FaultRule, Fs, FsDirEntry, FsFile, FsMetadata,
    FsOpenOptions, StdFs,
};
use lsm_tree::io::{self, ErrorKind};
use lsm_tree::{AbstractTree, AnyIngestion, AnyTree, Config, MAX_SEQNO, SequenceNumberCounter};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use test_log::test;

const KEYS: u64 = 2_000;

fn key(i: u64) -> String {
    format!("key_{i:08}")
}

/// Above the separation threshold of the blob trees here.
fn value(i: u64) -> Vec<u8> {
    let mut v = format!("value-{i}-").into_bytes();
    v.resize(220, b'v');
    v
}

/// Every file of the tree at `root`, as `folder/name`, but the empty ones its
/// pool keeps in the tables folder for tables to come.
fn on_disk(root: &Path) -> std::io::Result<BTreeSet<String>> {
    let mut all = BTreeSet::new();
    for folder in ["tables", "blobs"] {
        let entries = match std::fs::read_dir(root.join(folder)) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        for entry in entries {
            let entry = entry?;
            match entry.metadata() {
                Ok(meta) if meta.len() > 0 || folder == "blobs" => {}
                Ok(_) => continue,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
            all.insert(format!("{folder}/{}", entry.file_name().to_string_lossy()));
        }
    }
    Ok(all)
}

/// What an ingestion is run on and how it ends the tree's content.
#[derive(Clone, Copy, Debug)]
struct Case {
    blob: bool,
    replacing: bool,
}

const CASES: [Case; 4] = [
    Case {
        blob: false,
        replacing: false,
    },
    Case {
        blob: false,
        replacing: true,
    },
    Case {
        blob: true,
        replacing: false,
    },
    Case {
        blob: true,
        replacing: true,
    },
];

fn config(case: Case, path: &Path) -> Config {
    let config = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(BlockSizePolicy::all(512))
    // One ingestion spans several tables and several blob files.
    .table_target_size(16 * 1024);
    if case.blob {
        config.with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(64)
                .file_target_size(16 * 1024),
        ))
    } else {
        config
    }
}

struct Fixture {
    case: Case,
    tree: AnyTree,
    injector: Arc<FaultInjector>,
    dir: tempfile::TempDir,
    /// The files of the content the tree held before any ingestion.
    before: BTreeSet<String>,
}

impl Fixture {
    /// A tree holding one flushed key.
    fn new(case: Case) -> lsm_tree::Result<Self> {
        let dir = tempfile::tempdir()?;
        let fs = FaultFs::new(StdFs);
        let injector = fs.injector();
        let tree = config(case, dir.path()).with_fs(fs).open()?;
        tree.insert("earlier", value(0), 0);
        tree.flush_active_memtable(0)?;
        let before = on_disk(dir.path())?;
        assert!(!before.is_empty(), "self-check: the earlier content");
        Ok(Self {
            case,
            tree,
            injector,
            dir,
            before,
        })
    }

    fn ingestion(&self) -> lsm_tree::Result<AnyIngestion<'_>> {
        if self.case.replacing {
            self.tree.replacing_ingestion()
        } else {
            self.tree.ingestion()
        }
    }

    /// The files on disk that were not there before the ingestion.
    fn added(&self) -> std::io::Result<BTreeSet<String>> {
        Ok(on_disk(self.dir.path())?
            .difference(&self.before)
            .cloned()
            .collect())
    }

    fn assert_earlier_content(tree: &AnyTree, case: Case) -> lsm_tree::Result<()> {
        assert_eq!(
            tree.get("earlier", MAX_SEQNO)?.as_deref(),
            Some(value(0).as_slice()),
            "{case:?}: the earlier content reads"
        );
        assert!(
            tree.get(key(1), MAX_SEQNO)?.is_none(),
            "{case:?}: nothing of the ingestion reads"
        );
        Ok(())
    }

    /// Nothing the ingestion wrote is on disk, the tree reads as before, a
    /// retry succeeds and leaves only files the tree names, and all of it
    /// holds after a reopen.
    fn assert_left_nothing_and_retries(self) -> lsm_tree::Result<()> {
        let case = self.case;
        assert_eq!(self.added()?, BTreeSet::new(), "{case:?}: files left");
        let now = on_disk(self.dir.path())?;
        assert_eq!(now, self.before, "{case:?}: the earlier files stay");
        Self::assert_earlier_content(&self.tree, case)?;

        let Self { tree, dir, .. } = self;
        drop(tree);
        let tree = config(case, dir.path()).open()?;
        Self::assert_earlier_content(&tree, case)?;

        let mut retry = if case.replacing {
            tree.replacing_ingestion()?
        } else {
            tree.ingestion()?
        };
        write_all(&mut retry)?;
        retry.finish()?;
        drop(tree);
        let tree = config(case, dir.path()).open()?;
        for i in 0..KEYS {
            assert_eq!(
                tree.get(key(i), MAX_SEQNO)?.as_deref(),
                Some(value(i).as_slice()),
                "{case:?}: key {i} of the retry"
            );
        }
        assert_eq!(
            tree.get("earlier", MAX_SEQNO)?.is_none(),
            case.replacing,
            "{case:?}: the retry replaces or adds"
        );
        Ok(())
    }
}

fn write_all(ingestion: &mut AnyIngestion<'_>) -> lsm_tree::Result<()> {
    for i in 0..KEYS {
        ingestion.write(key(i), value(i))?;
    }
    Ok(())
}

/// Dropped with several files finished and more being written.
#[test]
fn an_ingestion_dropped_unfinished_leaves_none_of_its_files() -> lsm_tree::Result<()> {
    for case in CASES {
        let f = Fixture::new(case)?;
        for _ in 0..3 {
            let mut ingestion = f.ingestion()?;
            write_all(&mut ingestion)?;
            assert!(f.added()?.len() > 1, "{case:?}: self-check: several files");
            drop(ingestion);
        }
        f.assert_left_nothing_and_retries()?;
    }
    Ok(())
}

/// The volume fills under a write: once the ingestion is dropped its room is
/// back, that of the tables and of the blob files alike.
#[test]
fn an_ingestion_refused_by_a_full_volume_leaves_none_of_its_files() -> lsm_tree::Result<()> {
    for case in CASES {
        for folder in if case.blob {
            ["tables", "blobs"].as_slice()
        } else {
            &["tables"]
        } {
            let f = Fixture::new(case)?;
            let mut ingestion = f.ingestion()?;
            f.injector.arm(
                FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::StorageFull))
                    .on_path(*folder)
                    .skip(2),
            );
            // Which call meets the full volume depends on the buffers.
            let refused = match write_all(&mut ingestion) {
                Ok(()) => ingestion.finish(),
                Err(e) => {
                    drop(ingestion);
                    Err(e)
                }
            };
            f.injector.clear();
            assert!(
                matches!(&refused, Err(lsm_tree::Error::Io(e)) if e.kind() == ErrorKind::StorageFull),
                "{case:?}: self-check: refused under {folder}: {refused:?}"
            );
            f.assert_left_nothing_and_retries()?;
        }
    }
    Ok(())
}

/// Every file is written, and `finish` fails to load a table or to write the
/// version that names them: they are gone when it returns.
#[test]
fn an_ingestion_that_fails_to_finish_leaves_none_of_its_files() -> lsm_tree::Result<()> {
    let read = || FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Other)).on_path("tables");
    let install =
        || FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::Other)).on_path("edits-");
    for case in CASES {
        for rule in [read(), install()] {
            let f = Fixture::new(case)?;
            let mut ingestion = f.ingestion()?;
            write_all(&mut ingestion)?;
            f.injector.arm(rule);
            let finished = ingestion.finish();
            let left = f.added()?;
            f.injector.clear();
            assert!(
                matches!(&finished, Err(e) if !matches!(e, lsm_tree::Error::InstallOutcomeUnknown(_))),
                "{case:?}: self-check: a failure before the install: {finished:?}"
            );
            assert_eq!(left, BTreeSet::new(), "{case:?}: files left");
            f.assert_left_nothing_and_retries()?;
        }
    }
    Ok(())
}

/// An install that may have happened keeps the files it may name, which a
/// reopen after a power loss could find named, until a later install
/// supersedes it.
#[test]
fn an_ingestion_of_unknown_install_outcome_keeps_its_files_until_superseded() -> lsm_tree::Result<()>
{
    for case in CASES {
        let f = Fixture::new(case)?;
        let mut ingestion = f.ingestion()?;
        write_all(&mut ingestion)?;
        f.injector.arm(
            FaultRule::new(FaultOp::SyncData, Fault::Error(ErrorKind::Other))
                .on_path("edits-")
                .once(),
        );
        let finished = ingestion.finish();
        f.injector.clear();
        assert!(
            matches!(finished, Err(lsm_tree::Error::InstallOutcomeUnknown(_))),
            "{case:?}: self-check: {finished:?}"
        );
        let kept = f.added()?;
        assert!(
            kept.iter().any(|name| name.starts_with("tables/")),
            "{case:?}: the tables stay: {kept:?}"
        );
        assert_eq!(
            kept.iter().any(|name| name.starts_with("blobs/")),
            case.blob,
            "{case:?}: and the blob files with them: {kept:?}"
        );
        Fixture::assert_earlier_content(&f.tree, case)?;

        // Its install supersedes the failed one.
        f.tree.major_compact(u64::MAX, 0)?;
        let now = on_disk(f.dir.path())?;
        let left: Vec<_> = kept.intersection(&now).collect();
        assert!(left.is_empty(), "{case:?}: superseded, they go: {left:?}");

        let Fixture { tree, dir, .. } = f;
        drop(tree);
        Fixture::assert_earlier_content(&config(case, dir.path()).open()?, case)?;
    }
    Ok(())
}

/// A backend that, once armed, panics as it is asked to remove an edit log,
/// delegating the rest to [`StdFs`].
struct PanicsOnLogRemoval(Arc<AtomicBool>);

impl Fs for PanicsOnLogRemoval {
    fn open(&self, path: &Path, opts: &FsOpenOptions) -> io::Result<Box<dyn FsFile>> {
        StdFs.open(path, opts)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        StdFs.create_dir_all(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<FsDirEntry>> {
        StdFs.read_dir(path)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let log = path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("edits-"));
        assert!(
            !(log && self.0.load(Ordering::SeqCst)),
            "injected: the backend fails to remove {}",
            path.display()
        );
        StdFs.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        StdFs.remove_dir_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        StdFs.rename(from, to)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        StdFs.metadata(path)
    }

    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        StdFs.sync_directory(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        StdFs.exists(path)
    }
}

/// An install that panics once its manifest is on disk, here in the cleanup
/// of the edit log it replaced, has installed the files: they stay, and a
/// reopen reads the ingestion whole.
#[test]
fn an_ingestion_whose_install_panics_after_its_commit_keeps_its_files() -> lsm_tree::Result<()> {
    for case in CASES {
        let dir = tempfile::tempdir()?;
        let armed = Arc::new(AtomicBool::new(false));
        let tree = config(case, dir.path())
            .with_fs(PanicsOnLogRemoval(Arc::clone(&armed)))
            // Every install writes a snapshot and removes the log before it.
            .manifest_log_rotate_bytes(0)
            .open()?;
        let mut ingestion = if case.replacing {
            tree.replacing_ingestion()?
        } else {
            tree.ingestion()?
        };
        write_all(&mut ingestion)?;
        armed.store(true, Ordering::SeqCst);
        let finished =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| ingestion.finish()));
        armed.store(false, Ordering::SeqCst);
        assert!(
            finished.is_err(),
            "{case:?}: self-check: the install panics"
        );
        drop(tree);

        let tree = config(case, dir.path()).open()?;
        for i in 0..KEYS {
            assert_eq!(
                tree.get(key(i), MAX_SEQNO)?.as_deref(),
                Some(value(i).as_slice()),
                "{case:?}: key {i}"
            );
        }
    }
    Ok(())
}

/// An ingestion given nothing leaves nothing either, finished or dropped.
#[test]
fn an_ingestion_given_nothing_leaves_no_file() -> lsm_tree::Result<()> {
    for case in CASES {
        let f = Fixture::new(case)?;
        drop(f.ingestion()?);
        assert_eq!(f.added()?, BTreeSet::new(), "{case:?}: dropped");
        if !case.replacing {
            f.ingestion()?.finish()?;
            assert_eq!(f.added()?, BTreeSet::new(), "{case:?}: finished");
            Fixture::assert_earlier_content(&f.tree, case)?;
        }
    }
    Ok(())
}
