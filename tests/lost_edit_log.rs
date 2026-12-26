// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! What an open makes of a manifest snapshot whose edit log is not there: an
//! install a power loss cut short leaves one, and so does the loss of the
//! file, which takes every edit since the snapshot with it.

use lsm_tree::fs::{Fs, FsOpenOptions, MemFs};
use lsm_tree::{AbstractTree, AnyTree, Config, Error, RepairPolicy, SequenceNumberCounter};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const DB: &str = "/db/tree";

/// The tree's folder as the tree spells it (on Windows, with a drive).
fn db() -> lsm_tree::Result<PathBuf> {
    Ok(std::path::absolute(DB)?)
}

fn config(fs: &MemFs) -> Config {
    Config::new(
        DB,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(fs.clone()))
    .table_file_pool(0)
}

/// The names in `folder` that begin with `prefix`.
fn named(fs: &MemFs, folder: &Path, prefix: &str) -> lsm_tree::Result<Vec<PathBuf>> {
    Ok(fs
        .read_dir(folder)?
        .into_iter()
        .filter(|entry| !entry.is_dir && entry.file_name.starts_with(prefix))
        .map(|entry| entry.path)
        .collect())
}

fn read(fs: &MemFs, path: &Path) -> lsm_tree::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    fs.open(path, &FsOpenOptions::new().read(true))?
        .read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn write(fs: &MemFs, path: &Path, bytes: &[u8]) -> lsm_tree::Result<()> {
    fs.open(path, &FsOpenOptions::new().write(true).create(true))?
        .write_all(bytes)?;
    Ok(())
}

/// A store of two flushed keys whose only record in the manifest is the edit
/// log, which is then deleted.
fn store_without_its_log() -> lsm_tree::Result<MemFs> {
    let fs = MemFs::new();
    {
        let tree = config(&fs).open()?;
        for (seqno, key) in ["a", "b"].into_iter().enumerate() {
            tree.insert(key, "value", seqno as u64);
            tree.flush_active_memtable(0)?;
        }
        tree.major_compact(u64::MAX, 0)?;
    }
    let logs = named(&fs, &db()?, "edits-")?;
    assert_eq!(logs.len(), 1, "self-check: one generation");
    fs.remove_file(&logs[0])?;
    Ok(fs)
}

/// Read as empty, the log would take every table since the snapshot with it:
/// the open would serve the snapshot's older state and remove those tables as
/// ones no manifest names. It is damage, refused before anything is removed.
#[test]
fn an_open_refuses_a_snapshot_whose_edit_log_is_gone() -> lsm_tree::Result<()> {
    let fs = store_without_its_log()?;
    let tables = named(&fs, &db()?.join("tables"), "")?;
    assert!(!tables.is_empty(), "self-check: a table is left");

    match config(&fs).open() {
        Err(Error::TornManifestEditLog { kind: "missing" }) => {}
        Err(e) => panic!("not the lost log: {e:?}"),
        Ok(tree) => panic!("opened with {} tables", tree.table_count()),
    }
    assert_eq!(
        named(&fs, &db()?.join("tables"), "")?,
        tables,
        "the refused open removed nothing"
    );
    Ok(())
}

/// The refusal is one a repair answers, from the tables, and the report says
/// that the manifest was lost.
#[test]
fn a_repair_rebuilds_a_store_whose_edit_log_is_gone() -> lsm_tree::Result<()> {
    let fs = store_without_its_log()?;
    let (tree, report) = config(&fs).open_or_repair(RepairPolicy::default())?;
    let Some(report) = report else {
        panic!("the open repaired nothing");
    };
    assert_eq!(
        report.unknowable_losses,
        [db()?.join("manifest")],
        "{report:?}"
    );
    for key in ["a", "b"] {
        assert_eq!(
            tree.get(key, u64::MAX)?.as_deref(),
            Some(b"value".as_slice()),
            "{key}"
        );
    }
    Ok(())
}

/// A power loss before the folder sync of an install may keep the snapshot's
/// new name and lose its log's. Nothing was appended to that log, and the
/// generation before it is still there, since it goes only after the sync: the
/// log is taken as the empty one it was.
#[test]
fn an_open_takes_the_log_of_an_unfinished_install_as_empty() -> lsm_tree::Result<()> {
    let fs = MemFs::new();
    {
        let tree = config(&fs).open()?;
        tree.insert("a", "value", 0);
        tree.flush_active_memtable(0)?;
        tree.persist_flushes()?;
    }
    let before: Vec<(PathBuf, Vec<u8>)> = named(&fs, &db()?, "v")?
        .into_iter()
        .chain(named(&fs, &db()?, "edits-")?)
        .map(|path| {
            let bytes = read(&fs, &path)?;
            Ok((path, bytes))
        })
        .collect::<lsm_tree::Result<_>>()?;
    // An open installs what it recovered as a new generation.
    let AnyTree::Standard(tree) = config(&fs).open()? else {
        panic!("a standard tree");
    };
    drop(tree);
    let logs = named(&fs, &db()?, "edits-")?;
    assert_eq!(logs.len(), 1, "self-check: one generation");
    assert!(
        before.iter().all(|(path, _)| *path != logs[0]),
        "self-check: a new generation"
    );
    fs.remove_file(&logs[0])?;
    for (path, bytes) in &before {
        write(&fs, path, bytes)?;
    }

    let tree = config(&fs).open()?;
    assert_eq!(
        tree.get("a", u64::MAX)?.as_deref(),
        Some(b"value".as_slice())
    );
    Ok(())
}

/// The same power loss over the first install, which has no generation before
/// it: the tree holds nothing yet, and opens empty.
#[test]
fn an_open_takes_the_missing_log_of_an_unfinished_creation_as_empty() -> lsm_tree::Result<()> {
    let fs = MemFs::new();
    drop(config(&fs).open()?);
    let logs = named(&fs, &db()?, "edits-")?;
    assert_eq!(
        logs,
        [db()?.join("edits-0")],
        "self-check: the first generation"
    );
    fs.remove_file(&logs[0])?;

    assert_eq!(config(&fs).open()?.table_count(), 0);
    Ok(())
}
