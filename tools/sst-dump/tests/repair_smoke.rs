// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! End-to-end smoke test for `sst-dump repair`: build a real tree via
//! `lsm-tree`, delete its manifest, drive the `repair` subcommand against the DB
//! directory, and assert the manifest is rebuilt (exit 0) and the tree reopens
//! with all keys intact.

use lsm_tree::{AbstractTree, Config, MAX_SEQNO, SequenceNumberCounter};
use std::process::Command;

const SST_DUMP_BIN: &str = env!("CARGO_BIN_EXE_sst-dump");

/// Keep in sync with the copy in the `lsm-tree` crate's `tests/repair.rs` (a
/// separate crate, so the helper cannot be shared directly): both encode the
/// manifest file-naming convention (`v{N}` + `edits-{N}`).
fn nuke_manifest(dir: &std::path::Path) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_manifest = name
            .strip_prefix('v')
            .or_else(|| name.strip_prefix("edits-"))
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_manifest {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

#[test]
fn repair_rebuilds_manifest_and_db_reopens() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;

    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        for i in 0u64..200 {
            tree.insert(format!("key-{i:06}"), format!("value-{i}"), 1 + i);
        }
        tree.flush_active_memtable(0)?;
    }

    nuke_manifest(dir.path())?;

    let out = Command::new(SST_DUMP_BIN)
        .arg(dir.path())
        .arg("repair")
        .output()?;

    assert!(
        out.status.success(),
        "repair should exit 0, stderr: {}",
        String::from_utf8_lossy(&out.stderr),
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("manifest rebuilt"),
        "unexpected output: {stdout}",
    );
    // Every table survived, but without the manifest nothing says what else
    // the store held: the obligation is the whole history, stated so an
    // external-WAL operator never has to infer it.
    assert!(
        stdout.contains("wal replay:    REQUIRED — a loss could not be localized at all"),
        "a repair without the manifest must state the full replay obligation: {stdout}",
    );

    // The DB must reopen and serve every key after the rebuild.
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    for i in 0u64..200 {
        let got = tree.get(format!("key-{i:06}"), MAX_SEQNO)?;
        assert_eq!(got.as_deref(), Some(format!("value-{i}").as_bytes()));
    }

    Ok(())
}

/// A file the repair read and left out is no loss, but why it was left out can
/// matter: rows a compaction filter removed may be readable again. The report
/// is gone once the command returns. Guards against an operator who is told of
/// no such file.
#[test]
fn repair_prints_the_files_it_left_out() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        tree.insert("a", "1", 1);
        tree.flush_active_memtable(0)?;
    }
    nuke_manifest(dir.path())?;
    // An empty file above every table: no table was written into it.
    let left_out = dir.path().join("tables").join("1000");
    std::fs::write(&left_out, b"")?;

    let out = Command::new(SST_DUMP_BIN)
        .arg(dir.path())
        .arg("repair")
        .output()?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}");
    let line = stdout
        .lines()
        .find(|line| line.contains(&*left_out.to_string_lossy()))
        .ok_or_else(|| format!("the file left out is not named: {stdout}"))?;
    assert!(
        line.contains("left out") && line.contains("no table was written into"),
        "the reason is given beside the file: {line}"
    );
    Ok(())
}

/// A repair that lost nothing still leaves the tail to replay, and an earlier
/// replay cut short may have flushed a part of it: its merge operands must not
/// be applied twice, and the replay ends with the same merge. Guards against
/// an operator told only "tail only", who would repeat the tail blindly.
#[test]
fn repair_prints_how_to_replay_the_tail_when_nothing_was_lost()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        tree.insert("a", "1", 1);
        tree.flush_active_memtable(0)?;
    }

    let out = Command::new(SST_DUMP_BIN)
        .arg(dir.path())
        .arg("repair")
        .output()?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{stdout}");
    assert!(
        stdout.contains("wal replay:    tail only"),
        "self-check: nothing was lost: {stdout}"
    );
    for instruction in [
        "Tree::scan_since_seqno(W + 1)",
        // Without this, `put 1, +5` of one seqno comes back as 1: the replayed
        // put hides the operand that survived.
        "replay an operand all the same if a put or delete of its key and seqno",
        "run a major compaction, both at GC watermark 0 and without a compaction filter",
        "docs/external-wal.md, Replay after repair",
    ] {
        assert!(
            stdout.contains(instruction),
            "{instruction:?} is not printed: {stdout}"
        );
    }
    Ok(())
}

/// A repair that drops a table regresses persisted state below an external
/// WAL's trim watermark, so the tail replay that watermark implies is no
/// longer sufficient. The CLI is the operator's whole view of the repair:
/// if it reports success without naming that obligation, the replay stops at
/// the tail and superseded or deleted values stay visible.
#[test]
fn repair_prints_the_wal_replay_obligation_when_coverage_is_lost()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;

    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        for i in 0u64..50 {
            tree.insert(format!("key-{i:06}"), format!("value-{i}"), 1 + i);
        }
        tree.flush_active_memtable(0)?;
        for i in 50u64..100 {
            tree.insert(format!("key-{i:06}"), format!("value-{i}"), 1 + i);
        }
        tree.flush_active_memtable(0)?;
    }

    nuke_manifest(dir.path())?;

    // Truncate one table to nothing readable: its metadata never parses, so
    // repair cannot scope the loss by seqno at all.
    // The empty files the folder keeps for tables to come are no tables.
    let victim = std::fs::read_dir(dir.path().join("tables"))?
        .filter_map(Result::ok)
        .filter(|e| e.metadata().is_ok_and(|m| m.len() > 0))
        .map(|e| e.path())
        .min()
        .ok_or("the tree wrote at least one table")?;
    std::fs::write(&victim, b"not an sst")?;

    let out = Command::new(SST_DUMP_BIN)
        .arg(dir.path())
        .arg("repair")
        .output()?;
    assert!(
        out.status.success(),
        "repair should exit 0, stderr: {}",
        String::from_utf8_lossy(&out.stderr),
    );

    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("wal replay:    REQUIRED"),
        "the lost coverage must be reported as a replay obligation: {stdout}",
    );
    assert!(
        stdout.contains("unscopable") || stdout.contains("lost "),
        "the obligation must name the affected file: {stdout}",
    );
    // The destroyed table's metadata never parsed, so the loss has no key
    // range at all. Pointing at "the ranges below" would have the operator
    // reconcile an EMPTY list and call the repair done.
    assert!(
        stdout.contains("ENTIRE KEYSPACE"),
        "an unlocalizable loss must state the whole-keyspace obligation, not refer to \
         ranges that do not exist: {stdout}",
    );
    assert!(
        stdout.contains("merge operands are NOT blindly replayable"),
        "re-applying a surviving merge operand folds it twice: the exception must be \
         stated where the obligation is: {stdout}",
    );
    // Which survivors stand for older records depends on the floor, and after
    // this repair it is not known: an operator told of the known one alone
    // would replay records that a survivor has folded in. An operand is no such
    // survivor: taken for one, it would leave a lost older operand out.
    for rule in [
        "floor known and above 0: a value, point tombstone or range tombstone at or below it",
        "floor known to be 0: none stands",
        "floor not known: every value, point tombstone or range tombstone",
        "a surviving weak delete stands for none",
        "a surviving merge operand stands for no older one",
    ] {
        assert!(stdout.contains(rule), "{rule:?} is not printed: {stdout}");
    }

    Ok(())
}

/// A stray `blobs/` directory beside a STANDARD tree is not evidence of KV
/// separation. Inferring one from its mere presence commits a blob manifest
/// over standard SSTs, and that traps the store: the application's standard
/// open then fails, and a standard repair declines to touch the now-clean blob
/// manifest. An empty directory must leave the rebuild standard.
#[test]
fn an_empty_blobs_dir_does_not_make_a_standard_tree_a_blob_tree()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;

    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        for i in 0u64..50 {
            tree.insert(format!("key-{i:06}"), format!("value-{i}"), 1 + i);
        }
        tree.flush_active_memtable(0)?;
    }
    // What an operator, a partial copy, or a backup tool can leave behind.
    std::fs::create_dir_all(dir.path().join("blobs"))?;
    nuke_manifest(dir.path())?;

    let out = Command::new(SST_DUMP_BIN)
        .arg(dir.path())
        .arg("repair")
        .output()?;
    assert!(
        out.status.success(),
        "repair should exit 0, stderr: {}",
        String::from_utf8_lossy(&out.stderr),
    );

    // The proof is the reopen: a blob manifest would fail a standard open with
    // a tree-type mismatch, and no later repair could undo it.
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    for i in 0u64..50 {
        assert_eq!(
            tree.get(format!("key-{i:06}"), MAX_SEQNO)?.as_deref(),
            Some(format!("value-{i}").as_bytes()),
        );
    }
    Ok(())
}

/// An unreadable `blobs/` means the scan could not ANSWER, not that the tree is
/// standard. Publishing a tree type on that guess is unrecoverable, so the
/// command must stop and let the operator retry or state the type.
#[test]
#[cfg(unix)]
fn an_unreadable_blobs_dir_stops_the_repair_instead_of_guessing()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir()?;
    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        tree.insert("k", "v", 1);
        tree.flush_active_memtable(0)?;
    }
    let blobs = dir.path().join("blobs");
    std::fs::create_dir_all(&blobs)?;
    nuke_manifest(dir.path())?;
    std::fs::set_permissions(&blobs, std::fs::Permissions::from_mode(0o000))?;

    let out = Command::new(SST_DUMP_BIN)
        .arg(dir.path())
        .arg("repair")
        .output()?;
    // Restore before asserting so the tempdir can always be cleaned up.
    std::fs::set_permissions(&blobs, std::fs::Permissions::from_mode(0o755))?;

    assert!(
        !out.status.success(),
        "an inconclusive scan must not publish a tree type: {}",
        String::from_utf8_lossy(&out.stdout),
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--tree-type"),
        "the operator is told how to proceed: {}",
        String::from_utf8_lossy(&out.stderr),
    );
    Ok(())
}

/// The name is not the evidence: a file under `blobs/` whose name PARSES as a
/// blob id (an operator's backup called `0`, say) is still not a blob file.
/// Inferring from the name alone publishes a blob manifest over a standard
/// store, and every later standard open then fails with a type mismatch while
/// the committed manifest looks clean, so no repair will touch it.
#[test]
fn a_numeric_non_blob_file_does_not_make_a_standard_tree_a_blob_tree()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;

    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        for i in 0u64..50 {
            tree.insert(format!("key-{i:06}"), format!("value-{i}"), 1 + i);
        }
        tree.flush_active_memtable(0)?;
    }
    std::fs::create_dir_all(dir.path().join("blobs"))?;
    std::fs::write(dir.path().join("blobs").join("0"), b"operator backup")?;
    nuke_manifest(dir.path())?;

    let out = Command::new(SST_DUMP_BIN)
        .arg(dir.path())
        .arg("repair")
        .output()?;
    assert!(
        out.status.success(),
        "repair should exit 0, stderr: {}",
        String::from_utf8_lossy(&out.stderr),
    );

    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    for i in 0u64..50 {
        assert_eq!(
            tree.get(format!("key-{i:06}"), MAX_SEQNO)?.as_deref(),
            Some(format!("value-{i}").as_bytes()),
        );
    }
    Ok(())
}
