use super::{
    commit_repair_tmp, compute_table_checksum, compute_table_checksum_with_overrides,
    discard_unreferenced, highest_existing_version_id, repair_tmp_path, toc_may_hide_deletions,
    verify_keep_decision,
};
use crate::Table;
use crate::fs::StdFs;
use test_log::test;

/// Removes every manifest snapshot and edit log in `root`: the manifest loss
/// a repair is run for.
fn remove_manifest(fs: &dyn crate::fs::Fs, root: &std::path::Path) -> crate::Result<()> {
    use crate::version::recovery::{log_id_of, snapshot_id_of};
    for entry in fs.read_dir(root)? {
        if snapshot_id_of(&entry.file_name)
            .or_else(|| log_id_of(&entry.file_name))
            .is_some()
        {
            fs.remove_file(&entry.path)?;
        }
    }
    Ok(())
}

/// A repair that reads no committed manifest owes a replay of the whole
/// history, and names the lost manifest: nothing then records that a table
/// which is gone ever existed. Guards against such a repair answering
/// `TailOnly` over a lost table.
#[test]
fn a_repair_without_a_manifest_owes_the_full_history() -> crate::Result<()> {
    use crate::{AbstractTree, AnyTree, Config, SequenceNumberCounter, WalReplayScope};

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .table_file_pool(0)
    };
    let lost = {
        let AnyTree::Standard(tree) = config().open()? else {
            panic!("a standard tree");
        };
        tree.insert("a", "1", 0);
        tree.flush_active_memtable(0)?;
        let Some(lost) = tree.current_version().iter_tables().map(Table::id).max() else {
            panic!("the first flush's table");
        };
        tree.insert("b", "1", 1);
        tree.flush_active_memtable(0)?;
        lost
    };
    std::fs::remove_file(dir.path().join("tables").join(lost.to_string()))?;
    remove_manifest(&StdFs, dir.path())?;

    let report = config().repair()?;
    assert!(
        report
            .unknowable_losses
            .contains(&dir.path().join(super::LOST_MANIFEST_ENTRY)),
        "the lost manifest is named: {report:?}"
    );
    assert_eq!(report.wal_replay_scope(), WalReplayScope::FullHistory);
    Ok(())
}

/// A compaction cuts a range tombstone just past its last output's last key,
/// or at the next output's first key, and leaves the output's key range at its
/// keys. A repair keeps such tables: they are whole, and dropping one loses
/// its rows and brings back what the tombstone deleted.
#[test]
fn repair_keeps_compacted_tables_whose_range_tombstone_ends_past_their_keys() -> crate::Result<()> {
    use crate::{AbstractTree, AnyTree, Config, MAX_SEQNO, SequenceNumberCounter};

    // Each a block of its own, so that outputs can close between them.
    let [old, new] = ["o", "n"].map(|byte| byte.repeat(8_192));
    for (target_size, one_output) in [(u64::MAX, true), (8_192, false)] {
        let dir = tempfile::tempdir()?;
        let config = || {
            Config::new(
                dir.path(),
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .data_block_compression_policy(crate::config::CompressionPolicy::all(
                crate::CompressionType::None,
            ))
        };
        {
            let tree = config().open()?;
            for (key, seqno) in [("a", 0), ("c", 1), ("e", 2), ("g", 3)] {
                tree.insert(key, old.as_str(), seqno);
            }
            tree.flush_active_memtable(0)?;
            tree.remove_range("b", "z", 4);
            tree.insert("c", new.as_str(), 5);
            tree.flush_active_memtable(0)?;
            tree.major_compact(target_size, 0)?;
            assert_eq!(tree.table_count() == 1, one_output);
            let AnyTree::Standard(tree) = tree else {
                panic!("a standard tree");
            };
            assert!(
                tree.current_version().iter_tables().any(|table| {
                    let max = table.metadata.key_range.max();
                    table.range_tombstones().iter().any(|rt| rt.end > *max)
                }),
                "a tombstone ends past the keys of its table"
            );
        }
        remove_manifest(&StdFs, dir.path())?;

        let report = config().repair()?;
        assert_eq!(report.unreadable_files, [], "target {target_size}");

        let tree = config().open()?;
        for (key, value) in [
            ("a", Some(&old)),
            ("c", Some(&new)),
            ("e", None),
            ("g", None),
        ] {
            assert!(
                tree.get(key, MAX_SEQNO)?.as_deref() == value.map(String::as_bytes),
                "{key}, target {target_size}"
            );
        }
    }
    Ok(())
}

/// A file one write was still filling when another, numbered above it,
/// finished its table is no table that lost its bytes: after a power loss
/// without a manifest the empty file is an output cut short, left out rather
/// than reported lost (which calls for a replay of the whole retained
/// history). An empty file below the same table that had its table written by
/// then is still reported lost.
#[test]
fn a_repair_reports_no_loss_for_an_output_cut_short_below_a_newer_table() -> crate::Result<()> {
    use crate::{AbstractTree, AnyTree, Config, SequenceNumberCounter, WalReplayScope};

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .table_file_pool(4)
    };
    let (emptied, cut_short, finished) = {
        let AnyTree::Standard(tree) = config().open()? else {
            panic!("a standard tree");
        };
        tree.insert("a", "1", 0);
        tree.flush_active_memtable(0)?;
        let Some(emptied) = tree.current_version().iter_tables().map(Table::id).max() else {
            panic!("the first table");
        };

        // A write in flight: its file is claimed, and nothing is written into
        // it before the power goes.
        let (folder, fs) = tree.config.tables_folder_for_level(0);
        let in_flight = tree.table_files.claim(&folder, &fs, None, false)?;
        tree.insert("b", "1", 1);
        tree.flush_active_memtable(0)?;
        let version = tree.current_version();
        let Some(finished) = version.iter_tables().max_by_key(|t| t.id()) else {
            panic!("the second table");
        };
        assert_eq!(
            finished.metadata.writing_below,
            vec![in_flight.id],
            "self-check: the table finished while the file was filling lists it"
        );
        (emptied, in_flight.path, finished.id())
    };
    let tables = dir.path().join("tables");
    assert!(emptied < finished, "self-check: {emptied} < {finished}");
    std::fs::File::create(tables.join(emptied.to_string()))?.set_len(0)?;
    remove_manifest(&StdFs, dir.path())?;

    let report = config().repair()?;
    let emptied = tables.join(emptied.to_string());
    assert!(
        report.unknowable_losses.contains(&emptied),
        "the emptied table is a loss: {report:?}"
    );
    assert!(
        !report.unknowable_losses.contains(&cut_short),
        "the output cut short is no loss: {report:?}"
    );
    assert!(
        report
            .excluded_files
            .iter()
            .any(|(path, _)| *path == cut_short),
        "the output cut short is left out: {report:?}"
    );
    assert_eq!(report.wal_replay_scope(), WalReplayScope::FullHistory);
    Ok(())
}

/// The table finished above an output cut short is damaged, and the repair
/// salvages it. The copy takes its id, so it has to say what the table said of
/// the files still filling below it. Guards against the empty file being
/// reported lost, which calls for a replay of the whole retained history.
#[test]
fn a_repair_reports_no_loss_for_an_output_cut_short_below_a_salvaged_table() -> crate::Result<()> {
    use crate::{AbstractTree, AnyTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .table_file_pool(4)
        .data_block_compression_policy(crate::config::CompressionPolicy::all(
            crate::CompressionType::None,
        ))
    };
    let (cut_short, finished) = {
        let AnyTree::Standard(tree) = config().open()? else {
            panic!("a standard tree");
        };
        let (folder, fs) = tree.config.tables_folder_for_level(0);
        let in_flight = tree.table_files.claim(&folder, &fs, None, false)?;
        for i in 0..400u32 {
            tree.insert(
                format!("k{i:04}"),
                format!("row-{i:04}-{}", "v".repeat(64)),
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0)?;
        let version = tree.current_version();
        let Some(finished) = version.iter_tables().next() else {
            panic!("the table");
        };
        assert_eq!(
            finished.metadata.writing_below,
            vec![in_flight.id],
            "self-check: the table finished while the file was filling lists it"
        );
        (in_flight.path, finished.path.to_path_buf())
    };
    let mut bytes = std::fs::read(&finished)?;
    damage_row(&mut bytes, 200);
    std::fs::write(&finished, &bytes)?;
    remove_manifest(&StdFs, dir.path())?;

    let report = config().repair_with_salvage(true)?;
    assert_eq!(report.salvaged, 1, "self-check: {report:?}");
    assert!(
        !report.unknowable_losses.contains(&cut_short),
        "the output cut short is no loss: {report:?}"
    );
    Ok(())
}

/// The same tree with nothing emptied: the output cut short alone is no
/// loss; only the lost manifest is.
#[test]
fn a_repair_reports_no_loss_for_an_output_cut_short_alone() -> crate::Result<()> {
    use crate::{AbstractTree, AnyTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .table_file_pool(4)
    };
    {
        let AnyTree::Standard(tree) = config().open()? else {
            panic!("a standard tree");
        };
        tree.insert("a", "1", 0);
        tree.flush_active_memtable(0)?;
        let (folder, fs) = tree.config.tables_folder_for_level(0);
        let _in_flight = tree.table_files.claim(&folder, &fs, None, false)?;
        tree.insert("b", "1", 1);
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&StdFs, dir.path())?;

    let report = config().repair()?;
    assert_eq!(report.recovered, 2, "{report:?}");
    assert_eq!(
        report.unknowable_losses,
        [dir.path().join(super::LOST_MANIFEST_ENTRY)],
        "{report:?}"
    );
    assert!(report.lost_coverage.is_empty(), "{report:?}");
    Ok(())
}

/// `toc_may_hide_deletions` must PROPAGATE a transient open failure rather than
/// grade it `true` (fail closed): on a table `repair_with_salvage` already found
/// corrupt, a `true` verdict drops the table — losing the healthy
/// ranges block salvage could recover — when a retry of the probe could have
/// allowed that recovery. `true` is reserved for STRUCTURAL catalogue ambiguity.
/// A single Open fault on the probe reproduces the transient failure; the pre-fix
/// `let Ok else true` swallowed it and returned `true`.
#[test]
fn toc_may_hide_deletions_propagates_a_transient_open_failure() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let source = dir.path().join("source");
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    let fs: Arc<dyn Fs> = Arc::new(fault);

    let mut writer = crate::table::Writer::new(source.clone(), 0, 0, Arc::clone(&fs))?;
    writer.write(crate::InternalValue::from_components(
        b"k".to_vec(),
        b"v".to_vec(),
        1,
        crate::ValueType::Value,
    ))?;
    assert!(writer.finish()?.is_some(), "source SST is non-empty");

    injector.arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Interrupted))
            .on_path("source")
            .once(),
    );
    let result = toc_may_hide_deletions(&fs, &source);
    assert!(
        matches!(result, Err(crate::Error::Io(_))),
        "a transient open failure must propagate, not grade the catalogue as hiding a \
         deletion section: {result:?}",
    );
    Ok(())
}

/// The mirror of [`toc_may_hide_deletions_propagates_a_transient_open_failure`]:
/// a PERSISTENT open failure (outside the transient allowlist) cannot be proven
/// harmless by a retry, so it fails closed (`Ok(true)`) — the corrupt table is
/// dropped rather than salvaged into resurrected rows — instead of aborting
/// the whole repair.
#[test]
fn toc_may_hide_deletions_fails_closed_on_a_persistent_open_failure() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let source = dir.path().join("source");
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    let fs: Arc<dyn Fs> = Arc::new(fault);

    let mut writer = crate::table::Writer::new(source.clone(), 0, 0, Arc::clone(&fs))?;
    writer.write(crate::InternalValue::from_components(
        b"k".to_vec(),
        b"v".to_vec(),
        1,
        crate::ValueType::Value,
    ))?;
    assert!(writer.finish()?.is_some(), "source SST is non-empty");

    injector.arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Other))
            .on_path("source")
            .once(),
    );
    let result = toc_may_hide_deletions(&fs, &source);
    assert!(
        matches!(result, Ok(true)),
        "a persistent open failure must fail closed (drop), not propagate: {result:?}",
    );
    Ok(())
}

/// `compute_table_checksum_with_overrides` splices corrections chunk by chunk
/// (256 KiB). An override that does NOT overlap the current chunk must be
/// skipped cleanly. Before the overlap guard was hoisted above the bound
/// subtractions, a multi-chunk file underflowed an unsigned difference (e.g.
/// `hi - chunk_start` for an override that ends before the chunk starts) and
/// panicked in debug builds while predicting the post-heal digest. The result
/// must equal a manual splice.
#[test]
fn checksum_with_overrides_skips_non_overlapping_overrides_across_chunks() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions};
    use std::io::Write;

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("multi-chunk.sst");

    // Three 256 KiB chunks plus a tail, deterministic bytes.
    let len: usize = 3 * 256 * 1024 + 777;
    let mut data: Vec<u8> = (0..len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect();

    let fs = StdFs;
    {
        let mut f = fs.open(
            &path,
            &FsOpenOptions::new().write(true).create(true).truncate(true),
        )?;
        f.write_all(&data)?;
    }

    // One override entirely within the FIRST chunk: chunks 1 and 2 do not
    // overlap it, which is exactly the non-overlap path that used to underflow.
    let ov_off: usize = 100;
    let ov_bytes = vec![0xABu8; 4096];
    let overrides = vec![(ov_off as u64, ov_bytes.clone())];

    // Manual splice for the expected digest (mirrors the streaming hasher the
    // implementation uses).
    if let Some(slot) = data.get_mut(ov_off..ov_off + ov_bytes.len()) {
        slot.copy_from_slice(&ov_bytes);
    }
    let mut hasher = xxhash_rust::xxh3::Xxh3Default::new();
    hasher.update(&data);
    let expected = hasher.digest128();

    let got = compute_table_checksum_with_overrides(&fs, &path, 0, &overrides)?;
    assert_eq!(
        got, expected,
        "the spliced digest must match a manual splice and must not panic on \
         chunks the override does not overlap",
    );
    Ok(())
}

/// A removal is durable only once the directory entry that named the file is on
/// disk. Without that fsync a power loss after repair returns can bring the file
/// back — an orphan the next open must sweep, under a manifest that says the tree
/// is repaired. Fault-inject the directory fsync: a build that never syncs the
/// directory never triggers the fault and wrongly reports the removal durable.
#[test]
fn discard_unreferenced_syncs_the_directory() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, SyncMode};
    use crate::io::ErrorKind;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let src = tables.join("junk-name");
    std::fs::write(&src, b"orphan")?;

    let fs = FaultFs::new(StdFs);
    fs.injector().arm(
        FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other)).on_path("tables"),
    );

    assert!(
        discard_unreferenced(&fs, &src, SyncMode::Full).is_err(),
        "the directory fsync fault must surface",
    );
    Ok(())
}

/// A file already gone counts as removed: the sweep is idempotent, so a repair
/// retried after a crash mid-sweep finishes it instead of failing on the entries
/// the previous attempt already dealt with.
#[test]
fn discard_unreferenced_treats_a_missing_file_as_done() -> crate::Result<()> {
    use crate::fs::SyncMode;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;

    discard_unreferenced(&StdFs, &tables.join("7"), SyncMode::Normal)?;
    Ok(())
}

/// A table's `.restrict-bound` sidecar must go WITH it. Left behind, the sidecar
/// still names an id: a later run that adopts a different table under that id
/// would reopen it restricted at an unrelated bound and silently hide its prefix.
#[test]
fn discard_unreferenced_removes_the_restriction_sidecar_too() -> crate::Result<()> {
    use crate::fs::{Fs, SyncMode};

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    std::fs::write(&sst, b"table")?;
    let sidecar = crate::restrict_bound::sidecar_path(&sst);
    std::fs::write(&sidecar, b"bound")?;

    discard_unreferenced(&StdFs, &sst, SyncMode::Normal)?;

    assert!(!StdFs.exists(&sst)?, "the table is removed");
    assert!(
        !StdFs.exists(&sidecar)?,
        "its restriction bound must not outlive it",
    );
    Ok(())
}

/// The WAL replay scope is a pure derivation of `lost_coverage`: nothing lost
/// means the standard tail replay suffices; a single unknown seqno bound
/// poisons the whole aggregate (no bound scopes that range's damage); bounded
/// losses aggregate to the HIGHEST bound, since a record at or below any
/// range's bound may need replaying and the WAL archive must reach the
/// deepest one.
#[test]
fn wal_replay_scope_derives_from_lost_coverage() {
    let report = |lost: Vec<(
        std::path::PathBuf,
        crate::UserKey,
        crate::UserKey,
        Option<u64>,
    )>| {
        super::RepairReport {
            recovered: 0,
            salvaged: 0,
            unreadable: 0,
            unreadable_files: Vec::new(),
            excluded_files: Vec::new(),
            lost_coverage: lost,
            unknowable_losses: Vec::new(),
            blob_files_salvaged: Vec::new(),
            damaged_dictionaries: Vec::new(),
            method: "test",
            warnings: Vec::new(),
            id: 0,
            includes: Vec::new(),
        }
    };
    let entry = |bound: Option<u64>| {
        (
            std::path::PathBuf::from("tables/0"),
            crate::UserKey::from(b"a".as_slice()),
            crate::UserKey::from(b"z".as_slice()),
            bound,
        )
    };

    assert_eq!(
        report(Vec::new()).wal_replay_scope(),
        super::WalReplayScope::TailOnly,
        "no loss: the tail replay is sufficient",
    );
    assert_eq!(
        report(vec![entry(Some(40)), entry(Some(70))]).wal_replay_scope(),
        super::WalReplayScope::LostUpTo(70),
        "bounded losses aggregate to the highest bound",
    );
    assert_eq!(
        report(vec![entry(Some(40)), entry(None)]).wal_replay_scope(),
        super::WalReplayScope::FullHistory,
        "one unknown bound means no seqno scopes the damage",
    );
    let mut with_unknowable = report(vec![entry(Some(40))]);
    with_unknowable
        .unknowable_losses
        .push(std::path::PathBuf::from("tables/9"));
    assert_eq!(
        with_unknowable.wal_replay_scope(),
        super::WalReplayScope::FullHistory,
        "an exclusion whose coverage never parsed cannot be scoped by any bound",
    );
}

/// The swap replaces the damaged source with the replacement the committed
/// manifest describes, and carries the replacement's own sidecar onto the final
/// name — a replacement adopted at `{id}` beside the SOURCE's stale sidecar
/// would be reopened at an unrelated bound.
#[test]
fn commit_repair_tmp_replaces_the_source_and_carries_its_sidecar() -> crate::Result<()> {
    use crate::fs::{Fs, SyncMode};

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    std::fs::write(&sst, b"damaged")?;
    std::fs::write(crate::restrict_bound::sidecar_path(&sst), b"stale-bound")?;
    let tmp = repair_tmp_path(&sst);
    std::fs::write(&tmp, b"replacement")?;
    std::fs::write(crate::restrict_bound::sidecar_path(&tmp), b"fresh-bound")?;

    commit_repair_tmp(&StdFs, &tmp, &sst, SyncMode::Normal, true)?;

    assert_eq!(
        std::fs::read(&sst)?,
        b"replacement",
        "the replacement takes the name the manifest gives it",
    );
    assert!(!StdFs.exists(&tmp)?, "nothing is left under the temp name");
    assert_eq!(
        std::fs::read(crate::restrict_bound::sidecar_path(&sst))?,
        b"fresh-bound",
        "the replacement's own bound replaces the source's",
    );
    Ok(())
}

/// An UNRESTRICTED replacement must clear the source's sidecar. Keeping it would
/// restrict the adopted replacement at a bound that describes bytes that no
/// longer exist, dropping the prefix of a table that has none.
#[test]
fn commit_repair_tmp_clears_a_stale_sidecar_when_the_replacement_has_none() -> crate::Result<()> {
    use crate::fs::{Fs, SyncMode};

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    std::fs::write(&sst, b"damaged")?;
    let sidecar = crate::restrict_bound::sidecar_path(&sst);
    std::fs::write(&sidecar, b"stale-bound")?;
    let tmp = repair_tmp_path(&sst);
    std::fs::write(&tmp, b"replacement")?;

    commit_repair_tmp(&StdFs, &tmp, &sst, SyncMode::Normal, false)?;

    assert_eq!(std::fs::read(&sst)?, b"replacement");
    assert!(
        !StdFs.exists(&sidecar)?,
        "an unrestricted replacement must not inherit the source's bound",
    );
    Ok(())
}

/// A retry of an INTERRUPTED swap: the first attempt moved the replacement's
/// sidecar onto the destination and crashed before the table rename, leaving
/// no temp sidecar. That state is byte-identical to "unrestricted replacement
/// beside the source's stale sidecar", so without the manifest's verdict the
/// retry would delete the replacement's own sidecar — and the restricted
/// replacement (a fresh unpunched copy whose sub-bound rows are physically
/// present) would be adopted unrestricted, resurrecting them.
#[test]
fn commit_repair_tmp_keeps_the_moved_sidecar_on_a_retried_swap() -> crate::Result<()> {
    use crate::fs::SyncMode;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    std::fs::write(&sst, b"damaged")?;
    let tmp = repair_tmp_path(&sst);
    std::fs::write(&tmp, b"replacement")?;
    // The interrupted first attempt already moved the replacement's sidecar.
    let dest_sidecar = crate::restrict_bound::sidecar_path(&sst);
    std::fs::write(&dest_sidecar, b"fresh-bound")?;

    // The committed manifest restricts this id — the retry's only way to know
    // the destination sidecar is the replacement's, not stale source metadata.
    commit_repair_tmp(&StdFs, &tmp, &sst, SyncMode::Normal, true)?;

    assert_eq!(std::fs::read(&sst)?, b"replacement");
    assert_eq!(
        std::fs::read(&dest_sidecar)?,
        b"fresh-bound",
        "the replacement's already-moved sidecar must survive the retried swap",
    );
    Ok(())
}

/// The record of a cut whose folder sync failed is on the disk and reads right,
/// but a power loss still takes it. Guards against a later run that finds it
/// there swapping away the damage in another folder, the only other sign of the
/// cut: with the record lost then, the input read as a whole one.
#[test]
fn finish_published_swaps_makes_a_found_record_durable_before_the_swap() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{
        CrashFs, Fault, FaultFs, FaultOp, FaultRule, Fs, FsOpenOptions, MemFs, SyncMode,
    };
    use crate::restrict_bound::SidecarRead;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let crash = CrashFs::new(MemFs::new());
    let fs: Arc<dyn Fs> = Arc::new(crash.clone());
    let root = std::path::absolute("/db")?;
    let cold = std::path::absolute("/cold")?;
    let (tables, cold_tables) = (root.join("tables"), cold.join("tables"));
    let cut = tables.join("1");
    let damaged = cold_tables.join("2");
    let replacement = repair_tmp_path(&damaged);
    for folder in [&tables, &cold_tables] {
        crash.create_dir_all(folder)?;
    }
    for path in [&cut, &damaged, &replacement] {
        let mut file = crash.open(path, &FsOpenOptions::new().write(true).create_new(true))?;
        file.write_all(b"table")?;
        file.sync_all()?;
    }
    for folder in [&tables, &cold_tables] {
        crash.sync_directory(folder)?;
    }

    let failing = FaultFs::new(crash.clone());
    failing.injector().arm(FaultRule::new(
        FaultOp::SyncDirectory,
        Fault::Error(crate::io::ErrorKind::Other),
    ));
    let recorded = crate::restrict_bound::write(&failing, &cut, None, 1, b"m", SyncMode::Normal);
    assert!(recorded.is_err(), "self-check: the folder sync failed");
    let reads_right = || {
        crate::restrict_bound::read(&crash, &cut, None)
            .is_ok_and(|read| matches!(read, SidecarRead::Present(1, bound) if bound == b"m"))
    };
    assert!(reads_right(), "self-check: the record is there");

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs))
    .level_routes(vec![LevelRoute {
        levels: 0..2,
        path: cold,
        fs: Arc::clone(&fs),
    }]);
    let restrictions = core::iter::once((1, crate::UserKey::from("m"))).collect();
    let swaps = [super::PublishedSwap {
        fs,
        tmp_path: replacement.clone(),
        table_path: damaged,
        id: 2,
    }];
    // A record that still cannot be made durable leaves the damage in place.
    failing.injector().arm(
        FaultRule::new(
            FaultOp::SyncDirectory,
            Fault::Error(crate::io::ErrorKind::Other),
        )
        .once(),
    );
    let still_failing = config
        .clone()
        .with_shared_fs(Arc::new(failing) as Arc<dyn Fs>);
    assert!(
        super::finish_published_swaps(&still_failing, &restrictions, &swaps).is_err(),
        "the failed sync of the record is lost",
    );
    assert!(crash.exists(&replacement)?, "the damage is swapped away");

    super::finish_published_swaps(&config, &restrictions, &swaps)?;
    crash.crash();
    assert!(
        !crash.exists(&replacement)?,
        "self-check: the swap is durable"
    );
    assert!(reads_right(), "the record of the cut is lost");
    Ok(())
}

/// Under barrier syncs the record of a cut on one device is durable before a
/// swap on another removes the damage, whether this run wrote the record or
/// found it. Guards against a power loss that keeps the swap and loses the
/// record: barriers order the writes of one device only.
#[test]
fn finish_published_swaps_on_another_device_keeps_the_record_of_a_cut() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{CrashFs, Fs, FsOpenOptions, MemFs, SyncMode};
    use crate::restrict_bound::SidecarRead;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    for found in [false, true] {
        let (hot, cold) = (CrashFs::new(MemFs::new()), CrashFs::new(MemFs::new()));
        let root = std::path::absolute("/db")?;
        let cold_root = std::path::absolute("/cold")?;
        let (tables, cold_tables) = (root.join("tables"), cold_root.join("tables"));
        let cut = tables.join("1");
        let damaged = cold_tables.join("2");
        let replacement = repair_tmp_path(&damaged);
        for (fs, folder, files) in [
            (&hot, &tables, vec![&cut]),
            (&cold, &cold_tables, vec![&damaged, &replacement]),
        ] {
            fs.create_dir_all(folder)?;
            for path in files {
                let mut file = fs.open(path, &FsOpenOptions::new().write(true).create_new(true))?;
                file.write_all(b"table")?;
                file.sync_all()?;
            }
            fs.sync_directory(folder)?;
        }
        if found {
            crate::restrict_bound::write(&hot, &cut, None, 1, b"m", SyncMode::Barrier)?;
        }

        let config = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::new(hot.clone()) as Arc<dyn Fs>)
        .sync_mode(SyncMode::Barrier)
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: cold_root,
            fs: Arc::new(cold.clone()),
        }]);
        let restrictions = core::iter::once((1, crate::UserKey::from("m"))).collect();
        let swaps = [super::PublishedSwap {
            fs: Arc::new(cold.clone()),
            tmp_path: replacement.clone(),
            table_path: damaged,
            id: 2,
        }];
        super::finish_published_swaps(&config, &restrictions, &swaps)?;

        // The first device loses every step still only ordered, the other none.
        hot.crash_keeping(0);
        cold.crash_keeping(cold.ordered_steps());
        assert!(!cold.exists(&replacement)?, "self-check: the swap is kept");
        assert!(
            crate::restrict_bound::read(&hot, &cut, None)
                .is_ok_and(|read| matches!(read, SidecarRead::Present(1, bound) if bound == b"m")),
            "the record of the cut is lost, found {found}"
        );
    }
    Ok(())
}

/// A repair whose folders lie on two devices leaves nothing of the manifest's
/// device only ordered, though the tree syncs with barriers. Guards against a
/// swap or a removal on the tables' device that outlives the manifest it
/// follows.
#[test]
fn repair_over_two_devices_makes_its_manifest_durable() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{CrashFs, Fs, MemFs, SyncMode};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let (hot, cold) = (CrashFs::new(MemFs::new()), CrashFs::new(MemFs::new()));
    let root = std::path::absolute("/db")?;
    let cold_root = std::path::absolute("/cold")?;
    let config = |mode| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::new(hot.clone()) as Arc<dyn Fs>)
        .sync_mode(mode)
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: cold_root.clone(),
            fs: Arc::new(cold.clone()),
        }])
    };
    {
        let tree = config(SyncMode::Full).open()?;
        tree.insert("a", "1", 0);
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&hot, &root)?;

    let report = config(SyncMode::Barrier).repair()?;
    assert_eq!(report.recovered, 1, "{report:?}");
    hot.crash_keeping(0);
    cold.crash_keeping(0);

    // The manifest from before the repair reads `a` too, but owes no report.
    let (tree, owed) = config(SyncMode::Barrier).open_or_repair(crate::RepairPolicy::default())?;
    assert_eq!(
        owed.map(|owed| owed.id),
        Some(report.id),
        "the manifest is the one the repair installed"
    );
    assert_eq!(tree.get("a", 1)?.as_deref(), Some(&b"1"[..]));
    Ok(())
}

#[test]
fn compute_table_checksum_matches_oneshot_xxh3() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("000007");
    // Larger than the 256 KiB read buffer so the chunked read loop is
    // exercised across multiple iterations.
    let payload: Vec<u8> = (0..600_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &payload)?;

    let got = compute_table_checksum(&StdFs, &path)?;
    let expected = xxhash_rust::xxh3::xxh3_128(&payload);
    assert_eq!(
        got, expected,
        "streamed digest must equal the one-shot xxh3-128 digest",
    );
    Ok(())
}

/// A log is a generation's file too: a rebuilt snapshot under an id an
/// orphaned log still carries would meet that log at its install.
#[test]
fn highest_existing_version_id_picks_the_max_over_snapshots_and_logs() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    for name in [
        "v2",
        "v10",
        "v3",
        "edits-11",
        "vNaN",
        "edits-x",
        "notaversion",
    ] {
        std::fs::write(dir.path().join(name), b"x")?;
    }
    assert_eq!(highest_existing_version_id(&StdFs, dir.path())?, Some(11));
    Ok(())
}

#[test]
fn highest_existing_version_id_none_when_no_versions_present() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    std::fs::write(dir.path().join("notaversion"), b"x")?;
    assert_eq!(highest_existing_version_id(&StdFs, dir.path())?, None);
    Ok(())
}

/// A repair whose rebuilt snapshot takes the last id has none left to retire
/// its report by: the snapshot keeps owing it, the open renumbers the tree
/// as it does any tree at the top of the range, and `open_or_repair` hands
/// the report out again under the id the repair returned.
#[test]
fn a_repair_that_takes_the_last_version_id_leaves_its_report_owed() -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    {
        let tree = config().open()?;
        tree.insert("a", "1", 0);
        tree.flush_active_memtable(0)?;
    }
    std::fs::write(dir.path().join(format!("v{}", u64::MAX - 1)), b"x")?;

    let report = config().repair()?;
    assert!(dir.path().join(format!("v{}", u64::MAX)).exists());

    let (tree, owed) = config().open_or_repair(crate::RepairPolicy::default())?;
    assert!(tree.get("a", 1)?.is_some(), "the data is kept");
    assert_eq!(owed.map(|owed| owed.id), Some(report.id), "the same report");
    Ok(())
}

/// A folder already holding `v{u64::MAX}` leaves no id above it for a
/// rebuilt snapshot, which recovery must take over every other one.
#[test]
fn repair_rejects_a_folder_holding_the_last_version_id() -> crate::Result<()> {
    use crate::{Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    std::fs::create_dir_all(dir.path().join("tables"))?;
    std::fs::write(dir.path().join(format!("v{}", u64::MAX)), b"x")?;

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Unrecoverable)),
        "{:?}",
        result.map(|r| r.recovered),
    );
    Ok(())
}

/// A plain `repair()` (salvage off) must not BLESS an SST whose data block is
/// A bulk-ingested SST stores every entry at LOCAL seqno 0 and keeps its real
/// sequence base in the manifest alone, so a manifest-loss repair cannot know
/// it — which is exactly why such a table is dropped. Its coverage bound is
/// therefore UNKNOWN, and reporting the on-disk local maximum (normally 0) as
/// "the highest seqno it held" would send an operator scoping the possibly
/// superseded history to a point far below the real one.
#[test]
fn repair_reports_an_unknown_seqno_bound_for_a_lost_ingest_offset() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_bulk_ingested(Some(true));
        for i in 0..4u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                b"v",
                0,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(
        report.unreadable, 1,
        "the table is dropped: its sequence base is unrecoverable",
    );

    let [(path, first, last, seqno)] = report.lost_coverage.as_slice() else {
        panic!(
            "the dropped table's coverage must be reported, got {:?}",
            report.lost_coverage,
        );
    };
    assert_eq!(path, &sst, "the entry names the dropped file");
    assert_eq!(&**first, b"k00000", "the key range IS knowable");
    assert_eq!(&**last, b"k00003", "the key range IS knowable");
    assert_eq!(
        *seqno, None,
        "the sequence bound is not: publishing the local maximum would scope \
         the affected history far too low",
    );
    Ok(())
}

/// Excluding a table loses what it said about its keys, and older versions of
/// them survive elsewhere: a value it had overwritten, or a key its tombstone
/// had deleted, becomes visible again. No repair can tell those apart without
/// the lost bytes, so the report has to NAME the affected coverage — a caller
/// that only sees "one file was unreadable" cannot tell which keys may now
/// serve a superseded value.
#[test]
fn repair_reports_the_key_coverage_an_excluded_table_lost() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                b"v",
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Corrupt a data-block payload byte: metadata still parses, so the lost
    // coverage IS knowable even though the rows are not.
    let offset = sole_data_block_offset(&recover_table(sst.clone(), &fs)?);
    let flip = usize::try_from(offset).unwrap_or(0) + 16;
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(report.unreadable, 1, "the damaged table is excluded");

    let [(path, first, last, seqno)] = report.lost_coverage.as_slice() else {
        panic!(
            "the excluded table's coverage must be reported, got {:?}",
            report.lost_coverage,
        );
    };
    assert_eq!(path, &sst, "the entry names the excluded file");
    assert_eq!(&**first, b"k00000", "first key of the lost range");
    assert_eq!(&**last, b"k00007", "last key of the lost range");
    assert_eq!(
        *seqno,
        Some(8),
        "the highest seqno the lost table held: at or below it, keys in that \
         range may now serve a superseded value",
    );
    Ok(())
}

/// corrupt: whole-file recovery succeeds (the data section is read lazily), and
/// the digest is freshly computed over the already-corrupt bytes, so keeping
/// the table would launder the corruption — the rebuilt manifest counts it as
/// recovered and `verify_integrity` passes while reads of the affected block
/// fail. Block verification runs on EVERY repair; the salvage flag only decides
/// whether a damaged table is rewritten (salvage) or set aside (plain).
#[test]
fn plain_repair_drops_a_table_with_a_corrupt_data_block() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Flip a payload byte of the sole data block: container, index, and meta
    // stay intact, so whole-file recovery opens the table fine and only a
    // block-level check can see the damage.
    let offset = sole_data_block_offset(&recover_table(sst.clone(), &fs)?);
    let flip = usize::try_from(offset).unwrap_or(0) + 16;
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(
        report.recovered, 0,
        "a table that errors on read must not be blessed into the manifest: {report:?}",
    );
    assert_eq!(
        report.unreadable, 1,
        "the damaged table is set aside and reported: {:?}",
        report.unreadable_files,
    );
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("salvage"),
        "the reason points the operator at the salvage-enabled repair, got: {reason}",
    );
    Ok(())
}

/// `repair_with_salvage` on an SST whose ONLY data block is corrupt: whole-file
/// recovery still succeeds (the data section is read lazily) but verification
/// fails, and block-salvage finds nothing recoverable, so the table is reported
/// unreadable rather than kept as one that errors on every read.
#[test]
fn repair_with_salvage_reports_a_sole_corrupt_block_as_unsalvageable() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A handful of short keys fit in a single data block: no second block for
    // salvage to fall back on.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Resolve the sole data block's offset from the intact index, then flip a
    // byte just past its header so the block fails its checksum. The container,
    // index and meta stay intact, so whole-file recovery still opens it (data is
    // read lazily) and only verification trips.
    let offset = sole_data_block_offset(&recover_table(sst.clone(), &fs)?);
    let flip = usize::try_from(offset).unwrap_or(0) + 16;
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 0,
        "the sole block is corrupt: nothing to salvage",
    );
    assert_eq!(report.recovered, 0, "no table joins the rebuilt manifest");
    assert_eq!(
        report.unreadable, 1,
        "the unsalvageable SST is reported: {:?}",
        report.unreadable_files,
    );
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("nothing salvageable"),
        "the reason names the empty salvage, got: {reason}",
    );
    Ok(())
}

/// A PERSISTENT read failure while hashing the whole file (a bad data sector)
/// must not doom a salvageable table: pre-fix, repair recorded it unreadable
/// BEFORE block-salvage could run, and the next open's orphan cleanup then
/// deleted its intact blocks. With `repair_with_salvage(true)` the whole-file
/// hash failure is folded into the recovery path, so block-salvage recovers the
/// readable blocks. The fault fires once on the preliminary hash of the
/// original (block-salvage's own read of that source and the reopened salvaged
/// copy are both unaffected).
#[test]
fn repair_with_salvage_recovers_a_table_whose_whole_file_hash_faults() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");

    // Several small blocks: block-salvage can recover them all (the fault is on
    // the whole-file hash, not on any block read).
    {
        let build_fs: Arc<dyn Fs> = Arc::new(StdFs);
        let mut w = Writer::new(sst, 0, 0, Arc::clone(&build_fs))?.use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Fault the FIRST streaming read of the original SST (the preliminary
    // whole-file hash) with a persistent `Other`/EIO. `.once()` leaves the
    // block-salvage reads of that source — and the reopen-hash of the clean
    // salvaged copy — unfaulted, so recovery proceeds.
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    injector.clear();

    assert_eq!(
        report.unreadable, 0,
        "a whole-file hash fault must not record the table unreadable: {:?}",
        report.unreadable_files,
    );
    assert_eq!(
        report.salvaged, 1,
        "the table is recovered through block-salvage"
    );
    assert_eq!(
        report.recovered, 1,
        "the salvaged table joins the rebuilt manifest"
    );
    Ok(())
}

/// A tight-space-punched, RESTRICTED SST whose WHOLE-FILE recovery fails
/// persistently (a bad sector on the preliminary hash) is block-salvaged AND
/// re-restricted to its sidecar bound. The recovery-failure salvage arm produced
/// no `Table` to read the bound from, so it reads the `.restrict-bound` sidecar
/// directly and reopens the salvaged replacement restricted:
/// no superseded sub-bound row resurrects under the default fail-closed policy.
/// Without the re-restriction the salvage walk re-emits the straddling block's
/// sub-bound rows unrestricted.
#[test]
fn repair_restricts_a_punched_sst_whose_whole_file_recovery_faults() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;

    // A multi-block SST punched at k00050, its exact bound recorded in the sidecar.
    let sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;
    let bound = b"k00050".to_vec();
    crate::restrict_bound::write(&*fs, &sst, None, 0, &bound, crate::fs::SyncMode::Normal)?;

    // Fault the FIRST streaming read of the original (the whole-file hash) so
    // whole-file recovery fails structurally and repair falls to block-salvage.
    // `.once()` leaves the sidecar read and the salvage reads unfaulted.
    let fault = FaultFs::new(memfs.as_ref().clone());
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    injector.clear();

    assert_eq!(
        report.recovered, 1,
        "the salvaged table joins the manifest: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    // No sub-bound key resurrects, despite the whole-file recovery failure.
    for i in 0..50u32 {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_none(),
            "sub-bound key {} must not resurrect after recovery-failure salvage",
            String::from_utf8_lossy(&key),
        );
    }
    // The live suffix survives.
    assert!(
        tree.get(b"k00200", crate::MAX_SEQNO)?.is_some(),
        "the live suffix must survive salvage",
    );
    Ok(())
}

/// A BULK-INGESTED SST whose whole-file recovery fails must NOT be recovered
/// through block-salvage: `try_salvage_table` reopens the salvaged copy with
/// `global_seqno` 0, and the copy still relies on the manifest-only offset (its
/// entries stay at local seqno 0), so registering it would silently mis-order
/// them. The salvage guard drops the copy and records the table unreadable.
#[test]
fn repair_with_salvage_drops_a_bulk_ingested_sst_that_fails_recovery() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");

    // A bulk-ingested SST (flag set, entries at local seqno 0).
    {
        let build_fs: Arc<dyn Fs> = Arc::new(StdFs);
        let mut w = Writer::new(sst, 0, 0, Arc::clone(&build_fs))?
            .use_bulk_ingested(Some(true))
            .use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                0,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Fail whole-file recovery (persistent hash fault) so the table routes to
    // block-salvage; salvage then reopens the copy, which carries the flag.
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    injector.clear();

    assert_eq!(
        report.recovered, 0,
        "a bulk-ingested SST whose offset is lost must not be salvaged-and-kept: {report:?}",
    );
    assert_eq!(
        report.unreadable, 1,
        "the bulk-ingested SST is reported unreadable: {:?}",
        report.unreadable_files,
    );

    // Nothing is left in `tables/`: neither the dropped original nor the
    // rejected replacement (our own byproduct, which holds nothing the source
    // did not). Either would be an orphan the next open must sweep.
    let leftovers: Vec<String> = std::fs::read_dir(dir.path().join("tables"))
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        leftovers.is_empty(),
        "the tables folder must be empty, found {leftovers:?}",
    );
    Ok(())
}

/// A LEGACY SST (no `descriptor#bulk_ingested` key at all — written before the
/// descriptor existed) whose entries sit at local seqno 0 has UNKNOWN provenance:
/// it may have been bulk-ingested with a manifest-only `global_seqno`. When
/// whole-file recovery fails and it routes to block-salvage, the salvaged copy
/// must PRESERVE that unknown (`None`) provenance, not stamp "not ingested" —
/// otherwise the salvage guard's seqno heuristic never fires and the table is
/// kept with `global_seqno` 0, silently mis-ordering it. The mirror writer omits
/// the key for a `None` source, so the reopened copy re-parses as `None` and the
/// guard drops it.
#[test]
fn repair_with_salvage_drops_a_legacy_seqno0_sst_that_fails_recovery() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");

    // A LEGACY SST: provenance UNKNOWN (no flag key), entries at local seqno 0.
    {
        let build_fs: Arc<dyn Fs> = Arc::new(StdFs);
        let mut w = Writer::new(sst, 0, 0, Arc::clone(&build_fs))?
            .use_bulk_ingested(None)
            .use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                0,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Fail whole-file recovery (persistent hash fault) so the table routes to
    // block-salvage; salvage reopens the copy, which must re-parse as `None`.
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    injector.clear();

    assert_eq!(
        report.recovered, 0,
        "a legacy seqno-0 SST of unknown provenance must not be salvaged-and-kept: {report:?}",
    );
    assert_eq!(
        report.unreadable, 1,
        "the legacy seqno-0 SST is reported unreadable: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// A TRANSIENT I/O failure during block-salvage must not commit a manifest that
/// OMITS the table: the damage may be a one-shot read failure, and committing
/// without the table turns it into permanent loss. The repair aborts instead,
/// and — because the salvage reads the source in place — the retry finds that
/// source exactly where it was and re-derives the same salvage from it.
#[test]
fn repair_with_salvage_aborts_on_a_transient_salvage_failure() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");

    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();

    // A single-block SST whose sole data block is corrupt: repair routes it to
    // salvage (verdict Corrupt).
    {
        let build_fs: Arc<dyn Fs> = Arc::new(StdFs);
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&build_fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
        let offset = sole_data_block_offset(&recover_table(sst.clone(), &build_fs)?);
        let flip = usize::try_from(offset).unwrap_or(0) + 16;
        let mut bytes = std::fs::read(&sst)?;
        if let Some(b) = bytes.get_mut(flip) {
            *b ^= 0xFF;
        }
        std::fs::write(&sst, &bytes)?;
    }

    // Fault the salvage's creation of the replacement with an interrupted-syscall
    // error (the unambiguously transient kind): `try_salvage_table` then fails
    // transiently, with the source untouched.
    injector.arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Interrupted))
            .on_path(super::REPAIR_TMP_SUFFIX)
            .once(),
    );

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true);
    injector.clear();

    assert!(
        result.is_err(),
        "a transient salvage failure must abort the repair, not commit without the table: \
         {result:?}",
    );
    assert!(
        sst.exists(),
        "the source stays at its path so a retry can salvage it",
    );
    assert!(
        !super::repair_tmp_path(&sst).exists(),
        "the half-written replacement must not be left where a retry could adopt it",
    );
    Ok(())
}

/// `repair_with_salvage` on an SST that carries range tombstones and a corrupt
/// data block: whole-file recovery opens it (data is read lazily) but
/// verification trips on the corrupt block, and block-salvage refuses it because
/// it cannot re-emit the range tombstones, so the table is reported unreadable.
#[test]
fn repair_with_salvage_reports_a_range_tombstone_sst_as_unsalvageable() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Corrupt the sole data block (offset from the intact index) so whole-file
    // recovery opens it but verification fails, driving repair into salvage.
    let offset = sole_data_block_offset(&recover_table(sst.clone(), &fs)?);
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(usize::try_from(offset).unwrap_or(0) + 16) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 0,
        "salvage refuses an SST with range tombstones",
    );
    assert_eq!(report.recovered, 0, "no table joins the rebuilt manifest");
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("salvage failed") && reason.contains("range tombstones"),
        "the reason names the failed salvage, got: {reason}",
    );
    Ok(())
}

/// A TRANSIENT read failure while HASHING an SST during repair must not lose the
/// table: recording it unreadable commits a manifest that omits the still-in-
/// place file, which the next open's orphan cleanup then deletes. Repair must
/// propagate the transient I/O and abort so a retry re-reads the table. Fault the
/// first open of the file (the checksum hash's open); targeting the op by path,
/// not a per-file open COUNT, keeps the test platform-independent (the count
/// differs across OSes).
#[test]
fn repair_aborts_on_a_transient_checksum_failure() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");

    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();

    {
        let build_fs: Arc<dyn Fs> = Arc::new(StdFs);
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&build_fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // compute_table_checksum is the FIRST thing the per-table loop does, and it
    // hashes the file with sequential reads. Fault the first READ under `tables/`
    // with an interrupted-syscall error (the unambiguously transient kind): the
    // directory scan does not read file bytes, so this lands on the hash's read.
    // Matching by the `tables` path component (not `tables/0`) and by the op (not
    // an open COUNT) keeps it platform-independent.
    injector.arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Interrupted))
            .on_path("tables")
            .once(),
    );

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true);
    injector.clear();

    assert!(
        result.is_err(),
        "a transient checksum-hash failure must abort the repair, not record the table \
         unreadable and commit without it: {result:?}",
    );
    assert!(
        sst.exists(),
        "the healthy SST must be left in place for a retry",
    );
    Ok(())
}

/// `repair_with_salvage` on a columnar SST whose delete-bitmap AND sole data
/// block are both corrupt: whole-file recovery refuses it (the corrupt bitmap
/// would resurrect deleted rows) and automated block-salvage fails closed on
/// the unreadable bitmap before even walking the blocks, so the table is
/// reported unreadable rather than half-recovered.
#[cfg(feature = "columnar")]
#[test]
fn repair_with_salvage_reports_a_corrupt_bitmap_and_block_sst_as_unsalvageable() -> crate::Result<()>
{
    use crate::config::DeleteStrategy;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A small columnar SST (single data block) carrying a delete-bitmap.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?
            .use_columnar(true)
            .use_zone_map(true)
            .delete_strategy(DeleteStrategy::MergeOnRead);
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        for pos in [2u32, 6] {
            w.delete_bitmap_mut().insert(pos);
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Resolve the sole data block's offset from the intact index before any
    // corruption shifts nothing (the flip is in place, lengths are unchanged).
    let block_offset = sole_data_block_offset(&recover_table(sst.clone(), &fs)?);
    let bitmap = {
        let mut f = std::fs::File::open(&sst)?;
        let reader = match crate::sfa::Reader::from_reader(&mut f) {
            Ok(r) => r,
            Err(e) => panic!("reading the SFA trailer failed: {e:?}"),
        };
        let Some(entry) = reader.toc().iter().find(|e| e.name() == b"delete_bitmap") else {
            panic!("the SST must carry a delete_bitmap section");
        };
        usize::try_from(entry.pos() + entry.len() / 2).unwrap_or(0)
    };

    // Corrupt the sole data block (so salvage recovers nothing) and the bitmap
    // (so whole-file recovery refuses to open it at all).
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(usize::try_from(block_offset).unwrap_or(0) + 16) {
        *b ^= 0xFF;
    }
    if let Some(b) = bytes.get_mut(bitmap) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 0,
        "the bitmap is unreadable: automated salvage fails closed"
    );
    assert_eq!(report.recovered, 0, "no table joins the rebuilt manifest");
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("salvage failed"),
        "the reason names the failed salvage, got: {reason}",
    );
    Ok(())
}

/// `repair_with_salvage` must not accept a table whose ECC descriptor this
/// build cannot interpret: the out-of-band verify skips the SST-block
/// sections for such a table (their parity-trailer length is underivable), so
/// its report carries a WARNING and the on-disk bytes are effectively
/// unchecked. A gate that only checks `is_ok()` stamps those unchecked bytes
/// into the rebuilt manifest; the repair must instead salvage the table
/// (re-encode under a recognized descriptor) so the result is verifiable.
#[test]
fn repair_with_salvage_rewrites_an_unrecognized_ecc_sst() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    let n = 200u32;
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..n {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Forge an UNRECOGNIZED ECC descriptor into both meta blocks (`meta` and
    // its `meta_mid` mirror) and re-stamp their checksums. Meta blocks are
    // written with restart interval 1 (no prefix truncation), so the key
    // appears verbatim in the payload, followed by a one-byte value length
    // (4) and the 4-byte descriptor. `[0, 8, 2, 1]` is a non-canonical "off"
    // (junk reserved bytes) that decodes to `ecc_unrecognized = true`: reads
    // still work (payload framed by data_length), but the out-of-band verify
    // cannot size the parity trailers, so the SST-block sections are skipped
    // with a warning — the table's on-disk bytes are effectively UNCHECKED.
    forge_unrecognized_ecc_descriptor(&sst)?;
    // Precondition: the forged table opens and is flagged unrecognized.
    assert!(
        recover_table(sst.clone(), &fs)?.metadata.ecc_unrecognized,
        "the forged descriptor must flag the table as unrecognized-ECC",
    );

    // Salvage-mode repair must NOT stamp a table whose block sections could
    // not be verified into the rebuilt manifest as-is: the warning-bearing
    // verify report means the bytes are unchecked, so the table is salvaged
    // (re-encoded under a recognized descriptor) instead.
    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 1,
        "an unverifiable unrecognized-ECC table is rewritten, not accepted \
         as-is: {report:?}",
    );
    assert!(
        report.unreadable_files.is_empty(),
        "every row is recoverable: {:?}",
        report.unreadable_files,
    );

    // The rewritten table carries a recognized descriptor and every row.
    let table = recover_table(sst, &fs)?;
    assert!(
        !table.metadata.ecc_unrecognized,
        "the salvaged copy is re-stamped with a recognized descriptor",
    );
    assert_eq!(table.metadata.item_count, u64::from(n));
    Ok(())
}

/// Recovers the SST at `path` as a `Table`, stamping the open with the file's
/// current digest.
fn recover_table(
    path: std::path::PathBuf,
    fs: &std::sync::Arc<dyn crate::fs::Fs>,
) -> crate::Result<crate::table::Table> {
    use std::sync::Arc;
    let checksum = crate::Checksum::from_raw(super::compute_table_checksum(&**fs, &path)?);
    let mut params = crate::table::RecoverParams::new(
        path,
        checksum,
        0,
        Arc::clone(fs),
        crate::comparator::default_comparator(),
        Arc::new(crate::cache::Cache::with_capacity_bytes(1 << 20)),
    );
    params.descriptor_table = Some(Arc::new(crate::descriptor_table::DescriptorTable::new(8)));
    crate::table::Table::recover(params)
}

/// The offset of the SOLE data block in `table`, panicking if there is not
/// exactly one. The salvage / repair tests build single-data-block SSTs, so
/// this collapses the repeated "collect handles, assert one, take its offset".
fn sole_data_block_offset(table: &crate::table::Table) -> u64 {
    let offsets: alloc::vec::Vec<u64> = table
        .data_block_handles()
        .filter_map(Result::ok)
        .map(|kh| *kh.as_ref().offset())
        .collect();
    let [only] = offsets.as_slice() else {
        panic!("expected a single data block, got {offsets:?}");
    };
    *only
}

/// A TRANSIENT read error while block-verifying a healthy table must abort the
/// repair, not be laundered into a corruption verdict: routing it through
/// salvage would drop the "unreadable" block and install a partial replacement,
/// turning a retryable I/O failure into permanent missing data. The intact
/// block stays on disk, so the operator retries and the next attempt reads it.
#[test]
fn repair_with_salvage_propagates_a_transient_verify_io_error() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A single-data-block SST whose bytes are entirely intact.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Resolve the sole data block's offset, then fault ONLY the positioned read
    // at that offset, exactly once. The raw-checksum verify walk streams the
    // file (sequential `Read`), and whole-file recovery is lazy on the data
    // section, so neither trips: the first positioned read at this offset is the
    // block-verify DECODE-load, which then surfaces a transient `Io` error.
    // `Interrupted` is the genuine transient kind (the `is_environmental`
    // allowlist): a persistent `Other` would instead grade as corruption and
    // salvage, which is the sibling `is_corruption_routes_a_persistent_io...` case.
    let offset = sole_data_block_offset(&recover_table(sst.clone(), &fs)?);
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Interrupted))
            .at_offset(offset)
            .once(),
    );

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(fault))
    .repair_with_salvage(true);
    injector.clear();

    assert!(
        result.is_err(),
        "a transient read error during block verification must abort the repair \
         (not salvage a healthy block into missing data), got {result:?}",
    );
    // The intact original is untouched: the abort happens before anything is
    // removed, so a retry starts from the same bytes.
    assert!(
        fs.metadata(&sst).is_ok(),
        "the original file stays in place after the aborted repair",
    );
    Ok(())
}

/// A pending `{id}.heal-attest` sidecar must be PRESERVED by repair, not
/// removed: `Tree::open` recognizes and keeps it (the next scrub reconciles a
/// crashed digest refresh through it). Removing it would strand the healed table
/// under its stale pre-heal digest if the manifest rebuild later failed before
/// committing. The sidecar must still sit next to its SST after a successful
/// repair.
#[test]
fn repair_preserves_a_pending_heal_attestation_sidecar() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let sidecar = tables.join("0.heal-attest");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst, 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    // A pending heal marker left next to the SST (its bytes are opaque to the
    // repair scan; only the file name matters here).
    std::fs::write(&sidecar, b"pending-heal-marker")?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;

    assert_eq!(report.recovered, 1, "the table is recovered: {report:?}");
    assert!(
        sidecar.exists(),
        "the heal-attest sidecar stays next to its SST (not removed)",
    );
    Ok(())
}

/// A table flagged `descriptor#bulk_ingested` must be QUARANTINED, not
/// registered with `global_seqno` 0. A bulk-ingested SST stores every entry at
/// local seqno 0 and relies on a manifest-only offset for its effective MVCC
/// ordering; the rebuilt manifest cannot recover that offset from the SST, so
/// keeping the table with offset 0 would make its entries appear older than they
/// are (MVCC corruption). Repair fails closed instead. The flag is precise — a
/// normal flush at seqno 0 (unflagged) is recovered as usual (see
/// `repair_clears_torn_edit_log_tail_and_reopens_under_default`).
#[test]
fn repair_drops_a_table_with_an_unrecoverable_ingest_offset() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A bulk-ingested table: entries at local seqno 0, flagged bulk-ingested (as
    // the ingest path writes them), so its effective ordering lives in a
    // manifest-only global_seqno the rebuilt manifest cannot recover.
    {
        let mut w = Writer::new(sst, 0, 0, Arc::clone(&fs))?.use_bulk_ingested(Some(true));
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                0,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;

    assert_eq!(
        report.recovered, 0,
        "a table with an unrecoverable ingest offset must not join the manifest: {report:?}",
    );
    assert_eq!(
        report.unreadable, 1,
        "the ambiguous-offset table is reported unreadable: {:?}",
        report.unreadable_files,
    );
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("sequence offset"),
        "the reason names the unrecoverable ingest offset, got: {reason}",
    );
    Ok(())
}

/// `has_unrecoverable_ingest_offset` must fail closed on an authoritatively
/// bulk-ingested table AND on a LEGACY table (absent flag) whose entries carry
/// the ingest signature (all at local seqno 0), while keeping a newer
/// non-ingested table — even one whose entries happen to sit at seqno 0.
#[test]
fn has_unrecoverable_ingest_offset_classifies_provenance() {
    use super::has_unrecoverable_ingest_offset;

    // Authoritative flag wins outright.
    assert!(has_unrecoverable_ingest_offset(Some(true), 8, 0));
    assert!(has_unrecoverable_ingest_offset(Some(true), 8, 5));
    // A newer non-ingested table is safe, even at all-seqno-0 (offset genuinely 0).
    assert!(!has_unrecoverable_ingest_offset(Some(false), 8, 0));
    assert!(!has_unrecoverable_ingest_offset(Some(false), 8, 5));
    // Legacy (absent flag): the ingest signature (entries present, max local
    // seqno 0) is treated as ambiguous → fail closed.
    assert!(has_unrecoverable_ingest_offset(None, 8, 0));
    // Legacy with a non-zero max seqno cannot be all-local-0 → safe.
    assert!(!has_unrecoverable_ingest_offset(None, 8, 5));
    // Legacy empty table: nothing to mis-order.
    assert!(!has_unrecoverable_ingest_offset(None, 0, 0));
}

/// Opens an SST as a `Table` under a given filesystem, stamping the open with
/// the file's CURRENT whole-file digest (matching what repair computes). Used to
/// inspect block layout and to re-read a punched file.
fn recover_sst(
    path: std::path::PathBuf,
    fs: &std::sync::Arc<dyn crate::fs::Fs>,
) -> crate::Result<crate::Table> {
    let checksum = crate::Checksum::from_raw(compute_table_checksum(&**fs, &path)?);
    let mut params = crate::table::RecoverParams::new(
        path,
        checksum,
        0,
        std::sync::Arc::clone(fs),
        crate::comparator::default_comparator(),
        std::sync::Arc::new(crate::cache::Cache::with_capacity_bytes(1 << 20)),
    );
    params.descriptor_table = Some(std::sync::Arc::new(
        crate::descriptor_table::DescriptorTable::new(8),
    ));
    crate::Table::recover(params)
}

/// A tight-space-PUNCHED SST records its restriction bound only in the manifest.
/// When manifest repair rebuilds without that bound, the punched table would open
/// UNRESTRICTED and later reads would traverse its zero-reading (punched) blocks
/// and fail. Compaction records the exact bound in a `.restrict-bound` sidecar
/// beside the SST (without touching the SST). Repair reads the sidecar and — after
/// confirming the prefix is really punched — restricts to the EXACT bound, so a
/// MID-BLOCK boundary recovers with zero loss of the block's live suffix (#60) and
/// zero resurrection of its consumed prefix. Probes every key: served IFF key >=
/// exact bound. Uses `MemFs` for a byte-precise punch.
#[test]
fn repair_restricts_a_tight_space_punched_table() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    // An SST with several small data blocks so a prefix can be punched.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..256u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // A restriction bound chosen to fall MID-BLOCK: `k00130` is a real key, and
    // its straddling block also holds keys below it (the consumed prefix repair
    // must hide) and at/above it (the live suffix repair must keep).
    let bound = b"k00130".to_vec();
    {
        let table = recover_sst(sst.clone(), &fs)?;

        // Publish the exact bound to the sidecar (what tight-space compaction does
        // before punching), then punch the consumed prefix. `punch_offset_for`
        // returns the offset of the block that STRADDLES the bound, so `[0, offset)`
        // is the whole blocks strictly below it; the straddling block (holding both
        // the sub-bound consumed keys and the live suffix) survives. The
        // served-iff-key>=bound probe below proves the mid-block split is exact.
        crate::restrict_bound::write(&*fs, &sst, None, 0, &bound, crate::fs::SyncMode::Normal)?;
        let punch_offset = table.punch_offset_for(&bound)?;
        memfs.punch_hole(&sst, 0, punch_offset)?;
    }

    // Repair rebuilds the manifest, recovering the punched table RESTRICTED to the
    // EXACT bound read from the sidecar.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the punched table is recovered restricted: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    // Reopen and probe EVERY key: served IFF key >= exact bound. The lower half
    // (no key below the bound served) is the no-resurrection guard; the upper half
    // (every key at/above the bound served, INCLUDING the straddling block's live
    // suffix `[k00130, block_end)`) is the no-loss guard that #60 demands.
    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    for i in 0..256u32 {
        let key = format!("k{i:05}").into_bytes();
        let served = tree.get(&key, crate::MAX_SEQNO)?.is_some();
        assert_eq!(
            served,
            key.as_slice() >= bound.as_slice(),
            "key {key:?} served={served}; expected served == (key >= {bound:?}) \
             (a served key below the bound is resurrected; an unserved key at/above \
             it is lost)",
        );
    }
    Ok(())
}

/// A CLEAN manifest's committed restriction is the authority for a punched
/// table whose `.restrict-bound` sidecar is lost (the normal crash window the
/// manifest exists to cover). When repair is entered over one missing
/// unrelated file, the surviving restricted table must reopen at the
/// manifest's EXACT bound — falling back to punch geometry would restrict to
/// the straddling block's END key and silently discard that block's live
/// suffix (or set the table aside entirely on an irregular pattern).
#[test]
fn a_clean_manifest_restriction_survives_a_lost_sidecar() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::table::block_index::BlockIndex;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_manifest_bound")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };

    // A punched SST with a mid-block bound, published via sidecar; the first
    // repair rebuilds a manifest that commits the restriction.
    write_multiblock_sst(&sst, &fs)?;
    let bound;
    {
        let table = recover_sst(sst.clone(), &fs)?;
        // A bound STRICTLY inside its straddling block: if it coincided with
        // that block's END key, the punch-geometry fallback would derive the
        // very same bound and the fixture could not tell the two apart.
        bound = 'pick: {
            for i in 125..140u32 {
                let cand = format!("k{i:05}").into_bytes();
                let straddle_offset = table.punch_offset_for(&cand)?;
                for handle in table.block_index.iter() {
                    let handle = handle?;
                    if handle.offset().0 == straddle_offset
                        && handle.end_key().as_ref() > cand.as_slice()
                    {
                        break 'pick cand;
                    }
                }
            }
            panic!("a strictly-mid-block bound exists in the fixture");
        };
        crate::restrict_bound::write(&*fs, &sst, None, 0, &bound, crate::fs::SyncMode::Normal)?;
        let punch_offset = table.punch_offset_for(&bound)?;
        memfs.punch_hole(&sst, 0, punch_offset)?;
    }
    let report = config().repair()?;
    assert_eq!(report.recovered, 1, "fixture repair commits: {report:?}");

    // A second referenced table, so the follow-up repair runs over a CLEAN
    // manifest with one missing unrelated file.
    {
        let tree = config().open()?;
        tree.insert(b"zzz", b"v", 1000);
        tree.flush_active_memtable(0)?;
    }

    // The crash window: the sidecar is gone, an unrelated table vanishes (a
    // table, not one of the empty files the folder keeps for tables to come).
    memfs.remove_file(&crate::restrict_bound::sidecar_path(&sst))?;
    let second = memfs
        .read_dir(&tables)?
        .into_iter()
        .find(|e| {
            !e.is_dir
                && e.file_name != "0"
                && e.file_name.parse::<u64>().is_ok()
                && memfs.metadata(&e.path).is_ok_and(|meta| meta.len > 0)
        })
        .map(|e| e.path)
        .ok_or_else(|| crate::Error::Unrecoverable)?;
    memfs.remove_file(&second)?;

    let report = config().repair()?;
    assert_eq!(
        report.recovered, 1,
        "the restricted survivor is kept at the manifest's bound: {report:?}",
    );

    // Served IFF key >= the manifest's EXACT bound: geometry fallback would
    // lose the straddling block's live suffix (keys at/just above the bound).
    let tree = config().open()?;
    for i in 0..256u32 {
        let key = format!("k{i:05}").into_bytes();
        let served = tree.get(&key, crate::MAX_SEQNO)?.is_some();
        assert_eq!(
            served,
            key.as_slice() >= bound.as_slice(),
            "key {key:?} served={served}; the manifest bound is exact — a \
             served key below it is resurrected, an unserved key at/above it \
             (the straddling block's live suffix) is lost to the geometry \
             fallback",
        );
    }
    Ok(())
}

/// The clean manifest is authoritative in the OTHER direction too: a table it
/// names WITHOUT a restriction is genuinely unrestricted (a lifted
/// restriction drops out of the committed set), so a `.restrict-bound`
/// sidecar surviving beside it is stale metadata. Honoring that sidecar would
/// reopen the healthy table restricted at a bound the tree no longer holds,
/// silently hiding its whole live prefix.
#[test]
fn a_stale_sidecar_cannot_restrict_a_table_the_manifest_calls_unrestricted() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_stale_sidecar")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), b"v", u64::from(i) + 1);
        }
        tree.flush_active_memtable(0)?;
        // A second referenced table, so losing it makes repair run over a
        // CLEAN manifest.
        tree.insert(b"zzz", b"v", 100);
        tree.flush_active_memtable(0)?;
    }

    // The stale leftover: a sidecar for a restriction the manifest does not
    // record (lifted, its sidecar never removed).
    let tables = root.join("tables");
    let sst = tables.join("0");
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k0004", crate::fs::SyncMode::Normal)?;
    memfs.remove_file(&tables.join("1"))?;

    let report = config().repair()?;
    assert_eq!(report.recovered, 1, "the healthy table is kept: {report:?}");

    // Every key still reads: the manifest says unrestricted, so the stale
    // sidecar's bound must not hide the prefix below it.
    let tree = config().open()?;
    for i in 0..8u32 {
        let key = format!("k{i:04}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_some(),
            "key {key:?} was hidden by a stale sidecar the manifest contradicts",
        );
    }
    Ok(())
}

/// With salvage ENABLED, an otherwise-healthy tight-space RESTRICTED SST (a valid
/// `.restrict-bound` sidecar, fully punch-backed) must be KEPT restricted, not
/// salvaged away. The salvage-gate block walk must start at the view's live data
/// start (`punch_offset`), not byte 0: walking the hole-punched `[0, punch)` prefix
/// reads zeroed block headers, reports them as corruption, and the restricted-table
/// safeguard then discards the healthy SST, dropping it from the manifest
/// precisely because salvage was enabled (#79).
#[test]
fn repair_with_salvage_keeps_a_healthy_restricted_punched_table() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    write_multiblock_sst(&sst, &fs)?;

    // A mid-block bound, published to the sidecar, with the whole prefix below it
    // punched: a legitimately restricted, otherwise-healthy view.
    let bound = b"k00130".to_vec();
    {
        let table = recover_sst(sst.clone(), &fs)?;
        crate::restrict_bound::write(&*fs, &sst, None, 0, &bound, crate::fs::SyncMode::Normal)?;
        let punch = table.punch_offset_for(&bound)?;
        memfs.punch_hole(&sst, 0, punch)?;
    }

    // Salvage ENABLED is the trigger: the salvage gate's block walk runs only here.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "a healthy restricted SST must be kept restricted even with salvage on: {report:?}",
    );
    assert_eq!(
        report.unreadable, 0,
        "the healthy restricted SST must NOT be dropped: {:?}",
        report.unreadable_files,
    );

    // Probe every key: served IFF key >= bound, so the restriction survived intact.
    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    for i in 0..256u32 {
        let key = format!("k{i:05}").into_bytes();
        let served = tree.get(&key, crate::MAX_SEQNO)?.is_some();
        assert_eq!(
            served,
            key.as_slice() >= bound.as_slice(),
            "key {key:?} served={served}; expected served == (key >= {bound:?})",
        );
    }
    Ok(())
}

/// Builds a multi-data-block SST under `fs` at `path` (keys `k00000..k00255`).
fn write_multiblock_sst(
    path: &std::path::Path,
    fs: &std::sync::Arc<dyn crate::fs::Fs>,
) -> crate::Result<()> {
    use crate::{InternalValue, ValueType};
    let mut w = crate::table::Writer::new(path.to_path_buf(), 0, 0, std::sync::Arc::clone(fs))?
        .use_data_block_size(128);
    for i in 0..256u32 {
        w.write(InternalValue::from_components(
            format!("k{i:05}").into_bytes(),
            format!("v{i}").into_bytes(),
            u64::from(i) + 1,
            ValueType::Value,
        ))?;
    }
    assert!(w.finish()?.is_some(), "the SST is non-empty");
    Ok(())
}

/// Builds a multi-block SST at `tables/0` under `memfs`, then punches its consumed
/// prefix `[0, punch(k00050))`, the on-disk state of a tight-space-PUNCHED SST.
/// The caller then publishes (or withholds / corrupts / mismatches) a
/// `.restrict-bound` sidecar to drive repair through each no-trustworthy-bound
/// path. Returns the SST path.
fn build_punched_prefix_sst(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    fs: &std::sync::Arc<dyn crate::fs::Fs>,
    tables: &std::path::Path,
) -> crate::Result<std::path::PathBuf> {
    use crate::fs::Fs;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, fs)?;
    let committed = recover_sst(sst.clone(), fs)?.punch_offset_for(b"k00050")?;
    memfs.punch_hole(&sst, 0, committed)?;
    Ok(sst)
}

/// Builds a multi-block SST at `tables/0`, then PARTIALLY punches its consumed
/// prefix `[0, punch(k00050))`: every prefix data block EXCEPT THE FIRST is
/// zeroed, modeling a punch-on-drop reclaim whose first `punch_hole` failed (the
/// reclaim logs and continues per block). The first block stays intact while
/// later prefix blocks read as zeros — the state a first-block-only punch probe
/// misreads as "unpunched". No sidecar is published. Returns the SST path.
fn build_partially_punched_prefix_sst(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    fs: &std::sync::Arc<dyn crate::fs::Fs>,
    tables: &std::path::Path,
) -> crate::Result<std::path::PathBuf> {
    use crate::fs::Fs;
    use crate::table::block_index::BlockIndex;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, fs)?;
    let table = recover_sst(sst.clone(), fs)?;
    let committed = table.punch_offset_for(b"k00050")?;
    let mut punched = 0u32;
    for handle in table.block_index.iter() {
        let handle = handle?;
        let off = handle.offset().0;
        if off > 0 && off < committed {
            memfs.punch_hole(&sst, off, u64::from(handle.size()))?;
            punched += 1;
        }
    }
    assert!(
        punched >= 2,
        "precondition: the consumed prefix spans several blocks past the first",
    );
    Ok(sst)
}

/// A PARTIALLY punched SST (intact first block, zeroed later prefix blocks)
/// with no trustworthy sidecar must be SET ASIDE under default repair
/// (resurrection off): the interleaved intact block is positive evidence that
/// `punch_hole` failed mid-reclaim, and then ANY readable block above the last
/// hole may equally be an intact-but-consumed block whose punch also failed —
/// no geometry bound can separate consumed from live, so restricting to one
/// would resurrect superseded rows. Only a CLEAN zeroed prefix (no intact
/// block below a zeroed one) supports the classical geometry bound.
#[test]
fn repair_sets_aside_a_partially_punched_sst_without_a_trustworthy_bound() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    build_partially_punched_prefix_sst(&memfs, &fs, &tables)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "an irregularly punched SST with no exact bound must be set aside, not \
         restricted to a guessed bound that resurrects consumed rows: {report:?}",
    );
    assert_eq!(report.unreadable, 1, "{:?}", report.unreadable_files);
    assert!(
        report
            .unreadable_files
            .first()
            .is_some_and(|(_, reason)| reason.contains("punch failures")),
        "the reason names the failed punches that made the bound unknowable: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// A replacement built of a partially punched table with resurrection on holds
/// the consumed rows of its intact first block. A repair without resurrection
/// that finds it beside its source, whose bound is lost, must not take it for
/// the fuller copy, with salvage or without.
#[test]
fn repair_does_not_take_a_replacement_for_a_partially_punched_source() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    for salvage in [true, false] {
        let memfs = Arc::new(MemFs::new());
        let fs: Arc<dyn Fs> = memfs.clone();
        let root = std::path::absolute("/db")?;
        let tables = root.join("tables");
        fs.create_dir_all(&tables)?;
        let sst = build_partially_punched_prefix_sst(&memfs, &fs, &tables)?;
        let replacement = super::repair_tmp_path(&sst);
        crate::salvage::salvage_sst(&sst, replacement.clone(), &fs)?;
        assert!(fs.exists(&replacement)?, "self-check: a replacement");

        let report = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(memfs.as_ref().clone())
        .repair_with_salvage(salvage)?;
        assert_eq!(report.recovered, 0, "salvage {salvage}: {report:?}");
        assert_eq!(report.unreadable, 1, "salvage {salvage}: {report:?}");
        assert!(!fs.exists(&replacement)?, "salvage {salvage}: {report:?}");
    }
    Ok(())
}

/// Zeroed data blocks the backend CANNOT attribute must fail closed, not
/// read as "unpunched". On a punch-capable mount whose `extent_contains_hole`
/// answers the trait-default `None`, a tight-space-punched SST that lost its
/// sidecar has zeroed runs that are indistinguishable from damage — but
/// treating them as "no punch" publishes the table UNRESTRICTED, and the
/// boundary block's rows below the committed restriction reappear. With
/// resurrection off the table is set aside; the resurrection repair (which
/// accepts re-exposure by contract) restricts past the zeroed region instead.
#[test]
fn repair_sets_aside_zeroed_blocks_the_backend_cannot_attribute() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    for allow_resurrection in [false, true] {
        let memfs = Arc::new(MemFs::new());
        // A punch-capable mount whose backend cannot attribute zeros to a
        // hole: `extent_contains_hole` answers the trait default `None`.
        memfs.set_hole_probe_supported(false);
        let fs: Arc<dyn Fs> = memfs.clone();
        let root = std::path::absolute("/db")?;
        let tables = root.join("tables");
        fs.create_dir_all(&tables)?;
        build_punched_prefix_sst(&memfs, &fs, &tables)?;

        let report = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs.clone())
        .repair_with_resurrection(true, allow_resurrection)?;
        if allow_resurrection {
            assert_eq!(
                report.recovered, 1,
                "the resurrection repair keeps the readable region, restricted \
                 past the unattributable zeros: {report:?}",
            );
        } else {
            assert_eq!(
                report.recovered, 0,
                "zeros the backend cannot attribute must never publish the \
                 table unrestricted (the punched prefix's sub-bound rows \
                 would reappear): {report:?}",
            );
            assert!(
                report
                    .unreadable_files
                    .first()
                    .is_some_and(|(_, reason)| reason.contains("cannot attribute")),
                "the reason names the unattributable zeros: {:?}",
                report.unreadable_files,
            );
        }
    }
    Ok(())
}

/// The RESURRECTION counterpart with salvage OFF: a partially punched SST
/// (intact first block, zeroed later prefix blocks, no sidecar) must be
/// restricted PAST the last zeroed block. Unrestricted, a read in the zeroed
/// region would error after a supposedly successful repair; a bound anchored at
/// the intact FIRST block would leave the zeroed blocks inside the served view
/// with the same effect.
#[test]
fn resurrection_restricts_a_partially_punched_sst_past_the_zeroed_blocks() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    build_partially_punched_prefix_sst(&memfs, &fs, &tables)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_resurrection(false, true)?;
    assert_eq!(report.recovered, 1, "{report:?}");
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    // A key in a ZEROED prefix block must miss CLEANLY: unrestricted (or
    // restricted only to the intact first block's key) this get would route to
    // a zeroed block and error, failing the test through the `?`.
    assert!(
        tree.get(b"k00020", crate::MAX_SEQNO)?.is_none(),
        "a key in a zeroed block must miss cleanly, not error",
    );
    // The intact first block is below the punched region: a single lower bound
    // cannot keep it while excluding the zeroed blocks above it, and its rows
    // are superseded by the committed output anyway.
    assert!(
        tree.get(b"k00000", crate::MAX_SEQNO)?.is_none(),
        "the intact-but-superseded first block must not be served",
    );
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the live suffix must be served",
    );
    Ok(())
}

/// The recovery-FAILURE counterpart: a partially punched, sidecar-less SST that
/// also fails whole-file recovery must be set aside, not block-salvaged into an
/// unrestricted output. The cheap pre-salvage probe reads only the FIRST bytes
/// and cannot see a punch that left the first block intact; the salvage walk's
/// dropped all-zero extents must catch it instead.
#[test]
fn repair_sets_aside_a_partially_punched_sidecarless_sst_that_fails_recovery() -> crate::Result<()>
{
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    build_partially_punched_prefix_sst(&memfs, &fs, &tables)?;

    // A PERSISTENT fault on the FIRST streaming read (the preliminary whole-file
    // hash) fails whole-file recovery and routes repair to the salvage arm; the
    // salvage itself (reading that source) runs unfaulted and WOULD
    // succeed, resurrecting the intact-but-superseded first block unrestricted.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "a partially punched sidecar-less SST that fails recovery is set aside, \
         not salvaged into an unrestricted output: {report:?}",
    );
    assert_eq!(report.unreadable, 1, "{:?}", report.unreadable_files);
    assert!(
        report
            .unreadable_files
            .first()
            .is_some_and(|(_, reason)| reason.contains("punched extents found during salvage")),
        "the reason names the punched extents the walk found: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// The recovery-FAILURE arm must fail closed on unattributable zeros too.
/// Its cheap pre-salvage probe reads the first bytes and asks whether they
/// carry a hole; on a punch-capable mount whose backend cannot answer, that
/// probe reports "not punched" and the arm proceeds — so the guard AFTER the
/// salvage walk, which sees every dropped all-zero extent, is what has to
/// catch it. Without that second line the replacement publishes
/// unrestricted, resurrecting the reclaimed prefix's superseded rows.
#[test]
fn a_recovery_failure_salvage_fails_closed_on_unattributable_zeros() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    // Punch-capable, but the hole probe cannot attribute: the pre-salvage
    // fast path is blind here by construction.
    memfs.set_hole_probe_supported(false);
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_unattributable_recovery_fail")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    build_punched_prefix_sst(&memfs, &fs, &tables)?;

    // A persistent fault on the first streaming read fails whole-file
    // recovery and routes the table to the recovery-failure salvage arm.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "an unattributable punched prefix must not salvage into an \
         unrestricted output: {report:?}",
    );
    assert_eq!(report.unreadable, 1, "{:?}", report.unreadable_files);
    assert!(
        report
            .unreadable_files
            .first()
            .is_some_and(|(_, reason)| reason.contains("punched extents found during salvage")),
        "the post-walk guard is what caught it: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// The punch-on-drop reclaim must leave a CLASSIFIABLE hole pattern when a
/// `punch_hole` call fails: punching top-down and STOPPING at the first
/// failure guarantees any failure (or crash) leaves intact blocks BELOW the
/// zeroed ones, the irregular signature default repair sets aside. A
/// bottom-up continue-past-failures order would leave intact-but-consumed
/// blocks ABOVE a clean zeroed prefix, indistinguishable from a live suffix,
/// so a sidecar-less repair would restrict to a bound that resurrects their
/// superseded rows.
#[test]
fn punch_failures_leave_a_classifiable_pattern() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let faultfs = FaultFs::new(memfs.as_ref().clone());
    let injector = faultfs.injector();
    let fs: Arc<dyn Fs> = Arc::new(faultfs);
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    // A prefix of three punch calls: one call covers a whole chunk of blocks.
    let mut w = crate::table::Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
    for i in 0..100_000u32 {
        w.write(InternalValue::from_components(
            format!("k{i:06}").into_bytes(),
            [b'v'; 120],
            u64::from(i) + 1,
            ValueType::Value,
        ))?;
    }
    assert!(w.finish()?.is_some(), "the SST is non-empty");

    // Arm a PERSISTENT punch fault that lets the first attempt through:
    // top-down with stop-on-first-failure this zeroes only the top chunk of
    // the consumed prefix and leaves everything below intact (an irregular,
    // classifiable pattern). Bottom-up with continue-past-failures it would
    // zero the LOWEST chunk and leave trailing consumed blocks that read as a
    // clean zeroed prefix plus a plausible live suffix.
    let table = recover_sst(sst, &fs)?;
    let committed = table.punch_offset_for(b"k075000")?;
    assert!(
        committed > 2 * crate::table::PUNCH_CHUNK,
        "precondition: the prefix takes three punch calls ({committed} bytes)",
    );
    table.mark_punch_on_drop(committed);
    injector.arm(FaultRule::new(FaultOp::PunchHole, Fault::Error(ErrorKind::Other)).skip(1));
    drop(table);
    injector.clear();

    // Default repair with NO sidecar must classify the pattern as an irregular
    // punch and set the table aside — never restrict to a bound that serves the
    // intact-but-consumed blocks the failed punches left behind.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "a punch-failure pattern must be set aside, not restricted to a bound \
         that resurrects the unpunched consumed blocks: {report:?}",
    );
    assert_eq!(report.unreadable, 1, "{:?}", report.unreadable_files);
    assert!(
        report
            .unreadable_files
            .first()
            .is_some_and(|(_, reason)| reason.contains("punch failures")),
        "{:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// A prefix that ends in the block straddling a chunk edge must still leave a
/// classifiable pattern when only its first punch call lands: that call must
/// zero whole blocks, so the intact consumed blocks below it read as the
/// irregular signature. A call cut at the chunk edge would zero only that
/// block's tail, leave no zeroed block at all, and the table would read as
/// unpunched with one damaged block: salvage would republish every consumed
/// row the failed calls left intact.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_punch_stopped_after_a_block_tail_stays_classifiable() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let faultfs = FaultFs::new(memfs.as_ref().clone());
    let injector = faultfs.injector();
    let fs: Arc<dyn Fs> = Arc::new(faultfs);
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    let mut w = crate::table::Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
    for i in 0..100_000u32 {
        w.write(InternalValue::from_components(
            format!("k{i:06}").into_bytes(),
            [b'v'; 120],
            u64::from(i) + 1,
            ValueType::Value,
        ))?;
    }
    assert!(w.finish()?.is_some(), "the SST is non-empty");

    let table = recover_sst(sst, &fs)?;
    // The prefix ends with the block that straddles the first chunk edge
    // strictly inside a block, so the top chunk holds only that block's tail.
    let chunk = crate::table::PUNCH_CHUNK;
    let mut committed = None;
    for handle in table.maintenance_index_walk() {
        let handle = handle?;
        let (start, end) = (
            handle.offset().0,
            handle.offset().0 + u64::from(handle.size()),
        );
        if (start / chunk + 1) * chunk < end {
            committed = Some(end);
            break;
        }
    }
    let committed = committed.expect("precondition: a block straddles a chunk edge");
    table.mark_punch_on_drop(committed);
    // Only the first call lands; every one below it fails.
    injector.arm(FaultRule::new(FaultOp::PunchHole, Fault::Error(ErrorKind::Other)).skip(1));
    drop(table);
    injector.clear();

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "a stopped punch must be set aside, not salvaged unrestricted: {report:?}",
    );
    assert!(
        report
            .unreadable_files
            .first()
            .is_some_and(|(_, reason)| reason.contains("punch failures")),
        "{:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// The resurrection flag is an INPUT to the run that reads the damaged file, not
/// a state machine spread across runs. On the same inputs, a resurrection repair
/// keeps an irregularly punched SST's readable region; the default repair, which
/// has no bound that separates consumed rows from live ones, drops the table and
/// REMOVES the file. Nothing is stashed for a later run to reconsider, so the
/// operator's choice is the flag they pass, never the order they ran things in.
#[test]
fn resurrection_keeps_an_irregularly_punched_table_the_default_repair_drops() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    // With resurrection: the readable region is kept.
    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    build_partially_punched_prefix_sst(&memfs, &fs, &tables)?;

    let kept = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_resurrection(true, true)?;
    assert_eq!(kept.recovered, 1, "{kept:?}");
    assert_eq!(kept.unreadable, 0, "{:?}", kept.unreadable_files);

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    assert!(
        tree.get(b"k00020", crate::MAX_SEQNO)?.is_none(),
        "a key in a zeroed block still misses cleanly",
    );
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the readable region is served under resurrection",
    );
    drop(tree);

    // Without it, on the same shape: the table is dropped and its file is gone.
    let memfs2 = Arc::new(MemFs::new());
    let fs2: Arc<dyn Fs> = memfs2.clone();
    let root2 = std::path::absolute("/db2")?;
    let tables2 = root2.join("tables");
    fs2.create_dir_all(&tables2)?;
    build_partially_punched_prefix_sst(&memfs2, &fs2, &tables2)?;

    let dropped = Config::new(
        &root2,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs2.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(dropped.recovered, 0, "{dropped:?}");
    assert_eq!(dropped.unreadable, 1, "{:?}", dropped.unreadable_files);
    assert!(
        !fs2.exists(&tables2.join("0"))?,
        "the dropped table's file is removed, not stashed",
    );
    Ok(())
}

/// The salvage-walk punch guard must scan the WHOLE surrendered extent, not
/// just its opening window: when the physical chain breaks, the walk can
/// surrender the entire remaining data tail as ONE dropped extent whose offset
/// is the first DAMAGED (nonzero) frame, leaving punched blocks further down
/// invisible to a 64-byte probe. With no sidecar and an intact first block,
/// both punch guards would then pass and the salvaged output would publish the
/// consumed records unrestricted, resurrecting superseded data.
#[test]
fn salvage_guard_finds_punched_blocks_deep_in_a_surrendered_extent() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;

    // Punch a MIDDLE data block (not the first), so the file's opening bytes
    // stay intact and the zeroed region sits deep inside the data section —
    // exactly the shape a surrendered tail hides from an opening-window probe.
    let table = recover_sst(sst.clone(), &fs)?;
    let mut handles = Vec::new();
    {
        use crate::table::block_index::BlockIndex;
        for handle in table.block_index.iter() {
            let handle = handle?;
            handles.push((handle.offset().0, handle.size()));
        }
    }
    assert!(handles.len() >= 4, "fixture needs several data blocks");
    let (Some(&(mid_off, mid_size)), Some(&(first_off, _))) =
        (handles.get(handles.len() / 2), handles.first())
    else {
        panic!("fixture has >= 4 data blocks, so both lookups resolve");
    };
    drop(table);
    memfs.punch_hole(&sst, mid_off, u64::from(mid_size))?;

    // The whole data section, surrendered as ONE extent starting at its first
    // byte (the shape `salvage_attempt` produces after a broken chain): the
    // opening window is intact data, the punched block is deeper in.
    let dropped = vec![crate::salvage::DroppedBlock {
        offset: first_off,
        section: b"data".to_vec(),
        reason: crate::salvage::DropReason::HeaderCorrupted("surrendered tail".to_owned()),
        key_range: None,
    }];
    assert!(
        super::dropped_data_extent_is_zeroed(&*fs, &sst, &dropped)?,
        "a punched block deeper inside the surrendered extent must be found",
    );

    // An unpunched source must still not false-positive.
    let clean = tables.join("1");
    write_multiblock_sst(&clean, &fs)?;
    assert!(
        !super::dropped_data_extent_is_zeroed(&*fs, &clean, &dropped)?,
        "an unpunched source must never be reported as punched",
    );

    // Nor may DESTROYED bytes: a block zeroed by corruption reads exactly like
    // a reclaimed one, and calling it a punch condemns an otherwise salvageable
    // table as bound-lost. The hole is what separates them.
    let destroyed = tables.join("2");
    write_multiblock_sst(&destroyed, &fs)?;
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut file = fs.open(
            &destroyed,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        file.seek(SeekFrom::Start(mid_off))?;
        file.write_all(&vec![0u8; mid_size as usize])?;
    }
    assert!(
        !super::dropped_data_extent_is_zeroed(&*fs, &destroyed, &dropped)?,
        "zeros WRITTEN over a block are damage, not reclamation",
    );
    Ok(())
}

/// The punch guard must be STRUCTURE-anchored, not length-anchored: a zero run
/// counts as punch evidence only when it ends where intact structure begins (a
/// decodable block header, the extent end, or the data-section end). SST
/// values are arbitrary bytes, so an ordinary unpunched table whose value
/// carries a header-sized run of zeros inside a surrendered extent must NOT be
/// classified as punched — under the default no-resurrection policy that
/// false positive rejects an otherwise usable salvage as bound-lost.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn salvage_guard_ignores_zero_filled_values_inside_a_surrendered_extent() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    // An UNPUNCHED table whose values embed zero runs longer than a block
    // header, framed mid-payload by non-zero bytes on both sides.
    let mut w =
        crate::table::Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
    for i in 0..32u32 {
        let mut value = vec![b'x'; 8];
        value.extend_from_slice(&[0u8; 64]);
        value.extend_from_slice(b"tail");
        w.write(InternalValue::from_components(
            format!("k{i:05}").into_bytes(),
            value,
            u64::from(i) + 1,
            ValueType::Value,
        ))?;
    }
    assert!(w.finish()?.is_some(), "the SST is non-empty");

    // Self-check the fixture: the raw data region really does contain a zero
    // run at least MIN_RUN long (no compression swallowed it), so a
    // length-anchored guard WOULD have fired here.
    {
        let file = fs.open(&sst, &crate::fs::FsOpenOptions::new().read(true))?;
        let len = crate::fs::FsFile::metadata(&*file)?.len;
        let bytes = crate::file::read_exact(&*file, 0, usize::try_from(len).unwrap_or(0))?;
        let min_run = crate::table::block::Header::MIN_LEN;
        let has_run = bytes.windows(min_run).any(|w| w.iter().all(|&b| b == 0));
        assert!(has_run, "fixture must embed a header-sized zero run");
    }

    // The whole data section surrendered as one extent from its first byte.
    let table = recover_sst(sst.clone(), &fs)?;
    let first_off = {
        use crate::table::block_index::BlockIndex;
        let mut it = table.block_index.iter();
        it.next().expect("at least one block")?.offset().0
    };
    drop(table);
    let dropped = vec![crate::salvage::DroppedBlock {
        offset: first_off,
        section: b"data".to_vec(),
        reason: crate::salvage::DropReason::HeaderCorrupted("surrendered tail".to_owned()),
        key_range: None,
    }];
    assert!(
        !super::dropped_data_extent_is_zeroed(&*fs, &sst, &dropped)?,
        "a zero-filled value inside the surrendered extent is not punch evidence",
    );
    Ok(())
}

/// A repair that commits its manifest and then fails to remove the superseded
/// originals leaves BOTH the originals and the replacements on disk. The retry
/// must not rebuild from all of them: it would salvage the damaged blob again,
/// rewrite the original SST again, and keep the previous rewrite too, so one
/// history would enter L0 twice — and duplicated merge operands are applied
/// twice on read. The committed manifest is the authority on which files are
/// superseded, so the retry finishes that cleanup before scanning.
#[test]
fn repair_retry_after_a_failed_cleanup_does_not_duplicate_the_history() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };

    // The manifest commits, then removing the superseded originals fails.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("blobs"),
    );
    assert!(
        config(Arc::new(fault)).repair().is_err(),
        "the post-commit cleanup failure must propagate",
    );

    // The retry, on a healthy filesystem, finishes that cleanup and rebuilds
    // from what the committed manifest actually names.
    let report = config(memfs.clone()).repair()?;
    assert_eq!(
        report.recovered, 1,
        "one table, not the original beside its own rewrite: {report:?}",
    );

    let tree = match config(memfs).open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    assert_eq!(
        tree.index.current_version().iter_tables().count(),
        1,
        "the rebuilt manifest holds one copy of the history",
    );
    Ok(())
}

/// L0 order decides which run answers first, so it must be derived from the
/// files, not from the order a directory scan happened to yield. Two tables can
/// carry the same highest sequence number — callers may reuse an explicit seqno
/// across separate flushed batches — and sorting by that alone leaves their
/// relative order to hash-map iteration. Ids are allocated in increasing order,
/// so the later table (higher id) is the newer one and belongs nearer the head.
#[test]
fn repair_orders_equal_seqno_tables_by_descending_id() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;

    // Six tables, all at the same highest seqno: enough that an arbitrary
    // iteration order is vanishingly unlikely to match id-descending by chance.
    for id in 0..6u64 {
        use crate::{InternalValue, ValueType};
        let path = tables.join(id.to_string());
        let mut w = crate::table::Writer::new(path, id, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            format!("k{id:04}").into_bytes(),
            b"v",
            7,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs);
    config.repair()?;

    let tree = config.open()?;
    let version = tree.current_version();
    let ids: Vec<_> = version.iter_tables().map(crate::Table::id).collect();
    assert_eq!(
        ids,
        vec![5, 4, 3, 2, 1, 0],
        "equal-seqno tables must be ordered newest-first by id, not by scan order",
    );
    Ok(())
}

/// A table's highest seqno is not a recency signal at all: callers may assign
/// seqnos explicitly, so an older table can top out above a newer one on an
/// unrelated key. Ordering L0 by it then puts the older table nearer the head
/// and repair serves the superseded value for every key the two share.
#[test]
fn repair_orders_l0_by_table_recency_not_by_maximum_seqno() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;

    // The OLDER table (id 0) carries a high maximum seqno from an unrelated
    // key; the NEWER one (id 1) tops out lower. Both hold `k` at seqno 10 with
    // different values — the newer table's value is what the tree must serve.
    for (id, other_seqno, value) in [(0u64, 100u64, "stale"), (1, 50, "fresh")] {
        let mut w = crate::table::Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k",
            value.as_bytes(),
            10,
            ValueType::Value,
        ))?;
        // Keys ascend within an SST, so the unrelated key sorts after `k`.
        w.write(InternalValue::from_components(
            b"unrelated",
            b"v",
            other_seqno,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs);
    config.repair()?;

    let tree = config.open()?;
    assert_eq!(
        tree.get(b"k", crate::SeqNo::MAX)?.as_deref(),
        Some(b"fresh".as_slice()),
        "the later table's value must win: a maximum seqno drawn from an \
         unrelated key says nothing about which table is newer",
    );
    Ok(())
}

/// Delegates to `MemFs` but hands directory entries back in a FIXED order
/// (ascending by name, or descending), so a test can pin a scan's input order
/// instead of depending on the map iteration a backend happens to produce —
/// `MemFs` hashes its paths, so its own order varies between processes.
struct SortedDirFs(crate::fs::MemFs, bool);

impl crate::fs::Fs for SortedDirFs {
    fn open(
        &self,
        path: &std::path::Path,
        options: &crate::fs::FsOpenOptions,
    ) -> crate::io::Result<Box<dyn crate::fs::FsFile>> {
        self.0.open(path, options)
    }
    fn remove_file(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.0.remove_file(path)
    }
    fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> crate::io::Result<()> {
        self.0.rename(from, to)
    }
    fn create_dir_all(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.0.create_dir_all(path)
    }
    fn remove_dir_all(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.0.remove_dir_all(path)
    }
    fn sync_directory(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.0.sync_directory(path)
    }
    /// The whole point: the scan sees the entries in a pinned order.
    fn read_dir(&self, path: &std::path::Path) -> crate::io::Result<Vec<crate::fs::FsDirEntry>> {
        let mut entries = self.0.read_dir(path)?;
        entries.sort_by(|a, b| a.file_name.cmp(&b.file_name));
        if self.1 {
            entries.reverse();
        }
        Ok(entries)
    }
    fn metadata(&self, path: &std::path::Path) -> crate::io::Result<crate::fs::FsMetadata> {
        self.0.metadata(path)
    }
    fn exists(&self, path: &std::path::Path) -> crate::io::Result<bool> {
        self.0.exists(path)
    }
    fn capabilities(&self, path: &std::path::Path) -> crate::fs::FsCapabilities {
        self.0.capabilities(path)
    }
    fn punch_hole(&self, path: &std::path::Path, offset: u64, len: u64) -> crate::io::Result<()> {
        self.0.punch_hole(path, offset, len)
    }
    fn allocated_size(&self, path: &std::path::Path) -> crate::io::Result<Option<u64>> {
        self.0.allocated_size(path)
    }
    fn extent_is_hole(
        &self,
        path: &std::path::Path,
        offset: u64,
        len: u64,
    ) -> crate::io::Result<Option<bool>> {
        self.0.extent_is_hole(path, offset, len)
    }
}

/// An INCONCLUSIVE alias probe must abort the repair, never authorize a
/// deletion: `false` from `same_file` is what lets `record_best` queue a
/// "distinct duplicate" for post-commit removal, and if the two spellings
/// were in fact aliases of one directory entry, that removal unlinks the
/// exact file the rebuilt manifest retained. (The old `bool` contract could
/// not even EXPRESS a probe failure — a canonicalization error was silently
/// reported as "distinct" — so this pins the fallible contract end-to-end.)
#[test]
fn repair_aborts_when_the_alias_probe_is_inconclusive() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    // A host that refuses the alias probe, the way a transient fault refuses
    // `canonicalize`.
    let fault = crate::fs::FaultFs::new(MemFs::new());
    fault.injector().arm(crate::fs::FaultRule::new(
        crate::fs::FaultOp::SameFile,
        crate::fs::Fault::Error(crate::io::ErrorKind::Interrupted),
    ));
    let fs: Arc<dyn Fs> = Arc::new(fault);
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // Two spellings of one id: the duplicate decision needs the alias probe.
    for name in ["1", "01"] {
        let mut w = crate::table::Writer::new(tables.join(name), 1, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"v".to_vec(),
            5,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs)
    .repair();
    assert!(
        result.is_err(),
        "an inconclusive alias probe must abort the repair instead of \
         authorizing the duplicate's deletion: {:?}",
        result.map(|r| r.recovered),
    );
    Ok(())
}

/// A kernel-backed backend's alias probe PROPAGATES a canonicalization
/// failure instead of reporting "distinct": the caller's `false` authorizes
/// deleting the "duplicate", which may be the kept file's own alias.
#[test]
fn std_fs_same_file_propagates_a_probe_failure() {
    use crate::fs::Fs;
    let missing_a = std::path::Path::new("/nonexistent-probe-a");
    let missing_b = std::path::Path::new("/nonexistent-probe-b");
    assert!(
        StdFs.same_file(missing_a, missing_b).is_err(),
        "a canonicalization failure must surface, never read as distinct",
    );
}

/// Two spellings of one id (`1` and `01`) can hold different content, so which
/// one survives decides what the rebuilt tree contains. Directory iteration
/// order must not be that decision: the writer's own `{id}` spelling is the
/// canonical file and always wins, as the blob-file scan already guarantees.
/// Both iteration orders are exercised, since a backend's is arbitrary.
#[test]
fn repair_prefers_the_canonical_spelling_of_a_duplicated_id() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    for reversed in [false, true] {
        let fs: Arc<dyn Fs> = Arc::new(SortedDirFs(MemFs::new(), reversed));
        let root = std::path::absolute("/db")?;
        let tables = root.join("tables");
        fs.create_dir_all(&tables)?;

        // Both files carry table id 1 and are structurally complete; only their
        // contents (and names) differ.
        for (name, key) in [("1", "canonical"), ("01", "alternate")] {
            use crate::{InternalValue, ValueType};
            let mut w = crate::table::Writer::new(tables.join(name), 1, 0, Arc::clone(&fs))?;
            w.write(InternalValue::from_components(
                key.as_bytes(),
                b"v",
                5,
                ValueType::Value,
            ))?;
            assert!(w.finish()?.is_some(), "the SST is non-empty");
        }

        let config = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&fs));
        config.repair()?;

        let tree = config.open()?;
        assert!(
            tree.get(b"canonical", crate::SeqNo::MAX)?.is_some(),
            "the canonical `{{id}}` spelling must survive (reversed: {reversed})",
        );
        assert!(
            tree.get(b"alternate", crate::SeqNo::MAX)?.is_none(),
            "the alternate spelling must not displace it (reversed: {reversed})",
        );
    }
    Ok(())
}

/// The punch evidence is a hole CONTAINED IN the zeroed run itself — never a
/// file-wide allocation total (which attributes nothing, and runs below the
/// file length on a transparently compressing filesystem anyway). A run
/// destroyed by a WRITE of zeros carries no hole and is damage; the same
/// zeros with a hole inside the run are a proven reclaim — that hole covers
/// only part of the run on purpose, because a real `punch_hole` of an
/// unaligned block extent deallocates just the wholly-contained pages and
/// leaves the zero-filled edges allocated, so demanding the whole run (or
/// each block) be a hole would reject every genuine punch.
#[test]
fn repair_requires_a_hole_inside_the_zeroed_run() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let build = |memfs: &Arc<MemFs>| -> crate::Result<(std::path::PathBuf, u64)> {
        let fs: Arc<dyn Fs> = memfs.clone();
        let root = std::path::absolute("/db")?;
        let tables = root.join("tables");
        fs.create_dir_all(&tables)?;
        let sst = tables.join("0");
        write_multiblock_sst(&sst, &fs)?;
        let first_block_end = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00050")?;
        assert!(first_block_end > 0, "the fixture has a leading block");
        // Zero the leading block by a WRITE — the shape both damage and a
        // punch read back as.
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = fs.open(
                &sst,
                &crate::fs::FsOpenOptions::new().read(true).write(true),
            )?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&vec![0u8; usize::try_from(first_block_end).unwrap_or(0)])?;
        }
        Ok((sst, first_block_end))
    };
    let repair = |memfs: Arc<MemFs>| -> crate::Result<super::RepairReport> {
        Config::new(
            std::path::absolute("/db")?,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs)
        .repair()
    };

    // No hole anywhere: the zeros are damage, never a punch.
    let memfs = Arc::new(MemFs::new());
    build(&memfs)?;
    let report = repair(memfs)?;
    assert_eq!(
        report.recovered, 0,
        "a zeroed run with no hole inside it is damage: {report:?}",
    );

    // A hole inside the run — covering only a slice of it, like a real
    // unaligned punch — proves the reclaim, and the table recovers restricted
    // instead of being condemned.
    let memfs = Arc::new(MemFs::new());
    let (sst, first_block_end) = build(&memfs)?;
    memfs.punch_hole(&sst, first_block_end / 2, 8)?;
    let report = repair(memfs)?;
    assert_eq!(
        report.recovered, 1,
        "a hole contained in the zeroed run proves the punch: {report:?}",
    );
    Ok(())
}

/// A fresh id must not be one an orphaned `.restrict-bound` sidecar already
/// names: publishing an UNRESTRICTED rewrite under that id makes a later
/// manifest-loss repair match the stale sidecar by id and restrict the
/// replacement at an unrelated bound, silently dropping its prefix. The
/// repair sweeps such orphans post-commit — an unremovable one fails the
/// run — but the fresh-id guard keeps even the torn commit-then-failed-sweep
/// state collision-free.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_does_not_publish_a_rewrite_under_an_id_a_sidecar_names() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let kv = || Some(KvSeparationOptions::default().separation_threshold(16));

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(kv())
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // A corrupt blob frame forces the referencing table through the handle
    // rewrite, which publishes its copy under a fresh id.
    let blob_path = memfs
        .read_dir(&root.join(crate::file::BLOBS_FOLDER))?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    {
        use std::io::{Seek, SeekFrom, Write};
        let last = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
            .last()
            .expect("a last frame")?;
        let flip_at = last.frame_end - 8;
        let mut file = fs_dyn.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }

    // An ORPHANED sidecar for table 1 — the id the rewrite would take next.
    let tables = root.join("tables");
    crate::restrict_bound::write(
        &*fs_dyn,
        &tables.join("1"),
        None,
        1,
        b"k0004",
        crate::fs::SyncMode::Normal,
    )?;
    remove_manifest(&*memfs, &root)?;

    // The stale sidecar cannot be cleaned up: the id must not be handed out
    // in the first place, AND the repair must fail rather than succeed over
    // an orphan the next open's unconditional sweep would refuse to remove
    // (a success followed by an open failure on the same file).
    let fault = crate::fs::FaultFs::new((*memfs).clone());
    fault.injector().arm(
        crate::fs::FaultRule::new(
            crate::fs::FaultOp::RemoveFile,
            crate::fs::Fault::Error(crate::io::ErrorKind::PermissionDenied),
        )
        .on_path("restrict-bound"),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(kv())
    .repair();
    assert!(
        result.is_err(),
        "an unremovable orphaned sidecar fails the repair; left in place the \
         next open's sweep would hit the same refused unlink: {:?}",
        result.map(|r| r.recovered),
    );

    // The manifest may already be durable when the post-commit sweep fails,
    // so even that torn state stays collision-free: whatever id the rewrite
    // took, no surviving sidecar may name it — a later repair would restrict
    // that table at a bound belonging to another file.
    // A published table holds bytes; the empty files the folder keeps for
    // tables to come hold none.
    let published: Vec<_> = memfs
        .read_dir(&tables)?
        .into_iter()
        .filter(|e| {
            e.file_name.parse::<crate::TableId>().is_ok()
                && memfs.metadata(&e.path).is_ok_and(|meta| meta.len > 0)
        })
        .map(|e| e.file_name)
        .collect();
    for e in memfs.read_dir(&tables)? {
        let Some(id) = e.file_name.strip_suffix(".restrict-bound") else {
            continue;
        };
        assert!(
            !published.iter().any(|name| name == id),
            "table {id} is published while a stale sidecar names it: a later \
             repair would restrict it at an unrelated bound",
        );
    }
    Ok(())
}

/// Zeros alone are not a reclaim. With no trustworthy sidecar, repair reads a
/// clean zeroed prefix as the mark of a completed punch and restricts the table
/// past it — but corruption that zeroes the leading data block leaves exactly
/// that shape, and then the destroyed block AND the sub-bound rows of the first
/// readable block are dropped while repair reports the table recovered. A punch
/// leaves a physical hole, so the classifier must see one.
#[test]
fn repair_does_not_read_a_zeroed_leading_block_as_a_reclaim() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;

    // Overwrite the first data block with zeros — no hole is punched, so the
    // file stays fully allocated. No sidecar: nothing ever committed a
    // restriction for this table.
    let first_block_end = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00050")?;
    assert!(first_block_end > 0, "the fixture has a leading block");
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut file = fs.open(
            &sst,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&vec![0u8; usize::try_from(first_block_end).unwrap_or(0)])?;
    }
    assert_eq!(
        fs.allocated_size(&sst)?,
        Some(
            crate::fs::FsFile::metadata(
                &*fs.open(&sst, &crate::fs::FsOpenOptions::new().read(true))?
            )?
            .len
        ),
        "the fixture must be fully allocated: zeros written, not punched",
    );

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs);
    let report = config.repair()?;
    assert_eq!(
        report.recovered, 0,
        "a table whose leading block was DESTROYED must not be published as a \
         restricted view of its own suffix: {report:?}",
    );
    Ok(())
}

/// A committed restriction does not make every zero region a reclaimed one.
/// The prefix punch runs highest-block-first and stops at its first failure, so
/// a failure on the very first call leaves the table with NO hole at all — and
/// then a later live block zeroed by corruption is the first gap the walk
/// meets. Taking that gap as the frontier would skip the destroyed data and
/// report the file clean, so the frontier must come from the table's own index
/// (where the sidecar's bound actually falls), never from the first zeros.
#[test]
fn verify_sst_file_bounds_the_skip_by_the_index_not_by_the_first_zeros() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, SyncMode};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;

    // A committed restriction low in the key space, and NO punch (the first
    // punch_hole failed). A live block WELL ABOVE the bound is then destroyed.
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00010", SyncMode::Normal)?;
    let bound_offset = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00010")?;
    let far_above = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00200")?;
    assert!(
        far_above > bound_offset,
        "the destroyed block sits above the restriction's frontier",
    );
    memfs.punch_hole(&sst, bound_offset, far_above - bound_offset)?;

    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        !report.is_ok(),
        "destruction above the restriction frontier must be reported, not \
         mistaken for the reclaimed prefix: errors {:?}, warnings {:?}",
        report.errors,
        report.warnings,
    );
    Ok(())
}

/// A sidecar only attests the restriction of the table it names. Standalone
/// verification has no caller-supplied id, but the SST's own file name carries
/// one — a checksum-valid sidecar recorded for a DIFFERENT id (copied, stale)
/// must not silence a zeroed leading block, or destruction reads as reclaim and
/// the file is pronounced healthy.
#[test]
fn verify_sst_file_rejects_a_sidecar_naming_another_table() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, SyncMode};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;

    // A sidecar for a DIFFERENT table id beside table 0, and a first data block
    // destroyed by corruption (not a reclaim — nothing committed a restriction
    // for this file).
    crate::restrict_bound::write(&*fs, &sst, None, 7, b"k00050", SyncMode::Normal)?;
    let punch = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00050")?;
    assert!(punch > 0, "the fixture has a leading block to destroy");
    memfs.punch_hole(&sst, 0, punch)?;

    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        !report.is_ok(),
        "a foreign sidecar must not let the zeroed prefix pass as reclaimed: \
         errors {:?}, warnings {:?}",
        report.errors,
        report.warnings,
    );
    Ok(())
}

/// The standalone out-of-band verify must not condemn a healthy restricted
/// punched SST: with a valid colocated sidecar attesting the committed
/// restriction, the leading zeroed (punched) region is the reclaimed prefix
/// and the walk starts at the live frontier, verifying the suffix clean.
/// WITHOUT the sidecar the zeros stay part of the walk and flag loudly:
/// zeroed-out data on an unrestricted table is destruction, not reclaim.
#[test]
fn verify_sst_file_skips_a_punched_prefix_within_a_read_budget() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs, SyncMode};
    use crate::io::ErrorKind;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    {
        use crate::{InternalValue, ValueType};
        let mut w =
            crate::table::Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(256);
        for i in 0..4096u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                vec![b'v'; 32],
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k04000", SyncMode::Normal)?;
    let punch = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k04000")?;
    assert!(
        punch > 100_000,
        "the fixture has a sizable reclaimed prefix"
    );
    memfs.punch_hole(&sst, 0, punch)?;

    // The reclaimed prefix must be crossed in bulk reads, not one per byte: a
    // production prefix is gigabytes, where a per-byte walk never finishes.
    // The budget errors the (N+1)-th positioned read, so exceeding it fails the
    // verification loudly instead of hanging the test.
    let budget = FaultFs::new((*memfs).clone());
    budget.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .skip(512),
    );
    let budget_fs: Arc<dyn Fs> = Arc::new(budget);
    let report = crate::verify::verify_sst_file_with_fs(&budget_fs, &sst);
    assert!(
        report.is_ok(),
        "crossing a {punch}-byte reclaimed prefix must stay well inside a \
         512-read budget: errors {:?}, warnings {:?}",
        report.errors,
        report.warnings,
    );
    Ok(())
}

#[test]
fn verify_sst_file_honors_a_restricted_punched_prefix() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, SyncMode};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00130", SyncMode::Normal)?;
    let punch = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00130")?;
    memfs.punch_hole(&sst, 0, punch)?;

    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        report.is_ok(),
        "a healthy restricted punched SST must verify clean through the \
         out-of-band walk: errors {:?}, warnings {:?}",
        report.errors,
        report.warnings,
    );
    assert!(
        report.blocks_scanned > 0,
        "the live suffix must actually be walked: {report:?}",
    );

    // Without the attesting sidecar the zeroed region must flag loudly.
    crate::restrict_bound::remove(&*fs, &sst, SyncMode::Normal);
    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        !report.is_ok(),
        "leading zeros without a restriction sidecar are destroyed data and \
         must fail verification: {report:?}",
    );
    Ok(())
}

/// The restricted-verify frontier must be derived by walking FRAMES, not by
/// searching for zero runs. A live value whose bytes end in zeros is followed
/// by the next real block header, which a byte-run scan accepts as a punch
/// boundary — advancing the frontier past an intact block, so the verifier
/// skips it and any corruption inside it while still reporting OK.
#[test]
fn a_zero_tailed_value_does_not_move_the_restricted_verify_frontier() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, SyncMode};
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    // Every value ends in a long zero run — legal payload, and exactly what a
    // byte-run scan mistakes for reclaimed space.
    {
        let mut w =
            crate::table::Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..64u32 {
            let mut value = format!("v{i}").into_bytes();
            value.extend(std::iter::repeat_n(0u8, 64));
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                value,
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    // Baseline: no sidecar, so no frontier derivation runs at all.
    let baseline = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        baseline.is_ok(),
        "the unpunched file must verify clean: {baseline:?}",
    );

    // A committed restriction at the very first key. Nothing is punched, so
    // the derived frontier must stay at the data start and the verifier must
    // still walk exactly as many blocks as it did without the sidecar.
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00000", SyncMode::Normal)?;
    let restricted = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        restricted.is_ok(),
        "an unpunched file must verify clean under a restriction: {restricted:?}",
    );
    assert_eq!(
        restricted.blocks_scanned, baseline.blocks_scanned,
        "a zero-tailed value must not be mistaken for a punched extent: \
         the frontier would advance past live blocks and the verifier would \
         skip them (and any corruption inside them) while reporting OK",
    );
    Ok(())
}

/// A restriction reclaims a PREFIX, so only leading zeroed extents may move
/// the verify frontier. A live suffix block that was destroyed — zeroed by
/// damage rather than reclaimed — sits after real data, and treating it as
/// another punched extent would start verification past the loss and pronounce
/// the file healthy while skipping exactly the destroyed region.
#[test]
fn a_destroyed_suffix_block_does_not_move_the_restricted_verify_frontier() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, SyncMode};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;

    // A committed restriction whose punched prefix is genuine.
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00130", SyncMode::Normal)?;
    let punch = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00130")?;
    memfs.punch_hole(&sst, 0, punch)?;

    // Now zero a block INSIDE the live suffix, as damage would — one with
    // live blocks before it, so it is a genuine interior gap. (A block
    // destroyed immediately at the punch boundary merges into one continuous
    // zero region and is indistinguishable from a larger punch by geometry
    // alone; see the weak-spot note in docs/manifest-recovery.md.)
    let destroyed = recover_sst(sst.clone(), &fs)?
        .data_block_handles()
        .filter_map(Result::ok)
        .map(|keyed| *AsRef::<crate::table::BlockHandle>::as_ref(&keyed))
        .filter(|h| h.offset().0 >= punch)
        .nth(2)
        .ok_or(crate::Error::Unrecoverable)?;
    memfs.punch_hole(&sst, destroyed.offset().0, u64::from(destroyed.size()))?;

    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        !report.is_ok(),
        "a destroyed live block must be reported, not skipped as if it were \
         another reclaimed extent: {report:?}",
    );
    Ok(())
}

/// A read that lands in a hole-punched extent must say so. The rows are
/// permanently gone, and the two plausible alternatives are both wrong: a
/// checksum mismatch reads as "the bytes rotted" and invites a heal or scrub
/// that can never succeed, while reporting the key as merely absent would let
/// the lookup fall through to a superseded version in a lower level and
/// silently resurrect it. The zeros identify themselves at read time, so this
/// needs nothing recorded anywhere — which is what lets an in-place excision
/// survive a crash without a journal.
#[test]
fn a_read_into_a_punched_extent_reports_it_as_excised() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;

    let table = recover_sst(sst.clone(), &fs)?;
    let keyed = table
        .data_block_handles()
        .next()
        .transpose()?
        .ok_or(crate::Error::Unrecoverable)?;
    let first: &crate::table::BlockHandle = keyed.as_ref();
    memfs.punch_hole(&sst, first.offset().0, u64::from(first.size()))?;

    let Err(err) = table.load_data_block(first, &crate::table::util::LookupFd::default()) else {
        panic!("a punched block cannot load");
    };
    assert!(
        matches!(err, crate::Error::Excised { offset } if offset == first.offset().0),
        "a punched extent must be reported as excised, not as damaged bytes: {err:?}",
    );
    Ok(())
}

/// Two same-id copies living in DIFFERENT filesystem namespaces are distinct
/// files even when their paths spell the same string: canonicalizing both
/// through the host filesystem would call them aliases and skip removing
/// the loser, leaving a same-id leftover that a later reopen can resolve
/// against the kept copy's manifest checksum. The alias test must therefore
/// compare backend identity too: two backends that each CLAIM an identity
/// and disagree are provably distinct namespaces.
#[test]
fn same_physical_file_requires_a_shared_namespace() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, StdFs};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let real = dir.path().join("0");
    std::fs::write(&real, b"real bytes")?;

    let memfs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let stdfs: Arc<dyn Fs> = Arc::new(StdFs);
    // A MemFs file at the very path that also exists on the host filesystem.
    if let Some(parent) = real.parent() {
        memfs.create_dir_all(parent)?;
    }
    {
        use std::io::Write;
        let mut f = memfs.open(
            &real,
            &crate::fs::FsOpenOptions::new().write(true).create(true),
        )?;
        f.write_all(b"virtual bytes")?;
    }

    assert!(
        !super::same_physical_file(&*memfs, &real, &*stdfs, &real)?,
        "same path spelling in DIFFERENT namespaces is not an alias",
    );
    assert!(
        super::same_physical_file(&*stdfs, &real, &*stdfs, &real)?,
        "the same host path through one namespace IS an alias",
    );
    Ok(())
}

/// An INVALID blob file no recovered table references is left for the
/// post-commit sweep without a salvage attempt: the replacement would be
/// filtered out and deleted anyway, and under tight disk space the
/// pointless salvage can abort the whole repair with `StorageFull` — while
/// omitting the unreachable original yields a healthy tree.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_skips_salvaging_an_unreferenced_invalid_blob() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..4u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    // An ORPHAN blob (id 9, referenced by nothing) with a corrupt last
    // frame — the shape an interrupted compaction leaves behind.
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let orphan = blobs.join("9");
    {
        let mut w =
            crate::vlog::blob_file::writer::Writer::one_frame_each(orphan.clone(), 9, 0, &*fs_dyn)?;
        w.write(b"o1", 1, &[b'x'; 300])?;
        w.write(b"o2", 2, &[b'y'; 300])?;
        w.write(b"o3", 3, &[b'z'; 300])?;
        w.finish()?;
        let last = crate::vlog::BlobFileScanner::new(&orphan, &*fs_dyn, 0)?
            .collect::<crate::Result<Vec<_>>>()?
            .last()
            .expect("a last frame")
            .frame_end;
        let mut f = memfs.open(
            &orphan,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*f, last - 8, 1)?;
        f.seek(SeekFrom::Start(last - 8))?;
        f.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    // Any WRITE into a salvage temp proves a salvage was attempted — and
    // stands in for the tight-space abort it can cause.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::StorageFull))
            .on_path(".salvage-tmp"),
    );
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the healthy tree is recovered; the unreachable orphan is neither \
         salvaged nor fatal: {report:?}",
    );
    Ok(())
}

/// A backend WITHOUT an identity claim (`backend_id() == None`, the trait
/// default a custom `Fs` may keep): the SAME instance is one namespace and
/// its own alias probe decides, while two DIFFERENT such instances cannot be
/// proven distinct — and "distinct" authorizes deleting what may be an alias
/// of the kept file — so the verdict is inconclusive and aborts the repair.
#[test]
fn same_physical_file_fails_closed_without_a_backend_identity() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};

    /// A custom backend keeping the trait's default `backend_id` (`None`)
    /// but answering alias probes: two spellings alias iff their file names
    /// match case-insensitively.
    struct NoIdentityFs(MemFs);
    impl Fs for NoIdentityFs {
        fn open(
            &self,
            path: &std::path::Path,
            options: &crate::fs::FsOpenOptions,
        ) -> crate::io::Result<Box<dyn crate::fs::FsFile>> {
            self.0.open(path, options)
        }
        fn remove_file(&self, path: &std::path::Path) -> crate::io::Result<()> {
            self.0.remove_file(path)
        }
        fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> crate::io::Result<()> {
            self.0.rename(from, to)
        }
        fn create_dir_all(&self, path: &std::path::Path) -> crate::io::Result<()> {
            self.0.create_dir_all(path)
        }
        fn remove_dir_all(&self, path: &std::path::Path) -> crate::io::Result<()> {
            self.0.remove_dir_all(path)
        }
        fn sync_directory(&self, path: &std::path::Path) -> crate::io::Result<()> {
            self.0.sync_directory(path)
        }
        fn read_dir(
            &self,
            path: &std::path::Path,
        ) -> crate::io::Result<Vec<crate::fs::FsDirEntry>> {
            self.0.read_dir(path)
        }
        fn metadata(&self, path: &std::path::Path) -> crate::io::Result<crate::fs::FsMetadata> {
            self.0.metadata(path)
        }
        fn exists(&self, path: &std::path::Path) -> crate::io::Result<bool> {
            self.0.exists(path)
        }
        fn same_file(&self, a: &std::path::Path, b: &std::path::Path) -> crate::io::Result<bool> {
            Ok(a.to_string_lossy()
                .eq_ignore_ascii_case(&b.to_string_lossy()))
        }
    }

    let fs_one = NoIdentityFs(MemFs::new());
    let a = std::path::Path::new("/db/tables/AA");
    let b = std::path::Path::new("/db/tables/aa");

    // The SAME instance is one namespace: its own probe decides.
    assert!(
        super::same_physical_file(&fs_one, a, &fs_one, b)?,
        "one identity-less instance must still get to answer its own probe",
    );

    // Two DIFFERENT identity-less instances: inconclusive, never "distinct".
    let fs_two = NoIdentityFs(MemFs::new());
    assert!(
        super::same_physical_file(&fs_one, a, &fs_two, b).is_err(),
        "an unprovable identity must abort, not authorize a deletion",
    );
    Ok(())
}

/// Two DISTINCT virtual files whose path strings happen to canonicalize to
/// one host inode (a host symlink joins the directories) are still distinct:
/// alias resolution belongs to the BACKEND, and a virtual backend's path
/// strings are distinct files by construction. Resolving them through the
/// host would declare the pair aliases, skip removing the duplicate
/// loser, and let a later reopen resolve the leftover against the kept
/// copy's manifest checksum. Unix-only: the fixture needs an unprivileged
/// host symlink.
#[cfg(unix)]
#[test]
fn same_physical_file_ignores_host_symlinks_for_a_virtual_backend() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::Write;
    use std::sync::Arc;

    // Host: a real directory with a file, and a symlink to it, so the two
    // path spellings canonicalize to the SAME host inode.
    let dir = tempfile::tempdir()?;
    let real_dir = dir.path().join("x");
    std::fs::create_dir(&real_dir)?;
    std::fs::write(real_dir.join("0"), b"host bytes")?;
    let linked_dir = dir.path().join("y");
    std::os::unix::fs::symlink(&real_dir, &linked_dir)?;

    // Virtual backend: the SAME two path strings name two DISTINCT files.
    let memfs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let (real_path, linked_path) = (real_dir.join("0"), linked_dir.join("0"));
    for (path, bytes) in [
        (&real_path, b"first".as_slice()),
        (&linked_path, b"second".as_slice()),
    ] {
        if let Some(parent) = path.parent() {
            memfs.create_dir_all(parent)?;
        }
        let mut file = memfs.open(
            path,
            &crate::fs::FsOpenOptions::new().write(true).create(true),
        )?;
        file.write_all(bytes)?;
    }

    assert!(
        !super::same_physical_file(&*memfs, &real_path, &*memfs, &linked_path)?,
        "a host symlink must not alias two distinct virtual files",
    );
    Ok(())
}

/// A zero run INSIDE a live value must never move the frontier: the derive
/// anchors only on a run whose end is a VALIDATED block header (magic +
/// header checksum), so a value carrying `Header::MIN_LEN` zeros — perfectly
/// legal payload — cannot make the walk start mid-frame and condemn (or
/// silently skip part of) a healthy SST.
#[test]
fn verify_sst_file_ignores_zero_runs_inside_live_values() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, SyncMode};
    use crate::table::Writer;
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    // Values are long all-zero byte strings — legal payload that contains far
    // more than `Header::MIN_LEN` consecutive zeros. No punch anywhere.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                vec![0u8; 256],
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    // A sidecar makes the derive eligible: without it the derive short-circuits
    // and the zero runs could not move the frontier anyway.
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00010", SyncMode::Normal)?;

    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        report.is_ok(),
        "zero-filled VALUES are legal payload and must not move the frontier: \
         errors {:?}, warnings {:?}",
        report.errors,
        report.warnings,
    );
    assert!(
        report.blocks_scanned > 0,
        "every live block must still be walked: {report:?}",
    );
    Ok(())
}

/// The frontier derive must clear the LAST punched extent, not stop at the
/// first nonzero byte: the reclaim punches top-down and stops at its first
/// failure, so a partial reclaim leaves intact consumed blocks BELOW the holes
/// it did punch. Anchoring at the first nonzero byte would put those holes
/// back inside the walk and condemn a healthy sidecar-backed SST as corrupt.
#[test]
fn verify_sst_file_clears_partial_top_down_holes() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs, SyncMode};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00130", SyncMode::Normal)?;

    // A PARTIAL top-down reclaim: punch the consumed blocks nearest the bound
    // and leave the lowest ones intact (the shape a failed / crashed reclaim
    // leaves, since the pass stops at its first failure).
    let table = recover_sst(sst.clone(), &fs)?;
    let committed = table.punch_offset_for(b"k00130")?;
    let mut consumed = Vec::new();
    {
        use crate::table::block_index::BlockIndex;
        for handle in table.block_index.iter() {
            let handle = handle?;
            if handle.offset().0 < committed {
                consumed.push((handle.offset().0, handle.size()));
            }
        }
    }
    assert!(consumed.len() >= 3, "fixture needs several consumed blocks");
    drop(table);
    for &(off, size) in consumed.iter().skip(1) {
        memfs.punch_hole(&sst, off, u64::from(size))?;
    }

    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    assert!(
        report.is_ok(),
        "a partially reclaimed sidecar-backed SST must verify clean: errors \
         {:?}, warnings {:?}",
        report.errors,
        report.warnings,
    );
    assert!(
        report.blocks_scanned > 0,
        "the live suffix must still be walked: {report:?}",
    );
    Ok(())
}

/// A repair that fails before its manifest commits must leave the directory
/// EXACTLY as it found it, so the retry re-derives the same answer from the same
/// bytes. Faulting the replacement's creation proves it: the damaged source is
/// still at its own name, and the retry then salvages it normally.
#[test]
fn a_failed_repair_leaves_the_source_where_the_retry_finds_it() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;
    // Flip a payload byte of the first data block: the container, index and meta
    // stay intact, so recovery opens the table and only the block walk sees the
    // damage — the shape that routes the table through salvage.
    let offset = {
        use crate::table::block_index::BlockIndex;
        let table = recover_sst(sst.clone(), &fs)?;
        let Some(handle) = table.block_index.iter().next().transpose()? else {
            panic!("the fixture has data blocks");
        };
        handle.offset().0
    };
    {
        use crate::fs::FsOpenOptions;
        use std::io::{Read, Seek, SeekFrom, Write};
        let mut bytes = Vec::new();
        fs.open(&sst, &FsOpenOptions::new().read(true))?
            .read_to_end(&mut bytes)?;
        let flip = usize::try_from(offset).unwrap_or(0) + 16;
        if let Some(b) = bytes.get_mut(flip) {
            *b ^= 0xFF;
        }
        let mut f = fs.open(&sst, &FsOpenOptions::new().write(true))?;
        f.seek(SeekFrom::Start(0))?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }

    // Fault the replacement's creation: the run aborts with the source untouched.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Interrupted))
            .on_path(super::REPAIR_TMP_SUFFIX),
    );
    let failed = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true);
    assert!(
        failed.is_err(),
        "the faulted replacement write must surface"
    );
    assert!(
        fs.exists(&sst)?,
        "the source must still be where the retry scans for it",
    );

    // The retry (no fault) salvages it from those same bytes.
    let retry = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(retry.recovered, 1, "{retry:?}");
    assert_eq!(retry.salvaged, 1, "{retry:?}");
    Ok(())
}

/// The pre-salvage first-bytes guard's drop is flag-dependent too: a FULLY
/// punched, sidecar-less SST that fails whole-file recovery is dropped by the
/// default repair and kept by a resurrection repair reading the same bytes.
#[test]
fn resurrection_keeps_a_fully_punched_table_the_default_repair_drops() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    // Default repair: the fully punched source has no bound, so it is dropped
    // and its file removed.
    let dropped_fs = Arc::new(MemFs::new());
    let dropped_dyn: Arc<dyn Fs> = dropped_fs.clone();
    let dropped_root = std::path::absolute("/db-dropped")?;
    let dropped_tables = dropped_root.join("tables");
    dropped_dyn.create_dir_all(&dropped_tables)?;
    let dropped_sst = dropped_tables.join("0");
    write_multiblock_sst(&dropped_sst, &dropped_dyn)?;
    let punch = recover_sst(dropped_sst.clone(), &dropped_dyn)?.punch_offset_for(b"k00130")?;
    dropped_fs.punch_hole(&dropped_sst, 0, punch)?;

    let fault = FaultFs::new(dropped_fs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );
    let first = Config::new(
        &dropped_root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    assert_eq!(first.recovered, 0, "{first:?}");
    assert!(
        !dropped_dyn.exists(&dropped_sst)?,
        "the dropped table's file is removed, not stashed",
    );

    // Resurrection repair on the same shape: the readable region is kept.
    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;
    let punch = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00130")?;
    memfs.punch_hole(&sst, 0, punch)?;

    let second = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_resurrection(true, true)?;
    assert_eq!(second.recovered, 1, "{second:?}");

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the readable region is served under resurrection",
    );
    Ok(())
}

/// The recovery-failure arm's drop is flag-dependent too: a partially punched,
/// sidecar-less SST whose whole-file recovery also failed is dropped by the
/// default repair (and its file removed) and kept by a resurrection repair
/// reading the same shape.
#[test]
fn resurrection_keeps_a_punched_table_the_salvage_arm_would_drop() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    // One-shot read fault fails the whole-file hash → recovery-failure arm →
    // salvage detects the punched dropped extents → dropped (bound lost).
    let dropped_fs = Arc::new(MemFs::new());
    let dropped_dyn: Arc<dyn Fs> = dropped_fs.clone();
    let dropped_root = std::path::absolute("/db-dropped")?;
    let dropped_tables = dropped_root.join("tables");
    dropped_dyn.create_dir_all(&dropped_tables)?;
    build_partially_punched_prefix_sst(&dropped_fs, &dropped_dyn, &dropped_tables)?;

    let fault = FaultFs::new(dropped_fs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );
    let first = Config::new(
        &dropped_root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    assert_eq!(first.recovered, 0, "{first:?}");
    assert!(
        !dropped_dyn.exists(&dropped_tables.join("0"))?,
        "the dropped table's file is removed, not stashed",
    );

    // Resurrection repair on the same shape keeps the readable region.
    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    build_partially_punched_prefix_sst(&memfs, &fs, &tables)?;

    let second = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_resurrection(true, true)?;
    assert_eq!(second.recovered, 1, "{second:?}");

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the readable region is served under resurrection",
    );
    Ok(())
}

/// Writing the `.restrict-bound` sidecar must NEVER mutate the SST — that is the
/// point of a separate file: the manifest's whole-file checksum for the SST stays
/// valid across the write, so a crash between the sidecar write and the manifest
/// commit can never make a scrub see the SST as corrupt or a checkpoint hard-link
/// modified bytes under a stale digest (#64).
#[test]
fn writing_the_sidecar_does_not_mutate_the_sst() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::table::Writer;
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    // Absolute so the MemFs directory key matches what `Writer::new` writes (it
    // rewrites through `std::path::absolute`, prepending the drive on Windows).
    let base = std::path::absolute("/d")?;
    fs.create_dir_all(&base)?;
    let sst = base.join("0");
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let before = compute_table_checksum(&*fs, &sst)?;
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00030", crate::fs::SyncMode::Normal)?;
    let after = compute_table_checksum(&*fs, &sst)?;
    assert_eq!(
        before, after,
        "publishing the sidecar must leave the SST byte-identical",
    );
    Ok(())
}

/// A restricted, punched SST whose LIVE suffix is ALSO corrupt (a rare double
/// failure) is recovered, not stranded: salvage recovers the readable suffix
/// blocks (dropping the zeroed prefix and the corrupt straddling block), then the
/// result is reopened restricted to the recorded bound and its sidecar is
/// re-written, so the live suffix survives while nothing below the bound is
/// resurrected (#65). The corrupt straddling block's keys are the only casualty:
/// that is the price of the corruption, not of the restriction.
#[test]
fn repair_salvages_a_restricted_punched_sst_with_a_corrupt_suffix() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..256u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Record the bound, punch the consumed prefix, then CORRUPT the first live
    // (straddling) block so the restricted view's verify flags it for salvage.
    let bound = b"k00130".to_vec();
    let punch_offset = {
        let table = recover_sst(sst.clone(), &fs)?;
        crate::restrict_bound::write(&*fs, &sst, None, 0, &bound, crate::fs::SyncMode::Normal)?;
        let off = table.punch_offset_for(&bound)?;
        memfs.punch_hole(&sst, 0, off)?;
        off
    };
    {
        let mut f = fs.open(&sst, &FsOpenOptions::new().write(true))?;
        f.seek(SeekFrom::Start(punch_offset + 20))?;
        f.write_all(&[0xFFu8])?;
        f.sync_all()?;
    }

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the restricted SST's readable live suffix is salvaged, not stranded: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);
    // The salvaged replacement re-records its bound so a later manifest-loss
    // repair honors it (the fresh file is unpunched).
    assert!(
        crate::restrict_bound::exists(&*fs, &sst)?,
        "the salvaged restricted SST re-writes its `.restrict-bound` sidecar",
    );

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    // No sub-bound key is resurrected, whatever the corrupt block cost above it.
    for i in 0..130u32 {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_none(),
            "sub-bound key {} must never be resurrected",
            String::from_utf8_lossy(&key),
        );
    }
    // The live suffix well above the dropped straddling block survives.
    for i in [200u32, 255] {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_some(),
            "live suffix key {} must survive salvage",
            String::from_utf8_lossy(&key),
        );
    }
    Ok(())
}

/// Builds a punched, restricted SST at `tables/0` whose first LIVE (straddling)
/// block is corrupt, the shape that drives repair through salvage and forces it to
/// re-impose the restriction on the salvaged output. Returns the state-sharing
/// `MemFs` and the absolute root. The re-restriction-fault tests below arm a fault
/// on the sidecar write and assert the untouched source is what the retry finds.
#[cfg(feature = "std")]
fn build_restricted_corrupt_sst()
-> crate::Result<(std::sync::Arc<crate::fs::MemFs>, std::path::PathBuf)> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::table::Writer;
    use crate::{InternalValue, ValueType};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..256u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    let bound = b"k00130".to_vec();
    let punch_offset = {
        let table = recover_sst(sst.clone(), &fs)?;
        crate::restrict_bound::write(&*fs, &sst, None, 0, &bound, crate::fs::SyncMode::Normal)?;
        let off = table.punch_offset_for(&bound)?;
        memfs.punch_hole(&sst, 0, off)?;
        off
    };
    {
        let mut f = fs.open(&sst, &FsOpenOptions::new().write(true))?;
        f.seek(SeekFrom::Start(punch_offset + 20))?;
        f.write_all(&[0xFFu8])?;
        f.sync_all()?;
    }
    Ok((memfs, root))
}

/// A fault (of the given kind) on the RE-RESTRICTION sidecar write (the SECOND
/// `.restrict-bound` open; the first is repair reading the recorded bound) must
/// remove the half-finished replacement and propagate, never leave the
/// unpunched, sidecar-less copy in place: a later recovery would open THAT
/// unrestricted and resurrect the sub-bound rows. This must hold for a PERSISTENT
/// failure (ENOSPC-class) as well as a transient one, since the retry cannot
/// re-derive the bound from a fresh unpunched output.
#[cfg(feature = "std")]
fn assert_re_restriction_fault_leaves_the_source_alone(
    fault_kind: crate::io::ErrorKind,
) -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::{Config, SequenceNumberCounter};

    let (memfs, root) = build_restricted_corrupt_sst()?;
    let sst = root.join("tables").join("0");

    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(fault_kind))
            .on_path("restrict-bound")
            .skip(1)
            .once(),
    );

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true);
    assert!(
        matches!(&result, Err(crate::Error::Io(e)) if e.kind() == fault_kind),
        "the re-restriction fault must propagate, got {result:?}",
    );

    // The distinguishing evidence: no half-finished replacement survives. Left
    // behind, that unpunched sidecar-less copy is what a later run would adopt —
    // unrestricted, resurrecting exactly the rows the restriction hid.
    assert!(
        !memfs.exists(&super::repair_tmp_path(&sst))?,
        "the fault must remove the unrestrictable replacement",
    );
    assert!(
        memfs.exists(&sst)?,
        "the source is untouched at its table path, ready for the retry",
    );
    Ok(())
}

/// A TRANSIENT fault re-imposing the restriction on a salvaged output removes the
/// half-finished replacement and propagates for retry. The retry then recovers
/// the table restricted, with no sub-bound resurrection.
#[test]
fn repair_keeps_the_source_when_re_restriction_faults_transiently() -> crate::Result<()> {
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    assert_re_restriction_fault_leaves_the_source_alone(ErrorKind::Interrupted)?;

    // The retry (no fault) recovers the table restricted: no sub-bound resurrection.
    let (memfs, root) = build_restricted_corrupt_sst()?;
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the retry recovers the table: {report:?}"
    );
    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    assert!(
        tree.get(b"k00000", crate::MAX_SEQNO)?.is_none(),
        "no sub-bound key resurrects after the retry",
    );
    Ok(())
}

/// The PERSISTENT counterpart: an ENOSPC-class (non-transient) fault re-imposing
/// the restriction must ALSO remove the half-finished replacement, not only
/// transient ones. Recovery cannot re-derive the bound from a fresh unpunched
/// copy, so leaving it in place would let a retry install it UNRESTRICTED and
/// resurrect the sub-bound rows.
#[test]
fn repair_keeps_the_source_when_re_restriction_faults_persistently() -> crate::Result<()> {
    use crate::io::ErrorKind;

    assert_re_restriction_fault_leaves_the_source_alone(ErrorKind::Other)
}

/// A PUNCHED SST with no trustworthy bound (missing sidecar) that ALSO fails
/// whole-file recovery must be set aside, NOT block-salvaged into an unrestricted
/// output: recovery leaves no `Table` to derive a geometry bound from, and salvage
/// re-emits the straddling block's sub-bound rows with nothing to restrict them.
/// Fail closed on the ambiguity.
#[test]
fn repair_salvages_a_sidecarless_sst_whose_leading_bytes_were_destroyed() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..256u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Zeros WRITTEN over the leading bytes: no hole, so this is ordinary
    // corruption of an unpunched table, and its later blocks are still
    // recoverable.
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut file = fs.open(
            &sst,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&[0u8; 128])?;
    }

    // Whole-file recovery fails (as in the punched case), routing repair to the
    // salvage arm.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "destroyed leading bytes are not a lost punch bound: the readable blocks \
         must still be salvaged rather than the whole table set aside: {report:?}",
    );
    Ok(())
}

#[test]
fn repair_sets_aside_a_punched_sidecarless_sst_that_fails_recovery() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..256u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    // Punch the consumed prefix (zeroes block 0) WITHOUT recording a sidecar. The
    // tail (meta/index) stays intact, so block salvage still succeeds; only the
    // whole-file recovery is made to fail below.
    let punch_offset = recover_sst(sst.clone(), &fs)?.punch_offset_for(b"k00130")?;
    memfs.punch_hole(&sst, 0, punch_offset)?;

    // A PERSISTENT fault on the FIRST streaming read (the preliminary whole-file
    // hash) fails whole-file recovery and routes repair to the salvage arm, while
    // salvage (reading that source) and the punch probe run unfaulted. So
    // salvage WOULD succeed and, without the fail-closed guard, install the
    // unpunched output UNRESTRICTED, resurrecting the straddling block's sub-bound
    // rows. The guard sets it aside instead.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "a punched sidecar-less SST that fails recovery is set aside, not salvaged \
         into an unrestricted output: {report:?}",
    );
    assert_eq!(report.unreadable, 1, "{:?}", report.unreadable_files);
    assert!(
        report
            .unreadable_files
            .first()
            .is_some_and(|(_, reason)| reason.contains("no recoverable restriction bound")),
        "the reason names the unrecoverable punched bound: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// A swap that fails midway must PROPAGATE. The committed manifest already names
/// the replacement's content, so a source left in place under it is a tree whose
/// next open reads the damaged bytes against the manifest's checksum. Failing
/// here keeps the two outcomes intact: the retry finishes the swap from the same
/// committed manifest.
#[test]
fn commit_repair_tmp_propagates_a_failed_swap() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, SyncMode};
    use crate::io::ErrorKind;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    std::fs::write(&sst, b"damaged")?;
    let tmp = repair_tmp_path(&sst);
    std::fs::write(&tmp, b"replacement")?;

    let fs = FaultFs::new(StdFs);
    fs.injector().arm(FaultRule::new(
        FaultOp::Rename,
        Fault::Error(ErrorKind::Other),
    ));

    assert!(
        commit_repair_tmp(&fs, &tmp, &sst, SyncMode::Normal, false).is_err(),
        "a failed swap must not be swallowed",
    );
    assert!(
        fs.exists(&tmp)?,
        "the replacement stays where the retry finds it",
    );
    Ok(())
}

/// Asserts a punched SST at `tables/0` was recovered RESTRICTED to the exact
/// sidecar `bound` by default repair (resurrection off): the table joins the
/// manifest, nothing is set aside, and a key is served IFF it is at or above the
/// bound. Shared by the honor-the-bound tests (a valid sidecar the punch does not
/// fully back).
fn assert_recovered_restricted_to(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    root: &std::path::Path,
    bound: &[u8],
) -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let report = Config::new(
        root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the SST is recovered restricted to its bound, not set aside: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    let tree = Config::new(
        root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    for i in 0..256u32 {
        let key = format!("k{i:05}").into_bytes();
        let served = tree.get(&key, crate::MAX_SEQNO)?.is_some();
        assert_eq!(
            served,
            key.as_slice() >= bound,
            "key {key:?} served={served}; expected served == (key >= {bound:?})",
        );
    }
    Ok(())
}

/// A `.restrict-bound` sidecar whose bound reaches PAST the actually-punched
/// extent is not fully backed by the punch (an earlier slice punched `[0, B1)`
/// but a later, larger bound `B2 > B1` never committed, so `[B1, B2)` stays live).
/// With resurrection off, repair honors the recorded bound: it restricts to `B2`,
/// dropping the ambiguous prefix (including the live `[B1, B2)`) rather than
/// resurrecting the superseded sub-`B1` rows an unrestricted open would expose.
/// The live suffix above `B2` is always kept.
#[test]
fn repair_restricts_a_punched_sst_whose_sidecar_bound_overshoots_the_punch() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;

    // Punch `[0, punch(k00050))`, but publish a LARGER sidecar bound `k00130` (as
    // if a later slice's install never landed).
    let sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00130", crate::fs::SyncMode::Normal)?;

    assert_recovered_restricted_to(&memfs, &root, b"k00130")
}

/// A VALID `.restrict-bound` sidecar for this id over an UNPUNCHED SST denotes a
/// COMMITTED restriction whose punch had not yet run: tight-space writes the
/// sidecar STRICTLY AFTER the slice's version install commits, so an aborted
/// slice never leaves one. Repair honors the recorded bound, restricting to it
/// and dropping the prefix (the committed output covers it) rather than
/// resurrecting a superseded sub-bound row. The live suffix is kept.
#[test]
fn repair_honors_a_valid_sidecar_over_an_unpunched_sst() -> crate::Result<()> {
    let (memfs, root) = build_unpunched_sidecar_sst(b"k00130")?;
    assert_recovered_restricted_to(&memfs, &root, b"k00130")
}

/// Builds `tables/0`: a multi-block SST with a VALID `.restrict-bound` sidecar
/// for its own id at `bound`, but NO physical punch — the post-install /
/// pre-punch crash state. Returns the `MemFs` and its absolute root.
fn build_unpunched_sidecar_sst(
    bound: &[u8],
) -> crate::Result<(std::sync::Arc<crate::fs::MemFs>, std::path::PathBuf)> {
    use crate::fs::{Fs, MemFs};
    use crate::table::Writer;
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = tables.join("0");

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..256u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    crate::restrict_bound::write(&*fs, &sst, None, 0, bound, crate::fs::SyncMode::Normal)?;

    Ok((memfs, root))
}

/// A committed restriction is honored REGARDLESS of the resurrection flag. Because
/// a valid sidecar over an unpunched SST is provably committed (written strictly
/// after the install), enabling resurrection does NOT reopen the whole table: the
/// flag governs LOST tombstones / restrictions, and this restriction is neither
/// lost nor ambiguous. Repair still restricts to the recorded bound, so no
/// superseded sub-bound row is served. Under the pre-`commit-then-mark` ordering
/// the sidecar could outlive an uncommitted restriction, so resurrection kept the
/// whole table (serving `k00000`); this test pins the committed-honor behaviour.
#[test]
fn repair_with_resurrection_honors_a_committed_unpunched_sidecar() -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let (memfs, root) = build_unpunched_sidecar_sst(b"k00130")?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_resurrection(true, true)?;
    assert_eq!(
        report.recovered, 1,
        "the committed restriction is recovered restricted, not set aside: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    // The bound is honored even with resurrection ON: keys below it stay dropped,
    // the live suffix at/above it is served.
    assert!(
        tree.get(b"k00000", crate::MAX_SEQNO)?.is_none(),
        "a committed restriction must not be reopened whole by the resurrection flag",
    );
    assert!(
        tree.get(b"k00129", crate::MAX_SEQNO)?.is_none(),
        "the row just below the bound stays dropped",
    );
    assert!(
        tree.get(b"k00130", crate::MAX_SEQNO)?.is_some(),
        "the bound key is served",
    );
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the live suffix is served",
    );
    Ok(())
}

/// Asserts a punched SST at `tables/0` under `memfs` was recovered RESTRICTED by
/// default repair (resurrection off): the table joins the rebuilt manifest,
/// nothing is set aside, no key below the punch (a superseded prefix row) is
/// resurrected, and the live suffix survives. Shared by the no-exact-bound
/// punched-SST tests, which resolve the bound from the punch geometry. The build
/// helper punches `[0, punch(k00050))`, so the conservative derived bound sits at
/// or just above `k00050`.
fn assert_punched_sst_recovered_restricted(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    root: &std::path::Path,
) -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let report = Config::new(
        root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the punched SST is recovered restricted, not set aside: {report:?}",
    );
    assert_eq!(
        report.unreadable, 0,
        "nothing is set aside: {:?}",
        report.unreadable_files,
    );

    let tree = Config::new(
        root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    // No superseded prefix row (below the k00050 punch) is resurrected.
    for i in [0u32, 10, 49] {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_none(),
            "key {key:?} is below the punch and must NOT be resurrected",
        );
    }
    // The live suffix survives (the derived bound sits just above the punch, so
    // keys well above it are served).
    for i in [100u32, 200, 255] {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_some(),
            "live-suffix key {key:?} must be served",
        );
    }
    Ok(())
}

/// A restricted table's live `.restrict-bound` sidecar counts on BOTH
/// accounting surfaces: the checkpoint links and totals it, so
/// `storage_stats().used_bytes` must include it too, or the documented
/// `used_bytes == CheckpointInfo::total_bytes` invariant breaks exactly for
/// restricted trees.
#[test]
fn storage_stats_and_checkpoint_agree_on_a_restricted_tree() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;
    // A valid EXACT sidecar: the repair reopens the table restricted to it.
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00050", crate::fs::SyncMode::Normal)?;

    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    config().repair()?;
    let tree = config().open()?;
    let stats = tree.storage_stats()?;

    let cp_dir = root.join("checkpoint");
    let info = tree.create_checkpoint(&cp_dir)?;
    // The two surfaces cover the same FILES but measure them differently on
    // purpose: usage is physical (a punched prefix must leave the quota), the
    // checkpoint total is logical (that is what restoring the snapshot costs).
    // So they differ by exactly the punched hole and by nothing else, which is
    // what proves the live sidecar is counted on BOTH sides.
    let len = memfs.metadata(&sst)?.len;
    let punched = len - memfs.allocated_size(&sst)?.unwrap_or(len);
    assert!(punched > 0, "the fixture's prefix is punched");
    assert_eq!(
        stats.used_bytes + punched,
        info.total_bytes,
        "both surfaces count the restricted table's live sidecar",
    );
    Ok(())
}

/// A punched SST with NO `.restrict-bound` sidecar (a legacy punched SST predating
/// sidecars, or one whose sidecar was lost) has no exact bound. With resurrection
/// off, repair derives a conservative bound from the punch geometry and recovers
/// the table restricted: the live suffix survives and no superseded prefix row is
/// resurrected. It is never opened unrestricted (which would resurrect the prefix)
/// nor set aside (which would discard the live suffix).
#[test]
fn repair_restricts_a_punched_sst_with_no_sidecar() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // Punch the prefix but publish NO sidecar.
    let _sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;

    assert_punched_sst_recovered_restricted(&memfs, &root)
}

/// A geometry-derived restriction is deliberately LOSSY: with the exact
/// sidecar bound gone, the conservative bound is the straddling block's END
/// key, which can discard that block's still-live suffix rows. Passing the
/// restricted table on as a COMPLETE recovery would leave `wal_replay_scope`
/// at `TailOnly` while live rows were removed — the loss must be reported
/// under the source table's coverage so a reconciling deployment replays it.
#[test]
fn repair_reports_loss_from_a_geometry_derived_restriction() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // Punch the prefix but publish NO sidecar: the bound falls to geometry.
    let _sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the punched SST is still recovered restricted: {report:?}",
    );
    assert!(
        !report.lost_coverage.is_empty(),
        "a geometry-derived bound can drop the straddling block's live \
         suffix; the loss must be reported: {report:?}",
    );
    assert!(
        !matches!(
            report.wal_replay_scope(),
            crate::repair::WalReplayScope::TailOnly
        ),
        "a lossy restriction must widen the replay obligation: {report:?}",
    );
    Ok(())
}

/// A punched SST whose `.restrict-bound` sidecar reads back MALFORMED (a flipped
/// byte fails its checksum) has no trustworthy exact bound. With resurrection off,
/// repair derives a conservative bound from the punch geometry and recovers the
/// table restricted, rather than routing it through the generic salvage path
/// (which would rewrite it unpunched and re-emit the superseded prefix rows).
#[test]
fn repair_restricts_a_punched_sst_with_a_corrupt_sidecar() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;

    // Publish a valid, punch-backed sidecar, then flip its first byte so it reads
    // back with a mismatched checksum (Corrupt).
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00050", crate::fs::SyncMode::Normal)?;
    let sidecar = crate::restrict_bound::sidecar_path(&sst);
    {
        let mut buf = Vec::new();
        fs.open(&sidecar, &FsOpenOptions::new().read(true))?
            .read_to_end(&mut buf)?;
        if let Some(b) = buf.first_mut() {
            *b ^= 0xFF;
        }
        let mut f = fs.open(&sidecar, &FsOpenOptions::new().write(true))?;
        f.seek(SeekFrom::Start(0))?;
        f.write_all(&buf)?;
        f.sync_all()?;
    }

    assert_punched_sst_recovered_restricted(&memfs, &root)
}

/// A punched SST whose `.restrict-bound` sidecar binds a DIFFERENT table id (a
/// stale sidecar left by a reused id) does not authenticate this SST's bound, so
/// there is no trustworthy exact bound. With resurrection off, repair derives a
/// conservative bound from the punch geometry and recovers the table restricted,
/// rather than opening the punched SST whole (which would resurrect its prefix).
#[test]
fn repair_restricts_a_punched_sst_with_a_mismatched_sidecar_id() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    let sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;

    // A bound that WOULD be trustworthy (fully punch-backed) but recorded under the
    // WRONG table id, so it never authenticates this SST (named "0", id 0).
    crate::restrict_bound::write(
        &*fs,
        &sst,
        None,
        999,
        b"k00050",
        crate::fs::SyncMode::Normal,
    )?;

    assert_punched_sst_recovered_restricted(&memfs, &root)
}

/// A punched SST with no exact bound, recovered with resurrection ENABLED, keeps
/// its whole readable region instead of restricting: the live suffix survives and
/// the readable prefix keys the conservative derive would have dropped are served
/// again. It is still recovered into a valid tree, never set aside.
#[test]
fn repair_with_resurrection_keeps_a_punched_sst_unrestricted() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // Punch `[0, punch(k00050))`, publish NO sidecar: no exact bound survives.
    let _sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_resurrection(true, true)?;
    assert_eq!(
        report.recovered, 1,
        "resurrection recovers the punched SST unrestricted, not set aside: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    // The live suffix survives, and at least one key the conservative derive drops
    // (the readable straddling block just above the punch) is resurrected, so the
    // resurrection view serves strictly more than the default restricted one.
    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the live suffix must be served under resurrection",
    );
    let resurrected = (50u32..100)
        .filter_map(|i| {
            let key = format!("k{i:05}").into_bytes();
            tree.get(&key, crate::MAX_SEQNO).ok().flatten().map(|_| i)
        })
        .count();
    assert!(
        resurrected > 0,
        "resurrection must serve readable keys the conservative derive would drop",
    );
    Ok(())
}

/// A punched SST with no trustworthy sidecar, recovered with resurrection ON but
/// salvage OFF, must NOT be opened unrestricted: its reclaimed prefix is zeroed
/// block frames, so a read routed to one of them would fail with block corruption
/// after a supposedly successful repair. Resurrection restricts to the first
/// readable block's key (keeping the whole straddling block), so a read below the
/// frontier misses cleanly while the live suffix is served.
#[test]
fn repair_with_resurrection_but_no_salvage_does_not_expose_punched_blocks() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes (see the
    // sibling tests for the Windows drive-relative rationale).
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // Punch `[0, punch(k00050))`, publish NO sidecar: no exact bound survives.
    let _sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;

    // salvage OFF (no rewrite to drop the zeroed blocks), resurrection ON.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .repair_with_resurrection(false, true)?;
    assert_eq!(
        report.recovered, 1,
        "the punched SST is recovered: {report:?}"
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    // A read in the punched prefix must MISS cleanly. Unrestricted, this get would
    // route to a zeroed block and error (the `?` would propagate it, failing the
    // test) — the restriction makes it miss below the frontier instead.
    assert!(
        tree.get(b"k00000", crate::MAX_SEQNO)?.is_none(),
        "a key in the punched prefix must miss cleanly, not error on a zeroed block",
    );
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the live suffix must be served",
    );
    Ok(())
}

/// Repair must PROPAGATE a transient `.restrict-bound` sidecar read on a punched
/// SST, not silently open it unrestricted (which would expose the zeroed prefix).
/// A one-shot `Interrupted` opening the sidecar is retryable, so `read` returns an
/// I/O error that repair classifies as transient and re-raises, rather than
/// installing a manifest without the restriction.
#[test]
fn repair_propagates_a_transient_restrict_bound_read() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let membase: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    membase.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &membase)?;

    // Record a mid-block bound in the sidecar, then punch the consumed prefix.
    let bound = b"k00130".to_vec();
    {
        let table = recover_sst(sst.clone(), &membase)?;
        crate::restrict_bound::write(
            &*membase,
            &sst,
            None,
            0,
            &bound,
            crate::fs::SyncMode::Normal,
        )?;
        let punch = table.punch_offset_for(&bound)?;
        memfs.punch_hole(&sst, 0, punch)?;
    }

    // Fault the sidecar OPEN with a TRANSIENT kind.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Interrupted))
            .on_path("restrict-bound"),
    );

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true);
    assert!(
        result.is_err(),
        "a transient sidecar read on a punched SST must propagate, not silently \
         open it unrestricted: {result:?}",
    );
    Ok(())
}

/// A PERSISTENT `.restrict-bound` sidecar read error (`Other` / EIO, outside
/// the propagation allowlist — an environmental `PermissionDenied` propagates
/// instead) on a punched SST leaves no trustworthy exact bound. With
/// resurrection off, repair derives a conservative bound from the punch
/// geometry and recovers the table restricted, rather than routing it through
/// the generic salvage path (which would rewrite it unpunched and re-emit the
/// superseded prefix rows).
#[test]
fn repair_restricts_a_punched_sst_on_a_persistent_sidecar_read() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let membase: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes: the
    // writer rewrites its output path through `std::path::absolute`, which on
    // Windows prepends the current drive (`/db` -> `D:\db`). Building the root the
    // same way keeps `create_dir_all` and the writer agreed on one namespace.
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    membase.create_dir_all(&tables)?;
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &membase)?;

    // A valid bound plus a real punch of the consumed prefix.
    let bound = b"k00130".to_vec();
    {
        let table = recover_sst(sst.clone(), &membase)?;
        crate::restrict_bound::write(
            &*membase,
            &sst,
            None,
            0,
            &bound,
            crate::fs::SyncMode::Normal,
        )?;
        let punch = table.punch_offset_for(&bound)?;
        memfs.punch_hole(&sst, 0, punch)?;
    }

    // Fault the sidecar OPEN with a PERSISTENT kind (not in the propagation
    // allowlist — `Other` is where a raw EIO lands).
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Other)).on_path("restrict-bound"),
    );

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the punched SST is recovered restricted, not set aside: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    // The punch reclaimed `[0, punch(k00130))`, so the derived bound sits at or
    // just above k00130: no key below the punch is resurrected, and the live
    // suffix well above it survives.
    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    for i in [0u32, 50, 129] {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_none(),
            "key {key:?} is below the punch and must NOT be resurrected",
        );
    }
    for i in [150u32, 200, 255] {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_some(),
            "live-suffix key {key:?} must be served",
        );
    }
    Ok(())
}

/// A VALID post-commit sidecar is proof enough of a committed restriction: repair
/// must honor its exact bound WITHOUT first probing the already-dead below-bound
/// prefix. A persistently-unreadable sector in a punched (dead) prefix block must
/// not cost the intact live suffix. Here the sidecar bound `k00050` is valid, the
/// prefix is punched, and the first (dead) data block's positioned read faults
/// persistently. With salvage OFF (the default), reopening straight at the bound
/// recovers the readable suffix; probing the dead prefix first would discard the
/// exact bound and drop the whole table.
#[test]
fn repair_honors_a_valid_sidecar_despite_a_persistent_dead_prefix_read() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    // Absolute so the MemFs directory keys match what `Writer::new` writes (it
    // rewrites through `std::path::absolute`, prepending the drive on Windows).
    let root = std::path::absolute("/db")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;

    // Punch `[0, punch(k00050))` and publish a VALID sidecar bound at k00050.
    let sst = build_punched_prefix_sst(&memfs, &fs, &tables)?;
    crate::restrict_bound::write(&*fs, &sst, None, 0, b"k00050", crate::fs::SyncMode::Normal)?;

    // Fault the FIRST data block's positioned read (offset 0, a dead below-bound
    // block) with a PERSISTENT kind. Only the dead-prefix probe and geometry
    // fallback read offset 0; the suffix digest reads strictly above the punch.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault
        .injector()
        .arm(FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Other)).at_offset(0));

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(false)?;
    assert_eq!(
        report.recovered, 1,
        "a valid sidecar must be honored despite an unreadable dead prefix, not \
         dropped: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    let tree = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(memfs.as_ref().clone())
    .open()?;
    for i in 0..256u32 {
        let key = format!("k{i:05}").into_bytes();
        let served = tree.get(&key, crate::MAX_SEQNO)?.is_some();
        assert_eq!(
            served,
            key.as_slice() >= b"k00050".as_slice(),
            "key {key:?} served={served}; expected served == (key >= k00050)",
        );
    }
    Ok(())
}

/// A file whose name only LOOKS like a heal-temp — `{id}.healtmp-{non-numeric}`
/// (e.g. `5.healtmp-backup`) is NOT an owned artifact: the grammar owns only
/// `{id}.healtmp-{numeric}`. Being unowned, it is an operator's file, so the
/// repair leaves it exactly where it is and the tree opens over it.
#[test]
fn repair_leaves_a_foreign_healtmp_suffix_in_place() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    // Prefix parses as a table id, but the sequence does not parse as u64.
    let foreign = tables.join("5.healtmp-backup");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst, 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    std::fs::write(&foreign, b"not a real heal temp")?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;

    assert_eq!(
        report.recovered, 1,
        "the real table is recovered: {report:?}"
    );
    assert!(
        foreign.exists(),
        "a name the engine does not own is the operator's file, not the \
         repair's to remove",
    );
    Ok(())
}

/// A PERSISTENT read failure DURING the block-verify walk (not the decode-load)
/// is graded as corruption, not an abort: `verify_sst_file_with_context` reports
/// it as `SstFileUnreadable` / `DataReadError`, and a retry can never fix a bad
/// sector, so aborting the whole repair forever would strand every healthy
/// sibling table. The corrupt table is routed to salvage instead. (Only the
/// transient allowlist — `Interrupted` / `WouldBlock` — aborts for a retry, but
/// those kinds are absorbed by the read layer's own EINTR retry before reaching
/// this gate, so the abort arm is defensive.) The table is recovered on a clean
/// fs, then the walk runs on a fs whose read faults once, so only the walk trips.
#[test]
fn verify_keep_decision_grades_a_persistent_walk_io_error_as_corruption() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let clean: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&clean))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    let table = recover_table(sst.clone(), &clean)?;

    // A single persistent `Other` fault on the walk read: the verdict must NOT
    // abort (that is the transient contract), so `verify_keep_decision` returns a
    // decision rather than propagating the error.
    let fault = FaultFs::new(StdFs);
    fault
        .injector()
        .arm(FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::Other)).once());
    let faulting: Arc<dyn crate::fs::Fs> = Arc::new(fault);

    let config = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    );
    let decision = verify_keep_decision(&config, &faulting, &sst, &table, false, true);
    assert!(
        decision.is_ok(),
        "a persistent walk read error must be graded as corruption (a decision), not \
         abort the whole repair, got {decision:?}",
    );
    Ok(())
}

/// PARITY-ONLY rot (every payload checksum still clean) on a table salvage
/// cannot faithfully re-emit (range tombstones) must also KEEP the table:
/// the data is fully readable, only its recovery margin is degraded, and
/// routing it through a salvage that is guaranteed to refuse would throw the
/// table away over dead parity.
#[cfg(feature = "page_ecc")]
#[test]
fn repair_with_salvage_keeps_a_parity_rotted_range_tombstone_sst() -> crate::Result<()> {
    use crate::coding::Decode;
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::table::block::{EccParams, Header};
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?
            .use_ecc(Some(EccParams::try_new(4, 2)?));
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Rot one byte of the sole data block's PARITY trailer: the payload
    // checksum still verifies, so the out-of-band walk reports only an
    // EccParityMismatch — the data itself is untouched.
    let block_off = usize::try_from(sole_data_block_offset(&recover_table(sst.clone(), &fs)?))
        .unwrap_or(usize::MAX);
    let mut bytes = std::fs::read(&sst)?;
    let Some(mut cursor) = bytes.get(block_off..) else {
        panic!("data block within the file");
    };
    let header = Header::decode_from(&mut cursor)?;
    let trailer_pos =
        block_off + Header::header_len(header.block_type) + header.data_length as usize;
    let Some(slot) = bytes.get_mut(trailer_pos) else {
        panic!("parity trailer within the file");
    };
    *slot ^= 0xFF;
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert!(
        report.unreadable_files.is_empty(),
        "a readable table must not be dropped over parity-only rot: {:?}",
        report.unreadable_files,
    );
    assert_eq!(
        report.recovered, 1,
        "the range-tombstone table joins the rebuilt manifest as-is: {report:?}",
    );
    assert_eq!(
        report.salvaged, 0,
        "salvage is never attempted when it cannot re-emit the range tombstones",
    );
    Ok(())
}

/// The unrecognized-ECC degraded grade is different from parity-only rot: the
/// out-of-band walk SKIPPED the SST-block sections entirely (their trailer
/// length is underivable), so nothing about the data was verified. The
/// range-tombstone keep-guard must therefore NOT keep such a table blindly —
/// a corrupt lazy data block would ride into the rebuilt manifest. The table
/// is verified through handle-based reads instead (they frame the payload by
/// `data_length` and checksum-verify it regardless of the descriptor); a
/// corrupt block then routes to salvage, which refuses range tombstones, so
/// the table is reported unreadable rather than silently kept.
#[test]
fn repair_with_salvage_rejects_a_corrupt_unrecognized_ecc_tombstone_sst() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Forge the unrecognized descriptor (the out-of-band walk then skips the
    // data section) AND corrupt the sole data block's payload.
    forge_unrecognized_ecc_descriptor(&sst)?;
    let block_off = usize::try_from(sole_data_block_offset(&recover_table(sst.clone(), &fs)?))
        .unwrap_or(usize::MAX);
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(block_off + 40) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "a corrupt table whose sections the walk could not scan must not be \
         kept over the range-tombstone escape hatch: {report:?}",
    );
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("range tombstones"),
        "the reason names the refused range-tombstone salvage, got: {reason}",
    );
    Ok(())
}

/// An unrecognized-ECC range-tombstone table can be neither verified in full
/// (the block walk skips its sections; every lazy side structure would need
/// its own handle-based check) nor faithfully salvaged (range tombstones are
/// not re-emittable) — even a HEALTHY one is therefore DROPPED rather than
/// riding unverified into the rebuilt manifest; recompacting it under a
/// supported scheme is what re-admits it.
#[test]
fn repair_with_salvage_drops_an_unrecognized_ecc_tombstone_sst() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    forge_unrecognized_ecc_descriptor(&sst)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "an unverifiable table never joins the rebuilt manifest: {report:?}",
    );
    assert_eq!(
        report.salvaged, 0,
        "salvage cannot re-emit range tombstones"
    );
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("excluded") && reason.contains("recompact"),
        "the reason names the exclusion and the recovery path, got: {reason}",
    );
    assert!(
        fs.metadata(&tables.join("0")).is_err(),
        "the dropped table's file must not be left as an orphan for the next open",
    );
    Ok(())
}

/// Repair's out-of-band block verify must apply the SAME caller-known-id
/// cross-check as recovery when it reads the meta block for the ECC
/// descriptor: a checksum-clean TAIL meta whose `table_id` AND ECC descriptor
/// were forged (MID intact) is rejected by recovery's id check and falls back
/// to the intact MID — but a verify probe that skips the id check for
/// unencrypted reads accepts the forged tail, grades the healthy table
/// degraded-UNSCANNED off the forged descriptor, and (for a range-tombstone
/// SST salvage cannot re-emit) drops a perfectly healthy table.
#[test]
fn repair_with_salvage_keeps_a_healthy_rt_sst_with_a_forged_tail_meta() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A HEALTHY range-tombstone SST under id 7 (salvage cannot re-emit range
    // tombstones, so a wrong degraded-unscanned verdict is terminal for it).
    {
        let mut w = Writer::new(sst.clone(), 7, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    // Forge ONLY the tail meta (id 7 → 99 AND an unrecognized ECC
    // descriptor); the MID mirror keeps the true id and descriptor.
    forge_tail_meta_table_id(&sst, Some(99), Some([0u8, 8, 2, 1]))?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the healthy table joins the rebuilt manifest via the intact MID \
         meta: {:?}",
        report.unreadable_files,
    );
    assert_eq!(
        report.unreadable, 0,
        "a healthy table whose forged tail the id cross-check rejects is not \
         dropped: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// A tail meta whose table id is CORRECT but whose ECC descriptor alone was
/// forged (checksum restamped) passes the verify probe's id cross-check, so
/// the probe must not stop there: it has to fall back to the intact MID
/// mirror before treating the table as unscanned. Without the fallback a
/// healthy range-tombstone SST is graded degraded-unscanned off the forged
/// descriptor and dropped even though the MID copy carries the valid one.
#[test]
fn repair_with_salvage_keeps_a_healthy_rt_sst_with_a_forged_tail_descriptor_only()
-> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A HEALTHY range-tombstone SST under id 7 (salvage cannot re-emit range
    // tombstones, so a wrong degraded-unscanned verdict is terminal for it).
    {
        let mut w = Writer::new(sst.clone(), 7, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    // Forge ONLY the tail meta's ECC descriptor — its table id stays the
    // TRUE 7, so the id cross-check passes; the MID mirror keeps the valid
    // descriptor.
    forge_tail_meta_table_id(&sst, None, Some([0u8, 8, 2, 1]))?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the healthy table joins the rebuilt manifest via the MID mirror's \
         valid descriptor: {:?}",
        report.unreadable_files,
    );
    assert_eq!(
        report.unreadable, 0,
        "a healthy table whose forged tail descriptor the MID fallback \
         overrides is not dropped: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// A FAILED removal must fail the repair. The rebuilt manifest omits the
/// unverifiable table, so a file left behind is an orphan the next open must
/// sweep — and an open that hits the same persistent failure does not open at
/// all. Reporting success over a tree that will not open is the one outcome
/// recovery must never produce, so the error propagates.
#[test]
fn repair_fails_when_a_dropped_table_cannot_be_removed() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};
    use crate::io::ErrorKind;
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // An unverifiable range-tombstone SST: the repair drops it.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    forge_unrecognized_ecc_descriptor(&sst)?;

    // Fail the post-commit removal of the dropped table.
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::RemoveFile, Fault::Error(ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(fault))
    .repair_with_salvage(true);
    injector.clear();

    assert!(
        result.is_err(),
        "a removal the filesystem refuses must fail the repair — the next open \
         would hit the same error sweeping it, got {result:?}",
    );
    assert!(
        fs.metadata(&sst).is_ok(),
        "the file the removal could not delete is still there for the retry",
    );
    Ok(())
}

/// The escape-hatch fallback scrub must be trusted only when it saw EVERY
/// block: `scrub_data_blocks` records a block-index walk failure in `errors`
/// WITHOUT counting an uncorrectable block, so a gate that only checks
/// `is_ok()` treats a table whose data blocks were never enumerated (a
/// corrupt partitioned-index leaf) as verified clean and keeps it.
#[test]
fn repair_with_salvage_rejects_an_unrecognized_ecc_tombstone_sst_with_a_corrupt_index()
-> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        // Partitioned index: its leaf blocks load lazily, so a corrupt leaf
        // survives recovery and only surfaces when the fallback scrub walks
        // the block index.
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_partitioned_index();
        for i in 0..200u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Forge the unrecognized descriptor (out-of-band walk skips the data AND
    // index sections) and corrupt an index leaf so the handle-based fallback
    // cannot enumerate the data blocks.
    forge_unrecognized_ecc_descriptor(&sst)?;
    let (index_pos, index_len) = {
        let mut f = std::fs::File::open(&sst)?;
        let reader = match crate::sfa::Reader::from_reader(&mut f) {
            Ok(r) => r,
            Err(e) => panic!("reading the SFA trailer failed: {e:?}"),
        };
        let Some(entry) = reader.toc().iter().find(|e| e.name() == b"index") else {
            panic!("a partitioned-index SST must carry an index section");
        };
        (entry.pos(), entry.len())
    };
    let flip = usize::try_from(index_pos + index_len / 2).unwrap_or(0);
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "a table whose data blocks the fallback scrub could not enumerate \
         must not be kept: {report:?}",
    );
    assert_eq!(
        report.unreadable_files.len(),
        1,
        "the unverifiable table is reported unreadable: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// An unrecognized ECC descriptor combined with parity-only errors in the
/// still-walked self-describing meta blocks must grade as UNSCANNED, not
/// merely degraded: the SST data/index sections were skipped entirely, so
/// the range-tombstone escape hatch must run the handle-based scrub — which
/// here finds the corrupt data block and refuses the keep.
#[cfg(feature = "page_ecc")]
#[test]
fn repair_with_salvage_rejects_a_corrupt_unrecognized_ecc_tombstone_sst_with_parity_errors()
-> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::table::block::EccParams;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        // An ECC table: its meta blocks carry SELF-DESCRIBING parity, which
        // the forge below leaves stale (it re-stamps the payload checksum
        // without recomputing the trailer) — producing exactly the
        // EccParityMismatch-only error set on a walk that skipped the data.
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?
            .use_ecc(Some(EccParams::try_new(4, 2)?));
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    forge_unrecognized_ecc_descriptor(&sst)?;
    // Corrupt the sole data block: the out-of-band walk cannot see it (the
    // data section is skipped under the unrecognized descriptor), so only
    // the handle-based fallback can catch it.
    let block_off = usize::try_from(sole_data_block_offset(&recover_table(sst.clone(), &fs)?))
        .unwrap_or(usize::MAX);
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(block_off + 40) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "parity-only meta errors must not mask the unscanned data sections: {report:?}",
    );
    assert_eq!(
        report.unreadable_files.len(),
        1,
        "the corrupt table is reported unreadable: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// The fallback verification behind the unscanned escape hatch must also
/// cover the LAZY side blocks a data scrub never touches: the full bloom
/// filter only loads on the first point read, so a table with clean data
/// blocks but a corrupt filter would otherwise be kept and fail point reads
/// once the rebuilt manifest goes live.
#[test]
fn repair_with_salvage_rejects_an_unrecognized_ecc_tombstone_sst_with_a_corrupt_filter()
-> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..200u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Forge the unrecognized descriptor and corrupt the FILTER section: the
    // out-of-band walk skips it (unrecognized descriptor), the data scrub
    // never loads it (the full bloom filter is lazy), so only a point read
    // can surface the damage.
    forge_unrecognized_ecc_descriptor(&sst)?;
    let (filter_pos, filter_len) = {
        let mut f = std::fs::File::open(&sst)?;
        let reader = match crate::sfa::Reader::from_reader(&mut f) {
            Ok(r) => r,
            Err(e) => panic!("reading the SFA trailer failed: {e:?}"),
        };
        let Some(entry) = reader.toc().iter().find(|e| e.name() == b"filter") else {
            panic!("the SST must carry a filter section");
        };
        (entry.pos(), entry.len())
    };
    let flip = usize::try_from(filter_pos + filter_len / 2).unwrap_or(0);
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 0,
        "a table whose lazy filter is corrupt must not be kept over the \
         range-tombstone escape hatch: {report:?}",
    );
    assert_eq!(
        report.unreadable_files.len(),
        1,
        "the unverifiable table is reported unreadable: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// Patches `descriptor#page_ecc` to a non-canonical (unrecognized) value in
/// both meta blocks of the SST at `path`, re-stamping each block's checksum
/// so the frames stay checksum-clean.
/// Overwrites the TAIL meta copy's `table_id` value with `forged_id` (when
/// `Some`) and/or its `descriptor#page_ecc` value with `forge_descriptor`
/// (when `Some` — an unrecognized OR forged-recognized 4-byte descriptor),
/// restamping that block's checksum and leaving the mirrored `meta_mid`
/// copy intact — the "only the tail rotted" scenario a normal recovery
/// survives via its expected-id cross-check + MID fallback.
fn forge_tail_meta_table_id(
    path: &std::path::Path,
    forged_id: Option<u64>,
    forge_descriptor: Option<[u8; 4]>,
) -> crate::Result<()> {
    use crate::coding::{Decode, Encode};
    use crate::table::block::Header;

    let mut bytes = std::fs::read(path)?;
    let (pos, section_len) = {
        let mut f = std::fs::File::open(path)?;
        let reader = match crate::sfa::Reader::from_reader(&mut f) {
            Ok(r) => r,
            Err(e) => panic!("reading the SFA trailer failed: {e:?}"),
        };
        let Some(entry) = reader.toc().iter().find(|e| e.name() == b"meta") else {
            panic!("the SST must carry a meta section");
        };
        (entry.pos(), entry.len())
    };
    let block_off = usize::try_from(pos).unwrap_or(usize::MAX);
    let Some(block) = bytes.get(block_off..) else {
        panic!("meta block within the file");
    };
    let mut cursor = block;
    let header = Header::decode_from(&mut cursor)?;
    let header_len = Header::header_len(header.block_type);
    let payload_range =
        block_off + header_len..block_off + header_len + header.data_length as usize;
    let old = crate::hash::hash128(bytes.get(payload_range.clone()).unwrap_or(&[]));
    {
        let Some(payload) = bytes.get_mut(payload_range.clone()) else {
            panic!("meta payload within the file");
        };
        if let Some(forged_id) = forged_id {
            let needle = b"table_id";
            let Some(key_pos) = payload
                .windows(needle.len())
                .position(|w| w == needle.as_slice())
            else {
                panic!("table_id key present verbatim (restart interval 1)");
            };
            // Entry layout after the key bytes: value length (LEB128, one
            // byte for 8), then the 8-byte little-endian id.
            let val_at = key_pos + needle.len();
            assert_eq!(
                payload.get(val_at).copied(),
                Some(8),
                "table_id value length prefix",
            );
            let Some(value) = payload.get_mut(val_at + 1..val_at + 9) else {
                panic!("table_id value within the payload");
            };
            value.copy_from_slice(&forged_id.to_le_bytes());
        }

        if let Some(descriptor) = forge_descriptor {
            let needle = b"descriptor#page_ecc";
            let Some(key_pos) = payload
                .windows(needle.len())
                .position(|w| w == needle.as_slice())
            else {
                panic!("descriptor key present verbatim (restart interval 1)");
            };
            let val_at = key_pos + needle.len();
            assert_eq!(
                payload.get(val_at).copied(),
                Some(4),
                "descriptor value length prefix",
            );
            let Some(value) = payload.get_mut(val_at + 1..val_at + 5) else {
                panic!("descriptor value within the payload");
            };
            value.copy_from_slice(&descriptor);
        }
    }
    // The range is reused below to re-checksum after the parity refresh, which
    // only a Page-ECC build compiles — hence the clone, and hence the lint
    // firing only where that reuse is absent.
    #[cfg_attr(
        not(feature = "page_ecc"),
        expect(
            clippy::redundant_clone,
            reason = "the range is reused by the Page-ECC parity refresh below"
        )
    )]
    let Some(payload) = bytes.get(payload_range.clone()) else {
        panic!("meta payload within the file");
    };
    let new_header = crate::test_forge::restamp(header, old, payload);
    let mut hdr_bytes = Vec::with_capacity(header_len);
    new_header.encode_into(&mut hdr_bytes)?;
    let Some(hdr_dst) = bytes.get_mut(block_off..block_off + header_len) else {
        panic!("meta header within the file");
    };
    hdr_dst.copy_from_slice(&hdr_bytes);

    // A parity-bearing meta frame (self-describing blocks always use the
    // fixed RS(4,2) layout) must have its trailer recomputed over the
    // forged payload, or the walk would flag the forge ITSELF as parity
    // rot and mask what a test actually exercises.
    #[cfg(feature = "page_ecc")]
    {
        let payload_end = payload_range.end;
        let Ok(section_len) = usize::try_from(section_len) else {
            panic!("meta section length fits usize");
        };
        let frame_end = block_off + section_len;
        if frame_end > payload_end {
            let Some(payload) = bytes.get(payload_range) else {
                panic!("meta payload within the file");
            };
            let parity = crate::ecc::encode_parity(payload, 4, 2)?;
            assert_eq!(
                frame_end - payload_end,
                parity.len(),
                "the meta frame's trailer length matches the fixed RS(4,2) layout",
            );
            let Some(dst) = bytes.get_mut(payload_end..frame_end) else {
                panic!("meta parity trailer within the file");
            };
            dst.copy_from_slice(&parity);
        }
    }
    #[cfg(not(feature = "page_ecc"))]
    let _ = section_len;

    std::fs::write(path, &bytes)?;
    Ok(())
}

/// A repair salvage knows the durable table id from the SST's file name; the
/// salvage-mode open must cross-check it so a checksum-clean TAIL meta whose
/// `table_id` field was forged falls back to the intact MID mirror (exactly
/// like normal recovery) instead of stamping the recovered copy with the
/// forged id — which would fail the post-salvage reopen under the file-name
/// id and drop a recoverable table.
#[test]
fn repair_with_salvage_preserves_the_file_name_id_over_a_forged_tail_meta_id() -> crate::Result<()>
{
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, MAX_SEQNO, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Enough data for SEVERAL blocks: one gets corrupted (triggering salvage),
    // the rest stay recoverable.
    {
        let mut w = Writer::new(sst.clone(), 7, 0, Arc::clone(&fs))?;
        for i in 0..600u32 {
            w.write(InternalValue::from_components(
                format!("key{i:05}").into_bytes(),
                format!("{i:08}").repeat(8).into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Corrupt the FIRST data block so verification routes the table through
    // salvage.
    let offset = {
        let checksum = crate::Checksum::from_raw(compute_table_checksum(&*fs, &sst)?);
        let table = crate::table::Table::recover(crate::table::RecoverParams::new(
            sst.clone(),
            checksum,
            7,
            Arc::clone(&fs),
            crate::comparator::default_comparator(),
            Arc::new(crate::cache::Cache::with_capacity_bytes(1 << 20)),
        ))?;
        let offsets: alloc::vec::Vec<u64> = table
            .data_block_handles()
            .filter_map(Result::ok)
            .map(|kh| *kh.as_ref().offset())
            .collect();
        assert!(offsets.len() >= 2, "need several blocks, got {offsets:?}");
        let Some(&first) = offsets.first() else {
            panic!("a first data block exists");
        };
        first
    };
    let flip = usize::try_from(offset).unwrap_or(0) + 16;
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    // Forge ONLY the tail meta's table_id (7 → 99); the MID mirror keeps 7.
    forge_tail_meta_table_id(&sst, Some(99), None)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 1,
        "the readable blocks are salvaged under the file-name id: {:?}",
        report.unreadable_files,
    );
    assert_eq!(
        report.unreadable, 0,
        "a recoverable table is not dropped: {:?}",
        report.unreadable_files,
    );

    // The recovered copy reopens under the durable file-name id and serves
    // the surviving keys.
    let crate::AnyTree::Standard(tree) = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?
    else {
        unreachable!("standard tree");
    };
    let got = tree.get(b"key00599", MAX_SEQNO)?;
    assert!(
        got.is_some(),
        "a key outside the corrupt block survives the salvage",
    );
    Ok(())
}

/// Leaves the SST in the state where the out-of-band walk cannot size its
/// blocks: no descriptor it can apply, and none derivable from the file.
///
/// The tail always goes to a non-canonical value (`kind == 0` with non-zero
/// reserved bytes). What the mid mirror needs is whichever descriptor cannot
/// frame THIS file, since the walk falls back on any it can derive from the
/// data: for a parity-less fixture that is RS(4,2) (its trailers do not exist),
/// and for one that really carries parity it is a second non-canonical value,
/// which leaves only `Off` to try and `Off` cannot frame a parity-bearing file.
fn forge_unrecognized_ecc_descriptor(path: &std::path::Path) -> crate::Result<()> {
    use crate::coding::{Decode, Encode};
    use crate::table::block::Header;

    let mut bytes = std::fs::read(path)?;
    let sections: Vec<(u64, bool)> = {
        let mut f = std::fs::File::open(path)?;
        let reader = match crate::sfa::Reader::from_reader(&mut f) {
            Ok(r) => r,
            Err(e) => panic!("reading the SFA trailer failed: {e:?}"),
        };
        [(b"meta".as_slice(), true), (b"meta_mid".as_slice(), false)]
            .iter()
            .map(|(name, is_tail)| {
                let Some(entry) = reader.toc().iter().find(|e| e.name() == *name) else {
                    panic!(
                        "the SST must carry a {} section",
                        String::from_utf8_lossy(name)
                    );
                };
                (entry.pos(), *is_tail)
            })
            .collect()
    };
    for (pos, is_tail) in sections {
        let block_off = usize::try_from(pos).unwrap_or(usize::MAX);
        let Some(block) = bytes.get(block_off..) else {
            panic!("meta block within the file");
        };
        let mut cursor = block;
        let header = Header::decode_from(&mut cursor)?;
        let header_len = Header::header_len(header.block_type);
        let payload_range =
            block_off + header_len..block_off + header_len + header.data_length as usize;
        let old = crate::hash::hash128(bytes.get(payload_range.clone()).unwrap_or(&[]));
        {
            let Some(payload) = bytes.get_mut(payload_range.clone()) else {
                panic!("meta payload within the file");
            };
            let needle = b"descriptor#page_ecc";
            let Some(key_pos) = payload
                .windows(needle.len())
                .position(|w| w == needle.as_slice())
            else {
                panic!("descriptor key present verbatim (restart interval 1)");
            };
            // Entry layout after the key bytes: value length (LEB128, one
            // byte for 4), then the 4-byte descriptor value.
            let val_at = key_pos + needle.len();
            assert_eq!(
                payload.get(val_at).copied(),
                Some(4),
                "descriptor value length prefix",
            );
            let Some(value) = payload.get_mut(val_at + 1..val_at + 5) else {
                panic!("descriptor value within the payload");
            };
            // `[0, 8, 2, 1]` is non-canonical (`kind == 0` with non-zero
            // reserved bytes); `[3, 4, 2, 0]` is RS(4,2).
            let forged = if is_tail || value.iter().any(|b| *b != 0) {
                [0u8, 8, 2, 1]
            } else {
                [3u8, 4, 2, 0]
            };
            assert_ne!(value, forged, "descriptor not already forged");
            value.copy_from_slice(&forged);
        }
        let new_header =
            crate::test_forge::restamp(header, old, bytes.get(payload_range).unwrap_or(&[]));
        let mut hdr_bytes = Vec::with_capacity(header_len);
        new_header.encode_into(&mut hdr_bytes)?;
        let Some(hdr_dst) = bytes.get_mut(block_off..block_off + header_len) else {
            panic!("meta header within the file");
        };
        hdr_dst.copy_from_slice(&hdr_bytes);
    }
    std::fs::write(path, &bytes)?;
    Ok(())
}

/// `repair_with_salvage` DROPS an SST whose delete-bitmap section is corrupt
/// rather than recovering it: whole-file recovery refuses it (a corrupt bitmap
/// would resurrect deleted rows) and automated salvage fails closed for the same
/// reason — the "all rows live" degradation is an explicit
/// `SalvageOptions::allow_delete_resurrection` opt-in that automated repair
/// never takes. A repair run WITH resurrection is what takes it.
#[cfg(feature = "columnar")]
#[test]
fn repair_with_salvage_drops_a_corrupt_delete_bitmap_sst() -> crate::Result<()> {
    use crate::config::DeleteStrategy;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A columnar SST (table id 0) carrying a delete-bitmap.
    let n = 200u32;
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?
            .use_columnar(true)
            .use_zone_map(true)
            .delete_strategy(DeleteStrategy::MergeOnRead);
        for i in 0..n {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        for pos in [5u32, 50, 150] {
            w.delete_bitmap_mut().insert(pos);
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Corrupt the middle of the delete_bitmap section so normal recovery refuses
    // the SST (the data blocks stay intact).
    let (pos, len) = {
        let mut f = std::fs::File::open(&sst)?;
        let reader = match crate::sfa::Reader::from_reader(&mut f) {
            Ok(r) => r,
            Err(e) => panic!("reading the SFA trailer failed: {e:?}"),
        };
        let Some(entry) = reader.toc().iter().find(|e| e.name() == b"delete_bitmap") else {
            panic!("the SST must carry a delete_bitmap section");
        };
        (entry.pos(), entry.len())
    };
    let flip = usize::try_from(pos + len / 2).unwrap_or(0);
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 0,
        "automated repair refuses to resurrect deleted rows: {:?}",
        report.unreadable_files,
    );
    assert_eq!(report.recovered, 0, "no table joins the rebuilt manifest");
    let [(_, reason)] = report.unreadable_files.as_slice() else {
        panic!(
            "expected exactly one unreadable file, got {:?}",
            report.unreadable_files,
        );
    };
    assert!(
        reason.contains("salvage failed") && reason.contains("resurrect"),
        "the reason names the refused delete resurrection, got: {reason}",
    );
    Ok(())
}

/// With resurrection ENABLED, the same corrupt-delete-bitmap SST is recovered
/// instead of excluded: its bitmap cannot be authenticated, so the rows are
/// re-emitted live, bringing the deleted rows back. The tree opens with the whole
/// table present.
#[cfg(feature = "columnar")]
#[test]
fn repair_with_resurrection_recovers_a_corrupt_delete_bitmap_sst() -> crate::Result<()> {
    use crate::config::DeleteStrategy;
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    let n = 200u32;
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?
            .use_columnar(true)
            .use_zone_map(true)
            .delete_strategy(DeleteStrategy::MergeOnRead);
        for i in 0..n {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        for pos in [5u32, 50, 150] {
            w.delete_bitmap_mut().insert(pos);
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Corrupt the delete_bitmap section so its content cannot be authenticated.
    let (pos, len) = {
        let mut f = std::fs::File::open(&sst)?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        let entry = reader
            .toc()
            .iter()
            .find(|e| e.name() == b"delete_bitmap")
            .ok_or(crate::Error::Unrecoverable)?;
        (entry.pos(), entry.len())
    };
    let flip = usize::try_from(pos + len / 2).unwrap_or(0);
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_resurrection(true, true)?;
    assert_eq!(
        report.recovered, 1,
        "resurrection recovers the table instead of excluding it: {report:?}",
    );
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);

    // Every row is live, including the ones the lost bitmap had deleted.
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    for i in [5u32, 50, 100, 150] {
        let key = format!("k{i:05}").into_bytes();
        assert!(
            tree.get(&key, crate::MAX_SEQNO)?.is_some(),
            "key {key:?} must be served under resurrection",
        );
    }
    Ok(())
}

/// Repairing a store whose columnar table is in a superseded layout refuses,
/// and leaves the table on disk.
///
/// The failure this guards is data loss, not an error message. Repair grades
/// every table it cannot recover as damaged, leaves it out of the rebuilt
/// manifest and removes it once that manifest is durable. A columnar table in
/// the old layout fails recovery for a reason that says nothing about its
/// bytes — they are intact and awaiting conversion — so the refusal has to
/// travel as an error repair PROPAGATES, and the file has to still be there
/// afterwards.
#[cfg(feature = "columnar")]
#[test]
fn repairing_a_columnar_table_in_a_superseded_layout_refuses_and_keeps_it() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_columnar(true);
        for i in 0..64_u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    crate::test_forge::forge_meta_value_both_mirrors(&sst, b"descriptor#columnar_format", &[1])?;
    let before = std::fs::read(&sst)?;

    let err = match Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()
    {
        Ok(report) => panic!(
            "repair must refuse a columnar table it cannot read rather than rebuild \
             without it: {report:?}",
        ),
        Err(e) => e,
    };

    assert!(
        matches!(
            err,
            crate::Error::UnsupportedFormat {
                part: crate::FormatPart::Columnar,
                found: Some(1),
                ..
            }
        ),
        "repair must propagate the format refusal, not grade the table as damaged: {err:?}",
    );
    // The table's bytes, not merely its name: a repair that rewrote it in
    // place would pass an existence check and still have lost the original.
    assert_eq!(
        std::fs::read(&sst)?,
        before,
        "repair must leave the refused table exactly as it found it",
    );
    Ok(())
}

/// A table whose blob links are in an earlier layout is a format this engine
/// does not read, even under a repair that does not separate values and so
/// never reaches the blob files' own refusal: the repair refuses it as such
/// and leaves it as it found it. Graded by its links' shape, the table was
/// damaged, left out of the rebuilt manifest and removed with its values.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repairing_a_table_with_blob_links_of_an_earlier_layout_refuses_and_keeps_it() -> crate::Result<()>
{
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    {
        let tree = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?;
        for i in 0..8_u32 {
            tree.insert(format!("k{i:04}"), vec![b'a'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&StdFs, dir.path())?;

    // The links rewritten as the release before wrote them: each record
    // without the block-entry bytes this layout adds after the on-disk bytes.
    let sst = dir.path().join(crate::file::TABLES_FOLDER).join("0");
    let links = {
        let reader = crate::sfa::Reader::new(&sst)?;
        let section = reader
            .toc()
            .section(b"linked_blob_files")
            .expect("a table of separated values links its blob file");
        let bytes = std::fs::read(&sst)?;
        let at = usize::try_from(section.pos()).expect("fits");
        let len = usize::try_from(section.len()).expect("fits");
        crate::table::writer::parse_linked_blob_files(
            bytes.get(at..at + len).expect("the section is in the file"),
        )?
    };
    let mut earlier = Vec::new();
    earlier.extend_from_slice(&u32::try_from(links.len()).expect("fits").to_le_bytes());
    for link in &links {
        earlier.extend_from_slice(&link.blob_file_id.to_le_bytes());
        earlier.extend_from_slice(&(link.len as u64).to_le_bytes());
        earlier.extend_from_slice(&link.bytes.to_le_bytes());
        earlier.extend_from_slice(&link.on_disk_bytes.to_le_bytes());
        for key in [&link.first_key, &link.last_key] {
            earlier.extend_from_slice(&u16::try_from(key.len()).expect("fits").to_le_bytes());
            earlier.extend_from_slice(key);
        }
    }
    crate::test_forge::forge_rename_and_replace_section(
        &sst,
        (b"linked_blob_files", b"linked_blob_files"),
        &earlier,
        (0, None),
    )?;
    // An explicit stamp one version below the current layout. A table of the
    // earlier release carries none at all, which the same comparison against
    // the current version refuses.
    crate::test_forge::forge_meta_value_both_mirrors(
        &sst,
        b"descriptor#blob_format",
        &[crate::vlog::blob_file::meta::META_VERSION - 1],
    )?;
    let before = std::fs::read(&sst)?;

    let err = match Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()
    {
        Ok(report) => panic!(
            "repair must refuse a table whose links it cannot read rather than rebuild \
             without it: {report:?}",
        ),
        Err(e) => e,
    };
    assert!(
        matches!(
            err,
            crate::Error::UnsupportedFormat {
                part: crate::FormatPart::BlobFiles,
                ..
            }
        ),
        "repair must propagate the format refusal, not grade the table as damaged: {err:?}",
    );
    assert_eq!(
        std::fs::read(&sst)?,
        before,
        "repair must leave the refused table exactly as it found it",
    );
    Ok(())
}

/// A blob file of an earlier layout lacks the frame index this one writes: a
/// repair refuses it by its metadata's version before looking for the index,
/// and leaves it in place. Looked for first, the missing index read as damage
/// and the file was set aside for removal with the values it holds.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repairing_a_blob_file_of_an_earlier_layout_without_an_index_refuses_and_keeps_it()
-> crate::Result<()> {
    use crate::vlog::blob_file::meta::{META_VERSION, Metadata};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    {
        let tree = config().open()?;
        for i in 0..8_u32 {
            tree.insert(format!("k{i:04}"), vec![b'a'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&StdFs, dir.path())?;

    // The metadata stamped with the version before this one, then the frame
    // index that version did not write taken out of the file.
    let blob = dir.path().join(crate::file::BLOBS_FOLDER).join("0");
    let mut bytes = std::fs::read(&blob)?;
    let (pos, len) = {
        let reader = crate::sfa::Reader::new(&blob)?;
        let meta = reader
            .toc()
            .section(b"meta")
            .expect("a blob file has metadata");
        (
            usize::try_from(meta.pos()).expect("fits"),
            usize::try_from(meta.len()).expect("fits"),
        )
    };
    let section = bytes
        .get(pos..pos + len)
        .expect("the section is in the file");
    let mut meta = Metadata::from_slice(&crate::Slice::from(section))?;
    meta.version = META_VERSION - 1;
    let mut forged = Vec::new();
    meta.encode_into(&mut forged)?;
    bytes
        .get_mut(pos..pos + len)
        .expect("the section is in the file")
        .copy_from_slice(&forged);
    std::fs::write(&blob, &bytes)?;
    crate::test_forge::forge_section_omitted(&blob, b"frames")?;
    let before = std::fs::read(&blob)?;

    let err = match config().repair() {
        Ok(report) => panic!(
            "repair must refuse a blob file it cannot read rather than rebuild without it: \
             {report:?}",
        ),
        Err(e) => e,
    };
    assert!(
        matches!(
            err,
            crate::Error::UnsupportedFormat {
                part: crate::FormatPart::BlobFiles,
                ..
            }
        ),
        "repair must propagate the format refusal, not grade the file as damaged: {err:?}",
    );
    assert_eq!(
        std::fs::read(&blob)?,
        before,
        "repair must leave the refused blob file exactly as it found it",
    );
    Ok(())
}

/// A blob file of an earlier layout is a format this engine does not read: a
/// repair refuses it as such and leaves it exactly as it found it, never
/// grading it damaged and setting it aside with the values it holds.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repairing_a_blob_file_of_an_earlier_layout_refuses_and_keeps_it() -> crate::Result<()> {
    use crate::vlog::blob_file::meta::{META_VERSION, Metadata};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    {
        let tree = config().open()?;
        for i in 0..8_u32 {
            tree.insert(format!("k{i:04}"), vec![b'a'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&StdFs, dir.path())?;

    // The file's metadata stamped with the layout version before this one,
    // its bytes otherwise as written.
    let blob = dir.path().join(crate::file::BLOBS_FOLDER).join("0");
    let mut bytes = std::fs::read(&blob)?;
    let (pos, len) = {
        let reader = crate::sfa::Reader::new(&blob)?;
        let meta = reader
            .toc()
            .section(b"meta")
            .expect("a blob file has metadata");
        (
            usize::try_from(meta.pos()).expect("fits"),
            usize::try_from(meta.len()).expect("fits"),
        )
    };
    let section = bytes
        .get(pos..pos + len)
        .expect("the section is in the file");
    let mut meta = Metadata::from_slice(&crate::Slice::from(section))?;
    meta.version = META_VERSION - 1;
    let mut forged = Vec::new();
    meta.encode_into(&mut forged)?;
    assert_eq!(forged.len(), len, "the version is one byte either way");
    bytes
        .get_mut(pos..pos + len)
        .expect("the section is in the file")
        .copy_from_slice(&forged);
    std::fs::write(&blob, &bytes)?;

    let err = match config().repair() {
        Ok(report) => panic!(
            "repair must refuse a blob file it cannot read rather than rebuild without it: \
             {report:?}",
        ),
        Err(e) => e,
    };
    assert!(
        matches!(
            err,
            crate::Error::UnsupportedFormat {
                part: crate::FormatPart::BlobFiles,
                found: Some(found),
                ..
            } if found == META_VERSION - 1
        ),
        "repair must propagate the format refusal, not grade the file as damaged: {err:?}",
    );
    assert_eq!(
        std::fs::read(&blob)?,
        bytes,
        "repair must leave the refused blob file exactly as it found it",
    );
    Ok(())
}

/// `repair_with_salvage` must QUARANTINE (not salvage) an SST whose TOC HIDES a
/// deletion section: an omitted `range_tombstones` entry makes the parsed table
/// report NO tombstones, so the positional salvage walk would re-emit the keys
/// the tombstone covered as LIVE — resurrecting data the deletion suppressed.
/// Unlike a corrupt-but-present deletion section (which the salvage guard
/// catches on the parsed state), a hidden section is invisible to that guard;
/// the catalogue tiling gap is the only trace, so the repair verdict must
/// refuse salvage before it reopens the forged catalogue.
#[test]
fn repair_with_salvage_drops_a_toc_hidden_range_tombstone_sst() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        // The range tombstone gives the SST the optional `range_tombstones`
        // section whose hiding resurrects the keys it covers.
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Drop the `range_tombstones` TOC entry: the parsed table now reports no
    // tombstones (the covered keys look live), and the only out-of-band trace
    // is the gap the omission leaves in the section tiling.
    crate::test_forge::forge_section_omitted(&sst, b"range_tombstones")?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;

    assert_eq!(
        report.salvaged, 0,
        "salvage must not re-emit a TOC-hidden tombstone's covered keys as \
         live: {:?}",
        report.unreadable_files,
    );
    assert_eq!(report.recovered, 0, "no table joins the rebuilt manifest");
    assert_eq!(
        report.unreadable_files.len(),
        1,
        "the hidden-deletion table is reported unreadable: {:?}",
        report.unreadable_files,
    );
    // Pin the specific gate: a whole-file recovery failure would drop the table
    // with the same counts, so require the refusal to name the TOC-concealment
    // check rather than accepting any exclusion path.
    assert!(
        report
            .unreadable_files
            .iter()
            .any(|(_, reason)| reason.contains("may hide deletion metadata")),
        "the refusal must come from the TOC concealment gate: {:?}",
        report.unreadable_files,
    );
    // The original SST is set aside for inspection, not left in `tables/`
    assert!(
        !tables.join("0").exists(),
        "the dropped table's file must not stay in tables/ as an orphan the \
         next open has to sweep: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// The resurrection-on counterpart of
/// [`repair_with_salvage_drops_a_toc_hidden_range_tombstone_sst`], pinning
/// the boundary between POLICY and MECHANISM. The resurrection flag governs
/// policy (keep possibly-superseded data vs drop it), but it cannot exceed what
/// salvage can mechanically rebuild: salvage cannot re-emit a range-tombstone
/// table, so a TOC-hidden range tombstone is excluded whatever the flag. Flag-on
/// still routes it through salvage (rather than the pre-emptive concealment
/// gate), salvage reports the table unsalvageable, and the tree opens without
/// it. The outcome is a valid tree with no manual step, not a resurrection: the
/// flag opens the door, but there is no re-emitter behind it for range
/// tombstones. (The flag's observable effect lives on the delete-bitmap path,
/// where salvage CAN re-emit.)
#[test]
fn repair_with_resurrection_still_excludes_a_toc_hidden_range_tombstone_sst() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    crate::test_forge::forge_section_omitted(&sst, b"range_tombstones")?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_resurrection(true, true)?;
    // Flag-on cannot conjure a range-tombstone re-emitter salvage does not have:
    // the table is excluded, but the tree is still valid and needs no manual step.
    assert_eq!(
        report.recovered, 0,
        "salvage cannot re-emit a range-tombstone table, so flag-on still excludes it: {:?}",
        report.unreadable_files,
    );
    assert_eq!(report.unreadable, 1, "{:?}", report.unreadable_files);
    // The exclusion now comes from salvage's mechanical refusal, not the
    // pre-emptive concealment gate: the flag DID route it to salvage.
    assert!(
        report
            .unreadable_files
            .iter()
            .any(|(_, reason)| reason.contains("range tombstones")),
        "flag-on routes to salvage, which reports the range-tombstone table \
         unsalvageable: {:?}",
        report.unreadable_files,
    );
    // A valid tree opens with the table absent (no key of it survives) and no
    // manual recovery step.
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    assert!(
        tree.get(b"k00000", crate::MAX_SEQNO)?.is_none(),
        "the whole excluded table is absent, not partially resurrected",
    );
    Ok(())
}

/// `repair_with_salvage` must QUARANTINE (not salvage) a table whose
/// `range_tombstones` section is RENAMED to another recognized name (here
/// `filter_tli`) with its block role re-stamped to match. The catalogue stays
/// uniquely named and perfectly tiled, so the deletion-hiding TOC check clears
/// it, but the relabeled section is graded corrupt (its bytes are not a filter
/// index) and salvage would DISCARD it while re-emitting the covered keys as
/// live, resurrecting the deletion. A corrupt REBUILDABLE side section must
/// fail closed: it may be a relabeled deletion salvage cannot see.
#[test]
fn repair_with_salvage_drops_a_range_tombstone_renamed_to_a_rebuildable_section()
-> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::table::block::BlockType;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Rename `range_tombstones` -> `filter_tli` and re-stamp its block role to
    // Index: the parsed table now reports no tombstones, and the catalogue is
    // uniquely named and tiled.
    crate::test_forge::forge_duplicate_section_name(
        &sst,
        b"range_tombstones",
        b"filter_tli",
        BlockType::Index,
    )?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;

    assert_eq!(
        report.salvaged, 0,
        "a relabeled range_tombstones must not be salvaged into a live copy: {:?}",
        report.unreadable_files,
    );
    assert_eq!(report.recovered, 0, "no table joins the rebuilt manifest");
    // Pin the specific gate: a generic whole-file recovery failure would
    // drop the table with the same counts. This table carried a range tombstone, so
    // the persisted-count cross-check refuses it (ahead of the degraded-section
    // flag, which a delete-free relabel exercises separately).
    assert!(
        report
            .unreadable_files
            .iter()
            .any(|(_, reason)| reason.contains("range tombstones")),
        "the refusal must come from the range-tombstone gate: {:?}",
        report.unreadable_files,
    );
    assert!(
        !dir.path().join("tables").join("0").exists(),
        "the relabeled table is dropped and its file removed: {:?}",
        report.unreadable_files,
    );
    Ok(())
}

/// A tail meta whose ECC descriptor is forged to a DIFFERENT recognized
/// scheme (here: `Off`) while its table id stays valid must not dictate the
/// walk's trailer sizing: the probe must arbitrate against the intact MID
/// mirror, and when two decodable copies disagree, fail safe (skip the
/// ECC-dependent sections with a warning, plus the single mirror-divergence
/// finding) instead of mis-walking parity bytes as block headers and
/// condemning a healthy SST.
#[cfg(feature = "page_ecc")]
#[test]
fn verify_probe_distrusts_disagreeing_recognized_ecc_descriptors() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("7");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    {
        let mut w = Writer::new(sst.clone(), 7, 0, Arc::clone(&fs))?
            .use_ecc(Some(crate::table::block::EccParams::RS_4_2));
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Forge ONLY the tail descriptor to canonical `Off` (a RECOGNIZED
    // state); the id stays valid, so the expected-id cross-check passes,
    // and the MID mirror keeps the true RS descriptor.
    forge_tail_meta_table_id(&sst, None, Some([0u8, 0, 0, 0]))?;

    let report = crate::verify::verify_sst_file_with_fs(&fs, &sst);
    // The forged tail IS a real finding: the full mirror comparison reports
    // the divergence. What must NOT happen is the walk mis-sizing every
    // parity trailer as a block header and condemning the data blocks — so
    // the only error is the single mirror-divergence finding, never a
    // HeaderCorrupted storm.
    assert!(
        report
            .errors
            .iter()
            .all(|e| matches!(e, crate::verify::BlockVerifyError::TocCorrupted { .. })),
        "a forged recognized descriptor must not condemn the data blocks — \
         the walk mis-sizes every parity trailer as a block header: {report:?}",
    );
    assert_eq!(
        report.errors.len(),
        1,
        "exactly the mirror-divergence finding: {report:?}",
    );
    assert!(
        report
            .warnings
            .iter()
            .any(|w| matches!(w, crate::verify::BlockVerifyWarning::UnrecognizedEcc { .. })),
        "disagreeing decodable descriptors must surface as an \
         indeterminate-ECC warning: {report:?}",
    );
    Ok(())
}

/// The per-KV gate must run BEFORE the parity-only degradation arm: on a
/// footer-bearing Page-ECC SST, a stale footer behind a re-stamped block
/// checksum also leaves the parity trailer mismatched, so the walk reports
/// ONLY `EccParityMismatch` and the verdict graded the table
/// `DegradedButReadable` — with range tombstones (which salvage refuses to
/// re-emit) the keep-decision then rebuilt the manifest around an entry
/// whose per-KV digest is known stale, instead of dropping the table as
/// corrupt.
#[cfg(feature = "page_ecc")]
#[test]
fn repair_grades_a_stale_kv_footer_corrupt_over_parity_only_degradation() -> crate::Result<()> {
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, UserKey, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A footer-bearing Page-ECC SST WITH a range tombstone, so salvage
    // refuses it and the keep-decision path is the one under test.
    {
        use crate::runtime_config::{ChecksumAlgorithm, KvChecksumPolicy};

        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?
            .use_ecc(Some(crate::table::block::EccParams::RS_4_2))
            .use_kv_checksums(KvChecksumPolicy::AllLevels, ChecksumAlgorithm::Xxh3_64);
        for i in 0..8u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        w.write_range_tombstone(RangeTombstone::new(
            UserKey::from(b"k00002".as_slice()),
            UserKey::from(b"k00005".as_slice()),
            2,
        ));
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Stale footer + re-stamped block checksum: the parity trailer (not
    // re-stamped) now mismatches too, so the walk reports ONLY
    // EccParityMismatch while the block checksum reads clean.
    crate::test_forge::forge_stale_kv_footer(&sst)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;

    // The table is KNOWN corrupt (stale per-KV digest), and salvage cannot
    // re-emit its range tombstones: it must be dropped, never kept as a merely
    // parity-degraded table.
    assert_eq!(
        report.recovered, 0,
        "a stale-footer table must not be kept as parity-only degradation: {report:?}",
    );
    assert_eq!(
        report.unreadable, 1,
        "the corrupt table is reported and dropped: {report:?}",
    );
    Ok(())
}

/// The repair verdict must not declare a table clean on block checksums
/// alone: a STALE per-KV footer behind a re-stamped block checksum passes
/// the out-of-band walk, so repair would record a fresh whole-file digest
/// over a table `verify_kv_checksums` rejects — while the salvage row path
/// (which repair skipped) validates footers and would have dropped the
/// forged block.
#[test]
fn repair_routes_a_stale_kv_footer_through_salvage() -> crate::Result<()> {
    use crate::runtime_config::KvChecksumPolicy;
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;

    // Flush one footer-bearing, uncompressed SST.
    let sst_path = {
        let crate::AnyTree::Standard(tree) = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_compression_policy(crate::config::CompressionPolicy::all(
            crate::CompressionType::None,
        ))
        .open()?
        else {
            unreachable!("standard tree configured");
        };
        tree.update_runtime_config(|c| c.kv_checksums = KvChecksumPolicy::AllLevels)?;
        for i in 0u64..500 {
            tree.insert(format!("key-{i:06}"), format!("v{i:06}"), i);
        }
        tree.flush_active_memtable(500)?;
        let binding = tree.version_history.read().latest_version();
        let Some(table) = binding.version.iter_tables().next() else {
            panic!("flush produced one table");
        };
        (*table.path).clone()
    };

    // Forge a stale footer behind a re-stamped block checksum so the
    // block-level walk reads clean while per-KV verification rejects it.
    crate::test_forge::forge_stale_kv_footer(&sst_path)?;

    // Repair with salvage: the verdict must route the table through
    // salvage (which drops the forged block) instead of recording a fresh
    // digest over content the per-KV scrub rejects.
    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 1,
        "the stale-footer table must be routed through salvage: {report:?}",
    );

    // The salvaged copy passes per-KV verification (the forged block was
    // dropped, not laundered into the copy).
    let crate::AnyTree::Standard(tree) = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?
    else {
        unreachable!("standard tree configured");
    };
    crate::verify::verify_kv_checksums(&tree)?;
    Ok(())
}

/// A FOOTER-LESS SST whose data block declares more entries than it decodes
/// (a re-stamped trailer item count) must be routed through salvage, not
/// graded Clean. `verify_kv_checksums` is a no-op without footers and the
/// out-of-band walk verifies only the outer frame, so only a full-decode
/// completeness check catches the truncated tail before repair rebuilds the
/// manifest around a block whose keys a later scan silently omits.
#[test]
fn repair_routes_an_under_decoding_footerless_block_through_salvage() -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;

    // Flush one uncompressed, FOOTER-LESS SST (default kv_checksums = Off).
    let sst_path = {
        let crate::AnyTree::Standard(tree) = Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_compression_policy(crate::config::CompressionPolicy::all(
            crate::CompressionType::None,
        ))
        .open()?
        else {
            unreachable!("standard tree configured");
        };
        for i in 0u64..500 {
            tree.insert(format!("key-{i:06}"), format!("v{i:06}"), i);
        }
        tree.flush_active_memtable(500)?;
        let binding = tree.version_history.read().latest_version();
        let Some(table) = binding.version.iter_tables().next() else {
            panic!("flush produced one table");
        };
        (*table.path).clone()
    };

    // Inflate the first data block's trailer item count behind a re-stamped
    // block checksum: iteration yields fewer entries than declared.
    crate::test_forge::forge_inflated_item_count(&sst_path)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 1,
        "the under-decoding footer-less table must be routed through salvage: {report:?}",
    );
    Ok(())
}

/// `is_corruption` grades a block-verify result for the salvage gate. Only the
/// transient allowlist (`Interrupted`, `WouldBlock`) aborts the repair for a
/// retry; a PERSISTENT I/O failure — a genuine bad sector, or a structural
/// corruption that surfaces as `Io(Other)` on some platforms (e.g. Windows
/// negative-seek) — is not resolved by a retry, so it must be graded as
/// corruption (`Ok(true)`) and routed to salvage rather than aborting the whole
/// repair and permanently stranding every other healthy table.
#[test]
fn is_corruption_routes_a_persistent_io_to_salvage() {
    let persistent = crate::Error::Io(crate::io::Error::other("bad sector"));
    assert!(
        matches!(super::is_corruption(Err(persistent)), Ok(true)),
        "a persistent I/O failure must grade as corruption, not abort the repair",
    );
}

/// The mirror of [`is_corruption_routes_a_persistent_io_to_salvage`]: a genuine
/// transient failure still aborts the repair so the caller can retry, rather
/// than dropping a healthy block into a partial salvaged replacement.
#[test]
fn is_corruption_aborts_the_repair_on_a_transient_io() {
    let transient = crate::Error::Io(crate::io::Error::from_kind(
        crate::io::ErrorKind::Interrupted,
    ));
    assert!(
        super::is_corruption(Err(transient)).is_err(),
        "a transient I/O failure must propagate so the repair can retry",
    );
}

/// Manifest-loss repair of a tight-space-punched blob file must restore the
/// live-data frontier from the punch geometry: the manifest's
/// `blob_restrictions` record is the frontier's only durable copy, and a repair
/// that rebuilds the blob with frontier `0` (plus a whole-file digest over the
/// zeroed prefix) leaves a later relocation scan starting inside the punched
/// region. The frontier is a byte offset at a frame boundary, so — unlike the
/// SST bound, which is a key and needs its sidecar — the geometry recovers it
/// EXACTLY: the zeroed run from the data-section start ends where a valid
/// frame decodes.
///
/// The second live frame's value is ALL ZEROS: the probe must anchor on frame
/// structure, never on zero runs alone, so a zero-filled payload inside the
/// live suffix cannot move the frontier.
fn write_three_frame_blob(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    path: &std::path::Path,
) -> crate::Result<()> {
    let fs_dyn: std::sync::Arc<dyn crate::fs::Fs> = memfs.clone();
    // Each value a frame of its own.
    let mut w = crate::vlog::blob_file::writer::Writer::new(path, 0, 0, &*fs_dyn)?.use_frame_sizes(
        crate::vlog::blob_file::writer::FrameSizes {
            block_target: 0,
            chunk_size: 1 << 20,
        },
    );
    w.write(b"a", 1, &[b'x'; 300])?;
    w.write(b"b", 2, &[b'y'; 300])?;
    w.write(b"c", 3, &[b'z'; 300])?;
    w.finish()?;
    Ok(())
}

/// Opens the file's meta section and runs the frame validation over it, the
/// way `recover_blob_files` does — it already holds that handle for the
/// identity check, so the validation takes it rather than re-reading the same
/// section per file.
fn validate_frames(
    config: &crate::Config,
    path: &std::path::Path,
    blob_id: crate::vlog::BlobFileId,
    live_data_start: u64,
) -> crate::Result<Option<super::BlobLiveTotals>> {
    let handle = crate::vlog::recover_blob_file(
        path,
        blob_id,
        crate::Checksum::from_raw(0),
        0,
        &config.fs,
        #[cfg(zstd_any)]
        &config.current_zstd_dictionaries(),
    )?;
    #[cfg(zstd_any)]
    let dict = super::blob_file_dictionary(config, path, handle.meta())?;
    super::validate_blob_frames(
        config,
        path,
        blob_id,
        live_data_start,
        &handle,
        #[cfg(zstd_any)]
        dict.as_ref(),
    )
}

fn blob_validation_config(memfs: std::sync::Arc<crate::fs::MemFs>) -> crate::Config {
    crate::Config::new(
        std::path::PathBuf::from("/db"),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
}

/// A blob file whose stored metadata id disagrees with its FILE NAME is a
/// renamed or swapped file, not damaged content: publishing it under the
/// filename's id would resolve existing SST handles into foreign frames
/// (failed reads, or another generation's value when the key matches), and
/// salvaging it would re-emit the foreign records under that id — laundering
/// the swap. Repair must leave such a file out of the manifest and remove it
/// once that manifest is durable.
#[test]
fn blob_recovery_discards_a_file_whose_metadata_id_disagrees() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    memfs.create_dir_all(&blobs)?;
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    for id in 0u64..2 {
        let path = blobs.join(id.to_string());
        let mut w = crate::vlog::blob_file::writer::Writer::new(&path, id, 0, &*fs_dyn)?;
        w.write(b"a", 1, &[b'x'; 200])?;
        w.finish()?;
    }
    // Swap the two files' NAMES: each file's content (and stored metadata id)
    // now belongs to the other name.
    let (zero, one, tmp) = (blobs.join("0"), blobs.join("1"), blobs.join("swap-tmp"));
    memfs.rename(&zero, &tmp)?;
    memfs.rename(&one, &zero)?;
    memfs.rename(&tmp, &one)?;

    let config = blob_validation_config(Arc::clone(&memfs));
    let mut published =
        super::PublishedBlobReplacements::new(&config, crate::tree::inner::get_next_tree_id());
    let recovery =
        super::recover_blob_files(&config, &mut published, &(0..10).collect(), None, None)?;
    published.disarm();
    assert!(
        recovery.files.is_empty(),
        "no swapped file may be published under its filename's id",
    );
    assert_eq!(
        recovery.unreadable.len(),
        2,
        "both swapped files are set aside: {:?}",
        recovery.unreadable,
    );
    assert!(
        recovery
            .unreadable
            .iter()
            .all(|(_, reason)| reason.contains("disagrees")),
        "the reason names the id mismatch: {:?}",
        recovery.unreadable,
    );
    assert_eq!(
        recovery.discard.len(),
        2,
        "both are queued for removal once the manifest is durable: {:?}",
        recovery.discard,
    );
    Ok(())
}

/// Individually checksum-valid blob frames REORDERED on disk must fail frame
/// validation: every blob reader and the relocation merge scanner rely on the
/// sorted-by-internal-key contract, so a blessed out-of-order file corrupts a
/// later relocation's pointer association. Same regression rule the blob
/// salvage walk applies.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_frame_validation_rejects_reordered_frames() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    memfs.create_dir_all(&root)?;
    let path = root.join("0");
    write_three_frame_blob(&memfs, &path)?;

    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    let (a, b) = (
        entries.first().expect("frame a"),
        entries.get(1).expect("frame b"),
    );
    assert_eq!(
        a.frame_end - a.offset,
        b.frame_end - b.offset,
        "equal-length frames swap cleanly",
    );
    // Swap the first two frames byte-for-byte: each frame's checksum is
    // self-contained, so both stay individually valid — only the order breaks.
    let frame = |e: &crate::vlog::blob_file::scanner::ScanEntry| -> crate::Result<Vec<u8>> {
        Ok(crate::file::read_exact(
            &*memfs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?,
            e.offset,
            usize::try_from(e.frame_end - e.offset).expect("frame fits usize"),
        )?
        .to_vec())
    };
    let (bytes_a, bytes_b) = (frame(a)?, frame(b)?);
    {
        let mut f = memfs.open(
            &path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        f.seek(SeekFrom::Start(a.offset))?;
        f.write_all(&bytes_b)?;
        f.write_all(&bytes_a)?;
    }

    let config = blob_validation_config(memfs);
    assert!(
        validate_frames(&config, &path, 0, 0)?.is_none(),
        "reordered (individually valid) frames must fail validation",
    );
    Ok(())
}

/// A compressed frame whose checksum was RE-STAMPED over an undecodable
/// payload frames cleanly (the checksum covers only the on-disk bytes), yet
/// every live read of the value fails. Frame validation must decompress each
/// payload before accepting the file — otherwise the rebuilt manifest
/// launders exactly the corruption its digest is supposed to expose.
// Needs a compressor: the whole point is a COMPRESSED payload whose frame
// checksum was restamped, which cannot be built without one.
#[cfg(feature = "lz4")]
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_frame_validation_rejects_a_restamped_compressed_payload() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    memfs.create_dir_all(&root)?;
    let path = root.join("0");
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    {
        let mut w = crate::vlog::blob_file::writer::Writer::new(&path, 0, 0, &*fs_dyn)?
            .use_compression(crate::CompressionType::Lz4);
        w.write(b"a", 1, b"compressible compressible compressible")?;
        w.finish()?;
    }

    // Overwrite the compressed payload with same-length garbage and RE-STAMP
    // the payload checksum (xxh3-128 over the stored payload, seeded with the
    // header CRC), so the frame verifies while the payload no longer
    // decompresses.
    let entry = crate::vlog::BlobFileScanner::new(&path, &*fs_dyn, 0)?
        .next()
        .expect("one frame")?;
    let frame_bytes = crate::file::read_exact(
        &*memfs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?,
        entry.offset,
        usize::try_from(entry.frame_end - entry.offset).expect("fits"),
    )?
    .to_vec();
    let header = crate::vlog::blob_file::frame::parse_header(&frame_bytes)?;
    assert!(!header.is_raw(), "fixture: the payload is compressed");
    let entries_end = crate::vlog::blob_file::frame::FRAME_HEADER_LEN + header.entries_len as usize;
    let garbage = vec![0xA5u8; frame_bytes.len() - entries_end];
    let restamped = xxhash_rust::xxh3::xxh3_128_with_seed(&garbage, u64::from(header.header_crc));
    {
        let mut f = memfs.open(
            &path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        // The payload checksum, the header's last field.
        f.seek(SeekFrom::Start(entry.offset + 32))?;
        f.write_all(&restamped.to_le_bytes())?;
        f.seek(SeekFrom::Start(entry.offset + entries_end as u64))?;
        f.write_all(&garbage)?;
    }
    // The codec-free check (framing and checksum) accepts the tampered frame:
    // the whole point is that those checks cannot see this shape.
    let tampered = crate::file::read_exact(
        &*memfs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?,
        entry.offset,
        frame_bytes.len(),
    )?;
    assert!(
        crate::vlog::blob_file::frame::verify_frame(&tampered).is_ok(),
        "fixture: the restamped frame must still pass the codec-free check",
    );

    let config = blob_validation_config(memfs);
    assert!(
        validate_frames(&config, &path, 0, 0)?.is_none(),
        "a checksum-restamped, undecodable compressed payload must fail validation",
    );
    Ok(())
}

/// A checksum-valid metadata block whose COUNTERS lie must fail frame
/// validation: blob GC's dead-file arithmetic trusts the recorded
/// uncompressed byte total, so an understated value lets `is_dead` reclaim a
/// file whose uncounted frames are still referenced. The scanned frames are
/// the ground truth; the metadata must agree with them.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_frame_validation_rejects_lying_metadata_counters() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    memfs.create_dir_all(&root)?;
    let victim = root.join("0");
    let donor = root.join("donor");

    // Same id, same key lengths, all-equal metadata field WIDTHS — but the
    // donor holds fewer frames, so its (block-checksum-valid) metadata
    // understates the victim's counters once transplanted.
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    write_three_frame_blob(&memfs, &victim)?;
    {
        let mut w = crate::vlog::blob_file::writer::Writer::one_frame_each(&donor, 0, 0, &*fs_dyn)?;
        w.write(b"a", 1, &[b'x'; 300])?;
        w.write(b"c", 3, &[b'z'; 300])?;
        w.finish()?;
    }
    let section = |path: &std::path::Path| -> crate::Result<(u64, u64)> {
        let mut f = memfs.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        let meta = reader.toc().section(b"meta").expect("meta section");
        Ok((meta.pos(), meta.len()))
    };
    let (victim_pos, victim_len) = section(&victim)?;
    let (donor_pos, donor_len) = section(&donor)?;
    assert_eq!(
        victim_len, donor_len,
        "equal-width metadata transplants cleanly"
    );
    let donor_meta = crate::file::read_exact(
        &*memfs.open(&donor, &crate::fs::FsOpenOptions::new().read(true))?,
        donor_pos,
        usize::try_from(donor_len).expect("fits"),
    )?
    .to_vec();
    {
        let mut f = memfs.open(
            &victim,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        f.seek(SeekFrom::Start(victim_pos))?;
        f.write_all(&donor_meta)?;
    }

    let config = blob_validation_config(memfs);
    assert!(
        validate_frames(&config, &victim, 0, 0)?.is_none(),
        "metadata counters disagreeing with the scanned frames must fail validation",
    );
    Ok(())
}

/// A PUNCHED blob file's metadata describes the whole original file while the
/// scan covers only the live suffix, so exact-equality checks are impossible —
/// but the subset relation still bounds the metadata from BELOW: its item and
/// byte totals must be at least the suffix totals and its key range must
/// contain the scanned suffix. Understated totals are what blob GC's dead-file
/// arithmetic trusts, so blessing them lets `is_dead` reclaim a file whose
/// uncounted frames are still referenced.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_frame_validation_rejects_understated_metadata_on_a_punched_file() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    memfs.create_dir_all(&root)?;
    let victim = root.join("0");
    let donor = root.join("donor");

    // The donor holds ONE frame, so its (block-checksum-valid) metadata
    // understates even the victim's two-frame live SUFFIX once transplanted.
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    write_three_frame_blob(&memfs, &victim)?;
    {
        let mut w = crate::vlog::blob_file::writer::Writer::one_frame_each(&donor, 0, 0, &*fs_dyn)?;
        w.write(b"a", 1, &[b'x'; 300])?;
        w.finish()?;
    }
    // Scanning resumes at the second frame — the shape a tight-space punch of
    // the first frame leaves behind (no actual hole is needed here; the
    // frontier alone selects the suffix).
    let suffix_start = crate::vlog::BlobFileScanner::new(&victim, &*fs_dyn, 0)?
        .next()
        .expect("first frame")?
        .frame_end;

    let config = blob_validation_config(Arc::clone(&memfs));
    assert!(
        validate_frames(&config, &victim, 0, suffix_start)?.is_some(),
        "fixture: the untampered punched file must pass validation",
    );

    let section = |path: &std::path::Path| -> crate::Result<(u64, u64)> {
        let mut f = memfs.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        let meta = reader.toc().section(b"meta").expect("meta section");
        Ok((meta.pos(), meta.len()))
    };
    let (victim_pos, victim_len) = section(&victim)?;
    let (donor_pos, donor_len) = section(&donor)?;
    assert_eq!(
        victim_len, donor_len,
        "equal-width metadata transplants cleanly"
    );
    let donor_meta = crate::file::read_exact(
        &*memfs.open(&donor, &crate::fs::FsOpenOptions::new().read(true))?,
        donor_pos,
        usize::try_from(donor_len).expect("fits"),
    )?
    .to_vec();
    {
        let mut f = memfs.open(
            &victim,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        f.seek(SeekFrom::Start(victim_pos))?;
        f.write_all(&donor_meta)?;
    }

    assert!(
        validate_frames(&config, &victim, 0, suffix_start)?.is_none(),
        "metadata understating the live suffix must fail validation on a punched file",
    );
    Ok(())
}

/// The RANGE half of the punched-file lower-bound check, isolated from the
/// counter half: the donor's metadata counts exactly as many items and bytes
/// as the victim's live suffix, but its key range ends BELOW the suffix's
/// last key — so only the containment requirement can reject the transplant.
/// A key range that fails to contain the live suffix mislocates the file in
/// every range-based pruning decision built on the rebuilt manifest.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_frame_validation_rejects_a_range_not_containing_the_punched_suffix() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    memfs.create_dir_all(&root)?;
    let victim = root.join("0");
    let donor = root.join("donor");

    // Two frames of the SAME sizes as the victim's live suffix (`b`, `c` at
    // 300 bytes each), so item and byte totals match exactly — but the
    // donor's max key `b` sits below the suffix's last key `c`.
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    write_three_frame_blob(&memfs, &victim)?;
    {
        let mut w = crate::vlog::blob_file::writer::Writer::one_frame_each(&donor, 0, 0, &*fs_dyn)?;
        w.write(b"a", 1, &[b'x'; 300])?;
        w.write(b"b", 2, &[b'y'; 300])?;
        w.finish()?;
    }
    let suffix_start = crate::vlog::BlobFileScanner::new(&victim, &*fs_dyn, 0)?
        .next()
        .expect("first frame")?
        .frame_end;

    let section = |path: &std::path::Path| -> crate::Result<(u64, u64)> {
        let mut f = memfs.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        let meta = reader.toc().section(b"meta").expect("meta section");
        Ok((meta.pos(), meta.len()))
    };
    let (victim_pos, victim_len) = section(&victim)?;
    let (donor_pos, donor_len) = section(&donor)?;
    assert_eq!(
        victim_len, donor_len,
        "equal-width metadata transplants cleanly"
    );
    let donor_meta = crate::file::read_exact(
        &*memfs.open(&donor, &crate::fs::FsOpenOptions::new().read(true))?,
        donor_pos,
        usize::try_from(donor_len).expect("fits"),
    )?
    .to_vec();
    {
        let mut f = memfs.open(
            &victim,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        f.seek(SeekFrom::Start(victim_pos))?;
        f.write_all(&donor_meta)?;
    }

    let config = blob_validation_config(memfs);
    assert!(
        validate_frames(&config, &victim, 0, suffix_start)?.is_none(),
        "a key range not containing the scanned suffix must fail validation \
         even when the item and byte totals satisfy the lower bounds",
    );
    Ok(())
}

#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_recovery_derives_the_frontier_of_a_punched_blob_file() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    memfs.create_dir_all(&blobs)?;
    let punched_path = blobs.join("0");
    let whole_path = blobs.join("1");

    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    for (id, path) in [(0u64, &punched_path), (1u64, &whole_path)] {
        let mut w = crate::vlog::blob_file::writer::Writer::one_frame_each(path, id, 0, &*fs_dyn)?;
        w.write(b"a", 1, &[b'x'; 300])?;
        w.write(b"b", 2, &vec![0u8; 400])?; // zero payload in the live suffix
        w.write(b"c", 3, &[b'y'; 300])?;
        w.finish()?;
    }

    // Frontier = the first frame's end boundary (what a tight-space slice
    // records after relocating frame 0), data start from the SFA TOC.
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&punched_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 3, "three frames written");
    let frontier = entries.first().expect("first frame").frame_end;
    let data_start = {
        let mut file = fs_dyn.open(&punched_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };

    // The tight-space punch: the consumed prefix reads as zeros.
    memfs.punch_hole(&punched_path, data_start, frontier - data_start)?;

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs);

    let mut published =
        super::PublishedBlobReplacements::new(&config, crate::tree::inner::get_next_tree_id());
    let recovery =
        super::recover_blob_files(&config, &mut published, &(0..10).collect(), None, None)?;
    published.disarm();
    let (files, unreadable) = (recovery.files, recovery.unreadable);
    assert!(
        unreadable.is_empty(),
        "both blob files recover: {unreadable:?}"
    );
    assert_eq!(files.len(), 2, "both blob files recovered");
    let punched = files.iter().find(|f| f.id() == 0).expect("punched file");
    let whole = files.iter().find(|f| f.id() == 1).expect("whole file");

    assert_eq!(
        punched.live_data_start(),
        frontier,
        "repair must derive the punched file's frontier from its geometry"
    );
    let suffix_digest = crate::Checksum::from_raw(super::compute_table_checksum_from(
        &*config.fs,
        &punched_path,
        frontier,
    )?);
    assert_eq!(
        punched.checksum(),
        suffix_digest,
        "the recorded digest must cover the live suffix, not the zeroed prefix"
    );

    assert_eq!(
        whole.live_data_start(),
        0,
        "an unpunched file keeps the whole-file frontier"
    );
    Ok(())
}

/// A PARTIALLY punched blob file recovers with its whole-file metadata, so
/// the rebuilt manifest's garbage accounting must be SEEDED with the punched
/// prefix: those frames can never be observed by a future compaction, so
/// with an empty fragmentation map the recorded stale bytes stay below the
/// metadata totals forever and `is_dead` can never retire the file — even
/// after every surviving suffix handle is dropped.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_seeds_garbage_accounting_for_a_punched_blob_prefix() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;

    let open_config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        // Every value a frame of its own, so two values make a prefix.
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(16)
                .block_size(0),
        ))
    };
    {
        let tree = match open_config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(
                format!("k{i:04}").as_bytes(),
                alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64],
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0)?;
    }

    // Punch the first TWO frames — the shape a tight-space relocation leaves
    // after consuming a prefix — and record the prefix's expected garbage.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = blobs.join("0");
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 8, "eight separated values");
    let prefix: Vec<_> = entries.iter().take(2).collect();
    let frontier = prefix.last().expect("two frames").frame_end;
    let prefix_bytes: u64 = prefix.iter().map(|e| u64::from(e.uncompressed_len)).sum();
    // What the two frames take, headers and entries included.
    let prefix_on_disk: u64 = prefix.iter().map(|e| e.frame_end - e.offset).sum();
    let data_start = {
        let mut f = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    remove_manifest(&*memfs, &root)?;

    open_config().repair()?;

    let tree = match open_config().open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    let binding = tree.index.version_history.read().latest_version();
    let entry = binding.version.gc_stats().get(&0).copied();
    let entry = entry.expect(
        "the rebuilt manifest must seed garbage accounting for the punched prefix, \
         or the file can never be retired by blob GC",
    );
    assert_eq!(entry.bytes, prefix_bytes, "stale uncompressed bytes");
    assert_eq!(entry.on_disk_bytes, prefix_on_disk, "stale on-disk bytes");
    assert_eq!(entry.block_bytes, 0, "no value of the file shares a block");
    assert_eq!(entry.len, 2, "two punched-away records");
    Ok(())
}

/// [`repair_seeds_garbage_accounting_for_a_punched_blob_prefix`] for values
/// that share blocks: a punched block's values are seeded as block bytes, their
/// entries uncompressed, so their share of the file's blocks is what the file
/// is charged, and none as frames of their own.
#[cfg(feature = "lz4")]
#[test]
fn repair_seeds_a_punched_block_prefix_as_block_bytes() -> crate::Result<()> {
    // Blocks of four 64-byte values each, an entry of 83 bytes with its
    // 14-byte header and five-byte key.
    let block = punched_first_block_is_seeded(crate::CompressionType::Lz4, 8, 340)?;
    assert_eq!(block, 4, "the first block holds four values");
    Ok(())
}

/// [`repair_seeds_a_punched_block_prefix_as_block_bytes`] for a file that
/// compresses nothing, whose small values are packed: a punched packed block's
/// records are seeded as block bytes as they lie.
#[test]
fn repair_seeds_a_punched_packed_prefix_as_block_bytes() -> crate::Result<()> {
    // Packed blocks of four 64-byte values each, a record of 96 bytes with
    // its 27-byte fixed part and five-byte key.
    let block = punched_first_block_is_seeded(crate::CompressionType::None, 8, 340)?;
    assert_eq!(block, 4, "the first packed block holds four records");
    Ok(())
}

/// Writes `count` 64-byte values into one blob file compressed as
/// `compression` with blocks of `block_size`, punches its first block away,
/// repairs, and checks that block is seeded as garbage of block bytes alone.
/// Returns how many values the punched block held.
#[expect(clippy::expect_used, reason = "test code")]
fn punched_first_block_is_seeded(
    compression: crate::CompressionType,
    count: u32,
    block_size: u32,
) -> crate::Result<usize> {
    use crate::AbstractTree;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;

    let open_config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(16)
                .block_size(block_size),
        ))
        .blob_compression(compression)
    };
    {
        let tree = match open_config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..count {
            tree.insert(
                format!("k{i:04}").as_bytes(),
                alloc::vec![b'a' + u8::try_from(i % 26).expect("below 26"); 64],
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0)?;
    }

    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = blobs.join("0");
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), count as usize, "every value separated");
    let block: Vec<_> = entries.iter().take_while(|e| e.frame == 0).collect();
    assert!(block.len() < entries.len(), "more than one block");
    assert!(block.iter().all(|e| e.frames.is_none()), "they share it");
    let frontier = block.last().expect("a value").frame_end;
    let prefix_bytes: u64 = block.iter().map(|e| u64::from(e.uncompressed_len)).sum();
    let prefix_entries: u64 = block
        .iter()
        .map(|e| e.block.as_ref().expect("in a block").entry_bytes)
        .sum();
    let data_start = {
        let mut f = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    remove_manifest(&*memfs, &root)?;

    open_config().repair()?;

    let tree = match open_config().open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    let binding = tree.index.version_history.read().latest_version();
    let entry = binding
        .version
        .gc_stats()
        .get(&0)
        .copied()
        .expect("the punched block is seeded as garbage");
    let len = block.len();
    assert_eq!(
        entry,
        crate::blob_tree::FragmentationEntry::new(len, prefix_bytes, 0)
            .with_block_bytes(prefix_entries),
    );
    Ok(len)
}

/// A salvage temp left behind by THIS repair's own failed blob salvage (the
/// salvage recovered nothing and the temp's removal fails PERSISTENTLY) must
/// fail the repair, not be shrugged off: the rebuilt manifest never
/// references it, so the next open classifies it as an orphan and its sweep
/// hits the same removal failure — reporting success for a tree that cannot
/// open would be a lie.
#[test]
fn repair_fails_when_its_own_salvage_temp_cannot_be_removed() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k0", alloc::vec![b'x'; 64], 0);
        tree.flush_active_memtable(0)?;
    }

    // Wreck the ENTIRE data section with non-zero garbage: validation fails
    // (no punch geometry — the bytes are not zeros) and the salvage recovers
    // NOTHING, entering the nothing-recoverable cleanup path.
    let blob_path = root.join(crate::file::BLOBS_FOLDER).join("0");
    let (data_start, data_len) = {
        let mut f = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        let data = reader
            .toc()
            .section(b"data")
            .ok_or(crate::Error::InvalidHeader("BlobFile"))?;
        (data.pos(), data.len())
    };
    {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "test fixture data section is tiny"
        )]
        let garbage = alloc::vec![0xA5u8; data_len as usize];
        let mut f = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        f.seek(SeekFrom::Start(data_start))?;
        f.write_all(&garbage)?;
    }
    remove_manifest(&*memfs, &root)?;

    // Every removal of the salvage temp fails persistently — including the
    // salvage's own internal discard — so the temp survives to the cleanup.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("salvage-tmp"),
    );
    let fault_config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ));

    let result = fault_config.repair();
    assert!(
        result.is_err(),
        "repair must FAIL, not report success for a tree that cannot open: {result:?}",
    );

    // Once the filesystem is fixed (no fault), a retry completes the cleanup
    // and produces an openable tree.
    let retry_config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ));
    retry_config.repair()?;
    assert!(
        !memfs.exists(&root.join(crate::file::BLOBS_FOLDER).join("0.salvage-tmp"))?,
        "the retry removes the temp",
    );
    retry_config.open()?;
    Ok(())
}

/// A crashed repair's leftover `{id}.salvage-tmp` whose removal fails
/// PERSISTENTLY must fail the repair: the rebuilt manifest never references
/// it, so the next open classifies it as an orphan and its sweep hits the
/// same removal failure — reporting success for a tree that cannot open
/// would be a lie. Quarantine is not an out (the temp is discardable
/// garbage, not damaged data). A retry after the filesystem is fixed
/// completes the sweep.
#[test]
fn repair_fails_when_a_leftover_salvage_temp_cannot_be_removed() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k0", alloc::vec![b'x'; 64], 0);
        tree.flush_active_memtable(0)?;
    }

    // The crashed earlier repair's in-progress salvage copy.
    let tmp_path = root.join(crate::file::BLOBS_FOLDER).join("0.salvage-tmp");
    {
        let mut f = memfs.open(
            &tmp_path,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(b"partial salvage bytes")?;
    }
    remove_manifest(&*memfs, &root)?;

    // Its removal fails PERSISTENTLY. (The filter has no separator, so it
    // matches Windows paths too.)
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("salvage-tmp"),
    );
    let fault_config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ));

    let result = fault_config.repair();
    assert!(
        result.is_err(),
        "repair must FAIL, not report success for a tree that cannot open: {result:?}",
    );

    // Once the filesystem is fixed, a retry sweeps the temp and the tree opens.
    let retry_config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ));
    let report = retry_config.repair()?;
    assert!(!memfs.exists(&tmp_path)?, "the retry removes the temp");
    assert_eq!(
        report.recovered, 1,
        "the data survives untouched: {report:?}"
    );
    retry_config.open()?;
    Ok(())
}

/// A fully punched blob whose lagged drop hits a PERSISTENT removal failure
/// must fail the repair, not be left in `blobs/` with a shrug: the rebuilt
/// manifest omits the file, so the next open rediscovers it as an orphan and
/// its sweep hits the same removal failure — reporting success for a tree
/// that cannot open would be a lie. Quarantine is not an out (the walk
/// proved the file holds no live data — nothing to preserve). A retry after
/// the filesystem is fixed completes the drop.
#[test]
fn repair_fails_when_a_fully_punched_blobs_drop_cannot_complete() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k0", alloc::vec![b'x'; 64], 0);
        tree.insert(b"k1", alloc::vec![b'y'; 64], 1);
        tree.flush_active_memtable(0)?;
    }

    // Punch the ENTIRE data section: the relocation completed, only the drop
    // lagged the crash.
    let blob_path = root.join(crate::file::BLOBS_FOLDER).join("0");
    let (data_start, data_end) = {
        let mut f = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        let data = reader
            .toc()
            .section(b"data")
            .ok_or(crate::Error::InvalidHeader("BlobFile"))?;
        (data.pos(), data.pos() + data.len())
    };
    memfs.punch_hole(&blob_path, data_start, data_end - data_start)?;
    remove_manifest(&*memfs, &root)?;

    // Its removal fails PERSISTENTLY. The path filter avoids a separator so
    // it also matches Windows paths (`...\blobs\0`); the only file removed
    // under `blobs` in this fixture is the consumed blob itself.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("blobs"),
    );
    let fault_config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ));

    let result = fault_config.repair();
    assert!(
        result.is_err(),
        "repair must FAIL, not report success for a tree that cannot open: {result:?}",
    );
    assert!(
        memfs.exists(&blob_path)?,
        "nothing is moved or discarded on the failure path",
    );

    // Once the filesystem is fixed, a retry completes the drop and opens.
    let retry_config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ));
    retry_config.repair()?;
    assert!(
        !memfs.exists(&blob_path)?,
        "the retry completes the lagged drop",
    );
    retry_config.open()?;
    Ok(())
}

/// A blob file whose punch consumed EVERY frame is a completed tight-space
/// relocation whose file removal lagged the crash: the frontier walk proves
/// the whole data section reads as zeros, so no live data remains. Repair
/// must finish that interrupted drop AFTER the commit — publishing an
/// empty-suffix handle with whole-file metadata instead would leave a file
/// blob GC's stale-byte arithmetic can never retire (its frames are already
/// gone, so the stale count never reaches the recorded totals): an immortal
/// empty file. The scan itself removes nothing: a pre-commit abort must
/// leave the directory exactly as found.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_recovery_queues_the_drop_of_a_fully_punched_blob_file() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    memfs.create_dir_all(&blobs)?;
    let consumed_path = blobs.join("0");
    let live_path = blobs.join("1");

    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    for (id, path) in [(0u64, &consumed_path), (1u64, &live_path)] {
        let mut w = crate::vlog::blob_file::writer::Writer::one_frame_each(path, id, 0, &*fs_dyn)?;
        w.write(b"a", 1, &[b'x'; 300])?;
        w.write(b"b", 2, &[b'y'; 300])?;
        w.finish()?;
    }

    // Punch the ENTIRE data section: every frame is consumed, only the
    // trailer sections (meta, TOC) survive.
    let (data_start, data_end) = {
        let mut file = fs_dyn.open(&consumed_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        let data = reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section");
        (data.pos(), data.pos() + data.len())
    };
    memfs.punch_hole(&consumed_path, data_start, data_end - data_start)?;

    let config = blob_validation_config(Arc::clone(&memfs));
    let mut published =
        super::PublishedBlobReplacements::new(&config, crate::tree::inner::get_next_tree_id());
    let recovery =
        super::recover_blob_files(&config, &mut published, &(0..10).collect(), None, None)?;
    published.disarm();
    assert!(
        recovery.unreadable.is_empty(),
        "a fully consumed file is a completed relocation, not damage: {:?}",
        recovery.unreadable,
    );
    assert_eq!(
        recovery.files.len(),
        1,
        "only the live blob file is published"
    );
    assert_eq!(
        recovery.files.first().map(crate::vlog::BlobFile::id),
        Some(1)
    );
    assert!(
        memfs.exists(&consumed_path)?,
        "the scan is read-only: the lagged drop belongs after the commit",
    );
    assert!(
        recovery.discard.iter().any(|(p, _)| p == &consumed_path),
        "the lagged drop is queued for after the commit: {:?}",
        recovery.discard,
    );
    Ok(())
}

/// A pre-commit ABORT after the scan met a fully punched blob must leave that
/// blob in place: the scan is read-only, and the OLD manifest of an
/// explicitly invoked repair over an openable tree may still name the file —
/// removing it early would leave that manifest referencing a missing blob.
/// The drop completes only once the rebuilt manifest is durable.
#[test]
fn repair_abort_leaves_a_fully_punched_blob_in_place() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k0", alloc::vec![b'x'; 64], 0);
        tree.flush_active_memtable(0)?;
        // A SECOND blob file, scanned after 0: the abort lands on it.
        tree.insert(b"m0", alloc::vec![b'y'; 64], 1);
        tree.flush_active_memtable(0)?;
    }

    // Punch the ENTIRE data section of blob 0: a completed relocation whose
    // removal lagged the crash.
    let blob_path = root.join(crate::file::BLOBS_FOLDER).join("0");
    let (data_start, data_end) = {
        let mut f = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut f)?;
        let data = reader
            .toc()
            .section(b"data")
            .ok_or(crate::Error::InvalidHeader("BlobFile"))?;
        (data.pos(), data.pos() + data.len())
    };
    memfs.punch_hole(&blob_path, data_start, data_end - data_start)?;
    remove_manifest(&*memfs, &root)?;

    // The abort: a transient fault on the NEXT blob file's probe — strictly
    // after the scan met (and, pre-fix, removed) the fully punched blob 0.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::WouldBlock)).on_path(
            root.join(crate::file::BLOBS_FOLDER)
                .join("1")
                .to_string_lossy(),
        ),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair();
    assert!(
        result.is_err(),
        "the injected transient failure aborts the repair: {:?}",
        result.map(|r| r.recovered),
    );
    assert!(
        memfs.exists(&blob_path)?,
        "a pre-commit abort must leave the fully punched blob in place",
    );
    Ok(())
}

/// A RESTRICTED table that also needs its blob handles rewritten must be
/// rewritten AND kept restricted, not set aside whole. Setting it aside drops
/// every live suffix row the restriction was protecting; the salvage output
/// path already knows how to re-impose a bound, which is exactly what keeps
/// the rewrite from resurrecting the sub-bound rows.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_rewrites_a_restricted_table_that_references_a_reshaped_blob() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let kv = || Some(KvSeparationOptions::default().separation_threshold(16));

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(kv())
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // The blob's first frame is reclaimed (forcing the handle rewrite) and the
    // SST carries a committed restriction bound: the compound state.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    // Reclaim the first THREE frames while the bound hides only the first key:
    // the restricted view still holds handles below the frontier, which is what
    // makes the rewrite necessary on a restricted table.
    let frontier = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .take(3)
        .last()
        .expect("three frames")?
        .frame_end;
    let data_start = {
        let mut file = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;

    let source = root.join("tables").join("0");
    crate::restrict_bound::write(
        &*fs_dyn,
        &source,
        None,
        0,
        b"k0001",
        crate::fs::SyncMode::Normal,
    )?;
    remove_manifest(&*memfs, &root)?;

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(kv());
    let report = config.repair()?;
    assert_eq!(
        report.recovered, 1,
        "the restricted table is rewritten, not set aside: {report:?}",
    );

    let tree = match config.open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    for i in 3..8u32 {
        let key = format!("k{i:04}");
        assert!(
            tree.get(key.as_bytes(), crate::SeqNo::MAX)?.is_some(),
            "{key} is in the live suffix with an intact record and must survive",
        );
    }
    assert!(
        tree.get(b"k0000", crate::SeqNo::MAX)?.is_none(),
        "the key below the restriction bound must stay hidden",
    );
    Ok(())
}

/// The post-commit swap of a rewritten source must use THAT source's backend. A
/// per-level route stores its tables in a namespace the primary filesystem
/// cannot see, so resolving the path through the primary one either fails (after
/// the manifest has already committed, leaving the routed table unpublished) or
/// touches a same-named file in the wrong namespace.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_swaps_a_routed_rewrite_through_its_own_backend() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let hotfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let hot = std::path::absolute("/hot")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: hot.clone(),
            fs: hotfs.clone(),
        }])
        .with_kv_separation(Some(frame_per_value()))
    };

    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let routed_source = hot.join("tables").join("0");
    assert!(
        hotfs.exists(&routed_source)?,
        "the fixture's SST is on the routed tier",
    );

    // A corrupt blob frame salvages the blob, which forces the referencing
    // table through the handle rewrite.
    let blob_path = memfs
        .read_dir(&root.join(crate::file::BLOBS_FOLDER))?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    {
        use std::io::{Seek, SeekFrom, Write};
        let last = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
            .last()
            .expect("a last frame")?;
        let flip_at = last.frame_end - 8;
        let mut file = fs_dyn.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    config().repair()?;
    assert!(
        hotfs.exists(&routed_source)?,
        "the rewritten table takes its own name on the tier it lives on",
    );
    assert!(
        !hotfs.exists(&super::repair_tmp_path(&routed_source))?,
        "the swap completed on that tier, leaving no unpublished replacement",
    );
    config().open()?;
    Ok(())
}

/// A successful repair leaves no recovery artifact the next open would have
/// to sweep: disposable crashed-heal temps and ORPHANED live sidecars (their
/// table did not survive the rebuild) are removed by the repair itself —
/// `Tree::open` sweeps them unconditionally and propagates a refused
/// removal, so leaving one would let a successful `Config::repair()` be
/// followed by an open failure on the very same file. A live sidecar whose
/// table survives is preserved.
#[test]
fn repair_sweeps_orphaned_recovery_artifacts_before_success() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .open()?
        {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
    }

    let tables = root.join("tables");
    // Disposable crashed-heal temps, an ORPHANED live sidecar (no table 9),
    // and a live sidecar for the SURVIVING table 0.
    let disposable = [
        tables.join("0.heal-attest.tmp"),
        tables.join("7.healtmp-3"),
        tables.join("0.restrict-bound.tmp"),
    ];
    let orphan = tables.join("9.heal-attest");
    let preserved = tables.join("0.heal-attest");
    for path in disposable.iter().chain([&orphan, &preserved]) {
        let mut f = memfs.open(
            path,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(&[0xEE; 32])?;
    }

    Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .repair()?;

    for path in &disposable {
        assert!(
            !memfs.exists(path)?,
            "a disposable crashed-heal artifact must not outlive a successful \
             repair: {}",
            path.display(),
        );
    }
    assert!(
        !memfs.exists(&orphan)?,
        "an orphaned live sidecar (its table is gone) must not outlive a \
         successful repair",
    );
    assert!(
        memfs.exists(&preserved)?,
        "a surviving table's live sidecar is preserved",
    );
    Ok(())
}

/// A post-commit cleanup failure must CARRY the completed report: the
/// manifest is already durable, so the repair happened — and once the
/// filesystem fault clears, the next open sweeps the leftover itself and
/// `open_or_repair` answers with no report at all, hiding the committed
/// repair's lost coverage from an external-WAL consumer that then skips
/// required replay. Every failure after publication returns
/// `Error::RepairedButUnopened { report, cause }`, not a bare I/O error.
#[test]
fn a_post_commit_cleanup_failure_carries_the_report() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .open()?
        {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
    }
    // A disposable crashed-heal artifact whose post-commit removal is refused.
    {
        let path = root.join("tables").join("0.heal-attest.tmp");
        let mut f = memfs.open(
            &path,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &[0xEE; 16])?;
    }
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("heal-attest.tmp"),
    );

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair();
    match result {
        Err(crate::Error::RepairedButUnopened { report, cause }) => {
            assert_eq!(
                report.recovered, 1,
                "the committed repair's report rides in the error: {report:?}",
            );
            assert!(
                matches!(*cause, crate::Error::Io(_)),
                "the refused removal is the cause: {cause:?}",
            );
        }
        other => panic!(
            "a post-commit cleanup failure must carry the committed report, \
             got {:?}",
            other.map(|r| r.recovered),
        ),
    }
    Ok(())
}

/// Unknowable-loss classification follows the table-scan's PROVENANCE, not a
/// path prefix: a level route may nest its tables under the primary tree's
/// `blobs` directory, and an unreadable numeric SST there is still a lost
/// table with unknowable coverage. A `starts_with(blobs)` test would
/// misclassify it as a blob file, `wal_replay_scope()` would answer
/// `TailOnly`, and an external-WAL recovery would skip the older history the
/// lost SST may have held.
#[test]
fn a_lost_routed_table_under_the_blobs_prefix_is_unknowable() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    // A pathological but valid route: its base lives under the primary
    // tree's blobs directory.
    let cold = root.join(crate::file::BLOBS_FOLDER).join("cold");
    let routed_tables = cold.join("tables");
    memfs.create_dir_all(&root.join("tables"))?;
    memfs.create_dir_all(&routed_tables)?;

    // An unreadable numeric SST on the routed tier: its metadata never
    // parses, so its coverage is unknowable.
    let lost = routed_tables.join("7");
    {
        let mut f = memfs.open(
            &lost,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(&[0xAB; 256])?;
    }

    let route_fs: Arc<dyn Fs> = memfs.clone();
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .level_routes(vec![LevelRoute {
        levels: 0..2,
        path: cold,
        fs: route_fs,
    }])
    .repair()?;

    assert!(
        report.unknowable_losses.contains(&lost),
        "an unreadable routed SST has unknowable coverage even under the \
         blobs prefix: {report:?}",
    );
    Ok(())
}

/// An output whose restriction could not be re-imposed must not stay in
/// `tables/` under a numeric name. It carries the straddling block's sub-bound
/// rows and has no sidecar, so a later repair adopts it UNRESTRICTED and
/// resurrects exactly the rows the restriction hid. When it cannot be removed
/// it must be moved out of the scan's way, and if that fails too the repair
/// fails rather than leaving it discoverable.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_does_not_leave_an_unrestrictable_rewrite_in_the_scan() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let kv = || Some(KvSeparationOptions::default().separation_threshold(16));

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(kv())
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // The compound state: a restricted source whose blob is SALVAGED (one
    // corrupt frame), so every surviving record — including the sub-bound rows
    // of the straddling block — is re-emitted through the handle rewrite.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    {
        use std::io::{Seek, SeekFrom, Write};
        let last = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
            .last()
            .expect("a last frame")?;
        let flip_at = last.frame_end - 8; // inside the last frame's payload
        let mut file = fs_dyn.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    let source = root.join("tables").join("0");
    crate::restrict_bound::write(
        &*fs_dyn,
        &source,
        None,
        0,
        b"k0001",
        crate::fs::SyncMode::Normal,
    )?;
    remove_manifest(&*memfs, &root)?;

    // The copy's own sidecar cannot be written (so it would be adopted
    // unrestricted) and it cannot be removed either.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Rename, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("restrict-bound"),
    );
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("tables"),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(kv())
    .repair();
    assert!(
        result.is_err(),
        "the failed restriction propagates: {result:?}"
    );

    // Whatever happened, the next scan must not find an unrestricted copy of
    // the restricted table.
    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(kv());
    config.repair()?;
    let tree = match config.open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    assert!(
        tree.get(b"k0000", crate::SeqNo::MAX)?.is_none(),
        "the row below the restriction bound must stay hidden: an unrestrictable \
         rewrite left in tables/ resurrects it",
    );
    Ok(())
}

/// A blob-handle rewrite must keep its SOURCE discoverable until the rebuilt
/// manifest names the copy. The copy is built under a name no scan adopts and
/// swapped onto the source's name only after the commit: displacing the source
/// first leaves a window in which a crash leaves no readable copy where the
/// retry looks, and those rows vanish from the rebuilt manifest.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_keeps_the_rewrite_source_in_place_until_the_manifest_is_committed() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let kv = || Some(KvSeparationOptions::default().separation_threshold(16));

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(kv())
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Punch the blob's first frame: the file stays valid, but the SST's stale
    // handle into the reclaimed prefix forces the handle-rewrite path.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let frontier = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .next()
        .expect("a first frame")?
        .frame_end;
    let data_start = {
        let mut file = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    remove_manifest(&*memfs, &root)?;
    let source = root.join("tables").join("0");
    assert!(memfs.exists(&source)?, "the fixture's SST is at tables/0");

    // Fail the manifest commit (the rename that installs the rebuilt
    // snapshot): everything up to publication has run.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Rename, Fault::Error(ErrorKind::PermissionDenied))
            .on_path(root.join("v").to_string_lossy()),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(kv())
    .repair();
    assert!(result.is_err(), "the commit fails: {result:?}");
    assert!(
        memfs.exists(&source)?,
        "the source must still be in tables/ when the commit fails: a retry \
         scans tables/, so a source moved out early is a table whose keys \
         silently vanish from the rebuilt manifest",
    );

    // The retry (filesystem healthy) rebuilds from that source and every key
    // is readable through the rewritten handles.
    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(kv());
    config.repair()?;
    let tree = match config.open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    // Every key except the one whose value lived in the punched frame (that
    // record is genuinely gone; the rewrite drops entries pointing below the
    // frontier).
    for i in 1..8u32 {
        let key = format!("k{i:04}");
        assert!(
            tree.get(key.as_bytes(), crate::SeqNo::MAX)?.is_some(),
            "{key} survives the rewrite",
        );
    }
    Ok(())
}

/// A blob file no recovered table references is left out of the rebuilt
/// manifest — so repair must also REMOVE it, and fail if it cannot. Left in
/// `blobs/`, it is an orphan the next open sweeps, and if that sweep hits the
/// same removal failure the open fails while repair reported success.
#[test]
fn repair_counts_only_blob_files_that_reach_the_manifest() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let kv = || Some(KvSeparationOptions::default().separation_threshold(16));
    let progress = Arc::new(crate::RecoveryProgress::default());

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(kv())
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k0", alloc::vec![b'x'; 64], 0);
        tree.flush_active_memtable(0)?;
    }

    // An intact blob file no SST points at, written under its OWN id (a byte
    // copy would carry the original's id in its metadata and be rejected as a
    // mismatch, never reaching the counter at all).
    let orphan = root.join(crate::file::BLOBS_FOLDER).join("1");
    let mut w = crate::vlog::blob_file::writer::Writer::new(&orphan, 1, 0, &*fs_dyn)?;
    w.write(b"z", 9, &[b'z'; 300])?;
    w.finish()?;

    remove_manifest(&*memfs, &root)?;

    Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(kv())
    .with_recovery_progress(Arc::clone(&progress))
    .repair()?;

    let snap = progress.snapshot();
    assert_eq!(
        snap.blob_files_discovered, 2,
        "both files are seen by the scan: {snap:?}",
    );
    assert_eq!(
        snap.blob_files_recovered, 1,
        "only the referenced file reaches the manifest, and the counter must \
         say so rather than claim a recovery the reference filter undid: {snap:?}",
    );
    Ok(())
}

/// Blob reachability is judged against the FINAL table set: a blob file
/// referenced only by a table the lineage dedup later excludes (here: a
/// derived output whose inputs all survived) must not reach the rebuilt
/// manifest. Judged before the dedup it stays pinned forever — repair
/// rebuilds no fragmentation stats, so blob GC never accrues the stale
/// bytes that would retire it.
#[test]
fn repair_drops_a_blob_referenced_only_by_a_lineage_excluded_output() -> crate::Result<()> {
    use crate::coding::Encode;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, KvSeparationOptions, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let tables = root.join("tables");
    memfs.create_dir_all(&blobs)?;
    memfs.create_dir_all(&tables)?;

    // Inputs 0 and 1 survive intact and carry no blob references.
    for (id, key) in [(0u64, b"k".as_slice()), (1u64, b"m".as_slice())] {
        let mut w =
            crate::table::Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            key.to_vec(),
            b"a".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the input is non-empty");
    }

    // Output 2 records lineage [0, 1] and is the ONLY table referencing
    // blob file 7.
    let blob_path = blobs.join("7");
    let at = {
        let mut w = crate::vlog::blob_file::writer::Writer::new(&blob_path, 7, 0, &*fs_dyn)?;
        let at = w.write(b"k", 2, &[b'x'; 300])?;
        w.finish()?;
        at
    };
    let indirection = crate::blob_tree::handle::BlobIndirection {
        vhandle: crate::vlog::ValueHandle {
            blob_file_id: 7,
            frame: at.frame,
            index: at.index,
        },
        size: 300,
        stored: at.stored,
    };
    {
        let mut w = crate::table::Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs_dyn))?
            .use_recency(0)
            .use_lineage(Some(vec![0, 1]));
        let (on_disk_bytes, block_bytes) = at.stored.split();
        w.link_blob_file(crate::table::writer::LinkedFile {
            blob_file_id: 7,
            len: 1,
            bytes: 300,
            on_disk_bytes,
            block_bytes,
            first_key: b"k".into(),
            last_key: b"k".into(),
        });
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            indirection.encode_into_vec(),
            2,
            ValueType::Indirection,
        ))?;
        assert!(w.finish()?.is_some(), "the output is non-empty");
    }

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;

    assert_eq!(
        report.recovered, 2,
        "the derived output is excluded, its inputs are the history: {report:?}",
    );
    assert!(
        !memfs.exists(&blob_path)?,
        "a blob referenced only by the excluded output is unreachable in the \
         rebuilt manifest and must be swept, not pinned forever",
    );
    Ok(())
}

#[test]
fn repair_fails_when_an_unreferenced_blob_cannot_be_removed() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let kv = || Some(KvSeparationOptions::default().separation_threshold(16));

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(kv())
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k0", alloc::vec![b'x'; 64], 0);
        tree.flush_active_memtable(0)?;
    }

    // A second, intact blob file no SST points at: what a crashed relocation
    // (or a crashed earlier repair's salvage replacement) leaves behind.
    let orphan = root.join(crate::file::BLOBS_FOLDER).join("1");
    let mut w = crate::vlog::blob_file::writer::Writer::new(&orphan, 1, 0, &*fs_dyn)?;
    w.write(b"z", 9, &[b'z'; 300])?;
    w.finish()?;

    remove_manifest(&*memfs, &root)?;

    // Its removal fails PERSISTENTLY. The path filter carries no separator so
    // it matches Windows paths too.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("blobs"),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(kv())
    .repair();
    assert!(
        result.is_err(),
        "repair must FAIL, not report success for a tree whose next open must \
         sweep a file it cannot remove: {result:?}",
    );

    // Once the filesystem is fixed, a retry removes it and the tree opens.
    let retry = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(kv());
    retry.repair()?;
    assert!(
        !memfs.exists(&orphan)?,
        "the unreferenced blob is removed by the repair that omits it",
    );
    retry.open()?;
    Ok(())
}

/// A zeroed TAIL is only punch geometry when nothing live sits below it.
/// Reclaim punches the consumed prefix top-down from the data start, so zeros
/// that FOLLOW intact, structure-anchored frames cannot be a completed
/// relocation — they are destroyed data. Reading them as "every frame was
/// consumed" would delete a file whose live frames are still referenced, and
/// the dependency filter would then set aside every table pointing at it.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_recovery_keeps_a_file_whose_zeroed_tail_follows_live_frames() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    memfs.create_dir_all(&blobs)?;
    let path = blobs.join("0");

    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let mut w = crate::vlog::blob_file::writer::Writer::one_frame_each(&path, 0, 0, &*fs_dyn)?;
    w.write(b"a", 1, &[b'x'; 300])?;
    w.write(b"b", 2, &[b'y'; 300])?;
    w.write(b"c", 3, &[b'z'; 300])?;
    w.finish()?;

    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 3, "three frames written");
    let frontier = entries.first().expect("first frame").frame_end;
    let tail_start = entries.get(1).expect("second frame").frame_end;
    let (data_start, data_end) = {
        let mut file = fs_dyn.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        let data = reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section");
        (data.pos(), data.pos() + data.len())
    };

    // A relocated first frame (punched prefix), an intact live second frame,
    // and a destroyed third frame that reads as zeros to the section end.
    memfs.punch_hole(&path, data_start, frontier - data_start)?;
    memfs.punch_hole(&path, tail_start, data_end - tail_start)?;

    let config = blob_validation_config(Arc::clone(&memfs));
    let mut replacements_guard =
        super::PublishedBlobReplacements::new(&config, crate::tree::inner::get_next_tree_id());
    let recovery = super::recover_blob_files(
        &config,
        &mut replacements_guard,
        &(0..10).collect(),
        None,
        None,
    )?;
    replacements_guard.disarm();
    assert!(
        memfs.exists(&path)?,
        "a zeroed tail below live frames is damage, not a completed relocation: \
         the file must not be dropped",
    );
    // The damaged tail cannot be published as-is, so the intact frame is
    // salvaged into a fresh file — but it MUST survive: reporting the file
    // consumed would have discarded it along with the whole file.
    assert_eq!(
        recovery.files.len(),
        1,
        "the live frame is published: {:?}",
        recovery.unreadable,
    );
    let published = recovery.files.first().expect("a published blob file");
    let keys: Vec<_> = crate::vlog::BlobFileScanner::new(
        blobs.join(published.id().to_string()),
        &*fs_dyn,
        published.id(),
    )?
    .map(|entry| entry.map(|entry| entry.key))
    .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(
        keys,
        vec![crate::UserKey::from(b"b".as_slice())],
        "only the intact frame survives: the relocated one was punched away, \
         the destroyed one is unreadable",
    );
    Ok(())
}

/// A crashed repair can leave its in-progress blob-salvage copy behind. That
/// copy is published by an atomic rename, so a surviving one is never
/// referenced by any manifest — it must be swept, not treated as a foreign
/// file name. The plain open sweeps it as an orphan (a name-parse failure
/// there would leave the tree unopenable); a repair removes it and re-derives
/// the salvage from the original.
#[test]
fn a_crashed_blob_salvage_temp_is_swept_not_fatal() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..4u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    // Strand a salvage temp the way a crash would.
    let temp = root.join(crate::file::BLOBS_FOLDER).join("0.salvage-tmp");
    {
        let mut f = memfs.open(
            &temp,
            &crate::fs::FsOpenOptions::new().write(true).create(true),
        )?;
        f.write_all(b"partial salvage output")?;
    }

    // A plain open sweeps it and still serves every key.
    let tree = match Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .open()?
    {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    for i in 0..4u32 {
        assert!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .is_some(),
            "record k{i:04} must still read with a stranded salvage temp present",
        );
    }
    drop(tree);
    assert!(
        !memfs.exists(&temp)?,
        "the plain open must sweep the stranded salvage temp",
    );
    Ok(())
}

/// A blob salvage must never leave a HALF-PUBLISHED state, whatever moment a
/// transient fault strikes. The compacted replacement is only usable together
/// with the offset remap this invocation derives, so a retry that found an
/// unverified replacement under the canonical name would bless it as an
/// ordinary intact blob and publish the referencing SSTs with their OLD
/// offsets — handles resolving to the wrong records. The salvage therefore
/// builds into a private temp and publishes atomically: at every fault timing
/// the tree is either fully repaired or exactly as it was found.
/// A crashed compaction that finalized its outputs before its version edit
/// committed (or a committed one whose input deletion never finished) leaves
/// BOTH histories on disk. A manifest-loss rebuild that publishes both makes
/// every read double-apply the surviving input's merge operands — the output
/// already carries them. The recorded compaction lineage settles it: an
/// output whose inputs ALL survived is DERIVED and is excluded (the inputs
/// are the complete history; a future compaction re-folds them).
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_excludes_a_compaction_output_whose_inputs_survived() -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    struct SumMerge;
    impl crate::MergeOperator for SumMerge {
        fn merge(
            &self,
            _key: &[u8],
            base_value: Option<&[u8]>,
            operands: &[&[u8]],
        ) -> crate::Result<crate::UserValue> {
            let mut sum: i64 = base_value.map_or(0, |b| {
                i64::from_le_bytes(b.try_into().expect("8-byte counter"))
            });
            for op in operands {
                sum += i64::from_le_bytes((*op).try_into().expect("8-byte operand"));
            }
            Ok(sum.to_le_bytes().to_vec().into())
        }
    }

    let dir = tempfile::tempdir()?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_merge_operator(Some(Arc::new(SumMerge)))
    };

    let one = 1i64.to_le_bytes();
    let inputs: Vec<(std::path::PathBuf, Vec<u8>)>;
    {
        let tree = config().open()?;
        tree.merge(b"counter", one, 1);
        tree.flush_active_memtable(0)?;
        tree.merge(b"counter", one, 2);
        tree.flush_active_memtable(0)?;

        // Preserve the INPUT files, run the compaction, then resurrect them —
        // the on-disk shape of a crash between output finalization and the
        // version edit (or of a committed compaction whose input deletion
        // failed).
        // The empty files the folder keeps for tables to come are no inputs.
        let tables = dir.path().join("tables");
        inputs = std::fs::read_dir(&tables)?
            .map(|e| {
                let path = e.expect("dir entry").path();
                let bytes = std::fs::read(&path).expect("read input");
                (path, bytes)
            })
            .filter(|(_, bytes)| !bytes.is_empty())
            .collect();
        assert_eq!(inputs.len(), 2, "two flushed inputs");

        tree.major_compact(u64::MAX, 3)?;

        // The output records its lineage: the two input ids it merged.
        let version = tree.current_version();
        let output = version.iter_tables().next().expect("one compacted table");
        assert_eq!(
            output.metadata.lineage.as_deref(),
            Some(&[0, 1][..]),
            "a compaction output persists the sorted ids of its inputs",
        );
    }
    // Resurrect the inputs AFTER the tree is gone: its teardown re-runs the
    // compaction's queued input deletions, which would silently undo an
    // earlier resurrection.
    for (path, bytes) in &inputs {
        std::fs::write(path, bytes)?;
    }
    for entry in std::fs::read_dir(dir.path())? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_version = name
            .strip_prefix('v')
            .or_else(|| name.strip_prefix("edits-"))
            .is_some_and(|rest| rest.parse::<u64>().is_ok());
        if is_version {
            std::fs::remove_file(entry.path())?;
        }
    }

    let report = config().repair()?;
    assert_eq!(
        report.recovered, 2,
        "the derived output is excluded; only the surviving inputs are \
         published: {report:?}",
    );
    // The excluded output opened and verified fine: it is a healthy
    // redundancy, never an unreadable file — counting it there would fire
    // corruption alerts on an ordinary compaction crash window.
    assert_eq!(report.unreadable, 0, "{report:?}");
    assert!(
        report
            .excluded_files
            .iter()
            .any(|(_, reason)| reason.contains("derived output")),
        "the exclusion is reported in its own field: {report:?}",
    );

    let tree = config().open()?;
    let value = tree
        .get(b"counter", crate::SeqNo::MAX)?
        .expect("the counter survives");
    assert_eq!(
        i64::from_le_bytes(value.as_ref().try_into().expect("8-byte counter")),
        2,
        "publishing both histories would double-apply the merge operands",
    );
    Ok(())
}

/// A compaction filter that only ever answers `Keep` transforms nothing, so
/// the output stays fully derivable from its inputs and KEEPS its lineage —
/// hiding every filtered run from the manifest-repair dedup would silently
/// re-open the duplicate-history double-merge for any deployment that merely
/// configures a filter.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_keep_only_filtered_compaction_output_keeps_its_lineage() -> crate::Result<()> {
    use crate::compaction::filter::{
        CompactionFilter, Context as FilterContext, Factory, ItemAccessor, Verdict,
    };
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    struct KeepAll;
    impl CompactionFilter for KeepAll {
        fn filter_item(
            &mut self,
            _item: ItemAccessor<'_>,
            _ctx: &FilterContext,
        ) -> crate::Result<Verdict> {
            Ok(Verdict::Keep)
        }
    }
    struct KeepAllFactory;
    impl Factory for KeepAllFactory {
        fn name(&self) -> &'static str {
            "KeepAll"
        }
        fn make_filter(&self, _ctx: &FilterContext) -> Box<dyn CompactionFilter> {
            Box::new(KeepAll)
        }
    }

    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_compaction_filter_factory(Some(Arc::new(KeepAllFactory)))
    .open()?;

    tree.insert(b"a", b"v", 1);
    tree.flush_active_memtable(0)?;
    tree.insert(b"b", b"v", 2);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 3)?;

    let version = tree.current_version();
    let output = version.iter_tables().next().expect("one compacted table");
    assert_eq!(
        output.metadata.lineage.as_deref(),
        Some(&[0, 1][..]),
        "a Keep-only filter transforms nothing; the output stays derivable",
    );
    assert!(
        !output.metadata.lineage_transformed,
        "a Keep-only window carries no transformed marker",
    );
    Ok(())
}

/// An output a compaction filter actually TRANSFORMED (any non-`Keep`
/// verdict in its window) is not derivable from its inputs: after a
/// committed TTL compaction, trading it back for resurrected inputs would
/// revive the removed values. Such an output KEEPS its lineage — it still
/// proves which inputs it supersedes — and carries the transformed marker
/// so the rebuild's dedup never excludes it as derived. A serial run's
/// final output also carries the last-output marker, closing the
/// first-to-last completeness proof.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_transforming_compaction_output_keeps_its_lineage_marked() -> crate::Result<()> {
    use crate::compaction::filter::{
        CompactionFilter, Context as FilterContext, Factory, ItemAccessor, Verdict,
    };
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    struct RemoveB;
    impl CompactionFilter for RemoveB {
        fn filter_item(
            &mut self,
            item: ItemAccessor<'_>,
            _ctx: &FilterContext,
        ) -> crate::Result<Verdict> {
            Ok(if item.key() == b"b" {
                Verdict::Remove
            } else {
                Verdict::Keep
            })
        }
    }
    struct RemoveBFactory;
    impl Factory for RemoveBFactory {
        fn name(&self) -> &'static str {
            "RemoveB"
        }
        fn make_filter(&self, _ctx: &FilterContext) -> Box<dyn CompactionFilter> {
            Box::new(RemoveB)
        }
    }

    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_compaction_filter_factory(Some(Arc::new(RemoveBFactory)))
    .open()?;

    tree.insert(b"a", b"v", 1);
    tree.flush_active_memtable(0)?;
    tree.insert(b"b", b"v", 2);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 3)?;

    let version = tree.current_version();
    let output = version.iter_tables().next().expect("one compacted table");
    assert_eq!(
        output.metadata.lineage.as_deref(),
        Some(&[0, 1][..]),
        "a transformed output keeps its lineage — it supersedes the inputs it covers",
    );
    assert!(
        output.metadata.lineage_transformed,
        "the transformed marker keeps the dedup from trading it back for its inputs",
    );
    assert!(
        output.metadata.lineage_last,
        "a serial run's final output closes the first-to-last completeness proof",
    );
    Ok(())
}

/// The ZERO-OUTPUT window, pinned as a documented contract: a committed
/// filter compaction that removed EVERY record emits no SST and therefore
/// no lineage — nothing durable distinguishes its lingering inputs from
/// live tables once the manifest is lost, and no marker could safely
/// authorize dropping them (repair derives everything from the data files;
/// a marker cannot prove, for its own crash windows, which side of the
/// commit it was written on without becoming carried state). The rebuild
/// therefore republishes the inputs as ONE consistent pre-compaction
/// history — no operand is doubled — and the report's standing warning
/// ("Recent unlogged version edits ... are lost") covers the transient
/// re-exposure: the filter is a standing policy and the next compaction
/// removes the records again.
#[test]
fn a_committed_empty_compaction_republishes_inputs_on_manifest_loss() -> crate::Result<()> {
    use crate::compaction::filter::{
        CompactionFilter, Context as FilterContext, Factory, ItemAccessor, Verdict,
    };
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    struct DestroyAll;
    impl CompactionFilter for DestroyAll {
        fn filter_item(
            &mut self,
            _item: ItemAccessor<'_>,
            _ctx: &FilterContext,
        ) -> crate::Result<Verdict> {
            Ok(Verdict::Destroy)
        }
    }
    struct DestroyAllFactory;
    impl Factory for DestroyAllFactory {
        fn name(&self) -> &'static str {
            "DestroyAll"
        }
        fn make_filter(&self, _ctx: &FilterContext) -> Box<dyn CompactionFilter> {
            Box::new(DestroyAll)
        }
    }

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_compaction_filter_factory(Some(Arc::new(DestroyAllFactory)))
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
        tree.insert(b"b", b"v", 2);
        tree.flush_active_memtable(0)?;

        let mut inputs = Vec::new();
        for id in 0u64..2 {
            let path = root.join("tables").join(id.to_string());
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(
                &mut memfs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?,
                &mut bytes,
            )?;
            inputs.push((path, bytes));
        }

        tree.major_compact(u64::MAX, 3)?;
        assert_eq!(
            tree.table_count(),
            0,
            "the filter destroyed everything; the committed compaction has \
             ZERO outputs",
        );
        drop(tree);

        for (path, bytes) in inputs {
            let mut f = memfs.open(
                &path,
                &crate::fs::FsOpenOptions::new().write(true).create_new(true),
            )?;
            std::io::Write::write_all(&mut f, &bytes)?;
        }
    }
    remove_manifest(&*memfs, &root)?;

    let report = config().repair()?;
    assert_eq!(
        report.recovered, 2,
        "with no output and no lineage the inputs are the only history: {report:?}",
    );
    assert!(
        report
            .warnings
            .iter()
            .any(|w| w.contains("unlogged version edits")),
        "the standing warning covers the lost empty compaction: {report:?}",
    );

    let tree = match config().open()? {
        crate::AnyTree::Standard(t) => t,
        crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
    };
    assert!(
        tree.get(b"a", crate::MAX_SEQNO)?.is_some(),
        "the pre-compaction history is republished whole (transient \
         re-exposure, not corruption)",
    );
    // The filter is a standing policy: the next compaction removes the
    // records again.
    tree.major_compact(u64::MAX, 4)?;
    assert!(
        tree.get(b"a", crate::MAX_SEQNO)?.is_none(),
        "the re-run filter restores the committed outcome",
    );
    Ok(())
}

/// A physically distinct but VALID duplicate copy of an already-retained
/// table id (two routed folders holding the same SST) is a healthy
/// exclusion, not an unreadable file: it opened fine and its content is
/// already held, so it belongs in `excluded_files` — counting it as
/// unreadable fired corruption alerts over an intact store.
#[test]
fn a_valid_routed_duplicate_is_excluded_not_unreadable() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let cold = std::path::absolute("/cold")?;
    let tables = root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    {
        let mut w = crate::table::Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the table is non-empty");
    }
    // The same bytes under the routed folder: a physically distinct, equally
    // valid copy of id 0.
    {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(
                &tables.join("0"),
                &crate::fs::FsOpenOptions::new().read(true),
            )?,
            &mut bytes,
        )?;
        let mut f = memfs.open(
            &cold_tables.join("0"),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &bytes)?;
    }

    let route_fs: Arc<dyn Fs> = memfs.clone();
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .level_routes(vec![LevelRoute {
        levels: 0..2,
        path: cold,
        fs: route_fs,
    }])
    .repair()?;
    assert_eq!(report.recovered, 1, "one copy is retained: {report:?}");
    assert_eq!(
        report.unreadable, 0,
        "a valid duplicate is not an unreadable file: {report:?}",
    );
    assert!(
        report
            .excluded_files
            .iter()
            .any(|(_, reason)| reason.contains("duplicate")),
        "the duplicate is reported as a healthy exclusion: {report:?}",
    );
    Ok(())
}

/// An AMBIGUOUS repair replacement (its digest differs from the manifest, and
/// the damaged original beside it cannot prove authority either) is exactly
/// what a failed post-commit sweep leaves behind. Settling it on the spot ends
/// the open on that leftover, even when the copy the manifest names is intact
/// one routed folder over: the temp must wait until every folder is scanned.
#[test]
fn an_ambiguous_repair_temp_does_not_shut_out_a_routed_manifest_copy() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let cold = std::path::absolute("/cold")?;
    let tables = root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    // The only copy at rebuild time: the manifest records THIS file's checksum.
    {
        let mut w = crate::table::Writer::new(cold_tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the table is non-empty");
    }

    let config = || {
        let route_fs: Arc<dyn Fs> = memfs.clone();
        let shared: Arc<dyn Fs> = memfs.clone();
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(shared)
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: cold.clone(),
            fs: route_fs,
        }])
    };
    assert_eq!(
        config().repair()?.recovered,
        1,
        "the routed copy is published"
    );

    // The leftover: in the folder scanned FIRST, a temp whose digest differs
    // from the manifest beside a damaged original that cannot prove authority.
    {
        let mut w =
            crate::table::Writer::new(tables.join("0.repair-tmp"), 0, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            b"other".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the temp is non-empty");
        let mut f = memfs.open(
            &tables.join("0"),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, b"not an sst")?;
    }

    let tree = match config().open()? {
        crate::AnyTree::Standard(t) => t,
        crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
    };
    assert_eq!(
        tree.get(b"a", crate::MAX_SEQNO)?.as_deref(),
        Some(&b"v"[..]),
        "the open settles the ambiguous temp against the routed copy the manifest names",
    );
    assert!(
        !memfs.exists(&tables.join("0.repair-tmp"))?,
        "a temp proven not to be the manifest's copy is an abandoned build and is \
         removed by the open that proved it, not left for someone else",
    );
    Ok(())
}

/// A duplicate whose STRUCTURE is intact but whose DATA rotted is the harder
/// case: its trailer, meta and index all parse, and the digest is recomputed
/// from its own bytes, so a structural check can only ever agree with itself.
/// Without walking the blocks the copy is filed as healthy and the corruption
/// signal is lost on exactly the damage a reader would hit.
#[test]
fn a_routed_duplicate_with_a_rotted_data_block_is_unreadable() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let cold = std::path::absolute("/cold")?;
    let tables = root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    {
        let mut w = crate::table::Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?
            .use_data_block_size(128);
        for i in 0..200u32 {
            w.write(InternalValue::from_components(
                format!("key{i:06}").into_bytes(),
                vec![0xABu8; 64],
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the table is non-empty");
    }
    // The routed copy: byte-identical except for one flipped byte INSIDE the
    // first data block. The trailer, meta and index are untouched, so it opens.
    {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(
                &tables.join("0"),
                &crate::fs::FsOpenOptions::new().read(true),
            )?,
            &mut bytes,
        )?;
        // Well past the block header, well before the index/meta region.
        let Some(byte) = bytes.get_mut(64) else {
            panic!("the written file reaches the flipped offset");
        };
        *byte ^= 0xFF;
        let mut f = memfs.open(
            &cold_tables.join("0"),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &bytes)?;
    }

    let route_fs: Arc<dyn Fs> = memfs.clone();
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .level_routes(vec![LevelRoute {
        levels: 0..2,
        path: cold,
        fs: route_fs,
    }])
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the intact copy is retained: {report:?}"
    );
    assert_eq!(
        report.unreadable, 1,
        "a duplicate that opens but whose data rotted is still the corruption \
         signal: {report:?}",
    );
    // The signal must not be mistaken for a LOSS: the id's complete copy is
    // retained, so it costs no coverage. The one loss is the manifest the
    // store was repaired without.
    assert!(
        report.lost_coverage.is_empty(),
        "a redundant damaged copy costs no coverage: {report:?}",
    );
    assert_eq!(
        report.unknowable_losses,
        [root.join(super::LOST_MANIFEST_ENTRY)],
        "a redundant damaged copy is no unknowable loss: {report:?}",
    );
    Ok(())
}

/// A DAMAGED duplicate is the corruption signal, not a healthy exclusion.
/// Inferring the duplicate's health from the RETAINED copy's fidelity reports
/// `unreadable == 0` over a failing disk: the operator watching that counter
/// sees a clean tree while a routed volume rots.
#[test]
fn a_damaged_routed_duplicate_is_unreadable_not_a_healthy_exclusion() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let cold = std::path::absolute("/cold")?;
    let tables = root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    {
        let mut w = crate::table::Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the table is non-empty");
    }
    // The same id under the routed folder, but TRUNCATED: a physically
    // distinct copy that cannot be opened.
    {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(
                &tables.join("0"),
                &crate::fs::FsOpenOptions::new().read(true),
            )?,
            &mut bytes,
        )?;
        bytes.truncate(bytes.len() / 2);
        let mut f = memfs.open(
            &cold_tables.join("0"),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &bytes)?;
    }

    let route_fs: Arc<dyn Fs> = memfs.clone();
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .level_routes(vec![LevelRoute {
        levels: 0..2,
        path: cold,
        fs: route_fs,
    }])
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the intact copy is retained: {report:?}"
    );
    assert_eq!(
        report.unreadable, 1,
        "the damaged duplicate must raise the corruption signal: {report:?}",
    );
    assert!(
        !report
            .excluded_files
            .iter()
            .any(|(p, _)| p.ends_with("0") && p.starts_with("/cold")),
        "a file that never opened cannot be reported as a healthy exclusion: {report:?}",
    );
    Ok(())
}

/// When a repair's post-commit sweep cannot remove the damaged duplicate it
/// displaced, the manifest is already durable and names the copy in a LATER
/// routed folder. The retry the failure documents is an open, and the open
/// scans the primary folder first: sighting the damaged leftover there must
/// not end the search for that id, or the tree stays shut on a manifest whose
/// table is present and intact one folder over.
#[test]
fn a_damaged_duplicate_in_an_earlier_folder_does_not_shut_out_the_manifest_copy()
-> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let cold = std::path::absolute("/cold")?;
    let tables = root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    // The only copy at rebuild time: the manifest records THIS file's checksum.
    {
        let mut w = crate::table::Writer::new(cold_tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the table is non-empty");
    }

    let config = || {
        let route_fs: Arc<dyn Fs> = memfs.clone();
        let shared: Arc<dyn Fs> = memfs.clone();
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(shared)
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: cold.clone(),
            fs: route_fs,
        }])
    };
    let report = config().repair()?;
    assert_eq!(
        report.recovered, 1,
        "the routed copy is published: {report:?}"
    );

    // The leftover a failed post-commit sweep would have left behind: a
    // damaged copy of the SAME id in the folder scanned FIRST. Truncated, so
    // it loses its trailer and cannot be opened at all.
    {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(
                &cold_tables.join("0"),
                &crate::fs::FsOpenOptions::new().read(true),
            )?,
            &mut bytes,
        )?;
        bytes.truncate(bytes.len() / 2);
        let mut f = memfs.open(
            &tables.join("0"),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &bytes)?;
    }

    let tree = match config().open()? {
        crate::AnyTree::Standard(t) => t,
        crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
    };
    assert_eq!(
        tree.get(b"a", crate::MAX_SEQNO)?.as_deref(),
        Some(&b"v"[..]),
        "the open falls through to the routed folder holding the manifest's copy",
    );
    Ok(())
}

/// A BOTTOMMOST compaction that elides a tombstone (and drains the versions
/// it covered) transforms visibility exactly like a compaction filter: the
/// output contains neither the tombstone nor the covered value, so a
/// lingering value-bearing input published beside a partially surviving run
/// would resurrect the deleted key — and no replay can re-delete it. Such
/// an output must carry the transformed marker so the rebuild's residual
/// and ancestry guards apply to it.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_bottommost_tombstone_elision_marks_the_output_transformed() -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    tree.insert(b"a", b"v", 1);
    tree.insert(b"z", b"v", 2);
    tree.flush_active_memtable(0)?;
    tree.remove(b"a", 3);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 4)?;

    let version = tree.current_version();
    let output = version.iter_tables().next().expect("one compacted table");
    assert_eq!(
        output.metadata.lineage.as_deref(),
        Some(&[0, 1][..]),
        "the output keeps its lineage",
    );
    assert!(
        output.metadata.lineage_transformed,
        "eliding the tombstone (and draining the covered value) is a \
         visibility transform: the marker must be set",
    );
    Ok(())
}

/// A WEAK-tombstone annihilation (the weak delete and the value it consumed
/// both drop during the merge) is the same visibility transform on any
/// level: a lingering input holding only the consumed value would resurrect
/// it if published beside a partially surviving run.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_weak_annihilation_marks_the_output_transformed() -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    tree.insert(b"k", b"v", 1);
    tree.insert(b"z", b"v", 2);
    tree.flush_active_memtable(0)?;
    tree.remove_weak(b"k", 3);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 4)?;

    let version = tree.current_version();
    let output = version.iter_tables().next().expect("one compacted table");
    assert!(
        output.metadata.lineage_transformed,
        "the weak annihilation removed the consumed value and its weak \
         delete: the marker must be set",
    );
    Ok(())
}

/// A committed TRANSFORMING compaction must survive a manifest loss without
/// resurrecting the records its filter removed. The inputs linger on disk
/// (their deletion is deferred past the commit), so a rebuild sees BOTH
/// histories: the transformed output — whose lineage is marked, never
/// stripped — supersedes every input as the run's complete first-to-last
/// output set. Keeping both would revive the removed record from the
/// retained input and double-apply any unchanged merge operands.
#[test]
fn a_committed_transforming_compaction_survives_manifest_loss() -> crate::Result<()> {
    use crate::compaction::filter::{
        CompactionFilter, Context as FilterContext, Factory, ItemAccessor, Verdict,
    };
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    // Destroy leaves NO tombstone behind, so the removed record exists only
    // in the lingering input — the sharpest resurrection window.
    struct DestroyB;
    impl CompactionFilter for DestroyB {
        fn filter_item(
            &mut self,
            item: ItemAccessor<'_>,
            _ctx: &FilterContext,
        ) -> crate::Result<Verdict> {
            Ok(if item.key() == b"b" {
                Verdict::Destroy
            } else {
                Verdict::Keep
            })
        }
    }
    struct DestroyBFactory;
    impl Factory for DestroyBFactory {
        fn name(&self) -> &'static str {
            "DestroyB"
        }
        fn make_filter(&self, _ctx: &FilterContext) -> Box<dyn CompactionFilter> {
            Box::new(DestroyB)
        }
    }

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_compaction_filter_factory(Some(Arc::new(DestroyBFactory)))
        .open()?
        {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
        tree.insert(b"b", b"v", 2);
        tree.flush_active_memtable(0)?;

        // Snapshot the input SSTs before the compaction consumes them.
        let mut inputs = Vec::new();
        for id in 0u64..2 {
            let path = root.join("tables").join(id.to_string());
            let mut bytes = Vec::new();
            memfs
                .open(&path, &crate::fs::FsOpenOptions::new().read(true))?
                .read_to_end(&mut bytes)?;
            inputs.push((path, bytes));
        }

        tree.major_compact(u64::MAX, 3)?;
        assert!(
            tree.get(b"b", crate::MAX_SEQNO)?.is_none(),
            "the filter removed b at compaction",
        );
        drop(tree);

        // The crash window: input deletion never reached the disk (restored
        // AFTER drop, or the teardown's queued deletions would re-run).
        for (path, bytes) in inputs {
            let mut f = memfs.open(
                &path,
                &crate::fs::FsOpenOptions::new().write(true).create_new(true),
            )?;
            f.write_all(&bytes)?;
        }
    }

    // Manifest loss on top.
    remove_manifest(&*memfs, &root)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the transformed output supersedes both lingering inputs: {report:?}",
    );

    let reopened = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .open()?;
    assert!(
        reopened.get(b"a", crate::MAX_SEQNO)?.is_some(),
        "the kept record must survive the rebuild",
    );
    assert!(
        reopened.get(b"b", crate::MAX_SEQNO)?.is_none(),
        "a record the committed filter removed must not resurrect from a \
         lingering input",
    );
    Ok(())
}

/// The lineage dedup counts only COMPLETE recoveries as surviving inputs: a
/// salvaged (or geometry-restricted) input already lost records, so its id
/// proves nothing about the output's contents surviving elsewhere — trading
/// a healthy output for damaged inputs would convert recoverable data into
/// permanent loss.
#[test]
fn repair_keeps_an_output_whose_inputs_survived_only_lossily() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Input 0: present but UNVERIFIABLE (forged unrecognized-ECC descriptor),
    // so the salvage-mode repair rewrites it — a non-complete recovery.
    {
        let mut w = Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?;
        for i in 0..200u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the input is non-empty");
    }
    forge_unrecognized_ecc_descriptor(&tables.join("0"))?;
    // Output 1: healthy, recording input 0 as its lineage.
    {
        let mut w = Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs))?
            .use_recency(0)
            .use_lineage(Some(vec![0]));
        w.write(InternalValue::from_components(
            b"k00000".to_vec(),
            b"folded".to_vec(),
            2,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the output is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(
        (report.recovered, report.salvaged),
        (2, 1),
        "the healthy output must be KEPT — the lossily recovered input does \
         not prove its contents survive elsewhere: {report:?}",
    );
    Ok(())
}

/// The PARTIAL case: one input of the crashed compaction is gone, so the
/// output (the only complete copy of the lost span) is KEPT — and a
/// surviving input the output's key range fully COVERS is superseded by it
/// and excluded: keeping both would apply the same merge operands twice on
/// every read of the overlap, and `lost_coverage` cannot fix that (the
/// reconciliation would see the duplicated operand as surviving and subtract
/// its WAL record instead of removing the folded copy). Nothing is lost, so
/// no coverage is reported either.
#[test]
fn repair_supersedes_an_input_a_partial_output_fully_covers() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Input 0 survives; input 1 is LOST (never written here); output 2
    // records lineage [0, 1] and fully covers input 0's key range.
    {
        let mut w = Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"a".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the input is non-empty");
    }
    {
        let mut w = Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(vec![0, 1]));
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"b".to_vec(),
            2,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the output is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the covered input is superseded by the kept output: {report:?}",
    );
    assert!(
        report.lost_coverage.is_empty(),
        "a superseded input lost nothing — its content lives in the output: \
         {report:?}",
    );
    Ok(())
}

/// SIBLING outputs of one run supersede an input their UNION covers: a
/// rotated compaction records the same lineage in every output plus an
/// adjacency link to its predecessor, so an unbroken surviving chain proves
/// the union has no gap a lost sibling could hide — and an input inside it
/// is fully redundant even when no single output contains it.
#[test]
fn repair_supersedes_an_input_covered_by_an_unbroken_sibling_union() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Input 0 spans [a, z]; input 1 is LOST. The run rotated into outputs
    // 2 [a, m] and 3 [n, z], chained 2 -> 3.
    {
        let mut w = Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?;
        for key in [b"a".as_slice(), b"z".as_slice()] {
            w.write(InternalValue::from_components(
                key.to_vec(),
                b"v".to_vec(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the input is non-empty");
    }
    for (id, keys, prev) in [
        (2u64, [b"a".as_slice(), b"m".as_slice()], None),
        (3u64, [b"n".as_slice(), b"z".as_slice()], Some(2)),
    ] {
        let mut w = Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(vec![0, 1]))
            .use_lineage_prev(prev);
        for key in keys {
            w.write(InternalValue::from_components(
                key.to_vec(),
                b"w".to_vec(),
                2,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the output is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(
        report.recovered, 2,
        "the unbroken sibling union covers the input, which is superseded: \
         {report:?}",
    );
    assert!(
        report.lost_coverage.is_empty(),
        "a superseded input lost nothing: {report:?}",
    );
    Ok(())
}

/// A BROKEN chain must not union: output 4's predecessor (3) is lost, so the
/// gap between the surviving outputs may hide the lost sibling's span — the
/// input cannot be proven redundant and is kept, with the overlaps reported.
#[test]
fn repair_keeps_an_input_when_the_sibling_chain_is_broken() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Input 0 spans [a, z]; outputs 2 [a, h] and 4 [n, z] survive, but 4's
    // predecessor (output 3, spanning the middle) is LOST.
    {
        let mut w = Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?;
        for key in [b"a".as_slice(), b"z".as_slice()] {
            w.write(InternalValue::from_components(
                key.to_vec(),
                b"v".to_vec(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the input is non-empty");
    }
    for (id, keys, prev) in [
        (2u64, [b"a".as_slice(), b"h".as_slice()], None),
        (4u64, [b"n".as_slice(), b"z".as_slice()], Some(3)),
    ] {
        let mut w = Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(vec![0, 1]))
            .use_lineage_prev(prev);
        for key in keys {
            w.write(InternalValue::from_components(
                key.to_vec(),
                b"w".to_vec(),
                2,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the output is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(
        report.recovered, 3,
        "a broken chain proves nothing; the input holds the gap's only \
         complete copy and is kept: {report:?}",
    );
    assert!(
        !report.lost_coverage.is_empty(),
        "the residual overlaps must be reported: {report:?}",
    );
    Ok(())
}

/// Repairs a tree left with input 0 over [a, z] and one output of the
/// compaction of [0, 1], whose rows are `output_keys`: input 1 is gone, and so
/// is the output after it. Returns the tree's folder with the outcome.
fn repair_beside_a_lost_input_and_output(
    output_keys: &[&str],
    transformed: bool,
    merges: bool,
) -> crate::Result<(
    tempfile::TempDir,
    crate::Config,
    crate::Result<super::RepairReport>,
)> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    let write = |mut writer: Writer, keys: &[&str], value: &str, seqno: u64| {
        for key in keys {
            writer.write(InternalValue::from_components(
                key.as_bytes(),
                value.as_bytes(),
                seqno,
                ValueType::Value,
            ))?;
        }
        assert!(writer.finish()?.is_some(), "a table with rows");
        crate::Result::Ok(())
    };
    write(
        Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?,
        &["a", "z"],
        "v",
        1,
    )?;
    write(
        Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(vec![0, 1]))
            .use_lineage_transformed(transformed),
        output_keys,
        "w",
        2,
    )?;
    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_merge_operator(
            merges.then(|| Arc::new(JoinOperands) as Arc<dyn crate::MergeOperator>),
        )
    };
    let result = config().repair();
    let config = config();
    Ok((dir, config, result))
}

/// The first output of a run stands for all its inputs held up to its last
/// key, so an input reaching past it is cut there: neither what the filter
/// removed nor an operand folded into the output is read from it again.
#[test]
fn repair_cuts_an_input_behind_the_first_output_of_a_run() -> crate::Result<()> {
    use crate::AbstractTree;

    for transformed in [false, true] {
        let (_dir, config, result) =
            repair_beside_a_lost_input_and_output(&["a", "m"], transformed, true)?;
        let report = result?;
        assert_eq!(report.recovered, 2, "transformed {transformed}: {report:?}");
        let tree = config.open()?;
        for (key, value) in [("a", "w"), ("m", "w"), ("z", "v")] {
            assert_eq!(
                tree.get(key, crate::MAX_SEQNO)?.as_deref(),
                Some(value.as_bytes()),
                "transformed {transformed}: {key}",
            );
        }
    }
    Ok(())
}

/// An output that starts above its input may follow a lost one, or the run may
/// have removed what the input starts with. Neither can be told, and the input
/// may still hold a key the filter removed inside the overlap: reads would
/// resurrect it, and a filter's verdict is not an external-WAL event a replay
/// brings back. The repair fails closed even without a merge operator.
#[test]
fn a_transformed_output_without_the_run_start_fails_on_reaching_inputs() -> crate::Result<()> {
    let (_dir, _, result) = repair_beside_a_lost_input_and_output(&["c", "m"], true, false)?;
    assert!(
        matches!(result, Err(crate::Error::Unrecoverable)),
        "{:?}",
        result.map(|r| r.recovered),
    );
    Ok(())
}

/// A compaction cut short after its first output leaves that output beside
/// every input. Whole inputs hold all there is, so the output gives way to them,
/// whether it dropped rows of its window or folded their operands. Beside a
/// damaged one it stays, as it may hold what that one lost, and the inputs give
/// up its window. Guards against a refusal with nothing lost, and against rows
/// read from both.
#[test]
fn repair_settles_the_output_of_a_run_cut_short_beside_all_its_inputs() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, MAX_SEQNO, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    struct Concat;
    impl crate::MergeOperator for Concat {
        fn merge(
            &self,
            _key: &[u8],
            base_value: Option<&[u8]>,
            operands: &[&[u8]],
        ) -> crate::Result<crate::UserValue> {
            let mut out = base_value.unwrap_or_default().to_vec();
            for operand in operands {
                out.extend_from_slice(operand);
            }
            Ok(out.into())
        }
    }

    for (transformed, merges, damaged_input) in [
        (true, false, false),
        (true, true, false),
        (false, true, true),
        (true, true, true),
    ] {
        let case = format!("transformed {transformed}, merges {merges}, damaged {damaged_input}");
        let dir = tempfile::tempdir()?;
        let tables = dir.path().join("tables");
        std::fs::create_dir_all(&tables)?;
        let fs: Arc<dyn Fs> = Arc::new(StdFs);
        let write = |writer: Writer, rows: &[(&str, &str, u64, ValueType)]| -> crate::Result<()> {
            let mut writer = writer;
            for (key, value, seqno, kind) in rows {
                writer.write(InternalValue::from_components(
                    key.as_bytes(),
                    value.as_bytes(),
                    *seqno,
                    *kind,
                ))?;
            }
            assert!(writer.finish()?.is_some(), "a table with rows");
            Ok(())
        };
        let newer = if merges {
            ValueType::MergeOperand
        } else {
            ValueType::Value
        };
        write(
            Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?,
            &[
                ("a", "1", 1, ValueType::Value),
                ("b", "1", 2, ValueType::Value),
                ("z", "1", 3, ValueType::Value),
            ],
        )?;
        write(
            Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs))?,
            &[
                ("a", "2", 4, newer),
                ("b", "", 5, ValueType::WeakTombstone),
                ("z", "2", 6, newer),
            ],
        )?;
        // The run would have gone on to `z` in a second output.
        write(
            Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?
                .use_recency(1)
                .use_lineage(Some(vec![0, 1]))
                .use_lineage_transformed(transformed),
            &[("a", if merges { "12" } else { "2" }, 4, ValueType::Value)],
        )?;
        if damaged_input {
            forge_unrecognized_ecc_descriptor(&tables.join("0"))?;
        }

        let config = || {
            Config::new(
                dir.path(),
                SequenceNumberCounter::new(100),
                SequenceNumberCounter::new(100),
            )
            .with_merge_operator(merges.then(|| Arc::new(Concat) as Arc<dyn crate::MergeOperator>))
        };
        let report = config().repair_with_salvage(damaged_input)?;
        let recovered = if damaged_input { 3 } else { 2 };
        assert_eq!(report.recovered, recovered, "{case}: {report:?}");
        assert_eq!(
            report
                .excluded_files
                .iter()
                .map(|(path, _)| path.clone())
                .collect::<Vec<_>>(),
            (!damaged_input)
                .then(|| tables.join("2"))
                .into_iter()
                .collect::<Vec<_>>(),
            "{case}: {report:?}",
        );
        // What the damaged input may have lost is reported, the output is not.
        assert_eq!(
            report
                .lost_coverage
                .iter()
                .map(|(path, ..)| path.clone())
                .chain(report.unknowable_losses.iter().cloned())
                .filter(|path| path.starts_with(&tables))
                .collect::<Vec<_>>(),
            damaged_input
                .then(|| tables.join("0"))
                .into_iter()
                .collect::<Vec<_>>(),
            "{case}: {report:?}",
        );

        let tree = config().open()?;
        let read = |key: &str| tree.get(key, MAX_SEQNO);
        let expected = if merges { b"12".as_slice() } else { b"2" };
        assert_eq!(read("a")?.as_deref(), Some(expected), "{case}");
        assert_eq!(read("b")?.as_deref(), None, "{case}");
        assert_eq!(read("z")?.as_deref(), Some(expected), "{case}");
        assert_eq!(tables.join("2").exists(), damaged_input, "{case}");
    }
    Ok(())
}

/// Joins operands onto the base value in the order they were written, so a
/// read shows one left out as well as one applied twice.
struct JoinOperands;
impl crate::MergeOperator for JoinOperands {
    fn merge(
        &self,
        _key: &[u8],
        base_value: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<crate::UserValue> {
        let mut out = base_value.unwrap_or_default().to_vec();
        for operand in operands {
            out.extend_from_slice(operand);
        }
        Ok(out.into())
    }
}

/// A table of a tree a tight-space pass left, as [`repair_reads_after`] writes
/// it: `(id, compacted from, restricted at, rows)`. One without rows is a file
/// that does not read as a table.
type PassTable<'a> = (
    u64,
    &'a [u64],
    Option<&'a str>,
    &'a [(&'a str, &'a str, u64, crate::ValueType)],
);

/// Repairs a tree of `tables` without a manifest, `damaged` one of them that
/// takes a salvage, and returns what each of `keys` then reads and which
/// tables the repair left out.
fn repair_reads_after(
    tables: &[PassTable<'_>],
    damaged: Option<u64>,
    keys: &[&str],
) -> crate::Result<(Vec<String>, Vec<u64>)> {
    repair_reads_after_dropping(&[], tables, damaged, keys)
}

/// [`repair_reads_after`] with the outputs `dropping` of a compaction that
/// dropped a key of its inputs, as a weak delete does with the write it meets.
///
/// Each comes with the key its slice ended before, `None` for one that does not
/// record it.
fn repair_reads_after_dropping(
    dropping: &[(u64, Option<&str>)],
    tables: &[PassTable<'_>],
    damaged: Option<u64>,
    keys: &[&str],
) -> crate::Result<(Vec<String>, Vec<u64>)> {
    use crate::fs::Fs;
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, MAX_SEQNO, SequenceNumberCounter};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("tables");
    std::fs::create_dir_all(&folder)?;
    let fs: Arc<dyn Fs> = Arc::new(StdFs);
    for (id, lineage, bound, rows) in tables {
        let path = folder.join(id.to_string());
        if rows.is_empty() {
            std::fs::write(&path, [0xA5; 4_096])?;
            continue;
        }
        let mut writer = Writer::new(path.clone(), *id, 0, Arc::clone(&fs))?;
        if let Some(newest) = lineage.iter().max() {
            let dropped = dropping.iter().find(|(slice, _)| slice == id);
            writer = writer
                .use_recency(*newest)
                .use_lineage(Some(lineage.to_vec()))
                .use_lineage_transformed(dropped.is_some())
                .use_lineage_end(dropped.and_then(|(_, end)| *end).map(Into::into));
        }
        for (key, value, seqno, kind) in *rows {
            writer.write(InternalValue::from_components(
                key.as_bytes(),
                value.as_bytes(),
                *seqno,
                *kind,
            ))?;
        }
        assert!(writer.finish()?.is_some(), "a table with rows");
        if damaged == Some(*id) {
            forge_unrecognized_ecc_descriptor(&path)?;
        }
        if let Some(bound) = bound {
            crate::restrict_bound::write(
                &*fs,
                &path,
                None,
                *id,
                bound.as_bytes(),
                crate::fs::SyncMode::Normal,
            )?;
        }
    }

    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::new(100),
            SequenceNumberCounter::new(100),
        )
        .with_merge_operator(Some(Arc::new(JoinOperands)))
    };
    let report = config().repair_with_salvage(damaged.is_some())?;
    let left_out = report
        .excluded_files
        .iter()
        .filter_map(|(path, _)| path.file_name()?.to_str()?.parse().ok())
        .collect();
    let tree = config().open()?;
    let reads = keys
        .iter()
        .map(|key| {
            Ok(tree
                .get(key, MAX_SEQNO)?
                .map_or_default(|value| String::from_utf8_lossy(&value).into_owned()))
        })
        .collect::<crate::Result<_>>()?;
    Ok((reads, left_out))
}

/// A slice of a tight-space pass is installed first, and then its inputs'
/// restrictions are published one by one and the inputs it consumed whole
/// removed. The manifest lost with that half done, one restriction is enough
/// to prove the slice installed: it is kept, the rest of its inputs give up
/// what it consumed, and every operand is applied once.
#[test]
fn repair_finishes_a_slice_restricted_on_some_of_its_inputs() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    for (first, second) in [
        (None, None),
        (Some("m"), None),
        (None, Some("m")),
        (Some("m"), Some("m")),
    ] {
        let (reads, _) = repair_reads_after(
            &[
                (
                    0,
                    &[],
                    first,
                    &[
                        ("a", "1", 1, Value),
                        ("b", "1", 2, Value),
                        ("m", "1", 3, Value),
                        ("z", "1", 4, Value),
                    ],
                ),
                (
                    1,
                    &[],
                    second,
                    &[
                        ("a", "2", 5, MergeOperand),
                        ("b", "2", 6, MergeOperand),
                        ("m", "2", 7, MergeOperand),
                        ("z", "2", 8, MergeOperand),
                    ],
                ),
                // Consumed whole, its removal not reached.
                (2, &[], None, &[("b", "3", 9, MergeOperand)]),
                (
                    3,
                    &[0, 1, 2],
                    None,
                    &[("a", "12", 5, Value), ("b", "123", 9, Value)],
                ),
            ],
            None,
            &["a", "b", "m", "z"],
        )?;
        assert_eq!(
            reads,
            ["12", "123", "12", "12"],
            "restricted at {first:?} and {second:?}",
        );
    }
    Ok(())
}

/// An input cut behind the output that took its start in still holds the rest,
/// though a later generation carries that output's content on. Guards against
/// the input being judged by where it began before the cut, and left out with
/// the only copy of its last rows.
#[test]
fn repair_keeps_the_rest_of_an_input_cut_behind_a_superseded_output() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    // Tables 2 and 6 are gone. Table 5 gives way to its inputs, and 7, which
    // has its content, takes the place of 5, and so of 3 and 4.
    let (reads, mut left_out) = repair_reads_after(
        &[
            (1, &[], None, &[("b", "1", 1, Value), ("z", "1", 2, Value)]),
            (
                3,
                &[1, 2],
                None,
                &[
                    ("a", "2", 3, Value),
                    ("b", "12", 4, Value),
                    ("m", "2", 5, Value),
                ],
            ),
            (4, &[], None, &[("b", "4", 6, MergeOperand)]),
            (
                5,
                &[3, 4],
                None,
                &[
                    ("a", "2", 3, Value),
                    ("b", "124", 6, Value),
                    ("m", "2", 5, Value),
                ],
            ),
            (
                7,
                &[5, 6],
                None,
                &[
                    ("a", "2", 3, Value),
                    ("b", "1246", 7, Value),
                    ("m", "2", 5, Value),
                ],
            ),
        ],
        None,
        &["a", "b", "m", "z"],
    )?;
    left_out.sort_unstable();
    assert_eq!(reads, ["2", "1246", "2", "1"], "left out: {left_out:?}");
    assert_eq!(left_out, [3, 4, 5]);
    Ok(())
}

/// A slice drops a weak delete with the write it meets, so it lacks a key its
/// inputs held. The input the pass had restricted no longer has the delete,
/// and the write must not come back from the other one.
#[test]
fn repair_beside_a_slice_that_met_a_weak_delete_does_not_bring_the_write_back() -> crate::Result<()>
{
    use crate::ValueType::{MergeOperand, Value, WeakTombstone};

    for (first, second) in [
        (None, Some("m")),
        (Some("m"), None),
        (Some("m"), Some("m")),
        (None, None),
    ] {
        let (reads, _) = repair_reads_after_dropping(
            &[(2, Some("m"))],
            &[
                (
                    0,
                    &[],
                    first,
                    &[
                        ("a", "1", 1, Value),
                        ("b", "1", 2, Value),
                        ("c", "1", 3, Value),
                        ("m", "1", 4, Value),
                    ],
                ),
                (
                    1,
                    &[],
                    second,
                    &[
                        ("a", "2", 5, MergeOperand),
                        ("b", "", 6, WeakTombstone),
                        ("c", "2", 7, MergeOperand),
                        ("m", "2", 8, MergeOperand),
                    ],
                ),
                (
                    2,
                    &[0, 1],
                    None,
                    &[("a", "12", 5, Value), ("c", "12", 7, Value)],
                ),
            ],
            None,
            &["a", "b", "c", "m"],
        )?;
        assert_eq!(
            reads,
            ["12", "", "12", "12"],
            "restricted at {first:?} and {second:?}",
        );
    }
    Ok(())
}

/// Each slice of a tight-space pass starts a chain of its own. Several of them
/// that dropped a key are all the inputs gave up, and all of them stay.
#[test]
fn repair_keeps_every_slice_that_met_a_weak_delete() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value, WeakTombstone};

    for (first, second) in [
        (Some("m"), Some("m")),
        (Some("e"), Some("m")),
        (Some("m"), Some("e")),
        (Some("m"), None),
        (None, Some("m")),
    ] {
        let (reads, left_out) = repair_reads_after_dropping(
            &[(2, Some("e")), (3, Some("m"))],
            &[
                (
                    0,
                    &[],
                    first,
                    &[
                        ("a", "1", 1, Value),
                        ("b", "1", 2, Value),
                        ("c", "1", 3, Value),
                        ("e", "1", 4, Value),
                        ("f", "1", 5, Value),
                        ("g", "1", 6, Value),
                        ("m", "1", 7, Value),
                    ],
                ),
                (
                    1,
                    &[],
                    second,
                    &[
                        ("a", "2", 8, MergeOperand),
                        ("b", "", 9, WeakTombstone),
                        ("c", "2", 10, MergeOperand),
                        ("e", "2", 11, MergeOperand),
                        ("f", "", 12, WeakTombstone),
                        ("g", "2", 13, MergeOperand),
                        ("m", "2", 14, MergeOperand),
                    ],
                ),
                (
                    2,
                    &[0, 1],
                    None,
                    &[("a", "12", 8, Value), ("c", "12", 10, Value)],
                ),
                (
                    3,
                    &[0, 1],
                    None,
                    &[("e", "12", 11, Value), ("g", "12", 13, Value)],
                ),
            ],
            None,
            &["a", "b", "c", "e", "f", "g", "m"],
        )?;
        assert_eq!(
            reads,
            ["12", "", "12", "12", "", "12", "12"],
            "restricted at {first:?} and {second:?}",
        );
        assert!(left_out.is_empty(), "{left_out:?}");
    }
    Ok(())
}

/// A key dropped at either end of a slice lies between two slices or behind
/// the last, where no slice reaches. The input whose restriction was not yet
/// written, whole or damaged, gives it up all the same: the pass ended for
/// every input before one key.
#[test]
fn repair_cuts_an_input_where_the_pass_ended_not_at_the_last_row_it_kept() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value, WeakTombstone};

    for (first, damaged) in [
        (None, None),
        (Some("e"), None),
        (Some("m"), None),
        (None, Some(0)),
    ] {
        let (reads, _) = repair_reads_after_dropping(
            &[(2, Some("e")), (3, Some("m"))],
            &[
                (
                    0,
                    &[],
                    first,
                    &[
                        ("a", "1", 1, Value),
                        ("b", "1", 2, Value),
                        ("d", "1", 3, Value),
                        ("e", "1", 4, Value),
                        ("f", "1", 5, Value),
                        ("h", "1", 6, Value),
                        ("m", "1", 7, Value),
                    ],
                ),
                (
                    1,
                    &[],
                    Some("m"),
                    &[
                        ("a", "", 8, WeakTombstone),
                        ("b", "2", 9, MergeOperand),
                        ("d", "", 10, WeakTombstone),
                        ("e", "", 11, WeakTombstone),
                        ("f", "2", 12, MergeOperand),
                        ("h", "", 13, WeakTombstone),
                        ("m", "2", 14, Value),
                    ],
                ),
                (2, &[0, 1], None, &[("b", "12", 9, Value)]),
                (3, &[0, 1], None, &[("f", "12", 12, Value)]),
            ],
            damaged,
            &["a", "b", "d", "e", "f", "h", "m"],
        )?;
        assert_eq!(
            reads,
            ["", "12", "", "", "12", "", "2"],
            "restricted at {first:?}, damaged {damaged:?}",
        );
    }
    Ok(())
}

/// A restriction past a slice that dropped keys may be one an earlier pass made,
/// or one of a later slice that is damaged, and then says nothing of how far
/// this slice reached. An input not yet restricted keeps its rows behind the
/// slice's last one. Guards against them being cut at the other pass's end,
/// with no table left that holds them.
#[test]
fn repair_cuts_no_input_at_the_end_of_another_slice() -> crate::Result<()> {
    use crate::ValueType::{Value, WeakTombstone};

    // The input an earlier pass restricted, the one whose restriction is
    // missing, and what the slice kept of them and of an input it consumed
    // whole. That one held the weak delete of `b`.
    let restricted: &[(&str, &str, u64, crate::ValueType)] =
        &[("c", "old", 1, Value), ("m", "1", 2, Value)];
    let whole: &[(&str, &str, u64, crate::ValueType)] = &[
        ("b", "1", 3, Value),
        ("c", "1", 4, Value),
        ("e", "1", 5, Value),
        ("m", "2", 6, Value),
    ];
    let kept: &[(&str, &str, u64, crate::ValueType)] =
        &[("a", "3", 7, Value), ("c", "1", 4, Value)];
    let earlier: &[(&str, &str, u64, crate::ValueType)] = &[("c", "old", 1, Value)];

    let cases: [(&str, u64, Vec<PassTable<'_>>); 4] = [
        (
            "the slice of the earlier pass was consumed whole",
            3,
            vec![
                (0, &[], Some("m"), restricted),
                (1, &[], None, whole),
                (3, &[0, 1, 2], None, kept),
            ],
        ),
        (
            "the slice of the earlier pass is outside the run",
            4,
            vec![
                (1, &[], Some("m"), restricted),
                (2, &[1], None, earlier),
                (3, &[], None, whole),
                (4, &[0, 1, 3], None, kept),
            ],
        ),
        (
            "the slice of the earlier pass was compacted on",
            5,
            vec![
                (1, &[], Some("m"), restricted),
                (3, &[2], None, earlier),
                (4, &[], None, whole),
                (5, &[0, 1, 4], None, kept),
            ],
        ),
        (
            "a later slice is unreadable",
            2,
            vec![
                (
                    0,
                    &[],
                    Some("m"),
                    &[
                        ("a", "3", 7, Value),
                        ("b", "", 8, WeakTombstone),
                        ("m", "1", 2, Value),
                    ],
                ),
                (1, &[], None, whole),
                (2, &[0, 1], None, kept),
                (3, &[], None, &[]),
            ],
        ),
    ];
    for (case, slice, tables) in cases {
        for end in [Some("d"), None] {
            let (reads, _) = repair_reads_after_dropping(
                &[(slice, end)],
                &tables,
                None,
                &["a", "b", "c", "e", "m"],
            )?;
            assert_eq!(
                reads,
                ["3", "", "1", "1", "2"],
                "{case}, its end recorded as {end:?}",
            );
        }
    }
    Ok(())
}

/// A restriction proves the pass that made it installed, not a later
/// compaction of the restricted tables: one cut short beside all its inputs,
/// the slice of the earlier pass among them, still gives way to them.
#[test]
fn repair_drops_a_run_cut_short_over_inputs_an_earlier_pass_restricted() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    let (reads, left_out) = repair_reads_after(
        &[
            (
                0,
                &[],
                Some("m"),
                &[
                    ("a", "1", 1, Value),
                    ("b", "1", 2, Value),
                    ("m", "1", 3, Value),
                ],
            ),
            (
                1,
                &[],
                Some("m"),
                &[
                    ("a", "2", 5, MergeOperand),
                    ("b", "2", 6, MergeOperand),
                    ("m", "2", 7, MergeOperand),
                ],
            ),
            (
                2,
                &[0, 1],
                None,
                &[("a", "12", 5, Value), ("b", "12", 6, Value)],
            ),
            // It would have gone on to `b` and `m` in a second output.
            (3, &[0, 1, 2], None, &[("a", "12", 5, Value)]),
        ],
        None,
        &["a", "b", "m"],
    )?;
    assert_eq!(reads, ["12", "12", "12"]);
    assert_eq!(left_out, [3]);
    Ok(())
}

/// A slice holds only the start of its inputs. Merged on into another table,
/// and its file not yet removed, it goes, and the inputs stay: they still hold
/// the rest of their rows.
#[test]
fn repair_keeps_the_inputs_of_a_slice_a_later_compaction_consumed() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    let (reads, left_out) = repair_reads_after(
        &[
            (
                0,
                &[],
                Some("m"),
                &[("a", "1", 1, Value), ("m", "1", 3, Value)],
            ),
            (
                1,
                &[],
                Some("m"),
                &[("a", "2", 5, MergeOperand), ("m", "2", 7, MergeOperand)],
            ),
            (2, &[0, 1], None, &[("a", "12", 5, Value)]),
            // Compacted from the slice and from a table that is gone.
            (4, &[2, 3], None, &[("a", "123", 9, Value)]),
        ],
        None,
        &["a", "m"],
    )?;
    assert_eq!(reads, ["123", "12"]);
    assert_eq!(left_out, [2]);
    Ok(())
}

/// The last slice of a tight-space pass consumes the rest of every input, and
/// they are removed one by one. With one of them gone, the slice may hold the
/// only copy of its rows, though the seqno of each fold is still in the other:
/// the slice stays and the other input goes. That is right too where an earlier
/// slice had consumed the missing input and this one was cut short.
#[test]
fn repair_keeps_the_last_slice_with_one_of_its_inputs_removed() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    let (reads, left_out) = repair_reads_after(
        &[
            // The first input, the base values, is gone.
            (
                1,
                &[],
                Some("m"),
                &[
                    ("a", "2", 5, MergeOperand),
                    ("m", "2", 7, MergeOperand),
                    ("z", "2", 8, MergeOperand),
                ],
            ),
            (2, &[0, 1], None, &[("a", "12", 5, Value)]),
            (
                3,
                &[0, 1],
                None,
                &[("m", "12", 7, Value), ("z", "12", 8, Value)],
            ),
        ],
        None,
        &["a", "m", "z"],
    )?;
    assert_eq!(reads, ["12", "12", "12"]);
    assert_eq!(left_out, [1]);
    Ok(())
}

/// Of a tight-space pass, the slice its inputs gave their rows up to stays. The
/// one cut short after it gives way to whole inputs, and stays beside a damaged
/// one for the rows that one may have lost, each operand applied once either
/// way.
#[test]
fn repair_settles_the_slice_cut_short_after_an_installed_one() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    for (damaged, dropped) in [(None, [3].as_slice()), (Some(1), &[])] {
        let (reads, left_out) = repair_reads_after(
            &[
                (
                    0,
                    &[],
                    Some("m"),
                    &[
                        ("a", "1", 1, Value),
                        ("m", "1", 3, Value),
                        ("z", "1", 4, Value),
                    ],
                ),
                (
                    1,
                    &[],
                    Some("m"),
                    &[
                        ("a", "2", 5, MergeOperand),
                        ("m", "2", 7, MergeOperand),
                        ("z", "2", 8, MergeOperand),
                    ],
                ),
                (2, &[0, 1], None, &[("a", "12", 5, Value)]),
                (3, &[0, 1], None, &[("m", "12", 7, Value)]),
            ],
            damaged,
            &["a", "m", "z"],
        )?;
        assert_eq!(reads, ["12", "12", "12"], "damaged {damaged:?}");
        assert_eq!(left_out, dropped, "damaged {damaged:?}");
    }
    Ok(())
}

/// Repairs, without a manifest, a tree a tight-space pass left with the first
/// of its inputs restricted at `m` and the `second` still whole. Each row of
/// the slice has a block of its own, and the one with the value `lost` is
/// damaged.
fn repair_beside_a_damaged_slice(
    second: &[(&str, &str, u64, crate::ValueType)],
    slice_rows: &[(&str, &str, u64, crate::ValueType)],
    lost: &str,
    merges: bool,
) -> crate::Result<(tempfile::TempDir, crate::Result<super::RepairReport>)> {
    repair_beside_a_damaged_slice_dropping(None, second, slice_rows, lost, merges)
}

/// [`repair_beside_a_damaged_slice`] with a slice that dropped a key of its
/// inputs and ended before `dropping`, where that is given.
fn repair_beside_a_damaged_slice_dropping(
    dropping: Option<&str>,
    second: &[(&str, &str, u64, crate::ValueType)],
    slice_rows: &[(&str, &str, u64, crate::ValueType)],
    lost: &str,
    merges: bool,
) -> crate::Result<(tempfile::TempDir, crate::Result<super::RepairReport>)> {
    use crate::ValueType::Value;
    use crate::fs::Fs;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("tables");
    std::fs::create_dir_all(&folder)?;
    let fs: Arc<dyn Fs> = Arc::new(StdFs);
    let write = |mut writer: Writer, rows: &[(&str, &str, u64, crate::ValueType)]| {
        for (key, value, seqno, kind) in rows {
            writer.write(InternalValue::from_components(
                key.as_bytes(),
                value.as_bytes(),
                *seqno,
                *kind,
            ))?;
        }
        assert!(writer.finish()?.is_some(), "a table with rows");
        crate::Result::Ok(())
    };
    write(
        Writer::new(folder.join("0"), 0, 0, Arc::clone(&fs))?,
        &[
            ("a", "first", 1, Value),
            ("b", "first", 2, Value),
            ("m", "first", 3, Value),
        ],
    )?;
    write(
        Writer::new(folder.join("1"), 1, 0, Arc::clone(&fs))?,
        second,
    )?;
    let slice = folder.join("2");
    write(
        Writer::new(slice.clone(), 2, 0, Arc::clone(&fs))?
            .use_data_block_size(1)
            .use_recency(1)
            .use_lineage(Some(vec![0, 1]))
            .use_lineage_transformed(dropping.is_some())
            .use_lineage_end(dropping.map(Into::into)),
        slice_rows,
    )?;
    let mut bytes = std::fs::read(&slice)?;
    let Some(at) = bytes
        .windows(lost.len())
        .position(|window| window == lost.as_bytes())
    else {
        panic!("the slice does not hold {lost}");
    };
    for byte in bytes.iter_mut().skip(at).take(lost.len()) {
        *byte ^= 0xff;
    }
    std::fs::write(&slice, bytes)?;
    crate::restrict_bound::write(
        &*fs,
        &folder.join("0"),
        None,
        0,
        b"m",
        crate::fs::SyncMode::Normal,
    )?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::new(100),
        SequenceNumberCounter::new(100),
    )
    .with_merge_operator(merges.then(|| Arc::new(JoinOperands) as Arc<dyn crate::MergeOperator>))
    .repair_with_salvage(true);
    Ok((dir, report))
}

/// A slice that lost an older version of a key to damage still holds the key.
/// An input that has the lost version must not give it up: a snapshot reads it.
#[test]
fn repair_keeps_an_input_with_a_version_its_damaged_slice_lost() -> crate::Result<()> {
    use crate::ValueType::Value;
    use crate::{AbstractTree, Config, MAX_SEQNO, SequenceNumberCounter};

    let versions = [("a", "-newest", 6, Value), ("a", "-second", 5, Value)];
    let [newest, second] = versions;
    let (dir, report) = repair_beside_a_damaged_slice(
        &[newest, second, ("m", "-second", 7, Value)],
        &versions,
        "-second",
        false,
    )?;
    let report = report?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::new(100),
        SequenceNumberCounter::new(100),
    )
    .open()?;
    for (key, seqno, expected) in [
        ("a", MAX_SEQNO, "-newest"),
        ("a", 6, "-second"),
        ("m", MAX_SEQNO, "-second"),
    ] {
        assert_eq!(
            tree.get(key, seqno)?.as_deref(),
            Some(expected.as_bytes()),
            "{key} at {seqno}: {report:?}",
        );
    }
    Ok(())
}

/// A lost block of rows the restricted input gave up says nothing against the
/// other input: the slice holds all that one has, so it still gives it up, and
/// each operand is applied once.
#[test]
fn repair_finishes_a_slice_damaged_only_in_rows_of_its_restricted_input() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};
    use crate::{AbstractTree, Config, MAX_SEQNO, SequenceNumberCounter};
    use std::sync::Arc;

    let (dir, report) = repair_beside_a_damaged_slice(
        &[
            ("a", "-second", 5, MergeOperand),
            ("m", "-second", 7, MergeOperand),
        ],
        &[("a", "first-second", 5, Value), ("b", "-lost-", 2, Value)],
        "-lost-",
        true,
    )?;
    let report = report?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::new(100),
        SequenceNumberCounter::new(100),
    )
    .with_merge_operator(Some(Arc::new(JoinOperands)))
    .open()?;
    for key in ["a", "m"] {
        assert_eq!(
            tree.get(key, MAX_SEQNO)?.as_deref(),
            Some(b"first-second".as_slice()),
            "{key}: {report:?}",
        );
    }
    assert!(
        report
            .lost_coverage
            .iter()
            .any(|(path, ..)| path.ends_with("2")),
        "the lost row is not reported: {report:?}",
    );
    Ok(())
}

/// A key missing from a damaged slice that also dropped keys was lost with a
/// block or deleted, and nothing on the disk tells which. The input gives it up,
/// as the installed slice had it do, so no deleted key comes back, and the
/// report names the key among the lost ones.
#[test]
fn repair_reports_a_key_lost_from_a_slice_that_met_a_weak_delete() -> crate::Result<()> {
    use crate::ValueType::Value;
    use crate::{AbstractTree, Config, MAX_SEQNO, SequenceNumberCounter};

    let (dir, report) = repair_beside_a_damaged_slice_dropping(
        Some("m"),
        &[
            ("a", "-second", 5, Value),
            ("b", "-lost-", 6, Value),
            ("c", "-second", 7, Value),
            ("m", "-second", 8, Value),
        ],
        // The version only the restricted input had proves the slice installed.
        &[
            ("a", "-second", 5, Value),
            ("a", "first", 1, Value),
            ("b", "-lost-", 6, Value),
            ("c", "-second", 7, Value),
        ],
        "-lost-",
        false,
    )?;
    let report = report?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::new(100),
        SequenceNumberCounter::new(100),
    )
    .open()?;
    for (key, expected) in [
        ("a", Some("-second")),
        ("b", None),
        ("c", Some("-second")),
        ("m", Some("-second")),
    ] {
        assert_eq!(
            tree.get(key, MAX_SEQNO)?.as_deref(),
            expected.map(str::as_bytes),
            "{key}: {report:?}",
        );
    }
    assert!(
        report.lost_coverage.iter().any(|(_, first, last, bound)| {
            (&**first..=&**last).contains(&b"b".as_slice()) && bound.is_none_or(|bound| bound >= 6)
        }),
        "the lost key is not reported: {report:?}",
    );
    Ok(())
}

/// An input gives up only what lies up to the last row the damaged slice still
/// has: a key lost from its end is read from the input.
#[test]
fn repair_reads_a_key_lost_from_the_end_of_a_slice_from_its_input() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};
    use crate::{AbstractTree, Config, MAX_SEQNO, SequenceNumberCounter};
    use std::sync::Arc;

    let (dir, report) = repair_beside_a_damaged_slice(
        &[
            ("a", "-second", 5, MergeOperand),
            ("b", "-lost-", 6, Value),
            ("m", "-second", 7, MergeOperand),
        ],
        &[("a", "first-second", 5, Value), ("b", "-lost-", 6, Value)],
        "-lost-",
        true,
    )?;
    let report = report?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::new(100),
        SequenceNumberCounter::new(100),
    )
    .with_merge_operator(Some(Arc::new(JoinOperands)))
    .open()?;
    for (key, expected) in [
        ("a", "first-second"),
        ("b", "-lost-"),
        ("m", "first-second"),
    ] {
        assert_eq!(
            tree.get(key, MAX_SEQNO)?.as_deref(),
            Some(expected.as_bytes()),
            "{key}: {report:?}",
        );
    }
    Ok(())
}

/// A damaged slice each of whose remaining rows an input still has may fold
/// what the restricted input gave up. With a key of the other input lost from
/// it, leaving it out would read that operand without its base, unreported.
#[test]
fn repair_does_not_leave_out_a_damaged_slice_for_an_input_it_cannot_cut() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    let (dir, report) = repair_beside_a_damaged_slice(
        &[
            ("a", "-second", 5, MergeOperand),
            ("b", "-lost-", 6, Value),
            ("c", "-second", 4, Value),
            ("m", "-second", 7, MergeOperand),
        ],
        &[
            ("a", "first-second", 5, Value),
            ("b", "-lost-", 6, Value),
            ("c", "-second", 4, Value),
        ],
        "-lost-",
        true,
    )?;
    assert!(
        matches!(report, Err(crate::Error::Unrecoverable)),
        "{report:?}"
    );
    assert!(dir.path().join("tables").join("2").exists());
    Ok(())
}

/// Under a merge operator the slice and the input cannot both stay, and with a
/// version lost neither replaces the other. The repair refuses and leaves the
/// only copy of the lost version where it is.
#[test]
fn repair_refuses_to_drop_an_operand_base_its_damaged_slice_lost() -> crate::Result<()> {
    use crate::ValueType::{MergeOperand, Value};

    let versions = [
        ("a", "-newest", 6, MergeOperand),
        ("a", "-second", 5, Value),
    ];
    let [newest, second] = versions;
    let (dir, report) = repair_beside_a_damaged_slice(
        &[newest, second, ("m", "-second", 7, MergeOperand)],
        &versions,
        "-second",
        true,
    )?;
    assert!(
        matches!(report, Err(crate::Error::Unrecoverable)),
        "{report:?}"
    );
    let input = std::fs::read(dir.path().join("tables").join("1"))?;
    assert!(
        input.windows(7).any(|window| window == b"-second"),
        "the only copy of the base value is gone",
    );
    Ok(())
}

/// A tree empties the tables a compaction consumed only once it is installed,
/// so an empty input proves the run committed. With another output of the run
/// lost the one left holds the only copy of that input's rows in its window:
/// it must not give way to inputs that no longer have them.
#[test]
fn repair_keeps_the_output_of_a_run_that_emptied_an_input() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn Fs> = Arc::new(StdFs);
    let write = |mut writer: Writer, rows: &[(&str, u64)]| -> crate::Result<()> {
        for (key, seqno) in rows {
            writer.write(InternalValue::from_components(
                key.as_bytes(),
                b"v",
                *seqno,
                ValueType::Value,
            ))?;
        }
        assert!(writer.finish()?.is_some(), "a table with rows");
        Ok(())
    };
    write(
        Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?,
        &[("a", 1), ("z", 2)],
    )?;
    write(
        Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs))?,
        &[("b", 3), ("z", 4)],
    )?;
    // `z` went to a second output, which is lost.
    write(
        Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(vec![0, 1]))
            .use_lineage_transformed(true),
        &[("a", 1), ("b", 3)],
    )?;
    std::fs::File::create(tables.join("0"))?.set_len(0)?;

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Unrecoverable)),
        "{result:?}"
    );
    assert!(
        std::fs::metadata(tables.join("2"))?.len() > 0,
        "the only copy of `a` is left as it was"
    );
    Ok(())
}

/// The whole run of an installed compaction supersedes each of its inputs, one
/// an earlier compaction wrote like any other. Its first key may be gone from
/// the run, so no range tells. Guards against a repair that refuses such a
/// store, or brings back what the run removed.
#[test]
fn repair_leaves_out_an_input_that_is_itself_an_output_for_the_whole_run() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, MAX_SEQNO, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn Fs> = Arc::new(StdFs);
    let write = |mut writer: Writer, rows: &[(&str, &str, u64)]| -> crate::Result<()> {
        for (key, value, seqno) in rows {
            writer.write(InternalValue::from_components(
                key.as_bytes(),
                value.as_bytes(),
                *seqno,
                ValueType::Value,
            ))?;
        }
        assert!(writer.finish()?.is_some(), "a table with rows");
        Ok(())
    };
    // Compacted from table 0, which is long gone.
    write(
        Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs))?
            .use_recency(0)
            .use_lineage(Some(vec![0]))
            .use_lineage_last(true),
        &[("a", "old", 1), ("z", "old", 2)],
    )?;
    write(
        Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?,
        &[("b", "new", 3), ("z", "new", 4)],
    )?;
    // The run removed `a`.
    write(
        Writer::new(tables.join("3"), 3, 0, Arc::clone(&fs))?
            .use_recency(2)
            .use_lineage(Some(vec![1, 2]))
            .use_lineage_transformed(true)
            .use_lineage_last(true),
        &[("b", "new", 3), ("z", "new", 4)],
    )?;
    // The tree had begun to remove the inputs.
    std::fs::File::create(tables.join("2"))?.set_len(0)?;

    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    let report = config().repair()?;
    assert_eq!(report.recovered, 1, "{report:?}");
    let tree = config().open()?;
    for (key, value) in [("a", None), ("b", Some("new")), ("z", Some("new"))] {
        assert_eq!(
            tree.get(key, MAX_SEQNO)?.as_deref(),
            value.map(str::as_bytes),
            "{key}",
        );
    }
    Ok(())
}

/// An output behind one that is gone holds the only copy of what a consumed
/// input held there. It must not give way to the inputs left, which never had
/// those rows: the repair refuses and removes nothing. Guards against a silent
/// loss reported as an output cut short.
#[test]
fn repair_does_not_drop_the_last_output_of_a_run_whose_input_is_gone() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::table::Writer;
    use crate::{Config, InternalValue, MergeOperator, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    for (transformed, merges) in [(true, false), (false, true)] {
        let case = format!("transformed {transformed}, merges {merges}");
        let dir = tempfile::tempdir()?;
        let tables = dir.path().join("tables");
        std::fs::create_dir_all(&tables)?;
        let fs: Arc<dyn Fs> = Arc::new(StdFs);
        let write = |mut writer: Writer, rows: &[(&str, u64)]| -> crate::Result<()> {
            for (key, seqno) in rows {
                writer.write(InternalValue::from_components(
                    key.as_bytes(),
                    b"v",
                    *seqno,
                    ValueType::Value,
                ))?;
            }
            assert!(writer.finish()?.is_some(), "a table with rows");
            Ok(())
        };
        write(
            Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?,
            &[("a", 1), ("m", 2), ("z", 3)],
        )?;
        // Input 1 is gone, and so is output 3. `x` was in input 1 alone.
        let output = |id: u64, prev: Option<u64>| -> crate::Result<Writer> {
            Ok(
                Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs))?
                    .use_recency(1)
                    .use_lineage(Some(vec![0, 1]))
                    .use_lineage_prev(prev)
                    .use_lineage_last(prev.is_some())
                    .use_lineage_transformed(transformed),
            )
        };
        write(output(2, None)?, &[("a", 1), ("b", 4)])?;
        write(output(4, Some(3))?, &[("x", 5), ("z", 3)])?;

        let result = Config::new(
            dir.path(),
            SequenceNumberCounter::new(100),
            SequenceNumberCounter::new(100),
        )
        .with_merge_operator(merges.then(|| Arc::new(JoinOperands) as Arc<dyn MergeOperator>))
        .repair();
        assert!(
            matches!(result, Err(crate::Error::Unrecoverable)),
            "{case}: {result:?}",
        );
        assert!(
            tables.join("4").exists(),
            "{case}: the only copy of `x` is left as it was"
        );
    }
    Ok(())
}

/// A run whose first and last outputs are there, with an input emptied or gone,
/// was installed: what it lost to damage since is lost as from any table, and
/// the inputs left are the ones the tree was removing. Guards against a refusal
/// over a damaged output, which a repair with the manifest salvages, and against
/// reading from an input what the run removed or folded.
#[test]
fn repair_salvages_a_damaged_output_of_a_whole_run_past_its_leftover_inputs() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::table::Writer;
    use crate::{
        AbstractTree, Config, InternalValue, MAX_SEQNO, MergeOperator, SequenceNumberCounter,
        ValueType,
    };
    use std::sync::Arc;

    for (transformed, merges, emptied) in [
        (true, false, true),
        (true, false, false),
        (false, true, true),
        (false, true, false),
    ] {
        let case = format!("transformed {transformed}, merges {merges}, emptied {emptied}");
        let dir = tempfile::tempdir()?;
        let tables = dir.path().join("tables");
        std::fs::create_dir_all(&tables)?;
        let fs: Arc<dyn Fs> = Arc::new(StdFs);
        let write = |mut writer: Writer, rows: &[(&str, &str, u64)]| -> crate::Result<()> {
            for (key, value, seqno) in rows {
                writer.write(InternalValue::from_components(
                    key.as_bytes(),
                    value.as_bytes(),
                    *seqno,
                    ValueType::Value,
                ))?;
            }
            assert!(writer.finish()?.is_some(), "a table with rows");
            Ok(())
        };
        write(
            Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?,
            &[
                ("a", "old", 1),
                ("c", "old", 2),
                ("m", "old", 3),
                ("z", "old", 4),
            ],
        )?;
        if emptied {
            std::fs::File::create(tables.join("1"))?;
        }
        // The run removed `c`; the block of `m` is damaged below.
        let output = |id: u64, prev: Option<u64>| -> crate::Result<Writer> {
            Ok(
                Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs))?
                    .use_data_block_size(1)
                    .use_recency(1)
                    .use_lineage(Some(vec![0, 1]))
                    .use_lineage_prev(prev)
                    .use_lineage_last(prev.is_some())
                    .use_lineage_transformed(transformed),
            )
        };
        write(output(2, None)?, &[("a", "new", 5), ("m", "-lost-", 7)])?;
        write(output(3, Some(2))?, &[("n", "new", 6), ("z", "new", 8)])?;
        let mut bytes = std::fs::read(tables.join("2"))?;
        let Some(at) = bytes.windows(6).position(|window| window == b"-lost-") else {
            panic!("self-check: the output holds the value to damage");
        };
        for byte in bytes.iter_mut().skip(at).take(6) {
            *byte ^= 0xff;
        }
        std::fs::write(tables.join("2"), bytes)?;

        let config = || {
            Config::new(
                dir.path(),
                SequenceNumberCounter::new(100),
                SequenceNumberCounter::new(100),
            )
            .with_merge_operator(merges.then(|| Arc::new(JoinOperands) as Arc<dyn MergeOperator>))
        };
        let report = config().repair_with_salvage(true)?;
        assert!(
            report
                .lost_coverage
                .iter()
                .any(|(path, ..)| path.ends_with("2")),
            "{case}: the lost row is not reported: {report:?}",
        );
        let read = || -> crate::Result<Vec<Option<Vec<u8>>>> {
            let tree = config().open()?;
            ["a", "c", "m", "n", "z"]
                .into_iter()
                .map(|key| Ok(tree.get(key, MAX_SEQNO)?.map(|value| value.to_vec())))
                .collect()
        };
        let new = Some(b"new".to_vec());
        let expected = [new.clone(), None, None, new.clone(), new];
        assert_eq!(read()?, expected, "{case}: {report:?}");

        // With the manifest it wrote lost as well, it reads the same.
        remove_manifest(&StdFs, dir.path())?;
        let report = config().repair_with_salvage(true)?;
        assert_eq!(read()?, expected, "{case}, again: {report:?}");
    }
    Ok(())
}

/// The output that dropped keys records where its run ended, and one behind it
/// may hold tombstones alone: no row, and no such record. Guards against the
/// record being looked for in the last output only: the key the run deleted,
/// past its last row, then came back from the input still there. The same where
/// a slice that starts at the recorded end goes on from such an output.
#[test]
fn repair_cuts_an_input_at_the_recorded_end_past_an_output_of_tombstones() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::range_tombstone::RangeTombstone;
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, MAX_SEQNO, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    for next_slice in [false, true] {
        let dir = tempfile::tempdir()?;
        let tables = dir.path().join("tables");
        std::fs::create_dir_all(&tables)?;
        let fs: Arc<dyn Fs> = Arc::new(StdFs);
        let write = |mut writer: Writer, rows: &[(&str, &str, u64)]| -> crate::Result<()> {
            for (key, value, seqno) in rows {
                writer.write(InternalValue::from_components(
                    key.as_bytes(),
                    value.as_bytes(),
                    *seqno,
                    ValueType::Value,
                ))?;
            }
            assert!(writer.finish()?.is_some(), "a table with rows");
            Ok(())
        };
        // Input 1, which held the weak delete of `f`, is gone.
        write(
            Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?,
            &[
                ("a", "old", 1),
                ("f", "old", 2),
                ("m", "old", 3),
                ("z", "old", 4),
            ],
        )?;
        let output = |id: u64, prev: Option<u64>| -> crate::Result<Writer> {
            Ok(
                Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs))?
                    .use_recency(1)
                    .use_lineage(Some(vec![0, 1]))
                    .use_lineage_prev(prev),
            )
        };
        write(
            output(2, None)?
                .use_lineage_transformed(true)
                .use_lineage_end(Some("m".into())),
            &[("a", "new", 5)],
        )?;
        let mut tombstones = output(3, Some(2))?;
        tombstones.write_range_tombstone(RangeTombstone::new("b".into(), "c".into(), 6));
        tombstones.cover_range_tombstones("b".into(), "c".into());
        assert!(tombstones.finish()?.is_some(), "a table of a tombstone");
        if next_slice {
            write(output(4, None)?, &[("m", "new", 7)])?;
        }

        let config = || {
            Config::new(
                dir.path(),
                SequenceNumberCounter::new(100),
                SequenceNumberCounter::new(100),
            )
        };
        let mut reads = Vec::new();
        for _ in 0..2 {
            let report = config().repair()?;
            let tree = config().open()?;
            let read = ["a", "f", "m", "z"]
                .into_iter()
                .map(|key| {
                    Ok(tree
                        .get(key, MAX_SEQNO)?
                        .map(|value| String::from_utf8_lossy(&value).into_owned()))
                })
                .collect::<crate::Result<Vec<_>>>()?;
            reads.push((read, report));
            // With the manifest it wrote lost as well, it reads the same.
            drop(tree);
            remove_manifest(&StdFs, dir.path())?;
        }
        for (read, report) in &reads {
            let m = if next_slice { "new" } else { "old" };
            assert_eq!(
                read.iter().map(Option::as_deref).collect::<Vec<_>>(),
                [Some("new"), None, Some(m), Some("old")],
                "next slice {next_slice}: {report:?}",
            );
        }
    }
    Ok(())
}

/// A table the CLEAN manifest references but whose FILE is gone entirely
/// has no directory entry to report through: the scan never sees it, so
/// without consulting the manifest the report would answer `TailOnly` over
/// lost persisted data. The recovered manifest's referenced set is joined
/// against the scanned ids, and a missing one lands in
/// `unknowable_losses` — the manifest records no key range, so the loss is
/// unscopable and the replay obligation widens to full history.
#[test]
fn a_manifest_referenced_table_missing_from_disk_is_unknowable() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .open()?
        {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
        tree.insert(b"b", b"v", 2);
        tree.flush_active_memtable(0)?;
        // A later flush: the missing table is not one the log's last edit
        // added, which recovery takes back when its file is not on disk.
        tree.insert(b"c", b"v", 3);
        tree.flush_active_memtable(0)?;
    }
    // The manifest stays intact; one referenced SST vanishes outright.
    memfs.remove_file(&root.join("tables").join("1"))?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .repair()?;
    assert_eq!(
        report.recovered, 2,
        "the surviving tables are rebuilt: {report:?}"
    );
    assert!(
        report.unknowable_losses.iter().any(|p| p.ends_with("1")),
        "the manifest-referenced missing table is an unscopable loss: {report:?}",
    );
    assert!(
        matches!(
            report.wal_replay_scope(),
            crate::repair::WalReplayScope::FullHistory
        ),
        "a vanished table widens the replay obligation: {report:?}",
    );
    Ok(())
}

/// A repair under the WRONG encryption key must fail closed, not "succeed"
/// empty. With `CURRENT` gone the open classifies as structurally repairable
/// before the key is ever exercised, and inside the scan every SST recovery
/// fails with an AEAD decrypt error — which is exactly what a missing or
/// wrong key produces on perfectly healthy ciphertext. Recording those as
/// unreadable commits a manifest around nothing and the cleanup then DELETES
/// the ciphertext files: permanent loss that re-running with the right key
/// would have avoided entirely. The decrypt failure must propagate like an
/// environmental one, leaving every file in place.
#[cfg(feature = "encryption")]
#[test]
fn a_repair_under_the_wrong_encryption_key_fails_closed() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db_enc")?;
    let good: Arc<dyn crate::encryption::EncryptionProvider> =
        Arc::new(crate::encryption::Aes256GcmProvider::new(&[0x42; 32]));
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_encryption(Some(Arc::clone(&good)))
        .open()?
        {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
        tree.insert(b"b", b"v", 2);
        tree.flush_active_memtable(0)?;
    }
    // Losing the snapshot makes the open structurally repairable BEFORE the
    // key mismatch can surface, so the repair scan is where decrypt first
    // fails.
    for e in memfs.read_dir(&root)? {
        if crate::version::recovery::snapshot_id_of(&e.file_name).is_some() {
            memfs.remove_file(&e.path)?;
        }
    }

    let wrong: Arc<dyn crate::encryption::EncryptionProvider> =
        Arc::new(crate::encryption::Aes256GcmProvider::new(&[0x13; 32]));
    let Err(err) = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_encryption(Some(Arc::clone(&wrong)))
    .repair() else {
        panic!("a wrong-key repair must fail, not commit an empty manifest");
    };
    assert!(
        matches!(&err, crate::Error::Decrypt(_)),
        "the failure names the decrypt cause: {err:?}",
    );
    // The ciphertext is untouched: re-running with the right key repairs.
    assert!(
        memfs.exists(&root.join("tables").join("0"))?
            && memfs.exists(&root.join("tables").join("1"))?,
        "no ciphertext file may be deleted by a wrong-key repair",
    );
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_encryption(Some(good))
    .repair()?;
    assert_eq!(
        report.recovered, 2,
        "the right key recovers every table: {report:?}"
    );
    Ok(())
}

/// An INCONCLUSIVE post-persist probe must not claim a committed repair:
/// with the installing rename refused and the probe of the snapshot's name
/// failing too, nothing proves the install, and returning `RepairedButUnopened` would hand
/// a consumer a replay obligation against the still-unrepaired tree (its
/// reconciliation could duplicate merge operands) while the cleanup sweeps a
/// possibly-live generation's edit logs. The sweep arms a one-shot probe
/// fault at increasing skip counts; whenever the repair fails with no
/// snapshot installed, the error must be bare.
#[test]
fn an_inconclusive_install_probe_never_claims_a_committed_repair() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    for skip in 0..8u64 {
        let memfs = Arc::new(MemFs::new());
        let root = std::path::absolute("/db")?;
        {
            let tree = match Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(memfs.clone())
            .open()?
            {
                crate::AnyTree::Standard(t) => t,
                crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
            };
            tree.insert(b"a", b"v", 1);
            tree.flush_active_memtable(0)?;
        }
        remove_manifest(&*memfs, &root)?;

        let fault = FaultFs::new((*memfs).clone());
        let snapshot = root.join("v").to_string_lossy().into_owned();
        // The rename that installs the rebuilt snapshot is refused.
        fault.injector().arm(
            FaultRule::new(FaultOp::Rename, Fault::Error(ErrorKind::Other))
                .on_path(snapshot.clone())
                .times(1),
        );
        fault.injector().arm(
            FaultRule::new(FaultOp::Metadata, Fault::Error(ErrorKind::PermissionDenied))
                .on_path(snapshot)
                .skip(skip)
                .times(1),
        );
        let result = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fault)
        .repair();

        if crate::version::recovery::installed_snapshot(&root, &*memfs)?.is_none()
            && let Err(e) = &result
        {
            assert!(
                !matches!(e, crate::Error::RepairedButUnopened { .. }),
                "no snapshot was installed, so no report may claim a committed \
                 repair (skip {skip}): {e:?}",
            );
        }
    }
    Ok(())
}

/// The byte-progress counter credits a removed temp's restriction
/// companion: the temp's removal takes the companion with it, so the
/// companion's own (later) directory entry stats `NotFound` and the
/// prologue skips it — a successful repair would report Done below 100%.
#[test]
fn repair_progress_credits_a_removed_temp_companion() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .open()?
        {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
    }
    let tables = root.join("tables");
    for name in ["9.repair-tmp", "9.repair-tmp.restrict-bound"] {
        let mut f = memfs.open(
            &tables.join(name),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &[0xEE; 64])?;
    }
    remove_manifest(&*memfs, &root)?;

    let progress = Arc::new(crate::RecoveryProgress::default());
    Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_recovery_progress(Arc::clone(&progress))
    .repair()?;

    let snap = progress.snapshot();
    assert!(
        snap.bytes_processed >= snap.bytes_total,
        "a successful repair reaches 100%: the removed companion's bytes \
         are credited at removal time: {snap:?}",
    );
    Ok(())
}

/// A `persist_version` failure AFTER it installed the rebuilt snapshot (the
/// directory sync is the one fallible step past the installing rename, and
/// here the withdrawal of the name fails too) must carry the report: the
/// snapshot on disk is installed, so once the
/// transient fault clears the retry opens it without a repair and answers
/// with no report at all. The sweep arms a one-shot directory-sync fault at
/// increasing skip counts until it lands in that window (the installed
/// snapshot proves it) and asserts the error is the report-carrying kind.
#[test]
fn an_installed_snapshot_sync_failure_carries_the_report() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    for skip in 0..64u64 {
        let memfs = Arc::new(MemFs::new());
        let root = std::path::absolute("/db")?;
        {
            let tree = match Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(memfs.clone())
            .open()?
            {
                crate::AnyTree::Standard(t) => t,
                crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
            };
            tree.insert(b"a", b"v", 1);
            tree.flush_active_memtable(0)?;
        }
        remove_manifest(&*memfs, &root)?;

        let fault = FaultFs::new((*memfs).clone());
        fault.injector().arm(
            FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
                .skip(skip)
                .times(1),
        );
        // A failed sync takes the snapshot's name back; refusing that removal
        // keeps the snapshot installed, the case under test. The persist's
        // first removal is of a leftover temporary, before anything is written.
        fault.injector().arm(
            FaultRule::new(FaultOp::RemoveFile, Fault::Error(ErrorKind::Other))
                .on_path(root.join("v").to_string_lossy())
                .skip(1),
        );
        let result = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fault)
        .repair();

        let switched = crate::version::recovery::installed_snapshot(&root, &*memfs)?.is_some();
        match result {
            Ok(_) => {
                // The fault fired before any sync (or never) without
                // reaching the post-install window at this skip; when the
                // skip exceeds every sync the repair just succeeds — the
                // window, if it exists, was at a smaller skip.
            }
            Err(e) if !switched => {
                // Failed before the install: a bare error is correct here
                // (nothing was published; the retry re-repairs).
                assert!(
                    !matches!(e, crate::Error::RepairedButUnopened { .. }),
                    "no report may claim a repair the disk disproves",
                );
            }
            Err(crate::Error::RepairedButUnopened { report, .. }) => {
                assert_eq!(
                    report.recovered, 1,
                    "the switched manifest's report rides in the error: {report:?}",
                );
                return Ok(());
            }
            Err(other) => {
                panic!("a failure after the install must carry the report, got {other:?}")
            }
        }
    }
    panic!("no skip count landed the fault in the post-install window");
}

/// When the manifest itself loads CLEANLY and repair was entered over one
/// missing unrelated file, every surviving table's manifest record — its
/// `global_seqno` ingest offset included — is recoverable. A bulk-ingested
/// SST keeps its entries at LOCAL seqno 0 and relies on that manifest-only
/// offset, so treating it as unrecoverable (the manifest-LOSS rule) would
/// exclude every healthy bulk-ingested table and delete it after the
/// commit: one missing file erasing all ingested data. The clean record's
/// offset must be reused — the table is kept AND its entries stay at their
/// real sequence position, not offset 0.
#[test]
fn a_clean_manifest_record_preserves_a_bulk_ingested_offset() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db_ingest")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
        // Bulk ingest: entries at local seqno 0 under a manifest-only offset.
        let mut ingestion = crate::tree::ingest::Ingestion::new(&tree)?;
        ingestion.write(b"ing".as_slice().into(), b"V".as_slice().into())?;
        ingestion.finish()?;
    }
    // One unrelated referenced file vanishes; the manifest stays clean.
    memfs.remove_file(&root.join("tables").join("0"))?;

    let report = config().repair()?;
    assert_eq!(
        report.recovered, 1,
        "the healthy bulk-ingested table is kept, offset from the clean \
         manifest record: {report:?}",
    );
    assert!(
        !report
            .unreadable_files
            .iter()
            .any(|(_, why)| why.contains("bulk-ingest")),
        "no healthy ingested table may be dropped over a recoverable \
         offset: {report:?}",
    );

    let tree = config().open()?;
    assert!(
        tree.get(b"ing", crate::MAX_SEQNO)?.is_some(),
        "the ingested row survives the repair",
    );
    // The offset is the REAL one, not 0: at snapshot 1 the ingested row
    // (effective seqno = manifest offset > 1) must not be visible yet. With
    // a zeroed offset its effective seqno would be 0 and it would leak into
    // this old snapshot.
    assert!(
        tree.get(b"ing", 1)?.is_none(),
        "the ingested row keeps its real sequence position, not offset 0",
    );
    Ok(())
}

/// A repair that CANNOT resolve the tree's zstd dictionary must fail, not
/// delete the blob file it could not read. An unresolvable dictionary is a
/// wrong recovery context: every frame fails to decompress identically, and
/// grading them corrupt "salvages" an intact file into nothing, drops the
/// tables referencing it, and lets the cleanup remove all of it. The operator
/// must be able to re-run once the dictionary is back.
///
/// Reaching that state now takes losing the tree's `dicts/` folder: a repair
/// loads it itself, so simply not passing `Config::dict` no longer leaves the
/// repair without a dictionary.
#[cfg(zstd_any)]
#[test]
fn a_repair_without_the_dictionary_never_discards_the_blob_file() -> crate::Result<()> {
    use crate::compression::ZstdDictionary;
    use crate::fs::{Fs, MemFs};
    use crate::{
        AbstractTree, CompressionType, Config, KvSeparationOptions, SequenceNumberCounter,
    };
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_no_dict")?;
    let samples: alloc::vec::Vec<u8> = (0..4000u32).map(|i| (i % 251) as u8).collect();
    let dict = Arc::new(ZstdDictionary::new(&samples));
    let with_dict = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .zstd_dictionary(Some(Arc::clone(&dict)))
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(16)
                .dict(Arc::clone(&dict)),
        ))
        .blob_compression(CompressionType::ZstdDict {
            level: 3,
            dict_id: dict.id(),
        })
    };
    {
        let tree = match with_dict().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
        tree.insert(b"zzz", vec![b'w'; 64], 100);
        tree.flush_active_memtable(0)?;
        // A later flush: the missing table is not one the log's last edit
        // added, which recovery takes back when its file is not on disk.
        tree.insert(b"zzzz", vec![b'x'; 64], 101);
        tree.flush_active_memtable(0)?;
    }
    // Repair entered over a missing table, with the tree's own copy of the
    // dictionary gone too, so nothing can resolve the id the blob file names.
    memfs.remove_file(&root.join("tables").join("1"))?;
    let dicts = root.join(crate::file::DICTS_FOLDER);
    memfs.remove_file(&dicts.join(dict.id().to_string()))?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_count = memfs.read_dir(&blobs)?.len();

    let without_dict = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    assert!(
        super::blob_file_yields(&without_dict(), 0)?,
        "a table that refers to it is not to be given up: the file is whole",
    );
    let result = without_dict().repair_with_salvage(true);
    assert!(
        result.is_err(),
        "a repair without the dictionary must fail closed, not report success \
         over a file it could not read: {result:?}",
    );
    assert_eq!(
        memfs.read_dir(&blobs)?.len(),
        blob_count,
        "no blob file may be removed by a repair that lacked the dictionary",
    );

    // With the dictionary the same store repairs and reads.
    let report = with_dict().repair_with_salvage(true)?;
    assert!(
        report.recovered >= 1,
        "the store repairs with it: {report:?}"
    );
    let tree = with_dict().open()?;
    assert!(
        tree.get(b"k0000", crate::MAX_SEQNO)?.is_some(),
        "the values survive the refused repair",
    );
    Ok(())
}

/// An abandoned `{id}.repair-tmp` must be swept BEFORE its source SST is
/// processed. With no committed manifest to consult, the preliminary sweep
/// returns without touching it, so the scan itself is what removes it — but
/// the scan visited the numeric `{id}` first, and salvage of that source then
/// found its `create_new` destination already occupied. `AlreadyExists` is
/// not environmental, so the source was recorded unreadable and removed after
/// the commit, and only then was the temp swept: a retry after a cancellation
/// (or any pre-commit failure) lost a source whose salvage would have
/// succeeded.
#[test]
fn an_abandoned_temp_is_swept_before_its_source_is_salvaged() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_temp_before_source")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // A source with a corrupt data block (so the repair must salvage it) and
    // the leftover temp of a previous, abandoned salvage of that very source.
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;
    {
        let table = recover_sst(sst.clone(), &fs)?;
        let offset = table
            .data_block_handles()
            .filter_map(Result::ok)
            .map(|kh| *kh.as_ref().offset())
            .next()
            .unwrap_or(0);
        drop(table);
        let mut f = fs.open(&sst, &crate::fs::FsOpenOptions::new().write(true))?;
        std::io::Seek::seek(&mut f, std::io::SeekFrom::Start(offset + 16))?;
        std::io::Write::write_all(&mut f, &[0xFFu8])?;
        crate::fs::FsFile::sync_all(&*f)?;
    }
    {
        let mut f = fs.open(
            &tables.join("0.repair-tmp"),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &[0xEE; 64])?;
    }

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone())
    .repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the source must salvage: the abandoned temp holding its destination \
         name is swept first, not after the source is condemned: {report:?}",
    );
    Ok(())
}

/// A CLEAN manifest's tree type is authoritative, and a repair run under a
/// contradicting configuration must be REFUSED before it mutates anything.
/// Rebuilding a Standard store's manifest as `Blob` (or the reverse, which no
/// surviving SST can disprove when none carries an indirection) leaves the
/// store openable only under the wrong configuration — the correct one then
/// fails with `TreeTypeMismatch` against a manifest the repair itself wrote.
#[test]
fn a_clean_manifest_tree_type_refuses_a_contradicting_repair() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_tree_type")?;
    let standard = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    {
        let tree = match standard().open()? {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
        tree.insert(b"b", b"v", 2);
        tree.flush_active_memtable(0)?;
    }
    // Repair is entered over a missing file, so the manifest still loads
    // cleanly — and it says Standard.
    memfs.remove_file(&root.join("tables").join("1"))?;

    let result = standard()
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .repair();
    assert!(
        matches!(
            &result,
            Err(crate::Error::TreeTypeMismatch {
                requested: crate::TreeType::Blob,
                actual: crate::TreeType::Standard,
            })
        ),
        "the committed type must refuse the contradicting configuration: {result:?}",
    );

    // Refused BEFORE mutating: the store is intact, so a repair under the
    // CORRECT configuration still recovers it and the tree reopens.
    let report = standard().repair()?;
    assert_eq!(
        report.recovered, 1,
        "the refused repair must leave the store repairable: {report:?}",
    );
    let tree = standard().open()?;
    assert!(
        tree.get(b"a", crate::MAX_SEQNO)?.is_some(),
        "the surviving table's rows must still read",
    );
    Ok(())
}

/// An unreferenced blob file is removed at the path it was RECOVERED from,
/// not one rebuilt from its id. The scan accepts a noncanonical spelling
/// (`blobs/01` for id 1), so removing `blobs/1` answers `NotFound` — the
/// repair reports success while the real file stays behind for the next open
/// to sweep, and that open fails if the removal is refused there.
#[test]
fn an_unreferenced_blob_is_removed_at_its_recovered_path() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_blob_spelling")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k", vec![b'v'; 64], 1);
        tree.flush_active_memtable(0)?;
    }
    // Re-spell the blob file NONCANONICALLY and drop every table, so nothing
    // references it and the repair must remove it.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let original = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .map(|e| e.path)
        .ok_or(crate::Error::Unrecoverable)?;
    // A NONCANONICAL spelling of the file's OWN id (`00` parses to 0, which is
    // what its metadata records), so the identity check passes and the scan
    // recovers it under this path.
    let respelled = blobs.join("00");
    memfs.rename(&original, &respelled)?;
    for entry in memfs.read_dir(&root.join("tables"))? {
        memfs.remove_file(&entry.path)?;
    }
    // Lose the manifest too: with a clean one the pre-scan sweep removes the
    // file by its own directory entry, which never exercises the rebuild's
    // unreferenced-blob path.
    remove_manifest(&*memfs, &root)?;

    let report = config().repair()?;
    assert!(
        !memfs.exists(&respelled)?,
        "the unreferenced blob must be removed at the path it was recovered \
         from, not at a name rebuilt from its id: {report:?}",
    );
    Ok(())
}

/// A duplicate BLOB whose metadata section parses but whose value frames
/// rotted is the same trap as the SST case: recovery reads only the metadata,
/// and the digest handed to it is recomputed from the very bytes in question,
/// so nothing there can disagree. Only the frame walk sees the damage, and
/// without it the copy is filed as a healthy exclusion.
#[test]
fn a_duplicate_blob_with_a_rotted_frame_is_unreadable() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_blob_dup_rot")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..40u32 {
            tree.insert(format!("k{i:04}"), vec![b'v'; 128], u64::from(i) + 1);
        }
        tree.flush_active_memtable(0)?;
    }

    // A second entry for the SAME id under a noncanonical spelling of that id,
    // so the scan recovers it as a genuine duplicate — with one byte of a
    // value frame flipped. Its metadata section is untouched.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let original = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .map(|e| e.path)
        .ok_or(crate::Error::Unrecoverable)?;
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut memfs.open(&original, &crate::fs::FsOpenOptions::new().read(true))?,
        &mut bytes,
    )?;
    let Some(byte) = bytes.get_mut(64) else {
        panic!("the written blob reaches the flipped offset");
    };
    *byte ^= 0xFF;
    let mut f = memfs.open(
        &blobs.join("00"),
        &crate::fs::FsOpenOptions::new().write(true).create_new(true),
    )?;
    std::io::Write::write_all(&mut f, &bytes)?;
    drop(f);

    let report = config().repair()?;
    assert_eq!(
        report.unreadable, 1,
        "a duplicate blob whose frames rotted is the corruption signal, not a \
         healthy exclusion: {report:?}",
    );
    Ok(())
}

/// A DISPLACED salvage takes its queued swap with it. Two routed folders can
/// each hold a copy of one id: the first is damaged and salvaged, the second
/// is intact and wins. The rebuilt manifest then references the intact copy,
/// so the loser's replacement must never be renamed onto that name — a
/// rename-only fault on a disposable temp would otherwise turn a good repair
/// into `RepairedButUnopened` and skip the rest of the cleanup.
#[test]
fn a_displaced_salvage_drops_its_queued_swap() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let dir = std::path::absolute("/displaced")?;
    fs.create_dir_all(&dir)?;
    let build = |name: &str| -> crate::Result<crate::table::Table> {
        let path = dir.join(name);
        let mut w = crate::table::Writer::new(path.clone(), 0, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the table is non-empty");
        recover_sst(path, &fs)
    };
    let salvaged = build("salvaged_source")?;
    let intact = build("intact")?;
    let salvaged_source = (*salvaged.path).clone();

    let mut map = crate::HashMap::default();
    let mut unreadable = Vec::new();
    let mut discard = Vec::new();
    let mut swaps = Vec::new();
    let mut redundant = crate::HashSet::default();

    // The salvage of the damaged copy queues its swap...
    super::keep_salvaged_replacement(
        &mut map,
        &mut unreadable,
        &mut redundant,
        &mut discard,
        &mut swaps,
        0,
        salvaged,
        &fs,
        &salvaged_source,
        dir.join("salvaged_source.repair-tmp"),
    )?;
    assert_eq!(swaps.len(), 1, "the salvage queued its swap");

    // ...and the INTACT duplicate then displaces it.
    super::record_best(
        &mut map,
        &mut unreadable,
        &mut redundant,
        &mut discard,
        &mut swaps,
        0,
        intact,
        super::Fidelity::Complete,
        &fs,
        &dir.join("intact"),
        false,
    )?;
    assert!(
        swaps.is_empty(),
        "the displaced salvage's swap must go with it — the manifest now names \
         the intact copy, so publishing the replacement onto that name is wrong \
         (still queued: {})",
        swaps.len(),
    );
    // ...and the replacement it would have published must be QUEUED FOR
    // REMOVAL, not merely unqueued: dropping the swap drops the only reference
    // to that temp, and left on disk it is the one shape the next open cannot
    // resolve — a temp whose digest does not match the manifest, with no
    // original beside it in that folder to prove it abandoned.
    let tmp = dir.join("salvaged_source.repair-tmp");
    assert!(
        discard.iter().any(|(_, path, _)| path == &tmp),
        "the unpublished replacement must be queued for removal: {:?}",
        discard.iter().map(|(_, p, _)| p).collect::<Vec<_>>(),
    );
    Ok(())
}

/// Between two LOSSY copies of one id, the MORE COMPLETE one is kept. Two
/// routed folders can each hold a damaged copy of the same table, and their
/// salvages recover different amounts: keeping whichever was scanned first
/// throws away rows the other salvage successfully recovered, which is
/// avoidable loss — the rebuilt manifest needs one copy per id, but nothing
/// says it must be the first one seen.
#[test]
fn the_most_complete_lossy_duplicate_is_kept() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let dir = std::path::absolute("/dup")?;
    fs.create_dir_all(&dir)?;
    // Two salvages of one id that recovered different amounts.
    let build = |name: &str, rows: u32| -> crate::Result<crate::table::Table> {
        let path = dir.join(name);
        let mut w = crate::table::Writer::new(path.clone(), 0, 0, Arc::clone(&fs))?;
        for i in 0..rows {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                b"v".to_vec(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the table is non-empty");
        recover_sst(path, &fs)
    };
    let thin = build("thin", 2)?;
    let full = build("full", 40)?;
    let (thin_path, full_path) = ((*thin.path).clone(), (*full.path).clone());

    let mut map = crate::HashMap::default();
    let displaced = super::keep_best_candidate(
        &mut map,
        0,
        super::TableCandidate {
            table: thin,
            fidelity: super::Fidelity::Salvaged,
            fs: Arc::clone(&fs),
            path: thin_path.clone(),
            matches_manifest: false,
        },
    )?;
    assert!(
        displaced.is_none(),
        "nothing to displace on the first sighting"
    );
    let Some(displaced) = super::keep_best_candidate(
        &mut map,
        0,
        super::TableCandidate {
            table: full,
            fidelity: super::Fidelity::Salvaged,
            fs: Arc::clone(&fs),
            path: full_path.clone(),
            matches_manifest: false,
        },
    )?
    else {
        panic!("the second sighting displaces one of the two");
    };
    assert_eq!(
        displaced.path, thin_path,
        "the THIN salvage must be the one displaced — keeping it would discard \
         the rows the fuller salvage recovered",
    );
    assert_eq!(
        map.get(&0).map(|c| c.path.clone()),
        Some(full_path),
        "the fuller salvage is what the rebuilt manifest keeps",
    );
    Ok(())
}

/// Rows below a table's restriction bound are hidden from every read, so they
/// say nothing for a copy. Guards against a lossy copy winning by hidden rows
/// over one that shows more, whose rows would then be lost.
#[test]
fn a_lossy_duplicate_with_more_hidden_rows_does_not_displace_one_showing_more() -> crate::Result<()>
{
    use crate::fs::{Fs, MemFs};
    use crate::{InternalValue, ValueType};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let dir = std::path::absolute("/dup")?;
    fs.create_dir_all(&dir)?;
    let candidate = |name: &str, rows: std::ops::Range<u32>| -> crate::Result<_> {
        let path = dir.join(name);
        let mut w = crate::table::Writer::new(path.clone(), 0, 0, Arc::clone(&fs))?;
        for i in rows {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                b"v".to_vec(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the table is non-empty");
        Ok(super::TableCandidate {
            table: recover_sst(path.clone(), &fs)?.with_restriction(b"k00035".into()),
            fidelity: super::Fidelity::Salvaged,
            fs: Arc::clone(&fs),
            path,
            matches_manifest: false,
        })
    };

    // 39 rows of which 4 show, against 15 of which 10 do; in either order.
    for hidden_first in [true, false] {
        let hidden = candidate("hidden", 0..39)?;
        let shown = candidate("shown", 30..45)?;
        let (first, second) = if hidden_first {
            (hidden, shown)
        } else {
            (shown, hidden)
        };
        let mut map = crate::HashMap::default();
        assert!(super::keep_best_candidate(&mut map, 0, first)?.is_none());
        let displaced = super::keep_best_candidate(&mut map, 0, second)?;
        assert_eq!(displaced.map(|c| c.path), Some(dir.join("hidden")));
        assert_eq!(map.get(&0).map(|c| &c.path), Some(&dir.join("shown")));
        drop(map);
        fs.remove_file(&dir.join("hidden"))?;
        fs.remove_file(&dir.join("shown"))?;
    }
    Ok(())
}

/// A RESTRICTED original is hashed on the manifest's own basis — its LIVE
/// SUFFIX, from the punch offset up — not over the whole file. The manifest
/// records the suffix digest for a restricted table, so hashing the reclaimed
/// prefix too could never match: the original could never prove itself, and a
/// disposable unreadable temp beside a perfectly healthy restricted SST would
/// fail every open and every repair, forever.
#[test]
fn a_restricted_original_proves_itself_on_its_live_suffix() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_restricted_suffix")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // A punched, restricted original — the shape tight-space leaves behind.
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;
    let bound: crate::UserKey = b"k00130".to_vec().into();
    let suffix_digest = {
        let table = recover_sst(sst.clone(), &fs)?;
        let punch_offset = table.punch_offset_for(bound.as_ref())?;
        drop(table);
        memfs.punch_hole(&sst, 0, punch_offset)?;
        // Exactly what the manifest stores for a restricted table.
        crate::Checksum::from_raw(crate::repair::compute_table_checksum_from(
            &*fs,
            &sst,
            punch_offset,
        )?)
    };
    // The leftover temp of an abandoned restricted salvage: unreadable.
    let tmp = tables.join("0.repair-tmp");
    {
        let mut f = fs.open(
            &tmp,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &[0xCD; 128])?;
    }

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone());
    let published =
        crate::repair::repair_tmp_is_published(&config, &fs, &tmp, 0, suffix_digest, Some(&bound))?;
    assert!(
        !published,
        "the healthy restricted original matches the manifest on its live \
         suffix, which proves the temp a disposable abandoned build",
    );
    Ok(())
}

/// A temp that READS FINE but whose digest does not match is ambiguous too.
/// It is either an abandoned build, or a COMMITTED replacement that rotted
/// after its manifest went durable — and the original beside it is the
/// damaged pre-repair source, which may lack rows the replacement recovered.
/// Answering "abandoned" on the mismatch alone deletes the only valid copy,
/// so the original must first prove itself the file the manifest names.
#[cfg(feature = "std")]
#[test]
fn a_readable_temp_with_a_mismatching_digest_is_not_condemned_alone() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_mismatching_temp")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // Both copies READ fine; neither matches the manifest's entry.
    write_multiblock_sst(&tables.join("0"), &fs)?;
    let tmp = tables.join("0.repair-tmp");
    write_multiblock_sst(&tmp, &fs)?;

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone());
    let published = crate::repair::repair_tmp_is_published(
        &config,
        &fs,
        &tmp,
        0,
        crate::Checksum::from_raw(0xDEAD_BEEF),
        None,
    );
    assert!(
        published.is_err(),
        "a mismatching digest alone must not condemn the temp while the \
         original proves nothing: {published:?}",
    );

    // With the ORIGINAL proven authoritative, the same mismatching temp IS
    // the abandoned build and is condemned.
    let original_digest = crate::Checksum::from_raw(crate::repair::compute_table_checksum(
        &*fs,
        &tables.join("0"),
    )?);
    let published =
        crate::repair::repair_tmp_is_published(&config, &fs, &tmp, 0, original_digest, None)?;
    assert!(
        !published,
        "an original matching the manifest proves the temp abandoned",
    );
    Ok(())
}

/// The RESTRICTED temp path must consult the original too. A restricted
/// repair that committed its manifest but crashed before the swap leaves the
/// manifest describing the TEMP; if that temp then fails structurally (its
/// metadata no longer decodes, so no punch offset can be located), answering
/// "abandoned build" deletes the very copy the manifest published — while the
/// surviving original does NOT match the committed checksum. Only an original
/// that PROVES itself authoritative may condemn the temp; otherwise the
/// temp's failure propagates, exactly as on the checksum paths.
#[cfg(feature = "std")]
#[test]
fn a_structurally_broken_restricted_temp_is_not_condemned_by_an_unproven_original()
-> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let fs: Arc<dyn Fs> = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_restricted_temp")?;
    let tables = root.join("tables");
    fs.create_dir_all(&tables)?;
    // The original beside the temp, and a temp whose bytes decode as nothing.
    let sst = tables.join("0");
    write_multiblock_sst(&sst, &fs)?;
    let tmp = tables.join("0.repair-tmp");
    {
        let mut f = fs.open(
            &tmp,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &[0xAB; 512])?;
    }

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone());
    // The manifest describes the committed REPLACEMENT, so its checksum
    // matches neither the broken temp nor the surviving original.
    let bound: crate::UserKey = b"k00130".to_vec().into();
    let published = crate::repair::repair_tmp_is_published(
        &config,
        &fs,
        &tmp,
        0,
        crate::Checksum::from_raw(0xDEAD_BEEF),
        Some(&bound),
    );
    assert!(
        published.is_err(),
        "with neither copy proven authoritative, the temp's failure must \
         propagate instead of condemning the manifest's own replacement: \
         {published:?}",
    );
    Ok(())
}

/// A leftover `{id}.repair-tmp` whose bytes NO LONGER READ BACK (a rotted
/// sector, a truncated build — non-environmental either way) must not hold
/// the whole tree hostage: when the ORIGINAL `{id}` still matches the clean
/// manifest's checksum, the manifest provably names the source, the temp is
/// a disposable abandoned build, and the open sweeps it and proceeds.
/// Propagation is reserved for environmental failures and for the case
/// where the original cannot be proven authoritative either (the temp could
/// then be a committed-but-unswapped replacement).
#[test]
fn an_unreadable_repair_temp_yields_to_a_proven_original() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let fault = Arc::new(FaultFs::new(crate::fs::MemFs::new()));
    let fs: Arc<dyn Fs> = fault.clone();
    let root = std::path::absolute("/db_tmp_rot")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs.clone())
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
    }
    // The manifest names table 0, so the temp-swap resolution consults its
    // checksum; the temp itself is made persistently unreadable.
    let tmp = root.join("tables").join("0.repair-tmp");
    {
        let mut f = fs.open(
            &tmp,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &[0xEE; 64])?;
    }
    for op in [FaultOp::Read, FaultOp::ReadAt] {
        fault
            .injector()
            .arm(FaultRule::new(op, Fault::Error(ErrorKind::InvalidData)).on_path("0.repair-tmp"));
    }

    let tree = config().open()?;
    assert!(
        tree.get(b"a", crate::MAX_SEQNO)?.is_some(),
        "the healthy manifest reopens past the unreadable disposable temp",
    );
    assert!(
        !fs.exists(&tmp)?,
        "the unreadable temp is swept once the original proves authoritative",
    );
    Ok(())
}

/// An abandoned repair replacement's RESTRICTION SIDECAR goes with it: a
/// restricted salvage builds `{id}.repair-tmp` plus
/// `{id}.repair-tmp.restrict-bound`, and a repair that stopped before its
/// commit leaves both. The open sweeps the temp — and must sweep the
/// companion too, because that name classifies as Foreign and would fail
/// the very same open, leaving a healthy manifest unopenable without
/// another explicit repair.
#[test]
fn an_abandoned_repair_temp_sweep_takes_its_restriction_sidecar() -> crate::Result<()> {
    use crate::fs::Fs;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"a", b"v", 1);
        tree.flush_active_memtable(0)?;
    }
    // The crash leftovers of a restricted salvage the repair never
    // committed: the unpublished replacement and its restriction sidecar.
    let tables = root.join("tables");
    let tmp = tables.join("9.repair-tmp");
    let sidecar = tables.join("9.repair-tmp.restrict-bound");
    for path in [&tmp, &sidecar] {
        let mut f = memfs.open(
            path,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        std::io::Write::write_all(&mut f, &[0xEE; 16])?;
    }

    let tree = config().open()?;
    assert!(
        tree.get(b"a", crate::MAX_SEQNO)?.is_some(),
        "the healthy manifest reopens",
    );
    assert!(!memfs.exists(&tmp)?, "the abandoned replacement is swept");
    assert!(
        !memfs.exists(&sidecar)?,
        "its restriction sidecar goes with it — left behind it classifies \
         as Foreign and fails the open",
    );
    Ok(())
}

/// One table's structurally unreadable `linked_blob_files` section must not
/// abort the whole repair: the reference set is a conservative hint (skip
/// pointless orphan salvage, reserve referenced ids), and the dependency
/// filter sets exactly that table aside — nothing that survives can point
/// at an id the set missed. Today the table scan's own `verify_blob_links`
/// catches the corruption first and routes the table to salvage, so this
/// pins the end-to-end outcome (healthy sibling recovered, corrupt table
/// reported) while the set-build's non-environmental-error tolerance
/// guards the path defensively.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_corrupt_reference_section_does_not_abort_the_blob_repair() -> crate::Result<()> {
    use crate::coding::Encode;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, KvSeparationOptions, SequenceNumberCounter, ValueType};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let tables = root.join("tables");
    memfs.create_dir_all(&blobs)?;
    memfs.create_dir_all(&tables)?;

    // Table 0: healthy, no blob references.
    {
        let mut w = crate::table::Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "table 0 is non-empty");
    }
    // Table 1: references healthy blob 7, then its reference section's
    // count header is corrupted (the digest died with the manifest, so the
    // table still recovers structurally).
    let blob_path = blobs.join("7");
    let at = {
        let mut w = crate::vlog::blob_file::writer::Writer::new(&blob_path, 7, 0, &*fs_dyn)?;
        let at = w.write(b"m", 2, &[b'x'; 300])?;
        w.finish()?;
        at
    };
    let checksum = {
        let mut w = crate::table::Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs_dyn))?;
        let (on_disk_bytes, block_bytes) = at.stored.split();
        w.link_blob_file(crate::table::writer::LinkedFile {
            blob_file_id: 7,
            len: 1,
            bytes: 300,
            on_disk_bytes,
            block_bytes,
            first_key: b"m".into(),
            last_key: b"m".into(),
        });
        let ind = crate::blob_tree::handle::BlobIndirection {
            vhandle: crate::vlog::ValueHandle {
                blob_file_id: 7,
                frame: at.frame,
                index: at.index,
            },
            size: 300,
            stored: at.stored,
        };
        w.write(InternalValue::from_components(
            b"m".to_vec(),
            ind.encode_into_vec(),
            2,
            ValueType::Indirection,
        ))?;
        w.finish()?.expect("table written").1
    };
    {
        let table = crate::table::Table::recover(crate::table::RecoverParams::new(
            tables.join("1"),
            checksum,
            1,
            Arc::clone(&fs_dyn),
            crate::comparator::default_comparator(),
            Arc::new(crate::Cache::with_capacity_bytes(1_000_000)),
        ))?;
        let handle = table
            .regions
            .linked_blob_files
            .expect("table 1 has a reference section");
        drop(table);
        let mut f = memfs.open(
            &tables.join("1"),
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        f.seek(SeekFrom::Start(*handle.offset()))?;
        // A forged record count far beyond the section's bytes: the parser
        // rejects it as invalid data.
        f.write_all(&u32::MAX.to_le_bytes())?;
    }

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the corrupt-section table is set aside; its healthy sibling is \
         recovered: {report:?}",
    );
    assert!(
        report
            .unreadable_files
            .iter()
            .any(|(path, _)| path.ends_with("1")),
        "the corrupt-section table is reported: {report:?}",
    );
    Ok(())
}

/// The STANDARD-path twin of the corrupt-reference-section pin: without
/// kv-separation configured, a table whose `linked_blob_files` section is
/// unreadable must never be published as a plain table (its type is
/// unprovable — it may hide indirection payloads) nor abort the whole
/// repair. Today the scan's `verify_blob_links` routes it aside first; the
/// tree-type check's own set-aside arm guards the path defensively.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_corrupt_reference_section_is_never_published_as_standard() -> crate::Result<()> {
    use crate::coding::Encode;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let tables = root.join("tables");
    memfs.create_dir_all(&blobs)?;
    memfs.create_dir_all(&tables)?;

    {
        let mut w = crate::table::Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "table 0 is non-empty");
    }
    let blob_path = blobs.join("7");
    let at = {
        let mut w = crate::vlog::blob_file::writer::Writer::new(&blob_path, 7, 0, &*fs_dyn)?;
        let at = w.write(b"m", 2, &[b'x'; 300])?;
        w.finish()?;
        at
    };
    let checksum = {
        let mut w = crate::table::Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs_dyn))?;
        let (on_disk_bytes, block_bytes) = at.stored.split();
        w.link_blob_file(crate::table::writer::LinkedFile {
            blob_file_id: 7,
            len: 1,
            bytes: 300,
            on_disk_bytes,
            block_bytes,
            first_key: b"m".into(),
            last_key: b"m".into(),
        });
        let ind = crate::blob_tree::handle::BlobIndirection {
            vhandle: crate::vlog::ValueHandle {
                blob_file_id: 7,
                frame: at.frame,
                index: at.index,
            },
            size: 300,
            stored: at.stored,
        };
        w.write(InternalValue::from_components(
            b"m".to_vec(),
            ind.encode_into_vec(),
            2,
            ValueType::Indirection,
        ))?;
        w.finish()?.expect("table written").1
    };
    {
        let table = crate::table::Table::recover(crate::table::RecoverParams::new(
            tables.join("1"),
            checksum,
            1,
            Arc::clone(&fs_dyn),
            crate::comparator::default_comparator(),
            Arc::new(crate::Cache::with_capacity_bytes(1_000_000)),
        ))?;
        let handle = table
            .regions
            .linked_blob_files
            .expect("table 1 has a reference section");
        drop(table);
        let mut f = memfs.open(
            &tables.join("1"),
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        f.seek(SeekFrom::Start(*handle.offset()))?;
        f.write_all(&u32::MAX.to_le_bytes())?;
    }

    // NO kv separation: the standard rebuild must set the unprovable table
    // aside, keep the healthy sibling, and never publish indirection
    // payloads as values.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "only the provably-standard sibling is published: {report:?}",
    );
    assert!(
        report
            .unreadable_files
            .iter()
            .any(|(path, _)| path.ends_with("1")),
        "the unprovable table is set aside and reported: {report:?}",
    );
    Ok(())
}

/// The fresh-id blob allocator reserves every id the recovered tables
/// still REFERENCE, not only ids present on disk: an SST may point at a
/// blob file that no longer exists, and allocating that missing id to an
/// unrelated salvage replacement would let the dependency check find the
/// id present and keep the SST — whose handles then resolve against the
/// wrong file's records.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_salvage_never_allocates_a_missing_referenced_id() -> crate::Result<()> {
    use crate::coding::Encode;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, KvSeparationOptions, SequenceNumberCounter, ValueType};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let tables = root.join("tables");
    memfs.create_dir_all(&blobs)?;
    memfs.create_dir_all(&tables)?;

    // Blob 0: three frames; the LAST frame's trailer is corrupted so the
    // scan salvages the two live frames into a fresh-id replacement.
    let blob0 = blobs.join("0");
    let at0 = {
        let mut w = crate::vlog::blob_file::writer::Writer::one_frame_each(&blob0, 0, 0, &*fs_dyn)?;
        let at = w.write(b"a", 1, &[b'x'; 300])?;
        w.write(b"b", 2, &[b'y'; 300])?;
        w.write(b"c", 3, &[b'z'; 300])?;
        w.finish()?;
        at
    };
    {
        let last = crate::vlog::BlobFileScanner::new(&blob0, &*fs_dyn, 0)?
            .collect::<crate::Result<Vec<_>>>()?
            .last()
            .expect("a last frame")
            .frame_end;
        let mut f = memfs.open(
            &blob0,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*f, last - 8, 1)?;
        f.seek(SeekFrom::Start(last - 8))?;
        f.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }

    // The SST references blob 0 AND the MISSING blob 1 — exactly the id the
    // pre-fix allocator would hand the salvage replacement.
    {
        let mut w = crate::table::Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        let (on_disk_bytes, block_bytes) = at0.stored.split();
        w.link_blob_file(crate::table::writer::LinkedFile {
            blob_file_id: 0,
            len: 1,
            bytes: 300,
            on_disk_bytes,
            block_bytes,
            first_key: b"a".into(),
            last_key: b"a".into(),
        });
        w.link_blob_file(crate::table::writer::LinkedFile {
            blob_file_id: 1,
            len: 1,
            bytes: 300,
            on_disk_bytes: 100,
            block_bytes: 0,
            first_key: b"m".into(),
            last_key: b"m".into(),
        });
        let ind0 = crate::blob_tree::handle::BlobIndirection {
            vhandle: crate::vlog::ValueHandle {
                blob_file_id: 0,
                frame: at0.frame,
                index: at0.index,
            },
            size: 300,
            stored: at0.stored,
        };
        let ind1 = crate::blob_tree::handle::BlobIndirection {
            vhandle: crate::vlog::ValueHandle {
                blob_file_id: 1,
                frame: 0,
                index: 0,
            },
            size: 300,
            stored: crate::blob_tree::handle::Stored::Frames(100),
        };
        w.write(InternalValue::from_components(
            b"a".to_vec(),
            ind0.encode_into_vec(),
            1,
            ValueType::Indirection,
        ))?;
        w.write(InternalValue::from_components(
            b"m".to_vec(),
            ind1.encode_into_vec(),
            2,
            ValueType::Indirection,
        ))?;
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;
    assert_eq!(
        report.recovered, 0,
        "blob 1 is referenced but gone; the salvage replacement must not be \
         allocated onto that id, so the table's dependency stays missing and \
         the table is excluded: {report:?}",
    );
    Ok(())
}

/// A repair configured WITHOUT kv-separation must not rebuild a Standard
/// manifest over blob-backed SSTs: with the manifest gone the open's
/// tree-type check never runs, and the rebuilt tree would open fine while
/// `get` returns encoded indirection handles as user values and the blob
/// files stay outside the manifest. The recovered tables' own
/// `linked_blob_files` sections prove the store's type — fail closed with
/// the same mismatch error a healthy open raises.
#[test]
fn repair_rejects_blob_backed_ssts_without_kv_separation() -> crate::Result<()> {
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(crate::fs::MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k", vec![b'v'; 64], 1);
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&*memfs, &root)?;

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .repair();
    assert!(
        matches!(
            result,
            Err(crate::Error::TreeTypeMismatch {
                requested: crate::TreeType::Standard,
                actual: crate::TreeType::Blob,
            })
        ),
        "blob-backed SSTs must not be rebuilt into a Standard manifest: {:?}",
        result.map(|r| r.recovered),
    );
    Ok(())
}

/// ANCESTRY across compaction generations: input A survives beside the
/// untransformed intermediate B (excluded as derived — A is its history)
/// and B's TRANSFORMED descendant C, whose complete run covers B. C's
/// content is the filtered fold of B — which is the fold of A — so A's
/// filtered rows must not resurface: superseding B transitively supersedes
/// A, and only C is published.
#[test]
fn repair_supersedes_ancestry_through_an_excluded_intermediate() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A (id 0): the original flush, holding k@1.
    {
        let mut w = Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "A is non-empty");
    }
    // B (id 1): the untransformed fold of A (same record).
    {
        let mut w = Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs))?
            .use_recency(0)
            .use_lineage(Some(vec![0]))
            .use_lineage_last(true);
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "B is non-empty");
    }
    // C (id 2): the TRANSFORMED complete-run fold of B — the filter removed
    // k and kept only m.
    {
        let mut w = Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(vec![1]))
            .use_lineage_transformed(true)
            .use_lineage_last(true);
        w.write(InternalValue::from_components(
            b"m".to_vec(),
            b"w".to_vec(),
            2,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "C is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "C's complete run covers B, and superseding B transitively \
         supersedes A — publishing A would resurrect the filtered k: {report:?}",
    );
    Ok(())
}

/// The UNPROVABLE ancestry: the transformed C's run is incomplete (no
/// run-closing marker) and its written range is disjoint from B's, so nothing
/// proves C incorporated B, yet C's filter removed rows that live on in B's
/// history carrier (A, after B's exclusion). No range test can see this. With
/// an input of C gone, C holds rows nothing else does, and the rebuild is
/// rejected; with every input there, C gives way to them.
#[test]
fn a_transformed_output_with_a_live_history_carrier_is_never_published_beside_it()
-> crate::Result<()> {
    live_history_carrier_case(true)?;
    live_history_carrier_case(false)
}

fn live_history_carrier_case(input_lost: bool) -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // A (id 0) holds k@1; B (id 1) is its untransformed fold; C (id 2) is a
    // TRANSFORMED, INCOMPLETE-run fold of B whose written range [m, m] is
    // disjoint from B's [k, k] (the filter removed k in C's window).
    {
        let mut w = Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "A is non-empty");
    }
    {
        let mut w = Writer::new(tables.join("1"), 1, 0, Arc::clone(&fs))?
            .use_recency(0)
            .use_lineage(Some(vec![0]))
            .use_lineage_last(true);
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "B is non-empty");
    }
    {
        let mut w = Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(if input_lost { vec![1, 9] } else { vec![1] }))
            .use_lineage_transformed(true);
        w.write(InternalValue::from_components(
            b"m".to_vec(),
            b"w".to_vec(),
            2,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "C is non-empty");
    }

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair();
    if input_lost {
        assert!(
            matches!(result, Err(crate::Error::Unrecoverable)),
            "a retained transformed output whose input history keeps a live \
             unsuperseded carrier must fail the repair: {:?}",
            result.map(|r| r.recovered),
        );
        return Ok(());
    }
    let report = result?;
    let mut excluded: Vec<_> = report
        .excluded_files
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    excluded.sort();
    assert_eq!(report.recovered, 1, "{report:?}");
    assert_eq!(excluded, [tables.join("1"), tables.join("2")], "{report:?}");
    Ok(())
}

/// A RESIDUAL overlap fails closed under a merge operator: the kept input's
/// records inside the overlap are also folded into the kept output, and no
/// replay can remove that operand multiplicity. The output does not start its
/// run, so the input cannot be cut behind it: what it holds below may be of an
/// output that is lost. Value-only deployments keep the report-and-publish path
/// pinned by [`repair_reports_the_overlap_of_a_partially_covered_input`].
#[test]
fn repair_rejects_a_residual_overlap_under_a_merge_operator() -> crate::Result<()> {
    let (_dir, _, result) = repair_beside_a_lost_input_and_output(&["c", "m"], false, true)?;
    assert!(
        matches!(result, Err(crate::Error::Unrecoverable)),
        "{:?}",
        result.map(|r| r.recovered),
    );
    Ok(())
}

/// The RESIDUAL partial case: the surviving input reaches BEYOND the kept
/// output's range (its remainder belonged to a lost sibling output of the
/// same run), so it cannot be superseded — dropping it would lose live
/// records. Both are kept and the overlap is reported.
#[test]
fn repair_reports_the_overlap_of_a_partially_covered_input() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Input 0 spans [a, z]; the surviving output 2 (lineage [0, 1]) spans
    // only [a, m] — the [n, z] remainder was in a LOST sibling output.
    {
        let mut w = Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs))?;
        for key in [b"a".as_slice(), b"z".as_slice()] {
            w.write(InternalValue::from_components(
                key.to_vec(),
                b"v".to_vec(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the input is non-empty");
    }
    {
        let mut w = Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?
            .use_recency(1)
            .use_lineage(Some(vec![0, 1]));
        for key in [b"a".as_slice(), b"m".as_slice()] {
            w.write(InternalValue::from_components(
                key.to_vec(),
                b"v".to_vec(),
                2,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the output is non-empty");
    }

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair()?;
    assert_eq!(
        report.recovered, 2,
        "an input reaching beyond the output holds live records and is kept: \
         {report:?}",
    );
    assert!(
        !report.lost_coverage.is_empty(),
        "the residual overlap must be reported — reads there may double-apply \
         merge operands: {report:?}",
    );
    Ok(())
}

/// A committed repair whose FOLLOW-UP open fails must not drop the only
/// [`crate::RepairReport`]: the retry finds a healthy manifest, opens without
/// a repair, and answers `None`, so an external-WAL consumer would never
/// learn the replay obligation. The report ships with the error instead.
#[test]
fn open_or_repair_carries_the_report_when_the_follow_up_open_fails() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    // The rebuilt manifest is `v0`: its CREATE (first open) succeeds, the
    // post-repair open's READ of it fails transiently.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Interrupted))
            .on_path(root.join("v0").to_string_lossy())
            .skip(1),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .open_or_repair(crate::repair::RepairPolicy::default());

    match result {
        Err(err @ crate::Error::RepairedButUnopened { .. }) => {
            // The wrapped failure is reachable through the STANDARD error
            // chain, so generic logging and transient-retry classifiers see
            // it without matching this variant by name.
            assert!(
                matches!(
                    core::error::Error::source(&err).and_then(|s| s.downcast_ref::<crate::Error>()),
                    Some(crate::Error::Io(_)),
                ),
                "source() must expose the follow-up open's failure",
            );
            let crate::Error::RepairedButUnopened { report, cause } = err else {
                unreachable!("matched above");
            };
            assert_eq!(
                report.recovered, 1,
                "the committed repair's report rides with the error: {report:?}",
            );
            assert!(
                matches!(&*cause, crate::Error::Io(e) if e.kind() == ErrorKind::Interrupted),
                "the open's own failure is preserved as the cause: {cause:?}",
            );
        }
        other => panic!(
            "a failed post-repair open must carry the completed report, not \
             drop it: {:?}",
            other.map(|(_, r)| r),
        ),
    }
    Ok(())
}

/// A failure writing or syncing a salvage's OUTPUT says nothing about the
/// SOURCE's bytes: grading the source unreadable on it would exclude the
/// source and the tables that reference it, and the cleanup after the commit
/// would remove intact data. Whichever directory sync of the repair fails
/// once, a retry on a healthy filesystem reads back every intact value.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_failed_salvage_output_never_costs_the_source() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .with_kv_separation(Some(frame_per_value()))
    };

    for skip in 0u64..10 {
        let memfs = Arc::new(MemFs::new());
        {
            let crate::AnyTree::Blob(tree) = config(memfs.clone()).open()? else {
                panic!("expected blob tree");
            };
            for i in 0..8u32 {
                tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
            }
            tree.flush_active_memtable(0)?;
        }
        // Corrupt the LAST frame, so the blob is salvaged into a replacement.
        let fs_dyn: Arc<dyn Fs> = memfs.clone();
        let blob_path = memfs
            .read_dir(&blobs)?
            .into_iter()
            .find(|e| !e.is_dir)
            .expect("one blob file")
            .path;
        let last = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
            .collect::<crate::Result<Vec<_>>>()?
            .last()
            .expect("a last frame")
            .frame_end;
        {
            let mut file = memfs.open(
                &blob_path,
                &crate::fs::FsOpenOptions::new().read(true).write(true),
            )?;
            let byte = crate::file::read_exact(&*file, last - 8, 1)?;
            file.seek(SeekFrom::Start(last - 8))?;
            file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
        }
        remove_manifest(&*memfs, &root)?;

        let fault = FaultFs::new((*memfs).clone());
        fault.injector().arm(
            FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
                .skip(skip)
                .once(),
        );
        let first = config(Arc::new(fault)).repair();

        // The filesystem is healthy again: whatever the first attempt did, the
        // retry (or the open of what it committed) serves every intact value.
        let tree = config(memfs).open_or_repair(crate::repair::RepairPolicy::default());
        let tree = match tree {
            Ok((tree, _)) => tree,
            Err(e) => panic!("skip={skip}: the tree does not open after {first:?}: {e:?}"),
        };
        for i in 0..7u32 {
            assert!(
                tree.get(format!("k{i:04}").as_bytes(), crate::SeqNo::MAX)?
                    .is_some(),
                "skip={skip}, first repair {:?}: intact k{i:04} was lost",
                first.as_ref().map(|r| (r.recovered, r.unreadable)),
            );
        }
    }
    Ok(())
}

/// The post-failure install probe must fail SAFE: a probe that cannot stat
/// the rebuilt snapshot's name (a transient or permission failure) proves
/// nothing about the install, and treating it as "not installed" lets the
/// still-armed guard delete replacements a PUBLISHED manifest references: a
/// repaired tree with missing blob files. The sweep drives a directory-sync
/// fault through every sync in the commit sequence (including the one AFTER
/// the installing rename)
/// while the probe is refused; whatever the outcome, an installed rebuilt
/// snapshot must still resolve every value.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn an_unreadable_install_probe_preserves_published_replacements() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);

    let fixture = || -> crate::Result<Arc<MemFs>> {
        let memfs = Arc::new(MemFs::new());
        {
            let tree = match Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(memfs.clone())
            .with_kv_separation(Some(frame_per_value()))
            .open()?
            {
                crate::AnyTree::Blob(t) => t,
                crate::AnyTree::Standard(_) => panic!("expected blob tree"),
            };
            for i in 0..8u32 {
                tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
            }
            tree.flush_active_memtable(0)?;
        }
        let fs_dyn: Arc<dyn Fs> = memfs.clone();
        let blob_path = memfs
            .read_dir(&blobs)?
            .into_iter()
            .find(|e| !e.is_dir)
            .expect("one blob file")
            .path;
        let last = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
            .collect::<crate::Result<Vec<_>>>()?
            .last()
            .expect("a last frame")
            .frame_end;
        {
            let mut file = memfs.open(
                &blob_path,
                &crate::fs::FsOpenOptions::new().read(true).write(true),
            )?;
            let byte = crate::file::read_exact(&*file, last - 8, 1)?;
            file.seek(SeekFrom::Start(last - 8))?;
            file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
        }
        remove_manifest(&*memfs, &root)?;
        Ok(memfs)
    };

    for skip in 0u64..10 {
        let memfs = fixture()?;
        let fault = FaultFs::new((*memfs).clone());
        // One directory sync in the commit sequence fails...
        fault
            .injector()
            .arm(FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other)).skip(skip));
        // ...and the probe cannot stat the rebuilt snapshot's name to find out
        // what happened.
        fault.injector().arm(
            FaultRule::new(FaultOp::Metadata, Fault::Error(ErrorKind::PermissionDenied))
                .on_path(root.join("v").to_string_lossy()),
        );

        let result = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fault)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .repair();

        // The invariant, whatever the fault timing hit: an installed rebuilt
        // snapshot resolves every surviving value: the guard must never have
        // deleted a file the published manifest references.
        if crate::version::recovery::installed_snapshot(&root, &*memfs)?.is_some() {
            let tree = Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(memfs)
            .with_kv_separation(Some(
                KvSeparationOptions::default().separation_threshold(16),
            ))
            .open()?;
            // The corrupt LAST record's key may be gone; every other value
            // must read back through the (possibly replaced) blob file.
            for i in 0..7u32 {
                assert!(
                    tree.get(format!("k{i:04}").as_bytes(), crate::SeqNo::MAX)?
                        .is_some(),
                    "skip={skip}, repair={:?}: a committed manifest must \
                     resolve its values — a referenced blob file was deleted",
                    result.as_ref().map(|r| r.recovered),
                );
            }
        }
    }
    Ok(())
}

/// A persist failure BEFORE the install must unwind the published fresh-id
/// blob replacements. The guard was disarmed ahead of `persist_version`,
/// whose create / encode / finish steps are all fallible before the log
/// installs the snapshot, so a manifest-write error left the
/// uncommitted replacement in `blobs/`, and every failed attempt stacked
/// another fresh-id copy (the retry salvages the damaged original again),
/// walking recovery toward ENOSPC under exactly the tight-space conditions
/// repair targets.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_failed_manifest_write_unwinds_published_blob_replacements() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};

    let (memfs, root, blob_path) = a_blob_tree_with_a_damaged_tail()?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);

    // The rebuilt snapshot's write (the only `v*` file left to write) dies
    // with ENOSPC, strictly BEFORE its rename installs it.
    let fault = FaultFs::new(MemFs::clone(&memfs));
    fault.injector().arm(
        FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::StorageFull))
            .on_path(root.join("v").to_string_lossy()),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair();
    assert!(
        result.is_err(),
        "the manifest write fault must fail the repair: {:?}",
        result.map(|r| r.recovered),
    );
    assert!(
        crate::version::recovery::installed_snapshot(&root, &*memfs)?.is_none(),
        "self-check: the fault fired before the install",
    );

    let leftover: Vec<String> = memfs
        .read_dir(&blobs)?
        .into_iter()
        .filter(|e| !e.is_dir)
        .map(|e| e.file_name)
        .collect();
    assert_eq!(
        leftover,
        vec![
            blob_path
                .file_name()
                .expect("blob file name")
                .to_string_lossy()
                .to_string()
        ],
        "an uncommitted fresh-id replacement must be unwound, or every \
         failed attempt stacks another copy",
    );
    Ok(())
}

/// An install whose withdrawal is not durable may come back after a power
/// loss: the rebuilt snapshot's name is gone now, but it can still be the
/// installed one, naming the fresh-id blob replacement, which therefore stays.
#[test]
fn a_repair_whose_install_cannot_be_withdrawn_keeps_its_blob_replacements() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs, SyncKind};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};

    let repair = |fs: FaultFs<MemFs>, root: &std::path::Path| {
        Config::new(
            root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fs)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .repair()
    };

    // A repair of the same tree without a fault tells which directory sync
    // under the tree folder installs the rebuilt snapshot: the first after
    // the snapshot's own data sync.
    let (probe_fs, root, _) = a_blob_tree_with_a_damaged_tail()?;
    let under_root = |path: &std::path::Path| path.starts_with(&root);
    let probe = FaultFs::new(MemFs::clone(&probe_fs));
    let injector = probe.injector();
    repair(probe, &root)?;
    let syncs = injector.take_syncs();
    let snapshot_synced = syncs
        .iter()
        .position(|(path, kind)| {
            *kind != SyncKind::Directory
                && path.parent() == Some(&*root)
                && path
                    .file_name()
                    .and_then(|name| name.to_str()?.strip_suffix(".tmp"))
                    .and_then(crate::version::recovery::snapshot_id_of)
                    .is_some()
        })
        .ok_or(crate::Error::Unrecoverable)?;
    let skip = syncs
        .iter()
        .take(snapshot_synced)
        .filter(|(path, kind)| *kind == SyncKind::Directory && under_root(path))
        .count();

    let (memfs, root, _) = a_blob_tree_with_a_damaged_tail()?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let fault = FaultFs::new(MemFs::clone(&memfs));
    // The install's directory sync fails, and so does the withdrawal's.
    fault.injector().arm(
        FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
            .on_path(root.to_string_lossy())
            .skip(skip as u64)
            .times(2),
    );
    let result = repair(fault, &root);
    assert!(
        matches!(result, Err(crate::Error::InstallOutcomeUnknown(_))),
        "the install can be neither made durable nor withdrawn: {:?}",
        result.map(|r| r.recovered),
    );
    assert_eq!(
        memfs
            .read_dir(&blobs)?
            .into_iter()
            .filter(|e| !e.is_dir)
            .count(),
        2,
        "the damaged original and its replacement both stay",
    );
    Ok(())
}

/// An install whose name cannot be taken back after its directory sync failed
/// is still visible, yet a power loss may undo it. Until a directory sync has
/// made it durable the repair has not committed, so it must not answer as a
/// committed repair, nor install over it a snapshot that no longer owes its
/// report.
#[test]
fn a_repair_whose_install_is_visible_but_unsynced_keeps_its_report_owed() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs, SyncKind};
    use crate::io::ErrorKind;

    // A repair of the same tree without a fault tells which directory sync
    // under the tree folder installs the rebuilt snapshot, and its id.
    let (probe_fs, root, _) = a_blob_tree_with_a_damaged_tail()?;
    let probe = FaultFs::new(MemFs::clone(&probe_fs));
    let injector = probe.injector();
    a_blob_tree_config(probe, &root).repair()?;
    let syncs = injector.take_syncs();
    let snapshot_synced = syncs
        .iter()
        .position(|(path, kind)| {
            *kind != SyncKind::Directory
                && path.parent() == Some(&*root)
                && path
                    .file_name()
                    .and_then(|name| name.to_str()?.strip_suffix(".tmp"))
                    .and_then(crate::version::recovery::snapshot_id_of)
                    .is_some()
        })
        .ok_or(crate::Error::Unrecoverable)?;
    let skip = syncs
        .iter()
        .take(snapshot_synced)
        .filter(|(path, kind)| *kind == SyncKind::Directory && path.starts_with(&root))
        .count();
    // The snapshot the repair installs is the rebuilt one, owing the report.
    let id = crate::version::recovery::installed_snapshot(&root, &*probe_fs)?
        .ok_or(crate::Error::Unrecoverable)?;

    let (memfs, root, _) = a_blob_tree_with_a_damaged_tail()?;
    let fault = FaultFs::new(MemFs::clone(&memfs));
    // The install's directory sync fails and so does every later one of the
    // tree folder; the withdrawal cannot remove the name (its first removal
    // under that name is the persist's own leftover temporary).
    fault.injector().arm(
        FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
            .on_path(root.to_string_lossy())
            .skip(skip as u64),
    );
    fault.injector().arm(
        FaultRule::new(FaultOp::RemoveFile, Fault::Error(ErrorKind::Other))
            .on_path(root.join(format!("v{id}")).to_string_lossy())
            .skip(1)
            .times(1),
    );
    let result = a_blob_tree_config(fault, &root).repair();
    assert!(
        matches!(result, Err(crate::Error::InstallOutcomeUnknown(_))),
        "an install no sync made durable is not a committed repair: {:?}",
        result.map(|r| r.recovered),
    );
    assert!(
        memfs.exists(&root.join(format!("v{id}")))?,
        "self-check: the name could not be withdrawn",
    );
    assert!(
        crate::version::recovery::owed_repair_report(&root, &*memfs, None)?.is_some(),
        "the visible snapshot owes the report: the next open hands it out",
    );
    Ok(())
}

/// The configuration the damaged-tail blob fixture is repaired and opened
/// with, over `fs`.
fn a_blob_tree_config(
    fs: crate::fs::FaultFs<crate::fs::MemFs>,
    root: &std::path::Path,
) -> crate::Config {
    crate::Config::new(
        root,
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_fs(fs)
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(16),
    ))
}

/// A rebuilt snapshot whose install and withdrawal both failed to sync, and
/// which a power loss then kept: the damaged-tail blob fixture after such a
/// repair. Returns the filesystem, the tree's folder, and the report a repair
/// of the fixture without a fault answers with.
fn an_unknown_install_that_survived() -> crate::Result<(
    std::sync::Arc<crate::fs::MemFs>,
    std::path::PathBuf,
    crate::RepairReport,
)> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs, SyncKind};
    use crate::io::ErrorKind;

    /// Copies the file `path` of `from` onto `to`, replacing what is there.
    fn copy_file(from: &MemFs, to: &MemFs, path: &std::path::Path) -> crate::Result<()> {
        let file = from.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
        let len =
            usize::try_from(from.metadata(path)?.len).map_err(|_| crate::Error::Unrecoverable)?;
        let bytes = crate::file::read_exact(&*file, 0, len)?;
        let mut copy = to.open(
            path,
            &crate::fs::FsOpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true),
        )?;
        std::io::Write::write_all(&mut copy, &bytes)?;
        Ok(())
    }
    /// Copies the folder `dir` of `from`, with all it holds, onto `to`.
    fn copy_folder(from: &MemFs, to: &MemFs, dir: &std::path::Path) -> crate::Result<()> {
        to.create_dir_all(dir)?;
        for entry in from.read_dir(dir)? {
            if entry.is_dir {
                copy_folder(from, to, &entry.path)?;
            } else {
                copy_file(from, to, &entry.path)?;
            }
        }
        Ok(())
    }

    let config = a_blob_tree_config;
    // One fixture, copied: a tree's files carry random bytes, so the run
    // without a fault and the faulted one must start from the same ones.
    let (fixture, root, _) = a_blob_tree_with_a_damaged_tail()?;
    let probe_fs = std::sync::Arc::new(MemFs::new());
    copy_folder(&fixture, &probe_fs, &root)?;
    let memfs = std::sync::Arc::new(MemFs::new());
    copy_folder(&fixture, &memfs, &root)?;

    // A repair without a fault: its report, the snapshot it installs, and
    // which directory sync under the tree folder installs it (the first
    // after the snapshot's own data sync).
    let probe = FaultFs::new(MemFs::clone(&probe_fs));
    let injector = probe.injector();
    let expected = config(probe, &root).repair()?;
    let syncs = injector.take_syncs();
    let snapshot_synced = syncs
        .iter()
        .position(|(path, kind)| {
            *kind != SyncKind::Directory
                && path.parent() == Some(&*root)
                && path
                    .file_name()
                    .and_then(|name| name.to_str()?.strip_suffix(".tmp"))
                    .and_then(crate::version::recovery::snapshot_id_of)
                    .is_some()
        })
        .ok_or(crate::Error::Unrecoverable)?;
    let skip = syncs
        .iter()
        .take(snapshot_synced)
        .filter(|(path, kind)| *kind == SyncKind::Directory && path.starts_with(&root))
        .count();
    // The snapshot the repair installs is the rebuilt one, owing the report.
    let rebuilt = crate::version::recovery::installed_snapshot(&root, &*probe_fs)?
        .ok_or(crate::Error::Unrecoverable)?;
    let snapshot = root.join(format!("v{rebuilt}"));
    assert_ne!(
        expected.wal_replay_scope(),
        crate::WalReplayScope::TailOnly,
        "self-check: the repair owes a replay"
    );

    let fault = FaultFs::new(MemFs::clone(&memfs));
    // The install's directory sync fails, and so does the withdrawal's.
    fault.injector().arm(
        FaultRule::new(FaultOp::SyncDirectory, Fault::Error(ErrorKind::Other))
            .on_path(root.to_string_lossy())
            .skip(skip as u64)
            .times(2),
    );
    let result = config(fault, &root).repair();
    assert!(
        matches!(result, Err(crate::Error::InstallOutcomeUnknown(_))),
        "the install can be neither made durable nor withdrawn: {:?}",
        result.map(|r| r.recovered),
    );
    assert!(
        !memfs.exists(&snapshot)?,
        "self-check: the withdrawal took the name back"
    );

    // The power loss keeps the rename and loses the withdrawal. The snapshot
    // the faulted run renamed is gone with the withdrawal, and the files it
    // names carry random bytes no other run reproduces; the rebuilt snapshot
    // the run without a fault installed over the same fixture, which owes the
    // same report, stands in for it.
    let survived = std::sync::Arc::new(MemFs::new());
    copy_folder(&probe_fs, &survived, &root)?;
    assert_eq!(
        crate::version::recovery::installed_snapshot(&root, &*survived)?,
        Some(rebuilt),
        "self-check: the rebuilt snapshot is back"
    );
    assert!(
        crate::version::recovery::owed_repair_report(&root, &*survived, None)?.is_some(),
        "self-check: it owes the report"
    );
    Ok((survived, root, expected))
}

/// A rebuilt snapshot whose install and withdrawal both fail to sync may come
/// back after a power loss. The next `open_or_repair` then opens it without a
/// repair, and must still hand out the report of the repair that built it:
/// without it the caller never learns the WAL replay that repair owes. Once
/// acknowledged, it is handed out no more.
#[test]
fn an_install_of_unknown_outcome_hands_its_report_to_the_next_open() -> crate::Result<()> {
    use crate::fs::{FaultFs, MemFs};
    use crate::{AbstractTree, RepairPolicy};

    let (memfs, root, expected) = an_unknown_install_that_survived()?;
    let (tree, report) = a_blob_tree_config(FaultFs::new(MemFs::clone(&memfs)), &root)
        .open_or_repair(RepairPolicy::default())?;
    let Some(report) = report else {
        panic!("the repair's report is lost");
    };
    assert_eq!(report.wal_replay_scope(), expected.wal_replay_scope());
    assert_eq!(report.lost_coverage, expected.lost_coverage);
    assert_eq!(report.unknowable_losses, expected.unknowable_losses);
    assert_eq!(report.unreadable_files, expected.unreadable_files);
    assert!(tree.acknowledge_repair_report(report.id)?);
    drop(tree);

    let (_, again) = a_blob_tree_config(FaultFs::new(MemFs::clone(&memfs)), &root)
        .open_or_repair(RepairPolicy::default())?;
    assert!(again.is_none(), "an acknowledged report is not handed out");
    Ok(())
}

/// A repair over the surviving snapshot of a repair whose report never
/// reached the caller owes that repair's replay as well: its report carries
/// the earlier losses and names it, and no later open hands the earlier report
/// out again: what it owes now is the later one.
#[test]
fn a_repair_over_an_unreported_repair_carries_its_losses() -> crate::Result<()> {
    use crate::RepairPolicy;
    use crate::fs::{FaultFs, MemFs};

    let (memfs, root, expected) = an_unknown_install_that_survived()?;
    let report = a_blob_tree_config(FaultFs::new(MemFs::clone(&memfs)), &root).repair()?;
    for entry in &expected.lost_coverage {
        assert!(
            report.lost_coverage.contains(entry),
            "the earlier loss {entry:?} is carried"
        );
    }
    assert_eq!(report.wal_replay_scope(), expected.wal_replay_scope());

    let (_, again) = a_blob_tree_config(FaultFs::new(MemFs::clone(&memfs)), &root)
        .open_or_repair(RepairPolicy::default())?;
    assert_eq!(
        again.map(|again| again.id),
        Some(report.id),
        "the earlier report went out with the later one"
    );
    Ok(())
}

/// A tree opened over the surviving snapshot of a repair whose report never
/// reached the caller may rotate its manifest before `open_or_repair` runs:
/// the report moves with the generation and is still handed out.
#[test]
fn an_unreported_repair_report_survives_a_manifest_rotation() -> crate::Result<()> {
    use crate::fs::{FaultFs, MemFs};
    use crate::{AbstractTree, RepairPolicy};

    let (memfs, root, expected) = an_unknown_install_that_survived()?;
    let before = crate::version::recovery::installed_snapshot(&root, &*memfs)?;
    {
        let tree = a_blob_tree_config(FaultFs::new(MemFs::clone(&memfs)), &root)
            .manifest_log_rotate_bytes(0)
            .open()?;
        tree.insert("rotate", "after the open", 100);
        tree.flush_active_memtable(0)?;
    }
    assert_ne!(
        crate::version::recovery::installed_snapshot(&root, &*memfs)?,
        before,
        "self-check: the flush rotated the manifest"
    );

    let (_, report) = a_blob_tree_config(FaultFs::new(MemFs::clone(&memfs)), &root)
        .open_or_repair(RepairPolicy::default())?;
    let Some(report) = report else {
        panic!("the repair's report is lost with the rotation");
    };
    assert_eq!(report.lost_coverage, expected.lost_coverage);
    Ok(())
}

/// A KV-separated tree at `/db` on a fresh `MemFs` whose one blob file has a
/// damaged last frame, with every manifest file removed: a repair salvages
/// the blob into a fresh-id replacement and rebuilds the snapshot. Returns
/// the filesystem, the tree's folder and the blob file's path.
#[expect(clippy::expect_used, reason = "test code")]
fn a_blob_tree_with_a_damaged_tail() -> crate::Result<(
    std::sync::Arc<crate::fs::MemFs>,
    std::path::PathBuf,
    std::path::PathBuf,
)> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);

    let memfs = Arc::new(MemFs::new());
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    // Corrupt the LAST frame so the blob is salvaged into a fresh-id
    // replacement during the repair.
    let last = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?
        .last()
        .expect("a last frame")
        .frame_end;
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, last - 8, 1)?;
        file.seek(SeekFrom::Start(last - 8))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;
    Ok((memfs, root, blob_path))
}

#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_never_half_publishes_a_salvaged_blob_under_transient_faults() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let read_all = |fs: &Arc<dyn Fs>, path: &std::path::Path| -> crate::Result<Vec<u8>> {
        let file = fs.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
        let len = crate::fs::FsFile::metadata(&*file)?.len;
        Ok(crate::file::read_exact(&*file, 0, usize::try_from(len).unwrap_or(0))?.to_vec())
    };

    // Builds a fresh tree whose single blob file has a corrupt LAST record and
    // whose manifest is gone. Returns the fs, the blob path, and its bytes.
    let fixture = || -> crate::Result<(Arc<MemFs>, std::path::PathBuf, Vec<u8>)> {
        let memfs = Arc::new(MemFs::new());
        {
            let tree = match Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(memfs.clone())
            .with_kv_separation(Some(frame_per_value()))
            .open()?
            {
                crate::AnyTree::Blob(t) => t,
                crate::AnyTree::Standard(_) => panic!("expected blob tree"),
            };
            for i in 0..8u32 {
                tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
            }
            tree.flush_active_memtable(0)?;
        }
        let fs_dyn: Arc<dyn Fs> = memfs.clone();
        let blob_path = memfs
            .read_dir(&blobs)?
            .into_iter()
            .find(|e| !e.is_dir)
            .expect("one blob file")
            .path;
        let last = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
            .collect::<crate::Result<Vec<_>>>()?
            .last()
            .expect("a last frame")
            .frame_end;
        {
            let mut file = memfs.open(
                &blob_path,
                &crate::fs::FsOpenOptions::new().read(true).write(true),
            )?;
            let byte = crate::file::read_exact(&*file, last - 8, 1)?;
            file.seek(SeekFrom::Start(last - 8))?;
            file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
        }
        remove_manifest(&*memfs, &root)?;
        let corrupted = read_all(&fs_dyn, &blob_path)?;
        Ok((memfs, blob_path, corrupted))
    };

    // Sweep the fault across the whole blob-salvage read sequence, so no single
    // step (frame scan, digest, metadata re-read) escapes the invariant.
    for skip in [0u64, 4, 8, 16, 24, 32, 48, 64, 96, 128] {
        let (memfs, blob_path, corrupted) = fixture()?;
        let fs_dyn: Arc<dyn Fs> = memfs.clone();
        let fault = FaultFs::new((*memfs).clone());
        fault.injector().arm(
            FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Interrupted))
                .on_path("blobs")
                .skip(skip),
        );

        let result = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fault)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .repair();

        // No salvage temp is ever left behind, whatever the outcome.
        assert!(
            !memfs.exists(&blobs.join("0.salvage-tmp"))?,
            "skip={skip}: a salvage temp must never survive the repair",
        );
        if result.is_err() {
            // Aborted: the canonical path still holds the ORIGINAL bytes, so a
            // retry re-salvages and re-derives the remap.
            assert_eq!(
                read_all(&fs_dyn, &blob_path)?,
                corrupted,
                "skip={skip}: an aborted repair must leave the original blob at \
                 the canonical path, never an unverified replacement",
            );
        } else {
            // Completed: the replacement is published AND the referencing table
            // was rewritten onto its offsets, so every surviving record reads.
            let tree = match Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(memfs)
            .with_kv_separation(Some(
                KvSeparationOptions::default().separation_threshold(16),
            ))
            .open()?
            {
                crate::AnyTree::Blob(t) => t,
                crate::AnyTree::Standard(_) => panic!("expected blob tree"),
            };
            for i in 0..7u32 {
                assert!(
                    tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                        .is_some(),
                    "skip={skip}: record k{i:04} must survive a completed repair",
                );
            }
        }
    }
    Ok(())
}

/// A TRANSIENT failure during the blob-handle rewrite must leave the tree
/// exactly as it found it, so the retry rebuilds from the same inputs: every
/// source SST stays in `tables/` (the only directory a repair scans), and the
/// retry recovers its keys. A source moved out of the way before the copy is
/// published would instead be a table whose keys silently vanish.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_leaves_every_table_in_place_when_the_rewrite_fails_transiently() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Punch the blob's first frame: its remaining frames stay VALID (so the blob
    // itself is never salvaged), while the pre-relocation SST's stale handle
    // forces the handle-rewrite path — the only rewrite in this fixture.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let frontier = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .next()
        .expect("a first frame")?
        .frame_end;
    let data_start = {
        let mut file = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    remove_manifest(&*memfs, &root)?;

    // Fault the rewrite's reads of the source SST with a RETRYABLE kind.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Interrupted)).on_path("tables"),
    );

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair();
    assert!(
        result.is_err(),
        "a transient rewrite failure must propagate for a retry: {result:?}",
    );
    assert!(
        memfs.exists(&root.join("tables").join("0"))?,
        "the source SST must still be in tables/ when the retryable error \
         propagates, or the retry rebuilds a manifest without its keys",
    );

    // The retry, on a healthy filesystem, recovers from that source.
    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ));
    config.repair()?;
    let tree = match config.open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    for i in 1..8u32 {
        let key = format!("k{i:04}");
        assert!(
            tree.get(key.as_bytes(), crate::SeqNo::MAX)?.is_some(),
            "{key} is recovered by the retry",
        );
    }
    Ok(())
}

/// A blob file with a checksum-corrupt value frame must not be blessed as-is:
/// restamping a digest over the damaged bytes would launder the corruption
/// past every later integrity check while reads of the affected value still
/// fail. Repair instead SALVAGES the blob (a compacted copy under a fresh id
/// holding every intact record) and REWRITES the referencing
/// SSTs through the salvage offset map — surviving records keep working, the
/// lost record's entry is dropped (its key reads as absent, never an error).
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_salvages_a_frame_corrupt_blob_and_remaps_handles() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64];

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Corrupt the LAST record's payload (the salvage walk keeps every other
    // frame, so only this record is lost).
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 8, "eight separated values");
    let last = entries.last().expect("last frame");
    let flip_at = last.frame_end - 8; // inside the last frame's payload
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the referencing table survives, rewritten through the remap: {report:?}",
    );
    // The salvaged replacement IS in the rebuilt manifest, so it must be
    // reported as a salvage outcome — never in `unreadable_files`, whose
    // contract is "left out of the manifest".
    assert_eq!(
        report.unreadable, 0,
        "an installed salvaged blob is not an unreadable file: {report:?}",
    );
    assert_eq!(
        report.blob_files_salvaged.len(),
        1,
        "the salvage outcome is reported in its own field: {report:?}",
    );
    assert!(
        report
            .blob_files_salvaged
            .first()
            .is_some_and(|(_, note)| note.contains("records salvaged")),
        "the note describes what was recovered: {report:?}",
    );

    // Reopen: every intact record reads its value; the lost record's key is
    // ABSENT (its entry was dropped), never a read error.
    let tree = match Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .open()?
    {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    for i in 0..7u32 {
        assert_eq!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .as_deref(),
            Some(value(i).as_slice()),
            "intact record k{i:04} must survive the blob salvage + handle remap",
        );
    }
    assert_eq!(
        tree.get(b"k0007", crate::MAX_SEQNO)?,
        None,
        "the corrupt record's key reads as absent, never as an error",
    );
    Ok(())
}

/// A blob file whose frame index rotted while its metadata and every value
/// frame are intact is salvaged along its frame chain, not set aside whole:
/// the index only says where frames start, and an unpunched file's frames
/// chain from the data start. Every value reads back after the repair.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_salvages_a_blob_whose_frame_index_rotted() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64];
    {
        let tree = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
        .open()?;
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Rot a byte inside the frame index section; the frames and the metadata
    // stay as written.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let index_at = {
        let mut file = memfs.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        let section = reader.toc().section(b"frames").expect("a frame index");
        section.pos() + section.len() / 2
    };
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, index_at, 1)?;
        file.seek(SeekFrom::Start(index_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    let report = config().repair()?;
    assert_eq!(
        report.recovered, 1,
        "the referencing table survives: {report:?}"
    );
    assert_eq!(
        report.blob_files_salvaged.len(),
        1,
        "the file is salvaged, not set aside: {report:?}"
    );

    let tree = config().open()?;
    for i in 0..8u32 {
        assert_eq!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .as_deref(),
            Some(value(i).as_slice()),
            "k{i:04} must survive a rotted frame index",
        );
    }
    Ok(())
}

/// A table pointing into two blob files, one salvaged, is rewritten onto the
/// salvaged copy for that file alone: its handles into the file left intact
/// carry over as they were, and every value reads back.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_rewrites_only_the_handles_into_a_salvaged_blob_file() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64];
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
    };
    {
        let tree = config().open()?;
        for half in [0..4u32, 4..8] {
            for i in half {
                tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i));
            }
            tree.flush_active_memtable(0)?;
        }
        // One table pointing into both files.
        tree.major_compact(64_000_000, 0)?;
        assert_eq!(tree.table_count(), 1);
        assert_eq!(tree.blob_file_count(), 2);
    }

    // Rot the frame index of the first blob file only.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let mut files: Vec<_> = memfs
        .read_dir(&blobs)?
        .into_iter()
        .filter(|e| !e.is_dir)
        .map(|e| e.path)
        .collect();
    files.sort();
    let blob_path = files.first().expect("two blob files").clone();
    let index_at = {
        let mut file = memfs.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        let section = reader.toc().section(b"frames").expect("a frame index");
        section.pos() + section.len() / 2
    };
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, index_at, 1)?;
        file.seek(SeekFrom::Start(index_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    let repair_config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    let report = repair_config().repair()?;
    assert_eq!(report.blob_files_salvaged.len(), 1, "{report:?}");

    let tree = repair_config().open()?;
    for i in 0..8u32 {
        assert_eq!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .as_deref(),
            Some(value(i).as_slice()),
            "k{i:04} reads back after the repair",
        );
    }
    Ok(())
}

/// A table that is itself a salvaged replacement and also references a
/// salvaged blob is rewritten a second time, from the replacement. That
/// rewrite must take over the replacement's pending swap: queued as a second
/// swap onto the replacement's own name, it would run after the first and
/// leave the un-remapped bytes under the name the manifest gives the rewrite,
/// with the rewrite parked under a temporary name until some later open.
#[test]
fn a_salvaged_table_referencing_a_salvaged_blob_publishes_its_remapped_rewrite() -> crate::Result<()>
{
    use crate::fs::{Fs, MemFs};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    damage_a_table_and_its_blob(&memfs, &root)?;

    let report = chained_config(&root, memfs.clone()).repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 1,
        "the damaged table is salvaged: {report:?}"
    );
    assert_eq!(
        report.blob_files_salvaged.len(),
        1,
        "the damaged blob is salvaged: {report:?}",
    );
    assert_eq!(report.recovered, 1, "one table is published: {report:?}");
    // The repair finishes its own swaps: the name the manifest gives the table
    // holds the rewrite, and no temporary is left for the next open to finish.
    let names: Vec<String> = memfs
        .read_dir(&root.join(crate::file::TABLES_FOLDER))?
        .into_iter()
        .map(|e| e.file_name)
        .collect();
    assert_eq!(names, ["0"], "only the published table is left");

    // Every surviving key reads its own value: the published table is the
    // remapped rewrite, not the replacement it was rewritten from.
    assert_chained_rewrite_reads(&chained_config(&root, memfs))
}

/// A crash between the manifest commit and the swap that follows it leaves
/// the copy the manifest names where the next open finishes swaps from: that
/// open reads the remapped rewrite. Whichever rename into the table's names
/// fails, a repair that committed reopens.
#[test]
fn a_chained_rewrite_survives_its_swap_lost_after_the_commit() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use std::sync::Arc;

    let mut lost_after_commit = 0;
    for skip in 0..3u64 {
        let memfs = Arc::new(MemFs::new());
        let root = std::path::absolute("/db")?;
        damage_a_table_and_its_blob(&memfs, &root)?;

        let fault = FaultFs::new((*memfs).clone());
        fault.injector().arm(
            FaultRule::new(FaultOp::Rename, Fault::Error(ErrorKind::Other))
                .on_path(root.join("tables").join("0").to_string_lossy())
                .skip(skip)
                .times(1),
        );
        let result = chained_config(&root, Arc::new(fault)).repair_with_salvage(true);
        if result.is_ok() || crate::version::recovery::installed_snapshot(&root, &*memfs)?.is_none()
        {
            continue;
        }
        lost_after_commit += 1;
        assert_chained_rewrite_reads(&chained_config(&root, memfs))?;
    }
    assert!(
        lost_after_commit > 0,
        "some rename lands on the swap after the commit"
    );
    Ok(())
}

/// The configuration of the chained-rewrite tree: 128-byte data blocks and
/// every value separated.
fn chained_config(root: &std::path::Path, fs: std::sync::Arc<dyn crate::fs::Fs>) -> crate::Config {
    crate::Config::new(
        root,
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs)
    .data_block_size_policy(crate::config::BlockSizePolicy::all(128))
    .with_kv_separation(Some(frame_per_value()))
}

/// The value of key `i` in the chained-rewrite tree.
#[expect(clippy::expect_used, reason = "test code")]
fn chained_value(i: u32) -> Vec<u8> {
    alloc::vec![b'a' + u8::try_from(i % 26).expect("small i"); 64]
}

/// Opens the chained-rewrite tree and reads it back: the earlier blocks as a
/// prefix of the keys with their own values, the damaged last block lost.
fn assert_chained_rewrite_reads(config: &crate::Config) -> crate::Result<()> {
    use crate::AbstractTree;

    let n = 40u32;
    let crate::AnyTree::Blob(tree) = config.clone().open()? else {
        panic!("expected blob tree");
    };
    let mut readable = 0u32;
    for i in 0..n {
        if let Some(v) = tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)? {
            assert_eq!(readable, i, "k{i:04} reads after a lost key");
            assert_eq!(
                &*v,
                chained_value(i).as_slice(),
                "k{i:04} reads its own value"
            );
            readable += 1;
        }
    }
    assert!(
        readable > n / 2 && readable < n,
        "the earlier blocks survive, the last does not: {readable} of {n} keys read",
    );
    Ok(())
}

/// Writes 40 separated values in one table, then damages the table's last
/// data block and the blob file's last frame and drops the manifest: phase
/// one salvages the table into a replacement, the blob stage salvages the
/// blob file, and the replacement is rewritten through the remap.
#[expect(clippy::expect_used, reason = "test code")]
fn damage_a_table_and_its_blob(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    root: &std::path::Path,
) -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::Fs;
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let n = 40u32;
    {
        let crate::AnyTree::Blob(tree) = chained_config(root, memfs.clone()).open()? else {
            panic!("expected blob tree");
        };
        for i in 0..n {
            tree.insert(
                format!("k{i:04}").as_bytes(),
                chained_value(i),
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0)?;
    }

    // Damage the LAST data block of the table, so phase one salvages it into a
    // replacement holding the earlier blocks. The empty files the folder keeps
    // for tables to come are no tables.
    let table_path = memfs
        .read_dir(&root.join(crate::file::TABLES_FOLDER))?
        .into_iter()
        .find(|e| !e.is_dir && memfs.metadata(&e.path).is_ok_and(|meta| meta.len > 0))
        .expect("one table")
        .path;
    let block_offsets = recover_table(table_path.clone(), &fs_dyn)?
        .data_block_handles()
        .filter_map(Result::ok)
        .map(|kh| *kh.as_ref().offset())
        .collect::<Vec<_>>();
    assert!(
        block_offsets.len() > 2,
        "the table spans several data blocks"
    );
    let flip_table_at = block_offsets.last().expect("a last block") + 16;

    // Damage the LAST blob frame, so the blob stage salvages the blob file and
    // every surviving reference has to be remapped.
    let blob_path = memfs
        .read_dir(&root.join(crate::file::BLOBS_FOLDER))?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let frames: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    let flip_blob_at = frames.last().expect("last frame").frame_end - 8;

    for (path, at) in [(&table_path, flip_table_at), (&blob_path, flip_blob_at)] {
        let mut file = memfs.open(
            path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, at, 1)?;
        file.seek(SeekFrom::Start(at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&**memfs, root)?;
    Ok(())
}

/// A repair that fails part-way must leave the tree byte-for-byte as it was
/// found, so the retry re-derives everything from the untouched originals.
/// This is what makes recovery safe without a journal: the salvaged
/// replacement is written under a FRESH blob id and the damaged original is
/// left alone, so nothing a crashed attempt did has to be understood — or
/// undone — by the next one. The fault here lands in the table-rewrite
/// stage, after the blob stage has already produced a replacement.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_failed_repair_leaves_the_originals_intact_and_the_retry_succeeds() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64];

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = blobs.join("0");
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 8, "eight separated values");

    // A tight-space punch consumed the first two frames; then the LAST
    // frame's payload rots. Validation fails, so the salvage re-emits the
    // surviving middle frames from the replacement's data start — every
    // surviving offset SHIFTS down, making the remap non-identity.
    let frontier = entries.get(1).expect("second frame").frame_end;
    let data_start = {
        let mut file = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    let last = entries.last().expect("last frame");
    let flip_at = last.frame_end - 8; // inside the last frame's payload
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };

    // First attempt: the blob stage produces a replacement, then the table
    // stage hits a transient fault reading its source and propagates it.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Interrupted)).on_path("tables"),
    );
    let result = config(Arc::new(fault)).repair();
    assert!(
        result.is_err(),
        "the transient table-stage failure must propagate: {result:?}",
    );
    // The damaged original is still there, untouched: nothing was published
    // over it, so the retry has the same inputs the first attempt had.
    assert!(
        memfs.exists(&blob_path)?,
        "a failed repair must leave the damaged original in place — the \
         tables it has not rewritten yet still reference it",
    );

    // Retry with the fault gone: it re-derives the whole picture from those
    // untouched originals; no state from the crashed attempt is consulted.
    let report = config(memfs.clone()).repair()?;
    assert_eq!(
        report.recovered, 1,
        "the referencing table survives the retry, rewritten: {report:?}",
    );

    let tree = match config(memfs).open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    for i in 2..7u32 {
        assert_eq!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .as_deref(),
            Some(value(i).as_slice()),
            "surviving record k{i:04} must read through the retry-finished remap",
        );
    }
    for lost in [0u32, 1, 7] {
        assert_eq!(
            tree.get(format!("k{lost:04}").as_bytes(), crate::MAX_SEQNO)?,
            None,
            "punched/corrupt record k{lost:04} reads as absent, never an error",
        );
    }
    Ok(())
}

/// Punches a blob file's first two frames and rots the last frame's payload,
/// so validation fails and the salvage re-emits the surviving middle frames
/// from the replacement's start — a non-identity remap.
#[expect(clippy::expect_used, reason = "test code")]
fn punch_and_corrupt_blob(
    memfs: &crate::fs::MemFs,
    blob_path: &std::path::Path,
) -> crate::Result<()> {
    use crate::fs::Fs;
    use std::io::{Seek, SeekFrom, Write};
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(blob_path, memfs, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 8, "eight separated values");
    let frontier = entries.get(1).expect("second frame").frame_end;
    let data_start = {
        let mut file = memfs.open(blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(blob_path, data_start, frontier - data_start)?;
    let last = entries.last().expect("last frame");
    let flip_at = last.frame_end - 8; // inside the last frame's payload
    let mut file = memfs.open(
        blob_path,
        &crate::fs::FsOpenOptions::new().read(true).write(true),
    )?;
    let byte = crate::file::read_exact(&*file, flip_at, 1)?;
    file.seek(SeekFrom::Start(flip_at))?;
    file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    Ok(())
}

/// The inputs may CHANGE between a failed repair and its retry — here a
/// second blob file is damaged in between — and the retry must still produce
/// a correct tree. It does because it carries nothing forward: each run
/// re-derives its whole picture from the artifacts it finds, so a larger set
/// of damage is simply a different derivation, not a reconciliation problem.
/// (An earlier design recorded what the previous run had done and had to
/// recognise it again afterwards, which is exactly what a changing input set
/// breaks.)
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_retry_handles_damage_that_appeared_after_the_failed_attempt() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let value = |prefix: u8, i: u32| alloc::vec![prefix + u8::try_from(i).expect("small i"); 64];

    // Two flushes → two SSTs, each referencing its OWN blob file (0 and 1).
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("a{i:04}").as_bytes(), value(b'a', i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
        for i in 0..8u32 {
            tree.insert(
                format!("b{i:04}").as_bytes(),
                value(b'b', i),
                u64::from(8 + i),
            );
        }
        tree.flush_active_memtable(0)?;
    }

    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;
    remove_manifest(&*memfs, &root)?;

    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };

    // First attempt: blob 0 is salvaged, then the table stage fails.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Interrupted)).on_path("tables"),
    );
    let result = config(Arc::new(fault)).repair();
    assert!(
        result.is_err(),
        "the table-stage failure must propagate: {result:?}",
    );

    // Blob 1 is damaged BETWEEN the attempts, so the retry faces MORE damage
    // than the failed attempt did.
    punch_and_corrupt_blob(&memfs, &blobs.join("1"))?;

    // The retry salvages both blobs and rewrites both tables, deriving all of
    // it from the originals, which the failed attempt left untouched.
    let report = config(memfs.clone()).repair()?;
    assert_eq!(
        report.recovered, 2,
        "both referencing tables survive the retry: {report:?}",
    );

    let tree = match config(memfs).open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    for (prefix, tag) in [(b'a', "a"), (b'b', "b")] {
        for i in 2..7u32 {
            assert_eq!(
                tree.get(format!("{tag}{i:04}").as_bytes(), crate::MAX_SEQNO)?
                    .as_deref(),
                Some(value(prefix, i).as_slice()),
                "surviving record {tag}{i:04} must read after the retry \
                 (a stamped table passed through an applied remap again would \
                 drop its live records)",
            );
        }
        for lost in [0u32, 1, 7] {
            assert_eq!(
                tree.get(format!("{tag}{lost:04}").as_bytes(), crate::MAX_SEQNO)?,
                None,
                "punched/corrupt record {tag}{lost:04} reads as absent, never an error",
            );
        }
    }
    Ok(())
}

/// Zeros are not a reclaim. Corruption that zeroes the leading blob records
/// leaves exactly the shape a completed punch does — a zeroed prefix with a
/// valid frame at its end — so a structure-only classifier promotes it to a
/// frontier, drops every handle below the fabricated bound, and reports the
/// repair a success. A punch DEALLOCATES, so the run must be a proven hole.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_zeroed_blob_prefix_without_a_hole_is_not_a_frontier() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;

    // Overwrite the first two records with zeros WITHOUT punching: the file
    // stays fully allocated, so the zeros are damage, not geometry.
    let frontier =
        crate::vlog::BlobFileScanner::new(&blob_path, &*(memfs.clone() as Arc<dyn Fs>), 0)?
            .nth(1)
            .expect("a second frame")?
            .frame_end;
    let data_start = {
        let mut file = memfs.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        file.seek(SeekFrom::Start(data_start))?;
        file.write_all(&vec![
            0u8;
            usize::try_from(frontier - data_start).unwrap_or(0)
        ])?;
        file.sync_all()?;
    }

    let fs: Arc<dyn Fs> = memfs;
    let derived = super::derive_blob_frontier(&fs, &blob_path)?;
    assert!(
        matches!(derived, super::BlobFrontier::Whole),
        "allocated zeros are corruption the validation scan must surface, not a \
         frontier that silently drops the handles below it, got {derived:?}",
    );
    Ok(())
}

/// A blob file whose frame index is missing but whose data starts with a frame
/// is whole: the index is needed only to place a frontier, and salvage walks
/// the frame chain of a file without one, so the file is kept, not refused.
#[test]
fn a_whole_blob_file_without_its_frame_index_is_whole() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = crate::vlog::blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?;
    writer.write(b"key", 0, b"value")?;
    writer.finish()?;
    crate::test_forge::forge_section_omitted(&path, b"frames")?;

    let fs: std::sync::Arc<dyn crate::fs::Fs> = std::sync::Arc::new(crate::fs::StdFs);
    let derived = super::derive_blob_frontier(&fs, &path)?;
    assert!(matches!(derived, super::BlobFrontier::Whole), "{derived:?}");
    Ok(())
}

/// A blob file of two frames of its own each, its data starting with zeros so
/// the frontier probe goes past its whole-file check; returns its path, the
/// data section's start and end, and its frames' starts.
fn zero_led_blob_file(dir: &std::path::Path) -> crate::Result<(std::path::PathBuf, u64, u64)> {
    use std::io::{Seek, SeekFrom, Write};

    let path = dir.join("7");
    let mut writer = crate::vlog::blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?;
    writer.write(b"a", 0, &vec![1; 64 * 1_024])?;
    writer.write(b"b", 0, &vec![2; 64 * 1_024])?;
    writer.finish()?;
    let reader = crate::sfa::Reader::new(&path)?;
    let data = reader.toc().section(b"data").map(|s| (s.pos(), s.len()));
    let (data_start, data_len) = data.unwrap_or_default();
    {
        let mut file = std::fs::OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(data_start))?;
        file.write_all(&[0; 4])?;
    }
    Ok((path, data_start, data_start + data_len))
}

/// A frame index that checks but does not span the data section is damage
/// the frontier probe reports, not frames it places a frontier among.
#[test]
fn a_frame_index_off_the_data_is_refused_by_the_frontier_probe() -> crate::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir()?;
    let (path, data_start, data_end) = zero_led_blob_file(dir.path())?;
    let (index_pos, starts) = {
        let reader = crate::sfa::Reader::new(&path)?;
        let index = reader.toc().section(b"frames").map(|s| (s.pos(), s.len()));
        let (pos, len) = index.unwrap_or_default();
        let bytes = std::fs::read(&path)?;
        let at = usize::try_from(pos).unwrap_or_default();
        let len = usize::try_from(len).unwrap_or_default();
        let starts = crate::vlog::blob_file::writer::decode_frame_index(
            bytes.get(at..at + len).unwrap_or_default(),
        )?;
        (pos, starts)
    };
    // The same frames, the first named a byte past the data start.
    let mut shifted: Vec<u64> = starts.iter().copied().take(starts.len() - 1).collect();
    if let Some(first) = shifted.first_mut() {
        *first = data_start + 1;
    }
    let index = crate::vlog::blob_file::writer::encode_frame_index(&shifted, data_end);
    {
        let mut file = std::fs::OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(index_pos))?;
        file.write_all(&index)?;
    }

    let fs: std::sync::Arc<dyn crate::fs::Fs> = std::sync::Arc::new(crate::fs::StdFs);
    assert!(matches!(
        super::derive_blob_frontier(&fs, &path),
        Err(crate::Error::InvalidHeader("BlobFile"))
    ));
    Ok(())
}

/// A punched run whose next frame does not check is not punch geometry: the
/// probe keeps the last anchored frontier, none here, and reports the file
/// whole for validation to surface the damage.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_punched_run_before_a_damaged_frame_leaves_the_file_whole() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*memfs, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    let frontier = entries.get(1).expect("second frame").frame_end;
    let data_start = entries.first().expect("first frame").offset;
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    // The frame at the run's end, damaged inside its payload.
    let flip_at = entries.get(2).expect("third frame").frame_end - 8;
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }

    let fs: Arc<dyn Fs> = memfs;
    let derived = super::derive_blob_frontier(&fs, &blob_path)?;
    assert!(matches!(derived, super::BlobFrontier::Whole), "{derived:?}");
    Ok(())
}

/// A frame index the table of contents says runs past the file is damage the
/// frontier probe reports, before anything is sized from the length it names.
#[test]
fn a_frame_index_past_the_file_is_refused_by_the_frontier_probe() -> crate::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = crate::vlog::blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?;
    writer.write(b"key", 0, b"value")?;
    writer.finish()?;
    // Zeros at the data start, so the probe goes past its whole-file check.
    let data_start = crate::sfa::Reader::new(&path)?
        .toc()
        .section(b"data")
        .map_or_default(crate::sfa::TocEntry::pos);
    {
        let mut file = std::fs::OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(data_start))?;
        file.write_all(&[0; 4])?;
    }
    crate::test_forge::forge_section_len(&path, b"frames", u64::MAX / 2)?;

    let fs: std::sync::Arc<dyn crate::fs::Fs> = std::sync::Arc::new(crate::fs::StdFs);
    assert!(matches!(
        super::derive_blob_frontier(&fs, &path),
        Err(crate::Error::InvalidHeader("BlobFile"))
    ));
    Ok(())
}

/// The same rule at the extreme: a data section zeroed end to end by corruption
/// must not read as a completed relocation, which REMOVES the file (and every
/// table referencing it) while its records were merely damaged.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_wholly_zeroed_blob_section_without_holes_is_not_fully_consumed() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;

    let (data_start, data_len) = {
        let mut file = memfs.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        let data = reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section");
        (data.pos(), data.len())
    };
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        file.seek(SeekFrom::Start(data_start))?;
        file.write_all(&vec![0u8; usize::try_from(data_len).unwrap_or(0)])?;
        file.sync_all()?;
    }

    let fs: Arc<dyn Fs> = memfs;
    let derived = super::derive_blob_frontier(&fs, &blob_path)?;
    assert!(
        matches!(derived, super::BlobFrontier::Whole),
        "a fully allocated zeroed section is destroyed data, not a relocation \
         whose file removal lagged a crash, got {derived:?}",
    );
    Ok(())
}

/// A hole past the reclaimed prefix is a damaged value punched out of the part
/// still live: the frontier stays where the prefix ends, and a repair keeps the
/// value between the holes, one in chunks here. Placed past the later hole, the
/// frontier would drop that value with the consumed ones.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_hole_past_the_reclaimed_prefix_leaves_the_frontier_before_it() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    {
        let tree = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .blob_compression(crate::CompressionType::None)
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(16)
                .block_size(0)
                // The smallest chunk size a tree takes.
                .chunk_size(core::num::NonZeroU32::new(4 * 1024).expect("non-zero")),
        ))
        .open()?;
        // Three chunks each.
        for i in 0..6u32 {
            tree.insert(
                format!("k{i:04}").as_bytes(),
                alloc::vec![b'a' + u8::try_from(i).expect("small i"); 12 * 1024],
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0)?;
    }
    let blob_path = root.join(crate::file::BLOBS_FOLDER).join("0");
    let fs: Arc<dyn Fs> = memfs.clone();
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 6, "six separated values");
    let third = entries.get(2).expect("a third value");
    assert!(
        third.frames.as_ref().is_some_and(|frames| frames.len() > 1),
        "the value between the holes lies in a head and its chunks"
    );
    let data_start = entries.first().expect("a value").offset;
    let second = entries.get(1).expect("a second value");
    let fourth = entries.get(3).expect("a fourth value");
    // Values 0 and 1 reclaimed, value 2 live, value 3 damaged and punched out.
    memfs.punch_hole(&blob_path, data_start, second.frame_end - data_start)?;
    memfs.punch_hole(&blob_path, fourth.offset, fourth.frame_end - fourth.offset)?;

    let derived = super::derive_blob_frontier(&fs, &blob_path)?;
    assert!(
        matches!(derived, super::BlobFrontier::Punched(at) if at == second.frame_end),
        "the frontier ends with the first hole: {derived:?}, want {}",
        second.frame_end,
    );

    remove_manifest(&*memfs, &root)?;
    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(KvSeparationOptions::default()));
    config.repair()?;
    let tree = config.open()?;
    for i in 0..6u32 {
        let read = tree.get(format!("k{i:04}"), crate::SeqNo::MAX)?;
        let expected = [2, 4, 5]
            .contains(&i)
            .then(|| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 12 * 1024]);
        assert_eq!(read.as_deref(), expected.as_deref(), "key {i}");
    }
    Ok(())
}

/// A chunk is its value's bytes with no header, so a value can hold a whole
/// frame that checks. A reclaimed hole followed by a head lost to zeros ends
/// the zeroed run at that head's first chunk: the chunk is no anchor for a
/// frontier, whatever its bytes check as, since the index marks it a chunk.
/// Anchored there, a repair would start at the writer's payload and take the
/// frame inside it for a record.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_frame_inside_a_chunk_is_no_anchor_for_the_frontier() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    const CHUNK: usize = 4 * 1024;
    let options = || {
        KvSeparationOptions::default()
            .separation_threshold(16)
            .block_size(0)
            // The smallest chunk size a tree takes.
            .chunk_size(core::num::NonZeroU32::new(4 * 1024).expect("non-zero"))
    };
    // The values of a tree on `memfs`, as its one blob file holds them.
    let written = |memfs: &Arc<MemFs>, values: &[(&[u8], Vec<u8>)]| {
        let root = std::path::absolute("/db")?;
        let tree = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .blob_compression(crate::CompressionType::None)
        .with_kv_separation(Some(options()))
        .open()?;
        for (seqno, (key, value)) in (0_u64..).zip(values) {
            tree.insert(*key, value.clone(), seqno);
        }
        tree.flush_active_memtable(0)?;
        let blob_path = root.join(crate::file::BLOBS_FOLDER).join("0");
        let fs: Arc<dyn Fs> = memfs.clone();
        let entries = crate::vlog::BlobFileScanner::new(&blob_path, &*fs, 0)?
            .collect::<crate::Result<Vec<_>>>()?;
        crate::Result::Ok((blob_path, entries))
    };

    // A frame of one value that takes exactly a chunk.
    let forged = (CHUNK - 200..CHUNK)
        .find_map(|len| {
            let (_, entries) = written(
                &Arc::new(MemFs::new()),
                &[(b"forged", alloc::vec![b'f'; len])],
            )
            .ok()?;
            let frame = entries.first()?.frames.as_ref()?.first()?.to_vec();
            (frame.len() == CHUNK).then_some(frame)
        })
        .expect("a single frame of a chunk's size");

    let mut second = forged;
    second.extend_from_slice(&[b'b'; 2 * CHUNK]);
    let memfs = Arc::new(MemFs::new());
    let (blob_path, entries) = written(
        &memfs,
        &[
            (b"k0", alloc::vec![b'a'; 3 * CHUNK]),
            (b"k1", second),
            (b"k2", alloc::vec![b'c'; 3 * CHUNK]),
        ],
    )?;
    let first = entries.first().expect("a first value");
    let second = entries.get(1).expect("a second value");
    let head_len = second
        .frames
        .as_ref()
        .and_then(|frames| frames.first())
        .expect("the second value's head")
        .len();

    // The first value reclaimed, the second's head zeroed in place.
    memfs.punch_hole(&blob_path, first.offset, first.frame_end - first.offset)?;
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        file.seek(SeekFrom::Start(second.offset))?;
        file.write_all(&alloc::vec![0_u8; head_len])?;
        file.sync_all()?;
    }

    let fs: Arc<dyn Fs> = memfs;
    let derived = super::derive_blob_frontier(&fs, &blob_path)?;
    assert!(
        matches!(derived, super::BlobFrontier::Whole),
        "no frame checks at the end of the zeroed run, only a chunk: {derived:?}",
    );
    Ok(())
}

/// Separation of every value from 16 bytes, each into a frame of its own: a
/// fixture whose damage to one value's frame is damage to that value alone,
/// what the frame-level repair tests probe.
fn frame_per_value() -> crate::KvSeparationOptions {
    crate::KvSeparationOptions::default()
        .separation_threshold(16)
        .block_size(0)
}

/// Builds a one-blob tree with its manifest removed, ready for a repair.
#[expect(clippy::expect_used, reason = "test code")]
fn blob_tree_without_manifest(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    root: &std::path::Path,
) -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    {
        let tree = match Config::new(
            root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        // Eight separated values, matching what `punch_and_corrupt_blob`
        // expects to find when a test damages this blob file.
        for i in 0..8u32 {
            tree.insert(
                format!("k{i:04}").as_bytes(),
                alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64],
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&**memfs, root)?;
    Ok(())
}

/// A salvage replacement a crashed attempt left behind must not be admitted
/// as an ordinary blob file. It is fully written and checksum-valid, so the
/// scan cannot tell it from a real one — but no surviving table references it,
/// and a blob nothing references holds no reachable value. Admitting it would
/// strand a whole copy per failed attempt: repair cannot rebuild fragmentation
/// stats from a directory scan, and GC retires a file only once its recorded
/// stale bytes reach totals it would never get.
#[cfg(feature = "lz4")]
#[test]
fn repair_leaves_an_unreferenced_blob_out_of_the_manifest() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };

    // A POWER LOSS between a replacement's fresh-id publish and the manifest
    // commit leaves a fully written, checksum-valid blob under a fresh id
    // that nothing points at (an ERROR exit unwinds it through the publish
    // guard, so only a crash produces this state). Fabricate the crash state
    // directly: a healthy blob at id 1 plus the attempt's UNPUBLISHED
    // rewritten table still at its `{id}.repair-tmp` name.
    {
        let fs_dyn: Arc<dyn Fs> = memfs.clone();
        let mut w = crate::vlog::blob_file::writer::Writer::new(blobs.join("1"), 1, 0, &*fs_dyn)?;
        w.write(b"k0000", 1, &[b'x'; 200])?;
        w.finish()?;

        let table = root.join("tables").join("0");
        let bytes = {
            let file = memfs.open(&table, &crate::fs::FsOpenOptions::new().read(true))?;
            let len = crate::fs::FsFile::metadata(&*file)?.len;
            #[expect(clippy::expect_used, reason = "test code")]
            let len = usize::try_from(len).expect("small file");
            crate::file::read_exact(&*file, 0, len)?.to_vec()
        };
        let mut tmp = memfs.open(
            &super::repair_tmp_path(&table),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        tmp.write_all(&bytes)?;
    }
    assert!(
        memfs.exists(&blobs.join("1"))?,
        "the abandoned replacement is what this test is about",
    );
    // The attempt's own rewritten table never reached its name — it is still the
    // unpublished `{id}.repair-tmp`, which the retry drops — so the abandoned
    // blob is referenced by NOTHING, which is the state under test.
    assert!(
        memfs.exists(&super::repair_tmp_path(&root.join("tables").join("0")))?,
        "the unpublished replacement is what leaves the blob unreferenced",
    );

    // The retry salvages the untouched original again, into yet another id.
    config(memfs.clone()).repair()?;

    let tree = config(memfs.clone()).open()?;
    assert_eq!(
        tree.blob_file_count(),
        1,
        "only the blob the surviving table references belongs in the manifest; \
         admitting the abandoned copy would pin it forever, since repair cannot \
         rebuild the fragmentation stats GC needs to retire it",
    );
    assert!(
        !memfs.exists(&blobs.join("1"))?,
        "the unreferenced copy is removed by the repair that omits it",
    );
    Ok(())
}

/// A superseded original that cannot be removed fails the repair. Left in
/// `blobs/` it is outside the committed manifest, so the next open classifies
/// it as an orphan and must remove it — hitting the same refusal and failing
/// to open. Reporting success for a tree that will not open is the one
/// outcome recovery must never produce, so the failure propagates and a retry
/// finishes the job once the filesystem is fixed.
#[cfg(feature = "lz4")]
#[test]
fn repair_fails_when_a_superseded_blob_original_cannot_be_removed() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    // The removal is refused persistently, exactly as the next open's orphan
    // sweep would be refused.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path("blobs"),
    );

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair();
    assert!(
        result.is_err(),
        "a superseded original that cannot be removed must fail the repair, \
         not be reported as a success the next open cannot honour: {result:?}",
    );
    Ok(())
}

/// The salvaged replacement takes a FRESH blob id while the damaged original
/// keeps its own, so neither file is ever written over the other. The original
/// is removed only after the manifest is committed, which is what lets a failed
/// attempt leave it in place for the retry.
#[test]
fn a_salvaged_blob_takes_a_fresh_id_and_the_original_is_removed() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;
    assert_eq!(
        report.blob_files_salvaged.len(),
        1,
        "the damaged blob was salvaged: {report:?}",
    );
    assert!(
        memfs.exists(&blobs.join("1"))?,
        "the replacement took the next free id rather than the original's",
    );
    assert!(
        !memfs.exists(&blobs.join("0"))?,
        "the superseded original is removed once the manifest is committed",
    );
    Ok(())
}

/// A blob file repair salvages is stamped on the tree's clock, as every blob
/// file the tree writes is, so a repaired tree on a fixed clock writes the
/// same bytes as any other.
#[test]
fn a_salvaged_blob_is_stamped_on_the_configured_clock() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Clock, Config, KvSeparationOptions, SequenceNumberCounter};
    use core::time::Duration;
    use std::sync::Arc;

    struct Fixed;
    impl Clock for Fixed {
        fn unix_time(&self) -> Duration {
            Duration::from_secs(2_000)
        }
    }

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_clock")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .with_clock(Arc::new(Fixed))
    .repair()?;
    assert_eq!(report.blob_files_salvaged.len(), 1, "{report:?}");

    let fs: Arc<dyn Fs> = memfs;
    let salvaged = crate::vlog::recover_blob_file(
        &blobs.join("1"),
        1,
        crate::Checksum::from_raw(0),
        0,
        &fs,
        #[cfg(zstd_any)]
        &crate::compression::ZstdDictionaries::new(),
    )?;
    assert_eq!(
        salvaged.0.meta.created_at,
        Duration::from_secs(2_000).as_nanos(),
        "the salvaged blob file was not stamped on the configured clock",
    );
    Ok(())
}

/// A ZERO ingest offset is a valid allocated offset, not a sentinel for
/// absence: the first bulk ingestion on a fresh counter allocates
/// `global_seqno == 0` (`next()` returns the pre-increment value). When blob
/// salvage reshapes the blob file and the ingested SST's handles must be
/// rewritten, the rewrite must carry that recovered offset — treating 0 as
/// "no manifest record" re-enters the fail-closed bulk-ingest exclusion, the
/// replacement is rejected as unusable, and the healthy index SST is set
/// aside and deleted.
#[cfg(feature = "std")]
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_blob_rewrite_preserves_a_zero_ingest_offset() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_zero_ingest")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        // The FIRST ingestion on a fresh counter: its committed offset is 0.
        let mut ingestion = crate::blob_tree::ingest::BlobIngestion::new(&tree)?;
        for i in 0..8u32 {
            ingestion.write(format!("k{i:04}").as_bytes().into(), vec![b'v'; 64].into())?;
        }
        ingestion.finish()?;
    }

    // Corrupt ONE mid-file blob frame; the manifest stays CLEAN. The salvage
    // compacts the blob file (dropping the bad frame), which reshapes it and
    // forces the ingested SST's handles through the rewrite path.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert!(entries.len() >= 3, "several frames written");
    let second = entries.get(1).expect("second frame");
    {
        let offset = second.frame_end - 4;
        let mut file = fs_dyn.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let mut byte = [0u8; 1];
        let n = crate::fs::FsFile::read_at(&*file, &mut byte, offset)?;
        assert_eq!(n, 1, "one byte read back for the flip");
        byte[0] ^= 0xFF;
        std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(offset))?;
        std::io::Write::write_all(&mut file, &byte)?;
    }

    let report = config().repair_with_salvage(true)?;
    assert_eq!(
        report.recovered, 1,
        "the ingested SST survives the blob rewrite with its ZERO offset \
         carried over, never rejected as offset-less: {report:?}",
    );
    Ok(())
}

/// The blob analogue of the committed-restriction authority: a punched blob
/// file's frontier lives in the manifest's `blob_restrictions`, and when the
/// manifest loads cleanly that value is exact. Re-deriving it from the punch
/// geometry instead depends on the backend attributing zeros to a hole — and
/// a mount that cannot reports the punched file WHOLE, so the SSTs keep
/// handles into the reclaimed prefix and every read through them fails after
/// a supposedly successful repair.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_clean_manifest_frontier_survives_a_backend_that_cannot_probe_holes() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::version::{BlobFileList, Level, Run, Version};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_blob_frontier_authority")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
        // A second table, so losing it makes repair run over a CLEAN manifest.
        tree.insert(b"zzz", vec![b'w'; 64], 100);
        tree.flush_active_memtable(0)?;
    }

    // Install the RESTRICTED blob view a completed tight-space relocation
    // commits, then punch the prefix it declares dead — and persist that
    // version, so the manifest carries the frontier in `blob_restrictions`
    // exactly as a real reclaim leaves it.
    let (tables, blob_files, installed) = {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        let version = tree.index.current_version();
        // The open installed this version as its snapshot; the one written
        // below has to be newer to be the installed one after it.
        let installed = version.id();
        let blob = version
            .blob_files
            .iter()
            .next()
            .cloned()
            .expect("the flush spilled a blob file");
        // The frontier a real reclaim leaves: the END of the consumed frame,
        // so the live suffix still starts at a decodable frame boundary.
        let entries: Vec<_> = crate::vlog::BlobFileScanner::new(blob.path(), &*fs_dyn, blob.id())?
            .collect::<crate::Result<Vec<_>>>()?;
        assert!(entries.len() >= 2, "several frames written");
        let frontier = entries.first().expect("first frame").frame_end;
        let data_start = {
            let mut file = fs_dyn.open(blob.path(), &crate::fs::FsOpenOptions::new().read(true))?;
            let reader = crate::sfa::Reader::from_reader(&mut file)?;
            reader
                .toc()
                .section(b"data")
                .expect("blob file has a data section")
                .pos()
        };
        memfs.punch_hole(blob.path(), data_start, frontier - data_start)?;
        let (restricted, _) = blob.reopen_restricted(frontier, false)?;
        let tables: Vec<_> = version.iter_tables().cloned().collect();
        let mut map = crate::HashMap::default();
        map.insert(restricted.id(), restricted);
        (tables, BlobFileList::new(map), installed)
    };
    let run = Arc::new(Run::new(tables).expect("non-empty run"));
    let version = Version::from_levels(
        installed + 1,
        crate::TreeType::Blob,
        alloc::vec![Level::from_runs(alloc::vec![run])],
        blob_files,
        crate::blob_tree::FragmentationMap::default(),
    );
    crate::version::persist_version(
        &root,
        &version,
        crate::comparator::default_comparator().name(),
        &*fs_dyn,
        Arc::new(crate::runtime_config::RuntimeConfig::default()),
        None,
        crate::fs::SyncMode::Normal,
        0,
    )?;

    // The mount can punch but cannot attribute zeros to a hole, so the
    // geometry walk would report this punched file whole and its frames
    // would fail validation — losing the file and every table on it.
    memfs.set_hole_probe_supported(false);
    // Repair is entered over a MISSING table while the manifest itself loads
    // cleanly: exactly when its committed frontier is available.
    memfs.remove_file(&root.join("tables").join("1"))?;

    let report = config().repair()?;
    assert!(
        report
            .unreadable_files
            .iter()
            .all(|(p, _)| !p.to_string_lossy().contains("blobs")),
        "the committed frontier keeps the punched blob file recoverable \
         without any hole probe: {report:?}",
    );
    Ok(())
}

/// A committed frontier at a blob file's data end is a relocation that
/// consumed every frame and had not yet removed the file: repair queues the
/// lagged removal, as it does for a file it finds punched whole, instead of
/// failing over a frontier that is no frame's start.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_committed_frontier_at_the_data_end_is_a_consumed_blob_file() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::version::{BlobFileList, Level, Run, Version};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_blob_frontier_at_end")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
        tree.insert(b"zzz", vec![b'w'; 64], 100);
        tree.flush_active_memtable(0)?;
    }

    let (tables, blob_files, installed, blob_path) = {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        let version = tree.index.current_version();
        let installed = version.id();
        let blob = version
            .blob_files
            .iter()
            .next()
            .cloned()
            .expect("the flush spilled a blob file");
        let entries: Vec<_> = crate::vlog::BlobFileScanner::new(blob.path(), &*fs_dyn, blob.id())?
            .collect::<crate::Result<Vec<_>>>()?;
        // Every frame consumed: the frontier at the data end.
        let frontier = entries.last().expect("a frame").frame_end;
        let data_start = {
            let mut file = fs_dyn.open(blob.path(), &crate::fs::FsOpenOptions::new().read(true))?;
            let reader = crate::sfa::Reader::from_reader(&mut file)?;
            reader
                .toc()
                .section(b"data")
                .expect("blob file has a data section")
                .pos()
        };
        memfs.punch_hole(blob.path(), data_start, frontier - data_start)?;
        let (restricted, _) = blob.reopen_restricted(frontier, false)?;
        let tables: Vec<_> = version.iter_tables().cloned().collect();
        let mut map = crate::HashMap::default();
        map.insert(restricted.id(), restricted);
        (
            tables,
            BlobFileList::new(map),
            installed,
            blob.path().to_path_buf(),
        )
    };
    let run = Arc::new(Run::new(tables).expect("non-empty run"));
    let version = Version::from_levels(
        installed + 1,
        crate::TreeType::Blob,
        alloc::vec![Level::from_runs(alloc::vec![run])],
        blob_files,
        crate::blob_tree::FragmentationMap::default(),
    );
    crate::version::persist_version(
        &root,
        &version,
        crate::comparator::default_comparator().name(),
        &*fs_dyn,
        Arc::new(crate::runtime_config::RuntimeConfig::default()),
        None,
        crate::fs::SyncMode::Normal,
        0,
    )?;
    memfs.remove_file(&root.join("tables").join("1"))?;

    let report = config().repair()?;
    assert!(
        !fs_dyn.exists(&blob_path)?,
        "the consumed file is removed once the manifest is durable: {report:?}"
    );
    Ok(())
}

/// A recovered SST whose blob handles point BELOW a punched blob file's
/// derived live-data frontier must not be published as-is — a read through
/// such a handle dereferences the punched (zeroed) prefix and fails. Instead
/// of setting the whole table aside (discarding its intact entries), repair
/// REWRITES it: the sub-frontier entries are dropped (their records were
/// relocated elsewhere and this pre-relocation survivor is stale), every
/// other entry is preserved. Reachable when a crash leaves a pre-relocation
/// SST file on disk after the relocation's punch ran and the manifest is lost.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_rewrites_tables_with_handles_below_a_blob_frontier() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(frame_per_value()))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Simulate the crash aftermath of a blob relocation: the blob's first
    // frame is punched (its value lives elsewhere now) while a pre-relocation
    // SST still holds a handle into that prefix, and the manifest is gone.
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert!(entries.len() >= 2, "several frames written");
    let frontier = entries.first().expect("first frame").frame_end;
    let data_start = {
        let mut file = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    remove_manifest(&*memfs, &root)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&memfs) as Arc<dyn Fs>)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;

    assert_eq!(
        report.recovered, 1,
        "the table survives, rewritten with its stale handles dropped: {report:?}",
    );
    assert_eq!(
        report.salvaged, 1,
        "the rewrite runs through the salvage pipeline and counts as such: {report:?}",
    );

    // Reopen: the punched-prefix record's key is absent (its entry was
    // dropped — the record was relocated elsewhere and this survivor is
    // stale), every later record still reads.
    let tree = match Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .open()?
    {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    assert_eq!(
        tree.get(b"k0000", crate::MAX_SEQNO)?,
        None,
        "the sub-frontier record's key reads as absent, never as an error",
    );
    for i in 1..8u32 {
        assert!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .is_some(),
            "record k{i:04} above the frontier must survive the rewrite",
        );
    }
    Ok(())
}

/// The same for rows written as cells: a recovered table whose cell row
/// references an object below a punched blob file's frontier is rewritten,
/// the row dropped and every other row kept.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_rewrites_cell_rows_with_references_below_a_blob_frontier() -> crate::Result<()> {
    use crate::blob_tree::field_row::{FIRST_FIELD_COLUMN, Field};
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let open = || -> crate::Result<crate::BlobTree> {
        match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&memfs) as Arc<dyn Fs>)
        .with_kv_separation(Some(frame_per_value()))
        .open()?
        {
            crate::AnyTree::Blob(t) => Ok(t),
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        }
    };

    {
        let tree = open()?;
        for i in 0..8u32 {
            tree.insert_cells(
                format!("k{i:04}"),
                &[
                    Field::bytes(FIRST_FIELD_COLUMN, b"s"),
                    Field::bytes(FIRST_FIELD_COLUMN + 1, &[b'v'; 64]),
                ],
                u64::from(i),
            )?;
        }
        tree.flush_active_memtable(0)?;
    }

    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert!(entries.len() >= 2, "several frames written");
    let frontier = entries.first().expect("first frame").frame_end;
    let data_start = {
        let mut file = fs_dyn.open(&blob_path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    memfs.punch_hole(&blob_path, data_start, frontier - data_start)?;
    remove_manifest(&*memfs, &root)?;

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&memfs) as Arc<dyn Fs>)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the table survives, rewritten: {report:?}"
    );
    assert_eq!(report.salvaged, 1, "{report:?}");

    let tree = open()?;
    assert_eq!(
        tree.get(b"k0000", crate::MAX_SEQNO)?,
        None,
        "the row referencing the punched record reads as absent"
    );
    for i in 1..8u32 {
        assert!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .is_some(),
            "row k{i:04} above the frontier must survive the rewrite",
        );
    }
    Ok(())
}

/// An object whose owning row went with a table the rebuild could not find is
/// handed to the oldest row left that borrows it: when that row goes too, the
/// object is charged as garbage and its file dropped, as it would have been
/// with its owner.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_hands_an_object_whose_owner_is_lost_to_the_oldest_borrower_left() -> crate::Result<()> {
    use crate::blob_tree::field_row::{Cell, FIRST_FIELD_COLUMN, Field};
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    const STATUS: u16 = FIRST_FIELD_COLUMN;
    const BODY: u16 = FIRST_FIELD_COLUMN + 1;
    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&memfs) as Arc<dyn Fs>)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        // The object's charge is its stored size: uncompressed, its length.
        .blob_compression(crate::CompressionType::None)
    };
    let open = || -> crate::Result<crate::BlobTree> {
        match config().open()? {
            crate::AnyTree::Blob(t) => Ok(t),
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        }
    };
    let body = vec![b'b'; 4_096];

    {
        let tree = open()?;
        // The owner, then a metadata-only update borrowing its body, each in
        // a table of its own.
        tree.insert_cells(
            "doc",
            &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
            0,
        )?;
        tree.flush_active_memtable(0)?;
        let row = tree.get_cells("doc", crate::MAX_SEQNO)?.expect("the row");
        let held = row
            .fields()?
            .into_iter()
            .find(|f| f.column == BODY)
            .expect("the body");
        assert!(matches!(held.cell, Cell::Ref(_)), "the body is a reference");
        tree.insert_cells("doc", &[Field::bytes(STATUS, b"final"), held], 1)?;
        drop(row);
        tree.flush_active_memtable(0)?;
    }

    // The manifest is lost, and with it the owner's table.
    remove_manifest(&*memfs, &root)?;
    let tables = root.join(crate::file::TABLES_FOLDER);
    let owner = memfs
        .read_dir(&tables)?
        .into_iter()
        .filter(|e| !e.is_dir)
        .filter_map(|e| e.file_name.parse::<u64>().ok().map(|id| (id, e.path)))
        .min_by_key(|(id, _)| *id)
        .expect("the owner's table")
        .1;
    memfs.remove_file(&owner)?;

    let report = config().repair()?;
    assert_eq!(report.recovered, 1, "{report:?}");

    let tree = open()?;
    let framed = |cells: &[&[u8]]| {
        let mut out = Vec::new();
        for cell in cells {
            out.extend_from_slice(&u32::try_from(cell.len()).expect("small").to_le_bytes());
            out.extend_from_slice(cell);
        }
        out
    };
    assert_eq!(
        tree.get("doc", crate::MAX_SEQNO)?.as_deref(),
        Some(&framed(&[b"final", &body])[..])
    );
    // The borrower now owns the body: overwritten, it is charged, and the
    // install that charges it drops the file, which held nothing else. A file
    // is dead only when its charges equal its size: an object no row owned
    // would never be charged, and the file would stay.
    tree.insert("doc", "gone", 2);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, crate::MAX_SEQNO)?;
    assert_eq!(tree.blob_file_count(), 0, "the object is charged");
    assert_eq!(tree.stale_blob_bytes(), 0, "the file held only the object");
    Ok(())
}

/// Of several rows left that borrow an object whose owner was lost, the one
/// with the oldest seqno becomes its owner, wherever the tables holding them
/// fall in the scan. An object whose owner survived is handed to no one, and
/// tables with no reference into the lost owner's files, or rows with no blob
/// reference at all, change nothing.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_hands_a_lost_owners_object_to_its_oldest_borrower_across_tables() -> crate::Result<()> {
    use crate::blob_tree::field_row::{FIRST_FIELD_COLUMN, Field};
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    const STATUS: u16 = FIRST_FIELD_COLUMN;
    const BODY: u16 = FIRST_FIELD_COLUMN + 1;
    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&memfs) as Arc<dyn Fs>)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .blob_compression(crate::CompressionType::None)
    };
    let open = || -> crate::Result<crate::BlobTree> {
        match config().open()? {
            crate::AnyTree::Blob(t) => Ok(t),
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        }
    };
    let body = vec![b'b'; 4_096];
    let kept_body = vec![b'k'; 4_096];
    let held_body = |tree: &crate::BlobTree,
                     key: &str|
     -> crate::Result<crate::blob_tree::field_row::RowCells> {
        Ok(tree.get_cells(key, crate::MAX_SEQNO)?.expect("the row"))
    };

    {
        let tree = open()?;
        // The owner of `doc`'s body, in the table the manifest loss takes.
        tree.insert_cells(
            "doc",
            &[Field::bytes(STATUS, b"draft"), Field::bytes(BODY, &body)],
            0,
        )?;
        tree.flush_active_memtable(0)?;

        // The NEWER borrower first, in an older table, beside an inline value
        // and `kept`, whose owner stays.
        let doc = held_body(&tree, "doc")?;
        let doc_body = doc
            .fields()?
            .into_iter()
            .find(|f| f.column == BODY)
            .expect("the body");
        tree.insert_cells("doc", &[Field::bytes(STATUS, b"third"), doc_body], 3)?;
        tree.insert("note", "x", 3);
        tree.insert_cells(
            "kept",
            &[
                Field::bytes(STATUS, b"draft"),
                Field::bytes(BODY, &kept_body),
            ],
            3,
        )?;
        drop(doc);
        tree.flush_active_memtable(0)?;

        // The OLDER borrower, in a newer table, with `kept`'s borrower.
        let doc = held_body(&tree, "doc")?;
        let doc_body = doc
            .fields()?
            .into_iter()
            .find(|f| f.column == BODY)
            .expect("the body");
        let kept = held_body(&tree, "kept")?;
        let kept_ref = kept
            .fields()?
            .into_iter()
            .find(|f| f.column == BODY)
            .expect("the body");
        tree.insert_cells("doc", &[Field::bytes(STATUS, b"second"), doc_body], 2)?;
        tree.insert_cells("kept", &[Field::bytes(STATUS, b"final"), kept_ref], 4)?;
        drop((doc, kept));
        tree.flush_active_memtable(0)?;

        // A table whose only reference is into a file of its own.
        tree.insert("other", vec![b'o'; 4_096], 5);
        tree.flush_active_memtable(0)?;
    }

    remove_manifest(&*memfs, &root)?;
    let tables = root.join(crate::file::TABLES_FOLDER);
    let owner = memfs
        .read_dir(&tables)?
        .into_iter()
        .filter(|e| !e.is_dir)
        .filter_map(|e| e.file_name.parse::<u64>().ok().map(|id| (id, e.path)))
        .min_by_key(|(id, _)| *id)
        .expect("the owner's table")
        .1;
    memfs.remove_file(&owner)?;

    let report = config().repair()?;
    assert_eq!(report.recovered, 3, "{report:?}");

    let tree = open()?;
    let framed = |cells: &[&[u8]]| {
        let mut out = Vec::new();
        for cell in cells {
            out.extend_from_slice(&u32::try_from(cell.len()).expect("small").to_le_bytes());
            out.extend_from_slice(cell);
        }
        out
    };
    assert_eq!(
        tree.get("doc", crate::MAX_SEQNO)?.as_deref(),
        Some(&framed(&[b"third", &body])[..])
    );
    assert_eq!(
        tree.get("note", crate::MAX_SEQNO)?.as_deref(),
        Some(&b"x"[..])
    );
    assert_eq!(
        tree.get("kept", crate::MAX_SEQNO)?.as_deref(),
        Some(&framed(&[b"final", &kept_body])[..])
    );

    // Overwritten, `doc`'s body is charged once, by the one row that owns it,
    // and its file goes with the same install (a file is dead only when its
    // charges equal its size); `kept`'s body, owned as before, is not charged.
    tree.insert("doc", "gone", 10);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, crate::MAX_SEQNO)?;
    assert_eq!(
        tree.blob_file_count(),
        2,
        "the file that held only the object goes; `kept`'s and `other`'s stay"
    );
    assert_eq!(tree.stale_blob_bytes(), 0, "`kept`'s body is not charged");
    Ok(())
}

/// A persistently unreadable blob file is left OUT of the rebuilt manifest and
/// queued for removal: a file both omitted and left in place is an orphan the
/// next open must sweep, and an open that cannot sweep it fails. The scan does
/// not touch it, so a crash before the commit leaves the directory exactly as
/// the retry expects to find it.
#[test]
fn blob_recovery_discards_a_persistently_unreadable_blob_file() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    memfs.create_dir_all(&blobs)?;
    {
        // A parseable id whose content is not a blob file (no SFA trailer):
        // persistently unreadable, not transient.
        let mut f = memfs.open(
            &blobs.join("3"),
            &crate::fs::FsOpenOptions::new().write(true).create(true),
        )?;
        f.write_all(b"not a blob file")?;
    }

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone());

    let mut published =
        super::PublishedBlobReplacements::new(&config, crate::tree::inner::get_next_tree_id());
    let recovery =
        super::recover_blob_files(&config, &mut published, &(0..10).collect(), None, None)?;
    published.disarm();
    let (files, unreadable, discard) = (recovery.files, recovery.unreadable, recovery.discard);
    assert!(files.is_empty(), "nothing recoverable");
    assert_eq!(unreadable.len(), 1, "the bad blob is reported");
    assert_eq!(
        discard.iter().map(|(p, _)| p).collect::<Vec<_>>(),
        vec![&blobs.join("3")],
        "the unreadable blob is queued for removal after the commit",
    );
    assert!(
        memfs.exists(&blobs.join("3"))?,
        "the scan removes nothing itself",
    );
    Ok(())
}

/// Two directory entries that parse to the SAME blob id (`1` and `01`) but are
/// DISTINCT physical files: the duplicate is reported and recorded for removal,
/// never silently kept — the rebuilt manifest records one checksum per id, while
/// a leftover stale duplicate would race the kept file for reads on the next
/// open (directory iteration order picks the physical file). The canonical
/// name (the writer's own `id.to_string()` spelling) is the one kept. The scan
/// itself does not touch the file: the removal belongs after the commit.
#[test]
fn blob_recovery_discards_a_duplicate_blob_id() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    memfs.create_dir_all(&blobs)?;

    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    // Both are VALID blob files with different content, parsing to id 1.
    for (name, val) in [("1", b"canonical".as_slice()), ("01", b"stale-dup")] {
        let mut w = crate::vlog::blob_file::writer::Writer::new(blobs.join(name), 1, 0, &*fs_dyn)?;
        w.write(b"k", 1, val)?;
        w.finish()?;
    }

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone());

    let mut published =
        super::PublishedBlobReplacements::new(&config, crate::tree::inner::get_next_tree_id());
    let recovery =
        super::recover_blob_files(&config, &mut published, &(0..10).collect(), None, None)?;
    published.disarm();
    let (files, unreadable, excluded, discard) = (
        recovery.files,
        recovery.unreadable,
        recovery.excluded,
        recovery.discard,
    );
    assert_eq!(files.len(), 1, "one blob file per id");
    // The displaced copy is VALID — a healthy exclusion, never an
    // unreadable file (that count fires corruption alerts).
    assert_eq!(unreadable.len(), 0, "{unreadable:?}");
    assert_eq!(
        excluded.len(),
        1,
        "the displaced duplicate is reported as an exclusion: {excluded:?}"
    );
    assert!(
        memfs.exists(&blobs.join("1"))?,
        "the canonical spelling is the kept file"
    );
    assert_eq!(
        discard.iter().map(|(p, _)| p).collect::<Vec<_>>(),
        vec![&blobs.join("01")],
        "the duplicate is queued for removal once the manifest is durable",
    );
    assert!(
        memfs.exists(&blobs.join("01"))?,
        "the scan itself removes nothing: a crash here must leave the directory \
         exactly as the retry expects to find it",
    );
    // The recorded checksum matches the KEPT file.
    let kept = crate::Checksum::from_raw(super::compute_table_checksum(
        &*config.fs,
        &blobs.join("1"),
    )?);
    assert_eq!(
        files.first().map(crate::vlog::BlobFile::checksum),
        Some(kept),
        "the manifest checksum must describe the kept canonical file"
    );
    Ok(())
}

/// A TRANSIENT read failure while reading a blob file (the frontier probe or
/// the streaming checksum) must PROPAGATE, not land in `unreadable`: recording
/// it there installs a manifest that omits the blob, and the next open's
/// orphan sweep then deletes the healthy file — permanent value loss from a
/// one-shot I/O fault. The table-recovery path already propagates; the blob
/// scan must match it.
#[test]
fn blob_recovery_propagates_a_transient_checksum_failure() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    memfs.create_dir_all(&blobs)?;
    {
        // A VALID blob file, so the transient fault is the only obstacle (a
        // garbage file would classify persistent-unreadable before any read
        // could be faulted).
        let fs_dyn: Arc<dyn Fs> = memfs.clone();
        let mut w = crate::vlog::blob_file::writer::Writer::new(blobs.join("0"), 0, 0, &*fs_dyn)?;
        w.write(b"k", 1, b"blob bytes")?;
        w.finish()?;
    }

    // Fault the per-file streaming reads (frontier probe + whole-file
    // checksum) with a RETRYABLE kind. `WouldBlock` (EAGAIN), not
    // `Interrupted` (EINTR): both classify transient, but `std::io`'s
    // `read_exact` transparently retries `Interrupted`, so a permanently
    // armed EINTR would spin the probe's buffered reads forever instead of
    // surfacing.
    let fault = FaultFs::new(memfs.as_ref().clone());
    fault
        .injector()
        .arm(FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::WouldBlock)).on_path("blobs"));

    let config = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault);

    let result = super::recover_blob_files(
        &config,
        &mut super::PublishedBlobReplacements::new(&config, crate::tree::inner::get_next_tree_id()),
        &(0..10).collect(),
        None,
        None,
    );
    assert!(
        result.is_err(),
        "a transient blob checksum failure must propagate for a retry, not be \
         recorded as unreadable: {:?}",
        result.map(|r| (r.files.len(), r.unreadable)),
    );
    Ok(())
}

/// A crash BEFORE the manifest commit leaves `{id}.repair-tmp` beside the
/// source the still-current manifest describes. The manifest names that id in
/// this state too, so id membership alone cannot tell an unpublished build
/// from a committed swap — and renaming the temp (possibly truncated mid-write)
/// over the source would destroy the one file the manifest actually names. The
/// open must recognize that the manifest's checksum describes the SOURCE,
/// discard the temp, and serve the source untouched.
#[test]
fn open_discards_an_uncommitted_repair_replacement() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };

    {
        let crate::AnyTree::Standard(tree) = config().open()? else {
            panic!("expected a standard tree");
        };
        tree.insert(b"k", b"v", 1);
        tree.flush_active_memtable(0)?;
    }

    // The mid-build crash: a temp no committed manifest describes.
    let sst = root.join("tables").join("0");
    let tmp = super::repair_tmp_path(&sst);
    {
        let mut file = memfs.open(&tmp, &FsOpenOptions::new().write(true).create_new(true))?;
        file.write_all(b"half-built garbage")?;
    }

    let crate::AnyTree::Standard(tree) = config().open()? else {
        panic!("expected a standard tree");
    };
    assert_eq!(
        tree.get(b"k", u64::MAX)?.as_deref(),
        Some(b"v".as_ref()),
        "the source the manifest describes must survive the leftover temp",
    );
    assert!(
        !memfs.exists(&tmp)?,
        "the unpublished replacement is garbage and is swept",
    );
    Ok(())
}

/// The same crash state resolved by a RE-RUN of the repair instead of an open:
/// the pre-scan sweep must not swap the unpublished temp in either — the
/// manifest checksum describes the source, so the temp is dropped and the
/// repair re-derives everything from the untouched source.
#[test]
fn repair_discards_an_uncommitted_repair_replacement() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };

    {
        let crate::AnyTree::Standard(tree) = config().open()? else {
            panic!("expected a standard tree");
        };
        tree.insert(b"k", b"v", 1);
        tree.flush_active_memtable(0)?;
    }

    let sst = root.join("tables").join("0");
    let tmp = super::repair_tmp_path(&sst);
    {
        let mut file = memfs.open(&tmp, &FsOpenOptions::new().write(true).create_new(true))?;
        file.write_all(b"half-built garbage")?;
    }

    let report = config().repair()?;
    assert_eq!(
        report.unreadable, 0,
        "nothing is damaged: the source is intact and the temp is not a table",
    );

    let crate::AnyTree::Standard(tree) = config().open()? else {
        panic!("expected a standard tree");
    };
    assert_eq!(
        tree.get(b"k", u64::MAX)?.as_deref(),
        Some(b"v".as_ref()),
        "the intact source must survive the repair re-run",
    );
    assert!(
        !memfs.exists(&tmp)?,
        "the unpublished replacement is garbage and is swept",
    );
    Ok(())
}

/// A repair of a damaged table was cut short while it built the replacement:
/// neither the damaged source nor the unfinished build is the file the
/// manifest names. The next repair must not end on that: until the swap the
/// source holds all the build was made from, so the build goes and the source
/// is graded again. Without a source the build is all there is, and is graded
/// in its place.
#[test]
fn repair_after_a_cut_repair_of_a_damaged_table_does_not_dead_end() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::{Read, Write};
    use std::sync::Arc;

    /// What lies at `{id}` and at `{id}.repair-tmp`.
    enum Left {
        DamagedSourceAndPartOfABuild,
        DamagedSourceAndWholeBuild,
        WholeBuildAlone,
    }

    for left in [
        Left::DamagedSourceAndPartOfABuild,
        Left::DamagedSourceAndWholeBuild,
        Left::WholeBuildAlone,
    ] {
        let memfs = Arc::new(MemFs::new());
        let root = std::path::absolute("/db")?;
        let config = || {
            Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(memfs.clone())
        };
        let build = |rows: std::ops::Range<u32>| -> crate::Result<()> {
            let tree = config().open()?;
            for i in rows {
                tree.insert(format!("k{i:04}"), "v".repeat(64), u64::from(i) + 1);
            }
            tree.flush_active_memtable(0)?;
            tree.persist_flushes()
        };
        build(0..400)?;

        let sst = root.join("tables").join("0");
        let tmp = super::repair_tmp_path(&sst);
        let mut bytes = Vec::new();
        memfs
            .open(&sst, &FsOpenOptions::new().read(true))?
            .read_to_end(&mut bytes)?;
        let write = |path: &std::path::Path, bytes: &[u8]| -> crate::Result<()> {
            let options = FsOpenOptions::new().write(true).create(true).truncate(true);
            Ok(memfs.open(path, &options)?.write_all(bytes)?)
        };
        // Rows of the first block, as bit rot leaves them.
        let mut damaged = bytes.clone();
        for byte in damaged.iter_mut().skip(100).take(10) {
            *byte ^= 0xFF;
        }
        match left {
            Left::DamagedSourceAndPartOfABuild => {
                write(&sst, &damaged)?;
                let part: Vec<u8> = bytes.iter().copied().take(64).collect();
                write(&tmp, &part)?;
            }
            Left::DamagedSourceAndWholeBuild => {
                write(&sst, &damaged)?;
                write(&tmp, &damaged)?;
            }
            Left::WholeBuildAlone => {
                memfs.remove_file(&sst)?;
                write(&tmp, &damaged)?;
            }
        }

        let report = config().repair_with_salvage(true)?;
        assert_eq!(report.salvaged, 1, "{report:?}");
        let tree = config().open()?;
        assert!(
            tree.get("k0399", u64::MAX)?.is_some(),
            "a row of an undamaged block is kept",
        );
        assert!(!memfs.exists(&tmp)?, "nothing of the cut repair is left");
    }
    Ok(())
}

/// A replacement an earlier repair built lacks the rows that repair could not
/// read, and its own metadata does not say which. Taken into the tree without
/// the source it was made from, it is a loss nothing can scope; beside a source
/// that is damaged more than when the replacement was made, the copy that
/// yields more rows is the one to keep, and an intact source always is.
/// Guards against a report that calls such a copy whole, so that a caller's
/// log replays nothing, and against rows dropped with the fuller copy.
#[test]
fn repair_keeps_the_fuller_copy_of_a_cut_repair_and_reports_its_loss() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::{Read, Write};
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let sst = root.join("tables").join("0");
    let tmp = super::repair_tmp_path(&sst);
    let config = |fs: &Arc<MemFs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs.clone())
    };
    // A store whose one table holds `rows`, and the bytes of that table.
    let store = |rows: std::ops::Range<u32>| -> crate::Result<(Arc<MemFs>, Vec<u8>)> {
        let fs = Arc::new(MemFs::new());
        let tree = config(&fs).open()?;
        for i in rows {
            tree.insert(format!("k{i:04}"), "v".repeat(64), u64::from(i) + 1);
        }
        tree.flush_active_memtable(0)?;
        tree.persist_flushes()?;
        drop(tree);
        let mut bytes = Vec::new();
        fs.open(&sst, &FsOpenOptions::new().read(true))?
            .read_to_end(&mut bytes)?;
        Ok((fs, bytes))
    };
    let damaged = |bytes: &[u8], count: usize| -> Vec<u8> {
        let mut bytes = bytes.to_vec();
        for byte in bytes.iter_mut().skip(100).take(count) {
            *byte ^= 0xFF;
        }
        bytes
    };

    let (_, whole) = store(0..400)?;
    // What a repair makes of the table once its first rows do not read, and
    // of one of which hardly anything does.
    let (_, most) = store(40..400)?;
    let (_, little) = store(380..400)?;
    let half = whole.len() / 2;

    // The source and the replacement as the crash left them, the lowest row
    // that has to be read back, and whether the replacement is what is kept.
    let cases = [
        ("no source", None, Some(most.clone()), 40, true),
        (
            "intact source",
            Some(whole.clone()),
            Some(most.clone()),
            0,
            false,
        ),
        (
            "source damaged more since",
            Some(damaged(&whole, half)),
            Some(most),
            40,
            true,
        ),
        (
            "source damaged less",
            Some(damaged(&whole, 10)),
            Some(little),
            200,
            false,
        ),
    ];
    for salvage in [true, false] {
        for (case, source, replacement, lowest, replaced) in &cases {
            let intact = source.as_ref().is_some_and(|bytes| *bytes == whole);
            if !salvage && !replaced && !intact {
                // Without salvage a damaged source yields nothing, and the
                // replacement that holds little is what is left.
                continue;
            }
            let (fs, _) = store(0..400)?;
            fs.remove_file(&sst)?;
            for (path, bytes) in [(&sst, source), (&tmp, replacement)] {
                if let Some(bytes) = bytes {
                    let new = FsOpenOptions::new().write(true).create_new(true);
                    fs.open(path, &new)?.write_all(bytes)?;
                }
            }

            let report = config(&fs).repair_with_salvage(salvage)?;
            let what = format!("{case}, salvage {salvage}: {report:?}");
            assert_eq!(report.recovered, 1, "{what}");
            let unscoped: &[std::path::PathBuf] = if *replaced {
                std::slice::from_ref(&sst)
            } else {
                &[]
            };
            assert_eq!(report.unknowable_losses, unscoped, "{what}");
            let scoped = !replaced && !intact;
            assert_eq!(report.lost_coverage.is_empty(), !scoped, "{what}");

            let tree = config(&fs).open()?;
            for i in *lowest..400 {
                assert!(
                    tree.get(format!("k{i:04}"), u64::MAX)?.is_some(),
                    "k{i:04}, {what}"
                );
            }
            drop(tree);
            let left: Vec<String> = fs
                .read_dir(&root.join("tables"))?
                .into_iter()
                .map(|entry| entry.file_name)
                .collect();
            assert_eq!(left, ["0"], "{what}");
        }
    }
    Ok(())
}

/// A blob file yields something while a record of it is left that a salvage
/// recovers, a punched prefix and a damaged frame notwithstanding. One that is
/// gone, or has the name of another, yields nothing. A read that fails says
/// neither. Guards against a table being given up for a file that can be read,
/// or for one the disk did not hand out just then.
#[test]
fn a_blob_file_yields_while_a_record_of_it_can_be_recovered() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, FsOpenOptions, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::io::{Read, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .with_kv_separation(Some(frame_per_value()))
    };
    let mut whole = Vec::new();
    memfs
        .open(&blobs.join("0"), &FsOpenOptions::new().read(true))?
        .read_to_end(&mut whole)?;
    memfs
        .open(
            &blobs.join("5"),
            &FsOpenOptions::new().write(true).create_new(true),
        )?
        .write_all(&whole)?;

    assert!(super::blob_file_yields(&config(memfs.clone()), 0)?);
    assert!(!super::blob_file_yields(&config(memfs.clone()), 5)?, "0's");
    assert!(!super::blob_file_yields(&config(memfs.clone()), 7)?, "gone");

    let mut failed = 0;
    for skip in 0.. {
        let failing = FaultFs::new((*memfs).clone());
        let injector = failing.injector();
        injector.arm(
            FaultRule::new(
                FaultOp::Read,
                Fault::Error(crate::io::ErrorKind::PermissionDenied),
            )
            .skip(skip)
            .once(),
        );
        let yields = super::blob_file_yields(&config(Arc::new(failing)), 0);
        if injector.exhausted_rules() == 0 {
            assert!(yields?);
            break;
        }
        assert!(
            yields.is_err_and(|e| super::is_environmental(&e)),
            "read {skip} failed"
        );
        failed += 1;
    }
    assert!(failed > 0, "self-check: the file was read");

    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;
    assert!(super::blob_file_yields(&config(memfs.clone()), 0)?);
    Ok(())
}

/// The replacement an earlier repair built refers to a blob file of that
/// repair's own, which can be damaged since beyond any use while it is still
/// there. The replacement's rows are then gone whatever their number, and what
/// the damaged source still yields is read through the blob files it refers to.
/// With the source gone too, the report names the table. Guards against a
/// replacement preferred for rows no read can return, whose source is dropped
/// with them, and against that loss passing without a word.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn repair_does_not_prefer_a_replacement_whose_blob_file_yields_nothing() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, FsOpenOptions, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::{Read, Write};
    use std::ops::Range;
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let sst = root.join("tables").join("0");
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .data_block_size_policy(crate::config::BlockSizePolicy::all(1))
        .with_kv_separation(Some(frame_per_value()))
    };
    let bytes_of = |fs: &MemFs, path: &std::path::Path| -> crate::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        fs.open(path, &FsOpenOptions::new().read(true))?
            .read_to_end(&mut bytes)?;
        Ok(bytes)
    };
    let put = |fs: &MemFs, path: &std::path::Path, bytes: &[u8]| -> crate::Result<()> {
        if fs.exists(path)? {
            fs.remove_file(path)?;
        }
        fs.open(path, &FsOpenOptions::new().write(true).create_new(true))?
            .write_all(bytes)?;
        Ok(())
    };
    let flip = |bytes: &mut [u8], range: Range<u64>| {
        let range = usize::try_from(range.start).expect("a small file")
            ..usize::try_from(range.end).expect("a small file");
        for byte in bytes.get_mut(range).expect("within the file") {
            *byte ^= 0xFF;
        }
    };
    let frame_ends = |fs: &MemFs, id: u64| -> crate::Result<Vec<u64>> {
        crate::vlog::BlobFileScanner::new(blobs.join(id.to_string()), fs, id)?
            .map(|entry| Ok(entry?.frame_end))
            .collect()
    };

    // Of the replacement's blob file, every frame is damaged, or its metadata
    // too.
    for (source_is_there, metadata_reads) in [(true, true), (true, false), (false, true)] {
        let memfs = MemFs::new();
        {
            let tree = config(Arc::new(memfs.clone())).open()?;
            for i in 0..8u8 {
                tree.insert(format!("k{i}"), vec![b'a' + i; 64], u64::from(i) + 1);
            }
            tree.flush_active_memtable(0)?;
        }
        remove_manifest(&memfs, &root)?;
        let source = bytes_of(&memfs, &sst)?;
        let blocks: Vec<u64> = Table::recover(super::repair_recover_params(
            &config(Arc::new(memfs.clone())),
            sst.clone(),
            crate::Checksum::from_raw(super::compute_table_checksum(&memfs, &sst)?),
            0,
            Arc::new(memfs.clone()),
            None,
        ))?
        .data_block_handles()
        .map(|handle| Ok(*handle?.as_ref().offset()))
        .collect::<crate::Result<_>>()?;
        assert_eq!(blocks.len(), 8, "a block per row");

        // The earlier repair: the last value does not read, so the others are
        // moved to a blob file of its own, and it dies before its swap.
        let mut first_blob = bytes_of(&memfs, &blobs.join("0"))?;
        let ends = frame_ends(&memfs, 0)?;
        let last = *ends.last().expect("eight frames");
        flip(&mut first_blob, last - 8..last - 7);
        put(&memfs, &blobs.join("0"), &first_blob)?;
        let dying = FaultFs::new(memfs.clone());
        dying.injector().arm(
            FaultRule::new(
                FaultOp::Rename,
                Fault::Error(crate::io::ErrorKind::PermissionDenied),
            )
            .on_path(sst.to_string_lossy().into_owned()),
        );
        assert!(config(Arc::new(dying)).repair().is_err());
        let replacement = super::repair_tmp_path(&sst);
        assert!(
            memfs.exists(&replacement)?,
            "premise: it left a replacement"
        );
        remove_manifest(&memfs, &root)?;

        // Since then the source lost its first rows, and the blob file of the
        // replacement every frame.
        if source_is_there {
            let mut damaged = source;
            for at in blocks.iter().take(4) {
                flip(&mut damaged, at + 16..at + 17);
            }
            put(&memfs, &sst, &damaged)?;
        } else if memfs.exists(&sst)? {
            memfs.remove_file(&sst)?;
        }
        put(&memfs, &blobs.join("0"), &first_blob)?;
        let mut second_blob = bytes_of(&memfs, &blobs.join("1"))?;
        let ends = frame_ends(&memfs, 1)?;
        assert_eq!(ends.len(), 7, "premise: the values that read moved");
        let damaged_to = if metadata_reads {
            *ends.last().expect("seven frames")
        } else {
            second_blob.len() as u64
        };
        flip(&mut second_blob, 0..damaged_to);
        put(&memfs, &blobs.join("1"), &second_blob)?;

        let report = config(Arc::new(memfs.clone())).repair_with_salvage(true)?;
        assert!(
            report.unknowable_losses.contains(&sst)
                || report.lost_coverage.iter().any(|(path, ..)| *path == sst),
            "the loss is reported, source there: {source_is_there}: {report:?}"
        );
        let tree = config(Arc::new(memfs)).open()?;
        // A damaged block header takes the block behind it along.
        for i in 5..7u8 {
            assert_eq!(
                tree.get(format!("k{i}"), u64::MAX)?.as_deref(),
                source_is_there.then(|| vec![b'a' + i; 64]).as_deref(),
                "k{i}: {report:?}"
            );
        }
    }
    Ok(())
}

/// The bytes of the one table of a tree at `root` of 400 rows whose oldest
/// key has two versions, flushed at the watermark `gc`; the retention floor
/// the flush left; and a filesystem of the tree without its manifest and
/// without that table. Rows are stored as they are, so [`damage_row`] finds
/// them.
fn lone_table(
    root: &std::path::Path,
    gc: crate::SeqNo,
) -> crate::Result<(crate::fs::MemFs, Vec<u8>, crate::SeqNo)> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Read;

    let fs = MemFs::new();
    let tree = Config::new(
        root,
        // Above every row, as a flush raises no floor past the counter.
        SequenceNumberCounter::new(1_000),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(crate::config::CompressionPolicy::all(
        crate::CompressionType::None,
    ))
    .with_fs(fs.clone())
    .open()?;
    tree.insert("k0000", "older", 1);
    for i in 0..400u32 {
        tree.insert(
            format!("k{i:04}"),
            format!("row-{i:04}-{}", "v".repeat(64)),
            u64::from(i) + 2,
        );
    }
    tree.flush_active_memtable(gc)?;
    tree.persist_flushes()?;
    let floor = tree.retention_floor();
    drop(tree);

    let sst = root.join("tables").join("0");
    let mut bytes = Vec::new();
    fs.open(&sst, &FsOpenOptions::new().read(true))?
        .read_to_end(&mut bytes)?;
    fs.remove_file(&sst)?;
    for entry in fs.read_dir(root)? {
        if entry.file_name.starts_with('v') || entry.file_name.starts_with("edits-") {
            fs.remove_file(&entry.path)?;
        }
    }
    Ok((fs, bytes, floor))
}

/// Flips a byte of row `row` in the table `bytes` of [`lone_table`], which
/// loses the block that holds it.
#[expect(clippy::expect_used, reason = "a fixture without the row is a bug")]
fn damage_row(bytes: &mut [u8], row: u32) {
    let value = format!("row-{row:04}");
    let byte = bytes
        .windows(value.len())
        .position(|window| window == value.as_bytes())
        .and_then(|at| bytes.get_mut(at))
        .expect("the row is in the table");
    *byte ^= 0xFF;
}

/// A replacement an earlier repair left may hold the only record of the bound
/// below which its rows are gone from the tree. When the replacement is
/// damaged too, the repair writes what it still yields over it, and the bound
/// has to be on the disk throughout. Guards against a run cut anywhere in that
/// handing the next one a table that shows the rows below the bound.
#[test]
fn repair_cut_while_rebuilding_a_replacement_keeps_its_bound() -> crate::Result<()> {
    use crate::fs::{FaultFs, Fs, FsOpenOptions, MemFs, SyncMode};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;

    let root = std::path::absolute("/db")?;
    let tmp = super::repair_tmp_path(&root.join("tables").join("0"));
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    let mut whole_run = false;
    for changes in 0.. {
        let (fs, mut bytes, _): (MemFs, _, _) = lone_table(&root, 0)?;
        damage_row(&mut bytes, 300);
        fs.open(&tmp, &FsOpenOptions::new().write(true).create_new(true))?
            .write_all(&bytes)?;
        crate::restrict_bound::write(&fs, &tmp, None, 0, b"k0200", SyncMode::Normal)?;

        let cut = FaultFs::new(fs.clone());
        cut.injector().stop_after_changes(changes);
        let first = config().with_fs(cut).repair_with_salvage(true);
        whole_run = first.is_ok();
        if !whole_run {
            config().with_fs(fs.clone()).repair_with_salvage(true)?;
        }

        let tree = config().with_fs(fs).open()?;
        for i in 0..200u32 {
            assert!(
                tree.get(format!("k{i:04}"), u64::MAX)?.is_none(),
                "k{i:04} is back after a run cut at change {changes}: {first:?}",
            );
        }
        for i in [200u32, 399] {
            assert!(
                tree.get(format!("k{i:04}"), u64::MAX)?.is_some(),
                "k{i:04} is lost after a run cut at change {changes}: {first:?}",
            );
        }
        if whole_run {
            assert!(changes > 0, "self-check: the repair changes the disk");
            break;
        }
    }
    assert!(whole_run, "self-check: every cut was tried");
    Ok(())
}

/// The file of a restricted table is gone, and the record of its bound is not.
/// Guards against a replacement an earlier repair left being taken in its place
/// with the rows below the bound showing, now or once the manifest the repair
/// writes is lost in turn.
#[test]
fn repair_keeping_a_replacement_takes_the_bound_of_a_source_that_is_gone() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, SyncMode};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;

    let root = std::path::absolute("/db")?;
    let sst = root.join("tables").join("0");
    for damaged in [false, true] {
        let (fs, mut bytes, _) = lone_table(&root, 0)?;
        if damaged {
            damage_row(&mut bytes, 300);
        }
        let tmp = super::repair_tmp_path(&sst);
        fs.open(&tmp, &FsOpenOptions::new().write(true).create_new(true))?
            .write_all(&bytes)?;
        crate::restrict_bound::write(&fs, &sst, None, 0, b"k0200", SyncMode::Normal)?;

        let config = || {
            Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_fs(fs.clone())
        };
        for manifest_lost_again in [false, true] {
            if manifest_lost_again {
                remove_manifest(&fs, &root)?;
            }
            let report = config().repair_with_salvage(true)?;
            let tree = config().open()?;
            let shown = (0..400u32)
                .map(|i| Ok(tree.get(format!("k{i:04}"), u64::MAX)?.map(|_| i)))
                .collect::<crate::Result<Vec<_>>>()?;
            let case = format!("damaged: {damaged}, again: {manifest_lost_again}: {report:?}");
            assert_eq!(shown.iter().flatten().min(), Some(&200), "{case}");
            assert_eq!(shown.iter().flatten().max(), Some(&399), "{case}");
        }
    }
    Ok(())
}

/// The replacement an earlier repair built does not carry the flush mark of
/// its source, and the floor that flush raised is recorded there alone once
/// the manifest is gone. Guards against a rebuilt tree that keeps the
/// replacement answering snapshots its source says were collected.
#[test]
fn repair_keeping_a_replacement_keeps_the_floor_its_source_records() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let sst = root.join("tables").join("0");
    let (fs, mut bytes, floor) = lone_table(&root, 1_000)?;
    assert!(floor > 0, "self-check: the flush collected history");
    let write_source = |bytes: &[u8]| -> crate::Result<()> {
        let options = FsOpenOptions::new().write(true).create(true).truncate(true);
        Ok(fs.open(&sst, &options)?.write_all(bytes)?)
    };

    // The earlier repair salvaged the source, which was damaged further since.
    damage_row(&mut bytes, 10);
    write_source(&bytes)?;
    let shared: Arc<dyn Fs> = Arc::new(fs.clone());
    crate::salvage::salvage_sst(&sst, super::repair_tmp_path(&sst), &shared)?;
    damage_row(&mut bytes, 200);
    write_source(&bytes)?;

    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::new(1_000),
            SequenceNumberCounter::default(),
        )
        .with_fs(fs.clone())
    };
    let report = config().repair_with_salvage(true)?;
    assert!(
        report.unknowable_losses.contains(&sst),
        "self-check: the replacement is the copy kept: {report:?}"
    );
    let tree = config().open()?;
    assert!(tree.get("k0200", u64::MAX)?.is_some(), "{report:?}");
    assert_eq!(tree.retention_floor(), floor, "{report:?}");
    Ok(())
}

/// A replacement of a restricted table may still hold rows below the bound that
/// its source lost since. No read reaches them. Guards against the replacement
/// winning by those rows over a source that yields more above the bound, whose
/// rows the swap would then destroy.
#[test]
fn repair_grades_a_replacement_by_the_rows_above_the_bound() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, SyncMode};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let sst = root.join("tables").join("0");
    let tmp = super::repair_tmp_path(&sst);
    let (fs, whole, _) = lone_table(&root, 0)?;
    let write_source = |damaged: &[u32]| -> crate::Result<()> {
        let mut bytes = whole.clone();
        for row in damaged {
            damage_row(&mut bytes, *row);
        }
        let options = FsOpenOptions::new().write(true).create(true).truncate(true);
        Ok(fs.open(&sst, &options)?.write_all(&bytes)?)
    };

    // The replacement lacks two blocks above the bound and none below it. The
    // source lacks one above it and most of those below.
    write_source(&[300, 390])?;
    let shared: Arc<dyn Fs> = Arc::new(fs.clone());
    crate::salvage::salvage_sst(&sst, tmp.clone(), &shared)?;
    write_source(&[5, 45, 85, 125, 165, 300])?;
    for path in [&sst, &tmp] {
        crate::restrict_bound::write(&fs, path, None, 0, b"k0200", SyncMode::Normal)?;
    }

    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fs.clone())
    };
    let report = config().repair_with_salvage(true)?;
    let tree = config().open()?;
    assert!(
        tree.get("k0390", u64::MAX)?.is_some(),
        "a row only the source still has is lost: {report:?}"
    );
    assert!(tree.get("k0300", u64::MAX)?.is_none(), "{report:?}");
    assert!(tree.get("k0100", u64::MAX)?.is_none(), "{report:?}");
    Ok(())
}

/// With resurrection on a table is shown whole whatever its bound, a kept
/// replacement and a salvaged source alike. Guards against counting an intact
/// replacement above the bound only, which hands the win to a source that
/// yields fewer rows, and against its bound outliving the swap.
#[test]
fn repair_with_resurrection_grades_a_whole_replacement_by_all_its_rows() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, SyncMode};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let root = std::path::absolute("/db")?;
    let sst = root.join("tables").join("0");
    let tmp = super::repair_tmp_path(&sst);
    let (fs, whole, _) = lone_table(&root, 0)?;
    let write_source = |damaged: &[u32]| -> crate::Result<()> {
        let mut bytes = whole.clone();
        for row in damaged {
            damage_row(&mut bytes, *row);
        }
        let options = FsOpenOptions::new().write(true).create(true).truncate(true);
        Ok(fs.open(&sst, &options)?.write_all(&bytes)?)
    };

    // The source lost a block below the bound since the replacement was built.
    write_source(&[300])?;
    let shared: Arc<dyn Fs> = Arc::new(fs.clone());
    crate::salvage::salvage_sst(&sst, tmp.clone(), &shared)?;
    write_source(&[45, 300])?;
    for path in [&sst, &tmp] {
        crate::restrict_bound::write(&fs, path, None, 0, b"k0200", SyncMode::Normal)?;
    }

    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fs.clone())
    };
    let report = config().repair_with_resurrection(true, true)?;
    let tree = config().open()?;
    for row in ["k0045", "k0100", "k0399"] {
        assert!(tree.get(row, u64::MAX)?.is_some(), "{row}: {report:?}");
    }
    assert!(tree.get("k0300", u64::MAX)?.is_none(), "{report:?}");
    drop(tree);
    for path in [&sst, &tmp] {
        assert!(
            !fs.exists(&crate::restrict_bound::sidecar_path(path))?,
            "a table shown whole keeps no bound: {report:?}"
        );
    }
    Ok(())
}

/// Grading a replacement writes salvaged copies of it and of its source to
/// read their rows. Guards against a read that fails leaving such a copy
/// behind: a retry writes others under new names, so on a full disk each
/// attempt would take more of it.
#[test]
fn a_failed_grading_of_a_replacement_leaves_no_salvaged_copy() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, FsOpenOptions, SyncMode};
    use crate::{Config, SequenceNumberCounter};
    use std::io::Write;

    let root = std::path::absolute("/db")?;
    let sst = root.join("tables").join("0");
    let tmp = super::repair_tmp_path(&sst);
    for op in [
        FaultOp::Open,
        FaultOp::Read,
        FaultOp::ReadAt,
        FaultOp::Metadata,
    ] {
        let mut whole_run = false;
        for skip in 0..500 {
            let (fs, bytes, _) = lone_table(&root, 0)?;
            // Both are damaged, so both are salvaged to be counted.
            for (path, row) in [(&sst, 300), (&tmp, 390)] {
                let mut bytes = bytes.clone();
                damage_row(&mut bytes, row);
                fs.open(path, &FsOpenOptions::new().write(true).create_new(true))?
                    .write_all(&bytes)?;
                crate::restrict_bound::write(&fs, path, None, 0, b"k0200", SyncMode::Normal)?;
            }
            let faulty = FaultFs::new(fs.clone());
            let injector = faulty.injector();
            injector.arm(
                FaultRule::new(op, Fault::Error(crate::io::ErrorKind::PermissionDenied))
                    .on_path("healtmp")
                    .skip(skip)
                    .once(),
            );
            let result = Config::new(
                &root,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_fs(faulty)
            .repair_with_salvage(true);
            // A repair can go on past a failure, so its success does not tell
            // that every operation was failed.
            whole_run = injector.exhausted_rules() == 0;
            let left: Vec<_> = fs
                .read_dir(&root.join("tables"))?
                .into_iter()
                .map(|entry| entry.file_name)
                .filter(|name| name.contains("healtmp"))
                .collect();
            assert!(
                left.is_empty(),
                "{op:?} {skip} left {left:?}: {:?}",
                result.err()
            );
            if whole_run {
                assert!(result.is_ok(), "{op:?}: nothing was failed: {result:?}");
                assert!(skip > 0, "self-check: {op:?} is used on a copy");
                break;
            }
        }
        assert!(whole_run, "self-check: every {op:?} was failed once");
    }
    Ok(())
}

/// A standard tree with data flushed and its manifest (version snapshots +
/// edit logs) removed — the manifest-loss fixture the progress / entry-point
/// tests below repair.
fn standard_tree_without_manifest(
    memfs: &std::sync::Arc<crate::fs::MemFs>,
    root: &std::path::Path,
) -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    {
        let crate::AnyTree::Standard(tree) = Config::new(
            root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .open()?
        else {
            panic!("expected a standard tree");
        };
        tree.insert(b"k", b"v", 1);
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&**memfs, root)?;
    Ok(())
}

/// A KEPT salvaged copy is a loss too: it dropped corrupt blocks, so within
/// its bounds a superseded value may now be served — yet nothing in
/// `unreadable_files` names it. Its entry must scope the SOURCE's coverage,
/// not the replacement's: salvage dropped the block that held the source's
/// last keys and highest seqno here, so the post-rewrite metadata would
/// exclude exactly the lost keys from `lost_coverage` (and cap the ceiling
/// below the truth), and the documented WAL reconciliation would skip them.
#[test]
fn lossy_salvage_contributes_the_source_coverage() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Several small blocks, ascending seqnos: the LAST block carries both the
    // highest keys and the highest seqno, so dropping it shrinks the
    // replacement's range AND ceiling below the source's.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Corrupt the LAST data block: salvage keeps the table minus it.
    let offsets: alloc::vec::Vec<u64> = recover_table(sst.clone(), &fs)?
        .data_block_handles()
        .filter_map(Result::ok)
        .map(|kh| *kh.as_ref().offset())
        .collect();
    let (Some(corrupt), true) = (offsets.last().copied(), offsets.len() > 2) else {
        panic!("need several blocks, got {offsets:?}");
    };
    let flip = usize::try_from(corrupt).unwrap_or(0) + 16;
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair_with_salvage(true)?;
    assert_eq!(report.salvaged, 1, "the table survives as a lossy copy");
    assert_eq!(report.recovered, 1, "the lossy copy joins the manifest");
    assert_eq!(report.unreadable, 0, "{:?}", report.unreadable_files);
    let [(path, lo, hi, bound)] = report.lost_coverage.as_slice() else {
        panic!(
            "the kept lossy copy must contribute a lost-coverage entry: {:?}",
            report.lost_coverage,
        );
    };
    assert_eq!(path, &sst, "the entry names the damaged source");
    assert!(
        lo.as_ref() <= b"k00000".as_slice() && hi.as_ref() >= b"k00063".as_slice(),
        "the entry scopes the SOURCE's key range, not the shrunken copy's: [{lo:?}, {hi:?}]",
    );
    assert_eq!(
        *bound,
        Some(64),
        "the ceiling is the SOURCE's highest seqno, not the copy's",
    );
    // The store has no manifest, the one unscopable loss beside the copy.
    assert_eq!(
        report.unknowable_losses,
        [dir.path().join(super::LOST_MANIFEST_ENTRY)],
    );
    Ok(())
}

/// A kept lossy salvage whose SOURCE metadata never parsed (whole-file
/// recovery failed before the coverage could be captured) cannot be scoped:
/// the replacement's own metadata only bounds what SURVIVED, not what was
/// lost. Such a copy must land in `unknowable_losses` and force the
/// full-history replay obligation.
#[test]
fn lossy_salvage_without_source_metadata_is_unknowable() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs};
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");

    {
        let build_fs: Arc<dyn Fs> = Arc::new(StdFs);
        let mut w = Writer::new(sst, 0, 0, Arc::clone(&build_fs))?.use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    // Fault the FIRST streaming read (the preliminary whole-file hash) with a
    // persistent error: whole-file recovery fails before any metadata is
    // captured, and block-salvage recovers the blocks it can read.
    let fault = FaultFs::new(StdFs);
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::Read, Fault::Error(crate::io::ErrorKind::Other))
            .on_path("tables")
            .once(),
    );

    let report = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true)?;
    injector.clear();
    assert_eq!(report.salvaged, 1, "the table survives as a salvaged copy");
    // No bound derived from survivors can scope what was lost: the copy is
    // listed beside the manifest the store was repaired without.
    assert_eq!(
        report.unknowable_losses,
        [
            dir.path().join("tables").join("0"),
            dir.path().join(super::LOST_MANIFEST_ENTRY),
        ],
        "a lossy copy without source metadata cannot be scoped: {report:?}",
    );
    Ok(())
}

/// An excluded table file whose metadata never parsed cannot be scoped at
/// all — neither key range nor seqno bound. It must surface in
/// `unknowable_losses` and force the FULL-HISTORY replay obligation, because
/// no bound can prove a retained record is unaffected.
#[test]
fn unparseable_exclusion_forces_full_history_replay() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;
    // A numeric-named file the scan must treat as a table, with nothing
    // parseable inside, under an id no file of the tree holds (the tables
    // folder keeps empty files under the ids of tables to come).
    {
        let mut file = memfs.open(
            &root.join("tables").join("999999"),
            &FsOpenOptions::new().write(true).create_new(true),
        )?;
        file.write_all(b"not a table at all")?;
    }

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .repair()?;
    assert_eq!(report.recovered, 1, "the healthy table is kept");
    assert_eq!(report.unreadable, 1, "{:?}", report.unreadable_files);
    // No bound can prove a retained record unaffected: the exclusion is
    // listed beside the manifest the store was repaired without.
    assert_eq!(
        report.unknowable_losses,
        [
            root.join("tables").join("999999"),
            root.join(super::LOST_MANIFEST_ENTRY),
        ],
        "the unparseable exclusion is recorded as unscopable: {report:?}",
    );
    Ok(())
}

/// A FOREIGN name in `tables/` (`notes.txt`) is not engine state: the repair
/// neither reads it nor reports it, and above all does not count it as an
/// unknowable LOSS, which would force the full-history replay obligation and
/// demand an unbounded WAL archive over a file that never held table data.
#[test]
fn a_foreign_name_is_neither_read_nor_reported_by_repair() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;
    {
        let mut file = memfs.open(
            &root.join("tables").join("notes.txt"),
            &FsOpenOptions::new().write(true).create_new(true),
        )?;
        file.write_all(b"operator scribbles, not a table")?;
    }

    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .repair()?;
    assert_eq!(report.recovered, 1, "the healthy table is kept");
    assert_eq!(
        report.unreadable, 0,
        "a name the engine does not own is not an unreadable ENGINE file: {:?}",
        report.unreadable_files,
    );
    assert!(
        memfs.exists(&root.join("tables").join("notes.txt"))?,
        "the operator's file survives the repair untouched",
    );
    // The lost manifest is the one unknowable loss: a foreign name held no
    // table data, so it is not one.
    assert_eq!(
        report.unknowable_losses,
        [root.join(super::LOST_MANIFEST_ENTRY)],
        "a foreign name held no table data — it is not a loss: {report:?}",
    );
    Ok(())
}

/// A transient read fault while probing the committed manifest must propagate
/// for a retry, not be read as "no manifest exists": the repair would then
/// rebuild from a directory scan, and with an unfinished compaction's inputs
/// and outputs both on disk the rebuilt L0 applies duplicate merge operands —
/// where the authoritative manifest would have named which files are live.
#[test]
fn repair_propagates_a_transient_manifest_probe_failure() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    // A HEALTHY store: data flushed, manifest committed.
    {
        let crate::AnyTree::Standard(tree) = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .open()?
        else {
            panic!("expected a standard tree");
        };
        tree.insert(b"k", b"v", 1);
        tree.flush_active_memtable(0)?;
    }
    let manifest_names: Vec<String> = memfs
        .read_dir(&root)?
        .into_iter()
        .filter(|e| e.file_name.starts_with('v') || e.file_name.starts_with("edits-"))
        .map(|e| e.file_name)
        .collect();

    // `WouldBlock`, not `Interrupted`: std's buffered reads transparently
    // retry EINTR, so a permanently armed Interrupted would spin forever.
    let fault = FaultFs::new((*memfs).clone());
    // Every read of the snapshot, by cursor or by position.
    for op in [FaultOp::Read, FaultOp::ReadAt] {
        fault.injector().arm(
            FaultRule::new(op, Fault::Error(ErrorKind::WouldBlock))
                .on_path(root.join("v").to_string_lossy()),
        );
    }
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind().is_transient()),
        "a transient probe fault must surface for a retry, not trigger a \
         manifest-loss rebuild: {:?}",
        result.map(|r| r.recovered),
    );

    // Nothing was rebuilt: the manifest generation is untouched.
    let after: Vec<String> = memfs
        .read_dir(&root)?
        .into_iter()
        .filter(|e| e.file_name.starts_with('v') || e.file_name.starts_with("edits-"))
        .map(|e| e.file_name)
        .collect();
    assert_eq!(
        manifest_names, after,
        "a rebuild would have written a fresh manifest generation",
    );
    Ok(())
}

/// An edit log that cannot be opened for a reason of its own, not of the
/// host, is one more damaged part of the manifest: the repair rebuilds from
/// the tables and says the manifest is lost, as it does for a log whose bytes
/// do not read. Guards against a repair that ends on the damage it is for.
#[test]
fn repair_rebuilds_a_store_whose_edit_log_does_not_open() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let memfs = MemFs::new();
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    {
        let tree = config().with_fs(memfs.clone()).open()?;
        tree.insert(b"k", b"v", 1);
        tree.flush_active_memtable(0)?;
        tree.persist_flushes()?;
    }

    let fault = FaultFs::new(memfs.clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Other))
            // The damaged manifest's own log, not the one the repair installs.
            .on_path(root.join("edits-0").to_string_lossy()),
    );
    let report = config().with_fs(fault).repair()?;
    assert_eq!(report.recovered, 1, "{report:?}");
    assert_eq!(
        report.unknowable_losses,
        [root.join("manifest")],
        "{report:?}"
    );

    let tree = config().with_fs(memfs).open()?;
    assert_eq!(tree.get(b"k", u64::MAX)?.as_deref(), Some(&b"v"[..]));
    Ok(())
}

/// A structurally valid recovered SST at the LAST table id must fail the
/// repair before its manifest commits: the next open seeds its id allocator
/// with `highest + 1`, which overflows — a panic in checked builds, a wrap
/// to an existing low id in release builds (a later flush then collides).
/// Mirrors the checked version-id and blob-id exhaustion paths.
#[test]
fn repair_rejects_an_exhausted_table_id_space() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join(u64::MAX.to_string());
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    {
        let mut w = Writer::new(sst, u64::MAX, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            b"v".to_vec(),
            1,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Unrecoverable)),
        "an exhausted table id space must fail the repair, not commit a \
         manifest the next open cannot allocate past: {:?}",
        result.map(|r| r.recovered),
    );
    Ok(())
}

/// The blob-file analogue of the table-id guard: a HEALTHY, still-referenced
/// blob file at the last id needs no salvage, so the fresh-id allocator's
/// exhaustion is never consulted — yet committing it into the rebuilt
/// manifest makes the next open seed its blob allocator with `max + 1`,
/// which panics with overflow in checked builds or wraps to an existing low
/// id and lets a later blob write collide with an unrelated file.
#[test]
fn repair_rejects_an_exhausted_blob_id_space() -> crate::Result<()> {
    use crate::coding::Encode;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, KvSeparationOptions, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let tables = root.join("tables");
    memfs.create_dir_all(&blobs)?;
    memfs.create_dir_all(&tables)?;

    // A healthy blob file occupying the LAST id (the engine's own allocator
    // cannot mint it, but a repair-published salvage chain or a foreign copy
    // can place one), plus an SST whose indirection references it.
    let blob_path = blobs.join(u64::MAX.to_string());
    let at = {
        let mut w = crate::vlog::blob_file::writer::Writer::new(&blob_path, u64::MAX, 0, &*fs_dyn)?;
        let at = w.write(b"k", 1, &[b'x'; 300])?;
        w.finish()?;
        at
    };
    let indirection = crate::blob_tree::handle::BlobIndirection {
        vhandle: crate::vlog::ValueHandle {
            blob_file_id: u64::MAX,
            frame: at.frame,
            index: at.index,
        },
        size: 300,
        stored: at.stored,
    };
    {
        let mut w = crate::table::Writer::new(tables.join("0"), 0, 0, Arc::clone(&fs_dyn))?;
        let (on_disk_bytes, block_bytes) = at.stored.split();
        w.link_blob_file(crate::table::writer::LinkedFile {
            blob_file_id: u64::MAX,
            len: 1,
            bytes: 300,
            on_disk_bytes,
            block_bytes,
            first_key: b"k".into(),
            last_key: b"k".into(),
        });
        w.write(InternalValue::from_components(
            b"k".to_vec(),
            indirection.encode_into_vec(),
            1,
            ValueType::Indirection,
        ))?;
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Unrecoverable)),
        "an exhausted blob id space must fail the repair, not commit a \
         manifest the next open cannot allocate past: {:?}",
        result.map(|r| r.recovered),
    );
    Ok(())
}

/// A `PermissionDenied` open is an ENVIRONMENTAL failure, not corruption: the
/// bytes on disk are intact and an operator fixes the ACL / ownership. It
/// must abort the repair for a retry — grading the healthy file unreadable
/// commits a manifest that excludes it and then removes it, turning a
/// recoverable configuration mistake into permanent data loss.
#[test]
fn repair_propagates_a_permission_denied_open() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    // An ACL mistake on the SST: every open of it fails with EACCES.
    let fault = FaultFs::new((*memfs).clone());
    let injector = fault.injector();
    injector.arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::PermissionDenied))
            .on_path(root.join("tables").join("0").to_string_lossy()),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind() == ErrorKind::PermissionDenied),
        "an access failure must abort the repair, never grade the file: {:?}",
        result.map(|r| (r.recovered, r.unreadable)),
    );

    // The operator fixes the ACL; the retry recovers the intact file.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .repair()?;
    assert_eq!(report.recovered, 1, "the intact table survives the mistake");
    Ok(())
}

/// Running out of file descriptors fails every open after the limit, whatever
/// the file holds. Graded unreadable, each of those intact tables would be
/// left out of the rebuilt manifest; the repair has to stop and say why.
#[test]
fn repair_propagates_an_exhausted_descriptor_table() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    // The manifest files of the tree and the bytes of every table.
    let tree_state = || -> crate::Result<Vec<(String, Vec<u8>)>> {
        use crate::fs::Fs;
        let mut state = Vec::new();
        for e in memfs.read_dir(&root)? {
            let manifest = e.file_name.starts_with("edits-")
                || e.file_name
                    .strip_prefix('v')
                    .is_some_and(|rest| rest.parse::<u64>().is_ok());
            if manifest {
                state.push((e.file_name, Vec::new()));
            }
        }
        for e in memfs.read_dir(&root.join("tables"))? {
            let file = memfs.open(&e.path, &crate::fs::FsOpenOptions::new().read(true))?;
            let len = crate::fs::FsFile::metadata(&*file)?.len;
            let bytes = crate::file::read_exact(&*file, 0, usize::try_from(len).unwrap_or(0))?;
            state.push((e.file_name, bytes.to_vec()));
        }
        state.sort();
        Ok(state)
    };
    let before = tree_state()?;

    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::TooManyOpenFiles))
            .on_path(root.join("tables").join("0").to_string_lossy()),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind() == ErrorKind::TooManyOpenFiles),
        "descriptor exhaustion must abort the repair, never grade the file: {:?}",
        result.map(|r| (r.recovered, r.unreadable)),
    );
    assert!(
        tree_state()? == before,
        "the aborted repair published no manifest and left every table as it was"
    );

    // With descriptors to spare, the retry recovers the intact file.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .repair()?;
    assert_eq!(
        report.recovered, 1,
        "the intact table survives the shortage"
    );
    Ok(())
}

/// A repair that aborts leaves none of the descriptors it cached behind: the
/// tables it held before the abort keep their files in the shared cache, and
/// left there, an abandoned temp could not be removed by the retry on a
/// backend that refuses to unlink an open file.
#[test]
fn an_aborted_repair_closes_the_descriptors_it_cached() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, DescriptorTable, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    {
        let tree = config().with_shared_fs(memfs.clone()).open()?;
        for table in 0..3u64 {
            tree.insert(format!("k{table}"), b"v", table);
            tree.flush_active_memtable(0)?;
        }
    }
    remove_manifest(&*memfs, &root)?;

    // The last table scanned cannot be opened, after the others were.
    let cache = Arc::new(DescriptorTable::new(16));
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::TooManyOpenFiles))
            .on_path(root.join("tables").join("2").to_string_lossy()),
    );
    let result = config()
        .with_fs(fault)
        .use_descriptor_table(Some(Arc::clone(&cache)))
        .repair();
    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind() == ErrorKind::TooManyOpenFiles),
        "the repair aborts: {:?}",
        result.map(|r| r.recovered),
    );
    assert_eq!(
        cache.len(),
        0,
        "every descriptor the repair cached is closed"
    );
    Ok(())
}

/// A salvage replacement write failing with ENOSPC must abort the repair:
/// the healthy SOURCE is not implicated by a full destination, and grading
/// it unsalvageable would commit a manifest without it and then remove it —
/// exactly the loss under the tight-space conditions this recovery targets.
#[test]
fn repair_propagates_a_full_destination_during_salvage() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};
    use crate::io::ErrorKind;
    use crate::table::Writer;
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let sst = tables.join("0");
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Several small blocks with ONE corrupt: verification routes the table
    // into salvage, whose replacement write is then starved of space.
    {
        let mut w = Writer::new(sst.clone(), 0, 0, Arc::clone(&fs))?.use_data_block_size(128);
        for i in 0..64u32 {
            w.write(InternalValue::from_components(
                format!("k{i:05}").into_bytes(),
                format!("v{i}").into_bytes(),
                1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the SST is non-empty");
    }
    let offsets: alloc::vec::Vec<u64> = recover_table(sst.clone(), &fs)?
        .data_block_handles()
        .filter_map(Result::ok)
        .map(|kh| *kh.as_ref().offset())
        .collect();
    let Some(corrupt) = offsets.get(1).copied() else {
        panic!("need several blocks, got {offsets:?}");
    };
    let flip = usize::try_from(corrupt).unwrap_or(0) + 16;
    let mut bytes = std::fs::read(&sst)?;
    if let Some(b) = bytes.get_mut(flip) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst, &bytes)?;

    let fault = FaultFs::new(StdFs);
    fault.injector().arm(
        FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::StorageFull)).on_path("repair-tmp"),
    );
    let result = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair_with_salvage(true);
    assert!(
        matches!(
            result,
            Err(crate::Error::SalvageOutput(ref e))
                if matches!(**e, crate::Error::Io(ref e) if e.kind() == ErrorKind::StorageFull)
        ),
        "a full destination must abort the repair, never grade the source: {:?}",
        result.map(|r| (r.recovered, r.unreadable)),
    );
    assert!(
        std::fs::metadata(&sst).is_ok(),
        "the damaged-but-salvageable source stays for the retry",
    );
    Ok(())
}

/// A network-filesystem timeout (`ETIMEDOUT` from NFS / FUSE) is a transport
/// failure, not evidence against the bytes on disk. It must abort the repair
/// for a retry — grading the file unreadable would commit a manifest that
/// excludes it and then remove it once the mount recovers.
#[test]
fn repair_propagates_a_network_timeout() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::TimedOut))
            .on_path(root.join("tables").join("0").to_string_lossy()),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind() == ErrorKind::TimedOut),
        "a transport timeout must abort the repair, never grade the file: {:?}",
        result.map(|r| (r.recovered, r.unreadable)),
    );
    Ok(())
}

/// The progress handle reports the phase and the byte totals of a live
/// repair: the totals come from an upfront listing with the same skips as the
/// scan, so a completed run has taken up exactly what it announced, and a
/// successful run ends in the `Done` phase.
#[test]
fn repair_publishes_phase_and_byte_progress() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{Config, RecoveryPhase, RecoveryProgress, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    let progress = Arc::new(RecoveryProgress::default());
    assert_eq!(progress.snapshot().phase, RecoveryPhase::Idle);

    Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_recovery_progress(Arc::clone(&progress))
    .repair()?;

    let snap = progress.snapshot();
    assert_eq!(
        snap.phase,
        RecoveryPhase::Done,
        "a successful run ends Done"
    );
    assert!(
        snap.bytes_total > 0,
        "the upfront listing published a total"
    );
    assert_eq!(
        snap.bytes_processed, snap.bytes_total,
        "a completed run took up exactly what it announced",
    );
    assert_eq!(snap.tables_recovered, 1, "the flushed SST was recovered");
    Ok(())
}

/// The byte-progress contract holds when the blob folder carries entries the
/// scan REJECTS early: a foreign (non-numeric) name and a crashed salvage
/// temp are both in the upfront `bytes_total` listing, so they must count as
/// processed when their arms dispose of them — or a successful repair ends
/// `Done` with `bytes_processed < bytes_total` and a percentage UI never
/// reaches 100%.
#[test]
fn repair_progress_reaches_the_total_past_rejected_blob_entries() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, RecoveryPhase, RecoveryProgress, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    for junk in ["not-a-blob-id", "7.salvage-tmp"] {
        let mut f = memfs.open(
            &blobs.join(junk),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(b"leftover bytes")?;
    }

    let progress = Arc::new(RecoveryProgress::default());
    Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(16),
    ))
    .with_recovery_progress(Arc::clone(&progress))
    .repair()?;

    let snap = progress.snapshot();
    assert_eq!(
        snap.phase,
        RecoveryPhase::Done,
        "a successful run ends Done"
    );
    assert!(
        snap.bytes_total > 0,
        "the upfront listing published a total"
    );
    assert_eq!(
        snap.bytes_processed, snap.bytes_total,
        "rejected blob entries count as processed when their arms dispose of \
         them — {} of {} leaves a percentage UI below 100%",
        snap.bytes_processed, snap.bytes_total,
    );
    Ok(())
}

/// Which filesystem event fires a [`HookFs`] hook.
enum HookOn {
    /// The first `open` of a path containing the needle — the deterministic
    /// stand-in for "a cancel arrives while a file is being processed" (the
    /// per-file boundary has already passed by the time the file is opened).
    Open,
    /// The first `rename` whose DESTINATION contains the needle — the moment
    /// a repair publishes a replacement under its final name.
    RenameTo,
}

/// An `Fs` that forwards to [`MemFs`] and fires a hook once, on the event
/// [`HookOn`] selects.
struct HookFs {
    inner: crate::fs::MemFs,
    on: HookOn,
    needle: String,
    fired: std::sync::atomic::AtomicBool,
    hook: Box<dyn Fn() + Send + Sync>,
}

impl HookFs {
    fn fire_once(&self) {
        if !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
            (self.hook)();
        }
    }
}

impl crate::fs::Fs for HookFs {
    fn open(
        &self,
        path: &std::path::Path,
        options: &crate::fs::FsOpenOptions,
    ) -> crate::io::Result<Box<dyn crate::fs::FsFile>> {
        if matches!(self.on, HookOn::Open) && path.to_string_lossy().contains(&self.needle) {
            self.fire_once();
        }
        self.inner.open(path, options)
    }
    fn remove_file(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.inner.remove_file(path)
    }
    fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> crate::io::Result<()> {
        if matches!(self.on, HookOn::RenameTo) && to.to_string_lossy().contains(&self.needle) {
            self.fire_once();
        }
        self.inner.rename(from, to)
    }
    fn create_dir_all(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.inner.create_dir_all(path)
    }
    fn remove_dir_all(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.inner.remove_dir_all(path)
    }
    fn sync_directory(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.inner.sync_directory(path)
    }
    fn read_dir(&self, path: &std::path::Path) -> crate::io::Result<Vec<crate::fs::FsDirEntry>> {
        self.inner.read_dir(path)
    }
    fn metadata(&self, path: &std::path::Path) -> crate::io::Result<crate::fs::FsMetadata> {
        self.inner.metadata(path)
    }
    fn exists(&self, path: &std::path::Path) -> crate::io::Result<bool> {
        self.inner.exists(path)
    }
    fn capabilities(&self, path: &std::path::Path) -> crate::fs::FsCapabilities {
        self.inner.capabilities(path)
    }
    // Defaulted trait methods MemFs overrides must forward too, or the
    // wrapper silently downgrades the backend (e.g. `extent_is_hole` answers
    // "cannot tell" and a punched blob classifies as damage).
    fn create_dir(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.inner.create_dir(path)
    }
    fn sync_directory_with(
        &self,
        path: &std::path::Path,
        mode: crate::fs::SyncMode,
    ) -> crate::io::Result<()> {
        self.inner.sync_directory_with(path, mode)
    }
    fn same_file(&self, a: &std::path::Path, b: &std::path::Path) -> crate::io::Result<bool> {
        self.inner.same_file(a, b)
    }
    fn hard_link(&self, src: &std::path::Path, dst: &std::path::Path) -> crate::io::Result<()> {
        self.inner.hard_link(src, dst)
    }
    fn backend_id(&self) -> Option<u64> {
        self.inner.backend_id()
    }
    fn volume_id(&self, path: &std::path::Path) -> Option<u64> {
        self.inner.volume_id(path)
    }
    fn punch_hole(&self, path: &std::path::Path, offset: u64, len: u64) -> crate::io::Result<()> {
        self.inner.punch_hole(path, offset, len)
    }
    fn truncate_file(&self, path: &std::path::Path) -> crate::io::Result<()> {
        self.inner.truncate_file(path)
    }
    fn hard_link_count(&self, path: &std::path::Path) -> crate::io::Result<u64> {
        self.inner.hard_link_count(path)
    }
    fn available_space(&self, path: &std::path::Path) -> crate::io::Result<u64> {
        self.inner.available_space(path)
    }
    fn allocated_size(&self, path: &std::path::Path) -> crate::io::Result<Option<u64>> {
        self.inner.allocated_size(path)
    }
    fn extent_is_hole(
        &self,
        path: &std::path::Path,
        offset: u64,
        len: u64,
    ) -> crate::io::Result<Option<bool>> {
        self.inner.extent_is_hole(path, offset, len)
    }
    fn extent_contains_hole(
        &self,
        path: &std::path::Path,
        offset: u64,
        len: u64,
    ) -> crate::io::Result<Option<bool>> {
        self.inner.extent_contains_hole(path, offset, len)
    }
}

/// A report handed out is still owed: a process that ends before the caller
/// acted on it gets it again. Only an acknowledgement of its id makes the
/// tree stop owing it, and one of another id changes nothing.
#[test]
fn a_report_stays_owed_until_its_id_is_acknowledged() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{AbstractTree, Config, RepairPolicy, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };

    let (tree, first) = config().open_or_repair(RepairPolicy::default())?;
    let first = first.ok_or(crate::Error::Unrecoverable)?;
    // The process ends before the caller acted on the report.
    drop(tree);

    let (tree, again) = config().open_or_repair(RepairPolicy::default())?;
    assert_eq!(
        again.map(|again| again.id),
        Some(first.id),
        "handed out again"
    );
    assert!(
        !tree.acknowledge_repair_report(first.id.wrapping_add(1))?,
        "another id changes nothing"
    );
    assert!(tree.acknowledge_repair_report(first.id)?);
    drop(tree);

    let (_tree, after) = config().open_or_repair(RepairPolicy::default())?;
    assert!(after.is_none(), "an acknowledged report is not handed out");
    Ok(())
}

/// A cancel that lands while the LAST file is being processed must still
/// abort the repair: per-file boundaries only run before a file starts, so
/// without a final boundary before the commit the request would be silently
/// outrun and the repair would return success.
#[test]
fn repair_cancel_during_the_final_file_still_aborts_before_commit() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{Config, RecoveryProgress, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    let progress = Arc::new(RecoveryProgress::default());
    // The cancel fires when the single SST is OPENED — after its per-file
    // boundary, during its processing.
    let hook_progress = Arc::clone(&progress);
    let fs = HookFs {
        inner: (*memfs).clone(),
        on: HookOn::Open,
        needle: "tables".into(),
        fired: std::sync::atomic::AtomicBool::new(false),
        hook: Box::new(move || hook_progress.request_cancel()),
    };

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fs)
    .with_recovery_progress(Arc::clone(&progress))
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Cancelled)),
        "a cancel during the final file must abort before the commit: {:?}",
        result.map(|r| r.recovered),
    );

    // Nothing was committed: a retry with a fresh handle rebuilds normally.
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .repair()?;
    assert_eq!(report.recovered, 1);
    Ok(())
}

/// A cancelled run must not leave behind the blob replacement it already
/// PUBLISHED under a fresh id: unlike the read-only table scan, a successful
/// blob salvage renames its copy to a normal numeric name before the commit,
/// and an orphan left by the abort would force the retry to build yet
/// another replacement beside it — under tight disk space exactly the
/// sequence that fails.
#[test]
fn repair_cancel_removes_published_blob_replacements() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{Config, KvSeparationOptions, RecoveryProgress, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    // The cancel fires the moment the salvaged replacement is PUBLISHED
    // (renamed onto its fresh id `1`) — after the blob's own file boundary.
    let progress = Arc::new(RecoveryProgress::default());
    let hook_progress = Arc::clone(&progress);
    let replacement = blobs.join("1");
    let fs = HookFs {
        inner: (*memfs).clone(),
        on: HookOn::RenameTo,
        needle: replacement.to_string_lossy().into_owned(),
        fired: std::sync::atomic::AtomicBool::new(false),
        hook: Box::new(move || hook_progress.request_cancel()),
    };

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fs)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .with_recovery_progress(Arc::clone(&progress))
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Cancelled)),
        "the cancel lands before the commit and must abort: {:?}",
        result.map(|r| r.recovered),
    );
    assert!(
        !memfs.exists(&replacement)?,
        "the published replacement must be removed by the abort — an orphan \
         here makes the retry build a second copy beside it",
    );
    assert!(
        memfs.exists(&blobs.join("0"))?,
        "the damaged original stays for the retry to re-salvage",
    );
    Ok(())
}

/// A pre-commit ERROR after a blob replacement was already published must
/// remove it exactly like a cancellation does: the manifest never adopted
/// the fresh-id file, and an orphan left behind makes the retry salvage the
/// original AGAIN beside it — under the tight disk space this recovery
/// targets, exactly the extra copy that fails with ENOSPC.
#[test]
fn repair_error_removes_published_blob_replacements() -> crate::Result<()> {
    assert_repair_error_removes_published_blob_replacements(false)
}

/// The same abort on a backend that refuses to remove a file with an open
/// handle: the replacement's descriptor the repair cached must be released
/// before the abort removes it, or the removal fails and leaves the orphan.
#[test]
fn repair_error_releases_cached_descriptors_before_removing_replacements() -> crate::Result<()> {
    assert_repair_error_removes_published_blob_replacements(true)
}

#[expect(clippy::expect_used, reason = "test code")]
fn assert_repair_error_removes_published_blob_replacements(
    refuse_open_removal: bool,
) -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    // TWO blob files: 0 (damaged below) and 1 (healthy, scanned after 0's
    // replacement is published under the fresh id 2).
    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(
                format!("k{i:04}").as_bytes(),
                alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64],
                u64::from(i),
            );
        }
        tree.flush_active_memtable(0)?;
        for i in 0..8u32 {
            tree.insert(
                format!("m{i:04}").as_bytes(),
                alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64],
                u64::from(i) + 8,
            );
        }
        tree.flush_active_memtable(0)?;
    }
    remove_manifest(&*memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    // The TRANSIENT fault fires on the first read of the healthy blob 1 —
    // strictly after blob 0's replacement was published under id 2.
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Read, Fault::Error(ErrorKind::WouldBlock))
            .on_path(blobs.join("1").to_string_lossy()),
    );
    if refuse_open_removal {
        fault.injector().refuse_removing_open_files();
    }
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(Some(
        KvSeparationOptions::default().separation_threshold(16),
    ))
    .repair();
    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind().is_transient()),
        "the transient failure propagates for a retry: {:?}",
        result.map(|r| r.recovered),
    );
    assert!(
        !memfs.exists(&blobs.join("2"))?,
        "the published replacement must be removed by the abort — an orphan \
         here makes the retry build a second copy beside it",
    );
    assert!(
        memfs.exists(&blobs.join("0"))? && memfs.exists(&blobs.join("1"))?,
        "the originals stay untouched for the retry",
    );
    Ok(())
}

/// A cancel requested through the progress handle aborts the repair with the
/// dedicated error BEFORE anything is committed — the scan is read-only, so
/// the directory is left exactly as a retry (with a fresh handle) expects.
#[test]
fn repair_cancel_aborts_before_commit_and_a_retry_succeeds() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{Config, RecoveryProgress, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    let config = |memfs: &Arc<MemFs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };

    let progress = Arc::new(RecoveryProgress::default());
    progress.request_cancel();
    let result = config(&memfs)
        .with_recovery_progress(Arc::clone(&progress))
        .repair();
    assert!(
        matches!(result, Err(crate::Error::Cancelled)),
        "a requested cancel must surface as the dedicated error: {result:?}",
    );

    // Nothing was committed: the retry re-derives the same rebuild.
    let report = config(&memfs).repair()?;
    assert_eq!(
        report.recovered, 1,
        "the retry rebuilds from untouched bytes"
    );
    Ok(())
}

/// `open_or_repair` is the one-call recovery entry point: a healthy store
/// opens with no report, a structurally broken one is repaired per the policy
/// and opened, and the report carries the WAL replay obligation.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn open_or_repair_repairs_a_structural_failure_only() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{AbstractTree, Config, RepairPolicy, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;

    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };

    // Broken manifest: repaired per the policy, then opened.
    let (tree, repaired) = config().open_or_repair(RepairPolicy::default().salvage(true))?;
    let report = repaired.expect("a manifest-loss open only succeeds after a repair");
    assert_eq!(report.recovered, 1);
    assert_eq!(
        report.wal_replay_scope(),
        super::WalReplayScope::FullHistory,
        "without the manifest nothing says what else the store held",
    );
    assert_eq!(
        tree.get(b"k", u64::MAX)?.as_deref(),
        Some(b"v".as_ref()),
        "the repaired tree serves the flushed write",
    );
    assert!(tree.acknowledge_repair_report(report.id)?);
    drop(tree);

    // Healthy store, its report acknowledged: no repair, no report.
    let (tree, repaired) = config().open_or_repair(RepairPolicy::default())?;
    assert!(repaired.is_none(), "a healthy open must not repair");
    assert_eq!(tree.get(b"k", u64::MAX)?.as_deref(), Some(b"v".as_ref()));
    Ok(())
}

/// The report an owing tree's tests hand it: one lost range of `root`.
fn an_owed_report(root: &std::path::Path) -> super::RepairReport {
    super::RepairReport {
        recovered: 1,
        salvaged: 1,
        unreadable: 0,
        unreadable_files: Vec::new(),
        excluded_files: Vec::new(),
        lost_coverage: vec![(
            root.join("tables").join("3"),
            crate::UserKey::from(&b"a"[..]),
            crate::UserKey::from(&b"m"[..]),
            Some(42),
        )],
        unknowable_losses: Vec::new(),
        blob_files_salvaged: Vec::new(),
        damaged_dictionaries: Vec::new(),
        method: super::REPAIR_METHOD,
        warnings: Vec::new(),
        id: 5,
        includes: Vec::new(),
    }
}

/// Installs the tree `config` opens as a snapshot that owes `report`, as a
/// repair whose report never reached its caller leaves one.
fn owe_report(config: crate::Config, report: &super::RepairReport) -> crate::Result<()> {
    use crate::AbstractTree;
    let path = config.path.clone();
    let fs = config.fs.clone();
    let version = config.open()?.current_version();
    let owing = version
        .without_repair_report()
        .with_repair_report(Some(std::sync::Arc::from(super::report_marker::encode(
            report,
        ))));
    crate::version::persist_version(
        &path,
        &owing,
        crate::comparator::default_comparator().name(),
        &*fs,
        std::sync::Arc::default(),
        None,
        crate::fs::SyncMode::Normal,
        0,
    )
}

/// A compaction after the repair, or a repair by a release that did not count
/// the floor in, leaves an owed report with a bound below the tree's floor.
/// Up to the floor a delete may be gone together with the put below it, so a
/// replay scoped by the old bound would bring the put back: the report is
/// handed out with its bound raised to the floor, and under the same id.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn an_owed_report_below_the_floor_is_handed_out_up_to_the_floor() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{AbstractTree, Config, RepairPolicy, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::new(1_000),
            SequenceNumberCounter::new(1_000),
        )
        .with_shared_fs(memfs.clone())
    };
    {
        let tree = config().open()?;
        tree.insert(b"k", b"old", 60);
        tree.insert(b"k", b"new", 70);
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, 100)?;
    }
    let mut owed = an_owed_report(&root);
    let mut unbounded = owed.lost_coverage.clone();
    for (_, _, _, bound) in &mut unbounded {
        *bound = None;
    }
    owed.lost_coverage.extend(unbounded);
    owe_report(config(), &owed)?;

    let (tree, report) = config().open_or_repair(RepairPolicy::default())?;
    let report = report.expect("the tree owes the report");
    let floor = tree.retention_floor();
    assert!(floor > 42, "self-check: the floor passed the bound");
    let bounds: Vec<_> = report
        .lost_coverage
        .iter()
        .map(|(_, _, _, bound)| *bound)
        .collect();
    assert_eq!(bounds, [Some(floor), None]);
    assert_eq!(report.id, owed.id, "the same report, under its id");
    Ok(())
}

/// A checkpoint of a tree that still owes a repair's report (an ordinary open
/// keeps it for the next repairing open) holds the repaired data, so it owes
/// the report too: opening the checkpoint with `open_or_repair` hands it out.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_checkpoint_carries_the_report_its_tree_still_owes() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{AbstractTree, Config, RepairPolicy, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let target = std::path::absolute("/checkpoint")?;
    let config = |path: &std::path::Path| {
        Config::new(
            path,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    {
        let tree = config(&root).open()?;
        tree.insert(b"k", b"v", 0);
        tree.flush_active_memtable(0)?;
    }
    let owed = an_owed_report(&root);
    owe_report(config(&root), &owed)?;

    let tree = config(&root).open()?;
    tree.create_checkpoint(&target)?;
    drop(tree);

    let (checkpoint, report) = config(&target).open_or_repair(RepairPolicy::default())?;
    let report = report.expect("the checkpoint owes the report");
    assert_eq!(report.lost_coverage, owed.lost_coverage);
    assert_eq!(report.id, owed.id, "the same report, under its id");
    assert_eq!(
        checkpoint.get(b"k", u64::MAX)?.as_deref(),
        Some(b"v".as_ref())
    );
    Ok(())
}

/// A tree restored from a pin of a tree that still owes a repair's report
/// holds that repair's data, so it owes the report too: the pin's layout
/// carries it, and a repairing open of the restored tree hands it out.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_pinned_restore_carries_the_report_its_tree_still_owes() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{AbstractTree, Config, RepairPolicy, SequenceNumberCounter};
    use std::io::{Read, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let target = std::path::absolute("/restored")?;
    let config = |path: &std::path::Path| {
        Config::new(
            path,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    {
        let tree = config(&root).open()?;
        tree.insert(b"k", b"v", 0);
        tree.flush_active_memtable(0)?;
    }
    let owed = an_owed_report(&root);
    owe_report(config(&root), &owed)?;

    let tree = config(&root).open()?;
    let pin = tree.pin();
    memfs.create_dir_all(&target.join("tables"))?;
    for table in pin.tables() {
        let mut bytes = Vec::new();
        table.open()?.read_to_end(&mut bytes)?;
        memfs
            .open(
                &target.join("tables").join(table.id().to_string()),
                &FsOpenOptions::new().write(true).create_new(true),
            )?
            .write_all(&bytes)?;
    }
    let layout = pin.layout()?;
    drop(config(&target).restore_pinned(
        &layout,
        pin.memtable_entries(),
        pin.memtable_range_tombstones(),
    )?);
    drop(pin);
    drop(tree);

    let (restored, report) = config(&target).open_or_repair(RepairPolicy::default())?;
    let report = report.expect("the restored tree owes the report");
    assert_eq!(report.lost_coverage, owed.lost_coverage);
    assert_eq!(
        restored.get(b"k", u64::MAX)?.as_deref(),
        Some(b"v".as_ref())
    );
    Ok(())
}

/// A snapshot whose table of contents lists an owed report that no longer
/// reads back still owes a replay: the repair cannot say what the earlier
/// one lost, so its report leaves that loss unscoped instead of dropping it.
#[test]
fn an_owed_report_that_does_not_read_back_leaves_the_loss_unscoped() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::io::{Read, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    owe_report(config(), &an_owed_report(&root))?;

    let id = crate::version::recovery::installed_snapshot(&root, &*memfs)?
        .ok_or(crate::Error::Unrecoverable)?;
    let snapshot = root.join(format!("v{id}"));
    let mut bytes = Vec::new();
    memfs
        .open(&snapshot, &FsOpenOptions::new().read(true))?
        .read_to_end(&mut bytes)?;
    let at = bytes
        .windows(8)
        .position(|window| window == b"LSMRPRT1")
        .ok_or(crate::Error::Unrecoverable)?;
    if let Some(byte) = bytes.get_mut(at + 9) {
        *byte ^= 0xFF;
    }
    memfs
        .open(&snapshot, &FsOpenOptions::new().write(true).truncate(true))?
        .write_all(&bytes)?;

    let report = config().repair()?;
    assert_eq!(
        report.wal_replay_scope(),
        crate::WalReplayScope::FullHistory,
        "{report:?}"
    );
    Ok(())
}

/// A snapshot too damaged to say whether it owes a report may owe one: the
/// repair over it reports that replay as unscoped rather than dropping it.
#[test]
fn a_snapshot_that_cannot_say_what_it_owes_leaves_the_loss_unscoped() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
    };
    owe_report(config(), &an_owed_report(&root))?;

    let id = crate::version::recovery::installed_snapshot(&root, &*memfs)?
        .ok_or(crate::Error::Unrecoverable)?;
    let snapshot = root.join(format!("v{id}"));
    let len =
        usize::try_from(memfs.metadata(&snapshot)?.len).map_err(|_| crate::Error::Unrecoverable)?;
    memfs
        .open(&snapshot, &FsOpenOptions::new().write(true).truncate(true))?
        .write_all(&alloc::vec![0xA5; len])?;

    let report = config().repair()?;
    assert_eq!(
        report.wal_replay_scope(),
        crate::WalReplayScope::FullHistory,
        "{report:?}"
    );
    Ok(())
}

/// The report a tree owes survives its rotations, which write the version
/// that owes it as a snapshot of its own: a repairing open after several
/// still hands it out, until it is acknowledged.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn an_owed_report_survives_the_rotations_of_its_tree() -> crate::Result<()> {
    use crate::fs::MemFs;
    use crate::{AbstractTree, Config, RepairPolicy, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .manifest_log_rotate_bytes(0)
    };
    let owed = an_owed_report(&root);
    owe_report(config(), &owed)?;
    {
        let tree = config().open()?;
        for seqno in 0..3 {
            tree.insert(b"k", b"v", seqno);
            tree.flush_active_memtable(0)?;
        }
    }

    let (tree, report) = config().open_or_repair(RepairPolicy::default())?;
    let report = report.expect("the tree still owes the report");
    assert_eq!(report.lost_coverage, owed.lost_coverage);
    assert!(tree.acknowledge_repair_report(report.id)?);
    drop(tree);
    let (_tree, again) = config().open_or_repair(RepairPolicy::default())?;
    assert!(again.is_none(), "acknowledged");
    Ok(())
}

/// A TRANSIENT I/O failure is returned for a retry, never "repaired": a
/// repair would rebuild the manifest around files a healthy retry could still
/// read. Proven by the manifest generation staying untouched.
#[test]
fn open_or_repair_propagates_transient_io_without_repairing() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, RepairPolicy, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;
    // Re-establish a valid manifest so only the injected fault stands in the
    // open's way.
    Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .repair()?;
    let manifest_names: Vec<String> = memfs
        .read_dir(&root)?
        .into_iter()
        .filter(|e| e.file_name.starts_with('v'))
        .map(|e| e.file_name)
        .collect();

    let fault = FaultFs::new((*memfs).clone());
    // Every read of the snapshot, by cursor or by position.
    for op in [FaultOp::Read, FaultOp::ReadAt] {
        fault.injector().arm(
            FaultRule::new(op, Fault::Error(ErrorKind::WouldBlock))
                .on_path(root.join("v").to_string_lossy()),
        );
    }
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .open_or_repair(RepairPolicy::default().salvage(true));
    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind().is_transient()),
        "a transient hiccup must propagate for a retry: {:?}",
        result.map(|_| "opened"),
    );

    // No repair ran: the manifest generation is untouched.
    let after: Vec<String> = memfs
        .read_dir(&root)?
        .into_iter()
        .filter(|e| e.file_name.starts_with('v'))
        .map(|e| e.file_name)
        .collect();
    assert_eq!(
        manifest_names, after,
        "repairing a transient failure would have rewritten the manifest",
    );
    Ok(())
}

/// An UNSUPPORTED format version is not structural corruption: an earlier (or
/// future) database has no live decoder here and needs offline conversion or
/// a matching binary. Treating `InvalidVersion` as repairable would run the
/// current-format pipeline over it — every table is rejected during the scan
/// and a fresh manifest is committed around nothing, destroying the store.
#[test]
fn open_or_repair_propagates_an_unsupported_format_version() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions, MemFs};
    use crate::{Config, RepairPolicy, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    standard_tree_without_manifest(&memfs, &root)?;
    // Re-establish a valid manifest, then plant the V1 marker file the open's
    // format gate rejects before it reads anything else.
    Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .repair()?;
    {
        let mut file = memfs.open(
            &root.join("version"),
            &FsOpenOptions::new().write(true).create_new(true),
        )?;
        file.write_all(b"1")?;
    }
    let manifest_names: Vec<String> = memfs
        .read_dir(&root)?
        .into_iter()
        .filter(|e| e.file_name.starts_with('v') && e.file_name != "version")
        .map(|e| e.file_name)
        .collect();

    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs.clone())
    .open_or_repair(RepairPolicy::default().salvage(true));
    assert!(
        matches!(result, Err(crate::Error::InvalidVersion(_))),
        "an unsupported format is refused, never rebuilt destructively: {:?}",
        result.map(|_| "opened"),
    );

    // No repair ran: the manifest generation is untouched.
    let after: Vec<String> = memfs
        .read_dir(&root)?
        .into_iter()
        .filter(|e| e.file_name.starts_with('v') && e.file_name != "version")
        .map(|e| e.file_name)
        .collect();
    assert_eq!(
        manifest_names, after,
        "repairing an unsupported format would have rewritten the manifest",
    );
    Ok(())
}

/// Manifest-loss repair orders L0 by the persisted recency key, not by raw
/// table id. A compaction output's id is allocated when the compaction starts
/// writing, while a newer flush with a LOWER id can install first (and an
/// intra-L0 output is appended at the BACK of L0 regardless of its id), so id
/// order would put the output's OLDER content in front — and a read at a
/// caller-chosen tied seqno would serve the superseded value.
#[test]
fn repair_orders_l0_by_recency_key_not_table_id() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);

    // Table 2: a flush — the NEWER write of `k` at the tied seqno.
    {
        let mut w = Writer::new(tables.join("2"), 2, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k",
            b"new",
            10,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the flush table is non-empty");
    }
    // Table 5: an intra-L0 compaction output of OLDER flushes (recency 1),
    // carrying the superseded write of `k` at the same caller-chosen seqno.
    {
        let mut w = Writer::new(tables.join("5"), 5, 0, Arc::clone(&fs))?.use_recency(1);
        w.write(InternalValue::from_components(
            b"k",
            b"old",
            10,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the output table is non-empty");
    }

    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    config().repair()?;

    let crate::AnyTree::Standard(tree) = config().open()? else {
        panic!("expected a standard tree");
    };
    assert_eq!(
        tree.get(b"k", u64::MAX)?.as_deref(),
        Some(b"new".as_ref()),
        "the flush's newer write must shadow the compaction output's superseded \
         one, exactly as the live tree ordered them",
    );
    Ok(())
}

/// Two overlapping tables holding one key at one caller-chosen seqno are
/// ordered by their recency keys, which every table carries, so the repair
/// rebuilds the order the live tree kept and reports nothing to replay.
#[test]
fn repair_orders_tied_overlapping_tables_by_their_recency_keys() -> crate::Result<()> {
    use crate::table::Writer;
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let dir = tempfile::tempdir()?;
    let tables = dir.path().join("tables");
    std::fs::create_dir_all(&tables)?;
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(StdFs);
    for (id, payload) in [(0u64, b"old".as_slice()), (1u64, b"new".as_slice())] {
        let mut w = Writer::new(tables.join(id.to_string()), id, 0, Arc::clone(&fs))?;
        w.write(InternalValue::from_components(
            b"k5".to_vec(),
            payload.to_vec(),
            7,
            ValueType::Value,
        ))?;
        assert!(w.finish()?.is_some(), "the table is non-empty");
    }

    let config = || {
        Config::new(
            dir.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    let report = config().repair()?;
    assert_eq!(report.recovered, 2, "both tables are recovered");
    // An order the recency keys settle loses nothing; the one loss is the
    // manifest the store was repaired without.
    assert!(
        report.lost_coverage.is_empty(),
        "an order the recency keys settle loses nothing: {report:?}",
    );
    assert_eq!(
        report.unknowable_losses,
        [dir.path().join(super::LOST_MANIFEST_ENTRY)],
        "an order the recency keys settle loses nothing: {report:?}",
    );
    let crate::AnyTree::Standard(tree) = config().open()? else {
        panic!("expected a standard tree");
    };
    assert_eq!(
        tree.get(b"k5", u64::MAX)?.as_deref(),
        Some(b"new".as_ref()),
        "the table with the higher recency key wins the tie",
    );
    Ok(())
}

/// A flush persists the recency key it takes from the id counter once its
/// file is claimed (its file's own id when the file is made for it), as every
/// table carries one: the manifest records the same key, and a later flush's
/// is above it whatever ids their pooled files had.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn flush_persists_the_recency_it_takes_when_it_starts() -> crate::Result<()> {
    use crate::{AbstractTree, Config, SequenceNumberCounter};

    let dir = tempfile::tempdir()?;
    let crate::AnyTree::Standard(tree) = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?
    else {
        panic!("expected a standard tree");
    };
    let mut recencies = Vec::new();
    for (flush, (seqno, key)) in [(0u64, b"a"), (1, b"b")].into_iter().enumerate() {
        tree.insert(key, b"v", seqno);
        tree.flush_active_memtable(0)?;
        let version = tree.current_version();
        let table = version
            .iter_tables()
            .max_by_key(|table| table.l0_recency())
            .expect("a flushed table");
        assert_eq!(
            table.metadata.recency,
            table.l0_recency(),
            "the table and the manifest record one recency",
        );
        // A file made for its table carries an id taken as the flush starts,
        // which serves: on Windows, which syncs no folder and so keeps no
        // pool, and for the first flush of a fresh tree, which finds the pool
        // dry and leaves the refill to run off its thread. The next flush
        // waits for that refill and takes a pooled file.
        if cfg!(windows) || flush == 0 {
            assert_eq!(table.metadata.recency, table.id(), "the file's own id");
        } else {
            assert!(
                table.metadata.recency > table.id(),
                "taken after the table's pooled file was claimed",
            );
        }
        recencies.push(table.metadata.recency);
    }
    assert!(
        recencies.is_sorted_by(|a, b| a < b),
        "{recencies:?} increase"
    );
    Ok(())
}

/// The counterpart committed case: a repair that dies AFTER `persist_version`
/// but before the swap leaves a temp the committed manifest DOES describe (its
/// entry carries the replacement's digest). The next open must finish that
/// swap, not discard the only copy of what the manifest names.
#[cfg(feature = "lz4")]
#[test]
fn open_finishes_a_committed_repair_swap() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db")?;
    blob_tree_without_manifest(&memfs, &root)?;
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    punch_and_corrupt_blob(&memfs, &blobs.join("0"))?;

    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(fs)
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };

    // The blob rewrite publishes the referencing table's replacement at
    // `{id}.repair-tmp` and swaps it only after the commit; failing the swap's
    // rename persistently is the post-commit crash. Rename faults match the
    // DESTINATION path — the table's own name, spelled with the platform's
    // separators (a literal "tables/0" would never match on Windows).
    let swap_dest = root.join("tables").join("0");
    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(FaultOp::Rename, Fault::Error(ErrorKind::PermissionDenied))
            .on_path(swap_dest.to_string_lossy().into_owned()),
    );
    assert!(
        config(Arc::new(fault)).repair().is_err(),
        "a swap the filesystem refuses must fail the repair after its commit",
    );
    let tmp = super::repair_tmp_path(&root.join("tables").join("0"));
    assert!(
        memfs.exists(&tmp)?,
        "the committed replacement is still at its temp name",
    );

    // The open resolves it from the committed manifest alone: the entry's
    // digest matches the temp, so the swap is finished, not discarded.
    let tree = config(memfs.clone()).open()?;
    assert!(
        !memfs.exists(&tmp)?,
        "the pending swap is finished by the open",
    );
    // Records 0-1 are punched and the last is corrupt, so a mid-range key is
    // a guaranteed survivor of the salvage.
    assert!(
        tree.get(b"k0004", u64::MAX)?.is_some(),
        "the salvaged content the manifest describes is served",
    );
    Ok(())
}

/// A tight-space-punched table has a legitimate hole in its data prefix, and
/// the block walk knows to start past it — but only on a view that carries the
/// restriction. The duplicate verifier recovers the copy UNRESTRICTED, so its
/// walk began at offset 0, read the reclaimed prefix as corruption, and filed a
/// perfectly healthy duplicate in the corruption channel.
#[test]
fn a_restricted_routed_duplicate_is_not_read_as_corrupt() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_restricted_dup")?;
    let cold = std::path::absolute("/cold_restricted_dup")?;
    let tables = root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    let bound = b"key000100".to_vec();
    // Two byte-identical copies of one id, each punched at the same offset and
    // each carrying the sidecar that records the bound. This is what a routed
    // tree looks like after a tight-space compaction plus a failed cleanup.
    for dir in [&tables, &cold_tables] {
        let path = dir.join("0");
        {
            let mut w = crate::table::Writer::new(path.clone(), 0, 0, Arc::clone(&fs_dyn))?
                .use_data_block_size(128);
            for i in 0..200u32 {
                w.write(InternalValue::from_components(
                    format!("key{i:06}").into_bytes(),
                    vec![0xABu8; 64],
                    u64::from(i) + 1,
                    ValueType::Value,
                ))?;
            }
            assert!(w.finish()?.is_some(), "the table is non-empty");
        }
        // Punch the consumed prefix exactly where the bound falls, so the
        // zeroed region is the real reclaimed geometry rather than a guess.
        let probe_config = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        );
        let table = crate::table::Table::recover(super::repair_recover_params(
            &probe_config,
            path.clone(),
            crate::Checksum::from_raw(super::compute_table_checksum(&*fs_dyn, &path)?),
            0,
            Arc::clone(&fs_dyn),
            None,
        ))?;
        let offset = table.punch_offset_for(&bound)?;
        drop(table);
        memfs.punch_hole(&path, 0, offset)?;
        crate::restrict_bound::write(
            &*fs_dyn,
            &path,
            None,
            0,
            &bound,
            crate::fs::SyncMode::Normal,
        )?;
    }

    let route_fs: Arc<dyn Fs> = memfs.clone();
    let report = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(memfs)
    .level_routes(vec![LevelRoute {
        levels: 0..2,
        path: cold,
        fs: route_fs,
    }])
    .repair()?;

    assert_eq!(report.recovered, 1, "one copy is retained: {report:?}");
    assert_eq!(
        report.unreadable, 0,
        "the duplicate's punched prefix is its restriction, not damage: {report:?}",
    );
    assert!(
        report
            .excluded_files
            .iter()
            .any(|(_, reason)| reason.contains("duplicate")),
        "it is a healthy exclusion: {report:?}",
    );
    Ok(())
}

/// Candidates are sorted canonical-first, so a DAMAGED `blobs/0` is visited
/// before an intact `blobs/00` of the same id. Salvaging the leader records a
/// LOSSY replacement as the incumbent, and the whole copy that follows is then
/// discarded as a redundant duplicate — the repair commits a partial rewrite of
/// data that was available in full. An intact copy must win over a salvage.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn an_intact_blob_duplicate_wins_over_a_salvage_of_the_canonical_copy() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_blob_intact_dup")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64];
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };

    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let canonical = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    // The INTACT copy under the alternate spelling of its own id.
    let intact = blobs.join("00");
    {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(&canonical, &crate::fs::FsOpenOptions::new().read(true))?,
            &mut bytes,
        )?;
        let mut f = memfs.open(
            &intact,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(&bytes)?;
    }
    // Damage the LAST frame of the canonical copy: salvageable, but lossy.
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&canonical, &*fs_dyn, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(entries.len(), 8, "eight separated values");
    let flip_at = entries.last().expect("last frame").frame_end - 8;
    {
        let mut file = memfs.open(
            &canonical,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    let report = config().repair()?;
    assert_eq!(
        report.blob_files_salvaged.len(),
        0,
        "an intact copy of the id exists, so nothing needs salvaging: {report:?}",
    );

    // The proof that no record was dropped: every key still reads its value.
    let tree = match config().open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    for i in 0..8u32 {
        assert_eq!(
            tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)?
                .as_deref(),
            Some(value(i).as_slice()),
            "key {i} must survive: the intact duplicate held every frame",
        );
    }
    Ok(())
}

/// The tree's copy of the report is written before the cleanup after the
/// commit; the report the repairing open returns says what that cleanup did.
/// A salvaged blob's original, removed by the cleanup, is reported removed.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn open_or_repair_reports_what_the_cleanup_after_the_commit_did() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, RepairPolicy, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = MemFs::new();
    let fs: Arc<dyn Fs> = Arc::new(memfs.clone());
    let root = std::path::absolute("/db_cleanup_report")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64];
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&fs))
        .with_kv_separation(Some(frame_per_value()))
    };
    {
        let tree = config().open()?;
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &memfs, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    let flip_at = entries.last().expect("last frame").frame_end - 8;
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&memfs, &root)?;

    let (_tree, report) = config().open_or_repair(RepairPolicy::default())?;
    let report = report.expect("the open was repaired");
    assert!(
        report
            .blob_files_salvaged
            .iter()
            .any(|(_, note)| note.ends_with("; original removed")),
        "{report:?}"
    );
    Ok(())
}

/// The replacements are durable the moment the manifest commits, so the report
/// must name every one of them — it is the operator's only account of which
/// blobs were replaced, and it travels inside `RepairedButUnopened`. Building
/// the entries as removals succeeded left the list truncated exactly when the
/// cleanup went wrong, which is when the account matters most.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_salvaged_blob_is_reported_even_when_its_original_cannot_be_removed() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = MemFs::new();
    let fault = FaultFs::new(memfs.clone());
    let injector = fault.injector();
    let fs: Arc<dyn Fs> = Arc::new(fault);
    let root = std::path::absolute("/db_salvage_report")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i).expect("small i"); 64];
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&fs))
        .with_kv_separation(Some(frame_per_value()))
    };

    {
        let tree = match config().open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        for i in 0..8u32 {
            tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let blobs = root.join(crate::file::BLOBS_FOLDER);
    let blob_path = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("one blob file")
        .path;
    let entries: Vec<_> = crate::vlog::BlobFileScanner::new(&blob_path, &memfs, 0)?
        .collect::<crate::Result<Vec<_>>>()?;
    let flip_at = entries.last().expect("last frame").frame_end - 8;
    {
        let mut file = memfs.open(
            &blob_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, flip_at, 1)?;
        file.seek(SeekFrom::Start(flip_at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&memfs, &root)?;

    //The salvage runs and commits; removing the superseded original then
    // fails, which fails the repair AFTER the replacement is durable.
    injector.arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path(blob_path.display().to_string()),
    );
    let outcome = config().repair();
    injector.clear();

    let Err(crate::Error::RepairedButUnopened { report, .. }) = outcome else {
        panic!("a post-commit cleanup failure must carry the finished report, got {outcome:?}");
    };
    assert_eq!(
        report.blob_files_salvaged.len(),
        1,
        "the durable replacement must be reported whatever the cleanup did: {report:?}",
    );
    assert!(
        report
            .blob_files_salvaged
            .first()
            .is_some_and(
                |(_, note)| note.contains("records salvaged") && note.contains("NOT removed")
            ),
        "the note says what was recovered AND that the original is still there: {report:?}",
    );
    Ok(())
}

/// Two copies of one blob id can BOTH open cleanly and still hold different
/// generations — a prior repair retained the noncanonical authoritative copy
/// while its cleanup left an older canonical file behind. Adopting the first
/// self-consistent copy hands the id to the stale bytes and re-stamps a fresh
/// checksum over them, so existing SST handles resolve against the wrong
/// generation. A surviving manifest records which copy it named; that decides.
#[test]
fn the_manifest_checksum_picks_the_blob_copy_not_directory_order() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let stale_root = std::path::absolute("/db_blob_pick_stale")?;
    let live_root = std::path::absolute("/db_blob_pick_live")?;
    let config = |root: &std::path::Path| {
        Config::new(
            root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(16),
        ))
    };
    let stale_value = alloc::vec![b's'; 64];
    let live_value = alloc::vec![b'L'; 64];

    // Two independent trees, each holding blob file id 0 with DIFFERENT bytes.
    // Both files are perfectly valid; only a digest tells them apart.
    for (root, value) in [(&stale_root, &stale_value), (&live_root, &live_value)] {
        let tree = match config(root).open()? {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k", value.clone(), 1);
        tree.flush_active_memtable(0)?;
    }

    // In the LIVE tree: move the authoritative copy to the noncanonical
    // spelling of its own id and drop the other tree's generation under the
    // canonical name. The manifest still names the copy now called `00`.
    let blobs = live_root.join(crate::file::BLOBS_FOLDER);
    let canonical = blobs.join("0");
    memfs.rename(&canonical, &blobs.join("00"))?;
    {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(
                &stale_root.join(crate::file::BLOBS_FOLDER).join("0"),
                &crate::fs::FsOpenOptions::new().read(true),
            )?,
            &mut bytes,
        )?;
        let mut f = memfs.open(
            &canonical,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(&bytes)?;
    }

    config(&live_root).repair()?;

    let tree = match config(&live_root).open()? {
        crate::AnyTree::Blob(t) => t,
        crate::AnyTree::Standard(_) => panic!("expected blob tree"),
    };
    assert_eq!(
        tree.get(b"k", crate::MAX_SEQNO)?.as_deref(),
        Some(live_value.as_slice()),
        "the copy the manifest named must win over the canonical spelling",
    );
    Ok(())
}

/// The table twin of the blob rule: two copies of one table id can BOTH be
/// complete and self-consistent while holding different generations — a prior
/// repair that retained a noncanonical copy while its cleanup left the older
/// canonical file behind. Keeping the first-seen adopts the stale bytes and
/// records a fresh checksum for them, so surviving handles resolve against the
/// wrong generation. The committed manifest says which copy is the id.
#[test]
fn the_manifest_checksum_picks_the_table_copy_not_scan_order() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let stale_root = std::path::absolute("/db_table_pick_stale")?;
    let live_root = std::path::absolute("/db_table_pick_live")?;
    let cold = std::path::absolute("/cold_table_pick")?;

    // Two independent trees holding table id 0 with DIFFERENT values. Both
    // files are complete and open cleanly; only a digest tells them apart.
    for (root, value) in [(&stale_root, "stale"), (&live_root, "live")] {
        let tree = match Config::new(
            root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .open()?
        {
            crate::AnyTree::Standard(t) => t,
            crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
        };
        tree.insert(b"k", value.as_bytes(), 1);
        tree.flush_active_memtable(0)?;
    }

    // The live tree's own copy moves to a routed folder — scanned AFTER the
    // primary — and the stale generation takes the primary path. Scan order
    // now favours the wrong one.
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&cold_tables)?;
    let primary = live_root.join("tables").join("0");
    memfs.rename(&primary, &cold_tables.join("0"))?;
    {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(
                &stale_root.join("tables").join("0"),
                &crate::fs::FsOpenOptions::new().read(true),
            )?,
            &mut bytes,
        )?;
        let mut f = memfs.open(
            &primary,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(&bytes)?;
    }

    let config = || {
        let route_fs: Arc<dyn Fs> = memfs.clone();
        Config::new(
            &live_root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: cold.clone(),
            fs: route_fs,
        }])
    };
    let report = config().repair()?;
    // The displaced copy is reported, but it costs no coverage: the id it
    // duplicated is retained, so an external WAL has nothing to replay.
    assert!(
        report.lost_coverage.is_empty() && report.unknowable_losses.is_empty(),
        "a superseded duplicate is not lost coverage: {report:?}",
    );

    let tree = match config().open()? {
        crate::AnyTree::Standard(t) => t,
        crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
    };
    assert_eq!(
        tree.get(b"k", crate::MAX_SEQNO)?.as_deref(),
        Some(&b"live"[..]),
        "the copy the manifest named must win over the one scanned first",
    );
    Ok(())
}

/// A RESTRICTED table's manifest entry digests only its LIVE SUFFIX, so a
/// whole-file hash never equals it, which marked BOTH complete copies of such
/// an id unmatched and handed the choice back to scan order, the very thing the
/// digest exists to prevent. The comparison must reproduce the suffix digest
/// the restricted view records.
#[test]
fn the_manifest_digest_picks_a_restricted_table_copy_too() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::io::Write;
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let live_root = std::path::absolute("/db_restricted_pick")?;
    let cold = std::path::absolute("/cold_restricted_pick")?;
    let tables = live_root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    let bound: crate::UserKey = b"key000100".to_vec().into();
    // Two copies of id 0 with DIFFERENT values, each punched at its own bound.
    // Both are complete and restricted; only the suffix digest separates them.
    let write_copy = |path: &std::path::Path, marker: u8| -> crate::Result<u64> {
        let mut w = crate::table::Writer::new(path.to_path_buf(), 0, 0, Arc::clone(&fs_dyn))?
            .use_data_block_size(128);
        for i in 0..200u32 {
            w.write(InternalValue::from_components(
                format!("key{i:06}").into_bytes(),
                alloc::vec![marker; 64],
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the table is non-empty");
        let probe = Config::new(
            &live_root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        );
        let table = crate::table::Table::recover(super::repair_recover_params(
            &probe,
            path.to_path_buf(),
            crate::Checksum::from_raw(super::compute_table_checksum(&*fs_dyn, path)?),
            0,
            Arc::clone(&fs_dyn),
            None,
        ))?;
        let offset = table.punch_offset_for(&bound)?;
        drop(table);
        memfs.punch_hole(path, 0, offset)?;
        crate::restrict_bound::write(&*fs_dyn, path, None, 0, &bound, crate::fs::SyncMode::Normal)?;
        Ok(offset)
    };
    // The AUTHORITATIVE copy goes to the routed folder (scanned second); the
    // stale generation takes the primary path that is scanned first.
    let live_offset = write_copy(&cold_tables.join("0"), b'L')?;
    write_copy(&tables.join("0"), b'S')?;

    // A manifest naming the LIVE copy: build it by repairing with only that
    // copy present, then plant the stale twin.
    let stale_bytes = {
        let path = tables.join("0");
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(
            &mut memfs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?,
            &mut bytes,
        )?;
        memfs.remove_file(&path)?;
        memfs.remove_file(&crate::restrict_bound::sidecar_path(&path))?;
        bytes
    };
    let config = || {
        let route_fs: Arc<dyn Fs> = memfs.clone();
        Config::new(
            &live_root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: cold.clone(),
            fs: route_fs,
        }])
    };
    let first = config().repair()?;
    assert_eq!(first.recovered, 1, "the live copy is published: {first:?}");
    {
        let path = tables.join("0");
        let mut f = memfs.open(
            &path,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )?;
        f.write_all(&stale_bytes)?;
        crate::restrict_bound::write(
            &*fs_dyn,
            &path,
            None,
            0,
            &bound,
            crate::fs::SyncMode::Normal,
        )?;
    }
    let _ = live_offset;

    config().repair()?;
    let tree = match config().open()? {
        crate::AnyTree::Standard(t) => t,
        crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
    };
    assert_eq!(
        tree.get(b"key000150", crate::MAX_SEQNO)?.as_deref(),
        Some(&[b'L'; 64][..]),
        "the restricted copy the manifest digested must win over scan order",
    );
    Ok(())
}

/// A manifest-RESTRICTED table sighted in two routed folders (the shape a
/// failed post-commit sweep leaves) is digest-arbitrated at OPEN. `recover`
/// returns an unrestricted view there, so hashing it whole against the
/// manifest's live-suffix digest rejects every copy and the tree cannot open
/// at all.
#[test]
fn a_restricted_table_with_a_routed_duplicate_still_opens() -> crate::Result<()> {
    use crate::config::LevelRoute;
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, InternalValue, SequenceNumberCounter, ValueType};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let live_root = std::path::absolute("/db_restricted_dup_open")?;
    let cold = std::path::absolute("/cold_restricted_dup_open")?;
    let tables = live_root.join("tables");
    let cold_tables = cold.join("tables");
    memfs.create_dir_all(&tables)?;
    memfs.create_dir_all(&cold_tables)?;

    let bound: crate::UserKey = b"key000100".to_vec().into();
    let authoritative = cold_tables.join("0");
    {
        let mut w = crate::table::Writer::new(authoritative.clone(), 0, 0, Arc::clone(&fs_dyn))?
            .use_data_block_size(128);
        for i in 0..200u32 {
            w.write(InternalValue::from_components(
                format!("key{i:06}").into_bytes(),
                alloc::vec![b'L'; 64],
                u64::from(i) + 1,
                ValueType::Value,
            ))?;
        }
        assert!(w.finish()?.is_some(), "the table is non-empty");
        let probe = Config::new(
            &live_root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        );
        let table = crate::table::Table::recover(super::repair_recover_params(
            &probe,
            authoritative.clone(),
            crate::Checksum::from_raw(super::compute_table_checksum(&*fs_dyn, &authoritative)?),
            0,
            Arc::clone(&fs_dyn),
            None,
        ))?;
        let offset = table.punch_offset_for(&bound)?;
        drop(table);
        memfs.punch_hole(&authoritative, 0, offset)?;
        crate::restrict_bound::write(
            &*fs_dyn,
            &authoritative,
            None,
            0,
            &bound,
            crate::fs::SyncMode::Normal,
        )?;
    }

    let config = || {
        let route_fs: Arc<dyn Fs> = memfs.clone();
        Config::new(
            &live_root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: cold.clone(),
            fs: route_fs,
        }])
    };
    config().repair()?;

    // The displaced twin a failed post-commit sweep leaves behind: byte
    // identical, in the folder scanned FIRST, and never cleaned up.
    let displaced = tables.join("0");
    memfs.hard_link(&authoritative, &displaced)?;
    crate::restrict_bound::write(
        &*fs_dyn,
        &displaced,
        None,
        0,
        &bound,
        crate::fs::SyncMode::Normal,
    )?;

    let tree = match config().open()? {
        crate::AnyTree::Standard(t) => t,
        crate::AnyTree::Blob(_) => panic!("expected Standard tree"),
    };
    assert_eq!(
        tree.get(b"key000150", crate::MAX_SEQNO)?.as_deref(),
        Some(&[b'L'; 64][..]),
        "the restricted table must still be served with a duplicate present",
    );
    Ok(())
}

/// Removing an unreferenced blob file must make the directory entry's removal
/// DURABLE. Without the fsync a power loss after the repair reports success can
/// restore the entry, handing the next open an orphan under exactly the
/// tight-space conditions repair exists to relieve.
///
/// Proved by faulting the directory sync: the removal path is only reached when
/// the sync is actually attempted, so a repair that ignores the fault is one
/// that never synced.
#[test]
fn repair_syncs_the_blobs_directory_after_removing_an_unreferenced_file() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, KvSeparationOptions, SequenceNumberCounter};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db_blob_dir_sync")?;
    let kv = || Some(KvSeparationOptions::default().separation_threshold(16));

    {
        let tree = match Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .with_kv_separation(kv())
        .open()?
        {
            crate::AnyTree::Blob(t) => t,
            crate::AnyTree::Standard(_) => panic!("expected blob tree"),
        };
        tree.insert(b"k0", alloc::vec![b'x'; 64], 0);
        tree.flush_active_memtable(0)?;
    }

    let orphan = root.join(crate::file::BLOBS_FOLDER).join("1");
    let mut w = crate::vlog::blob_file::writer::Writer::new(&orphan, 1, 0, &*fs_dyn)?;
    w.write(b"z", 9, &[b'z'; 300])?;
    w.finish()?;

    remove_manifest(&*memfs, &root)?;

    let fault = FaultFs::new((*memfs).clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::SyncDirectory,
            Fault::Error(ErrorKind::PermissionDenied),
        )
        .on_path(crate::file::BLOBS_FOLDER),
    );
    let result = Config::new(
        &root,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .with_kv_separation(kv())
    .repair();
    assert!(
        result.is_err(),
        "a repair that cannot make the removal durable must not report success: {result:?}",
    );
    Ok(())
}

/// A remote or custom backend's transport blip surfaces as a connection error
/// or a broken pipe. It says nothing about the bytes on disk, so it must abort
/// the repair for a retry: grading the healthy file unreadable commits a
/// manifest that excludes it and then removes it, turning a temporary outage
/// into permanent loss of intact data.
#[test]
fn repair_propagates_a_transport_failure() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, MemFs};
    use crate::io::ErrorKind;
    use crate::{Config, SequenceNumberCounter};
    use std::sync::Arc;

    for kind in [
        ErrorKind::ConnectionReset,
        ErrorKind::ConnectionAborted,
        ErrorKind::ConnectionRefused,
        ErrorKind::NotConnected,
        // A pipe or socket the peer closed mid-read: never something a
        // regular file's contents can produce.
        ErrorKind::BrokenPipe,
    ] {
        let memfs = Arc::new(MemFs::new());
        let root = std::path::absolute("/db")?;
        standard_tree_without_manifest(&memfs, &root)?;

        let fault = FaultFs::new((*memfs).clone());
        fault.injector().arm(
            FaultRule::new(FaultOp::Open, Fault::Error(kind))
                .on_path(root.join("tables").join("0").to_string_lossy()),
        );
        let result = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_fs(fault)
        .repair();
        assert!(
            matches!(result, Err(crate::Error::Io(ref e)) if e.kind() == kind),
            "a {kind:?} transport failure must abort the repair, never grade the \
             file: {:?}",
            result.map(|r| (r.recovered, r.unreadable)),
        );

        // The backend recovers; the retry recovers the intact file.
        let report = Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs)
        .repair()?;
        assert_eq!(report.recovered, 1, "the intact table survives the outage");
    }
    Ok(())
}

/// A salvage that loses a table's first data block re-emits the next one row
/// by row and copies the rest verbatim. Every block it publishes must pass its
/// own checksum: a verbatim copy carries a checksum bound to its offset, and it
/// has to be bound to where it lands, after the re-emitted block.
#[test]
fn repair_with_salvage_keeps_every_block_after_a_lost_first_block_readable() -> crate::Result<()> {
    // Two keys a block: the lost one holds k0000 and the newer version of
    // k0001. The older one opens the next block, which is re-emitted without
    // it.
    let first_read = salvage_after_a_lost_first_unit(false)?;
    assert_eq!(first_read, 2, "only the keys of the first block are lost");
    Ok(())
}

/// The same through a columnar table, whose re-encoded row group is written at
/// once, so the copies after it land where they are stamped for.
#[cfg(feature = "columnar")]
#[test]
fn repair_with_salvage_keeps_every_row_group_after_a_lost_first_group_readable() -> crate::Result<()>
{
    let first_read = salvage_after_a_lost_first_unit(true)?;
    assert!(
        (1..20).contains(&first_read),
        "only the first row group is lost: k{first_read:04}"
    );
    Ok(())
}

/// Damages the first data unit of a 40-key table, repairs it with salvage and
/// reads every key back: none fails, the survivors are a suffix of the keys
/// that read their own values. Returns the first key read.
#[expect(clippy::expect_used, reason = "test code")]
fn salvage_after_a_lost_first_unit(columnar: bool) -> crate::Result<u32> {
    use crate::config::BlockSizePolicy;
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, Config, SequenceNumberCounter};
    use std::io::{Seek, SeekFrom, Write};
    use std::sync::Arc;

    let memfs = Arc::new(MemFs::new());
    let fs_dyn: Arc<dyn Fs> = memfs.clone();
    let root = std::path::absolute("/db")?;
    let value = |i: u32| alloc::vec![b'a' + u8::try_from(i % 26).expect("small i"); 64];
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        .data_block_size_policy(BlockSizePolicy::all(128))
        .columnar_row_group_size_policy(BlockSizePolicy::all(128))
    };
    let n = 40u32;
    {
        let tree = config().open()?;
        if columnar {
            let crate::AnyTree::Standard(standard) = &tree else {
                panic!("expected a standard tree");
            };
            standard.update_runtime_config(|c| c.columnar = true)?;
        }
        for i in 0..n {
            tree.insert(format!("k{i:04}").as_bytes(), value(i), u64::from(i) + 1);
        }
        // An older version, which the loss of the newer must not bring back.
        tree.insert(b"k0001", value(25), 0);
        tree.flush_active_memtable(0)?;
    }
    // The empty files the folder keeps for tables to come are no tables.
    let table_path = memfs
        .read_dir(&root.join(crate::file::TABLES_FOLDER))?
        .into_iter()
        .find(|e| !e.is_dir && memfs.metadata(&e.path).is_ok_and(|meta| meta.len > 0))
        .expect("one table")
        .path;
    let block_offsets = recover_table(table_path.clone(), &fs_dyn)?
        .data_block_handles()
        .filter_map(Result::ok)
        .map(|kh| *kh.as_ref().offset())
        .collect::<Vec<_>>();
    assert!(
        block_offsets.len() > 2,
        "the table spans several data units"
    );
    let at = block_offsets.first().expect("a first block") + 16;
    {
        let mut file = memfs.open(
            &table_path,
            &crate::fs::FsOpenOptions::new().read(true).write(true),
        )?;
        let byte = crate::file::read_exact(&*file, at, 1)?;
        file.seek(SeekFrom::Start(at))?;
        file.write_all(&[byte.first().expect("one byte") ^ 0xFF])?;
    }
    remove_manifest(&*memfs, &root)?;

    let report = config().repair_with_salvage(true)?;
    assert_eq!(
        report.salvaged, 1,
        "the damaged table is salvaged: {report:?}"
    );

    // Every key reads without an error; the ones past the lost block read
    // their values, as a suffix of the keys.
    let tree = config().open()?;
    let mut first_read = None;
    for i in 0..n {
        match tree.get(format!("k{i:04}").as_bytes(), crate::MAX_SEQNO)? {
            Some(v) => {
                assert_eq!(&*v, value(i).as_slice(), "k{i:04} reads its own value");
                first_read.get_or_insert(i);
            }
            None => assert!(first_read.is_none(), "k{i:04} is lost after a key read"),
        }
    }
    Ok(first_read.expect("the units after the lost one survive"))
}
