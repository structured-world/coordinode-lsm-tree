use super::*;
use crate::coding::Encode;
use crate::fs::MemFs;
use crate::io::{LittleEndian, WriteBytesExt};
use crate::version::edit::{AddedBlobFile, ChangedLevel, TableDesc, VersionEdit};
use std::io::Write;

/// A snapshot-state `Recovery` with the given level layout and no blobs /
/// GC stats — the starting point an edit is applied on top of.
fn recovery_with(version_id: u64, table_ids: Vec<Vec<Vec<RecoveredTable>>>) -> Recovery {
    Recovery {
        tree_type: TreeType::Standard,
        snapshot_id: version_id,
        curr_version_id: version_id,
        table_ids,
        blob_file_ids: Vec::new(),
        gc_stats: crate::blob_tree::FragmentationMap::default(),
        restrictions: crate::HashMap::default(),
        blob_restrictions: crate::HashMap::default(),
        retention_floor: 0,
        dicts: Vec::new(),
        repair_report: None,
        flush_watermark: 0,
        routes: Vec::new(),
        closed_cleanly: false,
        creation_log_missing: false,
    }
}

/// A snapshot's flush watermark is exactly eight bytes and below `u64::MAX`:
/// trailing bytes, a short section and the top value are refused. Guards
/// against a watermark misread low, which would install a flush the manifest
/// dropped.
#[test]
fn a_flush_watermark_section_is_read_strictly() {
    assert!(matches!(
        parse_flush_watermark_section(&7u64.to_le_bytes()),
        Ok(7)
    ));
    let mut long = 7u64.to_le_bytes().to_vec();
    long.push(0);
    for bad in [
        long.as_slice(),
        &7u64.to_le_bytes()[..7],
        &u64::MAX.to_le_bytes(),
    ] {
        assert!(parse_flush_watermark_section(bad).is_err(), "{bad:?}");
    }
}

/// A snapshot's routes section reads back its routes, and is read strictly:
/// a count past what the bytes hold, a route cut short, bytes that are not
/// UTF-8 and trailing bytes are refused. Guards against a route misread or
/// dropped, which would let an unclean open skip the folder it names.
#[test]
fn a_routes_section_is_read_strictly() -> crate::Result<()> {
    let section = |routes: &[&[u8]], count: u32| -> crate::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        bytes.write_u32::<LittleEndian>(count)?;
        for route in routes {
            bytes.write_u32::<LittleEndian>(u32::try_from(route.len()).unwrap_or(u32::MAX))?;
            bytes.write_all(route)?;
        }
        Ok(bytes)
    };
    assert_eq!(
        parse_routes_section(&section(&[b"../fast/tables", b"cold"], 2)?)?,
        ["../fast/tables", "cold"]
    );
    let mut trailing = section(&[b"cold"], 1)?;
    trailing.push(0);
    let mut cut = section(&[b"cold"], 1)?;
    cut.pop();
    for bad in [
        section(&[b"cold"], u32::MAX)?,
        cut,
        section(&[b"\xFF"], 1)?,
        trailing,
    ] {
        assert!(
            matches!(
                parse_routes_section(&bad),
                Err(crate::Error::InvalidHeader("routes section"))
            ),
            "{bad:?}"
        );
    }
    Ok(())
}

/// The flush watermark an edit carries replaces the recovered one, as an
/// absolute value; an edit without one leaves it as it was.
#[test]
fn apply_edit_overwrites_the_flush_watermark_only_when_carried() {
    let mut rec = recovery_with(1, vec![]);
    rec.apply_edit(&VersionEdit {
        new_version_id: 2,
        flush_watermark: Some(9),
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(rec.flush_watermark, 9);

    rec.apply_edit(&VersionEdit {
        new_version_id: 3,
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(rec.flush_watermark, 9);
}

/// An edit that raised the retention floor carries the new absolute value;
/// one that did not leaves the recovered floor untouched.
#[test]
fn apply_edit_overwrites_the_retention_floor_only_when_carried() {
    let mut rec = recovery_with(1, vec![]);
    rec.apply_edit(&VersionEdit {
        new_version_id: 2,
        retention_floor: Some(41),
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(rec.retention_floor, 41);

    rec.apply_edit(&VersionEdit {
        new_version_id: 3,
        retention_floor: None,
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(rec.retention_floor, 41, "an edit without a floor keeps it");

    rec.apply_edit(&VersionEdit {
        new_version_id: 4,
        retention_floor: Some(99),
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(rec.retention_floor, 99);
}

/// The snapshot section is exactly one `u64`; a short or long one is a
/// corrupt floor and must abort rather than read as a lower boundary.
#[test]
fn parse_retention_floor_section_is_strict() {
    let mut bytes = Vec::new();
    bytes.write_u64::<LittleEndian>(77).expect("write");
    assert_eq!(parse_retention_floor_section(&bytes).expect("parse"), 77);
    assert!(parse_retention_floor_section(&bytes[..7]).is_err(), "short");
    bytes.push(0);
    assert!(
        parse_retention_floor_section(&bytes).is_err(),
        "trailing byte"
    );
}

/// The ids the section actually holds are read back in order.
#[test]
fn parse_dicts_section_reads_every_id() {
    let mut bytes = Vec::new();
    bytes.write_u32::<LittleEndian>(2).expect("write");
    bytes.write_u32::<LittleEndian>(7).expect("write");
    bytes.write_u32::<LittleEndian>(9).expect("write");
    assert_eq!(parse_dicts_section(&bytes).expect("parse"), vec![7, 9]);
}

/// A count larger than the section can hold must be refused BEFORE anything is
/// reserved for it. The ids are fixed-width, so the section's own length says
/// how many there can be; trusting the count instead lets a corrupt manifest
/// name four billion ids and turn a recovery into a multi-gigabyte allocation.
#[test]
fn parse_dicts_section_rejects_a_count_the_section_cannot_hold() {
    let mut bytes = Vec::new();
    bytes.write_u32::<LittleEndian>(u32::MAX).expect("write");
    bytes.write_u32::<LittleEndian>(7).expect("write");

    assert!(matches!(
        parse_dicts_section(&bytes),
        Err(crate::Error::InvalidHeader("dicts section")),
    ));
}

/// A count SHORT of the ids present is a corrupt section too: the strict tail
/// check catches it, so no id is silently dropped.
#[test]
fn parse_dicts_section_rejects_a_count_below_the_ids_present() {
    let mut bytes = Vec::new();
    bytes.write_u32::<LittleEndian>(1).expect("write");
    bytes.write_u32::<LittleEndian>(7).expect("write");
    bytes.write_u32::<LittleEndian>(9).expect("write");

    assert!(parse_dicts_section(&bytes).is_err());
}

fn rtable(id: u64, seqno: u64) -> RecoveredTable {
    RecoveredTable {
        id,
        checksum: Checksum::from_raw(u128::from(id) * 31),
        global_seqno: seqno,
        recency: id + 1_000,
    }
}

fn tdesc(id: u64, seqno: u64) -> TableDesc {
    TableDesc {
        id,
        checksum: u128::from(id) * 31,
        global_seqno: seqno,
        recency: id + 1_000,
    }
}

#[test]
fn apply_replaces_a_changed_levels_run_layout_wholesale() {
    // L0 starts with one run; the edit gives it a two-run layout.
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]]]);
    let edit = VersionEdit {
        new_version_id: 2,
        changed_levels: vec![ChangedLevel {
            level: 0,
            runs: vec![vec![tdesc(1, 10)], vec![tdesc(2, 11)]],
        }],
        ..Default::default()
    };
    rec.apply_edit(&edit).expect("apply");

    assert_eq!(rec.curr_version_id, 2);
    assert_eq!(
        rec.table_ids,
        vec![vec![vec![rtable(1, 10)], vec![rtable(2, 11)]]],
        "changed level's run grouping must be reconstructed exactly",
    );
}

#[test]
fn apply_leaves_unmentioned_levels_untouched() {
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]], vec![vec![rtable(9, 5)]]]);
    // Edit only changes L0; L1 must survive verbatim.
    let edit = VersionEdit {
        new_version_id: 2,
        changed_levels: vec![ChangedLevel {
            level: 0,
            runs: vec![vec![tdesc(3, 12)]],
        }],
        ..Default::default()
    };
    rec.apply_edit(&edit).expect("apply");

    assert_eq!(rec.table_ids[0], vec![vec![rtable(3, 12)]]);
    assert_eq!(
        rec.table_ids[1],
        vec![vec![rtable(9, 5)]],
        "a level the edit does not mention is left as-is",
    );
}

#[test]
fn apply_empties_a_drained_level() {
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]]]);
    let edit = VersionEdit {
        new_version_id: 2,
        changed_levels: vec![ChangedLevel {
            level: 0,
            runs: vec![],
        }],
        ..Default::default()
    };
    rec.apply_edit(&edit).expect("apply");
    assert!(
        rec.table_ids[0].is_empty(),
        "a compaction that drains a level leaves zero runs",
    );
}

#[test]
fn apply_grows_levels_for_a_higher_index() {
    // Recovery snapshot only has L0; edit targets L2 (compaction output).
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]]]);
    let edit = VersionEdit {
        new_version_id: 2,
        changed_levels: vec![ChangedLevel {
            level: 2,
            runs: vec![vec![tdesc(5, 20)]],
        }],
        ..Default::default()
    };
    rec.apply_edit(&edit).expect("apply");
    assert_eq!(rec.table_ids.len(), 3, "levels grew to fit index 2");
    assert!(rec.table_ids[1].is_empty(), "the gap level is empty");
    assert_eq!(rec.table_ids[2], vec![vec![rtable(5, 20)]]);
}

#[test]
fn apply_edit_advances_restrictions_per_slice() {
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]]]);
    assert!(rec.restrictions.is_empty(), "starts unrestricted");

    // First slice restricts table 1 at "ccc".
    rec.apply_edit(&VersionEdit {
        new_version_id: 2,
        restrictions: vec![(1, crate::UserKey::from(&b"ccc"[..]))],
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(
        rec.restrictions.get(&1),
        Some(&crate::UserKey::from(&b"ccc"[..])),
    );

    // Next slice advances the same table's bound to "mmm" (overwrite).
    rec.apply_edit(&VersionEdit {
        new_version_id: 3,
        restrictions: vec![(1, crate::UserKey::from(&b"mmm"[..]))],
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(
        rec.restrictions.get(&1),
        Some(&crate::UserKey::from(&b"mmm"[..])),
        "a later slice's higher bound overwrites the earlier one",
    );
}

/// Blob frontiers replay exactly like table restrictions: each relocation
/// slice records the file's new (higher) first-live byte, and a later slice
/// overwrites the earlier one. Losing this would make a reopened tree hash a
/// reclaimed blob file whole and report it corrupt.
#[test]
fn apply_edit_advances_blob_restrictions_per_slice() {
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]]]);
    assert!(rec.blob_restrictions.is_empty(), "starts unreclaimed");

    rec.apply_edit(&VersionEdit {
        new_version_id: 2,
        blob_restrictions: vec![(9, 4_096)],
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(rec.blob_restrictions.get(&9), Some(&4_096));

    rec.apply_edit(&VersionEdit {
        new_version_id: 3,
        blob_restrictions: vec![(9, 65_536)],
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(
        rec.blob_restrictions.get(&9),
        Some(&65_536),
        "a later slice's higher frontier overwrites the earlier one",
    );
}

/// Every edit carries the FULL restriction set of its version (the encoder
/// derives it by iterating the version's tables / blob files), so replay must
/// REPLACE the maps, not merge into them: an entry absent from a later edit
/// was lifted. A merged-in stale blob frontier is not harmless — blob file ids
/// are reused (the id counter reseeds from the maximum live id), so a removed
/// restricted file's frontier would attach to an unrelated whole file added
/// later under the same id, making integrity checks hash only its suffix.
#[test]
fn apply_edit_clears_a_removed_blob_files_frontier() {
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]]]);

    rec.apply_edit(&VersionEdit {
        new_version_id: 2,
        added_blob_files: vec![AddedBlobFile { id: 9, checksum: 1 }],
        blob_restrictions: vec![(9, 4_096)],
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(rec.blob_restrictions.get(&9), Some(&4_096));

    // The restricted file is removed; the edit's full frontier set is empty.
    rec.apply_edit(&VersionEdit {
        new_version_id: 3,
        removed_blob_file_ids: vec![9],
        ..Default::default()
    })
    .expect("apply");
    assert!(
        rec.blob_restrictions.is_empty(),
        "a removed blob file's frontier must not outlive it: {:?}",
        rec.blob_restrictions,
    );

    // Id 9 is reused by a NEW, unrestricted whole file: it must reopen with
    // frontier 0, not the removed file's stale suffix frontier.
    rec.apply_edit(&VersionEdit {
        new_version_id: 4,
        added_blob_files: vec![AddedBlobFile { id: 9, checksum: 2 }],
        ..Default::default()
    })
    .expect("apply");
    assert_eq!(
        rec.blob_restrictions.get(&9),
        None,
        "a reused id's whole replacement file must not inherit a stale frontier",
    );
}

/// The SST analogue: a table whose restriction was lifted (the punched
/// survivor was rewritten away) stops appearing in later edits' full sets, so
/// replay must drop its entry rather than carry it forever.
#[test]
fn apply_edit_drops_restrictions_absent_from_a_later_edit() {
    let mut rec = recovery_with(1, vec![vec![vec![rtable(1, 10)]]]);

    rec.apply_edit(&VersionEdit {
        new_version_id: 2,
        restrictions: vec![(1, crate::UserKey::from(&b"ccc"[..]))],
        ..Default::default()
    })
    .expect("apply");
    assert!(rec.restrictions.contains_key(&1));

    rec.apply_edit(&VersionEdit {
        new_version_id: 3,
        ..Default::default()
    })
    .expect("apply");
    assert!(
        rec.restrictions.is_empty(),
        "a lifted restriction must not survive replay: {:?}",
        rec.restrictions,
    );
}

#[test]
fn parse_restrictions_section_roundtrips_entries() {
    // Build the on-disk section bytes the way `Version::encode_into` does:
    // count, then per entry (id u64, key_len u32, key bytes).
    let mut bytes = Vec::new();
    bytes
        .write_u32::<LittleEndian>(2)
        .expect("encode test bytes");
    bytes
        .write_u64::<LittleEndian>(7)
        .expect("encode test bytes");
    bytes
        .write_u32::<LittleEndian>(3)
        .expect("encode test bytes");
    bytes.write_all(b"mmm").expect("encode test bytes");
    bytes
        .write_u64::<LittleEndian>(42)
        .expect("encode test bytes");
    bytes
        .write_u32::<LittleEndian>(4)
        .expect("encode test bytes");
    bytes.write_all(b"zzzz").expect("encode test bytes");

    let map = parse_restrictions_section(&bytes).expect("parse");
    assert_eq!(map.len(), 2);
    assert_eq!(map.get(&7), Some(&crate::UserKey::from(&b"mmm"[..])));
    assert_eq!(map.get(&42), Some(&crate::UserKey::from(&b"zzzz"[..])));
}

#[test]
fn parse_restrictions_section_rejects_a_truncated_key() {
    // count=1, id, key_len=8, but only 2 key bytes present.
    let mut bytes = Vec::new();
    bytes
        .write_u32::<LittleEndian>(1)
        .expect("encode test bytes");
    bytes
        .write_u64::<LittleEndian>(1)
        .expect("encode test bytes");
    bytes
        .write_u32::<LittleEndian>(8)
        .expect("encode test bytes");
    bytes.write_all(b"xy").expect("encode test bytes");
    assert!(
        parse_restrictions_section(&bytes).is_err(),
        "a key shorter than its length prefix must not silently un-clamp",
    );
}

#[test]
fn parse_restrictions_section_rejects_a_duplicate_table_id() {
    // count=2, but both entries name table id 5. A duplicate could silently
    // lower an already-advanced bound, so it must abort recovery.
    let mut bytes = Vec::new();
    bytes
        .write_u32::<LittleEndian>(2)
        .expect("encode test bytes");
    bytes
        .write_u64::<LittleEndian>(5)
        .expect("encode test bytes");
    bytes
        .write_u32::<LittleEndian>(3)
        .expect("encode test bytes");
    bytes.write_all(b"mmm").expect("encode test bytes");
    bytes
        .write_u64::<LittleEndian>(5)
        .expect("encode test bytes");
    bytes
        .write_u32::<LittleEndian>(3)
        .expect("encode test bytes");
    bytes.write_all(b"ccc").expect("encode test bytes");
    assert!(
        parse_restrictions_section(&bytes).is_err(),
        "a duplicate table id must not silently un-clamp an advanced bound",
    );
}

#[test]
fn apply_adds_updates_and_removes_blob_files() {
    let mut rec = recovery_with(1, vec![]);
    rec.blob_file_ids = vec![(100, Checksum::from_raw(1)), (200, Checksum::from_raw(2))];
    let edit = VersionEdit {
        new_version_id: 2,
        added_blob_files: vec![
            // New blob 300, plus an in-place checksum update of 100.
            AddedBlobFile {
                id: 300,
                checksum: 9,
            },
            AddedBlobFile {
                id: 100,
                checksum: 7,
            },
        ],
        removed_blob_file_ids: vec![200],
        ..Default::default()
    };
    rec.apply_edit(&edit).expect("apply");

    assert!(
        !rec.blob_file_ids.iter().any(|(id, _)| *id == 200),
        "removed blob is gone",
    );
    assert_eq!(
        rec.blob_file_ids
            .iter()
            .find(|(id, _)| *id == 100)
            .map(|(_, c)| *c),
        Some(Checksum::from_raw(7)),
        "existing blob's checksum updated in place",
    );
    assert!(
        rec.blob_file_ids
            .iter()
            .any(|(id, c)| *id == 300 && *c == Checksum::from_raw(9)),
        "new blob appended",
    );
}

#[test]
fn apply_overwrites_gc_stats_when_present() {
    let mut rec = recovery_with(1, vec![]);
    let mut gc = crate::blob_tree::FragmentationMap::default();
    gc.insert(42, crate::blob_tree::FragmentationEntry::new(2, 50, 60));
    let mut bytes = Vec::new();
    gc.encode_into(&mut bytes).expect("encode gc");

    let edit = VersionEdit {
        new_version_id: 2,
        gc_stats: Some(bytes),
        ..Default::default()
    };
    rec.apply_edit(&edit).expect("apply");
    assert_eq!(rec.gc_stats, gc, "GC stats overwritten from the edit");
}

/// Gives the `v{id}` manifest a fixture wrote under its installed name the
/// empty edit log an install makes beside it.
///
/// Must be called AFTER the `v{id}` manifest file exists. Fixtures that
/// test corruption-recovery write the corrupted manifest first, then
/// install it, so the per-Block / per-record check downstream is the one
/// that surfaces the corruption.
fn install_fixture(folder: &Path, version_id: u64, fs: &dyn Fs) -> crate::Result<()> {
    crate::version::edit_log::create_log(fs, folder, version_id, crate::fs::SyncMode::Full)
}

type FixtureWriter = crate::manifest_blocks::writer::ManifestArchiveWriter;

/// Open a Blocks-based manifest writer at `folder/v{id}` with
/// the default runtime config, its `version_id` section already written,
/// as every snapshot names its own id. Centralizes the create-new +
/// runtime-snapshot boilerplate every fixture would otherwise
/// repeat verbatim.
fn open_fixture_writer(folder: &Path, id: u64, fs: &dyn Fs) -> crate::Result<FixtureWriter> {
    let path = folder.join(format!("v{id}"));
    let mut writer = FixtureWriter::create(
        &path,
        fs,
        alloc::sync::Arc::new(crate::runtime_config::RuntimeConfig::default()),
        None,
        crate::fs::SyncMode::Normal,
    )?;
    writer.start("version_id")?;
    writer.write_u64::<LittleEndian>(id)?;
    Ok(writer)
}

/// Append the fixed sections every manifest holds: `format_version` (the
/// current format), `tree_type` (Standard = 0) and `retention_floor` (nothing
/// lost). Varying them is not what these fixtures exercise;
/// [`write_header_at`] writes another version.
fn write_header(w: &mut FixtureWriter) -> crate::Result<()> {
    write_header_at(w, crate::FormatVersion::V6.into())
}

fn write_header_at(w: &mut FixtureWriter, format_version: u8) -> crate::Result<()> {
    w.start("format_version")?;
    w.write_u8(format_version)?;
    w.start("tree_type")?;
    w.write_u8(0)?;
    w.start("retention_floor")?;
    w.write_u64::<LittleEndian>(0)?;
    Ok(())
}

/// Start the `tables` section with the number of levels its layout spans;
/// the records follow.
fn start_tables(w: &mut FixtureWriter, levels: u8) -> crate::Result<()> {
    w.start("tables")?;
    w.write_u8(levels)?;
    Ok(())
}

/// Append a `tables` section of one level and no records, for fixtures whose
/// subject is another section.
fn write_empty_tables(w: &mut FixtureWriter) -> crate::Result<()> {
    start_tables(w, 1)
}

/// The payload of a table record at `level` / `run`, as the writer lays it
/// out.
fn table_payload(level: u8, run: u32, id: u64, checksum_type: u8) -> crate::Result<Vec<u8>> {
    let mut payload = Vec::new();
    payload.write_u8(level)?;
    payload.write_u32::<LittleEndian>(run)?;
    payload.write_u64::<LittleEndian>(id)?;
    payload.write_u8(checksum_type)?;
    payload.write_u128::<LittleEndian>(0)?;
    payload.write_u64::<LittleEndian>(0)?;
    payload.write_u64::<LittleEndian>(id)?;
    Ok(payload)
}

/// Appends the first `keep` bytes of a well-formed framed table record: a
/// section that ends inside a record.
fn write_torn_table_record(w: &mut FixtureWriter, keep: usize) -> crate::Result<()> {
    let mut framed = Vec::new();
    write_good_table_record(&mut framed, 0, 0, 999)?;
    let Some(head) = framed.get(..keep) else {
        panic!("a torn record keeps fewer bytes than a whole one");
    };
    w.write_all(head)?;
    Ok(())
}

/// Append an empty `blob_files` section (count = 0). The tables-
/// corruption fixtures don't exercise blob recovery, so they
/// stamp this trivial payload to satisfy `recover()`'s
/// "section must exist" check.
fn write_empty_blob_files(w: &mut FixtureWriter) -> crate::Result<()> {
    w.start("blob_files")?;
    w.write_u32::<LittleEndian>(0)?;
    Ok(())
}

/// Append an empty `blob_gc_stats` section (count = 0). Same
/// rationale as [`write_empty_blob_files`].
fn write_empty_blob_gc_stats(w: &mut FixtureWriter) -> crate::Result<()> {
    w.start("blob_gc_stats")?;
    w.write_u32::<LittleEndian>(0)?;
    Ok(())
}

/// Write a version archive whose `tables` section holds the given records,
/// each `(level, run, id)`, under a `level_count` of `levels`.
fn write_tables(
    folder: &Path,
    id: u64,
    levels: u8,
    records: &[(u8, u32, u64)],
    fs: &dyn Fs,
) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;
    start_tables(&mut w, levels)?;
    for &(level, run, table) in records {
        write_good_table_record(&mut w, level, run, table)?;
    }
    write_empty_blob_files(&mut w)?;
    write_empty_blob_gc_stats(&mut w)?;
    w.finish()?;
    Ok(())
}

/// Recovers a `tables` section of `records` under `AbsoluteConsistency`.
fn recover_tables(levels: u8, records: &[(u8, u32, u64)]) -> crate::Result<Recovery> {
    let fs = MemFs::new();
    let folder = Path::new("/tables");
    fs.create_dir_all(folder)?;
    write_tables(folder, 1, levels, records, &fs)?;
    install_fixture(folder, 1, &fs)?;
    recover(folder, &fs, ManifestRecoveryMode::AbsoluteConsistency, None)
}

/// Records group back into the levels and runs they name, in order, and a
/// level without records survives as an empty slot.
#[test]
fn recover_groups_table_records_by_the_place_they_name() -> crate::Result<()> {
    let recovery = recover_tables(3, &[(0, 0, 1), (0, 0, 2), (0, 1, 3), (2, 0, 4)])?;
    assert_eq!(
        recovery.table_ids,
        vec![
            vec![vec![rtable_zero(1), rtable_zero(2)], vec![rtable_zero(3)]],
            vec![],
            vec![vec![rtable_zero(4)]],
        ],
    );
    Ok(())
}

/// A table as the fixtures here write it: zero checksum and seqno, its own id
/// as its recency.
fn rtable_zero(id: u64) -> RecoveredTable {
    RecoveredTable {
        id,
        checksum: Checksum::from_raw(0),
        global_seqno: 0,
        recency: id,
    }
}

/// A record placed where no writer puts one has no correct reading: a
/// skipped run ordinal, a place behind the previous record, or a level
/// beyond the level count. Each is refused rather than regrouped.
#[test]
fn recover_rejects_a_table_record_out_of_place() {
    let out_of_place = |records: &[(u8, u32, u64)]| {
        matches!(
            recover_tables(2, records),
            Err(crate::Error::InvalidHeader("tables record out of place"))
        )
    };
    assert!(out_of_place(&[(0, 1, 1)]), "a first run numbered 1");
    assert!(
        out_of_place(&[(0, 0, 1), (0, 2, 2)]),
        "a skipped run ordinal"
    );
    assert!(
        out_of_place(&[(1, 0, 1), (0, 0, 2)]),
        "a level going backwards"
    );
    assert!(
        out_of_place(&[(0, 1, 1), (0, 0, 2)]),
        "a run going backwards"
    );
    assert!(out_of_place(&[(1, 1, 1)]), "a later level opening at run 1");
    assert!(out_of_place(&[(2, 0, 1)]), "a level beyond the level count");
}

/// Run ordinals are `u32`, so a level of more runs than any narrower width
/// counts places each record in its own run.
#[test]
fn place_table_accepts_run_ordinals_past_u16() -> crate::Result<()> {
    let mut levels = vec![Vec::new()];
    let mut previous = Some(TablePlace {
        level: 0,
        run: 69_999,
    });
    levels[0] = vec![vec![rtable_zero(1)]; 70_000];
    place_table(
        &mut levels,
        &mut previous,
        TablePlace {
            level: 0,
            run: 70_000,
        },
        rtable_zero(2),
    )?;
    assert_eq!(levels[0].len(), 70_001);
    assert_eq!(levels[0][70_000], vec![rtable_zero(2)]);
    Ok(())
}

/// Write a version sfa archive with a corrupt `blob_file_count` (`u32::MAX`).
///
/// All four sfa sections required by `recover()` are present — only the
/// `blob_files` section carries the corrupt payload.
fn write_corrupt_blob_count(folder: &Path, id: u64, fs: &dyn Fs) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;
    write_empty_tables(&mut w)?;

    w.start("blob_files")?;
    w.write_u32::<LittleEndian>(u32::MAX)?; // corrupt

    w.start("blob_gc_stats")?;
    w.write_u32::<LittleEndian>(0)?;

    w.finish()?;
    Ok(())
}

#[test]
fn recover_rejects_corrupt_blob_file_count() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/corrupt/blobs");
    fs.create_dir_all(folder)?;

    write_corrupt_blob_count(folder, 1, &fs)?;
    install_fixture(folder, 1, &fs)?;

    let Err(err) = recover(folder, &fs, ManifestRecoveryMode::AbsoluteConsistency, None) else {
        panic!("corrupt blob_file_count should fail");
    };
    assert!(
        matches!(err, crate::Error::InvalidHeader("blob_files section")),
        "expected the blob_files section refusal, got: {err:?}"
    );

    Ok(())
}

/// Recovers the archive at `folder` under each recovery mode and asserts every
/// one refuses it. The snapshot's sections are read strictly whatever the
/// mode: a section is one checksummed block, so a defect inside it is a
/// writer defect or a forgery, and opening past it would drop what the
/// manifest committed.
fn assert_refused_in_every_mode(
    folder: &Path,
    fs: &dyn Fs,
    refused: impl Fn(&crate::Error) -> bool,
) {
    for mode in [
        ManifestRecoveryMode::AbsoluteConsistency,
        ManifestRecoveryMode::TolerateCorruptedTailRecords,
    ] {
        match recover(folder, fs, mode, None) {
            Err(e) if refused(&e) => {}
            Err(e) => panic!("{mode:?}: wrong refusal: {e:?}"),
            Ok(_) => panic!("{mode:?}: a defective snapshot section must not recover"),
        }
    }
}

/// Writes a `vN` archive whose `tables` section holds `complete` whole
/// records in level 0, run 0, and then ends inside the next record (its
/// frame header and part of its payload).
fn write_truncated_tables_tail(
    folder: &Path,
    id: u64,
    complete: u64,
    fs: &dyn Fs,
) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;
    start_tables(&mut w, 1)?;
    for entry_id in 0..complete {
        write_good_table_record(&mut w, 0, 0, entry_id)?;
    }
    write_torn_table_record(&mut w, 20)?;

    write_empty_blob_files(&mut w)?;
    write_empty_blob_gc_stats(&mut w)?;

    w.finish()?;
    Ok(())
}

/// A `tables` section that ends inside a record is refused in every mode: a
/// torn write cannot produce it (the section is one checksummed block), so
/// accepting the records before the cut would drop tables the writer did
/// commit.
#[test]
fn recover_rejects_a_truncated_tables_section_in_every_mode() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/truncated/tables");
    fs.create_dir_all(folder)?;

    write_truncated_tables_tail(folder, 1, 1, &fs)?;
    install_fixture(folder, 1, &fs)?;

    assert_refused_in_every_mode(
        folder,
        &fs,
        |e| matches!(e, crate::Error::Io(io) if io.kind() == crate::io::ErrorKind::UnexpectedEof),
    );
    Ok(())
}

#[test]
fn recover_tolerate_tail_does_not_swallow_invalid_tag() -> crate::Result<()> {
    // A corrupt non-zero `checksum_type` byte is NOT a clean tail
    // truncation; the tail-tolerant mode must still abort on it.
    // Otherwise it'd silently drop the bad record plus everything
    // after it on bit-rot, which is the opposite of the documented
    // contract (tail-tolerance is for write-incomplete scenarios,
    // not for arbitrary corruption).
    let fs = MemFs::new();
    let folder = Path::new("/tolerate/bad_tag");
    fs.create_dir_all(folder)?;

    let mut w = open_fixture_writer(folder, 1, &fs)?;
    write_header(&mut w)?;
    start_tables(&mut w, 1)?;
    // Framed record with a corrupt `checksum_type` byte in the
    // payload. The framing XXH3 still covers the payload, so
    // the record decodes cleanly at the framing layer; the
    // InvalidTag surfaces from `decode_table_entry_payload`.
    let corrupt = table_payload(0, 0, 0, 0xFF)?;
    crate::version::framing::write_framed_record(&mut w, &mut Vec::new(), |payload| {
        payload.extend_from_slice(&corrupt);
        Ok(())
    })?;
    write_empty_blob_files(&mut w)?;
    w.start("blob_gc_stats")?;
    w.write_u32::<LittleEndian>(0)?;
    w.finish()?;
    install_fixture(folder, 1, &fs)?;

    let result = recover(
        folder,
        &fs,
        ManifestRecoveryMode::TolerateCorruptedTailRecords,
        None,
    );
    let err = result.expect_err("InvalidTag must still abort under TolerateCorruptedTailRecords");
    assert!(
        matches!(err, crate::Error::InvalidTag(("ChecksumType", 0xFF))),
        "expected InvalidTag, got: {err:?}",
    );
    Ok(())
}

/// Writes a `vN` archive with one whole record in run #0 of level 0,
/// then the section ends two bytes into the next record's frame header.
fn write_truncated_at_second_run(folder: &Path, id: u64, fs: &dyn Fs) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;
    start_tables(&mut w, 1)?;
    write_good_table_record(&mut w, 0, 0, 42)?;
    write_torn_table_record(&mut w, 2)?;
    write_empty_blob_files(&mut w)?;
    w.start("blob_gc_stats")?;
    w.write_u32::<LittleEndian>(0)?;
    w.finish()?;
    Ok(())
}

/// A cut inside a record's frame header, not only inside its payload, is
/// refused in every mode as well.
#[test]
fn recover_rejects_a_tables_section_cut_inside_a_frame_header() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/truncated/header");
    fs.create_dir_all(folder)?;

    write_truncated_at_second_run(folder, 1, &fs)?;
    install_fixture(folder, 1, &fs)?;

    assert_refused_in_every_mode(
        folder,
        &fs,
        |e| matches!(e, crate::Error::Io(io) if io.kind() == crate::io::ErrorKind::UnexpectedEof),
    );
    Ok(())
}

/// Writes a `vN` archive whose `blob_files` section declares
/// `declared` entries but only writes `actual` complete 25-byte
/// records, cutting mid-stream after that. Mirrors the analogous
/// `tables` fixture for the blob-files surface.
fn write_truncated_blob_tail(
    folder: &Path,
    id: u64,
    declared: u32,
    actual: u32,
    fs: &dyn Fs,
) -> crate::Result<()> {
    assert!(
        actual < declared,
        "actual must be < declared for truncation"
    );
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;
    write_empty_tables(&mut w)?;
    w.start("blob_files")?;
    w.write_u32::<LittleEndian>(declared)?;
    for entry_id in 0..actual {
        crate::version::framing::write_framed_record(&mut w, &mut Vec::new(), |payload| {
            payload.write_u64::<LittleEndian>(u64::from(entry_id))?;
            payload.write_u8(0)?; // checksum_type
            payload.write_u128::<LittleEndian>(0)?; // checksum
            Ok(())
        })?;
    }
    w.start("blob_gc_stats")?;
    w.write_u32::<LittleEndian>(0)?;
    w.finish()?;
    Ok(())
}

/// The `blob_files` companion: a count the records do not fill is refused in
/// every mode.
#[test]
fn recover_rejects_a_truncated_blob_files_section_in_every_mode() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/truncated/blobs");
    fs.create_dir_all(folder)?;

    write_truncated_blob_tail(folder, 1, 5, 1, &fs)?;
    install_fixture(folder, 1, &fs)?;

    assert_refused_in_every_mode(folder, &fs, |e| {
        matches!(e, crate::Error::InvalidHeader("blob_files section"))
    });
    Ok(())
}

/// Writes a `vN` archive whose `blob_gc_stats` section is empty, too short
/// for its entry count.
fn write_truncated_blob_gc_stats(folder: &Path, id: u64, fs: &dyn Fs) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;
    write_empty_tables(&mut w)?;
    w.start("blob_files")?;
    w.write_u32::<LittleEndian>(0)?;
    // blob_gc_stats section started but no payload written: section.len()
    // is 0, too short for even the entry count.
    w.start("blob_gc_stats")?;
    w.finish()?;
    Ok(())
}

/// A `blob_gc_stats` section the writer did not finish is refused in every
/// mode: sections are sealed one checksummed block at a time, so an empty
/// one is not the shape a power loss leaves.
#[test]
fn recover_rejects_a_truncated_blob_gc_stats_section_in_every_mode() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/truncated/gc_stats");
    fs.create_dir_all(folder)?;
    write_truncated_blob_gc_stats(folder, 1, &fs)?;
    install_fixture(folder, 1, &fs)?;

    assert_refused_in_every_mode(folder, &fs, |e| {
        matches!(e, crate::Error::InvalidHeader("BlobGcStats"))
    });
    Ok(())
}

// ====================================================================
// Corrupt records inside snapshot sections
// ====================================================================
//
// The fixtures below write a complete framed manifest, then pick one
// specific framed record and emit it with a deliberately-wrong XXH3
// digest, so the reader meets a `FramedRecordOutcome::ChecksumMismatch`
// at a known position. No mode may open past it.

/// Writes one framed table record at `level` / `run` with a CORRECT XXH3
/// digest.
fn write_good_table_record<W: std::io::Write>(
    w: &mut W,
    level: u8,
    run: u32,
    id: u64,
) -> crate::Result<()> {
    let payload = table_payload(level, run, id, 0)?;
    crate::version::framing::write_framed_record(w, &mut Vec::new(), |out| {
        out.extend_from_slice(&payload);
        Ok(())
    })
}

/// Writes one framed table record but with an INTENTIONALLY WRONG
/// XXH3 digest in the framing header — emulates payload bit-rot
/// inside an otherwise structurally-valid record. The `len` field
/// of the header is correct (so the reader's `BadHeader` path does
/// NOT trigger), which means the `ChecksumMismatch` arm is the one
/// being exercised.
fn write_bad_table_record<W: std::io::Write>(
    w: &mut W,
    level: u8,
    run: u32,
    id: u64,
) -> crate::Result<()> {
    let payload = table_payload(level, run, id, 0)?;
    let len = u32::try_from(payload.len()).expect("a table record fits a u32 length");
    w.write_u32::<LittleEndian>(len)?;
    // INTENTIONALLY WRONG digest. Real one would be
    // `xxh3_64(&payload)`; using `0xDEAD_BEEF_DEAD_BEEF` instead
    // so the reader's mismatch arm fires deterministically.
    w.write_u64::<LittleEndian>(0xDEAD_BEEF_DEAD_BEEF)?;
    w.write_all(&payload)?;
    Ok(())
}

/// Builds a manifest with two levels: level 0 has one run with three
/// table records, where the MIDDLE record carries a corrupt XXH3
/// digest. Level 1 has one run with two good records.
fn write_manifest_with_mid_record_corruption(
    folder: &Path,
    id: u64,
    fs: &dyn Fs,
) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;

    start_tables(&mut w, 2)?;
    // Level 0: 1 run, 3 records, middle one is corrupt.
    write_good_table_record(&mut w, 0, 0, 100)?;
    write_bad_table_record(&mut w, 0, 0, 101)?;
    write_good_table_record(&mut w, 0, 0, 102)?;
    // Level 1: 1 run, 2 records, both good.
    write_good_table_record(&mut w, 1, 0, 200)?;
    write_good_table_record(&mut w, 1, 0, 201)?;

    write_empty_blob_files(&mut w)?;
    w.start("blob_gc_stats")?;
    w.write_u32::<LittleEndian>(0)?;
    w.finish()?;
    Ok(())
}

/// A corrupt table record in the middle of the section fails the open in
/// every mode, naming the digests that disagreed. Opening past it would drop
/// a table the writer committed, and the open would then delete its file.
#[test]
fn recover_rejects_a_corrupt_table_record_in_every_mode() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/corrupt/table_record");
    fs.create_dir_all(folder)?;
    write_manifest_with_mid_record_corruption(folder, 1, &fs)?;
    install_fixture(folder, 1, &fs)?;

    assert_refused_in_every_mode(folder, &fs, |e| {
        matches!(
            e,
            crate::Error::ManifestFrameChecksumMismatch {
                section: "tables",
                ..
            }
        )
    });
    Ok(())
}

/// Builds a manifest where a `blob_files` record (not a table
/// record) carries the corrupt XXH3 digest.
fn write_manifest_with_corrupt_blob_record(
    folder: &Path,
    id: u64,
    fs: &dyn Fs,
) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, id, fs)?;
    write_header(&mut w)?;

    write_empty_tables(&mut w)?;

    w.start("blob_files")?;
    w.write_u32::<LittleEndian>(3)?;
    // good, bad, good
    crate::version::framing::write_framed_record(&mut w, &mut Vec::new(), |payload| {
        payload.write_u64::<LittleEndian>(10)?;
        payload.write_u8(0)?;
        payload.write_u128::<LittleEndian>(0)?;
        Ok(())
    })?;
    // Corrupt the middle blob record: write a framed header with
    // a wrong digest but a correct length, so the reader treats
    // it as ChecksumMismatch.
    let mut payload: Vec<u8> = Vec::new();
    payload.write_u64::<LittleEndian>(11)?;
    payload.write_u8(0)?;
    payload.write_u128::<LittleEndian>(0)?;
    #[expect(
        clippy::cast_possible_truncation,
        reason = "payload is 25 bytes — fits in u32"
    )]
    let len = payload.len() as u32;
    w.write_u32::<LittleEndian>(len)?;
    w.write_u64::<LittleEndian>(0xDEAD_BEEF_DEAD_BEEF)?;
    w.write_all(&payload)?;
    crate::version::framing::write_framed_record(&mut w, &mut Vec::new(), |payload| {
        payload.write_u64::<LittleEndian>(12)?;
        payload.write_u8(0)?;
        payload.write_u128::<LittleEndian>(0)?;
        Ok(())
    })?;

    w.start("blob_gc_stats")?;
    w.write_u32::<LittleEndian>(0)?;
    w.finish()?;
    Ok(())
}

/// The `blob_files` companion: a corrupt blob-file record fails the open in
/// every mode.
#[test]
fn recover_rejects_a_corrupt_blob_file_record_in_every_mode() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/corrupt/blob_record");
    fs.create_dir_all(folder)?;
    write_manifest_with_corrupt_blob_record(folder, 1, &fs)?;
    install_fixture(folder, 1, &fs)?;

    assert_refused_in_every_mode(folder, &fs, |e| {
        matches!(
            e,
            crate::Error::ManifestFrameChecksumMismatch {
                section: "blob_files",
                ..
            }
        )
    });
    Ok(())
}

/// A manifest otherwise readable by this engine, labelled with another
/// format version. Every section after the label is in the current layout, so
/// only the label can refuse it.
fn write_manifest_labelled(folder: &Path, fs: &dyn Fs, format_version: u8) -> crate::Result<()> {
    let mut w = open_fixture_writer(folder, 1, fs)?;
    write_header_at(&mut w, format_version)?;
    write_empty_tables(&mut w)?;
    write_empty_blob_files(&mut w)?;
    write_empty_blob_gc_stats(&mut w)?;
    w.finish()?;
    install_fixture(folder, 1, fs)
}

/// Recovery reads the format version before any section: a manifest of
/// another format is refused as such, rather than parsed as the current one
/// and either misread or reported as damage.
#[test]
fn recover_refuses_a_manifest_of_another_format_version() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/format/v5");
    fs.create_dir_all(folder)?;
    write_manifest_labelled(folder, &fs, 5)?;

    let err = recover(folder, &fs, ManifestRecoveryMode::AbsoluteConsistency, None)
        .expect_err("a V5 manifest must be refused");
    assert!(
        matches!(err, crate::Error::InvalidVersion(5)),
        "expected InvalidVersion(5), got {err:?}",
    );
    Ok(())
}

/// A store of the format before this one keeps a version pointer beside its
/// snapshots, and a higher snapshot its writer left before rewriting the
/// pointer (one cut short by a crash) is not the store's. Neither an open nor
/// a repair may take that leftover for the installed snapshot, which an open
/// would answer with damage and a repair with a silent, lossy rebuild in this
/// format: the store is refused as one of another format, which the release
/// that wrote it reads through its own pointer.
#[test]
fn a_store_with_a_version_pointer_is_refused_as_another_format() -> crate::Result<()> {
    use std::io::Write;
    let dir = tempfile::tempdir()?;
    let fs = crate::fs::StdFs;
    let folder = dir.path();
    fs.create_dir_all(&folder.join(crate::file::TABLES_FOLDER))?;
    write_manifest_labelled(folder, &fs, 5)?;
    fs.open(
        &folder.join("current"),
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?
    .write_all(b"1")?;
    // The next generation, cut short before the pointer named it.
    fs.open(
        &folder.join("v2"),
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?
    .write_all(b"torn")?;

    let config = || {
        crate::Config::new(
            folder,
            crate::SequenceNumberCounter::default(),
            crate::SequenceNumberCounter::default(),
        )
    };
    match config().open() {
        Err(crate::Error::InvalidVersion(5)) => {}
        Err(e) => panic!("open: expected InvalidVersion(5), got {e:?}"),
        Ok(_) => panic!("open: a store with a version pointer opened"),
    }
    match config().repair() {
        Err(crate::Error::InvalidVersion(5)) => {}
        Err(e) => panic!("repair: expected InvalidVersion(5), got {e:?}"),
        Ok(_) => panic!("repair: a store with a version pointer was rebuilt"),
    }
    assert_eq!(
        std::fs::read(folder.join("v2"))?,
        b"torn",
        "the store is left as it was"
    );
    Ok(())
}

/// A snapshot names the version it was written for, and recovery refuses one
/// found under another number: the highest file is the installed snapshot
/// only if it is the one written for that number, so a copy placed under a
/// higher name is damage, not a newer generation.
#[test]
fn a_snapshot_under_another_number_is_refused() -> crate::Result<()> {
    use std::io::{Read, Write};
    let fs = std::sync::Arc::new(MemFs::new());
    let config = crate::Config::new(
        "/renumbered",
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone());
    // The folder as the config resolved it: on Windows a rooted path without a
    // drive is made absolute, so the literal spelling names another folder.
    let folder = config.path.clone();
    let folder = folder.as_path();
    drop(config.open()?);
    let id = installed_snapshot(folder, &*fs)?.ok_or(crate::Error::Unrecoverable)?;
    let mut bytes = Vec::new();
    fs.open(
        &folder.join(format!("v{id}")),
        &crate::fs::FsOpenOptions::new().read(true),
    )?
    .read_to_end(&mut bytes)?;
    fs.open(
        &folder.join(format!("v{}", id + 1)),
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?
    .write_all(&bytes)?;

    let err = recover(
        folder,
        &*fs,
        ManifestRecoveryMode::AbsoluteConsistency,
        None,
    )
    .expect_err("a snapshot under another number must be refused");
    assert!(
        matches!(
            err,
            crate::Error::ManifestFooterInvalid(
                "manifest snapshot names another version than its file"
            )
        ),
        "got {err:?}",
    );
    Ok(())
}

/// An open refuses a snapshot found under another number before it touches
/// anything else in the tree: the dictionaries it would otherwise load, and
/// the unpublished registrations it would sweep among them, belong to a tree
/// it has not yet identified.
#[cfg(zstd_any)]
#[test]
fn an_open_refuses_a_renumbered_snapshot_before_it_touches_the_dictionaries() -> crate::Result<()> {
    use std::io::{Read, Write};
    let fs = std::sync::Arc::new(MemFs::new());
    let config = crate::Config::new(
        "/renumbered-dicts",
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone());
    let folder = config.path.clone();
    drop(config.open()?);
    let id = installed_snapshot(&folder, &*fs)?.ok_or(crate::Error::Unrecoverable)?;
    let mut bytes = Vec::new();
    fs.open(
        &folder.join(format!("v{id}")),
        &crate::fs::FsOpenOptions::new().read(true),
    )?
    .read_to_end(&mut bytes)?;
    fs.open(
        &folder.join(format!("v{}", id + 1)),
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?
    .write_all(&bytes)?;
    let dicts = folder.join(crate::file::DICTS_FOLDER);
    fs.create_dir_all(&dicts)?;
    let registration = dicts.join("7.tmp");
    fs.open(
        &registration,
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?;

    let err = crate::Config::new(
        &folder,
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone())
    .open()
    .err()
    .ok_or(crate::Error::Unrecoverable)?;
    assert!(
        matches!(
            err,
            crate::Error::ManifestFooterInvalid(
                "manifest snapshot names another version than its file"
            )
        ),
        "got {err:?}",
    );
    assert!(
        fs.exists(&registration)?,
        "the dictionary folder is left as it was"
    );
    Ok(())
}

/// A tree with key `a` at `/top-id` over `fs`, its installed snapshot
/// rewritten as version `id`; the snapshot it had stays beside it, lower.
fn a_tree_at_version(fs: &std::sync::Arc<MemFs>, id: u64) -> crate::Result<crate::path::PathBuf> {
    use crate::AbstractTree;
    let config = top_id_config(fs);
    let folder = config.path.clone();
    let version = {
        let tree = config.open()?;
        tree.insert("a", "1", 0);
        tree.flush_active_memtable(0)?;
        tree.current_version()
    };
    crate::version::persist_version(
        &folder,
        &version.with_id_and_dicts(id, version.dicts().to_vec()),
        crate::comparator::default_comparator().name(),
        &**fs,
        alloc::sync::Arc::new(crate::runtime_config::RuntimeConfig::default()),
        None,
        crate::fs::SyncMode::Normal,
        0,
    )?;
    Ok(folder)
}

fn top_id_config(fs: &std::sync::Arc<MemFs>) -> crate::Config {
    crate::Config::new(
        "/top-id",
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone())
}

/// The snapshot names in `folder`.
fn snapshots(fs: &MemFs, folder: &crate::path::Path) -> crate::Result<Vec<String>> {
    let mut names: Vec<String> = fs
        .read_dir(folder)?
        .into_iter()
        .map(|entry| entry.file_name)
        .filter(|name| name.starts_with('v'))
        .collect();
    names.sort();
    Ok(names)
}

/// Every install takes one version id, an open included, so a tree whose id
/// reached the top of the range would run out. An open there reinstalls the
/// tree as version 0, with no snapshot left above it (the lower one an
/// earlier generation left included, which recovery would otherwise take
/// over the new one): the tree keeps its data and takes installs again.
#[test]
fn an_open_at_the_top_of_the_id_range_reinstalls_the_tree_as_version_0() -> crate::Result<()> {
    use crate::AbstractTree;
    let fs = std::sync::Arc::new(MemFs::new());
    let folder = a_tree_at_version(&fs, u64::MAX)?;

    {
        let tree = top_id_config(&fs).open()?;
        assert!(tree.get("a", 1)?.is_some(), "the data is kept");
        assert_eq!(snapshots(&fs, &folder)?, vec!["v0"], "nothing above it");
        tree.insert("b", "2", 1);
        tree.flush_active_memtable(0)?;
    }

    let tree = top_id_config(&fs).open()?;
    assert!(tree.get("a", 3)?.is_some());
    assert!(tree.get("b", 3)?.is_some(), "the install after it is kept");
    assert_eq!(installed_snapshot(&folder, &*fs)?, Some(2));
    Ok(())
}

/// A snapshot whose `version_id` section is damaged but whose table of
/// contents still reads says, through it, that it owes no report: a repair
/// over it must not invent an unscoped loss from a report that never was.
#[test]
fn a_damaged_identity_section_does_not_make_a_report_owed() -> crate::Result<()> {
    let fs = std::sync::Arc::new(MemFs::new());
    let folder = a_tree_at_version(&fs, 7)?;
    let entry_at = {
        let archive = open_snapshot(&folder, 7, &*fs, None)?;
        assert!(archive.section("repair_report").is_none(), "self-check");
        let entry = archive
            .section("version_id")
            .ok_or(crate::Error::Unrecoverable)?;
        entry.block_offset + u64::from(entry.block_size) - 1
    };
    let path = folder.join("v7");
    let mut file = fs.open(
        &path,
        &crate::fs::FsOpenOptions::new().read(true).write(true),
    )?;
    let mut byte = [0u8; 1];
    file.seek(std::io::SeekFrom::Start(entry_at))?;
    std::io::Read::read_exact(&mut file, &mut byte)?;
    file.seek(std::io::SeekFrom::Start(entry_at))?;
    file.write_all(&[byte[0] ^ 0xFF])?;
    drop(file);

    assert_eq!(owed_repair_report(&folder, &*fs, None)?, None);
    Ok(())
}

/// A snapshot under a name that is not its own is another generation's: what
/// the snapshot under that name owed is not in it, so it cannot say.
#[test]
fn a_snapshot_naming_another_version_cannot_say_what_is_owed() -> crate::Result<()> {
    let fs = std::sync::Arc::new(MemFs::new());
    let folder = a_tree_at_version(&fs, 7)?;
    let len = usize::try_from(fs.metadata(&folder.join("v7"))?.len)
        .map_err(|_| crate::Error::Unrecoverable)?;
    let bytes = crate::file::read_exact(
        &*fs.open(
            &folder.join("v7"),
            &crate::fs::FsOpenOptions::new().read(true),
        )?,
        0,
        len,
    )?;
    fs.open(
        &folder.join("v8"),
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?
    .write_all(&bytes)?;

    assert_eq!(
        owed_repair_report(&folder, &*fs, None)?,
        Some(OwedReport::Unreadable(8))
    );
    Ok(())
}

/// A renumbering removes every snapshot and log but the ones it installs,
/// and only those: a file of another spelling in the tree root is not the
/// engine's.
#[test]
fn a_renumbering_keeps_foreign_files_in_the_tree_root() -> crate::Result<()> {
    let fs = std::sync::Arc::new(MemFs::new());
    let folder = a_tree_at_version(&fs, crate::version::RENUMBER_FROM)?;
    let foreign = ["vendor-notes.txt", "v1.bak", "edits-old", "v007"];
    for name in foreign {
        fs.open(
            &folder.join(name),
            &crate::fs::FsOpenOptions::new().write(true).create(true),
        )?
        .write_all(b"not the engine's")?;
    }

    // A snapshot a cut-short install left under its temporary name is the
    // engine's: the renumbering removes it with the other snapshots.
    let temporary = folder.join(format!("v{}.tmp", crate::version::RENUMBER_FROM - 1));
    fs.open(
        &temporary,
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?
    .write_all(b"torn")?;

    drop(top_id_config(&fs).open()?);
    for name in foreign {
        assert!(fs.exists(&folder.join(name))?, "{name} is kept");
    }
    assert!(!fs.exists(&temporary)?, "the temporary snapshot goes");
    Ok(())
}

/// A renumbering that fails while removing the snapshot it read must not
/// have removed that snapshot's log first: the snapshot then stays the
/// highest, and a reopen would recover it without the edits in its log.
#[test]
fn a_renumbering_cut_short_keeps_the_edits_of_the_snapshot_it_read() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};
    let top = crate::version::RENUMBER_FROM;
    // The listing order of the in-memory folder changes from one instance to
    // the next; enough instances list the log before the snapshot.
    for _ in 0..32 {
        let fs = std::sync::Arc::new(MemFs::new());
        // Reopened just below the top, the tree is installed as `v{top}`, and
        // a flush records key `b` in that snapshot's log.
        a_tree_at_version(&fs, top - 1)?;
        {
            let tree = top_id_config(&fs).open()?;
            tree.insert("b", "2", 1);
            tree.flush_active_memtable(0)?;
        }

        let fault = FaultFs::new(fs.as_ref().clone());
        fault.injector().arm(
            FaultRule::new(
                FaultOp::RemoveFile,
                Fault::Error(crate::io::ErrorKind::Other),
            )
            .on_path(format!("v{top}")),
        );
        let failed = crate::Config::new(
            "/top-id",
            crate::SequenceNumberCounter::default(),
            crate::SequenceNumberCounter::default(),
        )
        .with_fs(fault)
        .open();
        assert!(failed.is_err(), "the snapshot read cannot be removed");

        let tree = top_id_config(&fs).open()?;
        assert!(
            tree.get("b", 3)?.is_some(),
            "the edit in the log of the snapshot read is kept"
        );
    }
    Ok(())
}

/// A renumbering that fails before the snapshot it read is durably gone
/// leaves that snapshot the highest: the next open takes it and renumbers
/// again.
#[test]
fn a_renumbering_cut_short_is_done_again_by_the_next_open() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};
    let fs = std::sync::Arc::new(MemFs::new());
    let folder = a_tree_at_version(&fs, crate::version::RENUMBER_FROM)?;

    let fault = FaultFs::new(fs.as_ref().clone());
    fault.injector().arm(
        FaultRule::new(
            FaultOp::RemoveFile,
            Fault::Error(crate::io::ErrorKind::Other),
        )
        .on_path(format!("v{}", crate::version::RENUMBER_FROM)),
    );
    let failed = crate::Config::new(
        "/top-id",
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_fs(fault)
    .open();
    assert!(failed.is_err(), "the snapshot read cannot be removed");

    let tree = top_id_config(&fs).open()?;
    assert!(tree.get("a", 1)?.is_some(), "the data is kept");
    assert_eq!(snapshots(&fs, &folder)?, vec!["v0"]);
    Ok(())
}

/// A snapshot whose `version_id` section is not one id wide does not say
/// which version it is: recovery refuses it as damage rather than read a
/// guess.
#[test]
fn a_snapshot_whose_version_id_is_not_one_id_wide_is_refused() -> crate::Result<()> {
    let fs = MemFs::new();
    let folder = Path::new("/narrow-id");
    fs.create_dir_all(folder)?;
    let mut w = FixtureWriter::create(
        &folder.join("v1"),
        &fs,
        alloc::sync::Arc::new(crate::runtime_config::RuntimeConfig::default()),
        None,
        crate::fs::SyncMode::Normal,
    )?;
    w.start("version_id")?;
    w.write_u32::<LittleEndian>(1)?;
    write_header(&mut w)?;
    write_empty_tables(&mut w)?;
    write_empty_blob_files(&mut w)?;
    write_empty_blob_gc_stats(&mut w)?;
    w.finish()?;
    install_fixture(folder, 1, &fs)?;

    let err = recover(folder, &fs, ManifestRecoveryMode::AbsoluteConsistency, None)
        .expect_err("a narrow version id must be refused");
    assert!(
        matches!(
            err,
            crate::Error::ManifestFooterInvalid("manifest version_id section is not 8 bytes")
        ),
        "got {err:?}",
    );
    Ok(())
}

/// Recovers a snapshot without a retention floor under a log of one edit per
/// item of `edit_floors`, each carrying that floor, and returns the floor
/// recovered.
fn recover_without_snapshot_floor(edit_floors: &[Option<u64>]) -> crate::Result<u64> {
    let fs = MemFs::new();
    let folder = Path::new("/no-floor");
    fs.create_dir_all(folder)?;
    let mut w = open_fixture_writer(folder, 1, &fs)?;
    w.start("format_version")?;
    w.write_u8(crate::FormatVersion::V6.into())?;
    w.start("tree_type")?;
    w.write_u8(0)?;
    write_empty_tables(&mut w)?;
    write_empty_blob_files(&mut w)?;
    write_empty_blob_gc_stats(&mut w)?;
    w.finish()?;
    install_fixture(folder, 1, &fs)?;

    let log = crate::version::edit_log::log_path(folder, 1);
    for (new_version_id, &retention_floor) in (2..).zip(edit_floors) {
        crate::version::edit_log::append_edit(
            &fs,
            &log,
            &VersionEdit {
                new_version_id,
                retention_floor,
                ..Default::default()
            },
            &mut Vec::new(),
            crate::fs::SyncMode::Normal,
        )?;
    }
    recover(folder, &fs, ManifestRecoveryMode::AbsoluteConsistency, None)
        .map(|recovery| recovery.retention_floor)
}

/// Rewrites the installed snapshot of the tree in `folder` without its
/// `retention_floor` section, its other sections and its checksums intact.
/// Returns the snapshot's id.
fn drop_floor_of_installed_snapshot(folder: &Path) -> crate::Result<VersionId> {
    let fs = crate::fs::StdFs;
    let id = installed_snapshot(folder, &fs)?.expect("an installed snapshot");
    let rewritten = folder.join("rewritten");
    {
        let mut archive = open_snapshot(folder, id, &fs, None)?;
        let names: Vec<_> = archive
            .footer()
            .sections
            .iter()
            .map(|section| section.name.clone())
            .collect();
        assert!(names.iter().any(|name| name == "retention_floor"));
        let mut writer = FixtureWriter::create(
            &rewritten,
            &fs,
            alloc::sync::Arc::new(crate::runtime_config::RuntimeConfig::default()),
            None,
            crate::fs::SyncMode::Normal,
        )?;
        for name in names.iter().filter(|name| *name != "retention_floor") {
            writer.start(name)?;
            writer.write_all(&archive.read_section(name)?)?;
        }
        writer.finish()?;
    }
    fs.rename(&rewritten, &folder.join(format!("v{id}")))?;
    Ok(id)
}

fn floor_test_config(folder: &Path) -> crate::Config {
    crate::Config::new(
        folder,
        crate::SequenceNumberCounter::new(10),
        crate::SequenceNumberCounter::new(10),
    )
}

/// The tree of [`floor_test_config`], opened the way any caller opens one.
fn open_floor_test_tree(folder: &Path) -> crate::Result<crate::AnyTree> {
    floor_test_config(folder).open()
}

/// A tree in `folder` whose compaction dropped the older version of `a`, so
/// its retention floor is 7, recorded in the edit log alone; then closed.
fn write_tree_with_logged_floor(folder: &Path) -> crate::Result<()> {
    use crate::AbstractTree as _;

    let tree = open_floor_test_tree(folder)?;
    tree.insert("a", "old", 1);
    tree.insert("a", "new", 5);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 8)?;
    assert_eq!(tree.retention_floor(), 7);
    Ok(())
}

/// `tree` holds what [`write_tree_with_logged_floor`] left: the newer value,
/// and no answer for the history the compaction dropped.
fn assert_floor_test_tree_is_whole(tree: &crate::AnyTree) -> crate::Result<()> {
    use crate::AbstractTree as _;

    assert_eq!(tree.retention_floor(), 7);
    assert_eq!(
        tree.get("a", crate::SeqNo::MAX)?.as_deref(),
        Some(b"new".as_slice())
    );
    let crate::AnyTree::Standard(tree) = tree else {
        panic!("a standard tree");
    };
    let changed_since = |from| {
        tree.has_changed_in_range::<&str, _, _>(.., from, 10, |_| Ok(crate::ChangeVerdict::Changed))
    };
    let lost = changed_since(1);
    assert!(
        matches!(lost, Err(crate::Error::SnapshotBelowRetention { .. })),
        "{lost:?}"
    );
    assert!(!changed_since(8)?);
    Ok(())
}

/// A snapshot that lost its floor does not keep the tree from opening while the
/// edit log still says it. The open writes the floor into a snapshot of its
/// own, so the opens after it need no log.
#[test]
fn a_tree_opens_and_reopens_after_its_snapshot_lost_the_retention_floor() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    write_tree_with_logged_floor(folder.path())?;
    let damaged = drop_floor_of_installed_snapshot(folder.path())?;

    assert_floor_test_tree_is_whole(&open_floor_test_tree(folder.path())?)?;

    let fs = crate::fs::StdFs;
    let healed = installed_snapshot(folder.path(), &fs)?.expect("an installed snapshot");
    assert!(healed > damaged, "v{healed} replaced v{damaged}");
    let floor = open_snapshot(folder.path(), healed, &fs, None)?.read_section("retention_floor")?;
    assert_eq!(floor, 7_u64.to_le_bytes());

    std::fs::write(
        crate::version::edit_log::log_path(folder.path(), healed),
        [],
    )?;
    assert_floor_test_tree_is_whole(&open_floor_test_tree(folder.path())?)
}

/// With the log gone too, nothing says what the tree lost: a plain open refuses
/// it, `open_or_repair` rebuilds the manifest from the tables under the floor
/// the caller names, and the next open finds nothing to repair.
#[test]
fn a_tree_whose_retention_floor_is_recorded_nowhere_opens_through_repair() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    write_tree_with_logged_floor(folder.path())?;
    let damaged = drop_floor_of_installed_snapshot(folder.path())?;
    std::fs::write(
        crate::version::edit_log::log_path(folder.path(), damaged),
        [],
    )?;

    let refused = open_floor_test_tree(folder.path()).map(|_| ());
    assert!(
        matches!(refused, Err(crate::Error::ManifestSectionInvalid(_))),
        "{refused:?}"
    );

    let (tree, report) = floor_test_config(folder.path())
        .repair_retention_floor(7)
        .open_or_repair(crate::RepairPolicy::default())?;
    assert!(report.is_some(), "the open repaired the tree");
    assert_floor_test_tree_is_whole(&tree)?;
    drop(tree);

    assert_floor_test_tree_is_whole(&open_floor_test_tree(folder.path())?)
}

/// Neither the snapshot nor an edit after it says what the tree lost. Taking
/// that for "nothing" would answer a snapshot, or a question about its history,
/// from data that is gone.
#[test]
fn a_retention_floor_recorded_nowhere_is_refused() {
    for edit_floors in [&[][..], &[None, None]] {
        let recovered = recover_without_snapshot_floor(edit_floors);
        assert!(
            matches!(recovered, Err(crate::Error::ManifestSectionInvalid(_))),
            "under {edit_floors:?}: {recovered:?}",
        );
    }
}

/// An edit carries the whole floor, not a change to the snapshot's, so the last
/// one that has it settles the floor whether the snapshot recorded one or not.
#[test]
fn a_retention_floor_only_the_edit_log_records_is_recovered() -> crate::Result<()> {
    for (edit_floors, floor) in [
        (&[Some(7)][..], 7),
        (&[None, Some(7), None], 7),
        (&[Some(7), Some(9)], 9),
        (&[Some(0)], 0),
    ] {
        assert_eq!(
            recover_without_snapshot_floor(edit_floors)?,
            floor,
            "under {edit_floors:?}"
        );
    }
    Ok(())
}

/// The folder of a manifest whose snapshot records the floor 3 and the flush
/// watermark 4, under a log of one edit per item of `edits`, each carrying
/// that floor and that watermark.
fn write_recorded_floors(
    fs: &MemFs,
    edits: &[(Option<u64>, Option<u64>)],
) -> crate::Result<&'static Path> {
    let folder = Path::new("/recorded-floor");
    fs.create_dir_all(folder)?;
    let mut w = open_fixture_writer(folder, 1, fs)?;
    w.start("format_version")?;
    w.write_u8(crate::FormatVersion::V6.into())?;
    w.start("retention_floor")?;
    w.write_u64::<LittleEndian>(3)?;
    w.start("flush_watermark")?;
    w.write_u64::<LittleEndian>(4)?;
    w.finish()?;
    install_fixture(folder, 1, fs)?;

    let log = crate::version::edit_log::log_path(folder, 1);
    for (new_version_id, &(retention_floor, flush_watermark)) in (2..).zip(edits) {
        crate::version::edit_log::append_edit(
            fs,
            &log,
            &VersionEdit {
                new_version_id,
                retention_floor,
                // An edit with a watermark names its dictionaries too.
                dicts: flush_watermark.map(|_| Vec::new()),
                flush_watermark,
                ..Default::default()
            },
            &mut Vec::new(),
            crate::fs::SyncMode::Normal,
        )?;
    }
    Ok(folder)
}

/// Of a manifest that does not load, the floor and the watermark each come
/// from the last part that carries them. Guards against an edit without one
/// resetting it, which would let a repair serve history that is gone.
#[test]
fn an_edit_replaces_only_the_recorded_values_it_carries() -> crate::Result<()> {
    for (edits, floor, flush_watermark) in [
        (&[][..], 3, 4),
        (&[(None, None)], 3, 4),
        (&[(Some(5), None)], 5, 4),
        (&[(Some(5), Some(9))], 5, 9),
        (&[(Some(5), Some(9)), (None, None)], 5, 9),
        (&[(Some(5), Some(9)), (Some(6), None)], 6, 9),
    ] {
        let fs = MemFs::new();
        let folder = write_recorded_floors(&fs, edits)?;
        assert_eq!(
            recorded_floor(folder, &fs, None)?,
            RecordedFloor {
                floor,
                flush_watermark
            },
            "under {edits:?}"
        );
    }
    Ok(())
}

/// A read of the floor or the watermark the host refuses is an error, not a
/// value that is not there: the bytes are whole, and a repair over a floor
/// taken for zero would serve history that is gone. Damage there is the
/// other case, and reads as nothing recorded.
#[test]
fn a_recorded_floor_the_host_refuses_to_read_is_an_error() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule};
    use crate::io::ErrorKind;

    for (section, damaged) in [
        ("retention_floor", RecordedFloor::default()),
        (
            "flush_watermark",
            RecordedFloor {
                floor: 3,
                flush_watermark: 0,
            },
        ),
    ] {
        let mem = MemFs::new();
        let folder = write_recorded_floors(&mem, &[])?;
        let offset = open_snapshot(folder, 1, &mem, None)?
            .section(section)
            .ok_or(crate::Error::Unrecoverable)?
            .block_offset;
        let fs = FaultFs::new(mem);
        let read_with = |kind| {
            fs.injector().clear();
            // The read of the whole file fails first, so that each section is
            // read by a request of its own, which the second rule fails.
            for (at, kind) in [(0, ErrorKind::Other), (offset, kind)] {
                fs.injector()
                    .arm(FaultRule::new(FaultOp::ReadAt, Fault::Error(kind)).at_offset(at));
            }
            recorded_floor(folder, &fs, None)
        };
        let refused = read_with(ErrorKind::PermissionDenied);
        assert!(
            matches!(&refused, Err(crate::Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied),
            "{section}: {refused:?}"
        );
        assert_eq!(read_with(ErrorKind::Other)?, damaged, "{section}");
    }
    Ok(())
}

/// Only the spelling the engine writes names a snapshot or an edit log: a
/// leading zero is a file it never made, and taking it for one would open
/// another name than the one listed.
#[test]
fn only_canonical_ids_name_a_snapshot_or_a_log() {
    assert_eq!(snapshot_id_of("v0"), Some(0));
    assert_eq!(snapshot_id_of("v10"), Some(10));
    assert_eq!(snapshot_id_of("v010"), None);
    assert_eq!(snapshot_id_of("v00"), None);
    assert_eq!(log_id_of("edits-0"), Some(0));
    assert_eq!(log_id_of("edits-07"), None);
}

/// A stray file spelled like a higher snapshot with a leading zero is not the
/// installed snapshot: the tree opens on the one it wrote.
#[test]
fn a_stray_zero_padded_snapshot_name_does_not_hide_the_installed_one() -> crate::Result<()> {
    use crate::AbstractTree;
    let fs = std::sync::Arc::new(MemFs::new());
    let config = crate::Config::new(
        "/zero-padded",
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs.clone());
    let folder = config.path.clone();
    {
        let tree = config.open()?;
        tree.insert("key", "value", 0);
        tree.flush_active_memtable(0)?;
    }
    fs.open(
        &folder.join("v0100"),
        &crate::fs::FsOpenOptions::new().write(true).create(true),
    )?;
    let tree = crate::Config::new(
        &folder,
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_shared_fs(fs)
    .open()?;
    assert!(tree.get("key", crate::MAX_SEQNO)?.is_some());
    Ok(())
}

/// Repair consults the committed manifest before rebuilding, and a manifest
/// of another format must stop it there. Read as "no manifest", the rebuild
/// would republish the old store in the current format and drop what only the
/// manifest held (restrictions, retention floor, blob GC state): a migration
/// done silently and lossily.
#[test]
fn repair_refuses_a_store_of_another_format_version() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let fs = crate::fs::StdFs;
    fs.create_dir_all(&dir.path().join(crate::file::TABLES_FOLDER))?;
    write_manifest_labelled(dir.path(), &fs, 5)?;

    let err = crate::Config::new(
        dir.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .repair()
    .expect_err("repair must not rebuild a V5 store");
    assert!(
        matches!(err, crate::Error::InvalidVersion(5)),
        "expected InvalidVersion(5), got {err:?}",
    );
    Ok(())
}
