// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Trees with tables that list lost key ranges or hold lost values: every kind
//! of read is held against what was written, before and after the compactions,
//! repairs and reopens that must carry the marks along.

use crate::{
    AbstractTree, AnyTree, Config, DamagedRange, Error, Guard, InternalValue, KvSeparationOptions,
    SeqNo, SequenceNumberCounter, Table, ValueType,
    blob_tree::field_row::{FIRST_FIELD_COLUMN, RowCell, RowField, encode_row},
    compaction::{
        MoveDown, PullDown,
        filter::{CompactionFilter, Context, Factory, ItemAccessor, Verdict},
    },
    config::BlockSizePolicy,
    resumable::Step,
    version::recovery::{log_id_of, snapshot_id_of},
};
use alloc::sync::Arc;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use test_log::test;

/// Losses met by the less common readers and by compactions.
mod other_readers;

const KEYS: u32 = 120;
/// The keys whose second versions were lost.
const LOST: RangeInclusive<u32> = 40..=49;
/// Above every seqno a scene writes.
const ABOVE_ALL: SeqNo = 1_000_000;

fn key(i: u32) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

fn index_of(key: &[u8]) -> u32 {
    core::str::from_utf8(&key[3..]).unwrap().parse().unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Row,
    #[cfg(feature = "columnar")]
    Columnar,
}

const LAYOUTS: &[Layout] = &[
    Layout::Row,
    #[cfg(feature = "columnar")]
    Layout::Columnar,
];

impl Layout {
    fn apply(self, config: Config) -> Config {
        let config = config.data_block_size_policy(BlockSizePolicy::all(512));
        match self {
            Self::Row => config,
            #[cfg(feature = "columnar")]
            Self::Columnar => config
                .columnar_row_group_size_policy(BlockSizePolicy::all(1_024))
                .with_runtime_config(crate::runtime_config::RuntimeConfig {
                    columnar: true,
                    ..Default::default()
                }),
        }
    }
}

type Configure = Box<dyn Fn(Config) -> Config>;

/// The versions of a key from the oldest, a delete without a value.
type Versions = Vec<(SeqNo, Option<Vec<u8>>)>;

/// A tree, and every version written to it that was not lost.
struct Scene {
    folder: tempfile::TempDir,
    configure: Configure,
    tree: Option<AnyTree>,
    written: BTreeMap<u32, Versions>,
    seqno: SeqNo,
}

impl Scene {
    fn new(configure: impl Fn(Config) -> Config + 'static) -> crate::Result<Self> {
        let mut scene = Self {
            folder: tempfile::tempdir()?,
            configure: Box::new(configure),
            tree: None,
            written: BTreeMap::new(),
            // Below every write there is a snapshot that sees none.
            seqno: 1,
        };
        scene.reopen()?;
        Ok(scene)
    }

    fn config(&self) -> Config {
        (self.configure)(Config::new(
            self.folder.path(),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        ))
    }

    fn tree(&self) -> &AnyTree {
        self.tree.as_ref().unwrap()
    }

    fn reopen(&mut self) -> crate::Result<()> {
        self.close();
        self.tree = Some(self.config().open()?);
        Ok(())
    }

    fn close(&mut self) {
        if let Some(tree) = self.tree.take() {
            assert!(tree.close().is_closed(), "a part of the tree is held");
        }
    }

    fn note(&mut self, i: u32, value: Option<Vec<u8>>) -> SeqNo {
        let seqno = self.seqno;
        self.written.entry(i).or_default().push((seqno, value));
        self.seqno += 1;
        seqno
    }

    /// A value no other version has. Those of [`LOST`] fill several outputs of
    /// 1 KiB.
    fn value(&self, i: u32) -> Vec<u8> {
        format!("{i:06}@{:06}-", self.seqno).repeat(20).into_bytes()
    }

    fn put(&mut self, i: u32) {
        let value = self.value(i);
        let seqno = self.note(i, Some(value.clone()));
        self.tree().insert(key(i), value, seqno);
    }

    fn delete(&mut self, i: u32) {
        let seqno = self.note(i, None);
        self.tree().remove(key(i), seqno);
    }

    /// Deletes the keys from `from` up to, not including, `to`.
    fn delete_range(&mut self, from: u32, to: u32) {
        self.tree().remove_range(key(from), key(to), self.seqno);
        for i in from..to {
            self.written.entry(i).or_default().push((self.seqno, None));
        }
        self.seqno += 1;
    }

    fn flush(&self) -> crate::Result<()> {
        self.tree().flush_active_memtable(0)
    }

    fn compact_all(&self) -> crate::Result<()> {
        self.tree().major_compact(u64::MAX, ABOVE_ALL)?;
        Ok(())
    }

    /// Adds a table of `rows` that lists `lost` as the newest one of level 0.
    fn register(&self, rows: Vec<InternalValue>, lost: &[DamagedRange]) -> crate::Result<()> {
        let tree = self.tree();
        let config = tree.tree_config();
        let id = tree.get_next_table_id();
        let path = config
            .path
            .join(crate::file::TABLES_FOLDER)
            .join(id.to_string());
        let mut writer = crate::table::Writer::new(path.clone(), id, 0, config.fs.clone())?
            .use_data_block_size(512)
            .use_locator(crate::config::LocatorPolicyEntry::Enabled {
                precision: crate::config::LocatorPrecision::Entry,
                block_id_bits: None,
                slot_bits: None,
            });
        for range in lost {
            writer.write_damaged_range(range.clone());
        }
        for row in rows {
            writer.write(row)?;
        }
        let (_, checksum) = writer.finish()?.expect("the table is not empty");
        let table = Table::recover(crate::table::RecoverParams::new(
            path,
            checksum,
            id,
            config.fs.clone(),
            config.comparator.clone(),
            config.cache.clone(),
        ))?;
        tree.register_tables(
            &[table],
            None,
            None,
            &[],
            0,
            false,
            &crate::abstract_tree::KeptFiles::default(),
        )
    }

    fn truth(&self, i: u32, snapshot: SeqNo) -> Option<&[u8]> {
        self.written
            .get(&i)?
            .iter()
            .rev()
            .find(|(seqno, _)| *seqno < snapshot)?
            .1
            .as_deref()
    }

    /// Checks each kind of read at `snapshot`: the keys of `lost` fail as
    /// damaged, every other one answers what was written.
    fn check(&self, snapshot: SeqNo, lost: &BTreeSet<u32>) -> crate::Result<()> {
        let tree = self.tree();
        let mut intact = Vec::new();
        for i in 0..KEYS {
            let truth = self.truth(i, snapshot);
            let read = tree.get(key(i), snapshot);
            if lost.contains(&i) {
                assert_damaged_at(i, &read);
                assert_damaged_at(i, &tree.multi_get([key(i)], snapshot));
                assert_damaged_at(i, &tree.size_of(key(i), snapshot));
                assert_damaged_at(i, &tree.get_pinned(key(i), snapshot));
                assert_damaged_at(i, &tree.contains_key(key(i), snapshot));
                continue;
            }
            assert_eq!(read?.as_deref(), truth, "key {i}");
            let pinned = tree.get_pinned(key(i), snapshot)?;
            assert_eq!(pinned.as_ref().map(AsRef::as_ref), truth, "key {i}");
            assert_eq!(tree.contains_key(key(i), snapshot)?, truth.is_some());
            intact.push(i);
        }
        let batch = tree.multi_get(intact.iter().map(|&i| key(i)), snapshot)?;
        for (&i, read) in intact.iter().zip(&batch) {
            assert_eq!(read.as_deref(), self.truth(i, snapshot), "key {i}, batched");
        }

        let expected: Vec<_> = intact
            .iter()
            .filter_map(|&i| Some((i, self.truth(i, snapshot)?.to_vec())))
            .collect();
        for backward in [false, true] {
            let items = tree.iter(snapshot, None);
            let items: Box<dyn Iterator<Item = _>> = if backward {
                Box::new(items.rev())
            } else {
                Box::new(items)
            };
            let mut rows = Vec::new();
            let mut failures = 0;
            for item in items {
                match item.into_inner() {
                    Ok((key, value)) => rows.push((index_of(&key), value.to_vec())),
                    Err(Error::Damaged(range)) => {
                        // It comes where the range begins, from the scan's side.
                        if let Some((last, _)) = rows.last() {
                            if backward {
                                assert!(range.end_key().as_ref() <= key(*last).as_slice());
                            } else {
                                assert!(range.start().as_ref() >= key(*last).as_slice());
                            }
                        }
                        failures += 1;
                    }
                    Err(e) => return Err(e),
                }
            }
            if backward {
                rows.reverse();
            }
            assert_eq!(rows, expected, "backward: {backward}");
            assert_eq!(failures == 0, lost.is_empty(), "backward: {backward}");
        }

        // Met from both ends at once, the scan returns the same rows.
        let mut items = tree.iter(snapshot, None);
        let (mut front, mut back, mut failed) = (Vec::new(), Vec::new(), false);
        for turn in 0.. {
            let from_front = turn % 3 != 0;
            let item = if from_front {
                items.next()
            } else {
                items.next_back()
            };
            let Some(item) = item else { break };
            match item.into_inner() {
                Ok((key, _)) if from_front => front.push(index_of(&key)),
                Ok((key, _)) => back.push(index_of(&key)),
                Err(Error::Damaged(_)) => failed = true,
                Err(e) => return Err(e),
            }
        }
        front.extend(back.into_iter().rev());
        assert!(front.iter().eq(expected.iter().map(|(i, _)| i)));
        assert_eq!(failed, !lost.is_empty());
        Ok(())
    }
}

#[track_caller]
fn assert_damaged_at<T: core::fmt::Debug>(i: u32, read: &crate::Result<T>) {
    let Err(Error::Damaged(range)) = read else {
        panic!("key {i} is lost and reads as {read:?}");
    };
    let comparator = crate::comparator::default_comparator();
    assert!(
        range
            .highest_lost_of(&key(i), comparator.as_ref())
            .is_some(),
        "key {i} fails with a range it is not in: {range}"
    );
}

fn lost_keys() -> BTreeSet<u32> {
    LOST.collect()
}

/// A first version of each key in the last level, and above it a table with a
/// second one of the even keys, every fifth of them deleted, that lost those of
/// [`LOST`]. Returns the scene and the seqno the second versions start at.
fn marked_with(configure: impl Fn(Config) -> Config + 'static) -> crate::Result<(Scene, SeqNo)> {
    let mut scene = Scene::new(configure)?;
    for i in 0..KEYS {
        scene.put(i);
    }
    scene.flush()?;
    scene.tree().compact(Arc::new(PullDown(0, 6)), 0)?;
    let second = scene.seqno;
    let mut rows = Vec::new();
    for i in (0..KEYS).step_by(2) {
        if LOST.contains(&i) {
            scene.seqno += 1;
            continue;
        }
        let value = (i % 10 != 4).then(|| scene.value(i));
        let seqno = scene.note(i, value.clone());
        let value_type = if value.is_some() {
            ValueType::Value
        } else {
            ValueType::Tombstone
        };
        rows.push(InternalValue::from_components(
            key(i),
            value.unwrap_or_default(),
            seqno,
            value_type,
        ));
    }
    let lost = DamagedRange::new(
        key(*LOST.start()).into(),
        key(*LOST.end()).into(),
        second,
        scene.seqno - 1,
    );
    scene.register(rows, &[lost])?;
    Ok((scene, second))
}

fn marked(layout: Layout) -> crate::Result<(Scene, SeqNo)> {
    marked_with(move |config| layout.apply(config))
}

/// A read of a key with a lost version fails instead of answering with the
/// older one, which a snapshot below the loss still reads. The marks are
/// carried through moves, merges, a split into many outputs and reopens.
#[test]
fn reads_over_a_lost_range_never_answer_with_an_older_version() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, second) = marked(layout)?;
        let lost = lost_keys();
        let check = |scene: &Scene| -> crate::Result<()> {
            scene.check(SeqNo::MAX, &lost)?;
            scene.check(second, &BTreeSet::new())
        };
        check(&scene)?;
        assert_eq!(scene.tree().damaged_ranges()?.len(), 1);

        scene.tree().compact(Arc::new(PullDown(0, 3)), 0)?;
        check(&scene)?;
        scene.tree().compact(Arc::new(MoveDown(3, 4)), 0)?;
        check(&scene)?;
        scene.reopen()?;
        check(&scene)?;
        // Outputs smaller than the range: each lists its part.
        scene.tree().major_compact(1_024, 0)?;
        assert!(scene.tree().table_count() > 4, "{layout:?}");
        assert!(scene.tree().damaged_ranges()?.len() > 1, "{layout:?}");
        check(&scene)?;
        scene.reopen()?;
        check(&scene)?;
        for _ in 0..2 {
            scene.compact_all()?;
            scene.check(SeqNo::MAX, &lost)?;
            scene.reopen()?;
            scene.check(SeqNo::MAX, &lost)?;
        }
    }
    Ok(())
}

/// A compaction split between threads writes each part of a range where its
/// keys go.
#[test]
fn split_compaction_carries_each_part_of_a_lost_range() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, _) = marked_with(move |config| {
            layout
                .apply(config)
                .compaction_threads(4)
                .subcompaction_min_bytes(0)
        })?;
        // Many tables in the last level: where the next compaction splits.
        scene.tree().major_compact(1_024, 0)?;
        assert!(scene.tree().table_count() > 4);
        for i in (0..KEYS).filter(|i| !LOST.contains(i)) {
            scene.put(i);
        }
        scene.flush()?;
        scene.tree().major_compact(u64::MAX, 0)?;
        assert!(scene.tree().table_count() > 1, "self-check: it was split");
        scene.check(SeqNo::MAX, &lost_keys())?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost_keys())?;
    }
    Ok(())
}

/// A write or delete newer than what was lost reads as usual, also once it lies
/// in the last level, where a seqno no reader can tell apart is zeroed.
#[test]
fn newer_write_over_a_lost_range_reads_as_usual() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, _) = marked(layout)?;
        let mut lost = lost_keys();
        scene.put(*LOST.start());
        scene.delete(*LOST.end());
        lost.remove(LOST.start());
        lost.remove(LOST.end());
        scene.check(SeqNo::MAX, &lost)?;
        scene.flush()?;
        scene.check(SeqNo::MAX, &lost)?;
        for _ in 0..2 {
            scene.compact_all()?;
            scene.check(SeqNo::MAX, &lost)?;
            scene.reopen()?;
            scene.check(SeqNo::MAX, &lost)?;
        }
    }
    Ok(())
}

/// Deleting a lost range fills it at once, half of it that half, and the record
/// goes with the compaction past the deletion.
#[test]
fn remove_range_clears_a_lost_range() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, _) = marked(layout)?;
        scene.delete_range(45, LOST.end() + 1);
        let half: BTreeSet<_> = (*LOST.start()..45).collect();
        scene.check(SeqNo::MAX, &half)?;
        scene.flush()?;
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &half)?;
        assert_ne!(scene.tree().damaged_ranges()?, []);

        scene.delete_range(*LOST.start(), 45);
        scene.check(SeqNo::MAX, &BTreeSet::new())?;
        for i in LOST {
            scene.put(i);
        }
        scene.flush()?;
        // A watermark that a reader below the deletion holds back keeps it.
        scene.tree().major_compact(u64::MAX, 0)?;
        assert_ne!(scene.tree().damaged_ranges()?, []);
        scene.compact_all()?;
        assert_eq!(scene.tree().damaged_ranges()?, [], "{layout:?}");
        scene.check(SeqNo::MAX, &BTreeSet::new())?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &BTreeSet::new())?;
    }
    Ok(())
}

struct Concat;

impl crate::MergeOperator for Concat {
    fn merge(
        &self,
        _key: &[u8],
        base: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> crate::Result<crate::UserValue> {
        let mut value = base.unwrap_or(b"none").to_vec();
        for operand in operands {
            value.extend_from_slice(operand);
        }
        Ok(value.into())
    }
}

/// Resumes a multi-get until it is done, running all it asks for.
fn run_to_end(mut step: Step) -> crate::Result<Vec<Option<crate::UserValue>>> {
    loop {
        let mut read = match step {
            Step::Done(values) => return values,
            Step::Pending(read) => read,
        };
        for job in read.take_jobs() {
            let outcome = job.run();
            read.complete_job(outcome);
        }
        for mut block in read.take_reads() {
            let result = block.buf.read_from(block.file.as_ref(), block.offset);
            read.complete_read(block.tag, result, block.buf);
        }
        step = read.resume();
    }
}

/// Operands over a lost version may merge onto it: the merge fails, unless a
/// put over the loss ends the chain first. Every read agrees, with the operands
/// in memory, in a table and past a compaction.
#[test]
fn merge_chain_that_reaches_a_lost_version_fails() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, _) = marked_with(move |config| {
            layout
                .apply(config)
                .with_merge_operator(Some(Arc::new(Concat)))
        })?;
        let (reaches, put) = (*LOST.start(), *LOST.end());
        scene.put(put);
        let mut merged = scene.truth(put, SeqNo::MAX).unwrap().to_vec();
        merged.extend_from_slice(b"+");
        for i in [reaches, put] {
            scene.tree().merge(key(i), b"+", scene.seqno);
        }
        scene.seqno += 1;

        for step in 0..3 {
            let tree = scene.tree();
            let all = SeqNo::MAX;
            assert_damaged_at(reaches, &tree.get(key(reaches), all));
            assert_eq!(tree.get(key(put), all)?.as_deref(), Some(&merged[..]));
            let batch = |i: u32| tree.multi_get([key(1), key(3), key(i)], all);
            assert_damaged_at(reaches, &batch(reaches));
            assert_eq!(batch(put)?[2].as_deref(), Some(&merged[..]));
            let suspended = |i: u32| run_to_end(tree.start_multi_get([key(1), key(i)], all)?);
            assert_damaged_at(reaches, &suspended(reaches));
            assert_eq!(suspended(put)?[1].as_deref(), Some(&merged[..]));

            let value = |item: crate::IterGuardImpl| item.into_inner().map(|(_, v)| v.to_vec());
            for i in [reaches, put] {
                let one = || key(i)..=key(i);
                let mut moved = tree.range_seekable(one(), all, None);
                moved.seek_to(&key(i));
                let moved: Vec<_> = moved
                    .map(|item| item.into_inner().map(|(_, v)| v.to_vec()))
                    .collect();
                let scans: [Vec<_>; 3] = [
                    tree.range(one(), all, None).map(value).collect(),
                    tree.range(one(), all, None).rev().map(value).collect(),
                    moved,
                ];
                for scan in scans {
                    let as_expected = if i == reaches {
                        matches!(&scan[..], [Err(Error::Damaged(_))])
                    } else {
                        matches!(&scan[..], [Ok(value)] if *value == merged)
                    };
                    assert!(as_expected, "{layout:?}, step {step}, key {i}: {scan:?}");
                }
            }
            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
    }
    Ok(())
}

/// What a scan's overlay holds over a lost range ends the loss only from the
/// cutoff that shows it.
#[test]
fn overlay_over_a_lost_range_ends_it_once_seen() -> crate::Result<()> {
    let (scene, _) = marked(Layout::Row)?;
    let (deleted, put) = (*LOST.start(), *LOST.end());
    let overlay = Arc::new(crate::Memtable::new(
        999,
        crate::comparator::default_comparator(),
    ));
    let _ =
        overlay.insert_range_tombstone(key(deleted).into(), key(deleted + 1).into(), scene.seqno);
    overlay.insert(InternalValue::from_components(
        key(put),
        b"new",
        scene.seqno,
        ValueType::Value,
    ));
    let scan = |i: u32, cutoff: SeqNo| -> Vec<_> {
        scene
            .tree()
            .range(
                key(i)..=key(i),
                SeqNo::MAX,
                Some((Arc::clone(&overlay), cutoff)),
            )
            .map(|item| item.into_inner().map(|(_, v)| v.to_vec()))
            .collect()
    };
    for i in [deleted, put] {
        let met = scan(i, scene.seqno);
        assert!(matches!(&met[..], [Err(Error::Damaged(_))]), "{met:?}");
    }
    assert!(scan(deleted, scene.seqno + 1).is_empty());
    let met = scan(put, scene.seqno + 1);
    assert!(
        matches!(&met[..], [Ok(value)] if value == b"new"),
        "{met:?}"
    );
    Ok(())
}

/// An overlay with a cutoff past the scan's snapshot ends what the scan sees of
/// a loss that reaches above it: its row and its deletion answer for their keys
/// within a longer range as they do for the keys alone.
#[test]
fn overlay_newer_than_the_snapshot_ends_a_loss_that_reaches_above_it() -> crate::Result<()> {
    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    let range = DamagedRange::new(key(40).into(), key(42).into(), 5, 100);
    scene.register(Vec::new(), &[range])?;
    let overlay = Arc::new(crate::Memtable::new(
        999,
        crate::comparator::default_comparator(),
    ));
    let _ = overlay.insert_range_tombstone(key(40).into(), key(41).into(), 20);
    overlay.insert(InternalValue::from_components(
        key(41),
        b"new",
        20,
        ValueType::Value,
    ));
    let scan = |from: u32, to: u32| -> Vec<_> {
        scene
            .tree()
            .range(key(from)..key(to), 10, Some((Arc::clone(&overlay), 21)))
            .map(|item| item.into_inner().map(|(key, _)| index_of(&key)))
            .collect()
    };
    // The row lies in the range, and key 42 is lost.
    let met = scan(39, 43);
    assert!(
        matches!(
            &met[..],
            [Ok(41), Err(Error::Damaged(_))] | [Err(Error::Damaged(_)), Ok(41)]
        ),
        "{met:?}"
    );
    // Deleted whole, the range is no loss.
    let _ = overlay.insert_range_tombstone(key(39).into(), key(50).into(), 19);
    let met = scan(39, 45);
    assert!(matches!(&met[..], [Ok(41)]), "{met:?}");
    Ok(())
}

/// A compaction that takes what a tombstone deleted out of a lost range leaves
/// nothing to fail the snapshots below the tombstone with, so they are refused.
#[test]
fn compaction_past_a_deleted_loss_refuses_the_snapshots_below_the_deletion() -> crate::Result<()> {
    for alone in [false, true] {
        let mut scene = Scene::new(|config| Layout::Row.apply(config))?;
        // Snapshots are refused up to the newest install at most.
        scene.tree().tree_config().seqno.fetch_max(1_000);
        // An older version lies below the loss, outside the compaction, in a
        // table the deletion does not cover whole.
        scene.put(43);
        scene.put(60);
        scene.flush()?;
        scene.tree().compact(Arc::new(PullDown(0, 6)), 0)?;
        let below = scene.tree().get(key(43), 15)?;
        assert_eq!(below.as_deref(), scene.truth(43, 15), "self-check");
        let range = DamagedRange::new(key(40).into(), key(49).into(), 3, 5);
        scene.register(Vec::new(), &[range])?;
        if alone {
            scene.tree().compact(Arc::new(MoveDown(0, 3)), 0)?;
        }
        scene.seqno = 20;
        scene.delete_range(42, 45);
        scene.flush()?;
        assert_damaged_at(43, &scene.tree().get(key(43), 15));

        // The table of the loss by itself, or with the one of the deletion.
        let from = if alone { 3 } else { 0 };
        scene.tree().compact(Arc::new(PullDown(from, 4)), 30)?;
        assert_eq!(scene.tree().damaged_ranges()?.len(), 2, "alone: {alone}");
        let read = scene.tree().get(key(43), 15);
        assert!(
            matches!(read, Err(Error::SnapshotBelowRetention { .. })),
            "alone: {alone}: {read:?}"
        );
        assert_eq!(scene.tree().get(key(43), SeqNo::MAX)?, None);
        assert_damaged_at(45, &scene.tree().get(key(45), SeqNo::MAX));
    }
    Ok(())
}

/// 400 KB no codec shortens.
fn incompressible() -> Vec<u8> {
    let mut state = 1u64;
    core::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    })
    .take(50_000)
    .flatten()
    .collect()
}

/// Tombstones of tables a compaction does not read cut a range its input lost
/// into many parts: the bound it is admitted by covers the table listing them.
#[test]
fn compaction_bound_covers_the_parts_a_lost_range_is_cut_into() -> crate::Result<()> {
    const CUT: u32 = 4_000;
    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    let range = DamagedRange::new(key(0).into(), key(CUT).into(), 1, 5);
    // Its value makes its level the largest one.
    let row = InternalValue::from_components(key(CUT + 1), incompressible(), 6, ValueType::Value);
    scene.register(vec![row], &[range])?;
    scene.tree().compact(Arc::new(MoveDown(0, 3)), 0)?;
    for i in (0..CUT).step_by(2) {
        scene.tree().remove_range(key(i), key(i + 1), 20);
    }
    scene.flush()?;
    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("no blob files");
    };
    let (bound, _) =
        crate::compaction::worker::full_compaction_demand(tree, &tree.current_version())?;
    scene.tree().compact(Arc::new(PullDown(3, 6)), ABOVE_ALL)?;
    assert_eq!(scene.tree().damaged_ranges()?.len(), CUT as usize / 2);
    let mut written = 0;
    for table in tree.current_version().iter_tables() {
        if table.lists_damage() {
            written += table.live_file_size()?;
        }
    }
    assert!(written <= bound, "{written} bytes written, {bound} bounded");
    Ok(())
}

/// Merges level 3 into the last one without the tables that lie there.
struct PastLastLevel;

impl crate::compaction::CompactionStrategy for PastLastLevel {
    fn get_name(&self) -> &'static str {
        "PastLastLevel"
    }

    fn choose(
        &self,
        version: &crate::version::Version,
        _: &Config,
        _: &crate::compaction::state::CompactionState,
    ) -> crate::compaction::Choice {
        crate::compaction::Choice::Merge(crate::compaction::Input {
            table_ids: version.level(3).unwrap().list_ids(),
            dest_level: 6,
            canonical_level: 6,
            target_size: 64_000_000,
        })
    }
}

/// A compaction split between threads cuts a range where its parts meet, at
/// keys of tables it does not read: the bound covers an output for each part
/// and the length of those keys.
#[test]
fn compaction_bound_covers_a_lost_range_split_between_threads() -> crate::Result<()> {
    let scene = Scene::new(|config| {
        Layout::Row
            .apply(config)
            .compaction_threads(4)
            .subcompaction_min_bytes(0)
    })?;
    for i in [10, 20, 30, 40] {
        let mut long = key(i);
        long.resize(30_000, b'x');
        let row = InternalValue::from_components(long, b"", 1, ValueType::Value);
        scene.register(vec![row], &[])?;
    }
    scene.tree().compact(Arc::new(MoveDown(0, 6)), 0)?;
    let range = DamagedRange::new(key(0).into(), key(50).into(), 2, 5);
    // Its value makes its level the largest one.
    let row = InternalValue::from_components(key(60), incompressible(), 6, ValueType::Value);
    scene.register(vec![row], &[range])?;
    scene.tree().compact(Arc::new(MoveDown(0, 3)), 0)?;

    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("no blob files");
    };
    let (bound, _) =
        crate::compaction::worker::full_compaction_demand(tree, &tree.current_version())?;
    scene.tree().compact(Arc::new(PastLastLevel), 0)?;
    let mut parts = 0;
    let mut written = 0;
    for table in tree.current_version().iter_tables() {
        if table.lists_damage() {
            parts += 1;
            written += table.live_file_size()?;
        }
    }
    assert_eq!(parts, 4, "self-check: it was split");
    assert!(written <= bound, "{written} bytes written, {bound} bounded");
    Ok(())
}

/// A table whose lost seqnos leave the seqno space at the seqno it was ingested
/// at is refused.
#[test]
fn table_whose_lost_seqnos_overflow_at_its_base_does_not_open() -> crate::Result<()> {
    let scene = Scene::new(|config| Layout::Row.apply(config))?;
    let range = DamagedRange::new(key(40).into(), key(49).into(), 2, 5);
    scene.register(Vec::new(), &[range])?;
    let version = scene.tree().current_version();
    let table = version.iter_tables().next().unwrap();
    let config = scene.tree().tree_config();
    let recover = |base: SeqNo| {
        let mut params = crate::table::RecoverParams::new(
            (*table.path).clone(),
            table.checksum(),
            table.id(),
            config.fs.clone(),
            config.comparator.clone(),
            config.cache.clone(),
        );
        params.global_seqno = base;
        Table::recover(params)
    };
    let raised = recover(1_000)?;
    assert_eq!(
        raised.listed_damaged_ranges().collect::<Vec<_>>(),
        [DamagedRange::new(
            key(40).into(),
            key(49).into(),
            1_002,
            1_005
        )]
    );
    let refused = recover(SeqNo::MAX - 4).map(|_| ());
    assert!(
        matches!(refused, Err(Error::InvalidHeader(_))),
        "{refused:?}"
    );
    Ok(())
}

/// A query for changes whose window holds a lost one says so, and any other
/// answers.
#[test]
fn change_queries_fail_when_their_window_meets_a_loss() -> crate::Result<()> {
    let (scene, second) = marked(Layout::Row)?;
    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("no blob files");
    };
    let since = tree.scan_since_seqno(second).map(|_| ());
    assert!(matches!(since, Err(Error::Damaged(_))), "{since:?}");
    assert_eq!(tree.scan_since_seqno(scene.seqno)?.count(), 0);

    let changed = |from: u32, to: u32, window: (SeqNo, SeqNo)| {
        tree.has_changed_in_range(key(from)..key(to), window.0, window.1, |_| {
            Ok(crate::ChangeVerdict::Skip)
        })
    };
    let (first, last) = (*LOST.start(), *LOST.end());
    let met = changed(first, last, (second, scene.seqno));
    assert!(matches!(met, Err(Error::Damaged(_))), "{met:?}");
    assert!(!changed(last + 1, KEYS, (second, scene.seqno))?);
    assert!(!changed(first, last, (scene.seqno, scene.seqno + 5))?);
    Ok(())
}

/// A projected scan returns batches, with no place for a lost range among them:
/// it fails when its keys and snapshot meet one, and only then.
#[cfg(feature = "columnar")]
#[test]
fn projected_scan_fails_only_over_a_lost_range() -> crate::Result<()> {
    let (scene, second) = marked(Layout::Columnar)?;
    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("no blob files");
    };
    let rows = |from: u32, to: u32, snapshot: SeqNo| {
        let bounds = crate::UserKey::from(key(from))..crate::UserKey::from(key(to));
        let projection = &[crate::table::columnar::COL_USER_KEY][..];
        let mut rows = 0;
        for batch in tree.columnar_scan(projection, None, snapshot, bounds)? {
            rows += batch?.row_count as usize;
        }
        crate::Result::Ok(rows)
    };
    let (first, last) = (*LOST.start(), *LOST.end());
    let met = rows(first - 5, last + 5, SeqNo::MAX);
    assert!(matches!(met, Err(Error::Damaged(_))), "{met:?}");
    for (from, to, snapshot) in [
        (0, first, SeqNo::MAX),
        (last + 1, KEYS, SeqNo::MAX),
        (0, KEYS, second),
    ] {
        let written = (from..to)
            .filter(|&i| scene.truth(i, snapshot).is_some())
            .count();
        assert_eq!(rows(from, to, snapshot)?, written);
    }
    Ok(())
}

/// Closes the scene, removes its manifest and repairs it.
fn repair_without_manifest(scene: &mut Scene) -> crate::Result<crate::RepairReport> {
    scene.close();
    let mut removed = 0;
    for entry in std::fs::read_dir(scene.folder.path())? {
        let entry = entry?;
        let name = entry.file_name().into_string().unwrap();
        if snapshot_id_of(&name).is_some() || log_id_of(&name).is_some() {
            std::fs::remove_file(entry.path())?;
            removed += 1;
        }
    }
    assert!(removed > 0, "self-check: there was a manifest");
    let report = scene.config().repair_with_salvage(true)?;
    scene.reopen()?;
    Ok(report)
}

/// Inverts 40 bytes in the block of `table` the key `i` lies in.
fn damage_block_of(table: &Table, i: u32) -> crate::Result<()> {
    let at = usize::try_from(table.punch_offset_for(&key(i))? + 40).unwrap();
    let mut bytes = std::fs::read(&*table.path)?;
    for byte in &mut bytes[at..at + 40] {
        *byte ^= 0xFF;
    }
    std::fs::write(&*table.path, bytes)?;
    Ok(())
}

/// The marks lie in the tables, so a manifest rebuilt from them keeps the
/// losses, and so does the salvaged copy of a table damaged once more.
#[test]
fn repair_after_manifest_loss_keeps_the_lost_ranges() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let (mut scene, _) = marked(layout)?;
        scene.tree().compact(Arc::new(PullDown(0, 3)), 0)?;
        let listed = scene.tree().damaged_ranges()?;
        let report = repair_without_manifest(&mut scene)?;
        assert_eq!((report.unreadable, report.salvaged), (0, 0), "{report:?}");
        scene.check(SeqNo::MAX, &lost_keys())?;

        let version = scene.tree().current_version();
        let table = version.iter_tables().find(|t| t.lists_damage()).unwrap();
        damage_block_of(table, 100)?;
        drop(version);
        let report = repair_without_manifest(&mut scene)?;
        assert_eq!(report.salvaged, 1, "{layout:?}: {report:?}");
        assert_eq!(scene.tree().damaged_ranges()?, listed);
        for i in LOST {
            assert_damaged_at(i, &scene.tree().get(key(i), SeqNo::MAX));
        }
    }
    Ok(())
}

/// Integrity checks find nothing wrong with tables that list what was lost.
#[test]
fn verify_integrity_passes_over_a_tree_with_marks() -> crate::Result<()> {
    let (scene, _) = marked(Layout::Row)?;
    let tree = scene.tree();
    let report = crate::verify::verify_integrity(tree);
    assert!(report.is_ok(), "{report:?}");
    let report = crate::verify::verify_block_checksums(tree);
    assert!(report.is_ok() && !report.has_warnings(), "{report:?}");
    crate::verify::verify_kv_checksums(tree)
}

/// A table of marks alone has a row only for its index. No read, merge or
/// repair takes it for one of the tree's, not even when its block is damaged.
#[test]
fn made_up_row_of_a_table_of_marks_alone_shows_nowhere() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |config| layout.apply(config))?;
        for i in 0..KEYS {
            scene.put(i);
        }
        scene.flush()?;
        // The versions the first key of the range has were read back.
        let (first, last) = (*LOST.start(), *LOST.end());
        let highest = scene.seqno;
        scene.seqno += 1;
        let range =
            DamagedRange::new(key(first).into(), key(last).into(), 1, highest).with_start_below(1);
        scene.register(Vec::new(), &[range])?;
        let lost: BTreeSet<_> = (first + 1..=last).collect();

        let alone = |scene: &Scene| {
            let version = scene.tree().current_version();
            let table = version.iter_tables().find(|t| t.holds_marks_alone());
            table.cloned().expect("a table of marks alone")
        };
        assert_eq!(alone(&scene).tombstone_count(), 0);
        // Its locator and index lead to no row, and that is no defect of it.
        if let Err((gate, e)) = alone(&scene).verify_reconcile_gates(None, false) {
            panic!("{layout:?}: {gate:?}: {e}");
        }
        scene.check(SeqNo::MAX, &lost)?;
        damage_block_of(&alone(&scene), first)?;
        scene.check(SeqNo::MAX, &lost)?;
        let listed = scene.tree().damaged_ranges()?;
        let report = repair_without_manifest(&mut scene)?;
        assert_eq!(report.salvaged, 1, "{layout:?}: {report:?}");
        assert_eq!(scene.tree().damaged_ranges()?, listed);
        scene.check(SeqNo::MAX, &lost)?;

        damage_block_of(&alone(&scene), first)?;
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// Removes every row it is asked about.
#[derive(Clone)]
struct RemoveAll;

impl CompactionFilter for RemoveAll {
    fn filter_item(&mut self, _: ItemAccessor<'_>, _: &Context) -> crate::Result<Verdict> {
        Ok(Verdict::Remove)
    }
}

impl Factory for RemoveAll {
    fn name(&self) -> &'static str {
        "remove-all"
    }

    fn make_filter(&self, _: &Context) -> Box<dyn CompactionFilter> {
        Box::new(self.clone())
    }
}

/// A value lost on its own keeps its key: reads of the value fail, the key is
/// there, compactions carry the entry, and no filter is asked about it.
#[test]
fn lost_value_keeps_its_key_and_fails_its_reads() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let configure = move |config| {
            layout
                .apply(config)
                .with_kv_separation(Some(KvSeparationOptions::default()))
        };
        let mut scene = Scene::new(configure)?;
        let row = |i: u32, value: &[u8], value_type| {
            InternalValue::from_components(key(i), value, SeqNo::from(i), value_type)
        };
        scene.register(
            vec![
                row(1, b"one", ValueType::Value),
                row(2, b"", ValueType::DamagedValue),
                row(3, b"three", ValueType::Value),
            ],
            &[],
        )?;
        for round in 0..3 {
            let tree = scene.tree();
            let all = SeqNo::MAX;
            assert_damaged_at(2, &tree.get(key(2), all));
            assert_damaged_at(2, &tree.get_pinned(key(2), all));
            assert_damaged_at(2, &tree.size_of(key(2), all));
            assert_damaged_at(2, &tree.multi_get([key(1), key(2), key(3)], all));
            assert!(tree.contains_key(key(2), all)?);
            assert_eq!(tree.damaged_ranges()?.len(), 1);
            let rows: Vec<_> = tree
                .iter(all, None)
                .map(|item| item.into_inner().map(|(_, v)| v.to_vec()))
                .collect();
            assert!(
                matches!(&rows[..], [Ok(one), Err(Error::Damaged(_)), Ok(three)]
                    if one == b"one" && three == b"three"),
                "{layout:?}, round {round}: {rows:?}"
            );
            let sizes: Vec<_> = tree.iter(all, None).map(Guard::size).collect();
            assert!(matches!(sizes[..], [Ok(3), Err(Error::Damaged(_)), Ok(5)]));
            scene.tree().major_compact(u64::MAX, 0)?;
            scene.reopen()?;
        }

        // Asked about the others alone, the filter leaves the lost value.
        scene.configure = Box::new(move |config| {
            configure(config).with_compaction_filter_factory(Some(Arc::new(RemoveAll)))
        });
        scene.reopen()?;
        scene.compact_all()?;
        let rows: Vec<_> = scene
            .tree()
            .iter(SeqNo::MAX, None)
            .map(|item| item.into_inner().map(|_| ()))
            .collect();
        assert!(matches!(rows[..], [Err(Error::Damaged(_))]), "{rows:?}");
    }
    Ok(())
}

/// Writes the rows `(key, seqno, value)` to the memtable of `tree`, a lost value
/// for `None`.
fn append(tree: &crate::Tree, rows: &[(u32, SeqNo, Option<&[u8]>)]) {
    for &(i, seqno, value) in rows {
        let value_type = value.map_or(ValueType::DamagedValue, |_| ValueType::Value);
        let _ = tree.append_entry(InternalValue::from_components(
            key(i),
            value.unwrap_or_default(),
            seqno,
            value_type,
        ));
    }
}

/// In a tree without blob files a lost value fails every read that returns
/// values, from the memtable and from a table, and its key is still listed.
#[test]
fn lost_value_in_a_tree_without_blob_files_fails_its_reads() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let scene = Scene::new(move |config| layout.apply(config))?;
        let AnyTree::Standard(tree) = scene.tree() else {
            unreachable!("no blob files");
        };
        append(
            tree,
            &[(1, 1, Some(b"one")), (2, 2, None), (3, 3, Some(b"three"))],
        );
        let all = SeqNo::MAX;
        for step in 0..3 {
            assert_damaged_at(2, &tree.get(key(2), all));
            assert_damaged_at(2, &tree.get_pinned(key(2), all));
            assert_damaged_at(2, &tree.size_of(key(2), all));
            assert_damaged_at(2, &tree.multi_get([key(1), key(2), key(3)], all));
            assert!(tree.contains_key(key(2), all)?);

            let value = |item: crate::IterGuardImpl| item.into_inner().map(|(_, v)| v.to_vec());
            let pair = |item: crate::Result<crate::KvPair>| item.map(|(_, v)| v.to_vec());
            let scans: [Vec<_>; 6] = [
                tree.iter(all, None).map(value).collect(),
                tree.prefix("key", all, None).map(value).collect(),
                tree.range_seekable(key(0).., all, None)
                    .map(value)
                    .collect(),
                tree.batch_range_scan([key(0)..key(9)], all, None)
                    .map(value)
                    .collect(),
                tree.create_iter(all, None)?.map(pair).collect(),
                tree.create_prefix("key", all, None)?.map(pair).collect(),
            ];
            for (kind, scan) in scans.iter().enumerate() {
                assert!(
                    matches!(&scan[..], [Ok(one), Err(Error::Damaged(_)), Ok(three)]
                        if one == b"one" && three == b"three"),
                    "{layout:?}, step {step}, scan {kind}: {scan:?}"
                );
            }
            let sizes: Vec<_> = tree.iter(all, None).map(Guard::size).collect();
            assert!(matches!(sizes[..], [Ok(3), Err(Error::Damaged(_)), Ok(5)]));
            let keys: crate::Result<Vec<_>> = tree.iter(all, None).map(Guard::key).collect();
            assert!(keys?.iter().map(|key| index_of(key)).eq(1..=3));
            let skipped = tree
                .iter(all, None)
                .nth(1)
                .unwrap()
                .into_inner_if(|_| false);
            assert!(matches!(skipped, Ok((_, None))), "{skipped:?}");

            if step == 0 {
                scene.flush()?;
            } else {
                scene.compact_all()?;
            }
        }
    }
    Ok(())
}

/// A projected scan that reads values fails at a lost one, wherever it lies and
/// whichever way the scan reads it, and one of the keys alone does not.
#[cfg(feature = "columnar")]
#[test]
fn projected_scan_of_values_fails_at_a_lost_one() -> crate::Result<()> {
    use crate::table::{
        columnar::{COL_SEQNO, COL_USER_KEY, COL_VALUE},
        columnar_predicate::{ColumnRangePredicate, PredicateApply},
    };

    for layout in [Layout::Row, Layout::Columnar] {
        for overwritten in [false, true] {
            let scene = Scene::new(move |config| layout.apply(config))?;
            let AnyTree::Standard(tree) = scene.tree() else {
                unreachable!("no blob files");
            };
            append(
                tree,
                &[(1, 1, Some(b"one")), (2, 2, None), (3, 3, Some(b"three"))],
            );
            if overwritten {
                // Two versions of a key: the scan has to tell them apart.
                append(tree, &[(3, 4, Some(b"new"))]);
            }
            let rows = |projection: &[u16], bounds: RangeInclusive<u32>, snapshot: SeqNo| {
                let bounds = crate::UserKey::from(key(*bounds.start()))
                    ..=crate::UserKey::from(key(*bounds.end()));
                let mut rows = 0;
                for batch in tree.columnar_scan(projection, None, snapshot, bounds)? {
                    rows += batch?.row_count as usize;
                }
                crate::Result::Ok(rows)
            };
            let all = SeqNo::MAX;
            let both = &[COL_USER_KEY, COL_VALUE][..];
            // The keys, of the rows whose `column_id` is not below the first.
            let judged = |column_id: u16| {
                let predicate = ColumnRangePredicate {
                    column_id,
                    lower: Some(key(0)),
                    upper: None,
                    apply: PredicateApply::Filter,
                };
                let bounds = crate::UserKey::from(key(0))..;
                let mut rows = 0;
                for batch in tree.columnar_scan(&[COL_USER_KEY], Some(&predicate), all, bounds)? {
                    rows += batch?.row_count as usize;
                }
                crate::Result::Ok(rows)
            };
            for step in 0..3 {
                for read in [
                    rows(both, 0..=9, all),
                    rows(&[COL_VALUE], 0..=9, all),
                    rows(both, 2..=3, all),
                    rows(both, 0..=9, 3),
                    judged(COL_VALUE),
                ] {
                    assert!(
                        matches!(read, Err(Error::Damaged(_))),
                        "{layout:?}, overwritten: {overwritten}, step {step}: {read:?}"
                    );
                }
                assert_eq!(rows(&[COL_USER_KEY], 0..=9, all)?, 3);
                assert_eq!(rows(&[COL_USER_KEY, COL_SEQNO], 0..=9, all)?, 3);
                assert_eq!(judged(COL_USER_KEY)?, 3);
                assert_eq!(rows(both, 3..=3, all)?, 1);
                assert_eq!(rows(both, 0..=9, 2)?, 1);
                if step == 0 {
                    scene.flush()?;
                } else {
                    scene.tree().major_compact(u64::MAX, 0)?;
                }
            }
            // Overwritten or deleted, the value is nobody's loss.
            append(tree, &[(2, 10, Some(b"two"))]);
            assert_eq!(rows(both, 0..=9, all)?, 3);
            tree.remove_range(key(2), key(3), 11);
            assert_eq!(rows(both, 0..=9, all)?, 2);
        }
    }
    Ok(())
}

/// Of a row of cells only the lost cell fails: the others and the row's size
/// still read, from row and columnar tables alike.
#[test]
fn lost_cell_fails_alone_in_its_row() -> crate::Result<()> {
    const WHOLE: u16 = FIRST_FIELD_COLUMN;
    const GONE: u16 = WHOLE + 1;
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |config| {
            layout
                .apply(config)
                .with_kv_separation(Some(KvSeparationOptions::default()))
        })?;
        let row = encode_row(&[
            RowField::bytes(WHOLE, RowCell::Value(b"small")),
            RowField::bytes(GONE, RowCell::Lost { size: 300 }),
        ])?;
        scene.register(
            vec![InternalValue::from_components(
                key(2),
                row,
                7,
                ValueType::CellRow,
            )],
            &[],
        )?;
        for _ in 0..3 {
            let AnyTree::Blob(tree) = scene.tree() else {
                unreachable!("a blob tree");
            };
            let cells = tree.get_cells(key(2), SeqNo::MAX)?.expect("the row exists");
            assert_eq!(cells.resolve(WHOLE)?.as_deref(), Some(&b"small"[..]));
            assert_damaged_at(2, &cells.resolve(GONE));
            assert_damaged_at(2, &cells.fields().map(|_| ()));
            drop(cells);
            assert_damaged_at(2, &tree.get(key(2), SeqNo::MAX));
            assert!(
                tree.size_of(key(2), SeqNo::MAX)?
                    .is_some_and(|size| size > 300)
            );
            assert_eq!(tree.damaged_ranges()?.len(), 1);
            scene.compact_all()?;
            scene.reopen()?;
        }
    }
    Ok(())
}
