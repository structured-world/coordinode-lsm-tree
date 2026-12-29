//! A compaction whose inputs and outputs are on the disk together when the
//! manifest is lost, over every way its files can come out of that: each input
//! whole, damaged or unreadable, beside each set of outputs that survived.
//!
//! What a key reads is told by the writes it joins: each write of a key leaves
//! a token of its own, so a read shows a write left out as well as one applied
//! twice.

use super::repair_tmp_path;
use crate::compaction::filter::{
    CompactionFilter, Context as FilterContext, Factory, ItemAccessor, Verdict,
};
use crate::fs::{CrashFs, Fault, FaultFs, FaultOp, FaultRule, Fs, FsOpenOptions, MemFs};
use crate::{
    AbstractTree, Config, KvSeparationOptions, MAX_SEQNO, SeqNo, SequenceNumberCounter, TableId,
};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use test_log::test;

const KEYS: u32 = 12;
const INPUTS: u32 = 3;
/// The key the filter of a filtering run destroys.
const DESTROYED: u32 = 4;
/// The keys the range tombstone of a run with one covers.
const COVERED: core::ops::Range<u32> = 5..8;

/// An input that lost its start holds no key below this one, which is past the
/// first output.
const HEADLESS_BELOW: u32 = 6;

/// What the run under test does besides folding operands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flavour {
    Folds,
    Filters,
    DeletesARange,
    /// Deletes the ranges between the keys, which hold no row, and keeps the
    /// tombstones: an output then reaches past its last row.
    DeletesTheGaps,
    SeparatesValues,
}

struct Join;
impl crate::MergeOperator for Join {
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

struct DestroyOne;
impl CompactionFilter for DestroyOne {
    fn filter_item(
        &mut self,
        item: ItemAccessor<'_>,
        _ctx: &FilterContext,
    ) -> crate::Result<Verdict> {
        Ok(if item.key().as_ref() == key(DESTROYED).as_bytes() {
            Verdict::Destroy
        } else {
            Verdict::Keep
        })
    }
}
struct DestroyOneFactory;
impl Factory for DestroyOneFactory {
    fn name(&self) -> &'static str {
        "DestroyOne"
    }
    fn make_filter(&self, _ctx: &FilterContext) -> Box<dyn CompactionFilter> {
        Box::new(DestroyOne)
    }
}

fn key(i: u32) -> String {
    format!("k{i:02}")
}

/// The write of input `input`, long enough that a block holds one row.
fn token(input: u32) -> String {
    format!("{input}{};", ".".repeat(998))
}

/// The inputs a read joined, in its order. A value that is not made of whole
/// writes is a wrong read, whatever inputs its pieces name.
#[expect(clippy::expect_used, reason = "a read of anything else fails the test")]
fn joined(value: Option<&[u8]>) -> Vec<u32> {
    let value = core::str::from_utf8(value.unwrap_or_default()).expect("the writes are text");
    value
        .split_inclusive(';')
        .map(|written| {
            let input = written
                .get(..1)
                .and_then(|input| input.parse().ok())
                .expect("a write starts with its input");
            assert_eq!(written, token(input), "a write is read as it was written");
            input
        })
        .collect()
}

/// Whether input `input` writes key `i`.
const fn writes(input: u32, i: u32) -> bool {
    match input {
        0 => true,
        1 => i % 2 == 0,
        _ => i % 3 == 0,
    }
}

fn root() -> crate::Result<PathBuf> {
    Ok(std::path::absolute("/db")?)
}

fn config(fs: Arc<dyn Fs>, flavour: Flavour) -> crate::Result<Config> {
    let config = Config::new(
        root()?,
        SequenceNumberCounter::new(1_000),
        SequenceNumberCounter::new(1_000),
    )
    .with_shared_fs(fs)
    .table_file_pool(0)
    .data_block_size_policy(crate::config::BlockSizePolicy::all(1))
    .data_block_compression_policy(crate::config::CompressionPolicy::all(
        crate::CompressionType::None,
    ))
    .with_merge_operator(Some(Arc::new(Join)))
    .with_compaction_filter_factory(
        (flavour == Flavour::Filters).then(|| Arc::new(DestroyOneFactory) as Arc<dyn Factory>),
    );
    Ok(if flavour == Flavour::SeparatesValues {
        config.with_kv_separation(Some(
            KvSeparationOptions::default().separation_threshold(64),
        ))
    } else {
        config
    })
}

type Files = BTreeMap<PathBuf, Vec<u8>>;

/// The files of the tree's tables and blob files.
fn files(fs: &dyn Fs) -> crate::Result<Files> {
    let mut files = Files::new();
    for folder in [crate::file::TABLES_FOLDER, crate::file::BLOBS_FOLDER] {
        let folder = root()?.join(folder);
        if !fs.exists(&folder)? {
            continue;
        }
        for entry in fs.read_dir(&folder)? {
            if entry.is_dir {
                continue;
            }
            let mut bytes = Vec::new();
            match fs.open(&entry.path, &FsOpenOptions::new().read(true)) {
                Ok(mut file) => file.read_to_end(&mut bytes)?,
                // The tree removes the inputs of a run on a thread of its own.
                Err(e) if e.kind() == crate::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            files.insert(entry.path, bytes);
        }
    }
    Ok(files)
}

fn disk_of(files: &Files) -> crate::Result<MemFs> {
    let fs = MemFs::new();
    for folder in [crate::file::TABLES_FOLDER, crate::file::BLOBS_FOLDER] {
        fs.create_dir_all(&root()?.join(folder))?;
    }
    for (path, bytes) in files {
        fs.open(path, &FsOpenOptions::new().write(true).create_new(true))?
            .write_all(bytes)?;
    }
    Ok(fs)
}

fn table_path(id: TableId) -> crate::Result<PathBuf> {
    Ok(root()?
        .join(crate::file::TABLES_FOLDER)
        .join(id.to_string()))
}

/// The writes a table yields: each key with the inputs its rows join. A
/// damaged table yields what a salvage of it does.
type Rows = BTreeMap<u32, BTreeSet<u32>>;

/// An input as a case finds it.
struct Found {
    files: Files,
    /// The writes that can still be read from it.
    rows: Rows,
    /// Whether the range tombstones it was written with can be.
    tombstones: bool,
    intact: bool,
}

struct Run {
    /// Each input whole, then with a block damaged at its start and at its end,
    /// the oldest one in its middle too, then with all its first blocks
    /// damaged, then unreadable.
    inputs: Vec<Vec<Found>>,
    /// The outputs in key order, each with the keys of its rows.
    outputs: Vec<(PathBuf, Vec<u8>, BTreeSet<u32>)>,
    blobs: Files,
}

fn open_table(path: &Path, id: TableId, fs: &Arc<dyn Fs>) -> crate::Result<crate::Table> {
    let checksum = crate::Checksum::from_raw(super::compute_table_checksum(&**fs, path)?);
    let mut params = crate::table::RecoverParams::new(
        path.to_path_buf(),
        checksum,
        id,
        Arc::clone(fs),
        crate::comparator::default_comparator(),
        Arc::new(crate::cache::Cache::with_capacity_bytes(1 << 20)),
    );
    params.descriptor_table = Some(Arc::new(crate::descriptor_table::DescriptorTable::new(8)));
    crate::Table::recover(params)
}

fn keys_of(path: &Path, id: TableId, fs: &Arc<dyn Fs>) -> crate::Result<Vec<u32>> {
    open_table(path, id, fs)?
        .iter()
        .map(|row| {
            let key = row?.key.user_key;
            Ok(String::from_utf8_lossy(&key)
                .trim_start_matches('k')
                .parse()
                .unwrap_or(u32::MAX))
        })
        .collect()
}

/// The run at an output size that rotates it into three outputs, searched for:
/// what a table takes besides its rows is the format's to change.
fn run(flavour: Flavour) -> crate::Result<Run> {
    let mut seen = Vec::new();
    let mut sizes = 0..100_000;
    while !sizes.is_empty() {
        let target_size = u64::midpoint(sizes.start, sizes.end);
        let run = run_into(flavour, target_size)?;
        seen.push((target_size, run.outputs.len()));
        match run.outputs.len().cmp(&3) {
            core::cmp::Ordering::Equal => return Ok(run),
            core::cmp::Ordering::Greater => sizes.start = target_size + 1,
            core::cmp::Ordering::Less => sizes.end = target_size,
        }
    }
    panic!("self-check: no output size rotates the run into three outputs: {seen:?}");
}

#[expect(clippy::expect_used, reason = "a fixture without its tables is a bug")]
fn run_into(flavour: Flavour, target_size: u64) -> crate::Result<Run> {
    let fs = MemFs::new();
    let shared: Arc<dyn Fs> = Arc::new(fs.clone());
    let tree = config(shared, flavour)?.open()?;
    let mut seqno: SeqNo = 1;
    let mut known = BTreeSet::new();
    let mut tables = Vec::new();
    for input in 0..INPUTS {
        for i in (0..KEYS).filter(|i| writes(input, *i)) {
            if input == 0 {
                tree.insert(key(i), token(input), seqno);
            } else {
                tree.merge(key(i), token(input), seqno);
            }
            seqno += 1;
        }
        if (flavour == Flavour::DeletesARange) && input == 1 {
            tree.remove_range(key(COVERED.start), key(COVERED.end), seqno);
            seqno += 1;
        }
        if (flavour == Flavour::DeletesTheGaps) && input == 1 {
            for i in 0..KEYS {
                tree.remove_range(format!("{}a", key(i)), format!("{}b", key(i)), seqno);
                seqno += 1;
            }
        }
        tree.flush_active_memtable(0)?;
        let added: Vec<TableId> = tree
            .current_version()
            .iter_tables()
            .map(crate::Table::id)
            .filter(|id| known.insert(*id))
            .collect();
        tables.extend(added);
    }
    assert_eq!(tables.len(), INPUTS as usize, "a table per flush");
    let before = files(&fs)?;
    let watermark = if flavour == Flavour::DeletesTheGaps {
        0
    } else {
        1_000
    };
    tree.major_compact(target_size, watermark)?;
    let mut outputs: Vec<TableId> = tree
        .current_version()
        .iter_tables()
        .map(crate::Table::id)
        .filter(|id| !known.contains(id))
        .collect();
    outputs.sort_unstable();
    let after = files(&fs)?;
    drop(tree);

    let blobs: Files = before
        .iter()
        .chain(&after)
        .filter(|(path, _)| {
            path.parent()
                .is_some_and(|folder| folder.ends_with(crate::file::BLOBS_FOLDER))
        })
        .map(|(path, bytes)| (path.clone(), bytes.clone()))
        .collect();
    let after_fs: Arc<dyn Fs> = Arc::new(disk_of(&after)?);
    let outputs = outputs
        .into_iter()
        .map(|id| {
            let path = table_path(id)?;
            let keys = keys_of(&path, id, &after_fs)?.into_iter().collect();
            let bytes = after.get(&path).cloned().expect("an output's file");
            Ok((path, bytes, keys))
        })
        .collect::<crate::Result<Vec<_>>>()?;

    let mut inputs = Vec::new();
    for (input, id) in (0..INPUTS).zip(tables) {
        let path = table_path(id)?;
        let whole = before.get(&path).cloned().expect("an input's file");
        inputs.push(states_of(input, id, &whole)?);
    }
    Ok(Run {
        inputs,
        outputs,
        blobs,
    })
}

/// Every state a case finds an input in.
#[expect(clippy::expect_used, reason = "a block outside its table is a bug")]
fn states_of(input: u32, id: TableId, whole: &[u8]) -> crate::Result<Vec<Found>> {
    let path = table_path(id)?;
    let file = |bytes: Vec<u8>| Files::from([(path.clone(), bytes)]);
    let rows = |keys: Vec<u32>| -> Rows {
        keys.into_iter()
            .map(|key| (key, BTreeSet::from([input])))
            .collect()
    };
    let fs: Arc<dyn Fs> = Arc::new(disk_of(&file(whole.to_vec()))?);
    let table = open_table(&path, id, &fs)?;
    let blocks: Vec<u64> = table
        .data_block_handles()
        .map(|handle| Ok(*handle?.as_ref().offset()))
        .collect::<crate::Result<_>>()?;
    let tombstones = !table.range_tombstones().is_empty();
    drop(table);
    assert!(blocks.len() > 3, "self-check: a block per row");
    let mut states = vec![Found {
        files: file(whole.to_vec()),
        rows: rows(keys_of(&path, id, &fs)?),
        tombstones,
        intact: true,
    }];
    let mut damaged = vec![vec![0], vec![blocks.len() - 1]];
    if input == 0 {
        damaged.push(vec![blocks.len() / 2]);
    }
    let starts = (0..HEADLESS_BELOW).filter(|i| writes(input, *i)).count();
    damaged.push((0..starts).collect());
    for blocks_hit in damaged {
        let mut bytes = whole.to_vec();
        for at in blocks_hit {
            let offset = usize::try_from(*blocks.get(at).expect("a block")).expect("a small file");
            *bytes.get_mut(offset + 16).expect("a byte of the block") ^= 0xFF;
        }
        let fs: Arc<dyn Fs> = Arc::new(disk_of(&file(bytes.clone()))?);
        let copy = repair_tmp_path(&path);
        // One a salvage cannot rebuild yields nothing.
        let (kept, tombstones) =
            if crate::salvage::salvage_sst(&path, copy.clone(), &fs).is_ok() && fs.exists(&copy)? {
                (
                    keys_of(&copy, id, &fs)?,
                    !open_table(&copy, id, &fs)?.range_tombstones().is_empty(),
                )
            } else {
                (Vec::new(), false)
            };
        states.push(Found {
            files: file(bytes),
            rows: rows(kept),
            tombstones,
            intact: false,
        });
    }
    states.push(Found {
        files: file(vec![0xA5; whole.len()]),
        rows: Rows::new(),
        tombstones: false,
        intact: false,
    });
    Ok(states)
}

/// One case: the state of each input, and which outputs survived, by bit.
#[derive(Clone, Copy, Debug)]
struct Case {
    inputs: [usize; INPUTS as usize],
    outputs: usize,
}

impl Run {
    fn cases(&self) -> impl Iterator<Item = Case> {
        let mut inputs = vec![[0; INPUTS as usize]];
        for (at, states) in self.inputs.iter().enumerate() {
            inputs = inputs
                .into_iter()
                .flat_map(|case| {
                    (0..states.len()).map(move |state| {
                        let mut case = case;
                        if let Some(slot) = case.get_mut(at) {
                            *slot = state;
                        }
                        case
                    })
                })
                .collect();
        }
        // A lost start is of interest where no input has it.
        let headless = |case: &[usize; INPUTS as usize]| {
            self.inputs
                .iter()
                .zip(case)
                .filter(|(states, state)| **state + 2 == states.len())
                .count()
        };
        inputs.retain(|case| matches!(headless(case), 0 | 3));
        let survived = 1usize << self.outputs.len();
        inputs
            .into_iter()
            .flat_map(move |inputs| (0..survived).map(move |outputs| Case { inputs, outputs }))
    }

    fn found(&self, case: Case) -> impl Iterator<Item = &Found> {
        self.inputs
            .iter()
            .zip(case.inputs)
            .filter_map(|(states, state)| states.get(state))
    }

    fn disk(&self, case: Case) -> crate::Result<MemFs> {
        let mut files = self.blobs.clone();
        for input in self.found(case) {
            files.extend(input.files.clone());
        }
        for (n, (path, bytes, _)) in self.outputs.iter().enumerate() {
            if case.outputs & (1 << n) != 0 {
                files.insert(path.clone(), bytes.clone());
            }
        }
        disk_of(&files)
    }

    /// The keys of the outputs a repair must keep: with an input damaged,
    /// those from the start of the run up to the first one lost.
    fn kept_keys(&self, case: Case) -> BTreeSet<u32> {
        if self.found(case).all(|input| input.intact) {
            return BTreeSet::new();
        }
        self.outputs
            .iter()
            .enumerate()
            .take_while(|(n, _)| case.outputs & (1 << n) != 0)
            .flat_map(|(_, (_, _, keys))| keys.iter().copied())
            .collect()
    }

    /// Checks that the repaired tree still deletes the gaps between the keys:
    /// each one the input with the tombstones yields, and each one behind a
    /// key of the outputs kept. No row lies in a gap, so no read tells.
    fn check_gaps(&self, case: Case, kept: &BTreeSet<u32>, tree: &crate::AnyTree) {
        let version = tree.current_version();
        let input_tells = self
            .found(case)
            .nth(1)
            .is_some_and(|input| input.tombstones);
        // The last output ends just past its last key, so the gap behind that
        // is in none.
        for i in 0..KEYS - 1 {
            if !input_tells && !kept.contains(&i) {
                continue;
            }
            let gap = format!("{}a", key(i));
            assert!(
                version.iter_tables().any(|table| table
                    .visible_range_tombstones()
                    .any(|rt| rt.contains_key(gap.as_bytes()))),
                "{case:?}: the deletion of the gap behind {} is lost",
                key(i),
            );
        }
    }

    /// Checks what every key of the repaired tree reads. Returns the writes
    /// only a surviving output still held that no read shows.
    fn check(&self, flavour: Flavour, case: Case, fs: &MemFs) -> crate::Result<usize> {
        let tree = config(Arc::new(fs.clone()), flavour)?.open()?;
        let kept = self.kept_keys(case);
        if flavour == Flavour::DeletesTheGaps {
            self.check_gaps(case, &kept, &tree);
        }
        let mut dropped = 0;
        for i in 0..KEYS {
            let read = tree.get(key(i), MAX_SEQNO)?;
            let read = joined(read.as_deref());
            assert!(
                read.windows(2).all(|pair| pair.first() < pair.last()),
                "{case:?}: a write is applied twice: {} reads {read:?}",
                key(i),
            );
            // The range tombstone is in input 1, over the writes of it and of
            // the older one. The outputs kept hold what is left without them.
            let covered = |input: u32| {
                (flavour == Flavour::DeletesARange) && COVERED.contains(&i) && input <= 1
            };
            let must_be_deleted = self
                .found(case)
                .nth(1)
                .is_some_and(|input| input.tombstones)
                || kept.last().is_some_and(|last| *last >= i);
            // An output around the key tells the deletion too, where it is
            // used: one behind a lost output may be given up instead.
            let may_be_deleted = self
                .outputs
                .iter()
                .enumerate()
                .filter(|(n, _)| case.outputs & (1 << n) != 0)
                .any(|(_, (_, _, keys))| {
                    keys.first().is_some_and(|first| *first <= i)
                        && keys.last().is_some_and(|last| *last >= i)
                });
            let written: BTreeSet<u32> = (0..INPUTS).filter(|input| writes(*input, i)).collect();
            let in_inputs: BTreeSet<u32> = self
                .found(case)
                .filter_map(|input| input.rows.get(&i))
                .flatten()
                .copied()
                .collect();
            for input in &written {
                let shown = read.contains(input);
                if covered(*input) && (must_be_deleted || may_be_deleted) {
                    assert!(
                        !shown || !must_be_deleted,
                        "{case:?}: a deleted write is back: {} reads {read:?}",
                        key(i),
                    );
                    continue;
                }
                if (flavour == Flavour::Filters) && i == DESTROYED {
                    assert!(
                        !shown || kept.last().is_none_or(|last| *last < i),
                        "{case:?}: a filtered write is back: {} reads {read:?}",
                        key(i),
                    );
                    continue;
                }
                assert!(
                    shown || !in_inputs.contains(input),
                    "{case:?}: a write input {input} still holds is lost: {} reads {read:?}",
                    key(i),
                );
                assert!(
                    shown || !kept.contains(&i),
                    "{case:?}: a write the outputs still hold is lost: {} reads {read:?}",
                    key(i),
                );
                let in_an_output = self
                    .outputs
                    .iter()
                    .enumerate()
                    .any(|(n, (_, _, keys))| case.outputs & (1 << n) != 0 && keys.contains(&i));
                dropped += usize::from(!shown && in_an_output);
            }
        }
        Ok(dropped)
    }
}

/// Repairs every case and checks what it reads.
fn repair_each_case(flavour: Flavour) -> crate::Result<()> {
    let run = run(flavour)?;
    for case in run.cases() {
        let fs = run.disk(case)?;
        let report = config(Arc::new(fs.clone()), flavour)?.repair_with_salvage(true);
        assert!(report.is_ok(), "{case:?}: {report:?}");
        let dropped = run.check(flavour, case, &fs)?;
        // Only outputs behind a lost one of their run are given up.
        assert!(
            dropped == 0 || case.outputs & (case.outputs + 1) != 0,
            "{case:?}: {dropped} writes only an output held are lost",
        );
    }
    Ok(())
}

#[test]
fn repair_beside_a_damaged_input_keeps_every_write_once() -> crate::Result<()> {
    repair_each_case(Flavour::Folds)
}

#[test]
fn repair_beside_a_damaged_input_keeps_a_filtered_run() -> crate::Result<()> {
    repair_each_case(Flavour::Filters)
}

#[test]
fn repair_beside_a_damaged_input_keeps_a_range_deleted() -> crate::Result<()> {
    repair_each_case(Flavour::DeletesARange)
}

#[test]
fn repair_beside_a_damaged_input_keeps_separated_values() -> crate::Result<()> {
    repair_each_case(Flavour::SeparatesValues)
}

fn lose_manifest(fs: &MemFs) -> crate::Result<()> {
    for entry in fs.read_dir(&root()?)? {
        if entry.file_name.starts_with('v') || entry.file_name.starts_with("edits-") {
            fs.remove_file(&entry.path)?;
        }
    }
    Ok(())
}

/// A repair leaves inputs cut at the end of an output, and the manifest that
/// says so can be lost before the next open. Guards against the second repair
/// reading them whole, or refusing the tree.
fn repair_each_case_twice(flavour: Flavour) -> crate::Result<()> {
    let run = run(flavour)?;
    for case in run.cases() {
        let fs = run.disk(case)?;
        for repair in ["first", "second"] {
            lose_manifest(&fs)?;
            let report = config(Arc::new(fs.clone()), flavour)?.repair_with_salvage(true);
            assert!(report.is_ok(), "{case:?}: the {repair} repair: {report:?}");
        }
        run.check(flavour, case, &fs)?;
    }
    Ok(())
}

#[test]
fn repair_after_the_rebuilt_manifest_is_lost_too_reads_the_same() -> crate::Result<()> {
    repair_each_case_twice(Flavour::Folds)
}

#[test]
fn repair_after_the_rebuilt_manifest_is_lost_too_keeps_a_filtered_run() -> crate::Result<()> {
    repair_each_case_twice(Flavour::Filters)
}

#[test]
fn repair_after_the_rebuilt_manifest_is_lost_too_keeps_a_range_deleted() -> crate::Result<()> {
    repair_each_case_twice(Flavour::DeletesARange)
}

#[test]
fn repair_after_the_rebuilt_manifest_is_lost_too_keeps_separated_values() -> crate::Result<()> {
    repair_each_case_twice(Flavour::SeparatesValues)
}

/// A repair stopped at any change it makes to the disk, and then run again,
/// reads as one that was not, also where the manifest it may have written is
/// lost before that.
fn repair_stopped_at_each_change(flavour: Flavour, loses_manifest: bool) -> crate::Result<()> {
    let run = run(flavour)?;
    // A first input that takes a salvage, one that is unreadable, every input
    // damaged, and every input without its start.
    for case in [
        Case {
            inputs: [1, 0, 0],
            outputs: 0b11,
        },
        Case {
            inputs: [5, 2, 0],
            outputs: 0b1,
        },
        Case {
            inputs: [3, 2, 1],
            outputs: 0b11,
        },
        Case {
            inputs: [4, 3, 3],
            outputs: 0b1,
        },
    ] {
        for changes in 0.. {
            let fs = run.disk(case)?;
            let cut = FaultFs::new(fs.clone());
            cut.injector().stop_after_changes(changes);
            let whole = config(Arc::new(cut), flavour)?
                .repair_with_salvage(true)
                .is_ok();
            if loses_manifest {
                lose_manifest(&fs)?;
            }
            if loses_manifest || !whole {
                let report = config(Arc::new(fs.clone()), flavour)?.repair_with_salvage(true);
                assert!(
                    report.is_ok(),
                    "{case:?}: stopped after {changes} changes: {report:?}",
                );
            }
            run.check(flavour, case, &fs)?;
            if whole {
                assert!(changes > 0, "self-check: the repair changes the disk");
                break;
            }
        }
    }
    Ok(())
}

#[test]
fn repair_stopped_at_any_change_repairs_the_same() -> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::Folds, false)
}

#[test]
fn repair_stopped_at_any_change_repairs_a_filtered_run_the_same() -> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::Filters, false)
}

#[test]
fn repair_stopped_at_any_change_without_its_manifest_repairs_the_same() -> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::Folds, true)
}

#[test]
fn repair_stopped_at_any_change_without_its_manifest_keeps_a_filtered_run() -> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::Filters, true)
}

#[test]
fn repair_stopped_at_any_change_without_its_manifest_keeps_a_range_deleted() -> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::DeletesARange, true)
}

#[test]
fn repair_stopped_at_any_change_without_its_manifest_keeps_separated_values() -> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::SeparatesValues, true)
}

/// A repair that cannot record a cut beside its input ends there, and the
/// damage that tells the inputs lack rows stays on the disk. Guards against the
/// damaged input being replaced all the same: with the rebuilt manifest lost
/// too, the replacement read as a whole input, and the rows only the outputs
/// held were given up with them.
#[test]
fn repair_that_cannot_record_a_cut_keeps_what_tells_it() -> crate::Result<()> {
    for flavour in [Flavour::Folds, Flavour::Filters] {
        let run = run(flavour)?;
        let mut stopped = 0;
        for case in [
            // Every input holds rows behind the output, so none is removed.
            Case {
                inputs: [1, 0, 0],
                outputs: 0b1,
            },
            Case {
                inputs: [1, 0, 0],
                outputs: 0b11,
            },
            Case {
                inputs: [3, 2, 1],
                outputs: 0b11,
            },
            Case {
                inputs: [4, 3, 3],
                outputs: 0b1,
            },
        ] {
            // Each input has one cut to record at most. One of them fails, or
            // all from there on.
            for (recorded, failures) in
                (0..u64::from(INPUTS)).flat_map(|recorded| [(recorded, 1), (recorded, u64::MAX)])
            {
                for loses_manifest in [false, true] {
                    let fs = run.disk(case)?;
                    let failing = FaultFs::new(fs.clone());
                    failing.injector().arm(
                        FaultRule::new(
                            FaultOp::Rename,
                            Fault::Error(crate::io::ErrorKind::PermissionDenied),
                        )
                        .on_path(".restrict-bound")
                        .skip(recorded)
                        .times(failures),
                    );
                    let first = config(Arc::new(failing), flavour)?.repair_with_salvage(true);
                    if loses_manifest {
                        lose_manifest(&fs)?;
                    }
                    let second = config(Arc::new(fs.clone()), flavour)?.repair_with_salvage(true);
                    assert!(second.is_ok(), "{case:?}, {recorded}: {second:?}");
                    run.check(flavour, case, &fs)?;
                    match first {
                        Ok(_) => {}
                        Err(crate::Error::RepairedButUnopened { .. }) => stopped += 1,
                        Err(e) => panic!("{case:?}, {recorded}: no report: {e:?}"),
                    }
                }
            }
        }
        assert!(stopped > 0, "self-check: a cut was to be recorded");
    }
    Ok(())
}

/// `fs`, on which every cut to record beside an input fails after the first
/// `recorded`.
fn failing_cuts(fs: &MemFs, recorded: u64) -> Arc<dyn Fs> {
    let failing = FaultFs::new(fs.clone());
    failing.injector().arm(
        FaultRule::new(
            FaultOp::Rename,
            Fault::Error(crate::io::ErrorKind::PermissionDenied),
        )
        .on_path(".restrict-bound")
        .skip(recorded)
        .times(u64::MAX),
    );
    Arc::new(failing)
}

/// Runs `retry` on a tree whose repair could not record a cut, while cuts still
/// cannot be recorded, and then repairs it without its manifest.
fn retry_that_cannot_record_a_cut(
    retry: impl Fn(Config) -> crate::Result<()>,
) -> crate::Result<()> {
    for flavour in [Flavour::Folds, Flavour::Filters] {
        let run = run(flavour)?;
        let mut stopped = 0;
        for case in [
            Case {
                inputs: [1, 0, 0],
                outputs: 0b1,
            },
            Case {
                inputs: [1, 0, 0],
                outputs: 0b11,
            },
            Case {
                inputs: [3, 2, 1],
                outputs: 0b11,
            },
            Case {
                inputs: [4, 3, 3],
                outputs: 0b1,
            },
        ] {
            for first in 0..u64::from(INPUTS) {
                for second in 0..=u64::from(INPUTS) {
                    let fs = run.disk(case)?;
                    let repaired =
                        config(failing_cuts(&fs, first), flavour)?.repair_with_salvage(true);
                    if !matches!(repaired, Err(crate::Error::RepairedButUnopened { .. })) {
                        continue;
                    }
                    if retry(config(failing_cuts(&fs, second), flavour)?).is_err() {
                        stopped += 1;
                    }
                    lose_manifest(&fs)?;
                    let last = config(Arc::new(fs.clone()), flavour)?.repair_with_salvage(true);
                    assert!(last.is_ok(), "{case:?}, {first}, {second}: {last:?}");
                    run.check(flavour, case, &fs)?;
                }
            }
        }
        assert!(stopped > 0, "self-check: the retry had a cut to record");
    }
    Ok(())
}

/// Guards against a retried repair putting the replacement of a damaged input
/// in its place before it recorded the cuts the first one could not.
#[test]
fn repair_retried_while_a_cut_cannot_be_recorded_keeps_what_tells_it() -> crate::Result<()> {
    retry_that_cannot_record_a_cut(|config| config.repair_with_salvage(true).map(drop))
}

/// The same of the open that finishes the repair.
#[test]
fn open_while_a_cut_cannot_be_recorded_keeps_what_tells_it() -> crate::Result<()> {
    retry_that_cannot_record_a_cut(|config| config.open().map(drop))
}

/// A sync of the tables' folder fails in a repair and again in its retry, power
/// is lost and the manifest too, and the last repair still keeps every write
/// once. Guards against a retry that finds the record of a cut, which a power
/// loss can still take, and replaces the damaged input although it could not
/// make that record durable.
#[test]
fn repair_retried_while_the_folder_does_not_sync_keeps_what_tells_a_cut() -> crate::Result<()> {
    let flavour = Flavour::Folds;
    let run = run(flavour)?;
    let case = Case {
        inputs: [1, 0, 0],
        outputs: 0b11,
    };
    let damaged = table_path(0)?;
    let found = files(&run.disk(case)?)?.remove(&damaged);
    assert!(found.is_some(), "self-check: the damaged input is there");
    // Repairs what `disk` holds, the sync after the first `skip` failing. Says
    // whether there was one to fail, and whether it was the one behind the
    // swap of the damaged input: a disk keeps the old file or the new one
    // under that name then, `CrashFs` neither.
    let repair = |disk: &CrashFs, skip: u64| -> crate::Result<(bool, bool)> {
        let failing = FaultFs::new(disk.clone());
        let injector = failing.injector();
        injector.arm(
            FaultRule::new(
                FaultOp::SyncDirectory,
                Fault::Error(crate::io::ErrorKind::PermissionDenied),
            )
            .on_path("tables")
            .skip(skip)
            .once(),
        );
        let repaired = config(Arc::new(failing), flavour)?.repair_with_salvage(true);
        let failed = injector.exhausted_rules() > 0;
        assert!(failed || repaired.is_ok(), "{skip}: {repaired:?}");
        let swapped = files(disk)?.remove(&damaged) != found;
        Ok((failed, failed && repaired.is_err() && swapped))
    };
    // The retry finishes the first repair by its manifest, or repairs anew
    // without it.
    for loses_manifest in [false, true] {
        let mut both_failed = 0;
        for first in 0.. {
            let mut first_failed = false;
            for second in 0.. {
                let fs = run.disk(case)?;
                let disk = CrashFs::new(fs.clone());
                let (failed, first_in_doubt) = repair(&disk, first)?;
                first_failed = failed;
                if loses_manifest {
                    lose_manifest(&fs)?;
                }
                let (second_failed, second_in_doubt) = repair(&disk, second)?;
                if !first_in_doubt && !second_in_doubt {
                    both_failed += u32::from(first_failed && second_failed);
                    disk.crash();
                }
                lose_manifest(&fs)?;
                let last = config(Arc::new(fs.clone()), flavour)?.repair_with_salvage(true);
                assert!(last.is_ok(), "{first}, {second}: {last:?}");
                run.check(flavour, case, &fs)?;
                if !second_failed {
                    break;
                }
            }
            if !first_failed {
                break;
            }
        }
        assert!(both_failed > 0, "self-check: there were syncs to fail");
    }
    Ok(())
}

#[test]
fn repair_beside_a_damaged_input_keeps_tombstones_past_the_last_row() -> crate::Result<()> {
    repair_each_case(Flavour::DeletesTheGaps)
}

#[test]
fn repair_after_the_rebuilt_manifest_is_lost_too_keeps_tombstones_past_the_last_row()
-> crate::Result<()> {
    repair_each_case_twice(Flavour::DeletesTheGaps)
}

#[test]
fn repair_stopped_at_any_change_with_its_manifest_keeps_tombstones_past_the_last_row()
-> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::DeletesTheGaps, false)
}

#[test]
fn repair_stopped_at_any_change_without_its_manifest_keeps_tombstones_past_the_last_row()
-> crate::Result<()> {
    repair_stopped_at_each_change(Flavour::DeletesTheGaps, true)
}
