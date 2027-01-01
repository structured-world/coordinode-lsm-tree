//! Compactions over damaged inputs under `Config::salvage_on_compaction`, each
//! read checked against every version ever written.

use crate::{
    AbstractTree, AnyTree, Config, Error, Guard, KvSeparationOptions, SeqNo, SequenceNumberCounter,
    Table,
    blob_tree::handle::BlobIndirection,
    compaction::{
        CompactionResult, MoveDown, PullDown,
        filter::{CompactionFilter, Context, Factory, ItemAccessor, Verdict},
    },
    config::BlockSizePolicy,
    fs::{Fault, FaultFs, FaultInjector, FaultOp, FaultRule, Fs, FsOpenOptions, MemFs},
    io::ErrorKind,
    path::Path,
};
use alloc::sync::Arc;
use core::panic::RefUnwindSafe;
use std::collections::{BTreeMap, BTreeSet};
use test_log::test;

mod changed_meanwhile;
mod lost_values;
mod marks_alone;
mod other_paths;
mod recorded;
mod tight_space;
#[cfg(feature = "lz4")]
mod undecodable;

const KEYS: u32 = 300;
/// Above every seqno a scene writes.
const ABOVE_ALL: SeqNo = 1_000_000;

fn key(i: u32) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

fn index_of(key: &[u8]) -> u32 {
    std::str::from_utf8(&key[3..]).unwrap().parse().unwrap()
}

fn read_file(fs: &dyn Fs, path: &Path) -> Vec<u8> {
    let mut file = fs
        .open(path, &FsOpenOptions::new().read(true))
        .expect("the file is live");
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut file, &mut bytes).unwrap();
    bytes
}

fn write_file(fs: &dyn Fs, path: &Path, bytes: &[u8]) {
    let options = FsOpenOptions::new().write(true).create(true).truncate(true);
    let mut file = fs.open(path, &options).unwrap();
    std::io::Write::write_all(&mut file, bytes).unwrap();
    file.sync_all().unwrap();
}

/// Inverts 40 bytes at `offset`: more than any parity here recovers.
fn damage_at(fs: &dyn Fs, path: &Path, offset: u64) {
    let mut bytes = read_file(fs, path);
    let at = usize::try_from(offset).unwrap();
    for byte in &mut bytes[at..at + 40] {
        *byte ^= 0xFF;
    }
    write_file(fs, path, &bytes);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Row,
    #[cfg(feature = "page_ecc")]
    RowWithParity,
    #[cfg(feature = "columnar")]
    Columnar,
}

const LAYOUTS: &[Layout] = &[
    Layout::Row,
    #[cfg(feature = "page_ecc")]
    Layout::RowWithParity,
    #[cfg(feature = "columnar")]
    Layout::Columnar,
];

fn config_on(fs: &Arc<dyn Fs>, layout: Layout) -> Config {
    let config = Config::new(
        std::path::absolute("/db").unwrap(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_size_policy(BlockSizePolicy::all(1_024))
    .use_cache(Arc::new(crate::Cache::with_capacity_bytes(0)))
    .with_shared_fs(Arc::clone(fs))
    .salvage_on_compaction(true);
    match layout {
        Layout::Row => config,
        #[cfg(feature = "page_ecc")]
        Layout::RowWithParity => config.page_ecc(true),
        #[cfg(feature = "columnar")]
        Layout::Columnar => {
            let runtime = crate::runtime_config::RuntimeConfig {
                columnar: true,
                ..Default::default()
            };
            config
                .columnar_row_group_size_policy(BlockSizePolicy::all(2_048))
                .with_runtime_config(runtime)
        }
    }
}

type ConfigOn = Box<dyn Fn(&Arc<dyn Fs>) -> Config>;

/// The versions of a key from the oldest, a delete without a value.
type Versions = Vec<(SeqNo, Option<Vec<u8>>)>;

/// A tree, and every version written to it.
struct Scene {
    fs: Arc<dyn Fs>,
    injector: Arc<FaultInjector>,
    config: ConfigOn,
    tree: Option<AnyTree>,
    written: BTreeMap<u32, Versions>,
    seqno: SeqNo,
}

impl Scene {
    fn new(config: impl Fn(&Arc<dyn Fs>) -> Config + 'static) -> crate::Result<Self> {
        let fault = FaultFs::new(MemFs::new());
        let injector = fault.injector();
        Self::on(Arc::new(fault), injector, config)
    }

    fn on(
        fs: Arc<dyn Fs>,
        injector: Arc<FaultInjector>,
        config: impl Fn(&Arc<dyn Fs>) -> Config + 'static,
    ) -> crate::Result<Self> {
        let tree = Some(config(&fs).open()?);
        Ok(Self {
            fs,
            injector,
            config: Box::new(config),
            tree,
            written: BTreeMap::new(),
            // Below every write there is a snapshot that sees none.
            seqno: 1,
        })
    }

    fn tree(&self) -> &AnyTree {
        self.tree.as_ref().unwrap()
    }

    /// Closes the tree. A table of it a test still held would keep its deleter
    /// at work in the folder.
    fn close(&mut self) {
        if let Some(tree) = self.tree.take() {
            assert!(tree.close().is_closed(), "a part of the tree is held");
        }
    }

    fn reopen(&mut self) -> crate::Result<()> {
        self.close();
        self.tree = Some((self.config)(&self.fs).open()?);
        Ok(())
    }

    fn put(&mut self, i: u32, len: usize) {
        // Not compressible to nothing, and distinct between versions.
        let mut state = u64::from(i) << 32 | self.seqno | 1;
        let value: Vec<u8> = (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect();
        self.tree().insert(key(i), value.clone(), self.seqno);
        self.note(i, Some(value));
        self.seqno += 1;
    }

    fn delete(&mut self, i: u32) {
        self.tree().remove(key(i), self.seqno);
        self.note(i, None);
        self.seqno += 1;
    }

    /// Deletes the keys from `from` up to, not including, `to`.
    fn delete_range(&mut self, from: u32, to: u32) {
        self.tree().remove_range(key(from), key(to), self.seqno);
        for i in from..to {
            self.note(i, None);
        }
        self.seqno += 1;
    }

    fn note(&mut self, i: u32, value: Option<Vec<u8>>) {
        self.written.entry(i).or_default().push((self.seqno, value));
    }

    fn flush(&self) -> crate::Result<()> {
        self.tree().flush_active_memtable(0)
    }

    fn pull_down(&self, from: u8, to: u8) -> crate::Result<CompactionResult> {
        self.tree().compact(Arc::new(PullDown(from, to)), 0)
    }

    fn compact_all(&self) -> crate::Result<CompactionResult> {
        self.tree().major_compact(u64::MAX, ABOVE_ALL)
    }

    fn table_in(&self, level: usize) -> Table {
        let version = self.tree().current_version();
        let level = version.level(level).unwrap();
        let mut tables = level.iter().flat_map(|run| run.iter().cloned());
        let table = tables.next().expect("a table in the level");
        assert!(tables.next().is_none(), "one table in the level");
        table
    }

    /// Damages the block of `table` that holds the first key from `i` on.
    /// Returns the keys only it can hold.
    fn damage_block(&self, table: &Table, i: u32) -> crate::Result<BTreeSet<u32>> {
        let block = table.punch_offset_for(&key(i))?;
        damage_at(&*self.fs, &table.path, block + 100);
        let mut keys = BTreeSet::new();
        for i in 0..KEYS {
            if table.punch_offset_for(&key(i))? == block {
                keys.insert(i);
            }
        }
        assert!(keys.contains(&i) && keys.len() < KEYS as usize / 4);
        Ok(keys)
    }

    fn truth(&self, i: u32, snapshot: SeqNo) -> Option<&Vec<u8>> {
        self.written
            .get(&i)?
            .iter()
            .rev()
            .find(|(seqno, _)| *seqno < snapshot)?
            .1
            .as_ref()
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
                continue;
            }
            assert_eq!(read?.as_deref(), truth.map(Vec::as_slice), "key {i}");
            assert_eq!(
                tree.contains_key(key(i), snapshot)?,
                truth.is_some(),
                "key {i}"
            );
            assert_eq!(
                tree.size_of(key(i), snapshot)?,
                truth.map(|value| u32::try_from(value.len()).unwrap()),
                "key {i}"
            );
            intact.push(i);
        }
        let batch = tree.multi_get(intact.iter().map(|&i| key(i)), snapshot)?;
        assert_eq!(batch.len(), intact.len());
        for (&i, read) in intact.iter().zip(&batch) {
            assert_eq!(
                read.as_deref(),
                self.truth(i, snapshot).map(Vec::as_slice),
                "key {i} of a batch"
            );
        }

        let expected: Vec<_> = intact
            .iter()
            .filter_map(|&i| Some((i, self.truth(i, snapshot)?.clone())))
            .collect();
        for backward in [false, true] {
            let items = tree.iter(snapshot, None);
            let items: Box<dyn Iterator<Item = _>> = if backward {
                Box::new(items.rev())
            } else {
                Box::new(items)
            };
            // What the scan returned, and which keys were left behind it when
            // it failed.
            let mut rows = Vec::new();
            let mut failures = Vec::new();
            for item in items {
                match item.into_inner() {
                    Ok((key, value)) => rows.push((index_of(&key), value.to_vec())),
                    Err(Error::Damaged(range)) => {
                        failures.push((rows.last().map(|(i, _)| *i), range));
                    }
                    Err(e) => return Err(e),
                }
            }
            // A failure comes where its range begins, from the scan's side.
            for (last, range) in &failures {
                let Some(last) = last else { continue };
                if backward {
                    assert!(range.end_key().as_ref() <= key(*last).as_slice());
                } else {
                    assert!(range.start().as_ref() >= key(*last).as_slice());
                }
            }
            if backward {
                rows.reverse();
            }
            assert_eq!(rows, expected, "backward: {backward}");
            assert_eq!(
                failures.is_empty(),
                lost.is_empty(),
                "backward: {backward}, {failures:?}"
            );
        }
        // Met from both ends at once, the scan returns the same rows, and
        // fails over each range once.
        let mut items = tree.iter(snapshot, None);
        let (mut front, mut back, mut failed) = (Vec::new(), Vec::new(), 0);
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
                Err(Error::Damaged(_)) => failed += 1,
                Err(e) => return Err(e),
            }
        }
        front.extend(back.into_iter().rev());
        assert!(front.iter().eq(expected.iter().map(|(i, _)| i)));
        assert_eq!(failed == 0, lost.is_empty());
        Ok(())
    }
}

/// Copies the folder `path` of `from`, with all in it, to `to_path` of `to`.
fn copy_folder(from: &dyn Fs, path: &Path, to: &dyn Fs, to_path: &Path) -> crate::Result<()> {
    to.create_dir_all(to_path)?;
    for entry in from.read_dir(path)? {
        let to_path = to_path.join(&entry.file_name);
        if entry.is_dir {
            copy_folder(from, &entry.path, to, &to_path)?;
        } else {
            write_file(to, &to_path, &read_file(from, &entry.path));
        }
    }
    Ok(())
}

/// A tree written once and closed, for cases that each change it: a case gets
/// a copy of its own, and none sees what another did.
struct Base {
    fs: Arc<dyn Fs>,
    written: BTreeMap<u32, Versions>,
    seqno: SeqNo,
}

impl Base {
    fn of(mut scene: Scene) -> Self {
        scene.close();
        Self {
            fs: scene.fs,
            written: scene.written,
            seqno: scene.seqno,
        }
    }

    /// A disk of its own with a copy of the tree.
    fn disk(&self) -> crate::Result<MemFs> {
        let disk = MemFs::new();
        let folder = std::path::absolute("/db").unwrap();
        copy_folder(&*self.fs, &folder, &disk, &folder)?;
        Ok(disk)
    }

    fn scene(&self, config: impl Fn(&Arc<dyn Fs>) -> Config + 'static) -> crate::Result<Scene> {
        let fault = FaultFs::new(self.disk()?);
        let injector = fault.injector();
        self.scene_on(Arc::new(fault), injector, config)
    }

    /// Opens the copy on `fs`, which is over a [`disk`](Self::disk).
    fn scene_on(
        &self,
        fs: Arc<dyn Fs>,
        injector: Arc<FaultInjector>,
        config: impl Fn(&Arc<dyn Fs>) -> Config + 'static,
    ) -> crate::Result<Scene> {
        let mut scene = Scene::on(fs, injector, config)?;
        scene.written = self.written.clone();
        scene.seqno = self.seqno;
        Ok(scene)
    }
}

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

/// A first version of each key in the last level, and above it, in a table of
/// level 0, a second one of the even keys, some of which are deletions.
fn two_levels(layout: Layout) -> crate::Result<Scene> {
    let mut scene = Scene::new(move |fs| config_on(fs, layout))?;
    for i in 0..KEYS {
        scene.put(i, 150);
    }
    scene.flush()?;
    scene.pull_down(0, 6)?;
    for i in (0..KEYS).step_by(2) {
        if i % 10 == 4 {
            scene.delete(i);
        } else {
            scene.put(i, 150);
        }
    }
    scene.flush()?;
    #[cfg(feature = "columnar")]
    assert_eq!(
        scene.table_in(0).metadata.columnar,
        layout == Layout::Columnar
    );
    Ok(scene)
}

fn no_loss() -> BTreeSet<u32> {
    BTreeSet::new()
}

type Ask = dyn Fn(ItemAccessor<'_>) -> crate::Result<Verdict> + Send + Sync + RefUnwindSafe;

/// A compaction filter that asks a closure.
#[derive(Clone)]
struct AskFilter(Arc<Ask>);

impl AskFilter {
    fn new(
        ask: impl Fn(ItemAccessor<'_>) -> crate::Result<Verdict> + Send + Sync + RefUnwindSafe + 'static,
    ) -> Self {
        Self(Arc::new(ask))
    }
}

impl CompactionFilter for AskFilter {
    fn filter_item(&mut self, item: ItemAccessor<'_>, _: &Context) -> crate::Result<Verdict> {
        (self.0)(item)
    }
}

impl Factory for AskFilter {
    fn name(&self) -> &'static str {
        "ask"
    }

    fn make_filter(&self, _: &Context) -> Box<dyn CompactionFilter> {
        Box::new(self.clone())
    }
}

/// Without the option a compaction over a damaged block fails as it always
/// did, and leaves its inputs in place.
#[test]
fn compaction_over_a_damaged_block_fails_with_the_option_off() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = two_levels(layout)?;
        scene.config = Box::new(move |fs| config_on(fs, layout).salvage_on_compaction(false));
        scene.reopen()?;
        let table = scene.table_in(0);
        scene.damage_block(&table, 100)?;
        let before = read_file(&*scene.fs, &table.path);

        for _ in 0..2 {
            let failed = scene.pull_down(0, 3);
            assert!(
                failed.as_ref().is_err_and(Error::is_block_damage),
                "{layout:?}: {failed:?}"
            );
        }
        assert_eq!(scene.table_in(0).id(), table.id());
        assert_eq!(before, read_file(&*scene.fs, &table.path));
        assert_eq!(scene.tree().damaged_ranges()?, []);
    }
    Ok(())
}

/// The compaction keeps every row outside the block. Of the keys the block may
/// have held no older version comes back, nor one it deleted, here and after
/// every later compaction and reopen.
#[test]
fn compaction_over_a_damaged_block_never_answers_with_an_older_version() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = two_levels(layout)?;
        let first_version = SeqNo::from(KEYS) + 1;
        let lost = scene.damage_block(&scene.table_in(0), 100)?;
        assert!(lost.iter().any(|i| i % 10 == 4), "a deletion is lost");
        assert!(lost.iter().any(|i| i % 2 == 1), "a key it may have held");

        let result = scene.pull_down(0, 3)?;
        assert_eq!(result.damage_recorded, 1, "{layout:?}");
        scene.check(SeqNo::MAX, &lost)?;
        // Below the lost versions nothing is lost.
        scene.check(first_version, &no_loss())?;

        let listed = scene.tree().damaged_ranges()?;
        assert_eq!(listed.len(), 1);
        assert!(listed[0].lowest_seqno() >= first_version);

        // Carried through a move, a merge on the way and one into the older
        // versions, and nothing is counted again.
        scene.tree().compact(Arc::new(MoveDown(3, 4)), 0)?;
        scene.check(SeqNo::MAX, &lost)?;
        assert_eq!(scene.pull_down(4, 5)?.damage_recorded, 0);
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
        scene.pull_down(5, 6)?;
        scene.check(SeqNo::MAX, &lost)?;
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
        assert_eq!(scene.tree().damaged_ranges()?.len(), 1);
    }
    Ok(())
}

/// A write or delete newer than a mark reads as usual, also once it lies in
/// the last level, where a seqno no reader can tell apart is zeroed.
#[test]
fn newer_write_over_a_mark_reads_as_usual_in_the_last_level() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = two_levels(layout)?;
        let mut lost = scene.damage_block(&scene.table_in(0), 100)?;
        scene.pull_down(0, 3)?;

        let mut keys = lost.clone().into_iter();
        let (put, deleted) = (keys.next().unwrap(), keys.next_back().unwrap());
        scene.put(put, 80);
        scene.delete(deleted);
        lost.remove(&put);
        lost.remove(&deleted);
        assert!(!lost.is_empty());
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

/// Deleting a marked range and writing its rows back fills it: reads succeed at
/// once, and the mark goes with the compaction past the deletion.
#[test]
fn remove_range_then_writes_clear_a_marked_range() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = two_levels(layout)?;
        let lost = scene.damage_block(&scene.table_in(0), 100)?;
        scene.pull_down(0, 3)?;

        // From where the listed range starts, on the last key read back before
        // it, which is written back with the rest.
        let listed = scene.tree().damaged_ranges()?;
        let [range] = &listed[..] else {
            panic!("one range is listed: {listed:?}");
        };
        let (first, last) = (index_of(range.start()), *lost.last().unwrap());
        assert!(first < *lost.first().unwrap());
        scene.delete_range(first, last + 1);
        scene.check(SeqNo::MAX, &no_loss())?;
        for i in first..=last {
            scene.put(i, 90);
        }
        scene.check(SeqNo::MAX, &no_loss())?;
        scene.flush()?;

        // A watermark that a reader below the deletion holds back keeps it.
        scene.pull_down(0, 3)?;
        assert_ne!(scene.tree().damaged_ranges()?, []);
        scene.compact_all()?;
        assert!(scene.tree().damaged_ranges()?.is_empty(), "{layout:?}");
        scene.check(SeqNo::MAX, &no_loss())?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &no_loss())?;
        // Rewritten without a mark, the tables are as any other.
        assert!(
            scene
                .tree()
                .current_version()
                .iter_tables()
                .all(|table| !table.lists_damage() && version_byte(&scene, table) == 3)
        );
    }
    Ok(())
}

/// A deletion that covers half of a mark clears that half alone.
#[test]
fn remove_range_over_part_of_a_mark_leaves_the_rest() -> crate::Result<()> {
    let mut scene = two_levels(Layout::Row)?;
    let mut lost = scene.damage_block(&scene.table_in(0), 100)?;
    scene.pull_down(0, 3)?;
    let last = *lost.last().unwrap();
    scene.delete_range(last - 2, last + 1);
    lost.retain(|&i| i < last - 2);
    scene.flush()?;
    for _ in 0..2 {
        scene.check(SeqNo::MAX, &lost)?;
        scene.compact_all()?;
    }
    scene.check(SeqNo::MAX, &lost)
}

/// Of the last key read back before a block only the versions below that one
/// are lost, so a deletion newer than them deletes the key, though others the
/// block held are newer still. The compaction that drops the deletion must not
/// leave the key marked, or a read that answered with its absence would fail.
#[test]
fn remove_range_of_the_key_a_mark_starts_at_outlives_the_deletion() -> crate::Result<()> {
    let written = |deleted: Option<u32>| -> crate::Result<(Scene, BTreeSet<u32>)> {
        // Only a compaction split between threads drops applied deletions of
        // ranges, and it splits where the tables of the last level meet.
        let mut scene = Scene::new(|fs| {
            config_on(fs, Layout::Row)
                .compaction_threads(4)
                .subcompaction_min_bytes(0)
        })?;
        for i in 0..KEYS {
            scene.put(i, 150);
        }
        scene.flush()?;
        scene.tree().major_compact(4_096, 0)?;
        assert!(scene.tree().table_count() > 4);
        for i in (0..KEYS).step_by(2) {
            scene.put(i, 150);
            if deleted == Some(i) {
                scene.delete_range(i, i + 1);
            }
        }
        scene.flush()?;
        let lost = scene.damage_block(&scene.table_in(0), 100)?;
        scene.pull_down(0, 3)?;
        Ok((scene, lost))
    };
    let (scene, _) = written(None)?;
    let first = index_of(scene.tree().damaged_ranges()?[0].start());

    let (mut scene, lost) = written(Some(first))?;
    let listed = scene.tree().damaged_ranges()?;
    let (deletion, _) = *scene.written[&first].last().unwrap();
    assert_eq!(index_of(listed[0].start()), first);
    assert!(!lost.contains(&first));
    assert!(
        listed[0].highest_seqno() > deletion,
        "self-check: the block held versions newer than the deletion"
    );
    scene.check(SeqNo::MAX, &lost)?;
    for _ in 0..2 {
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// The version byte the table's own section holds.
fn version_byte(scene: &Scene, table: &Table) -> u8 {
    let mut file = scene
        .fs
        .open(&table.path, &FsOpenOptions::new().read(true))
        .unwrap();
    let at = crate::sfa::Reader::from_reader(&mut file)
        .unwrap()
        .toc()
        .section(b"table_version")
        .unwrap()
        .pos();
    read_file(&*scene.fs, &table.path)[usize::try_from(at).unwrap()]
}

/// Only a table that lost something names the version older readers refuse.
#[test]
fn only_a_table_with_marks_is_written_with_the_newer_version() -> crate::Result<()> {
    let scene = two_levels(Layout::Row)?;
    let intact = scene.table_in(6);
    scene.damage_block(&scene.table_in(0), 100)?;
    scene.pull_down(0, 3)?;
    assert_eq!(version_byte(&scene, &scene.table_in(3)), 4);
    assert_eq!(version_byte(&scene, &intact), 3);
    Ok(())
}

/// Every block of an input lost, its output holds nothing but the mark, and
/// the first and the last block of one mark up to its ends.
#[test]
fn compaction_marks_whole_tables_and_their_edges() -> crate::Result<()> {
    for &layout in LAYOUTS {
        for whole in [true, false] {
            let mut scene = two_levels(layout)?;
            let table = scene.table_in(0);
            let mut lost = BTreeSet::new();
            if whole {
                let mut at = 0;
                while at < KEYS - 1 {
                    let block = scene.damage_block(&table, at)?;
                    at = block.last().unwrap() + 1;
                    lost.extend(block);
                }
            } else {
                lost.extend(scene.damage_block(&table, 0)?);
                lost.extend(scene.damage_block(&table, KEYS - 2)?);
            }
            drop(table);
            // Past the table's last key, which is even.
            lost.remove(&(KEYS - 1));
            let result = scene.pull_down(0, 3)?;
            assert_eq!(result.damage_recorded, if whole { 1 } else { 2 });
            scene.check(SeqNo::MAX, &lost)?;
            scene.compact_all()?;
            scene.reopen()?;
            scene.check(SeqNo::MAX, &lost)?;
        }
    }
    Ok(())
}

/// The versions of one key across blocks: below the ones read back from the
/// block before, the key's versions are lost, above them it reads as usual.
#[test]
fn key_continued_into_a_damaged_block_reads_what_the_block_before_holds() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| {
        // Each block's own seqnos are recorded, so only those of the damaged
        // one are lost.
        let runtime = crate::runtime_config::RuntimeConfig {
            seqno_in_index: true,
            ..Default::default()
        };
        config_on(fs, Layout::Row).with_runtime_config(runtime)
    })?;
    scene.put(0, 150);
    for _ in 0..40 {
        scene.put(1, 150);
    }
    scene.put(2, 150);
    scene.flush()?;
    let table = scene.table_in(0);
    // The second block that holds nothing but the key's versions.
    let handles: Vec<_> = table
        .untraced_index_walk()
        .map(|keyed| keyed.map(|keyed| (*keyed.as_ref(), keyed.seqno())))
        .collect::<crate::Result<_>>()?;
    let (block, below) = handles[2];
    let above = handles[1].1;
    damage_at(&*scene.fs, &table.path, block.offset().0 + 100);

    scene.pull_down(0, 3)?;
    let read = |snapshot| scene.tree().get(key(1), snapshot);
    for snapshot in 3..scene.seqno {
        let seqno = snapshot - 1;
        if seqno >= above || seqno < below {
            assert_eq!(
                read(snapshot)?.as_deref(),
                scene.truth(1, snapshot).map(Vec::as_slice),
                "at {snapshot}"
            );
        } else {
            assert_damaged_at(1, &read(snapshot));
        }
    }
    assert_eq!(
        scene.tree().get(key(2), SeqNo::MAX)?.as_deref(),
        scene.truth(2, SeqNo::MAX).map(Vec::as_slice)
    );
    Ok(())
}

/// A block that fails once and is then read is not damaged: nothing is marked.
#[test]
fn block_read_back_the_second_time_is_not_marked() -> crate::Result<()> {
    let mut scene = two_levels(Layout::Row)?;
    let table = scene.table_in(0);
    let intact = read_file(&*scene.fs, &table.path);
    let ledger = {
        scene.damage_block(&table, 100)?;
        let before = table.find_lost_blocks()?;
        assert!(before.is_some(), "self-check: the block is damaged");
        write_file(&*scene.fs, &table.path, &intact);
        table.find_lost_blocks()?
    };
    assert!(ledger.is_none() && table.lost_blocks().is_none());
    drop(table);

    assert_eq!(scene.pull_down(0, 3)?.damage_recorded, 0);
    scene.check(SeqNo::MAX, &no_loss())?;
    scene.reopen()?;
    scene.check(SeqNo::MAX, &no_loss())
}

/// A read the environment refuses fails the compaction and marks nothing,
/// whichever read it is, the ones that look for the damage included.
#[test]
fn refused_read_fails_the_compaction_and_marks_nothing() -> crate::Result<()> {
    let base = Base::of(two_levels(Layout::Row)?);
    for damaged in [false, true] {
        for op in [FaultOp::Read, FaultOp::ReadAt] {
            let mut refused = 0;
            for skip in 0.. {
                let scene = base.scene(|fs| config_on(fs, Layout::Row))?;
                let lost = if damaged {
                    scene.damage_block(&scene.table_in(0), 100)?
                } else {
                    no_loss()
                };
                scene.injector.arm(
                    FaultRule::new(op, Fault::Error(ErrorKind::PermissionDenied))
                        .skip(skip)
                        .once(),
                );
                let result = scene.pull_down(0, 3);
                let hit = scene.injector.exhausted_rules() > 0;
                scene.injector.clear();
                if !hit {
                    break;
                }
                // A read with another way to its bytes goes on without them,
                // and then only the damage that is there is marked.
                if result.is_ok() {
                    scene.check(SeqNo::MAX, &lost)?;
                    continue;
                }
                refused += 1;
                assert_eq!(scene.tree().damaged_ranges()?, []);
                scene.table_in(0);
            }
            if op == FaultOp::ReadAt {
                assert!(refused > 0, "no read was refused");
            }
        }
    }
    Ok(())
}

/// A search for damage that found some in one input and is refused a read of
/// another knows only a part of what is lost: the compaction fails with the
/// refusal, and does not go on with that part.
#[test]
fn search_refused_a_read_after_it_found_damage_fails_the_compaction() -> crate::Result<()> {
    let mut scene = Scene::new(|fs| config_on(fs, Layout::Row))?;
    for from in [0, 1] {
        for i in (from..KEYS).step_by(2) {
            scene.put(i, 150);
        }
        scene.flush()?;
    }
    let base = Base::of(scene);
    for damaged_first in [true, false] {
        for skip in 0.. {
            let scene = base.scene(|fs| config_on(fs, Layout::Row))?;
            let version = scene.tree().current_version();
            let mut tables: Vec<_> = version.iter_tables().cloned().collect();
            drop(version);
            tables.sort_by_key(Table::id);
            let [first, second] = &tables[..] else {
                panic!("two inputs: {}", tables.len());
            };
            scene.damage_block(first, 100)?;
            scene.damage_block(second, 201)?;
            // Whichever input is searched last, one of the two cases refuses it.
            let (refused, i) = if damaged_first {
                (second, 201)
            } else {
                (first, 100)
            };
            let denied = FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
                .on_path(refused.path.to_str().unwrap())
                .at_offset(refused.punch_offset_for(&key(i))?);
            drop(tables);
            scene.injector.arm(denied.skip(skip).once());
            let result = scene.pull_down(0, 3);
            let hit = scene.injector.exhausted_rules() > 0;
            scene.injector.clear();
            if !hit {
                assert!(skip > 0, "no read was refused");
                assert_eq!(result?.damage_recorded, 2);
                break;
            }
            assert!(
                matches!(&result, Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied),
                "read {skip}: {result:?}"
            );
            assert_eq!(scene.tree().damaged_ranges()?, []);
        }
    }
    Ok(())
}

/// Where the blocks of `table` marked unreadable for good lie: the index.
fn index_copies(table: &Table) -> Vec<u64> {
    core::iter::once(table.regions.tli)
        .chain(table.regions.tli_tail)
        .map(|handle| handle.offset().0)
        .collect()
}

/// Damage to the range tombstones cannot be told apart from their absence, so
/// it still fails the compaction, as does that to both copies of the index.
#[test]
fn damage_outside_the_data_blocks_still_fails_the_compaction() -> crate::Result<()> {
    for tombstones in [false, true] {
        let mut scene = two_levels(Layout::Row)?;
        scene.delete_range(10, 20);
        scene.flush()?;
        scene.pull_down(0, 3)?;
        let table = scene.table_in(3);
        if tombstones {
            let at = table
                .regions
                .range_tombstones
                .expect("a section")
                .offset()
                .0;
            damage_at(&*scene.fs, &table.path, at + 10);
        } else {
            for at in index_copies(&table) {
                damage_at(&*scene.fs, &table.path, at + 10);
            }
        }
        drop(table);
        let reopened = scene.reopen();
        let failed = reopened.is_err() || scene.pull_down(3, 4).is_err();
        assert!(failed, "tombstones: {tombstones}");
    }
    Ok(())
}

/// Marks of an input split between outputs lie in each part they reach, and
/// are lost to no gap between two.
#[test]
fn mark_across_several_outputs_covers_every_lost_key() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = two_levels(layout)?;
        let table = scene.table_in(0);
        let mut lost = BTreeSet::new();
        for at in [60, 100, 102, 140, 200] {
            if !lost.contains(&at) {
                lost.extend(scene.damage_block(&table, at)?);
            }
        }
        drop(table);
        // Small outputs, cut within what lies in the last level under a mark.
        scene.tree().major_compact(2_048, 0)?;
        assert!(scene.tree().table_count() > 4, "{layout:?}");
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}

/// A change query over a window that holds a lost change says so, and one
/// before it answers.
#[test]
fn change_queries_over_a_mark_fail_when_their_window_meets_it() -> crate::Result<()> {
    let scene = two_levels(Layout::Row)?;
    let first_version = SeqNo::from(KEYS) + 1;
    let lost = scene.damage_block(&scene.table_in(0), 100)?;
    scene.pull_down(0, 3)?;
    let AnyTree::Standard(tree) = scene.tree() else {
        unreachable!("no blob files");
    };
    let since = tree.scan_since_seqno(first_version).map(|_| ());
    assert!(matches!(since, Err(Error::Damaged(_))), "{since:?}");
    assert_eq!(tree.scan_since_seqno(scene.seqno)?.count(), 0);

    let changed = |from: u32, to: u32, window: (SeqNo, SeqNo)| {
        tree.has_changed_in_range(key(from)..key(to), window.0, window.1, |_| {
            Ok(crate::ChangeVerdict::Skip)
        })
    };
    let (first, last) = (*lost.first().unwrap(), *lost.last().unwrap());
    let window = (first_version, scene.seqno);
    let met = changed(first, last, window);
    assert!(matches!(met, Err(Error::Damaged(_))), "{met:?}");
    assert!(!changed(last + 1, KEYS, window)?);
    assert!(!changed(first, last, (scene.seqno, scene.seqno + 5))?);
    assert!(!changed(first, first, window)?, "bounds without a key");

    // Of the last key read back before the block only the versions below that
    // one are lost, so a window that starts at it misses none of them.
    let listed = tree.damaged_ranges()?;
    let read_back = index_of(listed[0].start());
    assert!(!lost.contains(&read_back));
    let (newest, _) = scene.written[&read_back].last().unwrap();
    let alone = |from: SeqNo| {
        tree.has_changed_in_range(key(read_back)..=key(read_back), from, scene.seqno, |_| {
            Ok(crate::ChangeVerdict::Skip)
        })
    };
    assert!(!alone(*newest)?);
    let met = alone(*newest - 1);
    assert!(matches!(met, Err(Error::Damaged(_))), "{met:?}");
    Ok(())
}

/// Integrity checks read a table with marks, and a check of its damage finds
/// none.
#[test]
fn verify_integrity_passes_over_a_tree_with_marks() -> crate::Result<()> {
    let mut scene = two_levels(Layout::Row)?;
    scene.damage_block(&scene.table_in(0), 100)?;
    scene.pull_down(0, 3)?;
    assert_verified(&mut scene)
}

/// Verifies the scene's files, copied to a real folder: the check reads them
/// by path.
fn assert_verified(scene: &mut Scene) -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let fs: Arc<dyn Fs> = Arc::new(crate::fs::StdFs);
    // Closed, so nothing removes a file from under the copy.
    scene.close();
    copy_folder(
        &*scene.fs,
        &std::path::absolute("/db").unwrap(),
        &*fs,
        folder.path(),
    )?;
    scene.reopen()?;
    let mut config = (scene.config)(&fs);
    config.path = folder.path().to_path_buf();
    let tree = config.open()?;
    let report = crate::verify::verify_integrity(&tree);
    assert!(report.is_ok(), "{report:?}");
    let report = crate::verify::verify_block_checksums(&tree);
    assert!(report.is_ok() && !report.has_warnings(), "{report:?}");
    crate::verify::verify_kv_checksums(&tree)?;
    let report = crate::scrub::patrol_scrub(&tree, &crate::scrub::PatrolScrubOptions::default());
    assert!(report.is_ok(), "{report:?}");
    Ok(())
}

// Blob files

/// How the values of a scene lie in its blob files.
#[derive(Clone, Copy, Debug)]
enum Frames {
    /// One value a frame.
    Single,
    /// Several values a frame.
    Packed,
    /// Several frames a value.
    Chunked,
}

impl Frames {
    fn value_len(self) -> usize {
        match self {
            Self::Single | Self::Packed => 200,
            Self::Chunked => 10_000,
        }
    }

    fn config(self, fs: &Arc<dyn Fs>, layout: Layout) -> Config {
        let options = KvSeparationOptions::default()
            .separation_threshold(64)
            .age_cutoff(1.0)
            .staleness_threshold(0.1);
        let options = match self {
            Self::Single => options.block_size(0),
            Self::Packed => options.block_size(1_024),
            Self::Chunked => options.chunk_size(core::num::NonZeroU32::new(4_096).unwrap()),
        };
        config_on(fs, layout).with_kv_separation(Some(options))
    }
}

/// The blob frame `i` is read from: its file, and its number there.
fn frame_of(tree: &AnyTree, i: u32) -> Option<(u64, u32)> {
    let entry = tree.get_internal_entry(&key(i), SeqNo::MAX).unwrap()?;
    entry.key.value_type.is_indirection().then(|| {
        let handle = BlobIndirection::decode_slice(&entry.value).unwrap().vhandle;
        (handle.blob_file_id, handle.frame)
    })
}

/// Damages the frame `i` reads from. Returns the keys that read from it.
fn damage_frame(scene: &Scene, i: u32) -> BTreeSet<u32> {
    let (file, frame) = frame_of(scene.tree(), i).expect("a separated value");
    let version = scene.tree().current_version();
    let blob = version.blob_files.get(file).unwrap();
    let (start, end) = blob.frame_span(frame).unwrap();
    damage_at(&*scene.fs, blob.path(), start + (end - start) / 2 - 20);
    (0..KEYS)
        .filter(|&i| frame_of(scene.tree(), i) == Some((file, frame)))
        .collect()
}

/// A tree whose first blob file is half dead, so its next major compaction
/// moves the live half.
fn half_dead_blobs(frames: Frames, layout: Layout) -> crate::Result<Scene> {
    let mut scene = Scene::new(move |fs| frames.config(fs, layout))?;
    for i in 0..KEYS {
        scene.put(i, frames.value_len());
    }
    scene.flush()?;
    for i in (0..KEYS).filter(|i| i % 4 < 2) {
        scene.put(i, frames.value_len());
    }
    scene.flush()?;
    scene.compact_all()?;
    Ok(scene)
}

/// Damage in a blob frame loses the values it held and nothing else: their
/// keys stay, and read as damaged.
#[test]
fn compaction_over_a_damaged_blob_frame_marks_the_values_it_held() -> crate::Result<()> {
    for &layout in LAYOUTS {
        for frames in [Frames::Single, Frames::Packed, Frames::Chunked] {
            let mut scene = half_dead_blobs(frames, layout)?;
            // Of the half still in the first file.
            let mut lost = damage_frame(&scene, 102);
            match frames {
                Frames::Packed => assert!(lost.len() > 1, "a block of several values"),
                Frames::Single | Frames::Chunked => assert_eq!(lost.len(), 1),
            }

            let result = scene.compact_all()?;
            assert_eq!(result.damage_recorded, lost.len(), "{layout:?} {frames:?}");
            for _ in 0..2 {
                scene.check(SeqNo::MAX, &lost)?;
                assert!(scene.tree().contains_key(key(102), SeqNo::MAX)?);
                let listed: Vec<_> = scene
                    .tree()
                    .damaged_ranges()?
                    .iter()
                    .map(|range| index_of(range.start()))
                    .collect();
                assert!(listed.iter().eq(&lost), "{listed:?}");
                scene.reopen()?;
            }
            let version = scene.tree().current_version();
            assert_eq!(
                version.iter_tables().map(|t| version_byte(&scene, t)).max(),
                Some(4)
            );
            drop(version);
            assert_verified(&mut scene)?;

            // Written again, a value is back, and nothing is left of its loss.
            scene.put(102, frames.value_len());
            lost.remove(&102);
            scene.flush()?;
            scene.check(SeqNo::MAX, &lost)?;
            scene.compact_all()?;
            scene.check(SeqNo::MAX, &lost)?;
            assert_eq!(scene.tree().damaged_ranges()?.len(), lost.len());
        }
    }
    Ok(())
}

/// With the option off the same compaction fails, and every other value reads.
#[test]
fn compaction_over_a_damaged_blob_frame_fails_with_the_option_off() -> crate::Result<()> {
    let mut scene = half_dead_blobs(Frames::Packed, Layout::Row)?;
    scene.config = Box::new(|fs| {
        Frames::Packed
            .config(fs, Layout::Row)
            .salvage_on_compaction(false)
    });
    scene.reopen()?;
    damage_frame(&scene, 102);
    let failed = scene.compact_all();
    assert!(
        failed.as_ref().is_err_and(Error::is_block_damage),
        "{failed:?}"
    );
    assert_eq!(scene.tree().damaged_ranges()?, []);
    Ok(())
}

/// In a row of cells only the lost cell is marked: the others still read, from
/// row and columnar tables alike.
#[test]
fn compaction_over_a_damaged_frame_marks_only_the_cell_it_held() -> crate::Result<()> {
    use crate::blob_tree::field_row::{FIRST_FIELD_COLUMN, Field};
    const SMALL: u16 = FIRST_FIELD_COLUMN;
    const LARGE: [u16; 2] = [SMALL + 1, SMALL + 2];

    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |fs| Frames::Single.config(fs, layout))?;
        let body = |i: u32, generation: u8| vec![i.to_le_bytes()[0] ^ generation; 300];
        let write = |scene: &mut Scene, keys: &mut dyn Iterator<Item = u32>, generation: u8| {
            let AnyTree::Blob(tree) = scene.tree() else {
                unreachable!("a blob tree");
            };
            let mut seqno = scene.seqno;
            for i in keys {
                let bodies = [body(i, generation), body(i, generation + 1)];
                tree.insert_cells(
                    key(i),
                    &[
                        Field::bytes(SMALL, b"small"),
                        Field::bytes(LARGE[0], &bodies[0]),
                        Field::bytes(LARGE[1], &bodies[1]),
                    ],
                    seqno,
                )?;
                seqno += 1;
            }
            tree.flush_active_memtable(0)?;
            scene.seqno = seqno;
            crate::Result::Ok(())
        };
        write(&mut scene, &mut (0..100), 1)?;
        write(&mut scene, &mut (0..100).filter(|i| i % 4 < 2), 3)?;
        scene.compact_all()?;

        let cells = |scene: &Scene, i: u32| {
            let AnyTree::Blob(tree) = scene.tree() else {
                unreachable!("a blob tree");
            };
            Ok::<_, Error>(tree.get_cells(key(i), SeqNo::MAX)?.expect("the row exists"))
        };
        // The second large cell of a row whose objects lie in the first file.
        let victim = 42;
        let entry = scene
            .tree()
            .get_internal_entry(&key(victim), SeqNo::MAX)?
            .unwrap();
        let refs = crate::blob_tree::field_row::row_refs(&entry.value)?;
        let handle = refs[1].0.vhandle;
        let version = scene.tree().current_version();
        let blob = version.blob_files.get(handle.blob_file_id).unwrap();
        let (start, end) = blob.frame_span(handle.frame).unwrap();
        damage_at(&*scene.fs, blob.path(), start + (end - start) / 2);
        drop(version);

        let result = scene.compact_all()?;
        assert_eq!(result.damage_recorded, 1, "{layout:?}");
        for _ in 0..2 {
            let row = cells(&scene, victim)?;
            assert_eq!(row.resolve(SMALL)?.as_deref(), Some(b"small".as_slice()));
            assert_eq!(
                row.resolve(LARGE[0])?.as_deref(),
                Some(body(victim, 1).as_slice())
            );
            assert_damaged_at(victim, &row.resolve(LARGE[1]));
            assert_damaged_at(victim, &row.fields().map(|_| ()));
            drop(row);
            assert_damaged_at(victim, &scene.tree().get(key(victim), SeqNo::MAX));
            // Its size was not lost.
            let whole = scene.tree().size_of(key(43), SeqNo::MAX)?;
            assert_eq!(scene.tree().size_of(key(victim), SeqNo::MAX)?, whole);
            assert_eq!(scene.tree().damaged_ranges()?.len(), 1);
            for i in (0..100).filter(|&i| i != victim) {
                assert!(scene.tree().get(key(i), SeqNo::MAX)?.is_some());
            }
            let failed = scene
                .tree()
                .iter(SeqNo::MAX, None)
                .filter_map(|item| item.into_inner().err())
                .collect::<Vec<_>>();
            assert!(matches!(failed[..], [Error::Damaged(_)]), "{failed:?}");
            // Carried by a compaction that has nothing else to move.
            assert_eq!(scene.compact_all()?.damage_recorded, 0);
            scene.reopen()?;
        }
    }
    Ok(())
}

/// The blob values only a lost table block pointed at are dead: what is left
/// of their file is accounted without them, so the file can go.
#[test]
fn blob_values_of_a_lost_table_block_are_reclaimed() -> crate::Result<()> {
    for &layout in LAYOUTS {
        let mut scene = Scene::new(move |fs| Frames::Single.config(fs, layout))?;
        for i in 0..KEYS {
            scene.put(i, 200);
        }
        scene.flush()?;
        let table = scene.table_in(0);
        let mut lost = BTreeSet::new();
        let mut at = 0;
        while at < KEYS {
            let mut keys = BTreeSet::new();
            let block = table.punch_offset_for(&key(at))?;
            for i in at..KEYS {
                if table.punch_offset_for(&key(i))? != block {
                    break;
                }
                keys.insert(i);
            }
            damage_at(&*scene.fs, &table.path, block + 40);
            at = keys.last().unwrap() + 1;
            lost.extend(keys);
        }
        scene.compact_all()?;
        scene.check(SeqNo::MAX, &lost)?;
        assert_eq!(
            scene.tree().blob_file_count(),
            0,
            "{layout:?}: no row points at the file any more"
        );
    }
    Ok(())
}
