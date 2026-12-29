// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Fuzzes recovery of a whole store. A process of its own runs a random
//! history of writes, flushes, collections, clears and reopens, and is killed
//! in it. Files of any kind are then damaged, the repair and the replay are
//! killed the same way, and what the open, the repair and the documented
//! replay make of what is left is compared with a model of the log.
//!
//! A case ends its process one of three ways:
//!
//! - killed inside an exact change of a real filesystem, a write cut at any
//!   byte: the process stands still in it until the kill comes, so the engine
//!   sees no failure and runs nothing more;
//! - killed at any moment, wherever that finds it;
//! - without power at an exact change: over a simulated disk, for a kill
//!   leaves the system's cache whole. What no finished sync covered is there
//!   or not, page by page.
//!
//! All but the second follow from the case's number. A failure prints it, and
//! `FUZZ_RECOVERY_CASE=<number>` runs that case alone. What the recovery began
//! from is written out too, and with `FUZZ_RECOVERY_DISK=<that folder>` beside
//! the number only the recovery is run, over that disk: so a case killed at any
//! moment, which its number does not bring back, can be run again as well. If
//! the recovery had been cut and it was the step after that failed, only that
//! step is run.

use super::reference_wal::ReferenceWal;
use super::{BatchEntry, CounterMerge, WalOp, WalRecord, apply, hides_older_history, replay_lost};
use lsm_tree::fs::{CrashFs, FaultFs, FaultInjector, Fs, FsOpenOptions, MemFs, StdFs, SyncMode};
use lsm_tree::{
    AbstractTree, AnyTree, Config, Guard, KvSeparationOptions, MAX_SEQNO, RepairPolicy,
    RepairReport, SequenceNumberCounter,
    config::{BlockSizePolicy, CompactionDurability, FlushDurability, ManifestRecoveryMode},
};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use test_log::test;

/// The first case; the ones after it count up.
const FIRST_CASE: u64 = 0xC0FF_EE00_0000_0000;
/// How many cases the run in the ordinary suite takes.
const SMOKE_CASES: u64 = 120;
/// How long the long run takes cases for,
const BUDGET: Duration = Duration::from_secs(45);
/// and at most, while a kind of case it is for has not come up.
const MOST: Duration = Duration::from_secs(240);

const COUNTERS: [&str; 3] = ["c0", "c1", "c2"];
const PLAIN: [&str; 8] = ["d0", "d1", "d2", "d3", "d4", "d5", "d6", "d7"];

type State = BTreeMap<Vec<u8>, Vec<u8>>;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `n`, 0 for an `n` of 0.
    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % (n.max(1) as u64)).expect("below a usize")
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

/// The store's folder on a disk in memory.
fn db() -> PathBuf {
    std::path::absolute("/db").expect("an absolute path")
}

struct FixedClock;

impl lsm_tree::Clock for FixedClock {
    fn unix_time(&self) -> Duration {
        Duration::from_secs(1_700_000_000)
    }
}

/// How the store of a case is configured.
#[derive(Clone, Debug)]
struct Shape {
    blobs: bool,
    deferred_flush: bool,
    deferred_compaction: bool,
    ecc: bool,
    barrier: bool,
    /// Whether the open drops an edit a kill cut short, or refuses it.
    drops_torn_tail: bool,
    pool: usize,
    rotate_log_at: u64,
    block_size: u32,
}

impl Shape {
    fn new(rng: &mut Rng) -> Self {
        Self {
            blobs: rng.one_in(2),
            deferred_flush: rng.one_in(4),
            deferred_compaction: rng.one_in(4),
            // Drawn either way, so a seed names one case in every build.
            ecc: rng.one_in(4) && cfg!(feature = "page_ecc"),
            barrier: rng.one_in(4),
            drops_torn_tail: rng.one_in(2),
            pool: *rng.pick(&[0, 0, 2]),
            rotate_log_at: *rng.pick(&[256, 1_024, 1 << 20]),
            block_size: *rng.pick(&[128, 512, 4_096]),
        }
    }

    fn defers(&self) -> bool {
        self.deferred_flush || self.deferred_compaction
    }

    /// The configuration of a store in memory.
    fn config(&self, fs: Arc<dyn Fs>, next_seqno: u64) -> Config {
        self.config_at(&db(), fs, SequenceNumberCounter::new(next_seqno))
    }

    fn config_at(&self, root: &Path, fs: Arc<dyn Fs>, seqno: SequenceNumberCounter) -> Config {
        let mut config = Config::new(root, seqno, SequenceNumberCounter::default())
            .with_merge_operator(Some(Arc::new(CounterMerge)))
            .with_shared_fs(fs)
            .with_clock(Arc::new(FixedClock))
            .table_file_pool(self.pool)
            .table_file_refill_inline(true)
            .compaction_threads(1)
            .page_ecc(self.ecc)
            .manifest_log_rotate_bytes(self.rotate_log_at)
            .data_block_size_policy(BlockSizePolicy::all(self.block_size));
        if self.blobs {
            config = config.with_kv_separation(Some(
                // Small frames, so that one damaged leaves others to salvage.
                KvSeparationOptions::default()
                    .separation_threshold(64)
                    .block_size(512),
            ));
        }
        if self.deferred_flush {
            config = config.flush_durability(FlushDurability::Deferred);
        }
        if self.deferred_compaction {
            config = config.compaction_durability(CompactionDurability::Deferred);
        }
        if self.barrier {
            config = config.sync_mode(SyncMode::Barrier);
        }
        if self.drops_torn_tail {
            config =
                config.manifest_recovery_mode(ManifestRecoveryMode::TolerateCorruptedTailRecords);
        }
        config
    }
}

/// What a store's folder holds, by paths within it.
#[derive(Clone, Default)]
struct Image {
    folders: Vec<PathBuf>,
    files: BTreeMap<PathBuf, Vec<u8>>,
}

impl Image {
    fn of(fs: &dyn Fs, root: &Path) -> Self {
        let mut image = Self::default();
        let mut left = vec![PathBuf::new()];
        while let Some(folder) = left.pop() {
            // A crash may take the store's folder itself.
            let Ok(entries) = fs.read_dir(&root.join(&folder)) else {
                continue;
            };
            image.folders.push(folder.clone());
            for entry in entries {
                let name = folder.join(&entry.file_name);
                let path = root.join(&name);
                if entry.is_dir {
                    left.push(name);
                    continue;
                }
                let len = fs.metadata(&path).expect("a listed file").len;
                let mut bytes = vec![0; usize::try_from(len).expect("a small file")];
                let file = fs
                    .open(&path, &FsOpenOptions::new().read(true))
                    .expect("a listed file opens");
                let read = file.read_at(&mut bytes, 0).expect("a listed file reads");
                assert_eq!(read, bytes.len(), "a whole read of {}", path.display());
                image.files.insert(name, bytes);
            }
        }
        image.folders.sort();
        image
    }

    fn write_to(&self, fs: &dyn Fs, root: &Path) {
        for folder in &self.folders {
            fs.create_dir_all(&root.join(folder)).expect("a folder");
        }
        for (path, bytes) in &self.files {
            let mut file = fs
                .open(
                    &root.join(path),
                    &FsOpenOptions::new().write(true).create(true),
                )
                .expect("a file");
            file.write_all(bytes).expect("a write");
        }
    }

    /// A disk in memory with the store at [`db`].
    fn disk(&self) -> MemFs {
        let fs = MemFs::new();
        self.write_to(&fs, &db());
        fs
    }

    /// The content `disk` keeps of what was written to it when its power goes
    /// out now, and whether steps that returned are lost with it: under
    /// [`SyncMode::Barrier`] a power loss may take the last of them.
    ///
    /// What the finished syncs cover is there. Of the rest any part is: a
    /// file made or not, its new length with or without the bytes, any of its
    /// pages. What a sync covered before a rename no sync covers is not torn:
    /// the file is there or not. One that is not what it was grown is there
    /// whole, old or new, for it was put in place by a rename.
    fn without_power(disk: &CrashFs, rng: &mut Rng) -> (Self, bool) {
        let written = Self::of(&*disk.inner(), &db());
        let synced: BTreeMap<PathBuf, Vec<u8>> = written
            .files
            .keys()
            .filter_map(|path| Some((path.clone(), disk.synced_content(&db().join(path))?)))
            .collect();
        let ordered = disk.ordered_steps();
        let kept = rng.below(ordered + 1);
        disk.crash_keeping(kept);
        let mut image = Self::of(&*disk.inner(), &db());
        if kept < ordered {
            // Nothing issued behind a barrier overtakes it.
            return (image, true);
        }
        for (path, bytes) in written.files {
            let durable = image.files.get(&path);
            let left = match durable {
                Some(durable) if bytes.starts_with(durable) => partly_written(durable, &bytes, rng),
                Some(durable) if rng.one_in(2) => durable.clone(),
                Some(_) => bytes,
                None if rng.one_in(2) => continue,
                None => match synced.get(&path) {
                    Some(synced) if bytes.starts_with(synced) => {
                        partly_written(synced, &bytes, rng)
                    }
                    Some(synced) => synced.clone(),
                    None => partly_written(&[], &bytes, rng),
                },
            };
            image.files.insert(path, left);
        }
        (image, false)
    }

    /// Whether a table that is empty, or among the `damaged`, is newer than one
    /// with content. A compaction may have written it from the older one, and
    /// its record of that is then gone: a tree empties the tables a compaction
    /// consumed without a sync, so a power loss may keep the emptying of the
    /// newer one alone.
    fn hides_a_compaction(&self, damaged: &[(String, PathBuf)]) -> bool {
        let id = |path: &Path| -> Option<u64> {
            let name = path.strip_prefix("tables").ok()?;
            name.to_str()?.parse().ok()
        };
        let emptied = self.files.iter().filter(|(_, bytes)| bytes.is_empty());
        let unread = emptied
            .map(|(path, _)| path)
            .chain(damaged.iter().map(|(_, path)| path))
            .filter_map(|path| id(path))
            .max();
        let oldest = self
            .files
            .iter()
            .filter(|(_, bytes)| !bytes.is_empty())
            .filter_map(|(path, _)| id(path))
            .min();
        matches!((oldest, unread), (Some(oldest), Some(unread)) if oldest < unread)
    }

    /// Damages one file, each kind of file as likely, those that hold nothing
    /// to damage now and then; `None` with none there. Returns what was done
    /// to which kind and to which file.
    fn damage(&mut self, rng: &mut Rng) -> Option<(String, PathBuf)> {
        let empty_too = rng.one_in(8);
        let mut kinds: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
        for (path, bytes) in &self.files {
            if empty_too || !bytes.is_empty() {
                kinds.entry(kind_of(path)).or_default().push(path.clone());
            }
        }
        let kinds: Vec<_> = kinds.into_iter().collect();
        if kinds.is_empty() {
            return None;
        }
        let (kind, paths) = rng.pick(&kinds);
        let path = rng.pick(paths).clone();
        let bytes = self.files.get_mut(&path).expect("a listed file");
        let how = if bytes.is_empty() {
            3
        } else {
            *rng.pick(&[0, 0, 0, 1, 1, 1, 2, 3])
        };
        let how = match how {
            0 => {
                let at = rng.below(bytes.len());
                bytes[at] ^= 1 << rng.below(8);
                "flipped"
            }
            1 => {
                let from = rng.below(bytes.len());
                // A few bytes as often as any stretch of the file: what lies
                // behind them is then whole, and can be salvaged.
                let most = *rng.pick(&[64, bytes.len()]);
                let len = 1 + rng.below(most.min(bytes.len() - from));
                bytes[from..from + len].fill(0);
                "zeroed"
            }
            2 => {
                bytes.truncate(rng.below(bytes.len()));
                "truncated"
            }
            _ => {
                self.files.remove(&path);
                "deleted"
            }
        };
        Some((format!("{how} {kind}"), path))
    }
}

/// A file synced as `durable` and grown to `bytes` since, as a power loss
/// leaves it: of any length between, each page past the synced ones written
/// or not. One that is not reads as zeros, or as what the disk held there.
fn partly_written(durable: &[u8], bytes: &[u8], rng: &mut Rng) -> Vec<u8> {
    const PAGE: usize = 4_096;
    let grown = bytes.len() - durable.len();
    let any = rng.below(grown + 1);
    let len = durable.len() + *rng.pick(&[0, grown, any]);
    let filler = *rng.pick(&[0, 0, 0xA5]);
    let mut left = durable.to_vec();
    while left.len() < len {
        let end = len.min((left.len() / PAGE + 1) * PAGE);
        if rng.one_in(2) {
            left.extend_from_slice(&bytes[left.len()..end]);
        } else {
            left.resize(end, filler);
        }
    }
    left
}

/// The kind of file at `path`: its name in the store with `#` for its numbers.
fn kind_of(path: &Path) -> String {
    let name = path.to_string_lossy().replace('\\', "/");
    let mut kind = String::new();
    for c in name.chars() {
        if !c.is_ascii_digit() {
            kind.push(c);
        } else if !kind.ends_with('#') {
            kind.push('#');
        }
    }
    kind
}

/// The state a read at snapshot `at` finds after `log`.
fn state_at(log: &[WalRecord], at: u64) -> State {
    fn merge(state: &mut State, key: &[u8], operand: &[u8]) {
        let number = |bytes: &[u8]| i64::from_le_bytes(bytes.try_into().expect("8 bytes"));
        let base = state.get(key).map_or(0, |value| number(value));
        let sum = base + number(operand);
        state.insert(key.to_vec(), sum.to_le_bytes().to_vec());
    }
    let mut state = State::new();
    for record in log.iter().filter(|record| record.seqno < at) {
        match &record.op {
            WalOp::Insert { key, value } => {
                state.insert(key.clone(), value.clone());
            }
            WalOp::Remove { key } | WalOp::RemoveWeak { key } => {
                state.remove(key);
            }
            WalOp::RemoveRange { start, end } => state.retain(|key, _| key < start || key >= end),
            WalOp::Merge { key, value } => merge(&mut state, key, value),
            WalOp::Batch { entries } => {
                for entry in entries {
                    match entry {
                        BatchEntry::Insert { key, value } => {
                            state.insert(key.clone(), value.clone());
                        }
                        BatchEntry::Remove { key } | BatchEntry::RemoveWeak { key } => {
                            state.remove(key);
                        }
                        BatchEntry::Merge { key, value } => merge(&mut state, key, value),
                    }
                }
            }
        }
    }
    state
}

/// What the caller of the tree knows: its log, which it trims only by a clear,
/// and what it read off the tree after the last step that returned.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Caller {
    log: Vec<WalRecord>,
    /// The highest seqno read as persisted. A compaction may zero the seqno
    /// of the record that had it, so the tree may show a lower one later.
    w: u64,
    /// The retention floor what is on disk has at least.
    floor: u64,
    /// Whether `floor` is exact.
    floor_exact: bool,
    /// Above every seqno drawn.
    next_seqno: u64,
    /// A step that replaces content was cut short: the caller does it again
    /// after the recovery, for either outcome is right.
    redo: bool,
    /// The store was cleared: tables from before it may still be there.
    cleared: bool,
    /// By [`Image::hides_a_compaction`]: tables a compaction consumed may
    /// still be there, with nothing left to tell.
    compaction_hidden: bool,
}

/// The seqno a replay begins above, for a caller that recorded `w` and finds
/// `persisted` and `floor` (`None` if not known) in the recovered tree.
///
/// A flush that returned unrecorded shows as a higher `persisted`. A lower one
/// is a compaction's doing up to the floor. Above it a compaction drops only
/// deletes that hide nothing, which are as well replayed: anything else that
/// does not show there is gone.
fn replay_above(w: u64, persisted: u64, floor: Option<u64>) -> u64 {
    persisted.max(floor.map_or(w, |floor| w.min(floor)))
}

impl Caller {
    /// Whether the replay begins with a clear: a step has to be done again,
    /// or tables a clear dropped or a compaction consumed came back for want
    /// of the manifest.
    ///
    /// The documentation has a caller with the whole log do so whenever the
    /// manifest was lost. Here the repair is held to more: where the tables
    /// themselves tell what became of each, it has to find that out.
    fn starts_over(&self, floor: Option<u64>) -> bool {
        self.redo || (self.cleared || self.compaction_hidden) && floor.is_none()
    }

    /// What a process that kept its [`Journal`] in `folder` leaves to the
    /// next one, and the step it died in.
    fn load(folder: &Path) -> std::io::Result<(Self, String)> {
        let notes = std::fs::read_to_string(folder.join("notes"))?;
        let mut notes = notes.split(' ');
        let mut number = || -> u64 {
            let note = notes.next().expect("a note for each field");
            note.parse().expect("a number")
        };
        let caller = Self {
            log: ReferenceWal::open(folder.join("wal"))?.records()?,
            w: number(),
            floor: number(),
            floor_exact: number() == 1,
            next_seqno: number(),
            redo: number() == 1,
            cleared: number() == 1,
            compaction_hidden: number() == 1,
        };
        Ok((caller, notes.collect()))
    }
}

/// The caller's own files, outside the store, which it goes by after it was
/// killed.
struct Journal {
    folder: PathBuf,
    wal: ReferenceWal,
}

impl Journal {
    fn new(folder: &Path, caller: &Caller) -> std::io::Result<Self> {
        let mut journal = Self {
            folder: folder.to_path_buf(),
            wal: ReferenceWal::create(folder.join("wal"))?,
        };
        for record in &caller.log {
            journal.wal.write(record)?;
        }
        journal.note(caller, "nothing")?;
        Ok(journal)
    }

    /// Replaces the notes, whole or not at all.
    fn note(&self, caller: &Caller, doing: &str) -> std::io::Result<()> {
        let next = self.folder.join("notes.next");
        std::fs::write(
            &next,
            format!(
                "{} {} {} {} {} {} {} {doing}",
                caller.w,
                caller.floor,
                u8::from(caller.floor_exact),
                caller.next_seqno,
                u8::from(caller.redo),
                u8::from(caller.cleared),
                u8::from(caller.compaction_hidden),
            ),
        )?;
        std::fs::rename(next, self.folder.join("notes"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Write,
    Flush,
    Compact,
    Persist,
    Clear,
    Rebuild,
    Ingest,
    Reopen,
}

/// The disk a process works on.
#[derive(Clone)]
struct Disk {
    fs: Arc<dyn Fs>,
    injector: Arc<FaultInjector>,
    root: PathBuf,
    /// The simulated disk under it, for one that loses its power.
    simulated: Option<CrashFs>,
}

impl Disk {
    /// The filesystem of the machine, with the store at `root`.
    fn real(root: PathBuf) -> Self {
        let fs = FaultFs::new(StdFs);
        Self {
            injector: fs.injector(),
            fs: Arc::new(fs),
            root,
            simulated: None,
        }
    }

    /// A simulated disk that holds `image`.
    fn simulated(image: &Image) -> Self {
        let simulated = CrashFs::new(image.disk());
        let fs = FaultFs::new(simulated.clone());
        Self {
            injector: fs.injector(),
            fs: Arc::new(fs),
            root: db(),
            simulated: Some(simulated),
        }
    }
}

/// A store under its random history.
struct Run {
    shape: Shape,
    disk: Disk,
    seqno: SequenceNumberCounter,
    tree: Option<AnyTree>,
    caller: Caller,
    journal: Option<Journal>,
    /// The steps taken and what the tree showed after each, for a failure.
    trace: String,
}

impl Run {
    /// Opens a new store on `disk`; the caller keeps a journal in `journal`.
    fn new(shape: &Shape, disk: Disk, journal: Option<&Path>) -> lsm_tree::Result<Self> {
        let seqno = SequenceNumberCounter::new(1);
        let tree = shape
            .config_at(&disk.root, disk.fs.clone(), seqno.clone())
            .open()?;
        disk.injector.clear();
        let caller = Caller {
            floor_exact: true,
            next_seqno: seqno.get(),
            ..Caller::default()
        };
        Ok(Self {
            shape: shape.clone(),
            disk,
            seqno,
            tree: Some(tree),
            journal: journal
                .map(|folder| Journal::new(folder, &caller))
                .transpose()?,
            caller,
            trace: String::new(),
        })
    }

    fn tree(&self) -> &AnyTree {
        self.tree.as_ref().expect("an open tree")
    }

    fn write(&mut self, rng: &mut Rng) -> lsm_tree::Result<()> {
        let op = if rng.one_in(6) {
            let mut entries: Vec<BatchEntry> = Vec::new();
            let mut taken = Vec::new();
            // A large one puts several values into one blob file.
            for _ in 0..*rng.pick(&[2, 3, 4, 12, 12]) {
                let key = any_key(rng);
                if taken.contains(&key) {
                    continue;
                }
                taken.push(key);
                entries.push(match self.point_write(rng, key) {
                    WalOp::Insert { key, value } => BatchEntry::Insert { key, value },
                    WalOp::Remove { key } => BatchEntry::Remove { key },
                    WalOp::RemoveWeak { key } => BatchEntry::RemoveWeak { key },
                    WalOp::Merge { key, value } => BatchEntry::Merge { key, value },
                    other => unreachable!("not a point write: {other:?}"),
                });
            }
            WalOp::Batch { entries }
        } else if rng.one_in(12) {
            let (a, b) = (any_key(rng), any_key(rng));
            let mut end = a.max(b).as_bytes().to_vec();
            end.push(0);
            WalOp::RemoveRange {
                start: a.min(b).as_bytes().to_vec(),
                end,
            }
        } else {
            let key = any_key(rng);
            self.point_write(rng, key)
        };
        let record = WalRecord {
            seqno: self.seqno.next(),
            op,
        };
        if let Some(journal) = &mut self.journal {
            journal.wal.write(&record)?;
        }
        apply(self.tree(), &record)?;
        self.caller.log.push(record);
        Ok(())
    }

    /// Notes `caller` in the journal, if one is kept.
    fn note(&self, caller: &Caller, doing: &str) -> lsm_tree::Result<()> {
        if let Some(journal) = &self.journal {
            journal.note(caller, doing)?;
        }
        Ok(())
    }

    /// Runs `step`, with the journal telling at each moment what a caller
    /// killed then goes by.
    fn step(&mut self, step: Step, rng: &mut Rng) -> lsm_tree::Result<()> {
        let replaces = matches!(step, Step::Clear | Step::Rebuild | Step::Ingest);
        let mut cut = self.caller.clone();
        // No step draws as many seqnos.
        cut.next_seqno = self.seqno.get() + 64;
        cut.floor_exact &= step == Step::Write;
        cut.redo = replaces;
        cut.cleared |= matches!(step, Step::Clear | Step::Rebuild);
        self.note(&cut, &format!("{step:?}"))?;
        self.caller.cleared = cut.cleared;
        self.take_step(step, rng)?;
        self.caller.next_seqno = self.seqno.get();
        self.note(&self.caller, "nothing")
    }

    /// A write of `key` the engine's contract allows after the log so far: a
    /// weak delete only for a key written once, by a put, a merge operand only
    /// onto a base the log holds.
    fn point_write(&self, rng: &mut Rng, key: &str) -> WalOp {
        let key = key.as_bytes().to_vec();
        let mut writes = 0;
        let mut put = false;
        let mut based = false;
        for record in &self.caller.log {
            if !hides_older_history(&record.op, &key) {
                continue;
            }
            based = true;
            if matches!(record.op, WalOp::RemoveRange { .. }) {
                continue;
            }
            writes += 1;
            put = match &record.op {
                WalOp::Insert { .. } => true,
                WalOp::Batch { entries } => entries
                    .iter()
                    .any(|entry| matches!(entry, BatchEntry::Insert { key: k, .. } if *k == key)),
                _ => false,
            };
        }
        let choice = rng.below(8);
        if key[0] == b'c' {
            let value = i64::try_from(rng.below(1_000))
                .expect("a small number")
                .to_le_bytes()
                .to_vec();
            return match choice {
                0 => WalOp::Remove { key },
                1 => WalOp::Insert { key, value },
                _ if based => WalOp::Merge { key, value },
                _ => WalOp::Insert { key, value },
            };
        }
        match choice {
            0 => WalOp::Remove { key },
            1..=3 if writes == 1 && put => WalOp::RemoveWeak { key },
            _ => WalOp::Insert {
                key,
                value: plain_value(rng),
            },
        }
    }

    /// A collection watermark: often none, never above `most`.
    fn watermark(most: u64, rng: &mut Rng) -> u64 {
        if rng.one_in(3) {
            return 0;
        }
        rng.below(usize::try_from(most).expect("a small seqno") + 1) as u64
    }

    /// Closes the tree and opens it again.
    fn reopen(&mut self) -> lsm_tree::Result<()> {
        drop(self.tree.take());
        // What the tree's own thread was left to delete.
        for path in self.disk.injector.take_held_removals() {
            self.disk.fs.remove_file(&path)?;
        }
        let config =
            self.shape
                .config_at(&self.disk.root, self.disk.fs.clone(), self.seqno.clone());
        self.tree = Some(config.open()?);
        Ok(())
    }

    fn take_step(&mut self, step: Step, rng: &mut Rng) -> lsm_tree::Result<()> {
        match step {
            Step::Write => return self.write(rng),
            Step::Flush => {
                let watermark = Self::watermark(self.seqno.get(), rng);
                self.tree().flush_active_memtable(watermark)?;
            }
            Step::Compact => {
                // Collects nothing the caller has not recorded as persisted:
                // it could not tell that from what was never flushed.
                let watermark = Self::watermark(self.caller.w + 1, rng);
                self.tree().major_compact(u64::MAX, watermark)?;
            }
            Step::Persist => self.tree().persist_flushes()?,
            Step::Clear => {
                self.tree().clear()?;
                self.caller.log.clear();
                if let Some(journal) = &mut self.journal {
                    journal.wal.trim_through(u64::MAX)?;
                }
            }
            Step::Rebuild => {
                self.tree().clear()?;
                for record in &self.caller.log {
                    apply(self.tree(), record)?;
                }
                self.tree().flush_active_memtable(0)?;
                self.tree().persist_flushes()?;
                // The log begins at the last clear, if there was one: the
                // snapshots from before its first record stay refused.
                if let Some(first) = self.caller.log.first() {
                    self.tree().lower_retention_floor(first.seqno - 1)?;
                }
            }
            Step::Ingest => {
                let mut rows = BTreeMap::new();
                for _ in 0..1 + rng.below(4) {
                    rows.insert(*rng.pick(&PLAIN), plain_value(rng));
                }
                let mut ingestion = self.tree().ingestion()?;
                for (key, value) in &rows {
                    ingestion.write(key.as_bytes(), value.as_slice())?;
                }
                ingestion.finish()?;
                let seqno = self
                    .tree()
                    .get_highest_persisted_seqno()
                    .expect("an ingested table");
                let record = WalRecord {
                    seqno,
                    op: WalOp::Batch {
                        entries: rows
                            .into_iter()
                            .map(|(key, value)| BatchEntry::Insert {
                                key: key.as_bytes().to_vec(),
                                value,
                            })
                            .collect(),
                    },
                };
                if let Some(journal) = &mut self.journal {
                    journal.wal.write(&record)?;
                }
                self.caller.log.push(record);
            }
            Step::Reopen => {
                self.reopen()?;
                let above = replay_above(
                    self.caller.w,
                    self.tree().get_highest_persisted_seqno().unwrap_or(0),
                    Some(self.tree().retention_floor()),
                );
                for record in &self.caller.log {
                    if record.seqno > above {
                        apply(self.tree(), record)?;
                    }
                }
            }
        }
        // Read off the tree now that the step returned. An install that
        // defers its durability leaves the disk behind the tree.
        let persisted = self.tree().get_highest_persisted_seqno().unwrap_or(0);
        self.caller.w = match step {
            // The content is another one.
            Step::Clear | Step::Rebuild => persisted,
            _ => self.caller.w.max(persisted),
        };
        let floor = self.tree().retention_floor();
        let on_disk =
            !self.shape.defers() || !matches!(step, Step::Flush | Step::Compact | Step::Reopen);
        if on_disk {
            self.caller.floor = floor;
        }
        self.caller.floor_exact = on_disk && step != Step::Rebuild
            || self.caller.floor_exact && floor == self.caller.floor;
        self.trace.push_str(&format!(
            "    {step:?} before {}: persisted {persisted}, w {}, floor {floor}, {} tables\n",
            self.seqno.get(),
            self.caller.w,
            self.tree().table_count(),
        ));
        Ok(())
    }
}

fn any_key(rng: &mut Rng) -> &'static str {
    let at = rng.below(COUNTERS.len() + PLAIN.len());
    COUNTERS
        .iter()
        .chain(&PLAIN)
        .nth(at)
        .expect("one of the keys")
}

/// A value no other write has, small or large enough to go to a blob file.
fn plain_value(rng: &mut Rng) -> Vec<u8> {
    let len = *rng.pick(&[8, 40, 200, 900]);
    let mut value = Vec::with_capacity(len + 8);
    while value.len() < len {
        value.extend_from_slice(&rng.next().to_le_bytes());
    }
    value
}

/// Runs the history of case `seed` in `run`.
fn history(seed: u64, run: &mut Run) -> Result<(), String> {
    let mut rng = Rng(seed);
    for _ in 0..12 + rng.below(40) {
        let step = match rng.below(40) {
            0..=24 => Step::Write,
            25..=30 => Step::Flush,
            31..=33 => Step::Compact,
            34 => Step::Persist,
            35 => Step::Clear,
            36 => Step::Rebuild,
            37 => Step::Ingest,
            _ => Step::Reopen,
        };
        run.step(step, &mut rng)
            .map_err(|e| format!("{step:?} of a live tree: {e:?}"))?;
        // A later step may put right what this one got wrong. The process to
        // be killed keeps a journal, and leaves the reads to the run before.
        if run.journal.is_none() && step != Step::Write {
            let tree = run.tree();
            check_reads(
                tree,
                &run.caller.log,
                tree.retention_floor(),
                &format!("a live tree after {step:?}"),
            )?;
        }
    }
    Ok(())
}

/// What a read of one key gave; `None` where it was refused.
type PointRead = (&'static str, Option<Option<Vec<u8>>>);

/// The tree's whole state at snapshot `at`, by a scan and by a read of every
/// key. `None` in place of what a read refuses.
fn read_at(tree: &AnyTree, at: u64) -> (Option<State>, Vec<PointRead>) {
    let scanned: lsm_tree::Result<State> = tree
        .iter(at, None)
        .map(|guard| {
            let (key, value) = guard.into_inner()?;
            Ok((key.to_vec(), value.to_vec()))
        })
        .collect();
    let points = COUNTERS
        .iter()
        .chain(&PLAIN)
        .map(|key| {
            let read = tree.get(key, at).ok();
            (*key, read.map(|value| value.map(|value| value.to_vec())))
        })
        .collect();
    (scanned.ok(), points)
}

/// Compares the tree with `log` at the latest snapshot and at every one above
/// `floor` that a write tells from its neighbour. Refused reads pass only
/// with `refusals` allowed.
fn check_reads_allowing(
    tree: &AnyTree,
    log: &[WalRecord],
    floor: u64,
    refusals: bool,
    what: &str,
) -> Result<(), String> {
    let snapshots = log
        .iter()
        .map(|record| record.seqno + 1)
        .filter(|at| *at > floor)
        .chain([MAX_SEQNO]);
    for at in snapshots {
        let expected = state_at(log, at);
        let (scanned, points) = read_at(tree, at);
        match scanned {
            Some(scanned) if scanned != expected => {
                return Err(format!(
                    "{what}: a scan at {at} (floor {floor}) differs: {}",
                    difference(&scanned, &expected)
                ));
            }
            None if !refusals => {
                return Err(format!("{what}: a scan at {at} (floor {floor}) is refused"));
            }
            _ => {}
        }
        for (key, value) in points {
            match value {
                Some(value) if value.as_ref() != expected.get(key.as_bytes()) => {
                    return Err(format!(
                        "{what}: {key} at {at} (floor {floor}) reads {:?}, not {:?}",
                        value.as_deref().map(short),
                        expected.get(key.as_bytes()).map(|value| short(value)),
                    ));
                }
                None if !refusals => {
                    return Err(format!("{what}: {key} at {at} (floor {floor}) is refused"));
                }
                _ => {}
            }
        }
    }
    Ok(())
}

fn check_reads(tree: &AnyTree, log: &[WalRecord], floor: u64, what: &str) -> Result<(), String> {
    check_reads_allowing(tree, log, floor, false, what)
}

fn short(value: &[u8]) -> String {
    match <[u8; 8]>::try_from(value) {
        Ok(number) => i64::from_le_bytes(number).to_string(),
        Err(_) => format!("{:02x?}.. of {}", &value[..value.len().min(4)], value.len()),
    }
}

fn difference(found: &State, expected: &State) -> String {
    let mut keys: Vec<_> = found.keys().chain(expected.keys()).collect();
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .filter(|key| found.get(*key) != expected.get(*key))
        .map(|key| {
            format!(
                "{} is {:?}, not {:?}; ",
                String::from_utf8_lossy(key),
                found.get(key).map(|value| short(value)),
                expected.get(key).map(|value| short(value)),
            )
        })
        .collect()
}

/// How often each kind of case came up.
#[derive(Default)]
struct Coverage(Mutex<BTreeMap<String, u64>>);

impl Coverage {
    fn holds(&self, all: &[String]) -> bool {
        let seen = self.0.lock().expect("not poisoned");
        all.iter().all(|what| seen.contains_key(what))
    }

    fn hit(&self, what: impl Into<String>) {
        *self
            .0
            .lock()
            .expect("no case panics holding it")
            .entry(what.into())
            .or_default() += 1;
    }
}

/// What a case did to the disk besides stopping the writes to it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Harm {
    damaged: bool,
    /// Pages of what was not synced may be missing.
    power_lost: bool,
    log: LogHarm,
}

/// What the damage did to the manifest's log.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum LogHarm {
    /// Nothing that reads as a log written that way.
    #[default]
    None,
    /// It lost its end. Between two records, or anywhere in the mode that drops
    /// a torn edit, it reads as the shorter log it once was, and the tree opens
    /// as it was then.
    Cut,
    /// It is gone. Beside the first snapshot of a store without a file, that
    /// reads as a creation cut short.
    Gone,
}

impl LogHarm {
    const ALL: [(Self, &str); 3] = [
        (Self::None, "none"),
        (Self::Cut, "cut"),
        (Self::Gone, "gone"),
    ];

    fn name(self) -> &'static str {
        Self::ALL
            .iter()
            .find(|(harm, _)| *harm == self)
            .expect("a name for each")
            .1
    }

    fn named(name: &str) -> Self {
        Self::ALL
            .iter()
            .find(|(_, other)| *other == name)
            .expect("a harm of the log")
            .0
    }
}

/// Opens the disk without a repair: refused, or right in every read it serves
/// once the log's tail is replayed.
fn check_open(
    image: &Image,
    shape: &Shape,
    caller: &Caller,
    Harm {
        damaged,
        power_lost,
        log,
    }: Harm,
    coverage: &Coverage,
) -> Result<(), String> {
    let log_cut = log == LogHarm::Cut;
    let config = shape.config(Arc::new(image.disk()), caller.next_seqno);
    let tree = match config.open() {
        Ok(tree) => tree,
        Err(_) if damaged => {
            coverage.hit("open refused");
            return Ok(());
        }
        Err(lsm_tree::Error::TornManifestEditLog { kind: "truncated" })
            if !shape.drops_torn_tail =>
        {
            coverage.hit("torn edit refused");
            return Ok(());
        }
        // Edits no sync covered need not be there from the first to the last.
        Err(lsm_tree::Error::TornManifestEditLog { .. }) if power_lost => {
            coverage.hit("edit with pages missing refused");
            return Ok(());
        }
        Err(e) => return Err(format!("the open of an undamaged store: {e:?}")),
    };
    let persisted = tree.get_highest_persisted_seqno().unwrap_or(0);
    if log_cut {
        coverage.hit("open served a manifest log cut short");
        check_nothing_invented(&tree, caller)?;
    }
    if caller.redo || log_cut {
        return match redo(&tree, caller) {
            Ok(()) => check_reads(&tree, &caller.log, MAX_SEQNO - 1, "redone after an open"),
            Err(_) if damaged => Ok(()),
            Err(e) => Err(format!("redoing the step after an open: {e:?}")),
        };
    }
    let floor = tree.retention_floor();
    // An undamaged store holds everything up to `w`: only what is above is
    // replayed, so the reads below tell when it does not.
    let above = if damaged {
        replay_above(caller.w, persisted, Some(floor))
    } else {
        persisted.max(caller.w)
    };
    if !damaged && (floor < caller.floor || caller.floor_exact && floor != caller.floor) {
        return Err(format!("the open has floor {floor}, not {}", caller.floor));
    }
    for record in caller.log.iter().filter(|r| r.seqno > above) {
        apply(&tree, record).map_err(|e| format!("the tail after an open: {e:?}"))?;
    }
    coverage.hit(if damaged {
        "open served a damaged store"
    } else {
        "open served an undamaged store"
    });
    check_reads_allowing(&tree, &caller.log, floor, damaged, "after an open")
}

/// Checks that a tree opened at some earlier state reads no value that was
/// never written. What a clear dropped is in no log to compare with.
fn check_nothing_invented(tree: &AnyTree, caller: &Caller) -> Result<(), String> {
    if caller.cleared {
        return Ok(());
    }
    for (key, value) in read_at(tree, MAX_SEQNO).1 {
        let Some(Some(value)) = value else {
            continue;
        };
        let written = caller.log.iter().any(|record| {
            state_at(&caller.log, record.seqno + 1).get(key.as_bytes()) == Some(&value)
        });
        // An ingestion cut short is in the tables, not yet in the log.
        if !written && !caller.redo {
            return Err(format!(
                "{key} reads {}, which it never was, under a manifest log cut short",
                short(&value)
            ));
        }
    }
    Ok(())
}

/// Does the cut step again: the content is replaced by what the log holds.
fn redo(tree: &AnyTree, caller: &Caller) -> lsm_tree::Result<()> {
    tree.clear()?;
    for record in &caller.log {
        apply(tree, record)?;
    }
    tree.flush_active_memtable(0)
}

/// How the repair of a case is asked for.
#[derive(Clone, Copy, Debug)]
struct Policy {
    salvage: bool,
    allow_resurrection: bool,
}

/// A repaired store and what its caller goes by when it replays.
struct Repaired {
    tree: AnyTree,
    config: Config,
    report: RepairReport,
    /// What the replay begins above, by [`replay_above`].
    w: u64,
}

fn repair(config: Config, caller: &Caller, policy: Policy) -> Result<Repaired, String> {
    let report = config
        .repair_with_resurrection(policy.salvage, policy.allow_resurrection)
        .map_err(|e| format!("the repair: {e:?}"))?;
    let tree = config
        .clone()
        .open()
        .map_err(|e| format!("the open after the repair: {e:?}, {report:?}"))?;
    let mut repaired = Repaired {
        tree,
        config,
        report,
        w: caller.w,
    };
    let persisted = repaired.tree.get_highest_persisted_seqno().unwrap_or(0);
    repaired.w = replay_above(caller.w, persisted, known_floor(&repaired));
    Ok(repaired)
}

/// What a repair must give the same of for the same bytes.
fn fingerprint(repaired: &mut Repaired) -> String {
    let id = std::mem::take(&mut repaired.report.id);
    let print = format!(
        "{:?} floor {} {:?} {:?}",
        repaired.report,
        repaired.tree.retention_floor(),
        read_at(&repaired.tree, MAX_SEQNO),
        repaired.tree.table_count(),
    );
    repaired.report.id = id;
    print
}

/// Replays the log as `docs/external-wal.md` § 4 has it.
fn replay(repaired: &Repaired, caller: &Caller, floor: Option<u64>) -> lsm_tree::Result<()> {
    if caller.starts_over(floor) {
        redo(&repaired.tree, caller)?;
    } else {
        replay_lost(
            &CounterMerge,
            &repaired.tree,
            &caller.log,
            false,
            &repaired.report,
            repaired.w,
            floor,
        )?;
        repaired.tree.flush_active_memtable(0)?;
    }
    repaired.tree.major_compact(u64::MAX, 0)?;
    Ok(())
}

/// The floor the documentation has the caller take as known.
fn known_floor(repaired: &Repaired) -> Option<u64> {
    repaired
        .report
        .unknowable_losses
        .is_empty()
        .then(|| repaired.tree.retention_floor())
}

/// Checks what a repair rebuilt, replays the log and checks the outcome, then
/// that it is still there after a reopen.
fn check_repaired(
    repaired: Repaired,
    caller: &Caller,
    Harm { log, .. }: Harm,
    coverage: &Coverage,
    what: &str,
) -> Result<(), String> {
    let floor = known_floor(&repaired);
    let report = &repaired.report;
    let fail = |e: String| Err(format!("{e}\n  {what}: {report:?}\n  w {}", repaired.w));
    if !caller.redo {
        let found = repaired.tree.retention_floor();
        if found >= caller.next_seqno {
            return fail(format!("floor {found} was never reached"));
        }
        // With the last flush gone without a trace, so is the floor it set.
        if floor.is_some() && repaired.w >= caller.w {
            // A manifest log cut short may have named the floor of a step that
            // left no table behind, as may one gone from a store that holds
            // none: with nothing folded, the reads below are right by the
            // lower one too.
            let log_cut = log == LogHarm::Cut;
            let fits = match found.cmp(&caller.floor) {
                std::cmp::Ordering::Less => {
                    log_cut || log == LogHarm::Gone && report.recovered == 0
                }
                std::cmp::Ordering::Equal => true,
                std::cmp::Ordering::Greater => !caller.floor_exact || log_cut,
            };
            if !fits {
                return fail(format!(
                    "known floor {found}, the store had {}",
                    caller.floor
                ));
            }
            coverage.hit(if found > 0 {
                "floor known"
            } else {
                "floor known to be 0"
            });
        }
        if floor.is_none() {
            coverage.hit("floor unknown");
            coverage.hit(if caller.starts_over(floor) {
                "manifest lost, begun with a clear"
            } else {
                "manifest lost, replayed over the tables"
            });
            if found > 0 {
                coverage.hit("floor kept without a whole manifest");
            }
        }
        if repaired.w < caller.w {
            coverage.hit("last flush gone without a trace");
        }
        if report.unknowable_losses.is_empty() && repaired.w >= caller.w {
            check_outside_losses(&repaired, caller).or_else(fail)?;
        }
    }
    if report.salvaged > 0 {
        coverage.hit("table salvaged");
    }
    if !report.blob_files_salvaged.is_empty() {
        coverage.hit("blob file salvaged");
    }
    if !report.lost_coverage.is_empty() {
        coverage.hit("loss scoped");
    }

    if let Err(e) = replay(&repaired, caller, floor) {
        return fail(format!("the replay: {e:?}"));
    }
    // A step done again, or a floor not known, promises the latest state only.
    let served_above = match floor {
        Some(floor) if !caller.redo => floor,
        _ => MAX_SEQNO - 1,
    };
    check_reads(
        &repaired.tree,
        &caller.log,
        served_above,
        "after the replay",
    )
    .or_else(fail)?;

    match repaired.tree.acknowledge_repair_report(report.id) {
        Ok(true) => {}
        other => return fail(format!("acknowledging the report: {other:?}")),
    }
    let Repaired {
        tree, config, w, ..
    } = repaired;
    drop(tree);
    let tree = config
        .open()
        .map_err(|e| format!("the open after the replay ({what}, w {w}): {e:?}"))?;
    check_reads(
        &tree,
        &caller.log,
        served_above,
        "reopened after the replay",
    )
}

/// Before the replay, a key no loss covers reads as some state between the
/// watermark and the end of the log.
fn check_outside_losses(repaired: &Repaired, caller: &Caller) -> Result<(), String> {
    let states: Vec<State> = [caller.w + 1]
        .into_iter()
        .chain(caller.log.iter().map(|record| record.seqno + 1))
        .filter(|at| *at > caller.w)
        .map(|at| state_at(&caller.log, at))
        .collect();
    for (key, value) in read_at(&repaired.tree, MAX_SEQNO).1 {
        let lost = repaired
            .report
            .lost_coverage
            .iter()
            .any(|(_, lo, hi, _)| super::key_in_coverage(key.as_bytes(), lo, hi));
        if lost {
            continue;
        }
        let Some(value) = value else {
            return Err(format!("{key}, outside every loss, is refused"));
        };
        if !states
            .iter()
            .any(|state| state.get(key.as_bytes()) == value.as_ref())
        {
            return Err(format!(
                "{key}, outside every loss, reads {:?} before the replay",
                value.as_deref().map(short)
            ));
        }
    }
    Ok(())
}

/// How a case ends its process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// Killed inside the change after the first `after` ones, the first
    /// `torn` bytes of a write done.
    InChange { after: usize, torn: usize },
    /// Killed so many microseconds after it began, whatever it is at.
    AtAnyMoment { micros: usize },
    /// Its disk loses its power inside that change. `left` draws what of the
    /// writes no sync covered is there.
    WithoutPower {
        after: usize,
        torn: usize,
        left: u64,
    },
}

impl End {
    /// One for a process that makes `changes` changes of its disk.
    fn new(rng: &mut Rng, changes: usize) -> Self {
        let after = rng.below(changes + 1);
        let torn = *rng.pick(&[1, 16, 256, 8_192]);
        let torn = rng.below(torn);
        match rng.below(5) {
            0 | 1 => Self::InChange { after, torn },
            2 => Self::AtAnyMoment {
                micros: rng.below(60_000),
            },
            _ => Self::WithoutPower {
                after,
                torn,
                left: rng.next(),
            },
        }
    }

    /// The end the words of a task name.
    fn parse(words: &[&str]) -> Self {
        let number = |at: usize| words[at].parse::<u64>().expect("a number");
        let count = |at: usize| usize::try_from(number(at)).expect("a small number");
        match words[0] {
            "in-change" => Self::InChange {
                after: count(1),
                torn: count(2),
            },
            "at-any-moment" => Self::AtAnyMoment { micros: count(1) },
            "without-power" => Self::WithoutPower {
                after: count(1),
                torn: count(2),
                left: number(3),
            },
            other => panic!("no such end: {other}"),
        }
    }

    fn words(self) -> String {
        match self {
            Self::InChange { after, torn } => format!("in-change {after} {torn}"),
            Self::AtAnyMoment { micros } => format!("at-any-moment {micros}"),
            Self::WithoutPower { after, torn, left } => {
                format!("without-power {after} {torn} {left}")
            }
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::InChange { .. } => "killed in a change",
            Self::AtAnyMoment { .. } => "killed at any moment",
            Self::WithoutPower { .. } => "power lost",
        }
    }
}

/// What the process of a case is to do, and in which folder.
const TASK: &str = "FUZZ_RECOVERY_TASK";
const FOLDER: &str = "FUZZ_RECOVERY_FOLDER";
/// What it says once it is at it, and once it stands where it ends.
const BEGUN: &str = "fuzz_recovery: begun";
const STOPPED: &str = "fuzz_recovery: stopped";

/// The process a case kills: a history, or a repair with its replay. It never
/// returns. Does nothing in a run of the suite, which gives it no task.
#[test]
fn fuzz_recovery_child_process() {
    let Ok(task) = std::env::var(TASK) else {
        return;
    };
    let folder = PathBuf::from(std::env::var_os(FOLDER).expect("the task's folder"));
    let words: Vec<&str> = task.split(' ').collect();
    let seed = words[1].parse().expect("a case number");
    let end = End::parse(&words[2..]);
    let (_, shape, policy) = plan(seed);
    let store = folder.join("store");
    let disk = match end {
        End::WithoutPower { .. } => Disk::simulated(&Image::of(&StdFs, &store)),
        _ => Disk::real(store),
    };
    match words[0] {
        "history" => {
            let mut run = Run::new(&shape, disk.clone(), Some(&folder)).expect("the first open");
            end_in(end, &disk, &folder);
            history(seed, &mut run).expect("a history no failure cuts");
            stand_still(end, &disk, &folder)
        }
        "recovery" => {
            let (caller, _) = Caller::load(&folder).expect("the caller's journal");
            end_in(end, &disk, &folder);
            let seqno = SequenceNumberCounter::new(caller.next_seqno);
            let config = shape.config_at(&disk.root, disk.fs.clone(), seqno);
            let repaired = repair(config, &caller, policy).expect("the repair");
            let floor = known_floor(&repaired);
            // The caller notes what it goes by before it replays.
            let next = folder.join("repaired.next");
            let floor_note = floor.map_or("unknown".into(), |floor| floor.to_string());
            let note = format!("{} {} {floor_note}", repaired.report.id, repaired.w);
            std::fs::write(&next, note).expect("a note");
            std::fs::rename(next, folder.join("repaired")).expect("a note in its place");
            replay(&repaired, &caller, floor).expect("the replay");
            stand_still(end, &disk, &folder)
        }
        other => panic!("no such task: {other}"),
    }
}

/// Has this process end as `end` says from here on.
fn end_in(end: End, disk: &Disk, folder: &Path) {
    match end {
        End::InChange { after, torn } | End::WithoutPower { after, torn, .. } => {
            disk.injector.hold_removals_of_other_threads();
            let (at, folder) = (disk.clone(), folder.to_path_buf());
            disk.injector
                .stop_in_change(after, torn, move || stand_still(end, &at, &folder));
        }
        End::AtAnyMoment { .. } => {}
    }
    say(BEGUN);
}

/// Stands where the process is until it is killed. Without power, what is
/// left of the disk is written out first.
fn stand_still(end: End, disk: &Disk, folder: &Path) -> ! {
    if let (End::WithoutPower { left, .. }, Some(simulated)) = (end, &disk.simulated) {
        let (image, lost) = Image::without_power(simulated, &mut Rng(left));
        image.write_to(&StdFs, &folder.join("left"));
        if lost {
            std::fs::write(folder.join("lost"), "").expect("a note");
        }
    }
    say(STOPPED);
    loop {
        std::thread::park();
    }
}

fn say(what: &str) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{what}").expect("the parent listens");
    out.flush().expect("the parent listens");
}

/// Runs `task` of case `seed` in a process of its own over `folder`, ends it
/// as `end` says, and returns the disk it leaves and whether steps that
/// returned are lost with it.
fn end_process(task: &str, seed: u64, end: End, folder: &Path) -> Result<(Image, bool), String> {
    // Run the way cargo ran this test: through the runner of the triple it was
    // built for, if one is set.
    let triple = env!("LSM_TREE_TARGET")
        .to_ascii_uppercase()
        .replace(['-', '.'], "_");
    let runner = std::env::var(format!("CARGO_TARGET_{triple}_RUNNER")).unwrap_or_default();
    let this = std::env::current_exe().expect("the path of this binary");
    let mut runner = runner.split_whitespace();
    let mut command = match runner.next() {
        Some(program) => {
            let mut command = Command::new(program);
            command.args(runner).arg(this);
            command
        }
        None => Command::new(this),
    };
    let errors = folder.join("stderr");
    let mut process = command
        .args([
            "--exact",
            "fuzz_recovery::fuzz_recovery_child_process",
            "--nocapture",
        ])
        .env(TASK, format!("{task} {seed} {}", end.words()))
        .env(FOLDER, folder)
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(&errors).expect("a file for errors"))
        .spawn()
        .expect("the process of the case");
    let until = match end {
        End::AtAnyMoment { .. } => BEGUN,
        _ => STOPPED,
    };
    // Open until the kill: a process that finds nobody listening fails.
    let mut lines = BufReader::new(process.stdout.take().expect("a pipe")).lines();
    let said = lines.any(|line| line.is_ok_and(|line| line.contains(until)));
    if let End::AtAnyMoment { micros } = end {
        std::thread::sleep(Duration::from_micros(micros as u64));
    }
    // SIGKILL, or TerminateProcess: nothing in the process runs after it.
    process.kill().expect("the process is there to kill");
    let status = process.wait().expect("the killed process");
    drop(lines);
    let errors = std::fs::read_to_string(errors).expect("the file for errors");
    if !said || errors.contains("panicked") {
        return Err(format!("the {task} ended by itself, {status}: {errors}"));
    }
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(9),
        "the kill ended it: {status}"
    );
    let left = match end {
        End::WithoutPower { .. } => folder.join("left"),
        _ => folder.join("store"),
    };
    Ok((Image::of(&StdFs, &left), folder.join("lost").exists()))
}

/// The store and the repair of case `seed`, and the draws after them.
fn plan(seed: u64) -> (Rng, Shape, Policy) {
    let mut rng = Rng(seed ^ 0x5DEE_CE66_D1CE_4E5B);
    let shape = Shape::new(&mut rng);
    let policy = Policy {
        salvage: rng.one_in(2),
        allow_resurrection: rng.one_in(4),
    };
    (rng, shape, policy)
}

/// Runs the history of case `seed` whole, checks what the live tree reads and
/// returns how many changes of the disk there are to stop in, and the steps.
fn whole_history(seed: u64, shape: &Shape) -> Result<(usize, String), String> {
    let disk = Disk::simulated(&Image::default());
    let mut run = Run::new(shape, disk.clone(), None).map_err(|e| format!("{e:?}"))?;
    disk.injector.hold_removals_of_other_threads();
    let outcome = history(seed, &mut run).and_then(|()| {
        let tree = run.tree();
        check_reads(tree, &run.caller.log, tree.retention_floor(), "live tree")
    });
    match outcome {
        Ok(()) => Ok((disk.injector.change_count(), run.trace)),
        Err(e) => Err(format!(
            "{e}\n  {shape:?}\n  steps:\n{}  log:\n{}",
            run.trace,
            describe(&run.caller.log)
        )),
    }
}

/// The tables the store is made of, by their paths in `image`; none where it
/// does not open.
fn live_tables(image: &Image, shape: &Shape, caller: &Caller) -> Vec<PathBuf> {
    let config = shape.config(Arc::new(image.disk()), caller.next_seqno);
    config.open().map_or_else(
        |_| Vec::new(),
        |tree| {
            tree.current_version()
                .iter_tables()
                .map(|table| Path::new("tables").join(table.id().to_string()))
                .collect()
        },
    )
}

/// Leaves the store in `image` as a compaction of all its tables does that is
/// cut short after some of its outputs, with its manifest lost since and one of
/// its inputs damaged. Returns that input, or `None`, and the image as it was,
/// where the store does not open or has nothing to merge into several outputs.
fn strand_outputs(
    image: &mut Image,
    shape: &Shape,
    caller: &Caller,
    policy: Policy,
    rng: &mut Rng,
    coverage: &Coverage,
) -> Option<(String, PathBuf)> {
    let is_table = |path: &Path| path.starts_with("tables");
    let disk = Disk::simulated(image);
    disk.injector.hold_removals_of_other_threads();
    let tree = shape
        .config(disk.fs.clone(), caller.next_seqno)
        .open()
        .ok()?;
    let inputs: Vec<PathBuf> = tree
        .current_version()
        .iter_tables()
        .map(|table| Path::new("tables").join(table.id().to_string()))
        .collect();
    if inputs.len() < 2 {
        return None;
    }
    let mut before = Image::of(&*disk.fs, &disk.root);
    let watermark = Run::watermark(caller.w + 1, rng);
    let target = *rng.pick(&[1, 4_000, 12_000]);
    tree.major_compact(target, watermark).ok()?;
    let after = Image::of(&*disk.fs, &disk.root);
    let mut outputs: Vec<PathBuf> = tree
        .current_version()
        .iter_tables()
        .map(|table| Path::new("tables").join(table.id().to_string()))
        .filter(|path| !inputs.contains(path))
        .collect();
    drop(tree);
    // A run writes its outputs in key order, and so by rising ids.
    outputs.sort_by_key(|path| {
        let name = path.file_name().and_then(|name| name.to_str());
        name.and_then(|name| name.parse::<u64>().ok())
    });
    if outputs.len() < 2 {
        return None;
    }
    outputs.truncate(1 + rng.below(outputs.len() - 1));
    for (path, bytes) in after.files {
        let is_new_blob =
            !is_table(&path) && path.starts_with("blobs") && !before.files.contains_key(&path);
        if outputs.contains(&path) || is_new_blob {
            before.files.insert(path, bytes);
        }
    }
    before
        .files
        .retain(|path, _| !["v#", "edits-#"].contains(&kind_of(path).as_str()));

    // The oldest input as often as any other: with a newer one unread, the
    // caller begins with a clear, and what the repair kept is not read.
    let oldest = inputs.iter().min_by_key(|path| {
        let name = path.file_name().and_then(|name| name.to_str());
        name.and_then(|name| name.parse::<u64>().ok())
    });
    let input = if rng.one_in(2) {
        oldest?.clone()
    } else {
        rng.pick(&inputs).clone()
    };
    let bytes = before.files.get_mut(&input).filter(|b| !b.is_empty())?;
    let from = rng.below(bytes.len());
    let len = (1 + rng.below(64)).min(bytes.len() - from);
    for byte in &mut bytes[from..from + len] {
        *byte = !*byte;
    }

    let report = shape
        .config(Arc::new(before.disk()), caller.next_seqno)
        .repair_with_resurrection(policy.salvage, policy.allow_resurrection);
    if let Ok(report) = report {
        let left_out = report
            .excluded_files
            .iter()
            .any(|(path, _)| outputs.iter().any(|output| path.ends_with(output)));
        coverage.hit(if left_out {
            "run cut short left out"
        } else {
            "run cut short kept beside a damaged input"
        });
    }
    *image = before;
    Some(("input of a run cut short".into(), input))
}

/// Runs case `seed`. `scene` is left holding what the recovery last began
/// from.
fn run_case(seed: u64, scene: &mut Scene, coverage: &Coverage) -> Result<(), String> {
    let (mut rng, shape, policy) = plan(seed);
    let (changes, steps) = whole_history(seed, &shape)?;
    let end = End::new(&mut rng, changes);
    coverage.hit(end.name());
    let folder = tempfile::tempdir().expect("a folder");
    let (mut image, lost) = end_process("history", seed, end, folder.path())?;
    let (mut caller, cut) = Caller::load(folder.path()).expect("the caller's journal");
    if cut != "nothing" {
        coverage.hit(format!("{cut} cut short"));
    }
    if lost {
        // What the caller read off the tree no longer holds: it has to go by
        // its log alone.
        coverage.hit("steps lost behind a barrier");
        caller.redo = true;
    }

    let live = live_tables(&image, &shape, &caller);
    let undamaged = image.clone();
    let mut damage = Vec::new();
    if rng.one_in(4) {
        damage.extend(strand_outputs(
            &mut image, &shape, &caller, policy, &mut rng, coverage,
        ));
    }
    if damage.is_empty() {
        for _ in 0..*rng.pick(&[0, 1, 1, 2]) {
            if let Some((what, path)) = image.damage(&mut rng) {
                coverage.hit(&what);
                damage.push((what, path));
            }
        }
    }
    let harm = Harm {
        damaged: !damage.is_empty(),
        power_lost: matches!(end, End::WithoutPower { .. }),
        log: if damage.iter().any(|(what, _)| what == "truncated edits-#") {
            LogHarm::Cut
        } else if damage.iter().any(|(what, _)| what == "deleted edits-#") {
            LogHarm::Gone
        } else {
            LogHarm::None
        },
    };
    caller.compaction_hidden = image.hides_a_compaction(&damage);
    // A table goes with the blob files it refers to.
    let blobs_whole = !damage.iter().any(|(what, _)| what.contains("blobs/"));
    let unharmed = live
        .into_iter()
        .filter(|path| blobs_whole && image.files.get(path) == undamaged.files.get(path))
        .collect();
    *scene = Scene {
        image,
        caller: caller.clone(),
        harm,
        unharmed,
        next: NextStep::Recovery,
    };
    recover(seed, scene, &mut rng, coverage).map_err(|e| {
        format!(
            "{e}\n  {shape:?}\n  {end:?} of {changes} changes, in {cut}\n  damage {damage:?}\n  \
             {policy:?}\n  w {}, floor {} (exact: {}), next {}, redo {}, cleared {}\n  the steps of the whole \
             history:\n{steps}  log:\n{}",
            caller.w,
            caller.floor,
            caller.floor_exact,
            caller.next_seqno,
            caller.redo,
            caller.cleared,
            describe(&caller.log),
        )
    })
}

/// Recovers the store of `scene` in every way there is and checks each. Begins
/// at the step the scene was left at.
fn recover(
    seed: u64,
    Scene {
        image,
        caller,
        harm,
        unharmed,
        next,
    }: &mut Scene,
    rng: &mut Rng,
    coverage: &Coverage,
) -> Result<(), String> {
    let (_, shape, policy) = plan(seed);
    match *next {
        NextStep::Recovery => {}
        NextStep::RepairAgain => {
            return repair_again(image, &shape, caller, *harm, policy, coverage);
        }
        NextStep::ReplayAgain(noted) => {
            return replay_again(image, &shape, caller, noted, *harm, policy, coverage);
        }
    }
    let config = |fs: Arc<dyn Fs>| shape.config(fs, caller.next_seqno);
    check_open(image, &shape, caller, *harm, coverage)?;

    // The same bytes, repaired twice: the same outcome. Counts the changes
    // the repair and the replay make, to stop them below.
    let counted = Disk::simulated(image);
    counted.injector.hold_removals_of_other_threads();
    let mut first = repair(config(counted.fs.clone()), caller, policy)?;
    let mut second = repair(config(Arc::new(image.disk())), caller, policy)?;
    let (one, other) = (fingerprint(&mut first), fingerprint(&mut second));
    if one != other {
        return Err(format!(
            "two repairs of one disk differ:\n  {one}\n  {other}"
        ));
    }
    drop(second);
    // The replay would make up for a whole table thrown away: no read tells.
    // Where an ingestion's seqnos begin is in the manifest alone, so without
    // one its tables do go.
    let floor = known_floor(&first);
    if let Some((path, why)) = first.report.unreadable_files.iter().find(|(path, why)| {
        path.strip_prefix(db())
            .is_ok_and(|at| unharmed.iter().any(|path| path == at))
            && !(floor.is_none() && why.starts_with("bulk-ingest sequence offset"))
    }) {
        return Err(format!(
            "the repair gave up {}, a live table nothing happened to: {why}",
            path.display()
        ));
    }
    check_repaired(first, caller, *harm, coverage, "repaired")?;

    // Ended anywhere from the start of the repair to the end of the replay,
    // and begun again.
    let end = End::new(rng, counted.injector.change_count());
    let folder = tempfile::tempdir().expect("a folder");
    image.write_to(&StdFs, &folder.path().join("store"));
    Journal::new(folder.path(), caller).expect("the caller's journal");
    let lost;
    (*image, lost) = end_process("recovery", seed, end, folder.path())?;
    // The process drew seqnos of its own.
    caller.next_seqno += 64;
    let note = std::fs::read_to_string(folder.path().join("repaired")).ok();
    let Some(note) = note.filter(|_| !lost) else {
        // The repair was cut, or is gone behind a barrier: the caller begins
        // with another.
        coverage.hit("repair cut short");
        if rng.one_in(4) {
            // The manifest it may have written goes as well: only the tables
            // tell the next one what this one decided.
            coverage.hit("repair cut short, its manifest lost");
            image
                .files
                .retain(|path, _| !["v#", "edits-#"].contains(&kind_of(path).as_str()));
            harm.damaged = true;
        }
        *next = NextStep::RepairAgain;
        return repair_again(image, &shape, caller, *harm, policy, coverage)
            .map_err(|e| format!("{e}\n  the recovery {end:?}"));
    };
    coverage.hit("replay cut short");
    let note: Vec<&str> = note.split(' ').collect();
    let id: u128 = note[0].parse().expect("an id");
    let w: u64 = note[1].parse().expect("a watermark");
    let floor: Option<u64> = note[2].parse().ok();
    let noted = (id, w, floor);
    *next = NextStep::ReplayAgain(noted);
    replay_again(image, &shape, caller, noted, *harm, policy, coverage)
        .map_err(|e| format!("{e}\n  the recovery {end:?}"))
}

/// Repairs the store a repair was cut short over.
fn repair_again(
    image: &Image,
    shape: &Shape,
    caller: &Caller,
    harm: Harm,
    policy: Policy,
    coverage: &Coverage,
) -> Result<(), String> {
    let config = shape.config(Arc::new(image.disk()), caller.next_seqno);
    let again =
        repair(config, caller, policy).map_err(|e| format!("after a repair cut short: {e}"))?;
    check_repaired(again, caller, harm, coverage, "repaired again")
}

/// What the caller noted after a repair: its report's id, `W` and the floor.
type Noted = (u128, u64, Option<u64>);

/// Opens the store a replay was cut short over and replays again, by what the
/// caller noted after the repair.
fn replay_again(
    image: &Image,
    shape: &Shape,
    caller: &Caller,
    (id, w, floor): Noted,
    harm: Harm,
    policy: Policy,
    coverage: &Coverage,
) -> Result<(), String> {
    let config = shape.config(Arc::new(image.disk()), caller.next_seqno);
    let (tree, report) = config
        .clone()
        .open_or_repair(
            RepairPolicy::default()
                .salvage(policy.salvage)
                .allow_resurrection(policy.allow_resurrection),
        )
        .map_err(|e| format!("the open after a replay cut short: {e:?}"))?;
    let report = report.ok_or("the report was not handed out again")?;
    if report.id != id && !report.includes.contains(&id) {
        return Err(format!("another report was handed out: {report:?}"));
    }
    let mut again = Repaired {
        tree,
        config,
        report,
        w,
    };
    if again.report.id != id {
        // The replay was cut inside an edit of the manifest, and the open
        // repaired once more: a new repair, whose losses include the first's.
        coverage.hit("replay cut short, repaired once more");
        // From the same `W`, not above what the first replay persisted; from
        // below it if that repair lost more.
        let persisted = again.tree.get_highest_persisted_seqno().unwrap_or(0);
        again.w = w.min(replay_above(w, persisted, known_floor(&again)));
        return check_repaired(again, caller, harm, coverage, "repaired once more");
    }
    // Starting over clears the tree, which raises the floor.
    if !caller.starts_over(floor) && known_floor(&again) != floor {
        return Err(format!(
            "the floor {floor:?} became {:?}",
            known_floor(&again)
        ));
    }
    replay(&again, caller, floor).map_err(|e| format!("the replay again: {e:?}"))?;
    let served_above = floor.filter(|_| !caller.redo).unwrap_or(MAX_SEQNO - 1);
    check_reads(
        &again.tree,
        &caller.log,
        served_above,
        "after the replay again",
    )
    .map_err(|e| format!("{e}\n  {:?}\n  w {w}", again.report))
}

fn describe(log: &[WalRecord]) -> String {
    fn write(what: &str, key: &[u8], value: &[u8]) -> String {
        format!("{what} {} {}", String::from_utf8_lossy(key), short(value))
    }
    log.iter()
        .map(|record| {
            let op = match &record.op {
                WalOp::Insert { key, value } => write("put", key, value),
                WalOp::Merge { key, value } => write("merge", key, value),
                WalOp::Remove { key } => format!("remove {}", String::from_utf8_lossy(key)),
                WalOp::RemoveWeak { key } => {
                    format!("remove weakly {}", String::from_utf8_lossy(key))
                }
                WalOp::RemoveRange { start, end } => format!(
                    "remove {:?}..{:?}",
                    String::from_utf8_lossy(start),
                    String::from_utf8_lossy(end)
                ),
                WalOp::Batch { entries } => entries
                    .iter()
                    .map(|entry| match entry {
                        BatchEntry::Insert { key, value } => write("put", key, value),
                        BatchEntry::Merge { key, value } => write("merge", key, value),
                        BatchEntry::Remove { key } => {
                            format!("remove {}", String::from_utf8_lossy(key))
                        }
                        BatchEntry::RemoveWeak { key } => {
                            format!("remove weakly {}", String::from_utf8_lossy(key))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            };
            format!("    {} {op}\n", record.seqno)
        })
        .collect()
}

/// What is to be done with the store of a [`Scene`].
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum NextStep {
    /// The whole recovery.
    #[default]
    Recovery,
    /// The repair after one that was cut short.
    RepairAgain,
    /// The replay after one that was cut short.
    ReplayAgain(Noted),
}

/// What a recovery begins from, or goes on from.
#[derive(Default)]
struct Scene {
    image: Image,
    caller: Caller,
    harm: Harm,
    /// The live tables nothing happened to.
    unharmed: Vec<PathBuf>,
    next: NextStep,
}

impl Scene {
    /// Writes the scene of a failed case out and returns where.
    fn dump(&self, seed: u64) -> PathBuf {
        let folder = std::env::var_os("FUZZ_RECOVERY_DUMP_DIR")
            .map_or_else(std::env::temp_dir, PathBuf::from)
            .join(format!("fuzz_recovery_{seed}"));
        // One of an earlier run of the case.
        if folder.exists() {
            std::fs::remove_dir_all(&folder).expect("the dump before");
        }
        // A case may fail before it leaves a disk.
        std::fs::create_dir_all(&folder).expect("a folder for the dump");
        self.dump_to(&folder);
        folder
    }

    fn dump_to(&self, folder: &Path) {
        self.image.write_to(&StdFs, &folder.join("store"));
        Journal::new(folder, &self.caller).expect("the caller's journal");
        let Harm {
            damaged,
            power_lost,
            log,
        } = self.harm;
        std::fs::write(
            folder.join("harm"),
            format!("{damaged} {power_lost} {}", log.name()),
        )
        .expect("a dumped file");
        let unharmed: Vec<_> = self.unharmed.iter().map(|path| path.display()).collect();
        let unharmed = unharmed.iter().map(ToString::to_string).collect::<Vec<_>>();
        std::fs::write(folder.join("unharmed"), unharmed.join("\n")).expect("a dumped file");
        let next = match self.next {
            NextStep::Recovery => "recovery".into(),
            NextStep::RepairAgain => "repair".into(),
            NextStep::ReplayAgain((id, w, floor)) => {
                let floor = floor.map_or_else(|| "unknown".into(), |floor| floor.to_string());
                format!("replay {id} {w} {floor}")
            }
        };
        std::fs::write(folder.join("next"), next).expect("a dumped file");
    }

    /// Reads back what [`Self::dump`] wrote to `folder`.
    fn load(folder: &Path) -> Self {
        let harm = std::fs::read_to_string(folder.join("harm")).expect("a dump");
        let mut harm = harm.split(' ');
        let mut word = || harm.next().expect("three words");
        let next = std::fs::read_to_string(folder.join("next")).expect("a dump");
        let next = match *next.split(' ').collect::<Vec<_>>() {
            ["recovery"] => NextStep::Recovery,
            ["repair"] => NextStep::RepairAgain,
            ["replay", id, w, floor] => NextStep::ReplayAgain((
                id.parse().expect("an id"),
                w.parse().expect("a watermark"),
                floor.parse().ok(),
            )),
            _ => panic!("not a step: {next}"),
        };
        Self {
            next,
            image: Image::of(&StdFs, &folder.join("store")),
            caller: Caller::load(folder).expect("the caller's journal").0,
            harm: Harm {
                damaged: word() == "true",
                power_lost: word() == "true",
                log: LogHarm::named(word()),
            },
            unharmed: std::fs::read_to_string(folder.join("unharmed"))
                .expect("a dump")
                .lines()
                .map(PathBuf::from)
                .collect(),
        }
    }
}

/// Runs cases from `first` up on every core until `done`, and returns how many
/// and what they covered. Panics with every failure found.
fn run_cases(
    first: u64,
    done: impl Fn(u64, &Coverage) -> bool + Sync,
) -> (u64, BTreeMap<String, u64>) {
    let coverage = Coverage::default();
    let next = AtomicU64::new(0);
    let failures = Mutex::new(Vec::new());
    let run = |seed: u64| {
        let mut scene = Scene::default();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            match std::env::var_os("FUZZ_RECOVERY_DISK") {
                Some(folder) => {
                    scene = Scene::load(Path::new(&folder));
                    recover(seed, &mut scene, &mut Rng(seed), &coverage)
                }
                None => run_case(seed, &mut scene, &coverage),
            }
        }));
        let failure = match outcome {
            Ok(Ok(())) => return true,
            Ok(Err(e)) => e,
            Err(panic) => panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string))
                .unwrap_or_else(|| "a panic".into()),
        };
        // A dump that fails again is left as it is.
        let at =
            std::env::var_os("FUZZ_RECOVERY_DISK").map_or_else(|| scene.dump(seed), PathBuf::from);
        failures.lock().expect("not poisoned").push(format!(
            "FUZZ_RECOVERY_CASE={seed}: {failure}\n  disk: {}",
            at.display()
        ));
        false
    };

    if let Ok(seed) = std::env::var("FUZZ_RECOVERY_CASE") {
        run(seed.parse().expect("a case number"));
        next.store(1, Ordering::Relaxed);
    } else {
        let threads = std::thread::available_parallelism().map_or(1, usize::from);
        std::thread::scope(|scope| {
            for _ in 0..threads.min(8) {
                scope.spawn(|| {
                    loop {
                        let case = next.fetch_add(1, Ordering::Relaxed);
                        if done(case, &coverage) || !run(first + case) {
                            break;
                        }
                    }
                });
            }
        });
    }
    let failures = failures.into_inner().expect("not poisoned");
    assert!(
        failures.is_empty(),
        "{} cases failed\n{}",
        failures.len(),
        failures.join("\n\n")
    );
    (
        next.into_inner(),
        coverage.0.into_inner().expect("not poisoned"),
    )
}

/// One number gives one disk: the same history, stopped at the same change,
/// leaves the same bytes. Guards against a failure that cannot be run again.
#[test]
fn fuzz_recovery_a_case_leaves_the_same_disk_each_time() -> Result<(), String> {
    for seed in FIRST_CASE..FIRST_CASE + 12 {
        let (mut rng, shape, _) = plan(seed);
        let (changes, _) = whole_history(seed, &shape)?;
        let mut end = End::new(&mut rng, changes);
        while matches!(end, End::AtAnyMoment { .. }) {
            end = End::new(&mut rng, changes);
        }
        let killed = || {
            let folder = tempfile::tempdir().expect("a folder");
            let (image, lost) = end_process("history", seed, end, folder.path())?;
            let left = Caller::load(folder.path()).expect("the caller's journal");
            Ok::<_, String>((image, lost, left))
        };
        let ((one, lost, left), (other, lost_again, left_again)) = (killed()?, killed()?);
        assert_eq!(lost, lost_again, "case {seed}, {end:?}");
        assert_eq!(left, left_again, "case {seed}, {end:?}");
        assert!(
            one.files.keys().eq(other.files.keys()),
            "case {seed}, {end:?}: {:?} and {:?}",
            one.files.keys(),
            other.files.keys()
        );
        for (path, bytes) in &one.files {
            assert!(
                other.files.get(path) == Some(bytes),
                "case {seed}, {end:?}: {} differs",
                path.display()
            );
        }
    }
    Ok(())
}

/// A case that failed after its recovery was cut goes on from there when it is
/// run over its dump: with the same disk, harm, caller and step to take.
#[test]
fn fuzz_recovery_a_dump_goes_on_from_the_step_that_failed() -> Result<(), String> {
    let (mut repairs, mut replays) = (0, 0);
    for seed in FIRST_CASE.. {
        if repairs > 0 && replays > 0 {
            break;
        }
        let mut scene = Scene::default();
        run_case(seed, &mut scene, &Coverage::default())?;
        match scene.next {
            NextStep::Recovery => continue,
            NextStep::RepairAgain => repairs += 1,
            NextStep::ReplayAgain(_) => replays += 1,
        }
        let folder = tempfile::tempdir().expect("a folder");
        scene.dump_to(folder.path());
        let mut loaded = Scene::load(folder.path());
        assert_eq!(loaded.next, scene.next, "case {seed}");
        assert_eq!(loaded.harm, scene.harm, "case {seed}");
        assert_eq!(loaded.caller, scene.caller, "case {seed}");
        assert!(loaded.image.files == scene.image.files, "case {seed}");
        recover(seed, &mut loaded, &mut Rng(seed), &Coverage::default())?;
        assert_eq!(loaded.next, scene.next, "case {seed}: another step taken");
    }
    Ok(())
}

/// A fixed set of cases in every run of the suite.
#[test]
fn fuzz_recovery_fixed_cases_recover_what_the_log_says() {
    run_cases(FIRST_CASE, |case, _| case >= SMOKE_CASES);
}

/// The long run, which has to reach every kind of case it is for.
/// `FUZZ_RECOVERY_FROM=<number>` has it begin at another case.
#[test]
#[ignore = "long-running recovery fuzzer; run explicitly in CI via --run-ignored"]
fn fuzz_recovery_crash_and_bitrot() {
    let mut required: Vec<String> = [
        "killed in a change",
        "killed at any moment",
        "power lost",
        "steps lost behind a barrier",
        "torn edit refused",
        "repair cut short",
        "repair cut short, its manifest lost",
        "replay cut short",
        "open refused",
        "open served an undamaged store",
        "floor known",
        "floor known to be 0",
        "floor unknown",
        "floor kept without a whole manifest",
        "manifest lost, begun with a clear",
        "manifest lost, replayed over the tables",
        "last flush gone without a trace",
        "loss scoped",
        "table salvaged",
        "blob file salvaged",
        "run cut short left out",
        "run cut short kept beside a damaged input",
    ]
    .map(String::from)
    .to_vec();
    for step in [
        Step::Flush,
        Step::Compact,
        Step::Clear,
        Step::Rebuild,
        Step::Ingest,
        Step::Reopen,
    ] {
        required.push(format!("{step:?} cut short"));
    }
    for kind in ["v#", "edits-#", "tables/#", "blobs/#"] {
        for how in ["flipped", "zeroed", "truncated", "deleted"] {
            required.push(format!("{how} {kind}"));
        }
    }

    let start = Instant::now();
    let first = std::env::var("FUZZ_RECOVERY_FROM")
        .map_or(FIRST_CASE, |from| from.parse().expect("a case number"));
    let (cases, coverage) = run_cases(first, |_, coverage| {
        let taken = start.elapsed();
        // A slow machine goes on until every kind came up.
        taken >= MOST || taken >= BUDGET && coverage.holds(&required)
    });
    eprintln!("fuzz_recovery: {cases} cases from {first}");
    for (what, times) in &coverage {
        eprintln!("  {times:>7} {what}");
    }
    if std::env::var_os("FUZZ_RECOVERY_CASE").is_some() {
        return;
    }
    required.retain(|what| !coverage.contains_key(what));
    assert!(required.is_empty(), "never came up: {required:?}");
}
