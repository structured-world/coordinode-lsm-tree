//! Under `SyncMode::Barrier` a flush keeps its writes in order and makes them
//! durable once the devices are flushed: a power loss before that keeps an
//! ordered prefix of the flushes on each device, never a manifest naming a
//! table that did not survive, and loses nothing synced before a device flush.

use lsm_tree::config::LevelRoute;
use lsm_tree::fs::{CrashFs, Fs, MemFs, SyncKind, SyncMode};
use lsm_tree::{AbstractTree, AnyTree, Config, SequenceNumberCounter};
use std::path::PathBuf;
use std::sync::Arc;

const KEYS: usize = 4;

fn key(i: usize) -> String {
    format!("k{i:02}")
}

/// The tree folder, absolute as the engine makes every configured path.
fn base() -> PathBuf {
    std::path::absolute("/db_barrier").expect("absolute base")
}

/// A tree under `SyncMode::Barrier` on `main`, its levels on `hot` when given.
fn open(main: Arc<dyn Fs>, hot: Option<Arc<dyn Fs>>) -> lsm_tree::Result<AnyTree> {
    let base = base();
    let config = Config::new(
        &base,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(main)
    .sync_mode(SyncMode::Barrier);
    match hot {
        Some(fs) => config.level_routes(vec![LevelRoute {
            levels: 0..7,
            path: base.join("hot"),
            fs,
        }]),
        None => config,
    }
    .open()
}

/// Creates the tree and makes it durable, then flushes `KEYS` keys one by
/// one, each flush ordered but not flushed to the devices.
fn flushes(main: &CrashFs, hot: Option<&CrashFs>) -> lsm_tree::Result<AnyTree> {
    let hot = hot.map(|hot| Arc::new(hot.clone()) as Arc<dyn Fs>);
    let tree = open(Arc::new(main.clone()), hot)?;
    tree.sync_devices()?;
    for i in 0..KEYS {
        tree.insert(key(i), "v", i as u64);
        tree.flush_active_memtable(0)?;
    }
    Ok(tree)
}

/// Reopens the tree on what survived and returns how many of the keys, from
/// the first, it holds, asserting it holds no other.
fn surviving_prefix(main: &CrashFs, hot: Option<&CrashFs>, what: &str) -> lsm_tree::Result<usize> {
    let tree = open(main.inner(), hot.map(CrashFs::inner))
        .unwrap_or_else(|e| panic!("{what}: the tree does not reopen: {e}"));
    let mut prefix = 0;
    while prefix < KEYS && tree.contains_key(key(prefix), u64::MAX)? {
        prefix += 1;
    }
    for i in prefix..KEYS {
        assert!(
            !tree.contains_key(key(i), u64::MAX)?,
            "{what}: key {i} survived without key {prefix}"
        );
    }
    Ok(prefix)
}

/// A backend reporting the folder named `nested` as a volume of its own, as a
/// mount nested under the tree folder is, and recording the device flushes
/// asked of it.
struct NestedFs {
    inner: Arc<dyn Fs>,
    nested: &'static str,
    flushed: std::sync::Mutex<Vec<PathBuf>>,
    dir_syncs: std::sync::Mutex<Vec<(PathBuf, SyncMode)>>,
}

impl NestedFs {
    fn new(inner: Arc<dyn Fs>, nested: &'static str) -> Arc<Self> {
        Arc::new(Self {
            inner,
            nested,
            flushed: std::sync::Mutex::default(),
            dir_syncs: std::sync::Mutex::default(),
        })
    }

    fn flushed(&self) -> Vec<PathBuf> {
        self.flushed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The modes the nested folder was synced with.
    fn nested_dir_syncs(&self) -> Vec<SyncMode> {
        self.dir_syncs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(path, _)| path.ends_with(self.nested))
            .map(|&(_, mode)| mode)
            .collect()
    }
}

impl Fs for NestedFs {
    fn open(
        &self,
        path: &std::path::Path,
        opts: &lsm_tree::fs::FsOpenOptions,
    ) -> lsm_tree::io::Result<Box<dyn lsm_tree::fs::FsFile>> {
        self.inner.open(path, opts)
    }
    fn create_dir_all(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.create_dir_all(path)
    }
    fn read_dir(
        &self,
        path: &std::path::Path,
    ) -> lsm_tree::io::Result<Vec<lsm_tree::fs::FsDirEntry>> {
        self.inner.read_dir(path)
    }
    fn remove_file(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.remove_file(path)
    }
    fn remove_dir_all(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.remove_dir_all(path)
    }
    fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.rename(from, to)
    }
    fn metadata(&self, path: &std::path::Path) -> lsm_tree::io::Result<lsm_tree::fs::FsMetadata> {
        self.inner.metadata(path)
    }
    fn sync_directory(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.sync_directory(path)
    }
    fn sync_directory_with(
        &self,
        path: &std::path::Path,
        mode: SyncMode,
    ) -> lsm_tree::io::Result<()> {
        self.dir_syncs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((path.to_path_buf(), mode));
        self.inner.sync_directory_with(path, mode)
    }
    fn exists(&self, path: &std::path::Path) -> lsm_tree::io::Result<bool> {
        self.inner.exists(path)
    }
    // The nested folder and every file in it lie on the volume apart.
    fn volume_id(&self, path: &std::path::Path) -> Option<u64> {
        Some(u64::from(
            path.ancestors().any(|folder| folder.ends_with(self.nested)),
        ))
    }
    fn sync_device(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.flushed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(path.to_path_buf());
        self.inner.sync_device(path)
    }
    // The rest delegates, so a tight-space compaction runs on it as on its inner.
    fn create_dir(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.create_dir(path)
    }
    fn same_file(&self, a: &std::path::Path, b: &std::path::Path) -> lsm_tree::io::Result<bool> {
        self.inner.same_file(a, b)
    }
    fn read_link(&self, path: &std::path::Path) -> lsm_tree::io::Result<Option<PathBuf>> {
        self.inner.read_link(path)
    }
    fn hard_link(&self, src: &std::path::Path, dst: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.hard_link(src, dst)
    }
    fn backend_id(&self) -> Option<u64> {
        self.inner.backend_id()
    }
    fn capabilities(&self, path: &std::path::Path) -> lsm_tree::fs::FsCapabilities {
        self.inner.capabilities(path)
    }
    fn try_disable_cow(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.try_disable_cow(path)
    }
    fn punch_hole(
        &self,
        path: &std::path::Path,
        offset: u64,
        len: u64,
    ) -> lsm_tree::io::Result<()> {
        self.inner.punch_hole(path, offset, len)
    }
    fn reflink_file(
        &self,
        src: &std::path::Path,
        dst: &std::path::Path,
    ) -> lsm_tree::io::Result<()> {
        self.inner.reflink_file(src, dst)
    }
    fn truncate_file(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.truncate_file(path)
    }
    fn hard_link_count(&self, path: &std::path::Path) -> lsm_tree::io::Result<u64> {
        self.inner.hard_link_count(path)
    }
    fn available_space(&self, path: &std::path::Path) -> lsm_tree::io::Result<u64> {
        self.inner.available_space(path)
    }
    fn allocated_size(&self, path: &std::path::Path) -> lsm_tree::io::Result<Option<u64>> {
        self.inner.allocated_size(path)
    }
    fn extent_is_hole(
        &self,
        path: &std::path::Path,
        offset: u64,
        len: u64,
    ) -> lsm_tree::io::Result<Option<bool>> {
        self.inner.extent_is_hole(path, offset, len)
    }
    fn extent_contains_hole(
        &self,
        path: &std::path::Path,
        offset: u64,
        len: u64,
    ) -> lsm_tree::io::Result<Option<bool>> {
        self.inner.extent_contains_hole(path, offset, len)
    }
}

/// A blob tree whose `blobs` folder is on another volume than the tree folder
/// has that volume flushed too: the blob files a flush wrote are durable once
/// `sync_devices` returns.
#[test]
fn sync_devices_flushes_the_volume_of_the_blobs_folder() -> lsm_tree::Result<()> {
    let fs = NestedFs::new(Arc::new(CrashFs::new(MemFs::new())), "blobs");
    let base = base();
    let tree = Config::new(
        &base,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .with_kv_separation(Some(
        lsm_tree::KvSeparationOptions::default().separation_threshold(1),
    ))
    .open()?;
    // The syncs of a flush, not those that made the empty folder at open.
    fs.dir_syncs
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
    tree.insert("key", "a blob value", 0);
    tree.flush_active_memtable(0)?;
    tree.sync_devices()?;

    let flushed = fs.flushed();
    assert!(
        flushed.iter().any(|path| path.ends_with("blobs")),
        "the blobs volume was not flushed: {flushed:?}"
    );
    // The manifest above is on another volume, so the blob files' folder is
    // synced in full rather than ordered by a barrier it would not respect.
    let modes = fs.nested_dir_syncs();
    assert!(
        !modes.is_empty() && modes.iter().all(|&mode| mode == SyncMode::Full),
        "the blobs folder on its own volume is synced in full: {modes:?}"
    );
    Ok(())
}

/// A tree whose `dicts` folder is on another volume than the tree folder
/// syncs that folder in full when it registers a dictionary, since the
/// version edit naming it is on the volume above, and flushes that volume in
/// `sync_devices`: the tables written against the dictionary are readable once
/// it returns.
#[cfg(feature = "zstd")]
#[test]
fn a_dictionary_on_another_volume_is_durable_once_the_devices_are_flushed() -> lsm_tree::Result<()>
{
    let fs = NestedFs::new(Arc::new(CrashFs::new(MemFs::new())), "dicts");
    let lsm_tree::AnyTree::Standard(tree) = Config::new(
        base(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .open()?
    else {
        panic!("a standard tree");
    };
    let dict = lsm_tree::ZstdDictionary::new(&b"a dictionary for the nested volume".repeat(40));
    tree.register_zstd_dictionary(Arc::new(dict))?;
    tree.sync_devices()?;

    let modes = fs.nested_dir_syncs();
    assert!(
        !modes.is_empty() && modes.iter().all(|&mode| mode == SyncMode::Full),
        "the dicts folder on its own volume is synced in full: {modes:?}"
    );
    let flushed = fs.flushed();
    assert!(
        flushed.iter().any(|path| path.ends_with("dicts")),
        "the dicts volume was not flushed: {flushed:?}"
    );
    Ok(())
}

/// An install that drops a blob file on another volume than the manifest
/// syncs its manifest edit in full: the blob file is removed once the edit is
/// installed, and a barrier on the manifest's volume would not keep that
/// removal from reaching the blobs volume first.
#[test]
fn an_edit_dropping_a_blob_file_on_another_volume_is_synced_in_full() -> lsm_tree::Result<()> {
    let recorder = lsm_tree::fs::FaultFs::new(MemFs::new());
    let injector = recorder.injector();
    let fs = NestedFs::new(Arc::new(recorder), "blobs");
    let tree = Config::new(
        base(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .with_kv_separation(Some(
        lsm_tree::KvSeparationOptions::default().separation_threshold(1),
    ))
    .open()?;
    tree.insert("key", "a blob value", 0);
    tree.flush_active_memtable(0)?;
    assert_eq!(tree.blob_file_count(), 1);

    // The tables dropped with it lie on the manifest's volume; only the blob
    // file is elsewhere. A flushed tombstone below the watermark drops the
    // table it spans, and its blob file with it.
    tree.remove_range("a", "z", 1);
    tree.flush_active_memtable(0)?;
    tree.compact(Arc::new(lsm_tree::compaction::Fifo::new(u64::MAX, None)), 2)?;
    assert_eq!(tree.blob_file_count(), 0, "the drop removed the blob file");
    let edit_syncs = injector.sync_modes_for("edits-");
    assert_eq!(
        edit_syncs.last(),
        Some(&SyncMode::Full),
        "the edit dropping the blob file: {edit_syncs:?}"
    );
    Ok(())
}

/// Synced flushes on another volume than the manifest, consumed by a deferred
/// compaction, go with the persist that supersedes them, which syncs its
/// manifest edit in full: a barrier on the manifest's volume would not keep
/// their removal from reaching the tables' volume first, and a power loss
/// could then lose both the edit naming the output and the flushes it
/// replaced.
#[test]
fn a_persist_releasing_retained_flushes_on_another_volume_is_synced_in_full() -> lsm_tree::Result<()>
{
    let recorder = lsm_tree::fs::FaultFs::new(MemFs::new());
    let injector = recorder.injector();
    let fs = NestedFs::new(Arc::new(recorder), "tables");
    let tree = Config::new(
        base(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .compaction_durability(lsm_tree::config::CompactionDurability::Deferred)
    .open()?;
    for i in 0..KEYS {
        tree.insert(key(i), "v", i as u64);
        tree.flush_active_memtable(0)?;
    }
    tree.major_compact(u64::MAX, 0)?;
    assert!(tree.held_bytes() > 0, "the synced flushes are retained");

    tree.persist_flushes()?;
    let edit_syncs = injector.sync_modes_for("edits-");
    assert_eq!(
        edit_syncs.last(),
        Some(&SyncMode::Full),
        "the edit releasing the flushes: {edit_syncs:?}"
    );
    Ok(())
}

/// A synced flush's blob file on another volume than the manifest, whose last
/// value a deferred compaction collected, is retained with the flush until the
/// persist, whose edit is synced in full: its removal must not reach the blobs
/// volume before the edit that stops naming the flush reaches its own.
#[test]
fn a_persist_releasing_a_retained_blob_file_on_another_volume_is_synced_in_full()
-> lsm_tree::Result<()> {
    let recorder = lsm_tree::fs::FaultFs::new(MemFs::new());
    let injector = recorder.injector();
    let fs = NestedFs::new(Arc::new(recorder), "blobs");
    let tree = Config::new(
        base(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .compaction_durability(lsm_tree::config::CompactionDurability::Deferred)
    .with_kv_separation(Some(
        lsm_tree::KvSeparationOptions::default().separation_threshold(1),
    ))
    .open()?;
    tree.insert("key", "a blob value", 0);
    tree.flush_active_memtable(0)?;
    tree.remove("key", 1);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 2)?;
    assert_eq!(
        tree.blob_file_count(),
        0,
        "the compaction collected the value"
    );
    assert!(tree.held_bytes() > 0, "the flush's blob file is retained");

    tree.persist_flushes()?;
    assert_eq!(tree.held_bytes(), 0);
    let edit_syncs = injector.sync_modes_for("edits-");
    assert_eq!(
        edit_syncs.last(),
        Some(&SyncMode::Full),
        "the edit releasing the blob file: {edit_syncs:?}"
    );
    Ok(())
}

/// A synced flush whose tables lie on another volume than the blob files,
/// reusing a reference into a blob file a deferred relocation wrote, flushes
/// the blobs' volume before its tables can survive on their own: the tables
/// are the next write that depends on the blob file, not the manifest.
#[test]
fn a_flush_reusing_a_pending_blob_flushes_its_device_before_its_tables() -> lsm_tree::Result<()> {
    let syncs = flushes_reusing_a_relocated_reference(
        lsm_tree::config::CompactionDurability::Deferred,
        false,
    )?;
    assert_blobs_flushed_before_tables(&syncs, "pending");
    Ok(())
}

/// A blob file a relocation wrote is only barrier-synced on the manifest's
/// volume once a persist (or a synced compaction's install) names it: nothing
/// has flushed that volume. A synced flush whose tables lie on another volume
/// and reuse a reference into it flushes the blobs' volume before its tables
/// can survive without the blob file.
#[test]
fn a_flush_reusing_a_barrier_synced_blob_flushes_its_device_before_its_tables()
-> lsm_tree::Result<()> {
    for (durability, persist) in [
        (lsm_tree::config::CompactionDurability::Deferred, true),
        (lsm_tree::config::CompactionDurability::Synced, false),
    ] {
        let syncs = flushes_reusing_a_relocated_reference(durability, persist)?;
        assert_blobs_flushed_before_tables(&syncs, &format!("{durability:?}"));
    }
    Ok(())
}

/// Asserts that a flush of a device apart from the `hot` volume precedes the
/// first sync of a file on `hot` in `syncs`: the tables may survive a power
/// loss only once the blob file they reference already does.
fn assert_blobs_flushed_before_tables(syncs: &[(PathBuf, SyncKind)], case: &str) {
    let on_hot = |path: &PathBuf| path.ancestors().any(|folder| folder.ends_with("hot"));
    let first_table_sync = syncs
        .iter()
        .position(|(path, kind)| {
            matches!(kind, SyncKind::File | SyncKind::FileData) && on_hot(path)
        })
        .unwrap_or_else(|| panic!("{case}: no table was synced: {syncs:?}"));
    assert!(
        syncs[..first_table_sync]
            .iter()
            .any(|(path, kind)| *kind == SyncKind::Device && !on_hot(path)),
        "{case}: the blobs' volume was not flushed before the tables: {syncs:?}"
    );
}

/// Relocates a blob value with `durability`, persists when `persist`, then
/// flushes a row reusing the relocated reference into a table on the `hot`
/// volume, returning the syncs that flush issued, in call order.
fn flushes_reusing_a_relocated_reference(
    durability: lsm_tree::config::CompactionDurability,
    persist: bool,
) -> lsm_tree::Result<Vec<(PathBuf, SyncKind)>> {
    use lsm_tree::blob_tree::field_row::{FIRST_FIELD_COLUMN, Field};

    let recorder = lsm_tree::fs::FaultFs::new(MemFs::new());
    let injector = recorder.injector();
    let fs = NestedFs::new(Arc::new(recorder), "hot");
    let base = base();
    let AnyTree::Blob(tree) = Config::new(
        &base,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .compaction_durability(durability)
    .with_kv_separation(Some(
        lsm_tree::KvSeparationOptions::default()
            .separation_threshold(64)
            .age_cutoff(1.0),
    ))
    .blob_compression(lsm_tree::CompressionType::None)
    .level_routes(vec![LevelRoute {
        levels: 0..1,
        path: base.join("hot"),
        fs: Arc::clone(&fs) as Arc<dyn Fs>,
    }])
    .open()?
    else {
        panic!("a blob tree");
    };
    let status = FIRST_FIELD_COLUMN;
    let body_column = FIRST_FIELD_COLUMN + 1;
    tree.insert_cells(
        "doc",
        &[
            Field::bytes(status, b"draft"),
            Field::bytes(body_column, &[b'b'; 64_000]),
        ],
        0,
    )?;
    tree.insert("junk", vec![b'j'; 64_000], 0);
    tree.flush_active_memtable(0)?;
    tree.insert("junk", "small", 1);
    tree.flush_active_memtable(0)?;
    tree.major_compact(64_000_000, 1_000)?;
    tree.major_compact(64_000_000, 1_000)?;
    if persist {
        tree.persist_flushes()?;
    }

    let row = tree.get_cells("doc", u64::MAX)?.expect("the row");
    let body = row
        .fields()?
        .into_iter()
        .find(|field| field.column == body_column)
        .expect("the body");
    tree.insert_cells("doc", &[Field::bytes(status, b"final"), body], 2)?;
    drop(row);
    let _ = injector.take_syncs();
    tree.flush_active_memtable(0)?;
    Ok(injector.take_syncs())
}

/// The tables a compaction of unknown install outcome kept, on another volume
/// than the manifest, go with the rotation that supersedes that install, here
/// a persist's that drops and narrows nothing, so the kept tables alone call
/// for a full sync. The rotation's snapshot is synced in full: a barrier on
/// the manifest's volume would not keep their removal from reaching the
/// tables' volume first, and a power loss could then reopen the edit naming
/// them.
#[test]
fn a_rotation_removing_kept_files_on_another_volume_is_synced_in_full() -> lsm_tree::Result<()> {
    use lsm_tree::fs::{Fault, FaultOp, FaultRule};

    let recorder = lsm_tree::fs::FaultFs::new(MemFs::new());
    let injector = recorder.injector();
    let fs = NestedFs::new(Arc::new(recorder), "tables");
    let tree = Config::new(
        base(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .open()?;
    for seqno in 0..2 {
        tree.insert("key", "a value", seqno);
        tree.flush_active_memtable(0)?;
    }
    injector.arm(
        FaultRule::new(
            FaultOp::SyncData,
            Fault::Error(lsm_tree::io::ErrorKind::Other),
        )
        .on_path("edits-")
        .once(),
    );
    assert!(matches!(
        tree.major_compact(64 * 1024 * 1024, 0),
        Err(lsm_tree::Error::InstallOutcomeUnknown(_))
    ));

    // A flush adds a table and drops none: the persist naming it rotates, and
    // only the kept tables are removed elsewhere by it.
    tree.insert("other", "a value", 2);
    tree.flush_active_memtable(0)?;
    tree.persist_flushes()?;
    let snapshot_syncs = injector.sync_modes_for(".tmp");
    assert_eq!(
        snapshot_syncs.last(),
        Some(&SyncMode::Full),
        "the rotation removing the kept tables: {snapshot_syncs:?}"
    );
    Ok(())
}

/// A tight-space compaction restricts its input and punches the consumed
/// prefix once the restricting edit is installed. With the tables on another
/// volume than the manifest, a barrier on the manifest's volume would not keep
/// the punch from reaching the tables' volume first, and a power loss could
/// reopen the unrestricted version over punched blocks: every edit of the
/// compaction is synced in full.
#[test]
fn a_tight_space_compaction_on_another_volume_syncs_its_edits_in_full() -> lsm_tree::Result<()> {
    let recorder = lsm_tree::fs::FaultFs::new(MemFs::new());
    let injector = recorder.injector();
    let hot = MemFs::with_capacity(u64::MAX);
    let base = base();
    let any = Config::new(
        &base,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::new(recorder) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .level_routes(vec![LevelRoute {
        levels: 0..7,
        path: base.join("hot"),
        fs: Arc::new(hot.clone()),
    }])
    .open()?;
    let AnyTree::Standard(tree) = any else {
        panic!("a standard tree");
    };
    for i in 0..2_000u64 {
        tree.insert(format!("key{i:08}"), vec![0xCDu8; 64], i);
    }
    tree.flush_active_memtable(0)?;
    let used = tree.storage_stats()?.used_bytes;

    // Too little room on the tables' volume for a full rewrite of the table:
    // the merge is sliced, restricting the input and punching what it consumed.
    hot.set_capacity(used + used / 4);
    tree.update_runtime_config(|c| {
        c.storage_admission_check = true;
        c.storage_limit_bytes = None;
        c.tight_space_compaction = true;
    })?;
    let before = injector.sync_modes_for("edits-").len();
    tree.major_compact(64 * 1024 * 1024, 0)?;
    assert!(hot.punched_bytes() > 0, "the compaction punched its input");

    let edits = injector.sync_modes_for("edits-");
    let compaction_edits = edits.get(before..).unwrap_or_default();
    assert!(
        !compaction_edits.is_empty() && compaction_edits.iter().all(|&mode| mode == SyncMode::Full),
        "the edits of a compaction punching another volume are synced in full: {compaction_edits:?}"
    );
    Ok(())
}

/// The blob-file twin: a tight-space defragmentation moves a stale blob
/// file's live data start and punches the relocated prefix once the edit is
/// installed. With the blobs folder on its own volume, every edit of that
/// compaction is synced in full.
#[test]
fn a_tight_space_blob_defrag_on_another_volume_syncs_its_edits_in_full() -> lsm_tree::Result<()> {
    // High-entropy values, so the relocation transient is real and the gate
    // slices the merge.
    let value = |i: u64, generation: u8| -> Vec<u8> {
        let mut s = (i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (u64::from(generation) << 1);
        (0..200u32)
            .map(|_| {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                (s >> 24) as u8
            })
            .collect()
    };
    let mem = MemFs::with_capacity(u64::MAX);
    let recorder = lsm_tree::fs::FaultFs::new(mem.clone());
    let injector = recorder.injector();
    let fs = NestedFs::new(Arc::new(recorder), "blobs");
    let any = Config::new(
        base(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs) as Arc<dyn Fs>)
    .sync_mode(SyncMode::Barrier)
    .with_kv_separation(Some(
        lsm_tree::KvSeparationOptions::default()
            .separation_threshold(64)
            .age_cutoff(1.0)
            .staleness_threshold(0.1)
            .file_target_size(48 * 1024),
    ))
    .open()?;
    let AnyTree::Blob(tree) = any else {
        panic!("a blob tree");
    };
    let n = 4_000u64;
    for i in 0..n {
        tree.insert(format!("key{i:08}"), value(i, 1), i);
    }
    tree.flush_active_memtable(0)?;
    // Overwriting the even keys leaves every first-generation blob file about
    // half dead, which a merge learns.
    for i in (0..n).step_by(2) {
        tree.insert(format!("key{i:08}"), value(i, 2), n + i);
    }
    tree.flush_active_memtable(0)?;
    let gc_watermark = 4 * n;
    tree.index.update_runtime_config(|c| {
        c.storage_admission_check = true;
        c.storage_limit_bytes = None;
    })?;
    tree.major_compact(64 * 1024 * 1024, gc_watermark)?;

    let used = tree.storage_stats()?.used_bytes;
    mem.set_capacity(used + used / 4);
    tree.index.update_runtime_config(|c| {
        c.tight_space_compaction = true;
    })?;
    let punched_before = mem.punched_bytes();
    let before = injector.sync_modes_for("edits-").len();
    tree.major_compact(64 * 1024 * 1024, gc_watermark)?;
    assert!(
        mem.punched_bytes() > punched_before,
        "the defragmentation punched relocated blob prefixes"
    );

    let edits = injector.sync_modes_for("edits-");
    let compaction_edits = edits.get(before..).unwrap_or_default();
    assert!(
        !compaction_edits.is_empty() && compaction_edits.iter().all(|&mode| mode == SyncMode::Full),
        "the edits of a defragmentation punching the blobs volume are synced in full: \
         {compaction_edits:?}"
    );
    Ok(())
}

/// Every prefix of the ordered steps on one device is a tree that reopens
/// with a prefix of the flushes, and a device flush keeps them all.
#[test]
fn a_power_loss_keeps_an_ordered_prefix_of_barrier_flushes() -> lsm_tree::Result<()> {
    let probe = CrashFs::new(MemFs::new());
    drop(flushes(&probe, None)?);
    let ordered = probe.ordered_steps();
    assert!(ordered > 0, "the flushes are ordered, not yet durable");

    for kept in 0..=ordered {
        let main = CrashFs::new(MemFs::new());
        drop(flushes(&main, None)?);
        main.crash_keeping(kept);
        surviving_prefix(&main, None, &format!("{kept} of {ordered} kept"))?;
    }

    let main = CrashFs::new(MemFs::new());
    let tree = flushes(&main, None)?;
    tree.sync_devices()?;
    drop(tree);
    main.crash();
    assert_eq!(
        surviving_prefix(&main, None, "after a device flush")?,
        KEYS,
        "nothing synced before a device flush is lost"
    );
    Ok(())
}

/// A tree under `SyncMode::Barrier` on `fs`, KV-separated when `blob`, its
/// levels routed to a folder inside the tree folder when `nested`. The
/// workload and the reopen after the power loss build it here alike, on the
/// simulator and on what it kept.
fn barrier_config(fs: Arc<dyn Fs>, blob: bool, nested: bool) -> Config {
    let base = base();
    let config = Config::new(
        &base,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::clone(&fs))
    .sync_mode(SyncMode::Barrier);
    let config = if nested {
        config.level_routes(vec![LevelRoute {
            levels: 0..7,
            path: base.join("hot"),
            fs,
        }])
    } else {
        config
    };
    if blob {
        config.with_kv_separation(Some(
            lsm_tree::KvSeparationOptions::default().separation_threshold(1),
        ))
    } else {
        config
    }
}

/// Runs `workload` on a fresh device once to count the syncs it leaves
/// ordered, then again for each prefix of them a power loss can keep, and
/// hands what survived to `check`.
fn every_prefix(
    workload: &dyn Fn(&CrashFs) -> lsm_tree::Result<()>,
    check: &dyn Fn(&CrashFs, &str) -> lsm_tree::Result<()>,
) -> lsm_tree::Result<()> {
    let probe = CrashFs::new(MemFs::new());
    workload(&probe)?;
    let ordered = probe.ordered_steps();
    for kept in 0..=ordered {
        let fs = CrashFs::new(MemFs::new());
        workload(&fs)?;
        fs.crash_keeping(kept);
        check(&fs, &format!("{kept} of {ordered} kept"))?;
    }
    Ok(())
}

/// Reopens the tree on what `fs` kept, KV-separated when `blob`, with its
/// levels routed inside the tree folder when `nested`.
fn reopen_kept(fs: &CrashFs, blob: bool, nested: bool, what: &str) -> AnyTree {
    barrier_config(fs.inner(), blob, nested)
        .open()
        .unwrap_or_else(|e| panic!("{what}: the tree does not reopen: {e}"))
}

/// A power loss during the creation of a tree, at any prefix of its ordered
/// syncs, leaves a folder that opens: a new tree or the created one.
#[test]
fn a_power_loss_during_creation_leaves_a_folder_that_opens() -> lsm_tree::Result<()> {
    for (blob, nested) in [(false, false), (true, false), (false, true)] {
        every_prefix(
            &|fs| {
                barrier_config(Arc::new(fs.clone()), blob, nested)
                    .open()
                    .map(drop)
            },
            &|fs, what| {
                reopen_kept(fs, blob, nested, what);
                Ok(())
            },
        )?;
    }
    Ok(())
}

/// A power loss during a compaction, at any prefix of its ordered steps,
/// reopens with every key the flushes before it made durable.
#[test]
fn a_power_loss_during_a_compaction_keeps_the_flushed_keys() -> lsm_tree::Result<()> {
    for (blob, nested) in [(false, false), (true, false), (false, true)] {
        every_prefix(
            &|fs| {
                let tree = barrier_config(Arc::new(fs.clone()), blob, nested).open()?;
                for i in 0..KEYS {
                    tree.insert(key(i), "v", i as u64);
                    tree.flush_active_memtable(0)?;
                }
                tree.sync_devices()?;
                tree.major_compact(64 * 1024 * 1024, 0)?;
                Ok(())
            },
            &|fs, what| {
                let tree = reopen_kept(fs, blob, nested, what);
                for i in 0..KEYS {
                    assert!(
                        tree.get(key(i), u64::MAX)?.is_some(),
                        "{what} (blob {blob}, nested {nested}): key {i} was lost"
                    );
                }
                Ok(())
            },
        )?;
    }
    Ok(())
}

/// A power loss during flushes of a KV-separated tree, or of one whose tables
/// live in a route inside the tree folder, keeps an ordered prefix of them,
/// each surviving key readable in full.
#[test]
fn a_power_loss_keeps_an_ordered_prefix_of_blob_and_routed_flushes() -> lsm_tree::Result<()> {
    for (blob, nested) in [(true, false), (false, true)] {
        every_prefix(
            &|fs| {
                let tree = barrier_config(Arc::new(fs.clone()), blob, nested).open()?;
                tree.sync_devices()?;
                for i in 0..KEYS {
                    tree.insert(key(i), "a value long enough", i as u64);
                    tree.flush_active_memtable(0)?;
                }
                Ok(())
            },
            &|fs, what| {
                let tree = reopen_kept(fs, blob, nested, what);
                let mut prefix = 0;
                while prefix < KEYS && tree.get(key(prefix), u64::MAX)?.is_some() {
                    prefix += 1;
                }
                for i in prefix..KEYS {
                    assert!(
                        tree.get(key(i), u64::MAX)?.is_none(),
                        "{what} (blob {blob}, nested {nested}): key {i} survived without key {prefix}"
                    );
                }
                Ok(())
            },
        )?;
    }
    Ok(())
}

/// With the tables on one device and the manifest on another, every pair of
/// prefixes the two devices can keep is a tree that reopens: the manifest
/// never names a table its device lost.
#[test]
fn a_flush_across_two_devices_never_names_a_lost_table() -> lsm_tree::Result<()> {
    let (probe_main, probe_hot) = (CrashFs::new(MemFs::new()), CrashFs::new(MemFs::new()));
    drop(flushes(&probe_main, Some(&probe_hot))?);
    let (ordered_main, ordered_hot) = (probe_main.ordered_steps(), probe_hot.ordered_steps());

    for kept_main in 0..=ordered_main {
        for kept_hot in 0..=ordered_hot {
            let (main, hot) = (CrashFs::new(MemFs::new()), CrashFs::new(MemFs::new()));
            drop(flushes(&main, Some(&hot))?);
            main.crash_keeping(kept_main);
            hot.crash_keeping(kept_hot);
            surviving_prefix(
                &main,
                Some(&hot),
                &format!(
                    "manifest device {kept_main} of {ordered_main} kept, \
                     table device {kept_hot} of {ordered_hot} kept"
                ),
            )?;
        }
    }

    let (main, hot) = (CrashFs::new(MemFs::new()), CrashFs::new(MemFs::new()));
    let tree = flushes(&main, Some(&hot))?;
    tree.sync_devices()?;
    drop(tree);
    main.crash();
    hot.crash();
    assert_eq!(
        surviving_prefix(&main, Some(&hot), "after a device flush")?,
        KEYS,
        "nothing synced before a device flush is lost on either device"
    );
    Ok(())
}
