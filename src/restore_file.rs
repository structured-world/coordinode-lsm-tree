// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Puts one damaged or missing file of a tree back from an intact copy.
//!
//! The content is the one the manifest already records, so no version, sequence
//! number or retention floor changes, and the cost is that of the one file:
//! the copy is read once, hashed while it is written beside the live file, and
//! renamed over it only when its digest is the recorded one.

use crate::file::{
    BLOBS_FOLDER, BlobDirEntry, DIGEST_CHUNK, RESTORE_MARKER_FILE, TableDirEntry, TreeFile,
    digest_from,
};
use crate::fs::{Fs, FsFile, FsOpenOptions, SyncMode};
use crate::table::{RecoverParams, Table};
use crate::version::recovery::{RecoveredTable, Recovery};
use crate::{AbstractTree, Checksum, Config, Error, TableId, UserKey};
use alloc::sync::Arc;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};

/// A file the manifest names that an open cannot read, as
/// [`Config::unreadable_files`] lists it.
#[derive(Debug)]
#[non_exhaustive]
pub struct UnreadableFile {
    /// The file.
    pub file: TreeFile,
    /// Where the file lies, or would lie when it is missing.
    pub path: PathBuf,
    /// The digest a copy has to have for [`Config::restore_file`] to take it.
    ///
    /// Of a file whose consumed prefix was reclaimed, it covers the live rest
    /// alone.
    pub expected: Checksum,
    /// What the open would fail with: a `NotFound` I/O error for a missing
    /// file.
    pub cause: Error,
}

/// The unit holes are looked for in. File systems allocate in blocks of this
/// size or larger ones, so a smaller hole takes up space anyway.
const PAGE: usize = 4 << 10;

/// Where the part of a file its recorded digest covers starts.
#[derive(Clone, Copy)]
enum Covered<'a> {
    /// At the first block of a table reaching the key; at `0` without one.
    FromKey(TableId, Option<&'a UserKey>),
    /// At a byte offset.
    FromByte(u64),
}

/// The live file to restore, and what its content has to be.
struct Target<'a> {
    config: &'a Config,
    file: TreeFile,
    path: &'a Path,
    fs: &'a Arc<dyn Fs>,
    expected: Checksum,
    covered: Covered<'a>,
    sync_mode: SyncMode,
}

impl Target<'_> {
    /// The offset the recorded digest starts at in the file at `path`, read
    /// from that file's own index: the live one may be what is damaged, and
    /// the index lies in the part the digest covers, so a wrong one cannot
    /// yield a match.
    ///
    /// `0` for a file whose index does not read. Its digest then covers the
    /// whole file and matches only if that is the recorded part.
    fn covered_from(&self, fs: &Arc<dyn Fs>, path: &Path) -> crate::Result<u64> {
        let (id, bound) = match self.covered {
            Covered::FromByte(offset) => return Ok(offset),
            Covered::FromKey(_, None) => return Ok(0),
            Covered::FromKey(id, Some(bound)) => (id, bound),
        };
        let table = Table::recover(table_params(self.config, fs, path, id));
        match table.and_then(|table| table.punch_offset_for(bound)) {
            Ok(offset) => Ok(offset),
            Err(e) => graded_as_damage(e).map(|_| 0),
        }
    }

    /// Refuses a file at `path` that holds the recorded content when that is
    /// what was left once a tight-space pass punched its damaged blocks or
    /// frames out: a copy of that content does not put them back either.
    fn refuse_excised(&self, path: &Path) -> crate::Result<()> {
        // Only a cut leaves a file with holes in the part its digest covers.
        let excised = match self.covered {
            Covered::FromKey(id, Some(bound)) => {
                let table = Table::recover(table_params(self.config, self.fs, path, id))?;
                table.first_excised_block(table.punch_offset_for(bound)?)?
            }
            // A cut within the first frame starts at `0`, as a whole file does.
            Covered::FromByte(start) => {
                let (TreeFile::Table(id) | TreeFile::BlobFile(id)) = self.file;
                crate::vlog::recover_blob_file_from(
                    path,
                    id,
                    self.expected,
                    crate::tree::inner::get_next_tree_id(),
                    self.fs,
                    start,
                    // No frame is decoded.
                    #[cfg(zstd_any)]
                    &crate::compression::ZstdDictionaries::new(),
                )?
                .first_excised_frame()?
            }
            Covered::FromKey(_, None) => None,
        };
        excised.map_or(Ok(()), |offset| Err(Error::Excised { offset }))
    }

    /// Whether the live file already holds the recorded content.
    fn is_intact(&self) -> crate::Result<bool> {
        self.holds_recorded(|start| {
            let live = self.fs.open(self.path, &FsOpenOptions::new().read(true))?;
            digest_from(&*live, start, &mut alloc::vec![0; DIGEST_CHUNK], |_| Ok(()))
        })
    }

    /// Whether `descriptor`, opened of the live file some time ago, reads the
    /// recorded content: the path may have been given another file since.
    fn is_read_intact_through(&self, descriptor: &dyn FsFile) -> crate::Result<bool> {
        self.holds_recorded(|start| {
            digest_from(descriptor, start, &mut alloc::vec![0; DIGEST_CHUNK], |_| {
                Ok(())
            })
        })
    }

    fn holds_recorded(
        &self,
        digest: impl FnOnce(u64) -> crate::Result<Checksum>,
    ) -> crate::Result<bool> {
        match self.covered_from(self.fs, self.path).and_then(digest) {
            Ok(digest) => Ok(digest == self.expected),
            Err(e) => graded_as_damage(e).map(|_| false),
        }
    }

    /// Writes `copy` beside the live file and syncs it, once its digest is
    /// the recorded one and it misses nothing: a copy taken of a file after
    /// its damaged blocks were punched out has that digest too. Returns the
    /// path it lies at.
    fn stage(&self, copy: &Path) -> crate::Result<PathBuf> {
        let source = self
            .config
            .fs
            .open(copy, &FsOpenOptions::new().read(true))?;
        let start = self.covered_from(&self.config.fs, copy)?;
        let (TreeFile::Table(id) | TreeFile::BlobFile(id)) = self.file;
        let (staged, mut out) = crate::file::create_replacement(&**self.fs, self.path, id)?;
        let written = self.write_verified(&*source, start, &mut *out);
        drop(out);
        if let Err(e) = written.and_then(|()| self.refuse_excised(&staged)) {
            self.discard(&staged);
            return Err(e);
        }
        Ok(staged)
    }

    fn write_verified(
        &self,
        source: &dyn FsFile,
        start: u64,
        out: &mut dyn FsFile,
    ) -> crate::Result<()> {
        let mut buf = alloc::vec![0u8; DIGEST_CHUNK];
        if start > 0 {
            // The full size first: what is not written below stays a hole.
            out.set_len(source.metadata()?.len)?;
            self.write_uncovered(source, start, out, &mut buf)?;
        }

        out.seek(SeekFrom::Start(start))?;
        let got = digest_from(source, start, &mut buf, |chunk| Ok(out.write_all(chunk)?))?;
        if got != self.expected {
            return Err(Error::CopyMismatch {
                file: self.file,
                got,
                expected: self.expected,
            });
        }
        out.flush()?;
        out.sync_all_with(self.sync_mode)?;
        Ok(())
    }

    /// Carries over the part below `start`, which no digest covers: a view of
    /// the file from before the cut may still be read, and what was punched
    /// out of the live file must not take up space again. So it is the live
    /// file's where that reads, and the copy's where it does not, up to the end
    /// of a copy that is too short: the digest tells it.
    fn write_uncovered(
        &self,
        source: &dyn FsFile,
        start: u64,
        out: &mut dyn FsFile,
        buf: &mut [u8],
    ) -> crate::Result<()> {
        let live = self
            .fs
            .open(self.path, &FsOpenOptions::new().read(true))
            .ok();
        let mut offset = 0;
        while offset < start {
            let want =
                usize::try_from(start - offset).map_or(buf.len(), |left| left.min(buf.len()));
            let (chunk, _) = buf.split_at_mut(want);
            let from_live = live
                .as_ref()
                .is_some_and(|live| matches!(live.read_at(chunk, offset), Ok(n) if n == want));
            let read = if from_live {
                want
            } else {
                source.read_at(chunk, offset)?
            };
            if read == 0 {
                break;
            }
            write_but_holes(out, chunk.split_at(read).0, offset)?;
            offset += read as u64;
        }
        Ok(())
    }

    /// Renames the staged file over the live one.
    fn publish(&self, staged: &Path) -> crate::Result<()> {
        self.fs.rename(staged, self.path).map_err(|e| {
            self.discard(staged);
            Error::from(e)
        })
    }

    fn discard(&self, staged: &Path) {
        if let Err(e) = self.fs.remove_file(staged) {
            // The next open sweeps it.
            log::warn!("failed to remove {}: {e}", staged.display());
        }
    }

    /// Makes the name durable. Also for a file found intact: an earlier call
    /// may have renamed it and failed here.
    ///
    /// Never ordered alone: the caller may drop the copy once this returns,
    /// and a closed tree has no `sync_devices` to make the order durable.
    fn sync_folder(&self) -> crate::Result<()> {
        let mode = match self.sync_mode {
            SyncMode::Barrier => SyncMode::Full,
            mode => mode,
        };
        self.fs
            .sync_directory_with(crate::file::entry_directory(self.path), mode)
            .map_err(|e| Error::RestoreOutcomeUnknown(Box::new(Error::from(e))))
    }
}

/// Writes `chunk` at `offset` but for its [`PAGE`]s of zeros: past the end
/// written so far, or over a length set, those are holes.
fn write_but_holes(out: &mut dyn FsFile, chunk: &[u8], offset: u64) -> crate::Result<()> {
    let mut write = |from: usize, to: usize| -> crate::Result<()> {
        if let Some(run) = chunk.get(from..to).filter(|run| !run.is_empty()) {
            out.seek(SeekFrom::Start(offset + from as u64))?;
            out.write_all(run)?;
        }
        Ok(())
    };
    let (mut run, mut at) = (0, 0);
    for page in chunk.chunks(PAGE) {
        let end = at + page.len();
        if page.iter().all(|&b| b == 0) {
            write(run, at)?;
            run = end;
        }
        at = end;
    }
    write(run, at)
}

/// To open the table at `path` apart from any tree: under a tree id of its
/// own, so the blocks of an unverified file reach no other reader. The cache is
/// the configured one: by what it admits an open decides which blocks to read.
fn table_params(config: &Config, fs: &Arc<dyn Fs>, path: &Path, id: TableId) -> RecoverParams {
    let mut params = crate::repair::repair_recover_params(
        config,
        path.to_path_buf(),
        Checksum::from_raw(0),
        id,
        Arc::clone(fs),
        None,
    );
    params.tree_id = crate::tree::inner::get_next_tree_id();
    params
}

/// `Ok` with a failure that says the file is damaged or gone, `Err` with one
/// that says nothing about it.
///
/// A failed decryption is damage here: the manifest was read under the same
/// key.
fn graded_as_damage(e: Error) -> crate::Result<Error> {
    if e.is_environmental() && !matches!(e, Error::Decrypt(_)) {
        Err(e)
    } else {
        Ok(e)
    }
}

/// The digest table `id` at `path` has to have, `recorded` being its manifest
/// entry's: a heal still to be reconciled left another, which its attestation
/// names.
fn table_digest(
    config: &Config,
    fs: &dyn Fs,
    path: &Path,
    id: TableId,
    recorded: Checksum,
) -> crate::Result<Checksum> {
    let healed = crate::scrub::heal_attest::healed_digest(
        fs,
        path,
        config.encryption.as_deref(),
        id,
        recorded,
    )?;
    Ok(healed.unwrap_or(recorded))
}

/// [`AbstractTree::restore_file`].
pub(crate) fn restore_in_tree(
    tree: &impl AbstractTree,
    file: TreeFile,
    copy: &Path,
) -> crate::Result<bool> {
    // Again only after a tight-space slice cut the file meanwhile. The view it
    // installs keeps its descriptor, so the second round ends the call.
    loop {
        if let Some(replaced) = restore_current_view(tree, file, copy)? {
            return Ok(replaced);
        }
    }
}

/// [`restore_in_tree`] for the view of the file the tree has now. `None` when
/// another one took its place before the file was replaced, which it then is
/// not.
fn restore_current_view(
    tree: &impl AbstractTree,
    file: TreeFile,
    copy: &Path,
) -> crate::Result<Option<bool>> {
    let config = tree.tree_config();
    let sync_mode = tree.sync_mode();
    match file {
        TreeFile::Table(id) => {
            let current = || {
                tree.current_version()
                    .iter_tables()
                    .find(|table| table.id() == id)
                    .cloned()
                    .ok_or(Error::FileNotInTree(file))
            };
            // Held throughout: until its drop, a compaction that supersedes
            // the table neither removes nor punches the path renamed onto.
            let table = current()?;
            // A heal rewrites the file in place and then its recorded digest.
            #[cfg(feature = "page_ecc")]
            let heal_lock = table.heal_lock_arc();
            #[cfg(feature = "page_ecc")]
            let _no_heal = heal_lock.lock();
            #[cfg(feature = "page_ecc")]
            let table = current()?;

            let target = Target {
                config,
                file,
                path: &table.path,
                fs: &table.fs,
                expected: table_digest(config, &*table.fs, &table.path, id, table.checksum())?,
                covered: Covered::FromKey(id, table.restrict_lower_bound()),
                sync_mode,
            };
            restore_live(
                &target,
                copy,
                &table.file_accessor,
                table.deletion_pause.get().map(|pause| &**pause),
                || table.file_accessor.remove_for_table(&table.global_id()),
                || table.lost_blocks.forget(),
                || {
                    let now = current().ok();
                    ViewNow::of(now.map(|now| now.downgrade().ptr_eq(&table.downgrade())))
                },
            )
        }
        TreeFile::BlobFile(id) => {
            let current = || tree.current_version().blob_files.get(id).cloned();
            let blob = current().ok_or(Error::FileNotInTree(file))?;
            let inner = &blob.0;
            let target = Target {
                config,
                file,
                path: &inner.path,
                fs: &inner.fs,
                expected: inner.checksum,
                covered: Covered::FromByte(inner.live_data_start),
                sync_mode,
            };
            restore_live(
                &target,
                copy,
                &inner.file_accessor,
                inner.deletion_pause.get().map(|pause| &**pause),
                || inner.file_accessor.remove_for_blob_file(&inner.global_id()),
                || inner.lost_frames.forget(),
                || {
                    let now = current();
                    ViewNow::of(now.map(|now| now.downgrade().ptr_eq(&blob.downgrade())))
                },
            )
        }
    }
}

/// How the tree holds a file a restore works on, against the view it began
/// with.
#[derive(Clone, Copy)]
enum ViewNow {
    Same,
    Another,
    Gone,
}

impl ViewNow {
    /// From whether the tree's view, if it has one, is the one begun with.
    fn of(is_same: Option<bool>) -> Self {
        match is_same {
            Some(true) => Self::Same,
            Some(false) => Self::Another,
            None => Self::Gone,
        }
    }
}

/// Restores a file an open tree reads through `accessor`, `evict` closing the
/// descriptors cached for it and `forget_losses` dropping what compactions
/// know to be lost in it, returning whether anything was. `None`, with nothing
/// replaced, when `view_now` is another one by the time the live file is found
/// intact or the copy is written.
fn restore_live(
    target: &Target<'_>,
    copy: &Path,
    accessor: &crate::file_accessor::FileAccessor,
    pause: Option<&crate::deletion_pause::DeletionPause>,
    evict: impl Fn(),
    forget_losses: impl Fn() -> bool,
    view_now: impl Fn() -> ViewNow,
) -> crate::Result<Option<bool>> {
    // Compactions read the file again from here on. One that installed what it
    // recorded as lost has dropped the file first: nothing was put back then.
    // Asked in this order, as an install asks for the losses under the lock
    // that `view_now` waits for.
    let put_back = || {
        evict();
        if forget_losses() && matches!(view_now(), ViewNow::Gone) {
            return Err(Error::FileNotInTree(target.file));
        }
        Ok(())
    };
    if target.is_intact()? {
        // The path may have been repaired from outside while a descriptor of
        // the file before it stayed cached, or is pinned for good.
        if let Some(pinned) = accessor.pinned()
            && !target.is_read_intact_through(pinned)?
        {
            return Err(Error::DescriptorPinned(target.file));
        }
        {
            // A view about to be installed may read the file from before that
            // repair through a descriptor `accessor` does not know.
            let _views = pause.map(|pause| pause.hold_file_views());
            if matches!(view_now(), ViewNow::Another) {
                return Ok(None);
            }
            put_back()?;
        }
        target.refuse_excised(target.path)?;
        target.sync_folder()?;
        return Ok(Some(false));
    }
    if !accessor.can_retarget() {
        return Err(Error::DescriptorPinned(target.file));
    }
    let staged = target.stage(copy)?;
    {
        // Not held for the copy: a slice waits for it with the compaction
        // state locked, and flushes wait for that.
        let _views = pause.map(|pause| pause.hold_file_views());
        if matches!(view_now(), ViewNow::Another) {
            target.discard(&staged);
            return Ok(None);
        }
        // A checkpoint links its files with no rename among them.
        let _window = pause.map(|pause| pause.enter_mutation_window());
        target.publish(&staged)?;
        // Before the sync, whose failure must not leave reads on the old file.
        put_back()?;
    }
    target.sync_folder()?;
    Ok(Some(true))
}

/// Reads the manifest of the closed tree at `config`, refusing what an open
/// refuses before it reads a file the manifest names.
fn read_manifest(config: &Config) -> crate::Result<Recovery> {
    use crate::version::recovery::{installed_snapshot, recover, verify_snapshot};

    let (folder, fs) = (&config.path, &*config.fs);
    if fs.exists(&folder.join(RESTORE_MARKER_FILE))? {
        return Err(Error::from(crate::io::Error::new(
            crate::io::ErrorKind::InvalidData,
            format!(
                "{} holds an interrupted restore; run restore_pinned again to finish it",
                folder.display()
            ),
        )));
    }
    let Some(id) = installed_snapshot(folder, fs)? else {
        return Err(Error::from(crate::io::Error::new(
            crate::io::ErrorKind::NotFound,
            format!("{} holds no manifest", folder.display()),
        )));
    };
    verify_snapshot(folder, id, fs, config.encryption.clone())?;
    let recovery = recover(
        folder,
        fs,
        config.manifest_recovery_mode,
        config.encryption.clone(),
    )?;
    recovery.check_creation_log(folder, || crate::tree::holds_table_or_blob_files(config))?;
    crate::version::routes::check(&recovery.routes, recovery.closed_cleanly, config)?;
    Ok(recovery)
}

/// Every table of the manifest with its level.
fn recorded_tables(recovery: &Recovery) -> impl Iterator<Item = (u8, &RecoveredTable)> {
    (0u8..)
        .zip(&recovery.table_ids)
        .flat_map(|(level, runs)| runs.iter().flatten().map(move |table| (level, table)))
}

/// Where a file lies, and the file system it lies on.
type Place = (PathBuf, Arc<dyn Fs>);

/// The files of some folders by the id an open takes each for: one id may be
/// in several folders, and in one folder as `7` and as `07`.
struct FilesById(crate::HashMap<u64, Vec<Place>>);

impl FilesById {
    fn tables(config: &Config) -> crate::Result<Self> {
        Self::scan(
            config.all_tables_folders(),
            |name| match TableDirEntry::classify(name) {
                TableDirEntry::Table(id) => Some(id),
                _ => None,
            },
        )
    }

    /// The replacements an interrupted repair left beside the tables.
    fn table_replacements(config: &Config) -> crate::Result<Self> {
        Self::scan(
            config.all_tables_folders(),
            |name| match TableDirEntry::classify(name) {
                TableDirEntry::RepairTmp(id) => Some(id),
                _ => None,
            },
        )
    }

    fn blob_files(config: &Config) -> crate::Result<Self> {
        let folder = config.path.join(BLOBS_FOLDER);
        Self::scan(
            [(folder, Arc::clone(&config.fs))],
            |name| match BlobDirEntry::classify(name) {
                BlobDirEntry::Blob(id) => Some(id),
                BlobDirEntry::SalvageTmp(_) | BlobDirEntry::Foreign => None,
            },
        )
    }

    fn scan(
        folders: impl IntoIterator<Item = Place>,
        id_of: impl Fn(&str) -> Option<u64>,
    ) -> crate::Result<Self> {
        let mut files: crate::HashMap<u64, Vec<Place>> = crate::HashMap::default();
        for (folder, fs) in folders {
            let entries = match fs.read_dir(&folder) {
                Ok(entries) => entries,
                Err(e) if e.kind() == crate::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            for entry in entries {
                if !entry.is_dir
                    && let Some(id) = id_of(&entry.file_name)
                {
                    let path = folder.join(&entry.file_name);
                    files.entry(id).or_default().push((path, Arc::clone(&fs)));
                }
            }
        }
        Ok(Self(files))
    }

    /// The files of `id`, those of `folder` first and the one named as the
    /// engine names it before all; that name in `folder` when there is none.
    fn take(&mut self, id: u64, folder: &Path, fs: &Arc<dyn Fs>) -> Vec<Place> {
        let named = folder.join(id.to_string());
        let mut places = self.0.remove(&id).unwrap_or_default();
        if places.is_empty() {
            return alloc::vec![(named, Arc::clone(fs))];
        }
        let rank = |path: &Path| (path != named, path.parent() != Some(folder));
        places.sort_by(|(a, _), (b, _)| rank(a).cmp(&rank(b)).then_with(|| a.cmp(b)));
        places
    }
}

/// The first of `places`, those of one id, with what keeps an open from
/// reading it; `None` when the open reads one of them. `read` gives what the
/// open reads of a file, and where the part `expected` covers starts in it;
/// `once_punched` the digest the file has with its damage punched out.
///
/// Of several files of one id an open takes the one with the recorded digest,
/// as it is or once punched, so one that reads and has another is not what it
/// needs.
fn first_unreadable(
    places: Vec<Place>,
    expected: Checksum,
    read: impl Fn(&Path, &Arc<dyn Fs>) -> crate::Result<u64>,
    once_punched: impl Fn(&Path, &Arc<dyn Fs>) -> crate::Result<Option<Checksum>>,
) -> crate::Result<Option<(Place, Error)>> {
    let several = places.len() > 1;
    let mut first = None;
    for (path, fs) in places {
        let outcome = read(&path, &fs).and_then(|start| {
            if several {
                let file = fs.open(&path, &FsOpenOptions::new().read(true))?;
                let buf = &mut alloc::vec![0; DIGEST_CHUNK];
                let got = digest_from(&*file, start, buf, |_| Ok(()))?;
                if got != expected && once_punched(&path, &fs)? != Some(expected) {
                    return Err(Error::ChecksumMismatch { got, expected });
                }
            }
            Ok(())
        });
        match outcome {
            Ok(()) => return Ok(None),
            Err(e) => {
                let cause = graded_as_damage(e)?;
                first.get_or_insert(((path, fs), cause));
            }
        }
    }
    Ok(first)
}

/// The first of `replacements`, those a repair left for `table`, that the
/// manifest names: an open puts it in the table's place before it reads any.
fn committed_replacement(
    config: &Config,
    table: &RecoveredTable,
    bound: Option<&UserKey>,
    replacements: Vec<Place>,
) -> crate::Result<Option<Place>> {
    for (path, fs) in replacements {
        match crate::repair::repair_tmp_is_published(
            config,
            &fs,
            &path,
            table.id,
            table.checksum,
            bound,
        ) {
            Ok(true) => return Ok(Some((path, fs))),
            Err(e) if e.is_environmental() => return Err(e),
            // An abandoned build, or damaged like the table beside it: the
            // open is left with that one.
            Ok(false) | Err(_) => {}
        }
    }
    Ok(None)
}

/// `config` with the dictionaries the tree stores, against which a table or a
/// blob file resolves the one it records.
#[cfg_attr(
    not(zstd_any),
    expect(
        clippy::unnecessary_wraps,
        reason = "only a zstd build reads dictionaries"
    )
)]
fn with_own_dictionaries(config: &Config) -> crate::Result<Config> {
    #[cfg_attr(
        not(zstd_any),
        expect(unused_mut, reason = "assigned only by a zstd build")
    )]
    let mut config = config.clone();
    #[cfg(zstd_any)]
    config.install_own_zstd_dictionaries()?;
    Ok(config)
}

/// [`Config::restore_file`].
pub(crate) fn restore_in_folder(
    config: &Config,
    file: TreeFile,
    copy: &Path,
) -> crate::Result<bool> {
    let _lock =
        crate::config::acquire_directory_lock(&*config.fs, &config.path, config.directory_lock)?;
    let recovery = read_manifest(config)?;
    match file {
        TreeFile::Table(id) => {
            let (level, record) = recorded_tables(&recovery)
                .find(|(_, table)| table.id == id)
                .ok_or(Error::FileNotInTree(file))?;
            let bound = recovery.restrictions.get(&id);
            // Only a cut table's index has to be read.
            let own;
            let config = if bound.is_some() {
                own = with_own_dictionaries(config)?;
                &own
            } else {
                config
            };

            let (folder, folder_fs) = config.tables_folder_for_level(level);
            let places = FilesById::tables(config)?.take(id, &folder, &folder_fs);
            let mut targets = Vec::with_capacity(places.len());
            for (path, fs) in &places {
                targets.push(Target {
                    config,
                    file,
                    path,
                    fs,
                    expected: table_digest(config, &**fs, path, id, record.checksum)?,
                    covered: Covered::FromKey(id, bound),
                    sync_mode: config.sync_mode,
                });
            }
            restore_closed(&targets, copy)
        }
        TreeFile::BlobFile(id) => {
            let (_, expected) = *recovery
                .blob_file_ids
                .iter()
                .find(|(blob, _)| *blob == id)
                .ok_or(Error::FileNotInTree(file))?;
            let start = recovery.blob_restrictions.get(&id).copied().unwrap_or(0);
            let folder = config.path.join(BLOBS_FOLDER);
            let places = FilesById::blob_files(config)?.take(id, &folder, &config.fs);
            let targets: Vec<_> = places
                .iter()
                .map(|(path, fs)| Target {
                    config,
                    file,
                    path,
                    fs,
                    expected,
                    covered: Covered::FromByte(start),
                    sync_mode: config.sync_mode,
                })
                .collect();
            restore_closed(&targets, copy)
        }
    }
}

/// Restores the first of `targets`, the places the file lies at, unless one
/// of them is intact: an open tells the files of one id apart by their digest.
fn restore_closed(targets: &[Target<'_>], copy: &Path) -> crate::Result<bool> {
    for target in targets {
        if target.is_intact()? {
            target.refuse_excised(target.path)?;
            target.sync_folder()?;
            return Ok(false);
        }
    }
    targets.first().map_or(Ok(false), |target| {
        let staged = target.stage(copy)?;
        target.publish(&staged)?;
        target.sync_folder()?;
        Ok(true)
    })
}

/// [`Config::unreadable_files`].
pub(crate) fn unreadable_files(config: &Config) -> crate::Result<Vec<UnreadableFile>> {
    let _lock =
        crate::config::acquire_directory_lock(&*config.fs, &config.path, config.directory_lock)?;
    let recovery = read_manifest(config)?;
    let config = &with_own_dictionaries(config)?;
    let mut unreadable = Vec::new();

    let mut tables = FilesById::tables(config)?;
    let mut replacements = FilesById::table_replacements(config)?;
    for (level, table) in recorded_tables(&recovery) {
        let (folder, fs) = config.tables_folder_for_level(level);
        let bound = recovery.restrictions.get(&table.id);
        let left = replacements.0.remove(&table.id).unwrap_or_default();
        let places = match committed_replacement(config, table, bound, left)? {
            Some(replacement) => alloc::vec![replacement],
            None => tables.take(table.id, &folder, &fs),
        };
        let several = places.len() > 1;
        // What an open reads of a table: its end, with the filter and index
        // it pins at this level, and of a cut one the index up to the cut.
        let read = |path: &Path, fs: &Arc<dyn Fs>| {
            let mut params = table_params(config, fs, path, table.id);
            params.pin_filter = config.filter_block_pinning_policy.get(level.into());
            params.pin_index = config.index_block_pinning_policy.get(level.into());
            let opened = Table::recover(params)?;
            match bound.map_or(Ok(0), |bound| opened.punch_offset_for(bound)) {
                // The open needs the cut to tell several files apart. Of a
                // single one it only reclaims the prefix by it, and goes on
                // without.
                Err(e) if !several && !e.is_environmental() => Ok(0),
                start => start,
            }
        };
        let once_punched = |path: &Path, fs: &Arc<dyn Fs>| {
            let Some(bound) = bound else {
                return Ok(None);
            };
            Table::recover(table_params(config, fs, path, table.id))?.checksum_once_punched(bound)
        };
        let failure = first_unreadable(places, table.checksum, read, once_punched)?;
        if let Some(((path, fs), cause)) = failure {
            unreadable.push(UnreadableFile {
                file: TreeFile::Table(table.id),
                expected: table_digest(config, &*fs, &path, table.id, table.checksum)?,
                path,
                cause,
            });
        }
    }

    let folder = config.path.join(BLOBS_FOLDER);
    let mut blob_files = FilesById::blob_files(config)?;
    #[cfg(zstd_any)]
    let dictionaries = config.current_zstd_dictionaries();
    for &(id, expected) in &recovery.blob_file_ids {
        let places = blob_files.take(id, &folder, &config.fs);
        let start = recovery.blob_restrictions.get(&id).copied().unwrap_or(0);
        let read = |path: &Path, fs: &Arc<dyn Fs>| {
            let file = fs.open(path, &FsOpenOptions::new().read(true))?;
            #[cfg_attr(
                not(zstd_any),
                expect(unused_variables, reason = "no dictionary without zstd")
            )]
            let (meta, _, own_dictionary) = crate::vlog::read_blob_tail(&*file, id)?;
            // One the tree does not hold is no damage of the file, and ends
            // the call as it ends the open.
            #[cfg(zstd_any)]
            if own_dictionary.is_none() {
                dictionaries.for_compression(meta.compression)?;
            }
            Ok(start)
        };
        let once_punched = |path: &Path, fs: &Arc<dyn Fs>| {
            crate::vlog::recover_blob_file_from(
                path,
                id,
                expected,
                0,
                fs,
                start,
                #[cfg(zstd_any)]
                &dictionaries,
            )?
            .checksum_once_punched()
        };
        let failure = first_unreadable(places, expected, read, once_punched)?;
        if let Some(((path, _), cause)) = failure {
            unreadable.push(UnreadableFile {
                file: TreeFile::BlobFile(id),
                path,
                expected,
                cause,
            });
        }
    }
    Ok(unreadable)
}

#[cfg(test)]
mod tests;
