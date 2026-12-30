// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Puts one damaged or missing file of a tree back from an intact copy.
//!
//! The content is the one the manifest already records, so no version, sequence
//! number or retention floor changes, and the cost is that of the one file:
//! the copy is read once, hashed while it is written beside the live file, and
//! renamed over it only when its digest is the recorded one.

use crate::file::{BLOBS_FOLDER, RESTORE_MARKER_FILE};
use crate::fs::{Fs, FsFile, FsOpenOptions, SyncMode};
use crate::table::Table;
use crate::version::recovery::{RecoveredTable, Recovery};
use crate::vlog::BlobFileId;
use crate::{AbstractTree, Checksum, Config, Error, TableId, UserKey};
use alloc::sync::Arc;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};

/// Names one file of a tree: tables and blob files number theirs separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TreeFile {
    /// The table with this id, `tables/{id}`.
    Table(TableId),
    /// The blob file with this id, `blobs/{id}`.
    BlobFile(BlobFileId),
}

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

/// Bytes moved per read and write of a copy.
const COPY_CHUNK: usize = 1 << 20;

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
        match open_table(self.config, fs, path, id).and_then(|t| t.punch_offset_for(bound)) {
            Ok(offset) => Ok(offset),
            Err(e) => graded_as_damage(e).map(|_| 0),
        }
    }

    /// Whether the live file already holds the recorded content.
    fn is_intact(&self) -> crate::Result<bool> {
        let digest = self.covered_from(self.fs, self.path).and_then(|start| {
            crate::file::checksum_from_with_overrides(&**self.fs, self.path, start, &[])
        });
        match digest {
            Ok(digest) => Ok(digest == self.expected.into_u128()),
            Err(e) => graded_as_damage(e).map(|_| false),
        }
    }

    /// Writes `copy` beside the live file and syncs it, once its digest is
    /// the recorded one. Returns the path it lies at.
    fn stage(&self, copy: &Path) -> crate::Result<PathBuf> {
        let source = self
            .config
            .fs
            .open(copy, &FsOpenOptions::new().read(true))?;
        let start = self.covered_from(&self.config.fs, copy)?;
        let (staged, mut out) = crate::file::create_replacement(&**self.fs, self.path)?;
        let written = self.write_verified(&*source, start, &mut *out);
        drop(out);
        if let Err(e) = written {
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
        let mut buf = alloc::vec![0u8; COPY_CHUNK];
        if start > 0 {
            // The full size first: what is not written below stays a hole.
            out.set_len(source.metadata()?.len)?;
            self.write_uncovered(source, start, out, &mut buf)?;
        }

        let mut hasher = crate::xxh3::Hasher::new();
        let mut offset = start;
        out.seek(SeekFrom::Start(offset))?;
        loop {
            let read = source.read_at(&mut buf, offset)?;
            let Some(chunk) = buf.get(..read).filter(|chunk| !chunk.is_empty()) else {
                break;
            };
            hasher.update(chunk);
            out.write_all(chunk)?;
            offset += read as u64;
        }

        let got = Checksum::from_raw(hasher.digest128());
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
    /// file's where that reads, and the copy's where it does not.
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
            let Some(chunk) = buf.get_mut(..want) else {
                break;
            };
            let from_live = live
                .as_ref()
                .is_some_and(|live| matches!(live.read_at(chunk, offset), Ok(n) if n == want));
            if !from_live && source.read_at(chunk, offset)? != want {
                return Err(Error::from(crate::io::Error::from(
                    crate::io::ErrorKind::UnexpectedEof,
                )));
            }
            if chunk.iter().any(|&b| b != 0) {
                out.seek(SeekFrom::Start(offset))?;
                out.write_all(chunk)?;
            }
            offset += want as u64;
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

/// Opens the table at `path` apart from any tree: its reads go to a cache of
/// its own, so blocks of an unverified copy reach no other reader.
fn open_table(config: &Config, fs: &Arc<dyn Fs>, path: &Path, id: TableId) -> crate::Result<Table> {
    let mut params = crate::repair::repair_recover_params(
        config,
        path.to_path_buf(),
        Checksum::from_raw(0),
        id,
        Arc::clone(fs),
        None,
    );
    params.cache = Arc::new(crate::Cache::with_capacity_bytes(0));
    Table::recover(params)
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
            )
        }
        TreeFile::BlobFile(id) => {
            let blob = tree
                .current_version()
                .blob_files
                .get(id)
                .cloned()
                .ok_or(Error::FileNotInTree(file))?;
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
            )
        }
    }
}

/// Restores a file an open tree reads through `accessor`, `evict` closing the
/// descriptors cached for it.
fn restore_live(
    target: &Target<'_>,
    copy: &Path,
    accessor: &crate::file_accessor::FileAccessor,
    pause: Option<&crate::deletion_pause::DeletionPause>,
    evict: impl Fn(),
) -> crate::Result<bool> {
    if target.is_intact()? {
        // The path may have been repaired from outside while a descriptor of
        // the file before it stayed cached.
        evict();
        target.sync_folder()?;
        return Ok(false);
    }
    if !accessor.can_retarget() {
        return Err(Error::DescriptorPinned(target.file));
    }
    let staged = target.stage(copy)?;
    {
        // A checkpoint links its files with no rename among them.
        let _window = pause.map(|pause| pause.enter_mutation_window());
        target.publish(&staged)?;
        // Before the sync, whose failure must not leave reads on the old file.
        evict();
    }
    target.sync_folder()?;
    Ok(true)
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

/// The files bearing table `id`, that of the folder its `level` writes to
/// first; that path alone when there is none.
fn table_paths(
    config: &Config,
    level: u8,
    id: TableId,
) -> crate::Result<Vec<(PathBuf, Arc<dyn Fs>)>> {
    let name = id.to_string();
    let (home, home_fs) = config.tables_folder_for_level(level);
    let mut found = Vec::new();
    for (folder, fs) in config.all_tables_folders() {
        let path = folder.join(&name);
        if fs.exists(&path)? {
            // A config that names one folder for several levels lists it once.
            let at = if folder == home { 0 } else { found.len() };
            found.insert(at, (path, fs));
        }
    }
    if found.is_empty() {
        found.push((home.join(name), home_fs));
    }
    Ok(found)
}

/// `config` with the dictionaries the tree stores, against which a table
/// resolves the one it records.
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

            let paths = table_paths(config, level, id)?;
            let mut targets = Vec::with_capacity(paths.len());
            for (path, fs) in &paths {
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
            let path = config.path.join(BLOBS_FOLDER).join(id.to_string());
            let start = recovery.blob_restrictions.get(&id).copied().unwrap_or(0);
            let target = Target {
                config,
                file,
                path: &path,
                fs: &config.fs,
                expected,
                covered: Covered::FromByte(start),
                sync_mode: config.sync_mode,
            };
            restore_closed(core::slice::from_ref(&target), copy)
        }
    }
}

/// Restores the first of `targets`, the places the file lies at, unless one
/// of them is intact: an open tells the files of one id apart by their digest.
fn restore_closed(targets: &[Target<'_>], copy: &Path) -> crate::Result<bool> {
    for target in targets {
        if target.is_intact()? {
            target.sync_folder()?;
            return Ok(false);
        }
    }
    let Some(target) = targets.first() else {
        return Ok(false);
    };
    let staged = target.stage(copy)?;
    target.publish(&staged)?;
    target.sync_folder()?;
    Ok(true)
}

/// [`Config::unreadable_files`].
pub(crate) fn unreadable_files(config: &Config) -> crate::Result<Vec<UnreadableFile>> {
    let _lock =
        crate::config::acquire_directory_lock(&*config.fs, &config.path, config.directory_lock)?;
    let recovery = read_manifest(config)?;
    let config = &with_own_dictionaries(config)?;
    let mut unreadable = Vec::new();

    for (level, table) in recorded_tables(&recovery) {
        let bound = recovery.restrictions.get(&table.id);
        let mut first_failure = None;
        let mut readable = false;
        for (path, fs) in table_paths(config, level, table.id)? {
            // What an open reads of a table: its end, and of a cut one the
            // index up to the cut.
            let opened = open_table(config, &fs, &path, table.id).and_then(|opened| match bound {
                Some(bound) => opened.punch_offset_for(bound).map(|_| ()),
                None => Ok(()),
            });
            match opened {
                Ok(()) => {
                    readable = true;
                    break;
                }
                Err(e) => {
                    let cause = graded_as_damage(e)?;
                    first_failure.get_or_insert((path, fs, cause));
                }
            }
        }
        if let Some((path, fs, cause)) = first_failure.filter(|_| !readable) {
            unreadable.push(UnreadableFile {
                file: TreeFile::Table(table.id),
                expected: table_digest(config, &*fs, &path, table.id, table.checksum)?,
                path,
                cause,
            });
        }
    }

    for &(id, expected) in &recovery.blob_file_ids {
        let path = config.path.join(BLOBS_FOLDER).join(id.to_string());
        let read = config
            .fs
            .open(&path, &FsOpenOptions::new().read(true))
            .map_err(Error::from)
            .and_then(|file| crate::vlog::read_blob_tail(&*file, id).map(|_| ()));
        if let Err(e) = read {
            unreadable.push(UnreadableFile {
                file: TreeFile::BlobFile(id),
                path,
                expected,
                cause: graded_as_damage(e)?,
            });
        }
    }
    Ok(unreadable)
}

#[cfg(test)]
mod tests;
