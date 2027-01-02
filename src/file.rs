// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

#[cfg(not(feature = "std"))]
use crate::io::Write;
use crate::path::Path;
use crate::{
    Slice,
    fs::{Fs, FsFile, ReadBuf, SyncMode},
    slice::UnfilledSlice,
};
use alloc::sync::Arc;
#[cfg(feature = "std")]
use std::io::Write;

// The trailing byte is bumped on every wire-format break of the block
// header. Pre-V5 readers see `4` and reject the header immediately
// (InvalidHeader) without trying to parse fields that have moved or
// changed size. V5 used `3`. The manifest format-version gate is the
// primary protection against version skew; this is the secondary
// defense at the block layer.
pub const MAGIC_BYTES: [u8; 4] = [b'L', b'S', b'M', 4];

pub const TABLES_FOLDER: &str = "tables";
pub const BLOBS_FOLDER: &str = "blobs";
/// Compression dictionaries the tree owns, one file per dictionary id.
///
/// The bytes live here rather than in the manifest because the manifest is
/// rewritten on every rotation while a dictionary is both large (order 100 KiB)
/// and immutable once written; and rather than in each SST because every table
/// compressed against one would then carry its own copy.
pub const DICTS_FOLDER: &str = "dicts";

/// Marks a tree folder whose restore has not finished.
///
/// It lies there from before a restore publishes the manifest until the
/// restored memtable contents are durable: an ordinary open refuses the folder
/// while it is there, and a new restore of the folder finishes the job.
pub const RESTORE_MARKER_FILE: &str = "restoring";

/// Suffix of a table replacement a manifest repair has not published yet.
///
/// A repair builds the replacement under this name until the manifest that
/// adopts it is durable. Recognized here rather than in `repair` so an open
/// without that (std-only) module still classifies the name instead of failing
/// on it.
pub const REPAIR_TMP_SUFFIX: &str = ".repair-tmp";

/// Suffix of a table set aside by an open: one of a synced flush that never
/// returned and does not read whole. The engine reads it as no table of its
/// own, so no sweep removes it.
pub(crate) const TORN_FLUSH_SUFFIX: &str = ".torn-flush";

/// The table id a `{id}.repair-tmp` name claims, or `None` for any other name.
///
/// Only the EXACT shape is owned recovery state. A foreign name that merely
/// contains the suffix (an operator's `5.repair-tmp.backup`) is not a temp and
/// must never be swept or swapped as one.
#[must_use]
pub fn table_id_from_repair_tmp_name(file_name: &str) -> Option<crate::TableId> {
    file_name
        .strip_suffix(REPAIR_TMP_SUFFIX)
        .and_then(|id| id.parse::<crate::TableId>().ok())
}

/// The id `digits` spells in the form the engine writes ids into names.
///
/// Decimal, with no sign and no leading zero. Any other spelling names a file
/// the engine never made; taking it for an id would make a lookup by that id
/// open another name than the one listed.
#[must_use]
pub fn canonical_id(digits: &str) -> Option<u64> {
    let canonical = !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && (digits == "0" || !digits.starts_with('0'));
    if canonical { digits.parse().ok() } else { None }
}

/// Suffix of a manifest repair's in-progress blob salvage copy.
pub const BLOB_SALVAGE_TMP_SUFFIX: &str = ".salvage-tmp";

/// What a directory entry in a `blobs/` folder IS: the blob half of the naming
/// grammar, exactly as [`TableDirEntry`] is the table half.
///
/// The engine walks its directories by the shapes IT names. Anything else is
/// [`Foreign`](Self::Foreign): not engine state, so never read, never deleted,
/// and never a reason to refuse the store. A scanner that instead enumerated
/// the foreign names it tolerates would be chasing an unbounded, per-platform
/// set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobDirEntry {
    /// `{id}`: a blob (value-log) file.
    Blob(crate::vlog::BlobFileId),
    /// `{id}.salvage-tmp`: a repair's in-progress salvage copy, or
    /// `{id}.healtmp-{n}`: a replacement of the file not yet in its place.
    /// Each is published by an atomic rename, so a survivor is from a crash
    /// and is never referenced by any manifest. Disposable.
    SalvageTmp(crate::vlog::BlobFileId),
    /// None of the shapes the engine owns.
    Foreign,
}

impl BlobDirEntry {
    /// Classifies a file name in a `blobs/` folder.
    ///
    /// Ownership is exact-shape: the id must parse as a number, so a foreign
    /// name that merely ends in an owned suffix (an operator's
    /// `notes.salvage-tmp`) is [`Foreign`](Self::Foreign).
    #[must_use]
    pub fn classify(file_name: &str) -> Self {
        let owned_id = |rest: &str, make: fn(crate::vlog::BlobFileId) -> Self| {
            rest.parse::<crate::vlog::BlobFileId>()
                .map_or(Self::Foreign, make)
        };
        if let Some(rest) = file_name.strip_suffix(BLOB_SALVAGE_TMP_SUFFIX) {
            return owned_id(rest, Self::SalvageTmp);
        }
        if let Some((id, seq)) = file_name.split_once(HEAL_TMP_INFIX) {
            // Both halves in the spelling the engine writes: anything else is
            // an operator's file.
            return match (canonical_id(id), canonical_id(seq)) {
                (Some(id), Some(_)) => Self::SalvageTmp(id),
                _ => Self::Foreign,
            };
        }
        owned_id(file_name, Self::Blob)
    }
}

/// What joins a file's id and a sequence number in the name of a replacement
/// of the file that is not in its place yet.
pub(crate) const HEAL_TMP_INFIX: &str = ".healtmp-";

/// Creates the file a replacement of `live`, the file of `id`, is built in:
/// `{id}.healtmp-{n}` beside it, which an open sweeps when a crash leaves it
/// behind.
///
/// `n` is the first of the process's sequence no file bears, so replacements
/// built at once, and one a crash left, never share a file. The id is spelled
/// anew: `live` may bear it as `07`, which an open takes for a blob file and
/// not for the owner of a temporary one.
///
/// # Errors
///
/// Propagates the failure to create the file.
#[cfg(feature = "std")]
pub(crate) fn create_replacement(
    fs: &dyn Fs,
    live: &Path,
    id: u64,
) -> crate::io::Result<(crate::path::PathBuf, alloc::boxed::Box<dyn FsFile>)> {
    use portable_atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    loop {
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = live.with_file_name(alloc::format!("{id}{HEAL_TMP_INFIX}{seq}"));
        let options = crate::fs::FsOpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .write_origin(crate::fs::WriteOrigin::Repair);
        match fs.open(&path, &options) {
            Ok(file) => return Ok((path, file)),
            Err(e) if e.kind() == crate::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
}

/// Identity of a compression dictionary: the same 32 bits every SST already
/// records in its `CompressionType::ZstdDict { dict_id, .. }`.
///
/// Declared here, unconditionally, because the DIRECTORY GRAMMAR must not
/// depend on the build's compression features: a tree written by a zstd build
/// and opened by one without it still has to recognise `dicts/` as engine
/// state rather than sweep it as foreign.
pub type DictId = u32;

/// Suffix of a dictionary file that has been written but not yet published by
/// the atomic rename. A survivor is from a crashed registration, referenced by
/// no version. Disposable.
pub const DICT_TMP_SUFFIX: &str = ".tmp";

/// Suffix a repair gives a dictionary file whose bytes no longer hash to its name.
///
/// Deliberately NOT one of the shapes [`DictDirEntry`] owns: it classifies as
/// [`DictDirEntry::Foreign`], so no open reads it and no sweep removes it, and
/// the damaged bytes stay where an operator can find them.
pub const DICT_DAMAGED_SUFFIX: &str = ".damaged";

/// What a directory entry in a `dicts/` folder IS: the dictionary half of the
/// naming grammar, exactly as [`BlobDirEntry`] is the blob half.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DictDirEntry {
    /// `{id}`: a compression dictionary's bytes.
    Dict(DictId),
    /// `{id}.tmp`: an unpublished registration. Disposable.
    Tmp(DictId),
    /// None of the shapes the engine owns.
    Foreign,
}

impl DictDirEntry {
    /// Classifies a file name in a `dicts/` folder.
    ///
    /// Exact-shape ownership, as everywhere else in this grammar: the id must
    /// parse, so an operator's `notes.tmp` beside the dictionaries is
    /// [`Foreign`](Self::Foreign) and is never swept.
    ///
    /// The spelling must be CANONICAL, not merely parseable. Rust's integer
    /// parser accepts `+1`, `01` and `00`, none of which this engine ever
    /// writes — so accepting them would sweep an operator's `01.tmp` as an
    /// engine temp, and would hand `01` to a reader as id 1, which then opens
    /// the entirely different file `dicts/1`.
    #[must_use]
    pub fn classify(file_name: &str) -> Self {
        let owned_id = |rest: &str, make: fn(DictId) -> Self| {
            canonical_id(rest)
                .and_then(|id| DictId::try_from(id).ok())
                .map_or(Self::Foreign, make)
        };
        if let Some(rest) = file_name.strip_suffix(DICT_TMP_SUFFIX) {
            return owned_id(rest, Self::Tmp);
        }
        owned_id(file_name, Self::Dict)
    }
}

/// What a directory entry in a `tables/` folder IS — the one grammar every
/// scanner classifies names against.
///
/// Both `Tree::open`'s recovery sweep and manifest repair's table scan walk the
/// same directory and must agree on which names the engine OWNS: a kind added to
/// one scanner but not the other is a file one path deletes while the other
/// depends on it. The grammar therefore lives here, once; what each scanner DOES
/// with a kind (sweep, preserve, adopt, reject) stays its own policy.
///
/// Ownership is exact-shape: every id (and the healtmp sequence) must parse as a
/// number, so a foreign name that merely contains a suffix (an operator's
/// `5.heal-attest.backup`) classifies as [`Self::Foreign`] and is never treated
/// as engine state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableDirEntry {
    /// `{id}` — a table file.
    Table(crate::TableId),
    /// `{id}.heal-attest` — an in-place heal corrected `{id}` but its manifest
    /// digest refresh may not have landed; the next scrub reconciles through it.
    HealAttest(crate::TableId),
    /// `{id}.heal-attest.tmp` — a crashed attestation publish (written + synced
    /// for an atomic rename that never ran). Disposable.
    HealAttestTmp(crate::TableId),
    /// `{id}.healtmp-{n}` — an in-place heal's detach copy, renamed over the
    /// live path on success. A survivor is never referenced. Disposable.
    HealTmp(crate::TableId),
    /// `{id}.restrict-bound` — the exact tight-space restriction bound of a
    /// hole-punched `{id}`, read by manifest repair.
    RestrictBound(crate::TableId),
    /// `{id}.restrict-bound.tmp` — a crashed bound publish. Disposable.
    RestrictBoundTmp(crate::TableId),
    /// `{id}.repair-tmp` — a repair's unpublished replacement for `{id}`; see
    /// [`REPAIR_TMP_SUFFIX`].
    RepairTmp(crate::TableId),
    /// `{id}.repair-tmp.restrict-bound` (or its `.tmp`) — the restriction
    /// sidecar a restricted salvage wrote beside its replacement. Its fate
    /// follows the temp's: a committed swap renames it into place, an
    /// abandoned build's companion is disposable.
    RepairTmpCompanion(crate::TableId),
    /// `{run}.replaced-{bound}`: the mark the install of the replacing
    /// ingestion `{run}` left, with the recency it gave its tables. A repair
    /// without a manifest reads the install from it.
    ReplaceMark(crate::TableId, crate::TableId),
    /// None of the shapes the engine owns.
    Foreign,
}

/// What joins a replacing ingestion's id and the bound in the name of its
/// replace mark.
pub(crate) const REPLACE_MARK_INFIX: &str = ".replaced-";

impl TableDirEntry {
    /// Classifies a file name in a `tables/` folder.
    ///
    /// Longer suffixes are matched before their prefixes (`.heal-attest.tmp`
    /// before `.heal-attest`, `.restrict-bound.tmp` before `.restrict-bound`),
    /// so a temp can never classify as its live sidecar.
    #[must_use]
    pub fn classify(file_name: &str) -> Self {
        let owned_id = |rest: &str, make: fn(crate::TableId) -> Self| {
            rest.parse::<crate::TableId>().map_or(Self::Foreign, make)
        };
        if let Some(rest) = file_name.strip_suffix(".heal-attest.tmp") {
            return owned_id(rest, Self::HealAttestTmp);
        }
        if let Some(rest) = file_name.strip_suffix(".heal-attest") {
            return owned_id(rest, Self::HealAttest);
        }
        if let Some((id, seq)) = file_name.split_once(HEAL_TMP_INFIX) {
            // BOTH halves must parse: `5.healtmp-backup` is not owned.
            if seq.parse::<u64>().is_ok() {
                return owned_id(id, Self::HealTmp);
            }
            return Self::Foreign;
        }
        if let Some(rest) = file_name.strip_suffix(".restrict-bound.tmp") {
            if let Some(temp_owner) = rest.strip_suffix(REPAIR_TMP_SUFFIX) {
                return owned_id(temp_owner, Self::RepairTmpCompanion);
            }
            return owned_id(rest, Self::RestrictBoundTmp);
        }
        if let Some(rest) = file_name.strip_suffix(".restrict-bound") {
            if let Some(temp_owner) = rest.strip_suffix(REPAIR_TMP_SUFFIX) {
                return owned_id(temp_owner, Self::RepairTmpCompanion);
            }
            return owned_id(rest, Self::RestrictBound);
        }
        if let Some(rest) = file_name.strip_suffix(REPAIR_TMP_SUFFIX) {
            return owned_id(rest, Self::RepairTmp);
        }
        if let Some((run, bound)) = file_name.split_once(REPLACE_MARK_INFIX) {
            // BOTH halves must parse, in the spelling the engine writes:
            // `5.replaced-backup` and `05.replaced-7` are not owned.
            return match (canonical_id(run), canonical_id(bound)) {
                (Some(run), Some(bound)) => Self::ReplaceMark(run, bound),
                _ => Self::Foreign,
            };
        }
        file_name
            .parse::<crate::TableId>()
            .map_or(Self::Foreign, Self::Table)
    }
}

/// Names one file of a tree: tables and blob files number theirs separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TreeFile {
    /// The table with this id, `tables/{id}`.
    Table(crate::TableId),
    /// The blob file with this id, `blobs/{id}`.
    BlobFile(crate::vlog::BlobFileId),
}

/// Bytes read at once when a whole file is digested.
pub(crate) const DIGEST_CHUNK: usize = 1 << 20;

/// The digest of `file` from byte `start` on, each chunk read into `buf`
/// handed to `sink` as well.
///
/// # Errors
///
/// Propagates a failed read and the failures of `sink`.
pub(crate) fn digest_from(
    file: &dyn FsFile,
    start: u64,
    buf: &mut [u8],
    mut sink: impl FnMut(&[u8]) -> crate::Result<()>,
) -> crate::Result<crate::Checksum> {
    let mut hasher = crate::xxh3::Hasher::new();
    let mut offset = start;
    loop {
        let read = file.read_at(buf, offset)?;
        let Some(chunk) = buf.get(..read).filter(|chunk| !chunk.is_empty()) else {
            return Ok(crate::Checksum::from_raw(hasher.digest128()));
        };
        hasher.update(chunk);
        sink(chunk)?;
        offset += read as u64;
    }
}

/// The bytes `path` occupies for accounting: its length MINUS the holes
/// punched out of it.
///
/// A tight-space compaction punches the consumed prefix out of its input, which
/// leaves `len` reporting the original size while those blocks are gone from
/// the device; charging the length would keep the freed bytes on the quota
/// forever. The allocation is the lower of the two only when a hole exists:
/// a normal file's allocation is ROUNDED UP to a block, and adopting that would
/// inflate every file in the tree by up to a block for no gain. So take the
/// smaller, which is the length for an intact file and the live extents for a
/// punched one. A backend that cannot report allocation answers `None` (it also
/// never punches), where the length is exact.
///
/// Every accounting surface measures through this one rule: `storage_stats` and
/// the checkpoint totals are asserted equal, so a second spelling of "how big is
/// this file" is a divergence waiting to happen.
///
/// # Errors
///
/// Propagates the stat failures of `path`.
pub(crate) fn on_disk_bytes(fs: &dyn Fs, path: &Path) -> crate::io::Result<u64> {
    let len = fs.metadata(path)?.len;
    Ok(match fs.allocated_size(path)? {
        Some(allocated) => allocated.min(len),
        None => len,
    })
}

/// Streams `path` from byte `start` to end through XXH3-128, splicing
/// `overrides` over the bytes on disk as it goes.
///
/// `start == 0` with no overrides reproduces the whole-file digest a normal
/// write accumulates; a non-zero `start` digests only the LIVE SUFFIX of a
/// hole-punched file, which is what the manifest records for a restricted SST
/// or a punched blob. Each override replaces the bytes at its offset, so a
/// caller can predict the digest a pending in-place repair would produce
/// without writing it first.
///
/// Lives here rather than beside the repair that grew it: the blob open path
/// needs the same digest to tell two directory entries of one id apart, and
/// that path compiles without `std`.
///
/// # Errors
///
/// Propagates the open / read failures of `path`.
pub(crate) fn checksum_from_with_overrides(
    fs: &dyn Fs,
    path: &Path,
    start: u64,
    overrides: &[(u64, alloc::vec::Vec<u8>)],
) -> crate::Result<u128> {
    checksum_spliced(fs, path, start, |chunk_start, chunk| {
        splice_overrides(chunk_start, chunk, overrides);
    })
}

/// Puts what `overrides` hold for the chunk at `chunk_start` in it. They are
/// few (one per corrupt block), so scanning them per chunk is negligible.
fn splice_overrides(chunk_start: u64, chunk: &mut [u8], overrides: &[(u64, alloc::vec::Vec<u8>)]) {
    for (off, bytes) in overrides {
        let extent = (*off, bytes.len() as u64);
        if let Some((dst, src)) = overlap(chunk_start, chunk.len(), extent)
            && let (Some(dst), Some(src)) = (chunk.get_mut(dst), bytes.get(src))
        {
            dst.copy_from_slice(src);
        }
    }
}

/// The digest [`checksum_from_with_overrides`] takes once every extent of
/// `zeroed`, an offset and a length each, reads as zeros as well. No override
/// lies in one.
///
/// # Errors
///
/// Propagates the open / read failures of `path`.
pub(crate) fn checksum_from_with_zeroed(
    fs: &dyn Fs,
    path: &Path,
    start: u64,
    overrides: &[(u64, alloc::vec::Vec<u8>)],
    zeroed: &[(u64, u64)],
) -> crate::Result<u128> {
    checksum_spliced(fs, path, start, |chunk_start, chunk| {
        splice_overrides(chunk_start, chunk, overrides);
        for &extent in zeroed {
            if let Some((dst, _)) = overlap(chunk_start, chunk.len(), extent)
                && let Some(dst) = chunk.get_mut(dst)
            {
                dst.fill(0);
            }
        }
    })
}

/// The bytes the chunk of `chunk_len` bytes at `chunk_start` shares with the
/// extent at `offset` of `len` bytes, counted within the chunk and within the
/// extent. `None` when they share none.
fn overlap(
    chunk_start: u64,
    chunk_len: usize,
    (offset, len): (u64, u64),
) -> Option<(core::ops::Range<usize>, core::ops::Range<usize>)> {
    let lo = offset.max(chunk_start);
    let hi = (offset + len).min(chunk_start + chunk_len as u64);
    if lo >= hi {
        return None;
    }
    // `chunk_start <= lo < hi <= chunk end` and `offset <= lo < hi`, so no
    // difference is negative; one past `usize` is of an extent no buffer holds.
    let within = |base: u64| {
        let lo = usize::try_from(lo - base).ok()?;
        Some(lo..usize::try_from(hi - base).ok()?)
    };
    Some((within(chunk_start)?, within(offset)?))
}

/// Streams `path` from byte `start` to its end through XXH3-128, each chunk
/// handed to `splice` with its file offset before it is hashed.
fn checksum_spliced(
    fs: &dyn Fs,
    path: &Path,
    start: u64,
    mut splice: impl FnMut(u64, &mut [u8]),
) -> crate::Result<u128> {
    // `FsFile` inherits whichever `Read`/`Seek` the build has: std's under the
    // `std` feature, the crate's own under `no_std`.
    #[cfg(not(feature = "std"))]
    use crate::io::{Read, Seek, SeekFrom};
    #[cfg(feature = "std")]
    use std::io::{Read, Seek, SeekFrom};

    let mut file = fs.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
    // Seek + sequential read: keeps the `start == 0` read pattern identical to
    // the plain whole-file digest, so a restricted file is not read through a
    // different access pattern than an unrestricted one.
    if start != 0 {
        file.seek(SeekFrom::Start(start))?;
    }
    let mut hasher = crate::xxh3::Hasher::new();
    let mut buf = alloc::vec![0u8; 256 * 1024];
    let mut chunk_start = start;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break; // EOF
        }
        let Some(chunk) = buf.get_mut(..n) else { break };
        splice(chunk_start, chunk);
        hasher.update(&*chunk);
        chunk_start += n as u64;
    }
    Ok(hasher.digest128())
}

/// Reads bytes from a file at the given offset without changing the cursor.
///
/// Uses [`FsFile::read_at`] (equivalent to `pread(2)`) so multiple threads
/// can call this concurrently on the same file handle.
pub fn read_exact(file: &dyn FsFile, offset: u64, size: usize) -> crate::io::Result<Slice> {
    read_exact_paced(file, offset, size, None)
}

/// [`read_exact`] of a separated value, into memory made for one
/// ([`UnfilledSlice::for_value`]).
pub(crate) fn read_exact_value(
    file: &dyn FsFile,
    offset: u64,
    size: usize,
) -> crate::io::Result<Slice> {
    read_exact_into(UnfilledSlice::for_value(size), file, offset, size, None)
}

/// The fewest bytes a cold read is issued in parts for: below it the threads
/// cost what the parts save.
#[cfg(feature = "std")]
pub(crate) const SPLIT_MIN: usize = 1 << 20;

/// The most parts a cold read is issued in: the count its gain was measured at.
pub(crate) const SPLIT_PARTS_MAX: usize = 4;

/// Whether the page cache holds nothing of `file` at `offset`, where the
/// backend can tell: a read of it waits for the device.
#[cfg(feature = "std")]
pub(crate) fn is_cold(file: &dyn FsFile, offset: u64) -> bool {
    is_warm(file, offset) == Some(false)
}

/// Whether the page cache holds the byte of `file` at `offset`; `None` where
/// the backend cannot tell.
#[cfg(all(feature = "std", target_os = "linux"))]
pub(crate) fn is_warm(file: &dyn FsFile, offset: u64) -> Option<bool> {
    file.backing_fd()
        .and_then(|fd| crate::fs::is_cached(fd, offset))
}

/// Elsewhere nothing tells.
#[cfg(not(all(feature = "std", target_os = "linux")))]
pub(crate) fn is_warm(_file: &dyn FsFile, _offset: u64) -> Option<bool> {
    None
}

/// Whether the page cache holds the `size` bytes of `file` at `offset`, told by
/// the middle one: the pages at their ends hold bytes of what lies next to them,
/// and a read of that brought them in.
pub(crate) fn holds(file: &dyn FsFile, offset: u64, size: u64) -> Option<bool> {
    is_warm(file, offset + size / 2)
}

/// [`read_exact`] that calls `waits` before it waits for the device, or may:
/// not at all where the page cache holds every byte and the backend can tell,
/// which costs that read no call beyond its own. For a range likely held: one
/// that is not costs the device a small request more. `waits` is told whether
/// the file's system refuses to say, and will at every such read: the page
/// cache may hold the bytes then.
///
/// # Errors
///
/// As [`read_exact`].
pub(crate) fn read_exact_or(
    file: &dyn FsFile,
    offset: u64,
    size: usize,
    waits: impl FnOnce(bool),
) -> crate::io::Result<Slice> {
    let mut slice = UnfilledSlice::for_value(size);
    let mut target = slice.target();
    fill_or(file, offset, &mut target, waits)?;
    let filled = target.filled();
    if filled != size {
        return Err(short_read(file, offset, size, filled));
    }

    // SAFETY: `ReadBuf` counts every byte filled, which safe code can only
    // claim of bytes it was given initialized.
    #[expect(unsafe_code, reason = "see safety")]
    Ok(unsafe { slice.assume_filled() })
}

/// Whether the page cache is known not to hold `size` bytes of the file of
/// `fd` at `offset`, asked only of a read larger than the device takes at once.
///
/// Told not to wait, the kernel still asks the device for what it lacks, and
/// for a read of several requests it waits for all but the last of them: on
/// Linux 7.3 with Btrfs a cold 512 KiB came back refused after 0.7 ms, 1 MiB
/// after 3 ms, and of 2 MiB the first half was read, for 9 ms. Asking takes
/// 1.5 us, where reading that much out of the page cache takes 74 or more.
#[cfg(all(feature = "std", target_os = "linux"))]
fn would_wait(fd: i32, offset: u64, size: usize) -> bool {
    let size = size as u64;
    // Told by the middle byte, as `holds` tells.
    size > ASK_PIECE && crate::fs::is_cached(fd, offset + size / 2) == Some(false)
}

/// The `size` bytes of `file` at `offset` if the page cache holds every one of
/// them and the backend can tell; `None` otherwise, having waited for nothing.
/// Of a range it lacks, one the device takes at once is asked of it. `memory`
/// makes the slice read into.
#[cfg(all(feature = "std", target_os = "linux"))]
pub(crate) fn read_if_held(
    file: &dyn FsFile,
    offset: u64,
    size: usize,
    memory: impl FnOnce(usize) -> UnfilledSlice,
) -> Option<Slice> {
    let fd = file.backing_fd()?;
    if would_wait(fd, offset, size) {
        return None;
    }
    let mut slice = memory(size);
    let mut target = slice.target();
    crate::fs::read_cached(fd, &mut target, offset);
    if target.filled() != size {
        return None;
    }
    // SAFETY: as in `read_exact_or`.
    #[expect(unsafe_code, reason = "see safety")]
    Some(unsafe { slice.assume_filled() })
}

/// Elsewhere nothing tells.
#[cfg(not(all(feature = "std", target_os = "linux")))]
pub(crate) fn read_if_held(
    _file: &dyn FsFile,
    _offset: u64,
    _size: usize,
    _memory: fn(usize) -> UnfilledSlice,
) -> Option<Slice> {
    None
}

/// The `size` bytes of `file` at `offset`, waiting for the device if need be;
/// `None` if the read fails or the file ends first. `memory` makes the slice
/// read into.
pub(crate) fn read_whole(
    file: &dyn FsFile,
    offset: u64,
    size: usize,
    memory: fn(usize) -> UnfilledSlice,
) -> Option<Slice> {
    let mut slice = memory(size);
    let mut target = slice.target();
    file.read_at_buf(&mut target, offset).ok()?;
    if target.filled() != size {
        return None;
    }
    // SAFETY: as in `read_exact_or`.
    #[expect(unsafe_code, reason = "see safety")]
    Some(unsafe { slice.assume_filled() })
}

/// Reads into `target`, nothing of it filled yet, from `file` at `offset`, and
/// calls `waits` as [`read_exact_or`] does. A file that ends first leaves
/// `target` short.
///
/// # Errors
///
/// The read's error.
pub(crate) fn fill_or(
    file: &dyn FsFile,
    offset: u64,
    target: &mut ReadBuf<'_>,
    waits: impl FnOnce(bool),
) -> crate::io::Result<()> {
    #[cfg(all(feature = "std", target_os = "linux"))]
    let refused = file.backing_fd().is_some_and(|fd| {
        !would_wait(fd, offset, target.capacity()) && crate::fs::read_cached(fd, target, offset)
    });
    #[cfg(not(all(feature = "std", target_os = "linux")))]
    let refused = false;
    let (held, size) = (target.filled(), target.capacity());
    if held != size {
        waits(refused);
        let mut rest = target.portion(held, size - held);
        // No overflow: bytes were read up to there.
        file.read_at_buf(&mut rest, offset + held as u64)?;
        let got = rest.filled();
        target.extend_from_portion(got);
    }
    Ok(())
}

/// The most bytes asked of the device in one piece: the kernel reads no more
/// of one request ahead than the device takes at once, and drops the rest.
pub(crate) const ASK_PIECE: u64 = 512 << 10;

/// Asks the device for the `size` bytes of `file` at `offset`, which a read
/// will want. Best effort: that read waits for what was not asked for.
pub(crate) fn ask_ahead(file: &dyn FsFile, offset: u64, size: u64) {
    let mut done = 0;
    while done < size {
        let piece = (size - done).min(ASK_PIECE);
        let asked = match offset.checked_add(done) {
            Some(at) => file.prefetch(at, piece),
            // Past every file: the read itself says so.
            None => return,
        };
        if let Err(e) = asked {
            log::debug!("read not asked for ahead: {e}");
            return;
        }
        done += piece;
    }
}

/// Asks the device for `reads`, each a file, an offset and a size, as
/// [`ask_ahead`] does, those that lie one after another as one: a device
/// charges a request far more than its bytes. `waiting` is the read about to
/// wait, asked for only with the one right behind it.
pub(crate) fn ask_ahead_of<'f>(
    waiting: (&'f Arc<dyn FsFile>, u64, u64),
    reads: impl Iterator<Item = (&'f Arc<dyn FsFile>, u64, u64)>,
) {
    let (mut file, mut offset, mut size) = waiting;
    let mut alone = true;
    for next in reads {
        if Arc::ptr_eq(file, next.0) && offset.checked_add(size) == Some(next.1) {
            size += next.2;
        } else {
            if !alone {
                ask_ahead(file.as_ref(), offset, size);
            }
            (file, offset, size) = next;
        }
        alone = false;
    }
    if !alone {
        ask_ahead(file.as_ref(), offset, size);
    }
}

/// Whether a read of `size` bytes is issued in parts when it is cold, as
/// `cold` says of the device under the file.
#[cfg(feature = "std")]
pub(crate) const fn may_split(size: usize, cold: crate::table::util::ColdReads) -> bool {
    cold.parts > 1 && size >= SPLIT_MIN
}

/// The parts a read of `size` bytes is issued in when it is cold: one where it
/// is not to be split (see [`may_split`]).
pub(crate) const fn parts_of(size: usize, cold: crate::table::util::ColdReads) -> u8 {
    if may_split(size, cold) { cold.parts } else { 1 }
}

/// Without `std` no read is issued in parts.
#[cfg(not(feature = "std"))]
pub(crate) const fn may_split(_size: usize, _cold: crate::table::util::ColdReads) -> bool {
    false
}

/// [`read_exact`], issued in `parts` parts (see [`fill_split`]).
///
/// # Errors
///
/// As [`fill_split`].
#[cfg(feature = "std")]
pub(crate) fn read_exact_split(
    file: &dyn FsFile,
    offset: u64,
    size: usize,
    parts: u8,
) -> crate::io::Result<Slice> {
    let mut slice = UnfilledSlice::for_value(size);
    fill_split(file, offset, slice.uninit_mut(), parts)?;
    // SAFETY: the read filled the memory whole.
    #[expect(unsafe_code, reason = "see safety")]
    Ok(unsafe { slice.assume_filled() })
}

/// Fills `memory` whole from `file` at `offset`, as `parts` requests at once
/// (no more than [`SPLIT_PARTS_MAX`]), each but the first on a thread started
/// for it. Under a scheduler
/// that serves each thread's queue in turn, on a device that does not seek,
/// the requests of threads just started overlap, and a cold read of a megabyte
/// or more takes about two thirds of one request's time; threads kept across
/// reads do not overlap there. Under other schedulers and on rotating disks
/// the parts measured slower than one request, so the caller issues them only
/// where the tree's I/O strategy says to.
///
/// # Errors
///
/// A part's I/O error; a short part is
/// [`crate::io::ErrorKind::UnexpectedEof`]. What `memory` holds then is
/// unspecified.
#[cfg(feature = "std")]
pub(crate) fn fill_split(
    file: &dyn FsFile,
    offset: u64,
    memory: &mut [core::mem::MaybeUninit<u8>],
    parts: u8,
) -> crate::io::Result<()> {
    fn read_part(
        file: &dyn FsFile,
        memory: &mut [core::mem::MaybeUninit<u8>],
        at: Option<u64>,
    ) -> crate::io::Result<()> {
        let at = at.ok_or_else(|| {
            crate::io::Error::new(
                crate::io::ErrorKind::InvalidInput,
                "read_exact_split: offset past the largest file position",
            )
        })?;
        let len = memory.len();
        let mut target = ReadBuf::uninit(memory);
        file.read_at_buf(&mut target, at)?;
        if target.filled() != len {
            return Err(crate::io::Error::new(
                crate::io::ErrorKind::UnexpectedEof,
                "read_exact_split: a part came back short",
            ));
        }
        Ok(())
    }

    let parts = usize::from(parts).clamp(1, SPLIT_PARTS_MAX);
    let part_len = memory.len().div_ceil(parts).max(1);
    std::thread::scope(|scope| {
        let mut parts = memory.chunks_mut(part_len).enumerate();
        let first = parts.next();
        // At most `SPLIT_PARTS_MAX - 1` parts on threads of their own, so
        // their handles fit on the stack.
        let mut started: [Option<std::thread::ScopedJoinHandle<'_, crate::io::Result<()>>>;
            SPLIT_PARTS_MAX - 1] = [const { None }; SPLIT_PARTS_MAX - 1];
        let mut read = Ok(());
        for ((i, memory), slot) in parts.zip(started.iter_mut()) {
            let at = offset.checked_add((i * part_len) as u64);
            match std::thread::Builder::new()
                .spawn_scoped(scope, move || read_part(file, memory, at))
            {
                Ok(handle) => *slot = Some(handle),
                // No thread to be had: the part's memory went with the
                // refused closure, so the read fails rather than panics.
                Err(error) => {
                    read = Err(crate::io::Error::from(error));
                    break;
                }
            }
        }
        if read.is_ok() {
            read = first.map_or(Ok(()), |(_, memory)| read_part(file, memory, Some(offset)));
        }
        for part in started.into_iter().flatten() {
            let part = part
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            if read.is_ok() {
                read = part;
            }
        }
        read
    })
}

/// [`read_exact`], a portion at a time under `pace` (see [`read_at_paced`]).
pub(crate) fn read_exact_paced(
    file: &dyn FsFile,
    offset: u64,
    size: usize,
    pace: Option<&dyn crate::table::util::ReadPacer>,
) -> crate::io::Result<Slice> {
    read_exact_into(UnfilledSlice::new(size), file, offset, size, pace)
}

/// [`read_exact_paced`] into `slice`, of `size` bytes.
fn read_exact_into(
    mut slice: UnfilledSlice,
    file: &dyn FsFile,
    offset: u64,
    size: usize,
    pace: Option<&dyn crate::table::util::ReadPacer>,
) -> crate::io::Result<Slice> {
    let mut target = slice.target();
    read_at_paced(file, &mut target, offset, pace)?;
    let bytes_read = target.filled();
    if bytes_read != size {
        return Err(short_read(file, offset, size, bytes_read));
    }

    // SAFETY: `ReadBuf` counts every byte filled, which safe code can only
    // claim of bytes it was given initialized.
    #[expect(unsafe_code, reason = "see safety")]
    Ok(unsafe { slice.assume_filled() })
}

/// The error of a read of `size` bytes at `offset` that got `bytes_read`.
#[cold]
fn short_read(file: &dyn FsFile, offset: u64, size: usize, bytes_read: usize) -> crate::io::Error {
    let len = match file.metadata() {
        Ok(meta) => meta.len,
        Err(error) => return error,
    };
    crate::io::Error::new(
        crate::io::ErrorKind::UnexpectedEof,
        format!(
            "read_exact({bytes_read}) at {offset} did not read enough bytes {size}; file has length {len}"
        ),
    )
}

/// Reads `buf` from `file` at `offset`, filling it, less only at the file's
/// end. Without `pace` this is one [`FsFile::read_at_buf`], which has
/// fill-or-EOF semantics (implementations retry EINTR and short reads). With
/// an active `pace`, the read is made a portion at a time, each portion's
/// offset and length handed to `pace` just before it is read, so a rate
/// limiter's waits and the reads they pay for alternate instead of one wait
/// and then one read of the whole. A pacer that is not active now, as a
/// limiter at rate zero, leaves the read whole. Either way `pace` is told the
/// bytes each read returned.
pub(crate) fn read_at_paced(
    file: &dyn FsFile,
    buf: &mut ReadBuf<'_>,
    offset: u64,
    pace: Option<&dyn crate::table::util::ReadPacer>,
) -> crate::io::Result<()> {
    let Some(pace) = pace else {
        return file.read_at_buf(buf, offset);
    };
    if !pace.active() {
        file.read_at_buf(buf, offset)?;
        pace.read_bytes(buf.filled() as u64);
        return Ok(());
    }
    let size = buf.capacity();
    while buf.filled() < size {
        let read = buf.filled();
        let len = (size - read).min(crate::table::util::PACE_PORTION);
        // A corrupt handle may name an offset this read would carry past
        // `u64::MAX`: that is no position in any file.
        let at = offset.checked_add(read as u64).ok_or_else(|| {
            crate::io::Error::new(
                crate::io::ErrorKind::InvalidInput,
                "read_at_paced: offset past the largest file position",
            )
        })?;
        pace.pace(at, len as u64);
        let mut portion = buf.portion(read, len);
        // no-std: a caller-provided monotonic clock to time the portion
        #[cfg(feature = "std")]
        let started = std::time::Instant::now();
        let result = file.read_at_buf(&mut portion, at);
        #[cfg(feature = "std")]
        pace.read_took(started.elapsed());
        result?;
        let got = portion.filled();
        pace.read_bytes(got as u64);
        buf.extend_from_portion(got);
        if got < len {
            break;
        }
    }
    Ok(())
}

/// Reads several `(offset, size)` regions of a file in one batched request
/// ([`FsFile::read_many`]), each into a slice of its own, in the order given.
///
/// A backend with batched I/O keeps every region in flight at once; the
/// default one reads them in turn. Either way a region comes back whole or
/// the call fails.
///
/// # Errors
///
/// The first failing region's I/O error; a short region is
/// [`crate::io::ErrorKind::UnexpectedEof`].
pub fn read_exact_many(
    file: &dyn FsFile,
    regions: &[(u64, usize)],
) -> crate::io::Result<alloc::vec::Vec<Slice>> {
    let mut slices: alloc::vec::Vec<_> = regions
        .iter()
        .map(|&(_, size)| UnfilledSlice::new(size))
        .collect();
    let mut targets: alloc::vec::Vec<(u64, ReadBuf<'_>)> = regions
        .iter()
        .zip(slices.iter_mut())
        .map(|(&(offset, _), slice)| (offset, slice.target()))
        .collect();
    file.read_many_buf(&mut targets)?;
    // The trait's safe implementations can return `Ok` having filled less.
    if targets
        .iter()
        .any(|(_, target)| target.filled() != target.capacity())
    {
        return Err(crate::io::Error::new(
            crate::io::ErrorKind::UnexpectedEof,
            "read_exact_many: a region came back short",
        ));
    }
    drop(targets);
    Ok(slices
        .into_iter()
        // SAFETY: every `ReadBuf` counted its slice filled just above, which
        // safe code can only claim of bytes it was given initialized.
        .map(|slice| {
            #[expect(unsafe_code, reason = "see safety")]
            unsafe {
                slice.assume_filled()
            }
        })
        .collect())
}

/// Atomically rewrites a file via the [`Fs`] trait.
///
/// Writes `content` to a temporary file in the same directory, fsyncs it,
/// then renames over `path`. This ensures readers never see a partial write.
pub fn rewrite_atomic(
    path: &Path,
    content: &[u8],
    fs: &dyn Fs,
    mode: SyncMode,
) -> crate::io::Result<()> {
    use crate::fs::FsOpenOptions;
    use core::sync::atomic::Ordering;
    use portable_atomic::AtomicU64;

    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

    #[expect(
        clippy::expect_used,
        reason = "every file should have a parent directory"
    )]
    let folder = path.parent().expect("should have a parent");

    // no-std: no process model — a fixed id is fine, the seq counter
    // disambiguates temp names within a process.
    #[cfg(feature = "std")]
    let pid = std::process::id();
    #[cfg(not(feature = "std"))]
    let pid = 0u32;

    // Retry with incrementing seq on AlreadyExists — handles leftover temp
    // files from a previous crash (PID can be reused, especially in containers).
    let tmp_path = loop {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = folder.join(format!(".tmp_{pid}_{seq}"));
        match fs.open(
            &candidate,
            &FsOpenOptions::new()
                .write(true)
                .create_new(true)
                .write_origin(crate::fs::WriteOrigin::Metadata),
        ) {
            Ok(mut file) => {
                let write_result = file
                    .write_all(content)
                    .map_err(crate::io::Error::from)
                    .and_then(|()| file.flush().map_err(crate::io::Error::from))
                    .and_then(|()| FsFile::sync_all_with(&*file, mode));
                if let Err(e) = write_result {
                    drop(file);
                    remove_temp_or_log(fs, &candidate);
                    return Err(e);
                }
                break candidate;
            }
            // Leftover temp file from a previous crash — retry with next seq.
            Err(e) if e.kind() == crate::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    };

    // std::fs::rename overwrites existing destinations on all platforms
    // (Rust uses MoveFileExW with MOVEFILE_REPLACE_EXISTING on Windows).
    if let Err(e) = fs.rename(&tmp_path, path) {
        remove_temp_or_log(fs, &tmp_path);
        return Err(e);
    }
    fsync_directory(folder, fs, mode)?;

    Ok(())
}

/// Removes the temp file of a failed [`rewrite_atomic`]. The write's own error
/// is what the caller sees; a temp that cannot be removed is only logged, and
/// the next open sweeps it.
fn remove_temp_or_log(fs: &dyn Fs, tmp: &Path) {
    if let Err(e) = fs.remove_file(tmp) {
        log::warn!("could not remove temp file {}: {e}", tmp.display());
    }
}

/// Delegates directory sync to the backend.
///
/// On Windows, `StdFs::sync_directory` already returns `Ok(())` (directory
/// fsync is unsupported), but non-`StdFs` backends (e.g., `MemFs`) may use
/// this call for path validation. Always delegate rather than short-circuiting.
pub fn fsync_directory(path: &Path, fs: &dyn Fs, mode: SyncMode) -> crate::io::Result<()> {
    fs.sync_directory_with(path, mode)
}

/// The mode of the last sync of `folder` before an edit above names its files.
///
/// Under [`SyncMode::Barrier`] a `folder` not
/// provably on the device of the one above (a nested mount) is synced in full:
/// a barrier orders writes on its own device only, so the edit could otherwise
/// outlive the files it names.
#[must_use]
pub fn folder_sync_mode(fs: &dyn Fs, folder: &Path, sync_mode: SyncMode) -> SyncMode {
    if sync_mode == SyncMode::Barrier
        && folder.parent().is_none_or(|above| {
            let here = fs.volume_id(folder);
            here.is_none() || here != fs.volume_id(above)
        })
    {
        SyncMode::Full
    } else {
        sync_mode
    }
}

/// The directory holding `path`'s entry.
///
/// Its parent, or `.`, the name every backend accepts for the current
/// directory, when `path` is a bare file name (whose parent is empty, or
/// absent for the no-std path type).
#[must_use]
pub fn entry_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| *parent != Path::new(""))
        .unwrap_or_else(|| Path::new("."))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::useless_vec,
    reason = "test code"
)]
mod tests;
