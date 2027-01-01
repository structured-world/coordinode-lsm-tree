// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::{Checksum, CompressionType, SeqNo};
#[cfg(not(feature = "std"))]
use alloc::string::String;

/// The part of a store whose on-disk format [`Error::UnsupportedFormat`]
/// refers to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FormatPart {
    /// The `BuRR` filter and retrieval-locator sections, which share one wire
    /// format and one version stamp.
    Filter,
    /// The columnar row groups: a page directory followed by its pages.
    Columnar,
    /// The blob files holding separated values.
    BlobFiles,
}

impl core::fmt::Display for FormatPart {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::Filter => "filter and locator sections",
            Self::Columnar => "columnar row groups",
            Self::BlobFiles => "blob files",
        })
    }
}

/// Represents errors that can occur in the LSM-tree
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// I/O error
    Io(crate::io::Error),

    /// Decompression failed
    Decompress(CompressionType),

    /// The store declares an on-disk format version this release does not
    /// read. The data is not damaged; see the `Display` form for the remedy.
    InvalidVersion(u8),

    /// A store carries a part in an on-disk format this release does not
    /// read: a table's `BuRR` filter and locator sections or columnar row
    /// groups, or its blob files.
    ///
    /// 6.0 replaced both outright. The filter's solution matrix is packed to
    /// `r` bits per row instead of a full 64-bit word per row; a columnar row
    /// group is a page directory and independently readable pages instead of
    /// one block. No reader for either old layout ships, deliberately:
    /// keeping one would put a legacy decode path on the read hot path for as
    /// long as any cold level went un-rewritten.
    ///
    /// The store is intact and its data is not lost: it is opened with the
    /// release that wrote it. Reported when the table is opened rather than
    /// from inside the first read, so an operator learns what to do instead
    /// of seeing a parse fail somewhere under a `get`. The engine carries one
    /// format and no converter between formats.
    UnsupportedFormat {
        /// Which part of the table is in the unsupported format.
        part: FormatPart,

        /// The format the table carries, or `None` when the table predates
        /// the stamp entirely (which means the original layout).
        found: Option<u8>,

        /// The only format this release reads.
        expected: u8,
    },

    /// Some required files could not be recovered from disk
    Unrecoverable,

    /// The operation was aborted on a caller's cooperative cancellation
    /// request ([`RecoveryProgress::request_cancel`]).
    ///
    /// A repair cancelled BEFORE its manifest commit left the directory
    /// untouched (the scan is read-only), so a retry re-derives everything
    /// from the same bytes; a cancel requested after the commit is ignored
    /// rather than reported, since the rebuilt manifest is already durable.
    ///
    /// [`RecoveryProgress::request_cancel`]: crate::RecoveryProgress::request_cancel
    Cancelled,

    /// A columnar batch went into a table part way and could not be taken
    /// back: a write of it failed, or a prefix extractor panicked, after some
    /// of its rows were written. The table writer and the ingestion that owns
    /// it refuse everything after that, and the ingestion adds nothing to the
    /// tree; the data is ingested again from the start.
    IncompleteBatch,

    /// The read resolved into an extent that was physically EXCISED — a
    /// hole-punched region that reads back as zeros.
    ///
    /// Tight-space reclaim punches consumed extents in place, and manifest
    /// recovery may keep a table whose surviving blocks are intact around
    /// such a hole rather than discard the whole file. Reading one of the
    /// punched blocks is a genuine, permanent loss of exactly those rows, and
    /// it is reported as such instead of being smuggled out as a checksum
    /// mismatch (which reads as "the bytes rotted") or, worse, as "no such
    /// key" — the latter would fall through to a superseded version in a
    /// lower level and silently resurrect it.
    ///
    /// This is the engine's equivalent of a filesystem returning `EIO` for a
    /// bad extent while the rest of the file keeps reading.
    Excised {
        /// Byte offset of the excised block within the file.
        offset: u64,
    },

    /// Checksum mismatch
    ChecksumMismatch {
        /// Checksum of loaded block
        got: Checksum,

        /// Checksum that was saved in block header
        expected: Checksum,
    },

    /// A memtable entry's per-KV digest, computed at insert under
    /// [`KvChecksumComputePoint::AtInsert`](crate::runtime_config::KvChecksumComputePoint::AtInsert),
    /// did not match a recompute over the entry's current bytes at flush.
    ///
    /// This is the memtable-residence RAM-corruption signal: the entry's
    /// logical content (`value_type`, `seqno`, key, or value) changed while it
    /// sat in the memtable, between insert and flush. Distinct from
    /// [`Self::ChecksumMismatch`] (on-disk block bytes) — this catches a flip
    /// that happens entirely in RAM, before any block is written.
    MemtableKvChecksumMismatch {
        /// Sequence number of the entry whose digest diverged (locates it).
        seqno: u64,

        /// Digest recomputed over the entry's current memtable bytes at flush.
        got: u64,

        /// Digest computed and stored when the entry was inserted.
        expected: u64,
    },

    /// A memtable entry carried an insert-time per-KV digest
    /// ([`KvChecksumComputePoint::AtInsert`](crate::runtime_config::KvChecksumComputePoint::AtInsert))
    /// tagged with an algorithm `AtInsert` never stores: a non-4-byte or
    /// unknown algorithm wire tag.
    ///
    /// `AtInsert` only ever writes a 4-byte algorithm tag (`Xxh3Low32` /
    /// `Crc32c`), so a digest-bearing node tagged otherwise means the node's
    /// algorithm metadata was corrupted in RAM during memtable residence.
    /// Distinct from [`Self::MemtableKvChecksumMismatch`] (the digest value
    /// diverged): here the algorithm itself is unusable, so the engine refuses
    /// to "verify" the entry under the wrong algorithm rather than risk a
    /// flipped tag passing the residence check.
    MemtableKvChecksumCorruptAlgorithm {
        /// Sequence number of the entry whose algorithm tag is invalid.
        seqno: u64,

        /// The invalid algorithm wire tag read from the node.
        tag: u8,
    },

    /// A repair COMMITTED its rebuilt manifest, but a later step failed: the
    /// repair's own post-commit cleanup, or the follow-up open inside
    /// [`Config::open_or_repair`](crate::Config::open_or_repair).
    ///
    /// The report travels WITH the error, so an external-WAL consumer learns
    /// its replay obligation
    /// ([`RepairReport::wal_replay_scope`](crate::RepairReport::wal_replay_scope))
    /// whatever the retry finds. Consume the report exactly as a successful
    /// repair's, then retry the open (`cause` is typically transient). The
    /// snapshot keeps owing the report until it is acknowledged, so the retry
    /// hands it out again with the same
    /// [`RepairReport::id`](crate::RepairReport::id): skip one already applied.
    #[cfg(feature = "std")]
    RepairedButUnopened {
        /// The completed repair's report — not rederivable on a retry.
        report: alloc::boxed::Box<crate::RepairReport>,

        /// The follow-up open's failure.
        cause: alloc::boxed::Box<Self>,
    },

    /// The on-disk tree's type does not match the type the configuration
    /// requests: a standard open (no `kv_separation_opts`) of a KV-separated
    /// (blob) tree, or the reverse.
    ///
    /// This is a CONFIGURATION error — fix the options and reopen — not
    /// damage, so [`Config::open_or_repair`](crate::Config::open_or_repair)
    /// propagates it instead of repairing: a rebuild under the mismatched
    /// type would commit a manifest of the wrong tree shape (a `Standard`
    /// rebuild of a blob tree strands every blob file behind SSTs full of
    /// indirections, and the orphan sweep then deletes them).
    TreeTypeMismatch {
        /// The type the configuration requested.
        requested: crate::TreeType,

        /// The type the on-disk tree actually has.
        actual: crate::TreeType,
    },

    /// Blob frame header CRC mismatch (V4 format).
    /// Distinct from `ChecksumMismatch` which covers data payload checksums.
    HeaderCrcMismatch {
        /// CRC recomputed from header fields
        recomputed: u32,

        /// CRC stored in the blob frame header
        stored: u32,
    },

    /// Invalid enum tag
    InvalidTag((&'static str, u8)),

    /// Invalid block trailer
    InvalidTrailer,

    /// Invalid block header
    InvalidHeader(&'static str),

    /// Data size (decompressed, on-disk, or requested) is invalid or exceeds a safety limit
    DecompressedSizeTooLarge {
        /// Size associated with the data being processed. This may come from
        /// on-disk/in-memory metadata (e.g., header, block/value handle) or be
        /// derived from caller input (e.g., a requested key or value length),
        /// and may be zero, invalid, or over the configured limit.
        declared: u64,

        /// Maximum allowed size for the data or request being processed
        limit: u64,
    },

    /// UTF-8 error
    Utf8(core::str::Utf8Error),

    /// Merge operator failed.
    ///
    /// No context payload — consistent with other unit variants
    /// (`Unrecoverable`, `InvalidTrailer`). Operators should log
    /// details before returning this error.
    MergeOperator,

    /// Encryption failed
    Encrypt(&'static str),

    /// Decryption failed
    Decrypt(&'static str),

    /// Comparator mismatch on tree reopen.
    ///
    /// The tree was created with a comparator whose [`crate::UserComparator::name`]
    /// differs from the one supplied at reopen time.
    ComparatorMismatch {
        /// Comparator name persisted in the tree metadata.
        stored: String,

        /// Comparator name supplied by the caller.
        supplied: &'static str,
    },

    /// Zstd dictionary required but not provided, or `dict_id` mismatch
    ZstdDictMismatch {
        /// Dictionary ID stored in the block/table metadata
        expected: u32,

        /// Dictionary ID provided by the caller (`None` if no dictionary supplied)
        got: Option<u32>,
    },

    /// A dictionary the tree stores no longer hashes to the id it is filed
    /// under, or on an encrypted tree its seal no longer opens: its bytes were
    /// altered or truncated on disk.
    ///
    /// Damage rather than configuration, unlike [`Self::ZstdDictMismatch`]: the
    /// id is the truncated hash of the content, so the file disagreeing with its
    /// own name is decided by the bytes alone. A repair moves such a file aside
    /// (see [`RepairReport::damaged_dictionaries`](crate::RepairReport::damaged_dictionaries)),
    /// and [`Config::open_or_repair`](crate::Config::open_or_repair) engages one.
    ZstdDictCorrupt {
        /// The id the file is filed under.
        id: u32,

        /// The id its bytes hash to now; `None` when its seal no longer opens,
        /// so there are no bytes to hash.
        got: Option<u32>,
    },

    /// A synced flush that returned is damaged on disk: a table of its run is
    /// missing while others of it are found, one does not read whole for a
    /// reason its bytes decide, or a blob file it added is missing or does
    /// not read whole.
    ///
    /// Damage rather than configuration: a flush writes every table of its
    /// run into one folder, so a level route left out of the configuration
    /// hides all of them, never some. A returned flush of which no table is
    /// found, or one a dictionary the tree does not hold keeps from reading,
    /// is reported as [`Self::Unrecoverable`] instead, since the
    /// configuration may be what is wrong. A repair salvages what of the
    /// flush reads, and [`Config::open_or_repair`](crate::Config::open_or_repair)
    /// engages one.
    DamagedFlush {
        /// The flush's number.
        flush: u64,
    },

    /// Per-record XXH3-64 mismatch inside a framed manifest section
    /// (`tables` / `blob_files`). Distinct from
    /// [`Error::ChecksumMismatch`] — same XXH3 family but a
    /// different output width (XXH3-64 here vs XXH3-128 for
    /// block-level payloads) on a different layer of the on-disk
    /// format. Raised in every recovery mode, so an operator sees the
    /// exact 64-bit digests that disagreed; the remedy is
    /// [`Config::repair`](crate::Config::repair).
    ManifestFrameChecksumMismatch {
        /// SFA section the corrupt record was found in (e.g.
        /// `"tables"`, `"blob_files"`). Static so this can be
        /// compared without parsing message strings.
        section: &'static str,
        /// XXH3-64 digest the framing header claimed for the
        /// record's payload.
        expected: u64,
        /// XXH3-64 digest the reader recomputed over the bytes
        /// actually on disk.
        got: u64,
    },

    /// Range tombstone block decode failure.
    RangeTombstoneDecode {
        /// Which field or validation failed (e.g. `start_len`, `start`, `seqno`, `interval`)
        field: &'static str,

        /// Byte offset within the block to the start of the field whose decoding failed
        /// (captured before reading bytes for that field).
        offset: u64,
    },

    /// A [`WriteBatch`](crate::WriteBatch) contains mixed operation types
    /// (e.g. insert + remove) for the same user key.
    ///
    /// Mixed ops at the same logical version are rejected because the
    /// memtable/skiplist ordering ties on `(user_key, seqno)` and does not
    /// include `value_type` as a tie-breaker. That would otherwise make
    /// equal-key entries with different operation types ambiguous to later
    /// reads and merges, yielding tie-break-dependent "last write wins"
    /// semantics.
    MixedOperationBatch,

    /// Tree was opened with `Config::page_ecc(true)` but this build of
    /// the crate does not have the `page_ecc` cargo feature enabled.
    /// The reader has no way to verify or recover Reed-Solomon parity
    /// without the codec, so opening such a tree would silently
    /// downgrade integrity guarantees — return this error instead.
    PageEccUnsupported,

    /// Block payload failed the XXH3 integrity check and the
    /// attached Reed-Solomon parity trailer could not reconstruct
    /// it (more shards are corrupted than the (4, 2) RS scheme
    /// can recover). Surfaced ONLY by ECC-protected blocks
    /// (the `ECC_PARITY` header flag set); a block written without parity
    /// (`Config::page_ecc(false)`) on a checksum mismatch returns
    /// [`Self::ChecksumMismatch`] instead, because there's no
    /// parity to even attempt recovery from.
    PageEccUnrecoverable {
        /// XXH3 checksum recomputed from the on-disk bytes.
        got: Checksum,
        /// XXH3 checksum stored in the block header.
        expected: Checksum,
    },

    /// Route-compatibility mismatch on reopen.
    ///
    /// Recovery found fewer tables on disk than the manifest expects, and all
    /// missing tables are on levels not covered by any current
    /// [`level_routes`](crate::Config::level_routes).  This typically means a
    /// previously configured route was removed, leaving its directory
    /// unreachable.
    ///
    /// Re-adding the missing route(s) will usually resolve the error.  If
    /// missing tables are on levels that *are* covered by a current route,
    /// recovery returns [`Unrecoverable`](Self::Unrecoverable) instead
    /// (the SST files were genuinely lost).
    RouteMismatch {
        /// Number of tables listed in the manifest.
        expected: usize,

        /// Number of tables actually found across all configured routes.
        found: usize,
    },

    /// After the tree was not closed cleanly, a level route the manifest
    /// records is not configured, or its tables folder is missing (a volume
    /// left unmounted).
    ///
    /// A synced flush returns with no manifest edit naming its tables, so
    /// after a crash only the tables describe it: an open without the folder
    /// they lie in would not see them, and would drop acknowledged data.
    /// A configuration error, not damage, so
    /// [`Config::open_or_repair`](crate::Config::open_or_repair) does not
    /// repair it: configure the route (or mount its volume) and reopen. A
    /// clean close records every flush in the manifest, after which a route
    /// can be removed.
    MissingRoute {
        /// The route's tables folder, relative to the tree's folder, as the
        /// manifest records it.
        folder: String,
    },

    /// Valid configuration / on-disk layout that this build does not
    /// yet know how to process, or constructor input that violates a
    /// documented invariant (e.g. `CompressionType::None` passed to
    /// [`crate::table::block::CompressionContext::new`]). Distinct
    /// from [`Error::Unrecoverable`] (signals corruption) and from
    /// [`Error::Io`] with `ErrorKind::Unsupported` (which can also
    /// surface from platform / backend limits); the `&'static str`
    /// payload names the specific marker that triggered the rejection
    /// (e.g. `"filter_tli"` for a partitioned filter SFA section,
    /// `"compression-context-none"` for the constructor invariant) so
    /// the caller can route the diagnostic without parsing message
    /// strings.
    FeatureUnsupported(&'static str),

    /// The tree directory is already locked by another live instance.
    ///
    /// Returned by [`Config::open`](crate::Config::open) and
    /// [`Config::repair`](crate::Config::repair) when the cross-process
    /// directory lock (a `LOCK` file under the tree directory, held via an
    /// advisory OS file lock) could not be acquired because another process
    /// owns it. Holds the directory path as a display string for diagnostics.
    /// Two processes mutating the same manifest would corrupt it, so the second
    /// acquirer fails fast here. Disable the lock with
    /// [`Config::with_directory_lock`](crate::Config::with_directory_lock) only
    /// when exclusivity is enforced at a higher layer.
    Locked(String),

    /// Manifest footer / TOC / file-level discovery failure.
    ///
    /// Scoped to errors detected at or before the TOC is parsed —
    /// i.e. everything the reader needs *before* it can answer
    /// "where is section X". Section-content failures (a specific
    /// section's Block fails verification) go through
    /// [`ManifestSectionInvalid`](Error::ManifestSectionInvalid)
    /// instead so callers like `Tree::open` can distinguish a
    /// totally unreadable manifest from a per-section problem.
    ///
    /// Typical causes:
    ///
    /// - **Footer-payload structural failure:** unknown layout
    ///   version, oversized section count, empty/oversized section
    ///   name, invalid UTF-8, duplicate section name, footer
    ///   payload exceeds the 4 KiB reservation.
    /// - **Tail / head-mirror double failure:** both the
    ///   tail-footer Block read and the head-mirror fallback
    ///   failed verification (XXH3 mismatch, AEAD decryption,
    ///   parse error). Per-path causes are logged at `error`
    ///   level and collapsed here.
    /// - **TOC entry value corruption:** a TOC entry's
    ///   `block_offset + block_size` overflows `u64` or extends
    ///   past the end of the file. The TOC bytes are footer
    ///   payload, so a malformed TOC entry is a footer-level
    ///   issue even though it surfaces in
    ///   `ManifestArchiveReader::read_section`.
    /// - **Trailing size-hint corruption:** the tail's 4-byte
    ///   footer-size hint is zero or exceeds
    ///   `HEAD_FOOTER_RESERVED_SIZE` (4 KiB), or the implied
    ///   `section_end` lands inside the head reservation.
    /// - **Writer-side invariant breach:** `write_cursor` would
    ///   overflow `u64`, an in-memory section would exceed the
    ///   on-disk Block-size cap, etc.
    /// - **No installed snapshot to recover:** recovery found no
    ///   `v{N}` in the tree folder, so `Tree::open`'s outer
    ///   `Io(NotFound) => create_new` arm cannot mistake a
    ///   half-applied recovery / corrupted state for a clean
    ///   first-open.
    /// - **Installed snapshot naming another id:** the snapshot's
    ///   own `version_id` section differs from the id in its name.
    ManifestFooterInvalid(&'static str),

    /// Manifest section content failed verification or matched no
    /// TOC entry.
    ///
    /// Surfaced by `ManifestArchiveReader::read_section` (and the
    /// helper that validates the inner Block header before
    /// delegating to `Block::from_reader`). Distinct from
    /// [`ManifestFooterInvalid`](Error::ManifestFooterInvalid)
    /// because the footer / TOC loaded fine — the bad bytes are
    /// localised to one section Block and a caller MAY route
    /// recovery differently (e.g. skip the section vs. refuse
    /// the whole manifest).
    ///
    /// Causes:
    ///
    /// - **Requested section name not in TOC:** the caller asked
    ///   for a section that the manifest doesn't declare.
    /// - **Section Block header doesn't fit its outer buffer:**
    ///   the inner block's derived on-disk size (header + payload +
    ///   parity-if-flagged) exceeds the TOC-declared `block_size`.
    ///   Defence-in-depth against a forged TOC pointing at a too-small
    ///   slot.
    /// - **Block decoded at the TOC offset has the wrong
    ///   `block_type`:** TOC says "section here" but the bytes
    ///   carry a non-`Manifest` Block. Defence-in-depth against
    ///   TOC-redirect attacks; once AAD-binding lands in
    ///   `encryption::block`, `Block::from_reader` will reject
    ///   this internally and the check here becomes belt-and-
    ///   braces.
    ManifestSectionInvalid(&'static str),

    /// The trailing record of the incremental manifest edit log is
    /// incomplete or corrupt, and the active
    /// [`ManifestRecoveryMode`](crate::config::ManifestRecoveryMode) does
    /// not tolerate that defect, so the open aborts rather than silently
    /// rolling the edit back.
    ///
    /// A clean end-of-log is never reported here: a crash exactly at a
    /// record boundary is byte-identical to a pristine close, so that
    /// case is always tolerated. This fires when bytes of a trailing
    /// record are present but the record fails framing: a
    /// power-loss-truncated append (rejected by
    /// [`AbsoluteConsistency`](crate::config::ManifestRecoveryMode::AbsoluteConsistency),
    /// rolled back by
    /// [`TolerateCorruptedTailRecords`](crate::config::ManifestRecoveryMode::TolerateCorruptedTailRecords)),
    /// or a fully-framed record whose checksum doesn't match (bit-rot) /
    /// whose header is forged, which every mode rejects. It also reports, in
    /// every mode, a log that is gone: its edits went with it, and an open
    /// without them would serve the older state of the snapshot.
    ///
    /// Recover by running [`Config::repair`](crate::Config::repair), which
    /// rebuilds a clean standalone snapshot from the table files (dropping
    /// the edit log). A torn tail alone can instead be rolled back by
    /// re-opening under `TolerateCorruptedTailRecords`.
    TornManifestEditLog {
        /// The trailing defect detected: `"truncated"` (partial record
        /// from a power-loss-interrupted append), `"checksum-mismatch"`
        /// (fully-framed record whose payload bit-rotted),
        /// `"bad-header"` (implausible framing length),
        /// `"len-mismatch"` (record length disagrees with the expected
        /// fixed size), or `"missing"` (the snapshot has no log, and no
        /// install cut short explains it). Static so callers can branch
        /// without parsing the message string.
        kind: &'static str,
    },

    /// A write was declined by the storage admission gate because accepting it
    /// could push the tree's live footprint past its effective budget.
    ///
    /// Only produced when [`storage_admission_check`](crate::runtime_config::RuntimeConfig::storage_admission_check)
    /// is enabled. The predicate is computed, not latched: raising
    /// [`storage_limit_bytes`](crate::runtime_config::RuntimeConfig::storage_limit_bytes),
    /// freeing disk, or a compaction reclaiming space clears the read-only
    /// state on the next check with no restart. Internal flush / compaction are
    /// never gated (reserved headroom), so the engine can always reclaim space.
    StorageFull {
        /// Live on-disk bytes at the time of the check.
        used: u64,

        /// Effective byte budget that `used` (plus reserved headroom) exceeded.
        limit: u64,
    },

    /// A read asked for a snapshot at or below the retention floor.
    ///
    /// Every snapshot above the floor is served from the current version. An
    /// install that loses or rewrites what an older snapshot read raises the
    /// floor past it: a compaction or flush that collected history below the
    /// caller's GC watermark
    /// ([`AbstractTree::major_compact`](crate::AbstractTree::major_compact)'s
    /// `gc_watermark`), a filtering compaction, a table drop,
    /// [`AbstractTree::clear`](crate::AbstractTree::clear). Serving such a
    /// snapshot from what survived would silently answer with data it never
    /// saw, so the read is refused. Snapshot `0` is the exception: it sees no
    /// entry from any version and is always served (empty). The floor is
    /// persisted with the manifest, so the refusal is the same on either side
    /// of a reopen. A reader that resolved its version before the install is
    /// not affected: it keeps reading that version until it drops it.
    ///
    /// Point reads return it directly; iterators yield it as their first and
    /// only item. [`AbstractTree::oldest_retained_seqno`](crate::AbstractTree::oldest_retained_seqno)
    /// exposes the boundary so a caller can validate a snapshot before
    /// reading: a snapshot is servable iff it is `0` or strictly above that
    /// seqno.
    SnapshotBelowRetention {
        /// The snapshot seqno the read asked for.
        requested: SeqNo,

        /// The retention floor; reads at `oldest_retained + 1` and above are
        /// servable.
        oldest_retained: SeqNo,
    },

    /// [`AbstractTree::lower_retention_floor`](crate::AbstractTree::lower_retention_floor)
    /// was asked for a floor above the current one. Only GC and the
    /// installs that drop data raise the floor; the request changed nothing.
    RetentionFloorRaise {
        /// The retention floor in force.
        current: SeqNo,

        /// The floor the call asked for.
        requested: SeqNo,
    },

    /// [`AbstractTree::lower_retention_floor`](crate::AbstractTree::lower_retention_floor)
    /// was asked for a floor above the tree's seqno counter: it would refuse
    /// snapshots the counter has yet to hand out. The request changed nothing.
    RetentionFloorAboveSeqno {
        /// The counter's current seqno.
        seqno: SeqNo,

        /// The floor the call asked for.
        requested: SeqNo,
    },

    /// A projected columnar scan cannot produce a field as its projection
    /// declares: the field is absent from a row and declared an error, a
    /// segment stores it under another type, a row value has to be read and
    /// no projector is set, or the projector wrote a cell that does not fit.
    ///
    /// A caller-side mismatch between the projection and the data, not damage.
    /// The payload names which of these it is.
    Projection(&'static str),

    /// A blob reference of a row written as cells cannot be used: a
    /// [`BlobRef`](crate::blob_tree::field_row::BlobRef) read from another
    /// key or another tree, one object in two cells of the row, a reference in
    /// an ingested row, or a stale reference, whose object was moved or
    /// released since it was read; or a reference-aware read finds the key's
    /// version is not written as cells.
    ///
    /// A caller-side error, refused before anything is written. The payload
    /// names which of these it is; only a stale reference is cured by reading
    /// the key again.
    BlobRef(&'static str),

    /// A row written as cells is not one the caller could have meant: two
    /// fields in one column, or a fixed-width field that is not its type's
    /// width.
    ///
    /// A caller-side error, refused before anything is written. The payload
    /// names which of these it is.
    CellRow(&'static str),

    /// A read of part of a value asked for bytes `start..end` of a value of
    /// `len` bytes: the range ends past the value or before it starts.
    ///
    /// A caller-side error, not damage.
    ValueRange {
        /// The first byte asked for.
        start: u64,
        /// The byte past the last one asked for.
        end: u64,
        /// The value's length.
        len: u64,
    },

    /// A salvage could not write, finish or make durable its OUTPUT: the
    /// failure lies with the destination, not with the bytes of the file
    /// being salvaged.
    ///
    /// A recovery that met it stops rather than grade the SOURCE unreadable:
    /// that would leave intact data out of the rebuilt manifest, and the
    /// cleanup after the commit would remove it. Fix the destination
    /// (its space, its device) and retry.
    SalvageOutput(alloc::boxed::Box<Self>),

    /// A manifest install failed after its edit or snapshot was written, so
    /// a power loss may still make it the installed one: what it names is
    /// kept on disk, and the next install writes a full snapshot over it.
    ///
    /// The operation that asked for the install (a flush, a compaction)
    /// reports it as failed and may be retried; the tree reopened after a
    /// crash holds either the state before it or the state it installed,
    /// whole. The payload is the failure itself.
    ///
    /// From a repair, the report rides in the snapshot it describes: when that
    /// snapshot turns out installed,
    /// [`Config::open_or_repair`](crate::Config::open_or_repair) hands the
    /// report out; when it does not, its own repair answers with a fresh one.
    InstallOutcomeUnknown(alloc::boxed::Box<Self>),

    /// [`AnyIngestion::finish_verified`](crate::AnyIngestion::finish_verified)
    /// was called on an ingestion that adds to the tree. Only one started by
    /// [`AnyTree::replacing_ingestion`](crate::AnyTree::replacing_ingestion)
    /// has its files checked. Nothing was installed.
    VerifiedFinishOfAddingIngestion,

    /// A file of a replacing ingestion does not read back as it was written,
    /// so the ingestion was not installed: the tree keeps its earlier content
    /// and the ingestion may be repeated.
    PreparedFileMismatch {
        /// The file, numbered as the tree would have named it. The ingestion
        /// has removed it by now, as every other file it wrote.
        file: crate::TreeFile,
        /// Digest of what was read back.
        got: Checksum,
        /// Digest taken while the file was written.
        expected: Checksum,
    },

    /// A file of a replacing ingestion could not be read back, so the
    /// ingestion was not installed: the tree keeps its earlier content and
    /// the ingestion may be repeated.
    PreparedFileUnreadable {
        /// The file, as in [`PreparedFileMismatch`](Self::PreparedFileMismatch).
        file: crate::TreeFile,
        /// The failure to open or read it.
        cause: alloc::boxed::Box<Self>,
    },

    /// A file to be restored is not one the tree's current version names: its
    /// id is wrong, or a compaction has replaced the file since.
    ///
    /// Before an open, the tables of a flush made after the last manifest
    /// write are not named yet either.
    #[cfg(feature = "std")]
    FileNotInTree(crate::TreeFile),

    /// The copy offered for a file does not hold the content the tree records
    /// for it. The tree's own file is untouched.
    #[cfg(feature = "std")]
    CopyMismatch {
        /// The file the copy was offered for.
        file: crate::TreeFile,
        /// Digest of the copy.
        got: Checksum,
        /// Digest the tree records.
        expected: Checksum,
    },

    /// A file cannot be replaced under an open tree that reads it through a
    /// descriptor held for as long as the tree is open, which a replacement
    /// would never reach. Close the tree and restore the file with
    /// [`Config::restore_file`](crate::Config::restore_file), or open the tree
    /// with a [descriptor table](crate::Config::use_descriptor_table).
    #[cfg(feature = "std")]
    DescriptorPinned(crate::TreeFile),

    /// A tight-space compaction would cut a file whose live rest is damaged: a
    /// table's block or a blob file's frame does not match its checksum, and
    /// Page-ECC, where there is any, does not recover it.
    ///
    /// The cut records a digest of the rest, and one taken over the damage
    /// would turn an intact copy away. The slice is not installed and the file
    /// stays as it is: put it back with
    /// [`AbstractTree::restore_file`](crate::AbstractTree::restore_file) or
    /// [`Config::restore_file`](crate::Config::restore_file) and compact again.
    ///
    /// Under
    /// [`Config::salvage_on_compaction`](crate::Config::salvage_on_compaction)
    /// only damage outside the file's data blocks and frames ends here.
    #[cfg(feature = "std")]
    CutOverDamage {
        /// The damaged file.
        file: crate::TreeFile,
        /// Where the first damaged block or section starts, or a blob file's
        /// value whose frames are damaged; where the rest starts when the
        /// damage lies in none of them, as that of the file's catalogue does.
        offset: u64,
    },

    /// A restored file is in its place, but the sync of its folder failed, so
    /// a power loss may still bring back the file that was there before.
    ///
    /// Repeating the call settles it. The payload is the sync's failure.
    #[cfg(feature = "std")]
    RestoreOutcomeUnknown(alloc::boxed::Box<Self>),

    /// The answer was lost: a compaction could not read back the block or blob
    /// value that held it and, asked by
    /// [`Config::salvage_on_compaction`](crate::Config::salvage_on_compaction),
    /// recorded that instead of failing.
    ///
    /// What the read would otherwise answer with, an older version or nothing,
    /// may be wrong. The error stays until the keys are written again: a point
    /// read of a key answers once a newer version of it is written, and a scan
    /// passes over the range once a
    /// [`remove_range`](crate::AbstractTree::remove_range) covers it.
    Damaged(alloc::boxed::Box<crate::DamagedRange>),
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        // The format refusals get prose rather than their Debug form: their
        // remedy lies outside this process (a separate tool, or another
        // release), and an operator who sees one needs to be told that rather
        // than left to infer it from a struct dump. Everything else stays
        // `{self:?}`.
        if let Self::InvalidVersion(found) = self {
            let current = u8::from(crate::FormatVersion::V6);
            write!(
                f,
                "LsmTreeError: this store is in on-disk format {found}, but this \
                 release reads only format {current}. ",
            )?;
            // No converter ships: a store of another format is read by the
            // release that wrote it.
            return write!(
                f,
                "The data is intact: open it with the release that wrote it."
            );
        }
        if let Self::UnsupportedFormat {
            part,
            found,
            expected,
        } = self
        {
            write!(f, "LsmTreeError: this store's {part} are in ")?;
            match found {
                Some(v) => write!(f, "format {v}")?,
                None => write!(f, "the original unstamped format")?,
            }
            return write!(
                f,
                ", but this release reads only format {expected}. The data is \
                 intact: open the store with the release that wrote it.",
            );
        }
        if let Self::Damaged(range) = self {
            return write!(
                f,
                "LsmTreeError: lost to damage, as a compaction recorded: keys {range}"
            );
        }
        write!(f, "LsmTreeError: {self:?}")
    }
}

impl core::error::Error for Error {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            // The variant is explicitly a causal wrapper: generic error-chain
            // logging and transient-retry classifiers must be able to reach
            // the post-commit step's own failure through the standard chain.
            #[cfg(feature = "std")]
            Self::RepairedButUnopened { cause, .. } | Self::RestoreOutcomeUnknown(cause) => {
                Some(&**cause)
            }
            Self::SalvageOutput(cause)
            | Self::InstallOutcomeUnknown(cause)
            | Self::PreparedFileUnreadable { cause, .. } => Some(&**cause),
            _ => None,
        }
    }
}

impl From<crate::sfa::Error> for Error {
    fn from(value: crate::sfa::Error) -> Self {
        match value {
            crate::sfa::Error::Io(e) => Self::from(e),
            crate::sfa::Error::ChecksumMismatch { got, expected } => {
                log::error!("Archive ToC checksum mismatch");
                Self::ChecksumMismatch {
                    got: got.into(),
                    expected: expected.into(),
                }
            }
            crate::sfa::Error::InvalidHeader => {
                log::error!("Invalid archive header");
                Self::Unrecoverable
            }
            crate::sfa::Error::InvalidVersion => {
                log::error!("Invalid archive version");
                Self::Unrecoverable
            }
            crate::sfa::Error::UnsupportedChecksumType => {
                log::error!("Invalid archive checksum type");
                Self::Unrecoverable
            }
        }
    }
}

impl Error {
    /// Whether this failure says something about the ENVIRONMENT or the
    /// CALLER's configuration rather than about the bytes on disk — the class
    /// every recovery path must PROPAGATE instead of recording as damage.
    ///
    /// Recording one of these as damage commits a manifest that omits the file
    /// and then removes it, turning a fixable mistake into permanent loss;
    /// propagating lets the operator fix the environment (or supply the right
    /// key / dictionary) and re-run with everything still on disk.
    ///
    /// - [`Self::Io`] of an environmental kind: the interrupted-syscall
    ///   retryables, plus access failures that do not implicate the bytes
    ///   (`PermissionDenied`, `StorageFull`, `QuotaExceeded`,
    ///   `ReadOnlyFilesystem`, `OutOfMemory`).
    /// - [`Self::Decrypt`]: an AEAD failure is exactly what a missing or wrong
    ///   key produces on perfectly healthy ciphertext.
    /// - [`Self::ZstdDictMismatch`]: the persisted descriptor names a
    ///   dictionary the caller did not supply, or supplied a different one.
    /// - [`Self::UnsupportedFormat`]: the persisted descriptor names a format
    ///   this binary does not read. Exactly the same shape as the dictionary
    ///   mismatch — healthy bytes, wrong environment — and the classification
    ///   matters most for repair, which grades a table it cannot recover as
    ///   damaged and leaves it out of the rebuilt manifest. Without this arm,
    ///   repairing a legacy store would DELETE every filtered or columnar
    ///   table in it over an error whose whole meaning is that the data is
    ///   intact and awaiting conversion.
    ///
    /// A failure that DOES implicate the bytes (a bad sector, a structural
    /// decode failure) is not in this class: a retry cannot fix it, and the
    /// recovery paths grade that file instead of aborting over it.
    #[must_use]
    pub(crate) fn is_environmental(&self) -> bool {
        match self {
            Self::Io(io) => io.kind().is_environmental(),
            Self::Decrypt(_) => true,
            #[cfg(zstd_any)]
            Self::ZstdDictMismatch { .. } => true,
            Self::UnsupportedFormat { .. } => true,
            // The destination failed, whatever its kind: the source's bytes
            // are not implicated.
            Self::SalvageOutput(_) => true,
            Self::InstallOutcomeUnknown(cause) => cause.is_environmental(),
            _ => false,
        }
    }

    /// Whether reading one block or blob frame failed on its own bytes: they
    /// do not match their checksum, do not decode, or were punched out.
    ///
    /// Any I/O error is outside it, whatever its kind, and so is one a
    /// different key or dictionary would settle: the bytes may be intact.
    #[must_use]
    pub(crate) fn is_block_damage(&self) -> bool {
        matches!(
            self,
            Self::Decompress(_)
                | Self::Excised { .. }
                | Self::ChecksumMismatch { .. }
                | Self::HeaderCrcMismatch { .. }
                | Self::InvalidTag(_)
                | Self::InvalidTrailer
                | Self::InvalidHeader(_)
                | Self::DecompressedSizeTooLarge { .. }
                | Self::PageEccUnrecoverable { .. }
        )
    }

    /// Whether the error positively identifies damage on disk that a repair
    /// rebuilds around, decided by the bytes alone.
    ///
    /// Everything else is outside it: transient I/O (a retry could still read
    /// the files a repair would rebuild around), a held directory lock, an
    /// unsupported format version (it needs offline conversion or a matching
    /// binary), and every configuration mismatch (a wrong comparator, level
    /// route, zstd dictionary, tree type, or an encryption key surfacing as a
    /// decrypt failure). Those are reversible by fixing the call, while a
    /// repair under the wrong configuration rebuilds, and can drop, healthy
    /// data. An unlisted, including a future, error is outside it.
    #[must_use]
    pub(crate) fn is_repairable_structural(&self) -> bool {
        match self {
            // Data-shape I/O kinds are structural: a missing file (the manifest
            // itself, or a file it names), malformed bytes (the manifest-loss
            // open surfaces "current missing but artifacts present" as
            // InvalidData), or a truncated read. Any other I/O kind is
            // environment, and transient kinds are retried by the caller.
            Self::Io(io) => matches!(
                io.kind(),
                crate::io::ErrorKind::NotFound
                    | crate::io::ErrorKind::InvalidData
                    | crate::io::ErrorKind::UnexpectedEof
            ),
            // `Unrecoverable` is deliberately ABSENT: it is the catch-all for
            // "cannot classify", the opposite of positive evidence of a
            // structural defect. Repairing on it rebuilds the manifest from
            // whatever the current configuration happens to scan, and since
            // route provenance is not persisted, a routed store reopened with
            // its `level_routes` omitted presents exactly that way, so the
            // rebuild would drop every SST on the unscanned tiers.
            Self::Decompress(_)
            | Self::Excised { .. }
            | Self::ChecksumMismatch { .. }
            | Self::HeaderCrcMismatch { .. }
            | Self::InvalidTag(_)
            | Self::InvalidTrailer
            | Self::InvalidHeader(_)
            | Self::DecompressedSizeTooLarge { .. }
            | Self::ManifestFrameChecksumMismatch { .. }
            | Self::ManifestFooterInvalid(_)
            | Self::ManifestSectionInvalid(_)
            | Self::TornManifestEditLog { .. }
            | Self::RangeTombstoneDecode { .. }
            | Self::PageEccUnrecoverable { .. }
            // A stored dictionary disagreeing with its own name is the bytes:
            // the name is their hash. The one configuration that reads the
            // same way, an encrypted file opened without its key, never gets
            // here, because `Tree::open` verifies the manifest under the
            // configured provider before it reads a dictionary.
            | Self::ZstdDictCorrupt { .. }
            | Self::DamagedFlush { .. } => true,
            _ => false,
        }
    }
}

// The `Io` variant carries `crate::io::Error` (the no_std-capable I/O error),
// so this bridge is a direct wrap. Std file-I/O paths surface `std::io::Error`;
// the std-gated bridge below folds those through `crate::io::Error`.
impl From<crate::io::Error> for Error {
    fn from(value: crate::io::Error) -> Self {
        Self::Io(value)
    }
}

#[cfg(feature = "std")]
impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value.into())
    }
}

/// Tree result
pub type Result<T> = core::result::Result<T, Error>;

#[cfg(test)]
mod tests;
