// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! `sst-dump` — operational diagnostic CLI for a single SST file.
//!
//! Mirrors RocksDB's `sst_dump` utility. Used to inspect / verify an
//! SST out-of-band, without spinning up a `Tree` or recovering the
//! manifest. This is the tool reached for when a production read
//! starts failing and the question becomes "is this file corrupt? what
//! does it actually contain?".

use clap::{Parser, Subcommand};
use lsm_tree::coding::Decode;
use lsm_tree::encryption::{parse_encrypted_block_metadata, reconstruct_block_aad};
use lsm_tree::inspect::{
    EccSchemeInfo, ZstdBlockType, census_zstd_frame, is_zstd_frame, iter_data_block_entries,
    read_filter_stats, read_table_properties, read_top_level_index_entries,
};
use lsm_tree::table::block::Header;
use lsm_tree::verify::{BlockVerifyError, BlockVerifyWarning, verify_sst_file};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::process::ExitCode;

/// Default number of bytes the `hex` subcommand prints when the
/// caller does not supply `--len`. Chosen to cover one `Header`
/// (at least 33 bytes: 4 B magic + 1 B block_type + 16 B
/// XXH3-128 checksum + 4 B data_length + 4 B uncompressed_length +
/// 4 B trailing checksum tag — see `Header::MIN_LEN`; the self-describing
/// block types (Meta / Manifest / ManifestFooter) add one `block_flags`
/// byte) plus a few payload lines worth of context.
const HEX_DEFAULT_LEN: u64 = 256;
/// Hard ceiling on the user-requestable `hex` length so a typo
/// (`--len 4294967295`) can't allocate a 4 GiB buffer. 1 MiB
/// already overshoots any plausible single-block diagnostic dump.
const HEX_MAX_LEN: u64 = 1024 * 1024;

#[derive(Parser, Debug)]
#[command(
    name = "sst-dump",
    about = "Inspect / verify a single coordinode-lsm-tree SST file",
    version
)]
struct Cli {
    /// Path target, interpreted per subcommand:
    /// - an SST file (typically `<dir>/tables/<id>`) for `verify`, `hex`,
    ///   `properties`, `index-dump`, `dump`, `filter-stats`
    /// - the DB **directory** (the tree root containing `tables/`) for `repair`
    path: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Walk every block in the file, verify per-block XXH3 checksums,
    /// print a summary. Exits non-zero if any block or section is
    /// corrupt.
    Verify {
        /// Print every per-block error individually instead of just a
        /// count + the first three.
        #[arg(long)]
        verbose: bool,
    },

    /// Raw hex dump of a region of the file. If the region starts on
    /// a `Header`-prefixed block boundary (as reported by `verify` or
    /// derived from a TOC offset), the header is decoded and printed
    /// before the hex bytes for context. Useful for inspecting a
    /// specific block flagged as `HeaderCorrupted` / `DataCorrupted`
    /// without spinning up a `Tree`.
    Hex {
        /// Byte offset into the file where the dump starts. Typically
        /// a value reported by `verify --verbose` or a TOC section
        /// start position.
        offset: u64,

        /// How many bytes to dump (max 1 MiB). Defaults to 256, which
        /// covers a `Header` plus a few payload lines worth of
        /// context.
        #[arg(long, default_value_t = HEX_DEFAULT_LEN)]
        len: u64,

        /// Skip the `Header` decode attempt and print only the raw
        /// hex. Use when the offset is known not to be a block
        /// boundary (e.g. mid-payload, raw-format section).
        #[arg(long)]
        no_header: bool,
    },

    /// Print the SST's stored metadata: table id, key range, KV /
    /// tombstone counts, data / index block counts, compression
    /// codecs, and creation timestamp. Reads the on-disk meta block
    /// directly (with MID-mirror fallback per #295); does not open a
    /// live `Tree` or touch the manifest.
    Properties,

    /// Print the SST's top-level index (TLI) entries: one row per
    /// pointed-at block with its `end_key`, file `offset`, on-disk
    /// `size`, and the highest `seqno` it covers. For full-index
    /// tables each row corresponds to a data block; for
    /// partitioned-index tables each row corresponds to a sub-index
    /// leaf block (one further indirection from data blocks). Useful
    /// for diagnosing range-read fan-out and verifying the TLI
    /// matches what `verify` walked. Reads the TLI directly (with
    /// tail-mirror fallback per #296); does not open a live `Tree`.
    IndexDump,

    /// Stream every KV entry from the SST to stdout, one per line.
    /// Honours `--from` / `--to` key bounds (inclusive lower,
    /// exclusive upper, matching standard Rust range semantics) and
    /// caps output at `--max=N` entries when set. With `--keys-only`,
    /// skips the value column entirely. Only full-index SSTs are
    /// supported (the index is a single block; the data section
    /// itself can have any number of data blocks); partitioned-index
    /// SSTs exit non-zero (see `index-dump` for the layout signal).
    /// Reads blocks streamingly: memory cost stays at one data block
    /// regardless of SST size.
    ///
    /// **Comparator caveat (only when `--from` / `--to` is set).**
    /// A bounds-free `dump` walks every entry sequentially in
    /// on-disk order and works for any comparator — the iteration
    /// itself is positional, not comparator-driven. The
    /// `--from` / `--to` filters, however, compare keys bytewise
    /// against the supplied bounds and the upper bound break-out
    /// assumes on-disk order matches bytewise order. That holds for
    /// the default lexicographic comparator but not for arbitrary
    /// custom user comparators: with a custom comparator and
    /// `--from` / `--to` set, the early break can stop before all
    /// qualifying entries are emitted, and the bounds themselves
    /// won't filter to the semantic range the caller had in mind.
    /// Use the owning tree's regular read APIs for range-bounded
    /// reads on custom-comparator SSTs.
    Dump {
        /// Lower key bound (inclusive). Entries with `key >= --from`
        /// are emitted. Without this flag, the walk starts from the
        /// smallest key in the SST.
        #[arg(long)]
        from: Option<String>,

        /// Upper key bound (exclusive). Entries with `key < --to` are
        /// emitted. Without this flag, the walk ends at the largest
        /// key in the SST.
        #[arg(long)]
        to: Option<String>,

        /// Cap on entries emitted. The walk stops after `--max=N`
        /// entries pass the `--from` / `--to` filters even if more
        /// would otherwise have qualified.
        #[arg(long)]
        max: Option<u64>,

        /// Omit the value column from the output, printing only the
        /// keys (one per line, still wrapped in `format_key`'s
        /// escape rules). Useful when only key enumeration is
        /// needed and values are large.
        #[arg(long)]
        keys_only: bool,
    },

    /// Rebuild a missing or corrupt `MANIFEST` from the SST files on
    /// disk. Here the leading path argument is the DB **directory**
    /// (not a single SST). Scans `<db-dir>/tables`, reads each SST's
    /// own metadata, and writes a fresh manifest placing every
    /// recovered table at L0 (background compaction restructures it on
    /// the next open). Recent unlogged version edits (in-flight
    /// compactions, recent deletions) are lost; all readable data is
    /// preserved.
    ///
    /// Uses the default comparator and no encryption: a tree created
    /// with a custom comparator or with encryption must be repaired via
    /// the library `Config::repair` API with the matching config.
    /// A KV-separated (blob) tree is rebuilt with KV separation enabled so its
    /// blob files are recovered. Pass `--tree-type` to state which kind the
    /// store is; without it the type is inferred from `blobs/` holding files,
    /// which an empty or operator-created directory does not establish.
    Repair {
        /// Block-salvage SSTs that fail whole-file recovery instead of leaving
        /// them out: a fresh SST carrying the recoverable blocks takes the
        /// corrupt original's place. A salvaged table may be missing the key
        /// ranges of its corrupt blocks (a last-resort option).
        ///
        /// The original is DESTROYED when the replacement is committed: the
        /// commit renames the replacement onto the original's own path, so
        /// the damaged bytes are overwritten in place and kept nowhere. Copy
        /// the directory first if they are wanted for forensics.
        #[arg(long)]
        salvage: bool,

        /// Tree type to rebuild as: `standard` or `blob` (KV-separated).
        ///
        /// Repairing under the wrong type is not recoverable by another
        /// repair: a `blob` manifest over standard SSTs makes every later
        /// standard open fail, and the manifest it wrote is then clean, so a
        /// standard repair refuses it. When the manifest still loads, it
        /// supplies the type and this option is unnecessary. When it does
        /// not, the type is inferred from `blobs/` holding at least one file
        /// — an EMPTY `blobs/` proves nothing, and a directory an operator
        /// created beside a standard tree is not evidence either, so pass
        /// this explicitly whenever you know which one it is.
        #[arg(long, value_parser = ["standard", "blob"])]
        tree_type: Option<String>,
    },

    /// Print sizing stats for the SST's BuRR filter: on-disk filter
    /// section bytes, BuRR layer count, item count from meta, and
    /// approximate bits-per-key. Only single-block (full) filters
    /// are supported by this subcommand; partitioned-filter tables
    /// (`filter_tli` SFA section present) exit non-zero with a
    /// "not supported" error. Filter-less tables (no `filter`
    /// section at all) exit 0 with a "no filter installed" notice.
    FilterStats,

    /// Forensic structural dump of a single block WITHOUT the key. Reads the
    /// `Header` at `offset`, then dumps the block's structure as YAML (no
    /// decryption, no live process). The output adapts to the block:
    ///
    /// - **Encrypted block** (AAD-bound `MetadataFrame` envelope): prints the
    ///   cryptographic parameters — format version, suite, key epoch, block
    ///   type, compression, dict id, window log, block flags, nonce, AEAD tag,
    ///   ciphertext length. The inner zstd-block census is reported as `null`:
    ///   the compressed stream is sealed inside the AEAD ciphertext and cannot
    ///   be walked without the key.
    /// - **Non-encrypted block**: reports the plaintext structure. For a
    ///   zstd-compressed payload it walks the inner block chain key-free (no
    ///   decompression) and prints a per-block census — index, type
    ///   (raw / rle / compressed), on-disk content length, regenerated size
    ///   (for raw / rle), and the last-block flag — which localises a truncated
    ///   or malformed inner block in a large cold-tier frame. An uncompressed
    ///   payload is reported as non-zstd.
    ///
    /// Page-ECC presence is reported from the SST's own metadata when readable
    /// key-free (non-encrypted SSTs); an encrypted SST's ECC descriptor is
    /// sealed under AEAD and reported as `unknown`.
    ///
    /// Use when a production block fails to decode and on-call needs the
    /// block's structure without the key. The AAD-binding fields
    /// `tree_id` / `table_id` / `block_offset` are NOT stored on disk, so
    /// they are shown only if supplied via `--tree-id` / `--table-id`
    /// (block offset is the positional arg).
    DumpBlock {
        /// Byte offset of the block's `Header` in the file (e.g. a value
        /// reported by `verify --verbose` or a TOC section start).
        offset: u64,

        /// Owning tree id — not stored on disk; supplied from read
        /// context. Echoed in the output when provided.
        #[arg(long)]
        tree_id: Option<u64>,

        /// Owning table id — not stored on disk; supplied from read
        /// context. Echoed in the output when provided.
        #[arg(long)]
        table_id: Option<u64>,

        /// Also emit the AAD bytes (hex) an AEAD verify of this block would
        /// use, reconstructed from the on-disk metadata plus `--table-id`,
        /// for offline tag verification with an externally-held key. Requires
        /// `--table-id` (the only AAD-binding field not stored on disk; the
        /// v1 AAD binds neither `tree_id` nor the block offset).
        #[arg(long)]
        reconstruct_aad: bool,
    },

    /// Print how a columnar SST's values are encoded: for every page (one
    /// column's rows in one row page of a row group) its rows, its on-disk
    /// bytes and the expression the writer chose for it, then a summary per
    /// column and expression. The writer chooses per page by what the page
    /// costs to store and to read, so a surprising choice shows up here with
    /// the page it was made for. A row-major SST has no pages.
    ///
    /// Same out-of-band semantics as `properties`: no encryption, no zstd
    /// dictionary.
    Columns {
        /// Print only the per-column summary, not every page.
        #[arg(long)]
        summary: bool,
    },

    /// Salvage the readable data blocks of a (possibly corrupt) SST into a
    /// fresh SST at `<dest>`. Walks every data block, re-emits the ones that
    /// pass their checksum into a new file with fresh checksums / index /
    /// filter, and reports the key range of every block it had to drop. The
    /// `<path>` positional is the source SST. Exits non-zero when the salvage
    /// is refused (e.g. delete semantics cannot be preserved) or fails, or
    /// when nothing was recoverable.
    ///
    /// Like `repair`, this uses the DEFAULT comparator, no encryption, and no
    /// compression dictionary: a custom-comparator, encrypted, or
    /// dictionary-compressed source is not recovered faithfully here.
    Salvage {
        /// Destination path for the recovered SST (must not already exist).
        dest: PathBuf,
        /// Salvage a delete-bearing columnar SST whose positional delete
        /// bitmap cannot be applied (unreadable bitmap, or a bitmap whose
        /// positioning zone map is unreadable) by emitting EVERY row live.
        /// Positionally-deleted rows come back in the recovered SST, so this
        /// degradation is off by default and the salvage fails closed.
        #[arg(long)]
        allow_delete_resurrection: bool,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    match cli.command {
        Command::Verify { verbose } => run_verify(&cli.path, verbose),
        Command::Hex {
            offset,
            len,
            no_header,
        } => run_hex(&cli.path, offset, len, no_header),
        Command::Properties => run_properties(&cli.path),
        Command::IndexDump => run_index_dump(&cli.path),
        Command::Dump {
            from,
            to,
            max,
            keys_only,
        } => run_dump(&cli.path, from.as_deref(), to.as_deref(), max, keys_only),
        Command::FilterStats => run_filter_stats(&cli.path),
        Command::Repair { salvage, tree_type } => {
            run_repair(&cli.path, salvage, tree_type.as_deref())
        }
        Command::DumpBlock {
            offset,
            tree_id,
            table_id,
            reconstruct_aad,
        } => run_dump_block(&cli.path, offset, tree_id, table_id, reconstruct_aad),
        Command::Salvage {
            dest,
            allow_delete_resurrection,
        } => run_salvage(&cli.path, &dest, allow_delete_resurrection),
        Command::Columns { summary } => run_columns(&cli.path, summary),
    }
}

fn run_columns(path: &std::path::Path, summary: bool) -> ExitCode {
    let pages = match lsm_tree::inspect::read_column_encodings(path) {
        Ok(pages) => pages,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    if pages.is_empty() {
        println!("no column pages: the table is row-major");
        return ExitCode::SUCCESS;
    }
    // `offsets` is what a bytes column's page spends on where its values
    // start (its offset table, or the lengths replacing it), `-` where that
    // does not apply: the saving an encoding makes there is told apart from
    // the one it makes on the values. The expression comes last, as the one
    // field that may hold spaces.
    let offsets = |len: Option<u64>| len.map_or_else(|| "-".to_owned(), |len| len.to_string());
    if !summary {
        println!("group row_page column rows bytes offsets expression");
        for page in &pages {
            println!(
                "{} {} {} {} {} {} {}",
                page.group,
                page.row_page,
                page.column_id,
                page.rows,
                page.stored_len,
                offsets(page.offsets_len.map(|len| len as u64)),
                page.expression
            );
        }
        println!();
    }
    // Per column and expression, in column order and, within a column, most
    // pages first.
    #[derive(Default)]
    struct Totals {
        pages: u64,
        rows: u64,
        bytes: u64,
        offsets: Option<u64>,
    }
    let mut totals: std::collections::BTreeMap<(u16, String), Totals> =
        std::collections::BTreeMap::new();
    for page in &pages {
        let entry = totals
            .entry((page.column_id, page.expression.to_string()))
            .or_default();
        entry.pages += 1;
        entry.rows += u64::from(page.rows);
        entry.bytes += u64::from(page.stored_len);
        if let Some(len) = page.offsets_len {
            entry.offsets = Some(entry.offsets.unwrap_or(0) + len as u64);
        }
    }
    println!("column pages rows bytes offsets expression");
    let mut rows: Vec<_> = totals.into_iter().collect();
    rows.sort_by(|((ca, _), a), ((cb, _), b)| ca.cmp(cb).then(b.pages.cmp(&a.pages)));
    for ((column, expression), total) in rows {
        println!(
            "{column} {} {} {} {} {expression}",
            total.pages,
            total.rows,
            total.bytes,
            offsets(total.offsets)
        );
    }
    ExitCode::SUCCESS
}

/// Whether `blobs/` holds something that can actually BE a blob file.
///
/// Only a name the recovery path would parse as a blob id counts: an operator's
/// notes, a backup marker or a `.DS_Store` are regular files too, and treating
/// them as evidence rebuilds a standard store as a blob one, which no later
/// repair can undo.
///
/// # Errors
///
/// A missing `blobs/` answers `false` (conclusive: there is no blob directory).
/// Every other failure PROPAGATES: an unreadable directory means the scan could
/// not answer, and guessing publishes a tree type the store is then stuck with.
fn infer_blob_tree(db_dir: &std::path::Path) -> std::io::Result<bool> {
    let entries = match std::fs::read_dir(db_dir.join("blobs")) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if !entry.path().is_file() {
            continue;
        }
        // The name is not the evidence. Blob recovery parses the NAME as the
        // id, so a name that does not parse is certainly not a blob file, but
        // one that does may still be unrelated junk (an operator backup called
        // `0`). Only a file the blob reader can actually parse proves the tree
        // is blob-backed.
        if entry
            .file_name()
            .to_str()
            .is_none_or(|n| n.parse::<u64>().is_err())
        {
            continue;
        }
        match lsm_tree::inspect::is_blob_file(&entry.path()) {
            Ok(true) => return Ok(true),
            Ok(false) => {}
            // An unreadable candidate leaves the scan unable to answer, the
            // same as an unreadable directory above.
            Err(e) => return Err(std::io::Error::other(e.to_string())),
        }
    }
    Ok(false)
}

fn run_repair(db_dir: &std::path::Path, salvage: bool, tree_type: Option<&str>) -> ExitCode {
    use lsm_tree::{Config, KvSeparationOptions, SequenceNumberCounter};

    let mut config = Config::new(
        db_dir,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    );

    // Repairing under the wrong tree type traps the store: a blob manifest
    // over standard SSTs fails every later standard open, and the manifest it
    // committed is clean, so a standard repair declines to touch it. The
    // caller's word beats any guess. Without one, `blobs/` is evidence only
    // when it actually HOLDS blob files — an empty directory (or one an
    // operator created beside a standard tree) says nothing about what was
    // persisted. The separation options only affect future writes, so
    // defaults are fine for recovery.
    let blob_tree = match tree_type {
        Some("blob") => true,
        Some("standard") => false,
        // `value_parser` restricts the flag to those two, so anything else
        // here is the absent case.
        _ => match infer_blob_tree(db_dir) {
            Ok(inferred) => {
                if inferred {
                    println!(
                        "tree type:     blob (inferred: blobs/ holds a blob file; pass \
                         --tree-type to override)"
                    );
                }
                inferred
            }
            // The scan could not answer. Publishing a tree type on a guess is
            // not recoverable by another repair, so stop and let the operator
            // retry once the fault clears, or state the type outright.
            Err(e) => {
                eprintln!(
                    "cannot determine the tree type: reading {}/blobs failed ({e}). \
                     Fix the access error and retry, or pass --tree-type.",
                    db_dir.display(),
                );
                return ExitCode::FAILURE;
            }
        },
    };
    if blob_tree {
        config = config.with_kv_separation(Some(KvSeparationOptions::default()));
    }

    let report = match config.repair_with_salvage(salvage) {
        Ok(report) => report,
        // The manifest IS committed here and this report is its only copy: a
        // retry finds the healthy manifest, runs no repair and produces no
        // report at all, so discarding it would leave an external-WAL operator
        // with no lost-coverage or full-history reconciliation instructions.
        // Print it exactly as a successful repair's, then report the failure.
        Err(lsm_tree::Error::RepairedButUnopened { report, cause }) => {
            print_report(&report, db_dir);
            println!("status:        manifest rebuilt, but reopening it failed");
            eprintln!("repair committed the manifest but the follow-up open failed: {cause}");
            return ExitCode::FAILURE;
        }
        Err(err) => {
            eprintln!("repair failed: {err}");
            return ExitCode::FAILURE;
        }
    };

    print_report(&report, db_dir);
    println!("status:        manifest rebuilt");

    ExitCode::SUCCESS
}

/// Prints everything a completed repair reports, including its write-ahead-log
/// replay obligation. Shared by the success path and the committed-but-unopened
/// failure, which carries the same report and owes the operator the same
/// instructions.
fn print_report(report: &lsm_tree::RepairReport, db_dir: &std::path::Path) {
    println!("db dir:        {}", db_dir.display());
    println!("method:        {}", report.method);
    println!("recovered:     {}", report.recovered);
    println!("salvaged:      {}", report.salvaged);
    println!("unreadable:    {}", report.unreadable);
    for (path, reason) in &report.unreadable_files {
        println!("  skipped {} — {reason}", path.display());
    }
    // No loss, but the reason can matter: rows a compaction filter removed may
    // be readable again.
    println!("left out:      {}", report.excluded_files.len());
    for (path, reason) in &report.excluded_files {
        println!("  left out {}: {reason}", path.display());
    }
    if !report.blob_files_salvaged.is_empty() {
        println!("blob salvage:  {}", report.blob_files_salvaged.len());
        for (path, note) in &report.blob_files_salvaged {
            println!("  salvaged {} — {note}", path.display());
        }
    }
    for warning in &report.warnings {
        println!("warning:       {warning}");
    }
    print_wal_replay_obligation(report);
}

/// Prints what an external write-ahead log must replay after this repair.
///
/// A repair that drops or lossily salvages a table regresses persisted state
/// BELOW the log's trim watermark, so the usual "replay the tail" is not
/// enough — and an operator reading only `status: manifest rebuilt` would
/// stop there and leave superseded or deleted values visible. The obligation
/// is therefore printed on every repair, including the common case where it
/// is nothing.
fn print_wal_replay_obligation(report: &lsm_tree::RepairReport) {
    use lsm_tree::WalReplayScope;

    let scope = report.wal_replay_scope();
    match scope {
        WalReplayScope::TailOnly => {
            println!("wal replay:    tail only (no coverage was lost)");
        }
        WalReplayScope::LostUpTo(bound) => {
            println!(
                "wal replay:    REQUIRED — besides the usual tail, reconcile every retained \
                 record whose key falls in a range below and whose seqno is at or below {bound}",
            );
        }
        // An unscopable loss has NEITHER a seqno bound NOR a key range: its
        // metadata never parsed, so nothing localizes the damage. Telling the
        // operator to work through "the ranges below" would have them replay
        // the known ranges only — or nothing at all when that list is empty.
        WalReplayScope::FullHistory if !report.unknowable_losses.is_empty() => {
            println!(
                "wal replay:    REQUIRED — a loss could not be localized at all: reconcile \
                 every retained record across the ENTIRE KEYSPACE, in ONE pass (iterating \
                 the ranges below on top of it would subtract the same survivors twice), \
                 with the retention floor not known",
            );
        }
        WalReplayScope::FullHistory => {
            println!(
                "wal replay:    REQUIRED — a loss could not be scoped by seqno, so reconcile \
                 the ENTIRE retained history of the ranges below",
            );
        }
    }
    // "Reconcile", not "replay": a merge OPERAND that survived the repair and
    // is applied again is FOLDED TWICE and silently changes the value. The
    // surviving operands must be subtracted first, and a folded chain leaves
    // none to subtract: which survivors stand for the older records is told by
    // the retention floor.
    if scope != WalReplayScope::TailOnly {
        println!(
            "               merge operands are NOT blindly replayable: subtract the survivors \
             from Tree::scan_since_seqno_in_range first, and leave out the older records a \
             surviving value, point tombstone or range tombstone over their key stands for:",
        );
        println!(
            "                 floor known and above 0: a value, point tombstone or range tombstone \
             at or below it stands for them, one above it does not",
        );
        println!("                 floor known to be 0: none stands for any");
        println!(
            "                 floor not known: every value, point tombstone or range tombstone \
             stands for them",
        );
        println!(
            "                 a surviving weak delete stands for none: replay the put it pairs with",
        );
        println!(
            "                 a surviving merge operand stands for no older one, unless the \
             merge operator composes operands: the full procedure has the log decide such a key",
        );
    }
    // The tail above the watermark W, whatever was lost: an earlier replay
    // that died before it was acknowledged may have flushed a part of it.
    println!(
        "               leave out of the tail the merge operands Tree::scan_since_seqno(W + 1) \
         delivers: an earlier replay cut short may have applied them",
    );
    println!(
        "               replay an operand all the same if a put or delete of its key and seqno, \
         a weak delete included, is replayed: that write hides the operand that survived",
    );
    println!(
        "               after the replay, flush and run a major compaction, both at GC watermark \
         0 and without a compaction filter, before the first read; it is done once every \
         table is in the last level and, with deferred flushes or compactions, \
         persist_flushes returned Ok",
    );
    println!("               full procedure: docs/external-wal.md, Replay after repair");
    for (path, lo, hi, bound) in &report.lost_coverage {
        let bound = match bound {
            Some(b) => format!("seqno <= {b}"),
            None => "seqno bound lost".to_string(),
        };
        println!(
            "  lost {} — {} .. {} ({bound})",
            path.display(),
            format_key(lo),
            format_key(hi),
        );
    }
    for path in &report.unknowable_losses {
        println!(
            "  unscopable {} — its metadata never parsed, so neither the affected key range \
             nor a seqno bound is known",
            path.display(),
        );
    }
}

fn run_salvage(
    source: &std::path::Path,
    dest: &std::path::Path,
    allow_delete_resurrection: bool,
) -> ExitCode {
    use std::sync::Arc;

    let fs: Arc<dyn lsm_tree::fs::Fs> = Arc::new(lsm_tree::fs::StdFs);
    let options = lsm_tree::salvage::SalvageOptions {
        allow_delete_resurrection,
        ..lsm_tree::salvage::SalvageOptions::default()
    };
    let report = match lsm_tree::salvage::salvage_sst_with_options(
        source,
        dest.to_path_buf(),
        &fs,
        &options,
    ) {
        Ok(report) => report,
        Err(err) => {
            eprintln!("salvage failed: {err}");
            return ExitCode::FAILURE;
        }
    };

    println!("source:          {}", source.display());
    match &report.salvaged_path {
        Some(p) => println!("salvaged to:     {}", p.display()),
        None => println!("salvaged to:     (nothing recoverable)"),
    }
    println!("blocks total:    {}", report.blocks_total);
    println!("blocks salvaged: {}", report.blocks_salvaged);
    println!("blocks dropped:  {}", report.dropped.len());
    println!("entries:         {}", report.entries_salvaged);
    for d in &report.dropped {
        let range = match &d.key_range {
            Some((lo, hi)) => format!(
                "[{}..={}]",
                String::from_utf8_lossy(lo.as_ref()),
                String::from_utf8_lossy(hi.as_ref()),
            ),
            None => "(range unknown)".to_string(),
        };
        println!(
            "  dropped {} block @ offset {} {range}: {:?}",
            String::from_utf8_lossy(&d.section),
            d.offset,
            d.reason,
        );
    }

    // Warn ONLY when the opt-in actually resurrected positionally-deleted rows
    // (an unappliable delete mask that the flag let through), not merely because
    // the flag was passed.
    if report.delete_rows_resurrected {
        println!(
            "warning:         --allow-delete-resurrection re-emitted positionally-deleted \
             rows LIVE (the delete mask could not be applied faithfully)"
        );
    }

    // Check the destination FIRST: `is_complete()` (nothing dropped) is true even
    // when every block was wholly deleted, in which case no file is written and
    // `<dest>` does not exist. Reporting "fully recovered" then would tell
    // automation the destination is ready when the command produced none.
    if report.salvaged_path.is_none() {
        println!("status:          nothing recoverable");
        ExitCode::FAILURE
    } else if report.is_complete() {
        println!("status:          fully recovered");
        ExitCode::SUCCESS
    } else {
        println!(
            "status:          partially recovered ({} block(s) dropped)",
            report.dropped.len(),
        );
        ExitCode::SUCCESS
    }
}

fn run_verify(path: &std::path::Path, verbose: bool) -> ExitCode {
    let report = verify_sst_file(path);

    println!("file:           {}", path.display());
    println!("blocks scanned: {}", report.blocks_scanned);
    println!("errors:         {}", report.errors.len());
    println!("warnings:       {}", report.warnings.len());
    // Warnings are non-fatal but must never be silent: each one names a
    // surface the walk could NOT fully check, and a consumer treating a bare
    // "OK" as "everything verified" would be misled.
    for warning in &report.warnings {
        match warning {
            BlockVerifyWarning::UnrecognizedEcc { table_id, path } => println!(
                "  [warning] UnrecognizedEcc: table {table_id} at {}: ECC descriptor \
                 not recognized by this build; ECC verification skipped",
                path.display(),
            ),
            BlockVerifyWarning::ParityUnverifiable { table_id, path } => println!(
                "  [warning] ParityUnverifiable: table {table_id} at {}: recognized \
                 ECC scheme but this build carries no ECC codecs; parity not verified",
                path.display(),
            ),
            BlockVerifyWarning::EccCodecSuspect { table_id, path } => println!(
                "  [warning] EccCodecSuspect: table {table_id} at {}: the reported \
                 parity mismatches match no trailer at all, which looks like a \
                 mis-identified scheme rather than rot; recompact to re-stamp it \
                 before suspecting the hardware",
                path.display(),
            ),
            BlockVerifyWarning::EccDescriptorsUnreadable { table_id, path } => println!(
                "  [warning] EccDescriptorsUnreadable: table {table_id} at {}: \
                 neither ECC descriptor is readable; the blocks were walked under \
                 a parity-less layout read off the file itself, so they verified, \
                 but only a rewrite re-stamps a valid descriptor",
                path.display(),
            ),
            // `BlockVerifyWarning` is `#[non_exhaustive]` upstream; surface
            // future variants through their Debug form rather than dropping
            // them.
            other => println!("  [warning] {other:?}"),
        }
    }

    if report.is_ok() {
        println!("status:         OK");
        return ExitCode::SUCCESS;
    }

    // No per-block errors, yet not OK: a whole section was skipped unwalked
    // (an unrecognized ECC descriptor forced the walk past its data blocks).
    // That is not proof of corruption, but it is not a verified file either —
    // report it as its own non-success verdict.
    if report.errors.is_empty() && report.incomplete {
        println!("status:         INCOMPLETE (a section was skipped unverified)");
        return ExitCode::FAILURE;
    }

    println!("status:         CORRUPT");
    println!();

    let to_show: usize = if verbose { report.errors.len() } else { 3 };
    for (idx, err) in report.errors.iter().take(to_show).enumerate() {
        // Show each error with its variant tag so consumers grep'ing
        // for a specific failure mode (HeaderCorrupted, DataCorrupted,
        // DataReadError, EccParityMismatch, TocCorrupted,
        // SstFileUnreadable) get a stable anchor. The Display impl
        // includes file path + offset + a human reason.
        let kind = match err {
            BlockVerifyError::SstFileUnreadable { .. } => "SstFileUnreadable",
            BlockVerifyError::HeaderCorrupted { .. } => "HeaderCorrupted",
            BlockVerifyError::DataCorrupted { .. } => "DataCorrupted",
            BlockVerifyError::DataReadError { .. } => "DataReadError",
            BlockVerifyError::EccParityMismatch { .. } => "EccParityMismatch",
            BlockVerifyError::TocCorrupted { .. } => "TocCorrupted",
            // `BlockVerifyError` is `#[non_exhaustive]` upstream — a
            // future lib release can add new variants without bumping
            // the tool's major version. Unknown variants fall back to
            // their `Display` impl with a generic tag.
            _ => "Unknown",
        };
        println!("  [{idx}] {kind}: {err}");
    }

    if !verbose && report.errors.len() > to_show {
        println!(
            "  ... {} more (use --verbose to see all)",
            report.errors.len() - to_show
        );
    }

    ExitCode::FAILURE
}

fn run_hex(path: &std::path::Path, offset: u64, len: u64, no_header: bool) -> ExitCode {
    if len == 0 {
        eprintln!("error: --len must be > 0");
        return ExitCode::FAILURE;
    }
    if len > HEX_MAX_LEN {
        eprintln!("error: --len {len} exceeds maximum of {HEX_MAX_LEN} bytes (1 MiB)");
        return ExitCode::FAILURE;
    }

    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("error: open {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };

    let file_size = match file.metadata().map(|m| m.len()) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: stat {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };

    if offset >= file_size {
        eprintln!(
            "error: offset {offset} is past end of file ({file_size} bytes); nothing to dump"
        );
        return ExitCode::FAILURE;
    }

    // Clamp the requested length to bytes-actually-available so a
    // `--len 256` at the file tail dumps the partial tail rather
    // than EOF-erroring out. The caller sees the actual byte count
    // in the header line below.
    let available = file_size - offset;
    let read_len = len.min(available);

    if let Err(e) = file.seek(SeekFrom::Start(offset)) {
        eprintln!("error: seek to {offset}: {e}");
        return ExitCode::FAILURE;
    }

    // `read_len` is bounded by `HEX_MAX_LEN` (1 MiB) above, so the
    // `usize` cast is safe on any platform we target. `read_exact`
    // is strict: a short read fails the call, and we exit non-zero
    // without dumping anything. Short reads are not possible on the
    // happy path because `read_len = min(len, file_size - offset)`
    // is already bounded by bytes-actually-on-disk above, so the
    // only way `read_exact` can short-read is mid-call truncation
    // of the file by another process or a real I/O error — both
    // are reportable failures, not partial-dump scenarios.
    let mut buf = vec![0u8; read_len as usize];
    if let Err(e) = file.read_exact(&mut buf) {
        eprintln!("error: read {read_len} bytes at {offset}: {e}");
        return ExitCode::FAILURE;
    }

    println!("file:           {}", path.display());
    println!("file size:      {file_size} bytes");
    println!("offset:         {offset} (0x{offset:08x})");
    println!("dumped:         {read_len} bytes (requested {len})");

    // Attempt header decode unless the caller asked us to skip it
    // (offset known not to be a block boundary) or the buffer is
    // shorter than a serialized header.
    if !no_header && read_len as usize >= Header::MIN_LEN {
        let mut header_reader = &buf[..];
        match Header::decode_from(&mut header_reader) {
            Ok(header) => {
                println!("header:");
                println!("  block_type:          {:?}", header.block_type);
                println!("  data_length:         {} bytes", header.data_length,);
                println!(
                    "  uncompressed_length: {} bytes",
                    header.uncompressed_length,
                );
                // As stored: a table block's XXH3 bound to its table id and
                // offset, so it equals the payload's XXH3 only when unbound.
                println!("  stored checksum:     {:?}", header.stored_checksum);
            }
            Err(e) => {
                // Decode failure is informational — the caller may be
                // dumping a non-header byte range deliberately. Print
                // the error so the operator knows the structural
                // shape didn't match, then continue with the raw hex.
                println!("header:         decode failed ({e}); printing raw bytes only");
            }
        }
    } else if no_header {
        println!("header:         skipped (--no-header)");
    } else {
        println!(
            "header:         skipped (only {read_len} bytes available, \
             header is at least {} bytes)",
            Header::MIN_LEN,
        );
    }

    println!();
    hex_dump(offset, &buf);

    ExitCode::SUCCESS
}

/// Prints a classic xxd-style hex+ASCII dump of `buf`, with each
/// line annotated with the absolute file offset (= `base_offset`
/// plus the line's index within `buf`).
fn hex_dump(base_offset: u64, buf: &[u8]) {
    const BYTES_PER_LINE: usize = 16;

    for (i, chunk) in buf.chunks(BYTES_PER_LINE).enumerate() {
        // Per-line absolute file offset. `i * BYTES_PER_LINE` cannot
        // overflow because `buf.len()` is bounded by `HEX_MAX_LEN`
        // (1 MiB) by the caller's clamp above.
        let line_offset = base_offset + (i * BYTES_PER_LINE) as u64;
        print!("{line_offset:08x}  ");

        // Hex bytes, padded to keep the ASCII column aligned even on
        // the final short line.
        for j in 0..BYTES_PER_LINE {
            if let Some(b) = chunk.get(j) {
                print!("{b:02x} ");
            } else {
                print!("   ");
            }
            if j == 7 {
                // Extra space at the half-line to match `xxd`'s
                // convention and make 8-byte alignment visible.
                print!(" ");
            }
        }

        // ASCII gutter: printable ASCII or `.` for everything else
        // (including the high-bit-set range, which is rarely useful
        // and clutters output).
        print!(" |");
        for b in chunk {
            let c = if (0x20..0x7f).contains(b) {
                *b as char
            } else {
                '.'
            };
            print!("{c}");
        }
        println!("|");
    }
}

fn run_properties(path: &std::path::Path) -> ExitCode {
    let props = match read_table_properties(path) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: read properties of {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };

    println!("file:                {}", path.display());
    println!("table_id:            {}", props.id);
    println!("file_size:           {} bytes", props.file_size);
    println!(
        "created_at:          {} ns since Unix epoch",
        props.created_at_nanos
    );
    println!(
        "key_range:           min={} max={}",
        format_key(&props.min_key),
        format_key(&props.max_key),
    );
    println!("item_count:          {}", props.item_count);
    println!("tombstone_count:     {}", props.tombstone_count);
    println!("weak_tombstones:     {}", props.weak_tombstone_count);
    println!("weak_reclaimable:    {}", props.weak_tombstone_reclaimable,);
    println!("data_block_count:    {}", props.data_block_count);
    println!("index_block_count:   {}", props.index_block_count);
    println!("data_compression:    {:?}", props.data_block_compression,);
    println!("index_compression:   {:?}", props.index_block_compression,);
    println!("damaged_ranges:      {}", props.damaged_range_count);
    println!("damaged_values:      {}", props.damaged_value_count);

    ExitCode::SUCCESS
}

fn run_index_dump(path: &std::path::Path) -> ExitCode {
    let entries = match read_top_level_index_entries(path) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("error: read TLI of {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };

    println!("file:                {}", path.display());
    println!("tli_entry_count:     {}", entries.len());
    println!();

    if entries.is_empty() {
        return ExitCode::SUCCESS;
    }

    // Header row. Numeric columns are right-aligned (`{:>...}`) so
    // u64 / u32 values stack cleanly under their headers; widths
    // chosen so a 64-bit offset (up to 20 digits) and u32 size (up
    // to 10) line up against a typical key prefix without crowding.
    // Keys can be arbitrarily long; place `end_key` last so
    // wrap-around doesn't mis-align the numeric columns.
    println!(
        "{:>5}  {:>20}  {:>10}  {:>20}  end_key",
        "#", "offset", "size", "seqno",
    );
    for (i, e) in entries.iter().enumerate() {
        println!(
            "{:>5}  {:>20}  {:>10}  {:>20}  {}",
            i,
            e.offset,
            e.size,
            e.seqno,
            format_key(&e.end_key),
        );
    }

    ExitCode::SUCCESS
}

fn run_dump(
    path: &std::path::Path,
    from: Option<&str>,
    to: Option<&str>,
    max: Option<u64>,
    keys_only: bool,
) -> ExitCode {
    let iter = match iter_data_block_entries(path) {
        // Propagate `--keys-only` into the iterator itself: it then
        // yields entries with `value: Vec::new()` and skips the
        // per-entry `Slice::to_vec()` allocation entirely. Net
        // saving on a values-heavy SST is the full data-section
        // value byte count.
        Ok(it) if keys_only => it.keys_only(),
        Ok(it) => it,
        Err(lsm_tree::Error::Io(io_err))
            if io_err.kind() == lsm_tree::io::ErrorKind::Unsupported =>
        {
            // Partitioned-index SSTs surface here. Same pattern as
            // `filter-stats` for partitioned filters: print a
            // user-facing "not supported" message that names the
            // distinguishing on-disk signal so an operator can
            // confirm via `index-dump` or a hex dump of the SFA TOC.
            eprintln!(
                "error: dump not supported for {}: {io_err} \
                 (look for an `index` section in the SFA TOC to confirm)",
                path.display(),
            );
            return ExitCode::FAILURE;
        }
        Err(e) => {
            // `iter_data_block_entries` covers more than just the
            // initial file-open: it also walks the SFA trailer, the
            // meta block, the TLI, and validates the data-block
            // layout. Any of those can fail here, so the generic
            // bucket message uses "iter entries" instead of "open"
            // to avoid suggesting the failure was at File::open
            // when it might have been an SFA trailer mismatch or a
            // meta-block decode error.
            eprintln!("error: iter entries from {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };

    // Bounds as byte slices for direct comparison against entry
    // keys (which are `Vec<u8>`). The CLI takes them as &str so the
    // common alphanumeric case is ergonomic; non-UTF-8 keys can't be
    // expressed on the command line without an escape mechanism,
    // which we deliberately don't ship in this first pass — point
    // users at a follow-up if they need it.
    let from_bytes = from.map(str::as_bytes);
    let to_bytes = to.map(str::as_bytes);

    // If the bounds collapse to an empty range bytewise (`--from >=
    // --to` with both set), the walk would scan up to `from` only to
    // immediately break on the upper bound: a forged-empty range
    // could trigger a full-SST scan with zero output. Short-circuit
    // up front and exit 0 with no output. The match condition stays
    // a bytewise comparison for parity with the in-loop checks; the
    // comparator caveat in the subcommand docstring covers
    // custom-comparator SSTs.
    if let (Some(lo), Some(hi)) = (from_bytes, to_bytes)
        && lo >= hi
    {
        return ExitCode::SUCCESS;
    }

    let mut emitted: u64 = 0;
    let cap = max.unwrap_or(u64::MAX);

    // `--max 0` is a "no output ever" request. The iterator
    // construction above already paid for the SFA trailer / meta /
    // TLI reads (those are needed regardless to know whether the
    // layout is even supported), but the in-loop `emitted >= cap`
    // check would still pull the FIRST data block off disk before
    // breaking. Short-circuit here so a `--max 0` invocation costs
    // zero data-block I/O on top of the unavoidable index reads.
    if cap == 0 {
        return ExitCode::SUCCESS;
    }

    // Pull the iterator manually instead of `for item in iter` so the
    // `emitted < cap` check can gate the `iter.next()` call itself.
    // With the `for` form, the cap check ran AFTER pulling and decoding
    // the next entry; in the worst case (cap falls on a block boundary)
    // that triggered an extra data-block read + decompression after the
    // cap was already reached. The while-let form short-circuits before
    // pulling.
    //
    // Output is buffered through a single locked stdout BufWriter and
    // each entry emits exactly one `writeln!` so a million-entry SST
    // dump doesn't pay one stdout lock + one syscall per print call.
    // Write errors can surface in two places: per-line `writeln!`
    // calls (handled below via `line_result`) and the explicit
    // `out.flush()` at the end (which surfaces errors buffered
    // inside the BufWriter that would otherwise be swallowed by
    // BufWriter's Drop implementation).
    use std::io::Write as _;
    let stdout = std::io::stdout();
    let stdout_lock = stdout.lock();
    let mut out = std::io::BufWriter::new(stdout_lock);

    let mut iter = iter;
    while emitted < cap {
        let Some(item) = iter.next() else {
            break;
        };
        let entry = match item {
            Ok(e) => e,
            Err(e) => {
                eprintln!("error: read entry from {}: {e}", path.display());
                return ExitCode::FAILURE;
            }
        };

        // Lower bound check first because it's the more common
        // trim direction (operators usually want "from key X
        // onwards" rather than "everything below key Y").
        if let Some(lo) = from_bytes
            && entry.key.as_slice() < lo
        {
            continue;
        }
        if let Some(hi) = to_bytes
            && entry.key.as_slice() >= hi
        {
            // Keys are sorted in the SST; once we pass the upper
            // bound we're done. Break instead of continuing to
            // avoid walking the rest of the (potentially huge)
            // data section.
            break;
        }

        // One writeln! per emitted entry: BufWriter accumulates and
        // releases the bytes in larger flushes, and stdout is locked
        // once (above) for the whole walk instead of per-line.
        let line_result = if keys_only {
            writeln!(out, "{}", format_key(&entry.key))
        } else {
            // `key=value` separator-style — matches what most
            // RocksDB / LevelDB sst-dump variants emit and is the
            // easiest format for downstream `awk -F=` consumers.
            // Non-`Value` entries are annotated with a per-variant
            // suffix tag so operators can tell a real value from a
            // tombstone / merge operand / blob-pointer indirection
            // without separately inspecting the value bytes;
            // regular Value entries get the bare `=value` line so
            // the happy path stays grep-friendly.
            let suffix = match entry.value_type {
                lsm_tree::ValueType::Value => "",
                lsm_tree::ValueType::Tombstone => "\t# tombstone",
                lsm_tree::ValueType::WeakTombstone => "\t# weak-tombstone",
                lsm_tree::ValueType::MergeOperand => "\t# merge-operand",
                lsm_tree::ValueType::Indirection => "\t# indirection",
                lsm_tree::ValueType::CellRow => "\t# cell-row",
                lsm_tree::ValueType::DamagedValue => "\t# damaged-value",
            };
            writeln!(
                out,
                "{}={}{}",
                format_key(&entry.key),
                format_key(&entry.value),
                suffix,
            )
        };
        if let Err(e) = line_result {
            // Broken pipe (e.g. consumer piped through `head -n N`)
            // is the common case; report and exit cleanly rather
            // than panic-on-flush at function tail.
            eprintln!("error: write to stdout for {}: {e}", path.display());
            return ExitCode::FAILURE;
        }

        emitted = emitted.saturating_add(1);
    }

    // Surface a buffered-flush error to the operator instead of
    // letting BufWriter's Drop swallow it on the way out.
    if let Err(e) = out.flush() {
        eprintln!("error: flush stdout for {}: {e}", path.display());
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

fn run_filter_stats(path: &std::path::Path) -> ExitCode {
    let stats = match read_filter_stats(path) {
        Ok(s) => s,
        Err(lsm_tree::Error::FeatureUnsupported(marker)) => {
            // Partitioned-filter SSTs surface here. Match the typed
            // `FeatureUnsupported` variant directly so control flow
            // doesn't depend on a message-string substring; the
            // `marker` payload is the SFA section name the operator
            // can confirm via the TOC.
            eprintln!(
                "error: filter-stats not supported for {}: \
                 valid-but-unsupported layout (look for a `{marker}` \
                 section in the SFA TOC to confirm)",
                path.display(),
            );
            return ExitCode::FAILURE;
        }
        Err(e) => {
            eprintln!("error: read filter stats of {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };

    println!("file:                {}", path.display());
    let Some(stats) = stats else {
        println!("filter:              no filter section installed");
        return ExitCode::SUCCESS;
    };

    println!("filter_section_size: {} bytes", stats.filter_section_bytes);
    println!("layer_count:         {}", stats.layer_count);
    println!("item_count:          {}", stats.item_count);
    // Three decimals is enough resolution for diagnostic use without
    // implying false precision; bits-per-key for production filters
    // is typically in the 5-15 range, occasionally up to ~30 with
    // tight FPR targets, so the integer part is always small.
    println!("bits_per_key:        {:.3}", stats.bits_per_key);

    ExitCode::SUCCESS
}

/// Renders a user key as a single line, escaping non-printable bytes.
/// Output is always wrapped in double quotes. Printable ASCII
/// bytes (0x20..=0x7e) other than `"` and `\` are passed through
/// verbatim so the common "user-set alphanumeric prefix" stays
/// readable. `"` and `\` are escaped as `\"` and `\\` so the quoted
/// form round-trips unambiguously. Every other byte (control chars,
/// high-bit-set bytes) is rendered as a `\xNN` hex escape.
fn format_key(key: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";

    let mut out = String::with_capacity(key.len() + 2);
    out.push('"');
    for &b in key {
        match b {
            b'\\' => out.push_str("\\\\"),
            b'"' => out.push_str("\\\""),
            0x20..=0x7e => out.push(b as char),
            _ => {
                // Manual two-hex-char emit avoids `write!`'s `Result`
                // entirely. `String` writes are infallible but the
                // `write!` macro still returns `fmt::Result`, which
                // we previously discarded with `let _ = ...`; pushing
                // the chars directly is both clearer and slightly
                // faster (no formatter machinery).
                out.push('\\');
                out.push('x');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            }
        }
    }
    out.push('"');
    out
}

/// Lowercase hex string of `bytes`, no separators (for nonce / tag dumps).
fn hex_string(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        // Writing to a String is infallible; the Result is discarded
        // deliberately rather than unwrapped (clippy::unwrap_used).
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// Cap on the block payload the forensic dump will read, guarding against a
/// forged `Header.data_length` triggering a multi-GiB allocation. This is
/// compared against the full envelope length (`Header.data_length`), so it is
/// the 256 MiB encrypted-body cap PLUS the envelope framing overhead: a 47-byte
/// `MetadataFrame` (8-byte skippable header + 39-byte payload) and an 8-byte
/// `BodyFrame` header. Without the +55 a maximum-sized valid block would be
/// rejected.
const DUMP_BLOCK_MAX_PAYLOAD: u64 = 256 * 1024 * 1024 + 55;

/// Forensic structural dump of one encrypted block at `offset`, key-free.
///
/// Reads the block `Header` at `offset` (which leaves the cursor at the
/// payload), reads `data_length` payload bytes, and parses them as the
/// AAD-bound `MetadataFrame ‖ BodyFrame` envelope. Emits the cryptographic
/// parameters as YAML. No key is used and no plaintext is produced.
fn run_dump_block(
    path: &std::path::Path,
    offset: u64,
    tree_id: Option<u64>,
    table_id: Option<u64>,
    reconstruct_aad: bool,
) -> ExitCode {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("error: open {}: {e}", path.display());
            return ExitCode::FAILURE;
        }
    };
    if let Err(e) = file.seek(SeekFrom::Start(offset)) {
        eprintln!("error: seek to {offset}: {e}");
        return ExitCode::FAILURE;
    }
    let header = match Header::decode_from(&mut file) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("error: decode block header at offset {offset}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let data_len = u64::from(header.data_length);
    if data_len > DUMP_BLOCK_MAX_PAYLOAD {
        eprintln!(
            "error: block data_length {data_len} exceeds cap {DUMP_BLOCK_MAX_PAYLOAD}; \
             refusing to allocate (forged header?)"
        );
        return ExitCode::FAILURE;
    }
    // `Header::decode_from` consumed exactly the header bytes, so the file
    // cursor now sits at the start of the block payload.
    let mut payload = vec![0u8; data_len as usize];
    if let Err(e) = file.read_exact(&mut payload) {
        eprintln!("error: read {data_len}-byte block payload at offset {offset}: {e}");
        return ExitCode::FAILURE;
    }

    // YAML preamble common to both the encrypted and plaintext paths.
    println!("file: {}", format_key(path.to_string_lossy().as_bytes()));
    println!("block_offset: {offset}");
    println!("header_block_type: {:?}", header.block_type);

    // Branch on whether the payload parses as an AAD-bound encrypted envelope.
    // A non-encrypted block has no `MetadataFrame`; instead of erroring we dump
    // its plaintext structure (inner zstd-block census key-free). A *corrupt*
    // encrypted block also lands here — the plaintext path reports it as
    // non-encrypted / non-zstd, which is the honest signal without the key.
    match parse_encrypted_block_metadata(&payload) {
        Ok(meta) => {
            dump_encrypted_block(offset, &meta, &payload, tree_id, table_id, reconstruct_aad)
        }
        Err(_) => {
            if reconstruct_aad {
                // AAD reconstruction only applies to an AAD-bound encrypted
                // block; there is nothing to rebuild for a plaintext one.
                eprintln!(
                    "error: --reconstruct-aad requires an AAD-bound encrypted block; \
                     this block has no MetadataFrame envelope"
                );
                return ExitCode::FAILURE;
            }
            dump_plaintext_block(&payload)
        }
    }

    // Page ECC is a per-SST descriptor property reported from the SST's own
    // metadata, independent of the per-block envelope. Done last so it trails
    // the per-block dump.
    report_page_ecc(path, payload.len());

    ExitCode::SUCCESS
}

/// Dumps the AAD-bound encrypted envelope's cryptographic parameters (key-free)
/// and echoes the caller-supplied identity fields. The inner zstd-block census
/// is intentionally absent: the compressed frame lives inside the AEAD
/// ciphertext, which is opaque without the key.
fn dump_encrypted_block(
    offset: u64,
    meta: &lsm_tree::encryption::EncryptedBlockMetadata,
    payload: &[u8],
    tree_id: Option<u64>,
    table_id: Option<u64>,
    reconstruct_aad: bool,
) {
    // Spec §5.1 CompressionType registry.
    let compression = match meta.compression_type {
        0 => "None",
        1 => "Lz4",
        3 => "Zstd",
        4 => "ZstdDict",
        _ => "unknown",
    };

    println!("encrypted: true");
    println!("format_version: {}", meta.format_version);
    println!("suite: {:?}", meta.suite_id);
    println!("suite_byte: {}", meta.suite_id.as_byte());
    println!("key_epoch: {}", meta.key_epoch);
    println!("block_type_byte: {}", meta.block_type);
    println!("compression_type: {compression}");
    println!("compression_type_byte: {}", meta.compression_type);
    println!("dict_id: {}", meta.dict_id);
    println!("window_log: {}", meta.window_log);
    println!("block_flags: 0x{:02x}", meta.block_flags);
    println!("nonce: \"{}\"", hex_string(&meta.nonce));
    println!("aead_tag: \"{}\"", hex_string(&meta.aead_tag));
    println!("ciphertext_len: {}", meta.ciphertext_len);
    // The compressed stream is sealed inside the AEAD ciphertext, so a key-free
    // structural walk of the inner zstd blocks is impossible by construction.
    println!("inner_zstd_frame: null  # ciphertext opaque without the key");

    // tree_id / table_id / block_offset are AAD-binding but NOT stored on
    // disk (supplied from read context at decrypt time), so they are echoed
    // only when the operator passes them.
    println!("caller_supplied:");
    match tree_id {
        Some(t) => println!("  tree_id: {t}"),
        None => println!("  tree_id: null  # not on disk; pass --tree-id"),
    }
    match table_id {
        Some(t) => println!("  table_id: {t}"),
        None => println!("  table_id: null  # not on disk; pass --table-id"),
    }

    if reconstruct_aad {
        // The v1 AAD binds table_id (not tree_id, not block offset), so the
        // only caller-side input needed to rebuild it is --table-id.
        let Some(tid) = table_id else {
            eprintln!(
                "error: --reconstruct-aad requires --table-id (the AAD binds table_id, \
                 which is not stored on disk)"
            );
            // Caller still gets a non-zero exit via the missing field; we keep
            // the structural dump above so the operator sees the envelope.
            std::process::exit(1);
        };
        match reconstruct_block_aad(payload, tid) {
            Ok(aad) => println!("reconstructed_aad: \"{}\"", hex_string(&aad)),
            Err(e) => {
                eprintln!("error: reconstruct AAD at offset {offset}: {e:?}");
                std::process::exit(1);
            }
        }
    }
}

/// Dumps a non-encrypted block's plaintext structure. When the payload is a
/// zstd frame, walks its inner blocks key-free (no decompression) and prints
/// a per-block census; otherwise reports the payload as raw / non-zstd.
fn dump_plaintext_block(payload: &[u8]) {
    println!("encrypted: false");
    println!("payload_len: {}", payload.len());

    if !is_zstd_frame(payload) {
        // Raw (uncompressed), lz4, or a checked-KV layout: no zstd frame to
        // walk. The block's whole-payload XXH3-128 (in the Header) is the
        // integrity signal here; there is no inner structure to enumerate.
        println!("compression: none-or-non-zstd");
        println!("inner_zstd_frame: null  # payload is not a zstd frame");
        return;
    }

    println!("compression: zstd");
    let census = match census_zstd_frame(payload) {
        Ok(c) => c,
        Err(e) => {
            // A zstd magic with a malformed/truncated frame: report the parse
            // failure rather than a block list. This is itself a forensic
            // signal (the frame header or a block ran past EOF).
            println!("inner_zstd_frame: malformed  # {e}");
            return;
        }
    };

    println!("inner_zstd_frame:");
    println!("  frame_header_len: {}", census.frame_header_len);
    match census.window_size {
        Some(w) => println!("  window_size: {w}"),
        None => println!("  window_size: null"),
    }
    match census.dictionary_id {
        Some(d) => println!("  dictionary_id: {d}"),
        None => println!("  dictionary_id: null"),
    }
    match census.frame_content_size {
        Some(s) => println!("  frame_content_size: {s}"),
        None => println!("  frame_content_size: null"),
    }
    println!("  content_checksum: {}", census.content_checksum);
    println!("  block_count: {}", census.blocks.len());
    println!("  blocks:");
    for b in &census.blocks {
        let kind = match b.block_type {
            ZstdBlockType::Raw => "raw",
            ZstdBlockType::Rle => "rle",
            ZstdBlockType::Compressed => "compressed",
        };
        // Compressed blocks don't carry their regenerated size in the header.
        let decompressed = match b.decompressed_len {
            Some(n) => n.to_string(),
            None => "null".to_string(),
        };
        println!(
            "    - {{index: {}, type: {kind}, header_offset: {}, content_len: {}, \
             decompressed_len: {decompressed}, last: {}}}",
            b.index, b.header_offset, b.content_len, b.last,
        );
    }
}

/// Reports the SST's Page-ECC parity layout from its own metadata, and (when a
/// scheme is present) the per-block parity-trailer length for a `payload_len`
/// block. The SST's ECC descriptor lives in its meta block: readable key-free
/// for a non-encrypted SST, but sealed under AEAD for an encrypted one — in
/// which case the scheme is reported as unknown.
fn report_page_ecc(path: &std::path::Path, payload_len: usize) {
    match read_table_properties(path) {
        Ok(props) => match props.ecc_scheme {
            Some(scheme) => {
                println!("page_ecc: true");
                println!("ecc_recognized: {}", !props.ecc_unrecognized);
                match scheme {
                    EccSchemeInfo::Shard {
                        data_shards,
                        parity_shards,
                    } => println!("ecc_scheme: shard(data={data_shards}, parity={parity_shards})"),
                    EccSchemeInfo::Secded => println!("ecc_scheme: secded"),
                    // `EccSchemeInfo` is `#[non_exhaustive]`: a future lib
                    // release can add a scheme this tool predates. Report it
                    // generically rather than failing the dump.
                    _ => println!("ecc_scheme: unknown  # scheme newer than this tool"),
                }
                println!(
                    "ecc_parity_trailer_len: {}  # bytes trailing this block's payload on disk",
                    scheme.parity_trailer_len(payload_len),
                );
            }
            None => println!("page_ecc: false"),
        },
        Err(_) => {
            // Either an encrypted SST (meta sealed under AEAD, no provider here)
            // or an unreadable meta block. Report the limit honestly rather than
            // guessing.
            println!(
                "page_ecc: unknown  # SST meta not readable key-free \
                 (encrypted SSTs store the ECC descriptor under AEAD)"
            );
        }
    }
}
