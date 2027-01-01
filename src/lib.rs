// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

// no-std foundation: when the `std` feature is OFF the crate root opts into
// `no_std`. Default builds keep `std` enabled (file I/O, threading, system
// clock all live in `std`), so existing consumers see no behaviour change.
// The migration to a fully no-std-clean build is incremental. Two patterns
// coexist while the port is in progress:
//   1. Modules with std-only dependencies that have no consumers above the
//      `fs` / `version` / `tree` layer stay gated behind `#[cfg(feature =
//      "std")]` and are ported in isolation.
//   2. Modules whose std-only dependencies cascade through every consumer
//      (`manifest_blocks`, vendored `sfa`, others noted at their `pub mod`
//      site) remain UNCONDITIONAL today — gating them would require
//      `#[cfg]` annotations on dozens of call sites without changing the
//      no-std error count, because those call sites are themselves
//      std-bound for unrelated reasons. They migrate in lockstep with the
//      consumer layer rather than ahead of it.
// The CI job `no-std-check` exercises `cargo check --no-default-features
// --features alloc` against a real no-std target (`thumbv7em-none-eabihf`)
// and tracks remaining work via the error count, which must monotonically
// decrease across PRs.
#![cfg_attr(not(feature = "std"), no_std)]

//! Embedded LSM-tree storage engine.
//!
//! Provides keyed point reads, prefix and range scans, MVCC snapshots, block
//! and file-descriptor caching, and a configurable compaction subsystem. No
//! write-ahead log — durability is the caller's responsibility (`flush_active_memtable`
//! forces persistence when needed).
//!
//! ## Highlights
//!
//! - **AMQ filter**: `BuRR` (Bumped Ribbon Retrieval, Walzer & Dillinger 2022) for
//!   per-key and per-prefix membership checks. ~30% smaller filter blocks than a
//!   same-FPR Bloom filter, or ~10× tighter FPR at the same memory budget.
//! - **Compression**: pure-Rust zstd (incl. dictionary mode), LZ4, or none —
//!   per-table and per-level policy.
//! - **Encryption at rest**: AES-256-GCM block encryption with a caller-supplied
//!   key.
//! - **Range tombstones**: `delete_range` / `delete_prefix` (SST-encoded; the
//!   feature was added in disk format V4 and remains supported in the current
//!   V5 format — the V5 break extends the block header for per-block Reed-
//!   Solomon Page ECC, not the tombstone encoding).
//! - **Merge operators**: commutative-merge LSM operations with lazy resolution.
//! - **K/V separation (`BlobTree`)**: large-value workloads with automatic GC.
//! - **Pluggable `Fs`**: standard, in-memory, `io_uring`, or custom backends.
//! - **MVCC**: snapshot reads at a chosen `SeqNo`, custom `UserComparator`.
//! - **Concurrency**: thread-safe `BTreeMap`-like API.
//!
//! Keys: up to 65,535 bytes (`u16` length field). Values: up to 4,294,967,295
//! bytes (`u32` length field, `2³² − 1`). Larger keys and values
//! carry a proportional performance cost.
//!
//! ## Global allocator
//!
//! The `mimalloc` feature, off by default, installs mimalloc as the global
//! allocator of the binary the crate is built into. It keeps freed memory for
//! reuse where the system allocator of glibc returns the heap to the kernel
//! and faults it in again, which a process holding large values pays on every
//! pass: on a Linux host, sixteen 4 MiB values read in about a fifth of the
//! time, at 13% more peak memory; a store of small rows took about a third
//! more. A binary that sets its own `#[global_allocator]` leaves the feature
//! off: a program links only one.
//!
//! ## Quick start
//!
//! ```no_run
//! use lsm_tree::{AbstractTree, Config, SequenceNumberCounter};
//!
//! let folder = tempfile::tempdir().unwrap();
//! let seqno = SequenceNumberCounter::default();
//! let tree = Config::new(&folder, seqno.clone(), SequenceNumberCounter::default())
//!     .open()
//!     .unwrap();
//!
//! tree.insert("key", "value", seqno.next());
//! let value = tree.get("key", lsm_tree::SeqNo::MAX).unwrap();
//! assert_eq!(value.map(|v| v.to_vec()), Some(b"value".to_vec()));
//! ```
//!
//! ## On-disk format
//!
//! Current version: **V6**, the only one this engine reads or writes. Relative
//! to V5, which the 5.x releases write, the version snapshot names each
//! table's level and run in its own record, and the `BuRR` filter and
//! retrieval-locator sections use the packed solution layout; see
//! [`FormatVersion`] for the full list.
//!
//! The self-describing block types (`Meta` / `Manifest` / `ManifestFooter`)
//! carry a `block_flags` byte whose `ECC_PARITY` bit marks a per-block
//! Reed-Solomon parity trailer and whose `KV_CHECKSUM_FOOTER` bit marks a
//! per-entry checksum footer. SST block types (`Data` / `Index` / `Filter` /
//! `RangeTombstone`) keep the compact header WITHOUT that byte and derive
//! parity / footer presence from the per-SST meta descriptors
//! (`descriptor#page_ecc`, `descriptor#kv_checksum`). Any "byte-identical when
//! off" guarantee in the feature docs is within the current format and
//! payload-level (e.g. index entries when `seqno_in_index = false`), not a
//! cross-version equivalence.
//!
//! Earlier formats, V5 included, are not readable by this version and vice
//! versa. A V5 manifest is refused by the manifest version gate with
//! [`Error::InvalidVersion`] at `Tree::open` and at `Config::repair`, before
//! any section is parsed. Older manifests usually fail earlier, at the
//! manifest footer (see [`FormatVersion`]); the engine knows no earlier
//! layout, so it cannot tell such a manifest from a damaged one, and
//! `Config::repair` treats it as unreadable. A V5 store stays with the 5.x
//! release that wrote it; the engine carries no V5 decoder.
#![deny(clippy::all, missing_docs, clippy::cargo)]
#![deny(clippy::unwrap_used)]
#![deny(clippy::indexing_slicing)]
#![warn(clippy::pedantic, clippy::nursery)]
#![warn(clippy::expect_used)]
#![allow(clippy::missing_const_for_fn)]
#![warn(clippy::multiple_crate_versions)]
#![allow(clippy::option_if_let_else)]
#![warn(clippy::redundant_feature_names)]
// The `#[test_log::test]` attribute macro expands to a body that places
// `use` items after statements, which trips `items_after_statements` in
// the test build (`clippy --all-targets`). The lint fires only on the
// macro's generated code, not on anything hand-written, so allow it
// crate-wide rather than annotating every instrumented test.
#![allow(clippy::items_after_statements)]
// Test fixtures routinely bind closely-named locals (`dict_a` / `dict_b`,
// `tree_1` / `tree_2`) where the similarity is the point; `similar_names`
// is pedantic noise on that style.
#![allow(clippy::similar_names)]
// Long scenario tests (fuzz harnesses, multi-phase integration cases)
// legitimately run past the `too_many_lines` ceiling; splitting them
// would obscure the scenario. The lint is only reached under
// `--all-targets`, which lints test bodies.
#![allow(clippy::too_many_lines)]
// The crate turns on rustc's `unreachable_pub` (`[lints.rust]` in Cargo.toml),
// which `redundant_pub_crate` contradicts item for item.
#![expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub writes crate-visible items as pub(crate)"
)]
#![cfg_attr(coverage_nightly, feature(coverage_attribute))]

// `alloc` is the minimal hard dependency — the crate uses `Arc`, `Vec`,
// `Box`, and other heap types throughout. `extern crate alloc` makes the
// `alloc` crate root visible to `no_std` builds; under `std` it is a
// no-op alias because the standard library re-exports the same types.
#[macro_use]
extern crate alloc;

/// The allocator of every binary built with the `mimalloc` feature.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(test, feature = "mimalloc"))]
mod mimalloc_tests;

#[cfg(test)]
mod race;

// f64 ceil / round: the native `f64` methods are std-only (they bind to
// platform float intrinsics), so the `no_std` build routes through `libm`.
// std keeps the native path (equal or faster); the results are identical.
#[cfg(feature = "std")]
#[inline]
pub(crate) fn f64_ceil(x: f64) -> f64 {
    x.ceil()
}
#[cfg(not(feature = "std"))]
#[inline]
pub(crate) fn f64_ceil(x: f64) -> f64 {
    libm::ceil(x)
}
#[cfg(feature = "std")]
#[inline]
pub(crate) fn f32_round(x: f32) -> f32 {
    x.round()
}
#[cfg(not(feature = "std"))]
#[inline]
pub(crate) fn f32_round(x: f32) -> f32 {
    libm::roundf(x)
}
#[cfg(feature = "std")]
#[inline]
pub(crate) fn f32_ceil(x: f32) -> f32 {
    x.ceil()
}
#[cfg(not(feature = "std"))]
#[inline]
pub(crate) fn f32_ceil(x: f32) -> f32 {
    libm::ceilf(x)
}
#[cfg(feature = "std")]
#[inline]
pub(crate) fn f64_log2(x: f64) -> f64 {
    x.log2()
}
#[cfg(not(feature = "std"))]
#[inline]
pub(crate) fn f64_log2(x: f64) -> f64 {
    libm::log2(x)
}
#[cfg(feature = "std")]
#[inline]
pub(crate) fn f32_log2(x: f32) -> f32 {
    x.log2()
}
#[cfg(not(feature = "std"))]
#[inline]
pub(crate) fn f32_log2(x: f32) -> f32 {
    libm::log2f(x)
}

// `hashbrown` (not `std::collections`) so the crate-wide map / set aliases
// compile on `no_std + alloc`. hashbrown IS the implementation std's HashMap
// wraps, so the API and performance match; using it directly just drops the
// std dependency. Hasher stays `FxHasher` (fast, non-DoS — internal keys are
// not attacker-controlled).
#[doc(hidden)]
pub type HashMap<K, V> = hashbrown::HashMap<K, V, rustc_hash::FxBuildHasher>;

pub(crate) type HashSet<K> = hashbrown::HashSet<K, rustc_hash::FxBuildHasher>;

macro_rules! fail_iter {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(e) => return Some(Err(e.into())),
        }
    };
}

macro_rules! unwrap {
    ($x:expr) => {{ $x.expect("should read") }};
}

mod any_tree;

mod abstract_tree;

mod close;

mod skip_key;

pub(crate) mod deletion_pause;
pub mod heal_hints;

/// Computed write-backpressure verdict (caller-honoured, see [`backpressure`]).
pub mod backpressure;

// `checkpoint` is `pub(crate)`: it contains internal helpers
// (`link_or_copy_cross_fs`, `prepare_target`, `run_checkpoint`) used by
// `Tree::create_checkpoint` and `BlobTree::create_checkpoint`. Exposing
// it via `pub` (even with `#[doc(hidden)]`) would lock the helpers into
// the stable surface; tests that need to exercise them live inline as
// unit tests inside `src/checkpoint.rs`.
#[cfg(feature = "std")]
pub(crate) mod checkpoint;

// std-only like checkpoints: the restore writes the received tree through the
// filesystem, and the pin's registry waits on a condition variable.
#[cfg(feature = "std")]
mod pin;
#[cfg(feature = "std")]
pub use pin::{PinnedEntry, PinnedFile, PinnedRangeTombstone, PinnedVersion};

#[doc(hidden)]
pub mod blob_tree;

// Vendored, `no_std`-ported `byteview` (backs `Slice`); kept in-tree so the
// engine carries no external dependency that fails to compile on `no_std`.
mod byteview;

mod comparator;

#[cfg(feature = "diagnostics")]
#[doc(hidden)]
pub mod diagnostics;

#[doc(hidden)]
mod cache;

/// In-tree sharded S3-FIFO cache backing `cache` and `descriptor_table`
/// (replaces `quick_cache`; works on `std` and `no_std + alloc`).
mod sharded_cache;

/// The share of a tree's keys whose point reads go through the row cache.
mod row_gate;

/// Coordination of concurrent cold loads of one cached object, so a miss
/// shared by many readers reads and decodes it once.
mod inflight;

/// Reads a batch makes of bytes the page cache likely holds.
mod held_reads;

#[doc(hidden)]
pub mod checksum;

#[doc(hidden)]
pub mod coding;

pub mod compaction;
#[doc(hidden)]
pub mod compression;

/// Block-level encryption at rest.
pub mod encryption;

/// Configuration
pub mod config;

#[doc(hidden)]
pub mod descriptor_table;

/// Shard-based Page ECC (XOR single-parity and Reed-Solomon).
///
/// Gated behind the `page_ecc` cargo feature so the
/// `reed-solomon-simd` dependency is only pulled in when the feature
/// is enabled.
#[cfg(feature = "page_ecc")]
pub mod ecc;

#[doc(hidden)]
pub mod file_accessor;

#[cfg(zstd_any)]
pub(crate) mod dicts;

mod damaged_range;
mod double_ended_peekable;
mod error;

#[doc(hidden)]
pub mod file;

pub(crate) mod file_tail;

pub(crate) mod filter_budget;

/// Pluggable filesystem abstraction for I/O backends.
pub mod fs;

pub mod hash;

pub(crate) mod xxh3;

/// Local I/O trait surface mirroring `std::io::{Read, Write, Seek}`.
///
/// Provides `Error` / `ErrorKind` / `SeekFrom` plus the three trait
/// definitions so the bounds on the [`fs`] traits no longer carry
/// `std::io::*` directly. Under the `std` feature, supertrait
/// aliases + blanket impls forward to `std::io` types so existing
/// std-backed backends satisfy the trait surface automatically; the
/// alias form also propagates BACK to `std::io`, so a `dyn FsFile`
/// bounded on `crate::io::Read` still flows into `std::io::BufReader`,
/// `byteorder`, and friends.
///
/// Scope: this prerequisite slice (per #311) lifts only
/// `Read`/`Write`/`Seek` out of the [`fs`] trait bounds. The
/// `io::Result<T>` return types and `&Path` argument types in
/// `fs::Fs` / `fs::FsFile` still resolve to `std::io::Result<T>` and
/// `std::path::Path` and migrate in follow-up commits; the full
/// `--no-default-features --features alloc` build of the `fs::*`
/// surface arrives once those two follow-ups land.
pub mod io;

mod ingestion;
mod io_policy;
pub use io_policy::IoPolicy;
mod iter_guard;
mod key;
mod key_range;
mod known_loss;
mod loser_tree;
mod manifest;
#[doc(hidden)]
pub mod manifest_blocks;
mod memtable;
mod merge_operator;
pub mod rate_limiter;
mod reseek;
mod run_reader;
mod run_scanner;
pub mod write_budget;
// Vendored sfa is std-only internally (`std::io` / `std::fs` /
// `std::path`). Unconditional for the same cascading reason as
// `manifest_blocks` above: ~20 consumers across the table /
// blob-file / inspect / verify / checkpoint paths reference sfa
// types in unconditional code. Gating sfa alone explodes the
// `no-std-check` error count via unresolved-module failures on
// every consumer that hasn't been gated yet. Migration is the
// whole std-bound layer at once (tracked as issue #358), not sfa
// in isolation.
#[doc(hidden)]
pub mod sfa;

// Shared on-disk forgery helpers for corruption tests (std: reads/writes
// real files through std::fs like the tests that consume it).
#[cfg(all(test, feature = "std"))]
pub(crate) mod test_forge;

#[doc(hidden)]
pub mod merge;

#[doc(hidden)]
pub mod merge_source;
#[doc(hidden)]
pub mod seeking_merger;

#[cfg(feature = "metrics")]
pub(crate) mod metrics;

// mod multi_reader;

#[doc(hidden)]
pub mod mvcc_stream;

mod key_domain;
mod path;
mod pinnable_slice;
mod prefetch;
mod prefix;

#[doc(hidden)]
pub mod range;

/// Runtime-toggleable configuration (`RuntimeConfig` + atomic-swap handle).
pub mod runtime_config;

/// Disaster-recovery: rebuild a missing/corrupt manifest from on-disk SSTs.
// std-only: scans table folders and rewrites the manifest via std::fs.
#[cfg(feature = "std")]
pub mod repair;

// Tight-space restriction sidecar: `{id}.restrict-bound` records the exact
// lower bound of a hole-punched SST next to it, so manifest repair recovers the
// restriction without mutating (and thus invalidating the manifest checksum of)
// the SST itself.
#[cfg(feature = "std")]
pub mod restrict_bound;

// std-only: its consumers are the open tree's and the config's file restores,
// which take the directory lock and a path of the host.
#[cfg(feature = "std")]
mod restore_file;

// The mark a replacing ingestion's install leaves in the tables folder, which
// a repair without a manifest reads the install from.
pub(crate) mod replace_mark;

// std-only: block-granular SST salvage; reads source blocks and writes a
// recovered SST via std::fs (see also `crate::repair`, `crate::verify`).
#[cfg(feature = "std")]
pub mod salvage;

/// Live progress counters for long-running recovery (repair / salvage).
// std-only: its only producers (repair, salvage) are std-gated.
#[cfg(feature = "std")]
pub mod recovery_progress;

pub(crate) mod active_tombstone_set;
pub(crate) mod range_tombstone;
pub(crate) mod range_tombstone_filter;
pub(crate) mod range_tombstone_index;

#[doc(hidden)]
pub mod table;

mod background_deleter;
mod changed_in_range;
mod scan_since;

/// Single-error-correct / double-error-detect word codecs for the Page ECC
/// read path (pluggable SEC-DED shapes; default Hsiao `(72, 64)`).
///
/// Gated behind `page_ecc` and crate-internal: the codec only runs on the
/// Page ECC recovery path. Trailer sizing on the read path uses a plain
/// `ceil(len / 8)` so reading a SEC-DED SST does not require this module.
#[cfg(feature = "page_ecc")]
pub(crate) mod secded;

mod seqno;
mod slice;
#[cfg(test)]
mod slice_windows;

#[doc(hidden)]
pub mod stop_signal;

mod format_version;
// no-std: no threads to tell apart, one shard.
#[cfg(feature = "std")]
mod thread_shard;
mod time;
mod tree;

pub use tree::resumable;

pub use time::Clock;
#[cfg(feature = "std")]
pub use time::SystemClock;
#[cfg(not(feature = "std"))]
pub use time::set_clock;

#[cfg(feature = "std")]
pub use byteview::{DEFAULT_READ_BUFFER_SIZE, read_buffer_size, set_read_buffer_size};

/// Utility functions
pub mod util;

mod insert_value;
mod value;
mod value_type;
mod write_batch;

pub use insert_value::{InsertBytes, InsertValue};

/// Integrity verification for SST and blob files.
///
/// The block-level scrub (per-block + per-KV checksum walking) runs over the
/// injected [`Fs`](crate::fs::Fs) backend through `crate::io`, so it compiles on
/// `no_std` (serial path; the multi-threaded fan-out and the full-file
/// hash-by-path convenience stay behind `std`).
pub mod verify;

/// Out-of-band inspection of a single SST file.
///
/// Public read-only view of stored metadata (table id, key range,
/// counts, compression, timestamp) without spinning up a `Tree`.
/// Used by `sst-dump properties` and similar diagnostic tools. See
/// the module docs for the recovery semantics (mirrors
/// `Table::recover`'s TAIL-first / MID-fallback path from #295).
#[cfg(feature = "std")]
pub mod inspect;

/// ECC patrol scrub: a proactive sweep over Page-ECC-protected SST blocks.
///
/// Reads blocks to detect and correct latent bit-rot before it accumulates
/// past the parity budget. Std-gated for the same reason as [`verify`]: the
/// sweep needs real filesystem I/O and thread-based parallelism.
#[cfg(feature = "std")]
pub mod scrub;

pub mod storage_stats;
pub use storage_stats::{
    ApproximateRangeStats, BlobReferenceStats, FilterMemory, LevelStats, RangeCardinality,
    SegmentStats, StorageStatistics, StorageStats, StorageStatus,
};

mod version;
mod vlog;

// L0 run placement, exposed for the `optimize_runs` fuzz target.
#[doc(hidden)]
pub use version::optimize_key_ranges;

// Reproducible single-byte-bitrot heal/read fuzzer. `#[ignore]`d, so it is
// excluded from the normal suite and run as its own CI step; needs crate-internal
// `Table` / `Writer` access, so it lives here rather than in `tests/`.
#[cfg(all(test, feature = "std"))]
mod fuzz_heal;

/// User defined key (byte array)
pub type UserKey = Slice;

/// User defined data (byte array)
pub type UserValue = Slice;

/// KV-tuple (key + value)
pub type KvPair = (UserKey, UserValue);

// The `#[doc(hidden)]` block below re-exports crate internals that are reachable
// at the crate root for benchmarks and integration tests, but are NOT part of the
// public API contract — they carry no semver guarantee and may be renamed, moved,
// or removed without a major version bump. External callers that import these
// hidden items do so at their own risk. `cargo doc` excludes them from generated
// rustdoc output; only intra-crate test/bench code is expected to use them.
#[doc(hidden)]
pub use {
    checksum::Checksum,
    iter_guard::{IterGuardImpl, SeekableGuardIter},
    key_range::KeyRange,
    merge::BoxedIterator,
    slice::Builder,
    // Re-exported for `benches/lsp.rs` only — see hidden-block contract above.
    table::util::longest_shared_prefix_length,
    table::{GlobalTableId, Table, TableId},
    value::InternalValue,
};

#[doc(hidden)]
pub use {
    blob_tree::{Guard as BlobGuard, handle::BlobIndirection},
    tree::Guard as StandardGuard,
    tree::inner::TreeId,
};

pub use encryption::EncryptionProvider;

#[cfg(feature = "encryption")]
pub use encryption::Aes256GcmProvider;

#[doc(hidden)]
#[cfg(feature = "std")]
pub use background_deleter::BackgroundDeleter;
pub use damaged_range::DamagedRange;
pub use pinnable_slice::PinnableSlice;
#[cfg(feature = "std")]
pub use recovery_progress::{RecoveryPhase, RecoveryProgress, RecoveryProgressSnapshot};
#[cfg(feature = "std")]
pub use repair::{RepairPolicy, RepairReport, WalReplayScope};
#[cfg(feature = "std")]
pub use restore_file::UnreadableFile;
pub use write_batch::WriteBatch;

pub use {
    cache::Cache,
    comparator::{DefaultUserComparator, SharedComparator, UserComparator},
    compression::CompressionType,
    config::{BlobLocalityRelocation, Config, DictionaryClasses, KvSeparationOptions, TreeType},
    error::{Error, FormatPart, Result},
    file::TreeFile,
    format_version::FormatVersion,
    iter_guard::IterGuard as Guard,
    key_domain::KeyDomains,
    memtable::{Memtable, MemtableId},
    merge_operator::MergeOperator,
    prefix::PrefixExtractor,
    seqno::{
        MAX_SEQNO, SequenceNumberCounter, SequenceNumberGenerator, SharedSequenceNumberGenerator,
    },
    slice::Slice,
    value::SeqNo,
    value_type::ValueType,
};

pub use {
    abstract_tree::{AbstractTree, CheckpointInfo},
    any_tree::AnyTree,
    blob_tree::BlobTree,
    changed_in_range::{ChangeRecord, ChangeVerdict},
    close::{TreeClose, WeakTree},
    descriptor_table::DescriptorTable,
    ingestion::AnyIngestion,
    scan_since::{ScanSinceCell, ScanSinceEvent},
    tree::Tree,
    vlog::BlobFile,
};

#[cfg(feature = "columnar")]
pub use tree::columnar_scan::{
    ColumnarScan,
    projection::{Absent, ProjectedField, ProjectedRow, Projection, ValueProjector},
};

#[cfg(zstd_any)]
pub use compression::{ZstdDictionaries, ZstdDictionary};

#[cfg(feature = "metrics")]
pub use metrics::{AcceptedWrites, CacheStats, Metrics};

#[cfg(feature = "metrics")]
pub use sharded_cache::census::{AdmissionCensus, CENSUS_BUCKETS};

pub use backpressure::{Backpressure, BackpressureSignals, BackpressureThresholds};
#[cfg(feature = "std")]
pub use backpressure::{Unflushed, WriteBufferBudget};

pub use compaction::capacity::CapacityPool;

#[cfg(feature = "std")]
#[doc(hidden)]
#[must_use]
#[allow(missing_docs, clippy::missing_errors_doc, clippy::unwrap_used)]
pub fn get_tmp_folder() -> tempfile::TempDir {
    if let Ok(p) = std::env::var("LSMT_TMP_FOLDER") {
        tempfile::tempdir_in(p)
    } else {
        tempfile::tempdir()
    }
    .unwrap()
}
