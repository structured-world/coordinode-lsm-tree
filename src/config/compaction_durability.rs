// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

/// When the version a compaction installs becomes durable.
///
/// Set via [`Config::compaction_durability`](crate::Config::compaction_durability).
// no-std: pure data type - `Copy` enum, no allocator needed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompactionDurability {
    /// A compaction syncs the tables and blob files it writes and writes its
    /// version to the manifest before it lets go of its inputs. The default.
    #[default]
    Synced,

    /// A compaction writes its tables and blob files without syncing them and
    /// installs its version in memory only, as a flush does under
    /// [`FlushDurability::Deferred`](crate::config::FlushDurability::Deferred);
    /// [`AbstractTree::persist_flushes`](crate::AbstractTree::persist_flushes)
    /// syncs them and writes the version to the manifest.
    ///
    /// For a caller that keeps its own write-ahead log and does not want the
    /// tree to sync on its own between the barriers it calls: a compaction
    /// then issues no sync of a table, a blob file or the manifest.
    ///
    /// The inputs of a compaction stay on disk until the persist that no
    /// longer names them, so a power loss before it opens the tree at the last
    /// persisted state with every file that state names; the compaction is
    /// redone. Until that persist the inputs take disk space beside the
    /// outputs:
    /// [`AbstractTree::held_bytes`](crate::AbstractTree::held_bytes) reports
    /// it, so a caller can persist by size as well as by time, and the space
    /// checks count it as used. A file a later compaction consumes before any
    /// persist is named by no persisted version and goes at once.
    ///
    /// An install that drops data (a table drop, a `clear`, a replacing
    /// ingestion), an ingestion, and a compaction that slices an input on a
    /// tight disk stay durable at once, and persist the deferred versions with
    /// them.
    Deferred,
}
