// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

#[cfg(not(feature = "std"))]
use alloc::boxed::Box;

/// Extracts prefixes from keys for prefix bloom filter indexing.
///
/// When a `PrefixExtractor` is configured on a tree, the bloom filter indexes
/// not only full keys but also the prefixes returned by [`PrefixExtractor::prefixes`].
/// This allows prefix scans to skip entire segments that contain no keys with a
/// matching prefix, dramatically reducing I/O for prefix-heavy workloads (e.g.,
/// graph adjacency lists, time-series buckets).
///
/// # Thread Safety
///
/// Implementations must be `Send + Sync + UnwindSafe + RefUnwindSafe`.
/// The extractor is shared across flush, compaction, and read threads via `Arc`,
/// and may be accessed across panic boundaries (e.g., `catch_unwind` in tests).
///
/// # Example
///
/// ```
/// use lsm_tree::PrefixExtractor;
///
/// /// Extracts prefixes at each ':' separator boundary.
/// ///
/// /// For key `adj:out:42:KNOWS`, yields:
/// ///   `adj:`, `adj:out:`, `adj:out:42:`
/// struct ColonSeparatedPrefix;
///
/// impl PrefixExtractor for ColonSeparatedPrefix {
///     fn name(&self) -> &'static str {
///         "colon-separated"
///     }
///
///     fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
///         Box::new(
///             key.iter()
///                 .enumerate()
///                 .filter(|(_, b)| **b == b':')
///                 .map(move |(i, _)| &key[..=i]),
///         )
///     }
/// }
/// ```
pub trait PrefixExtractor:
    Send + Sync + core::panic::UnwindSafe + core::panic::RefUnwindSafe
{
    /// A stable identifier of the prefixes this extractor emits.
    ///
    /// Every table records the name of the extractor its filter was built
    /// with, and a prefix scan consults a table's filter only when that name
    /// is the current extractor's: a table written without an extractor, or
    /// under another one, never indexed the current prefixes, and is read
    /// rather than skipped. Two extractors that emit different prefixes for
    /// some key must have different names, so a parameterised extractor names
    /// its parameters (`"fixed-4"`, not `"fixed"`). Keep the name across
    /// releases as long as the prefixes stay the same.
    //
    // Intentionally required (no default impl): a shared fallback name would
    // let a table indexed under one extractor pass for another's, and its
    // filter would skip it on prefixes it never indexed.
    fn name(&self) -> &str;

    /// Returns an iterator of prefixes to index for the given key.
    ///
    /// Each yielded prefix will be hashed and inserted into the segment's
    /// bloom filter. During a prefix scan, the scan prefix is hashed and
    /// checked against the bloom — segments without a match are skipped.
    ///
    /// Implementations should return prefixes from shortest to longest.
    /// The full key itself is always indexed separately by the standard bloom
    /// path; including it in the returned prefixes is allowed but redundant
    /// and generally unnecessary.
    ///
    /// The returned iterator must be finite and yield a small number of
    /// prefixes per key (typically 1–5).
    ///
    /// The engine asks for the prefixes through
    /// [`for_each_prefix`](Self::for_each_prefix), whose default calls this.
    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a>;

    /// Calls `emit` with each prefix [`prefixes`](Self::prefixes) yields for
    /// `key`, in the same order.
    ///
    /// The write path calls it for every key a flush or a compaction writes.
    /// The default boxes the iterator of `prefixes`, one allocation per key;
    /// an extractor that overrides this with the same prefixes, emitted
    /// directly, spares that allocation. The two must agree, or a prefix scan
    /// may skip a table holding a match.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::PrefixExtractor;
    ///
    /// /// The first four bytes of a key.
    /// struct FirstFour;
    ///
    /// impl PrefixExtractor for FirstFour {
    ///     fn name(&self) -> &'static str {
    ///         "fixed-4"
    ///     }
    ///
    ///     fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
    ///         Box::new(key.get(..4).into_iter())
    ///     }
    ///
    ///     fn for_each_prefix(&self, key: &[u8], emit: &mut dyn FnMut(&[u8])) {
    ///         if let Some(prefix) = key.get(..4) {
    ///             emit(prefix);
    ///         }
    ///     }
    /// }
    ///
    /// let mut seen = Vec::new();
    /// FirstFour.for_each_prefix(b"user:42", &mut |p| seen.push(p.to_vec()));
    /// assert_eq!(seen, vec![b"user".to_vec()]);
    /// ```
    fn for_each_prefix(&self, key: &[u8], emit: &mut dyn FnMut(&[u8])) {
        for prefix in self.prefixes(key) {
            emit(prefix);
        }
    }

    // NOTE: Renamed from `is_valid_prefix_boundary` (added in PR #43, never
    // released). No deprecated shim needed — no downstream consumers exist.

    /// Returns `true` if `prefix` is a valid scan boundary for this extractor.
    ///
    /// A scan boundary is valid when **every key** that the tree would consider
    /// a match for this prefix in a prefix scan had `prefix` indexed via
    /// [`prefixes`](Self::prefixes) at write time. This is the contract that
    /// makes bloom-based table skipping safe: if the bloom filter says "no
    /// match", we can skip the table because every matching key would have
    /// produced the prefix hash during flush/compaction.
    ///
    /// # Default implementation
    ///
    /// Checks whether `prefixes(prefix)` emits `prefix` itself — i.e.,
    /// whether the extractor considers this byte sequence a boundary.
    /// This is correct for well-behaved extractors whose `prefixes()` returns
    /// sub-slices of the input key.
    ///
    /// # When to override
    ///
    /// Override this method when the default self-referential check is either:
    /// - **Too expensive** — e.g., the extractor can check a sentinel byte in
    ///   O(1) instead of iterating all prefixes.
    /// - **Incorrect** — e.g., the extractor produces prefixes that are *not*
    ///   sub-slices of the input, so the default `any(|p| p == prefix)` check
    ///   would never match even for valid boundaries.
    fn is_valid_scan_boundary(&self, prefix: &[u8]) -> bool {
        !prefix.is_empty() && self.prefixes(prefix).any(|p| p == prefix)
    }
}

/// Pushes onto `hashes` the hash of each prefix `extractor` emits for `key`,
/// whose own hash is `key_hash`, unless it is that hash, or one emitted
/// already for `key` or for the previous key, whose prefix hashes `previous`
/// holds and is left holding `key`'s. Keys arrive sorted, so every key between
/// two keys with a prefix has that prefix too: its repeats are adjacent and
/// all dropped here, which leaves the filter build a short buffer to take
/// distinct. A token emitted again after a gap (one that is not a prefix of
/// the key, or an extractor skipping it for some keys) is pushed again, and
/// the build drops it.
///
/// `then` is handed every hash `key` emitted, in order, before `previous`
/// lets go of the previous key's: a caller that derives more state from
/// them does it inside the same guard.
///
/// An extractor, or `then`, that panics leaves `previous` as it was and
/// `hashes` cut back to `unwind_to`, which a caller that pushed `key`'s own
/// hash first sets to the length before it: a key whose extraction fails
/// leaves nothing behind.
pub(crate) fn push_prefix_hashes(
    extractor: &dyn PrefixExtractor,
    key: &[u8],
    key_hash: u64,
    previous: &mut alloc::vec::Vec<u64>,
    hashes: &mut alloc::vec::Vec<u64>,
    unwind_to: usize,
    then: impl FnOnce(&[u64]),
) {
    /// Restores both lists when the extractor or `then` unwinds; forgotten
    /// once both return.
    struct Restore<'a> {
        previous: &'a mut alloc::vec::Vec<u64>,
        hashes: &'a mut alloc::vec::Vec<u64>,
        seen: usize,
        hashes_len: usize,
    }
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            self.previous.truncate(self.seen);
            self.hashes.truncate(self.hashes_len);
        }
    }

    // The previous key's hashes come first; `key`'s follow them as they are
    // emitted, and replace them at the end. An extractor emits a handful per
    // key, so the scan and the shift stay within a cache line or two.
    let seen = previous.len();
    let state = Restore {
        previous,
        hashes,
        seen,
        hashes_len: unwind_to,
    };
    extractor.for_each_prefix(key, &mut |prefix| {
        let hash = crate::hash::hash64(prefix);
        if hash != key_hash && !state.previous.contains(&hash) {
            state.hashes.push(hash);
        }
        state.previous.push(hash);
    });
    then(state.previous.get(seen..).unwrap_or_default());
    state.previous.drain(..seen);
    core::mem::forget(state);
}

/// Computes the prefix hash for bloom-filter-based table skipping.
///
/// Returns `Some(hash)` only when the scan prefix is non-empty and is a valid
/// boundary for the configured extractor. Returns `None` otherwise (no bloom
/// skip will be attempted).
///
/// Used by both `Tree::create_prefix` and `BlobTree::prefix` to avoid
/// duplicating the boundary-check + hashing logic.
pub(crate) fn compute_prefix_hash(
    extractor: Option<&alloc::sync::Arc<dyn PrefixExtractor>>,
    prefix_bytes: &[u8],
) -> Option<u64> {
    if prefix_bytes.is_empty() {
        return None;
    }

    extractor
        .filter(|e| e.is_valid_scan_boundary(prefix_bytes))
        .map(|_| crate::hash::hash64(prefix_bytes))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::useless_vec,
    reason = "test code"
)]
mod tests;
