// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Per-SST retrieval-ribbon locator section (write side).
//!
//! Optional, format-gated section that maps every key in a table to a packed
//! `(block_id, slot)` locator via a retrieval `BuRR` ribbon (see
//! [`crate::table::filter::ribbon::burr`]). A point read recovers the locator
//! in O(1), fetches the addressed data block, and verifies the key at the slot,
//! skipping both the index-block and in-block binary searches.
//!
//! This module builds and frames the section at table-write time. The point-read
//! consumer (recovering `(block_id, slot)` from the section and resolving it to a
//! value) lives on the read path.
//!
//! The section is written only when the [`crate::config::LocatorPolicy`] enables
//! it for the table's level; an unenabled table emits nothing (the section is
//! absent from the TOC, so on-disk output is byte-identical). The section is a
//! new TOC entry, not a format-version bump.
//!
//! # Section layout
//!
//! ```text
//! offset  size  field
//! ──────  ────  ──────────────────────────────────────────
//! 0       1     section_version (= SECTION_VERSION)
//! 1       1     precision (0 = Restart, 1 = Entry)
//! 2       1     block_id_bits
//! 3       1     slot_bits
//! 4       —     retrieval BuRR wire bytes (its own magic/header follows)
//! ```
//!
//! `r = block_id_bits + slot_bits` is the ribbon width; the locator value is
//! `(block_id << slot_bits) | slot`.

#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

use crate::config::LocatorPrecision;
use crate::table::filter::ribbon::burr::wire::{AimedHash, BURR_RETRIEVAL_TYPE_BYTE, WireProbes};
use crate::table::filter::ribbon::burr::{BurrBuilder, BurrParams};

/// Section format version. Bumped only if this section's framing changes
/// incompatibly; independent of the SST format version.
pub(crate) const SECTION_VERSION: u8 = 1;

/// Fixed section header length: version + precision + `block_id_bits` +
/// `slot_bits`.
pub(crate) const SECTION_HEADER_LEN: usize = 4;

/// Resolved locator settings for a single table writer (one level's policy
/// entry, already selected from the per-level [`crate::config::LocatorPolicy`]).
#[derive(Copy, Clone, Debug)]
pub(crate) struct LocatorSpec {
    /// What `slot` addresses (restart index vs exact entry index).
    pub precision: LocatorPrecision,
    /// Explicit data-block-id width, or `None` for auto (minimal per SST).
    pub block_id_bits: Option<u8>,
    /// Explicit slot width, or `None` for auto (minimal per SST).
    pub slot_bits: Option<u8>,
}

/// Bits needed to represent every value in `0..=max` (at least 1, so the ribbon
/// width is always valid).
fn bits_for(max: u64) -> u8 {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "64 - leading_zeros() is in 0..=64, fits u8"
    )]
    let bits = (64 - max.leading_zeros()) as u8;
    bits.max(1)
}

/// On-disk precision byte: `slot` is a restart index.
const PRECISION_RESTART: u8 = 0;
/// On-disk precision byte: `slot` is an exact entry index.
const PRECISION_ENTRY: u8 = 1;
/// On-disk precision byte: per-block (no `slot`; `slot_bits == 0`).
const PRECISION_BLOCK: u8 = 2;

/// Maps the precision enum to its on-disk byte.
fn precision_byte(p: LocatorPrecision) -> u8 {
    match p {
        LocatorPrecision::Restart => PRECISION_RESTART,
        LocatorPrecision::Entry => PRECISION_ENTRY,
        LocatorPrecision::Block => PRECISION_BLOCK,
    }
}

/// The `(block_id_bits, slot_bits)` a section takes for a table whose largest
/// block id and slot are `max_block` and `max_slot`, or `None` when `spec`'s
/// explicit widths cannot hold them or their sum passes 64 bits.
///
/// Both maxima only grow as a table is written, so once this is `None` it
/// stays `None`: the section is skipped whatever follows.
#[must_use]
pub(crate) fn section_widths(spec: LocatorSpec, max_block: u64, max_slot: u64) -> Option<(u8, u8)> {
    // Per-block precision drops `slot` entirely (locator = block_id), so its
    // width is 0 regardless of the recorded slot values and there is no slot
    // fit to check.
    let block_only = spec.precision == LocatorPrecision::Block;
    let block_id_bits = spec.block_id_bits.unwrap_or_else(|| bits_for(max_block));
    let slot_bits = if block_only {
        0
    } else {
        spec.slot_bits.unwrap_or_else(|| bits_for(max_slot))
    };

    let block_fits = block_id_bits >= bits_for(max_block);
    let slot_fits = block_only || slot_bits >= bits_for(max_slot);
    // Explicit widths are the caller's, so the sum is taken in `u16`.
    let r = u16::from(block_id_bits) + u16::from(slot_bits);
    (block_fits && slot_fits && r != 0 && r <= 64).then_some((block_id_bits, slot_bits))
}

/// Bytes a section over `n` keys will take, bounded from above: its header and
/// a retrieval ribbon `r` bits per key, `r` chosen by [`section_widths`] from
/// the largest block id and slot recorded so far. `None` when the section will
/// be skipped.
#[must_use]
pub(crate) fn section_size_estimate(
    n: usize,
    spec: LocatorSpec,
    max_block: u64,
    max_slot: u64,
) -> Option<usize> {
    let (block_id_bits, slot_bits) = section_widths(spec, max_block, max_slot)?;
    let r = block_id_bits + slot_bits;
    Some(
        SECTION_HEADER_LEN
            + crate::config::BloomConstructionPolicy::BitsPerKey(f32::from(r)).filter_size_bound(n),
    )
}

/// Build the `locator` section bytes from accumulated `(hash, block_id, slot)`
/// triples (one per unique key, the newest version's position).
///
/// Returns `None` to **gracefully skip** the section (no bytes written, the
/// point read falls back to the index) when:
/// - there are no entries, or
/// - explicit widths cannot represent this SST's actual `block_id` / `slot`
///   range, or the combined width exceeds 64 bits, or
/// - the ribbon build fails (e.g. a u64 hash collision between two distinct
///   keys yields an inconsistent equation).
///
/// `Some(bytes)` is the framed section ready to write. The build never returns
/// an error: every failure degrades to a graceful skip rather than aborting the
/// SST write.
#[must_use]
pub(crate) fn build_locator_section(
    entries: &[(u64, u64, u64)],
    spec: LocatorSpec,
) -> Option<Vec<u8>> {
    if entries.is_empty() {
        return None;
    }

    let max_block = entries.iter().map(|e| e.1).max().unwrap_or(0);
    let max_slot = entries.iter().map(|e| e.2).max().unwrap_or(0);

    // Explicit widths that cannot hold the real layout → graceful skip.
    let Some((block_id_bits, slot_bits)) = section_widths(spec, max_block, max_slot) else {
        log::debug!("locator skipped: {spec:?} too narrow for block {max_block}, slot {max_slot}");
        return None;
    };
    let r = u16::from(block_id_bits) + u16::from(slot_bits);
    let slot_mask: u64 = if slot_bits == 0 {
        0
    } else if slot_bits >= 64 {
        u64::MAX
    } else {
        (1u64 << slot_bits) - 1
    };
    #[expect(
        clippy::cast_possible_truncation,
        reason = "r is validated to 1..=64 above, fits u8"
    )]
    let r_u8 = r as u8;

    let mut hashes = Vec::with_capacity(entries.len());
    let mut locators = Vec::with_capacity(entries.len());
    for &(hash, block_id, slot) in entries {
        hashes.push(hash);
        // Pack (block_id, slot) into the low r bits. block_id is proven to fit;
        // slot is masked to its width (0 for per-block precision → block_id
        // only).
        locators.push((block_id << slot_bits) | (slot & slot_mask));
    }

    let params = match BurrParams::with_bpk(entries.len(), f32::from(r_u8)) {
        Ok(p) => p,
        Err(e) => {
            log::debug!("locator section skipped: BurrParams::with_bpk failed: {e}");
            return None;
        }
    };
    let builder = match BurrBuilder::new(params) {
        Ok(b) => b,
        Err(e) => {
            log::debug!("locator section skipped: BurrBuilder::new failed: {e}");
            return None;
        }
    };
    let filter = match builder.build_from_hashes_with_values_owned(hashes, locators) {
        Ok(f) => f,
        Err(e) => {
            // A u64 hash collision between two distinct keys yields an
            // inconsistent equation; rather than abort the SST, skip the
            // section and let the point read use the index.
            log::debug!("locator section skipped: retrieval ribbon build failed: {e}");
            return None;
        }
    };

    let mut section = Vec::with_capacity(SECTION_HEADER_LEN + filter.encoded_len());
    section.push(SECTION_VERSION);
    section.push(precision_byte(spec.precision));
    section.push(block_id_bits);
    section.push(slot_bits);
    filter.append_wire_bytes(&mut section);
    Some(section)
}

/// Recover the `(block_id, slot)` locator stored for `hash` in a framed
/// `locator` section.
///
/// For a key in the table this is exact; for an absent key it is an unspecified
/// pair (the caller verifies the key at the located block, so a stray locator
/// only costs a wasted block read, never a wrong answer). `Ok(None)` means the
/// ribbon could not answer and the caller should fall back to the sorted index.
///
/// # Errors
///
/// Returns [`crate::Error::InvalidHeader`] if the section is shorter than its
/// fixed header or carries an unrecognised section version, or propagates a
/// wire-parse error from the retrieval ribbon.
#[inline]
pub(crate) fn locate(section: &[u8], hash: u64) -> crate::Result<Option<(u64, u64)>> {
    use crate::table::filter::ribbon::burr::recover_value_from_bytes;
    let (slot_bits, ribbon) = split_section(section)?;
    Ok(recover_value_from_bytes(ribbon, hash)?.map(|packed| unpack(packed, slot_bits)))
}

/// The slot width and the retrieval ribbon of a framed `section`.
#[inline]
#[expect(
    clippy::indexing_slicing,
    reason = "header bytes [0..4) are gated by the `section.len() < SECTION_HEADER_LEN` \
              check on the line above; the wire slice starts at the validated header end"
)]
fn split_section(section: &[u8]) -> crate::Result<(u8, &[u8])> {
    if section.len() < SECTION_HEADER_LEN {
        return Err(crate::Error::InvalidHeader("LocatorSection"));
    }
    if section[0] != SECTION_VERSION {
        return Err(crate::Error::InvalidHeader("LocatorSection version"));
    }
    Ok((section[3], &section[SECTION_HEADER_LEN..]))
}

/// Splits a recovered value into `(block_id, slot)`.
#[inline]
const fn unpack(packed: u64, slot_bits: u8) -> (u64, u64) {
    let slot_mask = if slot_bits == 0 {
        0
    } else if slot_bits >= 64 {
        u64::MAX
    } else {
        (1u64 << slot_bits) - 1
    };
    // Guard the block-id shift the same way the mask is guarded: `packed >> 64`
    // panics in debug and wraps to `>> 0` in release. A valid section always has
    // `slot_bits <= 63`, so this only matters for a checksum-surviving corruption
    // — but it keeps both extractions consistent and panic-free.
    let block_id = if slot_bits >= 64 {
        0
    } else {
        packed >> slot_bits
    };
    (block_id, packed & slot_mask)
}

/// A loaded `locator` section ready for point-read resolution: the framed
/// section bytes plus an ordinal → data-block-handle map.
///
/// `block_id` is the data block's 0-based ordinal in key (write) order, which
/// the SST index yields in iteration order, so `blocks[block_id]` is the handle
/// of the block the writer addressed. Built once at table open.
#[derive(Debug)]
pub(crate) struct LoadedLocator {
    section: crate::Slice,
    blocks: Vec<crate::table::BlockHandle>,
    /// The on-disk precision byte (`PRECISION_*`), governing how a recovered
    /// `slot` is interpreted on the read path.
    precision: u8,
}

/// A resolved locator: the data block holding the key's newest version, plus an
/// optional in-block slot hint. `Some((slot, is_entry))` lets the read jump
/// straight to the restart head (`is_entry` selects entry-index vs restart-index
/// semantics); `None` (per-block precision) leaves the in-block binary search.
pub(crate) type Located = (crate::table::BlockHandle, Option<(u64, bool)>);

/// [`Located`] with the handle lent where the table keeps it.
pub(crate) type LentLocated<'a> = (&'a crate::table::BlockHandle, Option<(u64, bool)>);

impl LoadedLocator {
    /// Wrap the framed section bytes and the ordinal → handle map. The precision
    /// is read from the section header (defaulting to per-block, the safe
    /// no-slot-hint mode, if the header is somehow short).
    #[must_use]
    pub(crate) fn new(section: crate::Slice, blocks: Vec<crate::table::BlockHandle>) -> Self {
        let precision = section.get(1).copied().unwrap_or(PRECISION_BLOCK);
        Self {
            section,
            blocks,
            precision,
        }
    }

    /// Resolve `key_hash` to the data block holding the key's newest version and
    /// an optional in-block slot hint.
    ///
    /// `Ok(None)` means the ribbon could not answer or the recovered `block_id`
    /// is out of range; the caller falls back to the sorted index. The caller
    /// MUST still verify the key inside the returned block: an absent key yields
    /// a stray locator (a wasted block read), never a wrong answer.
    ///
    /// # Errors
    ///
    /// Propagates a parse error from [`locate`].
    pub(crate) fn locate_block(&self, key_hash: u64) -> crate::Result<Option<Located>> {
        Ok(locate(&self.section, key_hash)?
            .and_then(|at| self.block_at(at))
            .map(|(handle, hint)| (*handle, hint)))
    }

    /// The block, its handle lent unread, and the slot hint of a recovered
    /// `(block_id, slot)`.
    #[inline]
    fn block_at(&self, (block_id, slot): (u64, u64)) -> Option<LentLocated<'_>> {
        let handle = usize::try_from(block_id)
            .ok()
            .and_then(|i| self.blocks.get(i))?;
        let hint = match self.precision {
            PRECISION_RESTART => Some((slot, false)),
            PRECISION_ENTRY => Some((slot, true)),
            // Per-block (or an unrecognised precision): no slot hint, the block's
            // own point_read does the in-block lookup.
            _ => None,
        };
        Some((handle, hint))
    }

    /// The section parsed once for the lookups of many keys.
    ///
    /// # Errors
    ///
    /// As [`Self::locate_block`].
    pub(crate) fn probes(&self) -> crate::Result<LocatorProbes<'_>> {
        let (slot_bits, ribbon) = split_section(&self.section)?;
        Ok(LocatorProbes {
            locator: self,
            slot_bits,
            ribbon: WireProbes::parse(ribbon)?,
        })
    }
}

/// A locator parsed once for the lookups of many keys, whose cache misses
/// overlap: every key is aimed at first and located afterwards.
pub(crate) struct LocatorProbes<'a> {
    locator: &'a LoadedLocator,
    slot_bits: u8,
    ribbon: WireProbes<'a, BURR_RETRIEVAL_TYPE_BYTE>,
}

impl<'a> LocatorProbes<'a> {
    /// Aims at a key, asking for the memory its lookup reads.
    #[inline]
    pub(crate) fn aim(&self, key_hash: u64) -> AimedHash {
        self.ribbon.aim(key_hash)
    }

    /// [`LoadedLocator::locate_block`] of an aimed key, asking for the memory
    /// of the handle, which the caller reads once it has located every key.
    #[inline]
    pub(crate) fn locate(&self, aimed: &AimedHash) -> crate::Result<Option<LentLocated<'a>>> {
        let located = self
            .ribbon
            .recover(aimed)?
            .and_then(|packed| self.locator.block_at(unpack(packed, self.slot_bits)));
        if let Some((handle, _)) = &located {
            crate::prefetch::prefetch_value(*handle);
        }
        Ok(located)
    }
}

#[cfg(test)]
mod tests;
