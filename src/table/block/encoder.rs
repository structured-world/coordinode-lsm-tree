// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::{
    super::{
        block::binary_index::Builder as BinaryIndexBuilder,
        block::hash_index::{Builder as HashIndexBuilder, MAX_POINTERS_FOR_HASH_INDEX},
        util::{LspKernel, resolve_lsp_kernel},
    },
    Trailer,
};
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
use core::marker::PhantomData;

pub(crate) trait Encodable<Context: Default> {
    fn key(&self) -> &[u8];

    fn encode_full_into<W: crate::io::Write>(
        &self,
        writer: &mut W,
        state: &mut Context,
    ) -> crate::Result<()>
    where
        Self: Sized;

    fn encode_truncated_into<W: crate::io::Write>(
        &self,
        writer: &mut W,
        state: &mut Context,
        shared_len: usize,
    ) -> crate::Result<()>
    where
        Self: Sized;
}

/// Block encoder
///
/// The block encoder accepts an ascending stream of items, encodes them into
/// restart intervals and builds a binary seek index (and optionally a hash index).
///
/// # Example
///
/// A block with `restart_interval=4`
///
/// ```js
///                                                                         _______________
///                                                              __________|__________     |
///                                                             v          v          |    |
/// [h][t][t][t][h][t][t][t][h][t][t][t][h][t][t][t][h][t][t][t][0,1,2,3,4][0 C F F 3][ptr][ptr]
/// ^           ^           ^           ^           ^           ^          ^
/// 0           1           2           3           4           bin index  hash index
///
/// h = restart head
/// t = truncated item
/// ```
///
/// The binary index holds pointers to all restart heads.
/// Because restart heads hold a full key, they can be used to compare to a needle key.
///
/// For explanation of hash index, see `hash_index/mod.rs`.
pub(crate) struct Encoder<'a, Context: Default, Item: Encodable<Context>> {
    pub(crate) phantom: PhantomData<(Context, Item)>,

    pub(crate) writer: &'a mut Vec<u8>,

    pub(crate) state: Context,

    pub(crate) item_count: usize,
    pub(crate) restart_count: usize,

    pub(crate) restart_interval: u8,
    // pub(crate) use_prefix_truncation: bool, // TODO: support non-prefix truncation?
    pub(crate) binary_index_builder: BinaryIndexBuilder,
    pub(crate) hash_index_builder: HashIndexBuilder,

    base_key: &'a [u8],

    /// Longest-shared-prefix kernel resolved once at construction so the
    /// per-item `write` loop calls the selected SIMD kernel directly without
    /// re-running CPU-feature detection on every truncated entry.
    lsp: LspKernel,
}

// TODO: support no binary index -> use in meta blocks with restart interval = 1
// TODO: adjust test + fuzz tests to also test for no binary index
// TODO: https://github.com/fjall-rs/lsm-tree/issues/185

impl<'a, Context: Default, Item: Encodable<Context>> Encoder<'a, Context, Item> {
    pub(crate) fn new(
        writer: &'a mut Vec<u8>,
        item_count: usize,
        restart_interval: u8, // TODO: should be NonZero
        hash_index_ratio: f32,
        first_key: &'a [u8],
    ) -> Self {
        let binary_index_builder = BinaryIndexBuilder::new(item_count / restart_interval as usize);
        let hash_index_builder = HashIndexBuilder::with_hash_ratio(item_count, hash_index_ratio);

        Self {
            phantom: PhantomData,

            writer,

            state: Context::default(),

            item_count: 0,
            restart_count: 0,

            restart_interval,
            // use_prefix_truncation: true,
            binary_index_builder,
            hash_index_builder,

            base_key: first_key,

            // Resolve the SIMD kernel once here, at the entry to the per-item
            // encode loop, rather than detecting CPU features on every call.
            lsp: resolve_lsp_kernel(),
        }
    }

    // /// Toggles prefix truncation.
    // pub fn use_prefix_truncation(mut self, flag: bool) -> Self {
    //     assert!(flag, "prefix truncation is currently required to be true");

    //     self.use_prefix_truncation = flag;

    //     self
    // }

    pub(crate) fn write(&mut self, item: &'a Item) -> crate::Result<()> {
        self.write_hashed(item, None)
    }

    /// [`Self::write`], given [`crate::hash::hash64`] of the item's key when
    /// the caller holds it, which the hash index then buckets the item by
    /// instead of hashing the key again.
    pub(crate) fn write_hashed(
        &mut self,
        item: &'a Item,
        key_hash: Option<u64>,
    ) -> crate::Result<()> {
        // NOTE: Check if we are a restart marker
        if self
            .item_count
            .is_multiple_of(usize::from(self.restart_interval))
        {
            self.restart_count += 1;

            if self.restart_interval > 0 {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "we consider the caller to be trustworthy"
                )]
                self.binary_index_builder.insert(self.writer.len() as u32);
            }

            item.encode_full_into(&mut *self.writer, &mut self.state)?;

            self.base_key = item.key();
        } else {
            // SAFETY: `self.lsp` was produced by `resolve_lsp_kernel` on this
            // same host, so its required CPU feature is present (or it is the
            // scalar kernel); the call cannot execute an unsupported instruction.
            let shared_prefix_len = unsafe { (self.lsp)(self.base_key, item.key()) };
            item.encode_truncated_into(&mut *self.writer, &mut self.state, shared_prefix_len)?;
        }

        let restart_idx = self.restart_count - 1;

        if self.hash_index_builder.bucket_count() > 0 && restart_idx < MAX_POINTERS_FOR_HASH_INDEX {
            debug_assert!(
                key_hash.is_none_or(|hash| hash == crate::hash::hash64(item.key())),
                "the hash of this item's key"
            );
            let key_hash = key_hash.unwrap_or_else(|| crate::hash::hash64(item.key()));
            #[expect(
                clippy::cast_possible_truncation,
                reason = "max binary index is bound to u8 by MAX_POINTERS_FOR_HASH_INDEX"
            )]
            self.hash_index_builder.set(key_hash, restart_idx as u8);
        }

        self.item_count += 1;

        Ok(())
    }

    pub(crate) fn finish(self) -> crate::Result<()> {
        Trailer::write(self)
    }
}
