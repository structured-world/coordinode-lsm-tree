// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Multi-block bump-allocating arena for skiplist node storage.
//!
//! Blocks are allocated lazily — the arena never pre-allocates a large
//! contiguous buffer, so it works on 32-bit targets with limited address space.
//! Every block is 4 MiB (see [`BLOCK_SHIFT`]), so a memtable allocates close to
//! what it holds and an empty one holds a single block.
//! Once a block is full, a new one is allocated and the remaining space in the
//! old block is abandoned (waste is negligible for typical node allocations of
//! < 100 bytes).
//!
//! # Memory is uninitialized
//!
//! Blocks are allocated with [`alloc`](alloc::alloc::alloc), NOT `alloc_zeroed`
//! (same as the `RocksDB` arena, which uses an uninitialized `new char[]`). The
//! caller MUST fully initialize every byte it later reads before publishing the
//! allocation to other threads — the arena makes no zeroing guarantee. The
//! skiplist upholds this: each node's header, key/value fields, and all
//! `[0, height)` tower slots are written before the node is linked via a
//! release CAS, and the head sentinel's full tower is UNSET-initialized at
//! creation. This removes the per-flush zeroing cost (a fresh memtable no
//! longer eagerly zeroes its arena block).

use super::own_line::OwnLine;
#[cfg(not(feature = "std"))]
use alloc::{boxed::Box, vec::Vec};
use core::ptr;
use core::sync::atomic::{AtomicPtr, AtomicU32, Ordering};
// `parking_lot::Mutex` (std: userspace fast path, no poisoning) / `spin::Mutex`
// (no_std). The pool is locked once per 4 MiB block.
#[cfg(feature = "std")]
use parking_lot::Mutex;
#[cfg(not(feature = "std"))]
use spin::Mutex;

/// Arena blocks dropped memtables hand to the next ones, of any tree.
///
/// A block freed back to the allocator comes back as fresh pages the next
/// memtable faults in one by one; reused, it is already mapped. A tree opened
/// after another closed takes the blocks that one left, as small buffers
/// freed to the allocator would be reused, so a short-lived tree pays no more
/// than a long-lived one.
///
/// The pool keeps at most the blocks of the largest memtable dropped lately:
/// an arena that held more raises that bound to its count, and each one of
/// two blocks or more that held fewer lowers it by an eighth, at least one. A
/// flushed memtable followed by the empty one its tree closes with leaves the
/// flushed one's blocks, and after memtables shrink the bound comes down to
/// their size in a few drops.
pub(crate) struct BlockPool {
    held: Mutex<Held>,
}

/// What the pool holds: its blocks and the most it keeps.
struct Held {
    blocks: Vec<Block>,
    bound: usize,
}

/// The pool every memtable's arena uses.
///
/// Process-wide on purpose, as the allocator's own caches are: it holds raw
/// memory and no data, so no tree reads what another left. A pool per tree
/// leaves a newly opened tree to fault in fresh pages, the cost it removes.
pub(crate) static BLOCKS: BlockPool = BlockPool::new();

/// The data base of a `BLOCK_SIZE` shared heap region, held by one owner.
struct Block(*mut u8);

// SAFETY: a block is plain memory with one owner at a time, the pool or one
// arena, moved between them under the pool's lock.
unsafe impl Send for Block {}

impl BlockPool {
    pub(crate) const fn new() -> Self {
        Self {
            held: Mutex::new(Held {
                blocks: Vec::new(),
                bound: 0,
            }),
        }
    }

    /// Test-only: blocks the pool holds.
    #[cfg(test)]
    pub(crate) fn pooled(&self) -> usize {
        self.held.lock().blocks.len()
    }

    fn take(&self) -> Option<*mut u8> {
        self.held.lock().blocks.pop().map(|block| block.0)
    }

    /// Takes back `blocks` from an arena that held `arena_held` blocks.
    fn give(&self, blocks: Vec<*mut u8>, arena_held: usize) {
        let mut held = self.held.lock();
        held.bound = if arena_held >= held.bound {
            arena_held
        } else if arena_held > 1 {
            // At least a block a drop, so a small bound comes down too.
            (held.bound - held.bound.div_ceil(8)).max(arena_held)
        } else {
            // A memtable of a single block was dropped empty or nearly so,
            // as every tree's last one is: it says nothing of the size the
            // tree's memtables reach.
            held.bound
        };
        held.blocks.extend(blocks.into_iter().map(Block));
        while held.blocks.len() > held.bound {
            if let Some(block) = held.blocks.pop() {
                release(block.0);
            }
        }
    }

    /// Takes back a block an arena allocated and could not use, which counts
    /// toward no bound.
    fn give_unused(&self, block: *mut u8) {
        self.held.lock().blocks.push(Block(block));
    }
}

impl Drop for BlockPool {
    fn drop(&mut self) {
        for block in self.held.get_mut().blocks.drain(..) {
            release(block.0);
        }
    }
}

/// Releases the reference to block `ptr` its holder owns.
fn release(ptr: *mut u8) {
    // SAFETY: every block is a BLOCK_SIZE shared heap region from
    // `ensure_block`, and its holder gives up the reference it owns.
    unsafe {
        crate::byteview::ByteView::shared_heap_release(ptr, BLOCK_SIZE);
    }
}

/// Bits used for the within-block offset: 2^22 = 4 MiB per block, on every
/// target.
///
/// Every memtable, an empty one included, holds at least one block, taken
/// by the skiplist's head node. Freshly allocated memory is only reserved on
/// some platforms, while on others (Windows) the whole allocation is charged
/// to the process commit at once, so the block size is what an idle memtable
/// costs there. A block holds the largest node (a tower and a key of at most
/// `u16::MAX` bytes) many times over, and a larger memtable just takes more
/// blocks of the same size; the offset decode is one shift and one mask
/// whatever the block count.
const BLOCK_SHIFT: u32 = 22;

/// Size of each arena block in bytes.
const BLOCK_SIZE: u32 = 1 << BLOCK_SHIFT;

/// Bitmask for extracting the within-block offset from an encoded u32.
const BLOCK_MASK: u32 = BLOCK_SIZE - 1;

/// Maximum number of blocks.  Supports up to 4 GiB total arena capacity.
const MAX_BLOCKS: usize = 1 << (32 - BLOCK_SHIFT);

/// A multi-block bump-allocating arena.
///
/// Thread-safe: concurrent allocations are serialised by a CAS loop on the
/// bump cursor.  Blocks are allocated lazily via CAS on `AtomicPtr`, so only
/// the blocks that are actually needed consume memory.
///
/// The u32 offset returned by [`alloc`](Self::alloc) encodes the block
/// index in the high bits and the within-block offset in the low
/// `BLOCK_SHIFT` bits.
pub(crate) struct Arena {
    /// Block pointers.  Null means not yet allocated.  Once set to non-null,
    /// a block pointer is never modified — reads may use `Relaxed` ordering
    /// as long as the caller establishes happens-before via the skiplist CAS
    /// chain.
    blocks: Box<[AtomicPtr<u8>]>,

    /// Allocation cursor.  High 10 bits = block index, low 22 bits = offset
    /// within that block.  Starts at 1 (offset 0 is the UNSET sentinel).
    /// Every insert moves it; every search step reads `blocks`, so the two
    /// keep apart.
    cursor: OwnLine<AtomicU32>,

    /// Where blocks come from before the allocator, and go back to when the
    /// arena drops.
    pool: &'static BlockPool,
}

// Send+Sync derived automatically: all fields (Box<[AtomicPtr<_>]>, AtomicU32,
// a reference to a Sync pool) are Send+Sync.

impl Arena {
    /// Creates a new empty arena on the shared [`BLOCKS`] pool.  No memory is
    /// allocated until the first [`alloc`](Self::alloc) call.
    pub(crate) fn new() -> Self {
        Self::with_pool(&BLOCKS)
    }

    /// [`Self::new`], taking blocks from `pool` and handing them back to it.
    pub(crate) fn with_pool(pool: &'static BlockPool) -> Self {
        let mut blocks = Vec::with_capacity(MAX_BLOCKS);
        for _ in 0..MAX_BLOCKS {
            blocks.push(AtomicPtr::new(ptr::null_mut()));
        }

        Self {
            blocks: blocks.into_boxed_slice(),
            // Offset 0 is reserved as the UNSET sentinel.
            cursor: OwnLine(AtomicU32::new(1)),
            pool,
        }
    }

    /// Allocates `size` bytes with the given alignment.
    ///
    /// Returns the encoded offset, or `None` if `size` is zero,
    /// `size >= BLOCK_SIZE`, `align` is not a power of two, or the
    /// arena is exhausted (> 4 GiB total).
    pub(crate) fn alloc(&self, size: u32, align: u32) -> Option<u32> {
        if !align.is_power_of_two() || size == 0 || size >= BLOCK_SIZE {
            return None;
        }

        loop {
            // Acquire pairs with the AcqRel CAS below: any thread that reads
            // a cursor value (block_idx, offset) is guaranteed to see the
            // corresponding blocks[block_idx] pointer set by ensure_block,
            // which runs before the CAS that published this cursor value.
            let cur = self.cursor.load(Ordering::Acquire);
            let block_idx = cur >> BLOCK_SHIFT;
            let offset = cur & BLOCK_MASK;
            // Cannot overflow: offset < BLOCK_SIZE (2^22), align < BLOCK_SIZE.
            let aligned = (offset + align - 1) & !(align - 1);

            let new_end = aligned.checked_add(size)?;
            if new_end < BLOCK_SIZE {
                // Strict `<`: when new_end == BLOCK_SIZE the bitwise OR
                // on the next line would set bit BLOCK_SHIFT in new_end,
                // colliding with the block_idx bits and wrapping the
                // cursor back to offset 0 of the *current* block.
                // Falling through to the next-block path abandons any
                // remaining bytes in the current block (at most
                // `BLOCK_SIZE - offset`, including a would-have-fit
                // allocation at the end).  This waste is acceptable
                // for typical node sizes.  See #119.
                //
                // Ensure the block exists BEFORE publishing the offset via
                // CAS: otherwise another thread could read the cursor,
                // compute the same block_idx, and call decode() before the
                // block pointer is set.
                self.ensure_block(block_idx as usize);

                let new_cursor = (block_idx << BLOCK_SHIFT) | new_end;
                if self
                    .cursor
                    .compare_exchange_weak(cur, new_cursor, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    return Some((block_idx << BLOCK_SHIFT) | aligned);
                }
            } else {
                // Advance to the next block.  Ensure it exists BEFORE
                // publishing the new cursor, so that any thread reading
                // the cursor will find a valid block pointer.
                let new_block = block_idx + 1;
                if new_block as usize >= MAX_BLOCKS {
                    return None;
                }
                self.ensure_block(new_block as usize);
                let new_cursor = new_block << BLOCK_SHIFT;
                let _ = self.cursor.compare_exchange_weak(
                    cur,
                    new_cursor,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            }
        }
    }

    /// Returns a shared reference to `len` bytes at the encoded `offset`.
    ///
    /// # Safety
    ///
    /// The caller must ensure that `offset..offset+len` was previously
    /// allocated by this arena and fully initialised.  The caller must also
    /// establish happens-before (typically via the skiplist CAS chain) so
    /// that the block pointer is visible.
    pub(crate) unsafe fn get_bytes(&self, offset: u32, len: u32) -> &[u8] {
        let (ptr, off) = unsafe { self.decode(offset) };
        debug_assert!(
            off + len as usize <= BLOCK_SIZE as usize,
            "get_bytes: off={off} + len={len} exceeds BLOCK_SIZE={BLOCK_SIZE} (offset={offset})",
        );
        // SAFETY: caller guarantees the range is allocated and initialised.
        unsafe { core::slice::from_raw_parts(ptr.add(off), len as usize) }
    }

    /// The bytes at the encoded `offset` behind their native-endian `u32`
    /// length, found with one block lookup for both.
    ///
    /// # Safety
    ///
    /// As [`get_bytes`](Self::get_bytes), for the length word and the bytes it
    /// counts, which the caller wrote at `offset` in one allocation.
    pub(crate) unsafe fn get_len_prefixed_bytes(&self, offset: u32) -> &[u8] {
        let (ptr, off) = unsafe { self.decode(offset) };
        // SAFETY: the caller guarantees the length word is allocated and
        // written at `offset`; it may be unaligned.
        let len = unsafe { ptr.add(off).cast::<u32>().read_unaligned() } as usize;
        debug_assert!(
            off + 4 + len <= BLOCK_SIZE as usize,
            "get_len_prefixed_bytes: off={off} + 4 + len={len} exceeds BLOCK_SIZE",
        );
        // SAFETY: as `get_bytes`, for the `len` bytes after the length word.
        unsafe { core::slice::from_raw_parts(ptr.add(off + 4), len) }
    }

    /// Returns a zero-copy [`ByteView`](crate::byteview::ByteView) of `len`
    /// bytes at the encoded `offset`.
    ///
    /// Short spans are inlined; longer spans share the backing block's
    /// refcount, so no bytes are copied and nothing allocates. The view keeps
    /// the block alive even after the arena drops.
    ///
    /// # Safety
    ///
    /// Same contract as [`get_bytes`](Self::get_bytes): the range must have
    /// been allocated and fully initialised, with happens-before established,
    /// and its bytes must never be written again.
    ///
    /// The `bytes` slice backend cannot wrap a foreign view, so this only
    /// compiles for the default backend.
    #[cfg(not(feature = "bytes_1"))]
    pub(crate) unsafe fn get_view(&self, offset: u32, len: u32) -> crate::byteview::ByteView {
        let (ptr, off) = unsafe { self.decode(offset) };
        debug_assert!(
            off + len as usize <= BLOCK_SIZE as usize,
            "get_view: off={off} + len={len} exceeds BLOCK_SIZE={BLOCK_SIZE} (offset={offset})",
        );
        // `off` fits u32: it is masked to BLOCK_SHIFT bits by decode.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "off < BLOCK_SIZE <= u32::MAX"
        )]
        // SAFETY: `ptr` is the data base of a live shared heap region (the
        // arena holds a reference for its whole lifetime); the caller
        // guarantees the span is allocated, initialised and immutable.
        unsafe {
            crate::byteview::ByteView::view_of_shared(ptr, off as u32, len, BLOCK_SIZE)
        }
    }

    /// A zero-copy view of the bytes at the encoded `offset` behind their
    /// native-endian `u32` length, found with one block lookup for both.
    ///
    /// # Safety
    ///
    /// As [`get_view`](Self::get_view), for the length word and the bytes it
    /// counts, which the caller wrote at `offset` in one allocation.
    #[cfg(not(feature = "bytes_1"))]
    pub(crate) unsafe fn get_len_prefixed_view(&self, offset: u32) -> crate::byteview::ByteView {
        let (ptr, off) = unsafe { self.decode(offset) };
        // SAFETY: the caller guarantees the length word is allocated and
        // written at `offset`; it may be unaligned.
        let len = unsafe { ptr.add(off).cast::<u32>().read_unaligned() };
        debug_assert!(
            off + 4 + len as usize <= BLOCK_SIZE as usize,
            "get_len_prefixed_view: off={off} + 4 + len={len} exceeds BLOCK_SIZE",
        );
        #[expect(
            clippy::cast_possible_truncation,
            reason = "off < BLOCK_SIZE <= u32::MAX"
        )]
        // SAFETY: as `get_view`, for the `len` bytes after the length word.
        unsafe {
            crate::byteview::ByteView::view_of_shared(ptr, off as u32 + 4, len, BLOCK_SIZE)
        }
    }

    /// Returns an exclusive reference to `len` bytes at the encoded `offset`.
    ///
    /// # Safety
    ///
    /// The caller must ensure exclusive access to the given range.
    #[expect(
        clippy::mut_from_ref,
        reason = "interior mutability by design; caller guarantees exclusive access"
    )]
    pub(crate) unsafe fn get_bytes_mut(&self, offset: u32, len: u32) -> &mut [u8] {
        let (ptr, off) = unsafe { self.decode(offset) };
        // SAFETY: caller guarantees exclusive access (typically right after alloc,
        // before the node offset is published to other threads).
        unsafe { core::slice::from_raw_parts_mut(ptr.add(off), len as usize) }
    }

    /// Interprets 4 bytes at `offset` as an [`AtomicU32`] reference.
    ///
    /// # Safety
    ///
    /// - `offset` must be 4-byte aligned.
    /// - The region `[offset, offset+4)` must have been previously allocated.
    /// - No `&mut` reference to the same 4 bytes may exist concurrently.
    pub(crate) unsafe fn get_atomic_u32(&self, offset: u32) -> &AtomicU32 {
        let (ptr, off) = unsafe { self.decode(offset) };
        // SAFETY: caller guarantees alignment and prior allocation.
        // alloc(..., 4) ensures within-block alignment; the block base has
        // at least pointer-width alignment from the global allocator.
        #[expect(
            clippy::cast_ptr_alignment,
            reason = "caller guarantees 4-byte alignment via alloc(..., 4)"
        )]
        let atom_ptr = unsafe { ptr.add(off).cast::<u32>() };
        unsafe { AtomicU32::from_ptr(atom_ptr) }
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    /// Decodes an encoded offset into `(block_base_ptr, within_block_offset)`.
    ///
    /// Decodes an encoded offset into `(block_base_ptr, within_block_offset)`.
    ///
    /// Hot path: single `Acquire` load returns the cached block pointer.
    /// Cold path: spins until the block pointer becomes visible (another
    /// thread's `ensure_block` is in progress).
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "block_idx < MAX_BLOCKS by construction (alloc enforces this)"
    )]
    unsafe fn decode(&self, offset: u32) -> (*mut u8, usize) {
        let block_idx = (offset >> BLOCK_SHIFT) as usize;
        let off = (offset & BLOCK_MASK) as usize;

        let ptr = self.blocks[block_idx].load(Ordering::Acquire);
        if ptr.is_null() {
            return (self.wait_for_block(block_idx), off);
        }
        (ptr, off)
    }

    /// The pointer of block `block_idx`, which another thread's `ensure_block`
    /// is still publishing. Out of line, so the search steps that decode an
    /// offset carry only the load and the branch.
    #[cold]
    #[inline(never)]
    #[expect(
        clippy::indexing_slicing,
        reason = "block_idx < MAX_BLOCKS by construction (alloc enforces this)"
    )]
    fn wait_for_block(&self, block_idx: usize) -> *mut u8 {
        // Spin briefly: ensure_block uses CAS with AcqRel, so the pointer
        // becomes visible after a few iterations.
        for _ in 0..1000 {
            core::hint::spin_loop();
            let ptr = self.blocks[block_idx].load(Ordering::Acquire);
            if !ptr.is_null() {
                return ptr;
            }
        }
        // Still null after spinning: allocate the block ourselves.
        self.ensure_block(block_idx);
        self.blocks[block_idx].load(Ordering::Acquire)
    }

    /// Ensures that the block at `idx` is allocated.  Uses CAS to avoid
    /// double-allocation when multiple threads race.
    #[expect(
        clippy::indexing_slicing,
        reason = "idx < MAX_BLOCKS enforced by alloc()"
    )]
    fn ensure_block(&self, idx: usize) {
        if self.blocks[idx].load(Ordering::Acquire).is_null() {
            // Each block is a byteview shared-heap region (refcount header +
            // BLOCK_SIZE data bytes, 8-byte aligned — more than the 4 bytes
            // AtomicU32 tower pointers need). The stored pointer is the DATA
            // base, so every offset computation below is unchanged; the
            // header is what lets `get_view` hand out zero-copy ByteViews
            // over node keys and values, each holding its own reference so
            // the block outlives the arena if a view does.
            //
            // Blocks are NOT zeroed: like RocksDB's arena (`new char[]`,
            // deliberately uninitialized), the skiplist fully initializes
            // every node — header, key/value fields, and all `[0, height)`
            // tower slots — BEFORE the node is published (linked via a
            // release CAS), and the head sentinel's tower is explicitly
            // UNSET-initialized at creation. No reader ever observes an
            // unwritten byte, so eager zeroing is pure waste.
            //
            // A block a dropped arena handed to the pool is taken first: its
            // pages are already mapped, and nothing reads it any more.
            let raw = self
                .pool
                .take()
                .unwrap_or_else(|| crate::byteview::ByteView::alloc_shared_heap(BLOCK_SIZE));

            // CAS null → raw.  If another thread won, give our block back.
            if self.blocks[idx]
                .compare_exchange(ptr::null_mut(), raw, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                self.pool.give_unused(raw);
            }
        }
    }
}

impl Default for Arena {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        let mut held = 0;
        let mut unviewed = Vec::new();
        for block in &*self.blocks {
            let ptr = block.load(Ordering::Relaxed);
            if ptr.is_null() {
                continue;
            }
            held += 1;
            // SAFETY: the arena holds a reference to every block it set, and
            // with the arena gone no view of it can be taken any more.
            if unsafe { crate::byteview::ByteView::shared_heap_is_unique(ptr) } {
                unviewed.push(ptr);
            } else {
                // Outstanding views (ByteViews handed out by get_view) each
                // hold their own reference, so the block stays alive until
                // the last of them drops.
                release(ptr);
            }
        }
        self.pool.give(unviewed, held);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, reason = "tests use expect for brevity")]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::useless_vec,
    clippy::doc_markdown,
    clippy::stable_sort_primitive,
    reason = "test code"
)]
mod tests;
