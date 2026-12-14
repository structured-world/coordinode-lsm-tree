// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The table of one cache shard: a chained hash table whose readers take no
//! lock and whose writers take only the bucket they change.
//!
//! Entries live in slots of a slab that only grows and is freed with the
//! table, so a reader may follow any link it ever saw: the memory is there,
//! whatever the slot holds by then. Chains link slots by number. Each slot
//! carries one word of state (`meta`): how many readers hold it, whether it is
//! free, visible or retired, its S3-FIFO frequency and queue, and a version
//! that changes every time the slot is freed.
//!
//! - **A reader** walks its bucket's chain reading only atomics, and checks
//!   the version around each step: a slot freed and reused under it sends it
//!   back to the bucket's head. On a slot of its hash it adds itself to the
//!   slot's readers with one compare-exchange, which succeeds only on a
//!   visible slot of the version it saw; from there the key and value cannot
//!   be dropped until it lets go.
//! - **A writer** changes a chain holding a lock bit in its bucket's head,
//!   which readers mask off and never wait on: writers of other buckets go
//!   on in parallel. It links a new slot with one store, and takes an entry
//!   out by unlinking its slot and retiring it: a retired slot is freed by
//!   the writer when no reader holds it, and otherwise by the last reader to
//!   let go. A replaced entry's new slot takes the old one's place in the
//!   chain in one store, so a reader finds one of the two. Slots come off a
//!   free list whose head carries a tag against reuse under a popper, or
//!   fresh from the slab, whose segments are installed by compare-exchange.
//! - **The buckets** double when the table holds an entry per two buckets.
//!   One writer rebuilds them under a counter that is odd while it runs: it
//!   takes every bucket's lock bit, so no chain changes under it, relinks
//!   every slot into the new array and leaves the old one locked for good. A
//!   writer that finds the counter moved starts over on the new array; a
//!   reader that found nothing answers only if the counter stood still and
//!   even through its walk. Old bucket arrays are kept until the table drops.

use super::Evicted;
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cell::UnsafeCell;
use core::mem::MaybeUninit;
use sync::{AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Mutex, Ordering};

/// The atomics and the lock the table is built of: loom's in its models
/// (tests built with `--cfg loom`), which explore every order the table's
/// threads can take. A build with `--cfg loom` that is not a test, such as a
/// lint of the whole crate, takes the ordinary ones.
mod sync {
    #[cfg(not(all(test, loom)))]
    pub(super) use core::sync::atomic::{AtomicPtr, AtomicU32, AtomicUsize, Ordering};
    #[cfg(all(test, loom))]
    pub(super) use loom::sync::atomic::{AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Ordering};
    #[cfg(not(all(test, loom)))]
    pub(super) use portable_atomic::AtomicU64;

    #[cfg(all(feature = "std", not(all(test, loom))))]
    pub(super) type Mutex<T> = parking_lot::Mutex<T>;
    // no-std: the spin lock below is the no-std arm already.
    #[cfg(all(not(feature = "std"), not(all(test, loom))))]
    pub(super) type Mutex<T> = spin::Mutex<T>;

    /// loom's lock, with the calls of the others.
    #[cfg(all(test, loom))]
    pub(super) struct Mutex<T>(loom::sync::Mutex<T>);

    #[cfg(all(test, loom))]
    impl<T> Mutex<T> {
        pub(super) fn new(value: T) -> Self {
            Self(loom::sync::Mutex::new(value))
        }

        pub(super) fn lock(&self) -> loom::sync::MutexGuard<'_, T> {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }

        pub(super) fn try_lock(&self) -> Option<loom::sync::MutexGuard<'_, T>> {
            self.0.try_lock().ok()
        }
    }

    /// A pause in a wait for another thread: a yield to loom's scheduler in
    /// its models, which otherwise explore the wait forever.
    #[inline]
    pub(super) fn pause() {
        #[cfg(all(test, loom))]
        loom::thread::yield_now();
        #[cfg(not(all(test, loom)))]
        core::hint::spin_loop();
    }
}

/// No slot: the end of a chain or of the free list. Slot numbers stay below
/// it, so a bucket head has its top bit free for [`LOCKED`].
const NIL: u32 = 0x7FFF_FFFF;

/// The heaviest entry a slot holds: its weight is kept in 32 bits, so a slot
/// of a shadow cache's 8-byte key and 4-byte value takes 40 bytes.
pub(super) const MAX_WEIGHT: u64 = u32::MAX as u64;

/// Set in a bucket head while a writer changes its chain.
const LOCKED: u32 = 1 << 31;

/// One reader in a slot's `meta`, and the bits that count them.
const REF: u64 = 1;
const REFS: u64 = (1 << 24) - 1;

/// A slot's state in its `meta`.
const STATE: u64 = 0b11 << 24;
/// Holds nothing; on the free list, or about to be.
const FREE: u64 = 0;
/// Holds an entry, linked in its bucket's chain.
const VISIBLE: u64 = 1 << 24;
/// Holds an entry taken out of the table, until its last reader lets go.
const RETIRED: u64 = 2 << 24;

/// The S3-FIFO frequency in a slot's `meta`: two bits.
const FREQ_SHIFT: u32 = 26;
const FREQ: u64 = 0b11 << FREQ_SHIFT;
const FREQ_ONE: u64 = 1 << FREQ_SHIFT;

/// Set in `meta` while the entry is in the main queue, clear in the small one.
const MAIN: u64 = 1 << 28;

/// Set in `meta` of an entry too heavy for its shard's queues: it is in
/// neither, and whoever owns the table accounts for it apart.
const LARGE: u64 = 1 << 29;

/// Where an entry is queued.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Queue {
    Small,
    Main,
    Large,
}

impl Queue {
    const fn flags(self) -> u64 {
        match self {
            Self::Small => 0,
            Self::Main => MAIN,
            Self::Large => LARGE,
        }
    }

    const fn of(meta: u64) -> Self {
        if meta & LARGE != 0 {
            Self::Large
        } else if meta & MAIN != 0 {
            Self::Main
        } else {
            Self::Small
        }
    }
}

/// The version takes the upper half of `meta`.
const VERSION_SHIFT: u32 = 32;

/// Slots of the first segment of the slab; each next one holds twice the last.
const FIRST: u32 = 32;
/// Segments enough for every slot number below [`NIL`]: 26 hold
/// `FIRST * (2^26 - 1)`, 32 short of them.
const SEGMENTS: usize = 27;

const _: () = assert!(
    place(NIL - 1).0 < SEGMENTS,
    "the last slot number has a segment"
);

/// Buckets of a new table.
const FIRST_BUCKETS: usize = 16;

/// `meta` of the same slot freed: the next version, no readers, no flags.
const fn freed(meta: u64) -> u64 {
    ((meta >> VERSION_SHIFT).wrapping_add(1) << VERSION_SHIFT) | FREE
}

/// The version held in `meta`.
const fn version_of(meta: u64) -> u32 {
    (meta >> VERSION_SHIFT) as u32
}

/// The bucket of `hash` among `mask + 1`. The hash is mixed once more, so the
/// bits that picked the shard do not also pick the bucket.
const fn bucket_of(hash: u64, mask: usize) -> usize {
    (hash.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize & mask
}

/// The segment of slot `link` and its place there.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a place in a segment is below the slot number, a u32"
)]
const fn place(link: u32) -> (usize, usize) {
    let n = link as u64 + FIRST as u64;
    let segment = n.ilog2() - FIRST.ilog2();
    let offset = n - ((FIRST as u64) << segment);
    (segment as usize, offset as usize)
}

/// Slots of segment `segment`.
const fn segment_len(segment: usize) -> usize {
    (FIRST as usize) << segment
}

/// One more wait for a bucket another writer holds: a spin at first, then
/// the core given up, so a holder the scheduler took off its core gets it
/// back sooner than a waiter spinning through its time slice.
#[inline]
pub(super) fn relax(spins: &mut u32) {
    *spins = spins.saturating_add(1);
    if cfg!(all(test, loom)) || *spins < 64 {
        sync::pause();
        return;
    }
    // no-std: a caller-provided yield hook.
    #[cfg(feature = "std")]
    std::thread::yield_now();
    #[cfg(not(feature = "std"))]
    core::hint::spin_loop();
}

/// The buckets this thread holds, counted in builds with debug assertions:
/// a thread that holds one and waits for another, or rebuilds the table,
/// would wait on itself where the two are the same. Not in loom's models,
/// whose threads share one thread's locals.
mod held {
    #[cfg(all(debug_assertions, feature = "std", not(loom)))]
    std::thread_local! {
        static BUCKETS: core::cell::Cell<isize> = const { core::cell::Cell::new(0) };
    }

    #[inline]
    pub(super) fn add(by: isize) {
        #[cfg(all(debug_assertions, feature = "std", not(loom)))]
        BUCKETS.with(|held| held.set(held.get() + by));
        #[cfg(not(all(debug_assertions, feature = "std", not(loom))))]
        let _ = by;
    }

    #[inline]
    pub(super) fn assert_none(what: &str) {
        #[cfg(all(debug_assertions, feature = "std", not(loom)))]
        BUCKETS.with(|held| {
            assert_eq!(
                held.get(),
                0,
                "{what} waited for by a thread holding a bucket"
            );
        });
        #[cfg(not(all(debug_assertions, feature = "std", not(loom))))]
        let _ = what;
    }
}

/// The free list's head: the first free slot, and a tag every pop and push
/// changes, so a popper that read a head and its link cannot take a slot
/// that was popped, reused and pushed back under it.
const fn free_head(link: u32, tag: u32) -> u64 {
    ((tag as u64) << 32) | link as u64
}

#[expect(clippy::cast_possible_truncation, reason = "the low half is the link")]
const fn free_link(head: u64) -> u32 {
    head as u32
}

const fn free_tag(head: u64) -> u32 {
    (head >> 32) as u32
}

struct Slot<K, V> {
    meta: AtomicU64,
    /// The entry's hash, written while the slot is free.
    hash: AtomicU64,
    /// The next slot of the chain, or of the free list while free.
    next: AtomicU32,
    /// The entry's weight, written while the slot is free: 32 bits, beside
    /// `next` in one word (see [`MAX_WEIGHT`]).
    weight: AtomicU32,
    key: UnsafeCell<MaybeUninit<K>>,
    value: UnsafeCell<MaybeUninit<V>>,
}

#[cfg(all(test, loom))]
#[expect(clippy::expect_used, reason = "test setup and assertions")]
mod loom_tests;

/// The bit of [`Writes::holders`] for the bucket whose head is `head`: the
/// heads of an array lie side by side, so each of a small table's buckets
/// has a bit of its own.
#[cfg(all(test, loom))]
fn holder_bit(head: &AtomicU32) -> usize {
    1 << (core::ptr::from_ref(head).addr() / size_of::<AtomicU32>() % usize::BITS as usize)
}

/// Bytes a slot of keys `K` and values `V` takes in the slab.
#[cfg(test)]
pub(super) const fn slot_bytes<K, V>() -> usize {
    size_of::<Slot<K, V>>()
}

impl<K, V> Slot<K, V> {
    fn empty() -> Self {
        Self {
            meta: AtomicU64::new(FREE),
            hash: AtomicU64::new(0),
            next: AtomicU32::new(NIL),
            weight: AtomicU32::new(0),
            key: UnsafeCell::new(MaybeUninit::uninit()),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }
}

/// The heads of the chains, a power of two of them.
#[derive(Clone, Copy)]
struct Buckets<'a> {
    heads: &'a [AtomicU32],
}

impl<'a> Buckets<'a> {
    /// A new array of `len` empty chains, to be freed by [`Self::free`].
    fn allocate(len: usize) -> *mut AtomicU32 {
        let heads: Box<[AtomicU32]> = (0..len).map(|_| AtomicU32::new(NIL)).collect();
        Box::into_raw(heads).cast()
    }

    /// The `len` heads at `at`.
    ///
    /// # Safety
    ///
    /// `at` came from [`Self::allocate`] with at least `len` heads and is not
    /// freed while `'a` lasts.
    #[expect(unsafe_code, reason = "see safety")]
    const unsafe fn at(at: *const AtomicU32, len: usize) -> Self {
        Self {
            // SAFETY: the caller's contract.
            heads: unsafe { core::slice::from_raw_parts(at, len) },
        }
    }

    /// Frees an array of `len` heads.
    ///
    /// # Safety
    ///
    /// `at` came from [`Self::allocate`] with `len` heads, is freed once, and
    /// nothing reads it afterwards.
    #[expect(unsafe_code, reason = "see safety")]
    unsafe fn free(at: *mut AtomicU32, len: usize) {
        // SAFETY: the caller's contract.
        unsafe {
            drop(Box::from_raw(core::ptr::slice_from_raw_parts_mut(at, len)));
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a bucket number is masked to the count"
    )]
    fn head(self, hash: u64) -> &'a AtomicU32 {
        &self.heads[bucket_of(hash, self.heads.len() - 1)]
    }
}

/// A bucket array readers may still be walking, and its length: freed with
/// the table.
struct Retired(*mut AtomicU32, usize);

// SAFETY: the pointer is only dereferenced to free it, by the table's drop.
#[expect(unsafe_code, reason = "see safety")]
unsafe impl Send for Retired {}

/// A slot and the version it held an entry at: stale once the slot was freed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Node {
    pub(super) link: u32,
    version: u32,
}

impl Node {
    /// The node packed in a word, for a queue of words.
    pub(super) const fn pack(self) -> u64 {
        ((self.version as u64) << 32) | self.link as u64
    }

    #[expect(clippy::cast_possible_truncation, reason = "the halves of the word")]
    pub(super) const fn unpack(word: u64) -> Self {
        Self {
            link: word as u32,
            version: (word >> 32) as u32,
        }
    }
}

/// See the module docs.
pub(super) struct Table<K, V> {
    segments: [AtomicPtr<Slot<K, V>>; SEGMENTS],
    /// The bucket array, and its length less one beside it: one load each,
    /// with no header to chase. A rebuild stores the array first, and a
    /// reader loads the mask first, so a reader's mask is never of a longer
    /// array than the one it then loads.
    buckets: AtomicPtr<AtomicU32>,
    mask: AtomicUsize,
    /// Odd while the buckets are rebuilt, and changed by every rebuild.
    rebuilds: AtomicUsize,
    writes: Writes,
}

/// What writers store to on every change, on cache lines of their own: the
/// fields above them are read by every lookup and written by a rebuild alone.
#[repr(align(64))]
struct Writes {
    /// The free slots, linked by `next`, under a tag (see [`free_head`]).
    free: AtomicU64,
    /// Slots ever handed out: every slot number below it is in the slab.
    allocated: AtomicU32,
    /// Entries visible now.
    len: AtomicUsize,
    /// Held by the one writer rebuilding the buckets, with the arrays it
    /// left behind; a reader that finds a rebuild under way waits on it.
    rebuild: Mutex<Vec<Retired>>,
    /// The buckets writers hold, a bit each, in loom's models.
    #[cfg(all(test, loom))]
    holders: AtomicUsize,
}

// SAFETY: a reader on any thread reads keys and values in place (`Sync`) and
// may be the one to drop them (`Send`); the rest is atomics and a lock.
#[expect(unsafe_code, reason = "see safety")]
unsafe impl<K: Send + Sync, V: Send + Sync> Sync for Table<K, V> {}
// SAFETY: the table owns its keys and values.
#[expect(unsafe_code, reason = "see safety")]
unsafe impl<K: Send, V: Send> Send for Table<K, V> {}

impl<K, V> Table<K, V> {
    pub(super) fn new() -> Self {
        Self {
            segments: core::array::from_fn(|_| AtomicPtr::new(core::ptr::null_mut())),
            buckets: AtomicPtr::new(Buckets::allocate(FIRST_BUCKETS)),
            mask: AtomicUsize::new(FIRST_BUCKETS - 1),
            rebuilds: AtomicUsize::new(0),
            writes: Writes {
                free: AtomicU64::new(free_head(NIL, 0)),
                allocated: AtomicU32::new(0),
                len: AtomicUsize::new(0),
                rebuild: Mutex::new(Vec::new()),
                #[cfg(all(test, loom))]
                holders: AtomicUsize::new(0),
            },
        }
    }

    /// Entries visible now.
    pub(super) fn len(&self) -> usize {
        self.writes.len.load(Ordering::Relaxed)
    }

    /// The slot numbered `link`: a number read from this table's heads, links
    /// or free list, or handed out by [`Self::allocate`].
    #[expect(
        clippy::indexing_slicing,
        reason = "a slot number below NIL has a segment"
    )]
    fn slot(&self, link: u32) -> &Slot<K, V> {
        debug_assert!(link < NIL);
        let (segment, offset) = place(link);
        let base = self.segments[segment].load(Ordering::Acquire);
        debug_assert!(!base.is_null());
        // SAFETY: a slot number reaches a reader only through a store made
        // after its segment was stored, and segments live as long as the
        // table; `offset` is below the segment's length by `place`.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            &*base.add(offset)
        }
    }

    fn buckets(&self) -> Buckets<'_> {
        let mask = self.mask.load(Ordering::Acquire);
        let at = self.buckets.load(Ordering::Acquire);
        // SAFETY: every array ever stored lives as long as the table, and the
        // array loaded after a mask is the mask's own or a longer one.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            Buckets::at(at, mask + 1)
        }
    }

    /// Puts a freed slot, its entry already dropped, on the free list.
    fn push_free(&self, link: u32) {
        let slot = self.slot(link);
        let free = &self.writes.free;
        let mut head = free.load(Ordering::Relaxed);
        loop {
            // Released, as in `fill`: a reader that takes this link for the
            // entry's sees the store that freed the slot too.
            slot.next.store(free_link(head), Ordering::Release);
            let to = free_head(link, free_tag(head).wrapping_add(1));
            match free.compare_exchange_weak(head, to, Ordering::Release, Ordering::Relaxed) {
                Ok(_) => return,
                Err(now) => head = now,
            }
        }
    }

    /// A free slot, from the free list or fresh from the slab.
    fn allocate(&self) -> u32 {
        let free = &self.writes.free;
        let mut head = free.load(Ordering::Acquire);
        while free_link(head) != NIL {
            let link = free_link(head);
            // The link may be stale by now: the tag in the exchange below
            // fails then.
            let next = self.slot(link).next.load(Ordering::Relaxed);
            let to = free_head(next, free_tag(head).wrapping_add(1));
            match free.compare_exchange_weak(head, to, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return link,
                Err(now) => head = now,
            }
        }
        let link = self.writes.allocated.fetch_add(1, Ordering::Relaxed);
        assert!(link < NIL, "a cache shard holds fewer than 2^31 entries");
        let (segment, _) = place(link);
        if let Some(at) = self.segments.get(segment)
            && at.load(Ordering::Acquire).is_null()
        {
            let slots: Box<[Slot<K, V>]> =
                (0..segment_len(segment)).map(|_| Slot::empty()).collect();
            let new = Box::into_raw(slots).cast::<Slot<K, V>>();
            if at
                .compare_exchange(
                    core::ptr::null_mut(),
                    new,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                // Another writer of this segment installed its own.
                // SAFETY: just made from a boxed slice of this length and
                // never shared.
                #[expect(unsafe_code, reason = "see safety")]
                unsafe {
                    drop(Box::from_raw(core::ptr::slice_from_raw_parts_mut(
                        new,
                        segment_len(segment),
                    )));
                }
            }
        }
        link
    }

    /// Lets go of a slot a reader held, freeing it when it was retired and
    /// this reader was its last.
    #[inline]
    fn unpin(&self, link: u32, slot: &Slot<K, V>) {
        let before = slot.meta.fetch_sub(REF, Ordering::AcqRel);
        if before & (STATE | REFS) != RETIRED | REF {
            return;
        }
        self.free_retired(link, slot, before);
    }

    /// Frees the slot a retired entry's last reader let go of: rare, and out
    /// of line, so every place a reader lets go keeps only the decrement.
    #[cold]
    #[inline(never)]
    fn free_retired(&self, link: u32, slot: &Slot<K, V>, before: u64) {
        // Retired with no reader left: no reader can join a retired slot and
        // its writer left it to its readers, so the word is this thread's.
        slot.meta.store(freed(before), Ordering::Release);
        // SAFETY: the slot held an entry until the store above, and nothing
        // reads the entry of a free slot.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            (*slot.key.get()).assume_init_drop();
            (*slot.value.get()).assume_init_drop();
        }
        self.push_free(link);
    }

    /// Holds the slot of `node` while it still holds the node's entry,
    /// whatever its key, without counting a hit.
    #[cfg(any(feature = "std", test))]
    pub(super) fn pin_node(&self, node: Node) -> Option<Pinned<'_, K, V>> {
        if node.link >= self.writes.allocated.load(Ordering::Acquire) {
            return None;
        }
        let slot = self.slot(node.link);
        let mut seen = slot.meta.load(Ordering::Acquire);
        loop {
            if seen & STATE != VISIBLE || version_of(seen) != node.version {
                return None;
            }
            match slot.meta.compare_exchange_weak(
                seen,
                seen + REF,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(Pinned {
                        table: self,
                        slot,
                        link: node.link,
                    });
                }
                Err(now) => seen = now,
            }
        }
    }

    /// The node of every slot visible now, as of each slot's look.
    #[cfg(any(feature = "std", test))]
    pub(super) fn nodes(&self) -> impl Iterator<Item = Node> + '_ {
        let allocated = self.writes.allocated.load(Ordering::Acquire);
        (0..allocated).filter_map(move |link| {
            let (segment, _) = place(link);
            // A slot number handed out before its segment was installed.
            if self
                .segments
                .get(segment)?
                .load(Ordering::Acquire)
                .is_null()
            {
                return None;
            }
            let meta = self.slot(link).meta.load(Ordering::Acquire);
            (meta & STATE == VISIBLE).then_some(Node {
                link,
                version: version_of(meta),
            })
        })
    }

    fn meta(&self, link: u32) -> u64 {
        self.slot(link).meta.load(Ordering::Acquire)
    }

    /// Whether `node`'s slot still holds the entry the node was made for.
    pub(super) fn is_live(&self, node: Node) -> bool {
        let meta = self.meta(node.link);
        meta & STATE == VISIBLE && version_of(meta) == node.version
    }

    pub(super) fn hash(&self, link: u32) -> u64 {
        self.slot(link).hash.load(Ordering::Acquire)
    }

    pub(super) fn weight(&self, link: u32) -> u64 {
        u64::from(self.slot(link).weight.load(Ordering::Acquire))
    }

    /// The frequency and queue of `node`'s entry, or `None` once the slot
    /// holds another or none.
    pub(super) fn state(&self, node: Node) -> Option<(u8, Queue)> {
        let meta = self.meta(node.link);
        (meta & STATE == VISIBLE && version_of(meta) == node.version)
            .then(|| (((meta & FREQ) >> FREQ_SHIFT) as u8, Queue::of(meta)))
    }

    /// Changes the frequency and queue of `node`'s entry from `from` to
    /// `to`, in one exchange that fails when the entry is gone or either has
    /// moved since: readers raise the frequency, and the writer that holds
    /// the node is the one to lower it or move the queue.
    pub(super) fn exchange(&self, node: Node, from: (u8, Queue), to: (u8, Queue)) -> bool {
        let slot = self.slot(node.link);
        let mut seen = slot.meta.load(Ordering::Acquire);
        loop {
            if seen & STATE != VISIBLE
                || version_of(seen) != node.version
                || (((seen & FREQ) >> FREQ_SHIFT) as u8, Queue::of(seen)) != from
            {
                return false;
            }
            let flags = (u64::from(to.0) << FREQ_SHIFT) & FREQ | to.1.flags();
            let new = (seen & !(FREQ | MAIN | LARGE)) | flags;
            match slot
                .meta
                .compare_exchange_weak(seen, new, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return true,
                Err(now) => seen = now,
            }
        }
    }

    /// [`Self::exchange`] for a move that carries the entry's bytes from one
    /// queue's tally to another's: returns the weight of the entry moved.
    ///
    /// The weight is read before the exchange. Read after, it could be that
    /// of an entry a writer put in the slot once this one was removed, which
    /// discounts this entry's own weight. Read before, it is this entry's:
    /// the acquiring load of a later entry's weight would make the exchange
    /// see the slot freed since, and fail.
    pub(super) fn exchange_weighed(
        &self,
        node: Node,
        from: (u8, Queue),
        to: (u8, Queue),
    ) -> Option<u64> {
        let weight = self.weight(node.link);
        self.exchange(node, from, to).then_some(weight)
    }

    /// Buckets locked by a writer now.
    #[cfg(test)]
    pub(super) fn locked_buckets(&self) -> usize {
        self.buckets()
            .heads
            .iter()
            .filter(|head| head.load(Ordering::Relaxed) & LOCKED != 0)
            .count()
            + usize::from(self.writes.rebuild.try_lock().is_none())
    }

    /// Locks the bucket of `hash`, growing the buckets first where the table
    /// holds an entry per two. A writer that does not `wait` gives up at a
    /// bucket another writer holds, and leaves the growth, which waits for
    /// every bucket, to one that does.
    pub(super) fn bucket(&self, hash: u64, wait: bool) -> Option<Bucket<'_, K, V>> {
        // Two buckets an entry: most chains hold one slot, so a lookup reads
        // one slot's cache line, at four bytes a bucket.
        if wait && self.len() * 2 > self.mask.load(Ordering::Relaxed) {
            self.grow();
        }
        self.lock_bucket(hash, wait)
    }

    fn lock_bucket(&self, hash: u64, wait: bool) -> Option<Bucket<'_, K, V>> {
        if wait {
            held::assert_none("a bucket");
        }
        'retry: loop {
            let rebuilds = self.rebuilds.load(Ordering::Acquire);
            if rebuilds & 1 == 1 {
                if !wait {
                    return None;
                }
                drop(self.writes.rebuild.lock());
                continue;
            }
            let head = self.buckets().head(hash);
            // Test, then set: a writer waiting on a held bucket only reads
            // its head, so the holder's stores to it are the only writes to
            // that cache line, and the set is an exchange that succeeds only
            // on the free head it read.
            let mut spins = 0_u32;
            loop {
                let seen = head.load(Ordering::Relaxed);
                if seen & LOCKED == 0 {
                    if head
                        .compare_exchange_weak(
                            seen,
                            seen | LOCKED,
                            Ordering::Acquire,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        break;
                    }
                    continue;
                }
                if !wait {
                    return None;
                }
                // Held by another writer of this bucket, or by a rebuild
                // that left this array locked for good.
                if self.rebuilds.load(Ordering::Acquire) != rebuilds {
                    continue 'retry;
                }
                relax(&mut spins);
            }
            if self.rebuilds.load(Ordering::Acquire) == rebuilds {
                held::add(1);
                #[cfg(all(test, loom))]
                assert_eq!(
                    self.writes
                        .holders
                        .fetch_or(holder_bit(head), Ordering::SeqCst)
                        & holder_bit(head),
                    0,
                    "two writers hold a bucket"
                );
                return Some(Bucket { table: self, head });
            }
            // A rebuild began after the look above and waits for this bit.
            head.fetch_and(!LOCKED, Ordering::Release);
        }
    }

    /// Doubles the buckets, relinking every visible slot, unless another
    /// writer is at it.
    #[cold]
    fn grow(&self) {
        held::assert_none("a rebuild");
        let Some(mut retired) = self.writes.rebuild.try_lock() else {
            return;
        };
        let old = self.buckets();
        if self.len() * 2 < old.heads.len() {
            // Grown by the writer this one waited on.
            return;
        }
        let old_at = self.buckets.load(Ordering::Relaxed);
        let len = old.heads.len() * 2;
        let new_at = Buckets::allocate(len);
        // SAFETY: just allocated with this length, and freed only with the
        // table.
        #[expect(unsafe_code, reason = "see safety")]
        let new = unsafe { Buckets::at(new_at, len) };
        self.rebuilds.fetch_add(1, Ordering::AcqRel);
        for head in old.heads {
            // Every chain held, for good: a writer of this array that still
            // waits on it sees the counter move and starts over.
            let mut spins = 0_u32;
            loop {
                let seen = head.load(Ordering::Relaxed);
                if seen & LOCKED == 0
                    && head
                        .compare_exchange_weak(
                            seen,
                            seen | LOCKED,
                            Ordering::Acquire,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                {
                    break;
                }
                relax(&mut spins);
            }
            let mut link = head.load(Ordering::Relaxed) & !LOCKED;
            while link != NIL {
                let slot = self.slot(link);
                let next = slot.next.load(Ordering::Relaxed);
                let to = new.head(slot.hash.load(Ordering::Relaxed));
                slot.next
                    .store(to.load(Ordering::Relaxed), Ordering::Release);
                to.store(link, Ordering::Relaxed);
                link = next;
            }
        }
        self.buckets.store(new_at, Ordering::Release);
        self.mask.store(len - 1, Ordering::Release);
        self.rebuilds.fetch_add(1, Ordering::Release);
        retired.push(Retired(old_at, old.heads.len()));
    }
}

impl<K: Eq, V> Table<K, V> {
    /// Waits for the rebuild behind the lock its writer holds: a writer the
    /// scheduler took off its core mid-rebuild would otherwise have every
    /// reader of the shard spin through its whole time slice. Out of line,
    /// so a lookup keeps none of the lock's code.
    #[cold]
    #[inline(never)]
    fn wait_rebuild(&self) {
        drop(self.writes.rebuild.lock());
    }

    /// Finds `key` and holds its slot, counting a hit on it when `hit`.
    pub(super) fn pin(&self, hash: u64, key: &K, hit: bool) -> Option<Pinned<'_, K, V>> {
        'walk: loop {
            let rebuilds = self.rebuilds.load(Ordering::Acquire);
            if rebuilds & 1 == 1 {
                self.wait_rebuild();
                continue;
            }
            let buckets = self.buckets();
            let mask = buckets.heads.len() - 1;
            let bucket = bucket_of(hash, mask);
            let mut link = buckets.head(hash).load(Ordering::Acquire) & !LOCKED;
            let mut steps = 0_u32;
            while link != NIL {
                let slot = self.slot(link);
                let meta = slot.meta.load(Ordering::Acquire);
                if meta & STATE == FREE {
                    continue 'walk;
                }
                // Acquired, against the release in `fill`: a reader that sees
                // the hash of the entry now in a reused slot sees the store
                // that freed the slot, and the look at the version below
                // sends it round again. With the old version, the old link
                // and the new hash it would skip this slot as another key's
                // and could end the walk before a key that is resident.
                let slot_hash = slot.hash.load(Ordering::Acquire);
                if slot_hash == hash {
                    // Held through the state seen before the hash was read:
                    // the exchange fails if the slot was freed since, so a
                    // hit takes no second look at the version.
                    let mut seen = meta;
                    loop {
                        if seen & STATE != VISIBLE || version_of(seen) != version_of(meta) {
                            // Taken out under this reader: replaced, perhaps,
                            // by a slot now in its place.
                            continue 'walk;
                        }
                        let mut held = seen + REF;
                        if hit && held & FREQ != FREQ {
                            held += FREQ_ONE;
                        }
                        match slot.meta.compare_exchange_weak(
                            seen,
                            held,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) => break,
                            Err(now) => seen = now,
                        }
                    }
                    let pinned = Pinned {
                        table: self,
                        slot,
                        link,
                    };
                    if pinned.key() == key {
                        return Some(pinned);
                    }
                }
                let next = slot.next.load(Ordering::Acquire);
                // The hash and the link are this entry's only if the slot was
                // not freed between the two looks at its version.
                if version_of(slot.meta.load(Ordering::Acquire)) != version_of(meta)
                    || bucket_of(slot_hash, mask) != bucket
                {
                    continue 'walk;
                }
                link = next;
                steps += 1;
                // A walk this long may be going round links a rebuild moved.
                if steps.is_multiple_of(64) && self.rebuilds.load(Ordering::Acquire) != rebuilds {
                    continue 'walk;
                }
            }
            if self.rebuilds.load(Ordering::Acquire) == rebuilds {
                return None;
            }
        }
    }

    /// Locks the bucket `node`'s entry is chained in, while the node's slot
    /// still holds that entry: under the lock it stays so, since every
    /// writer that takes an entry out holds its bucket.
    pub(super) fn bucket_of_node(&self, node: Node, wait: bool) -> Option<Bucket<'_, K, V>> {
        if !self.is_live(node) {
            return None;
        }
        // The hash read here is the entry's unless the slot was freed since,
        // which the look at the node under the lock catches.
        let bucket = self.lock_bucket(self.hash(node.link), wait)?;
        self.is_live(node).then_some(bucket)
    }
}

impl<K, V> Drop for Table<K, V> {
    // Loads rather than `get_mut`, which loom's atomics do not have: with
    // `&mut self` no other thread is left to order against.
    fn drop(&mut self) {
        let allocated = self.writes.allocated.load(Ordering::Acquire);
        for link in 0..allocated.min(NIL) {
            let (segment, offset) = place(link);
            let Some(base) = self
                .segments
                .get(segment)
                .map(|at| at.load(Ordering::Acquire))
            else {
                continue;
            };
            if base.is_null() {
                continue;
            }
            // SAFETY: every slot below `allocated` with a stored segment is
            // in it, and a slot that is not free holds an entry no reader is
            // left to drop.
            #[expect(unsafe_code, reason = "see safety")]
            unsafe {
                let slot = &mut *base.add(offset);
                if slot.meta.load(Ordering::Acquire) & STATE != FREE {
                    slot.key.get_mut().assume_init_drop();
                    slot.value.get_mut().assume_init_drop();
                }
            }
        }
        for (segment, at) in self.segments.iter().enumerate() {
            let base = at.load(Ordering::Acquire);
            if !base.is_null() {
                // SAFETY: stored once from a boxed slice of this length.
                #[expect(unsafe_code, reason = "see safety")]
                unsafe {
                    drop(Box::from_raw(core::ptr::slice_from_raw_parts_mut(
                        base,
                        segment_len(segment),
                    )));
                }
            }
        }
        let current = Retired(
            self.buckets.load(Ordering::Acquire),
            self.mask.load(Ordering::Acquire) + 1,
        );
        let retired = core::mem::take(&mut *self.writes.rebuild.lock());
        for Retired(at, len) in retired.into_iter().chain([current]) {
            // SAFETY: each array was allocated with this length, is freed
            // once, and no reader is left.
            #[expect(unsafe_code, reason = "see safety")]
            unsafe {
                Buckets::free(at, len);
            }
        }
    }
}

/// A reader's hold on a slot: its key and value stay until this is dropped.
pub(super) struct Pinned<'a, K, V> {
    table: &'a Table<K, V>,
    /// The slot held, found once: its place in the slab is not worked out
    /// again for the key, the value and the release.
    slot: &'a Slot<K, V>,
    link: u32,
}

impl<K, V> Pinned<'_, K, V> {
    pub(super) fn key(&self) -> &K {
        // SAFETY: a held slot keeps its entry until the last reader lets go.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            (*self.slot.key.get()).assume_init_ref()
        }
    }

    pub(super) fn value(&self) -> &V {
        // SAFETY: as for the key.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            (*self.slot.value.get()).assume_init_ref()
        }
    }
}

impl<K, V> Drop for Pinned<'_, K, V> {
    fn drop(&mut self) {
        self.table.unpin(self.link, self.slot);
    }
}

/// A bucket's lock, held: its chain changes only through this. Every slot
/// number it takes is one of a visible slot chained in this bucket.
pub(super) struct Bucket<'a, K, V> {
    table: &'a Table<K, V>,
    head: &'a AtomicU32,
}

impl<K, V> Drop for Bucket<'_, K, V> {
    fn drop(&mut self) {
        held::add(-1);
        #[cfg(all(test, loom))]
        self.table
            .writes
            .holders
            .fetch_and(!holder_bit(self.head), Ordering::SeqCst);
        self.head.fetch_and(!LOCKED, Ordering::Release);
    }
}

impl<K, V> Bucket<'_, K, V> {
    pub(super) fn weight(&self, link: u32) -> u64 {
        self.table.weight(link)
    }

    fn meta(&self, link: u32) -> u64 {
        self.table.slot(link).meta.load(Ordering::Acquire)
    }

    pub(super) fn freq(&self, link: u32) -> u8 {
        ((self.meta(link) & FREQ) >> FREQ_SHIFT) as u8
    }

    pub(super) fn queue(&self, link: u32) -> Queue {
        Queue::of(self.meta(link))
    }

    #[cfg(feature = "zstd")]
    pub(super) fn value(&self, link: u32) -> &V {
        // SAFETY: a visible slot of this bucket holds an entry, and only the
        // holder of this bucket's lock takes one out.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            (*self.table.slot(link).value.get()).assume_init_ref()
        }
    }

    fn key(&self, link: u32) -> &K {
        // SAFETY: as for the value.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            (*self.table.slot(link).key.get()).assume_init_ref()
        }
    }

    /// Writes an entry into a free slot whose chain link is `next`, and makes
    /// the slot visible: readers find it once a chain links to it.
    #[expect(
        clippy::too_many_arguments,
        reason = "an entry's parts, written together"
    )]
    fn fill(
        &self,
        hash: u64,
        key: K,
        value: V,
        weight: u64,
        freq: u8,
        queue: Queue,
        next: u32,
    ) -> Node {
        let link = self.table.allocate();
        let slot = self.table.slot(link);
        let meta = slot.meta.load(Ordering::Relaxed);
        slot.hash.store(hash, Ordering::Release);
        debug_assert!(weight <= MAX_WEIGHT, "the cache refuses heavier entries");
        #[expect(
            clippy::cast_possible_truncation,
            reason = "every insert refuses an entry above MAX_WEIGHT first"
        )]
        slot.weight.store(weight as u32, Ordering::Release);
        // Released: a reader walking through the entry this slot held loads
        // the link and then looks at the slot's version again. Its load of
        // this link has to bring the store that freed the slot with it, or
        // on a weakly ordered target it could see the new link beside the
        // old version, follow it, and miss a key that is resident.
        slot.next.store(next, Ordering::Release);
        // SAFETY: a free slot off the free list holds no entry and no reader
        // reads one in it.
        #[expect(unsafe_code, reason = "see safety")]
        unsafe {
            (*slot.key.get()).write(key);
            (*slot.value.get()).write(value);
        }
        let flags = (u64::from(freq) << FREQ_SHIFT) & FREQ | queue.flags();
        slot.meta.store(
            (meta & !(STATE | REFS | FREQ | MAIN | LARGE)) | VISIBLE | flags,
            Ordering::Release,
        );
        Node {
            link,
            version: version_of(meta),
        }
    }

    /// The link that points at visible slot `link`: the bucket's head, or the
    /// slot before it in the chain. `None` for the head, whose lock bit a
    /// store keeps.
    fn link_to(&self, link: u32) -> Option<&AtomicU32> {
        if self.head.load(Ordering::Acquire) & !LOCKED == link {
            return None;
        }
        let mut at = self.table.slot(self.head.load(Ordering::Acquire) & !LOCKED);
        loop {
            let next = at.next.load(Ordering::Relaxed);
            debug_assert!(next != NIL, "a visible slot is in its chain");
            if next == link || next == NIL {
                return Some(&at.next);
            }
            at = self.table.slot(next);
        }
    }

    /// Points whatever links to `link` at `to` instead.
    fn relink(&self, link: u32, to: u32) {
        match self.link_to(link) {
            Some(at) => at.store(to, Ordering::Release),
            None => self.head.store(to | LOCKED, Ordering::Release),
        }
    }

    /// Takes an unlinked slot's entry out: freed now, its value handed to
    /// `evicted`, when no reader holds it; left to its last reader otherwise.
    /// Returns the queue the entry was in as of its last change.
    fn retire(&self, link: u32, evicted: &mut Evicted<V>) -> Queue {
        let slot = self.table.slot(link);
        let mut meta = slot.meta.load(Ordering::Relaxed);
        loop {
            let (to, free) = if meta & REFS == 0 {
                (freed(meta), true)
            } else {
                ((meta & !STATE) | RETIRED, false)
            };
            match slot
                .meta
                .compare_exchange_weak(meta, to, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) if free => break,
                Ok(_) => return Queue::of(meta),
                Err(now) => meta = now,
            }
        }
        // SAFETY: the slot held an entry and no reader when it was freed, and
        // no reader joins a free slot.
        #[expect(unsafe_code, reason = "see safety")]
        let value = unsafe {
            (*slot.key.get()).assume_init_drop();
            (*slot.value.get()).assume_init_read()
        };
        evicted.push(value);
        self.table.push_free(link);
        Queue::of(meta)
    }

    /// Adds an entry no visible slot holds the key of.
    pub(super) fn insert(
        &self,
        hash: u64,
        key: K,
        value: V,
        weight: u64,
        freq: u8,
        queue: Queue,
    ) -> Node {
        let first = self.head.load(Ordering::Acquire) & !LOCKED;
        let node = self.fill(hash, key, value, weight, freq, queue, first);
        self.head.store(node.link | LOCKED, Ordering::Release);
        self.table.writes.len.fetch_add(1, Ordering::Relaxed);
        node
    }

    /// Puts an entry of the same key in `old`'s place in its chain, in one
    /// store, and takes `old` out. Returns the new entry's node, and the
    /// queue and weight the old one is taken out of.
    #[expect(
        clippy::too_many_arguments,
        reason = "an entry's parts, written together"
    )]
    pub(super) fn replace(
        &self,
        old: u32,
        key: K,
        value: V,
        weight: u64,
        freq: u8,
        queue: Queue,
        evicted: &mut Evicted<V>,
    ) -> (Node, Queue, u64) {
        let next = self.table.slot(old).next.load(Ordering::Relaxed);
        let old_weight = self.weight(old);
        let node = self.fill(self.table.hash(old), key, value, weight, freq, queue, next);
        self.relink(old, node.link);
        let old_queue = self.retire(old, evicted);
        (node, old_queue, old_weight)
    }

    /// Takes the entry of visible slot `link` out of the table. Returns the
    /// queue and weight it is taken out of.
    pub(super) fn remove(&self, link: u32, evicted: &mut Evicted<V>) -> (Queue, u64) {
        let next = self.table.slot(link).next.load(Ordering::Relaxed);
        let weight = self.weight(link);
        self.relink(link, next);
        self.table.writes.len.fetch_sub(1, Ordering::Relaxed);
        (self.retire(link, evicted), weight)
    }
}

impl<K: Eq, V> Bucket<'_, K, V> {
    /// The visible slot holding `key`.
    pub(super) fn find(&self, hash: u64, key: &K) -> Option<u32> {
        let mut link = self.head.load(Ordering::Acquire) & !LOCKED;
        while link != NIL {
            if self.table.hash(link) == hash && self.key(link) == key {
                return Some(link);
            }
            link = self.table.slot(link).next.load(Ordering::Relaxed);
        }
        None
    }
}
