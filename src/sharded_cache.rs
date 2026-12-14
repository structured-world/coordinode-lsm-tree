// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! In-tree sharded cache backing the block/blob cache ([`crate::Cache`]) and
//! the file-descriptor cache ([`crate::descriptor_table`]).
//!
//! One implementation serves `std` and `no_std + alloc` alike:
//!
//! - **Eviction:** per-shard byte-weighted **S3-FIFO** (small / main / ghost
//!   FIFO queues + a 2-bit frequency counter). A *read* only raises the
//!   entry's frequency and never reorders a queue (promotion small→main
//!   happens lazily at eviction time, keyed on that counter), unlike LRU
//!   which must move the entry to the MRU end on every hit.
//! - **Concurrency:** N shards (key hash → shard). A read takes no lock: it
//!   finds its entry in the shard's table and holds the entry's slot with
//!   one exchange on the slot's own word (see [`table`]). A writer takes no
//!   shard-wide lock either: it changes the chain of one bucket under that
//!   bucket's lock bit, queues the entry's node on a lock-free queue and
//!   counts its weight in atomic tallies. Evictions pop the queues in
//!   parallel, each node held by the one writer that popped it, and move
//!   or take out its entry by an exchange on the entry's word; the ghost
//!   set is a table of fingerprints stamped by a clock. A reader waits in
//!   one case: while a writer rebuilds the shard's table to a new size, a
//!   read that finds the rebuild under way waits behind the rebuild's lock
//!   instead of spinning.
//! - **Large entries**, heavier than half a shard, live in their shard's
//!   table and are queued and evicted by the cache, under a lock of their
//!   own that only their inserts, their evictions and a resize take.
//!
//! Values taken out of the cache are dropped by the writer that took them
//! out once it holds no lock at all, or by the last reader of their slot.

mod table;

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::hash::{BuildHasher, Hash};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use crossbeam_queue::SegQueue;
use portable_atomic::{AtomicI64, AtomicU64};
use table::{Bucket, Node, Queue, Table};

/// Maximum value of an entry's frequency counter (2-bit, S3-FIFO).
const MAX_FREQ: u8 = 3;

/// The lightest entry kept as a large one while a shard could still take it
/// (see `ShardedCache::is_large`): above the blocks tables are written in,
/// at the size of a blob frame.
const LARGE_FLOOR: u64 = 64 * 1024;

/// Assigns a byte weight to a cached `(key, value)` pair. The cache evicts to
/// keep the summed weight under its capacity.
pub(crate) trait Weighter<K, V> {
    /// Weight of this entry in the same unit as the cache's capacity (bytes for
    /// the block/blob cache, a unit count for the descriptor cache).
    fn weight(&self, key: &K, value: &V) -> u64;
}

/// A [`Weighter`] that assigns every entry a weight of 1, turning a byte-capacity
/// cache into a count-capacity (max-entries) cache. Used by the descriptor cache.
#[derive(Clone, Copy, Default)]
pub(crate) struct UnitWeighter;

impl<K, V> Weighter<K, V> for UnitWeighter {
    #[inline]
    fn weight(&self, _: &K, _: &V) -> u64 {
        1
    }
}

/// Admission priority for an inserted entry.
///
/// [`Priority::High`] entries skip the probationary *small* queue and enter the
/// *main* queue directly with a full frequency credit, so they survive several
/// eviction passes of churn through the small queue without first being
/// cold-evicted. Used to pin frequently-touched index / filter / range-tombstone
/// blocks against data-block churn when the working set exceeds the cache. Still
/// bounded: an eviction of the main queue decrements the credit, so a
/// high-priority entry can eventually evict if such entries alone overflow
/// capacity.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Priority {
    /// Normal admission: ghost-hit → main, otherwise the probationary small queue.
    Normal,
    /// Pinned admission: straight to main with a full frequency credit.
    High,
    /// Probationary admission: the small queue even on a ghost hit, so the
    /// entry reaches main only by being read again there. For entries one
    /// read each, like a separated value, whose stream must not push the
    /// main queue's blocks out.
    Probation,
}

/// 64-byte-aligned wrapper so adjacent shards land on separate cache lines
/// (no false sharing between shards under concurrent access).
#[repr(align(64))]
struct Padded<T>(T);

/// The ways of a ghost bucket.
const GHOST_WAYS: usize = 8;

/// Words a ghost set holds per key it remembers: three, so a bucket of eight
/// holds 2.7 live keys on average and fills with more than its eight for
/// about one key in five hundred. At two words a key and four ways, one key
/// in twenty was forgotten before its turn, and a tree read in rounds past
/// its cache kept trying rows its shadows could no longer tell were refused.
const GHOST_WORDS_PER_KEY: usize = 3;

/// The keys a shard evicted cold or refused into a full shard, the latest
/// `capacity` of them: each a word of the key's fingerprint and the clock's
/// count when it was remembered, in a bucket of [`GHOST_WAYS`] words picked
/// by the key's hash. A word is live while fewer than `capacity` keys were
/// remembered after it; a key remembered into a full bucket takes the
/// oldest word's place. The table has [`GHOST_WORDS_PER_KEY`] words per key
/// remembered, so a key is forgotten before its turn only where a bucket
/// drew more than its ways among the latest `capacity`.
///
/// The fingerprint is 32 bits of the key's hash, never zero (an empty word
/// is zero), and the stamp 32 bits of the clock: a word left untouched over
/// 2^32 later keys could read live again, a key admitted once more than it
/// was refused. The set is a hint, so that costs one entry's place.
struct Ghost {
    buckets: alloc::boxed::Box<[GhostBucket]>,
    clock: AtomicU64,
    capacity: AtomicUsize,
}

/// The words of a ghost bucket, on one cache line: a probe reads one line.
#[repr(align(64))]
struct GhostBucket([AtomicU64; GHOST_WAYS]);

/// What a ghost probe needs of the set, read once a probe: the clock's count
/// and how many keys are remembered.
#[derive(Clone, Copy)]
struct GhostNow {
    clock: u32,
    capacity: usize,
}

impl GhostNow {
    /// How many keys were remembered after `word`'s, or `None` for an empty
    /// word.
    fn age(self, word: u64) -> Option<u32> {
        if word == 0 {
            return None;
        }
        #[expect(clippy::cast_possible_truncation, reason = "the low half")]
        Some(self.clock.wrapping_sub(word as u32))
    }

    fn live(self, word: u64) -> bool {
        self.age(word)
            .is_some_and(|age| (age as usize) < self.capacity)
    }
}

impl Ghost {
    fn new(capacity: usize) -> Self {
        // Whole buckets, as few as hold the words: no rounding to a power of
        // two, which would double what a ghost set costs for some sizes.
        let buckets = capacity
            .saturating_mul(GHOST_WORDS_PER_KEY)
            .max(GHOST_WAYS)
            .div_ceil(GHOST_WAYS);
        Self {
            buckets: (0..buckets)
                .map(|_| GhostBucket(core::array::from_fn(|_| AtomicU64::new(0))))
                .collect(),
            clock: AtomicU64::new(0),
            capacity: AtomicUsize::new(capacity),
        }
    }

    const fn fingerprint(hash: u64) -> u64 {
        ((hash >> 32) | 1) << 32
    }

    fn now(&self) -> GhostNow {
        #[expect(clippy::cast_possible_truncation, reason = "stamps are 32 bits")]
        GhostNow {
            clock: self.clock.load(Ordering::Relaxed) as u32,
            capacity: self.capacity.load(Ordering::Relaxed),
        }
    }

    /// The words of `hash`'s bucket.
    #[expect(
        clippy::indexing_slicing,
        reason = "a bucket number is below the bucket count"
    )]
    fn bucket(&self, hash: u64) -> &[AtomicU64; GHOST_WAYS] {
        let buckets = self.buckets.len() as u64;
        // The mixed hash scaled to the bucket count: the high half of the
        // product is below `buckets`.
        let mixed = hash.wrapping_mul(0xD6E8_FEB8_6659_FD93);
        let at = usize::try_from((u128::from(mixed) * u128::from(buckets)) >> 64).unwrap_or(0);
        &self.buckets[at].0
    }

    /// Starts loading `hash`'s bucket, for a probe that follows once the
    /// key's table bucket is locked: the two memory reads overlap.
    #[inline]
    fn prefetch(&self, hash: u64) {
        let line = self.bucket(hash).as_ptr();
        // no-std: other targets have no stable prefetch; the probe then
        // loads the line itself.
        // SAFETY: SSE is part of every x86_64 target, and a prefetch reads
        // nothing through the pointer: it only hints the line to the cache.
        #[cfg(target_arch = "x86_64")]
        unsafe {
            core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_T0 }>(line.cast());
        }
        #[cfg(not(target_arch = "x86_64"))]
        let _ = line;
    }

    /// Whether the key hashed to `hash` is remembered.
    fn contains(&self, hash: u64) -> bool {
        let (fingerprint, now) = (Self::fingerprint(hash), self.now());
        self.bucket(hash).iter().any(|at| {
            let word = at.load(Ordering::Relaxed);
            word & !0xFFFF_FFFF == fingerprint && now.live(word)
        })
    }

    /// Forgets `hash`, reporting whether it was remembered.
    fn take(&self, hash: u64) -> bool {
        let (fingerprint, now) = (Self::fingerprint(hash), self.now());
        self.bucket(hash).iter().any(|at| {
            let word = at.load(Ordering::Relaxed);
            word & !0xFFFF_FFFF == fingerprint
                && now.live(word)
                && at
                    .compare_exchange(word, 0, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
        })
    }

    /// Remembers `hash`, unless it is remembered already.
    fn push(&self, hash: u64) {
        self.remember(hash);
    }

    /// Remembers `hash`, reporting whether it was remembered already: one
    /// pass over its bucket finds the key or the place to remember it in.
    fn remember(&self, hash: u64) -> bool {
        let (fingerprint, now) = (Self::fingerprint(hash), self.now());
        if now.capacity == 0 {
            return false;
        }
        let bucket = self.bucket(hash);
        // The emptiest place: a dead word, else the oldest.
        let mut place = &bucket[0];
        let mut emptiest = 0_u64;
        for at in bucket {
            let word = at.load(Ordering::Relaxed);
            let room = match now.age(word) {
                Some(age) if (age as usize) < now.capacity => {
                    if word & !0xFFFF_FFFF == fingerprint {
                        return true;
                    }
                    u64::from(age)
                }
                _ => u64::MAX,
            };
            if room > emptiest || core::ptr::eq(place, at) {
                (place, emptiest) = (at, room);
            }
        }
        // A push racing this one into the bucket may take the same place;
        // one of the two keys is forgotten.
        let stamp = self.clock.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        place.store(fingerprint | (stamp & 0xFFFF_FFFF), Ordering::Relaxed);
        false
    }

    /// Keys remembered now.
    fn len(&self) -> usize {
        let now = self.now();
        self.buckets
            .iter()
            .flat_map(|bucket| &bucket.0)
            .filter(|at| now.live(at.load(Ordering::Relaxed)))
            .count()
    }

    /// Remembers `capacity` keys from now on, as many as the table holds
    /// words for at most.
    fn set_capacity(&self, capacity: usize) {
        self.capacity.store(
            capacity.min(self.buckets.len() * GHOST_WAYS / GHOST_WORDS_PER_KEY),
            Ordering::Relaxed,
        );
    }
}

/// Per-shard S3-FIFO state, all of it atomic so writers of the shard run in
/// parallel. Byte-weighted: `small_bytes + main_bytes` is the resident
/// weight, kept at or below `capacity` by eviction. An entry taken out of the
/// table stays in its FIFO queue as a stale node, skipped when popped.
///
/// The tallies are signed: an entry is counted in its queue by the writer
/// that moved it there, after the exchange on its word that moved it, so a
/// writer taking it out in between can count it out first. They agree with
/// the entries once no writer is between the two.
#[repr(align(64))]
struct Policy {
    /// Nodes (see [`Node::pack`]) of the small and main queues.
    small: NodeQueue,
    main: NodeQueue,
    small_bytes: AtomicI64,
    main_bytes: AtomicI64,
    /// Per-shard byte capacity.
    capacity: AtomicU64,
    /// Target ceiling for the small queue (~10% of `capacity`); when the small
    /// queue exceeds it, eviction prefers the small queue.
    small_target: AtomicU64,
    ghost: Ghost,
    /// Whether the shard has ever had to evict to stay within capacity: its
    /// table and queues have grown to what it holds, and an insert now takes
    /// the place of what it evicts rather than fresh memory.
    filled: AtomicBool,
    /// Held by the writer sweeping the queues' stale nodes.
    sweeping: AtomicBool,
}

/// A tally read as a weight: below zero only while a writer is between an
/// entry's move and its count.
fn tally(at: &AtomicI64) -> u64 {
    u64::try_from(at.load(Ordering::Relaxed)).unwrap_or(0)
}

/// A weight as a tally's step: no entry weighs 2^63.
fn step(weight: u64) -> i64 {
    i64::try_from(weight).unwrap_or(i64::MAX)
}

impl Policy {
    fn new(capacity: u64, ghost_capacity: usize) -> Self {
        Self {
            small: NodeQueue::new(),
            main: NodeQueue::new(),
            small_bytes: AtomicI64::new(0),
            main_bytes: AtomicI64::new(0),
            capacity: AtomicU64::new(capacity),
            small_target: AtomicU64::new(small_target(capacity)),
            ghost: Ghost::new(ghost_capacity),
            filled: AtomicBool::new(false),
            sweeping: AtomicBool::new(false),
        }
    }

    fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Relaxed)
    }

    fn main_bytes(&self) -> u64 {
        tally(&self.main_bytes)
    }

    fn small_bytes(&self) -> u64 {
        tally(&self.small_bytes)
    }

    /// Resident weight of the shard's own queues.
    #[inline]
    fn resident_bytes(&self) -> u64 {
        u64::try_from(
            self.small_bytes.load(Ordering::Relaxed) + self.main_bytes.load(Ordering::Relaxed),
        )
        .unwrap_or(0)
    }

    /// What the shard's own queues may hold: its capacity less what it lends
    /// to the cache's large entries, and never less than its main queue
    /// holds. The share lent is taken from the small queue and from free
    /// room only: the main queue holds the index and filter blocks every
    /// read walks and what was read again, which a large entry is not let in
    /// at the cost of.
    #[inline]
    fn limit(&self, lent: u64) -> u64 {
        // Saturating: a resize can leave the share lent above a shrunk
        // capacity until the large entries are trimmed to the new one.
        let capacity = self.capacity();
        capacity
            .saturating_sub(lent)
            .max(self.main_bytes().min(capacity))
    }

    /// Queues the node of an entry just written and counts its weight. A
    /// large entry is queued and counted by the cache, not here.
    fn enqueue(&self, node: Node, queue: Queue, weight: u64) {
        match queue {
            Queue::Main => {
                self.main_bytes.fetch_add(step(weight), Ordering::Relaxed);
                self.main.push(node);
            }
            Queue::Small => {
                self.small_bytes.fetch_add(step(weight), Ordering::Relaxed);
                self.small.push(node);
            }
            Queue::Large => {}
        }
    }

    /// Nodes in both queues, stale ones included: read off the queues, so
    /// a push or pop pays no tally of its own.
    fn queued(&self) -> usize {
        self.small.len() + self.main.len()
    }
}

/// A FIFO of nodes (see [`Node::pack`]), pushed and popped by any writer.
struct NodeQueue(SegQueue<u64>);

impl NodeQueue {
    const fn new() -> Self {
        Self(SegQueue::new())
    }

    fn push(&self, node: Node) {
        self.0.push(node.pack());
    }

    fn pop(&self) -> Option<Node> {
        self.0.pop().map(Node::unpack)
    }

    fn len(&self) -> usize {
        self.0.len()
    }
}

/// One shard: its table and its policy, each on cache lines of its own.
struct Shard<K, V> {
    table: Table<K, V>,
    policy: Policy,
}

impl<K, V> Shard<K, V> {
    fn new(capacity: u64, ghost_capacity: usize) -> Self {
        Self {
            table: Table::new(),
            policy: Policy::new(capacity, ghost_capacity),
        }
    }
}

/// What one insert replaced or evicted, dropped by its caller once it holds
/// no lock, so no reader or writer of the cache waits behind the frees. The
/// first few are held in place, their places unwritten until used, so
/// collecting them allocates nothing and an insert that evicts one or none
/// pays for no more than that one.
pub(crate) struct Evicted<V> {
    /// The first [`HELD`] of them, the ones before `len` written.
    held: [core::mem::MaybeUninit<V>; HELD],
    len: usize,
    rest: Vec<V>,
}

/// The evicted entries held in place: a blob frame of 64 KiB over blocks of
/// 8 KiB evicts that many.
const HELD: usize = 8;

impl<V> Evicted<V> {
    pub(crate) const fn new() -> Self {
        Self {
            held: [const { core::mem::MaybeUninit::uninit() }; HELD],
            len: 0,
            rest: Vec::new(),
        }
    }

    fn push(&mut self, value: V) {
        if let Some(place) = self.held.get_mut(self.len) {
            place.write(value);
            self.len += 1;
        } else {
            self.rest.push(value);
        }
    }
}

impl<V> Drop for Evicted<V> {
    fn drop(&mut self) {
        for place in self.held.iter_mut().take(self.len) {
            // SAFETY: `push` wrote every place before `len`, and nothing takes
            // one out before this drop.
            #[expect(unsafe_code, reason = "see safety")]
            unsafe {
                place.assume_init_drop();
            }
        }
    }
}

/// What a turn of the clock over the large entries did at one node.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    /// The node's entry is gone, or no longer large.
    Stale,
    /// The entry was read since its last turn and stays.
    Kept,
    /// The entry is unread and has not been in long enough to give way.
    Young,
    /// The entry's bucket is held by a writer this turn does not wait for.
    Busy,
    /// The entry was taken out.
    Evicted,
}

/// What an eviction of one node of a shard's queues did.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Taken {
    /// The entry was taken out.
    Out,
    /// The node's entry is gone already.
    Gone,
    /// The entry's bucket is held by a writer this eviction does not wait for.
    Busy,
}

/// What holds for every turn of one round over the large entries: whether
/// the turns lower the credits of entries read since, whether they spare
/// such entries at all, and whether they wait for a bucket another writer
/// holds.
#[derive(Clone, Copy)]
struct Round {
    ages: bool,
    spare: bool,
    wait: bool,
}

/// The cache's large entries, oldest first: each the number of its shard,
/// its node there, and the count of inserts that needed room when it went
/// in. Entries heavier than half a shard live in their shard's table, where a
/// lookup finds them like any other, and are evicted from here.
struct Large {
    queue: VecDeque<(usize, Node, u64, bool)>,
    /// Inserts of a large entry that found no room for it, so far.
    crowded: u64,
    /// `crowded` when the entries' frequencies were last aged.
    aged_at: u64,
    /// Inserts that needed room an unread entry stays for, per entry held.
    /// Doubled, up to [`TENURE_MAX`], each time the key that needs room is
    /// one the cache evicted not long ago: it is evicting what comes back,
    /// so entries have to stay longer to be read again. Eased by one, down
    /// to [`TENURE_MIN`], by each key that was not.
    tenure: u64,
}

/// The least and most of [`Large::tenure`].
const TENURE_MIN: u64 = 2;
const TENURE_MAX: u64 = 64;

impl Large {
    /// Whether the entries' frequencies are due to age: once per four
    /// inserts that needed room per entry held. Aged at every such insert,
    /// a set of entries each read once a round lost its credits to a round's
    /// misses whenever those outnumbered it, and was evicted while in use.
    fn ages(&mut self) -> bool {
        let due = self.crowded.wrapping_sub(self.aged_at) >= 4 * (self.queue.len() as u64 + 1);
        if due {
            self.aged_at = self.crowded;
        }
        due
    }

    /// Whether an unread entry that went in at `stamp` has been in long
    /// enough to give way to a new one: for two inserts that needed room per
    /// entry held. Without it, keys read in a round a little larger than the
    /// cache holds each evict the one read next, and none is ever found;
    /// with it the entries held stay for many rounds and are found in each.
    fn tenured(&self, stamp: u64) -> bool {
        self.crowded.wrapping_sub(stamp) >= self.tenure * (self.queue.len() as u64 + 1)
    }

    /// Counts an insert that needed room, for a key the cache evicted not
    /// long ago (`back`) or one it did not.
    fn crowd(&mut self, back: bool) {
        self.crowded += 1;
        self.tenure = if back {
            (self.tenure * 2).min(TENURE_MAX)
        } else {
            (self.tenure - 1).max(TENURE_MIN)
        };
    }
}

/// One shard's part of `capacity` spread over `shards`, rounded up so the
/// shards together never hold less than asked.
fn shard_capacity(capacity: u64, shards: usize) -> u64 {
    capacity.div_ceil(shards as u64)
}

/// The least a shard holds where the cache is split at all. Keys fall on
/// shards unevenly, by about the square root of the entries a shard holds,
/// and a shard past its share evicts while the others have room: at 64 KiB
/// a shard held fifteen blocks and a cache seven tenths full missed one read
/// in twenty-five.
const SHARD_BYTES_MIN: u64 = 1 << 20;

/// How many shards a cache of `capacity` bytes is split into: a power of two,
/// `most` at most, each of [`SHARD_BYTES_MIN`] or more. Shards only spread
/// the writers of misses; a read takes no lock.
pub(crate) fn shards_for(capacity: u64, most: usize) -> usize {
    let fit = usize::try_from(capacity / SHARD_BYTES_MIN).unwrap_or(usize::MAX);
    if fit <= 1 {
        return 1;
    }
    // The largest power of two within `fit`.
    let fit = 1 << fit.ilog2();
    fit.min(most)
}

/// The S3-FIFO small queue target of a shard of `capacity`: 10% of it, at
/// least 1 to stay meaningful for tiny shards.
const fn small_target(capacity: u64) -> u64 {
    let target = capacity / 10;
    if target == 0 { 1 } else { target }
}

/// A sharded, byte-weighted S3-FIFO cache. Generic over key, value, [`Weighter`]
/// and hasher; cloned values are returned from `get` / `peek`, and a held
/// value from [`Self::get_held`].
pub(crate) struct ShardedCache<K, V, W, S> {
    shards: Vec<Padded<Shard<K, V>>>,
    /// `shards.len() - 1`; `shards.len()` is always a power of two so this masks
    /// a hash to a shard index.
    shard_mask: u64,
    weighter: W,
    hasher: S,
    /// The total capacity, changed live by [`Self::set_capacity`].
    capacity: AtomicU64,
    /// One shard's capacity: the heaviest entry a shard's own queues take
    /// (see [`Self::shard_capacity`]).
    per_shard_capacity: AtomicU64,
    /// Weight of the large entries resident now: bytes of the capacity the
    /// shards lend, each an equal share.
    large_resident: AtomicU64,
    /// The large entries' queue, held by an insert or an eviction of one and
    /// by a resize, and by nothing else.
    large: spin::Mutex<Large>,
    /// Held by a resize from its first store to its last shard, so the total,
    /// the per-shard capacity and every shard end at the same resize's values
    /// when two race.
    resizing: spin::Mutex<()>,
}

/// A value held in the cache: the entry's slot stays held, and the value in
/// it, until this is dropped. A hit that hands one out costs one exchange on
/// the entry's own word and no clone of the value.
pub(crate) struct Held<'a, K, V>(table::Pinned<'a, K, V>);

impl<K, V> core::ops::Deref for Held<'_, K, V> {
    type Target = V;

    fn deref(&self) -> &V {
        self.0.value()
    }
}

impl<K, V, W, S> ShardedCache<K, V, W, S>
where
    K: Eq + Hash,
    V: Clone,
    W: Weighter<K, V>,
    S: BuildHasher,
{
    /// Builds a cache with `capacity` total weight, split across
    /// `shard_count_hint` shards (rounded up to a power of two, clamped to
    /// `[1, 256]`). `est_items` seeds the ghost-queue capacity per shard.
    pub(crate) fn with_weighter(
        capacity: u64,
        shard_count_hint: usize,
        est_items: usize,
        weighter: W,
        hasher: S,
    ) -> Self {
        let shard_count = shard_count_hint.next_power_of_two().clamp(1, 256);
        let per_shard_cap = shard_capacity(capacity, shard_count);
        // Ghost queue holds roughly as many fingerprints as the shard is
        // expected to hold live entries (S3-FIFO sizes the ghost ~ main).
        let ghost_capacity = (est_items / shard_count).max(16);

        let mut shards = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            shards.push(Padded(Shard::new(per_shard_cap, ghost_capacity)));
        }

        Self {
            shards,
            shard_mask: shard_count as u64 - 1,
            weighter,
            hasher,
            capacity: AtomicU64::new(capacity),
            per_shard_capacity: AtomicU64::new(per_shard_cap),
            large_resident: AtomicU64::new(0),
            large: spin::Mutex::new(Large {
                queue: VecDeque::new(),
                crowded: 0,
                aged_at: 0,
                tenure: TENURE_MIN,
            }),
            resizing: spin::Mutex::new(()),
        }
    }

    /// The heaviest entry one shard's own queues take: one shard's capacity.
    /// An entry within it costs the other shards nothing; writers cut their
    /// blocks to it where they can.
    pub(crate) fn shard_capacity(&self) -> u64 {
        self.per_shard_capacity.load(Ordering::Relaxed)
    }

    /// The heaviest entry this cache keeps: half of its capacity, or a
    /// shard's where the cache is one shard. Heavier inserts are refused
    /// (see [`Self::insert_with_priority`]); callers producing such entries
    /// can skip building them entirely. An entry heavier than a shard is
    /// kept as a large one, every shard lending an equal share of its bytes.
    pub(crate) fn max_entry_weight(&self) -> u64 {
        self.shard_capacity()
            .max(self.capacity.load(Ordering::Relaxed) / 2)
            .min(table::MAX_WEIGHT)
    }

    /// Whether an entry of `weight` is kept as a large one: heavier than a
    /// shard, which could not take it at all, or heavier than half a shard
    /// and no smaller than [`LARGE_FLOOR`]. A shard holds one entry of more
    /// than half of it at most, so two whose keys fall in one shard would
    /// evict each other however much room the cache has.
    ///
    /// The floor keeps ordinary blocks in the shards' own queues where a
    /// cache is so small that a block is half a shard: there a stream of
    /// data blocks through the large entries' one queue wore down and
    /// evicted the filter and index pieces of the same size, which a shard's
    /// queues keep.
    fn is_large(&self, weight: u64) -> bool {
        if self.shards.len() == 1 {
            return false;
        }
        let shard = self.shard_capacity();
        weight > shard || (weight >= LARGE_FLOOR && weight > shard / 2)
    }

    /// What the large entries may weigh together: seven eighths of the
    /// capacity at most, and no more than the shards' main queues leave (see
    /// `Policy::limit`).
    fn large_limit(&self) -> u64 {
        let capacity = self.capacity.load(Ordering::Relaxed);
        capacity - capacity / 8
    }

    /// Each shard's share of what the large entries weigh now.
    fn lent(&self) -> u64 {
        self.large_resident
            .load(Ordering::Relaxed)
            .div_ceil(self.shards.len() as u64)
    }

    /// Counts an entry taken out of `queue` out of its tally.
    fn discount(&self, policy: &Policy, queue: Queue, weight: u64) {
        match queue {
            Queue::Main => {
                policy.main_bytes.fetch_sub(step(weight), Ordering::Relaxed);
            }
            Queue::Small => {
                policy
                    .small_bytes
                    .fetch_sub(step(weight), Ordering::Relaxed);
            }
            Queue::Large => {
                self.large_resident.fetch_sub(weight, Ordering::Relaxed);
            }
        }
    }

    /// Evicts until `shard` is within capacity, and within its capacity less
    /// `lent` out of its small queue, handing what it evicts to `evicted`.
    /// A writer that does not `wait` stops at an entry whose bucket another
    /// writer holds, leaving the shard to the next writer that evicts.
    fn evict_to_capacity(
        &self,
        shard: &Shard<K, V>,
        lent: u64,
        wait: bool,
        evicted: &mut Evicted<V>,
    ) {
        let policy = &shard.policy;
        if policy.resident_bytes() > policy.limit(lent) {
            policy.filled.store(true, Ordering::Relaxed);
        }
        // The turns that spare are counted within one eviction: entries
        // spared by evictions far apart were read in between, not during.
        let mut spared = 0;
        while policy.resident_bytes() > policy.capacity() {
            if !self.evict_one(shard, &mut spared, wait, evicted) {
                // Both queues are out of live entries: nothing left to free,
                // or what is left is held by other writers evicting.
                break;
            }
        }
        // What the shard lends to the large entries comes out of its small
        // queue alone, an entry read since it went in moving to the main
        // queue on the way as at any eviction.
        while policy.resident_bytes() > policy.limit(lent) {
            if !self.evict_from_small(shard, wait, evicted) {
                break;
            }
        }
    }

    /// Frees (or migrates) one live entry. Returns `false` only when both
    /// queues hold no live entry, or the next one's bucket is held by a writer
    /// this one does not `wait` for. A small→main migration returns `true`
    /// (progress) even though it frees no bytes: it shrinks the small queue,
    /// so a bounded number of further calls reach a real eviction.
    #[expect(
        clippy::if_same_then_else,
        reason = "the branches differ in which queue `||` tries first; the lint reads them as equal"
    )]
    fn evict_one(
        &self,
        shard: &Shard<K, V>,
        spared: &mut usize,
        wait: bool,
        evicted: &mut Evicted<V>,
    ) -> bool {
        let policy = &shard.policy;
        let prefer_small = policy.main_bytes() == 0
            || policy.small_bytes() >= policy.small_target.load(Ordering::Relaxed);
        if prefer_small {
            self.evict_from_small(shard, wait, evicted)
                || self.evict_from_main(shard, spared, wait, evicted)
        } else {
            self.evict_from_main(shard, spared, wait, evicted)
                || self.evict_from_small(shard, wait, evicted)
        }
    }

    /// Takes the entry of `node` out of `shard` as an eviction, remembering
    /// its key in the ghost set when `ghost`. A writer that does not `wait`
    /// leaves an entry whose bucket another writer holds.
    fn evict_node(
        &self,
        shard: &Shard<K, V>,
        node: Node,
        ghost: bool,
        wait: bool,
        evicted: &mut Evicted<V>,
    ) -> Taken {
        let Some(bucket) = shard.table.bucket_of_node(node, wait) else {
            return if !wait && shard.table.is_live(node) {
                Taken::Busy
            } else {
                Taken::Gone
            };
        };
        let hash = shard.table.hash(node.link);
        let (queue, weight) = bucket.remove(node.link, evicted);
        drop(bucket);
        self.discount(&shard.policy, queue, weight);
        if ghost {
            shard.policy.ghost.push(hash);
        }
        Taken::Out
    }

    /// Processes the small queue's oldest live entry: a frequently-used one
    /// (freq > 0) migrates to the main queue; an unused one is evicted and its
    /// key recorded in the ghost set. Returns `false` if the small queue holds
    /// no live entry, or a writer that does not `wait` found the bucket of
    /// the one to evict held: its node goes back in the queue.
    fn evict_from_small(&self, shard: &Shard<K, V>, wait: bool, evicted: &mut Evicted<V>) -> bool {
        let (table, policy) = (&shard.table, &shard.policy);
        while let Some(node) = policy.small.pop() {
            // The node is this writer's alone now: no other writer moves its
            // entry's queue or lowers its frequency, readers only raise it.
            // An exchange that finds the frequency raised looks again.
            while let Some((freq, queue)) = table.state(node) {
                if queue != Queue::Small {
                    break;
                }
                if freq > 0 {
                    // Hot: promote to main, reset frequency.
                    let Some(weight) =
                        table.exchange_weighed(node, (freq, Queue::Small), (0, Queue::Main))
                    else {
                        continue;
                    };
                    policy
                        .small_bytes
                        .fetch_sub(step(weight), Ordering::Relaxed);
                    policy.main_bytes.fetch_add(step(weight), Ordering::Relaxed);
                    policy.main.push(node);
                    return true;
                }
                // Cold: evict, remember the fingerprint in the ghost set.
                match self.evict_node(shard, node, true, wait, evicted) {
                    Taken::Out => return true,
                    Taken::Gone => break,
                    Taken::Busy => {
                        policy.small.push(node);
                        return false;
                    }
                }
            }
        }
        false
    }

    /// Processes the main queue's oldest live entry: one with remaining
    /// frequency is reinserted at the back with its counter decremented; an
    /// unused one is evicted. Returns `false` if the main queue holds no live
    /// entry.
    ///
    /// Readers raise an entry's frequency without a lock, so a turn can find
    /// an entry it lowered raised again, and entries read between every two
    /// turns were spared for as long as the reads went on. Turns that spared
    /// one after another, as many as wear down every credit the queue can
    /// hold, are followed by one that takes its entry read or not. Without
    /// such reads the bound is never reached: the credits run out first.
    ///
    /// A writer that does not `wait` returns `false` at an entry to evict
    /// whose bucket another writer holds, its node back in the queue.
    fn evict_from_main(
        &self,
        shard: &Shard<K, V>,
        spared: &mut usize,
        wait: bool,
        evicted: &mut Evicted<V>,
    ) -> bool {
        let (table, policy) = (&shard.table, &shard.policy);
        while let Some(node) = policy.main.pop() {
            while let Some((freq, queue)) = table.state(node) {
                if queue != Queue::Main {
                    break;
                }
                if freq > 0 && *spared < (policy.queued() + 1) * usize::from(MAX_FREQ) {
                    if !table.exchange(node, (freq, Queue::Main), (freq - 1, Queue::Main)) {
                        continue;
                    }
                    *spared += 1;
                    policy.main.push(node);
                    return true;
                }
                match self.evict_node(shard, node, false, wait, evicted) {
                    Taken::Out => {
                        *spared = 0;
                        return true;
                    }
                    Taken::Gone => break,
                    Taken::Busy => {
                        policy.main.push(node);
                        return false;
                    }
                }
            }
        }
        false
    }

    /// Drops the stale nodes of both queues once they outnumber the entries
    /// two to one: a shard that never fills pops none of them by evicting,
    /// and each replace or removal leaves one behind. One writer sweeps at a
    /// time; nodes the others push meanwhile wait for the next sweep.
    fn sweep_queues(shard: &Shard<K, V>) {
        let (table, policy) = (&shard.table, &shard.policy);
        if policy.queued() <= 2 * table.len() + 16 {
            return;
        }
        if policy
            .sweeping
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        for queue in [&policy.small, &policy.main] {
            for _ in 0..queue.len() {
                let Some(node) = queue.pop() else {
                    break;
                };
                if table.is_live(node) {
                    queue.push(node);
                }
            }
        }
        policy.sweeping.store(false, Ordering::Release);
    }

    /// Writes `key` into `shard` through its held `bucket`, evicting to stay
    /// within capacity; a writer that does not `wait` evicts what it can
    /// without waiting for another writer's bucket.
    #[expect(
        clippy::too_many_arguments,
        reason = "an entry's parts, written together"
    )]
    fn put(
        &self,
        shard: &Shard<K, V>,
        bucket: Bucket<'_, K, V>,
        hash: u64,
        key: K,
        value: V,
        weight: u64,
        priority: Priority,
        wait: bool,
        evicted: &mut Evicted<V>,
    ) {
        let policy = &shard.policy;
        // An entry heavier than the shard can never stay resident: admitting
        // it would evict the shard's whole population and then be evicted
        // itself. Refused here, so a resize between the caller's weighing
        // and this insert is honored; the value is dropped with the evicted
        // ones, once no lock is held.
        if weight > policy.capacity().min(table::MAX_WEIGHT) {
            evicted.push(value);
            return;
        }
        let (node, queue) = if let Some(old) = bucket.find(hash, &key) {
            let (old_queue, old_freq) = (bucket.queue(old), bucket.freq(old));
            // Honor a High-priority refresh of a probationary (small) entry:
            // promote it to main with full frequency credit so a re-inserted
            // index/filter/range-tombstone block gets the same churn protection
            // as a fresh High admission, instead of being left to cold-evict
            // from the small queue. An entry that was large and no longer is
            // starts in the shard's queues as its priority says.
            let (queue, freq) = match (old_queue, priority) {
                (Queue::Main, _) => (Queue::Main, old_freq),
                (_, Priority::High) => (Queue::Main, MAX_FREQ),
                (Queue::Small, _) => (Queue::Small, old_freq),
                (Queue::Large, _) => (Queue::Small, 0),
            };
            // The new value takes a slot of its own, so readers holding the
            // old one keep it; the old slot's queue node goes stale and the
            // entry queues again at the back.
            let (node, taken_from, taken) =
                bucket.replace(old, key, value, weight, freq, queue, evicted);
            drop(bucket);
            self.discount(policy, taken_from, taken);
            (node, queue)
        } else {
            // Fresh entry. High-priority entries (pinned metadata) go straight to
            // main with a full frequency credit so churn through the small queue
            // can't cold-evict them. Otherwise: a ghost hit (recently evicted
            // from small) is re-admitted to main, else the entry enters the
            // probationary small queue.
            let (queue, freq) = match priority {
                Priority::High => (Queue::Main, MAX_FREQ),
                Priority::Normal if policy.ghost.take(hash) => (Queue::Main, 0),
                Priority::Normal => (Queue::Small, 0),
                Priority::Probation => {
                    // The fingerprint was spent on admitting the entry.
                    policy.ghost.take(hash);
                    (Queue::Small, 0)
                }
            };
            let node = bucket.insert(hash, key, value, weight, freq, queue);
            drop(bucket);
            (node, queue)
        };
        policy.enqueue(node, queue, weight);
        Self::sweep_queues(shard);
        let lent = self.lent();
        self.evict_to_capacity(shard, lent, wait, evicted);
        // The main queue grew into the share the large entries were let in
        // on: they are the ones to give way.
        if lent > 0 && policy.resident_bytes() > policy.capacity().saturating_sub(lent) {
            self.take_back(evicted);
        }
    }

    /// Has the large entries give way where the shards' main queues and they
    /// together weigh more than the cache: a large entry is let in on bytes
    /// the shards lend out of their small queues, and a main queue that
    /// grows afterwards keeps its entries, which outrank a large one.
    /// Without it a cache filled with large entries and then with blocks
    /// read again held both, up to nearly twice its capacity.
    ///
    /// Skipped where the large entries' lock is taken, by a writer that has
    /// them give way itself.
    #[cold]
    fn take_back(&self, evicted: &mut Evicted<V>) {
        if self.weight() <= self.capacity() {
            return;
        }
        if let Some(mut large) = self.large.try_lock() {
            self.give_way(&mut large, false, evicted);
        }
    }

    /// Evicts large entries, oldest first, for what the cache weighs past
    /// its capacity. However lately they went in or were read: the capacity
    /// is a bound, and an entry spared for its tenure left the cache over it
    /// for as long as no write came. A writer that does not `wait` leaves
    /// the entries of buckets other writers hold.
    fn give_way(&self, large: &mut Large, wait: bool, evicted: &mut Evicted<V>) {
        let over = self.weight().saturating_sub(self.capacity());
        if over == 0 {
            return;
        }
        let keep = self
            .large_resident
            .load(Ordering::Relaxed)
            .saturating_sub(over);
        let room = self.large_limit().saturating_sub(keep);
        self.trim_large(large, room, true, false, wait, evicted);
    }

    /// Changes the total capacity of the live cache, split over its shards as
    /// at construction. A shard that shrank evicts down to its new capacity
    /// in its own S3-FIFO order; growing evicts nothing.
    pub(crate) fn set_capacity(&self, capacity: u64) {
        // Declared first, so it drops after every lock below is released.
        let mut evicted = Evicted::new();
        let per_shard = shard_capacity(capacity, self.shards.len());
        let resizing = self.resizing.lock();
        self.capacity.store(capacity, Ordering::Relaxed);
        self.per_shard_capacity.store(per_shard, Ordering::Relaxed);
        // The large entries first, so each shard then evicts against the
        // share it still lends.
        let mut large = self.large.lock();
        self.trim_large(&mut large, 0, true, false, true, &mut evicted);
        for shard in &self.shards {
            let policy = &shard.0.policy;
            policy.capacity.store(per_shard, Ordering::Relaxed);
            policy
                .small_target
                .store(small_target(per_shard), Ordering::Relaxed);
            let mut spins = 0;
            loop {
                self.evict_to_capacity(&shard.0, self.lent(), true, &mut evicted);
                if policy.resident_bytes() <= policy.capacity() {
                    break;
                }
                // Bytes past the capacity that no queue shows are an entry
                // another writer's eviction took off its queue: that writer
                // frees it or gives the node back, and the shrink is done
                // only once it has.
                table::relax(&mut spins);
            }
        }
        // A shard keeps its main queue whatever it lends, so the main queues
        // and the large entries that fit their own limit can together weigh
        // more than the new capacity. The large entries give way for the
        // rest: the main queues hold what outranks them.
        self.give_way(&mut large, true, &mut evicted);
        drop(large);
        drop(resizing);
    }

    /// One turn of the cache's clock over its large entries, at `node` of
    /// `shard`: an entry read since the clock last aged keeps its place, for
    /// one frequency credit when the turn ages it; an unread one is taken
    /// out when `tenured` and left otherwise. A turn that does not spare
    /// takes the entry out read or not.
    fn turn_large(
        &self,
        shard: &Shard<K, V>,
        node: Node,
        tenured: bool,
        round: Round,
        evicted: &mut Evicted<V>,
    ) -> Turn {
        let table = &shard.table;
        let Some((freq, queue)) = table.state(node) else {
            return Turn::Stale;
        };
        if queue != Queue::Large {
            return Turn::Stale;
        }
        if round.spare && freq > 0 {
            if round.ages {
                // A read raising the credit meanwhile keeps it: the entry
                // stays either way.
                table.exchange(node, (freq, Queue::Large), (freq - 1, Queue::Large));
            }
            return Turn::Kept;
        }
        if !tenured {
            return Turn::Young;
        }
        let Some(bucket) = table.bucket_of_node(node, round.wait) else {
            return if table.is_live(node) {
                Turn::Busy
            } else {
                Turn::Stale
            };
        };
        let hash = table.hash(node.link);
        let (queue, weight) = bucket.remove(node.link, evicted);
        drop(bucket);
        self.discount(&shard.policy, queue, weight);
        shard.policy.ghost.push(hash);
        Turn::Evicted
    }

    /// Evicts large entries, oldest unread first, until `weight` more fits
    /// what they may weigh together, or none is left to give way. A resize
    /// is `forced`: it evicts down whatever the entries' time in the cache,
    /// the unread first and then the read.
    /// Room for a `pinned` entry (an index, a filter: what every read walks)
    /// is taken from unread entries that are not, however lately they went
    /// in, as in a shard's queues such entries outlast the data blocks.
    fn trim_large(
        &self,
        large: &mut Large,
        weight: u64,
        forced: bool,
        pinned: bool,
        wait: bool,
        evicted: &mut Evicted<V>,
    ) {
        let limit = self.large_limit();
        let ages = forced || large.ages();
        // Each entry is turned once, or once per frequency credit it holds
        // where the turns age it.
        let mut turns = large.queue.len() * if ages { usize::from(MAX_FREQ) + 1 } else { 1 };
        // A read gives an entry back the credit a turn took. Where readers
        // kept the entries in credit through all those turns, a forced trim
        // goes round once more and takes them read or not: the capacity it
        // evicts down to is a bound.
        let mut spare = true;
        while self.large_resident.load(Ordering::Relaxed) + weight > limit {
            if turns == 0 {
                if !forced || !spare {
                    return;
                }
                spare = false;
                turns = large.queue.len();
                continue;
            }
            turns -= 1;
            let Some((at, node, stamp, held_pinned)) = large.queue.pop_front() else {
                return;
            };
            let Some(shard) = self.shards.get(at) else {
                continue;
            };
            // Nor does an entry that is not pinned take a pinned one's room:
            // a stream of data blocks would otherwise wear down and evict
            // the index and filter blocks its own reads walk.
            if held_pinned && !pinned && !forced {
                large.queue.push_back((at, node, stamp, held_pinned));
                continue;
            }
            let tenured = forced || large.tenured(stamp) || (pinned && !held_pinned);
            let round = Round { ages, spare, wait };
            match self.turn_large(&shard.0, node, tenured, round, evicted) {
                // A writer that does not wait leaves the entry of a bucket
                // another holds for the next turn.
                Turn::Kept | Turn::Busy => large.queue.push_back((at, node, stamp, held_pinned)),
                // A pinned entry looks past the pinned ones still young for
                // one that is not.
                Turn::Young if pinned => large.queue.push_back((at, node, stamp, held_pinned)),
                Turn::Young => {
                    // The oldest unread entry stays: so do the ones after it.
                    large.queue.push_front((at, node, stamp, held_pinned));
                    return;
                }
                Turn::Stale | Turn::Evicted => {}
            }
        }
    }

    /// Inserts or replaces `key` as a large entry, evicting older large
    /// entries for its room, then the shards that hold more than the share
    /// they now lend leaves them. Refused when the large entries read since
    /// cannot make room, and when another large insert is under way: a miss
    /// never waits to be cached, and where nearly every block is a large one
    /// (a cache far too small for its blocks) the misses of many threads
    /// would otherwise all queue here.
    fn insert_large(&self, key: K, value: V, weight: u64, priority: Priority, wait: bool) {
        // Declared first, so it drops after every lock below is released.
        let mut evicted = Evicted::new();
        let h = self.hasher.hash_one(&key);
        let at = self.index_of(h);
        let Some(shard) = self.shards.get(at) else {
            evicted.push(value);
            return;
        };
        let (table, policy) = (&shard.0.table, &shard.0.policy);
        let Some(mut large) = self.large.try_lock() else {
            evicted.push(value);
            return;
        };
        // What the key holds now as a large entry gives its bytes back when
        // replaced, so only the difference needs room. Looked up under the
        // bucket's lock and let go before any eviction, which may need it.
        let held_now = |bucket: &Bucket<'_, K, V>| {
            bucket
                .find(h, &key)
                .filter(|&link| bucket.queue(link) == Queue::Large)
                .map_or(0, |link| bucket.weight(link))
        };
        let Some(held) = table.bucket(h, wait).map(|bucket| held_now(&bucket)) else {
            evicted.push(value);
            return;
        };
        let back = policy.ghost.contains(h);
        let more = weight.saturating_sub(held);
        let limit = self.large_limit();
        if self.large_resident.load(Ordering::Relaxed) + more > limit {
            large.crowd(back);
            self.trim_large(
                &mut large,
                more,
                false,
                priority == Priority::High,
                wait,
                &mut evicted,
            );
        }
        if self.large_resident.load(Ordering::Relaxed) + more > limit {
            evicted.push(value);
            return;
        }
        // Main queues full of what outranks this entry leave it no room
        // whatever the small queues give up: seen before they are asked to,
        // or an entry that is then refused had them evict for it.
        let main: u64 = self
            .shards
            .iter()
            .map(|shard| shard.0.policy.main_bytes())
            .sum();
        if main + self.large_resident.load(Ordering::Relaxed) + more > self.capacity() {
            evicted.push(value);
            return;
        }
        // The shards give up their share of what the large entries will
        // weigh, out of their small queues; if the cache would still hold
        // more than its capacity, their main queues are full of what
        // outranks this entry, and it is not taken.
        self.lend(
            self.large_resident.load(Ordering::Relaxed) + more,
            wait,
            &mut evicted,
        );
        if self.weight() + more > self.capacity() {
            evicted.push(value);
            return;
        }
        let Some(bucket) = table.bucket(h, wait) else {
            evicted.push(value);
            return;
        };
        // What the key held may have gone since it was looked up: the trim
        // above evicts it like any other, and a sweep of a deleted file
        // takes it out. The room found was for the difference, so an entry
        // that now needs more than that is not taken.
        let more_now = weight.saturating_sub(held_now(&bucket));
        if more_now > more && self.large_resident.load(Ordering::Relaxed) + more_now > limit {
            drop(bucket);
            evicted.push(value);
            return;
        }
        let freq = if priority == Priority::High {
            MAX_FREQ
        } else {
            0
        };
        policy.ghost.take(h);
        // Counted before the entry is visible, so no reader of the tally
        // sees the entry and not its weight.
        self.large_resident.fetch_add(weight, Ordering::Relaxed);
        let node = if let Some(old) = bucket.find(h, &key) {
            let freq = freq.max(bucket.freq(old));
            let (node, taken_from, taken) =
                bucket.replace(old, key, value, weight, freq, Queue::Large, &mut evicted);
            drop(bucket);
            self.discount(policy, taken_from, taken);
            Self::sweep_queues(&shard.0);
            node
        } else {
            let node = bucket.insert(h, key, value, weight, freq, Queue::Large);
            // Let go before the turns below: one of them may need this
            // very bucket, and a rebuild of the table waits on it.
            drop(bucket);
            node
        };
        let stamp = large.crowded;
        large
            .queue
            .push_back((at, node, stamp, priority == Priority::High));
        self.sweep_large(&mut large);
        // Writers of shards may have filled their main queues between the
        // look at the cache's weight and the insert: what the cache now
        // weighs past its capacity is taken back here.
        self.give_way(&mut large, wait, &mut evicted);
        drop(large);
    }

    /// Drops the queue nodes of large entries that are gone, once they
    /// outnumber what the cache can hold of such entries two to one. An
    /// entry replaced or taken out leaves its node behind, and nothing else
    /// pops it while the large entries stay within their limit: a key
    /// written over and over, or the files a compaction retires, grew the
    /// queue without bound.
    fn sweep_large(&self, large: &mut Large) {
        // A large entry weighs more than half a shard.
        let live_most = 2 * self.large_limit() / self.shard_capacity().max(1) + 1;
        let live_most = usize::try_from(live_most).unwrap_or(usize::MAX);
        if large.queue.len() <= live_most.saturating_mul(2).saturating_add(16) {
            return;
        }
        large.queue.retain(|&(at, node, _, _)| {
            self.shards.get(at).is_some_and(|shard| {
                shard
                    .0
                    .table
                    .state(node)
                    .is_some_and(|(_, queue)| queue == Queue::Large)
            })
        });
    }

    /// Has every shard give up its share of `large` bytes of large entries.
    /// Only a shard holding more than its capacity less that share has
    /// anything to give up; a writer that does not `wait` leaves what other
    /// writers' buckets hold, and its entry is then refused for want of room.
    fn lend(&self, large: u64, wait: bool, evicted: &mut Evicted<V>) {
        let lent = large.div_ceil(self.shards.len() as u64);
        let limit = self.shard_capacity().saturating_sub(lent);
        for shard in &self.shards {
            if shard.0.policy.resident_bytes() > limit {
                self.evict_to_capacity(&shard.0, lent, wait, evicted);
            }
        }
    }

    /// The shard of a key hashed to `h`.
    #[inline]
    fn index_of(&self, h: u64) -> usize {
        // High bits are the best-mixed for most hashers; fold them down to the
        // shard index. `shards.len()` is a power of two, so `& mask` is exact.
        let masked = ((h >> 32) ^ h) & self.shard_mask;
        // `masked <= shard_mask <= 255` (shard count clamped to 256), exact cast.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "masked index <= 255 fits usize on all targets"
        )]
        let idx = masked as usize;
        idx
    }

    /// Hashes `key` once and resolves both the owning shard and the hash that
    /// the shard's table reuses for its own lookup. Hashing here (instead of
    /// once for the shard and again inside the table) is the per-access win.
    #[inline]
    fn locate(&self, key: &K) -> (u64, &Shard<K, V>) {
        let h = self.hasher.hash_one(key);
        let idx = self.index_of(h);
        // `idx <= shard_mask < shards.len()` by construction → in bounds; `get`
        // would force an `expect`/`unwrap` for no safety gain.
        #[expect(
            clippy::indexing_slicing,
            reason = "idx = hash & (len - 1) with len a power of two, so idx < len"
        )]
        (h, &self.shards[idx].0)
    }

    /// Returns the value for `key`, counting the access as a hit (promotes).
    pub(crate) fn get(&self, key: &K) -> Option<V> {
        self.get_held(key).map(|held| (*held).clone())
    }

    /// Holds the value for `key` in place, counting the access as a hit: for
    /// a reader that only looks at it, which then costs no clone.
    pub(crate) fn get_held(&self, key: &K) -> Option<Held<'_, K, V>> {
        let (h, shard) = self.locate(key);
        shard.table.pin(h, key, true).map(Held)
    }

    /// [`Self::get_held`] without counting a hit.
    pub(crate) fn peek_held(&self, key: &K) -> Option<Held<'_, K, V>> {
        let (h, shard) = self.locate(key);
        shard.table.pin(h, key, false).map(Held)
    }

    /// Returns the value for `key` WITHOUT counting it as a hit (no promotion).
    pub(crate) fn peek(&self, key: &K) -> Option<V> {
        let (h, shard) = self.locate(key);
        shard
            .table
            .pin(h, key, false)
            .map(|held| held.value().clone())
    }

    /// Whether `key` is resident, without cloning it out or counting a hit.
    pub(crate) fn contains(&self, key: &K) -> bool {
        let (h, shard) = self.locate(key);
        shard.table.pin(h, key, false).is_some()
    }

    /// Whether a missed `key`, `weight` once built, should be inserted now:
    /// at once while its shard has room for it, since an insert that evicts
    /// nothing costs nothing later; into a full shard only when it was missed
    /// (or evicted cold) recently, which the ghost set remembers. A first
    /// miss into a full shard is remembered there instead, so a read that
    /// never comes back costs a fingerprint, not an entry built, inserted and
    /// evicted unread.
    pub(crate) fn admit(&self, key: &K, weight: u64) -> bool {
        self.admit_where(key, weight, false)
    }

    /// [`Self::admit`], and never into a shard that has not yet had to evict
    /// to stay within capacity: an insert there grows the shard into fresh
    /// memory, where one into a shard that has filled takes the place of
    /// what it evicts. One look at the shard answers both.
    pub(crate) fn admit_once_filled(&self, key: &K, weight: u64) -> bool {
        self.admit_where(key, weight, true)
    }

    #[inline]
    fn admit_where(&self, key: &K, weight: u64, filled_only: bool) -> bool {
        let (h, shard) = self.locate(key);
        let policy = &shard.policy;
        if filled_only && !policy.filled.load(Ordering::Relaxed) {
            return false;
        }
        let room = if self.is_large(weight) {
            // A large entry takes its bytes from every shard: at once only
            // while the whole cache has them free.
            self.weight() + weight <= self.capacity()
        } else {
            policy.resident_bytes() + weight <= policy.limit(self.lent())
        };
        if room {
            return true;
        }
        policy.ghost.remember(h)
    }

    /// Whether `key`'s shard has ever had to evict to stay within capacity,
    /// so an insert there takes the place of what it evicts instead of
    /// growing the shard into fresh memory.
    #[cfg(test)]
    pub(crate) fn has_filled(&self, key: &K) -> bool {
        let (_, shard) = self.locate(key);
        shard.policy.filled.load(Ordering::Relaxed)
    }

    /// Inserts or replaces `key` at [`Priority::Normal`], evicting as needed to
    /// stay within capacity.
    pub(crate) fn insert(&self, key: K, value: V) {
        self.insert_with_priority(key, value, Priority::Normal);
    }

    /// Inserts or replaces `key` at the given admission [`Priority`], evicting as
    /// needed to stay within capacity. [`Priority::High`] pins the entry against
    /// churn (see the enum docs).
    pub(crate) fn insert_with_priority(&self, key: K, value: V, priority: Priority) {
        self.insert_waiting(key, value, priority, true);
    }

    /// Inserts `key` as [`Self::insert_with_priority`] does, only when the
    /// bucket it goes in is free now: a caller that must not wait drops the
    /// entry. A large entry is dropped as well when a lock it needs is taken.
    pub(crate) fn try_insert_with_priority(&self, key: K, value: V, priority: Priority) {
        self.insert_waiting(key, value, priority, false);
    }

    fn insert_waiting(&self, key: K, value: V, priority: Priority, wait: bool) {
        let weight = self.weighter.weight(&key, &value);
        // Refused before any lock, so a cache too small for the entry (or one
        // of capacity zero) costs its writers nothing; the shard checks again,
        // for a resize that lands in between.
        if weight > self.max_entry_weight() {
            return;
        }
        if self.is_large(weight) {
            self.insert_large(key, value, weight, priority, wait);
            return;
        }
        let mut evicted = Evicted::new();
        let (h, shard) = self.locate(&key);
        // A fresh entry of these priorities asks the ghost set next.
        if priority != Priority::High {
            shard.policy.ghost.prefetch(h);
        }
        if let Some(bucket) = shard.table.bucket(h, wait) {
            self.put(
                shard,
                bucket,
                h,
                key,
                value,
                weight,
                priority,
                wait,
                &mut evicted,
            );
        } else {
            evicted.push(value);
        }
    }

    /// Inserts the value `merge` derives from what `key` holds now, read and
    /// replaced under one hold of the key's bucket, so a concurrent writer of
    /// the key cannot slip between the two. `merge` returning `None` leaves
    /// the entry as it is; a derived value heavier than a shard is refused,
    /// as by [`Self::insert_with_priority`].
    #[cfg(feature = "zstd")]
    pub(crate) fn insert_merged(&self, key: K, merge: impl FnOnce(Option<&V>) -> Option<V>) {
        let mut evicted = Evicted::new();
        let (h, shard) = self.locate(&key);
        let Some(bucket) = shard.table.bucket(h, true) else {
            return;
        };
        let held = bucket.find(h, &key).map(|link| bucket.value(link));
        let Some(value) = merge(held) else {
            return;
        };
        let weight = self.weighter.weight(&key, &value);
        self.put(
            shard,
            bucket,
            h,
            key,
            value,
            weight,
            Priority::Normal,
            true,
            &mut evicted,
        );
    }

    /// Removes `key` if present.
    pub(crate) fn remove(&self, key: &K) {
        let mut evicted = Evicted::new();
        let (h, shard) = self.locate(key);
        let Some(bucket) = shard.table.bucket(h, true) else {
            return;
        };
        if let Some(link) = bucket.find(h, key) {
            let (queue, weight) = bucket.remove(link, &mut evicted);
            drop(bucket);
            self.discount(&shard.policy, queue, weight);
            Self::sweep_queues(shard);
        }
    }

    /// Total resident weight: every shard's own and the large entries'.
    pub(crate) fn weight(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.0.policy.resident_bytes())
            .sum::<u64>()
            + self.large_resident.load(Ordering::Relaxed)
    }

    /// Total cache capacity: the value passed to [`Self::with_weighter`], or
    /// to the latest [`Self::set_capacity`].
    pub(crate) fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Relaxed)
    }

    /// Removes every entry whose key `doomed` picks and returns the weight
    /// they held. Walks every slot of every shard: for a sweep, not the hot
    /// path.
    #[cfg(feature = "std")]
    pub(crate) fn remove_where(&self, mut doomed: impl FnMut(&K) -> bool) -> u64 {
        let mut removed = 0;
        let mut evicted = Evicted::new();
        for shard in &self.shards {
            let table = &shard.0.table;
            let nodes: Vec<Node> = table.nodes().collect();
            for node in nodes {
                let picked = table.pin_node(node).is_some_and(|held| doomed(held.key()));
                if !picked {
                    continue;
                }
                let Some(bucket) = table.bucket_of_node(node, true) else {
                    continue;
                };
                let (queue, weight) = bucket.remove(node.link, &mut evicted);
                drop(bucket);
                self.discount(&shard.0.policy, queue, weight);
                removed += weight;
            }
            Self::sweep_queues(&shard.0);
        }
        removed
    }

    /// Number of resident entries across all shards.
    pub(crate) fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.0.table.len()).sum()
    }

    /// Sets how many keys the cache remembers having refused or evicted, all
    /// shards together, to exactly `ghosts`: below the least a cache built
    /// by [`Self::with_weighter`] keeps, for one whose memory is counted to
    /// the byte.
    pub(crate) fn set_ghosts(&self, ghosts: usize) {
        let each = ghosts / self.shards.len();
        for shard in &self.shards {
            shard.0.policy.ghost.set_capacity(each);
        }
    }

    /// Keys the cache remembers having refused or evicted now.
    pub(crate) fn ghosts(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.0.policy.ghost.len())
            .sum()
    }

    /// One shard's capacity and resident weight.
    #[cfg(test)]
    fn shard_state(&self, shard: usize) -> Option<(u64, u64)> {
        let policy = &self.shards.get(shard)?.0.policy;
        Some((policy.capacity(), policy.resident_bytes()))
    }

    /// Nodes in one shard's two queues, stale ones included.
    #[cfg(test)]
    fn queued_nodes(&self, shard: usize) -> Option<usize> {
        Some(self.shards.get(shard)?.0.policy.queued())
    }

    /// One shard's running tallies of the small and main queues, then the
    /// same two summed over the entries it holds.
    #[cfg(test)]
    fn queue_tallies(&self, shard: usize) -> Option<[u64; 4]> {
        let shard = &self.shards.get(shard)?.0;
        let (mut small, mut main) = (0, 0);
        for node in shard.table.nodes() {
            match shard.table.state(node) {
                Some((_, Queue::Main)) => main += shard.table.weight(node.link),
                Some((_, Queue::Small)) => small += shard.table.weight(node.link),
                _ => {}
            }
        }
        Some([
            shard.policy.small_bytes(),
            shard.policy.main_bytes(),
            small,
            main,
        ])
    }

    /// What the visible entries of every shard weigh, the large ones
    /// included, counted slot by slot.
    #[cfg(test)]
    fn held_weight(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .0
                    .table
                    .nodes()
                    .map(|node| shard.0.table.weight(node.link))
                    .sum::<u64>()
            })
            .sum()
    }

    /// Locks of the cache a reader or a writer could wait on, held now.
    #[cfg(test)]
    fn locks_held(&self) -> usize {
        let buckets: usize = self
            .shards
            .iter()
            .map(|shard| shard.0.table.locked_buckets())
            .sum();
        buckets + usize::from(self.large.try_lock().is_none())
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::expect_used,
    reason = "test code"
)]
mod tests;
