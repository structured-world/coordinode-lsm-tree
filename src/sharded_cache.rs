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
//!   finds its entry in the shard's table and holds the entry's slot for as
//!   long as it clones the value (see [`table`]). Inserts, removals and
//!   eviction of one shard take turns behind that shard's lock, which holds
//!   the queues and the ghost set. A reader waits for it in one case: while
//!   a writer rebuilds the shard's table to a new size, a read that finds the
//!   rebuild under way waits, behind a lock held for the rebuild alone, for
//!   it to end instead of spinning. Each shard's
//!   resident weight and entry count are atomics, so `weight()` and `len()`
//!   take no lock either.

#[cfg(feature = "metrics")]
pub(crate) mod census;
mod table;

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::hash::{BuildHasher, Hash};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use portable_atomic::AtomicU64;
use table::{Node, Queue, Table, Write};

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
/// bounded: `evict_from_main` decrements the credit, so a high-priority entry can
/// eventually evict if such entries alone overflow capacity.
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

/// Per-shard S3-FIFO state, held behind the shard's table lock. Byte-weighted:
/// `small_bytes + main_bytes` is the resident weight, kept at or below
/// `capacity` by eviction. An entry taken out of the table stays in its FIFO
/// queue as a stale node, skipped when popped during eviction.
struct Policy {
    small: VecDeque<Node>,
    main: VecDeque<Node>,
    /// Fingerprints (the wrapper's precomputed key hashes) of keys evicted
    /// cold or missed into a full shard, oldest first. The hash is already
    /// mixed, so `ghost_set` is keyed by it as is: no key clone, no rehash.
    ghost: VecDeque<u64>,
    ghost_set: hashbrown::HashTable<u64>,
    small_bytes: u64,
    main_bytes: u64,
    /// Per-shard byte capacity.
    capacity: u64,
    /// This shard's share of what the cache's large entries weigh: bytes of
    /// `capacity` lent to them, as of the writer holding the lock.
    lent: u64,
    /// Weight of the large entries this lock's holder took out, owed back to
    /// the cache's large tally when the lock is released.
    large_released: u64,
    /// Target ceiling for the small queue (~10% of `capacity`); when the small
    /// queue exceeds it, eviction prefers the small queue.
    small_target: u64,
    /// Max number of fingerprints retained in the ghost queue.
    ghost_capacity: usize,
    /// Whether the shard has ever had to evict to stay within capacity: its
    /// table and queues have grown to what it holds, and an insert now takes
    /// the place of what it evicts rather than fresh memory.
    filled: bool,
    /// Turns of the main queue that spared an entry in the eviction under
    /// way, since one last took an entry out (see
    /// [`Write::evict_from_main`]).
    spared: usize,
}

impl Policy {
    fn new(capacity: u64, ghost_capacity: usize) -> Self {
        Self {
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghost: VecDeque::new(),
            ghost_set: hashbrown::HashTable::new(),
            small_bytes: 0,
            main_bytes: 0,
            capacity,
            lent: 0,
            large_released: 0,
            small_target: small_target(capacity),
            ghost_capacity,
            filled: false,
            spared: 0,
        }
    }

    /// Resident weight of the shard's own queues.
    #[inline]
    fn resident_bytes(&self) -> u64 {
        self.small_bytes + self.main_bytes
    }

    /// What the shard's own queues may hold: its capacity less what it lends
    /// to the cache's large entries, and never less than its main queue
    /// holds. The share lent is taken from the small queue and from free
    /// room only: the main queue holds the index and filter blocks every
    /// read walks and what was read again, which a large entry is not let in
    /// at the cost of.
    #[inline]
    fn limit(&self) -> u64 {
        // Saturating: a resize can leave the share lent above a shrunk
        // capacity until the large entries are trimmed to the new one.
        self.capacity
            .saturating_sub(self.lent)
            .max(self.main_bytes.min(self.capacity))
    }

    /// Queues the node of an entry just written and counts its weight. A
    /// large entry is queued and counted by the cache, not here.
    ///
    /// The push follows the write of the entry with nothing reserved first,
    /// here and where an entry is promoted, evicted or its table rebuilt: no
    /// caller sees the state between the two. A push unwinds only past
    /// `isize::MAX` bytes, which no shard's queue reaches. An allocation
    /// that fails goes to the allocation error handler, not to a panic of
    /// this call: in a program that links `std`, whatever features this
    /// crate is built with, the handler aborts, and a program that does not
    /// has no `catch_unwind` to return from.
    fn enqueue(&mut self, node: Node, queue: Queue, weight: u64) {
        match queue {
            Queue::Main => {
                self.main_bytes += weight;
                self.main.push_back(node);
            }
            Queue::Small => {
                self.small_bytes += weight;
                self.small.push_back(node);
            }
            Queue::Large => {}
        }
    }

    /// Takes the weight of an entry out of its queue's tally.
    fn discount(&mut self, queue: Queue, weight: u64) {
        match queue {
            Queue::Main => self.main_bytes -= weight,
            Queue::Small => self.small_bytes -= weight,
            Queue::Large => self.large_released += weight,
        }
    }

    /// Whether the key hashed to `hash` is remembered in the ghost queue.
    #[inline]
    fn in_ghost(&self, hash: u64) -> bool {
        self.ghost_set.find(hash, |&h| h == hash).is_some()
    }

    /// Forgets `hash` from the ghost set, reporting whether it was there. Its
    /// queue node stays and ages out whatever `hash` is recorded as then: a
    /// fingerprint recorded again while its old node is queued is forgotten
    /// with that node, short of a full stay. Kept so by measurement: holding
    /// it for the full second stay admitted more blocks straight to the main
    /// queue, and a scan over a tree a fifth larger than the cache ran 7%
    /// slower, with no read path faster for it.
    fn take_ghost(&mut self, hash: u64) -> bool {
        match self.ghost_set.find_entry(hash, |&h| h == hash) {
            Ok(entry) => {
                entry.remove();
                true
            }
            Err(_) => false,
        }
    }

    fn push_ghost(&mut self, hash: u64) {
        if self.ghost_capacity == 0 {
            return;
        }
        if let hashbrown::hash_table::Entry::Vacant(slot) =
            self.ghost_set.entry(hash, |&h| h == hash, |&h| h)
        {
            slot.insert(hash);
            self.ghost.push_back(hash);
        }
        while self.ghost.len() > self.ghost_capacity {
            if let Some(old) = self.ghost.pop_front() {
                self.take_ghost(old);
            }
        }
    }
}

/// What a shard's writer does to it, with the shard's lock held.
impl<K: Eq, V> Write<'_, K, V, Policy> {
    /// Inserts or replaces `key`, evicting to stay within capacity. Where the
    /// census `C` has inserts answer, returns the entry's node, or `None`
    /// where the entry is refused for weighing more than the shard, or taken
    /// out again by the eviction its own insert brings on: a fresh entry
    /// enters the small queue with no credit and goes first there. Always
    /// `None` where it does not.
    fn insert_entry<C: Census>(
        &mut self,
        hash: u64,
        key: K,
        value: V,
        weight: u64,
        priority: Priority,
        evicted: &mut Evicted<V>,
    ) -> Option<Node> {
        // An entry heavier than the shard can never stay resident: admitting
        // it would evict the shard's whole population and then be evicted
        // itself. Refused here, under the lock, so a resize between the
        // caller's weighing and this insert is honored; the value is dropped
        // with the evicted ones, after the lock.
        if weight > self.policy().capacity {
            evicted.push(value);
            return None;
        }
        let node = if let Some(old) = self.find(hash, &key) {
            let (old_weight, old_queue, old_freq) =
                (self.weight(old), self.queue(old), self.freq(old));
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
            let node = self.replace(old, key, value, weight, freq, queue, evicted);
            let policy = self.policy_mut();
            policy.discount(old_queue, old_weight);
            policy.enqueue(node, queue, weight);
            self.sweep_queues();
            node
        } else {
            // Fresh entry. High-priority entries (pinned metadata) go straight to
            // main with a full frequency credit so churn through the small queue
            // can't cold-evict them. Otherwise: a ghost-queue hit (recently
            // evicted from small) is re-admitted to main, else the entry enters
            // the probationary small queue.
            let (queue, freq) = match priority {
                Priority::High => (Queue::Main, MAX_FREQ),
                Priority::Normal if self.policy_mut().take_ghost(hash) => (Queue::Main, 0),
                Priority::Normal => (Queue::Small, 0),
                Priority::Probation => {
                    // The fingerprint was spent on admitting the entry.
                    self.policy_mut().take_ghost(hash);
                    (Queue::Small, 0)
                }
            };
            let node = self.insert(hash, key, value, weight, freq, queue);
            self.policy_mut().enqueue(node, queue, weight);
            node
        };

        self.evict_to_capacity(evicted);
        if C::ANSWERS && self.is_live(node) {
            Some(node)
        } else {
            None
        }
    }

    /// Inserts or replaces `key` as a large entry: in the shard's table, in
    /// neither of its queues, its weight left to the cache to count. Returns
    /// the entry's node for the cache's queue of large entries.
    ///
    /// An entry `back` from the ghost queue starts with one credit: let in
    /// at the main queues' cost, it is not the first taken out by the turn
    /// of the clock its own insert brings on.
    #[expect(
        clippy::too_many_arguments,
        reason = "one insert's inputs, each used once"
    )]
    fn insert_large(
        &mut self,
        hash: u64,
        key: K,
        value: V,
        weight: u64,
        priority: Priority,
        back: bool,
        evicted: &mut Evicted<V>,
    ) -> Node {
        let freq = match priority {
            Priority::High => MAX_FREQ,
            _ if back => 1,
            _ => 0,
        };
        self.policy_mut().take_ghost(hash);
        let Some(old) = self.find(hash, &key) else {
            return self.insert(hash, key, value, weight, freq, Queue::Large);
        };
        let (old_weight, old_queue) = (self.weight(old), self.queue(old));
        let freq = freq.max(self.freq(old));
        let node = self.replace(old, key, value, weight, freq, Queue::Large, evicted);
        self.policy_mut().discount(old_queue, old_weight);
        self.sweep_queues();
        node
    }

    /// One turn of the cache's clock over its large entries, at `node`: an
    /// entry read since the clock last aged keeps its place, for one
    /// frequency credit when this turn `ages` it; an unread one is taken out
    /// when `tenured` and left otherwise. A turn that does not `spare` takes
    /// the entry out read or not.
    fn turn_large(
        &mut self,
        node: Node,
        tenured: bool,
        ages: bool,
        spare: bool,
        evicted: &mut Evicted<V>,
    ) -> Turn {
        if !self.is_live(node) || self.queue(node.link) != Queue::Large {
            return Turn::Stale;
        }
        if spare && self.freq(node.link) > 0 {
            if ages {
                self.lower_freq(node.link);
            }
            return Turn::Kept;
        }
        if !tenured {
            return Turn::Young;
        }
        let hash = self.hash(node.link);
        self.remove_entry(node.link, evicted);
        self.policy_mut().push_ghost(hash);
        Turn::Evicted
    }

    /// Takes the entry in visible slot `link` out of the shard.
    fn remove_entry(&mut self, link: u32, evicted: &mut Evicted<V>) {
        let (queue, weight) = (self.queue(link), self.weight(link));
        self.remove(link, evicted);
        self.policy_mut().discount(queue, weight);
        self.sweep_queues();
    }

    /// Drops the stale nodes of both queues once they outnumber the entries
    /// two to one: a shard that never fills pops none of them by evicting,
    /// and each replace or removal leaves one behind.
    fn sweep_queues(&mut self) {
        let policy = self.policy();
        if policy.small.len() + policy.main.len() <= 2 * self.len() + 16 {
            return;
        }
        let mut small = core::mem::take(&mut self.policy_mut().small);
        let mut main = core::mem::take(&mut self.policy_mut().main);
        small.retain(|&node| self.is_live(node));
        main.retain(|&node| self.is_live(node));
        let policy = self.policy_mut();
        policy.small = small;
        policy.main = main;
    }

    /// Evicts until the shard is within capacity, handing what it evicts to
    /// `evicted` for the caller to drop once the lock is released.
    fn evict_to_capacity(&mut self, evicted: &mut Evicted<V>) {
        if self.policy().resident_bytes() > self.policy().limit() {
            self.policy_mut().filled = true;
        }
        // The turns that spare are counted within one eviction: entries
        // spared by evictions far apart were read in between, not during.
        self.policy_mut().spared = 0;
        while self.policy().resident_bytes() > self.policy().capacity {
            if !self.evict_one(evicted) {
                // Both queues are out of live entries: nothing left to free.
                break;
            }
        }
        // What the shard lends to the large entries comes out of its small
        // queue alone, an entry read since it went in moving to the main
        // queue on the way as at any eviction.
        while self.policy().resident_bytes() > self.policy().limit() {
            if !self.evict_from_small(evicted) {
                break;
            }
        }
    }

    /// Evicts until the shard holds no more than its capacity less what it
    /// lends, its main queue in its own order included: the large entries
    /// were read since their last turn, and what was read again here gives
    /// way to them.
    fn evict_to_share(&mut self, evicted: &mut Evicted<V>) {
        let policy = self.policy();
        let share = policy.capacity.saturating_sub(policy.lent);
        // Evicting to stay within its share is evicting to stay within
        // capacity, as in `evict_to_capacity`.
        if policy.resident_bytes() > share {
            self.policy_mut().filled = true;
        }
        self.policy_mut().spared = 0;
        // A shard over its share holds a live entry to evict.
        while self.policy().resident_bytes() > share && self.evict_one(evicted) {}
    }

    /// Frees (or migrates) one live entry. Returns `false` only when both queues
    /// hold no live entry. A small→main migration returns `true` (progress) even
    /// though it frees no bytes: it shrinks the small queue, so a bounded number
    /// of further calls reach a real eviction.
    #[expect(
        clippy::if_same_then_else,
        reason = "the branches differ in which queue `||` tries first; the lint reads them as equal"
    )]
    fn evict_one(&mut self, evicted: &mut Evicted<V>) -> bool {
        let policy = self.policy();
        let prefer_small = policy.main_bytes == 0 || policy.small_bytes >= policy.small_target;
        if prefer_small {
            self.evict_from_small(evicted) || self.evict_from_main(evicted)
        } else {
            self.evict_from_main(evicted) || self.evict_from_small(evicted)
        }
    }

    /// Processes the small queue's oldest live entry: a frequently-used one
    /// (freq > 0) migrates to the main queue; an unused one is evicted and its
    /// key recorded in the ghost queue. Returns `false` if the small queue holds
    /// no live entry.
    fn evict_from_small(&mut self, evicted: &mut Evicted<V>) -> bool {
        while let Some(node) = self.policy_mut().small.pop_front() {
            if !self.is_live(node) {
                continue;
            }
            let weight = self.weight(node.link);
            if self.freq(node.link) > 0 {
                // Hot: promote to main, reset frequency.
                self.clear_freq(node.link);
                self.set_main(node.link);
                let policy = self.policy_mut();
                policy.small_bytes -= weight;
                policy.main_bytes += weight;
                policy.main.push_back(node);
            } else {
                // Cold: evict, remember the fingerprint in the ghost queue.
                let hash = self.hash(node.link);
                self.remove(node.link, evicted);
                let policy = self.policy_mut();
                policy.small_bytes -= weight;
                policy.push_ghost(hash);
            }
            return true;
        }
        false
    }

    /// Processes the main queue's oldest live entry: one with remaining
    /// frequency is reinserted at the back with its counter decremented; an
    /// unused one is evicted. Returns `false` if the main queue holds no live
    /// entry.
    ///
    /// Readers raise an entry's frequency without the lock, so a turn can
    /// find an entry it lowered raised again, and entries read between
    /// every two turns were spared for as long as the reads went on, with
    /// the shard's lock held. Turns that spared one after another, as many
    /// as wear down every credit the queue can hold, are followed by one
    /// that takes its entry read or not. Without such reads the bound is
    /// never reached: the credits run out first.
    fn evict_from_main(&mut self, evicted: &mut Evicted<V>) -> bool {
        while let Some(node) = self.policy_mut().main.pop_front() {
            if !self.is_live(node) {
                continue;
            }
            let policy = self.policy();
            let bound = (policy.main.len() + 1) * usize::from(MAX_FREQ);
            if policy.spared < bound && self.freq(node.link) > 0 {
                self.lower_freq(node.link);
                let policy = self.policy_mut();
                policy.spared += 1;
                policy.main.push_back(node);
            } else {
                let weight = self.weight(node.link);
                self.remove(node.link, evicted);
                let policy = self.policy_mut();
                policy.spared = 0;
                policy.main_bytes -= weight;
            }
            return true;
        }
        false
    }
}

/// What one insert replaced or evicted, dropped by its caller once the
/// shard's lock is released, so no writer of the shard waits behind the
/// frees. The first few are held in place, their places unwritten until used,
/// so collecting them allocates nothing under the lock and an insert that
/// evicts one or none pays for no more than that one.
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

/// One shard: its table, and what its writers publish for readers that only
/// want a number.
struct Shard<K, V> {
    table: Table<K, V, Policy>,
    /// The shard's resident weight, as of its last writer.
    resident: AtomicU64,
    /// The shard's capacity, as of its last writer.
    capacity: AtomicU64,
    /// The shard's entries, as of its last writer.
    len: AtomicUsize,
    /// Whether the shard has ever had to evict to stay within capacity.
    filled: AtomicBool,
    /// The weight of the shard's main queue, as of its last writer: what the
    /// shard keeps whatever it lends to the large entries.
    main: AtomicU64,
}

impl<K: Eq, V> Shard<K, V> {
    fn new(capacity: u64, ghost_capacity: usize) -> Self {
        Self {
            table: Table::new(Policy::new(capacity, ghost_capacity)),
            main: AtomicU64::new(0),
            resident: AtomicU64::new(0),
            capacity: AtomicU64::new(capacity),
            len: AtomicUsize::new(0),
            filled: AtomicBool::new(false),
        }
    }

    /// The shard's lock, its share of the cache's `large` bytes brought up to
    /// date first.
    fn write(&self, large: &AtomicU64, shards: usize) -> Write<'_, K, V, Policy> {
        let mut write = self.table.lock();
        write.policy_mut().lent = share_of(large.load(Ordering::Relaxed), shards);
        write
    }

    /// [`Self::write`] when the lock is free now, for a writer that does not
    /// wait. Its share of the large bytes is brought up to date all the same:
    /// a shard no waiting writer has visited since a large entry went in
    /// still holds the share it lent before, and filled against that, the
    /// shards and the large entries together weighed more than the cache.
    fn try_write(&self, large: &AtomicU64, shards: usize) -> Option<Write<'_, K, V, Policy>> {
        let mut write = self.table.try_lock()?;
        write.policy_mut().lent = share_of(large.load(Ordering::Relaxed), shards);
        Some(write)
    }

    /// Publishes what `write` left, gives back to the cache's `large` tally
    /// what the writer took out of it, releases the shard's lock, then drops
    /// what the writer evicted.
    ///
    /// Returns whether the shard holds more than its capacity less what it
    /// lends: its main queue has grown into the share the large entries
    /// were let in on, and they are the ones to give way.
    fn release(
        &self,
        write: Write<'_, K, V, Policy>,
        evicted: Evicted<V>,
        large: &AtomicU64,
        shards: usize,
    ) -> bool {
        self.release_holding(write, evicted, large, shards, None).0
    }

    /// [`Self::release`] for a writer that put the entry of `node` in, and
    /// that entry's node still where the release left it: the share taken
    /// up here may evict it.
    #[inline]
    fn release_holding(
        &self,
        mut write: Write<'_, K, V, Policy>,
        mut evicted: Evicted<V>,
        large: &AtomicU64,
        shards: usize,
        mut node: Option<Node>,
    ) -> (bool, Option<Node>) {
        let released = core::mem::take(&mut write.policy_mut().large_released);
        if released > 0 {
            large.fetch_sub(released, Ordering::Relaxed);
        }
        // A large entry that went in while this writer held the lock saw the
        // shard as it was published before, could not have it give up its
        // share, and left that to this writer's turn: the share is read
        // again, and what the shard holds past it evicted, before the shard
        // is published. Without it the shard kept what it grew by and the
        // large entry both until its next writer, if one came.
        //
        // Only a share that grew is taken up here. A smaller one is left to
        // the shard's next writer: the insert of a large entry has its
        // shards give up the share it is about to take, ahead of the tally
        // read here, and a release that took the tally's share back would
        // publish the room the entry was just given.
        let lent = share_of(large.load(Ordering::Relaxed), shards);
        if lent > write.policy().lent {
            write.policy_mut().lent = lent;
            write.evict_to_capacity(&mut evicted);
            node = node.filter(|&node| write.is_live(node));
        }
        let policy = write.policy();
        let resident = policy.resident_bytes();
        // Zero where a resize left the shard past its capacity: it then has
        // nothing to lend.
        let free = policy.capacity.saturating_sub(resident);
        self.main.store(policy.main_bytes, Ordering::Relaxed);
        self.resident.store(resident, Ordering::Relaxed);
        self.capacity.store(policy.limit(), Ordering::Relaxed);
        self.filled.store(policy.filled, Ordering::Relaxed);
        self.len.store(write.len(), Ordering::Relaxed);
        drop(write);
        // Read once more with the lock let go: a large entry that went in
        // since the read above saw the shard as published before, or passed
        // over it for its lock. The fence pairs with the one in
        // `insert_large_held`: either this read sees that entry, or its
        // insert sees what is published here and finds the lock free.
        fence(Ordering::SeqCst);
        let over = share_of(large.load(Ordering::Relaxed), shards) > free;
        drop(evicted);
        (over, node)
    }
}

/// What became of a large entry offered to the cache.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Admission {
    /// Held after the insert.
    Kept,
    /// Not held: the cache had no room for it, or another large insert was
    /// under way.
    Refused,
    /// Dropped by a writer that does not wait, a shard's lock it needed
    /// being taken: not offered, as an ordinary entry dropped so is not.
    LockTaken,
    /// Not offered: what its key holds is to stay.
    Stays,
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
    /// The entry was taken out.
    Evicted,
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
    /// The keys refused for the large entries' room lately, by hash, each
    /// with `crowded` at that insert, oldest first: those of the last
    /// inserts that needed room, as many as there are entries held.
    refused: VecDeque<(u64, u64)>,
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
    /// enough to give way to a new one: for `tenure` inserts that needed room
    /// per entry held. Without it, keys read in a round a little larger than the
    /// cache holds each evict the one read next, and none is ever found;
    /// with it the entries held stay for many rounds and are found in each.
    fn tenured(&self, stamp: u64, tenure: u64) -> bool {
        self.crowded.wrapping_sub(stamp) >= tenure * (self.queue.len() as u64 + 1)
    }

    /// Counts an insert that needed room, for the key hashed to `hash`, one
    /// the cache evicted not long ago (`back`) or one it did not. Returns the
    /// tenure an unread entry has to have served to give way to it.
    ///
    /// That is one turn for a key refused within as many such inserts as
    /// there are entries held: kept then, it would have been found by now,
    /// while the unread entry was not. Held to the full tenure, a few keys
    /// read over and over stayed out of a cache full of what nothing read,
    /// each of their misses counted as a key back too early and so keeping
    /// the tenure at its longest. The misses of a round larger than the cache
    /// come back later than that, and the entries it found stay for it.
    fn crowd(&mut self, hash: u64, back: bool) -> u64 {
        self.crowded += 1;
        self.tenure = if back {
            (self.tenure * 2).min(TENURE_MAX)
        } else {
            (self.tenure - 1).max(TENURE_MIN)
        };
        let held = self.queue.len() as u64 + 1;
        while let Some(&(_, at)) = self.refused.front()
            && self.crowded.wrapping_sub(at) > held
        {
            self.refused.pop_front();
        }
        if self.refused.iter().any(|&(refused, _)| refused == hash) {
            1
        } else {
            self.tenure
        }
    }

    /// Notes that the insert `crowd` just counted, of the key hashed to
    /// `hash`, found no room.
    fn refuse(&mut self, hash: u64) {
        self.refused.push_back((hash, self.crowded));
    }
}

/// Shard `index`'s part of `capacity` spread over `shards`: the remainder of
/// the division goes a byte to each of the first shards, so the shards
/// together hold exactly `capacity`. Rounded up each, they held up to
/// `shards - 1` bytes more, the cache stood over its capacity once they
/// filled, and the take-back that brought on aged the large entries for it.
fn shard_capacity(capacity: u64, shards: usize, index: usize) -> u64 {
    let shards = shards as u64;
    capacity / shards + u64::from((index as u64) < capacity % shards)
}

/// What each of `shards` lends to large entries of `large` bytes together,
/// rounded up. Every writer of a shard works it out, so it is shifted, not
/// divided: the shards are a power of two. The remainder is looked at apart,
/// for a sum with it could overflow.
#[inline]
const fn share_of(large: u64, shards: usize) -> u64 {
    debug_assert!(shards.is_power_of_two());
    let rest = large & (shards as u64 - 1);
    (large >> shards.trailing_zeros()) + (rest != 0) as u64
}

/// The least any shard of `capacity` spread over `shards` holds: the
/// heaviest entry every shard can take.
fn least_shard_capacity(capacity: u64, shards: usize) -> u64 {
    capacity / shards as u64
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
    shards_of_at_least(SHARD_BYTES_MIN, capacity, most)
}

/// [`shards_for`] for a cache whose shards hold `least` or more each, in
/// whatever unit it weighs its entries.
pub(crate) fn shards_of_at_least(least: u64, capacity: u64, most: usize) -> usize {
    let fit = usize::try_from(capacity / least).unwrap_or(usize::MAX);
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

/// Counts what a cache does with the entries offered to it, and decides
/// whether its inserts say if the entry was kept. A cache whose census nobody
/// reads counts with `()`: its inserts answer nothing, and what finding the
/// answer takes (a second look at the entry after the eviction, and its node
/// carried through the release) is not compiled in.
pub(crate) trait Census: Default {
    /// What an insert returns: whether the entry was kept, or nothing.
    type Answer;

    /// Whether an insert works out if its entry was kept.
    const ANSWERS: bool;

    /// An entry of `weight` offered, refused unless `kept`.
    fn offered(&self, weight: u64, kept: bool);

    /// What an insert returns for an entry `kept` or not.
    fn answer(kept: bool) -> Self::Answer;
}

impl Census for () {
    type Answer = ();

    const ANSWERS: bool = false;

    #[inline(always)]
    fn offered(&self, _weight: u64, _kept: bool) {}

    #[inline(always)]
    fn answer(_kept: bool) {}
}

#[cfg(feature = "metrics")]
impl Census for census::Tally {
    type Answer = bool;

    const ANSWERS: bool = true;

    #[inline]
    fn offered(&self, weight: u64, kept: bool) {
        Self::offered(self, weight, kept);
    }

    #[inline]
    fn answer(kept: bool) -> bool {
        kept
    }
}

/// A sharded, byte-weighted S3-FIFO cache. Generic over key, value, [`Weighter`],
/// hasher and what it counts of its admissions ([`Census`]); cloned values are
/// returned from `get` / `peek`.
pub(crate) struct ShardedCache<K, V, W, S, C = ()> {
    shards: Vec<Padded<Shard<K, V>>>,
    /// `shards.len() - 1`; `shards.len()` is always a power of two so this masks
    /// a hash to a shard index.
    shard_mask: u64,
    weighter: W,
    hasher: S,
    /// The total capacity, changed live by [`Self::set_capacity`].
    capacity: AtomicU64,
    /// One shard's capacity: the heaviest entry a shard's own queues take
    /// (see [`Self::shard_capacity`]). Each shard holds its own copy, set
    /// under its lock, which is what an insert is checked against.
    per_shard_capacity: AtomicU64,
    /// Weight of the large entries resident now: bytes of the capacity the
    /// shards lend, each an equal share.
    large_resident: AtomicU64,
    /// The large entries' queue, held by an insert or an eviction of one and
    /// by nothing else. Taken before any shard's lock.
    large: spin::Mutex<Large>,
    /// Set by a writer that found `large` taken when its shard had grown past
    /// what it lends: the holder looks at the cache's weight again once it
    /// lets go (see [`Self::handed_back`]).
    take_back_pending: AtomicBool,
    /// Held by a resize from its first store to its last shard, so the total,
    /// the per-shard capacity and every shard end at the same resize's values
    /// when two race.
    resizing: spin::Mutex<()>,
    /// What was offered and refused.
    census: C,
}

/// A value held in the cache: the entry's slot stays held, and the value in
/// it, until this is dropped. A hit that hands one out costs the exchange on
/// the entry's word a clone already costs, and no clone of the value.
pub(crate) struct Held<'a, K, V>(table::Pinned<'a, K, V, Policy>);

/// A key hashed and its shard found (see [`ShardedCache::place`]): what looks
/// it up, asks whether it is to be admitted and inserts it, hashing it once.
pub(crate) struct Aimed<'a, K, V> {
    shard: &'a Shard<K, V>,
    hash: u64,
    key: K,
}

impl<'a, K: Eq, V> Aimed<'a, K, V> {
    /// Asks for the memory of the key's entry.
    #[inline]
    pub(crate) fn ask(&self) {
        self.shard.table.ask_slot(self.hash);
    }

    /// Holds the key's value in place, counting the access as a hit: for a
    /// reader that only looks at it, which then costs no clone.
    #[inline]
    pub(crate) fn get_held(&self) -> Option<Held<'a, K, V>> {
        self.shard.table.pin(self.hash, &self.key, true).map(Held)
    }
}

impl<K, V> core::ops::Deref for Held<'_, K, V> {
    type Target = V;

    fn deref(&self) -> &V {
        self.0.value()
    }
}

impl<K, V, W, S, C> ShardedCache<K, V, W, S, C>
where
    K: Eq + Hash,
    V: Clone,
    W: Weighter<K, V>,
    S: BuildHasher,
    C: Census,
{
    /// Builds a cache with `capacity` total weight, split across
    /// `shard_count_hint` shards (rounded up to a power of two, clamped to
    /// `[1, 256]`), counting its admissions with `C`. `est_items` seeds the
    /// ghost-queue capacity per shard.
    pub(crate) fn with_census(
        capacity: u64,
        shard_count_hint: usize,
        est_items: usize,
        weighter: W,
        hasher: S,
    ) -> Self {
        let shard_count = shard_count_hint.next_power_of_two().clamp(1, 256);
        let per_shard_cap = least_shard_capacity(capacity, shard_count);
        // Ghost queue holds roughly as many fingerprints as the shard is
        // expected to hold live entries (S3-FIFO sizes the ghost ~ main).
        let ghost_capacity = (est_items / shard_count).max(16);

        let mut shards = Vec::with_capacity(shard_count);
        for index in 0..shard_count {
            shards.push(Padded(Shard::new(
                shard_capacity(capacity, shard_count, index),
                ghost_capacity,
            )));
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
                refused: VecDeque::new(),
            }),
            take_back_pending: AtomicBool::new(false),
            resizing: spin::Mutex::new(()),
            census: C::default(),
        }
    }

    /// Counts an entry of `weight` a caller did not build because the cache
    /// would refuse it.
    pub(crate) fn refuse(&self, weight: u64) {
        self.census.offered(weight, false);
    }

    /// Counts an entry of `weight` offered, refused unless `kept`, and
    /// returns what its insert answers.
    fn count(&self, weight: u64, kept: bool) -> C::Answer {
        self.census.offered(weight, kept);
        C::answer(kept)
    }

    /// The heaviest entry every shard's own queues take: the least shard's
    /// capacity (the shards differ by a byte where the capacity does not
    /// divide evenly). An entry within it costs the other shards nothing;
    /// writers cut their blocks to it where they can.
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

    fn lock<'a>(&self, shard: &'a Shard<K, V>) -> Write<'a, K, V, Policy> {
        shard.write(&self.large_resident, self.shards.len())
    }

    fn try_lock<'a>(&self, shard: &'a Shard<K, V>) -> Option<Write<'a, K, V, Policy>> {
        shard.try_write(&self.large_resident, self.shards.len())
    }

    fn release(&self, shard: &Shard<K, V>, write: Write<'_, K, V, Policy>, evicted: Evicted<V>) {
        if shard.release(write, evicted, &self.large_resident, self.shards.len()) {
            self.take_back();
        }
    }

    /// [`Self::release`] after an insert that left `node` in `shard` (`None`:
    /// not held), and whether the entry is held once the work the insert
    /// brought on is done: the share a release takes up after a large entry
    /// went in, and the take-back a shard grown past its share brings on,
    /// both evict from its queues, where the entry just taken in has no
    /// credit yet. Looked up again only after either, and not at all where
    /// the census has inserts answer nothing: then this is
    /// [`Self::release`], and what it returns is dropped unread.
    fn release_insert(
        &self,
        shard: &Shard<K, V>,
        write: Write<'_, K, V, Policy>,
        evicted: Evicted<V>,
        node: Option<Node>,
    ) -> bool {
        if !C::ANSWERS {
            self.release(shard, write, evicted);
            return false;
        }
        let (over, node) = shard.release_holding(
            write,
            evicted,
            &self.large_resident,
            self.shards.len(),
            node,
        );
        if !over {
            return node.is_some();
        }
        // A take-back handed to the holder of the large entries' lock (see
        // `take_back`) runs after this insert returns, and what it evicts
        // counts as a later eviction, not a refusal: reporting it here would
        // have the miss wait on that lock, which no miss does. Only the
        // refusal counts read this answer, and they undercount by those.
        self.take_back();
        node.is_some_and(|node| Self::still_held(shard, node))
    }

    /// Whether `node` still holds its entry in `shard`, read without the
    /// shard's lock: a writer that finds it taken still learns whether the
    /// take-back its insert brought on evicted the entry.
    fn still_held(shard: &Shard<K, V>, node: Node) -> bool {
        shard.table.holds(node)
    }

    /// Takes the cache back within its capacity where the shards' main
    /// queues and the large entries together weigh more (see
    /// [`Self::give_way`]): a large entry is let in on bytes the shards lend
    /// out of their small queues, and a main queue grows past them when its
    /// shard moves blocks read again into it. Without it a cache filled with
    /// large entries and then with blocks read again held both, up to nearly
    /// twice its capacity.
    ///
    /// Called with no shard's lock held. Where the large entries' lock is
    /// taken, the writer leaves the work to its holder, which looks again
    /// once it lets go ([`Self::handed_back`]): skipped instead, a shard
    /// published past its share while a holder had already passed it kept
    /// the cache over its capacity until that shard's next writer.
    #[cold]
    fn take_back(&self) {
        while self.weight() > self.capacity() {
            let large = self.large.try_lock().or_else(|| {
                // A swap, not a store: the flag's writes are all swaps, so
                // they fall in one order. Ahead of the holder's, it sees the
                // flag; after it, this swap reads the holder's write, which
                // it made once it let go of the lock, and this try finds the
                // lock let go.
                self.take_back_pending.swap(true, Ordering::AcqRel);
                self.large.try_lock()
            });
            let Some(mut large) = large else {
                return;
            };
            self.give_way(&mut large, false, None);
            drop(large);
            if !self.take_back_pending.swap(false, Ordering::AcqRel) {
                return;
            }
        }
    }

    /// Run by a holder of the large entries' lock once it has let go: takes
    /// back what a writer that found the lock taken left to it. Returns
    /// whether there was any.
    fn handed_back(&self) -> bool {
        // A swap even where nothing is pending: a load first would read the
        // flag outside the swaps' order, and a writer that set it after
        // could still miss the lock this holder just let go, leaving the
        // take-back to no one (see `take_back`).
        let pending = self.take_back_pending.swap(false, Ordering::AcqRel);
        if pending {
            self.take_back();
        }
        pending
    }

    /// Takes the cache back within its capacity where the shards' main
    /// queues grew past what they lend. One turn of the clock over the large
    /// entries first: the ones unread since their last turn are evicted,
    /// however lately they went in, and the read ones give up a credit. What
    /// is still over comes out of the main queues, in their own order: an
    /// index or a filter read on every lookup outranks the blocks read
    /// twice, and was evicted for each of them, then refused on its way back.
    /// A large entry read less often than the main queues grow runs out of
    /// credit and goes at a later turn. A writer that does not `wait` leaves
    /// the shards whose locks are taken. Returns false where the large entry
    /// `watch` names (its shard and node) was one the turn took out.
    fn give_way(&self, large: &mut Large, wait: bool, watch: Option<(usize, Node)>) -> bool {
        let over = self.weight().saturating_sub(self.capacity());
        if over == 0 {
            return true;
        }
        let keep = self
            .large_resident
            .load(Ordering::Relaxed)
            .saturating_sub(over);
        let room = self.large_limit().saturating_sub(keep);
        let kept = self.age_large(large, room, wait, watch);
        if self.weight() > self.capacity() {
            self.reclaim_main(0, wait);
        }
        kept
    }

    /// Remembers the key hashed to `h` in its shard's ghost queue: a large
    /// entry refused now comes back at its next miss. Left out where a
    /// writer that does not `wait` finds the shard's lock taken.
    fn remember(shard: &Shard<K, V>, h: u64, wait: bool) {
        let write = if wait {
            Some(shard.table.lock())
        } else {
            shard.table.try_lock()
        };
        if let Some(mut write) = write {
            write.policy_mut().push_ghost(h);
        }
    }

    /// Turns the clock over each large entry once, until `weight` more fits
    /// what they may weigh together: an entry read since its last turn
    /// stays for one frequency credit, an unread one is taken out. Returns
    /// false where the entry `watch` names was taken out.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "`release` takes the shard's lock and drops it, which the lint does not follow"
    )]
    #[expect(
        clippy::indexing_slicing,
        reason = "a queued entry's shard number came from `index_of`"
    )]
    fn age_large(
        &self,
        large: &mut Large,
        weight: u64,
        wait: bool,
        watch: Option<(usize, Node)>,
    ) -> bool {
        let limit = self.large_limit();
        // Each entry is turned once: an entry pushed back is one already
        // counted, so the queue never runs out before the turns do.
        let mut turns = large.queue.len();
        let mut kept = true;
        while turns > 0
            && self.large_resident.load(Ordering::Relaxed) + weight > limit
            && let Some((at, node, stamp, pinned)) = large.queue.pop_front()
        {
            turns -= 1;
            let shard = &self.shards[at];
            let mut evicted = Evicted::new();
            let mut write = if wait {
                self.lock(&shard.0)
            } else if let Some(write) = self.try_lock(&shard.0) {
                write
            } else {
                large.queue.push_back((at, node, stamp, pinned));
                continue;
            };
            let turn = write.turn_large(node, true, true, true, &mut evicted);
            self.release(&shard.0, write, evicted);
            if turn == Turn::Kept {
                large.queue.push_back((at, node, stamp, pinned));
            } else if watch == Some((at, node)) {
                kept = false;
            }
        }
        kept
    }

    /// What each shard lends to the large entries held now and `coming` bytes
    /// more.
    fn lent_with(&self, coming: u64) -> u64 {
        share_of(
            self.large_resident.load(Ordering::Relaxed) + coming,
            self.shards.len(),
        )
    }

    /// Has every shard holding more than its capacity less its share of the
    /// large entries, `coming` bytes more of them included, evict down to
    /// that, out of its main queue too. The share is read again under each
    /// shard's lock: a large entry removed meanwhile (the files a compaction
    /// retires) gave its room back, and a shard held to the share it lent
    /// before evicted blocks for nothing.
    ///
    /// Every shard past its share gives up what it holds past it, the cache
    /// within its capacity again or not: a pass that stopped there would
    /// take the room from the first shards in order each time. A writer that
    /// waits does so for shard locks alone, as when it turns the large
    /// entries: no file is read and no value dropped with one held.
    fn reclaim_main(&self, coming: u64, wait: bool) {
        let share = self.shard_capacity().saturating_sub(self.lent_with(coming));
        for shard in &self.shards {
            if shard.0.resident.load(Ordering::Relaxed) <= share {
                continue;
            }
            let write = if wait {
                Some(self.lock(&shard.0))
            } else {
                self.try_lock(&shard.0)
            };
            if let Some(mut write) = write {
                let mut evicted = Evicted::new();
                write.policy_mut().lent = self.lent_with(coming);
                write.evict_to_share(&mut evicted);
                self.release(&shard.0, write, evicted);
            }
        }
    }

    /// Changes the total capacity of the live cache, split over its shards as
    /// at construction. A shard that shrank evicts down to its new capacity
    /// in its own S3-FIFO order before its lock is released; growing evicts
    /// nothing.
    pub(crate) fn set_capacity(&self, capacity: u64) {
        let shards = self.shards.len();
        let _resizing = self.resizing.lock();
        self.capacity.store(capacity, Ordering::Relaxed);
        self.per_shard_capacity
            .store(least_shard_capacity(capacity, shards), Ordering::Relaxed);
        // The large entries first, so each shard then evicts against the
        // share it still lends.
        let mut large = self.large.lock();
        self.trim_large(&mut large, 0, TENURE_MIN, true, false, true);
        for (index, shard) in self.shards.iter().enumerate() {
            let per_shard = shard_capacity(capacity, shards, index);
            let mut evicted = Evicted::new();
            let mut write = self.lock(&shard.0);
            let policy = write.policy_mut();
            policy.capacity = per_shard;
            policy.small_target = small_target(per_shard);
            write.evict_to_capacity(&mut evicted);
            self.release(&shard.0, write, evicted);
        }
        // A shard keeps its main queue whatever it lends, so the main queues
        // and the large entries that fit their own limit can together weigh
        // more than the new capacity: the unread large entries go first, then
        // the main queues give up the rest.
        self.give_way(&mut large, true, None);
        drop(large);
        self.handed_back();
    }

    /// Evicts large entries, oldest unread first, those that served `tenure`,
    /// until `weight` more fits what they may weigh together, or none is left
    /// to give way. A resize
    /// is `forced`: it evicts down whatever the entries' time in the cache,
    /// the unread first and then the read.
    /// Room for a `pinned` entry (an index, a filter: what every read walks)
    /// is taken from unread entries that are not, however lately they went
    /// in, as in a shard's queues such entries outlast the data blocks.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "`release` takes the shard's lock and drops it, which the lint does not follow"
    )]
    fn trim_large(
        &self,
        large: &mut Large,
        weight: u64,
        tenure: u64,
        forced: bool,
        pinned: bool,
        wait: bool,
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
            let tenured = forced || large.tenured(stamp, tenure) || (pinned && !held_pinned);
            let mut evicted = Evicted::new();
            let mut write = if wait {
                self.lock(&shard.0)
            } else if let Some(write) = self.try_lock(&shard.0) {
                write
            } else {
                // A writer that does not wait leaves the entry of a shard
                // whose lock is taken for the next turn.
                large.queue.push_back((at, node, stamp, held_pinned));
                continue;
            };
            let turn = write.turn_large(node, tenured, ages, spare, &mut evicted);
            self.release(&shard.0, write, evicted);
            match turn {
                Turn::Kept => large.queue.push_back((at, node, stamp, held_pinned)),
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
    /// would otherwise all queue here. A writer that does not `wait` drops
    /// the entry where a shard's lock it needs is taken. One whose key holds
    /// a value that `stays` is left out.
    #[expect(
        clippy::indexing_slicing,
        reason = "the shard number came from `index_of`"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "one insert's inputs, each used once"
    )]
    fn insert_large(
        &self,
        h: u64,
        key: K,
        value: V,
        weight: u64,
        priority: Priority,
        wait: bool,
        stays: impl Fn(&V) -> bool,
    ) -> Admission {
        let Some(mut large) = self.large.try_lock() else {
            return Admission::Refused;
        };
        let taken =
            self.insert_large_held(&mut large, h, key, value, weight, priority, wait, stays);
        drop(large);
        // A shard released while the lock was held here left its take-back
        // to this writer, and that may take the entry just taken in.
        let took_back = self.handed_back();
        match taken {
            Err(admission) => admission,
            Ok(_) if !took_back => Admission::Kept,
            Ok((at, node)) if Self::still_held(&self.shards[at].0, node) => Admission::Kept,
            Ok(_) => Admission::Refused,
        }
    }

    /// [`Self::insert_large`] with the large entries' lock held: the entry's
    /// shard and node where it was taken.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "`release` takes the shard's lock and drops it, which the lint does not follow"
    )]
    #[expect(
        clippy::indexing_slicing,
        reason = "`index_of` is below the shard count"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "one insert's inputs, each used once"
    )]
    fn insert_large_held(
        &self,
        large: &mut Large,
        h: u64,
        key: K,
        value: V,
        weight: u64,
        priority: Priority,
        wait: bool,
        stays: impl Fn(&V) -> bool,
    ) -> Result<(usize, Node), Admission> {
        let at = self.index_of(h);
        let shard = &self.shards[at];
        {
            // What the key holds now as a large entry gives its bytes back
            // when replaced, so only the difference needs room. Looked up
            // under the shard's lock and let go before any eviction, which
            // may need that same lock.
            let held_now = |write: &Write<'_, K, V, Policy>| {
                write
                    .find(h, &key)
                    .filter(|&link| write.queue(link) == Queue::Large)
                    .map_or(0, |link| write.weight(link))
            };
            // Asked before any room is made for the entry, and again under
            // the lock it is put in place with: another writer of the key may
            // have come in between.
            let stays_now = |write: &Write<'_, K, V, Policy>| {
                write
                    .find(h, &key)
                    .is_some_and(|link| stays(write.value(link)))
            };
            let (held, back) = {
                let write = if wait {
                    shard.0.table.lock()
                } else if let Some(write) = shard.0.table.try_lock() {
                    write
                } else {
                    return Err(Admission::LockTaken);
                };
                if stays_now(&write) {
                    return Err(Admission::Stays);
                }
                (held_now(&write), write.policy().in_ghost(h))
            };
            let more = weight.saturating_sub(held);
            let limit = self.large_limit();
            if self.large_resident.load(Ordering::Relaxed) + more > limit {
                let tenure = large.crowd(h, back);
                self.trim_large(large, more, tenure, false, priority == Priority::High, wait);
            }
            // Refused for the large entries' own room: those read since, or
            // in for less than their tenure, stay. The key is remembered as
            // refused, not in the ghost queue: it was not evicted, and a key
            // taken for one coming back would lengthen the tenure that
            // refused it.
            if self.large_resident.load(Ordering::Relaxed) + more > limit {
                large.refuse(h);
                return Err(Admission::Refused);
            }
            // An entry seen for the first time takes its room from the
            // shards' small queues alone, as a block seen first goes to a
            // small queue: main queues full of what was read again leave it
            // none, seen before the small queues are asked, or an entry then
            // refused had them evict for it. Its key is remembered, and one
            // back from the ghost queue, evicted or refused not long ago and
            // wanted again, takes its room from the main queues too, in
            // their own order, as a block back goes straight to a main
            // queue. Refused every time instead, the filter or index of a
            // table first read once the main queues had filled was read from
            // the file on every lookup. An entry on probation does not, back
            // or not: like one in a shard's small queue, it reaches the main
            // queues only by being read again, so a stream of values read
            // twice each cannot push out the blocks every read walks.
            let reclaims = back && priority != Priority::Probation;
            if !reclaims {
                let main: u64 = self
                    .shards
                    .iter()
                    .map(|shard| shard.0.main.load(Ordering::Relaxed))
                    .sum();
                if main + self.large_resident.load(Ordering::Relaxed) + more > self.capacity() {
                    Self::remember(&shard.0, h, wait);
                    return Err(Admission::Refused);
                }
            }
            self.lend(more);
            // An entry that reclaims is not refused once the main queues have
            // evicted for it: what they could not give up (a shard whose lock
            // a writer that does not wait found taken, or one refilled
            // meanwhile) stays over capacity until `give_way` below takes it
            // back, in the policy's order, the entry itself among the ones
            // that may go. Refused here, what was evicted went for nothing.
            if reclaims && self.weight() + more > self.capacity() {
                self.reclaim_main(more, wait);
            }
            let mut evicted = Evicted::new();
            let mut write = if wait {
                self.lock(&shard.0)
            } else if let Some(write) = self.try_lock(&shard.0) {
                write
            } else {
                return Err(Admission::LockTaken);
            };
            if stays_now(&write) {
                self.release(&shard.0, write, evicted);
                return Err(Admission::Stays);
            }
            // What the key held may have gone since it was looked up: the
            // trim above evicts it like any other, and a sweep of a deleted
            // file takes it out. The room found was for the difference, so
            // an entry that now needs more than that is not taken.
            let more_now = weight.saturating_sub(held_now(&write));
            if more_now > more && self.large_resident.load(Ordering::Relaxed) + more_now > limit {
                self.release(&shard.0, write, evicted);
                return Err(Admission::Refused);
            }
            // One that does not reclaim goes in only where the cache has the
            // room now, asked with the shard's lock in hand: asked before it
            // was taken, what other writers grew by during the wait was made
            // up for by `give_way`, out of the main queues where it found
            // this entry's shard taken again. Writers that grow from here on
            // can still have it do so: the entry may then cost the main
            // queues its weight once, which closing would charge an atomic
            // exchange to every miss.
            if !reclaims && self.weight() + more_now > self.capacity() {
                write.policy_mut().push_ghost(h);
                self.release(&shard.0, write, evicted);
                return Err(Admission::Refused);
            }
            let node = write.insert_large(h, key, value, weight, priority, reclaims, &mut evicted);
            // Counted before the lock is released, so the shard publishes a
            // weight the cache's total already holds.
            self.large_resident.fetch_add(weight, Ordering::Relaxed);
            self.release(&shard.0, write, evicted);
            let stamp = large.crowded;
            large
                .queue
                .push_back((at, node, stamp, priority == Priority::High));
            self.sweep_large(large, wait);
            // Pairs with the fence in `Shard::release_holding`: a writer that
            // does not see this entry has published its shard, and let its
            // lock go, for the look below.
            fence(Ordering::SeqCst);
            // Writers of other shards may have filled their main queues
            // between the look at the cache's weight and the insert, a shard
            // released meanwhile found this lock taken, and the main queues
            // may have given up less than a reclaiming entry needed: what the
            // cache now weighs past its capacity is taken back here, the
            // entry just taken in among the ones that may go.
            if self.give_way(large, wait, Some((at, node))) {
                Ok((at, node))
            } else {
                Err(Admission::Refused)
            }
        }
    }

    /// Drops the queue nodes of large entries that are gone, once they
    /// outnumber what the cache can hold of such entries two to one. An
    /// entry replaced or taken out leaves its node behind, and nothing else
    /// pops it while the large entries stay within their limit: a key
    /// written over and over, or the files a compaction retires, grew the
    /// queue without bound.
    fn sweep_large(&self, large: &mut Large, wait: bool) {
        // A large entry weighs more than half a shard.
        let live_most = 2 * self.large_limit() / self.shard_capacity().max(1) + 1;
        let live_most = usize::try_from(live_most).unwrap_or(usize::MAX);
        if large.queue.len() <= live_most.saturating_mul(2).saturating_add(16) {
            return;
        }
        large.queue.retain(|&(at, node, _, _)| {
            let Some(shard) = self.shards.get(at) else {
                return false;
            };
            let write = if wait {
                shard.0.table.lock()
            } else if let Some(write) = shard.0.table.try_lock() {
                write
            } else {
                // Kept for the next sweep.
                return true;
            };
            write.is_live(node) && write.queue(node.link) == Queue::Large
        });
    }

    /// Has every shard give up its share of the large entries, `coming` bytes
    /// more of them included, the share read again under its lock.
    /// Only a shard holding more than its capacity less that share has
    /// anything to give up, and one whose lock is taken gives it up at that
    /// writer's next turn: no shard is waited for.
    fn lend(&self, coming: u64) {
        let limit = self.shard_capacity().saturating_sub(self.lent_with(coming));
        for shard in &self.shards {
            if shard.0.resident.load(Ordering::Relaxed) <= limit {
                continue;
            }
            if let Some(mut write) = shard.0.table.try_lock() {
                let mut evicted = Evicted::new();
                write.policy_mut().lent = self.lent_with(coming);
                write.evict_to_capacity(&mut evicted);
                self.release(&shard.0, write, evicted);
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

    /// Hashes `key` and finds its shard, for a reader that looks it up and
    /// inserts it where it is missing.
    #[inline]
    pub(crate) fn place(&self, key: K) -> Aimed<'_, K, V> {
        let (hash, shard) = self.locate(&key);
        Aimed { shard, hash, key }
    }

    /// [`Self::place`], asking for the memory a lookup starts at. A reader of
    /// many keys aims at all of them, then has each [`Aimed::ask`] for its
    /// entry, and looks them up last, so their cache misses overlap.
    #[inline]
    pub(crate) fn aim(&self, key: K) -> Aimed<'_, K, V> {
        let aimed = self.place(key);
        aimed.shard.table.ask_head(aimed.hash);
        aimed
    }

    /// Returns the value for `key`, counting the access as a hit (promotes).
    pub(crate) fn get(&self, key: &K) -> Option<V> {
        let (h, shard) = self.locate(key);
        shard
            .table
            .pin(h, key, true)
            .map(|held| held.value().clone())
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
    /// (or evicted cold) recently, which the ghost queue remembers. A first
    /// miss into a full shard is remembered there instead, so a read that
    /// never comes back costs a fingerprint, not an entry built, inserted and
    /// evicted unread.
    pub(crate) fn admit(&self, key: &K, weight: u64) -> bool {
        self.admit_where(self.locate(key), weight, false)
    }

    /// [`Self::admit`] of a key whose place is known.
    pub(crate) fn admit_at(&self, at: &Aimed<'_, K, V>, weight: u64) -> bool {
        self.admit_where((at.hash, at.shard), weight, false)
    }

    /// [`Self::admit`], and never into a shard that has not yet had to evict
    /// to stay within capacity: an insert there grows the shard into fresh
    /// memory, where one into a shard that has filled takes the place of
    /// what it evicts. One look at the shard answers both.
    pub(crate) fn admit_once_filled(&self, key: &K, weight: u64) -> bool {
        self.admit_where(self.locate(key), weight, true)
    }

    #[inline]
    fn admit_where(&self, (h, shard): (u64, &Shard<K, V>), weight: u64, filled_only: bool) -> bool {
        if filled_only && !shard.filled.load(Ordering::Relaxed) {
            return false;
        }
        let room = if self.is_large(weight) {
            // A large entry takes its bytes from every shard: at once only
            // while the whole cache has them free.
            self.weight() + weight <= self.capacity()
        } else {
            shard.resident.load(Ordering::Relaxed) + weight
                <= shard.capacity.load(Ordering::Relaxed)
        };
        if room {
            return true;
        }
        // The ghost set is a hint, asked on the read path: a read never waits
        // for the shard's writer for it, and a hint lost to a held lock costs
        // the key one more miss.
        let Some(mut write) = shard.table.try_lock() else {
            return false;
        };
        let policy = write.policy_mut();
        let admitted = policy.in_ghost(h);
        if !admitted {
            policy.push_ghost(h);
        }
        drop(write);
        // This lock is let go without a release: a take-back that passed
        // over the shard while it was held here left it past its share, and
        // the cache over its capacity, to the shard's next writer. A shard
        // lends nothing while no large entry is held, the common case. The
        // fence is the one of `Shard::release_holding`.
        fence(Ordering::SeqCst);
        let large = self.large_resident.load(Ordering::Relaxed);
        if large > 0 {
            let lent = share_of(large, self.shards.len());
            if shard.resident.load(Ordering::Relaxed) > self.shard_capacity().saturating_sub(lent) {
                self.take_back();
            }
        }
        admitted
    }

    /// Whether `key`'s shard has ever had to evict to stay within capacity,
    /// so an insert there takes the place of what it evicts instead of
    /// growing the shard into fresh memory.
    #[cfg(test)]
    pub(crate) fn has_filled(&self, key: &K) -> bool {
        let (_, shard) = self.locate(key);
        shard.filled.load(Ordering::Relaxed)
    }

    /// Inserts or replaces `key` at [`Priority::Normal`], evicting as needed to
    /// stay within capacity.
    pub(crate) fn insert(&self, key: K, value: V) -> C::Answer {
        self.insert_with_priority(key, value, Priority::Normal)
    }

    /// Inserts or replaces `key` at the given admission [`Priority`], evicting as
    /// needed to stay within capacity. [`Priority::High`] pins the entry against
    /// churn (see the enum docs). Answers, where the census has inserts
    /// answer, false for an entry the cache refused: too heavy for it, or a
    /// large entry it had no room for.
    pub(crate) fn insert_with_priority(&self, key: K, value: V, priority: Priority) -> C::Answer {
        self.insert_at(self.place(key), value, priority)
    }

    /// [`Self::insert_with_priority`] of a key whose place is known.
    pub(crate) fn insert_at(&self, at: Aimed<'_, K, V>, value: V, priority: Priority) -> C::Answer {
        let Aimed {
            shard,
            hash: h,
            key,
        } = at;
        let weight = self.weighter.weight(&key, &value);
        // Refused before the lock, so a cache too small for the entry (or one
        // of capacity zero) costs its writers no lock; the shard checks again
        // under it, for a resize that lands in between.
        let kept = if weight > self.max_entry_weight() {
            false
        } else if self.is_large(weight) {
            // A writer that waits takes every shard lock it needs.
            self.insert_large(h, key, value, weight, priority, true, |_| false) == Admission::Kept
        } else {
            let mut evicted = Evicted::new();
            let mut write = self.lock(shard);
            let node = write.insert_entry::<C>(h, key, value, weight, priority, &mut evicted);
            self.release_insert(shard, write, evicted, node)
        };
        self.count(weight, kept)
    }

    /// Inserts `key` as [`Self::insert`] does, unless `stays` says of the value
    /// it holds now that it is to stay: asked and replaced under one hold of the
    /// shard's lock, so a concurrent writer of the key cannot slip between the
    /// two.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "`release_insert` takes the shard's lock and drops it, which the lint does not follow"
    )]
    pub(crate) fn insert_unless(&self, key: K, value: V, stays: impl Fn(&V) -> bool) {
        let weight = self.weighter.weight(&key, &value);
        if weight > self.max_entry_weight() {
            self.count(weight, false);
            return;
        }
        let (h, shard) = self.locate(&key);
        if self.is_large(weight) {
            let taken = self.insert_large(h, key, value, weight, Priority::Normal, true, stays);
            if taken != Admission::Stays {
                self.count(weight, taken == Admission::Kept);
            }
            return;
        }
        let mut evicted = Evicted::new();
        let mut write = self.lock(shard);
        if write.find(h, &key).is_some_and(|at| stays(write.value(at))) {
            // Released as a write is: a take-back may have passed over the
            // shard while it was held here.
            self.release(shard, write, evicted);
            return;
        }
        let node = write.insert_entry::<C>(h, key, value, weight, Priority::Normal, &mut evicted);
        let kept = self.release_insert(shard, write, evicted, node);
        self.count(weight, kept);
    }

    /// Inserts `key` as [`Self::insert_with_priority`] does, only when its
    /// shard's lock is free now: a caller that must not wait drops the entry.
    /// A large entry is dropped as well when a lock it needs is taken. An
    /// entry dropped for a held shard lock is answered as not kept, and not
    /// counted as offered.
    pub(crate) fn try_insert_with_priority(
        &self,
        key: K,
        value: V,
        priority: Priority,
    ) -> C::Answer {
        let weight = self.weighter.weight(&key, &value);
        let (h, shard) = self.locate(&key);
        let kept = if weight > self.max_entry_weight() {
            false
        } else if self.is_large(weight) {
            match self.insert_large(h, key, value, weight, priority, false, |_| false) {
                Admission::Kept => true,
                Admission::Refused => false,
                Admission::LockTaken | Admission::Stays => return C::answer(false),
            }
        } else {
            let Some(mut write) = self.try_lock(shard) else {
                return C::answer(false);
            };
            let mut evicted = Evicted::new();
            let node = write.insert_entry::<C>(h, key, value, weight, priority, &mut evicted);
            self.release_insert(shard, write, evicted, node)
        };
        self.count(weight, kept)
    }

    /// Inserts the value `merge` derives from what `key` holds now, read and
    /// replaced under one hold of the shard's lock, so a concurrent writer of
    /// the key cannot slip between the two. `merge` returning `None` leaves
    /// the entry as it is; a derived value heavier than a shard is refused,
    /// as by [`Self::insert_with_priority`].
    #[expect(
        clippy::significant_drop_tightening,
        reason = "`release_insert` takes the shard's lock and drops it, which the lint does not follow"
    )]
    pub(crate) fn insert_merged(&self, key: K, merge: impl FnOnce(Option<&V>) -> Option<V>) {
        let (h, shard) = self.locate(&key);
        let mut write = self.lock(shard);
        let held = write.find(h, &key).map(|link| write.value(link));
        let Some(value) = merge(held) else {
            // Released as a write is: a take-back may have passed over the
            // shard while it was held here.
            self.release(shard, write, Evicted::new());
            return;
        };
        let weight = self.weighter.weight(&key, &value);
        let mut evicted = Evicted::new();
        let node = write.insert_entry::<C>(h, key, value, weight, Priority::Normal, &mut evicted);
        let kept = self.release_insert(shard, write, evicted, node);
        self.count(weight, kept);
    }

    /// Removes `key` if present.
    pub(crate) fn remove(&self, key: &K) {
        let (h, shard) = self.locate(key);
        let mut evicted = Evicted::new();
        let mut write = self.lock(shard);
        if let Some(link) = write.find(h, key) {
            write.remove_entry(link, &mut evicted);
        }
        self.release(shard, write, evicted);
    }

    /// Total resident weight: every shard's own, as of its last writer, and
    /// the large entries'.
    pub(crate) fn weight(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.0.resident.load(Ordering::Relaxed))
            .sum::<u64>()
            + self.large_resident.load(Ordering::Relaxed)
    }

    /// Total cache capacity: the value passed to [`Self::with_weighter`], or
    /// to the latest [`Self::set_capacity`].
    pub(crate) fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Relaxed)
    }

    /// Removes every entry whose key `doomed` picks and returns the weight
    /// they held. Walks every shard under its lock: for a sweep, not the hot
    /// path.
    #[cfg(feature = "std")]
    pub(crate) fn remove_where(&self, mut doomed: impl FnMut(&K) -> bool) -> u64 {
        let mut removed = 0;
        for shard in &self.shards {
            let mut evicted = Evicted::new();
            let mut write = self.lock(&shard.0);
            let links: Vec<u32> = write
                .links()
                .filter(|&link| doomed(write.key(link)))
                .collect();
            for link in links {
                removed += write.weight(link);
                write.remove_entry(link, &mut evicted);
            }
            self.release(&shard.0, write, evicted);
        }
        removed
    }

    /// Number of resident entries across all shards, as of each shard's last
    /// writer.
    pub(crate) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.0.len.load(Ordering::Relaxed))
            .sum()
    }

    /// Sets how many keys the cache remembers having refused or evicted, all
    /// shards together, to exactly `ghosts`: below the least a cache built
    /// by [`Self::with_weighter`] keeps, for one whose memory is counted to
    /// the byte.
    pub(crate) fn set_ghosts(&self, ghosts: usize) {
        let each = ghosts / self.shards.len();
        for shard in &self.shards {
            shard.0.table.lock().policy_mut().ghost_capacity = each;
        }
    }

    /// Keys the cache remembers having refused or evicted now.
    pub(crate) fn ghosts(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.0.table.lock().policy().ghost.len())
            .sum()
    }

    /// One shard's capacity and resident weight, read under its lock.
    #[cfg(test)]
    fn shard_state(&self, shard: usize) -> Option<(u64, u64)> {
        let write = self.shards.get(shard)?.0.table.lock();
        let state = (write.policy().capacity, write.policy().resident_bytes());
        drop(write);
        Some(state)
    }

    /// Nodes in one shard's two queues, stale ones included.
    #[cfg(test)]
    fn queued_nodes(&self, shard: usize) -> Option<usize> {
        let write = self.shards.get(shard)?.0.table.lock();
        let queued = write.policy().small.len() + write.policy().main.len();
        drop(write);
        Some(queued)
    }

    /// One shard's running tallies of the small and main queues, then the
    /// same two summed over the entries it holds.
    #[cfg(test)]
    fn queue_tallies(&self, shard: usize) -> Option<[u64; 4]> {
        let write = self.shards.get(shard)?.0.table.lock();
        let (mut small, mut main) = (0, 0);
        for link in write.links() {
            match write.queue(link) {
                Queue::Main => main += write.weight(link),
                Queue::Small => small += write.weight(link),
                Queue::Large => {}
            }
        }
        let tallies = [
            write.policy().small_bytes,
            write.policy().main_bytes,
            small,
            main,
        ];
        drop(write);
        Some(tallies)
    }
}

impl<K, V, W, S> ShardedCache<K, V, W, S>
where
    K: Eq + Hash,
    V: Clone,
    W: Weighter<K, V>,
    S: BuildHasher,
{
    /// [`Self::with_census`] for a cache that counts nothing.
    pub(crate) fn with_weighter(
        capacity: u64,
        shard_count_hint: usize,
        est_items: usize,
        weighter: W,
        hasher: S,
    ) -> Self {
        Self::with_census(capacity, shard_count_hint, est_items, weighter, hasher)
    }
}

#[cfg(feature = "metrics")]
impl<K, V, W, S> ShardedCache<K, V, W, S, census::Tally>
where
    K: Eq + Hash,
    V: Clone,
    W: Weighter<K, V>,
    S: BuildHasher,
{
    /// What the cache did with the entries offered to it so far, and what
    /// each shard holds now, as of its last writer.
    pub(crate) fn census(&self) -> census::AdmissionCensus {
        let shards = self
            .shards
            .iter()
            .map(|shard| shard.0.resident.load(Ordering::Relaxed))
            .collect();
        self.census.census(
            self.shard_capacity(),
            self.large_resident.load(Ordering::Relaxed),
            shards,
        )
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
