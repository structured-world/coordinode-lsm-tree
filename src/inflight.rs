// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Coordination of concurrent cold loads of the same cached object.
//!
//! Readers that miss the cache for one block (or blob) at the same time would
//! each read, verify and decode the same bytes. A miss here claims the load:
//! the first claimant leads and does the work, the others wait for it and
//! take its result, so the physical work happens once.
//!
//! Only a miss reaches this registry: a cache hit never touches it. A load is
//! joined only by a request with the same identity (role, extent, codec), and
//! the registry is bounded: when it is full, or when an incompatible load of
//! the same key is in flight, the request loads on its own as if the registry
//! did not exist. A leader that fails or unwinds abandons its ticket, and its
//! waiters then load on their own and meet the real outcome themselves, so an
//! error is never cached and never handed to a reader that did not cause it.
//!
//! A leader that read several objects at once decodes them one after another.
//! What it has yet to decode it offers to the requests waiting for it: one of
//! them takes the lead with the bytes, decodes them and publishes for all, so
//! waiters work beside the leader instead of sitting out its whole batch.
//!
//! Waiting blocks the thread. A load served from the page cache settles in
//! microseconds, less than parking and waking a thread costs, so a waiter
//! first spins and yields for about that long; only a slower load parks it,
//! on a condition variable under `std` (`no_std` keeps spinning). No lock of
//! this registry or of the cache is held while a load runs or while a waiter
//! waits.
//!
//! A ticket nobody else holds once its load closes is kept for the next load
//! of its shard, so an uncontended miss allocates nothing here.

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::cell::UnsafeCell;
use core::hash::{BuildHasher, Hash};
use core::sync::atomic::{AtomicBool, Ordering};

#[cfg(feature = "std")]
type Mutex<T> = parking_lot::Mutex<T>;
// no-std: a spin mutex; the waiter below spins on it instead of parking.
#[cfg(not(feature = "std"))]
type Mutex<T> = spin::Mutex<T>;

/// Rounds of exponentially longer spinning a waiter does before yielding:
/// 1023 spin hints in all, a few microseconds.
const SPIN_ROUNDS: u32 = 10;
/// Times a waiter yields its core, once spinning is over, before parking.
#[cfg(feature = "std")]
const YIELD_ROUNDS: u32 = 8;
/// Tickets one shard keeps for reuse.
const SPARE_TICKETS: usize = 4;

/// One load in flight: what it loads (its identity) and how it ended.
///
/// Its lead settles it once: it writes `value` (`None` for a load that failed
/// or unwound, whose waiters then load on their own) and only then sets
/// `is_settled`. A reader looks at `value` only after seeing `is_settled`
/// set, and `value` is written again only through `&mut`, once nothing else
/// holds the ticket, so the waiters of a load read its value at once, without
/// taking turns on a lock.
struct Ticket<V, I> {
    identity: I,
    value: UnsafeCell<Option<V>>,
    is_settled: AtomicBool,
    /// Whether `offer` holds something, so a waiter looks without the lock.
    is_offered: AtomicBool,
    /// What the load read and has yet to decode, while its lead offers it to
    /// the waiters: whoever takes it out holds the lead (see [`Lead::offer`]).
    offer: Mutex<Option<crate::Slice>>,
    /// Waiters that spun out and park on the ticket's address; the lead
    /// wakes them, all at once, only if any did.
    #[cfg(feature = "std")]
    parked: core::sync::atomic::AtomicU32,
}

// SAFETY: `value` is written once, before `is_settled` is set with release
// ordering, and read only after `is_settled` is seen set with acquire
// ordering; every other write takes `&mut self`. Sharing a ticket shares `&V`
// between threads (`V: Sync`) and hands them clones of it (`V: Send`).
unsafe impl<V: Send + Sync, I: Sync> Sync for Ticket<V, I> {}

impl<V, I> Ticket<V, I> {
    fn new(identity: I) -> Self {
        Self {
            identity,
            value: UnsafeCell::new(None),
            is_settled: AtomicBool::new(false),
            is_offered: AtomicBool::new(false),
            offer: Mutex::new(None),
            #[cfg(feature = "std")]
            parked: core::sync::atomic::AtomicU32::new(0),
        }
    }

    /// Offers `bytes`, what the load read, to its waiters and wakes them.
    fn put_offer(&self, bytes: crate::Slice) {
        let mut offer = self.offer.lock();
        *offer = Some(bytes);
        // Under the lock, as taking it is, so the mark says what is there.
        self.is_offered.store(true, Ordering::SeqCst);
        drop(offer);
        self.wake_parked();
    }

    /// Takes what is offered; whoever gets it leads the load from here on.
    fn take_offer(&self) -> Option<crate::Slice> {
        if !self.is_offered.load(Ordering::Acquire) {
            return None;
        }
        let mut offer = self.offer.lock();
        let bytes = offer.take();
        // Under the lock, so it never clears the mark of a later offer.
        self.is_offered.store(false, Ordering::SeqCst);
        drop(offer);
        bytes
    }

    /// Wakes the waiters parked on the ticket, if any did. Called after a
    /// sequentially consistent store of what they wait for: a waiter counts
    /// itself parked, then checks for it under the parking lot's queue lock
    /// before it sleeps, so either it sees the store and never sleeps, or this
    /// sees it counted and wakes it, the queue lock ordering the wake after
    /// its check.
    fn wake_parked(&self) {
        #[cfg(feature = "std")]
        if self.parked.load(Ordering::SeqCst) > 0 {
            // SAFETY: the key is this ticket's address, which only its own
            // waiters park on.
            unsafe {
                parking_lot_core::unpark_all(
                    self.park_key(),
                    parking_lot_core::DEFAULT_UNPARK_TOKEN,
                );
            }
        }
    }

    /// The address the ticket's waiters park on: stable while it is shared,
    /// since it lives behind the `Arc` they all hold.
    #[cfg(feature = "std")]
    fn park_key(&self) -> usize {
        core::ptr::from_ref(self).addr()
    }

    /// Settles the load with `value`, `None` when it failed.
    ///
    /// # Safety
    ///
    /// Called at most once while the ticket is shared: by its lead, which
    /// settles it exactly once.
    unsafe fn settle(&self, value: Option<V>) {
        // SAFETY: the lead is the one writer, and no reader looks at the
        // value before `is_settled` is set below.
        unsafe {
            *self.value.get() = value;
        }
        self.is_settled.store(true, Ordering::SeqCst);
        self.wake_parked();
    }

    /// The settled outcome, or `None` while the load runs.
    fn outcome(&self) -> Option<&Option<V>> {
        if self.is_settled.load(Ordering::Acquire) {
            // SAFETY: `is_settled` is set after the value was written, and the
            // value is not written again while the ticket is shared.
            Some(unsafe { &*self.value.get() })
        } else {
            None
        }
    }

    /// Readies a ticket nobody else holds for another load, returning the
    /// value of its last one for the caller to drop.
    fn reset(&mut self, identity: I) -> Option<V> {
        self.identity = identity;
        *self.is_settled.get_mut() = false;
        debug_assert!(
            !*self.is_offered.get_mut(),
            "an offer is taken before its load closes"
        );
        #[cfg(feature = "std")]
        {
            *self.parked.get_mut() = 0;
        }
        self.value.get_mut().take()
    }
}

impl<V: Clone, I> Ticket<V, I> {
    /// Waits for the leader, returning its value, or `None` when it gave up.
    fn wait(&self) -> Option<V> {
        self.wait_until(|ticket| ticket.is_settled.load(Ordering::SeqCst));
        self.try_take()
    }

    /// Waits until `ready` holds, which only a settled or an offered load
    /// makes true.
    fn wait_until(&self, ready: impl Fn(&Self) -> bool) {
        let mut round = 0;
        loop {
            if ready(self) {
                return;
            }
            // `round` stops counting at its last stage, so it stays at most
            // `SPIN_ROUNDS + YIELD_ROUNDS`.
            if round < SPIN_ROUNDS {
                for _ in 0..1_u32 << round {
                    core::hint::spin_loop();
                }
                round += 1;
            } else {
                #[cfg(feature = "std")]
                {
                    if round >= SPIN_ROUNDS + YIELD_ROUNDS {
                        return self.park(ready);
                    }
                    std::thread::yield_now();
                    round += 1;
                }
                // no-std: nothing to park on; keep spinning.
                #[cfg(not(feature = "std"))]
                core::hint::spin_loop();
            }
        }
    }

    /// Sleeps until `ready` holds.
    #[cfg(feature = "std")]
    fn park(&self, ready: impl Fn(&Self) -> bool) {
        self.parked.fetch_add(1, Ordering::SeqCst);
        while !ready(self) {
            // SAFETY: the key is this ticket's address, which only its own
            // waiters park on, and the callbacks neither panic nor call into
            // the parking lot. A wake that finds nothing ready (a spurious
            // one, or an offer somebody else took) parks again.
            unsafe {
                parking_lot_core::park(
                    self.park_key(),
                    || !ready(self),
                    || {},
                    |_, _| {},
                    parking_lot_core::DEFAULT_PARK_TOKEN,
                    None,
                );
            }
        }
    }

    /// The leader's value if it has published one, without waiting.
    fn try_take(&self) -> Option<V> {
        self.outcome().and_then(Option::clone)
    }
}

#[cfg(feature = "std")]
std::thread_local! {
    /// Loads the calling thread leads for a batched read. Such a read
    /// publishes them only once its driver handles their completions, and the
    /// driver runs other loads on the same thread meanwhile: were one of those
    /// to wait on a load another driver leads while that driver waits on one
    /// of ours, neither would ever publish. So a thread holding a batched lead
    /// never waits.
    static BATCH_LEADS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// Whether the calling thread may wait on another request's load: it holds
/// no lead of a batched read.
#[must_use]
pub(crate) fn may_wait() -> bool {
    #[cfg(feature = "std")]
    {
        BATCH_LEADS.with(core::cell::Cell::get) == 0
    }
    // no-std: no thread-local state; batched reads take no leads there.
    #[cfg(not(feature = "std"))]
    {
        true
    }
}

/// Whether a batched read may lead loads on the calling thread: only where
/// the thread's held leads are counted, so its other loads stop waiting.
#[must_use]
pub(crate) const fn batches_may_lead() -> bool {
    cfg!(feature = "std")
}

/// Counts one batched lead on the calling thread for as long as it lives.
///
/// Created only by a read the blocking driver runs, which takes the lead,
/// publishes or drops it and runs its other loads all on the one thread it
/// drives on; a read a caller resumes on other threads takes no lead. The
/// token is `Send` only because the read state that may hold one is, and a
/// resumable read crosses threads; debug builds check it is dropped on the
/// thread whose count it holds.
pub(crate) struct BatchToken {
    /// The thread whose count the token holds. Its id, never its counter's
    /// address: a thread that has exited can leave that address to the next.
    #[cfg(all(feature = "std", debug_assertions))]
    thread: std::thread::ThreadId,
}

impl BatchToken {
    /// Counts a batched lead on the calling thread.
    #[must_use]
    pub(crate) fn new() -> Self {
        #[cfg(feature = "std")]
        BATCH_LEADS.with(|count| count.set(count.get() + 1));
        Self {
            #[cfg(all(feature = "std", debug_assertions))]
            thread: std::thread::current().id(),
        }
    }
}

impl Default for BatchToken {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for BatchToken {
    fn drop(&mut self) {
        // Every token counted one on the thread that creates it and is
        // dropped there (only the blocking driver creates one, and it drives
        // on one thread), so the count is at least one here.
        #[cfg(all(feature = "std", debug_assertions))]
        debug_assert_eq!(
            self.thread,
            std::thread::current().id(),
            "a batched lead was dropped off the thread that took it"
        );
        #[cfg(feature = "std")]
        BATCH_LEADS.with(|count| count.set(count.get() - 1));
    }
}

/// 64-byte-aligned so neighbouring shard locks do not share a cache line.
#[repr(align(64))]
struct Padded<T>(T);

/// What one shard holds: the tickets of its keys' loads in flight, and
/// settled tickets nobody holds any more, kept for reuse.
struct ShardState<K, V, I, S> {
    loads: hashbrown::HashMap<K, Arc<Ticket<V, I>>, S>,
    spare: Vec<Arc<Ticket<V, I>>>,
}

/// One shard of the registry: its loads, and how long the physical loads of
/// its keys take.
struct Shard<K, V, I, S> {
    state: Mutex<ShardState<K, V, I, S>>,
    /// Smoothed duration of the shard's sampled physical loads, in
    /// nanoseconds; zero until one is sampled.
    load_nanos: portable_atomic::AtomicU64,
}

/// The threshold that coordinates no miss: [`Duration::MAX`], and anything
/// past `u64::MAX` nanoseconds (five centuries).
///
/// [`Duration::MAX`]: core::time::Duration::MAX
const NEVER: u64 = u64::MAX;

/// One in this many physical loads of a thread is timed, on average.
#[cfg(feature = "std")]
const LOAD_SAMPLE_EVERY: u32 = 16;

#[cfg(feature = "std")]
std::thread_local! {
    /// The calling thread's sampling generator (xorshift32, never zero). The
    /// loads it times follow no period, so a thread that serves several
    /// caches or keys in a fixed rotation still times loads of each, where
    /// timing every n-th load would time only the one on that slot.
    static LOAD_SAMPLER: core::cell::Cell<u32> = const { core::cell::Cell::new(0x9E37_79B9) };
}

#[cfg(all(test, feature = "std"))]
std::thread_local! {
    /// Whether the calling thread times every load (`Some(true)`), none
    /// (`Some(false)`), or samples them (`None`), for tests.
    static SAMPLING_OVERRIDE: core::cell::Cell<Option<bool>> = const { core::cell::Cell::new(None) };
}

/// Makes the calling thread time every load (`Some(true)`), none
/// (`Some(false)`), or sample them again (`None`), for tests.
#[cfg(all(test, feature = "std"))]
pub(crate) fn override_load_sampling_on_this_thread(sample: Option<bool>) {
    SAMPLING_OVERRIDE.with(|cell| cell.set(sample));
}

/// The timing of one physical load, when it is one of the sampled ones.
#[derive(Clone, Copy)]
pub(crate) struct LoadTimer {
    // no-std: no clock to read; loads are not timed and the estimates stay
    // at zero.
    #[cfg(feature = "std")]
    started: Option<std::time::Instant>,
}

impl LoadTimer {
    /// Starts timing a physical load about to run on the calling thread, if
    /// it is one of the sampled ones.
    #[must_use]
    pub(crate) fn start() -> Self {
        #[cfg(feature = "std")]
        {
            #[cfg(test)]
            if let Some(sampled) = SAMPLING_OVERRIDE.with(core::cell::Cell::get) {
                return Self {
                    started: sampled.then(std::time::Instant::now),
                };
            }
            let sampled = LOAD_SAMPLER.with(|state| {
                let mut x = state.get();
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                state.set(x);
                x < u32::MAX / LOAD_SAMPLE_EVERY
            });
            Self {
                started: sampled.then(std::time::Instant::now),
            }
        }
        #[cfg(not(feature = "std"))]
        Self {}
    }
}

/// The loads in flight, sharded by key hash and bounded per shard.
///
/// A miss coordinates through the registry only while the physical loads of
/// its shard take at least the coalescing threshold: a load quicker than
/// that costs less than waiting for another reader's, and the miss then
/// loads alone without taking any lock here.
pub(crate) struct InflightLoads<K, V, I, S> {
    shards: Vec<Padded<Shard<K, V, I, S>>>,
    shard_mask: u64,
    hasher: S,
    /// Most loads one shard coordinates at once; past it a request loads
    /// alone, so a burst of distinct cold keys cannot grow the registry
    /// without bound.
    per_shard_limit: usize,
    /// The load duration, in nanoseconds, from which misses coordinate;
    /// zero coordinates every miss, and [`NEVER`] none.
    coalesce_after_nanos: u64,
}

/// What a cache miss does about its load.
pub(crate) enum Claim<'a, K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    /// No load of this object is in flight: this request does it and must
    /// [`Lead::publish`] the result (dropping the lead abandons it).
    Lead(Lead<'a, K, V, I, S>),
    /// A compatible load is in flight: [`Join::wait`] for it.
    Join(Join<V, I>),
    /// Load alone: an incompatible load of the key is in flight, or the
    /// registry is full.
    Alone,
}

/// The leader's hold on a load. Settles the ticket exactly once: by
/// [`Self::publish`], or as abandoned when dropped without it, which covers
/// every error return and an unwind.
///
/// Borrows the registry rather than sharing ownership of it: every reader on
/// every core leads loads, and a reference count on the registry would be one
/// cache line they all write.
pub(crate) struct Lead<'a, K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    loads: &'a InflightLoads<K, V, I, S>,
    key: K,
    /// Present until the lead finishes, publishing or dropped.
    ticket: Option<Arc<Ticket<V, I>>>,
}

/// A waiter's hold on a load another request leads. Held, it keeps the value
/// the load publishes whether or not a cache does.
pub(crate) struct Join<V, I>(Arc<Ticket<V, I>>);

impl<V, I> Clone for Join<V, I> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<V: Clone, I> Join<V, I> {
    /// Blocks until the leader settles, returning its value, or `None` when
    /// it failed and this request has to load on its own.
    pub(crate) fn wait(self) -> Option<V> {
        self.0.wait()
    }

    /// The leader's value if it has published one, without waiting: `None`
    /// while it is still loading or after it failed. For a reader that must
    /// not block (one holding leads of its own others may wait on), which
    /// then loads on its own instead. A join is taken from the registry,
    /// which a lead leaves before it settles, so the value is there only when
    /// the lead published between that claim and this call.
    pub(crate) fn try_take(&self) -> Option<V> {
        self.0.try_take()
    }

    /// Whether the load has ended, with a value or without one.
    pub(crate) fn is_settled(&self) -> bool {
        self.0.is_settled.load(Ordering::Acquire)
    }

    /// Whether what the load read is offered now.
    pub(crate) fn is_offered(&self) -> bool {
        self.0.is_offered.load(Ordering::Acquire)
    }

    /// Blocks until the load has ended or what it read is offered. Another
    /// waiter may take the offer first, so the caller looks again.
    pub(crate) fn wait_for_offer(&self) {
        self.0.wait_until(|ticket| {
            ticket.is_settled.load(Ordering::SeqCst) || ticket.is_offered.load(Ordering::SeqCst)
        });
    }
}

/// The lead of a load and what the load read, still to be decoded.
pub(crate) type LedBytes<'a, K, V, I, S> = (Lead<'a, K, V, I, S>, crate::Slice);

/// What a lead read, offered to the requests waiting on its load for one of
/// them to decode (see [`Lead::offer`]). Dropped, it takes the offer back and
/// abandons the load, unless a waiter has it by then.
pub(crate) struct Offer<'a, K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    loads: &'a InflightLoads<K, V, I, S>,
    key: K,
    /// Present until the offer is taken back.
    ticket: Option<Arc<Ticket<V, I>>>,
}

impl<'a, K, V, I, S> Offer<'a, K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    /// Takes the offer back: the lead and what it read, or, when a waiter has
    /// taken it, a hold on the load that waiter now leads.
    pub(crate) fn take_back(mut self) -> Result<LedBytes<'a, K, V, I, S>, Join<V, I>> {
        let Some(ticket) = self.ticket.take() else {
            unreachable!("an offer holds its ticket until it is taken back or dropped");
        };
        self.loads.lead_offered(self.key.clone(), Join(ticket))
    }
}

impl<K, V, I, S> Drop for Offer<'_, K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            // The lead got back is dropped here, which abandons the load.
            drop(self.loads.lead_offered(self.key.clone(), Join(ticket)));
        }
    }
}

impl<K, V, I, S> Lead<'_, K, V, I, S>
where
    K: Eq + Hash + Clone,
    V: Clone,
    S: BuildHasher,
{
    /// Hands `value` to every waiter and closes the load. Publish only a
    /// value already made visible where a later request looks first (the
    /// cache), or a value no later request needs: once closed, a new miss of
    /// the key leads a load of its own.
    pub(crate) fn publish(self, value: V) {
        self.publish_with(|| value);
    }

    /// As [`Self::publish`], building the value only when a request waits
    /// for it.
    pub(crate) fn publish_with(mut self, value: impl FnOnce() -> V) {
        self.finish(Some(value));
    }

    /// Whether any request is waiting for this load now. Only the registry
    /// and this lead hold the ticket otherwise. A request that joins after the
    /// answer and before the load closes finds no value and loads on its own,
    /// so `false` lets a leader skip building a value nobody would take.
    pub(crate) fn has_waiters(&self) -> bool {
        self.ticket
            .as_ref()
            .is_some_and(|ticket| Arc::strong_count(ticket) > 2)
    }
}

impl<K, V, I, S> Drop for Lead<'_, K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    fn drop(&mut self) {
        // Not published: the load failed or unwound. Waiters load on their
        // own, so none is left waiting and no error is remembered.
        self.finish(None::<fn() -> V>);
    }
}

impl<'a, K, V, I, S> Lead<'a, K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    /// Offers `bytes`, what this load read and has yet to decode, to the
    /// requests waiting on it: a lead with other loads to finish first has
    /// one of them decode this one meanwhile. The one that takes the offer
    /// leads the load; the offer handed back takes it back if none has.
    pub(crate) fn offer(mut self, bytes: crate::Slice) -> Offer<'a, K, V, I, S> {
        Offer {
            loads: self.loads,
            key: self.key.clone(),
            ticket: self.ticket.take().inspect(|ticket| ticket.put_offer(bytes)),
        }
    }

    /// Closes the load and settles it with the value `value` builds (`None`
    /// when it failed) for the requests waiting on it; a no-op once done.
    fn finish(&mut self, value: Option<impl FnOnce() -> V>) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        if let Some(ticket) = self.loads.close(&self.key, ticket) {
            // SAFETY: the ticket was taken out of the lead above, so this is
            // its one settling.
            unsafe { ticket.settle(value.map(|build| build())) };
        }
    }
}

impl<K, V, I, S> InflightLoads<K, V, I, S>
where
    K: Eq + Hash + Clone,
    V: Clone,
    I: PartialEq,
    S: BuildHasher + Clone,
{
    /// A registry of `shards` shards (rounded up to a power of two, at most
    /// 256) coordinating up to `per_shard_limit` loads each, once their
    /// physical loads take `coalesce_after` (see [`Self::set_coalesce_after`]).
    pub(crate) fn new(
        shards: usize,
        per_shard_limit: usize,
        coalesce_after: core::time::Duration,
        hasher: S,
    ) -> Self {
        let count = shards.next_power_of_two().clamp(1, 256);
        let mut list = Vec::with_capacity(count);
        for _ in 0..count {
            list.push(Padded(Shard {
                state: Mutex::new(ShardState {
                    loads: hashbrown::HashMap::with_hasher(hasher.clone()),
                    spare: Vec::with_capacity(SPARE_TICKETS),
                }),
                load_nanos: portable_atomic::AtomicU64::new(0),
            }));
        }
        let mut loads = Self {
            shards: list,
            shard_mask: count as u64 - 1,
            hasher,
            per_shard_limit,
            coalesce_after_nanos: 0,
        };
        loads.set_coalesce_after(coalesce_after);
        loads
    }

    /// Claims the load of `key` for a request of `identity`. The caller has
    /// just missed the cache; a leader checks it once more before loading,
    /// since a load that closed between that miss and this claim has already
    /// put its result there. While the key's shard loads quicker than the
    /// coalescing threshold, the request loads alone without a lock taken.
    #[inline]
    pub(crate) fn claim(&self, key: K, identity: I) -> Claim<'_, K, V, I, S> {
        self.claim_as(key, identity, false)
    }

    /// As [`Self::claim`], coordinating whatever the key's shard has
    /// measured when `coordinated` says so: for an object loaded as part of
    /// one whose load is coordinated already, such as a page of a row group
    /// whose directory load is, whose own loads may never have been timed.
    /// A threshold no load reaches still coordinates nothing.
    #[inline]
    pub(crate) fn claim_as(&self, key: K, identity: I, coordinated: bool) -> Claim<'_, K, V, I, S> {
        let shard = self.shard(&key);
        let coalesces = if coordinated {
            self.coalesce_after_nanos != NEVER
        } else {
            self.coalesces(shard)
        };
        if !coalesces {
            return Claim::Alone;
        }
        self.claim_in(shard, key, identity)
    }

    /// Claims the load of `key` in `shard`, its shard, where loads are
    /// coordinated.
    // Out of line, so a miss that loads alone pays the check before it and no
    // more.
    #[inline(never)]
    fn claim_in(&self, shard: &Shard<K, V, I, S>, key: K, identity: I) -> Claim<'_, K, V, I, S> {
        let mut shard = shard.state.lock();
        let ShardState { loads, spare } = &mut *shard;
        let in_flight = loads.len();
        // Looked up once, for the load there and for the place of a new one.
        let place = match loads.entry(key.clone()) {
            hashbrown::hash_map::Entry::Occupied(load) => {
                return if load.get().identity == identity {
                    Claim::Join(Join(Arc::clone(load.get())))
                } else {
                    Claim::Alone
                };
            }
            hashbrown::hash_map::Entry::Vacant(place) => place,
        };
        if in_flight >= self.per_shard_limit {
            return Claim::Alone;
        }
        // A spare ticket is held by nothing but the shard (and holds no value:
        // the close that kept it took it), so it is reset in place rather
        // than allocated anew.
        let ticket = match spare.pop() {
            Some(mut spare) => match Arc::get_mut(&mut spare) {
                Some(unshared) => {
                    let previous = unshared.reset(identity);
                    debug_assert!(previous.is_none(), "a spare ticket holds no value");
                    spare
                }
                None => Arc::new(Ticket::new(identity)),
            },
            None => Arc::new(Ticket::new(identity)),
        };
        place.insert(Arc::clone(&ticket));
        drop(shard);
        Claim::Lead(Lead {
            loads: self,
            key,
            ticket: Some(ticket),
        })
    }

    /// How many loads are in flight, for tests.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.0.state.lock().loads.len())
            .sum()
    }

    /// How many requests wait on loads in flight, for tests.
    #[cfg(test)]
    pub(crate) fn waiters(&self) -> usize {
        // A ticket in the registry is held by the registry and by its lead,
        // which closes it before letting go; every other holder waits.
        self.shards
            .iter()
            .flat_map(|shard| {
                shard
                    .0
                    .state
                    .lock()
                    .loads
                    .values()
                    .map(|ticket| Arc::strong_count(ticket) - 2)
                    .collect::<Vec<_>>()
            })
            .sum()
    }
}

impl<K, V, I, S> InflightLoads<K, V, I, S>
where
    K: Eq + Hash + Clone,
    S: BuildHasher,
{
    /// Sets the duration a physical load must take for misses to coordinate:
    /// zero coordinates every miss; one longer than any load is ever measured
    /// to take, none. Without a clock (`no_std`) loads are never measured, so
    /// only zero coordinates there.
    pub(crate) fn set_coalesce_after(&mut self, coalesce_after: core::time::Duration) {
        self.coalesce_after_nanos = u64::try_from(coalesce_after.as_nanos()).unwrap_or(NEVER);
    }

    /// The duration a physical load must take for misses to coordinate;
    /// [`Duration::MAX`] when none does.
    ///
    /// [`Duration::MAX`]: core::time::Duration::MAX
    pub(crate) fn coalesce_after(&self) -> core::time::Duration {
        if self.coalesce_after_nanos == NEVER {
            core::time::Duration::MAX
        } else {
            core::time::Duration::from_nanos(self.coalesce_after_nanos)
        }
    }

    /// Whether misses of `shard` coordinate: its loads take at least the
    /// threshold.
    fn coalesces(&self, shard: &Shard<K, V, I, S>) -> bool {
        self.coalesce_after_nanos != NEVER
            && shard.load_nanos.load(Ordering::Relaxed) >= self.coalesce_after_nanos
    }

    /// Folds the physical load of `key` that `timer` timed, if it is a
    /// sampled one, into its shard's estimate.
    pub(crate) fn record_load(&self, key: &K, timer: LoadTimer) {
        #[cfg(feature = "std")]
        if let Some(started) = timer.started {
            // A load past `u64::MAX` nanoseconds (five centuries) is simply
            // slow.
            let sample = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.fold_sample(key, sample);
        }
        #[cfg(not(feature = "std"))]
        let _ = (key, timer);
    }

    /// Folds a wait of a batched read that `timer` timed, if it is a sampled
    /// one, into the estimate of every shard, as what each of its `reads`
    /// took: the wait's length shared among the reads it handed back. A
    /// batch's reads carry no key between them a sample could be told apart
    /// by, and how long storage takes is not a property of any one key.
    pub(crate) fn record_batch_wait(&self, timer: LoadTimer, reads: usize) {
        self.fold_batch(timer, reads, false);
    }

    /// As [`Self::record_batch_wait`], for a look at what is back that waits
    /// for nothing. It sees what a read the page cache held took, and only the
    /// tail of one that was in flight before it: the least its reads took, so
    /// it raises an estimate and never lowers one.
    pub(crate) fn record_batch_poll(&self, timer: LoadTimer, reads: usize) {
        self.fold_batch(timer, reads, true);
    }

    /// Folds what `timer` timed over `reads` reads into every shard's
    /// estimate, or, when it is the least they took, into those below it.
    fn fold_batch(&self, timer: LoadTimer, reads: usize, at_least: bool) {
        #[cfg(feature = "std")]
        if let Some(started) = timer.started
            && reads > 0
        {
            let per_read = started.elapsed().as_nanos() / reads as u128;
            // A read past `u64::MAX` nanoseconds (five centuries) is simply
            // slow.
            let sample = u64::try_from(per_read).unwrap_or(u64::MAX);
            for shard in &self.shards {
                let estimate = &shard.0.load_nanos;
                let old = estimate.load(Ordering::Relaxed);
                if at_least && sample <= old {
                    continue;
                }
                estimate.store(old - old / 8 + sample / 8, Ordering::Relaxed);
            }
        }
        #[cfg(not(feature = "std"))]
        let _ = (timer, reads, at_least);
    }

    /// Folds a read of the objects `keys` names that `timer` timed, if it is
    /// a sampled one, into the estimate of each one's shard, as what each
    /// took: the read's length shared among them, since they were asked for
    /// together.
    pub(crate) fn record_loads(&self, keys: impl Iterator<Item = K> + Clone, timer: LoadTimer) {
        #[cfg(feature = "std")]
        if let Some(started) = timer.started {
            // Counted only for a sampled read, so the others pay nothing.
            let count = keys.clone().count();
            if count == 0 {
                return;
            }
            let per_load = started.elapsed().as_nanos() / count as u128;
            // A load past `u64::MAX` nanoseconds (five centuries) is simply
            // slow.
            let sample = u64::try_from(per_load).unwrap_or(u64::MAX);
            for key in keys {
                self.fold_sample(&key, sample);
            }
        }
        #[cfg(not(feature = "std"))]
        let _ = (keys, timer);
    }

    /// Whether a load of `key` is in flight now, coordinated here. A load
    /// of a shard that does not coordinate is never registered.
    #[cfg(feature = "zstd")]
    pub(crate) fn in_flight(&self, key: &K) -> bool {
        let shard = self.shard(key);
        self.coalesces(shard) && shard.state.lock().loads.contains_key(key)
    }

    /// Moves the estimate of `key`'s shard an eighth of the way to `sample`.
    /// Read and written apart: it is a statistic, and two samples folded at
    /// once lose one of them rather than anything that needs to be exact.
    // no-std: nothing is timed without a clock, so nothing is folded.
    #[cfg(any(test, feature = "std"))]
    fn fold_sample(&self, key: &K, sample: u64) {
        let estimate = &self.shard(key).load_nanos;
        let old = estimate.load(Ordering::Relaxed);
        // Seven eighths of one `u64` and an eighth of another stay within one.
        estimate.store(old - old / 8 + sample / 8, Ordering::Relaxed);
    }

    /// The load-time estimate of `key`'s shard, in nanoseconds: zero until a
    /// load there was timed, as it stays in a build with no clock.
    pub(crate) fn estimate(&self, key: &K) -> u64 {
        self.shard(key).load_nanos.load(Ordering::Relaxed)
    }

    /// The load-time estimates of every shard summed, for tests.
    #[cfg(test)]
    pub(crate) fn estimates_total(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.0.load_nanos.load(Ordering::Relaxed))
            .sum()
    }

    /// Takes what the load `join` waits on, the load of `key`, offers: the
    /// lead of it and what it read, or `join` back when it offers nothing.
    pub(crate) fn lead_offered(
        &self,
        key: K,
        join: Join<V, I>,
    ) -> Result<LedBytes<'_, K, V, I, S>, Join<V, I>> {
        match join.0.take_offer() {
            Some(bytes) => Ok((
                Lead {
                    loads: self,
                    key,
                    ticket: Some(join.0),
                },
                bytes,
            )),
            None => Err(join),
        }
    }

    fn shard(&self, key: &K) -> &Shard<K, V, I, S> {
        let hash = self.hasher.hash_one(key);
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the masked index is at most 255"
        )]
        let index = (((hash >> 32) ^ hash) & self.shard_mask) as usize;
        #[expect(
            clippy::indexing_slicing,
            reason = "the mask keeps the index below the power-of-two shard count"
        )]
        &self.shards[index].0
    }

    /// Removes `ticket` from the registry, unless another load of the key has
    /// taken its place. Returns it when requests wait on it, for the lead to
    /// settle; otherwise nobody can ever see its outcome, so it is not
    /// settled at all, and is kept for reuse.
    fn close(&self, key: &K, mut ticket: Arc<Ticket<V, I>>) -> Option<Arc<Ticket<V, I>>> {
        let mut shard = self.shard(key).state.lock();
        // Looked up once, for the check and the removal.
        if let hashbrown::hash_map::Entry::Occupied(load) = shard.loads.entry(key.clone())
            && Arc::ptr_eq(load.get(), &ticket)
        {
            load.remove();
        }
        // Out of the registry, the ticket gains no new holder, so a ticket
        // only the lead holds now has no waiter and never will.
        if Arc::get_mut(&mut ticket).is_none() {
            return Some(ticket);
        }
        if shard.spare.len() < SPARE_TICKETS {
            shard.spare.push(ticket);
        }
        None
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::expect_used, reason = "test code")]
mod tests;
