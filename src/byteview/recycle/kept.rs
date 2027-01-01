// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! The shards of kept memory, and the bytes dealt out among them.

use super::{DEFAULT_READ_BUFFER_SIZE, HEADER, LARGEST, MIN, STEPS, layout};
use crate::memtable::own_line::OwnLine;
pub(super) use crate::thread_shard::SHARDS;
use alloc::alloc::dealloc;
use core::ptr::null_mut;
use core::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use parking_lot::Mutex;

pub(super) const CLASSES: usize = (LARGEST.ilog2() - MIN.ilog2()) as usize * STEPS + 1;

/// What bytes are dealt out by: of the default limit, with every shard in use,
/// one each.
pub(super) const GRAIN: usize = DEFAULT_READ_BUFFER_SIZE / SHARDS;

/// What a kept allocation holds at its start.
pub(super) struct Kept {
    pub(super) class: usize,
    /// The neighbours in its class, the last given first.
    next: *mut Kept,
    prev: *mut Kept,
    /// The neighbours by the time given back, of all classes.
    older: *mut Kept,
    newer: *mut Kept,
}

/// What one shard keeps.
pub(super) struct Pool {
    pub(super) classes: [*mut Kept; CLASSES],
    pub(super) newest: *mut Kept,
    pub(super) oldest: *mut Kept,
    pub(super) bytes: usize,
    /// The bytes it may keep.
    pub(super) room: usize,
    /// The bytes given back since memory was last asked for: a batch asks for
    /// all of its values before its caller lets go of any.
    back: usize,
    /// The bytes kept that were given back before that: what earlier batches
    /// left, the oldest in the pool.
    earlier: usize,
    /// The bytes asked for since memory was last kept, without those let go of
    /// since: what the batch being read has. A batch asks for all of its values
    /// before any is allocated, so it may be more than the address space.
    asked: u64,
}

// SAFETY: the pointers are to allocations the pool alone owns.
unsafe impl Send for Pool {}

impl Pool {
    pub(super) const fn new() -> Self {
        Self {
            classes: [null_mut(); CLASSES],
            newest: null_mut(),
            oldest: null_mut(),
            bytes: 0,
            room: 0,
            back: 0,
            earlier: 0,
            asked: 0,
        }
    }

    /// Counts an allocation of `class` into the batch being read, and tells
    /// whether it is of its start, which may be kept, or lies past the `most`
    /// that may.
    ///
    /// Told when memory is asked for: the values of a batch lie in the
    /// allocator's heap one above the other in the order they were asked for,
    /// and an allocator gives the free end of a heap back to the system. What
    /// is kept of the start leaves all above it free to go. A value kept of
    /// the end would hold all that lies free below it, many times the room and
    /// in no sum of what is kept, and which values are given back first is the
    /// caller's to choose.
    ///
    /// A value larger than `most` counts as any other: what is read after it
    /// lies above it, until [`Self::let_go`] is told that it is gone.
    pub(super) fn ask(&mut self, class: usize, most: usize) -> bool {
        self.asked += class_bytes(class) as u64;
        self.asked <= most as u64
    }

    /// Counts an allocation of `class` that [`Self::ask`] refused out of the
    /// batch being read: its caller is done with it.
    pub(super) fn let_go(&mut self, class: usize) {
        // It may be of a batch before, of which nothing counts any more, and
        // then counts out bytes of this one. Not told apart: a value kept too
        // high in the heap is the worst of it, as for one read right after
        // [`Self::put`] while the rest of its batch is held.
        self.asked -= self.asked.min(class_bytes(class) as u64);
    }

    /// Takes `kept` out.
    ///
    /// # Safety
    ///
    /// `kept` is in this pool.
    #[expect(clippy::indexing_slicing, reason = "`put` wrote a class it indexed by")]
    pub(super) unsafe fn unlink(&mut self, kept: *mut Kept) {
        // SAFETY: every pointer in the lists is null or to an allocation in
        // the pool, whose start `put` wrote.
        unsafe {
            let Kept {
                class,
                next,
                prev,
                older,
                newer,
            } = kept.read();
            if prev.is_null() {
                self.classes[class] = next;
            } else {
                (*prev).next = next;
            }
            if !next.is_null() {
                (*next).prev = prev;
            }
            if newer.is_null() {
                self.newest = older;
            } else {
                (*newer).older = older;
            }
            if older.is_null() {
                self.oldest = newer;
            } else {
                (*older).newer = newer;
            }
            self.bytes -= class_bytes(class);
        }
    }

    /// The last allocation given back in `class`: the likeliest to be in the
    /// processor's cache still.
    #[expect(clippy::indexing_slicing, reason = "a class is below CLASSES")]
    pub(super) fn take(&mut self, class: usize) -> Option<*mut u8> {
        self.back = 0;
        let kept = self.classes[class];
        if !kept.is_null() {
            // SAFETY: it is in its class's list.
            unsafe { self.unlink(kept) };
        }
        self.earlier = self.bytes;
        (!kept.is_null()).then_some(kept.cast())
    }

    /// Keeps `memory`, of `class`.
    ///
    /// # Safety
    ///
    /// `memory` is an allocation of the class that nothing uses.
    #[expect(clippy::indexing_slicing, reason = "a class is below CLASSES")]
    pub(super) unsafe fn put(&mut self, memory: *mut u8, class: usize) {
        let kept = memory.cast::<Kept>();
        let (next, older) = (self.classes[class], self.newest);
        // SAFETY: the allocation is larger than `Kept` and aligned for a
        // `u64`, at least as strictly as `Kept` asks; the neighbours are in
        // the pool.
        unsafe {
            kept.write(Kept {
                class,
                next,
                prev: null_mut(),
                older,
                newer: null_mut(),
            });
            if !next.is_null() {
                (*next).prev = kept;
            }
            if older.is_null() {
                self.oldest = kept;
            } else {
                (*older).newer = kept;
            }
        }
        self.newest = kept;
        self.classes[class] = kept;
        self.bytes += class_bytes(class);
        self.back += class_bytes(class);
        self.asked = 0;
    }

    /// Takes out what has no room, for [`free_all`]: first what earlier
    /// batches left, the oldest before the rest, as sizes no longer read make
    /// room for those that are; then what the last batch gave back last, most
    /// often the highest in the heap (see [`Self::ask`]).
    pub(super) fn trim(&mut self) -> *mut Kept {
        let mut out = null_mut();
        while self.bytes > self.room {
            let left_earlier = self.earlier > 0;
            let kept = if left_earlier {
                self.oldest
            } else {
                self.newest
            };
            // SAFETY: a pool that keeps bytes has both ends, and once out
            // nothing but this chain refers to it.
            unsafe {
                if left_earlier {
                    self.earlier -= class_bytes((*kept).class);
                }
                self.unlink(kept);
                (*kept).next = out;
            }
            out = kept;
        }
        out
    }
}

/// The bytes an allocation of `class` has for its value, which is what the read
/// buffer counts.
pub(super) const fn class_bytes(class: usize) -> usize {
    let doubling = MIN << (class / STEPS);
    doubling + doubling / STEPS * (class % STEPS)
}

static POOLS: [OwnLine<Mutex<Pool>>; SHARDS] = [const { OwnLine(Mutex::new(Pool::new())) }; SHARDS];

/// The most bytes all shards keep together, at most `isize::MAX`.
static LIMIT: OwnLine<AtomicUsize> = OwnLine(AtomicUsize::new(DEFAULT_READ_BUFFER_SIZE));

/// The bytes of [`LIMIT`] not dealt out: with every pool's room they add up to
/// it. Below zero while [`set_limit`] takes back what a smaller limit has not.
static LEFT: OwnLine<AtomicIsize> = OwnLine(AtomicIsize::new(DEFAULT_READ_BUFFER_SIZE as isize));

/// The most bytes all shards keep together.
pub(super) fn limit() -> usize {
    LIMIT.load(Ordering::Relaxed)
}

/// Has the shards keep no more than `bytes` together, and frees what is over.
#[expect(
    clippy::cast_possible_wrap,
    reason = "a limit and a room are at most `isize::MAX`"
)]
pub(super) fn set_limit(bytes: usize) {
    // One at a time: what one takes back another must not deal out again.
    static SETTING: Mutex<()> = Mutex::new(());
    let _setting = SETTING.lock();
    let bytes = bytes.min(isize::MAX as usize);
    let before = LIMIT.swap(bytes, Ordering::Relaxed);
    LEFT.fetch_add(bytes as isize - before as isize, Ordering::Relaxed);
    // Nothing is dealt out below zero, so only this changes it then. Room given
    // from one shard to another meanwhile may pass by a round, not the next.
    while LEFT.load(Ordering::Relaxed) < 0 {
        for pool in &POOLS {
            let mut pool = pool.lock();
            let owed = LEFT.load(Ordering::Relaxed).min(0).unsigned_abs();
            let taken = owed.min(pool.room);
            pool.room -= taken;
            LEFT.fetch_add(taken as isize, Ordering::Relaxed);
            let freed = pool.trim();
            drop(pool);
            // SAFETY: `trim` took it out of the pool.
            unsafe { free_all(freed) };
        }
    }
}

/// The shard asked next to give up room.
static ASKED: OwnLine<AtomicUsize> = OwnLine(AtomicUsize::new(0));

/// The bytes all shards keep and the room they have.
#[cfg(test)]
pub(super) fn sums() -> (usize, usize) {
    POOLS.iter().fold((0, 0), |(bytes, room), pool| {
        let pool = pool.lock();
        (bytes + pool.bytes, room + pool.room)
    })
}

/// Memory of `class` that `shard` keeps, and whether what is read into may be
/// kept afterwards (see [`Pool::ask`]).
#[expect(clippy::indexing_slicing, reason = "a shard is below SHARDS")]
pub(super) fn take_from(shard: usize, class: usize) -> (Option<*mut u8>, bool) {
    let mut pool = POOLS[shard].lock();
    let start = pool.ask(class, limit());
    (pool.take(class), start)
}

/// Tells `shard` that memory of `classes` asked of it, which is not kept, is no
/// longer used (see [`Pool::let_go`]).
#[expect(clippy::indexing_slicing, reason = "a shard is below SHARDS")]
pub(super) fn let_go_of(shard: usize, classes: impl Iterator<Item = usize>) {
    let mut pool = POOLS[shard].lock();
    classes.for_each(|class| pool.let_go(class));
}

/// Keeps `memory`, of `class`, in `shard`, and hands back what no longer has
/// room, for [`free_all`].
///
/// # Safety
///
/// As [`Pool::put`].
#[expect(clippy::indexing_slicing, reason = "a shard is below SHARDS")]
pub(super) unsafe fn give_to(shard: usize, memory: *mut u8, class: usize) -> *mut Kept {
    let mut pool = POOLS[shard].lock();
    // SAFETY: the caller's promise is the same.
    unsafe { pool.put(memory, class) };
    // What the batch needs, not only what is kept of it: one that did not fit
    // is kept whole once there is room.
    let wanted = pool.bytes.max(pool.back);
    if wanted <= pool.room {
        return null_mut();
    }
    let lacking = (wanted - pool.room).next_multiple_of(GRAIN);
    let dealt = deal(lacking);
    pool.room += dealt;
    if dealt == 0 {
        // Every byte is dealt out. One shard is asked a time, in turn: a
        // thread that has gone idle gives its room up to those that read,
        // and nobody pays for asking all.
        let other = ASKED.fetch_add(1, Ordering::Relaxed) % SHARDS;
        // Not waited for: two shards may be asking each other.
        if other != shard
            && let Some(mut other) = POOLS[other].try_lock()
        {
            let given = lacking.min(other.room);
            other.room -= given;
            let freed = other.trim();
            drop(other);
            pool.room += given;
            let own = pool.trim();
            drop(pool);
            // SAFETY: `trim` took it out of the pool.
            unsafe { free_all(freed) };
            return own;
        }
    }
    pool.trim()
}

/// Deals out up to `lacking` of the bytes not dealt out yet.
fn deal(lacking: usize) -> usize {
    let mut left = LEFT.load(Ordering::Relaxed);
    while left > 0 {
        let part = lacking.min(left.unsigned_abs());
        #[expect(clippy::cast_possible_wrap, reason = "no more than is left")]
        let after = left - part as isize;
        match LEFT.compare_exchange_weak(left, after, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return part,
            Err(now) => left = now,
        }
    }
    0
}

/// Frees what [`Pool::trim`] took out. Called with no pool locked: the
/// allocator may go to the system.
///
/// # Safety
///
/// `chain` came from [`Pool::trim`] or [`give_to`], and is freed once.
pub(super) unsafe fn free_all(mut chain: *mut Kept) {
    while !chain.is_null() {
        // SAFETY: allocated with its class's layout, out of the pool, and
        // read before it is freed.
        unsafe {
            let Kept { class, next, .. } = chain.read();
            dealloc(chain.cast(), layout(HEADER + class_bytes(class)));
            chain = next;
        }
    }
}
