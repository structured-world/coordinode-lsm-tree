use super::*;
use rustc_hash::FxBuildHasher;

/// A byte weighter over `(u64 key, Vec<u8> value)`: weight is the value len.
#[derive(Clone, Copy)]
struct LenWeighter;
impl Weighter<u64, alloc::vec::Vec<u8>> for LenWeighter {
    fn weight(&self, _: &u64, v: &alloc::vec::Vec<u8>) -> u64 {
        v.len() as u64
    }
}

/// Has inserts answer whether the entry was kept, and counts nothing: the
/// answer is tested without `metrics` too.
#[derive(Default)]
struct Answers;

impl Census for Answers {
    type Answer = bool;

    const ANSWERS: bool = true;

    fn offered(&self, _weight: u64, _kept: bool) {}

    fn answer(kept: bool) -> bool {
        kept
    }
}

type ByteCache = ShardedCache<u64, alloc::vec::Vec<u8>, LenWeighter, FxBuildHasher, Answers>;

fn byte_cache(capacity: u64) -> ByteCache {
    byte_cache_of(capacity, 8)
}

fn byte_cache_of(capacity: u64, shards: usize) -> ByteCache {
    ShardedCache::with_census(capacity, shards, 1024, LenWeighter, FxBuildHasher)
}

/// [`byte_cache`] that counts its admissions.
#[cfg(feature = "metrics")]
fn counting_cache(
    capacity: u64,
) -> ShardedCache<u64, alloc::vec::Vec<u8>, LenWeighter, FxBuildHasher, census::Tally> {
    ShardedCache::with_census(capacity, 8, 1024, LenWeighter, FxBuildHasher)
}

#[test]
fn insert_get_roundtrip() {
    let c = byte_cache(10_000);
    c.insert(1, vec![0u8; 100]);
    assert_eq!(c.get(&1), Some(vec![0u8; 100]));
    assert_eq!(c.get(&2), None);
}

/// Blocks that fill seven tenths of a small cache are all found once read:
/// the cache is cut into shards large enough that the keys' uneven spread
/// over them leaves none past its share. Cut into 64 shards whatever its
/// size, a 4 MiB cache gave each shard room for fifteen blocks where eleven
/// fell on average, the fullest shards evicted on every round, and a read in
/// twenty-five missed in a cache a third empty.
#[test]
fn blocks_within_seven_tenths_of_a_small_cache_are_all_found() {
    let capacity = 4 << 20;
    let c = ShardedCache::with_weighter(
        capacity,
        shards_for(capacity, 64),
        8_192,
        LenWeighter,
        FxBuildHasher,
    );
    // Offsets of compressed blocks in a table, as the block cache keys them:
    // each block a little over or under half its 4 KiB.
    let mut offset = 0u64;
    let keys: alloc::vec::Vec<u64> = (0..700u64)
        .map(|n| {
            offset += 1_900 + n.wrapping_mul(0x9E37_79B9_7F4A_7C15) % 500;
            offset
        })
        .collect();
    let mut missed = 0;
    for round in 0..8 {
        for &key in &keys {
            if c.get(&key).is_none() {
                missed += u64::from(round >= 4);
                c.insert(key, vec![0u8; 4_150]);
            }
        }
    }
    assert_eq!(missed, 0, "of {} reads", 4 * keys.len());
}

/// The shard count follows the capacity: one shard below two megabytes, a
/// megabyte or more to each above, and never more than asked.
#[test]
fn a_cache_is_cut_into_shards_of_a_megabyte_or_more() {
    let counts = [0, 1 << 20, 2 << 20, 4 << 20, 16 << 20, 64 << 20, 1 << 30]
        .map(|capacity| shards_for(capacity, 64));
    assert_eq!(counts, [1, 1, 2, 4, 16, 64, 64]);
    assert_eq!(shards_for(1 << 30, 16), 16);
}

/// The share a shard lends is the large entries' weight over the shards,
/// rounded up, for every shard count there is and up to the largest weight.
#[test]
fn a_shards_share_of_the_large_entries_is_rounded_up() {
    for shards in (0..=8).map(|log| 1usize << log) {
        let n = shards as u64;
        for large in [0, 1, n - 1, n, n + 1, 1_000_003, u64::MAX - 1, u64::MAX] {
            assert_eq!(
                share_of(large, shards),
                large.div_ceil(n),
                "{large} bytes over {shards} shards"
            );
        }
    }
}

/// One shard of 1000 bytes filled with ten entries of 100 bytes, so the next
/// insert of 100 bytes has to evict.
fn full_shard(ghost: usize) -> ShardedCache<u64, alloc::vec::Vec<u8>, LenWeighter, FxBuildHasher> {
    let c = ShardedCache::with_weighter(1_000, 1, ghost, LenWeighter, FxBuildHasher);
    for key in 1_000..1_010 {
        c.insert(key, vec![0u8; 100]);
    }
    assert_eq!(c.weight(), 1_000);
    c
}

/// A shard has filled once an insert made it evict, and stays filled when
/// eviction leaves it room again: what fills it is whether it still grows
/// into fresh memory, not what it holds at the moment.
#[test]
fn a_shard_has_filled_once_it_has_evicted_and_stays_so() {
    let c = full_shard(1024);
    assert!(
        !c.has_filled(&1),
        "a shard at capacity has evicted nothing yet"
    );
    c.insert(2_000, vec![0u8; 100]);
    assert!(c.has_filled(&1), "the insert past capacity evicted");
    c.remove(&2_000);
    assert!(c.weight() < 1_000, "the removal left room");
    assert!(c.has_filled(&1), "a shard that has filled stays filled");
}

/// A miss is admitted into a shard that has filled as any miss is, and into
/// one that has not, never: with room for it, and with the key remembered as
/// a recent miss alike.
#[test]
fn a_shard_that_has_not_filled_admits_nothing_once_filled() {
    let c = ShardedCache::with_weighter(1_000, 1, 1024, LenWeighter, FxBuildHasher);
    c.insert(1_000, vec![0u8; 100]);
    assert!(c.admit(&1, 100), "room for it");
    assert!(
        !c.admit_once_filled(&1, 100),
        "room, and nothing evicted yet"
    );

    let c = full_shard(1024);
    assert!(
        !c.admit_once_filled(&1, 100),
        "full, and nothing evicted yet"
    );
    assert!(!c.admit(&1, 100), "a first miss into a full shard");
    assert!(c.admit(&1, 100), "the miss repeated");
    assert!(
        !c.admit_once_filled(&1, 100),
        "a repeated miss, and still nothing evicted"
    );

    c.insert(2_000, vec![0u8; 100]);
    assert!(c.admit_once_filled(&1, 100), "filled, and a repeated miss");
    assert!(!c.admit_once_filled(&2, 100), "filled, and a first miss");
    c.remove(&2_000);
    assert!(c.admit_once_filled(&3, 100), "filled, with room");
}

/// A first miss is taken while its shard has room: inserting it evicts
/// nothing, so there is no churn to save, and a working set that fits the
/// cache is cached on its first read.
#[test]
fn admit_takes_a_first_miss_while_the_shard_has_room() {
    let c = byte_cache(10_000);
    assert!(c.admit(&5, 100));
    assert_eq!(c.get(&5), None, "admitting stores nothing by itself");
}

/// Into a full shard a key missed once is only remembered; the second miss
/// admits it. Guards against caching every one-off read, whose insert and
/// later eviction cost a miss more than the miss itself.
#[test]
fn admit_refuses_a_first_miss_into_a_full_shard_and_takes_the_second() {
    let c = full_shard(1024);
    assert!(!c.admit(&5, 100), "a key never seen is not admitted");
    assert!(c.admit(&5, 100), "a key seen once before is admitted");
}

/// A key admitted on a repeat goes into the main queue, so churn through the
/// small queue that evicts one-off entries leaves it resident.
#[test]
fn admitted_entry_survives_churn_of_one_off_entries() {
    let c = full_shard(1024);
    assert!(!c.admit(&1, 100));
    assert!(c.admit(&1, 100));
    c.insert(1, vec![0u8; 100]);
    for key in 100..200 {
        c.insert(key, vec![0u8; 100]);
    }
    assert_eq!(c.get(&1), Some(vec![0u8; 100]));
}

/// Main-queue entries left after `count` keys are each missed twice into a
/// full shard (admitted on the repeat) and inserted at `priority`, none read
/// again. The shard starts as ten entries read once each, so they move to
/// main as the first inserts evict.
fn main_survivors_of_repeat_misses(priority: Priority, count: u64) -> usize {
    let c = full_shard(1024);
    for key in 1_000..1_010 {
        assert!(c.get(&key).is_some());
    }
    for key in 0..count {
        assert!(!c.admit(&key, 100));
        assert!(c.admit(&key, 100));
        c.insert_with_priority(key, vec![0u8; 100], priority);
    }
    (1_000..1_010).filter(|key| c.peek(key).is_some()).count()
}

/// A value admitted on a repeat miss goes on probation: a stream of such
/// values read once each leaves every block already in main resident, where
/// at normal priority the same stream evicts them all. This is what keeps a
/// sustained read of separated values from evicting the table blocks every
/// read walks.
#[test]
fn probation_entries_admitted_on_a_repeat_leave_main_resident() {
    assert_eq!(
        main_survivors_of_repeat_misses(Priority::Probation, 100),
        10
    );
    assert_eq!(
        main_survivors_of_repeat_misses(Priority::Normal, 100),
        0,
        "a ghost hit at normal priority enters main and evicts there"
    );
}

/// Hashes as [`FxBuildHasher`] does, counting how often it is asked to.
#[derive(Default)]
struct CountingHasher(core::cell::Cell<usize>);

impl BuildHasher for CountingHasher {
    type Hasher = <FxBuildHasher as BuildHasher>::Hasher;

    fn build_hasher(&self) -> Self::Hasher {
        self.0.set(self.0.get() + 1);
        FxBuildHasher.build_hasher()
    }
}

/// A key placed once is looked up, asked about and inserted without being
/// hashed again, and what goes in at its place is what a lookup by the key
/// finds: an ordinary entry and a large one alike.
#[test]
fn a_placed_key_is_looked_up_admitted_and_inserted_on_one_hash() {
    let c = ShardedCache::with_weighter(800, 8, 1024, LenWeighter, CountingHasher::default());
    for (key, len) in [(1u64, 50usize), (2, 240)] {
        let before = c.hasher.0.get();
        let place = c.place(key);
        assert!(place.get_held().is_none());
        assert!(c.admit_at(&place, len as u64), "the cache has room");
        c.insert_at(place, vec![7u8; len], Priority::Normal);
        assert_eq!(c.hasher.0.get() - before, 1, "an entry of {len} bytes");
        assert_eq!(c.get(&key), Some(vec![7u8; len]));
    }
}

/// A miss asked about at the key's place is remembered as one asked about by
/// the key is: the repeat is admitted, whichever way it comes.
#[test]
fn a_miss_at_a_placed_key_is_admitted_on_its_repeat_by_key() {
    let c = full_shard(1024);
    assert!(!c.admit_at(&c.place(5), 100), "a first miss");
    assert!(c.admit(&5, 100), "the miss repeated");
}

/// On probation an entry still earns main by being read again while in the
/// small queue, so a value read repeatedly stays cached.
#[test]
fn probation_entry_read_again_survives_churn() {
    let c = full_shard(1024);
    assert!(!c.admit(&1, 100));
    assert!(c.admit(&1, 100));
    c.insert_with_priority(1, vec![0u8; 100], Priority::Probation);
    assert!(c.get(&1).is_some());
    for key in 100..200 {
        c.insert(key, vec![0u8; 100]);
    }
    assert_eq!(c.get(&1), Some(vec![0u8; 100]));
}

/// The doorkeeper is bounded by the ghost queue: a key whose first miss has
/// aged out of it is refused again rather than remembered forever.
#[test]
fn admit_forgets_a_miss_past_the_ghost_capacity() {
    let c = full_shard(16);
    assert!(!c.admit(&1, 100));
    for key in 100..200 {
        assert!(!c.admit(&key, 100));
    }
    assert!(
        !c.admit(&1, 100),
        "the first miss aged out of the ghost queue"
    );
}

#[test]
fn peek_does_not_promote_but_get_does() {
    let c = byte_cache(10_000);
    c.insert(7, vec![1u8; 50]);
    // peek returns the value without counting a hit.
    assert_eq!(c.peek(&7), Some(vec![1u8; 50]));
    assert_eq!(c.peek(&999), None);
}

#[test]
fn weight_tracks_resident_bytes() {
    let c = byte_cache(10_000);
    assert_eq!(c.weight(), 0);
    c.insert(1, vec![0u8; 100]);
    c.insert(2, vec![0u8; 200]);
    assert_eq!(c.weight(), 300);
    c.remove(&1);
    assert_eq!(c.weight(), 200);
    c.remove(&999); // absent — no-op
    assert_eq!(c.weight(), 200);
}

/// `remove_where` drops exactly the entries it picks, in every shard (the
/// descriptor cache closes a repair's files through it), and their weight
/// with them; the others stay readable.
#[test]
fn remove_where_drops_only_the_picked_entries() {
    let c = byte_cache(10_000);
    for key in 0..64 {
        c.insert(key, vec![0u8; 100]);
    }
    c.remove_where(|key| *key >= 32);
    assert_eq!(c.len(), 32);
    assert_eq!(c.weight(), 3_200);
    assert_eq!(c.get(&40), None);
    assert_eq!(c.get(&3), Some(vec![0u8; 100]));

    c.insert(40, vec![1u8; 100]);
    assert_eq!(c.get(&40), Some(vec![1u8; 100]));
}

#[test]
fn replace_adjusts_weight_in_place() {
    let c = byte_cache(10_000);
    c.insert(1, vec![0u8; 100]);
    c.insert(1, vec![0u8; 250]); // replace, larger
    assert_eq!(c.weight(), 250);
    assert_eq!(c.get(&1), Some(vec![0u8; 250]));
    c.insert(1, vec![0u8; 30]); // replace, smaller
    assert_eq!(c.weight(), 30);
}

/// An entry heavier than one shard's capacity can never stay resident: letting
/// it in evicts the shard's whole population and then the entry itself goes.
/// It must be refused at the door, leaving the resident set untouched.
#[test]
fn oversized_entry_is_rejected_without_evicting_residents() {
    // 800 bytes over 8 shards = 100 bytes per shard.
    let c = byte_cache(800);
    for k in 0..20u64 {
        c.insert(k, vec![0u8; 30]);
    }
    let before = c.weight();
    assert!(before > 0);

    // Heavier than half the cache (400), lighter than all of it (800).
    c.insert(1000, vec![0u8; 500]);
    assert_eq!(c.get(&1000), None, "an uncacheable entry is not admitted");
    assert_eq!(c.weight(), before, "the resident set is untouched");
}

/// An entry heavier than a shard and within half the cache is kept: found
/// like any other, with every shard giving up a share of its bytes so the
/// cache stays within its capacity.
#[test]
fn an_entry_heavier_than_a_shard_is_kept_within_the_capacity() {
    // 800 bytes over 8 shards = 100 bytes per shard.
    let c = byte_cache(800);
    for k in 0..200u64 {
        c.insert(k, vec![0u8; 10]);
    }
    assert!(c.weight() > 700, "the shards are near full");

    c.insert(1_000, vec![7u8; 240]);
    assert_eq!(c.get(&1_000), Some(vec![7u8; 240]));
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
    for shard in 0..8 {
        let (_, resident) = c.shard_state(shard).unwrap();
        assert!(resident <= 100 - 240 / 8, "shard {shard} holds {resident}");
        // What a shard publishes as its room is what it was evicted down
        // to: a miss asking whether it has room is not told of the bytes
        // the large entry was just given.
        let published = c.shards[shard]
            .0
            .capacity
            .load(core::sync::atomic::Ordering::Relaxed);
        assert!(published <= 100 - 240 / 8, "shard {shard} says {published}");
    }

    c.remove(&1_000);
    assert_eq!(c.get(&1_000), None);
    for k in 1_000..1_200u64 {
        c.insert(k, vec![0u8; 10]);
    }
    assert!(c.weight() > 700, "the shards took their bytes back");
}

/// A large key written over and over leaves one entry and a queue of a few
/// nodes: each write left the node of the entry it replaced behind, and
/// nothing dropped them while the large entries stayed within their limit.
#[test]
fn a_large_key_written_over_and_over_leaves_a_short_queue() {
    let c = byte_cache(800);
    for _ in 0..5_000 {
        c.insert(1, vec![1u8; 150]);
    }
    assert_eq!(c.weight(), 150);
    let queued = c.large.lock().queue.len();
    assert!(queued < 100, "{queued} nodes queued for one entry");
}

/// A writer that does not wait fills its shard against the share the shard
/// lends now. No waiting writer had visited the shards since the large entry
/// went in, they still held the share they lent before it, none, and the
/// entries taken on that brought the cache to more than its capacity.
#[test]
fn a_writer_that_does_not_wait_fills_within_what_its_shard_lends() {
    let c = byte_cache(800);
    c.insert(1_000, vec![7u8; 400]);
    assert_eq!(c.weight(), 400);
    for k in 0..200u64 {
        c.try_insert_with_priority(k, vec![0u8; 80], Priority::Normal);
    }
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// Entries that outrank a large one, taken into the main queues after it
/// went in, take its place: the cache holds its capacity, not the main
/// queues and the large entry both.
#[test]
fn main_queues_filled_after_a_large_entry_take_its_place() {
    let c = byte_cache(800);
    c.insert(1_000, vec![7u8; 300]);
    for k in 0..400u64 {
        c.insert_with_priority(k, vec![0u8; 50], Priority::High);
    }
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
    assert_eq!(c.get(&1_000), None, "the large entry gave way");
}

/// A writer that does not wait takes a large entry in when every lock it
/// needs is free.
#[test]
fn a_writer_that_does_not_wait_takes_a_large_entry_with_its_locks_free() {
    let c = byte_cache(800);
    c.try_insert_with_priority(1_000, vec![7u8; 400], Priority::Normal);
    assert_eq!(c.get(&1_000), Some(vec![7u8; 400]));
}

/// The same writer drops the entry when its shard's lock is taken, and when
/// another large insert is under way: it waits for neither.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the locks are held across the inserts on purpose"
)]
fn a_writer_that_does_not_wait_drops_a_large_entry_at_a_taken_lock() {
    let c = byte_cache(800);
    let shard = &c.shards[c.index_of(c.hasher.hash_one(1_000u64))].0;
    let held = c.lock(shard);
    c.try_insert_with_priority(1_000, vec![7u8; 400], Priority::Normal);
    c.release(shard, held, Evicted::new());
    assert!(!c.contains(&1_000), "its shard's lock was taken");

    let large = c.large.lock();
    c.insert(1_000, vec![7u8; 400]);
    drop(large);
    assert!(!c.contains(&1_000), "a large insert was under way");
}

/// A writer that does not wait leaves the large entries of shards whose
/// locks are taken where they are, when it looks for room and when it sweeps
/// the queue.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the lock is held across the inserts on purpose"
)]
fn a_writer_that_does_not_wait_passes_over_a_taken_shards_large_entries() {
    // Two large entries of 300 in shards of their own, the cache's seven
    // eighths nearly full of them.
    let c = byte_cache(800);
    let first = keys_of_shard(&c, 0, 1_000).next().unwrap();
    let second = keys_of_shard(&c, 1, 1_000).next().unwrap();
    let third = keys_of_shard(&c, 2, 1_000).next().unwrap();
    c.insert(first, vec![1u8; 300]);
    c.insert(second, vec![2u8; 300]);

    // The oldest one's shard is taken: the third finds no room.
    let shard = &c.shards[0].0;
    let held = c.lock(shard);
    c.try_insert_with_priority(third, vec![3u8; 300], Priority::Normal);
    assert!(!c.contains(&third));
    assert!(c.contains(&second));

    // A key written over and over from such a writer sweeps the queue, the
    // taken shard's node kept for the next sweep.
    c.remove(&second);
    for _ in 0..200 {
        c.try_insert_with_priority(third, vec![3u8; 150], Priority::Normal);
    }
    let queued = c.large.lock().queue.len();
    assert!(queued < 100, "{queued} nodes queued");
    c.release(shard, held, Evicted::new());
    assert!(c.contains(&first), "the taken shard's entry was left");
    assert!(c.contains(&third));
}

/// A large entry that is not pinned finds no room in what a pinned one
/// holds: an index or a filter is not evicted for a data block.
#[test]
fn a_large_entry_does_not_take_a_pinned_ones_room() {
    let c = byte_cache(800);
    c.insert_with_priority(1, vec![1u8; 400], Priority::High);
    for _ in 0..8 {
        c.insert(2, vec![2u8; 400]);
    }
    assert!(c.contains(&1), "the pinned entry stays");
    assert!(!c.contains(&2));
}

/// A large entry read between every insert stays while blocks read twice
/// fill the main queues: what was read again outranks a large entry only
/// while that one is not read too. Taken out for every block promoted, an
/// index of a table a small cache reads was read from the file on most
/// lookups and refused each time it came back.
#[test]
fn a_large_entry_read_on_every_lookup_outlasts_blocks_read_twice() {
    // Two passes over the same blocks, as two passes of point reads load
    // them: the second finds each in the ghost queue and takes it straight
    // into the main queue.
    let c = byte_cache(800);
    assert!(c.insert(1_000, vec![7u8; 300]));
    for (n, k) in (0..200u64).chain(0..200).enumerate() {
        c.insert(k, vec![0u8; 20]);
        assert!(c.get(&1_000).is_some(), "the read entry left at insert {n}");
        assert!(c.weight() <= 800, "{} bytes resident", c.weight());
    }
}

/// An insert says whether the cache kept the entry: a large one it had no
/// room for is reported refused, as is one heavier than the cache keeps at
/// all, and an ordinary one kept. A caller counting refusals by weight alone
/// saw only the second.
#[test]
fn an_insert_reports_a_large_entry_refused_for_room() {
    let c = byte_cache(800);
    assert!(c.insert_with_priority(1, vec![1u8; 400], Priority::High));
    assert!(
        !c.insert(2, vec![2u8; 400]),
        "no room beside the pinned entry"
    );
    assert!(!c.insert(3, vec![3u8; 500]), "heavier than half the cache");
    assert!(c.insert(4, vec![4u8; 10]));
}

/// An entry the eviction its own insert brings on takes out again is
/// reported refused: a fresh entry enters the small queue with no credit,
/// and a shard whose main queue fills it evicts that entry first. Reported
/// kept, it was missed by the refusal counts it is the subject of.
#[test]
fn an_insert_evicted_by_its_own_eviction_is_reported_refused() {
    let c = byte_cache_of(100, 1);
    assert!(c.insert_with_priority(1, vec![1u8; 100], Priority::High));
    assert!(!c.insert(2, vec![2u8; 20]), "evicted at once");
    assert!(!c.contains(&2));
}

/// A large entry a writer that does not wait drops because its shard's lock
/// is taken is not offered, as an ordinary entry dropped so is not: counted
/// refused, the census told a busy lock from a full cache by entry size.
#[cfg(feature = "metrics")]
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the shard's lock is held across the insert on purpose"
)]
fn a_large_entry_dropped_for_a_taken_lock_is_not_offered() {
    let c = counting_cache(800);
    let shard = &c.shards[c.index_of(c.hasher.hash_one(1u64))].0;
    let write = c.lock(shard);
    assert!(!c.try_insert_with_priority(1, vec![1u8; 400], Priority::Normal));
    c.release(shard, write, Evicted::new());
    assert_eq!(c.census().offered, 0);
}

/// The census counts every entry offered and the ones refused, by weight,
/// whether refused for weight or for room.
#[cfg(feature = "metrics")]
#[test]
fn the_census_counts_entries_refused_for_room_and_for_weight() {
    let c = counting_cache(800);
    c.insert_with_priority(1, vec![1u8; 400], Priority::High);
    c.insert(2, vec![2u8; 400]);
    c.insert(3, vec![3u8; 500]);
    c.insert(4, vec![4u8; 10]);
    c.refuse(600);
    let census = c.census();
    assert_eq!(census.offered, 5);
    assert_eq!(census.offered_bytes, 400 + 400 + 500 + 10 + 600);
    assert_eq!(census.refused, 3);
    assert_eq!(census.refused_bytes, 400 + 500 + 600);
    // 400 and 500 are 9 bits long, 600 is 10.
    assert_eq!(census.refused_sizes[9], 2);
    assert_eq!(census.refused_sizes[10], 1);
    assert_eq!(census.large_bytes, 400);
    assert_eq!(census.shards.len(), 8);
    assert_eq!(census.shards.iter().sum::<u64>(), 10);
}

/// A large entry that only just went in gives way too when a main queue
/// grows into what its shard lends. Spared for its tenure, it left the cache
/// over its capacity for as long as no further write came. On a cache whose
/// inserts answer nothing: its release takes the cache back all the same.
#[test]
fn a_main_queue_grown_past_what_it_lends_takes_a_young_large_entrys_place() {
    // A large entry of 400 and one entry of 50 in each shard's main queue.
    let c = ShardedCache::with_weighter(800, 8, 1024, LenWeighter, FxBuildHasher);
    c.insert(1_000, vec![7u8; 400]);
    for k in 0..400u64 {
        let shard = c.index_of(c.hasher.hash_one(k));
        if c.shard_state(shard)
            .is_some_and(|(_, resident)| resident == 0)
        {
            c.insert_with_priority(k, vec![0u8; 50], Priority::High);
        }
    }
    assert_eq!(c.weight(), 800);

    c.insert_with_priority(5_000, vec![0u8; 50], Priority::High);
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// Where a value's drop hands over to another thread: the drop says it is
/// under way and waits until that thread has done its part, so what the
/// thread does falls at that very point of the insert that evicts the value.
#[cfg(feature = "std")]
#[derive(Default)]
struct Gate {
    dropping: AtomicBool,
    passed: AtomicBool,
}

#[cfg(feature = "std")]
impl Gate {
    /// Waits for `flag`, and fails instead of hanging where it never comes.
    fn wait(flag: &AtomicBool) {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !flag.load(Ordering::Acquire) {
            assert!(std::time::Instant::now() < until, "the other side is late");
            std::thread::yield_now();
        }
    }

    /// Runs `step` while the value's drop waits.
    fn during_drop(&self, step: impl FnOnce()) {
        Self::wait(&self.dropping);
        step();
        self.passed.store(true, Ordering::Release);
    }
}

/// A value of `weight` whose drop waits at `gate`, if it has one.
#[cfg(feature = "std")]
struct Gated {
    weight: u64,
    gate: Option<alloc::sync::Arc<Gate>>,
}

#[cfg(feature = "std")]
impl Gated {
    fn plain(weight: u64) -> alloc::sync::Arc<Self> {
        alloc::sync::Arc::new(Self { weight, gate: None })
    }

    fn at(gate: &alloc::sync::Arc<Gate>, weight: u64) -> alloc::sync::Arc<Self> {
        alloc::sync::Arc::new(Self {
            weight,
            gate: Some(alloc::sync::Arc::clone(gate)),
        })
    }
}

#[cfg(feature = "std")]
impl Drop for Gated {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.dropping.store(true, Ordering::Release);
            Gate::wait(&gate.passed);
        }
    }
}

#[cfg(feature = "std")]
#[derive(Clone, Copy)]
struct GatedWeight;

#[cfg(feature = "std")]
impl Weighter<u64, alloc::sync::Arc<Gated>> for GatedWeight {
    fn weight(&self, _: &u64, v: &alloc::sync::Arc<Gated>) -> u64 {
        v.weight
    }
}

#[cfg(feature = "std")]
type GatedCache = ShardedCache<u64, alloc::sync::Arc<Gated>, GatedWeight, FxBuildHasher, Answers>;

/// 800 bytes over 8 shards.
#[cfg(feature = "std")]
fn gated_cache() -> GatedCache {
    ShardedCache::with_census(800, 8, 1024, GatedWeight, FxBuildHasher)
}

/// A writer that does not wait and finds its shard's lock taken only after
/// the other shards gave up room drops the entry for the taken lock, as it
/// does where the lock was taken from the start: it is not refused, so the
/// census does not take a busy lock for a full cache.
#[cfg(feature = "std")]
#[test]
fn a_large_entry_whose_shard_is_taken_while_others_give_room_is_dropped_for_the_lock() {
    let c = gated_cache();
    let gate = alloc::sync::Arc::new(Gate::default());
    let done = AtomicBool::new(false);
    let small = keys_of_shard(&c, 1, 0).next().unwrap();
    c.insert(small, Gated::at(&gate, 90));
    let large = keys_of_shard(&c, 0, 0).next().unwrap();

    let taken = std::thread::scope(|scope| {
        scope.spawn(|| {
            let shard = &c.shards[0].0;
            let mut held = None;
            gate.during_drop(|| held = Some(c.lock(shard)));
            Gate::wait(&done);
            c.release(shard, held.unwrap(), Evicted::new());
        });
        let taken = c.insert_large(
            c.hasher.hash_one(large),
            large,
            Gated::plain(400),
            400,
            Priority::Normal,
            false,
            |_| false,
        );
        done.store(true, Ordering::Release);
        taken
    });
    assert_eq!(taken, Admission::LockTaken);
    assert!(!c.contains(&small), "self-check: the other shard gave room");
    assert!(!c.contains(&large));
}

/// What a key holds and is to stay is not replaced by a large entry either,
/// where another writer put it there only while the insert made room: asked
/// before that alone, the insert took the place of an entry it never saw.
#[cfg(feature = "std")]
#[test]
fn a_large_insert_unless_leaves_what_came_to_its_key_while_it_made_room() {
    let c = gated_cache();
    let gate = alloc::sync::Arc::new(Gate::default());
    let small = keys_of_shard(&c, 1, 0).next().unwrap();
    c.insert(small, Gated::at(&gate, 90));
    let key = keys_of_shard(&c, 0, 0).next().unwrap();

    std::thread::scope(|scope| {
        scope.spawn(|| {
            gate.during_drop(|| {
                c.insert(key, Gated::plain(40));
            });
        });
        c.insert_unless(key, Gated::plain(400), |held| held.weight == 40);
    });
    assert!(!c.contains(&small), "self-check: the other shard gave room");
    assert_eq!(c.get(&key).map(|held| held.weight), Some(40));
    assert_eq!((c.weight(), c.len()), (40, 1));
}

/// A large entry seen first, that another writer's growth pushes out right
/// after it went in, is reported refused by the insert that takes it back.
#[cfg(feature = "std")]
#[test]
fn a_large_insert_overtaken_by_growth_reports_its_entry_refused() {
    let c = gated_cache();
    let gate = alloc::sync::Arc::new(Gate::default());
    let large = keys_of_shard(&c, 0, 1_000_000).next().unwrap();
    assert!(c.insert(large, Gated::at(&gate, 400)));
    for shard in 0..8 {
        let k = keys_of_shard(&c, shard, 0).next().unwrap();
        assert!(c.insert_with_priority(k, Gated::plain(50), Priority::High));
    }
    assert_eq!(c.weight(), 800);
    let grown = keys_of_shard(&c, 1, 10_000).next().unwrap();

    // The value replaced is dropped once the new one is in.
    let kept = std::thread::scope(|scope| {
        scope.spawn(|| {
            gate.during_drop(|| {
                c.insert_with_priority(grown, Gated::plain(50), Priority::High);
            });
        });
        c.insert(large, Gated::plain(400))
    });
    assert!(!c.contains(&large), "self-check: the unread entry gave way");
    assert!(!kept);
    assert!(c.contains(&grown));
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A large insert that kept its entry runs the take-back another writer left
/// to it, and that can take the same entry: it is reported refused then.
#[cfg(feature = "std")]
#[test]
fn a_large_insert_whose_take_back_for_another_writer_takes_its_entry_reports_it_refused() {
    let c = gated_cache();
    let gates = [(); 2].map(|()| alloc::sync::Arc::new(Gate::default()));
    // Two pinned entries fill each shard; the second shard's pass a gate as
    // they are evicted.
    for shard in 0..8 {
        for (k, gate) in keys_of_shard(&c, shard, 0).zip(&gates) {
            let value = if shard == 1 {
                Gated::at(gate, 50)
            } else {
                Gated::plain(50)
            };
            assert!(c.insert_with_priority(k, value, Priority::High));
        }
    }
    assert_eq!(c.weight(), 800);
    // A key back from the ghost queue takes its room from the main queues.
    let large = keys_of_shard(&c, 0, 1_000_000).next().unwrap();
    c.shards[0]
        .0
        .table
        .lock()
        .policy_mut()
        .push_ghost(c.hasher.hash_one(large));

    // The shard grows back each time it has given up an entry: first while
    // room is made, which costs the large entry the credit it came with, then
    // behind the insert's own last look at the cache's weight.
    let grown: alloc::vec::Vec<u64> = keys_of_shard(&c, 1, 10_000).take(2).collect();
    let kept = std::thread::scope(|scope| {
        scope.spawn(|| {
            for (&k, gate) in grown.iter().zip(&gates) {
                gate.during_drop(|| {
                    c.insert_with_priority(k, Gated::plain(50), Priority::High);
                });
            }
        });
        c.insert(large, Gated::plain(400))
    });
    assert!(!c.contains(&large), "self-check: the take-back took it");
    assert!(!kept);
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A large entry removed while the main queues give way to it asks no more
/// of the shards not reached yet: held to the share it lent before, they
/// evicted blocks the cache had room for again.
#[cfg(feature = "std")]
#[test]
fn shards_reclaimed_after_the_large_entry_left_keep_their_blocks() {
    let c = gated_cache();
    let gate = alloc::sync::Arc::new(Gate::default());
    let large = 1_000_000;
    assert!(c.insert(large, Gated::plain(400)));
    // Two pinned entries in each shard, grown past what they lend while the
    // large entries' lock is held.
    let mut held = c.large.lock();
    for shard in 0..8 {
        for (n, k) in keys_of_shard(&c, shard, 0).take(2).enumerate() {
            let value = if (shard, n) == (0, 0) {
                Gated::at(&gate, 50)
            } else {
                Gated::plain(50)
            };
            c.insert_with_priority(k, value, Priority::High);
        }
    }
    assert_eq!(c.weight(), 1_200);
    assert!(c.get(&large).is_some(), "read, it outlasts one turn");

    std::thread::scope(|scope| {
        scope.spawn(|| gate.during_drop(|| c.remove(&large)));
        c.give_way(&mut held, true, None);
    });
    drop(held);
    assert_eq!(c.weight(), 750, "the first shard gave up one entry of 50");
}

/// A key whose drop waits at `gate`, if it has one: an evicted key is dropped
/// under its shard's lock, where a value waits until the lock is let go.
#[cfg(feature = "std")]
struct GatedKey {
    id: u64,
    gate: Option<alloc::sync::Arc<Gate>>,
}

#[cfg(feature = "std")]
impl PartialEq for GatedKey {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

#[cfg(feature = "std")]
impl Eq for GatedKey {}

#[cfg(feature = "std")]
impl Hash for GatedKey {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

#[cfg(feature = "std")]
impl Drop for GatedKey {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.dropping.store(true, Ordering::Release);
            Gate::wait(&gate.passed);
        }
    }
}

#[cfg(feature = "std")]
impl Weighter<GatedKey, u64> for GatedWeight {
    fn weight(&self, _: &GatedKey, v: &u64) -> u64 {
        *v
    }
}

/// A large entry that goes in while a shard's writer is letting go, after it
/// read what it lends and before it published what it grew by, sees the shard
/// as it was: the writer looks again once it has let go. Settled by the share
/// read before, neither took the cache back.
#[cfg(feature = "std")]
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "`release` takes the lock and drops it, which the lint does not follow"
)]
fn a_shard_released_while_a_large_entry_goes_in_takes_the_cache_back() {
    let c: ShardedCache<GatedKey, u64, GatedWeight, FxBuildHasher, Answers> =
        ShardedCache::with_census(800, 8, 1024, GatedWeight, FxBuildHasher);
    let key = |shard: usize, from: u64| GatedKey {
        id: (from..from + 10_000)
            .find(|&id| c.index_of(c.hasher.hash_one(id)) == shard)
            .unwrap(),
        gate: None,
    };
    for shard in (0..8).filter(|&shard| shard != 1) {
        assert!(c.insert_with_priority(key(shard, 0), 50, Priority::High));
    }
    let gate = alloc::sync::Arc::new(Gate::default());
    let shard = &c.shards[1].0;
    let mut evicted = Evicted::new();
    let mut write = c.lock(shard);
    let mut cold = key(1, 0);
    cold.gate = Some(alloc::sync::Arc::clone(&gate));
    for (key, weight, priority) in [
        (cold, 30, Priority::Normal),
        (key(1, 10_000), 70, Priority::High),
    ] {
        let h = c.hasher.hash_one(&key);
        write.insert_entry::<Answers>(h, key, weight, weight, priority, &mut evicted);
    }
    // The first large entry has the release evict for its share, which drops
    // the gated key; the second goes in there.
    assert!(c.try_insert_with_priority(key(0, 1_000_000), 200, Priority::Normal));
    std::thread::scope(|scope| {
        let second = scope.spawn(|| {
            let mut kept = false;
            gate.during_drop(|| {
                kept = c.try_insert_with_priority(key(2, 1_000_000), 200, Priority::Normal);
            });
            kept
        });
        c.release(shard, write, evicted);
        assert!(second.join().unwrap(), "self-check: it went in");
    });
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// The largest capacity there is resizes and takes entries like any other:
/// a shard's free room times the shard count does not fit a `u64` there.
#[test]
fn a_cache_of_the_largest_capacity_takes_entries_of_both_kinds() {
    let c = byte_cache(800);
    c.set_capacity(u64::MAX);
    assert_eq!(c.capacity(), u64::MAX);
    assert!(c.insert(1, vec![1u8; 50]));
    c.set_capacity(800);
    assert!(c.insert(2, vec![2u8; 400]), "large at this capacity");
    c.set_capacity(u64::MAX);
    assert!(c.insert(3, vec![3u8; 50]));
    assert!([1, 2, 3].iter().all(|k| c.contains(k)));
    assert_eq!(c.weight(), 500);
}

/// A key refused by a writer that does not wait is left out of the ghost
/// queue where its shard's lock is taken, and remembered where it is free.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the shard's lock is held across the call on purpose"
)]
fn a_refused_key_is_remembered_only_with_its_shards_lock_free() {
    let c = byte_cache(800);
    let shard = &c.shards[0].0;
    let held = c.lock(shard);
    ByteCache::remember(shard, 7, false);
    assert!(!held.policy().in_ghost(7));
    c.release(shard, held, Evicted::new());

    ByteCache::remember(shard, 7, false);
    assert!(shard.table.lock().policy().in_ghost(7));
}

/// A shard that fell within its share before the writer reclaiming from it
/// had its lock gives up nothing, and has not filled for it.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "`release` takes the lock and drops it, which the lint does not follow"
)]
fn a_shard_within_its_share_gives_up_nothing() {
    let c = byte_cache(800);
    let k = keys_of_shard(&c, 0, 0).next().unwrap();
    c.insert_with_priority(k, vec![0u8; 50], Priority::High);
    let shard = &c.shards[0].0;
    let mut evicted = Evicted::new();
    let mut write = c.lock(shard);
    write.policy_mut().lent = 50;
    write.evict_to_share(&mut evicted);
    c.release(shard, write, evicted);
    assert!(c.contains(&k));
    assert!(!c.has_filled(&k));
}

/// A probe of a full shard that is within its share, large entries held,
/// takes nothing back: it only remembers the key.
#[test]
fn a_probe_of_a_shard_within_its_share_evicts_nothing() {
    let (c, at) = a_large_entry_and_a_block_per_shard();
    let probed = keys_of_shard(&c, (at + 1) % 8, 20_000).next().unwrap();
    assert!(!c.admit(&probed, 50), "no room, and seen first");
    assert!(c.admit(&probed, 50), "remembered");
    assert!(c.contains(&1_000));
    assert_eq!(c.weight(), 800);
}

/// The keys from `from` on that fall in `shard`.
fn keys_of_shard<V: Clone, W: Weighter<u64, V>>(
    c: &ShardedCache<u64, V, W, FxBuildHasher, Answers>,
    shard: usize,
    from: u64,
) -> impl Iterator<Item = u64> + '_ {
    (from..).filter(move |&k| c.index_of(c.hasher.hash_one(k)) == shard)
}

/// A large entry the main queues leave no room for is refused before any
/// shard is asked to give up its small queue: asked first, the shards
/// evicted what they had there for an entry that was then not taken.
#[test]
fn a_large_entry_the_main_queues_leave_no_room_for_evicts_nothing() {
    // Two shards of 1 MiB, 768 KiB in each main queue and 128 KiB in the
    // first shard's small queue.
    let c = byte_cache_of(2 << 20, 2);
    for shard in 0..2 {
        for k in keys_of_shard(&c, shard, 0).take(64) {
            c.insert_with_priority(k, vec![0u8; 12 << 10], Priority::High);
        }
    }
    let small: alloc::vec::Vec<u64> = keys_of_shard(&c, 0, 1_000_000).take(8).collect();
    for &k in &small {
        c.insert(k, vec![0u8; 16 << 10]);
    }
    let before = c.weight();
    assert_eq!(before, 2 * (768 << 10) + (128 << 10));

    c.insert(9_000_000, vec![7u8; 1 << 20]);
    assert_eq!(c.get(&9_000_000), None, "no room beside the main queues");
    assert_eq!(c.weight(), before, "nothing evicted for it");
    assert!(small.iter().all(|k| c.contains(k)));
}

/// The same entry missed again is taken, the main queues giving up what it
/// needs in their own order: refused at every miss, the filter or index of
/// a table first read once the main queues had filled was read from the
/// file on every lookup.
#[test]
fn a_large_entry_the_main_queues_leave_no_room_for_is_taken_on_its_repeat() {
    let c = byte_cache_of(2 << 20, 2);
    for shard in 0..2 {
        for k in keys_of_shard(&c, shard, 0).take(64) {
            c.insert_with_priority(k, vec![0u8; 12 << 10], Priority::High);
        }
    }
    for k in keys_of_shard(&c, 0, 1_000_000).take(8) {
        c.insert(k, vec![0u8; 16 << 10]);
    }

    assert!(
        !c.insert(9_000_000, vec![7u8; 1 << 20]),
        "self-check: first miss refused"
    );
    assert!(
        c.insert(9_000_000, vec![7u8; 1 << 20]),
        "its repeat is taken"
    );
    assert_eq!(c.get(&9_000_000), Some(vec![7u8; 1 << 20]));
    assert!(c.weight() <= 2 << 20, "{} bytes resident", c.weight());
}

/// The repeat of a writer that does not wait, finding the other shard's lock
/// taken, is taken on what the main queue it reached gave up, the rest left
/// over capacity for the release to take back: read meanwhile, the entry
/// stays and that shard's main queue gives up the rest. Refused after the
/// main queue it reached had evicted for it, the blocks read twice were gone
/// and the entry with them.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the other shard's lock is held across the insert on purpose"
)]
fn a_large_repeat_that_passes_over_a_taken_shard_keeps_what_was_evicted_for_it() {
    let c = byte_cache_of(2 << 20, 2);
    for shard in 0..2 {
        for k in keys_of_shard(&c, shard, 0).take(64) {
            c.insert_with_priority(k, vec![0u8; 12 << 10], Priority::High);
        }
    }
    for k in keys_of_shard(&c, 0, 1_000_000).take(8) {
        c.insert(k, vec![0u8; 16 << 10]);
    }
    assert!(
        !c.insert(9_000_000, vec![7u8; 1 << 20]),
        "self-check: first miss refused"
    );

    let other = 1 - c.index_of(c.hasher.hash_one(9_000_000u64));
    let held = c.lock(&c.shards[other].0);
    let before = c.weight();
    let taken = c.try_insert_with_priority(9_000_000, vec![7u8; 1 << 20], Priority::Normal);
    let after = c.weight();
    assert!(
        after < before + (1 << 20),
        "self-check: its own shard gave way"
    );
    assert!(taken, "refused after its shard's main queue evicted for it");
    assert!(c.get(&9_000_000).is_some());

    c.release(&c.shards[other].0, held, Evicted::new());
    assert!(c.contains(&9_000_000), "read, it outlasts the main queue");
    assert!(c.weight() <= 2 << 20, "{} bytes resident", c.weight());
}

/// The shards' capacities add up to the cache's, not past it: rounded up
/// each, eight shards of a cache of 801 held 808, a cache filled with small
/// entries stood over its capacity, and the take-back that brought on turned
/// the clock over the large entries for the remainder of a division, a read
/// one losing its credit and then its place to a few bytes.
#[test]
fn shards_filled_to_their_capacities_keep_the_cache_within_its_own() {
    let c = byte_cache(801);
    assert!(c.insert(9_000_000, vec![7u8; 400]));
    for round in 0..4 {
        assert!(
            c.get(&9_000_000).is_some(),
            "the large entry, round {round}"
        );
        for k in 0..3_000 {
            c.insert(k, vec![0u8; 1]);
        }
        assert!(c.weight() <= 801, "{} bytes resident", c.weight());
    }
    assert!(c.get(&9_000_000).is_some(), "read every round, and kept");
}

/// A shard whose main queue gives up entries to a large one has evicted to
/// stay within capacity, and has filled: left unfilled, it admitted no packed
/// value on a repeated miss (`admit_once_filled`), nor remembered its first,
/// until an insert of its own evicted.
#[test]
fn a_shard_whose_main_queue_gives_way_to_a_large_entry_has_filled() {
    let c = byte_cache_of(2 << 20, 2);
    let held: alloc::vec::Vec<u64> = keys_of_shard(&c, 1, 0).take(64).collect();
    for shard in 0..2 {
        for k in keys_of_shard(&c, shard, 0).take(64) {
            c.insert_with_priority(k, vec![0u8; 12 << 10], Priority::High);
        }
    }
    for k in keys_of_shard(&c, 0, 1_000_000).take(8) {
        c.insert(k, vec![0u8; 16 << 10]);
    }
    let probe = keys_of_shard(&c, 1, 2_000_000).next().unwrap();
    assert!(
        !c.has_filled(&probe),
        "self-check: the second shard has evicted nothing"
    );

    assert!(!c.insert(9_000_000, vec![7u8; 1 << 20]));
    assert!(c.insert(9_000_000, vec![7u8; 1 << 20]));
    assert!(
        held.iter().any(|k| !c.contains(k)),
        "self-check: the second shard's main queue gave up entries"
    );
    assert!(c.has_filled(&probe));
}

/// An insert that pushes its shard past the share it lends brings on a
/// take-back that reclaims the main queue, where the entry just taken in has
/// no credit and goes first: the insert reports what the take-back left.
/// Reported kept, it was missed by the refusal counts.
#[test]
fn an_insert_its_shards_take_back_evicts_is_reported_refused() {
    // Eight shards of 1 MiB lending 384 KiB each to a large entry of 3 MiB
    // that was read, and 640 KiB of pinned entries in each main queue.
    let c = byte_cache(8 << 20);
    assert!(c.insert(9_000_000, vec![7u8; 3 << 20]));
    for shard in 0..8 {
        for k in keys_of_shard(&c, shard, 0).take(5) {
            assert!(c.insert_with_priority(k, vec![0u8; 128 << 10], Priority::High));
        }
    }
    assert!(c.get(&9_000_000).is_some());

    // A key back from the ghost queue goes straight to its main queue.
    let k = keys_of_shard(&c, 0, 1_000_000).next().unwrap();
    c.shards[0]
        .0
        .table
        .lock()
        .policy_mut()
        .push_ghost(c.hasher.hash_one(k));
    let kept = c.insert(k, vec![0u8; 128 << 10]);
    assert!(!c.contains(&k), "self-check: the take-back took it");
    assert_eq!(kept, c.contains(&k));
    assert!(c.weight() <= 8 << 20, "{} bytes resident", c.weight());
}

/// A large entry that goes in while an insert holds its shard's lock leaves
/// that shard to give up its share at the release, and the eviction there
/// can take out the entry just inserted: the insert reports what the
/// release left.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the lock is held across the large insert on purpose; `release_insert` drops it"
)]
fn an_insert_its_release_evicts_for_a_large_entrys_share_is_reported_refused() {
    // Two shards of 1 MiB, 512 KiB of pinned entries in the first.
    let c = byte_cache_of(2 << 20, 2);
    for k in keys_of_shard(&c, 0, 0).take(32) {
        c.insert_with_priority(k, vec![0u8; 16 << 10], Priority::High);
    }

    let k = keys_of_shard(&c, 0, 1_000_000).next().unwrap();
    let shard = &c.shards[0].0;
    let mut evicted = Evicted::new();
    let mut write = c.lock(shard);
    let node = write.insert_entry::<Answers>(
        c.hasher.hash_one(k),
        k,
        vec![0u8; 16 << 10],
        16 << 10,
        Priority::Normal,
        &mut evicted,
    );
    assert!(node.is_some(), "self-check: kept by its own insert");
    // A large entry of 1 MiB goes into the second shard meanwhile.
    let large = keys_of_shard(&c, 1, 9_000_000).next().unwrap();
    assert!(c.insert(large, vec![7u8; 1 << 20]));
    let kept = c.release_insert(shard, write, evicted, node);

    assert!(!c.contains(&k), "self-check: the release took it");
    assert_eq!(kept, c.contains(&k));
}

/// A writer that does not wait and finds the shard's lock taken still learns
/// whether its entry was taken out: the take-back its insert brought on can
/// have evicted it before another writer took the lock, and reporting it
/// held then left the refusal out of the census.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "`release` takes the lock; the other writer's lock is held on purpose"
)]
fn an_entry_evicted_before_another_writer_took_its_shard_is_not_held() {
    let c = byte_cache_of(2 << 20, 2);
    let k = keys_of_shard(&c, 0, 0).next().unwrap();
    let shard = &c.shards[0].0;
    let mut evicted = Evicted::new();
    let mut write = c.lock(shard);
    let node = write
        .insert_entry::<Answers>(
            c.hasher.hash_one(k),
            k,
            vec![0u8; 16 << 10],
            16 << 10,
            Priority::Normal,
            &mut evicted,
        )
        .expect("self-check: kept by its own insert");
    c.release(shard, write, evicted);
    assert!(ByteCache::still_held(shard, node));

    c.remove(&k);
    let other = c.lock(shard);
    assert!(!ByteCache::still_held(shard, node));
    drop(other);
}

/// 800 bytes over 8 shards: a large entry of 400 under key 1 000 and one
/// pinned block of 50 in each shard's main queue. Returns the large entry's
/// shard.
fn a_large_entry_and_a_block_per_shard() -> (ByteCache, usize) {
    let c = byte_cache(800);
    c.insert(1_000, vec![7u8; 400]);
    for k in 0..400u64 {
        let shard = c.index_of(c.hasher.hash_one(k));
        if c.shard_state(shard)
            .is_some_and(|(_, resident)| resident == 0)
        {
            c.insert_with_priority(k, vec![0u8; 50], Priority::High);
        }
    }
    assert_eq!(c.weight(), 800);
    let shard = c.index_of(c.hasher.hash_one(1_000u64));
    (c, shard)
}

/// A block grown into shard `at` while the large entries' lock is held: the
/// shard publishes past its share and leaves the take-back pending.
fn grow_with_the_large_lock_held(c: &ByteCache, at: usize) {
    let large = c.large.lock();
    let k = keys_of_shard(c, at, 10_000).next().unwrap();
    c.insert_with_priority(k, vec![0u8; 50], Priority::High);
    drop(large);
    assert!(c.weight() > 800, "self-check: the take-back was left");
}

/// An entry heavier than its shard is refused under the shard's lock too: a
/// resize between the caller's weighing and the insert shrank the shard.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "`release` takes the lock and drops it, which the lint does not follow"
)]
fn an_entry_heavier_than_its_shard_under_the_lock_is_refused() {
    let c = byte_cache(800);
    let k = keys_of_shard(&c, 0, 0).next().unwrap();
    let shard = &c.shards[0].0;
    let mut evicted = Evicted::new();
    let mut write = c.lock(shard);
    let over = write.policy().capacity + 1;
    let node = write.insert_entry::<Answers>(
        c.hasher.hash_one(k),
        k,
        vec![0u8; usize::try_from(over).unwrap()],
        over,
        Priority::Normal,
        &mut evicted,
    );
    assert!(node.is_none());
    c.release(shard, write, evicted);
    assert!(!c.contains(&k));
    assert_eq!(c.weight(), 0);
}

/// A writer that does not wait refuses an entry heavier than the cache keeps
/// without a lock, and drops an ordinary entry whose shard's lock is taken.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the shard's lock is held across the insert on purpose"
)]
fn a_writer_that_does_not_wait_refuses_by_weight_and_drops_at_a_taken_lock() {
    let c = byte_cache(800);
    assert!(!c.try_insert_with_priority(1, vec![1u8; 500], Priority::Normal));
    assert!(!c.contains(&1));

    let k = keys_of_shard(&c, 0, 0).next().unwrap();
    let shard = &c.shards[0].0;
    let write = c.lock(shard);
    assert!(!c.try_insert_with_priority(k, vec![1u8; 10], Priority::Normal));
    c.release(shard, write, Evicted::new());
    assert!(!c.contains(&k));
    assert!(c.try_insert_with_priority(k, vec![1u8; 10], Priority::Normal));
}

/// A writer that does not wait remembers a large entry the main queues left
/// no room for, as one that waits does: its repeat is taken.
#[test]
fn a_writer_that_does_not_wait_takes_a_large_entry_on_its_repeat() {
    let c = byte_cache_of(2 << 20, 2);
    for shard in 0..2 {
        for k in keys_of_shard(&c, shard, 0).take(64) {
            c.insert_with_priority(k, vec![0u8; 12 << 10], Priority::High);
        }
    }
    for k in keys_of_shard(&c, 0, 1_000_000).take(8) {
        c.insert(k, vec![0u8; 16 << 10]);
    }

    let value = || vec![7u8; 1 << 20];
    assert!(!c.try_insert_with_priority(9_000_000, value(), Priority::Normal));
    assert!(c.try_insert_with_priority(9_000_000, value(), Priority::Normal));
    assert!(c.contains(&9_000_000));
    assert!(c.weight() <= 2 << 20, "{} bytes resident", c.weight());
}

/// A large entry seen first is refused where the shards could not give up
/// their small queues for it, their locks taken: it is remembered, and its
/// repeat is taken once they can.
#[test]
fn a_large_entry_the_small_queues_could_not_make_room_for_is_taken_on_its_repeat() {
    // Three ordinary entries of 30 in each shard's small queue.
    let c = byte_cache(800);
    for shard in 0..8 {
        for k in keys_of_shard(&c, shard, 0).take(3) {
            c.insert(k, vec![0u8; 30]);
        }
    }
    assert_eq!(c.weight(), 720);

    let large = keys_of_shard(&c, 0, 1_000_000).next().unwrap();
    let held: alloc::vec::Vec<_> = (1..8).map(|at| c.lock(&c.shards[at].0)).collect();
    assert!(!c.insert(large, vec![7u8; 400]));
    for (at, write) in (1..8).zip(held) {
        c.release(&c.shards[at].0, write, Evicted::new());
    }
    assert!(!c.contains(&large));

    assert!(c.insert(large, vec![7u8; 400]), "its repeat is taken");
    assert!(c.contains(&large));
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A take-back run by a writer that does not wait passes over the shards
/// whose locks are taken, the large entries' and the main queues' alike, and
/// the next release of such a shard takes back the rest.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the shards' locks are held across the insert on purpose"
)]
fn a_take_back_passes_over_the_shards_whose_locks_are_taken() {
    let (c, at) = a_large_entry_and_a_block_per_shard();
    let grown = (at + 1) % 8;
    grow_with_the_large_lock_held(&c, grown);

    let held_large = c.lock(&c.shards[at].0);
    let held_grown = c.lock(&c.shards[grown].0);
    let k = keys_of_shard(&c, (at + 2) % 8, 10_000).next().unwrap();
    c.insert_with_priority(k, vec![0u8; 50], Priority::High);
    assert!(c.contains(&1_000), "its shard's lock was taken");
    assert!(c.weight() > 800, "the grown shard's lock was taken");

    c.release(&c.shards[grown].0, held_grown, Evicted::new());
    c.release(&c.shards[at].0, held_large, Evicted::new());
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// An admission probe holds its shard's lock without the release that takes
/// the cache back: a take-back that passed over the shard while the probe
/// held it left the cache over its capacity, and nothing took it back until
/// a later write. The probe, letting go of a shard past its share, takes
/// the cache back itself.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the shards' locks are held across the insert on purpose"
)]
fn a_probe_that_held_a_shard_past_its_share_takes_the_cache_back() {
    let (c, at) = a_large_entry_and_a_block_per_shard();
    let grown = (at + 1) % 8;
    grow_with_the_large_lock_held(&c, grown);

    // The probe's hold of the grown shard (the raw lock, as `admit_where`
    // takes it), and the large entry's shard held so the take-back cannot
    // turn the large entry out instead.
    let held_large = c.lock(&c.shards[at].0);
    let probe = c.shards[grown].0.table.lock();
    let k = keys_of_shard(&c, (at + 2) % 8, 10_000).next().unwrap();
    c.insert_with_priority(k, vec![0u8; 50], Priority::High);
    drop(probe);
    c.release(&c.shards[at].0, held_large, Evicted::new());
    assert!(c.weight() > 800, "self-check: the take-back passed over");

    let probed = keys_of_shard(&c, grown, 20_000).next().unwrap();
    assert!(!c.admit(&probed, 50), "self-check: no room in the shard");
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A merge that leaves its key as it is lets go of the shard as any writer
/// does: a take-back that passed over the shard while the merge held it is
/// done then, not left to the shard's next writer.
#[cfg(feature = "zstd")]
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the large entry's shard is held across the insert on purpose"
)]
fn a_merge_that_changes_nothing_takes_the_cache_back() {
    let (c, at) = a_large_entry_and_a_block_per_shard();
    let grown = (at + 1) % 8;
    grow_with_the_large_lock_held(&c, grown);

    let merged = keys_of_shard(&c, grown, 20_000).next().unwrap();
    c.insert_merged(merged, |_| {
        // The large entry's shard is held too, so the take-back cannot turn
        // the large entry out instead.
        let held_large = c.lock(&c.shards[at].0);
        let k = keys_of_shard(&c, (at + 2) % 8, 10_000).next().unwrap();
        c.insert_with_priority(k, vec![0u8; 50], Priority::High);
        c.release(&c.shards[at].0, held_large, Evicted::new());
        assert!(c.weight() > 800, "self-check: the take-back passed over");
        None
    });
    assert!(!c.contains(&merged));
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A large insert that runs the take-back another writer left to it looks its
/// entry up after: one the take-back left is reported kept.
#[test]
fn a_large_insert_that_takes_back_for_another_writer_reports_its_entry_kept() {
    let (c, at) = a_large_entry_and_a_block_per_shard();
    let k = keys_of_shard(&c, (at + 3) % 8, 20_000).next().unwrap();
    assert!(
        !c.insert(k, vec![2u8; 200]),
        "self-check: the first miss is refused"
    );
    grow_with_the_large_lock_held(&c, (at + 1) % 8);

    assert!(c.insert(k, vec![2u8; 200]));
    assert!(c.contains(&k));
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// The large entries give way for a cache over its capacity, the unread ones
/// first, and say whether the one watched was among them: an insert whose
/// entry went so reports it refused.
#[test]
fn giving_way_reports_the_watched_entry_it_took_out() {
    let (c, at) = a_large_entry_and_a_block_per_shard();
    let mut large = c.large.lock();
    let k = keys_of_shard(&c, (at + 1) % 8, 10_000).next().unwrap();
    c.insert_with_priority(k, vec![0u8; 50], Priority::High);
    let node = large
        .queue
        .iter()
        .find(|&&(shard, ..)| shard == at)
        .map(|&(_, node, ..)| node)
        .unwrap();

    assert!(!c.give_way(&mut large, true, Some((at, node))));
    drop(large);
    assert!(!c.contains(&1_000), "the unread large entry gave way");
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A pinned value replacing a large one finds room for the difference only,
/// the old value itself among the unread entries a pinned one may evict: the
/// trim that took it out leaves less room than the whole new value needs,
/// and it is refused rather than let past the large entries' limit.
#[test]
fn a_pinned_replacement_whose_old_value_was_evicted_for_it_is_refused() {
    let c = byte_cache(800);
    assert!(c.insert(1, vec![1u8; 300]));
    assert!(c.insert(2, vec![2u8; 350]));

    assert!(!c.insert_with_priority(1, vec![3u8; 400], Priority::High));
    assert!(!c.contains(&1));
    assert!(c.contains(&2));
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A large entry on probation (a packed value read alone) does not take its
/// room from the main queues on its repeat miss: it reaches them only by
/// being read again, so a stream of such values cannot push out the blocks
/// every read walks.
#[test]
fn a_large_entry_on_probation_takes_no_room_from_the_main_queues() {
    let c = byte_cache_of(2 << 20, 2);
    for shard in 0..2 {
        for k in keys_of_shard(&c, shard, 0).take(64) {
            c.insert_with_priority(k, vec![0u8; 12 << 10], Priority::High);
        }
    }
    for k in keys_of_shard(&c, 0, 1_000_000).take(8) {
        c.insert(k, vec![0u8; 16 << 10]);
    }
    let before = c.weight();

    for _ in 0..2 {
        assert!(!c.insert_with_priority(9_000_000, vec![7u8; 1 << 20], Priority::Probation));
    }
    assert_eq!(c.weight(), before, "nothing evicted for it");
}

/// A writer that grows its shard while another thread holds the large
/// entries' lock cannot have them give way, and leaves that to the holder:
/// the holder looks at the cache's weight again once it lets go. Skipped
/// instead, the cache stayed over its capacity until that shard's next
/// writer.
#[test]
fn growth_published_while_the_large_lock_is_held_is_taken_back_after() {
    let c = byte_cache(800);
    c.insert(1_000, vec![7u8; 400]);
    for k in 0..400u64 {
        let shard = c.index_of(c.hasher.hash_one(k));
        if c.shard_state(shard)
            .is_some_and(|(_, resident)| resident == 0)
        {
            c.insert_with_priority(k, vec![0u8; 50], Priority::High);
        }
    }
    assert_eq!(c.weight(), 800);

    let large = c.large.lock();
    c.insert_with_priority(5_000, vec![0u8; 50], Priority::High);
    assert!(
        c.weight() > 800,
        "self-check: the writer could not take back"
    );
    drop(large);
    c.handed_back();
    assert!(c.weight() <= 800, "{} bytes resident", c.weight());
}

/// A large entry that goes in while another shard's writer holds its lock
/// sees that shard as it was published before the writer grew it. The writer
/// reads the share its shard lends again before it publishes, and evicts
/// down to it: left to the shard's next writer, the cache held the growth
/// and the large entry both.
#[test]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the lock is held across the large insert on purpose; `release` drops it"
)]
fn a_writer_overtaken_by_a_large_entry_gives_up_its_shards_share() {
    // Two shards of 1 MiB, 512 KiB of ordinary entries in each.
    let c = byte_cache_of(2 << 20, 2);
    for shard in 0..2 {
        for k in keys_of_shard(&c, shard, 0).take(32) {
            c.insert(k, vec![0u8; 16 << 10]);
        }
    }
    assert_eq!(c.weight(), 1 << 20);

    // A writer grows the first shard to its capacity and has not published.
    let grown: alloc::vec::Vec<u64> = keys_of_shard(&c, 0, 1_000_000).take(32).collect();
    let shard = &c.shards[0].0;
    let mut evicted = Evicted::new();
    let mut write = c.lock(shard);
    for &k in &grown {
        let value = vec![0u8; 16 << 10];
        write.insert_entry::<Answers>(
            c.hasher.hash_one(k),
            k,
            value,
            16 << 10,
            Priority::Normal,
            &mut evicted,
        );
    }
    // A large entry of 1 MiB goes into the second shard meanwhile.
    let large = keys_of_shard(&c, 1, 9_000_000).next().unwrap();
    c.insert(large, vec![7u8; 1 << 20]);
    assert!(c.contains(&large));

    c.release(shard, write, evicted);
    assert!(c.weight() <= 2 << 20, "{} bytes resident", c.weight());
}

/// A cache shrunk to where its main queues and its large entries do not both
/// fit keeps the main queues: each shard keeps its main queue whatever it
/// lends, and a large entry within the large entries' own limit stayed too.
#[test]
fn a_shrink_keeps_the_cache_within_its_new_capacity() {
    // 800 bytes over 8 shards: a large entry of 300 and one entry of 50 in
    // each shard's main queue, 700 in all.
    let c = byte_cache(800);
    c.insert(1_000, vec![7u8; 300]);
    for k in 0..400u64 {
        let shard = c.index_of(c.hasher.hash_one(k));
        if c.shard_state(shard)
            .is_some_and(|(_, resident)| resident == 0)
        {
            c.insert_with_priority(k, vec![0u8; 50], Priority::High);
        }
    }
    assert_eq!(c.weight(), 700);

    // At 600 the large entry is within the large entries' seven eighths and
    // each shard keeps its main queue: 700 again, unless one gives way.
    c.set_capacity(600);
    assert!(c.weight() <= 600, "{} bytes resident", c.weight());
    assert_eq!(c.get(&1_000), None, "the large entry gave way");
}

/// Readers raise an entry's frequency without the shard's lock, so entries
/// of the main queue read between every two turns of an eviction are found
/// in credit at each: the turns then went on for as long as the reads did,
/// under the lock. After as many turns as would wear every credit down, a
/// turn takes its entry read or not.
#[test]
fn main_entries_read_between_every_turn_are_evicted_in_the_end() {
    let c: ShardedCache<u64, alloc::vec::Vec<u8>, LenWeighter, FxBuildHasher> =
        ShardedCache::with_weighter(1_000, 1, 16, LenWeighter, FxBuildHasher);
    for k in 0..4u64 {
        c.insert_with_priority(k, vec![0u8; 100], Priority::High);
    }
    let shard = c.shards.first().expect("one shard");
    let mut write = c.lock(&shard.0);
    let before = write.policy().main_bytes;
    assert_eq!(before, 400, "self-check: the entries are in the main queue");

    let mut evicted = Evicted::new();
    let mut turns = 0;
    while write.policy().main_bytes == before {
        turns += 1;
        assert!(turns <= 1_000, "no entry evicted in {turns} turns");
        for k in 0..4u64 {
            assert!(c.get(&k).is_some());
        }
        assert!(write.evict_from_main(&mut evicted));
    }
    // Four entries of three credits each, and the turn that gives up.
    assert!(turns <= 4 * 4 + 1, "{turns} turns");
    c.release(&shard.0, write, evicted);
}

/// A shrink evicts the large entries the new capacity has no room for while
/// they are being read. A read gives an entry back the credit a turn of the
/// clock took, so turns that only spared the entries read ran out with the
/// cache still over its capacity, and no later read took it down.
#[cfg(feature = "std")]
#[test]
fn a_shrink_evicts_large_entries_that_readers_keep_reading() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::thread;

    let cache = Arc::new(byte_cache(800));
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (cache, stop) = (Arc::clone(&cache), Arc::clone(&stop));
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let _ = cache.get(&1);
                    let _ = cache.get(&2);
                }
            })
        })
        .collect();

    let mut over = None;
    for round in 0..300 {
        cache.set_capacity(800);
        for _ in 0..2 {
            cache.insert(1, vec![1u8; 300]);
            cache.insert(2, vec![2u8; 300]);
        }
        // 200 bytes hold no entry of 300.
        cache.set_capacity(200);
        if cache.weight() > 200 {
            over = Some((round, cache.weight()));
            break;
        }
    }
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().expect("thread panicked");
    }
    assert_eq!(over, None, "(round, bytes resident past a capacity of 200)");
}

/// Large entries are evicted among themselves, the unread ones first, so
/// they never take more than half the cache.
#[test]
fn large_entries_evict_the_unread_among_them() {
    let c = byte_cache(800);
    c.insert(1, vec![1u8; 300]);
    c.insert(2, vec![2u8; 300]);
    assert!(c.get(&1).is_some(), "read once since it went in");

    // Seven eighths of the cache hold two of them: the third takes the
    // unread one's place, once that one has been in for a few inserts that
    // needed room.
    c.insert(3, vec![3u8; 300]);
    assert_eq!(c.get(&3), None, "the unread one has only just gone in");
    for _ in 0..4 {
        c.insert(3, vec![3u8; 300]);
    }
    assert_eq!(c.get(&1), Some(vec![1u8; 300]), "the read one stays");
    assert_eq!(c.get(&2), None, "the unread one went");
    assert_eq!(c.get(&3), Some(vec![3u8; 300]));
    assert_eq!(c.weight(), 600);
}

/// Keys read in a round a little larger than the cache holds are found on
/// most reads: the entries held stay for many rounds. Evicting the oldest for
/// each miss would evict, every time, the key the round reads next, and no
/// read would find its entry, while paying an insert and an eviction each.
#[test]
fn a_round_of_large_keys_larger_than_the_cache_is_mostly_found() {
    // 8 MiB over 8 shards; entries of 600 KiB are large and eleven fit the
    // 7 MiB they may weigh. The round has thirteen keys.
    let c = byte_cache(8 << 20);
    let mut found = 0;
    for round in 0..40 {
        for key in 0..13u64 {
            if c.get(&key).is_some() {
                found += usize::from(round >= 20);
            } else {
                c.insert(key, vec![0u8; 600 << 10]);
            }
        }
    }
    // Eleven of thirteen held: at least nine of each round's reads found,
    // over the last twenty rounds.
    assert!(found >= 20 * 9, "{found} of 260 reads found their entry");
}

/// A round four times what the cache holds still leaves a set of entries in
/// place that each round finds: an entry read once a round keeps its credit
/// through the round's misses, which outnumber the entries held three to one.
#[test]
fn a_round_of_large_keys_four_times_the_cache_keeps_a_set_in_use() {
    // Eleven entries of 600 KiB fit; the round has forty-four keys.
    let c = byte_cache(8 << 20);
    let mut found = 0;
    for round in 0..80 {
        for key in 0..44u64 {
            if c.get(&key).is_some() {
                found += usize::from(round >= 60);
            } else {
                c.insert(key, vec![0u8; 600 << 10]);
            }
        }
    }
    // A quarter of the keys can be held at best: eleven of each round's.
    assert!(found >= 20 * 6, "{found} of 880 reads found their entry");
}

/// Misses of a pair of large keys read by turns, right after random reads
/// over far more keys than the cache holds left it full of others.
fn misses_of_a_hot_pair_after_random_reads(shards: u64) -> u64 {
    // An entry is just heavier than a shard, so about seven eighths as many
    // as there are shards are held.
    let c = byte_cache_of(100 * shards, usize::try_from(shards).unwrap());
    let read = |key: u64| {
        let missed = c.get(&key).is_none();
        if missed {
            c.insert(key, vec![0u8; 101]);
        }
        u64::from(missed)
    };
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    for _ in 0..64 * shards {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        read(state % (32 * shards));
    }
    (0..5_000).map(|n| read(n % 2)).sum()
}

/// Large keys read over and over get in after about as many misses as the
/// cache holds large entries, however long random reads before them had
/// taught it to spare what it holds. A key refused and missed again at once
/// counted as one evicted too early, which kept that time at its longest: a
/// pair of 1 MiB values was read from the file 811 times before a 16 MiB
/// cache, full of values nothing read, took them.
#[test]
fn large_keys_missed_again_at_once_take_the_place_of_unread_ones() {
    for shards in [8, 16, 64] {
        let misses = misses_of_a_hot_pair_after_random_reads(shards);
        assert!(
            misses <= 4 * shards,
            "{misses} misses of two keys in a cache of {shards} large entries"
        );
    }
}

/// Entries heavier than half a shard do not depend on which shard their keys
/// fall in: a shard holds one of them at most, so kept in the shards two
/// that share one would evict each other in a cache with room for both.
#[test]
fn entries_heavier_than_half_a_shard_all_stay_while_the_cache_has_room() {
    // 8 MiB over 8 shards = 1 MiB a shard; ten entries of 600 KiB.
    let c = byte_cache(8 << 20);
    for key in 0..10u64 {
        c.insert(key, vec![0u8; 600 << 10]);
    }
    assert!((0..10u64).all(|key| c.contains(&key)), "6 of 7 MiB");
    assert_eq!(c.weight(), 10 * (600 << 10));
}

/// A block of half a shard in a cache too small for more stays in its
/// shard's own queues, which keep index and filter blocks over data blocks:
/// only entries of a blob frame's size and up go the large entries' way.
#[test]
fn an_ordinary_block_of_half_a_shard_is_not_a_large_entry() {
    // 64 KiB over 8 shards = 8 KiB a shard; blocks of 5 KiB.
    let c = byte_cache(64 << 10);
    for key in 0..64u64 {
        c.insert(key, vec![0u8; 5 << 10]);
    }
    // One to a shard: eight at most, where the large entries' 56 KiB would
    // hold eleven.
    assert!(c.len() <= 8, "{} blocks kept", c.len());
    assert!(c.weight() <= 64 << 10);
}

/// A key's entry replaced across the line between the two kinds keeps the
/// cache's weight what its entries weigh.
#[test]
fn replacing_between_large_and_small_keeps_the_weight() {
    let c = byte_cache(800);
    c.insert(1, vec![0u8; 150]);
    assert_eq!(c.weight(), 150);
    c.insert(1, vec![0u8; 20]);
    assert_eq!((c.weight(), c.len()), (20, 1));
    c.insert(1, vec![0u8; 300]);
    assert_eq!((c.weight(), c.len()), (300, 1));
    assert_eq!(c.get(&1), Some(vec![0u8; 300]));
    c.set_capacity(200);
    assert_eq!(c.get(&1), None, "heavier than the shrunk cache");
    assert_eq!(c.weight(), 0);
}

/// An insert that asks whether what its key holds is to stay leaves it when
/// told so and replaces it when not, for a large entry as for a small one.
#[test]
fn an_insert_unless_told_to_stay_replaces_entries_of_both_kinds() {
    for len in [20, 300] {
        let c = byte_cache(800);
        c.insert_unless(1, vec![1u8; len], |_| panic!("the key holds nothing"));
        assert_eq!(c.get(&1), Some(vec![1u8; len]));
        c.insert_unless(1, vec![2u8; len], |held| held[0] == 1);
        assert_eq!(c.get(&1), Some(vec![1u8; len]), "{len}: told to stay");
        c.insert_unless(1, vec![3u8; len], |held| held[0] != 1);
        assert_eq!(c.get(&1), Some(vec![3u8; len]), "{len}: told to go");
        assert_eq!((c.weight(), c.len()), (len as u64, 1));
    }
}

/// An entry heavier than the cache keeps is refused before its key is looked
/// at: what the key holds stays, unasked.
#[test]
fn an_insert_unless_of_an_entry_too_heavy_leaves_what_its_key_holds() {
    let c = byte_cache(800);
    c.insert(1, vec![1u8; 20]);
    let too_heavy = usize::try_from(c.max_entry_weight()).unwrap() + 1;
    c.insert_unless(1, vec![2u8; too_heavy], |_| panic!("not to be asked"));
    assert_eq!(c.get(&1), Some(vec![1u8; 20]));
    assert_eq!((c.weight(), c.len()), (20, 1));
}

/// A first miss of a large entry is taken at once only while the whole
/// cache has its bytes free; past that, on its second miss.
#[test]
fn a_large_miss_is_admitted_with_room_or_on_its_repeat() {
    let c = byte_cache(800);
    assert!(c.admit(&1, 150), "the cache is empty");
    for k in 0..200u64 {
        c.insert(k, vec![0u8; 10]);
    }
    assert!(!c.admit(&1_000, 150), "a first miss with no room");
    assert!(c.admit(&1_000, 150), "the miss repeated");
}

#[test]
fn eviction_keeps_resident_under_capacity() {
    let c = byte_cache(1_000);
    // Insert far more than capacity; the cache must evict to stay bounded.
    for i in 0..1_000u64 {
        c.insert(i, vec![0u8; 100]);
    }
    // Allow a single in-flight item of slack over the nominal capacity.
    assert!(
        c.weight() <= 1_000 + 100,
        "resident weight {} exceeded capacity",
        c.weight(),
    );
}

#[test]
fn frequently_read_entries_survive_eviction_pressure() {
    let c = byte_cache(2_000);
    // A hot key, read repeatedly, should be retained under churn that
    // evicts many cold keys.
    c.insert(0, vec![0u8; 100]);
    for _ in 0..8 {
        assert_eq!(c.get(&0), Some(vec![0u8; 100]));
    }
    for i in 1..200u64 {
        c.insert(i, vec![0u8; 100]);
        let _ = c.get(&0); // keep touching the hot key
    }
    assert_eq!(c.get(&0), Some(vec![0u8; 100]), "hot key was evicted");
}

#[test]
fn high_priority_entry_survives_churn_that_evicts_normal() {
    // A single shard so the churn deterministically targets the same queues
    // as the pinned entry (multi-shard would scatter the cold keys).
    let c: ShardedCache<u64, alloc::vec::Vec<u8>, LenWeighter, FxBuildHasher> =
        ShardedCache::with_weighter(2_000, 1, 1024, LenWeighter, FxBuildHasher);

    // One high-priority entry (pinned metadata) and one normal entry of the
    // same size, neither re-read after insertion.
    c.insert_with_priority(0, vec![0u8; 100], Priority::High);
    c.insert(1, vec![0u8; 100]);

    // Churn far past capacity with cold, single-touch normal entries (the
    // data-block-churn analogue).
    for i in 2..200u64 {
        c.insert(i, vec![0u8; 100]);
    }

    // The pinned entry survived; the same-age normal entry did not.
    assert_eq!(
        c.get(&0),
        Some(vec![0u8; 100]),
        "high-priority entry must survive data-style churn",
    );
    assert_eq!(c.get(&1), None, "normal entry should have been evicted");
}

#[test]
fn high_priority_replace_promotes_small_entry() {
    let c: ShardedCache<u64, alloc::vec::Vec<u8>, LenWeighter, FxBuildHasher> =
        ShardedCache::with_weighter(2_000, 1, 1024, LenWeighter, FxBuildHasher);

    // Admit at normal priority — lands in the probationary small queue.
    c.insert(0, vec![0u8; 100]);
    // Refresh the SAME key at High priority — must promote it to main with
    // full frequency credit, not leave it in the small queue.
    c.insert_with_priority(0, vec![0u8; 100], Priority::High);

    // Churn cold normal entries far past capacity; the promoted entry must
    // survive (it would be cold-evicted from the small queue otherwise).
    for i in 1..200u64 {
        c.insert(i, vec![0u8; 100]);
    }
    assert_eq!(
        c.get(&0),
        Some(vec![0u8; 100]),
        "High-priority replace must promote the entry to main and protect it",
    );
}

#[test]
fn high_priority_replace_keeps_per_queue_tallies_consistent() {
    // One shard, small capacity so eviction runs and pops the stale node.
    let c: ShardedCache<u64, alloc::vec::Vec<u8>, LenWeighter, FxBuildHasher> =
        ShardedCache::with_weighter(250, 1, 1024, LenWeighter, FxBuildHasher);

    // Admit normal then promote via High replace: the entry moves to main
    // but a stale node is left in the small queue.
    c.insert(0, vec![0u8; 100]);
    c.insert_with_priority(0, vec![0u8; 100], Priority::High);

    // Churn so `evict_from_small` pops the stale small-queue node for key 0.
    // If that node is mistaken for a live small entry, the per-queue byte
    // tallies double-count (small loses bytes it never held, main gains a
    // duplicate node) and drift from the true resident weight by location.
    for i in 1..20u64 {
        c.insert(i, vec![0u8; 100]);
    }

    // Recompute the per-queue tallies from the entries and compare to the
    // running counters: they must match exactly.
    let [small_bytes, main_bytes, small, main] = c.queue_tallies(0).expect("one shard");
    assert_eq!(small_bytes, small, "small_bytes tally drifted");
    assert_eq!(main_bytes, main, "main_bytes tally drifted");
}

#[test]
fn unit_weighter_is_count_capacity() {
    let c: ShardedCache<u64, u64, UnitWeighter, FxBuildHasher> =
        ShardedCache::with_weighter(4, 2, 64, UnitWeighter, FxBuildHasher);
    for i in 0..100u64 {
        c.insert(i, i);
    }
    // Unit weight → capacity is a max entry count (+ per-shard slack).
    assert!(c.weight() <= 4 + 2, "entry count {} exceeded", c.weight());
}

#[test]
fn oversized_entry_does_not_wedge_the_cache() {
    let c = byte_cache(1_000);
    c.insert(1, vec![0u8; 5_000]); // larger than the whole cache
    // It must not be retained, and the cache must stay usable.
    c.insert(2, vec![0u8; 100]);
    assert_eq!(c.get(&2), Some(vec![0u8; 100]));
    assert!(c.weight() <= 1_100);
}

// Concurrent stress: many threads hammer get/insert/remove on a shared
// cache. The win of the design is that `get` takes only a shared lock, so
// readers run in parallel; this test exercises that path under contention
// and asserts the invariants (no panic, no deadlock, weight stays bounded
// and consistent with what is resident) hold afterwards.
#[cfg(feature = "std")]
#[test]
fn concurrent_stress_keeps_invariants() {
    use std::sync::Arc;
    use std::thread;

    let cache = Arc::new(byte_cache(50_000));
    let threads: Vec<_> = (0..8)
        .map(|t| {
            let cache = Arc::clone(&cache);
            thread::spawn(move || {
                for i in 0..5_000u64 {
                    let key = (t * 5_000 + i) % 2_000; // overlapping key space
                    match i % 4 {
                        // Payload byte value is irrelevant (all entries are
                        // 64 B); a constant avoids a u64→u8 cast lint.
                        0 => {
                            cache.insert(key, vec![0u8; 64]);
                        }
                        1 => {
                            let _ = cache.get(&key);
                        }
                        2 => {
                            let _ = cache.peek(&key);
                        }
                        _ => cache.remove(&key),
                    }
                }
            })
        })
        .collect();
    for h in threads {
        h.join().expect("worker thread panicked");
    }

    // Weight must stay within capacity (+ one in-flight item of slack) and
    // equal the actual resident bytes recomputed from the entry count.
    assert!(
        cache.weight() <= 50_000 + 64,
        "weight {} exceeded capacity after concurrent churn",
        cache.weight(),
    );
    // The atomic total must agree with len()*item_weight (all items are 64B):
    // proves the signed-delta bookkeeping never drifted under concurrency.
    assert_eq!(
        cache.weight(),
        cache.len() as u64 * 64,
        "atomic weight diverged from resident entries",
    );
}

/// Shrinking a cache to a quarter of what it holds leaves its weight within
/// the new capacity and keeps the entries read since they went in over the
/// ones never read, as its S3-FIFO order ranks them. Its capacity reports the
/// target at once, and the heaviest entry it takes follows it.
#[test]
fn shrinking_to_a_quarter_evicts_down_to_it_and_keeps_hot_entries() {
    // Room to spare, so no shard evicts before the shrink however the keys
    // spread over the four.
    let c = ShardedCache::with_weighter(128_000, 4, 4_096, LenWeighter, FxBuildHasher);
    for key in 0..640u64 {
        c.insert(key, vec![0u8; 100]);
    }
    assert_eq!(c.weight(), 64_000);
    // Every eighth entry read: an eighth of the weight, inside the quarter.
    let hot = |key: u64| key.is_multiple_of(8);
    for key in (0..640u64).filter(|&key| hot(key)) {
        assert!(c.get(&key).is_some());
    }

    c.set_capacity(16_000);
    assert_eq!(c.capacity(), 16_000);
    assert_eq!(c.shard_capacity(), 4_000);
    assert_eq!(c.max_entry_weight(), 8_000);
    assert!(c.weight() <= 16_000, "{} bytes left", c.weight());

    let (hot_kept, cold_kept) =
        (0..640u64)
            .filter(|key| c.contains(key))
            .fold(
                (0, 0),
                |(h, k), key| if hot(key) { (h + 1, k) } else { (h, k + 1) },
            );
    assert_eq!(hot_kept, 80, "every hot entry fits and stays");
    assert_eq!(hot_kept + cold_kept, c.len());
    // The hot eighth all stays; of the cold rest, no more than the room the
    // hot ones left (16,000 - 8,000 bytes).
    assert!(cold_kept <= 80, "{cold_kept} of 560 cold entries kept");
}

/// Growing evicts nothing; the cache then fills to the new capacity as entries
/// go in, and an entry heavier than the old shard but within the new one is
/// taken.
#[test]
fn growing_evicts_nothing_and_the_cache_fills_to_the_new_capacity() {
    let c = byte_cache(8_000);
    for key in 0..200u64 {
        c.insert(key, vec![0u8; 100]);
    }
    let before = (c.weight(), c.len());
    assert!(before.0 <= 8_000);

    c.set_capacity(32_000);
    assert_eq!((c.weight(), c.len()), before, "growing evicted");
    assert_eq!(c.shard_capacity(), 4_000);
    for key in 1_000..2_000u64 {
        c.insert(key, vec![0u8; 100]);
    }
    // Each of the 8 shards fills to within one entry of its 4,000 bytes.
    assert!(
        c.weight() > 32_000 - 8 * 100 && c.weight() <= 32_000,
        "{} bytes after filling",
        c.weight()
    );
    c.insert(5_000, vec![0u8; 3_000]);
    assert!(c.contains(&5_000), "an entry the grown shard can keep");
}

/// After a shrink, an entry heavier than the new shard is refused, and its
/// key's former value stays where it was, as for any oversized insert.
#[test]
fn after_a_shrink_an_entry_heavier_than_the_new_shard_is_refused() {
    let c = byte_cache(80_000);
    c.insert(1, vec![1u8; 100]);
    c.set_capacity(8_000);
    c.insert(1, vec![2u8; 5_000]);
    c.insert(2, vec![2u8; 5_000]);
    assert_eq!(c.get(&1), Some(vec![1u8; 100]), "the old value stays");
    assert_eq!(c.get(&2), None, "heavier than half the 8,000 bytes");
}

/// The values a shrink evicts are dropped once each, and those a reader
/// holds outlive the eviction.
#[test]
fn a_shrink_drops_each_evicted_value_once_and_spares_what_readers_hold() {
    use core::sync::atomic::{AtomicUsize, Ordering};

    let drops = alloc::sync::Arc::new(AtomicUsize::new(0));
    let c = ShardedCache::with_weighter(1_000, 1, 1024, CountedWeight, FxBuildHasher);
    for key in 0..10 {
        c.insert(
            key,
            alloc::sync::Arc::new(Counted {
                weight: 100,
                drops: alloc::sync::Arc::clone(&drops),
            }),
        );
    }
    let held = c.get(&0).expect("resident");

    c.set_capacity(0);
    assert_eq!((c.len(), c.weight()), (0, 0));
    assert_eq!(drops.load(Ordering::Relaxed), 9, "all but the held one");
    assert_eq!(held.weight, 100, "the reader's value is intact");
    drop(held);
    assert_eq!(drops.load(Ordering::Relaxed), 10);
}

/// Resizes racing each other and readers and writers leave every shard at
/// the capacity stored last, within it, and with its tallies agreeing with
/// what it holds.
#[cfg(feature = "std")]
#[test]
fn resizes_racing_reads_and_inserts_settle_on_the_last_capacity() {
    use std::sync::Arc;
    use std::thread;

    let cache = Arc::new(byte_cache(64_000));
    let workers: Vec<_> = (0..6u64)
        .map(|t| {
            let cache = Arc::clone(&cache);
            thread::spawn(move || {
                for i in 0..20_000u64 {
                    let key = (t * 7_919 + i) % 3_000;
                    if i % 3 == 0 {
                        cache.insert(key, vec![0u8; 64]);
                    } else if let Some(value) = cache.get(&key) {
                        assert_eq!(value, vec![0u8; 64], "a torn entry");
                    }
                }
            })
        })
        .collect();
    let resizers: Vec<_> = (0..2u64)
        .map(|t| {
            let cache = Arc::clone(&cache);
            thread::spawn(move || {
                for i in 0..500u64 {
                    cache.set_capacity(4_000 + ((i * 2 + t) % 16) * 4_000);
                }
            })
        })
        .collect();
    for handle in resizers.into_iter().chain(workers) {
        handle.join().expect("thread panicked");
    }

    assert_eq!(cache.shard_capacity(), cache.capacity().div_ceil(8));
    for shard in 0..cache.shards.len() {
        let (capacity, resident) = cache.shard_state(shard).expect("a shard of the cache");
        assert_eq!(capacity, cache.shard_capacity());
        assert!(resident <= capacity);
    }
    assert_eq!(cache.weight(), cache.len() as u64 * 64);
}

/// A key replaced over and over is found by every read made meanwhile, with
/// one of the values written: the new slot takes the old one's place in the
/// chain, so no read walks past both.
#[cfg(feature = "std")]
#[test]
fn a_read_racing_replaces_of_its_key_always_finds_a_value() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    let cache = Arc::new(ShardedCache::with_weighter(
        1 << 20,
        1,
        1024,
        LenWeighter,
        FxBuildHasher,
    ));
    // Neighbours in the one shard, so the key's chain is not it alone.
    for key in 0..64u64 {
        cache.insert(key, vec![0u8; 8]);
    }
    let done = Arc::new(AtomicBool::new(false));
    // Readers that have made their first read: the writer starts once all
    // have, so every reader reads while it writes however threads are run.
    let reading = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (cache, done, reading) =
                (Arc::clone(&cache), Arc::clone(&done), Arc::clone(&reading));
            thread::spawn(move || {
                let mut reads = 0u64;
                loop {
                    let found = cache.get(&7);
                    // Counted before the read is checked, so a reader whose
                    // first read fails still lets the writer start and the
                    // test end with its panic.
                    reads += 1;
                    if reads == 1 {
                        reading.fetch_add(1, Ordering::Relaxed);
                    }
                    let value = found.expect("the key is always resident");
                    assert_eq!(value.len(), 8, "a value of another length");
                    assert!(value.iter().all(|&byte| byte == value[0]), "a torn value");
                    if done.load(Ordering::Relaxed) {
                        return reads;
                    }
                }
            })
        })
        .collect();
    while reading.load(Ordering::Relaxed) < readers.len() {
        thread::yield_now();
    }
    for round in 0..50_000u32 {
        cache.insert(7, vec![round.to_le_bytes()[0]; 8]);
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.join().expect("reader panicked") > 0);
    }
    assert_eq!((cache.len(), cache.weight()), (64, 64 * 8));
}

/// Entries resident before a shard's table grows are found by every read
/// made while it grows: a read that walked links the rebuild moved looks
/// again instead of answering that the key is gone.
#[cfg(feature = "std")]
#[test]
fn a_read_racing_the_tables_growth_finds_what_was_resident() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    let cache = Arc::new(ShardedCache::with_weighter(
        1 << 30,
        1,
        1024,
        LenWeighter,
        FxBuildHasher,
    ));
    for key in 0..32u64 {
        cache.insert(key, vec![1u8; 8]);
    }
    let done = Arc::new(AtomicBool::new(false));
    // As above: the table grows only once every reader is reading.
    let reading = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..4u64)
        .map(|t| {
            let (cache, done, reading) =
                (Arc::clone(&cache), Arc::clone(&done), Arc::clone(&reading));
            thread::spawn(move || {
                let mut key = t;
                loop {
                    let found = cache.contains(&(key % 32));
                    if key == t {
                        reading.fetch_add(1, Ordering::Relaxed);
                    }
                    assert!(found, "key {} lost", key % 32);
                    key += 1;
                    if done.load(Ordering::Relaxed) {
                        return;
                    }
                }
            })
        })
        .collect();
    while reading.load(Ordering::Relaxed) < readers.len() {
        thread::yield_now();
    }
    // Doubles the buckets a dozen times over.
    for key in 1_000..60_000u64 {
        cache.insert(key, vec![2u8; 8]);
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().expect("reader panicked");
    }
    assert_eq!(cache.len(), 32 + 59_000);
}

/// Values read, replaced, removed and evicted from several threads at once
/// are each dropped once: by the writer that took the entry out, or by the
/// last reader that held its slot.
#[cfg(feature = "std")]
#[test]
fn values_under_concurrent_reads_and_writes_are_each_dropped_once() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    let drops = alloc::sync::Arc::new(AtomicUsize::new(0));
    let made = alloc::sync::Arc::new(AtomicUsize::new(0));
    // Two shards of 2,000: forty entries of 100 fill the cache, so inserts
    // evict throughout.
    let cache = alloc::sync::Arc::new(ShardedCache::with_weighter(
        4_000,
        2,
        1024,
        CountedWeight,
        FxBuildHasher,
    ));
    let workers: Vec<_> = (0..8u64)
        .map(|t| {
            let (cache, drops, made) = (
                alloc::sync::Arc::clone(&cache),
                alloc::sync::Arc::clone(&drops),
                alloc::sync::Arc::clone(&made),
            );
            thread::spawn(move || {
                for i in 0..20_000u64 {
                    let key = (t * 31 + i) % 97;
                    match (t + i) % 5 {
                        0 | 1 => {
                            made.fetch_add(1, Ordering::Relaxed);
                            cache.insert(
                                key,
                                alloc::sync::Arc::new(Counted {
                                    weight: 100,
                                    drops: alloc::sync::Arc::clone(&drops),
                                }),
                            );
                        }
                        2 | 3 => {
                            if let Some(value) = cache.get(&key) {
                                assert_eq!(value.weight, 100);
                            }
                        }
                        _ => cache.remove(&key),
                    }
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().expect("worker panicked");
    }

    assert_eq!(cache.weight(), cache.len() as u64 * 100);
    assert!(cache.weight() <= 4_000);
    assert_eq!(
        drops.load(Ordering::Relaxed) + cache.len(),
        made.load(Ordering::Relaxed),
        "every value not resident was dropped once"
    );
    drop(cache);
    assert_eq!(
        drops.load(Ordering::Relaxed),
        made.load(Ordering::Relaxed),
        "each value once"
    );
}

/// A shard that never fills keeps no more stale queue nodes than a small
/// multiple of what it holds, however often its entries are replaced: no
/// eviction pops them there.
#[test]
fn replacing_in_a_shard_that_never_fills_does_not_grow_its_queues() {
    let c = ShardedCache::with_weighter(1 << 20, 1, 1024, LenWeighter, FxBuildHasher);
    for round in 0..10_000u64 {
        c.insert(round % 4, vec![0u8; 8]);
    }
    let queued = c.queued_nodes(0).expect("one shard");
    assert!(
        queued <= 2 * 4 + 16 + 1,
        "{queued} nodes queued for 4 entries"
    );
}

/// A value of some weight that counts its drops.
struct Counted {
    weight: u64,
    drops: alloc::sync::Arc<core::sync::atomic::AtomicUsize>,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.drops
            .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    }
}

#[derive(Clone, Copy)]
struct CountedWeight;
impl Weighter<u64, alloc::sync::Arc<Counted>> for CountedWeight {
    fn weight(&self, _: &u64, v: &alloc::sync::Arc<Counted>) -> u64 {
        v.weight
    }
}

/// An insert that outweighs more residents than it holds in place evicts
/// every one of them and drops each once: the ones held in place and the
/// ones past them alike, and none of what stays.
#[test]
fn an_insert_evicting_more_than_it_holds_in_place_drops_each_once() {
    use core::sync::atomic::{AtomicUsize, Ordering};

    let drops = alloc::sync::Arc::new(AtomicUsize::new(0));
    let value = |weight| {
        alloc::sync::Arc::new(Counted {
            weight,
            drops: alloc::sync::Arc::clone(&drops),
        })
    };
    let c = ShardedCache::with_weighter(1_000, 1, 1024, CountedWeight, FxBuildHasher);
    for key in 0..20 {
        c.insert(key, value(50));
    }
    assert_eq!((c.len(), drops.load(Ordering::Relaxed)), (20, 0));

    // Twelve residents make room for it, more than are held in place.
    c.insert(100, value(600));
    let evicted = 20 + 1 - c.len();
    assert!(evicted > HELD, "{evicted} evicted");
    assert_eq!(drops.load(Ordering::Relaxed), evicted);
    assert!(c.weight() <= 1_000);

    drop(c);
    assert_eq!(drops.load(Ordering::Relaxed), 21, "each value once");
}
