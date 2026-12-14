// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Models of the table's slot protocol, run by loom over every order its
//! threads can take (`RUSTFLAGS="--cfg loom"`, see the CI job): a reader's
//! hold against a replace, a removal, the slot's reuse and an eviction's
//! exchanges; writers of one bucket; the free list's pops and pushes.

use super::{FIRST_BUCKETS, Node, Queue, Table, bucket_of};
use crate::sharded_cache::Evicted;
use loom::sync::Arc;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::thread;

/// A value that counts its drops.
struct Val {
    id: u64,
    drops: Arc<AtomicUsize>,
}

impl Drop for Val {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn val(id: u64, drops: &Arc<AtomicUsize>) -> Val {
    Val {
        id,
        drops: Arc::clone(drops),
    }
}

/// Every key of these models hashes to the one bucket, so the writers and
/// the reader meet on one chain.
const HASH: u64 = 7;

/// A hash of another bucket than [`HASH`]'s, for writers that must not
/// meet on one bucket.
fn other_hash() -> u64 {
    let mask = FIRST_BUCKETS - 1;
    (0..64)
        .find(|&hash| bucket_of(hash, mask) != bucket_of(HASH, mask))
        .expect("a hash of another bucket")
}

fn insert(table: &Table<u64, Val>, key: u64, value: Val) -> Node {
    insert_at(table, HASH, key, value)
}

fn insert_at(table: &Table<u64, Val>, hash: u64, key: u64, value: Val) -> Node {
    let bucket = table.bucket(hash, true).expect("a waiting writer");
    bucket.insert(hash, key, value, 1, 0, Queue::Small)
}

fn remove(table: &Table<u64, Val>, key: u64) {
    let mut evicted = Evicted::new();
    let bucket = table.bucket(HASH, true).expect("a waiting writer");
    if let Some(link) = bucket.find(HASH, &key) {
        bucket.remove(link, &mut evicted);
    }
    drop(bucket);
    drop(evicted);
}

/// A reader holding the value of a key that a writer replaces keeps it
/// whole until it lets go, finds the old value or the new one and no other,
/// and the old one is dropped exactly once, by whichever of the two is last.
#[test]
fn a_held_value_outlives_its_replacement_and_drops_once() {
    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let table = Arc::new(Table::new());
        insert(&table, 1, val(1, &drops));

        let reader = {
            let (table, drops) = (Arc::clone(&table), Arc::clone(&drops));
            thread::spawn(move || {
                // The key stays resident through the replace: a miss is a bug.
                let held = table.pin(HASH, &1, true).expect("the key, old or new");
                let id = held.value().id;
                assert!(id == 1 || id == 2, "found value {id}");
                if id == 1 {
                    assert_eq!(drops.load(Ordering::SeqCst), 0, "dropped while held");
                }
            })
        };

        let mut evicted = Evicted::new();
        {
            let bucket = table.bucket(HASH, true).expect("a waiting writer");
            let old = bucket.find(HASH, &1).expect("resident");
            bucket.replace(old, 1, val(2, &drops), 1, 0, Queue::Small, &mut evicted);
        }
        drop(evicted);
        reader.join().expect("reader");

        assert_eq!(drops.load(Ordering::SeqCst), 1, "the old value once");
        let held = table.pin(HASH, &1, false).expect("resident");
        assert_eq!(held.value().id, 2);
    });
}

/// A slot freed by a removal and taken for another key of the same bucket
/// never shows a reader of the first key the second's value: the reader
/// finds the first key's value, held whole, or nothing.
#[test]
fn a_reused_slot_never_answers_for_the_key_it_held_before() {
    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let table = Arc::new(Table::new());
        insert(&table, 1, val(1, &drops));

        let reader = {
            let (table, drops) = (Arc::clone(&table), Arc::clone(&drops));
            thread::spawn(move || {
                if let Some(held) = table.pin(HASH, &1, true) {
                    assert_eq!(held.value().id, 1, "another key's value");
                    assert_eq!(drops.load(Ordering::SeqCst), 0, "dropped while held");
                }
            })
        };

        remove(&table, 1);
        insert(&table, 2, val(2, &drops));
        reader.join().expect("reader");

        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(table.pin(HASH, &1, false).is_none());
        assert_eq!(table.pin(HASH, &2, false).expect("resident").value().id, 2);
    });
}

/// An eviction holding a small-queue node, promoting the entry while a
/// reader raises its frequency or taking it out when it finds none, leaves
/// the entry either in the main queue or gone, its value dropped once.
#[test]
fn an_eviction_and_a_reader_agree_on_the_entry() {
    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let table = Arc::new(Table::new());
        let node = insert(&table, 1, val(1, &drops));

        let reader = {
            let table = Arc::clone(&table);
            thread::spawn(move || {
                if let Some(held) = table.pin(HASH, &1, true) {
                    assert_eq!(held.value().id, 1);
                }
            })
        };

        let mut evicted = Evicted::new();
        let mut promoted = false;
        while let Some((freq, queue)) = table.state(node) {
            assert_eq!(queue, Queue::Small, "only this writer moves the entry");
            if freq > 0 {
                if table.exchange(node, (freq, Queue::Small), (0, Queue::Main)) {
                    promoted = true;
                    break;
                }
                continue;
            }
            let bucket = table.bucket_of_node(node, true).expect("live");
            let (queue, weight) = bucket.remove(node.link, &mut evicted);
            assert_eq!((queue, weight), (Queue::Small, 1));
            break;
        }
        drop(evicted);
        reader.join().expect("reader");

        if promoted {
            // The reader may have raised the frequency since.
            assert!(matches!(table.state(node), Some((_, Queue::Main))));
            assert_eq!(drops.load(Ordering::SeqCst), 0);
        } else {
            assert!(table.state(node).is_none());
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        }
    });
}

/// An eviction promoting an entry to the main queue moves that entry's
/// bytes between the tallies, even when a writer removes it and takes its
/// slot for a heavier entry meanwhile: the removal discounts the entry's own
/// weight, and the promotion must carry that weight, not the next entry's.
#[test]
fn a_promotion_carries_the_weight_of_the_entry_it_promoted() {
    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let table = Arc::new(Table::new());
        let node = {
            let bucket = table.bucket(HASH, true).expect("a waiting writer");
            bucket.insert(HASH, 1, val(1, &drops), 1, 1, Queue::Small)
        };

        let writer = {
            let (table, drops) = (Arc::clone(&table), Arc::clone(&drops));
            thread::spawn(move || {
                remove(&table, 1);
                let bucket = table.bucket(HASH, true).expect("a waiting writer");
                bucket.insert(HASH, 2, val(2, &drops), 2, 0, Queue::Small);
            })
        };

        if let Some(weight) = table.exchange_weighed(node, (1, Queue::Small), (0, Queue::Main)) {
            assert_eq!(weight, 1, "the promoted entry's weight");
        }
        writer.join().expect("writer");
    });
}

/// Two writers inserting into one bucket, one taking a slot off the free
/// list, both leave their entry in the chain. A writer waiting on the bucket
/// only reads its head: when it set the lock bit with a read-modify-write,
/// the write could land after the holder's store of the new head and put
/// the old head back.
#[test]
fn writers_of_one_bucket_both_land() {
    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let table = Arc::new(Table::new());
        // A freed slot on the free list for one of the two to take.
        insert(&table, 9, val(9, &drops));
        remove(&table, 9);

        let other = {
            let (table, drops) = (Arc::clone(&table), Arc::clone(&drops));
            thread::spawn(move || insert(&table, 2, val(2, &drops)))
        };
        insert(&table, 1, val(1, &drops));
        other.join().expect("writer");

        assert_eq!(table.len(), 2);
        assert_eq!(table.pin(HASH, &1, false).expect("resident").value().id, 1);
        assert_eq!(table.pin(HASH, &2, false).expect("resident").value().id, 2);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    });
}

/// A removal pushing a slot onto the free list while an insert into another
/// bucket pops it loses no slot and hands none out twice: the insert's entry
/// and the other resident one are both found afterwards. The two writers
/// hold buckets of their own, so their pushes and pops interleave.
#[test]
fn a_push_racing_a_pop_of_the_free_list_hands_no_slot_out_twice() {
    loom::model(|| {
        let other = other_hash();
        let drops = Arc::new(AtomicUsize::new(0));
        let table = Arc::new(Table::new());
        insert(&table, 9, val(9, &drops));
        insert(&table, 8, val(8, &drops));
        insert(&table, 7, val(7, &drops));
        remove(&table, 9);

        let remover = {
            let table = Arc::clone(&table);
            thread::spawn(move || remove(&table, 8))
        };
        insert_at(&table, other, 1, val(1, &drops));
        remover.join().expect("remover");
        insert_at(&table, other, 2, val(2, &drops));

        assert_eq!(table.len(), 3);
        assert_eq!(table.pin(HASH, &7, false).expect("resident").value().id, 7);
        for key in [1, 2] {
            assert_eq!(
                table.pin(other, &key, false).expect("resident").value().id,
                key
            );
        }
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    });
}
