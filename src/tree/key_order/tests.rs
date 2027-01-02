// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

#![expect(
    clippy::indexing_slicing,
    reason = "a place in the batch out of bounds fails the test that found it"
)]

use super::{head_at, sort_unique};
use crate::comparator::{DefaultUserComparator, UserComparator};
use alloc::collections::BTreeSet;
use core::cmp::Ordering;

/// Orders keys backwards, so a batch sorted by its bytes is in no order.
struct Backwards;

impl UserComparator for Backwards {
    fn name(&self) -> &'static str {
        "backwards"
    }

    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        b.cmp(a)
    }
}

/// Sorts `keys` as a batch and checks it against a sort of the keys
/// themselves: each key once, with its own hash, and every place left out
/// paired with one that is read and holds the same key, the first that does.
fn check(keys: &[Vec<u8>], comparator: &dyn UserComparator) {
    let hash = |idx: usize| idx as u64 ^ 0xA5A5;
    let mut batch: Vec<(usize, u64)> = (0..keys.len()).map(|idx| (idx, hash(idx))).collect();
    let twins = sort_unique(&mut batch, keys, comparator);

    let mut expected: Vec<&Vec<u8>> = keys.iter().collect();
    expected.sort_by(|a, b| comparator.compare(a, b));
    expected.dedup();
    let sorted: Vec<&Vec<u8>> = batch.iter().map(|&(idx, _)| &keys[idx]).collect();
    assert_eq!(sorted, expected);
    assert!(batch.iter().all(|&(idx, of)| of == hash(idx)));

    let read: BTreeSet<usize> = batch.iter().map(|&(idx, _)| idx).collect();
    for twin in &twins {
        assert_eq!(keys[twin.idx], keys[twin.read_as]);
        assert!(read.contains(&twin.read_as), "{twin:?} is read");
        assert!(twin.read_as < twin.idx, "{twin:?} is read for the first");
    }
    let places: BTreeSet<usize> = read
        .iter()
        .copied()
        .chain(twins.iter().map(|twin| twin.idx))
        .collect();
    assert_eq!(places.len(), keys.len(), "every place is accounted for");
    assert_eq!(batch.len() + twins.len(), keys.len(), "and only once");
}

fn check_both(keys: &[Vec<u8>]) {
    check(keys, &DefaultUserComparator);
    check(keys, &Backwards);
}

#[test]
fn keys_in_any_order_come_out_sorted_and_once() {
    let numbered = |i: u32| format!("user:{:06}:row", i * 377 % 1_000).into_bytes();
    check_both(&[]);
    check_both(&[b"one".to_vec()]);
    check_both(&(0..1_000).map(numbered).collect::<Vec<_>>());
    // Twice over: every key has a twin.
    check_both(&(0..2_000).map(numbered).collect::<Vec<_>>());
    let mut sorted: Vec<Vec<u8>> = (0..1_000).map(numbered).collect();
    sorted.sort();
    check_both(&sorted);
    sorted.reverse();
    check_both(&sorted);
}

/// Two keys asked in turn, more often than a small sort keeps in order: each
/// is read for the first of its places, whose failure the batch reports.
#[test]
fn a_key_asked_again_is_read_for_its_first_place() {
    let keys: Vec<Vec<u8>> = (0..64).map(|i| vec![b'a' + i % 2]).collect();
    check_both(&keys);
}

/// A key that is a prefix of another, or differs from it by zero bytes at its
/// end, has an equal head: the numbers do not tell them, the keys do.
#[test]
fn keys_a_head_cannot_tell_are_ordered_by_their_bytes() {
    let mut keys: Vec<Vec<u8>> = (0..40).map(|n| vec![0; (n * 7) % 40]).collect();
    check_both(&keys);
    for n in 0..40 {
        let mut key = b"abcdefgh".to_vec();
        key.resize(8 + (n * 11) % 40, 0);
        keys.push(key);
    }
    check_both(&keys);
}

/// One key far from the rest leaves no shared prefix, and the first eight
/// bytes of the others are then equal: they are told by the bytes after.
#[test]
fn a_stray_key_does_not_disorder_the_ones_sharing_a_prefix() {
    let mut keys: Vec<Vec<u8>> = (0..500)
        .map(|i| format!("tenant-0001/table-07/{:05}", i * 211 % 500).into_bytes())
        .collect();
    keys.push(b"z".to_vec());
    keys.push(Vec::new());
    check_both(&keys);
}

/// Each key leaves the shared prefix eight bytes after the one before it: one
/// level of heads a key, more than the sort goes down.
#[test]
fn keys_parting_one_at_a_time_are_sorted_past_the_depth_bound() {
    let keys: Vec<Vec<u8>> = (0..64)
        .map(|n| {
            let mut key = vec![b'a'; (n * 37 % 64) * 8];
            key.push(b'b');
            key
        })
        .collect();
    check_both(&keys);
}

#[test]
fn pseudo_random_keys_over_a_small_alphabet_match_the_plain_sort() {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    for _ in 0..300 {
        let count = next(80);
        let keys: Vec<Vec<u8>> = (0..count)
            .map(|_| {
                let len = next(24);
                (0..len)
                    .map(|_| match next(3) {
                        0 => 0,
                        1 => 1,
                        _ => 0xFF,
                    })
                    .collect()
            })
            .collect();
        check_both(&keys);
    }
}

#[test]
fn a_head_past_the_end_of_a_key_is_filled_with_zeros() {
    assert_eq!(head_at(b"abcdefghij", 1), u64::from_be_bytes(*b"bcdefghi"));
    assert_eq!(head_at(b"abc", 1), u64::from_be_bytes(*b"bc\0\0\0\0\0\0"));
    assert_eq!(head_at(b"abc", 3), 0);
    assert_eq!(head_at(b"abc", 9), 0);
}
