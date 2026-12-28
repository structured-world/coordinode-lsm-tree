// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::{AskWhen, CHUNK_BITS, MOST_BYTES, MOST_CHUNKS, REQUEST_BYTES, ReadStreams};
use core::ops::Range;
use test_log::test;

const CHUNK: u32 = 64 * 1_024;

/// The chunks asked for ahead of `read`, which waits, in chunks of `size`.
fn asked_of(
    streams: &ReadStreams,
    value: u64,
    read: Range<u32>,
    count: u32,
    size: u32,
) -> Option<Range<u32>> {
    let ahead = streams.note(value, &read, true, count, size)?;
    streams.asked(value, read.end - 1, ahead.chunks.end);
    Some(ahead.chunks)
}

fn asked(streams: &ReadStreams, value: u64, read: Range<u32>, count: u32) -> Option<Range<u32>> {
    asked_of(streams, value, read, count, CHUNK)
}

/// Chunks read in order are asked for ahead of the reader, each once, up to
/// the value's last and never further ahead than the bound.
#[test]
fn chunks_read_in_order_are_each_asked_for_once() {
    let streams = ReadStreams::new();
    let mut next = None;
    for chunk in 0..100 {
        let Some(ahead) = asked(&streams, 7, chunk..chunk + 1, 100) else {
            continue;
        };
        assert!(ahead.start > chunk, "{ahead:?} at {chunk}");
        assert!(ahead.end - chunk - 1 <= MOST_BYTES / CHUNK);
        assert!(next.is_none_or(|next| next == ahead.start), "{ahead:?}");
        next = Some(ahead.end);
    }
    assert_eq!(next, Some(100));
}

/// What is asked for at once a reader waits for as a whole when it catches up
/// with it: no more than twice what it took itself, or than what costs a device
/// as much to come to as to read. All that may be is still ahead of it.
#[test]
fn a_request_ahead_is_little_more_than_the_reader_took() {
    for (chunk, step) in [
        (256 << 10, 1),
        (256 << 10, 2),
        (64 << 10, 1),
        (64 << 10, 3),
        (4 << 10, 1),
    ] {
        let streams = ReadStreams::new();
        let most = (MOST_BYTES / chunk).min(MOST_CHUNKS);
        let at_once = (2 * step).max(REQUEST_BYTES / chunk);
        let mut end = 0;
        for read in 0..400 {
            let from = read * step;
            let ahead = asked_of(&streams, 7, from..from + step, 10_000, chunk);
            if let Some(ahead) = ahead {
                assert!(ahead.len() <= at_once as usize, "{ahead:?} by {step}");
                end = ahead.end;
            }
            if read >= most {
                assert!(
                    end + at_once > from + step + most,
                    "{end} at {from} by {step}"
                );
            }
        }
    }
}

/// Whether the page cache holds the file is looked at until something is known
/// of it; found held, chunks are asked for only by a read that waits, and once
/// some were asked for, by the next reads at once, until none is ahead.
#[test]
fn a_reader_that_never_waits_is_asked_for_nothing() {
    let streams = ReadStreams::new();
    assert_eq!(streams.note(7, &(0..1), true, 100, CHUNK), None);
    let when = |at: u32| {
        streams
            .note(7, &(at..at + 1), true, 100, CHUNK)
            .map(|ahead| ahead.when)
    };
    assert_eq!(when(1), Some(AskWhen::UnlessHeld));
    assert_eq!(
        when(2),
        Some(AskWhen::UnlessHeld),
        "nothing was found of it"
    );
    streams.found_held(7, 2);
    for at in 3..50 {
        assert_eq!(when(at), Some(AskWhen::OnceItWaits), "{at}");
    }
    streams.asked(7, 49, 52);
    assert_eq!(when(50), Some(AskWhen::Now));
    assert_eq!(when(51), Some(AskWhen::Now));
    assert_eq!(when(52), Some(AskWhen::UnlessHeld), "none is left ahead");
}

/// Where a file refuses the reads that tell whether they wait, trying one tells
/// nothing: from then on it is looked up, for a value found held before too.
#[test]
fn a_reader_whose_file_refuses_to_say_is_looked_up() {
    let streams = ReadStreams::new();
    let when = |value, at| {
        streams
            .note(value, &(at..at + 1), true, 99, 256 << 10)
            .map(|ahead| ahead.when)
    };
    assert_eq!(when(7, 0), None);
    assert_eq!(when(7, 1), Some(AskWhen::UnlessHeld));
    streams.found_held(7, 1);
    assert_eq!(when(7, 2), Some(AskWhen::OnceItWaits));
    streams.refused();
    for at in 3..9 {
        assert_eq!(when(7, at), Some(AskWhen::UnlessHeld), "{at}");
        streams.found_held(7, at);
    }
}

/// A read of the chunk read last changes nothing: small ranges of one chunk
/// neither end the run nor ask again.
#[test]
fn ranges_within_a_chunk_keep_the_run() {
    let streams = ReadStreams::new();
    for _ in 0..3 {
        assert_eq!(asked(&streams, 7, 0..1, 9), None);
    }
    assert_eq!(asked(&streams, 7, 1..2, 9), Some(2..4));
    assert_eq!(asked(&streams, 7, 1..2, 9), None);
    // A range from the last chunk into the next goes on too.
    assert_eq!(asked(&streams, 7, 1..3, 9), Some(4..6));
}

/// A read that lands elsewhere, back or ahead, ends the run.
#[test]
fn a_jump_ends_the_run() {
    for jump in [0..1, 5..6, 8..9] {
        let streams = ReadStreams::new();
        assert_eq!(asked(&streams, 7, 2..3, 9), None);
        assert_eq!(asked(&streams, 7, 3..4, 9), Some(4..6));
        assert_eq!(asked(&streams, 7, jump.clone(), 9), None, "{jump:?}");
        assert_eq!(asked(&streams, 7, 3..4, 9), None, "{jump:?}");
    }
}

/// Values followed at once do not end each other's runs, and one in a slot
/// taken over starts anew.
#[test]
fn each_value_has_a_run_of_its_own() {
    let streams = ReadStreams::new();
    let (a, b, same_slot) = (1 | 1 << 50, 2 | 1 << 50, 1 | 1 << 51);
    assert_eq!(asked(&streams, a, 0..1, 9), None);
    assert_eq!(asked(&streams, b, 4..5, 9), None);
    assert_eq!(asked(&streams, a, 1..2, 9), Some(2..4));
    assert_eq!(asked(&streams, same_slot, 2..3, 9), None);
    assert_eq!(asked(&streams, a, 2..3, 9), None);
}

/// Neither an empty range, nor a chunk past what a slot counts, nor a chunk
/// size out of any writer's range is followed or panics.
#[test]
fn what_a_slot_cannot_hold_is_not_followed() {
    let streams = ReadStreams::new();
    assert_eq!(asked(&streams, 7, 0..0, 9), None);
    let far = 1 << CHUNK_BITS;
    assert_eq!(asked(&streams, 7, far - 2..far - 1, u32::MAX), None);
    assert_eq!(asked(&streams, 7, far - 1..far, u32::MAX), None);
    assert_eq!(asked(&streams, 7, u32::MAX - 1..u32::MAX, u32::MAX), None);
    for size in [0, u32::MAX] {
        assert_eq!(streams.note(9, &(0..1), true, 9, size), None);
        assert!(streams.note(9, &(1..2), true, 9, size).is_some());
    }
}
