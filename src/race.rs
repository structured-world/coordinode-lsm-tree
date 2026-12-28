// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Two threads run against each other, for the tests of what they share.

use core::sync::atomic::{AtomicUsize, Ordering};

/// Runs `a` and `b` at once, released together, `rounds` times: each round on
/// what `set_up` makes for the two, `check` given what they return.
///
/// One thread runs `a` in every round. The emulator a cross target's tests run
/// under keeps about 250 KiB of each thread that ever ran, so a thread a round
/// takes gigabytes over tens of thousands of them.
pub(crate) fn race_rounds<A: Send, B, X: Send, Y, E: From<std::io::Error>>(
    rounds: usize,
    set_up: impl Fn() -> Result<(A, B), E>,
    a: impl Fn(A) -> X + Send,
    b: impl Fn(B) -> Y,
    check: impl Fn(X, Y) -> Result<(), E>,
) -> Result<(), E> {
    let arrived = &AtomicUsize::new(0);
    // Only a panic ends the other thread early, and the scope passes it on.
    let stopped = || std::io::Error::other("the other thread stopped");
    std::thread::scope(|scope| {
        let (to, jobs) = std::sync::mpsc::channel();
        let (done, results) = std::sync::mpsc::channel();
        scope.spawn(move || {
            for (round, job) in jobs.into_iter().enumerate() {
                meet(arrived, round, true);
                if done.send(a(job)).is_err() {
                    return;
                }
            }
        });
        for round in 0..rounds {
            let (for_a, for_b) = set_up()?;
            to.send(for_a).map_err(|_| stopped())?;
            meet(arrived, round, false);
            let from_b = b(for_b);
            check(results.recv().map_err(|_| stopped())?, from_b)?;
        }
        Ok(())
    })
}

/// Holds the two threads of a race until both are here in `round`, then lets
/// them go with one of them `round`'s few steps behind: over the rounds each
/// thread's steps meet all of the other's. Waits on an atomic, as a wakeup by
/// the system comes later than a short operation takes, and not for long: on a
/// busy host the other thread may have no core to come on, and the round then
/// runs in whatever order the scheduler gives it.
fn meet(arrived: &AtomicUsize, round: usize, first: bool) {
    arrived.fetch_add(1, Ordering::AcqRel);
    for _ in 0..1_024 {
        if arrived.load(Ordering::Acquire) >= 2 * (round + 1) {
            break;
        }
        core::hint::spin_loop();
    }
    if round.is_multiple_of(2) == first {
        // Steps of about a nanosecond, finer than a spin hint.
        for step in 0..round / 2 % 512 {
            core::hint::black_box(step);
        }
    }
}
