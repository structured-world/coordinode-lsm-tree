use super::*;

/// Makes `reads` reads of one batch from a device nothing is known of, all
/// held, and returns how many were plain.
fn batch(streak: &HeldStreak, reads: u32) -> u32 {
    batch_on(streak, false, reads)
}

fn batch_on(streak: &HeldStreak, solid: bool, reads: u32) -> u32 {
    let mut batch = HeldReads::default();
    let mut plain = 0;
    for _ in 0..reads {
        if batch.next_is_plain() {
            plain += 1;
        } else {
            batch.note(streak, solid, true);
        }
    }
    plain
}

/// Until as many reads in a row were held as pay for being wrong, every read
/// is told not to wait; from then on one in eight is, the first of each batch
/// among them. Guards the bound on what reading blindly can lose.
#[test]
fn reads_are_plain_but_for_one_in_eight_after_a_long_streak() {
    for (solid, enough) in [(false, UNLIKELY_AFTER), (true, UNLIKELY_AFTER_SOLID)] {
        let streak = HeldStreak::default();
        let mut told = 0;
        let mut first = HeldReads::default();
        while !streak.is_long(solid) {
            assert!(!first.next_is_plain(), "after {told} reads");
            first.note(&streak, solid, true);
            told += 1;
        }
        assert!(told >= enough, "{told} reads were enough");

        assert_eq!(batch_on(&streak, solid, 1), 0);
        assert_eq!(batch_on(&streak, solid, 8), 7);
        assert_eq!(batch_on(&streak, solid, 10), 8);
        assert_eq!(batch_on(&streak, solid, 1_000), 875);
    }
}

/// The bound grows with what a wait costs: telling that many reads at 0.2 us
/// each costs what one read in eight waiting would.
#[test]
fn the_streak_wanted_is_what_eight_waits_cost_in_told_reads() {
    for wait_ns in [0, 200, 100_000, 10_000_000] {
        let reads = unlikely_after(core::hint::black_box(wait_ns));
        assert_eq!(reads * 200, PROBE_EVERY * wait_ns);
    }
}

/// A streak long enough for a device that does not seek is not for one that
/// may: a wait there costs ten times as much.
#[test]
fn a_device_that_may_seek_takes_a_longer_streak() {
    let streak = HeldStreak::default();
    streak.add(UNLIKELY_AFTER_SOLID);
    assert_eq!(batch_on(&streak, true, 8), 7);
    assert_eq!(batch_on(&streak, false, 8), 0);
}

/// One read that would have waited ends the streak for every batch: none reads
/// blindly until another one is as long.
#[test]
fn a_read_that_would_wait_ends_the_streak() {
    let streak = HeldStreak::default();
    streak.add(UNLIKELY_AFTER);
    let mut reads = HeldReads::default();
    assert!(!reads.next_is_plain(), "the first read of a batch tells");
    reads.note(&streak, true, false);

    assert!(!streak.is_long(true));
    assert!(!reads.next_is_plain());
    assert_eq!(batch(&streak, 1_000), 0);
}

/// Batches of a single read count too: without it a load of small batches
/// would pay for telling for ever.
#[test]
fn a_streak_grows_by_batches_of_any_size() {
    for size in [1, 2, 10] {
        let streak = HeldStreak::default();
        for _ in 0..100 {
            batch(&streak, size);
        }
        let counted = streak.0.load(Relaxed);
        assert!(counted >= 100, "{counted} of {size} a batch");
        assert!(counted <= 100 * size, "{counted} of {size} a batch");
    }
}

/// Once long, the streak is not written by reads that are held, so threads
/// reading at once do not pass its line between them.
#[test]
fn a_long_streak_is_left_as_it_is_by_held_reads() {
    let streak = HeldStreak::default();
    streak.add(UNLIKELY_AFTER);
    batch(&streak, 1_000);
    assert_eq!(streak.0.load(Relaxed), UNLIKELY_AFTER);
}

/// A plain read answers with the bytes a told one does, and a file that ends
/// first is not answered from: the caller's own read reports it.
#[test]
fn a_plain_read_returns_the_bytes_or_nothing() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("bytes");
    std::fs::write(&path, b"0123456789")?;
    let file = std::fs::File::open(&path)?;
    let streak = HeldStreak::default();
    let mut reads = HeldReads { told: 0, plain: 3 };

    let read = reads.read(&streak, false, &file, 2, 5, UnfilledSlice::new);
    assert_eq!(read.as_deref(), Some(&b"23456"[..]));
    assert!(
        reads
            .read(&streak, false, &file, 8, 5, UnfilledSlice::new)
            .is_none()
    );
    assert!(
        reads
            .read(&streak, false, &file, 50, 5, UnfilledSlice::new)
            .is_none()
    );
    assert_eq!(reads.plain, 0, "all three were plain");
    Ok(())
}
