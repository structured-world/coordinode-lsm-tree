// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! The read of a key batch through a version's levels as a machine: each
//! level is resolved from its staged plan, top down: every table's filter
//! blocks in one batch, then its index blocks, then its data blocks, and
//! answered from the blocks read, so on `io_uring` each batch is one
//! submission the kernel fans out across the underlying devices. A level
//! that cannot be resolved so is handed out whole as a job that resolves it
//! key by key. Like the level it drives, it never opens, reads or waits
//! itself.

use super::level_resolve::{LevelResolve, LevelStep};
use super::read_job::{Job, JobDone, ReadCtx, ReadSink};
use crate::table::at_hand::MemoryReads;
use crate::value::KeyVersion;
use alloc::vec::Vec;

/// What resolving a level key by key gives: the versions found, by key
/// index, and the keys left for the levels below, still sorted.
pub(super) type SerialLevel = (Vec<(usize, KeyVersion)>, Vec<(usize, u64)>);

enum State {
    /// No level is being read: the next one starts on the next pump.
    Between,
    /// A level is resolved from its staged plan, held in `staged`.
    Staged,
    /// A level is resolved key by key, by a job handed out; `None` until the
    /// job is back.
    Serial(Option<crate::Result<SerialLevel>>),
    Over,
}

/// The read of the keys of `remaining` through the levels of the read's
/// version, keeping per key the newest version the first level holding it
/// has.
pub(super) struct TablesRead<'a, K> {
    ctx: &'a ReadCtx<K>,
    /// The next level to read.
    next: usize,
    /// `(key index, filter hash)` of the keys no level above answered, in key
    /// order and each once; held by the level being read while it is.
    remaining: Vec<(usize, u64)>,
    /// Every key the level being read was asked for, when the cache told some
    /// of them: only the others are in `remaining` until the level is over.
    level_keys: Option<Vec<(usize, u64)>>,
    state: State,
    /// The level resolved from its staged plan, while one is.
    staged: Option<LevelResolve<'a, K>>,
}

impl<'a, K: AsRef<[u8]>> TablesRead<'a, K> {
    /// The read of the keys of `remaining` (indices into the read's keys with
    /// their filter hashes), in key order and each once.
    pub(super) const fn new(ctx: &'a ReadCtx<K>, remaining: Vec<(usize, u64)>) -> Self {
        Self {
            ctx,
            next: 0,
            remaining,
            level_keys: None,
            state: State::Between,
            staged: None,
        }
    }

    /// Moves the read on as far as what is back takes it, keeping in
    /// `results` the newest version per key the first level holding it has,
    /// and asking `out` for the work it needs next; `Some` once every level
    /// is read and nothing is out, with the first failure of a level resolved
    /// key by key (the staged resolve hands its own failures to that resolve
    /// rather than reporting them).
    pub(super) fn pump(
        &mut self,
        results: &mut [Option<KeyVersion>],
        out: &mut impl ReadSink<'a>,
    ) -> Option<crate::Result<()>> {
        loop {
            match &mut self.state {
                State::Between => {
                    // The keys the level above was not staged for go on with
                    // those it did not answer, in key order.
                    if let Some(mut keys) = self.level_keys.take() {
                        keys.retain(|&(idx, _)| results.get(idx).is_some_and(Option::is_none));
                        self.remaining = keys;
                    }
                    let level = match self.ctx.version().level(self.next) {
                        Some(level) if !self.remaining.is_empty() => {
                            // Most levels of a tree may hold nothing: one
                            // costs no look at the keys.
                            if level.is_empty() {
                                self.next += 1;
                                continue;
                            }
                            level
                        }
                        _ => {
                            self.state = State::Over;
                            return Some(Ok(()));
                        }
                    };
                    // The keys still to resolve have no answer yet, so a level
                    // handed back is restored by clearing theirs.
                    debug_assert!(
                        self.remaining
                            .iter()
                            .all(|&(idx, _)| results.get(idx).is_some_and(Option::is_none))
                    );
                    let not_told = super::level_at_hand::resolve_at_hand(
                        level,
                        self.next,
                        &self.remaining,
                        &super::level_at_hand::Lookup {
                            keys: &self.ctx.keys,
                            comparator: self.ctx.comparator.as_ref(),
                            seqno: self.ctx.seqno,
                        },
                        results,
                        &mut MemoryReads::of_level(out.reads_in_memory(), self.remaining.len()),
                    );
                    let asked = core::mem::take(&mut self.remaining);
                    if not_told.answered == asked.len() {
                        self.state = State::Over;
                        return Some(Ok(()));
                    }
                    if not_told.keys.len() < asked.len() {
                        self.level_keys = Some(asked);
                        if not_told.keys.is_empty() {
                            self.next += 1;
                            continue;
                        }
                    }
                    self.staged = Some(LevelResolve::new(
                        level,
                        not_told,
                        &self.ctx.keys,
                        self.ctx.comparator.as_ref(),
                        self.ctx.seqno,
                        self.ctx.metadata_budget,
                    ));
                    self.next += 1;
                    self.state = State::Staged;
                }
                State::Staged => {
                    let Some(level) = &mut self.staged else {
                        unreachable!("a staged level is held while it is read");
                    };
                    let resolved = match level.pump(results, out) {
                        LevelStep::Pending => return None,
                        LevelStep::Resolved => true,
                        LevelStep::Serial => false,
                    };
                    let Some(level) = self.staged.take() else {
                        unreachable!("matched above");
                    };
                    self.state = State::Between;
                    self.remaining = level.into_remaining();
                    if !resolved {
                        // The level is resolved key by key, from no answer:
                        // the staged resolve cleared what it had set. A table
                        // the staged resolve could not plan may be one this
                        // never reads (a key an earlier level-0 run holds at
                        // the read's ceiling skips the later runs), so it fails
                        // only where a key-by-key read would; either way the
                        // level is answered, never skipped for a lower one.
                        out.job(Job::Serial {
                            level: self.next - 1,
                            remaining: core::mem::take(&mut self.remaining),
                        });
                        self.state = State::Serial(None);
                        return None;
                    }
                }
                State::Serial(None) => return None,
                State::Serial(Some(_)) => {
                    if let Err(error) = self.take_serial(results) {
                        return Some(Err(error));
                    }
                }
                State::Over => return Some(Ok(())),
            }
        }
    }

    /// Takes what a level resolved key by key gave, and leaves the read
    /// between levels, or over if that failed.
    #[cold]
    #[inline(never)]
    fn take_serial(&mut self, results: &mut [Option<KeyVersion>]) -> crate::Result<()> {
        let State::Serial(Some(result)) = core::mem::replace(&mut self.state, State::Over) else {
            unreachable!("called with a level back");
        };
        let (found, remaining) = result?;
        for (idx, item) in found {
            if let Some(slot) = results.get_mut(idx) {
                *slot = Some(item);
            }
        }
        self.remaining = remaining;
        self.state = State::Between;
        Ok(())
    }

    /// Takes back a finished job, asking `out` for the work it unblocks.
    pub(super) fn job_done(&mut self, done: JobDone, out: &mut impl ReadSink<'a>) {
        match (&mut self.state, &mut self.staged, done) {
            (State::Serial(slot @ None), _, JobDone::Serial { result }) => *slot = Some(result),
            (State::Staged, Some(level), done) => level.job_done(done, out),
            _ => debug_assert!(false, "a job handed back to a read that did not ask for it"),
        }
    }

    /// Takes back a finished block read.
    pub(super) fn read_done(&mut self, done: crate::fs::ReadDone) {
        if let Some(level) = &mut self.staged {
            level.read_done(done);
        } else {
            debug_assert!(
                false,
                "a read handed back to a read that did not ask for it"
            );
        }
    }
}
