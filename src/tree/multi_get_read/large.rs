// Copyright (c) 2026-present, Dmitry Prudnikov
// This source code is licensed under the Apache 2.0 License
// (found in the LICENSE-APACHE file in the repository)

//! Large separated values of a batch that the page cache holds: copied out of
//! it and checked by the caller, with the help of other threads while
//! processors are idle.

use crate::UserValue;
use crate::blob_tree::{BlobSource, ValueRead};
use crate::fs::FsFile;
use crate::slice::{ReservedSlice, UnfilledSlice};
use crate::version::Version;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

/// The smallest value read here: handing one over is lost in its copy.
pub(super) const MIN_LEN: usize = 64 << 10;

/// The fewest bytes there are for each thread. One takes about 230 us to set
/// to work, and the copy 167 us a MiB into memory at hand and more into fresh
/// memory (measured on Linux 7.3): a second pays from 2.8 MiB of both on, and
/// each further one from less than its share.
const MIN_SHARE: usize = 2 << 20;

/// A value to read: its key and that one's index, its entry and where it lies.
pub(super) struct LargeRead<'a> {
    pub(super) idx: usize,
    pub(super) key: &'a [u8],
    pub(super) item: crate::value::KeyVersion,
    pub(super) read: ValueRead<'a>,
}

impl LargeRead<'_> {
    /// The value's length, by its entry.
    fn value_len(&self) -> usize {
        crate::blob_tree::handle::BlobIndirection::decode_slice(&self.item.value)
            .map_or(self.read.len, |entry| entry.size as usize)
    }

    /// Whether the value is decompressed out of what is read, which is let go
    /// of then, rather than handed out where it was read.
    fn is_compressed(&self) -> bool {
        self.read.len < self.value_len()
    }

    /// The bytes written to have the value: those read, and those they are
    /// decompressed to. Decompressing a MiB takes no less than the copy of one.
    fn work(&self) -> usize {
        let decompressed = if self.is_compressed() {
            self.value_len()
        } else {
            0
        };
        self.read.len + decompressed
    }
}

/// The threads that run or wait for a processor, by what `/proc/loadavg` says:
/// `0.20 0.18 0.12 3/80 11206` has 3 of 80.
fn running(loadavg: &str) -> Option<usize> {
    let (running, _) = loadavg.split_ascii_whitespace().nth(3)?.split_once('/')?;
    running.parse().ok()
}

/// The processors idle now. With every one taken a second thread makes a batch
/// slower: measured with 8 callers on 8 processors, up to 1.3 times. The system
/// is asked, as whoever else takes the processors, a caller between two batches
/// included, is not known here.
fn idle_processors() -> usize {
    static LOADAVG: OnceLock<Option<std::fs::File>> = OnceLock::new();
    let file = LOADAVG.get_or_init(|| std::fs::File::open("/proc/loadavg").ok());
    let mut text = [0; 64];
    file.as_ref()
        .and_then(|file| file.read_at(&mut text, 0).ok())
        .and_then(|len| core::str::from_utf8(text.get(..len)?).ok())
        .and_then(running)
        .and_then(|running| processors().checked_sub(running))
        .unwrap_or(0)
}

/// The processors the process may run on, asked once: the answer is read out
/// of several files.
fn processors() -> usize {
    static PROCESSORS: OnceLock<usize> = OnceLock::new();
    *PROCESSORS
        .get_or_init(|| std::thread::available_parallelism().map_or(1, core::num::NonZero::get))
}

/// One thread's reads, with the blob file it last read.
struct Reader<'s> {
    source: &'s BlobSource,
    version: &'s Version,
    file: Option<(crate::vlog::BlobFileId, Arc<dyn FsFile>)>,
}

impl Reader<'_> {
    /// The value of `large`, if the page cache holds all of it, read into what
    /// `memory` makes.
    fn value(
        &mut self,
        large: &LargeRead<'_>,
        memory: impl FnOnce() -> UnfilledSlice,
    ) -> Option<UserValue> {
        let read = &large.read;
        let id = read.vhandle.blob_file_id;
        if !matches!(&self.file, Some((of, _)) if *of == id) {
            // The one held is let go before another is asked for.
            self.file = None;
            self.file = Some((id, self.source.open_blob_file(read.blob_file).ok()?));
        }
        let (_, file) = self.file.as_ref()?;
        // One read in parts where it is cold is asked for at both ends too:
        // what is copied before a part turns out cold is copied again.
        if crate::file::may_split(read.len, self.source.cold) {
            let last = read.offset + (read.len as u64 - 1);
            let held = |at| crate::file::is_warm(file.as_ref(), at) == Some(true);
            if !held(read.offset) || !held(last) {
                return None;
            }
        }
        self.source
            .large_value_in_memory(self.version, large.key, read, file.as_ref(), memory)
    }
}

/// The values of `reads` the page cache holds, each in the place of its read.
/// The first not to be had so ends the reads, as the others mostly are not
/// either.
pub(super) fn values_in_memory(
    source: &BlobSource,
    version: &Version,
    reads: &[LargeRead<'_>],
) -> Vec<Option<UserValue>> {
    values_with(source, version, reads, idle_processors)
}

/// The threads there is work for beside the caller's, with `values` values of
/// `bytes` bytes in all, where a read runs on at most `most`.
fn wanted(values: usize, bytes: usize, most: usize) -> usize {
    values.min(bytes / MIN_SHARE).min(most).max(1) - 1
}

/// Of `idle` processors, what one of `sharing` batches read at once takes:
/// were the first to ask to take them all, its caller would be done sooner and
/// every other one later by more. Rounded up, as those that asked before have
/// theirs already and are not among the idle.
fn share(idle: usize, sharing: usize) -> usize {
    idle.div_ceil(sharing.max(1))
}

/// The batches being read that have work for more than one thread.
static SHARING: AtomicUsize = AtomicUsize::new(0);

/// A batch counted in [`SHARING`] until it is read.
struct Sharing;

impl Sharing {
    /// Counts one batch more. Relaxed, as every use of the count: it decides
    /// only how many threads help.
    fn begin() -> Self {
        SHARING.fetch_add(1, Ordering::Relaxed);
        Self
    }

    /// How many batches there are now, this one among them.
    #[expect(clippy::unused_self, reason = "there is one to count")]
    fn batches(&self) -> usize {
        SHARING.load(Ordering::Relaxed)
    }
}

impl Drop for Sharing {
    fn drop(&mut self) {
        SHARING.fetch_sub(1, Ordering::Relaxed);
    }
}

fn values_with(
    source: &BlobSource,
    version: &Version,
    reads: &[LargeRead<'_>],
    idle_processors: impl FnOnce() -> usize,
) -> Vec<Option<UserValue>> {
    let mut values = alloc::vec![None; reads.len()];
    let (Some((first, rest)), Some((first_value, rest_values))) =
        (reads.split_first(), values.split_first_mut())
    else {
        return values;
    };
    let reader = || Reader {
        source,
        version,
        file: None,
    };
    let mut here = reader();
    let bytes: usize = rest.iter().map(LargeRead::work).sum();
    let wanted = wanted(rest.len(), bytes, source.read_threads);
    // Counted from its first value on: another batch that asks meanwhile leaves
    // this one its share.
    let sharing = (wanted > 0).then(Sharing::begin);
    // Tells whether the batch is in memory at all, before anything is made
    // ready for the rest of it.
    *first_value = here.value(first, || UnfilledSlice::recycled(first.read.len));
    if first_value.is_none() {
        return values;
    }

    let helpers = sharing.as_ref().map_or(0, |sharing| {
        wanted.min(share(idle_processors(), sharing.batches()))
    });
    // Set aside on this thread: memory kept for the next batch is found by the
    // thread that took it, and the others end with this batch. A value the
    // cache keeps lives on without the rest of its batch, and is not to share
    // huge pages with them. None for one compressed: what is read of it is let
    // go of once it is decompressed, for the next to be read into.
    let as_is = rest.iter().filter(|large| !large.is_compressed());
    let lens = as_is.map(|large| large.read.len);
    let mut memory = ReservedSlice::for_batch(lens, !source.fill.fills()).into_iter();
    let to_read = rest.iter().zip(rest_values).map(move |(large, value)| {
        let memory = (!large.is_compressed()).then(|| memory.next()).flatten();
        (large, value, memory)
    });
    let open = |large: &LargeRead<'_>, memory: Option<ReservedSlice>| match memory {
        Some(memory) => memory.open(),
        None => UnfilledSlice::recycled(large.read.len),
    };
    if helpers == 0 {
        for (large, value, memory) in to_read {
            *value = here.value(large, || open(large, memory));
            if value.is_none() {
                break;
            }
        }
        return values;
    }
    let next = Mutex::new(Some(to_read));
    let work = |mut reader: Reader<'_>| {
        loop {
            // Let go of before the read: a lock a value of `MIN_LEN` or more.
            let taken = next
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_mut()
                .and_then(Iterator::next);
            let Some((large, value, memory)) = taken else {
                return;
            };
            *value = reader.value(large, || open(large, memory));
            if value.is_none() {
                *next.lock().unwrap_or_else(PoisonError::into_inner) = None;
                return;
            }
        }
    };
    // What the others decompress into is found again by this thread's next
    // batch, as they end with this one.
    let shard = crate::thread_shard::this_threads_shard();
    let help = || {
        crate::thread_shard::work_in(shard);
        work(reader());
    };
    std::thread::scope(|scope| {
        for _ in 0..helpers {
            // Those there are read them all, down to this one alone.
            if let Err(error) = std::thread::Builder::new().spawn_scoped(scope, help) {
                log::debug!("no other thread for a batch of large values: {error}");
                break;
            }
        }
        work(here);
    });
    drop(next);
    values
}

#[cfg(test)]
mod tests;
