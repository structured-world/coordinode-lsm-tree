// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

#[cfg(feature = "metrics")]
use crate::metrics::Metrics;
use crate::{
    BlobFile, Cache, GlobalTableId, TreeId, UserValue,
    blob_tree::handle::Stored,
    cache::{BlobFrameAt, LoadIdentity},
    config::BlobCacheFill,
    version::BlobFileList,
    vlog::{
        ValueHandle,
        blob_file::{
            frame::{DecodedFrame, FRAME_HEADER_LEN, FrameKind},
            packed,
            reader::{
                self, Reader, assemble, assemble_stored, check_key, chunk_frames, covering_chunks,
                part_of_chunk, value_in, view_of_read,
            },
        },
        read_streams::AskWhen,
    },
};
use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
use core::ops::Range;

/// A frame a read holds: shared with the cache and the reads waiting on it,
/// or the read's own when neither takes it.
pub(crate) enum HeldFrame {
    Shared(Arc<DecodedFrame>),
    Own(DecodedFrame),
}

impl core::ops::Deref for HeldFrame {
    type Target = DecodedFrame;

    fn deref(&self) -> &DecodedFrame {
        match self {
            Self::Shared(frame) => frame,
            Self::Own(frame) => frame,
        }
    }
}

impl core::borrow::Borrow<DecodedFrame> for HeldFrame {
    fn borrow(&self) -> &DecodedFrame {
        self
    }
}

/// The chunks of one value by their place in it, those the cache holds: in
/// place for a value of up to eight.
type HeldChunks = smallvec::SmallVec<Option<Arc<DecodedFrame>>, 8>;

/// The leads of the loads of a run of chunks, each with its chunk's number:
/// those of a short run allocate nothing.
type ChunkLeads<'c> = smallvec::SmallVec<(u32, crate::cache::BlobLead<'c>), 8>;

/// What follows the reads of a value's ranges, for one of them.
#[derive(Clone, Copy)]
struct Followed<'c> {
    streams: &'c Cache,
    /// Whether the range starts where the first chunk it covers does.
    from_start: bool,
}

/// Chunks of a value read in order to ask for once the read before them waits.
struct AskAhead<'c> {
    /// What follows the value's reads.
    streams: &'c Cache,
    tree_id: TreeId,
    head: BlobFrameAt,
    /// The last chunk of that read.
    last: u32,
    chunks: Range<u32>,
}

/// Frames a read fetched ahead for itself, held by that read instead of the
/// shared cache: what a scan reads ahead when blob values are not cached.
///
/// Kept by place, file and frame number, as the cache keeps them; a value is
/// taken out of one only for the key its frame lists at the handle's index.
#[derive(Default)]
pub(crate) struct Prefetched {
    frames: crate::HashMap<BlobFrameAt, DecodedFrame>,
    /// An empty map whose table a refill moves the kept frames into, so no
    /// window allocates the table again.
    spare: crate::HashMap<BlobFrameAt, DecodedFrame>,
    /// Payloads of frames the store let go while a value taken out of one
    /// still shared its bytes. A value is a view into its frame's payload, so
    /// the payload's own reference count says whether a caller still keeps
    /// it: nothing per value is counted.
    released: Vec<UserValue>,
}

impl Prefetched {
    /// The value read ahead for `vhandle` under `key`, if its frame was: a
    /// view into the frame, which keeps the frame's whole payload.
    pub(crate) fn get(&self, key: &[u8], vhandle: &ValueHandle) -> Option<UserValue> {
        self.frames
            .get(&vhandle.frame_at())
            .filter(|frame| frame.header.kind != FrameKind::Head)
            .and_then(|frame| value_in(frame, vhandle.index, key).ok())
    }

    /// Bytes of what was read ahead that are still kept: the frames held
    /// here, and the payloads let go that a value taken out of them still
    /// shares. A payload nothing else shares is dropped here.
    pub(crate) fn held_bytes(&mut self) -> usize {
        self.released.retain(|payload| !payload.is_unique());
        // Bounded by two reads' worth: the read-ahead stops at one.
        self.released
            .iter()
            .map(|payload| payload.len())
            .sum::<usize>()
            + self
                .frames
                .values()
                .map(|frame| frame.payload.len())
                .sum::<usize>()
    }

    /// Lets `frame` go, keeping its payload in view while a value taken out
    /// of it shares the bytes.
    fn release(&mut self, frame: DecodedFrame) {
        // The rest of the frame goes first: its entries may share the bytes.
        let DecodedFrame {
            header: _,
            entries,
            list,
            payload,
        } = frame;
        drop((entries, list));
        if !payload.is_empty() && !payload.is_unique() {
            self.released.push(payload);
        }
    }

    /// Whether it holds nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    /// Keeps only the frames the values `items` name lie in: a read that
    /// holds its store across batches keeps a block the next batch shares and
    /// lets the rest go, so the store stays one read's worth.
    pub(crate) fn retain_for(&mut self, items: &[(&[u8], ValueHandle, Stored)]) {
        if self.frames.is_empty() {
            return;
        }
        // Moved over by lookup, one per item: matching each held frame against
        // every item cost a scan's refill the product of the two. The two maps
        // trade places, each keeping its table.
        let mut held = core::mem::replace(&mut self.frames, core::mem::take(&mut self.spare));
        for (_, vhandle, _) in items {
            let at = vhandle.frame_at();
            if let Some(frame) = held.remove(&at) {
                self.frames.insert(at, frame);
            }
            if held.is_empty() {
                break;
            }
        }
        for (_, frame) in held.drain() {
            self.release(frame);
        }
        self.spare = held;
    }

    /// Holds `frame` as read ahead at `at`.
    #[cfg(test)]
    pub(crate) fn hold(&mut self, at: BlobFrameAt, frame: DecodedFrame) {
        self.frames.insert(at, frame);
    }
}

/// Where a read-ahead puts what it reads.
pub(crate) enum PrefetchInto<'p> {
    /// The shared cache, for every read to find.
    Cache,
    /// The read's own store, bounded by the read-ahead's own budget.
    Local(&'p mut Prefetched),
}

/// How a value is read out of its blob file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ValueRead {
    /// On its own, away from the read before it; a large cold value in parts
    /// or in order as `cold` says (see [`Accessor::splitting`]).
    Lookup {
        /// How the device under the tree takes a cold large read.
        cold: crate::table::util::ColdReads,
    },
    /// As a forward scan's next value in its file (see
    /// [`Accessor::scanning`]).
    Scan,
}

/// Reads separated values out of the blob files a version names.
///
/// Takes no dictionary: a `ZstdDict` blob file carries its own, pinned on the
/// handle this walks, so decoding needs nothing the version does not already
/// hold.
pub(crate) struct Accessor<'a> {
    blob_files: &'a BlobFileList,
    /// Whether the frames this accessor reads from disk go into the cache.
    fill: BlobCacheFill,
    /// Whether a scan reads through it, its values in the order they lie in
    /// their files: read with the kernel's readahead, whatever a lookup of
    /// the same file is advised.
    scan: bool,
    /// How a cold read of a large value with frames of its own is issued, as
    /// the device under the tree rewards
    /// ([`crate::io_policy::IoStrategy::cold_reads`]).
    cold: crate::table::util::ColdReads,
    /// Where this accessor's reads are counted. A blob read is a read of the
    /// filesystem like any other, so it lands in the same `bytes_read` /
    /// `bytes_decoded` pair the block path reports through. `None` for a
    /// maintenance read (a compaction filter resolving a value), which the
    /// read counters leave out as they leave out compaction's own input.
    #[cfg(feature = "metrics")]
    metrics: Option<&'a Metrics>,
}

/// Whether the frame at `at` a read decoded goes into the cache under `fill`.
/// A block of small values does while the cache has room for it, and in a
/// full cache once it is missed again: the values beside the one read are
/// read next as often as not, and a block decoded once per value costs each
/// of them the whole block, but a block of a cold random read would only
/// evict the tables' blocks the next read needs. A frame of one value, or a
/// chunk, follows the fill.
pub(crate) fn caches(
    fill: BlobCacheFill,
    cache: &Cache,
    tree_id: TreeId,
    at: BlobFrameAt,
    frame: &DecodedFrame,
) -> bool {
    fill.fills()
        || (frame.header.kind == crate::vlog::blob_file::frame::FrameKind::Block
            && cache.admit_blob_frame(tree_id, at, frame.weight()))
}

/// Where in `blob_file` the record of `len` bytes `vhandle` names lies, in
/// its packed block.
///
/// # Errors
///
/// A frame the file does not list, or a record running past its frame.
pub(crate) fn record_offset(
    blob_file: &BlobFile,
    vhandle: &ValueHandle,
    len: u32,
) -> crate::Result<u64> {
    let malformed = || crate::Error::InvalidHeader("BlobRecord");
    let (start, end) = blob_file.frame_span(vhandle.frame).ok_or_else(malformed)?;
    let at =
        start + crate::vlog::blob_file::frame::FRAME_HEADER_LEN as u64 + u64::from(vhandle.index);
    if at + u64::from(len) > end {
        return Err(malformed());
    }
    Ok(at)
}

/// The record `bytes` holds, checked to be all of `bytes` and `key`'s.
///
/// # Errors
///
/// A record that does not check, is not `bytes` whole or is not `key`'s.
fn checked_record(key: &[u8], bytes: &[u8]) -> crate::Result<packed::Record> {
    let record = packed::parse_record(bytes)?;
    if record.len != bytes.len() || bytes.get(record.key.clone()) != Some(key) {
        return Err(crate::Error::InvalidHeader("BlobRecord"));
    }
    Ok(record)
}

impl<'a> Accessor<'a> {
    pub(crate) fn new(
        blob_files: &'a BlobFileList,
        fill: BlobCacheFill,
        #[cfg(feature = "metrics")] metrics: Option<&'a Metrics>,
    ) -> Self {
        Self {
            blob_files,
            fill,
            scan: false,
            cold: crate::table::util::ColdReads::default(),
            #[cfg(feature = "metrics")]
            metrics,
        }
    }

    /// This accessor reading as `read` says.
    #[must_use]
    pub(crate) const fn reading(self, read: ValueRead) -> Self {
        match read {
            ValueRead::Lookup { cold } => self.splitting(cold),
            ValueRead::Scan => self.scanning(true),
        }
    }

    /// This accessor issuing a cold read of a large value as `cold` says.
    #[must_use]
    pub(crate) const fn splitting(mut self, cold: crate::table::util::ColdReads) -> Self {
        self.cold = cold;
        self
    }

    /// `size` bytes of `file` at `offset`, a value with frames of its own:
    /// cold, in parts when this accessor splits cold reads and the value is
    /// large enough; otherwise in one request. Only its own bytes either way.
    /// What `ahead` names is asked for before it waits.
    fn read_value(
        &self,
        blob_file: &BlobFile,
        file: &dyn crate::fs::FsFile,
        offset: u64,
        size: usize,
        ahead: Option<AskAhead<'_>>,
    ) -> crate::io::Result<crate::Slice> {
        #[cfg(feature = "std")]
        if self.may_split(size) && crate::file::is_cold(file, offset) {
            if let Some(ahead) = ahead {
                Self::ask_ahead(blob_file, file, &ahead);
            }
            return crate::file::read_exact_split(file, offset, size, self.cold.parts);
        }
        match ahead {
            None => crate::file::read_exact_value(file, offset, size),
            Some(ahead) => crate::file::read_exact_or(file, offset, size, |refused| {
                Self::ask_waiting(blob_file, file, &ahead, refused);
            }),
        }
    }

    /// Fills `target` out of `file` from `offset` on, issued as
    /// [`Self::read_value`] issues a read of as many bytes. A file that ends
    /// before that leaves `target` short where one request reads it.
    fn fill_value(
        &self,
        file: &dyn crate::fs::FsFile,
        offset: u64,
        target: &mut crate::fs::ReadBuf<'_>,
    ) -> crate::io::Result<()> {
        #[cfg(feature = "std")]
        if self.may_split(target.capacity()) && crate::file::is_cold(file, offset) {
            // SAFETY: the parts cover the memory, and all of them came back
            // full where no error is returned.
            #[expect(unsafe_code, reason = "see safety")]
            return unsafe {
                target.fill_with(|memory| {
                    crate::file::fill_split(file, offset, memory, self.cold.parts)?;
                    Ok(memory.len())
                })
            };
        }
        file.read_at_buf(target, offset)
    }

    /// Whether a read of `size` bytes is issued in parts at once when cold.
    #[cfg(feature = "std")]
    const fn may_split(&self, size: usize) -> bool {
        crate::file::may_split(size, self.cold)
    }

    /// Whether the `size` bytes of `file` at `offset`, chunks that are
    /// cached, are read chunk by chunk; the device is asked for a cold run of
    /// them as a whole first.
    ///
    /// Each is then read into the memory it is kept in, and checked while the
    /// processor still holds it: out of one read of them all each would be
    /// copied there. Large cold reads go in parts at once instead. What
    /// `ahead` names is asked for too, unless the run is not waited for.
    ///
    /// Where `ahead` names something the page cache held the read before this
    /// one, and nothing is looked up: the chunks are read as held ones, and the
    /// first that waits asks for the rest (see [`Self::read_held`]).
    fn by_chunk(
        &self,
        blob_file: &BlobFile,
        file: &dyn crate::fs::FsFile,
        offset: u64,
        size: usize,
        ahead: &mut Option<AskAhead<'_>>,
    ) -> bool {
        #[cfg(feature = "std")]
        let splits = self.may_split(size);
        #[cfg(not(feature = "std"))]
        let splits = false;
        if ahead.is_some() && !splits {
            return true;
        }
        let warm = crate::file::holds(file, offset, size as u64);
        if warm == Some(true) {
            return true;
        }
        #[cfg(feature = "std")]
        if warm == Some(false) {
            if splits {
                return false;
            }
            Self::ask_run(file, offset, size as u64);
        }
        if let Some(ahead) = ahead.take() {
            Self::ask_ahead(blob_file, file, &ahead);
        }
        true
    }

    /// Asks the device for `size` bytes of `file` at `offset`, cold chunks
    /// about to be read one after another. Best effort: the reads wait for what
    /// was not asked for.
    fn ask_run(file: &dyn crate::fs::FsFile, offset: u64, size: u64) {
        if let Err(e) = file.prefetch(offset, size) {
            log::debug!("read of cold chunks not asked for ahead: {e}");
        }
    }

    /// The `size` bytes of `file` at `offset`, one chunk of a run up to
    /// `run_end` that the page cache likely holds. If it does not, the rest of
    /// the run is asked for before this read waits, and what `ahead` names.
    /// Returns too whether it did.
    fn read_held(
        blob_file: &BlobFile,
        file: &dyn crate::fs::FsFile,
        offset: u64,
        size: usize,
        run_end: u64,
        ahead: &AskAhead<'_>,
    ) -> crate::io::Result<(crate::Slice, bool)> {
        let mut waits = false;
        let bytes = crate::file::read_exact_or(file, offset, size, |refused| {
            waits = true;
            // The run's last chunk is asked for by its own read.
            if offset + (size as u64) < run_end {
                Self::ask_run(file, offset, run_end - offset);
            }
            Self::ask_waiting(blob_file, file, ahead, refused);
        })?;
        Ok((bytes, waits))
    }

    /// [`Self::ask_ahead`] of a read tried first without waiting, which waits
    /// or was `refused`: no read is to be tried so again then.
    fn ask_waiting(
        blob_file: &BlobFile,
        file: &dyn crate::fs::FsFile,
        ahead: &AskAhead<'_>,
        refused: bool,
    ) {
        if refused {
            ahead.streams.held_reads_refused();
        }
        Self::ask_ahead(blob_file, file, ahead);
    }

    /// This accessor reading for a scan when `scan` is set (see
    /// [`Self::scan`]).
    #[must_use]
    pub(crate) const fn scanning(mut self, scan: bool) -> Self {
        self.scan = scan;
        self
    }

    /// `blob_file` open for this accessor's reads, from the descriptor cache
    /// or opened now: advised as a lookup of it is, or left to the kernel's
    /// readahead for a scan.
    ///
    /// The blob file is reopened from the path it was RECOVERED under, so no
    /// caller supplies a base directory: a file can legitimately sit under a
    /// noncanonical spelling of its own id (`blobs/00` for id 0), and a path
    /// rebuilt from the id would miss it on every cache miss.
    fn file(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
    ) -> crate::io::Result<Arc<dyn crate::fs::FsFile>> {
        // A lookup reads with the kernel's readahead off: around a small
        // value it would wait for a window of neighbours (cold p99 up to 1.15
        // of RocksDB's time), around a large one read as much again that
        // nothing asked for.
        let read_ahead = if self.scan {
            crate::file_accessor::ReadAhead::Kernel
        } else {
            crate::file_accessor::ReadAhead::Off
        };
        let id = GlobalTableId::from((tree_id, blob_file.id()));
        blob_file
            .file_accessor()
            .get_or_open_blob_file(&id, &blob_file.0.path, read_ahead)
            .map(|(file, _)| file)
    }

    /// Records one read request issued to the filesystem for blob frames,
    /// covering `on_disk` bytes.
    #[cfg_attr(
        not(feature = "metrics"),
        expect(
            unused_variables,
            clippy::unused_self,
            reason = "the argument and the accessor's counters are both the feature's payload"
        )
    )]
    #[inline]
    pub(crate) fn count_request(&self, on_disk: usize) {
        #[cfg(feature = "metrics")]
        if let Some(metrics) = self.metrics {
            use core::sync::atomic::Ordering::Relaxed;
            metrics.blob_read_io.fetch_add(1, Relaxed);
            metrics
                .blob_bytes_io_requested
                .fetch_add(on_disk as u64, Relaxed);
        }
    }

    /// Records what came out of one frame's check and decompression.
    #[cfg_attr(
        not(feature = "metrics"),
        expect(
            unused_variables,
            clippy::unused_self,
            reason = "the argument and the accessor's counters are both the feature's payload"
        )
    )]
    #[inline]
    pub(crate) fn count_decoded(&self, decoded: usize) {
        #[cfg(feature = "metrics")]
        if let Some(metrics) = self.metrics {
            use core::sync::atomic::Ordering::Relaxed;
            metrics
                .blob_bytes_decoded
                .fetch_add(decoded as u64, Relaxed);
        }
    }

    /// Records a gather this accessor performed on a read's behalf.
    #[cfg_attr(
        not(feature = "metrics"),
        expect(
            unused_variables,
            clippy::unused_self,
            reason = "the argument and the accessor's counters are both the feature's payload"
        )
    )]
    #[inline]
    pub(crate) fn count_gather(&self, bytes: usize) {
        #[cfg(feature = "metrics")]
        if let Some(metrics) = self.metrics {
            metrics.record_gather(bytes);
        }
    }

    /// Frame `frame` of `blob_file`, from the cache or read and decoded now:
    /// concurrent misses of one frame share one read.
    ///
    /// The blob file is reopened from the path it was RECOVERED under, so no
    /// caller supplies a base directory: a file can legitimately sit under a
    /// noncanonical spelling of its own id (`blobs/00` for id 0), and a path
    /// rebuilt from the id would miss it on every cache miss.
    ///
    /// # Errors
    ///
    /// Propagates the blob file's open / read failures and a frame that does
    /// not check.
    pub(crate) fn frame(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        frame: u32,
        cache: Option<&Cache>,
    ) -> crate::Result<HeldFrame> {
        self.load(tree_id, blob_file, frame, cache, |bytes, decoded| {
            Reader::decode_at(blob_file, frame, bytes, decoded)
        })
    }

    /// Chunk `at` of the value `head`, frame `head_frame` of `blob_file`,
    /// which `cache`, if any, was just asked for and does not hold: read as
    /// [`Self::frame`] reads a frame, and decoded by the head's table, the
    /// chunk carrying no header of its own. The chunks after it are asked for
    /// first, where `streams` finds the value read in order.
    ///
    /// # Errors
    ///
    /// As [`Self::frame`], and a chunk the head does not list.
    #[expect(
        clippy::too_many_arguments,
        reason = "one chunk: its value's place and head, and what caches and follows it"
    )]
    // Out of line: a hit prepares nothing of what only a read needs.
    #[inline(never)]
    fn chunk_missed(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        head_frame: u32,
        at: u32,
        cache: Option<&Cache>,
        streams: Option<Followed<'_>>,
    ) -> crate::Result<HeldFrame> {
        let frame = chunk_frame(head_frame, at)?;
        let ahead = self.read_ahead(tree_id, blob_file, head, head_frame, &(at..at + 1), streams);
        self.load_from_file(tree_id, blob_file, frame, cache, ahead, |bytes, decoded| {
            Reader::decode_chunk(blob_file, head, at, bytes, decoded)
        })
    }

    /// Asks for the chunks after `read` of the value `head` names, when the
    /// reads of its ranges that `streams` follows go on in order: chunks
    /// `read` are about to be read from the file. Returned instead where only a
    /// read that waits is to ask for them. Best effort: a chunk not asked for,
    /// or not in yet, is waited for by the read that comes to it.
    fn read_ahead<'c>(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        head_frame: u32,
        read: &Range<u32>,
        streams: Option<Followed<'c>>,
    ) -> Option<AskAhead<'c>> {
        let Followed {
            streams,
            from_start,
        } = streams?;
        let (size, count) = head.chunk_table().ok()?;
        let head = BlobFrameAt {
            blob_file_id: blob_file.id(),
            frame: head_frame,
        };
        let ahead = streams.note_chunks_read(tree_id, head, read, from_start, count, size)?;
        let ask = AskAhead {
            streams,
            tree_id,
            head,
            // Not empty: such a read is not followed.
            last: read.end - 1,
            chunks: ahead.chunks,
        };
        if ahead.when == AskWhen::OnceItWaits {
            return Some(ask);
        }
        let file = self.file(tree_id, blob_file).ok()?;
        if ahead.when == AskWhen::UnlessHeld {
            let (start, end) = chunks_span(blob_file, head_frame, read).ok()?;
            if crate::file::holds(file.as_ref(), start, end - start) == Some(true) {
                streams.chunks_found_held(tree_id, head, ask.last);
                return None;
            }
        }
        Self::ask_ahead(blob_file, file.as_ref(), &ask);
        None
    }

    /// Asks the device for the chunks `ahead` names. Not for a run the page
    /// cache holds both ends of: the kernel would look up each of its pages to
    /// find nothing to read, and the reader has come out of what was cold.
    fn ask_ahead(blob_file: &BlobFile, file: &dyn crate::fs::FsFile, ahead: &AskAhead<'_>) {
        let Ok((start, end)) = chunks_span(blob_file, ahead.head.frame, &ahead.chunks) else {
            return;
        };
        let warm = |at| crate::file::is_warm(file, at) == Some(true);
        if start == end || (warm(start) && warm(end - 1)) {
            return;
        }
        if let Err(e) = file.prefetch(start, end - start) {
            log::debug!("blob file {}: read-ahead refused: {e}", blob_file.id());
        }
        ahead
            .streams
            .chunks_asked(ahead.tree_id, ahead.head, ahead.last, ahead.chunks.end);
    }

    /// Frame `frame` of `blob_file`, from the cache or read and decoded now
    /// by `decode`. With no `cache` the frame is read and nothing else: a
    /// value with frames of its own that its read does not cache is kept by
    /// the page cache alone, so neither a lookup nor a claim is made for it.
    fn load(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        frame: u32,
        cache: Option<&Cache>,
        decode: impl FnOnce(&crate::Slice, &mut usize) -> crate::Result<DecodedFrame>,
    ) -> crate::Result<HeldFrame> {
        if let Some(cache) = cache {
            let at = BlobFrameAt {
                blob_file_id: blob_file.id(),
                frame,
            };
            if let Some(cached) = cache.get_blob_frame(tree_id, at) {
                return Ok(HeldFrame::Shared(cached));
            }
        }
        self.load_from_file(tree_id, blob_file, frame, cache, None, decode)
    }

    /// [`Self::load`] of a frame `cache`, if any, was just asked for and does
    /// not hold. What `ahead` names is asked for if the read of it waits.
    fn load_from_file(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        frame: u32,
        cache: Option<&Cache>,
        ahead: Option<AskAhead<'_>>,
        decode: impl FnOnce(&crate::Slice, &mut usize) -> crate::Result<DecodedFrame>,
    ) -> crate::Result<HeldFrame> {
        let Some(cache) = cache else {
            return self
                .read_frame(tree_id, blob_file, frame, ahead, decode)
                .map(HeldFrame::Own);
        };
        let at = BlobFrameAt {
            blob_file_id: blob_file.id(),
            frame,
        };
        self.load_missed(tree_id, at, LoadIdentity::BlobFrame, cache, |offered| {
            let timer = Cache::time_load();
            let read = match offered {
                Some(bytes) => {
                    let mut decoded = 0;
                    let parsed = decode(&bytes, &mut decoded);
                    self.count_decoded(decoded);
                    parsed?
                }
                None => self.read_frame(tree_id, blob_file, frame, ahead, decode)?,
            };
            cache.record_blob_load(tree_id, at, timer);
            Ok(read)
        })
    }

    /// The frame at `at`, which the cache was just asked for and does not
    /// hold: `read` now, or taken from a concurrent read of the same
    /// `identity`. A whole value ([`LoadIdentity::BlobValue`]) is not answered
    /// by its head, cached meanwhile or before. `read` is given the bytes when
    /// a multi-get has read them and leaves them to this read to decode.
    ///
    /// # Errors
    ///
    /// Propagates `read`.
    // Out of line: the callers' hits stay as short as before a miss was
    // split off.
    #[inline(never)]
    fn load_missed(
        &self,
        tree_id: TreeId,
        at: BlobFrameAt,
        identity: LoadIdentity,
        cache: &Cache,
        read: impl FnOnce(Option<crate::Slice>) -> crate::Result<DecodedFrame>,
    ) -> crate::Result<HeldFrame> {
        let mut offered = None;
        let lead = match cache.claim_blob_frame(tree_id, at, identity) {
            crate::cache::BlobClaim::Shared(shared) => {
                self.take_shared(tree_id, at, cache, &shared);
                return Ok(HeldFrame::Shared(shared));
            }
            crate::cache::BlobClaim::Lead(lead) => {
                // A read that finished between the miss above and this claim
                // left its frame in the cache, when the fill policy let it.
                if let Some(cached) = cache.get_blob_frame(tree_id, at)
                    && (identity != LoadIdentity::BlobValue
                        || cached.header.kind != FrameKind::Head)
                {
                    lead.publish(cache, tree_id, at, &cached, false);
                    return Ok(HeldFrame::Shared(cached));
                }
                Some(lead)
            }
            crate::cache::BlobClaim::Offered(lead, bytes) => {
                offered = Some(bytes);
                Some(lead)
            }
            crate::cache::BlobClaim::Alone => None,
        };

        let frame = read(offered)?;
        let fills = caches(self.fill, cache, tree_id, at, &frame);
        Ok(Self::keep_read(tree_id, at, cache, lead, frame, fills))
    }

    /// The frame at `at` this read just read: cached when `fills` says so and
    /// handed to the reads waiting on `lead`, or the read's own when neither
    /// takes it.
    pub(crate) fn keep_read(
        tree_id: TreeId,
        at: BlobFrameAt,
        cache: &Cache,
        lead: Option<crate::cache::BlobLead<'_>>,
        frame: DecodedFrame,
        fills: bool,
    ) -> HeldFrame {
        match lead {
            Some(lead) => lead.publish_owned(cache, tree_id, at, frame, fills),
            None if fills => {
                let frame = Arc::new(frame);
                cache.insert_blob_frame(tree_id, at, Arc::clone(&frame));
                HeldFrame::Shared(frame)
            }
            None => HeldFrame::Own(frame),
        }
    }

    /// Counts the frame `shared` at `at` as taken from another read of it, and
    /// caches it when this read's policy says so and that read's did not.
    fn take_shared(
        &self,
        tree_id: TreeId,
        at: BlobFrameAt,
        cache: &Cache,
        shared: &Arc<DecodedFrame>,
    ) {
        #[cfg(feature = "metrics")]
        if let Some(metrics) = self.metrics {
            metrics
                .blob_load_shared
                .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        }
        // The read that led may not cache what it reads (its policy is its
        // own, taken when it began): one whose policy does caches the shared
        // frame itself.
        if !cache.contains_blob_frame(tree_id, at) && caches(self.fill, cache, tree_id, at, shared)
        {
            cache.insert_blob_frame(tree_id, at, Arc::clone(shared));
        }
    }

    /// Caches `record`, the packed record `vhandle` names as another read of it
    /// read it, when this read's policy says so and that read's did not, as
    /// [`Self::take_shared`] does a frame.
    fn take_shared_record(
        &self,
        tree_id: TreeId,
        vhandle: &ValueHandle,
        cache: &Cache,
        record: &crate::Slice,
    ) {
        let at = vhandle.frame_at();
        if !cache.contains_blob_record(tree_id, at, vhandle.index)
            && (self.fill.fills()
                || cache.admit_blob_record(tree_id, at, vhandle.index, record.len() as u64))
        {
            cache.fill_blob_record(tree_id, at, vhandle.index, record.clone());
        }
    }

    /// The value of `key` that `vhandle` names, out of `shared`, another read
    /// of it: `None` when that read failed or read no more than its head.
    ///
    /// # Errors
    ///
    /// What was read holds another key's value where `key`'s should be.
    pub(crate) fn value_shared(
        &self,
        tree_id: TreeId,
        key: &[u8],
        vhandle: &ValueHandle,
        cache: &Cache,
        shared: crate::cache::SharedBlob,
    ) -> crate::Result<Option<UserValue>> {
        use crate::cache::TakenBlob;

        match shared.take() {
            Some(TakenBlob::Frame { frame, loaded }) => {
                if loaded {
                    self.take_shared(tree_id, vhandle.frame_at(), cache, &frame);
                }
                if frame.header.kind == FrameKind::Head {
                    return Ok(None);
                }
                value_in(&frame, vhandle.index, key).map(Some)
            }
            Some(TakenBlob::Record(record)) => {
                self.take_shared_record(tree_id, vhandle, cache, &record);
                packed::cached_value(&record, key).map(Some)
            }
            None => Ok(None),
        }
    }

    /// Frame `frame` of `blob_file`, read from the file and decoded by
    /// `decode`, counted as the read it is. What `ahead` names is asked for if
    /// it waits.
    fn read_frame(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        frame: u32,
        ahead: Option<AskAhead<'_>>,
        decode: impl FnOnce(&crate::Slice, &mut usize) -> crate::Result<DecodedFrame>,
    ) -> crate::Result<DecodedFrame> {
        let file = self.file(tree_id, blob_file)?;

        // Charged before the read is issued, as a block read is: a request the
        // filesystem then fails, or whose bytes then fail their checksum or
        // decompression, was still asked of it.
        let (start, len) = Reader::frame_span(blob_file, frame)?;
        self.count_request(len);
        let bytes = match ahead {
            None => crate::file::read_exact_value(file.as_ref(), start, len)?,
            Some(ahead) => crate::file::read_exact_or(file.as_ref(), start, len, |refused| {
                Self::ask_waiting(blob_file, file.as_ref(), &ahead, refused);
            })?,
        };
        // Charged before the result is judged, like the read above: a frame
        // refused after decompression was still decompressed.
        let mut decoded = 0;
        let parsed = decode(&bytes, &mut decoded);
        self.count_decoded(decoded);
        parsed
    }

    /// Reads one separated value whole.
    ///
    /// # Errors
    ///
    /// Propagates the blob file's open / read failures, a frame that does not
    /// check, and a handle that names another key's value.
    pub(crate) fn get(
        &self,
        tree_id: TreeId,
        key: &[u8],
        vhandle: &ValueHandle,
        cache: &Cache,
    ) -> crate::Result<Option<UserValue>> {
        self.read(tree_id, key, vhandle, None, Some(cache), None)
    }

    /// The cache a read of a value stored as `stored` goes through: none for
    /// a value with frames of its own that the read does not cache. Such a
    /// value lies in its file as it is handed out, so the page cache keeps
    /// it, and a lookup or a claim here would be work for nothing to find.
    fn cache_of<'c>(&self, stored: Stored, cache: &'c Cache) -> Option<&'c Cache> {
        let own = matches!(stored, Stored::Frames(_));
        (self.fill.fills() || !own).then_some(cache)
    }

    /// Reads one separated value whole, `stored` what its table records of
    /// it: a value with a record of its own in a packed block is read as that
    /// record alone, a chunked one its read does not cache as its head and
    /// chunks in one read, any other as [`Self::get`] reads it.
    ///
    /// # Errors
    ///
    /// As [`Self::get`], and a record that does not check or is not `key`'s.
    pub(crate) fn get_stored(
        &self,
        tree_id: TreeId,
        key: &[u8],
        vhandle: &ValueHandle,
        stored: Stored,
        cache: &Cache,
    ) -> crate::Result<Option<UserValue>> {
        let len = match stored {
            Stored::Packed(len) => len,
            Stored::Frames(len) => {
                if self.fill.fills() {
                    return self.get_cached_whole(tree_id, key, vhandle, len, cache);
                }
                if let Some(value) = self.chunked_at_once(tree_id, key, vhandle, len)? {
                    return Ok(Some(value));
                }
                return self.read(tree_id, key, vhandle, None, None, None);
            }
            Stored::InBlock(_) => {
                return self.get(tree_id, key, vhandle, cache);
            }
        };
        let Some(blob_file) = self.blob_files.get(vhandle.blob_file_id) else {
            return Ok(None);
        };
        // The value read alone before, or its packed block read whole before
        // for a scan or a fill, answers.
        let at = vhandle.frame_at();
        if let Some(record) = cache.get_blob_record(tree_id, at, vhandle.index) {
            return packed::cached_value(&record, key).map(Some);
        }
        if let Some(frame) = cache.get_blob_frame(tree_id, at) {
            return value_in(&frame, vhandle.index, key).map(Some);
        }
        // Concurrent misses of one record read it once, when reads take long
        // enough for waiting to pay: the others take the record it read.
        let mut offered = None;
        let lead = match cache.claim_blob_record(tree_id, at, vhandle.index) {
            crate::cache::RecordClaim::Shared(record) => {
                self.take_shared_record(tree_id, vhandle, cache, &record);
                return packed::cached_value(&record, key).map(Some);
            }
            crate::cache::RecordClaim::Lead(lead) => {
                // A read that finished between the miss and this claim has
                // left its value to be cached, perhaps already.
                if let Some(record) = cache.get_blob_record(tree_id, at, vhandle.index) {
                    let value = packed::cached_value(&record, key);
                    lead.hand_over(record);
                    return value.map(Some);
                }
                Some(lead)
            }
            // Read by a multi-get, which leaves it to this read to decode.
            crate::cache::RecordClaim::Offered(lead, bytes) => {
                offered = Some(bytes);
                Some(lead)
            }
            crate::cache::RecordClaim::Alone => None,
        };
        let timer = crate::cache::Cache::time_load();
        let bytes = if let Some(bytes) = offered {
            bytes
        } else {
            let offset = record_offset(blob_file, vhandle, len)?;
            let file = self.file(tree_id, blob_file)?;
            self.count_request(len as usize);
            crate::file::read_exact(file.as_ref(), offset, len as usize)?
        };
        let value = self.record_read(tree_id, blob_file, key, vhandle, &bytes, cache, lead)?;
        cache.record_blob_record_load(tree_id, at, vhandle.index, timer);
        Ok(Some(value))
    }

    /// The value with frames of its own `vhandle` names, `stored` bytes from
    /// its first on, read by an accessor that caches it: a view of the cached
    /// value. A chunked value is cached whole at its head's place, in one
    /// allocation, so a hit costs what one of a one-frame value does and the
    /// entry weighs what it holds. Cached chunk by chunk it would be gathered
    /// on every read, and chunks that are views of one buffer would each keep
    /// all of it.
    ///
    /// A value heavier than the cache keeps an entry of stays in chunks, which
    /// are gathered. A range read caches the chunks it covers until a whole
    /// read takes them into the value.
    ///
    /// # Errors
    ///
    /// As [`Self::get`].
    fn get_cached_whole(
        &self,
        tree_id: TreeId,
        key: &[u8],
        vhandle: &ValueHandle,
        stored: u32,
        cache: &Cache,
    ) -> crate::Result<Option<UserValue>> {
        let Some(blob_file) = self.blob_files.get(vhandle.blob_file_id) else {
            return Ok(None);
        };
        let at = vhandle.frame_at();
        // The chunks of a value this read puts together, once it has.
        let mut chunks = 0..0;
        // The chunks as stored of one it read and found too heavy for that.
        let mut area = None;
        let first = match cache.get_blob_frame(tree_id, at) {
            Some(cached)
                if cached.header.kind != FrameKind::Head
                    || cached.whole_weight() > cache.max_entry_weight() =>
            {
                HeldFrame::Shared(cached)
            }
            Some(head) => {
                self.load_missed(tree_id, at, LoadIdentity::BlobValue, cache, |offered| {
                    if let Some(bytes) = offered {
                        let (_, head_len) = Reader::frame_span(blob_file, vhandle.frame)?;
                        let frame;
                        (frame, chunks, area) =
                            self.whole_of_bytes(tree_id, blob_file, at, head_len, &bytes, cache)?;
                        return Ok(frame);
                    }
                    let whole = self.whole_of_head(tree_id, blob_file, &head, at, cache)?;
                    chunks = chunk_frames(&head, at.frame, blob_file.frame_count())?;
                    Ok(whole)
                })?
            }
            None => match Self::span_at_once(blob_file, vhandle, stored)? {
                // Stored, its chunks take no more than the value they decode to.
                Some((offset, head_len))
                    if u64::from(stored) - head_len as u64 <= cache.max_entry_weight() =>
                {
                    self.load_missed(tree_id, at, LoadIdentity::BlobValue, cache, |offered| {
                        let frame;
                        (frame, chunks, area) = match offered {
                            Some(bytes) => {
                                self.whole_of_bytes(tree_id, blob_file, at, head_len, &bytes, cache)
                            }
                            None => self.whole_at_once(
                                tree_id, blob_file, at, offset, head_len, stored, cache,
                            ),
                        }?;
                        Ok(frame)
                    })?
                }
                _ => self.frame(tree_id, blob_file, vhandle.frame, Some(cache))?,
            },
        };
        if !chunks.is_empty() {
            cache.evict_chunks_of_whole(tree_id, at, chunks);
        }
        if first.header.kind != FrameKind::Head {
            return value_in(&first, vhandle.index, key).map(Some);
        }
        check_key(&first, vhandle.index, key)?;
        if let Some(area) = area {
            return self
                .chunks_of_read(tree_id, blob_file, &first, at, &area, cache)
                .map(Some);
        }
        let total = first.list.first().map_or(0, |e| u64::from(e.value_len));
        self.read_covering(
            tree_id,
            blob_file,
            &first,
            vhandle.frame,
            0..total,
            Some(cache),
            None,
        )
        .map(Some)
    }

    /// The value `head` at `at` names, held whole: out of the chunks the cache
    /// holds and, for the others, out of the file.
    ///
    /// # Errors
    ///
    /// As [`Self::read_chunks_whole`].
    fn whole_of_head(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        at: BlobFrameAt,
        cache: &Cache,
    ) -> crate::Result<DecodedFrame> {
        let chunks = chunk_frames(head, at.frame, blob_file.frame_count())?;
        let held: HeldChunks = chunks
            .clone()
            .map(|frame| cache.get_blob_frame(tree_id, BlobFrameAt { frame, ..at }))
            .collect();
        let timer = Cache::time_load();
        let value = self.read_chunks_whole(tree_id, blob_file, head, at.frame, &held)?;
        // Timed as a read only where all of it was read.
        if held.iter().all(Option::is_none) {
            cache.record_blob_loads(tree_id, at.blob_file_id, chunks, timer);
        }
        let mut whole = head.clone().whole(value);
        // Not the head's read, table and all, for the entries' sake.
        whole.entries = crate::Slice::new(&whole.entries);
        Ok(whole)
    }

    /// The chunked value at `at`, held whole, its head and chunks one read of
    /// `stored` bytes at `offset`, and the frames of the chunks taken into it.
    /// Its head alone where the value decodes to more than the cache keeps an
    /// entry of, and then its chunks as stored, which are cached apart.
    ///
    /// # Errors
    ///
    /// As [`Self::chunked_at_once`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one read: its place in the file, its extent, and where its value is cached"
    )]
    fn whole_at_once(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        at: BlobFrameAt,
        offset: u64,
        head_len: usize,
        stored: u32,
        cache: &Cache,
    ) -> crate::Result<(DecodedFrame, Range<u32>, Option<crate::Slice>)> {
        let timer = Cache::time_load();
        let (bytes, head) =
            self.head_and_chunks(tree_id, blob_file, at.frame, offset, head_len, stored)?;
        self.whole_of_read(tree_id, blob_file, at, head_len, &bytes, head, cache, timer)
    }

    /// As [`Self::whole_at_once`], out of `bytes`, that one read as a
    /// multi-get did it and left it to be decoded here.
    ///
    /// # Errors
    ///
    /// A head or chunks that do not check or decode.
    fn whole_of_bytes(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        at: BlobFrameAt,
        head_len: usize,
        bytes: &crate::Slice,
        cache: &Cache,
    ) -> crate::Result<(DecodedFrame, Range<u32>, Option<crate::Slice>)> {
        let timer = Cache::time_load();
        // As long as the value is stored, so longer than its head, which is
        // when it is read under the identity of a whole value at all.
        let head_bytes = bytes.slice(..head_len);
        let mut decoded = 0;
        let head = Reader::decode_at(blob_file, at.frame, &head_bytes, &mut decoded);
        self.count_decoded(decoded);
        self.whole_of_read(tree_id, blob_file, at, head_len, bytes, head?, cache, timer)
    }

    /// The value `head` at `at` names out of `bytes`, the read of it and its
    /// chunks that `timer` timed: see [`Self::whole_at_once`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one read: its place, its bytes and head, and where its value is cached"
    )]
    fn whole_of_read(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        at: BlobFrameAt,
        head_len: usize,
        bytes: &crate::Slice,
        head: DecodedFrame,
        cache: &Cache,
        timer: crate::inflight::LoadTimer,
    ) -> crate::Result<(DecodedFrame, Range<u32>, Option<crate::Slice>)> {
        if head.header.kind != FrameKind::Head {
            let (frame, copied) = own_frame(head, bytes, true);
            self.count_gather(copied);
            return Ok((frame, 0..0, None));
        }
        if head.whole_weight() > cache.max_entry_weight() {
            let chunks = chunk_frames(&head, at.frame, blob_file.frame_count())?;
            cache.record_blob_loads(tree_id, at.blob_file_id, at.frame..chunks.end, timer);
            let (head, copied) = own_frame(head, bytes, true);
            self.count_gather(copied);
            return Ok((head, 0..0, Some(bytes.slice(head_len..))));
        }
        let (whole, chunks) = self.whole_read(blob_file, head, at, bytes, head_len)?;
        cache.record_blob_loads(tree_id, at.blob_file_id, at.frame..chunks.end, timer);
        Ok((whole, chunks, None))
    }

    /// The value `head` at `at` names, held whole, out of `bytes`, the read of
    /// its head, `head_len` of them, and its chunks, and the frames of those:
    /// the caller that caches the value takes them out of the cache then.
    ///
    /// # Errors
    ///
    /// Chunks that are not the ones `head` lists, or do not check or decode.
    pub(crate) fn whole_read(
        &self,
        blob_file: &BlobFile,
        head: DecodedFrame,
        at: BlobFrameAt,
        bytes: &crate::Slice,
        head_len: usize,
    ) -> crate::Result<(DecodedFrame, Range<u32>)> {
        let chunks = chunk_frames(&head, at.frame, blob_file.frame_count())?;
        let value = self.stored_chunks(blob_file, &head, &bytes.slice(head_len..))?;
        let mut whole = head.whole(value);
        // A value handed out of the read as it lies keeps the read, which is
        // the value but for its head; a decoded one must not keep the stored
        // bytes for its entries' sake.
        if views(&whole.payload, bytes) {
            // The chunk table lies right after the entries: held with them, it
            // is weighed with the memory it keeps.
            whole.entries = bytes.slice(FRAME_HEADER_LEN..head_len);
            return Ok((whole, chunks));
        }
        let (whole, copied) = own_frame(whole, bytes, true);
        self.count_gather(copied);
        Ok((whole, chunks))
    }

    /// Where the head of the chunked value `vhandle` names lies, and its
    /// length, when the value's `stored` bytes are its head and its chunks,
    /// which one read takes; `None` otherwise.
    ///
    /// # Errors
    ///
    /// A frame the file does not list.
    fn span_at_once(
        blob_file: &BlobFile,
        vhandle: &ValueHandle,
        stored: u32,
    ) -> crate::Result<Option<(u64, usize)>> {
        let (offset, head_len) = Reader::frame_span(blob_file, vhandle.frame)?;
        let at_once =
            stored as usize > head_len && blob_file.is_frame_boundary(offset + u64::from(stored));
        Ok(at_once.then_some((offset, head_len)))
    }

    /// The `stored` bytes at `offset` in one read, and `frame`, of `head_len`
    /// bytes, which they start with, decoded as a view of them.
    ///
    /// # Errors
    ///
    /// The blob file's open or read failures, and a frame that does not check.
    fn head_and_chunks(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        frame: u32,
        offset: u64,
        head_len: usize,
        stored: u32,
    ) -> crate::Result<(crate::Slice, DecodedFrame)> {
        let file = self.file(tree_id, blob_file)?;
        let len = stored as usize;
        self.count_request(len);
        let bytes = self.read_value(blob_file, file.as_ref(), offset, len, None)?;
        let mut decoded = 0;
        let head = Reader::decode_at(blob_file, frame, &bytes.slice(..head_len), &mut decoded);
        self.count_decoded(decoded);
        Ok((bytes, head?))
    }

    /// The value `head` names out of `area`, its chunks as stored (see
    /// [`assemble_stored`]).
    ///
    /// # Errors
    ///
    /// As [`assemble_stored`].
    pub(crate) fn stored_chunks(
        &self,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        area: &crate::Slice,
    ) -> crate::Result<UserValue> {
        let mut decoded = 0;
        let value = assemble_stored(
            head,
            area,
            blob_file.0.meta.compression,
            #[cfg(zstd_any)]
            blob_file.0.zstd_dictionary.as_deref(),
            &mut decoded,
        );
        self.count_decoded(decoded);
        value
    }

    /// The chunked value `vhandle` names, `stored` bytes from its head on, as
    /// one read of its head and its chunks, which lie back to back after it;
    /// `None` when it is not read that way, and then [`Self::get`] reads it.
    ///
    /// Read apart, the head's small read starts the kernel's readahead with a
    /// small window, and the chunks right after it are read as that stream's
    /// next windows, growing one after the other, each waiting for the device:
    /// a cold 4 MiB value took three times what one read of it takes.
    ///
    /// # Errors
    ///
    /// The blob file's open or read failures, and a head or chunks that do not
    /// check or are not `key`'s.
    fn chunked_at_once(
        &self,
        tree_id: TreeId,
        key: &[u8],
        vhandle: &ValueHandle,
        stored: u32,
    ) -> crate::Result<Option<UserValue>> {
        let Some(blob_file) = self.blob_files.get(vhandle.blob_file_id) else {
            return Ok(None);
        };
        let Some((offset, head_len)) = Self::span_at_once(blob_file, vhandle, stored)? else {
            return Ok(None);
        };
        let (bytes, head) =
            self.head_and_chunks(tree_id, blob_file, vhandle.frame, offset, head_len, stored)?;
        if head.header.kind != FrameKind::Head {
            return Ok(None);
        }
        check_key(&head, vhandle.index, key)?;
        self.stored_chunks(blob_file, &head, &bytes.slice(head_len..))
            .map(Some)
    }

    /// The value of the record `vhandle` names in its packed block of
    /// `blob_file`, out of `bytes`, the record as read: checked to be `key`'s,
    /// decoded, left to be cached (see [`Self::keeps_record`]) and handed to
    /// the reads waiting on `lead`.
    ///
    /// # Errors
    ///
    /// As [`Self::record_value`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one record: its place, its bytes, and who takes it besides this read"
    )]
    #[inline]
    pub(crate) fn record_read(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        key: &[u8],
        vhandle: &ValueHandle,
        bytes: &crate::Slice,
        cache: &Cache,
        lead: Option<crate::cache::BlobLead<'_>>,
    ) -> crate::Result<UserValue> {
        let record = checked_record(key, bytes)
            .map_err(|e| reader::excised_or(e, blob_file, vhandle.frame, bytes))?;
        let waiters = lead.filter(crate::cache::BlobLead::has_waiters);
        let keep = self.keeps_record(tree_id, vhandle, &record, cache);
        if waiters.is_none() && !keep {
            return self.record_value(blob_file, &record, bytes);
        }
        // The record the waiters take is the one the cache keeps, built once,
        // and the value this read hands out is a view of it.
        let (cached, value) = self.cached_record(blob_file, &record, bytes)?;
        let value = cached.slice(value);
        if let Some(lead) = waiters {
            lead.hand_over(cached.clone());
        }
        if keep {
            cache.fill_blob_record(tree_id, vhandle.frame_at(), vhandle.index, cached);
        }
        Ok(value)
    }

    /// The value of `record`, parsed out of `bytes`, decoded under
    /// `blob_file`'s codec into a buffer of its own, or a view of `bytes` for
    /// a value stored as it is.
    ///
    /// # Errors
    ///
    /// A value that does not decode.
    fn record_value(
        &self,
        blob_file: &BlobFile,
        record: &packed::Record,
        bytes: &crate::Slice,
    ) -> crate::Result<UserValue> {
        let mut decoded = 0;
        let value = packed::record_value(
            record,
            bytes,
            blob_file.0.meta.compression,
            #[cfg(zstd_any)]
            blob_file.0.zstd_dictionary.as_deref(),
            &mut decoded,
        );
        self.count_decoded(decoded);
        value
    }

    /// `record`, parsed out of `bytes`, as the cache holds it, its value
    /// decoded under `blob_file`'s codec straight into it, and where that
    /// value lies in it (see [`packed::cached_record`]).
    ///
    /// # Errors
    ///
    /// A value that does not decode.
    fn cached_record(
        &self,
        blob_file: &BlobFile,
        record: &packed::Record,
        bytes: &crate::Slice,
    ) -> crate::Result<(crate::Slice, core::ops::Range<usize>)> {
        let mut decoded = 0;
        let cached = packed::cached_record(
            record,
            bytes,
            blob_file.0.meta.compression,
            #[cfg(zstd_any)]
            blob_file.0.zstd_dictionary.as_deref(),
            &mut decoded,
        );
        self.count_decoded(decoded);
        cached
    }

    /// Whether a packed value read alone is cached, decided from its record
    /// before its value is decoded, so a value cached is decoded straight into
    /// the record the cache keeps: under [`BlobCacheFill::Always`] as every
    /// value read is, and otherwise only into a shard of the cache that has
    /// filled once, there as its admission takes it.
    ///
    /// A shard still filling would grow for it: every insert there touches
    /// fresh memory and the shard's table copies itself as it doubles, on the
    /// read's path, which is where the slowest reads of a cache filling up
    /// came from. A shard that has filled has grown to what it holds: an
    /// insert takes the place of what it evicts, and the allocator hands that
    /// memory to the next one. Into its room a value goes on its first miss,
    /// past it only on a miss that repeats a recent one, so a value read once
    /// is not cached to be evicted unread.
    fn keeps_record(
        &self,
        tree_id: TreeId,
        vhandle: &ValueHandle,
        record: &packed::Record,
        cache: &Cache,
    ) -> bool {
        let at = vhandle.frame_at();
        let weight = packed::cached_record_len(record) as u64;
        self.fill.fills() || cache.admit_blob_record(tree_id, at, vhandle.index, weight)
    }

    /// Reads bytes `range` of one separated value: of a chunked value, only
    /// the chunks the range covers are read.
    ///
    /// # Errors
    ///
    /// [`crate::Error::ValueRange`] for a range outside the value, and as
    /// [`Self::get`].
    pub(crate) fn get_range(
        &self,
        tree_id: TreeId,
        key: &[u8],
        vhandle: &ValueHandle,
        stored: Stored,
        range: Range<u64>,
        cache: &Cache,
    ) -> crate::Result<Option<UserValue>> {
        self.read(
            tree_id,
            key,
            vhandle,
            Some(range),
            self.cache_of(stored, cache),
            Some(cache),
        )
    }

    /// Reads the value `vhandle` names, or bytes `range` of it, through
    /// `cache`; `streams` follows the ranges read, to read ahead of them.
    fn read(
        &self,
        tree_id: TreeId,
        key: &[u8],
        vhandle: &ValueHandle,
        range: Option<Range<u64>>,
        cache: Option<&Cache>,
        streams: Option<&Cache>,
    ) -> crate::Result<Option<UserValue>> {
        let Some(blob_file) = self.blob_files.get(vhandle.blob_file_id) else {
            return Ok(None);
        };
        let first = self.frame(tree_id, blob_file, vhandle.frame, cache)?;
        if first.header.kind != FrameKind::Head {
            let value = value_in(&first, vhandle.index, key)?;
            return Ok(Some(match range {
                None => value,
                Some(range) => slice_range(&value, &range)?,
            }));
        }
        check_key(&first, vhandle.index, key)?;
        let total = first.list.first().map_or(0, |e| u64::from(e.value_len));
        // A whole value its read does not cache is built in place, its chunks
        // read into it, and none decoded on its own.
        if range.is_none() && !self.fill.fills() {
            return self
                .read_chunks_whole(tree_id, blob_file, &first, vhandle.frame, &[])
                .map(Some);
        }
        let range = range.unwrap_or(0..total);
        check_range(&range, total)?;
        // An empty range inside a chunk covers that chunk by its rounding,
        // but needs none of its bytes.
        if range.is_empty() {
            return Ok(Some(UserValue::empty()));
        }
        self.read_covering(
            tree_id,
            blob_file,
            &first,
            vhandle.frame,
            range,
            cache,
            streams,
        )
        .map(Some)
    }

    /// Bytes `range`, not empty, of the value `head`, frame `head_frame` of
    /// `blob_file`, names: out of the chunks it covers, each from the cache or
    /// read now.
    ///
    /// # Errors
    ///
    /// As [`Self::chunk_missed`], and a chunk that does not fit the head's table.
    #[expect(
        clippy::inline_always,
        reason = "a range of a cached chunk is read in one function, with no call between its halves"
    )]
    #[expect(
        clippy::too_many_arguments,
        reason = "one range: its value's place and head, and what caches and follows it"
    )]
    #[inline(always)]
    fn read_covering(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        head_frame: u32,
        range: Range<u64>,
        cache: Option<&Cache>,
        streams: Option<&Cache>,
    ) -> crate::Result<UserValue> {
        let table = head.chunk_table()?;
        let (covered, skip) = covering_chunks(table.0, &range);
        let streams = streams.map(|streams| Followed {
            streams,
            from_start: skip == 0,
        });
        // A range within one chunk is a view into it, with no list to gather.
        if covered.end - covered.start == 1 {
            let place = BlobFrameAt {
                blob_file_id: blob_file.id(),
                frame: chunk_frame(head_frame, covered.start)?,
            };
            let chunk = match cache.and_then(|cache| cache.get_blob_frame(tree_id, place)) {
                Some(cached) => HeldFrame::Shared(cached),
                None => self.chunk_missed(
                    tree_id,
                    blob_file,
                    head,
                    head_frame,
                    covered.start,
                    cache,
                    streams,
                )?,
            };
            let total = head.list.first().map_or(0, |e| u64::from(e.value_len));
            let len = range.end - range.start;
            return part_of_chunk(&chunk, covered.start, table, total, skip, len);
        }
        let (chunks, read) = self.chunks(
            tree_id, blob_file, head, head_frame, &covered, cache, streams,
        )?;
        if let Some(read) = read
            && let Some(value) =
                view_of_read(head, &chunks, &range, &read, blob_file.0.meta.compression)?
        {
            return Ok(value);
        }
        let value = assemble(head, &chunks, Some(&range))?;
        // A range across chunks is gathered into a buffer of its own.
        self.count_gather(value.len());
        Ok(value)
    }

    /// Chunks `covered` of the value `head`, frame `head_frame` of
    /// `blob_file`, names: from the cache, or from another read of them, and
    /// each run of those left, which lie back to back, asked of the device at
    /// once. With them the bytes read, where one request read them all.
    ///
    /// # Errors
    ///
    /// As [`Self::chunk_missed`].
    #[expect(
        clippy::too_many_arguments,
        reason = "one run of chunks: its value's place and head, and what caches and follows it"
    )]
    #[inline(never)]
    fn chunks(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        head_frame: u32,
        covered: &Range<u32>,
        cache: Option<&Cache>,
        streams: Option<Followed<'_>>,
    ) -> crate::Result<(Vec<HeldFrame>, Option<crate::Slice>)> {
        // The run is bounded by the head's table before a buffer is sized by
        // it.
        let (_, count) = head.chunk_table()?;
        if covered.end > count {
            return Err(super::blob_file::reader::invalid_blob());
        }
        let mut held = Vec::with_capacity((covered.end - covered.start) as usize);
        // The run of missing chunks met last, and the leads of its loads.
        let mut run = covered.start..covered.start;
        let mut leads = ChunkLeads::new();
        let mut followed = false;
        let mut ahead = None;
        for at in covered.clone() {
            let found = match cache {
                None => None,
                Some(cache) => {
                    let place = BlobFrameAt {
                        blob_file_id: blob_file.id(),
                        frame: chunk_frame(head_frame, at)?,
                    };
                    self.chunk_held(tree_id, place, cache, at, &mut leads)
                }
            };
            let Some(found) = found else {
                run.end = at + 1;
                continue;
            };
            if !run.is_empty() {
                if !followed {
                    ahead = self.read_ahead(tree_id, blob_file, head, head_frame, covered, streams);
                    followed = true;
                }
                self.read_run(
                    tree_id, blob_file, head, head_frame, &run, cache, &mut ahead, &mut leads,
                    &mut held,
                )?;
            }
            held.push(HeldFrame::Shared(found));
            run = at + 1..at + 1;
        }
        if !run.is_empty() {
            if !followed {
                ahead = self.read_ahead(tree_id, blob_file, head, head_frame, covered, streams);
            }
            let read = self.read_run(
                tree_id, blob_file, head, head_frame, &run, cache, &mut ahead, &mut leads,
                &mut held,
            )?;
            if run == *covered {
                return Ok((held, read));
            }
        }
        Ok((held, None))
    }

    /// The chunk at `place`, number `at` of its value, if the cache holds it
    /// or another read hands it over; otherwise it is this read's to read, its
    /// lead added to `leads` where it has one.
    fn chunk_held<'c>(
        &self,
        tree_id: TreeId,
        place: BlobFrameAt,
        cache: &'c Cache,
        at: u32,
        leads: &mut ChunkLeads<'c>,
    ) -> Option<Arc<DecodedFrame>> {
        if let Some(cached) = cache.get_blob_frame(tree_id, place) {
            return Some(cached);
        }
        match cache.claim_chunk(tree_id, place) {
            crate::cache::ChunkClaim::Shared(shared) => {
                self.take_shared(tree_id, place, cache, &shared);
                Some(shared)
            }
            crate::cache::ChunkClaim::Lead(lead) => {
                // A read that finished between the miss above and this claim
                // left its chunk in the cache, when the fill policy let it.
                if let Some(cached) = cache.get_blob_frame(tree_id, place) {
                    lead.publish(cache, tree_id, place, &cached, false);
                    return Some(cached);
                }
                leads.push((at, lead));
                None
            }
            crate::cache::ChunkClaim::Alone => None,
        }
    }

    /// Reads chunks `run`, not empty, each cached as this read caches what it
    /// reads and handed to the reads waiting on the leads of it, and adds them
    /// to `held`. `leads`, of chunks of the run alone, are all taken. What
    /// `ahead` names is asked for if the run waits. Returns the bytes read,
    /// where one request read them all.
    #[expect(
        clippy::too_many_arguments,
        reason = "one request: its value's place and head, its chunks, and who takes them"
    )]
    fn read_run(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        head_frame: u32,
        run: &Range<u32>,
        cache: Option<&Cache>,
        ahead: &mut Option<AskAhead<'_>>,
        leads: &mut ChunkLeads<'_>,
        held: &mut Vec<HeldFrame>,
    ) -> crate::Result<Option<crate::Slice>> {
        let malformed = super::blob_file::reader::invalid_blob;
        let timer = Cache::time_load();
        let (start, end) = chunks_span(blob_file, head_frame, run)?;
        let len = usize::try_from(end - start).map_err(|_| malformed())?;
        let file = self.file(tree_id, blob_file)?;
        let alone = run.end - run.start == 1;
        let by_chunk =
            !alone && cache.is_some() && self.by_chunk(blob_file, file.as_ref(), start, len, ahead);
        let bytes = if by_chunk {
            None
        } else {
            self.count_request(len);
            Some(self.read_value(blob_file, file.as_ref(), start, len, ahead.take())?)
        };
        let mut leads = leads.drain(..).peekable();
        for at in run.clone() {
            let (from, to) = chunks_span(blob_file, head_frame, &(at..at + 1))?;
            let stored = if let Some(bytes) = &bytes {
                // Within the run read: the index's starts only grow, which is
                // checked where it is decoded.
                let part = usize::try_from(from - start).map_err(|_| malformed())?
                    ..usize::try_from(to - start).map_err(|_| malformed())?;
                bytes.slice(part)
            } else {
                let len = usize::try_from(to - from).map_err(|_| malformed())?;
                self.count_request(len);
                if let Some(ask) = &*ahead {
                    let (bytes, waited) =
                        Self::read_held(blob_file, file.as_ref(), from, len, end, ask)?;
                    if waited {
                        *ahead = None;
                    }
                    bytes
                } else {
                    crate::file::read_exact(file.as_ref(), from, len)?
                }
            };
            let mut decoded = 0;
            let parsed = Reader::decode_chunk(blob_file, head, at, &stored, &mut decoded);
            self.count_decoded(decoded);
            let chunk = parsed?;
            let Some(cache) = cache else {
                held.push(HeldFrame::Own(chunk));
                continue;
            };
            let place = BlobFrameAt {
                blob_file_id: blob_file.id(),
                frame: chunk_frame(head_frame, at)?,
            };
            let lead = leads.next_if(|(led, _)| *led == at).map(|(_, lead)| lead);
            let read = bytes.as_ref().filter(|_| !alone);
            held.push(self.keep_chunk(tree_id, place, cache, lead, chunk, read));
        }
        if let Some(cache) = cache {
            let frames = chunk_frame(head_frame, run.start)?..chunk_frame(head_frame, run.end)?;
            cache.record_blob_loads(tree_id, blob_file.id(), frames, timer);
        }
        Ok(bytes)
    }

    /// The chunk at `place` this read decoded, kept as [`Self::keep_read`]
    /// keeps a frame, and detached from `read`, the request of several it came
    /// in: cached as a view it would keep all of that.
    #[inline]
    fn keep_chunk(
        &self,
        tree_id: TreeId,
        place: BlobFrameAt,
        cache: &Cache,
        lead: Option<crate::cache::BlobLead<'_>>,
        chunk: DecodedFrame,
        read: Option<&crate::Slice>,
    ) -> HeldFrame {
        let chunk = match read {
            Some(read) => {
                let (chunk, copied) = own_frame(chunk, read, true);
                self.count_gather(copied);
                chunk
            }
            None => chunk,
        };
        let fills = caches(self.fill, cache, tree_id, place, &chunk);
        Self::keep_read(tree_id, place, cache, lead, chunk, fills)
    }

    /// The value `head` at `at` names, too heavy to be cached whole, gathered
    /// out of `area`, its chunks as stored, which the read of the head brought:
    /// each chunk is cached apart, as a read of it would cache it.
    ///
    /// # Errors
    ///
    /// Chunks that are not the ones `head` lists, or do not check or decode.
    fn chunks_of_read(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        at: BlobFrameAt,
        area: &crate::Slice,
        cache: &Cache,
    ) -> crate::Result<UserValue> {
        let malformed = super::blob_file::reader::invalid_blob;
        let frames = chunk_frames(head, at.frame, blob_file.frame_count())?;
        // On the heap for a value of few chunks too: each of them is allocated
        // twice below, its bytes and its place in the cache, and the frames are
        // too large to move about on the stack for one allocation less.
        let mut held = Vec::with_capacity((frames.end - frames.start) as usize);
        let mut from = 0;
        for (nth, frame) in (0..).zip(frames) {
            let (_, span) = Reader::frame_span(blob_file, frame)?;
            // `from` never passes the area's end; adding first could overflow
            // 32 bits.
            if span > area.len() - from {
                return Err(malformed());
            }
            let to = from + span;
            let place = BlobFrameAt { frame, ..at };
            // A range read may have left it.
            held.push(if let Some(cached) = cache.get_blob_frame(tree_id, place) {
                HeldFrame::Shared(cached)
            } else {
                let mut decoded = 0;
                let stored = area.slice(from..to);
                let parsed = Reader::decode_chunk(blob_file, head, nth, &stored, &mut decoded);
                self.count_decoded(decoded);
                self.keep_chunk(tree_id, place, cache, None, parsed?, Some(area))
            });
            from = to;
        }
        let value = assemble(head, &held, None)?;
        self.count_gather(value.len());
        Ok(value)
    }

    /// The chunked value `head`, frame `head_frame` of `blob_file`, read whole
    /// into one allocation: a run of chunks stored as they are is read at once
    /// straight into the place it takes in the value, and a
    /// compressed chunk is read and decompressed into its place. No chunk is
    /// held decoded on its own, so the value costs what a value of a frame of
    /// its own does: one copy of its bytes out of the file. A chunk `held`
    /// names by its place among the value's is copied out of there, not read.
    ///
    /// # Errors
    ///
    /// The blob file's open or read failures, and a chunk that does not check
    /// or does not fit the head's table.
    fn read_chunks_whole(
        &self,
        tree_id: TreeId,
        blob_file: &BlobFile,
        head: &DecodedFrame,
        head_frame: u32,
        held: &[Option<Arc<DecodedFrame>>],
    ) -> crate::Result<UserValue> {
        use crate::vlog::blob_file::frame::{check_chunk, decode_chunk_into};

        let malformed = || crate::Error::InvalidHeader("Blob");
        let specs = head.chunks()?;
        let total = head.list.first().map_or(0, |e| u64::from(e.value_len));
        let len = usize::try_from(total).map_err(|_| malformed())?;
        let chunks = chunk_frames(head, head_frame, blob_file.frame_count())?;
        if (chunks.end - chunks.start) as usize != specs.len() {
            return Err(malformed());
        }
        let held_at = |at: usize| held.get(at).and_then(Option::as_ref);
        // A value held whole in its chunks needs no file.
        let file = if (0..specs.len()).all(|at| held_at(at).is_some()) {
            None
        } else {
            Some(self.file(tree_id, blob_file)?)
        };
        let compression = blob_file.0.meta.compression;

        // Each chunk where the frame index places it, of the length its row
        // in the head's table gives.
        let mut placed =
            smallvec::SmallVec::<(crate::vlog::blob_file::frame::ChunkSpec, u64), 8>::with_capacity(
                specs.len(),
            );
        for (spec, frame) in specs.zip(chunks) {
            let spec = spec?;
            let (start, end) = blob_file.frame_span(frame).ok_or_else(malformed)?;
            if end - start != u64::from(spec.stored_len) || !spec.fits(compression) {
                return Err(malformed());
            }
            placed.push((spec, start));
        }

        let mut value = crate::slice::UnfilledSlice::for_value(len);
        let mut target = value.target();
        let mut at = 0;
        let mut gathered = 0;
        while let Some(&(spec, start)) = placed.get(at) {
            if let Some(chunk) = held_at(at) {
                let len = spec.raw_len as usize;
                if chunk.header.kind != FrameKind::Chunk || chunk.payload.len() != len {
                    return Err(malformed());
                }
                target.append(&chunk.payload);
                gathered += len;
                at += 1;
                continue;
            }
            let file = file.as_ref().ok_or_else(malformed)?;
            // The run of chunks to read from here, all stored as they are or
            // all compressed: back to back in the file, so one request reads
            // them all.
            let as_is = spec.is_stored_as_is(compression);
            let run_end = placed
                .iter()
                .enumerate()
                .skip(at)
                .find(|(n, (spec, _))| {
                    spec.is_stored_as_is(compression) != as_is || held_at(*n).is_some()
                })
                .map_or(placed.len(), |(n, _)| n);
            let run = placed.get(at..run_end).unwrap_or_default();
            if !as_is {
                // Up to where the last one ends: 32 bits need not hold the
                // length a head and its index claim.
                let end = run
                    .last()
                    .map_or(start, |(spec, from)| from + u64::from(spec.stored_len));
                let stored_len = usize::try_from(end - start).map_err(|_| malformed())?;
                self.count_request(stored_len);
                let bytes = self.read_value(blob_file, file.as_ref(), start, stored_len, None)?;
                let mut from = 0;
                for (spec, _) in run {
                    let to = from + spec.stored_len as usize;
                    let mut part = target.portion(target.filled(), spec.raw_len as usize);
                    let mut decoded = 0;
                    let checked = decode_chunk_into(
                        spec,
                        bytes.get(from..to).ok_or_else(malformed)?,
                        compression,
                        #[cfg(zstd_any)]
                        blob_file.0.zstd_dictionary.as_deref(),
                        part.init_mut(),
                        &mut decoded,
                    );
                    self.count_decoded(decoded);
                    checked?;
                    part.set_filled(spec.raw_len as usize)?;
                    target.extend_from_portion(spec.raw_len as usize);
                    from = to;
                }
                at = run_end;
                continue;
            }
            // In the value they lie back to back too: read straight into it.
            let run_len: usize = run.iter().map(|(spec, _)| spec.raw_len as usize).sum();
            self.count_request(run_len);
            let mut part = target.portion(target.filled(), run_len);
            self.fill_value(file.as_ref(), start, &mut part)?;
            if part.filled() != run_len {
                return Err(malformed());
            }
            let mut from = 0;
            for (spec, _) in run {
                let to = from + spec.raw_len as usize;
                check_chunk(spec, part.init_mut().get(from..to).ok_or_else(malformed)?)?;
                from = to;
            }
            self.count_decoded(run_len);
            target.extend_from_portion(run_len);
            at = run_end;
        }
        if target.filled() != len {
            return Err(malformed());
        }
        if gathered > 0 {
            self.count_gather(gathered);
        }
        // SAFETY: every byte of the value was filled above, chunk by chunk,
        // as `target` counted them.
        #[expect(unsafe_code, reason = "see safety")]
        Ok(unsafe { value.assume_filled() })
    }

    /// Warms the cache, or the read's own store, with the frames a run of
    /// upcoming separated values lie in, coalescing frames close together
    /// into as few reads as possible.
    ///
    /// A scan resolves one value per [`get`](Self::get). Values land in the
    /// blob file in the order the flush wrote them, which is key order, so a
    /// scan's next handles are usually in the same block or the next frames:
    /// reading them at once turns a stream of small reads into a few large
    /// ones.
    ///
    /// Purely an I/O optimization, and best-effort in both directions: it never
    /// changes which bytes [`get`](Self::get) returns (the same check
    /// validates either path), and any failure here is dropped so the read
    /// walk handles that value authoritatively, including reporting its
    /// corruption.
    ///
    /// `items` is `(key, handle, how the value is stored)` in scan order, and is CONSUMED as the
    /// working buffer: it is filtered and sorted in place.
    ///
    /// `max_gap` is how many wasted bytes between two frames are worth
    /// swallowing to merge their reads; `max_read` caps a single coalesced
    /// read.
    pub(crate) fn prefetch(
        &self,
        tree_id: TreeId,
        items: &mut Vec<(&[u8], ValueHandle, Stored)>,
        cache: &Cache,
        max_gap: u64,
        max_read: usize,
        mut into: PrefetchInto<'_>,
    ) {
        // Into the cache, warm at most half of it, so a prefetch cannot evict
        // more than it contributes; mirrors the block prewarm's bound. Into
        // the read's own store, what one coalesced read may hold.
        let half = match into {
            PrefetchInto::Cache => cache.capacity() / 2,
            PrefetchInto::Local(_) => max_read as u64,
        };
        if half == 0 {
            return;
        }

        // One entry per frame to read: frames already held need no read, and
        // the values of one block share their frame.
        items.retain(|(_, vhandle, _)| {
            let held = match &into {
                PrefetchInto::Cache => cache.contains_blob_frame(tree_id, vhandle.frame_at()),
                PrefetchInto::Local(store) => store.frames.contains_key(&vhandle.frame_at()),
            };
            !held && self.blob_files.get(vhandle.blob_file_id).is_some()
        });
        let key =
            |(_, vhandle, _): &(&[u8], ValueHandle, Stored)| (vhandle.blob_file_id, vhandle.frame);
        if !items.is_sorted_by_key(key) {
            items.sort_unstable_by_key(key);
        }
        // Whether each frame serves more than one value: read once ahead, a
        // block several values share spares each of them a read of it.
        let mut shared: Vec<bool> = Vec::with_capacity(items.len());
        let mut prev = None;
        for item in items.iter() {
            let at = key(item);
            // A frame seen before was pushed when it was first seen.
            match shared.last_mut() {
                Some(last) if prev == Some(at) => *last = true,
                _ => shared.push(false),
            }
            prev = Some(at);
        }
        items.dedup_by_key(|item| key(item));
        // A read that does not fill the cache is still served a block from it: a
        // frame the cache holds needs no read either. Asked once per frame,
        // after the values sharing one are folded into it.
        if matches!(into, PrefetchInto::Local(_)) {
            // `shared` is one flag per item: it keeps the flags of the items
            // kept, in their order.
            let (mut at, mut kept) = (0, 0);
            items.retain(|(_, vhandle, stored)| {
                // A value with frames of its own is the page cache's to
                // keep, and the cache is not asked for it.
                let keep = matches!(stored, Stored::Frames(_))
                    || !cache.contains_blob_frame(tree_id, vhandle.frame_at());
                if keep {
                    shared.swap(kept, at);
                    kept += 1;
                }
                at += 1;
                keep
            });
            shared.truncate(kept);
        }
        // A single cold frame of one value is exactly what `get` already does
        // well; the prefetch earns its keep by merging two or more frames, or
        // by reading once a frame several values share.
        if items.len() < 2 && !shared.contains(&true) {
            return;
        }

        // Spans of frames close together in one file, bounded by the read
        // budget, the extent counted with its gaps.
        let mut read_budget = half;
        let mut spans: Vec<Span> = Vec::new();
        let mut at = 0;
        while at < items.len() && read_budget > 0 {
            let Some(span) = self.span_from(items, at, max_gap, max_read as u64, read_budget)
            else {
                at += 1;
                continue;
            };
            let serves_many = span.frames.end - span.frames.start >= 2
                || shared.get(span.frames.start).copied().unwrap_or(false);
            at = span.frames.end;
            if serves_many {
                read_budget -= span.end - span.start;
                spans.push(span);
            }
        }
        // The spans go out in batches of at most one coalesced read's worth of
        // extent, so the buffers held at once are what one read holds; a
        // window within that (the usual one) is one batch. A batch is read
        // only while the admission budget lasts.
        let mut admit_budget = half;
        let mut start = 0;
        while start < spans.len() && admit_budget > 0 {
            let mut end = start;
            let mut extent = 0u64;
            while let Some(span) = spans.get(end) {
                let width = span.end - span.start;
                if end > start && extent + width > max_read as u64 {
                    break;
                }
                extent += width;
                end += 1;
            }
            if let Some(batch) = spans.get(start..end) {
                self.warm_spans(tree_id, items, batch, cache, &mut into, &mut admit_budget);
            }
            start = end;
        }
    }

    /// [`span_extent`] over the frames this accessor's blob files place.
    fn span_from(
        &self,
        items: &[(&[u8], ValueHandle, Stored)],
        start: usize,
        max_gap: u64,
        max_read: u64,
        read_budget: u64,
    ) -> Option<Span> {
        span_extent(items, start, max_gap, max_read, read_budget, |vhandle| {
            self.blob_files
                .get(vhandle.blob_file_id)?
                .frame_span(vhandle.frame)
        })
    }

    /// Reads every one of `spans` of `items` in one batched call per
    /// filesystem (a window's blob files are normally all one backend's),
    /// then decodes the frames each covers into the cache, or into the read's
    /// own store, in span order. A span whose file will not open or whose
    /// read fails stays cold, and the read walk fetches its values itself.
    fn warm_spans(
        &self,
        tree_id: TreeId,
        items: &[(&[u8], ValueHandle, Stored)],
        spans: &[Span],
        cache: &Cache,
        into: &mut PrefetchInto<'_>,
        admit_budget: &mut u64,
    ) {
        /// One span's read: its span, its blob file and the open file, and
        /// the buffer its extent is read into, `None` when the read fails.
        struct SpanRead<'b> {
            span: usize,
            blob_file: &'b BlobFile,
            file: Arc<dyn crate::fs::FsFile>,
            buf: Option<crate::fs::QueuedBuf>,
        }

        let mut reads: Vec<SpanRead<'_>> = Vec::with_capacity(spans.len());
        for (at, span) in spans.iter().enumerate() {
            let Some((_, first, _)) = items.get(span.frames.start) else {
                continue;
            };
            let Some(blob_file) = self.blob_files.get(first.blob_file_id) else {
                continue;
            };
            let Ok(file) = self.file(tree_id, blob_file) else {
                continue;
            };
            let Ok(len) = usize::try_from(span.end - span.start) else {
                continue;
            };
            // The whole extent, gaps included: that is what is asked of the
            // filesystem. Charged before the read is issued, so a read the
            // filesystem then fails is counted.
            self.count_request(len);
            #[cfg(feature = "metrics")]
            if let Some(metrics) = self.metrics {
                metrics
                    .blob_bytes_prefetched
                    .fetch_add(len as u64, core::sync::atomic::Ordering::Relaxed);
            }
            reads.push(SpanRead {
                span: at,
                blob_file,
                file,
                buf: Some(crate::fs::QueuedBuf::new(len)),
            });
        }

        // One batched call per filesystem, taking its spans in window order.
        let mut issued = alloc::vec![false; reads.len()];
        while let Some(lead) = issued.iter().position(|issued| !issued) {
            let Some(fs) = reads.get(lead).map(|read| Arc::clone(&read.blob_file.0.fs)) else {
                break;
            };
            let on_fs = |read: &SpanRead<'_>| {
                core::ptr::addr_eq(Arc::as_ptr(&read.blob_file.0.fs), Arc::as_ptr(&fs))
            };
            // In ascending order, so membership is a binary search.
            let group: Vec<usize> = reads
                .iter()
                .enumerate()
                .skip(lead)
                .filter(|(at, read)| issued.get(*at) == Some(&false) && on_fs(read))
                .map(|(at, _)| at)
                .collect();
            for &at in &group {
                if let Some(slot) = issued.get_mut(at) {
                    *slot = true;
                }
            }
            let mut got = alloc::vec![false; group.len()];
            let progress: Vec<_> = {
                let mut reqs: Vec<crate::fs::BlockRead<'_>> = reads
                    .iter_mut()
                    .enumerate()
                    .filter(|(at, _)| group.binary_search(at).is_ok())
                    .filter_map(|(_, read)| {
                        let SpanRead {
                            span,
                            ref file,
                            ref mut buf,
                            ..
                        } = *read;
                        Some(crate::fs::BlockRead {
                            file: file.as_ref(),
                            offset: spans.get(span).map_or(0, |span| span.start),
                            buf: buf.as_mut()?.block_buf(),
                        })
                    })
                    .collect();
                // Best effort: a failed call still hands over the spans it
                // filled, and the others stay cold for the read walk.
                let _ = fs.read_blocks_batched_each(&mut reqs, &mut |index, _| {
                    if let Some(slot) = got.get_mut(index) {
                        *slot = true;
                    }
                });
                reqs.iter().map(|req| req.buf.progress()).collect()
            };
            // Every span of the group had a buffer, so the requests and the
            // group line up.
            for ((&at, got), progress) in group.iter().zip(got).zip(&progress) {
                let Some(read) = reads.get_mut(at) else {
                    continue;
                };
                if let Some(buf) = read.buf.as_mut() {
                    buf.settle(progress);
                }
                if !got || !read.buf.as_ref().is_some_and(crate::fs::QueuedBuf::is_full) {
                    read.buf = None;
                }
            }
        }

        for read in reads {
            if *admit_budget == 0 {
                return;
            }
            let (Some(span), Some(bytes)) = (
                spans.get(read.span),
                read.buf.and_then(crate::fs::QueuedBuf::into_slice),
            ) else {
                continue;
            };
            self.admit_span(
                tree_id,
                items,
                span,
                &bytes,
                read.blob_file,
                cache,
                into,
                admit_budget,
            );
        }
    }

    /// Decodes every frame of `span`, read into `bytes`, into the cache or the
    /// read's own store, spending `admit_budget` by what each frame weighs and
    /// stopping when it runs out.
    #[expect(
        clippy::too_many_arguments,
        reason = "one span: its frames and bytes, its file, and where its frames go under which budget"
    )]
    fn admit_span(
        &self,
        tree_id: TreeId,
        items: &[(&[u8], ValueHandle, Stored)],
        span: &Span,
        bytes: &crate::Slice,
        blob_file: &BlobFile,
        cache: &Cache,
        into: &mut PrefetchInto<'_>,
        admit_budget: &mut u64,
    ) {
        for (_, vhandle, _) in items.get(span.frames.clone()).unwrap_or_default() {
            if *admit_budget == 0 {
                return;
            }
            let Some((start, end)) = blob_file.frame_span(vhandle.frame) else {
                continue;
            };
            let (Ok(from), Ok(to)) = (
                usize::try_from(start - span.start),
                usize::try_from(end - span.start),
            ) else {
                continue;
            };
            if to > bytes.len() {
                continue;
            }
            let mut decoded = 0;
            let parsed = Reader::decode(blob_file, &bytes.slice(from..to), &mut decoded);
            self.count_decoded(decoded);
            let Ok(frame) = parsed else {
                continue;
            };
            // Checked BEFORE inserting, against the weight the cache charges:
            // the decoded frame, not what was read.
            let weight = frame.weight();
            if matches!(into, PrefetchInto::Cache) && weight > cache.max_entry_weight() {
                cache.refuse(weight);
                continue;
            }
            if weight > *admit_budget {
                *admit_budget = 0;
                return;
            }
            *admit_budget -= weight;
            // A frame decoded as stored is a view into the coalesced read;
            // copied out so it does not keep the whole read alive, unless the
            // read is that frame alone: its payload, which a value taken out
            // of it shares with the caller, and its entries, which would keep
            // the read, the gaps between its frames included, for as long as
            // the store holds any of them, past what its budget counts.
            let whole = from == 0 && to == bytes.len();
            let at = vhandle.frame_at();
            match into {
                PrefetchInto::Cache => {
                    let frame = if whole {
                        frame
                    } else {
                        let (frame, copied) = own_frame(frame, bytes, true);
                        self.count_gather(copied);
                        frame
                    };
                    cache.insert_blob_frame(tree_id, at, Arc::new(frame));
                }
                PrefetchInto::Local(store) => {
                    let frame = if whole {
                        frame
                    } else {
                        let (frame, copied) = own_frame(frame, bytes, true);
                        self.count_gather(copied);
                        frame
                    };
                    if let Some(replaced) = store.frames.insert(at, frame) {
                        store.release(replaced);
                    }
                }
            }
        }
    }
}

/// The span of frames that starts with `items[start]`'s: the following frames
/// of the same file within `max_gap` of it, the whole extent within
/// `max_read` and `read_budget`. `span` gives where a handle's frame lies, as
/// its file's index places it. `None` when the first frame is not there, or
/// is wider than that bound: such a frame is left to the direct read, so a
/// span the caller charges to its budget never exceeds what is left of it,
/// however many values share the frame.
fn span_extent(
    items: &[(&[u8], ValueHandle, Stored)],
    start: usize,
    max_gap: u64,
    max_read: u64,
    read_budget: u64,
    span: impl Fn(&ValueHandle) -> Option<(u64, u64)>,
) -> Option<Span> {
    let reach = max_read.min(read_budget);
    let (_, first, _) = items.get(start)?;
    let (span_start, mut span_end) = span(first)?;
    // The first frame alone past the bound is left to the direct read.
    if span_end - span_start > reach {
        return None;
    }
    let mut end = start + 1;
    while let Some((_, next, _)) = items.get(end) {
        if next.blob_file_id != first.blob_file_id {
            break;
        }
        let Some((next_start, next_end)) = span(next) else {
            break;
        };
        // An end past `u64::MAX` is a frame index no writer produced: the
        // span stops rather than merge across a gap of any size.
        let within_gap = span_end
            .checked_add(max_gap)
            .is_some_and(|reach| next_start <= reach);
        let within_reach = next_end
            .checked_sub(span_start)
            .is_some_and(|extent| extent <= reach);
        if !within_gap || !within_reach {
            break;
        }
        span_end = next_end;
        end += 1;
    }
    Some(Span {
        frames: start..end,
        start: span_start,
        end: span_end,
    })
}

/// `frame`, decoded from a file under `compression`, holding its own payload,
/// and its own entries too when `entries` says so, and the bytes copied for
/// that: a frame stored as it is and decoded out of a larger read is a view
/// into it; a compressed one already holds its own.
pub(crate) fn own_frame(frame: DecodedFrame, read: &[u8], entries: bool) -> (DecodedFrame, usize) {
    // Only what lies in `read` is copied: a payload the decode built for
    // itself (decompressed, or gathered out of a packed block's records)
    // already holds no part of the read.
    let copy_payload = views(&frame.payload, read);
    // A packed block stored as it is keeps its values where they lie in its
    // records: one copy serves as both.
    if copy_payload && frame.payload.as_ptr_range() == frame.entries.as_ptr_range() {
        let copied = frame.payload.len();
        let own = crate::Slice::new(&frame.payload);
        return (
            DecodedFrame {
                entries: own.clone(),
                payload: own,
                ..frame
            },
            copied,
        );
    }
    let copy_entries = entries && views(&frame.entries, read);
    let copied = if copy_entries { frame.entries.len() } else { 0 }
        + if copy_payload { frame.payload.len() } else { 0 };
    let frame = DecodedFrame {
        entries: if copy_entries {
            crate::Slice::new(&frame.entries)
        } else {
            frame.entries
        },
        payload: if copy_payload {
            crate::Slice::new(&frame.payload)
        } else {
            frame.payload
        },
        ..frame
    };
    (frame, copied)
}

/// The number in its file of chunk `at` of the value whose head is frame
/// `head_frame`: the chunks are the frames right after it.
///
/// # Errors
///
/// A number past the largest a frame can have.
fn chunk_frame(head_frame: u32, at: u32) -> crate::Result<u32> {
    head_frame
        .checked_add(1)
        .and_then(|first| first.checked_add(at))
        .ok_or_else(super::blob_file::reader::invalid_blob)
}

/// Where in `blob_file` chunks `chunks`, not empty, of the value whose head is
/// frame `head_frame` lie, back to back.
///
/// # Errors
///
/// A chunk the file does not list.
fn chunks_span(
    blob_file: &BlobFile,
    head_frame: u32,
    chunks: &Range<u32>,
) -> crate::Result<(u64, u64)> {
    let malformed = super::blob_file::reader::invalid_blob;
    let last = chunks.end.checked_sub(1).ok_or_else(malformed)?;
    let first = chunk_frame(head_frame, chunks.start)?;
    let (start, _) = blob_file.frame_span(first).ok_or_else(malformed)?;
    let (_, end) = blob_file
        .frame_span(chunk_frame(head_frame, last)?)
        .ok_or_else(malformed)?;
    debug_assert!(start < end, "the index's starts grow");
    Ok((start, end))
}

/// Whether `part` is a view into `read`: a non-empty run of its bytes.
fn views(part: &[u8], read: &[u8]) -> bool {
    let (part, read) = (part.as_ptr_range(), read.as_ptr_range());
    part.start != part.end && read.start <= part.start && part.end <= read.end
}

/// Checks that `range` lies within a value of `len` bytes.
///
/// # Errors
///
/// [`crate::Error::ValueRange`] when it does not.
pub(crate) fn check_range(range: &Range<u64>, len: u64) -> crate::Result<()> {
    if range.start > range.end || range.end > len {
        return Err(crate::Error::ValueRange {
            start: range.start,
            end: range.end,
            len,
        });
    }
    Ok(())
}

/// Bytes `range` of `value`.
///
/// # Errors
///
/// [`crate::Error::ValueRange`] for a range outside the value.
pub(crate) fn slice_range(value: &UserValue, range: &Range<u64>) -> crate::Result<UserValue> {
    check_range(range, value.len() as u64)?;
    // Within the value's length, which is a `usize`.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "bounded by the value's length just above"
    )]
    Ok(value.slice(range.start as usize..range.end as usize))
}

/// One coalesced read of a window: the frames it covers, by their places in
/// the window, and the extent of the blob file it reads, gaps included.
struct Span {
    frames: Range<usize>,
    start: u64,
    end: u64,
}

#[cfg(test)]
#[expect(clippy::expect_used, reason = "test code")]
mod tests;

#[cfg(test)]
#[expect(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    reason = "test code"
)]
mod range_tests;
