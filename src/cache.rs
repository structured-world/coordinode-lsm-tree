// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::GlobalTableId;
#[cfg(feature = "zstd")]
use crate::UserKey;
use crate::sharded_cache::{Priority, ShardedCache, Weighter};
use crate::table::block::{BlockType, Decodable, DecoderMeta, Header, ParsedItem, TrailerLayout};
use crate::table::{Block, BlockOffset};
use crate::value::InternalValue;

const TAG_BLOCK: u8 = 0;
const TAG_BLOB: u8 = 1;
#[cfg(feature = "zstd")]
const TAG_PARTIAL_BLOCK: u8 = 2;
/// Row-cache tag: a fully resolved point-read result (`InternalValue`) keyed by
/// the owning SST's id + the user key's hash, so a repeat point read returns the
/// decoded value without re-loading and re-decoding its data block.
const TAG_ROW: u8 = 3;
/// Decoded-directory tag: a columnar row group's page directory, decoded and
/// checked once, keyed by the group's offset.
#[cfg(feature = "columnar")]
const TAG_DIRECTORY: u8 = 4;
/// Blob-record tag: one value of a packed block, read and decoded alone, keyed
/// by its frame and its record's offset in it.
const TAG_BLOB_RECORD: u8 = 5;

/// A block held in place in the cache (see [`Cache::held_block`]).
pub(crate) struct HeldBlock<'a>(crate::sharded_cache::Held<'a, CacheKey, Item>);

impl HeldBlock<'_> {
    fn entry(&self) -> (&Block, &TrailerLayout) {
        match &*self.0 {
            Item::Block(block, layout) => (block, layout),
            // `Cache::held_block` holds an entry under a block key only.
            _ => unreachable!("invalid cache item"),
        }
    }

    /// The block's trailer, kept with the cached block: parsed by the first
    /// point read of it, taken as parsed by the reads after it.
    ///
    /// # Errors
    ///
    /// As [`crate::table::block::Decoder::try_new`] on a malformed trailer.
    #[inline]
    pub(crate) fn layout<Item: Decodable<Parsed>, Parsed: ParsedItem<Item>>(
        &self,
    ) -> crate::Result<DecoderMeta> {
        let (block, layout) = self.entry();
        layout.of::<Item, Parsed>(block)
    }
}

/// A block lookup aimed at its entry (see [`ShardedCache::aim`]).
pub(crate) struct AimedBlock<'a>(crate::sharded_cache::Aimed<'a, CacheKey, Item>);

impl<'a> AimedBlock<'a> {
    /// Asks for the memory of the entry.
    #[inline]
    pub(crate) fn ask(&self) {
        self.0.ask();
    }

    /// Holds the block where the cache holds it, counting a hit.
    #[inline]
    pub(crate) fn held(&self) -> Option<HeldBlock<'a>> {
        self.0.get_held().map(HeldBlock)
    }
}

/// A row lookup aimed at its entry (see [`ShardedCache::aim`]).
pub(crate) struct AimedRow<'a>(crate::sharded_cache::Aimed<'a, CacheKey, Item>);

impl AimedRow<'_> {
    /// Asks for the memory of the entry.
    #[inline]
    pub(crate) fn ask(&self) {
        self.0.ask();
    }

    /// The row, if it is one of `user_key`.
    #[inline]
    pub(crate) fn get(&self, user_key: &[u8]) -> Option<crate::value::KeyVersion> {
        self.take(user_key, crate::value::KeyVersion::of)
    }

    /// What `take` takes of the row where the cache holds it, if it is one of
    /// `user_key`.
    #[inline]
    fn take<R>(&self, user_key: &[u8], take: impl FnOnce(&InternalValue) -> R) -> Option<R> {
        row_of(&*self.0.get_held()?, user_key).map(take)
    }
}

/// The row `item` holds, if it is one of `user_key`. A row of a different key
/// hashed to the same entry is a miss, so the caller does the real lookup.
#[inline]
fn row_of<'a>(item: &'a Item, user_key: &[u8]) -> Option<&'a InternalValue> {
    match item {
        Item::Row(iv) if crate::comparator::same_user_key(&iv.key.user_key, user_key) => Some(iv),
        _ => None,
    }
}

impl core::ops::Deref for HeldBlock<'_> {
    type Target = Block;

    fn deref(&self) -> &Block {
        self.entry().0
    }
}

#[derive(Clone)]
enum Item {
    /// A block, with its trailer once a point read parsed it (see
    /// [`HeldBlock::layout`]). Left unparsed where the block is cached: a
    /// scan, which never asks for it, parses nothing more.
    Block(Block, TrailerLayout),
    /// A blob file frame, checked and decoded, under its file and frame number.
    ///
    /// The frame lists the key of every value it holds, so a reader that finds
    /// it compares the key it was asked for against the one at its index, as a
    /// direct read does, rather than trusting the position.
    BlobFrame(alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>),
    /// One value of a packed block, read alone: its record with the value
    /// stored decoded (see [`crate::vlog::blob_file::packed::cached_record`]).
    /// Its key is compared against the one asked for, as for a frame.
    BlobRecord(crate::Slice),
    /// A resolved point-read result for one user key in one (immutable) SST: the
    /// newest version found there. The full key is carried in `key.user_key` so a
    /// hash collision on the cache key is caught (verified on lookup) rather than
    /// returning a wrong value.
    Row(InternalValue),
    /// The adaptive partial-tier entry for a cold zstd block: the decompressed
    /// prefix + resume snapshot (so a later read extends it without re-decoding
    /// from block 0) plus the access stats driving promotion to a full resident
    /// block. The served data block is synthesized on demand from the prefix, so
    /// only the touched fraction stays resident. See [`Cache::peek_partial_block`].
    #[cfg(feature = "zstd")]
    PartialBlock(PartialBlockEntry),
    /// A columnar row group's page directory, decoded and checked, with the
    /// directory block's on-disk length. Every read of a group starts from its
    /// directory, and a directory of many row pages is dozens to hundreds of
    /// entries whose decode sorts them to prove the page grid: caching it
    /// decoded makes every later read of the group skip both, where caching
    /// the raw block would repeat them per read.
    #[cfg(feature = "columnar")]
    Directory(
        alloc::sync::Arc<crate::table::column_page::PageDirectory>,
        u32,
    ),
}

/// A cached partial-tier entry: the resumable decode state for a cold block plus
/// the access stats the promotion heuristic reads. When the block is read often
/// enough or its decoded fraction passes the promotion threshold, the reader
/// decodes it fully and caches the whole block instead, evicting this entry.
#[cfg(feature = "zstd")]
#[doc(hidden)]
#[derive(Clone)]
pub struct PartialBlockEntry {
    /// Resumable decode state: the decompressed prefix (`window_prime`), the
    /// entropy/repcode snapshot, the inner-block count, and the compressed
    /// cursor. The served data block is synthesized from `window_prime`; growth
    /// resumes from the snapshot.
    pub resume: crate::table::lazy_block::PartialResume,
    /// Highest user key the decoded prefix covers (its last complete entry).
    pub covered_upper: UserKey,
    /// Total inner zstd blocks in the full data block.
    pub total_blocks: u32,
    /// Number of times this partial entry has served a read (promotion input).
    pub hits: u32,
}

#[derive(Clone, Copy, Eq, core::hash::Hash, PartialEq)]
struct CacheKey(u8, u64, u64, u64);

impl From<(u8, u64, u64, u64)> for CacheKey {
    fn from((tag, root_id, table_id, offset): (u8, u64, u64, u64)) -> Self {
        Self(tag, root_id, table_id, offset)
    }
}

/// A file that was deleted, as the cache keys its entries: no read reaches
/// them again, since a file's id is never given to another.
// no-std: files are reclaimed at their drop there, with no deleter thread to
// run the walk; their entries age out of the cache.
#[cfg(feature = "std")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeadFile {
    /// A table: its blocks, partial blocks, cached rows and directories.
    Table {
        tree: crate::TreeId,
        table: crate::TableId,
    },
    /// A blob file: its frames and the records read out of them alone.
    BlobFile {
        tree: crate::TreeId,
        file: crate::vlog::BlobFileId,
    },
}

#[cfg(feature = "std")]
impl DeadFile {
    /// Whether `key` is an entry of this file.
    fn holds(self, key: &CacheKey) -> bool {
        self.place() == Self::place_of(key)
    }

    /// The file as entries name theirs: whether it is a blob file, its tree
    /// and its id.
    const fn place(self) -> (bool, u64, u64) {
        match self {
            Self::Table { tree, table } => (false, tree, table),
            Self::BlobFile { tree, file } => (true, tree, file),
        }
    }

    /// The file `key` is an entry of, as [`Self::place`] names it.
    const fn place_of(key: &CacheKey) -> (bool, u64, u64) {
        (matches!(key.0, TAG_BLOB | TAG_BLOB_RECORD), key.1, key.2)
    }
}

/// What a cached row costs the cache: key bytes + value bytes + a fixed term for
/// the `InternalKey` scalars (seqno + `value_type`) and the entry's own
/// bookkeeping.
///
/// Shared by the weigher and by `insert_row`'s admission pre-check so the two
/// cannot drift: a pre-check that charged less than the weigher would copy a
/// value the cache then refuses, and one that charged more would skip a row that
/// would have fit.
pub(crate) const fn row_weight(key_len: usize, value_len: usize) -> u64 {
    key_len as u64 + value_len as u64 + 16
}

/// What a block weighs in the cache: its header and its decoded payload.
pub(crate) fn block_weight(block: &crate::table::Block) -> u64 {
    (Header::header_len(block.header.block_type) as u64)
        + u64::from(block.header.uncompressed_length)
}

#[derive(Clone)]
struct BlockWeighter;

impl Weighter<CacheKey, Item> for BlockWeighter {
    fn weight(&self, _: &CacheKey, item: &Item) -> u64 {
        use Item::{BlobFrame, Block};

        match item {
            Block(b, _) => block_weight(b),
            // What it decoded and its entries. The prefetch's admission budget
            // charges itself the same way, so the two agree.
            BlobFrame(frame) => frame.weight(),
            Item::BlobRecord(record) => record.len() as u64,
            Item::Row(iv) => row_weight(iv.key.user_key.len(), iv.value.len()),
            // Weighed by the resident decompressed prefix + covered key; the
            // shared `Arc<ResumeState>` scratch is approximated by a small fixed
            // term rather than counted per entry.
            #[cfg(feature = "zstd")]
            Item::PartialBlock(entry) => {
                entry.resume.window_prime.len() as u64 + entry.covered_upper.len() as u64 + 64
            }
            #[cfg(feature = "columnar")]
            Item::Directory(directory, _) => directory.heap_size() as u64 + 64,
        }
    }
}

/// What the block cache counts of its admissions, for
/// [`Cache::admission_census`]: nothing without `metrics`. The other sharded
/// caches (descriptors, the row gate's shadows) count nothing, as nothing
/// reads their census.
#[cfg(feature = "metrics")]
type DataCensus = crate::sharded_cache::census::Tally;
#[cfg(not(feature = "metrics"))]
type DataCensus = ();

/// What [`Cache::insert_block`] returns: whether the block was kept, for the
/// refusal counts of `metrics`, and nothing without them.
#[cfg(feature = "metrics")]
type Kept = bool;
#[cfg(not(feature = "metrics"))]
type Kept = ();

/// Cache, in which blocks or blobs are cached in-memory
/// after being retrieved from disk
///
/// This speeds up consecutive queries to nearby data, improving
/// read performance for hot data.
///
/// # Examples
///
/// Sharing cache between multiple trees
///
/// ```
/// # use lsm_tree::{Tree, Config, Cache};
/// # use std::sync::Arc;
/// #
/// // Provide 64 MB of cache capacity
/// let cache = Arc::new(Cache::with_capacity_bytes(64 * 1_000 * 1_000));
///
/// # let folder = tempfile::tempdir()?;
/// let tree1 = Config::new(folder, Default::default(), Default::default()).use_cache(cache.clone()).open()?;
/// # let folder = tempfile::tempdir()?;
/// let tree2 = Config::new(folder, Default::default(), Default::default()).use_cache(cache.clone()).open()?;
/// #
/// # Ok::<(), lsm_tree::Error>(())
/// ```
pub struct Cache {
    // NOTE: rustc_hash performed best: https://fjall-rs.github.io/post/fjall-2-1
    data: ShardedCache<CacheKey, Item, BlockWeighter, rustc_hash::FxBuildHasher, DataCensus>,
    /// When false, the row cache (decoded point-read results) is off, so
    /// `get_row` always misses and `insert_row` is a no-op. Blocks / blobs are
    /// cached regardless.
    ///
    /// On by default. Rows share the block cache's byte capacity, so the worry
    /// was that a workload without key reuse would spend capacity on rows at the
    /// blocks' expense. Measurement says it does not: scan-heavy and
    /// larger-than-cache arms are unchanged or better, while a repeat point read
    /// skips the index walk and the data-block decode outright. Turn it off for
    /// a workload measured to be one of the exceptions.
    /// Bytes of deleted files' entries dropped, and the sweeps that dropped
    /// them.
    #[cfg(feature = "metrics")]
    dead_bytes: portable_atomic::AtomicU64,
    #[cfg(feature = "metrics")]
    dead_sweeps: portable_atomic::AtomicU64,
    row_cache_enabled: bool,
    /// Whether each tree chooses its row cache share from its reads; every
    /// key goes through the row cache otherwise.
    row_cache_adaptive: bool,
    /// The share of each tree's keys that goes through the row cache, by the
    /// tree's id: a tree's tables take theirs here once and hold it. Trees
    /// sharing the cache each get a share of their own.
    row_gates: spin::Mutex<
        hashbrown::HashMap<
            crate::TreeId,
            alloc::sync::Arc<crate::row_gate::RowGate>,
            rustc_hash::FxBuildHasher,
        >,
    >,
    /// When true (default), index / filter / range-tombstone blocks are admitted
    /// at [`Priority::High`] so heavy data-block churn (working set >> cache)
    /// cannot evict the metadata blocks every seek touches, sparing a re-read +
    /// re-decode on the next index descent. Disable to put every block on equal
    /// footing (the pre-priority behaviour), e.g. for A/B measurement.
    metadata_priority: bool,
    /// The cold loads in flight, keyed like the entries they will fill, so
    /// readers that miss the same block or blob at once share one read and
    /// one decode. Only a miss consults it.
    loads: Loads,
    /// The chunked values being read in order by ranges, to read ahead of
    /// those reads. Only a read that goes to the file consults it.
    streams: crate::vlog::read_streams::ReadStreams,
    /// How long the reads of batches have found what they ask for in the page
    /// cache.
    held_streak: crate::held_reads::HeldStreak,
}

/// What the reads of the value whose head lies at `head` are followed by.
fn stream_of(vlog_id: crate::TreeId, head: BlobFrameAt) -> u64 {
    core::hash::BuildHasher::hash_one(&rustc_hash::FxBuildHasher, blob_frame_key(vlog_id, head))
}

/// The registry of cold loads in flight.
type Loads =
    crate::inflight::InflightLoads<CacheKey, Item, LoadIdentity, rustc_hash::FxBuildHasher>;

/// The lead of one cold load, borrowing the cache's registry.
type LoadLead<'a> =
    crate::inflight::Lead<'a, CacheKey, Item, LoadIdentity, rustc_hash::FxBuildHasher>;

/// What a cold load reads, beyond its position: a waiter takes a load's
/// result only when it asked for the same thing, so a request with another
/// extent, role or codec never receives bytes interpreted for a different one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LoadIdentity {
    /// A table block: its role, on-disk length, codec (dictionary included)
    /// and whether it is encrypted.
    Block {
        block_type: BlockType,
        size: u32,
        compression: crate::CompressionType,
        encrypted: bool,
    },
    /// A blob file frame. The key a reader asks for is checked against the
    /// frame the load returns, as a cache hit checks it.
    BlobFrame,
    /// A chunked value read whole, at its head's place. Apart from a read of
    /// the head alone, so a range read never waits for the whole value, nor a
    /// whole read for a head it would still have to read the chunks of.
    BlobValue,
    /// Growth of a block's partially decoded prefix. Waiters take no value:
    /// once the growth ends they look at the cached prefix again.
    #[cfg(feature = "zstd")]
    PartialGrowth,
}

/// How a read that needs a block's partial prefix grown proceeds.
#[cfg(feature = "zstd")]
pub(crate) enum GrowthClaim<'a> {
    /// No growth of the block runs: grow it, holding the lead until the
    /// grown prefix is cached.
    Lead(GrowthLead<'a>),
    /// Another read grew the block while this one waited: look at the cached
    /// prefix again before growing anything.
    Waited,
    /// Grow without coordination: the registry is full.
    Alone,
}

/// The lead of a partial prefix's growth. Dropping it, after the grown prefix
/// is cached or on any failure, lets the reads waiting on it look again.
#[cfg(feature = "zstd")]
pub(crate) struct GrowthLead<'a>(
    #[expect(dead_code, reason = "held for its drop, which releases the waiters")] LoadLead<'a>,
);

/// How a block miss proceeds: lead the load, take a concurrent one's block,
/// or load alone.
pub(crate) enum BlockClaim<'a> {
    /// No load of the block is in flight: read it, then [`BlockLead::publish`].
    Lead(BlockLead<'a>),
    /// A load of the block finished while this request waited for it.
    Shared(Block),
    /// Read the block without coordination: the registry is full, an
    /// incompatible load of the position is in flight, or the load this
    /// request waited for failed.
    Alone,
}

/// The lead of a block load. Dropping it unpublished (an error or an unwind)
/// releases its waiters to read on their own. A batched read's lead also
/// keeps its thread from waiting on other loads while it lives.
pub(crate) struct BlockLead<'a>(LoadLead<'a>, Option<crate::inflight::BatchToken>);

impl BlockLead<'_> {
    /// Hands the loaded block to the waiters, if any; insert it into the
    /// cache first, so a miss after this sees it there.
    pub(crate) fn publish(self, block: &Block) {
        let Self(lead, _batch) = self;
        lead.publish_with(|| Item::Block(block.clone(), TrailerLayout::unparsed()));
    }
}

/// How a miss of a row group's decoded directory proceeds, as [`BlockClaim`]
/// for a block.
#[cfg(feature = "columnar")]
pub(crate) enum DirectoryClaim<'a> {
    /// Read the directory, then [`DirectoryLead::publish`] it.
    Lead(DirectoryLead<'a>),
    /// A concurrent read of the group's directory finished: the directory
    /// and its block's on-disk length.
    Shared(
        alloc::sync::Arc<crate::table::column_page::PageDirectory>,
        u32,
    ),
    /// Read the directory without coordination.
    Alone,
}

/// The lead of a directory load, as [`BlockLead`] for a block.
#[cfg(feature = "columnar")]
pub(crate) struct DirectoryLead<'a>(LoadLead<'a>);

#[cfg(feature = "columnar")]
impl DirectoryLead<'_> {
    /// Hands the decoded directory and its block's on-disk length to the
    /// waiters; cache it first, so a miss after this sees it there.
    pub(crate) fn publish(
        self,
        directory: &alloc::sync::Arc<crate::table::column_page::PageDirectory>,
        len: u32,
    ) {
        self.0
            .publish_with(|| Item::Directory(alloc::sync::Arc::clone(directory), len));
    }
}

/// How a blob frame miss proceeds, as [`BlockClaim`] for a block.
pub(crate) enum BlobClaim<'a> {
    /// Read the frame, then [`BlobLead::publish`].
    Lead(BlobLead<'a>),
    /// A concurrent read of the same frame finished.
    Shared(alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>),
    /// A multi-get read the bytes and left them to this read to decode, then
    /// [`BlobLead::publish`].
    Offered(BlobLead<'a>, crate::Slice),
    /// Read the frame without coordination.
    Alone,
}

/// How a miss of one chunk of a value proceeds, as [`BlobClaim`] for a frame;
/// no multi-get reads chunks apart, so none is offered.
pub(crate) enum ChunkClaim<'a> {
    /// Read the chunk, then [`BlobLead::publish`] it.
    Lead(BlobLead<'a>),
    /// A concurrent read of the same chunk finished.
    Shared(alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>),
    /// Read the chunk without coordination.
    Alone,
}

/// How a miss of a packed record read alone proceeds, as [`BlobClaim`] for a
/// frame.
pub(crate) enum RecordClaim<'a> {
    /// Read the record, then [`BlobLead::hand_over`] it.
    Lead(BlobLead<'a>),
    /// A concurrent read of the same record finished: the record as the cache
    /// holds it.
    Shared(crate::Slice),
    /// A multi-get read the record and left it to this read to decode, then
    /// [`BlobLead::hand_over`].
    Offered(BlobLead<'a>, crate::Slice),
    /// Read the record without coordination.
    Alone,
}

/// How a batched read of a blob frame or packed record proceeds.
pub(crate) enum BatchedBlobClaim<'a> {
    /// Read it, then publish it.
    Lead(BlobLead<'a>),
    /// Another read has it in flight, or has cached it since the batch looked.
    Elsewhere(SharedBlob),
    /// Read it without coordination.
    Alone,
}

/// A blob frame or packed record another read loads or has cached, held for a
/// batched read to take once it leads no load. Held rather than looked up
/// again: a full cache refuses a large value at first, and what it takes in
/// may be gone by then.
#[derive(Clone)]
pub(crate) struct SharedBlob(SharedFrom);

#[derive(Clone)]
enum SharedFrom {
    Load(crate::inflight::Join<Item, LoadIdentity>),
    Cache(Item),
}

/// What a [`SharedBlob`] turned out to hold.
pub(crate) enum TakenBlob {
    /// A frame, `loaded` when it came from the other read itself.
    Frame {
        frame: alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>,
        loaded: bool,
    },
    /// A packed record as the cache holds it.
    Record(crate::Slice),
}

impl SharedBlob {
    /// Whether [`Self::take`] answers without waiting: the other read has
    /// ended, or this thread may not wait for it.
    pub(crate) fn is_ready(&self) -> bool {
        match &self.0 {
            SharedFrom::Load(join) => join.is_settled() || !crate::inflight::may_wait(),
            SharedFrom::Cache(_) => true,
        }
    }

    /// Whether the other read offers what it read, for this one to decode.
    pub(crate) fn is_offered(&self) -> bool {
        matches!(&self.0, SharedFrom::Load(join) if join.is_offered())
    }

    /// Waits until the other read has ended or offers what it read.
    pub(crate) fn wait_for_offer(&self) {
        if let SharedFrom::Load(join) = &self.0 {
            join.wait_for_offer();
        }
    }

    /// What the other read loaded, waiting for it while this thread leads no
    /// load of a batch; `None` when that read failed, or has not ended and
    /// cannot be waited for.
    pub(crate) fn take(self) -> Option<TakenBlob> {
        let (item, loaded) = match self.0 {
            SharedFrom::Load(join) if crate::inflight::may_wait() => (join.wait(), true),
            SharedFrom::Load(join) => (join.try_take(), true),
            SharedFrom::Cache(item) => (Some(item), false),
        };
        match item {
            Some(Item::BlobFrame(frame)) => Some(TakenBlob::Frame { frame, loaded }),
            Some(Item::BlobRecord(record)) => Some(TakenBlob::Record(record)),
            _ => None,
        }
    }
}

/// What a batched read of a blob read and has yet to decode, offered to the
/// reads waiting on it (see [`BlobLead::offer`]). It still counts as a lead of
/// the batch, which takes it back if none of them does.
pub(crate) struct BlobOffer<'a>(
    crate::inflight::Offer<'a, CacheKey, Item, LoadIdentity, rustc_hash::FxBuildHasher>,
    Option<crate::inflight::BatchToken>,
);

impl<'a> BlobOffer<'a> {
    /// Takes the offer back to decode it here, or, when another read has
    /// taken it, returns the hold on that read's value.
    pub(crate) fn take_back(self) -> Result<(BlobLead<'a>, crate::Slice), SharedBlob> {
        let Self(offer, batch) = self;
        match offer.take_back() {
            Ok((lead, bytes)) => Ok((BlobLead(lead, batch), bytes)),
            Err(join) => Err(SharedBlob(SharedFrom::Load(join))),
        }
    }
}

/// The lead of a blob frame load, as [`BlockLead`] for a block.
pub(crate) struct BlobLead<'a>(LoadLead<'a>, Option<crate::inflight::BatchToken>);

impl<'a> BlobLead<'a> {
    /// Offers `bytes`, as read and not yet decoded, to the reads waiting on
    /// this one, for one of them to decode while this one decodes another.
    pub(crate) fn offer(self, bytes: crate::Slice) -> BlobOffer<'a> {
        let Self(lead, batch) = self;
        BlobOffer(lead.offer(bytes), batch)
    }

    /// Hands the frame read to the waiters, caching it first when `fill` says
    /// so: a frame is cached at once, since the values beside the one read
    /// are read next and each would otherwise decode the frame again.
    pub(crate) fn publish(
        self,
        cache: &Cache,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        frame: &alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>,
        fill: bool,
    ) {
        if !fill && !self.0.has_waiters() {
            return;
        }
        if fill {
            cache.insert_blob_frame(vlog_id, at, alloc::sync::Arc::clone(frame));
        }
        let Self(lead, _batch) = self;
        lead.publish(Item::BlobFrame(alloc::sync::Arc::clone(frame)));
    }

    /// Whether a read waits on this one.
    pub(crate) fn has_waiters(&self) -> bool {
        self.0.has_waiters()
    }

    /// Hands `record`, a packed record read alone as the cache holds it, to
    /// the reads waiting on it.
    pub(crate) fn hand_over(self, record: crate::Slice) {
        self.0.publish(Item::BlobRecord(record));
    }

    /// [`Self::publish`] for the frame this read decoded: shared only when
    /// the cache keeps it or a read waits on it, and otherwise handed back as
    /// the read's own, with no shared allocation made for it.
    pub(crate) fn publish_owned(
        self,
        cache: &Cache,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        frame: crate::vlog::blob_file::frame::DecodedFrame,
        fill: bool,
    ) -> crate::vlog::accessor::HeldFrame {
        use crate::vlog::accessor::HeldFrame;
        if !fill && !self.0.has_waiters() {
            return HeldFrame::Own(frame);
        }
        let frame = alloc::sync::Arc::new(frame);
        self.publish(cache, vlog_id, at, &frame, fill);
        HeldFrame::Shared(frame)
    }
}

/// Where a blob frame lies: its file and its number in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BlobFrameAt {
    pub(crate) blob_file_id: crate::vlog::BlobFileId,
    pub(crate) frame: u32,
}

fn blob_frame_key(vlog_id: crate::TreeId, at: BlobFrameAt) -> CacheKey {
    (TAG_BLOB, vlog_id, at.blob_file_id, u64::from(at.frame)).into()
}

fn blob_record_key(vlog_id: crate::TreeId, at: BlobFrameAt, index: u16) -> CacheKey {
    let place = (u64::from(at.frame) << 16) | u64::from(index);
    (TAG_BLOB_RECORD, vlog_id, at.blob_file_id, place).into()
}

/// Shards of the load registry: as many as the cache, so two loads that
/// would contend on one cache shard are the ones that share a registry shard.
const LOAD_SHARDS: usize = BLOCK_CACHE_SHARDS;
/// Loads one registry shard coordinates at once, so the registry holds at
/// most `LOAD_SHARDS * LOADS_PER_SHARD` tickets; a miss past that loads on
/// its own.
const LOADS_PER_SHARD: usize = 64;
/// How long cold loads must take before concurrent misses of one object wait
/// for a single load instead of each loading it (see
/// [`Cache::with_load_coalescing_after`]). Loads served from the page cache
/// take a few microseconds for a block and tens for a whole column row group,
/// and waiting on another reader there loses to loading alone; this sits
/// above them and below a read that reaches a device or the network.
const DEFAULT_LOAD_COALESCING_AFTER: core::time::Duration = core::time::Duration::from_micros(64);

/// The most shards the block cache is split into; a small cache gets fewer
/// (see [`crate::sharded_cache::shards_for`]). 64 keeps the inserts and
/// evictions of concurrent misses apart on many-core hosts; reads take no
/// lock whatever the count.
const BLOCK_CACHE_SHARDS: usize = 64;
/// The fewest fingerprints the ghost queues remember, all shards together
/// (S3-FIFO remembers recent misses and cold evictions to admit a key on its
/// second miss).
const GHOST_FINGERPRINTS_MIN: u64 = 10_000;
/// The most: a fingerprint takes about 24 bytes, so this bounds the ghost
/// queues at about 24 MiB however large the cache.
const GHOST_FINGERPRINTS_MAX: u64 = 1 << 20;
/// Bytes of capacity per fingerprint remembered: about one per cached row of
/// a few hundred bytes. A fixed count, as before, forgot a row's first miss
/// long before its second could come in a cache that holds many more rows
/// than that count.
const BYTES_PER_GHOST_FINGERPRINT: u64 = 512;

/// The ghost queues' size, all shards together, for a cache of `bytes`.
fn ghost_fingerprints(bytes: u64) -> usize {
    let wanted =
        (bytes / BYTES_PER_GHOST_FINGERPRINT).clamp(GHOST_FINGERPRINTS_MIN, GHOST_FINGERPRINTS_MAX);
    usize::try_from(wanted).unwrap_or(usize::MAX)
}

impl Cache {
    /// Creates a new block cache with roughly `n` bytes of capacity.
    #[must_use]
    pub fn with_capacity_bytes(bytes: u64) -> Self {
        Self {
            data: ShardedCache::with_census(
                bytes,
                crate::sharded_cache::shards_for(bytes, BLOCK_CACHE_SHARDS),
                ghost_fingerprints(bytes),
                BlockWeighter,
                rustc_hash::FxBuildHasher,
            ),
            #[cfg(feature = "metrics")]
            dead_bytes: portable_atomic::AtomicU64::new(0),
            #[cfg(feature = "metrics")]
            dead_sweeps: portable_atomic::AtomicU64::new(0),
            row_cache_enabled: true,
            row_cache_adaptive: true,
            row_gates: spin::Mutex::new(hashbrown::HashMap::with_hasher(rustc_hash::FxBuildHasher)),
            metadata_priority: true,
            loads: crate::inflight::InflightLoads::new(
                LOAD_SHARDS,
                LOADS_PER_SHARD,
                DEFAULT_LOAD_COALESCING_AFTER,
                rustc_hash::FxBuildHasher,
            ),
            streams: crate::vlog::read_streams::ReadStreams::new(),
            held_streak: crate::held_reads::HeldStreak::default(),
        }
    }

    /// Notes that chunks `read` of the `count` chunks of `chunk_size` bytes
    /// of the value whose head lies at `head` are about to be read from the
    /// file, from the first one's start if `from_start`; returns the chunks to
    /// ask for ahead (see
    /// [`crate::vlog::read_streams::ReadStreams::note`]).
    pub(crate) fn note_chunks_read(
        &self,
        vlog_id: crate::TreeId,
        head: BlobFrameAt,
        read: &core::ops::Range<u32>,
        from_start: bool,
        count: u32,
        chunk_size: u32,
    ) -> Option<crate::vlog::read_streams::Ahead> {
        self.streams.note(
            stream_of(vlog_id, head),
            read,
            from_start,
            count,
            chunk_size,
        )
    }

    /// Records that the chunks up to `to` of the value whose head lies at
    /// `head` are asked for, ahead of the read that ended with chunk `last`.
    pub(crate) fn chunks_asked(
        &self,
        vlog_id: crate::TreeId,
        head: BlobFrameAt,
        last: u32,
        to: u32,
    ) {
        self.streams.asked(stream_of(vlog_id, head), last, to);
    }

    /// Records that the page cache holds chunk `last` of the value whose head
    /// lies at `head`, about to be read, which nothing asked for.
    pub(crate) fn chunks_found_held(&self, vlog_id: crate::TreeId, head: BlobFrameAt, last: u32) {
        self.streams.found_held(stream_of(vlog_id, head), last);
    }

    /// How long the reads of batches have found what they ask for in the page
    /// cache.
    pub(crate) fn held_streak(&self) -> &crate::held_reads::HeldStreak {
        &self.held_streak
    }

    /// Records that a file refused a read that does not wait (see
    /// [`crate::vlog::read_streams::ReadStreams::refused`]).
    pub(crate) fn held_reads_refused(&self) {
        self.streams.refused();
    }

    /// Claims the cold load of the block at `offset` after a cache miss.
    ///
    /// Blocks while a compatible load of the block runs on another thread,
    /// returning its block. A [`BlockClaim::Lead`] holder checks the cache
    /// once more before reading: a load that finished between its miss and
    /// this claim left the block there.
    ///
    /// A thread that holds a batched read's lead never waits (see
    /// [`crate::inflight::may_wait`]): it takes a block another read already
    /// published and reads one still being read again on its own.
    pub(crate) fn claim_block(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        identity: LoadIdentity,
    ) -> BlockClaim<'_> {
        let key: CacheKey = (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        match self.loads.claim(key, identity) {
            crate::inflight::Claim::Lead(lead) => BlockClaim::Lead(BlockLead(lead, None)),
            crate::inflight::Claim::Join(join) => {
                let shared = if crate::inflight::may_wait() {
                    join.wait()
                } else {
                    join.try_take()
                };
                match shared {
                    Some(Item::Block(block, _)) => BlockClaim::Shared(block),
                    _ => BlockClaim::Alone,
                }
            }
            crate::inflight::Claim::Alone => BlockClaim::Alone,
        }
    }

    /// Claims the lead of the load of the block at `offset` for a batched
    /// read about to read it along with others; `None` when the read reads
    /// it alone. Never waits, since the read goes on to lead more blocks: a
    /// block another read is loading is read again alone. Nor does it take
    /// one: the registry holds only loads not yet published (a lead leaves
    /// it before it settles), and a published one is in the cache the caller
    /// just missed.
    ///
    /// `lead` says whether the read may lead the load (see
    /// [`crate::inflight::batches_may_lead`]); a lead it takes counts on this
    /// thread until it is published or dropped, so the thread waits on
    /// nothing meanwhile.
    pub(crate) fn claim_batched_block(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        identity: LoadIdentity,
        lead: bool,
    ) -> Option<BlockLead<'_>> {
        if !(lead && crate::inflight::batches_may_lead()) {
            return None;
        }
        let key: CacheKey = (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        match self.loads.claim(key, identity) {
            crate::inflight::Claim::Lead(lead) => {
                Some(BlockLead(lead, Some(crate::inflight::BatchToken::new())))
            }
            crate::inflight::Claim::Join(_) | crate::inflight::Claim::Alone => None,
        }
    }

    /// Claims the load of a row group's page at `offset` for a read about to
    /// fetch it along with the group's other pages. Waits for a compatible
    /// load another read runs only while this thread holds no lead of a
    /// batched read, so until this read leads a page of its own: from then
    /// on others may be waiting on it, and a page another read is loading is
    /// read again alone. A lead taken here counts as a batched one.
    ///
    /// `with_directory` says the load of the group's directory is
    /// coordinated, by this read or one it took the directory from: its pages
    /// are then coordinated too, whatever their own loads measured, since a
    /// page read along with the directory is never timed on its own.
    #[cfg(feature = "columnar")]
    pub(crate) fn claim_page(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        identity: LoadIdentity,
        with_directory: bool,
    ) -> BlockClaim<'_> {
        if !crate::inflight::batches_may_lead() {
            return BlockClaim::Alone;
        }
        let key: CacheKey = (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        match self.loads.claim_as(key, identity, with_directory) {
            crate::inflight::Claim::Lead(lead) => {
                BlockClaim::Lead(BlockLead(lead, Some(crate::inflight::BatchToken::new())))
            }
            crate::inflight::Claim::Join(join) if crate::inflight::may_wait() => {
                match join.wait() {
                    Some(Item::Block(block, _)) => BlockClaim::Shared(block),
                    _ => BlockClaim::Alone,
                }
            }
            crate::inflight::Claim::Join(_) | crate::inflight::Claim::Alone => BlockClaim::Alone,
        }
    }

    /// Claims the cold read of the decoded directory of the row group at
    /// `offset`, as [`Self::claim_block`] does for a block. `identity` names
    /// the group's extent, so a read of another extent at the same offset
    /// never takes this directory.
    #[cfg(feature = "columnar")]
    pub(crate) fn claim_directory(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        identity: LoadIdentity,
    ) -> DirectoryClaim<'_> {
        let key: CacheKey = (TAG_DIRECTORY, id.tree_id(), id.table_id(), *offset).into();
        match self.loads.claim(key, identity) {
            crate::inflight::Claim::Lead(lead) => DirectoryClaim::Lead(DirectoryLead(lead)),
            crate::inflight::Claim::Join(join) => {
                let shared = if crate::inflight::may_wait() {
                    join.wait()
                } else {
                    join.try_take()
                };
                match shared {
                    Some(Item::Directory(directory, len)) => DirectoryClaim::Shared(directory, len),
                    _ => DirectoryClaim::Alone,
                }
            }
            crate::inflight::Claim::Alone => DirectoryClaim::Alone,
        }
    }

    /// How many requests wait on cold loads in flight, for tests.
    #[cfg(test)]
    pub(crate) fn load_waiters(&self) -> usize {
        self.loads.waiters()
    }

    /// How many cold loads are in flight, for tests.
    #[cfg(test)]
    pub(crate) fn loads_in_flight(&self) -> usize {
        self.loads.len()
    }

    /// The load-time estimates of every registry shard summed, for tests.
    #[cfg(test)]
    pub(crate) fn load_estimates_total(&self) -> u64 {
        self.loads.estimates_total()
    }

    /// The load-time estimate of the shard that the partial-prefix growth of
    /// the block at `offset` coordinates in, for tests.
    #[cfg(all(test, feature = "zstd"))]
    pub(crate) fn partial_growth_estimate(&self, id: GlobalTableId, offset: BlockOffset) -> u64 {
        self.loads
            .estimate(&(TAG_PARTIAL_BLOCK, id.tree_id(), id.table_id(), *offset).into())
    }

    /// Claims the cold read of the blob frame at `at`, or of the whole value
    /// the head there names, as `identity` says, as [`Self::claim_block`] does
    /// for a block.
    pub(crate) fn claim_blob_frame(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        identity: LoadIdentity,
    ) -> BlobClaim<'_> {
        let key = blob_frame_key(vlog_id, at);
        match self.loads.claim(key, identity) {
            crate::inflight::Claim::Lead(lead) => BlobClaim::Lead(BlobLead(lead, None)),
            crate::inflight::Claim::Join(join) => match self.wait_or_lead(key, join) {
                Ok((lead, bytes)) => BlobClaim::Offered(lead, bytes),
                Err(Some(Item::BlobFrame(frame))) => BlobClaim::Shared(frame),
                Err(_) => BlobClaim::Alone,
            },
            crate::inflight::Claim::Alone => BlobClaim::Alone,
        }
    }

    /// Waits for the load of `key`, a blob's, that `join` holds, and returns
    /// what it published; or the lead of it and the bytes it read, when its
    /// lead offers them and no other waiter took them first. A thread that may
    /// not wait takes only what is published already.
    fn wait_or_lead(
        &self,
        key: CacheKey,
        mut join: crate::inflight::Join<Item, LoadIdentity>,
    ) -> Result<(BlobLead<'_>, crate::Slice), Option<Item>> {
        if !crate::inflight::may_wait() {
            return Err(join.try_take());
        }
        loop {
            join.wait_for_offer();
            if join.is_settled() {
                return Err(join.try_take());
            }
            match self.loads.lead_offered(key, join) {
                Ok((lead, bytes)) => return Ok((BlobLead(lead, None), bytes)),
                Err(taken) => join = taken,
            }
        }
    }

    /// Claims the cold read of the chunk at `at` for a read about to fetch it
    /// along with others of its value. Waits for another read of it only while
    /// this thread leads none of a batch, as [`Self::claim_page`] does for a
    /// page: from the first chunk it leads on, others may be waiting on it,
    /// and a chunk another read is loading is read again alone.
    pub(crate) fn claim_chunk(&self, vlog_id: crate::TreeId, at: BlobFrameAt) -> ChunkClaim<'_> {
        let claim = crate::inflight::batches_may_lead().then(|| {
            self.loads
                .claim(blob_frame_key(vlog_id, at), LoadIdentity::BlobFrame)
        });
        match claim {
            Some(crate::inflight::Claim::Lead(lead)) => {
                ChunkClaim::Lead(BlobLead(lead, Some(crate::inflight::BatchToken::new())))
            }
            Some(crate::inflight::Claim::Join(join)) if crate::inflight::may_wait() => {
                match join.wait() {
                    Some(Item::BlobFrame(frame)) => ChunkClaim::Shared(frame),
                    _ => ChunkClaim::Alone,
                }
            }
            _ => ChunkClaim::Alone,
        }
    }

    /// Claims the cold read of the blob frame at `at`, or of the packed record
    /// at `record` of it, for a batched read about to issue it along with
    /// others. Never waits, as [`Self::claim_batched_block`] does not. The
    /// lead checks the cache once more, since a batch issues a read well after
    /// it found the cache without it.
    pub(crate) fn claim_batched_blob(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        record: Option<u16>,
        identity: LoadIdentity,
    ) -> BatchedBlobClaim<'_> {
        let key = record.map_or_else(
            || blob_frame_key(vlog_id, at),
            |index| blob_record_key(vlog_id, at, index),
        );
        let lead = match self.loads.claim(key, identity) {
            crate::inflight::Claim::Lead(lead) => lead,
            crate::inflight::Claim::Join(join) => {
                return BatchedBlobClaim::Elsewhere(SharedBlob(SharedFrom::Load(join)));
            }
            crate::inflight::Claim::Alone => return BatchedBlobClaim::Alone,
        };
        let cached = match record {
            Some(index) => self
                .get_blob_record(vlog_id, at, index)
                .map(Item::BlobRecord),
            None => self
                .get_blob_frame(vlog_id, at)
                // A cached head does not answer for the whole value.
                .filter(|frame| {
                    identity != LoadIdentity::BlobValue
                        || frame.header.kind != crate::vlog::blob_file::frame::FrameKind::Head
                })
                .map(Item::BlobFrame),
        };
        if let Some(cached) = cached {
            return BatchedBlobClaim::Elsewhere(SharedBlob(SharedFrom::Cache(cached)));
        }
        BatchedBlobClaim::Lead(BlobLead(lead, Some(crate::inflight::BatchToken::new())))
    }

    /// Takes what the read `shared` waits on, claimed under the same `at` and
    /// `record`, offers: the lead of it and the bytes to decode, or `shared`
    /// back when it offers nothing.
    pub(crate) fn lead_offered_blob(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        record: Option<u16>,
        shared: SharedBlob,
    ) -> Result<(BlobLead<'_>, crate::Slice), SharedBlob> {
        let SharedFrom::Load(join) = shared.0 else {
            return Err(shared);
        };
        let key = record.map_or_else(
            || blob_frame_key(vlog_id, at),
            |index| blob_record_key(vlog_id, at, index),
        );
        match self.loads.lead_offered(key, join) {
            Ok((lead, bytes)) => Ok((BlobLead(lead, None), bytes)),
            Err(join) => Err(SharedBlob(SharedFrom::Load(join))),
        }
    }

    /// Claims the cold read of the packed record at `at` and `index`, as
    /// [`Self::claim_blob_frame`] does for a frame: the reads waiting on it
    /// take the record the lead read.
    pub(crate) fn claim_blob_record(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        index: u16,
    ) -> RecordClaim<'_> {
        let key = blob_record_key(vlog_id, at, index);
        match self.loads.claim(key, LoadIdentity::BlobFrame) {
            crate::inflight::Claim::Lead(lead) => RecordClaim::Lead(BlobLead(lead, None)),
            crate::inflight::Claim::Join(join) => match self.wait_or_lead(key, join) {
                Ok((lead, bytes)) => RecordClaim::Offered(lead, bytes),
                Err(Some(Item::BlobRecord(record))) => RecordClaim::Shared(record),
                Err(_) => RecordClaim::Alone,
            },
            crate::inflight::Claim::Alone => RecordClaim::Alone,
        }
    }

    /// Records the cold read of the packed record at `at` and `index` that
    /// `timer` timed.
    pub(crate) fn record_blob_record_load(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        index: u16,
        timer: crate::inflight::LoadTimer,
    ) {
        self.loads
            .record_load(&blob_record_key(vlog_id, at, index), timer);
    }

    /// Enables or disables the row cache (decoded point-read results), returning
    /// the cache for builder-style configuration. On by default; rows share the
    /// block cache's byte capacity.
    #[must_use]
    pub fn with_row_cache(mut self, enabled: bool) -> Self {
        self.row_cache_enabled = enabled;
        self
    }

    /// Whether the row cache is enabled (see [`Cache::with_row_cache`]).
    #[must_use]
    pub fn row_cache_enabled(&self) -> bool {
        self.row_cache_enabled
    }

    /// Sets whether each tree chooses, from its own reads, what share of its
    /// keys goes through the row cache. On by default.
    ///
    /// Rows pay where keys are read again while their rows still fit the
    /// cache, and cost where they do not: a probe and a fill per miss, and
    /// bytes taken from the blocks. A tree therefore plays one read in 256
    /// against a small model of the cache under each share (none, an eighth,
    /// a quarter, a half, all of its keys) and moves to the cheapest; trees
    /// sharing a cache each choose their own. Turn it off to send every key
    /// through the row cache whatever the reads, for a workload measured to
    /// do better so.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::Cache;
    ///
    /// let cache = Cache::with_capacity_bytes(64 << 20).with_adaptive_row_cache(false);
    /// assert!(cache.row_cache_enabled());
    /// assert!(!cache.row_cache_adaptive());
    /// ```
    #[must_use]
    pub fn with_adaptive_row_cache(mut self, adaptive: bool) -> Self {
        self.row_cache_adaptive = adaptive;
        self
    }

    /// Whether trees choose their row cache share from their reads (see
    /// [`Cache::with_adaptive_row_cache`]).
    #[must_use]
    pub fn row_cache_adaptive(&self) -> bool {
        self.row_cache_adaptive
    }

    /// Enables or disables high-priority pinning of index / filter /
    /// range-tombstone blocks (see [`Cache::metadata_priority`] field docs),
    /// returning the cache for builder-style configuration. On by default.
    #[must_use]
    pub fn with_metadata_priority(mut self, enabled: bool) -> Self {
        self.metadata_priority = enabled;
        self
    }

    /// Whether metadata-block priority pinning is enabled (see
    /// [`Cache::with_metadata_priority`]).
    #[must_use]
    pub fn metadata_priority(&self) -> bool {
        self.metadata_priority
    }

    /// Sets how long cold loads must take before readers that miss the same
    /// block, blob or column directory at once share one read and decode
    /// instead of each doing it, returning the cache for builder-style
    /// configuration.
    ///
    /// The cache times a sample of its cold loads. While they finish quicker
    /// than `after` (blocks served from the page cache, with cores to spare),
    /// a reader loads on its own: waiting for another reader's load would
    /// cost it more than its own. Once loads take longer (slow or remote
    /// storage, or cores saturated), concurrent misses of one object wait for
    /// a single load. `Duration::ZERO` shares every load; `Duration::MAX`
    /// none. Without the `std` feature loads are not timed, so only
    /// `Duration::ZERO` shares there.
    ///
    /// # Examples
    ///
    /// ```
    /// use core::time::Duration;
    /// use lsm_tree::Cache;
    ///
    /// let cache = Cache::with_capacity_bytes(64 << 20)
    ///     .with_load_coalescing_after(Duration::from_micros(50));
    /// assert_eq!(cache.load_coalescing_after(), Duration::from_micros(50));
    /// ```
    #[must_use]
    pub fn with_load_coalescing_after(mut self, after: core::time::Duration) -> Self {
        self.loads.set_coalesce_after(after);
        self
    }

    /// How long cold loads must take before concurrent misses share them
    /// (see [`Cache::with_load_coalescing_after`]).
    #[must_use]
    pub fn load_coalescing_after(&self) -> core::time::Duration {
        self.loads.coalesce_after()
    }

    /// Starts timing a cold load about to run on the calling thread, for the
    /// estimate that decides whether misses share loads.
    pub(crate) fn time_load() -> crate::inflight::LoadTimer {
        crate::inflight::LoadTimer::start()
    }

    /// What a cold load of a block like the one at `offset` has been taking,
    /// in nanoseconds: its read and decode, as timed on the loads sampled so
    /// far. Zero while none was.
    pub(crate) fn block_load_nanos(&self, id: GlobalTableId, offset: u64) -> u64 {
        self.loads
            .estimate(&(TAG_BLOCK, id.tree_id(), id.table_id(), offset).into())
    }

    /// Records the cold load of the block at `offset` that `timer` timed.
    pub(crate) fn record_block_load(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        timer: crate::inflight::LoadTimer,
    ) {
        self.loads.record_load(
            &(TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into(),
            timer,
        );
    }

    /// Records a read of the blocks at `offsets` that `timer` timed, issued
    /// together: each takes an even share of it.
    #[cfg(feature = "columnar")]
    pub(crate) fn record_block_loads(
        &self,
        id: GlobalTableId,
        offsets: impl Iterator<Item = BlockOffset> + Clone,
        timer: crate::inflight::LoadTimer,
    ) {
        self.loads.record_loads(
            offsets.map(|offset| (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into()),
            timer,
        );
    }

    /// Records the growth of the partially decoded prefix of the block at
    /// `offset` that `timer` timed.
    #[cfg(feature = "zstd")]
    pub(crate) fn record_partial_growth(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        timer: crate::inflight::LoadTimer,
    ) {
        self.loads.record_load(
            &(TAG_PARTIAL_BLOCK, id.tree_id(), id.table_id(), *offset).into(),
            timer,
        );
    }

    /// Whether a full load of the block at `offset` is in flight, which a
    /// read that would decode only a prefix of it can take instead.
    #[cfg(feature = "zstd")]
    pub(crate) fn block_load_in_flight(&self, id: GlobalTableId, offset: BlockOffset) -> bool {
        self.loads
            .in_flight(&(TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into())
    }

    /// Records a wait of a batched read that `timer` timed, which handed back
    /// `reads` block reads.
    pub(crate) fn record_batch_wait(&self, timer: crate::inflight::LoadTimer, reads: usize) {
        self.loads.record_batch_wait(timer, reads);
    }

    /// Records a look at a batched read's queue that `timer` timed, which
    /// handed back `reads` block reads without waiting for any.
    pub(crate) fn record_batch_poll(&self, timer: crate::inflight::LoadTimer, reads: usize) {
        self.loads.record_batch_poll(timer, reads);
    }

    /// Records the cold read of the blob frame at `at` that `timer` timed.
    pub(crate) fn record_blob_load(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        timer: crate::inflight::LoadTimer,
    ) {
        self.loads.record_load(&blob_frame_key(vlog_id, at), timer);
    }

    /// Records a read of `frames` of a blob file that `timer` timed, issued
    /// together: each takes an even share of it.
    pub(crate) fn record_blob_loads(
        &self,
        vlog_id: crate::TreeId,
        blob_file_id: crate::vlog::BlobFileId,
        frames: core::ops::Range<u32>,
        timer: crate::inflight::LoadTimer,
    ) {
        self.loads.record_loads(
            frames.map(|frame| {
                blob_frame_key(
                    vlog_id,
                    BlobFrameAt {
                        blob_file_id,
                        frame,
                    },
                )
            }),
            timer,
        );
    }

    /// Records the cold read of the row group at `offset` that `timer` timed.
    #[cfg(feature = "columnar")]
    pub(crate) fn record_directory_load(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        timer: crate::inflight::LoadTimer,
    ) {
        self.loads.record_load(
            &(TAG_DIRECTORY, id.tree_id(), id.table_id(), *offset).into(),
            timer,
        );
    }

    /// Returns the amount of cached bytes.
    #[must_use]
    pub fn size(&self) -> u64 {
        self.data.weight()
    }

    /// Returns the cache capacity in bytes: the target set at construction or
    /// by the latest [`Self::set_capacity`].
    #[must_use]
    pub fn capacity(&self) -> u64 {
        self.data.capacity()
    }

    /// Changes the byte capacity of the live cache, for a process that moves
    /// memory between the block cache and other consumers at run time: every
    /// tree sharing the cache keeps what it holds, as far as the new capacity
    /// allows.
    ///
    /// Shrinking evicts down to the new capacity before returning, in the
    /// cache's own eviction order, so entries read often and metadata blocks
    /// outlive cold data. A block or value a reader already holds stays
    /// usable; it no longer counts against the cache. Growing evicts nothing
    /// and loads nothing: the cache fills to the new capacity as reads come.
    ///
    /// Read-ahead, prefetch and block-size limits derived from the capacity
    /// follow the new value from their next use. A table written while the
    /// cache was larger can hold blocks heavier than the cache now keeps;
    /// those are read without being cached until compaction rewrites them.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::Cache;
    ///
    /// let cache = Cache::with_capacity_bytes(64 << 20);
    /// cache.set_capacity(16 << 20);
    /// assert_eq!(cache.capacity(), 16 << 20);
    /// assert!(cache.size() <= cache.capacity());
    /// ```
    pub fn set_capacity(&self, bytes: u64) {
        self.data.set_capacity(bytes);
        for gate in self.row_gates.lock().values() {
            gate.resized();
        }
    }

    /// The heaviest entry this cache can actually keep resident: half of its
    /// capacity, or all of it where the cache is one shard (one built below
    /// two megabytes: a later resize keeps its shards). Heavier inserts are
    /// refused by the cache; callers that would
    /// build such an entry (e.g. the scan read-ahead) can skip the work. An
    /// entry within it is one the cache can hold, not one it always takes: a
    /// cache full of what outranks the entry refuses it too.
    #[must_use]
    pub(crate) fn max_entry_weight(&self) -> u64 {
        self.data.max_entry_weight()
    }

    /// What the cache did with the entries offered to it since it was
    /// created: how many it kept and refused, the refused ones by size, and
    /// what each shard and the large entries hold now. A lookup counts
    /// nowhere; the counts are added by inserts, after a miss.
    ///
    /// # Examples
    ///
    /// ```
    /// use lsm_tree::Cache;
    ///
    /// let cache = Cache::with_capacity_bytes(64 * 1024 * 1024);
    /// let census = cache.admission_census();
    /// assert_eq!(census.offered, 0);
    /// assert_eq!(census.refused_ratio(), 0.0);
    /// ```
    #[cfg(feature = "metrics")]
    #[must_use]
    pub fn admission_census(&self) -> crate::AdmissionCensus {
        self.data.census()
    }

    /// Counts an entry of `weight` a caller did not build because the cache
    /// would refuse it.
    pub(crate) fn refuse(&self, weight: u64) {
        self.data.refuse(weight);
    }

    /// The largest payload of a block of `block_type` one shard of this cache
    /// keeps by itself: what a writer cuts a block to where it can. A heavier
    /// block is still kept, up to [`Self::max_entry_weight`], by every shard
    /// giving up a share of its bytes.
    #[must_use]
    pub(crate) fn largest_block(&self, block_type: BlockType) -> u64 {
        // A cache smaller than a header keeps no block at all: zero is the
        // answer, not a masked underflow.
        self.data
            .shard_capacity()
            .saturating_sub(Header::header_len(block_type) as u64)
    }

    #[doc(hidden)]
    #[must_use]
    pub fn get_block(&self, id: GlobalTableId, offset: BlockOffset) -> Option<Block> {
        let key: CacheKey = (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into();

        self.take(&key, true, |item| match item {
            Item::Block(block, _) => Some(block.clone()),
            Item::BlobFrame(_) | Item::BlobRecord(_) | Item::Row(_) => {
                unreachable!("invalid cache item")
            }
            #[cfg(feature = "zstd")]
            Item::PartialBlock(_) => unreachable!("invalid cache item"),
            #[cfg(feature = "columnar")]
            Item::Directory(..) => unreachable!("invalid cache item"),
        })
    }

    /// [`Self::get_block`] that leaves the entry's recency and the hit
    /// statistics as they were, for a reader that must not change what a later
    /// read finds cached.
    #[must_use]
    #[cfg(feature = "columnar")]
    pub(crate) fn peek_block(&self, id: GlobalTableId, offset: BlockOffset) -> Option<Block> {
        let key: CacheKey = (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into();

        self.take(&key, false, |item| match item {
            Item::Block(block, _) => Some(block.clone()),
            Item::BlobFrame(_) | Item::BlobRecord(_) | Item::Row(_) => {
                unreachable!("invalid cache item")
            }
            #[cfg(feature = "zstd")]
            Item::PartialBlock(_) => unreachable!("invalid cache item"),
            #[cfg(feature = "columnar")]
            Item::Directory(..) => unreachable!("invalid cache item"),
        })
    }

    /// The block at `offset` of table `id`, held in place in the cache rather
    /// than cloned out: for a reader that only looks into it, which then costs
    /// no change to the count of the block's buffer. `touch` promotes the
    /// entry as [`Self::get_block`] does; without it the entry is left as
    /// [`Self::peek_block`] leaves it. The cache cannot drop the block while
    /// this is held.
    #[must_use]
    pub(crate) fn held_block(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        touch: bool,
    ) -> Option<HeldBlock<'_>> {
        let key: CacheKey = (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        let held = if touch {
            self.data.get_held(&key)?
        } else {
            self.data.peek_held(&key)?
        };
        // The tag in the key says what the entry holds: a block, which
        // `HeldBlock` reads it as, as every typed lookup reads its own tag.
        Some(HeldBlock(held))
    }

    /// Aims a lookup at the block a touching [`Self::held_block`] holds.
    #[inline]
    pub(crate) fn aim_block(&self, id: GlobalTableId, offset: BlockOffset) -> AimedBlock<'_> {
        AimedBlock(
            self.data
                .aim((TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into()),
        )
    }

    /// The decoded directory of the row group at `offset`, with its block's
    /// on-disk length, when it is cached. `touch` says whether the lookup may
    /// promote the entry and count as a hit, as [`Self::get_block`] does, or
    /// must leave both as they were, as [`Self::peek_block`] does.
    #[cfg(feature = "columnar")]
    #[must_use]
    pub(crate) fn get_directory(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        touch: bool,
    ) -> Option<(
        alloc::sync::Arc<crate::table::column_page::PageDirectory>,
        u32,
    )> {
        let key: CacheKey = (TAG_DIRECTORY, id.tree_id(), id.table_id(), *offset).into();
        self.take(&key, touch, |item| match item {
            Item::Directory(directory, len) => Some((alloc::sync::Arc::clone(directory), *len)),
            _ => unreachable!("invalid cache item"),
        })
    }

    /// Caches the decoded directory of the row group at `offset`, with its
    /// block's on-disk length. A directory is read before any page of its
    /// group, like an index block before its data blocks, so it is pinned at
    /// the same priority.
    #[cfg(feature = "columnar")]
    pub(crate) fn insert_directory(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        directory: alloc::sync::Arc<crate::table::column_page::PageDirectory>,
        len: u32,
    ) {
        let priority = if self.metadata_priority {
            Priority::High
        } else {
            Priority::Normal
        };
        self.data.insert_with_priority(
            (TAG_DIRECTORY, id.tree_id(), id.table_id(), *offset).into(),
            Item::Directory(directory, len),
            priority,
        );
    }

    /// Whether a full (non-partial) data block is already resident for `offset`.
    ///
    /// The partial-tier reader uses this to bail out (let the normal cached path
    /// serve) once a block has been promoted to a full resident block, and the
    /// batched prewarm to tell a cold block from one it would re-read for
    /// nothing. Neither wants the block itself, so this answers without cloning
    /// it out and without counting a hit for a read that never happens.
    #[doc(hidden)]
    #[must_use]
    pub fn has_block(&self, id: GlobalTableId, offset: BlockOffset) -> bool {
        let key: CacheKey = (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        self.data.contains(&key)
    }

    /// Reads the cached partial-tier entry for `offset` (resume state + access
    /// stats), without mutating it. The caller checks coverage against its query,
    /// applies the promotion heuristic, then re-inserts with bumped stats, grows
    /// the extent, or promotes to a full block.
    #[cfg(feature = "zstd")]
    #[doc(hidden)]
    #[must_use]
    pub fn peek_partial_block(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
    ) -> Option<PartialBlockEntry> {
        let key: CacheKey = (TAG_PARTIAL_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        self.take(&key, false, |item| match item {
            Item::PartialBlock(entry) => Some(entry.clone()),
            _ => None,
        })
    }

    /// Records the partial-tier entry for `offset`, never letting its decoded
    /// prefix shrink: when the resident entry already decoded more inner
    /// blocks (a concurrent read grew it further), that one stays, with the
    /// higher of the two hit counts. A read that served from an older copy of
    /// the entry, or grew it less, can therefore not undo another read's
    /// growth.
    #[cfg(feature = "zstd")]
    #[doc(hidden)]
    pub fn insert_partial_block(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
        entry: PartialBlockEntry,
    ) {
        self.data.insert_merged(
            (TAG_PARTIAL_BLOCK, id.tree_id(), id.table_id(), *offset).into(),
            |resident| match resident {
                Some(Item::PartialBlock(resident))
                    if resident.resume.decoded_blocks > entry.resume.decoded_blocks =>
                {
                    Some(Item::PartialBlock(PartialBlockEntry {
                        hits: resident.hits.max(entry.hits),
                        ..resident.clone()
                    }))
                }
                Some(Item::PartialBlock(resident)) => Some(Item::PartialBlock(PartialBlockEntry {
                    hits: resident.hits.max(entry.hits),
                    ..entry
                })),
                _ => Some(Item::PartialBlock(entry)),
            },
        );
    }

    /// Claims the growth of the partially decoded prefix of the block at
    /// `offset`, so two reads that both need it longer decode the new inner
    /// blocks once: the second waits for the first, then finds the longer
    /// prefix cached.
    #[cfg(feature = "zstd")]
    pub(crate) fn claim_partial_growth(
        &self,
        id: GlobalTableId,
        offset: BlockOffset,
    ) -> GrowthClaim<'_> {
        let key: CacheKey = (TAG_PARTIAL_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        match self.loads.claim(key, LoadIdentity::PartialGrowth) {
            crate::inflight::Claim::Lead(lead) => GrowthClaim::Lead(GrowthLead(lead)),
            crate::inflight::Claim::Join(join) if crate::inflight::may_wait() => {
                let _ = join.wait();
                GrowthClaim::Waited
            }
            crate::inflight::Claim::Join(_) | crate::inflight::Claim::Alone => GrowthClaim::Alone,
        }
    }

    /// Drops the partial-tier entry for `offset` (used on promotion to a full
    /// resident block, so the stale partial does not linger).
    #[cfg(feature = "zstd")]
    #[doc(hidden)]
    pub fn evict_partial_block(&self, id: GlobalTableId, offset: BlockOffset) {
        let key: CacheKey = (TAG_PARTIAL_BLOCK, id.tree_id(), id.table_id(), *offset).into();
        self.data.remove(&key);
    }

    /// Takes every entry of the deleted `files` out of the cache, in one walk
    /// over it: for the thread that deletes files, not for a read. The walk
    /// holds one shard's lock at a time, which lookups never take.
    #[cfg(feature = "std")]
    pub(crate) fn evict_files(&self, files: &[DeadFile]) {
        let removed = if let [file] = files {
            self.data.remove_where(|key| file.holds(key))
        } else {
            // A batch is looked up by a key's file, not walked for every
            // entry: the walk holds a shard's lock, and a thousand files
            // against a million entries would be a billion comparisons there.
            let dead: hashbrown::HashSet<(bool, u64, u64), rustc_hash::FxBuildHasher> =
                files.iter().map(|file| file.place()).collect();
            self.data
                .remove_where(|key| dead.contains(&DeadFile::place_of(key)))
        };
        self.count_dead(removed);
    }

    /// Counts a sweep that dropped `bytes` of deleted files' entries.
    #[cfg(all(feature = "std", feature = "metrics"))]
    fn count_dead(&self, bytes: u64) {
        use core::sync::atomic::Ordering::Relaxed;
        self.dead_bytes.fetch_add(bytes, Relaxed);
        self.dead_sweeps.fetch_add(1, Relaxed);
    }

    #[cfg(all(feature = "std", not(feature = "metrics")))]
    #[expect(clippy::unused_self, reason = "the counting build reads the cache")]
    const fn count_dead(&self, _bytes: u64) {}

    /// The bytes that entries of deleted files held when the cache dropped
    /// them, and the number of walks over the cache made for them, so far,
    /// those that found nothing to drop among them: what a cache that left
    /// such entries to its eviction would have carried as dead weight.
    #[cfg(feature = "metrics")]
    #[doc(hidden)]
    #[must_use]
    pub fn dead_entries_dropped(&self) -> (u64, u64) {
        use core::sync::atomic::Ordering::Relaxed;
        (
            self.dead_bytes.load(Relaxed),
            self.dead_sweeps.load(Relaxed),
        )
    }

    /// Caches `block`. With `metrics`, returns false where the cache refused
    /// it: too heavy for it, or a block heavier than half a shard it had no
    /// room for.
    #[doc(hidden)]
    #[cfg_attr(
        not(feature = "metrics"),
        expect(
            clippy::semicolon_if_nothing_returned,
            reason = "the insert's answer is returned, and is nothing without `metrics`"
        )
    )]
    pub fn insert_block(&self, id: GlobalTableId, offset: BlockOffset, block: Block) -> Kept {
        // Pin index / filter / range-tombstone blocks: they are touched on every
        // seek (index descent + bloom check), so under data-block churn (working
        // set >> cache) they must outlive the data blocks that would otherwise
        // evict them and force a metadata re-read + re-decode on the next seek.
        let priority = if self.metadata_priority
            && matches!(
                block.header.block_type,
                BlockType::Index | BlockType::Filter | BlockType::RangeTombstone
            ) {
            Priority::High
        } else {
            Priority::Normal
        };
        self.data.insert_with_priority(
            (TAG_BLOCK, id.tree_id(), id.table_id(), *offset).into(),
            Item::Block(block, TrailerLayout::unparsed()),
            priority,
        )
    }

    /// Looks up the cached point-read result for `user_key` in SST `id` and
    /// returns what `take` takes of it, or
    /// returns the place [`Self::insert_row`] puts it at once read, so its
    /// key is hashed once. A row of another key with the same hash is not
    /// served: the stored key is compared with `user_key`. `key_hash` is the
    /// hash the table's filter is asked for.
    pub(crate) fn get_row<R>(
        &self,
        id: GlobalTableId,
        key_hash: u64,
        user_key: &[u8],
        take: impl FnOnce(&InternalValue) -> R,
    ) -> Result<R, AimedRow<'_>> {
        let place = AimedRow(
            self.data
                .place((TAG_ROW, id.tree_id(), id.table_id(), key_hash).into()),
        );
        place.take(user_key, take).ok_or(place)
    }

    /// Aims a lookup at the row [`Self::get_row`] reads, asking for the
    /// memory it starts at.
    #[inline]
    pub(crate) fn aim_row(&self, id: GlobalTableId, key_hash: u64) -> AimedRow<'_> {
        AimedRow(
            self.data
                .aim((TAG_ROW, id.tree_id(), id.table_id(), key_hash).into()),
        )
    }

    /// Caches the resolved point-read result (`user_key`, `seqno`,
    /// `value_type`, `value`) at its `place`, and returns the bytes it copied
    /// to own the row (zero when the row is not admitted). For a cache that
    /// keeps rows: a reader of one that does not takes no place. Only a
    /// newest-version result (from a
    /// latest-version read) should be inserted, so the seqno-visibility check
    /// on lookup stays correct. SSTs are immutable, so an entry stays valid
    /// until its SST is compacted away (after which its `table_id` is never
    /// read again and the entry ages out of the cache).
    #[must_use = "the bytes copied belong to the reading caller's gather count"]
    pub(crate) fn insert_row(
        &self,
        place: AimedRow<'_>,
        user_key: &[u8],
        seqno: crate::SeqNo,
        value_type: crate::ValueType,
        value: &[u8],
    ) -> usize {
        debug_assert!(self.row_cache_enabled);
        // A row the cache cannot keep at all is refused first, before its key
        // is looked up or remembered: a value that big is re-read as often as
        // any other, and each of those reads would otherwise take the shard's
        // lock for a fingerprint that pushes out one of a row the cache could
        // keep, or copy the row for an insert that drops it. The copy does
        // not change the weight, so projecting it here is exact.
        let weight = row_weight(user_key.len(), value.len());
        if weight > self.data.max_entry_weight() {
            self.refuse(weight);
            return 0;
        }
        // A row is taken at once while its shard has room, and into a full
        // one only on its second miss: a key read once then costs a
        // fingerprint, not a copy of the row, an insert and the eviction of
        // something that may be read again.
        if !self.data.admit_at(&place.0, weight) {
            return 0;
        }
        // The point-read path hands over a key and value that may be SUBSLICES
        // of the decoded data block, and a subslice keeps the whole block
        // allocation alive. The weigher charges a row its own key and value
        // bytes only, so a 100-byte row viewing a 4 KiB block would be
        // accounted as 100 bytes while holding 4096, and a workload touching
        // one key per block, the one a row cache helps least, would overrun the
        // requested capacity by that ratio. Copying both out costs small
        // allocations per MISS, on a path that has just walked the index and
        // decoded a block, and it makes the charge equal to what is actually
        // retained.
        let iv = InternalValue {
            key: crate::key::InternalKey::new(crate::UserKey::from(user_key), seqno, value_type),
            value: crate::UserValue::from(value),
        };
        // A row admitted on its repeat goes to the main queue, as any entry
        // the ghost queue remembers: its second read is what earned it. Held
        // in the small queue until a third read there, a row of a hot set
        // read beside many cold keys was evicted by their blocks before its
        // key came back, and nine reads in ten of such a set found no row.
        self.data
            .insert_at(place.0, Item::Row(iv), Priority::Normal);
        user_key.len() + value.len()
    }

    /// The row gate of tree `tree`: made at the first call for it, and the
    /// same one at every later call.
    pub(crate) fn row_gate(
        &self,
        tree: crate::TreeId,
    ) -> alloc::sync::Arc<crate::row_gate::RowGate> {
        alloc::sync::Arc::clone(
            self.row_gates
                .lock()
                .entry(tree)
                .or_insert_with(|| alloc::sync::Arc::new(crate::row_gate::RowGate::new())),
        )
    }

    /// Eighths, 0 to 8, of tree `tree`'s keys whose point reads go through
    /// the row cache now: the tree's own choice, made from its reads.
    #[doc(hidden)]
    #[must_use]
    pub fn row_share(&self, tree: crate::TreeId) -> u8 {
        self.row_gate(tree).eighths()
    }

    /// Bytes the simulation of tree `tree`'s row gate holds now: at most a
    /// two-hundredth of the cache's capacity, beside the bytes it caches.
    #[doc(hidden)]
    #[must_use]
    pub fn row_gate_bytes(&self, tree: crate::TreeId) -> u64 {
        self.row_gate(tree).memory()
    }

    /// Sets tree `tree`'s row share, in eighths, until its reads move it.
    #[doc(hidden)]
    pub fn set_row_share(&self, tree: crate::TreeId, eighths: u8) {
        self.row_gate(tree).set_eighths(eighths.min(8));
    }

    /// Forgets the row gate of a tree that is gone. Its tables hold theirs
    /// until they drop.
    pub(crate) fn forget_tree(&self, tree: crate::TreeId) {
        self.row_gates.lock().remove(&tree);
    }

    /// Caches a blob file frame, checked and decoded, under its file and
    /// frame number. A head never takes the place of its value held whole,
    /// cached by a read that ran beside the head's.
    pub(crate) fn insert_blob_frame(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        frame: alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>,
    ) {
        use crate::vlog::blob_file::frame::FrameKind;
        let key = blob_frame_key(vlog_id, at);
        if frame.header.kind != FrameKind::Head {
            self.data.insert(key, Item::BlobFrame(frame));
            return;
        }
        self.data.insert_unless(
            key,
            Item::BlobFrame(frame),
            |held| matches!(held, Item::BlobFrame(held) if held.header.kind != FrameKind::Head),
        );
    }

    /// Takes `chunks`, the frames of the chunks of the value at `at`, out of
    /// the cache where it holds the value whole, which would otherwise be held
    /// twice. A value the cache had no room for leaves them: they are all there
    /// is of it.
    pub(crate) fn evict_chunks_of_whole(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        chunks: core::ops::Range<u32>,
    ) {
        use crate::vlog::blob_file::frame::FrameKind;
        let whole = self.take(&blob_frame_key(vlog_id, at), false, |item| {
            Some(matches!(item, Item::BlobFrame(frame) if frame.header.kind != FrameKind::Head))
        });
        if whole != Some(true) {
            return;
        }
        for frame in chunks {
            let key = blob_frame_key(vlog_id, BlobFrameAt { frame, ..at });
            // Rarely there, and a removal takes the shard's lock.
            if self.data.contains(&key) {
                self.data.remove(&key);
            }
        }
    }

    /// Whether a blob file frame is already cached.
    ///
    /// For a caller deciding whether it has to read, not what the frame
    /// holds: [`get_blob_frame`](Self::get_blob_frame) counts a cache hit for
    /// a read that never happens, skewing the eviction policy toward entries
    /// nobody consumed.
    #[must_use]
    pub(crate) fn contains_blob_frame(&self, vlog_id: crate::TreeId, at: BlobFrameAt) -> bool {
        self.data.contains(&blob_frame_key(vlog_id, at))
    }

    /// The cached frame at `at`. The caller compares the key at the index it
    /// wants against the one it asked for, as a direct read does.
    #[must_use]
    pub(crate) fn get_blob_frame(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
    ) -> Option<alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>> {
        self.blob_item(&blob_frame_key(vlog_id, at))
    }

    /// Caches one value of a packed block, read alone, under its frame and
    /// its record's offset `index`: `record`, the record as the cache holds
    /// it. On probation: it stays only if read again, so a stream of values
    /// read once each cannot push table blocks out of the main queue. A fill
    /// is a hint: one that finds its shard's lock held by another insert
    /// leaves the value uncached rather than wait on the read's path.
    pub(crate) fn fill_blob_record(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        index: u16,
        record: crate::Slice,
    ) {
        self.data.try_insert_with_priority(
            blob_record_key(vlog_id, at, index),
            Item::BlobRecord(record),
            Priority::Probation,
        );
    }

    /// Whether the value of a packed block at `at` and `index` is cached,
    /// without counting a hit, as [`Self::contains_blob_frame`] for a frame.
    #[must_use]
    pub(crate) fn contains_blob_record(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        index: u16,
    ) -> bool {
        self.data.contains(&blob_record_key(vlog_id, at, index))
    }

    /// Whether the value of a packed block at `at` and `index`, just missed
    /// and `weight` once cached, goes into the cache: only into a shard that
    /// has ever filled, so caching it there replaces what it evicts instead
    /// of growing the cache; there while the shard has room for it, and
    /// otherwise only on a miss that repeats a recent one, so a value read
    /// once is not built into an entry only to be evicted unread.
    #[must_use]
    pub(crate) fn admit_blob_record(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        index: u16,
        weight: u64,
    ) -> bool {
        self.data
            .admit_once_filled(&blob_record_key(vlog_id, at, index), weight)
    }

    /// Whether the blob frame at `at`, just read and `weight` once cached,
    /// goes into the cache under a fill that does not cache everything, as
    /// [`Self::admit_blob_record`] decides for a packed value.
    #[must_use]
    pub(crate) fn admit_blob_frame(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        weight: u64,
    ) -> bool {
        self.data.admit(&blob_frame_key(vlog_id, at), weight)
    }

    /// The value of a packed block cached at `at` and `index`, as the record
    /// the cache holds. The caller compares its key, as for a frame.
    #[must_use]
    pub(crate) fn get_blob_record(
        &self,
        vlog_id: crate::TreeId,
        at: BlobFrameAt,
        index: u16,
    ) -> Option<crate::Slice> {
        self.take(
            &blob_record_key(vlog_id, at, index),
            true,
            |item| match item {
                Item::BlobRecord(record) => Some(record.clone()),
                _ => unreachable!("invalid cache item"),
            },
        )
    }

    fn blob_item(
        &self,
        key: &CacheKey,
    ) -> Option<alloc::sync::Arc<crate::vlog::blob_file::frame::DecodedFrame>> {
        self.take(key, true, |item| match item {
            Item::BlobFrame(frame) => Some(alloc::sync::Arc::clone(frame)),
            Item::BlobRecord(_) | Item::Block(..) | Item::Row(_) => {
                unreachable!("invalid cache item")
            }
            #[cfg(feature = "zstd")]
            Item::PartialBlock(_) => unreachable!("invalid cache item"),
            #[cfg(feature = "columnar")]
            Item::Directory(..) => unreachable!("invalid cache item"),
        })
    }

    /// What `take` makes of the item cached under `key`, read where the cache
    /// holds it: only the part taken is cloned, never the whole item. `touch`
    /// counts the access as a hit and promotes the entry, as a get does.
    #[inline]
    fn take<R>(
        &self,
        key: &CacheKey,
        touch: bool,
        take: impl FnOnce(&Item) -> Option<R>,
    ) -> Option<R> {
        let held = if touch {
            self.data.get_held(key)?
        } else {
            self.data.peek_held(key)?
        };
        take(&held)
    }
}

#[cfg(test)]
#[expect(clippy::expect_used, reason = "test code")]
mod tests;

#[cfg(test)]
#[expect(clippy::expect_used, reason = "test code")]
mod coalesce_tests;
