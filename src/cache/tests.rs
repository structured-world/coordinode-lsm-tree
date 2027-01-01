use super::Cache;

/// A cached row must own its key and value, not view the data block they were
/// read out of.
///
/// The point-read path produces them as subslices of the decoded block, and
/// a subslice keeps the whole block allocation alive. The weigher charges the
/// row only its own key and value bytes, so a hundred-byte row viewing a four
/// kilobyte block is accounted as a hundred bytes while holding four thousand.
/// A workload touching one key per block would then exceed the capacity it
/// asked for by the ratio between the two, which is exactly the workload a
/// row cache is least able to help.
///
/// The observable is the address: a view's bytes live inside the block's
/// buffer, a copy's do not. That holds for either slice backend, where a
/// reference count does not.
#[test]
fn row_cache_when_given_block_subslices_stores_detached_copies() {
    let cache = Cache::with_capacity_bytes(1024 * 1024);
    let id = crate::table::GlobalTableId::from((0, 0));

    // Stand in for a decoded data block, large enough that the slice is
    // heap-backed rather than stored inline.
    let block = crate::Slice::from(vec![7_u8; 4096]);
    let block_range = {
        let start = block.as_ptr() as usize;
        start..start + block.len()
    };

    // Longer than the slice type's inline threshold (20 bytes on 64-bit, 16 on
    // 32-bit). A shorter subslice is copied into the handle itself, so it would
    // never point at the block and the test would prove nothing about the case
    // it exists for: a value large enough to be kept as a view.
    let value = block.slice(0..64);
    // A restart-head key is a view into the block too, with the same effect.
    let user_key = block.slice(64..96);
    assert!(
        block_range.contains(&(value.as_ptr() as usize))
            && block_range.contains(&(user_key.as_ptr() as usize)),
        "precondition: a subslice past the inline threshold points into the block's own buffer",
    );

    let Err(place) = cache.get_row(id, 1, &user_key, crate::InternalValue::clone) else {
        panic!("nothing was inserted yet");
    };
    let copied = cache.insert_row(place, &user_key, 1, crate::ValueType::Value, &value);
    assert_eq!(
        copied, 96,
        "the row owns a copy of its 32-byte key and 64-byte value"
    );

    let Ok(got) = cache.get_row(id, 1, &user_key, crate::InternalValue::clone) else {
        panic!("the row was just inserted, so the lookup must hit");
    };

    assert!(
        !block_range.contains(&(got.value.as_ptr() as usize))
            && !block_range.contains(&(got.key.user_key.as_ptr() as usize)),
        "the cached row still points into the block it was read from, so it \
         keeps the whole block alive while being charged only its own bytes",
    );

    // And the copy has to be a faithful one.
    assert_eq!(&*got.value, &[7_u8; 64][..]);
    assert_eq!(&*got.key.user_key, &[7_u8; 32][..]);
}

/// A lookup whose key hashes as a cached row's key does, and is another key, is
/// a miss. Guards against serving it the value of the other key.
#[test]
fn a_row_of_another_key_with_the_same_hash_is_not_served() {
    let cache = Cache::with_capacity_bytes(1024 * 1024);
    let id = crate::table::GlobalTableId::from((0, 0));

    let Err(place) = cache.get_row(id, 1, b"cached", crate::InternalValue::clone) else {
        panic!("nothing was inserted yet");
    };
    let copied = cache.insert_row(
        place,
        &crate::Slice::from(b"cached"),
        1,
        crate::ValueType::Value,
        &crate::Slice::from(b"value"),
    );
    assert_eq!(copied, 11, "the row is kept");

    let other = cache.get_row(id, 1, b"another", crate::InternalValue::clone);
    assert!(other.is_err(), "the row is of another key");
    let own = cache.get_row(id, 1, b"cached", |row| row.value.clone());
    assert!(own.is_ok_and(|value| &*value == b"value"));
}

/// A cache whose loads were never measured slow lets concurrent misses of one
/// block each load it, taking nothing in the registry; one set to share every
/// load coordinates them.
#[test]
fn misses_share_loads_only_once_loads_are_measured_slow() {
    use super::{BlockClaim, LoadIdentity};

    let id = crate::table::GlobalTableId::from((0, 1));
    let offset = crate::table::BlockOffset(0);
    let identity = LoadIdentity::Block {
        block_type: crate::table::block::BlockType::Data,
        size: 100,
        compression: crate::CompressionType::None,
        encrypted: false,
    };

    let quick = Cache::with_capacity_bytes(1024 * 1024);
    assert!(quick.load_coalescing_after() > core::time::Duration::ZERO);
    assert!(matches!(
        quick.claim_block(id, offset, identity),
        BlockClaim::Alone
    ));
    assert!(matches!(
        quick.claim_block(id, offset, identity),
        BlockClaim::Alone
    ));
    assert_eq!(quick.loads_in_flight(), 0, "the registry is not touched");

    let sharing = Cache::with_capacity_bytes(1024 * 1024)
        .with_load_coalescing_after(core::time::Duration::ZERO);
    let BlockClaim::Lead(lead) = sharing.claim_block(id, offset, identity) else {
        panic!("a sharing cache coordinates the load");
    };
    assert_eq!(sharing.loads_in_flight(), 1);
    drop(lead);
    assert_eq!(sharing.loads_in_flight(), 0);
}

/// Packed values read alone stay out of a cache that has not filled: caching
/// them there would grow it on the reads' path. 2,000 values of 100 bytes
/// read into 64 MiB leave the cache holding the table's blocks alone.
#[cfg(feature = "std")]
#[test]
fn packed_values_read_alone_stay_out_of_a_cache_still_filling() -> crate::Result<()> {
    use crate::AbstractTree;
    use std::sync::Arc;

    let folder = tempfile::tempdir()?;
    let cache = Arc::new(Cache::with_capacity_bytes(64 << 20).with_row_cache(false));
    let tree = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .use_cache(Arc::clone(&cache))
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(1),
    ))
    .blob_compression(crate::CompressionType::None)
    .open()?;
    for i in 0..2_000u32 {
        tree.insert(i.to_be_bytes(), [7u8; 100], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let pass = || -> crate::Result<u64> {
        for i in 0..2_000u32 {
            assert!(tree.get(i.to_be_bytes(), crate::SeqNo::MAX)?.is_some());
        }
        Ok(cache.size())
    };
    // The first pass loads the table's blocks; neither caches a value, which
    // a second miss into a filled shard would.
    let first = pass()?;
    assert!(
        first < 2_000 * 100,
        "{first} bytes cached by the first pass"
    );
    assert_eq!(pass()?, first, "the second pass cached its values");
    Ok(())
}

/// Packed values read alone go into a cache that has filled, as its
/// admission takes them: into a shard's room on a first miss, past it on a
/// second, so within three passes every value is read from the cache. The
/// cache is filled first with blocks of another table, which evict as they
/// go in.
#[cfg(all(feature = "std", feature = "metrics"))]
#[test]
fn packed_values_read_again_come_from_a_cache_that_has_filled() -> crate::Result<()> {
    use crate::AbstractTree;
    use crate::table::block::{BlockType, Header};
    use std::sync::Arc;

    let cache = Arc::new(Cache::with_capacity_bytes(1 << 20).with_row_cache(false));
    let filler = crate::GlobalTableId::from((u64::MAX, 0));
    for offset in 0..4_096u64 {
        cache.insert_block(
            filler,
            crate::table::BlockOffset(offset * 2_048),
            crate::table::Block {
                header: Header {
                    uncompressed_length: 1_024,
                    ..Header::test_dummy(BlockType::Data)
                },
                data: crate::Slice::from(&[0u8; 1_024][..]),
            },
        );
    }

    let folder = tempfile::tempdir()?;
    let tree = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .use_cache(Arc::clone(&cache))
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(1),
    ))
    .blob_compression(crate::CompressionType::None)
    .open()?;
    for i in 0..200u32 {
        tree.insert(i.to_be_bytes(), [7u8; 100], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    let m = tree.metrics();
    let pass = || -> crate::Result<u64> {
        let before = m.blob_bytes_read();
        for i in 0..200u32 {
            assert_eq!(
                tree.get(i.to_be_bytes(), crate::SeqNo::MAX)?.as_deref(),
                Some(&[7u8; 100][..])
            );
        }
        Ok(m.blob_bytes_read() - before)
    };
    assert!(pass()? > 0, "the first pass reads the blob file");
    pass()?;
    assert_eq!(
        pass()?,
        0,
        "the third pass reads every value from the cache"
    );
    Ok(())
}

#[test]
fn metadata_priority_defaults_on_and_toggles() {
    // On by default.
    assert!(Cache::with_capacity_bytes(1024).metadata_priority());
    // Builder turns it off and back on.
    let off = Cache::with_capacity_bytes(1024).with_metadata_priority(false);
    assert!(!off.metadata_priority());
    assert!(off.with_metadata_priority(true).metadata_priority());
}

/// A blob cache entry is a frame, keyed by its place in a blob file, and a
/// corrupt index entry can point a key at a place that holds another key's
/// value. A cached frame still lists the keys of its values, so a value taken
/// out of it is checked exactly as one read from disk is: the key it was asked
/// for against the one at the handle's index. A conflicting key, or an index
/// the frame does not have, is refused rather than served the neighbour's
/// value.
#[test]
fn a_cached_frame_serves_a_value_only_to_the_key_it_lists() {
    use crate::vlog::blob_file::{frame::decoded_frame, reader::value_in};
    use std::sync::Arc;

    let cache = Cache::with_capacity_bytes(1024 * 1024);
    let at = super::BlobFrameAt {
        blob_file_id: 7,
        frame: 40,
    };
    cache.insert_blob_frame(
        0,
        at,
        Arc::new(decoded_frame(&[(b"first", b"one"), (b"second", b"two")])),
    );
    let frame = cache.get_blob_frame(0, at).expect("the frame is cached");
    assert_eq!(&*value_in(&frame, 1, b"second").expect("listed"), b"two");
    assert!(
        value_in(&frame, 1, b"first").is_err(),
        "another key at that index is refused"
    );
    assert!(
        value_in(&frame, 2, b"second").is_err(),
        "an index past the frame's list is refused"
    );
    assert!(
        cache.get_blob_frame(1, at).is_none(),
        "another tree's frame of that number is another entry"
    );
}

/// A chunked value's head and the value held whole share a place in the cache.
/// The whole value takes the head's, and a head cached after it, by a read
/// that looked before the value came, leaves it: put in its place it would
/// have the value read again.
#[test]
fn a_head_cached_after_its_whole_value_leaves_the_value() {
    use crate::vlog::blob_file::frame::{DecodedFrame, FrameHeader, FrameKind, decoded_frame};
    use std::sync::Arc;

    let at = super::BlobFrameAt {
        blob_file_id: 7,
        frame: 40,
    };
    // An entry of one shard, and one that takes bytes of them all.
    for len in [100, 3 << 20] {
        let cache = Cache::with_capacity_bytes(64 << 20);
        let whole = decoded_frame(&[(b"k", &vec![1; len])]);
        let head = DecodedFrame {
            header: FrameHeader {
                kind: FrameKind::Head,
                ..whole.header
            },
            payload: crate::Slice::from(&[0_u8; 21][..]),
            ..whole.clone()
        };
        let kind = || cache.get_blob_frame(0, at).map(|frame| frame.header.kind);
        cache.insert_blob_frame(0, at, Arc::new(head.clone()));
        assert_eq!(kind(), Some(FrameKind::Head));
        cache.insert_blob_frame(0, at, Arc::new(whole));
        assert_eq!(kind(), Some(FrameKind::Single), "{len} bytes");
        cache.insert_blob_frame(0, at, Arc::new(head));
        assert_eq!(kind(), Some(FrameKind::Single), "{len} bytes");
    }
}

/// A thread that leads a batched read's load waits on no other load: with
/// another thread leading a block it needs, it is told to read the block
/// alone at once instead of blocking. Two batched reads each waiting on a
/// block the other leads would otherwise never finish.
#[test]
fn a_thread_leading_a_batched_load_never_waits() {
    use super::{BlockClaim, LoadIdentity};
    use std::sync::Arc;

    let cache = Arc::new(
        Cache::with_capacity_bytes(1024 * 1024)
            .with_load_coalescing_after(core::time::Duration::ZERO),
    );
    let id = crate::table::GlobalTableId::from((0, 1));
    let identity = LoadIdentity::Block {
        block_type: crate::table::block::BlockType::Data,
        size: 100,
        compression: crate::CompressionType::None,
        encrypted: false,
    };
    // Another reader leads the load of block 0 and keeps it in flight.
    let BlockClaim::Lead(held) = cache.claim_block(id, crate::table::BlockOffset(0), identity)
    else {
        panic!("the first claim leads");
    };

    let waited = std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || {
            let Some(batched) =
                cache.claim_batched_block(id, crate::table::BlockOffset(1), identity, true)
            else {
                panic!("the batched read leads block 1");
            };
            let claim = cache.claim_block(id, crate::table::BlockOffset(0), identity);
            drop(batched);
            matches!(claim, BlockClaim::Alone)
        }
    })
    .join()
    .expect("the batched reader returns instead of waiting");
    assert!(waited, "told to read the block alone");

    // Without a batched lead the same claim waits, and takes the block once
    // it is published.
    let waiter = std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || {
            matches!(
                cache.claim_block(id, crate::table::BlockOffset(0), identity),
                BlockClaim::Shared(_)
            )
        }
    });
    while cache.load_waiters() < 1 {
        std::thread::yield_now();
    }
    held.publish(&crate::table::Block {
        header: crate::table::block::Header::test_dummy(crate::table::block::BlockType::Data),
        data: crate::Slice::from(&b"block"[..]),
    });
    assert!(waiter.join().expect("waiter"), "took the published block");
}

/// Reads waiting on another read of the same blob frame take the frame it
/// published, whatever keys they read it for: the frame lists its keys, so a
/// read for a key it does not hold at its index is refused when it takes its
/// value out (see the test above), and never receives another key's value.
#[test]
fn reads_waiting_on_one_frame_share_it() {
    use super::BlobClaim;
    use crate::vlog::blob_file::{frame::decoded_frame, reader::value_in};
    use std::sync::Arc;

    let cache = Arc::new(
        Cache::with_capacity_bytes(1024 * 1024)
            .with_load_coalescing_after(core::time::Duration::ZERO),
    );
    let at = super::BlobFrameAt {
        blob_file_id: 3,
        frame: 0,
    };
    let BlobClaim::Lead(lead) = cache.claim_blob_frame(0, at, super::LoadIdentity::BlobFrame)
    else {
        panic!("the first read leads");
    };
    let waiter = |key: &'static [u8]| {
        let cache = Arc::clone(&cache);
        std::thread::spawn(move || {
            match cache.claim_blob_frame(0, at, super::LoadIdentity::BlobFrame) {
                BlobClaim::Shared(frame) => Some(value_in(&frame, 0, key).ok()),
                _ => None,
            }
        })
    };
    let owner = waiter(b"owner");
    let intruder = waiter(b"intruder");
    while cache.load_waiters() < 2 {
        std::thread::yield_now();
    }
    lead.publish(
        &cache,
        0,
        at,
        &Arc::new(decoded_frame(&[(b"owner", b"value")])),
        false,
    );
    let owner = owner.join().expect("reader").expect("shared");
    assert_eq!(
        owner.as_deref(),
        Some(&b"value"[..]),
        "the listed key takes its value"
    );
    let intruder = intruder.join().expect("reader").expect("shared");
    assert!(intruder.is_none(), "another key is refused its value");
    assert!(
        cache.get_blob_frame(0, at).is_none(),
        "a read that does not cache what it reads leaves the cache empty"
    );
}

/// Reads of one packed record behind another read of it take the record that
/// read hands over; a thread leading a batched load does not wait for it, and
/// reads the record alone.
#[test]
fn reads_waiting_on_one_record_share_it_unless_they_lead_a_batch() {
    use super::{LoadIdentity, RecordClaim};
    use std::sync::Arc;

    let cache = Arc::new(
        Cache::with_capacity_bytes(1024 * 1024)
            .with_load_coalescing_after(core::time::Duration::ZERO),
    );
    let at = super::BlobFrameAt {
        blob_file_id: 3,
        frame: 0,
    };
    let RecordClaim::Lead(lead) = cache.claim_blob_record(0, at, 5) else {
        panic!("the first read leads");
    };

    let alone = std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || {
            let id = crate::table::GlobalTableId::from((0, 1));
            let identity = LoadIdentity::Block {
                block_type: crate::table::block::BlockType::Data,
                size: 100,
                compression: crate::CompressionType::None,
                encrypted: false,
            };
            let Some(batched) =
                cache.claim_batched_block(id, crate::table::BlockOffset(1), identity, true)
            else {
                panic!("the batched read leads its block");
            };
            let claim = cache.claim_blob_record(0, at, 5);
            drop(batched);
            matches!(claim, RecordClaim::Alone)
        }
    })
    .join()
    .expect("the batched reader returns instead of waiting");
    assert!(alone, "told to read the record alone");

    let waiter = std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || match cache.claim_blob_record(0, at, 5) {
            RecordClaim::Shared(record) => Some(record),
            _ => None,
        }
    });
    while cache.load_waiters() < 1 {
        std::thread::yield_now();
    }
    lead.hand_over(crate::Slice::from(&b"record"[..]));
    let shared = waiter.join().expect("reader").expect("shared");
    assert_eq!(&*shared, b"record");
}

/// Reads of one chunk behind another read of it take the chunk that read hands
/// over, or read it alone where that read fails; a read that leads another
/// chunk already does not wait, as others may be waiting on it.
#[test]
fn reads_waiting_on_one_chunk_share_it_unless_they_lead_another() {
    use super::ChunkClaim;
    use crate::vlog::blob_file::frame::decoded_frame;
    use std::sync::Arc;

    let cache = Arc::new(
        Cache::with_capacity_bytes(1024 * 1024)
            .with_load_coalescing_after(core::time::Duration::ZERO),
    );
    let at = |frame| super::BlobFrameAt {
        blob_file_id: 3,
        frame,
    };
    let lead = || {
        let ChunkClaim::Lead(lead) = cache.claim_chunk(0, at(1)) else {
            panic!("no other read loads the chunk");
        };
        lead
    };
    let waiter = || {
        let reader = std::thread::spawn({
            let cache = Arc::clone(&cache);
            move || match cache.claim_chunk(0, at(1)) {
                ChunkClaim::Shared(chunk) => Some(chunk),
                ChunkClaim::Alone => None,
                ChunkClaim::Lead(_) => panic!("another read leads the chunk"),
            }
        });
        while cache.load_waiters() < 1 {
            std::thread::yield_now();
        }
        reader
    };

    let first = lead();
    let alone = std::thread::spawn({
        let cache = Arc::clone(&cache);
        move || {
            let ChunkClaim::Lead(other) = cache.claim_chunk(0, at(2)) else {
                panic!("no other read loads this chunk");
            };
            let claim = cache.claim_chunk(0, at(1));
            drop(other);
            matches!(claim, ChunkClaim::Alone)
        }
    })
    .join()
    .expect("the reader returns instead of waiting");
    assert!(alone, "told to read the chunk alone");

    let reader = waiter();
    let chunk = Arc::new(decoded_frame(&[(b"k", b"value")]));
    first.publish(&cache, 0, at(1), &chunk, false);
    let shared = reader.join().expect("reader").expect("shared");
    assert!(Arc::ptr_eq(&shared, &chunk));

    let failing = lead();
    let reader = waiter();
    drop(failing);
    assert!(
        reader.join().expect("reader").is_none(),
        "left to read alone"
    );
    assert_eq!(cache.loads_in_flight(), 0);
}

/// A read that caches what it reads publishes its frame into the cache as it
/// hands it to its waiters, so a miss after it finds the frame there.
#[test]
fn a_lead_that_fills_caches_the_frame_it_publishes() {
    use super::BlobClaim;
    use crate::vlog::blob_file::frame::decoded_frame;
    use std::sync::Arc;

    let cache = Cache::with_capacity_bytes(1024 * 1024)
        .with_load_coalescing_after(core::time::Duration::ZERO);
    let at = super::BlobFrameAt {
        blob_file_id: 3,
        frame: 0,
    };
    let BlobClaim::Lead(lead) = cache.claim_blob_frame(0, at, super::LoadIdentity::BlobFrame)
    else {
        panic!("the first read leads");
    };
    lead.publish(
        &cache,
        0,
        at,
        &Arc::new(decoded_frame(&[(b"owner", b"value")])),
        true,
    );
    let cached = cache.get_blob_frame(0, at).expect("the frame is cached");
    assert_eq!(cached.key(0), Some(&b"owner"[..]));
}

/// A partial-tier entry whose prefix decoded `decoded` inner blocks and served
/// `hits` reads.
#[cfg(feature = "zstd")]
fn partial_entry(decoded: u32, hits: u32) -> super::PartialBlockEntry {
    super::PartialBlockEntry {
        resume: crate::table::lazy_block::PartialResume {
            window_prime: crate::Slice::from(vec![0_u8; decoded as usize * 16]),
            decoded_blocks: decoded,
            state: None,
            compressed_cursor: 0,
        },
        covered_upper: crate::UserKey::from(format!("upper-{decoded}")),
        total_blocks: 8,
        hits,
    }
}

/// Recording a partial prefix never shrinks the cached one, whichever of two
/// concurrent reads records last: a read that grew the prefix less, or served
/// from an older copy of it and bumps its hit count, keeps the longer prefix
/// and the higher hit count instead of overwriting them.
#[cfg(feature = "zstd")]
#[test]
fn partial_prefix_never_shrinks_whichever_read_records_last() {
    let id = crate::table::GlobalTableId::from((0, 1));
    let offset = crate::table::BlockOffset(0);
    let resident = |cache: &Cache| {
        let Some(entry) = cache.peek_partial_block(id, offset) else {
            panic!("a partial entry is cached");
        };
        (entry.resume.decoded_blocks, entry.hits, entry.covered_upper)
    };

    // The longer growth records first, then the shorter one.
    let cache = Cache::with_capacity_bytes(1024 * 1024);
    cache.insert_partial_block(id, offset, partial_entry(5, 1));
    cache.insert_partial_block(id, offset, partial_entry(2, 0));
    assert_eq!(resident(&cache), (5, 1, crate::UserKey::from("upper-5")));

    // The shorter growth records first, then the longer one.
    let cache = Cache::with_capacity_bytes(1024 * 1024);
    cache.insert_partial_block(id, offset, partial_entry(2, 0));
    cache.insert_partial_block(id, offset, partial_entry(5, 1));
    assert_eq!(resident(&cache), (5, 1, crate::UserKey::from("upper-5")));

    // A hit bump made on a copy taken before the prefix grew keeps the grown
    // prefix and carries the bump.
    let cache = Cache::with_capacity_bytes(1024 * 1024);
    let older = partial_entry(2, 2);
    cache.insert_partial_block(id, offset, partial_entry(5, 1));
    cache.insert_partial_block(
        id,
        offset,
        super::PartialBlockEntry {
            hits: older.hits + 1,
            ..older
        },
    );
    assert_eq!(resident(&cache), (5, 3, crate::UserKey::from("upper-5")));

    // An equally long prefix takes the newer hit count.
    let cache = Cache::with_capacity_bytes(1024 * 1024);
    cache.insert_partial_block(id, offset, partial_entry(5, 1));
    cache.insert_partial_block(id, offset, partial_entry(5, 2));
    assert_eq!(resident(&cache), (5, 2, crate::UserKey::from("upper-5")));
}

/// A block of `block_type` weighing about 1 KiB in the cache.
fn kib_block(block_type: crate::table::block::BlockType) -> crate::table::Block {
    crate::table::Block {
        header: crate::table::block::Header {
            uncompressed_length: 1_024,
            ..crate::table::block::Header::test_dummy(block_type)
        },
        data: crate::Slice::from(&[0u8; 1_024][..]),
    }
}

/// Shrinking a live cache evicts data blocks before the index blocks every
/// seek walks, and leaves its weight within the new capacity: the trees
/// sharing it keep their metadata through a memory squeeze.
#[test]
fn a_shrink_keeps_index_blocks_over_data_blocks() {
    use crate::table::block::BlockType;

    let cache = Cache::with_capacity_bytes(16 << 20);
    let id = crate::table::GlobalTableId::from((0, 7));
    let at = |n: u64| crate::table::BlockOffset(n * 4_096);
    // 4 MiB of data blocks and 256 KiB of index blocks.
    for n in 0..4_096 {
        cache.insert_block(id, at(n), kib_block(BlockType::Data));
    }
    for n in 4_096..4_352 {
        cache.insert_block(id, at(n), kib_block(BlockType::Index));
    }

    cache.set_capacity(1 << 20);
    assert_eq!(cache.capacity(), 1 << 20);
    assert!(cache.size() <= 1 << 20, "{} bytes left", cache.size());
    let index_kept = (4_096..4_352)
        .filter(|&n| cache.has_block(id, at(n)))
        .count();
    let data_kept = (0..4_096).filter(|&n| cache.has_block(id, at(n))).count();
    assert_eq!(index_kept, 256, "an index block was evicted");
    assert!(data_kept < 4_096 / 4, "{data_kept} data blocks kept");
}

/// Resizes racing cold loads of the same blocks leave no load ticket behind
/// and hand no reader a block other than the one it asked for.
#[cfg(feature = "std")]
#[test]
fn resizes_racing_cold_loads_strand_no_ticket() {
    use super::{BlockClaim, LoadIdentity};
    use crate::table::block::BlockType;
    use std::sync::Arc;

    let cache = Arc::new(
        Cache::with_capacity_bytes(256 << 10)
            .with_load_coalescing_after(core::time::Duration::ZERO),
    );
    let identity = LoadIdentity::Block {
        block_type: BlockType::Data,
        size: 1_024,
        compression: crate::CompressionType::None,
        encrypted: false,
    };
    let readers: Vec<_> = (0..6u64)
        .map(|t| {
            let cache = Arc::clone(&cache);
            std::thread::spawn(move || {
                for i in 0..4_000u64 {
                    // The table id names the block, so a reader checks it got
                    // the one it asked for.
                    let n = (i * 31 + t) % 512;
                    let tag = u8::try_from(n % 251).expect("below 251");
                    let id = crate::table::GlobalTableId::from((0, n));
                    let offset = crate::table::BlockOffset(0);
                    let block = match cache.get_block(id, offset) {
                        Some(block) => block,
                        None => match cache.claim_block(id, offset, identity) {
                            BlockClaim::Lead(lead) => {
                                let mut block = kib_block(BlockType::Data);
                                block.data = crate::Slice::from(vec![tag; 1_024]);
                                cache.insert_block(id, offset, block.clone());
                                lead.publish(&block);
                                block
                            }
                            BlockClaim::Shared(block) => block,
                            BlockClaim::Alone => continue,
                        },
                    };
                    assert_eq!(block.data.first(), Some(&tag), "a torn block");
                }
            })
        })
        .collect();
    let resizer = {
        let cache = Arc::clone(&cache);
        std::thread::spawn(move || {
            for i in 0..400u64 {
                cache.set_capacity((32 << 10) + (i % 8) * (64 << 10));
            }
        })
    };
    resizer.join().expect("resizer panicked");
    for reader in readers {
        reader.join().expect("reader panicked");
    }
    assert_eq!(cache.loads_in_flight(), 0, "a load ticket was stranded");
    assert_eq!(cache.load_waiters(), 0);
    assert!(cache.size() <= cache.capacity());
}

/// A tree whose cache was too small to simulate samples no read. Growing the
/// cache has it sample again, so its row share is once more its own choice.
#[test]
fn a_grown_cache_has_its_trees_sample_again() {
    let cache = Cache::with_capacity_bytes(64 << 10);
    let gate = cache.row_gate(7);
    let block = crate::row_gate::BlockSeen {
        offset: 0,
        weight: 4_096,
    };
    gate.observe(
        cache.capacity(),
        1,
        1 << 40,
        300,
        block,
        0,
        true,
        gate.resizes(),
    );
    let sampled = |gate: &crate::row_gate::RowGate| (0..4_096_u64).any(|n| gate.samples(n << 40));
    assert!(!sampled(&gate), "self-check: too small to simulate");

    cache.set_capacity(64 << 20);
    assert!(sampled(&gate));
}

/// A peek finds the block a get would, and nothing where none is cached.
#[cfg(feature = "columnar")]
#[test]
fn a_peek_returns_the_cached_block() {
    use crate::table::block::BlockType;

    let cache = Cache::with_capacity_bytes(1 << 20);
    let id = crate::table::GlobalTableId::from((0, 7));
    let at = crate::table::BlockOffset(4_096);
    cache.insert_block(id, at, kib_block(BlockType::Data));
    let peeked = cache.peek_block(id, at).expect("the block is cached");
    assert_eq!(peeked.header.block_type, BlockType::Data);
    assert_eq!(peeked.data.len(), 1_024);
    assert!(
        cache
            .peek_block(id, crate::table::BlockOffset(8_192))
            .is_none()
    );
}

/// An entry under a block key that is not a block breaks the cache's own
/// invariant, the key's tag naming what it holds: a held read of it stops
/// instead of reading other bytes as a block.
#[test]
#[should_panic(expected = "invalid cache item")]
fn a_held_block_over_an_entry_of_another_kind_stops() {
    let cache = Cache::with_capacity_bytes(1 << 20);
    let id = crate::table::GlobalTableId::from((0, 7));
    cache.data.insert(
        (super::TAG_BLOCK, id.tree_id(), id.table_id(), 0).into(),
        super::Item::BlobRecord(crate::Slice::from(&b"value"[..])),
    );
    let held = cache
        .held_block(id, crate::table::BlockOffset(0), false)
        .expect("an entry under the key");
    std::hint::black_box(held.data.len());
}

/// As for a held block: an entry under a packed value's key that is not a
/// record stops the read.
#[test]
#[should_panic(expected = "invalid cache item")]
fn a_record_read_over_an_entry_of_another_kind_stops() {
    let cache = Cache::with_capacity_bytes(1 << 20);
    let at = super::BlobFrameAt {
        blob_file_id: 7,
        frame: 40,
    };
    cache.data.insert(
        super::blob_record_key(0, at, 1),
        super::Item::Block(
            kib_block(crate::table::block::BlockType::Data),
            crate::table::block::TrailerLayout::unparsed(),
        ),
    );
    std::hint::black_box(cache.get_blob_record(0, at, 1));
}
