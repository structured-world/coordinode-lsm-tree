// A chunked value the cache holds is handed out whole, as a view of one entry,
// however it came to be cached; ranges of it read and cache their own chunks.

use lsm_tree::{
    AbstractTree, AnyTree, BlobTree, Cache, CompressionType, Config, KvSeparationOptions, SeqNo,
    SequenceNumberCounter, config::BlobCacheFill, get_tmp_folder,
};
use std::sync::Arc;

const CHUNK: usize = 256 * 1_024;

/// `len` bytes of an xorshift stream seeded by `seed`, which no codec shrinks.
fn random(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

/// `len` bytes every codec shrinks.
fn compressible(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 7) as u8).collect()
}

/// Every codec compiled in, no compression first.
fn codecs() -> Vec<CompressionType> {
    vec![
        CompressionType::None,
        #[cfg(feature = "lz4")]
        CompressionType::Lz4,
        #[cfg(feature = "zstd")]
        CompressionType::Zstd(3),
    ]
}

/// A tree caching its separated values in `cache`, chunks of the default size.
fn open(
    path: &std::path::Path,
    compression: CompressionType,
    cache: &Arc<Cache>,
) -> lsm_tree::Result<BlobTree> {
    let AnyTree::Blob(tree) = Config::new(
        path,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        KvSeparationOptions::default()
            .separation_threshold(1_024)
            .file_dictionary(0),
    ))
    .blob_compression(compression)
    .blob_cache_fill(BlobCacheFill::Always)
    .use_cache(Arc::clone(cache))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    Ok(tree)
}

fn cache_of(bytes: u64) -> Arc<Cache> {
    Arc::new(Cache::with_capacity_bytes(bytes).with_row_cache(false))
}

/// A tree holding `value` under `large`, flushed, its cache empty of it.
fn tree_with(
    path: &std::path::Path,
    compression: CompressionType,
    cache: &Arc<Cache>,
    value: &[u8],
) -> lsm_tree::Result<BlobTree> {
    let tree = open(path, compression, cache)?;
    tree.insert("large", value, 0);
    tree.flush_active_memtable(0)?;
    Ok(tree)
}

/// Every read of a cached chunked value hands out the same bytes in memory,
/// under every codec: nothing is allocated or copied for a hit.
#[test]
fn a_cached_chunked_value_is_handed_out_as_a_view() -> lsm_tree::Result<()> {
    for compression in codecs() {
        // Both kinds of chunk in one value, the last one short.
        let mut value = compressible(3 * CHUNK);
        value.extend(random(1, CHUNK + 1_000));
        let folder = get_tmp_folder();
        let tree = tree_with(folder.path(), compression, &cache_of(64 << 20), &value)?;

        let first = tree.get("large", SeqNo::MAX)?.expect("present");
        assert_eq!(&*first, &*value, "{compression:?}");
        for _ in 0..3 {
            let again = tree.get("large", SeqNo::MAX)?.expect("present");
            assert_eq!(
                again.as_ptr(),
                first.as_ptr(),
                "{compression:?}: a cached value was built again"
            );
            assert_eq!(again.len(), value.len());
        }
    }
    Ok(())
}

/// The first read of a chunked value the cache does not hold asks the
/// filesystem once, for head and chunks together, as an uncached read does.
#[cfg(feature = "metrics")]
#[test]
fn a_chunked_value_read_into_the_cache_is_one_request() -> lsm_tree::Result<()> {
    for compression in codecs() {
        let value = random(2, 5 * CHUNK);
        let folder = get_tmp_folder();
        let tree = tree_with(folder.path(), compression, &cache_of(64 << 20), &value)?;
        assert_eq!(tree.get("large", SeqNo::MAX)?.as_deref(), Some(&*value));
        assert_eq!(tree.metrics().blob_read_count(), 1, "{compression:?}");
    }
    Ok(())
}

/// A range of a value cached whole is a view of it: no read, no copy, across
/// chunks too.
#[test]
fn a_range_of_a_value_cached_whole_is_a_view_of_it() -> lsm_tree::Result<()> {
    let value = random(3, 4 * CHUNK);
    let folder = get_tmp_folder();
    let tree = tree_with(
        folder.path(),
        CompressionType::None,
        &cache_of(64 << 20),
        &value,
    )?;
    let whole = tree.get("large", SeqNo::MAX)?.expect("present");
    let (from, to) = (CHUNK - 10, 2 * CHUNK + 10);
    let part = tree
        .get_range("large", from as u64..to as u64, SeqNo::MAX)?
        .expect("present");
    assert_eq!(&*part, &value[from..to]);
    assert_eq!(part.as_ptr(), whole[from..].as_ptr());
    let past = tree.get_range("large", 0..value.len() as u64 + 1, SeqNo::MAX);
    assert!(
        matches!(past, Err(lsm_tree::Error::ValueRange { .. })),
        "{past:?}"
    );
    Ok(())
}

/// A whole read after ranges reads only the chunks they left out, and the
/// cache then holds the value once, not beside its chunks.
#[cfg(feature = "metrics")]
#[test]
fn a_whole_read_after_ranges_reads_the_other_chunks_and_holds_the_value_once()
-> lsm_tree::Result<()> {
    for compression in codecs() {
        let value = random(4, 6 * CHUNK);
        let folder = get_tmp_folder();
        let cache = cache_of(64 << 20);
        let tree = tree_with(folder.path(), compression, &cache, &value)?;
        // The second and the fourth chunk.
        for at in [CHUNK + 5, 3 * CHUNK + 5] {
            let part = tree
                .get_range("large", at as u64..at as u64 + 10, SeqNo::MAX)?
                .expect("present");
            assert_eq!(&*part, &value[at..at + 10]);
        }
        let m = tree.metrics();
        let before = m.blob_bytes_read();
        let whole = tree.get("large", SeqNo::MAX)?.expect("present");
        assert_eq!(&*whole, &*value, "{compression:?}");
        assert_eq!(
            m.blob_bytes_read() - before,
            4 * CHUNK as u64,
            "{compression:?}: only the four chunks not cached are read"
        );
        let held = cache.size();
        assert!(
            (value.len() as u64..value.len() as u64 + CHUNK as u64).contains(&held),
            "{compression:?}: {held} bytes cached for a value of {}",
            value.len()
        );
        let (reads, copied) = (m.blob_read_count(), m.bytes_copied());
        let again = tree.get("large", SeqNo::MAX)?.expect("present");
        assert_eq!(again.as_ptr(), whole.as_ptr(), "{compression:?}");
        assert_eq!((m.blob_read_count(), m.bytes_copied()), (reads, copied));
    }
    Ok(())
}

/// A whole read whose value finds no room among values read time and again
/// leaves the chunks ranges have cached: the next range is still served from
/// them. Told over sets that leave more and less room.
#[cfg(feature = "metrics")]
#[test]
fn a_whole_value_the_cache_refuses_leaves_its_chunks_cached() -> lsm_tree::Result<()> {
    let mut told = 0;
    for hot in 5..=9_u64 {
        let folder = get_tmp_folder();
        let cache = cache_of(16 << 20);
        let tree = open(folder.path(), CompressionType::None, &cache)?;
        let value = random(100, 6 * CHUNK);
        tree.insert("large", &*value, 0);
        for i in 0..hot {
            tree.insert(i.to_be_bytes(), random(i + 1, 6 * CHUNK), 0);
        }
        tree.flush_active_memtable(0)?;
        for _ in 0..8 {
            for i in 0..hot {
                tree.get(i.to_be_bytes(), SeqNo::MAX)?.expect("present");
            }
        }
        let range = 10..CHUNK as u64 + 10;
        let m = tree.metrics();
        let cached = |tree: &BlobTree| -> lsm_tree::Result<bool> {
            let before = m.blob_bytes_read();
            let part = tree.get_range("large", range.clone(), SeqNo::MAX)?;
            assert_eq!(part.as_deref(), Some(&value[10..CHUNK + 10]));
            // The value's head may be read again, a hundred bytes.
            Ok(m.blob_bytes_read() - before < CHUNK as u64)
        };
        // Refused at first in a full cache, chunks missed again are kept.
        let mut held = false;
        for _ in 0..4 {
            held = held || cached(&tree)?;
        }
        if !held {
            continue;
        }
        let whole = tree.get("large", SeqNo::MAX)?.expect("present");
        assert_eq!(&*whole, &*value);
        assert!(
            cached(&tree)?,
            "{hot} values: chunks were given up for a value that was not kept"
        );
        // Kept, the value would be handed out from the same memory again.
        let again = tree.get("large", SeqNo::MAX)?.expect("present");
        told += usize::from(again.as_ptr() != whole.as_ptr());
    }
    assert!(told > 0, "no set refused a value whose chunks were cached");
    Ok(())
}

/// Ranges that cached every chunk of a value leave a whole read nothing to
/// ask the filesystem for.
#[cfg(feature = "metrics")]
#[test]
fn a_whole_read_of_chunks_all_cached_reads_no_file() -> lsm_tree::Result<()> {
    let value = random(5, 3 * CHUNK + 77);
    let folder = get_tmp_folder();
    let tree = tree_with(
        folder.path(),
        CompressionType::None,
        &cache_of(64 << 20),
        &value,
    )?;
    tree.get_range("large", 10..value.len() as u64 - 10, SeqNo::MAX)?
        .expect("present");
    let reads = tree.metrics().blob_read_count();
    assert_eq!(tree.get("large", SeqNo::MAX)?.as_deref(), Some(&*value));
    assert_eq!(tree.metrics().blob_read_count(), reads);
    Ok(())
}

/// A value heavier than the cache keeps an entry of is cached by its chunks,
/// one its codec shrank below that on disk too: it reads back as written and
/// the next read is served from them.
#[cfg(feature = "metrics")]
#[test]
fn a_value_too_heavy_for_one_entry_is_served_from_its_chunks() -> lsm_tree::Result<()> {
    for compression in codecs() {
        for value in [random(6, 10 * CHUNK), compressible(10 * CHUNK)] {
            let folder = get_tmp_folder();
            // Half of it, the most an entry may weigh, is under the value.
            let cache = cache_of(4 << 20);
            let tree = tree_with(folder.path(), compression, &cache, &value)?;
            // The first read may cache the head alone, and learn from it that
            // the value is too heavy.
            for _ in 0..2 {
                assert_eq!(tree.get("large", SeqNo::MAX)?.as_deref(), Some(&*value));
            }
            let m = tree.metrics();
            let decoded = m.bytes_decoded();
            assert_eq!(tree.get("large", SeqNo::MAX)?.as_deref(), Some(&*value));
            assert!(
                m.bytes_decoded() - decoded < value.len() as u64,
                "{compression:?}: no chunk was served from the cache"
            );
            assert!(cache.size() <= cache.capacity());
        }
    }
    Ok(())
}

/// A value its codec shrank below the most an entry may weigh, and which
/// decodes to more, is read from the file once: the read that finds it too
/// heavy caches the chunks it holds already, and the next one is served them.
#[cfg(all(feature = "metrics", any(feature = "lz4", feature = "zstd")))]
#[test]
fn a_value_found_too_heavy_once_read_is_not_read_again() -> lsm_tree::Result<()> {
    for compression in codecs() {
        if compression == CompressionType::None {
            continue;
        }
        let value = compressible(10 * CHUNK);
        let folder = get_tmp_folder();
        // Half of it, the most an entry may weigh, is under the value.
        let cache = cache_of(4 << 20);
        let tree = tree_with(folder.path(), compression, &cache, &value)?;
        let m = tree.metrics();
        assert_eq!(tree.get("large", SeqNo::MAX)?.as_deref(), Some(&*value));
        assert_eq!(m.blob_read_count(), 1, "{compression:?}");
        let decoded = m.bytes_decoded();
        assert_eq!(tree.get("large", SeqNo::MAX)?.as_deref(), Some(&*value));
        // Not all of them: their shards may not have room for every chunk.
        assert!(
            m.bytes_decoded() - decoded < value.len() as u64,
            "{compression:?}: no chunk was served from the cache"
        );
    }
    Ok(())
}

/// A value that fits an entry together with the table of chunks it keeps in
/// memory is cached whole by its first read; one that fits only without the
/// table is not, the entry would hold more than it may weigh.
#[test]
fn a_value_that_just_fits_an_entry_is_cached_whole_at_once() -> lsm_tree::Result<()> {
    // The most an entry may weigh is half of the cache. The table of eight
    // chunks and the entry beside it take between 100 and 300 bytes.
    for (short_by, whole) in [(300, true), (100, false)] {
        let value = random(9, 8 * CHUNK - short_by);
        let folder = get_tmp_folder();
        let cache = cache_of(16 * CHUNK as u64);
        let tree = tree_with(folder.path(), CompressionType::None, &cache, &value)?;
        let first = tree.get("large", SeqNo::MAX)?.expect("present");
        assert_eq!(&*first, &*value);
        let again = tree.get("large", SeqNo::MAX)?.expect("present");
        assert_eq!(&*again, &*value);
        assert_eq!(again.as_ptr() == first.as_ptr(), whole, "{short_by}");
    }
    Ok(())
}

/// A multi-get that caches what it reads caches chunked values whole: the next
/// multi-get and the next read hand out the same bytes in memory.
#[test]
fn a_multi_get_caches_chunked_values_whole() -> lsm_tree::Result<()> {
    for compression in codecs() {
        let folder = get_tmp_folder();
        let tree = open(folder.path(), compression, &cache_of(64 << 20))?;
        let keys = ["a", "b", "c", "d"];
        let value = |i: usize| {
            if i.is_multiple_of(2) {
                random(i as u64 + 1, 2 * CHUNK + i)
            } else {
                compressible(2 * CHUNK + i)
            }
        };
        for (i, key) in keys.iter().enumerate() {
            tree.insert(*key, value(i), 0);
        }
        tree.flush_active_memtable(0)?;

        let first = tree.multi_get(keys, SeqNo::MAX)?;
        let second = tree.multi_get(keys, SeqNo::MAX)?;
        for (i, key) in keys.iter().enumerate() {
            let first = first[i].as_ref().expect("present");
            assert_eq!(&**first, &*value(i), "{compression:?} {key}");
            let second = second[i].as_ref().expect("present");
            assert_eq!(second.as_ptr(), first.as_ptr(), "{compression:?} {key}");
            let alone = tree.get(key, SeqNo::MAX)?.expect("present");
            assert_eq!(alone.as_ptr(), first.as_ptr(), "{compression:?} {key}");
        }
    }
    Ok(())
}

/// A value with a damaged chunk is never cached: every read of it fails, and
/// the ranges outside the chunk still read.
#[test]
fn a_damaged_chunk_leaves_the_value_uncached() -> lsm_tree::Result<()> {
    let value = random(8, 8 * CHUNK);
    let folder = get_tmp_folder();
    let tree = tree_with(
        folder.path(),
        CompressionType::None,
        &cache_of(64 << 20),
        &value,
    )?;
    let version = tree.current_version();
    let file = version.blob_files.iter().next().expect("one blob file");
    let mut bytes = std::fs::read(file.path())?;
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xFF;
    std::fs::write(file.path(), &bytes)?;

    // Read at once, then again out of a head a range has cached.
    for _ in 0..2 {
        let got = tree.get("large", SeqNo::MAX);
        assert!(
            matches!(got, Err(lsm_tree::Error::ChecksumMismatch { .. })),
            "{got:?}"
        );
        let part = tree
            .get_range("large", 0..1_000, SeqNo::MAX)?
            .expect("present");
        assert_eq!(&*part, &value[..1_000]);
    }
    Ok(())
}
