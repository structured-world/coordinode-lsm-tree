use super::*;
use crate::coding::Encode;
use crate::vlog::ValueHandle;
use test_log::test;

/// A blob tree of `keys` keys with 4 KiB values, every one in a frame of its
/// own in a blob file, over a cache of its own, and reading with `fill`. Frames
/// of their own are what the fill governs: a block a point read decodes is
/// cached whatever it says.
fn blob_tree_with_cache(
    folder: &tempfile::TempDir,
    keys: u32,
    fill: crate::config::BlobCacheFill,
) -> crate::Result<(BlobTree, Arc<crate::Cache>)> {
    use crate::AbstractTree;

    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024 * 1_024));
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .use_cache(Arc::clone(&cache))
    .with_kv_separation(Some(crate::KvSeparationOptions::default().block_size(0)))
    .blob_cache_fill(fill)
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    for i in 0..keys {
        tree.insert(format!("k{i:04}"), vec![b'v'; 4 * 1_024], u64::from(i));
    }
    tree.flush_active_memtable(0)?;
    Ok((tree, cache))
}

/// Whether every data block of the tree's tables is in `cache`.
fn every_data_block_cached(tree: &BlobTree, cache: &crate::Cache) -> crate::Result<bool> {
    for table in tree.index.current_version().iter_tables() {
        for handle in table.data_block_handles() {
            if !cache.has_block(table.global_id(), handle?.as_ref().offset()) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Reads every one of `keys` keys by point read, then all of them by scan.
fn read_everything(tree: &BlobTree, keys: u32) -> crate::Result<()> {
    use crate::AbstractTree;

    for i in 0..keys {
        assert_eq!(
            tree.get(format!("k{i:04}"), crate::SeqNo::MAX)?
                .map(|v| v.len()),
            Some(4 * 1_024)
        );
    }
    for item in tree.iter(crate::SeqNo::MAX, None) {
        assert_eq!(item.into_inner()?.1.len(), 4 * 1_024);
    }
    Ok(())
}

/// A tree set never to cache what it reads from blob files reads every value
/// as it did, puts none of them in the cache, and leaves the table blocks
/// cached before the reads where they were; the default caches them all.
#[test]
fn blob_reads_never_cached_leave_the_cache_as_it_was() -> crate::Result<()> {
    const KEYS: u32 = 64;

    let folder = crate::get_tmp_folder();
    let (tree, cache) = blob_tree_with_cache(&folder, KEYS, crate::config::BlobCacheFill::Never)?;
    // The first pass brings the table blocks in; the blobs stay out.
    read_everything(&tree, KEYS)?;
    assert!(every_data_block_cached(&tree, &cache)?);
    let warm = cache.size();
    read_everything(&tree, KEYS)?;
    assert_eq!(
        cache.size(),
        warm,
        "no value read from a blob file was cached"
    );
    assert!(
        every_data_block_cached(&tree, &cache)?,
        "the table blocks cached before stay"
    );

    let folder = crate::get_tmp_folder();
    let (tree, cached) = blob_tree_with_cache(&folder, KEYS, crate::config::BlobCacheFill::Always)?;
    read_everything(&tree, KEYS)?;
    assert!(
        cached.size() >= warm + u64::from(KEYS) * 4 * 1_024,
        "the default caches every value it reads: {} against {warm}",
        cached.size()
    );
    Ok(())
}

/// A lookup reads a file of large values through the descriptor advised
/// random access; a forward scan, once it is reading its values, reads the
/// same file through a descriptor of its own, which the kernel reads ahead of.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_scan_of_large_values_reads_through_a_descriptor_of_its_own() -> crate::Result<()> {
    use crate::{AbstractTree, Guard as _, file_accessor::ReadAhead};

    const KEYS: u32 = 4;
    const LEN: usize = 512 * 1_024;

    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(crate::KvSeparationOptions::default()))
    .blob_compression(crate::CompressionType::None)
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    for i in 0..KEYS {
        tree.insert(format!("k{i:04}"), vec![b'v'; LEN], u64::from(i));
    }
    tree.flush_active_memtable(0)?;

    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("a blob file");
    assert_eq!(blob_file.0.meta.read_ahead(), ReadAhead::Off);
    let id = crate::GlobalTableId::from((tree.id(), blob_file.id()));
    let descriptors = tree
        .index
        .config
        .descriptor_table
        .as_ref()
        .expect("the default config has a descriptor table");

    assert_eq!(
        tree.get("k0000", crate::SeqNo::MAX)?.map(|v| v.len()),
        Some(LEN)
    );
    assert!(
        descriptors
            .access_for_blob_file(&id, ReadAhead::Off)
            .is_some(),
        "a lookup reads through the advised descriptor"
    );
    assert!(
        descriptors
            .access_for_blob_file(&id, ReadAhead::Kernel)
            .is_none(),
        "and opens no other"
    );

    for item in tree.iter(crate::SeqNo::MAX, None) {
        assert_eq!(item.into_inner()?.1.len(), LEN);
    }
    assert!(
        descriptors
            .access_for_blob_file(&id, ReadAhead::Kernel)
            .is_some(),
        "the scan read its values through a descriptor of its own"
    );
    Ok(())
}

/// A tree whose device and scheduler reward it reads a cold large value and
/// returns it as written, stored as it is and compressed: one under 4 MiB in
/// parts it does not divide into evenly, and one of 4 MiB in order. Where the file system keeps
/// no page cache to drop (a memory file system) the value is read whole,
/// which returns the same bytes.
#[cfg(target_os = "linux")]
#[test]
fn a_cold_large_value_read_in_parts_comes_back_as_written() -> crate::Result<()> {
    use crate::{AbstractTree, fs::FsFile as _};

    let compressions = [
        crate::CompressionType::None,
        #[cfg(feature = "lz4")]
        crate::CompressionType::Lz4,
    ];
    for compression in compressions {
        let folder = crate::get_tmp_folder();
        let crate::AnyTree::Blob(tree) = crate::Config::new(
            folder.path(),
            crate::SequenceNumberCounter::default(),
            crate::SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(crate::KvSeparationOptions::default()))
        .blob_compression(compression)
        .open()?
        else {
            panic!("a tree with kv separation opens as a blob tree");
        };
        // Bytes no codec shrinks, so both values stay large on disk.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut value = |len: usize| -> Vec<u8> {
            (0..len)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()[0]
                })
                .collect()
        };
        let (even, odd) = (value(4 << 20), value((3 << 20) + 4_099));
        tree.insert("even", &even, 0);
        tree.insert("odd", &odd, 1);
        tree.flush_active_memtable(0)?;
        tree.index.runtime_config.set_io_strategy(
            crate::io_policy::IoStrategy::for_scheduler(true).on_device(Some(false)),
        );

        let drop_pages = || -> crate::Result<()> {
            for blob_file in tree.current_version().blob_files.iter() {
                let file = std::fs::File::open(&blob_file.0.path)?;
                file.sync_all()?;
                file.hint(crate::fs::FileHint::WriteOnce)?;
            }
            Ok(())
        };
        drop_pages()?;
        let batch = tree.multi_get(["odd", "none", "even"], crate::SeqNo::MAX)?;
        let batch: Vec<Option<&[u8]>> = batch.iter().map(Option::as_deref).collect();
        assert_eq!(
            batch,
            [Some(&odd[..]), None, Some(&even[..])],
            "{compression:?}"
        );
        drop_pages()?;
        assert_eq!(
            tree.get("even", crate::SeqNo::MAX)?.as_deref(),
            Some(&even[..]),
            "{compression:?}"
        );
        assert_eq!(
            tree.get("odd", crate::SeqNo::MAX)?.as_deref(),
            Some(&odd[..]),
            "{compression:?}"
        );
    }
    Ok(())
}

/// A lookup reads a cold value of 4 MiB or more through its own random-access
/// descriptor on any device, and never opens the blob file's descriptor on
/// the kernel's readahead: a point read takes its own bytes, as `RocksDB`
/// reads. Guards the p99 of cold lookups against readahead past the value.
#[cfg(target_os = "linux")]
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_cold_large_value_is_read_through_the_lookup_descriptor() -> crate::Result<()> {
    use crate::{AbstractTree, file_accessor::ReadAhead, fs::FsFile as _};

    // On the disk under the build's own folder: a memory file system keeps
    // the pages a drop asks to free, and no read is cold.
    let folder = crate::table::tests::build_disk_folder()?;
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(crate::KvSeparationOptions::default()))
    .blob_compression(crate::CompressionType::None)
    .blob_cache_fill(crate::config::BlobCacheFill::Never)
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let value: Vec<u8> = (0..4 << 20)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect();
    tree.insert("large", &value, 0);
    tree.flush_active_memtable(0)?;

    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("a blob file");
    let id = crate::GlobalTableId::from((tree.id(), blob_file.id()));
    let descriptors = tree
        .index
        .config
        .descriptor_table
        .as_ref()
        .expect("the default config has a descriptor table");
    let file = std::fs::File::open(&blob_file.0.path)?;
    file.sync_all()?;
    if !crate::table::tests::evicts(&file)? {
        return Ok(());
    }

    // Whether a cold lookup under `strategy` opened the file's descriptor on
    // the kernel's readahead.
    let read_cold = |strategy: crate::io_policy::IoStrategy| -> crate::Result<bool> {
        tree.index.runtime_config.set_io_strategy(strategy);
        descriptors.remove_for_blob_file(&id);
        file.hint(crate::fs::FileHint::WriteOnce)?;
        assert!(
            crate::file::is_cold(&file, 0),
            "the case under test: the value is out of the page cache"
        );
        assert_eq!(
            tree.get("large", crate::SeqNo::MAX)?.as_deref(),
            Some(&value[..]),
            "the value read"
        );
        Ok(descriptors
            .access_for_blob_file(&id, ReadAhead::Kernel)
            .is_some())
    };

    for rotates in [Some(true), Some(false), None] {
        let strategy = crate::io_policy::IoStrategy::for_scheduler(false).on_device(rotates);
        assert!(
            !read_cold(strategy)?,
            "no readahead descriptor, device rotates: {rotates:?}"
        );
    }
    Ok(())
}

/// A lookup reads a file of small values through the descriptor advised
/// random access too, as one of large values: left on the kernel's policy, a
/// cold lookup of a small value waited for the readahead window around it, at
/// up to 1.15 of `RocksDB`'s time at p99.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_lookup_of_small_values_reads_with_readahead_off() -> crate::Result<()> {
    use crate::{AbstractTree, file_accessor::ReadAhead};

    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(1),
    ))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    for key in 0..64u32 {
        tree.insert(key.to_be_bytes(), vec![b'v'; 1_024], u64::from(key));
    }
    tree.flush_active_memtable(0)?;

    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("a blob file");
    assert_eq!(blob_file.0.meta.read_ahead(), ReadAhead::Kernel);
    let id = crate::GlobalTableId::from((tree.id(), blob_file.id()));
    let descriptors = tree
        .index
        .config
        .descriptor_table
        .as_ref()
        .expect("the default config has a descriptor table");
    assert!(tree.get(7u32.to_be_bytes(), crate::SeqNo::MAX)?.is_some());
    assert!(
        descriptors
            .access_for_blob_file(&id, ReadAhead::Off)
            .is_some(),
        "a lookup reads through the descriptor advised random access"
    );
    Ok(())
}

/// A batched lookup of small values opens the blob file as a single lookup
/// does, advised random access in the lookups' slot, not on the kernel's
/// readahead in the scans' slot: it reads the values it was asked for and
/// nothing past them.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_batched_lookup_of_small_values_reads_with_readahead_off() -> crate::Result<()> {
    use crate::{AbstractTree, file_accessor::ReadAhead};

    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .use_cache(alloc::sync::Arc::new(crate::Cache::with_capacity_bytes(0)))
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(1),
    ))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    for key in 0..64u32 {
        tree.insert(key.to_be_bytes(), vec![b'v'; 1_024], u64::from(key));
    }
    tree.flush_active_memtable(0)?;

    let version = tree.current_version();
    let blob_file = version.blob_files.iter().next().expect("a blob file");
    assert_eq!(
        blob_file.0.meta.read_ahead(),
        ReadAhead::Kernel,
        "the case under test: small values"
    );
    let id = crate::GlobalTableId::from((tree.id(), blob_file.id()));
    let descriptors = tree
        .index
        .config
        .descriptor_table
        .as_ref()
        .expect("the default config has a descriptor table");
    descriptors.remove_for_blob_file(&id);

    let keys = [3u32, 7, 40].map(u32::to_be_bytes);
    let got = tree.multi_get(keys, crate::SeqNo::MAX)?;
    assert!(got.iter().all(Option::is_some), "every value found");
    assert!(
        descriptors
            .access_for_blob_file(&id, ReadAhead::Off)
            .is_some(),
        "the batch read through the descriptor advised random access"
    );
    assert!(
        descriptors
            .access_for_blob_file(&id, ReadAhead::Kernel)
            .is_none(),
        "the batch opened no descriptor on the kernel's readahead"
    );
    Ok(())
}

/// Without a descriptor cache a blob file's one pinned descriptor serves its
/// lookups, so it is advised random access whatever the size of its values,
/// when the flush writes it and again when the tree reopens: left on the
/// kernel's policy, a lookup of a small value read ahead past it.
#[test]
fn a_pinned_blob_file_of_small_values_is_advised_random_access() -> crate::Result<()> {
    use crate::{AbstractTree, file_accessor::ReadAhead, fs::FileHint};

    let folder = crate::get_tmp_folder();
    let injector = alloc::sync::Arc::new(crate::fs::FaultInjector::new());
    let open = || {
        crate::Config::new(
            folder.path(),
            crate::SequenceNumberCounter::default(),
            crate::SequenceNumberCounter::default(),
        )
        .with_fs(crate::fs::FaultFs::with_injector(
            crate::fs::StdFs,
            alloc::sync::Arc::clone(&injector),
        ))
        .use_descriptor_table(None)
        .with_kv_separation(Some(
            crate::KvSeparationOptions::default().separation_threshold(1),
        ))
        .open()
    };
    let crate::AnyTree::Blob(tree) = open()? else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    for key in 0..64u32 {
        tree.insert(key.to_be_bytes(), vec![b'v'; 1_024], u64::from(key));
    }
    tree.flush_active_memtable(0)?;
    let version = tree.current_version();
    let Some(blob_file) = version.blob_files.iter().next() else {
        panic!("the flush wrote a blob file");
    };
    assert_eq!(
        blob_file.0.meta.read_ahead(),
        ReadAhead::Kernel,
        "the case under test: small values"
    );
    let path = blob_file.0.path.to_string_lossy().into_owned();
    drop(version);
    assert!(
        injector.hints_for(&path).contains(&FileHint::Random),
        "the descriptor pinned by the flush of {path}"
    );
    drop(tree);

    injector.clear();
    let crate::AnyTree::Blob(tree) = open()? else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    assert!(
        injector.hints_for(&path).contains(&FileHint::Random),
        "the descriptor pinned by the reopen of {path}"
    );
    assert!(tree.get(7u32.to_be_bytes(), crate::SeqNo::MAX)?.is_some());
    Ok(())
}

/// The policy changes on a live tree: values read after it is set never to
/// cache stay out, and values read after it is set back go in.
#[test]
fn blob_cache_fill_flips_on_a_live_tree() -> crate::Result<()> {
    const KEYS: u32 = 32;

    let folder = crate::get_tmp_folder();
    let (tree, cache) = blob_tree_with_cache(&folder, KEYS, crate::config::BlobCacheFill::Always)?;
    tree.update_runtime_config(|c| c.blob_cache_fill = crate::config::BlobCacheFill::Never)?;
    read_everything(&tree, KEYS)?;
    let warm = cache.size();
    read_everything(&tree, KEYS)?;
    assert_eq!(cache.size(), warm, "nothing cached while set never to");

    tree.update_runtime_config(|c| c.blob_cache_fill = crate::config::BlobCacheFill::Always)?;
    read_everything(&tree, KEYS)?;
    assert!(
        cache.size() >= warm + u64::from(KEYS) * 4 * 1_024,
        "cached again once set back: {} against {warm}",
        cache.size()
    );
    Ok(())
}

/// By default a scan caches no value it reads from blob files, yet still
/// reads them ahead, into a store of its own: the values come back as
/// written, in far fewer reads than values, and the cache holds none of them.
#[cfg(feature = "metrics")]
#[test]
fn a_scan_not_caching_reads_ahead_into_its_own_store() -> crate::Result<()> {
    use crate::{AbstractTree, Guard as _};

    const KEYS: u32 = 256;

    let folder = crate::get_tmp_folder();
    let cache = Arc::new(crate::Cache::with_capacity_bytes(64 * 1_024 * 1_024));
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .use_cache(Arc::clone(&cache))
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(1),
    ))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    assert_eq!(
        tree.index.runtime_config.load().blob_cache_fill,
        crate::config::BlobCacheFill::Never,
        "values are not cached by default"
    );
    let value = |i: u32| format!("value-{i:06}-{}", "x".repeat(400)).into_bytes();
    for i in 0..KEYS {
        tree.insert(format!("k{i:04}"), value(i), u64::from(i));
    }
    tree.flush_active_memtable(0)?;

    let scan = |tree: &BlobTree| -> crate::Result<()> {
        for (i, item) in (0..KEYS).zip(tree.iter(crate::SeqNo::MAX, None)) {
            assert_eq!(&*item.into_inner()?.1, value(i).as_slice());
        }
        Ok(())
    };
    scan(&tree)?;
    let warm = cache.size();
    let reads = tree.metrics().blob_read_count();
    scan(&tree)?;
    assert_eq!(cache.size(), warm, "the scan cached no value");
    let second = tree.metrics().blob_read_count() - reads;
    assert!(
        second * 8 < KEYS as usize,
        "{second} reads for {KEYS} values: the read-ahead coalesced them"
    );
    assert!(tree.metrics().blob_bytes_prefetched() > 0);
    Ok(())
}

/// A read set not to cache what it reads asks the cache for no value with
/// frames of its own: such a value is the page cache's to keep, so one cached
/// while the tree cached them is read from its file all the same, by a point
/// read, each its own request, and by a scan, which reads them ahead.
#[cfg(feature = "metrics")]
#[test]
fn a_read_not_caching_asks_the_cache_for_no_value_of_its_own_frames() -> crate::Result<()> {
    use crate::AbstractTree;

    const KEYS: u32 = 64;

    let folder = crate::get_tmp_folder();
    let (tree, _cache) = blob_tree_with_cache(&folder, KEYS, crate::config::BlobCacheFill::Always)?;
    read_everything(&tree, KEYS)?;
    tree.update_runtime_config(|c| c.blob_cache_fill = crate::config::BlobCacheFill::Never)?;

    let reads = tree.metrics().blob_read_count();
    for i in 0..KEYS {
        assert_eq!(
            tree.get(format!("k{i:04}"), crate::SeqNo::MAX)?
                .map(|v| v.len()),
            Some(4 * 1_024)
        );
    }
    assert_eq!(
        tree.metrics().blob_read_count() - reads,
        KEYS as usize,
        "every point read read its value from the file"
    );

    let prefetched = tree.metrics().blob_bytes_prefetched();
    for item in tree.iter(crate::SeqNo::MAX, None) {
        assert_eq!(item.into_inner()?.1.len(), 4 * 1_024);
    }
    assert!(
        tree.metrics().blob_bytes_prefetched() > prefetched,
        "the scan read its values ahead from the file"
    );
    Ok(())
}

/// A read-ahead whose reads fit its bound but whose frames decode past it
/// stops admitting frames where the decoded bytes would exceed it: a scan of
/// values that compress well still returns each as written, the ones past
/// the bound read on their own.
#[cfg(feature = "lz4")]
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_read_ahead_stops_where_its_decoded_frames_reach_its_bound() -> crate::Result<()> {
    use crate::{AbstractTree, Guard as _};

    const KEYS: u32 = 24;
    const LEN: usize = 512 * 1_024;
    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .blob_compression(crate::CompressionType::Lz4)
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default()
            .separation_threshold(1)
            .chunk_size(core::num::NonZeroU32::new(1_024 * 1_024).expect("non-zero")),
    ))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    // A frame each, a few hundred bytes stored for half a MiB decoded: one
    // coalesced read holds them all, their frames decode to three times the
    // bound.
    let value = |i: u32| vec![u8::try_from(i).expect("small"); LEN];
    for i in 0..KEYS {
        tree.insert(format!("k{i:04}"), value(i), u64::from(i));
    }
    tree.flush_active_memtable(0)?;

    for (i, item) in (0..KEYS).zip(tree.iter(crate::SeqNo::MAX, None)) {
        assert!(*item.into_inner()?.1 == *value(i), "value {i}");
    }
    Ok(())
}

/// A row's guard takes out of the scan's store exactly the values its row
/// names: an indirection takes its value, and a row whose indirection or cell
/// references do not decode takes nothing, leaving its resolution, and the
/// report of the damage, to the read of the row itself.
#[test]
fn a_row_takes_only_what_its_handles_name_from_the_scan_store() {
    let vhandle = ValueHandle {
        blob_file_id: 3,
        frame: 12,
        index: 0,
    };
    let indirection = BlobIndirection {
        vhandle,
        size: 5,
        stored: crate::blob_tree::handle::Stored::Frames(5),
    };
    let mut store = crate::vlog::Prefetched::default();
    store.hold(
        vhandle.frame_at(),
        crate::vlog::blob_file::frame::decoded_frame(&[(b"k", b"value")]),
    );

    let damaged = |value_type| InternalValue::from_components("k", vec![0xff_u8; 3], 0, value_type);
    for value_type in [crate::ValueType::Indirection, crate::ValueType::CellRow] {
        assert!(
            take_prefetched(&store, &damaged(value_type))
                .as_slice()
                .is_empty(),
            "{value_type:?} that does not decode takes nothing"
        );
    }
    assert!(!store.is_empty(), "the value stays for its own row");

    let row = InternalValue::from_components(
        "k",
        indirection.encode_into_vec(),
        0,
        crate::ValueType::Indirection,
    );
    let taken = take_prefetched(&store, &row);
    let [(handle, value)] = taken.as_slice() else {
        panic!("one value taken, got {}", taken.as_slice().len());
    };
    assert_eq!(*handle, vhandle);
    assert_eq!(&**value, b"value");

    // The frame lists its key: a row of another key naming the same place
    // takes nothing out of it.
    let other = InternalValue::from_components(
        "other",
        indirection.encode_into_vec(),
        0,
        crate::ValueType::Indirection,
    );
    assert!(matches!(take_prefetched(&store, &other), AheadValues::None));
}

/// A frame the scan's store lets go still counts against the read-ahead bound
/// while a value taken out of it keeps its bytes, and stops counting once the
/// last such value is dropped: what a kept guard pins is its frame's payload.
#[test]
fn a_released_frame_counts_while_a_taken_value_keeps_it() {
    let vhandle = ValueHandle {
        blob_file_id: 3,
        frame: 12,
        index: 0,
    };
    // Longer than a slice holds inline, so the value is a view, not a copy.
    let payload = vec![7_u8; 64];
    let mut store = crate::vlog::Prefetched::default();
    store.hold(
        vhandle.frame_at(),
        crate::vlog::blob_file::frame::decoded_frame(&[(b"k", &payload)]),
    );
    assert_eq!(store.held_bytes(), payload.len(), "the held frame counts");

    let Some(value) = store.get(b"k", &vhandle) else {
        panic!("the value is held");
    };
    store.retain_for(&[]);
    assert!(store.is_empty(), "the frame is let go");
    assert_eq!(
        store.held_bytes(),
        payload.len(),
        "the value taken out of it still keeps its payload"
    );

    drop(value);
    assert_eq!(store.held_bytes(), 0, "nothing keeps the payload any more");
}

/// A scan that does not cache hands each guard the values read ahead for it.
/// A caller that keeps the guards without resolving them (collecting the rest
/// of a scan, say) must not make the scan read the whole value log into them:
/// once the guards hold a read's worth, the scan stops reading ahead, and the
/// guards it hands out after that read their values when resolved.
#[cfg(feature = "metrics")]
#[test]
fn guards_kept_unresolved_hold_no_more_than_the_read_ahead_bound() -> crate::Result<()> {
    use crate::{AbstractTree, Guard as _};

    const KEYS: u32 = 512;
    const VALUE: usize = 64 * 1_024;

    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(crate::KvSeparationOptions::default()))
    .blob_compression(crate::CompressionType::None)
    .blob_cache_fill(crate::config::BlobCacheFill::Never)
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    for i in 0..KEYS {
        tree.insert(format!("k{i:04}"), vec![b'v'; VALUE], u64::from(i));
    }
    tree.flush_active_memtable(0)?;

    let mut iter = tree.iter(crate::SeqNo::MAX, None);
    // Resolving one value is what arms the read-ahead.
    let Some(first) = iter.next() else {
        panic!("the scan yields a row");
    };
    let first = first.into_inner()?;
    assert_eq!(first.1.len(), VALUE);
    let before = tree.metrics().blob_bytes_prefetched();
    let kept: Vec<_> = iter.collect();
    let read_ahead = tree.metrics().blob_bytes_prefetched() - before;
    assert_eq!(kept.len(), KEYS as usize - 1);
    assert!(
        read_ahead < 3 * PREFETCH_MAX_READ as u64,
        "{read_ahead} bytes read ahead into guards nobody resolved, of {} in the scan",
        u64::from(KEYS) * VALUE as u64,
    );
    for guard in kept {
        assert_eq!(guard.into_inner()?.1.len(), VALUE);
    }
    Ok(())
}

/// A value taken out of a shared block keeps the whole block: a caller keeping
/// one guard per block pins a block's bytes for each, and the bound counts
/// those, not the values. Counted by the values, keeping every block's first
/// guard read the whole value log ahead into blocks nobody resolved.
#[cfg(feature = "metrics")]
#[test]
fn guards_kept_one_per_block_hold_no_more_than_the_read_ahead_bound() -> crate::Result<()> {
    use crate::{AbstractTree, Guard as _};

    const KEYS: u32 = 32 * 1_024;
    const VALUE: usize = 1_024;
    /// Fewer values than a 16 KiB block holds, so a kept guard per stride
    /// lands in a block of its own most of the time.
    const STRIDE: usize = 14;

    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(512),
    ))
    .blob_compression(crate::CompressionType::None)
    .blob_cache_fill(crate::config::BlobCacheFill::Never)
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    for i in 0..KEYS {
        tree.insert(format!("k{i:06}"), vec![b'v'; VALUE], u64::from(i));
    }
    tree.flush_active_memtable(0)?;

    let mut iter = tree.iter(crate::SeqNo::MAX, None);
    let Some(first) = iter.next() else {
        panic!("the scan yields a row");
    };
    assert_eq!(first.into_inner()?.1.len(), VALUE);
    let before = tree.metrics().blob_bytes_prefetched();
    let kept: Vec<_> = iter.step_by(STRIDE).collect();
    let read_ahead = tree.metrics().blob_bytes_prefetched() - before;
    assert!(
        read_ahead < 3 * PREFETCH_MAX_READ as u64,
        "{read_ahead} bytes read ahead into blocks {} guards keep, of {} in the scan",
        kept.len(),
        u64::from(KEYS) * VALUE as u64,
    );
    for guard in kept {
        assert_eq!(guard.into_inner()?.1.len(), VALUE);
    }
    Ok(())
}

/// An indirection naming a blob file the version does not hold is damage:
/// resolving it is an error the caller can handle, never a panic and never
/// an empty value.
#[test]
fn a_dangling_indirection_resolves_to_an_error() -> crate::Result<()> {
    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(crate::KvSeparationOptions::default()))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    let dangling = BlobIndirection {
        vhandle: ValueHandle {
            blob_file_id: 999,
            frame: 0,
            index: 0,
        },
        size: 10,
        stored: crate::blob_tree::handle::Stored::Frames(10),
    };
    let item = InternalValue::from_components(
        "k",
        dangling.encode_into_vec(),
        0,
        crate::ValueType::Indirection,
    );
    let version = tree.current_version();
    let result = resolve_value_handle(
        tree.id(),
        &tree.index.config.cache,
        crate::config::BlobCacheFill::Always,
        crate::vlog::ValueRead::Lookup {
            cold: crate::table::util::ColdReads::default(),
        },
        &[],
        &version,
        #[cfg(feature = "metrics")]
        tree.metrics(),
        item,
    );
    assert!(
        matches!(result, Err(crate::Error::InvalidHeader(_))),
        "{result:?}"
    );
    // A batched read leaves it to the value's own path, which reports it.
    assert!(matches!(
        tree.blob_source()
            .plan_value(&version, b"k", &item_of(&dangling).into()),
        ValuePlan::Alone
    ));
    Ok(())
}

/// A cell row whose reference names a blob file the version does not hold is
/// damage too: resolving the row is an error, never an empty field.
#[test]
fn a_cell_row_with_a_dangling_reference_resolves_to_an_error() -> crate::Result<()> {
    use crate::blob_tree::field_row::{FIRST_FIELD_COLUMN, RowCell, RowField, encode_row};
    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(crate::KvSeparationOptions::default()))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    let dangling = BlobIndirection {
        vhandle: ValueHandle {
            blob_file_id: 999,
            frame: 0,
            index: 0,
        },
        size: 10,
        stored: crate::blob_tree::handle::Stored::Frames(10),
    };
    let row = encode_row(&[RowField::bytes(
        FIRST_FIELD_COLUMN,
        RowCell::Ref {
            indirection: dangling,
            owner: true,
        },
    )])?;
    let item = InternalValue::from_components("k", row, 0, crate::ValueType::CellRow);
    let version = tree.current_version();
    let result = resolve_value_handle(
        tree.id(),
        &tree.index.config.cache,
        crate::config::BlobCacheFill::Always,
        crate::vlog::ValueRead::Lookup {
            cold: crate::table::util::ColdReads::default(),
        },
        &[],
        &version,
        #[cfg(feature = "metrics")]
        tree.metrics(),
        item,
    );
    assert!(
        matches!(
            result,
            Err(crate::Error::InvalidHeader(
                "field row: a reference names a blob file the version does not hold"
            ))
        ),
        "{result:?}"
    );
    Ok(())
}

/// The entry for key `k` pointing at `indirection`.
fn item_of(indirection: &BlobIndirection) -> InternalValue {
    InternalValue::from_components(
        "k",
        indirection.encode_into_vec(),
        0,
        crate::ValueType::Indirection,
    )
}

/// A value whose load is offered by another read, but whose entry is malformed
/// or names a blob file the version does not hold, is reported as a single
/// read reports it: the read neither waits on the offer for good nor leaves
/// the load to anyone.
#[cfg(feature = "std")]
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_damaged_reference_to_an_offered_value_is_an_error() -> crate::Result<()> {
    use crate::cache::{BatchedBlobClaim, LoadIdentity};
    let folder = crate::get_tmp_folder();
    let crate::AnyTree::Blob(tree) = crate::Config::new(
        folder.path(),
        crate::SequenceNumberCounter::default(),
        crate::SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(crate::KvSeparationOptions::default()))
    .use_cache(Arc::new(
        crate::Cache::with_capacity_bytes(1 << 20)
            .with_load_coalescing_after(core::time::Duration::ZERO),
    ))
    .open()?
    else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    let dangling = BlobIndirection {
        vhandle: ValueHandle {
            blob_file_id: 999,
            frame: 0,
            index: 0,
        },
        size: 10,
        stored: crate::blob_tree::handle::Stored::Frames(10),
    };
    let mut malformed = dangling.encode_into_vec();
    // The two low bits name the kind, and there is no fourth.
    *malformed.last_mut().expect("encoded") |= 3;
    let malformed =
        InternalValue::from_components("k", malformed, 0, crate::ValueType::Indirection);

    for item in [item_of(&dangling), malformed] {
        let source = tree.blob_source();
        let at = dangling.vhandle.frame_at();
        let claim = || {
            source
                .cache
                .claim_batched_blob(source.tree_id, at, None, LoadIdentity::BlobFrame)
        };
        let BatchedBlobClaim::Lead(lead) = claim() else {
            panic!("nothing else reads the value");
        };
        let BatchedBlobClaim::Elsewhere(shared) = claim() else {
            panic!("the value is being read");
        };
        let offer = lead.offer(crate::Slice::from(&b"bytes"[..]));
        // On a thread that leads no load, as a batch takes what it waits for.
        let (done, answer) = std::sync::mpsc::channel();
        let (source, version) = (tree.blob_source(), tree.current_version());
        std::thread::spawn(move || {
            done.send(source.take_shared(&version, vec![(7, item, shared)]))
        });
        let taken = answer
            .recv_timeout(core::time::Duration::from_secs(10))
            .expect("the read ends");
        assert!(
            matches!(&taken[..], [(7, Err(crate::Error::InvalidHeader(_)))]),
            "{taken:?}"
        );
        drop(offer);
        assert_eq!(tree.blob_source().cache.loads_in_flight(), 0);
    }
    Ok(())
}

/// A batched read plans a chunked value's read through its head: a head the
/// cache holds with every chunk sends the value on its own path, which
/// assembles it from them; a value cached whole is ready; a read that reaches the head alone hands back no
/// value for that path to read the chunks; a read shorter than the head's
/// frame is refused.
#[test]
#[expect(clippy::expect_used, clippy::indexing_slicing, reason = "test code")]
fn a_batched_read_of_a_chunked_value_falls_back_to_its_own_path() -> crate::Result<()> {
    use crate::{AbstractTree, coding::Decode};

    let folder = crate::get_tmp_folder();
    let open = |fill| {
        crate::Config::new(
            folder.path(),
            crate::SequenceNumberCounter::default(),
            crate::SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(crate::KvSeparationOptions::default()))
        .blob_cache_fill(fill)
        .open()
    };
    {
        let crate::AnyTree::Blob(tree) = open(crate::config::BlobCacheFill::Never)? else {
            panic!("a tree with kv separation opens as a blob tree");
        };
        tree.insert("k", vec![b'v'; 1024 * 1024], 0);
        tree.flush_active_memtable(0)?;
    }

    let crate::AnyTree::Blob(tree) = open(crate::config::BlobCacheFill::Never)? else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    let version = tree.current_version();
    let item = tree
        .index
        .get_internal_entry(b"k", crate::SeqNo::MAX)?
        .expect("the value");
    let indirection = BlobIndirection::decode_from(&mut &item.value[..])?;

    // A head charged only its own bytes is read alone.
    let head_only = BlobIndirection {
        stored: crate::blob_tree::handle::Stored::Frames(1),
        ..indirection
    };
    let source = tree.blob_source();
    let ValuePlan::Read(read) = source.plan_value(&version, b"k", &item_of(&head_only).into())
    else {
        panic!("an uncached value is read");
    };
    let file = std::fs::read(&read.blob_file.0.path)?;
    let at = usize::try_from(read.offset).expect("fits");
    let head = crate::Slice::from(&file[at..at + read.len]);
    let (value, frame) = source.finish_value(&version, b"k", read.value_at(), &head, None)?;
    assert!(
        value.is_none() && frame.is_none(),
        "the chunks are read on the value's own path"
    );
    let short = crate::Slice::from(&file[at..at + read.len - 1]);
    assert!(
        source
            .finish_value(&version, b"k", read.value_at(), &short, None)
            .is_err()
    );

    // A range read caching what it reads leaves the head and every chunk
    // cached: the value's own path assembles it from them, with no read.
    // The version and the blob source hold the tree open, and with it the
    // folder's lock, until they go too.
    drop((version, source, tree));
    let crate::AnyTree::Blob(tree) = open(crate::config::BlobCacheFill::Always)? else {
        panic!("a tree with kv separation opens as a blob tree");
    };
    tree.get_range("k", 1..1024 * 1024 - 1, crate::SeqNo::MAX)?
        .expect("the value");
    let version = tree.current_version();
    let source = tree.blob_source();
    assert!(matches!(
        source.plan_value(&version, b"k", &item_of(&indirection).into()),
        ValuePlan::Alone
    ));
    // Read whole, it is cached whole, and a batched read takes it from there.
    let whole = tree.get("k", crate::SeqNo::MAX)?.expect("the value");
    let ValuePlan::Ready(ready) = source.plan_value(&version, b"k", &item_of(&indirection).into())
    else {
        panic!("a value cached whole needs no read");
    };
    assert_eq!(ready.as_ptr(), whole.as_ptr());
    Ok(())
}
