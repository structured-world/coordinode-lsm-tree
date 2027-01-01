use super::Slice;
use std::{fmt::Debug, sync::Arc};
use test_log::test;

fn assert_slice_handles<T>(v: T)
where
    T: Clone + Debug,
    Slice: From<T> + PartialEq<T> + PartialOrd<T>,
{
    // verify slice arc roundtrips
    let slice: Slice = v.clone().into();
    assert_eq!(slice, v, "slice_arc: {slice:?}, v: {v:?}");
    assert!(slice >= v, "slice_arc: {slice:?}, v: {v:?}");
}

/// A separated value read by `get`, whole or a range of it, lies in memory the
/// next read takes over, whether it is stored in one piece or in chunks, as it
/// is or compressed. One of a few pages does too: a thousand of them freed
/// together are a free end of the heap, which the allocator gives back.
#[cfg(not(feature = "bytes_1"))]
#[test]
fn a_get_reads_a_separated_value_into_recycled_memory() -> crate::Result<()> {
    use crate::{AbstractTree, AnyTree, CompressionType, Config, KvSeparationOptions, SeqNo};

    const LARGE: usize = 256 << 10;
    const SMALL: usize = 16 << 10;
    for compression in [
        CompressionType::None,
        #[cfg(feature = "lz4")]
        CompressionType::Lz4,
    ] {
        for chunk in [None, core::num::NonZeroU32::new(64 << 10)] {
            let folder = tempfile::tempdir()?;
            let mut separation = KvSeparationOptions::default();
            if let Some(chunk) = chunk {
                separation = separation.chunk_size(chunk);
            }
            let AnyTree::Blob(tree) = Config::new(
                folder.path(),
                crate::SequenceNumberCounter::default(),
                crate::SequenceNumberCounter::default(),
            )
            .blob_cache_fill(crate::config::BlobCacheFill::Never)
            .blob_compression(compression)
            .with_kv_separation(Some(separation))
            .open()?
            else {
                panic!("a tree with kv separation opens as a blob tree");
            };
            let value = |len: usize| -> Vec<u8> { (0..=250).cycle().take(len).collect() };
            tree.insert("large", value(LARGE), 0);
            tree.insert("small", value(SMALL), 0);
            tree.flush_active_memtable(0)?;

            let case = format!("{compression:?}, chunks of {chunk:?}");
            let large = tree.get("large", SeqNo::MAX)?.expect("written");
            assert_eq!(*large, value(LARGE)[..], "{case}");
            assert!(large.0.is_recycled(), "{case}");
            let part = tree.get_range("large", 1..LARGE as u64 - 1, SeqNo::MAX)?;
            let part = part.expect("written");
            assert_eq!(Some(&*part), value(LARGE).get(1..LARGE - 1), "{case}");
            assert!(part.0.is_recycled(), "{case}");
            let small = tree.get("small", SeqNo::MAX)?.expect("written");
            assert_eq!(*small, value(SMALL)[..], "{case}");
            assert!(small.0.is_recycled(), "{case}");
        }
    }
    Ok(())
}

/// A value smaller than a page costs no look for memory to recycle: it shares
/// its page with others, and none is kept of that size.
#[cfg(not(feature = "bytes_1"))]
#[test]
fn a_value_below_a_page_is_read_into_memory_of_the_allocator() {
    use super::slice_default::UnfilledSlice;

    for (len, recycled) in [(100, false), (4_095, false), (4_096, true)] {
        let mut slice = UnfilledSlice::for_value(len);
        slice.uninit_mut().fill(core::mem::MaybeUninit::new(7));
        // SAFETY: every byte was just written.
        #[expect(unsafe_code, reason = "see safety")]
        let slice = unsafe { slice.assume_filled() };
        assert_eq!(slice.0.is_recycled(), recycled, "{len} bytes");
    }
}

#[test]
fn slice_empty() {
    assert_eq!(Slice::empty(), []);
}

#[test]
fn slice_fuse_empty() {
    let bytes = Slice::fused(&[], &[]);
    assert_eq!(&*bytes, &[] as &[u8]);
}

#[test]
fn slice_fuse_one() {
    let bytes = Slice::fused(b"abc", &[]);
    assert_eq!(&*bytes, b"abc");
}

#[test]
fn slice_fuse_two() {
    let bytes = Slice::fused(b"abc", b"def");
    assert_eq!(&*bytes, b"abcdef");
}

#[test]
#[expect(unsafe_code)]
fn slice_with_size() {
    assert_eq!(
        &*unsafe {
            let mut b = Slice::builder_unzeroed(5);
            b.fill(0);
            b.freeze()
        },
        [0; 5],
    );
    assert_eq!(
        &*unsafe {
            let mut b = Slice::builder_unzeroed(50);
            b.fill(0);
            b.freeze()
        },
        [0; 50],
    );
    assert_eq!(
        &*unsafe {
            let mut b = Slice::builder_unzeroed(50);
            b.fill(77);
            b.freeze()
        },
        [77; 50],
    );
}

/// This test verifies that we can create a `Slice` from various types and compare a `Slice` with them.
#[test]
fn test_slice_instantiation() {
    // - &[u8]
    assert_slice_handles::<&[u8]>(&[1, 2, 3, 4]);
    // - Arc<u8>
    assert_slice_handles::<Arc<[u8]>>(Arc::new([1, 2, 3, 4]));
    // - Vec<u8>
    assert_slice_handles::<Vec<u8>>(vec![1, 2, 3, 4]);
    // - &str
    assert_slice_handles::<&str>("hello");
    // - String
    assert_slice_handles::<String>("hello".to_string());
    // - [u8; N]
    assert_slice_handles::<[u8; 4]>([1, 2, 3, 4]);

    // Special case for these types
    // - Iterator<Item = u8>
    let slice = Slice::from_iter(vec![1, 2, 3, 4]);
    assert_eq!(slice, vec![1, 2, 3, 4]);

    // - Arc<str>
    let arc_str: Arc<str> = Arc::from("hello");
    let slice = Slice::from(arc_str.clone());
    assert_eq!(slice.as_ref(), arc_str.as_bytes());

    // - io::Read
    let mut reader = std::io::Cursor::new(vec![1, 2, 3, 4]);
    let slice = Slice::from_reader(&mut reader, 4).expect("read");
    assert_eq!(slice, vec![1, 2, 3, 4]);
}
