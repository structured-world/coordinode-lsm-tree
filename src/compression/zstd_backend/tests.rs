use super::*;
use crate::compression::ZstdDictionary;
use test_log::test;

// Pre-generated test vectors for pure-Rust dict decompression.
//
// Generated with the `zstd` C library (crate v0.13, `zdict_builder` feature):
//   - Training corpus: 100 samples × 32 bytes (cycling pattern 0..4)
//   - Plaintext: b"hello world hello world hello world"
//
// Reproducible with:
//   zstd::dict::from_continuous(&training_data, &sizes, 1024)
//   zstd::bulk::Compressor::with_dictionary(3, &dict).compress(plaintext)
const DICT: &[u8] = &[
    55, 164, 48, 236, 98, 64, 12, 7, 42, 16, 120, 62, 7, 204, 192, 51, 240, 12, 60, 3, 207, 192,
    51, 240, 12, 60, 3, 207, 192, 51, 24, 17, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 48,
    165, 148, 2, 227, 76, 8, 33, 132, 16, 66, 136, 136, 136, 60, 84, 160, 64, 65, 65, 65, 65, 65,
    65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 65, 193, 231, 162,
    40, 138, 162, 40, 138, 162, 40, 165, 148, 82, 74, 169, 170, 234, 1, 100, 160, 170, 193, 96, 48,
    24, 12, 6, 131, 193, 96, 48, 12, 195, 48, 12, 195, 48, 12, 195, 48, 198, 24, 99, 140, 153, 29,
    1, 0, 0, 0, 4, 0, 0, 0, 8, 0, 0, 0, 3, 3, 3, 3, 3, 3, 3, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1,
    1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2,
    2, 2, 2, 2, 2, 2,
];

const COMPRESSED: &[u8] = &[
    40, 181, 47, 253, 35, 98, 64, 12, 7, 35, 149, 0, 0, 96, 104, 101, 108, 108, 111, 32, 119, 111,
    114, 108, 100, 32, 1, 0, 175, 75, 18,
];

const PLAINTEXT: &[u8] = b"hello world hello world hello world";

/// A frame under a finalized dictionary decodes straight into a buffer of
/// exactly its length, as the allocating decode returns it.
#[test]
fn decompress_with_dict_into_finalized_fills_the_exact_buffer() {
    let dict = ZstdDictionary::new(DICT);
    let mut out = vec![0_u8; PLAINTEXT.len()];
    let written = ZstdProvider::decompress_with_dict_into(COMPRESSED, &dict, &mut out)
        .expect("decompression should succeed");
    assert_eq!(written, PLAINTEXT.len());
    assert_eq!(out, PLAINTEXT);
}

/// The raw-content path, which blob files use for the dictionary they carry,
/// decodes into an exact buffer too, and twice in a row on one thread.
#[test]
fn decompress_with_dict_into_raw_content_fills_the_exact_buffer() {
    let dict = ZstdDictionary::new(b"hello world raw content dictionary bytes");
    let frame = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression should succeed");
    for _ in 0..2 {
        let mut out = vec![0_u8; PLAINTEXT.len()];
        let written = ZstdProvider::decompress_with_dict_into(&frame, &dict, &mut out)
            .expect("decompression should succeed");
        assert_eq!(&out[..written], PLAINTEXT);
    }
}

/// A frame compressed under another raw-content dictionary is refused, not
/// decoded into silent garbage with the wrong history.
#[test]
fn decompress_with_dict_into_refuses_another_raw_content_dictionary() {
    let used = ZstdDictionary::new(b"the dictionary the frame was compressed under");
    let other = ZstdDictionary::new(b"a different dictionary of the same blob tree");
    let frame = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &used, true)
        .expect("compression should succeed");
    let mut out = vec![0_u8; PLAINTEXT.len()];
    assert!(ZstdProvider::decompress_with_dict_into(&frame, &other, &mut out).is_err());
}

/// A buffer shorter than the frame's content is refused rather than
/// written past or truncated.
#[test]
fn decompress_with_dict_into_refuses_a_short_buffer() {
    let dict = ZstdDictionary::new(DICT);
    let mut out = vec![0_u8; PLAINTEXT.len() - 1];
    assert!(ZstdProvider::decompress_with_dict_into(COMPRESSED, &dict, &mut out).is_err());
}

/// A plain frame decoded on the same thread after a dictionary frame comes
/// out plain: the dictionary decoder leaves the plain one untouched.
#[test]
fn decompress_into_after_a_dictionary_decode_stays_plain() {
    let dict = ZstdDictionary::new(b"hello world raw content dictionary bytes");
    let with_dict = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression should succeed");
    let plain = ZstdProvider::compress(PLAINTEXT, 3, true).expect("compression should succeed");
    let mut out = vec![0_u8; PLAINTEXT.len()];
    ZstdProvider::decompress_with_dict_into(&with_dict, &dict, &mut out)
        .expect("decompression should succeed");
    let mut out = vec![0_u8; PLAINTEXT.len()];
    let written = ZstdProvider::decompress_into(&plain, &mut out).expect("plain decode");
    assert_eq!(&out[..written], PLAINTEXT);
}

#[test]
fn decompress_with_dict_returns_correct_plaintext() {
    let dict = ZstdDictionary::new(DICT);
    let result = ZstdProvider::decompress_with_dict(COMPRESSED, &dict, PLAINTEXT.len() + 1)
        .expect("decompression should succeed");
    assert_eq!(
        result, PLAINTEXT,
        "decompressed output must equal the original plaintext"
    );
}

#[test]
fn decompress_with_dict_is_idempotent_across_repeated_calls() {
    let dict = ZstdDictionary::new(DICT);
    // Call three times to exercise the TLS caching path (second and third
    // calls must reuse the cached FrameDecoder without re-parsing the dict).
    for _ in 0..3 {
        let result = ZstdProvider::decompress_with_dict(COMPRESSED, &dict, PLAINTEXT.len() + 1)
            .expect("decompression should succeed on every call");
        assert_eq!(result, PLAINTEXT);
    }
}

#[test]
fn decompress_with_dict_rejects_frame_exceeding_capacity() {
    // Capacity smaller than the plaintext — should return an error, not
    // silently return truncated output (regression for the post-decode
    // capacity guard added to `decode_all_to_vec`).
    let dict = ZstdDictionary::new(DICT);
    let too_small = PLAINTEXT.len() / 2;
    let result = ZstdProvider::decompress_with_dict(COMPRESSED, &dict, too_small);
    assert!(
        matches!(result, Err(crate::Error::DecompressedSizeTooLarge { .. })),
        "expected DecompressedSizeTooLarge but got {result:?}",
    );
}

// --- compress_with_dict tests ---

#[test]
fn compress_with_dict_roundtrip_pure_to_pure() {
    // Verify the core contract: data compressed with the pure backend using
    // a dictionary must decompress back to the original plaintext using the
    // same pure backend.
    let dict = ZstdDictionary::new(DICT);

    let compressed = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression with dict should succeed");

    // The output must be a non-empty zstd frame.
    assert!(
        !compressed.is_empty(),
        "compressed output must not be empty"
    );

    let decompressed = ZstdProvider::decompress_with_dict(&compressed, &dict, PLAINTEXT.len() + 1)
        .expect("decompression with dict should succeed");

    assert_eq!(
        decompressed, PLAINTEXT,
        "round-tripped output must equal the original plaintext"
    );
}

#[test]
fn compress_with_dict_produces_zstd_magic() {
    // zstd frames always start with the little-endian magic number 0xFD2FB528
    // (bytes: 0x28, 0xB5, 0x2F, 0xFD). A mismatched magic means the frame is
    // corrupt or the output is not a valid zstd frame.
    let compressed =
        ZstdProvider::compress_with_dict(PLAINTEXT, 3, &ZstdDictionary::new(DICT), true)
            .expect("compression should succeed");

    assert!(
        compressed.starts_with(&[0x28, 0xB5, 0x2F, 0xFD]),
        "output must start with zstd magic 0xFD2FB528 (LE); got {:?}",
        compressed.get(..4.min(compressed.len()))
    );
}

#[test]
fn compress_with_dict_roundtrip_representative_levels() {
    // Compression must round-trip correctly at representative points across
    // the valid level range (1=fastest, 3=default, 9=balanced, 19=best).
    let dict = ZstdDictionary::new(DICT);

    for level in [1, 3, 9, 19] {
        let compressed =
            ZstdProvider::compress_with_dict(PLAINTEXT, level, &dict, true).expect("compress");

        let decompressed =
            ZstdProvider::decompress_with_dict(&compressed, &dict, PLAINTEXT.len() + 1)
                .expect("decompress");

        assert_eq!(
            decompressed, PLAINTEXT,
            "round-trip failed at compression level={level}"
        );
    }
}

#[test]
fn compress_with_dict_empty_dict_returns_error() {
    // An empty dictionary slice must return an error because there is no
    // content to use as LZ77 history. Both the finalized-format path and
    // the raw-content path reject empty input.
    let result = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &ZstdDictionary::new(b""), true);
    assert!(
        result.is_err(),
        "expected an error for empty dictionary, got Ok"
    );
}

#[test]
fn compress_with_dict_raw_content_dict_works() {
    // A raw byte sequence (no finalized-dict magic) must be accepted as a
    // raw content dictionary and produce a valid compressed frame.
    let raw_content_dict = b"this is raw content dictionary data for matching";
    let dict = ZstdDictionary::new(raw_content_dict);

    let compressed = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression with raw content dict should succeed");

    let decompressed = ZstdProvider::decompress_with_dict(&compressed, &dict, PLAINTEXT.len() + 1)
        .expect("decompression with raw content dict should succeed");

    assert_eq!(
        decompressed, PLAINTEXT,
        "round-trip with raw content dict must equal the original plaintext"
    );
}

#[test]
fn raw_content_dict_substitution_rejected_by_inner_frame_gate() {
    // Defense-in-depth for the dict-substitution threat (#253): the decode
    // hands the frame the dictionary it was given, and a frame that names no
    // dictionary takes it as given. Without the `expect_dict_id` gate, a frame
    // body compressed under a DIFFERENT dictionary (spliced in while the block
    // header + AAD dict_id are kept valid) would be decoded against the wrong
    // tables and yield silent garbage. The gate pins the frame id to the
    // decoding dict, so the substitution surfaces a typed error instead of
    // wrong plaintext.
    let dict_a_raw = b"raw content dictionary ALPHA for the substitution test".to_vec();
    let dict_b_raw = b"raw content dictionary BRAVO for the substitution test".to_vec();
    let dict_a = ZstdDictionary::new(&dict_a_raw);
    let dict_b = ZstdDictionary::new(&dict_b_raw);
    assert_ne!(
        dict_a.id(),
        dict_b.id(),
        "distinct raw dicts must hash to distinct ids"
    );

    let payload = b"defense-in-depth payload bytes compressed under a raw dict";

    // Frame genuinely compressed under dict B (carries dict B's synthetic id).
    let frame_b =
        ZstdProvider::compress_with_dict(payload, 3, &dict_b, true).expect("compress under B");

    // Matching dict B decodes cleanly (the gate's expectation == frame id).
    let ok = ZstdProvider::decompress_with_dict(&frame_b, &dict_b, payload.len() + 1)
        .expect("matching dict must decode");
    assert_eq!(ok, payload, "matching-dict round-trip must be exact");

    // Substitution: decode frame B against dict A. The inner-frame id (B)
    // diverges from the expectation (A) and the gate rejects it before A's
    // tables are applied to B's frame.
    let err = ZstdProvider::decompress_with_dict(&frame_b, &dict_a, payload.len() + 1)
        .expect_err("dict substitution must be rejected by the inner-frame gate");
    // Lock down the exact mismatch payload the gate emits, not just any
    // Decompress error: the id carried is the EXPECTED dict (the one we
    // decoded with), so an unrelated decompression failure would not match.
    let expected_dict_id = dict_a.frame_id();
    assert!(
        matches!(
            err,
            crate::Error::Decompress(crate::CompressionType::ZstdDict { level: 0, dict_id })
                if dict_id == expected_dict_id
        ),
        "expected Decompress(ZstdDict {{ level: 0, dict_id: {expected_dict_id} }}), got {err:?}"
    );
}

#[test]
fn forced_id_copy_writes_and_reads_under_its_own_id() {
    // A raw-content dictionary's frames carry its id, and the prepared encoder
    // and decoder bake that id in. A copy with a forced id is a different
    // dictionary as far as the id goes, so it must not inherit a cache the
    // original already prepared: its frames would carry the original's id,
    // which its own decoder then rejects as a mismatch.
    let original = ZstdDictionary::new(b"raw content dictionary whose id gets forced");
    ZstdProvider::compress_with_dict(PLAINTEXT, 3, &original, true).expect("prime the original");

    let forced = original.with_id_for_test(original.id().wrapping_add(1));
    let frame = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &forced, true).expect("compress");
    let back = ZstdProvider::decompress_with_dict(&frame, &forced, PLAINTEXT.len() + 1)
        .expect("the copy reads back what it wrote");
    assert_eq!(back, PLAINTEXT);
}

/// A dictionary's bytes exist once: the dictionaries prepared for the
/// decoder and for the encoder both hold their content inside the buffer the
/// `ZstdDictionary` keeps, for a raw-content dictionary and a finalized one,
/// rather than a copy each.
#[test]
fn prepared_dictionaries_hold_the_dictionarys_own_buffer() {
    for raw in [
        &b"raw content dictionary both sides read in place"[..],
        DICT,
    ] {
        let dict = ZstdDictionary::new(raw);
        let buffer = dict.raw().as_ptr_range();
        let decoder = dict.prepared_handle().expect("the decoder side");
        assert!(buffer.contains(&decoder.as_dict().dict_content.as_ptr()));
        let encoder = dict.prepared_encoder().expect("the encoder side");
        assert!(buffer.contains(&encoder.content().as_ptr()));
    }
}

/// One decoder serves every dictionary: frames compressed under different
/// dictionaries, each made of matches into its own dictionary's content, read
/// interleaved on one thread, each decode under their own, and a frame read
/// under the wrong one after them is refused. Guards against a decoder that
/// takes the new dictionary's id but keeps the last one's history.
#[test]
fn one_thread_reads_frames_of_many_dictionaries_interleaved() {
    // Bytes no other dictionary holds and that repeat nowhere in themselves:
    // a payload of them compresses only through its dictionary's history.
    let content = |i: u64| -> Vec<u8> {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ (i + 1);
        (0..512)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect()
    };
    let contents: Vec<Vec<u8>> = (0..12).map(content).collect();
    let dicts: Vec<ZstdDictionary> = contents.iter().map(|c| ZstdDictionary::new(c)).collect();
    // Two stretches of the dictionary, out of order.
    let payloads: Vec<Vec<u8>> = contents
        .iter()
        .map(|c| [&c[256..512], &c[0..256]].concat())
        .collect();
    let frames: Vec<Vec<u8>> = dicts
        .iter()
        .zip(&payloads)
        .map(|(dict, payload)| {
            ZstdProvider::compress_with_dict(payload, 3, dict, true).expect("compress")
        })
        .collect();
    for (frame, payload) in frames.iter().zip(&payloads) {
        let alone = ZstdProvider::compress(payload, 3, true).expect("compress alone");
        assert!(
            frame.len() * 4 < alone.len(),
            "self-check: the frame reads its dictionary's history ({} vs {} bytes)",
            frame.len(),
            alone.len()
        );
    }
    for round in 0..3 {
        for (at, ((dict, frame), payload)) in dicts.iter().zip(&frames).zip(&payloads).enumerate() {
            let mut into = vec![0; payload.len()];
            let written = ZstdProvider::decompress_with_dict_into(frame, dict, &mut into)
                .expect("decompress into");
            assert_eq!(
                &into[..written],
                payload.as_slice(),
                "round {round}, dictionary {at}"
            );
            let back =
                ZstdProvider::decompress_with_dict(frame, dict, payload.len()).expect("decompress");
            assert_eq!(&back, payload, "round {round}, dictionary {at}");
        }
    }
    assert!(ZstdProvider::decompress_with_dict(&frames[0], &dicts[1], payloads[0].len()).is_err());
}

#[test]
fn compress_with_dict_empty_plaintext_roundtrips() {
    // Edge case: compressing an empty payload with a dictionary must round-trip.
    let dict = ZstdDictionary::new(DICT);

    let compressed = ZstdProvider::compress_with_dict(&[], 3, &dict, true)
        .expect("compression of empty payload should succeed");

    let decompressed = ZstdProvider::decompress_with_dict(&compressed, &dict, 1)
        .expect("decompression of empty payload should succeed");

    assert!(
        decompressed.is_empty(),
        "decompressed output of empty payload must be empty"
    );
}

#[test]
fn compress_with_dict_raw_content_empty_plaintext_roundtrips_at_capacity_one() {
    // Regression: empty plaintext with a raw-content (non-finalized) dictionary
    // must round-trip when capacity=1: an empty frame decodes into a buffer
    // larger than what it holds.
    let raw_dict = b"raw content dictionary for empty payload smoke test";
    let dict = ZstdDictionary::new(raw_dict);

    let compressed = ZstdProvider::compress_with_dict(&[], 3, &dict, true)
        .expect("compression of empty payload with raw-content dict should succeed");

    let decompressed = ZstdProvider::decompress_with_dict(&compressed, &dict, 1)
        .expect("decompression of empty payload with raw-content dict (capacity=1) should succeed");

    assert!(
        decompressed.is_empty(),
        "decompressed output of empty payload must be empty; got {decompressed:?}"
    );
}

#[test]
fn compress_with_dict_raw_content_empty_plaintext_roundtrips_at_exact_capacity() {
    // Regression: empty plaintext with a raw-content dictionary must succeed even
    // when capacity=0 (exact capacity for 0-byte output): an empty frame fits
    // an empty buffer.
    let raw_dict = b"raw content dictionary for empty payload exact-capacity test";
    let dict = ZstdDictionary::new(raw_dict);

    let compressed = ZstdProvider::compress_with_dict(&[], 3, &dict, true)
        .expect("compression of empty payload with raw-content dict should succeed");

    let decompressed = ZstdProvider::decompress_with_dict(&compressed, &dict, 0)
        .expect("decompression of empty payload with raw-content dict (capacity=0) should succeed");

    assert!(
        decompressed.is_empty(),
        "decompressed output of empty payload must be empty; got {decompressed:?}"
    );
}

#[test]
fn decompress_with_dict_raw_content_rejects_frame_exceeding_capacity() {
    // Raw-content dict path: the frame is produced by the pure backend with a
    // raw-content (non-finalized) dictionary. The decompressor must return
    // DecompressedSizeTooLarge when the capacity limit is smaller than the
    // plaintext: the frame decodes into a buffer of that limit, which it
    // outgrows.
    let dict = ZstdDictionary::new(b"this is raw content dictionary data for matching");

    let compressed = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression with raw content dict should succeed");

    // Capacity set to half the plaintext length — frame decompresses to
    // more than this limit so the guard must fire.
    let too_small = PLAINTEXT.len() / 2;
    let result = ZstdProvider::decompress_with_dict(&compressed, &dict, too_small);

    assert!(
        matches!(result, Err(crate::Error::DecompressedSizeTooLarge { .. })),
        "raw-content path must return DecompressedSizeTooLarge when capacity < plaintext; got {result:?}",
    );
}

#[test]
fn decompress_with_dict_raw_content_rejects_zero_capacity_non_empty() {
    // Capacity=0 with non-empty plaintext must return an error: the frame
    // cannot fit an empty buffer.
    let dict = ZstdDictionary::new(b"raw content dict for zero-capacity test");

    let compressed = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression should succeed");

    let result = ZstdProvider::decompress_with_dict(&compressed, &dict, 0);

    assert!(
        matches!(result, Err(crate::Error::DecompressedSizeTooLarge { .. })),
        "capacity=0 with non-empty frame must return DecompressedSizeTooLarge; got {result:?}",
    );
}

// --- bounded_read error-path tests ---

/// A reader that always returns an I/O error on the very first `read` call.
struct AlwaysFailReader;
impl std::io::Read for AlwaysFailReader {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("simulated read error"))
    }
}

/// A 3-state reader used to reach the probe-read error path in `bounded_read`.
///
/// States:
/// 1. `remaining > 0`: returns data bytes (fill loop sees `Ok(n)`).
/// 2. `remaining == 0, !eof_sent`: returns `Ok(0)` once → fill loop `break`s.
/// 3. `remaining == 0, eof_sent`: returns `Err` → probe read fires `Err` arm.
struct FailOnProbeReader {
    remaining: usize,
    eof_sent: bool,
}
impl std::io::Read for FailOnProbeReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.remaining > 0 {
            let n = buf.len().min(self.remaining);
            for b in buf.iter_mut().take(n) {
                *b = 0;
            }
            self.remaining -= n;
            Ok(n)
        } else if !self.eof_sent {
            self.eof_sent = true;
            Ok(0) // signals EOF → fill loop breaks
        } else {
            Err(std::io::Error::other("simulated probe-read error"))
        }
    }
}

#[test]
fn bounded_read_propagates_io_error_from_read_loop() {
    // `AlwaysFailReader` triggers the `Err(e) => return Err(Error::Io(e))`
    // arm inside the fill loop of `bounded_read` (the first `reader.read`
    // call returns an error).
    let mut reader = AlwaysFailReader;
    let result = bounded_read(&mut reader, 64);
    assert!(
        matches!(result, Err(crate::Error::Io(_))),
        "expected Io error from read loop; got {result:?}",
    );
}

#[test]
fn bounded_read_propagates_io_error_from_probe_read() {
    // `FailOnProbeReader` completes the fill loop normally (returns Ok(0) to
    // signal EOF), then returns Err on the subsequent probe read, exercising
    // the `Err(e) => return Err(Error::Io(e))` arm after the fill loop.
    let mut reader = FailOnProbeReader {
        remaining: 4,
        eof_sent: false,
    };
    let result = bounded_read(&mut reader, 64);
    assert!(
        matches!(result, Err(crate::Error::Io(_))),
        "expected Io error from probe read; got {result:?}",
    );
}

#[test]
fn decompress_with_dict_returns_error_on_corrupt_finalized_frame() {
    // Build a real compressed frame, then truncate it to force a decode
    // failure on the finalized-dict path: a broken frame is an Io error.
    let dict = ZstdDictionary::new(DICT);
    let mut frame = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression must succeed");
    frame.pop(); // truncate last byte → corrupt frame
    let result = ZstdProvider::decompress_with_dict(&frame, &dict, 1024);
    assert!(
        matches!(result, Err(crate::Error::Io(_))),
        "corrupt frame must return Err(Io(_)) on finalized dict path; got {result:?}",
    );
}

#[test]
fn decompress_with_dict_returns_error_on_corrupt_raw_content_frame() {
    // Build a real raw-content compressed frame, then truncate it to force a
    // failure on the raw-content path: a broken frame is an Io error.
    let raw_dict = b"some raw content dictionary bytes for testing corruption";
    let dict = ZstdDictionary::new(raw_dict);
    let mut frame = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression must succeed");
    frame.pop(); // truncate last byte → corrupt frame
    let result = ZstdProvider::decompress_with_dict(&frame, &dict, 1024);
    assert!(
        matches!(result, Err(crate::Error::Io(_))),
        "corrupt frame must return Err(Io(_)) on raw-content dict path; got {result:?}",
    );
}

// --- compress_with_layout (#257 inner-block layout) tests ---

/// Build a realistic sorted-KV data-block payload of about `target` bytes:
/// monotonically increasing keys + short values, the shape a flushed
/// memtable serialises into a data block.
fn sorted_kv_payload(target: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(target + 64);
    let mut i = 0u64;
    while buf.len() < target {
        buf.extend_from_slice(format!("key-{i:012}").as_bytes());
        buf.push(0);
        buf.extend_from_slice(format!("value-{i:08}-payload").as_bytes());
        buf.push(0);
        i += 1;
    }
    buf
}

#[test]
fn compress_with_layout_single_inner_block_returns_empty_layout() {
    // A small (default-sized) block compresses to a single inner zstd
    // block: nothing to partial-decode, so the layout must be empty and no
    // per-block table is persisted by the caller.
    let payload = sorted_kv_payload(4 * 1024);
    let (frame, layout) =
        ZstdProvider::compress_with_layout(&payload, 3, true).expect("compress with layout");
    assert!(
        layout.is_empty(),
        "single-inner-block frame must yield an empty layout, got {layout:?}",
    );
    // The compressed bytes still round-trip.
    let back = ZstdProvider::decompress(&frame, payload.len() + 1).expect("decompress");
    assert_eq!(back, payload);
}

#[test]
fn compress_with_layout_multi_inner_block_offsets_are_monotonic_and_total() {
    // A large block at a high level pre-splits into several inner zstd
    // blocks. The layout must be strictly increasing cumulative ends whose
    // last entry equals the total decompressed size.
    let payload = sorted_kv_payload(256 * 1024);
    let (_frame, layout) =
        ZstdProvider::compress_with_layout(&payload, 19, true).expect("compress with layout");
    assert!(
        layout.len() >= 2,
        "256 KiB @ L19 must split into >= 2 inner blocks, got {} block(s)",
        layout.len(),
    );
    assert!(
        layout.windows(2).all(|w| w[0] < w[1]),
        "cumulative ends must be strictly increasing: {layout:?}",
    );
    assert_eq!(
        *layout.last().expect("non-empty layout") as usize,
        payload.len(),
        "last cumulative end must equal the total decompressed size",
    );
}

#[test]
fn compress_with_layout_subrange_partial_decode_matches_full_slice() {
    // The persisted layout must let a reader decode exactly the inner-block
    // subset and get bytes identical to the matching full-decode slice —
    // the core correctness contract of the partial-decode read path.
    use structured_zstd::decoding::FrameDecoder;

    let payload = sorted_kv_payload(256 * 1024);
    let (frame, layout) =
        ZstdProvider::compress_with_layout(&payload, 19, true).expect("compress with layout");
    let nblocks = layout.len();
    assert!(nblocks >= 2, "need a multi-block frame");

    // Decode the first inner block only, then assert it equals the prefix
    // of the full payload up to that block's cumulative end.
    let mut src = frame.as_slice();
    let mut dec = FrameDecoder::new();
    dec.reset(&mut src).expect("reset frame header");
    let pd = dec
        .decode_blocks_partial(&mut src, 0, 1, None, false)
        .expect("partial decode of first inner block");
    let want_end = layout[0] as usize;
    assert_eq!(
        pd.data.as_slice(),
        &payload[..want_end],
        "partial-decode [0,1) must equal the full-decode slice [0,{want_end})",
    );
}

#[test]
fn decompress_with_dict_into_a_buffer_too_small_returns_error() {
    // capacity = 5, smaller than PLAINTEXT (35 bytes): the frame decodes
    // straight into a 5-byte buffer, which it outgrows, and the decode is
    // refused as too large rather than truncated.
    let dict = ZstdDictionary::new(b"raw content dict for can-exceeds-capacity test");
    let compressed = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true)
        .expect("compression should succeed");

    let result = ZstdProvider::decompress_with_dict(&compressed, &dict, 5);
    assert!(
        matches!(result, Err(crate::Error::DecompressedSizeTooLarge { .. })),
        "capacity < plaintext must return DecompressedSizeTooLarge; got {result:?}",
    );
}

/// A frame of `PLAINTEXT` in one raw block, naming `dict`'s frame id and
/// declaring no content size: only the block it decodes tells its length.
fn raw_block_frame_without_content_size(dict: &ZstdDictionary) -> Vec<u8> {
    let block_size = u32::try_from(PLAINTEXT.len()).expect("small plaintext");
    // Last block, raw, `PLAINTEXT.len()` bytes.
    let block_header = (block_size << 3) | 1;
    let mut frame = vec![0x28, 0xB5, 0x2F, 0xFD];
    // No content size, not single-segment, no checksum, a 4-byte dictionary
    // id; then the smallest window (1 KiB).
    frame.extend_from_slice(&[0x03, 0x00]);
    frame.extend_from_slice(&dict.frame_id().to_le_bytes());
    frame.extend_from_slice(&block_header.to_le_bytes()[..3]);
    frame.extend_from_slice(PLAINTEXT);
    frame
}

#[test]
fn decompress_with_dict_into_undeclared_size_outgrowing_dest_returns_error() {
    // The frame declares no content size, so the header cannot refuse the
    // destination: the limit has to hold while its block decodes.
    let dict = ZstdDictionary::new(b"raw content dict for an undeclared frame size");
    let frame = raw_block_frame_without_content_size(&dict);

    let mut fits = vec![0u8; PLAINTEXT.len()];
    let written = ZstdProvider::decompress_with_dict_into(&frame, &dict, &mut fits)
        .expect("the frame decodes into a buffer of its size");
    assert_eq!(&fits[..written], PLAINTEXT);

    let mut too_small = [0u8; 5];
    let result = ZstdProvider::decompress_with_dict_into(&frame, &dict, &mut too_small);
    assert!(
        matches!(result, Err(crate::Error::DecompressedSizeTooLarge { .. })),
        "a block outgrowing the destination must be refused; got {result:?}",
    );
}

#[test]
fn decompress_with_dict_small_frame_under_large_limit_keeps_no_slack() {
    // The limit bounds the output, it does not size the result: a 35-byte
    // frame decoded under a 1 MiB limit must not hand back a 1 MiB buffer.
    let dict = ZstdDictionary::new(b"raw content dict for a large decode limit");
    let compressed = ZstdProvider::compress_with_dict(PLAINTEXT, 3, &dict, true).expect("compress");

    let out = ZstdProvider::decompress_with_dict(&compressed, &dict, 1 << 20).expect("decompress");
    assert_eq!(out, PLAINTEXT);
    assert!(
        out.capacity() <= 2 * PLAINTEXT.len(),
        "result keeps {} bytes for {} of output",
        out.capacity(),
        PLAINTEXT.len(),
    );
}

#[test]
fn decompress_with_dict_empty_input_returns_error() {
    // No bytes hold no frame, so there is nothing to decode: an empty input
    // is refused like a truncated header, not taken for an empty plaintext
    // (whose frame is not empty).
    let dict = ZstdDictionary::new(b"raw content dict for an empty input");

    let result = ZstdProvider::decompress_with_dict(&[], &dict, 0);
    assert!(
        result.is_err(),
        "empty input must be refused; got {result:?}"
    );

    let result = ZstdProvider::decompress_with_dict_into(&[], &dict, &mut []);
    assert!(
        result.is_err(),
        "empty input must be refused; got {result:?}"
    );
}

#[test]
fn decompress_into_rejects_frame_larger_than_dest() {
    let raw = vec![7u8; 4096];
    let frame = ZstdProvider::compress(&raw, 3, true).expect("compress");
    // dest is smaller than the frame's output → the excess probe fires.
    let mut dest = vec![0u8; 2048];
    let result = ZstdProvider::decompress_into(&frame, &mut dest);
    assert!(
        matches!(result, Err(crate::Error::DecompressedSizeTooLarge { .. })),
        "a frame that decodes past dest must be rejected; got {result:?}",
    );
}

#[test]
fn decompress_into_fills_exact_buffer() {
    let raw = vec![3u8; 4096];
    let frame = ZstdProvider::compress(&raw, 3, true).expect("compress");
    let mut dest = vec![0u8; raw.len()];
    let written = ZstdProvider::decompress_into(&frame, &mut dest).expect("decompress_into");
    assert_eq!(written, raw.len());
    assert_eq!(dest, raw);
}

#[test]
fn decompress_into_propagates_decode_error() {
    let mut dest = vec![0u8; 64];
    let result = ZstdProvider::decompress_into(b"definitely not a valid zstd frame", &mut dest);
    assert!(result.is_err(), "a corrupt frame must error");
}

/// No bytes are no frame: decoded as zero frames they would fill nothing and
/// report success, into a buffer of any length, and a caller with an empty
/// one would take the missing frame for an empty value.
#[test]
fn decompress_into_refuses_an_empty_input() {
    let mut dest = vec![0u8; 64];
    assert!(ZstdProvider::decompress_into(&[], &mut dest).is_err());
    assert!(ZstdProvider::decompress_into(&[], &mut []).is_err());
}

#[test]
fn a_single_pass_frame_at_level_22_still_round_trips() {
    // Turning the seed off changes how the encoder searches, never what the
    // frame means: it stays a valid zstd frame decoding to the same bytes,
    // and no decoder is told anything about the setting.
    let payload = sorted_kv_payload(16 * 1024);

    let frame = ZstdProvider::compress(&payload, 22, false).expect("single-pass compress");
    let back = ZstdProvider::decompress(&frame, payload.len() + 1).expect("decompress");
    assert_eq!(
        back, payload,
        "a single-pass frame must decode to its input"
    );

    // And a seeded frame decodes the same way, so both settings can coexist
    // in one tree (blocks written before and after a config change).
    let seeded = ZstdProvider::compress(&payload, 22, true).expect("seeded compress");
    let back = ZstdProvider::decompress(&seeded, payload.len() + 1).expect("decompress");
    assert_eq!(back, payload);
}

#[test]
fn the_seed_setting_reaches_the_encoder_at_level_22() {
    // The flag has to actually select a different strategy rather than being
    // carried and dropped. btultra2's seed pass changes which matches the
    // parser picks, so on data with structure to find the two settings do not
    // emit the same bytes. Asserting they differ is what proves the setting
    // arrived; which one is smaller is a per-input tradeoff, not a contract.
    let payload = sorted_kv_payload(16 * 1024);

    let seeded = ZstdProvider::compress(&payload, 22, true).expect("seeded");
    let single = ZstdProvider::compress(&payload, 22, false).expect("single-pass");

    assert_ne!(
        seeded, single,
        "the two-pass seed must change the emitted frame at level 22",
    );
}

#[test]
fn the_seed_setting_is_ignored_below_level_19() {
    // Only levels 19-22 select btultra2, so the flag has nothing to switch
    // below that: the same bytes must come out either way, which is what
    // keeps a deployment that turns it off from quietly changing its L3
    // blocks as well.
    let payload = sorted_kv_payload(16 * 1024);

    for level in [1, 3, 9, 18] {
        let seeded = ZstdProvider::compress(&payload, level, true).expect("seeded");
        let single = ZstdProvider::compress(&payload, level, false).expect("single-pass");
        assert_eq!(
            seeded, single,
            "level {level} does not use btultra2, so the seed flag must not change its output",
        );
    }
}

#[test]
fn the_compressor_cache_key_ignores_the_seed_below_level_19() {
    // The caches key on the strategy a compressor was built with, not on the
    // setting that asked for it. Below 19 both settings build the identical
    // compressor, so keying on the setting would throw one away (and, on the
    // dictionary path, re-attach the dictionary) every time two jobs carrying
    // different snapshots of it alternate on a worker thread.
    for level in [1, 3, 9, 18] {
        assert!(
            !builds_a_single_pass_compressor(level, false),
            "level {level} selects no btultra2, so there is no strategy to override",
        );
        assert_eq!(
            builds_a_single_pass_compressor(level, true),
            builds_a_single_pass_compressor(level, false),
            "level {level} must map both settings onto one cache entry",
        );
    }

    for level in [19, 20, 22] {
        assert!(
            builds_a_single_pass_compressor(level, false),
            "level {level} runs the seed unless the strategy is overridden",
        );
        assert!(
            !builds_a_single_pass_compressor(level, true),
            "and keeps it when the setting is on",
        );
    }
}

/// A thread's compressor takes another dictionary at the same level without
/// being rebuilt, as each blob file brings its own. Whatever it held before,
/// a frame must be the one a fresh compressor writes for that dictionary and
/// level: anything the previous dictionary left behind (its primed match
/// state, the entropy tables a finalized dictionary lends) would change the
/// bytes, and a frame read against the wrong history decodes to garbage.
/// Covered for every strategy class the levels select (fast, dfast, lazy,
/// single-pass `btultra`, two-pass `btultra2`), with a finalized dictionary
/// among raw-content ones.
#[test]
fn a_compressor_changing_dictionaries_writes_each_frame_under_its_own() {
    let content = |seed: u32| -> Vec<u8> {
        (0..4 * 1024_u32)
            // The seed after the shift: the two differ at every byte, so a
            // value matches only its own.
            .map(|i| {
                (i.wrapping_mul(2_654_435_761) >> 13)
                    .wrapping_add(seed)
                    .to_le_bytes()[0]
            })
            .collect()
    };
    let (first, second) = (content(1), content(2));
    let dicts = [
        ZstdDictionary::new(&first),
        ZstdDictionary::new(&second),
        ZstdDictionary::new(DICT),
    ];
    // Each raw-content value is a slice of its dictionary, so it compresses
    // to a match only under that one.
    let values = [&first[1_000..1_300], &second[2_000..2_300], PLAINTEXT];
    let order = [0, 1, 0, 2, 1, 1, 2, 0, 2];

    // (level, two-pass seed): 19 without the seed is the single-pass build.
    for (level, two_pass_seed) in [(1, true), (3, true), (9, true), (19, false), (22, true)] {
        for &at in &order {
            let (dict, value) = (&dicts[at], values[at]);
            let frame = ZstdProvider::compress_with_dict(value, level, dict, two_pass_seed)
                .expect("compress");
            // A new thread starts with no compressor, so this one is built
            // for the dictionary alone.
            let fresh = std::thread::scope(|scope| {
                scope
                    .spawn(|| ZstdProvider::compress_with_dict(value, level, dict, two_pass_seed))
                    .join()
                    .expect("fresh thread")
            })
            .expect("fresh compress");
            assert_eq!(
                frame, fresh,
                "level {level}, dictionary {at}: a reused compressor writes the fresh frame"
            );
            if at < 2 {
                assert!(
                    frame.len() < value.len() / 2,
                    "level {level}, dictionary {at}: matched its dictionary"
                );
            }
            let back = ZstdProvider::decompress_with_dict(&frame, dict, value.len() + 1)
                .expect("decompress");
            assert_eq!(back, value, "level {level}, dictionary {at}");
            let other = &dicts[(at + 1) % dicts.len()];
            assert!(
                ZstdProvider::decompress_with_dict(&frame, other, value.len() + 1).is_err(),
                "level {level}, dictionary {at}: another dictionary refuses the frame"
            );
        }
    }
}

#[test]
fn a_single_pass_dictionary_frame_round_trips() {
    // The dictionary path configures its own compressor, so the setting has
    // to reach that one too.
    let dict = ZstdDictionary::new(DICT);
    let frame = ZstdProvider::compress_with_dict(PLAINTEXT, 22, &dict, false).expect("single-pass");
    let back =
        ZstdProvider::decompress_with_dict(&frame, &dict, PLAINTEXT.len() + 1).expect("decompress");
    assert_eq!(back, PLAINTEXT);
}
