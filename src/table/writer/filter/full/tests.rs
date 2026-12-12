// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::FullFilterWriter;
use crate::{config::BloomConstructionPolicy, prefix::PrefixExtractor};
use alloc::sync::Arc;

type W = std::io::Cursor<Vec<u8>>;

struct UpToColon;

impl PrefixExtractor for UpToColon {
    fn name(&self) -> &'static str {
        "up-to-colon"
    }

    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        let end = key.iter().position(|b| *b == b':').map_or(0, |i| i + 1);
        Box::new(key.get(..end).into_iter())
    }
}

/// Under page ECC the filter bytes are framed with their parity into a
/// second buffer while the first is still held, so the peak counts both.
#[cfg(feature = "page_ecc")]
#[test]
fn a_filter_with_parity_counts_its_framed_copy() -> crate::Result<()> {
    use super::FilterWriter;
    let fill = |writer: &mut FullFilterWriter| -> crate::Result<u64> {
        for i in 0..1_000 {
            let key: crate::UserKey = format!("{i:04}").into_bytes().into();
            FilterWriter::<W>::register_key(writer, &key, crate::hash::hash64(&key))?;
        }
        Ok(FilterWriter::<W>::finish_scratch_bytes(writer))
    };
    let plain = fill(&mut FullFilterWriter::new(
        BloomConstructionPolicy::default(),
    ))?;
    let mut with_parity = FullFilterWriter::new(BloomConstructionPolicy::default());
    with_parity.ecc = Some(crate::table::block::EccParams::RS_4_2);
    let parity = fill(&mut with_parity)?;
    assert!(parity > plain, "{parity} with parity, {plain} without");
    Ok(())
}

/// Sorted keys sharing a prefix are adjacent, so the prefix is buffered once
/// for the run of them: 1000 keys under one prefix buffer 1000 key hashes and
/// one prefix hash, not a prefix hash per key.
#[test]
fn a_prefix_shared_by_adjacent_keys_is_buffered_once() -> crate::Result<()> {
    let mut writer = FullFilterWriter::new(BloomConstructionPolicy::default());
    writer.prefix_extractor = Some(Arc::new(UpToColon));
    for i in 0..1_000 {
        let key: crate::UserKey = format!("p:{i:04}").into_bytes().into();
        super::FilterWriter::<W>::register_key(&mut writer, &key, crate::hash::hash64(&key))?;
    }
    assert_eq!(writer.bloom_hash_buffer.len(), 1_001);
    Ok(())
}

/// The key up to its colon, after its first byte when the key runs two bytes
/// or more past the colon: the shared prefix moves to another place in the
/// sequence from one key to the next.
struct ColonAfterFirstByte;

impl PrefixExtractor for ColonAfterFirstByte {
    fn name(&self) -> &'static str {
        "colon-after-first-byte"
    }

    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        let Some(colon) = key.iter().position(|b| *b == b':') else {
            return Box::new(core::iter::empty());
        };
        let first = key.get(..1).filter(|_| key.len() > colon + 2);
        Box::new(first.into_iter().chain(key.get(..=colon)))
    }
}

/// A prefix the previous key emitted is not buffered again for the next key
/// wherever it falls in the next key's sequence: `ab:1` then `ab:12` buffer
/// the two key hashes, `ab:` once and `a`, not `ab:` a second time because it
/// moved from first to second.
#[test]
fn a_shared_prefix_is_buffered_once_when_it_moves_in_the_sequence() -> crate::Result<()> {
    let mut writer = FullFilterWriter::new(BloomConstructionPolicy::default());
    writer.prefix_extractor = Some(Arc::new(ColonAfterFirstByte));
    for key in ["ab:1", "ab:12"] {
        let key: crate::UserKey = key.as_bytes().into();
        super::FilterWriter::<W>::register_key(&mut writer, &key, crate::hash::hash64(&key))?;
    }
    assert_eq!(writer.bloom_hash_buffer.len(), 4);
    Ok(())
}

/// Every byte prefix of a key is a token.
struct AllPrefixes;

impl PrefixExtractor for AllPrefixes {
    fn name(&self) -> &'static str {
        "all-prefixes"
    }

    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        Box::new((1..=key.len()).filter_map(|end| key.get(..end)))
    }
}

/// The previous key's prefix hashes stay held until `finish`, one per token
/// position: the held bytes count them besides the buffered hashes.
#[test]
fn the_previous_prefixes_are_held() -> crate::Result<()> {
    let mut writer = FullFilterWriter::new(BloomConstructionPolicy::default());
    writer.prefix_extractor = Some(Arc::new(AllPrefixes));
    let key: crate::UserKey = vec![b'k'; 10_000].into();
    super::FilterWriter::<W>::register_key(&mut writer, &key, crate::hash::hash64(&key))?;
    let word = core::mem::size_of::<u64>();
    let held = (writer.bloom_hash_buffer.capacity() + writer.previous_prefixes.capacity()) * word;
    assert_eq!(super::FilterWriter::<W>::held_bytes(&writer), held as u64);
    Ok(())
}

/// Three tokens of one set for an even key, of another for an odd one: none
/// is a prefix of its key, so a token comes back after every gap.
struct AlternatingTokens;

impl PrefixExtractor for AlternatingTokens {
    fn name(&self) -> &'static str {
        "alternating-tokens"
    }

    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        const EVEN: [&[u8]; 3] = [b"e1", b"e2", b"e3"];
        const ODD: [&[u8]; 3] = [b"o1", b"o2", b"o3"];
        let odd = key.last().is_some_and(|b| b % 2 == 1);
        Box::new((if odd { ODD } else { EVEN }).into_iter())
    }
}

/// The filter a writer writes stays within the bytes its estimates count when
/// its extractor emits a token again after a gap: 1000 keys alternating
/// between two sets of three tokens leave 4000 hashes buffered, of which the
/// filter is built over the 1006 distinct ones.
#[test]
fn a_token_emitted_again_after_a_gap_stays_within_the_estimate() -> crate::Result<()> {
    use super::FilterWriter;
    let mut writer: Box<dyn FilterWriter<W>> =
        Box::new(FullFilterWriter::new(BloomConstructionPolicy::default()));
    writer = writer
        .use_table_id(7)
        .set_prefix_extractor(Some(Arc::new(AlternatingTokens) as Arc<dyn PrefixExtractor>));
    let mut last_key = None;
    for i in 0..1_000 {
        let key: crate::UserKey = format!("{i:04}").into_bytes().into();
        writer.register_key(&key, crate::hash::hash64(&key))?;
        last_key = Some(key);
    }
    let estimate = writer.finish_output_bytes();
    let mut file = crate::sfa::Writer::from_writer(crate::checksum::ChecksummedWriter::new(
        std::io::Cursor::new(Vec::new()),
    ));
    file.start("data")?;
    let output = writer.finish(&mut file, last_key.as_ref())?;
    assert_eq!(output.hashes, 1_006, "1000 keys and six tokens");
    let written = file.get_mut().get_ref().get_ref().len() as u64;
    assert!(
        written <= estimate,
        "{written} filter bytes written against an estimate of {estimate}"
    );
    Ok(())
}
