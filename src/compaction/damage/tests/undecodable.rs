//! Blob frames whose checksums hold over bytes that do not decode.

use super::*;
use crate::CompressionType;
use crate::vlog::blob_file::frame::{FRAME_HEADER_LEN, chunk_checksum, parse_header, reseal};
use test_log::test;

/// Fills the payload `i` reads with bytes its codec refuses, sealed as if they
/// had been written so.
fn garble_payload(scene: &Scene, i: u32, frames: Frames) {
    let (file, frame) = frame_of(scene.tree(), i).expect("a separated value");
    let version = scene.tree().current_version();
    let blob = version.blob_files.get(file).unwrap();
    let mut bytes = read_file(&*scene.fs, blob.path());
    let span = |frame| {
        let (start, end) = blob.frame_span(frame).unwrap();
        usize::try_from(start).unwrap()..usize::try_from(end).unwrap()
    };
    if matches!(frames, Frames::Chunked) {
        // The first chunk, and its checksum in the table of its head.
        let chunk = &mut bytes[span(frame + 1)];
        chunk.fill(0xFF);
        let checksum = chunk_checksum(chunk);
        let head = &mut bytes[span(frame)];
        let entries_len = parse_header(head).unwrap().entries_len as usize;
        let row = FRAME_HEADER_LEN + entries_len + 8;
        assert_eq!(head[row + 4], 0, "self-check: the chunk is compressed");
        head[row + 5..row + 21].copy_from_slice(&checksum.to_le_bytes());
        reseal(head);
    } else {
        let single = &mut bytes[span(frame)];
        let header = parse_header(single).unwrap();
        assert!(!header.is_raw(), "self-check: the value is compressed");
        single[FRAME_HEADER_LEN + header.entries_len as usize..].fill(0xFF);
        reseal(single);
    }
    write_file(&*scene.fs, blob.path(), &bytes);
}

/// A relocation copies a frame as stored, so one that does not decode would go
/// on into the new file with its checksum intact: it is recorded as lost.
#[test]
fn relocation_of_a_frame_that_does_not_decode_records_its_value_as_lost() -> crate::Result<()> {
    for frames in [Frames::Single, Frames::Chunked] {
        let mut scene = Scene::new(move |fs| {
            frames
                .config(fs, Layout::Row)
                .blob_compression(CompressionType::Lz4)
        })?;
        let mut write = |keys: &mut dyn Iterator<Item = u32>| {
            for i in keys {
                let value = vec![i.to_le_bytes()[0]; frames.value_len()];
                let seqno = scene.seqno;
                scene.tree().insert(key(i), value.clone(), seqno);
                scene.note(i, Some(value));
                scene.seqno += 1;
            }
            scene.flush()
        };
        write(&mut (0..KEYS))?;
        write(&mut (0..KEYS).filter(|i| i % 4 < 2))?;
        scene.compact_all()?;
        garble_payload(&scene, 102, frames);

        let lost = BTreeSet::from([102]);
        assert_eq!(scene.compact_all()?.damage_recorded, 1, "{frames:?}");
        scene.check(SeqNo::MAX, &lost)?;
        scene.reopen()?;
        scene.check(SeqNo::MAX, &lost)?;
    }
    Ok(())
}
