use super::*;
use test_log::test;

/// A tree that holds no dictionary: what recovery pins on a blob file whose
/// codec names none. Every test here writes uncompressed blobs.
#[cfg(zstd_any)]
fn no_dicts() -> crate::compression::ZstdDictionaries {
    crate::compression::ZstdDictionaries::new()
}

#[test]
fn vlog_recovery_missing_blob_file_returns_unrecoverable() {
    // Manifest says blob id=0 exists, but the blobs folder is empty.
    // Recovery should fail with Unrecoverable because blob_files.len() < ids.len().
    let dir = tempfile::tempdir().unwrap();
    let result = recover_blob_files(
        dir.path(),
        &[(0, Checksum::from_raw(0), 0)],
        0,
        None,
        &(Arc::new(crate::fs::StdFs) as Arc<dyn crate::fs::Fs>),
        #[cfg(zstd_any)]
        &no_dicts(),
    );
    assert!(matches!(result, Err(crate::Error::Unrecoverable)));
}

#[test]
fn vlog_recovery_nonexistent_folder_no_ids_returns_empty() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("no_such_dir");
    let (blob_files, orphans) = recover_blob_files(
        &missing,
        &[],
        0,
        None,
        &(Arc::new(crate::fs::StdFs) as Arc<dyn crate::fs::Fs>),
        #[cfg(zstd_any)]
        &no_dicts(),
    )
    .unwrap();
    assert!(blob_files.is_empty());
    assert_eq!(orphans, Vec::<std::path::PathBuf>::new());
}

#[test]
fn vlog_recovery_nonexistent_folder_with_ids_returns_unrecoverable() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("no_such_dir");
    let result = recover_blob_files(
        &missing,
        &[(0, Checksum::from_raw(0), 0)],
        0,
        None,
        &(Arc::new(crate::fs::StdFs) as Arc<dyn crate::fs::Fs>),
        #[cfg(zstd_any)]
        &no_dicts(),
    );
    assert!(matches!(result, Err(crate::Error::Unrecoverable)));
}

/// A crashed manifest repair leaves its in-progress salvage copy behind. It
/// is published by an atomic rename, so a surviving one was never referenced
/// by any manifest: recovery must sweep it like any other orphan rather than
/// abort on a name that is not a blob id, which would leave the tree
/// unopenable until an operator intervened.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn vlog_recovery_sweeps_a_crashed_salvage_copy() {
    let dir = tempfile::tempdir().unwrap();
    let leftover = dir.path().join("7.salvage-tmp");
    std::fs::write(&leftover, b"partial salvage copy").unwrap();

    let (blob_files, orphans) = recover_blob_files(
        dir.path(),
        &[],
        0,
        None,
        &(Arc::new(crate::fs::StdFs) as Arc<dyn crate::fs::Fs>),
        #[cfg(zstd_any)]
        &no_dicts(),
    )
    .expect("a repair's own leftover must not make the tree unopenable");

    assert!(blob_files.is_empty(), "the leftover is not a blob file");
    assert_eq!(orphans, vec![leftover], "it is swept as an orphan");
}

#[test]
fn recover_blob_file_on_non_blob_file_errors() {
    // A file that is not a valid blob (no SFA trailer / `meta` section) must
    // surface an error instead of producing a bogus BlobFile, so the repair
    // caller can report it and skip it rather than wiring corruption into the
    // rebuilt manifest.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("000042");
    std::fs::write(&path, b"this is not a blob file").unwrap();

    let fs: Arc<dyn crate::fs::Fs> = Arc::new(crate::fs::StdFs);
    let result = recover_blob_file(
        path.as_path(),
        42,
        Checksum::from_raw(0),
        0,
        &fs,
        #[cfg(zstd_any)]
        &no_dicts(),
    );
    // `BlobFile` is not `Debug`, so assert on the boolean rather than the value.
    assert!(result.is_err(), "recovering a non-blob file must fail");
}

/// A blob file of this layout missing its frame index, or missing its
/// metadata, is damage the recovery reports, never a file it opens.
#[test]
fn a_blob_file_missing_a_section_is_unrecoverable() -> crate::Result<()> {
    let fs: Arc<dyn crate::fs::Fs> = Arc::new(crate::fs::StdFs);
    for section in [&b"frames"[..], b"meta"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("7");
        let mut writer = blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?;
        writer.write(b"key", 0, b"value")?;
        let (_, checksum, _) = writer.finish()?;
        crate::test_forge::forge_section_omitted(&path, section)?;

        let result = recover_blob_file(
            path.as_path(),
            7,
            checksum,
            0,
            &fs,
            #[cfg(zstd_any)]
            &no_dicts(),
        );
        assert!(
            matches!(result, Err(crate::Error::Unrecoverable)),
            "a file without its {} section",
            String::from_utf8_lossy(section),
        );
    }
    Ok(())
}

/// A stored dictionary whose section runs past the file is damage, refused
/// before a buffer is sized from its length, as the frame index is.
#[cfg(zstd_any)]
#[test]
fn a_file_dictionary_running_past_the_file_is_unrecoverable() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?
        .use_compression(crate::CompressionType::Zstd(3))
        .use_file_dictionary(4 * 1024);
    for i in 0..2_000u32 {
        let value = format!("record {i:08} status=ok region=eu-west ").repeat(4);
        writer.write(format!("k{i:06}").as_bytes(), 0, value.as_bytes())?;
    }
    writer.finish()?;
    let file_len = std::fs::metadata(&path)?.len();
    crate::test_forge::forge_section_len(&path, b"dict", file_len + 4096)?;

    let file = crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    let (meta, _) = read_meta_and_frames(&*file, 7)?;
    assert!(matches!(
        read_file_dictionary(&*file, &meta),
        Err(crate::Error::Unrecoverable)
    ));
    Ok(())
}

/// A file holding its own dictionary is opened alone with it, whatever
/// dictionaries the caller has; read under metadata whose codec names no such
/// dictionary, the stored one is refused as damage.
#[cfg(zstd_any)]
#[test]
fn a_file_dictionary_is_taken_only_as_its_codec_names_it() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?
        .use_compression(crate::CompressionType::Zstd(3))
        .use_file_dictionary(4 * 1024);
    for i in 0..2_000u32 {
        let value = format!("record {i:08} status=ok region=eu-west ").repeat(4);
        writer.write(format!("k{i:06}").as_bytes(), 0, value.as_bytes())?;
    }
    let (_, checksum, _) = writer.finish()?;

    let fs: Arc<dyn crate::fs::Fs> = Arc::new(crate::fs::StdFs);
    let file = recover_blob_file(path.as_path(), 7, checksum, 0, &fs, &no_dicts())?;
    assert!(file.0.dictionary_in_file);
    let dict = file.0.zstd_dictionary.as_ref().unwrap();
    assert!(matches!(
        file.0.meta.compression,
        crate::CompressionType::ZstdDict { dict_id, .. } if dict_id == dict.id()
    ));

    let handle = crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    let (mut meta, _) = read_meta_and_frames(&*handle, 7)?;
    meta.compression = crate::CompressionType::Zstd(3);
    assert!(matches!(
        read_file_dictionary(&*handle, &meta),
        Err(crate::Error::Unrecoverable)
    ));
    Ok(())
}

/// A frame index the table of contents says runs past the file is damage the
/// open reports, before anything is sized from the length it names.
#[test]
fn a_frame_index_running_past_the_file_is_unrecoverable() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?;
    writer.write(b"key", 0, b"value")?;
    writer.finish()?;
    crate::test_forge::forge_section_len(&path, b"frames", u64::MAX / 2)?;

    let file = crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    assert!(matches!(
        read_meta_and_frames(&*file, 7),
        Err(crate::Error::Unrecoverable)
    ));
    Ok(())
}

/// A frame index that checks but does not span the data section, its last
/// frame running far past the file, is damage the open reports: no read is
/// ever sized from a span it names.
#[test]
fn a_frame_index_off_the_data_section_is_unrecoverable() -> crate::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?;
    writer.write(b"key", 0, b"value")?;
    writer.finish()?;
    let (index_pos, starts) = {
        let reader = crate::sfa::Reader::new(&path)?;
        let (pos, len) = reader
            .toc()
            .section(b"frames")
            .map_or_default(|s| (s.pos(), s.len()));
        let bytes = std::fs::read(&path)?;
        let at = usize::try_from(pos).unwrap_or_default();
        let len = usize::try_from(len).unwrap_or_default();
        let starts =
            blob_file::writer::decode_frame_index(bytes.get(at..at + len).unwrap_or_default())?;
        (pos, starts)
    };
    let frames: Vec<u64> = starts.iter().copied().take(starts.len() - 1).collect();
    let index = blob_file::writer::encode_frame_index(&frames, 1 << 40);
    {
        let mut file = std::fs::OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(index_pos))?;
        file.write_all(&index)?;
    }

    let file = crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    assert!(matches!(
        read_meta_and_frames(&*file, 7),
        Err(crate::Error::Unrecoverable)
    ));
    Ok(())
}

/// A frame the index marks as a chunk though no head before it lists one is
/// refused: skipped as a chunk, it would never be read, and the check would
/// pass a file whose frame there is damaged. Guards against an index whose
/// marks and heads disagree reaching the open unchecked.
#[test]
fn a_chunk_mark_no_head_lists_fails_the_frame_check() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = blob_file::writer::Writer::one_frame_each(&path, 7, 0, &crate::fs::StdFs)?;
    writer.write(b"a", 1, &[b'x'; 64])?;
    writer.write(b"b", 2, &[b'y'; 64])?;
    writer.finish()?;

    let file = crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    let (_, frames) = read_meta_and_frames(&*file, 7)?;
    verify_frames(&*file, &frames)?;
    drop(file);

    // The second frame stays whole, and an index marks it as a chunk of
    // nothing: only the mark can fail the check.
    let orphan = blob_file::writer::FrameIndex::new(frames.to_vec(), alloc::vec![1 << 1]);

    let file = crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    assert!(
        verify_frames(&*file, &orphan).is_err(),
        "a marked frame no head lists is refused"
    );
    Ok(())
}

/// An index that holds no frame, or that ends before the chunks its head
/// lists, is refused rather than checked as far as it goes. Guards against a
/// head whose chunks the index lost passing the frame check unread.
#[test]
fn an_index_short_of_its_frames_fails_the_frame_check() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let mut writer = blob_file::writer::Writer::one_frame_each(&path, 7, 0, &crate::fs::StdFs)?;
    // Past the default chunk size: a head and its chunks.
    writer.write(b"a", 1, &alloc::vec![b'x'; 600 * 1024])?;
    writer.finish()?;

    let file = crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    let (_, frames) = read_meta_and_frames(&*file, 7)?;
    verify_frames(&*file, &frames)?;
    let [head, first_chunk, ..] = frames[..] else {
        panic!("self-check: a head and its chunks");
    };

    let empty = blob_file::writer::FrameIndex::new(Vec::new(), Vec::new());
    assert!(
        matches!(
            verify_frames(&*file, &empty),
            Err(crate::Error::InvalidHeader("BlobFile"))
        ),
        "an index without a frame"
    );
    let Some(&end) = frames.last() else {
        panic!("self-check: the data end");
    };
    let sentinel_only = blob_file::writer::FrameIndex::new(alloc::vec![end], Vec::new());
    assert!(
        matches!(
            verify_frames(&*file, &sentinel_only),
            Err(crate::Error::InvalidHeader("BlobFile"))
        ),
        "an index of the data end alone"
    );
    // The head's first chunk not marked as one: a reader would take it for a
    // frame of its own.
    let unmarked = blob_file::writer::FrameIndex::new(frames.to_vec(), Vec::new());
    assert!(
        matches!(
            verify_frames(&*file, &unmarked),
            Err(crate::Error::InvalidHeader("BlobFile"))
        ),
        "a listed chunk the index does not mark"
    );
    let headless = blob_file::writer::FrameIndex::new(alloc::vec![head, first_chunk], Vec::new());
    assert!(
        matches!(
            verify_frames(&*file, &headless),
            Err(crate::Error::InvalidHeader("BlobFile"))
        ),
        "an index ending before the head's chunks"
    );
    Ok(())
}

/// A file that counts the reads made of it and the ranges they asked for.
struct ReadCounted {
    inner: alloc::boxed::Box<dyn crate::fs::FsFile>,
    ranges: std::sync::Mutex<Vec<(u64, usize)>>,
}

impl ReadCounted {
    fn ranges(&self) -> Vec<(u64, usize)> {
        self.ranges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl std::io::Read for ReadCounted {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf)
    }
}

impl std::io::Write for ReadCounted {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl std::io::Seek for ReadCounted {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(pos)
    }
}

impl crate::fs::FsFile for ReadCounted {
    fn sync_all(&self) -> crate::io::Result<()> {
        self.inner.sync_all()
    }

    fn sync_data(&self) -> crate::io::Result<()> {
        self.inner.sync_data()
    }

    fn metadata(&self) -> crate::io::Result<crate::fs::FsMetadata> {
        self.inner.metadata()
    }

    fn set_len(&self, size: u64) -> crate::io::Result<()> {
        self.inner.set_len(size)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> crate::io::Result<usize> {
        self.ranges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((offset, buf.len()));
        self.inner.read_at(buf, offset)
    }

    fn lock_exclusive(&self) -> crate::io::Result<()> {
        self.inner.lock_exclusive()
    }
}

/// An open reads a blob file's end, its table of contents, metadata, frame
/// index and the dictionary it stores of its own, in one request, and reads
/// no range twice. Guards an open against the request per section, and the
/// trailer and table of contents read again for each, that made it a dozen
/// seeks on rotating storage.
#[test]
fn an_open_reads_a_blob_files_end_in_one_request() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("7");
    let writer = blob_file::writer::Writer::new(&path, 7, 0, &crate::fs::StdFs)?;
    #[cfg(zstd_any)]
    let writer = writer
        .use_compression(crate::CompressionType::Zstd(3))
        .use_file_dictionary(4 * 1024);
    let mut writer = writer;
    for i in 0..2_000u32 {
        let value = format!("record {i:08} status=ok region=eu-west ").repeat(4);
        writer.write(format!("k{i:06}").as_bytes(), 0, value.as_bytes())?;
    }
    writer.finish()?;

    let file = ReadCounted {
        inner: crate::fs::StdFs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?,
        ranges: std::sync::Mutex::new(Vec::new()),
    };
    let (meta, frames, dict) = read_blob_tail(&file, 7)?;
    assert_eq!(meta.id, 7);
    assert!(frames.len() > 1, "the frames of 2 000 values");
    #[cfg(zstd_any)]
    assert!(dict.is_some(), "the dictionary the file stores");
    #[cfg(not(zstd_any))]
    let () = dict;
    assert_eq!(file.ranges().len(), 1, "one request: {:?}", file.ranges());
    Ok(())
}

/// The views a tight-space relocation restricts a blob file to one after
/// another punch only above what the view before finished, from the aligned
/// edge under it, instead of the whole relocated prefix on every slice.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn successive_blob_views_punch_only_above_what_the_last_one_finished() -> crate::Result<()> {
    use crate::fs::{FaultFs, Fs, MemFs};

    let memfs = MemFs::new();
    let root = std::path::absolute("/blobs")?;
    memfs.create_dir_all(&root)?;
    let path = root.join("0");
    {
        let fs_dyn: Arc<dyn Fs> = Arc::new(memfs.clone());
        let mut w = super::blob_file::writer::Writer::one_frame_each(path.clone(), 0, 0, &*fs_dyn)?;
        for i in 0..3_000u32 {
            w.write(
                format!("k{i:06}").as_bytes(),
                u64::from(i) + 1,
                &[b'x'; 200],
            )?;
        }
        w.finish()?;
    }
    // Two slices' frontiers: the ends of the 1000th and the 2000th frame.
    let frame_end = |n: usize| -> crate::Result<u64> {
        Ok(super::BlobFileScanner::new(&path, &memfs, 0)?
            .nth(n)
            .expect("frame")?
            .frame_end)
    };
    let (f1, f2) = (frame_end(999)?, frame_end(1_999)?);

    let fault = FaultFs::new(memfs.clone());
    let injector = fault.injector();
    let fs: Arc<dyn Fs> = Arc::new(fault);
    let first = recover_blob_file(
        &path,
        0,
        Checksum::from_raw(0),
        0,
        &fs,
        #[cfg(zstd_any)]
        &no_dicts(),
    )?;
    let (second, _) = first.reopen_restricted(f1, false)?;
    first.mark_punch_on_drop(f1);
    drop(first);
    let (third, _) = second.reopen_restricted(f2, false)?;
    second.mark_punch_on_drop(f2);
    drop(second);
    drop(third);

    let punches = injector.punches_for(&path.to_string_lossy());
    let floor = f1 - f1 % crate::table::PUNCH_ALIGN;
    let [(first_start, first_len), (second_start, second_len)] = punches[..] else {
        panic!("one punch per view: {punches:?}");
    };
    assert_eq!(
        f1,
        first_start + first_len,
        "the first view punched up to its frontier"
    );
    assert_eq!(
        (first_start.max(floor), f2),
        (second_start, second_start + second_len),
        "the second view punched from the aligned edge under the first one's frontier",
    );
    Ok(())
}

/// The blob twin of the table-prefix rule: a reclaim whose link probe cannot
/// answer (or that reports a COMPLETED checkpoint's surviving link) while the
/// deletion pause is inactive must be RETAINED for `retry_pending_reclaims`,
/// not discarded — the dropping view holds the only record of the reclaim,
/// and nothing else would ever free the consumed prefix once it is gone.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn blob_punch_on_drop_retains_the_reclaim_when_the_link_probe_cannot_answer() -> crate::Result<()> {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;

    let memfs = MemFs::new();
    let root = std::path::absolute("/blobs")?;
    memfs.create_dir_all(&root)?;
    let path = root.join("0");
    {
        let fs_dyn: Arc<dyn Fs> = Arc::new(memfs.clone());
        let mut w = super::blob_file::writer::Writer::one_frame_each(path.clone(), 0, 0, &*fs_dyn)?;
        w.write(b"a", 1, &[b'x'; 64])?;
        w.write(b"b", 2, &[b'y'; 64])?;
        w.finish()?;
    }
    // The consumed prefix ends where the second frame begins.
    let first_frame_end = super::BlobFileScanner::new(&path, &memfs, 0)?
        .next()
        .expect("first frame")?
        .frame_end;

    let fault = FaultFs::new(memfs.clone());
    let injector = fault.injector();
    injector.arm(FaultRule::new(
        FaultOp::HardLinkCount,
        Fault::Error(ErrorKind::PermissionDenied),
    ));
    let fs: Arc<dyn Fs> = Arc::new(fault);

    let blob = recover_blob_file(
        &path,
        0,
        Checksum::from_raw(0),
        0,
        &fs,
        #[cfg(zstd_any)]
        &no_dicts(),
    )?;
    let pause = crate::deletion_pause::DeletionPause::new_shared();
    blob.install_deletion_pause(Arc::clone(&pause));
    blob.mark_punch_on_drop(first_frame_end);
    drop(blob);

    assert!(
        pause.has_pending_reclaims(),
        "a blob reclaim whose link probe cannot answer must be retained for a \
         retry, not discarded",
    );

    // The probe recovers (the checkpoint is gone): the retry finishes the
    // reclaim.
    injector.clear();
    pause.retry_pending_reclaims();
    assert!(
        !pause.has_pending_reclaims(),
        "an exclusively-owned blob file's retained reclaim is finished by the retry",
    );
    let data_start = {
        let mut file = memfs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("blob file has a data section")
            .pos()
    };
    let punched_len = usize::try_from(first_frame_end - data_start).expect("small fixture");
    let file = memfs.open(&path, &crate::fs::FsOpenOptions::new().read(true))?;
    let prefix = crate::file::read_exact(&*file, data_start, punched_len)?;
    assert!(
        prefix.iter().all(|&b| b == 0),
        "the retried reclaim punches the consumed data prefix",
    );
    Ok(())
}

/// A blob file a pin lists keeps its bytes: a tight-space reclaim waits for the
/// pin, and a removal of a deleted view waits for it too.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_pinned_blob_file_waits_for_its_pin() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};

    let memfs = MemFs::new();
    let root = std::path::absolute("/blobs")?;
    memfs.create_dir_all(&root)?;
    let fs: Arc<dyn Fs> = Arc::new(memfs.clone());
    let write = |path: &std::path::Path| -> crate::Result<()> {
        let mut w = super::blob_file::writer::Writer::one_frame_each(path, 0, 0, &*fs)?;
        w.write(b"a", 1, &[b'x'; 64])?;
        w.write(b"b", 2, &[b'y'; 64])?;
        w.finish()?;
        Ok(())
    };
    let recover = |path: &std::path::Path, id| {
        recover_blob_file(
            path,
            id,
            Checksum::from_raw(0),
            0,
            &fs,
            #[cfg(zstd_any)]
            &no_dicts(),
        )
    };
    let pause = crate::deletion_pause::DeletionPause::new_shared();

    // The reclaim of a superseded view waits.
    let punched = root.join("0");
    write(&punched)?;
    let first_frame_end = super::BlobFileScanner::new(&punched, &memfs, 0)?
        .next()
        .expect("first frame")?
        .frame_end;
    let bytes = |path: &std::path::Path| -> crate::Result<Vec<u8>> {
        let file = memfs.open(path, &crate::fs::FsOpenOptions::new().read(true))?;
        let len = crate::fs::FsFile::metadata(&*file)?.len;
        Ok(crate::file::read_exact(&*file, 0, usize::try_from(len).unwrap_or(0))?.to_vec())
    };
    let original = bytes(&punched)?;
    let blob = recover(&punched, 0)?;
    blob.install_deletion_pause(Arc::clone(&pause));
    pause.pin_files(core::iter::once(punched.as_path()));
    blob.mark_punch_on_drop(first_frame_end);
    drop(blob);
    assert_eq!(
        bytes(&punched)?,
        original,
        "a pinned blob file keeps its bytes"
    );
    assert!(
        pause.has_pending_reclaims(),
        "the reclaim waits for the pin"
    );

    // The removal of a deleted view waits.
    let removed = root.join("1");
    write(&removed)?;
    let blob = recover(&removed, 1)?;
    blob.install_deletion_pause(Arc::clone(&pause));
    pause.pin_files(core::iter::once(removed.as_path()));
    blob.mark_as_deleted();
    drop(blob);
    assert!(memfs.exists(&removed)?, "a pinned blob file stays");

    pause.unpin_files([punched.as_path(), removed.as_path()].into_iter());
    assert!(!pause.has_pending_reclaims(), "the release ran the reclaim");
    assert!(memfs.punched_bytes() > 0, "and punched the consumed prefix");
    assert!(!memfs.exists(&removed)?, "and removed the deleted file");
    Ok(())
}

/// A deleted view of a pinned blob file retired while a checkpoint is open
/// stays after the checkpoint closes, until the pin drops.
#[test]
fn a_pinned_blob_file_outlives_an_open_checkpoint() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};

    let memfs = MemFs::new();
    let root = std::path::absolute("/blobs")?;
    memfs.create_dir_all(&root)?;
    let fs: Arc<dyn Fs> = Arc::new(memfs.clone());
    let path = root.join("0");
    {
        let mut w = super::blob_file::writer::Writer::new(&path, 0, 0, &*fs)?;
        w.write(b"a", 1, &[b'x'; 64])?;
        w.finish()?;
    }
    let blob = recover_blob_file(
        &path,
        0,
        Checksum::from_raw(0),
        0,
        &fs,
        #[cfg(zstd_any)]
        &no_dicts(),
    )?;
    let pause = crate::deletion_pause::DeletionPause::new_shared();
    blob.install_deletion_pause(Arc::clone(&pause));
    pause.pin_files(core::iter::once(path.as_path()));

    let checkpoint = pause.acquire();
    blob.mark_as_deleted();
    drop(blob);
    drop(checkpoint);
    assert!(memfs.exists(&path)?, "the pin still holds the file");

    pause.unpin_files(core::iter::once(path.as_path()));
    assert!(!memfs.exists(&path)?, "the pin's release removed it");
    Ok(())
}

/// Two directory entries of the SAME id — `0` beside a noncanonical `00`, what
/// a repair leaves when its post-commit removal of the displaced copy fails —
/// both match the manifest id and both used to be recovered. The version this
/// feeds keys by id, so directory order decided which one won: a copy whose
/// metadata parses but whose value frames rotted could replace the
/// authoritative blob and make reads fail. The manifest's checksum names one of
/// them, and that is the one that must survive.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
#[expect(clippy::indexing_slicing, reason = "test code")]
fn recovery_keeps_the_blob_copy_the_manifest_checksum_names() {
    use crate::fs::{Fs, MemFs};

    let memfs = MemFs::new();
    let fs: Arc<dyn Fs> = Arc::new(memfs.clone());
    let blobs = std::path::absolute("/blobs").expect("absolute");
    memfs.create_dir_all(&blobs).expect("mkdir");

    // The authoritative file, written through the real blob writer so its
    // metadata section and frames are genuine.
    let mut writer = crate::vlog::BlobFileWriter::new(
        crate::SequenceNumberCounter::default(),
        &blobs,
        0,
        None,
        Arc::clone(&fs),
    )
    .expect("writer");
    for i in 0..20u32 {
        writer
            .write(
                format!("k{i:04}").as_bytes(),
                u64::from(i) + 1,
                &[b'v'; 128],
            )
            .expect("write");
    }
    let written = writer.finish().expect("finish");
    assert_eq!(written.len(), 1, "one blob file");

    let authoritative = blobs.join("0");
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut memfs
            .open(&authoritative, &crate::fs::FsOpenOptions::new().read(true))
            .expect("open"),
        &mut bytes,
    )
    .expect("read");
    let checksum = Checksum::from_raw(
        crate::file::checksum_from_with_overrides(&*fs, &authoritative, 0, &[]).expect("digest"),
    );

    // The stale twin: same id (`00` parses to 0), one flipped byte in a frame.
    let mut rotted = bytes.clone();
    let Some(byte) = rotted.get_mut(64) else {
        panic!("the written blob reaches the flipped offset");
    };
    *byte ^= 0xFF;
    let mut f = memfs
        .open(
            &blobs.join("00"),
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )
        .expect("create twin");
    std::io::Write::write_all(&mut f, &rotted).expect("write twin");
    drop(f);

    let (recovered, orphans) = recover_blob_files(
        &blobs,
        &[(0, checksum, 0)],
        0,
        None,
        &fs,
        #[cfg(zstd_any)]
        &no_dicts(),
    )
    .expect("recover");
    assert_eq!(recovered.len(), 1, "one copy per id survives");
    assert_eq!(
        &*recovered[0].0.path, &*authoritative,
        "the copy whose digest matches the manifest is the one kept",
    );
    assert!(
        orphans.iter().any(|p| p.ends_with("00")),
        "the losing copy is reported as an orphan for the caller to sweep: {orphans:?}",
    );
}

/// Ranking a duplicate needs its digest, and a read that fails for reasons
/// outside the file — a refused mount, an exhausted allocator — is not a
/// mismatch. Scoring it as one drops the authoritative copy to the filename
/// tiebreak, and when that copy carries the alternate spelling the stale
/// canonical file wins and the healthy one is deleted as an orphan: permanent
/// loss from a fault a retry would clear.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_refused_digest_read_does_not_decide_the_blob_duplicate() {
    use crate::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};
    use crate::io::ErrorKind;

    let memfs = MemFs::new();
    let fault = FaultFs::new(memfs.clone());
    let injector = fault.injector();
    let fs: Arc<dyn Fs> = Arc::new(fault);
    let blobs = std::path::absolute("/blobs").expect("absolute");
    memfs.create_dir_all(&blobs).expect("mkdir");

    let mut writer = crate::vlog::BlobFileWriter::new(
        crate::SequenceNumberCounter::default(),
        &blobs,
        0,
        None,
        Arc::clone(&fs),
    )
    .expect("writer");
    for i in 0..20u32 {
        writer
            .write(
                format!("k{i:04}").as_bytes(),
                u64::from(i) + 1,
                &[b'v'; 128],
            )
            .expect("write");
    }
    assert_eq!(writer.finish().expect("finish").len(), 1, "one blob file");

    // The AUTHORITATIVE copy takes the alternate spelling; the canonical name
    // holds a rotted twin. Only the digest can tell them apart.
    let canonical = blobs.join("0");
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut memfs
            .open(&canonical, &crate::fs::FsOpenOptions::new().read(true))
            .expect("open"),
        &mut bytes,
    )
    .expect("read");
    let checksum = Checksum::from_raw(
        crate::file::checksum_from_with_overrides(&*fs, &canonical, 0, &[]).expect("digest"),
    );
    let authoritative = blobs.join("00");
    memfs.rename(&canonical, &authoritative).expect("rename");
    let mut rotted = bytes;
    let Some(byte) = rotted.get_mut(64) else {
        panic!("the written blob reaches the flipped offset");
    };
    *byte ^= 0xFF;
    let mut f = memfs
        .open(
            &canonical,
            &crate::fs::FsOpenOptions::new().write(true).create_new(true),
        )
        .expect("create twin");
    std::io::Write::write_all(&mut f, &rotted).expect("write twin");
    drop(f);

    // Refuse the SECOND open of the authoritative copy. The first is the
    // recovery walk reading its meta section; the second is the digest read
    // that ranks it against the twin — so the fault lands exactly on the
    // comparison, not before it.
    injector.arm(
        FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::PermissionDenied))
            .on_path(authoritative.display().to_string())
            .skip(1),
    );
    let result = recover_blob_files(
        &blobs,
        &[(0, checksum, 0)],
        0,
        None,
        &fs,
        #[cfg(zstd_any)]
        &no_dicts(),
    );
    injector.clear();

    assert!(
        matches!(result, Err(crate::Error::Io(ref e)) if e.kind() == ErrorKind::PermissionDenied),
        "a refused digest read must surface, not hand the id to the stale copy",
    );
    assert!(
        memfs.exists(&authoritative).expect("stat"),
        "the healthy copy must still be on disk for the retry",
    );
}

/// When an id has duplicates and NEITHER reproduces the manifest's checksum,
/// the filename is not a tiebreak, it is a guess between two wrong answers.
/// Acting on it opens the tree on the wrong generation and deletes the other
/// copy as an orphan, though the damaged authoritative file may still be
/// salvageable frame by frame. Recovery must refuse and leave that to a repair.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn recovery_refuses_when_no_blob_duplicate_matches_the_manifest() {
    use crate::fs::{Fs, MemFs};
    use std::io::Write;

    let memfs = MemFs::new();
    let fs: Arc<dyn Fs> = Arc::new(memfs.clone());
    let blobs = std::path::absolute("/blobs_no_match").expect("absolute");
    memfs.create_dir_all(&blobs).expect("mkdir");

    let mut writer = crate::vlog::BlobFileWriter::new(
        crate::SequenceNumberCounter::default(),
        &blobs,
        0,
        None,
        Arc::clone(&fs),
    )
    .expect("writer");
    for i in 0..20u32 {
        writer
            .write(
                format!("k{i:04}").as_bytes(),
                u64::from(i) + 1,
                &[b'v'; 128],
            )
            .expect("write");
    }
    assert_eq!(writer.finish().expect("finish").len(), 1, "one blob file");

    let canonical = blobs.join("0");
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut memfs
            .open(&canonical, &crate::fs::FsOpenOptions::new().read(true))
            .expect("open"),
        &mut bytes,
    )
    .expect("read");
    // The manifest's digest is of the UNTOUCHED file; both copies on disk then
    // differ from it (each flipped at a different offset), so neither can prove
    // authority.
    let checksum = Checksum::from_raw(
        crate::file::checksum_from_with_overrides(&*fs, &canonical, 0, &[]).expect("digest"),
    );
    for (path, at) in [(canonical.clone(), 64usize), (blobs.join("00"), 96usize)] {
        let mut damaged = bytes.clone();
        let Some(byte) = damaged.get_mut(at) else {
            panic!("the written blob reaches the flipped offset");
        };
        *byte ^= 0xFF;
        memfs.remove_file(&path).ok();
        let mut f = memfs
            .open(
                &path,
                &crate::fs::FsOpenOptions::new().write(true).create_new(true),
            )
            .expect("create copy");
        f.write_all(&damaged).expect("write copy");
    }

    let result = recover_blob_files(
        &blobs,
        &[(0, checksum, 0)],
        0,
        None,
        &fs,
        #[cfg(zstd_any)]
        &no_dicts(),
    );
    assert!(
        matches!(result, Err(crate::Error::Unrecoverable)),
        "with no copy matching the manifest, picking one by filename would open \
         the wrong generation and delete the other",
    );
}

/// Writes blob file 0 at `path` and returns the manifest digest of it: zstd
/// with a dictionary of its own when the build has zstd, so the file carries a
/// `dict` section to damage.
fn write_blob_zero(path: &std::path::Path) -> crate::Result<Checksum> {
    let writer = blob_file::writer::Writer::new(path, 0, 0, &crate::fs::StdFs)?;
    #[cfg(zstd_any)]
    let writer = writer
        .use_compression(crate::CompressionType::Zstd(3))
        .use_file_dictionary(4 * 1024);
    let mut writer = writer;
    for i in 0..2_000u32 {
        let value = format!("record {i:08} status=ok region=eu-west ").repeat(4);
        writer.write(format!("k{i:06}").as_bytes(), 0, value.as_bytes())?;
    }
    let (_, checksum, _) = writer.finish()?;
    Ok(checksum)
}

/// A second directory entry of the same id whose metadata or stored dictionary
/// is damaged is not the copy the manifest digested, so it must not stop the
/// open: the intact copy the digest names is recovered, and the damaged one is
/// an orphan.
#[test]
#[expect(clippy::indexing_slicing, reason = "test code")]
fn a_damaged_duplicate_blob_copy_does_not_stop_the_open() -> crate::Result<()> {
    let damages: Vec<&[u8]> = if cfg!(zstd_any) {
        vec![b"meta", b"dict"]
    } else {
        vec![b"meta"]
    };
    for section in damages {
        let dir = tempfile::tempdir()?;
        let authoritative = dir.path().join("0");
        let checksum = write_blob_zero(&authoritative)?;
        let twin = dir.path().join("00");
        std::fs::copy(&authoritative, &twin)?;
        if section == b"meta" {
            crate::test_forge::forge_section_omitted(&twin, b"meta")?;
        } else {
            let pos = crate::sfa::Reader::new(&twin)?
                .toc()
                .section(b"dict")
                .map_or_default(crate::sfa::TocEntry::pos);
            let mut bytes = std::fs::read(&twin)?;
            let at = usize::try_from(pos).unwrap_or_default() + 16;
            bytes[at] ^= 0xFF;
            std::fs::write(&twin, &bytes)?;
        }

        let (recovered, orphans) = recover_blob_files(
            dir.path(),
            &[(0, checksum, 0)],
            0,
            None,
            &(Arc::new(crate::fs::StdFs) as Arc<dyn crate::fs::Fs>),
            #[cfg(zstd_any)]
            &no_dicts(),
        )?;
        assert_eq!(recovered.len(), 1, "one copy per id survives");
        assert_eq!(
            &*recovered[0].0.path,
            &*authoritative,
            "the intact copy is kept beside a twin with a damaged {}",
            String::from_utf8_lossy(section),
        );
        assert_eq!(orphans, vec![twin], "the damaged twin is an orphan");
    }
    Ok(())
}

/// A damaged twin vouches for nothing: when the copy left beside it does not
/// reproduce the manifest's digest either, the open refuses as it does for two
/// readable copies that both mismatch, rather than taking the survivor.
#[test]
fn a_damaged_duplicate_blob_copy_does_not_vouch_for_a_mismatched_one() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let canonical = dir.path().join("0");
    let checksum = write_blob_zero(&canonical)?;
    let twin = dir.path().join("00");
    std::fs::copy(&canonical, &twin)?;
    crate::test_forge::forge_section_omitted(&twin, b"meta")?;
    // Rot a data byte of the readable copy: its metadata still parses, its
    // digest no longer matches.
    let data = crate::sfa::Reader::new(&canonical)?
        .toc()
        .section(b"data")
        .map_or_default(crate::sfa::TocEntry::pos);
    let mut bytes = std::fs::read(&canonical)?;
    let at = usize::try_from(data).unwrap_or_default() + 8;
    if let Some(byte) = bytes.get_mut(at) {
        *byte ^= 0xFF;
    }
    std::fs::write(&canonical, &bytes)?;

    let result = recover_blob_files(
        dir.path(),
        &[(0, checksum, 0)],
        0,
        None,
        &(Arc::new(crate::fs::StdFs) as Arc<dyn crate::fs::Fs>),
        #[cfg(zstd_any)]
        &no_dicts(),
    );
    assert!(matches!(result, Err(crate::Error::Unrecoverable)));
    Ok(())
}

/// A blob file's tight-space punch can be deferred by a checkpoint's hard link
/// exactly as a table's. That intent lives only in the running tree's queue, so
/// after a restart the manifest still recovers the blob with a positive
/// `live_data_start` while its consumed prefix stays allocated. Recovery
/// re-derives the table reclaims; it must re-derive the blob ones too.
#[test]
#[expect(clippy::expect_used, reason = "test code")]
fn a_reopen_reclaims_a_committed_blob_prefix() -> crate::Result<()> {
    use crate::fs::{Fs, MemFs};
    use crate::{AbstractTree, AnyTree, Config, KvSeparationOptions, SequenceNumberCounter};
    use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

    let memfs = Arc::new(MemFs::new());
    let root = std::path::absolute("/db_blob_reclaim")?;
    let config = || {
        Config::new(
            &root,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(memfs.clone())
        // Blocks of sixteen values when the file compresses, packed blocks
        // of about a hundred when it does not: more than one either way.
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .separation_threshold(64)
                .block_size(4096),
        ))
    };
    {
        let AnyTree::Blob(tree) = config().open()? else {
            panic!("expected Blob tree");
        };
        for i in 0..256u64 {
            tree.insert(format!("k{i:05}").as_bytes(), alloc::vec![b'v'; 256], i);
        }
        tree.flush_active_memtable(0)?;
    }

    let blobs = root.join("blobs");
    let blob = memfs
        .read_dir(&blobs)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("the flush spilled a blob file")
        .path;
    let data_start = {
        let mut file = memfs.open(&blob, &crate::fs::FsOpenOptions::new().read(true))?;
        let reader = crate::sfa::Reader::from_reader(&mut file)?;
        reader
            .toc()
            .section(b"data")
            .expect("a blob file has a data section")
            .pos()
    };
    let original = {
        let mut bytes = Vec::new();
        memfs
            .open(&blob, &crate::fs::FsOpenOptions::new().read(true))?
            .read_to_end(&mut bytes)?;
        bytes
    };
    // The frontier must land on a FRAME boundary, as a real relocation's does:
    // a punch inside a frame leaves an unparseable record and the file is
    // rejected outright rather than recovered restricted. The first block is
    // consumed with its last value.
    let mut frontier = data_start;
    for entry in super::BlobFileScanner::new(&blob, &*memfs, 0)? {
        frontier = entry?.frame_end;
        if frontier > data_start {
            break;
        }
    }
    assert!(
        frontier > data_start,
        "the first block ends before the data"
    );

    // Punch, then rebuild the manifest from the on-disk geometry so the
    // frontier is COMMITTED, exactly as a completed relocation leaves it.
    for e in memfs.read_dir(&root)? {
        if crate::version::recovery::snapshot_id_of(&e.file_name).is_some()
            || crate::version::recovery::log_id_of(&e.file_name).is_some()
        {
            memfs.remove_file(&e.path)?;
        }
    }
    memfs.punch_hole(&blob, data_start, frontier - data_start)?;
    config().repair()?;

    // Now restore the prefix bytes: the manifest still says the prefix is
    // consumed, but the blocks are allocated again, which is the shape a
    // deferred punch leaves after a restart.
    {
        let mut file = memfs.open(&blob, &crate::fs::FsOpenOptions::new().write(true))?;
        file.seek(SeekFrom::Start(data_start))?;
        let end = usize::try_from(frontier).expect("test offsets fit usize");
        let begin = usize::try_from(data_start).expect("test offsets fit usize");
        file.write_all(original.get(begin..end).expect("prefix in range"))?;
        file.flush()?;
    }
    let allocated_before = memfs
        .allocated_size(&blob)?
        .expect("MemFs reports allocation");

    let AnyTree::Blob(tree) = config().open()? else {
        panic!("expected Blob tree");
    };
    let allocated_after = memfs
        .allocated_size(&blob)?
        .expect("MemFs reports allocation");
    assert!(
        allocated_after < allocated_before,
        "the reopen must re-derive the blob's punch intent \
         (allocated {allocated_before} before, {allocated_after} after)",
    );
    assert!(
        tree.get(b"k00255", crate::MAX_SEQNO)?.is_some(),
        "the live suffix must still be served",
    );
    Ok(())
}
