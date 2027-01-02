#![expect(clippy::expect_used, clippy::indexing_slicing, reason = "test code")]

use super::{
    BlockRead, Fs, FsDirEntry, FsFile, FsMetadata, FsOpenOptions, MemFs, QueuedBuf, QueuedRead,
    ReadDone,
};
use crate::io;
use crate::path::Path;
use alloc::sync::Arc;
use test_log::test;

/// How a [`Scripted`] backend answers a batched read.
#[derive(Clone, Copy)]
enum Answer {
    /// Reads every request.
    Serve,
    /// Reads and hands over the first `n` requests, then fails.
    FailAfter(usize),
    /// Reports success without reading anything.
    ClaimWithoutFilling,
}

/// A backend over a [`MemFs`] whose batched read answers as scripted; the
/// rest delegates.
struct Scripted {
    inner: MemFs,
    answer: Answer,
}

impl Fs for Scripted {
    fn read_blocks_batched_each(
        &self,
        reqs: &mut [BlockRead<'_>],
        on_read: &mut dyn FnMut(usize, &BlockRead<'_>),
    ) -> io::Result<()> {
        match self.answer {
            Answer::Serve => self.inner.read_blocks_batched_each(reqs, on_read),
            Answer::FailAfter(n) => {
                let (served, _) = reqs.split_at_mut(n);
                self.inner.read_blocks_batched_each(served, on_read)?;
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "refused by the scripted backend",
                ))
            }
            Answer::ClaimWithoutFilling => Ok(()),
        }
    }

    fn open(&self, path: &Path, opts: &FsOpenOptions) -> io::Result<alloc::boxed::Box<dyn FsFile>> {
        self.inner.open(path, opts)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.create_dir_all(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<alloc::vec::Vec<FsDirEntry>> {
        self.inner.read_dir(path)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_dir_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        self.inner.metadata(path)
    }

    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_directory(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.inner.exists(path)
    }
}

/// A backend answering as `answer`, and a file on it holding `0, 1, …, 99`.
fn backend(answer: Answer) -> (Scripted, Arc<dyn FsFile>) {
    let inner = MemFs::new();
    inner.create_dir_all(Path::new("/d")).expect("dir");
    let path = Path::new("/d/f");
    let bytes: alloc::vec::Vec<u8> = (0u8..100).collect();
    inner
        .open(path, &FsOpenOptions::new().write(true).create(true))
        .expect("create")
        .write_all(&bytes)
        .expect("write");
    let file = Arc::from(
        inner
            .open(path, &FsOpenOptions::new().read(true))
            .expect("open"),
    );
    (Scripted { inner, answer }, file)
}

/// Submits three reads of four bytes at offsets 0, 10 and 20, tagged 5, 6 and
/// 7, waits, and returns what came back.
fn three_reads(fs: &Scripted, file: &Arc<dyn FsFile>) -> alloc::vec::Vec<ReadDone> {
    let mut queue = fs.read_queue();
    for (tag, offset) in [(5, 0), (6, 10), (7, 20)] {
        queue.submit(QueuedRead {
            tag,
            file: Arc::clone(file),
            offset,
            buf: QueuedBuf::new(4),
        });
    }
    assert_eq!(queue.outstanding(), 3);
    let mut done = alloc::vec::Vec::new();
    queue.wait(1, &mut |read| done.push(read));
    assert_eq!(
        queue.outstanding(),
        0,
        "the default queue reads what it holds"
    );
    done
}

/// Every read comes back with its tag and its bytes.
#[test]
fn a_queue_hands_back_each_read_with_its_tag_and_bytes() {
    let (fs, file) = backend(Answer::Serve);
    let done = three_reads(&fs, &file);
    let got: alloc::vec::Vec<(usize, alloc::vec::Vec<u8>, bool)> = done
        .into_iter()
        .map(|read| {
            (
                read.tag,
                read.buf.filled_bytes().to_vec(),
                read.result.is_ok(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            (5, alloc::vec![0, 1, 2, 3], true),
            (6, alloc::vec![10, 11, 12, 13], true),
            (7, alloc::vec![20, 21, 22, 23], true),
        ]
    );
}

/// A batch that fails after serving some of its reads hands those back read,
/// and the others failed with the batch's kind of error: none is lost, and
/// none that was not read is reported read.
#[test]
fn a_failed_batch_hands_back_every_read_it_did_not_serve_as_failed() {
    let (fs, file) = backend(Answer::FailAfter(1));
    let done = three_reads(&fs, &file);
    assert_eq!(done.len(), 3, "every read comes back");
    let first = done.first().expect("three reads");
    assert_eq!(first.tag, 5);
    assert!(first.result.is_ok(), "the served read is read");
    assert_eq!(first.buf.filled_bytes(), [0, 1, 2, 3]);
    for read in done.iter().skip(1) {
        let error = read.result.as_ref().expect_err("an unserved read failed");
        assert_eq!(
            error.kind(),
            io::ErrorKind::PermissionDenied,
            "tag {}: the batch's kind of error",
            read.tag
        );
    }
}

/// A backend that reports success without reading hands every read back
/// failed, not read: the bytes it would have been decoded from were never
/// written.
#[test]
fn a_read_reported_done_without_being_filled_comes_back_failed() {
    let (fs, file) = backend(Answer::ClaimWithoutFilling);
    let done = three_reads(&fs, &file);
    assert_eq!(done.len(), 3);
    for read in &done {
        let error = read.result.as_ref().expect_err("an unfilled read failed");
        assert_eq!(
            error.kind(),
            io::ErrorKind::UnexpectedEof,
            "tag {}",
            read.tag
        );
    }
}

/// A wait for none of the reads is a look at what is ready: the default
/// queue reads only when it is waited on, so it reads nothing and keeps what
/// it holds, which a wait for one then reads.
#[test]
fn a_wait_for_no_read_reads_nothing() {
    let (fs, file) = backend(Answer::Serve);
    let mut queue = fs.read_queue();
    queue.submit(QueuedRead {
        tag: 5,
        file: Arc::clone(&file),
        offset: 0,
        buf: QueuedBuf::new(4),
    });
    let mut handed = 0;
    queue.wait(0, &mut |_| handed += 1);
    assert_eq!(handed, 0, "nothing was ready");
    assert_eq!(queue.outstanding(), 1, "the read is still held");
    queue.wait(1, &mut |_| handed += 1);
    assert_eq!(handed, 1);
    assert_eq!(queue.outstanding(), 0);
}

/// A backend with no batched read of its own reads only as many as a wait
/// asks for, each handed over before the next is read, in the order they were
/// submitted; one that fails takes no other with it.
#[test]
fn a_backend_without_a_batched_read_hands_over_one_read_at_a_time() {
    let (Scripted { inner, .. }, file) = backend(Answer::Serve);
    let mut queue = inner.read_queue();
    // The file holds 100 bytes.
    for (tag, offset) in [(5, 0), (6, 98), (7, 20), (8, u64::MAX)] {
        queue.submit(QueuedRead {
            tag,
            file: Arc::clone(&file),
            offset,
            buf: QueuedBuf::new(4),
        });
    }
    let mut done = alloc::vec::Vec::new();
    queue.wait(0, &mut |read| done.push(read));
    assert!(done.is_empty(), "nothing is read ahead of a wait for it");
    queue.wait(1, &mut |read| done.push(read));
    assert_eq!((done.len(), queue.outstanding()), (1, 3));
    assert_eq!(queue.held(), 3, "none finishes on its own");
    queue.wait(9, &mut |read| done.push(read));
    assert_eq!(queue.outstanding(), 0);

    let tags: alloc::vec::Vec<usize> = done.iter().map(|read| read.tag).collect();
    assert_eq!(tags, [5, 6, 7, 8]);
    let kinds: alloc::vec::Vec<Option<io::ErrorKind>> = done
        .iter()
        .map(|read| read.result.as_ref().err().map(io::Error::kind))
        .collect();
    assert_eq!(kinds.first(), Some(&None));
    assert_eq!(kinds.get(1), Some(&Some(io::ErrorKind::UnexpectedEof)));
    assert_eq!(kinds.get(2), Some(&None), "read after one that failed");
    assert!(matches!(kinds.get(3), Some(Some(_))), "past every file");
    let bytes = |at: usize| done.get(at).map(|read| read.buf.filled_bytes());
    assert_eq!(bytes(0), Some(&[0, 1, 2, 3][..]));
    assert_eq!(bytes(2), Some(&[20, 21, 22, 23][..]));
}

/// Submits a read of `len` bytes at each of `offsets`.
fn submit_at(
    queue: &mut dyn super::ReadQueue,
    file: &Arc<dyn FsFile>,
    offsets: &[u64],
    len: usize,
) {
    for &offset in offsets {
        queue.submit(QueuedRead {
            tag: usize::try_from(offset).expect("a small offset"),
            file: Arc::clone(file),
            offset,
            buf: QueuedBuf::new(len),
        });
    }
}

/// A read that may wait for the device asks it once for every read behind it,
/// so they overlap; those submitted later are asked for by the first read
/// after the ones already asked for. A backend refusing the advice still
/// reads.
#[test]
fn a_read_that_waits_asks_once_for_the_reads_behind_it() {
    use super::{Fault, FaultFs, FaultOp, FaultRule};

    for refuses in [false, true] {
        let (Scripted { inner, .. }, _) = backend(Answer::Serve);
        let fs = FaultFs::new(inner);
        let injector = fs.injector();
        let file: Arc<dyn FsFile> = Arc::from(
            fs.open(Path::new("/d/f"), &FsOpenOptions::new().read(true))
                .expect("open"),
        );
        if refuses {
            injector.arm(FaultRule::new(
                FaultOp::Prefetch,
                Fault::Error(io::ErrorKind::PermissionDenied),
            ));
        }
        let mut read = alloc::vec::Vec::new();
        let mut on_done = |done: ReadDone| {
            done.result.expect("read");
            assert_eq!(usize::from(done.buf.filled_bytes()[0]), done.tag);
            read.push(done.tag);
        };
        let mut queue = fs.read_queue();
        submit_at(queue.as_mut(), &file, &[0, 30, 10], 4);
        queue.wait(1, &mut on_done);
        assert_eq!(injector.prefetches_for("f"), [(30, 4), (10, 4)]);
        submit_at(queue.as_mut(), &file, &[50, 40], 4);
        queue.wait(2, &mut on_done);
        assert_eq!(injector.prefetches_for("f").len(), 2, "asked for already");
        queue.wait(1, &mut on_done);
        assert_eq!(
            injector.prefetches_for("f"),
            [(30, 4), (10, 4), (40, 4)],
            "the later ones, less the one being read"
        );
        queue.wait(1, &mut on_done);
        assert_eq!(injector.prefetches_for("f").len(), 3);
        assert_eq!(read, [0, 30, 10, 50, 40]);
    }
}

/// Reads that lie one after another are asked for as one, the one that waits
/// among them; a gap, a read further back or another file ends the stretch.
#[test]
fn reads_one_after_another_are_asked_for_as_one() {
    use super::FaultFs;

    let (Scripted { inner, .. }, _) = backend(Answer::Serve);
    let bytes: alloc::vec::Vec<u8> = (0u8..100).collect();
    inner
        .open(
            Path::new("/d/g"),
            &FsOpenOptions::new().write(true).create(true),
        )
        .expect("create")
        .write_all(&bytes)
        .expect("write");
    let fs = FaultFs::new(inner);
    let injector = fs.injector();
    let open = |name: &str| -> Arc<dyn FsFile> {
        Arc::from(
            fs.open(Path::new(name), &FsOpenOptions::new().read(true))
                .expect("open"),
        )
    };
    let (file, other) = (open("/d/f"), open("/d/g"));
    let mut queue = fs.read_queue();
    submit_at(queue.as_mut(), &file, &[0, 4, 8, 20, 24, 16], 4);
    submit_at(queue.as_mut(), &other, &[20, 24], 4);
    let mut read = 0;
    queue.wait(8, &mut |done| {
        done.result.expect("read");
        assert_eq!(usize::from(done.buf.filled_bytes()[0]), done.tag);
        read += 1;
    });
    assert_eq!(read, 8);
    assert_eq!(injector.prefetches_for("/d/f"), [(0, 12), (20, 8), (16, 4)]);
    assert_eq!(injector.prefetches_for("/d/g"), [(20, 8)]);
}

/// Reads the page cache holds ask the device for nothing; one it does not
/// hold asks for those behind it, each in pieces the kernel takes whole.
#[cfg(target_os = "linux")]
#[test]
fn reads_the_page_cache_holds_ask_for_nothing() -> crate::Result<()> {
    use super::{FaultFs, FileHint, StdFs};

    const LEN: usize = 600 << 10;
    let folder = crate::table::tests::build_disk_folder()?;
    let path = folder.path().join("f");
    let bytes: alloc::vec::Vec<u8> = (0u8..251)
        .flat_map(|page| [page; 4_096])
        .cycle()
        .take(3 * LEN)
        .collect();
    std::fs::write(&path, &bytes)?;
    let plain = std::fs::File::open(&path)?;
    plain.sync_all()?;
    plain.hint(FileHint::Random)?;

    let fs = FaultFs::new(StdFs);
    let injector = fs.injector();
    let file: Arc<dyn FsFile> = Arc::from(fs.open(&path, &FsOpenOptions::new().read(true))?);
    file.hint(FileHint::Random)?;
    let len = LEN as u64;
    let read_all = || {
        let mut queue = fs.read_queue();
        submit_at(queue.as_mut(), &file, &[len, 0, 2 * len], LEN);
        injector.lending_descriptors(|| {
            queue.wait(3, &mut |done| {
                done.result.expect("read");
                assert!(done.buf.filled_bytes() == &bytes[done.tag..done.tag + LEN]);
            });
        });
        injector.prefetches_for("f")
    };
    std::fs::read(&path)?;
    assert_eq!(read_all(), [], "all of it is in the page cache");
    if crate::table::tests::evicts(&plain)? {
        let piece = 512 << 10;
        assert_eq!(
            read_all(),
            [
                (0, piece),
                (piece, len - piece),
                (2 * len, piece),
                (2 * len + piece, len - piece)
            ]
        );
    }
    Ok(())
}

/// Reads right behind one another come back whole and in order, whether the page
/// cache holds all of them, none, or the first part of the run only, which ends
/// inside one of them; more of them than one run takes, and the last past the
/// end of the file.
#[cfg(target_os = "linux")]
#[test]
fn reads_in_a_run_come_back_whole_however_much_of_it_is_held() -> crate::Result<()> {
    use super::{FileHint, StdFs};

    const LEN: usize = 3_000;
    const READS: usize = 100;
    let folder = crate::table::tests::build_disk_folder()?;
    let path = folder.path().join("f");
    let bytes: alloc::vec::Vec<u8> = (0u8..251).cycle().take(READS * LEN).collect();
    std::fs::write(&path, &bytes)?;
    let plain = std::fs::File::open(&path)?;
    plain.sync_all()?;
    plain.hint(FileHint::Random)?;
    let file: Arc<dyn FsFile> = Arc::from(StdFs.open(&path, &FsOpenOptions::new().read(true))?);
    file.hint(FileHint::Random)?;
    // One more than the file holds.
    let offsets: alloc::vec::Vec<u64> = (0..=READS as u64).map(|at| at * LEN as u64).collect();
    let read_all = || {
        let mut queue = StdFs.read_queue();
        submit_at(queue.as_mut(), &file, &offsets, LEN);
        let mut tags = alloc::vec::Vec::new();
        queue.wait(offsets.len(), &mut |done| {
            tags.push(done.tag as u64);
            if done.tag == bytes.len() {
                let error = done.result.expect_err("past the end");
                assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
                return;
            }
            done.result.expect("read");
            assert!(done.buf.filled_bytes() == &bytes[done.tag..done.tag + LEN]);
        });
        assert_eq!(tags, offsets, "in the order they were submitted");
    };

    std::fs::read(&path)?;
    read_all();
    if crate::table::tests::evicts(&plain)? {
        read_all();
    }
    if crate::table::tests::evicts(&plain)? {
        // Two pages: the run breaks off inside its third read.
        crate::file::read_exact(&plain, 0, 8 << 10)?;
        read_all();
    }
    Ok(())
}

/// A wait for one hands over every read it brought along with it: one left
/// behind would be ready and yet counted as still to be read.
#[cfg(target_os = "linux")]
#[test]
fn a_wait_for_one_hands_over_the_reads_brought_with_it() -> crate::Result<()> {
    use super::StdFs;

    const LEN: usize = 3_000;
    let folder = crate::table::tests::build_disk_folder()?;
    let path = folder.path().join("f");
    let bytes: alloc::vec::Vec<u8> = (0u8..251).cycle().take(8 * LEN).collect();
    std::fs::write(&path, &bytes)?;
    std::fs::read(&path)?;
    let tells = !crate::table::tests::refuses_nowait(&std::fs::File::open(&path)?)?;
    let file: Arc<dyn FsFile> = Arc::from(StdFs.open(&path, &FsOpenOptions::new().read(true))?);

    let mut queue = StdFs.read_queue();
    // Three in a row, and one after a gap.
    let offsets = [0, 1, 2, 5].map(|at| at * LEN as u64);
    submit_at(queue.as_mut(), &file, &offsets, LEN);
    let mut read = alloc::vec::Vec::new();
    queue.wait(1, &mut |done| {
        done.result.expect("read");
        assert!(done.buf.filled_bytes() == &bytes[done.tag..done.tag + LEN]);
        read.push(done.tag as u64);
    });
    let brought = if tells { 3 } else { 1 };
    assert_eq!(read, &offsets[..brought]);
    assert_eq!(queue.outstanding(), offsets.len() - brought);
    queue.wait(0, &mut |_| panic!("nothing else is ready"));
    Ok(())
}

/// A file that counts how often its descriptor is asked for, as each read told
/// not to wait does; read through its reader otherwise.
#[cfg(target_os = "linux")]
struct AskedForDescriptor {
    file: std::fs::File,
    asked: core::sync::atomic::AtomicUsize,
}

#[cfg(target_os = "linux")]
impl std::io::Read for AskedForDescriptor {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.file.read(buf)
    }
}

#[cfg(target_os = "linux")]
impl std::io::Write for AskedForDescriptor {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.file.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

#[cfg(target_os = "linux")]
impl std::io::Seek for AskedForDescriptor {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        self.file.seek(pos)
    }
}

#[cfg(target_os = "linux")]
impl FsFile for AskedForDescriptor {
    fn sync_all(&self) -> io::Result<()> {
        FsFile::sync_all(&self.file)
    }

    fn sync_data(&self) -> io::Result<()> {
        FsFile::sync_data(&self.file)
    }

    fn metadata(&self) -> io::Result<FsMetadata> {
        FsFile::metadata(&self.file)
    }

    fn set_len(&self, size: u64) -> io::Result<()> {
        FsFile::set_len(&self.file, size)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        FsFile::read_at(&self.file, buf, offset)
    }

    fn backing_fd(&self) -> Option<i32> {
        self.asked
            .fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        self.file.backing_fd()
    }

    fn lock_exclusive(&self) -> io::Result<()> {
        FsFile::lock_exclusive(&self.file)
    }
}

/// A file system that refuses reads told not to wait refuses them all: once one
/// was refused the others are plain, with no call before each that tells
/// nothing.
#[cfg(target_os = "linux")]
#[test]
fn a_queue_refused_once_tells_no_other_read_not_to_wait() -> crate::Result<()> {
    use core::sync::atomic::Ordering::Relaxed;

    // `proc` makes what is read as it is read, and never says it would wait.
    let path = "/proc/filesystems";
    let bytes = std::fs::read(path)?;
    let plain = std::fs::File::open(path)?;
    assert!(
        crate::table::tests::refuses_nowait(&plain)?,
        "self-check: it refuses"
    );
    let counted = Arc::new(AskedForDescriptor {
        file: plain,
        asked: 0.into(),
    });
    let file: Arc<dyn FsFile> = counted.clone();

    let mut asked = alloc::vec::Vec::new();
    for reads in [2, 8] {
        // Apart from one another, and then two in a row.
        let mut offsets: alloc::vec::Vec<u64> = (0..reads).map(|at| at * 6).collect();
        offsets.push(reads * 6 - 2);
        let before = counted.asked.load(Relaxed);
        let mut queue = super::StdFs.read_queue();
        submit_at(queue.as_mut(), &file, &offsets, 4);
        let mut read = 0;
        queue.wait(offsets.len(), &mut |done| {
            done.result.expect("read");
            assert_eq!(done.buf.filled_bytes(), &bytes[done.tag..done.tag + 4]);
            read += 1;
        });
        assert_eq!(read, offsets.len());
        asked.push(counted.asked.load(Relaxed) - before);
    }
    assert!(asked[0] > 0, "the first is told");
    assert_eq!(asked[0], asked[1], "however many reads there are");
    Ok(())
}

/// Of two reads one right behind the other the device is asked for both by the
/// call that finds neither held: the later one is on its way before anything
/// else asks for it.
#[cfg(target_os = "linux")]
#[test]
fn a_run_the_page_cache_lacks_is_asked_for_whole() -> crate::Result<()> {
    use super::{FileHint, StdFs};

    const LEN: usize = 16 << 10;
    let folder = crate::table::tests::build_disk_folder()?;
    let path = folder.path().join("f");
    std::fs::write(&path, alloc::vec![7u8; 4 * LEN])?;
    let file: Arc<dyn FsFile> = Arc::from(StdFs.open(&path, &FsOpenOptions::new().read(true))?);
    let plain = std::fs::File::open(&path)?;
    plain.sync_all()?;
    plain.hint(FileHint::Random)?;
    file.hint(FileHint::Random)?;
    if !crate::table::tests::evicts(&plain)? {
        return Ok(());
    }
    let mut reads = [0, LEN as u64].map(|offset| QueuedRead {
        tag: 0,
        file: Arc::clone(&file),
        offset,
        buf: QueuedBuf::new(LEN),
    });
    let [first, second] = &mut reads;
    let mut behind = alloc::collections::VecDeque::new();
    behind.push_back(core::mem::replace(
        second,
        QueuedRead {
            tag: 0,
            file: Arc::clone(&file),
            offset: 0,
            buf: QueuedBuf::new(0),
        },
    ));
    let Some(refused) = super::read_held_run(first, &mut behind) else {
        panic!("one lies right behind the other");
    };
    if !refused {
        assert_eq!(
            crate::file::is_warm(file.as_ref(), 2 * LEN as u64 - 1),
            Some(true),
            "asked for to the last page"
        );
    }
    Ok(())
}

/// Waiting on a queue that holds nothing hands nothing over and does not ask
/// the backend for anything.
#[test]
fn waiting_on_an_empty_queue_hands_nothing_over() {
    let (fs, _file) = backend(Answer::ClaimWithoutFilling);
    let mut queue = fs.read_queue();
    let mut handed = 0;
    queue.wait(1, &mut |_| handed += 1);
    assert_eq!(handed, 0);
    assert_eq!(queue.outstanding(), 0);
}
