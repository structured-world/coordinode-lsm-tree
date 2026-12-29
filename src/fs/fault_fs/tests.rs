use super::*;
use crate::fs::{MemFs, QueuedBuf, StdFs};
use crate::io::ErrorKind;
use std::io::{Read, Seek, SeekFrom, Write};
use test_log::test;

/// Opens `/d/<name>` for writing on `fs`, creating the parent dir first.
fn write_file(fs: &dyn Fs, name: &str) -> io::Result<Box<dyn FsFile>> {
    fs.create_dir_all(Path::new("/d"))?;
    let path = format!("/d/{name}");
    fs.open(
        Path::new(&path),
        &FsOpenOptions::new().write(true).create(true),
    )
}

#[test]
fn no_rules_pass_through() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    let mut file = write_file(&fs, "f")?;
    file.write_all(b"hello world")?;
    drop(file);

    let mut buf = String::new();
    fs.open(Path::new("/d/f"), &FsOpenOptions::new().read(true))?
        .read_to_string(&mut buf)?;
    assert_eq!(buf, "hello world");
    Ok(())
}

#[test]
fn error_on_write_surfaces_with_kind() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.injector().arm(FaultRule::new(
        FaultOp::Write,
        Fault::Error(ErrorKind::PermissionDenied),
    ));

    let mut file = write_file(&fs, "f")?;
    let err = file
        .write_all(b"data")
        .expect_err("armed Write fault must surface");
    assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    Ok(())
}

#[test]
fn short_write_truncates_the_buffer() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    // Every write accepts at most 3 bytes.
    fs.injector()
        .arm(FaultRule::new(FaultOp::Write, Fault::ShortWrite(3)));

    let mut file = write_file(&fs, "f")?;
    let n = file.write(b"hello").expect("short write returns Ok(n)");
    assert_eq!(n, 3, "only 3 of 5 bytes accepted");
    drop(file);

    let mut buf = String::new();
    fs.open(Path::new("/d/f"), &FsOpenOptions::new().read(true))?
        .read_to_string(&mut buf)?;
    assert_eq!(buf, "hel", "only the accepted prefix is persisted");
    Ok(())
}

#[test]
fn short_write_zero_is_a_stuck_writer() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.injector()
        .arm(FaultRule::new(FaultOp::Write, Fault::ShortWrite(0)));

    let mut file = write_file(&fs, "f")?;
    // write_all over a writer that accepts 0 bytes is WriteZero.
    let err = file
        .write_all(b"data")
        .expect_err("0-byte short write stalls write_all");
    assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
    Ok(())
}

#[test]
fn path_filter_scopes_the_fault() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.injector()
        .arm(FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::Other)).on_path("target"));

    // Write to the targeted file fails.
    let mut targeted = write_file(&fs, "target")?;
    assert!(
        targeted.write_all(b"x").is_err(),
        "write to /d/target is faulted"
    );

    // Write to a different file is untouched.
    let mut other = write_file(&fs, "other")?;
    other
        .write_all(b"x")
        .expect("write to /d/other is not faulted");
    Ok(())
}

#[test]
fn skip_lets_initial_matches_pass_then_fires() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    // Skip the first two opens; fail from the third onward.
    fs.injector()
        .arm(FaultRule::new(FaultOp::Open, Fault::Error(ErrorKind::Other)).skip(2));
    fs.create_dir_all(Path::new("/d"))?;
    let opts = FsOpenOptions::new().write(true).create(true);

    fs.open(Path::new("/d/a"), &opts).expect("1st open passes");
    fs.open(Path::new("/d/b"), &opts).expect("2nd open passes");
    assert!(
        fs.open(Path::new("/d/c"), &opts).is_err(),
        "3rd open is faulted"
    );
    Ok(())
}

#[test]
fn once_is_exhausted_after_the_first_fire() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.injector()
        .arm(FaultRule::new(FaultOp::SyncAll, Fault::Error(ErrorKind::Other)).once());

    let file = write_file(&fs, "f")?;
    assert!(file.sync_all().is_err(), "first sync_all is faulted");
    file.sync_all()
        .expect("second sync_all is no longer faulted");
    Ok(())
}

#[test]
fn clear_removes_armed_rules() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    let inj = fs.injector();
    inj.arm(FaultRule::new(
        FaultOp::Write,
        Fault::Error(ErrorKind::Other),
    ));
    inj.clear();

    let mut file = write_file(&fs, "f")?;
    file.write_all(b"data")
        .expect("cleared rule no longer faults");
    Ok(())
}

#[test]
fn rename_fault_matches_the_destination() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.injector()
        .arm(FaultRule::new(FaultOp::Rename, Fault::Error(ErrorKind::Other)).on_path("manifest"));
    fs.create_dir_all(Path::new("/d"))?;
    let opts = FsOpenOptions::new().write(true).create(true);

    // Two source files to rename.
    drop(fs.open(Path::new("/d/tmp1"), &opts)?);
    drop(fs.open(Path::new("/d/tmp2"), &opts)?);

    assert!(
        fs.rename(Path::new("/d/tmp1"), Path::new("/d/manifest"))
            .is_err(),
        "rename whose destination contains 'manifest' is faulted"
    );
    fs.rename(Path::new("/d/tmp2"), Path::new("/d/other"))
        .expect("rename to a non-matching destination is not faulted");
    Ok(())
}

#[test]
fn read_at_fault_surfaces() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    let mut file = write_file(&fs, "f")?;
    file.write_all(b"payload")?;
    drop(file);

    fs.injector().arm(FaultRule::new(
        FaultOp::ReadAt,
        Fault::Error(ErrorKind::Other),
    ));

    let file = fs.open(Path::new("/d/f"), &FsOpenOptions::new().read(true))?;
    let mut buf = [0u8; 4];
    assert!(
        file.read_at(&mut buf, 0).is_err(),
        "armed ReadAt fault surfaces on positional read"
    );
    Ok(())
}

#[test]
fn delegates_the_full_surface_when_unarmed() -> io::Result<()> {
    // With no rules armed, FaultFs must be a faithful pass-through to its inner
    // backend across the whole Fs / FsFile surface. Exercises every delegating
    // method so a regression in any forward is caught.
    let fs = FaultFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d"))?;
    fs.create_dir(Path::new("/d/sub"))?;

    // Open + the full FsFile surface, no fault armed.
    let mut f = fs.open(
        Path::new("/d/f"),
        &FsOpenOptions::new().read(true).write(true).create(true),
    )?;
    f.write_all(b"hello world")?;
    f.flush()?;
    f.sync_data()?;
    f.sync_all()?;
    f.sync_data_with(SyncMode::Normal)?;
    f.sync_all_with(SyncMode::Full)?;
    assert_eq!(f.seek(SeekFrom::Start(0))?, 0);
    let mut buf = [0u8; 5];
    assert_eq!(f.read(&mut buf)?, 5);
    assert_eq!(&buf, b"hello");
    assert_eq!(f.read_at(&mut buf, 6)?, 5);
    assert_eq!(&buf, b"world");
    assert_eq!(FsFile::metadata(&*f)?.len, 11);
    f.set_len(11)?;
    f.hint(FileHint::Random)?;
    assert!(f.try_lock_exclusive()?);
    f.lock_exclusive()?;
    drop(f);

    // Fs-level metadata / existence / listing.
    assert_eq!(fs.metadata(Path::new("/d/f"))?.len, 11);
    assert!(fs.exists(Path::new("/d/f"))?);
    assert!(!fs.exists(Path::new("/d/missing"))?);
    assert!(!fs.read_dir(Path::new("/d"))?.is_empty());

    // Directory + whole-file sync, identity / capability probes.
    fs.sync_directory(Path::new("/d"))?;
    fs.sync_directory_with(Path::new("/d"), SyncMode::Full)?;
    assert!(fs.backend_id().is_some());
    let _ = fs.volume_id(Path::new("/d"));
    assert!(fs.capabilities(Path::new("/d")).punch_hole);
    assert_eq!(fs.available_space(Path::new("/d"))?, u64::MAX);

    // Copy-style operations + best-effort hooks.
    fs.hard_link(Path::new("/d/f"), Path::new("/d/link"))?;
    fs.reflink_file(Path::new("/d/f"), Path::new("/d/clone"))?;
    fs.try_disable_cow(Path::new("/d/f"))?;
    fs.punch_hole(Path::new("/d/f"), 0, 4)?;
    let _ = fs.hard_link_count(Path::new("/d/f"));

    // Truncate reclaim + removal.
    fs.truncate_file(Path::new("/d/clone"))?;
    assert_eq!(fs.metadata(Path::new("/d/clone"))?.len, 0);
    fs.remove_file(Path::new("/d/link"))?;
    fs.remove_dir_all(Path::new("/d/sub"))?;
    Ok(())
}

#[test]
fn every_hookable_op_faults_when_armed() -> io::Result<()> {
    // Each FaultOp must actually gate its operation. Constructed via
    // `with_injector` (the shared-injector constructor) so that path is covered
    // too.
    let inj = Arc::new(FaultInjector::new());
    let fs = FaultFs::with_injector(MemFs::new(), Arc::clone(&inj));
    fs.create_dir_all(Path::new("/d"))?;
    {
        let mut f = fs.open(
            Path::new("/d/f"),
            &FsOpenOptions::new().write(true).create(true),
        )?;
        f.write_all(b"seed")?;
        f.sync_all()?;
    }

    for op in [
        FaultOp::CreateDirAll,
        FaultOp::CreateDir,
        FaultOp::RemoveFile,
        FaultOp::SyncDirectory,
        FaultOp::Read,
        FaultOp::Flush,
        FaultOp::SyncData,
        FaultOp::SyncAll,
        FaultOp::SetLen,
    ] {
        inj.arm(FaultRule::new(op, Fault::Error(ErrorKind::Other)));
    }

    // Fs-level ops (open is NOT armed, so handles still open).
    assert!(fs.create_dir_all(Path::new("/x")).is_err());
    assert!(fs.create_dir(Path::new("/d/sub")).is_err());
    assert!(fs.sync_directory(Path::new("/d")).is_err());
    assert!(
        fs.sync_directory_with(Path::new("/d"), SyncMode::Full)
            .is_err()
    );

    // File-handle ops.
    let mut f = fs.open(
        Path::new("/d/f"),
        &FsOpenOptions::new().read(true).write(true),
    )?;
    let mut buf = [0u8; 4];
    assert!(f.read(&mut buf).is_err(), "Read op faults");
    assert!(f.write(b"x").is_ok(), "Write op is not armed");
    assert!(f.flush().is_err(), "Flush op faults");
    assert!(f.sync_data().is_err(), "SyncData op faults");
    assert!(
        f.sync_data_with(SyncMode::Normal).is_err(),
        "sync_data_with routes through the SyncData op"
    );
    assert!(f.sync_all().is_err(), "SyncAll op faults");
    assert!(
        f.sync_all_with(SyncMode::Full).is_err(),
        "sync_all_with routes through the SyncAll op"
    );
    assert!(f.set_len(0).is_err(), "SetLen op faults");
    drop(f);

    assert!(
        fs.remove_file(Path::new("/d/f")).is_err(),
        "RemoveFile op faults"
    );
    Ok(())
}

#[test]
fn hard_link_count_path_accessor_faults_when_armed() {
    // The path-based `Fs::hard_link_count` accessor (used by the blob-file and
    // table reclaim probes) must consult the injector, not delegate blind, so an
    // armed `FaultOp::HardLinkCount` exercises its fail-closed path. MemFs
    // answers `1` for a file it holds (its `hard_link` copies, so bytes are
    // never shared); the injected fault must override that with `Other`, which
    // a blind delegation could not do.
    let inner = MemFs::new();
    inner.create_dir_all(Path::new("/d")).expect("create dir");
    drop(
        inner
            .open(
                Path::new("/d/f"),
                &crate::fs::FsOpenOptions::new().write(true).create(true),
            )
            .expect("create file"),
    );
    let fs = FaultFs::new(inner);
    let inj = fs.injector();

    let unarmed = fs
        .hard_link_count(Path::new("/d/f"))
        .expect("MemFs answers its own path accessor");
    assert_eq!(unarmed, 1, "MemFs never shares bytes between names");

    inj.arm(FaultRule::new(
        FaultOp::HardLinkCount,
        Fault::Error(ErrorKind::Other),
    ));
    let armed = fs
        .hard_link_count(Path::new("/d/f"))
        .expect_err("an armed FaultOp::HardLinkCount must gate the path accessor");
    assert_eq!(
        armed.kind(),
        ErrorKind::Other,
        "the injected fault must gate the path-based accessor, not delegate blind",
    );
}

#[test]
fn path_filtered_rule_never_matches_a_pathless_op() {
    // A rule with a path filter matches only operations that carry a path; a
    // path-less op (none of the current hook sites produce one, but the match
    // arm must stay correct) never matches.
    let rule = FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::Other)).on_path("x");
    assert!(!rule.matches(FaultOp::Write, None));
    assert!(rule.matches(FaultOp::Write, Some(Path::new("/d/x"))));
    // No path filter matches a path-less op.
    let any = FaultRule::new(FaultOp::Write, Fault::Error(ErrorKind::Other));
    assert!(any.matches(FaultOp::Write, None));
}

#[test]
fn an_armed_reflink_rule_refuses_the_clone_and_an_unarmed_one_delegates() {
    // A checkpoint prefers a reflink clone where the filesystem offers one, so
    // a test that wants to fail the placement of a file has to be able to fail
    // that path too — otherwise the injection silently does nothing on a
    // copy-on-write filesystem and the test passes for the wrong reason.
    // Over a REAL backend with a real source file, so the unarmed case is
    // decided by the filesystem's own answer rather than by an error a
    // non-existent path would have produced anyway.
    let dir = tempfile::tempdir().expect("tempdir");
    let src = dir.path().join("src");
    std::fs::write(&src, b"payload").expect("write source");

    // Unarmed: the wrapper's verdict must equal the bare backend's on an
    // equivalent call, whatever that verdict is on this host.
    let bare = StdFs.reflink_file(&src, &dir.path().join("bare-dst"));
    let fs = FaultFs::new(StdFs);
    let wrapped = fs.reflink_file(&src, &dir.path().join("wrapped-dst"));
    assert_eq!(
        bare.is_ok(),
        wrapped.is_ok(),
        "an unarmed wrapper must pass the call through, not decide it: bare \
         {bare:?} vs wrapped {wrapped:?}",
    );

    fs.injector().arm(FaultRule::new(
        FaultOp::Reflink,
        Fault::Error(ErrorKind::PermissionDenied),
    ));
    let armed = fs
        .reflink_file(&src, &dir.path().join("armed-dst"))
        .expect_err("an armed FaultOp::Reflink must refuse the clone");
    assert_eq!(armed.kind(), ErrorKind::PermissionDenied);
}

#[test]
fn a_reflink_rule_matches_the_destination_path() {
    // The rule is matched against the DESTINATION, the file the clone would
    // create — matching the source would fire on the wrong file when a
    // checkpoint places one table and skips another.
    let dir = tempfile::tempdir().expect("tempdir");
    let matching_src = dir.path().join("wanted-src");
    let plain_src = dir.path().join("src");
    std::fs::write(&matching_src, b"payload").expect("write source");
    std::fs::write(&plain_src, b"payload").expect("write source");

    let fs = FaultFs::new(StdFs);
    fs.injector().arm(
        FaultRule::new(FaultOp::Reflink, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("wanted-dst"),
    );

    // The SOURCE matches the filter and the destination does not: the call must
    // reach the backend, so its outcome equals the bare backend's.
    let bare = StdFs.reflink_file(&matching_src, &dir.path().join("bare-other"));
    let elsewhere = fs.reflink_file(&matching_src, &dir.path().join("other"));
    assert_eq!(
        bare.is_ok(),
        elsewhere.is_ok(),
        "a destination outside the filter must not fire the rule, even when \
         the SOURCE matches it: bare {bare:?} vs wrapped {elsewhere:?}",
    );

    let matched = fs
        .reflink_file(&plain_src, &dir.path().join("wanted-dst"))
        .expect_err("the armed rule fires on the matching destination");
    assert_eq!(matched.kind(), ErrorKind::PermissionDenied);
}

/// The longest request [`DescriptorFs`] takes by descriptor, as the ring takes
/// none past `i32::MAX`: a smaller cap, so a test can reach it.
const DESCRIPTOR_READ_CAP: usize = 64;

/// What [`DescriptorFs`] refuses a whole batch for before reading any of it:
/// an offset that overflows, or a request by descriptor past the cap.
fn check_descriptor_batch(reqs: &[BlockRead<'_>]) -> io::Result<()> {
    for req in reqs {
        req.offset
            .checked_add(req.buf.filled() as u64)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "offset overflows"))?;
        if req.file.backing_fd().is_some()
            && req.buf.capacity() - req.buf.filled() > DESCRIPTOR_READ_CAP
        {
            return Err(io::Error::new(ErrorKind::InvalidInput, "request too long"));
        }
    }
    Ok(())
}

/// A backend whose files carry a descriptor and which, when `by_descriptor`,
/// reads its batches through that descriptor past `FsFile::read_at`, as the
/// ring does; otherwise it reads them through `read_at`, as the default does.
struct DescriptorFs {
    mem: MemFs,
    by_descriptor: bool,
    /// Its queue issues the reads submitted at any wait, a wait for none
    /// included, as the ring's does.
    eager_queue: bool,
    /// How many waits for none keep the reads they are given rather than
    /// issue them, as the ring's does when its channel has no room.
    keeping_waits: core::sync::atomic::AtomicUsize,
    paths: spin::Mutex<Vec<(i32, PathBuf)>>,
    /// Called with the length of each batched read before it is carried out.
    before_read: std::sync::OnceLock<Box<dyn Fn(usize) + Send + Sync>>,
}

impl DescriptorFs {
    fn new(by_descriptor: bool) -> Self {
        Self {
            mem: MemFs::new(),
            by_descriptor,
            eager_queue: false,
            keeping_waits: core::sync::atomic::AtomicUsize::new(0),
            paths: spin::Mutex::new(Vec::new()),
            before_read: std::sync::OnceLock::new(),
        }
    }

    /// Reads by descriptor, through a queue that issues at a wait for none.
    fn eager() -> Self {
        Self {
            eager_queue: true,
            ..Self::new(true)
        }
    }

    /// One request, read the way this backend reads a batch.
    fn read_one(&self, req: &mut BlockRead<'_>) -> io::Result<()> {
        let offset = req
            .offset
            .checked_add(req.buf.filled() as u64)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "offset overflows"))?;
        let dst = req.buf.unfilled_mut();
        let want = dst.len();
        if let Some(before_read) = self.before_read.get() {
            before_read(want);
        }
        let n = match req.file.backing_fd().filter(|_| self.by_descriptor) {
            Some(fd) => {
                let path = self
                    .paths
                    .lock()
                    .iter()
                    .find(|(open, _)| *open == fd)
                    .map(|(_, path)| path.clone())
                    .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "unknown descriptor"))?;
                self.mem
                    .open(&path, &FsOpenOptions::new().read(true))?
                    .read_at(dst, offset)?
            }
            None => req.file.read_at(dst, offset)?,
        };
        req.buf.advance(n);
        if n == want {
            Ok(())
        } else {
            Err(io::Error::new(ErrorKind::UnexpectedEof, "short read"))
        }
    }
}

/// The queue of a [`DescriptorFs`]: it reads what was submitted at a wait for
/// some, as the default queue does, or at any wait when the backend is eager,
/// as the ring's does.
struct DescriptorQueue<'a> {
    fs: &'a DescriptorFs,
    submitted: Vec<QueuedRead>,
    /// What a keeping wait for none was given; the next wait issues it.
    kept: Vec<QueuedRead>,
}

impl ReadQueue for DescriptorQueue<'_> {
    fn submit(&mut self, read: QueuedRead) {
        self.submitted.push(read);
    }

    fn outstanding(&self) -> usize {
        self.submitted.len() + self.kept.len()
    }

    fn issues_at_wait_for_none(&self) -> bool {
        self.fs.eager_queue
    }

    fn take_kept(&mut self) -> Vec<QueuedRead> {
        core::mem::take(&mut self.kept)
    }

    fn wait(&mut self, min: usize, on_done: &mut dyn FnMut(ReadDone)) {
        if min == 0 && !self.fs.eager_queue {
            return;
        }
        if min == 0
            && self
                .fs
                .keeping_waits
                .try_update(
                    core::sync::atomic::Ordering::Relaxed,
                    core::sync::atomic::Ordering::Relaxed,
                    |left| left.checked_sub(1),
                )
                .is_ok()
        {
            self.kept.append(&mut self.submitted);
            return;
        }
        let mut reads = core::mem::take(&mut self.kept);
        reads.append(&mut self.submitted);
        for mut read in reads {
            let (result, progress) = {
                let mut req = BlockRead {
                    file: read.file.as_ref(),
                    offset: read.offset,
                    buf: read.buf.block_buf(),
                };
                let result = self.fs.read_one(&mut req);
                (result, req.buf.progress())
            };
            read.buf.settle(&progress);
            on_done(ReadDone {
                tag: read.tag,
                buf: read.buf,
                result,
            });
        }
    }
}

struct DescriptorFile {
    inner: Box<dyn FsFile>,
    fd: i32,
}

impl Read for DescriptorFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf)
    }
}

impl Write for DescriptorFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl Seek for DescriptorFile {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(pos)
    }
}

impl FsFile for DescriptorFile {
    fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all()
    }

    fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    fn metadata(&self) -> io::Result<FsMetadata> {
        self.inner.metadata()
    }

    fn set_len(&self, size: u64) -> io::Result<()> {
        self.inner.set_len(size)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.inner.read_at(buf, offset)
    }

    fn backing_fd(&self) -> Option<i32> {
        Some(self.fd)
    }

    fn lock_exclusive(&self) -> io::Result<()> {
        self.inner.lock_exclusive()
    }
}

impl Fs for DescriptorFs {
    fn open(&self, path: &Path, opts: &FsOpenOptions) -> io::Result<Box<dyn FsFile>> {
        let inner = self.mem.open(path, opts)?;
        let mut paths = self.paths.lock();
        let fd = 100 + i32::try_from(paths.len()).expect("few files");
        paths.push((fd, path.to_path_buf()));
        Ok(Box::new(DescriptorFile { inner, fd }))
    }

    fn reads_by_descriptor(&self) -> bool {
        self.by_descriptor
    }

    // Its requests by descriptor are what it refuses a batch for whole.
    fn check_descriptor_batch(&self, reqs: &[BlockRead<'_>]) -> io::Result<()> {
        if !self.by_descriptor {
            return Ok(());
        }
        let by_descriptor: Vec<&BlockRead<'_>> = reqs
            .iter()
            .filter(|req| req.file.backing_fd().is_some())
            .collect();
        for req in by_descriptor {
            check_descriptor_batch(core::slice::from_ref(req))?;
        }
        Ok(())
    }

    fn read_queue(&self) -> Box<dyn ReadQueue + '_> {
        Box::new(DescriptorQueue {
            fs: self,
            submitted: Vec::new(),
            kept: Vec::new(),
        })
    }

    fn read_blocks_batched(&self, reqs: &mut [BlockRead<'_>]) -> io::Result<()> {
        // As the ring: the requests read by descriptor are validated together
        // before the first of them is read, and refused together; the others
        // are still read, each through `read_at`. A refusal is the failure
        // returned; otherwise the first failing request's.
        let refused = self.check_descriptor_batch(reqs).err();
        let mut failure = None;
        for req in reqs.iter_mut() {
            let by_descriptor = self.by_descriptor && req.file.backing_fd().is_some();
            if by_descriptor && refused.is_some() {
                continue;
            }
            if let Err(e) = self.read_one(req) {
                failure.get_or_insert(e);
            }
        }
        refused.or(failure).map_or(Ok(()), Err)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        self.mem.create_dir_all(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<FsDirEntry>> {
        self.mem.read_dir(path)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.mem.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.mem.remove_dir_all(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.mem.rename(from, to)?;
        // A descriptor follows its file through a rename.
        for (_, path) in self.paths.lock().iter_mut() {
            if path == from {
                *path = to.to_path_buf();
            }
        }
        Ok(())
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        self.mem.metadata(path)
    }

    fn sync_directory(&self, path: &Path) -> io::Result<()> {
        self.mem.sync_directory(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.mem.exists(path)
    }
}

/// Writes `/d/f0` and `/d/f1`, 16 bytes each, through `fs`, and opens both
/// for reading through it.
fn two_readable(fs: &dyn Fs) -> io::Result<Vec<Box<dyn FsFile>>> {
    let mut files = Vec::new();
    for name in ["f0", "f1"] {
        write_file(fs, name)?.write_all(&[name.as_bytes()[1]; 16])?;
        files.push(fs.open(
            Path::new(&format!("/d/{name}")),
            &FsOpenOptions::new().read(true),
        )?);
    }
    Ok(files)
}

/// A backend that reads its batches through `read_at` hands each request to
/// `FaultFile::read_at`, which takes it through the read rules: the wrapper
/// must not take it through them a second time, or every read counts twice
/// and a `skip` / `times` rule is spent by the same request.
#[test]
fn a_batch_a_backend_reads_through_read_at_is_screened_once() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(false));
    let files = two_readable(&fs)?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .skip(1)
            .once(),
    );
    let before = fs.injector().read_count();

    let mut bufs = [[0u8; 16]; 2];
    let [b0, b1] = &mut bufs;
    let mut reqs = [
        BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(b0),
        },
        BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(b1),
        },
    ];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the second read is failed by the rule");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(
        fs.injector().read_count() - before,
        2,
        "each read counted once"
    );
    assert!(reqs[0].buf.is_full(), "the first read went through");
    Ok(())
}

/// A backend that reads by descriptor is screened by the wrapper, once per
/// request, and a request the rules fail ends the batch: the ones before it
/// are read and handed over, it and the ones after it are not.
#[test]
fn a_batch_a_backend_reads_by_descriptor_is_screened_once_each() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    let before = fs.injector().read_count();

    let mut bufs = [[0u8; 16]; 2];
    let [b0, b1] = &mut bufs;
    let mut reqs = [
        BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(b0),
        },
        BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(b1),
        },
    ];
    let mut handed = Vec::new();
    let err = fs
        .read_blocks_batched_each(&mut reqs, &mut |at, req| {
            handed.push((at, req.buf.filled_bytes().to_vec()));
        })
        .expect_err("the rule fails the read of f1");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(handed, vec![(0, vec![b'0'; 16])]);
    assert_eq!(
        fs.injector().read_count() - before,
        2,
        "each read counted once"
    );
    Ok(())
}

/// A handle's reads are matched against the path it was opened at whichever
/// way they are read: a rename after the open changes neither a direct
/// `read_at` nor a read the backend makes by the handle's descriptor.
#[test]
fn a_renamed_handle_is_matched_by_its_open_path_by_descriptor_too() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    fs.rename(Path::new("/d/f0"), Path::new("/d/g0"))?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("/d/f0")
            .once(),
    );

    let mut buf = [0u8; 16];
    let mut reqs = [BlockRead {
        file: files[0].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the rule names the path the handle was opened at");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

/// The descriptors a lent handle shows are counted, and only those: a handle
/// outside a loan shows none and counts nothing, and a clear starts the count
/// over. A path that asks the page cache about a file asks by its descriptor,
/// so the count is what a test of such a path asserts on.
#[test]
fn the_descriptors_lent_handles_show_are_counted() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    let injector = fs.injector();

    assert_eq!(files[0].backing_fd(), None, "outside a loan");
    assert_eq!(injector.descriptor_ask_count(), 0);

    let shown = lend_descriptors(&injector, || files[0].backing_fd());
    assert!(shown.is_some(), "inside the loan");
    assert_eq!(injector.descriptor_ask_count(), 1);

    injector.clear();
    assert_eq!(injector.descriptor_ask_count(), 0, "cleared");
    Ok(())
}

/// A request on a file this wrapper did not open is still counted, and one
/// whose offset overflows is left for the backend to refuse.
#[test]
fn a_descriptor_batch_counts_a_foreign_file_and_leaves_an_overflow_to_the_backend() -> io::Result<()>
{
    let fs = FaultFs::new(DescriptorFs::new(true));
    two_readable(&fs)?;
    let foreign = fs
        .inner
        .open(Path::new("/d/f0"), &FsOpenOptions::new().read(true))?;
    let before = fs.injector().read_count();

    let mut buf = [0u8; 16];
    let mut reqs = [BlockRead {
        file: foreign.as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    fs.read_blocks_batched(&mut reqs)?;
    assert!(reqs[0].buf.is_full());
    assert_eq!(fs.injector().read_count() - before, 1);

    let mut buf = [0u8; 16];
    let mut overflowing = crate::fs::BlockBuf::new(&mut buf);
    overflowing.append(&[0]);
    let mut reqs = [BlockRead {
        file: foreign.as_ref(),
        offset: u64::MAX,
        buf: overflowing,
    }];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the backend refuses an overflowing offset");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    assert_eq!(
        fs.injector().read_count() - before,
        1,
        "the overflowing request is not screened"
    );
    Ok(())
}

/// A queued read the rules fail never reaches the backend's queue; it is
/// held until the next wait, which hands it back failed with the others.
#[test]
fn a_queued_read_the_rules_fail_is_handed_back_by_the_next_wait() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files: Vec<Arc<dyn FsFile>> = two_readable(&fs)?.into_iter().map(Arc::from).collect();
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );

    let mut queue = fs.read_queue();
    for (tag, file) in files.iter().enumerate() {
        queue.submit(QueuedRead {
            tag,
            file: Arc::clone(file),
            offset: 0,
            buf: QueuedBuf::new(16),
        });
    }
    assert_eq!(queue.outstanding(), 2);
    assert_eq!(queue.held(), 2, "neither finishes without a wait");

    let mut done = Vec::new();
    queue.wait(2, &mut |read| done.push(read));
    done.sort_by_key(|read| read.tag);
    assert_eq!(done.len(), 2);
    assert!(done[0].result.is_ok());
    assert_eq!(done[0].buf.filled_bytes(), [b'0'; 16]);
    assert_eq!(
        done[1].result.as_ref().map_err(io::Error::kind),
        Err::<&(), _>(ErrorKind::PermissionDenied),
    );
    assert_eq!(queue.outstanding(), 0);
    Ok(())
}

/// A request whose offset overflows fails the whole batch before any of it is
/// read, so the requests after it are not screened: no rule is spent on a
/// read that never happens, and a retry still meets it.
#[test]
fn a_batch_failed_by_an_overflow_spends_no_rule_on_the_requests_after_it() -> io::Result<()> {
    // The overflowing request first, then last: either way the batch is
    // refused whole, before any of it is read.
    for overflow_first in [true, false] {
        let fs = FaultFs::new(DescriptorFs::new(true));
        let files = two_readable(&fs)?;
        fs.injector().arm(
            FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
                .on_path("f1")
                .once(),
        );
        let before = fs.injector().read_count();

        let mut bufs = [[0u8; 16]; 2];
        let [b0, b1] = &mut bufs;
        let mut overflowing = crate::fs::BlockBuf::new(b0);
        overflowing.append(&[0]);
        let overflowing = BlockRead {
            file: files[0].as_ref(),
            offset: u64::MAX,
            buf: overflowing,
        };
        let valid = BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(b1),
        };
        let mut reqs = if overflow_first {
            [overflowing, valid]
        } else {
            [valid, overflowing]
        };
        let err = fs
            .read_blocks_batched(&mut reqs)
            .expect_err("the backend refuses an overflowing offset");
        assert_eq!(
            err.kind(),
            ErrorKind::InvalidInput,
            "overflow first: {overflow_first}"
        );
        assert_eq!(
            fs.injector().read_count(),
            before,
            "nothing was screened (overflow first: {overflow_first})"
        );

        let mut buf = [0u8; 16];
        let mut retry = [BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut buf),
        }];
        let err = fs
            .read_blocks_batched(&mut retry)
            .expect_err("the rule still fails the read of f1");
        assert_eq!(
            err.kind(),
            ErrorKind::PermissionDenied,
            "overflow first: {overflow_first}"
        );
    }
    Ok(())
}

/// A queued read is screened when a wait issues it, as the backend's queue
/// issues it: one never waited for spends no rule, and a rule armed after the
/// submit but before the wait applies to it.
#[test]
fn a_queued_read_is_screened_when_a_wait_issues_it() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files: Vec<Arc<dyn FsFile>> = two_readable(&fs)?.into_iter().map(Arc::from).collect();
    let read_of = |tag| QueuedRead {
        tag,
        file: Arc::clone(&files[1]),
        offset: 0,
        buf: QueuedBuf::new(16),
    };
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    let before = fs.injector().read_count();

    // Submitted, never waited for: never read.
    let mut queue = fs.read_queue();
    queue.submit(read_of(0));
    drop(queue);
    assert_eq!(fs.injector().read_count(), before, "nothing was read");

    // The rule is still there for the read a wait issues.
    let mut queue = fs.read_queue();
    queue.submit(read_of(1));
    let mut done = Vec::new();
    queue.wait(1, &mut |read| done.push(read));
    assert_eq!(
        done.first()
            .map(|read| read.result.as_ref().map_err(io::Error::kind)),
        Some(Err::<&(), _>(ErrorKind::PermissionDenied)),
    );

    // A rule armed between the submit and the wait applies. The spent rule
    // is cleared first, since an exhausted rule still claims the reads it
    // matches: only the rule armed below is there when the wait runs.
    fs.injector().clear();
    let mut queue = fs.read_queue();
    queue.submit(read_of(2));
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Interrupted))
            .on_path("f1")
            .once(),
    );
    let mut done = Vec::new();
    queue.wait(1, &mut |read| done.push(read));
    assert_eq!(
        done.first()
            .map(|read| read.result.as_ref().map_err(io::Error::kind)),
        Some(Err::<&(), _>(ErrorKind::Interrupted)),
    );

    // A wait for none may leave a read held in the backend's queue: it
    // screens nothing, and the read stays held for a wait for some, which
    // screens and issues it.
    fs.injector().clear();
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    let before = fs.injector().read_count();
    let mut queue = fs.read_queue();
    queue.submit(read_of(3));
    queue.wait(0, &mut |_| {});
    assert_eq!(
        fs.injector().read_count(),
        before,
        "a wait for none screened"
    );
    assert_eq!(queue.held(), 1, "the read is held for a wait for some");
    let mut done = Vec::new();
    queue.wait(1, &mut |read| done.push(read));
    assert_eq!(
        done.first()
            .map(|read| read.result.as_ref().map_err(io::Error::kind)),
        Some(Err::<&(), _>(ErrorKind::PermissionDenied)),
    );
    Ok(())
}

/// A wait for none issues the submitted reads of a queue that issues them at
/// such a wait, as the ring's does, so a caller polling several queues has
/// them all in flight: each read is screened as it is issued.
#[test]
fn a_wait_for_none_issues_the_reads_of_a_queue_that_issues_them() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::eager());
    let files: Vec<Arc<dyn FsFile>> = two_readable(&fs)?.into_iter().map(Arc::from).collect();
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );

    let mut queue = fs.read_queue();
    for (tag, file) in files.iter().enumerate() {
        queue.submit(QueuedRead {
            tag,
            file: Arc::clone(file),
            offset: 0,
            buf: QueuedBuf::new(16),
        });
    }
    let mut done = Vec::new();
    queue.wait(0, &mut |read| done.push(read));
    done.sort_by_key(|read| read.tag);
    assert_eq!(done.len(), 2, "both reads were issued");
    assert_eq!(done[0].buf.filled_bytes(), [b'0'; 16]);
    assert_eq!(
        done[1].result.as_ref().map_err(io::Error::kind),
        Err::<&(), _>(ErrorKind::PermissionDenied),
    );
    assert_eq!(queue.outstanding(), 0);
    Ok(())
}

/// A batch the backend refuses whole before reading any of it (a request too
/// long for a read by descriptor) spends no rule on the requests before that
/// one, and fails with the backend's refusal.
#[test]
fn a_batch_the_backend_refuses_whole_spends_no_rule() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    let before = fs.injector().read_count();

    let mut valid = [0u8; 16];
    let mut too_long = [0u8; DESCRIPTOR_READ_CAP + 1];
    let mut reqs = [
        BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut valid),
        },
        BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut too_long),
        },
    ];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the backend refuses the batch");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    assert_eq!(fs.injector().read_count(), before, "nothing was screened");

    let mut buf = [0u8; 16];
    let mut retry = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    let err = fs
        .read_blocks_batched(&mut retry)
        .expect_err("the rule still fails the read of f1");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

/// A handle opened through one wrapper and read in another wrapper's batch
/// shows that other wrapper no descriptor: it is read through the handle,
/// and the rules of the wrapper it was opened through fail it.
#[test]
fn a_handle_read_in_another_wrappers_batch_keeps_its_rules() -> io::Result<()> {
    let opened = FaultFs::new(DescriptorFs::new(true));
    let other = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&opened)?;
    opened.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );

    let mut buf = [0u8; 16];
    let mut reqs = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    let err = other
        .read_blocks_batched(&mut reqs)
        .expect_err("the opening wrapper's rule fails the read");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

/// When the inner of two nested wrappers fails a batch on an earlier
/// request, the later request the outer one would have failed is never
/// read: the outer rule is still owed, and fails the read of it on a retry.
#[test]
fn an_outer_rule_is_kept_for_a_request_the_inner_layer_never_read() -> io::Result<()> {
    let fs = FaultFs::new(FaultFs::new(DescriptorFs::new(true)));
    let files = two_readable(&fs)?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    fs.inner.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::NotFound))
            .on_path("f0")
            .once(),
    );

    let (mut a, mut b) = ([0u8; 16], [0u8; 16]);
    let mut reqs = [
        BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut a),
        },
        BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut b),
        },
    ];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the inner rule fails the first request");
    assert_eq!(err.kind(), ErrorKind::NotFound);

    let mut buf = [0u8; 16];
    let mut retry = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    let err = fs
        .read_blocks_batched(&mut retry)
        .expect_err("the outer rule is still owed");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

/// Every request a wrapper hands down is a read it made, whatever the
/// backend below does with it: a ring attempts every request, in any order,
/// and may fail several, so a failure below gives back nothing spent on them.
#[test]
fn every_request_handed_down_counts_when_the_inner_layer_fails() -> io::Result<()> {
    let fs = FaultFs::new(FaultFs::new(DescriptorFs::new(true)));
    let files = two_readable(&fs)?;
    fs.inner.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::NotFound))
            .on_path("f0")
            .once(),
    );
    let before = fs.injector().read_count();

    let (mut a, mut b) = ([0u8; 16], [0u8; 16]);
    let mut reqs = [
        BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut a),
        },
        BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut b),
        },
    ];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the inner rule fails the first request");
    assert_eq!(err.kind(), ErrorKind::NotFound);
    assert_eq!(
        fs.injector().read_count(),
        before + 2,
        "both requests were handed down"
    );
    Ok(())
}

/// A read the backend's queue keeps at a wait for none rather than issue (a
/// ring with no room) is screened by the wait that issues it: a rule armed
/// in between applies to it, and the first screening is given back.
#[test]
fn a_read_a_queue_keeps_at_a_wait_for_none_is_screened_when_issued() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::eager());
    let files: Vec<Arc<dyn FsFile>> = two_readable(&fs)?.into_iter().map(Arc::from).collect();
    fs.inner
        .keeping_waits
        .store(1, core::sync::atomic::Ordering::Relaxed);
    let before = fs.injector().read_count();

    let mut queue = fs.read_queue();
    queue.submit(QueuedRead {
        tag: 1,
        file: Arc::clone(&files[1]),
        offset: 0,
        buf: QueuedBuf::new(16),
    });
    let mut done = Vec::new();
    queue.wait(0, &mut |read| done.push(read));
    assert!(done.is_empty(), "self-check: the queue kept the read");
    assert_eq!(queue.outstanding(), 1);

    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    queue.wait(1, &mut |read| done.push(read));
    assert_eq!(
        done.first()
            .map(|read| read.result.as_ref().map_err(io::Error::kind)),
        Some(Err::<&(), _>(ErrorKind::PermissionDenied)),
        "the rule armed before the issuing wait applies"
    );
    assert_eq!(
        fs.injector().read_count() - before,
        1,
        "screened once, by the wait that issued it"
    );
    Ok(())
}

/// A wait whose failed reads already make up its `min` still issues the
/// reads it screened and handed to a queue that issues only at a wait for
/// some: each read it counted is read by it, not by a later wait.
#[test]
fn a_wait_met_by_failed_reads_still_issues_the_ones_it_handed_on() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files: Vec<Arc<dyn FsFile>> = two_readable(&fs)?.into_iter().map(Arc::from).collect();
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );

    let mut queue = fs.read_queue();
    for (tag, file) in files.iter().enumerate() {
        queue.submit(QueuedRead {
            tag,
            file: Arc::clone(file),
            offset: 0,
            buf: QueuedBuf::new(16),
        });
    }
    let mut done = Vec::new();
    queue.wait(1, &mut |read| done.push(read));
    done.sort_by_key(|read| read.tag);
    assert_eq!(done.len(), 2, "the read handed on was issued by this wait");
    assert_eq!(done[0].buf.filled_bytes(), [b'0'; 16]);
    assert_eq!(queue.outstanding(), 0);
    Ok(())
}

/// Over a wrapper over the backend, a read kept at a wait for none comes back
/// through both: the outer wrapper's rule armed before the issuing wait
/// applies to it, and the outer wrapper counts it once.
#[test]
fn a_kept_read_comes_back_through_nested_wrappers() -> io::Result<()> {
    let fs = FaultFs::new(FaultFs::new(DescriptorFs::eager()));
    let files: Vec<Arc<dyn FsFile>> = two_readable(&fs)?.into_iter().map(Arc::from).collect();
    fs.inner
        .inner
        .keeping_waits
        .store(1, core::sync::atomic::Ordering::Relaxed);
    let before = fs.injector().read_count();

    let mut queue = fs.read_queue();
    queue.submit(QueuedRead {
        tag: 1,
        file: Arc::clone(&files[1]),
        offset: 0,
        buf: QueuedBuf::new(16),
    });
    let mut done = Vec::new();
    queue.wait(0, &mut |read| done.push(read));
    assert!(
        done.is_empty(),
        "self-check: the backend's queue kept the read"
    );

    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    queue.wait(1, &mut |read| done.push(read));
    assert_eq!(
        done.first()
            .map(|read| read.result.as_ref().map_err(io::Error::kind)),
        Some(Err::<&(), _>(ErrorKind::PermissionDenied)),
        "the outer rule armed before the issuing wait applies"
    );
    assert_eq!(fs.injector().read_count() - before, 1);
    Ok(())
}

/// A batch whose requests by descriptor the backend refuses together still
/// has its other requests read, as the backend reads them unwrapped, and
/// spends no rule on the refused ones.
#[test]
fn a_refused_descriptor_group_leaves_the_other_requests_read() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    let plain = MemFs::new();
    plain.create_dir_all(Path::new("/p"))?;
    plain
        .open(
            Path::new("/p/f"),
            &FsOpenOptions::new().write(true).create(true),
        )?
        .write_all(&[7; 16])?;
    let undescribed = plain.open(Path::new("/p/f"), &FsOpenOptions::new().read(true))?;
    let before = fs.injector().read_count();

    let mut serial = [0u8; 16];
    let mut too_long = [0u8; DESCRIPTOR_READ_CAP + 1];
    let mut reqs = [
        BlockRead {
            file: undescribed.as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut serial),
        },
        BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut too_long),
        },
    ];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the backend refuses its descriptor group");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    assert!(reqs[0].buf.is_full(), "the request without one was read");
    assert_eq!(fs.injector().read_count(), before, "nothing was screened");
    Ok(())
}

/// What a batch spent is never given back into the state a `clear` made
/// while the batch was under way: the read count does not wrap below zero,
/// and a rule armed after the clear keeps its own budget.
#[test]
fn a_refund_after_a_clear_leaves_the_new_state_alone() -> io::Result<()> {
    let fs = FaultFs::new(FaultFs::new(DescriptorFs::new(true)));
    let files = two_readable(&fs)?;
    let injector = fs.injector();
    // The outer layer would fail the third request, the inner one fails the
    // second: the outer one gives back what it spent on the third.
    injector.arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .at_offset(8)
            .once(),
    );
    fs.inner.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::NotFound))
            .on_path("f1")
            .at_offset(0)
            .once(),
    );

    let (mut a, mut b, mut c) = ([0u8; 16], [0u8; 8], [0u8; 8]);
    let mut reqs = [
        BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut a),
        },
        BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut b),
        },
        BlockRead {
            file: files[1].as_ref(),
            offset: 8,
            buf: crate::fs::BlockBuf::new(&mut c),
        },
    ];
    // The first request's callback clears the outer injector and arms a
    // new rule there, before the batch ends.
    let cleared = Arc::clone(&injector);
    let err = fs
        .read_blocks_batched_each(&mut reqs, &mut |_, _| {
            cleared.clear();
            cleared.arm(
                FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
                    .on_path("f0")
                    .once(),
            );
        })
        .expect_err("the inner rule fails the second request");
    assert_eq!(err.kind(), ErrorKind::NotFound);
    assert_eq!(injector.read_count(), 0, "nothing was read since the clear");

    let mut fails = 0;
    for _ in 0..2 {
        let mut buf = [0u8; 16];
        let mut retry = [BlockRead {
            file: files[0].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(&mut buf),
        }];
        if fs.read_blocks_batched(&mut retry).is_err() {
            fails += 1;
        }
    }
    assert_eq!(fails, 1, "the rule armed after the clear fires once");
    Ok(())
}

/// A wrapper over another wrapper screens each read of a batch with its own
/// rules too: the inner wrapper showing the descriptor to the backend below
/// does not let the read past the outer one.
#[test]
fn nested_wrappers_each_screen_a_batch_read() -> io::Result<()> {
    let fs = FaultFs::new(FaultFs::new(DescriptorFs::new(true)));
    let files = two_readable(&fs)?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    let before = fs.injector().read_count();

    let mut buf = [0u8; 16];
    let mut reqs = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the outer rule fails the read");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    assert_eq!(
        fs.injector().read_count(),
        before + 1,
        "the outer wrapper counts it"
    );

    let mut buf = [0u8; 16];
    let mut retry = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    fs.read_blocks_batched(&mut retry)?;
    assert_eq!(buf, [b'1'; 16]);
    assert_eq!(
        fs.inner.injector().read_count(),
        1,
        "the inner one counts the read made"
    );
    Ok(())
}

/// A handle opened through the wrapper and read by another backend's batch
/// is still taken through the read rules: the other backend cannot reach the
/// handle's descriptor past them, and reads it through the handle.
#[test]
fn a_handle_read_by_another_backend_is_still_screened() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );

    let mut buf = [0u8; 16];
    let mut reqs = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    let err = fs
        .inner
        .read_blocks_batched(&mut reqs)
        .expect_err("the rule fails the read the other backend makes");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

/// A request with nothing to read is not read by the backend, so no rule
/// is spent on it, in a batch or in a queue: the rule still fails the next
/// real read.
#[test]
fn an_empty_request_spends_no_rule() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    let before = fs.injector().read_count();

    let mut empty: [u8; 0] = [];
    let mut reqs = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut empty),
    }];
    fs.read_blocks_batched(&mut reqs)?;

    let file: Arc<dyn FsFile> =
        Arc::from(fs.open(Path::new("/d/f1"), &FsOpenOptions::new().read(true))?);
    let mut queue = fs.read_queue();
    queue.submit(QueuedRead {
        tag: 0,
        file: Arc::clone(&file),
        offset: 0,
        buf: QueuedBuf::new(0),
    });
    let mut done = Vec::new();
    queue.wait(1, &mut |read| done.push(read));
    assert!(done.first().is_some_and(|read| read.result.is_ok()));
    assert_eq!(fs.injector().read_count(), before, "nothing was read");

    let mut buf = [0u8; 16];
    let mut reqs = [BlockRead {
        file: files[1].as_ref(),
        offset: 0,
        buf: crate::fs::BlockBuf::new(&mut buf),
    }];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the rule still fails the first real read");
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

/// The backend reads the requests that have a descriptor first and the rest
/// on their own after: an overflow among the rest does not stop the reads by
/// descriptor, which are screened as they are read.
#[test]
fn an_overflow_without_a_descriptor_leaves_the_descriptor_reads_screened() -> io::Result<()> {
    let fs = FaultFs::new(DescriptorFs::new(true));
    let files = two_readable(&fs)?;
    let plain = MemFs::new();
    plain.create_dir_all(Path::new("/p"))?;
    plain
        .open(
            Path::new("/p/f"),
            &FsOpenOptions::new().write(true).create(true),
        )?
        .write_all(&[0; 16])?;
    let undescribed = plain.open(Path::new("/p/f"), &FsOpenOptions::new().read(true))?;
    assert!(
        undescribed.backing_fd().is_none(),
        "self-check: no descriptor"
    );
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::PermissionDenied))
            .on_path("f1")
            .once(),
    );
    let before = fs.injector().read_count();

    let mut bufs = [[0u8; 16]; 2];
    let [b0, b1] = &mut bufs;
    let mut overflowing = crate::fs::BlockBuf::new(b1);
    overflowing.append(&[0]);
    let mut reqs = [
        BlockRead {
            file: files[1].as_ref(),
            offset: 0,
            buf: crate::fs::BlockBuf::new(b0),
        },
        BlockRead {
            file: undescribed.as_ref(),
            offset: u64::MAX,
            buf: overflowing,
        },
    ];
    let err = fs
        .read_blocks_batched(&mut reqs)
        .expect_err("the batch fails");
    assert_eq!(
        err.kind(),
        ErrorKind::PermissionDenied,
        "the read by descriptor was screened"
    );
    assert_eq!(fs.injector().read_count() - before, 1);
    Ok(())
}

/// Each sync is recorded with its kind, a device flush and a directory sync's
/// mode among them.
#[test]
fn syncs_are_recorded_by_kind_and_directory_mode() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d"))?;
    fs.sync_directory_with(Path::new("/d"), SyncMode::Barrier)?;
    fs.sync_device(Path::new("/d"))?;
    assert_eq!(
        fs.injector().take_syncs(),
        vec![
            (PathBuf::from("/d"), SyncKind::Directory),
            (PathBuf::from("/d"), SyncKind::Device),
        ]
    );
    assert_eq!(
        fs.injector().directory_sync_modes_for("/d"),
        vec![SyncMode::Barrier]
    );
    Ok(())
}

/// `clear` resets every observation, the sync log among them: syncs from
/// before it never reach a later `take_syncs`.
#[test]
fn clear_drops_the_syncs_observed_before_it() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d"))?;
    fs.sync_directory(Path::new("/d"))?;
    fs.injector().clear();
    assert!(
        fs.injector().take_syncs().is_empty(),
        "a sync from before the clear"
    );
    Ok(())
}

/// `clear` turns the power back on: a sync, a rename and a removal refused
/// after the syncs `power_off_after_syncs` let through pass again.
#[test]
fn clear_turns_the_power_back_on() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    fs.create_dir_all(Path::new("/d"))?;
    drop(write_file(&fs, "f")?);
    fs.injector().power_off_after_syncs(0);
    assert!(fs.sync_directory(Path::new("/d")).is_err(), "self-check");
    fs.injector().clear();
    fs.sync_directory(Path::new("/d"))?;
    fs.rename(Path::new("/d/f"), Path::new("/d/g"))?;
    fs.remove_file(Path::new("/d/g"))?;
    Ok(())
}

/// Every kind of change counts and is refused past the limit, creating opens
/// and new lengths included; what was let through stays and reads still pass.
/// Guards against a stop that lets some change through, which would leave a
/// disk no killed process leaves.
#[test]
fn a_change_past_the_limit_is_refused_whatever_its_kind() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    let mut file = write_file(&fs, "f")?;
    file.write_all(b"kept")?;
    let made = fs.injector().change_count();
    assert_eq!(made, 3, "a folder, a file and a write");

    fs.injector().stop_after_changes(1);
    file.write_all(b"!")?;
    let f = Path::new("/d/f");
    let g = Path::new("/d/g");
    assert!(file.write_all(b"lost").is_err());
    assert!(file.set_len(0).is_err());
    assert!(file.sync_all().is_err());
    assert!(
        fs.open(g, &FsOpenOptions::new().write(true).create(true))
            .is_err()
    );
    assert!(
        fs.open(f, &FsOpenOptions::new().write(true).truncate(true))
            .is_err()
    );
    assert!(fs.truncate_file(f).is_err());
    assert!(fs.rename(f, g).is_err());
    assert!(fs.hard_link(f, g).is_err());
    assert!(fs.remove_file(f).is_err());
    assert!(fs.symlink(f, g, false).is_err());
    assert!(fs.remove_dir_all(Path::new("/d")).is_err());
    assert!(fs.remove_dir(Path::new("/d")).is_err());
    assert!(fs.create_dir_all(Path::new("/e")).is_err());
    assert!(fs.sync_directory(Path::new("/d")).is_err());
    assert_eq!(fs.injector().change_count(), made + 1 + 14);

    let mut read = String::new();
    fs.open(f, &FsOpenOptions::new().read(true))?
        .read_to_string(&mut read)?;
    assert_eq!(read, "kept!");
    assert!(!fs.exists(g)?);

    fs.injector().clear();
    assert_eq!(fs.injector().change_count(), 0);
    fs.rename(f, g)?;
    fs.remove_file(g)?;
    fs.remove_dir(Path::new("/d"))?;
    assert!(!fs.exists(Path::new("/d"))?);
    assert_eq!(fs.injector().change_count(), 3);
    Ok(())
}

/// The call made where the changes stop may lift that stop or set the next
/// one, which then holds as if set at any other time. Guards against the end
/// of the call being recorded on the limit that replaced its own.
#[test]
fn a_stop_replaced_from_its_own_call_leaves_the_new_one_in_force() {
    // `None` lifts the stop, `Some(n)` lets `n` more changes through.
    for next in [None, Some(1)] {
        let fs = FaultFs::new(MemFs::new());
        let injector = fs.injector();
        injector.stop_in_change(0, 0, {
            let injector = Arc::clone(&injector);
            move || match next {
                None => injector.clear(),
                Some(changes) => injector.stop_after_changes(changes),
            }
        });
        let made = |name: &str| fs.create_dir_all(Path::new(name)).is_ok();
        assert!(!made("/a"), "{next:?}: the change the call is made in");
        assert!(made("/b"), "{next:?}");
        assert_eq!(made("/c"), next.is_none(), "{next:?}");
        assert_eq!(made("/d"), next.is_none(), "{next:?}");
    }
}

/// The write the changes stop in leaves its first bytes and has the call made
/// once; a change after it leaves nothing. Guards against a tear that repeats,
/// which no single crash leaves.
#[test]
fn stop_in_change_tears_one_write_and_calls_once() -> io::Result<()> {
    use core::sync::atomic::{AtomicUsize, Ordering};

    let fs = FaultFs::new(MemFs::new());
    let mut file = write_file(&fs, "f")?;
    let calls = Arc::new(AtomicUsize::new(0));
    let stop_in = |torn| {
        let calls = Arc::clone(&calls);
        fs.injector().stop_in_change(0, torn, move || {
            calls.fetch_add(1, Ordering::Relaxed);
        });
    };
    let content = || -> io::Result<String> {
        let mut read = String::new();
        fs.open(Path::new("/d/f"), &FsOpenOptions::new().read(true))?
            .read_to_string(&mut read)?;
        Ok(read)
    };

    stop_in(2);
    assert!(file.write_all(b"abcd").is_err());
    assert!(file.write_all(b"efgh").is_err());
    assert_eq!(content()?, "ab");
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    // Longer than the write: all of it, and still an error.
    stop_in(usize::MAX);
    assert!(file.write_all(b"cd").is_err());
    assert_eq!(content()?, "abcd");
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    // A change with no bytes to tear is not made.
    stop_in(1);
    assert!(fs.remove_file(Path::new("/d/f")).is_err());
    assert_eq!(content()?, "abcd");
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    Ok(())
}

/// The bytes a torn write hands on are in the log of writes, and a write with
/// none is not. Guards against a log that misses the last bytes on the disk.
#[test]
fn stop_in_change_logs_the_torn_bytes() -> io::Result<()> {
    for (torn, logged) in [(2, &[4, 2][..]), (0, &[4]), (usize::MAX, &[4, 3])] {
        let fs = FaultFs::new(MemFs::new());
        let mut file = write_file(&fs, "f")?;
        file.write_all(b"abcd")?;
        fs.injector().stop_in_change(0, torn, || ());
        assert!(file.write_all(b"efg").is_err());
        assert_eq!(fs.injector().writes_for("f"), logged, "torn at {torn}");
    }
    Ok(())
}

/// A change let through before the changes stop is made by the time the call
/// is, and one refused is not. Guards against a process killed in the call
/// with a change of another thread half done.
#[test]
fn stop_in_change_waits_for_the_changes_let_through() -> io::Result<()> {
    use core::sync::atomic::{AtomicBool, Ordering};

    let backend = MemFs::new();
    let below = FaultFs::new(backend.clone());
    let slow = below.injector();
    let fs = FaultFs::new(below);
    drop(write_file(&fs, "f")?);
    let mut file = write_file(&fs, "g")?;
    let f = Path::new("/d/f");

    let (entered, wait_entered) = std::sync::mpsc::channel();
    slow.hook_removal(
        "f",
        Arc::new(move |_, _| {
            entered.send(()).expect("the test waits");
            std::thread::sleep(core::time::Duration::from_millis(100));
        }),
    );
    let removed = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&removed);
    fs.injector().stop_in_change(1, 0, move || {
        seen.store(!backend.exists(f).expect("no fault"), Ordering::Relaxed);
    });
    std::thread::scope(|scope| {
        let removal = scope.spawn(|| fs.remove_file(f));
        wait_entered.recv().expect("the removal starts");
        assert!(file.write_all(b"refused").is_err());
        removal.join().expect("the thread ends")
    })?;
    assert!(removed.load(Ordering::Relaxed));
    Ok(())
}

/// Two layers of one injector count a change once each, and the changes can
/// stop between the two counts of a change let through above. Guards against
/// the stop waiting for that change while it waits for the lock of the stop.
#[test]
fn stop_in_change_ends_with_a_change_between_two_layers_of_one_injector() -> io::Result<()> {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use core::time::Duration;

    let backend = MemFs::new();
    let injector = Arc::new(FaultInjector::new());
    // Between the two layers, so that a removal can be held there.
    let held = FaultFs::new(FaultFs::with_injector(
        backend.clone(),
        Arc::clone(&injector),
    ));
    let hold = held.injector();
    let fs = FaultFs::with_injector(held, Arc::clone(&injector));
    drop(write_file(&fs, "f")?);
    let mut file = write_file(&fs, "g")?;

    let (entered, wait_entered) = std::sync::mpsc::channel();
    hold.hook_removal(
        "f",
        Arc::new(move |_, _| {
            entered.send(()).expect("the test waits");
            std::thread::sleep(Duration::from_millis(100));
        }),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let call = Arc::clone(&calls);
    // The removal's first count passes, the write after it stops the changes.
    injector.stop_in_change(1, 0, move || {
        call.fetch_add(1, Ordering::Relaxed);
    });

    let (ended, wait_ended) = std::sync::mpsc::channel();
    // Not joined before the wait below: a deadlock is to fail the test.
    std::thread::spawn({
        let ended = ended.clone();
        move || {
            let removal = fs.remove_file(Path::new("/d/f"));
            ended.send(removal.is_err()).expect("the test waits");
        }
    });
    wait_entered.recv().expect("the removal starts");
    std::thread::spawn(move || {
        let write = file.write_all(b"refused");
        ended.send(write.is_err()).expect("the test waits");
    });
    for _ in 0..2 {
        let refused = wait_ended
            .recv_timeout(Duration::from_secs(30))
            .expect("the changes stop without a deadlock");
        assert!(refused);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(backend.exists(Path::new("/d/f"))?, "nothing past the stop");
    Ok(())
}

/// A change that comes after the changes stopped is answered only once the
/// call is over. Guards against another thread running on while the process is
/// to be held still.
#[test]
fn stop_in_change_holds_later_changes_until_the_call_is_over() -> io::Result<()> {
    use core::sync::atomic::{AtomicBool, Ordering};

    let fs = FaultFs::new(MemFs::new());
    let mut file = write_file(&fs, "f")?;
    let (entered, wait_entered) = std::sync::mpsc::channel();
    let over = Arc::new(AtomicBool::new(false));
    let end = Arc::clone(&over);
    fs.injector().stop_in_change(0, 0, move || {
        entered.send(()).expect("the test waits");
        std::thread::sleep(core::time::Duration::from_millis(100));
        end.store(true, Ordering::Relaxed);
    });
    std::thread::scope(|scope| {
        scope.spawn(|| assert!(file.write_all(b"refused").is_err()));
        wait_entered.recv().expect("the changes stop");
        assert!(fs.remove_file(Path::new("/d/f")).is_err());
        assert!(over.load(Ordering::Relaxed), "answered during the call");
    });
    Ok(())
}

/// The call is made where the changes stop even if the backend refuses the
/// torn bytes. Guards against a process that waits for the call to end it
/// running on past its last change.
#[test]
fn stop_in_change_calls_even_if_the_torn_write_fails() -> io::Result<()> {
    use core::sync::atomic::{AtomicBool, Ordering};

    let fs = FaultFs::new(MemFs::new());
    drop(write_file(&fs, "f")?);
    let mut unwritable = fs.open(Path::new("/d/f"), &FsOpenOptions::new().read(true))?;
    let called = Arc::new(AtomicBool::new(false));
    let call = Arc::clone(&called);
    fs.injector()
        .stop_in_change(0, 2, move || call.store(true, Ordering::Relaxed));

    assert!(unwritable.write_all(b"abcd").is_err());
    assert!(called.load(Ordering::Relaxed));
    Ok(())
}

/// Only a removal asked by another thread is held, and it takes no place
/// among the counted changes. Guards against a background deletion shifting
/// the point [`FaultInjector::stop_after_changes`] stops a run at.
#[test]
fn a_held_removal_of_another_thread_is_not_counted() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    drop(write_file(&fs, "f")?);
    drop(write_file(&fs, "g")?);
    fs.injector().clear();
    fs.injector().hold_removals_of_other_threads();
    let f = Path::new("/d/f");
    std::thread::scope(|scope| scope.spawn(|| fs.remove_file(f)).join())
        .expect("the thread ends")?;
    assert!(fs.exists(f)?);
    assert_eq!(fs.injector().change_count(), 0);

    fs.remove_file(Path::new("/d/g"))?;
    assert!(!fs.exists(Path::new("/d/g"))?);
    assert_eq!(fs.injector().change_count(), 1);
    assert_eq!(fs.injector().take_held_removals(), [f.to_path_buf()]);
    assert_eq!(
        fs.injector().take_held_removals(),
        [] as [std::path::PathBuf; 0]
    );
    Ok(())
}

#[test]
fn identity_probes_forward_to_inner_backend() {
    let mem = MemFs::new();
    let inner_id = mem.backend_id();
    let inner_caps = mem.capabilities(Path::new("/"));
    let fs = FaultFs::new(mem);

    assert_eq!(
        fs.backend_id(),
        inner_id,
        "backend_id must reflect the wrapped backend (cross-backend hard-link safety)"
    );
    assert_eq!(
        fs.capabilities(Path::new("/")),
        inner_caps,
        "capabilities must reflect the wrapped backend, not a wrapper default"
    );
}

/// A multi-get whose queue hands back every read at a wait for none, as the
/// ring does with large reads the page cache holds, still tells the cache what
/// its loads took: untimed, they never came to be shared between threads.
#[test]
fn a_multi_get_whose_reads_are_back_without_a_wait_times_them() -> crate::Result<()> {
    use crate::{AbstractTree, SeqNo, SequenceNumberCounter};

    let fs: Arc<dyn Fs> = Arc::new(DescriptorFs::eager());
    let cache = Arc::new(crate::Cache::with_capacity_bytes(16 << 20).with_row_cache(false));
    let open = || {
        crate::Config::new(
            "/tree",
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&fs))
        .use_cache(Arc::clone(&cache))
        .with_directory_lock(false)
        .open()
    };
    {
        let tree = open()?;
        for key in 0..64_u8 {
            tree.insert([key], [key; 1_024], u64::from(key));
        }
        tree.flush_active_memtable(0)?;
    }
    let tree = open()?;
    assert_eq!(cache.load_estimates_total(), 0, "nothing timed yet");
    std::thread::spawn(move || -> crate::Result<()> {
        crate::inflight::override_load_sampling_on_this_thread(Some(true));
        let values = tree.multi_get((0..64_u8).map(|key| [key]), SeqNo::MAX)?;
        for (key, got) in (0..64_u8).zip(values) {
            assert_eq!(got.as_deref(), Some(&[key; 1_024][..]), "key {key}");
        }
        Ok(())
    })
    .join()
    .expect("reader")?;
    assert!(cache.load_estimates_total() > 0, "the reads were timed");
    Ok(())
}

/// Two multi-gets of the same two values at once: the one that reads them
/// hands the first over undecoded while its second is still being read, and
/// the one waiting decodes it. Decoded by the reading thread alone, a batch
/// kept every waiting thread for as long as all its values took together.
#[test]
fn a_multi_get_decodes_a_value_another_one_read_and_has_yet_to_decode() -> crate::Result<()> {
    for len in OFFERED_LENS {
        a_waiting_read_decodes_what_a_multi_get_offers(len, Offered::Cold, WAITING_BATCH)?;
    }
    Ok(())
}

/// As above, with point reads waiting.
#[test]
fn a_point_read_decodes_a_value_a_multi_get_read_and_has_yet_to_decode() -> crate::Result<()> {
    for len in OFFERED_LENS {
        a_waiting_read_decodes_what_a_multi_get_offers(len, Offered::Cold, WAITING_POINT_READS)?;
    }
    Ok(())
}

/// A value that does not check out is refused to the read that decodes it for
/// the others and to the one that read it alike, whichever of the batch's two
/// it is, and the other value still reaches both.
#[test]
fn a_damaged_value_is_refused_by_every_read_sharing_its_load() -> crate::Result<()> {
    for len in OFFERED_LENS {
        for (key, waiting) in [
            (0, WAITING_BATCH),
            (1, WAITING_BATCH),
            (1, WAITING_POINT_READS),
        ] {
            a_waiting_read_decodes_what_a_multi_get_offers(len, Offered::Damaged(key), waiting)?;
        }
    }
    Ok(())
}

/// What the two values are when a multi-get and another read ask for them.
#[derive(Clone, Copy)]
enum Offered {
    Cold,
    /// Cold, the value of this key changed in its file.
    Damaged(u8),
    /// Cold but for the heads of both and their first chunks.
    HeadsCached,
}

/// A value in chunks, one in a frame of its own, and a packed record.
const OFFERED_LENS: [u32; 3] = [1_000_000, 100_000, 5_000];

type ReadThree = fn(&crate::AnyTree) -> crate::Result<Vec<Option<crate::UserValue>>>;

/// How many loads a read of the keys 0 to 2 waits on at once, and that read.
const WAITING_BATCH: (usize, ReadThree) = (2, |tree| {
    crate::AbstractTree::multi_get(tree, [[0_u8], [1], [2]], crate::SeqNo::MAX)
});
const WAITING_POINT_READS: (usize, ReadThree) = (1, |tree| {
    // All of them read before the first failure is looked at.
    let got = [0_u8, 1, 2].map(|key| crate::AbstractTree::get(tree, [key], crate::SeqNo::MAX));
    got.into_iter().collect()
});

/// Holds a multi-get's read of the first of two values of `len` bytes until
/// the read `waiting` waits for it, and its read of the second until the first
/// is decoded and the second waited for.
fn a_waiting_read_decodes_what_a_multi_get_offers(
    len: u32,
    offered: Offered,
    (waits, waiting): (usize, ReadThree),
) -> crate::Result<()> {
    use crate::inflight::override_load_sampling_on_this_thread as sample_loads;
    use crate::{AbstractTree, SeqNo, SequenceNumberCounter};
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    let value = |key: u8| -> Vec<u8> { (0..len).map(|i| (i % 251) as u8 ^ key).collect() };
    let fs = Arc::new(DescriptorFs::eager());
    let cache = Arc::new(
        crate::Cache::with_capacity_bytes(64 << 20)
            .with_row_cache(false)
            .with_load_coalescing_after(Duration::ZERO),
    );
    let tree = crate::Config::new(
        "/tree",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::<DescriptorFs>::clone(&fs))
    .use_cache(Arc::clone(&cache))
    .with_directory_lock(false)
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(1),
    ))
    .blob_compression(crate::CompressionType::None)
    .blob_cache_fill(crate::config::BlobCacheFill::Always)
    .open()?;
    for key in [0_u8, 1] {
        tree.insert([key], value(key), u64::from(key));
    }
    tree.flush_active_memtable(0)?;
    // Only the waiting thread times its loads, and it reads nothing: what is
    // timed is a value it decoded.
    sample_loads(Some(false));
    assert!(tree.contains_key([0], SeqNo::MAX)? && tree.contains_key([1], SeqNo::MAX)?);
    let mut damaged = None;
    match offered {
        Offered::Cold => {}
        Offered::Damaged(key) => {
            // The tree's own path: opened absolute, on Windows with a drive.
            let blobs = tree.tree_config().path.join(crate::file::BLOBS_FOLDER);
            damage_in_blob_files(&fs, &blobs, &value(key))?;
            damaged = Some(key);
        }
        Offered::HeadsCached => {
            let crate::AnyTree::Blob(tree) = &tree else {
                panic!("opened with separated values");
            };
            for key in [0_u8, 1] {
                assert_eq!(
                    tree.get_range([key], 0..9, SeqNo::MAX)?.as_deref(),
                    value(key).get(..9)
                );
            }
        }
    }
    let before = cache.load_estimates_total();

    let entered = Arc::new(std::sync::Barrier::new(2));
    let reads = Arc::new(AtomicUsize::new(0));
    {
        let (entered, reads, cache) =
            (Arc::clone(&entered), Arc::clone(&reads), Arc::clone(&cache));
        let hooked = fs.before_read.set(Box::new(move |read| {
            if read < len as usize {
                return;
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                entered.wait();
                while cache.load_waiters() < waits {
                    assert!(Instant::now() < deadline, "nobody waits for the values");
                    std::thread::yield_now();
                }
            } else {
                while cache.load_estimates_total() == before || cache.load_waiters() == 0 {
                    assert!(Instant::now() < deadline, "nobody decoded the first value");
                    std::thread::yield_now();
                }
            }
        }));
        assert!(hooked.is_ok(), "hooked once");
    }
    let reading = std::thread::spawn({
        let tree = tree.clone();
        move || {
            sample_loads(Some(false));
            tree.multi_get([[0_u8], [1], [2]], SeqNo::MAX)
        }
    });
    entered.wait();
    let waiting = std::thread::spawn(move || {
        sample_loads(Some(true));
        (waiting(&tree), tree)
    });
    let reading = reading.join().expect("reader");
    let (waiting, tree) = waiting.join().expect("reader");
    for got in [reading, waiting] {
        if damaged.is_some() {
            assert!(
                matches!(got, Err(crate::Error::ChecksumMismatch { .. })),
                "{got:?}"
            );
            continue;
        }
        assert_eq!(
            got?.iter().map(Option::as_deref).collect::<Vec<_>>(),
            [Some(&*value(0)), Some(&*value(1)), None]
        );
    }
    assert_eq!(reads.load(Ordering::SeqCst), 2, "one read of each value");
    assert_eq!(cache.loads_in_flight(), 0, "no load stays registered");
    if let Some(key) = damaged {
        let intact = 1 - key;
        assert_eq!(
            tree.get([intact], SeqNo::MAX)?.as_deref(),
            Some(&*value(intact))
        );
    }
    Ok(())
}

/// Changes one byte in the middle of `value` where a file of `blobs` holds it
/// as it is, or the start of it where it is stored in chunks.
fn damage_in_blob_files(fs: &DescriptorFs, blobs: &Path, value: &[u8]) -> crate::Result<()> {
    let start = value.get(..4_096).unwrap_or(value);
    for entry in fs.read_dir(blobs)? {
        let file = fs.open(&entry.path, &FsOpenOptions::new().read(true))?;
        let mut bytes = vec![0; usize::try_from(file.metadata()?.len).expect("fits")];
        assert_eq!(file.read_at(&mut bytes, 0)?, bytes.len());
        let Some(at) = bytes.windows(start.len()).position(|part| part == start) else {
            continue;
        };
        *bytes.get_mut(at + start.len() / 2).expect("in the value") ^= 0xFF;
        let mut file = fs.open(
            &entry.path,
            &FsOpenOptions::new().write(true).truncate(true),
        )?;
        file.write_all(&bytes)?;
        return Ok(());
    }
    panic!("no blob file holds the value");
}

/// A multi-get of two values that lie in one block waits for the one read
/// another multi-get makes of it, and takes both out of what that read.
#[cfg(feature = "lz4")]
#[test]
fn a_multi_get_takes_every_value_of_a_block_another_one_reads() -> crate::Result<()> {
    use crate::{AbstractTree, SeqNo, SequenceNumberCounter};
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    let fs = Arc::new(DescriptorFs::eager());
    let cache = Arc::new(
        crate::Cache::with_capacity_bytes(64 << 20)
            .with_row_cache(false)
            .with_load_coalescing_after(Duration::ZERO),
    );
    let tree = crate::Config::new(
        "/tree",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_shared_fs(Arc::<DescriptorFs>::clone(&fs))
    .use_cache(Arc::clone(&cache))
    .with_directory_lock(false)
    .with_kv_separation(Some(
        crate::KvSeparationOptions::default().separation_threshold(1),
    ))
    .blob_compression(crate::CompressionType::Lz4)
    .blob_cache_fill(crate::config::BlobCacheFill::Always)
    .open()?;
    for key in [0_u8, 1] {
        tree.insert([key], vec![key; 1_000], u64::from(key));
    }
    tree.flush_active_memtable(0)?;
    assert!(tree.contains_key([0], SeqNo::MAX)? && tree.contains_key([1], SeqNo::MAX)?);

    let entered = Arc::new(std::sync::Barrier::new(2));
    let reads = Arc::new(AtomicUsize::new(0));
    {
        let (entered, reads, cache) =
            (Arc::clone(&entered), Arc::clone(&reads), Arc::clone(&cache));
        let hooked = fs.before_read.set(Box::new(move |_| {
            if reads.fetch_add(1, Ordering::SeqCst) > 0 {
                return;
            }
            entered.wait();
            let deadline = Instant::now() + Duration::from_secs(10);
            // Both values of the waiting batch hold the one load.
            while cache.load_waiters() < 2 {
                assert!(Instant::now() < deadline, "nobody waits for the block");
                std::thread::yield_now();
            }
        }));
        assert!(hooked.is_ok(), "hooked once");
    }
    let batch = || {
        let tree = tree.clone();
        std::thread::spawn(move || tree.multi_get([[0_u8], [1], [2]], SeqNo::MAX))
    };
    let reading = batch();
    entered.wait();
    let waiting = batch();
    for got in [reading, waiting] {
        assert_eq!(
            got.join()
                .expect("reader")?
                .iter()
                .map(Option::as_deref)
                .collect::<Vec<_>>(),
            [Some(&[0; 1_000][..]), Some(&[1; 1_000][..]), None]
        );
    }
    assert_eq!(reads.load(Ordering::SeqCst), 1, "one read of the block");
    assert_eq!(cache.loads_in_flight(), 0, "no load stays registered");
    Ok(())
}

/// A point read of a value whose head a range read has cached waits for the
/// multi-get that reads it whole, and decodes what that one offers.
#[test]
fn a_point_read_of_a_value_with_a_cached_head_decodes_what_a_multi_get_offers() -> crate::Result<()>
{
    a_waiting_read_decodes_what_a_multi_get_offers(
        1_000_000,
        Offered::HeadsCached,
        WAITING_POINT_READS,
    )
}

/// A read into a buffer already filled by an earlier one reads the whole
/// buffer again from its offset, so a rule on an offset it covers fails it.
/// Guards against screening only the unfilled part, which misses the rule.
#[test]
fn a_read_into_a_filled_buffer_is_screened_over_all_it_reads() -> io::Result<()> {
    let fs = FaultFs::new(MemFs::new());
    let mut file = write_file(&fs, "f")?;
    file.write_all(&[7; 16 * 1024])?;
    drop(file);
    let file = fs.open(Path::new("/d/f"), &FsOpenOptions::new().read(true))?;
    fs.injector().arm(
        FaultRule::new(FaultOp::ReadAt, Fault::Error(ErrorKind::Other))
            .on_path("f")
            .at_offset(6_000),
    );

    let mut memory = [core::mem::MaybeUninit::<u8>::uninit(); 4_096];
    let mut buf = crate::fs::ReadBuf::uninit(&mut memory);
    file.read_at_buf(&mut buf, 0)?;
    assert_eq!(buf.filled(), 4_096);
    assert!(
        file.read_at_buf(&mut buf, 4_096).is_err(),
        "the read covers offset 6000"
    );
    Ok(())
}
