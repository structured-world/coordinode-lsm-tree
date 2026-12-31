use super::*;
use crate::fs::StdFs;
use std::fs::File;
use std::io::Write;
use test_log::test;

/// The replacement a restore writes beside a blob file is the engine's, so an
/// open sweeps the one a crash left; a name that only resembles it is not.
#[test]
fn blob_dir_entry_owns_the_exact_replacement_name_alone() {
    assert_eq!(
        BlobDirEntry::classify("7.healtmp-0"),
        BlobDirEntry::SalvageTmp(7),
    );
    for name in [
        "7.healtmp-",
        "7.healtmp-x",
        "7.healtmp-01",
        "07.healtmp-1",
        "notes.healtmp-1",
        "7.healtmp-1.bak",
        ".healtmp-1",
    ] {
        assert_eq!(
            BlobDirEntry::classify(name),
            BlobDirEntry::Foreign,
            "{name}"
        );
    }
}

#[test]
fn dict_dir_entry_classifies_the_shapes_the_engine_owns() {
    assert_eq!(DictDirEntry::classify("7"), DictDirEntry::Dict(7));
    assert_eq!(DictDirEntry::classify("0"), DictDirEntry::Dict(0));
    assert_eq!(
        DictDirEntry::classify(&u32::MAX.to_string()),
        DictDirEntry::Dict(u32::MAX),
    );
    assert_eq!(DictDirEntry::classify("7.tmp"), DictDirEntry::Tmp(7));
}

#[test]
fn dict_dir_entry_refuses_every_name_it_does_not_own() {
    // A name that merely LOOKS owned is foreign, so an operator's file beside
    // the dictionaries is never swept: the same exact-shape rule the table and
    // blob grammars enforce.
    for name in [
        "notes.tmp",    // suffix without an id
        "7.tmp.backup", // owned shape with something appended
        "7.dict",       // unknown suffix
        "-1",           // not a u32
        "4294967296",   // one past u32::MAX
        "7 ",           // trailing space
        "",             // empty
        "07x",          // trailing garbage
        // PARSEABLE but not canonical. The engine writes `id.to_string()` and
        // nothing else, so these are an operator's names: sweeping `01.tmp`
        // would break the promise never to touch a foreign file, and reading
        // `01` as id 1 would open the entirely different file `dicts/1`.
        "01",
        "00",
        "+1",
        "01.tmp",
        "+7.tmp",
    ] {
        assert_eq!(
            DictDirEntry::classify(name),
            DictDirEntry::Foreign,
            "{name} must not be classified as engine state",
        );
    }
}

/// A read issued in parts returns the bytes one request returns, for a
/// length the parts divide, one they do not, and ones shorter than the
/// parts' count, from the start of the file and from inside it; and a read
/// past the file's end is short, as one request's is. Guards the parts'
/// offsets and the memory each fills.
#[test]
fn a_read_issued_in_parts_returns_what_one_request_returns() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("parts.bin");
    let bytes: Vec<u8> = (0..3_000_017_u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    File::create(&path)?.write_all(&bytes)?;
    let file = File::open(&path)?;

    for (offset, size) in [
        (0_usize, 0_usize),
        (0, 1),
        (5, 3),
        (0, 4),
        (7, 1 << 20),
        (4_097, (1 << 21) + 13),
        (0, bytes.len()),
    ] {
        let split = read_exact_split(&file, offset as u64, size)?;
        assert_eq!(
            &*split,
            &bytes[offset..offset + size],
            "{size} bytes at {offset}"
        );
        assert_eq!(&*split, &*read_exact(&file, offset as u64, size)?);
    }

    let err = read_exact_split(&file, 10, bytes.len()).unwrap_err();
    assert_eq!(err.kind(), crate::io::ErrorKind::UnexpectedEof);
    let err = read_exact_split(&file, u64::MAX - 1, 16).unwrap_err();
    assert!(matches!(
        err.kind(),
        crate::io::ErrorKind::InvalidInput | crate::io::ErrorKind::UnexpectedEof
    ));
    Ok(())
}

#[test]
fn read_exact_short_read_returns_error() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("short.bin");
    {
        let mut f = File::create(&path)?;
        f.write_all(b"hello")?; // 5 bytes
    }

    let file = File::open(&path)?;
    // Request 10 bytes from a 5-byte file → short read → UnexpectedEof
    let err = read_exact(&file, 0, 10).unwrap_err();
    assert_eq!(err.kind(), crate::io::ErrorKind::UnexpectedEof);

    Ok(())
}

/// A read that tells before it waits fails past the file's end as any read
/// does, however much of it the page cache held, and tells once.
#[test]
fn a_read_that_tells_before_it_waits_is_short_past_the_end() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("short.bin");
    File::create(&path)?.write_all(b"hello")?;

    let file = File::open(&path)?;
    for offset in [0, 2, 5, 9] {
        let mut told = 0;
        let err = read_exact_or(&file, offset, 10, |_| told += 1).unwrap_err();
        assert_eq!(err.kind(), crate::io::ErrorKind::UnexpectedEof, "{offset}");
        assert_eq!(told, 1, "{offset}");
    }
    assert_eq!(&*read_exact_or(&file, 1, 4, |_| {})?, b"ello");
    Ok(())
}

/// A file whose system refuses reads that do not wait, as procfs does, says so
/// and is read as any other.
#[cfg(target_os = "linux")]
#[test]
fn a_file_that_refuses_reads_that_do_not_wait_is_told_apart() -> crate::Result<()> {
    let whole = std::fs::read("/proc/version")?;
    let file = File::open("/proc/version")?;
    let mut told = None;
    let read = read_exact_or(&file, 0, whole.len(), |refused| told = Some(refused))?;
    assert_eq!(*read, whole[..]);
    assert_eq!(told, Some(true));

    // Past the end of a file that does not refuse them, nothing is said.
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("short.bin");
    std::fs::write(&path, b"hello")?;
    let file = File::open(&path)?;
    if !crate::table::tests::refuses_nowait(&file)? {
        read_exact_or(&file, 0, 10, |refused| told = Some(refused)).unwrap_err();
        assert_eq!(told, Some(false));
    }
    Ok(())
}

/// The digest taken before extents are punched out is the one the file has
/// afterwards, for extents within one read of the file, across the edge of
/// two, over several, and at both ends. A cut records it before the punch, so
/// one that differs would leave the file refused as damaged.
#[test]
fn checksum_with_zeroed_extents_is_that_of_the_punched_file() -> crate::Result<()> {
    const READ: u64 = 256 * 1_024;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("extents.bin");
    let bytes: Vec<u8> = (0..900_001_u32).map(|i| (i % 251) as u8 | 1).collect();
    let len = bytes.len() as u64;
    File::create(&path)?.write_all(&bytes)?;

    for start in [0, 777] {
        for extents in [
            &[][..],
            &[(start, 1)],
            &[(start + READ - 5, 10)],
            &[(1_000, 40), (start + READ, READ)],
            &[(5_000, 2 * READ + 7), (len - 3, 3)],
            &[(0, len)],
        ] {
            let mut punched = bytes.clone();
            for (at, byte) in (0..).zip(&mut punched) {
                if extents
                    .iter()
                    .any(|&(from, count)| (from..from + count).contains(&at))
                {
                    *byte = 0;
                }
            }
            let live = punched.split_off(usize::try_from(start).unwrap());
            assert_eq!(
                checksum_from_with_zeroed(&StdFs, &path, start, &[], extents)?,
                crate::hash::hash128(&live),
                "{extents:?} from {start}"
            );
        }
    }
    assert_eq!(std::fs::read(&path)?, bytes, "the file is only read");
    Ok(())
}

#[test]
fn atomic_rewrite() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;

    let path = dir.path().join("test.txt");
    {
        let mut file = File::create(&path)?;
        write!(file, "asdasdasdasdasd")?;
    }

    rewrite_atomic(&path, b"newcontent", &StdFs, SyncMode::Normal)?;

    let content = std::fs::read_to_string(&path)?;
    assert_eq!("newcontent", content);

    Ok(())
}

/// Verifies that `StdFs::rename` atomically replaces an existing
/// destination file — the contract required by `rewrite_atomic`.
#[test]
fn std_fs_rename_replaces_existing_file() -> crate::Result<()> {
    use crate::fs::{Fs, FsOpenOptions};

    let dir = tempfile::tempdir()?;
    let src = dir.path().join("src.txt");
    let dst = dir.path().join("dst.txt");

    // Create both files via Fs trait.
    let opts = FsOpenOptions::new().write(true).create(true);
    let mut f = StdFs.open(&src, &opts)?;
    f.write_all(b"new")?;
    drop(f);

    let mut f = StdFs.open(&dst, &opts)?;
    f.write_all(b"old")?;
    drop(f);

    StdFs.rename(&src, &dst)?;

    // dst now has src content, src is gone.
    let content = std::fs::read_to_string(&dst)?;
    assert_eq!("new", content);
    assert!(!src.exists());

    Ok(())
}
