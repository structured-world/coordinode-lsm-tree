use super::*;
use crate::comparator::DefaultUserComparator;
use test_log::test;

#[test]
fn test_longest_shared_prefix_length() {
    assert_eq!(3, longest_shared_prefix_length(b"abc", b"abc"));
    assert_eq!(1, longest_shared_prefix_length(b"abc", b"a"));
    assert_eq!(1, longest_shared_prefix_length(b"a", b"abc"));
    assert_eq!(0, longest_shared_prefix_length(b"abc", b""));
    assert_eq!(0, longest_shared_prefix_length(b"", b"abc"));
    assert_eq!(0, longest_shared_prefix_length(b"", b""));
    assert_eq!(0, longest_shared_prefix_length(b"", b""));
    assert_eq!(0, longest_shared_prefix_length(b"abc", b"def"));
    assert_eq!(1, longest_shared_prefix_length(b"abc", b"acc"));
}

/// Reference implementation used by cross-impl equality tests.
/// Identical to the pre-SIMD byte-by-byte version so the SIMD/scalar
/// kernels must agree with it on every input.
fn lsp_reference(s1: &[u8], s2: &[u8]) -> usize {
    s1.iter().zip(s2.iter()).take_while(|(a, b)| a == b).count()
}

#[test]
fn lsp_scalar_on_boundaries_matches_reference() {
    // 0 / 7 / 8 / 9 / 15 / 16 / 17 / 31 / 32 / 33 / 63 / 64 / 127 / 128 — covers all
    // word-stride and AVX2-stride boundary cases.
    for total_len in [
        0_usize, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 127, 128,
    ] {
        for mismatch_at in 0..=total_len {
            let mut a = vec![0xAA; total_len];
            let mut b = a.clone();
            if mismatch_at < total_len {
                #[expect(
                    clippy::expect_used,
                    reason = "test: mismatch_at < total_len = b.len() guarantees in-bounds"
                )]
                {
                    *b.get_mut(mismatch_at).expect("in bounds") ^= 0xFF;
                }
            }
            let got = lsp_scalar(&a, &b);
            let want = lsp_reference(&a, &b);
            assert_eq!(
                want, got,
                "scalar @ len={total_len} mismatch_at={mismatch_at}"
            );

            // Also test asymmetric lengths.
            a.truncate(mismatch_at);
            let got_short = lsp_scalar(&a, &b);
            let want_short = lsp_reference(&a, &b);
            assert_eq!(
                want_short, got_short,
                "scalar asym len={mismatch_at} vs {total_len}"
            );
        }
    }
}

#[test]
fn longest_shared_prefix_length_on_boundaries_matches_reference() {
    // Same coverage as `lsp_scalar_on_boundaries_matches_reference`, but exercises
    // the *dispatched* path — on x86_64 this hits AVX2 when available and SSE2
    // otherwise, on little-endian aarch64 it hits NEON, and on other targets it
    // falls back to the scalar kernel.
    for total_len in [
        0_usize, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 127, 128, 255, 256,
    ] {
        for mismatch_at in 0..=total_len {
            let mut a = vec![0xAA; total_len];
            let mut b = a.clone();
            if mismatch_at < total_len {
                #[expect(
                    clippy::expect_used,
                    reason = "test: mismatch_at < total_len = b.len() guarantees in-bounds"
                )]
                {
                    *b.get_mut(mismatch_at).expect("in bounds") ^= 0xFF;
                }
            }
            let got = longest_shared_prefix_length(&a, &b);
            let want = lsp_reference(&a, &b);
            assert_eq!(
                want, got,
                "dispatch @ len={total_len} mismatch_at={mismatch_at}"
            );

            // Asymmetric lengths — truncate `a` to mismatch_at, leaving `b` at full length.
            a.truncate(mismatch_at);
            let got_short = longest_shared_prefix_length(&a, &b);
            let want_short = lsp_reference(&a, &b);
            assert_eq!(
                want_short, got_short,
                "dispatch asym len={mismatch_at} vs {total_len}"
            );
        }
    }
}

/// SIMD kernels are sensitive to inputs that yield all-equal or all-different
/// 32-byte / 16-byte lanes — both extremes must round-trip to the reference impl.
/// Also covers asymmetric "one empty" pairs across all kernels.
#[test]
fn lsp_extreme_byte_patterns_match_reference() {
    for &(label, byte_a, byte_b) in &[
        ("all_zero_equal", 0x00_u8, 0x00_u8),
        ("all_ff_equal", 0xFF, 0xFF),
        ("zero_vs_ff", 0x00, 0xFF),
        ("alternating_match", 0x55, 0x55),
    ] {
        for len in [0_usize, 1, 8, 15, 16, 31, 32, 33, 63, 64, 128, 1023] {
            let a = vec![byte_a; len];
            let b = vec![byte_b; len];
            let want = lsp_reference(&a, &b);
            assert_eq!(want, lsp_scalar(&a, &b), "scalar {label} len={len}");
            assert_eq!(
                want,
                longest_shared_prefix_length(&a, &b),
                "dispatch {label} len={len}"
            );
        }
    }

    // One-empty pairs — important boundary because every SIMD kernel's main
    // loop is skipped (min_len == 0).
    for len in [0_usize, 1, 8, 32, 128, 1024] {
        let nonempty = vec![0x42_u8; len];
        assert_eq!(0, lsp_scalar(&nonempty, &[]));
        assert_eq!(0, lsp_scalar(&[], &nonempty));
        assert_eq!(0, longest_shared_prefix_length(&nonempty, &[]));
        assert_eq!(0, longest_shared_prefix_length(&[], &nonempty));
    }
}

/// Shared boundary-walk used by every per-kernel test: for each `total_len`
/// in the SIMD-stride-boundary set, flip the byte at `mismatch_at` (or none,
/// at `mismatch_at == total_len`) and assert the kernel under test agrees
/// with the byte-by-byte reference, both at full and asymmetric lengths.
//
// cfg-gated to mirror the union of its callers (SSE2/AVX2/AVX-512 on x86,
// NEON on LE aarch64, where the target carries the vector registers). On
// other targets (riscv64, powerpc64, BE aarch64) no per-kernel test fires, so
// the helper would trip dead_code without the cfg.
#[cfg(any(lsp_x86, lsp_neon))]
fn assert_kernel_matches_reference<F: Fn(&[u8], &[u8]) -> usize>(label: &str, kernel: F) {
    for total_len in [
        0_usize, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 127, 128, 255, 256,
    ] {
        for mismatch_at in 0..=total_len {
            let mut a = vec![0xAA; total_len];
            let mut b = a.clone();
            if mismatch_at < total_len {
                #[expect(
                    clippy::expect_used,
                    reason = "test: mismatch_at < total_len = b.len() guarantees in-bounds"
                )]
                {
                    *b.get_mut(mismatch_at).expect("in bounds") ^= 0xFF;
                }
            }
            let want = lsp_reference(&a, &b);
            assert_eq!(
                want,
                kernel(&a, &b),
                "{label} @ len={total_len} mismatch_at={mismatch_at}"
            );

            // Asymmetric: truncate `a` to `mismatch_at`, leave `b` at full length.
            a.truncate(mismatch_at);
            let want_short = lsp_reference(&a, &b);
            assert_eq!(
                want_short,
                kernel(&a, &b),
                "{label} asym len={mismatch_at} vs {total_len}"
            );
        }
    }
}

/// Direct test for the SSE2 16-byte kernel. Required because CI `x86_64` runners
/// have AVX2 → the dispatch path never hits `lsp_sse2` and coverage would be
/// 0% even though all dispatched tests pass. Calling the kernel directly
/// guarantees the SSE2-path exercise the boundary cases.
#[cfg(lsp_x86)]
#[test]
fn lsp_sse2_on_boundaries_matches_reference() {
    // On x86_64 SSE2 is the mandatory ISA baseline; on 32-bit x86 it is not
    // guaranteed (pre-Pentium-4 lacks it), so runtime-detect before calling.
    #[cfg(target_arch = "x86")]
    if !std::is_x86_feature_detected!("sse2") {
        return;
    }
    // SAFETY: SSE2 is the x86_64 baseline / runtime-verified on x86 above.
    assert_kernel_matches_reference("sse2", |a, b| unsafe { lsp_sse2(a, b) });
}

/// Direct test for the AVX2 32-byte kernel, gated by runtime CPU detection.
/// Without this, AVX2 lines are only exercised via the dispatched path, which
/// is fine for coverage on AVX2-capable runners — but the direct test makes
/// the AVX2 contract explicit (matches reference on every boundary case).
#[cfg(lsp_x86)]
#[test]
fn lsp_avx2_on_boundaries_matches_reference() {
    if !std::is_x86_feature_detected!("avx2") {
        // No AVX2 on this host — nothing to verify directly.
        return;
    }
    // SAFETY: AVX2 availability just verified via runtime CPU feature detection.
    assert_kernel_matches_reference("avx2", |a, b| unsafe { lsp_avx2(a, b) });
}

/// Direct test for the AVX-512BW 64-byte kernel, gated by runtime CPU detection.
/// CI `x86_64` runners may or may not expose AVX-512 (consumer Intel 11th gen+
/// dropped it; AMD Zen4+ and Intel server keep it), so the dispatched path can't
/// be relied on to reach `lsp_avx512`. This direct test exercises it whenever the
/// host supports AVX-512BW and is a no-op otherwise.
#[cfg(lsp_x86)]
#[test]
fn lsp_avx512_on_boundaries_matches_reference() {
    if !std::is_x86_feature_detected!("avx512bw") {
        // No AVX-512BW on this host — nothing to verify directly.
        return;
    }
    // SAFETY: AVX-512BW availability just verified via runtime CPU feature detection.
    assert_kernel_matches_reference("avx512bw", |a, b| unsafe { lsp_avx512(a, b) });
}

/// Exhaustively covers the kernel-selection ladder on any x86 host: the
/// runtime dispatch can only exercise the lane the test CPU exposes, but
/// `select_lsp_kernel` is a pure function of the detected-feature flags, so
/// every arm (AVX-512BW, AVX2, SSE2, scalar fallback) is reachable here.
#[cfg(lsp_x86)]
#[test]
fn select_lsp_kernel_picks_widest_available_lane() {
    use core::ptr::fn_addr_eq;
    let pick = |avx512bw, avx2, sse2| {
        select_lsp_kernel(LspCpuFeatures {
            avx512bw,
            avx2,
            sse2,
        })
    };
    assert!(fn_addr_eq(pick(true, true, true), lsp_avx512 as LspKernel));
    assert!(fn_addr_eq(pick(false, true, true), lsp_avx2 as LspKernel));
    assert!(fn_addr_eq(pick(false, false, true), lsp_sse2 as LspKernel));
    assert!(fn_addr_eq(
        pick(false, false, false),
        lsp_scalar as LspKernel
    ));
    // The widest available lane wins even when narrower lanes are absent.
    assert!(fn_addr_eq(
        pick(true, false, false),
        lsp_avx512 as LspKernel
    ));
}

/// A target whose ABI carries the vector registers resolves a vector kernel:
/// `lsp_x86` / `lsp_neon` come from the build script, so a build that lost
/// them would compare prefixes through the scalar kernel everywhere, correct
/// and slow, and nothing else would notice. A target with SSE2 or NEON among
/// its own features has those registers and a CPU that runs the kernel.
#[cfg(any(
    all(
        any(target_arch = "x86_64", target_arch = "x86"),
        target_feature = "sse2"
    ),
    all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    )
))]
#[test]
fn a_target_with_vector_registers_resolves_a_vector_kernel() {
    assert!(!core::ptr::fn_addr_eq(
        resolve_lsp_kernel(),
        lsp_scalar as LspKernel
    ));
}

/// Direct test for the NEON 16-byte kernel on LE aarch64. Required because
/// CI codecov runs on `x86_64` Linux — the NEON kernel never executes there
/// even when cross-compiling, but this test gates onto LE aarch64 runners
/// (e.g. macos-latest on M1/M2) to keep the path covered.
#[cfg(lsp_neon)]
#[test]
fn lsp_neon_on_boundaries_matches_reference() {
    // SAFETY: the kernel is compiled only for a target whose own features
    // include NEON.
    assert_kernel_matches_reference("neon", |a, b| unsafe { lsp_neon(a, b) });
}

// All implementations must agree with the byte-by-byte reference for any input —
// proptest version with random byte patterns up to 1 KiB.
proptest::proptest! {
    #[test]
    fn lsp_scalar_equals_reference(
        s1 in proptest::collection::vec(proptest::num::u8::ANY, 0..=1024),
        s2 in proptest::collection::vec(proptest::num::u8::ANY, 0..=1024),
    ) {
        proptest::prop_assert_eq!(lsp_scalar(&s1, &s2), lsp_reference(&s1, &s2));
    }

    #[test]
    fn longest_shared_prefix_length_equals_reference(
        s1 in proptest::collection::vec(proptest::num::u8::ANY, 0..=1024),
        s2 in proptest::collection::vec(proptest::num::u8::ANY, 0..=1024),
    ) {
        proptest::prop_assert_eq!(longest_shared_prefix_length(&s1, &s2), lsp_reference(&s1, &s2));
    }
}

#[test]
fn test_compare_prefixed_slice() {
    use core::cmp::Ordering::{Equal, Greater, Less};

    assert_eq!(
        Greater,
        compare_prefixed_slice(&[0, 161], &[], &[0], &DefaultUserComparator)
    );

    assert_eq!(
        Equal,
        compare_prefixed_slice(b"abc", b"xyz", b"abcxyz", &DefaultUserComparator)
    );
    assert_eq!(
        Equal,
        compare_prefixed_slice(b"abc", b"", b"abc", &DefaultUserComparator)
    );
    assert_eq!(
        Equal,
        compare_prefixed_slice(b"abc", b"abc", b"abcabc", &DefaultUserComparator)
    );
    assert_eq!(
        Equal,
        compare_prefixed_slice(b"", b"", b"", &DefaultUserComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"a", b"", b"y", &DefaultUserComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"a", b"", b"yyy", &DefaultUserComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"a", b"", b"yyy", &DefaultUserComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"yyyy", b"a", b"yyyyb", &DefaultUserComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"yyy", b"b", b"yyyyb", &DefaultUserComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"abc", b"d", b"abce", &DefaultUserComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"ab", b"", b"ac", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"a", b"", b"", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"", b"a", b"", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"a", b"a", b"", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"b", b"a", b"a", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"a", b"b", b"a", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"abc", b"xy", b"abcw", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"ab", b"cde", b"a", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"abcd", b"zz", b"abc", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"abc", b"d", b"abc", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"aaaa", b"aaab", b"aaaaaaaa", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"aaaa", b"aaba", b"aaaaaaaa", &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"abcd", b"x", b"abc", &DefaultUserComparator)
    );

    assert_eq!(
        Less,
        compare_prefixed_slice(&[0x7F], &[], &[0x80], &DefaultUserComparator)
    );
    assert_eq!(
        Greater,
        compare_prefixed_slice(&[0xFF], &[], &[0x10], &DefaultUserComparator)
    );
}

/// Reverse comparator to exercise the Vec-allocation slow path.
struct ReverseComparator;
impl crate::comparator::UserComparator for ReverseComparator {
    fn name(&self) -> &'static str {
        "test-reverse"
    }

    fn compare(&self, a: &[u8], b: &[u8]) -> core::cmp::Ordering {
        b.cmp(a)
    }
}

#[test]
fn test_compare_prefixed_slice_custom_comparator() {
    use core::cmp::Ordering::{Equal, Greater, Less};

    use crate::comparator::UserComparator as _;
    assert_eq!(ReverseComparator.name(), "test-reverse");

    // With reverse comparator, "abc" > "xyz" (reversed)
    assert_eq!(
        Greater,
        compare_prefixed_slice(b"ab", b"c", b"xyz", &ReverseComparator)
    );
    assert_eq!(
        Less,
        compare_prefixed_slice(b"xy", b"z", b"abc", &ReverseComparator)
    );
    assert_eq!(
        Equal,
        compare_prefixed_slice(b"ab", b"c", b"abc", &ReverseComparator)
    );
    // Empty cases
    assert_eq!(
        Equal,
        compare_prefixed_slice(b"", b"", b"", &ReverseComparator)
    );
    assert_eq!(
        Less, // reversed: non-empty > empty
        compare_prefixed_slice(b"a", b"", b"", &ReverseComparator)
    );
}

/// The byte the read-ahead tests' file holds at offset `at`: its offset's
/// low byte times seven, so a frame's bytes tell where it came from.
#[cfg(feature = "std")]
fn patterned(at: u64) -> u8 {
    u8::try_from(at & 0xFF).unwrap_or(0).wrapping_mul(7)
}

/// A file of `len` [`patterned`] bytes.
#[cfg(feature = "std")]
fn patterned_file(len: u64) -> crate::Result<(tempfile::TempDir, std::fs::File)> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("blocks");
    let bytes: Vec<u8> = (0..len).map(patterned).collect();
    std::fs::write(&path, &bytes)?;
    Ok((dir, std::fs::File::open(&path)?))
}

/// What a scan's read of the `len` bytes at `offset` takes through its
/// read-ahead, a window free to reach as far as its size.
#[cfg(feature = "std")]
fn frame_of(
    scan: &ScanAhead,
    file: &std::fs::File,
    offset: u64,
    len: u32,
) -> crate::Result<Option<crate::Slice>> {
    let handle = BlockHandle::new(crate::table::block::BlockOffset(offset), len);
    let frame = scan.frame(
        file,
        &handle,
        (scan.step(&handle), u64::MAX),
        || Ok(()),
        |_| {},
        |bytes| crate::Slice::from(bytes),
    )?;
    if let Some(frame) = &frame {
        assert_eq!(frame.len(), len as usize);
        for (at, byte) in (offset..).zip(frame.iter()) {
            assert_eq!(*byte, patterned(at));
        }
    }
    Ok(frame)
}

/// A scan reads its first two blocks by themselves and takes the third,
/// and the blocks after it, out of a window read from the third on: a seek
/// that reads a block or two reads nothing ahead.
#[cfg(feature = "std")]
#[test]
fn a_scan_reads_ahead_from_its_third_block_in_a_row() -> crate::Result<()> {
    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);

    assert!(frame_of(&scan, &file, 0, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 1_000, 1_000)?.is_none());
    // The first window is 8 KiB from the third block on: eight blocks.
    for block in 2..10 {
        assert!(
            frame_of(&scan, &file, block * 1_000, 1_000)?.is_some(),
            "block {block}"
        );
    }
    // The block the window ends inside is read with the next window.
    assert!(frame_of(&scan, &file, 10_000, 1_000)?.is_some());
    Ok(())
}

/// What a scan asks of its file is the window, when it reads one: it is
/// told of the window's bytes as the window is asked for, of nothing for a
/// block it then takes out of the window, and of nothing for a block it
/// leaves to the read of a block by itself, which counts its own. The
/// handle's size is checked here only for a block taken here: the read of a
/// block by itself checks its own.
#[cfg(feature = "std")]
#[test]
fn a_scan_is_charged_the_window_it_asks_for() -> crate::Result<()> {
    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);

    let mut asked = Vec::new();
    for block in 0..20u64 {
        let issued = core::cell::Cell::new(None);
        let checked = core::cell::Cell::new(0u32);
        let handle = BlockHandle::new(crate::table::block::BlockOffset(block * 1_000), 1_000);
        let frame = scan.frame(
            &file,
            &handle,
            (scan.step(&handle), u64::MAX),
            || {
                checked.set(checked.get() + 1);
                Ok(())
            },
            |bytes| issued.set(Some(bytes)),
            <[u8]>::len,
        )?;
        assert_eq!(frame.is_some(), block >= 2);
        assert_eq!(checked.get(), u32::from(block >= 2), "block {block}");
        asked.push(issued.get());
    }
    // Blocks 0 and 1 by themselves; a window of 8 KiB at block 2, which
    // holds blocks 2 to 9; one of 16 KiB at block 10, to block 25.
    let expected: Vec<Option<u64>> = (0..20)
        .map(|block| match block {
            2 => Some(8 * 1_024),
            10 => Some(16 * 1_024),
            _ => None,
        })
        .collect();
    assert_eq!(asked, expected);
    Ok(())
}

/// A window asked of a file that fails is still charged, since it was
/// asked, and leaves its block to the read of a block by itself: the window
/// reaches past the block, so its failure does not say the block cannot be
/// read. The scan then counts its blocks afresh before it reads ahead again.
#[cfg(feature = "std")]
#[test]
fn a_window_that_cannot_be_read_leaves_its_block_to_its_own_read() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("blocks");
    std::fs::write(&path, vec![0u8; 16 * 1_024])?;
    // Opened for writing only: every read of it fails.
    let file = std::fs::OpenOptions::new().write(true).open(&path)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);

    let issued = core::cell::Cell::new(0u64);
    let read = |block: u64| {
        let handle = BlockHandle::new(crate::table::block::BlockOffset(block * 1_000), 1_000);
        scan.frame(
            &file,
            &handle,
            (scan.step(&handle), u64::MAX),
            || Ok(()),
            |bytes| issued.set(issued.get() + bytes),
            <[u8]>::len,
        )
    };
    assert!(matches!(read(0), Ok(None)));
    assert!(matches!(read(1), Ok(None)));
    assert!(matches!(read(2), Ok(None)), "the window's read fails");
    assert_eq!(issued.get(), 8 * 1_024);
    // Two more blocks by themselves, then a window again, of the first size.
    assert!(matches!(read(3), Ok(None)));
    assert!(matches!(read(4), Ok(None)));
    assert_eq!(issued.get(), 8 * 1_024);
    assert!(matches!(read(5), Ok(None)));
    assert_eq!(issued.get(), 16 * 1_024);
    Ok(())
}

/// A handle whose size no block can have is refused before a window is
/// asked for it, and the window the scan holds is kept.
#[cfg(feature = "std")]
#[test]
fn a_refused_handle_asks_no_window_and_keeps_the_one_held() -> crate::Result<()> {
    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);
    let issued = core::cell::Cell::new(0u64);
    let refused = |offset: u64| {
        let handle = BlockHandle::new(crate::table::block::BlockOffset(offset), 1_000);
        scan.frame(
            &file,
            &handle,
            (scan.step(&handle), u64::MAX),
            || Err(crate::Error::InvalidHeader("refused")),
            |bytes| issued.set(issued.get() + bytes),
            <[u8]>::len,
        )
    };

    assert!(frame_of(&scan, &file, 0, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 1_000, 1_000)?.is_none());
    assert!(refused(2_000).is_err(), "refused before its window");
    assert_eq!(issued.get(), 0);

    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);
    for block in 0..3 {
        frame_of(&scan, &file, block * 1_000, 1_000)?;
    }
    let inside = BlockHandle::new(crate::table::block::BlockOffset(3_000), 1_000);
    let refused = scan.frame(
        &file,
        &inside,
        (scan.step(&inside), u64::MAX),
        || Err(crate::Error::InvalidHeader("refused")),
        |_| {},
        <[u8]>::len,
    );
    assert!(refused.is_err(), "refused inside the window");
    assert!(frame_of(&scan, &file, 3_000, 1_000)?.is_some());
    Ok(())
}

/// A window ends where the scan says its blocks stop: it asks the file for
/// the bytes up to there and no more, and a block the scan has no block to
/// read after is read by itself.
#[cfg(feature = "std")]
#[test]
fn a_window_reaches_no_further_than_the_scan_says() -> crate::Result<()> {
    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);
    let issued = core::cell::Cell::new(0u64);
    let read = |block: u64, reach: u64| {
        let handle = BlockHandle::new(crate::table::block::BlockOffset(block * 1_000), 1_000);
        scan.frame(
            &file,
            &handle,
            (scan.step(&handle), reach),
            || Ok(()),
            |bytes| issued.set(issued.get() + bytes),
            <[u8]>::len,
        )
    };

    assert!(read(0, u64::MAX)?.is_none());
    assert!(read(1, u64::MAX)?.is_none());
    // Three blocks from the third on, where a window of its size holds eight.
    assert!(read(2, 5_000)?.is_some());
    assert_eq!(issued.get(), 3_000);
    // A block the window holds comes out of it, whatever reach is said then.
    assert!(read(3, 0)?.is_some());
    assert!(read(4, 0)?.is_some());
    // A reach that ends with the block itself is no window, nor is one that
    // ends before it.
    assert!(read(5, 6_000)?.is_none());
    assert!(read(6, 0)?.is_none());
    assert_eq!(issued.get(), 3_000);
    assert!(read(7, 9_000)?.is_some());
    assert_eq!(issued.get(), 5_000);
    Ok(())
}

/// What the read of a scan's block does is decided in one place, as the
/// block is counted: read by itself for the scan's first two blocks and for a
/// block out of order, out of the window for a block the window holds, and
/// with a window of the scan's next size where one is due. With the
/// read-ahead off every block is read by itself.
#[cfg(feature = "std")]
#[test]
fn a_scan_decides_a_blocks_read_as_it_counts_the_block() -> crate::Result<()> {
    use super::Step;

    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);
    // The step a block's read takes, the read then made as that step says.
    let stepped = |scan: &ScanAhead, block: u64| -> crate::Result<Step> {
        let handle = BlockHandle::new(crate::table::block::BlockOffset(block * 1_000), 1_000);
        let step = scan.step(&handle);
        scan.frame(
            &file,
            &handle,
            (step, u64::MAX),
            || Ok(()),
            |_| {},
            <[u8]>::len,
        )?;
        Ok(step)
    };

    assert_eq!(stepped(&scan, 0)?, Step::Alone);
    assert_eq!(stepped(&scan, 1)?, Step::Alone);
    assert_eq!(stepped(&scan, 2)?, Step::Window(8 * 1_024));
    for block in 3..10 {
        assert_eq!(stepped(&scan, block)?, Step::Held, "block {block}");
    }
    assert_eq!(stepped(&scan, 10)?, Step::Window(16 * 1_024));
    assert_eq!(stepped(&scan, 40)?, Step::Alone, "out of order");
    assert_eq!(stepped(&scan, 41)?, Step::Alone);
    assert_eq!(
        stepped(&scan, 42)?,
        Step::Window(8 * 1_024),
        "counted afresh"
    );
    // A block that would end past the largest offset is no block of a file.
    let past = BlockHandle::new(crate::table::block::BlockOffset(u64::MAX - 10), 1_000);
    assert_eq!(scan.step(&past), Step::Alone);

    let off = ScanAhead::default();
    off.up_to(0);
    for block in 0..4 {
        assert_eq!(stepped(&off, block)?, Step::Alone);
    }
    Ok(())
}

/// A scan with no read-ahead, and a read that is no scan's, read every
/// block by itself.
#[cfg(feature = "std")]
#[test]
fn a_read_with_no_read_ahead_takes_no_window() -> crate::Result<()> {
    let (_dir, file) = patterned_file(16 * 1_024)?;
    let off = ScanAhead::default();
    off.up_to(0);
    let plain = ScanAhead::default();
    for block in 0..8 {
        assert!(frame_of(&off, &file, block * 1_000, 1_000)?.is_none());
        assert!(frame_of(&plain, &file, block * 1_000, 1_000)?.is_none());
    }
    Ok(())
}

/// A block read where the one before did not end starts the count again:
/// the scan was not reading its table in order.
#[cfg(feature = "std")]
#[test]
fn a_block_out_of_order_starts_the_count_again() -> crate::Result<()> {
    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);

    assert!(frame_of(&scan, &file, 0, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 1_000, 1_000)?.is_none());
    // A gap, as a block found in the cache leaves: one in a row again.
    assert!(frame_of(&scan, &file, 3_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 4_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 5_000, 1_000)?.is_some());
    // Backward from inside the window is served; before it is not.
    assert!(frame_of(&scan, &file, 6_000, 1_000)?.is_some());
    assert!(frame_of(&scan, &file, 2_000, 1_000)?.is_none());
    Ok(())
}

/// A block the cache held inside the window leaves the scan reading ahead:
/// the blocks after it are in the window, and the next window follows them.
/// A block the cache held past the window's end leaves a gap, and the block
/// after it starts the count again.
#[cfg(feature = "std")]
#[test]
fn a_block_from_the_cache_stops_the_read_ahead_only_past_the_window() -> crate::Result<()> {
    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);

    assert!(frame_of(&scan, &file, 0, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 1_000, 1_000)?.is_none());
    // A window of 8 KiB from block 2 on: blocks 2 to 9. Block 3 comes from
    // the cache and is not asked of the read-ahead.
    assert!(frame_of(&scan, &file, 2_000, 1_000)?.is_some());
    for block in 4..10 {
        assert!(frame_of(&scan, &file, block * 1_000, 1_000)?.is_some());
    }
    // The next window follows on, at twice the size: blocks 10 to 25.
    assert!(frame_of(&scan, &file, 10_000, 1_000)?.is_some());
    assert!(frame_of(&scan, &file, 25_000, 1_000)?.is_some());

    // Block 26 comes from the cache, past the window: block 27 is one in a
    // row again, read by itself, and so is block 28.
    assert!(frame_of(&scan, &file, 27_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 28_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 29_000, 1_000)?.is_some());
    Ok(())
}

/// A scan that forgets its window reads the block again from the file, and
/// keeps its limit.
#[cfg(feature = "std")]
#[test]
fn a_forgotten_window_is_read_again_from_the_file() -> crate::Result<()> {
    let (_dir, file) = patterned_file(64 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);

    assert!(frame_of(&scan, &file, 0, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 1_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 2_000, 1_000)?.is_some());
    scan.forget();
    // Block 3 was in the window: now it is the first of a new count.
    assert!(frame_of(&scan, &file, 3_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 4_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 5_000, 1_000)?.is_some());
    Ok(())
}

/// A window doubles a read up to the scan's limit and no further, and a
/// block larger than the limit is read by itself.
#[cfg(feature = "std")]
#[test]
fn a_window_doubles_up_to_the_scans_limit() -> crate::Result<()> {
    let (_dir, file) = patterned_file(256 * 1_024)?;
    let scan = ScanAhead::default();
    scan.up_to(16 * 1_024);

    // Blocks of 1 KiB: windows of 8 KiB, then 16 KiB, then 16 KiB again.
    let mut windows = Vec::new();
    for block in 0..60u64 {
        let before = scan.window.take();
        let start = before.as_ref().map(|window| window.start);
        scan.window.set(before);
        assert_eq!(
            frame_of(&scan, &file, block * 1_024, 1_024)?.is_some(),
            block >= 2
        );
        let after = scan.window.take();
        if let Some(window) = &after
            && Some(window.start) != start
        {
            windows.push(window.bytes.len());
        }
        scan.window.set(after);
    }
    assert_eq!(windows.first(), Some(&(8 * 1_024)));
    assert!(windows.iter().skip(1).all(|len| *len == 16 * 1_024));

    // A block of 20 KiB does not fit a window of 16 KiB.
    assert!(frame_of(&scan, &file, 60 * 1_024, 20 * 1_024)?.is_none());
    Ok(())
}

/// A window that reaches the end of the file holds what there is, and a
/// frame that would end past the file is left to the read that reports it.
#[cfg(feature = "std")]
#[test]
fn a_window_stops_at_the_end_of_the_file() -> crate::Result<()> {
    let (_dir, file) = patterned_file(5_500)?;
    let scan = ScanAhead::default();
    scan.up_to(32 * 1_024);

    assert!(frame_of(&scan, &file, 0, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 1_000, 1_000)?.is_none());
    assert!(frame_of(&scan, &file, 2_000, 1_000)?.is_some());
    assert!(frame_of(&scan, &file, 3_000, 1_000)?.is_some());
    assert!(frame_of(&scan, &file, 4_000, 1_000)?.is_some());
    // 5,000..6,000 runs past the 5,500 bytes there are.
    assert!(frame_of(&scan, &file, 5_000, 1_000)?.is_none());
    // An offset no file has.
    assert!(frame_of(&scan, &file, u64::MAX - 10, 1_000)?.is_none());
    Ok(())
}
