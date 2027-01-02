// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

//! Read-prefetch hints for the point-read hot path.
//!
//! A filter probe reads a window of words at a hash-derived place, and so does
//! a lookup in the block cache: effectively random addresses, whose first
//! access is a cold cache miss on essentially every read. Asked for ahead, the
//! miss overlaps the work before it, and the misses of many keys overlap each
//! other.
//!
//! A prefetch is a pure hint: it never faults (even on an invalid address),
//! never changes the result, and degrades to a no-op on targets without a
//! prefetch intrinsic, so the filter answer stays bit-identical on every path.
//! Architecture selection is by `cfg(target_arch)` (the target arch is fixed for
//! a given binary); it is NOT a runtime-detected ISA feature, so there is no
//! SIGILL risk: the x86_64 hint is SSE1, baseline on every x86_64 CPU.

// These are bare hardware-hint wrappers on the point-read hot path: a real
// call would defeat the purpose, so force inlining.
#![expect(
    clippy::inline_always,
    reason = "bare prefetch-intrinsic wrappers on the read hot path must inline"
)]

/// Issues a read-prefetch hint (to all cache levels) for the cache line holding
/// `ptr`. A no-op on targets without a prefetch intrinsic.
#[inline(always)]
pub(crate) fn prefetch_read(ptr: *const u8) {
    #[cfg(target_arch = "x86_64")]
    {
        // `_mm_prefetch` takes the hint as a const generic in current Rust (not a
        // runtime argument). SAFETY: it is SSE1 (baseline on x86_64) and a pure
        // hint; the pointer need not be valid and the call cannot fault.
        unsafe {
            core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_T0 }>(ptr.cast());
        }
    }
    #[cfg(all(target_arch = "x86", target_feature = "sse"))]
    {
        // SAFETY: same as the x86_64 arm; SSE is compile-time enabled here.
        unsafe {
            core::arch::x86::_mm_prefetch::<{ core::arch::x86::_MM_HINT_T0 }>(ptr.cast());
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: `prfm` is a hint; an invalid address does not fault. `readonly`
        // + `nostack` + `preserves_flags` mark it as a pure memory-touch hint.
        unsafe {
            core::arch::asm!(
                "prfm pldl1keep, [{p}]",
                p = in(reg) ptr,
                options(nostack, preserves_flags, readonly),
            );
        }
    }
    #[cfg(not(any(
        target_arch = "x86_64",
        all(target_arch = "x86", target_feature = "sse"),
        target_arch = "aarch64",
    )))]
    {
        let _ = ptr;
    }
}

/// Prefetches the `byte_len`-byte span starting at `base`, one hint per 64-byte
/// cache line. `base` may be computed with `wrapping_add` past the end of its
/// allocation: a prefetch of an out-of-range address is harmless.
#[inline(always)]
pub(crate) fn prefetch_span(base: *const u8, byte_len: usize) {
    const CACHE_LINE: usize = 64;
    let mut off = 0;
    while off < byte_len {
        prefetch_read(base.wrapping_add(off));
        off += CACHE_LINE;
    }
}

/// Prefetches `value` whole: unlike [`prefetch_span`], the line of its last
/// byte too, which is one more where it does not start at a line's start.
#[inline(always)]
pub(crate) fn prefetch_value<T>(value: &T) {
    let (base, len) = (core::ptr::from_ref(value).cast::<u8>(), size_of::<T>());
    prefetch_span(base, len);
    prefetch_read(base.wrapping_add(len.wrapping_sub(1)));
}
