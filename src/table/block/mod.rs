// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2025-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

pub(crate) mod binary_index;
// Crate-internal: Decoder and Decodable are not part of the public API.
// They are re-exported as pub(crate) below; narrowing the module prevents
// external code from reaching them via lsm_tree::table::block::decoder::*.
pub(crate) mod decoder;
mod encoder;
pub mod hash_index;
pub(crate) mod header;
mod identity;
pub(crate) mod kv_checksum;
mod offset;
mod trailer;
mod transform;
mod r#type;

/// The items the public block iterators yield implement this; it is what
/// turns one into an owned value. Exposed for the fuzz targets, not a stable
/// API.
#[doc(hidden)]
pub use decoder::ParsedItem;
pub(crate) use decoder::{Decodable, Decoder, DecoderMeta};
pub(crate) use encoder::{Encodable, Encoder};
pub use header::{ChecksumAt, Header};
pub use identity::BlockIdentity;
pub use offset::BlockOffset;
pub(crate) use trailer::{TRAILER_LEN, TRAILER_START_MARKER, Trailer};
pub use transform::{BlockTransform, CompressionContext, EccParams};
pub use r#type::BlockType;

#[cfg(zstd_any)]
use crate::compression::CompressionProvider as _;

use crate::{
    Checksum, CompressionType, Slice,
    coding::{Decode, Encode},
    fs::FsFile,
    table::BlockHandle,
};
use alloc::borrow::Cow;
// Vec lives in the std prelude on std builds; pull it from alloc on no-std so
// this module's heap buffers resolve under `--no-default-features --features alloc`.
#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

/// Safety cap on block payload size (256 MiB).
///
/// Enforced on both write and read paths to prevent producing or accepting
/// blocks that are unreasonably large. Intentionally stricter than the
/// on-disk format limit (`u32::MAX`) to guard against decompression bombs
/// and OOM from crafted/malicious SST files.
///
/// NOTE: Intentionally duplicated in `vlog::blob_file` (writer as `usize`,
/// reader as `usize`) rather than shared, because blocks and blobs are
/// independent storage formats that may diverge in the future.
const MAX_DECOMPRESSION_SIZE: u32 = 256 * 1024 * 1024;

/// Exact parity trailer size for a given data length under the supplied
/// shard scheme `params` (`data_shards`, `parity_shards`).
///
/// `parity_len(N) = shard_bytes(N) * parity_shards` where
/// `shard_bytes(N) = ceil(N / data_shards) rounded up to the nearest even`.
/// Mirrors `crate::ecc::parity_len` byte-for-byte but is available
/// without the `page_ecc` cargo feature — the parity trailer length is
/// NOT stored in the block header; the read path derives it from
/// `data_length` and the per-SST scheme whenever a block's `ECC_PARITY`
/// flag is set, so writer and reader always agree on the trailer size
/// without a per-block length field to corrupt or forge.
///
/// Returns zero for `data_length == 0` to match
/// `crate::ecc::encode_parity`'s empty-payload short-circuit.
#[inline]
pub(crate) fn expected_parity_len(data_length: u32, params: EccParams) -> u32 {
    // SEC-DED: one parity byte per 8-byte word (matches
    // `crate::secded::block_parity_len`); no shard arithmetic.
    let (data_shards, parity_shards) = match params {
        EccParams::Secded => return data_length.div_ceil(8),
        EccParams::Shard {
            data_shards,
            parity_shards,
        } => (u32::from(data_shards), u32::from(parity_shards)),
    };
    if data_length == 0 || data_shards == 0 || parity_shards == 0 {
        return 0;
    }
    // ceil(N / data_shards). The division never increases the value and the
    // remainder bump only fires when there IS a remainder (so the quotient is
    // already below the dividend), keeping this within u32 — plain arithmetic.
    let ceil = (data_length / data_shards) + u32::from(!data_length.is_multiple_of(data_shards));
    // Round up to even (the `reed-solomon-simd` engine requires shard sizes that
    // are a multiple of two; XOR shares the layout). With `data_shards == 1` and
    // a `u32::MAX` data length, `ceil` is an odd `u32::MAX`, so the +1 must
    // saturate; a corrupt header reaching here is rejected downstream.
    let shard_bytes = ceil.saturating_add(u32::from(!ceil.is_multiple_of(2)));
    // `parity_shards` is a u8 (≤ 255), so for a large block with many parity
    // shards the product CAN exceed u32 — saturate. An over-large parity length
    // is rejected against the actual block downstream, so the clamp is safe.
    shard_bytes.saturating_mul(parity_shards)
}

/// Bytes a `block_type` block of `payload` bytes takes on disk, bounded from
/// above: its header, the codec's worst case, the encryption overhead and the
/// parity trailer. Used to estimate a table's size before its blocks are
/// written.
pub(crate) fn framed_len_bound(
    payload: u64,
    block_type: BlockType,
    compression: crate::CompressionType,
    encryption: Option<&dyn crate::encryption::EncryptionProvider>,
    ecc: Option<EccParams>,
) -> u64 {
    // A payload held in memory fits `usize`; the widening back is lossless.
    let compressed = usize::try_from(payload)
        .map_or(payload, |len| compression.compressed_len_bound(len) as u64);
    let data = compressed + encryption.map_or(0, |e| u64::from(e.max_overhead()));
    // A block past `u32::MAX` bytes is refused when it is written, so its
    // parity never reaches the file; the saturated length only has to keep
    // the estimate above the target that refusal protects.
    let parity = ecc.map_or(0, |p| {
        expected_parity_len(u32::try_from(data).unwrap_or(u32::MAX), p)
    });
    Header::header_len(block_type) as u64 + data + u64::from(parity)
}

/// Heap bytes writing such a block allocates beside its payload, bounded from
/// above: nothing when it is written as is, else the transformed frame. A
/// block both compressed and encrypted is sealed from the compressor's buffer
/// into a new one, so the compressed bytes are live besides the frame.
pub(crate) fn transform_scratch_bound(
    payload: u64,
    block_type: BlockType,
    compression: crate::CompressionType,
    encryption: Option<&dyn crate::encryption::EncryptionProvider>,
    ecc: Option<EccParams>,
) -> u64 {
    let compressed = compression != crate::CompressionType::None;
    if !compressed && encryption.is_none() && ecc.is_none() {
        return 0;
    }
    let sealed_from = if compressed && encryption.is_some() {
        // A payload held in memory fits `usize`; the widening back is lossless.
        usize::try_from(payload).map_or(payload, |len| compression.compressed_len_bound(len) as u64)
    } else {
        0
    };
    framed_len_bound(payload, block_type, compression, encryption, ecc) + sealed_from
}

/// How a block's frame is read from its file.
#[derive(Clone, Copy)]
pub(crate) enum FrameRead<'a> {
    /// In one request.
    Whole,
    /// A portion at a time, each told to the pacer just before it is read.
    Paced(&'a dyn crate::table::util::ReadPacer),
    /// In parts issued at once when the page cache holds none of it, and
    /// in one request otherwise ([`crate::file::read_exact_split`]). An
    /// encrypted frame is read in one request.
    #[cfg(feature = "std")]
    PartsIfCold,
    /// In requests one after another ([`crate::file::read_exact_in_order`]).
    #[cfg(feature = "std")]
    InOrder,
    /// In one request, setting the flag when the request waited on the
    /// device ([`crate::file::DEVICE_READ`]): told by the read itself, so a
    /// block the page cache holds costs no question about it first.
    #[cfg(feature = "std")]
    Timed(&'a core::cell::Cell<bool>),
}

impl<'a> FrameRead<'a> {
    /// Paced under `pace` when given, else in one request.
    pub(crate) fn paced(pace: Option<&'a dyn crate::table::util::ReadPacer>) -> Self {
        pace.map_or(Self::Whole, Self::Paced)
    }

    /// The pacer the read is told of its portions through, if any.
    fn pacer(self) -> Option<&'a dyn crate::table::util::ReadPacer> {
        match self {
            Self::Paced(pace) => Some(pace),
            _ => None,
        }
    }

    /// When a timed read is issued.
    // no-std: caller-provided clock
    #[cfg(feature = "std")]
    fn started(self) -> Option<std::time::Instant> {
        matches!(self, Self::Timed(_)).then(std::time::Instant::now)
    }

    /// Sets a timed read's flag when the request issued at `started` waited
    /// on the device.
    #[cfg(feature = "std")]
    fn finished(self, started: Option<std::time::Instant>) {
        if let (Self::Timed(waited), Some(started)) = (self, started)
            && started.elapsed() >= crate::file::DEVICE_READ
        {
            waited.set(true);
        }
    }
}

/// Refuses an on-disk block size no block written under `encryption` and
/// `ecc` can have (the largest payload plus its encryption overhead, its
/// parity and the largest header), so a corrupt size is rejected before a
/// buffer is allocated for it.
pub(crate) fn check_on_disk_size(
    size: u64,
    encryption: Option<&dyn crate::encryption::EncryptionProvider>,
    ecc: Option<EccParams>,
) -> crate::Result<()> {
    let enc_overhead = encryption.map_or(0u64, |e| u64::from(e.max_overhead()));
    let max_payload = u64::from(MAX_DECOMPRESSION_SIZE) + enc_overhead;
    // The ECC term is the scheme's actual parity for the largest payload,
    // never a hardcoded one; without ECC there is none.
    let max_ecc_overhead = match ecc {
        Some(params) => {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "max_payload is MAX_DECOMPRESSION_SIZE (+ enc overhead), well below u32::MAX"
            )]
            let max_payload_u32 = max_payload.min(u64::from(u32::MAX)) as u32;
            u64::from(expected_parity_len(max_payload_u32, params))
        }
        None => 0,
    };
    let limit = max_payload + max_ecc_overhead + Header::MAX_LEN as u64;
    if size > limit {
        return Err(crate::Error::DecompressedSizeTooLarge {
            declared: size,
            limit,
        });
    }
    Ok(())
}

/// [`expected_parity_len`], rejecting a trailer above the payload hard cap
/// ([`MAX_DECOMPRESSION_SIZE`]). A legitimately-written block never exceeds it —
/// the writer enforces the same bound before emitting the trailer — so a larger
/// DERIVED length means a forged / corrupt ECC descriptor amplifying the payload
/// (e.g. a high-parity shard scheme with `saturating_mul` reaching gigabytes).
/// Rejecting here, immediately after deriving the length and BEFORE any
/// allocation or trailer read, is the read side of the writer's cap and mirrors
/// the out-of-band verifier's `DoS` guard.
fn checked_ecc_length(data_length: u32, params: EccParams) -> crate::Result<u32> {
    let ecc_length = expected_parity_len(data_length, params);
    if ecc_length > MAX_DECOMPRESSION_SIZE {
        return Err(crate::Error::DecompressedSizeTooLarge {
            declared: u64::from(ecc_length),
            limit: u64::from(MAX_DECOMPRESSION_SIZE),
        });
    }
    Ok(ecc_length)
}

/// Whether the on-disk block carries a Reed-Solomon parity trailer.
///
/// Source of truth depends on the block type:
/// - Blocks that carry the `block_flags` byte (`Meta` / `Manifest` /
///   `ManifestFooter` — see [`Header::has_block_flags`]) self-describe parity
///   via the `ECC_PARITY` bit.
/// - SST blocks (`Data` / `Index` / `Filter` / `RangeTombstone`) omit the
///   byte, so
///   parity presence comes from the per-SST descriptor, threaded in via the
///   caller-supplied `transform` (`transform.page_ecc()`).
fn block_has_parity(header: &Header, transform: &BlockTransform<'_>) -> bool {
    if Header::has_block_flags(header.block_type) {
        header.block_flags & header::block_flags::ECC_PARITY != 0
    } else {
        transform.page_ecc()
    }
}

/// The ECC shard scheme to size + recover a block's parity trailer with.
///
/// Self-describing blocks (`Meta` / `Manifest` / `ManifestFooter`) are read
/// at table / manifest open BEFORE any per-SST descriptor is known, so they
/// always use the fixed [`EccParams::RS_4_2`] layout (matching the writer).
/// SST blocks (`Data` / `Index` / `Filter` / `RangeTombstone`) are
/// descriptor-driven: their scheme rides on the caller-supplied `transform`
/// (sourced from the SST's `TableMeta`).
///
/// Not feature-gated: callable from read sizing on all builds (without
/// `page_ecc` it is only reached from dead `block_has_parity == false`
/// branches, but must still compile).
fn block_ecc_params(header: &Header, transform: &BlockTransform<'_>) -> EccParams {
    if Header::has_block_flags(header.block_type) {
        EccParams::RS_4_2
    } else {
        transform.ecc_params().unwrap_or(EccParams::RS_4_2)
    }
}

/// On-disk `CompressionType` tag byte (spec §5.1 registry: 0 none, 1 lz4,
/// 3 zstd, 4 zstd+dict). Used as the AAD-bound `compression_type` field so a
/// codec relabel (e.g. forging a different window/dict context) fails AEAD
/// verification. Mirrors the leading byte of [`CompressionType`]'s `Encode`.
#[cfg(zstd_any)]
fn compression_tag_byte(compression: CompressionType) -> u8 {
    match compression {
        CompressionType::None => 0,
        #[cfg(feature = "lz4")]
        CompressionType::Lz4 => 1,
        CompressionType::Zstd(_) => 3,
        CompressionType::ZstdDict { .. } => 4,
    }
}

/// Seal a (post-compression) block payload for the on-disk encryption envelope.
///
/// Under zstd builds this is the AAD-bound `MetadataFrame ‖ BodyFrame` envelope
/// ([`EncryptionProvider::encrypt_block_aad`](crate::EncryptionProvider::encrypt_block_aad)) binding the block identity +
/// transform context. Without zstd the wire-format frame is unavailable, so it
/// falls back to the opaque `[nonce ‖ ciphertext ‖ tag]` form. `owned` is the
/// compressor's output (reused in-place on the opaque path); `borrow` is the
/// raw `data` for the uncompressed case.
#[cfg_attr(
    zstd_any,
    expect(
        clippy::needless_pass_by_value,
        reason = "owned is consumed by encrypt_vec on the non-zstd path; the AAD \
                  path only borrows it, so by-value is needed for the other cfg"
    )
)]
fn encrypt_block_payload(
    enc: &dyn crate::encryption::EncryptionProvider,
    owned: Option<Vec<u8>>,
    borrow: &[u8],
    identity: &BlockIdentity,
    compression: CompressionType,
    block_flags: u8,
) -> crate::Result<Vec<u8>> {
    #[cfg(zstd_any)]
    {
        let plaintext = owned.as_deref().unwrap_or(borrow);
        // The `ECC_PARITY` flag describes the Reed-Solomon parity trailer,
        // which is OUTER framing: parity is computed over the (encrypted)
        // payload AFTER this seal and stripped BEFORE decrypt, so the bit is
        // not part of the encrypted content and must not enter the AAD. It is
        // also unknown here (set only once the trailer is emitted, later in
        // `prepare_with_flags`). Masking it keeps seal == verify regardless of
        // pipeline ordering; its integrity is self-enforced (a flipped bit
        // mis-strips the trailer, so the AEAD then runs over wrong bytes and
        // fails). The plaintext-affecting transform bits (COMPRESSED /
        // ENCRYPTED / KV_CHECKSUM_FOOTER) stay bound.
        let aad_block_flags = block_flags & !crate::table::block::header::block_flags::ECC_PARITY;
        enc.encrypt_block_aad(
            plaintext,
            identity,
            compression_tag_byte(compression),
            aad_block_flags,
        )
    }
    #[cfg(not(zstd_any))]
    {
        let _ = (identity, compression, block_flags);
        match owned {
            Some(buf) => enc.encrypt_vec(buf),
            None => enc.encrypt(borrow),
        }
    }
}

/// Inverse of [`encrypt_block_payload`]: recover the plaintext from the on-disk
/// envelope. Under zstd builds it verifies the AAD binding via
/// [`EncryptionProvider::decrypt_block_aad`](crate::EncryptionProvider::decrypt_block_aad) (the reader supplies only
/// `identity`; the transform fields are read back from the frame); without zstd
/// it falls back to the opaque in-place `decrypt_vec`.
fn decrypt_block_payload(
    enc: &dyn crate::encryption::EncryptionProvider,
    raw: &[u8],
    identity: &BlockIdentity,
) -> crate::Result<Vec<u8>> {
    #[cfg(zstd_any)]
    {
        enc.decrypt_block_aad(raw, identity)
    }
    #[cfg(not(zstd_any))]
    {
        let _ = identity;
        // `decrypt_vec` consumes an owned buffer; the read path now hands us a
        // borrowed Slice, so copy once (this branch is the no-zstd build only).
        enc.decrypt_vec(raw.to_vec())
    }
}

/// Refuses a block whose header says it is encrypted when the reader has no
/// provider to open it.
///
/// Read as plaintext, the ciphertext fails to parse, which reads as damage,
/// and a repair acting on that verdict drops every sealed file it finds. A
/// missing key is a configuration error, as a wrong one is. Only the
/// self-describing blocks (meta and manifest) carry the bit; the rest are
/// read after their table's meta, which fails first.
fn refuse_encrypted_without_provider(header: &Header) -> crate::Result<()> {
    if header.block_flags & header::block_flags::ENCRYPTED != 0 {
        return Err(crate::Error::Decrypt(
            "block is encrypted but no encryption provider is configured",
        ));
    }
    Ok(())
}

/// Classifies the on-disk trailer (bytes after the `data_length` payload) into
/// an [`EccStatus`], or `Err` on a framing violation.
///
/// The decision keys off whether the block carries a RECOGNIZED ECC layout
/// (`has_recognized_ecc`, from [`block_has_parity`]), NOT off `ecc_length`:
/// a recognized layout on an empty payload also has `ecc_length == 0`, and its
/// trailer must still be exactly zero. So:
/// - recognized layout → require `trailer == ecc_length` exactly (extra bytes
///   are corruption), even when `ecc_length == 0`;
/// - no recognized layout, `trailer == 0` → ECC off, clean;
/// - no recognized layout, `trailer > 0` → an ECC trailer this build can't
///   interpret: the payload is framed by `data_length` and verified by its
///   checksum, so the read succeeds with [`EccStatus::Unrecognized`] (a WARN),
///   but recovery is unavailable;
/// - `actual_payload_plus_ecc < data_length` (payload doesn't fit) → corruption.
fn classify_block_trailer(
    has_recognized_ecc: bool,
    actual_payload_plus_ecc: usize,
    data_length: usize,
    ecc_length: u32,
    handle: &BlockHandle,
) -> crate::Result<EccStatus> {
    let trailer = actual_payload_plus_ecc
        .checked_sub(data_length)
        .ok_or(crate::Error::InvalidHeader("Block"))?;
    if has_recognized_ecc {
        if trailer != ecc_length as usize {
            return Err(crate::Error::InvalidHeader("Block"));
        }
        Ok(EccStatus::Ok)
    } else if trailer == 0 {
        Ok(EccStatus::Ok)
    } else {
        log::warn!(
            "block {handle:?} carries an unrecognized ECC trailer ({trailer} B); \
             payload verified by checksum but recovery is unavailable — recompact \
             to re-stamp with a supported scheme",
        );
        Ok(EccStatus::Unrecognized)
    }
}

/// Reads a block's frame out of the slice holding it, handing out views of it.
struct FrameReader {
    frame: Slice,
    at: usize,
}

impl FrameReader {
    /// The next `len` bytes, as a view of the frame.
    fn view(&mut self, len: usize) -> crate::io::Result<Slice> {
        let end = self
            .at
            .checked_add(len)
            .filter(|&end| end <= self.frame.len());
        let Some(end) = end else {
            return Err(crate::io::Error::new(
                crate::io::ErrorKind::UnexpectedEof,
                "block frame: shorter than its header declares",
            ));
        };
        let view = self.frame.slice(self.at..end);
        self.at = end;
        Ok(view)
    }

    fn read_into(&mut self, buf: &mut [u8]) -> usize {
        let rest = self.frame.get(self.at..).unwrap_or_default();
        let n = rest.len().min(buf.len());
        let (out, _) = buf.split_at_mut(n);
        let (bytes, _) = rest.split_at(n);
        out.copy_from_slice(bytes);
        self.at += n;
        n
    }
}

#[cfg(feature = "std")]
impl std::io::Read for FrameReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        Ok(self.read_into(buf))
    }
}

#[cfg(not(feature = "std"))]
impl crate::io::Read for FrameReader {
    fn read(&mut self, buf: &mut [u8]) -> crate::io::Result<usize> {
        Ok(self.read_into(buf))
    }
}

/// A block whose transform pipeline (compress → encrypt → checksum → ecc)
/// has run, but whose framed bytes have not yet been written to the file.
///
/// Splitting "prepare" from "write" is what lets compaction run the
/// CPU-bound transform stack on worker threads while a single thread keeps
/// the file writes (and the index registration that depends on byte offsets)
/// strictly ordered. The serial path stays zero-copy: `payload` borrows the
/// caller's `data` on the uncompressed/unencrypted path and owns it only when
/// a transform produced a fresh buffer. A worker thread takes ownership via
/// [`PreparedBlock::into_owned`] so the prepared block can outlive `data`.
pub(crate) struct PreparedBlock<'a> {
    /// The header, its stored checksum not yet bound: that needs the offset,
    /// which only the write knows.
    header: Header,
    /// Checksum of `payload`.
    payload_checksum: Checksum,
    payload: Cow<'a, [u8]>,
    /// Reed-Solomon parity trailer, present only when page-ECC is active and
    /// the payload was non-empty. Always `None` without the `page_ecc` feature.
    parity: Option<Vec<u8>>,
    /// Inner zstd-block layout of the compressed payload: cumulative
    /// decompressed END offsets, one per inner block (the last equals the
    /// uncompressed length). Empty unless this is a `Data` block compressed
    /// into >= 2 inner zstd blocks; lets the reader partial-decode a key-range
    /// subset instead of the whole block. See
    /// [`CompressionProvider::compress_with_layout`](crate::compression::CompressionProvider::compress_with_layout).
    pub(crate) layout: Vec<u32>,
}

impl PreparedBlock<'_> {
    /// Takes ownership of the payload so the prepared block no longer borrows
    /// the source `data`, yielding a `'static` value safe to move to a worker
    /// thread. A no-op allocation when the payload is already owned (a
    /// transform ran); copies once on the borrowed (uncompressed) path.
    #[cfg(feature = "std")] // no-std: parallel compaction unavailable (no threads)
    pub(crate) fn into_owned(self) -> PreparedBlock<'static> {
        PreparedBlock {
            header: self.header,
            payload_checksum: self.payload_checksum,
            payload: Cow::Owned(self.payload.into_owned()),
            parity: self.parity,
            layout: self.layout,
        }
    }

    /// Bytes this block will occupy once written, under the ECC scheme it was
    /// prepared with.
    ///
    /// Known before the write because the transform has already run, which is
    /// what lets a writer lay out several blocks and record where each one
    /// lands before any of them reaches the file.
    #[cfg(feature = "columnar")]
    pub(crate) fn on_disk_len(&self, ecc: Option<EccParams>) -> u32 {
        self.header.on_disk_size_with(ecc)
    }

    /// Writes the framed block (header + payload + optional parity trailer)
    /// to `writer`, its stored checksum bound to `at`, and returns the header.
    /// This is the single point where block bytes hit the file, so it must
    /// run in on-disk order.
    pub(crate) fn write_to<W: crate::io::Write>(
        mut self,
        writer: &mut W,
        at: ChecksumAt,
    ) -> crate::Result<Header> {
        self.header.bind_checksum(self.payload_checksum, at);
        self.header.encode_into(&mut *writer)?;
        writer.write_all(&self.payload)?;
        if let Some(parity) = &self.parity {
            writer.write_all(parity)?;
        }

        log::trace!(
            "Writing block with size {}B (on-disk: {}B, ecc: {}B) (excluding header of {}B)",
            self.header.uncompressed_length,
            self.header.data_length,
            self.parity.as_ref().map_or(0, Vec::len),
            Header::header_len(self.header.block_type),
        );

        Ok(self.header)
    }
}

/// A block on disk
///
/// Consists of a fixed-size header and some bytes (the data/payload).
/// Outcome of the ECC check performed while reading a block, distinct from
/// success / failure of the read itself.
///
/// A read returns `Err` only on real payload corruption (checksum mismatch
/// with no available recovery). When the read *succeeds*, this reports
/// whether the block's ECC was usable:
///
/// - [`Self::Ok`] — the read returned correct bytes with no ECC intervention:
///   ECC was absent, or a recognized scheme verified the payload as-is (no
///   repair needed).
/// - [`Self::Corrected`] — ECC repaired the on-disk payload (the caller saw
///   correct bytes, but the on-disk copy still holds a latent fault). Treat as
///   a signal to confirm persistence and potentially schedule an auto-heal
///   recompaction. Which mechanism did the repair (SEC-DED vs RS shard) is
///   surfaced separately to internal read paths via [`EccRecoveryKind`] for
///   metrics attribution.
/// - [`Self::Unrecognized`] — the block carries an ECC trailer this build
///   cannot interpret (a non-canonical scheme, page granularity, unknown kind,
///   …). The payload was returned (its checksum passed), but ECC recovery is
///   unavailable for this block; recompaction re-stamps it with a supported
///   scheme. A "typing" warning, not a read failure.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Default)]
pub enum EccStatus {
    /// ECC absent or a recognized scheme verified normally.
    #[default]
    Ok,
    /// ECC trailer present but its scheme is unrecognized / unusable; the
    /// payload still verified by its checksum. Recommend recompaction.
    Unrecognized,
    /// The on-disk payload failed its checksum and was REPAIRED by ECC
    /// (SEC-DED single-bit heal or Reed-Solomon shard recovery): the bytes
    /// returned to the caller are correct (they reproduce the stored
    /// checksum), but the on-disk copy still holds the latent fault. A signal
    /// for auto-heal — the caller may re-read to confirm the corruption is
    /// persistent (not a transient read-path fault) and, if so, schedule a
    /// recompaction so the corrected bytes are persisted to a fresh SST.
    Corrected,
}

/// Which ECC mechanism recovered a block whose checksum failed on read.
///
/// Returned alongside [`EccStatus`] by the internal recovery-aware read paths
/// (kept out of the public `EccStatus` to keep that enum stable) so an operator
/// metric can attribute each on-read recovery to the right heal path: the cheap
/// single-bit fast path versus full shard reconstruction.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub enum EccRecoveryKind {
    /// A single-bit flip healed by the SEC-DED fast path (one XOR-and-recheck
    /// per word, no shard arithmetic).
    Secded,
    /// Recovered from Reed-Solomon shard parity (the general multi-byte path).
    Shard,
}

/// Where the payload of a verified unencrypted frame lies, for a caller that
/// decodes it out of a buffer it only borrows.
enum PlainPayload {
    /// In the frame it was checked in, at this range.
    InFrame(core::ops::Range<usize>),
    /// Rebuilt from parity into a buffer of its own.
    Healed(Slice),
}

#[derive(Clone)]
pub struct Block {
    pub header: Header,
    pub data: Slice,
}

impl Block {
    /// Returns the uncompressed block size in bytes.
    #[must_use]
    pub fn size(&self) -> usize {
        self.data.len()
    }

    /// Reads `data_length` payload bytes, then `ecc_length` parity
    /// bytes (when non-zero), verifies the payload checksum against
    /// `expected`, and on mismatch attempts Reed-Solomon recovery
    /// from the parity trailer. Returns the validated payload bytes
    /// (recovered if needed).
    ///
    /// Always consumes exactly `data_length + ecc_length` bytes from
    /// the reader, so callers don't have to track the trailer
    /// independently. When ECC recovery succeeds, the original
    /// checksum-mismatch is logged at WARN level — the block is
    /// returned to the caller as if no corruption ever happened.
    fn read_payload_and_verify<R: crate::io::Read>(
        reader: &mut R,
        data_length: u32,
        ecc_length: u32,
        expected: Checksum,
        #[cfg_attr(
            not(feature = "page_ecc"),
            expect(unused_variables, reason = "recovery scheme only used under page_ecc")
        )]
        ecc_params: EccParams,
        take: &mut impl FnMut(&mut R, usize) -> crate::Result<Slice>,
    ) -> crate::Result<(Slice, Option<EccRecoveryKind>)> {
        // Taken as a Slice — read straight into its allocation, or viewed in
        // the reader's own — so the no-compression / ECC-recovery callers
        // avoid a later copy.
        let data = take(reader, data_length as usize)?;

        let computed = Checksum::from_raw(crate::hash::hash128(&data));

        if ecc_length == 0 {
            computed.check(expected).inspect_err(|_| {
                log::error!(
                    "Checksum mismatch for block payload, got={computed}, expected={expected}",
                );
            })?;
            return Ok((data, None));
        }

        // ECC trailer present — always consume the parity bytes so
        // the reader cursor lands on the next block's header even
        // when the happy path doesn't need them.
        let parity = take(reader, ecc_length as usize)?;

        if computed == expected {
            return Ok((data, None));
        }

        // Mismatch — try ECC recovery before failing.
        #[cfg(feature = "page_ecc")]
        {
            let expected_raw = expected.into_u128();

            // SEC-DED fast path: heal a single bit flip per word. The repaired
            // block must reproduce the stored checksum; a double-bit error (or
            // a heal that still mismatches) is surfaced, never silently
            // accepted. This scheme stores no shard parity, so there is no RS
            // fall-through here — the shard schemes are a separate EccParams
            // variant.
            if matches!(ecc_params, crate::table::block::EccParams::Secded) {
                // In-place single-bit heal needs an owned, mutable buffer; the
                // recovery path is rare, so the copy out of the read Slice is fine.
                let mut healed = data.to_vec();
                if crate::secded::try_correct_block(&mut healed, &parity)
                    == crate::secded::SecdedOutcome::Corrected
                    && crate::hash::hash128(&healed) == expected_raw
                {
                    log::warn!(
                        "recovered block via SEC-DED single-bit heal after \
                         checksum mismatch (data_len={}, ecc_len={ecc_length})",
                        data.len(),
                    );
                    return Ok((Slice::from(healed), Some(EccRecoveryKind::Secded)));
                }
                log::error!(
                    "Checksum mismatch on SEC-DED block, heal failed, \
                     got={computed}, expected={expected}",
                );
                return Err(crate::Error::PageEccUnrecoverable {
                    got: computed,
                    expected,
                });
            }

            let (data_shards, parity_shards) = ecc_params.as_shards();
            if let Some(recovered) = crate::ecc::try_recover(
                &data,
                &parity,
                data.len(),
                data_shards,
                parity_shards,
                |buf| crate::hash::hash128(buf) == expected_raw,
            )? {
                log::warn!(
                    "recovered block from RS parity after checksum mismatch \
                     (data_len={}, ecc_len={ecc_length})",
                    data.len(),
                );
                return Ok((Slice::from(recovered), Some(EccRecoveryKind::Shard)));
            }
            log::error!(
                "Checksum mismatch on ECC-protected block, recovery failed, \
                 got={computed}, expected={expected}",
            );
            Err(crate::Error::PageEccUnrecoverable {
                got: computed,
                expected,
            })
        }

        #[cfg(not(feature = "page_ecc"))]
        {
            // Block has an ECC trailer but this build can't use it.
            // Discard the parity buffer explicitly so the compiler
            // sees the use, then surface the checksum-mismatch
            // error directly. Earlier in this function we already
            // confirmed `computed != expected` (the `if computed
            // == expected` happy-path returned above), so
            // `computed.check(expected)` is guaranteed to return
            // Err here — return it directly instead of going
            // through `?` followed by an unreachable fallback.
            let _ = parity;
            log::error!(
                "block has ECC trailer (ecc_length={ecc_length}) but this \
                 build lacks the page_ecc feature — cannot attempt recovery; \
                 got={computed}, expected={expected}",
            );
            Err(crate::Error::ChecksumMismatch {
                expected,
                got: computed,
            })
        }
    }

    /// [`Self::read_payload_and_verify`] for a frame that is ALREADY resident:
    /// `bytes` are the post-header frame bytes (payload followed by the parity
    /// trailer).
    ///
    /// Returns `Ok(None)` when the checksum matches — the caller serves the
    /// payload zero-copy out of its own buffer, and the parity bytes are never
    /// touched. The streaming helper cannot offer that: it must copy the
    /// payload out of the reader and consume the parity to position the
    /// cursor, which on the resident path made every ECC-protected block pay
    /// two allocations and a full payload copy for a verification that almost
    /// always succeeds. Recovery (`Ok(Some(..))`) and failure behave exactly
    /// like the streaming helper.
    fn verify_resident_payload(
        bytes: &[u8],
        data_length: u32,
        ecc_length: u32,
        expected: Checksum,
        #[cfg_attr(
            not(feature = "page_ecc"),
            expect(unused_variables, reason = "recovery scheme only used under page_ecc")
        )]
        ecc_params: EccParams,
    ) -> crate::Result<Option<(Slice, EccRecoveryKind)>> {
        let data = bytes
            .get(..data_length as usize)
            .ok_or(crate::Error::InvalidHeader("Block"))?;

        let computed = Checksum::from_raw(crate::hash::hash128(data));
        if computed == expected {
            return Ok(None);
        }

        if ecc_length == 0 {
            log::error!("Checksum mismatch for block payload, got={computed}, expected={expected}");
            computed.check(expected)?;
            return Ok(None); // unreachable: check() errored above
        }

        let parity = bytes
            .get(data_length as usize..(data_length as usize) + ecc_length as usize)
            .ok_or(crate::Error::InvalidHeader("Block"))?;

        #[cfg(feature = "page_ecc")]
        {
            let expected_raw = expected.into_u128();

            // SEC-DED heal, mirroring the streaming helper: the repaired block
            // must reproduce the stored checksum, a double-bit error surfaces.
            if matches!(ecc_params, crate::table::block::EccParams::Secded) {
                let mut healed = data.to_vec();
                if crate::secded::try_correct_block(&mut healed, parity)
                    == crate::secded::SecdedOutcome::Corrected
                    && crate::hash::hash128(&healed) == expected_raw
                {
                    log::warn!(
                        "recovered block via SEC-DED single-bit heal after \
                         checksum mismatch (data_len={}, ecc_len={ecc_length})",
                        data.len(),
                    );
                    return Ok(Some((Slice::from(healed), EccRecoveryKind::Secded)));
                }
                log::error!(
                    "Checksum mismatch on SEC-DED block, heal failed, \
                     got={computed}, expected={expected}",
                );
                return Err(crate::Error::PageEccUnrecoverable {
                    got: computed,
                    expected,
                });
            }

            let (data_shards, parity_shards) = ecc_params.as_shards();
            if let Some(recovered) = crate::ecc::try_recover(
                data,
                parity,
                data.len(),
                data_shards,
                parity_shards,
                |buf| crate::hash::hash128(buf) == expected_raw,
            )? {
                log::warn!(
                    "recovered block from RS parity after checksum mismatch \
                     (data_len={}, ecc_len={ecc_length})",
                    data.len(),
                );
                return Ok(Some((Slice::from(recovered), EccRecoveryKind::Shard)));
            }
            log::error!(
                "Checksum mismatch on ECC-protected block, recovery failed, \
                 got={computed}, expected={expected}",
            );
            Err(crate::Error::PageEccUnrecoverable {
                got: computed,
                expected,
            })
        }

        #[cfg(not(feature = "page_ecc"))]
        {
            let _ = parity;
            log::error!(
                "block has ECC trailer (ecc_length={ecc_length}) but this \
                 build lacks the page_ecc feature — cannot attempt recovery; \
                 got={computed}, expected={expected}",
            );
            Err(crate::Error::ChecksumMismatch {
                expected,
                got: computed,
            })
        }
    }

    /// Encodes a block into a writer.
    ///
    /// Pipeline: raw data → compress → encrypt → checksum → write. The
    /// concrete pipeline shape (which steps run) is encoded by the
    /// [`BlockTransform`] variant (see its docs for the four valid
    /// combinations). The previous separate `(compression, encryption,
    /// zstd_dict)` argument triple has been collapsed into this single
    /// transform argument; `CompressionContext`'s constructors enforce
    /// that the dict bundle travels with the `ZstdDict` codec
    /// discriminator (see [`BlockTransform`] module docs), so the
    /// runtime `ZstdDictMismatch` guard inside this function is
    /// defensive only: every public construction path (direct
    /// `BlockTransform::Compressed(CompressionContext::with_dict(..))`
    /// and the [`BlockTransform::from_parts`] legacy helper) catches
    /// the mismatch before the call reaches `write_into`, so the
    /// guard is unreachable from any in-tree caller and exists purely
    /// as a "should-never-fire" assertion.
    ///
    /// `at` is where the block lands, which its stored checksum is bound to:
    /// a table's block is bound to its byte offset in the table file.
    pub fn write_into<W: crate::io::Write>(
        writer: &mut W,
        data: &[u8],
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        at: ChecksumAt,
    ) -> crate::Result<Header> {
        // Most blocks carry no caller-supplied transform bits beyond what
        // the `transform` itself implies (compression / encryption / ECC).
        // The per-KV footer is the one bit `write_into` can't derive from
        // the payload, so the data-block writer routes through
        // `write_into_with_flags` to set it.
        Self::write_into_with_flags(writer, data, identity, transform, 0, at)
    }

    /// Like [`Self::write_into`] but lets the caller OR in
    /// transform-presence bits that aren't derivable from `transform`
    /// (currently only the `KV_CHECKSUM_FOOTER` flag from the `block_flags`
    /// module, since the footer lives in `data` and `write_into` can't see it).
    /// The compression / encryption / ECC bits are still derived from
    /// `transform` here, so the in-memory [`Header::block_flags`] always
    /// reflects the full transform stack regardless of which entry point is
    /// used. Note this is the IN-MEMORY header: only the self-describing block
    /// types (`Meta` / `Manifest` / `ManifestFooter`) serialize the
    /// `block_flags` byte to disk; SST block types omit it and the reader
    /// recovers transform presence from the per-SST meta descriptors, so a
    /// decoded SST header has `block_flags == 0`.
    ///
    /// Crate-internal: the `extra_flags` bag is a raw `u8` whose only valid
    /// bits live in the crate-private `block_flags` module, so an external
    /// caller could only guess magic values and a wrong bit would serialize
    /// a header claiming a transform the payload doesn't carry. External
    /// code uses the safe [`Self::write_into`] wrapper instead.
    pub(crate) fn write_into_with_flags<W: crate::io::Write>(
        writer: &mut W,
        data: &[u8],
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        extra_flags: u8,
        at: ChecksumAt,
    ) -> crate::Result<Header> {
        Self::prepare_with_flags(data, identity, transform, extra_flags)?.write_to(writer, at)
    }

    /// Runs the block transform pipeline (compress → encrypt → checksum → ecc)
    /// and returns a [`PreparedBlock`] ready to be framed to disk by
    /// [`PreparedBlock::write_to`]. Pure CPU work, no I/O — safe to run on a
    /// worker thread for parallel compaction. See [`Self::write_into_with_flags`]
    /// for the `extra_flags` contract.
    pub(crate) fn prepare_with_flags<'a>(
        data: &'a [u8],
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        extra_flags: u8,
    ) -> crate::Result<PreparedBlock<'a>> {
        // Unpack the transform back to the (compression, encryption,
        // zstd_dict) triple the implementation below was written
        // against. The transform's accessor methods carry the
        // pattern-match cost; the rest of the function keeps the same
        // shape as before the API collapse.
        let compression = transform.compression();
        #[cfg(zstd_any)]
        let zstd_dict = transform.zstd_dict();
        // Pull block_type out of identity so the rest of the
        // function reads exactly like the pre-identity version.
        // table_id / block_offset / dict_id / window_log are
        // accepted-but-not-consumed today — they'll feed AAD
        // construction once AEAD wiring lands. Call sites that
        // compute real values now won't need a second round of
        // edits when AAD goes live.
        let block_type = identity.block_type;
        if data.len() > MAX_DECOMPRESSION_SIZE as usize {
            return Err(crate::Error::DecompressedSizeTooLarge {
                declared: data.len() as u64,
                limit: u64::from(MAX_DECOMPRESSION_SIZE),
            });
        }

        // Self-describe the transform stack in the header. Compression /
        // encryption are derived from the active `transform`; the caller
        // ORs in any bit it can't derive (the per-KV footer). The ECC_PARITY
        // bit is NOT set here: it must agree with whether a parity trailer is
        // actually emitted, which is only known after the parity step below
        // (the ECC encoder short-circuits to a zero-length trailer for an
        // empty payload even when page_ecc is on). It is set after the parity
        // is computed, gated on a non-empty trailer, so the bit stays
        // presence-authoritative.
        let block_flags = {
            use crate::table::block::header::block_flags;
            // The header decoder rejects any bit outside `KNOWN`, so a caller
            // that ORs in a reserved bit here would write a block this build
            // can't read back. Catch that at the source in debug builds.
            debug_assert_eq!(
                extra_flags & !block_flags::KNOWN,
                0,
                "extra_flags must contain only defined block_flags bits",
            );
            let mut f = extra_flags;
            if transform.compression() != CompressionType::None {
                f |= block_flags::COMPRESSED;
            }
            if transform.encryption().is_some() {
                f |= block_flags::ENCRYPTED;
            }
            f
        };

        let header = Header {
            block_type,
            block_flags,
            stored_checksum: Checksum::from_raw(0), // <-- NOTE: bound by the write
            data_length: 0,                         // <-- NOTE: Is set later on

            #[expect(clippy::cast_possible_truncation, reason = "blocks are limited to u32")]
            uncompressed_length: data.len() as u32,
        };

        // Compression step — produces an owned Vec when a compressor is active.
        #[cfg(any(feature = "lz4", zstd_any))]
        let mut compressed_buf: Option<Vec<u8>> = None;

        // Inner zstd-block layout, captured only for Data blocks compressed with
        // a non-dict zstd codec that split into >= 2 inner blocks (empty
        // otherwise). Enables range-query partial decode of large cold blocks.
        // `mut` is only exercised by the zstd Data arm below.
        #[cfg_attr(
            not(zstd_any),
            expect(unused_mut, reason = "`layout` is only mutated on zstd-enabled builds")
        )]
        let mut layout: Vec<u32> = Vec::new();

        match compression {
            CompressionType::None => {}

            #[cfg(feature = "lz4")]
            CompressionType::Lz4 => {
                compressed_buf = Some(lz4_flex::block::compress(data));
            }

            #[cfg(zstd_any)]
            CompressionType::Zstd(level) => {
                let two_pass_seed = transform.two_pass_seed();
                if block_type == BlockType::Data {
                    let (buf, lay) = crate::compression::ZstdBackend::compress_with_layout(
                        data,
                        level,
                        two_pass_seed,
                    )?;
                    compressed_buf = Some(buf);
                    layout = lay;
                } else {
                    compressed_buf = Some(crate::compression::ZstdBackend::compress(
                        data,
                        level,
                        two_pass_seed,
                    )?);
                }
            }

            #[cfg(zstd_any)]
            CompressionType::ZstdDict { level, dict_id } => {
                let dict = zstd_dict.ok_or(crate::Error::ZstdDictMismatch {
                    expected: dict_id,
                    got: None,
                })?;
                if dict.id() != dict_id {
                    return Err(crate::Error::ZstdDictMismatch {
                        expected: dict_id,
                        got: Some(dict.id()),
                    });
                }

                compressed_buf = Some(crate::compression::ZstdBackend::compress_with_dict(
                    data,
                    level,
                    dict,
                    transform.two_pass_seed(),
                )?);
            }
        }

        #[cfg(any(feature = "lz4", zstd_any))]
        let compressed = compressed_buf;
        #[cfg(not(any(feature = "lz4", zstd_any)))]
        let compressed: Option<Vec<u8>> = None;

        Self::seal(header, data, compressed, layout, &identity, transform)
    }

    /// The stages after compression: encrypt `owned` (or `data` when nothing
    /// owns a transformed copy), then checksum, then the parity trailer.
    fn seal<'a>(
        mut header: Header,
        data: &'a [u8],
        owned: Option<Vec<u8>>,
        layout: Vec<u32>,
        identity: &BlockIdentity,
        transform: &BlockTransform<'_>,
    ) -> crate::Result<PreparedBlock<'a>> {
        let compression = transform.compression();
        let encryption = transform.encryption();
        let block_flags = header.block_flags;

        // Encryption step — under zstd this seals the AAD-bound envelope
        // binding the block identity + transform context; otherwise the opaque
        // form, reusing the owned compression buffer when present.
        let mut owned = owned;
        let encrypted_buf: Option<Vec<u8>> = encryption
            .map(|enc| {
                encrypt_block_payload(enc, owned.take(), data, identity, compression, block_flags)
            })
            .transpose()?;

        // Determine the final on-disk payload. Owns a fresh buffer when a
        // transform produced one; borrows the caller's `data` otherwise, so the
        // serial uncompressed/unencrypted path stays zero-copy.
        let payload: Cow<'a, [u8]> = match (encrypted_buf, owned) {
            (Some(enc), _) => Cow::Owned(enc),
            (None, Some(buf)) => Cow::Owned(buf),
            (None, None) => Cow::Borrowed(data),
        };

        // Validate the final on-disk payload against the same size limit
        // enforced on the read path (MAX_DECOMPRESSION_SIZE + encryption overhead).
        // Check in u64 first to produce the correct DecompressedSizeTooLarge error,
        // then narrow to u32 for the header field.
        //
        // NOTE: max_overhead() is used only for the LIMIT — the actual ciphertext
        // length is checked against it regardless. A buggy provider that expands
        // beyond max_overhead() will be caught by this check (payload > limit).
        // Cap at u32::MAX to guarantee the subsequent as-u32 cast is safe.
        let max_payload = (u64::from(MAX_DECOMPRESSION_SIZE)
            + encryption.map_or(0u64, |enc| u64::from(enc.max_overhead())))
        .min(u64::from(u32::MAX));

        if payload.len() as u64 > max_payload {
            return Err(crate::Error::DecompressedSizeTooLarge {
                declared: payload.len() as u64,
                limit: max_payload,
            });
        }

        // Safe: payload.len() <= max_payload <= MAX_DECOMPRESSION_SIZE + overhead,
        // which is well within u32 range.
        #[expect(clippy::cast_possible_truncation, reason = "bounded by check above")]
        let payload_len = payload.len() as u32;

        header.data_length = payload_len;
        let payload_checksum = Checksum::from_raw(crate::hash::hash128(&payload));

        // Optional Reed-Solomon parity trailer. The parity LENGTH is not
        // stored in the header: it is `expected_parity_len(data_length)`,
        // recomputed by the reader from the presence-authoritative
        // `ECC_PARITY` block flag. On builds without the page_ecc feature,
        // transform.page_ecc() is a constant `false` (the Ecc variants of
        // BlockTransform don't exist), so the entire branch is dead and the
        // compiler folds it out.
        #[cfg(feature = "page_ecc")]
        let parity_buf: Option<Vec<u8>> = if let Some(ecc_params) = transform.ecc_params() {
            // Reject a trailer above the payload hard cap BEFORE encoding it:
            // the out-of-band verifier bounds trailers at this cap (its DoS
            // guard against forged descriptors), so emitting a larger one
            // would create an SST the verifier falsely flags as corrupt. No
            // sane scheme/block combination reaches this — it takes a
            // high-amplification shard layout (e.g. RS(1,255)) on a huge
            // block — so the write fails loudly instead of producing an
            // unverifiable file.
            if expected_parity_len(payload_len, ecc_params) > MAX_DECOMPRESSION_SIZE {
                return Err(crate::Error::FeatureUnsupported(
                    "ecc parity trailer above the verifier's hard cap: the configured shard \
                     scheme amplifies this block's payload past 256 MiB of parity",
                ));
            }
            // SEC-DED emits one check byte per 8-byte word; shard schemes emit a
            // Reed-Solomon / XOR trailer. Both produce a parity buffer the
            // reader re-sizes from `data_length` via `expected_parity_len`.
            let p = match ecc_params {
                crate::table::block::EccParams::Secded => {
                    crate::secded::encode_block_parity(&payload)
                }
                crate::table::block::EccParams::Shard { .. } => {
                    let (data_shards, parity_shards) = ecc_params.as_shards();
                    crate::ecc::encode_parity(&payload, data_shards, parity_shards)?
                }
            };
            // parity_len is shard_bytes * RS_PARITY_SHARDS where
            // shard_bytes <= payload.len(). payload_len fits in u32
            // (checked above), so parity_len fits in u32 too; the
            // explicit try_from keeps the truncation path typed.
            let p_len =
                u32::try_from(p.len()).map_err(|_| crate::Error::DecompressedSizeTooLarge {
                    declared: p.len() as u64,
                    limit: u64::from(u32::MAX),
                })?;
            // Presence-authoritative ECC_PARITY bit: set only when a
            // non-empty parity trailer was actually emitted. An empty
            // payload yields a zero-length trailer (the encoder
            // short-circuits), so the bit stays clear and the reader
            // recomputes a zero parity length to match.
            if p_len > 0 {
                header.block_flags |= crate::table::block::header::block_flags::ECC_PARITY;
            }
            Some(p)
        } else {
            None
        };
        #[cfg(not(feature = "page_ecc"))]
        let parity_buf: Option<Vec<u8>> = None;

        Ok(PreparedBlock {
            header,
            payload_checksum,
            payload,
            parity: parity_buf,
            layout,
        })
    }

    /// Decompresses a block's verified payload into its final bytes.
    ///
    /// The LAST stage of every read path, and the only place the codec match
    /// lives: the reader path, the encrypted file path and the plain file path
    /// all reach the same bytes by different routes (a `Read` stream, a
    /// decrypted `Vec`, a zero-copy `Slice`) and then owe the payload the same
    /// treatment. Three copies of that treatment is three places for a codec
    /// arm to be added to two of them.
    ///
    /// `payload` is post-checksum, post-ECC and post-decrypt: whatever the
    /// writer compressed, exactly as it compressed it. A codec reads it where
    /// it lies, so bytes borrowed from a larger buffer are decoded with no
    /// copy of them; only an uncompressed payload, which is the block's data
    /// itself, is turned into the slice the block keeps.
    ///
    /// `produced` receives the length the transform produced as soon as it
    /// exists, so a caller charging decode work sees it even when the length
    /// check below then refuses the block.
    ///
    /// # Errors
    ///
    /// [`crate::Error::Decompress`] when the codec rejects the stream or
    /// produces a length other than the header's `uncompressed_length`,
    /// [`crate::Error::InvalidHeader`] when an uncompressed block's payload
    /// disagrees with that length, and
    /// [`crate::Error::ZstdDictMismatch`] when the block names a dictionary
    /// the transform does not carry.
    pub(crate) fn decompress_payload<P>(
        header: &Header,
        payload: P,
        transform: &BlockTransform<'_>,
        produced: &mut usize,
    ) -> crate::Result<Slice>
    where
        P: core::ops::Deref<Target = [u8]> + Into<Slice>,
    {
        let compression = transform.compression();
        #[cfg(zstd_any)]
        let zstd_dict = transform.zstd_dict();

        match compression {
            CompressionType::None => {
                *produced = payload.len();
                #[expect(clippy::cast_possible_truncation, reason = "values are u32 length max")]
                let actual_len = payload.len() as u32;

                if header.uncompressed_length != actual_len {
                    return Err(crate::Error::InvalidHeader("Block"));
                }

                Ok(payload.into())
            }

            #[cfg(feature = "lz4")]
            CompressionType::Lz4 => {
                // Decompress straight into the Slice allocation, skipping the
                // zero-fill and the Vec -> Slice copy. SAFETY: the slice goes to
                // this one decoder and no open trait, and it refuses a match
                // reaching before the output, so it never reads an unwritten
                // position whatever the stream holds.
                #[expect(unsafe_code, reason = "fill an uninitialized Slice via decompress")]
                let mut builder =
                    unsafe { Slice::builder_unzeroed(header.uncompressed_length as usize) };

                let bytes_written = lz4_flex::block::decompress_into(&payload, &mut builder)
                    .map_err(|_| crate::Error::Decompress(compression))?;
                *produced = bytes_written;

                if bytes_written != header.uncompressed_length as usize {
                    return Err(crate::Error::Decompress(compression));
                }

                Ok(builder.freeze().into())
            }

            #[cfg(zstd_any)]
            CompressionType::Zstd(_) => {
                // Decompress straight into the Slice allocation, skipping the
                // zero-fill and the Vec -> Slice copy. SAFETY: the slice goes to
                // this one decoder and no open trait. The decoder writes the
                // frame's literals and matches into the slice itself, front
                // to back, and refuses a match whose offset reaches before
                // the slice's start, so a match copies only bytes the decoder
                // already wrote and no byte is read before it is written,
                // whatever the frame holds. The length equality below rejects
                // a short fill, so no uninitialized byte survives into the
                // frozen Slice.
                #[expect(unsafe_code, reason = "fill an uninitialized Slice via decompress")]
                let mut builder =
                    unsafe { Slice::builder_unzeroed(header.uncompressed_length as usize) };

                let bytes_written =
                    crate::compression::ZstdBackend::decompress_into(&payload, &mut builder)
                        .map_err(|_| crate::Error::Decompress(compression))?;
                *produced = bytes_written;

                if bytes_written != header.uncompressed_length as usize {
                    return Err(crate::Error::Decompress(compression));
                }

                Ok(builder.freeze().into())
            }

            #[cfg(zstd_any)]
            CompressionType::ZstdDict { dict_id, .. } => {
                let dict = zstd_dict.ok_or(crate::Error::ZstdDictMismatch {
                    expected: dict_id,
                    got: None,
                })?;
                if dict.id() != dict_id {
                    return Err(crate::Error::ZstdDictMismatch {
                        expected: dict_id,
                        got: Some(dict.id()),
                    });
                }

                // SAFETY: as for zstd above. The decoder is the only one with
                // the buffer until it is frozen, and it reads back only what it
                // wrote: a match reaching past its output is served from the
                // dictionary's history, or refused when that is too short. The
                // length equality below drops a short fill unread, so every
                // byte of the frozen Slice was written. Zero-filling the buffer
                // first would add a memset of the whole block to every read.
                #[expect(unsafe_code, reason = "fill an uninitialized Slice via decompress")]
                let mut builder =
                    unsafe { Slice::builder_unzeroed(header.uncompressed_length as usize) };

                let bytes_written = crate::compression::ZstdBackend::decompress_with_dict_into(
                    &payload,
                    dict,
                    &mut builder,
                )
                .map_err(|_| crate::Error::Decompress(compression))?;
                *produced = bytes_written;

                if bytes_written != header.uncompressed_length as usize {
                    return Err(crate::Error::Decompress(compression));
                }

                Ok(builder.freeze().into())
            }
        }
    }

    /// Reads a block from a reader.
    ///
    /// Pipeline: read → verify checksum → decrypt → decompress.
    /// When `encryption` is `None`, the decrypt step is skipped.
    ///
    /// Encryption state is determined by the caller (via [`Config`]). Only
    /// the self-describing blocks (meta and manifest) record it in their
    /// header, and one of those read with no provider is refused as
    /// [`crate::Error::Decrypt`]. With an authenticated encryption provider
    /// (such as AES-256-GCM), using the wrong key or provider will typically
    /// surface as a read/validation error (checksum, length, or
    /// decompression failure) rather than silently producing valid-looking
    /// plaintext.
    // The two branches still differ in how they OBTAIN the payload — encrypted
    // reads into a `Vec` so `decrypt_vec` can reuse the buffer in place,
    // unencrypted reads into a `Slice` to stay zero-copy — but they no longer
    // duplicate what happens to it afterwards: both hand the verified payload
    // to `decompress_payload`.
    ///
    /// `at` is where the reader found the block, which its stored checksum
    /// must be bound to (see [`ChecksumAt`]).
    pub fn from_reader<R: crate::io::Read>(
        reader: &mut R,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        at: ChecksumAt,
    ) -> crate::Result<Self> {
        Self::from_reader_counting(reader, identity, transform, at, &mut 0)
    }

    /// [`Self::from_reader`] that also reports, in `produced`, the length the
    /// transform produced: set as soon as it exists, so a block refused after
    /// its transform ran still reports the work.
    pub(crate) fn from_reader_counting<R: crate::io::Read>(
        reader: &mut R,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        at: ChecksumAt,
        produced: &mut usize,
    ) -> crate::Result<Self> {
        Self::from_reader_taking(reader, identity, transform, at, produced, |reader, len| {
            Ok(Slice::from_reader(reader, len)?)
        })
    }

    /// [`Self::from_reader_counting`] over a block's whole on-disk frame held
    /// in `frame`: the payload is a view of it, not a copy, when the block is
    /// stored as it is used.
    pub(crate) fn from_frame_counting(
        frame: Slice,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        at: ChecksumAt,
        produced: &mut usize,
    ) -> crate::Result<Self> {
        Self::from_reader_taking(
            &mut FrameReader { frame, at: 0 },
            identity,
            transform,
            at,
            produced,
            |reader, len| Ok(reader.view(len)?),
        )
    }

    /// [`Self::from_reader_counting`] with the payload and parity bytes taken
    /// by `take`, `len` of them at a time: a reader already holding the bytes
    /// hands out a view of them instead of a copy.
    pub(crate) fn from_reader_taking<R: crate::io::Read>(
        reader: &mut R,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        at: ChecksumAt,
        produced: &mut usize,
        mut take: impl FnMut(&mut R, usize) -> crate::Result<Slice>,
    ) -> crate::Result<Self> {
        let encryption = transform.encryption();
        // `identity` (tree/table + dict/window context) feeds AAD
        // reconstruction on the encrypted path; `block_type` is still derived
        // from the parsed header (the frame self-describes it), not asserted
        // against identity.block_type.
        let header = Header::decode_from(reader)?;
        if encryption.is_none() {
            refuse_encrypted_without_provider(&header)?;
        }
        let expected = header.payload_checksum(at);

        // Validate both size fields before any I/O or hashing to fail fast
        // on malformed headers. The on-disk data_length may include encryption
        // overhead (nonce + auth tag), so allow the provider's declared margin.
        // Use u64 arithmetic to avoid any possibility of u32 overflow
        // (consistent with from_file).
        let enc_overhead = encryption.map_or(0u64, |e| u64::from(e.max_overhead()));
        let max_data_length = u64::from(MAX_DECOMPRESSION_SIZE) + enc_overhead;

        if u64::from(header.data_length) > max_data_length {
            return Err(crate::Error::DecompressedSizeTooLarge {
                declared: u64::from(header.data_length),
                limit: max_data_length,
            });
        }

        if header.uncompressed_length > MAX_DECOMPRESSION_SIZE {
            return Err(crate::Error::DecompressedSizeTooLarge {
                declared: u64::from(header.uncompressed_length),
                limit: u64::from(MAX_DECOMPRESSION_SIZE),
            });
        }

        // Parity-trailer length is derived, not stored: when the block
        // carries a parity trailer (per `block_has_parity` — header bit for
        // self-describing blocks, descriptor-via-transform for SST blocks) it
        // is `expected_parity_len(data_length)` (the RS(4, 2) scheme is
        // deterministic), otherwise none.
        let ecc_length = if block_has_parity(&header, transform) {
            checked_ecc_length(header.data_length, block_ecc_params(&header, transform))?
        } else {
            0
        };

        // When encryption is active, read into a Vec so decrypt_vec can
        // reuse the buffer in-place (one allocation instead of two).
        // When no encryption, read into a Slice which may use optimized
        // reference-counted storage.
        let data = if let Some(enc) = encryption {
            // Read payload + optional ECC trailer, verify checksum
            // (with recovery on mismatch when parity is present).
            // `from_reader` returns no EccStatus, so a heal here is logged but
            // not surfaced; the status-returning `from_file_with_status` path is
            // what auto-heal observes.
            let (raw_vec, _recovery) = Self::read_payload_and_verify(
                reader,
                header.data_length,
                ecc_length,
                expected,
                block_ecc_params(&header, transform),
                &mut take,
            )?;

            // Recover the plaintext: AAD-bound envelope under zstd (verifies the
            // block identity), opaque in-place decrypt otherwise.
            let decrypted = decrypt_block_payload(enc, &raw_vec, &identity)?;

            // SAFETY note that outlives this call site: the checksum was
            // verified ABOVE, before any decoder touches these bytes. The lz4
            // arm inside `decompress_payload` wildcopies back-references into
            // an uninitialized buffer and is only sound on an intact stream,
            // so the verify-then-decompress ORDER is a precondition, not an
            // optimization. Never hoist a decompress ahead of its checksum.
            Self::decompress_payload(&header, Slice::from(decrypted), transform, produced)?
        } else {
            // Zero-copy fast path for non-ECC blocks (the v0..v5
            // legacy shape); ECC blocks go through the Vec-allocating
            // recovery-capable helper instead.
            let raw_data = if ecc_length == 0 {
                let s = take(reader, header.data_length as usize)?;
                let checksum = Checksum::from_raw(crate::hash::hash128(&s));
                checksum.check(expected).inspect_err(|_| {
                    log::error!(
                        "Checksum mismatch for <bufreader>, got={checksum}, expected={expected}",
                    );
                })?;
                s
            } else {
                // from_reader has no EccStatus return; a heal is logged only.
                let (payload, _recovery) = Self::read_payload_and_verify(
                    reader,
                    header.data_length,
                    ecc_length,
                    expected,
                    block_ecc_params(&header, transform),
                    &mut take,
                )?;
                payload
            };

            Self::decompress_payload(&header, raw_data, transform, produced)?
        };

        Ok(Self { header, data })
    }

    /// Reads a block from a file.
    ///
    /// Reads a block from a file, discarding the ECC status (warnings are
    /// still logged). Convenience wrapper over [`Self::from_file_with_status`]
    /// for the many call sites that don't act on the status.
    pub fn from_file(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
    ) -> crate::Result<Self> {
        let (block, _status) = Self::from_file_with_status(file, handle, identity, transform)?;
        Ok(block)
    }

    /// Reads a block from a file and reports its [`EccStatus`].
    ///
    /// Returns `Err` only on real payload corruption (checksum mismatch with
    /// no recovery available). On success, the [`EccStatus`] distinguishes a
    /// clean read ([`EccStatus::Ok`]) from one where the block carried an ECC
    /// trailer this build could not interpret ([`EccStatus::Unrecognized`] —
    /// the payload still verified by its checksum; recompaction re-stamps it
    /// with a supported scheme). A WARN is also logged in the latter case.
    ///
    /// Pipeline: read → verify checksum → decrypt → decompress. When
    /// `encryption` is `None`, the decrypt step is skipped.
    pub fn from_file_with_status(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
    ) -> crate::Result<(Self, EccStatus)> {
        let (block, status, _recovery) =
            Self::from_file_with_recovery(file, handle, identity, transform)?;
        Ok((block, status))
    }

    /// Like [`Self::from_file_with_status`] but additionally reports which ECC
    /// mechanism repaired the block (`Some(kind)` iff the status is
    /// [`EccStatus::Corrected`]). Internal to the read path: the primary read
    /// call sites (`load_block`, the partial-decode path, patrol scrub) use it
    /// to attribute the on-read recovery to the right metric counter, keeping
    /// the public [`EccStatus`] free of the kind.
    pub(crate) fn from_file_with_recovery(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
    ) -> crate::Result<(Self, EccStatus, Option<EccRecoveryKind>)> {
        Self::from_file_issuing(file, handle, identity, transform, || {}, &mut 0)
    }

    /// [`Self::from_file_with_recovery`] that calls `on_issue` once, right
    /// before the filesystem read is issued: not for a handle refused before
    /// any read, but still for a read that then fails. Read accounting hangs
    /// off it, so it counts exactly the reads that were asked of the filesystem.
    /// `produced` receives the transform's output length as soon as it exists,
    /// so decode accounting sees a block the length check then refuses.
    pub(crate) fn from_file_issuing(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        on_issue: impl FnOnce(),
        produced: &mut usize,
    ) -> crate::Result<(Self, EccStatus, Option<EccRecoveryKind>)> {
        Self::from_file_issuing_paced(
            file,
            handle,
            identity,
            transform,
            on_issue,
            FrameRead::Whole,
            produced,
        )
    }

    /// [`Self::from_file_issuing`] with the frame read as `read` says.
    pub(crate) fn from_file_issuing_paced(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        on_issue: impl FnOnce(),
        read: FrameRead<'_>,
        produced: &mut usize,
    ) -> crate::Result<(Self, EccStatus, Option<EccRecoveryKind>)> {
        let (header, payload, ecc_status, recovery) =
            Self::read_verified_payload_paced(file, handle, identity, transform, on_issue, read)?;
        let data = Self::decompress_payload(&header, payload, transform, produced)?;
        Ok((Self { header, data }, ecc_status, recovery))
    }

    /// THE block-read primitive: reads a block's frame and hands back its
    /// VERIFIED payload, one step short of decompression.
    ///
    /// Everything that has to happen before a caller may look at a block's
    /// bytes happens here, once: the size caps that bound the allocation, the
    /// header decode, the parity-trailer classification, the checksum (with
    /// ECC recovery when a recognized trailer is present), and the decrypt.
    /// What comes back is exactly what the writer compressed.
    ///
    /// Callers that want the decoded block feed it to
    /// [`Self::decompress_payload`] — that pairing IS
    /// [`Self::from_file_with_recovery`]. Callers that want the compressed
    /// frame (partial decode, the block-layout cross-check) stop here, and get
    /// it without a second read of the same bytes.
    ///
    /// # Errors
    ///
    /// [`crate::Error::DecompressedSizeTooLarge`] when the handle or the
    /// header declares more than the caps allow, [`crate::Error::InvalidHeader`]
    /// on an undecodable header or a frame shorter than its own declaration,
    /// a checksum error when the payload fails and parity cannot recover it,
    /// plus any I/O and decrypt failure.
    ///
    /// `on_issue` runs once, immediately before the frame is read, so a handle
    /// refused by the checks above never reaches it.
    pub(crate) fn read_verified_payload(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        on_issue: impl FnOnce(),
    ) -> crate::Result<(Header, Slice, EccStatus, Option<EccRecoveryKind>)> {
        Self::read_verified_payload_paced(
            file,
            handle,
            identity,
            transform,
            on_issue,
            FrameRead::Whole,
        )
    }

    /// [`Self::read_verified_payload`], with the frame read as `read` says.
    fn read_verified_payload_paced(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        on_issue: impl FnOnce(),
        read: FrameRead<'_>,
    ) -> crate::Result<(Header, Slice, EccStatus, Option<EccRecoveryKind>)> {
        let pace = read.pacer();
        let encryption = transform.encryption();
        // `identity` (tree/table + compression context) feeds AAD
        // reconstruction on the encrypted read path below.
        // handle.size() includes Header::MIN_LEN + payload +
        // optional ECC parity trailer. Encrypted blocks add
        // provider-specific overhead to the on-disk size, AND ECC
        // parity scales with the (encrypted) payload — about
        // (data_length + enc_overhead) / 2 + 4 bytes.
        //
        // Sum of parts: header + max_payload + parity(max_payload)
        // where max_payload = MAX_DECOMPRESSION_SIZE + enc_overhead.
        // A MAX_DECOMPRESSION_SIZE-only ECC bound would
        // under-approximate by ~enc_overhead/2 and reject legitimate
        // near-limit encrypted+ECC blocks the writer can produce.
        // Pre-allocation sanity cap on `handle.size()`: reject an absurd on-disk
        // size before allocating the read buffer. Self-describing blocks (Meta /
        // Manifest) carry their own small RS parity but are orders of magnitude
        // below the payload cap, so they pass it without an explicit ECC term.
        check_on_disk_size(u64::from(handle.size()), encryption, transform.ecc_params())?;
        let enc_overhead = encryption.map_or(0u64, |e| u64::from(e.max_overhead()));

        // When encryption is active, read the whole block into an owned
        // Vec (single I/O, single allocation), parse the header, then strip
        // the header prefix so decrypt_vec operates on the payload in-place.
        // No intermediate Slice, no overlap of encrypted + decrypted buffers.
        // When no encryption, read into a Slice (zero-copy on the
        // None-compression path).
        let (header, payload, ecc_status, recovery) = if let Some(enc) = encryption {
            let block_size = handle.size() as usize;

            // Pre-decode lower bound: every header is at least MIN_LEN; the
            // exact length (with or without the block_flags byte) is known
            // only after the block_type is decoded.
            if block_size < Header::MIN_LEN {
                return Err(crate::Error::InvalidHeader("Block"));
            }

            let mut buf = alloc::vec::Vec::with_capacity(block_size);
            on_issue();
            // `with_capacity` may give more than asked, and past `block_size`
            // lies the next block.
            let (spare, _) = buf.spare_capacity_mut().split_at_mut(block_size);
            let mut target = crate::fs::ReadBuf::uninit(spare);
            #[cfg(feature = "std")]
            let started = read.started();
            crate::file::read_at_paced(file, &mut target, *handle.offset(), pace)?;
            #[cfg(feature = "std")]
            read.finished(started);
            let n = target.filled();
            if n != block_size {
                return Err(crate::Error::Io(crate::io::Error::new(
                    crate::io::ErrorKind::UnexpectedEof,
                    format!(
                        "block read_at: expected {block_size} bytes, got {n} at offset {}",
                        *handle.offset(),
                    ),
                )));
            }
            // SAFETY: `ReadBuf` counts all `block_size` bytes filled.
            #[expect(unsafe_code, reason = "see safety")]
            unsafe {
                buf.set_len(block_size);
            }

            Self::verify_encrypted_frame(buf, handle, identity, transform, enc, enc_overhead)?
        } else {
            // Single I/O read — header + payload in one Slice — or a portion
            // at a time when paced, or in parts at once when cold and asked.
            on_issue();
            let (offset, size) = (*handle.offset(), handle.size() as usize);
            #[cfg(feature = "std")]
            let buf = match read {
                FrameRead::InOrder => crate::file::read_exact_in_order(file, offset, size)?,
                FrameRead::PartsIfCold if crate::file::is_cold(file, offset) => {
                    crate::file::read_exact_split(file, offset, size)?
                }
                FrameRead::Timed(_) => {
                    let started = read.started();
                    let buf = crate::file::read_exact_paced(file, offset, size, None)?;
                    read.finished(started);
                    buf
                }
                _ => crate::file::read_exact_paced(file, offset, size, pace)?,
            };
            #[cfg(not(feature = "std"))]
            let buf = crate::file::read_exact_paced(file, offset, size, pace)?;
            Self::verify_plain_frame(&buf, handle, identity, transform)?
        };

        Ok((header, payload, ecc_status, recovery))
    }

    /// Verifies one block's on-disk frame, already read, and hands back its
    /// verified payload one step short of decompression.
    ///
    /// The second half of [`Self::read_verified_payload`], split out so a
    /// caller that read several blocks in one request — a columnar row
    /// group's pages, a batched multi-get's Page-ECC blocks — verifies each
    /// of them through exactly the code a block
    /// read on its own goes through: the same size caps, trailer
    /// classification, checksum, ECC recovery and decrypt, and the same
    /// [`EccStatus`] for auto-heal to act on. `frame` must be exactly the
    /// bytes `handle` names; `handle` also supplies the file offset errors and
    /// logs report.
    ///
    /// # Errors
    ///
    /// As [`Self::read_verified_payload`], minus the I/O.
    pub(crate) fn verify_frame(
        frame: &Slice,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
    ) -> crate::Result<(Header, Slice, EccStatus, Option<EccRecoveryKind>)> {
        if frame.len() != handle.size() as usize {
            return Err(crate::Error::InvalidHeader(
                "Block: frame length disagrees with its handle",
            ));
        }
        match transform.encryption() {
            // Decrypted in place, so into a buffer of its own.
            Some(enc) => {
                let enc_overhead = u64::from(enc.max_overhead());
                Self::verify_encrypted_frame(
                    frame.to_vec(),
                    handle,
                    identity,
                    transform,
                    enc,
                    enc_overhead,
                )
            }
            None => Self::verify_plain_frame(frame, handle, identity, transform),
        }
    }

    /// The block in a frame borrowed from a larger buffer, as a scan's
    /// read-ahead window: [`Self::verify_frame`] and
    /// [`Self::decompress_payload`] of it where it lies. A plain frame's
    /// compressed payload is decoded out of the buffer and never copied; what
    /// is copied, once, is an encrypted frame into the buffer it is decrypted
    /// in, and an uncompressed payload into the slice the block keeps.
    ///
    /// `produced` is as for [`Self::decompress_payload`].
    ///
    /// # Errors
    ///
    /// As [`Self::verify_frame`] and [`Self::decompress_payload`].
    pub(crate) fn decode_frame_bytes(
        frame: &[u8],
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        produced: &mut usize,
    ) -> crate::Result<(Self, EccStatus, Option<EccRecoveryKind>)> {
        if frame.len() != handle.size() as usize {
            return Err(crate::Error::InvalidHeader(
                "Block: frame length disagrees with its handle",
            ));
        }
        let (header, data, status, recovery) = if let Some(enc) = transform.encryption() {
            let enc_overhead = u64::from(enc.max_overhead());
            let (header, payload, status, recovery) = Self::verify_encrypted_frame(
                frame.to_vec(),
                handle,
                identity,
                transform,
                enc,
                enc_overhead,
            )?;
            let data = Self::decompress_payload(&header, payload, transform, produced)?;
            (header, data, status, recovery)
        } else {
            let (header, payload, status, recovery) = Self::verify_plain_bytes(
                frame,
                handle,
                identity,
                transform,
                |range, _| PlainPayload::InFrame(range),
                PlainPayload::Healed,
            )?;
            let data = match payload {
                PlainPayload::InFrame(range) => {
                    #[expect(clippy::indexing_slicing, reason = "the range the check read")]
                    let payload = &frame[range];
                    Self::decompress_payload(&header, payload, transform, produced)?
                }
                PlainPayload::Healed(payload) => {
                    Self::decompress_payload(&header, payload, transform, produced)?
                }
            };
            (header, data, status, recovery)
        };
        Ok((Self { header, data }, status, recovery))
    }

    /// Verifies and decrypts an encrypted block's frame, read into an owned
    /// buffer so the decrypt can run in place.
    fn verify_encrypted_frame(
        mut buf: alloc::vec::Vec<u8>,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        enc: &dyn crate::encryption::EncryptionProvider,
        enc_overhead: u64,
    ) -> crate::Result<(Header, Slice, EccStatus, Option<EccRecoveryKind>)> {
        let block_size = buf.len();
        {
            // `decode_from` reads exactly the header (variable: 33 or 34
            // bytes per block_type) and stops, leaving the payload untouched.
            let parsed_header = Header::decode_from(&mut &buf[..])?;
            let header_len = Header::header_len(parsed_header.block_type);
            // The block must have been written where the handle points.
            let expected = parsed_header.payload_checksum(ChecksumAt::block(
                identity.table_id,
                identity.block_type,
                *handle.offset(),
            ));

            // Parity-trailer presence is keyed on a RECOGNIZED ECC layout
            // (`block_has_parity`: header bit for self-describing blocks,
            // descriptor-via-transform for SST), NOT on `ecc_length` (which is
            // also 0 for a recognized scheme on an empty payload). The trailer
            // length, when recognized, is derived from `data_length` + scheme.
            let has_ecc = block_has_parity(&parsed_header, transform);
            let ecc_length = if has_ecc {
                checked_ecc_length(
                    parsed_header.data_length,
                    block_ecc_params(&parsed_header, transform),
                )?
            } else {
                0
            };

            // The header was decoded from these `block_size` bytes above, so
            // `block_size >= header_len` holds and this cannot underflow.
            // `checked_sub` on this recovery path surfaces any future decode
            // regression loudly instead of clamping to a 0-payload that a
            // truncated block could sneak through the trailer check as clean.
            let actual_payload_plus_ecc = block_size
                .checked_sub(header_len)
                .ok_or(crate::Error::InvalidHeader("Block"))?;
            let actual_data_len = parsed_header.data_length as usize;
            let ecc_status = classify_block_trailer(
                has_ecc,
                actual_payload_plus_ecc,
                actual_data_len,
                ecc_length,
                &handle,
            )?;

            // Payload-length safety cap. Mirrors the `from_reader`
            // check (see `Block::from_reader` above): the on-disk
            // size cap on `handle.size()` allows for ECC parity
            // overhead, so a malformed non-ECC block could declare
            // `data_length` ≈ `MAX_DECOMPRESSION_SIZE * 1.5`
            // (ECC-inclusive bound) and pass the outer check.
            // Reject those explicitly here, before any further work
            // trusts the declared payload length.
            let max_data_length = u64::from(MAX_DECOMPRESSION_SIZE) + enc_overhead;
            if u64::from(parsed_header.data_length) > max_data_length {
                return Err(crate::Error::DecompressedSizeTooLarge {
                    declared: u64::from(parsed_header.data_length),
                    limit: max_data_length,
                });
            }

            if parsed_header.uncompressed_length > MAX_DECOMPRESSION_SIZE {
                return Err(crate::Error::DecompressedSizeTooLarge {
                    declared: u64::from(parsed_header.uncompressed_length),
                    limit: u64::from(MAX_DECOMPRESSION_SIZE),
                });
            }

            // ECC fast path: no recognized parity trailer → in-buffer
            // checksum check + decrypt_vec. The checksum covers exactly the
            // `data_length` payload bytes (NOT any trailing bytes), so an
            // unrecognized opaque trailer is excluded and discarded. With a
            // recognized scheme, run the shared helper against a cursor over
            // the post-header bytes so recovery is available on mismatch.
            let (buf, payload_corrected) = if ecc_length == 0 {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "actual_data_len <= post-header len"
                )]
                let checksum = Checksum::from_raw(crate::hash::hash128(
                    &buf[header_len..header_len + actual_data_len],
                ));
                checksum.check(expected).inspect_err(|_| {
                    log::error!(
                        "Checksum mismatch for block {handle:?}, got={checksum}, expected={expected}",
                    );
                })?;
                // Strip header prefix + any opaque trailer so buf is the payload.
                buf.copy_within(header_len..header_len + actual_data_len, 0);
                buf.truncate(actual_data_len);
                (Slice::from(buf), None)
            } else {
                // Resident-frame verify: the clean case reuses the owned read
                // buffer (one in-place move, as in the non-ECC arm above)
                // instead of copying payload + parity out through a cursor.
                #[expect(clippy::indexing_slicing, reason = "header was decoded from buf")]
                match Self::verify_resident_payload(
                    &buf[header_len..],
                    parsed_header.data_length,
                    ecc_length,
                    expected,
                    block_ecc_params(&parsed_header, transform),
                )? {
                    None => {
                        buf.copy_within(header_len..header_len + actual_data_len, 0);
                        buf.truncate(actual_data_len);
                        (Slice::from(buf), None)
                    }
                    Some((healed, kind)) => (healed, Some(kind)),
                }
            };

            // Fold a successful ECC repair into the reported status; an
            // unrecognized scheme never heals, so the two are exclusive. The
            // recovery mechanism is carried out separately as `payload_corrected`.
            let ecc_status = if payload_corrected.is_some() {
                EccStatus::Corrected
            } else {
                ecc_status
            };

            let decrypted = decrypt_block_payload(enc, &buf, &identity)?;

            Ok((
                parsed_header,
                Slice::from(decrypted),
                ecc_status,
                payload_corrected,
            ))
        }
    }

    /// Verifies an unencrypted block's frame. The payload comes back as a view
    /// of `buf` on the clean path, so no byte is copied that the reader did
    /// not have to copy.
    fn verify_plain_frame(
        buf: &Slice,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
    ) -> crate::Result<(Header, Slice, EccStatus, Option<EccRecoveryKind>)> {
        Self::verify_plain_bytes(
            buf,
            handle,
            identity,
            transform,
            |range, parity| {
                // An uncompressed payload with parity after it is DETACHED
                // into its own allocation rather than served as a view of
                // `buf`: it is the block's data, and a view would keep the
                // whole frame alive, parity trailer included, for as long as
                // the block sits in the block cache, whose weight charges
                // only header + payload. That would let the cache overshoot
                // its capacity by the parity ratio (12.5% SEC-DED, 50%
                // RS(4,2)). One payload copy per disk read is the price of
                // exact cache accounting; the parity bytes are never copied
                // or touched. A compressed payload is only what a codec reads
                // the block's data out of, and is dropped with the frame when
                // it has: a view of it costs the cache nothing.
                if parity && matches!(transform.compression(), CompressionType::None) {
                    #[expect(clippy::indexing_slicing, reason = "the range the check read")]
                    Slice::from(&buf[range])
                } else {
                    buf.slice(range)
                }
            },
            core::convert::identity,
        )
    }

    /// Checks an unencrypted frame's bytes wherever they lie. The caller
    /// makes of the payload the form it needs: `clean` of one that passed
    /// where it lies, given its range in `buf` and whether parity follows it
    /// there (a view of the read buffer, a copy, or only where a codec is to
    /// read), `healed` of one rebuilt from parity into a buffer of its own.
    fn verify_plain_bytes<P>(
        buf: &[u8],
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        clean: impl FnOnce(core::ops::Range<usize>, bool) -> P,
        healed: impl FnOnce(Slice) -> P,
    ) -> crate::Result<(Header, P, EccStatus, Option<EccRecoveryKind>)> {
        {
            let parsed_header = Header::decode_from(&mut &buf[..])?;
            refuse_encrypted_without_provider(&parsed_header)?;
            let header_len = Header::header_len(parsed_header.block_type);
            // The block must have been written where the handle points.
            let expected = parsed_header.payload_checksum(ChecksumAt::block(
                identity.table_id,
                identity.block_type,
                *handle.offset(),
            ));

            // Recognized-ECC presence keys on `block_has_parity`, not on
            // `ecc_length` (which is also 0 for a recognized scheme on an empty
            // payload). See the encrypted branch + `classify_block_trailer`.
            let has_ecc = block_has_parity(&parsed_header, transform);
            let ecc_length = if has_ecc {
                checked_ecc_length(
                    parsed_header.data_length,
                    block_ecc_params(&parsed_header, transform),
                )?
            } else {
                0
            };

            // The header was decoded from `buf` above, so `buf.len() >=
            // header_len` holds and this cannot underflow. `checked_sub` on this
            // recovery path surfaces any future decode regression loudly instead
            // of clamping to a 0-payload the trailer check could accept as a
            // clean empty block.
            let actual_payload_plus_ecc = buf
                .len()
                .checked_sub(header_len)
                .ok_or(crate::Error::InvalidHeader("Block"))?;
            let actual_data_len = parsed_header.data_length as usize;
            let ecc_status = classify_block_trailer(
                has_ecc,
                actual_payload_plus_ecc,
                actual_data_len,
                ecc_length,
                &handle,
            )?;

            if parsed_header.uncompressed_length > MAX_DECOMPRESSION_SIZE {
                return Err(crate::Error::DecompressedSizeTooLarge {
                    declared: u64::from(parsed_header.uncompressed_length),
                    limit: u64::from(MAX_DECOMPRESSION_SIZE),
                });
            }

            // Zero-copy fast path for non-recovery blocks (Off or unrecognized
            // opaque trailer); recognized-ECC blocks go through the
            // recovery-capable helper. The checksum covers exactly the
            // `data_length` payload bytes, so an opaque trailer is excluded.
            let (payload_slice, payload_corrected): (P, Option<EccRecoveryKind>) = if ecc_length
                == 0
            {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "actual_data_len <= post-header len"
                )]
                let checksum = Checksum::from_raw(crate::hash::hash128(
                    &buf[header_len..header_len + actual_data_len],
                ));
                checksum.check(expected).inspect_err(|_| {
                        log::error!(
                            "Checksum mismatch for block {handle:?}, got={checksum}, expected={expected}",
                        );
                    })?;
                (clean(header_len..header_len + actual_data_len, false), None)
            } else {
                // Resident-frame verify: the checksum runs in place over the
                // read buffer (no cursor copy of payload + parity).
                #[expect(clippy::indexing_slicing, reason = "header was decoded from buf")]
                match Self::verify_resident_payload(
                    &buf[header_len..],
                    parsed_header.data_length,
                    ecc_length,
                    expected,
                    block_ecc_params(&parsed_header, transform),
                )? {
                    None => (clean(header_len..header_len + actual_data_len, true), None),
                    Some((rebuilt, kind)) => (healed(rebuilt), Some(kind)),
                }
            };
            // Fold a successful ECC repair into the status; the recovery
            // mechanism is carried out separately as `payload_corrected`.
            let ecc_status = if payload_corrected.is_some() {
                EccStatus::Corrected
            } else {
                ecc_status
            };

            Ok((parsed_header, payload_slice, ecc_status, payload_corrected))
        }
    }

    /// In-place autoheal primitive: read this block's on-disk frame and, if its
    /// checksum fails but Page-ECC recovers it, return the CORRECTED frame bytes
    /// to write back at the same offset.
    ///
    /// The returned frame is `header ++ recovered_data ++ freshly-recomputed
    /// parity` and is byte-length-identical to the on-disk block (RS / SEC-DED
    /// reconstruct the original `data_length` payload, and the parity length is a
    /// deterministic function of it), so it can be written in place without
    /// shifting any later block. Returns `Ok(None)` when the block reads clean (no
    /// heal needed) or carries no recognized parity (nothing to reconstruct from);
    /// `Err` when the checksum fails and parity cannot recover it (uncorrectable)
    /// or the block is unreadable.
    ///
    /// Works purely at the framed-bytes level: the checksum and parity cover the
    /// on-disk (post-compression, post-encryption) data bytes, so no decompress /
    /// decrypt is needed — `transform` is consulted only for the parity scheme.
    #[cfg(feature = "page_ecc")]
    ///
    /// `table_id` is the table the block belongs to: its stored checksum is
    /// bound to that table and to the block's offset.
    pub(crate) fn heal_frame(
        file: &dyn FsFile,
        handle: BlockHandle,
        table_id: u64,
        transform: &BlockTransform<'_>,
    ) -> crate::Result<Option<(alloc::vec::Vec<u8>, EccRecoveryKind)>> {
        let block_size = handle.size() as usize;
        if block_size < Header::MIN_LEN {
            return Err(crate::Error::InvalidHeader("Block"));
        }
        // Pre-allocation sanity cap on `handle.size()` (mirrors
        // `from_file_with_recovery`): reject an absurd on-disk size from a corrupt
        // handle before allocating the read buffer.
        check_on_disk_size(
            u64::from(handle.size()),
            transform.encryption(),
            transform.ecc_params(),
        )?;
        let mut buf = alloc::vec![0u8; block_size];
        let n = file.read_at(&mut buf, *handle.offset())?;
        if n != block_size {
            return Err(crate::Error::Io(crate::io::Error::new(
                crate::io::ErrorKind::UnexpectedEof,
                "heal_frame: short block read",
            )));
        }
        let header = Header::decode_from(&mut &buf[..])?;
        let header_len = Header::header_len(header.block_type);
        // Heal targets blocks under a recognized parity scheme; without one there
        // is nothing to reconstruct from (a checksum-only block that fails is
        // salvage's job, not in-place heal's).
        let has_ecc = block_has_parity(&header, transform);
        if !has_ecc {
            return Ok(None);
        }
        let ecc_params = block_ecc_params(&header, transform);
        let ecc_length = checked_ecc_length(header.data_length, ecc_params)?;
        // Validate the on-disk trailer the same way the read path does before ever
        // treating the block as clean: the post-header bytes must be exactly
        // `data_length + ecc_length`. Extra trailing bytes (an over-sized / malformed
        // block) are rejected rather than silently reported clean, matching
        // `from_file_with_recovery`.
        let actual_data_len = usize::try_from(header.data_length)
            .map_err(|_| crate::Error::InvalidHeader("Block"))?;
        // The header was decoded from these `block_size` bytes above, so
        // `block_size >= header_len` holds and this cannot underflow.
        // `checked_sub` on this recovery path surfaces any future decode
        // regression loudly instead of clamping to a 0-payload that a truncated
        // block could sneak through the trailer check as a clean read.
        let actual_payload_plus_ecc = block_size
            .checked_sub(header_len)
            .ok_or(crate::Error::InvalidHeader("Block"))?;
        classify_block_trailer(
            has_ecc,
            actual_payload_plus_ecc,
            actual_data_len,
            ecc_length,
            &handle,
        )?;
        // `read_payload_and_verify` consumes exactly `data_length + ecc_length`
        // bytes from a cursor over the post-header bytes, returning the (recovered)
        // data and whether a correction was applied.
        let post_header = buf
            .get(header_len..)
            .ok_or(crate::Error::InvalidHeader("Block"))?;
        let mut cursor = crate::io::Cursor::new(post_header);
        let (data, recovery) = Self::read_payload_and_verify(
            &mut cursor,
            header.data_length,
            ecc_length,
            header.payload_checksum(ChecksumAt::block(
                table_id,
                header.block_type,
                *handle.offset(),
            )),
            ecc_params,
            &mut |cursor, len| Ok(Slice::from_reader(cursor, len)?),
        )?;
        let Some(kind) = recovery else {
            // Clean read: nothing to persist. NOTE this is a FRAME-level clean
            // (header + payload checksum + trailer verified), not a full decode —
            // a header-only fault such as a bad `uncompressed_length` is not caught
            // here. A caller that needs full-integrity detection must pair this
            // with a decoding read; the in-place heal
            // (`Table::heal_data_blocks_in_place`) verifies each block via the scrub
            // read path first and only uses `heal_frame` to fetch the corrected
            // bytes for a block that read path already flagged as recovered.
            //
            // A PARITY-ONLY fault (payload + payload checksum intact, ECC trailer
            // rotted) is deliberately NOT this function's job: the read path reads
            // it as clean, so `heal_frame` is never called for it. That case is
            // repaired earlier in `heal_data_blocks_in_place` by
            // `Table::raw_block_parity_delta`, which recomputes the parity over the
            // verified payload and rewrites the trailer when it diverges (proven by
            // `heal_in_place_restores_a_rotted_parity_trailer`). So a clean frame
            // reaching here has an intact trailer already — returning `None` leaves
            // no damaged parity on disk.
            return Ok(None);
        };
        // Recompute the parity over the corrected data so the rewritten frame is
        // canonical regardless of whether the fault hit a data or a parity shard.
        let parity = if matches!(ecc_params, EccParams::Secded) {
            crate::secded::encode_block_parity(&data)
        } else {
            let (data_shards, parity_shards) = ecc_params.as_shards();
            crate::ecc::encode_parity(&data, data_shards, parity_shards)?
        };
        let header_bytes = buf
            .get(..header_len)
            .ok_or(crate::Error::InvalidHeader("Block"))?;
        let mut frame = alloc::vec::Vec::with_capacity(header_len + data.len() + parity.len());
        frame.extend_from_slice(header_bytes);
        frame.extend_from_slice(&data);
        frame.extend_from_slice(&parity);
        // An in-place heal overwrites the block at its existing offset, so the
        // rebuilt frame MUST be byte-length-identical to the original — a shorter
        // or longer frame would corrupt the following block. Enforce at runtime
        // (not just `debug_assert`): the recovered payload / recomputed parity are
        // deterministic, so a mismatch means the header disagrees with the on-disk
        // layout; refuse rather than write a wrong-length block in release builds.
        if frame.len() != block_size {
            return Err(crate::Error::InvalidHeader(
                "in-place heal: rebuilt frame length differs from the on-disk block",
            ));
        }
        Ok(Some((frame, kind)))
    }

    /// Reads a data block's verified COMPRESSED payload (the zstd frame)
    /// WITHOUT decompressing it, for partial / lazy decode and the
    /// block-layout cross-check.
    ///
    /// A thin naming over [`Self::read_verified_payload`], which is where the
    /// caps, the trailer classification, the checksum and the ECC recovery all
    /// live. It used to be a second copy of that verification that additionally
    /// REFUSED encrypted blocks, because it read the on-disk bytes directly and
    /// an encrypted block's frame only exists after a whole-block decrypt. The
    /// primitive performs that decrypt, so the refusal is gone: what comes back
    /// is the compressed frame either way.
    ///
    /// `Some(kind)` on the recovery slot means ECC repaired the frame, so the
    /// caller can schedule auto-heal (the bytes are right, the on-disk copy is
    /// still faulty) and count the recovery by mechanism.
    ///
    /// # Errors
    ///
    /// Whatever [`Self::read_verified_payload`] returns: a framing, checksum,
    /// cap, decrypt or I/O failure.
    #[cfg(feature = "zstd")]
    pub(crate) fn read_data_frame(
        file: &dyn FsFile,
        handle: BlockHandle,
        identity: BlockIdentity,
        transform: &BlockTransform<'_>,
        on_issue: impl FnOnce(),
    ) -> crate::Result<(Header, Slice, Option<EccRecoveryKind>)> {
        let (header, payload, _status, recovery) =
            Self::read_verified_payload(file, handle, identity, transform, on_issue)?;
        Ok((header, payload, recovery))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::useless_vec,
    clippy::cast_possible_truncation,
    clippy::expect_used,
    reason = "test code"
)]
mod tests;
