//! Unit + correctness tests for the BuRR filter.
//!
//! Covers: construction round-trip, membership invariants (FN-free for
//! inserted keys), FPR envelope at multiple targets, wire-format
//! encoder/decoder round-trips, wire-format rejection of bad magic /
//! version / filter_type / truncated headers, build determinism for
//! fixed seed, and scratch-reuse equivalence.
//!
//! End-to-end coverage through the table writer + reader path lives in
//! `tests/burr_filter_end_to_end.rs`.

// Test code uses panic-on-error patterns (expect / unwrap) and direct
// indexing freely for assertion ergonomics. Re-expecting the lints
// here lifts the module-level `#![deny]` in burr/mod.rs for this
// `#[cfg(test)]` scope only — production paths in builder.rs /
// wire.rs / threshold.rs / filter.rs still hold the strict bar.
#![expect(
    clippy::unwrap_used,
    reason = "test assertions over known-good fixtures; failure surfaces via panic"
)]
#![expect(
    clippy::expect_used,
    reason = "test assertions over known-good fixtures; failure surfaces via panic"
)]
#![expect(
    clippy::indexing_slicing,
    reason = "test code indexes into fixture buffers with known sizes"
)]

use super::{BurrBuilder, BurrParams};

#[test]
fn burr_builds_and_reports_inserted_keys_present() {
    let n = 1_000_usize;
    let params = BurrParams::with_fp_rate(n, 0.01).expect("valid params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");

    // Every inserted hash must report as present (no false negatives).
    for h in &hashes {
        assert!(
            filter.contains_hash(*h),
            "inserted hash {h} reported absent — BuRR must be FN-free",
        );
    }
}

#[test]
fn burr_fpr_at_one_percent_is_within_envelope() {
    // Build with FPR=0.01 over a moderate key set, probe with disjoint
    // non-keys, measure realised FPR. Allow up to 5% to give the small
    // sample size some slack.
    let n = 1_000_usize;
    let params = BurrParams::with_fp_rate(n, 0.01).expect("valid params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");

    let probe_count = 10_000_usize;
    let mut false_positives = 0_usize;
    for i in (n as u64)..(n as u64 + probe_count as u64) {
        let h = crate::hash::hash64(&i.to_le_bytes());
        if filter.contains_hash(h) {
            false_positives += 1;
        }
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "test code: precision loss acceptable in rate calculations"
    )]
    let fpr = false_positives as f64 / probe_count as f64;
    assert!(
        fpr < 0.05,
        "realised FPR {fpr} too high (wanted ≤ 5% envelope around 1% target)",
    );
}

#[test]
fn burr_build_from_hashes_and_contains_hash_round_trip() {
    // The hash-based build + probe pair is what the LSM filter writer
    // and reader use. Insert n xxh3-hashed u64s and verify
    // contains_hash reports each as present.
    let n = 500_usize;
    let params = BurrParams::with_fp_rate(n, 0.01).expect("valid params");
    let builder = BurrBuilder::new(params).expect("builder");

    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder
        .build_from_hashes(&hashes)
        .expect("build_from_hashes");

    for h in &hashes {
        assert!(
            filter.contains_hash(*h),
            "inserted hash {h} reported absent",
        );
    }

    // FPR sanity: probe disjoint non-key hashes, must be ≤ 5%.
    let probe_count = 10_000_usize;
    let mut false_positives = 0_usize;
    for i in (n as u64)..(n as u64 + probe_count as u64) {
        let h = crate::hash::hash64(&i.to_le_bytes());
        if filter.contains_hash(h) {
            false_positives += 1;
        }
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "test code: precision loss acceptable in rate calculations"
    )]
    let fpr = false_positives as f64 / probe_count as f64;
    assert!(fpr < 0.05, "realised FPR {fpr} too high");
}

#[test]
fn burr_hash_build_wire_format_round_trips() {
    // Build via build_from_hashes, serialize, decode via reader,
    // contains_hash must match.
    use super::filter::BurrFilterReader;

    let n = 500_usize;
    let params = BurrParams::with_fp_rate(n, 0.01).expect("valid params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");

    let bytes = filter.to_wire_bytes();
    let reader = BurrFilterReader::new(&bytes).expect("decode");

    for h in &hashes {
        assert!(
            reader.contains_hash(*h),
            "inserted hash {h} not found via wire-format reader",
        );
    }
}

#[test]
fn burr_wire_rejects_bad_magic() {
    use super::filter::BurrFilterReader;
    // Build a valid wire payload first, then flip the first magic byte.
    // This asserts the magic check actually triggers — a buffer of
    // arbitrary zeros could also fail later in decode (e.g. on the
    // version byte) and mask whether the magic check fires at all.
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    bytes[0] ^= 0xFF;
    let err = BurrFilterReader::new(&bytes).expect_err("bad magic should fail decode");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter")),
        "expected InvalidHeader(\"BurrFilter\"), got: {err:?}",
    );
}

#[test]
fn burr_single_key_round_trips() {
    // Smallest possible filter. Last-layer enlargement must accommodate
    // n=1 without LayerExhaustion. Hash-based + key-based both work.
    let params = BurrParams::with_fp_rate(1, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let key_hash = crate::hash::hash64(b"only-one");
    let filter = builder
        .build_from_hashes(&[key_hash])
        .expect("build_from_hashes for n=1");
    assert!(filter.contains_hash(key_hash));
    let bytes = filter.to_wire_bytes();
    let reader = super::filter::BurrFilterReader::new(&bytes).expect("decode");
    assert!(reader.contains_hash(key_hash));
}

#[test]
fn burr_build_is_deterministic_for_fixed_seed() {
    // Same params + same input → same wire bytes. Wire format must not
    // depend on hash-map iteration order or any other non-deterministic
    // source. Anyone shipping BuRR filter blocks across hosts relies on
    // this.
    let params = BurrParams::with_fp_rate(200, 0.01).expect("params");
    let hashes: Vec<u64> = (0..200_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let bytes_a = {
        let builder = BurrBuilder::new(params).expect("builder");
        builder
            .build_from_hashes(&hashes)
            .expect("build")
            .to_wire_bytes()
    };
    let bytes_b = {
        let builder = BurrBuilder::new(params).expect("builder");
        builder
            .build_from_hashes(&hashes)
            .expect("build")
            .to_wire_bytes()
    };
    assert_eq!(bytes_a, bytes_b);
}

#[test]
fn burr_wire_rejects_short_buffer() {
    // Anything below the fixed header length must be rejected without
    // panic. Important for hardening against truncated on-disk blocks.
    use super::filter::BurrFilterReader;
    let short = vec![0_u8; 4];
    let err = BurrFilterReader::new(&short).expect_err("short buffer must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter")),
        "expected InvalidHeader(\"BurrFilter\"), got: {err:?}",
    );
}

#[test]
fn burr_wire_rejects_unknown_version() {
    // Build a real filter, mutate the version byte, decode must fail.
    use super::filter::BurrFilterReader;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // version byte sits at offset MAGIC_LEN + 1 (after filter_type).
    let version_offset = crate::file::MAGIC_BYTES.len() + 1;
    bytes[version_offset] = 0xFE;
    let err = BurrFilterReader::new(&bytes).expect_err("bad version must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter version")),
        "expected InvalidHeader(\"BurrFilter version\"), got: {err:?}",
    );
}

#[test]
fn burr_wire_rejects_unknown_filter_type() {
    use super::filter::BurrFilterReader;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    let filter_type_offset = crate::file::MAGIC_BYTES.len();
    bytes[filter_type_offset] = 0xAA;
    let err = BurrFilterReader::new(&bytes).expect_err("unknown filter_type must error");
    assert!(
        matches!(err, crate::Error::InvalidTag(("FilterType", 0xAA))),
        "expected InvalidTag((\"FilterType\", 0xAA)), got: {err:?}",
    );
}

#[test]
fn burr_negative_keys_obey_fpr_envelope_at_low_target() {
    // Tight FPR (0.001) over moderate n. Realised FPR over disjoint
    // probes must stay within a safety envelope around the target.
    let n = 2_000_usize;
    let params = BurrParams::with_fp_rate(n, 0.001).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");

    let probe_count = 20_000_usize;
    let mut false_positives = 0_usize;
    for i in (n as u64)..(n as u64 + probe_count as u64) {
        let h = crate::hash::hash64(&i.to_le_bytes());
        if filter.contains_hash(h) {
            false_positives += 1;
        }
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "test code: precision loss acceptable in rate calculations"
    )]
    let fpr = false_positives as f64 / probe_count as f64;
    // BuRR at FPR=0.001 typically realises ≤ 0.5%. Allow envelope.
    assert!(fpr < 0.01, "realised FPR {fpr} > 1% envelope around 0.1%");
}

#[test]
fn burr_negative_keys_obey_fpr_envelope_at_very_low_target() {
    // Tightest FPR target documented in the issue acceptance criteria
    // (0.0001). At r ≈ 14 the realised FPR over a 50k disjoint-probe
    // sample should be well below the 1‰ ceiling we accept here.
    let n = 5_000_usize;
    let params = BurrParams::with_fp_rate(n, 0.0001).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");

    let probe_count = 50_000_usize;
    let mut false_positives = 0_usize;
    for i in (n as u64)..(n as u64 + probe_count as u64) {
        let h = crate::hash::hash64(&i.to_le_bytes());
        if filter.contains_hash(h) {
            false_positives += 1;
        }
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "test code: precision loss acceptable in rate calculations"
    )]
    let fpr = false_positives as f64 / probe_count as f64;
    // BuRR at FPR=0.0001 typically realises ≤ 0.05%. Allow 1‰ envelope
    // (10× slack) so the test isn't a coin-flip on small probe samples.
    assert!(
        fpr < 0.001,
        "realised FPR {fpr} > 0.1% envelope around 0.01% target",
    );
}

#[test]
fn burr_wire_rejects_zero_b() {
    use super::filter::BurrFilterReader;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // b byte sits at offset MAGIC_LEN + 2 + 2 (magic + filter_type +
    // version + r + w, then b).
    let b_offset = crate::file::MAGIC_BYTES.len() + 4;
    bytes[b_offset] = 0;
    let err = BurrFilterReader::new(&bytes).expect_err("b == 0 must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter params")),
        "expected InvalidHeader(\"BurrFilter params\"), got: {err:?}",
    );
}

#[test]
fn burr_wire_rejects_zero_num_layers() {
    use super::filter::BurrFilterReader;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // num_layers byte: MAGIC_LEN + filter_type + version + r + w + b
    let num_layers_offset = crate::file::MAGIC_BYTES.len() + 5;
    bytes[num_layers_offset] = 0;
    let err = BurrFilterReader::new(&bytes).expect_err("num_layers == 0 must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter params")),
        "expected InvalidHeader(\"BurrFilter params\"), got: {err:?}",
    );
}

#[test]
fn burr_wire_rejects_out_of_range_r() {
    use super::filter::BurrFilterReader;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // r byte: MAGIC_LEN + filter_type + version
    let r_offset = crate::file::MAGIC_BYTES.len() + 2;
    bytes[r_offset] = 0; // r==0 invalid
    let err = BurrFilterReader::new(&bytes).expect_err("r == 0 must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter params")),
        "expected InvalidHeader(\"BurrFilter params\"), got: {err:?}",
    );

    let mut bytes2 = filter.to_wire_bytes();
    bytes2[r_offset] = 65; // r>64 invalid
    let err2 = BurrFilterReader::new(&bytes2).expect_err("r == 65 must error");
    assert!(
        matches!(err2, crate::Error::InvalidHeader("BurrFilter params")),
        "expected InvalidHeader(\"BurrFilter params\"), got: {err2:?}",
    );
}

#[test]
fn burr_wire_rejects_corrupted_num_blocks() {
    use super::filter::BurrFilterReader;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // First layer header begins at HEADER_LEN. num_blocks is the
    // second u32 (offset +4 from layer header start). Tamper to a
    // value that disagrees with `m`.
    let layer_header_start = crate::file::MAGIC_BYTES.len() + 6 + 8;
    let num_blocks_offset = layer_header_start + 4;
    bytes[num_blocks_offset] = bytes[num_blocks_offset].wrapping_add(1);
    let err = BurrFilterReader::new(&bytes).expect_err("mismatched num_blocks must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter layer payload")),
        "expected InvalidHeader(\"BurrFilter layer payload\"), got: {err:?}",
    );
}

#[test]
fn burr_wire_rejects_corrupted_z_byte_len() {
    use super::filter::BurrFilterReader;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // z_byte_len is the third u32 of the layer header.
    let layer_header_start = crate::file::MAGIC_BYTES.len() + 6 + 8;
    let z_byte_len_offset = layer_header_start + 8;
    bytes[z_byte_len_offset] = bytes[z_byte_len_offset].wrapping_add(8);
    let err = BurrFilterReader::new(&bytes).expect_err("mismatched z_byte_len must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter layer payload")),
        "expected InvalidHeader(\"BurrFilter layer payload\"), got: {err:?}",
    );
}

#[test]
fn burr_settles_in_few_layers() {
    let n = 5_000_usize;
    let params = BurrParams::with_fp_rate(n, 0.01).expect("valid params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");

    // BuRR's design target is 1-3 layers for well-tuned parameters.
    // Each layer absorbs ~90% of incoming keys; 3 layers reach ≈
    // 0.1³ ≈ 0.1% residual. The last layer absorbs the rest at full
    // load.
    let layer_count = filter.layer_count();
    assert!(
        (1..=4).contains(&layer_count),
        "layer count {layer_count} outside expected 1..=4 range",
    );
}

#[test]
fn burr_params_with_fp_rate_rejects_n_zero() {
    let err = BurrParams::with_fp_rate(0, 0.01).expect_err("n=0 must error");
    let msg = format!("{err}");
    assert!(msg.contains("n must be > 0"), "got: {msg}");
}

#[test]
fn burr_params_with_fp_rate_rejects_zero_fpr() {
    let err = BurrParams::with_fp_rate(100, 0.0).expect_err("fpr=0 must error");
    let msg = format!("{err}");
    assert!(msg.contains("fpr"), "got: {msg}");
}

#[test]
fn burr_params_with_fp_rate_rejects_one_fpr() {
    let err = BurrParams::with_fp_rate(100, 1.0).expect_err("fpr=1 must error");
    let msg = format!("{err}");
    assert!(msg.contains("fpr"), "got: {msg}");
}

#[test]
fn burr_params_with_fp_rate_rejects_negative_fpr() {
    let err = BurrParams::with_fp_rate(100, -0.1).expect_err("negative fpr must error");
    let _ = format!("{err}");
}

#[test]
fn burr_params_with_fp_rate_rejects_too_tight_fpr() {
    // fpr <= 2^-64 → r > 64 → reject. Use 1e-25 (well past 2^-64).
    let err = BurrParams::with_fp_rate(100, 1.0e-25_f32).expect_err("too tight must error");
    let _ = format!("{err}");
}

#[test]
fn burr_params_with_bpk_rejects_n_zero() {
    let err = BurrParams::with_bpk(0, 10.0).expect_err("n=0 must error");
    let _ = format!("{err}");
}

#[test]
fn burr_params_with_bpk_rejects_below_one() {
    let err = BurrParams::with_bpk(100, 0.5).expect_err("bpk < 1 must error");
    let _ = format!("{err}");
}

#[test]
fn burr_params_with_bpk_rejects_above_64() {
    let err = BurrParams::with_bpk(100, 70.0).expect_err("bpk > 64 must error");
    let _ = format!("{err}");
}

#[test]
fn burr_params_with_seed_sets_seed_field() {
    let params = BurrParams::with_fp_rate(100, 0.01)
        .unwrap()
        .with_seed(0xDEAD_BEEF);
    assert_eq!(params.seed, 0xDEAD_BEEF);
}

#[test]
fn burr_builder_rejects_n_zero() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).unwrap();
    params.n = 0;
    let err = BurrBuilder::new(params).expect_err("builder must reject n=0");
    let msg = format!("{err}");
    assert!(msg.contains("n must be > 0"), "got: {msg}");
}

#[test]
fn burr_builder_rejects_zero_r() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).unwrap();
    params.r = 0;
    let err = BurrBuilder::new(params).expect_err("builder must reject r=0");
    let msg = format!("{err}");
    assert!(msg.contains("r must be in 1..=64"), "got: {msg}");
}

#[test]
fn burr_builder_rejects_zero_b() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).unwrap();
    params.b = 0;
    let err = BurrBuilder::new(params).expect_err("builder must reject b=0");
    let msg = format!("{err}");
    assert!(msg.contains("b must be > 0"), "got: {msg}");
}

#[test]
fn burr_builder_rejects_zero_max_layers() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).unwrap();
    params.max_layers = 0;
    let err = BurrBuilder::new(params).expect_err("builder must reject max_layers=0");
    let msg = format!("{err}");
    assert!(msg.contains("max_layers"), "got: {msg}");
}

#[test]
fn burr_layer_count_for_tiny_input_is_at_most_one() {
    // Tiny inputs settle in a single layer — the last-layer
    // enlargement absorbs the residual without bumping. (Empty input
    // is now rejected by the builder; see
    // burr_builder_rejects_empty_input_via_build_from_hashes.)
    let params = BurrParams::with_fp_rate(100, 0.01).unwrap();
    let builder = BurrBuilder::new(params).unwrap();
    let hashes: Vec<u64> = (0..4_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).unwrap();
    assert!(filter.layer_count() <= 1, "tiny input should fit one layer");
}

#[test]
fn burr_filter_debug_format_includes_layer_count() {
    let params = BurrParams::with_fp_rate(100, 0.01).unwrap();
    let builder = BurrBuilder::new(params).unwrap();
    let hashes: Vec<u64> = (0..100_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).unwrap();
    let debug = format!("{filter:?}");
    assert!(debug.contains("BurrFilter"), "got: {debug}");
    assert!(debug.contains("layer_count"), "got: {debug}");
}

#[test]
fn burr_filter_params_accessor() {
    let params = BurrParams::with_fp_rate(500, 0.01).unwrap();
    let builder = BurrBuilder::new(params).unwrap();
    let hashes: Vec<u64> = (0..500_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).unwrap();
    assert_eq!(filter.params().n, 500);
    assert_eq!(filter.params().r, params.r);
}

#[test]
fn burr_filter_contains_returns_false_for_definitely_absent() {
    // n=64 small set, probe with hashes that almost certainly map outside.
    // Just verify the absent path returns false sometimes (no false-negative
    // for inserted; some false-positive is expected for non-inserted).
    let n = 64_usize;
    let params = BurrParams::with_fp_rate(n, 0.001).unwrap();
    let builder = BurrBuilder::new(params).unwrap();
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).unwrap();
    let mut false_count = 0_u32;
    for i in 1000..2000_u64 {
        let h = crate::hash::hash64(&i.to_le_bytes());
        if !filter.contains_hash(h) {
            false_count += 1;
        }
    }
    assert!(
        false_count > 800,
        "expected most non-inserted keys to report absent, got false_count={false_count}"
    );
}

#[test]
fn contains_hash_from_bytes_round_trips_against_decoded() {
    // The single-pass parse+probe entry point used by FilterBlock must
    // produce the same answer as the decoded-then-probed reader for
    // every inserted hash.
    use super::contains_hash_from_bytes;
    use super::filter::BurrFilterReader;

    let n = 500_usize;
    let params = BurrParams::with_fp_rate(n, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let bytes = filter.to_wire_bytes();
    let reader = BurrFilterReader::new(&bytes).expect("decoder");

    for h in &hashes {
        let single = contains_hash_from_bytes(&bytes, *h).expect("ok");
        let decoded = reader.contains_hash(*h);
        assert_eq!(single, decoded, "single-pass and decoded disagree on {h}");
        assert!(single, "inserted hash {h} not present in single-pass probe");
    }

    // Also check the absent-hash path: a mismatch on negative answers
    // would still pass the loop above, so iterate a disjoint probe
    // corpus and assert exact equality on every probe (true OR false).
    for i in (n as u64)..(n as u64 + 2_000_u64) {
        let h = crate::hash::hash64(&i.to_le_bytes());
        let single = contains_hash_from_bytes(&bytes, h).expect("ok");
        let decoded = reader.contains_hash(h);
        assert_eq!(
            single, decoded,
            "single-pass and decoded disagree on absent hash {h}",
        );
    }
}

#[test]
fn contains_hash_from_bytes_rejects_short_buffer() {
    use super::contains_hash_from_bytes;
    let err = contains_hash_from_bytes(&[0_u8; 4], 42).expect_err("short buffer must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter")),
        "expected InvalidHeader(\"BurrFilter\"), got: {err:?}",
    );
}

#[test]
fn contains_hash_from_bytes_rejects_bad_magic() {
    use super::contains_hash_from_bytes;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    bytes[0] ^= 0xFF;
    let err = contains_hash_from_bytes(&bytes, 0).expect_err("bad magic must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter")),
        "expected InvalidHeader(\"BurrFilter\"), got: {err:?}",
    );
}

#[test]
fn contains_hash_from_bytes_rejects_bad_version() {
    use super::contains_hash_from_bytes;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    let version_offset = crate::file::MAGIC_BYTES.len() + 1;
    bytes[version_offset] = 0xFE;
    let err = contains_hash_from_bytes(&bytes, 0).expect_err("bad version must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter version")),
        "expected InvalidHeader(\"BurrFilter version\"), got: {err:?}",
    );
}

#[test]
fn contains_hash_from_bytes_rejects_bad_filter_type() {
    use super::contains_hash_from_bytes;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    let filter_type_offset = crate::file::MAGIC_BYTES.len();
    bytes[filter_type_offset] = 0xAB;
    let err = contains_hash_from_bytes(&bytes, 0).expect_err("bad filter_type must error");
    assert!(
        matches!(err, crate::Error::InvalidTag(("FilterType", 0xAB))),
        "expected InvalidTag((\"FilterType\", 0xAB)), got: {err:?}",
    );
}

#[test]
fn contains_hash_from_bytes_rejects_bad_params() {
    use super::contains_hash_from_bytes;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // Set num_layers = 0 → InvalidHeader("BurrFilter params").
    let num_layers_offset = crate::file::MAGIC_BYTES.len() + 5;
    bytes[num_layers_offset] = 0;
    let err = contains_hash_from_bytes(&bytes, 0).expect_err("num_layers=0 must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter params")),
        "expected InvalidHeader(\"BurrFilter params\"), got: {err:?}",
    );
}

#[test]
fn contains_hash_from_bytes_rejects_corrupted_layer_payload() {
    // Tampered num_blocks → checked-add validation in
    // contains_hash_from_bytes must reject the layer header before
    // reaching the slice.
    use super::contains_hash_from_bytes;
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    let layer_header_start = crate::file::MAGIC_BYTES.len() + 6 + 8;
    let num_blocks_offset = layer_header_start + 4;
    bytes[num_blocks_offset] = bytes[num_blocks_offset].wrapping_add(1);
    let err = contains_hash_from_bytes(&bytes, 0).expect_err("corrupted num_blocks must error");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter layer payload")),
        "expected InvalidHeader(\"BurrFilter layer payload\"), got: {err:?}",
    );
}

#[test]
fn contains_hash_from_bytes_returns_false_for_non_inserted() {
    // Smoke for the not-present branch — exercises the per-set-bit
    // loop's normal exit path (where acc != fingerprint). Also
    // cross-validates the single-pass entry point against the decoded
    // reader: `contains_hash_from_bytes` and
    // `BurrFilterReader::contains_hash` are separate implementations,
    // so a mismatch on the absent-path would silently pass an
    // absent-only sanity check.
    use super::contains_hash_from_bytes;
    use super::filter::BurrFilterReader;
    let n = 200_usize;
    let params = BurrParams::with_fp_rate(n, 0.001).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let bytes = filter.to_wire_bytes();
    let reader = BurrFilterReader::new(&bytes).expect("decoder");

    let mut absent_count = 0_u32;
    for i in 10_000..11_000_u64 {
        let h = crate::hash::hash64(&i.to_le_bytes());
        let single = contains_hash_from_bytes(&bytes, h).expect("ok");
        let decoded = reader.contains_hash(h);
        assert_eq!(
            single, decoded,
            "single-pass and decoded disagree on absent hash {h}",
        );
        if !single {
            absent_count += 1;
        }
    }
    assert!(
        absent_count > 950,
        "expected most non-inserted hashes to report absent, got absent_count={absent_count}",
    );
}

#[test]
fn burr_wire_rejects_corrupted_m_below_w() {
    // Corruption test for the Params::new gate added to decode: a
    // tampered `m` that drops below `w` (64) must be rejected at
    // decode time with InvalidHeader("BurrFilter layer params"),
    // NOT silently fail-close in the probe path later.
    use super::filter::BurrFilterReader;
    // Build a single-layer filter (n = 50 → one layer).
    let params = BurrParams::with_fp_rate(50, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&[i as u8]))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let mut bytes = filter.to_wire_bytes();
    // m is the first u32 of the first layer header (at HEADER_LEN).
    let layer_header_start = crate::file::MAGIC_BYTES.len() + 6 + 8;
    // Read original m to size the corrupted_z payload such that the
    // num_blocks/z_byte_len cross-checks still succeed (so the test
    // exercises specifically the Params::new gate, not the earlier
    // length checks).
    let m_corrupt: u32 = 32; // w == 64, so m=32 fails m >= w.
    bytes[layer_header_start..layer_header_start + 4].copy_from_slice(&m_corrupt.to_le_bytes());
    // Recompute the cross-check fields so the test reaches Params::new.
    // num_blocks = m.div_ceil(b); b defaults to 64 → num_blocks=1
    let num_blocks_corrupt: u32 = 1;
    bytes[layer_header_start + 4..layer_header_start + 8]
        .copy_from_slice(&num_blocks_corrupt.to_le_bytes());
    // z_byte_len = segments * r * 8, derived from the corrupted m rather
    // than restated, so the test keeps reaching Params::new if the packed
    // geometry ever changes instead of tripping the length check first.
    let z_byte_len_corrupt =
        u32::try_from(super::packed::z_byte_len(m_corrupt as usize, params.r).expect("fits usize"))
            .expect("fits u32");
    bytes[layer_header_start + 8..layer_header_start + 12]
        .copy_from_slice(&z_byte_len_corrupt.to_le_bytes());

    let err = BurrFilterReader::new(&bytes).expect_err("m < w must reject");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter layer params")),
        "expected InvalidHeader(\"BurrFilter layer params\"), got: {err:?}",
    );
    // The single probe takes the layer apart in place, by the same rules.
    let err = super::contains_hash_from_bytes(&bytes, 0).expect_err("m < w must reject");
    assert!(
        matches!(err, crate::Error::InvalidHeader("BurrFilter layer params")),
        "expected InvalidHeader(\"BurrFilter layer params\"), got: {err:?}",
    );
}

#[test]
fn burr_builder_rejects_empty_input_via_build_from_hashes() {
    let params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let err = builder
        .build_from_hashes(&[])
        .expect_err("empty hash input must error");
    let msg = format!("{err}");
    assert!(
        msg.contains("non-empty"),
        "expected non-empty mention: {msg}"
    );
}

#[test]
fn burr_builder_new_rejects_zero_n() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    params.n = 0;
    let err = BurrBuilder::new(params).expect_err("n=0 must reject");
    assert!(format!("{err}").contains("n must be > 0"));
}

#[test]
fn burr_builder_new_rejects_r_out_of_range() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    params.r = 0;
    let err = BurrBuilder::new(params).expect_err("r=0 must reject");
    assert!(format!("{err}").contains("r must be in 1..=64"));

    let mut params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    params.r = 65;
    let err = BurrBuilder::new(params).expect_err("r=65 must reject");
    assert!(format!("{err}").contains("r must be in 1..=64"));
}

#[test]
fn burr_builder_new_rejects_non_64_w() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    params.w = 32;
    let err = BurrBuilder::new(params).expect_err("w=32 must reject");
    assert!(format!("{err}").contains("w must be exactly 64"));
}

#[test]
fn burr_builder_new_rejects_zero_b() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    params.b = 0;
    let err = BurrBuilder::new(params).expect_err("b=0 must reject");
    assert!(format!("{err}").contains("b must be > 0"));
}

#[test]
fn burr_builder_new_rejects_b_below_w() {
    // b < w lets layer_m hand Ribbon an undersized m. Reviewer-flagged
    // invariant: the builder must reject hand-built params with b < w.
    let mut params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    params.b = 32; // < w (= 64)
    let err = BurrBuilder::new(params).expect_err("b<w must reject");
    let msg = format!("{err}");
    assert!(msg.contains("b must be >= w"), "got: {msg}");
}

#[test]
fn burr_builder_new_rejects_zero_max_layers() {
    let mut params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    params.max_layers = 0;
    let err = BurrBuilder::new(params).expect_err("max_layers=0 must reject");
    assert!(format!("{err}").contains("max_layers must be > 0"));
}

#[test]
fn burr_builder_debug_includes_params() {
    let params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let debug = format!("{builder:?}");
    assert!(debug.contains("BurrBuilder"), "got: {debug}");
    assert!(debug.contains("params"), "got: {debug}");
}

#[test]
fn burr_filter_debug_includes_layer_count() {
    let params = BurrParams::with_fp_rate(100, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..100_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let debug = format!("{filter:?}");
    assert!(debug.contains("BurrFilter"), "got: {debug}");
    assert!(debug.contains("layer_count"), "got: {debug}");
}

// ---- Retrieval ribbon (key -> r-bit locator) ----------------------------
//
// The retrieval ribbon reuses the membership BuRR solve but stores a
// caller-supplied locator as the RHS instead of a hash fingerprint, so a
// query recovers the exact locator for a key in the set. These tests pin
// the core viability claim of the O(1) point-read design: `coeff . solution
// = locator` round-trips for every inserted key, across single and multiple
// layers, with build-time rejection of malformed input.

/// Helper: r-bit params with an explicit fingerprint width (= locator
/// width). `with_bpk` maps the bits-per-key target directly to `r`.
fn retrieval_params(n: usize, r_bits: f32) -> BurrParams {
    BurrParams::with_bpk(n, r_bits).expect("valid retrieval params")
}

#[test]
fn retrieval_ribbon_recovers_exact_locator_for_present_keys() {
    // Each key i stores a distinct locator i (the realistic block_id|slot
    // case). Every inserted key must recover its exact locator.
    let n = 1_000_usize;
    let params = retrieval_params(n, 24.0); // 24-bit locator space (16M)
    assert_eq!(params.r, 24, "with_bpk(_, 24.0) must pin r = 24");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let locators: Vec<u64> = (0..n as u64).collect();

    let filter = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect("retrieval build");

    for (i, h) in hashes.iter().enumerate() {
        assert_eq!(
            filter.recover_value(*h),
            Some(locators[i]),
            "key {i} recovered the wrong locator",
        );
    }
}

#[test]
fn retrieval_ribbon_multi_layer_recovers_all_locators() {
    // A large key set forces keys to bump across multiple BuRR layers. The
    // locator must travel with its key through every bump, so recovery stays
    // exact regardless of which layer ends up holding the key.
    let n = 20_000_usize;
    let params = retrieval_params(n, 32.0); // 32-bit locator space
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    // Spread locators across the 32-bit space so a layer-mix-up would
    // surface as a wrong value, not an accidental match.
    let locators: Vec<u64> = (0..n as u64)
        .map(|i| i.wrapping_mul(2_654_435_761) & 0xFFFF_FFFF)
        .collect();

    let filter = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect("retrieval build");
    assert!(
        filter.layer_count() >= 2,
        "n={n} should bump across >=2 layers; got {}",
        filter.layer_count(),
    );

    for (i, h) in hashes.iter().enumerate() {
        assert_eq!(
            filter.recover_value(*h),
            Some(locators[i]),
            "key {i} recovered the wrong locator across layers",
        );
    }
}

#[test]
fn build_from_hashes_with_values_rejects_oversized_locator() {
    // r = 16 bits → max locator 2^16 - 1. A locator of 2^16 overflows and
    // would be silently truncated to 0; the build must reject it instead.
    let n = 8_usize;
    let params = retrieval_params(n, 16.0);
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let mut locators: Vec<u64> = vec![1; n];
    locators[3] = 1 << 16; // one bit past the 16-bit ceiling

    let err = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect_err("oversized locator must reject");
    assert!(
        format!("{err}").contains("locator does not fit in r bits"),
        "got: {err}",
    );
}

#[test]
fn build_from_hashes_with_values_rejects_length_mismatch() {
    let n = 8_usize;
    let params = retrieval_params(n, 16.0);
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let locators: Vec<u64> = vec![1; n - 1]; // one short

    let err = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect_err("length mismatch must reject");
    assert!(format!("{err}").contains("equal length"), "got: {err}");
}

#[test]
fn build_from_hashes_with_values_rejects_empty_input() {
    let params = retrieval_params(8, 16.0);
    let builder = BurrBuilder::new(params).expect("builder");
    let err = builder
        .build_from_hashes_with_values(&[], &[])
        .expect_err("empty input must reject");
    assert!(
        format!("{err}").contains("key set must be non-empty"),
        "got: {err}",
    );
}

#[test]
fn retrieval_ribbon_full_width_locator_round_trips() {
    // r = 64: the locator occupies the whole word, so the value mask is
    // u64::MAX. Exercises the `r == 64` branch of both the build-time bounds
    // check and the recovery mask.
    let n = 256_usize;
    let params = retrieval_params(n, 64.0);
    assert_eq!(params.r, 64);
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let locators: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_be_bytes())) // full 64-bit values
        .collect();

    let filter = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect("retrieval build");

    for (i, h) in hashes.iter().enumerate() {
        assert_eq!(
            filter.recover_value(*h),
            Some(locators[i]),
            "full-width key {i} recovered the wrong locator",
        );
    }
}

#[test]
fn retrieval_ribbon_wire_round_trips_recover_value() {
    // Serialize a retrieval ribbon and recover locators straight from the
    // wire bytes — the on-disk read path. Must match the in-memory query.
    use super::filter::recover_value_from_bytes;

    let n = 1_000_usize;
    let params = retrieval_params(n, 24.0);
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let locators: Vec<u64> = (0..n as u64).collect();

    let filter = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect("retrieval build");
    let bytes = filter.to_wire_bytes();

    for (i, h) in hashes.iter().enumerate() {
        assert_eq!(
            recover_value_from_bytes(&bytes, *h).expect("recover"),
            Some(locators[i]),
            "wire recover for key {i} disagrees with stored locator",
        );
        // Wire and in-memory recovery must agree exactly.
        assert_eq!(
            recover_value_from_bytes(&bytes, *h).expect("recover"),
            filter.recover_value(*h),
            "wire vs in-memory recovery diverged for key {i}",
        );
    }
}

#[test]
fn recover_value_from_bytes_rejects_membership_filter() {
    // A membership filter (tag 2) must not be recoverable as a retrieval
    // ribbon — the locate path would otherwise return fingerprint garbage as
    // a locator. The tag guard rejects it instead.
    use super::filter::recover_value_from_bytes;

    let params = BurrParams::with_fp_rate(64, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..64_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let filter = builder.build_from_hashes(&hashes).expect("build");
    let bytes = filter.to_wire_bytes();

    let err = recover_value_from_bytes(&bytes, hashes[0]).expect_err("membership tag must reject");
    assert!(
        matches!(err, crate::Error::InvalidTag(("FilterType", 2))),
        "expected InvalidTag(FilterType, 2), got: {err:?}",
    );
}

#[test]
fn contains_hash_from_bytes_rejects_retrieval_filter() {
    // Symmetric guard: a retrieval ribbon (tag 3) must not be probed for
    // membership — the stored locators are not fingerprints.
    use super::filter::contains_hash_from_bytes;

    let n = 64_usize;
    let params = retrieval_params(n, 16.0);
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let locators: Vec<u64> = (0..n as u64).collect();
    let filter = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect("retrieval build");
    let bytes = filter.to_wire_bytes();

    let err = contains_hash_from_bytes(&bytes, hashes[0]).expect_err("retrieval tag must reject");
    assert!(
        matches!(err, crate::Error::InvalidTag(("FilterType", 3))),
        "expected InvalidTag(FilterType, 3), got: {err:?}",
    );
}

#[test]
fn membership_wire_bytes_keep_filter_type_two() {
    // The membership wire payload is unchanged by the retrieval-tag work:
    // the filter_type byte at the MAGIC offset stays 2, so existing on-disk
    // filter blocks remain byte-identical (no format-version bump).
    let params = BurrParams::with_fp_rate(64, 0.01).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..64_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let bytes = builder
        .build_from_hashes(&hashes)
        .expect("build")
        .to_wire_bytes();
    assert_eq!(
        bytes[crate::file::MAGIC_BYTES.len()],
        2,
        "membership filter_type tag must stay 2",
    );
}

#[test]
fn retrieval_wire_bytes_use_filter_type_three() {
    // The retrieval payload is tagged 3 (a new tag in the same wire version),
    // so it is distinguishable from membership without a version bump.
    let n = 64_usize;
    let params = retrieval_params(n, 16.0);
    let builder = BurrBuilder::new(params).expect("builder");
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let locators: Vec<u64> = (0..n as u64).collect();
    let bytes = builder
        .build_from_hashes_with_values(&hashes, &locators)
        .expect("retrieval build")
        .to_wire_bytes();
    assert_eq!(
        bytes[crate::file::MAGIC_BYTES.len()],
        3,
        "retrieval filter_type tag must be 3",
    );
}

/// A key the ribbon solve cannot place is an ordinary outcome of an unlucky
/// band placement, and BuRR's answer to one is the next layer. Failing the
/// build instead turned a small, perfectly valid key set into a dead write:
/// the LSM writer surfaced it as an unrecoverable compaction.
/// Deterministic, well-spread hashes for a sizing fixture.
fn sizing_hashes(n: usize) -> Vec<u64> {
    (0..n as u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect()
}

#[test]
fn packed_layout_costs_about_r_bits_per_key() {
    // The whole point of the packed layout: the payload follows `r`, where
    // the row-major one cost 64 bits per row whatever `r` was — 74.5 bits per
    // key at any width. The bound is per key including the per-block
    // threshold bytes, the per-layer headers and the later layers' slots.
    for (n, r) in [
        (1_000_usize, 8_u8),
        (1_000, 10),
        (1_000, 16),
        (100_000, 8),
        (100_000, 10),
        (100_000, 16),
    ] {
        let params = BurrParams::with_bpk(n, f32::from(r)).expect("params");
        let builder = BurrBuilder::new(params).expect("builder");
        let filter = builder.build_from_hashes(&sizing_hashes(n)).expect("build");
        let len = filter.encoded_len();
        assert_eq!(len, filter.to_wire_bytes().len(), "encoded_len is exact");
        #[expect(
            clippy::cast_precision_loss,
            reason = "test code: a ratio over counts far below f64's exact range"
        )]
        let bits_per_key = (len * 8) as f64 / n as f64;
        println!("n={n} r={r} bytes={len} bits/key={bits_per_key:.2}");
        // Envelope, not a point: the slot inflation (~5%), the per-block
        // threshold byte and the later layers all scale with r, while the
        // per-layer headers do not — so a small filter carries visibly more
        // per key than a large one. Measured at the time of writing:
        //
        //   n = 1 000    r =  8 / 10 / 16  →  10.83 / 13.39 / 21.07
        //   n = 100 000  r =  8 / 10 / 16  →   9.47 / 11.80 / 18.79
        //
        // against a flat 74.5 for every one of them before the transpose.
        assert!(
            bits_per_key < f64::from(r).mul_add(1.25, 3.5),
            "n={n} r={r}: {bits_per_key:.2} bits/key — the payload must follow r, \
             not sit at the row-major 74.5",
        );
    }
}

#[test]
fn wire_round_trips_at_every_fingerprint_width_for_both_filter_kinds() {
    // The width is what the packed layout is parameterised by, so every one of
    // them is a distinct geometry: `r` column words per segment, a band read
    // that recombines two of them, and a payload length of segments * r * 8.
    // An off-by-one in any of that would show at some widths and not others —
    // r = 1, r = 64 and the widths where a segment's words cross a cache line
    // are all different cases — so the sweep is exhaustive rather than a
    // sample.
    use super::filter::BurrFilterReader;

    // Enough keys for several layers, few enough that 64 builds stay quick.
    let n = 600_usize;
    let members = sizing_hashes(n);
    // Disjoint from the members, to check the probe answers on both sides.
    let strangers: Vec<u64> = (n as u64..n as u64 + 600)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();

    for r in 1..=64_u8 {
        let params = BurrParams::with_bpk(n, f32::from(r)).expect("params");
        let builder = BurrBuilder::new(params).expect("builder");

        // Membership: every member must read present through the wire reader,
        // and the in-memory filter and the wire reader must agree on every
        // probe — the two walk different representations of the same matrix.
        let filter = builder.build_from_hashes(&members).expect("build");
        let bytes = filter.to_wire_bytes();
        assert_eq!(bytes.len(), filter.encoded_len(), "r={r}: encoded_len");
        let reader = BurrFilterReader::new(&bytes).expect("decode");
        for h in &members {
            assert!(reader.contains_hash(*h), "r={r}: member {h} read absent");
        }
        for h in &strangers {
            assert_eq!(
                reader.contains_hash(*h),
                filter.contains_hash(*h),
                "r={r}: wire and in-memory disagree on {h}",
            );
        }

        // Retrieval: the same geometry storing a caller value instead of a
        // fingerprint. It has no early-out, so it exercises the full column
        // read at this width, and every member must recover its exact value.
        let mask = if r == 64 { u64::MAX } else { (1u64 << r) - 1 };
        let locators: Vec<u64> = (0..n as u64)
            .map(|i| i.wrapping_mul(0x9E37) & mask)
            .collect();
        let retrieval = builder
            .build_from_hashes_with_values(&members, &locators)
            .expect("retrieval build");
        let bytes = retrieval.to_wire_bytes();
        for (h, want) in members.iter().zip(&locators) {
            assert_eq!(
                super::recover_value_from_bytes(&bytes, *h).expect("parse"),
                Some(*want),
                "r={r}: recovered the wrong locator",
            );
        }
        // A membership reader must refuse a retrieval payload by its tag, so
        // the two cannot be confused at this width either.
        assert!(
            BurrFilterReader::new(&bytes).is_err(),
            "r={r}: a membership reader accepted a retrieval payload",
        );
    }
}

#[test]
fn deduplicating_prefix_tokens_shrinks_the_filter_without_losing_a_member() {
    // What the full-filter writer feeds the builder when a prefix extractor is
    // configured: one token per key plus one per prefix, and neighbouring keys
    // share prefixes by construction. This measures what removing the repeats
    // is worth now that every token costs `r` bits rather than a slot only.
    //
    // 4 000 keys over 200 prefixes, which is the shape the extractor exists
    // for — many keys under each prefix.
    // 4 000 keys over 200 prefixes: twenty keys per prefix, which is the shape
    // the extractor exists for. Small on purpose — this asserts the RULE (no
    // member lost, the filter roughly halves), and the rule does not depend on
    // scale. The million-key figure lives in `benches/bloom.rs`, where paying
    // for a build that size is what the harness is for.
    let keys: Vec<Vec<u8>> = (0..4_000_u32)
        .map(|i| format!("p{:03}/k{:05}", i % 200, i).into_bytes())
        .collect();

    let mut raw: Vec<u64> = Vec::new();
    for k in &keys {
        raw.push(crate::hash::hash64(k));
        // The extractor's prefix: everything up to and including the slash.
        let cut = k.iter().position(|&b| b == b'/').expect("has a prefix") + 1;
        raw.push(crate::hash::hash64(&k[..cut]));
    }
    let mut deduped = raw.clone();
    deduped.sort_unstable();
    deduped.dedup();

    let build = |tokens: &[u64]| {
        let params = BurrParams::with_bpk(tokens.len(), 10.0).expect("params");
        let builder = BurrBuilder::new(params).expect("builder");
        builder.build_from_hashes(tokens).expect("build")
    };
    let before = build(&raw);
    let after = build(&deduped);

    println!(
        "tokens {} -> {}, filter {} -> {} bytes",
        raw.len(),
        deduped.len(),
        before.encoded_len(),
        after.encoded_len(),
    );

    // 4 000 keys + 200 distinct prefixes = 4 200 real tokens against 8 000
    // pushed, so the filter should come out close to half the size.
    assert_eq!(
        deduped.len(),
        4_200,
        "one token per key plus one per prefix"
    );
    assert!(
        after.encoded_len() * 100 < before.encoded_len() * 60,
        "dedup must cut the filter materially: {} vs {} bytes",
        after.encoded_len(),
        before.encoded_len(),
    );

    // The saving must not cost a member: every key and every prefix still
    // probes present. A dedup that dropped a distinct token would show up
    // here as a false negative, which is the one failure a filter may not have.
    for k in &keys {
        assert!(after.contains_hash(crate::hash::hash64(k)), "key {k:?}");
        let cut = k.iter().position(|&b| b == b'/').expect("has a prefix") + 1;
        assert!(
            after.contains_hash(crate::hash::hash64(&k[..cut])),
            "prefix of {k:?}",
        );
    }
}

#[test]
fn decoding_borrows_the_payload_instead_of_expanding_it() {
    // The packing has to hold in memory too, not only on disk. A decode that
    // materialised its own copy of the payload — worse, one row per word again
    // — would move the overhead from the file into the block cache and give
    // back most of the win, invisibly, because the file would still look small.
    //
    // Asserted structurally rather than by measuring an allocation: every
    // layer's payload must point INTO the caller's buffer, which is only true
    // of a borrow.
    let n = 5_000_usize;
    let params = BurrParams::with_bpk(n, 10.0).expect("params");
    let builder = BurrBuilder::new(params).expect("builder");
    let filter = builder.build_from_hashes(&sizing_hashes(n)).expect("build");
    let bytes = filter.to_wire_bytes();

    let decoded = super::wire::decode(&bytes).expect("decode");
    let buffer = bytes.as_ptr_range();
    let mut borrowed_bytes = 0_usize;
    for layer in &decoded.layers {
        let payload = layer.z_bytes.as_ptr_range();
        assert!(
            buffer.contains(&payload.start) && payload.end <= buffer.end,
            "a layer's payload was copied out of the wire buffer",
        );
        borrowed_bytes += layer.z_bytes.len();
        // Same for the thresholds.
        let thresholds = layer.thresholds.as_ptr_range();
        assert!(
            buffer.contains(&thresholds.start) && thresholds.end <= buffer.end,
            "a layer's thresholds were copied out of the wire buffer",
        );
    }
    // Sanity: the borrowed payload is the bulk of the file, so the assertion
    // above is not passing on an empty set of layers.
    assert!(
        borrowed_bytes * 10 > bytes.len() * 9,
        "expected the payload to dominate the file, got {borrowed_bytes} of {}",
        bytes.len(),
    );
}

#[test]
fn the_pre_build_estimate_lands_within_its_stated_tolerance() {
    // `estimated_filter_size` decides where a partition splits, so what
    // matters is that it tracks the built size across the range a partition
    // can hold. It cannot be exact — the later layers' slot counts follow the
    // bumped keys, which depend on the hashes — so the contract is a stated
    // tolerance, and this is what states it.
    use crate::table::filter::BloomConstructionPolicy;

    let mut worst = 0.0_f64;
    for n in [1_000_usize, 5_000, 20_000, 100_000] {
        for r in [8_u8, 10, 16] {
            let policy = BloomConstructionPolicy::BitsPerKey(f32::from(r));
            let params = BurrParams::with_bpk(n, f32::from(r)).expect("params");
            let builder = BurrBuilder::new(params).expect("builder");
            let filter = builder.build_from_hashes(&sizing_hashes(n)).expect("build");

            let actual = filter.encoded_len();
            let estimate = policy.estimated_filter_size(n);
            #[expect(
                clippy::cast_precision_loss,
                reason = "test code: a ratio over counts far below f64's exact range"
            )]
            let error = (estimate as f64 - actual as f64) / actual as f64;
            println!(
                "n={n} r={r} actual={actual} estimate={estimate} error={:+.1}%",
                error * 100.0
            );
            worst = worst.max(error.abs());
        }
    }
    assert!(
        worst < 0.10,
        "worst estimate error {:.1}% exceeds the 10% tolerance the doc states",
        worst * 100.0,
    );
}

/// The writers count a filter not yet built by a bound from above, so the
/// table they rotate on is not larger than they counted. The bumped keys'
/// layers vary with the hashes, and a small filter can reach the last layer's
/// floor of four blocks, so the bound takes both over the predictor.
#[test]
fn every_built_filter_stays_within_the_size_bound() {
    use crate::table::filter::BloomConstructionPolicy;

    for n in (1..=300_usize).chain([500, 1_000, 2_000, 5_000, 20_000, 100_000]) {
        for r in [1_u8, 10, 32] {
            let policy = BloomConstructionPolicy::BitsPerKey(f32::from(r));
            let bound = policy.filter_size_bound(n);
            // Several hash sets: how many keys a layer bumps varies with them.
            for set in 0..8_u64 {
                let hashes: Vec<u64> = (0..n as u64)
                    .map(|i| crate::hash::hash64(&(i ^ (set << 40)).to_le_bytes()))
                    .collect();
                let params = BurrParams::with_bpk(n, f32::from(r)).expect("params");
                let builder = BurrBuilder::new(params).expect("builder");
                let filter = builder.build_from_hashes(&hashes).expect("build");
                let actual = filter.encoded_len();
                assert!(
                    actual <= bound,
                    "n={n} r={r} set={set}: built {actual} over the bound {bound}",
                );
            }
        }
    }
}

#[test]
fn a_hundred_thousand_keys_cost_about_r_bits_each_and_the_estimate_tracks_them() {
    measure_size_at(
        100_000,
        &[(8_u8, 9.0..10.0), (10, 11.0..12.5), (16, 17.5..19.5)],
    );
}

/// The same measurement at the scale a deployment runs at. `#[ignore]`d
/// because three million-key builds cost seconds, which does not belong in
/// every CI run — the rule the fast test asserts does not depend on scale,
/// and what a million keys adds is the ASYMPTOTE: at a hundred thousand the
/// per-layer headers and the last-layer floor are still visible per key.
///
/// ```text
/// cargo nextest run --lib --all-features --no-capture \
///   --run-ignored=ignored-only -E 'test(million_key_filter_sizes)'
/// ```
#[test]
#[ignore = "heavy: three million-key BuRR builds; run manually when re-measuring"]
fn million_key_filter_sizes() {
    // r = 7 is the width that lands near the ~1% false-positive rate the
    // industry baselines quote their bits-per-key at, so it is the one point
    // where our figure is directly comparable to theirs.
    measure_size_at(
        1_000_000,
        &[
            (7_u8, 7.5..9.0),
            (8, 8.5..10.0),
            (10, 10.5..12.5),
            (16, 17.0..19.5),
        ],
    );
}

/// Builds a filter of `n` keys at each width, reports its size, its bits per
/// key and the pre-build estimate's error, and asserts each against its band.
fn measure_size_at(n: usize, widths: &[(u8, core::ops::Range<f64>)]) {
    // Every one of these used to be 74.49 bits per key, whatever `r` was.
    // That is the defect: the figure named a false-positive target and said
    // nothing about memory.
    let members = sizing_hashes(n);

    for (r, want) in widths.iter().map(|(r, w)| (*r, w.clone())) {
        let policy = crate::table::filter::BloomConstructionPolicy::BitsPerKey(f32::from(r));
        let params = BurrParams::with_bpk(n, f32::from(r)).expect("params");
        let builder = BurrBuilder::new(params).expect("builder");
        let filter = builder.build_from_hashes(&members).expect("build");

        let len = filter.encoded_len();
        assert_eq!(len, filter.to_wire_bytes().len(), "r={r}: encoded_len");

        #[expect(
            clippy::cast_precision_loss,
            reason = "test code: ratios over counts far below f64's exact range"
        )]
        let (bits_per_key, estimate_error) = {
            let estimate = policy.estimated_filter_size(n);
            (
                (len * 8) as f64 / n as f64,
                (estimate as f64 - len as f64) / len as f64,
            )
        };
        // The realised false-positive rate, measured rather than assumed to
        // be 2^-r: the threshold scheme bumps keys between layers, and the
        // rate is what makes a cross-engine comparison meaningful — bits per
        // key only means something next to the FPR it buys.
        let probes = (n / 5).max(10_000);
        let mut hits = 0_usize;
        for i in 0..probes as u64 {
            if filter.contains_hash(crate::hash::hash64(&(u64::MAX - i).to_le_bytes())) {
                hits += 1;
            }
        }
        #[expect(
            clippy::cast_precision_loss,
            reason = "test code: a ratio over counts far below f64's exact range"
        )]
        let fpr = hits as f64 / probes as f64;
        println!(
            "n={n} r={r} bytes={len} bits/key={bits_per_key:.2} fpr={:.4}% \
             (2^-r = {:.4}%) estimate error={:+.1}%",
            fpr * 100.0,
            100.0 / f64::from(1_u32 << r.min(31)),
            estimate_error * 100.0,
        );
        assert!(
            fpr < 4.0 / f64::from(1_u32 << r.min(31)),
            "r={r}: realised FPR {fpr} is far above the 2^-r the width promises",
        );

        assert!(
            want.contains(&bits_per_key),
            "r={r}: {bits_per_key:.2} bits/key is outside {want:?} — the payload \
             must follow r, and it used to sit at 74.49 for every width",
        );
        // The same tolerance the estimate documents, asserted at the scale
        // where a filter partition decision actually matters.
        assert!(
            estimate_error.abs() < 0.10,
            "r={r}: the pre-build estimate is {:+.1}% off the built size",
            estimate_error * 100.0,
        );
    }
}

#[test]
fn burr_builds_every_small_key_set_by_bumping_unplaceable_keys() {
    for n in 1..=256_usize {
        let params = BurrParams::with_fp_rate(n, 0.01).expect("valid params");
        let builder = BurrBuilder::new(params).expect("builder");
        // Distinct, well-spread hashes, deterministic across runs.
        let hashes: Vec<u64> = (0..n as u64)
            .map(|i| crate::hash::hash64(&(i.wrapping_mul(0x9E37_79B9_7F4A_7C15)).to_le_bytes()))
            .collect();
        let filter = builder
            .build_from_hashes(&hashes)
            .unwrap_or_else(|e| panic!("n={n} must build, got {e:?}"));
        for (at, hash) in hashes.iter().enumerate() {
            assert!(
                filter.contains_hash(*hash),
                "n={n}: key {at} must be a member (a bumped key may not be lost)",
            );
        }
    }
}

/// The solver allocates its rows by slot, and a layer takes more slots than
/// keys: 5% more, rounded up to whole blocks, one block at least. The build
/// peak counts the first layer's slots, however few the keys.
#[test]
fn the_build_peak_counts_the_solver_rows_by_slot() {
    for n in [1_usize, 20, 1_000, 100_000] {
        let slots = BurrParams::with_bpk(n, 10.0).unwrap().layer_m(n);
        let rows = slots * super::builder::SOLVE_PER_SLOT;
        for retrieval in [false, true] {
            let peak = super::builder::build_peak_bytes(n, retrieval);
            assert!(
                peak >= rows,
                "n={n}: peak {peak} below {rows} of solver rows"
            );
        }
    }
}

/// A build writes the same bytes for the same keys, release after release: a
/// table's filter is probed by whatever binary reads it, so how a filter is
/// built may change only where the bytes it writes do not. Pinned as digests
/// of the wire bytes of membership filters over several key counts and widths
/// and of retrieval filters, the locator's kind.
#[test]
fn the_bytes_a_build_writes_are_pinned() {
    let wire_digest = |filter: &super::BurrFilter| crate::hash::hash64(&filter.to_wire_bytes());
    let mut digests = Vec::new();
    for n in [1_u64, 64, 1_000, 20_000, 100_000] {
        let hashes: Vec<u64> = (0..n)
            .map(|i| crate::hash::hash64(&i.to_le_bytes()))
            .collect();
        for bpk in [7.0_f32, 10.0, 16.0] {
            let n = usize::try_from(n).expect("count");
            let builder =
                BurrBuilder::new(BurrParams::with_bpk(n, bpk).expect("params")).expect("builder");
            digests.push(wire_digest(
                &builder.build_from_hashes(&hashes).expect("build"),
            ));
        }
        if n >= 1_000 {
            let locators: Vec<u64> = (0..n).map(|i| i % 4_096).collect();
            let n = usize::try_from(n).expect("count");
            let builder =
                BurrBuilder::new(BurrParams::with_bpk(n, 12.0).expect("params")).expect("builder");
            digests.push(wire_digest(
                &builder
                    .build_from_hashes_with_values(&hashes, &locators)
                    .expect("build"),
            ));
        }
    }
    let pinned: [u64; 18] = [
        3_815_365_290_552_776_906,
        1_748_072_749_614_488_322,
        13_563_137_826_912_793_407,
        10_804_503_757_738_443_961,
        676_782_044_860_804_475,
        6_163_384_207_249_086_646,
        10_389_659_486_369_428_261,
        11_785_463_675_829_336_572,
        17_106_519_233_318_779_968,
        17_423_665_052_658_219_032,
        10_058_191_845_073_751_368,
        12_103_193_016_267_314_475,
        17_770_330_224_679_762_784,
        8_595_782_885_569_151_629,
        8_036_833_325_504_223_231,
        9_042_872_693_352_849_324,
        154_090_443_446_321_825,
        3_493_293_976_891_526_240,
    ];
    assert_eq!(digests, pinned, "the wire bytes of a build changed");
}

/// Probes of a filter parsed once answer as the single probes do, for keys of
/// the first layer, for those it bumped to a later one, and for absent ones.
#[test]
fn wire_probes_of_many_hashes_answer_as_single_probes() {
    use super::wire::{BURR_FILTER_TYPE_BYTE, BURR_RETRIEVAL_TYPE_BYTE, WireProbes};
    use super::{contains_hash_from_bytes, recover_value_from_bytes};

    let hash = |i: u64| crate::hash::hash64(&i.to_le_bytes());
    let present: Vec<u64> = (0..5_000).map(hash).collect();
    let probed: Vec<u64> = (0..10_000).map(hash).collect();

    let params = BurrParams::with_fp_rate(present.len(), 0.01).expect("params");
    let filter = BurrBuilder::new(params)
        .expect("builder")
        .build_from_hashes(&present)
        .expect("build");
    assert!(filter.layer_count() > 1, "some keys are bumped");
    let bytes = filter.to_wire_bytes();
    let probes = WireProbes::<BURR_FILTER_TYPE_BYTE>::parse(&bytes).expect("a filter");
    let aimed: Vec<_> = probed.iter().map(|&hash| probes.aim(hash)).collect();
    for (&hash, aimed) in probed.iter().zip(&aimed) {
        assert_eq!(
            probes.contains(aimed).expect("sound"),
            contains_hash_from_bytes(&bytes, hash).expect("sound"),
        );
    }

    let values: Vec<u64> = (0..5_000).collect();
    let locator = BurrBuilder::new(retrieval_params(present.len(), 24.0))
        .expect("builder")
        .build_from_hashes_with_values(&present, &values)
        .expect("build");
    assert!(locator.layer_count() > 1, "some keys are bumped");
    let bytes = locator.to_wire_bytes();
    let probes = WireProbes::<BURR_RETRIEVAL_TYPE_BYTE>::parse(&bytes).expect("a locator");
    let aimed: Vec<_> = probed.iter().map(|&hash| probes.aim(hash)).collect();
    for (&hash, aimed) in probed.iter().zip(&aimed) {
        assert_eq!(
            probes.recover(aimed).expect("sound"),
            recover_value_from_bytes(&bytes, hash).expect("sound"),
        );
    }
}

/// A payload of the other kind, and one cut short, are refused when parsed.
#[test]
fn wire_probes_of_a_wrong_or_short_payload_are_refused() {
    use super::wire::{BURR_FILTER_TYPE_BYTE, BURR_RETRIEVAL_TYPE_BYTE, WireProbes};

    let hashes: Vec<u64> = (0..50_u64)
        .map(|i| crate::hash::hash64(&i.to_le_bytes()))
        .collect();
    let params = BurrParams::with_fp_rate(hashes.len(), 0.01).expect("params");
    let bytes = BurrBuilder::new(params)
        .expect("builder")
        .build_from_hashes(&hashes)
        .expect("build")
        .to_wire_bytes();
    assert!(matches!(
        WireProbes::<BURR_RETRIEVAL_TYPE_BYTE>::parse(&bytes),
        Err(crate::Error::InvalidTag((
            "FilterType",
            BURR_FILTER_TYPE_BYTE
        )))
    ));
    assert!(matches!(
        WireProbes::<BURR_FILTER_TYPE_BYTE>::parse(&bytes[..super::wire::HEADER_LEN]),
        Err(crate::Error::InvalidHeader("BurrFilter layer header"))
    ));
}
