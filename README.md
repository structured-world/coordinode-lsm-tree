# coordinode-lsm-tree

[![CI](https://github.com/structured-world/coordinode-lsm-tree/actions/workflows/coordinode-ci.yml/badge.svg)](https://github.com/structured-world/coordinode-lsm-tree/actions/workflows/coordinode-ci.yml)
[![codecov](https://codecov.io/gh/structured-world/coordinode-lsm-tree/graph/badge.svg)](https://codecov.io/gh/structured-world/coordinode-lsm-tree)
[![Benchmarks](https://img.shields.io/badge/benchmarks-dashboard-orange)](https://structured-world.github.io/coordinode-lsm-tree/dev/bench/)
[![Crates.io](https://img.shields.io/crates/v/coordinode-lsm-tree?color=blue)](https://crates.io/crates/coordinode-lsm-tree)
[![docs.rs](https://img.shields.io/docsrs/coordinode-lsm-tree?color=green)](https://docs.rs/coordinode-lsm-tree)
[![dependency status](https://deps.rs/repo/github/structured-world/coordinode-lsm-tree/status.svg)](https://deps.rs/repo/github/structured-world/coordinode-lsm-tree)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](#license)

Embedded LSM-tree storage engine in **pure stable Rust**: no C or C++ dependency, no build toolchain beyond cargo, and `no_std`-capable down to bare metal. Point reads, prefix and range scans, MVCC snapshots, compaction and a block cache, plus what its peers leave to you: encryption at rest, per-block ECC that repairs bit-rot on read, columnar blocks, change-data-capture that survives compaction, and compaction that still completes on a near-full disk (opt-in, Linux).

No write-ahead log: durability is the caller's responsibility. Built for [CoordiNode](https://github.com/structured-world/coordinode); usable standalone.

## Quick start

```sh
cargo add coordinode-lsm-tree
```

```rust
use lsm_tree::{AbstractTree, Config, SeqNo, SequenceNumberCounter};

let seqno = SequenceNumberCounter::default();

// Point the engine at a directory on disk. Two counters: one hands out write
// sequence numbers, the other tracks the persisted watermark. The default build
// adds no compression or encryption (see the feature-flag table below to opt in).
let tree = Config::new("my_db", seqno.clone(), SequenceNumberCounter::default()).open()?;

tree.insert("key", "value", seqno.next());

// Read at the latest visible snapshot. MVCC: pass any past SeqNo to read as-of.
let value = tree.get("key", SeqNo::MAX)?;
assert_eq!(value.as_deref(), Some(b"value".as_ref()));

// No write-ahead log by design: call flush when you need durability (or layer
// your own WAL, see docs/external-wal.md).
tree.flush_active_memtable(0)?;
```

## Features

### Read path

- Point reads via `get` / `multi_get`. A `multi_get` first answers from each level the keys whose blocks or rows the cache holds, as `get` does, without queuing anything. On a level of one run, a key whose data block the table's locator names goes straight to the read of that block. For the other keys it reads the level stage by stage across all its tables: the filter blocks every table needs in one batch, then their index blocks, then their data blocks, and a table moves on to its next stage as soon as its blocks are back. Reads that lie next to each other in a file, blocks and separated values alike, go to the system as one request. The filter and index bytes it holds at once, counted decoded once read, are bounded by `Config::multi_get_metadata_budget` (8 MiB by default), independent of the block cache; compressed index blocks can carry it past the budget by what they grow when decoded. The answer comes from the blocks read, so a cache eviction mid-query re-reads nothing. A columnar table is staged too and its data blocks are reconstructed through its own load path; a Page-ECC table, and a table whose staged read fails, are planned through the serial path instead, which loads their blocks through the cache.
- Resumable multi-gets (`start_multi_get`, module `resumable`): the read hands its caller the block reads it needs (file, offset, a buffer the caller owns until it hands it back) and the jobs it cannot express as one block read (opening a file, a Page-ECC or columnar block load, a merge, a blob value), and is resumed with their results, so many reads can be in flight per thread without one blocked thread each. It answers what `multi_get` answers, holds the version it started on while suspended, and both the read and its jobs are `Send + 'static`; dropping a suspended read waits for nothing and frees no buffer a device may still write.
- `PinnableSlice` for zero-copy reads.
- `BurrFilter` AMQ filter (Bumped Ribbon Retrieval, Walzer & Dillinger 2022): ~1% memory overhead vs the information-theoretic minimum: ~30% smaller filter blocks than a same-FPR Bloom filter, or ~10× tighter FPR at the same memory budget. Used for both per-key and per-prefix membership checks.
- Forward and reverse range / prefix iteration.
- Limits an operator sets, each changed while the trees are open: `Config::read_threads`, the most threads one read runs on (4 by default, 1 for reads that start none), and `set_read_buffer_size`, the memory the process keeps between reads for the values of batches and for separated ones, each of 4 KiB or more (16 MiB by default, 0 for none).
- Block cache with size cap.
- File-descriptor cache to bound `fopen` syscalls.

### Write path

- `WriteBatch` with seqno-grouped batch writes: caller-controlled atomic visibility.
- `Config::write_buffer_size`: the most memory writes not flushed yet are to take, past which `write_backpressure` tells the writer to stop until a flush; `Config::write_buffer_budget` holds several trees to it together. Threads of compactions are `Config::compaction_threads`.
- Single deletion tombstones (`remove_weak`).
- Range tombstones (`delete_range` / `delete_prefix`).
- Optional caller-defined **key domains** (`Config::key_domains`), such as retention epochs of time-bucketed keys: flush, ingest and compaction never put rows of two domains in one table or values of two in one blob file, so once a range tombstone expiring a domain is flushed and below the compaction watermark, the next compaction over the domain's tables removes them whole instead of rewriting the survivors that would share them; see [docs/key-domains.md](docs/key-domains.md).
- Merge operators for commutative LSM operations.
- Bulk ingestion of sorted data straight into tables, added on top of the tree's content (`AnyTree::ingestion`) or replacing it whole in one install (`AnyTree::replacing_ingestion`): a reader sees the earlier content or the ingested one, never neither, and the replacing rows sit at seqno 0, below every later write, so a write at an old seqno applied after the replace still reads over them, and a repair of a lost manifest keeps them and nothing the replace dropped, once the mark its install leaves is durable. `finish_verified` reads the replacing files back before the install and keeps the earlier content if one is damaged; see [docs/manifest-recovery.md](docs/manifest-recovery.md) for the limits.
- Optional key-value separation (BlobTree) for large-value workloads with automatic garbage collection. Blob files hold values by size: values below the block size (`KvSeparationOptions::block_size`, 8 KiB by default) share a compressed block, or, in a file that compresses nothing and in a zstd file with a dictionary of its own (`KvSeparationOptions::file_dictionary`, 64 KiB by default, built from the file's first values), are records of a packed block, each compressed alone and read alone; larger ones get a frame of their own, and values above the chunk size (`KvSeparationOptions::chunk_size`, 256 KiB) are split into chunks, so `BlobTree::get_range` reads a byte range of a large value from the chunks it covers alone; the chunks of a large value compress in parallel on the compaction workers. Under a zstd dictionary, `KvSeparationOptions::dictionary_classes` names the classes the dictionary compresses; the others are compressed at its level without it. A frame compression would not shrink is stored as it is. Garbage collection copies a frame as it is stored, without compressing it again: a value's own frames always, a block while its dead share stays below the staleness threshold, and the live values of a block below it into new blocks. Scans read their separated values ahead: where the upcoming values are neighbours in the blob file, which is the usual shape after a flush, their reads merge into one instead of one small read per value. Storage statistics report how many blob files each table, level and the tree reference, and how deeply their key spans interleave; an opt-in compaction trigger rewrites deeply interleaved files in key order within a bounded I/O budget. Values read from blob files stay out of the shared cache by default (a block of small values a point read decodes is cached, as a data block is; a packed record read alone is cached once a shard of the cache has filled), so large values read mostly once do not evict the index, filter and data blocks of every tree sharing it; a scan reads them ahead into its own buffer instead. `Config::blob_cache_fill` caches them, and changes on a live tree.

### Compaction

- Leveled, size-tiered, dynamic-leveled, and FIFO strategies.
- Intra-L0 compaction for overlapping runs.
- Major compaction (full force flush + merge).
- Optional compaction filters for custom logic during compactions.
- Merge-aware compaction resolves operands lazily.
- Compaction copies a compressed data block into its output as stored when the merge leaves every row of it as read, instead of decompressing and compressing it again; the copy is decided by what the merge emits, not by metadata. An input whose blocks keep coming out changed stops being watched for a while, so a merge that rewrites everything pays almost nothing for it. `Metrics::compaction_blocks_carried` counts the blocks copied.
- Optional **tight-space compaction**: a merge that cannot fit the usual transient headroom is rewritten one key-range slice at a time, reclaiming each consumed input in place by punching holes, so it completes on a disk far smaller than the data it rewrites — where the space-admission gate would otherwise skip the merge and leave the disk full. Opt-in, Linux filesystems with `fallocate(PUNCH_HOLE)`; see [docs/tight-space-compaction.md](docs/tight-space-compaction.md).
- Optional **salvage on compaction** (`Config::salvage_on_compaction`): a compaction that meets a damaged block or blob value keeps every row it can read and records the rest as lost, instead of failing. A read of a lost key fails with `Error::Damaged`, never with an older version or "not found"; `AbstractTree::damaged_ranges` lists what was lost, and a range is filled again on the open tree. The damaged file is removed, so an intact copy can no longer be put back: off by default; see [docs/data-integrity.md](docs/data-integrity.md#compacting-over-damage).

### Storage & encoding

- Block-based tables with optional compression (none / LZ4 / Zstd) and prefix truncation.
- Per-table data block size policy, and compression policies for data blocks, index blocks and blob files that change on a live tree (`update_runtime_config`): every file records its own codec, so new writes and compaction take up the current one while existing files read as before.
- Optional **zstd dictionary compression**, trained per-table or per-column for small (4-64 KiB) blocks and blob files.
- Optional **columnar PAX block layout** (`columnar` feature): per-row-group column-major storage of key / seqno / value-type / value sub-columns, for column-projection pushdown, vectorized predicate scans, per-column dictionaries, and positional delete-bitmap MVCC.
- Optional **block-level encryption at rest**: AES-256-GCM, key supplied by caller.
- Optional **per-block error-correcting parity** (`page_ecc` feature): Reed-Solomon shards or per-word SEC-DED after each block, with on-read self-healing, three-state verification, and a patrol scrub for latent bit-rot.
- Optional per-table block hash indexes for faster point lookups [[3]](#footnotes).
- Optional partitioned block index & filters for better cache efficiency [[1]](#footnotes).
- Per-level filter/index block pinning configuration.

### Concurrency & API

- Thread-safe `BTreeMap`-like API.
- `SequenceNumberGenerator` trait: pluggable seqno source.
- Custom `UserComparator` for non-lexicographic ordering.
- MVCC: snapshot reads at a chosen `SeqNo`.
- Lifecycle: `close` gives up a tree handle and returns a `TreeClose` signal that fires (`on_closed`, `wait`) once nothing of the tree touches its directory any more: other handles, iterators, snapshots and pins have dropped, and the background file pool and deleter have finished. The directory lock, unless `Config::with_directory_lock(false)` turned it off, is held until then and released just before the signal fires, so an open of the same folder before that fails with `Error::Locked`; removing or reopening the directory is safe once the signal fires. A `WeakTree` (`downgrade`) lets a monitor or a queued request refer to a tree without keeping it open, and stops handing it out once it is being closed.
- Point-in-time recovery snapshots via `Tree::create_checkpoint`: hard-link
  every live SST + blob file into a fresh directory in O(1) per file, zero
  extra disk until the source files compact away. Compaction continues
  during the checkpoint (deletions are deferred), and the resulting
  directory opens as an independent tree.
- Restore of a single damaged or missing table or blob file from an intact copy,
  such as a checkpoint's: `AbstractTree::restore_file` on the open tree, with
  reads running, and `Config::unreadable_files` with `Config::restore_file` for
  a file that keeps the tree from opening. The copy has to match the digest the
  tree records, so nothing written since is touched, and the cost is that of
  the one file. See [docs/data-integrity.md](docs/data-integrity.md#putting-one-file-back).

### Introspection

- Storage footprint and entry shape (`storage_stats`): used / capacity / available bytes, item & table counts, average on-disk entry size, reclaimable-bytes estimate, and a coarse storage status.
- Per-level and per-segment size / entry / access stats (`level_segment_stats`) for tiering and placement decisions.
- Approximate range size (`approximate_range_stats`) and cardinality + selectivity (`approximate_range_cardinality`) for query planning, estimated from block-index offsets and per-block zone maps without reading data blocks.
- Compaction-debt estimate (`compaction_debt`): pending-compaction bytes above each level's target, a scheduler / tiering signal.
- Host-write ledger (`fs::CountingFs`, no feature needed): every byte, write call, sync, creation, rename and removal the trees on a medium hand their filesystem, charged to what it was written for (flush, ingestion and compaction tables and blob files, the manifest, other metadata, repair, checkpoints), with the bytes each install kept, in one counter set per physical medium shared by its trees and level routes, for a write budget or a flash wear estimate. A tree on a plain backend pays nothing for it; the payload a tree took in is a `metrics` figure. See [docs/write-ledger.md](docs/write-ledger.md).
- Write budget per medium (`write_budget::WriteBudget`, no feature needed): a byte allowance per period of wall time, capped at a burst, charged with everything the medium's ledger counts. Compaction reserves its output from it before it runs and waits without credit; it overruns only as a counted override when the tree reaches a stop threshold, a full volume needs the merge that reclaims room, or the caller forces it. The budget reports when waiting work gets credit and when the writes it cannot hold back alone exceed the allowance. Checkpoint and resume carry it across restarts without a free refill. See [docs/write-budget.md](docs/write-budget.md).

### Internals

- 100% stable Rust: the supported compiler is the current stable release.
- `no_std` + `alloc` support: the core engine (read / write / compaction / recovery over the injected `Fs`) compiles without `std`; std-only conveniences (threaded fan-out, system clock, the std filesystem backend) stay behind the `std` feature.
- No C or C++ dependency: zstd via [`structured-zstd`](https://github.com/structured-world/structured-zstd) (pure-Rust), LZ4 via `lz4_flex`, AES via `aes-gcm`. Nothing to build with `cc`, nothing to bind with `bindgen`.
- Pluggable `Fs` trait: back the engine on the standard filesystem, on `io_uring`, on an in-memory `MemFs`, or on a custom implementation. A backend that can take reads while others are in flight provides a `ReadQueue`, as `io_uring` does; every other backend gets one that batches through its batched read. A queue that wakes a `ReadWake` as its reads come back lets a level spread over several backends move on with whichever answers first.
- Pluggable `CompressionProvider` for third-party codecs.

## Comparison

A factual capability matrix, not a benchmark: pick by the capabilities your
workload needs; for throughput / latency see [Benchmarks](#benchmarks).

| | coordinode-lsm-tree | RocksDB | sled | redb |
|---|---|---|---|---|
| Implementation | pure Rust | C++ (FFI bindings) | pure Rust | pure Rust |
| Data structure | LSM-tree | LSM-tree | log-structured | B+tree (copy-on-write) |
| MVCC snapshot reads | ✅ (read at any `SeqNo`) | ✅ (snapshots) | ✅ (transactions) | ✅ (read transactions) |
| `no_std` + `alloc` | ✅ | no | no | no |
| Encryption at rest | ✅ built-in (AES-256-GCM) | wrapper / plugin | no | no |
| Per-block ECC + self-heal | ✅ | no | no | no |
| Columnar (PAX) blocks | ✅ | no | no | no |
| CDC surviving compaction | ✅ (data-block grain) | WAL tail only | no | no |
| Compaction on a near-full disk | ✅ opt-in (slice-wise hole-punch reclaim, Linux) | no (needs full headroom) | no | n/a (no compaction) |
| Built-in durability / WAL | external (caller-owned) | ✅ | ✅ | ✅ |
| Pluggable FS / `io_uring` | ✅ | no | no | no |

RocksDB is the closest peer in data model and feature breadth, but it is a C++
library reached over FFI; this engine targets the same LSM capabilities in pure
Rust: no C or C++ dependency, no build toolchain, `no_std`-capable. sled and redb
are pure-Rust but different shapes: sled is log-structured and pre-1.0; redb is a
read-optimised B+tree. [Fjall](https://github.com/fjall-rs/fjall) is a
higher-level key-value store built on `fjall-rs/lsm-tree`, the engine this crate
was forked from, so Fjall and this crate are siblings over a shared ancestor
(see [Credits](#credits)).

## When to use

Reach for this engine when you want:

- a **write-optimised** embedded store (LSM beats a B+tree on write-heavy and
  ingest workloads);
- **pure Rust, no C or C++ dependency** (cross-compilation, `no_std` targets,
  reproducible builds, no third-party C inside the trust boundary);
- **integrity / compliance** built in: checksums end to end, optional encryption
  at rest and per-block ECC with on-read self-healing;
- **change-data-capture** that survives compaction (`scan_since_seqno`);
- to **own durability** yourself (supply your own WAL, or accept flush-on-demand).

Look elsewhere when you need:

- **millisecond tailing** of in-flight, not-yet-flushed writes: there is no
  built-in WAL (pair with [docs/external-wal.md](docs/external-wal.md), or use a
  WAL-backed engine);
- a **read-mostly tiny dataset** where a B+tree (redb / LMDB) has lower read
  amplification;
- a **batteries-included database server** with a query language: this is a
  storage engine, not a database.

## Incremental scan / CDC

`Tree::scan_since_seqno(target)` streams every change committed at or after a
sequence number as `ScanSinceEvent`s (`Insert`, `MergeOperand`,
`PointTombstone`, `RangeTombstone`), in increasing seqno order. It is a
change-data-capture primitive: a downstream consumer (replica, Kafka connector,
Debezium-style pipeline) replays the events in order to reconstruct the source's
history. Superseded versions are preserved (no MVCC collapse) and tombstones are
exposed, so deletes replay faithfully.

With the runtime-toggleable `seqno_in_index` policy, each SST index entry
carries its data block's `(seqno_min, seqno_max)`, and the scan **skips any data
block whose `seqno_max` is below the target without reading it**. On a
sparse-change workload (e.g. 1% of data changed since the last poll) this turns
an O(data) scan into O(changed blocks). Trees with a mix of seqno-bounded and
legacy SSTs are scanned transparently (legacy blocks fall back to a per-entry
filter), so the policy can be enabled on a live tree and takes effect as
compaction rewrites SSTs: no migration step, no format-version bump.

`has_changed_in_range(range, from, end, f)`, on a `Tree` and a `BlobTree`,
answers whether a key range changed within `[from, end)` without producing the
events: the question a serializable transaction asks of the ranges it read before
it commits. The caller makes sure that no write with a seqno below `end` is still
to land or landing; writes at or above `end` may go on. `f` sees each record in
place and says whether it counts; the walk stops at the first that does, holds
one block at a time, and reads a KV-separated value only when `f` asks for it. A
window the tree no longer holds whole, because
history at or after `from` was garbage-collected or dropped, is an error
(`SnapshotBelowRetention`), never "no change": keep the `gc_watermark` of flushes
and compactions at or below the oldest `from` still to be asked about. A deletion
that found nothing to delete may be missing without that error: it changed
nothing, and a compaction drops it whatever the watermark. So may records of
seqno 0 in a tree that release 8.1.3 or earlier flushed or compacted with a
watermark of 1: there, a query from seqno 0 may miss a change.
A manifest repair keeps the boundary the store records. If the record itself may
be lost, as it is with the whole manifest, `RepairReport::unknowable_losses` is
not empty, and the repaired tree may answer for history that was collected. Nor
does the query know of the records a repair had to leave out: write back what the
`RepairReport` names as lost before taking "no change" for an answer.
[Replay after repair](docs/external-wal.md#4-replay-after-repair) covers both.

| Engine | CDC granularity | Survives compaction | Embeddable | Block-skip |
|--------|-----------------|---------------------|------------|------------|
| RocksDB `GetUpdatesSince` | WAL events (lost after compaction) | no | yes | n/a |
| Pebble | SST file (64–128 MB) | yes | yes | no |
| CockroachDB changefeed | SST file | yes | no (distributed) | no |
| FoundationDB | per-event | yes | no (distributed) | n/a |
| **coordinode-lsm-tree** | **data block (4–32 KB)** | **yes** | **yes** | **yes** |

The trade-off: there is no write-ahead log, so we do not offer WAL-style
millisecond tailing of in-flight updates. For arbitrary historical-seqno queries
(not just "since X"), pair with `Tree::create_checkpoint`. To layer your own
durability on top of the engine, see the external-WAL integration contract in
[docs/external-wal.md](docs/external-wal.md) and its runnable worked example
(`cargo run --example external_wal`).

## Limits

- Keys: up to 65,535 bytes (the on-disk encoding caps the key-length field at `u16`).
- Values: up to 4,294,967,295 bytes (`2³² − 1`; the encoding caps the value-length field at `u32`).
- Larger keys and values carry a proportional performance cost.

## Feature flags

All optional. The default build (`std` + `parallel` + `io-uring`) is the minimal core: no compression, no encryption, `io_uring` on Linux with a `StdFs` fallback and `StdFs` elsewhere, with the built-in parallel-compression executor. Every capability flag below is gated because it pulls in extra dependencies or runtime overhead. Turning `std` off (with `alloc`) selects the `no_std` build (see the platform note in `Cargo.toml`).

| Flag | Pulls in | Enable when |
|---|---|---|
| `lz4` | [`lz4_flex`](https://github.com/PSeitz/lz4_flex) | Block compression wanted, decompression latency matters more than ratio. |
| `zstd` | [`structured-zstd`](https://github.com/structured-world/structured-zstd) (pure-Rust, no FFI) | Block compression wanted, ratio matters more than raw decode speed (zstd trades some decode latency vs `lz4` for a better ratio). Supports `CompressionType::Zstd` and dictionary-mode `CompressionType::ZstdDict`. The pure-Rust decode is competitive with the C reference (libzstd) on the engine's small (4-64 KiB) read-path blocks (see [Benchmarks](#benchmarks)). |
| `columnar` | (pure code, `alloc` only) | Columnar PAX SST block layout: each row-group stores its key / seqno / value-type / value sub-columns contiguously, for column-projection pushdown, vectorized predicate scans, per-column zstd dictionaries, and positional delete-bitmap MVCC. Enable for analytical or wide-row scans where reading a subset of columns dominates. |
| `encryption` | `aes-gcm`, `rand_chacha` | AES-256-GCM block encryption at rest. Keys are caller-managed. |
| `page_ecc` | [`reed-solomon-simd`](https://github.com/AndersTrier/reed-solomon-simd) | Per-block error-correcting parity (Reed-Solomon shards or per-word SEC-DED) after each on-disk block, with on-read self-healing, three-state verification, and a patrol scrub. Enable for latent-bit-rot protection on long-lived cold data. |
| `crc32c` | [`crc32c`](https://github.com/zowens/crc32c) | Selects the hardware-accelerated CRC32C block checksum (`ChecksumType::Crc32c`) over the default XXH3. Enable when interop or CPU profile favours CRC32C. |
| `io-uring` (default-on, linux only) | [`io-uring`](https://github.com/tokio-rs/io-uring) | The default `Fs` backend on Linux on x86_64, aarch64, riscv64, loongarch64 and powerpc64, shared by every tree of the process; other targets and a process that cannot create a ring run on `StdFs`. Disable to build without the backend, or pass `Config::with_fs` to pick another. |
| `io-uring-raw` (linux only) | [`syscalls`](https://github.com/jasonwhite/syscalls) | Pure-Rust `no_std` io_uring `Fs` backend on raw Linux syscalls (no libc), for embedded or sandboxed Linux targets without `std`. |
| `bytes_1` | [`bytes`](https://github.com/tokio-rs/bytes) | Consumer already speaks `bytes::Bytes` (tokio/hyper/tonic stack) and wants zero-copy interop with engine slices. |
| `parallel` (default-on) | [`rayon`](https://github.com/rayon-rs/rayon) | Built-in rayon-backed parallel block-compression executor. `std`-only; the `CompactionSpawner` trait lets a caller inject a custom executor without this flag. |
| `metrics` | (none) | Production observability or profiling. Compiles in atomic counters around block I/O, filter probes, compaction, and cache hit rates (`tree.metrics()`), and the payload a tree took in (`accepted_writes()`). Small but non-zero hot-path cost. |
| `diagnostics` | (none) | Benches only. Process-wide counts of key copies and reference count operations, on every key clone and drop, so not for a deployment. No stability promise. |
| `ribbon-serde` | `serde` | Snapshotting the internal `RibbonFilterRepr` for debugging or out-of-band transport. Not used by the on-disk format. |

## Benchmarks

CI runs [`db_bench`](tools/db_bench) on every push to `main`, and publishes the results to the [benchmark dashboard](https://structured-world.github.io/coordinode-lsm-tree/dev/bench/). The run lands on whichever bench host is up, so each host keeps its own series; the dashboard picks a version line (branch) and a runner, defaulting to whatever was measured last, and can also draw every runner of a line on one chart. A `main` run regressing performance by more than 15% against its own host's series is flagged on the dashboard; any run, dispatched ones included, is flagged in its own comment. The flag is advisory and never fails the job: neither trigger sits on the merge path, so a failure could only redden `main` after a change has landed, or fail a measurement someone asked for voluntarily.

The same run compares the engine head-to-head with RocksDB (and SurrealKV on the uncompressed workloads) in [`tools/compare-rocksdb`](tools/compare-rocksdb), against RocksDB tuned for reads (HyperClockCache, Ribbon filter, `optimize_filters_for_hits`, async reads, io_uring on Linux), on matched block size, block cache size and values, and publishes the [head-to-head page](https://structured-world.github.io/coordinode-lsm-tree/dev/compare/), a snapshot of the latest run.

Pull requests are deliberately not auto-benchmarked: the bench host is serialised across the whole repository, so every PR push would queue behind it. Measure a branch on demand with the workflow's manual dispatch instead: those runs do not touch the dashboard's `main` series.

Local Criterion microbenchmarks:

```bash
cargo bench --features lz4
```

Local flamegraphs:

```bash
cd tools/db_bench
cargo run --release --features flamegraph -- \
  --benchmark all --num 100000 --flamegraph
# Folded stacks: target/flamegraphs/all.folded
# Render: cargo install inferno && inferno-flamegraph target/flamegraphs/all.folded > flame.svg
```

## Operational tools

| Tool | Use |
|------|-----|
| [`tools/db_bench`](tools/db_bench) | RocksDB-compatible benchmark suite, also drives the CI perf dashboard. |
| [`tools/sst-dump`](tools/sst-dump) | Inspect, verify and rescue SSTs out-of-band, without ever opening a `Tree`. The inspection commands read one SST and need no manifest; `repair` is the exception, taking a whole database directory and rebuilding its `MANIFEST`. See its [subcommands](#sst-dump-subcommands) below. |
<a id="sst-dump-subcommands"></a>

| `sst-dump` subcommand | What it does |
|---|---|
| `verify` | Walks every block and checks its per-block XXH3; exits non-zero on corruption. `--verbose` reports each finding individually instead of a count plus the first three. |
| `properties` | Prints the SST's stored metadata: id, key range, KV / tombstone counts, block counts, compression, timestamp. |
| `index-dump` | Prints the top-level index: `end_key` + offset + size + seqno per pointed-at block. Useful for diagnosing range-read fan-out. |
| `dump` | Streams every KV entry to stdout, with optional `--from` / `--to` / `--max=N` / `--keys-only`. Full-index SSTs only. |
| `hex <offset>` | Raw hex dump of a region, with an optional `Header` decode — for inspecting an offset that `verify --verbose` flagged. |
| `dump-block <offset>` | Decodes one block at `offset` and prints its header and framing. The forensic step past `hex`. Add `--reconstruct-aad --table-id <id>` to also print an encrypted block's AAD (the id is not stored in the file, so it has to be supplied). |
| `filter-stats` | Prints BuRR filter sizing: section bytes, layer count, item count, approximate bits per key. Single-block filters only; partitioned-filter tables are not covered. |
| `salvage <dest>` | Block-salvages a corrupt SST into a fresh file: every block that passes its checksum is re-emitted, the corrupt ones are dropped and reported. A bad block costs its own key range instead of the whole file. |
| `repair` | Rebuilds a missing or corrupt `MANIFEST` from the SSTs on disk (the path argument is the DB **directory**, not one SST). It repairs with the default comparator and no encryption, so a tree written with either has to go through the library `Config::repair` API with its real config instead: reading those SSTs with the wrong config would write a manifest around the tables that happened to decode. `--salvage` additionally block-salvages tables that fail whole-file recovery; committing a replacement renames it onto the original's path, overwriting the damaged bytes, so copy the directory first if they are wanted for forensics. |

## Data integrity & durability

Every record is checksummed end to end, from the in-memory memtable, through
each on-disk block, to the manifest, with optional Reed-Solomon ECC,
self-healing scrub, and AAD-bound encryption at rest. Off by default,
byte-identical when disabled; turned on, detection becomes recovery.

This is the tamper-evident, silent-corruption protection that clinical and
regulated systems require: the integrity controls behind HIPAA §164.312(c),
FDA 21 CFR Part 11, and ALCOA+.

See **[docs/data-integrity.md](docs/data-integrity.md)** for the full integrity
stack: block + per-KV checksums (including memtable-residence RAM bit-flip
detection), the Page ECC spectrum, self-healing scrub, tamper-evident
encryption, the five-layer manifest hardening surface, and the manifest
recovery modes.

See **[docs/tight-space-compaction.md](docs/tight-space-compaction.md)** for the
opt-in tight-space compaction: how a gated merge on a near-full disk is rewritten
in key-range slices and reclaimed in place with hole punching, so a compaction
completes on a disk far smaller than the data it rewrites.

See **[docs/INVARIANTS.md](docs/INVARIANTS.md)** for the engine's load-bearing
invariants grouped by subsystem (block layout, manifest, compaction,
snapshot / seqno, range tombstones, recovery / ECC, columnar) — the rule, why it
holds, and where it is enforced.

## Support the project

<div align="center">

![USDT TRC-20 Donation QR Code](assets/usdt-qr.svg)

USDT (TRC-20): `TFDsezHa1cBkoeZT5q2T49Wp66K8t2DmdA`

</div>

## Credits

Originally created by Marvin Blum as part of [fjall-rs/lsm-tree](https://github.com/fjall-rs/lsm-tree); this codebase carries the original copyright (`Copyright (c) 2024-present, fjall-rs`). The vendored Ribbon filter (`src/table/filter/ribbon/`) is by [William Rågstad](https://github.com/WilliamRagstad); see [`src/table/filter/ribbon/_vendored/`](src/table/filter/ribbon/_vendored/) for the upstream license texts.

## License

All source code is licensed under [Apache-2.0](LICENSE-APACHE). Each first-party `.rs` file carries an `SPDX-License-Identifier: Apache-2.0` header alongside the original-author copyright and the maintainer copyright (Dmitry Prudnikov). Contributions are accepted under the same license.

The vendored Ribbon filter (`src/table/filter/ribbon/`) keeps its upstream layout: it carries William Rågstad's per-module licensing commentary rather than per-file SPDX headers, plus the original `LICENSE-APACHE` and `LICENSE-MIT` preserved verbatim in `src/table/filter/ribbon/_vendored/`. The upstream crate is dual-licensed (`MIT OR Apache-2.0`); we redistribute the vendored copy only under the Apache-2.0 arm per Apache-2.0 §4.

Maintained by [Dmitry Prudnikov](https://github.com/polaz).

## Footnotes

[1] https://rocksdb.org/blog/2017/05/12/partitioned-index-filter.html

[2] https://github.com/facebook/rocksdb/wiki/BlobDB

[3] https://rocksdb.org/blog/2018/08/23/data-block-hash-index.html
