//! Prefix scans and point reads under a prefix extractor, both engines
//! filtering by prefix through partitioned filters.
//!
//! Keys are an 8-byte prefix and an 8-byte suffix, [`GROUP`] keys under each
//! prefix, and every table lies in the last level after a full compaction.
//! Each engine is set up as one tuned for this workload would be: the prefix
//! of the key extracted into its filters, the filters and the index cut into
//! partitions the block cache holds, the top-level index pinned. RocksDB
//! keeps its filter on the last level: `optimize_filters_for_hits`, which the
//! other groups set, drops it, and a scan of a prefix no table holds could
//! then skip nothing there.
//!
//! A scan of a present prefix reads its [`GROUP`] values; a scan of an absent
//! prefix, which falls between two present ones, finds nothing, and the
//! filter decides whether a table is read for it. A get reads the first key
//! of a group, or a key under an absent prefix. Warm groups run on an engine
//! opened once; cold groups open a fresh copy with its files dropped from the
//! page cache for every pass. As for the other cold groups, the page cache is
//! dropped on Linux only: on another OS the copy stays cached and only the
//! engines' own caches start empty.
//!
//! A failed open, write or read panics, as in every group of this harness: a
//! benchmark run's failure boundary is the process. A run that stops prints
//! results only for the groups that completed before the failure.

use super::{
    CACHE_BYTES, COMPRESSION_THREADS, ColdSample, Compression, Engine, IndexStrategy, Rows, Run,
    ValuePool, WarmEngine, copy_of, drop_page_cache, force_bottommost, open_rocksdb_with,
    ours_config_cached, paired, quantile_us, rocksdb_read_options, state_dir,
};
use lsm_tree::{AbstractTree, Config, Guard, MAX_SEQNO, PrefixExtractor, config::PinningPolicy};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Bytes of a key's prefix.
const PREFIX_LEN: usize = 8;

/// Keys under each prefix.
const GROUP: u64 = 16;

/// Key counts of the groups: at the larger, the tables outgrow the block cache
/// many times over.
const SIZES: &[u64] = &[70_000, 1_000_000];

/// Prefixes a pass reads, spread evenly over the key space.
const PASS: u64 = 4_096;

/// The engines compared: values in the tables on both.
const ENGINES: &[Engine] = &[Engine::Ours, Engine::RocksDb];

/// The first [`PREFIX_LEN`] bytes of a key.
struct FixedPrefix;

impl PrefixExtractor for FixedPrefix {
    fn name(&self) -> &'static str {
        "fixed-8"
    }

    fn prefixes<'a>(&self, key: &'a [u8]) -> Box<dyn Iterator<Item = &'a [u8]> + 'a> {
        Box::new(key.get(..PREFIX_LEN).into_iter())
    }

    // An engine built before this method existed takes the prefixes from
    // `prefixes`, as it does for every extractor.
    #[cfg(not(compare_base))]
    fn for_each_prefix(&self, key: &[u8], emit: &mut dyn FnMut(&[u8])) {
        if let Some(prefix) = key.get(..PREFIX_LEN) {
            emit(prefix);
        }
    }

    fn is_valid_scan_boundary(&self, prefix: &[u8]) -> bool {
        prefix.len() == PREFIX_LEN
    }
}

/// The prefix of slot `slot`: a bijection of the slots onto the key space, so
/// even slots, the groups written, and odd ones, never written, interleave.
fn prefix_of(slot: u64) -> [u8; PREFIX_LEN] {
    slot.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes()
}

fn key_of(prefix: [u8; PREFIX_LEN], i: u64) -> [u8; 16] {
    let mut key = [0; 16];
    key[..PREFIX_LEN].copy_from_slice(&prefix);
    key[PREFIX_LEN..].copy_from_slice(&i.to_be_bytes());
    key
}

/// What a group writes and what its passes read.
struct Inputs {
    keys: Vec<[u8; 16]>,
    values: Vec<Vec<u8>>,
    /// The prefixes a pass scans that the engine holds.
    present: Vec<[u8; PREFIX_LEN]>,
    /// The prefixes a pass scans that it does not.
    absent: Vec<[u8; PREFIX_LEN]>,
}

impl Inputs {
    fn of(n: u64) -> Self {
        let groups = n / GROUP;
        let pool = ValuePool::new();
        let mut keys = Vec::new();
        let mut values = Vec::new();
        for group in 0..groups {
            for i in 0..GROUP {
                keys.push(key_of(prefix_of(2 * group), i));
                values.push(pool.value(group * GROUP + i).to_vec());
            }
        }
        let read = PASS.min(groups);
        let groups_read = (0..read).map(|k| k * groups / read);
        Self {
            keys,
            values,
            present: groups_read.clone().map(|g| prefix_of(2 * g)).collect(),
            absent: groups_read.map(|g| prefix_of(2 * g + 1)).collect(),
        }
    }
}

/// What a pass does with each prefix it reads.
#[derive(Clone, Copy)]
enum Op {
    /// Scans a present prefix, reading every value under it.
    Scan,
    /// Scans an absent prefix.
    ScanAbsent,
    /// Gets the first key under a present prefix.
    Get,
    /// Gets a key under an absent prefix.
    GetAbsent,
}

impl Op {
    const ALL: [(Self, &'static str); 4] = [
        (Self::Scan, "prefix_scan"),
        (Self::ScanAbsent, "prefix_scan_absent"),
        (Self::Get, "prefix_get"),
        (Self::GetAbsent, "prefix_get_absent"),
    ];

    /// The prefixes a pass reads, and what each read finds.
    fn reads(self, inputs: &Inputs) -> (&[[u8; PREFIX_LEN]], usize) {
        match self {
            Self::Scan => (&inputs.present, GROUP as usize),
            Self::Get => (&inputs.present, 1),
            Self::ScanAbsent | Self::GetAbsent => (&inputs.absent, 0),
        }
    }

    fn is_scan(self) -> bool {
        matches!(self, Self::Scan | Self::ScanAbsent)
    }
}

/// Our engine as this workload sets it up.
fn ours_config(dir: &Path) -> Config {
    ours_config_cached(
        dir,
        Compression::None,
        None,
        IndexStrategy::Binary,
        Rows::Off,
        CACHE_BYTES,
    )
    .index_block_partitioning_policy(PinningPolicy::all(true))
    .filter_block_partitioning_policy(PinningPolicy::all(true))
    .prefix_extractor(Arc::new(FixedPrefix))
}

/// RocksDB as this workload sets it up: [`super::rocksdb_options`] but for
/// the filter's last level, with its prefix extractor and its index and
/// filters partitioned (`kTwoLevelIndexSearch`, which partitioned filters
/// need), the partitions in the block cache and the top level pinned.
fn rocksdb_options() -> rocksdb::Options {
    let mut block = rocksdb::BlockBasedOptions::default();
    let cache = rocksdb::Cache::new_hyper_clock_cache(
        usize::try_from(super::cache_bytes_or(CACHE_BYTES)).expect("cache size fits usize"),
        0,
    );
    block.set_block_cache(&cache);
    block.set_ribbon_filter(10.0);
    block.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block.set_partition_filters(true);
    block.set_cache_index_and_filter_blocks(true);
    block.set_pin_top_level_index_and_filter(true);
    let mut opts = rocksdb::Options::default();
    opts.create_if_missing(true);
    opts.set_compression_type(rocksdb::DBCompressionType::None);
    opts.set_compression_options_parallel_threads(
        i32::try_from(COMPRESSION_THREADS).expect("COMPRESSION_THREADS fits i32"),
    );
    opts.set_block_based_table_factory(&block);
    opts.set_prefix_extractor(rocksdb::SliceTransform::create_fixed_prefix(PREFIX_LEN));
    opts
}

/// RocksDB's read options for a prefix scan: the scan ends where the prefix
/// does, which lets RocksDB ask the prefix filter on the seek.
fn rocksdb_scan_options() -> rocksdb::ReadOptions {
    let mut read_opts = rocksdb_read_options();
    read_opts.set_prefix_same_as_start(true);
    read_opts
}

/// The state each engine reads, written once per key count: every key, then
/// a full compaction into the last level.
struct Seeds {
    dirs: Vec<(Engine, u64, tempfile::TempDir)>,
}

impl Seeds {
    fn seed(&mut self, engine: Engine, inputs: &Inputs) -> &Path {
        let n = inputs.keys.len() as u64;
        let at = match self
            .dirs
            .iter()
            .position(|(e, k, _)| *e == engine && *k == n)
        {
            Some(at) => at,
            None => {
                self.dirs.push((engine, n, write_seed(engine, inputs)));
                self.dirs.len() - 1
            }
        };
        self.dirs[at].2.path()
    }
}

fn write_seed(engine: Engine, inputs: &Inputs) -> tempfile::TempDir {
    let dir = state_dir();
    match engine {
        Engine::Ours => {
            let tree = ours_config(dir.path()).open().expect("ours prefix: open");
            for ((key, value), seqno) in inputs.keys.iter().zip(&inputs.values).zip(0u64..) {
                tree.insert(key, value, seqno);
            }
            tree.flush_active_memtable(0).expect("ours prefix: flush");
            // Tables of 64 MiB, RocksDB's target file size.
            tree.major_compact(64 << 20, 0)
                .expect("ours prefix: compact");
        }
        Engine::RocksDb => {
            let db = open_rocksdb_with(dir.path(), &rocksdb_options());
            let mut write_opts = rocksdb::WriteOptions::default();
            write_opts.disable_wal(true);
            for (key, value) in inputs.keys.iter().zip(&inputs.values) {
                db.put_opt(key, value, &write_opts)
                    .expect("rocksdb prefix: put");
            }
            db.flush().expect("rocksdb prefix: flush");
            db.compact_range_opt(None::<&[u8]>, None::<&[u8]>, &force_bottommost());
        }
        _ => unreachable!("only ours and RocksDB read prefixes here"),
    }
    super::settle(dir.path());
    dir
}

fn open(engine: Engine, dir: tempfile::TempDir) -> WarmEngine {
    match engine {
        Engine::Ours => {
            let tree = ours_config(dir.path()).open().expect("ours prefix: open");
            WarmEngine::Ours { tree, _dir: dir }
        }
        Engine::RocksDb => {
            let db = open_rocksdb_with(dir.path(), &rocksdb_options());
            WarmEngine::RocksDb { db, _dir: dir }
        }
        _ => unreachable!("only ours and RocksDB read prefixes here"),
    }
}

/// Reads `prefix` as `op` says on `engine`, returning what it found.
/// `get_opts` are RocksDB's point-read options, built once outside the
/// timers as its own point-read bench does; a scan's iterator takes its
/// options by value, so each scan builds its own.
fn read(
    engine: &WarmEngine,
    op: Op,
    prefix: &[u8; PREFIX_LEN],
    get_opts: &rocksdb::ReadOptions,
) -> usize {
    match (engine, op.is_scan()) {
        (WarmEngine::Ours { tree, .. }, true) => {
            let mut found = 0;
            for guard in tree.prefix(prefix, MAX_SEQNO, None) {
                std::hint::black_box(guard.value().expect("ours prefix: scan"));
                found += 1;
            }
            found
        }
        (WarmEngine::Ours { tree, .. }, false) => {
            let got = tree
                .get(key_of(*prefix, 0), MAX_SEQNO)
                .expect("ours prefix: get");
            usize::from(std::hint::black_box(got).is_some())
        }
        // The raw iterator lends each value out of the block, as ours does.
        (WarmEngine::RocksDb { db, .. }, true) => {
            let mut it = db.raw_iterator_opt(rocksdb_scan_options());
            it.seek(prefix);
            let mut found = 0;
            while it.valid() {
                std::hint::black_box(it.value());
                found += 1;
                it.next();
            }
            it.status().expect("rocksdb prefix: scan");
            found
        }
        (WarmEngine::RocksDb { db, .. }, false) => {
            let got = db
                .get_pinned_opt(key_of(*prefix, 0), get_opts)
                .expect("rocksdb prefix: get");
            usize::from(std::hint::black_box(got).is_some())
        }
        (WarmEngine::SurrealKv { .. }, _) => unreachable!("SurrealKV reads no prefixes here"),
    }
}

/// Every read of a pass finds what the workload wrote, checked once before
/// any timing, so a setup that went wrong does not pass for a fast engine.
fn verify(engine: &WarmEngine, op: Op, inputs: &Inputs, label: &str) {
    let (prefixes, expected) = op.reads(inputs);
    let get_opts = rocksdb_read_options();
    for prefix in prefixes {
        assert_eq!(
            read(engine, op, prefix, &get_opts),
            expected,
            "{label}: a read of {prefix:02x?} found the wrong count"
        );
    }
}

/// The prefix groups, warm and cold.
pub(super) fn bench(run: &mut Run) {
    let mut seeds = Seeds { dirs: Vec::new() };
    for (op, group) in Op::ALL {
        warm(run, group, op, &mut seeds);
        cold(run, &format!("{group}_cold"), op, &mut seeds);
    }
}

fn warm(run: &mut Run, group: &str, op: Op, seeds: &mut Seeds) {
    if !run.wants(group) {
        return;
    }
    for n in run.sizes_of(SIZES) {
        let inputs = Inputs::of(n);
        let warm: Vec<(Engine, WarmEngine)> = run
            .engines_of(ENGINES)
            .into_iter()
            .map(|engine| {
                let warm = open(engine, copy_of(seeds.seed(engine, &inputs)));
                verify(&warm, op, &inputs, engine.label());
                (engine, warm)
            })
            .collect();
        let (prefixes, _) = op.reads(&inputs);
        let arms = warm
            .iter()
            .map(|(engine, warm)| {
                let get_opts = rocksdb_read_options();
                paired::Arm::new(engine.label(), move |iters| {
                    let start = Instant::now();
                    for _ in 0..iters {
                        for prefix in prefixes {
                            std::hint::black_box(read(warm, op, prefix, &get_opts));
                        }
                    }
                    start.elapsed()
                })
            })
            .collect();
        run.measure_ops(group, n, prefixes.len() as u64, arms);
    }
}

fn cold(run: &mut Run, group: &str, op: Op, seeds: &mut Seeds) {
    if !run.wants(group) {
        return;
    }
    for n in run.sizes_of(SIZES) {
        let inputs = Inputs::of(n);
        let (prefixes, expected) = op.reads(&inputs);
        let arms = run
            .engines_of(ENGINES)
            .into_iter()
            .map(|engine| {
                let seed = seeds.seed(engine, &inputs).to_path_buf();
                let last = std::rc::Rc::new(std::cell::Cell::new(ColdSample::default()));
                let sample = std::rc::Rc::clone(&last);
                let get_opts = rocksdb_read_options();
                paired::Arm::new(engine.label(), move |iters| {
                    let mut total = Duration::ZERO;
                    for _ in 0..iters {
                        let dir = copy_of(&seed);
                        drop_page_cache(dir.path());
                        let opened = open(engine, dir);
                        let mut nanos = Vec::with_capacity(prefixes.len());
                        for prefix in prefixes {
                            let at = Instant::now();
                            let got = std::hint::black_box(read(&opened, op, prefix, &get_opts));
                            nanos.push(u64::try_from(at.elapsed().as_nanos()).unwrap_or(u64::MAX));
                            // Checked past the timing: a cold pass verifies its own
                            // handle, which no warm read may touch first.
                            assert_eq!(
                                got,
                                expected,
                                "{}: a cold read of {prefix:02x?} found the wrong count",
                                engine.label()
                            );
                        }
                        total += Duration::from_nanos(nanos.iter().sum());
                        sample.set(ColdSample {
                            read_p50_us: quantile_us(&mut nanos, 500),
                            read_p99_us: quantile_us(&mut nanos, 990),
                        });
                    }
                    total
                })
                .with_metrics(move || last.get().metrics())
            })
            .collect();
        run.measure_ops(group, n, prefixes.len() as u64, arms);
    }
}
