use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use lsm_tree::{AbstractTree, AnyTree, Config, SeqNo, SequenceNumberCounter, WriteBatch};
use std::time::{Duration, Instant};

fn setup_tree_with_disk_data(n: u64) -> (AnyTree, tempfile::TempDir) {
    let folder = tempfile::tempdir().unwrap();
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()
    .unwrap();

    for i in 0..n {
        tree.insert(format!("key_{i:06}"), format!("value_{i}"), i);
    }
    tree.flush_active_memtable(0).unwrap();

    (tree, folder)
}

fn bench_multi_get(c: &mut Criterion) {
    let mut group = c.benchmark_group("multi_get");

    for count in [10, 50, 100, 500] {
        let (tree, _folder) = setup_tree_with_disk_data(1000);

        let keys: Vec<String> = (0..count).map(|i| format!("key_{i:06}")).collect();

        group.bench_with_input(BenchmarkId::new("disk", count), &count, |b, _| {
            b.iter(|| {
                std::hint::black_box(tree.multi_get(&keys, SeqNo::MAX).unwrap());
            });
        });
    }

    group.finish();
}

fn bench_get_pinned(c: &mut Criterion) {
    let mut group = c.benchmark_group("get_pinned");

    let (tree, _folder) = setup_tree_with_disk_data(1000);

    group.bench_function("disk_hit", |b| {
        b.iter(|| {
            std::hint::black_box(tree.get_pinned("key_000500", SeqNo::MAX).unwrap());
        });
    });

    // Compare with regular get
    group.bench_function("get_regular", |b| {
        b.iter(|| {
            std::hint::black_box(tree.get("key_000500", SeqNo::MAX).unwrap());
        });
    });

    group.finish();
}

fn setup_empty_tree() -> (AnyTree, tempfile::TempDir) {
    let folder = tempfile::tempdir().unwrap();
    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()
    .unwrap();
    (tree, folder)
}

/// Prints the median and the tail of `samples`, one timed write each.
fn report_percentiles(label: &str, mut samples: Vec<Duration>) {
    if samples.is_empty() {
        return;
    }
    samples.sort_unstable();
    let pick =
        |per_mille: usize| samples[(samples.len() * per_mille / 1000).min(samples.len() - 1)];
    eprintln!(
        "  [{label}] n={} P50={:?} P99={:?} P999={:?}",
        samples.len(),
        pick(500),
        pick(990),
        pick(999),
    );
}

/// Times `write` on a fresh empty tree per iteration, recording each sample:
/// opening and dropping the tree (hundreds of microseconds of file work) stay
/// outside the timing.
fn time_writes(
    b: &mut criterion::Bencher<'_>,
    samples: &mut Vec<Duration>,
    write: impl Fn(&AnyTree),
) {
    b.iter_custom(|iters| {
        let mut total = Duration::ZERO;
        for _ in 0..iters {
            let (tree, folder) = setup_empty_tree();
            let start = Instant::now();
            write(&tree);
            let elapsed = start.elapsed();
            samples.push(elapsed);
            total += elapsed;
            drop((tree, folder));
        }
        total
    });
}

fn bench_write_batch(c: &mut Criterion) {
    let mut group = c.benchmark_group("write_batch");

    for batch_size in [10, 50, 100, 500] {
        let keys: Vec<String> = (0..batch_size).map(|i| format!("key_{i:04}")).collect();
        let mut samples = Vec::new();
        group.bench_function(BenchmarkId::new("insert", batch_size), |b| {
            time_writes(b, &mut samples, |tree| {
                let mut batch = WriteBatch::with_capacity(batch_size);
                for k in &keys {
                    batch.insert(k.as_str(), "value");
                }
                tree.apply_batch(batch, 0).unwrap();
            });
        });
        report_percentiles(&format!("insert/{batch_size}"), samples);
    }

    // Compare with individual inserts
    for batch_size in [10, 50, 100, 500] {
        let keys: Vec<String> = (0..batch_size).map(|i| format!("key_{i:04}")).collect();
        let mut samples = Vec::new();
        group.bench_function(BenchmarkId::new("individual_inserts", batch_size), |b| {
            time_writes(b, &mut samples, |tree| {
                for k in &keys {
                    tree.insert(k.as_str(), "value", 0);
                }
            });
        });
        report_percentiles(&format!("individual_inserts/{batch_size}"), samples);
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_multi_get,
    bench_get_pinned,
    bench_write_batch
);
criterion_main!(benches);
