use crate::config::BenchConfig;
use crate::db::{ValuePool, fill_sequential_key, prefill_sequential};
use crate::reporter::Reporter;
use crate::workloads::{Workload, run_threaded};
use lsm_tree::{AbstractTree, AnyTree, ChangeVerdict, SeqNo};
use rand::RngExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// One key of each stretch of this many is written again after the prefill:
/// the writes that landed while the asking transaction ran.
const STRETCH: u64 = 100;
/// Keys in a range asked about.
const RANGE: u64 = 10;

/// The check a serializable transaction makes of a range it read before it
/// commits: was anything in it written since? A tenth of a stretch is asked
/// about, against the writes made after the prefill.
pub struct RangeChanged {
    /// Whether the ranges asked about hold a recent write. With one, the walk
    /// stops at it; without, the whole range is checked, next to keys that did
    /// change.
    pub changed: bool,
}

impl Workload for RangeChanged {
    fn check_config(&self, config: &BenchConfig) -> Result<(), String> {
        if config.num < STRETCH {
            return Err(format!("needs --num >= {STRETCH}, one stretch of keys"));
        }
        // Below 8 bytes a key holds its index truncated: past the distinct
        // keys, a rewritten key would turn up in ranges that are to hold none.
        if config.key_size < 8 {
            let distinct = 1_u64 << (config.key_size * 8);
            if config.num > distinct {
                return Err(format!(
                    "needs one key per index, but --key-size {} tells only {distinct} apart; \
                     raise --key-size or lower --num {}",
                    config.key_size, config.num,
                ));
            }
        }
        Ok(())
    }

    fn run(
        &self,
        tree: &AnyTree,
        config: &BenchConfig,
        seqno: &AtomicU64,
        reporter: &mut Reporter,
    ) -> lsm_tree::Result<()> {
        prefill_sequential(tree, config, seqno)?;

        let from = seqno.load(Ordering::Relaxed);
        let stretches = config.num / STRETCH;
        let values = ValuePool::new(config.value_size);
        let mut key = vec![0u8; config.key_size];
        for stretch in 0..stretches {
            fill_sequential_key(&mut key, stretch * STRETCH);
            let seq = seqno.fetch_add(1, Ordering::Relaxed);
            tree.insert(&key[..], values.value(stretch), seq);
        }
        tree.flush_active_memtable(0)?;
        let end = seqno.load(Ordering::Relaxed);

        run_threaded(config, reporter, |_t, my_ops, _start| {
            let mut local = Reporter::new();
            let mut rng = rand::rng();
            let mut lo = vec![0u8; config.key_size];
            let mut hi = vec![0u8; config.key_size];

            for _ in 0..my_ops {
                // The rewritten key is the stretch's first, so a range starting
                // at it holds it and one starting later in the stretch does not.
                let first = rng.random_range(0..stretches) * STRETCH
                    + if self.changed {
                        0
                    } else {
                        rng.random_range(1..=STRETCH - RANGE)
                    };
                fill_sequential_key(&mut lo, first);
                fill_sequential_key(&mut hi, first + RANGE - 1);

                let t = Instant::now();
                let answer = has_changed(tree, &lo, &hi, (from, end))?;
                local.record_duration(t.elapsed());

                // The rate of a wrong answer would measure nothing.
                if answer != self.changed {
                    return Err(std::io::Error::other(format!(
                        "keys {first}..{}: changed is {answer}",
                        first + RANGE
                    ))
                    .into());
                }
            }

            Ok(local)
        })?;

        reporter.stop();
        Ok(())
    }
}

/// Whether anything between `lo` and `hi`, both included, was written in the
/// window.
fn has_changed(
    tree: &AnyTree,
    lo: &[u8],
    hi: &[u8],
    (from, end): (SeqNo, SeqNo),
) -> lsm_tree::Result<bool> {
    match tree {
        AnyTree::Standard(tree) => {
            tree.has_changed_in_range(lo..=hi, from, end, |_| Ok(ChangeVerdict::Changed))
        }
        AnyTree::Blob(tree) => {
            tree.has_changed_in_range(lo..=hi, from, end, |_| Ok(ChangeVerdict::Changed))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{RangeChanged, STRETCH};
    use crate::config::{BenchConfig, Compression, create_tree};
    use crate::reporter::Reporter;
    use crate::workloads::Workload;
    use std::sync::atomic::AtomicU64;

    fn config(num: u64, use_blob_tree: bool) -> BenchConfig {
        BenchConfig {
            num,
            key_size: 16,
            value_size: 100,
            threads: 2,
            cache_mb: 8,
            compression: Compression::None,
            block_size: 4_096,
            row_group_size: lsm_tree::config::DEFAULT_COLUMNAR_ROW_GROUP_SIZE,
            page_size: lsm_tree::config::DEFAULT_COLUMNAR_PAGE_SIZE,
            column_encoding: crate::config::ColumnEncodingArg::Plain,
            read_budget: lsm_tree::config::ReadBudget::default(),
            use_blob_tree,
            metadata_priority: true,
            partition_metadata: false,
        }
    }

    /// The run itself fails on a wrong answer, so finishing says that every
    /// range was of the kind its series is named for: on both trees, from a
    /// single stretch of keys up.
    #[test]
    fn run_ranges_of_each_kind_answers_as_named() -> lsm_tree::Result<()> {
        for changed in [true, false] {
            for (num, blob) in [(STRETCH, false), (2_050, false), (2_050, true)] {
                let folder = tempfile::tempdir()?;
                let config = config(num, blob);
                let tree = create_tree(folder.path(), &config)?;
                let mut reporter = Reporter::new();
                RangeChanged { changed }.run(&tree, &config, &AtomicU64::new(1), &mut reporter)?;
            }
        }
        Ok(())
    }

    /// Fewer keys than a stretch hold no range of either kind.
    #[test]
    fn check_config_num_below_one_stretch_is_refused() {
        let workload = RangeChanged { changed: true };
        assert!(
            workload
                .check_config(&config(STRETCH - 1, false))
                .is_err_and(|e| e.contains("--num"))
        );
        assert_eq!(workload.check_config(&config(STRETCH, false)), Ok(()));
    }

    /// Two indices sharing a key would put a recent write into a range that is
    /// to hold none, and end a finished prefill in an error: more keys than the
    /// key size can tell apart are refused before the run, and as many as it
    /// can are not.
    #[test]
    fn check_config_num_above_distinct_keys_is_refused() {
        let workload = RangeChanged { changed: false };
        for (key_size, num, fits) in [
            (1, 256, true),
            (1, 257, false),
            (7, 1 << 56, true),
            (7, (1 << 56) + 1, false),
            (8, u64::MAX, true),
        ] {
            let config = BenchConfig {
                key_size,
                ..config(num, false)
            };
            let checked = workload.check_config(&config);
            assert_eq!(checked.is_ok(), fits, "{key_size}/{num}: {checked:?}");
            assert!(checked.err().is_none_or(|e| e.contains("--key-size")));
        }
    }
}
