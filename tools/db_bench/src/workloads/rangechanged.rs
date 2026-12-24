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
mod tests;
