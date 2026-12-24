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

/// The run itself fails on a wrong answer, so finishing says that every range
/// was of the kind its series is named for: on both trees, from a single
/// stretch of keys up.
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
