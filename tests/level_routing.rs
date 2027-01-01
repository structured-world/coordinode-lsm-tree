// Tests for per-level Fs routing (tiered storage).
//
// Verifies that tables are written to the correct directory based on their
// destination level, and that recovery discovers tables across all paths.

use lsm_tree::{
    AbstractTree, Config, SequenceNumberCounter,
    config::{CompressionPolicy, LevelRoute},
    fs::StdFs,
};
use std::sync::Arc;

/// The table files in `folder`. The empty files a tables folder keeps for
/// tables to come are no tables, and a retired table the tree unlinks in the
/// background between the listing and the stat is gone.
fn table_files(folder: &std::path::Path) -> std::io::Result<Vec<std::path::PathBuf>> {
    let mut tables = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        match entry.metadata() {
            Ok(meta) if meta.is_file() && meta.len() > 0 => tables.push(entry.path()),
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(tables)
}

/// The only table file in `folder` holding data, after a tree's first flush.
fn earliest_table(folder: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    let tables = table_files(folder)?;
    assert_eq!(tables.len(), 1, "one flush, one table: {tables:?}");
    Ok(tables.into_iter().next().expect("one table"))
}

/// Helper: create a 3-tier config (hot L0-L1 / warm L2-L4 / cold L5-L6).
fn three_tier_config(base: &std::path::Path) -> Config {
    let hot = base.join("hot");
    let warm = base.join("warm");

    Config::new(
        base.join("primary"),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    .level_routes(vec![
        LevelRoute {
            levels: 0..2,
            path: hot,
            fs: Arc::new(StdFs),
        },
        LevelRoute {
            levels: 2..5,
            path: warm,
            fs: Arc::new(StdFs),
        },
        // L5-L6: falls back to primary path
    ])
}

#[test]
fn flush_writes_to_hot_tier() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = three_tier_config(dir.path());
    let tree = config.open()?;

    tree.insert("a", "value_a", 0);
    tree.flush_active_memtable(0)?;

    // L0 flush → hot tier
    let hot_tables = dir.path().join("hot").join("tables");
    let files: Vec<_> = std::fs::read_dir(&hot_tables)?
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.parse::<u64>().is_ok())
        })
        .collect();

    assert!(
        !files.is_empty(),
        "expected table files in hot tier ({hot_tables:?}), found none"
    );

    // Primary tables folder should be empty (no L5-L6 tables yet)
    let primary_tables = dir.path().join("primary").join("tables");
    let primary_files: Vec<_> = std::fs::read_dir(&primary_tables)?
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.parse::<u64>().is_ok())
        })
        .collect();

    assert!(
        primary_files.is_empty(),
        "expected no table files in primary tier, found {}",
        primary_files.len()
    );

    Ok(())
}

#[test]
fn compaction_writes_to_correct_tier() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = three_tier_config(dir.path());
    let tree = config.open()?;

    // Insert enough data, flush to L0
    for i in 0u64..20 {
        tree.insert(format!("key{i:04}"), "x".repeat(100), i);
        if i % 4 == 3 {
            tree.flush_active_memtable(0)?;
        }
    }

    // Force compaction to last level (cold tier = primary, L6)
    tree.major_compact(u64::MAX, u64::MAX)?;

    // After major compaction, all tables should be at L6 (primary/cold tier)
    let primary_tables = dir.path().join("primary").join("tables");
    let primary_count = std::fs::read_dir(&primary_tables)?
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.parse::<u64>().is_ok())
        })
        .count();

    assert!(
        primary_count > 0,
        "expected table files in primary/cold tier after major compaction"
    );

    // Data should still be readable
    assert!(tree.get("key0000", lsm_tree::SeqNo::MAX)?.is_some());

    Ok(())
}

#[test]
fn recovery_discovers_tables_across_tiers() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Phase 1: write data and close
    {
        let config = three_tier_config(dir.path());
        let tree = config.open()?;

        tree.insert("a", "value_a", 0);
        tree.insert("b", "value_b", 1);
        tree.flush_active_memtable(0)?;
    }

    // Phase 2: reopen with the same config and verify data
    {
        let config = three_tier_config(dir.path());
        let tree = config.open()?;

        assert_eq!(
            tree.get("a", lsm_tree::SeqNo::MAX)?.map(|v| v.to_vec()),
            Some(b"value_a".to_vec()),
        );
        assert_eq!(
            tree.get("b", lsm_tree::SeqNo::MAX)?.map(|v| v.to_vec()),
            Some(b"value_b".to_vec()),
        );
    }

    Ok(())
}

#[test]
fn no_overhead_without_level_routes() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Config without level_routes — should work identically to before
    let config = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    );
    assert!(config.level_routes.is_none());

    let tree = config.open()?;
    tree.insert("a", "value_a", 0);
    tree.flush_active_memtable(0)?;

    assert_eq!(
        tree.get("a", lsm_tree::SeqNo::MAX)?.map(|v| v.to_vec()),
        Some(b"value_a".to_vec()),
    );

    Ok(())
}

#[test]
fn tables_folder_for_level_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let config = three_tier_config(dir.path());

    // L0 → hot tier
    let (folder, _) = config.tables_folder_for_level(0);
    assert_eq!(folder, dir.path().join("hot").join("tables"));

    // L1 → hot tier (0..2 includes 1)
    let (folder, _) = config.tables_folder_for_level(1);
    assert_eq!(folder, dir.path().join("hot").join("tables"));

    // L2 → warm tier
    let (folder, _) = config.tables_folder_for_level(2);
    assert_eq!(folder, dir.path().join("warm").join("tables"));

    // L4 → warm tier (2..5 includes 4)
    let (folder, _) = config.tables_folder_for_level(4);
    assert_eq!(folder, dir.path().join("warm").join("tables"));

    // L5 → primary (fallback, no route covers 5..7)
    let (folder, _) = config.tables_folder_for_level(5);
    assert_eq!(folder, dir.path().join("primary").join("tables"));

    // L6 → primary (fallback)
    let (folder, _) = config.tables_folder_for_level(6);
    assert_eq!(folder, dir.path().join("primary").join("tables"));
}

#[test]
fn all_tables_folders_deduplicates() {
    let dir = tempfile::tempdir().unwrap();
    let config = three_tier_config(dir.path());

    let folders = config.all_tables_folders();
    // primary + hot + warm = 3
    assert_eq!(folders.len(), 3);
}

/// Helper: config where L0–L1 is on hot, L2+ is on cold (primary).
/// This means Leveled compaction L1→L2 crosses a device boundary.
fn two_tier_config(base: &std::path::Path) -> Config {
    let hot = base.join("hot");

    Config::new(
        base.join("primary"),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    .level_routes(vec![LevelRoute {
        levels: 0..2,
        path: hot,
        fs: Arc::new(StdFs),
    }])
}

fn count_table_files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter(|e| {
                    e.file_name()
                        .to_str()
                        .is_some_and(|n| n.parse::<u64>().is_ok())
                })
                .count()
        })
        .unwrap_or(0)
}

// Cross-device compaction: L0 (hot) → L2+ (primary/cold) forces a rewrite
// instead of a trivial move, because the table must physically relocate.
#[test]
fn cross_device_compaction_rewrites_tables() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = two_tier_config(dir.path());
    let tree = config.open()?;

    // Flush enough data to L0 (hot tier)
    for i in 0u64..30 {
        tree.insert(format!("key{i:04}"), "x".repeat(200), i);
        if i % 5 == 4 {
            tree.flush_active_memtable(0)?;
        }
    }

    let hot_before = count_table_files(&dir.path().join("hot").join("tables"));
    assert!(
        hot_before > 0,
        "should have tables in hot tier before compaction"
    );

    // Major compact pushes everything to L6 (primary/cold)
    tree.major_compact(u64::MAX, u64::MAX)?;

    let primary_after = count_table_files(&dir.path().join("primary").join("tables"));
    assert!(
        primary_after > 0,
        "tables should be rewritten to cold tier after cross-device compaction"
    );

    // Verify data is still correct after cross-device compaction
    for i in 0u64..30 {
        let key = format!("key{i:04}");
        assert!(
            tree.get(&key, lsm_tree::SeqNo::MAX)?.is_some(),
            "key {key} should be readable after cross-device compaction"
        );
    }

    Ok(())
}

// Recovery with tables scattered across multiple tiers after compaction.
#[test]
fn recovery_after_cross_device_compaction() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    {
        let config = two_tier_config(dir.path());
        let tree = config.open()?;

        // Write some data and flush to L0 (hot)
        for i in 0u64..10 {
            tree.insert(format!("old{i:04}"), "cold_value", i);
        }
        tree.flush_active_memtable(0)?;

        // Compact to L6 (cold/primary)
        tree.major_compact(u64::MAX, u64::MAX)?;

        // Write more data and flush to L0 (hot) — these stay in hot
        for i in 0u64..5 {
            tree.insert(format!("new{i:04}"), "hot_value", 100 + i);
        }
        tree.flush_active_memtable(0)?;

        // Now we have tables in BOTH hot and primary tiers
        let hot = count_table_files(&dir.path().join("hot").join("tables"));
        let cold = count_table_files(&dir.path().join("primary").join("tables"));
        assert!(hot > 0, "should have tables in hot tier");
        assert!(cold > 0, "should have tables in cold tier");
    }

    // Reopen and verify ALL data from both tiers
    {
        let config = two_tier_config(dir.path());
        let tree = config.open()?;

        for i in 0u64..10 {
            let key = format!("old{i:04}");
            assert_eq!(
                tree.get(&key, lsm_tree::SeqNo::MAX)?.map(|v| v.to_vec()),
                Some(b"cold_value".to_vec()),
                "cold-tier key {key} not found after recovery"
            );
        }
        for i in 0u64..5 {
            let key = format!("new{i:04}");
            assert_eq!(
                tree.get(&key, lsm_tree::SeqNo::MAX)?.map(|v| v.to_vec()),
                Some(b"hot_value".to_vec()),
                "hot-tier key {key} not found after recovery"
            );
        }
    }

    Ok(())
}

// Empty routes vec normalizes to None.
#[test]
fn empty_routes_normalizes_to_none() {
    let config = Config::new(
        "/tmp/test",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .level_routes(vec![]);

    assert!(config.level_routes.is_none());
}

// all_tables_folders deduplicates routes with the same path.
#[test]
fn all_tables_folders_dedup_same_path_routes() {
    let dir = tempfile::tempdir().unwrap();

    let config = Config::new(
        dir.path().join("db"),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .level_routes(vec![
        LevelRoute {
            levels: 0..2,
            path: dir.path().join("other"),
            fs: Arc::new(StdFs),
        },
        LevelRoute {
            levels: 2..5,
            path: dir.path().join("other"), // same path as above
            fs: Arc::new(StdFs),
        },
    ]);

    let folders = config.all_tables_folders();
    // primary + other = 2 (second "other" deduplicated by path)
    assert_eq!(folders.len(), 2);
}

// Same path with different Fs instances IS deduplicated (by path).
// Scanning the same directory twice would orphan-delete live SSTs.
#[test]
fn all_tables_folders_same_path_different_fs_deduped() {
    let dir = tempfile::tempdir().unwrap();

    let config = Config::new(
        dir.path().join("db"),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .level_routes(vec![
        LevelRoute {
            levels: 0..2,
            path: dir.path().join("shared"),
            fs: Arc::new(StdFs),
        },
        LevelRoute {
            levels: 2..5,
            path: dir.path().join("shared"), // same path, different Arc
            fs: Arc::new(StdFs),
        },
    ]);

    let folders = config.all_tables_folders();
    // primary + shared = 2 (duplicate path deduplicated to prevent double scan)
    assert_eq!(folders.len(), 2);
}

// Same-device Move stays as Move (no unnecessary rewrite).
#[test]
fn same_device_move_not_converted() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // All levels on same device — Move should stay Move
    let config = Config::new(
        dir.path().join("db"),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    .level_routes(vec![LevelRoute {
        levels: 0..7, // all levels on same path
        path: dir.path().join("all"),
        fs: Arc::new(StdFs),
    }]);

    let tree = config.open()?;

    for i in 0u64..10 {
        tree.insert(format!("k{i:04}"), "v", i);
        if i % 2 == 1 {
            tree.flush_active_memtable(0)?;
        }
    }

    // Compact — should work without issues (moves stay moves)
    tree.compact(Arc::new(lsm_tree::compaction::Leveled::default()), u64::MAX)?;

    // All tables should be in the single configured path
    let all_tables = count_table_files(&dir.path().join("all").join("tables"));
    assert!(all_tables > 0);

    // Data readable
    assert!(tree.get("k0000", lsm_tree::SeqNo::MAX)?.is_some());

    Ok(())
}

// Leveled compaction with cross-device routing: tables at L1 (hot) must be
// rewritten to L2 (cold) rather than trivially moved. Leveled naturally picks
// Move when a single table has no overlap at the next level, so we set up
// exactly that scenario across the hot→cold boundary.
//
// The key insight: with enough flush+compact cycles, Leveled will produce a
// single-table L1 with no L2 overlap → triggers Choice::Move → our guard
// detects cross-folder and converts to Merge.
#[test]
fn leveled_compaction_across_device_boundary() -> lsm_tree::Result<()> {
    use lsm_tree::compaction::Leveled;

    let dir = tempfile::tempdir()?;
    let config = two_tier_config(dir.path());
    let tree = config.open()?;

    // Multiple rounds of flush+compact to push data through L0→L1→L2.
    // Each round adds non-overlapping keys to maximize chance of trivial moves.
    for round in 0u64..5 {
        for i in 0u64..10 {
            let key = format!("r{round:02}k{i:04}");
            tree.insert(key, "x".repeat(200), round * 100 + i);
        }
        tree.flush_active_memtable(0)?;

        // Compact multiple times per round to cascade L0→L1→L2
        for _ in 0..10 {
            tree.compact(Arc::new(Leveled::default()), u64::MAX)?;
        }
    }

    // Data must be fully readable after cross-device compactions
    for round in 0u64..5 {
        for i in 0u64..10 {
            let key = format!("r{round:02}k{i:04}");
            assert!(
                tree.get(&key, lsm_tree::SeqNo::MAX)?.is_some(),
                "key {key} missing after leveled cross-device compaction"
            );
        }
    }

    // Cold tier should have tables (data pushed past L1)
    let cold = count_table_files(&dir.path().join("primary").join("tables"));
    assert!(
        cold > 0,
        "expected tables in cold tier after repeated leveled compaction"
    );

    Ok(())
}

// Orphaned table files in a routed tier directory are cleaned up via the Fs
// trait during recovery (not std::fs).
#[test]
fn recovery_cleans_orphaned_tables_in_routed_tier() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Phase 1: create a tree and flush data
    {
        let config = two_tier_config(dir.path());
        let tree = config.open()?;
        tree.insert("x", "val", 0);
        tree.flush_active_memtable(0)?;
    }

    // Plant an orphan file in the hot tier tables directory
    let hot_tables = dir.path().join("hot").join("tables");
    let orphan_path = hot_tables.join("999999");
    // Write a minimal file (non-empty so it's a valid "table file" by name)
    std::fs::write(&orphan_path, b"orphan")?;
    assert!(orphan_path.exists());

    // Phase 2: reopen — recovery should delete the orphan
    {
        let config = two_tier_config(dir.path());
        let _tree = config.open()?;
    }

    assert!(
        !orphan_path.exists(),
        "orphaned table file should be cleaned up during recovery"
    );

    Ok(())
}

// create_new creates tables/ directories for all level routes.
#[test]
fn create_new_creates_all_tier_directories() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = three_tier_config(dir.path());
    let _tree = config.open()?;

    assert!(dir.path().join("hot").join("tables").exists());
    assert!(dir.path().join("warm").join("tables").exists());
    assert!(dir.path().join("primary").join("tables").exists());

    Ok(())
}

// Recovery skips unexpected subdirectories in tables/ instead of panicking.
#[test]
fn recovery_skips_unexpected_directory_in_tables_folder() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Phase 1: create tree and flush
    {
        let config = two_tier_config(dir.path());
        let tree = config.open()?;
        tree.insert("k", "v", 0);
        tree.flush_active_memtable(0)?;
    }

    // Plant a subdirectory in the hot tables folder
    let hot_tables = dir.path().join("hot").join("tables");
    std::fs::create_dir_all(hot_tables.join("unexpected_subdir"))?;

    // Phase 2: reopen should succeed (skip the dir, not panic)
    {
        let config = two_tier_config(dir.path());
        let tree = config.open()?;
        assert_eq!(
            tree.get("k", lsm_tree::SeqNo::MAX)?.map(|v| v.to_vec()),
            Some(b"v".to_vec()),
        );
    }

    Ok(())
}

// Debug formatting works for LevelRoute.
#[test]
fn level_route_debug_format() {
    let route = LevelRoute {
        levels: 0..3,
        path: "/mnt/nvme/db".into(),
        fs: Arc::new(StdFs),
    };
    let dbg = format!("{route:?}");
    assert!(dbg.contains("LevelRoute"));
    assert!(dbg.contains("0..3"));
    assert!(dbg.contains("/mnt/nvme/db"));
}

// Reopen tree on fresh routed path that doesn't exist yet (recovery creates it).
#[test]
fn recovery_creates_missing_routed_tables_dir() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Phase 1: create with primary only (no routes)
    {
        let config = Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        );
        let tree = config.open()?;
        tree.insert("a", "val", 0);
        tree.flush_active_memtable(0)?;
    }

    // Phase 2: reopen with routes — routed dirs don't exist yet, recovery creates them
    {
        let config = Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .level_routes(vec![LevelRoute {
            levels: 0..3,
            path: dir.path().join("new_hot"),
            fs: Arc::new(StdFs),
        }]);
        let tree = config.open()?;
        // Data from primary should still be found
        assert_eq!(
            tree.get("a", lsm_tree::SeqNo::MAX)?.map(|v| v.to_vec()),
            Some(b"val".to_vec()),
        );
        // New routed dir should have been created
        assert!(dir.path().join("new_hot").join("tables").exists());
    }

    Ok(())
}

#[test]
fn reopen_missing_route_returns_route_mismatch() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Phase 1: write data with hot tier at L0-L1
    {
        let config = three_tier_config(dir.path());
        let tree = config.open()?;

        tree.insert("a", "value_a", 0);
        tree.insert("b", "value_b", 1);
        tree.flush_active_memtable(0)?;
        // Tables now live in the hot tier directory
    }

    // Phase 2: reopen WITHOUT the hot tier route — tables are unreachable
    {
        let config = Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .level_routes(vec![
            // Only warm tier; hot tier (0..2) is missing
            LevelRoute {
                levels: 2..5,
                path: dir.path().join("warm"),
                fs: Arc::new(StdFs),
            },
        ]);

        match config.open() {
            Err(lsm_tree::Error::RouteMismatch { expected, found }) => {
                assert!(expected > found, "expected={expected} found={found}");
            }
            Err(e) => panic!("expected RouteMismatch, got: {e:?}"),
            Ok(_) => panic!("expected RouteMismatch error, but open succeeded"),
        }
    }

    Ok(())
}

#[test]
fn missing_table_without_routes_returns_unrecoverable() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Phase 1: write data without level_routes
    {
        let config = Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        );
        let tree = config.open()?;

        tree.insert("a", "value_a", 0);
        tree.insert("b", "value_b", 1);
        tree.flush_active_memtable(0)?;
        // A later flush: the deleted table is not one the log's last edit
        // added, which recovery takes back when its file is not on disk.
        let first = earliest_table(&dir.path().join("primary").join("tables"))?;
        tree.insert("c", "value_c", 2);
        tree.flush_active_memtable(0)?;
        // Named in the manifest, so the deleted file is one it expects.
        tree.persist_flushes()?;

        // Phase 2: delete a table file to simulate corruption
        drop(tree);
        std::fs::remove_file(first)?;
    }

    // Phase 3: reopen without routes — should get Unrecoverable, not RouteMismatch
    {
        let config = Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        );

        match config.open() {
            Err(lsm_tree::Error::Unrecoverable) => {}
            Err(e) => panic!("expected Unrecoverable, got: {e:?}"),
            Ok(_) => panic!("expected Unrecoverable error, but open succeeded"),
        }
    }

    Ok(())
}

#[test]
fn deleted_sst_with_routes_configured_returns_unrecoverable() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    // Phase 1: write data WITH routes — tables go to hot tier
    {
        let config = three_tier_config(dir.path());
        let tree = config.open()?;

        tree.insert("a", "value_a", 0);
        tree.insert("b", "value_b", 1);
        tree.flush_active_memtable(0)?;
        // A later flush: the deleted table is not one the log's last edit
        // added, which recovery takes back when its file is not on disk.
        let first = earliest_table(&dir.path().join("hot").join("tables"))?;
        tree.insert("c", "value_c", 2);
        tree.flush_active_memtable(0)?;
        // Named in the manifest, so the deleted file is one it expects.
        tree.persist_flushes()?;

        // Phase 2: delete a table file from the hot tier (simulates corruption)
        drop(tree);
        std::fs::remove_file(first)?;
    }

    // Phase 3: reopen WITH THE SAME routes — L0 is covered by hot route,
    // so the missing table is corruption, NOT a route mismatch
    {
        let config = three_tier_config(dir.path());

        match config.open() {
            Err(lsm_tree::Error::Unrecoverable) => {}
            Err(lsm_tree::Error::RouteMismatch { expected, found }) => {
                panic!(
                    "BUG: got RouteMismatch(expected={expected}, found={found}) \
                     but the table was deleted from a covered route — \
                     should be Unrecoverable"
                );
            }
            Err(e) => panic!("expected Unrecoverable, got: {e:?}"),
            Ok(_) => panic!("expected Unrecoverable error, but open succeeded"),
        }
    }

    Ok(())
}

#[test]
fn mixed_missing_covered_and_uncovered_returns_unrecoverable() -> lsm_tree::Result<()> {
    use lsm_tree::compaction::PullDown;

    let dir = tempfile::tempdir()?;

    // Phase 1: create tables at DIFFERENT levels:
    // - Compact one table to L3 (warm tier, 2..5)
    // - Leave one table at L0 (hot tier, 0..2)
    {
        let config = three_tier_config(dir.path());
        let tree = config.open()?;

        // First write → flush to L0 → compact to L3 (warm tier)
        tree.insert("a", "value_a", 0);
        tree.flush_active_memtable(0)?;
        tree.compact(Arc::new(PullDown(0, 3)), 1)?;

        // Second write → flush to L0 (stays in hot tier)
        tree.insert("b", "value_b", 2);
        tree.flush_active_memtable(0)?;
    }

    // Verify: warm tier has tables, hot tier has tables
    let warm_tables = dir.path().join("warm").join("tables");
    let hot_tables = dir.path().join("hot").join("tables");
    assert!(
        !table_files(&warm_tables)?.is_empty(),
        "warm tier should have at least one table"
    );
    assert!(
        !table_files(&hot_tables)?.is_empty(),
        "hot tier should have at least one table"
    );

    // Phase 2: delete a table from warm tier (covered by warm route 2..5)
    let table = table_files(&warm_tables)?
        .into_iter()
        .next()
        .expect("expected to delete at least one warm table");
    std::fs::remove_file(table)?;

    // Phase 3: reopen WITHOUT hot route (0..2 removed), WITH warm route (2..5)
    // - Warm table deleted → missing on covered level (corruption)
    // - Hot table unreachable → missing on uncovered level (route mismatch)
    // Mixed: at least one on a covered level → Unrecoverable
    {
        let config = Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .level_routes(vec![LevelRoute {
            levels: 2..5,
            path: dir.path().join("warm"),
            fs: Arc::new(StdFs),
        }]);

        match config.open() {
            Err(lsm_tree::Error::Unrecoverable) => {}
            Err(lsm_tree::Error::RouteMismatch { expected, found }) => {
                panic!(
                    "BUG: got RouteMismatch(expected={expected}, found={found}) \
                     but at least one missing table is on a covered level"
                );
            }
            Err(e) => panic!("expected Unrecoverable, got: {e:?}"),
            Ok(_) => panic!("expected error, but open succeeded"),
        }
    }

    Ok(())
}

#[test]
#[should_panic(expected = "empty or inverted level route range")]
fn empty_range_panics() {
    let _config = Config::new(
        "/tmp/test",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .level_routes(vec![LevelRoute {
        levels: 3..3, // empty
        path: "/a".into(),
        fs: Arc::new(StdFs),
    }]);
}

#[test]
#[should_panic(expected = "overlapping level routes")]
fn overlapping_routes_panic() {
    let _config = Config::new(
        "/tmp/test",
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .level_routes(vec![
        LevelRoute {
            levels: 0..3,
            path: "/a".into(),
            fs: Arc::new(StdFs),
        },
        LevelRoute {
            levels: 2..5, // overlaps with 0..3
            path: "/b".into(),
            fs: Arc::new(StdFs),
        },
    ]);
}

/// A ROUTED tree's `Unrecoverable` must not be auto-repaired: route
/// provenance is not persisted, so a missing routed table is indistinguishable
/// from a same-level route path change (or a temporarily unmounted tier), and
/// a rebuild would commit a manifest omitting every SST still sitting on the
/// old route — the next open then sweeps them as orphans. The operator
/// verifies the route configuration and invokes `repair` explicitly.
#[test]
fn open_or_repair_propagates_a_routed_missing_table() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    {
        let tree = three_tier_config(dir.path()).open()?;
        tree.insert("a", "value_a", 1);
        tree.flush_active_memtable(0)?;
        // A later flush: the lost table is not one the log's last edit added,
        // which recovery takes back when its file is not on disk.
        let first = earliest_table(&dir.path().join("hot").join("tables"))?;
        tree.insert("b", "value_b", 2);
        tree.flush_active_memtable(0)?;
        // Named in the manifest, so the lost file is one it expects.
        tree.persist_flushes()?;

        // The hot tier "loses" its table, indistinguishable from the tier being
        // remounted elsewhere or the route path having changed.
        drop(tree);
        std::fs::remove_file(first)?;
    }

    let manifest_names = || -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir.path().join("primary"))
            .expect("read dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|n| {
                n.strip_prefix('v')
                    .or_else(|| n.strip_prefix("edits-"))
                    .is_some_and(|rest| rest.parse::<u64>().is_ok())
            })
            .collect();
        names.sort();
        names
    };
    let before = manifest_names();

    let result = three_tier_config(dir.path())
        .open_or_repair(lsm_tree::RepairPolicy::default().salvage(true));
    assert!(
        matches!(result, Err(lsm_tree::Error::Unrecoverable)),
        "a routed missing table is ambiguous and must propagate: {:?}",
        result.map(|_| "opened"),
    );
    assert_eq!(
        before,
        manifest_names(),
        "an auto-repair would have rewritten the manifest generation",
    );
    Ok(())
}

/// A tree whose manifest is gone while its tables live only in a route is not
/// a fresh directory: opening it refuses instead of creating an empty tree
/// over them, which would leave the routed tables unreferenced and have a
/// later open sweep them as orphans.
#[test]
fn open_refuses_a_lost_manifest_over_routed_tables() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let tree = three_tier_config(dir.path()).open()?;
        tree.insert("a", "value_a", 1);
        tree.flush_active_memtable(0)?;
    }
    let hot_tables = dir.path().join("hot").join("tables");
    let routed = || -> std::io::Result<usize> { Ok(table_files(&hot_tables)?.len()) };
    assert_eq!(routed()?, 1, "the flush wrote its table to the hot route");
    assert_eq!(
        std::fs::read_dir(dir.path().join("primary").join("tables"))?.count(),
        0,
        "nothing lies in the primary tables folder"
    );
    for entry in std::fs::read_dir(dir.path().join("primary"))? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name
            .strip_prefix('v')
            .or_else(|| name.strip_prefix("edits-"))
            .is_some_and(|rest| rest.parse::<u64>().is_ok())
        {
            std::fs::remove_file(entry.path())?;
        }
    }

    assert!(
        three_tier_config(dir.path()).open().is_err(),
        "a lost manifest over routed tables must not open as a new tree"
    );
    assert_eq!(routed()?, 1, "the routed table survives the refused open");
    Ok(())
}

/// A failed post-commit sweep can leave an INTACT copy of a routed table's id
/// in a folder scanned earlier. Opening proves structure, not generation, so
/// without a digest check the stale twin wins on scan order and normal reads
/// return superseded values.
#[test]
fn a_stale_twin_in_an_earlier_folder_loses_to_the_manifest_digest() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let other = tempfile::tempdir()?;

    {
        let tree = three_tier_config(dir.path()).open()?;
        tree.insert("a", "fresh", 1);
        tree.flush_active_memtable(0)?;
    }
    // A same-id table holding a DIFFERENT generation: an independent tree
    // starts its table counter at the same place.
    {
        let tree = three_tier_config(other.path()).open()?;
        tree.insert("a", "stale", 1);
        tree.flush_active_memtable(0)?;
    }

    let routed = |base: &std::path::Path| -> std::path::PathBuf {
        table_files(&base.join("hot").join("tables"))
            .expect("read hot tier")
            .into_iter()
            .next()
            .expect("the flush wrote a routed table")
    };
    let twin = routed(other.path());
    let id = twin.file_name().expect("table file name").to_owned();
    // The primary folder is scanned BEFORE the routes, so this copy is the
    // first sighting of the id.
    std::fs::copy(&twin, dir.path().join("primary").join("tables").join(&id))?;

    let tree = three_tier_config(dir.path()).open()?;
    assert_eq!(
        tree.get("a", lsm_tree::SeqNo::MAX)?.as_deref(),
        Some(&b"fresh"[..]),
        "the copy the manifest digested must win over scan order",
    );
    Ok(())
}

/// A displaced copy can have readable metadata and an unreadable data extent:
/// it opens, then its digest read fails. Ending the scan there lets a damaged
/// copy permanently block the intact one a folder over, which is the very
/// cleanup-failure outage the routed-copy retry exists to survive.
#[test_log::test]
fn a_damaged_duplicate_does_not_block_the_intact_routed_copy() -> lsm_tree::Result<()> {
    use lsm_tree::fs::{Fault, FaultFs, FaultOp, FaultRule, Fs, MemFs};

    // The engine canonicalises every configured path (`Config::new` and
    // `level_routes` alike), so a bare "/…" root names a different key than the
    // one it creates wherever an absolute path carries a prefix. Canonicalise
    // here too, so the fixture and the engine address the same directories.
    let base = std::path::absolute("/db_damaged_duplicate").expect("absolute base");
    let base = base.as_path();
    let mem = MemFs::new();
    let faulty = Arc::new(FaultFs::new(mem.clone()));
    let injector = faulty.injector();

    let config = |fs: Arc<dyn Fs>| {
        Config::new(
            base,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .with_shared_fs(Arc::clone(&fs))
        .level_routes(vec![LevelRoute {
            levels: 0..2,
            path: base.join("hot"),
            fs,
        }])
    };

    {
        let tree = config(Arc::new(mem.clone())).open()?;
        tree.insert("a", "authoritative", 1);
        tree.flush_active_memtable(0)?;
    }

    // The flush routed the table to the hot tier; plant a byte-identical twin
    // in the primary folder, which is scanned FIRST.
    let hot_tables = base.join("hot").join("tables");
    let twin = mem
        .read_dir(&hot_tables)?
        .into_iter()
        .find(|e| !e.is_dir)
        .expect("the flush wrote a routed table")
        .path;
    let displaced = base
        .join("tables")
        .join(twin.file_name().expect("table file name"));
    mem.hard_link(&twin, &displaced)?;

    // Metadata still parses, but the copy cannot be read through for its
    // digest: the shape a localized unreadable extent leaves behind.
    // The SECOND open of this copy is the digest's: recovery opens it first and
    // parses cleanly, then the digest reopens it to stream the file. Faulting
    // the first open instead would exercise the recover-failure path, which is
    // already covered, and the test would pass without proving anything.
    injector.arm(
        FaultRule::new(
            FaultOp::Open,
            Fault::Error(lsm_tree::io::ErrorKind::InvalidData),
        )
        .on_path(displaced.display().to_string())
        .skip(1),
    );

    let tree = config(faulty).open()?;
    assert_eq!(
        tree.get("a", lsm_tree::SeqNo::MAX)?.as_deref(),
        Some(&b"authoritative"[..]),
        "the intact routed copy must still be found and served",
    );
    Ok(())
}

/// A copy rejected by the digest must not survive the open. Left on disk, it
/// becomes the ONLY sighting of its id once the authoritative route is removed
/// or temporarily unmounted: arbitration is then skipped and the stale
/// generation is served instead of the missing route being reported.
#[test]
fn a_rejected_routed_copy_is_swept_once_a_winner_is_found() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let other = tempfile::tempdir()?;

    {
        let tree = three_tier_config(dir.path()).open()?;
        tree.insert("a", "fresh", 1);
        tree.flush_active_memtable(0)?;
    }
    {
        let tree = three_tier_config(other.path()).open()?;
        tree.insert("a", "stale", 1);
        tree.flush_active_memtable(0)?;
    }

    let routed = |base: &std::path::Path| -> std::path::PathBuf {
        table_files(&base.join("hot").join("tables"))
            .expect("read hot tier")
            .into_iter()
            .next()
            .expect("the flush wrote a routed table")
    };
    let twin = routed(other.path());
    let id = twin.file_name().expect("table file name").to_owned();
    let displaced = dir.path().join("primary").join("tables").join(&id);
    std::fs::copy(&twin, &displaced)?;

    let tree = three_tier_config(dir.path()).open()?;
    assert_eq!(
        tree.get("a", lsm_tree::SeqNo::MAX)?.as_deref(),
        Some(&b"fresh"[..]),
        "the copy the manifest digested wins",
    );
    assert!(
        !displaced.exists(),
        "the rejected copy must be swept, or a later open with the winning route \
         absent would serve it as the only sighting",
    );
    Ok(())
}

/// Route provenance is NOT persisted, so a configuration without
/// `level_routes` cannot prove the store was never routed. Reopening a routed
/// tree with the routes accidentally omitted therefore looks exactly like a
/// corrupt store: only the primary folder is scanned and the manifest's
/// off-route SSTs are missing. Auto-repair must not act on that: it would
/// commit a manifest omitting every table still sitting on the unscanned
/// tiers, which the next open then sweeps as orphans.
#[test]
fn open_or_repair_refuses_when_omitted_routes_cannot_be_ruled_out() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;

    {
        let tree = three_tier_config(dir.path()).open()?;
        tree.insert("a", "value_a", 1);
        tree.flush_active_memtable(0)?;
    }
    let hot_tables = dir.path().join("hot").join("tables");
    let routed: Vec<std::path::PathBuf> = std::fs::read_dir(&hot_tables)?
        .map(|e| e.expect("entry").path())
        .filter(|p| p.is_file())
        .collect();
    assert!(!routed.is_empty(), "the flush wrote a routed table");

    // The SAME tree, reopened with the routes left out of the configuration.
    let no_routes = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
    };
    let result = no_routes().open_or_repair(lsm_tree::RepairPolicy::default().salvage(true));
    assert!(
        result.is_err(),
        "an ambiguous failure must be reported, not repaired away: {:?}",
        result.map(|_| "opened"),
    );
    for path in &routed {
        assert!(
            path.try_exists()?,
            "the off-route table must survive: {}",
            path.display(),
        );
    }

    // With the routes back, the tree opens without any repair at all.
    let (_, repaired) =
        three_tier_config(dir.path()).open_or_repair(lsm_tree::RepairPolicy::default())?;
    assert!(
        repaired.is_none(),
        "the store was healthy all along; only the configuration was wrong",
    );
    Ok(())
}

/// How a [`CountingFs`] answers a batched read. Only the batched entry point is
/// affected; every other operation delegates, so a tree stays usable and the
/// serial read path still works while the batched one misbehaves.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum BatchedBehaviour {
    /// Delegate to the real backend.
    Serve,
    /// Fail the call.
    Fail,
    /// Report success without writing anything — the "lazy implementation"
    /// the `BlockBuf` fill count exists to catch.
    ClaimSuccessWithoutFilling,
}

/// A backend that counts the batched reads it is asked to perform, delegating
/// everything else to [`StdFs`]. Two of them, one on the primary and one on a
/// route, say which backend a read was actually submitted to; the behaviour
/// switch makes the batched path fail on demand.
#[derive(Debug)]
struct CountingFs {
    inner: StdFs,
    batched: Arc<std::sync::atomic::AtomicUsize>,
    /// Bytes the batched reads asked for, whatever the call then returned.
    asked: Arc<std::sync::atomic::AtomicU64>,
    behaviour: Arc<std::sync::Mutex<BatchedBehaviour>>,
}

/// A backend, its batched-read counters, and the switch controlling how it
/// answers those reads.
struct CountingHandles {
    fs: Arc<dyn lsm_tree::fs::Fs>,
    batched: Arc<std::sync::atomic::AtomicUsize>,
    asked: Arc<std::sync::atomic::AtomicU64>,
    behaviour: Arc<std::sync::Mutex<BatchedBehaviour>>,
}

impl CountingHandles {
    fn calls(&self) -> usize {
        self.batched.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Bytes asked of this backend through batched reads since the last reset.
    #[cfg_attr(
        not(feature = "metrics"),
        expect(
            dead_code,
            reason = "only the metrics-gated batched-read tests read it"
        )
    )]
    fn asked(&self) -> u64 {
        self.asked.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn reset(&self) {
        self.batched.store(0, std::sync::atomic::Ordering::Relaxed);
        self.asked.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    fn behave(&self, how: BatchedBehaviour) {
        *self
            .behaviour
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = how;
    }
}

impl CountingFs {
    /// A backend and the counter reading its batched-read calls.
    fn paired() -> (
        Arc<dyn lsm_tree::fs::Fs>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let handles = Self::handles();
        (handles.fs, handles.batched)
    }

    /// The same backend, with the behaviour switch exposed too.
    fn handles() -> CountingHandles {
        let batched = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let asked = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let behaviour = Arc::new(std::sync::Mutex::new(BatchedBehaviour::Serve));
        let fs = Arc::new(Self {
            inner: StdFs,
            batched: Arc::clone(&batched),
            asked: Arc::clone(&asked),
            behaviour: Arc::clone(&behaviour),
        });
        CountingHandles {
            fs,
            batched,
            asked,
            behaviour,
        }
    }
}

impl lsm_tree::fs::Fs for CountingFs {
    fn read_blocks_batched(
        &self,
        reqs: &mut [lsm_tree::fs::BlockRead<'_>],
    ) -> lsm_tree::io::Result<()> {
        self.batched
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let asked: usize = reqs.iter().map(|r| r.buf.capacity()).sum();
        self.asked
            .fetch_add(asked as u64, std::sync::atomic::Ordering::Relaxed);
        let behaviour = *self
            .behaviour
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match behaviour {
            BatchedBehaviour::Serve => self.inner.read_blocks_batched(reqs),
            BatchedBehaviour::Fail => Err(lsm_tree::io::Error::new(
                lsm_tree::io::ErrorKind::PermissionDenied,
                "batched read refused by the test backend",
            )),
            // Every destination is left exactly as it arrived.
            BatchedBehaviour::ClaimSuccessWithoutFilling => Ok(()),
        }
    }

    fn open(
        &self,
        path: &std::path::Path,
        opts: &lsm_tree::fs::FsOpenOptions,
    ) -> lsm_tree::io::Result<Box<dyn lsm_tree::fs::FsFile>> {
        // Lends no descriptor, or bytes the page cache holds would be read
        // through it, past the count.
        lsm_tree::fs::FaultFs::new(self.inner).open(path, opts)
    }

    fn create_dir_all(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.create_dir_all(path)
    }

    fn read_dir(
        &self,
        path: &std::path::Path,
    ) -> lsm_tree::io::Result<Vec<lsm_tree::fs::FsDirEntry>> {
        self.inner.read_dir(path)
    }

    fn remove_file(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.remove_file(path)
    }

    fn remove_dir_all(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.remove_dir_all(path)
    }

    fn rename(&self, from: &std::path::Path, to: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.rename(from, to)
    }

    fn metadata(&self, path: &std::path::Path) -> lsm_tree::io::Result<lsm_tree::fs::FsMetadata> {
        self.inner.metadata(path)
    }

    fn sync_directory(&self, path: &std::path::Path) -> lsm_tree::io::Result<()> {
        self.inner.sync_directory(path)
    }

    fn exists(&self, path: &std::path::Path) -> lsm_tree::io::Result<bool> {
        self.inner.exists(path)
    }
}

/// A routed level's tables are opened through the route's backend, so its reads
/// belong to that backend too. Submitting them to the primary's instead loses
/// whatever the route was provisioned for — a ring, a device queue, a cache —
/// and does so silently, since the handles still read correctly.
#[test]
fn a_routed_level_reads_through_its_own_backend() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let (primary_fs, primary_batched) = CountingFs::paired();
    let (routed_fs, routed_batched) = CountingFs::paired();

    let config = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&primary_fs))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .level_routes(vec![LevelRoute {
            levels: 0..7,
            path: dir.path().join("routed"),
            fs: Arc::clone(&routed_fs),
        }])
    };

    // Enough keys to span several 4 KiB data blocks, so the level prewarm has
    // more than one cold block to fetch (it declines below two).
    {
        let tree = config().open()?;
        for i in 0..400u32 {
            tree.insert(format!("key{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Reopened: a fresh block cache, so the read below is cold and the prewarm
    // actually has work to submit.
    let tree = config().open()?;
    primary_batched.store(0, std::sync::atomic::Ordering::Relaxed);
    routed_batched.store(0, std::sync::atomic::Ordering::Relaxed);

    // Keys spread across the table so the batch spans several blocks. More than
    // two, or multi_get takes the per-key path instead.
    let keys: Vec<String> = (0..8).map(|i| format!("key{:05}", i * 50)).collect();
    let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
    assert!(
        values.iter().all(Option::is_some),
        "every key was written, so every key must resolve",
    );

    let on_route = routed_batched.load(std::sync::atomic::Ordering::Relaxed);
    let on_primary = primary_batched.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        on_route > 0,
        "the level's tables live on the route, so its batched reads must be \
         submitted to the route's backend (route saw {on_route}, primary saw \
         {on_primary})",
    );
    assert_eq!(
        on_primary, 0,
        "the primary backend holds none of these tables and must see none of \
         their reads (route saw {on_route}, primary saw {on_primary})",
    );
    Ok(())
}

/// The same rule on the OTHER read path. When a level's cold working set is
/// too large to warm without thrashing the cache, the multi-get resolves it by
/// reading blocks into a scratch instead — a second batched-read call site,
/// which must resolve its backend the same way.
#[test]
fn a_routed_level_reads_through_its_own_backend_on_the_chunked_path() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let (primary_fs, primary_batched) = CountingFs::paired();
    let (routed_fs, routed_batched) = CountingFs::paired();

    let config = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&primary_fs))
        // A cache far too small to hold the level's cold blocks, so the prewarm
        // declines and the chunked read-into-scratch path runs instead.
        .use_cache(Arc::new(lsm_tree::Cache::with_capacity_bytes(8 * 1_024)))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .level_routes(vec![LevelRoute {
            levels: 0..7,
            path: dir.path().join("routed"),
            fs: Arc::clone(&routed_fs),
        }])
    };

    {
        let tree = config().open()?;
        for i in 0..2_000u32 {
            tree.insert(format!("key{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let tree = config().open()?;
    primary_batched.store(0, std::sync::atomic::Ordering::Relaxed);
    routed_batched.store(0, std::sync::atomic::Ordering::Relaxed);

    // Enough keys, spread widely enough, that their cold blocks exceed half the
    // cache — the condition that sends the level down the chunked path.
    let keys: Vec<String> = (0..64).map(|i| format!("key{:05}", i * 31)).collect();
    let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
    assert!(
        values.iter().all(Option::is_some),
        "every key was written, so every key must resolve",
    );

    let on_route = routed_batched.load(std::sync::atomic::Ordering::Relaxed);
    let on_primary = primary_batched.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        on_route > 0,
        "the chunked path reads the same routed tables and must submit to the \
         route's backend (route saw {on_route}, primary saw {on_primary})",
    );
    assert_eq!(
        on_primary, 0,
        "the primary holds none of these tables (route saw {on_route}, primary \
         saw {on_primary})",
    );
    Ok(())
}

/// A read failure on the chunked path is surfaced, not swallowed. The prewarm
/// is best-effort and hides its own failures behind the serial resolve; the
/// chunked resolve is authoritative and must propagate. Asserting this also
/// proves the chunked path is the one running — a swallowed error would mean
/// the read had gone through the prewarm instead.
#[test]
fn a_read_failure_on_the_chunked_path_reaches_the_caller() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let injector = Arc::new(lsm_tree::fs::FaultInjector::new());
    let routed_fs: Arc<dyn lsm_tree::fs::Fs> = Arc::new(lsm_tree::fs::FaultFs::with_injector(
        StdFs,
        Arc::clone(&injector),
    ));

    let config = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .use_cache(Arc::new(lsm_tree::Cache::with_capacity_bytes(8 * 1_024)))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .level_routes(vec![LevelRoute {
            levels: 0..7,
            path: dir.path().join("routed"),
            fs: Arc::clone(&routed_fs),
        }])
    };

    {
        let tree = config().open()?;
        for i in 0..2_000u32 {
            tree.insert(format!("key{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let tree = config().open()?;
    // Armed only now, so opening the tree (which reads its metadata) is not
    // what fails.
    injector.arm(lsm_tree::fs::FaultRule::new(
        lsm_tree::fs::FaultOp::ReadAt,
        lsm_tree::fs::Fault::Error(lsm_tree::io::ErrorKind::PermissionDenied),
    ));

    let keys: Vec<String> = (0..64).map(|i| format!("key{:05}", i * 31)).collect();
    let err = tree
        .multi_get(&keys, lsm_tree::SeqNo::MAX)
        .expect_err("a failing read on the authoritative path must surface");
    assert!(
        matches!(
            &err,
            lsm_tree::Error::Io(io_err)
                if io_err.kind() == lsm_tree::io::ErrorKind::PermissionDenied,
        ),
        "expected the injected read failure, got {err:?}",
    );
    Ok(())
}

/// The other direction of the same rule: an unrouted tree must keep submitting
/// to the primary. A per-level lookup that resolved wrongly in this direction
/// would send reads to a backend the configuration never named.
#[test]
fn an_unrouted_tree_still_reads_through_the_primary() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let (primary_fs, primary_batched) = CountingFs::paired();

    let config = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&primary_fs))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    };

    {
        let tree = config().open()?;
        for i in 0..400u32 {
            tree.insert(format!("key{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let tree = config().open()?;
    primary_batched.store(0, std::sync::atomic::Ordering::Relaxed);

    let keys: Vec<String> = (0..8).map(|i| format!("key{:05}", i * 50)).collect();
    let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
    assert!(values.iter().all(Option::is_some));
    assert!(
        primary_batched.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "with no route to resolve to, the primary is the backend that holds \
         the tables and must receive their batched reads",
    );
    Ok(())
}

/// Routes may be reassigned on reopen as long as the old folder stays covered,
/// and recovery then keeps each table on the backend whose folder it was found
/// in. A table's reads belong to THAT backend, not to whichever one the new
/// map names for its level — the two are no longer the same after a
/// reassignment, and only the first one holds the file.
#[test]
fn a_reassigned_route_reads_each_table_where_recovery_found_it() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let (primary_fs, primary_batched) = CountingFs::paired();
    let (other_fs, other_batched) = CountingFs::paired();

    // First open: no route, so the flush lands on the primary.
    let base = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&primary_fs))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    };
    {
        let tree = base().open()?;
        for i in 0..400u32 {
            tree.insert(format!("key{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    // Reopen with L0 newly routed elsewhere. The primary folder stays covered
    // (it is still the fallback for every other level), so the tables written
    // above are recovered from it and keep its backend.
    let tree = base()
        .level_routes(vec![LevelRoute {
            levels: 0..1,
            path: dir.path().join("other"),
            fs: Arc::clone(&other_fs),
        }])
        .open()?;
    primary_batched.store(0, std::sync::atomic::Ordering::Relaxed);
    other_batched.store(0, std::sync::atomic::Ordering::Relaxed);

    let keys: Vec<String> = (0..8).map(|i| format!("key{:05}", i * 50)).collect();
    let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
    assert!(
        values.iter().all(Option::is_some),
        "every key was written, so every key must resolve",
    );

    let on_primary = primary_batched.load(std::sync::atomic::Ordering::Relaxed);
    let on_other = other_batched.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        on_primary > 0,
        "the tables live on the primary, where recovery found them (primary saw \
         {on_primary}, new route saw {on_other})",
    );
    assert_eq!(
        on_other, 0,
        "the newly assigned route holds none of these tables and must see none \
         of their reads (primary saw {on_primary}, new route saw {on_other})",
    );
    Ok(())
}

/// After a route reassignment a single level can hold tables recovered from
/// two different backends. Each group must reach its own: one submission per
/// backend, not one submission to whichever backend happens to be first.
#[test]
fn a_level_split_across_two_backends_submits_to_both() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let primary = CountingFs::handles();
    let other = CountingFs::handles();

    let unrouted = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&primary.fs))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    };
    let routed = || {
        unrouted().level_routes(vec![LevelRoute {
            levels: 0..1,
            path: dir.path().join("other"),
            fs: Arc::clone(&other.fs),
        }])
    };

    // First half lands on the primary (no route yet)...
    {
        let tree = unrouted().open()?;
        for i in 0..400u32 {
            tree.insert(format!("a{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    // ...the second half on the newly routed folder, same level.
    {
        let tree = routed().open()?;
        for i in 0..400u32 {
            tree.insert(format!("b{i:05}"), vec![b'v'; 64], u64::from(1_000 + i));
        }
        tree.flush_active_memtable(0)?;
    }

    let tree = routed().open()?;
    primary.reset();
    other.reset();

    // Keys from both halves, so the level's plan spans both backends.
    let mut keys: Vec<String> = (0..6).map(|i| format!("a{:05}", i * 60)).collect();
    keys.extend((0..6).map(|i| format!("b{:05}", i * 60)));
    let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
    assert!(
        values.iter().all(Option::is_some),
        "every key was written, so every key must resolve",
    );

    assert!(
        primary.calls() > 0 && other.calls() > 0,
        "both backends hold tables on this level and both must be submitted to \
         (primary saw {}, route saw {})",
        primary.calls(),
        other.calls(),
    );
    Ok(())
}

/// The prewarm is best-effort by contract: it populates the cache and the
/// serial resolve answers. A backend that refuses the batched read must
/// therefore cost nothing but the warming — the query still resolves.
#[test]
fn a_failed_prewarm_still_answers_the_query() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let primary = CountingFs::handles();

    let config = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&primary.fs))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    };

    {
        let tree = config().open()?;
        for i in 0..400u32 {
            tree.insert(format!("key{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let keys: Vec<String> = (0..8).map(|i| format!("key{:05}", i * 50)).collect();

    for behaviour in [
        BatchedBehaviour::Fail,
        BatchedBehaviour::ClaimSuccessWithoutFilling,
    ] {
        // A fresh tree per case: the first query's serial resolve leaves the
        // blocks cached, and a warm level has nothing left to prewarm.
        let tree = config().open()?;
        primary.behave(behaviour);
        primary.reset();
        let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
        assert!(
            values.iter().all(Option::is_some),
            "a {behaviour:?} batched read must not change the answer — the \
             serial resolve reads authoritatively",
        );
        assert!(
            primary.calls() > 0,
            "the prewarm did attempt a batched read ({behaviour:?})",
        );
    }
    Ok(())
}

/// A level too large to keep in the cache, read in chunks, is answered all the
/// same when the backend misbehaves: one that refuses the batched read, and one
/// that claims success without writing the bytes. The level is read serially
/// then, block by block, and never skipped for a lower one.
#[test]
fn a_misbehaving_backend_on_a_large_level_still_answers_the_query() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let primary = CountingFs::handles();

    let config = || {
        Config::new(
            dir.path().join("primary"),
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_shared_fs(Arc::clone(&primary.fs))
        // Too small to warm, so the chunked path runs.
        .use_cache(Arc::new(lsm_tree::Cache::with_capacity_bytes(8 * 1_024)))
        .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
    };

    {
        let tree = config().open()?;
        for i in 0..2_000u32 {
            tree.insert(format!("key{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }

    let keys: Vec<String> = (0..64).map(|i| format!("key{:05}", i * 31)).collect();
    for behaviour in [
        BatchedBehaviour::Fail,
        BatchedBehaviour::ClaimSuccessWithoutFilling,
    ] {
        let tree = config().open()?;
        primary.behave(behaviour);
        primary.reset();
        let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
        assert!(
            values.iter().all(Option::is_some),
            "a {behaviour:?} batched read must not change the answer",
        );
        assert!(
            primary.calls() > 0,
            "the batched read was attempted ({behaviour:?})",
        );
    }
    Ok(())
}

/// Writes one level whose tables live on two backends: the first half through
/// the primary, the second through a route added afterwards. Index and filter
/// blocks are pinned at open, so a lookup's only reads are data blocks and
/// the byte counter can be compared with what the backends were asked for.
#[cfg(feature = "metrics")]
fn split_level(
    dir: &std::path::Path,
    primary: &CountingHandles,
    other: &CountingHandles,
    cache_bytes: u64,
    rows: u32,
) -> lsm_tree::Result<impl Fn() -> Config> {
    use lsm_tree::config::PinningPolicy;

    let unrouted = {
        let dir = dir.to_path_buf();
        let fs = Arc::clone(&primary.fs);
        move || {
            Config::new(
                dir.join("primary"),
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_shared_fs(Arc::clone(&fs))
            .use_cache(Arc::new(lsm_tree::Cache::with_capacity_bytes(cache_bytes)))
            .index_block_pinning_policy(PinningPolicy::all(true))
            .filter_block_pinning_policy(PinningPolicy::all(true))
            .data_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
            .index_block_compression_policy(CompressionPolicy::all(lsm_tree::CompressionType::None))
        }
    };
    let routed = {
        let dir = dir.to_path_buf();
        let fs = Arc::clone(&other.fs);
        let unrouted = unrouted.clone();
        move || {
            unrouted().level_routes(vec![LevelRoute {
                levels: 0..1,
                path: dir.join("other"),
                fs: Arc::clone(&fs),
            }])
        }
    };

    {
        let tree = unrouted().open()?;
        for i in 0..rows {
            tree.insert(format!("a{i:05}"), vec![b'v'; 64], u64::from(i));
        }
        tree.flush_active_memtable(0)?;
    }
    {
        let tree = routed().open()?;
        for i in 0..rows {
            tree.insert(
                format!("b{i:05}"),
                vec![b'v'; 64],
                u64::from(rows + 1_000 + i),
            );
        }
        tree.flush_active_memtable(0)?;
    }
    Ok(routed)
}

/// A batched read is charged when it is ISSUED, and only then: charging a
/// read that never went out reports bytes no backend served, on top of the
/// serial resolve that then reads those same blocks.
///
/// The level's blocks fit one chunk, which goes out to both backends at once,
/// one group each, and both refuse here. What the failed run reads beyond a
/// successful one must be exactly what the backends were asked for: the
/// successful run's data reads all go through the batch, and the failed run
/// repeats them serially after the refusal.
#[cfg(feature = "metrics")]
#[test]
fn a_failed_prewarm_charges_only_the_groups_it_submitted() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let primary = CountingFs::handles();
    let other = CountingFs::handles();
    let config = split_level(dir.path(), &primary, &other, 32 * 1_024 * 1_024, 400)?;

    let mut keys: Vec<String> = (0..6).map(|i| format!("a{:05}", i * 60)).collect();
    keys.extend((0..6).map(|i| format!("b{:05}", i * 60)));

    let run = |how: BatchedBehaviour| -> lsm_tree::Result<(u64, u64)> {
        // A fresh tree per run: a warm cache leaves nothing to prewarm.
        let tree = config().open()?;
        primary.behave(how);
        other.behave(how);
        primary.reset();
        other.reset();
        let before = tree.metrics().bytes_read();
        let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
        assert!(values.iter().all(Option::is_some), "every key resolves");
        Ok((
            tree.metrics().bytes_read() - before,
            primary.asked() + other.asked(),
        ))
    };

    let (served, served_asked) = run(BatchedBehaviour::Serve)?;
    let (refused, refused_asked) = run(BatchedBehaviour::Fail)?;

    assert_eq!(
        served, served_asked,
        "a successful prewarm reads every data block through the batch",
    );
    assert!(
        primary.calls() == 1 && other.calls() == 1 && refused_asked == served_asked,
        "the chunk goes out to both backends at once, and nothing after the refusal",
    );
    assert_eq!(
        refused,
        served + refused_asked,
        "the failed run charged {} B beyond the serial reads, but the backends \
         were asked for {refused_asked} B",
        refused - served,
    );
    Ok(())
}

/// A level read in chunks charges its batched reads the same way: when they
/// are submitted. A chunk goes out to every backend it reads from at once,
/// and its failure hands the level to the serial resolve, so the chunk after
/// it is never asked and must not be charged; what the failed run reads
/// beyond a successful one is exactly what the backends were asked for.
#[cfg(feature = "metrics")]
#[test]
fn a_failed_chunked_resolve_charges_only_the_groups_it_submitted() -> lsm_tree::Result<()> {
    let dir = tempfile::tempdir()?;
    let primary = CountingFs::handles();
    let other = CountingFs::handles();
    // Four cold blocks of ~4.3 KiB, two per backend, against a 28 KiB cache:
    // more than half the cache, so the level is resolved in chunks, and a
    // chunk budget of half the cache holds three of them. Tasks are ordered
    // run by run, so the first chunk takes both blocks of one backend and one
    // of the other, whichever run comes first.
    let config = split_level(dir.path(), &primary, &other, 28 * 1_024, 2_000)?;
    let keys: Vec<String> = ["a00100", "a01500", "b00100", "b01500"]
        .map(String::from)
        .to_vec();

    let run = |how: BatchedBehaviour| -> lsm_tree::Result<(u64, u64)> {
        // A fresh tree per run: nothing cached from the run before.
        let tree = config().open()?;
        primary.behave(how);
        other.behave(how);
        primary.reset();
        other.reset();
        let before = tree.metrics().bytes_read();
        let values = tree.multi_get(&keys, lsm_tree::SeqNo::MAX)?;
        assert!(values.iter().all(Option::is_some), "every key resolves");
        Ok((
            tree.metrics().bytes_read() - before,
            primary.asked() + other.asked(),
        ))
    };

    let (served, served_asked) = run(BatchedBehaviour::Serve)?;
    let (refused, refused_asked) = run(BatchedBehaviour::Fail)?;
    assert_eq!(
        (primary.calls(), other.calls()),
        (1, 1),
        "the first chunk goes out to both backends at once",
    );
    assert!(
        refused_asked < served_asked,
        "the refusal ends the batched read before the next chunk",
    );
    assert_eq!(
        refused,
        served + refused_asked,
        "the failed run charged {} B beyond the serial reads, but the backends \
         were asked for {refused_asked} B",
        refused - served,
    );
    Ok(())
}
