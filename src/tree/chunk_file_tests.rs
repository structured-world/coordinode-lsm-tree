// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026-present, Dmitry Prudnikov

use super::TaskBlock;
use super::chunk_order_tests::{ctx_for, tasks_for};
use super::data_stage::ChunkRead;
use super::read_job::{Job, JobDone, ReadWork};
use crate::fs::{Fs, FsFile, FsOpenOptions, StdFs};
use crate::{AbstractTree, Config, SequenceNumberCounter, value::KeyVersion};
use alloc::sync::Arc;

/// A chunk reads a table through the file its stages left open: it asks for no
/// second open of it, and hands its read out on that file.
#[test]
fn a_chunk_of_a_table_whose_stages_left_its_file_open_opens_none() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let any = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    let crate::AnyTree::Standard(tree) = &any else {
        panic!("a standard tree");
    };
    tree.insert("a", "value", 0);
    tree.flush_active_memtable(0)?;

    let version = tree.current_version();
    let Some(level) = version.level(0) else {
        panic!("level 0 exists");
    };
    let keys = ["a"];
    let (mut tasks, task_keys) = tasks_for(level, b"a")?;
    let [task] = tasks.as_mut_slice() else {
        panic!("one block, in the table holding the key");
    };
    let left_open = task.table.open_file()?;
    task.file = Some(Arc::clone(&left_open));

    let mut carried = None;
    let mut work = ReadWork::new();
    let (mut chunk, asked) = ChunkRead::start(
        &tasks,
        &task_keys,
        &[TaskBlock::Read],
        &keys,
        &mut carried,
        &mut work,
    )?;
    assert_eq!(asked, 0, "no job is counted");
    assert!(work.jobs.is_empty(), "no file is asked for");
    assert_eq!(chunk.take_reads(&tasks, &mut carried, &mut work)?, 1);
    assert!(
        work.reads
            .iter()
            .all(|read| Arc::ptr_eq(&read.file, &left_open)),
        "the read goes through the file left open"
    );
    Ok(())
}

/// A chunk that starts on a table other than the one the previous chunk
/// carried over lets that file go before it asks for its own: the carried
/// file, held by nothing else, is closed by the time the chunk hands out the
/// job that opens the next one, so a chunk never holds one descriptor past
/// the cap it was sized to.
#[test]
fn a_chunk_on_another_table_closes_the_carried_file_before_asking_for_its_own() -> crate::Result<()>
{
    let folder = tempfile::tempdir()?;
    let any = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;
    let crate::AnyTree::Standard(tree) = &any else {
        panic!("a standard tree");
    };
    for key in ["a", "b"] {
        tree.insert(key, "value", 0);
        tree.flush_active_memtable(0)?;
    }

    let version = tree.current_version();
    let Some(level) = version.level(0) else {
        panic!("level 0 exists");
    };
    let keys = ["b"];
    let (tasks, task_keys) = tasks_for(level, b"b")?;
    let [task] = tasks.as_slice() else {
        panic!("one block, in the table holding the key");
    };

    // The previous chunk's last file, of another table, held by nothing else.
    let carried_file: Arc<dyn FsFile> = Arc::from(StdFs.open(
        &folder.path().join("carried"),
        &FsOpenOptions::new().write(true).create(true),
    )?);
    let watched = Arc::downgrade(&carried_file);
    // Table ids are small here, so one past the task's names another table.
    let mut carried = Some((task.table.id() + 1, carried_file));

    let mut work = ReadWork::new();
    let (mut chunk, asked) = ChunkRead::start(
        &tasks,
        &task_keys,
        &[TaskBlock::Read],
        &keys,
        &mut carried,
        &mut work,
    )?;
    assert!(
        watched.upgrade().is_none(),
        "the carried file is closed before the chunk asks for its own"
    );
    assert!(carried.is_none(), "nothing is carried into the chunk");
    assert_eq!(asked, 1, "one job is counted");
    let [job] = <[Job; 1]>::try_from(core::mem::take(&mut work.jobs))
        .unwrap_or_else(|_| panic!("one job: the file of the table read"));
    let ctx = ctx_for(tree, keys.to_vec())?;
    let JobDone::Opened { tag, file } = job.run(&ctx) else {
        panic!("an open job opens a file");
    };
    chunk.opened(tag, file?);

    let mut keep_room = 0;
    let asked = chunk.take_reads(&tasks, &mut carried, &mut work)?;
    assert_eq!(asked, work.reads.len(), "every read asked for is counted");
    for mut read in core::mem::take(&mut work.reads) {
        read.buf.read_from(read.file.as_ref(), read.offset)?;
        let Some(frame) = read.buf.into_slice() else {
            panic!("the whole block is read");
        };
        chunk.read(&tasks, &task_keys, read.tag, frame, &mut keep_room);
    }
    let mut results: Vec<Option<KeyVersion>> = alloc::vec![None];
    chunk.finish(&tasks, &mut results, None)?;
    assert!(
        carried
            .as_ref()
            .is_some_and(|(id, _)| *id == task.table.id()),
        "the chunk carries its table's file over to the next"
    );
    assert!(
        results.first().is_some_and(Option::is_some),
        "the chunk reads the key"
    );
    Ok(())
}
