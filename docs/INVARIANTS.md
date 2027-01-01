# Storage Engine Invariants

The load-bearing invariants the engine enforces, grouped by subsystem. Each entry
states the **rule**, **why** it holds, and **where** it is enforced (the module or
test that would break if the invariant were violated), so a reviewer can answer
"does this change violate invariant X?" without re-deriving the contract.

This is a living reference: when a change adds or alters an invariant, update the
matching entry (and add one for a new subsystem).

---

## SST block / data layout

- **Keys within a data block are sorted by internal key.** A block iterator and
  the binary search over restart points both assume ascending order; an unsorted
  block would silently return wrong seek results. Enforced by the writer emitting
  entries in sorted order (`src/table/writer`) and verified by the block
  round-trip tests (`src/table/data_block`).

- **Internal key order is (user_key ascending, seqno descending).** For one user
  key the newest version (highest seqno) sorts first, so a forward scan meets the
  visible version before older ones. Enforced in the comparator
  (`src/value.rs` `InternalKey` ordering; tests `pik_cmp_user_key`,
  `pik_cmp_seqno`).

- **A block's checksum covers exactly its payload.** The per-block XXH3 (or
  optional CRC32C) is computed over the block bytes only; parity / per-KV footers
  sit outside that scope and are sized from the per-SST descriptor, not guessed.
  A reader that mis-scopes the checksum reports spurious corruption. Enforced in
  `src/table/block` (header + trailer) and the block-verify walk (`src/verify.rs`).

- **SST block headers omit the `block_flags` byte; self-describing blocks carry
  it.** `Data` / `Index` / `Filter` / `RangeTombstone` derive parity / footer
  presence from the per-SST meta descriptor, while `Meta` / `Manifest` /
  `ManifestFooter` carry an explicit `block_flags` byte (since the V5 format). The
  block magic was bumped so a pre-V5 reader rejects these blocks at header decode. Enforced
  in `src/table/block/header.rs` and the format-version gate.

- **A per-block zone map conservatively bounds its block.** The stored
  `[min, max]` key range and row count cover every key in the block: a query key
  outside `[min, max]` is provably absent (so a range scan may skip the block),
  but the bounds never exclude a key that is present: a false skip would lose
  data. Enforced in `src/table/zone_map.rs` (+ the zone-map round-trip /
  selectivity tests).

## Filter (AMQ)

- **The filter never produces a false negative.** A `BuRR` membership filter may
  report a key present when it is absent (a false positive, at rate ≈ 2⁻ʳ), but it
  must NEVER report a key absent when it is present: a false negative would skip a
  real key and silently lose data on read. Enforced by the build / probe symmetry
  in `src/table/filter/ribbon/burr` (every built key reports present; the
  round-trip tests assert no built key is ever rejected).

## Block cache

- **A cache lookup returns the same bytes a fresh read would.** The block cache is
  keyed by `(block_type, tree, table, offset)`, an exact physical address, so a
  hit returns precisely that block, indistinguishable from a disk read (no key
  comparison is needed because the offset is exact, not hashed). The separate
  point-read (row) cache is keyed by a key *hash* (the same hash the bloom filter
  uses), so on a hit it compares the stored `user_key` against the lookup key and
  rejects a hash collision rather than serving a wrong value. Enforced in
  `src/cache.rs` (`get_block` / `get_row`) and the cache tests.

## Manifest

- **A manifest version installs atomically.** A snapshot is written as
  `v{N}.tmp`, its bytes synced, its empty edit log created, and a rename to
  `v{N}` installs it; one sync of the tree folder makes both names durable.
  Recovery takes the highest `v{N}`, so a crash before the rename leaves the
  previous version installed, and a temporary is never read. When the folder
  sync fails the name is taken back; when that cannot be made durable either,
  the outcome is reported as unknown. Enforced in `src/version/persist.rs`.

- **Recovery accepts only a complete prefix.** On open, the manifest is replayed
  up to the last intact, checksum-valid record; a torn tail (partial final write)
  is discarded, not half-applied. Enforced by the manifest reader's framing +
  checksum checks (`src/manifest_blocks/reader.rs`, `footer.rs`).

## Compaction

- **Every MVCC version a snapshot above the retention floor can observe
  survives a compaction, in the tree it installs.** Every such snapshot is
  answered from the current version, however far below the install it sits, so
  a merge keeps every key version a snapshot at or above its GC watermark reads
  (the newest one below the watermark included) and may lose only what the
  floor it records then refuses (see the output entry under Snapshot / sequence
  number). A reader that resolved its version before the install is not
  affected: its clone keeps that version's tables on disk until it drops (the
  file-lifecycle entry below). Enforced in `src/compaction/worker.rs` (merge +
  tombstone handling), the floor recorded at install (`RetentionEffect`), and
  the retention tests (`tests/retention_by_live_readers.rs`,
  `src/compaction/leveled`).

- **Everything an install reports as collected history sits strictly below the
  GC watermark.** This is what lets the effect be derived from the watermark at
  all: a loss reported from at or above it would leave the floor below the data
  that was lost, and the refusal protecting a reader would never be raised. The
  floor it produces, `(watermark - 1)` capped at the install's own seqno, is a
  SAFE boundary rather than a tight one, since the report is a single boolean
  and carries no seqno: a run that collected one version at seqno 10 under a
  watermark of 100 refuses every snapshot up to the cap, not just up to 10.
  Refusing more than was lost costs a reader an error it might not have needed;
  refusing less would answer it from data that is gone. Every reporting path
  upholds it by gating on a seqno it already has: the plain fold and the
  merge folds on the head's own seqno, weak-delete annihilation and
  tombstone-chain eviction likewise, applied range tombstones on
  `rt.visible_at(watermark)` with the covered entry older still, bottommost
  seqno zeroing on the rewritten entry's seqno, and merge-on-read relocation
  on a bitmap built from below-watermark tombstones only. The paths that
  report nothing (a lone bottom-level tombstone and an all-tombstone tail
  under it) need no gate, since they change no answer at any snapshot. The one
  transform that acts regardless of the watermark is the user compaction
  filter, and for exactly that reason it records a different effect
  (`DropsData`, floor at the install's own seqno). A new path that can lose a
  version at or above the watermark must do the same.

  A watermark of 1 collects nothing (`RetentionEffect::recordable_watermark`,
  applied where a flush and a compaction take theirs). Its floor would be 0,
  which is also the floor of a tree that lost nothing, so a question about the
  history since seqno 0 could not be refused. Releases up to 8.1.3 did collect
  at a watermark of 1, so in a tree they wrote a floor of 0 does not prove that
  no record of seqno 0 was folded. Only a window from seqno 0 depends on it.

  One install does NOT derive its effect through `of_run`: the tight-space
  slice loop (`src/compaction/worker.rs`) hands `GcBelow(watermark)` to
  `upgrade_version` unconditionally. That is deliberate and it holds for the
  same reason, from two parts. Its merge is an ordinary compaction stream at
  the same watermark, so the fold half is gated exactly as above. Its other
  half is the punched input prefix, which the balance cannot see because the
  bytes leave outside the stream: the original file is kept whole while any
  reader still holds the view it resolved and punches its consumed prefix only
  once those readers drop, so the loss is deferred but certain, and the floor
  is what covers it. An audit of this coupling has to visit that caller too.

  Stated at `RetentionEffect::of_run` (`src/version/super_version.rs`), which
  derives the effect for every other install, and upheld at the sites listed
  above (`src/compaction/stream.rs`, `src/compaction/seqno_zeroer.rs`,
  `src/compaction/flavour.rs`, `src/compaction/worker.rs`).

- **A weak tombstone is dropped below the lowest live snapshot, or when it
  collapses with its matching value.** Dropping a delete marker that a snapshot
  still needs would resurrect the deleted key for that snapshot. Beyond the
  snapshot-watermark rule, the compaction stream also drops a weak tombstone when
  the next entry for the same key is a `Value` (single-delete semantics: the weak
  delete annihilates exactly that one put). Enforced in the merge / drop logic
  (`src/compaction/stream.rs`, `src/range_tombstone_filter.rs`).

- **Sequence numbers are zeroed only at the bottommost level, and only when no
  range tombstone covers the key.** Packing a seqno to zero is safe only at the
  bottommost level with no live snapshot beneath. It additionally requires that no
  range tombstone anywhere in the version covers the key: range tombstones are
  applied by seqno comparison (`RT@r` suppresses `K@s` iff it covers `K` and
  `s < r`), so zeroing `K@s` to `K@0` would let any covering tombstone with
  `r > 0` wrongly suppress it, even one older than the original entry. Tombstones
  are gathered from every level, not just this compaction's inputs. Enforced in the
  bottommost seqno-zeroer (`src/compaction/seqno_zeroer.rs`).

- **What a compaction could not read is recorded, never left out.** Without
  `Config::salvage_on_compaction` a damaged input fails the merge. With it, the
  output lists the key range and seqnos a lost block may have held, and an entry
  whose blob value was lost stays as one of `ValueType::DamagedValue`; a read
  that would answer with a lost version, or anything older, fails with
  `Error::Damaged`. The ranges are looked up in every table of the version, as
  range tombstones are, so they hold whatever level the older version lies in.
  They are known before an output is written: a merge that fails on damage
  searches its inputs and starts over, so no output is cut without them. Rows
  under a range are kept by the merge's own drops and their seqnos are not
  zeroed, since a read compares them with the range's. A range leaves only
  through a newer range tombstone below the GC watermark. A table with either
  kind of loss is written with `table_version` 4, which older releases refuse;
  they would ignore the record and answer with older data. Enforced in
  `src/compaction/damage.rs`, `src/compaction/worker.rs`,
  `src/table/lost_blocks.rs`, `src/tree/lost_versions.rs` and
  `src/damaged_range.rs` (tests `src/compaction/damage/tests.rs`,
  `src/tree/lost_versions/tests.rs`).

- **L0 compaction is triggered by run count, with a separate table-count guard,
  and pending-compaction debt and the L0 backpressure axis use the same signal.**
  A run's tables are disjoint, so a read pays at most one table per run: the run
  count bounds L0 read amplification, and a flush rotated into many tables is
  one run that does not trip the trigger on its own. The table-count guard
  (`Leveled::with_l0_file_threshold`) still merges a fan-out of many small
  tables. Enforced in `src/compaction/leveled` (tests
  `one_l0_run_of_many_tables_does_not_trip_the_l0_trigger`,
  `as_many_l0_runs_as_the_threshold_trip_the_l0_trigger`,
  `compaction_debt_flags_l0_over_threshold_then_clears`).

## File lifecycle and concurrency

- **A file referenced by the current version, by the version the manifest on
  disk holds, or by an in-flight reader is never deleted.** Compaction installs
  the new version and only then drops inputs; the tree keeps the current
  version and the persisted one, so an input is released once neither names it
  and no open iterator or point read still holds a version that references it,
  and is unlinked after that last holder releases it, never while in use. A
  compaction under `CompactionDurability::Deferred` installs in memory only,
  so its inputs stay until the next `persist_flushes` writes a manifest that no
  longer names them, the tables of synced flushes no manifest names yet
  included (an open finds those by their own description); an output a later
  compaction consumes before then is named by neither and goes at once. A premature delete would fault an active read,
  or leave the manifest a power loss falls back to naming a file that is gone.
  Enforced by the version ref-counting in `src/version` and the file GC in
  `src/compaction` / `src/tree` (tests `tests/compaction_durability.rs`).

- **A file is replaced under its name only by the content the manifest records
  for it.** A restore writes the copy to a temporary name, compares its digest,
  syncs it and only then renames it, so no crash leaves a third state. The
  replaced file's descriptors are closed after the rename, and a descriptor
  opened before that and offered to the descriptor table later is not kept (the
  table's epochs, `DescriptorTable::cache_opened`): reads would otherwise go on
  through the old file for as long as the entry lives. Enforced in
  `src/restore_file.rs` (tests `tests/restore_file.rs`).

- **A table's name is durable before the manifest edit that names it.** A
  tables folder keeps a pool of empty files under the names of tables to come,
  made a batch at a time with one folder sync for the batch
  (`Config::table_file_pool`); a flush, compaction, merge-on-read relocation or
  ingestion writes into one, so its install syncs the table and the edit and no
  folder. The pool refills off the writing thread: a claim that leaves half a
  batch or less starts the next batch in the background. A claim on a dry pool
  waits for a refill already running, so tables still take their ids in order;
  with none running it makes its own file and starts one. A write that runs
  the pool dry makes the files of its further tables as they start, those
  opened when it finishes included, and its install syncs their folder once.
  A table is never
  empty, so an empty regular file (not a symlink) under a table name that no
  version names is a pooled file: an open uses it again after syncing its
  folder once. A pooled file's id is above every table written into its
  folder (a claim takes the lowest pooled id, a write numbered above an id
  passes over the pooled ones below it), and a table records the ids below
  its own whose files held no table when it was finished (pooled, being made
  by a refill, or still being written), so a file a power loss cut short is
  told from a table written before it. A
  repair without a manifest reports an empty file as a table that lost its
  bytes only when a table of its folder above it (one that opened as a table,
  kept, set aside or left out as a duplicate) does not list it; any other it
  removes as a pooled file or an output cut short, reporting it left out. A
  table emptied with no table of its folder finished after it reads as
  pooled. A folder has one pool however many
  routes name it (backend handles, path spellings the backend resolves to it),
  so its files are numbered together; where the backend cannot tell that two
  routes name one folder, each found file still goes to one pool only. A claim
  opens its file without following a symbolic link or waiting on a named
  pipe, and takes only an empty regular file, so no table is written into a
  file the tree did not make and no write waits on one. A pooled file another name links to (a
  capture of the folder) is unlinked, never written; a backend that cannot
  count links gets every file made for its table instead. Under
  `SyncMode::Barrier` a folder on another device than the manifest is still
  synced in full at the install, as that sync makes the table durable on its
  device. Enforced in `src/table/file_pool.rs` and
  `src/version/super_version.rs` (tests `tests/table_file_pool.rs`,
  `tests/sync_census.rs`).

- **A synced flush writes no manifest edit: its tables describe themselves,
  and an open installs every whole flush the manifest has not decided.**
  A synced flush takes a number, writes it into each of its tables with the
  table's place in the run (the last one also the run's length, and the
  retention floor the flush raised, if any), and returns once its tables, its
  blob files and their folders are synced; it is then installed in memory
  only. Every manifest snapshot and edit records the flush watermark, the
  highest number whose outcome it decides: a flush up to it is in the tree if
  the manifest names its tables, gone if not (a compaction consumed it, a clear
  or a replacing ingestion dropped it). The flush being written stays above
  every watermark written meanwhile, except a clear's or a replacing
  ingestion's, which decides it, since that install drops what it writes. On open, the tables of the level-0 folder above the watermark are
  read and grouped by flush; a flush is installed when every place of its run
  is present and every data and filter block of it reads, and every frame of
  every blob file its tables refer to that the manifest does not already name
  checks, with or without `std`. Each flush's tables also name the last flush
  that had returned when it began, so the flushes above the watermark known to
  have returned are the ones some table names. One of those that does not read
  whole, or of which no table is found, was lost to the medium after it
  returned, and the open fails before it renames any file: with `DamagedFlush`,
  which `open_or_repair` repairs, when the bytes prove the damage (a table of
  its run missing beside others found, a table or blob file that does not read
  for a reason its bytes decide), and with `Unrecoverable` when no table of it
  is found or a dictionary the tree does not hold keeps one from reading, since
  the configuration may be what is wrong. A repair keeps its tables, and every
  blob file, for its scan, and reports
  a flush with no table found as an unscopable loss. Any other flush that does
  not read whole failed, or is the latest, which returned or not, nothing names
  yet: it is taken for one a power loss cut short, as a log's torn tail is, and
  the tables of it that open are set aside as `{id}.torn-flush`, which an open
  still reads for the flushes they name as returned, so an open or repair
  retried after one that failed finds the same evidence. Flushes run one at a
  time, so a flush that a later one began after without naming it as returned
  failed: it is set aside even when whole, since a retry wrote its memtables
  again and taking both in would hold their entries twice. A table that
  does not open carries no flush mark to tie it to a flush, and goes as any
  file no manifest names does. So damage to the latest flush before a later
  one names it is not told from a cut-short flush. The open then records a
  watermark past every flush it found, installed or not, before the tree
  flushes again, so a table left behind never joins a later flush. A tree
  that closes, and `persist_flushes`, name the self-described tables in the
  manifest, so a reopen that misses one refuses it. A persist after a rotation
  that failed installs under the id that rotation took, so the snapshot it may
  have left never sits above the one written. A backend reporting
  `FsCapabilities::serial_syncs` (Windows, where two syncs at once cost more
  than one after another) syncs a flush's files one at a time. Enforced in
  `src/tree/mod.rs`, `src/version/flush_seqs.rs` and
  `src/version/super_version.rs` (tests `tests/flush_self_described.rs`,
  `tests/serial_syncs.rs`, `src/tree/clear_race_tests.rs`,
  `tests/manifest_rotation_retry.rs`).

- **Every file the engine opens for writing names what it is written for.**
  The open options carry a `WriteOrigin`, so a counting backend the caller
  gives the tree charges each byte, write call and sync to one origin and none
  to `unattributed`; the counters together hold everything the tree wrote,
  each byte once, and an install records the bytes it kept into the counters
  of the backend each file was written through. A file pool's file is opened
  for its writer's origin when it is claimed, and the empty files a refill
  makes are metadata. Enforced in `src/fs/counting_fs.rs` and every write-side
  open (tests `tests/write_io.rs`); see [write-ledger.md](write-ledger.md).

- **A merge without write-budget credit does not run, unless it is an override.**
  A merge reserves its expected output from the write budget of each medium
  it writes to before it writes anything; refused, it returns having changed
  nothing. On media without a budget it reserves nothing and runs. It runs past the budget only when the caller forces the budget, the
  space gate narrowed it to the merge that reclaims room on a full volume or
  turned it into the tight-space pass where no merge fits, or the tree is at a
  stop threshold on L0 runs or pending compaction bytes, and
  then it is counted as an override. Every byte written through the medium,
  held back or not, is charged once, from the ledger. Enforced in
  `src/compaction/worker.rs` (`budget_gate`) and `src/write_budget.rs` (tests
  `tests/write_budget.rs`); see [write-budget.md](write-budget.md).

- **A directory has at most one writer process.** Opening a tree acquires an
  exclusive lock on a `LOCK` file; a second open of the same directory fails with
  `Error::Locked` rather than corrupting shared state through two uncoordinated
  writers. Enforced in the open path via the `Fs` advisory lock
  (`Config::with_directory_lock`, default on) and the cross-process lock tests.

## Snapshot / sequence number

- **Sequence numbers are monotonic and caller-assigned.** The engine honors the
  seqno passed to `insert`; the caller draws them from a monotonic source. A read
  at read-seqno `R` sees only versions with `seqno < R` (the read seqno is an
  exclusive upper bound); the newest such version of each key. The visible
  watermark is published as the last applied seqno + 1, so a write at seqno `s` is
  visible at read seqno `s + 1`. Enforced in the read path (`src/tree`, `src/mvcc_stream.rs`) and the
  seqno ordering (`src/seqno.rs`, `src/value.rs`).

- **A snapshot is served from the current version, or refused; never clamped.**
  A read at snapshot `R > floor` (the current version's retention floor,
  `oldest_retained_seqno()`) is answered from the current `SuperVersion`; a
  read at `0 < R <= floor` fails with `Error::SnapshotBelowRetention` (point
  reads directly, iterators as their first and only item) rather than being
  answered from what survived, which would return data the snapshot never saw.
  Snapshot `0` sees nothing and is always served empty. The floor is
  persisted with the version, so the boundary is the same live and after a
  reopen. Enforced by one check, `SuperVersion::check_serves`
  (`src/version/super_version.rs`), which the history resolver and the
  lock-free path of `Tree::snapshot_for_read` / `Tree::get_version_for_snapshot`
  both run, and surfaced by every read path that resolves a snapshot
  (`src/tree`, `src/blob_tree`). A reader holds the version it resolved for
  its whole traversal, so a concurrent install cannot swap the file set
  underneath it.

- **A compaction output answers every snapshot above the floor, including
  those below its own install seqno.** An output installed at seqno `I` under
  a floor `F < I` is the only answer a read at `F < R < I` gets; no older
  version is kept to route it to. It answers correctly because the folds keep
  every key version a snapshot at or above the GC watermark reads, and every
  loss they report lies strictly below the watermark and raises the floor to
  `watermark - 1` (capped at `I`; the Compaction entries above), so whatever a
  read above the floor saw is still in the tree. A fold must therefore be
  sound against the floor ALONE; a fold that relied on reads below the install
  being answered by an older version is the shape that produced the "GC fold
  drops the readable version" defect. Enforced by the folds
  (`src/compaction/stream.rs`) and pinned by
  `tests/retention_by_live_readers.rs` (in-window snapshots across
  compactions, and across a reopen).

- **The retention boundary is durable.** An install that discards what older
  snapshots saw raises the version's *retention floor* in the same version
  edit (`Version::retention_floor`, the `retention_floor` manifest section and
  the appended edit-log field, whole in each; a snapshot damaged so that it
  lacks the section takes the floor from its edit log, and is refused when no
  edit has it either, never read as "nothing lost"): a flush or compaction that collected a
  version under GC watermark `w` raises it to `w - 1` (capped at its own
  install seqno), a `clear`, a replacing ingestion
  (`AnyTree::replacing_ingestion`), a table drop or a compaction whose
  filter removed or rewrote rows to its own install seqno; an ingest, move,
  blob relocation,
  a flush or compaction that collected nothing, or an empty drop leaves it
  alone. The one exception to "collected nothing, raises nothing" is the
  tight-space slice loop, which records `GcBelow(w)` for every slice whether
  or not its merge collected (see the Compaction entry on `of_run`). No
  install lowers the floor (`Version::with_retention_floor`), so a lower
  watermark on a later run never makes a refused snapshot readable again.
  The one call that does is `AbstractTree::lower_retention_floor`, made by a
  caller that cleared the tree and reinstalled a source's history above that
  source's floor; it refuses to raise the floor, and the clear's floor holds
  until the call, so no snapshot reads the history half reinstalled.
  Merge-on-read relocation is NOT in that list: it is reached only for a
  non-empty delete bitmap built from below-watermark range tombstones, so the
  replacement masks rows an older snapshot could read, and it reports
  `GcBelow` like any other collecting run (`ProducedOutput::for_relocation`).
  `AbstractTree::retention_floor` exposes the persisted value, and
  `oldest_retained_seqno` reports the same one. A reopened tree reads the
  floor from the recovered version, so the snapshots the live tree refused
  stay refused after a restart. Install seqnos are non-decreasing
  (`upgrade_version_with_seqno` clamps), so after a counter reset a drop or a
  filtering compaction cannot install below the current version and raise the
  floor only that far. A
  manifest rebuilt by `Config::repair` takes the highest floor the store
  records: in its manifest, or, where that does not load, in what still reads
  of it and in the tables of the synced flushes that part does not decide (see
  [manifest-recovery.md](manifest-recovery.md#retention-floor)).
  `Config::repair_retention_floor` raises it and never lowers it. A record that
  was lost is not guessed: `RepairReport::unknowable_losses` is then not
  empty, the floor may be too low, and a read, or a `has_changed_in_range`
  over a window from before the lost floor, answers from what is left. The
  floor does not cover the tables a
  repair excluded or salvaged in part, whatever its value: only the
  `RepairReport` names them, and neither call consults it. Their answers hold
  again once the caller has replayed the reported loss with the floor known, by
  [external-wal.md](external-wal.md#4-replay-after-repair) (test
  `lost_record_below_a_surviving_newer_one_is_met_once_written_back`).

- **Retention costs the superseded versions above the floor, the history
  below it that no compaction has consumed yet, and what open readers hold.**
  The floor is the only read boundary, and for the engine's own version GC
  the GC watermark (`gc_watermark` on `flush`, `compact` and `major_compact`)
  is the one number that moves it (a `clear`, a table drop and a filtering
  compaction move it too, by the entry above): a superseded key version stays
  in the tables while a snapshot at or above the watermark still reads it,
  and once none does a run may collect it and raise the floor to just below
  the watermark (if it is not already higher). The floor is tree-wide but a
  run is not: a compaction over some tables raises it while tables it did not
  touch keep their superseded versions below it, unreadable but still on disk
  until a later compaction consumes them. A table a compaction consumed is
  released at install unless a reader still holds a version that references
  it. A wide window therefore costs the superseded versions it covers, not
  every flush and compaction output produced while it was open, and a
  long-lived iterator pins the file set it resolved until it drops. Keep
  `gc_watermark` as close to the oldest live snapshot as the caller can prove.
  Pinned by the `retained_history_*` tests in
  `tests/retention_by_live_readers.rs`.

- **Re-applying a put / delete at its original seqno changes no read; a merge
  operand does.** An insert replaces no entry: the memtable keeps every entry of
  one key and seqno, and a read finds the one applied last. A put or delete
  applied again therefore reads the same, as long as the tables hold nothing
  newer of the key. A merge operand re-applied on top of its already-persisted self is folded
  a second time by merge resolution (see [Merge operators](#merge-operators)
  below), so a counter would double-count. External-WAL replay must therefore
  apply each record exactly once, strictly above the durable watermark, never
  relying on over-replay being harmless (see [external-wal.md](external-wal.md)).

- **A point read trusts a newer source to hold the newer records of a key.** It
  returns what the memtable has without asking the tables, and what a level has
  without asking the levels below; only level 0, and a deeper level of several
  runs, is compared by seqno. A caller that writes a record older than one a
  table already holds breaks this until both are in one level. A replay after a
  repair does so, and ends with a flush and a major compaction for that reason
  ([external-wal.md](external-wal.md#4-replay-after-repair), step 6; test
  `reconciled_replay_folds_a_surviving_operand_onto_a_lost_put`).

## Range tombstones

- **A range tombstone covers the half-open interval it encodes, at its seqno.** A
  point version is shadowed by a covering range tombstone only when the tombstone's
  seqno is newer than the point's; ordering vs point writes is by seqno, same as
  point deletes. Enforced in `src/range_tombstone.rs` /
  `src/range_tombstone_filter.rs` and the range-delete tests.
- **A table's key range does not bound its range tombstones from above.** A
  compaction cuts a tombstone at the next output's first key, or just past the
  last output's last key, and leaves the recorded range at the rows, so that
  outputs stay disjoint. None starts below the range, and a table of tombstones
  alone takes its range from them. This is how compactions have written tables all
  along, not a change of the format: a repair of 8.2.0 or older takes such a table
  for damaged and leaves it out, its own tables included, so repair with a newer
  release. Every reader finds a tombstone by its
  own span, whatever the table's key range, and a repair takes such a table for
  whole. Enforced in `src/table/multi_writer.rs` (`write_rts_to_writer`),
  `src/range.rs`, `src/tree/mod.rs` and `src/table/mod.rs`
  (`finish_meta_bounds`; test
  `repair_keeps_compacted_tables_whose_range_tombstone_ends_past_their_keys`).
- **A compaction drops a piece of a range tombstone only where no table outside
  it holds a key.** Each output takes the pieces of the tombstones within its
  share of the key space, so the pieces below the first output's first key and
  past the last one's last key belong to no output. Where a table outside the
  compaction overlaps them they are all that keeps its keys deleted: each writer
  writes them, within the keys it answers for, to outputs of tombstones alone.
  With parallel sub-compactions this is every sub-range's edge, not only the
  compaction's. Such an output may lie past an output of rows written after it,
  or end on the key one starts with, so a version change lays its new tables
  out in sorted runs whose recorded key ranges are disjoint, each table's
  largest key, inclusive, below the next one's least, whatever order they come
  in; two tables recording the same boundary key go to separate runs. The run's
  lineage
  chain still follows key order, since manifest repair unions an unbroken
  chain's ranges from its head's least key to its tail's greatest: the pieces
  below the first output go ahead of it. Enforced in
  `src/compaction/worker.rs` (`tombstones_outside`),
  `src/table/multi_writer.rs` (`tombstones_beside_the_outputs`,
  `write_pieces_below_the_first_output`) and
  `src/version/mod.rs` (`runs_of_new_tables`); tested by
  `tests/range_tombstone_rolling_expiry.rs`.

## Key domains

- **No table holding rows reaches past its rows' key domain**, under a
  `Config::key_domains` policy: flush, ingest and compaction end an output
  before the next domain's first key, a columnar batch is written as one block
  per domain, and an output's share of the range tombstones stops at its
  domain's end (the pieces beyond go to tables of tombstones alone, which may
  span domains holding no row). A blob file likewise holds values of one domain.
  The one exception is the inclusive end of a key range: a table whose
  tombstone reaches its domain's end records that end, the next domain's first
  key, as its largest key. Enforced in `src/table/multi_writer.rs` and
  `src/vlog/blob_file/multi_writer.rs`; tested by `tests/key_domains.rs`.

## Merge operators

- **A merge operand is resolved by folding it over the base value and older
  operands in seqno order.** A read (or compaction) materializes a key by applying
  operands oldest-to-newest on top of the base value; a partial fold during
  compaction must yield the same result as a full fold at read time, so the
  operator is required to be associative. A non-associative operator would make
  the answer depend on compaction timing. A chain ends at a delete of the key, a
  range tombstone's included: operands above it never fold with those below,
  neither in a flush, whose tombstones lie in the memtables beside them, nor in a
  compaction. Enforced in `src/merge.rs` /
  `src/merge_source.rs` and the merge-operator tests
  (`merge_flush_across_a_range_deletion_folds_only_what_is_above_it`).

## Recovery / ECC

- **ECC verification is three-state: OK, FAIL, or WARN.** A recognized scheme that
  verifies is OK; a recognized scheme that fails to correct is FAIL; an
  unrecognized scheme is WARN (soft-fail, recompaction re-stamps) rather than a
  hard reject. Enforced in `src/verify.rs` / `src/ecc.rs` / `src/secded.rs`.

- **On-read ECC correction is bounded by the scheme.** SEC-DED corrects a single
  bit per word and detects a double-bit error; Reed-Solomon recovers up to its
  parity-shard budget. A fault beyond the bound surfaces as a read error, never
  silent wrong data. Enforced in `src/secded.rs`, `src/ecc.rs`, and the ECC
  recovery counters (`src/metrics.rs`).

- **ENOSPC during a write leaves an orphan, not corruption.** A write that runs
  out of space fails before publishing a new version; the partial file is an
  orphan reclaimed on recovery, and the last durable version is unchanged.
  Enforced in the write / flush path and recovery (`src/tree`, `src/version/recovery.rs`).

## Encryption at rest

> `encryption` feature.

- **An encrypted block authenticates against its bound AAD.** The AEAD seal binds
  the block's table id and on-disk header fields as additional authenticated data
  and protects ciphertext integrity: any tampered byte, or a block substituted from
  a different table, fails to decrypt rather than yielding altered plaintext.
  (Same-table relocation is outside the AAD scope by design; cross-tree isolation
  is provided by key separation, not AAD.) Enforced in `src/encryption/aad.rs`
  (wire spec [docs/aad-block-format.md](aad-block-format.md) §5.3) and the
  encryption round-trip / threat-model tests.

## Key-value separation (BlobTree)

- **Every live blob pointer resolves, and GC drops only unreferenced blobs.** With
  KV separation a large value is written to a blob file and the SST holds an
  indirection pointer; a read transparently resolves the pointer to the user value,
  and blob GC reclaims a blob only once no live SST entry references it (tracked via
  the fragmentation map). A dangling pointer or a prematurely collected blob would
  lose the value. Enforced in `src/blob_tree` / `src/vlog` (GC in
  `src/blob_tree/gc.rs`).

- **A value lies in one frame, and a handle names it by frame and place.** A
  value below the block size shares a block, sized by its entries, keys and
  values together; one up to the chunk size has a frame of its own; a larger
  one is a head and its chunks, which lie right after it. A handle holds the
  frame number and the value's index in the frame's list, never a byte offset,
  so it is known before the block is compressed; the file's checksummed frame
  index maps numbers to offsets. A frame lists the key of every value it holds,
  and a read checks the key at the handle's index, so a handle never yields
  another value. Enforced in `src/vlog/blob_file/writer.rs` and
  `src/vlog/blob_file/frame.rs`.

- **Garbage is charged in the units the file is written in.** A value with
  frames of its own is charged their exact bytes; a value in a block its
  uncompressed entry, and its share on disk is that entry's part of the bytes
  the file's blocks take, which the file's metadata records. A file is dead
  when every one of its objects is charged, counted by objects, so a live value
  of zero bytes keeps its file. Enforced in `src/blob_tree/gc.rs`,
  `src/vlog/blob_file/meta.rs` and `src/vlog/blob_file/mod.rs`.

- **A blob file holds its values in key order, and a block copied whole brings
  its garbage charged.** A relocation's scan matches values to pointers by key,
  so every file it reads must be in key order. A block a relocation copies as
  it was stored therefore goes to a file holding only blocks of the same
  source, which reach it in the source's order; its values keep their places,
  and the values in it no pointer claimed are charged to the new file as it is
  installed, so the file still dies once its live values do. A block is copied
  whole only once all of its values were seen and its live share is at least
  one minus the staleness threshold; otherwise its live values are written into
  new blocks. Enforced in `src/compaction/flavour.rs` and
  `src/vlog/blob_file/multi_writer.rs`; tested by `tests/blob_block_relocation.rs`.

- **Only a value is separated, and a separated base merges like an inline one.**
  An indirection reads as a put, so merge operands stay inline whatever their size
  (flush and compaction-filter rewrites alike), or the key would stop merging onto
  its base. A merge whose base is an indirection reads the base from the value log
  of the version it reads and merges onto that, in every read form; a compaction
  folding such a chain reads it the same way, writes the result where a put of its
  size would go, and reports the replaced pointer to the fragmentation map.
  Enforced in `src/mvcc_stream.rs`, `src/compaction/stream.rs` and
  `src/compaction/filter.rs`.

## Columnar (PAX) / delete-bitmap

> `columnar` feature.

- **A columnar row's visibility follows the same seqno rule as a row-oriented
  entry.** Decoding a PAX row group yields the key / seqno / value-type / value
  sub-columns; a read at read-seqno `R` sees a row only if its seqno `< R` (the
  same exclusive upper bound as the row-oriented path; see
  [Snapshot / sequence number](#snapshot--sequence-number)). Enforced in
  `src/table/columnar.rs`.

- **The positional delete bitmap is a pure membership set; MVCC correctness is
  established when it is built, not at read time.** The bitmap carries no per-row
  seqno: a set bit unconditionally hides the row at that position for every reader
  of the segment. The MVCC reconciliation happens at materialization time: a row's
  bit is set only once its deleting tombstone is visible to every live snapshot
  (its seqno below the compaction threshold), so a still-visible older version is
  never masked. Enforced in `src/table/delete_bitmap.rs`.

- **Sub-column framing is self-describing and bounds-checked.** Each sub-column's
  offset / length is validated against the block before decode; a truncated or
  inconsistent frame is rejected, never read past its bound. Enforced in
  `src/table/columnar.rs` (decode + the columnar round-trip tests).
