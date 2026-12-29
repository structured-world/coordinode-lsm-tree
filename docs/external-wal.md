# External Write-Ahead Log Integration

This engine has **no internal write-ahead log**: a write lands in the active
memtable and becomes durable only when that memtable is flushed to an SST. A
crash between a write and the next flush loses every unflushed write. Durability
is therefore the caller's responsibility: if you need it, you log each write to
your own WAL before applying it and replay the tail on restart.

This document specifies the contract for building that external WAL on top of the
existing public API. No engine callbacks are required (see
[Why no hook API](#why-no-hook-api)); the contract is expressed entirely through
the write methods (`insert`, `remove`, `remove_weak`, `remove_range`, `merge`, and
`WriteBatch`), `flush_active_memtable`, `get_highest_persisted_seqno`, and
recover-on-open.

## The sequence number is the durability cursor

Every write carries a caller-supplied sequence number:

```rust,ignore
fn insert<K: Into<UserKey>, V: Into<UserValue>>(&self, key: K, value: V, seqno: SeqNo) -> (u64, u64);
```

The engine does not assign seqnos; the caller does, typically by drawing
monotonically increasing values from a [`SequenceNumberCounter`]. Because the
seqno is an input, it is the single cursor that ties your WAL records to engine
state: a WAL record and the write it produces share one seqno, and recovery is
expressed as "replay every WAL record with a seqno above your trim watermark `W`"
(the gap-free applied-and-persisted prefix defined in section 3, not the raw
persisted maximum).

MVCC visibility follows the seqno: a read at read-seqno `R` sees the newest version
of each key with `seqno < R`: the read seqno is an *exclusive* upper bound. The
visible watermark is published as the last applied seqno + 1, so a write at seqno
`s` becomes visible once the watermark reaches `s + 1` (see
[INVARIANTS.md](INVARIANTS.md), Snapshot / seqno). Re-applying a put or delete at
its original seqno changes no read: an insert replaces no entry, so the tree then
holds the record twice, and of the entries of one key and seqno a read finds the
one applied last. A merge operand is the exception (re-applying folds it twice),
so replay must apply each record exactly once (see
[Recovery replay](#3-recovery-replay)).

## 1. Log before apply

For each write (or batch):

1. Draw the seqno(s) the write will carry (`SequenceNumberCounter::next`, or your
   own monotonic source). A `WriteBatch` shares a single seqno across all its
   entries.
2. Append the record (keys, values, and the seqno) to your WAL and make it
   durable (`fsync`, or your log's equivalent).
3. Only then call the matching write API at that seqno: `insert` for a put,
   `remove` for a point delete, `remove_weak` for a weak/single delete,
   `remove_range` for a range tombstone, `merge` for a merge operand, or a
   `WriteBatch`. Use the admission-gated `try_*` variant (`try_insert`,
   `try_merge`, ...) if you want over-budget writes refused up front. Apply the
   same operation that was logged, never collapsing to `insert`.
4. If the write API returns an error (an admission rejection, or `apply_batch`
   rejecting a malformed batch), the record was NOT applied: keep it in the WAL,
   do not advance your applied-and-persisted watermark, and retry or surface the
   failure. On success, publish your visible watermark so reads observe the write,
   e.g. `visible_seqno.fetch_max(seqno + 1)` (the exclusive read bound from the
   durability-cursor section).

The ordering is what guarantees recoverability: if the process dies after step 2
but before or during step 3, the record is in your WAL and replay re-applies it.
If it dies before step 2, the write never happened from the caller's point of
view, so there is nothing to lose. Never apply before logging: a write that
reaches the memtable but not the WAL is unrecoverable after a crash that drops the
memtable.

## 2. Durability points: when a seqno is safe to trim

A write is durable once the memtable holding it has been flushed:

```rust,ignore
fn flush_active_memtable(&self, gc_watermark: SeqNo) -> crate::Result<()>;
```

When this returns `Ok`, the active memtable has been written and synced as an SST,
so every seqno it contained is now on disk and survives a crash. To learn the
watermark, query:

```rust,ignore
fn get_highest_persisted_seqno(&self) -> Option<SeqNo>;
```

This returns the highest seqno present in the persisted SSTs (`None` for an empty
tree): the *maximum*, not a contiguity guarantee. A record is trimmable only once
it has both been **applied** (its `insert` / `remove` / `merge` / ... returned)
AND **persisted**. A record fsynced to your WAL but not yet applied (a crash
between the log write and the apply) is absent from every SST and must stay in the
WAL for replay, even if a later seqno was applied and flushed past it. So trim only
a gap-free prefix of applied-and-persisted records: when you apply in strict seqno
order and every record up to some seqno has been applied,
`get_highest_persisted_seqno()` is that contiguous watermark and records with
`seqno <= it` may be trimmed. If applies can be reordered or skipped (concurrent
appliers, or a failed apply that leaves a gap), the maximum is NOT contiguous, so
track the applied-and-persisted prefix yourself and never trim against the raw
maximum.

The value can also **fall**: a compaction into the last level sets the seqnos it
no longer needs to 0, or drops the record that had the highest one. What was
persisted stays persisted, so note the watermark when you read it and keep the
highest you have noted. That note is the `W` of the sections below. Only a
`clear` or another replacement of the whole content starts it anew.

`create_checkpoint` gives the same guarantee for a point-in-time copy: it flushes
the active memtable first, then hard-links every resulting SST into the checkpoint
directory, so the checkpoint contains every write that had reached the active
memtable at the call (the persisted watermark advances to cover the flushed
writes).

Note `get_highest_persisted_seqno` is the *persisted* watermark, distinct from
`get_highest_seqno` (the max over memtable + SSTs, including not-yet-durable
writes). Trim against the persisted one only.

### Deferring a flush's syncs to a barrier

With your own WAL, the syncs a flush issues (its table, the table's folder, the
manifest edit naming it) buy nothing on the write path: the WAL already made the
write durable. For a small flush they are nearly its whole cost. Under
`Config::flush_durability(FlushDurability::Deferred)` a flush writes its tables
without syncing them and installs them in memory only, readable at once;
`persist_flushes` is the barrier that syncs every flush installed before it and
writes them to the manifest:

```rust,ignore
fn persist_flushes(&self) -> crate::Result<()>;
```

`get_highest_persisted_seqno` counts only what a barrier persisted, so the
recipe above stays correct unchanged: a flush advances the watermark only once
it is persisted, and you trim against that. Call `persist_flushes` when you
want to trim, not after every flush; one barrier covers every flush before it.
Every other install (an ingestion, a drop, and a compaction unless compactions
are deferred too, see below) persists the pending flushes with it, and so do
`create_checkpoint` and dropping the tree.

### Deferring compactions too

A compaction still syncs its output and the manifest on its own, so a tree
under deferred flushes keeps issuing syncs of its own beside your log. Under
`Config::compaction_durability(CompactionDurability::Deferred)` a compaction
writes its output unsynced and installs it in memory only, as a deferred flush
does, and `persist_flushes` syncs it and writes it to the manifest with the
flushes. Between two barriers the tree then issues no sync of a table, a blob
file or the manifest.

The inputs of such a compaction stay on disk until the barrier that no longer
names them: after a power loss the tree opens at the last persisted state with
every file it names, and redoes the compaction. Until then they take disk
space beside the output; `held_bytes` reports how much, so you can call
`persist_flushes` by size as well as by time, and the space checks that refuse
writes and compactions count it as used. An output a later compaction consumes
before any barrier goes at once. A table drop, a `clear`, an ingestion and a
compaction that slices an input on a tight disk stay durable at once, and
persist the deferred installs with them.

A file no sync follows until a barrier (a deferred flush's, a deferred
compaction's) asks the device for no writeback even under
`Config::writeback_bytes`: there is no final sync for it to shorten, and it
may be a table a compaction removes before any barrier needs it.

After a power loss the tree opens at the last persisted state: the tables of
flushes after it are named by no manifest and are removed on open, as if those
flushes never ran. Their records are above your trim watermark, so the replay of
section 3 restores them. The on-disk format is the same in both modes, and a
tree written under either opens under either.

## 3. Recovery replay

On `Config::open` the engine recovers its state from the persisted SSTs alone (it
has no log of its own to replay). Before the open returns, it installs the state
it recovered as a fresh manifest snapshot, so `get_highest_persisted_seqno()`
after an open names data a power loss keeps, even when an earlier flush ended
in `Error::InstallOutcomeUnknown`. After open:

1. Recover from your **trim watermark `W`**, not the raw persisted maximum. `W` is
   the gap-free applied-and-persisted prefix you trimmed to (section 2); replay
   every WAL record that survived the trim, i.e. `seqno > W`. With strict gap-free
   in-order apply, take the higher of your noted `W` and
   `get_highest_persisted_seqno()`: the tree shows more than you noted if the
   process died between a flush and the note, and less if a compaction dropped
   the highest seqno (section 2). If you retained a lower
   record across a gap (a logged-but-unapplied seqno below a flushed higher one) it
   is still in the WAL and MUST be replayed, so never use the raw maximum as the
   boundary, which would skip it. (Phrase the bound as `> W`, not a literal
   `W + 1`, which would overflow at the top of the seqno range.)
2. Replay each surviving record with its **original operation** and seqno: the
   same call it was logged for (`insert` for a put, `remove` for a point delete,
   `remove_weak` for a weak/single delete, `remove_range` for a range tombstone,
   `merge` for a merge operand, or the original `WriteBatch` for a batch). Never
   collapse every record to `insert`, which loses deletes, range tombstones, and
   merge semantics.
3. Do NOT re-apply records at or below `W`. A **merge operand** re-applied on top
   of its already-persisted self is folded twice by merge resolution, so a counter
   would double-count. A **put** re-applied is in the tree twice: it reads the same,
   but a weak delete collected with one of the two leaves the other to be read
   again. The strict `> W` boundary is correct for every record type, so use it
   unconditionally rather than relying on over-replay being idempotent. For
   workloads that merge or weakly delete, apply gap-free, so that the boundary of
   step 1 leaves no already-persisted record above it to be replayed.

The strict boundary still covers the crash window in step 1 of
[Log before apply](#1-log-before-apply): a record that was logged and applied but
not yet flushed is, by definition, absent from the SSTs, so its seqno is above
your trim watermark `W` and the replay step covers it exactly once.

## 4. Replay after repair

A manifest repair (`Config::repair*`, or the one-call
`Config::open_or_repair`) can REGRESS persisted state below your trim
watermark `W`: a table the repair had to exclude loses every version it held,
including versions at or below `W` — while `get_highest_persisted_seqno()`
stays high because neighbouring tables survived. The standard `seqno > W` tail
replay from section 3 does not cover such a mid-history hole, and blindly
widening the replay would double-fold merge operands that DID survive. After
any repair, derive the obligation from the report instead. The report reaches
you from the call that repaired, or from `Error::RepairedButUnopened` when a
step after the commit failed, and the rebuilt tree keeps it: every later
`open_or_repair` hands it out again, under the same `RepairReport::id`, until
you call `AbstractTree::acknowledge_repair_report(id)`. Acknowledge only after
all six steps below are done and durable, with
[what outlasts the report](#when-the-floor-counts-as-known) noted, so a process
that dies in between gets the report again. Then run them all again from the same
`W`: the report does not tell how far the first run came, and step 3 leaves out
what it persisted. Record the ids you finished to skip a repeat. A repair over a
tree that still owes a report carries the earlier repair's losses in its own,
and lists the earlier id in `RepairReport::includes`.

**With the whole log and no manifest, start over.** If `unknowable_losses` lists
`manifest` and the log holds every record since the store was created or last
cleared, do not reconcile: call `clear()`, replay the log from its beginning,
flush, make the flush durable with `persist_flushes()`, lower the retention floor
with `lower_retention_floor(..)` as far as the log reaches back (below), and only
then acknowledge the report and publish your visible watermark. The `clear` raised
the retention floor over every seqno written before it, and the replay writes at
those same seqnos: until the floor is lowered the tree refuses each snapshot of
the rebuilt history, the watermark you publish included.

**How far to lower it.** The rebuilt tree can answer a snapshot only if the log
holds all that snapshot saw. Take the lowest seqno logged after the last `clear`
or replacing ingestion, or the lowest of the whole log if the store never had
either, and lower the floor to one below it (to 0 if that seqno is 0). Such an
operation removed rows older snapshots saw, so those snapshots stay refused, as
they were before the repair, whether the log begins at the operation or reaches
back past it. If nothing was logged after the operation, or you cannot tell where
in the log it stood, do not lower the floor: publish a watermark above it, and let
your next writes take their seqnos from there on.

The log holds what a compaction filter took out as well, so
where readers must not see that, the pass with the filter that ends step 6 is due
here too, after the floor is lowered and before you acknowledge the report, under
the same rules.
The log must then cover everything that
changed what the store holds, not only the writes: an ingestion or a `clear` it
has no record of is not repeated by the replay, so cleared keys come back and
ingested ones are gone. With such a gap, go on with the steps below
instead. The tables add nothing to such a log, and they
can mislead: without the manifest nothing says which of them the store still
held. A `clear` removes tables whose files a power loss may
bring back, and what it dropped then reads as live. A compaction empties the
tables it consumed, and a later one empties its output in turn; a power loss may
keep the second and undo the first, and the operands of the older table are then
counted twice, with no record left that they were folded. A log that was trimmed
cannot be replayed alone. Go on with the steps below; they restore what the log
still holds, and what those cases bring back stays.

**The watermark of the tail after a repair.** Read
`P = get_highest_persisted_seqno()` and the retention floor `F` (step 5) before
the replay, and take as `W` for all steps the higher of `P` and your noted `W`
capped at `F`; if `F` is not known, the higher of `P` and the noted `W`. A noted
`W` above both says that the table which held those seqnos is gone. Above `F` a
compaction drops only deletes that hide nothing, and replaying one of them
changes no read. Note the result: a repeat of the steps begins at it, not at
what the first run persisted, and at a lower one only if a further repair lost
more.

**`P` counts only if you apply gap-free**, as in step 1 of section 3. A logged
record that was never applied may lie below it, and no report names that record:
the repair lost no table that held it. If applies can be reordered or skipped,
leave `P` out: `W` is your noted `W` capped at `F`, or the noted `W` if `F` is not
known. The replay then repeats records that survived above `W`, which steps 2, 3
and 6 provide for.

For this to hold, give no compaction a GC watermark above `W + 1`. Step 5 leaves
operands up to `F` out beside a zeroed value, and with `F` above `W` that would
take in operands only the log holds.

1. **Ask the report.** `RepairReport::wal_replay_scope()` aggregates
   `lost_coverage` (which covers excluded tables AND kept lossy salvaged
   copies — a copy that dropped corrupt blocks lost data too, scoped by the
   damaged SOURCE's coverage, not the shrunken copy's) and
   `unknowable_losses`:
   - `TailOnly`: nothing was lost; replay the tail of section 3, by the rule
     of step 3 for its merge operands, and end with step 6.
   - `LostUpTo(b)` — in addition to the tail, replay every RETAINED record
     whose key falls inside a `lost_coverage` range and whose seqno is at or
     below `b`. `b` is the highest seqno the lost tables still showed, or the
     retention floor `F` of step 5 if that is higher: up to `F` a compaction
     may have zeroed the seqnos they held, or dropped a delete above them
     together with the put below it, which a shorter replay would bring back.
     A report handed out again counts the floor the tree has by then, so `b` may
     be higher than the first time.
   - `FullHistory` — same, with no seqno filter: a loss whose sequence base
     died with the manifest, or an excluded table whose coverage never
     parsed (`unknowable_losses`), leaves no bound that scopes the damage.
     A repair that read no committed manifest always answers this, and lists
     `manifest` in the tree's folder among `unknowable_losses`: nothing then
     records which tables the store held, so a table that is gone leaves no
     trace to scope.
     When the trigger is an UNSCOPABLE loss (`unknowable_losses` non-empty),
     there is no key range either: reconcile retained records across the
     ENTIRE keyspace in ONE pass — the survivor subtraction of step 3 runs
     over the whole tree, and iterating `lost_coverage` ranges on top of
     that pass would subtract the same survivors twice.
   An operator repairing from the command line does not have to reach for the
   API: `sst-dump <db> repair` prints the same obligation as a `wal replay:`
   line, followed by the merge-operand exception of step 3, for the tail too,
   how the replay ends, a pointer back to this section, and one line per lost
   range or unscopable file.
2. **Puts and deletes need no presence check.** One that survived and is
   re-applied at its original seqno reads the same, and a surviving NEWER
   version wins by seqno once step 6 is done. Step 5 names the few that must
   be left out.
   This covers EVERY logged write kind: a range deletion is selected by SPAN
   OVERLAP with a lost range (its half-open `[start, end)` against the
   inclusive coverage bounds), and a batch replays per entry: each entry the
   lost range covers gets the same treatment its standalone form gets (merge
   entries go through step 3's presence check). A range deletion is replayed
   whole, so it also reaches keys outside the lost range: widen the range by
   the span of every range deletion you replay for it, until none reaches
   out of it, and run all steps over the widened range.
3. **Merge operands need a presence check.** An operand that survived the
   repair and is replayed again is folded twice. Collect the surviving
   operands inside each lost range with
   `scan_since_seqno_in_range(0, range)` (it skips every SST outside the
   range, so this is proportional to the damage, not the store), build the
   multiset of `(key, seqno, operand bytes)` it delivers, and re-apply only
   the WAL records NOT covered by that multiset (decrement on match). The
   scan's event stream mirrors the read path — an operand appears once per
   application the tree will make — which is exactly the set to subtract.

   **The tail needs the same check.** An earlier run of this procedure may have
   flushed it before the process died. Before applying the tail, collect the
   operands `scan_since_seqno(W + 1)` delivers and leave those out of it (none
   can exist if `W` is the highest seqno there is).

   **An operand goes with a put or delete of its own key and seqno.** If the log
   holds one, a weak delete included, and it is replayed, replay the operand
   too, whatever this step and step 5 say of it: the replayed write is the
   newest entry of that seqno and hides the operand in the tables, folded or
   not.

   **Operands of one key and seqno merge in the order they were applied.** One you
   replay is applied after those that survived, also if it was logged before them.
   If you never give one seqno to two records, this does not arise; nor does it
   matter to an operator that gives the same in any order, as a sum does.
   Otherwise put the order right once all else is replayed: where an operand was
   replayed at a seqno `q` at which another of its key survived, merge the
   operands of the key logged up to `q`, by seqno and then as they were logged,
   onto what they fold onto, and insert the result as a put at `q`. The put hides
   both, and a snapshot from before `q` does not see it. The log has to reach back
   to the last put or delete of the key, or never have been trimmed. If it does
   not, the order is lost: do not acknowledge the report until you have the value
   from another source.
4. **Replay order**: tail and lost-range records alike in increasing seqno
   order, each with its original operation, exactly as in section 3.
5. **Leave out what a survivor stands for.** A compaction may have folded
   records into a surviving one: a merge chain becomes a plain value at the
   chain head's seqno, or at seqno 0 on the bottom level, or one operand if the
   operator composes, so absence from
   step 3's multiset does not prove an operand was lost. Folding, zeroing
   and collecting a record all raise the retention floor `F` to the record's
   seqno or above, so only a survivor AT OR BELOW `F` can stand for older
   records. One above `F` stands for none: a snapshot between `F` and that
   survivor is served, and it needs the older record.

   | Retention floor | Survivors that stand for older records |
   |---|---|
   | known, above 0 | those at or below `F` |
   | known to be 0 | none: nothing was folded, and one at seqno 0 is a genuine write |
   | not known | all; the replay restores the latest state and promises no older snapshot |

   Take from step 3's scan, per key, the highest value or point tombstone
   that stands for older records, and the range tombstones that do. Leave
   out of the replay:
   - an operand at or below that value or tombstone (the fold took in the
     operands up to and including the chain head's seqno), unless step 3 has
     it go with a replayed put or delete;
   - a put or delete strictly below it. One TIED with it is replayed: point
     values of one seqno are told apart by the order they were applied in,
     and replaying all of them in WAL order restores it, since the memtable
     keeps every one, a read finds the one applied last, and the memtable is
     the newest source;
   - any record except a range deletion strictly below a range tombstone that
     covers its key. One tied with the tombstone is not hidden by it.

   A weak (single) delete is left out only under such a range tombstone, and
   a surviving one stands for nothing. A weak delete removes exactly the put
   it pairs with, so both have to be there: a newer value beside it neither
   contains it nor replaces it. These rules rely on what `remove_weak` asks
   anyway: use it only for a key written once. Under a key put twice, the
   weak delete and the newer put may already have left together, and the older
   put, zeroed, reads again even without a repair. The log does not tell that
   from a weak delete that was lost, so the replay deletes the key.

   A surviving merge operand stands for no other, with one exception.

   **An operand composed of several.** If your operator sets
   `MergeOperator::composes_operands`, a compaction that does not see the base
   of a chain folds its operands into one, which stays an operand at the seqno
   of the newest. Its bytes do not tell which it took in, nor that it took in
   any: `+5`, `-5` and `+7` compose into the bytes of the last. So under such an
   operator step 3's match by bytes holds only for operands above `F`, or for all
   of them if `F` is known to be 0: then none was composed, and the rest of this
   rule is not needed. Take each key that has a surviving operand at or below
   `F`, and of those operands the highest seqno `s`. If a surviving value or point
   tombstone at `s` or above stands for older records of the key, it decides, by
   the rules above. Otherwise the log does:
   - The log holds a put, a delete (a weak one included) or a range deletion of
     the key at or below `s`, or was never trimmed (note durably when you first
     trim it: the lowest seqno in it does not tell). It then holds all that made
     the key what it was at `s`. Merge, in seqno order, the operands logged from
     that write up to `s` onto its value, or onto no base after a delete, and
     insert the result as a put at `s`. With no operand after that write there is
     nothing to merge: insert the put's own value, or a point delete at `s` if it
     deleted the key. As the newest entry of its seqno it hides the operand that
     survived there and all below it. Leave out every other record of the key at
     or below `s`, except a range deletion. If your operator refuses this merge, stop: the log does not
     give the key a value, so do not acknowledge the report until you have one
     from another source.
   - The log does not reach back that far: any operand it holds at or below `s`
     may be in the one that survived. Leave them all out. One that was lost and
     never folded cannot be told from those, and stays lost: keep the log back to
     the last put of a key that is merged into.

   **A value at seqno 0**, unless `F` is known to be 0, was zeroed: it stands
   for a history that ended at an unknown seqno up to `F` (up to any, if `F`
   is not known). A record in that span may be part of it, or newer and lost.
   The log decides, key by key:
   - The log holds a put, a delete (a weak one included) or a range deletion of
     the key at or below `F`: it then holds everything after that too. Ignore
     the zeroed value and replay the key by the rules above; the result hides
     it. An operand after a weak delete folds onto nothing, and the replayed
     delete hides the zeroed value, so the operand has to be replayed as well.
   - The log holds only operands of the key there: they fold onto a base that
     is no longer logged. Leave out every operand up to `F`, unless a survivor
     above seqno 0 stands for older records of the key and so decides. An
     operand that was lost and never folded cannot be told from the folded
     ones, and stays lost: keep the log back to the last put of a key that is
     merged into.

   If the floor may be unknown at a repair, start the WAL seqnos at 1, or a
   genuine write at seqno 0 is taken for a zeroed one.
6. **Merge the replay with the survivors.** Call `flush_active_memtable(0)`,
   then `major_compact(target_size, 0)`, and only then read, weakly delete, or
   run a flush or compaction at another watermark. From the repair up to this
   point run no compaction at all. A read takes a key from the memtable before
   it looks at any table, and from a level before it looks at the ones below,
   trusting that a newer source holds newer records. The replay breaks that:
   - a replayed put hides a newer value that survived, and a surviving operand
     that has to fold onto it;
   - a put that survived and was replayed is there twice, and a weak delete
     collected with one of the two leaves the other to be read again.

   A repair leaves every surviving table in level 0, whose tables are compared
   by seqno, so the flush puts the replayed records in order with them; the
   compaction brings the copies of a key into one table, where they are
   collected together. The watermark is 0 so that nothing is collected before
   that. The repaired tables have to be compacted out of level 0 in any case.

   **`Ok` does not say that everything was merged.** Short of room
   (`storage_admission_check`) or of write budget, `major_compact` merges some
   of the tables or none and returns `Ok`, and `tables_in` of its result does
   not tell a pass that stopped halfway from a whole one. The step is done once
   every table is in the last level: `level_table_count` of that level equals
   `table_count`. Until then keep the tree out of service and the report
   unacknowledged, make room or wait for budget, and call it again. With deferred
   flushes or compactions, call `persist_flushes()` after it: until that returns
   `Ok` the step is done in memory only, and not yet to be acknowledged.

   **Run it without a compaction filter.** A filter applies its verdicts at any
   watermark, 0 included: it would drop or rewrite records before the first
   read, and raise the retention floor over snapshots the replay restored. Open
   the repaired tree with `Config::with_compaction_filter_factory(None)`, and
   with the filter again once this compaction is done and durable.

   **A filter's verdicts are undone where the log was replayed.** The log holds
   what was written, not what a filter made of it. A put the filter removed is
   back, and one it rewrote is replayed over its rewritten survivor, which has
   the same seqno. The repair may also have brought such rows back by itself
   ([manifest-recovery.md](manifest-recovery.md#compaction-outputs-beside-their-inputs)).
   If readers must not see what the filter takes out, as with redacted or
   expired data, the step has a second part: reopen the tree with the filter, run
   one `major_compact`, and only when that is done and durable too acknowledge the
   report and publish your visible watermark. The report is what records that the
   pass is due, so no note of your own is needed: a process that dies before the
   acknowledgement gets the report again and runs all steps again, this pass
   included, the replay once more without the filter. As
   any compaction with a filter that removes or rewrites, the pass raises the
   retention floor, and a repeat takes the raised one as `F`.

   The pass also asks the filter about rows it has already rewritten, and so
   does one run again after a restart. Every compaction that merges rows does the
   same, so this puts no new demand on the filter: `CompactionFilter` requires
   `Verdict::Keep` for a value the filter itself wrote. A pass that keeps every
   row leaves the retention floor where it was; any other verdict raises it, a
   replacement equal to the old value included.

   Its `Ok` says no more than that of the first one, and here the last level
   tells nothing: every table is in it already. Note the `table_id` of every
   table in `level_segment_stats()` before the pass. The filter has seen every
   record once none of those ids is left there; until then keep readers out,
   make room or wait for budget, and call it again. Keep
   `RuntimeConfig::tight_space_compaction` off meanwhile: that mode rewrites
   tables without asking the filter. Under `CompactionDurability::Deferred` the
   result is in memory only, and a power loss brings the unfiltered tables back:
   call `persist_flushes()`, and only when it returned `Ok` acknowledge the
   report and publish.

   **Publish a watermark above the floor the pass left.** A read at or below
   `retention_floor()` is refused, and the pass can raise the floor to the
   highest seqno there is. The tree moves the visible counter given to `Config`
   past the floor itself. If you keep a watermark of your own, read
   `retention_floor()` after the pass and publish at least one above it; your
   next writes take their seqnos from there on.

**Retention is what makes this recoverable.** Records at or below `W` were
trimmable under section 2, and a trimmed record inside a lost range is gone
from both the engine and the log — that is precisely the loss
`lost_coverage` reports. A deployment that wants repairs to be lossless must
ARCHIVE trimmed segments (a retention window) instead of deleting them at the
watermark, and `wal_replay_scope()` tells it how deep the archive must reach:
up to `b` for `LostUpTo(b)`, unbounded for `FullHistory`.

Run all six steps BEFORE publishing your visible watermark, so readers never
observe the repaired-but-not-yet-reconciled state.

**Snapshots below the retention boundary stay refused.** A live tree refuses
a snapshot read at or below its retention floor
(`Error::SnapshotBelowRetention`): a compaction's GC watermark, a `clear`, a
replacing ingestion, a
table drop (the tables a range tombstone spans, FIFO eviction) or a
filtering compaction each raise
that boundary, and the manifest carries it across a normal reopen. A repair
carries the value too, without a record of yours: the rebuilt tree gets the highest
floor the store still holds a record of, from the manifest, or from what still
reads of a damaged one and the tables of synced flushes that collected history
([manifest-recovery.md](manifest-recovery.md#retention-floor)). The repaired
tree refuses the snapshots at or below that value, and the reconciled replay
above it stays readable.

#### When the floor counts as known

`F` of step 5 is the `retention_floor()` of
the repaired tree, `0` included, if `RepairReport::unknowable_losses` is empty.
If it is not empty, `F` is not known: a record of the floor may be among what was
lost, the repaired tree's floor may lie below the real one, and the tree may then
serve snapshots whose history was collected. Until such a loss is made good from
another source, trust its latest state only.

**That the floor is not known is yours to record.** It outlasts the repair, and
the tree says it only through the report: once that is acknowledged, a later
repair that loses nothing hands out one whose `unknowable_losses` is empty. So
before you acknowledge a report that lists any, note durably, beside `W`, that
`F` is not known, with the highest seqno written before that repair. While the
note is there take `F` as not known at every later repair and trust no snapshot
but the latest. Clear it once `retention_floor()` has reached the seqno in it.

One loss leaves no entry: a manifest edit log that later damage cut off between
two records reads as the shorter log it once was. Tables the lost edits named are
then missed or found unnamed, but the floor of an edit that named none (a `clear`
of a store without tables) is gone unseen. So it is with the whole log gone from
beside the first snapshot of a store that holds no file: what is left reads as a
creation cut short. The floor then reads too low where nothing was folded, and
the replay is still right.

The two ways of being wrong are not alike. Too high a floor refuses more
snapshots and leaves out more records, and the latest state is still right,
except for a key that has only operands left in the log beside a zeroed value
(the end of step 5). Too low a floor lets the replay count operands twice that
were folded above it, and nothing shows it.

**A caller that knows a higher floor** can pass it as
`Config::repair_retention_floor`. It only raises the floor the store records,
and it is taken as it is: pass no more than the highest seqno you wrote, or the
repaired tree refuses the latest state too.

`retention_floor()` bounds what was folded only if the seqnos of your writes come
from the counter given to `Config`. The tree caps the floor at the seqno it draws
from that counter for the install, so with another source of seqnos the cap can
lie below records that were folded, and the floor is not known. A tree that
release 8.1.3 or earlier flushed or compacted at a watermark of 1 may have folded
records of seqno 0 under a floor of 0; if its log has any, that floor is not
known either.

## Executable companion

This recipe is not only specified here; it is executed and self-verified in the
repository, so a future engine change that violated the contract would break a
test rather than silently diverge from the prose:

- **Reference WAL:**
  [`tests/external_wal/reference_wal.rs`](../tests/external_wal/reference_wal.rs)
  is a minimal append-only WAL: append + `fsync`, trim through a watermark, and
  replay the survivors in order. It is illustrative (a `std`-only test/dev
  surface, not the `no_std` production path), and is the worked example the spec
  refers to.
- **Worked example:**
  [`examples/external_wal.rs`](../examples/external_wal.rs) runs the full recipe
  (log-before-apply, flush, trim to `W`, crash, reopen, replay above `W`) and
  asserts the recovered state. Run it with `cargo run --example external_wal`.
- **Integration test:** [`tests/external_wal.rs`](../tests/external_wal.rs)
  drives the recipe across every write kind through a crash and asserts the
  recovered state is byte-for-byte a non-crashed run's. Its contract guards
  prove a wrong recovery is *detectably* wrong: collapsing ops to `insert`,
  re-applying a merge at or below `W`, or replaying from the raw persisted
  maximum instead of `W` each make the recovery diverge. Section 4 has its own
  tests there: `repair_and_reconciled_replay_recover_identical_state` runs a
  crash that also destroys a flushed SST through `open_or_repair` plus the
  documented reconciliation and reproduces the non-crashed state,
  `blindly_replaying_lost_range_merges_double_counts` proves that skipping the
  survivor subtraction double-folds a surviving merge operand, and the
  `reconciled_replay_*` tests cover each rule of step 5 with the floor known,
  known to be 0 and not known, and with the `weak_delete_after_replay_*` tests
  what step 6 is for.
  `replay_after_repair_from_the_persisted_maximum_skips_a_gap` shows what `P`
  loses a caller whose applies leave gaps,
  `reconciled_replay_repeated_after_a_crash_counts_the_tail_once` cuts the
  procedure short and runs it again, and
  `replay_is_not_done_while_its_merge_is_skipped_for_space` checks the test of
  step 6 for a whole merge.
- **Recovery fuzzer:**
  [`tests/external_wal/fuzz_recovery.rs`](../tests/external_wal/fuzz_recovery.rs)
  kills a process in the middle of a random history, by a signal or as a power
  loss that keeps any part of what was not synced, damages any of the store's
  files, and recovers by sections 3 and 4, killing the recovery too. What the
  tree then reads is compared with the log. A failing case prints the number that
  runs it again.

Keep this spec and that proof in sync: a change to the contract should update
both.

## Why no hook API

A thin observability hook surface (`before_write_batch`, `after_flush`,
`after_checkpoint`) was considered and is **not** provided: the existing API
already expresses the full contract. The seqno is a caller input, so the caller
already knows every seqno it applied without a callback; `flush_active_memtable` /
`create_checkpoint` return `Ok` exactly when their durability guarantee holds; and
`get_highest_persisted_seqno` reports the watermark to trim against. Adding
callbacks would duplicate information the caller already has and couple the engine
to a notification lifecycle it does not need. If a future requirement cannot be
expressed through this surface, a hook trait can be added then; document-first
until proven necessary.

[`SequenceNumberCounter`]: https://docs.rs/coordinode-lsm-tree/latest/lsm_tree/struct.SequenceNumberCounter.html
