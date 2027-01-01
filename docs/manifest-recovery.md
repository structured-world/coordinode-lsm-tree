# Manifest recovery

When a database is opened without a usable manifest (it was lost, truncated, or
never committed) the engine rebuilds one by scanning the on-disk SST files under
`tables/`. Recovery is **total**: it always produces a valid, openable tree. It
never stops at a state that an operator must repair by hand, and re-running it is
deterministic, so the same bytes yield the same tree every time.

Some on-disk states are genuinely ambiguous. A tight-space-punched SST whose
restriction bound was lost can no longer prove exactly where its live data
begins; a delete bitmap whose content hash does not match could mask the wrong
rows. At every such point recovery neither guesses silently nor gives up. It
makes a deterministic choice governed by a single policy: whether to keep data
that would otherwise be **resurrected**, i.e. made visible again after the
tombstone or restriction that hid it was lost, or to drop it. That policy is the
`allow_resurrection` flag; it defaults to *drop* (never resurrect), and it is the
only knob a recovery ever exposes. It is set through
`Config::repair_with_resurrection(salvage, allow_resurrection)` (the plain
`repair` and `repair_with_salvage` entry points default it to *drop*), and it
forwards to `SalvageOptions::allow_delete_resurrection` for the delete-mask
decision, so one flag governs both the restriction prefix and the delete mask.

## Invariants

These hold at every branch of the algorithm below.

- **Totality.** Recovery always yields a valid, openable tree. There is no
  dead-end and no "recovered but unusable, fix it manually" outcome.
- **One policy knob.** The sole tunable is `allow_resurrection`: keep
  possibly-superseded or possibly-deleted data, or drop it. Default is drop.
- **Intact live data is never discarded to avoid ambiguous data.** A restricted
  SST is a dead prefix followed by a live suffix; the live suffix is always
  recovered, and only the ambiguous prefix is subject to the flag. The table is
  *restricted*, not set aside whole.
- **Determinism.** The same bytes and the same flag always produce the same
  result. A re-run makes no new keep-or-drop decisions.
- **Exclusion only for the genuinely unrecoverable.** A file is set aside only
  when it carries no recoverable live data whose loss the flag could have
  prevented: a name that is not a table id, a redundant duplicate of a table
  already recovered, or a file so damaged that not one block decodes. Excluding
  it still leaves a valid tree.
- **Transient versus persistent I/O.** A transient fault (`Interrupted`,
  `WouldBlock`) propagates so the caller can retry; it is never laundered into a
  keep-or-drop verdict. Persistent failures classify deterministically.

## Recovery model

There is no repair journal, and there is deliberately none: recovery runs
precisely when the manifest — the tree's only transaction record — is gone, so
a second log would need its own recovery. Everything recovery knows is
therefore **derived by scanning the artifacts themselves**, the way `fsck`
rebuilds a block bitmap by walking inodes instead of trusting the stored one.
Three rules follow, and every branch of the algorithm obeys them.

**A run has exactly two outcomes: a tree that opens, or an error.** There is no
third state, no directory of things for someone to deal with later, and no step
that ends in "fix this by hand". Every file the rebuilt manifest does not name is
removed before the run reports success — a foreign name, a duplicate id, a table
no bound can make safe, a source its replacement supersedes — because a file left
behind is an orphan the next open must sweep, and an open that cannot sweep it
does not open. A removal the filesystem refuses is therefore an error, not a
warning: reporting success over a tree that will not open is the one outcome
recovery must never produce. Recovering the *content* of a damaged file is
replication, a checkpoint plus journal replay, or a backup; it is never a copy
this engine hides beside the tree.

**The manifest commit is the only act that makes anything live.** A repair
prepares its results and then publishes them with a single atomic
`persist_version`; nothing it writes before that is reachable, and nothing it
writes before that displaces a source. A replacement is built under a name no
scan adopts (`{id}.repair-tmp` for a table, a fresh id for a blob file) and only
swapped onto the name the manifest gives it afterwards. A crash at any earlier
point therefore leaves the tree byte-for-byte as it was found, plus unpublished
files — so the retry re-derives the same answer from the same bytes. This is
the copy-on-write discipline, not a journal: the old tree stays intact until the
rebuilt snapshot's rename installs it.

A replacement such a crash leaves is graded as one more damaged copy of its
table, by the rows it yields; those below a restriction bound, which no read
reaches, do not count. It is dropped unless its source has been damaged
further since, or is gone, and it yields more rows. It is then kept, and its
path is in the report's `unknowable_losses`: what the earlier run could not read
is on no record.

**Durable intermediate state, if it exists at all, records absolute facts —
never deltas.** A journal replays block *contents* because only absolute
writes are idempotent under repeated replay; a recorded `old place -> new
place` mapping is a delta, and re-applying one to already-relocated handles
destroys live data. Recovery therefore persists no relocation records. It also
carries **no decision between runs**: what a crashed attempt concluded cannot be
validated against a tree that may have changed underneath it, so each run
re-derives its whole picture from a fresh scan of the files, a leftover
replacement among them.

**In-place mutation is legal only when its result can be re-derived by
scanning.** When free space allows a copy, a damaged artifact is rebuilt into
a fresh id and published by the manifest commit (above). When space does not
allow a copy — the tight-space regime — the only permitted mutation is
*excision*: physically punching the damaged extent so that surviving data
keeps its original offsets. Excision qualifies because it is idempotent
(punching twice equals punching once) and self-describing (a zeroed,
structure-anchored run is detectable, and `derive_blob_frontier` reconstructs
the geometry from it). Relocation and compaction never qualify, because the
mapping they depend on cannot be recovered from the resulting file. This is
how filesystems treat an unreadable extent: the bad range is marked and the
rest of the file keeps reading at its original offsets, because re-laying-out
a file would invalidate every reference to it.

## Algorithm

```mermaid
flowchart TD
    START([Rebuild manifest from tables/]) --> LOOP{{For each file}}
    LOOP -->|name is not a table id| QNAME[Set aside: foreign file]
    LOOP -->|table id, empty, no table of its folder above it<br/>finished after it, no committed manifest names it| QPOOL[Report left out, remove after the commit:<br/>a pooled file or an output cut short, no table]
    LOOP -->|table id| DUP{Id already recovered?}
    DUP -->|yes| KEEPBEST[Keep the better copy;<br/>drop the redundant one]
    DUP -->|no| OPEN[Open + recover]

    OPEN -->|transient I/O| PROP1[Propagate for retry]
    OPEN -->|no block decodes| DROP1[Exclude: unrecoverable]
    OPEN -->|opened| R0

    R0{Restriction bound} -->|transient sidecar read| PROP2[Propagate for retry]
    R0 -->|sidecar valid| REXACT[Bound = exact sidecar bound;<br/>no prefix probe]
    R0 -->|no trustworthy sidecar| RNB{Prefix punched?}

    RNB -->|no| RHEALTHY[Healthy table: unrestricted]
    RNB -->|yes| RDER{allow_resurrection?}
    RDER -->|no| RPAT{Zeroed blocks form<br/>a clean prefix?}
    RPAT -->|yes| RCONS[Bound = first readable block's end;<br/>drop the straddling block]
    RPAT -->|no| RIRR[Dropped:<br/>punch failures made the bound unknowable]
    RDER -->|yes| RGREEDY[Bound = first readable block<br/>past the last hole;<br/>keep the readable region]

    REXACT --> REOPEN[Reopen restricted;<br/>live suffix always kept]
    RCONS --> REOPEN
    RGREEDY --> REOPEN
    RHEALTHY --> V0
    REOPEN --> V0

    V0{Verify data blocks} -->|all clean| MASK0
    V0 -->|transient| PROP3[Propagate for retry]
    V0 -->|some corrupt,<br/>salvage on| VSALV
    V0 -->|some corrupt,<br/>salvage off| VQUAR[Set aside with the reason;<br/>a salvage-enabled repair rewrites it]
    OPEN -->|recovery fails,<br/>blocks salvageable| VSALV
    VSALV[Salvage: recover readable blocks;<br/>drop the corrupt ones] --> VRES[Re-restrict the output to the bound;<br/>from the restricted view or the sidecar;<br/>fail-closed unless resurrection is on]
    VRES --> MASK0

    MASK0{Delete bitmap} -->|absent or authenticated| RECORD[Record into the manifest]
    MASK0 -->|content unauthenticated| MTR{transient?}
    MTR -->|yes| PROP4[Propagate for retry]
    MTR -->|no| MFLAG{allow_resurrection?}
    MFLAG -->|yes| MRES[Drop the mask: all rows live]
    MFLAG -->|no| MDROP[Exclude: visibility unrecoverable]
    MRES --> RECORD
    RECORD --> LOOP
```

## Restriction resolution

A tight-space compaction reclaims a consumed key-range prefix of an SST in place
with a hole punch, leaving the block-aligned prefix reading as zeros; the
surviving view is *restricted* to keys at or above a bound. The exact bound is a
key, recorded in a small `.restrict-bound` sidecar beside the SST. Recovery's job
is to reconstruct that restricted view even when the sidecar is not trustworthy.

A valid sidecar always denotes a *committed* restriction (see *A sidecar proves a
committed restriction* below). Two cases arise.

**The sidecar is valid.** Its bound is honored directly, without reading the
prefix below it. Whether the punch has run makes no difference: if the prefix is
already punched, the reopened view digests only the live suffix; if it is not
(the crash window between the durable commit and the punch, or a punch deferred
by a live reader), the installed output already covers the dropped prefix, so
honoring resurrects nothing and the punch's absence costs only unreclaimed
space, not correctness. Probing the dead prefix would add nothing, since both
probe outcomes honor the same bound; worse, a persistently unreadable sector in
an already-dead block would spuriously discard the exact bound.

**There is no trustworthy sidecar but the SST is punched.** The bound is not
known exactly; whether the punch geometry can stand in for it depends on the
punch *pattern*. When the zeroed blocks form a *clean prefix* (every zeroed
block precedes every readable one, the pattern of a fully successful reclaim),
the live data begins at the first readable block. Because the bound is a key and
the punch is block-aligned, that block may *straddle* the bound, holding both
superseded keys below it and live keys at or above it. With resurrection
disabled, recovery restricts to that block's end key, dropping the straddling
block: this can lose up to one block of live suffix, but it never resurrects a
superseded key, which is exactly the trade the flag governs.

An *irregular* pattern — a readable block below a zeroed one — is positive
evidence the reclaim did not finish: the top-down pass punched its
higher-offset blocks and then hit a failure (or a crash) before reaching the
lower ones. Any readable block may then equally be an intact-but-consumed
block the pass never reached, so no geometry bound can separate consumed data
from live: anchoring anywhere either resurrects superseded rows or discards
live ones. With resurrection disabled such a table is *dropped* (its bound is
genuinely unrecoverable); enabling resurrection keeps the whole readable region
past the last hole, accepting the re-exposure by contract. The reclaim itself punches top-down and stops at the first
failure, so any failure (or crash mid-reclaim) leaves intact blocks strictly
below the zeroed ones — always the detectable irregular pattern, never
intact-but-consumed blocks masquerading as a live suffix above a clean prefix.
The only invisible case left is a reclaim whose very first punch failed: it
leaves no hole at all, indistinguishable from an unpunched table by
construction (no scheme can detect zero evidence), and the committed slice
output shadows that unrestricted survivor until a later compaction rewrites
it.

**The flag is an input to the run, not a state machine across runs.** A drop
whose *only* cause is the disabled resurrection flag (an irregular punch, or a
punched sidecar-less source whose whole-file recovery also failed) is decided by
the run that reads those bytes, and its file goes with the decision. Nothing is
stashed for a later run to reconsider: a run that stashed would hand the next one
a different directory than the one it derived from, and every later report would
describe a world the operator never handed the engine. Choosing to keep an
ambiguous region means running the repair *with* resurrection, on a directory no
default run has already repaired.

Whenever a bound is known or derivable, the table is recovered restricted; its
live suffix is never thrown away to avoid the ambiguous prefix. This holds even
when the live suffix is *itself* corrupt (a rare double failure): recovery
salvages the suffix's readable blocks, drops the corrupt ones, then reopens the
result restricted to the bound and re-records its sidecar, so a later
manifest-loss repair honors it. The readable part of the suffix survives; only
the corrupt blocks are lost, and nothing below the bound is resurrected. Only
the irregular-punch state above — where no live suffix can even be delimited —
drops a table, and the resurrection flag still recovers its readable region.

**Verification runs on every repair; the salvage flag only picks the remedy.**
Whole-file recovery is lazy on the data section and the manifest digest is
computed freshly from the bytes on disk, so admitting an unverified table would
*launder* any data-block corruption: the rebuilt manifest counts it recovered
and later integrity checks pass while reads of the affected block fail. Every
recovered table is therefore block-verified, with or without salvage. What
differs is the remedy for a damaged one: with salvage it is rewritten from its
readable blocks; without, it is set aside with a reason pointing at the
salvage-enabled repair. One exception is kept deliberately: a table whose
payloads all verify clean but whose ECC parity is partially rotted stays
admitted even without salvage — its digest over the rotted parity is exactly
the *attributable* state the in-place heal reconciles, so admitting it is the
entry into that repair, not a laundered digest.

**Salvage always re-restricts, on every path that reaches it.** Salvage rewrites
its source as a fresh, *unpunched* table that re-emits the straddling block's
sub-bound rows, so its output must be re-restricted to the bound or those rows
resurrect. This is a single step every salvage funnels through, whether salvage
was reached because block verification failed (the restriction is read from the
already-restricted view) or because whole-file recovery failed before producing a
table at all (the restriction is read straight from the `.restrict-bound`
sidecar). With resurrection disabled both re-impose the bound; with it enabled
both keep the whole readable region and clear the sidecar, since the unpunched
replacement would otherwise be wrongly restricted on a later repair.

**A sidecar proves a committed restriction.** Recovery honors a valid sidecar
even when the punch has not (yet) zeroed the prefix, so a sidecar that outlived an
*uncommitted* restriction would silently drop live keys. Tight-space compaction
rules that state out by ordering: the sidecar is written *strictly after* the
slice's version install commits, so its mere existence proves the restriction is
durable. An aborted slice crashes or returns before the install and so never
reaches the sidecar write — there is no uncommitted sidecar to leave behind, and
no rollback that must retract one. Only two on-disk states remain, both safe: a
sidecar present means the restriction is committed, so honoring its bound drops
only prefix the installed output already covers; and a slice that committed but
crashed before writing its sidecar leaves an unpunched input with no sidecar,
which still holds all the slice took from it. What a repair makes of the two
side by side is under [Compaction outputs beside their
inputs](#compaction-outputs-beside-their-inputs).

A tight-space slice output holds every key it consumed, with one exception. The
slice merge applies no bottommost GC (no tombstone drop, no seqno zeroing) and no
user compaction filter (its verdicts are deferred to the next normal
compaction). Merge operands it may fold into one record, at the sequence number
of the newest. So the output has even a tombstone whose deleted key also lived in
a surviving input's prefix but whose tombstone-bearing sibling was fully
consumed; an input can give up its prefix to it without a deleted key coming
back. The exception is a weak delete that meets its put: both go, as in every
compaction of every 8.x release, and the slice says in its metadata that it
dropped rows. Until the put's input is cut, the put
reads as live again beside such a slice, so a repair has to cut it even at a key
the slice does not hold ([below](#compaction-outputs-beside-their-inputs)). Space
is reclaimed by the hole punch, and a later normal compaction does the deferred
GC.

## Blob frontier resolution

A tight-space blob defragmentation punches the consumed prefix of a stale blob
file, `[data_start, frontier)`, and records the frontier in the manifest's
blob-restrictions section — its only durable copy (blob files carry no
sidecar). When the manifest is lost, recovery re-derives the frontier from the
punch geometry itself. Unlike an SST's bound — a *key*, which the block-aligned
punch cannot reproduce, hence the sidecar — the blob frontier is the *start
of a frame*, so the geometry recovers it exactly: the punch zeroes precisely
`[data_start, frontier)` and the first live frame starts at the frontier. A
block is punched only once every value it holds is consumed, so the frontier
never falls inside one.

Anchoring is structural, never length-based. The walk follows the file's frame
index, whose checksum vouches for every frame's place: a frame either reads as
zeros through its whole extent (punched) or verifies as a frame, and the
frontier is the end of the zeroed run at the data start, when the frame there
verifies. When it does not, the file is taken whole: content corruption is not
punch geometry and surfaces exactly as it would on an unpunched file. A hole
past that run does not move the frontier: a tight-space pass under
`Config::salvage_on_compaction` punches damaged frames out of the part that is
still live, and the values between the prefix and such a hole are live too.
Validation finds the hole as it finds any lost frame, and the file is salvaged
(below). Where the holes are those of a prefix punched only in part, the
consumed frames between them are kept, superseded by their relocated copies. A
file whose first frame is intact recovers with frontier `0` (whole file); this
also covers the committed-but-unpunched crash window, whose redundant prefix
is superseded by the relocated copies and reclaimed later — the same safe
fallback as an SST slice that committed without its sidecar.

The recovered file's digest covers the live region, `[frontier, end)`, and the
rebuilt snapshot re-persists the restriction from the recovered frontier, so a
later relocation resumes exactly where the punch stopped. No resurrection
question arises: blob bytes are reachable only through value handles, so a
frontier recovered too low exposes nothing. The rebuilt manifest's garbage
accounting is seeded with the punched prefix (whole-file metadata totals minus
the validation scan's live-suffix totals, the frames of values of their own
and the entries of values in blocks each against its own total): no future
compaction can observe the consumed frames, so without the seed the file's
charged objects could never reach its item count and blob GC could never
retire it.

Zeros through the *whole* data section mean every frame is gone: the relocation
completed and only the file's removal lagged the crash, or a pass under
`Config::salvage_on_compaction` relocated the prefix and punched out the rest,
all of it damaged. The file does not tell which. In the second case tables still
reference the lost values, so each table that lists the file is rewritten without
the entries that point into it (below), keeping its other rows and the ranges it
deletes. Another copy of
the same file that still holds its values is taken instead, and nothing is
dropped.
Recovery completes the drop instead of publishing an empty-suffix handle —
whole-file metadata over zero live frames would leave a file blob GC's
stale-byte arithmetic can never retire. No live data is discarded: the walk
proved nothing live remains. If the removal fails, the repair fails with
that error rather than committing a manifest: left in `blobs/`, the file
would make the next open's orphan sweep hit the same removal failure, so
claiming success would describe a tree that cannot open. Quarantine is not
a fallback here — it preserves damaged *data*, and this file holds none. A
retry after the filesystem is fixed completes the drop.

## Retention floor

A live tree refuses a snapshot read at or below its *retention floor*
(`Error::SnapshotBelowRetention`), and the manifest records that boundary with
the version so the refusal holds across a reopen: a GC compaction raises it to its watermark minus one (capped at the
compaction's own install seqno), a `clear`, a replacing ingestion, a table
drop or a compaction whose filter transformed rows to the install's own seqno.

A repair seeds the rebuilt manifest with the highest floor the store still holds
a record of. Which records there are depends on what was damaged:

| Damage | Where the floor comes from |
|---|---|
| The manifest loads; tables or blobs are damaged | the manifest, with the floors of the synced flushes it does not name yet, a damaged one included |
| The snapshot or its edit log is damaged | the snapshot's own section if it reads, then the log's edits up to the first damaged one, and the tables of flushes above the flush watermark those give |
| No manifest is left | the tables of flushes |

An edit carries the floor as a whole value, not as a change, so the last one that
reads decides, and it counts even when the snapshot under it does not read. A
table carries a floor only as the last table of a synced flush that itself
collected history; it counts whether the repair keeps the table or not, since
what the flush collected is gone either way. Two kinds of table are left aside:

- Those of flushes the readable part of the manifest already decides. Its floor
  counts them, along with a later `lower_retention_floor`, which they would undo.
- Those a `clear` or a replacing ingestion dropped, by its replace mark (below):
  they describe content the tree no longer holds.

A floor a compaction, a `clear` or a table drop raised is in the manifest alone.
Lost with it, that floor cannot be derived: a GC compaction zeroes the seqnos of
the rows it settles, so a table's highest seqno reads as `0` precisely on the
trees where history was collected. The repair does not guess it high either (say,
at the highest persisted seqno): the external-WAL reconciliation that follows a
repair ([external-wal.md](external-wal.md), section 4) restores intermediate
snapshots and reads them back, so a guessed floor would refuse history the caller
has just made whole. The report says when a record may be missing:
`RepairReport::unknowable_losses` is then not empty. It names the manifest when
none loaded, and a returned flush of which a table is missing. While it is empty,
the repaired tree's floor is the one the tree had. A lowering whose record is lost
leaves the higher floor in place, which refuses more and serves nothing wrong.

`Config::repair_retention_floor(floor)` raises the seeded floor for a caller that
knows a higher one, and never lowers it. It is taken as it is, and a floor above
the newest write refuses the latest state too. No resurrection question arises:
the floor discards nothing, it only declines to answer what cannot be answered
honestly.

## Compaction outputs beside their inputs

A compaction writes its outputs before the edit that installs them and removes
its inputs after it, so a crash can leave both on the disk. Both must not be
kept: a merge operand in an input would count again beside the output that folded
it, and a row a compaction filter removed would come back. Each output records
the ids of its run's inputs, its place among the run's outputs, whether it is the
last of them, and whether a filter changed what it holds. From these a repair
without a manifest decides, run by run:

- **An output whose inputs are all there whole** and that no filter changed is
  left out: the inputs hold all it does.
- **A slice of a tight-space pass whose inputs are restricted past it** is kept
  beside them: it holds the only copy of what they gave up. An earlier pass may
  have restricted them instead, so a restriction alone does not tell; a record
  of the slice that no input holds any more does. The restrictions of one slice
  are recorded input by input, and a crash can come between two of them. The
  repair then completes them: an input not yet restricted is cut behind the last
  key of the slices kept, or left out where they hold it whole. It gives up no
  key they do not hold, and no row a damaged slice may have lost, unless a weak
  delete took a put with it in one of the slices. The missing key is then no sign
  of a loss, and their last key does not tell how far the pass came. A pass ends
  each slice before one key for all its inputs, and such a slice records that key
  in its metadata, so the cut is made there, and the input gives up every key
  below it. If such a slice is damaged as well, a key it lacks was either lost
  with a block or deleted, and nothing on the disk tells which. The key is not
  read from the input, so no deleted one comes back, and the ranges the slice
  lost are in `lost_coverage` for the replay. A repair that still has the
  manifest ends the same: every input there had given the key up. A slice written
  by a release that did not record its end is taken to end at its last key; under
  a comparator other than the byte order there is then no key to name for the
  cut, so only an input held whole gives way there. An input that has to stay
  overlaps the slices: without
  a merge operator both are kept and read right, with one the repair fails with
  `Unrecoverable` and removes nothing.
  The last slice consumes the rest of every input, and they are removed one by
  one. One that is gone may therefore have been consumed by a slice whose rows
  the others seem to hold: such a slice is kept, and the others give way to it.
- **An input the surviving outputs hold whole**, by their key ranges in an
  unbroken row or because every output of the run is there, is left out. So are
  the inputs that input was itself compacted from, except one restricted past a
  slice, which still holds the rest of its rows.
- **A run that proves neither, with every input still there whole**, gives way to
  its inputs: it is taken for one cut short before its install. One that was
  installed and lost an output before its inputs were removed looks the same. No
  row is lost by this. Rows a compaction filter removed can be read again until
  the next compaction asks the filter; the report's `excluded_files` says so for
  such an output.
- **A run whose inputs no longer hold all their rows** keeps its first outputs.
  A run writes its outputs in key order, so the unbroken row of them from the
  first holds all the run kept of its inputs up to its last key. Each input is
  cut behind that key or, where it ends below it, left out, so no row is read
  twice; the outputs behind the first one gone are left out where all the inputs
  are still there. What a damaged input held behind that key is lost and
  reported: in `lost_coverage` or, when its metadata does not read, in
  `unknowable_losses`. That the inputs lack rows is read off the tables, never
  noted anywhere: one is damaged or gone, one is restricted past the first
  output, or none reaches down to where that output starts. The repair records
  each cut in a `.restrict-bound` sidecar right after its commit and before it
  replaces a damaged input, and replaces none if a sidecar cannot be written
  (`RepairedButUnopened`). The next open or a retry of the repair finishes it in
  the same order, and fails without replacing anything while a sidecar still
  cannot be written. So wherever it is
  stopped, and with the manifest it wrote lost as well, the next repair finds
  one or the other and decides the same.
- **A run with an input gone or emptied and every output there, one or more
  damaged**, was installed, and the inputs left are the ones the tree was
  removing. Under a merge operator, or where the run removed rows, they are left
  out, and the damaged outputs are salvaged as any table is: the report names
  what they lost. Elsewhere the inputs stay beside the outputs, as they may still
  hold a row an output lost.
- **Where the first outputs cannot be told**, a run with an input gone or
  emptied was installed and has lost an output since. This is so when an output
  starts above an input that still has rows below it, when an output behind the
  one gone overlaps an input still there, when the run was split by key ranges,
  when an older table one of the inputs was compacted from is still
  there, or when the comparator is not the byte order and an input would have to
  be cut. Where keeping the two would count operands twice or bring filtered
  rows back, the repair fails with `Unrecoverable`. A tight-space slice
  reads the same when none of its restrictions could be written, the process ran
  on and removed an input the slice had consumed whole, and the manifest was lost
  before the next open, which writes them again.

The record is in the output's own metadata, so it is gone with the output. A
tree empties the tables a compaction consumed without syncing that, and a power
loss may keep the emptying of an output a later compaction consumed and undo
that of its older inputs. It may bring back the file of a table that a range
drop or an eviction removed, too. Nothing on the disk then tells those files
from live tables, and the repair keeps them. A snapshot that still reads does
not help once its edit log is lost: a table it does not name may have been
installed after it, and leaving that one out would lose live rows. A caller
whose log is whole starts over instead ([external-wal.md](external-wal.md),
section 4).

## Replacing ingestions

A replacing ingestion (`AnyTree::replacing_ingestion`) writes its tables
first and installs them afterwards, in one version that holds them and nothing
else. Two things about that install are in no table: whether it happened, and
which tables it dropped. A table of the ingestion is finished before the
install, so it reads the same whether the install followed or the power went
first; and the tables the install dropped are removed after it, so one still
on the disk reads as any table does.

The install drops the earlier content, so a table or blob file of the
ingestion damaged between its writing and the install would be all that is left
of its rows. `finish` trusts that the writes succeeded. `finish_verified` reads
every file of the ingestion back whole first, through the file system it was
written through, and compares it with the digest taken while it was written. A
file that reads otherwise (`PreparedFileMismatch`) or not at all
(`PreparedFileUnreadable`) fails the call before the install: the tree keeps
its earlier content, the ingestion's files are removed, and the ingestion can
be repeated. The check vouches for the bytes the file system returns. It does
not drop the page cache, so it does not show that the storage medium holds
them. Its reads are charged to the tree's compaction rate limiter
(`Config::compaction_rate_limit`): with a rate set, a large replacement is read
back at that rate, beside writes and flushes, which go on meanwhile. The install
after it is that of `finish`.

The install records both in the tables folder. A replacing ingestion takes an
id of its own when it starts and writes it into each of its tables
(`descriptor#replacing`). Once the manifest naming the install is durable, the
install leaves one empty file, `{ingestion id}.replaced-{bound}`: a **replace
mark**. Its presence says every table of that ingestion was installed, at
sequence offset 0 as every replacing install is. One name in one folder is
there or is not, so the install is proven for all of its tables or for none:
no crash leaves a repair with part of the replaced content. An ingestion that
wrote no table leaves its mark all the same, for the bound alone, and so does
`clear`, which installs an empty tree the same way, under a number of its own.

`bound` is the L0 recency the install gave its run, a number taken from the
tree's table counter while no flush was under way. A flush takes its recency
from the same counter when it starts, and a compaction output carries the
highest recency among its inputs, so every table that was in the tree at the
install has a recency below `bound`, and every table written after it (a later
flush, a merge of the run with later tables) has one at or above it.

A repair without a manifest reads the marks before any table:

- A table of a replacing ingestion whose ingestion **has** a mark is recovered
  at offset 0 and at the mark's recency, the place its install recorded.
- A table of a replacing ingestion **without** one was never installed: the
  ingestion was cut short, or failed. It is left out, as an adding
  ingestion's table is, whose offset went with the manifest. Naming a
  replacing ingestion in its meta block, it is not mistaken for a flush at
  seqno 0.
- Every table whose recency lies below the highest bound any mark gives was in
  the tree before that install, which dropped it. It is left out and removed
  once the rebuilt manifest is durable, with the blob files nothing else
  refers to. Nothing is lost with it, so the report lists it among the
  excluded files, not the unreadable ones.

The mark is a fact about a committed install, written by the engine after the
commit and never by a repair. It stays while the tree is open, past the last
table of its ingestion: the bound holds for as long as a file the install
dropped can still lie on the disk. An open removes every file its manifest
does not name, and then every mark whose ingestion the manifest holds no table
of; for an ingestion it does hold a table of, it puts back a mark that is
missing (the manifest holds the recency) and syncs the folder of one that is
there, since the sync that followed its making may be the one that failed. A
checkpoint makes the marks of the ingestions whose tables it links. A
compaction output needs none: it records its own recency and is installed by
its compaction. The same goes for a relocated copy of a replacing ingestion's
table, which records the source's place itself.

With a manifest that loads, none of this is consulted: the manifest names the
live tables, and what it does not name goes before the scan.

## Blob frame validation and salvage

Before a blob file's digest is recorded, its live frame range is walked frame
by frame. Recording a digest over damaged content would *launder* the
corruption: every later integrity check passes (the file matches its recorded
digest) while reads of the affected values still fail. Framing checks alone
are not enough — the frame checksum is unkeyed and covers only the on-disk
bytes — so the walk verifies four independent properties: every frame decodes
and checksums cleanly with no resynchronization; every compressed payload
actually decompresses (a re-stamped checksum over an undecodable payload
frames cleanly, yet every live read fails); frame keys never regress under
the tree comparator (individually-valid frames reordered on disk break the
sorted-input contract the relocation merge scanner relies on); and, for an
unpunched file, the metadata counters — item count, uncompressed byte total,
the bytes of its frames and of its blocks, the entries its blocks hold, key
range — match the scanned frames (blob GC's arithmetic trusts those counters,
so an understated total could reclaim a file whose uncounted frames are still
referenced). A file that fails any of these is never blessed as-is. It is
**salvaged**: every frame that verifies and decodes is re-emitted into a
compacted replacement under a fresh id (a value's own frames as they are, the
values of a block into new blocks under the same codec, a file compressed
against a dictionary under the dictionary its descriptor names, which the
repair resolves from the tree's), and each record's place in the replacement is
retained; the damaged original is removed once the manifest naming the
replacement is durable. A damaged frame costs its own values when the frame
index places the frames; when the index itself is damaged, the frames after
the first damaged one are conservatively surrendered (their boundaries are
unprovable).

A salvaged blob file is compacted, so every surviving record lands at a new
place. The SSTs referencing it are then **rewritten** through the salvage
pipeline rather than set aside: each indirection entry is re-targeted at its
record's new place, and only entries whose record was lost are dropped — the
lost key reads as absent afterwards, never as an error, and intact live data
is never discarded over a reshaped dependency. The same rewrite drops a stale
handle that points below a punched-but-intact blob file's frontier (a
pre-relocation SST left behind by a crash). A *restricted* survivor is
rewritten like any other, with its bound re-imposed on the copy through the
single path every salvage output funnels through — the rewrite re-emits the
straddling block, so an unrestricted copy would resurrect the rows the
restriction hides. A blob file with no record left to recover, its frames all
damaged or all punched, costs the entries that reference it and nothing else of
their tables. A table is still set aside, deterministically and with the original
preserved, when its reference list cannot be read, or when it lists a blob file
that is missing or cannot be opened.

The blob publish and the table rewrites are separate steps, and the relocation
is made **crash-consistent** by carrying nothing between runs. Each rewritten
table is published under a FRESH id beside its untouched source, so a crashed
attempt leaves the source exactly where the retry looks for it and the retry
re-derives the same deterministic rewrite from the same inputs — there is no
recorded remap for it to re-adopt and no stamp for it to recognize. Sources
are set aside only AFTER the manifest commit, through the backend each was
found under (a per-level route's tables live in their own namespace). A copy
whose restriction could not be re-imposed is removed, or moved out of the scan
when the directory refuses removal, so it can never be adopted later as an
unrestricted table; if neither is possible the repair fails on that error.
The one residue this leaves is a crash in the window between publishing a copy
and committing the manifest: the retry then adopts both the source and that
copy, which costs a duplicate L0 run of identical rows (compaction collapses
it, and the change-feed enumeration deduplicates copies across sources) but
never loses data.

## Losses a compaction recorded

Under `Config::salvage_on_compaction` a compaction records what it could not read
of its inputs: key ranges in the table's `damaged_ranges` section, and entries
whose value was lost (see
[data-integrity.md](data-integrity.md#compacting-over-damage)). The record is part
of the table, not of the manifest, so a rebuild keeps it, and reads of those keys
go on failing with `Error::Damaged`. A salvaged copy of such a table carries its
ranges over; without them it would let older versions of the keys show.

A salvage itself records no range. The rows of a block it drops read as absent, or
as an older version, and the repair's report names them. That holds too for the
blocks and frames a tight-space pass punched out and no compaction had reached when
the manifest was lost.

## Delete-mask resolution

A columnar SST records positional deletions in a delete bitmap, and the meta
block binds the bitmap's content hash. During recovery there is no whole-file
digest to cross-check, so the bitmap must authenticate against that recorded
hash before it is applied; an equal-cardinality but forged substitution would
otherwise mask the wrong rows.

An unauthenticated bitmap (forged, corrupt, or degraded) cannot be applied
faithfully: applying it masks the wrong rows, and ignoring it resurrects the
deleted ones. With resurrection disabled, the table's correct visibility is
unrecoverable, so it is excluded, and the flag recovers it by accepting
resurrection. A transient fault while checking the mask propagates for retry
rather than being read as an unauthenticated bitmap.

The same reasoning covers a corrupt catalogue that could *conceal* a deletion
section rather than corrupt a present one: its visibility is equally
unrecoverable, so by default it is excluded and the flag recovers it by accepting
resurrection. The flag governs policy, not mechanism: enabling resurrection
opens the door, but recovery can only walk through it where salvage can actually
re-emit the table. Salvage does not re-emit a damaged range-tombstone table, so
such a table is excluded whatever the flag; the delete-bitmap path, which salvage
can re-emit, is where the flag has observable effect. A table that is whole itself
and is rewritten only because a blob file it references lost values keeps its
range tombstones, also when none of its rows is left. An exclusion forced by
salvage's mechanical limits is still a valid tree that opens with no manual step,
not a dead-end.

## What recovery must never do

- **Throw away a whole table to avoid an ambiguous fragment.** A restricted
  SST's live suffix is always recovered; only the ambiguous prefix is dropped.
- **End at "recovered but broken, repair by hand".** There is no manual-repair
  step; the flag is the only decision, and both of its settings yield a valid
  tree.
- **Silently resurrect.** With the flag at its default, no lost tombstone or lost
  restriction ever brings deleted or superseded data back.
- **Turn a retryable fault into a permanent verdict.** Transient I/O propagates;
  it never becomes a keep-or-drop decision.

## Known weak spots

Stated explicitly rather than left to be rediscovered. Each is a place where
the model above is not yet fully realised, with the consequence spelled out.

**A repair excises prefixes only.** A restricted SST carries a single lower bound and
a punched blob file a single live-data frontier, so both express "everything
before this point is gone" and nothing else. The `damaged_ranges` section can
say that keys in the *middle* of a table are lost, but only a table being written
takes one. In the tight-space regime, where a copy is
impossible and excision is the only tool, a mid-file break therefore forces a repair
to choose between restricting past the hole (discarding intact live data below
it, against the invariant) and rewriting (needing space that is not there).
The derivation engine is not the obstacle: `dropped_data_extent_is_zeroed`
already walks a *set* of punched extents, bounds each by the next one, and
finds holes deep inside a surrendered tail — it simply reports one boolean.
The obstacle is the read model, below.

**An interior hole cannot mean "absent" — and does not.** A key range that a
table no longer covers falls through to older versions in lower levels, which
is why a lost prefix is expressed as a key-range *restriction* rather than as
missing rows. The table's key range stays contiguous around an interior hole, so
treating an excised block's rows as absent
would resurrect superseded versions of exactly those keys — silently, and
regardless of `allow_resurrection`. Reads therefore take the filesystem
reading: one that resolves into an excised extent fails with
[`Error::Excised`](crate::Error::Excised), the equivalent of `EIO` on a bad
extent, so the loss is reported rather than papered over as rotted bytes
(which would invite a heal that can never succeed) or as a missing key.

That check costs nothing and stores nothing: an all-zero extent identifies
itself, so the classification happens on the failure path at read time, which
is precisely what lets an in-place excision survive a crash unrecorded. Under
`Config::salvage_on_compaction` the next compaction over the table turns the
hole into a recorded range, from which reads fail with `Error::Damaged` even
where a filter would have passed the table by.

**A block destroyed at the punch boundary is indistinguishable from a larger
punch.** The standalone verifier derives a restricted file's live frontier
from geometry alone: it walks frames, and the FIRST all-zero gap fixes the
frontier and ends the derivation. That holds because a reclaim works top-down
from the start of the data section, so its holes are the earliest in the file
— a partially completed pass can leave an intact block ahead of them, but
never live data ahead of a later hole. A gap appearing after the first is
therefore a destroyed live block, and is reported rather than skipped.

What geometry cannot separate is a block destroyed *immediately at* the
boundary: its zeros merge with the reclaimed prefix into one continuous
region, and nothing in the file says where the reclaim was meant to end.
Resolving that needs the restriction's key bound mapped onto block offsets,
which requires the block index — out of reach for a path-based walk that holds
only a filesystem reference and no open table. Callers that do hold a table
pass the exact frontier in and are unaffected.

**A replace whose mark is not durable.** The mark follows the durable install,
so a power loss between the two leaves an install without it. The manifest
names the tables, and the next open marks the ingestion from it; a manifest
lost before that open leaves the repair with tables no mark proves, and it
leaves all of them out as never installed. The earlier tables are removed
only once the mark is durable, so they are still on the disk then, and the
repair rebuilds the earlier content: the ingestion had not returned. A mark
that could not be made, or whose folder did not sync (the filesystem refused
it), does not fail the replace, which is installed and durable by then; the
earlier tables then stay on the disk until the next open, which marks the
install and removes them, and a manifest lost before that open leaves the
repair with the earlier content and whatever was written after the replace,
without the replaced rows.

**The publish phase is a sequence of renames, not one atomic act.** Publishing
under fresh ids reduces this to "write new files, then commit the manifest",
where only the commit is observable — but the file writes themselves are
several operations. They are safe because nothing references the new ids until
the commit, and unreferenced files are swept; the residual exposure is disk
space held by orphans between a crash and the next open, not correctness.

**Repair assumes an exclusive tree.** It runs single-threaded against a tree
nobody else has open, and holds the cross-process directory lock for its whole
duration (a second acquirer fails fast rather than interleaving). The lock is
opt-out through configuration, and where it is disabled the assumption is
procedural again and a concurrent writer is undefined. Note that a lock
addresses concurrency only — it is not a substitute for any of the
crash-safety properties above, which must hold even for a single process that
dies mid-repair.
