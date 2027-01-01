# Data integrity & durability

Every record this engine stores is checksummed end to end: from the in-memory
memtable, through each on-disk data block, to the manifest that ties a version
together. On top of that detection layer the engine offers optional Reed-Solomon
error correction, a self-healing scrub, and AAD-bound encryption at rest. The
default configuration detects silent corruption everywhere and refuses to serve
or commit data it cannot vouch for; opt-in layers turn detection into recovery.

This document is the full map of that surface: what each layer protects against,
how to configure it, and how the engine behaves when it meets corruption it can
and cannot recover from.

## End-to-end integrity at a glance

| Stage | Mechanism | Detects | Corrects | Default |
|-------|-----------|---------|----------|---------|
| Memtable (RAM) | Per-KV digest at insert (`AtInsert`) | RAM bit-flip during a record's memtable residence | n/a | off (opt-in) |
| Data block (disk) | Block XXH3-128, bound to table id + offset | Bit-rot of the block as written; a valid block read in another block's place | n/a | always on |
| Data block (disk) | Per-KV digest footer (`AtBlockCompile`) | Which record in a block diverged | n/a | off (opt-in) |
| Data block (disk) | Page ECC parity trailer | Bit-rot of the block | yes (SEC-DED / XOR / Reed-Solomon) | off (opt-in) |
| Data block (disk) | AAD-bound AEAD | Tampering, block-swap, codec/epoch relabel + confidentiality | n/a | off (opt-in) |
| Blob frame (disk) | Header CRC + frame XXH3-128 over entries and payload; a checksummed frame index | Bit-rot of a frame, its lengths or its keys; a frame read at another frame's place | n/a | always on |
| Manifest | 5-layer hardening (XXH3-128 + ECC + AEAD + footer mirror) | Bit-rot, partial write, file substitution | partial (ECC / mirror) | mirror on, rest opt-in |
| On open | Manifest recovery modes | Malformed manifest records | drops a torn edit-log tail (opt-in) | `AbsoluteConsistency` |
| On compaction | Salvage (`Config::salvage_on_compaction`) | A block or blob value of an input that cannot be read back | no: keeps the rest, and reads of what was lost fail | off (opt-in) |
| Out of band | `verify_integrity`, `patrol_scrub`, `sst-dump verify`, `Config::repair` | Latent corruption anywhere | scrub heals; repair rebuilds manifest | n/a |

The rest of this document details each layer.

## Block checksums (always on)

Every on-disk `Block` (data, index, filter, manifest section, footer) carries an
XXH3-128 over its on-disk bytes in its header. The read path verifies it before
decoding, so a single flipped bit on disk surfaces as a typed
`Error::ChecksumMismatch` rather than a silently wrong value. This baseline is
part of the on-disk format and cannot be turned off: it is the floor every other
layer builds on.

A block of a table stores that checksum XORed with `(table_id << 64 | offset)
+ 1`, the table's id and the block's byte offset in the table file packed into
128 bits (a context checksum).
The payload still verifies wherever it is read, but the stored value matches it
only at the place the block was written, so a checksum-valid block served from
another place (a misdirected read or write, a remapped sector, two blocks
swapped by a copy error) is refused as `Error::ChecksumMismatch` instead of
being read as the block the index points at. A meta block is bound to its
offset alone, since it is what a reader without the manifest learns the table's
id from. Blocks outside a table (manifest sections, a blob file's meta) are not
bound. Relocation and salvage, which copy blocks into another table or offset
with their payloads untouched, re-bind each copied block to where it lands.

The binding is unkeyed, so it detects accidents, not an adversary who can
rewrite the file: that is what AAD-bound encryption is for.

## Per-KV checksums

Block-level XXH3 covers the bytes as written to disk, but only as one digest over
the whole block. A per-KV checksum gives finer protection: it pinpoints the
corrupt **entry** rather than just the block, and (at insert) also covers the
record's lifecycle in RAM.

Configured through `RuntimeConfig` (live-toggleable via
`Tree::update_runtime_config`; a change takes effect on the next flush /
compaction, so compaction migrates the choice without downtime):

- **`kv_checksums: KvChecksumPolicy`** selects which data blocks get a per-entry
  checksum footer:
  - `Off` (default): no per-KV footer, zero overhead.
  - `AllLevels`: every data block on every level.
  - `PerLevel(LevelMask)`: only the selected LSM levels (e.g. the hot tier), so
    cold archival levels skip the per-entry cost.
  - `PerTable(TableIdRange)`: only an inclusive table-id span (e.g. a
    compliance-sensitive table) opts in.
- **`kv_checksum_algo: ChecksumAlgorithm`** selects the digest: `Xxh3_64` (8-byte,
  fastest on SIMD hardware, default), `Xxh3Low32` (the same digest truncated to 4
  bytes), or `Crc32c` (4-byte, `crc32c` cargo feature).
- **`kv_checksum_compute_point: KvChecksumComputePoint`** selects *when* the
  digest is computed:
  - `AtBlockCompile` (default): at flush / compaction. No memtable overhead;
    covers the on-disk lifecycle but not the memtable-residence window.
  - `AtInsert`: at `tree.insert` / `WriteBatch` insert, then re-checked at flush.
    Closes the memtable-residence window, so a RAM bit-flip that corrupts a
    record while it sits in the memtable (the seconds-to-minutes before flush) is
    caught and surfaced as `Error::MemtableKvChecksumMismatch`. Requires a 4-byte
    algorithm so the digest fits the skiplist node's reserved slot with zero size
    growth; the algorithm is stored per node, so a mid-memtable algorithm change
    cannot misverify earlier records.

### Footer-wrapped layout

A per-KV-checked data block is a standard `Data` block payload, byte-for-byte
identical to a plain block, followed by a trailing footer:

```text
[ standard Data-block payload ]
[ kv_checksums_array: count × digest_size ]   little-endian digests
[ kv_checksum_algorithm: u8 ]                 ChecksumAlgorithm wire tag
[ kv_count: u32 ]                             entry count, little-endian
```

Wrapping rather than prefixing keeps the inner payload identical to a plain data
block, so the standard decoder / point-read / seek paths run on the inner slice
unchanged. The reader splits the footer off the end and verifies per-entry
digests only on the scrub / paranoid path; the block-level XXH3 already covers
the on-disk bytes on the hot read path. Footer presence is learned out of band
from the per-SST meta descriptor, so the hot paths never test a per-block flag.

### Digest domain

Each digest covers the entry's **logical content**, not its on-disk encoding:
`value_type ‖ seqno (LE u64) ‖ len(user_key) (LE u32) ‖ user_key ‖ value`. The
explicit `len(user_key)` frame keeps the domain injective across the key/value
boundary. Because the domain is logical, it is invariant to restart-interval
re-encoding, so a record's digest is reproduced every time a compaction re-packs
it: recompute and carry always agree, which is what lets `AtInsert` verify a
record at flush against the digest fixed at insert.

## Page ECC (correction at rest)

Where per-KV checksums and block XXH3 *detect* corruption, Page ECC *corrects*
it. It adds a parity trailer outside the block payload (so the inner block stays
decodable as-is) and is verified by the block's own XXH3 before decompress. ECC
is off by default; enable it with the `page_ecc` cargo feature plus
`Config::page_ecc` (SST data blocks, tree-static at open) and/or
`RuntimeConfig::page_ecc` (manifest blocks, live). `RuntimeConfig::ecc_scheme`
selects the algorithm, ordered cheapest-first:

- **`Secded`**: Hsiao SEC-DED per word: single-bit correct + double-bit detect.
  The cheap fast path that heals the overwhelmingly common single-bit flip before
  any heavier scheme runs.
- **`Xor`**: one XOR parity shard over `data_shards` data shards. Recovers a
  single lost or garbled shard.
- **`ReedSolomon { data_shards, parity_shards }`**: `parity_shards` Reed-Solomon
  parity shards (needs `>= 2`; single parity is expressed as `Xor`). Recovers up
  to `parity_shards` simultaneously corrupt shards.

Turning ECC on upgrades the detection layers from "detect and refuse" to "detect
and recover" with no change to call sites: the block layer transparently emits
and consumes the parity trailer.

## Self-healing

ECC corrects on read, but a corrected-on-read block is still corrupt on disk
until it is rewritten. Two mechanisms close that loop:

- **Auto-heal** (`RuntimeConfig::auto_heal`): after a read repairs a block via
  ECC, schedule a compaction rewrite so the healed bytes land on disk.
  Correction-on-read happens whether or not auto-heal is on; auto-heal only adds
  the durable rewrite.
- **Patrol scrub** (`scrub::patrol_scrub(tree, &options) -> PatrolScrubReport`):
  a proactive sweep that reads every block to surface latent errors before a
  reader hits them, healing along the way when auto-heal is enabled. Run it on a
  schedule (leader-only in a clustered deployment) to keep cold data from
  accumulating undetected bit-rot.

## Tamper-evident encryption at rest

Block encryption is AAD-bound: the AEAD additional-authenticated-data binds each
block's identity and transform context, so confidentiality comes with tamper
evidence. Beyond plain content tampering (any AEAD catches that), the AAD binding
detects block-swap (intra/inter-table), dictionary substitution, key-epoch
downgrade, cipher-suite downgrade, and compression-type relabel; each surfaces as
a typed decrypt error instead of a silently wrong plaintext. Enable it with
`Config::with_encryption(provider)` (AES-256-GCM or ChaCha20-Poly1305); off by
default, byte-identical to the non-encrypted format when disabled.

The exact wire format, AAD field layout, and the full threat-model matrix are
documented in **[aad-block-format.md](aad-block-format.md)**.

## Manifest hardening

The per-version manifest file (`v{N}`) is stored as a sequence of standard
lsm-tree `Block`s: one `BlockType::Manifest` Block per section, plus a
`BlockType::ManifestFooter` Block at the tail carrying the table of contents and
the manifest layout version. Every Block goes through the same XXH3-128 /
optional ECC / optional AEAD pipeline data Blocks use, so every protection that
applies to a data Block automatically applies to the manifest.

Five layers compose the manifest's integrity surface. L1 and L4 are always on as
part of the on-disk format; L2, L3, and L5 are independently configurable
(compile-time feature, encryption provider, or runtime config):

| Layer | Defends against | Config knob | Default |
|-------|-----------------|-------------|---------|
| L1, Block XXH3-128 | Bit-rot detection per section / footer Block | Always on (`Block` invariant) | always on |
| L2, Page ECC (Reed-Solomon (4, 2)) | Bit-rot recovery per Block | `RuntimeConfig::page_ecc` for **manifest Blocks** (current release) + `Config::page_ecc` for **SST data Blocks** (compile-time `page_ecc` feature gates both) | off (opt-in) |
| L3, AEAD encryption | Tampering detection + confidentiality | `Config::with_encryption(provider)` | off |
| L4, Footer Block tail hint | Reader locates footer without scanning | Always on (trailing `u32` size hint) | always on |
| L5, Head footer mirror | Partial-write / tail-bit-rot recovery via mirrored copy at offset 0 | `RuntimeConfig::manifest_footer_mirror` | on |

Manifest-side ECC and the head mirror are reachable through
`Tree::update_runtime_config` (for L2 *on manifest Blocks* and L5); SST data-block
ECC is tree-static via `Config::page_ecc` at open time and not affected by runtime
updates. AEAD is supplied at open via `Config::with_encryption` (L3). Runtime
toggles take effect on the next manifest write, and existing on-disk manifests
stay readable in their original format because each Block self-describes via its
header.

Failure-mode coverage with the defaults (mirror on, ECC off, AEAD off):

- **Bit-flip inside one section Block**: XXH3 surfaces it, other sections + the footer Block still read correctly (per-section isolation; see [`manifest_blocks::reader::tests::reader_isolates_corruption_to_one_section_other_sections_readable`](../src/manifest_blocks/reader.rs)).
- **Tail footer Block corruption**: reader falls back to the head mirror at offset 0 and continues.
- **Partial write mid-update on a fresh `v{N+1}`**: the snapshot is written as `v{N+1}.tmp` and only a rename after its bytes are synced gives it the name `v{N+1}`, so a crash mid-write leaves a temporary recovery never reads and `v{N}` installed. A name visible after a failed folder sync is taken back; one that cannot be is reported as an unknown outcome. A `v{N+1}` damaged after its install is detected at open time: the reader's tail-footer + head-mirror probes both fail and `Tree::open` surfaces `ManifestFooterInvalid`. The head mirror inside each `v{N}` is a copy of THAT file's own tail footer Block (for tail-bit-rot recovery within one version), not a snapshot of a prior version's TOC.
- **Accidental file substitution / mislinking**: every snapshot carries a `version_id` section, and an open checks it against the id in the file's name before reading anything else, so a snapshot copied or renamed onto another id is refused. The footer's TOC holds each section's XXH3-128, which each section Block's own header carries too, so a section is bound to the footer that names it: a bit-flip that per-Block Page ECC heals on read leaves the TOC checksum unchanged and still reads. XXH3-128 is **not** a cryptographic MAC: an adversary with write access can craft matching content. Enable `Config::with_encryption(...)` (AEAD per Block) for adversarial tamper resistance.

Turning ECC on (`page_ecc = true`) upgrades the first three rows from "detect and
refuse" to "detect and recover" without any change to call sites: the Block layer
transparently emits / consumes the parity trailer per Block.

## Manifest recovery modes

The manifest has two parts with different failure shapes, and recovery treats
them differently:

- **The snapshot** (`v{N}`) is written whole under a temporary name, then
  installed by the rename to `v{N}`. Every section is one checksummed Block
  bound to the TOC, and the `version_id` section to the file's name, so a
  snapshot is either the one the writer installed or it is damaged. There is no torn-tail case to tolerate: any decode
  failure inside a snapshot section fails the open in every mode.
- **The edit log** is appended to after the snapshot, one framed record
  (length + XXH3-64) per version edit. A power loss mid-append leaves a record
  the writer never finished and never acknowledged. A fully framed record whose
  digest or decode fails is different: it was committed, and its bytes changed
  afterwards. A synced flush writes no record at all: its tables carry the
  flush's number and their place in its run, and an open installs every whole
  flush above the watermark the manifest records. Each flush's tables name the
  last flush that had returned before it; a flush so named that is missing or
  does not read whole was damaged after it returned and fails the open, for a
  repair to salvage: with `DamagedFlush`, which `open_or_repair` repairs, when
  its bytes prove the damage, and with `Unrecoverable` when none of its tables
  is found or a dictionary the tree does not hold keeps one from reading, since
  the configuration may be what is wrong. Any other flush that is missing a
  table, or a block or blob frame that does not check, failed or is the latest
  (which nothing names yet): it is taken for one a power loss cut short, the
  tables of it that open are set aside as `{id}.torn-flush`, and it is left out
  in every mode. A flush that a later flush began after without naming it as
  returned failed, and is set aside whole or not: a retry wrote its memtables
  again. A table that does not open at all carries no mark tying it to
  a flush, and is removed as any file no manifest names is. Damage to the latest
  flush before a later flush or a persist names it is therefore indistinguishable
  from a cut-short flush and drops its writes, as a torn log tail does. A
  caller that drops its own journal once a flush returns is covered against a
  power loss; to be covered against that damage too, it calls
  `persist_flushes` (one manifest write and sync) before dropping the journal.
  After an open, `get_highest_persisted_seqno` marks where the tree's contents
  end, and a caller that kept its journal replays from there.

`Config::manifest_recovery_mode` decides only what happens to the first shape:

| Mode | Torn edit-log tail | Damaged committed record (snapshot or edit log) |
|------|--------------------|-------------------------------------------------|
| `AbsoluteConsistency` (default) | Fails the open with `TornManifestEditLog { kind: "truncated" }` | Fails the open |
| `TolerateCorruptedTailRecords` | Dropped; the tree opens at the last complete edit | Fails the open |

A log that is missing altogether fails the open in both modes; `open_or_repair`
repairs it. The one exception is an install a power loss cut short: the
generation before it is still there, or it was the tree's first. Nothing was
appended to such a log yet, so it is taken as empty and the tree opens. The
generation before is removed once the install is durable, but on a best-effort
basis: where that removal failed, or a power loss undid it, a log lost later with
edits in it reads the same, and the tree opens as of the snapshot.

A log whose *end* was cut off by later damage is not told from a torn append. Cut
inside a record it reads as torn, and the mode decides as in the table:
`AbsoluteConsistency` fails the open, `TolerateCorruptedTailRecords` opens the
tree as of the last complete record. Cut between two records it reads as the
whole log it once was, and the tree opens as of the last record left in both
modes. A caller with a journal of its own sees that in
`get_highest_persisted_seqno`, which is then below what it noted, or not at all
if the lost edits added no newer seqno.

No mode opens past a damaged committed record. On open the engine deletes every
table and blob file the recovered manifest does not name, so a mode that dropped
a committed record would also delete the files that record named: the data it
described would be lost, not hidden. The files stay on disk until the operator
decides, and `Config::repair` rebuilds the manifest from them (below).

This matches RocksDB and Pebble: both read the MANIFEST with checksums verified
and fail the open on a corrupt record. RocksDB's `best_efforts_recovery` covers
missing or truncated files, not a record whose bytes changed.

## Point-in-time recovery

`Tree::create_checkpoint(target_path) -> CheckpointInfo` captures a consistent
snapshot by hard-linking every live SST + blob file into a fresh directory in
O(1) per file, with zero extra disk until the source files compact away.
Compaction continues during the checkpoint (deletions are deferred), and the
resulting directory opens as an independent tree, usable for backup, forensic
inspection, or rollback to a known-good point.

## Putting one file back

When one table or blob file is damaged or gone, the manifest is intact and a copy
of that file is whole (a checkpoint's, a backup's, a replica's of the same files),
the file alone is replaced. The manifest records what the file holds, so nothing
else changes: writes made since the copy, sequence numbers, snapshots and cached
blocks all stay.

- **The tree is open:** `AbstractTree::restore_file(TreeFile::Table(id), copy)`, or
  `TreeFile::BlobFile(id)`. Reads go on; one already on the old file may still
  report its damage, and those that start after the call read the new one.
- **The tree does not open:** `Config::unreadable_files()` lists the files the
  manifest names that are missing or damaged where the open reads them: in their
  metadata, or in a filter or index the open pins. Each comes with its path, the
  digest a copy has to have, and what the open fails with. The call reads no file
  whole, except where several files bear one id, or an interrupted repair left a
  replacement beside a table: an open tells those apart by their digests too. A file
  a tight-space pass recorded without its damage, and a crash left with it, is told
  by the digest it has with the damage punched out. A table
  whose replacement the open puts in its place is not listed. A dictionary the tree no
  longer holds is an error of the call, since no copy of a listed file would help.
  `Config::restore_file(file, copy)` puts each back.

One call handles one file: it reads the live file and the copy and writes the file
once, whatever the size of the tree. The answer is `true` for a replaced file and
`false` for one that already held its content, which is left as it is.

The copy is written under a temporary name beside the live file while it is
hashed, synced, renamed over the live file, and the folder is synced. A crash at any
point leaves the old file or the intact one, and the next open removes the temporary
one. The copy is read through the tree's `Fs`, may lie on another file system, and is
never written to.

What the digest covers is what is checked. A file whose consumed prefix a tight-space
pass reclaimed is judged by its live rest, and a whole copy from before the pass is
taken. The prefix is carried over from the live file, so what was reclaimed stays so.
Where the live file is missing or its prefix does not read, the prefix comes from the
copy: with a whole one, allow for the space of the whole file. A table a heal left ahead of
the manifest is judged by the digest its heal attestation names.

A tight-space pass does not cut a file over damage in the rest it would keep: the
manifest would then record the damage as the file's content, and an intact copy would
be turned away. The compaction fails with `Error::CutOverDamage`, which names the file
and the offset of the damaged table block or section or blob value, or of the rest itself
when the damage lies outside them, as in the file's trailer. Put the file back and
compact again. A block that Page-ECC recovers does not stop the pass, nor does one whose
parity alone is damaged: the digest recorded is that of the intact bytes. With
`Config::salvage_on_compaction` the pass goes on instead and gives the damaged blocks
and values up, so that file can no longer be put back; see
[Compacting over damage](#compacting-over-damage). It still fails with
`Error::CutOverDamage` when another part of the file is damaged as well, such as a
table's list of the blob files it uses: that list has no checksum of its own, so it is
held against the rows that can be read.

| Error | Meaning | What to do |
|-------|---------|------------|
| `CopyMismatch` | The copy holds other content; the tree's file is untouched | Use another copy. A checkpoint's hard link of the damaged file shares its damage |
| `FileNotInTree` | The version names no such file. Before an open, also a table of a flush made after the last manifest write. On the open tree, also a file that a compaction under `salvage_on_compaction` replaced during the call | Check the id, or restore on the open tree. After such a compaction, fill what `damaged_ranges()` lists |
| `DescriptorPinned` | The open tree reads the old file for good: it runs with `use_descriptor_table(None)`, or a tight-space pass cut the file since the open and its view keeps a descriptor of its own | Close the tree and use `Config::restore_file` |
| `RestoreOutcomeUnknown` | The file is in place, its name is not known to be durable | Repeat the call |
| `Excised` | A tight-space pass under `salvage_on_compaction` punched damaged blocks or values out of the file, and the manifest records it without them. A copy taken since is refused with it too; the file is untouched | No copy brings them back. The next compaction over the file records them as lost |
| `Io` | Reading the copy or writing failed, or the heal attestation does not read; the tree's file is untouched | Act on the cause |

Without an intact copy, let the open tree compact over the damage (next section), or
salvage the closed one (the section after it).

## Compacting over damage

A compaction that meets a data block or a blob value it cannot read fails and leaves
its inputs in place, so the file can still be put back. Until it is, no compaction
over that file succeeds. `Config::salvage_on_compaction(true)` lets the compaction go
on without the lost part: it keeps every row it can read, and records what it could
not read, so that no read mistakes the gap for an answer.

Leaving a lost block out without such a record would be wrong in a way nobody sees. An
older version of a key in a lower level, or a key deleted since, would show again.

**What counts as damage.** A data block or blob frame that fails its checksum or does
not decode, that Page ECC does not recover, and that fails again when it is read from
the file a second time, past the cache. An I/O error is not damage: it fails the
compaction as before, and nothing is recorded, also when it comes while the compaction
looks for what else is damaged. Damage to a table's block index, range
tombstones or delete bitmap fails the compaction too, since what the table holds is
then not known.

**What is recorded.**

- For a data block, the range of keys it may have held, from the end of the block
  before it through its own last key, with the lowest and highest seqno its versions can
  have. The bounds are the block's own where the table records them
  (`RuntimeConfig::seqno_in_index`), otherwise the table's.
- For a blob value, the entry itself. Its key and seqno are intact, so only its value is
  lost. Small values share a block, and a damaged block costs each value in it. Until the
  compaction, a value of such a block whose own checksum holds may still read. In a row
  written as cells, only the cells that were lost are recorded.

**What a read sees.** A read that would have to answer with a lost version, or with
something older than one, fails with `Error::Damaged`, which carries the range. A version
newer than everything lost reads as usual, and so does a delete. A merge chain that
reaches the lost part fails. A scan yields the error where the range begins.
`scan_since_seqno`, `has_changed_in_range` and `columnar_scan` report it when the
question touches the range. `contains_key` answers for an entry whose value alone is lost,
since its key is there. A damaged block that no compaction has met yet fails the reads
that touch it with the error of its damage, as without the option.

Later compactions carry the record along. It goes once a newer range deletion covers it
and the deletion lies below the compaction's GC watermark; snapshots below that watermark
are refused from then on, as after any collection. A compaction filter is not
asked about an entry whose value, or a cell of it, was lost: the entry is kept.

**Finding and filling the gaps.** `CompactionResult::damage_recorded` counts the ranges
and values one compaction newly lost, each once. What it dropped in the same pass, as
under a range deletion, is not counted. Each loss is logged with its file and offset.
`AbstractTree::damaged_ranges()` lists what the tree holds as lost. A range is filled on
the open tree, from a replica or from the source of the data: `remove_range` over it, then
its rows written back at newer seqnos. A range that ends at a key includes that key, and
`remove_range` excludes its end, so give it an end past that key, such as the key with a
zero byte appended. A point delete or a write of the end key makes the key readable, but
only a range deletion takes it out of the record. Versions of the first key that were read
back lie under the deletion too, so write that key back with the rest.

**What it costs.** The compaction removes the damaged file, as it does every input, so
`restore_file` can no longer bring the lost rows back from an intact copy. Leave the option
off where such a copy may exist, and turn it on where the tree has to keep going without
one. A table that records a loss is written with a table version that releases before this
option refuse; a tree that lost nothing writes the files it always did. The blob values a
lost block pointed at become garbage only where the counts of every table add up with the
blob file; otherwise they stay counted as live, and keep their space. A tree without
recorded losses pays one check of a flag per read. In one with them a read looks up the
ranges near its keys in an ordered list, however many the tree holds.

## Out-of-band verification & repair

- **`verify::verify_integrity(tree) -> IntegrityReport`**: walk the whole tree and
  verify every block's checksum (and ECC where present), returning a report
  rather than failing a read. Use it as a periodic health check.
- **`tools/sst-dump verify <file>`**: verify a single SST out of band: walk every
  block, check per-block XXH3, exit non-zero on corruption. Pair with
  `tools/sst-dump hex <offset>` to inspect a flagged region.
- **`Config::repair() -> RepairReport`**: rebuild a missing or corrupt manifest
  (standard and KV-separated / blob trees) from the on-disk SST files when the
  open refuses a damaged manifest.
- **`salvage::salvage_sst(src, dest, &fs) -> SalvageReport`** (also
  `tools/sst-dump salvage <file> <dest>`): block-granular salvage of a single
  SST. Re-emit every block that passes its checksum (and ECC) into a fresh,
  fully-valid file, drop the corrupt ones, and report the key range each
  dropped, so one bad block costs only its own keys instead of the whole file. A
  columnar segment with a damaged sidecar degrades conservatively: a torn
  sub-column drops just its block. A delete-bearing segment whose positional
  delete bitmap cannot be applied (unreadable bitmap, or a bitmap whose
  positioning zone map is unreadable) fails the salvage closed by default —
  recovering "all rows live" would resurrect deleted rows — unless explicitly
  opted in (`SalvageOptions::allow_delete_resurrection`, `sst-dump salvage
  --allow-delete-resurrection`).
- **`salvage::salvage_blob_file(src, dest, &fs, id, &comparator) -> crate::Result<BlobSalvageReport>`**:
  frame-granular salvage of one blob (vlog) file. The `comparator` must be the
  SAME `SharedComparator` the source tree was written with (pass the tree's
  configured comparator, or `comparator::default_comparator()` for the default
  lexicographic ordering): the salvage walk orders and validates recovered
  records under it, so a mismatched comparator would mis-order the output. The
  walk follows the file's frame index, whose checksum vouches for every
  frame's place, so a frame that fails its header CRC, its checksum or its
  structure costs that frame alone: a value of its own, or every value of a
  block it shared. A chunked value goes whole or not at all: its chunks are
  its own bytes with no header, where a frame that checks may lie as payload,
  so the index marks them, and a walk that lost their head to damage passes
  them instead of reading one as a frame. When the index
  itself is damaged, the walk falls back to the chain of frames: after a
  damaged frame it re-syncs to the next frame magic found in bounds, and that
  magic (and every frame chained after it) has an unproven boundary (it may be
  nested in the damaged frame's user bytes), so the walk **drops the entire
  tail past the first resync** (fail closed), because a fabricated chain of
  checksum-valid frames is indistinguishable from genuine ones and re-emitting
  it would forge records. The salvaged file is written COMPACTED, so it is
  **not a drop-in replacement** while SST entries name places (frame, index)
  in the source: re-target them through `BlobSalvageReport::remap` first (a
  source place absent from the map is a lost record).
- **`Config::repair_with_salvage(true)`** (also `tools/sst-dump repair
  --salvage`): the manifest rebuild above, but an SST that fails verification is
  block-salvaged in place instead of being left out, and
  `RepairReport::salvaged` counts how many were recovered that way. A
  last-resort mode: a salvaged table may be missing the key ranges of its corrupt
  blocks.

## Regulated-data integrity

The detection-and-correction layers above are precisely the **integrity
controls** that medical, clinical, and other regulated environments are required
to implement: the assurance that stored records have not been silently altered or
destroyed.

- **HIPAA Security Rule, §164.312(c)**, "Integrity": implement mechanisms to
  protect ePHI from improper alteration or destruction, and electronic mechanisms
  to corroborate that ePHI has not been altered or destroyed. The end-to-end
  checksums (RAM through disk) and ECC are exactly such mechanisms.
- **FDA 21 CFR Part 11, §11.10**: electronic records must be "accurate, reliable"
  and protected throughout the retention period; tamper-evident. Block XXH3,
  per-KV checksums, and AAD-bound encryption provide the accuracy-and-tamper-
  evidence half of that requirement.
- **ALCOA+ (Accurate / Original / Enduring)**: the data-integrity principles used
  across GxP and clinical data: a record must remain an accurate, unaltered
  representation of the original for its full lifetime. End-to-end checksums plus
  self-healing ECC keep records bit-for-bit enduring.

This engine supplies the storage-layer **integrity controls** those frameworks
require; it is not, by itself, a certification. Full compliance is a property of
the whole system: it also needs the controls this engine does not provide (audit
trail of *who* changed a record, electronic signatures, access control, and a
Business Associate Agreement where applicable). What this engine guarantees is the
part it owns: a record you wrote is the record you read back, end to end, or you
get a typed error instead of silent corruption.
