# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Fork:** [structured-world/coordinode-lsm-tree](https://github.com/structured-world/coordinode-lsm-tree),
> a maintained fork of [fjall-rs/lsm-tree](https://github.com/fjall-rs/lsm-tree).
> Fork releases use `v`-prefixed tags (`v4.0.0`); upstream uses bare tags (`3.1.2`).

## [Unreleased]

## [8.3.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v8.2.1...v8.3.0) - 2027-01-02

### Added

- *(compaction)* salvage damaged blocks and mark what was lost ([#1209](https://github.com/structured-world/coordinode-lsm-tree/pull/1209))
- *(table)* record what was lost and fail reads of it ([#1211](https://github.com/structured-world/coordinode-lsm-tree/pull/1211))
- *(ingest)* check a replacing ingestion's files before its install ([#1207](https://github.com/structured-world/coordinode-lsm-tree/pull/1207))
- *(repair)* put one damaged file back from an intact copy ([#1205](https://github.com/structured-world/coordinode-lsm-tree/pull/1205))

### Documentation

- replace wallet links with foundation funding ([#1219](https://github.com/structured-world/coordinode-lsm-tree/pull/1219))

### Performance

- *(memtable)* filter entries before building them ([#1217](https://github.com/structured-world/coordinode-lsm-tree/pull/1217))
- *(read)* make a single get and the read of a large value cheaper ([#1215](https://github.com/structured-world/coordinode-lsm-tree/pull/1215))
- *(ingest)* hold the read back of a verified finish to the compaction rate ([#1213](https://github.com/structured-world/coordinode-lsm-tree/pull/1213))

## [8.2.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v8.2.0...v8.2.1) - 2026-12-29

### Fixed

- *(tree)* keep the last write of equal versions through a flush and a pin restore ([#1195](https://github.com/structured-world/coordinode-lsm-tree/pull/1195))
- *(recovery)* replay lost records above the retention floor after a repair ([#1192](https://github.com/structured-world/coordinode-lsm-tree/pull/1192))

### Performance

- *(vlog)* hand out a cached chunked value whole ([#1197](https://github.com/structured-world/coordinode-lsm-tree/pull/1197))

## [8.2.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v8.1.3...v8.2.0) - 2026-12-25

### Added

- *(tree)* tell whether a key range changed within a seqno window ([#1177](https://github.com/structured-world/coordinode-lsm-tree/pull/1177))

### Documentation

- fix module doc links and db_bench lints for Rust 1.101 ([#1179](https://github.com/structured-world/coordinode-lsm-tree/pull/1179))

### Fixed

- *(ingest)* remove the files of an ingestion that was not installed ([#1172](https://github.com/structured-world/coordinode-lsm-tree/pull/1172))

## [8.1.3](https://github.com/structured-world/coordinode-lsm-tree/compare/v8.1.2...v8.1.3) - 2026-12-22

### Performance

- *(cache)* count refusals and keep large entries in use against blocks read twice ([#1169](https://github.com/structured-world/coordinode-lsm-tree/pull/1169))
- *(memtable)* reuse large-value buffers across memtables ([#1163](https://github.com/structured-world/coordinode-lsm-tree/pull/1163))

### Testing

- *(compaction)* prove the outside-table spans of range tombstone GC ([#1165](https://github.com/structured-world/coordinode-lsm-tree/pull/1165))

## [8.1.2](https://github.com/structured-world/coordinode-lsm-tree/compare/v8.1.1...v8.1.2) - 2026-12-19

### Performance

- *(read)* read cached blocks in place instead of cloning them ([#1161](https://github.com/structured-world/coordinode-lsm-tree/pull/1161))

## [8.1.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v8.0.0...v8.1.0) - 2026-12-13

### Added

- *(compaction)* defer compaction installs to persist_flushes ([#1148](https://github.com/structured-world/coordinode-lsm-tree/pull/1148))
- *(blob_tree)* merge operands over cell rows by field ([#1132](https://github.com/structured-world/coordinode-lsm-tree/pull/1132))
- *(batch)* write rows of cells in a WriteBatch ([#1130](https://github.com/structured-world/coordinode-lsm-tree/pull/1130))

### Fixed

- *(table)* pin a filter or index block the cache refuses ([#1142](https://github.com/structured-world/coordinode-lsm-tree/pull/1142))

### Performance

- *(close)* skip the clean-close sync for a tree without level routes ([#1150](https://github.com/structured-world/coordinode-lsm-tree/pull/1150))
- *(read)* index prefixes in partitioned filters, point reads take only their own bytes ([#1143](https://github.com/structured-world/coordinode-lsm-tree/pull/1143))
- *(multi_get)* plan data blocks without per-block allocations ([#1140](https://github.com/structured-world/coordinode-lsm-tree/pull/1140))
- *(read)* build read-path errors only when they are returned ([#1137](https://github.com/structured-world/coordinode-lsm-tree/pull/1137))
- *(table)* tell a cold small block by its read time ([#1135](https://github.com/structured-world/coordinode-lsm-tree/pull/1135))
- *(read)* bring the cold large-value read p99 under RocksDB's ([#1128](https://github.com/structured-world/coordinode-lsm-tree/pull/1128))

### Testing

- *(filter)* reach the paths the partitioned prefix filter change left untested ([#1147](https://github.com/structured-world/coordinode-lsm-tree/pull/1147))

## [8.0.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.6.0...v8.0.0) - 2026-11-30

### Added

- *(ingest)* replace a tree's content with an ingestion ([#1109](https://github.com/structured-world/coordinode-lsm-tree/pull/1109))
- *(cache)* resize a live block cache ([#1104](https://github.com/structured-world/coordinode-lsm-tree/pull/1104))
- *(bench)* race the blob tree against RocksDB blob files ([#1049](https://github.com/structured-world/coordinode-lsm-tree/pull/1049))
- opt-in mimalloc global allocator ([#1047](https://github.com/structured-world/coordinode-lsm-tree/pull/1047))

### Fixed

- *(version)* leave the visible seqno to the writer ([#1115](https://github.com/structured-world/coordinode-lsm-tree/pull/1115))
- *(repair)* prove a replace's install by one mark ([#1112](https://github.com/structured-world/coordinode-lsm-tree/pull/1112))
- *(table)* build the longest-prefix kernels for soft-float targets ([#1111](https://github.com/structured-world/coordinode-lsm-tree/pull/1111))
- *(close)* hold the directory lock until the tree is closed ([#1103](https://github.com/structured-world/coordinode-lsm-tree/pull/1103))
- *(persist)* never acknowledge a deferred file whose sync failed ([#1086](https://github.com/structured-world/coordinode-lsm-tree/pull/1086))
- *(repair)* report a lost manifest as an unscopable loss ([#1084](https://github.com/structured-world/coordinode-lsm-tree/pull/1084))
- *(flush)* remove a failed flush's files before it returns ([#1076](https://github.com/structured-world/coordinode-lsm-tree/pull/1076))
- *(fs)* [**breaking**] read into ReadBuf memory without a byte slice ([#1051](https://github.com/structured-world/coordinode-lsm-tree/pull/1051))

### Performance

- *(table)* read a scan's data blocks ahead ([#1120](https://github.com/structured-world/coordinode-lsm-tree/pull/1120))
- *(merge,cache)* tournament merge, lock-free block cache, row gate ([#1119](https://github.com/structured-world/coordinode-lsm-tree/pull/1119))
- *(columnar)* hand a point read its value as a page view ([#1116](https://github.com/structured-world/coordinode-lsm-tree/pull/1116))
- *(checksum)* own xxh3 with a run-time kernel, check blob frames in two parts ([#1107](https://github.com/structured-world/coordinode-lsm-tree/pull/1107))
- *(memtable)* skip shared key prefixes in skiplist searches ([#1096](https://github.com/structured-world/coordinode-lsm-tree/pull/1096))
- *(memtable)* [**breaking**] keep written values in the memtable arena and trim the flush ([#1094](https://github.com/structured-world/coordinode-lsm-tree/pull/1094))
- *(write)* speed up the overwrite path ([#1092](https://github.com/structured-world/coordinode-lsm-tree/pull/1092))
- *(blob)* compress chunks in parallel, a dictionary per class, copy blocks whole ([#1071](https://github.com/structured-world/coordinode-lsm-tree/pull/1071))
- *(blob)* [**breaking**] store values in frames by size class ([#1063](https://github.com/structured-world/coordinode-lsm-tree/pull/1063))
- *(memtable)* leave a value segment's memory as it comes ([#1059](https://github.com/structured-world/coordinode-lsm-tree/pull/1059))
- *(fs)* [**breaking**] fill batched reads in place and keep values cached ([#1044](https://github.com/structured-world/coordinode-lsm-tree/pull/1044))
- *(table)* split blocks no cache shard can keep ([#1040](https://github.com/structured-world/coordinode-lsm-tree/pull/1040))

### Bench

- measure against read-tuned rocksdb ([#1101](https://github.com/structured-world/coordinode-lsm-tree/pull/1101))
- *(compare)* measure the overwrite path in parts ([#1093](https://github.com/structured-world/coordinode-lsm-tree/pull/1093))
- *(compare)* take blob trees against RocksDB blob files ([#1055](https://github.com/structured-world/coordinode-lsm-tree/pull/1055))

## [7.6.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.5.0...v7.6.0) - 2026-11-01

### Added

- *(memtable)* tell an empty active memtable lock-free ([#1038](https://github.com/structured-world/coordinode-lsm-tree/pull/1038))

### Performance

- *(range)* index range tombstones for merge reads ([#1036](https://github.com/structured-world/coordinode-lsm-tree/pull/1036))

## [7.5.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.4.2...v7.5.0) - 2026-11-01

### Added

- *(backpressure)* report unflushed memtable count ([#1035](https://github.com/structured-world/coordinode-lsm-tree/pull/1035))

### Performance

- keep compaction pages, speed up the blob path ([#1033](https://github.com/structured-world/coordinode-lsm-tree/pull/1033))

## [7.4.2](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.4.1...v7.4.2) - 2026-10-31

### Fixed

- *(fs)* never show uninitialized memory to safe code ([#1029](https://github.com/structured-world/coordinode-lsm-tree/pull/1029))

### Performance

- *(compaction)* cut per-row merge and write costs ([#1027](https://github.com/structured-world/coordinode-lsm-tree/pull/1027))

## [7.4.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.4.0...v7.4.1) - 2026-10-30

### Performance

- *(write)* take shared state off the concurrent insert path ([#1024](https://github.com/structured-world/coordinode-lsm-tree/pull/1024))

### Bench

- *(planned)* check the planner's model against observation ([#1022](https://github.com/structured-world/coordinode-lsm-tree/pull/1022))

## [7.4.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.3.1...v7.4.0) - 2026-10-28

### Added

- *(flush)* defer a flush's durability to a barrier ([#1016](https://github.com/structured-world/coordinode-lsm-tree/pull/1016))

## [7.3.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.3.0...v7.3.1) - 2026-10-27

### Fixed

- *(merge)* keep the winner when claiming a losing leaf ([#1003](https://github.com/structured-world/coordinode-lsm-tree/pull/1003))

### Performance

- *(read)* jump past long chains of a key's versions ([#1008](https://github.com/structured-world/coordinode-lsm-tree/pull/1008))

## [7.3.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.2.0...v7.3.0) - 2026-10-27

### Added

- *(tree)* close a tree and learn when it leaves its directory ([#999](https://github.com/structured-world/coordinode-lsm-tree/pull/999))

### Fixed

- *(compaction)* drop a blob file in the install that empties it ([#1001](https://github.com/structured-world/coordinode-lsm-tree/pull/1001))

### Performance

- *(compaction)* copy unchanged compressed data blocks as stored ([#997](https://github.com/structured-world/coordinode-lsm-tree/pull/997))

## [7.2.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.1.0...v7.2.0) - 2026-10-26

### Added

- *(tree)* lower the retention floor after a rebuild ([#994](https://github.com/structured-world/coordinode-lsm-tree/pull/994))
- *(compaction)* cumulative host-write budget per medium ([#992](https://github.com/structured-world/coordinode-lsm-tree/pull/992))

## [7.1.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v7.0.0...v7.1.0) - 2026-10-26

### Added

- *(metrics)* count every host write by origin ([#991](https://github.com/structured-world/coordinode-lsm-tree/pull/991))
- *(layout)* caller-defined key domains no table or blob file spans ([#987](https://github.com/structured-world/coordinode-lsm-tree/pull/987))

### Fixed

- *(compaction)* keep relocated and last-output tombstones in bounds ([#990](https://github.com/structured-world/coordinode-lsm-tree/pull/990))

## [7.0.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v6.0.1...v7.0.0) - 2026-10-25

### Added

- *(compaction)* [**breaking**] reclaim tables a range tombstone deletes ([#984](https://github.com/structured-world/coordinode-lsm-tree/pull/984))

### Performance

- *(compaction)* free what a tight-space pass punches on a real filesystem ([#986](https://github.com/structured-world/coordinode-lsm-tree/pull/986))

## [6.0.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v6.0.0...v6.0.1) - 2026-10-24

### Fixed

- *(drop-range)* never expose an older version of a dropped key ([#982](https://github.com/structured-world/coordinode-lsm-tree/pull/982))
- *(fs)* implement the capability methods of the raw io_uring backend ([#980](https://github.com/structured-world/coordinode-lsm-tree/pull/980))

### Performance

- *(scan)* close the uncompressed full-scan gap ([#981](https://github.com/structured-world/coordinode-lsm-tree/pull/981))
- *(multi-get)* batch the reads of values, special blocks and merges ([#974](https://github.com/structured-world/coordinode-lsm-tree/pull/974))
- *(tree)* open a batch of trees with one sync of their folder ([#970](https://github.com/structured-world/coordinode-lsm-tree/pull/970))

## [6.0.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.11.1...v6.0.0) - 2026-10-21

### Added

- *(tree)* pin a version for a point-in-time copy without file I/O ([#918](https://github.com/structured-world/coordinode-lsm-tree/pull/918))
- *(config)* per-tree clock for reproducible tables and blob files ([#914](https://github.com/structured-world/coordinode-lsm-tree/pull/914))
- *(vlog)* leave blob values out of the shared cache by default ([#904](https://github.com/structured-world/coordinode-lsm-tree/pull/904))
- *(compaction)* plan compactions for query throughput ([#903](https://github.com/structured-world/coordinode-lsm-tree/pull/903))
- *(compaction)* copy columnar row groups the merge leaves untouched ([#882](https://github.com/structured-world/coordinode-lsm-tree/pull/882))
- *(bench)* metadata-only-update scenario, retire projected ([#878](https://github.com/structured-world/coordinode-lsm-tree/pull/878))
- *(compaction)* L0 trigger by runs, flush table size, write backpressure by bytes ([#876](https://github.com/structured-world/coordinode-lsm-tree/pull/876))
- *(import)* offline converter from the 5.x on-disk format ([#872](https://github.com/structured-world/coordinode-lsm-tree/pull/872))
- *(blob)* group separated values by expected lifetime ([#868](https://github.com/structured-world/coordinode-lsm-tree/pull/868))
- *(rate_limiter)* back off while the device is slow to answer ([#851](https://github.com/structured-world/coordinode-lsm-tree/pull/851))
- *(verify)* rate the scrub by bytes read ([#843](https://github.com/structured-world/coordinode-lsm-tree/pull/843))
- *(blob_tree)* field-level blob references with late materialization ([#815](https://github.com/structured-world/coordinode-lsm-tree/pull/815))
- *(multi_get)* a multi-get its caller drives ([#781](https://github.com/structured-world/coordinode-lsm-tree/pull/781))
- *(durability)* publish the flush barrier and cheapen its syncs ([#771](https://github.com/structured-world/coordinode-lsm-tree/pull/771))
- *(columnar)* project across memtables, row tables and columnar tables ([#756](https://github.com/structured-world/coordinode-lsm-tree/pull/756))
- *(compaction)* share one rate limiter across trees and retune it live ([#755](https://github.com/structured-world/coordinode-lsm-tree/pull/755))
- *(compaction)* measure blob locality and relocate deeply interleaved files ([#742](https://github.com/structured-world/coordinode-lsm-tree/pull/742))
- *(columnar)* encode column pages as light codecs, chosen per level ([#723](https://github.com/structured-world/coordinode-lsm-tree/pull/723))
- *(columnar)* default to 16 KiB row groups of 4 KiB row pages ([#720](https://github.com/structured-world/coordinode-lsm-tree/pull/720))
- *(columnar)* read column pages independently ([#709](https://github.com/structured-world/coordinode-lsm-tree/pull/709))
- *(metrics)* measure bytes read, decoded and copied per emitted row ([#706](https://github.com/structured-world/coordinode-lsm-tree/pull/706))
- *(filter)* [**breaking**] pack the BuRR solution matrix to r bits per row ([#690](https://github.com/structured-world/coordinode-lsm-tree/pull/690))

### Fixed

- *(fs)* delegate the std capabilities of IoUringFs ([#939](https://github.com/structured-world/coordinode-lsm-tree/pull/939))
- *(filter)* skip by a table's prefix filter only under its own extractor ([#906](https://github.com/structured-world/coordinode-lsm-tree/pull/906))
- *(range)* take a read bound longer than any key ([#896](https://github.com/structured-world/coordinode-lsm-tree/pull/896))
- *(tree)* decline a flush or compaction whose inputs clear() removed ([#892](https://github.com/structured-world/coordinode-lsm-tree/pull/892))
- *(fuzz)* port the AFL targets to the current API and type-check them in CI ([#859](https://github.com/structured-world/coordinode-lsm-tree/pull/859))
- *(compaction)* merge only L0 runs contiguous in age under tiered ([#858](https://github.com/structured-world/coordinode-lsm-tree/pull/858))
- *(version)* keep newer L0 tables ahead of the runs they overlap ([#857](https://github.com/structured-world/coordinode-lsm-tree/pull/857))
- *(index_block)* an upper bound keeps the block after the last one ending at it ([#856](https://github.com/structured-world/coordinode-lsm-tree/pull/856))
- *(ingest)* pin ingested L0 tables by the L0 pinning policy ([#855](https://github.com/structured-world/coordinode-lsm-tree/pull/855))
- *(fs)* retry a rename or delete Windows refuses for a brief hold ([#854](https://github.com/structured-world/coordinode-lsm-tree/pull/854))
- *(version)* a failed manifest rotation no longer blocks the next install ([#853](https://github.com/structured-world/coordinode-lsm-tree/pull/853))
- *(compaction)* FIFO drops from every level and never panics on L0 shape ([#852](https://github.com/structured-world/coordinode-lsm-tree/pull/852))
- *(salvage)* stamp a verbatim copy for where it lands ([#839](https://github.com/structured-world/coordinode-lsm-tree/pull/839))
- *(compaction)* remove every output of a run that fails before install ([#803](https://github.com/structured-world/coordinode-lsm-tree/pull/803))
- *(compaction)* advance the tight-space blob frontier past dropped pointers ([#800](https://github.com/structured-world/coordinode-lsm-tree/pull/800))
- *(mvcc)* skip a key whose resolution fails, from either end ([#798](https://github.com/structured-world/coordinode-lsm-tree/pull/798))
- *(blob_tree)* merge operands onto a base kept in the value log ([#789](https://github.com/structured-world/coordinode-lsm-tree/pull/789))
- *(repair)* release cached blob descriptors before removing replacements ([#792](https://github.com/structured-world/coordinode-lsm-tree/pull/792))
- *(repair)* stop on descriptor exhaustion and scan within the fd cache ([#776](https://github.com/structured-world/coordinode-lsm-tree/pull/776))
- *(durability)* sync the directory of new blob files and edit logs ([#769](https://github.com/structured-world/coordinode-lsm-tree/pull/769))
- *(config)* wire the partition size policies to the table writers ([#738](https://github.com/structured-world/coordinode-lsm-tree/pull/738))
- *(writer)* rotate tables on per-key state, not only data bytes ([#728](https://github.com/structured-world/coordinode-lsm-tree/pull/728))
- *(memtable)* return the successor a skiplist seek compared ([#731](https://github.com/structured-world/coordinode-lsm-tree/pull/731))
- *(memtable)* stop committing 64 MiB per memtable ([#725](https://github.com/structured-world/coordinode-lsm-tree/pull/725))
- rank merges by promoted cost, order number columns, bind block checksums ([#714](https://github.com/structured-world/coordinode-lsm-tree/pull/714))
- *(manifest)* rotate when an edit outgrows one log record ([#703](https://github.com/structured-world/coordinode-lsm-tree/pull/703))
- *(manifest)* name each table's place and refuse damage ([#698](https://github.com/structured-world/coordinode-lsm-tree/pull/698))

### Performance

- *(filter)* hash each key once and build filters without per-layer allocations ([#969](https://github.com/structured-world/coordinode-lsm-tree/pull/969))
- *(table)* write tables into pre-created files ([#950](https://github.com/structured-world/coordinode-lsm-tree/pull/950))
- *(manifest)* install a snapshot by its edit log, not a pointer ([#948](https://github.com/structured-world/coordinode-lsm-tree/pull/948))
- *(tree)* sync each new directory entry once ([#938](https://github.com/structured-world/coordinode-lsm-tree/pull/938))
- *(cache)* coalesce concurrent cold reads and decode ([#923](https://github.com/structured-world/coordinode-lsm-tree/pull/923))
- *(table)* delta-encode sequence numbers inside a restart interval ([#919](https://github.com/structured-world/coordinode-lsm-tree/pull/919))
- *(compaction)* write filter-rewritten blobs into the relocation output ([#917](https://github.com/structured-world/coordinode-lsm-tree/pull/917))
- *(table)* resolve the file descriptor once per table lookup ([#916](https://github.com/structured-world/coordinode-lsm-tree/pull/916))
- *(scan)* seek blocks by key bounds in scan_since_seqno_in_range ([#891](https://github.com/structured-world/coordinode-lsm-tree/pull/891))
- *(compaction)* scan inputs into unzeroed chunks and slice blocks ([#889](https://github.com/structured-world/coordinode-lsm-tree/pull/889))
- *(compaction)* cut outputs on next-level boundaries ([#887](https://github.com/structured-world/coordinode-lsm-tree/pull/887))
- *(compaction)* price leveled merge candidates in constant time ([#886](https://github.com/structured-world/coordinode-lsm-tree/pull/886))
- *(read)* stop a merge point read at the newest base ([#883](https://github.com/structured-world/coordinode-lsm-tree/pull/883))
- *(bench)* pair the head-to-head engines in rounds, split host timings ([#822](https://github.com/structured-world/coordinode-lsm-tree/pull/822))
- *(columnar_scan)* gather each scanned row once ([#806](https://github.com/structured-world/coordinode-lsm-tree/pull/806))
- *(rate_limiter)* wait for the deadline or an event, not a 100 ms tick ([#805](https://github.com/structured-world/coordinode-lsm-tree/pull/805))
- *(multi_get)* read a level stage by stage across its tables ([#772](https://github.com/structured-world/coordinode-lsm-tree/pull/772))
- *(filter)* size filters by measured negative-probe load ([#748](https://github.com/structured-world/coordinode-lsm-tree/pull/748))
- *(writer)* build filter partitions on the block pipeline's workers ([#747](https://github.com/structured-world/coordinode-lsm-tree/pull/747))
- *(io_uring)* submit a batch in one message and hand reads over as they complete ([#744](https://github.com/structured-world/coordinode-lsm-tree/pull/744))
- *(writer)* cut per-block coordination in parallel block prep ([#741](https://github.com/structured-world/coordinode-lsm-tree/pull/741))
- *(columnar)* stream the projected scan within a payload budget ([#740](https://github.com/structured-world/coordinode-lsm-tree/pull/740))
- *(columnar)* make a sparse scan follow the row page, not the group ([#717](https://github.com/structured-world/coordinode-lsm-tree/pull/717))

## [5.11.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.11.0...v5.11.1) - 2026-09-21

### Fixed

- *(compaction)* one compaction budget per tree, not per invocation ([#676](https://github.com/structured-world/coordinode-lsm-tree/pull/676))
- *(fs)* read each level through the backend that holds it ([#673](https://github.com/structured-world/coordinode-lsm-tree/pull/673))

## [5.11.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.10.0...v5.11.0) - 2026-09-20

### Added

- *(merge)* fold composing operands without a proven base ([#658](https://github.com/structured-world/coordinode-lsm-tree/pull/658))

## [5.10.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.9.0...v5.10.0) - 2026-09-19

### Added

- *(compression)* make the btultra2 two-pass seed switchable ([#656](https://github.com/structured-world/coordinode-lsm-tree/pull/656))

### Fixed

- *(compaction)* refuse a move that would hide the versions it moves ([#654](https://github.com/structured-world/coordinode-lsm-tree/pull/654))
- *(merge)* hand the operator only a base the engine has proven ([#651](https://github.com/structured-world/coordinode-lsm-tree/pull/651))

## [5.9.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.8.6...v5.9.0) - 2026-09-18

### Added

- *(version)* keep only the current version ([#643](https://github.com/structured-world/coordinode-lsm-tree/pull/643))
- *(config)* change compression policies on a live tree ([#642](https://github.com/structured-world/coordinode-lsm-tree/pull/642))
- *(compression)* let the tree own its zstd dictionaries ([#640](https://github.com/structured-world/coordinode-lsm-tree/pull/640))

### Documentation

- *(compaction)* write down the two couplings the folds rest on ([#639](https://github.com/structured-world/coordinode-lsm-tree/pull/639))

### Fixed

- *(compaction)* refuse an interrupted merge, and record only real losses ([#636](https://github.com/structured-world/coordinode-lsm-tree/pull/636))
- *(tree)* record the GC a flush performed, and only what a run collected ([#635](https://github.com/structured-world/coordinode-lsm-tree/pull/635))
- *(compaction)* keep the newest version below the GC threshold ([#631](https://github.com/structured-world/coordinode-lsm-tree/pull/631))

### Refactored

- *(compaction)* name the GC watermark once ([#644](https://github.com/structured-world/coordinode-lsm-tree/pull/644))

## [5.8.6](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.8.5...v5.8.6) - 2026-09-08

### Fixed

- *(version)* refuse a snapshot read below the retained history ([#617](https://github.com/structured-world/coordinode-lsm-tree/pull/617))

### Performance

- *(read)* turn the row cache on by default, and take structured-zstd 0.0.51 ([#624](https://github.com/structured-world/coordinode-lsm-tree/pull/624))
- *(filter)* solve the ribbon in registers, one word per row ([#622](https://github.com/structured-world/coordinode-lsm-tree/pull/622))
- *(tree)* keep the point-read snapshot lookup inlinable ([#620](https://github.com/structured-world/coordinode-lsm-tree/pull/620))

## [5.8.3](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.8.2...v5.8.3) - 2026-09-01

### Performance

- bench harness wall-clock fix and write hot-path audit ([#606](https://github.com/structured-world/coordinode-lsm-tree/pull/606))

## [5.8.2](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.8.1...v5.8.2) - 2026-09-01

### Performance

- close the hot-path audit (ECC clean read, zero-copy columns, deterministic codegen) ([#602](https://github.com/structured-world/coordinode-lsm-tree/pull/602))

## [5.8.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.8.0...v5.8.1) - 2026-08-31

### Documentation

- finalise the README and scope the no-conversion claim ([#596](https://github.com/structured-world/coordinode-lsm-tree/pull/596))

### Performance

- cut hot-path allocations across point reads, memtable and scans ([#601](https://github.com/structured-world/coordinode-lsm-tree/pull/601))
- *(vlog)* read a scan's separated values ahead in coalesced runs ([#599](https://github.com/structured-world/coordinode-lsm-tree/pull/599))

## [5.8.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.7.0...v5.8.0) - 2026-08-31

### Added

- *(salvage)* total recovery for SSTs and blob files with in-place ECC autoheal ([#588](https://github.com/structured-world/coordinode-lsm-tree/pull/588))
- *(columnar)* tree-level projected columnar scan ([#567](https://github.com/structured-world/coordinode-lsm-tree/pull/567))

### Fixed

- *(verify)* judge a lone recognized ECC descriptor by the block framing ([#592](https://github.com/structured-world/coordinode-lsm-tree/pull/592))

### Performance

- *(table)* one block-read primitive, and fold the block-layout check into the reconcile walk ([#595](https://github.com/structured-world/coordinode-lsm-tree/pull/595))
- *(verify)* run the reconcile gates on one decode per block ([#590](https://github.com/structured-world/coordinode-lsm-tree/pull/590))

## [5.7.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.6.0...v5.7.0) - 2026-06-27

### Added

- *(salvage)* block-granular SST salvage ([#560](https://github.com/structured-world/coordinode-lsm-tree/pull/560))
- *(columnar)* delete-density rewrite, read-path perf, backpressure + zstd fixes ([#559](https://github.com/structured-world/coordinode-lsm-tree/pull/559))
- *(fs)* fault-injection harness and power-loss crash simulator ([#555](https://github.com/structured-world/coordinode-lsm-tree/pull/555))
- compaction-debt write-backpressure verdict ([#554](https://github.com/structured-world/coordinode-lsm-tree/pull/554))

### Documentation

- README quick start, comparison table, and discoverability metadata ([#565](https://github.com/structured-world/coordinode-lsm-tree/pull/565))

### Performance

- *(multi_get)* coalesce a batch's block reads across SSTs ([#563](https://github.com/structured-world/coordinode-lsm-tree/pull/563))

### Testing

- *(external-wal)* reference implementation and end-to-end recipe test ([#561](https://github.com/structured-world/coordinode-lsm-tree/pull/561))
- *(format)* cross-feature + cross-version compatibility matrix ([#557](https://github.com/structured-world/coordinode-lsm-tree/pull/557))

## [5.6.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.5.0...v5.6.0) - 2026-06-24

### Added

- *(no_std)* bottommost compaction GC + verify scrub on the no_std path ([#541](https://github.com/structured-world/coordinode-lsm-tree/pull/541))
- *(columnar)* accumulate ingest batches into one rowgroup ([#537](https://github.com/structured-world/coordinode-lsm-tree/pull/537))
- *(columnar)* nullable value sub-columns and default values ([#536](https://github.com/structured-world/coordinode-lsm-tree/pull/536))
- *(columnar)* consumer value sub-columns via columnar ingest ([#531](https://github.com/structured-world/coordinode-lsm-tree/pull/531))
- positional delete-bitmap MVCC for columnar segments ([#530](https://github.com/structured-world/coordinode-lsm-tree/pull/530))
- *(columnar)* vectorized columnar scan with projection and predicate pushdown ([#525](https://github.com/structured-world/coordinode-lsm-tree/pull/525))
- *(columnar)* column-organized SST data blocks with on-flush transpose ([#524](https://github.com/structured-world/coordinode-lsm-tree/pull/524))
- *(columnar)* intrinsic-field transpose between entries and ColumnBatch ([#523](https://github.com/structured-world/coordinode-lsm-tree/pull/523))
- *(columnar)* PAX columnar block format and ColumnBatch read unit ([#517](https://github.com/structured-world/coordinode-lsm-tree/pull/517))
- *(tree)* approximate range row-count + selectivity ([#514](https://github.com/structured-world/coordinode-lsm-tree/pull/514))
- *(tree)* per-level / per-segment storage + access stats ([#515](https://github.com/structured-world/coordinode-lsm-tree/pull/515))
- *(tree)* approximate range size/count estimate ([#513](https://github.com/structured-world/coordinode-lsm-tree/pull/513))
- per-block zone-map section ([#511](https://github.com/structured-world/coordinode-lsm-tree/pull/511))

### Documentation

- external WAL contract and storage invariants reference ([#546](https://github.com/structured-world/coordinode-lsm-tree/pull/546))
- *(columnar)* consumer sub-column schema evolution conventions ([#539](https://github.com/structured-world/coordinode-lsm-tree/pull/539))

### Fixed

- *(table)* replace saturating seqno arithmetic on the read path with checked ([#538](https://github.com/structured-world/coordinode-lsm-tree/pull/538))
- *(compaction)* keep a range tombstone deleting a key with a later merge operand ([#528](https://github.com/structured-world/coordinode-lsm-tree/pull/528))

### Performance

- *(filter)* prefetch the ribbon coefficient window in the BuRR probe ([#545](https://github.com/structured-world/coordinode-lsm-tree/pull/545))

### Refactored

- coherent storage-statistics surface with compaction-debt and cache snapshot ([#543](https://github.com/structured-world/coordinode-lsm-tree/pull/543))

### Testing

- *(oracle)* extend the BTreeMap-oracle model harness to the full operation set ([#526](https://github.com/structured-world/coordinode-lsm-tree/pull/526))
- *(cache)* demonstrate metadata-priority pin cuts filter reloads under churn ([#516](https://github.com/structured-world/coordinode-lsm-tree/pull/516))

## [5.5.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.4.0...v5.5.0) - 2026-06-20

### Added

- *(range)* seekable range iterator + decompress-path zero-copy ([#501](https://github.com/structured-world/coordinode-lsm-tree/pull/501))
- *(compaction)* tight-space compaction with in-place reclaim and blob defrag ([#497](https://github.com/structured-world/coordinode-lsm-tree/pull/497))
- *(compaction)* deadlock-free space admission for merges ([#493](https://github.com/structured-world/coordinode-lsm-tree/pull/493))
- *(fs)* Fs::available_space free-space probe + disk-pressure admission ([#492](https://github.com/structured-world/coordinode-lsm-tree/pull/492))
- *(storage)* opt-in write admission control ([#490](https://github.com/structured-world/coordinode-lsm-tree/pull/490))
- *(storage)* storage introspection API (capacity, K/V shape, remaining estimate) ([#488](https://github.com/structured-world/coordinode-lsm-tree/pull/488))

### Performance

- *(range)* in-place seekable re-seek without merge-stack rebuild + peek ([#510](https://github.com/structured-world/coordinode-lsm-tree/pull/510))

### Refactored

- audit and de-mask saturating arithmetic ([#498](https://github.com/structured-world/coordinode-lsm-tree/pull/498))

## [5.4.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.3.0...v5.4.0) - 2026-06-16

### Added

- *(integrity)* per-KV residence checksum at memtable insert ([#481](https://github.com/structured-world/coordinode-lsm-tree/pull/481))
- *(fs)* raw io_uring Fs / FsFile backend (no_std) ([#477](https://github.com/structured-world/coordinode-lsm-tree/pull/477))
- *(read)* opt-in row cache for point reads ([#476](https://github.com/structured-world/coordinode-lsm-tree/pull/476))
- *(table)* retrieval-ribbon point-read locator (O(1) point reads) ([#468](https://github.com/structured-world/coordinode-lsm-tree/pull/468))
- *(fs)* no_std io_uring driver core on raw Linux syscalls ([#471](https://github.com/structured-world/coordinode-lsm-tree/pull/471))

### Fixed

- *(build)* pin standalone tool crates as their own workspace roots ([#473](https://github.com/structured-world/coordinode-lsm-tree/pull/473))

### Performance

- *(memtable)* devirtualize the default comparator in skiplist search ([#480](https://github.com/structured-world/coordinode-lsm-tree/pull/480))
- *(table)* expand leb128 decode as a macro at call sites ([#478](https://github.com/structured-world/coordinode-lsm-tree/pull/478))
- *(table)* move seqno bounds to a parallel section ([#474](https://github.com/structured-world/coordinode-lsm-tree/pull/474))
- *(table)* no-std SIMD key-comparison dispatch ([#469](https://github.com/structured-world/coordinode-lsm-tree/pull/469))

## [5.3.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.2.1...v5.3.0) - 2026-06-15

### Added

- *(bench)* blob_tree (KV-separation) arm + read-gap attribution ([#462](https://github.com/structured-world/coordinode-lsm-tree/pull/462))
- *(bench)* RocksDbParity preset + Benchmark Symmetry Invariant ([#461](https://github.com/structured-world/coordinode-lsm-tree/pull/461))
- *(time)* injectable Clock trait + no-std-check as a required gate ([#460](https://github.com/structured-world/coordinode-lsm-tree/pull/460))
- *(tooling)* repair KV-separated (blob) trees ([#459](https://github.com/structured-world/coordinode-lsm-tree/pull/459))
- *(recovery)* cross-process directory lock for exclusive tree access ([#458](https://github.com/structured-world/coordinode-lsm-tree/pull/458))
- *(metrics)* unified ECC-recovery counters, wire SEC-DED reads ([#457](https://github.com/structured-world/coordinode-lsm-tree/pull/457))
- *(ecc)* patrol scrub for proactive latent-error correction ([#456](https://github.com/structured-world/coordinode-lsm-tree/pull/456))

### Documentation

- *(compaction)* clarify major_compact watermark + clean subcompaction profile ([#467](https://github.com/structured-world/coordinode-lsm-tree/pull/467))

### Performance

- *(table)* cut point-read per-get overhead ([#465](https://github.com/structured-world/coordinode-lsm-tree/pull/465))

### Refactored

- *(filter)* remove dead from-keys BuildHasher path from vendored ribbon ([#455](https://github.com/structured-world/coordinode-lsm-tree/pull/455))

## [5.2.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.2.0...v5.2.1) - 2026-06-12

### Refactored

- *(no-std)* make the core LSM path no_std + alloc capable ([#451](https://github.com/structured-world/coordinode-lsm-tree/pull/451))

## [5.2.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.1.0...v5.2.0) - 2026-06-10

### Added

- *(cache)* replace quick_cache with in-tree sharded S3-FIFO cache ([#429](https://github.com/structured-world/coordinode-lsm-tree/pull/429)) ([#448](https://github.com/structured-world/coordinode-lsm-tree/pull/448))
- *(tooling)* key-free forensic block structure dump ([#256](https://github.com/structured-world/coordinode-lsm-tree/pull/256)) ([#447](https://github.com/structured-world/coordinode-lsm-tree/pull/447))
- *(ecc)* self-heal SSTs after a parity-corrected read ([#446](https://github.com/structured-world/coordinode-lsm-tree/pull/446))
- *(tooling)* reconstruct block AAD for offline tag verification ([#445](https://github.com/structured-world/coordinode-lsm-tree/pull/445))
- *(tooling)* key-free forensic dump-block for encrypted SSTs ([#444](https://github.com/structured-world/coordinode-lsm-tree/pull/444))
- *(verify)* verify_checksum scrubber with parallelism + throttle ([#435](https://github.com/structured-world/coordinode-lsm-tree/pull/435))
- *(ecc)* SEC-DED single-bit fast path on the Page ECC read path ([#437](https://github.com/structured-world/coordinode-lsm-tree/pull/437))
- *(compression)* pin inner-frame dict id as configurable-checksum defense-in-depth ([#441](https://github.com/structured-world/coordinode-lsm-tree/pull/441))

### Fixed

- *(verify)* don't sleep the scrub throttle after the last SST ([#443](https://github.com/structured-world/coordinode-lsm-tree/pull/443))
- *(manifest)* reject torn edit-log tail under AbsoluteConsistency ([#438](https://github.com/structured-world/coordinode-lsm-tree/pull/438))

## [5.1.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v5.0.0...v5.1.0) - 2026-06-09

### Added

- *(scan)* scan_since_seqno CDC stream + synchronous clear() reclaim ([#433](https://github.com/structured-world/coordinode-lsm-tree/pull/433))

### Fixed

- *(fs)* silence unfulfilled non_snake_case expect on Windows ([#431](https://github.com/structured-world/coordinode-lsm-tree/pull/431))

## [5.0.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v4.5.0...v5.0.0) - 2026-06-08

### Added

- *(fs)* filesystem-aware capability framework (CoW-disable + reflink) ([#428](https://github.com/structured-world/coordinode-lsm-tree/pull/428))
- *(encryption)* activate AAD-bound block encryption on the live path ([#423](https://github.com/structured-world/coordinode-lsm-tree/pull/423))
- *(manifest)* incremental manifest via append-only edit log ([#421](https://github.com/structured-world/coordinode-lsm-tree/pull/421))
- *(query)* cold-block partial decode with resumable zstd ([#415](https://github.com/structured-world/coordinode-lsm-tree/pull/415))
- *(ecc)* configurable ECC-at-rest scheme (XOR / Reed-Solomon) on the Page ECC path ([#414](https://github.com/structured-world/coordinode-lsm-tree/pull/414))
- *(tooling)* repair_db — rebuild MANIFEST from on-disk SSTs ([#409](https://github.com/structured-world/coordinode-lsm-tree/pull/409))
- *(compaction)* compaction-time range tombstones + bottommost seqno-zeroing ([#407](https://github.com/structured-world/coordinode-lsm-tree/pull/407))
- *(compaction)* parallel sub-compaction across key ranges ([#402](https://github.com/structured-world/coordinode-lsm-tree/pull/402))
- *(compaction)* parallel block compression ([#401](https://github.com/structured-world/coordinode-lsm-tree/pull/401))
- *(bench)* add point-read workload to compare-rocksdb harness ([#372](https://github.com/structured-world/coordinode-lsm-tree/pull/372))
- *(index)* per-block seqno bounds in SST index entries ([#371](https://github.com/structured-world/coordinode-lsm-tree/pull/371))
- *(integrity)* [**breaking**] per-KV checksum protection + flag-based ECC parity (V5 block header) ([#369](https://github.com/structured-world/coordinode-lsm-tree/pull/369))
- *(encryption)* outer Reed-Solomon ECC frame codec over block ciphertext ([#365](https://github.com/structured-world/coordinode-lsm-tree/pull/365))
- *(manifest)* Blocks-based manifest hardening ([#297](https://github.com/structured-world/coordinode-lsm-tree/pull/297)) ([#357](https://github.com/structured-world/coordinode-lsm-tree/pull/357))
- *(config)* runtime-toggleable RuntimeConfig foundation ([#352](https://github.com/structured-world/coordinode-lsm-tree/pull/352)) ([#355](https://github.com/structured-world/coordinode-lsm-tree/pull/355))
- *(version)* PointInTimeRecovery + SkipAnyCorruptedRecords + per-record framing ([#323](https://github.com/structured-world/coordinode-lsm-tree/pull/323)) ([#342](https://github.com/structured-world/coordinode-lsm-tree/pull/342))
- *(io)* local Read/Write/Seek trait surface to lift Fs off std::io ([#311](https://github.com/structured-world/coordinode-lsm-tree/pull/311)) ([#347](https://github.com/structured-world/coordinode-lsm-tree/pull/347))
- *(bench)* foundation for compare-rocksdb head-to-head harness ([#244](https://github.com/structured-world/coordinode-lsm-tree/pull/244)) ([#345](https://github.com/structured-world/coordinode-lsm-tree/pull/345))
- *(encryption)* top-level encrypt_block/decrypt_block + KeyChain + wire format ([#251](https://github.com/structured-world/coordinode-lsm-tree/pull/251)) ([#344](https://github.com/structured-world/coordinode-lsm-tree/pull/344))
- *(ecc)* per-block Reed-Solomon Page ECC ([#267](https://github.com/structured-world/coordinode-lsm-tree/pull/267)) ([#343](https://github.com/structured-world/coordinode-lsm-tree/pull/343))
- *(sst-dump)* dump subcommand + public inspect::iter_data_block_entries facade ([#335](https://github.com/structured-world/coordinode-lsm-tree/pull/335))
- *(sst-dump)* filter-stats subcommand + public inspect::read_filter_stats facade ([#334](https://github.com/structured-world/coordinode-lsm-tree/pull/334))
- *(encryption)* AEAD dispatch with AES-256-GCM + ChaCha20-Poly1305 (#251 PR2) ([#338](https://github.com/structured-world/coordinode-lsm-tree/pull/338))
- *(encryption)* AAD construction + decode-time error types (#251 foundation) ([#336](https://github.com/structured-world/coordinode-lsm-tree/pull/336))
- *(sst-dump)* index-dump subcommand + public inspect facade extension ([#333](https://github.com/structured-world/coordinode-lsm-tree/pull/333))
- *(sst-dump)* properties subcommand + public inspect facade ([#328](https://github.com/structured-world/coordinode-lsm-tree/pull/328))
- *(table)* mirror TLI block near file tail for torn-write safety ([#325](https://github.com/structured-world/coordinode-lsm-tree/pull/325))
- *(sst-dump)* hex subcommand for raw block-region dump with header decode ([#327](https://github.com/structured-world/coordinode-lsm-tree/pull/327))
- *(tooling)* sst-dump CLI scaffold + verify subcommand ([#301](https://github.com/structured-world/coordinode-lsm-tree/pull/301)) ([#316](https://github.com/structured-world/coordinode-lsm-tree/pull/316))
- *(config)* ManifestRecoveryMode + TolerateCorruptedTailRecords ([#299](https://github.com/structured-world/coordinode-lsm-tree/pull/299)) ([#317](https://github.com/structured-world/coordinode-lsm-tree/pull/317))
- *(verify)* per-block XXH3 scrub for proactive bit-rot detection (#300 part 1) ([#313](https://github.com/structured-world/coordinode-lsm-tree/pull/313))
- *(fs)* FileHint enum + FsFile::hint() primitive for posix_fadvise (#133 Phase 1a) ([#307](https://github.com/structured-world/coordinode-lsm-tree/pull/307))
- *(seeking-merger)* allow self-coordinating independent-cursor sources via broadened CoherentMergeSource ([#280](https://github.com/structured-world/coordinode-lsm-tree/pull/280)) ([#305](https://github.com/structured-world/coordinode-lsm-tree/pull/305))
- *(range)* wire SeekingMerger into Tree::range read path ([#222](https://github.com/structured-world/coordinode-lsm-tree/pull/222)) ([#288](https://github.com/structured-world/coordinode-lsm-tree/pull/288))
- *(merge)* SeekingMerger — RocksDB-style dual loser trees ([#222](https://github.com/structured-world/coordinode-lsm-tree/pull/222)) ([#284](https://github.com/structured-world/coordinode-lsm-tree/pull/284))
- *(checkpoint)* [**breaking**] hard-link snapshot for PITR backup (V5 storage) ([#276](https://github.com/structured-world/coordinode-lsm-tree/pull/276))
- *(filter)* replace standard bloom with BuRR ([#269](https://github.com/structured-world/coordinode-lsm-tree/pull/269))

### Documentation

- fix broken and redundant intra-doc links across the crate ([#368](https://github.com/structured-world/coordinode-lsm-tree/pull/368))
- *(format_version)* document on-disk version bump policy ([#360](https://github.com/structured-world/coordinode-lsm-tree/pull/360))
- add Manifest recovery modes section to README ([#332](https://github.com/structured-world/coordinode-lsm-tree/pull/332))
- *(encryption)* AAD-bound encrypted block wire format spec ([#250](https://github.com/structured-world/coordinode-lsm-tree/pull/250)) ([#318](https://github.com/structured-world/coordinode-lsm-tree/pull/318))

### Fixed

- *(compaction/leveled)* tie level-count assertion to config ([#359](https://github.com/structured-world/coordinode-lsm-tree/pull/359))
- *(table/index)* default partitioned index ON at every level ([#329](https://github.com/structured-world/coordinode-lsm-tree/pull/329)) ([#340](https://github.com/structured-world/coordinode-lsm-tree/pull/340))
- *(table)* mirror meta block at mid-file for tail-corruption resilience ([#295](https://github.com/structured-world/coordinode-lsm-tree/pull/295)) ([#314](https://github.com/structured-world/coordinode-lsm-tree/pull/314))

### Performance

- *(memtable)* stop zeroing the arena, restore cheap fixed-block decode ([#420](https://github.com/structured-world/coordinode-lsm-tree/pull/420))
- *(memtable)* geometric arena chunks (no 64 MiB zeroing per flush) ([#417](https://github.com/structured-world/coordinode-lsm-tree/pull/417))
- *(compression)* pass source-size hint on zstd block compression ([#404](https://github.com/structured-world/coordinode-lsm-tree/pull/404))
- *(table)* raise index spill threshold to 4 MiB ([#399](https://github.com/structured-world/coordinode-lsm-tree/pull/399))
- *(table)* size-adaptive block index — single-level for small SSTs ([#397](https://github.com/structured-world/coordinode-lsm-tree/pull/397))
- *(read)* lock-free latest-version fast path for point reads ([#394](https://github.com/structured-world/coordinode-lsm-tree/pull/394))
- *(compaction)* I/O rate limiter (leaky token bucket) ([#389](https://github.com/structured-world/coordinode-lsm-tree/pull/389))
- *(io)* drop cold-level SST output from the page cache after write ([#392](https://github.com/structured-world/coordinode-lsm-tree/pull/392))
- *(table)* extend longest_shared_prefix_length SIMD to 32-bit x86 (i686) ([#382](https://github.com/structured-world/coordinode-lsm-tree/pull/382))
- *(table)* AVX-512BW 64-byte lane for longest_shared_prefix_length ([#380](https://github.com/structured-world/coordinode-lsm-tree/pull/380))
- *(fs)* pure hard_link; single SyncMode-aware cross-fs copy path ([#378](https://github.com/structured-world/coordinode-lsm-tree/pull/378))
- *(fs)* configurable SyncMode; default plain fsync on macOS ([#374](https://github.com/structured-world/coordinode-lsm-tree/pull/374))
- *(read)* borrow index block on point-read, parse trailer once ([#376](https://github.com/structured-world/coordinode-lsm-tree/pull/376))
- *(zstd)* retain dictionary id in frame header ([#366](https://github.com/structured-world/coordinode-lsm-tree/pull/366))
- *(fs)* O_DIRECT foundation — AlignedBuf + FsOpenOptions::direct_io (#133 phase 2) ([#310](https://github.com/structured-world/coordinode-lsm-tree/pull/310))
- *(table/scanner)* bump compaction readahead 32 KiB → 2 MiB (#133 Phase 1c) ([#308](https://github.com/structured-world/coordinode-lsm-tree/pull/308))
- *(ci)* proptest env-var budgets + slow-timeout audit (#158 items 2-5) ([#306](https://github.com/structured-world/coordinode-lsm-tree/pull/306))
- *(table)* add Table::batch_get for sorted multi-key point reads (#223 phase 1) ([#290](https://github.com/structured-world/coordinode-lsm-tree/pull/290))
- *(loser_tree)* eliminate comparator dispatch, close #283 fully ([#287](https://github.com/structured-world/coordinode-lsm-tree/pull/287))
- *(loser_tree)* close N≥16 regression, reduce small-N gap (#283 partial) ([#286](https://github.com/structured-world/coordinode-lsm-tree/pull/286))
- *(compression)* pre-parse zstd dict once via OnceCell + no-std foundation ([#273](https://github.com/structured-world/coordinode-lsm-tree/pull/273))

### Refactored

- *(block)* collapse 4 Block I/O paths into a single BlockTransform enum ([#248](https://github.com/structured-world/coordinode-lsm-tree/pull/248)) ([#337](https://github.com/structured-world/coordinode-lsm-tree/pull/337))
- *(block)* [**breaking**] thread BlockIdentity through Block I/O API ([#252](https://github.com/structured-world/coordinode-lsm-tree/pull/252)) ([#294](https://github.com/structured-world/coordinode-lsm-tree/pull/294))
- *(table/block/tests)* extract write_block_to_tempfile helper (#128 part 1) ([#293](https://github.com/structured-world/coordinode-lsm-tree/pull/293))
- *(filter/burr)* re-deny indexing/expect/unwrap with per-site justifications ([#270](https://github.com/structured-world/coordinode-lsm-tree/pull/270)) ([#282](https://github.com/structured-world/coordinode-lsm-tree/pull/282))

### Testing

- *(compare)* honest L3 compaction baseline vs RocksDB ([#427](https://github.com/structured-world/coordinode-lsm-tree/pull/427))
- *(compare)* add surrealkv as a third bench engine ([#425](https://github.com/structured-world/coordinode-lsm-tree/pull/425))
- *(compare-rocksdb)* zstd-22 compression axis + scan/seek/overwrite scenarios ([#386](https://github.com/structured-world/coordinode-lsm-tree/pull/386))
- *(encryption)* AAD threat-model regression suite (first wave) ([#361](https://github.com/structured-world/coordinode-lsm-tree/pull/361))
- *(table/index)* tighten blast-radius assertion to corruption variants ([#341](https://github.com/structured-world/coordinode-lsm-tree/pull/341))
- triage all #[ignore] annotations across the crate ([#326](https://github.com/structured-world/coordinode-lsm-tree/pull/326))
- *(table)* pin global-seqno translation on Table::get return path ([#321](https://github.com/structured-world/coordinode-lsm-tree/pull/321)) ([#322](https://github.com/structured-world/coordinode-lsm-tree/pull/322))
- *(verify)* pin DataReadError routing for truncated data segment ([#315](https://github.com/structured-world/coordinode-lsm-tree/pull/315)) ([#319](https://github.com/structured-world/coordinode-lsm-tree/pull/319))
- *(encryption)* mixed-load stress test across encryption × compression matrix (#128 part 2) ([#304](https://github.com/structured-world/coordinode-lsm-tree/pull/304))
- *(bench)* P99/P999 tail-latency reporting for BuRR/ribbon probes ([#271](https://github.com/structured-world/coordinode-lsm-tree/pull/271)) ([#281](https://github.com/structured-world/coordinode-lsm-tree/pull/281))

## [4.5.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v4.4.0...v4.5.0) - 2026-05-19

### Added

- *(ci)* smart upstream-monitor with release intelligence + path-aware CodeRabbit profile ([#264](https://github.com/structured-world/coordinode-lsm-tree/pull/264))
- *(vlog)* dictionary compression for blob files ([#233](https://github.com/structured-world/coordinode-lsm-tree/pull/233))

### Fixed

- *(encryption)* restore --features encryption build (aes-gcm 0.11.0-rc.3 + rand_chacha 0.10) ([#258](https://github.com/structured-world/coordinode-lsm-tree/pull/258))

### Performance

- devirtualize lexicographic comparator on block binary-search hot path ([#266](https://github.com/structured-world/coordinode-lsm-tree/pull/266))
- *(util)* SIMD longest_shared_prefix_length() (Phase 2.1) ([#245](https://github.com/structured-world/coordinode-lsm-tree/pull/245))

## [4.4.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v4.3.1...v4.4.0) - 2026-04-09

### Added

- *(compression)* enable dictionary compression in pure Rust backend ([#229](https://github.com/structured-world/coordinode-lsm-tree/pull/229))

### Performance

- *(compression)* cache pre-compiled Dictionary across block decompress calls ([#227](https://github.com/structured-world/coordinode-lsm-tree/pull/227))

## [4.3.1](https://github.com/structured-world/coordinode-lsm-tree/compare/v4.3.0...v4.3.1) - 2026-04-06

### Performance

- *(compression)* use numeric zstd levels in pure Rust backend ([#226](https://github.com/structured-world/coordinode-lsm-tree/pull/226))
- batch multi_get + PinnableSlice + WriteBatch ([#214](https://github.com/structured-world/coordinode-lsm-tree/pull/214))

## [4.3.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v4.2.0...v4.3.0) - 2026-04-05

### Added

- *(fs)* MemFs — in-memory Fs implementation for testing and in-memory trees ([#211](https://github.com/structured-world/coordinode-lsm-tree/pull/211))

### Fixed

- *(table)* validate block type on cache-hit path ([#203](https://github.com/structured-world/coordinode-lsm-tree/pull/203))
- *(table)* two-level index scan stops prematurely on empty child partitions ([#202](https://github.com/structured-world/coordinode-lsm-tree/pull/202))

### Performance

- *(table)* add infallible OwnedIndexBlockIter constructor for pre-validated blocks ([#206](https://github.com/structured-world/coordinode-lsm-tree/pull/206))

### Refactored

- *(fs)* migrate Tree::open recovery path to Fs trait ([#212](https://github.com/structured-world/coordinode-lsm-tree/pull/212))
- *(table)* make index block bound-cursor helpers fallible ([#205](https://github.com/structured-world/coordinode-lsm-tree/pull/205))
- *(table)* make all meta/trailer reads fallible for truncated blocks ([#204](https://github.com/structured-world/coordinode-lsm-tree/pull/204))
- *(table)* make block decoder trailer validation fallible ([#199](https://github.com/structured-world/coordinode-lsm-tree/pull/199))

## [4.2.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v4.1.0...v4.2.0) - 2026-03-26

### Added

- comparator-aware range tombstones ([#180](https://github.com/structured-world/coordinode-lsm-tree/pull/180))
- *(compression)* CompressionProvider trait + pure Rust zstd backend ([#176](https://github.com/structured-world/coordinode-lsm-tree/pull/176))
- *(error)* RouteMismatch error, blocked_bloom cleanup, bench/clippy fixes ([#166](https://github.com/structured-world/coordinode-lsm-tree/pull/166))
- *(config)* per-level Fs routing for tiered storage ([#163](https://github.com/structured-world/coordinode-lsm-tree/pull/163))

### Performance

- *(bench)* consolidate benchmarks + nextest + flamegraph pipeline ([#175](https://github.com/structured-world/coordinode-lsm-tree/pull/175))

### Testing

- *(table)* add zstd dict helper coverage ([#181](https://github.com/structured-world/coordinode-lsm-tree/pull/181))

## [4.1.0](https://github.com/structured-world/coordinode-lsm-tree/compare/v4.0.0...v4.1.0) - 2026-03-24

### Added

- *(fs)* io_uring Fs implementation for high-throughput I/O ([#106](https://github.com/structured-world/coordinode-lsm-tree/pull/106))
- *(compression)* zstd dictionary compression support ([#131](https://github.com/structured-world/coordinode-lsm-tree/pull/131))

### Documentation

- add benchmark dashboard link and update badges ([#151](https://github.com/structured-world/coordinode-lsm-tree/pull/151))
- add v4.0.0 fork epoch changelog (all changes since upstream v3.1.1)

### Fixed

- *(version)* fsync version file before rewriting CURRENT pointer ([#152](https://github.com/structured-world/coordinode-lsm-tree/pull/152))
- thread UserComparator through ingestion guards and range overlap ([#139](https://github.com/structured-world/coordinode-lsm-tree/pull/139))

### Performance

- *(bench)* add multi-threaded support to all db_bench workloads ([#155](https://github.com/structured-world/coordinode-lsm-tree/pull/155))
- *(merge)* replace IntervalHeap with sorted-vec heap + replace_min/replace_max ([#148](https://github.com/structured-world/coordinode-lsm-tree/pull/148))
- *(compaction)* merge input ranges before L2 overlap query ([#146](https://github.com/structured-world/coordinode-lsm-tree/pull/146))

### Refactored

- *(version)* comparator API cleanup — TransformContext + rename Run::push() ([#153](https://github.com/structured-world/coordinode-lsm-tree/pull/153))
- add #[non_exhaustive] to CompressionType enum

## [4.0.0] — Fork Epoch (2026-03-23)

First release of `coordinode-lsm-tree` — maintained fork of [fjall-rs/lsm-tree](https://github.com/fjall-rs/lsm-tree) v3.1.1.
Published to [crates.io](https://crates.io/crates/coordinode-lsm-tree). All changes since upstream v3.1.1.

### Added

- Merge operators for commutative LSM operations (#28)
- Range tombstones (delete_range / delete_prefix) with V4 disk format (#21)
- Block-level encryption at rest (AES-256-GCM) (#71)
- Custom key comparison / UserComparator (#67)
- Prefix bloom filters for graph key encoding (#43, #64, #68, #70)
- Arena-based skiplist for memtable (#79)
- Fs trait for pluggable filesystem backends (#80, #109, #107, #112)
- Zstd compression support
- SequenceNumberGenerator trait (#10)
- multi_get() for batch point reads (#9)
- verify_integrity() for full-file checksum verification (#4)
- Intra-L0 compaction for overlapping runs (#5)
- Optimized contains_prefix() method (#6)
- Size-tiered, dynamic leveling, and multi-level compaction strategies (#66)
- db_bench benchmark suite (#45)
- Per-source RT visibility in range/prefix iteration
- Write-side size cap enforcement
- Seqno-aware seek for iterator bounds

### Fixed

- Resolve L0 stale reads when optimize_runs reorders SSTs (#56)
- Select highest-seqno entry across all L0 tables (#54)
- Cursor wrap on exact block fill corrupts arena (#130)
- Thread UserComparator through Run, KeyRange, and Version methods (#117)
- Preserve range tombstones covering gaps between output tables (#137)
- Scanner should not treat corrupted magic matching META as EOF (#63)
- Replace panic paths in vlog Metadata::from_slice with Result (#62)
- Decompression buffer validation (#7)
- V4 blob frame header checksum (#44)
- 100+ correctness fixes for range tombstones, compaction, MVCC

### Performance

- Partition-aware bloom filtering for point-read pipeline (#102)
- Lazy iterator pipeline initialization for point reads (#110)
- Replace OsRng with thread-local seeded CSPRNG (#104)
- Reduce allocations in encrypt/decrypt block pipeline (#105)
- Optimize range tombstone lookup in table-skip and point-read (#55)
- Seqno-aware seek in data block point reads (#8)
- Compute L2 overlaps per-range in multi-level compaction (#108)
- Unify merge resolution via bloom-filtered iterator pipeline (#69)

### Refactored

- Centralize OwnedIndexBlockIter adapter pattern (#99)
- Return CompactionResult from Tree::compact (#103)
- Thread Fs through FileAccessor, DescriptorTable, table::Writer, BlobFile (#107, #112)
- Seal AbstractTree internals
- Replace Mutex with RwLock for range tombstone concurrency
- Add #[non_exhaustive] to CompressionType enum

### Testing

- 43 new test suites: property-based oracle, custom comparator, encryption, corruption, concurrency
- Integration tests for compaction/merge with custom comparator (#100)
- BTreeMap oracle with multi-byte prefix keys (#65)
- End-to-end corruption test for seqno metadata (#96)
