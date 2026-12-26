# accretion-db

[![CI](https://github.com/iwang-1/accretion-db/actions/workflows/ci.yml/badge.svg)](https://github.com/iwang-1/accretion-db/actions/workflows/ci.yml)
[![clippy: -D warnings](https://img.shields.io/badge/clippy-D_warnings-brightgreen.svg)](.github/workflows/ci.yml)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-brightgreen.svg)](src/lib.rs)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

accretion-db is an embeddable LSM-tree key-value store in Rust, with no `unsafe`
code. The engine does all its disk I/O through one interface, so the same code
runs on a real filesystem and on a simulator that cuts the power at any chosen
write.

## Cut the power and audit the books

```sh
cargo run --locked --release --example crash_demo
```

The [demo](examples/crash_demo.rs) moves money between two accounts, one atomic
batch at a time. It cuts the power after every storage write, reopens the
database and checks the balances and receipts.

![Output of the crash demo: sample power cuts with torn or corrupted log tails, then 1776 cuts with no acknowledged transfer lost and no unbalanced books](docs/crash-demo.svg)

In the row where 2 transfers were acknowledged and 3 came back, the third was
already on disk when the power failed, before the call could return. That is
allowed; losing an acknowledged write or keeping half a batch is not.

The run is deterministic. CI
[fails if its output and this picture differ](.github/workflows/ci.yml).

## Results at a glance

- **Crash sweep:** **2,640** simulated power losses across two durable modes,
  with zero acknowledged writes lost. Another **1,456** check that each batch
  survives whole or not at all. [Tests](tests/crash.rs)
- **Group commit:** with 64 writers, durable throughput went from **276 to
  8,082 writes/s (about 29x)**, while p50 latency rose from 3.7 ms to 7.5 ms.
  This run never flushed or compacted. [Method and raw data](benchmarks/RESULTS.md)
- **Streaming reads:** the first ten of 65,536 rows cost **4 data blocks**.
  Collecting the whole range first cost 1,988. [Experiment](#first-page-reads)
- **Background compaction:** with one writer, the worst write fell from
  **760 ms to 208 ms**. With eight writers it did not improve.
  [Details](benchmarks/RESULTS.md#3d-background-compaction-b5)
- **Against sled:** sled was faster in all three matched comparisons, by 2.6x to
  6x. [Comparison](benchmarks/RESULTS.md#6-sled-baseline---matched-durability-wins-and-losses)
- **Bugs:** [BUGS_FOUND.md](BUGS_FOUND.md) records each one the project caught,
  including a deleted key that came back, a file removed while still being
  written, and a zero-filled log tail that stopped the database from opening.

## Architecture

```mermaid
flowchart LR
    W["Write batch"] --> L["CRC-framed WAL"]
    L --> A["Active memtable"]
    A -->|freeze| F["Frozen memtables"]
    F -->|flush| T["Immutable SSTables"]
    T -->|merge| C["Compaction"]
    C -->|install| V["Manifest version"]
    T --> V
    S["Snapshot"] -.-> A
    S -.-> F
    S -.-> V
```

1. **Commit.** A batch goes to the write-ahead log, then becomes visible all at
   once. With `GroupCommit`, concurrent writers share one sync.
2. **Flush.** At 4 MiB by default, the in-memory map freezes and is written to a
   sorted table. The log is reset only after the new manifest is durable.
3. **Compact.** A full tier is merged into the next one, holding one decoded
   block per input. A bad checksum abandons the whole merge.
4. **Read.** Lookups check memory first. Key ranges and Bloom filters then skip
   tables, and a sparse index finds the block.

Writers publish in sequence order, so a reader never sees a later batch without
an earlier one. [DESIGN_NOTES.md](DESIGN_NOTES.md) explains the ordering, and
[FORMAT.md](FORMAT.md) gives the bytes on disk.

## Quickstart

Requirements: a stable Rust toolchain.

```sh
git clone https://github.com/iwang-1/accretion-db.git
cd accretion-db
cargo test --locked --release
```

### Use the library

This example uses the deterministic in-memory filesystem. Replace the
`Db::open_sim` call with `Db::open("./accounts", Options::default())?` to
persist the database on disk. The default durability mode is `Always`.

```rust
use accretion_db::{Db, DbError, Options, WriteBatch};

fn main() -> Result<(), DbError> {
    let db = Db::open_sim("/accounts", 7, Options::default())?;
    db.put(b"alice", b"100")?;
    db.put(b"bob", b"100")?;
    let before = db.snapshot();

    let mut transfer = WriteBatch::new();
    transfer.put(b"alice", b"90").put(b"bob", b"110");
    db.write_batch(&transfer)?;
    db.flush()?;

    assert_eq!(before.get(b"alice")?, Some(b"100".to_vec()));
    assert_eq!(db.get(b"alice")?, Some(b"90".to_vec()));
    let first = before.scan_stream(..)?.next().transpose()?;
    assert_eq!(first, Some((b"alice".to_vec(), b"100".to_vec())));
    Ok(())
}
```

The [runnable API example](src/db/read.rs) also runs in `cargo test --doc`.
A batch groups predetermined mutations. Calculating balances from a previous
read would require separate synchronization to avoid lost updates.
`db.delete(key)` removes a key, and `WriteBatch::delete` does so within a batch.

### Options

| `Options` field | Default | What it sets |
|---|---|---|
| `durability` | `Always` | `Always`, `GroupCommit` or `OsBuffered` ([compared below](#durability-and-throughput)) |
| `memtable_size` | 4 MiB | Size at which the in-memory map is flushed to a table |
| `tier_fanout` | 4 | Tables a tier collects before they are merged; at least 2 |
| `background_compaction` | `false` | Merge on a separate thread instead of inside the triggering write |

`db.flush()?` flushes on demand.

## Choose a read API

| API | When to use it | What it retains |
|---|---|---|
| `db.get(key)` | A single current value | A short-lived lookup |
| `db.scan(range)?` | Return all live rows, with any error reported up front | The materialized result |
| `db.scan_stream(range)?` | Stop early or process a large result incrementally | Matching in-memory entries, the manifest version and one block per overlapping table |
| `db.snapshot()` | Reuse one point in time across lookups and scans | Shared memtables and a pinned manifest version |

A snapshot takes references under a short read lock. If a writer changes the
shared active map, it makes a private copy first. A snapshot can stream directly
from its immutable maps. A long-lived view can keep old files on disk until a
later manifest install reclaims them.

Each stream yields `Result<(Vec<u8>, Vec<u8>), DbError>`. A corrupt block
terminates the merge with one error. This prevents an older value in another
table from resurfacing when a newer record cannot be read.

### First-page reads

The [experiment](examples/scan_pages.rs) spreads 65,536 keys across four tables
and counts reads at the storage interface, after warming the cache. All three
paths return the same ten rows.

```sh
cargo run --locked --release --example scan_pages
```

| Access pattern | Block reads | Bytes requested |
|---|---:|---:|
| `scan(..)?.take(10)` | 1,988 | 7,937,808 |
| `scan_stream(..)?.take(10)` | **4** | **15,988** |
| `scan(..end)?` with known upper key | **4** | **15,988** |

If the endpoint is known, the bounded eager scan already does little I/O.
Streaming helps when the caller knows how many rows it wants but cannot
predict the last key. These are logical reads through the storage trait. The
[seven raw runs](benchmarks/raw/scan_pages_arm64_macos.txt) also include wall time.

## Correctness evidence

The crash sweep, the snapshot tests and the real process-kill test each run on
their own:

```sh
cargo test --locked --release --test crash -- --nocapture
cargo test --locked --release --test snapshots
cargo test --locked --release --test process_kill -- --nocapture
```

| Check | What it covers |
|---|---|
| [Deterministic sweep](tests/crash.rs) | 330 storage boundaries x 4 seeds x 2 durable modes. A second sweep writes and flushes again after reopening. |
| [Batch atomicity](tests/crash.rs) | 14 batches, 182 boundaries x 4 seeds x 2 modes. |
| [Byte-exact log damage](tests/wal_bytes.rs) | A 382-byte log cut at every length and with every one of its 3,056 bits flipped, plus a zero-filled tail. |
| [Random schedules](tests/crash.rs) | 160 generated schedules and three fixed regression sweeps. |
| [Background compaction](tests/crash.rs) | Crashes during concurrent flush and merge. Thread order varies between runs. |
| [Snapshots](tests/snapshots.rs) | Readers check 48-key batches while four writers update them and a compactor replaces files. |
| [Reference model](tests/model.rs) | Reads and retained snapshots match a `BTreeMap` in every durability mode, with both compaction settings. |
| [Process death](tests/process_kill.rs) | A real child process is killed and reopened on Unix, including three times in one directory. |

After each simulated crash the verifier compares every key with the acknowledged
writes plus the one that may have been in flight. It also checks scan order,
invented keys, and that `scan` and `get` agree.

To check that the sweep can actually catch a loss, the `fsync` before
acknowledgement was once removed on purpose. The sweep
[failed at the first crash point](BUGS_FOUND.md#harness-validation-positive-control).

## Durability and throughput

![Durable writes per second at 64 writers: group commit reaches 8,082, a sync per write reaches 276](docs/benchmark.png)

10,000 writes on a Linux NVMe host, median writes per second over five runs.
The 64 MiB memtable means nothing flushed during the run.

| Mode | Acknowledgement | 1 writer | 8 writers | 64 writers | p50 at 64 |
|---|---|---:|---:|---:|---:|
| `Always` | Sync each commit | 369 | 348 | 276 | 3.7 ms |
| `GroupCommit` | Sync a group of concurrent commits | 274 | 1,093 | **8,082** | 7.5 ms |
| `OsBuffered` | Return without a durability barrier | 60,329 | 38,232 | 34,361 | 17 µs |

With the default 4 MiB memtable and compaction on the writer's thread, group
commit managed only 623 writes/s. With one writer, sled made 1,070 durable
writes/s and accretion-db made 364.

These runs predate the snapshot and streaming changes. CI checks that the
benchmarks run, not how fast they are. The
[benchmark report](benchmarks/RESULTS.md) has the hosts, point reads and scans.

### Run the benchmarks

```sh
cargo run --locked --release --bin accretion-bench -- fill-random --durability group --keys 10000 --concurrency 64
cargo bench --locked --bench hot_paths
```

The driver's workloads are `fill-random`, `fill-seq`, `point-read`, `scan` and
`all` (the default). Its flags are `--engine`, `--durability`, `--keys`,
`--reads`, `--concurrency`, `--memtable-bytes`, `--background-compaction`,
`--dir` and `--seed`. `--engine sled` needs `--features bench-sled`. The report's
[Reproduce section](benchmarks/RESULTS.md#7-reproduce) covers the `fsync` probe
and the full matrix.

## Design boundaries

- A flipped bit in an acknowledged log record ends replay there. Later records
  are dropped, not skipped. The checksum detects the damage but nothing repairs it.
- One process owns the database directory. There is no cross-process lock.
- Snapshots are read-only and live only while the database is open. There are no
  transactions with conflict detection.
- There is one compactor. Writes wait for it if the newest tier reaches three
  times the fanout.
- Size-tiered compaction rewrites less and pays with more read and space
  amplification.
- Data blocks target 4 KiB. A larger record makes a larger block. Bloom filters
  and indexes grow with table size.
- The simulator follows the storage contract in
  [DESIGN_NOTES.md](DESIGN_NOTES.md). It does not reproduce media decay,
  cross-file sector reordering or every filesystem. The process-kill test leaves
  the page cache alive.

## Repository map

| Path | Responsibility |
|---|---|
| `src/db.rs`, `src/db/` | Public API, write ordering and reads |
| `src/wal/` | Framed log, group commit and recovery |
| `src/memtable/`, `src/sstable/` | In-memory map, table files, Bloom filters and block index |
| `src/iter/`, `src/compaction.rs` | Merge iterator and size-tiered compaction |
| `src/manifest.rs` | Atomic versions and removal of old files |
| `src/storage/`, `src/testkit/` | Real filesystem, power-loss simulator and crash harness |
| `src/bin/` | Benchmark driver and the process-kill writer |
| `tests/`, `benches/`, `examples/` | Test suites, micro-benchmarks and the two experiments |
| `benchmarks/` | Method and committed raw measurements |

License: [MIT](LICENSE)
