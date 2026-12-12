# accretion-db

[![CI](https://github.com/iwang-1/accretion-db/actions/workflows/ci.yml/badge.svg)](https://github.com/iwang-1/accretion-db/actions/workflows/ci.yml)
[![clippy: -D warnings](https://img.shields.io/badge/clippy-D_warnings-brightgreen.svg)](.github/workflows/ci.yml)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-brightgreen.svg)](src/lib.rs)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A Rust key-value store you can embed in a process and test through simulated
power loss. Accretion writes each batch to a checksummed log, makes it visible
in one step, and keeps old read views valid while it merges files in the background.
The engine uses safe Rust throughout.

| Question | What the tests and measurements show |
|---|---|
| Can a crash lose an acknowledged write? | None lost in [2,640 deterministic crash executions](tests/crash.rs) across two durable modes. A separate 1,456 executions check whole-batch recovery. |
| Can a reader catch half a transfer? | [Concurrent readers](tests/snapshots.rs) check 48-key batches while four writers update them and a compactor replaces their files. |
| How much work does the first page need? | For the first ten of 65,536 rows across four overlapping tables, a [streaming scan](benchmarks/RESULTS.md#first-page-reads) requested **4 data blocks**. Collecting the full range first requested 1,988. |

[Design](DESIGN_NOTES.md) · [Disk format](FORMAT.md) ·
[Benchmark data](benchmarks/RESULTS.md) · [Crash investigations](BUGS_FOUND.md)

## Quickstart

Clone the repo and run the workload with a stable Rust toolchain. The example
creates a temporary database and checks that all three ways to fetch page one
return identical rows.

```sh
git clone https://github.com/iwang-1/accretion-db.git
cd accretion-db
cargo run --locked --release --example scan_pages
cargo test --locked --release --test snapshots
cargo test --locked --release --test crash -- --nocapture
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

1. **Commit.** Writers reserve sequence numbers and release the writer lock.
   With `GroupCommit` they can share a single WAL sync. The writer that closes a
   gap in the completion order publishes the waiting batches in sequence order.
   One memtable write lock covers every mutation in a batch.
2. **Flush.** The active sorted map freezes at 4 MiB by default. A flush writes
   its entries into a tier-0 SSTable and durably installs the new manifest before
   resetting the WAL.
3. **Compact.** When a tier fills, a heap merges its tables into the next tier.
   The merge keeps one decoded block per input plus a heap head per source.
   It writes output incrementally and abandons it if any later input fails its
   checksum. A pass can run inline or on a background thread.
4. **Read.** Point lookups check the active map and frozen maps first. For each
   candidate table, a key range and Bloom filter can rule out a miss without
   reading data. A sparse index locates the block for the remaining lookup.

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

The [first-page experiment](examples/scan_pages.rs) interleaves 65,536 keys across
four SSTables. It counts bytes and calls to `Storage::read_at` after warming
the reader metadata and page cache. All three paths return the same ten rows.

| Access pattern | Block reads | Bytes requested |
|---|---:|---:|
| `scan(..)?.take(10)` | 1,988 | 7,937,808 |
| `scan_stream(..)?.take(10)` | **4** | **15,988** |
| `scan(..end)?` with known upper key | **4** | **15,988** |

If the endpoint is known, the bounded eager scan already does little I/O.
Streaming helps when the caller knows how many rows it wants but cannot
predict the last key. These are logical reads through the storage trait. The
[seven raw runs](benchmarks/raw/scan_pages_arm64_macos.txt) also include wall time.

## Crash consistency

The [simulator](src/storage/sim.rs) maintains volatile and durable file images.
It can discard unflushed bytes, truncate an append, flip a bit in an unsynced
region, or revert directory changes. After recovery the verifier compares
the whole live key space with the acknowledged prefix and the one possible
in-flight mutation. It checks values, deletes, ordering and absence of phantom keys.

| Test | Coverage |
|---|---|
| [Deterministic sweep](tests/crash.rs) | 330 storage boundaries × 4 seeds × 2 durable modes. A second sweep also writes and flushes after reopening. |
| [Batch atomicity](tests/crash.rs) | 14 batches, 182 boundaries × 4 seeds × 2 modes. Every in-flight batch must survive in full or disappear in full. |
| [Random schedules](tests/crash.rs) | 160 generated schedules, plus three fixed regression sweeps. |
| [Background compaction](tests/crash.rs) | Crashes during concurrent flush and merge. Thread interleavings vary between runs. |
| [Reference model](tests/model.rs) | Compare current reads and retained snapshots with a `BTreeMap` under all durability modes and both compaction settings. |
| [Process death](tests/process_kill.rs) | Kill and reopen a real child process on Unix, including three successive deaths in the same directory. |

The simulator models the storage contract in [DESIGN_NOTES.md](DESIGN_NOTES.md).
It does not reproduce media decay, cross-file sector reordering, or every
filesystem's power-loss behavior. The process-kill test leaves the kernel and
page cache alive. [BUGS_FOUND.md](BUGS_FOUND.md) documents failures the harness
caught, including a tombstone resurrection and a file reclamation race.

## Durability and throughput

![Durable writes per second at 64 writers. Group commit reaches 8,082 versus 276 for a sync per write in the WAL-bound workload.](docs/benchmark.png)

The original [WAL-bound experiment](benchmarks/RESULTS.md) used 10,000 writes
with a 64 MiB memtable on a Linux NVMe host. No flush or compaction occurred
during the fill. The table reports median writes per second over five runs.

| Mode | Acknowledgement | 1 writer | 8 writers | 64 writers | p50 at 64 |
|---|---|---:|---:|---:|---:|
| `Always` | Sync each commit | 369 | 348 | 276 | 3.7 ms |
| `GroupCommit` | Sync a group of concurrent commits | 274 | 1,093 | **8,082** | 7.5 ms |
| `OsBuffered` | Return without a durability barrier | 60,329 | 38,232 | 34,361 | 17 µs |

Group commit amortized the cost of a sync across concurrent requests. At
64 writers this increased throughput about 29× and raised median latency.
With a smaller memtable forcing inline compactions, the same host recorded
623 group-committed writes per second. In the matched single-writer durable
benchmark, sled sustained 1,070 writes per second and Accretion reached 364.

These historical results predate the snapshot and streaming changes. The
[benchmark report](benchmarks/RESULTS.md) includes host details, full-engine
runs, point reads, background compaction and every comparison with sled.
The first-page table above comes from a separate macOS run.

## Scope and tradeoffs

- One process owns the database directory. There is no cross-process writer lock.
- Snapshots are read-only and live for the lifetime of an open database.
  There is no conflict detection, transactional read-modify-write, or persistent
  historical query by sequence number.
- Size-tiered compaction trades extra read and space amplification for fewer
  rewrites. There is one compactor. Set `Options::background_compaction` to
  move merges off the writer thread. If tier 0 reaches three times the fanout,
  writes wait for the compactor to catch up.
- Data blocks target 4 KiB. A single larger record can occupy a larger block.
  Bloom filters and sparse indexes grow with table size. File data uses the OS
  page cache.

## License

[MIT](LICENSE) · Ivan Wang
