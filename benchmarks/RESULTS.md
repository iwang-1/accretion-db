# Benchmark results

The original Linux matrix is archived under [raw](raw/). Most rows report
medians of five runs, with three for the slowest full-engine cells. Later macOS
experiments identify their host and commands separately. The [first-page
experiment](#first-page-reads) uses the snapshot and streaming implementation.
Earlier performance results predate that change.

## 1. Host + disk disclosure

| | |
|---|---|
| CPU | Intel Xeon Platinum 8488C, 48 vCPU |
| Memory | 92 GiB |
| OS | Linux, kernel 5.10.259 x86_64 |
| libc | glibc 2.26 |
| Filesystem | ext4 on NVMe (`/dev/nvme0n1p1`, mounted `noatime`) |
| Toolchain | rustc 1.95.0, `--release` (opt-level 3, `debug = true` for symbols) |
| Data dir | fresh temp dir per run on the ext4 NVMe volume above |
| Measured | **2026-07-13** (original Linux matrix) |

No page-cache dropping is performed (the host has no root); the read benchmarks
are therefore **warm-page-cache** reads, disclosed as such in §4.

## 2. The fsync probe - the number that frames everything

`scripts/fsync_probe.rs` (standalone, `std`-only; compile with
`rustc -O scripts/fsync_probe.rs`) times *only* the durability call over 2000
iterations of a 4 KiB block, after 16 warmup iterations. Median across three runs
([`raw/fsync_probe_run{1,2,3}.txt`](raw/)):

| operation | p50 | p99 | notes |
|---|---|---|---|
| `sync_data` (fdatasync, 4 KiB) | **878 µs** | **975 µs** | what the WAL commit path pays per fsync |
| `sync_all` (fsync, 4 KiB) | 889 µs | 2.78 ms | data + metadata; the heavy p99 tail |
| dir fsync (rename durability) | 1.97 ms | 2.11 ms | what the manifest tmp+rename+dir-sync protocol pays |

**Framing.** A durable `put` cannot return until its record is on stable storage,
i.e. it pays at least one `fdatasync`. At 878 µs p50 that caps a *bare*
fsync-per-write engine at **≈ 1,140 durable writes/sec regardless of engine
quality** - the disk, not the code, is the ceiling. (An earlier draft of this
repo quoted "2.79 ms"; that figure is really the `sync_all` **p99**, not the
`sync_data` p50 the WAL actually pays. Corrected here to the measured value.)
Group commit's entire job is to amortize one `fdatasync` across many queued
writers; §3 measures how far it gets.

## 3. Headline: the durability-mode table (B1)

`fill-random`, 16-byte keys / 100-byte values, `accretion-bench` closed loop
(each worker issues the next op only after the previous returns, so latency is
real per-op service time and throughput is `ops / wall`).

### 3a. WAL-commit-bound regime (64 MiB memtable - the fill never flushes)

This isolates the **commit pipeline**: the memtable is large enough that all
10,000 writes stay in memory, so what is measured is purely WAL append + the
mode's fsync discipline. This is the regime the group-commit math describes.

| mode | c=1 | c=8 | c=64 | write p50 @ c=64 |
|---|---:|---:|---:|---:|
| `Always` (fsync per put) | 369 | 348 | 276 | 3.7 ms |
| `GroupCommit` (batched fsync) | 274 | 1,093 | **8,082** | 7.5 ms |
| `OsBuffered` (no durability guarantee) | 60,329 | 38,232 | 34,361 | 17 µs |

throughput = writes/sec, median of 5 runs; the `write p50 @ c=64` column is the
median of the five runs' own p50s. Raw: [`raw/b1_walbound_*`](raw/).

**Group-commit multiplier: 8,082 / 276 ≈ 29× at c=64**, bought by trading
same-concurrency p50 latency (3.7 ms → 7.5 ms) for batched fsync amortization -
exactly the throughput-for-latency trade the math predicts. This no-flush setup
means `Always` executes one WAL `sync_data` per put; the observed 3.7 ms also
includes append/file-open, locking, and scheduler overhead. The comparison is one
barrier per `Always` write versus one shared barrier per group. `Always` *loses*
throughput as concurrency rises (369 → 276) because contending writers serialize
while each still pays its own barrier - extra threads add only lock traffic.

### 3b. Full-engine regime (default 4 MiB memtable - crosses flush + compaction)

The same workload at 50,000 keys with the default memtable genuinely freezes,
flushes, and compacts. Here **synchronous compaction under the write lock**
(a deliberate design choice - see DESIGN_NOTES → *Concurrency model*) dominates:

| mode | throughput c=64 | write p50 | write max (stall) |
|---|---:|---:|---:|
| `OsBuffered` | 17,342 | 18 µs | 2.4 s |
| `GroupCommit` | 623 | 7.4 ms | 76 s |
| `Always` | 341 | 5.4 ms | 63 s |

median of 3–5 runs; raw [`raw/b1b_fullengine_*`](raw/). The multi-second `max`
is a single write absorbing a full compaction merge on the writer's thread - the
honest cost of the synchronous-compaction simplicity decision, published rather
than hidden. Moving compaction to a background thread is documented future work.

### 3d. Background compaction (B5)

With `Options::background_compaction`, a flush writes its table and returns; a
dedicated thread runs the size-tiered cascade. A flush stalls only if tier 0
reaches 3x the fanout, and then only until one merge brings it back under. Same
host as §4's scan update (Apple M3 Max, macOS 27, `rustc` 1.94.1, internal SSD),
`fill-random` of 200,000 keys, `OsBuffered` (to isolate compaction from fsync),
256 KiB memtable so the fill crosses many flushes and compactions, fresh directory
per run, 3 runs per cell, medians:

| writers | mode | ops/sec | p50 | p99 | max |
|---:|---|---:|---:|---:|---:|
| 1 | inline | 16,596 | 22.7 µs | 49.2 µs | 760 ms |
| 1 | background | **19,427** | 23.0 µs | 63.4 µs | **208 ms** |
| 8 | inline | 9,707 | 92.8 µs | 321 µs | 2,866 ms |
| 8 | background | **11,112** | 92.2 µs | 416 µs | 2,808 ms |

Raw: [`raw/b5_background_compaction_apple_m3max.txt`](raw/b5_background_compaction_apple_m3max.txt).

**Reading it.** With one writer, moving the merge off the write path cut the
worst write from 760 ms to 208 ms (3.7x) and raised throughput 17%; the median
is unchanged, and p99 rose slightly (49 → 63 µs), plausibly from the compactor
competing for the same cores and I/O. With eight writers, throughput rose 14%
but the worst write did **not** improve (about 2.8 s either way) and p99 got
worse: eight writers fill tier 0 faster than one compaction thread drains it,
and a long merge deeper in the tree cannot be interrupted, so tier 0 reaches the
stall limit behind it. A single compaction thread is the limit here; more
compaction threads (or a separate tier-0 thread) are future work. An earlier
version of the stall waited for the whole cascade to go idle rather than for
tier 0 to drop below the limit; the table is the improved version.

### 3c. fill-seq (sequential keys)

| workload | mode | throughput | matched fill-random peer |
|---|---|---:|---|
| fill-seq, 10k, c=8, WAL-bound (64 MiB memtable) | `GroupCommit` | 1,407 | 1,093 (§3a, same keys/memtable/c) - sorted inserts, same commit path |
| fill-seq, 50k, c=8, default 4 MiB memtable | `OsBuffered` | 56,291 | 53,186 - sequential build is modestly friendlier |

Raw [`raw/b1_fillseq_*`](raw/). The second row's peer is the fill-random *fill
phase* of [`raw/b2_pointread_c8.txt`](raw/), which is the only fill-random run at
the same 50,000 keys, default 4 MiB memtable, and c=8 (median of 5 = 53,186). An
earlier draft compared it to "~38k", which is the §3a **WAL-bound** cell - 10,000
keys with a 64 MiB memtable that never flushes - a different workload *and* a
different memtable, so that comparison overstated the sequential advantage
(1.5× claimed vs 1.06× on matched settings). Corrected here.

## 4. Reads (B2) and scans (B3)

**Point reads** (post-flush, so they are served from SSTables via bloom + sparse
index, not the memtable - but see the warm-page-cache caveat below), 50k keys,
c=8, `OsBuffered`, median of 5:

| metric | value |
|---|---:|
| throughput | **615,188 reads/sec** |
| p50 latency | 11.7 µs |
| p99 latency | 21.7 µs |
| max latency | 256 µs |

Raw [`raw/b2_pointread_c8.txt`](raw/). **Honest caveat:** the 50k-key data set
(~6 MiB) fits entirely in the 92 GiB page cache, and the host has no root to drop
caches, so these are **warm-page-cache** SSTable reads - they measure the bloom +
sparse-index + block-decode CPU path, *not* cold-disk read amplification. A true
cold-disk read number would require a cache-drop this environment can't perform;
that limitation is disclosed rather than papered over.

**Forward scans** (500-key windows over 50k keys, single-threaded, `OsBuffered`),
median of 5:

| metric | value |
|---|---:|
| scans/sec | 63 |
| pairs *returned*/sec | ≈ 31,500 (63 × the 500-key window) |
| per-scan p50 | 15.6 ms |

In the [original B3 implementation](raw/b3_scan.txt), each scan decoded every
table from its first block and then filtered to the requested window. The 15.6 ms
covered all 50,000 keys. The pairs-per-second figure counts rows returned.

**Update: index-seeking scans.** `Db::scan` now skips tables whose key range
misses the window, seeks the sparse index to the block holding the window's
start, and stops at the window's end (DESIGN_NOTES.md, *Read path*). The same B3
command, before and after that change, on one host (Apple M3 Max, macOS 27,
`rustc` 1.94.1; warm page cache as above), 5 runs each, median:

| metric | before | after | change |
|---|---:|---:|---:|
| scans/sec | 45 | 3,650 | 81x |
| per-scan p50 | 22.36 ms | 0.265 ms | 84x lower |
| per-scan p99 | 24.46 ms | 0.402 ms | 61x lower |
| pairs returned (1,000 scans) | 500,000 | 500,000 | same |

Raw: [`raw/b3_scan_apple_m3max_before.txt`](raw/b3_scan_apple_m3max_before.txt),
[`raw/b3_scan_apple_m3max_after.txt`](raw/b3_scan_apple_m3max_after.txt). The
"before" column is this host's equivalent of the 63 scans/sec row above (a
different machine, so the two absolute numbers are not comparable to each
other). Both columns return the same 500 pairs per scan; only the work done to
find them changed. The B3 row above was not re-run on the original host.

**Bloom filter FPR (measured vs theoretical),** from
`src/sstable/bloom.rs::measured_fpr_near_theoretical` (n = 10,000 keys, 10
bits/key, k = 7, 100,000 disjoint probes):

| | value |
|---|---:|
| theoretical `(1 − e^(−kn/m))^k` | 0.0082 (0.82 %) |
| measured | **0.0077 (0.77 %)** |

Measured FPR sits just under theoretical, as expected for a well-mixed
double-hashing filter.

### First-page reads

Run `cargo run --locked --release --example scan_pages` from the crate root.
[Source](../examples/scan_pages.rs) · [Raw output](raw/scan_pages_arm64_macos.txt)

The workload creates four interleaved SSTables on a temporary real filesystem.
The keys are big-endian u32s from 0 to 65,535 and each value is 100 bytes. A
full scan warms the reader metadata and page cache first. Each trial fetches the
first ten rows and checks them against the same bounded range. The harness
rotates case order and counts calls and bytes at the `Storage::read_at` boundary.

| Query | Calls | Bytes | Median over 7 trials |
|---|---:|---:|---:|
| Eager full range, consume ten | 1,988 | 7,937,808 | 34,604 µs |
| Stream full range, consume ten | 4 | 15,988 | 113 µs |
| Eager range ending before key ten | 4 | 15,988 | 87 µs |

The first two calls request the same unbounded key interval. The third supplies
extra information by naming the upper endpoint. Each table contributes to the
first page. The stream reads one block per table, matching the bounded query.
These are logical block reads on macOS 27.2.1 arm64, Rust 1.100.0 in release
mode. Wall times include the storage wrapper and can vary with other activity.
They do not measure cold storage latency. CI checks the block counts and row
equality without imposing timing thresholds.

## 5. Crash-consistency counts

From `tests/crash.rs` (run under `SimFs`, the deterministic power-loss simulator):

| count | value | source |
|---|---:|---|
| distinct exhaustive crash points (`N`) | **330** | `exhaustive::reports_crash_point_count` |
| fixed seeds per point (spanning drop/torn/bit-flip) | 4 | `SEEDS` |
| durable modes swept (`Always`, `GroupCommit`) | 2 | - |
| **total exhaustive crash executions** | **2,640** | 330 × 4 × 2 |
| property-based random crash schedules | **160** | `schedules::random_schedule_zero_acked_loss` proptest cases |
| named fixed-seed regression sweeps | 3 | `regressions` module (each sweeps every crash point × 4 seeds × 2 modes) |

Every one recovers with **zero acknowledged-write loss** - the invariant asserted
by `verify()`, which checks each key against the acked-prefix model, requires the
`scan` to be strictly ascending, forbids phantom keys, and requires `scan` and
`get` to agree on which keys are live. The process-kill integration test
(`tests/process_kill.rs`, RealFs + SIGKILL) adds one single-kill run and 3
repeated abrupt-process-death rounds against the same directory, each requiring
≥8 acknowledged writes before the kill and checking exact values; after the last
round it re-verifies every key acked in any round. Acknowledged-key counts are
reported at runtime because they are timing-dependent.

## 6. sled baseline - matched durability (wins AND losses)

Same `KvBench` trait, same driver, same histogram; only the engine differs. sled
0.34, matched per the mapping in `src/bin/accretion-bench/kv.rs`. sled is a
mature beta engine with a different architecture (Bw-tree/lock-free log); this is
context, not a contest. **sled wins every matched comparison on this host** -
reported plainly:

| comparison | accretion-db | sled | winner |
|---|---:|---:|---|
| **Durable** (acc `Always` vs sled `insert`+`flush`), fill-random 3k c=1 | 364 w/s (p50 2.73 ms) | **1,070 w/s** (p50 0.93 ms) | **sled (2.9×)** |
| **Buffered** (acc `OsBuffered` vs sled no-flush), fill-random 50k c=1 | 84,937 w/s | **217,719 w/s** | **sled (2.6×)** |
| **Buffered reads**, point-read 50k c=8 | 615,188 r/s (p50 11.7 µs) | **3,686,026 r/s** (p50 1.3 µs) | **sled (6×)** |

Raw: [`raw/sled_*`](raw/), [`raw/acc_*_matched_*`](raw/).

**Why sled wins the durable row, honestly:** sled's `insert` + `flush()` measures
**926 µs p50** per write (`raw/sled_durable_c1.txt`, median of the per-run p50s) -
only ~5 % above this host's 878 µs `sync_data` p50 from §2, so nearly all of it is
the one durability barrier. accretion-db's `Always` measures **2.73 ms p50** on the
matched workload: the same single `sync_data` plus WAL append/file-open work and
engine locking around each write. accretion-db's answer to the fsync wall is
**`GroupCommit`**, which sled has no API for - so it is reported as accretion's
own headline mode against its own `Always` baseline (§3a), never as a sled
comparison. On the read/buffered rows sled's lock-free architecture and years of
tuning simply beat this teaching-scale engine, and that is the correct thing to
publish.

## 7. Reproduce

```sh
# fsync probe (frames §2)
rustc -O scripts/fsync_probe.rs -o /tmp/fsync_probe && /tmp/fsync_probe --iters 2000

# full matrix (regenerates benchmarks/raw/*, ~30 min)
cargo build --release --features bench-sled --bins
bash scripts/run_matrix.sh

# crash-sweep counts (§5)
cargo test --release --test crash reports_crash_point_count -- --nocapture

# bloom FPR (§4)
cargo test --release --lib measured_fpr_near_theoretical
```
