//! Count actual SSTable reads for a first-page query, without intercepting the engine.
//!
//! Run with `cargo run --locked --release --example scan_pages`.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;

use accretion_db::{Db, DbError, Durability, Options, RealFs, Storage, StorageResult, WriteBatch};

const KEYS: u32 = 65_536;
const TABLES: u32 = 4;
const PAGE: usize = 10;
const RUNS: usize = 7;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let fs = Arc::new(Meter::default());
    let db = Db::open_on(
        fs.clone(),
        dir.path(),
        Options {
            durability: Durability::OsBuffered,
            memtable_size: 8 << 20,
            tier_fanout: TABLES as usize + 1,
            ..Options::default()
        },
    )?;

    // Interleave sorted keys so every run contributes to page one.
    for table in 0..TABLES {
        let mut batch = WriteBatch::new();
        for key in (table..KEYS).step_by(TABLES as usize) {
            batch.put(&key.to_be_bytes(), &[key as u8; 100]);
        }
        db.write_batch(&batch)?;
        db.flush()?;
    }
    assert_eq!(db.debug_version().tier_len(0), TABLES as usize);
    assert_eq!(db.scan(..)?.count(), KEYS as usize); // warm metadata and data
    let end = (PAGE as u32).to_be_bytes().to_vec();
    let expected = db.scan(..end.clone())?.collect::<Vec<_>>();
    assert_eq!(expected.len(), PAGE);

    println!("keys={KEYS} key_bytes=4 value_bytes=100 tables={TABLES} page={PAGE} runs={RUNS}");
    println!("warm metadata and page cache, read_at calls and bytes, elapsed microseconds");
    let cases = ["eager.take", "stream.take", "eager.bounded"];
    let mut elapsed = cases.map(|_| Vec::with_capacity(RUNS));
    for run in 0..RUNS {
        for i in 0..cases.len() {
            // Rotate the order so no case always follows a full scan.
            let case = (run + i) % cases.len();
            fs.calls.store(0, Relaxed);
            fs.bytes.store(0, Relaxed);
            let start = Instant::now();
            let rows: Vec<_> = match case {
                0 => db.scan(..)?.take(PAGE).collect(),
                1 => db
                    .scan_stream(..)?
                    .take(PAGE)
                    .collect::<Result<_, DbError>>()?,
                _ => db.scan(..end.clone())?.collect(),
            };
            let micros = start.elapsed().as_micros();
            elapsed[case].push(micros);
            assert_eq!(rows, expected);
            let calls = fs.calls.load(Relaxed);
            let bytes = fs.bytes.load(Relaxed);
            if case != 0 {
                assert_eq!(calls, TABLES as usize, "one data block per table");
            }
            println!(
                "{} {} calls={calls} bytes={bytes} us={micros}",
                run + 1,
                cases[case]
            );
        }
    }
    for (case, mut times) in cases.iter().zip(elapsed) {
        times.sort_unstable();
        println!("{case} median_us={}", times[RUNS / 2]);
    }
    Ok(())
}

/// Count bytes at the Storage interface. A read can hit the OS page cache.
#[derive(Debug, Default)]
struct Meter {
    fs: RealFs,
    calls: AtomicUsize,
    bytes: AtomicUsize,
}

impl Storage for Meter {
    fn read_at(&self, path: &Path, offset: u64, buf: &mut [u8]) -> StorageResult<usize> {
        let n = self.fs.read_at(path, offset, buf)?;
        self.calls.fetch_add(1, Relaxed);
        self.bytes.fetch_add(n, Relaxed);
        Ok(n)
    }
    fn create(&self, path: &Path) -> StorageResult<()> {
        self.fs.create(path)
    }
    fn open(&self, path: &Path) -> StorageResult<()> {
        self.fs.open(path)
    }
    fn append(&self, path: &Path, data: &[u8]) -> StorageResult<u64> {
        self.fs.append(path, data)
    }
    fn write_at(&self, path: &Path, offset: u64, data: &[u8]) -> StorageResult<()> {
        self.fs.write_at(path, offset, data)
    }
    fn sync_file(&self, path: &Path) -> StorageResult<()> {
        self.fs.sync_file(path)
    }
    fn sync_dir(&self, path: &Path) -> StorageResult<()> {
        self.fs.sync_dir(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> StorageResult<()> {
        self.fs.rename(from, to)
    }
    fn delete(&self, path: &Path) -> StorageResult<()> {
        self.fs.delete(path)
    }
    fn list(&self, dir: &Path) -> StorageResult<Vec<PathBuf>> {
        self.fs.list(dir)
    }
    fn len(&self, path: &Path) -> StorageResult<u64> {
        self.fs.len(path)
    }
}
