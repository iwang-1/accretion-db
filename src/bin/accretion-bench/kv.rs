//! The `KvBench` trait: the single narrow surface the throughput driver speaks, implemented by both
//! `accretion-db` and (behind `--features bench-sled`) sled, so every engine runs the *same* driver code, the.

use std::path::Path;

use accretion_db::db::{Db, Options};
use accretion_db::Durability;
#[cfg(test)]
use accretion_db::Storage;
#[cfg(test)]
use std::sync::Arc;

use crate::BenchResult;

/// The uniform key/value surface the driver benchmarks against.
pub trait KvBench {
    fn label(&self) -> String;

    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()>;

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>>;

    fn scan_count(&self, start: &[u8], end: &[u8]) -> BenchResult<usize>;

    fn flush(&self) -> BenchResult<()>;
}

/// The accretion-db shim at a chosen [`Durability`] mode.
#[derive(Debug)]
pub struct AccretionBench {
    db: Db,
    durability: Durability,
}

impl AccretionBench {
    /// Open an accretion-db instance on the real filesystem at `dir`.
    pub fn open(
        dir: &Path,
        durability: Durability,
        memtable_size: usize,
        background_compaction: bool,
    ) -> BenchResult<Self> {
        let opts = Options {
            durability,
            memtable_size,
            tier_fanout: 4,
            background_compaction,
        };
        let db = Db::open(dir, opts).map_err(|e| boxed(format!("accretion open: {e}")))?;
        Ok(AccretionBench { db, durability })
    }

    /// Open on a caller-supplied [`Storage`] backend (used by smoke tests to run
    /// the driver over an in-memory SimFs without touching the disk).
    #[cfg(test)]
    pub fn open_on(
        storage: Arc<dyn Storage>,
        dir: &Path,
        durability: Durability,
        memtable_size: usize,
    ) -> BenchResult<Self> {
        let opts = Options {
            durability,
            memtable_size,
            tier_fanout: 4,
            ..Default::default()
        };
        let db =
            Db::open_on(storage, dir, opts).map_err(|e| boxed(format!("accretion open: {e}")))?;
        Ok(AccretionBench { db, durability })
    }
}

impl KvBench for AccretionBench {
    fn label(&self) -> String {
        format!("accretion-db/{:?}", self.durability)
    }

    fn put(&self, key: &[u8], value: &[u8]) -> BenchResult<()> {
        self.db
            .put(key, value)
            .map_err(|e| boxed(format!("put: {e}")))
    }

    fn get(&self, key: &[u8]) -> BenchResult<Option<Vec<u8>>> {
        self.db.get(key).map_err(|e| boxed(format!("get: {e}")))
    }

    fn scan_count(&self, start: &[u8], end: &[u8]) -> BenchResult<usize> {
        let scan = self
            .db
            .scan(start.to_vec()..end.to_vec())
            .map_err(|e| boxed(format!("scan: {e}")))?;
        Ok(scan.count())
    }

    fn flush(&self) -> BenchResult<()> {
        self.db.flush().map_err(|e| boxed(format!("flush: {e}")))
    }
}

fn boxed(msg: String) -> Box<dyn std::error::Error + Send + Sync> {
    msg.into()
}
