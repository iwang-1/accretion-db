//! The public engine: [`Db`], wiring the WAL, memtable, SSTable tiers, manifest, and compaction into one
//! embeddable key/value store. Writers can share an fsync but publish in sequence order.

mod read;

pub use read::{Scan, ScanStream, Snapshot};

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};

use crate::compaction::{self, CompactionError};
use crate::manifest::{table_path, Manifest, ManifestError, TableMeta};
use crate::memtable::{InternalValue, MemtableSet, Seq, ValueKind};
use crate::sstable::{SsTableError, SsTableReader};
use crate::storage::{RealFs, SimFs, Storage, StorageError};
use crate::wal::{Durability, Wal, WalOptions};

/// Default memtable freeze threshold in bytes (4 MiB).
pub const DEFAULT_MEMTABLE_SIZE: usize = 4 * 1024 * 1024;
/// Default number of tables a tier holds before it compacts.
pub const DEFAULT_TIER_FANOUT: usize = 4;

/// Engine configuration passed to [`Db::open`].
#[derive(Debug, Clone)]
pub struct Options {
    /// The WAL durability contract each `put`/`delete` honours before returning.
    pub durability: Durability,
    /// Byte threshold at which the active memtable freezes and flushes.
    pub memtable_size: usize,
    /// Number of tables a tier accumulates before it is compacted down. Must be at least two.
    pub tier_fanout: usize,
    /// Run size-tiered compaction on a background thread instead of inside the write that triggered
    /// it. Off by default: inline compaction is deterministic, which the exhaustive crash sweep
    /// relies on.
    pub background_compaction: bool,
}

/// With background compaction, a flush waits for the compactor once tier 0 holds this many times
/// `tier_fanout` tables (the write stall that bounds read amplification).
pub const L0_STOP_FACTOR: usize = 3;

impl Default for Options {
    fn default() -> Self {
        Options {
            durability: Durability::default(),
            memtable_size: DEFAULT_MEMTABLE_SIZE,
            tier_fanout: DEFAULT_TIER_FANOUT,
            background_compaction: false,
        }
    }
}

/// Errors surfaced by the engine.
#[derive(Debug)]
pub enum DbError {
    /// An error from the underlying storage backend.
    Storage(StorageError),
    /// An error building or reading an SSTable.
    SsTable(SsTableError),
    /// An error reading or writing the manifest.
    Manifest(ManifestError),
    /// An error during a flush or compaction.
    Compaction(CompactionError),
    /// A background compaction failed.
    BackgroundCompaction(String),
}

impl std::fmt::Display for DbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DbError::Storage(e) => write!(f, "storage error: {e}"),
            DbError::SsTable(e) => write!(f, "sstable error: {e}"),
            DbError::Manifest(e) => write!(f, "manifest error: {e}"),
            DbError::Compaction(e) => write!(f, "compaction error: {e}"),
            DbError::BackgroundCompaction(e) => write!(f, "background compaction failed: {e}"),
        }
    }
}

impl std::error::Error for DbError {}

impl From<StorageError> for DbError {
    fn from(e: StorageError) -> Self {
        DbError::Storage(e)
    }
}
impl From<SsTableError> for DbError {
    fn from(e: SsTableError) -> Self {
        DbError::SsTable(e)
    }
}
impl From<ManifestError> for DbError {
    fn from(e: ManifestError) -> Self {
        DbError::Manifest(e)
    }
}
impl From<CompactionError> for DbError {
    fn from(e: CompactionError) -> Self {
        DbError::Compaction(e)
    }
}

/// Result alias for engine operations.
pub type Result<T> = std::result::Result<T, DbError>;

/// A group of puts and deletes applied by [`Db::write_batch`] as one unit.
///
/// The whole batch is logged as a single WAL frame, so after a crash either every mutation in it is
/// recovered or none is.
///
/// Publication holds a single memtable write guard. A scan or [`Snapshot`] sees the
/// entire batch or none of it. Two independent [`Db::get`] calls may straddle publication.
#[derive(Debug, Default, Clone)]
pub struct WriteBatch {
    ops: Vec<(Vec<u8>, ValueKind)>,
}

impl WriteBatch {
    /// An empty batch.
    pub fn new() -> Self {
        WriteBatch::default()
    }

    /// Add an insert-or-overwrite of `key`.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> &mut Self {
        self.ops
            .push((key.to_vec(), ValueKind::Value(value.to_vec())));
        self
    }

    /// Add a deletion of `key`.
    pub fn delete(&mut self, key: &[u8]) -> &mut Self {
        self.ops.push((key.to_vec(), ValueKind::Tombstone));
        self
    }

    /// Number of mutations in the batch.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// Whether the batch holds no mutations.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }
}

#[derive(Debug)]
struct CompletedWrite {
    count: Seq,
    // Failed WAL appends leave a gap in the sequence space and no mutations to publish.
    ops: Option<Vec<(Vec<u8>, ValueKind)>>,
}

#[derive(Debug)]
struct WriteState {
    next_seq: Seq,
    next_publish: Seq,
    completed: BTreeMap<Seq, CompletedWrite>,
    in_flight: usize,
    flush_pending: bool,
}

#[derive(Debug)]
struct CachedReader {
    meta: Weak<TableMeta>,
    reader: Arc<SsTableReader>,
}

/// An embeddable LSM-tree key/value store.
#[derive(Debug)]
pub struct Db {
    storage: Arc<dyn Storage>,
    dir: PathBuf,
    options: Options,
    wal: Wal,
    memtables: MemtableSet,
    manifest: Arc<Manifest>,
    /// The background compaction thread, when [`Options::background_compaction`] is set.
    compactor: Option<Compactor>,
    /// Immutable-per-id SSTable reader cache (a file id is never reused).
    readers: RwLock<HashMap<u64, CachedReader>>,
    write: Mutex<WriteState>,
    /// Signaled whenever a write decrements `in_flight`; a flush waiting for the
    /// write path to quiesce (`in_flight == 0`) re-checks on each wake.
    quiesced: Condvar,
}

impl Db {
    /// Open (creating if absent) the database rooted at `dir` on the real
    /// filesystem, recovering any WAL and manifest present.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Db> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir).map_err(|e| {
            DbError::Storage(StorageError::Io {
                path: dir.to_path_buf(),
                message: e.to_string(),
            })
        })?;
        let storage: Arc<dyn Storage> = Arc::new(RealFs::new());
        Db::open_on(storage, dir, options)
    }

    /// Open a database backed by a fresh in-memory [`SimFs`] with the given seed -
    /// the harness constructor used by the crash suite and property tests.
    pub fn open_sim(dir: impl AsRef<Path>, seed: u64, options: Options) -> Result<Db> {
        let storage: Arc<dyn Storage> = Arc::new(SimFs::with_seed(seed));
        Db::open_on(storage, dir.as_ref(), options)
    }

    /// Open a database on a caller-supplied [`Storage`] backend.
    pub fn open_on(storage: Arc<dyn Storage>, dir: &Path, options: Options) -> Result<Db> {
        compaction::validate_fanout(options.tier_fanout)?;
        let manifest = Manifest::open(Arc::clone(&storage), dir)?;
        let version = manifest.current();
        let mut next_seq = version.next_seq;

        let wal_opts = WalOptions {
            durability: options.durability,
            ..Default::default()
        };
        let (wal, recovered) = Wal::open(Arc::clone(&storage), dir, wal_opts)?;
        let memtables = MemtableSet::new(options.memtable_size);
        for record in &recovered.records {
            for rec in decode_record(record)? {
                next_seq = next_seq.max(rec.seq + 1);
                memtables.insert_if_newer(rec.key, rec.value);
            }
        }

        let manifest = Arc::new(manifest);
        let compactor = options.background_compaction.then(|| {
            Compactor::spawn(
                Arc::clone(&storage),
                Arc::clone(&manifest),
                options.tier_fanout,
            )
        });
        Ok(Db {
            storage,
            dir: dir.to_path_buf(),
            options,
            wal,
            memtables,
            manifest,
            compactor,
            readers: RwLock::new(HashMap::new()),
            write: Mutex::new(WriteState {
                next_seq,
                next_publish: next_seq,
                completed: BTreeMap::new(),
                in_flight: 0,
                flush_pending: false,
            }),
            quiesced: Condvar::new(),
        })
    }

    /// Insert or overwrite `key` with `value`.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.write(vec![(key.to_vec(), ValueKind::Value(value.to_vec()))])
    }

    /// Delete `key` (writing a tombstone).
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.write(vec![(key.to_vec(), ValueKind::Tombstone)])
    }

    /// Apply every mutation in `batch` as a unit, both during normal reads and on recovery.
    pub fn write_batch(&self, batch: &WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.write(batch.ops.clone())
    }

    fn write(&self, ops: Vec<(Vec<u8>, ValueKind)>) -> Result<()> {
        debug_assert!(!ops.is_empty());
        if let Some(c) = &self.compactor {
            c.check()?;
        }
        let count = ops.len() as u64;
        let first_seq = {
            let mut ws = self.write.lock().expect("db write lock poisoned");
            while ws.flush_pending {
                ws = self
                    .quiesced
                    .wait(ws)
                    .expect("db write lock poisoned during flush wait");
            }
            let seq = ws.next_seq;
            ws.next_seq = seq + count;
            ws.in_flight += 1;
            seq
        };

        let record = match ops.as_slice() {
            [(key, kind)] => encode_record(first_seq, key, kind),
            _ => encode_batch(first_seq, &ops),
        };
        let outcome = self.wal.append(&record);
        let completed = CompletedWrite {
            count,
            ops: outcome.is_ok().then_some(ops),
        };
        self.publish(first_seq, completed)?;
        Ok(outcome?)
    }

    // The WAL can acknowledge N+1 before N. Publishing batches independently would
    // expose a later write to a shared key before the earlier batch's other keys.
    // The writer closing the gap drains the contiguous suffix in a single wake-up.
    fn publish(&self, first_seq: Seq, completed: CompletedWrite) -> Result<()> {
        let mut ws = self.write.lock().expect("db write lock poisoned");
        if first_seq != ws.next_publish {
            ws.completed.insert(first_seq, completed);
            while first_seq >= ws.next_publish {
                ws = self
                    .quiesced
                    .wait(ws)
                    .expect("db write lock poisoned during publication");
            }
            return Ok(());
        }
        let mut current = completed;
        loop {
            if let Some(ops) = current.ops {
                self.memtables.apply(ws.next_publish, ops);
            }
            ws.in_flight -= 1;
            ws.next_publish += current.count;
            let next = ws.next_publish;
            match ws.completed.remove(&next) {
                Some(write) => current = write,
                None => break,
            }
        }
        self.quiesced.notify_all();
        if self.memtables.is_full() && !ws.flush_pending {
            self.flush_locked(ws)?;
        }
        Ok(())
    }

    /// Force the active memtable to freeze and flush to a tier-0 SSTable, then cascade compaction.
    pub fn flush(&self) -> Result<()> {
        let ws = self.write.lock().expect("db write lock poisoned");
        self.flush_locked(ws)?;
        if let Some(c) = &self.compactor {
            c.wait_idle()?;
        }
        Ok(())
    }

    fn flush_locked(&self, mut ws: std::sync::MutexGuard<'_, WriteState>) -> Result<()> {
        ws.flush_pending = true;
        while ws.in_flight > 0 {
            ws = self
                .quiesced
                .wait(ws)
                .expect("db write lock poisoned during quiesce wait");
        }
        let result = self.flush_quiesced(&ws);
        ws.flush_pending = false;
        self.quiesced.notify_all();
        result
    }

    fn flush_quiesced(&self, ws: &WriteState) -> Result<()> {
        if self.memtables.active_bytes() > 0 {
            self.memtables.freeze();
        }

        for frozen in self.memtables.frozen() {
            let id = self.manifest.alloc_table_id();
            let entries = frozen
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()));
            let table = compaction::write_table(
                Arc::clone(&self.storage),
                &table_path(&self.dir, id),
                id,
                frozen.len(),
                entries,
            );
            match table {
                Ok(Some(meta)) => {
                    let next_seq = ws.next_seq;
                    self.manifest
                        .install_with(|current| current.flushed(meta, next_seq))?;
                }
                Ok(None) => self.manifest.release_table_id(id),
                Err(e) => {
                    self.manifest.release_table_id(id);
                    return Err(e.into());
                }
            }
            self.memtables.discard_frozen(&frozen);
        }

        self.wal.reset()?;

        match &self.compactor {
            None => {
                while compaction::maybe_compact(
                    &self.storage,
                    &self.manifest,
                    self.options.tier_fanout,
                )? {}
            }
            Some(c) => {
                c.request();
                let limit = self.options.tier_fanout.saturating_mul(L0_STOP_FACTOR);
                if self.manifest.current().tier_len(0) >= limit {
                    c.wait_until(|| self.manifest.current().tier_len(0) < limit)?;
                }
            }
        }
        Ok(())
    }

    /// The current manifest [`Version`](crate::manifest::Version)
    pub fn debug_version(&self) -> Arc<crate::manifest::Version> {
        self.manifest.current()
    }
}

#[derive(Debug, Default)]
struct CompactorState {
    /// A flush asked for a compaction pass that has not started yet.
    requested: bool,
    /// A compaction pass is in progress.
    running: bool,
    /// The engine is closing: the thread exits after any pass in progress.
    shutdown: bool,
    /// The first background compaction failure, reported by every later write and flush.
    error: Option<String>,
}

#[derive(Debug)]
struct Compactor {
    shared: Arc<(Mutex<CompactorState>, Condvar)>,
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Compactor {
    fn spawn(storage: Arc<dyn Storage>, manifest: Arc<Manifest>, tier_fanout: usize) -> Compactor {
        let shared = Arc::new((Mutex::new(CompactorState::default()), Condvar::new()));
        let thread_shared = Arc::clone(&shared);
        let handle = std::thread::Builder::new()
            .name("accretion-compactor".into())
            .spawn(move || {
                let (lock, cv) = &*thread_shared;
                loop {
                    {
                        let mut st = lock.lock().expect("compactor lock poisoned");
                        while !st.requested && !st.shutdown {
                            st = cv.wait(st).expect("compactor lock poisoned");
                        }
                        if st.shutdown {
                            return;
                        }
                        st.requested = false;
                        st.running = true;
                    }
                    let mut outcome = Ok(());
                    loop {
                        match compaction::maybe_compact(&storage, &manifest, tier_fanout) {
                            Ok(true) => {
                                let _guard = lock.lock().expect("compactor lock poisoned");
                                cv.notify_all();
                                continue;
                            }
                            Ok(false) => break,
                            Err(e) => {
                                outcome = Err(e.to_string());
                                break;
                            }
                        }
                    }
                    let mut st = lock.lock().expect("compactor lock poisoned");
                    st.running = false;
                    if let Err(e) = outcome {
                        st.error.get_or_insert(e);
                    }
                    cv.notify_all();
                }
            })
            .expect("spawn compaction thread");
        Compactor {
            shared,
            handle: Mutex::new(Some(handle)),
        }
    }

    fn request(&self) {
        let (lock, cv) = &*self.shared;
        lock.lock().expect("compactor lock poisoned").requested = true;
        cv.notify_all();
    }

    fn check(&self) -> Result<()> {
        let st = self.shared.0.lock().expect("compactor lock poisoned");
        match &st.error {
            Some(e) => Err(DbError::BackgroundCompaction(e.clone())),
            None => Ok(()),
        }
    }

    fn wait_until(&self, ready: impl Fn() -> bool) -> Result<()> {
        let (lock, cv) = &*self.shared;
        let mut st = lock.lock().expect("compactor lock poisoned");
        while !ready() && st.error.is_none() {
            if !st.running && !st.requested {
                st.requested = true;
                cv.notify_all();
            }
            st = cv.wait(st).expect("compactor lock poisoned");
        }
        match &st.error {
            Some(e) => Err(DbError::BackgroundCompaction(e.clone())),
            None => Ok(()),
        }
    }

    fn wait_idle(&self) -> Result<()> {
        let (lock, cv) = &*self.shared;
        let mut st = lock.lock().expect("compactor lock poisoned");
        while (st.requested || st.running) && st.error.is_none() {
            st = cv.wait(st).expect("compactor lock poisoned");
        }
        match &st.error {
            Some(e) => Err(DbError::BackgroundCompaction(e.clone())),
            None => Ok(()),
        }
    }
}

impl Drop for Compactor {
    fn drop(&mut self) {
        let (lock, cv) = &*self.shared;
        lock.lock().expect("compactor lock poisoned").shutdown = true;
        cv.notify_all();
        if let Some(h) = self
            .handle
            .lock()
            .expect("compactor handle poisoned")
            .take()
        {
            let _ = h.join();
        }
    }
}

// WAL record codec. A WAL payload is either one logical mutation:
//   [seq u64][tag u8 = put|delete][klen u32][key]([vlen u32][value] iff put)
// or a batch of them, which recovery applies all-or-nothing because it is one frame:
//   [first_seq u64][tag u8 = batch][count u32] then `count` times [op u8 = put|delete][klen u32][key]([vlen u32][value] iff put)
// The i-th op of a batch has seq first_seq + i. The WAL frames this with its own length + CRC.

const REC_TAG_DELETE: u8 = 0;
const REC_TAG_PUT: u8 = 1;
const REC_TAG_BATCH: u8 = 2;

struct Record {
    seq: Seq,
    key: Vec<u8>,
    value: InternalValue,
}

fn encode_record(seq: Seq, key: &[u8], kind: &ValueKind) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8 + 1 + 4 + key.len() + 8);
    buf.extend_from_slice(&seq.to_le_bytes());
    match kind {
        ValueKind::Value(v) => {
            buf.push(REC_TAG_PUT);
            buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
            buf.extend_from_slice(key);
            buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
            buf.extend_from_slice(v);
        }
        ValueKind::Tombstone => {
            buf.push(REC_TAG_DELETE);
            buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
            buf.extend_from_slice(key);
        }
    }
    buf
}

fn encode_batch(first_seq: Seq, ops: &[(Vec<u8>, ValueKind)]) -> Vec<u8> {
    let body: usize = ops
        .iter()
        .map(|(k, kind)| {
            1 + 4
                + k.len()
                + match kind {
                    ValueKind::Value(v) => 4 + v.len(),
                    ValueKind::Tombstone => 0,
                }
        })
        .sum();
    let mut buf = Vec::with_capacity(8 + 1 + 4 + body);
    buf.extend_from_slice(&first_seq.to_le_bytes());
    buf.push(REC_TAG_BATCH);
    buf.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for (key, kind) in ops {
        match kind {
            ValueKind::Value(v) => {
                buf.push(REC_TAG_PUT);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
                buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
                buf.extend_from_slice(v);
            }
            ValueKind::Tombstone => {
                buf.push(REC_TAG_DELETE);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
            }
        }
    }
    buf
}

fn decode_record(buf: &[u8]) -> Result<Vec<Record>> {
    let corrupt = |m: &str| DbError::SsTable(SsTableError::Corrupt(format!("wal record: {m}")));
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> Result<&[u8]> {
        if buf.len() - *pos < n {
            return Err(DbError::SsTable(SsTableError::Corrupt(
                "wal record: truncated".into(),
            )));
        }
        let out = &buf[*pos..*pos + n];
        *pos += n;
        Ok(out)
    };
    let op = |pos: &mut usize, tag: u8, seq: Seq| -> Result<Record> {
        let klen = u32::from_le_bytes(take(pos, 4)?.try_into().expect("4")) as usize;
        let key = take(pos, klen)?.to_vec();
        let kind = match tag {
            REC_TAG_PUT => {
                let vlen = u32::from_le_bytes(take(pos, 4)?.try_into().expect("4")) as usize;
                ValueKind::Value(take(pos, vlen)?.to_vec())
            }
            REC_TAG_DELETE => ValueKind::Tombstone,
            other => return Err(corrupt(&format!("unknown tag {other}"))),
        };
        Ok(Record {
            seq,
            key,
            value: InternalValue { seq, kind },
        })
    };
    let seq = u64::from_le_bytes(take(&mut pos, 8)?.try_into().expect("8"));
    let tag = take(&mut pos, 1)?[0];
    let records = if tag == REC_TAG_BATCH {
        let count = u32::from_le_bytes(take(&mut pos, 4)?.try_into().expect("4")) as u64;
        let mut records = Vec::new();
        for i in 0..count {
            let op_tag = take(&mut pos, 1)?[0];
            if op_tag == REC_TAG_BATCH {
                return Err(corrupt("nested batch"));
            }
            records.push(op(&mut pos, op_tag, seq + i)?);
        }
        records
    } else {
        vec![op(&mut pos, tag, seq)?]
    };
    if pos != buf.len() {
        return Err(corrupt("trailing bytes"));
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{Wal, WalOptions};

    #[test]
    fn recovery_keeps_highest_sequence_when_wal_order_differs() {
        for mode in [Durability::Always, Durability::GroupCommit] {
            let sim = Arc::new(SimFs::with_seed(17));
            let storage: Arc<dyn Storage> = sim.clone();
            let (wal, recovered) = Wal::open(
                Arc::clone(&storage),
                Path::new("/db"),
                WalOptions {
                    durability: mode,
                    ..Default::default()
                },
            )
            .expect("open wal");
            assert!(recovered.records.is_empty());

            wal.append(&encode_record(
                2,
                b"key",
                &ValueKind::Value(b"newer".to_vec()),
            ))
            .expect("append newer record");
            wal.append(&encode_record(
                1,
                b"key",
                &ValueKind::Value(b"stale".to_vec()),
            ))
            .expect("append stale record");
            drop(wal);

            sim.crash();
            let db = Db::open_on(
                storage,
                Path::new("/db"),
                Options {
                    durability: mode,
                    ..Default::default()
                },
            )
            .expect("recover db");
            assert_eq!(
                db.get(b"key").expect("get recovered key"),
                Some(b"newer".to_vec()),
                "replay order overrode sequence order in {mode:?}"
            );
        }
    }

    #[test]
    fn batch_record_roundtrips_with_consecutive_seqs() {
        let ops = vec![
            (b"a".to_vec(), ValueKind::Value(b"1".to_vec())),
            (b"b".to_vec(), ValueKind::Tombstone),
            (b"a".to_vec(), ValueKind::Value(Vec::new())),
        ];
        let recs = decode_record(&encode_batch(40, &ops)).expect("decode batch");
        assert_eq!(recs.len(), 3);
        for (i, (rec, (key, kind))) in recs.iter().zip(&ops).enumerate() {
            assert_eq!(rec.seq, 40 + i as u64);
            assert_eq!(&rec.key, key);
            assert_eq!(&rec.value.kind, kind);
            assert_eq!(rec.value.seq, rec.seq);
        }
    }

    #[test]
    fn single_op_record_format_is_unchanged() {
        // Existing WALs hold one-op records; a single put must still encode to exactly that layout.
        let rec = encode_record(7, b"k", &ValueKind::Value(b"v".to_vec()));
        let mut expected = 7u64.to_le_bytes().to_vec();
        expected.push(REC_TAG_PUT);
        expected.extend_from_slice(&1u32.to_le_bytes());
        expected.extend_from_slice(b"k");
        expected.extend_from_slice(&1u32.to_le_bytes());
        expected.extend_from_slice(b"v");
        assert_eq!(rec, expected);
        let recs = decode_record(&rec).expect("decode single");
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].seq, 7);
    }

    #[test]
    fn malformed_batch_records_are_rejected() {
        let ops = vec![(b"key".to_vec(), ValueKind::Value(b"value".to_vec()))];
        let good = encode_batch(1, &ops);
        for cut in 9..good.len() {
            assert!(
                decode_record(&good[..cut]).is_err(),
                "accepted truncation at {cut}"
            );
        }
        let mut trailing = good.clone();
        trailing.push(0);
        assert!(decode_record(&trailing).is_err());
        let mut nested = 1u64.to_le_bytes().to_vec();
        nested.push(REC_TAG_BATCH);
        nested.extend_from_slice(&1u32.to_le_bytes());
        nested.push(REC_TAG_BATCH);
        assert!(decode_record(&nested).is_err());
    }

    #[test]
    fn reversed_wal_completions_wait_for_the_missing_batch() {
        use std::time::{Duration, Instant};

        for earlier_failed in [false, true] {
            let db = Arc::new(Db::open_sim("/db", 8, Options::default()).unwrap());
            // Hold the slot of an earlier two-key batch while a later writer
            // completes its WAL append and attempts to publish a shared key.
            {
                let mut ws = db.write.lock().unwrap();
                ws.next_seq += 2;
                ws.in_flight += 1;
            }
            let writer = Arc::clone(&db);
            let later = std::thread::spawn(move || writer.put(b"both", b"later").unwrap());
            let deadline = Instant::now() + Duration::from_secs(10);
            while db.write.lock().unwrap().completed.is_empty() {
                assert!(
                    Instant::now() < deadline,
                    "the later writer never reached publication"
                );
                std::thread::yield_now();
            }
            let before = db.snapshot();
            assert_eq!(before.get(b"both").unwrap(), None);
            db.publish(
                1,
                CompletedWrite {
                    count: 2,
                    ops: (!earlier_failed).then(|| {
                        vec![
                            (b"only".to_vec(), ValueKind::Value(b"early".to_vec())),
                            (b"both".to_vec(), ValueKind::Value(b"early".to_vec())),
                        ]
                    }),
                },
            )
            .unwrap();
            later.join().unwrap();

            assert_eq!(db.get(b"both").unwrap(), Some(b"later".to_vec()));
            assert_eq!(
                db.get(b"only").unwrap(),
                (!earlier_failed).then(|| b"early".to_vec())
            );
            assert_eq!(before.get(b"only").unwrap(), None);
            db.flush().unwrap();
        }
    }
}
