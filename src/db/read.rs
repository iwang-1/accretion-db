//! Consistent reads across memtable freezes and manifest installs.

use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use crate::iter::{TryEntrySource, TryMerge};
use crate::manifest::{table_path, TableMeta, Version};
use crate::memtable::{Memtable, ValueKind};
use crate::sstable::{SsTableError, SsTableReader, Value};

use super::{CachedReader, Db, Result};

type Bounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);
type Row = (Vec<u8>, Vec<u8>);

impl Db {
    /// Look up the current value of `key`, or `None` if it is absent or deleted.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(v) = self.memtables.get(key) {
            return Ok(match v.kind {
                ValueKind::Value(bytes) => Some(bytes),
                ValueKind::Tombstone => None,
            });
        }
        self.get_from_tables(&self.manifest.current(), key)
    }

    fn get_from_tables(&self, version: &Version, key: &[u8]) -> Result<Option<Vec<u8>>> {
        for meta in version.tiers.iter().flat_map(|tier| tier.iter().rev()) {
            if !meta.key_in_range(key) {
                continue;
            }
            if let Some(entry) = self.reader_for(meta)?.get(key)? {
                return Ok(match entry.value {
                    Value::Put(bytes) => Some(bytes),
                    Value::Delete => None,
                });
            }
        }
        Ok(None)
    }

    fn reader_for(&self, meta: &Arc<TableMeta>) -> Result<Arc<SsTableReader>> {
        if let Some(cached) = self
            .readers
            .read()
            .expect("readers lock poisoned")
            .get(&meta.id)
        {
            return Ok(Arc::clone(&cached.reader));
        }
        let reader = Arc::new(SsTableReader::open(
            Arc::clone(&self.storage),
            &table_path(&self.dir, meta.id),
        )?);
        let mut readers = self.readers.write().expect("readers lock poisoned");
        // Never pin obsolete versions solely to cache a sparse index or Bloom filter.
        readers.retain(|_, cached| cached.meta.strong_count() > 0);
        readers.insert(
            meta.id,
            CachedReader {
                meta: Arc::downgrade(meta),
                reader: Arc::clone(&reader),
            },
        );
        Ok(reader)
    }

    /// Pin a repeatable read view, including any unflushed writes. No I/O or writer
    /// lock is held after capture. The first subsequent write to a shared active
    /// memtable copies it. Drop snapshots promptly to allow obsolete table GC.
    ///
    /// ```
    /// use accretion_db::{Db, DbError, Options, WriteBatch};
    ///
    /// # fn main() -> Result<(), DbError> {
    /// let db = Db::open_sim("/accounts", 7, Options::default())?;
    /// db.put(b"alice", b"100")?;
    /// db.put(b"bob", b"100")?;
    /// let before = db.snapshot();
    ///
    /// let mut transfer = WriteBatch::new();
    /// transfer.put(b"alice", b"90").put(b"bob", b"110");
    /// db.write_batch(&transfer)?;
    /// db.flush()?;
    ///
    /// assert_eq!(before.get(b"alice")?, Some(b"100".to_vec()));
    /// assert_eq!(db.get(b"alice")?, Some(b"90".to_vec()));
    /// let first = before.scan_stream(..)?.next().transpose()?;
    /// assert_eq!(first, Some((b"alice".to_vec(), b"100".to_vec())));
    /// # Ok(())
    /// # }
    /// ```
    pub fn snapshot(&self) -> Snapshot<'_> {
        self.memtables.with_tables(|active, frozen| Snapshot {
            db: self,
            active: Arc::clone(active),
            frozen: frozen.to_vec(),
            version: self.manifest.current(),
        })
    }

    /// Return sorted live rows. All I/O errors are reported before this returns.
    /// For large ranges or an early stop, prefer [`Db::scan_stream`].
    pub fn scan(&self, range: impl RangeBounds<Vec<u8>>) -> Result<Scan> {
        self.scan_stream(range)?.materialize()
    }

    /// Capture a consistent range, copying only matching in-memory rows and reading
    /// SSTable data on demand. Each returned row is fallible. An error ends the scan.
    pub fn scan_stream(&self, range: impl RangeBounds<Vec<u8>>) -> Result<ScanStream<'_>> {
        let Some(bounds) = normalized(range) else {
            return Ok(ScanStream::empty());
        };
        let (sources, version) = self.memtables.with_tables(|active, frozen| {
            let version = self.manifest.current();
            let sources = std::iter::once(active)
                .chain(frozen)
                .map(|table| {
                    let rows = table.range_snapshot(bounds.clone());
                    Box::new(rows.into_iter().map(Ok)) as TryEntrySource<'_, _>
                })
                .collect();
            (sources, version)
        });
        self.stream(bounds, sources, version)
    }

    fn stream<'a>(
        &'a self,
        bounds: Bounds,
        mut sources: Vec<TryEntrySource<'a, SsTableError>>,
        version: Arc<Version>,
    ) -> Result<ScanStream<'a>> {
        for meta in version.all_tables() {
            if overlaps(meta, &bounds) {
                sources.push(Box::new(self.reader_for(meta)?.entries(bounds.clone())));
            }
        }
        Ok(ScanStream {
            inner: TryMerge::new(sources),
            _version: Some(version),
        })
    }
}

/// An immutable point-in-time view. Reads remain stable through later writes,
/// flushes and compaction. A snapshot cannot outlive its open database.
#[derive(Debug)]
pub struct Snapshot<'db> {
    db: &'db Db,
    active: Arc<Memtable>,
    frozen: Vec<Arc<Memtable>>,
    version: Arc<Version>,
}

impl Snapshot<'_> {
    /// Read a single key as of snapshot creation.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        for table in std::iter::once(&self.active).chain(self.frozen.iter().rev()) {
            if let Some(value) = table.get(key) {
                return Ok(value.as_value().map(<[u8]>::to_vec));
            }
        }
        self.db.get_from_tables(&self.version, key)
    }

    /// Collect live rows before returning, like [`Db::scan`].
    pub fn scan(&self, range: impl RangeBounds<Vec<u8>>) -> Result<Scan> {
        self.scan_stream(range)?.materialize()
    }

    /// Stream both memtable and SSTable entries from this point in time.
    pub fn scan_stream(&self, range: impl RangeBounds<Vec<u8>>) -> Result<ScanStream<'_>> {
        let Some(bounds) = normalized(range) else {
            return Ok(ScanStream::empty());
        };
        let sources = std::iter::once(&self.active)
            .chain(&self.frozen)
            .map(|table| {
                Box::new(table.range_entries(bounds.clone()).map(Ok)) as TryEntrySource<'_, _>
            })
            .collect();
        self.db.stream(bounds, sources, Arc::clone(&self.version))
    }
}

/// Sorted live rows, already checked for read errors by [`Db::scan`].
#[derive(Debug)]
pub struct Scan {
    inner: std::vec::IntoIter<Row>,
}

impl Iterator for Scan {
    type Item = Row;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl ExactSizeIterator for Scan {}
impl std::iter::FusedIterator for Scan {}

/// A fallible, forward-only merge. One decoded block per SSTable, plus the
/// in-memory sources. A data error is returned once and terminates iteration.
#[derive(Debug)]
pub struct ScanStream<'a> {
    inner: TryMerge<'a, SsTableError>,
    // Table readers use paths. Keep all their files live until the stream drops.
    _version: Option<Arc<Version>>,
}

impl ScanStream<'_> {
    fn empty() -> Self {
        Self {
            inner: TryMerge::new(Vec::new()),
            _version: None,
        }
    }

    fn materialize(self) -> Result<Scan> {
        let rows: Vec<_> = self.collect::<Result<_>>()?;
        Ok(Scan {
            inner: rows.into_iter(),
        })
    }
}

impl Iterator for ScanStream<'_> {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        for item in self.inner.by_ref() {
            match item {
                Ok((key, value)) => {
                    if let ValueKind::Value(bytes) = value.kind {
                        return Some(Ok((key, bytes)));
                    }
                }
                Err(error) => return Some(Err(error.into())),
            }
        }
        None
    }
}

impl std::iter::FusedIterator for ScanStream<'_> {}

fn normalized(range: impl RangeBounds<Vec<u8>>) -> Option<Bounds> {
    use Bound::*;
    let empty = match (range.start_bound(), range.end_bound()) {
        (Unbounded, _) | (_, Unbounded) => false,
        (Included(lo), Included(hi)) => lo > hi,
        (Included(lo) | Excluded(lo), Included(hi) | Excluded(hi)) => lo >= hi,
    };
    (!empty).then(|| (range.start_bound().cloned(), range.end_bound().cloned()))
}

fn overlaps(meta: &TableMeta, bounds: &Bounds) -> bool {
    use Bound::*;
    let left = match &bounds.0 {
        Unbounded => true,
        Included(k) => k <= &meta.last_key,
        Excluded(k) => k < &meta.last_key,
    };
    let right = match &bounds.1 {
        Unbounded => true,
        Included(k) => k >= &meta.first_key,
        Excluded(k) => k > &meta.first_key,
    };
    left && right
}
