//! [`SsTableReader`]

use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::storage::Storage;

use super::builder::{FOOTER_SIZE, TAG_DELETE, TAG_PUT};
use super::{
    BloomFilter, Cursor, Entry, Result, SsTableError, Value, BLOCK_SIZE, FOOTER_MAGIC,
    FORMAT_VERSION,
};

#[derive(Debug, Clone)]
struct BlockHandle {
    first_key: Vec<u8>,
    offset: u64,
    len: u32,
}

/// A read handle over one immutable SSTable.
#[derive(Debug)]
pub struct SsTableReader {
    storage: Arc<dyn Storage>,
    path: PathBuf,
    index: Vec<BlockHandle>,
    bloom: BloomFilter,
    num_entries: u64,
}

impl SsTableReader {
    /// Open the SSTable at `path`, parsing and verifying its footer, sparse index, and Bloom
    /// filter.
    pub fn open(storage: Arc<dyn Storage>, path: &Path) -> Result<Self> {
        let file_len = storage.len(path)?;
        if file_len < FOOTER_SIZE as u64 {
            return Err(SsTableError::Corrupt(format!(
                "file length {file_len} is smaller than a footer ({FOOTER_SIZE} bytes)"
            )));
        }

        let footer = read_exact(&*storage, path, file_len - FOOTER_SIZE as u64, FOOTER_SIZE)?;
        verify_crc(&footer, "footer")?;
        let mut cur = Cursor::new(&footer);
        if cur.u64()? != FOOTER_MAGIC {
            return Err(SsTableError::Corrupt("footer magic mismatch".into()));
        }
        let version = cur.u32()?;
        if version != FORMAT_VERSION {
            return Err(SsTableError::Corrupt(format!(
                "unsupported format version {version}"
            )));
        }
        let index_off = cur.u64()?;
        let index_len = cur.u32()?;
        let bloom_off = cur.u64()?;
        let bloom_len = cur.u32()?;
        let num_entries = cur.u64()?;

        // Both regions must lie within the file and before the footer.
        let footer_start = file_len - FOOTER_SIZE as u64;
        check_region(index_off, index_len, footer_start, "index")?;
        check_region(bloom_off, bloom_len, footer_start, "bloom")?;

        let index_buf = read_exact(&*storage, path, index_off, index_len as usize)?;
        verify_crc(&index_buf, "index")?;
        let index = decode_index(&index_buf)?;

        let bloom_buf = read_exact(&*storage, path, bloom_off, bloom_len as usize)?;
        verify_crc(&bloom_buf, "bloom")?;
        let mut bcur = Cursor::new(&bloom_buf[..bloom_buf.len() - 4]);
        let bloom = BloomFilter::decode(&mut bcur)?;

        Ok(SsTableReader {
            storage,
            path: path.to_path_buf(),
            index,
            bloom,
            num_entries,
        })
    }

    /// Total number of entries in the table.
    pub fn num_entries(&self) -> u64 {
        self.num_entries
    }

    /// Whether the Bloom filter believes `key` may be present (no block I/O).
    pub fn may_contain(&self, key: &[u8]) -> bool {
        self.bloom.contains(key)
    }

    /// Look up `key`, returning its [`Entry`] (value + seq) if present.
    pub fn get(&self, key: &[u8]) -> Result<Option<Entry>> {
        if !self.bloom.contains(key) {
            return Ok(None);
        }
        let block_idx = match self.find_block(key) {
            Some(i) => i,
            None => return Ok(None),
        };
        let entries = self.load_block(block_idx)?;
        match entries.binary_search_by(|e| e.key.as_slice().cmp(key)) {
            Ok(i) => Ok(Some(entries[i].clone())),
            Err(_) => Ok(None),
        }
    }

    fn find_block(&self, key: &[u8]) -> Option<usize> {
        if self.index.is_empty() || key < self.index[0].first_key.as_slice() {
            return None;
        }
        let p = self
            .index
            .partition_point(|h| h.first_key.as_slice() <= key);
        Some(p - 1)
    }

    fn load_block(&self, idx: usize) -> Result<Vec<Entry>> {
        let h = &self.index[idx];
        let raw = read_exact(&*self.storage, &self.path, h.offset, h.len as usize)?;
        verify_crc(&raw, "data block")?;
        decode_block(&raw[..raw.len() - 4])
    }

    /// A forward iterator over every entry in key order.
    pub fn iter(&self) -> SsTableIter<'_> {
        self.iter_from_block(0)
    }

    /// A forward iterator in key order that skips, via the sparse index, every data block that ends
    /// before `start`.
    pub fn iter_from(&self, start: std::ops::Bound<&[u8]>) -> SsTableIter<'_> {
        let block = match start {
            std::ops::Bound::Included(k) | std::ops::Bound::Excluded(k) => {
                self.find_block(k).unwrap_or(0)
            }
            std::ops::Bound::Unbounded => 0,
        };
        self.iter_from_block(block)
    }

    fn iter_from_block(&self, block_idx: usize) -> SsTableIter<'_> {
        SsTableIter {
            reader: self,
            blocks: Blocks::new(block_idx, self.index.len()),
        }
    }

    /// Own the reader for the duration of a merge. Seek both boundaries using block first
    /// keys, then filter within the boundary blocks. In particular, an excluded upper bound
    /// at a block boundary requires no read of the following block.
    pub(crate) fn entries(
        self: Arc<Self>,
        bounds: (Bound<Vec<u8>>, Bound<Vec<u8>>),
    ) -> impl Iterator<Item = Result<crate::memtable::Entry>> + Send {
        let first = match &bounds.0 {
            Bound::Included(k) | Bound::Excluded(k) => self.find_block(k).unwrap_or(0),
            Bound::Unbounded => 0,
        };
        let end = match &bounds.1 {
            Bound::Included(k) => self.index.partition_point(|h| h.first_key <= *k),
            Bound::Excluded(k) => self.index.partition_point(|h| h.first_key < *k),
            Bound::Unbounded => self.index.len(),
        };
        let mut blocks = Blocks::new(first, end);
        std::iter::from_fn(move || blocks.next(&self)).filter_map(move |item| {
            let entry = match item {
                Ok(entry) if bounds.contains(&entry.key) => entry,
                Ok(_) => return None,
                Err(err) => return Some(Err(err)),
            };
            let value = match entry.value {
                Value::Put(bytes) => crate::memtable::InternalValue::value(entry.seq, bytes),
                Value::Delete => crate::memtable::InternalValue::tombstone(entry.seq),
            };
            Some(Ok((entry.key, value)))
        })
    }
}

/// Forward iterator over an SSTable's entries, block by block.
#[derive(Debug)]
pub struct SsTableIter<'a> {
    reader: &'a SsTableReader,
    blocks: Blocks,
}

impl Iterator for SsTableIter<'_> {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        self.blocks.next(self.reader)
    }
}

#[derive(Debug)]
struct Blocks {
    remaining: std::ops::Range<usize>,
    entries: std::vec::IntoIter<Entry>,
}

impl Blocks {
    fn new(first: usize, end: usize) -> Self {
        Self {
            remaining: first..end,
            entries: Vec::new().into_iter(),
        }
    }

    fn next(&mut self, reader: &SsTableReader) -> Option<Result<Entry>> {
        loop {
            if let Some(entry) = self.entries.next() {
                return Some(Ok(entry));
            }
            match reader.load_block(self.remaining.next()?) {
                Ok(entries) => self.entries = entries.into_iter(),
                Err(e) => {
                    self.remaining = 0..0;
                    return Some(Err(e));
                }
            }
        }
    }
}

fn read_exact(storage: &dyn Storage, path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    let n = storage.read_at(path, offset, &mut buf)?;
    if n != len {
        return Err(SsTableError::Corrupt(format!(
            "short read at offset {offset}: wanted {len} bytes, got {n}"
        )));
    }
    Ok(buf)
}

fn verify_crc(buf: &[u8], what: &str) -> Result<()> {
    if buf.len() < 4 {
        return Err(SsTableError::Corrupt(format!("{what} too short for a crc")));
    }
    let (body, crc_bytes) = buf.split_at(buf.len() - 4);
    let stored = u32::from_le_bytes(crc_bytes.try_into().expect("4 bytes"));
    let actual = crc32fast::hash(body);
    if stored != actual {
        return Err(SsTableError::Corrupt(format!(
            "{what} crc mismatch: stored {stored:#010x}, computed {actual:#010x}"
        )));
    }
    Ok(())
}

fn check_region(offset: u64, len: u32, limit: u64, what: &str) -> Result<()> {
    if offset.saturating_add(len as u64) > limit {
        return Err(SsTableError::Corrupt(format!(
            "{what} region [{offset}, +{len}) runs past data limit {limit}"
        )));
    }
    Ok(())
}

fn decode_index(buf: &[u8]) -> Result<Vec<BlockHandle>> {
    let mut cur = Cursor::new(&buf[..buf.len() - 4]);
    let count = cur.u32()? as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let key_len = cur.u32()? as usize;
        let first_key = cur.take(key_len)?.to_vec();
        let offset = cur.u64()?;
        let len = cur.u32()?;
        out.push(BlockHandle {
            first_key,
            offset,
            len,
        });
    }
    Ok(out)
}

fn decode_block(buf: &[u8]) -> Result<Vec<Entry>> {
    let mut cur = Cursor::new(buf);
    let mut out = Vec::new();
    while cur.remaining() > 0 {
        let key_len = cur.u32()? as usize;
        let key = cur.take(key_len)?.to_vec();
        let seq = cur.u64()?;
        let tag = cur.u8()?;
        let value = match tag {
            TAG_PUT => {
                let vlen = cur.u32()? as usize;
                Value::Put(cur.take(vlen)?.to_vec())
            }
            TAG_DELETE => Value::Delete,
            other => {
                return Err(SsTableError::Corrupt(format!(
                    "unknown value tag {other} in data block"
                )));
            }
        };
        out.push(Entry { key, seq, value });
    }
    Ok(out)
}

const _: () = assert!(BLOCK_SIZE >= 512);
