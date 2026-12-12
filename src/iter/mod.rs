//! The read path's k-way merge: fold many key-sorted sources (active + frozen memtables, then SSTable
//! tiers) into one ascending, de-duplicated stream. Each source has at most one value per key.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::memtable::{Entry, InternalValue};

#[cfg(test)]
mod proptests;
#[cfg(test)]
mod tests;

/// A boxed, key-sorted source of entries.
pub type EntrySource = Box<dyn Iterator<Item = Entry> + Send>;

struct HeapHead {
    key: Vec<u8>,
    value: InternalValue,
    /// Index into the sources vec, so the popped head can be refilled.
    source: usize,
}

impl PartialEq for HeapHead {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapHead {}

impl Ord for HeapHead {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| self.value.seq.cmp(&other.value.seq))
            .then_with(|| other.source.cmp(&self.source))
    }
}
impl PartialOrd for HeapHead {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A fallible source can reach a corrupt block at any point in a scan or compaction.
pub(crate) type TryEntrySource<'a, E> = Box<dyn Iterator<Item = Result<Entry, E>> + Send + 'a>;

pub(crate) struct TryMerge<'a, E> {
    sources: Vec<TryEntrySource<'a, E>>,
    heap: BinaryHeap<HeapHead>,
    // Defer refills to the next call. A prefix read should not need the next block, and
    // a corrupt later block must never hide a valid row we already selected.
    pending: Vec<usize>,
}

impl<E> std::fmt::Debug for TryMerge<'_, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TryMerge")
            .field("sources", &self.sources.len())
            .field("heap_len", &self.heap.len())
            .finish()
    }
}

impl<'a, E> TryMerge<'a, E> {
    pub(crate) fn new(sources: Vec<TryEntrySource<'a, E>>) -> Self {
        Self {
            heap: BinaryHeap::with_capacity(sources.len()),
            pending: (0..sources.len()).collect(),
            sources,
        }
    }
}

impl<E> Iterator for TryMerge<'_, E> {
    type Item = Result<Entry, E>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(source) = self.pending.pop() {
            match self.sources[source].next() {
                Some(Ok((key, value))) => self.heap.push(HeapHead { key, value, source }),
                Some(Err(error)) => {
                    // Without a head for this source we could resurrect a shadowed value.
                    // Abandon the entire merge. Compaction must never install a partial table.
                    self.pending.clear();
                    self.heap.clear();
                    self.sources.clear();
                    return Some(Err(error));
                }
                None => {}
            }
        }
        let winner = self.heap.pop()?;
        self.pending.push(winner.source);
        while self.heap.peek().is_some_and(|head| head.key == winner.key) {
            self.pending
                .push(self.heap.pop().expect("peek just succeeded").source);
        }
        Some(Ok((winner.key, winner.value)))
    }
}

impl<E> std::iter::FusedIterator for TryMerge<'_, E> {}

/// A forward, newest-wins, tombstone-preserving merge over strictly key-sorted sources.
#[derive(Debug)]
pub struct MergeIterator {
    inner: TryMerge<'static, std::convert::Infallible>,
}

impl MergeIterator {
    /// Build a merge over `sources`.
    pub fn new(sources: Vec<EntrySource>) -> Self {
        let sources = sources
            .into_iter()
            .map(|source| Box::new(source.map(Ok)) as TryEntrySource<'_, _>)
            .collect();
        Self {
            inner: TryMerge::new(sources),
        }
    }

    /// Adapt this raw merge into a tombstone-free stream of `(key, value)` pairs.
    pub fn live(self) -> LiveIter {
        LiveIter { inner: self }
    }
}

impl Iterator for MergeIterator {
    type Item = Entry;

    fn next(&mut self) -> Option<Entry> {
        self.inner
            .next()
            .map(|entry| entry.unwrap_or_else(|never| match never {}))
    }
}

/// A [`MergeIterator`] with tombstones filtered out, yielding plain
/// `(key, value)` byte pairs - the shape a user range scan returns.
pub struct LiveIter {
    inner: MergeIterator,
}

impl std::fmt::Debug for LiveIter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveIter").finish()
    }
}

impl Iterator for LiveIter {
    type Item = (Vec<u8>, Vec<u8>);

    fn next(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        for (key, value) in self.inner.by_ref() {
            match value.kind {
                crate::memtable::ValueKind::Value(v) => return Some((key, v)),
                crate::memtable::ValueKind::Tombstone => continue,
            }
        }
        None
    }
}
