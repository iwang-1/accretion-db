//! An embedded LSM key-value store with crash recovery, read snapshots and streaming scans.
//!
//! Open a [`Db`] with [`Options`] and select a [`Durability`] mode. A [`WriteBatch`]
//! publishes multiple mutations together. Use [`Db::snapshot`] for repeatable reads
//! or [`Db::scan_stream`] to consume a range incrementally. [`SimFs`] provides the
//! same storage interface as [`RealFs`] for deterministic crash testing.

#![forbid(unsafe_code)]
#![warn(missing_debug_implementations)]

// Compile and run the README's Rust example with the other doc tests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

pub mod compaction;
pub mod db;
pub mod iter;
pub mod manifest;
pub mod memtable;
pub mod sstable;
pub mod storage;
pub mod testkit;
pub mod wal;

pub use db::{Db, DbError, Options, Scan, ScanStream, Snapshot, WriteBatch};
pub use storage::{RealFs, SimFs, Storage, StorageError, StorageResult};
pub use wal::Durability;
