//! Byte-exact damage to a durable log: every truncation length, every single-bit flip, and a zero-filled tail.

use std::path::Path;
use std::sync::Arc;

use accretion_db::wal::recovery::{recover, StopReason};
use accretion_db::wal::{Durability, Wal, WalOptions};
use accretion_db::{Db, Options, SimFs, Storage};

const DIR: &str = "/wal";
const SEGMENT: &str = "/wal/00000000000000000001.wal";
const HEADER: usize = 8;

fn records() -> Vec<Vec<u8>> {
    // Varied lengths so the length field takes different bit patterns.
    [1usize, 5, 17, 2, 300, 9]
        .iter()
        .enumerate()
        .map(|(i, &n)| vec![b'a' + i as u8; n])
        .collect()
}

/// The bytes of a log whose records were all acknowledged.
fn clean_log() -> Vec<u8> {
    let fs: Arc<dyn Storage> = Arc::new(SimFs::with_seed(1));
    let opts = WalOptions {
        durability: Durability::Always,
        ..WalOptions::default()
    };
    let (wal, _) = Wal::open(fs.clone(), Path::new(DIR), opts).unwrap();
    for r in records() {
        wal.append(&r).unwrap();
    }
    let path = Path::new(SEGMENT);
    let mut bytes = vec![0; fs.len(path).unwrap() as usize];
    fs.read_at(path, 0, &mut bytes).unwrap();
    bytes
}

/// A fresh durable file system holding exactly `bytes` as the log.
fn image(bytes: &[u8]) -> Arc<SimFs> {
    let fs = Arc::new(SimFs::with_seed(2));
    let path = Path::new(SEGMENT);
    fs.create(path).unwrap();
    fs.append(path, bytes).unwrap();
    fs.sync_file(path).unwrap();
    fs.sync_dir(Path::new(DIR)).unwrap();
    fs
}

fn frame_ends() -> Vec<usize> {
    let mut end = 0;
    records()
        .iter()
        .map(|r| {
            end += HEADER + r.len();
            end
        })
        .collect()
}

#[test]
fn every_truncation_keeps_exactly_the_complete_frames() {
    let log = clean_log();
    let ends = frame_ends();
    assert_eq!(*ends.last().unwrap(), log.len());
    for cut in 0..=log.len() {
        let got = recover(&*image(&log[..cut]), Path::new(DIR)).unwrap();
        let whole = ends.iter().filter(|&&e| e <= cut).count();
        assert_eq!(got.records, records()[..whole], "cut at byte {cut}");
        let valid = if whole == 0 { 0 } else { ends[whole - 1] };
        assert_eq!(got.tail_valid_len, valid as u64, "cut at byte {cut}");
        let clean = cut == valid;
        assert_eq!(got.stop_reason == StopReason::Clean, clean, "cut at {cut}");
    }
}

#[test]
fn every_single_bit_flip_drops_that_frame_and_everything_after() {
    let log = clean_log();
    let ends = frame_ends();
    for bit in 0..log.len() * 8 {
        let mut damaged = log.clone();
        damaged[bit / 8] ^= 1 << (bit % 8);
        let got = recover(&*image(&damaged), Path::new(DIR)).unwrap();
        let hit = ends.iter().position(|&e| bit / 8 < e).unwrap();
        assert_eq!(got.records, records()[..hit], "flipped bit {bit}");
        assert_ne!(got.stop_reason, StopReason::Clean, "flipped bit {bit}");
    }
}

#[test]
fn a_zero_filled_tail_is_discarded_and_the_database_still_opens() {
    let log = clean_log();
    for zeros in [1, 7, 8, 9, 64, 4096] {
        let mut padded = log.clone();
        padded.resize(log.len() + zeros, 0);
        let got = recover(&*image(&padded), Path::new(DIR)).unwrap();
        assert_eq!(got.records, records(), "{zeros} zero bytes");
        assert_eq!(got.tail_valid_len, log.len() as u64);
    }

    let fs = Arc::new(SimFs::with_seed(3));
    let dir = Path::new("/db");
    let wal = Path::new("/db/00000000000000000001.wal");
    drop(Db::open_on(fs.clone(), dir, Options::default()).unwrap());
    fs.append(wal, &[0; 64]).unwrap();
    fs.sync_file(wal).unwrap();
    let db =
        Db::open_on(fs.clone(), dir, Options::default()).expect("zero tail must not block open");
    db.put(b"k", b"v").unwrap();
    drop(db);
    let db = Db::open_on(fs, dir, Options::default()).unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
}
