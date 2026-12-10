//! Crash-harness skeleton test.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use accretion_db::testkit::{count_ops, crash_sweep, run_crash};
use accretion_db::Storage;

/// One CRC-framed record: `[payload_len: u32 LE][crc32(payload): u32 LE][payload]`,
/// where `payload = [key_len: u32 LE][key][value]`.
const LEN_SZ: usize = 4;
const CRC_SZ: usize = 4;

fn encode_frame(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(LEN_SZ + key.len() + value.len());
    payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(value);

    let crc = crc32fast::hash(&payload);
    let mut frame = Vec::with_capacity(LEN_SZ + CRC_SZ + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

struct ToyStore {
    fs: Arc<dyn Storage>,
    log: PathBuf,
}

impl ToyStore {
    fn open(fs: Arc<dyn Storage>, dir: &Path) -> (Self, BTreeMap<Vec<u8>, Vec<u8>>) {
        let log = dir.join("toy.log");
        if fs.open(&log).is_err() {
            fs.create(&log).expect("create log");
            fs.sync_file(&log).expect("sync new log");
            fs.sync_dir(dir).expect("sync dir");
        }
        let recovered = Self::recover(&fs, &log);
        (ToyStore { fs, log }, recovered)
    }

    fn recover(fs: &Arc<dyn Storage>, log: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut map = BTreeMap::new();
        let len = fs.len(log).unwrap_or(0);
        let mut off: u64 = 0;
        loop {
            let mut header = [0u8; LEN_SZ + CRC_SZ];
            if off + header.len() as u64 > len {
                break; // torn / no more frames
            }
            let n = fs.read_at(log, off, &mut header).expect("read header");
            if n < header.len() {
                break;
            }
            let payload_len = u32::from_le_bytes(header[..LEN_SZ].try_into().unwrap()) as usize;
            let want_crc = u32::from_le_bytes(header[LEN_SZ..].try_into().unwrap());

            let payload_off = off + header.len() as u64;
            if payload_off + payload_len as u64 > len {
                break; // torn payload
            }
            let mut payload = vec![0u8; payload_len];
            let n = fs
                .read_at(log, payload_off, &mut payload)
                .expect("read payload");
            if n < payload_len || crc32fast::hash(&payload) != want_crc {
                break; // torn or corrupt: stop, discard rest
            }

            if payload.len() < LEN_SZ {
                break;
            }
            let klen = u32::from_le_bytes(payload[..LEN_SZ].try_into().unwrap()) as usize;
            if LEN_SZ + klen > payload.len() {
                break;
            }
            let key = payload[LEN_SZ..LEN_SZ + klen].to_vec();
            let value = payload[LEN_SZ + klen..].to_vec();
            map.insert(key, value);

            off = payload_off + payload_len as u64;
        }
        map
    }

    fn put(&self, key: &[u8], value: &[u8]) {
        let frame = encode_frame(key, value);
        self.fs.append(&self.log, &frame).expect("append frame");
        self.fs.sync_file(&self.log).expect("sync frame");
    }
}

#[test]
fn count_ops_matches_workload() {
    let n = count_ops(1, |fs| {
        let dir = PathBuf::from("/db");
        let (store, recovered) = ToyStore::open(fs, &dir);
        assert!(recovered.is_empty());
        store.put(b"a", b"1");
        store.put(b"b", b"2");
    });
    assert_eq!(n, 7);
}

#[test]
fn crash_sweep_is_prefix_consistent() {
    let keys: &[(&[u8], &[u8])] = &[
        (b"alpha", b"one"),
        (b"bravo", b"two"),
        (b"charlie", b"three"),
        (b"delta", b"four"),
    ];

    let body = |fs: Arc<dyn Storage>| {
        let dir = PathBuf::from("/db");
        let (store, _) = ToyStore::open(fs, &dir);
        for (k, v) in keys {
            store.put(k, v);
        }
    };

    let verify = |fs: Arc<dyn Storage>, _report: &_| {
        let dir = PathBuf::from("/db");
        let (_store, recovered) = ToyStore::open(fs, &dir);
        let mut expected = recovered.len();
        for (k, v) in keys.iter().take(recovered.len()) {
            assert_eq!(
                recovered.get(*k).map(Vec::as_slice),
                Some(*v),
                "recovered key {:?} has wrong or missing value",
                k
            );
            expected -= 1;
        }
        assert_eq!(expected, 0, "recovered set was not a clean prefix");
    };

    let n = crash_sweep(42, body, verify);
    assert_eq!(n, 11);
}

#[test]
fn acked_put_survives_crash() {
    run_crash(
        7,
        5,
        |fs| {
            let dir = PathBuf::from("/db");
            let (store, _) = ToyStore::open(fs, &dir);
            store.put(b"survivor", b"payload");
        },
        |fs, _report| {
            let dir = PathBuf::from("/db");
            let (_store, recovered) = ToyStore::open(fs, &dir);
            assert_eq!(
                recovered.get(b"survivor".as_slice()).map(Vec::as_slice),
                Some(b"payload".as_slice()),
                "an acked put must survive a post-sync crash"
            );
        },
    );
}

#[test]
fn unacked_put_never_half_applies() {
    run_crash(
        11,
        4,
        |fs| {
            let dir = PathBuf::from("/db");
            let (store, _) = ToyStore::open(fs, &dir);
            store.put(b"maybe", b"lost");
        },
        |fs, _report| {
            let dir = PathBuf::from("/db");
            let (_store, recovered) = ToyStore::open(fs, &dir);
            match recovered.get(b"maybe".as_slice()) {
                None => {}
                Some(v) => assert_eq!(v.as_slice(), b"lost"),
            }
            assert!(recovered.len() <= 1);
        },
    );
}
