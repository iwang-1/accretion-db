//! Read visibility across batch publication, memtable rollover and file reclamation.

use std::ops::Bound::{Excluded, Included};
use std::path::Path;
use std::sync::{Arc, Barrier};

use accretion_db::manifest::table_path;
use accretion_db::sstable::SsTableError;
use accretion_db::{Db, DbError, Durability, Options, SimFs, Storage, WriteBatch};

fn fixture(background_compaction: bool) -> (Db, Arc<SimFs>) {
    let fs = Arc::new(SimFs::with_seed(71));
    let db = Db::open_on(
        fs.clone(),
        Path::new("/db"),
        Options {
            tier_fanout: 2,
            background_compaction,
            ..Options::default()
        },
    )
    .unwrap();
    (db, fs)
}

#[test]
fn snapshots_and_unstarted_streams_pin_only_the_versions_they_need() {
    for background in [false, true] {
        let (db, fs) = fixture(background);
        db.put(b"a", b"on disk").unwrap();
        db.put(b"b", b"soon deleted").unwrap();
        db.put(b"c", b"soon overwritten").unwrap();
        db.flush().unwrap();
        let first = table_path(Path::new("/db"), db.debug_version().tiers[0][0].id);

        db.delete(b"b").unwrap();
        db.put(b"c", b"in memory").unwrap();
        db.put(b"d", b"live").unwrap();
        let view = db.snapshot();
        let stream = db.scan_stream(..).unwrap();

        for i in 0..9u8 {
            db.put(b"a", &[i]).unwrap();
            db.put(b"b", b"back").unwrap();
            db.delete(b"c").unwrap();
            db.put(b"e", b"new").unwrap();
            db.flush().unwrap();
        }

        assert_eq!(db.get(b"a").unwrap(), Some(vec![8]));
        assert_eq!(view.get(b"a").unwrap(), Some(b"on disk".to_vec()));
        assert_eq!(view.get(b"b").unwrap(), None);
        assert_eq!(view.get(b"c").unwrap(), Some(b"in memory".to_vec()));
        assert_eq!(view.get(b"e").unwrap(), None);

        let expected = vec![
            (b"a".to_vec(), b"on disk".to_vec()),
            (b"c".to_vec(), b"in memory".to_vec()),
            (b"d".to_vec(), b"live".to_vec()),
        ];
        assert_eq!(view.scan(..).unwrap().collect::<Vec<_>>(), expected);
        let bounds = (Excluded(b"a".to_vec()), Included(b"c".to_vec()));
        let rows = view
            .scan_stream(bounds)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows, expected[1..2]);

        drop(view);
        db.put(b"f", b"keep collecting").unwrap();
        db.flush().unwrap();
        fs.open(&first).expect("the stream still pins its SSTables");
        assert_eq!(stream.collect::<Result<Vec<_>, _>>().unwrap(), expected);

        db.put(b"g", b"release").unwrap();
        db.flush().unwrap();
        assert!(
            fs.open(&first).is_err(),
            "the next install should reclaim the old file"
        );
    }
}

#[test]
fn late_crc_failure_is_visible_once_and_outside_ranges_are_not_read() {
    let (db, fs) = fixture(false);
    for i in 1..=3u8 {
        db.put(&[i], &[i; 8192]).unwrap(); // one entry per block
    }
    db.flush().unwrap();
    let path = table_path(Path::new("/db"), db.debug_version().tiers[0][0].id);
    fs.write_at(&path, 8192 + 64, &[99]).unwrap(); // inside block two

    let mut scan = db.scan_stream(..).unwrap();
    assert_eq!(scan.next().unwrap().unwrap(), (vec![1], vec![1; 8192]));
    assert!(matches!(
        scan.next(),
        Some(Err(DbError::SsTable(SsTableError::Corrupt(_))))
    ));
    assert!(
        scan.next().is_none(),
        "do not yield block three after a gap"
    );
    assert!(scan.next().is_none());
    assert!(
        db.scan(..).is_err(),
        "eager callers must learn about the error upfront"
    );
    assert_eq!(db.scan(..vec![2]).unwrap().count(), 1);
    assert_eq!(db.scan(vec![3]..).unwrap().count(), 1);
    assert!(db.scan(..=vec![2]).is_err());
}

#[test]
fn empty_and_inverted_ranges_are_empty_for_every_read_path() {
    let (db, _) = fixture(false);
    db.put(b"a", b"x").unwrap();
    db.flush().unwrap();
    db.put(b"b", b"y").unwrap();
    let view = db.snapshot();
    for bounds in [
        (Excluded(b"a".to_vec()), Excluded(b"a".to_vec())),
        (Included(b"b".to_vec()), Excluded(b"b".to_vec())),
        (Included(b"z".to_vec()), Included(b"a".to_vec())),
    ] {
        assert_eq!(db.scan(bounds.clone()).unwrap().count(), 0);
        assert_eq!(view.scan(bounds.clone()).unwrap().count(), 0);
        assert!(db.scan_stream(bounds.clone()).unwrap().next().is_none());
        assert!(view.scan_stream(bounds).unwrap().next().is_none());
    }
}

#[test]
fn readers_never_see_a_torn_batch_during_writes_and_compaction() {
    let db = Db::open_sim(
        "/concurrent",
        9,
        Options {
            durability: Durability::GroupCommit,
            background_compaction: true,
            tier_fanout: 3,
            memtable_size: 2048,
        },
    )
    .unwrap();
    const WIDTH: u8 = 48;
    let write = |epoch: u16| {
        let mut batch = WriteBatch::new();
        for key in 0..WIDTH {
            batch.put(&[key], &epoch.to_be_bytes());
        }
        db.write_batch(&batch).unwrap();
    };
    write(0);
    let start = Barrier::new(5);
    std::thread::scope(|scope| {
        for writer in 0..4 {
            let start = &start;
            let write = &write;
            scope.spawn(move || {
                start.wait();
                for i in 1..=100 {
                    write(writer * 100 + i);
                }
            });
        }
        start.wait();
        for _ in 0..400 {
            let view = db.snapshot();
            let expected = view.get(&[0]).unwrap().unwrap();
            assert_eq!(view.get(&[WIDTH - 1]).unwrap().unwrap(), expected);
            let mut seen = 0;
            for row in view.scan_stream(..).unwrap() {
                let (key, value) = row.unwrap();
                assert_eq!(key, [seen]);
                assert_eq!(value, expected);
                seen += 1;
            }
            assert_eq!(seen, WIDTH);
        }
    });
    db.flush().unwrap();
    assert_eq!(db.scan(..).unwrap().count(), WIDTH as usize);
}
