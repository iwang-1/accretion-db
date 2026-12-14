//! Cut the power after every storage write of a small bank, reopen, and audit the books.
//!
//! Run with `cargo run --locked --release --example crash_demo`. The output is
//! deterministic; `scripts/render_demo.py` draws it as `docs/crash-demo.svg`.

use std::path::Path;
use std::sync::Arc;

use accretion_db::storage::{CrashReport, SimFs, TearMode};
use accretion_db::{Db, DbError, Options, WriteBatch};

const TRANSFERS: u64 = 20;
const OPENING: u64 = 1_000;
const SEEDS: u64 = 8;

fn options() -> Options {
    Options {
        memtable_size: 128, // tiny, so the run also flushes and compacts
        ..Options::default()
    }
}

fn receipt(n: u64) -> String {
    format!("receipt-{n:02}")
}

fn balance(db: &Db, name: &str) -> Result<u64, DbError> {
    let value = db.get(name.as_bytes())?.expect("account exists");
    Ok(String::from_utf8(value).unwrap().parse().unwrap())
}

fn transfer(db: &Db, done: u64) -> Result<(), DbError> {
    let mut batch = WriteBatch::new();
    batch
        .put(b"alice", (OPENING - 10 * done).to_string().as_bytes())
        .put(b"bob", (OPENING + 10 * done).to_string().as_bytes())
        .put(receipt(done).as_bytes(), b"paid");
    db.write_batch(&batch)
}

struct Outcome {
    acked: u64,
    recovered: u64,
    alice: u64,
    bob: u64,
    writes: u64,
    crash: Option<CrashReport>,
}

/// Run the bank, cutting the power after storage write number `cut`, if given.
fn run(seed: u64, cut: Option<u64>) -> Result<Outcome, DbError> {
    let dir = Path::new("/bank");
    let fs = Arc::new(SimFs::with_seed(seed));
    let db = Db::open_on(fs.clone(), dir, options())?;
    transfer(&db, 0)?; // opening balances, durable before the power can fail
    let opened = fs.op_count();
    if let Some(cut) = cut {
        fs.arm_crash_after(opened + cut);
    }

    // `acked` counts transfers whose write call returned Ok to us.
    let mut acked = 0;
    while acked < TRANSFERS && transfer(&db, acked + 1).is_ok() {
        acked += 1;
    }
    let writes = fs.op_count() - opened;
    drop(db);
    fs.resume();

    let db = Db::open_on(fs.clone(), dir, options())?;
    let (alice, bob) = (balance(&db, "alice")?, balance(&db, "bob")?);
    // The receipts must tell the same story as the balances.
    let recovered = (OPENING - alice) / 10;
    for n in 0..=TRANSFERS {
        assert_eq!(db.get(receipt(n).as_bytes())?.is_some(), n <= recovered);
    }
    Ok(Outcome {
        acked,
        recovered,
        alice,
        bob,
        writes,
        crash: fs.last_report(),
    })
}

fn damage(crash: &CrashReport) -> String {
    let Some(path) = &crash.torn_path else {
        return "nothing unsynced".into();
    };
    let file = path.extension().unwrap().to_string_lossy();
    match crash.tear_mode {
        TearMode::Drop => format!("{file}: lost all {} B", crash.tail_len),
        TearMode::Truncate => format!("{file}: kept {}/{} B", crash.tail_kept, crash.tail_len),
        TearMode::BitFlip => format!("{file}: 1 bit flipped"),
    }
}

fn main() -> Result<(), DbError> {
    let writes = run(0, None)?.writes;
    println!("{TRANSFERS} transfers of 10 from alice to bob, one WriteBatch each.");
    println!("The clean run makes {writes} storage writes. Cut the power after each one.\n");
    println!("seed cut  damage to unsynced data  acked  recovered  alice+bob");

    let (mut crashes, mut lost, mut torn, mut extra) = (0, 0, 0, 0);
    let mut shown = Vec::new();
    for seed in 0..SEEDS {
        for cut in 1..=writes {
            let o = run(seed, Some(cut))?;
            crashes += 1;
            lost += u64::from(o.recovered < o.acked);
            torn += u64::from(o.alice + o.bob != 2 * OPENING);
            extra += u64::from(o.recovered > o.acked);
            assert!(o.recovered <= o.acked + 1, "recovered a write never issued");

            // Show the first example of each kind of damage, and one commit
            // that reached disk before the writer heard back.
            let crash = o.crash.expect("the armed crash fired");
            let kind = (
                crash.torn_path.is_some().then_some(crash.tear_mode as u8),
                o.recovered > o.acked,
            );
            if o.acked > 0 && !shown.contains(&kind) && shown.len() < 6 {
                shown.push(kind);
                println!(
                    "{seed:>4} {cut:>3}  {:<23} {:>5}  {:>9}  {}+{}",
                    damage(&crash),
                    o.acked,
                    o.recovered,
                    o.alice,
                    o.bob
                );
            }
        }
    }

    println!("\n{crashes} power cuts ({writes} cut points x {SEEDS} seeds):");
    println!("  {lost} lost an acknowledged transfer");
    println!("  {torn} left the books unbalanced");
    println!("  {extra} kept the one transfer in flight, which is allowed");
    assert_eq!((lost, torn), (0, 0));
    Ok(())
}
