//! The crash-consistency stage: the heart of `accretion-db`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use accretion_db::db::{Db, Options};
use accretion_db::storage::{CrashReport, SimFs, Storage};
use accretion_db::testkit::run_crash;
use accretion_db::Durability;

const DIR: &str = "/db";

#[derive(Debug, Clone)]
enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

fn opts(durability: Durability) -> Options {
    Options {
        durability,
        memtable_size: 128,
        tier_fanout: 4,
        ..Default::default()
    }
}

/// The reference model: the key→value map a prefix of ops produces.
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn model_fold(ops: &[Op]) -> Model {
    let mut m = BTreeMap::new();
    for op in ops {
        match op {
            Op::Put(k, v) => {
                m.insert(k.clone(), v.clone());
            }
            Op::Delete(k) => {
                m.remove(k);
            }
        }
    }
    m
}

fn op_key(op: &Op) -> &[u8] {
    match op {
        Op::Put(k, _) | Op::Delete(k) => k,
    }
}

fn key_universe(ops: &[Op]) -> Vec<Vec<u8>> {
    let mut ks: Vec<Vec<u8>> = ops.iter().map(|o| op_key(o).to_vec()).collect();
    ks.sort();
    ks.dedup();
    ks
}

fn run_workload(fs: Arc<dyn Storage>, mode: Durability, ops: &[Op], acked: &AtomicUsize) {
    let db = Db::open_on(fs, Path::new(DIR), opts(mode)).expect("open db");
    for op in ops {
        match op {
            Op::Put(k, v) => db.put(k, v).expect("put"),
            Op::Delete(k) => db.delete(k).expect("delete"),
        }
        acked.fetch_add(1, Ordering::SeqCst);
    }
}

fn verify(fs: Arc<dyn Storage>, mode: Durability, ops: &[Op], acked: usize, _r: &CrashReport) {
    let db = Db::open_on(fs, Path::new(DIR), opts(mode)).expect("reopen after crash");

    let acked_model = model_fold(&ops[..acked]);
    let maybe_model = if acked < ops.len() {
        Some((op_key(&ops[acked]).to_vec(), model_fold(&ops[..=acked])))
    } else {
        None
    };

    for k in key_universe(ops) {
        let got = db.get(&k).expect("get");
        let acked_val = acked_model.get(&k).cloned();
        let allowed_maybe = match &maybe_model {
            Some((ik, mm)) if ik == &k => Some(mm.get(&k).cloned()),
            _ => None,
        };
        let touched = allowed_maybe.is_some();
        let ok = got == acked_val || allowed_maybe.is_some_and(|m| got == m);
        assert!(
            ok,
            "key {k:?} mode={mode:?} acked={acked}: got {got:?}, \
             acked-model says {acked_val:?} (in-flight touches this key: {touched})"
        );
    }

    let scanned: Vec<(Vec<u8>, Vec<u8>)> = db.scan(..).expect("scan").collect();
    assert!(
        scanned.windows(2).all(|w| w[0].0 < w[1].0),
        "scan not strictly ascending mode={mode:?}"
    );
    let universe = key_universe(ops);
    for (k, v) in &scanned {
        assert!(
            universe.contains(k),
            "phantom key {k:?} in scan mode={mode:?}"
        );
        assert_eq!(
            db.get(k).expect("get"),
            Some(v.clone()),
            "scan/get disagree on {k:?} mode={mode:?}"
        );
    }
    let scan_keys: std::collections::BTreeSet<&Vec<u8>> = scanned.iter().map(|(k, _)| k).collect();
    for k in &universe {
        let live_by_get = db.get(k).expect("get").is_some();
        assert_eq!(
            live_by_get,
            scan_keys.contains(k),
            "scan vs get liveness disagree on {k:?} mode={mode:?}"
        );
    }
}

fn canonical_ops() -> Vec<Op> {
    let mut ops = Vec::new();
    for i in 0..12u32 {
        ops.push(Op::Put(
            format!("key{i:02}").into_bytes(),
            format!("val-round0-{i:02}").into_bytes(),
        ));
    }
    for i in 0..12u32 {
        if i % 3 == 0 {
            ops.push(Op::Delete(format!("key{i:02}").into_bytes()));
        } else {
            ops.push(Op::Put(
                format!("key{i:02}").into_bytes(),
                format!("val-round1-{i:02}").into_bytes(),
            ));
        }
    }
    for i in 0..12u32 {
        if i % 3 == 0 {
            ops.push(Op::Put(
                format!("key{i:02}").into_bytes(),
                format!("val-round2-{i:02}").into_bytes(),
            ));
        }
        ops.push(Op::Put(
            format!("new{i:02}").into_bytes(),
            format!("fresh-{i:02}").into_bytes(),
        ));
    }
    ops
}

mod exhaustive {
    use super::*;

    /// The seeds swept at every crash point.
    const SEEDS: [u64; 4] = [1, 7, 42, 1234];

    fn count_workload_ops(mode: Durability) -> u64 {
        let sim = Arc::new(SimFs::with_seed(0));
        let fs: Arc<dyn Storage> = sim.clone();
        let acked = AtomicUsize::new(0);
        run_workload(fs, mode, &canonical_ops(), &acked);
        sim.op_count()
    }

    fn sweep(mode: Durability) -> u64 {
        let ops = canonical_ops();
        let n = count_workload_ops(mode);
        assert!(n > 0, "workload issued no storage ops");
        for i in 1..=n {
            for &seed in &SEEDS {
                let acked = Arc::new(AtomicUsize::new(0));
                let acked_body = Arc::clone(&acked);
                let ops_body = ops.clone();
                let ops_verify = ops.clone();
                run_crash(
                    seed,
                    i,
                    move |fs| run_workload(fs, mode, &ops_body, &acked_body),
                    move |fs, report| {
                        verify(fs, mode, &ops_verify, acked.load(Ordering::SeqCst), report)
                    },
                );
            }
        }
        n
    }

    #[test]
    fn always_zero_acked_loss_at_every_crash_point() {
        sweep(Durability::Always);
    }

    #[test]
    fn group_commit_zero_acked_loss_at_every_crash_point() {
        sweep(Durability::GroupCommit);
    }

    #[test]
    fn workload_forces_flushes_and_compaction() {
        let sim = Arc::new(SimFs::with_seed(0));
        let fs: Arc<dyn Storage> = sim.clone();
        let db = Db::open_on(fs, Path::new(DIR), opts(Durability::Always)).expect("open");
        for op in &canonical_ops() {
            match op {
                Op::Put(k, v) => db.put(k, v).unwrap(),
                Op::Delete(k) => db.delete(k).unwrap(),
            }
        }
        db.flush().unwrap();
        let v = db.debug_version();
        assert!(
            v.num_tiers() >= 2,
            "expected a compaction to build ≥2 tiers, got {} tier(s)",
            v.num_tiers()
        );
    }

    #[test]
    fn reports_crash_point_count() {
        let n = count_workload_ops(Durability::Always);
        let total = n * SEEDS.len() as u64 * 2; // × seeds × durable modes
        println!(
            "CRASH-SWEEP: N={n} distinct crash points; {} seeds (drop/torn/bit-flip); \
             2 durable modes; {total} total crash executions",
            SEEDS.len()
        );
    }
}

mod schedules {
    use super::*;
    use proptest::prelude::*;

    use proptest::test_runner::FileFailurePersistence;

    fn crash_proptest_config() -> ProptestConfig {
        let mut config = ProptestConfig::with_cases(160);
        config.failure_persistence = Some(Box::new(FileFailurePersistence::WithSource(
            "proptest-regressions",
        )));
        config
    }

    fn key_strategy() -> impl Strategy<Value = Vec<u8>> {
        proptest::collection::vec(b'a'..=b'd', 1..=2)
    }

    fn op_strategy() -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => (key_strategy(), proptest::collection::vec(any::<u8>(), 0..=6))
                .prop_map(|(k, v)| Op::Put(k, v)),
            1 => key_strategy().prop_map(Op::Delete),
        ]
    }

    fn durable_mode(pick: bool) -> Durability {
        if pick {
            Durability::Always
        } else {
            Durability::GroupCommit
        }
    }

    fn count_ops(mode: Durability, ops: &[Op]) -> u64 {
        let sim = Arc::new(SimFs::with_seed(0));
        let fs: Arc<dyn Storage> = sim.clone();
        let acked = AtomicUsize::new(0);
        run_workload(fs, mode, ops, &acked);
        sim.op_count()
    }

    proptest! {
        #![proptest_config(crash_proptest_config())]

        #[test]
        fn random_schedule_zero_acked_loss(
            ops in proptest::collection::vec(op_strategy(), 1..80),
            seed in any::<u64>(),
            crash_frac in 0.0f64..1.0,
            mode_pick in any::<bool>(),
        ) {
            let mode = durable_mode(mode_pick);

            let n = count_ops(mode, &ops);
            let crash_at = ((n as f64 * crash_frac) as u64).clamp(1, n.max(1));

            let acked = Arc::new(AtomicUsize::new(0));
            let acked_body = Arc::clone(&acked);
            let ops_body = ops.clone();
            let ops_verify = ops.clone();
            run_crash(
                seed,
                crash_at,
                move |fs| run_workload(fs, mode, &ops_body, &acked_body),
                move |fs, report| {
                    verify(fs, mode, &ops_verify, acked.load(Ordering::SeqCst), report)
                },
            );
        }
    }
}

mod regressions {
    use super::*;

    const TEAR_SEEDS: [u64; 4] = [1, 7, 42, 1234];

    fn sweep_ops(mode: Durability, ops: &[Op]) {
        let sim = Arc::new(SimFs::with_seed(0));
        let fs: Arc<dyn Storage> = sim.clone();
        let counter = AtomicUsize::new(0);
        run_workload(fs, mode, ops, &counter);
        let n = sim.op_count();
        assert!(n > 0);
        for i in 1..=n {
            for &seed in &TEAR_SEEDS {
                let acked = Arc::new(AtomicUsize::new(0));
                let acked_body = Arc::clone(&acked);
                let ops_body = ops.to_vec();
                let ops_verify = ops.to_vec();
                run_crash(
                    seed,
                    i,
                    move |fs| run_workload(fs, mode, &ops_body, &acked_body),
                    move |fs, report| {
                        verify(fs, mode, &ops_verify, acked.load(Ordering::SeqCst), report)
                    },
                );
            }
        }
    }

    fn put(k: &str, v: &str) -> Op {
        Op::Put(k.as_bytes().to_vec(), v.as_bytes().to_vec())
    }
    fn del(k: &str) -> Op {
        Op::Delete(k.as_bytes().to_vec())
    }

    fn all_durable_modes() -> [Durability; 2] {
        [Durability::Always, Durability::GroupCommit]
    }

    #[test]
    fn resurrection_across_flush() {
        let mut ops = vec![put("k", "first-value-padding")];
        for i in 0..8 {
            ops.push(put(&format!("f{i}"), "filler-value-padding"));
        }
        ops.push(del("k"));
        for i in 0..8 {
            ops.push(put(&format!("g{i}"), "filler-value-padding"));
        }
        ops.push(put("k", "final-value-padding"));
        for mode in all_durable_modes() {
            sweep_ops(mode, &ops);
        }
    }

    #[test]
    fn tombstone_shadow_through_compaction() {
        let mut ops = Vec::new();
        for round in 0..6 {
            for i in 0..4 {
                ops.push(put(&format!("k{i}"), &format!("r{round}-value-pad")));
            }
        }
        ops.push(del("k0"));
        for i in 0..4 {
            ops.push(put(&format!("x{i}"), "tail-value-padding"));
        }
        for mode in all_durable_modes() {
            sweep_ops(mode, &ops);
        }
    }

    #[test]
    fn delete_heavy_schedule() {
        let mut ops = Vec::new();
        for i in 0..10 {
            ops.push(put(&format!("d{i:02}"), "value-with-padding-x"));
        }
        for i in 0..10 {
            if i % 2 == 0 {
                ops.push(del(&format!("d{i:02}")));
            }
        }
        for mode in all_durable_modes() {
            sweep_ops(mode, &ops);
        }
    }
}

mod batches {
    use super::*;
    use accretion_db::WriteBatch;

    fn canonical_batches() -> Vec<Vec<Op>> {
        let ops = canonical_ops();
        let sizes = [3usize, 1, 4, 2, 5];
        let mut out = Vec::new();
        let mut i = 0;
        let mut s = 0;
        while i < ops.len() {
            let n = sizes[s % sizes.len()].min(ops.len() - i);
            out.push(ops[i..i + n].to_vec());
            i += n;
            s += 1;
        }
        out
    }

    fn run_batches(
        fs: Arc<dyn Storage>,
        mode: Durability,
        batches: &[Vec<Op>],
        acked: &AtomicUsize,
    ) {
        let db = Db::open_on(fs, Path::new(DIR), opts(mode)).expect("open db");
        for batch in batches {
            let mut wb = WriteBatch::new();
            for op in batch {
                match op {
                    Op::Put(k, v) => wb.put(k, v),
                    Op::Delete(k) => wb.delete(k),
                };
            }
            db.write_batch(&wb).expect("write_batch");
            acked.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn project(model: &Model, universe: &[Vec<u8>]) -> Vec<Option<Vec<u8>>> {
        universe.iter().map(|k| model.get(k).cloned()).collect()
    }

    fn verify_batches(fs: Arc<dyn Storage>, mode: Durability, batches: &[Vec<Op>], acked: usize) {
        let db = Db::open_on(fs, Path::new(DIR), opts(mode)).expect("reopen after crash");
        let all_ops: Vec<Op> = batches.iter().flatten().cloned().collect();
        let universe = key_universe(&all_ops);
        let got: Vec<Option<Vec<u8>>> = universe.iter().map(|k| db.get(k).expect("get")).collect();

        let acked_ops: Vec<Op> = batches[..acked].iter().flatten().cloned().collect();
        let without = project(&model_fold(&acked_ops), &universe);
        if got == without {
            return;
        }
        if acked < batches.len() {
            let with_ops: Vec<Op> = batches[..=acked].iter().flatten().cloned().collect();
            let with = project(&model_fold(&with_ops), &universe);
            if got == with {
                return;
            }
        }
        panic!(
            "mode={mode:?} acked={acked}: recovered state matches neither the acked batches nor \
             acked + the whole in-flight batch {:?}",
            batches.get(acked)
        );
    }

    fn count_batch_ops(mode: Durability) -> u64 {
        let sim = Arc::new(SimFs::with_seed(0));
        let fs: Arc<dyn Storage> = sim.clone();
        run_batches(fs, mode, &canonical_batches(), &AtomicUsize::new(0));
        sim.op_count()
    }

    fn sweep(mode: Durability) -> u64 {
        let batches = canonical_batches();
        let n = count_batch_ops(mode);
        assert!(n > 0, "batch workload issued no storage ops");
        for i in 1..=n {
            for &seed in &[1u64, 7, 42, 1234] {
                let acked = Arc::new(AtomicUsize::new(0));
                let acked_body = Arc::clone(&acked);
                let b_body = batches.clone();
                let b_verify = batches.clone();
                run_crash(
                    seed,
                    i,
                    move |fs| run_batches(fs, mode, &b_body, &acked_body),
                    move |fs, _report| {
                        verify_batches(fs, mode, &b_verify, acked.load(Ordering::SeqCst))
                    },
                );
            }
        }
        n
    }

    #[test]
    fn always_batches_are_all_or_nothing_at_every_crash_point() {
        sweep(Durability::Always);
    }

    #[test]
    fn group_commit_batches_are_all_or_nothing_at_every_crash_point() {
        sweep(Durability::GroupCommit);
    }

    #[test]
    fn reports_batch_crash_point_count() {
        let n = count_batch_ops(Durability::Always);
        println!(
            "BATCH-CRASH-SWEEP: {} batches; N={n} distinct crash points; 4 seeds; 2 durable modes; {} total crash executions",
            canonical_batches().len(),
            n * 4 * 2
        );
    }
}

mod writable_after_recovery {
    use super::*;

    fn write_more(fs: Arc<dyn Storage>, mode: Durability) {
        let db = Db::open_on(fs, Path::new(DIR), opts(mode)).expect("reopen after crash");
        for i in 0..40u32 {
            db.put(
                format!("post{i:02}").as_bytes(),
                format!("after-crash-{i:02}").as_bytes(),
            )
            .unwrap_or_else(|e| panic!("put {i} after recovery failed: {e}"));
        }
        db.flush().expect("flush after recovery");
        for i in 0..40u32 {
            assert_eq!(
                db.get(format!("post{i:02}").as_bytes()).unwrap(),
                Some(format!("after-crash-{i:02}").into_bytes())
            );
        }
    }

    fn sweep(mode: Durability) {
        let ops = canonical_ops();
        let sim = Arc::new(SimFs::with_seed(0));
        let fs: Arc<dyn Storage> = sim.clone();
        run_workload(fs, mode, &ops, &AtomicUsize::new(0));
        let n = sim.op_count();
        for i in 1..=n {
            for &seed in &[1u64, 7, 42, 1234] {
                let ops_body = ops.clone();
                run_crash(
                    seed,
                    i,
                    move |fs| run_workload(fs, mode, &ops_body, &AtomicUsize::new(0)),
                    move |fs, _report| write_more(fs, mode),
                );
            }
        }
    }

    #[test]
    fn always_engine_is_writable_after_every_crash_point() {
        sweep(Durability::Always);
    }

    #[test]
    fn group_commit_engine_is_writable_after_every_crash_point() {
        sweep(Durability::GroupCommit);
    }
}

mod orphan_table_after_crash {
    use super::*;
    use accretion_db::manifest::table_path;

    #[test]
    fn orphan_table_file_does_not_block_later_flushes() {
        let sim = Arc::new(SimFs::with_seed(5));
        let fs: Arc<dyn Storage> = sim.clone();
        {
            let db =
                Db::open_on(Arc::clone(&fs), Path::new(DIR), opts(Durability::Always)).unwrap();
            for i in 0..20u32 {
                db.put(format!("k{i:02}").as_bytes(), b"value-before")
                    .unwrap();
            }
            db.flush().unwrap();
        }
        let next_id = {
            let db =
                Db::open_on(Arc::clone(&fs), Path::new(DIR), opts(Durability::Always)).unwrap();
            db.debug_version().next_table_id
        };
        let orphan = table_path(Path::new(DIR), next_id);
        fs.create(&orphan).unwrap();
        fs.append(&orphan, b"half-written table from before the crash")
            .unwrap();
        fs.sync_file(&orphan).unwrap();
        fs.sync_dir(Path::new(DIR)).unwrap();

        let db = Db::open_on(fs, Path::new(DIR), opts(Durability::Always)).expect("reopen");
        for i in 0..40u32 {
            db.put(format!("n{i:02}").as_bytes(), b"value-after")
                .unwrap();
        }
        db.flush()
            .expect("flush must not trip over the orphan file");
        assert_eq!(db.get(b"k00").unwrap(), Some(b"value-before".to_vec()));
        assert_eq!(db.get(b"n39").unwrap(), Some(b"value-after".to_vec()));
    }
}

mod background_compaction {
    use super::*;

    fn bg_opts(mode: Durability) -> Options {
        Options {
            background_compaction: true,
            ..opts(mode)
        }
    }

    fn run_bg(fs: Arc<dyn Storage>, mode: Durability, ops: &[Op], acked: &AtomicUsize) {
        let db = Db::open_on(fs, Path::new(DIR), bg_opts(mode)).expect("open db");
        for op in ops {
            match op {
                Op::Put(k, v) => db.put(k, v).expect("put"),
                Op::Delete(k) => db.delete(k).expect("delete"),
            }
            acked.fetch_add(1, Ordering::SeqCst);
        }
        db.flush().expect("flush");
    }

    fn sweep(mode: Durability) -> u64 {
        let ops = canonical_ops();
        let sim = Arc::new(SimFs::with_seed(0));
        let fs: Arc<dyn Storage> = sim.clone();
        run_bg(fs, mode, &ops, &AtomicUsize::new(0));
        let n = sim.op_count();
        for i in 1..=n {
            for &seed in &[1u64, 7, 42, 1234] {
                let acked = Arc::new(AtomicUsize::new(0));
                let acked_body = Arc::clone(&acked);
                let (ops_body, ops_verify) = (ops.clone(), ops.clone());
                run_crash(
                    seed,
                    i,
                    move |fs| run_bg(fs, mode, &ops_body, &acked_body),
                    move |fs, report| {
                        verify(fs, mode, &ops_verify, acked.load(Ordering::SeqCst), report)
                    },
                );
            }
        }
        n
    }

    #[test]
    fn always_zero_acked_loss_with_background_compaction() {
        let n = sweep(Durability::Always);
        println!("BG-CRASH-SWEEP Always: N={n} crash points x 4 seeds");
    }

    #[test]
    fn group_commit_zero_acked_loss_with_background_compaction() {
        let n = sweep(Durability::GroupCommit);
        println!("BG-CRASH-SWEEP GroupCommit: N={n} crash points x 4 seeds");
    }
}
