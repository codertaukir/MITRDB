use mitrdb_exec::{ExecutionResult, Executor};
use mitrdb_query::{Catalog, QueryEngine};
use mitrdb_storage::buffer_pool::BufferPoolManager;
use mitrdb_storage::disk::DiskManager;
use mitrdb_storage::wal::WalManager;
use mitrdb_txn::TxnManager;
use std::sync::Arc;

fn run_sql(
    exec: &Executor,
    engine: &QueryEngine,
    catalog: &Catalog,
    txn_mgr: &TxnManager,
    sess: &mut Option<u64>,
    sql: &str,
) -> mitrdb_common::Result<ExecutionResult> {
    let plan = engine.parse_and_plan(sql)?;
    exec.execute_plan(plan, catalog, txn_mgr, sess)
}

fn wal_bytes(wal: &WalManager) -> usize {
    wal.read_all_records()
        .unwrap()
        .iter()
        .map(|r| r.serialized_size())
        .sum()
}

fn setup(
    tag: &str,
) -> (
    std::path::PathBuf,
    Arc<WalManager>,
    Arc<Catalog>,
    TxnManager,
    QueryEngine,
    Executor,
    Option<u64>,
) {
    let dir = std::env::temp_dir().join(format!("mitrdb_walgolden_{}_{}", std::process::id(), tag));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let disk = Arc::new(DiskManager::open_or_create(dir.join("test.db").as_path()).unwrap());
    let wal = Arc::new(WalManager::open_or_create(dir.join("test.wal").as_path()).unwrap());
    let bpm = Arc::new(BufferPoolManager::new(disk.clone(), 32));
    let catalog = Arc::new(Catalog::with_storage(bpm.clone(), Some(wal.clone())));
    let txn_mgr = TxnManager::with_storage(wal.clone(), bpm.clone());
    let engine = QueryEngine::new(catalog.clone());
    let exec = Executor::new();
    (dir, wal, catalog, txn_mgr, engine, exec, None)
}

#[test]
fn wal_golden_insert_500x100b() {
    let (dir, wal, catalog, txn_mgr, engine, exec, mut sess) = setup("insert");
    run_sql(
        &exec,
        &engine,
        &catalog,
        &txn_mgr,
        &mut sess,
        "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    let before = wal_bytes(&wal);
    let body = "x".repeat(100);
    for i in 0..500 {
        run_sql(
            &exec,
            &engine,
            &catalog,
            &txn_mgr,
            &mut sess,
            &format!("INSERT INTO t (id, body) VALUES ({}, '{}')", i, body),
        )
        .unwrap();
    }
    let delta = wal_bytes(&wal) - before;
    assert!(delta > 0, "WAL must grow on insert");
    // Logical: ~50B/insert for crash recovery (key record per insert).
    // Baseline 180940 = 155772 delta + 25168 Logical. Threshold keeps blowup check.
    assert!(
        delta < 210_000,
        "INSERT WAL blowup: delta={} threshold=210000 baseline=180940",
        delta
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn wal_golden_update_200x500b_1char() {
    let (dir, wal, catalog, txn_mgr, engine, exec, mut sess) = setup("update");
    run_sql(
        &exec,
        &engine,
        &catalog,
        &txn_mgr,
        &mut sess,
        "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)",
    )
    .unwrap();
    let body = "a".repeat(500);
    for i in 0..200 {
        run_sql(
            &exec,
            &engine,
            &catalog,
            &txn_mgr,
            &mut sess,
            &format!("INSERT INTO t (id, body) VALUES ({}, '{}')", i, body),
        )
        .unwrap();
    }
    let before = wal_bytes(&wal);
    let new_body = format!("b{}", "a".repeat(499));
    for i in 0..200 {
        run_sql(
            &exec,
            &engine,
            &catalog,
            &txn_mgr,
            &mut sess,
            &format!("UPDATE t SET body = '{}' WHERE id = {}", new_body, i),
        )
        .unwrap();
    }
    let delta = wal_bytes(&wal) - before;
    assert!(delta > 0, "WAL must grow on update");
    // LogicalRestore delta: ~61B/update for crash-safe undo of UPDATE in
    // multi-op txn (later split can move key, physical undo then fails).
    // Baseline 26200 physical-only was crash-unsafe. 38400 = 26200 + 200*61.
    assert!(
        delta < 40_000,
        "UPDATE WAL blowup: delta={} threshold=40000 baseline=38400",
        delta
    );
    let _ = std::fs::remove_dir_all(dir);
}
