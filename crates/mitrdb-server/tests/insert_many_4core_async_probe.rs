#![allow(
    clippy::ptr_arg,
    clippy::collapsible_if,
    clippy::type_complexity,
    unused_imports
)]
use mitrdb_server::{Server, val};
use std::sync::Arc;
use std::time::{Duration, Instant};
fn pct(s: &[Duration], p: f64) -> Duration {
    if s.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((s.len() as f64 - 1.0) * p).round() as usize;
    s[idx]
}
#[test]
fn probe_many_4core_async() {
    let rows_per_thread: i64 = std::env::var("MITRDB_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20000);
    let batch: i64 = std::env::var("MITRDB_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(500);
    let batches = rows_per_thread / batch;
    let base = std::env::var("MITRDB_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir());
    let d = base.join(format!("many4_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let (server, _) = Server::open(d.join("t.db"), d.join("t.wal"), 4096).unwrap();
    server
        .table("t")
        .sync("id int primary key, g int, name text")
        .unwrap();
    let server = Arc::new(server);
    for i in 0..100 {
        server
            .table("t")
            .insert(&[("id", val(9000000 + i)), ("g", val(0)), ("name", val("w"))])
            .unwrap();
    }
    let prof0 = mitrdb_observe::profile_snapshot();
    let m0 = server.metrics_snapshot();
    let start = Instant::now();
    let mut handles = Vec::new();
    let nthreads: usize = std::env::var("MITRDB_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    for tid in 0..nthreads {
        let srv = Arc::clone(&server);
        handles.push(std::thread::spawn(move || {
            let tbl = srv.table("t");
            let mut lats = Vec::with_capacity(batches as usize);
            for b in 0..batches {
                let base_id = (tid as i64) * 10_000_000 + b * batch;
                let mut rows = Vec::with_capacity(batch as usize);
                for i in 0..batch {
                    rows.push(vec![val(base_id + i), val(tid as i64), val("x")]);
                }
                let t0 = Instant::now();
                tbl.insert_many_async(&rows).unwrap();
                lats.push(t0.elapsed());
            }
            lats
        }));
    }
    let mut all: Vec<Duration> = Vec::new();
    for h in handles {
        all.extend(h.join().unwrap());
    }
    let total = start.elapsed();
    let total_rows = (rows_per_thread * nthreads as i64) as f64;
    all.sort();
    println!(
        "RESULT many_async 4core threads=4 batch={} total_rows={} batches={} total={:?} rows_sec={:.0} p50_batch={:?} p90_batch={:?} p99_batch={:?}",
        batch,
        total_rows as usize,
        all.len(),
        total,
        total_rows / total.as_secs_f64(),
        pct(&all, 0.5),
        pct(&all, 0.90),
        pct(&all, 0.99)
    );
    let prof1 = mitrdb_observe::profile_snapshot();
    let m1 = server.metrics_snapshot();
    let delta = prof1.delta_since(prof0);
    println!(
        "METRICS txn_mutex_wait_ms={:.1} wal_flush_lock_wait_ms={:.1} wal_sync_ms={:.1} btree_root_wait_ms={:.1} wal_appends={} txns_committed={}",
        (m1.txn_mutex_wait_total_ns - m0.txn_mutex_wait_total_ns) as f64 / 1e6,
        (m1.wal_flush_lock_wait_total_ns - m0.wal_flush_lock_wait_total_ns) as f64 / 1e6,
        (m1.wal_sync_total_ns - m0.wal_sync_total_ns) as f64 / 1e6,
        (m1.btree_root_wait_total_ns - m0.btree_root_wait_total_ns) as f64 / 1e6,
        m1.wal_appends - m0.wal_appends,
        m1.txns_committed - m0.txns_committed
    );
    for (idx, name) in [
        (5, "WalAppend"),
        (6, "WalFlush"),
        (7, "LockAcquire"),
        (9, "TxnMutexWait"),
        (10, "BtreeMutation"),
        (12, "BtreeTraversal"),
        (16, "BufferPoolFetch"),
        (22, "LockMutexWait"),
        (24, "LockBookkeeping"),
    ] {
        let d = delta.phases[idx];
        println!(
            "PROFILE {} count={} total_ms={:.1} max_ms={:.3}",
            name,
            d.count,
            d.total_ns as f64 / 1e6,
            d.max_ns as f64 / 1e6
        );
    }
    let _ = std::fs::remove_dir_all(&d);
}
