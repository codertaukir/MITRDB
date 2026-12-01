#![allow(
    clippy::ptr_arg,
    clippy::collapsible_if,
    clippy::type_complexity,
    unused_imports
)]
use mitrdb_server::Server;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn pct(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx]
}

#[test]
fn probe_batch_4core_async() {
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
    let d = base.join(format!("batch4_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let (server, _) = Server::open(d.join("t.db"), d.join("t.wal"), 4096).unwrap();
    server
        .execute_sql_async("CREATE TABLE t (id INT PRIMARY KEY, g INT, name TEXT)")
        .unwrap();
    let server = Arc::new(server);
    // warmup 1 batch
    server
        .execute_sql_async("INSERT INTO t VALUES (9000000,0,'w')")
        .unwrap();

    let start = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..4usize {
        let srv = Arc::clone(&server);
        handles.push(std::thread::spawn(move || {
            let mut lats = Vec::with_capacity(batches as usize);
            for b in 0..batches {
                let base_id = (tid as i64) * 10_000_000 + b * batch;
                let mut sql = String::with_capacity((batch as usize) * 20 + 32);
                sql.push_str("INSERT INTO t VALUES ");
                for i in 0..batch {
                    if i > 0 {
                        sql.push(',');
                    }
                    sql.push_str(&format!("({}, {},'x')", base_id + i, tid as i64));
                }
                let t0 = Instant::now();
                srv.execute_sql_async(&sql).unwrap();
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
    let total_rows = (rows_per_thread * 4) as f64;
    all.sort();
    println!(
        "RESULT batch_async 4core threads=4 batch={} total_rows={} batches={} total={:?} rows_sec={:.0} avg_batch={:?} p50_batch={:?} p90_batch={:?} p99_batch={:?}",
        batch,
        total_rows as usize,
        all.len(),
        total,
        total_rows / total.as_secs_f64(),
        total / (all.len() as u32).max(1),
        pct(&all, 0.5),
        pct(&all, 0.90),
        pct(&all, 0.99)
    );
    let _ = std::fs::remove_dir_all(&d);
}
