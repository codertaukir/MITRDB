#![allow(
    clippy::ptr_arg,
    clippy::collapsible_if,
    clippy::type_complexity,
    unused_imports
)]
use mitrdb_server::{Server, val};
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
fn probe_single_row_4core_async() {
    let n_per_thread: i64 = std::env::var("MITRDB_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5000);
    let threads: usize = std::env::var("MITRDB_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let base = std::env::var("MITRDB_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir());
    let d = base.join(format!("single4_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let (server, _) = Server::open(d.join("t.db"), d.join("t.wal"), 4096).unwrap();
    server
        .table("t")
        .sync("id int primary key, g int, name text")
        .unwrap();
    let server = Arc::new(server);

    // warmup 100 single-row
    for i in 0..100 {
        server
            .table("t")
            .insert_async(&[("id", val(9000000 + i)), ("g", val(0)), ("name", val("w"))])
            .unwrap();
    }

    let start = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let srv = Arc::clone(&server);
        handles.push(std::thread::spawn(move || {
            let tbl = srv.table("t");
            let mut lats = Vec::with_capacity(n_per_thread as usize);
            for i in 0..n_per_thread {
                let id = (tid as i64) * 1_000_000 + i;
                let t0 = Instant::now();
                tbl.insert_async(&[("id", val(id)), ("g", val(tid as i64)), ("name", val("x"))])
                    .unwrap();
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
    let total_rows = all.len() as f64;
    all.sort();
    println!(
        "RESULT single_row_async 4core threads={} total_rows={} total={:?} rows_sec={:.0} avg_us={:.0} p50={:?} p90={:?} p99={:?} max={:?}",
        threads,
        total_rows as usize,
        total,
        total_rows / total.as_secs_f64(),
        total.as_micros() as f64 / total_rows,
        pct(&all, 0.5),
        pct(&all, 0.90),
        pct(&all, 0.99),
        all.last().copied().unwrap_or_default()
    );
    let _ = std::fs::remove_dir_all(&d);
}
