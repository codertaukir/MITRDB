#![allow(
    clippy::ptr_arg,
    clippy::collapsible_if,
    clippy::type_complexity,
    unused_imports
)]
use mitrdb_server::Server;
use std::sync::Arc;
use std::time::Instant;
#[test]
fn probe_batch_scale() {
    let rows_per_thread: i64 = std::env::var("MITRDB_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20000);
    let batch: i64 = std::env::var("MITRDB_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(500);
    let threads: usize = std::env::var("MITRDB_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let separate: bool = std::env::var("MITRDB_SEPARATE").ok().as_deref() == Some("1");
    let batches = rows_per_thread / batch;
    let base = std::env::var("MITRDB_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir());
    let d = base.join(format!(
        "scale_{}_{}_{}",
        std::process::id(),
        threads,
        separate as u8
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let (server, _) = Server::open(d.join("t.db"), d.join("t.wal"), 4096).unwrap();
    if separate {
        for i in 0..threads {
            server
                .execute_sql(&format!(
                    "CREATE TABLE t{} (id INT PRIMARY KEY, g INT, name TEXT)",
                    i
                ))
                .unwrap();
        }
    } else {
        server
            .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, g INT, name TEXT)")
            .unwrap();
    }
    let server = Arc::new(server);
    let start = Instant::now();
    let mut handles = Vec::new();
    for tid in 0..threads {
        let srv = Arc::clone(&server);
        handles.push(std::thread::spawn(move || {
            let tbl = if separate {
                format!("t{}", tid)
            } else {
                "t".to_string()
            };
            for b in 0..batches {
                let base_id = (tid as i64) * 10_000_000 + b * batch;
                let mut sql = String::with_capacity((batch as usize) * 20 + 32);
                sql.push_str(&format!("INSERT INTO {} VALUES ", tbl));
                for i in 0..batch {
                    if i > 0 {
                        sql.push(',');
                    }
                    sql.push_str(&format!("({}, {},'x')", base_id + i, tid as i64));
                }
                srv.execute_sql(&sql).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let total = start.elapsed();
    let total_rows = (rows_per_thread as usize * threads) as f64;
    println!(
        "RESULT scale threads={} separate={} batch={} total_rows={} total={:?} rows_sec={:.0}",
        threads,
        separate as u8,
        batch,
        total_rows as usize,
        total,
        total_rows / total.as_secs_f64()
    );
    let _ = std::fs::remove_dir_all(&d);
}
