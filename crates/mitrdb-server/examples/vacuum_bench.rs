use std::env;
use std::path::Path;
use std::time::Instant;

use mitrdb_server::{ExecutionResult, Server};

fn count_rows(server: &Server) -> Result<usize, Box<dyn std::error::Error>> {
    match server.execute_sql("SELECT * FROM bench_vac;")? {
        ExecutionResult::Rows { rows, .. } => Ok(rows.len()),
        _ => Ok(0),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let db_path = args.get(1).map(|s| s.as_str()).unwrap_or("test_vac.db");
    let wal_path = args.get(2).map(|s| s.as_str()).unwrap_or("test_vac.wal");
    let total_rows: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(5_000);
    let delete_rows: usize = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(2_000);
    let pool_size: usize = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(4096);

    if Path::new(db_path).exists() || Path::new(wal_path).exists() {
        return Err("Database or WAL path already exists. Use fresh paths.".into());
    }

    println!("============================================================");
    println!("             MITRDB VACUUM PERFORMANCE BENCHMARK            ");
    println!("============================================================");
    println!(" Rows: {total_rows} | Delete: {delete_rows} | Buffer Pool: {pool_size} frames");

    let (server, _) = Server::open(db_path, wal_path, pool_size)?;
    server.start()?;

    server.execute_sql("CREATE TABLE bench_vac (id INT PRIMARY KEY, val INT);")?;

    // 1. Insert Phase
    println!("\n[Stage 1] Inserting {total_rows} rows in batch...");
    let t_insert_start = Instant::now();
    server.execute_sql("BEGIN;")?;
    for id in 1..=total_rows {
        server.execute_sql(&format!(
            "INSERT INTO bench_vac VALUES ({id}, {});",
            id * 10
        ))?;
    }
    server.execute_sql("COMMIT;")?;
    let t_insert_elapsed = t_insert_start.elapsed();
    let count_after_insert = count_rows(&server)?;
    println!("  -> Rows after insert: {count_after_insert} (expected {total_rows})");
    println!(
        "  -> Completed in {:.3}s ({:.2} rows/sec)",
        t_insert_elapsed.as_secs_f64(),
        total_rows as f64 / t_insert_elapsed.as_secs_f64()
    );

    // Baseline Clean Scan
    let t_base_scan = Instant::now();
    let _ = server.execute_sql("SELECT * FROM bench_vac;")?;
    let base_scan_elapsed = t_base_scan.elapsed();
    println!(
        "  -> Baseline scan latency (clean): {:.3}ms",
        base_scan_elapsed.as_secs_f64() * 1000.0
    );

    // 2. Churn / Delete Phase (Generating dead tuples)
    println!("\n[Stage 2] Deleting {delete_rows} rows (generating dead tombstones)...");
    let t_del_start = Instant::now();
    server.execute_sql("BEGIN;")?;
    server.execute_sql(&format!("DELETE FROM bench_vac WHERE id <= {delete_rows};"))?;
    server.execute_sql("COMMIT;")?;
    let t_del_elapsed = t_del_start.elapsed();
    println!(
        "  -> Deleted in {:.3}s ({:.2} deletes/sec)",
        t_del_elapsed.as_secs_f64(),
        delete_rows as f64 / t_del_elapsed.as_secs_f64()
    );

    // Bloated Scan
    let t_bloat_scan = Instant::now();
    let _ = server.execute_sql("SELECT * FROM bench_vac;")?;
    let bloat_scan_elapsed = t_bloat_scan.elapsed();
    println!(
        "  -> Bloated scan latency (with dead tuples): {:.3}ms (+{:.1}%)",
        bloat_scan_elapsed.as_secs_f64() * 1000.0,
        ((bloat_scan_elapsed.as_secs_f64() - base_scan_elapsed.as_secs_f64())
            / base_scan_elapsed.as_secs_f64())
            * 100.0
    );

    // 3. VACUUM Phase
    println!("\n[Stage 3] Executing server.vacuum()...");
    let m_before = server.metrics_snapshot();
    let t_vac_start = Instant::now();
    let rep = server.vacuum();
    let t_vac_elapsed = t_vac_start.elapsed();
    let m_after = server.metrics_snapshot();

    println!(
        "  -> VACUUM completed in {:.3}ms",
        t_vac_elapsed.as_secs_f64() * 1000.0
    );
    println!("  -> Versions pruned: {}", rep.versions_pruned);
    println!(
        "  -> Active MVCC keys remaining: {}",
        server.txn_manager().mvcc_key_count()
    );
    println!(
        "  -> Active MVCC versions remaining: {}",
        server.txn_manager().mvcc_version_count()
    );
    let count_after_vacuum = count_rows(&server)?;
    println!(
        "  -> Rows after VACUUM: {count_after_vacuum} (expected {})",
        total_rows - delete_rows
    );

    // 4. Post-Vacuum Scan Phase
    let t_post_scan = Instant::now();
    let _ = server.execute_sql("SELECT * FROM bench_vac;")?;
    let post_scan_elapsed = t_post_scan.elapsed();
    println!(
        "\n[Stage 4] Post-Vacuum scan latency: {:.3}ms",
        post_scan_elapsed.as_secs_f64() * 1000.0
    );

    println!("\n[Stage 5] Re-inserting {delete_rows} rows after VACUUM...");
    let prof_before_stage5 = mitrdb_observe::profile_snapshot();
    let t_reinsert_start = Instant::now();
    server.execute_sql("BEGIN;")?;
    let mut t_batch_start = Instant::now();
    let mut batch_start = total_rows + 1;
    while batch_start <= total_rows + delete_rows {
        let batch_end = (batch_start + 999).min(total_rows + delete_rows);
        let mut sql = String::from("INSERT INTO bench_vac VALUES ");
        for (i, id) in (batch_start..=batch_end).enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!("({}, {})", id, id * 10));
        }
        sql.push(';');
        server.execute_sql(&sql)?;
        if (batch_end - total_rows).is_multiple_of(10000) {
            println!(
                "    -> Re-inserted {} / {} in {:.3}s",
                batch_end - total_rows,
                delete_rows,
                t_batch_start.elapsed().as_secs_f64()
            );
            t_batch_start = Instant::now();
        }
        batch_start = batch_end + 1;
    }
    server.execute_sql("COMMIT;")?;
    let t_reinsert_elapsed = t_reinsert_start.elapsed();
    println!(
        "  -> Re-inserted in {:.3}s ({:.2} rows/sec)",
        t_reinsert_elapsed.as_secs_f64(),
        delete_rows as f64 / t_reinsert_elapsed.as_secs_f64()
    );
    let prof_after = mitrdb_observe::profile_snapshot();
    let prof = prof_after.delta_since(prof_before_stage5);
    println!("  -> STAGE 5 ONLY PROFILE (re-insert only):");
    let names = [
        "ParsePlan",
        "PlanExec",
        "InsertExec",
        "TxnPut",
        "TxnCommit",
        "WalAppend",
        "WalFlush",
        "LockAcquire",
        "MvccWait",
        "TxnWait",
        "BtreeMut",
        "VerChain",
        "BtreeTrav",
        "BtreePageWrite",
        "LeafSplit",
        "InternalSplit",
        "BufFetch",
        "BufDiskRead",
        "SplitMid",
        "SplitAlloc",
        "SplitRedist",
        "SplitParent",
        "LockMutex",
        "LockScan",
        "LockBook",
        "LockCond",
        "BufNewPage",
        "BufVictim",
        "BufDiskAlloc",
        "BufUnpin",
    ];
    println!("  -> PROFILE (phase: count total_ms avg_us):");
    for (i, d) in prof.phases.iter().enumerate() {
        if d.count > 0 {
            println!(
                "     {:<15} count={} total={:.1}ms avg={:.1}us max={:.1}us",
                names[i],
                d.count,
                d.total_ns as f64 / 1_000_000.0,
                d.total_ns as f64 / d.count as f64 / 1000.0,
                d.max_ns as f64 / 1000.0
            );
        }
    }
    let count_after_reinsert = count_rows(&server)?;
    println!("  -> Rows after re-insert: {count_after_reinsert} (expected {total_rows})");
    println!("\n================== BENCHMARK SUMMARY ==================");
    println!(
        "  Baseline Scan (Clean):       {:.3}ms",
        base_scan_elapsed.as_secs_f64() * 1000.0
    );
    println!(
        "  Bloated Scan (Dead Tuples):  {:.3}ms",
        bloat_scan_elapsed.as_secs_f64() * 1000.0
    );
    println!(
        "  VACUUM Execution Time:       {:.3}ms",
        t_vac_elapsed.as_secs_f64() * 1000.0
    );
    println!(
        "  Post-VACUUM Scan:            {:.3}ms",
        post_scan_elapsed.as_secs_f64() * 1000.0
    );
    println!("  Versions Cleaned:            {}", rep.versions_pruned);
    println!(
        "  Buffer Pool Hits:            {}",
        m_after.buffer_hits.saturating_sub(m_before.buffer_hits)
    );
    println!("=======================================================");

    Ok(())
}
