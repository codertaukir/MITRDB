use mitrdb_server::{Error, ExecutionResult, Server, val};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

fn temp_dir(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("mitrdb_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn concurrent_ddl_and_dml_sessions_preserve_catalog_and_data_integrity() {
    let dir = temp_dir("concurrent_ddl_dml");
    let (srv, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 256).unwrap();
    let srv = Arc::new(srv);

    srv.execute_sql(
        "CREATE TABLE dml_items (id INT PRIMARY KEY, grp INT NOT NULL, label TEXT NOT NULL)",
    )
    .unwrap();
    for i in 0..100i64 {
        srv.execute_sql_params(
            "INSERT INTO dml_items VALUES ($1, $2, $3)",
            &[val(i), val(i % 10), val(format!("seed-{i}"))],
        )
        .unwrap();
    }

    let dml_workers = 10usize;
    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(dml_workers + 2));
    let mut handles = Vec::new();

    // 10 DML workers running explicit transactions concurrently with DDL
    for w in 0..dml_workers as i64 {
        let srv = Arc::clone(&srv);
        let stop = Arc::clone(&stop);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let sid = srv.create_session();
            barrier.wait();
            let mut seq = 0i64;
            while !stop.load(Ordering::Acquire) && seq < 40 {
                let id = (w + 1) * 100_000 + seq;
                match srv.execute_in_session(sid, "BEGIN") {
                    Ok(_) => {}
                    Err(Error::WriteConflict(_)) | Err(Error::LockTimeout) => {
                        std::thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(e) => panic!("BEGIN failed: {e:?}"),
                }
                let step = srv
                    .execute_sql_params_in_session(
                        sid,
                        "INSERT INTO dml_items VALUES ($1, $2, $3)",
                        &[val(id), val(w), val(format!("w{w}-{seq}"))],
                    )
                    .and_then(|_| {
                        srv.execute_sql_params_in_session(
                            sid,
                            "UPDATE dml_items SET label = $1 WHERE id = $2",
                            &[val(format!("updated-{w}-{seq}")), val(id)],
                        )
                    })
                    .and_then(|_| srv.execute_in_session(sid, "COMMIT"));

                match step {
                    Ok(_) => {
                        let res = match srv.execute_sql_params_in_session(
                            sid,
                            "SELECT id, grp FROM dml_items WHERE grp = $1 LIMIT $2 OFFSET $3",
                            &[val(w), val(5), val(0)],
                        ) {
                            Ok(r) => r,
                            Err(Error::LockTimeout) | Err(Error::WriteConflict(_)) => {
                                // Row already committed, SELECT was only verification: count it.
                                std::thread::sleep(Duration::from_millis(2));
                                seq += 1;
                                continue;
                            }
                            Err(e) => panic!("SELECT after COMMIT failed: {e:?}"),
                        };
                        match res {
                            ExecutionResult::Rows { rows, .. } => assert!(!rows.is_empty()),
                            other => panic!("unexpected query result: {other:?}"),
                        }
                        seq += 1;
                    }
                    Err(Error::WriteConflict(_)) | Err(Error::LockTimeout) => {
                        let _ = srv.execute_in_session(sid, "ROLLBACK");
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Err(other) => panic!("unexpected DML error during concurrent DDL: {other:?}"),
                }
            }
            srv.close_session(sid).unwrap();
            seq
        }));
    }

    // DDL Thread 1: CREATE INDEX on active DML table (retrying table-lock contention cleanly)
    let ddl1_srv = Arc::clone(&srv);
    let ddl1_barrier = Arc::clone(&barrier);
    let ddl1 = std::thread::spawn(move || {
        ddl1_barrier.wait();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match ddl1_srv.execute_sql("CREATE INDEX idx_dml_items_grp ON dml_items (grp)") {
                Ok(_) => break,
                Err(Error::WriteConflict(_)) | Err(Error::LockTimeout)
                    if Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("CREATE INDEX failed unexpectedly: {e:?}"),
            }
        }
        ddl1_srv
            .execute_sql("CREATE INDEX IF NOT EXISTS idx_dml_items_grp ON dml_items (grp)")
            .unwrap();
    });

    // DDL Thread 2: Concurrent CREATE TABLE + ALTER TABLE + CREATE INDEX + DML + DROP TABLE
    let ddl2_srv = Arc::clone(&srv);
    let ddl2_barrier = Arc::clone(&barrier);
    let ddl2 = std::thread::spawn(move || {
        ddl2_barrier.wait();
        for round in 0..8 {
            let tbl = format!("ephemeral_ddl_{round}");
            ddl2_srv
                .execute_sql(&format!(
                    "CREATE TABLE {tbl} (id INT PRIMARY KEY, code TEXT NOT NULL)"
                ))
                .unwrap();
            ddl2_srv
                .execute_sql(&format!("ALTER TABLE {tbl} ADD COLUMN extra INT"))
                .unwrap();
            ddl2_srv
                .execute_sql(&format!("CREATE INDEX idx_{tbl}_code ON {tbl} (code)"))
                .unwrap();
            ddl2_srv
                .execute_sql(&format!(
                    "INSERT INTO {tbl} VALUES (1, 'ok', 42), (2, 'done', 99)"
                ))
                .unwrap();
            ddl2_srv.execute_sql(&format!("DROP TABLE {tbl}")).unwrap();
        }
    });

    ddl1.join().unwrap();
    ddl2.join().unwrap();
    stop.store(true, Ordering::Release);

    let mut inserted_by_workers = 0i64;
    for h in handles {
        inserted_by_workers += h.join().unwrap();
    }

    let total = srv.table("dml_items").count().unwrap() as i64;
    assert_eq!(total, 100 + inserted_by_workers);

    let idx_res = srv
        .execute_sql_params(
            "SELECT id FROM dml_items WHERE grp = $1 ORDER BY id ASC LIMIT $2",
            &[val(0), val(10)],
        )
        .unwrap();
    match idx_res {
        ExecutionResult::Rows { rows, .. } => assert_eq!(rows.len(), 10),
        other => panic!("unexpected result: {other:?}"),
    }

    let rep = srv.vacuum();
    assert!(rep.horizon_ts > 0);
    let _ = std::fs::remove_dir_all(&dir);
}
