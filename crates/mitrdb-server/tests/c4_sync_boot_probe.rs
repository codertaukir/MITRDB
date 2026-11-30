use mitrdb_server::{ExecutionResult, Server};
use std::time::Instant;

fn rows(server: &Server, sql: &str) -> usize {
    match server.execute_sql(sql).unwrap() {
        ExecutionResult::Rows { rows, .. } => rows.len(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn sync_one(server: &Server, name: &str) -> Vec<String> {
    server
        .table(name)
        .sync("id int primary key, name text, val int")
        .unwrap()
}

#[test]
fn c4_sync_boot_70_tables() {
    let dir = std::env::temp_dir().join(format!("mitrdb_c4_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (server, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 4096).unwrap();

    // 1. First boot: 70 tables create
    let start = Instant::now();
    for i in 0..70 {
        let name = format!("c4_t{i:03}");
        assert_eq!(sync_one(&server, &name).len(), 1, "create {name}");
    }
    let first70_ms = start.elapsed().as_secs_f64() * 1000.0;

    // Data daal do, taaki idempotent re-run me data loss pakda jaye
    for i in 0..70 {
        let name = format!("c4_t{i:03}");
        server
            .execute_sql(&format!("INSERT INTO {name} VALUES (1, 'x', 7)"))
            .unwrap();
    }

    // 2. Idempotent re-run: same 70, plan empty hona chahiye
    let start = Instant::now();
    for i in 0..70 {
        let name = format!("c4_t{i:03}");
        assert!(
            sync_one(&server, &name).is_empty(),
            "re-run must be no-op {name}"
        );
    }
    let second70_ms = start.elapsed().as_secs_f64() * 1000.0;

    for i in 0..70 {
        let name = format!("c4_t{i:03}");
        assert_eq!(
            rows(&server, &format!("SELECT * FROM {name}")),
            1,
            "data kept {name}"
        );
    }

    // 3. Single-table cost jab 70 tables hai
    let start = Instant::now();
    assert_eq!(sync_one(&server, "c4_single70").len(), 1);
    let single70_ms = start.elapsed().as_secs_f64() * 1000.0;

    // 4. Aur 70 tables (total 141) — agar sync() har baar saari tables scan karta hai to ye batch slow hoga
    let start = Instant::now();
    for i in 70..140 {
        let name = format!("c4_t{i:03}");
        assert_eq!(sync_one(&server, &name).len(), 1, "create {name}");
    }
    let batch70_140_ms = start.elapsed().as_secs_f64() * 1000.0;

    // 5. Single-table cost jab 141 tables hai — O(n) vs O(n^2) ka seedha signal
    let start = Instant::now();
    assert_eq!(sync_one(&server, "c4_single141").len(), 1);
    let single141_ms = start.elapsed().as_secs_f64() * 1000.0;

    eprintln!(
        "C4 first70={first70_ms:.1}ms second70_idempotent={second70_ms:.1}ms single70={single70_ms:.3}ms batch70_140={batch70_140_ms:.1}ms single141={single141_ms:.3}ms ratio_single141_over_single70={:.2}x ratio_batch_over_first={:.2}x",
        single141_ms / single70_ms.max(0.001),
        batch70_140_ms / first70_ms.max(0.001),
    );

    let _ = std::fs::remove_dir_all(&dir);
}
