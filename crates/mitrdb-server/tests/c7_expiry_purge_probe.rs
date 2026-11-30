use mitrdb_server::{Server, val};
use std::time::Instant;

fn open(tag: &str) -> (Server, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("mitrdb_c7_{}_{}", std::process::id(), tag));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let wal = dir.join("t.wal");
    let s = Server::open(dir.join("t.db"), wal.clone(), 4096).unwrap().0;
    (s, wal)
}

#[test]
fn c7_expiry_purge_100k() {
    let (s, wal) = open("purge");
    let t = s.table("t");
    t.sync("id int primary key, expires_at int, payload text")
        .unwrap();

    // 100k rows: 50k expired (100), 50k live (1000)
    let start = Instant::now();
    for i in 0..100_000 {
        let exp = if i % 2 == 0 { 100 } else { 1000 };
        t.insert(&[
            ("id", val(i)),
            ("expires_at", val(exp)),
            ("payload", val("x")),
        ])
        .unwrap();
    }
    let insert_ms = start.elapsed().as_secs_f64() * 1000.0;
    let wal_before = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);

    // Purge expired
    let start = Instant::now();
    s.execute_sql("DELETE FROM t WHERE expires_at < 500")
        .unwrap();
    let delete_ms = start.elapsed().as_secs_f64() * 1000.0;
    let wal_after = std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0);

    // Bacha hua 50k live hi hona chahiye
    let remaining = t.find().run().unwrap().rows.len();
    assert_eq!(remaining, 50_000, "only live rows must remain");
    // Koi expired nahi bachna chahiye
    let expired_left = s
        .execute_sql("SELECT * FROM t WHERE expires_at < 500")
        .unwrap();
    let expired_n = match expired_left {
        mitrdb_server::ExecutionResult::Rows { rows, .. } => rows.len(),
        _ => 0,
    };
    assert_eq!(expired_n, 0, "expired must be 0, got {expired_n}");

    eprintln!(
        "C7 insert100k={insert_ms:.0}ms delete50k={delete_ms:.0}ms remaining={remaining} wal_before={wal_before} wal_after={wal_after}"
    );
}
