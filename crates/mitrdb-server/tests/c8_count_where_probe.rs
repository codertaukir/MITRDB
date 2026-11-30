use mitrdb_server::{Server, val};
use std::time::Instant;

#[test]
fn c8_count_where_indexed() {
    let dir = std::env::temp_dir().join(format!("mitrdb_c8_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (s, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 4096).unwrap();
    let t = s.table("t");
    t.sync("id int primary key, state text, val int").unwrap();
    s.execute_sql("CREATE INDEX idx_state ON t (state)")
        .unwrap();

    for i in 0..10_000 {
        let st = if i % 2 == 0 { "unread" } else { "read" };
        t.insert(&[("id", val(i)), ("state", val(st)), ("val", val(i))])
            .unwrap();
    }

    // Table API se exact count — ground truth
    let unread = t
        .find()
        .filter("state", "=", val("unread"))
        .run()
        .unwrap()
        .rows
        .len();
    let read = t
        .find()
        .filter("state", "=", val("read"))
        .run()
        .unwrap()
        .rows
        .len();
    assert_eq!(unread, 5000);
    assert_eq!(read, 5000);

    // SQL COUNT(*) WHERE — iska time hi C8 ka signal hai
    let start = Instant::now();
    let res = s
        .execute_sql("SELECT COUNT(*) FROM t WHERE state = 'unread'")
        .unwrap();
    let count_ms = start.elapsed().as_secs_f64() * 1000.0;
    eprintln!("C8 unread={unread} read={read} COUNT(*) WHERE time={count_ms:.2}ms result={res:?}");

    let _ = std::fs::remove_dir_all(&dir);
}
