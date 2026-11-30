use mitrdb_server::{Server, val};

fn open(tag: &str) -> Server {
    let dir = std::env::temp_dir().join(format!("mitrdb_c5_{}_{}", std::process::id(), tag));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    Server::open(dir.join("t.db"), dir.join("t.wal"), 64)
        .unwrap()
        .0
}

fn rows(t: &mitrdb_server::Table) -> usize {
    t.find().run().unwrap().rows.len()
}

#[test]
fn composite_unique_allows_many_nulls() {
    let s = open("comp");
    let t = s.table("t");
    t.sync("id int primary key, a text, b text").unwrap();
    s.execute_sql("CREATE UNIQUE INDEX c5_uq ON t (a, b)")
        .unwrap();

    // (NULL, NULL) x 500 — sab allowed hone chahiye
    for i in 0..500 {
        t.insert(&[("id", val(i))]).unwrap();
    }
    // (NULL, 'x') x 500
    for i in 500..1000 {
        t.insert(&[("id", val(i)), ("b", val("x"))]).unwrap();
    }
    // ('x', NULL) x 500
    for i in 1000..1500 {
        t.insert(&[("id", val(i)), ("a", val("x"))]).unwrap();
    }
    assert_eq!(rows(&t), 1500);

    // Real duplicate (p,q) — pehli ok, dusri reject
    t.insert(&[("id", val(10000)), ("a", val("p")), ("b", val("q"))])
        .unwrap();
    assert!(
        t.insert(&[("id", val(10001)), ("a", val("p")), ("b", val("q"))])
            .is_err()
    );
    assert_eq!(rows(&t), 1501);

    // UPDATE to (NULL,NULL) twice — dono allowed
    s.execute_sql("UPDATE t SET a = NULL, b = NULL WHERE id = 10000")
        .unwrap();
    s.execute_sql("UPDATE t SET a = NULL, b = NULL WHERE id = 0")
        .unwrap();
    assert_eq!(rows(&t), 1501);

    eprintln!(
        "C5 composite_unique: 1500 NULL rows ok + real duplicate rejected + update-to-NULL ok"
    );
}
