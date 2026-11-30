use mitrdb_server::{Server, UpsertSet, Value};
#[test]
fn d1_upsert_probe() {
    let base = std::env::temp_dir().join(format!("d1_upsert_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let data = base.join("db");
    let wal = base.join("wal");
    let (srv, _) = Server::open(data, wal, 32).unwrap();
    srv.table("users")
        .sync("id int primary key, name text, email text")
        .unwrap();
    let t = srv.table("users");
    assert_eq!(
        t.insert(&[
            ("id", Value::Int64(1)),
            ("name", Value::Text("A".to_string())),
            ("email", Value::Text("a@x".to_string()))
        ])
        .unwrap(),
        1
    );
    assert_eq!(
        t.upsert_do_nothing(
            &[
                ("id", Value::Int64(1)),
                ("name", Value::Text("B".to_string())),
                ("email", Value::Text("b@x".to_string()))
            ],
            &["id"]
        )
        .unwrap(),
        0
    );
    assert_eq!(
        t.upsert(
            &[
                ("id", Value::Int64(1)),
                ("name", Value::Text("B".to_string())),
                ("email", Value::Text("b@x".to_string()))
            ],
            &["id"],
            &[
                ("name", UpsertSet::Excluded("name".to_string())),
                ("email", UpsertSet::Excluded("email".to_string()))
            ]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        t.upsert(
            &[
                ("id", Value::Int64(2)),
                ("name", Value::Text("C".to_string())),
                ("email", Value::Text("c@x".to_string()))
            ],
            &["id"],
            &[("name", UpsertSet::Excluded("name".to_string()))]
        )
        .unwrap(),
        1
    );
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn d1_upsert_sql_probe() {
    let base = std::env::temp_dir().join(format!("d1_upsert_sql_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let data = base.join("db");
    let wal = base.join("wal");
    let (srv, _) = Server::open(data, wal, 32).unwrap();
    srv.execute_sql("CREATE TABLE users (id int primary key, name text, email text)")
        .unwrap();
    srv.execute_sql("INSERT INTO users (id, name, email) VALUES (1, 'A', 'a@x')")
        .unwrap();
    // DO NOTHING - row same rehni chahiye, error nahi aana chahiye
    srv.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (1, 'B', 'b@x') ON CONFLICT (id) DO NOTHING",
    )
    .unwrap();
    // DO UPDATE - name/email B wale hone chahiye
    srv.execute_sql("INSERT INTO users (id, name, email) VALUES (1, 'B', 'b@x') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, email = EXCLUDED.email").unwrap();
    // naya row - insert hona chahiye
    srv.execute_sql("INSERT INTO users (id, name, email) VALUES (2, 'C', 'c@x') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name").unwrap();
    let _ = std::fs::remove_dir_all(&base);
}
