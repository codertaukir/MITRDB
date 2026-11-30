use mitrdb_server::Server;

fn fresh(name: &str) -> (Server, std::path::PathBuf, std::path::PathBuf) {
    let base = std::env::temp_dir().join(format!("d2_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let db = base.join("db");
    let wal = base.join("wal");
    let (srv, _) = Server::open(db.clone(), wal.clone(), 32).unwrap();
    (srv, db, wal)
}

#[test]
fn d2_partial_unique() {
    let (srv, db, wal) = fresh("partial");
    srv.execute_sql("CREATE TABLE users (id INT PRIMARY KEY, email TEXT, revoked_at INT)")
        .unwrap();
    // Backfill: 2 revoked duplicates must NOT block CREATE
    srv.execute_sql("INSERT INTO users VALUES (1, 'a@x.com', 100)")
        .unwrap();
    srv.execute_sql("INSERT INTO users VALUES (2, 'a@x.com', 200)")
        .unwrap();
    srv.execute_sql(
        "CREATE UNIQUE INDEX idx_users_email_active ON users (email) WHERE revoked_at IS NULL",
    )
    .unwrap();

    // Revoked dup of active? First active insert must succeed (no active yet)
    srv.execute_sql("INSERT INTO users VALUES (3, 'a@x.com', NULL)")
        .unwrap();
    // Second active dup must fail
    assert!(
        srv.execute_sql("INSERT INTO users VALUES (4, 'a@x.com', NULL)")
            .is_err(),
        "active dup must fail"
    );
    // Revoked dup of active must succeed
    srv.execute_sql("INSERT INTO users VALUES (5, 'a@x.com', 300)")
        .unwrap();

    // UPDATE revoked -> active where active exists must fail
    assert!(
        srv.execute_sql("UPDATE users SET revoked_at = NULL WHERE id = 5")
            .is_err(),
        "revoked->active dup must fail"
    );
    // UPDATE active -> revoked frees the slot
    srv.execute_sql("UPDATE users SET revoked_at = 400 WHERE id = 3")
        .unwrap();
    // UPDATE revoked -> active where no active exists must succeed
    srv.execute_sql("UPDATE users SET revoked_at = NULL WHERE id = 5")
        .unwrap();
    // Now active exists (id 5), so another revoked->active must fail
    srv.execute_sql("INSERT INTO users VALUES (6, 'a@x.com', 600)")
        .unwrap();
    assert!(
        srv.execute_sql("UPDATE users SET revoked_at = NULL WHERE id = 6")
            .is_err(),
        "second revoked->active must fail"
    );
    // Revoke active, then the other one can become active
    srv.execute_sql("UPDATE users SET revoked_at = 500 WHERE id = 5")
        .unwrap();
    srv.execute_sql("UPDATE users SET revoked_at = NULL WHERE id = 6")
        .unwrap();

    // Bad predicate column must fail
    assert!(
        srv.execute_sql("CREATE UNIQUE INDEX idx_bad ON users (email) WHERE nope IS NULL")
            .is_err(),
        "bad predicate col must fail"
    );

    // Persistence: reopen, active dup still fails
    drop(srv);
    let (srv2, _) = Server::open(db, wal, 32).unwrap();
    assert!(
        srv2.execute_sql("INSERT INTO users VALUES (99, 'a@x.com', NULL)")
            .is_err(),
        "active dup must fail after reopen"
    );
    srv2.execute_sql("INSERT INTO users VALUES (99, 'a@x.com', 999)")
        .unwrap();
    println!("D2_IS_NULL_OK");
}

#[test]
fn d2_partial_is_not_null() {
    let (srv, _, _) = fresh("notnull");
    srv.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, v TEXT, d INT)")
        .unwrap();
    srv.execute_sql("CREATE UNIQUE INDEX idx_t_v ON t (v) WHERE d IS NOT NULL")
        .unwrap();
    // NULL d = not in index: dups allowed
    srv.execute_sql("INSERT INTO t VALUES (1, 'x', NULL)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES (2, 'x', NULL)")
        .unwrap();
    // NOT NULL d = in index: first ok, second dup must fail
    srv.execute_sql("INSERT INTO t VALUES (3, 'x', 1)").unwrap();
    assert!(
        srv.execute_sql("INSERT INTO t VALUES (4, 'x', 2)").is_err(),
        "IS NOT NULL dup must fail"
    );
    println!("D2_IS_NOT_NULL_OK");
}

#[test]
fn d2_partial_backfill_active_dup_fails() {
    let (srv, _, _) = fresh("backfill");
    srv.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, email TEXT, revoked_at INT)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES (1, 'a@x.com', NULL)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES (2, 'a@x.com', NULL)")
        .unwrap();
    // Backfill with 2 active dups must fail CREATE
    assert!(
        srv.execute_sql("CREATE UNIQUE INDEX idx_t ON t (email) WHERE revoked_at IS NULL")
            .is_err(),
        "backfill active dup must fail CREATE"
    );
    println!("D2_BACKFILL_OK");
}
