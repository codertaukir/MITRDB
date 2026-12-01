#![allow(
    clippy::ptr_arg,
    clippy::collapsible_if,
    clippy::type_complexity,
    unused_imports
)]
use mitrdb_exec::ExecutionResult;
use mitrdb_server::{Server, Value};
use std::path::PathBuf;
fn open(tag: &str) -> (PathBuf, Server) {
    let dir = std::env::temp_dir().join(format!("mitrdb_s1_uuid_{}_{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (srv, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 256).unwrap();
    (dir, srv)
}
fn done(dir: PathBuf, srv: Server) {
    drop(srv);
    let _ = std::fs::remove_dir_all(&dir);
}
#[test]
fn s1_uuid_sql_insert_select() {
    let (dir, srv) = open("sql");
    srv.execute_sql("CREATE TABLE t (id UUID PRIMARY KEY, name TEXT)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES ('550e8400-e29b-41d4-a716-446655440000', 'Taukir')")
        .unwrap();
    // multi-row InsertMany path
    srv.execute_sql("INSERT INTO t VALUES ('550e8400-e29b-41d4-a716-446655440001', 'A'), ('550e8400-e29b-41d4-a716-446655440002', 'B')").unwrap();
    // InsertColumns path
    srv.execute_sql(
        "INSERT INTO t (id, name) VALUES ('550e8400-e29b-41d4-a716-446655440003', 'C')",
    )
    .unwrap();
    let res = srv.execute_sql("SELECT id, name FROM t").unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 4);
            assert!(
                matches!(rows[0][0], Value::Uuid(_)),
                "id must be Uuid, got {:?}",
                rows[0][0]
            );
            assert_eq!(rows[0][1], Value::Text("Taukir".to_string()));
        }
        other => panic!("Unexpected: {:?}", other),
    }
    // uppercase same UUID = same bytes -> PK duplicate, proves byte-normalize not Text store
    let dup =
        srv.execute_sql("INSERT INTO t VALUES ('550E8400-E29B-41D4-A716-446655440000', 'Dup')");
    assert!(dup.is_err(), "uppercase same UUID must hit PK duplicate");
    done(dir, srv);
}
#[test]
fn s1_uuid_invalid_rejects() {
    let (dir, srv) = open("invalid");
    srv.execute_sql("CREATE TABLE t (id UUID PRIMARY KEY, name TEXT)")
        .unwrap();
    assert!(
        srv.execute_sql("INSERT INTO t VALUES ('not-a-uuid', 'X')")
            .is_err()
    );
    assert!(
        srv.execute_sql("INSERT INTO t VALUES ('123', 'X')")
            .is_err()
    );
    assert!(
        srv.execute_sql("INSERT INTO t VALUES ('550e8400-e29b-41d4-a716-44665544000', 'X')")
            .is_err()
    );
    // valid still works after rejects
    srv.execute_sql("INSERT INTO t VALUES ('550e8400-e29b-41d4-a716-446655440000', 'Ok')")
        .unwrap();
    done(dir, srv);
}
#[test]
fn s1_uuid_text_col_stays_text() {
    let (dir, srv) = open("textcol");
    srv.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES (1, '550e8400-e29b-41d4-a716-446655440000')")
        .unwrap();
    let res = srv.execute_sql("SELECT tag FROM t").unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert_eq!(
                rows[0][0],
                Value::Text("550e8400-e29b-41d4-a716-446655440000".to_string())
            );
        }
        other => panic!("Unexpected: {:?}", other),
    }
    done(dir, srv);
}
#[test]
fn s1_uuid_update_set_coerces() {
    let (dir, srv) = open("upd");
    srv.execute_sql("CREATE TABLE t (id UUID PRIMARY KEY, name TEXT)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES ('550e8400-e29b-41d4-a716-446655440000', 'A')")
        .unwrap();
    srv.execute_sql("UPDATE t SET id = '550e8400-e29b-41d4-a716-446655440009' WHERE name = 'A'")
        .unwrap();
    let res = srv.execute_sql("SELECT id FROM t").unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert!(matches!(rows[0][0], Value::Uuid(_)));
        }
        other => panic!("Unexpected: {:?}", other),
    }
    done(dir, srv);
}

#[test]
fn s1_uuid_where_lookup() {
    let (dir, srv) = open("where");
    srv.execute_sql("CREATE TABLE t (id UUID PRIMARY KEY, name TEXT)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES ('550e8400-e29b-41d4-a716-446655440000', 'A'), ('550e8400-e29b-41d4-a716-446655440001', 'B')").unwrap();
    let res = srv
        .execute_sql("SELECT name FROM t WHERE id = '550e8400-e29b-41d4-a716-446655440001'")
        .unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::Text("B".to_string()));
        }
        other => panic!("Unexpected: {:?}", other),
    }
    // uppercase literal = same bytes
    let res = srv
        .execute_sql("SELECT name FROM t WHERE id = '550E8400-E29B-41D4-A716-446655440000'")
        .unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => assert_eq!(rows.len(), 1),
        other => panic!("Unexpected: {:?}", other),
    }
    // invalid UUID in WHERE rejects, does not return 0 rows silently
    assert!(
        srv.execute_sql("SELECT name FROM t WHERE id = 'not-a-uuid'")
            .is_err()
    );
    // UPDATE + DELETE with WHERE uuid
    srv.execute_sql("UPDATE t SET name = 'B2' WHERE id = '550e8400-e29b-41d4-a716-446655440001'")
        .unwrap();
    srv.execute_sql("DELETE FROM t WHERE id = '550e8400-e29b-41d4-a716-446655440000'")
        .unwrap();
    let res = srv.execute_sql("SELECT name FROM t").unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::Text("B2".to_string()));
        }
        other => panic!("Unexpected: {:?}", other),
    }
    done(dir, srv);
}
#[test]
fn s1_uuid_join_col_to_col() {
    let (dir, srv) = open("join");
    srv.execute_sql("CREATE TABLE a (id UUID PRIMARY KEY, name TEXT)")
        .unwrap();
    srv.execute_sql("CREATE TABLE b (a_id UUID, val TEXT)")
        .unwrap();
    srv.execute_sql("INSERT INTO a VALUES ('550e8400-e29b-41d4-a716-446655440000', 'A')")
        .unwrap();
    srv.execute_sql("INSERT INTO b VALUES ('550e8400-e29b-41d4-a716-446655440000', 'V1'), ('550e8400-e29b-41d4-a716-446655440001', 'V2')").unwrap();
    let res = srv
        .execute_sql("SELECT a.name, b.val FROM a JOIN b ON a.id = b.a_id")
        .unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][1], Value::Text("V1".to_string()));
        }
        other => panic!("Unexpected: {:?}", other),
    }
    done(dir, srv);
}

#[test]
fn s1_uuid_index_and_order() {
    let (dir, srv) = open("idx");
    srv.execute_sql("CREATE TABLE t (id UUID PRIMARY KEY, name TEXT)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES ('550e8400-e29b-41d4-a716-446655440002', 'B'), ('550e8400-e29b-41d4-a716-446655440000', 'A'), ('550e8400-e29b-41d4-a716-446655440001', 'C')").unwrap();
    srv.execute_sql("CREATE INDEX idx_id ON t (id)").unwrap();
    // index lookup via WHERE
    let res = srv
        .execute_sql("SELECT name FROM t WHERE id = '550e8400-e29b-41d4-a716-446655440001'")
        .unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::Text("C".to_string()));
        }
        other => panic!("Unexpected: {:?}", other),
    }
    // ORDER BY uuid = byte order
    let res = srv.execute_sql("SELECT name FROM t ORDER BY id").unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => {
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0][0], Value::Text("A".to_string()));
            assert_eq!(rows[1][0], Value::Text("C".to_string()));
            assert_eq!(rows[2][0], Value::Text("B".to_string()));
        }
        other => panic!("Unexpected: {:?}", other),
    }
    done(dir, srv);
}
#[test]
fn s1_uuid_alter_add_and_type() {
    let (dir, srv) = open("alter");
    srv.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
        .unwrap();
    srv.execute_sql("INSERT INTO t VALUES (1, '550e8400-e29b-41d4-a716-446655440000')")
        .unwrap();
    // ADD COLUMN uuid
    srv.execute_sql("ALTER TABLE t ADD COLUMN uid UUID")
        .unwrap();
    srv.execute_sql("UPDATE t SET uid = '550e8400-e29b-41d4-a716-446655440001' WHERE id = 1")
        .unwrap();
    let res = srv.execute_sql("SELECT uid FROM t").unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => assert!(matches!(rows[0][0], Value::Uuid(_))),
        other => panic!("Unexpected: {:?}", other),
    }
    // ALTER TYPE text -> uuid (valid strings)
    srv.execute_sql("ALTER TABLE t ALTER COLUMN tag TYPE UUID")
        .unwrap();
    let res = srv.execute_sql("SELECT tag FROM t").unwrap();
    match res {
        ExecutionResult::Rows { rows, .. } => assert!(matches!(rows[0][0], Value::Uuid(_))),
        other => panic!("Unexpected: {:?}", other),
    }
    done(dir, srv);
}
