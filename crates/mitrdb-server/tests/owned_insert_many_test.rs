use mitrdb_server::{ExecutionResult, Server, Value};
use std::path::PathBuf;

fn fresh(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("mitrdb_{}_{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

#[test]
fn owned_insert_many_no_clone_path() {
    let d = fresh("owned_insert");
    let s = Server::open(d.join("t.db"), d.join("t.wal"), 64).unwrap().0;
    s.execute_sql("CREATE TABLE t (id int primary key, msg text)")
        .unwrap();
    let n = s
        .table("t")
        .insert_many_owned(vec![
            vec![Value::Int64(1), Value::Text("hello".into())],
            vec![Value::Int64(2), Value::Text("world".into())],
        ])
        .unwrap();
    assert_eq!(n, 2);
    let n2 = s
        .table("t")
        .insert_many_async_owned(vec![vec![Value::Int64(3), Value::Text("chat".into())]])
        .unwrap();
    assert_eq!(n2, 1);
    assert_eq!(s.table("t").insert_many_owned(vec![]).unwrap(), 0);
    match s.execute_sql("SELECT * FROM t").unwrap() {
        ExecutionResult::Rows { rows, .. } => assert_eq!(rows.len(), 3),
        o => panic!("expected rows, got {o:?}"),
    }
}
