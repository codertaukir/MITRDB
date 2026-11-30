use mitrdb_server::{Server, val};
use std::path::PathBuf;

fn dir(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("mitrdb_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn d3_enum_check_in_table_api() {
    let d = dir("d3_enum");
    let (s, _) = Server::open(d.join("t.db"), d.join("t.wal"), 128).unwrap();
    s.table("users")
        .sync("id int primary key, status text, level int, score int")
        .unwrap();
    s.table("users")
        .add_check_in("status", &[val("active"), val("banned")])
        .unwrap();
    s.table("users")
        .add_check_in("level", &[val(1), val(2), val(3)])
        .unwrap();
    s.table("users").add_check("score", ">=", val(0)).unwrap();

    s.table("users")
        .insert(&[
            ("id", val(1)),
            ("status", val("active")),
            ("level", val(1)),
            ("score", val(10)),
        ])
        .unwrap();
    s.table("users")
        .insert(&[
            ("id", val(2)),
            ("status", val("banned")),
            ("level", val(3)),
            ("score", val(0)),
        ])
        .unwrap();
    s.table("users").insert(&[("id", val(3))]).unwrap(); // NULL passes
    assert!(
        s.table("users")
            .insert(&[("id", val(4)), ("status", val("pending"))])
            .is_err()
    );
    assert!(
        s.table("users")
            .insert(&[("id", val(5)), ("status", val("active")), ("level", val(9))])
            .is_err()
    );
    assert!(
        s.table("users")
            .insert(&[
                ("id", val(6)),
                ("status", val("active")),
                ("score", val(-1))
            ])
            .is_err()
    );
    assert!(
        s.table("users")
            .update()
            .set("status", val("pending"))
            .filter("id", "=", val(1))
            .run()
            .is_err()
    );
    assert_eq!(
        s.table("users")
            .update()
            .set("status", val("banned"))
            .filter("id", "=", val(1))
            .run()
            .unwrap(),
        1
    );
    s.table("users")
        .add_check_in("status", &[val("active"), val("banned")])
        .unwrap(); // idempotent
    assert!(
        s.table("users")
            .insert(&[("id", val(7)), ("status", val("pending"))])
            .is_err()
    );
    assert!(s.table("users").add_check_in("status", &[]).is_err());

    // single-value IN via add_check
    s.table("single")
        .sync("id int primary key, v text")
        .unwrap();
    s.table("single").add_check("v", "in", val("only")).unwrap();
    s.table("single")
        .insert(&[("id", val(1)), ("v", val("only"))])
        .unwrap();
    assert!(
        s.table("single")
            .insert(&[("id", val(2)), ("v", val("other"))])
            .is_err()
    );

    // comma / quote in value: no encoding bug (one row per value)
    s.table("codes")
        .sync("id int primary key, code text")
        .unwrap();
    s.table("codes")
        .add_check_in("code", &[val("a,b"), val("o'brien")])
        .unwrap();
    s.table("codes")
        .insert(&[("id", val(1)), ("code", val("a,b"))])
        .unwrap();
    s.table("codes")
        .insert(&[("id", val(2)), ("code", val("o'brien"))])
        .unwrap();
    assert!(
        s.table("codes")
            .insert(&[("id", val(3)), ("code", val("a"))])
            .is_err()
    );
    assert!(
        s.table("codes")
            .insert(&[("id", val(4)), ("code", val("o"))])
            .is_err()
    );
}
