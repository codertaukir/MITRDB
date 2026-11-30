use mitrdb_orm::*;

#[derive(Model, Debug)]
struct Member {
    #[col(primary_key, auto)]
    id: i64,
    #[col(check = "in ('active','banned')")]
    status: String,
    #[col(check = "in (1,2,3)")]
    level: i64,
    #[col(check = "in ('a','b','c'); != 'c'")]
    tag: String,
    #[col(check = "in ('o''brien','x')")]
    nick: String,
    #[col(check = "in ('a','b')")]
    opt: Option<String>,
}

fn m(status: &str, level: i64, tag: &str, nick: &str, opt: Option<&str>) -> Member {
    Member {
        id: 0,
        status: status.into(),
        level,
        tag: tag.into(),
        nick: nick.into(),
        opt: opt.map(|x| x.to_string()),
    }
}

#[test]
fn d3_enum_check_in_orm() {
    let dir = std::env::temp_dir().join(format!("mitrdb_d3enum_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (db, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 64).unwrap();
    db.sync::<Member>().unwrap();
    db.sync::<Member>().unwrap(); // idempotent

    let id = db.insert_get_id(&m("active", 1, "a", "x", None)).unwrap(); // NULL passes
    db.insert(&m("banned", 3, "b", "o'brien", Some("a")))
        .unwrap();
    assert!(db.insert(&m("pending", 1, "a", "x", None)).is_err());
    assert!(db.insert(&m("active", 9, "a", "x", None)).is_err());
    assert!(db.insert(&m("active", 1, "c", "x", None)).is_err()); // IN ok, != 'c' blocks
    assert!(db.insert(&m("active", 1, "d", "x", None)).is_err());
    assert!(db.insert(&m("active", 1, "a", "y", None)).is_err());
    assert!(db.insert(&m("active", 1, "a", "x", Some("z"))).is_err());
    assert!(
        db.update::<Member>()
            .set(Member::status, "pending")
            .filter(Member::id.eq(id))
            .run()
            .is_err()
    );
    assert_eq!(
        db.update::<Member>()
            .set(Member::status, "banned")
            .filter(Member::id.eq(id))
            .run()
            .unwrap(),
        1
    );
    assert_eq!(db.count::<Member>().unwrap(), 2);
}
