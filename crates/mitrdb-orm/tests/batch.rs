use mitrdb_orm::*;

#[derive(Model, Debug, PartialEq)]
struct AutoMsg {
    #[col(primary_key, auto)]
    id: i64,
    chat: i64,
}

#[derive(Model, Debug, PartialEq)]
struct ExplicitMsg {
    #[col(primary_key)]
    id: i64,
    chat: i64,
}

fn open_db(tag: &str) -> Server {
    let dir = std::env::temp_dir().join(format!("mitrdb_batch_{}_{}", std::process::id(), tag));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (db, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 64).unwrap();
    db.sync::<AutoMsg>().unwrap();
    db.sync::<ExplicitMsg>().unwrap();
    db
}

#[test]
fn batch_auto_allocates_block() {
    let db = open_db("auto");
    let items: Vec<AutoMsg> = (0..50).map(|i| AutoMsg { id: 0, chat: i % 2 }).collect();
    let ids = db.insert_many_get_ids(&items).unwrap();
    assert_eq!(ids, (1..=50).collect::<Vec<_>>());
    let all = db.all::<AutoMsg>().order_by(AutoMsg::id).run().unwrap();
    assert_eq!(all.len(), 50);
    assert_eq!(
        all.iter().map(|m| m.id).collect::<Vec<_>>(),
        (1..=50).collect::<Vec<_>>()
    );
    // Single insert after batch must not collide, seq heal ya bump se 51 aana chahiye.
    let nid = db.insert_get_id(&AutoMsg { id: 0, chat: 1 }).unwrap();
    assert_eq!(nid, 51);
}

#[test]
fn batch_explicit_atomic_on_duplicate() {
    let db = open_db("explicit");
    let items: Vec<ExplicitMsg> = (1..=5).map(|i| ExplicitMsg { id: i, chat: 1 }).collect();
    assert_eq!(db.insert_many(&items).unwrap(), 5);
    // Duplicate PK andar, pura batch rollback hona chahiye, aadha nahi.
    let bad: Vec<ExplicitMsg> = vec![
        ExplicitMsg { id: 10, chat: 1 },
        ExplicitMsg { id: 11, chat: 1 },
        ExplicitMsg { id: 10, chat: 1 },
    ];
    assert!(db.insert_many(&bad).is_err());
    let all = db
        .all::<ExplicitMsg>()
        .order_by(ExplicitMsg::id)
        .run()
        .unwrap();
    assert_eq!(
        all.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
}

#[test]
fn batch_empty_and_too_large() {
    let db = open_db("empty");
    let empty: Vec<AutoMsg> = vec![];
    assert_eq!(db.insert_many(&empty).unwrap(), 0);
    assert_eq!(db.insert_many_get_ids(&empty).unwrap(), Vec::<i64>::new());
    let big: Vec<AutoMsg> = (0..1001).map(|_| AutoMsg { id: 0, chat: 1 }).collect();
    assert!(db.insert_many(&big).is_err());
}
