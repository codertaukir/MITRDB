use mitrdb_orm::*;
use std::collections::HashSet;

#[derive(Model, Debug)]
struct Pm {
    #[col(primary_key, auto)]
    id: i64,
    chat: i64,
}

fn open_db(tag: &str) -> (Server, std::path::PathBuf) {
    let dir =
        std::env::temp_dir().join(format!("mitrdb_page_cursor_{}_{}", std::process::id(), tag));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (db, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 64).unwrap();
    db.sync::<Pm>().unwrap();
    (db, dir)
}

#[test]
fn paginate_after_covers_all_once() {
    let (db, _dir) = open_db("after");
    for i in 0..30 {
        db.insert(&Pm { id: 0, chat: i % 2 }).unwrap();
    }
    let mut cursor: Option<String> = None;
    let mut seen: Vec<i64> = vec![];
    let mut pages = 0;
    loop {
        let page = db
            .all::<Pm>()
            .paginate_after_id(Pm::id, cursor.as_deref(), 7, |m| m.id)
            .unwrap();
        pages += 1;
        seen.extend(page.items.iter().map(|m| m.id));
        if !page.has_more {
            assert!(page.next_cursor.is_none());
            break;
        }
        assert!(page.next_cursor.is_some());
        cursor = page.next_cursor;
        assert!(pages < 10);
    }
    assert_eq!(seen, (1..=30).collect::<Vec<_>>());
    let uniq: HashSet<i64> = seen.iter().cloned().collect();
    assert_eq!(uniq.len(), 30);
}

#[test]
fn paginate_before_stable_on_new_insert() {
    let (db, _dir) = open_db("before");
    for i in 0..20 {
        db.insert(&Pm { id: 0, chat: i % 2 }).unwrap();
    }
    let p1 = db
        .all::<Pm>()
        .paginate_before_id(Pm::id, None, 7, |m| m.id)
        .unwrap();
    assert_eq!(
        p1.items.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![20, 19, 18, 17, 16, 15, 14]
    );
    assert!(p1.has_more);
    // Naya message aaya, newest. OFFSET hota to p2 me 14 dobara aata.
    db.insert(&Pm { id: 0, chat: 1 }).unwrap();
    let p2 = db
        .all::<Pm>()
        .paginate_before_id(Pm::id, p1.next_cursor.as_deref(), 7, |m| m.id)
        .unwrap();
    assert_eq!(
        p2.items.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![13, 12, 11, 10, 9, 8, 7]
    );
    let p3 = db
        .all::<Pm>()
        .paginate_before_id(Pm::id, p2.next_cursor.as_deref(), 7, |m| m.id)
        .unwrap();
    assert_eq!(
        p3.items.iter().map(|m| m.id).collect::<Vec<_>>(),
        vec![6, 5, 4, 3, 2, 1]
    );
    assert!(!p3.has_more);
    assert!(p3.next_cursor.is_none());
}

#[test]
fn paginate_bad_cursor_fails() {
    let (db, _dir) = open_db("bad");
    db.insert(&Pm { id: 0, chat: 1 }).unwrap();
    assert!(
        db.all::<Pm>()
            .paginate_after_id(Pm::id, Some("bad"), 7, |m| m.id)
            .is_err()
    );
    assert!(
        db.all::<Pm>()
            .paginate_after_id(Pm::id, Some("v1:abc"), 7, |m| m.id)
            .is_err()
    );
    assert!(
        db.all::<Pm>()
            .paginate_after_id(Pm::id, Some("v2:1"), 7, |m| m.id)
            .is_err()
    );
    assert!(
        db.all::<Pm>()
            .paginate_after_id(Pm::id, None, 0, |m| m.id)
            .is_err()
    );
    assert!(
        db.all::<Pm>()
            .paginate_after_id(Pm::id, None, 201, |m| m.id)
            .is_err()
    );
}

#[test]
fn paginate_empty() {
    let (db, _dir) = open_db("empty");
    let p = db
        .all::<Pm>()
        .paginate_after_id(Pm::id, None, 7, |m| m.id)
        .unwrap();
    assert!(p.items.is_empty());
    assert!(!p.has_more);
    assert!(p.next_cursor.is_none());
}
