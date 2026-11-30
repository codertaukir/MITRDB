use mitrdb_orm::*;
use mitrdb_server::ExecutionResult;
use std::sync::{Arc, Barrier};

#[derive(Model, Debug, PartialEq)]
#[model(table = "axum_rooms")]
struct AxumRoom {
    #[col(primary_key)]
    id: i64,
    #[col(index)]
    slug: String,
    #[col(default = "'active'")]
    state: Option<String>,
}

#[derive(Model, Debug, PartialEq)]
#[model(table = "axum_messages")]
struct AxumMessage {
    #[col(primary_key)]
    id: i64,
    #[col(references = "axum_rooms.id")]
    room_id: i64,
    #[col(check = ">= 0")]
    seq: i64,
    body: String,
}

#[test]
fn axum_24_workers_session_orm_table_and_sql_params_stress() {
    let dir = std::env::temp_dir().join(format!("mitrdb_axum_orm_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (db, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 512).unwrap();
    let db = Arc::new(db);

    db.sync::<AxumRoom>().unwrap();
    db.sync::<AxumMessage>().unwrap();

    let workers = 24usize;
    let msgs_per_worker = 15i64;
    let barrier = Arc::new(Barrier::new(workers));

    for w in 0..workers as i64 {
        db.insert(&AxumRoom {
            id: w + 1,
            slug: format!("room-{}", w + 1),
            state: None,
        })
        .unwrap();
    }

    let mut handles = Vec::with_capacity(workers);
    for w in 0..workers as i64 {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let sid = db.create_session();
            let orm = db.session_orm(sid);
            let room_id = w + 1;
            barrier.wait();

            for i in 0..msgs_per_worker {
                let msg_id = room_id * 10_000 + i;
                let body_len = if i % 3 == 0 {
                    16 * 1024
                } else if i % 3 == 1 {
                    9 * 1024
                } else {
                    256
                };
                let prefix = format!("r{room_id}_m{i}_");
                let body = prefix.repeat(body_len / prefix.len() + 1);
                let body = body[..body_len].to_string();

                db.execute_in_session(sid, "BEGIN").unwrap();
                orm.insert(&AxumMessage {
                    id: msg_id,
                    room_id,
                    seq: i,
                    body: body.clone(),
                })
                .unwrap();

                let updated = orm
                    .update::<AxumMessage>()
                    .set(AxumMessage::seq, i + 1000)
                    .filter(AxumMessage::id.eq(msg_id))
                    .run()
                    .unwrap();
                assert_eq!(updated, 1);

                let tbl_rows = db
                    .session_table(sid, "axum_messages")
                    .find()
                    .columns(&["id", "seq"])
                    .filter("id", "=", Value::Int64(msg_id))
                    .run()
                    .unwrap();
                assert_eq!(tbl_rows.rows.len(), 1);
                assert_eq!(tbl_rows.rows[0][1], Value::Int64(i + 1000));

                db.execute_in_session(sid, "COMMIT").unwrap();

                let joined = db
                    .execute_sql_params_in_session(
                        sid,
                        "SELECT axum_messages.id, axum_rooms.slug, axum_messages.body FROM axum_messages JOIN axum_rooms ON axum_messages.room_id = axum_rooms.id WHERE axum_messages.room_id = $1 ORDER BY axum_messages.id DESC LIMIT $2 OFFSET $3",
                        &[Value::Int64(room_id), Value::Int64(3), Value::Int64(0)],
                    )
                    .unwrap();
                match joined {
                    ExecutionResult::Rows { rows, .. } => {
                        assert_eq!(rows[0][0], Value::Int64(msg_id));
                        assert_eq!(rows[0][1], Value::Text(format!("room-{room_id}")));
                        assert_eq!(rows[0][2], Value::Text(body));
                    }
                    other => panic!("unexpected result: {other:?}"),
                }
            }

            let count = orm
                .find(AxumMessage::room_id.eq(room_id))
                .count()
                .unwrap();
            assert_eq!(count, msgs_per_worker as usize);
            db.close_session(sid).unwrap();
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        db.count::<AxumMessage>().unwrap(),
        workers * msgs_per_worker as usize
    );
    let rep = db.vacuum();
    assert!(rep.horizon_ts > 0);
    let _ = std::fs::remove_dir_all(&dir);
}
