use mitrdb_server::{Server, val};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

fn dir(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("mitrdb_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn open(d: &std::path::Path) -> Arc<Server> {
    let (s, _) = Server::open(d.join("t.db"), d.join("t.wal"), 256).unwrap();
    Arc::new(s)
}

fn filtered_count(s: &Server, table: &str, col: &str, v: i64) -> usize {
    let sid = s.create_session();
    let c = s
        .session_table(sid, table)
        .find()
        .filter(col, "=", val(v))
        .count()
        .unwrap();
    s.close_session(sid).unwrap();
    c
}

#[test]
fn c3_multi_session_dml_probe() {
    let d = dir("c3_probe");
    let t0 = std::time::Instant::now();
    let s = open(&d);
    s.table("c3_disjoint")
        .sync("id int primary key, o int")
        .unwrap();
    s.table("c3_counter")
        .sync("id int primary key, amount int")
        .unwrap();
    s.table("c3_pair")
        .sync("id int primary key, amount int")
        .unwrap();
    s.table("c3_counter")
        .insert(&[("id", val(1)), ("amount", val(0))])
        .unwrap();
    s.table("c3_pair")
        .insert(&[("id", val(1)), ("amount", val(100))])
        .unwrap();
    s.table("c3_pair")
        .insert(&[("id", val(2)), ("amount", val(100))])
        .unwrap();

    for _ in 0..1000 {
        let sid = s.create_session();
        s.close_session(sid).unwrap();
    }
    let dead = s.create_session();
    s.close_session(dead).unwrap();
    assert!(
        s.execute_in_session(dead, "INSERT INTO c3_disjoint VALUES (999999999, 0)")
            .is_err()
    );
    let sid_abort = s.create_session();
    s.execute_in_session(sid_abort, "BEGIN").unwrap();
    s.session_table(sid_abort, "c3_disjoint")
        .insert(&[("id", val(888888)), ("o", val(0))])
        .unwrap();
    s.close_session(sid_abort).unwrap();
    assert_eq!(filtered_count(&s, "c3_disjoint", "id", 888888), 0);
    eprintln!("phase 0 {:?}", t0.elapsed());

    let t_a = std::time::Instant::now();
    let barrier_a = Arc::new(Barrier::new(32));
    let mut hs = Vec::new();
    for t in 0..32i64 {
        let srv = Arc::clone(&s);
        let b = Arc::clone(&barrier_a);
        hs.push(std::thread::spawn(move || {
            let sid = srv.create_session();
            b.wait();
            for k in 0..100i64 {
                let id = t * 10000 + k;
                srv.execute_in_session(sid, "BEGIN").unwrap();
                srv.session_table(sid, "c3_disjoint")
                    .insert(&[("id", val(id)), ("o", val(0))])
                    .unwrap();
                srv.session_table(sid, "c3_disjoint")
                    .update()
                    .set("o", val(1))
                    .filter("id", "=", val(id))
                    .run()
                    .unwrap();
                srv.execute_in_session(sid, "COMMIT").unwrap();
            }
            srv.close_session(sid).unwrap();
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    assert_eq!(s.table("c3_disjoint").count().unwrap(), 3200);
    eprintln!("phase A {:?}", t_a.elapsed());

    let t_a2 = std::time::Instant::now();
    let barrier_a2 = Arc::new(Barrier::new(8));
    let mut hs2 = Vec::new();
    for t in 0..8i64 {
        let srv = Arc::clone(&s);
        let b = Arc::clone(&barrier_a2);
        hs2.push(std::thread::spawn(move || {
            let sid = srv.create_session();
            b.wait();
            srv.execute_in_session(sid, "BEGIN").unwrap();
            for k in 0..100i64 {
                let id = 1_000_000 + t * 10000 + k;
                srv.session_table(sid, "c3_disjoint")
                    .insert(&[("id", val(id)), ("o", val(1))])
                    .unwrap();
            }
            srv.execute_in_session(sid, "COMMIT").unwrap();
            srv.close_session(sid).unwrap();
        }));
    }
    for h in hs2 {
        h.join().unwrap();
    }
    assert_eq!(s.table("c3_disjoint").count().unwrap(), 4000);
    eprintln!("phase A2 {:?}", t_a2.elapsed());

    let t_b = std::time::Instant::now();
    let aborts = Arc::new(AtomicU64::new(0));
    let barrier_b = Arc::new(Barrier::new(8));
    let mut hs3 = Vec::new();
    for _ in 0..8 {
        let srv = Arc::clone(&s);
        let b = Arc::clone(&barrier_b);
        let ab = Arc::clone(&aborts);
        hs3.push(std::thread::spawn(move || {
            let sid = srv.create_session();
            b.wait();
            for _ in 0..50 {
                let mut done = false;
                for _attempt in 0..200 {
                    if srv.execute_in_session(sid, "BEGIN").is_err() {
                        let _ = srv.execute_in_session(sid, "ROLLBACK");
                        ab.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(1 << std::cmp::min(_attempt, 6)));
                        continue;
                    }
                    if srv
                        .execute_in_session(
                            sid,
                            "UPDATE c3_counter SET amount = amount + 1 WHERE id = 1",
                        )
                        .is_err()
                    {
                        let _ = srv.execute_in_session(sid, "ROLLBACK");
                        ab.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(1 << std::cmp::min(_attempt, 6)));
                        continue;
                    }
                    match srv.execute_in_session(sid, "COMMIT") {
                        Ok(_) => {
                            done = true;
                            break;
                        }
                        Err(_) => {
                            let _ = srv.execute_in_session(sid, "ROLLBACK");
                            ab.fetch_add(1, Ordering::SeqCst);
                            std::thread::sleep(Duration::from_millis(
                                1 << std::cmp::min(_attempt, 6),
                            ));
                        }
                    }
                }
                assert!(done);
            }
            srv.close_session(sid).unwrap();
        }));
    }
    for h in hs3 {
        h.join().unwrap();
    }
    assert_eq!(filtered_count(&s, "c3_counter", "amount", 400), 1);
    eprintln!(
        "phase B {:?} aborts {}",
        t_b.elapsed(),
        aborts.load(Ordering::SeqCst)
    );

    let t_c = std::time::Instant::now();
    let (tx, rx) = mpsc::channel();
    let barrier_c = Arc::new(Barrier::new(2));
    for order in [0, 1] {
        let srv = Arc::clone(&s);
        let b = Arc::clone(&barrier_c);
        let txc = tx.clone();
        std::thread::spawn(move || {
            let sid = srv.create_session();
            for _iter in 0..16 {
                b.wait();
                let mut done = false;
                for _attempt in 0..200 {
                    if srv.execute_in_session(sid, "BEGIN").is_err() {
                        let _ = srv.execute_in_session(sid, "ROLLBACK");
                        std::thread::sleep(Duration::from_millis(1 << std::cmp::min(_attempt, 6)));
                        continue;
                    }
                    let first = if order == 0 { 1 } else { 2 };
                    let second = if order == 0 { 2 } else { 1 };
                    let u1 = srv.execute_in_session(
                        sid,
                        &format!(
                            "UPDATE c3_pair SET amount = amount + 1 WHERE id = {}",
                            first
                        ),
                    );
                    if u1.is_err() {
                        let _ = srv.execute_in_session(sid, "ROLLBACK");
                        continue;
                    }
                    let u2 = srv.execute_in_session(
                        sid,
                        &format!(
                            "UPDATE c3_pair SET amount = amount + 1 WHERE id = {}",
                            second
                        ),
                    );
                    if u2.is_err() {
                        let _ = srv.execute_in_session(sid, "ROLLBACK");
                        continue;
                    }
                    match srv.execute_in_session(sid, "COMMIT") {
                        Ok(_) => {
                            done = true;
                            break;
                        }
                        Err(_) => {
                            let _ = srv.execute_in_session(sid, "ROLLBACK");
                        }
                    }
                }
                assert!(done);
            }
            srv.close_session(sid).unwrap();
            let _ = txc.send(());
        });
    }
    drop(tx);
    for _ in 0..2 {
        rx.recv_timeout(Duration::from_secs(30))
            .expect("c3 phase C timeout");
    }
    assert_eq!(filtered_count(&s, "c3_pair", "amount", 132), 2);
    eprintln!("phase C {:?}", t_c.elapsed());
    let _ = std::fs::remove_dir_all(&d);
}
