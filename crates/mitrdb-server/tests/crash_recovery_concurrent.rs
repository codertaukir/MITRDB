use mitrdb_server::{ExecutionResult, Server, Value, val};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn temp_dir(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("mitrdb_sigkill_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn expected_payload(id: i64, len: usize) -> String {
    let prefix = format!("ack_row_{id}_");
    let mut out = prefix.repeat((len / prefix.len()) + 1);
    out.truncate(len);
    out
}

fn run_child_workload(mode: &str, dir: &Path) {
    let (srv, _) = Server::open(dir.join("t.db"), dir.join("t.wal"), 256).unwrap();
    let srv = Arc::new(srv);

    srv.execute_sql(
        "CREATE TABLE sigkill_rows (id INT PRIMARY KEY, worker INT NOT NULL, payload TEXT NOT NULL)",
    )
    .unwrap();
    srv.execute_sql("CREATE INDEX idx_sigkill_worker ON sigkill_rows (worker)")
        .unwrap();

    let ack_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("acked.log"))
        .unwrap();
    let ack_log = Arc::new(Mutex::new(ack_file));

    let ready_file = dir.join("ready.flag");
    let stop = Arc::new(AtomicBool::new(false));

    let ckpt_handle = if mode == "checkpoint_storm" {
        let srv_c = Arc::clone(&srv);
        let stop_c = Arc::clone(&stop);
        Some(std::thread::spawn(move || {
            while !stop_c.load(Ordering::Acquire) {
                let _ = srv_c.checkpoint();
                std::thread::sleep(Duration::from_millis(8));
            }
        }))
    } else {
        None
    };

    let mut uncommitted_handles = Vec::new();
    for u in 0..4i64 {
        let srv_u = Arc::clone(&srv);
        uncommitted_handles.push(std::thread::spawn(move || {
            let sid = srv_u.create_session();
            srv_u.execute_in_session(sid, "BEGIN").unwrap();
            let uncomm_id = 900_000 + u;
            let payload = expected_payload(uncomm_id, mitrdb_storage::MAX_OVERFLOW_PAYLOAD_BYTES);
            srv_u
                .execute_sql_params_in_session(
                    sid,
                    "INSERT INTO sigkill_rows VALUES ($1, $2, $3)",
                    &[val(uncomm_id), val(-1), val(payload)],
                )
                .unwrap();
            loop {
                std::thread::sleep(Duration::from_millis(50));
            }
        }));
    }

    let mut writer_handles = Vec::new();
    for w in 0..8i64 {
        let srv_w = Arc::clone(&srv);
        let ack_w = Arc::clone(&ack_log);
        writer_handles.push(std::thread::spawn(move || {
            let sid = srv_w.create_session();
            let mut seq = 0i64;
            loop {
                let id = (w + 1) * 10_000 + seq;
                let len = mitrdb_storage::MAX_OVERFLOW_PAYLOAD_BYTES;
                let payload = expected_payload(id, len);

                srv_w.execute_in_session(sid, "BEGIN").unwrap();
                srv_w
                    .execute_sql_params_in_session(
                        sid,
                        "INSERT INTO sigkill_rows VALUES ($1, $2, $3)",
                        &[val(id), val(w), val(payload)],
                    )
                    .unwrap();
                srv_w.execute_in_session(sid, "COMMIT").unwrap();

                {
                    let mut f = ack_w.lock().unwrap();
                    writeln!(f, "{id}:{len}").unwrap();
                    f.sync_data().unwrap();
                }

                seq += 1;
                std::thread::sleep(Duration::from_millis(2));
            }
        }));
    }

    loop {
        let count = BufReader::new(File::open(dir.join("acked.log")).unwrap())
            .lines()
            .count();
        if count >= 40 {
            File::create(&ready_file).unwrap().sync_all().unwrap();
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }

    std::thread::sleep(Duration::from_secs(30));
    stop.store(true, Ordering::Release);
    if let Some(h) = ckpt_handle {
        let _ = h.join();
    }
    for h in writer_handles {
        let _ = h.join();
    }
    for h in uncommitted_handles {
        let _ = h.join();
    }
}

fn spawn_and_sigkill_verify(test_fn_name: &str, mode: &str) {
    if let Ok(child_mode) = std::env::var("MITRDB_CRASH_CHILD")
        && child_mode == mode
    {
        let dir = PathBuf::from(std::env::var("MITRDB_CRASH_DIR").unwrap());
        run_child_workload(&child_mode, &dir);
        return;
    }

    let dir = temp_dir(mode);
    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .args(["--exact", test_fn_name, "--nocapture"])
        .env("MITRDB_CRASH_CHILD", mode)
        .env("MITRDB_CRASH_DIR", &dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let ready_flag = dir.join("ready.flag");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !ready_flag.exists() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for child workload to become ready"
        );
        if let Some(status) = child.try_wait().unwrap() {
            panic!("child exited prematurely before SIGKILL: {status}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    std::thread::sleep(Duration::from_millis(80));
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(!status.success(), "expected non-zero exit from SIGKILL");

    let ack_file = File::open(dir.join("acked.log")).unwrap();
    let mut acked: Vec<(i64, usize)> = Vec::new();
    for line in BufReader::new(ack_file).lines() {
        let line = line.unwrap();
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split(':');
        let id: i64 = parts.next().unwrap().parse().unwrap();
        let len: usize = parts.next().unwrap().parse().unwrap();
        acked.push((id, len));
    }
    assert!(
        acked.len() >= 40,
        "expected >= 40 acknowledged commits before SIGKILL, got {}",
        acked.len()
    );

    let (recovered, report) = Server::open(dir.join("t.db"), dir.join("t.wal"), 256).unwrap();
    assert!(
        report.aborted_txns.len() >= 4 && report.undone_records >= 4,
        "expected at least 4 uncommitted transactions undone after SIGKILL, got {:?}",
        report
    );

    for &(id, len) in &acked {
        let row = recovered
            .table("sigkill_rows")
            .find()
            .columns(&["id", "payload"])
            .filter("id", "=", val(id))
            .one()
            .unwrap()
            .unwrap_or_else(|| {
                let all = recovered.execute_sql("SELECT id FROM sigkill_rows");
                panic!(
                    "acknowledged row id={id} lost after SIGKILL; report={report:?}; all={all:?}"
                );
            });
        assert_eq!(row[0], val(id));
        assert_eq!(row[1], Value::Text(expected_payload(id, len)));
    }

    let leaked_uncommitted = recovered
        .table("sigkill_rows")
        .find()
        .filter("id", ">=", val(900_000))
        .count()
        .unwrap();
    assert_eq!(leaked_uncommitted, 0, "uncommitted rows survived SIGKILL");

    let total_rows = recovered.table("sigkill_rows").count().unwrap();
    assert!(
        total_rows >= acked.len(),
        "expected at least {} committed rows, got {}",
        acked.len(),
        total_rows
    );

    recovered
        .execute_sql_params(
            "INSERT INTO sigkill_rows VALUES ($1, $2, $3)",
            &[
                val(777_777),
                val(99),
                val(expected_payload(
                    777_777,
                    mitrdb_storage::MAX_OVERFLOW_PAYLOAD_BYTES,
                )),
            ],
        )
        .unwrap();
    let check = recovered
        .execute_sql_params("SELECT id FROM sigkill_rows WHERE id = $1", &[val(777_777)])
        .unwrap();
    match check {
        ExecutionResult::Rows { rows, .. } => assert_eq!(rows.len(), 1),
        other => panic!("unexpected result: {other:?}"),
    }
    recovered.checkpoint().unwrap();
    let vac = recovered.vacuum();
    assert!(vac.horizon_ts > 0);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sigkill_concurrent_group_commit_and_16kb_overflow() {
    spawn_and_sigkill_verify(
        "sigkill_concurrent_group_commit_and_16kb_overflow",
        "overflow_group_commit",
    );
}

#[test]
fn sigkill_during_active_checkpoint_with_overflow_writes() {
    spawn_and_sigkill_verify(
        "sigkill_during_active_checkpoint_with_overflow_writes",
        "checkpoint_storm",
    );
}
