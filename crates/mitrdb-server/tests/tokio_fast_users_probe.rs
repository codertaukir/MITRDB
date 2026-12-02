use mitrdb_server::network_tokio::spawn_tokio_tcp_server;
use mitrdb_server::{Server, TcpServerConfig};
use std::fs::File;
use std::io::{BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("tls")
        .join(name)
}
fn key_copy(tag: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let dst = std::env::temp_dir().join(format!("mitrdb-fastusers-key-{tag}.pem"));
    std::fs::copy(fixture("server-key.pem"), &dst).unwrap();
    std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o600)).unwrap();
    dst
}
fn tls_client(
    addr: SocketAddr,
) -> std::io::Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let f = File::open(fixture("ca.pem"))?;
    let mut r = BufReader::new(f);
    let roots = CertificateDer::pem_reader_iter(&mut r)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| std::io::Error::other(format!("CA: {e}")))?;
    let mut store = rustls::RootCertStore::empty();
    for x in roots {
        store
            .add(x)
            .map_err(|e| std::io::Error::other(format!("CA add: {e}")))?;
    }
    let cfg = rustls::ClientConfig::builder()
        .with_root_certificates(store)
        .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from("localhost".to_owned())
        .map_err(|e| std::io::Error::other(format!("name: {e}")))?;
    let conn = rustls::ClientConnection::new(Arc::new(cfg), name)
        .map_err(|e| std::io::Error::other(format!("client: {e}")))?;
    let sock = TcpStream::connect(addr)?;
    sock.set_read_timeout(Some(Duration::from_secs(10)))?;
    sock.set_write_timeout(Some(Duration::from_secs(10)))?;
    sock.set_nodelay(true)?;
    Ok(rustls::StreamOwned::new(conn, sock))
}
fn send<S: Read + Write>(s: &mut S, p: &[u8]) {
    let mut b = Vec::with_capacity(4 + p.len());
    b.extend_from_slice(&(p.len() as u32).to_be_bytes());
    b.extend_from_slice(p);
    s.write_all(&b).unwrap();
}
fn recv<S: Read + Write>(s: &mut S) -> Option<String> {
    let mut h = [0u8; 4];
    s.read_exact(&mut h).ok()?;
    let n = u32::from_be_bytes(h) as usize;
    let mut body = vec![0u8; n];
    s.read_exact(&mut body).ok()?;
    Some(String::from_utf8_lossy(&body).to_string())
}
fn must_ok(r: &str) {
    assert!(
        r.contains("\"status\":\"ok\"") || r.contains("PONG"),
        "not ok: {r}"
    );
}

#[test]
fn tokio_fast_users_secured() {
    let n: usize = std::env::var("FAST_USERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(32);
    let per_user: usize = std::env::var("FAST_ROWS_PER_USER")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let tag = format!("{}_{}_{}", std::process::id(), n, per_user);
    let dir = std::env::temp_dir().join(format!("mitrdb_tokio_fastusers_{tag}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let server = Arc::new(
        Server::open(dir.join("t.db"), dir.join("t.wal"), 128)
            .unwrap()
            .0,
    );
    let cfg = TcpServerConfig {
        bind_addr: ([127, 0, 0, 1], 0).into(),
        auth_token: Some(Zeroizing::new(
            "fast-users-secure-token-32-bytes!".to_string(),
        )),
        tls_cert_path: Some(fixture("server-cert.pem")),
        tls_key_path: Some(key_copy(&tag)),
        ..TcpServerConfig::default()
    };
    let handle = spawn_tokio_tcp_server(server.clone(), cfg).unwrap();
    let addr = handle.bound_addr;
    // setup table via one secured client
    {
        let mut s = tls_client(addr).unwrap();
        send(&mut s, b"MITRDB/1");
        must_ok(&recv(&mut s).unwrap());
        send(&mut s, b"AUTH fast-users-secure-token-32-bytes!");
        must_ok(&recv(&mut s).unwrap());
        send(
            &mut s,
            b"CREATE TABLE fast_users (id INTEGER PRIMARY KEY, body TEXT)",
        );
        must_ok(&recv(&mut s).unwrap());
    }
    let barrier = Arc::new(Barrier::new(n + 1));
    let mut threads = Vec::with_capacity(n);
    let start = Instant::now();
    for uid in 0..n {
        let b = Arc::clone(&barrier);
        threads.push(std::thread::spawn(move || {
            let hs_start = Instant::now();
            let mut s = tls_client(addr).expect("tls connect");
            let hs = hs_start.elapsed();
            send(&mut s, b"MITRDB/1");
            let h = recv(&mut s).expect("hello");
            assert!(h.contains("MITRDB/1"), "{h}");
            send(&mut s, b"AUTH fast-users-secure-token-32-bytes!");
            let a = recv(&mut s).expect("auth");
            assert!(a.contains("authenticated"), "{a}");
            b.wait();
            let mut lats: Vec<u128> = Vec::with_capacity(per_user);
            let mut errs = 0usize;
            let batch: usize = std::env::var("FAST_BATCH")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1);
            for i in 0..per_user {
                let use_async = std::env::var("FAST_ASYNC")
                    .map(|v| v == "1")
                    .unwrap_or(false);
                let mut vals = String::new();
                for b in 0..batch {
                    let bid = (uid as i64) * 1_000_000 + (i as i64) * (batch as i64) + b as i64;
                    if b > 0 {
                        vals.push_str(", ");
                    }
                    vals.push_str(&format!("({bid}, 'u{uid}-msg{i}-{b}')"));
                }
                let base = format!("INSERT INTO fast_users (id, body) VALUES {vals}");
                let sql = if use_async {
                    format!("ASYNC {base}")
                } else {
                    base
                };
                let t0 = Instant::now();
                send(&mut s, sql.as_bytes());
                match recv(&mut s) {
                    Some(r) if r.contains("\"status\":\"ok\"") => {}
                    _ => errs += 1,
                }
                lats.push(t0.elapsed().as_micros());
            }
            lats.sort_unstable();
            let p50 = lats[lats.len() / 2];
            let p99 = lats[(lats.len() * 99) / 100];
            (hs.as_millis(), p50, p99, errs)
        }));
    }
    barrier.wait();
    let mut hs_all = Vec::new();
    let mut p50_all = Vec::new();
    let mut p99_all = Vec::new();
    let mut errs = 0usize;
    for t in threads {
        let (hs, p50, p99, e) = t.join().unwrap();
        hs_all.push(hs);
        p50_all.push(p50);
        p99_all.push(p99);
        errs += e;
    }
    let total = start.elapsed();
    let batch_all: usize = std::env::var("FAST_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let rows = n * per_user * batch_all;
    hs_all.sort_unstable();
    p50_all.sort_unstable();
    p99_all.sort_unstable();
    println!(
        "RESULT fast_users_secured users={} per_user={} total_rows={} errs={} total={:?} rows_sec={:.0} hs_p50={}ms hs_p99={}ms req_p50={}us req_p99={}us",
        n,
        per_user,
        rows,
        errs,
        total,
        rows as f64 / total.as_secs_f64(),
        hs_all[hs_all.len() / 2],
        hs_all[(hs_all.len() * 99) / 100],
        p50_all[p50_all.len() / 2],
        p99_all[(p99_all.len() * 99) / 100]
    );
    assert_eq!(errs, 0, "fast users had errors");
    handle.shutdown();
    handle.join();
    let _ = std::fs::remove_dir_all(&dir);
}
