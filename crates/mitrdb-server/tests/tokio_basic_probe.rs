use mitrdb_server::network_tokio::spawn_tokio_tcp_server;
use mitrdb_server::{Server, TcpServerConfig};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

fn send(s: &mut TcpStream, data: &[u8]) {
    let lb = (data.len() as u32).to_be_bytes();
    s.write_all(&lb).unwrap();
    s.write_all(data).unwrap();
}
fn recv(s: &mut TcpStream) -> String {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).unwrap();
    let len = u32::from_be_bytes(hdr) as usize;
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).unwrap();
    String::from_utf8_lossy(&body).to_string()
}
fn must_ok(r: &str) {
    assert!(r.contains("\"status\":\"ok\""), "{r}");
}

#[test]
fn tokio_basic() {
    let tag = std::process::id();
    let dir = std::env::temp_dir().join(format!("mitrdb_tokio_basic_{tag}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let server = Arc::new(
        Server::open(dir.join("t.db"), dir.join("t.wal"), 128)
            .unwrap()
            .0,
    );
    let cfg = TcpServerConfig {
        bind_addr: ([127, 0, 0, 1], 0).into(),
        ..TcpServerConfig::default()
    };
    let handle = spawn_tokio_tcp_server(server, cfg).unwrap();
    let addr = handle.bound_addr;
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    send(&mut s, b"MITRDB/1");
    must_ok(&recv(&mut s));
    send(&mut s, b"PING");
    let pong = recv(&mut s);
    assert!(pong.contains("PONG"), "{pong}");
    send(
        &mut s,
        b"CREATE TABLE tokio_basic (id INTEGER PRIMARY KEY, body TEXT)",
    );
    must_ok(&recv(&mut s));
    send(
        &mut s,
        b"INSERT INTO tokio_basic (id, body) VALUES (1, 'hello')",
    );
    must_ok(&recv(&mut s));
    send(&mut s, b"SELECT id, body FROM tokio_basic");
    let sel = recv(&mut s);
    assert!(sel.contains("hello"), "{sel}");
    send(
        &mut s,
        b"ASYNC INSERT INTO tokio_basic (id, body) VALUES (2, 'async-hello')",
    );
    must_ok(&recv(&mut s));
    send(&mut s, b"SELECT id, body FROM tokio_basic");
    let sel2 = recv(&mut s);
    assert!(sel2.contains("async-hello"), "{sel2}");
    send(&mut s, b"QUIT");
    let bye = recv(&mut s);
    assert!(bye.contains("BYE"), "{bye}");
    handle.shutdown();
    handle.join();
    let _ = std::fs::remove_dir_all(&dir);
    println!("TOKIO_BASIC PASS");
}
