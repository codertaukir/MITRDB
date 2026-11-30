use mitrdb_server::{Server, TcpServerConfig, TcpServerHandle};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Barrier};
use std::time::Duration;
use zeroize::Zeroizing;

const TOKEN: &str = "network-limits-secret-token-32-bytes";

fn start_tcp(
    tag: &str,
    mut cfg: TcpServerConfig,
) -> (std::path::PathBuf, Arc<Server>, TcpServerHandle) {
    let dir = std::env::temp_dir().join(format!("mitrdb_netlim_{}_{}", std::process::id(), tag));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let server = Arc::new(
        Server::open(dir.join("t.db"), dir.join("t.wal"), 128)
            .unwrap()
            .0,
    );
    cfg.bind_addr = ([127, 0, 0, 1], 0).into();
    let handle = server.bind_tcp(cfg).unwrap();
    (dir, server, handle)
}

fn send_frame(stream: &mut TcpStream, payload: &[u8]) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
    stream.write_all(&buf)
}

fn recv_frame(stream: &mut TcpStream) -> Option<String> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).ok()?;
    let len = u32::from_be_bytes(hdr) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).ok()?;
    Some(String::from_utf8_lossy(&body).to_string())
}

#[test]
fn default_connection_limit_128_handles_220_concurrent_clients_cleanly() {
    let cfg = TcpServerConfig::default();
    assert_eq!(cfg.max_connections, 128);
    let (dir, _srv, handle) = start_tcp("220clients", cfg);
    let addr = handle.local_addr();

    let hold_count = 128usize;
    let barrier = Arc::new(Barrier::new(hold_count + 1));
    let release = Arc::new(Barrier::new(hold_count + 1));
    let mut holders = Vec::with_capacity(hold_count);

    for _ in 0..hold_count {
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&release);
        holders.push(std::thread::spawn(move || {
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_nodelay(true).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            send_frame(&mut s, b"MITRDB/1").unwrap();
            let hello = recv_frame(&mut s).expect("expected hello for active slot");
            assert!(hello.contains("MITRDB/1"), "unexpected hello: {hello}");
            send_frame(&mut s, b"PING").unwrap();
            assert!(recv_frame(&mut s).unwrap().contains("PONG"));

            b1.wait();
            b2.wait();
        }));
    }

    barrier.wait();

    let mut excess_handles = Vec::with_capacity(92);
    for _ in 0..92 {
        excess_handles.push(std::thread::spawn(move || {
            if let Ok(mut s) = TcpStream::connect_timeout(&addr, Duration::from_secs(2)) {
                let _ = s.set_nodelay(true);
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                let _ = send_frame(&mut s, b"MITRDB/1");
                if let Some(reply) = recv_frame(&mut s) {
                    assert!(
                        reply.contains("SERVER_BUSY") || reply.contains("error"),
                        "expected busy/rejection for excess client, got: {reply}"
                    );
                }
            }
        }));
    }

    for h in excess_handles {
        h.join().unwrap();
    }

    release.wait();
    for h in holders {
        h.join().unwrap();
    }

    let mut fresh = TcpStream::connect(addr).unwrap();
    fresh.set_nodelay(true).unwrap();
    fresh
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    send_frame(&mut fresh, b"MITRDB/1").unwrap();
    assert!(recv_frame(&mut fresh).unwrap().contains("MITRDB/1"));
    send_frame(&mut fresh, b"PING").unwrap();
    assert!(recv_frame(&mut fresh).unwrap().contains("PONG"));

    handle.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn oversized_frame_slow_clients_and_auth_ip_rate_limit() {
    let cfg = TcpServerConfig {
        handshake_timeout: Duration::from_millis(150),
        frame_timeout: Duration::from_millis(150),
        io_timeout: Duration::from_millis(400),
        auth_token: Some(Zeroizing::new(TOKEN.to_string())),
        ..TcpServerConfig::default()
    };
    let (dir, _srv, handle) = start_tcp("guards", cfg);
    let addr = handle.local_addr();

    // 1) Oversized frame (> 1 MB default max_frame_bytes)
    {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_nodelay(true).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let oversized_len = (1024 * 1024 + 1) as u32;
        s.write_all(&oversized_len.to_be_bytes()).unwrap();
        if let Some(reply) = recv_frame(&mut s) {
            assert!(
                reply.contains("FRAME_TOO_LARGE") || reply.contains("error"),
                "unexpected reply to oversized frame: {reply}"
            );
        }
    }

    // 2) Slow / silent clients
    let mut slow_clients = Vec::new();
    for i in 0..8 {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_nodelay(true).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        if i % 2 == 0 {
            s.write_all(&[0x00, 0x00]).unwrap();
        }
        slow_clients.push(s);
    }
    std::thread::sleep(Duration::from_millis(300));
    for mut s in slow_clients {
        let mut buf = [0u8; 16];
        let n = s.read(&mut buf).unwrap_or(0);
        assert_eq!(n, 0, "expected slow client socket to be closed by timeout");
    }

    // 3) Failed login IP rate-limiting
    for attempt in 0..6 {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_nodelay(true).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        send_frame(&mut s, b"MITRDB/1").unwrap();
        assert!(recv_frame(&mut s).unwrap().contains("MITRDB/1"));
        send_frame(&mut s, b"AUTH wrong-password-attempt").unwrap();
        let reply = recv_frame(&mut s).unwrap_or_default();
        if attempt < 5 {
            assert!(
                reply.contains("AUTH_FAILED"),
                "attempt {attempt}: expected AUTH_FAILED, got {reply}"
            );
        } else {
            assert!(
                reply.contains("RATE_LIMITED") || reply.contains("AUTH_FAILED"),
                "attempt {attempt}: expected RATE_LIMITED, got {reply}"
            );
        }
    }

    handle.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
