use mitrdb_server::network_tokio::spawn_tokio_tcp_server;
use mitrdb_server::{Server, TcpServerConfig};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;
fn start_tokio(
    tag: &str,
) -> (
    std::path::PathBuf,
    Arc<Server>,
    mitrdb_server::network_tokio::TokioTcpHandle,
) {
    let dir =
        std::env::temp_dir().join(format!("mitrdb_tokio_blob_{}_{}", std::process::id(), tag));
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
    let handle = spawn_tokio_tcp_server(server.clone(), cfg).unwrap();
    (dir, server, handle)
}
fn send_frame(s: &mut TcpStream, p: &[u8]) {
    let mut b = Vec::with_capacity(4 + p.len());
    b.extend_from_slice(&(p.len() as u32).to_be_bytes());
    b.extend_from_slice(p);
    s.write_all(&b).unwrap();
}
fn send_text(s: &mut TcpStream, t: &str) {
    send_frame(s, t.as_bytes());
}
fn recv_frame(s: &mut TcpStream) -> Vec<u8> {
    let mut h = [0u8; 4];
    s.read_exact(&mut h).unwrap();
    let n = u32::from_be_bytes(h) as usize;
    let mut body = vec![0u8; n];
    s.read_exact(&mut body).unwrap();
    body
}
fn recv_text(s: &mut TcpStream) -> String {
    String::from_utf8_lossy(&recv_frame(s)).to_string()
}
fn hello(s: &mut TcpStream) {
    send_text(s, "MITRDB/1");
    let h = recv_text(s);
    assert!(h.contains("MITRDB/1"), "hello: {h}");
}
#[test]
fn tokio_blob_upload_binary_chunk_finish() {
    let (_dir, _srv, handle) = start_tokio("ok");
    let addr = handle.bound_addr;
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    hello(&mut s);
    send_text(&mut s, "BLOB_UPLOAD_START");
    let r = recv_text(&mut s);
    assert!(r.contains("BLOB_UPLOAD_STARTED"), "START: {r}");
    let chunk1: Vec<u8> = (0..100)
        .map(|i| if i % 2 == 0 { 0xFF } else { 0xFE })
        .collect();
    send_frame(&mut s, &chunk1);
    let r = recv_text(&mut s);
    assert!(r.contains("CHUNK_OK"), "chunk1: {r}");
    assert!(!r.contains("INVALID_UTF8"), "binary chunk rejected: {r}");
    let chunk2 = vec![0x89u8; 65536];
    send_frame(&mut s, &chunk2);
    let r = recv_text(&mut s);
    assert!(r.contains("CHUNK_OK"), "chunk2 64K: {r}");
    send_text(&mut s, "BLOB_UPLOAD_FINISH");
    let r = recv_text(&mut s);
    assert!(
        r.contains("BlobRef") || r.contains("blob_ref") || r.contains("head_page"),
        "FINISH: {r}"
    );
    assert!(r.contains("65636"), "FINISH total_len: {r}");
    handle.shutdown();
    handle.join();
}
#[test]
fn tokio_blob_chunk_over_64k_rejected() {
    let (_dir, _srv, handle) = start_tokio("over");
    let addr = handle.bound_addr;
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    hello(&mut s);
    send_text(&mut s, "BLOB_UPLOAD_START");
    let r = recv_text(&mut s);
    assert!(r.contains("BLOB_UPLOAD_STARTED"), "START: {r}");
    let big = vec![0xAAu8; 65537];
    send_frame(&mut s, &big);
    let r = recv_text(&mut s);
    assert!(
        r.contains("CHUNK_TOO_LARGE") || r.contains("error"),
        "over-64K: {r}"
    );
    let small = vec![0x01u8; 10];
    send_frame(&mut s, &small);
    let r = recv_text(&mut s);
    assert!(r.contains("CHUNK_OK"), "small after reject: {r}");
    send_text(&mut s, "BLOB_UPLOAD_FINISH");
    let r = recv_text(&mut s);
    assert!(r.contains("10"), "FINISH total_len should be 10 only: {r}");
    handle.shutdown();
    handle.join();
}
#[test]
fn tokio_blob_download_roundtrip() {
    let (_dir, _srv, handle) = start_tokio("dl");
    let addr = handle.bound_addr;
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    hello(&mut s);
    send_text(&mut s, "BLOB_UPLOAD_START");
    let r = recv_text(&mut s);
    assert!(r.contains("BLOB_UPLOAD_STARTED"), "START: {r}");
    let payload: Vec<u8> = (0..5000).map(|i| (i % 251) as u8).collect();
    send_frame(&mut s, &payload);
    let r = recv_text(&mut s);
    assert!(r.contains("CHUNK_OK"), "chunk: {r}");
    send_text(&mut s, "BLOB_UPLOAD_FINISH");
    let fin = recv_text(&mut s);
    assert!(fin.contains("head_page"), "FINISH: {fin}");
    let head: u64 = fin
        .split("head_page_id")
        .nth(1)
        .unwrap()
        .split(|c: char| !c.is_ascii_digit())
        .find(|x| !x.is_empty())
        .unwrap()
        .parse()
        .unwrap();
    let total: u64 = fin
        .split("total_len")
        .nth(1)
        .unwrap()
        .split(|c: char| !c.is_ascii_digit())
        .find(|x| !x.is_empty())
        .unwrap()
        .parse()
        .unwrap();
    let crc: u64 = fin
        .split("payload_crc32c")
        .nth(1)
        .unwrap()
        .split(|c: char| !c.is_ascii_digit())
        .find(|x| !x.is_empty())
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(total, 5000);
    let dl_req = format!("BLOB_DOWNLOAD_STREAM {} {} {}", head, total, crc);
    send_text(&mut s, &dl_req);
    let hdr = recv_text(&mut s);
    assert!(hdr.contains("BLOB_DOWNLOAD_START"), "DL HDR: {hdr}");
    let chunk = recv_frame(&mut s);
    assert_eq!(chunk, payload, "download bytes mismatch");
    let end = recv_text(&mut s);
    assert!(end.contains("BLOB_DOWNLOAD_END"), "DL END: {end}");
    handle.shutdown();
    handle.join();
}
