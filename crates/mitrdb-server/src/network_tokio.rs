use crate::network::{error_json, load_tls_config, success_json};
use crate::{Server, TcpServerConfig};
use mitrdb_storage::OverflowDescriptorV2;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::thread::{self, JoinHandle as StdJoin};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_rustls::TlsAcceptor;

type TokioAuthMap = Arc<Mutex<HashMap<IpAddr, VecDeque<Instant>>>>;

pub struct TokioTcpHandle {
    shutdown: Arc<AtomicBool>,
    thread: Option<StdJoin<()>>,
    pub bound_addr: SocketAddr,
}

impl TokioTcpHandle {
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
    }
    pub fn join(mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

pub fn spawn_tokio_tcp_server(
    server: Arc<Server>,
    config: TcpServerConfig,
) -> io::Result<TokioTcpHandle> {
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown2 = shutdown.clone();
    let (tx, rx) = std::sync::mpsc::channel::<io::Result<SocketAddr>>();
    let th = thread::spawn(move || {
        let workers = config
            .tokio_worker_threads
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(4)
            })
            .max(1);
        let max_blocking = config.tokio_max_blocking_threads.unwrap_or(512).max(1);
        let rt = match tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .max_blocking_threads(max_blocking)
            .enable_all()
            .build()
        {
            Ok(r) => r,
            Err(e) => {
                let _ = tx.send(Err(e));
                return;
            }
        };
        rt.block_on(async move {
            if let Err(e) = run_tokio_server(server, config, shutdown2, tx.clone()).await {
                let _ = tx.send(Err(e));
            }
        });
    });
    let bound = rx
        .recv()
        .map_err(|e| io::Error::other(format!("tokio spawn failed: {e}")))??;
    Ok(TokioTcpHandle {
        shutdown,
        thread: Some(th),
        bound_addr: bound,
    })
}

async fn run_tokio_server(
    server: Arc<Server>,
    config: TcpServerConfig,
    shutdown: Arc<AtomicBool>,
    tx: std::sync::mpsc::Sender<io::Result<SocketAddr>>,
) -> io::Result<SocketAddr> {
    let listener = TcpListener::bind(config.bind_addr).await?;
    let bound = listener.local_addr()?;
    let _ = tx.send(Ok(bound));
    let acceptor: Option<TlsAcceptor> = match (&config.tls_cert_path, &config.tls_key_path) {
        (Some(cert), Some(key)) => {
            let cfg = load_tls_config(cert, key).map_err(|e| io::Error::other(e.to_string()))?;
            Some(TlsAcceptor::from(cfg))
        }
        _ => None,
    };
    let sem = Arc::new(Semaphore::new(config.max_connections.max(1)));
    let db_workers = config
        .db_max_concurrent
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
                * 16
        })
        .max(1);
    let db_sem = Arc::new(Semaphore::new(db_workers));
    let auth_map: TokioAuthMap = Arc::new(Mutex::new(HashMap::new()));
    let active_uploads = Arc::new(AtomicUsize::new(0));
    loop {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        let accept_fut = listener.accept();
        let accepted = tokio::time::timeout(Duration::from_millis(100), accept_fut).await;
        let (stream, peer) = match accepted {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                if shutdown.load(Ordering::Acquire) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
                let _ = e;
                continue;
            }
            Err(_) => {
                // Idle tick (old blocking accept-loop parity): poisoned commits
                // resolve only when disk heals + no new statement arrives.
                // Blocking WAL work goes to blocking pool, accept loop yields.
                if server.txn_manager().poisoned_commit_count() > 0 {
                    let srv = server.clone();
                    let _ = tokio::task::spawn_blocking(move || srv.resolve_poisoned()).await;
                }
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let permit = match sem.clone().acquire_owned().await {
            Ok(p) => p,
            Err(_) => break,
        };
        let srv = server.clone();
        let cfg = config.clone();
        let sd = shutdown.clone();
        let am = auth_map.clone();
        let acc = acceptor.clone();
        let dbs = db_sem.clone();
        let au = active_uploads.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Some(a) = acc {
                if let Ok(tls) = a.accept(stream).await {
                    serve_conn(tls, peer, srv, cfg, sd, am, dbs, au).await;
                }
            } else {
                serve_conn(stream, peer, srv, cfg, sd, am, dbs, au).await;
            }
        });
    }
    Ok(bound)
}

async fn serve_conn<S>(
    mut stream: S,
    peer: SocketAddr,
    server: Arc<Server>,
    config: TcpServerConfig,
    _shutdown: Arc<AtomicBool>,
    auth_map: TokioAuthMap,
    db_sem: Arc<Semaphore>,
    active_uploads: Arc<AtomicUsize>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let peer_ip = peer.ip();
    let hello = match read_frame_tokio(
        &mut stream,
        config.max_frame_bytes,
        std::cmp::min(config.handshake_timeout, config.frame_timeout),
    )
    .await
    {
        Ok(Some(v)) => v,
        _ => return,
    };
    if hello != b"MITRDB/1".to_vec() {
        let _ = write_frame_tokio(&mut stream, &b"{\"status\":\"error\",\"code\":\"PROTOCOL_MISMATCH\",\"error\":\"send MITRDB/1 as the first frame\"}".to_vec(), config.max_frame_bytes).await;
        return;
    }
    let _ = write_frame_tokio(
        &mut stream,
        &b"{\"status\":\"ok\",\"protocol\":\"MITRDB/1\"}".to_vec(),
        config.max_frame_bytes,
    )
    .await;
    let mut pending_token: Option<std::sync::Arc<crate::scoped_auth::ScopedToken>> = None;
    if crate::scoped_auth::is_auth_enabled() || config.auth_token.is_some() {
        if auth_limited(&auth_map, peer_ip, Instant::now()) {
            let _ = write_frame_tokio(&mut stream, &b"{\"status\":\"error\",\"code\":\"AUTH_RATE_LIMITED\",\"error\":\"authentication temporarily rate limited\"}".to_vec(), config.max_frame_bytes).await;
            return;
        }
        let auth_frame = match read_frame_tokio(
            &mut stream,
            config.max_frame_bytes,
            std::cmp::min(config.handshake_timeout, config.frame_timeout),
        )
        .await
        {
            Ok(Some(v)) => v,
            _ => return,
        };
        let frame_str = String::from_utf8_lossy(&auth_frame).to_string();
        match crate::scoped_auth::authenticate_legacy_frame(
            &frame_str,
            config.auth_token.as_ref().map(|v| v.as_str()),
        ) {
            Some(tok) => {
                clear_auth_fail(&auth_map, peer_ip);
                pending_token = Some(tok);
                let _ = write_frame_tokio(
                    &mut stream,
                    &b"{\"status\":\"ok\",\"authenticated\":true}".to_vec(),
                    config.max_frame_bytes,
                )
                .await;
            }
            None => {
                record_auth_fail(&auth_map, peer_ip, Instant::now());
                let _ = write_frame_tokio(&mut stream, &b"{\"status\":\"error\",\"code\":\"AUTH_FAILED\",\"error\":\"authentication failed\"}".to_vec(), config.max_frame_bytes).await;
                return;
            }
        }
    }
    let session_id = server.create_session();
    if let Some(tok) = pending_token {
        crate::scoped_auth::bind_session(session_id, &tok);
    }
    let mut uploading = false;
    let mut upload_started: Option<Instant> = None;
    let mut upload_last: Option<Instant> = None;
    loop {
        let read_timeout = if uploading {
            let idle_deadline =
                upload_last.and_then(|last| last.checked_add(config.blob_idle_timeout));
            let total_deadline =
                upload_started.and_then(|start| start.checked_add(config.blob_total_timeout));
            let deadline = match (idle_deadline, total_deadline) {
                (Some(i), Some(tt)) => Some(std::cmp::min(i, tt)),
                (Some(i), None) => Some(i),
                (None, Some(tt)) => Some(tt),
                (None, None) => None,
            };
            match deadline {
                Some(d) => match d.checked_duration_since(Instant::now()) {
                    Some(rem) => rem,
                    None => {
                        let srv_ab = server.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            let _ = srv_ab.abort_blob_write(session_id);
                        })
                        .await;
                        uploading = false;
                        upload_started = None;
                        upload_last = None;
                        active_uploads.fetch_sub(1, Ordering::AcqRel);
                        break;
                    }
                },
                None => config.frame_timeout,
            }
        } else {
            config.frame_timeout
        };
        let req_bytes =
            match read_frame_tokio(&mut stream, config.max_frame_bytes, read_timeout).await {
                Ok(Some(v)) => v,
                Ok(None) => break,
                Err(_) => {
                    if uploading {
                        let srv_ab = server.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            let _ = srv_ab.abort_blob_write(session_id);
                        })
                        .await;
                        uploading = false;
                        active_uploads.fetch_sub(1, Ordering::AcqRel);
                    }
                    break;
                }
            };
        if uploading {
            upload_last = Some(Instant::now());
            if req_bytes.as_slice() == b"BLOB_UPLOAD_FINISH" {
                uploading = false;
                upload_started = None;
                upload_last = None;
                active_uploads.fetch_sub(1, Ordering::AcqRel);
                let srv2 = server.clone();
                let desc_res =
                    tokio::task::spawn_blocking(move || srv2.finish_blob_write(session_id)).await;
                match desc_res {
                    Ok(Ok(desc)) => {
                        let resp = format!(
                            r#"{{"status":"ok","result":{{"type":"blob_ref","head_page_id":{},"total_len":{},"payload_crc32c":{}}}}}"#,
                            desc.head_page_id, desc.total_len, desc.payload_crc32c
                        );
                        let _ = write_frame_tokio(
                            &mut stream,
                            &resp.into_bytes(),
                            config.max_frame_bytes,
                        )
                        .await;
                    }
                    Ok(Err(e)) => {
                        let _ = write_frame_tokio(
                            &mut stream,
                            &error_json("SQL_ERROR", &e.to_string()).into_bytes(),
                            config.max_frame_bytes,
                        )
                        .await;
                    }
                    Err(_) => {
                        let _ = write_frame_tokio(
                            &mut stream,
                            &error_json("SQL_ERROR", "spawn_blocking failed").into_bytes(),
                            config.max_frame_bytes,
                        )
                        .await;
                    }
                }
                continue;
            }
            if req_bytes.len() > 65536 {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("CHUNK_TOO_LARGE", "chunk frame must be <= 64KB").into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
            let srv2 = server.clone();
            let chunk = req_bytes.clone();
            let chunk_res =
                tokio::task::spawn_blocking(move || srv2.write_blob_chunk(session_id, &chunk))
                    .await;
            match chunk_res {
                Ok(Ok(())) => {
                    let resp = format!(
                        r#"{{"status":"ok","result":"CHUNK_OK","bytes":{}}}"#,
                        req_bytes.len()
                    );
                    let _ =
                        write_frame_tokio(&mut stream, &resp.into_bytes(), config.max_frame_bytes)
                            .await;
                }
                _ => {
                    let srv_ab = server.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = srv_ab.abort_blob_write(session_id);
                    })
                    .await;
                    uploading = false;
                    upload_started = None;
                    upload_last = None;
                    active_uploads.fetch_sub(1, Ordering::AcqRel);
                    let msg = match chunk_res {
                        Ok(Err(e)) => e.to_string(),
                        _ => "spawn_blocking failed".to_string(),
                    };
                    let _ = write_frame_tokio(
                        &mut stream,
                        &error_json("SQL_ERROR", &msg).into_bytes(),
                        config.max_frame_bytes,
                    )
                    .await;
                }
            }
            continue;
        }
        let req_str = match std::str::from_utf8(&req_bytes) {
            Ok(s) => s.trim().to_string(),
            Err(_) => {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("INVALID_UTF8", "request frame must contain UTF-8").into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
        };
        if req_str.eq_ignore_ascii_case("BLOB_UPLOAD_START") {
            let mut reserved = false;
            loop {
                let c = active_uploads.load(Ordering::Acquire);
                if c >= config.max_concurrent_uploads {
                    break;
                }
                if active_uploads
                    .compare_exchange(c, c + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    reserved = true;
                    break;
                }
            }
            if !reserved {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("TOO_MANY_UPLOADS", "max concurrent blob uploads reached")
                        .into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
            let srv2 = server.clone();
            let begin_res =
                tokio::task::spawn_blocking(move || srv2.begin_blob_write_default(session_id))
                    .await;
            match begin_res {
                Ok(Ok(())) => {
                    uploading = true;
                    upload_started = Some(Instant::now());
                    upload_last = Some(Instant::now());
                    let _ = write_frame_tokio(
                        &mut stream,
                        &b"{\"status\":\"ok\",\"result\":\"BLOB_UPLOAD_STARTED\"}".to_vec(),
                        config.max_frame_bytes,
                    )
                    .await;
                }
                _ => {
                    active_uploads.fetch_sub(1, Ordering::AcqRel);
                    let msg = match begin_res {
                        Ok(Err(e)) => e.to_string(),
                        _ => "spawn_blocking failed".to_string(),
                    };
                    let _ = write_frame_tokio(
                        &mut stream,
                        &error_json("SQL_ERROR", &msg).into_bytes(),
                        config.max_frame_bytes,
                    )
                    .await;
                }
            }
            continue;
        }
        if req_str
            .to_ascii_uppercase()
            .starts_with("BLOB_DOWNLOAD_RANGE ")
            || req_str
                .to_ascii_uppercase()
                .starts_with("BLOB_DOWNLOAD_STREAM ")
        {
            let parts: Vec<&str> = req_str.split_whitespace().collect();
            let parsed: Option<(u64, u64, u64, u64, u64)> =
                if parts[0].eq_ignore_ascii_case("BLOB_DOWNLOAD_RANGE") && parts.len() == 6 {
                    match (
                        parts[1].parse::<u64>().ok(),
                        parts[2].parse::<u64>().ok(),
                        parts[3].parse::<u64>().ok(),
                        parts[4].parse::<u64>().ok(),
                        parts[5].parse::<u64>().ok(),
                    ) {
                        (Some(h), Some(tot), Some(crc), Some(off), Some(ln)) => {
                            Some((h, tot, crc, off, ln))
                        }
                        _ => None,
                    }
                } else if parts[0].eq_ignore_ascii_case("BLOB_DOWNLOAD_STREAM") && parts.len() == 4
                {
                    match (
                        parts[1].parse::<u64>().ok(),
                        parts[2].parse::<u64>().ok(),
                        parts[3].parse::<u64>().ok(),
                    ) {
                        (Some(h), Some(tot), Some(crc)) => Some((h, tot, crc, 0, tot)),
                        _ => None,
                    }
                } else {
                    None
                };
            let (head, total, crc64, off, len) = match parsed {
                Some(v) => v,
                None => {
                    let _ = write_frame_tokio(&mut stream, &error_json("BAD_DOWNLOAD_ARGS", "expected BLOB_DOWNLOAD_RANGE head total crc offset len or BLOB_DOWNLOAD_STREAM head total crc").into_bytes(), config.max_frame_bytes).await;
                    continue;
                }
            };
            if crc64 > u32::MAX as u64 {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("BAD_DOWNLOAD_ARGS", "crc out of range").into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
            if off.checked_add(len).is_none_or(|end| end > total) {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("OUT_OF_RANGE", "offset+len exceeds total_len").into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
            let desc = OverflowDescriptorV2 {
                head_page_id: head,
                total_len: total,
                payload_crc32c: crc64 as u32,
            };
            let srv2 = server.clone();
            let open_res =
                tokio::task::spawn_blocking(move || srv2.open_blob_read(session_id, desc)).await;
            if let Ok(Err(e)) = open_res {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("SQL_ERROR", &e.to_string()).into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
            if open_res.is_err() {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("SQL_ERROR", "spawn_blocking failed").into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
            let chunks = len.div_ceil(65536);
            let hdr = format!(
                r#"{{"status":"ok","result":"BLOB_DOWNLOAD_START","bytes":{},"chunks":{}}}"#,
                len, chunks
            );
            let _ = write_frame_tokio(&mut stream, &hdr.into_bytes(), config.max_frame_bytes).await;
            let mut cur = off;
            let mut remain = len;
            let mut dl_err: Option<String> = None;
            while remain > 0 {
                let step = std::cmp::min(remain, 65536) as usize;
                let srv3 = server.clone();
                let read_res = tokio::task::spawn_blocking(move || {
                    srv3.read_blob_range(session_id, cur, step)
                })
                .await;
                match read_res {
                    Ok(Ok(bytes)) => {
                        if let Err(e) =
                            write_frame_tokio(&mut stream, &bytes, config.max_frame_bytes).await
                        {
                            dl_err = Some(e.to_string());
                            break;
                        }
                        cur += step as u64;
                        remain -= step as u64;
                    }
                    Ok(Err(e)) => {
                        dl_err = Some(e.to_string());
                        break;
                    }
                    Err(_) => {
                        dl_err = Some("spawn_blocking failed".to_string());
                        break;
                    }
                }
            }
            if let Some(msg) = dl_err {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("SQL_ERROR", &msg).into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
            } else {
                let end = format!(
                    r#"{{"status":"ok","result":"BLOB_DOWNLOAD_END","bytes":{}}}"#,
                    len
                );
                let _ =
                    write_frame_tokio(&mut stream, &end.into_bytes(), config.max_frame_bytes).await;
            }
            continue;
        }
        if req_str.eq_ignore_ascii_case("PING") {
            let _ = write_frame_tokio(
                &mut stream,
                &b"{\"status\":\"ok\",\"result\":\"PONG\"}".to_vec(),
                config.max_frame_bytes,
            )
            .await;
            continue;
        }
        if req_str.eq_ignore_ascii_case("HEALTH") {
            let _ = write_frame_tokio(
                &mut stream,
                &b"{\"status\":\"ok\",\"result\":\"READY\"}".to_vec(),
                config.max_frame_bytes,
            )
            .await;
            continue;
        }
        if req_str.eq_ignore_ascii_case("QUIT") {
            let _ = write_frame_tokio(
                &mut stream,
                &b"{\"status\":\"ok\",\"result\":\"BYE\"}".to_vec(),
                config.max_frame_bytes,
            )
            .await;
            break;
        }
        if req_str.is_empty() {
            let _ = write_frame_tokio(
                &mut stream,
                &error_json("EMPTY_REQUEST", "request frame is empty").into_bytes(),
                config.max_frame_bytes,
            )
            .await;
            continue;
        }
        let (is_async, sql_owned) =
            if req_str.len() >= 6 && req_str[..6].eq_ignore_ascii_case("ASYNC ") {
                (true, req_str[6..].trim_start().to_string())
            } else {
                (false, req_str.clone())
            };
        let db_permit = match db_sem.clone().acquire_owned().await {
            Ok(p) => p,
            Err(_) => {
                let _ = write_frame_tokio(
                    &mut stream,
                    &error_json("DB_OVERLOADED", "db semaphore closed").into_bytes(),
                    config.max_frame_bytes,
                )
                .await;
                continue;
            }
        };
        let srv2 = server.clone();
        let resp = tokio::task::spawn_blocking(move || {
            if is_async {
                match srv2.execute_in_session_async(session_id, &sql_owned) {
                    Ok(r) => success_json(&r),
                    Err(e) => error_json("SQL_ERROR", &e.to_string()),
                }
            } else {
                match srv2.execute_in_session(session_id, &req_str) {
                    Ok(r) => success_json(&r),
                    Err(e) => error_json("SQL_ERROR", &e.to_string()),
                }
            }
        })
        .await
        .unwrap_or_else(|_| error_json("SQL_ERROR", "spawn_blocking failed"));
        drop(db_permit);
        let _ = write_frame_tokio(&mut stream, &resp.into_bytes(), config.max_frame_bytes).await;
    }
    if uploading {
        let srv_ab = server.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = srv_ab.abort_blob_write(session_id);
        })
        .await;
        active_uploads.fetch_sub(1, Ordering::AcqRel);
    }
    let _ = server.close_session(session_id);
}

async fn read_frame_tokio<S>(
    stream: &mut S,
    max_frame: usize,
    timeout_dur: Duration,
) -> io::Result<Option<Vec<u8>>>
where
    S: AsyncRead + Unpin,
{
    let deadline = Instant::now() + timeout_dur;
    let mut header = [0u8; 4];
    let remain = deadline.saturating_duration_since(Instant::now());
    let read_res = tokio::time::timeout(remain, stream.read_exact(&mut header)).await;
    let n_res = match read_res {
        Ok(v) => v,
        Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "frame timeout")),
    };
    match n_res {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(header) as usize;
    if len > max_frame {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut body = vec![0u8; len];
    let remain2 = deadline.saturating_duration_since(Instant::now());
    let read2 = tokio::time::timeout(remain2, stream.read_exact(&mut body)).await;
    match read2 {
        Ok(Ok(_)) => Ok(Some(body)),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "frame timeout")),
    }
}

async fn write_frame_tokio<S>(stream: &mut S, payload: &Vec<u8>, max_frame: usize) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    if payload.len() > max_frame {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "response too large",
        ));
    }
    let len_bytes = (payload.len() as u32).to_be_bytes();
    stream.write_all(&len_bytes).await?;
    stream.write_all(payload).await?;
    stream.flush().await
}

fn prune_failures(list: &mut VecDeque<Instant>, now: Instant) {
    while list
        .front()
        .is_some_and(|at| now.saturating_duration_since(*at) >= Duration::from_secs(60))
    {
        list.pop_front();
    }
}
fn auth_limited(map: &TokioAuthMap, ip: IpAddr, now: Instant) -> bool {
    let Ok(mut m) = map.lock() else {
        return true;
    };
    if !m.contains_key(&ip) && m.len() >= 4096 {
        return true;
    }
    if let Some(v) = m.get_mut(&ip) {
        prune_failures(v, now);
        return v.len() >= 5;
    }
    false
}
fn record_auth_fail(map: &TokioAuthMap, ip: IpAddr, now: Instant) {
    if let Ok(mut m) = map.lock() {
        let e = m.entry(ip).or_default();
        prune_failures(e, now);
        e.push_back(now);
    }
}
fn clear_auth_fail(map: &TokioAuthMap, ip: IpAddr) {
    if let Ok(mut m) = map.lock() {
        m.remove(&ip);
    }
}
