use crate::network::{error_json, load_tls_config, success_json};
use crate::{Server, TcpServerConfig};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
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
            Err(_) => continue,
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
        tokio::spawn(async move {
            let _permit = permit;
            if let Some(a) = acc {
                if let Ok(tls) = a.accept(stream).await {
                    serve_conn(tls, peer, srv, cfg, sd, am, dbs).await;
                }
            } else {
                serve_conn(stream, peer, srv, cfg, sd, am, dbs).await;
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
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let peer_ip = peer.ip();
    let hello = match read_frame_tokio(
        &mut stream,
        config.max_frame_bytes,
        config.handshake_timeout,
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
            config.handshake_timeout,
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
    loop {
        let req_bytes =
            match read_frame_tokio(&mut stream, config.max_frame_bytes, config.frame_timeout).await
            {
                Ok(Some(v)) => v,
                Ok(None) => break,
                Err(_) => break,
            };
        let req_str = String::from_utf8_lossy(&req_bytes).to_string();
        let upper = req_str.to_ascii_uppercase();
        if upper.starts_with("BLOB_") {
            let _ = write_frame_tokio(
                &mut stream,
                &error_json(
                    "BLOB_NOT_SUPPORTED_TOKIO",
                    "BLOB on Tokio not yet enabled, use old TCP server",
                )
                .into_bytes(),
                config.max_frame_bytes,
            )
            .await;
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
    let mut header = [0u8; 4];
    let read_res = tokio::time::timeout(timeout_dur, stream.read_exact(&mut header)).await;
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
    let read2 = tokio::time::timeout(timeout_dur, stream.read_exact(&mut body)).await;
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
