use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, RwLock};

pub const SCOPE_READ: u32 = 1;
pub const SCOPE_WRITE: u32 = 2;
pub const SCOPE_DDL: u32 = 4;

pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequiredScope {
    Read,
    Write,
    Ddl,
    Txn,
    Unknown,
}

#[derive(Clone, Debug, Default)]
pub struct ScopeSet {
    pub global: u32,
    pub table: HashMap<String, u32>,
}

impl ScopeSet {
    fn has(&self, need: u32, table: Option<&str>) -> bool {
        if self.global & need != 0 {
            return true;
        }
        if let Some(t) = table {
            return self.table.get(t).map(|v| v & need != 0).unwrap_or(false);
        }
        false
    }
    pub fn allows(&self, req: RequiredScope, table: Option<&str>) -> bool {
        match req {
            RequiredScope::Read => self.has(SCOPE_READ, table),
            RequiredScope::Write => self.has(SCOPE_WRITE, table),
            RequiredScope::Ddl => self.global & SCOPE_DDL != 0,
            RequiredScope::Txn => true,
            RequiredScope::Unknown => false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ScopedToken {
    pub id: String,
    pub scopes: ScopeSet,
}

#[derive(Debug, Default)]
pub struct AuthStore {
    pub by_secret: HashMap<String, Arc<ScopedToken>>,
    pub by_id: HashMap<String, Arc<ScopedToken>>,
}

#[derive(Clone, Debug)]
pub struct SessionAuth {
    pub token_id: String,
    pub scopes: ScopeSet,
}

fn store_lock() -> &'static RwLock<Option<Arc<AuthStore>>> {
    static S: OnceLock<RwLock<Option<Arc<AuthStore>>>> = OnceLock::new();
    S.get_or_init(|| RwLock::new(None))
}

fn session_lock() -> &'static RwLock<HashMap<u64, SessionAuth>> {
    static S: OnceLock<RwLock<HashMap<u64, SessionAuth>>> = OnceLock::new();
    S.get_or_init(|| RwLock::new(HashMap::new()))
}

fn revoked_lock() -> &'static RwLock<HashSet<String>> {
    static S: OnceLock<RwLock<HashSet<String>>> = OnceLock::new();
    S.get_or_init(|| RwLock::new(HashSet::new()))
}

fn audit_lock() -> &'static Mutex<Vec<String>> {
    static S: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(Vec::new()))
}

fn audit_push(entry: String) {
    let mut g = audit_lock().lock().unwrap();
    if g.len() >= 1000 {
        g.drain(..100);
    }
    g.push(entry);
}

pub fn audit_entries() -> Vec<String> {
    audit_lock().lock().unwrap().clone()
}

pub fn is_auth_enabled() -> bool {
    store_lock().read().unwrap().is_some()
}

pub fn install_auth_store(store: AuthStore) {
    *store_lock().write().unwrap() = Some(Arc::new(store));
}

pub fn clear_for_tests() {
    *store_lock().write().unwrap() = None;
    session_lock().write().unwrap().clear();
    revoked_lock().write().unwrap().clear();
    audit_lock().lock().unwrap().clear();
}

pub fn authenticate_secret(secret: &str) -> Option<Arc<ScopedToken>> {
    let g = store_lock().read().unwrap();
    let store = g.as_ref()?;
    for (stored, tok) in store.by_secret.iter() {
        if constant_time_eq(stored.as_bytes(), secret.as_bytes()) {
            if revoked_lock().read().unwrap().contains(&tok.id) {
                return None;
            }
            return Some(tok.clone());
        }
    }
    None
}

pub fn authenticate_frame(frame: &str) -> Option<Arc<ScopedToken>> {
    let frame = frame.trim();
    let supplied = frame
        .strip_prefix("AUTH ")
        .or_else(|| frame.strip_prefix("auth "))?;
    let supplied = supplied.trim();
    if supplied.is_empty() {
        return None;
    }
    authenticate_secret(supplied)
}

pub fn authenticate_legacy_frame(frame: &str, legacy: Option<&str>) -> Option<Arc<ScopedToken>> {
    if is_auth_enabled() {
        return authenticate_frame(frame);
    }
    let secret = legacy?;
    let ft = frame.trim();
    let supplied = ft
        .strip_prefix("AUTH ")
        .or_else(|| ft.strip_prefix("auth "))?;
    let supplied = supplied.trim();
    if supplied.is_empty() {
        return None;
    }
    if !constant_time_eq(supplied.as_bytes(), secret.as_bytes()) {
        return None;
    }
    let mut scopes = ScopeSet::default();
    scopes.global = SCOPE_READ | SCOPE_WRITE | SCOPE_DDL;
    Some(Arc::new(ScopedToken {
        id: "legacy".to_string(),
        scopes,
    }))
}

pub fn install_legacy_if_needed(legacy: Option<&str>) {
    if is_auth_enabled() {
        return;
    }
    let Some(secret) = legacy else {
        return;
    };
    if secret.is_empty() {
        return;
    }
    let mut scopes = ScopeSet::default();
    scopes.global = SCOPE_READ | SCOPE_WRITE | SCOPE_DDL;
    let tok = Arc::new(ScopedToken {
        id: "legacy".to_string(),
        scopes,
    });
    let mut by_secret = HashMap::new();
    let mut by_id = HashMap::new();
    by_secret.insert(secret.to_string(), tok.clone());
    by_id.insert("legacy".to_string(), tok);
    install_auth_store(AuthStore { by_secret, by_id });
}

pub fn load_token_file(path: &Path) -> Result<AuthStore, String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta =
            std::fs::metadata(path).map_err(|e| format!("token file {}: {e}", path.display()))?;
        let mode = meta.permissions().mode();
        if mode & 0o077 != 0 {
            return Err(format!(
                "token file {} must be 0600, got {:o}",
                path.display(),
                mode & 0o777
            ));
        }
    }
    let content =
        std::fs::read_to_string(path).map_err(|e| format!("token file {}: {e}", path.display()))?;
    parse_token_file_content(&content)
}

pub fn bind_session(session_id: u64, token: &ScopedToken) {
    session_lock().write().unwrap().insert(
        session_id,
        SessionAuth {
            token_id: token.id.clone(),
            scopes: token.scopes.clone(),
        },
    );
}

pub fn unbind_session(session_id: u64) {
    session_lock().write().unwrap().remove(&session_id);
}

pub fn revoke_token(token_id: &str) {
    {
        let mut g = store_lock().write().unwrap();
        if let Some(arc) = g.as_ref() {
            let mut by_secret = HashMap::new();
            let mut by_id = HashMap::new();
            for (sec, tok) in arc.by_secret.iter() {
                if tok.id != token_id {
                    by_secret.insert(sec.clone(), tok.clone());
                }
            }
            for (id, tok) in arc.by_id.iter() {
                if tok.id != token_id {
                    by_id.insert(id.clone(), tok.clone());
                }
            }
            *g = Some(Arc::new(AuthStore { by_secret, by_id }));
        }
    }
    revoked_lock().write().unwrap().insert(token_id.to_string());
    session_lock()
        .write()
        .unwrap()
        .retain(|_, v| v.token_id != token_id);
    audit_push(format!("REVOKE token={token_id}"));
}

fn parse_one_scope(s: &str, out: &mut ScopeSet) -> Result<(), String> {
    let s = s.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Err("empty scope".to_string());
    }
    if s == "read" {
        out.global |= SCOPE_READ;
        return Ok(());
    }
    if s == "write" {
        out.global |= SCOPE_WRITE;
        return Ok(());
    }
    if s == "ddl" {
        out.global |= SCOPE_DDL;
        return Ok(());
    }
    let norm = s.strip_prefix("table:").unwrap_or(&s);
    let parts: Vec<&str> = norm.split(':').collect();
    if parts.len() != 2 {
        return Err(format!("bad scope '{s}'"));
    }
    let resource = parts[0].trim();
    let act = parts[1].trim();
    if resource.is_empty() {
        return Err(format!("bad scope '{s}'"));
    }
    match act {
        "read" => {
            *out.table.entry(resource.to_string()).or_insert(0) |= SCOPE_READ;
            Ok(())
        }
        "write" => {
            *out.table.entry(resource.to_string()).or_insert(0) |= SCOPE_WRITE;
            Ok(())
        }
        "ddl" => {
            out.global |= SCOPE_DDL;
            Ok(())
        }
        _ => Err(format!("bad scope '{s}'")),
    }
}

pub fn parse_token_file_content(content: &str) -> Result<AuthStore, String> {
    let mut by_secret = HashMap::new();
    let mut by_id = HashMap::new();
    for (lineno, raw) in content.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() != 3 {
            return Err(format!(
                "line {}: expected '<id> <secret> <scopes>', got '{}'",
                lineno + 1,
                raw
            ));
        }
        let id = parts[0].to_string();
        let secret = parts[1].to_string();
        let scopes_str = parts[2];
        if id.is_empty() {
            return Err(format!("line {}: empty token id", lineno + 1));
        }
        if secret.len() < 16 {
            return Err(format!(
                "line {}: secret too short, min 16 chars",
                lineno + 1
            ));
        }
        if by_id.contains_key(&id) {
            return Err(format!("line {}: duplicate token id '{id}'", lineno + 1));
        }
        if by_secret.contains_key(&secret) {
            return Err(format!("line {}: duplicate secret", lineno + 1));
        }
        let mut scopes = ScopeSet::default();
        for sc in scopes_str.split(',') {
            parse_one_scope(sc, &mut scopes).map_err(|e| format!("line {}: {e}", lineno + 1))?;
        }
        if scopes.global == 0 && scopes.table.is_empty() {
            return Err(format!("line {}: no scopes", lineno + 1));
        }
        let tok = Arc::new(ScopedToken {
            id: id.clone(),
            scopes,
        });
        by_secret.insert(secret, tok.clone());
        by_id.insert(id, tok);
    }
    if by_id.is_empty() {
        return Err("token file has no tokens".to_string());
    }
    Ok(AuthStore { by_secret, by_id })
}

fn extract_after(sql_upper: &str, keyword: &str) -> Option<String> {
    let pos = sql_upper.find(keyword)?;
    let rest = sql_upper[pos + keyword.len()..].trim_start();
    if rest.is_empty() {
        return None;
    }
    let tok = rest.split_whitespace().next()?;
    let tok = tok.trim_matches(|c| {
        c == '"' || c == '\'' || c == '`' || c == ';' || c == '(' || c == ')' || c == ','
    });
    if tok.is_empty() {
        return None;
    }
    Some(tok.to_ascii_lowercase())
}

pub fn required_scope_for_sql(sql: &str) -> (RequiredScope, Option<String>) {
    let upper = sql.trim_start().to_ascii_uppercase();
    let upper = upper.trim_start_matches('(').trim_start();
    if upper.starts_with("SELECT")
        || upper.starts_with("WITH")
        || upper.starts_with("SHOW")
        || upper.starts_with("EXPLAIN")
        || upper.starts_with("PRAGMA")
    {
        let t = extract_after(&upper, " FROM ").or_else(|| extract_after(&upper, " JOIN "));
        return (RequiredScope::Read, t);
    }
    if upper.starts_with("INSERT") {
        let t = extract_after(&upper, " INTO ");
        return (RequiredScope::Write, t);
    }
    if upper.starts_with("UPDATE") {
        let t = extract_after(&upper, "UPDATE ");
        return (RequiredScope::Write, t);
    }
    if upper.starts_with("DELETE") {
        let t = extract_after(&upper, " FROM ");
        return (RequiredScope::Write, t);
    }
    if upper.starts_with("UPSERT") || upper.starts_with("REPLACE") {
        let t = extract_after(&upper, " INTO ");
        return (RequiredScope::Write, t);
    }
    if upper.starts_with("CREATE")
        || upper.starts_with("DROP")
        || upper.starts_with("ALTER")
        || upper.starts_with("TRUNCATE")
        || upper.starts_with("VACUUM")
        || upper.starts_with("CHECKPOINT")
    {
        let t = extract_after(&upper, " TABLE ");
        return (RequiredScope::Ddl, t);
    }
    if upper.starts_with("BEGIN")
        || upper.starts_with("COMMIT")
        || upper.starts_with("ROLLBACK")
        || upper.starts_with("SAVEPOINT")
        || upper.starts_with("RELEASE")
    {
        return (RequiredScope::Txn, None);
    }
    if upper == "PING" || upper == "HEALTH" || upper == "QUIT" {
        return (RequiredScope::Txn, None);
    }
    (RequiredScope::Unknown, None)
}

pub fn check_session_for_sql(session_id: Option<u64>, sql: &str) -> Result<(), String> {
    if !is_auth_enabled() {
        match session_id {
            None => return Ok(()),
            Some(sid) => {
                if session_lock().read().unwrap().get(&sid).is_none() {
                    return Ok(());
                }
            }
        }
    }
    let (req, table) = required_scope_for_sql(sql);
    let short_sql: String = sql.chars().take(80).collect();
    let Some(sid) = session_id else {
        audit_push(format!("DENY token=none reason=no-session sql={short_sql}"));
        return Err("auth enabled but no session token bound".to_string());
    };
    let auth = {
        let g = session_lock().read().unwrap();
        g.get(&sid).cloned()
    };
    let Some(auth) = auth else {
        audit_push(format!(
            "DENY token=none reason=unbound session={sid} sql={short_sql}"
        ));
        return Err(format!("session {sid} not authenticated"));
    };
    if revoked_lock().read().unwrap().contains(&auth.token_id) {
        audit_push(format!(
            "DENY token={} reason=revoked sql={short_sql}",
            auth.token_id
        ));
        return Err(format!("token {} revoked", auth.token_id));
    }
    if req == RequiredScope::Unknown {
        audit_push(format!(
            "DENY token={} reason=unknown-statement sql={short_sql}",
            auth.token_id
        ));
        return Err("unknown statement, deny by default".to_string());
    }
    if !auth.scopes.allows(req, table.as_deref()) {
        audit_push(format!(
            "DENY token={} reason=lacks-scope req={req:?} table={table:?} sql={short_sql}",
            auth.token_id
        ));
        return Err(format!("token {} lacks scope for {req:?}", auth.token_id));
    }
    audit_push(format!(
        "ALLOW token={} table={table:?} sql={short_sql}",
        auth.token_id
    ));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn lock() -> std::sync::MutexGuard<'static, ()> {
        static M: OnceLock<Mutex<()>> = OnceLock::new();
        M.get_or_init(|| Mutex::new(())).lock().unwrap()
    }
    #[test]
    fn parse_valid_table_scope() {
        let _g = lock();
        clear_for_tests();
        let store = parse_token_file_content(
            "reader reader-secret-123456 read\nwriter writer-secret-123456 messages:write\nmsgro msgro-secret-123456 table:messages:read\n",
        )
        .unwrap();
        assert_eq!(store.by_id.len(), 3);
        assert!(store.by_id["reader"].scopes.global & SCOPE_READ != 0);
        assert_eq!(
            store.by_id["msgro"]
                .scopes
                .table
                .get("messages")
                .copied()
                .unwrap_or(0)
                & SCOPE_READ,
            SCOPE_READ
        );
    }
    #[test]
    fn parse_invalid_scope_fails_fast() {
        let _g = lock();
        clear_for_tests();
        let r = parse_token_file_content("bad bad-secret-123456 superuser\n");
        assert!(r.is_err());
        let r2 = parse_token_file_content("bad bad-secret-123456 read,read\n");
        assert!(r2.is_ok());
    }
    #[test]
    fn required_scope_mapping() {
        assert_eq!(
            required_scope_for_sql("SELECT * FROM messages").0,
            RequiredScope::Read
        );
        assert_eq!(
            required_scope_for_sql("INSERT INTO messages VALUES (1)").0,
            RequiredScope::Write
        );
        assert_eq!(
            required_scope_for_sql("CREATE TABLE t (id INT)").0,
            RequiredScope::Ddl
        );
        assert_eq!(required_scope_for_sql("  select 1").0, RequiredScope::Read);
    }
    #[test]
    fn table_read_allows_read_denies_write() {
        let _g = lock();
        clear_for_tests();
        let store =
            parse_token_file_content("ro ro-secret-12345678 table:messages:read\n").unwrap();
        install_auth_store(store);
        let tok = authenticate_secret("ro-secret-12345678").unwrap();
        bind_session(99, &tok);
        assert!(check_session_for_sql(Some(99), "SELECT * FROM messages").is_ok());
        assert!(check_session_for_sql(Some(99), "INSERT INTO messages VALUES (1)").is_err());
        assert!(check_session_for_sql(Some(99), "SELECT * FROM users").is_err());
        assert!(audit_entries().iter().any(|e| e.starts_with("DENY")));
        assert!(audit_entries().iter().any(|e| e.starts_with("ALLOW")));
    }
    #[test]
    fn revoke_blocks_next_statement() {
        let _g = lock();
        clear_for_tests();
        let store =
            parse_token_file_content("a a-secret-12345678 read,write\nb b-secret-12345678 read\n")
                .unwrap();
        install_auth_store(store);
        let tok = authenticate_secret("a-secret-12345678").unwrap();
        bind_session(100, &tok);
        assert!(check_session_for_sql(Some(100), "SELECT 1").is_ok());
        revoke_token("a");
        assert!(check_session_for_sql(Some(100), "SELECT 1").is_err());
        let tok2 = authenticate_secret("b-secret-12345678").unwrap();
        bind_session(101, &tok2);
        assert!(check_session_for_sql(Some(101), "SELECT 1").is_ok());
    }
    #[test]
    fn unbound_denies_when_enabled() {
        let _g = lock();
        clear_for_tests();
        let store = parse_token_file_content("a a-secret-12345678 read\n").unwrap();
        install_auth_store(store);
        assert!(check_session_for_sql(None, "SELECT 1").is_err());
        assert!(check_session_for_sql(Some(9999), "SELECT 1").is_err());
    }
    #[test]
    fn open_mode_allows_when_no_store() {
        let _g = lock();
        clear_for_tests();
        assert!(check_session_for_sql(None, "SELECT 1").is_ok());
    }
    #[test]
    fn authenticate_frame_and_legacy() {
        let _g = lock();
        clear_for_tests();
        let store = parse_token_file_content("a a-secret-12345678 read\n").unwrap();
        install_auth_store(store);
        assert!(authenticate_frame("AUTH a-secret-12345678").is_some());
        assert!(authenticate_frame("AUTH wrong-secret-12345678").is_none());
        assert!(authenticate_frame("a-secret-12345678").is_none());
        clear_for_tests();
        install_legacy_if_needed(Some("legacy-secret-12345678"));
        assert!(is_auth_enabled());
        let tok = authenticate_frame("AUTH legacy-secret-12345678").unwrap();
        assert_eq!(tok.id, "legacy");
        assert!(tok.scopes.global & SCOPE_DDL != 0);
    }
    #[test]
    fn load_token_file_good_and_bad() {
        let _g = lock();
        clear_for_tests();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir = std::env::temp_dir();
            let good = dir.join("mitrdb_test_tokens_good.txt");
            std::fs::write(&good, "a a-secret-12345678 read\n").unwrap();
            std::fs::set_permissions(&good, std::fs::Permissions::from_mode(0o600)).unwrap();
            let store = load_token_file(&good).unwrap();
            assert_eq!(store.by_id.len(), 1);
            let _ = std::fs::remove_file(&good);
            let bad = dir.join("mitrdb_test_tokens_bad.txt");
            std::fs::write(&bad, "a a-secret-12345678 superuser\n").unwrap();
            std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o600)).unwrap();
            assert!(load_token_file(&bad).is_err());
            let _ = std::fs::remove_file(&bad);
        }
    }
}
