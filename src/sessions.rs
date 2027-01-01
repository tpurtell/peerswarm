use crate::config::Workspace;
use crate::models::now_iso;
use crate::push;
use crate::summarizer;
use crate::usage;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use regex::{Regex, RegexBuilder};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const MAX_TEXT_CHARS: usize = 4_000;
pub const MAX_TOOL_RESULT_CHARS: usize = 400;
pub const MAX_TOOL_CALL_CHARS: usize = 400;
pub const MAX_FULL_EVENT_BYTES: usize = 256 * 1024;

// Bounded chunked indexing limits (B3)
pub const CHUNK_MAX_EVENTS: usize = 256;
pub const CHUNK_MAX_BYTES: usize = 1024 * 1024; // 1 MiB per SQLite transaction
pub const DEFAULT_PASS_BYTE_CAP: u64 = 4 * 1024 * 1024; // 4 MiB per background collector pass
pub const HTTP_PASS_BYTE_CAP: u64 = 512 * 1024; // 512 KiB max on-demand tail catch-up
pub const HUGE_FILE_TAIL_THRESHOLD: u64 = 16 * 1024 * 1024; // >16 MiB unseen file jumps to tail
pub const HUGE_FILE_TAIL_WINDOW: u64 = 4 * 1024 * 1024;

// Retention & search caps (I2, I3)
pub const SESSION_RETENTION_DAYS: i64 = 14;
pub const MAX_EVENTS_PER_PEER: i64 = 200_000;
pub const SEARCH_FALLBACK_SCAN_LIMIT: i64 = 2_000;
pub const SEARCH_TIME_BUDGET_MS: u64 = 250;

/// Sentinel prefix used for invalid cursor errors so HTTP handlers return 400 Bad Request (`I6`).
pub const INVALID_CURSOR_PREFIX: &str = "INVALID_CURSOR: ";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionToolMeta {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ok: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedSessionEvent {
    pub id: String,
    pub peer: String,
    pub session_id: String,
    pub agent: String,
    pub ts: String,
    pub role: String,
    pub kind: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub tool: Option<SessionToolMeta>,
    pub truncated: bool,
    pub bytes: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub older_history_truncated: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionSummaryInfo {
    pub session_id: String,
    pub started_at: String,
    pub events: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionPageResponse {
    pub peer: String,
    pub session_id: Option<String>,
    pub events: Vec<NormalizedSessionEvent>,
    pub next_before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after: Option<String>,
    pub head: Option<String>,
    pub has_more: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub older_history_truncated: bool,
    pub sessions: Vec<SessionSummaryInfo>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchHit {
    pub event: NormalizedSessionEvent,
    pub snippet: String,
    pub match_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SearchResponse {
    pub q: String,
    pub hits: Vec<SearchHit>,
    pub next_before: Option<String>,
    pub has_more: bool,
    pub total_estimate: i64,
    pub indexed_through: Option<String>,
}

struct StoredEventRow {
    rowid: i64,
    #[allow(dead_code)]
    ts_ms: i64,
    event: NormalizedSessionEvent,
    full_text: String,
}

#[derive(Debug, Clone)]
struct ParsedRawEvent {
    ts: String,
    ts_ms: i64,
    role: String,
    kind: String,
    text: String,
    model: Option<String>,
    tool: Option<SessionToolMeta>,
}

// ---------------------------------------------------------------------------
// Dedicated `sessions.db` SQLite Store (`I2`)
// ---------------------------------------------------------------------------

const SESSIONS_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS session_file_offsets (
    file_path TEXT PRIMARY KEY,
    peer_id TEXT NOT NULL,
    cli TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent TEXT NOT NULL DEFAULT 'main',
    inode INTEGER NOT NULL DEFAULT 0,
    file_size INTEGER NOT NULL DEFAULT 0,
    byte_offset INTEGER NOT NULL DEFAULT 0,
    next_seq INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL DEFAULT '',
    last_model TEXT NOT NULL DEFAULT '',
    tail_seeded INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS session_events (
    rowid INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    peer_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent TEXT NOT NULL DEFAULT 'main',
    seq INTEGER NOT NULL DEFAULT 0,
    ts TEXT NOT NULL,
    ts_ms INTEGER NOT NULL DEFAULT 0,
    role TEXT NOT NULL,
    kind TEXT NOT NULL,
    text TEXT NOT NULL,
    full_text TEXT NOT NULL,
    model TEXT,
    tool_json TEXT,
    truncated INTEGER NOT NULL DEFAULT 0,
    bytes INTEGER NOT NULL DEFAULT 0,
    file_path TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_session_events_peer_order
    ON session_events(peer_id, ts_ms DESC, rowid DESC);
CREATE INDEX IF NOT EXISTS idx_session_events_peer_agent_order
    ON session_events(peer_id, agent, ts_ms DESC, rowid DESC);
CREATE INDEX IF NOT EXISTS idx_session_events_peer_rowid
    ON session_events(peer_id, agent, rowid);
CREATE INDEX IF NOT EXISTS idx_session_events_session
    ON session_events(peer_id, session_id);
CREATE INDEX IF NOT EXISTS idx_session_events_file
    ON session_events(file_path);

CREATE VIRTUAL TABLE IF NOT EXISTS session_events_fts USING fts5(
    full_text,
    content='session_events',
    content_rowid='rowid',
    tokenize='unicode61'
);

CREATE TRIGGER IF NOT EXISTS session_events_ai AFTER INSERT ON session_events BEGIN
    INSERT INTO session_events_fts(rowid, full_text) VALUES (new.rowid, new.full_text);
END;

CREATE TRIGGER IF NOT EXISTS session_events_ad AFTER DELETE ON session_events BEGIN
    INSERT INTO session_events_fts(session_events_fts, rowid, full_text) VALUES ('delete', old.rowid, old.full_text);
END;

CREATE TRIGGER IF NOT EXISTS session_events_au AFTER UPDATE ON session_events BEGIN
    INSERT INTO session_events_fts(session_events_fts, rowid, full_text) VALUES ('delete', old.rowid, old.full_text);
    INSERT INTO session_events_fts(rowid, full_text) VALUES (new.rowid, new.full_text);
END;
"#;

pub fn sessions_db_path(ws: &Workspace) -> PathBuf {
    ws.work_dir.join("sessions.db")
}

fn ensure_sessions_column(
    conn: &Connection,
    table: &str,
    column: &str,
    col_def: &str,
) -> Result<()> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let existing: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .filter_map(|r| r.ok())
        .collect();
    if !existing.iter().any(|c| c == column) {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {col_def}"),
            [],
        )?;
    }
    Ok(())
}

pub fn open_sessions_db_at(path: &Path) -> Result<Connection> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed creating sessions DB dir {}", parent.display()))?;
    }
    let conn = Connection::open(path)
        .with_context(|| format!("failed opening sessions DB {}", path.display()))?;
    conn.busy_timeout(Duration::from_secs(10))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA temp_store = MEMORY;",
    )?;
    conn.execute_batch(SESSIONS_SCHEMA_SQL)?;
    ensure_sessions_column(&conn, "session_file_offsets", "inode", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_sessions_column(&conn, "session_file_offsets", "file_size", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_sessions_column(&conn, "session_file_offsets", "tail_seeded", "INTEGER NOT NULL DEFAULT 0")?;
    Ok(conn)
}

pub fn open_sessions_db(ws: &Workspace) -> Result<Connection> {
    open_sessions_db_at(&sessions_db_path(ws))
}

/// Enforce retention caps on `sessions.db` (14-day TTL + 200k rows/peer cap, `I2`).
pub fn prune_sessions_db(conn: &mut Connection) -> Result<usize> {
    let cutoff_ms = (Utc::now() - ChronoDuration::days(SESSION_RETENTION_DAYS)).timestamp_millis();
    let mut deleted = 0usize;
    {
        let tx = conn.transaction()?;
        deleted += tx.execute(
            "DELETE FROM session_events WHERE rowid IN (
                 SELECT rowid FROM session_events WHERE ts_ms > 0 AND ts_ms < ?1 LIMIT 5000
             )",
            params![cutoff_ms],
        )?;
        tx.commit()?;
    }
    let peers: Vec<String> = {
        let mut stmt = conn.prepare("SELECT DISTINCT peer_id FROM session_events")?;
        let rows: Vec<String> = stmt
            .query_map([], |r| r.get(0))?
            .filter_map(|r| r.ok())
            .collect();
        rows
    };
    for peer in peers {
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM session_events WHERE peer_id = ?1",
                params![peer],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if count > MAX_EVENTS_PER_PEER {
            let excess = (count - MAX_EVENTS_PER_PEER).min(5000);
            let tx = conn.transaction()?;
            deleted += tx.execute(
                "DELETE FROM session_events WHERE rowid IN (
                     SELECT rowid FROM session_events WHERE peer_id = ?1
                     ORDER BY ts_ms ASC, rowid ASC LIMIT ?2
                 )",
                params![peer, excess],
            )?;
            tx.commit()?;
        }
    }
    Ok(deleted)
}

// ---------------------------------------------------------------------------
// Strict Server-Side Secret Redaction + Live Known-Secret Scrubbing (`B2`, `I1`)
// ---------------------------------------------------------------------------

struct SecretCacheEntry {
    loaded_at: Instant,
    literals: Vec<String>,
}

fn secret_cache() -> &'static Mutex<HashMap<PathBuf, SecretCacheEntry>> {
    static CACHE: OnceLock<Mutex<HashMap<PathBuf, SecretCacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn push_secret_literal(set: &mut HashSet<String>, raw: &str) {
    let t = raw.trim().trim_matches('"').trim_matches('\'');
    if t.len() >= 8 && !t.starts_with("-----BEGIN") && !t.starts_with("-----END") {
        set.insert(t.to_string());
    }
}

fn harvest_secrets_from_file(set: &mut HashSet<String>, path: &Path) {
    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    if !meta.is_file() || meta.len() == 0 || meta.len() > 64 * 1024 {
        return;
    }
    let Ok(content) = std::fs::read_to_string(path) else {
        return;
    };
    for line in content.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        // Extract password/token from `https://user:token@host` (e.g. ~/.git-credentials)
        if let Some(at_pos) = t.find('@') {
            if let Some(scheme_pos) = t[..at_pos].find("://") {
                let userinfo = &t[scheme_pos + 3..at_pos];
                if let Some((_, pw)) = userinfo.split_once(':') {
                    push_secret_literal(set, pw);
                }
            }
        }
        // Extract value from `KEY=VALUE` or `key: value`
        if let Some((_, rhs)) = t.split_once('=') {
            push_secret_literal(set, rhs);
        } else if let Some((_, rhs)) = t.split_once(':') {
            push_secret_literal(set, rhs);
        } else {
            push_secret_literal(set, t);
        }
    }
}

/// Collect live known secret values from workspace keys, summarizer API key, env vars, and
/// well-known secret files (cached for 60s, never logged).
pub fn collect_known_secret_literals(ws: &Workspace) -> Vec<String> {
    let cache_key = ws.work_dir.clone();
    if let Ok(guard) = secret_cache().lock() {
        if let Some(entry) = guard.get(&cache_key) {
            if entry.loaded_at.elapsed() < Duration::from_secs(60) {
                return entry.literals.clone();
            }
        }
    }

    let mut set: HashSet<String> = HashSet::new();

    // 1. Workspace operator keys (operator_token + VAPID private key lines)
    if let Ok(keys) = push::ensure_operator_keys(ws) {
        push_secret_literal(&mut set, &keys.operator_token);
        for line in keys.vapid_private_pem.lines() {
            push_secret_literal(&mut set, line);
        }
    }

    // 2. Summarizer API key (from env or configured api_key_file)
    if let Some(api_key) = summarizer::resolve_api_key(ws) {
        push_secret_literal(&mut set, &api_key);
    }
    if let Some(ref raw_path) = ws.config.summarizer.api_key_file {
        let expanded = crate::config::expand_env_value(raw_path);
        harvest_secrets_from_file(&mut set, Path::new(&expanded));
    }

    for fallback in &ws.config.summarizer.fallbacks {
        let expanded = crate::config::expand_env_value(&fallback.api_key_file);
        harvest_secrets_from_file(&mut set, Path::new(&expanded));
    }

    // 2b. OpenCodeReview API key file (if distinct from summarizer)
    if let Some(ref raw_path) = ws.config.ocr.api_key_file {
        let expanded = crate::config::expand_env_value(raw_path);
        harvest_secrets_from_file(&mut set, Path::new(&expanded));
    }

    // 2c. Every key OCR can use, including each route's own (item #160)
    for key in crate::ocr::configured_api_keys(ws) {
        push_secret_literal(&mut set, &key);
    }
    for raw_path in ws.config.ocr.routes().filter_map(|r| r.api_key_file.as_deref()) {
        let expanded = crate::config::expand_env_value(raw_path);
        harvest_secrets_from_file(&mut set, Path::new(&expanded));
    }

    // 3. Common secret env vars
    for var in [
        "DEEPSEEK_API_KEY",
        "HF_TOKEN",
        "HUGGING_FACE_HUB_TOKEN",
        "OPENAI_API_KEY",
        "OPENROUTER_API_KEY",
        "ANTHROPIC_API_KEY",
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "AWS_SECRET_ACCESS_KEY",
        "PEERSWARM_OPERATOR_TOKEN",
    ] {
        if let Ok(v) = std::env::var(var) {
            push_secret_literal(&mut set, &v);
        }
    }

    // 4. Well-known host secret files
    let home = resolve_session_home();
    harvest_secrets_from_file(&mut set, &home.join(".huggingface").join("token"));
    harvest_secrets_from_file(&mut set, &home.join(".git-credentials"));
    for name in ["open-router-general.apikey", "open-router-peerswarm.apikey"] {
        harvest_secrets_from_file(&mut set, &home.join(".ssh").join(name));
    }
    let secrets_dir = home.join(".config").join("cuteafd").join("secrets");
    if let Ok(rd) = std::fs::read_dir(&secrets_dir) {
        for entry in rd.flatten() {
            harvest_secrets_from_file(&mut set, &entry.path());
        }
    }

    // Sort longest first so substring collisions redact cleanly, with lexicographic tie-breaker
    // so equal-length literals stay in deterministic order across 60s cache reloads.
    let mut literals: Vec<String> = set.into_iter().collect();
    literals.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));

    if let Ok(mut guard) = secret_cache().lock() {
        guard.insert(
            cache_key,
            SecretCacheEntry {
                loaded_at: Instant::now(),
                literals: literals.clone(),
            },
        );
    }
    literals
}

pub fn redact_secrets_for_workspace(ws: &Workspace, input: &str) -> String {
    let literals = collect_known_secret_literals(ws);
    redact_secrets_with_literals(input, &literals)
}

pub fn redact_secrets(input: &str, operator_token: Option<&str>) -> String {
    let mut literals = Vec::new();
    if let Some(tok) = operator_token.map(str::trim).filter(|t| t.len() >= 8) {
        literals.push(tok.to_string());
    }
    redact_secrets_with_literals(input, &literals)
}

fn shannon_entropy(s: &str) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    let mut counts = [0u32; 256];
    for &b in s.as_bytes() {
        counts[b as usize] += 1;
    }
    let len = s.len() as f64;
    let mut ent = 0.0;
    for &c in &counts {
        if c > 0 {
            let p = c as f64 / len;
            ent -= p * p.log2();
        }
    }
    ent
}

fn has_secret_context_before(before: &str) -> bool {
    static REDACTED_TAG_RE: OnceLock<Regex> = OnceLock::new();
    let line = before.rsplit('\n').next().unwrap_or(before);
    let tail = if line.len() > 72 {
        let mut start = line.len() - 72;
        while start < line.len() && !line.is_char_boundary(start) {
            start += 1;
        }
        &line[start..]
    } else {
        line
    };
    let cleaned = if tail.contains("[REDACTED") {
        let re = REDACTED_TAG_RE.get_or_init(|| Regex::new(r"\[REDACTED(?::[a-z0-9_]+)?\]").unwrap());
        re.replace_all(tail, "").into_owned()
    } else {
        tail.to_string()
    };
    let lower = cleaned.to_ascii_lowercase();
    [
        "token",
        "secret",
        "api_key",
        "api-key",
        "apikey",
        "subscription-key",
        "subscription_key",
        "password",
        "passwd",
        "bearer",
        "authorization",
        "credential",
        "private_key",
        "private-key",
        "auth",
        "cookie",
        "hmac",
        "sig=",
        "key=",
        "key:",
        "key ",
    ]
    .iter()
    .any(|kw| lower.contains(kw))
}

fn is_git_or_sha_context(token: &str, before: &str, after: &str) -> bool {
    if token.len() != 40 && token.len() != 64 {
        return false;
    }
    // Check suffix (e.g. git range `a..b`)
    if after.starts_with("..") {
        return true;
    }
    let line = before.rsplit('\n').next().unwrap_or(before);
    let trimmed = line.trim_end();
    // Strip trailing quote if inside JSON/YAML string `"commit": "<sha>"`
    let unquoted = trimmed
        .trim_end_matches('"')
        .trim_end_matches('\'')
        .trim_end();
    let lower = unquoted.to_ascii_lowercase();
    let tail = if lower.len() > 64 {
        let mut start = lower.len() - 64;
        while start < lower.len() && !lower.is_char_boundary(start) {
            start += 1;
        }
        &lower[start..]
    } else {
        &lower
    };

    if unquoted.ends_with('@') || unquoted.ends_with("..") {
        return true;
    }

    // Immediate prefix keywords (git object types, sha/sha256/digest/hash fields) — these take
    // precedence over earlier words on the same line (e.g. "secret ... on sha256: <digest>").
    let exact_suffixes = [
        "commit",
        "commit:",
        "commit=",
        "tree",
        "tree:",
        "parent",
        "parent:",
        "blob",
        "head",
        "head:",
        "sha",
        "sha:",
        "sha=",
        "sha1",
        "sha1:",
        "sha1=",
        "sha256",
        "sha256:",
        "sha256=",
        "sha-256",
        "sha-256:",
        "sha-256=",
        "digest",
        "digest:",
        "digest=",
        "hash",
        "hash:",
        "hash=",
        "checksum",
        "checksum:",
        "checksum=",
        "head_sha",
        "head_sha:",
        "base_sha",
        "base_sha:",
        "merge_sha",
        "merge_sha:",
        "commit_sha",
        "commit_sha:",
        "revision",
        "revision:",
        "rev:",
        "rev=",
        "etag:",
        "etag=",
    ];
    let key_trimmed = tail
        .trim_end_matches(':')
        .trim_end_matches('=')
        .trim_end()
        .trim_end_matches('"')
        .trim_end_matches('\'');
    if exact_suffixes
        .iter()
        .any(|s| tail.ends_with(s) || key_trimmed.ends_with(s))
    {
        return true;
    }

    if has_secret_context_before(before) {
        return false;
    }

    // Git CLI command lines on the same line (e.g. `git show <sha>`, `git rev-parse <sha>`, `git diff <sha>`)
    if tail.contains("git ")
        || tail.contains("refs/")
        || tail.contains("origin/")
        || tail.contains("sha256")
        || tail.contains("sha-256")
        || tail.contains("commit ")
        || tail.contains("cherry-pick ")
    {
        return true;
    }
    false
}

fn looks_like_short_base64_secret(s: &str, in_secret_context: bool) -> bool {
    let min_len = if in_secret_context { 24 } else { 32 };
    if s.len() < min_len || s.len() >= 512 {
        return false;
    }
    if s.starts_with('/') || s.starts_with('.') || s.contains("://") {
        return false;
    }
    let has_upper = s.bytes().any(|b| b.is_ascii_uppercase());
    let has_lower = s.bytes().any(|b| b.is_ascii_lowercase());
    let has_digit = s.bytes().any(|b| b.is_ascii_digit());
    if !(has_upper && has_lower && has_digit) {
        return false;
    }
    if !in_secret_context {
        let has_b64_punct = s.bytes().any(|b| matches!(b, b'+' | b'/' | b'='));
        if !has_b64_punct {
            return false;
        }
        // Avoid false positives on filesystem paths like `src/kv/format.rs` or `foo/bar/Baz123`
        let slash_count = s.bytes().filter(|&b| b == b'/').count();
        if slash_count > 3 && !s.contains('+') && !s.ends_with('=') {
            return false;
        }
        shannon_entropy(s) >= 4.0
    } else {
        shannon_entropy(s) >= 3.8
    }
}

pub fn redact_secrets_with_literals(input: &str, literals: &[String]) -> String {
    static PEM_FULL_RE: OnceLock<Regex> = OnceLock::new();
    static PEM_TRUNC_RE: OnceLock<Regex> = OnceLock::new();
    static OPENSSH_BARE_RE: OnceLock<Regex> = OnceLock::new();
    static HF_RE: OnceLock<Regex> = OnceLock::new();
    static GITLAB_RE: OnceLock<Regex> = OnceLock::new();
    static NPM_RE: OnceLock<Regex> = OnceLock::new();
    static STRIPE_RE: OnceLock<Regex> = OnceLock::new();
    static SK_RE: OnceLock<Regex> = OnceLock::new();
    static GH_RE: OnceLock<Regex> = OnceLock::new();
    static AWS_KEY_RE: OnceLock<Regex> = OnceLock::new();
    static SLACK_RE: OnceLock<Regex> = OnceLock::new();
    static GOOGLE_RE: OnceLock<Regex> = OnceLock::new();
    static AZURE_SAS_RE: OnceLock<Regex> = OnceLock::new();
    static JWT_RE: OnceLock<Regex> = OnceLock::new();
    static URL_USERINFO_RE: OnceLock<Regex> = OnceLock::new();
    static CURL_USER_RE: OnceLock<Regex> = OnceLock::new();
    static CLI_FLAG_RE: OnceLock<Regex> = OnceLock::new();
    static AUTH_HDR_RE: OnceLock<Regex> = OnceLock::new();
    static OP_HDR_RE: OnceLock<Regex> = OnceLock::new();
    static API_HDR_RE: OnceLock<Regex> = OnceLock::new();
    static COOKIE_HDR_RE: OnceLock<Regex> = OnceLock::new();
    static BEARER_RE: OnceLock<Regex> = OnceLock::new();
    static COLON_SECRET_RE: OnceLock<Regex> = OnceLock::new();
    static ENV_SECRET_RE: OnceLock<Regex> = OnceLock::new();
    static HEX_TOKEN_RE: OnceLock<Regex> = OnceLock::new();
    static DATA_URI_RE: OnceLock<Regex> = OnceLock::new();
    static SHORT_B64_RE: OnceLock<Regex> = OnceLock::new();
    static LONG_B64_RE: OnceLock<Regex> = OnceLock::new();

    let mut out = input.to_string();

    // 0. Literal secret scrubbing (operator token, API key files, HF_TOKEN, git-credentials, etc.)
    for lit in literals {
        if lit.len() >= 8 && out.contains(lit.as_str()) {
            out = out.replace(lit.as_str(), "[REDACTED:secret]");
        }
    }

    // 1. PEM private keys — complete AND truncated (no END line, B2!) + bare OpenSSH key bodies (I1)
    if out.contains("PRIVATE KEY") {
        let pem_full = PEM_FULL_RE.get_or_init(|| {
            Regex::new(
                r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
            )
            .unwrap()
        });
        out = pem_full
            .replace_all(&out, "[REDACTED:private_key]")
            .into_owned();
        if out.contains("BEGIN") && out.contains("PRIVATE KEY") {
            let pem_trunc = PEM_TRUNC_RE.get_or_init(|| {
                Regex::new(r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*$").unwrap()
            });
            out = pem_trunc
                .replace_all(&out, "[REDACTED:private_key]")
                .into_owned();
        }
    }
    if out.contains("b3BlbnNzaC1rZXktdjE") {
        let openssh_re = OPENSSH_BARE_RE.get_or_init(|| {
            Regex::new(r"b3BlbnNzaC1rZXktdjE[A-Za-z0-9+/=]{16,}(?:\r?\n[A-Za-z0-9+/=]{16,})*")
                .unwrap()
        });
        out = openssh_re
            .replace_all(&out, "[REDACTED:openssh_private_key]")
            .into_owned();
    }

    // 2. HuggingFace (`hf_...`), GitLab (`glpat-...`), npm (`npm_...`), Stripe (`(sk|rk|pk)_(live|test)_...`)
    // Allow matching immediately after ANSI SGR color escapes (`\x1b[...m`) in tmux pane snapshots!
    if out.contains("hf_") {
        let hf_re = HF_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)hf_[A-Za-z0-9]{10,}\b").unwrap()
        });
        out = hf_re
            .replace_all(&out, "${p}[REDACTED:hf_token]")
            .into_owned();
    }
    if out.contains("glpat-") {
        let gl_re = GITLAB_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)glpat-[A-Za-z0-9_-]{10,}\b").unwrap()
        });
        out = gl_re
            .replace_all(&out, "${p}[REDACTED:gitlab_token]")
            .into_owned();
    }
    if out.contains("npm_") {
        let npm_re = NPM_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)npm_[A-Za-z0-9]{10,}\b").unwrap()
        });
        out = npm_re
            .replace_all(&out, "${p}[REDACTED:npm_token]")
            .into_owned();
    }
    if out.contains("_live_") || out.contains("_test_") {
        let stripe_re = STRIPE_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)(?:sk|rk|pk)_(?:live|test)_[A-Za-z0-9]{10,}\b")
                .unwrap()
        });
        out = stripe_re
            .replace_all(&out, "${p}[REDACTED:stripe_key]")
            .into_owned();
    }

    // 3. OpenAI / Anthropic / DeepSeek API keys (`sk-...`)
    if out.contains("sk-") {
        let sk_re = SK_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)sk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{16,}\b")
                .unwrap()
        });
        out = sk_re
            .replace_all(&out, "${p}[REDACTED:api_key]")
            .into_owned();
    }

    // 4. GitHub tokens (`ghp_`, `gho_`, `github_pat_`, etc.)
    if out.contains("ghp_")
        || out.contains("gho_")
        || out.contains("ghu_")
        || out.contains("ghs_")
        || out.contains("ghr_")
        || out.contains("github_pat_")
    {
        let gh_re = GH_RE.get_or_init(|| {
            Regex::new(
                r"(?P<p>\x1b\[[0-9;]*m|\b)(?:(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,})\b",
            )
            .unwrap()
        });
        out = gh_re
            .replace_all(&out, "${p}[REDACTED:github_token]")
            .into_owned();
    }

    // 5. AWS Access Key IDs (`AKIA...`, `ASIA...`)
    if out.contains("AKIA") || out.contains("ASIA") || out.contains("ABIA") || out.contains("ACCA") {
        let aws_re = AWS_KEY_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b").unwrap()
        });
        out = aws_re
            .replace_all(&out, "${p}[REDACTED:aws_key]")
            .into_owned();
    }

    // 6. Slack (`xoxb-...`), Google (`AIza...`), and Azure SAS (`sig=...`)
    if out.contains("xox") {
        let slack_re = SLACK_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)xox[baprs]-[A-Za-z0-9-]{10,}\b").unwrap()
        });
        out = slack_re
            .replace_all(&out, "${p}[REDACTED:slack_token]")
            .into_owned();
    }
    if out.contains("AIza") {
        let google_re = GOOGLE_RE.get_or_init(|| {
            Regex::new(r"(?P<p>\x1b\[[0-9;]*m|\b)AIza[0-9A-Za-z_-]{20,}\b").unwrap()
        });
        out = google_re
            .replace_all(&out, "${p}[REDACTED:google_key]")
            .into_owned();
    }
    if out.contains("sig=") || out.contains("SIG=") {
        let sas_re = AZURE_SAS_RE
            .get_or_init(|| Regex::new(r"(?i)(\bsig=)[A-Za-z0-9%+/=]{16,}").unwrap());
        out = sas_re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }

    // 7. Standalone JWTs (`eyJ...`) outside Bearer headers
    if out.contains("eyJ") {
        let jwt_re = JWT_RE.get_or_init(|| {
            Regex::new(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b").unwrap()
        });
        out = jwt_re.replace_all(&out, "[REDACTED:jwt]").into_owned();
    }

    // 8. URL userinfo (`postgres://user:pw@host`, `https://user:token@host`, `redis://:pw@host`)
    if out.contains("://") && out.contains('@') {
        let url_re = URL_USERINFO_RE.get_or_init(|| {
            Regex::new(r"(?i)\b([a-z][a-z0-9+.-]*://)([^/\s:@]*):([^/\s@]+)@").unwrap()
        });
        out = url_re.replace_all(&out, "${1}${2}:[REDACTED]@").into_owned();
    }

    // 9. `curl -u user:pass` / `--user user:pass`
    if out.contains("-u") || out.contains("--user") {
        let curl_re = CURL_USER_RE.get_or_init(|| {
            Regex::new(r#"(?i)((?:^|\s)(?:-u|--user)(?:=|\s+)["']?[^:\s"']*:)([^\s"']+)"#)
                .unwrap()
        });
        out = curl_re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }

    // 10. CLI flags (`--api-key <val>`, `--token <val>`, `--secret <val>`, `--password <val>`)
    if out.contains("--") {
        let cli_re = CLI_FLAG_RE.get_or_init(|| {
            Regex::new(
                r#"(?i)((?:^|\s)--(?:api[-_]?key|auth[-_]?token|access[-_]?token|token|secret|password|passwd)(?:=|\s+)["']?)([^\s"'`;&|]{3,})"#,
            )
            .unwrap()
        });
        out = cli_re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }

    // 11. Authorization / X-Operator-Token / Ocp-Apim-Subscription-Key / X-Api-Key / Cookie / Bearer headers
    let lower_hint = out.to_ascii_lowercase();
    if lower_hint.contains("authorization") {
        let auth_hdr_re = AUTH_HDR_RE.get_or_init(|| {
            Regex::new(r#"(?i)(authorization\s*[:=]\s*(?:bearer|basic|token|vapid)\s+)[^\s"',;]+"#)
                .unwrap()
        });
        out = auth_hdr_re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }
    if lower_hint.contains("x-operator-token") {
        let op_hdr_re = OP_HDR_RE.get_or_init(|| {
            Regex::new(r#"(?i)(x-operator-token\s*[:=]\s*)[^\s"',;]+"#).unwrap()
        });
        out = op_hdr_re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }
    if lower_hint.contains("ocp-apim-subscription-key")
        || lower_hint.contains("x-api-key")
        || lower_hint.contains("x-auth-token")
        || lower_hint.contains("x-functions-key")
    {
        let api_hdr_re = API_HDR_RE.get_or_init(|| {
            Regex::new(
                r#"(?i)((?:ocp-apim-subscription-key|x-api-key|x-auth-token|x-functions-key)\s*[:=]\s*["']?)[^\s"',;:]{6,}"#,
            )
            .unwrap()
        });
        out = api_hdr_re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }
    if lower_hint.contains("cookie:") || lower_hint.contains("cookie :") {
        let cookie_hdr_re = COOKIE_HDR_RE.get_or_init(|| {
            Regex::new(r#"(?i)(\b(?:set-)?cookie\s*:\s*)([^\r\n"']+)"#).unwrap()
        });
        out = cookie_hdr_re
            .replace_all(&out, |caps: &regex::Captures<'_>| {
                let prefix = caps.get(1).map(|m| m.as_str()).unwrap_or("");
                let val = caps.get(2).map(|m| m.as_str()).unwrap_or("");
                if val.contains('=') || val.trim().len() >= 12 {
                    format!("{prefix}[REDACTED]")
                } else {
                    format!("{prefix}{val}")
                }
            })
            .into_owned();
    }
    if lower_hint.contains("bearer ") {
        let bearer_re = BEARER_RE.get_or_init(|| {
            Regex::new(r"(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]{8,}").unwrap()
        });
        out = bearer_re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }

    // 12. JSON / YAML colon-delimited secrets (`"password": ...`, `"api_key": ...`, `token: ...`, 32-hex subscription keys)
    if out.contains(':') {
        let colon_re = COLON_SECRET_RE.get_or_init(|| {
            Regex::new(
                r#"(?i)(["']?[a-z0-9_-]*(?:api[-_]?key|subscription[-_]?key|secret(?:[-_]?key)?|access[-_]?key(?:[-_]?id)?|access[-_]?token|auth[-_]?token|refresh[-_]?token|operator[-_]?token|token|password|passwd|private[-_]?key|auth[-_]?key|signing[-_]?key|hmac[-_]?key)["']?\s*:\s*["']?)([^\s"',}\]]{3,})"#,
            )
            .unwrap()
        });
        out = colon_re
            .replace_all(&out, |caps: &regex::Captures<'_>| {
                let prefix = caps.get(1).map(|m| m.as_str()).unwrap_or("");
                let val = caps.get(2).map(|m| m.as_str()).unwrap_or("");
                let vl = val.to_ascii_lowercase();
                if matches!(vl.as_str(), "null" | "true" | "false" | "none")
                    || val.starts_with("[REDACTED")
                {
                    format!("{prefix}{val}")
                } else {
                    format!("{prefix}[REDACTED]")
                }
            })
            .into_owned();
    }

    // 13. Env / `=` assignments (3+ char threshold per B2, e.g. GH_TOKEN=abc12, AWS_ACCESS_KEY_ID=..., 32-hex API keys)
    if out.contains('=') {
        let env_secret_re = ENV_SECRET_RE.get_or_init(|| {
            Regex::new(
                r#"(?i)\b((?:[A-Z0-9_]*(?:API_KEY|SUBSCRIPTION_KEY|SECRET_ACCESS_KEY|ACCESS_KEY_ID|ACCESS_KEY|SECRET|TOKEN|PASSWORD|PASSWD|PRIVATE_KEY|AUTH_KEY|SIGNING_KEY|HMAC_KEY))[ \t]*=[ \t]*["']?)([^\s"'`;&|]{3,})"#,
            )
            .unwrap()
        });
        out = env_secret_re
            .replace_all(&out, |caps: &regex::Captures<'_>| {
                let prefix = caps.get(1).map(|m| m.as_str()).unwrap_or("");
                let val = caps.get(2).map(|m| m.as_str()).unwrap_or("");
                if val.starts_with("[REDACTED") {
                    format!("{prefix}{val}")
                } else {
                    format!("{prefix}[REDACTED]")
                }
            })
            .into_owned();
    }

    // 14. 40+ char hex tokens (exempting obvious git SHA-1 & sha256/digest contexts per Nit #1)
    if out.len() >= 40 {
        let hex_re = HEX_TOKEN_RE.get_or_init(|| Regex::new(r"\b[0-9a-fA-F]{40,}\b").unwrap());
        let src_snapshot = out.clone();
        let mut rebuilt = String::with_capacity(src_snapshot.len());
        let mut last = 0usize;
        for m in hex_re.find_iter(&src_snapshot) {
            rebuilt.push_str(&src_snapshot[last..m.start()]);
            let token = m.as_str();
            let before = &src_snapshot[..m.start()];
            let after = &src_snapshot[m.end()..];
            if is_git_or_sha_context(token, before, after) {
                rebuilt.push_str(token);
            } else {
                rebuilt.push_str("[REDACTED:hex_token]");
            }
            last = m.end();
        }
        if last > 0 {
            rebuilt.push_str(&src_snapshot[last..]);
            out = rebuilt;
        }
    }

    // 15. Data URIs & base64 payloads (both high-entropy <512-char secrets — including without +/= in secret context — and >=512-char blobs)
    if out.contains(";base64,") {
        let data_uri_re = DATA_URI_RE.get_or_init(|| {
            Regex::new(r"data:[A-Za-z0-9.+_-]+/[A-Za-z0-9.+_-]+;base64,[A-Za-z0-9+/=]{64,}").unwrap()
        });
        out = data_uri_re
            .replace_all(&out, "[base64 payload omitted]")
            .into_owned();
    }

    if out.len() >= 512 {
        let long_b64_re =
            LONG_B64_RE.get_or_init(|| Regex::new(r"[A-Za-z0-9+/_=-]{512,}").unwrap());
        out = long_b64_re
            .replace_all(&out, |caps: &regex::Captures<'_>| {
                let m = caps.get(0).map(|x| x.as_str()).unwrap_or("");
                if looks_like_base64_blob(m) {
                    "[base64 payload omitted]".to_string()
                } else {
                    m.to_string()
                }
            })
            .into_owned();
    }

    if out.len() >= 24 {
        let short_b64_re =
            SHORT_B64_RE.get_or_init(|| Regex::new(r"[A-Za-z0-9+/_-]{24,511}={0,2}").unwrap());
        let src_snapshot = out.clone();
        let mut rebuilt = String::with_capacity(src_snapshot.len());
        let mut last = 0usize;
        for m in short_b64_re.find_iter(&src_snapshot) {
            rebuilt.push_str(&src_snapshot[last..m.start()]);
            let tok = m.as_str();
            let before = &src_snapshot[..m.start()];
            let preceded_by_path = m.start() > 0
                && matches!(src_snapshot.as_bytes()[m.start() - 1], b'/' | b':');
            let in_secret_ctx = has_secret_context_before(before);
            if !preceded_by_path && looks_like_short_base64_secret(tok, in_secret_ctx) {
                rebuilt.push_str("[REDACTED:base64_secret]");
            } else {
                rebuilt.push_str(tok);
            }
            last = m.end();
        }
        if last > 0 {
            rebuilt.push_str(&src_snapshot[last..]);
            out = rebuilt;
        }
    }

    out
}

fn looks_like_base64_blob(s: &str) -> bool {
    if s.len() < 512 {
        return false;
    }
    if s.starts_with("gAAAAA") {
        return true;
    }
    let has_upper = s.bytes().any(|b| b.is_ascii_uppercase());
    let has_lower = s.bytes().any(|b| b.is_ascii_lowercase());
    let has_digit = s.bytes().any(|b| b.is_ascii_digit());
    let has_slash_or_plus = s
        .bytes()
        .any(|b| matches!(b, b'+' | b'/' | b'=' | b'_' | b'-'));
    has_upper && has_lower && has_digit && has_slash_or_plus
}

fn is_binary_or_base64_payload(s: &str) -> bool {
    if s.contains('\0') {
        return true;
    }
    let trimmed = s.trim();
    if trimmed.len() >= 1024
        && !trimmed.contains(' ')
        && !trimmed.contains('\n')
        && looks_like_base64_blob(trimmed)
    {
        return true;
    }
    if trimmed.starts_with("data:") && trimmed.contains(";base64,") && trimmed.len() >= 512 {
        return true;
    }
    false
}

fn truncate_chars(s: &str, max_chars: usize) -> (String, bool) {
    let mut it = s.chars();
    let mut out = String::new();
    for _ in 0..max_chars {
        if let Some(c) = it.next() {
            out.push(c);
        } else {
            return (out, false);
        }
    }
    if it.next().is_some() {
        (out, true)
    } else {
        (out, false)
    }
}

fn truncate_bytes(s: &str, max_bytes: usize) -> (String, bool) {
    if s.len() <= max_bytes {
        return (s.to_string(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    (s[..end].to_string(), true)
}

fn parse_ts_ms(raw: Option<&str>, fallback_iso: &str) -> (String, i64) {
    if let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
            let utc = dt.with_timezone(&Utc);
            return (
                utc.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                utc.timestamp_millis(),
            );
        }
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(fallback_iso) {
        let utc = dt.with_timezone(&Utc);
        return (
            utc.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            utc.timestamp_millis(),
        );
    }
    let now = Utc::now();
    (
        now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        now.timestamp_millis(),
    )
}

fn short_session_tag(session_id: &str) -> String {
    let clean: String = session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    if clean.len() <= 12 && !clean.is_empty() {
        return clean;
    }
    let mut h = Sha256::new();
    h.update(session_id.as_bytes());
    let d = h.finalize();
    d[..6].iter().map(|b| format!("{b:02x}")).collect()
}

fn strip_outer_quotes(s: &str) -> &str {
    let t = s.trim();
    if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        &t[1..t.len() - 1]
    } else {
        t
    }
}

fn pick_tool_key_arg(tool_name: &str, args: &serde_json::Value) -> String {
    let preferred_keys: &[&str] = match tool_name.to_ascii_lowercase().as_str() {
        "bash" | "run_command" | "exec" | "shell" | "exec_command" => {
            &["command", "CommandLine", "cmd", "input", "script"]
        }
        "read" | "write" | "edit" | "read_file" | "write_file" | "edit_file" | "view_file"
        | "apply_patch" => &[
            "file_path",
            "Path",
            "path",
            "TargetFile",
            "AbsolutePath",
            "file",
        ],
        "grep" | "glob" | "grep_search" | "find_by_name" | "search_web" | "websearch" => {
            &["pattern", "Pattern", "query", "Query", "SearchPath", "path"]
        }
        "agent" | "invoke_subagent" | "spawn_agent" => &[
            "Role",
            "task_name",
            "description",
            "Prompt",
            "prompt",
            "message",
        ],
        _ => &[
            "command",
            "CommandLine",
            "cmd",
            "file_path",
            "Path",
            "path",
            "query",
            "Query",
            "pattern",
            "url",
            "message",
            "Prompt",
            "prompt",
            "skill",
            "input",
        ],
    };

    if let Some(obj) = args.as_object() {
        for key in preferred_keys {
            if let Some(val) = obj.get(*key) {
                if let Some(s) = val.as_str() {
                    let unq = strip_outer_quotes(s).trim();
                    if !unq.is_empty() && !unq.starts_with("gAAAAA") {
                        return unq.to_string();
                    }
                }
            }
        }
        for (k, val) in obj {
            if let Some(s) = val.as_str() {
                let unq = strip_outer_quotes(s).trim();
                if !unq.is_empty() && !unq.starts_with("gAAAAA") {
                    return format!("{k}={unq}");
                }
            }
        }
        return args.to_string();
    }

    if let Some(s) = args.as_str() {
        let unq = strip_outer_quotes(s).trim();
        if unq.starts_with('{') {
            if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(unq) {
                return pick_tool_key_arg(tool_name, &parsed);
            }
        }
        return unq.to_string();
    }

    args.to_string()
}

fn parse_exit_code_from_output(text: &str) -> Option<i64> {
    static EXIT_RE: OnceLock<Regex> = OnceLock::new();
    let re = EXIT_RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:exit(?:ed)?(?:\s+with)?\s+code|command\s+exited\s+with\s+code)\s*[:=]?\s*(-?\d+)",
        )
        .unwrap()
    });
    re.captures(text)
        .and_then(|c| c.get(1))
        .and_then(|m| m.as_str().parse::<i64>().ok())
}

// ---------------------------------------------------------------------------
// Per-CLI Line Parsers (Claude, Codex, Antigravity)
// ---------------------------------------------------------------------------

fn parse_claude_line(
    v: &serde_json::Value,
    file_ts: &str,
    call_names: &mut HashMap<String, String>,
) -> Vec<ParsedRawEvent> {
    let mut out = Vec::new();
    let (ts, ts_ms) = parse_ts_ms(v.get("timestamp").and_then(|x| x.as_str()), file_ts);
    let rec_type = v.get("type").and_then(|x| x.as_str()).unwrap_or("");

    match rec_type {
        "system" => {
            let subtype = v.get("subtype").and_then(|x| x.as_str()).unwrap_or("system");
            let content = v
                .get("content")
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("System notice: {subtype}"));
            out.push(ParsedRawEvent {
                ts,
                ts_ms,
                role: "system".into(),
                kind: "notice".into(),
                text: content,
                model: None,
                tool: None,
            });
        }
        "user" => {
            if v.get("isMeta").and_then(|x| x.as_bool()) == Some(true) {
                return out;
            }
            let Some(msg) = v.get("message") else {
                return out;
            };
            let Some(content) = msg.get("content") else {
                return out;
            };
            if let Some(s) = content.as_str() {
                if !s.trim().is_empty() {
                    out.push(ParsedRawEvent {
                        ts,
                        ts_ms,
                        role: "user".into(),
                        kind: "text".into(),
                        text: s.to_string(),
                        model: None,
                        tool: None,
                    });
                }
            } else if let Some(arr) = content.as_array() {
                for block in arr {
                    let btype = block.get("type").and_then(|x| x.as_str()).unwrap_or("");
                    match btype {
                        "text" => {
                            if let Some(t) = block.get("text").and_then(|x| x.as_str()) {
                                if !t.trim().is_empty() {
                                    out.push(ParsedRawEvent {
                                        ts: ts.clone(),
                                        ts_ms,
                                        role: "user".into(),
                                        kind: "text".into(),
                                        text: t.to_string(),
                                        model: None,
                                        tool: None,
                                    });
                                }
                            }
                        }
                        "image" | "document" => {
                            let media = block
                                .get("source")
                                .and_then(|s| s.get("media_type"))
                                .and_then(|m| m.as_str())
                                .unwrap_or("binary");
                            out.push(ParsedRawEvent {
                                ts: ts.clone(),
                                ts_ms,
                                role: "user".into(),
                                kind: "notice".into(),
                                text: format!("[{btype} payload ({media}) omitted]"),
                                model: None,
                                tool: None,
                            });
                        }
                        "tool_result" => {
                            let call_id = block
                                .get("tool_use_id")
                                .and_then(|x| x.as_str())
                                .map(str::to_string);
                            let tool_name = call_id
                                .as_deref()
                                .and_then(|cid| call_names.get(cid))
                                .cloned()
                                .unwrap_or_else(|| "tool".to_string());
                            let is_err = block
                                .get("is_error")
                                .and_then(|x| x.as_bool())
                                .unwrap_or(false);
                            let mut text_parts = Vec::new();
                            let mut had_binary = false;
                            if let Some(c) = block.get("content") {
                                if let Some(s) = c.as_str() {
                                    text_parts.push(s.to_string());
                                } else if let Some(carr) = c.as_array() {
                                    for cb in carr {
                                        let ct =
                                            cb.get("type").and_then(|x| x.as_str()).unwrap_or("");
                                        if ct == "text" {
                                            if let Some(t) = cb.get("text").and_then(|x| x.as_str())
                                            {
                                                text_parts.push(t.to_string());
                                            }
                                        } else if ct == "image" || ct == "document" {
                                            had_binary = true;
                                        }
                                    }
                                }
                            }
                            let combined = text_parts.join("\n");
                            if had_binary && combined.trim().is_empty() {
                                out.push(ParsedRawEvent {
                                    ts: ts.clone(),
                                    ts_ms,
                                    role: "tool".into(),
                                    kind: "notice".into(),
                                    text: format!("[{tool_name} binary/image result omitted]"),
                                    model: None,
                                    tool: None,
                                });
                            } else {
                                let exit_code = parse_exit_code_from_output(&combined);
                                let ok = !is_err && exit_code.map(|c| c == 0).unwrap_or(true);
                                out.push(ParsedRawEvent {
                                    ts: ts.clone(),
                                    ts_ms,
                                    role: "tool".into(),
                                    kind: "tool_result".into(),
                                    text: combined,
                                    model: None,
                                    tool: Some(SessionToolMeta {
                                        name: tool_name,
                                        call_id,
                                        ok: Some(ok),
                                        exit_code,
                                        duration_ms: None,
                                    }),
                                });
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        "assistant" => {
            let Some(msg) = v.get("message") else {
                return out;
            };
            let model = msg
                .get("model")
                .and_then(|x| x.as_str())
                .map(str::to_string);
            let Some(arr) = msg.get("content").and_then(|c| c.as_array()) else {
                return out;
            };
            for block in arr {
                let btype = block.get("type").and_then(|x| x.as_str()).unwrap_or("");
                match btype {
                    "thinking" => {
                        if let Some(t) = block.get("thinking").and_then(|x| x.as_str()) {
                            if !t.trim().is_empty() {
                                out.push(ParsedRawEvent {
                                    ts: ts.clone(),
                                    ts_ms,
                                    role: "assistant".into(),
                                    kind: "thinking".into(),
                                    text: t.to_string(),
                                    model: model.clone(),
                                    tool: None,
                                });
                            }
                        }
                    }
                    "text" => {
                        if let Some(t) = block.get("text").and_then(|x| x.as_str()) {
                            if !t.trim().is_empty() {
                                out.push(ParsedRawEvent {
                                    ts: ts.clone(),
                                    ts_ms,
                                    role: "assistant".into(),
                                    kind: "text".into(),
                                    text: t.to_string(),
                                    model: model.clone(),
                                    tool: None,
                                });
                            }
                        }
                    }
                    "tool_use" => {
                        let name = block
                            .get("name")
                            .and_then(|x| x.as_str())
                            .unwrap_or("tool")
                            .to_string();
                        let call_id = block
                            .get("id")
                            .and_then(|x| x.as_str())
                            .map(str::to_string);
                        if let Some(ref cid) = call_id {
                            call_names.insert(cid.clone(), name.clone());
                        }
                        let input_val = block.get("input").unwrap_or(&serde_json::Value::Null);
                        let key_arg = pick_tool_key_arg(&name, input_val);
                        out.push(ParsedRawEvent {
                            ts: ts.clone(),
                            ts_ms,
                            role: "assistant".into(),
                            kind: "tool_call".into(),
                            text: key_arg,
                            model: model.clone(),
                            tool: Some(SessionToolMeta {
                                name,
                                call_id,
                                ok: None,
                                exit_code: None,
                                duration_ms: None,
                            }),
                        });
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }

    out
}

fn parse_codex_line(
    v: &serde_json::Value,
    file_ts: &str,
    last_model: &mut String,
    call_names: &mut HashMap<String, String>,
) -> Vec<ParsedRawEvent> {
    let mut out = Vec::new();
    let (ts, ts_ms) = parse_ts_ms(v.get("timestamp").and_then(|x| x.as_str()), file_ts);
    let rec_type = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
    let Some(payload) = v.get("payload") else {
        return out;
    };

    if rec_type == "turn_context" {
        if let Some(m) = payload.get("model").and_then(|x| x.as_str()) {
            if !m.is_empty() {
                *last_model = m.to_string();
            }
        }
        return out;
    }

    let ptype = payload.get("type").and_then(|x| x.as_str()).unwrap_or("");
    let cur_model = if last_model.is_empty() {
        None
    } else {
        Some(last_model.clone())
    };

    if rec_type == "event_msg" {
        match ptype {
            "thread_settings_applied" => {
                if let Some(m) = payload
                    .get("thread_settings")
                    .and_then(|s| s.get("model"))
                    .and_then(|x| x.as_str())
                {
                    if !m.is_empty() {
                        *last_model = m.to_string();
                    }
                }
            }
            "context_compacted" => {
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: "system".into(),
                    kind: "notice".into(),
                    text: "Context compacted".into(),
                    model: None,
                    tool: None,
                });
            }
            "turn_aborted" => {
                let reason = payload
                    .get("reason")
                    .and_then(|x| x.as_str())
                    .unwrap_or("aborted");
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: "system".into(),
                    kind: "notice".into(),
                    text: format!("Turn aborted: {reason}"),
                    model: None,
                    tool: None,
                });
            }
            _ => {}
        }
        return out;
    }

    if rec_type != "response_item" {
        return out;
    }

    match ptype {
        "message" => {
            let role = payload.get("role").and_then(|x| x.as_str()).unwrap_or("");
            if role != "user" && role != "assistant" {
                return out;
            }
            let mut texts = Vec::new();
            if let Some(arr) = payload.get("content").and_then(|c| c.as_array()) {
                for item in arr {
                    if let Some(t) = item.get("text").and_then(|x| x.as_str()) {
                        if !t.trim().is_empty() {
                            texts.push(t.to_string());
                        }
                    }
                }
            } else if let Some(s) = payload.get("content").and_then(|c| c.as_str()) {
                if !s.trim().is_empty() {
                    texts.push(s.to_string());
                }
            }
            let combined = texts.join("\n");
            if !combined.trim().is_empty() {
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: role.to_string(),
                    kind: "text".into(),
                    text: combined,
                    model: if role == "assistant" { cur_model } else { None },
                    tool: None,
                });
            }
        }
        "reasoning" => {
            let mut texts = Vec::new();
            if let Some(arr) = payload.get("summary").and_then(|s| s.as_array()) {
                for item in arr {
                    if let Some(t) = item
                        .get("text")
                        .or_else(|| item.get("summary_text"))
                        .and_then(|x| x.as_str())
                    {
                        if !t.trim().is_empty() && !t.starts_with("gAAAAA") {
                            texts.push(t.to_string());
                        }
                    }
                }
            }
            if !texts.is_empty() {
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: "assistant".into(),
                    kind: "thinking".into(),
                    text: texts.join("\n"),
                    model: cur_model,
                    tool: None,
                });
            }
        }
        "function_call" => {
            let name = payload
                .get("name")
                .and_then(|x| x.as_str())
                .unwrap_or("tool")
                .to_string();
            let call_id = payload
                .get("call_id")
                .and_then(|x| x.as_str())
                .map(str::to_string);
            if let Some(ref cid) = call_id {
                call_names.insert(cid.clone(), name.clone());
            }
            let args_raw = payload.get("arguments").unwrap_or(&serde_json::Value::Null);
            let key_arg = pick_tool_key_arg(&name, args_raw);
            out.push(ParsedRawEvent {
                ts,
                ts_ms,
                role: "assistant".into(),
                kind: "tool_call".into(),
                text: key_arg,
                model: cur_model,
                tool: Some(SessionToolMeta {
                    name,
                    call_id,
                    ok: None,
                    exit_code: None,
                    duration_ms: None,
                }),
            });
        }
        "custom_tool_call" => {
            let name = payload
                .get("name")
                .and_then(|x| x.as_str())
                .unwrap_or("exec")
                .to_string();
            let call_id = payload
                .get("call_id")
                .and_then(|x| x.as_str())
                .map(str::to_string);
            if let Some(ref cid) = call_id {
                call_names.insert(cid.clone(), name.clone());
            }
            let input_val = payload.get("input").unwrap_or(&serde_json::Value::Null);
            let key_arg = pick_tool_key_arg(&name, input_val);
            out.push(ParsedRawEvent {
                ts,
                ts_ms,
                role: "assistant".into(),
                kind: "tool_call".into(),
                text: key_arg,
                model: cur_model,
                tool: Some(SessionToolMeta {
                    name,
                    call_id,
                    ok: None,
                    exit_code: None,
                    duration_ms: None,
                }),
            });
        }
        "function_call_output" | "custom_tool_call_output" => {
            let call_id = payload
                .get("call_id")
                .and_then(|x| x.as_str())
                .map(str::to_string);
            let tool_name = call_id
                .as_deref()
                .and_then(|cid| call_names.get(cid))
                .cloned()
                .unwrap_or_else(|| "tool".to_string());
            let mut text_parts = Vec::new();
            if let Some(out_v) = payload.get("output") {
                if let Some(s) = out_v.as_str() {
                    text_parts.push(s.to_string());
                } else if let Some(arr) = out_v.as_array() {
                    for item in arr {
                        if let Some(t) = item.get("text").and_then(|x| x.as_str()) {
                            text_parts.push(t.to_string());
                        }
                    }
                }
            }
            let combined = text_parts.join("\n");
            let exit_code = parse_exit_code_from_output(&combined);
            let ok = exit_code.map(|c| c == 0).unwrap_or(true);
            out.push(ParsedRawEvent {
                ts,
                ts_ms,
                role: "tool".into(),
                kind: "tool_result".into(),
                text: combined,
                model: None,
                tool: Some(SessionToolMeta {
                    name: tool_name,
                    call_id,
                    ok: Some(ok),
                    exit_code,
                    duration_ms: None,
                }),
            });
        }
        "agent_message" => {
            let author = payload
                .get("author")
                .and_then(|x| x.as_str())
                .unwrap_or("subagent");
            let mut texts = Vec::new();
            if let Some(arr) = payload.get("content").and_then(|c| c.as_array()) {
                for item in arr {
                    if let Some(t) = item.get("text").and_then(|x| x.as_str()) {
                        if !t.trim().is_empty() {
                            texts.push(t.to_string());
                        }
                    }
                }
            }
            if !texts.is_empty() {
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: "system".into(),
                    kind: "notice".into(),
                    text: format!("[{author}] {}", texts.join("\n")),
                    model: None,
                    tool: None,
                });
            }
        }
        _ => {}
    }

    out
}

fn parse_agy_line(
    v: &serde_json::Value,
    file_ts: &str,
    pending_calls: &mut VecDeque<(String, String)>,
) -> Vec<ParsedRawEvent> {
    let mut out = Vec::new();
    let (ts, ts_ms) = parse_ts_ms(v.get("created_at").and_then(|x| x.as_str()), file_ts);
    let step_idx = v.get("step_index").and_then(|x| x.as_i64()).unwrap_or(0);
    let rec_type = v.get("type").and_then(|x| x.as_str()).unwrap_or("");
    let source = v.get("source").and_then(|x| x.as_str()).unwrap_or("");
    let model = v.get("model").and_then(|x| x.as_str()).map(str::to_string);

    match rec_type {
        "USER_INPUT" => {
            if let Some(c) = v.get("content").and_then(|x| x.as_str()) {
                if !c.trim().is_empty() {
                    out.push(ParsedRawEvent {
                        ts,
                        ts_ms,
                        role: "user".into(),
                        kind: "text".into(),
                        text: c.to_string(),
                        model: None,
                        tool: None,
                    });
                }
            }
        }
        "PLANNER_RESPONSE" => {
            if let Some(th) = v.get("thinking").and_then(|x| x.as_str()) {
                if !th.trim().is_empty() {
                    out.push(ParsedRawEvent {
                        ts: ts.clone(),
                        ts_ms,
                        role: "assistant".into(),
                        kind: "thinking".into(),
                        text: th.to_string(),
                        model: model.clone(),
                        tool: None,
                    });
                }
            }
            if let Some(tx) = v
                .get("content")
                .or_else(|| v.get("text"))
                .and_then(|x| x.as_str())
            {
                if !tx.trim().is_empty() {
                    out.push(ParsedRawEvent {
                        ts: ts.clone(),
                        ts_ms,
                        role: "assistant".into(),
                        kind: "text".into(),
                        text: tx.to_string(),
                        model: model.clone(),
                        tool: None,
                    });
                }
            }
            if let Some(tcs) = v.get("tool_calls").and_then(|x| x.as_array()) {
                for (idx, tc) in tcs.iter().enumerate() {
                    let name = tc
                        .get("name")
                        .and_then(|x| x.as_str())
                        .unwrap_or("tool")
                        .to_string();
                    let call_id = tc
                        .get("id")
                        .and_then(|x| x.as_str())
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("agy_s{step_idx}_{idx}"));
                    pending_calls.push_back((call_id.clone(), name.clone()));
                    if pending_calls.len() > 64 {
                        pending_calls.pop_front();
                    }
                    let args = tc.get("args").unwrap_or(&serde_json::Value::Null);
                    let key_arg = pick_tool_key_arg(&name, args);
                    out.push(ParsedRawEvent {
                        ts: ts.clone(),
                        ts_ms,
                        role: "assistant".into(),
                        kind: "tool_call".into(),
                        text: key_arg,
                        model: model.clone(),
                        tool: Some(SessionToolMeta {
                            name,
                            call_id: Some(call_id),
                            ok: None,
                            exit_code: None,
                            duration_ms: None,
                        }),
                    });
                }
            }
        }
        "GENERIC" | "TOOL_RESULT" => {
            let content = v.get("content").and_then(|x| x.as_str()).unwrap_or("");
            let err_str = v.get("error").and_then(|x| x.as_str());
            let body = if !content.trim().is_empty() {
                content.to_string()
            } else if let Some(e) = err_str {
                e.to_string()
            } else {
                String::new()
            };
            if !body.is_empty() {
                let (call_id, name) = pending_calls
                    .pop_front()
                    .map(|(cid, n)| (Some(cid), n))
                    .unwrap_or_else(|| (None, "tool".to_string()));
                let exit_code = parse_exit_code_from_output(&body);
                let ok = err_str.is_none() && exit_code.map(|c| c == 0).unwrap_or(true);
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: "tool".into(),
                    kind: "tool_result".into(),
                    text: body,
                    model: None,
                    tool: Some(SessionToolMeta {
                        name,
                        call_id,
                        ok: Some(ok),
                        exit_code,
                        duration_ms: None,
                    }),
                });
            }
        }
        "SYSTEM_MESSAGE" | "CHECKPOINT" | "ERROR_MESSAGE" => {
            let text = v
                .get("content")
                .or_else(|| v.get("error"))
                .and_then(|x| x.as_str())
                .unwrap_or(rec_type);
            if !text.trim().is_empty() {
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: "system".into(),
                    kind: "notice".into(),
                    text: text.to_string(),
                    model: None,
                    tool: None,
                });
            }
        }
        _ if source == "USER" || source == "USER_EXPLICIT" => {
            if let Some(c) = v.get("content").and_then(|x| x.as_str()) {
                if !c.trim().is_empty() {
                    out.push(ParsedRawEvent {
                        ts,
                        ts_ms,
                        role: "user".into(),
                        kind: "text".into(),
                        text: c.to_string(),
                        model: None,
                        tool: None,
                    });
                }
            }
        }
        _ => {}
    }

    out
}

// ---------------------------------------------------------------------------
// Single-Flight Per-File Lock + Bounded Chunked Indexing (`B3`, `I4`, `I5`)
// ---------------------------------------------------------------------------

fn file_index_lock(path: &Path) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();
    let map_mtx = LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = map_mtx.lock().unwrap_or_else(|e| e.into_inner());
    map.entry(path.to_path_buf())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

pub fn resolve_session_home() -> PathBuf {
    if let Ok(custom) = std::env::var("PEERSWARM_SESSION_HOME") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"))
}

struct DiscoveredSessionFile {
    path: PathBuf,
    cli: String,
    session_id: String,
    agent: String,
    mtime_secs: u64,
}

fn file_mtime_secs(p: &Path) -> u64 {
    std::fs::metadata(p)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn file_inode(meta: &std::fs::Metadata) -> i64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.ino() as i64
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        0
    }
}

fn discover_peer_files(
    ws: &Workspace,
    state_conn: Option<&Connection>,
    peer_id: &str,
    home: &Path,
) -> Vec<DiscoveredSessionFile> {
    let Some(peer_cfg) = ws.config.peers.get(peer_id) else {
        return Vec::new();
    };
    let repo_str = ws.repo_root.display().to_string();
    let session_id: Option<String> = state_conn.and_then(|c| {
        c.query_row(
            "SELECT session_id FROM peers WHERE id = ?1",
            params![peer_id],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
        .flatten()
    });

    let mut out = Vec::new();
    match peer_cfg.cli.as_str() {
        "claude" => {
            // I4: coordinator-scoped Claude discovery (never sweeps personal repo-root sessions!)
            for (path, is_sub) in usage::discover_claude_coordinator_jsonl_files(
                home,
                ws,
                peer_id,
                session_id.as_deref(),
            ) {
                let stem = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("session")
                    .to_string();
                let agent = if is_sub {
                    stem.clone()
                } else {
                    "main".to_string()
                };
                let mtime_secs = file_mtime_secs(&path);
                out.push(DiscoveredSessionFile {
                    path,
                    cli: "claude".into(),
                    session_id: stem,
                    agent,
                    mtime_secs,
                });
            }
        }
        "codex" => {
            for path in usage::discover_codex_jsonl_files(home, &repo_str, session_id.as_deref()) {
                let stem = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("session")
                    .to_string();
                let is_child = usage::codex_rollout_is_child(&path);
                let agent = if is_child {
                    stem.clone()
                } else {
                    "main".to_string()
                };
                let mtime_secs = file_mtime_secs(&path);
                out.push(DiscoveredSessionFile {
                    path,
                    cli: "codex".into(),
                    session_id: stem,
                    agent,
                    mtime_secs,
                });
            }
        }
        "agy" => {
            for (path, is_sub) in usage::discover_all_agy_coordinator_jsonl_files(
                home,
                ws,
                peer_id,
                peer_cfg,
                &repo_str,
                session_id.as_deref(),
            ) {
                let sid = path
                    .parent()
                    .and_then(|p| p.parent())
                    .and_then(|p| p.parent())
                    .and_then(|p| p.file_name())
                    .and_then(|s| s.to_str())
                    .unwrap_or("session")
                    .to_string();
                let agent = if is_sub {
                    sid.clone()
                } else {
                    "main".to_string()
                };
                let mtime_secs = file_mtime_secs(&path);
                out.push(DiscoveredSessionFile {
                    path,
                    cli: "agy".into(),
                    session_id: sid,
                    agent,
                    mtime_secs,
                });
            }
        }
        "grok" => {
            for (sid, sdir, is_sub) in usage::discover_all_grok_coordinator_sessions(
                home,
                ws,
                peer_id,
                peer_cfg,
                session_id.as_deref(),
            ) {
                let db_path = sdir.join("session.sqlite");
                if !db_path.is_file() {
                    continue;
                }
                let agent = if is_sub {
                    sid.clone()
                } else {
                    "main".to_string()
                };
                let wal_path = sdir.join("session.sqlite-wal");
                let mtime_secs = file_mtime_secs(&db_path).max(file_mtime_secs(&wal_path));
                out.push(DiscoveredSessionFile {
                    path: db_path,
                    cli: "grok".into(),
                    session_id: sid,
                    agent,
                    mtime_secs,
                });
            }
        }
        _ => {}
    }

    out.sort_by(|a, b| b.mtime_secs.cmp(&a.mtime_secs));
    out
}

type PendingEventTuple = (
    String,
    i64,
    String,
    i64,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    bool,
    i64,
);

#[allow(clippy::too_many_arguments)]
fn flush_session_chunk(
    conn: &mut Connection,
    peer_id: &str,
    cli: &str,
    session_id: &str,
    agent: &str,
    file_key: &str,
    inode: i64,
    file_size: i64,
    offset: u64,
    next_seq: i64,
    started_at: &str,
    last_model: &str,
    tail_seeded: bool,
    chunk: &mut Vec<PendingEventTuple>,
) -> Result<usize> {
    let inserted = chunk.len();
    let tx = conn.transaction()?;
    if !chunk.is_empty() {
        let mut stmt = tx.prepare(
            "INSERT OR IGNORE INTO session_events (
                event_id, peer_id, session_id, agent, seq, ts, ts_ms, role, kind,
                text, full_text, model, tool_json, truncated, bytes, file_path
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
        )?;
        for (
            event_id,
            seq,
            ts,
            ts_ms,
            role,
            kind,
            display_text,
            full_text,
            model,
            tool_json,
            truncated,
            bytes,
        ) in chunk.drain(..)
        {
            stmt.execute(params![
                event_id,
                peer_id,
                session_id,
                agent,
                seq,
                ts,
                ts_ms,
                role,
                kind,
                display_text,
                full_text,
                model,
                tool_json,
                if truncated { 1 } else { 0 },
                bytes,
                file_key,
            ])?;
        }
    }
    tx.execute(
        "INSERT INTO session_file_offsets (
            file_path, peer_id, cli, session_id, agent, inode, file_size, byte_offset, next_seq,
            started_at, last_model, tail_seeded, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(file_path) DO UPDATE SET
           agent = excluded.agent,
           inode = excluded.inode,
           file_size = excluded.file_size,
           byte_offset = excluded.byte_offset,
           next_seq = excluded.next_seq,
           started_at = CASE WHEN session_file_offsets.started_at = '' THEN excluded.started_at ELSE session_file_offsets.started_at END,
           last_model = excluded.last_model,
           tail_seeded = MAX(session_file_offsets.tail_seeded, excluded.tail_seeded),
           updated_at = excluded.updated_at",
        params![
            file_key,
            peer_id,
            cli,
            session_id,
            agent,
            inode,
            file_size,
            offset as i64,
            next_seq,
            started_at,
            last_model,
            if tail_seeded { 1 } else { 0 },
            now_iso(),
        ],
    )?;
    tx.commit()?;
    Ok(inserted)
}

/// Incrementally index a single JSONL session file using bounded chunks, single-flight locking,
/// inode/size rotation detection (`I5`), and tail-seeking for huge unseen files (`B3`).
pub fn index_session_file(
    conn: &mut Connection,
    peer_id: &str,
    cli: &str,
    session_id: &str,
    agent: &str,
    path: &Path,
    operator_token: Option<&str>,
) -> Result<usize> {
    let mut literals = Vec::new();
    if let Some(tok) = operator_token.map(str::trim).filter(|t| t.len() >= 8) {
        literals.push(tok.to_string());
    }
    index_session_file_bounded(
        conn,
        peer_id,
        cli,
        session_id,
        agent,
        path,
        &literals,
        DEFAULT_PASS_BYTE_CAP,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn index_session_file_bounded(
    conn: &mut Connection,
    peer_id: &str,
    cli: &str,
    session_id: &str,
    agent: &str,
    path: &Path,
    secret_literals: &[String],
    max_bytes_per_pass: u64,
    nonblocking_lock: bool,
) -> Result<usize> {
    // Single-flight per-file guard (B3): never allow concurrent indexing of the same file
    let lock = file_index_lock(path);
    let _guard = if nonblocking_lock {
        match lock.try_lock() {
            Ok(g) => g,
            Err(_) => return Ok(0),
        }
    } else {
        lock.lock().unwrap_or_else(|e| e.into_inner())
    };

    if cli == "grok" {
        return index_grok_sqlite_session(
            conn,
            peer_id,
            session_id,
            agent,
            path,
            secret_literals,
        );
    }

    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => return Ok(0),
    };
    let cur_size = meta.len();
    let cur_inode = file_inode(&meta);
    let file_key = path.display().to_string();

    let existing: Option<(i64, i64, i64, i64, String, String, String)> = conn
        .query_row(
            "SELECT inode, file_size, byte_offset, next_seq, started_at, last_model, agent
             FROM session_file_offsets WHERE file_path = ?1",
            params![file_key],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )
        .optional()?;

    let (mut offset, mut next_seq, mut started_at, mut last_model, is_new_file) = match existing {
        Some((saved_inode, _saved_size, saved_off, seq, st, lm, saved_agent)) => {
            let off_u64 = saved_off.max(0) as u64;
            let inode_changed = saved_inode != 0 && cur_inode != 0 && saved_inode != cur_inode;
            let file_shrank = cur_size < off_u64;
            if inode_changed || file_shrank {
                // I5: File was replaced or truncated — clear stale rows and re-index cleanly
                let tx = conn.transaction()?;
                tx.execute(
                    "DELETE FROM session_events WHERE file_path = ?1",
                    params![file_key],
                )?;
                tx.execute(
                    "DELETE FROM session_file_offsets WHERE file_path = ?1",
                    params![file_key],
                )?;
                tx.commit()?;
                (0u64, 0i64, String::new(), String::new(), true)
            } else {
                // Re-classify existing rows if this file's agent identity changed (e.g. an agy
                // root coordinator previously misclassified under its UUID instead of "main").
                if saved_agent != agent {
                    let tx = conn.transaction()?;
                    tx.execute(
                        "UPDATE session_events SET agent = ?1 WHERE file_path = ?2 AND agent != ?1",
                        params![agent, file_key],
                    )?;
                    tx.execute(
                        "UPDATE session_file_offsets SET agent = ?1 WHERE file_path = ?2",
                        params![agent, file_key],
                    )?;
                    tx.commit()?;
                }
                (off_u64, seq.max(0), st, lm, false)
            }
        }
        None => (0u64, 0i64, String::new(), String::new(), true),
    };

    if cur_size <= offset {
        return Ok(0);
    }

    let file_ts = meta
        .modified()
        .ok()
        .map(|m| DateTime::<Utc>::from(m).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(now_iso);

    let mut file = File::open(path)?;

    // B3: For brand-new huge files (>16 MiB, e.g., 2.2 GB history), jump directly to the live
    // tail window at the next newline boundary so head pages populate in <150ms!
    let mut tail_seeded = false;
    let mut pending_tail_notice: Option<String> = None;
    if is_new_file && cur_size > HUGE_FILE_TAIL_THRESHOLD {
        let seek_pos = cur_size.saturating_sub(HUGE_FILE_TAIL_WINDOW);
        file.seek(SeekFrom::Start(seek_pos))?;
        let mut skip_reader = BufReader::new(&file);
        let mut discard = String::new();
        let skipped = skip_reader.read_line(&mut discard).unwrap_or(0) as u64;
        offset = seek_pos + skipped;
        tail_seeded = true;
        pending_tail_notice = Some(format!(
            "Older history not indexed (skipped first {:.1} MiB of {:.1} MiB transcript)",
            offset as f64 / (1024.0 * 1024.0),
            cur_size as f64 / (1024.0 * 1024.0)
        ));
    }

    file.seek(SeekFrom::Start(offset))?;
    let mut reader = BufReader::new(file);

    let sid_tag = short_session_tag(session_id);
    let mut call_names: HashMap<String, String> = HashMap::new();
    let mut agy_pending: VecDeque<(String, String)> = VecDeque::new();
    let mut chunk: Vec<PendingEventTuple> = Vec::with_capacity(CHUNK_MAX_EVENTS);
    let mut chunk_bytes = 0usize;
    let mut pass_bytes = 0u64;
    let mut total_inserted = 0usize;

    let mut line = String::new();
    loop {
        if pass_bytes >= max_bytes_per_pass {
            break;
        }
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        if !line.ends_with('\n') {
            break; // partial line being written; do not advance offset past it
        }
        offset += n as u64;
        pass_bytes += n as u64;

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };

        let parsed = match cli {
            "claude" => parse_claude_line(&v, &file_ts, &mut call_names),
            "codex" => parse_codex_line(&v, &file_ts, &mut last_model, &mut call_names),
            "agy" => parse_agy_line(&v, &file_ts, &mut agy_pending),
            _ => Vec::new(),
        };

        for raw_ev in parsed {
            if let Some(notice_text) = pending_tail_notice.take() {
                let notice_bytes = notice_text.len() as i64;
                let notice_id = format!("{peer_id}:{sid_tag}:tail-truncated");
                chunk_bytes += notice_text.len() * 2 + 128;
                chunk.push((
                    notice_id,
                    0,
                    raw_ev.ts.clone(),
                    raw_ev.ts_ms.saturating_sub(1),
                    "system".to_string(),
                    "notice".to_string(),
                    notice_text.clone(),
                    notice_text,
                    None,
                    None,
                    false,
                    notice_bytes,
                ));
            }
            if started_at.is_empty() {
                started_at = raw_ev.ts.clone();
            }
            next_seq += 1;
            let event_id = format!("{peer_id}:{sid_tag}:{next_seq}");

            let (kind, role, tool_meta, raw_body) = if is_binary_or_base64_payload(&raw_ev.text) {
                (
                    "notice".to_string(),
                    raw_ev.role.clone(),
                    None,
                    "[binary/base64 payload omitted]".to_string(),
                )
            } else {
                (
                    raw_ev.kind.clone(),
                    raw_ev.role.clone(),
                    raw_ev.tool.clone(),
                    raw_ev.text,
                )
            };

            // Redact ALL secrets BEFORE storing, indexing in FTS5, or serving (`B2`)
            let redacted = redact_secrets_with_literals(&raw_body, secret_literals);
            let full_bytes = redacted.len() as i64;
            let (full_text, _full_cut) = truncate_bytes(&redacted, MAX_FULL_EVENT_BYTES);

            let display_cap = match kind.as_str() {
                "tool_result" => MAX_TOOL_RESULT_CHARS,
                "tool_call" => MAX_TOOL_CALL_CHARS,
                _ => MAX_TEXT_CHARS,
            };
            let (display_text, truncated) = truncate_chars(&redacted, display_cap);
            let tool_json = tool_meta
                .as_ref()
                .and_then(|t| serde_json::to_string(t).ok());

            chunk_bytes += display_text.len() + full_text.len() + 128;
            chunk.push((
                event_id,
                next_seq,
                raw_ev.ts,
                raw_ev.ts_ms,
                role,
                kind,
                display_text,
                full_text,
                raw_ev.model,
                tool_json,
                truncated,
                full_bytes,
            ));

            if chunk.len() >= CHUNK_MAX_EVENTS || chunk_bytes >= CHUNK_MAX_BYTES {
                let st = if started_at.is_empty() {
                    file_ts.as_str()
                } else {
                    started_at.as_str()
                };
                total_inserted += flush_session_chunk(
                    conn,
                    peer_id,
                    cli,
                    session_id,
                    agent,
                    &file_key,
                    cur_inode,
                    cur_size as i64,
                    offset,
                    next_seq,
                    st,
                    &last_model,
                    tail_seeded,
                    &mut chunk,
                )?;
                chunk_bytes = 0;
            }
        }
    }

    if started_at.is_empty() {
        started_at = file_ts;
    }

    if !chunk.is_empty() || pass_bytes > 0 || is_new_file {
        total_inserted += flush_session_chunk(
            conn,
            peer_id,
            cli,
            session_id,
            agent,
            &file_key,
            cur_inode,
            cur_size as i64,
            offset,
            next_seq,
            &started_at,
            &last_model,
            tail_seeded,
            &mut chunk,
        )?;
    }

    Ok(total_inserted)
}

fn extract_xml_tag_inner<'a>(s: &'a str, open: &str, close: &str) -> Option<&'a str> {
    let start = s.find(open)? + open.len();
    let rest = &s[start..];
    let end = rest.find(close)?;
    Some(rest[..end].trim())
}

fn parse_grok_message_json(
    v: &serde_json::Value,
    default_ts: &str,
    default_model: Option<&str>,
    call_names: &mut HashMap<String, String>,
) -> Vec<ParsedRawEvent> {
    let mut out = Vec::new();
    let role = v.get("role").and_then(|x| x.as_str()).unwrap_or("");
    let (ts, ts_ms) = parse_ts_ms(None, default_ts);
    let model = default_model.map(str::to_string);

    match role {
        "user" => {
            let text_raw = match v.get("content") {
                Some(serde_json::Value::String(s)) => s.clone(),
                Some(serde_json::Value::Array(arr)) => arr
                    .iter()
                    .filter_map(|part| {
                        if part.get("type").and_then(|t| t.as_str()) == Some("text") {
                            part.get("text").and_then(|t| t.as_str())
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n"),
                _ => String::new(),
            };
            let trimmed = text_raw.trim();
            // Skip synthetic environment/workspace preamble blobs
            if trimmed.is_empty() || trimmed.starts_with("<user_info>") {
                return out;
            }
            let cleaned = extract_xml_tag_inner(trimmed, "<user_query>", "</user_query>")
                .unwrap_or(trimmed);
            if !cleaned.is_empty() {
                out.push(ParsedRawEvent {
                    ts,
                    ts_ms,
                    role: "user".to_string(),
                    kind: "message".to_string(),
                    text: cleaned.to_string(),
                    model: None,
                    tool: None,
                });
            }
        }
        "assistant" => {
            if let Some(s) = v.get("content").and_then(|c| c.as_str()) {
                let t = s.trim();
                if !t.is_empty() {
                    out.push(ParsedRawEvent {
                        ts,
                        ts_ms,
                        role: "assistant".to_string(),
                        kind: "message".to_string(),
                        text: t.to_string(),
                        model,
                        tool: None,
                    });
                }
                return out;
            }
            if let Some(arr) = v.get("content").and_then(|c| c.as_array()) {
                for part in arr {
                    let ptype = part.get("type").and_then(|x| x.as_str()).unwrap_or("");
                    match ptype {
                        "text" => {
                            let t = part.get("text").and_then(|x| x.as_str()).unwrap_or("").trim();
                            if !t.is_empty() {
                                out.push(ParsedRawEvent {
                                    ts: ts.clone(),
                                    ts_ms,
                                    role: "assistant".to_string(),
                                    kind: "message".to_string(),
                                    text: t.to_string(),
                                    model: model.clone(),
                                    tool: None,
                                });
                            }
                        }
                        "reasoning" => {
                            let t = part.get("text").and_then(|x| x.as_str()).unwrap_or("").trim();
                            if !t.is_empty() {
                                out.push(ParsedRawEvent {
                                    ts: ts.clone(),
                                    ts_ms,
                                    role: "assistant".to_string(),
                                    kind: "thinking".to_string(),
                                    text: t.to_string(),
                                    model: model.clone(),
                                    tool: None,
                                });
                            }
                        }
                        "tool-call" => {
                            let name = part
                                .get("toolName")
                                .and_then(|x| x.as_str())
                                .unwrap_or("tool")
                                .to_string();
                            let call_id = part
                                .get("toolCallId")
                                .and_then(|x| x.as_str())
                                .map(str::to_string);
                            if let Some(ref cid) = call_id {
                                call_names.insert(cid.clone(), name.clone());
                            }
                            let args_str = part
                                .get("args")
                                .or_else(|| part.get("input"))
                                .map(|a| {
                                    if let Some(s) = a.as_str() {
                                        s.to_string()
                                    } else {
                                        serde_json::to_string_pretty(a).unwrap_or_default()
                                    }
                                })
                                .unwrap_or_default();
                            out.push(ParsedRawEvent {
                                ts: ts.clone(),
                                ts_ms,
                                role: "assistant".to_string(),
                                kind: "tool_call".to_string(),
                                text: if args_str.is_empty() {
                                    name.clone()
                                } else {
                                    format!("{name}({args_str})")
                                },
                                model: model.clone(),
                                tool: Some(SessionToolMeta {
                                    name,
                                    call_id,
                                    ok: None,
                                    exit_code: None,
                                    duration_ms: None,
                                }),
                            });
                        }
                        _ => {}
                    }
                }
            }
        }
        "tool" => {
            if let Some(arr) = v.get("content").and_then(|c| c.as_array()) {
                for part in arr {
                    if part.get("type").and_then(|x| x.as_str()) != Some("tool-result") {
                        continue;
                    }
                    let call_id = part
                        .get("toolCallId")
                        .and_then(|x| x.as_str())
                        .map(str::to_string);
                    let name = part
                        .get("toolName")
                        .and_then(|x| x.as_str())
                        .map(str::to_string)
                        .or_else(|| call_id.as_ref().and_then(|cid| call_names.get(cid).cloned()))
                        .unwrap_or_else(|| "tool".to_string());
                    let body = part
                        .get("result")
                        .or_else(|| part.get("output"))
                        .map(|r| {
                            if let Some(s) = r.as_str() {
                                s.to_string()
                            } else {
                                serde_json::to_string(r).unwrap_or_default()
                            }
                        })
                        .unwrap_or_default();
                    let is_err = part.get("isError").and_then(|x| x.as_bool());
                    if !body.trim().is_empty() {
                        out.push(ParsedRawEvent {
                            ts: ts.clone(),
                            ts_ms,
                            role: "tool".to_string(),
                            kind: "tool_result".to_string(),
                            text: body,
                            model: None,
                            tool: Some(SessionToolMeta {
                                name,
                                call_id,
                                ok: is_err.map(|e| !e),
                                exit_code: None,
                                duration_ms: None,
                            }),
                        });
                    }
                }
            }
        }
        _ => {}
    }
    out
}

/// Incrementally index a Grok 2.x `[unified]` `session.sqlite` database into `sessions.db`.
/// Opens `session.sqlite` read-only with a short busy timeout so it never blocks Grok's writer,
/// and tracks the highest indexed `cursorDiskKV.rowid` in `session_file_offsets.byte_offset`.
fn index_grok_sqlite_session(
    conn: &mut Connection,
    peer_id: &str,
    session_id: &str,
    agent: &str,
    path: &Path,
    secret_literals: &[String],
) -> Result<usize> {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(_) => return Ok(0),
    };
    let wal_path = path.with_file_name("session.sqlite-wal");
    let wal_len = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
    let cur_size = meta.len().saturating_add(wal_len);
    let cur_inode = file_inode(&meta);
    let file_key = path.display().to_string();

    let existing: Option<(i64, i64, i64, i64, String, String, String)> = conn
        .query_row(
            "SELECT inode, file_size, byte_offset, next_seq, started_at, last_model, agent
             FROM session_file_offsets WHERE file_path = ?1",
            params![file_key],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )
        .optional()?;

    let (mut last_rowid, mut next_seq, mut started_at, mut last_model, is_new_file) = match existing
    {
        Some((saved_inode, _saved_size, saved_rowid, seq, st, lm, saved_agent)) => {
            let inode_changed = saved_inode != 0 && cur_inode != 0 && saved_inode != cur_inode;
            if inode_changed {
                let tx = conn.transaction()?;
                tx.execute(
                    "DELETE FROM session_events WHERE file_path = ?1",
                    params![file_key],
                )?;
                tx.execute(
                    "DELETE FROM session_file_offsets WHERE file_path = ?1",
                    params![file_key],
                )?;
                tx.commit()?;
                (0i64, 0i64, String::new(), String::new(), true)
            } else {
                if saved_agent != agent {
                    let tx = conn.transaction()?;
                    tx.execute(
                        "UPDATE session_events SET agent = ?1 WHERE file_path = ?2 AND agent != ?1",
                        params![agent, file_key],
                    )?;
                    tx.execute(
                        "UPDATE session_file_offsets SET agent = ?1 WHERE file_path = ?2",
                        params![agent, file_key],
                    )?;
                    tx.commit()?;
                }
                (saved_rowid.max(0), seq.max(0), st, lm, false)
            }
        }
        None => (0i64, 0i64, String::new(), String::new(), true),
    };

    let sdir = path.parent();
    let meta_json = sdir
        .and_then(|d| std::fs::read_to_string(d.join("meta.json")).ok())
        .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok());
    let default_ts = meta_json
        .as_ref()
        .and_then(|v| {
            v.get("updatedAtMs")
                .or_else(|| v.get("createdAtMs"))
                .and_then(|x| x.as_i64())
        })
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| {
            meta.modified()
                .ok()
                .map(|m| {
                    DateTime::<Utc>::from(m).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                })
                .unwrap_or_else(now_iso)
        });
    if started_at.is_empty() {
        started_at = meta_json
            .as_ref()
            .and_then(|v| v.get("createdAtMs").and_then(|x| x.as_i64()))
            .and_then(DateTime::<Utc>::from_timestamp_millis)
            .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| default_ts.clone());
    }
    if last_model.is_empty() {
        if let Some(m) = sdir
            .and_then(|d| std::fs::read_to_string(d.join("grok-session-model")).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            last_model = m;
        }
    }

    let Ok(src) = Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return Ok(0);
    };
    let _ = src.busy_timeout(Duration::from_millis(150));

    let Ok(mut stmt) = src.prepare(
        "SELECT rowid, value FROM cursorDiskKV WHERE rowid > ?1 ORDER BY rowid ASC LIMIT 200",
    ) else {
        return Ok(0);
    };
    let rows: Vec<(i64, Vec<u8>)> = stmt
        .query_map(params![last_rowid], |r| {
            let rid: i64 = r.get(0)?;
            let val_ref = r.get_ref(1)?;
            let bytes = match val_ref {
                rusqlite::types::ValueRef::Blob(b) => b.to_vec(),
                rusqlite::types::ValueRef::Text(t) => t.to_vec(),
                _ => Vec::new(),
            };
            Ok((rid, bytes))
        })
        .ok()
        .map(|it| it.filter_map(|r| r.ok()).collect())
        .unwrap_or_default();

    if rows.is_empty() && !is_new_file {
        return Ok(0);
    }

    let sid_tag = short_session_tag(session_id);
    let mut call_names: HashMap<String, String> = HashMap::new();
    let mut chunk: Vec<PendingEventTuple> = Vec::with_capacity(CHUNK_MAX_EVENTS);
    let mut chunk_bytes = 0usize;
    let mut total_inserted = 0usize;
    let model_opt = (!last_model.is_empty()).then_some(last_model.as_str());

    for (rid, bytes) in rows {
        last_rowid = rid;
        if !bytes.starts_with(b"{") {
            continue;
        }
        let Ok(v) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            continue;
        };
        let parsed = parse_grok_message_json(&v, &default_ts, model_opt, &mut call_names);
        for raw_ev in parsed {
            next_seq += 1;
            let event_id = format!("{peer_id}:{sid_tag}:{next_seq}");
            let (kind, role, tool_meta, raw_body) = if is_binary_or_base64_payload(&raw_ev.text) {
                (
                    "notice".to_string(),
                    raw_ev.role.clone(),
                    None,
                    "[binary/base64 payload omitted]".to_string(),
                )
            } else {
                (
                    raw_ev.kind.clone(),
                    raw_ev.role.clone(),
                    raw_ev.tool.clone(),
                    raw_ev.text,
                )
            };
            let redacted = redact_secrets_with_literals(&raw_body, secret_literals);
            let full_bytes = redacted.len() as i64;
            let (full_text, _full_cut) = truncate_bytes(&redacted, MAX_FULL_EVENT_BYTES);
            let display_cap = match kind.as_str() {
                "tool_result" => MAX_TOOL_RESULT_CHARS,
                "tool_call" => MAX_TOOL_CALL_CHARS,
                _ => MAX_TEXT_CHARS,
            };
            let (display_text, truncated) = truncate_chars(&redacted, display_cap);
            let tool_json = tool_meta
                .as_ref()
                .and_then(|t| serde_json::to_string(t).ok());
            chunk_bytes += display_text.len() + full_text.len() + 128;
            chunk.push((
                event_id,
                next_seq,
                raw_ev.ts,
                raw_ev.ts_ms,
                role,
                kind,
                display_text,
                full_text,
                raw_ev.model,
                tool_json,
                truncated,
                full_bytes,
            ));
            if chunk.len() >= CHUNK_MAX_EVENTS || chunk_bytes >= CHUNK_MAX_BYTES {
                total_inserted += flush_session_chunk(
                    conn,
                    peer_id,
                    "grok",
                    session_id,
                    agent,
                    &file_key,
                    cur_inode,
                    cur_size as i64,
                    last_rowid.max(0) as u64,
                    next_seq,
                    &started_at,
                    &last_model,
                    false,
                    &mut chunk,
                )?;
                chunk_bytes = 0;
            }
        }
    }

    if !chunk.is_empty() || last_rowid > 0 || is_new_file {
        total_inserted += flush_session_chunk(
            conn,
            peer_id,
            "grok",
            session_id,
            agent,
            &file_key,
            cur_inode,
            cur_size as i64,
            last_rowid.max(0) as u64,
            next_seq,
            &started_at,
            &last_model,
            false,
            &mut chunk,
        )?;
    }

    Ok(total_inserted)
}

/// Incrementally index session files for a single peer into `sessions.db` with bounded bytes
/// and nonblocking single-flight lock (for fast HTTP/SSE tail catch-up).
pub fn index_peer_sessions(
    ws: &Workspace,
    state_conn: Option<&Connection>,
    sessions_conn: &mut Connection,
    peer_id: &str,
    home: &Path,
    time_budget: Option<Duration>,
    byte_cap: u64,
) -> Result<usize> {
    let literals = collect_known_secret_literals(ws);
    let files = discover_peer_files(ws, state_conn, peer_id, home);
    let start = Instant::now();
    let mut total = 0usize;
    for f in files {
        if let Some(budget) = time_budget {
            if start.elapsed() >= budget {
                break;
            }
        }
        if let Ok(n) = index_session_file_bounded(
            sessions_conn,
            peer_id,
            &f.cli,
            &f.session_id,
            &f.agent,
            &f.path,
            &literals,
            byte_cap,
            true,
        ) {
            total += n;
        }
    }
    Ok(total)
}

/// Incrementally index all configured peers' session logs into `sessions.db` (collector loop).
pub fn index_all_sessions(
    ws: &Workspace,
    state_conn: Option<&Connection>,
    time_budget: Option<Duration>,
) -> Result<usize> {
    let mut sessions_conn = open_sessions_db(ws)?;
    let home = resolve_session_home();
    let start = Instant::now();
    let mut total = 0usize;
    for peer_id in ws.config.peers.keys() {
        let remaining = time_budget.map(|b| b.saturating_sub(start.elapsed()));
        if remaining == Some(Duration::ZERO) {
            break;
        }
        total += index_peer_sessions(
            ws,
            state_conn,
            &mut sessions_conn,
            peer_id,
            &home,
            remaining,
            DEFAULT_PASS_BYTE_CAP,
        )?;
    }
    let _ = prune_sessions_db(&mut sessions_conn);
    Ok(total)
}

// ---------------------------------------------------------------------------
// Querying Session Pages, Cross-Session Boundaries, Single Event & SSE Tail
// ---------------------------------------------------------------------------

fn row_to_stored_event(r: &rusqlite::Row<'_>) -> rusqlite::Result<StoredEventRow> {
    let tool_json: Option<String> = r.get(11)?;
    let tool: Option<SessionToolMeta> = tool_json
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok());
    let truncated_i: i64 = r.get(12)?;
    let kind: String = r.get(8)?;
    let text: String = r.get(9)?;
    let older_history_truncated =
        kind == "notice" && text.starts_with("Older history not indexed");
    Ok(StoredEventRow {
        rowid: r.get(0)?,
        ts_ms: r.get(6)?,
        event: NormalizedSessionEvent {
            id: r.get(1)?,
            peer: r.get(2)?,
            session_id: r.get(3)?,
            agent: r.get(4)?,
            ts: r.get(5)?,
            role: r.get(7)?,
            kind,
            text,
            model: r.get(10)?,
            tool,
            truncated: truncated_i != 0,
            bytes: r.get(13)?,
            older_history_truncated,
        },
        full_text: r.get(14)?,
    })
}

fn has_tail_seeded_file(conn: &Connection, peer_id: &str, agent_filter: Option<&str>) -> bool {
    let cnt: i64 = if let Some(a) = agent_filter {
        conn.query_row(
            "SELECT COUNT(*) FROM session_file_offsets WHERE peer_id = ?1 AND agent = ?2 AND tail_seeded != 0",
            params![peer_id, a],
            |r| r.get(0),
        )
        .unwrap_or(0)
    } else {
        conn.query_row(
            "SELECT COUNT(*) FROM session_file_offsets WHERE peer_id = ?1 AND tail_seeded != 0",
            params![peer_id],
            |r| r.get(0),
        )
        .unwrap_or(0)
    };
    cnt > 0
}

fn list_peer_sessions_meta(
    conn: &Connection,
    peer_id: &str,
    agent_filter: Option<&str>,
) -> Result<Vec<SessionSummaryInfo>> {
    let mut out = Vec::new();
    let (sql, has_agent) = if agent_filter.is_some() {
        (
            "SELECT session_id, MIN(ts) AS started_at, COUNT(*) AS cnt, MAX(ts_ms) AS last_ms
             FROM session_events
             WHERE peer_id = ?1 AND agent = ?2
             GROUP BY session_id
             ORDER BY last_ms DESC
             LIMIT 30",
            true,
        )
    } else {
        (
            "SELECT session_id, MIN(ts) AS started_at, COUNT(*) AS cnt, MAX(ts_ms) AS last_ms
             FROM session_events
             WHERE peer_id = ?1
             GROUP BY session_id
             ORDER BY last_ms DESC
             LIMIT 30",
            false,
        )
    };
    let mut stmt = conn.prepare(sql)?;
    if has_agent {
        for r in stmt.query_map(params![peer_id, agent_filter.unwrap()], |r| {
            Ok(SessionSummaryInfo {
                session_id: r.get(0)?,
                started_at: r.get(1)?,
                events: r.get(2)?,
            })
        })? {
            out.push(r?);
        }
    } else {
        for r in stmt.query_map(params![peer_id], |r| {
            Ok(SessionSummaryInfo {
                session_id: r.get(0)?,
                started_at: r.get(1)?,
                events: r.get(2)?,
            })
        })? {
            out.push(r?);
        }
    }
    Ok(out)
}

fn inject_session_boundary_notices(
    peer_id: &str,
    rows: &[StoredEventRow],
) -> Vec<NormalizedSessionEvent> {
    let mut out = Vec::with_capacity(rows.len() + 2);
    for (idx, row) in rows.iter().enumerate() {
        if idx > 0 {
            let prev = &rows[idx - 1].event;
            if prev.session_id != row.event.session_id {
                let msg = format!(
                    "Session boundary: switched from {} to {}",
                    row.event.session_id, prev.session_id
                );
                let bytes = msg.len() as i64;
                out.push(NormalizedSessionEvent {
                    id: format!(
                        "{peer_id}:boundary:{}:{}",
                        short_session_tag(&row.event.session_id),
                        row.rowid
                    ),
                    peer: peer_id.to_string(),
                    session_id: prev.session_id.clone(),
                    agent: prev.agent.clone(),
                    ts: prev.ts.clone(),
                    role: "system".into(),
                    kind: "notice".into(),
                    text: msg,
                    model: None,
                    tool: None,
                    truncated: false,
                    bytes,
                    older_history_truncated: false,
                });
            }
        }
        out.push(row.event.clone());
    }
    out
}

fn lookup_event_pos(conn: &Connection, peer_id: &str, event_id: &str) -> Result<Option<(i64, i64)>> {
    conn.query_row(
        "SELECT ts_ms, rowid FROM session_events WHERE peer_id = ?1 AND event_id = ?2",
        params![peer_id, event_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .map_err(Into::into)
}

/// Query a page of normalized session events for `peer_id` (newest first, §7.2).
/// Returns `INVALID_CURSOR:` error (HTTP 400) if `before` or `around` cursor does not exist (`I6`).
pub fn query_session_page(
    conn: &Connection,
    peer_id: &str,
    before: Option<&str>,
    around: Option<&str>,
    limit: usize,
    agent: Option<&str>,
) -> Result<SessionPageResponse> {
    let lim = limit.clamp(1, 200) as i64;
    let agent_filter: Option<&str> = match agent.map(str::trim).filter(|s| !s.is_empty()) {
        Some("all") => None,
        Some(a) => Some(a),
        None => Some("main"),
    };

    let head: Option<String> = if let Some(a) = agent_filter {
        conn.query_row(
            "SELECT event_id FROM session_events WHERE peer_id = ?1 AND agent = ?2
             ORDER BY ts_ms DESC, rowid DESC LIMIT 1",
            params![peer_id, a],
            |r| r.get(0),
        )
        .optional()?
    } else {
        conn.query_row(
            "SELECT event_id FROM session_events WHERE peer_id = ?1
             ORDER BY ts_ms DESC, rowid DESC LIMIT 1",
            params![peer_id],
            |r| r.get(0),
        )
        .optional()?
    };

    let sessions = list_peer_sessions_meta(conn, peer_id, agent_filter)?;

    if let Some(around_id) = around.map(str::trim).filter(|s| !s.is_empty()) {
        let Some((target_ts, target_rowid)) = lookup_event_pos(conn, peer_id, around_id)? else {
            bail!("{INVALID_CURSOR_PREFIX}unknown around cursor '{around_id}' for peer '{peer_id}'");
        };
        let half_newer = (lim / 2).max(1);
        let half_older = (lim - 1 - half_newer).max(1);

        let newer_sql = if agent_filter.is_some() {
            "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
             FROM session_events
             WHERE peer_id = ?1 AND agent = ?2 AND (ts_ms > ?3 OR (ts_ms = ?3 AND rowid > ?4))
             ORDER BY ts_ms ASC, rowid ASC LIMIT ?5"
        } else {
            "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
             FROM session_events
             WHERE peer_id = ?1 AND (ts_ms > ?2 OR (ts_ms = ?2 AND rowid > ?3))
             ORDER BY ts_ms ASC, rowid ASC LIMIT ?4"
        };
        let mut newer_rows: Vec<StoredEventRow> = Vec::new();
        {
            let mut stmt = conn.prepare(newer_sql)?;
            if let Some(a) = agent_filter {
                for r in stmt.query_map(
                    params![peer_id, a, target_ts, target_rowid, half_newer + 1],
                    row_to_stored_event,
                )? {
                    newer_rows.push(r?);
                }
            } else {
                for r in stmt.query_map(
                    params![peer_id, target_ts, target_rowid, half_newer + 1],
                    row_to_stored_event,
                )? {
                    newer_rows.push(r?);
                }
            }
        }
        let has_newer = newer_rows.len() as i64 > half_newer;
        newer_rows.truncate(half_newer as usize);
        newer_rows.reverse();

        let target_row: StoredEventRow = conn.query_row(
            "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
             FROM session_events WHERE rowid = ?1",
            params![target_rowid],
            row_to_stored_event,
        )?;

        let older_sql = if agent_filter.is_some() {
            "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
             FROM session_events
             WHERE peer_id = ?1 AND agent = ?2 AND (ts_ms < ?3 OR (ts_ms = ?3 AND rowid < ?4))
             ORDER BY ts_ms DESC, rowid DESC LIMIT ?5"
        } else {
            "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
             FROM session_events
             WHERE peer_id = ?1 AND (ts_ms < ?2 OR (ts_ms = ?2 AND rowid < ?3))
             ORDER BY ts_ms DESC, rowid DESC LIMIT ?4"
        };
        let mut older_rows: Vec<StoredEventRow> = Vec::new();
        {
            let mut stmt = conn.prepare(older_sql)?;
            if let Some(a) = agent_filter {
                for r in stmt.query_map(
                    params![peer_id, a, target_ts, target_rowid, half_older + 1],
                    row_to_stored_event,
                )? {
                    older_rows.push(r?);
                }
            } else {
                for r in stmt.query_map(
                    params![peer_id, target_ts, target_rowid, half_older + 1],
                    row_to_stored_event,
                )? {
                    older_rows.push(r?);
                }
            }
        }
        let has_more = older_rows.len() as i64 > half_older;
        older_rows.truncate(half_older as usize);

        let mut combined = Vec::with_capacity(newer_rows.len() + 1 + older_rows.len());
        combined.extend(newer_rows);
        combined.push(target_row);
        combined.extend(older_rows);

        let next_after = if has_newer {
            combined.first().map(|r| r.event.id.clone())
        } else {
            None
        };
        let next_before = if has_more {
            combined.last().map(|r| r.event.id.clone())
        } else {
            None
        };
        let session_id = combined
            .first()
            .map(|r| r.event.session_id.clone())
            .or_else(|| sessions.first().map(|s| s.session_id.clone()));
        let events = inject_session_boundary_notices(peer_id, &combined);
        let older_history_truncated = has_tail_seeded_file(conn, peer_id, agent_filter);

        return Ok(SessionPageResponse {
            peer: peer_id.to_string(),
            session_id,
            events,
            next_before,
            next_after,
            head,
            has_more,
            older_history_truncated,
            sessions,
        });
    }

    // Standard head or `before=<cursor>` page (newest first) — I6: unknown cursor -> 400!
    let cursor_pos = if let Some(b_id) = before.map(str::trim).filter(|s| !s.is_empty()) {
        match lookup_event_pos(conn, peer_id, b_id)? {
            Some(pos) => Some(pos),
            None => bail!("{INVALID_CURSOR_PREFIX}unknown before cursor '{b_id}' for peer '{peer_id}'"),
        }
    } else {
        None
    };

    let fetch_lim = lim + 1;
    let mut rows: Vec<StoredEventRow> = Vec::new();
    match (agent_filter, cursor_pos) {
        (Some(a), Some((c_ts, c_rowid))) => {
            let mut stmt = conn.prepare(
                "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
                 FROM session_events
                 WHERE peer_id = ?1 AND agent = ?2 AND (ts_ms < ?3 OR (ts_ms = ?3 AND rowid < ?4))
                 ORDER BY ts_ms DESC, rowid DESC LIMIT ?5",
            )?;
            for r in stmt.query_map(params![peer_id, a, c_ts, c_rowid, fetch_lim], row_to_stored_event)? {
                rows.push(r?);
            }
        }
        (None, Some((c_ts, c_rowid))) => {
            let mut stmt = conn.prepare(
                "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
                 FROM session_events
                 WHERE peer_id = ?1 AND (ts_ms < ?2 OR (ts_ms = ?2 AND rowid < ?3))
                 ORDER BY ts_ms DESC, rowid DESC LIMIT ?4",
            )?;
            for r in stmt.query_map(params![peer_id, c_ts, c_rowid, fetch_lim], row_to_stored_event)? {
                rows.push(r?);
            }
        }
        (Some(a), None) => {
            let mut stmt = conn.prepare(
                "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
                 FROM session_events
                 WHERE peer_id = ?1 AND agent = ?2
                 ORDER BY ts_ms DESC, rowid DESC LIMIT ?3",
            )?;
            for r in stmt.query_map(params![peer_id, a, fetch_lim], row_to_stored_event)? {
                rows.push(r?);
            }
        }
        (None, None) => {
            let mut stmt = conn.prepare(
                "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
                 FROM session_events
                 WHERE peer_id = ?1
                 ORDER BY ts_ms DESC, rowid DESC LIMIT ?2",
            )?;
            for r in stmt.query_map(params![peer_id, fetch_lim], row_to_stored_event)? {
                rows.push(r?);
            }
        }
    }

    let has_more = rows.len() as i64 > lim;
    rows.truncate(lim as usize);
    let next_before = if has_more {
        rows.last().map(|r| r.event.id.clone())
    } else {
        None
    };
    let session_id = rows
        .first()
        .map(|r| r.event.session_id.clone())
        .or_else(|| sessions.first().map(|s| s.session_id.clone()));
    let events = inject_session_boundary_notices(peer_id, &rows);
    let older_history_truncated = has_tail_seeded_file(conn, peer_id, agent_filter);

    Ok(SessionPageResponse {
        peer: peer_id.to_string(),
        session_id,
        events,
        next_before,
        next_after: None,
        head,
        has_more,
        older_history_truncated,
        sessions,
    })
}

/// Return a single normalized event with uncut redacted `text` (capped at 256 KB, §7.3).
pub fn get_session_event_full(
    conn: &Connection,
    peer_id: &str,
    event_id: &str,
) -> Result<Option<NormalizedSessionEvent>> {
    let row: Option<StoredEventRow> = conn
        .query_row(
            "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
             FROM session_events WHERE peer_id = ?1 AND event_id = ?2",
            params![peer_id, event_id],
            row_to_stored_event,
        )
        .optional()?;
    Ok(row.map(|mut r| {
        r.event.text = r.full_text;
        r.event.truncated = r.event.bytes as usize > MAX_FULL_EVENT_BYTES;
        r.event
    }))
}

/// Resolve initial SSE tail cursor strictly on monotonic `rowid` (`I4`) so late-indexed events
/// with older timestamps are never skipped!
pub fn resolve_stream_start_rowid(
    conn: &Connection,
    peer_id: &str,
    after: Option<&str>,
) -> Result<i64> {
    if let Some(aid) = after.map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((_, rowid)) = lookup_event_pos(conn, peer_id, aid)? {
            return Ok(rowid);
        }
        bail!("{INVALID_CURSOR_PREFIX}unknown after cursor '{aid}' for peer '{peer_id}'");
    }
    let head_rowid: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(rowid), 0) FROM session_events WHERE peer_id = ?1 AND agent = 'main'",
            params![peer_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    Ok(head_rowid)
}

/// Query events with `rowid > last_rowid` in strictly ascending `rowid` order (`I4`).
pub fn query_events_after_rowid(
    conn: &Connection,
    peer_id: &str,
    last_rowid: i64,
    limit: usize,
) -> Result<Vec<(i64, NormalizedSessionEvent)>> {
    let mut stmt = conn.prepare(
        "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, full_text
         FROM session_events
         WHERE peer_id = ?1 AND agent = 'main' AND rowid > ?2
         ORDER BY rowid ASC
         LIMIT ?3",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map(
        params![peer_id, last_rowid, limit.clamp(1, 200) as i64],
        row_to_stored_event,
    )? {
        let row = r?;
        out.push((row.rowid, row.event));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Bounded FTS5 + Substring + Optional Regex Search with <<>> Snippets (`I3`, `I6`)
// ---------------------------------------------------------------------------

fn build_snippet_and_count(
    full_text: &str,
    query: &str,
    regex_opt: Option<&Regex>,
) -> (String, usize) {
    let mut matches: Vec<(usize, usize)> = Vec::new();
    if let Some(re) = regex_opt {
        for m in re.find_iter(full_text) {
            if m.end() > m.start() {
                matches.push((m.start(), m.end()));
            }
            if matches.len() >= 1000 {
                break;
            }
        }
    } else {
        let hay_lower = full_text.to_ascii_lowercase();
        let needle_lower = query.to_ascii_lowercase();
        if !needle_lower.is_empty() {
            let mut pos = 0usize;
            while let Some(rel) = hay_lower[pos..].find(&needle_lower) {
                let start = pos + rel;
                let end = start + needle_lower.len();
                if full_text.is_char_boundary(start) && full_text.is_char_boundary(end) {
                    matches.push((start, end));
                }
                pos = end;
                if matches.len() >= 1000 {
                    break;
                }
            }
        }
    }

    let count = matches.len();
    if matches.is_empty() {
        let (preview, cut) = truncate_chars(full_text, 160);
        let clean = preview.replace('\n', " ");
        return (if cut { format!("{clean}…") } else { clean }, 0);
    }

    let (first_start, first_end) = matches[0];
    let mut win_start = first_start.saturating_sub(65);
    while win_start > 0 && !full_text.is_char_boundary(win_start) {
        win_start -= 1;
    }
    let mut win_end = (first_end + 95).min(full_text.len());
    while win_end < full_text.len() && !full_text.is_char_boundary(win_end) {
        win_end += 1;
    }

    let mut snippet = String::new();
    if win_start > 0 {
        snippet.push('…');
    }
    let mut cursor = win_start;
    for &(ms, me) in &matches {
        if me <= win_start {
            continue;
        }
        if ms >= win_end {
            break;
        }
        let s = ms.max(cursor).min(win_end);
        let e = me.min(win_end);
        if s > cursor {
            snippet.push_str(&full_text[cursor..s]);
        }
        if e > s {
            snippet.push_str("<<");
            snippet.push_str(&full_text[s..e]);
            snippet.push_str(">>");
            cursor = e;
        }
    }
    if cursor < win_end {
        snippet.push_str(&full_text[cursor..win_end]);
    }
    if win_end < full_text.len() {
        snippet.push('…');
    }

    let clean = snippet
        .replace('\r', " ")
        .replace('\n', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    (clean, count)
}

fn escape_fts5_phrase(q: &str) -> String {
    format!("\"{}\"", q.replace('"', "\"\""))
}

pub fn search_sessions(
    conn: &Connection,
    q: &str,
    peer: Option<&str>,
    before: Option<&str>,
    limit: usize,
    kinds: Option<&[String]>,
    use_regex: bool,
) -> Result<SearchResponse> {
    let query_trimmed = q.trim();
    if query_trimmed.is_empty() {
        bail!("search query 'q' cannot be empty");
    }

    let lim = limit.clamp(1, 100);
    let peer_filter = peer
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "all");

    let allowed_kinds: Vec<String> = match kinds {
        Some(ks) if !ks.is_empty() => ks.to_vec(),
        _ => vec![
            "text".into(),
            "tool_call".into(),
            "tool_result".into(),
            "notice".into(),
        ],
    };

    let compiled_re: Option<Regex> = if use_regex {
        let re = RegexBuilder::new(query_trimmed)
            .case_insensitive(true)
            .size_limit(2 * 1024 * 1024)
            .build()
            .map_err(|e| anyhow::anyhow!("invalid regex pattern: {e}"))?;
        Some(re)
    } else {
        None
    };

    // I6: Reject unknown `before` cursor with 400
    let cursor_pos: Option<(i64, i64)> = if let Some(b_id) =
        before.map(str::trim).filter(|s| !s.is_empty())
    {
        let found: Option<(i64, i64)> = conn
            .query_row(
                "SELECT ts_ms, rowid FROM session_events WHERE event_id = ?1",
                params![b_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match found {
            Some(pos) => Some(pos),
            None => bail!("{INVALID_CURSOR_PREFIX}unknown before cursor '{b_id}'"),
        }
    } else {
        None
    };

    let indexed_through: Option<String> = conn
        .query_row(
            "SELECT MAX(updated_at) FROM session_file_offsets",
            [],
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten()
        .or_else(|| {
            conn.query_row("SELECT MAX(ts) FROM session_events", [], |r| {
                r.get::<_, Option<String>>(0)
            })
            .ok()
            .flatten()
        });

    let kind_placeholders: String = (0..allowed_kinds.len())
        .map(|_| "?")
        .collect::<Vec<_>>()
        .join(", ");

    let search_start = Instant::now();
    let time_budget = Duration::from_millis(SEARCH_TIME_BUDGET_MS);
    let mut matched_rows: Vec<(NormalizedSessionEvent, String)> = Vec::new();
    let mut total_estimate: i64 = 0;

    if let Some(ref re) = compiled_re {
        // I3: Bounded regex scan over newest 2,000 events scanning display `text` (NOT 256 KB blobs!)
        // with a hard 250ms wall-clock budget.
        let mut sql = format!(
            "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, text
             FROM session_events
             WHERE kind IN ({kind_placeholders})"
        );
        let mut vals: Vec<rusqlite::types::Value> = allowed_kinds
            .iter()
            .map(|k| rusqlite::types::Value::Text(k.clone()))
            .collect();
        if let Some(pf) = peer_filter {
            sql.push_str(" AND peer_id = ?");
            vals.push(rusqlite::types::Value::Text(pf.to_string()));
        }
        if let Some((c_ts, c_rowid)) = cursor_pos {
            sql.push_str(" AND (ts_ms < ? OR (ts_ms = ? AND rowid < ?))");
            vals.push(rusqlite::types::Value::Integer(c_ts));
            vals.push(rusqlite::types::Value::Integer(c_ts));
            vals.push(rusqlite::types::Value::Integer(c_rowid));
        }
        sql.push_str(&format!(
            " ORDER BY ts_ms DESC, rowid DESC LIMIT {SEARCH_FALLBACK_SCAN_LIMIT}"
        ));

        let mut stmt = conn.prepare(&sql)?;
        for r in stmt.query_map(
            rusqlite::params_from_iter(vals.iter()),
            row_to_stored_event,
        )? {
            if search_start.elapsed() >= time_budget {
                break;
            }
            let row = r?;
            if re.is_match(&row.event.text) {
                total_estimate += 1;
                if matched_rows.len() <= lim {
                    let t = row.event.text.clone();
                    matched_rows.push((row.event, t));
                }
            }
        }
    } else {
        // 1. Primary path: SQLite FTS5 match (fast indexed query) + exact substring verification
        let fts_query = escape_fts5_phrase(query_trimmed);
        let needle_lower = query_trimmed.to_ascii_lowercase();
        let mut fts_sql = format!(
            "SELECT e.rowid, e.event_id, e.peer_id, e.session_id, e.agent, e.ts, e.ts_ms, e.role, e.kind, e.text, e.model, e.tool_json, e.truncated, e.bytes, e.full_text
             FROM session_events_fts f
             JOIN session_events e ON e.rowid = f.rowid
             WHERE session_events_fts MATCH ? AND e.kind IN ({kind_placeholders})"
        );
        let mut fts_vals: Vec<rusqlite::types::Value> = Vec::new();
        fts_vals.push(rusqlite::types::Value::Text(fts_query.clone()));
        for k in &allowed_kinds {
            fts_vals.push(rusqlite::types::Value::Text(k.clone()));
        }
        if let Some(pf) = peer_filter {
            fts_sql.push_str(" AND e.peer_id = ?");
            fts_vals.push(rusqlite::types::Value::Text(pf.to_string()));
        }
        if let Some((c_ts, c_rowid)) = cursor_pos {
            fts_sql.push_str(" AND (e.ts_ms < ? OR (e.ts_ms = ? AND e.rowid < ?))");
            fts_vals.push(rusqlite::types::Value::Integer(c_ts));
            fts_vals.push(rusqlite::types::Value::Integer(c_ts));
            fts_vals.push(rusqlite::types::Value::Integer(c_rowid));
        }
        fts_sql.push_str(" ORDER BY e.ts_ms DESC, e.rowid DESC LIMIT ?");
        fts_vals.push(rusqlite::types::Value::Integer(((lim + 1) * 4).max(120) as i64));

        let mut fts_ok = false;
        if let Ok(mut stmt) = conn.prepare(&fts_sql) {
            if let Ok(rows_iter) = stmt.query_map(
                rusqlite::params_from_iter(fts_vals.iter()),
                row_to_stored_event,
            ) {
                for r in rows_iter.flatten() {
                    if search_start.elapsed() >= time_budget {
                        break;
                    }
                    if r.full_text.to_ascii_lowercase().contains(&needle_lower) {
                        matched_rows.push((r.event, r.full_text));
                        if matched_rows.len() > lim {
                            break;
                        }
                    }
                }
                fts_ok = !matched_rows.is_empty();
            }
        }

        if fts_ok {
            let mut cnt_sql = format!(
                "SELECT COUNT(*) FROM session_events_fts f
                 JOIN session_events e ON e.rowid = f.rowid
                 WHERE session_events_fts MATCH ? AND e.kind IN ({kind_placeholders})"
            );
            let mut cnt_vals: Vec<rusqlite::types::Value> = Vec::new();
            cnt_vals.push(rusqlite::types::Value::Text(fts_query));
            for k in &allowed_kinds {
                cnt_vals.push(rusqlite::types::Value::Text(k.clone()));
            }
            if let Some(pf) = peer_filter {
                cnt_sql.push_str(" AND e.peer_id = ?");
                cnt_vals.push(rusqlite::types::Value::Text(pf.to_string()));
            }
            total_estimate = conn
                .query_row(&cnt_sql, rusqlite::params_from_iter(cnt_vals.iter()), |r| {
                    r.get(0)
                })
                .unwrap_or(matched_rows.len() as i64);
        } else if search_start.elapsed() < time_budget {
            // 2. I3: Strictly bounded substring fallback over newest 2,000 events scanning `text`
            // (never a double full-table LOWER(full_text) LIKE scan!) with 250ms budget.
            let mut scan_sql = format!(
                "SELECT rowid, event_id, peer_id, session_id, agent, ts, ts_ms, role, kind, text, model, tool_json, truncated, bytes, text
                 FROM session_events
                 WHERE kind IN ({kind_placeholders})"
            );
            let mut scan_vals: Vec<rusqlite::types::Value> = allowed_kinds
                .iter()
                .map(|k| rusqlite::types::Value::Text(k.clone()))
                .collect();
            if let Some(pf) = peer_filter {
                scan_sql.push_str(" AND peer_id = ?");
                scan_vals.push(rusqlite::types::Value::Text(pf.to_string()));
            }
            if let Some((c_ts, c_rowid)) = cursor_pos {
                scan_sql.push_str(" AND (ts_ms < ? OR (ts_ms = ? AND rowid < ?))");
                scan_vals.push(rusqlite::types::Value::Integer(c_ts));
                scan_vals.push(rusqlite::types::Value::Integer(c_ts));
                scan_vals.push(rusqlite::types::Value::Integer(c_rowid));
            }
            scan_sql.push_str(&format!(
                " ORDER BY ts_ms DESC, rowid DESC LIMIT {SEARCH_FALLBACK_SCAN_LIMIT}"
            ));

            let mut stmt = conn.prepare(&scan_sql)?;
            for r in stmt.query_map(
                rusqlite::params_from_iter(scan_vals.iter()),
                row_to_stored_event,
            )? {
                if search_start.elapsed() >= time_budget {
                    break;
                }
                let row = r?;
                if row.event.text.to_ascii_lowercase().contains(&needle_lower) {
                    total_estimate += 1;
                    if matched_rows.len() <= lim {
                        let t = row.event.text.clone();
                        matched_rows.push((row.event, t));
                    }
                }
            }
        }
    }

    let has_more = matched_rows.len() > lim;
    matched_rows.truncate(lim);
    let next_before = if has_more {
        matched_rows.last().map(|(e, _)| e.id.clone())
    } else {
        None
    };

    let hits: Vec<SearchHit> = matched_rows
        .into_iter()
        .map(|(ev, haystack)| {
            let (snippet, match_count) =
                build_snippet_and_count(&haystack, query_trimmed, compiled_re.as_ref());
            SearchHit {
                event: ev,
                snippet,
                match_count: match_count.max(1),
            }
        })
        .collect();

    Ok(SearchResponse {
        q: query_trimmed.to_string(),
        hits,
        next_before,
        has_more,
        total_estimate,
        indexed_through,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redact_secrets_covers_all_b2_patterns() {
        // Build synthetic fixtures via runtime concatenation so static secret scanners never false-positive.
        let hf1 = ["h", "f_AbCdEfGhIjKlMnOpQrStUvWxYz"].concat();
        let hf2 = ["h", "f_ZyXwVuTsRqPoNmLkJiHg"].concat();
        let aws1 = ["AK", "IAIOSFODNN7EXAMPLE"].concat();
        let aws2 = ["AK", "IA1234567890ABCDEF"].concat();
        let aws_sec = ["wJalrXUtnFEMI/", "K7MDENG/bPxRfiCYEXAMPLEKEY"].concat();
        let slack_tok = ["xox", "b-1234567890-abcdef1234567890"].concat();
        let google_tok = ["AI", "zaSyDaGmWKa4JsXZ-HjGw7ISLn_3namBGqeQe"].concat();
        let sk_tok = ["sk-", "proj-AbCdEf1234567890XYZ987654"].concat();
        let ghp_tok = ["gh", "p_0123456789abcdefghijKLMNOPQRST"].concat();
        let ghpat_tok = ["github_", "pat_11AABBCCDD0123456789_xyz987654321"].concat();
        let pem_hdr = ["-----BEGIN ", "EC PRIVATE KEY-----"].concat();

        let raw = format!(
            concat!(
                "hf bare: {hf1} and --token {hf2}\n",
                "aws: {aws1} and AWS_ACCESS_KEY_ID={aws2} and AWS_SECRET_ACCESS_KEY={aws_sec}\n",
                "json: {{\"password\": \"mySecretPass!\", \"api_key\": \"k_live_987654\", \"token\": \"tok_xyz_123\"}}\n",
                "yaml: password: yaml_secret_value\n",
                "jwt: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c\n",
                "slack: {slack_tok} and google: {google_tok}\n",
                "url: postgres://dbuser:SuperSecretDBPw@db.internal:5432/prod and https://alice:ghpass99@git.example.com/repo\n",
                "curl: curl -u admin:CurlPass123 https://api.example.com --api-key CliKey999\n",
                "short env: GH_TOKEN=abc12\n",
                "hex40: deadbeef0123456789abcdef0123456789abcdef\n",
                "git commit 7ec4cae8496812ad6427352e566d0055afd405b2\n",
                "short b64: aB3dE5fG7hI9jK1lM3nO5pQ7rS9tU1vW3xY5z+/==\n",
                "sk: {sk_tok} and {ghp_tok}\n",
                "{ghpat_tok}\n",
                "Authorization: Bearer tok_bearer_secret_999\n",
                "X-Operator-Token: deadbeefcafe001122334455\n",
                "literal: my-custom-secret-file-value-777\n",
                "Normal text: placement-inputs landed on dev.\n",
                "{pem_hdr}\nMHcCAQEEIPartialTruncatedKeyWithoutEndLine1234567890"
            ),
            hf1 = hf1,
            hf2 = hf2,
            aws1 = aws1,
            aws2 = aws2,
            aws_sec = aws_sec,
            slack_tok = slack_tok,
            google_tok = google_tok,
            sk_tok = sk_tok,
            ghp_tok = ghp_tok,
            ghpat_tok = ghpat_tok,
            pem_hdr = pem_hdr,
        );
        let red = redact_secrets_with_literals(
            &raw,
            &[
                "deadbeefcafe001122334455".into(),
                "my-custom-secret-file-value-777".into(),
            ],
        );
        for leaked in [
            &hf1[..12],
            &hf2[..12],
            &aws1,
            &aws2,
            &aws_sec[..13],
            "mySecretPass!",
            "k_live_987654",
            "tok_xyz_123",
            "yaml_secret_value",
            "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
            &slack_tok[..15],
            &google_tok[..18],
            "SuperSecretDBPw",
            "ghpass99",
            "CurlPass123",
            "CliKey999",
            "abc12",
            "deadbeef0123456789abcdef0123456789abcdef",
            "aB3dE5fG7hI9jK1lM3nO5pQ7rS9tU1vW3xY5z",
            &sk_tok[..14],
            &ghp_tok[..10],
            &ghpat_tok[..17],
            "tok_bearer_secret_999",
            "deadbeefcafe001122334455",
            "my-custom-secret-file-value-777",
            "MHcCAQEEIPartialTruncatedKeyWithoutEndLine",
        ] {
            assert!(!red.contains(leaked), "SECRET LEAKED: '{leaked}' in:\n{red}");
        }
        assert!(red.contains("placement-inputs landed on dev."));
        assert!(
            red.contains("commit 7ec4cae8496812ad6427352e566d0055afd405b2"),
            "explicit git commit SHA should stay readable"
        );
    }

    #[test]
    fn test_redact_secrets_covers_r2_i1_extra_patterns_and_git_sha_exemption() {
        let gl_tok = ["glp", "at-AbCdEf1234567890_xyz"].concat();
        let npm_tok = ["np", "m_AbCdEfGhIjKlMnOpQrStUvWx123456"].concat();
        let st_sk = ["sk_", "live_51AbCdEfGhIjKlMnOpQrSt"].concat();
        let st_rk = ["rk_", "test_9876543210AbCdEf"].concat();
        let st_pk = ["pk_", "live_ZzYyXxWwVvUuTtSs"].concat();
        let openssh_body = ["b3BlbnNzaC1rZXkt", "djEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZWQyNTUxOQ"].concat();

        let raw = format!(
            concat!(
                "gitlab: {gl_tok}\n",
                "npm: {npm_tok}\n",
                "stripe: {st_sk} and {st_rk} and {st_pk}\n",
                "azure sas: https://acct.blob.core.windows.net/c/b?sv=2022-11-02&sig=AbCdEf0123456789%2B%2F%3Dxyz\n",
                "cookie hdr: Cookie: peerswarm_session=secretcookieval999; theme=dark\n",
                "apim: Ocp-Apim-Subscription-Key: 11223344556677889900aabbccddeeff\n",
                "hdr: X-Api-Key: fedcba9876543210fedcba9876543210\n",
                "b64 no punct in secret ctx: my secret AbCdEfGh1234567890IjKlMnOpQrStUv\n",
                "bare openssh: {openssh_body}\n",
                // Nit #1: legitimate git SHAs & sha256 digests stay searchable
                "git show 663e23543ab92d6a3fc1a9856e2926f01092b203\n",
                "work/agy/dashboard-server@663e23543ab92d6a3fc1a9856e2926f01092b203\n",
                "sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\n",
                "{{\"head_sha\": \"7ec4cae8496812ad6427352e566d0055afd405b2\", \"sha256\": \"a1b2c3d4e5f60718293a4b5c6d7e8f90123456789abcdef0123456789abcdef0\"}}\n",
                "range 0338c73000000000000000000000000000000001..663e23543ab92d6a3fc1a9856e2926f01092b203\n"
            ),
            gl_tok = gl_tok,
            npm_tok = npm_tok,
            st_sk = st_sk,
            st_rk = st_rk,
            st_pk = st_pk,
            openssh_body = openssh_body,
        );
        let red = redact_secrets_with_literals(&raw, &[]);
        for leaked in [
            gl_tok.as_str(),
            npm_tok.as_str(),
            st_sk.as_str(),
            st_rk.as_str(),
            st_pk.as_str(),
            "AbCdEf0123456789%2B%2F%3Dxyz",
            "secretcookieval999",
            "11223344556677889900aabbccddeeff",
            "fedcba9876543210fedcba9876543210",
            "AbCdEfGh1234567890IjKlMnOpQrStUv",
            &openssh_body[..19],
        ] {
            assert!(!red.contains(leaked), "I1 SECRET LEAKED: '{leaked}' in:\n{red}");
        }
        // Git SHAs and sha256 digests MUST remain intact for search
        for kept in [
            "git show 663e23543ab92d6a3fc1a9856e2926f01092b203",
            "dashboard-server@663e23543ab92d6a3fc1a9856e2926f01092b203",
            "sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "\"head_sha\": \"7ec4cae8496812ad6427352e566d0055afd405b2\"",
            "\"sha256\": \"a1b2c3d4e5f60718293a4b5c6d7e8f90123456789abcdef0123456789abcdef0\"",
            "0338c73000000000000000000000000000000001..663e23543ab92d6a3fc1a9856e2926f01092b203",
        ] {
            assert!(red.contains(kept), "Nit #1 git/sha256 mangled: missing '{kept}' in:\n{red}");
        }
    }

    #[test]
    fn test_snippet_highlighting_markers() {
        let text = "Publishing placement-inputs to kakapo before the placement-inputs duel re-run.";
        let (snip, cnt) = build_snippet_and_count(text, "placement-inputs", None);
        assert_eq!(cnt, 2);
        assert!(snip.contains("<<placement-inputs>>"), "snippet: {snip}");
        assert!(!snip.contains("<mark>"));
    }

    #[test]
    fn test_index_session_file_migrates_agent_when_reclassified_to_main() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("sessions.db");
        let mut conn = open_sessions_db_at(&db_path).unwrap();
        let tr = tmp.path().join("transcript.jsonl");
        std::fs::write(
            &tr,
            "{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"status\":\"DONE\",\"created_at\":\"2026-12-01T10:00:00Z\",\"content\":\"Hello agy\"}\n",
        )
        .unwrap();

        // First indexed with wrong UUID agent (reproduces stale peers.session_id bug).
        let n1 = index_session_file(&mut conn, "agy", "agy", "0a523128", "0a523128", &tr, None).unwrap();
        assert!(n1 >= 1);
        let main_before: i64 = conn
            .query_row("SELECT COUNT(*) FROM session_events WHERE peer_id='agy' AND agent='main'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(main_before, 0);

        // Re-running with corrected agent="main" (even with 0 new bytes) migrates existing rows.
        let _ = index_session_file(&mut conn, "agy", "agy", "0a523128", "main", &tr, None).unwrap();
        let main_after: i64 = conn
            .query_row("SELECT COUNT(*) FROM session_events WHERE peer_id='agy' AND agent='main'", [], |r| r.get(0))
            .unwrap();
        let old_after: i64 = conn
            .query_row("SELECT COUNT(*) FROM session_events WHERE peer_id='agy' AND agent='0a523128'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(main_after, n1 as i64);
        assert_eq!(old_after, 0);
    }

    #[test]
    fn test_index_grok_sqlite_session_incremental() {
        let tmp = tempfile::tempdir().unwrap();
        let sessions_db = tmp.path().join("sessions.db");
        let mut conn = open_sessions_db_at(&sessions_db).unwrap();

        let sdir = tmp.path().join("grok-session");
        std::fs::create_dir_all(&sdir).unwrap();
        std::fs::write(
            sdir.join("meta.json"),
            r#"{"schemaVersion":1,"sessionId":"abc-123","createdAtMs":1798772658582,"updatedAtMs":1798772664029}"#,
        )
        .unwrap();
        std::fs::write(sdir.join("grok-session-model"), "gemini-helium\n").unwrap();

        let src_path = sdir.join("session.sqlite");
        let src = Connection::open(&src_path).unwrap();
        src.execute_batch(
            "CREATE TABLE cursorDiskKV (key TEXT UNIQUE ON CONFLICT REPLACE, value BLOB);",
        )
        .unwrap();
        // System prompt, <user_info> boilerplate, protobuf blob, real user query, assistant reply + tool call, tool result
        let blobs: Vec<(&str, Vec<u8>)> = vec![
            ("agentKv:blob:1", br#"{"role":"system","content":"You are an AI"}"#.to_vec()),
            ("agentKv:blob:2", br#"{"role":"user","content":"<user_info>\nOS: linux\n</user_info>"}"#.to_vec()),
            ("agentKv:blob:3", vec![0x0a, 0x20, 0xde, 0xad, 0xbe, 0xef]),
            ("agentKv:blob:4", br#"{"role":"user","content":[{"type":"text","text":"<timestamp>Fri Jan 1</timestamp>\n<user_query>\nCheck build status\n</user_query>"}]}"#.to_vec()),
            ("agentKv:blob:5", br#"{"role":"assistant","content":[{"type":"reasoning","text":"Checking status"},{"type":"text","text":"Running cargo check."},{"type":"tool-call","toolCallId":"c1","toolName":"Shell","args":{"command":"cargo check"}}]}"#.to_vec()),
            ("agentKv:blob:6", br#"{"role":"tool","content":[{"type":"tool-result","toolCallId":"c1","toolName":"Shell","result":"Finished ok"}]}"#.to_vec()),
        ];
        for (k, v) in blobs {
            src.execute("INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)", params![k, v])
                .unwrap();
        }

        let n1 = index_session_file(&mut conn, "grok", "grok", "abc-123", "main", &src_path, None).unwrap();
        assert_eq!(n1, 5, "expected user + thinking + assistant + tool_call + tool_result");
        // Re-indexing without new rows inserts 0
        let n2 = index_session_file(&mut conn, "grok", "grok", "abc-123", "main", &src_path, None).unwrap();
        assert_eq!(n2, 0);

        // Append one more assistant reply row -> indexes only the 1 new event
        src.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params!["agentKv:blob:7", br#"{"role":"assistant","content":[{"type":"text","text":"All green!"}]}"#.as_slice()],
        )
        .unwrap();
        let n3 = index_session_file(&mut conn, "grok", "grok", "abc-123", "main", &src_path, None).unwrap();
        assert_eq!(n3, 1);
    }
}
