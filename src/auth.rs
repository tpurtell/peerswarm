use crate::config::{PublicOriginInfo, Workspace};
use crate::db;
use crate::models::now_iso;
use crate::push::{self, OperatorKeys};
use anyhow::{bail, Context, Result};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use p256::ecdsa::signature::Verifier;
use p256::ecdsa::{Signature, VerifyingKey};
use p256::elliptic_curve::sec1::ToEncodedPoint;
use p256::pkcs8::{DecodePublicKey, EncodePublicKey};
use p256::PublicKey;
use rand::rngs::OsRng;
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const HOST_COOKIE_NAME: &str = "__Host-peerswarm_session";
pub const LOCAL_COOKIE_NAME: &str = "peerswarm_session";
pub const HOST_LOGIN_CID_COOKIE: &str = "__Host-peerswarm_login_cid";
pub const LOCAL_LOGIN_CID_COOKIE: &str = "peerswarm_login_cid";
pub const SESSION_MAX_AGE_SECS: i64 = 34_560_000; // 400 days (§8.3)
const LOGIN_CID_MAX_AGE_SECS: i64 = 3600; // 1 hour per-browser challenge-client cookie (Review #56 I2)
const SLIDING_RENEWAL_SECS: i64 = 86_400; // Re-issue Set-Cookie if >1 day old (§8.5)
const LAST_USED_TOUCH_SECS: i64 = 60; // Throttle last_used_at DB updates
const CHALLENGE_TTL_SECS: u64 = 120; // 120s TTL (§8.6)
const MAX_CHALLENGES: usize = 16; // Keep at most 16 outstanding per client (§8.6)
const MAX_LOGIN_CID_QUEUES: usize = 4096; // Global memory ceiling for per-browser login queues (<1 MiB)
const LOGIN_OPTIONS_WINDOW_SECS: u64 = 60;
const LOGIN_OPTIONS_MAX: usize = 20; // 20/min strictly per login_cid cookie (Review #56 I2)
const LOGIN_VERIFY_WINDOW_SECS: u64 = 300;
const LOGIN_VERIFY_MAX_FAILURES: usize = 5; // 5 failures in 5m -> 5m lock (§8.6)
const TOKEN_SESSION_WINDOW_SECS: u64 = 300;
const TOKEN_SESSION_MAX_FAILURES: usize = 10; // 10 wrong tokens in 5m -> 5m lock (§8.7)
const DENIED_EVENT_THROTTLE_SECS: u64 = 60; // Max 1 auth.session.denied / min / reason (§8.8)
const MAX_RATE_BUCKETS: usize = 512; // Cap per-client rate-limit map size (Review #38 I1)
const RATE_BUCKET_STALE_SECS: u64 = 600; // Prune idle unlocked client buckets after 10m

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CookieMode {
    /// Configured HTTPS `public_origin`: `__Host-peerswarm_session` with `Secure`.
    PublicHttps,
    /// `http://127.0.0.1:<port>` or `http://localhost:<port>`: `peerswarm_session` without `Secure`.
    LocalHttp,
    /// Plain HTTP on LAN hostname/IP (widened bind): never issue/accept cookies (`409 insecure_origin`).
    InsecureLan,
}

#[derive(Debug, Clone)]
pub struct RequestOriginContext {
    pub cookie_mode: CookieMode,
    pub host: String,
    pub origin: String,
    pub peer_ip: String,
    pub user_agent: String,
    pub device_label: String,
    pub tailscale_login: Option<String>,
    pub tailscale_name: Option<String>,
}

impl RequestOriginContext {
    /// Strict socket peer-IP key for per-client rate limits and login challenge binding
    /// (`Review #43 I1` + `Review #54 I1`): ignores spoofable `Tailscale-User-Login` headers.
    pub fn peer_rate_key(&self) -> String {
        let ip = self.peer_ip.trim();
        if ip.is_empty() {
            "unknown".to_string()
        } else {
            ip.to_string()
        }
    }
}

#[derive(Debug, Clone)]
pub struct AuthError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
    pub retry_after_secs: Option<u64>,
}

impl AuthError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            retry_after_secs: None,
        }
    }

    pub fn rate_limited(retry_after_secs: u64, message: impl Into<String>) -> Self {
        Self {
            status: 429,
            code: "rate_limited",
            message: message.into(),
            retry_after_secs: Some(retry_after_secs.max(1)),
        }
    }

    pub fn service_unavailable(retry_after_secs: u64, message: impl Into<String>) -> Self {
        Self {
            status: 503,
            code: "challenge_capacity_reached",
            message: message.into(),
            retry_after_secs: Some(retry_after_secs.max(1)),
        }
    }

    pub fn to_json_string(&self) -> String {
        if let Some(secs) = self.retry_after_secs {
            serde_json::json!({
                "error": self.message,
                "code": self.code,
                "retry_after_secs": secs,
            })
            .to_string()
        } else {
            serde_json::json!({
                "error": self.message,
                "code": self.code,
            })
            .to_string()
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionSummaryView {
    pub active: bool,
    pub via: Option<String>,
    pub passkey_id: Option<String>,
    pub label: Option<String>,
    pub since: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperatorSessionRecord {
    pub id: String,
    pub via: String,
    pub passkey_id: Option<String>,
    pub label: String,
    pub created_at: String,
    pub last_used_at: String,
    pub renewed_at: String,
    pub user_agent: String,
    pub device_label: String,
    pub tailscale_login: Option<String>,
    pub tailscale_name: Option<String>,
    pub revoked_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperatorPasskeyRecord {
    pub id: String,
    pub label: String,
    pub credential_id: String,
    pub sign_count: i64,
    pub transports: Vec<String>,
    pub backup_eligible: bool,
    pub backed_up: bool,
    pub created_at: String,
    pub last_used_at: Option<String>,
    pub last_used_from: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CallerAuth {
    pub token_valid: Option<bool>,
    pub session: Option<OperatorSessionRecord>,
    /// SHA-256 hex digest of the validated session cookie (used to drop open SSE streams on revoke, Review #38 I2).
    pub session_token_hash: Option<String>,
    pub renew_set_cookie: Option<String>,
}

impl CallerAuth {
    pub fn is_authorized_for_read(&self) -> bool {
        self.token_valid == Some(true) || self.session.is_some()
    }

    /// Writes (POST/DELETE except open auth endpoints) accept `X-Operator-Token` OR
    /// a valid session cookie paired with `X-PeerSwarm-Session: 1` (§8.4).
    pub fn check_authorized_for_write(&self, has_session_header: bool) -> std::result::Result<(), AuthError> {
        if self.token_valid == Some(true) {
            return Ok(());
        }
        if self.session.is_some() {
            if has_session_header {
                return Ok(());
            }
            return Err(AuthError::new(
                403,
                "session_header_required",
                "missing required X-PeerSwarm-Session: 1 header",
            ));
        }
        Err(AuthError::new(
            401,
            "auth_required",
            "operator authentication required",
        ))
    }

    pub fn actor_summary(&self) -> String {
        if let Some(ref s) = self.session {
            if s.via == "passkey" {
                format!(
                    "passkey {}",
                    s.passkey_id.as_deref().unwrap_or("unknown")
                )
            } else {
                format!("session {}", s.id)
            }
        } else {
            "operator token".to_string()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChallengePurpose {
    Register,
    Login,
}

#[derive(Debug, Clone)]
struct PendingChallenge {
    id: String,
    challenge_b64: String,
    purpose: ChallengePurpose,
    created_at: Instant,
    label: Option<String>,
}

struct ClientRateBucket {
    login_verify_failures: VecDeque<Instant>,
    login_locked_until: Option<Instant>,
    token_session_failures: VecDeque<Instant>,
    token_locked_until: Option<Instant>,
    last_seen: Instant,
}

impl ClientRateBucket {
    fn new(now: Instant) -> Self {
        Self {
            login_verify_failures: VecDeque::new(),
            login_locked_until: None,
            token_session_failures: VecDeque::new(),
            token_locked_until: None,
            last_seen: now,
        }
    }

    fn is_locked(&self, now: Instant) -> bool {
        self.login_locked_until.map(|u| u > now).unwrap_or(false)
            || self.token_locked_until.map(|u| u > now).unwrap_or(false)
    }

    fn is_idle_and_stale(&self, now: Instant) -> bool {
        !self.is_locked(now)
            && now.duration_since(self.last_seen) >= Duration::from_secs(RATE_BUCKET_STALE_SECS)
    }
}

/// Per-browser login challenge & options-rate queue keyed by server-HMAC-signed HttpOnly
/// `login_cid` cookie (`Review #56 I2 + #59 I1`): isolates clients even when every tailnet
/// browser shares `127.0.0.1` behind `tailscale serve`.
#[derive(Default)]
struct LoginCidQueue {
    challenges: VecDeque<PendingChallenge>,
    options_hits: VecDeque<Instant>,
}

impl LoginCidQueue {
    fn prune(&mut self, now: Instant) {
        let ch_ttl = Duration::from_secs(CHALLENGE_TTL_SECS);
        while self
            .challenges
            .front()
            .map(|c| now.duration_since(c.created_at) >= ch_ttl)
            .unwrap_or(false)
        {
            self.challenges.pop_front();
        }
        let opt_win = Duration::from_secs(LOGIN_OPTIONS_WINDOW_SECS);
        while self
            .options_hits
            .front()
            .map(|&t| now.duration_since(t) >= opt_win)
            .unwrap_or(false)
        {
            self.options_hits.pop_front();
        }
    }

    fn is_empty_and_idle(&self) -> bool {
        self.challenges.is_empty() && self.options_hits.is_empty()
    }
}

#[derive(Default)]
struct AuthRuntimeState {
    /// Separate bounded challenge queues for register vs per-browser `login_cid` cookie so open
    /// login traffic (even from shared `127.0.0.1` behind `tailscale serve`) can NEVER evict or
    /// `429` a pending registration or another browser's login challenge (Review #38 N3 + #56 I2 + #59 I1).
    register_challenges: VecDeque<PendingChallenge>,
    login_cid_queues: HashMap<String, LoginCidQueue>,
    /// Per-process 256-bit HMAC key used to sign/verify `login_cid` cookies (Review #59 I1).
    login_cid_hmac_key: Option<[u8; 32]>,
    /// Bounded per-client rate-limit buckets (`Review #43 I1`: locked buckets are NEVER evicted).
    client_rates: HashMap<String, ClientRateBucket>,
    /// Bounded per-operator-session/token upload rate-limit buckets (10 uploads/min, §9.7).
    upload_rates: HashMap<String, VecDeque<Instant>>,
    denied_event_last: HashMap<String, Instant>,
    /// Monotonic counter of queued security push notifications (for diagnostics & deterministic tests).
    security_push_queued: u64,
}

impl AuthRuntimeState {
    fn login_cid_key(&mut self) -> [u8; 32] {
        *self.login_cid_hmac_key.get_or_insert_with(|| {
            let mut key = [0u8; 32];
            OsRng.fill_bytes(&mut key);
            key
        })
    }
    /// Look up or insert a rate-limit bucket without EVER evicting an actively locked bucket
    /// (`Review #43 I1`). If all `MAX_RATE_BUCKETS` entries are actively locked, returns `None`
    /// so sprayed keys cannot evict existing locks.
    fn client_bucket_mut(&mut self, key: &str, now: Instant) -> Option<&mut ClientRateBucket> {
        if self.client_rates.contains_key(key) {
            let b = self.client_rates.get_mut(key).unwrap();
            b.last_seen = now;
            return Some(b);
        }
        if self.client_rates.len() >= 128 {
            self.client_rates.retain(|_, b| !b.is_idle_and_stale(now));
            if self.client_rates.len() >= MAX_RATE_BUCKETS {
                // Evict ONLY the oldest UNLOCKED bucket; never evict an active lock!
                if let Some(oldest_unlocked) = self
                    .client_rates
                    .iter()
                    .filter(|(_, b)| !b.is_locked(now))
                    .min_by_key(|(_, b)| b.last_seen)
                    .map(|(k, _)| k.clone())
                {
                    self.client_rates.remove(&oldest_unlocked);
                } else {
                    return None;
                }
            }
        }
        let b = self
            .client_rates
            .entry(key.to_string())
            .or_insert_with(|| ClientRateBucket::new(now));
        b.last_seen = now;
        Some(b)
    }
}

pub fn security_push_queued_count(ws: &Workspace) -> u64 {
    with_runtime_state(ws, |st| st.security_push_queued)
}

/// Enforce the §9.7 operator attachment upload rate limit (10 uploads/min per operator session/token key).
/// Prunes expired timestamps & empty buckets and never evicts active buckets.
pub fn check_upload_rate_limit(ws: &Workspace, rate_key: &str) -> std::result::Result<(), AuthError> {
    const UPLOAD_WINDOW_SECS: u64 = 60;
    const UPLOAD_MAX_PER_MIN: usize = 10;

    let key = if rate_key.trim().is_empty() {
        "unknown"
    } else {
        rate_key.trim()
    };
    with_runtime_state(ws, |st| {
        let now = Instant::now();
        let win = Duration::from_secs(UPLOAD_WINDOW_SECS);
        if st.upload_rates.len() >= 128 {
            st.upload_rates.retain(|_, q| {
                while q.front().map(|&t| now.duration_since(t) >= win).unwrap_or(false) {
                    q.pop_front();
                }
                !q.is_empty()
            });
        }
        if !st.upload_rates.contains_key(key) && st.upload_rates.len() >= MAX_RATE_BUCKETS {
            return Err(AuthError::service_unavailable(
                5,
                "Too many concurrent upload sessions; try again shortly.",
            ));
        }
        let q = st.upload_rates.entry(key.to_string()).or_default();
        while q.front().map(|&t| now.duration_since(t) >= win).unwrap_or(false) {
            q.pop_front();
        }
        if q.len() >= UPLOAD_MAX_PER_MIN {
            let oldest = q.front().copied().unwrap_or(now);
            let wait = win.saturating_sub(now.duration_since(oldest));
            return Err(AuthError::rate_limited(
                wait.as_secs().max(1),
                "Too many attachment uploads; wait a moment (max 10/min).",
            ));
        }
        q.push_back(now);
        Ok(())
    })
}

fn runtime_states() -> &'static Mutex<HashMap<PathBuf, AuthRuntimeState>> {
    static STATES: OnceLock<Mutex<HashMap<PathBuf, AuthRuntimeState>>> = OnceLock::new();
    STATES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn with_runtime_state<R>(ws: &Workspace, f: impl FnOnce(&mut AuthRuntimeState) -> R) -> R {
    let mut map = runtime_states().lock().unwrap_or_else(|e| e.into_inner());
    let entry = map.entry(ws.db_path.clone()).or_default();
    f(entry)
}

/// Constant-time byte comparison (`N2`, §8.3).
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

pub fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    let out = h.finalize();
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&out);
    arr
}

pub fn sha256_hex(data: &[u8]) -> String {
    sha256_bytes(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn random_hex(bytes_len: usize) -> String {
    let mut buf = vec![0u8; bytes_len];
    OsRng.fill_bytes(&mut buf);
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

fn random_b64url(bytes_len: usize) -> String {
    let mut buf = vec![0u8; bytes_len];
    OsRng.fill_bytes(&mut buf);
    URL_SAFE_NO_PAD.encode(&buf)
}

pub fn format_set_cookie(mode: CookieMode, raw_session_id: &str) -> Option<String> {
    match mode {
        CookieMode::PublicHttps => Some(format!(
            "{HOST_COOKIE_NAME}={raw_session_id}; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age={SESSION_MAX_AGE_SECS}"
        )),
        CookieMode::LocalHttp => Some(format!(
            "{LOCAL_COOKIE_NAME}={raw_session_id}; Path=/; HttpOnly; SameSite=Strict; Max-Age={SESSION_MAX_AGE_SECS}"
        )),
        CookieMode::InsecureLan => None,
    }
}

pub fn format_clear_cookie(mode: CookieMode) -> Option<String> {
    match mode {
        CookieMode::PublicHttps => Some(format!(
            "{HOST_COOKIE_NAME}=; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age=0"
        )),
        CookieMode::LocalHttp => Some(format!(
            "{LOCAL_COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0"
        )),
        CookieMode::InsecureLan => None,
    }
}

pub fn extract_session_cookie<'a>(cookie_hdr: &'a str, mode: CookieMode) -> Option<&'a str> {
    let want = match mode {
        CookieMode::PublicHttps => HOST_COOKIE_NAME,
        CookieMode::LocalHttp => LOCAL_COOKIE_NAME,
        CookieMode::InsecureLan => return None,
    };
    for part in cookie_hdr.split(';') {
        if let Some((k, v)) = part.trim().split_once('=') {
            if k.trim() == want {
                let val = v.trim();
                if !val.is_empty() {
                    return Some(val);
                }
            }
        }
    }
    None
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut key_block = [0u8; BLOCK];
    if key.len() > BLOCK {
        let hashed = sha256_bytes(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(msg);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let outer_hash = outer.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&outer_hash);
    out
}

fn is_valid_login_cid(val: &str) -> bool {
    (16..=64).contains(&val.len())
        && val
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn sign_login_cid(key: &[u8; 32], raw_cid: &str) -> String {
    let mac = hmac_sha256(key, raw_cid.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(&mac[..16]); // 128-bit truncated HMAC-SHA256 (22 chars)
    format!("{raw_cid}.{sig_b64}")
}

fn verify_signed_login_cid<'a>(key: &[u8; 32], cookie_val: &'a str) -> Option<&'a str> {
    let (raw_cid, sig_b64) = cookie_val.split_once('.')?;
    if !is_valid_login_cid(raw_cid) || sig_b64.len() != 22 {
        return None;
    }
    let mac = hmac_sha256(key, raw_cid.as_bytes());
    let expected = URL_SAFE_NO_PAD.encode(&mac[..16]);
    if ct_eq(sig_b64.as_bytes(), expected.as_bytes()) {
        Some(raw_cid)
    } else {
        None
    }
}

pub fn format_login_cid_set_cookie(ws: &Workspace, mode: CookieMode, raw_cid: &str) -> Option<String> {
    let key = with_runtime_state(ws, |st| st.login_cid_key());
    let signed = sign_login_cid(&key, raw_cid);
    match mode {
        CookieMode::PublicHttps => Some(format!(
            "{HOST_LOGIN_CID_COOKIE}={signed}; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age={LOGIN_CID_MAX_AGE_SECS}"
        )),
        CookieMode::LocalHttp => Some(format!(
            "{LOCAL_LOGIN_CID_COOKIE}={signed}; Path=/; HttpOnly; SameSite=Strict; Max-Age={LOGIN_CID_MAX_AGE_SECS}"
        )),
        CookieMode::InsecureLan => None,
    }
}

pub fn extract_login_cid_cookie<'a>(
    ws: &Workspace,
    cookie_hdr: &'a str,
    mode: CookieMode,
) -> Option<&'a str> {
    let want = match mode {
        CookieMode::PublicHttps => HOST_LOGIN_CID_COOKIE,
        CookieMode::LocalHttp => LOCAL_LOGIN_CID_COOKIE,
        CookieMode::InsecureLan => return None,
    };
    let key = with_runtime_state(ws, |st| st.login_cid_key());
    for part in cookie_hdr.split(';') {
        if let Some((k, v)) = part.trim().split_once('=') {
            if k.trim() == want {
                let val = v.trim();
                if let Some(raw_cid) = verify_signed_login_cid(&key, val) {
                    return Some(raw_cid);
                }
            }
        }
    }
    None
}

fn extract_hostname(host_header: &str) -> String {
    let trimmed = host_header.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return rest[..end].to_ascii_lowercase();
        }
    }
    trimmed
        .split_once(':')
        .map(|(h, _)| h)
        .unwrap_or(trimmed)
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

fn normalize_host_port(host_header: &str) -> String {
    host_header
        .trim()
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

fn is_loopback_host(host: &str) -> bool {
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

fn is_local_lan_ipv4(host: &str) -> bool {
    let Ok(ip) = host.parse::<std::net::Ipv4Addr>() else {
        return false;
    };
    let o = ip.octets();
    ip.is_loopback()
        || o[0] == 10
        || (o[0] == 172 && (16..=31).contains(&o[1]))
        || (o[0] == 192 && o[1] == 168)
        || (o[0] == 100 && (64..=127).contains(&o[1]))
}

fn local_hostname_lower() -> String {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}

fn env_allowed_hosts() -> Vec<String> {
    std::env::var("PEERSWARM_ALLOWED_HOSTS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(|s| extract_hostname(s))
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn host_matches_public_origin(host_port: &str, hostname: &str, pub_origin: &PublicOriginInfo) -> bool {
    if host_port == pub_origin.host_port {
        return true;
    }
    // If configured public_origin has no explicit port (default HTTPS :443), accept bare host or :443.
    if !pub_origin.host_port.contains(':')
        && (hostname == pub_origin.rp_id && (host_port == pub_origin.rp_id || host_port == format!("{}:443", pub_origin.rp_id)))
    {
        return true;
    }
    false
}

/// Validate `Host`, `Origin`, and `Sec-Fetch-Site` before routing (§8.4).
#[allow(clippy::too_many_arguments)]
pub fn validate_request_origin(
    ws: &Workspace,
    peer_ip: &str,
    host_hdr: &str,
    origin_hdr: &str,
    sec_fetch_site_hdr: &str,
    forwarded_proto_hdr: &str,
    user_agent_hdr: &str,
    tailscale_login_hdr: &str,
    tailscale_name_hdr: &str,
) -> std::result::Result<RequestOriginContext, AuthError> {
    let device_label = device_label_from_ua(user_agent_hdr);
    let ts_login = Some(tailscale_login_hdr.trim().to_string()).filter(|s| !s.is_empty());
    let ts_name = Some(tailscale_name_hdr.trim().to_string()).filter(|s| !s.is_empty());

    // Rule 3 (§8.4): Sec-Fetch-Site present and neither `same-origin` nor `none`
    let sfs = sec_fetch_site_hdr.trim().to_ascii_lowercase();
    if !sfs.is_empty() && sfs != "same-origin" && sfs != "none" {
        return Err(AuthError::new(
            403,
            "foreign_origin",
            format!("cross-site request forbidden (Sec-Fetch-Site: {sfs})"),
        ));
    }

    let pub_origin = ws.config.dashboard.parsed_public_origin();
    let req_host_port = normalize_host_port(host_hdr);
    let req_hostname = extract_hostname(host_hdr);
    let bind_widened = matches!(
        ws.config.dashboard.bind.trim(),
        "0.0.0.0" | "::" | "[::]" | ""
    );

    // Rule 1 (§8.4): Host must be configured public host, loopback (127.0.0.1 / localhost / [::1]),
    // or (only when bind is widened) local hostname / LAN IP (which enters InsecureLan mode -> 409 on cookie mint).
    let cookie_mode = if req_hostname.is_empty() {
        // HTTP/1.0 without Host (HTTP/1.1 missing Host is already rejected with 400 before this)
        CookieMode::LocalHttp
    } else if let Some(ref po) = pub_origin {
        if host_matches_public_origin(&req_host_port, &req_hostname, po) {
            CookieMode::PublicHttps
        } else if is_loopback_host(&req_hostname) {
            CookieMode::LocalHttp
        } else if env_allowed_hosts().iter().any(|h| h == &req_hostname) {
            if req_hostname.ends_with(".ts.net") || forwarded_proto_hdr.eq_ignore_ascii_case("https") {
                CookieMode::PublicHttps
            } else {
                CookieMode::LocalHttp
            }
        } else if bind_widened
            && (is_local_lan_ipv4(&req_hostname)
                || req_hostname == local_hostname_lower()
                || req_hostname == format!("{}.local", local_hostname_lower()))
        {
            CookieMode::InsecureLan
        } else {
            return Err(AuthError::new(
                403,
                "foreign_origin",
                format!("forbidden Host header '{host_hdr}'"),
            ));
        }
    } else if is_loopback_host(&req_hostname) {
        CookieMode::LocalHttp
    } else if env_allowed_hosts().iter().any(|h| h == &req_hostname) {
        if req_hostname.ends_with(".ts.net") || forwarded_proto_hdr.eq_ignore_ascii_case("https") {
            CookieMode::PublicHttps
        } else {
            CookieMode::LocalHttp
        }
    } else if bind_widened
        && (is_local_lan_ipv4(&req_hostname)
            || req_hostname == local_hostname_lower()
            || req_hostname == format!("{}.local", local_hostname_lower()))
    {
        CookieMode::InsecureLan
    } else {
        return Err(AuthError::new(
            403,
            "foreign_origin",
            format!("forbidden Host header '{host_hdr}'"),
        ));
    };

    // Rule 2 (§8.4): If Origin is present, it must match configured origin or local loopback origin
    // (or exact same-host origin in InsecureLan mode so POST /api/operator/session can return 409 insecure_origin).
    let origin_clean = origin_hdr.trim().trim_end_matches('/').to_string();
    if !origin_clean.is_empty() {
        let lower_origin = origin_clean.to_ascii_lowercase();
        let (is_https_origin, authority) = if let Some(rest) = lower_origin.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = lower_origin.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err(AuthError::new(
                403,
                "foreign_origin",
                "forbidden malformed Origin header",
            ));
        };
        if authority.is_empty()
            || authority.contains('/')
            || authority.contains('@')
            || authority.contains(' ')
        {
            return Err(AuthError::new(
                403,
                "foreign_origin",
                "forbidden malformed Origin header",
            ));
        }
        let origin_host = extract_hostname(authority);

        let origin_ok = match cookie_mode {
            CookieMode::PublicHttps => {
                if let Some(ref po) = pub_origin {
                    lower_origin == po.origin
                        || (is_https_origin && host_matches_public_origin(authority, &origin_host, po))
                } else {
                    is_https_origin && origin_host == req_hostname
                }
            }
            CookieMode::LocalHttp => {
                !is_https_origin
                    && is_loopback_host(&origin_host)
                    && (req_hostname.is_empty()
                        || is_loopback_host(&req_hostname))
            }
            CookieMode::InsecureLan => {
                !is_https_origin && origin_host == req_hostname && authority == req_host_port
            }
        };
        if !origin_ok {
            return Err(AuthError::new(
                403,
                "foreign_origin",
                format!("cross-origin request forbidden (Origin: {origin_clean})"),
            ));
        }
    }

    // Review #43 N6: Only trust Tailscale identity headers from the local loopback proxy hop
    // (`tailscale serve` connects from 127.0.0.1 / ::1 to PublicHttps origin), never from direct LAN peers.
    let from_proxy_hop = matches!(peer_ip.trim(), "127.0.0.1" | "::1" | "::ffff:127.0.0.1")
        && cookie_mode == CookieMode::PublicHttps;
    let trusted_ts_login = if from_proxy_hop { ts_login } else { None };
    let trusted_ts_name = if from_proxy_hop { ts_name } else { None };

    Ok(RequestOriginContext {
        cookie_mode,
        host: req_host_port,
        origin: origin_clean,
        peer_ip: peer_ip.trim().to_string(),
        user_agent: user_agent_hdr.trim().to_string(),
        device_label,
        tailscale_login: trusted_ts_login,
        tailscale_name: trusted_ts_name,
    })
}

pub fn device_label_from_ua(ua: &str) -> String {
    let low = ua.to_ascii_lowercase();
    if low.trim().is_empty() {
        return "Unknown device".to_string();
    }
    let os = if low.contains("iphone") {
        "iPhone"
    } else if low.contains("ipad") {
        "iPad"
    } else if low.contains("android") {
        "Android"
    } else if low.contains("macintosh") || low.contains("mac os x") {
        "Mac"
    } else if low.contains("windows") {
        "Windows"
    } else if low.contains("linux") {
        "Linux"
    } else if low.contains("curl/") {
        return "curl".to_string();
    } else {
        "Browser"
    };
    let browser = if low.contains("edg/") {
        "Edge"
    } else if low.contains("firefox/") {
        "Firefox"
    } else if low.contains("crios/") || low.contains("chrome/") {
        "Chrome"
    } else if low.contains("safari/") {
        "Safari"
    } else {
        ""
    };
    if browser.is_empty() {
        os.to_string()
    } else {
        format!("{os} · {browser}")
    }
}

pub fn sanitize_label(raw: Option<&str>, fallback_ua: &str) -> String {
    let cleaned: String = raw
        .unwrap_or("")
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .chars()
        .take(40)
        .collect();
    if cleaned.is_empty() {
        device_label_from_ua(fallback_ua)
    } else {
        cleaned
    }
}

fn record_event(
    conn: &Connection,
    kind: &str,
    actor: Option<&str>,
    _entity_id: Option<i64>,
    summary: &str,
    details: Option<&serde_json::Value>,
) -> Result<()> {
    db::log_event(conn, kind, actor.unwrap_or("operator"), summary, details)
}

fn audit_details(ctx: Option<&RequestOriginContext>, mut extra: serde_json::Map<String, serde_json::Value>) -> serde_json::Value {
    if let Some(c) = ctx {
        extra.insert("device".into(), serde_json::Value::String(c.device_label.clone()));
        if !c.origin.is_empty() {
            extra.insert("origin".into(), serde_json::Value::String(c.origin.clone()));
        }
        if !c.host.is_empty() {
            extra.insert("host".into(), serde_json::Value::String(c.host.clone()));
        }
        let mut has_ts = false;
        if let Some(ref l) = c.tailscale_login {
            extra.insert("tailscale_login".into(), serde_json::Value::String(l.clone()));
            has_ts = true;
        }
        if let Some(ref n) = c.tailscale_name {
            extra.insert("tailscale_name".into(), serde_json::Value::String(n.clone()));
            has_ts = true;
        }
        if has_ts {
            // Review #54 N1: loopback proxy headers are informational and not cryptographically verified.
            extra.insert("tailscale_identity_verified".into(), serde_json::Value::Bool(false));
        }
    }
    serde_json::Value::Object(extra)
}

/// Emit `auth.session.denied` rate-limited to at most 1 row/minute per reason (§8.8).
pub fn record_denied_event_throttled(
    ws: &Workspace,
    conn: &Connection,
    reason: &str,
    device: &str,
    origin: &str,
    tailscale_login: Option<&str>,
    tailscale_name: Option<&str>,
) {
    let should_emit = with_runtime_state(ws, |st| {
        let now = Instant::now();
        if let Some(&last) = st.denied_event_last.get(reason) {
            if now.duration_since(last) < Duration::from_secs(DENIED_EVENT_THROTTLE_SECS) {
                return false;
            }
        }
        st.denied_event_last.insert(reason.to_string(), now);
        true
    });
    if !should_emit {
        return;
    }
    let mut m = serde_json::Map::new();
    m.insert("reason".into(), serde_json::Value::String(reason.to_string()));
    m.insert("device".into(), serde_json::Value::String(device.to_string()));
    if !origin.is_empty() {
        m.insert("origin".into(), serde_json::Value::String(origin.to_string()));
    }
    let mut has_ts = false;
    if let Some(l) = tailscale_login.filter(|s| !s.is_empty()) {
        m.insert("tailscale_login".into(), serde_json::Value::String(l.to_string()));
        has_ts = true;
    }
    if let Some(n) = tailscale_name.filter(|s| !s.is_empty()) {
        m.insert("tailscale_name".into(), serde_json::Value::String(n.to_string()));
        has_ts = true;
    }
    if has_ts {
        m.insert("tailscale_identity_verified".into(), serde_json::Value::Bool(false));
    }
    let summary = if origin.is_empty() {
        format!("Auth denied ({reason}) from {device}")
    } else {
        format!("Auth denied ({reason}) from {device} ({origin})")
    };
    let _ = record_event(
        conn,
        "auth.session.denied",
        Some("operator"),
        None,
        &summary,
        Some(&serde_json::Value::Object(m)),
    );
}

fn maybe_push_security_alert(ws: &Workspace, conn: &Connection, title: &str, body: &str, tag: &str) {
    let has_subs: bool = conn
        .query_row("SELECT COUNT(*) FROM push_subscriptions", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0)
        > 0;
    if has_subs {
        with_runtime_state(ws, |st| {
            st.security_push_queued = st.security_push_queued.saturating_add(1);
        });
        push::notify_async(
            ws,
            title.to_string(),
            body.to_string(),
            "/?settings=1".to_string(),
            tag.to_string(),
            None,
        );
    }
}

fn mint_session(
    ws: &Workspace,
    conn: &Connection,
    keys: &OperatorKeys,
    ctx: &RequestOriginContext,
    via: &str,
    passkey_id: Option<&str>,
    label: &str,
) -> Result<(OperatorSessionRecord, String)> {
    let raw_cookie = random_b64url(32); // 43 chars base64url no-pad (§8.3)
    let token_hash = sha256_hex(raw_cookie.as_bytes());
    let op_token_hash = sha256_hex(keys.operator_token.as_bytes());
    let id = format!("s_{}", random_hex(4));
    let now = now_iso();

    conn.execute(
        "INSERT INTO operator_sessions (
            id, token_hash, op_token_hash, via, passkey_id, label,
            created_at, last_used_at, renewed_at, user_agent, device_label,
            tailscale_login, tailscale_name, revoked_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, NULL)",
        params![
            id,
            token_hash,
            op_token_hash,
            via,
            passkey_id,
            label,
            now,
            now,
            now,
            ctx.user_agent,
            ctx.device_label,
            ctx.tailscale_login,
            ctx.tailscale_name,
        ],
    )?;

    // Review #38 I4 + Review #43 N5: Push on EVERY token-based session start (regardless of UA/label),
    // omitting raw spoofable Tailscale-User-Login from push body text (audit details_json retains it).
    if via == "token" {
        maybe_push_security_alert(
            ws,
            conn,
            "PeerSwarm: Token sign-in",
            &format!("{} signed in with operator token.", ctx.device_label),
            &format!("peerswarm-auth-token-{}", id),
        );
    }

    let rec = OperatorSessionRecord {
        id,
        via: via.to_string(),
        passkey_id: passkey_id.map(str::to_string),
        label: label.to_string(),
        created_at: now.clone(),
        last_used_at: now.clone(),
        renewed_at: now,
        user_agent: ctx.user_agent.clone(),
        device_label: ctx.device_label.clone(),
        tailscale_login: ctx.tailscale_login.clone(),
        tailscale_name: ctx.tailscale_name.clone(),
        revoked_at: None,
    };
    Ok((rec, raw_cookie))
}

fn load_active_session_by_hash(
    conn: &Connection,
    token_hash: &str,
) -> Result<Option<(OperatorSessionRecord, String, String)>> {
    conn.query_row(
        "SELECT id, token_hash, op_token_hash, via, passkey_id, label,
                created_at, last_used_at, renewed_at, user_agent, device_label,
                tailscale_login, tailscale_name, revoked_at
         FROM operator_sessions
         WHERE token_hash = ?1 AND revoked_at IS NULL",
        params![token_hash],
        |r| {
            Ok((
                OperatorSessionRecord {
                    id: r.get(0)?,
                    via: r.get(3)?,
                    passkey_id: r.get(4)?,
                    label: r.get(5)?,
                    created_at: r.get(6)?,
                    last_used_at: r.get(7)?,
                    renewed_at: r.get(8)?,
                    user_agent: r.get(9)?,
                    device_label: r.get(10)?,
                    tailscale_login: r.get(11)?,
                    tailscale_name: r.get(12)?,
                    revoked_at: r.get(13)?,
                },
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        },
    )
    .optional()
    .map_err(Into::into)
}

/// Fast check for active long-lived SSE streams (`Review #38 I2`): returns true only while the
/// session row remains unrevoked AND still bound to the current operator token hash.
pub fn is_session_hash_active(conn: &Connection, keys: &OperatorKeys, token_hash: &str) -> bool {
    let cur_op_hash = sha256_hex(keys.operator_token.as_bytes());
    let row: Option<String> = conn
        .query_row(
            "SELECT COALESCE(op_token_hash, '') FROM operator_sessions WHERE token_hash = ?1 AND revoked_at IS NULL",
            params![token_hash],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten();
    match row {
        Some(stored_op_hash) => {
            stored_op_hash.is_empty() || ct_eq(stored_op_hash.as_bytes(), cur_op_hash.as_bytes())
        }
        None => false,
    }
}

fn revoke_stale_sessions_for_token(
    conn: &Connection,
    current_op_hash: &str,
    reason: &str,
    ctx: Option<&RequestOriginContext>,
) -> Result<usize> {
    let now = now_iso();
    // Review #38 N2: revoke ONLY sessions bound to an older/missing operator token hash,
    // preserving sessions created after an out-of-band rotation.
    let changed = conn.execute(
        "UPDATE operator_sessions
         SET revoked_at = ?1
         WHERE revoked_at IS NULL
           AND (op_token_hash IS NULL OR op_token_hash = '' OR op_token_hash != ?2)",
        params![now, current_op_hash],
    )?;
    if changed > 0 {
        let mut extra = serde_json::Map::new();
        extra.insert("reason".into(), serde_json::Value::String(reason.to_string()));
        extra.insert("sessions_revoked".into(), serde_json::Value::Number(changed.into()));
        let _ = record_event(
            conn,
            "auth.logout",
            Some("operator"),
            None,
            &format!("Revoked {changed} stale operator session(s) ({reason})"),
            Some(&audit_details(ctx, extra)),
        );
    }
    Ok(changed)
}

/// Inspect credentials (`X-Operator-Token` and/or session cookie), enforcing constant-time checks,
/// operator-token rotation revocation, and sliding >1-day cookie renewal (§8.3, §8.5).
pub fn authenticate_request(
    conn: &Connection,
    keys: &OperatorKeys,
    ctx: &RequestOriginContext,
    operator_token_hdr: &str,
    cookie_hdr: &str,
) -> Result<CallerAuth> {
    let token_valid = if operator_token_hdr.trim().is_empty() {
        None
    } else {
        Some(ct_eq(
            operator_token_hdr.trim().as_bytes(),
            keys.operator_token.as_bytes(),
        ))
    };

    let mut session = None;
    let mut session_token_hash = None;
    let mut renew_set_cookie = None;
    if let Some(raw_cookie) = extract_session_cookie(cookie_hdr, ctx.cookie_mode) {
        let computed_hash = sha256_hex(raw_cookie.as_bytes());
        let cur_op_hash = sha256_hex(keys.operator_token.as_bytes());
        if let Some((mut rec, stored_hash, stored_op_hash)) =
            load_active_session_by_hash(conn, &computed_hash)?
        {
            if ct_eq(stored_hash.as_bytes(), computed_hash.as_bytes()) {
                if !stored_op_hash.is_empty()
                    && !ct_eq(stored_op_hash.as_bytes(), cur_op_hash.as_bytes())
                {
                    // Operator token was rotated (even out-of-band): revoke ONLY stale sessions (N2)!
                    let _ = revoke_stale_sessions_for_token(
                        conn,
                        &cur_op_hash,
                        "token rotated",
                        Some(ctx),
                    );
                } else {
                    let now_dt = Utc::now();
                    let now_str = now_iso();
                    let last_dt = DateTime::parse_from_rfc3339(&rec.last_used_at)
                        .ok()
                        .map(|d| d.with_timezone(&Utc));
                    let renewed_dt = DateTime::parse_from_rfc3339(&rec.renewed_at)
                        .ok()
                        .map(|d| d.with_timezone(&Utc));

                    let needs_renew = renewed_dt
                        .map(|d| (now_dt - d).num_seconds() >= SLIDING_RENEWAL_SECS)
                        .unwrap_or(true);
                    let needs_touch = last_dt
                        .map(|d| (now_dt - d).num_seconds() >= LAST_USED_TOUCH_SECS)
                        .unwrap_or(true);

                    if needs_renew {
                        let _ = conn.execute(
                            "UPDATE operator_sessions SET last_used_at = ?1, renewed_at = ?1 WHERE id = ?2",
                            params![now_str, rec.id],
                        );
                        rec.last_used_at = now_str.clone();
                        rec.renewed_at = now_str;
                        renew_set_cookie = format_set_cookie(ctx.cookie_mode, raw_cookie);
                    } else if needs_touch {
                        let _ = conn.execute(
                            "UPDATE operator_sessions SET last_used_at = ?1 WHERE id = ?2",
                            params![now_str, rec.id],
                        );
                        rec.last_used_at = now_str;
                    }
                    session = Some(rec);
                    session_token_hash = Some(computed_hash);
                }
            }
        }
    }

    Ok(CallerAuth {
        token_valid,
        session,
        session_token_hash,
        renew_set_cookie,
    })
}

/// `GET /api/operator/session` (open, always 200, `Cache-Control: no-store`, §8.7).
pub fn build_session_status_json(
    ws: &Workspace,
    conn: &Connection,
    caller: &CallerAuth,
) -> Result<serde_json::Value> {
    let pub_origin = ws.config.dashboard.parsed_public_origin();
    let any_registered: bool = conn
        .query_row("SELECT COUNT(*) FROM operator_passkeys", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0)
        > 0;

    let session_obj = if let Some(ref s) = caller.session {
        serde_json::json!({
            "active": true,
            "via": s.via,
            "passkey_id": s.passkey_id,
            "label": s.label,
            "since": s.created_at,
            "last_used_at": s.last_used_at,
        })
    } else {
        serde_json::json!({
            "active": false,
            "via": null,
            "passkey_id": null,
            "label": null,
            "since": null,
            "last_used_at": null,
        })
    };

    let passkeys_obj = if let Some(po) = pub_origin {
        serde_json::json!({
            "enabled": true,
            "rp_id": po.rp_id,
            "origin": po.origin,
            "any_registered": any_registered,
        })
    } else {
        serde_json::json!({
            "enabled": false,
            "rp_id": null,
            "origin": null,
            "any_registered": any_registered,
        })
    };

    Ok(serde_json::json!({
        "session": session_obj,
        "passkeys": passkeys_obj,
        "token_valid": caller.token_valid,
    }))
}

/// `POST /api/operator/session`: mint a session cookie from `X-Operator-Token` (§8.7, Review #43 I1).
/// Verifies the 96-bit operator token BEFORE consulting the per-peer failure lock so an attacker
/// sharing the loopback proxy hop can NEVER lock out the real operator.
pub fn start_token_session(
    ws: &Workspace,
    conn: &Connection,
    keys: &OperatorKeys,
    ctx: &RequestOriginContext,
    operator_token_hdr: &str,
    body: &serde_json::Value,
) -> std::result::Result<(serde_json::Value, String), AuthError> {
    let peer_key = ctx.peer_rate_key();

    // 1. Verify X-Operator-Token in constant time FIRST (valid token ALWAYS bypasses & clears lock!)
    let provided = operator_token_hdr.trim();
    if provided.is_empty() || !ct_eq(provided.as_bytes(), keys.operator_token.as_bytes()) {
        // Check if this peer IP is already locked before recording another attempt
        let already_locked_secs = with_runtime_state(ws, |st| {
            let now = Instant::now();
            if let Some(b) = st.client_rates.get_mut(&peer_key) {
                b.last_seen = now;
                if let Some(until) = b.token_locked_until {
                    if until > now {
                        return Some((until - now).as_secs().max(1));
                    }
                    b.token_locked_until = None;
                }
            }
            None
        });
        if let Some(secs) = already_locked_secs {
            return Err(AuthError::rate_limited(
                secs,
                "Too many failed token attempts; try again later.",
            ));
        }

        record_denied_event_throttled(
            ws,
            conn,
            "bad_token",
            &ctx.device_label,
            &ctx.origin,
            ctx.tailscale_login.as_deref(),
            ctx.tailscale_name.as_deref(),
        );
        let tripped = with_runtime_state(ws, |st| {
            let now = Instant::now();
            let cutoff = now - Duration::from_secs(TOKEN_SESSION_WINDOW_SECS);
            let Some(b) = st.client_bucket_mut(&peer_key, now) else {
                return false;
            };
            while b
                .token_session_failures
                .front()
                .map(|&t| t < cutoff)
                .unwrap_or(false)
            {
                b.token_session_failures.pop_front();
            }
            b.token_session_failures.push_back(now);
            if b.token_session_failures.len() >= TOKEN_SESSION_MAX_FAILURES {
                b.token_locked_until = Some(now + Duration::from_secs(TOKEN_SESSION_WINDOW_SECS));
                true
            } else {
                false
            }
        });
        if tripped {
            return Err(AuthError::rate_limited(
                TOKEN_SESSION_WINDOW_SECS,
                "Too many wrong tokens; try again in 5 minutes.",
            ));
        }
        return Err(AuthError::new(
            401,
            "auth_required",
            "invalid or missing X-Operator-Token (run `peerswarm ask token` on host)",
        ));
    }

    // 2. Refuse to issue cookies over plain LAN HTTP (§8.2, §8.7 -> 409 insecure_origin)
    if ctx.cookie_mode == CookieMode::InsecureLan {
        return Err(AuthError::new(
            409,
            "insecure_origin",
            "Refusing to issue a session cookie over plain LAN HTTP; open the dashboard via its configured HTTPS origin or localhost.",
        ));
    }

    // Clear this peer's failure streak on valid token
    with_runtime_state(ws, |st| {
        if let Some(b) = st.client_rates.get_mut(&peer_key) {
            b.token_session_failures.clear();
            b.token_locked_until = None;
        }
    });

    let label = sanitize_label(body.get("label").and_then(|v| v.as_str()), &ctx.user_agent);
    let (rec, raw_cookie) = mint_session(ws, conn, keys, ctx, "token", None, &label)
        .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    let set_cookie = format_set_cookie(ctx.cookie_mode, &raw_cookie).ok_or_else(|| {
        AuthError::new(409, "insecure_origin", "cannot set session cookie on this origin")
    })?;

    let mut extra = serde_json::Map::new();
    extra.insert("session_id".into(), serde_json::Value::String(rec.id.clone()));
    extra.insert("label".into(), serde_json::Value::String(rec.label.clone()));
    let ts_suffix = ctx
        .tailscale_login
        .as_deref()
        .map(|l| format!(" ({l})"))
        .unwrap_or_default();
    let _ = record_event(
        conn,
        "auth.session.start",
        Some("operator"),
        None,
        &format!("Operator session {} started via token from {}{}", rec.id, ctx.device_label, ts_suffix),
        Some(&audit_details(Some(ctx), extra)),
    );

    let resp = serde_json::json!({
        "ok": true,
        "session": {
            "active": true,
            "via": "token",
            "passkey_id": null,
            "label": rec.label,
            "since": rec.created_at,
        }
    });
    Ok((resp, set_cookie))
}

// ---------------------------------------------------------------------------
// Passkey Ceremonies (WebAuthn ES256 / -7, Zero Extra Crates, §8.6–§8.7)
// ---------------------------------------------------------------------------

fn require_public_origin(ws: &Workspace) -> std::result::Result<PublicOriginInfo, AuthError> {
    ws.config.dashboard.parsed_public_origin().ok_or_else(|| {
        AuthError::new(
            409,
            "passkeys_disabled",
            "Passkeys are disabled until [dashboard] public_origin is configured.",
        )
    })
}

/// Reclaim fully idle entries from `login_cid_queues` (zero live pending challenges AND zero
/// active rate-limit timestamps after pruning). NEVER evicts any entry with a live in-flight
/// challenge or active rate-limit history (Review #59 I1 + Review #72 I1).
/// Returns `true` if capacity is available for inserting a new `login_cid`, `false` if full.
fn ensure_login_cid_capacity(queues: &mut HashMap<String, LoginCidQueue>, now: Instant) -> bool {
    if queues.len() >= 256 {
        queues.retain(|_, q| {
            q.prune(now);
            !q.is_empty_and_idle()
        });
    }
    queues.len() < MAX_LOGIN_CID_QUEUES
}

fn issue_register_challenge(
    ws: &Workspace,
    label: Option<String>,
) -> (String, String, String) {
    let challenge_id = format!("ch_{}", random_hex(4));
    let challenge_b64 = random_b64url(32); // 43 chars base64url
    let expires_at = (Utc::now() + ChronoDuration::seconds(CHALLENGE_TTL_SECS as i64))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    with_runtime_state(ws, |st| {
        let now = Instant::now();
        let ttl = Duration::from_secs(CHALLENGE_TTL_SECS);
        let queue = &mut st.register_challenges;
        while queue
            .front()
            .map(|c| now.duration_since(c.created_at) >= ttl)
            .unwrap_or(false)
        {
            queue.pop_front();
        }
        while queue.len() >= MAX_CHALLENGES {
            queue.pop_front();
        }
        queue.push_back(PendingChallenge {
            id: challenge_id.clone(),
            challenge_b64: challenge_b64.clone(),
            purpose: ChallengePurpose::Register,
            created_at: now,
            label,
        });
    });
    (challenge_id, challenge_b64, expires_at)
}

/// Single-use challenge consumption (consumed on pass OR fail, §8.6).
/// For `ChallengePurpose::Login`, strictly bound to the issuing `login_cid` HttpOnly cookie (Review #56 I2).
fn consume_challenge(
    ws: &Workspace,
    challenge_id: &str,
    expected_purpose: ChallengePurpose,
    login_cid: Option<&str>,
) -> std::result::Result<PendingChallenge, AuthError> {
    let found = with_runtime_state(ws, |st| match expected_purpose {
        ChallengePurpose::Register => {
            let pos = st.register_challenges.iter().position(|c| c.id == challenge_id)?;
            st.register_challenges.remove(pos)
        }
        ChallengePurpose::Login => {
            let cid = login_cid?;
            let q = st.login_cid_queues.get_mut(cid)?;
            let pos = q.challenges.iter().position(|c| c.id == challenge_id)?;
            q.challenges.remove(pos)
        }
    });
    let Some(ch) = found else {
        return Err(AuthError::new(
            410,
            "challenge_expired",
            "Challenge expired or already used; start again.",
        ));
    };
    if ch.purpose != expected_purpose
        || ch.created_at.elapsed() >= Duration::from_secs(CHALLENGE_TTL_SECS)
    {
        return Err(AuthError::new(
            410,
            "challenge_expired",
            "Challenge expired or invalid for this ceremony; start again.",
        ));
    }
    Ok(ch)
}

/// `POST /api/auth/passkey/register/options` (authorized, §8.7).
pub fn passkey_register_options(
    ws: &Workspace,
    conn: &Connection,
    keys: &OperatorKeys,
    body: &serde_json::Value,
) -> std::result::Result<serde_json::Value, AuthError> {
    let po = require_public_origin(ws)?;
    let label_opt = body
        .get("label")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let (challenge_id, challenge_b64, expires_at) = issue_register_challenge(ws, label_opt);

    let exclude: Vec<serde_json::Value> = {
        let mut stmt = conn
            .prepare("SELECT credential_id FROM operator_passkeys ORDER BY created_at ASC")
            .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
        let rows: Vec<serde_json::Value> = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?
            .filter_map(|r| r.ok())
            .map(|cid| serde_json::json!({ "type": "public-key", "id": cid }))
            .collect();
        rows
    };

    let rp_name = format!("PeerSwarm · {}", ws.config.project.name);
    Ok(serde_json::json!({
        "challenge_id": challenge_id,
        "expires_at": expires_at,
        "public_key": {
            "challenge": challenge_b64,
            "rp": { "id": po.rp_id, "name": rp_name },
            "user": {
                "id": keys.webauthn_user_handle,
                "name": "operator",
                "displayName": "PeerSwarm operator"
            },
            "pubKeyCredParams": [ { "type": "public-key", "alg": -7 } ],
            "timeout": CHALLENGE_TTL_SECS * 1000,
            "attestation": "none",
            "authenticatorSelection": {
                "residentKey": "required",
                "requireResidentKey": true,
                "userVerification": "required"
            },
            "excludeCredentials": exclude
        }
    }))
}

#[derive(Debug, Deserialize)]
struct ClientDataJson {
    #[serde(rename = "type")]
    typ: String,
    challenge: String,
    origin: String,
    #[serde(default, rename = "crossOrigin")]
    cross_origin: Option<bool>,
}

fn decode_b64url(s: &str) -> Result<Vec<u8>> {
    let trimmed = s.trim().trim_end_matches('=');
    URL_SAFE_NO_PAD
        .decode(trimmed)
        .context("invalid base64url encoding")
}

// ---------------------------------------------------------------------------
// Minimal CBOR Reader for WebAuthn `attestationObject` & `COSE_Key`
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum CborVal {
    Int(i64),
    Bytes(Vec<u8>),
    Text(String),
    Map(Vec<(CborVal, CborVal)>),
    Other,
}

fn cbor_read_arg(data: &[u8], pos: &mut usize, ai: u8) -> Result<u64> {
    if ai < 24 {
        Ok(ai as u64)
    } else if ai == 24 {
        let end = pos.checked_add(1).context("cbor offset overflow")?;
        if end > data.len() {
            bail!("cbor truncated u8");
        }
        let v = data[*pos] as u64;
        *pos = end;
        Ok(v)
    } else if ai == 25 {
        let end = pos.checked_add(2).context("cbor offset overflow")?;
        if end > data.len() {
            bail!("cbor truncated u16");
        }
        let v = u16::from_be_bytes([data[*pos], data[*pos + 1]]) as u64;
        *pos = end;
        Ok(v)
    } else if ai == 26 {
        let end = pos.checked_add(4).context("cbor offset overflow")?;
        if end > data.len() {
            bail!("cbor truncated u32");
        }
        let v = u32::from_be_bytes([data[*pos], data[*pos + 1], data[*pos + 2], data[*pos + 3]]) as u64;
        *pos = end;
        Ok(v)
    } else if ai == 27 {
        let end = pos.checked_add(8).context("cbor offset overflow")?;
        if end > data.len() {
            bail!("cbor truncated u64");
        }
        let mut b = [0u8; 8];
        b.copy_from_slice(&data[*pos..end]);
        *pos = end;
        Ok(u64::from_be_bytes(b))
    } else {
        bail!("unsupported cbor additional info {ai}");
    }
}

fn cbor_parse(data: &[u8], pos: &mut usize, depth: usize) -> Result<CborVal> {
    if depth > 8 || *pos >= data.len() {
        bail!("cbor invalid or too deep");
    }
    let head = data[*pos];
    *pos = pos.checked_add(1).context("cbor offset overflow")?;
    let major = head >> 5;
    let ai = head & 0x1f;
    match major {
        0 => {
            let v = cbor_read_arg(data, pos, ai)?;
            Ok(CborVal::Int(i64::try_from(v).context("cbor uint overflow")?))
        }
        1 => {
            let v = cbor_read_arg(data, pos, ai)?;
            let iv = i64::try_from(v).context("cbor nint overflow")?;
            let neg = (-1i64).checked_sub(iv).context("cbor nint underflow")?;
            Ok(CborVal::Int(neg))
        }
        2 => {
            // Checked arithmetic so crafted 2^64 bstr lengths return Err instead of panicking (Review #38 N1).
            let raw_len = cbor_read_arg(data, pos, ai)?;
            let len = usize::try_from(raw_len).context("cbor bstr length overflow")?;
            let end = pos.checked_add(len).context("cbor bstr length overflow")?;
            if end > data.len() {
                bail!("cbor bstr truncated");
            }
            let out = data[*pos..end].to_vec();
            *pos = end;
            Ok(CborVal::Bytes(out))
        }
        3 => {
            let raw_len = cbor_read_arg(data, pos, ai)?;
            let len = usize::try_from(raw_len).context("cbor tstr length overflow")?;
            let end = pos.checked_add(len).context("cbor tstr length overflow")?;
            if end > data.len() {
                bail!("cbor tstr truncated");
            }
            let s = std::str::from_utf8(&data[*pos..end])
                .context("cbor tstr utf8")?
                .to_string();
            *pos = end;
            Ok(CborVal::Text(s))
        }
        4 => {
            let raw_len = cbor_read_arg(data, pos, ai)?;
            let len = usize::try_from(raw_len).context("cbor array length overflow")?;
            let remaining = data.len().saturating_sub(*pos);
            if len > remaining {
                bail!("cbor array truncated");
            }
            for _ in 0..len {
                let _ = cbor_parse(data, pos, depth + 1)?;
            }
            Ok(CborVal::Other)
        }
        5 => {
            let raw_len = cbor_read_arg(data, pos, ai)?;
            let len = usize::try_from(raw_len).context("cbor map length overflow")?;
            let remaining = data.len().saturating_sub(*pos);
            if len > remaining / 2 {
                bail!("cbor map truncated");
            }
            let mut pairs = Vec::with_capacity(len.min(64));
            for _ in 0..len {
                let k = cbor_parse(data, pos, depth + 1)?;
                let v = cbor_parse(data, pos, depth + 1)?;
                pairs.push((k, v));
            }
            Ok(CborVal::Map(pairs))
        }
        6 => {
            let _tag = cbor_read_arg(data, pos, ai)?;
            cbor_parse(data, pos, depth + 1)
        }
        7 => {
            if ai >= 24 {
                let _ = cbor_read_arg(data, pos, ai)?;
            }
            Ok(CborVal::Other)
        }
        _ => bail!("invalid cbor major type"),
    }
}

fn extract_auth_data_from_attestation(att_obj: &[u8]) -> Result<Vec<u8>> {
    let mut pos = 0usize;
    let val = cbor_parse(att_obj, &mut pos, 0)?;
    if let CborVal::Map(pairs) = val {
        for (k, v) in pairs {
            if let (CborVal::Text(ks), CborVal::Bytes(bs)) = (k, v) {
                if ks == "authData" {
                    return Ok(bs);
                }
            }
        }
    }
    bail!("attestationObject missing authData")
}

/// Parse an ES256 (P-256) COSE_Key CBOR map (`{1:2, 3:-7, -1:1, -2:x(32), -3:y(32)}`) into a `PublicKey`.
fn parse_cose_es256_key(cose_bytes: &[u8]) -> Result<PublicKey> {
    let mut pos = 0usize;
    let val = cbor_parse(cose_bytes, &mut pos, 0)?;
    let CborVal::Map(pairs) = val else {
        bail!("COSE key is not a CBOR map");
    };
    let mut kty = None;
    let mut alg = None;
    let mut crv = None;
    let mut x: Option<Vec<u8>> = None;
    let mut y: Option<Vec<u8>> = None;
    for (k, v) in pairs {
        if let CborVal::Int(ki) = k {
            match (ki, v) {
                (1, CborVal::Int(val)) => kty = Some(val),
                (3, CborVal::Int(val)) => alg = Some(val),
                (-1, CborVal::Int(val)) => crv = Some(val),
                (-2, CborVal::Bytes(bs)) => x = Some(bs),
                (-3, CborVal::Bytes(bs)) => y = Some(bs),
                _ => {}
            }
        }
    }
    if kty != Some(2) || alg != Some(-7) || crv != Some(1) {
        bail!("unsupported COSE key parameters (expected EC2/ES256/P-256)");
    }
    let x = x.filter(|b| b.len() == 32).context("COSE key missing 32-byte x")?;
    let y = y.filter(|b| b.len() == 32).context("COSE key missing 32-byte y")?;
    let mut sec1 = Vec::with_capacity(65);
    sec1.push(0x04);
    sec1.extend_from_slice(&x);
    sec1.extend_from_slice(&y);
    PublicKey::from_sec1_bytes(&sec1).context("invalid P-256 point in COSE key")
}

/// `POST /api/auth/passkey/register/verify` (authorized, §8.6–§8.7).
pub fn passkey_register_verify(
    ws: &Workspace,
    conn: &Connection,
    keys: &OperatorKeys,
    ctx: &RequestOriginContext,
    caller: &CallerAuth,
    body: &serde_json::Value,
) -> std::result::Result<(serde_json::Value, String), AuthError> {
    let po = require_public_origin(ws)?;
    let challenge_id = body
        .get("challenge_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing challenge_id"))?;
    let cred = body
        .get("credential")
        .and_then(|v| v.as_object())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing credential object"))?;
    let resp = cred
        .get("response")
        .and_then(|v| v.as_object())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing credential.response"))?;

    // Single-use challenge consumption (consumed whether verification passes or fails!)
    let ch = consume_challenge(ws, challenge_id, ChallengePurpose::Register, None)?;

    if let Some(alg) = resp.get("publicKeyAlgorithm").and_then(|v| v.as_i64()) {
        if alg != -7 {
            return Err(AuthError::new(
                401,
                "verification_failed",
                "Passkey verification failed.",
            ));
        }
    }

    // 1. Parse & verify clientDataJSON
    let cdj_b64 = resp
        .get("clientDataJSON")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing response.clientDataJSON"))?;
    let cdj_bytes = decode_b64url(cdj_b64)
        .map_err(|_| AuthError::new(400, "bad_request", "invalid base64url clientDataJSON"))?;
    let cdj: ClientDataJson = serde_json::from_slice(&cdj_bytes)
        .map_err(|_| AuthError::new(400, "bad_request", "malformed clientDataJSON"))?;

    if cdj.typ != "webauthn.create"
        || !ct_eq(cdj.challenge.as_bytes(), ch.challenge_b64.as_bytes())
        || cdj.origin.trim_end_matches('/') != po.origin
        || cdj.cross_origin == Some(true)
    {
        return Err(AuthError::new(
            401,
            "verification_failed",
            "Passkey verification failed.",
        ));
    }

    // 2. Obtain authenticatorData (either direct convenience field or from CBOR attestationObject)
    let auth_data = if let Some(ad_b64) = resp.get("authenticatorData").and_then(|v| v.as_str()) {
        decode_b64url(ad_b64)
            .map_err(|_| AuthError::new(400, "bad_request", "invalid response.authenticatorData"))?
    } else if let Some(att_b64) = resp.get("attestationObject").and_then(|v| v.as_str()) {
        let att_bytes = decode_b64url(att_b64)
            .map_err(|_| AuthError::new(400, "bad_request", "invalid response.attestationObject"))?;
        extract_auth_data_from_attestation(&att_bytes)
            .map_err(|_| AuthError::new(400, "bad_request", "malformed attestationObject"))?
    } else {
        return Err(AuthError::new(
            400,
            "bad_request",
            "missing authenticatorData and attestationObject",
        ));
    };

    // 3. Verify authenticatorData header & attested credential data offsets
    if auth_data.len() < 55 {
        return Err(AuthError::new(
            401,
            "verification_failed",
            "Passkey verification failed.",
        ));
    }
    let expected_rp_hash = sha256_bytes(po.rp_id.as_bytes());
    if !ct_eq(&auth_data[0..32], &expected_rp_hash) {
        return Err(AuthError::new(
            401,
            "verification_failed",
            "Passkey verification failed.",
        ));
    }
    let flags = auth_data[32];
    let up = (flags & 0x01) != 0;
    let uv = (flags & 0x04) != 0;
    let be = (flags & 0x08) != 0;
    let bs = (flags & 0x10) != 0;
    let at = (flags & 0x40) != 0;
    if !up || !uv || !at {
        return Err(AuthError::new(
            401,
            "verification_failed",
            "Passkey verification failed.",
        ));
    }
    let sign_count = u32::from_be_bytes([auth_data[33], auth_data[34], auth_data[35], auth_data[36]]) as i64;
    let cred_id_len = u16::from_be_bytes([auth_data[53], auth_data[54]]) as usize;
    if cred_id_len == 0 || auth_data.len() < 55 + cred_id_len {
        return Err(AuthError::new(
            401,
            "verification_failed",
            "Passkey verification failed.",
        ));
    }
    let raw_cred_id = &auth_data[55..55 + cred_id_len];
    let cred_id_b64 = URL_SAFE_NO_PAD.encode(raw_cred_id);
    let attested_key_slice = &auth_data[55 + cred_id_len..];

    // Confirm credential.id / rawId matches attested credentialId
    if let Some(id_str) = cred.get("id").and_then(|v| v.as_str()) {
        if id_str.trim().trim_end_matches('=') != cred_id_b64 {
            return Err(AuthError::new(
                401,
                "verification_failed",
                "Passkey verification failed.",
            ));
        }
    }

    // 4. Construct P-256 ES256 public key directly from parsed attested COSE key (x, y) (Review #38 N5).
    // If client also supplies convenience `response.publicKey` SPKI, cross-check exact point equality.
    let pub_key = parse_cose_es256_key(attested_key_slice).map_err(|_| {
        AuthError::new(401, "verification_failed", "Passkey verification failed.")
    })?;
    if let Some(spki_b64) = resp.get("publicKey").and_then(|v| v.as_str()) {
        let spki_bytes = decode_b64url(spki_b64)
            .map_err(|_| AuthError::new(400, "bad_request", "invalid response.publicKey"))?;
        let client_pk = PublicKey::from_public_key_der(&spki_bytes).map_err(|_| {
            AuthError::new(401, "verification_failed", "Passkey verification failed.")
        })?;
        if client_pk.to_encoded_point(false).as_bytes() != pub_key.to_encoded_point(false).as_bytes() {
            return Err(AuthError::new(
                401,
                "verification_failed",
                "Passkey verification failed.",
            ));
        }
    }

    let sec1_b64 = URL_SAFE_NO_PAD.encode(pub_key.to_encoded_point(false).as_bytes());
    let spki_b64 = pub_key
        .to_public_key_der()
        .map(|d| URL_SAFE_NO_PAD.encode(d.as_bytes()))
        .unwrap_or_else(|_| sec1_b64.clone());

    // 5. Reject duplicate credential id (409 already_registered)
    let dup: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM operator_passkeys WHERE credential_id = ?1",
            params![cred_id_b64],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        > 0;
    if dup {
        return Err(AuthError::new(
            409,
            "already_registered",
            "This passkey is already registered.",
        ));
    }

    let transports: Vec<String> = resp
        .get("transports")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .take(8)
                .collect()
        })
        .unwrap_or_default();
    let transports_json = serde_json::to_string(&transports).unwrap_or_else(|_| "[]".into());

    let raw_label = body
        .get("label")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .or(ch.label.as_deref());
    let label = sanitize_label(raw_label, &ctx.user_agent);

    let pk_id = format!("pk_{}", random_hex(4));
    let created_at = now_iso();
    conn.execute(
        "INSERT INTO operator_passkeys (
            id, label, credential_id, public_key_spki, public_key_sec1,
            sign_count, transports_json, backup_eligible, backed_up, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            pk_id,
            label,
            cred_id_b64,
            spki_b64,
            sec1_b64,
            sign_count,
            transports_json,
            if be { 1 } else { 0 },
            if bs { 1 } else { 0 },
            created_at,
        ],
    )
    .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;

    // Registration also starts a fresh session on this device (§8.7)
    let (sess_rec, raw_cookie) =
        mint_session(ws, conn, keys, ctx, "passkey", Some(&pk_id), &label)
            .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    let set_cookie = format_set_cookie(ctx.cookie_mode, &raw_cookie).unwrap_or_default();

    let mut extra = serde_json::Map::new();
    extra.insert("passkey_id".into(), serde_json::Value::String(pk_id.clone()));
    extra.insert("label".into(), serde_json::Value::String(label.clone()));
    extra.insert("authorized_by".into(), serde_json::Value::String(caller.actor_summary()));
    let _ = record_event(
        conn,
        "auth.passkey.register",
        Some("operator"),
        None,
        &format!(
            "Passkey '{}' ({}) registered from {} (authorized by {})",
            label,
            pk_id,
            ctx.device_label,
            caller.actor_summary()
        ),
        Some(&audit_details(Some(ctx), extra)),
    );

    maybe_push_security_alert(
        ws,
        conn,
        "PeerSwarm: Passkey added",
        &format!("Passkey '{}' added from {}.", label, ctx.device_label),
        "peerswarm-auth-pk-add",
    );

    let payload = serde_json::json!({
        "ok": true,
        "passkey": {
            "id": pk_id,
            "label": label,
            "created_at": created_at,
            "last_used_at": null,
            "transports": transports,
            "backed_up": bs,
            "this_device": true,
        },
        "session": {
            "active": true,
            "via": "passkey",
            "passkey_id": sess_rec.passkey_id,
            "label": sess_rec.label,
            "since": sess_rec.created_at,
        }
    });
    Ok((payload, set_cookie))
}

/// `POST /api/auth/passkey/login/options` (open, strictly 20/min per server-HMAC-signed HttpOnly
/// `login_cid` cookie, with non-evicting challenge capacity ceiling, §8.6–§8.7, Review #56 I2 + #59 I1).
/// Returns `(response_json, opt_set_cookie_header)`.
pub fn passkey_login_options(
    ws: &Workspace,
    conn: &Connection,
    ctx: &RequestOriginContext,
    cookie_hdr: &str,
) -> std::result::Result<(serde_json::Value, Option<String>), AuthError> {
    let po = require_public_origin(ws)?;
    if ctx.cookie_mode == CookieMode::InsecureLan {
        return Err(AuthError::new(
            409,
            "insecure_origin",
            "Passkey login requires HTTPS or localhost.",
        ));
    }

    let any_registered: bool = conn
        .query_row("SELECT COUNT(*) FROM operator_passkeys", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0)
        > 0;
    if !any_registered {
        return Err(AuthError::new(
            404,
            "no_passkeys",
            "No passkeys are registered yet.",
        ));
    }

    // Verify server-side HMAC on any client-supplied `login_cid` cookie; forged/unsigned values
    // are rejected (treated as None) so clients can never inject arbitrary map keys (Review #59 I1).
    let existing_cid = extract_login_cid_cookie(ws, cookie_hdr, ctx.cookie_mode);
    let challenge_id = format!("ch_{}", random_hex(4));
    let challenge_b64 = random_b64url(32); // 43 chars base64url
    let expires_at = (Utc::now() + ChronoDuration::seconds(CHALLENGE_TTL_SECS as i64))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let cid: String = with_runtime_state(ws, |st| {
        let now = Instant::now();
        let target_cid = match existing_cid {
            Some(c) => c.to_string(),
            None => random_b64url(16),
        };
        if !st.login_cid_queues.contains_key(&target_cid)
            && !ensure_login_cid_capacity(&mut st.login_cid_queues, now)
        {
            return Err(AuthError::service_unavailable(
                5,
                "Too many pending passkey logins; try again shortly.",
            ));
        }
        let q = st
            .login_cid_queues
            .entry(target_cid.clone())
            .or_default();
        q.prune(now);
        // Rate limit: 20/min strictly per verified `login_cid` cookie (NO per-IP cap!).
        if q.options_hits.len() >= LOGIN_OPTIONS_MAX {
            let oldest = q.options_hits.front().copied().unwrap_or(now);
            let wait = Duration::from_secs(LOGIN_OPTIONS_WINDOW_SECS)
                .saturating_sub(now.duration_since(oldest));
            return Err(AuthError::rate_limited(
                wait.as_secs().max(1),
                "Too many passkey login attempts; wait a moment.",
            ));
        }
        q.options_hits.push_back(now);
        while q.challenges.len() >= MAX_CHALLENGES {
            q.challenges.pop_front();
        }
        q.challenges.push_back(PendingChallenge {
            id: challenge_id.clone(),
            challenge_b64: challenge_b64.clone(),
            purpose: ChallengePurpose::Login,
            created_at: now,
            label: None,
        });
        Ok(target_cid)
    })?;

    let set_cookie = format_login_cid_set_cookie(ws, ctx.cookie_mode, &cid);

    let payload = serde_json::json!({
        "challenge_id": challenge_id,
        "expires_at": expires_at,
        "public_key": {
            "challenge": challenge_b64,
            "rpId": po.rp_id,
            "timeout": CHALLENGE_TTL_SECS * 1000,
            "userVerification": "required",
            "allowCredentials": []
        }
    });
    Ok((payload, set_cookie))
}

fn record_passkey_login_failure(
    ws: &Workspace,
    conn: &Connection,
    ctx: &RequestOriginContext,
    reason: &str,
) -> AuthError {
    let peer_key = ctx.peer_rate_key();
    let already_locked_secs = with_runtime_state(ws, |st| {
        let now = Instant::now();
        if let Some(b) = st.client_rates.get_mut(&peer_key) {
            b.last_seen = now;
            if let Some(until) = b.login_locked_until {
                if until > now {
                    return Some((until - now).as_secs().max(1));
                }
                b.login_locked_until = None;
            }
        }
        None
    });
    if let Some(secs) = already_locked_secs {
        return AuthError::rate_limited(
            secs,
            "Passkey login temporarily locked; use the operator token or wait.",
        );
    }

    let mut extra = serde_json::Map::new();
    extra.insert("reason".into(), serde_json::Value::String(reason.to_string()));
    let _ = record_event(
        conn,
        "auth.passkey.login_failed",
        Some("operator"),
        None,
        &format!("Passkey login failed ({reason}) from {}", ctx.device_label),
        Some(&audit_details(Some(ctx), extra)),
    );

    let tripped = with_runtime_state(ws, |st| {
        let now = Instant::now();
        let cutoff = now - Duration::from_secs(LOGIN_VERIFY_WINDOW_SECS);
        let Some(b) = st.client_bucket_mut(&peer_key, now) else {
            return None;
        };
        while b
            .login_verify_failures
            .front()
            .map(|&t| t < cutoff)
            .unwrap_or(false)
        {
            b.login_verify_failures.pop_front();
        }
        b.login_verify_failures.push_back(now);
        if b.login_verify_failures.len() >= LOGIN_VERIFY_MAX_FAILURES {
            b.login_locked_until = Some(now + Duration::from_secs(LOGIN_VERIFY_WINDOW_SECS));
            Some(b.login_verify_failures.len())
        } else {
            None
        }
    });
    if let Some(fail_cnt) = tripped {
        let mut ex = serde_json::Map::new();
        ex.insert("failures".into(), serde_json::Value::Number(fail_cnt.into()));
        let _ = record_event(
            conn,
            "auth.passkey.locked",
            Some("operator"),
            None,
            &format!("Passkey login locked for 5 minutes after {fail_cnt} failed attempts"),
            Some(&audit_details(Some(ctx), ex)),
        );
        return AuthError::rate_limited(
            LOGIN_VERIFY_WINDOW_SECS,
            "Passkey login temporarily locked after repeated failures; use the operator token or try again in 5 minutes.",
        );
    }

    // Vague 401 on verify failure (detailed reason goes ONLY to events table, §8.6)
    AuthError::new(401, "verification_failed", "Passkey verification failed.")
}

/// `POST /api/auth/passkey/login/verify` (open, 5 failures in 5m -> 5m per-peer lock, §8.6–§8.7, Review #43 I1).
/// Verifies the cryptographic ES256 passkey assertion BEFORE enforcing the failure lock so a valid
/// passkey sign-in from the operator ALWAYS succeeds and clears any prior failure streak.
pub fn passkey_login_verify(
    ws: &Workspace,
    conn: &Connection,
    keys: &OperatorKeys,
    ctx: &RequestOriginContext,
    cookie_hdr: &str,
    body: &serde_json::Value,
) -> std::result::Result<(serde_json::Value, String), AuthError> {
    let po = require_public_origin(ws)?;
    let peer_key = ctx.peer_rate_key();
    let login_cid = extract_login_cid_cookie(ws, cookie_hdr, ctx.cookie_mode);

    let challenge_id = body
        .get("challenge_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing challenge_id"))?;
    let cred = body
        .get("credential")
        .and_then(|v| v.as_object())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing credential object"))?;
    let resp = cred
        .get("response")
        .and_then(|v| v.as_object())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing credential.response"))?;
    let cred_id = cred
        .get("id")
        .or_else(|| cred.get("rawId"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().trim_end_matches('=').to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing credential.id"))?;

    // Single-use challenge consumption strictly bound to the issuing `login_cid` HttpOnly cookie
    // (410 if missing/expired/used/wrong browser cookie, Review #56 I2).
    let ch = consume_challenge(ws, challenge_id, ChallengePurpose::Login, login_cid)?;

    // 1. Parse & verify clientDataJSON
    let cdj_b64 = resp
        .get("clientDataJSON")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing response.clientDataJSON"))?;
    let cdj_bytes = decode_b64url(cdj_b64)
        .map_err(|_| AuthError::new(400, "bad_request", "invalid base64url clientDataJSON"))?;
    let cdj: ClientDataJson = serde_json::from_slice(&cdj_bytes)
        .map_err(|_| AuthError::new(400, "bad_request", "malformed clientDataJSON"))?;

    if cdj.typ != "webauthn.get" {
        return Err(record_passkey_login_failure(ws, conn, ctx, "type"));
    }
    if !ct_eq(cdj.challenge.as_bytes(), ch.challenge_b64.as_bytes()) {
        return Err(record_passkey_login_failure(ws, conn, ctx, "challenge"));
    }
    if cdj.origin.trim_end_matches('/') != po.origin || cdj.cross_origin == Some(true) {
        return Err(record_passkey_login_failure(ws, conn, ctx, "origin"));
    }

    // 2. Parse & verify authenticatorData
    let ad_b64 = resp
        .get("authenticatorData")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing response.authenticatorData"))?;
    let auth_data = decode_b64url(ad_b64)
        .map_err(|_| AuthError::new(400, "bad_request", "invalid response.authenticatorData"))?;
    if auth_data.len() < 37 {
        return Err(record_passkey_login_failure(ws, conn, ctx, "authenticator_data"));
    }
    let expected_rp_hash = sha256_bytes(po.rp_id.as_bytes());
    if !ct_eq(&auth_data[0..32], &expected_rp_hash) {
        return Err(record_passkey_login_failure(ws, conn, ctx, "rp_id_hash"));
    }
    let flags = auth_data[32];
    let up = (flags & 0x01) != 0;
    let uv = (flags & 0x04) != 0;
    if !up || !uv {
        return Err(record_passkey_login_failure(ws, conn, ctx, "user_verification"));
    }
    let new_sign_count =
        u32::from_be_bytes([auth_data[33], auth_data[34], auth_data[35], auth_data[36]]) as i64;

    // 3. If userHandle is present, it MUST equal the operator user handle
    if let Some(uh) = resp
        .get("userHandle")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().trim_end_matches('='))
        .filter(|s| !s.is_empty())
    {
        if !ct_eq(uh.as_bytes(), keys.webauthn_user_handle.as_bytes()) {
            return Err(record_passkey_login_failure(ws, conn, ctx, "user_handle"));
        }
    }

    // 4. Lookup stored passkey
    let stored: Option<(String, String, String, i64)> = conn
        .query_row(
            "SELECT id, label, public_key_sec1, sign_count
             FROM operator_passkeys WHERE credential_id = ?1",
            params![cred_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    let Some((pk_id, pk_label, sec1_b64, stored_sign_count)) = stored else {
        return Err(record_passkey_login_failure(ws, conn, ctx, "unknown credential"));
    };

    // 5. Verify ES256 signature over `authenticatorData || SHA-256(clientDataJSON)`
    let sig_b64 = resp
        .get("signature")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AuthError::new(400, "bad_request", "missing response.signature"))?;
    let sig_bytes = decode_b64url(sig_b64)
        .map_err(|_| AuthError::new(400, "bad_request", "invalid response.signature"))?;
    let sig = Signature::from_der(&sig_bytes)
        .map_err(|_| record_passkey_login_failure(ws, conn, ctx, "signature"))?;
    let sig = sig.normalize_s().unwrap_or(sig);

    let sec1_bytes = decode_b64url(&sec1_b64)
        .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    let vk = VerifyingKey::from_sec1_bytes(&sec1_bytes)
        .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;

    let cdj_hash = sha256_bytes(&cdj_bytes);
    let mut signed_msg = Vec::with_capacity(auth_data.len() + 32);
    signed_msg.extend_from_slice(&auth_data);
    signed_msg.extend_from_slice(&cdj_hash);

    if vk.verify(&signed_msg, &sig).is_err() {
        return Err(record_passkey_login_failure(ws, conn, ctx, "signature"));
    }

    // 6. Sign counter check (§8.6, Review #38 N4):
    // Accept 0 ONLY when both stored and new are 0 (synced passkeys). Once stored > 0, require
    // strictly increasing counters (rejecting e.g. 5 -> 5, 5 -> 4, and 5 -> 0!).
    if stored_sign_count > 0 && new_sign_count <= stored_sign_count {
        return Err(record_passkey_login_failure(ws, conn, ctx, "counter"));
    }

    // Clear this peer's login failure streak on verified login
    with_runtime_state(ws, |st| {
        if let Some(b) = st.client_rates.get_mut(&peer_key) {
            b.login_verify_failures.clear();
            b.login_locked_until = None;
        }
    });

    let now = now_iso();
    conn.execute(
        "UPDATE operator_passkeys SET sign_count = ?1, last_used_at = ?2, last_used_from = ?3 WHERE id = ?4",
        params![new_sign_count, now, ctx.device_label, pk_id],
    )
    .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;

    let (sess_rec, raw_cookie) =
        mint_session(ws, conn, keys, ctx, "passkey", Some(&pk_id), &pk_label)
            .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    let set_cookie = format_set_cookie(ctx.cookie_mode, &raw_cookie).unwrap_or_default();

    let mut extra = serde_json::Map::new();
    extra.insert("passkey_id".into(), serde_json::Value::String(pk_id.clone()));
    extra.insert("label".into(), serde_json::Value::String(pk_label.clone()));
    extra.insert("session_id".into(), serde_json::Value::String(sess_rec.id.clone()));
    let _ = record_event(
        conn,
        "auth.passkey.login",
        Some("operator"),
        None,
        &format!(
            "Passkey '{}' ({}) verified login from {}",
            pk_label, pk_id, ctx.device_label
        ),
        Some(&audit_details(Some(ctx), extra)),
    );

    let payload = serde_json::json!({
        "ok": true,
        "session": {
            "active": true,
            "via": "passkey",
            "passkey_id": pk_id,
            "label": pk_label,
            "since": sess_rec.created_at,
        }
    });
    Ok((payload, set_cookie))
}

// ---------------------------------------------------------------------------
// Passkey & Session Listing, Revocation, Logout & CLI Escape Hatches
// ---------------------------------------------------------------------------

pub fn list_passkeys_raw(conn: &Connection) -> Result<Vec<OperatorPasskeyRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, label, credential_id, sign_count, transports_json,
                backup_eligible, backed_up, created_at, last_used_at, last_used_from
         FROM operator_passkeys ORDER BY created_at DESC",
    )?;
    let rows = stmt.query_map([], |r| {
        let tj: String = r.get(4)?;
        let transports: Vec<String> = serde_json::from_str(&tj).unwrap_or_default();
        Ok(OperatorPasskeyRecord {
            id: r.get(0)?,
            label: r.get(1)?,
            credential_id: r.get(2)?,
            sign_count: r.get(3)?,
            transports,
            backup_eligible: r.get::<_, i64>(5)? != 0,
            backed_up: r.get::<_, i64>(6)? != 0,
            created_at: r.get(7)?,
            last_used_at: r.get(8)?,
            last_used_from: r.get(9)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

pub fn list_active_sessions_raw(conn: &Connection) -> Result<Vec<OperatorSessionRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, via, passkey_id, label, created_at, last_used_at, renewed_at,
                user_agent, device_label, tailscale_login, tailscale_name, revoked_at
         FROM operator_sessions
         WHERE revoked_at IS NULL
         ORDER BY last_used_at DESC",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(OperatorSessionRecord {
            id: r.get(0)?,
            via: r.get(1)?,
            passkey_id: r.get(2)?,
            label: r.get(3)?,
            created_at: r.get(4)?,
            last_used_at: r.get(5)?,
            renewed_at: r.get(6)?,
            user_agent: r.get(7)?,
            device_label: r.get(8)?,
            tailscale_login: r.get(9)?,
            tailscale_name: r.get(10)?,
            revoked_at: r.get(11)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// `GET /api/auth/passkeys` (authorized, §8.7).
pub fn build_passkeys_and_sessions_json(
    conn: &Connection,
    caller: &CallerAuth,
) -> Result<serde_json::Value> {
    let pks = list_passkeys_raw(conn)?;
    let sessions = list_active_sessions_raw(conn)?;
    let caller_sess_id = caller.session.as_ref().map(|s| s.id.as_str());
    let caller_pk_id = caller
        .session
        .as_ref()
        .and_then(|s| s.passkey_id.as_deref());

    let pk_json: Vec<serde_json::Value> = pks
        .into_iter()
        .map(|pk| {
            let sess_count = sessions
                .iter()
                .filter(|s| s.passkey_id.as_deref() == Some(pk.id.as_str()))
                .count();
            serde_json::json!({
                "id": pk.id,
                "label": pk.label,
                "created_at": pk.created_at,
                "last_used_at": pk.last_used_at,
                "last_used_from": pk.last_used_from,
                "transports": pk.transports,
                "backed_up": pk.backed_up,
                "sessions": sess_count,
                "this_device": caller_pk_id == Some(pk.id.as_str()),
            })
        })
        .collect();

    let sess_json: Vec<serde_json::Value> = sessions
        .into_iter()
        .map(|s| {
            serde_json::json!({
                "id": s.id,
                "via": s.via,
                "passkey_id": s.passkey_id,
                "created_at": s.created_at,
                "last_used_at": s.last_used_at,
                "user_agent": if s.device_label.is_empty() { s.user_agent } else { s.device_label },
                "current": caller_sess_id == Some(s.id.as_str()),
            })
        })
        .collect();

    Ok(serde_json::json!({
        "passkeys": pk_json,
        "sessions": sess_json,
    }))
}

/// Remove a passkey and revoke every session it created (`DELETE /api/auth/passkeys/<id>` / CLI).
pub fn remove_passkey(
    ws: &Workspace,
    conn: &Connection,
    passkey_id: &str,
    caller: Option<&CallerAuth>,
    ctx: Option<&RequestOriginContext>,
) -> std::result::Result<(serde_json::Value, bool), AuthError> {
    let existing: Option<String> = conn
        .query_row(
            "SELECT label FROM operator_passkeys WHERE id = ?1",
            params![passkey_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    let Some(label) = existing else {
        return Err(AuthError::new(
            404,
            "not_found",
            format!("unknown passkey '{passkey_id}'"),
        ));
    };

    let now = now_iso();
    let sessions_revoked = conn
        .execute(
            "UPDATE operator_sessions SET revoked_at = ?1 WHERE passkey_id = ?2 AND revoked_at IS NULL",
            params![now, passkey_id],
        )
        .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    conn.execute(
        "DELETE FROM operator_passkeys WHERE id = ?1",
        params![passkey_id],
    )
    .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;

    let logged_out = caller
        .and_then(|c| c.session.as_ref())
        .and_then(|s| s.passkey_id.as_deref())
        == Some(passkey_id);

    let mut extra = serde_json::Map::new();
    extra.insert("passkey_id".into(), serde_json::Value::String(passkey_id.to_string()));
    extra.insert("label".into(), serde_json::Value::String(label.clone()));
    extra.insert("sessions_revoked".into(), serde_json::Value::Number(sessions_revoked.into()));
    let _ = record_event(
        conn,
        "auth.passkey.remove",
        Some("operator"),
        None,
        &format!("Passkey '{}' ({}) removed ({} sessions revoked)", label, passkey_id, sessions_revoked),
        Some(&audit_details(ctx, extra)),
    );
    if sessions_revoked > 0 {
        let mut ex2 = serde_json::Map::new();
        ex2.insert("reason".into(), serde_json::Value::String("passkey removed".into()));
        ex2.insert("passkey_id".into(), serde_json::Value::String(passkey_id.to_string()));
        ex2.insert("sessions_revoked".into(), serde_json::Value::Number(sessions_revoked.into()));
        let _ = record_event(
            conn,
            "auth.logout",
            Some("operator"),
            None,
            &format!("Revoked {} session(s): passkey '{}' removed", sessions_revoked, label),
            Some(&audit_details(ctx, ex2)),
        );
    }

    maybe_push_security_alert(
        ws,
        conn,
        "PeerSwarm: Passkey removed",
        &format!(
            "Passkey '{}' removed ({} session(s) signed out).",
            label, sessions_revoked
        ),
        "peerswarm-auth-pk-rm",
    );

    Ok((
        serde_json::json!({
            "ok": true,
            "removed": passkey_id,
            "sessions_revoked": sessions_revoked,
            "logged_out": logged_out,
        }),
        logged_out,
    ))
}

/// Revoke a single session by display ID (`POST /api/auth/sessions/<id>/revoke` / CLI).
pub fn revoke_session_by_id(
    conn: &Connection,
    session_id: &str,
    reason: &str,
    ctx: Option<&RequestOriginContext>,
) -> std::result::Result<serde_json::Value, AuthError> {
    let now = now_iso();
    let changed = conn
        .execute(
            "UPDATE operator_sessions SET revoked_at = ?1 WHERE id = ?2 AND revoked_at IS NULL",
            params![now, session_id],
        )
        .map_err(|e| AuthError::new(500, "internal_error", e.to_string()))?;
    if changed == 0 {
        return Err(AuthError::new(
            404,
            "not_found",
            format!("unknown or already revoked session '{session_id}'"),
        ));
    }
    let mut extra = serde_json::Map::new();
    extra.insert("session_id".into(), serde_json::Value::String(session_id.to_string()));
    extra.insert("reason".into(), serde_json::Value::String(reason.to_string()));
    let _ = record_event(
        conn,
        "auth.logout",
        Some("operator"),
        None,
        &format!("Revoked session {} ({reason})", session_id),
        Some(&audit_details(ctx, extra)),
    );
    Ok(serde_json::json!({
        "ok": true,
        "revoked": session_id,
    }))
}

/// Revoke all active operator sessions (used by logout all, token rotation, and CLI).
pub fn revoke_all_sessions(
    conn: &Connection,
    reason: &str,
    ctx: Option<&RequestOriginContext>,
) -> Result<usize> {
    let now = now_iso();
    let changed = conn.execute(
        "UPDATE operator_sessions SET revoked_at = ?1 WHERE revoked_at IS NULL",
        params![now],
    )?;
    if changed > 0 {
        let mut extra = serde_json::Map::new();
        extra.insert("all".into(), serde_json::Value::Bool(true));
        extra.insert("reason".into(), serde_json::Value::String(reason.to_string()));
        extra.insert("sessions_revoked".into(), serde_json::Value::Number(changed.into()));
        let _ = record_event(
            conn,
            "auth.logout",
            Some("operator"),
            None,
            &format!("Revoked all {changed} operator session(s) ({reason})"),
            Some(&audit_details(ctx, extra)),
        );
    }
    Ok(changed)
}

/// `POST /api/auth/logout`: safe to repeat even with no valid credential (§8.7).
pub fn logout(
    conn: &Connection,
    caller: &CallerAuth,
    ctx: &RequestOriginContext,
    all: bool,
) -> Result<(serde_json::Value, Option<String>)> {
    let clear_cookie = format_clear_cookie(ctx.cookie_mode);
    let revoked = if all {
        if caller.is_authorized_for_read() {
            revoke_all_sessions(conn, "logout", Some(ctx))?
        } else {
            0
        }
    } else if let Some(ref s) = caller.session {
        let now = now_iso();
        let n = conn.execute(
            "UPDATE operator_sessions SET revoked_at = ?1 WHERE id = ?2 AND revoked_at IS NULL",
            params![now, s.id],
        )?;
        if n > 0 {
            let mut extra = serde_json::Map::new();
            extra.insert("session_id".into(), serde_json::Value::String(s.id.clone()));
            extra.insert("reason".into(), serde_json::Value::String("logout".into()));
            let _ = record_event(
                conn,
                "auth.logout",
                Some("operator"),
                None,
                &format!("Session {} signed out from {}", s.id, ctx.device_label),
                Some(&audit_details(Some(ctx), extra)),
            );
        }
        n
    } else {
        0
    };
    Ok((
        serde_json::json!({
            "ok": true,
            "sessions_revoked": revoked,
        }),
        clear_cookie,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use p256::ecdsa::signature::Signer;
    use p256::ecdsa::SigningKey;

    #[test]
    fn test_ct_eq_and_device_label() {
        assert!(ct_eq(b"secret123", b"secret123"));
        assert!(!ct_eq(b"secret123", b"secret124"));
        assert!(!ct_eq(b"secret123", b"secret12"));
        assert_eq!(
            device_label_from_ua("Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1"),
            "iPhone · Safari"
        );
        assert_eq!(
            device_label_from_ua("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
            "Mac · Chrome"
        );
    }

    #[test]
    fn test_es256_cose_and_der_signature_roundtrip() {
        let sk = SigningKey::random(&mut OsRng);
        let vk = sk.verifying_key();
        let pt = vk.to_encoded_point(false);
        let x = &pt.x().unwrap()[..];
        let y = &pt.y().unwrap()[..];
        // Minimal COSE_Key CBOR map {1: 2, 3: -7, -1: 1, -2: bstr(32), -3: bstr(32)}
        let mut cose = vec![0xa5, 0x01, 0x02, 0x03, 0x26, 0x20, 0x01, 0x21, 0x58, 0x20];
        cose.extend_from_slice(x);
        cose.extend_from_slice(&[0x22, 0x58, 0x20]);
        cose.extend_from_slice(y);
        let parsed = parse_cose_es256_key(&cose).unwrap();
        assert_eq!(parsed.to_encoded_point(false).as_bytes(), pt.as_bytes());

        let msg = b"auth-data-plus-client-data-hash";
        let sig: Signature = sk.sign(msg);
        let der = sig.to_der();
        let parsed_sig = Signature::from_der(der.as_bytes()).unwrap();
        let parsed_vk = VerifyingKey::from_sec1_bytes(parsed.to_encoded_point(false).as_bytes()).unwrap();
        assert!(parsed_vk.verify(msg, &parsed_sig).is_ok());
    }

    #[test]
    fn test_cbor_overflow_returns_err_without_panicking() {
        // Crafted 2^64-1 byte string length (0x5b ffffffffffffffff) must return Err, never panic (Review #38 N1)
        let crafted_bstr = [0x5bu8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00];
        let mut pos = 0usize;
        assert!(cbor_parse(&crafted_bstr, &mut pos, 0).is_err());
        assert!(extract_auth_data_from_attestation(&crafted_bstr).is_err());
        assert!(parse_cose_es256_key(&crafted_bstr).is_err());

        // Crafted 2^64-1 text string, array, map, and nint overflow
        let crafted_tstr = [0x7bu8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
        let mut pos2 = 0usize;
        assert!(cbor_parse(&crafted_tstr, &mut pos2, 0).is_err());

        let crafted_arr = [0x9bu8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
        let mut pos3 = 0usize;
        assert!(cbor_parse(&crafted_arr, &mut pos3, 0).is_err());

        let crafted_map = [0xbbu8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
        let mut pos4 = 0usize;
        assert!(cbor_parse(&crafted_map, &mut pos4, 0).is_err());

        let crafted_nint = [0x3bu8, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
        let mut pos5 = 0usize;
        assert!(cbor_parse(&crafted_nint, &mut pos5, 0).is_err());
    }

    #[test]
    fn test_locked_rate_limit_buckets_are_never_evicted() {
        // Review #43 I1: spraying 600+ distinct keys must NEVER evict an actively locked bucket!
        let mut st = AuthRuntimeState::default();
        let now = Instant::now();
        let locked_until = now + Duration::from_secs(300);
        {
            let b = st.client_bucket_mut("10.0.0.1", now).unwrap();
            b.token_locked_until = Some(locked_until);
        }
        // Spray 650 distinct unlocked keys (exceeds MAX_RATE_BUCKETS = 512)
        for i in 0..650 {
            let key = format!("10.1.{}.{}", i / 256, i % 256);
            let _ = st.client_bucket_mut(&key, now + Duration::from_millis(i as u64 + 1));
        }
        assert!(
            st.client_rates
                .get("10.0.0.1")
                .and_then(|b| b.token_locked_until)
                .map(|u| u > now)
                .unwrap_or(false),
            "locked bucket 10.0.0.1 must survive 650-key spray"
        );

        // Now fill ALL 512 slots with locked buckets and verify a 513th key cannot evict any of them
        let mut st2 = AuthRuntimeState::default();
        for i in 0..MAX_RATE_BUCKETS {
            let key = format!("locked-{i}");
            let b = st2.client_bucket_mut(&key, now).unwrap();
            b.login_locked_until = Some(locked_until);
        }
        assert!(
            st2.client_bucket_mut("overflow-key", now + Duration::from_secs(1))
                .is_none(),
            "when all 512 buckets are locked, new keys must be dropped rather than evicting locks"
        );
        assert!(st2.client_rates.contains_key("locked-0"));
        assert_eq!(st2.client_rates.len(), MAX_RATE_BUCKETS);
    }

    #[test]
    fn test_login_options_per_peer_ip_and_challenge_isolation() {
        // Review #54 I1: 125+ requests from peer A must NOT 429 peer B, must NOT evict peer B's
        // pending login challenge, and peer A cannot consume peer B's login challenge!
        let tmp = std::env::temp_dir().join(format!(
            "peerswarm-auth-r54-i1-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(tmp.join("peerswarm.state/work")).unwrap();
        let cfg_str = "[project]\nname = \"test\"\nmaster = \"agy\"\n\n[dashboard]\npublic_origin = \"https://raptor.tailc49225.ts.net:7788\"\n";
        let ws = Workspace {
            repo_root: tmp.clone(),
            config_path: tmp.join("peerswarm.toml"),
            config: toml::from_str(cfg_str).unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: tmp.join("peerswarm.state"),
            work_dir: tmp.join("peerswarm.state/work"),
            db_path: tmp.join("peerswarm.state/work/peerswarm.db"),
            caches_dir: tmp.join("peerswarm.state/caches"),
            data_dir: tmp.join("peerswarm.state/work/data"),
            peers_dir: tmp.join("peerswarm.state/peers"),
            sessions_path: tmp.join("peerswarm.state/work/sessions.json"),
            swarm_log_path: tmp.join("peerswarm.state/work/swarm.log"),
        };
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        conn.execute(
            "INSERT INTO operator_passkeys (id, label, credential_id, public_key_spki, public_key_sec1, sign_count, created_at)
             VALUES ('pk_test1', 'Phone', 'cred-1', 'spki', 'sec1', 0, '2026-11-29T00:00:00Z')",
            [],
        )
        .unwrap();

        let make_ctx = |ip: &str| RequestOriginContext {
            cookie_mode: CookieMode::PublicHttps,
            host: "raptor.tailc49225.ts.net:7788".into(),
            origin: "https://raptor.tailc49225.ts.net:7788".into(),
            peer_ip: ip.into(),
            user_agent: "Safari".into(),
            device_label: "iPhone · Safari".into(),
            tailscale_login: None,
            tailscale_name: None,
        };

        // Simulate tailscale serve: EVERY client shares 127.0.0.1! (Review #56 I2)
        let shared_ctx = make_ctx("127.0.0.1");

        // Operator's phone requests a login challenge first (no cookie yet -> mints HttpOnly login_cid)
        let (op_opt, op_set_cookie) = passkey_login_options(&ws, &conn, &shared_ctx, "").unwrap();
        let op_ch_id = op_opt["challenge_id"].as_str().unwrap().to_string();
        let op_set_cookie = op_set_cookie.expect("login/options must mint __Host-peerswarm_login_cid");
        assert!(op_set_cookie.starts_with("__Host-peerswarm_login_cid="));
        assert!(op_set_cookie.contains("HttpOnly"));
        assert!(op_set_cookie.contains("SameSite=Strict"));
        assert!(op_set_cookie.contains("Secure"));
        let op_cookie_hdr = op_set_cookie.split(';').next().unwrap().to_string();
        let op_cid = extract_login_cid_cookie(&ws, &op_cookie_hdr, CookieMode::PublicHttps)
            .unwrap()
            .to_string();

        // Attacker floods 30 cookieless login/options from the EXACT SAME 127.0.0.1
        for _ in 0..30 {
            assert!(passkey_login_options(&ws, &conn, &shared_ctx, "").is_ok());
        }

        // Attacker also reuses its own login_cid cookie until hitting 429 at request #21
        let (_, att_sc) = passkey_login_options(&ws, &conn, &shared_ctx, "").unwrap();
        let att_cookie_hdr = att_sc.unwrap().split(';').next().unwrap().to_string();
        let att_cid = extract_login_cid_cookie(&ws, &att_cookie_hdr, CookieMode::PublicHttps)
            .unwrap()
            .to_string();
        for _ in 0..19 {
            assert!(passkey_login_options(&ws, &conn, &shared_ctx, &att_cookie_hdr).is_ok());
        }
        let over = passkey_login_options(&ws, &conn, &shared_ctx, &att_cookie_hdr).unwrap_err();
        assert_eq!(over.status, 429);

        // Operator on 127.0.0.1 STILL gets 200 OK (never 429'd by local flood or other browsers!)
        assert!(passkey_login_options(&ws, &conn, &shared_ctx, &op_cookie_hdr).is_ok());

        // Attacker with wrong login_cid OR missing cookie CANNOT consume operator's challenge (410)
        assert_eq!(
            consume_challenge(&ws, &op_ch_id, ChallengePurpose::Login, Some(&att_cid))
                .unwrap_err()
                .status,
            410
        );
        assert_eq!(
            consume_challenge(&ws, &op_ch_id, ChallengePurpose::Login, None)
                .unwrap_err()
                .status,
            410
        );

        // Operator CAN still consume its own original pre-flood challenge (NOT evicted!)
        let ok_ch = consume_challenge(&ws, &op_ch_id, ChallengePurpose::Login, Some(&op_cid))
            .unwrap();
        assert_eq!(ok_ch.id, op_ch_id);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_login_cid_hmac_rejects_forged_and_unsigned_cookies() {
        let tmp = std::env::temp_dir().join(format!(
            "peerswarm_auth_hmac_{}_{}",
            std::process::id(),
            random_hex(4)
        ));
        std::fs::create_dir_all(tmp.join("peerswarm.state/work")).unwrap();
        let cfg_str = "[project]\nname = \"test\"\nmaster = \"agy\"\n\n[dashboard]\npublic_origin = \"https://raptor.tailc49225.ts.net:7788\"\n";
        let ws = Workspace {
            repo_root: tmp.clone(),
            config_path: tmp.join("peerswarm.toml"),
            config: toml::from_str(cfg_str).unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: tmp.join("peerswarm.state"),
            work_dir: tmp.join("peerswarm.state/work"),
            db_path: tmp.join("peerswarm.state/work/peerswarm.db"),
            caches_dir: tmp.join("peerswarm.state/caches"),
            data_dir: tmp.join("peerswarm.state/work/data"),
            peers_dir: tmp.join("peerswarm.state/peers"),
            sessions_path: tmp.join("peerswarm.state/work/sessions.json"),
            swarm_log_path: tmp.join("peerswarm.state/work/swarm.log"),
        };
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        conn.execute(
            "INSERT INTO operator_passkeys (id, label, credential_id, public_key_spki, public_key_sec1, sign_count, created_at)
             VALUES ('pk_hmac1', 'Phone', 'cred-hmac', 'spki', 'sec1', 0, '2026-11-29T00:00:00Z')",
            [],
        )
        .unwrap();
        let ctx = RequestOriginContext {
            cookie_mode: CookieMode::PublicHttps,
            host: "raptor.tailc49225.ts.net:7788".into(),
            origin: "https://raptor.tailc49225.ts.net:7788".into(),
            peer_ip: "127.0.0.1".into(),
            user_agent: "Safari".into(),
            device_label: "iPhone · Safari".into(),
            tailscale_login: None,
            tailscale_name: None,
        };

        // Validly issued cookie verifies cleanly and has `<raw>.<sig>` HMAC format
        let (_, sc) = passkey_login_options(&ws, &conn, &ctx, "").unwrap();
        let valid_pair = sc.unwrap().split(';').next().unwrap().to_string();
        let valid_val = valid_pair.split_once('=').unwrap().1;
        let (raw_cid, sig) = valid_val.split_once('.').expect("cookie must be HMAC signed");
        assert_eq!(
            extract_login_cid_cookie(&ws, &valid_pair, CookieMode::PublicHttps),
            Some(raw_cid)
        );

        // Unsigned arbitrary client value -> rejected
        let unsigned_hdr = format!("{HOST_LOGIN_CID_COOKIE}=client_chosen_arbitrary_cid_12345");
        assert_eq!(
            extract_login_cid_cookie(&ws, &unsigned_hdr, CookieMode::PublicHttps),
            None
        );

        // Tampered signature (1 flipped char) -> rejected
        let bad_last = if sig.ends_with('A') { 'B' } else { 'A' };
        let tampered_sig = format!("{}{bad_last}", &sig[..sig.len() - 1]);
        let tampered_hdr = format!("{HOST_LOGIN_CID_COOKIE}={raw_cid}.{tampered_sig}");
        assert_eq!(
            extract_login_cid_cookie(&ws, &tampered_hdr, CookieMode::PublicHttps),
            None
        );

        // Forged payload with valid signature from another cid -> rejected
        let forged_payload = format!("{HOST_LOGIN_CID_COOKIE}=forged_attacker_cid_0123.{sig}");
        assert_eq!(
            extract_login_cid_cookie(&ws, &forged_payload, CookieMode::PublicHttps),
            None
        );

        // Sending a forged cookie to login/options must NEVER insert the client-chosen key into
        // login_cid_queues; it mints a fresh server-signed login_cid instead.
        let (_, fresh_sc) = passkey_login_options(&ws, &conn, &ctx, &unsigned_hdr).unwrap();
        let fresh_pair = fresh_sc.unwrap().split(';').next().unwrap().to_string();
        let fresh_cid = extract_login_cid_cookie(&ws, &fresh_pair, CookieMode::PublicHttps)
            .expect("freshly minted cookie must verify");
        assert_ne!(fresh_cid, "client_chosen_arbitrary_cid_12345");
        let has_forged_key = with_runtime_state(&ws, |st| {
            st.login_cid_queues
                .contains_key("client_chosen_arbitrary_cid_12345")
        });
        assert!(!has_forged_key);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_login_cid_map_full_refuses_503_without_evicting_live_challenges() {
        let tmp = std::env::temp_dir().join(format!(
            "peerswarm_auth_cap_{}_{}",
            std::process::id(),
            random_hex(4)
        ));
        std::fs::create_dir_all(tmp.join("peerswarm.state/work")).unwrap();
        let cfg_str = "[project]\nname = \"test\"\nmaster = \"agy\"\n\n[dashboard]\npublic_origin = \"https://raptor.tailc49225.ts.net:7788\"\n";
        let ws = Workspace {
            repo_root: tmp.clone(),
            config_path: tmp.join("peerswarm.toml"),
            config: toml::from_str(cfg_str).unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: tmp.join("peerswarm.state"),
            work_dir: tmp.join("peerswarm.state/work"),
            db_path: tmp.join("peerswarm.state/work/peerswarm.db"),
            caches_dir: tmp.join("peerswarm.state/caches"),
            data_dir: tmp.join("peerswarm.state/work/data"),
            peers_dir: tmp.join("peerswarm.state/peers"),
            sessions_path: tmp.join("peerswarm.state/work/sessions.json"),
            swarm_log_path: tmp.join("peerswarm.state/work/swarm.log"),
        };
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        conn.execute(
            "INSERT INTO operator_passkeys (id, label, credential_id, public_key_spki, public_key_sec1, sign_count, created_at)
             VALUES ('pk_cap1', 'Phone', 'cred-cap', 'spki', 'sec1', 0, '2026-11-29T00:00:00Z')",
            [],
        )
        .unwrap();
        let ctx = RequestOriginContext {
            cookie_mode: CookieMode::PublicHttps,
            host: "raptor.tailc49225.ts.net:7788".into(),
            origin: "https://raptor.tailc49225.ts.net:7788".into(),
            peer_ip: "127.0.0.1".into(),
            user_agent: "Safari".into(),
            device_label: "iPhone · Safari".into(),
            tailscale_login: None,
            tailscale_name: None,
        };

        // 1. Operator mints a live challenge FIRST
        let (op_opt, op_sc) = passkey_login_options(&ws, &conn, &ctx, "").unwrap();
        let op_ch_id = op_opt["challenge_id"].as_str().unwrap().to_string();
        let op_cookie = op_sc.unwrap().split(';').next().unwrap().to_string();
        let op_cid = extract_login_cid_cookie(&ws, &op_cookie, CookieMode::PublicHttps)
            .unwrap()
            .to_string();

        // 2. Fill remaining MAX_LOGIN_CID_QUEUES - 1 slots with live non-expired challenges
        with_runtime_state(&ws, |st| {
            let now = Instant::now();
            for i in 1..MAX_LOGIN_CID_QUEUES {
                let cid = format!("live_fill_cid_{i:06}");
                let mut q = LoginCidQueue::default();
                q.options_hits.push_back(now);
                q.challenges.push_back(PendingChallenge {
                    id: format!("ch_fill_{i}"),
                    challenge_b64: "abc".into(),
                    purpose: ChallengePurpose::Login,
                    created_at: now,
                    label: None,
                });
                st.login_cid_queues.insert(cid, q);
            }
            assert_eq!(st.login_cid_queues.len(), MAX_LOGIN_CID_QUEUES);
        });

        // 3. New cookieless login/options MUST be refused with 503 Service Unavailable (NOT evicting!)
        let err = passkey_login_options(&ws, &conn, &ctx, "").unwrap_err();
        assert_eq!(err.status, 503);
        assert_eq!(err.code, "challenge_capacity_reached");
        assert!(err.retry_after_secs.is_some());

        // 4. Existing operator browser with its verified cookie STILL succeeds AND its original
        //    live challenge was NEVER evicted!
        assert!(passkey_login_options(&ws, &conn, &ctx, &op_cookie).is_ok());
        let consumed =
            consume_challenge(&ws, &op_ch_id, ChallengePurpose::Login, Some(&op_cid)).unwrap();
        assert_eq!(consumed.id, op_ch_id);

        // 5. Once one entry expires (both challenge AND rate-limit window), a new cookieless
        //    login/options is accepted again after pruning
        with_runtime_state(&ws, |st| {
            if let Some(q) = st.login_cid_queues.get_mut("live_fill_cid_000001") {
                let expired = Instant::now() - Duration::from_secs(CHALLENGE_TTL_SECS + 10);
                q.challenges.front_mut().unwrap().created_at = expired;
                q.options_hits.front_mut().unwrap().clone_from(&expired);
            }
        });
        assert!(passkey_login_options(&ws, &conn, &ctx, "").is_ok());

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn test_login_cid_map_full_preserves_rate_limit_only_entries_until_window_expires() {
        let tmp = std::env::temp_dir().join(format!(
            "peerswarm_auth_rl_cap_{}_{}",
            std::process::id(),
            random_hex(4)
        ));
        std::fs::create_dir_all(tmp.join("peerswarm.state/work")).unwrap();
        let cfg_str = "[project]\nname = \"test\"\nmaster = \"agy\"\n\n[dashboard]\npublic_origin = \"https://raptor.tailc49225.ts.net:7788\"\n";
        let ws = Workspace {
            repo_root: tmp.clone(),
            config_path: tmp.join("peerswarm.toml"),
            config: toml::from_str(cfg_str).unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: tmp.join("peerswarm.state"),
            work_dir: tmp.join("peerswarm.state/work"),
            db_path: tmp.join("peerswarm.state/work/peerswarm.db"),
            caches_dir: tmp.join("peerswarm.state/caches"),
            data_dir: tmp.join("peerswarm.state/work/data"),
            peers_dir: tmp.join("peerswarm.state/peers"),
            sessions_path: tmp.join("peerswarm.state/work/sessions.json"),
            swarm_log_path: tmp.join("peerswarm.state/work/swarm.log"),
        };
        let conn = crate::db::open_db(&ws.db_path).unwrap();
        conn.execute(
            "INSERT INTO operator_passkeys (id, label, credential_id, public_key_spki, public_key_sec1, sign_count, created_at)
             VALUES ('pk_rlcap1', 'Phone', 'cred-rlcap', 'spki', 'sec1', 0, '2026-11-29T00:00:00Z')",
            [],
        )
        .unwrap();
        let ctx = RequestOriginContext {
            cookie_mode: CookieMode::PublicHttps,
            host: "raptor.tailc49225.ts.net:7788".into(),
            origin: "https://raptor.tailc49225.ts.net:7788".into(),
            peer_ip: "127.0.0.1".into(),
            user_agent: "Safari".into(),
            device_label: "iPhone · Safari".into(),
            tailscale_login: None,
            tailscale_name: None,
        };

        // 1. Exhaust a browser's 20/min login/options quota, then clear its pending challenges
        //    so it has ZERO pending challenges but ACTIVE rate-limit history (Review #72 I1).
        let (_, rl_sc) = passkey_login_options(&ws, &conn, &ctx, "").unwrap();
        let rl_cookie = rl_sc.unwrap().split(';').next().unwrap().to_string();
        let rl_cid = extract_login_cid_cookie(&ws, &rl_cookie, CookieMode::PublicHttps)
            .unwrap()
            .to_string();
        for _ in 1..LOGIN_OPTIONS_MAX {
            assert!(passkey_login_options(&ws, &conn, &ctx, &rl_cookie).is_ok());
        }
        assert_eq!(
            passkey_login_options(&ws, &conn, &ctx, &rl_cookie)
                .unwrap_err()
                .status,
            429
        );
        with_runtime_state(&ws, |st| {
            let q = st.login_cid_queues.get_mut(&rl_cid).unwrap();
            q.challenges.clear();
            assert!(q.challenges.is_empty());
            assert_eq!(q.options_hits.len(), LOGIN_OPTIONS_MAX);

            // Fill remaining MAX_LOGIN_CID_QUEUES - 1 slots with live challenges
            let now = Instant::now();
            for i in 1..MAX_LOGIN_CID_QUEUES {
                let cid = format!("rl_fill_cid_{i:06}");
                let mut fq = LoginCidQueue::default();
                fq.options_hits.push_back(now);
                fq.challenges.push_back(PendingChallenge {
                    id: format!("ch_rl_fill_{i}"),
                    challenge_b64: "abc".into(),
                    purpose: ChallengePurpose::Login,
                    created_at: now,
                    label: None,
                });
                st.login_cid_queues.insert(cid, fq);
            }
            assert_eq!(st.login_cid_queues.len(), MAX_LOGIN_CID_QUEUES);
        });

        // 2. Map is full; the rate-limit-only entry MUST NOT be reclaimed -> new request gets 503!
        let err = passkey_login_options(&ws, &conn, &ctx, "").unwrap_err();
        assert_eq!(err.status, 503);
        assert_eq!(err.code, "challenge_capacity_reached");
        assert!(err.retry_after_secs.is_some());

        // And the rate-limited browser's 429 history MUST still be intact!
        assert_eq!(
            passkey_login_options(&ws, &conn, &ctx, &rl_cookie)
                .unwrap_err()
                .status,
            429
        );

        // 3. Once the rate-limit-only entry's 60s window expires, it IS pruned & reclaimed -> 200 OK!
        with_runtime_state(&ws, |st| {
            let expired = Instant::now() - Duration::from_secs(LOGIN_OPTIONS_WINDOW_SECS + 5);
            let q = st.login_cid_queues.get_mut(&rl_cid).unwrap();
            for ts in &mut q.options_hits {
                *ts = expired;
            }
        });
        assert!(passkey_login_options(&ws, &conn, &ctx, "").is_ok());
        let rl_pruned = with_runtime_state(&ws, |st| !st.login_cid_queues.contains_key(&rl_cid));
        assert!(rl_pruned, "expired rate-limit-only entry should have been reclaimed");

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
