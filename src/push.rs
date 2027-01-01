use crate::config::Workspace;
use crate::db::{append_swarm_log, open_existing_workspace_db};
use crate::models::now_iso;
use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes128Gcm, Nonce};
use anyhow::{bail, Context, Result};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use hkdf::Hkdf;
use p256::ecdh::EphemeralSecret;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use p256::elliptic_curve::sec1::ToEncodedPoint;
use p256::pkcs8::{DecodePrivateKey, EncodePrivateKey, LineEnding};
use p256::PublicKey;
use rand::rngs::OsRng;
use rand::RngCore;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperatorKeys {
    /// Base64url-encoded 65-byte uncompressed P-256 public key for PushManager.subscribe(applicationServerKey)
    pub vapid_public_key: String,
    /// PKCS#8 PEM-encoded P-256 private key for VAPID ES256 JWT signing
    pub vapid_private_pem: String,
    /// Bearer token (`X-Operator-Token`) required to authorize operator inbox replies & push subscriptions
    pub operator_token: String,
    /// VAPID subject claim (`mailto:...` or `https://...`)
    #[serde(default = "default_vapid_subject")]
    pub vapid_subject: String,
    /// Fixed random 16-byte WebAuthn operator user handle (base64url no-pad, 22 chars)
    #[serde(default)]
    pub webauthn_user_handle: String,
}

fn default_vapid_subject() -> String {
    // Apple APNs Web Push (`web.push.apple.com`) strictly rejects `.local`/`.localhost`/`.invalid`
    // in the VAPID `sub` claim with HTTP 403; use a valid HTTPS origin or public domain mailto.
    "https://github.com/tpurtell/peerswarm".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushSubscription {
    pub id: i64,
    pub endpoint: String,
    pub p256dh: String,
    pub auth: String,
    pub user_agent: String,
    pub created_at: String,
    pub last_sent_at: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PushDeliverySummary {
    pub attempted: usize,
    pub delivered: usize,
    pub expired_removed: usize,
    pub failed: usize,
    /// How many of `failed` broke off after the request may have been sent. Only the log shows them separately.
    #[serde(skip)]
    pub unclear: usize,
}

pub fn operator_keys_path(ws: &Workspace) -> PathBuf {
    ws.work_dir.join("operator_keys.json")
}

fn random_user_handle_b64() -> String {
    let mut handle = [0u8; 16];
    OsRng.fill_bytes(&mut handle);
    URL_SAFE_NO_PAD.encode(handle)
}

fn write_operator_keys(path: &std::path::Path, keys: &OperatorKeys) -> Result<()> {
    let parent = path
        .parent()
        .context("operator_keys.json path missing parent directory")?;
    std::fs::create_dir_all(parent)?;
    let body = serde_json::to_string_pretty(keys)?;

    // Atomic temp-file write with 0600 creation perms, fsync, and rename (Review #38 I3).
    // Never truncate operator_keys.json in place.
    let mut rnd = [0u8; 8];
    OsRng.fill_bytes(&mut rnd);
    let suffix: String = rnd.iter().map(|b| format!("{b:02x}")).collect();
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("operator_keys.json");
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{suffix}", std::process::id()));

    let write_res = (|| -> Result<()> {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts
            .open(&tmp_path)
            .with_context(|| format!("failed creating temp key file {}", tmp_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = f.set_permissions(std::fs::Permissions::from_mode(0o600));
        }
        f.write_all(body.as_bytes())
            .with_context(|| format!("failed writing temp key file {}", tmp_path.display()))?;
        f.sync_all()
            .with_context(|| format!("failed syncing temp key file {}", tmp_path.display()))?;
        drop(f);
        std::fs::rename(&tmp_path, path).with_context(|| {
            format!(
                "failed atomically renaming {} -> {}",
                tmp_path.display(),
                path.display()
            )
        })?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

/// Load or lazily generate VAPID P-256 keys + operator reply token + WebAuthn user handle (`0600` permissions).
/// Fails closed if an existing `operator_keys.json` cannot be read or parsed (never silently regenerates, Review #38 I3).
pub fn ensure_operator_keys(ws: &Workspace) -> Result<OperatorKeys> {
    let path = operator_keys_path(ws);
    match std::fs::read_to_string(&path) {
        Ok(raw) => {
            let mut keys: OperatorKeys = serde_json::from_str(&raw).with_context(|| {
                format!(
                    "refusing to regenerate corrupted {}; fix or remove it manually",
                    path.display()
                )
            })?;
            if keys.vapid_public_key.is_empty()
                || keys.vapid_private_pem.is_empty()
                || keys.operator_token.is_empty()
            {
                bail!(
                    "refusing to regenerate incomplete {} (missing required key fields)",
                    path.display()
                );
            }
            let mut changed = false;
            if keys.vapid_subject.ends_with(".local")
                || keys.vapid_subject.ends_with(".localhost")
                || keys.vapid_subject.ends_with(".invalid")
            {
                keys.vapid_subject = default_vapid_subject();
                changed = true;
            }
            if keys.webauthn_user_handle.trim().is_empty() {
                keys.webauthn_user_handle = random_user_handle_b64();
                changed = true;
            }
            if changed {
                write_operator_keys(&path, &keys)?;
            }
            return Ok(keys);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // File genuinely does not exist yet -> generate fresh keys once.
        }
        Err(e) => {
            return Err(anyhow::Error::new(e).context(format!(
                "failed reading existing {} (refusing to regenerate)",
                path.display()
            )));
        }
    }

    let signing = SigningKey::random(&mut OsRng);
    let pub_bytes = signing
        .verifying_key()
        .to_encoded_point(false)
        .as_bytes()
        .to_vec();
    let vapid_public_key = URL_SAFE_NO_PAD.encode(&pub_bytes);
    let vapid_private_pem = signing
        .to_pkcs8_pem(LineEnding::LF)
        .context("failed encoding VAPID private key")?
        .to_string();

    let mut tok_bytes = [0u8; 12];
    OsRng.fill_bytes(&mut tok_bytes);
    let operator_token: String = tok_bytes.iter().map(|b| format!("{b:02x}")).collect();

    let keys = OperatorKeys {
        vapid_public_key,
        vapid_private_pem,
        operator_token,
        vapid_subject: default_vapid_subject(),
        webauthn_user_handle: random_user_handle_b64(),
    };

    write_operator_keys(&path, &keys)?;
    Ok(keys)
}

/// Change the operator token (VAPID keys and passkeys stay), then lock: sign out every device and turn off all phone
/// alerts. The new token is saved first, so nobody can sign in with the old one after the lock. Nothing is undone or
/// tried again here. An error says whether the token changed, and never contains a token.
pub fn rotate_operator_token(ws: &Workspace, conn: &Connection) -> Result<(OperatorKeys, crate::auth::LockOutcome)> {
    let not_changed = "The operator token was not changed, and nothing was locked";
    let mut keys = ensure_operator_keys(ws).context(not_changed)?;
    let mut tok_bytes = [0u8; 12];
    OsRng.fill_bytes(&mut tok_bytes);
    keys.operator_token = tok_bytes.iter().map(|b| format!("{b:02x}")).collect();
    let path = operator_keys_path(ws);
    write_operator_keys(&path, &keys).context(not_changed)?;
    let locked = crate::auth::lock_all_sessions(conn, "token changed", None).context(
        "The new operator token is saved, but the lock wasn't confirmed: old sessions and phone alerts may still be active. \
         Run `peerswarm auth sessions --revoke-all` to lock. Run `peerswarm ask token` to see the new token",
    )?;
    Ok((keys, locked))
}

/// Adds or updates one subscription, inside the transaction that checked its request (see `auth::CheckedSubscribe`).
pub fn save_subscription(
    checked: &crate::auth::CheckedSubscribe<'_>,
    endpoint: &str,
    p256dh: &str,
    auth: &str,
    user_agent: &str,
) -> Result<PushSubscription> {
    let conn = checked.conn();
    let ep = endpoint.trim();
    if !ep.starts_with("https://") {
        bail!("push subscription endpoint must use https://");
    }
    let p256_bytes = URL_SAFE_NO_PAD
        .decode(p256dh.trim().trim_end_matches('='))
        .context("invalid base64url p256dh key")?;
    if p256_bytes.len() != 65 {
        bail!("invalid p256dh key length (expected 65 uncompressed bytes, got {})", p256_bytes.len());
    }
    let auth_bytes = URL_SAFE_NO_PAD
        .decode(auth.trim().trim_end_matches('='))
        .context("invalid base64url auth secret")?;
    if auth_bytes.len() != 16 {
        bail!("invalid auth secret length (expected 16 bytes, got {})", auth_bytes.len());
    }

    let now = now_iso();
    conn.execute(
        "INSERT INTO push_subscriptions (endpoint, p256dh, auth, user_agent, created_at, last_error)
         VALUES (?1, ?2, ?3, ?4, ?5, NULL)
         ON CONFLICT(endpoint) DO UPDATE SET
           p256dh = excluded.p256dh,
           auth = excluded.auth,
           user_agent = excluded.user_agent,
           last_error = NULL",
        params![
            ep,
            p256dh.trim().trim_end_matches('='),
            auth.trim().trim_end_matches('='),
            user_agent.trim(),
            now
        ],
    )?;

    conn.query_row(
        "SELECT id, endpoint, p256dh, auth, user_agent, created_at, last_sent_at, last_error
         FROM push_subscriptions WHERE endpoint = ?1",
        params![ep],
        |r| {
            Ok(PushSubscription {
                id: r.get(0)?,
                endpoint: r.get(1)?,
                p256dh: r.get(2)?,
                auth: r.get(3)?,
                user_agent: r.get(4)?,
                created_at: r.get(5)?,
                last_sent_at: r.get(6)?,
                last_error: r.get(7)?,
            })
        },
    )
    .context("failed loading saved push subscription")
}

/// Is this exact endpoint saved? Only the browser that owns it knows it, and nothing else is told.
pub fn is_subscribed(conn: &Connection, endpoint: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM push_subscriptions WHERE endpoint = ?1)",
        params![endpoint.trim()],
        |r| r.get(0),
    )?)
}

pub fn remove_subscription(conn: &Connection, endpoint: &str) -> Result<usize> {
    Ok(conn.execute(
        "DELETE FROM push_subscriptions WHERE endpoint = ?1",
        params![endpoint.trim()],
    )?)
}

pub fn list_subscriptions(conn: &Connection) -> Result<Vec<PushSubscription>> {
    let mut stmt = conn.prepare(
        "SELECT id, endpoint, p256dh, auth, user_agent, created_at, last_sent_at, last_error
         FROM push_subscriptions ORDER BY id DESC",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(PushSubscription {
            id: r.get(0)?,
            endpoint: r.get(1)?,
            p256dh: r.get(2)?,
            auth: r.get(3)?,
            user_agent: r.get(4)?,
            created_at: r.get(5)?,
            last_sent_at: r.get(6)?,
            last_error: r.get(7)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// RFC 8291 (`aes128gcm`) + RFC 8188 single-record payload encryption compatible with
/// Apple iOS Safari APNs Web Push (`web.push.apple.com`), FCM, and Mozilla Push.
pub fn encrypt_web_push_payload(
    ua_p256dh_b64: &str,
    auth_secret_b64: &str,
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    let ua_pub_bytes = URL_SAFE_NO_PAD
        .decode(ua_p256dh_b64.trim().trim_end_matches('='))
        .context("decode ua p256dh")?;
    let ua_pub = PublicKey::from_sec1_bytes(&ua_pub_bytes).context("parse ua P-256 public key")?;
    let auth_secret = URL_SAFE_NO_PAD
        .decode(auth_secret_b64.trim().trim_end_matches('='))
        .context("decode auth secret")?;
    if auth_secret.len() != 16 {
        bail!("auth secret must be 16 bytes");
    }

    let as_secret = EphemeralSecret::random(&mut OsRng);
    let as_pub_bytes = as_secret
        .public_key()
        .to_encoded_point(false)
        .as_bytes()
        .to_vec();
    let shared = as_secret.diffie_hellman(&ua_pub);

    let mut salt = [0u8; 16];
    OsRng.fill_bytes(&mut salt);

    // Step 1: IKM = HKDF-Expand(HKDF-Extract(auth_secret, ecdh_secret), "WebPush: info\0" || ua_pub || as_pub, 32)
    let hk_ikm = Hkdf::<Sha256>::new(Some(&auth_secret), shared.raw_secret_bytes());
    let mut key_info = Vec::with_capacity(14 + ua_pub_bytes.len() + as_pub_bytes.len());
    key_info.extend_from_slice(b"WebPush: info\0");
    key_info.extend_from_slice(&ua_pub_bytes);
    key_info.extend_from_slice(&as_pub_bytes);
    let mut ikm = [0u8; 32];
    hk_ikm
        .expand(&key_info, &mut ikm)
        .map_err(|_| anyhow::anyhow!("HKDF expand IKM failed"))?;

    // Step 2: CEK (16B) and Nonce (12B) from HKDF(salt, ikm)
    let hk_rec = Hkdf::<Sha256>::new(Some(&salt), &ikm);
    let mut cek = [0u8; 16];
    hk_rec
        .expand(b"Content-Encoding: aes128gcm\0", &mut cek)
        .map_err(|_| anyhow::anyhow!("HKDF expand CEK failed"))?;
    let mut nonce_bytes = [0u8; 12];
    hk_rec
        .expand(b"Content-Encoding: nonce\0", &mut nonce_bytes)
        .map_err(|_| anyhow::anyhow!("HKDF expand nonce failed"))?;

    // Step 3: Record plaintext = payload || 0x02 (RFC 8188 final record delimiter)
    let mut record = Vec::with_capacity(plaintext.len() + 1);
    record.extend_from_slice(plaintext);
    record.push(0x02);

    let cipher = Aes128Gcm::new_from_slice(&cek).context("init AES-128-GCM")?;
    let nonce = Nonce::from(nonce_bytes);
    let ciphertext = cipher
        .encrypt(&nonce, record.as_ref())
        .map_err(|_| anyhow::anyhow!("AES-128-GCM encryption failed"))?;

    // Step 4: RFC 8188 header: salt(16) || rs(4 BE=4096) || idlen(1=65) || as_pub(65) || ciphertext
    let mut body = Vec::with_capacity(16 + 4 + 1 + as_pub_bytes.len() + ciphertext.len());
    body.extend_from_slice(&salt);
    body.extend_from_slice(&4096u32.to_be_bytes());
    body.push(as_pub_bytes.len() as u8);
    body.extend_from_slice(&as_pub_bytes);
    body.extend_from_slice(&ciphertext);
    Ok(body)
}

/// Extract origin (`https://host[:port]`) for VAPID `aud` claim.
pub fn endpoint_audience(endpoint: &str) -> Result<String> {
    let after_scheme = endpoint
        .strip_prefix("https://")
        .ok_or_else(|| anyhow::anyhow!("endpoint must start with https://"))?;
    let authority = after_scheme.split('/').next().unwrap_or("");
    if authority.is_empty() {
        bail!("invalid push endpoint authority");
    }
    Ok(format!("https://{authority}"))
}

/// Build RFC 8292 VAPID `Authorization` header (`vapid t=<es256_jwt>, k=<pub>`).
pub fn build_vapid_auth_header(endpoint: &str, keys: &OperatorKeys) -> Result<String> {
    let aud = endpoint_audience(endpoint)?;
    let exp = chrono::Utc::now().timestamp() + 12 * 3600;
    let header_b64 = URL_SAFE_NO_PAD.encode(br#"{"typ":"JWT","alg":"ES256"}"#);
    let claims = serde_json::json!({
        "aud": aud,
        "exp": exp,
        "sub": keys.vapid_subject,
    });
    let claims_b64 = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
    let signing_input = format!("{header_b64}.{claims_b64}");

    let signing = SigningKey::from_pkcs8_pem(&keys.vapid_private_pem)
        .context("failed loading VAPID private key PEM")?;
    let sig: Signature = signing.sign(signing_input.as_bytes());
    // IEEE P1363 raw 64-byte (r || s) signature required by RFC 7515 ES256
    let sig_b64 = URL_SAFE_NO_PAD.encode(sig.to_bytes());

    Ok(format!("vapid t={signing_input}.{sig_b64}, k={}", keys.vapid_public_key))
}

/// Build deep-link Web Push JSON payload for an Operator Inbox ask (§4).
pub fn build_ask_push_payload(
    from_peer: &str,
    subject: &str,
    recommendation: Option<&str>,
    ask_id: i64,
) -> serde_json::Value {
    let title = format!("{from_peer} needs a decision");
    let mut body = subject.trim().to_string();
    if let Some(rec) = recommendation.map(str::trim).filter(|s| !s.is_empty()) {
        body.push_str(&format!(" — Rec: {rec}"));
    }
    serde_json::json!({
        "title": title,
        "body": body,
        "url": format!("/#ask/{ask_id}"),
        "tag": format!("peerswarm-ask-{ask_id}"),
        "ask_id": ask_id,
    })
}

/// Build deep-link Web Push JSON payload for an operator chat reply (§4).
/// The link opens that coordinator's thread at this message (`/#chat/<peer>/<message id>`).
pub fn build_chat_push_payload(from_peer: &str, preview: &str, message_id: i64) -> serde_json::Value {
    let clean: String = preview
        .replace('\r', " ")
        .replace('\n', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let is_colab_watchdog = clean.starts_with("[Colab Watchdog")
        || clean.starts_with("[Automated alert from PeerSwarm Colab Watchdog");
    let automated = crate::telemetry_cadence::source_of(&clean);
    let body = if clean.chars().count() > 140 {
        let cut: String = clean.chars().take(139).collect();
        format!("{}…", cut.trim_end())
    } else {
        clean
    };
    let title = if is_colab_watchdog {
        "Colab Watchdog (automated)".to_string()
    } else if let Some(src) = automated {
        src.push_title.to_string()
    } else {
        format!("{from_peer} replied")
    };
    serde_json::json!({
        "title": title,
        "body": body,
        "url": format!("/#chat/{from_peer}/{message_id}"),
        "tag": format!("peerswarm-chat-{from_peer}"),
    })
}

/// Build deep-link Web Push JSON payload for a GitHub Inbox v2 external event (#1696).
/// Applies secret redaction BEFORE truncation (#160) and strips bidi/control characters.
pub fn build_github_inbox_push_payload(
    ws: &Workspace,
    thread_id: &str,
    repo: &str,
    number: Option<i64>,
    author: &str,
    headline: &str,
) -> serde_json::Value {
    let clean_headline = crate::github_inbox::sanitize_display_text(ws, headline, 140);
    let clean_author = crate::github_inbox::sanitize_display_text(ws, author, 40);
    let label = match number {
        Some(n) => format!("{repo}#{n}"),
        None => repo.to_string(),
    };
    let title = if clean_author.is_empty() {
        format!("GitHub: {label}")
    } else {
        format!("GitHub: {label} ({clean_author})")
    };
    let body = if clean_headline.is_empty() {
        format!("New external activity on {label}")
    } else {
        clean_headline
    };
    serde_json::json!({
        "title": title,
        "body": body,
        "url": format!("/#gh-inbox/{thread_id}"),
        "tag": format!("peerswarm-gh-inbox-{thread_id}"),
    })
}

/// Deliver a Web Push JSON notification synchronously to all registered subscriptions.
pub fn send_push_to_all(
    ws: &Workspace,
    conn: &Connection,
    title: &str,
    body: &str,
    url: &str,
    tag: &str,
    ask_id: Option<i64>,
) -> Result<PushDeliverySummary> {
    let summary = send_to_devices(ws, conn, title, body, url, tag, ask_id, Arc::new(|_: &PushDeliverySummary| {}))?;
    log_summary(ws, &log_name(tag, ask_id), &summary, "");
    Ok(summary)
}

/// What the log calls an alert. Never its text, and never a tag as it is (sign-in tags have a session ID).
fn log_name(tag: &str, ask_id: Option<i64>) -> String {
    if let Some(id) = ask_id {
        return format!("ask #{id}");
    }
    ["gh-inbox", "chat", "asking", "budget", "storage", "auth", "test"]
        .into_iter()
        .find(|kind| tag.strip_prefix("peerswarm-").is_some_and(|rest| rest.starts_with(kind)))
        .unwrap_or("other")
        .to_string()
}

/// `accepted` means the push service took it, not that a phone showed it.
fn log_summary(ws: &Workspace, name: &str, s: &PushDeliverySummary, note: &str) {
    if s.attempted == 0 {
        return;
    }
    let failed = s.failed - s.unclear;
    let unknown = s.attempted.saturating_sub(s.delivered + s.expired_removed + failed);
    append_swarm_log(
        ws,
        if unknown > 0 { "WARN" } else { "INFO" },
        "push",
        &format!(
            "Web Push {name}: accepted={}/{} expired={} failed={failed} unknown={unknown}{note}",
            s.delivered, s.attempted, s.expired_removed
        ),
    );
}

#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
enum DeviceResult {
    Accepted,
    Expired,
    Failed(String),
    /// Broke off after the request may have been sent.
    Unclear(String),
}

fn post_to_device(ws: &Workspace, agent: &ureq::Agent, endpoint: &str, auth_hdr: &str, encrypted: &[u8]) -> DeviceResult {
    #[cfg(debug_assertions)]
    let test_url = plain_loopback_test_url(ws, endpoint);
    #[cfg(debug_assertions)]
    let endpoint = test_url.as_deref().unwrap_or(endpoint);
    #[cfg(not(debug_assertions))]
    let _ = ws;
    post_to_endpoint(agent, endpoint, auth_hdr, encrypted)
}

fn post_to_endpoint(agent: &ureq::Agent, endpoint: &str, auth_hdr: &str, encrypted: &[u8]) -> DeviceResult {
    let resp = agent
        .post(endpoint)
        .set("Authorization", auth_hdr)
        .set("TTL", "86400")
        .set("Urgency", "high")
        .set("Content-Encoding", "aes128gcm")
        .set("Content-Type", "application/octet-stream")
        .send_bytes(encrypted);
    match resp {
        Ok(r) if (200..300).contains(&r.status()) => DeviceResult::Accepted,
        Ok(r) if (300..400).contains(&r.status()) => {
            DeviceResult::Failed(format!("HTTP {} (redirect not followed)", r.status()))
        }
        Ok(r) => DeviceResult::Failed(format!("HTTP {}", r.status())),
        Err(ureq::Error::Status(404 | 410, _)) => DeviceResult::Expired,
        Err(ureq::Error::Status(code, resp)) => {
            let detail = resp.into_string().unwrap_or_default();
            DeviceResult::Failed(format!("HTTP {code}: {}", detail.trim()))
        }
        Err(e) if matches!(e.kind(), ureq::ErrorKind::Io | ureq::ErrorKind::BadStatus | ureq::ErrorKind::BadHeader) => {
            DeviceResult::Unclear(format!("{e}"))
        }
        Err(e) => DeviceResult::Failed(format!("{e}")),
    }
}

/// Debug builds only: tests that run the real CLI program can use plain HTTP. This needs test isolation, every path of
/// the workspace inside one private test folder, and a device whose address is a loopback IP. Redirects are disabled on
/// `device_agent()` for all push requests. Every other address, and every address in a release build, is checked as
/// usual.
#[cfg(debug_assertions)]
fn plain_loopback_test_url(ws: &Workspace, endpoint: &str) -> Option<String> {
    let on = std::env::var("PEERSWARM_TEST_PUSH_PLAIN_LOOPBACK").is_ok_and(|v| v == "1");
    if !on || !crate::tmux::is_private_test_workspace(ws) {
        return None;
    }
    let loopback = match url::Url::parse(endpoint).ok()?.host()? {
        url::Host::Ipv4(ip) => ip.is_loopback(),
        url::Host::Ipv6(ip) => ip.is_loopback(),
        url::Host::Domain(_) => false,
    };
    let rest = endpoint.strip_prefix("https://")?;
    loopback.then(|| format!("http://{rest}"))
}

fn device_agent() -> ureq::AgentBuilder {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(5))
        .timeout_read(Duration::from_secs(10))
        .timeout_write(Duration::from_secs(10))
        .redirects(0)
}

/// The most threads that all alerts together use to send to devices.
const MAX_DEVICE_THREADS: usize = 16;
static DEVICE_THREADS: AtomicUsize = AtomicUsize::new(0);

/// One of those threads. Dropping it lets another start.
struct DeviceThread;

impl DeviceThread {
    fn reserve() -> Option<Self> {
        DEVICE_THREADS
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| (n < MAX_DEVICE_THREADS).then_some(n + 1))
            .ok()
            .map(|_| Self)
    }
}

impl Drop for DeviceThread {
    fn drop(&mut self) {
        DEVICE_THREADS.fetch_sub(1, Ordering::SeqCst);
    }
}

type Progress = Arc<dyn Fn(&PushDeliverySummary) + Send + Sync>;

/// Send to the devices at the same time, so one slow device can't hold up another. If every shared thread is in use,
/// the alert's own thread sends to the next device itself, one at a time. Each result is counted and given to
/// `progress` by the thread that sent it, so waiting to save one result can't hold up another.
#[allow(clippy::too_many_arguments)]
fn send_to_devices(
    ws: &Workspace,
    conn: &Connection,
    title: &str,
    body: &str,
    url: &str,
    tag: &str,
    ask_id: Option<i64>,
    progress: Progress,
) -> Result<PushDeliverySummary> {
    let subs = list_subscriptions(conn)?;
    let summary = PushDeliverySummary {
        attempted: subs.len(),
        delivered: 0,
        expired_removed: 0,
        failed: 0,
        unclear: 0,
    };
    if subs.is_empty() {
        return Ok(summary);
    }
    let keys = ensure_operator_keys(ws)?;
    let mut payload_val = serde_json::json!({
        "title": title,
        "body": body,
        "url": url,
        "tag": tag,
    });
    if let Some(aid) = ask_id {
        payload_val["ask_id"] = serde_json::json!(aid);
    }
    let payload_json = payload_val.to_string();

    let agent = device_agent().build();

    progress(&summary);
    let summary = Arc::new(Mutex::new(summary));
    let (tx, rx) = std::sync::mpsc::channel();
    for sub in subs {
        let id = sub.id;
        let report = {
            let (tx, summary, progress) = (tx.clone(), Arc::clone(&summary), Arc::clone(&progress));
            move |result: DeviceResult| {
                let mut counts = summary.lock().unwrap_or_else(PoisonError::into_inner);
                match &result {
                    DeviceResult::Accepted => counts.delivered += 1,
                    DeviceResult::Expired => counts.expired_removed += 1,
                    DeviceResult::Failed(_) => counts.failed += 1,
                    DeviceResult::Unclear(_) => {
                        counts.failed += 1;
                        counts.unclear += 1;
                    }
                }
                progress(&counts);
                drop(counts);
                let _ = tx.send((id, result));
            }
        };
        let (ws, agent, keys, payload) = (ws.clone(), agent.clone(), keys.clone(), payload_json.clone());
        let send = move || match (
            encrypt_web_push_payload(&sub.p256dh, &sub.auth, payload.as_bytes()),
            build_vapid_auth_header(&sub.endpoint, &keys),
        ) {
            (Err(e), _) => DeviceResult::Failed(format!("encrypt error: {e}")),
            (_, Err(e)) => DeviceResult::Failed(format!("vapid error: {e}")),
            (Ok(encrypted), Ok(auth_hdr)) => post_to_device(&ws, &agent, &sub.endpoint, &auth_hdr, &encrypted),
        };
        let Some(thread) = DeviceThread::reserve() else {
            report(send());
            continue;
        };
        let report_error = report.clone();
        let started = std::thread::Builder::new().spawn(move || {
            let _thread = thread;
            report(send());
        });
        if let Err(e) = started {
            report_error(DeviceResult::Failed(format!("thread error: {e}")));
        }
    }
    drop(tx);

    for (id, result) in rx {
        let _ = match result {
            DeviceResult::Accepted => conn.execute(
                "UPDATE push_subscriptions SET last_sent_at = ?1, last_error = NULL WHERE id = ?2",
                params![now_iso(), id],
            ),
            DeviceResult::Expired => conn.execute("DELETE FROM push_subscriptions WHERE id = ?1", params![id]),
            DeviceResult::Failed(msg) | DeviceResult::Unclear(msg) => conn.execute(
                "UPDATE push_subscriptions SET last_error = ?1 WHERE id = ?2",
                params![msg, id],
            ),
        };
    }
    let counts = summary.lock().unwrap_or_else(PoisonError::into_inner).clone();
    Ok(counts)
}

/// Captured Web Push payload used by test fake push senders (zero live HTTP pushes in tests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedPush {
    pub repo_root: std::path::PathBuf,
    pub title: String,
    pub body: String,
    pub url: String,
    pub tag: String,
    pub ask_id: Option<i64>,
}

type PushHookFn = std::sync::Arc<dyn Fn(CapturedPush) -> Result<()> + Send + Sync>;

fn test_push_hook_slot() -> &'static std::sync::Mutex<Option<PushHookFn>> {
    static SLOT: std::sync::OnceLock<std::sync::Mutex<Option<PushHookFn>>> =
        std::sync::OnceLock::new();
    SLOT.get_or_init(|| std::sync::Mutex::new(None))
}

/// RAII guard that installs a process-local fake Web Push sender for tests (zero live pushes)
/// and automatically clears it on drop.
pub struct TestPushHookGuard;

impl Drop for TestPushHookGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = test_push_hook_slot().lock() {
            *slot = None;
        }
    }
}

/// Install a fake Web Push sender callback for tests. While active, `notify_async` invokes the
/// callback synchronously (logging errors to `swarm.log`) instead of spawning live network calls.
pub fn install_test_push_hook<F>(f: F) -> TestPushHookGuard
where
    F: Fn(CapturedPush) -> Result<()> + Send + Sync + 'static,
{
    if let Ok(mut slot) = test_push_hook_slot().lock() {
        *slot = Some(std::sync::Arc::new(f));
    }
    TestPushHookGuard
}

/// Alerts this process is still sending or logging.
#[derive(Clone)]
struct PendingPush {
    id: u64,
    ws: Workspace,
    name: String,
    /// None until the devices are known.
    sent: Option<PushDeliverySummary>,
    /// Its thread couldn't start, so nothing was sent. The next alert's thread or the wait before exit logs it.
    not_started: bool,
    /// Set by whoever logs the result, so it's logged at most once.
    logging: bool,
}

/// Hold this lock only for quick changes to the list, never while writing a log, a database or a socket.
static PENDING: Mutex<Vec<PendingPush>> = Mutex::new(Vec::new());
static PENDING_DONE: Condvar = Condvar::new();

fn pending() -> MutexGuard<'static, Vec<PendingPush>> {
    PENDING.lock().unwrap_or_else(PoisonError::into_inner)
}

fn remove_pending(id: u64) {
    pending().retain(|p| p.id != id);
    PENDING_DONE.notify_all();
}

/// Take every unlogged alert that `which` picks, so that only this caller logs them.
fn take_to_log(which: impl Fn(&PendingPush) -> bool) -> Vec<PendingPush> {
    let mut taken = Vec::new();
    for p in pending().iter_mut().filter(|p| !p.logging && which(p)) {
        p.logging = true;
        taken.push(p.clone());
    }
    taken
}

/// The error can include a path, so it isn't logged.
fn log_not_sent(p: &PendingPush) {
    append_swarm_log(&p.ws, "WARN", "push", &format!("Web Push {}: not sent, because it couldn't be set up", p.name));
}

/// Never call this on the command's own thread: it writes the log.
fn finish_pending(id: u64, result: Result<PushDeliverySummary>) {
    for p in take_to_log(|p| p.id == id || p.not_started) {
        match &result {
            Ok(summary) if p.id == id => log_summary(&p.ws, &p.name, summary, ""),
            _ => log_not_sent(&p),
        }
        remove_pending(p.id);
    }
}

/// The longest a CLI command waits for its alerts and their log lines, however many there are.
pub const EXIT_WAIT: Duration = Duration::from_secs(3);
/// The end of that wait, kept for logging results that still aren't known.
const EXIT_LOG_TIME: Duration = Duration::from_millis(250);

/// True when this process still has pending push alerts to finish or log before exit.
pub fn has_pending_before_exit() -> bool {
    !pending().is_empty()
}

/// Call once, just before a CLI command exits, when its work is saved and its output is printed. Waits only if this
/// process is still sending alerts, and never longer than `limit`. This thread only waits: it never writes a log. An
/// alert with no result near the end is logged as unknown if there's time. It isn't retried, because it may have been
/// sent.
pub fn wait_before_exit(limit: Duration) {
    let start = Instant::now();
    let wait_until = |end: Duration, done: fn(&PendingPush) -> bool| {
        let mut list = pending();
        while !list.iter().all(done) {
            let left = end.saturating_sub(start.elapsed());
            if left.is_zero() {
                break;
            }
            list = PENDING_DONE.wait_timeout(list, left).unwrap_or_else(PoisonError::into_inner).0;
        }
    };
    wait_until(limit.saturating_sub(EXIT_LOG_TIME), |p| p.not_started && !p.logging);
    let unfinished = take_to_log(|_| true);
    if !unfinished.is_empty() {
        let logger = std::thread::Builder::new().spawn(move || {
            for p in unfinished {
                let note = "; the command stopped waiting, and unknown results aren't retried";
                match &p.sent {
                    _ if p.not_started => log_not_sent(&p),
                    Some(sent) => log_summary(&p.ws, &p.name, sent, note),
                    None => append_swarm_log(&p.ws, "WARN", "push", &format!("Web Push {}: result unknown{note}", p.name)),
                }
                remove_pending(p.id);
            }
        });
        if logger.is_err() {
            return; // Nothing can write the log
        }
    }
    wait_until(limit, |_| false);
}

/// Send a Web Push on its own thread, so the caller never waits for it. A CLI command then gives its alerts a short,
/// limited time to finish before it exits (`wait_before_exit`).
///
/// The caller's saved message is NEVER rolled back or deleted if the push fails (Review #241 I1). Results are logged
/// to `swarm.log` and `push_subscriptions.last_error`, and are NOT retried.
pub fn notify_async(
    ws: &Workspace,
    title: String,
    body: String,
    url: String,
    tag: String,
    ask_id: Option<i64>,
) {
    notify_async_then(ws, title, body, url, tag, ask_id, |_| {});
}

/// `notify_async`, then `done` with the result, or None if it couldn't be sent at all. `done` never runs if this process
/// stops first, so until it does, the result isn't known.
pub fn notify_async_then(
    ws: &Workspace,
    title: String,
    body: String,
    url: String,
    tag: String,
    ask_id: Option<i64>,
    done: impl FnOnce(Option<&PushDeliverySummary>) + Send + 'static,
) {
    let hook = test_push_hook_slot()
        .lock()
        .ok()
        .and_then(|g| g.clone());
    if let Some(cb) = hook {
        let cap = CapturedPush {
            repo_root: ws.repo_root.clone(),
            title: title.clone(),
            body,
            url,
            tag,
            ask_id,
        };
        match cb(cap) {
            Ok(()) => done(Some(&PushDeliverySummary { attempted: 1, delivered: 1, expired_removed: 0, failed: 0, unclear: 0 })),
            Err(err) => {
                append_swarm_log(
                    ws,
                    "WARN",
                    "push",
                    &format!("Web Push '{title}' failed (test hook): {err:#}"),
                );
                done(None);
            }
        }
        return;
    }
    static NEXT_ID: AtomicU64 = AtomicU64::new(0);
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    pending().push(PendingPush { id, ws: ws.clone(), name: log_name(&tag, ask_id), sent: None, not_started: false, logging: false });
    let ws_c = ws.clone();
    let started = std::thread::Builder::new().spawn(move || {
        let result = open_existing_workspace_db(&ws_c).and_then(|conn| {
            send_to_devices(&ws_c, &conn, &title, &body, &url, &tag, ask_id, Arc::new(move |sent: &PushDeliverySummary| {
                if let Some(p) = pending().iter_mut().find(|p| p.id == id) {
                    p.sent = Some(sent.clone());
                }
            }))
        });
        let summary = result.as_ref().ok().cloned();
        finish_pending(id, result);
        done(summary.as_ref());
    });
    if started.is_err() {
        // This can be the command's own thread, so don't write the log here.
        if let Some(p) = pending().iter_mut().find(|p| p.id == id) {
            p.not_started = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_threads_are_limited_and_always_given_back() {
        let all = || (0..MAX_DEVICE_THREADS * 2).filter_map(|_| DeviceThread::reserve()).collect::<Vec<_>>();
        let held = all();
        assert_eq!(held.len(), MAX_DEVICE_THREADS);
        assert!(DeviceThread::reserve().is_none());
        drop(held);
        for _ in 0..MAX_DEVICE_THREADS * 2 {
            // A panic
            let thread = DeviceThread::reserve().expect("a panic must give its thread back");
            let panicked = std::thread::spawn(move || {
                let _thread = thread;
                panic!("example panic")
            });
            assert!(panicked.join().is_err());
            // A thread that can't start (no computer has room for this stack)
            let thread = DeviceThread::reserve().expect("a failed start must give its thread back");
            assert!(std::thread::Builder::new().stack_size(1 << 60).spawn(move || drop(thread)).is_err());
        }
        assert_eq!(all().len(), MAX_DEVICE_THREADS);
    }

    #[test]
    fn device_agent_never_follows_redirects_and_fails_send() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        fn read_http_request(stream: &mut std::net::TcpStream) -> Option<String> {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut data = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = stream.read(&mut buf).ok()?;
                if n == 0 {
                    return None;
                }
                data.extend_from_slice(&buf[..n]);
                let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let head = String::from_utf8_lossy(&data[..end]).to_string();
                let size = head
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length: ")
                            .and_then(|v| v.trim().parse::<usize>().ok())
                    })
                    .unwrap_or(0);
                if data.len() >= end + 4 + size {
                    return Some(head);
                }
            }
        }

        let target_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target_port = target_listener.local_addr().unwrap().port();
        let target_hits = Arc::new(AtomicUsize::new(0));
        let target_hits_c = Arc::clone(&target_hits);
        std::thread::spawn(move || {
            for mut stream in target_listener.incoming().flatten() {
                if read_http_request(&mut stream).is_some() {
                    target_hits_c.fetch_add(1, Ordering::SeqCst);
                    let _ = write!(
                        stream,
                        "HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                }
            }
        });

        let primary_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let primary_port = primary_listener.local_addr().unwrap().port();
        let primary_hits = Arc::new(AtomicUsize::new(0));
        let primary_hits_c = Arc::clone(&primary_hits);
        std::thread::spawn(move || {
            for mut stream in primary_listener.incoming().flatten() {
                let Some(head) = read_http_request(&mut stream) else {
                    continue;
                };
                primary_hits_c.fetch_add(1, Ordering::SeqCst);
                let path = head.split(' ').nth(1).unwrap_or("/");
                if let Some(code) = path.strip_prefix("/redirect/") {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 {code} Redirect\r\nLocation: http://127.0.0.1:{target_port}/followed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                } else {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                }
            }
        });

        let agent = device_agent().build();
        let ok_res = post_to_endpoint(
            &agent,
            &format!("http://127.0.0.1:{primary_port}/ok"),
            "vapid t=test, k=test",
            b"ciphertext",
        );
        assert_eq!(ok_res, DeviceResult::Accepted);

        for code in [301u16, 302, 303, 307, 308] {
            let res = post_to_endpoint(
                &agent,
                &format!("http://127.0.0.1:{primary_port}/redirect/{code}"),
                "vapid t=test, k=test",
                b"ciphertext",
            );
            assert_eq!(
                res,
                DeviceResult::Failed(format!("HTTP {code} (redirect not followed)")),
                "redirect HTTP {code} must fail without following"
            );
        }

        assert_eq!(primary_hits.load(Ordering::SeqCst), 6);
        assert_eq!(
            target_hits.load(Ordering::SeqCst),
            0,
            "push client must never follow any 3xx redirect"
        );
    }

    #[test]
    fn gh_inbox_push_tag_maps_to_gh_inbox_log_name() {
        assert_eq!(log_name("peerswarm-gh-inbox-123456", None), "gh-inbox");
    }
}
