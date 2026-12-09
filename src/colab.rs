use crate::config::Workspace;
use crate::db;
use crate::jobs::run_local_cmd_bounded;
use crate::mail;
use crate::models::now_iso;
use crate::proc_util::is_process_alive;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

pub(crate) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS colab_telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sampled_at TEXT NOT NULL,
    balance_cu REAL,
    usage_rate_cu_hr REAL,
    active_assignments INTEGER NOT NULL DEFAULT 0,
    sessions_json TEXT,
    error TEXT
);
CREATE INDEX IF NOT EXISTS idx_colab_telemetry_sampled
    ON colab_telemetry(sampled_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS colab_jobs (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    session_name TEXT NOT NULL UNIQUE,
    endpoint TEXT,
    config_path TEXT NOT NULL,
    gpu_type TEXT NOT NULL,
    high_mem INTEGER NOT NULL DEFAULT 0,
    cu_cap REAL NOT NULL,
    max_run_secs INTEGER NOT NULL,
    cu_start REAL,
    cu_end REAL,
    cu_spent REAL,
    state TEXT NOT NULL DEFAULT 'provisioning',
    stop_reason TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    ended_at TEXT,
    teardown_verified INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_colab_jobs_state
    ON colab_jobs(state, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_colab_jobs_session
    ON colab_jobs(session_name);

CREATE TABLE IF NOT EXISTS colab_orphan_seen (
    session_key TEXT PRIMARY KEY,
    session_name TEXT NOT NULL,
    endpoint TEXT,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    reaped_at TEXT
);
"#;

const MAX_TELEMETRY_ROWS: i64 = 2000;
const TELEMETRY_RETENTION_DAYS: i64 = 7;

// Bounded so worst-case teardown (2 * (stop + verify) + final usage + child kill grace)
// stays <= 65s, comfortably inside systemd's TimeoutStopSec=90s!
const CLI_QUERY_TIMEOUT_SECS: u64 = 12;
const CLI_STOP_TIMEOUT_SECS: u64 = 15;
const CLI_FINAL_USAGE_TIMEOUT_SECS: u64 = 8;
const STOP_VERIFY_MAX_ATTEMPTS: usize = 2;
const MAX_CONSECUTIVE_USAGE_FAILURES: u32 = 3;
const UNPROVEN_ALERT_COOLDOWN_SECS: i64 = 1800;

static COLAB_STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_colab_stop_signal(_sig: libc::c_int) {
    COLAB_STOP_REQUESTED.store(true, Ordering::SeqCst);
}

fn install_stop_signal_handlers() {
    COLAB_STOP_REQUESTED.store(false, Ordering::SeqCst);
    unsafe {
        libc::signal(
            libc::SIGTERM,
            handle_colab_stop_signal as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGINT,
            handle_colab_stop_signal as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGHUP,
            handle_colab_stop_signal as *const () as libc::sighandler_t,
        );
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColabUsage {
    pub balance_cu: f64,
    pub usage_rate_cu_hr: f64,
    pub active_assignments: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ColabSessionInfo {
    pub name: String,
    pub endpoint: String,
    pub hardware: String,
    pub shape: String,
    pub variant: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// True ONLY when `endpoint` is positively proven via `colab_jobs.endpoint` or an isolated
    /// `<state_dir>/work/colab/job-<id>/sessions.json` file. Never granted by name/prefix alone.
    #[serde(default)]
    pub swarm_owned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_job_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_path: Option<String>,
}

/// Persisted Colab job view. Note: `cu_spent` is a conservative account-wide compute-unit balance
/// delta (`max(0, cu_start - cu_end)`) bounded below by rate-estimated burn; when concurrent Colab
/// jobs overlap on the same account, it reflects total account burn during the job's window rather
/// than an isolated per-VM meter.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColabJobView {
    pub job_id: i64,
    pub job_name: String,
    pub peer_id: Option<String>,
    pub item_id: Option<i64>,
    pub job_status: String,
    pub session_name: String,
    pub endpoint: Option<String>,
    pub gpu_type: String,
    pub high_mem: bool,
    pub cu_cap: f64,
    pub max_run_secs: u64,
    pub cu_start: Option<f64>,
    pub cu_end: Option<f64>,
    /// Conservative account-wide balance delta over this job's lifetime (not isolated per-VM).
    /// `None` means spend is unknown (e.g. unverified teardown with no usable balance reading) — never treat as 0.
    pub cu_spent: Option<f64>,
    /// True ONLY for finished/ended jobs whose teardown is NOT verified (never true for in-flight running jobs).
    #[serde(default)]
    pub cu_spent_unverified: bool,
    /// True while the job is still in-flight (`provisioning`, `running`, `tearing_down`): spend is a live account estimate.
    #[serde(default)]
    pub cu_spent_is_running_estimate: bool,
    pub state: String,
    pub stop_reason: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
    pub teardown_verified: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColabOverview {
    pub enabled: bool,
    pub balance_cu: Option<f64>,
    pub usage_rate_cu_hr: Option<f64>,
    pub active_assignments: i64,
    pub max_concurrent_jobs: u32,
    pub warn_low_balance_cu: f64,
    pub low_balance: bool,
    pub default_gpu: String,
    pub last_sampled_at: Option<String>,
    pub sessions_sampled_at: Option<String>,
    pub error: Option<String>,
    pub active_sessions: Vec<ColabSessionInfo>,
    pub active_jobs: Vec<ColabJobView>,
    pub recent_jobs: Vec<ColabJobView>,
    pub total_cu_spent_24h: f64,
    pub total_cu_spent_30d: f64,
    #[serde(default)]
    pub unknown_spend_jobs_24h: usize,
    #[serde(default)]
    pub unknown_spend_jobs_30d: usize,
    #[serde(default)]
    pub unverified_spend_jobs_24h: usize,
    #[serde(default)]
    pub unverified_spend_jobs_30d: usize,
    #[serde(default)]
    pub running_estimate_jobs_24h: usize,
    #[serde(default)]
    pub running_estimate_jobs_30d: usize,
    pub unmanaged_sessions_count: usize,
    pub unverified_teardown_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColabReapEntry {
    pub session_name: String,
    pub endpoint: String,
    pub owned_job_id: Option<i64>,
    pub age_secs: i64,
    pub action: String,
    pub verified: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColabPollReport {
    pub sampled_at: String,
    pub usage: Option<ColabUsage>,
    pub sessions: Vec<ColabSessionInfo>,
    pub reaped: Vec<ColabReapEntry>,
    pub pending_orphans: Vec<ColabReapEntry>,
    pub unmanaged_sessions: Vec<ColabSessionInfo>,
    pub unproven_alerts: Vec<ColabSessionInfo>,
    #[serde(default)]
    pub external_alerts: Vec<ColabSessionInfo>,
    pub reconciled_absent_jobs: Vec<i64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SuperviseColabArgs {
    pub job_id: i64,
    pub provision_timeout_secs: u64,
    pub sync_in: Vec<String>,
    pub sync_out: Vec<String>,
    pub command: Vec<String>,
}

/// Sanitize a job slug for a Colab session name (`<prefix><job_id>-<slug>`, max 48 chars).
pub fn make_session_name(prefix: &str, job_id: i64, slug: &str) -> String {
    let clean_prefix = {
        let trimmed = prefix.trim();
        if trimmed.is_empty() {
            "ps-j"
        } else {
            trimmed
        }
    };
    let clean_slug: String = slug
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let clean_slug = clean_slug.trim_matches('-');
    let base = if clean_slug.is_empty() {
        format!("{clean_prefix}{job_id}")
    } else {
        format!("{clean_prefix}{job_id}-{clean_slug}")
    };
    if base.len() > 48 {
        base[..48].trim_end_matches('-').to_string()
    } else {
        base
    }
}

/// Isolated per-job `colab --config` session state path (`<state_dir>/work/colab/job-<id>/sessions.json`).
pub fn job_colab_config_path(ws: &Workspace, job_id: i64) -> PathBuf {
    ws.work_dir
        .join("colab")
        .join(format!("job-{job_id}"))
        .join("sessions.json")
}

/// Validate a `--sync-in` (`local:remote`) or `--sync-out` (`remote:local`) spec.
pub fn parse_sync_spec(spec: &str, flag_name: &str) -> Result<(String, String)> {
    let Some((left, right)) = spec.split_once(':') else {
        bail!("{flag_name} '{spec}' must have format SRC:DST");
    };
    let left = left.trim();
    let right = right.trim();
    if left.is_empty() || right.is_empty() {
        bail!("{flag_name} '{spec}' must have non-empty SRC and DST");
    }
    if left.contains('\0') || right.contains('\0') {
        bail!("{flag_name} '{spec}' contains NUL byte");
    }
    Ok((left.to_string(), right.to_string()))
}

fn ensure_private_dir(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir)
        .with_context(|| format!("failed creating colab state directory {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn extract_leading_f64(raw: &str) -> Option<f64> {
    let trimmed = raw.trim();
    let mut buf = String::new();
    for ch in trimmed.chars() {
        if ch.is_ascii_digit() || ch == '.' || (buf.is_empty() && (ch == '-' || ch == '+')) {
            buf.push(ch);
        } else if ch == ',' && !buf.is_empty() {
            continue;
        } else if !buf.is_empty() {
            break;
        }
    }
    if buf.is_empty() {
        return None;
    }
    buf.parse::<f64>().ok().filter(|v| v.is_finite())
}

fn extract_leading_i64(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    let mut buf = String::new();
    for ch in trimmed.chars() {
        if ch.is_ascii_digit() || (buf.is_empty() && (ch == '-' || ch == '+')) {
            buf.push(ch);
        } else if ch == ',' && !buf.is_empty() {
            continue;
        } else if !buf.is_empty() {
            break;
        }
    }
    if buf.is_empty() {
        return None;
    }
    buf.parse::<i64>().ok()
}

/// Parse stdout of `colab usage`:
/// ```text
/// Current balance: 5000.00 compute units
/// Usage rate: 0.00/hr
/// Active assignments: 0
/// ```
pub fn parse_colab_usage(stdout: &str) -> Result<ColabUsage> {
    let mut balance_cu: Option<f64> = None;
    let mut usage_rate_cu_hr: Option<f64> = None;
    let mut active_assignments: Option<i64> = None;

    for line in stdout.lines() {
        let trimmed = line.trim();
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("current balance:") {
            if let Some((_, rhs)) = trimmed.split_once(':') {
                balance_cu = extract_leading_f64(rhs);
            }
        } else if lower.starts_with("usage rate:") {
            if let Some((_, rhs)) = trimmed.split_once(':') {
                usage_rate_cu_hr = extract_leading_f64(rhs);
            }
        } else if lower.starts_with("active assignments:") {
            if let Some((_, rhs)) = trimmed.split_once(':') {
                active_assignments = extract_leading_i64(rhs);
            }
        }
    }

    let balance_cu = balance_cu
        .ok_or_else(|| anyhow::anyhow!("missing 'Current balance:' in colab usage output"))?;
    let usage_rate_cu_hr = usage_rate_cu_hr
        .ok_or_else(|| anyhow::anyhow!("missing 'Usage rate:' in colab usage output"))?;
    let active_assignments = active_assignments
        .ok_or_else(|| anyhow::anyhow!("missing 'Active assignments:' in colab usage output"))?;

    if active_assignments < 0 {
        bail!("negative active_assignments ({active_assignments}) in colab usage output");
    }

    Ok(ColabUsage {
        balance_cu,
        usage_rate_cu_hr,
        active_assignments,
    })
}

fn is_known_empty_sessions_marker(line: &str) -> bool {
    let norm = line.trim().to_ascii_lowercase();
    matches!(
        norm.as_str(),
        "[colab] no active sessions found on server."
            | "[colab] no active sessions."
            | "no active sessions found on server."
            | "no active sessions."
    )
}

fn is_known_colab_update_notice(line: &str) -> bool {
    let norm = line.trim().to_ascii_lowercase();
    norm.starts_with("[colab] a new version of colab cli is available:")
        || norm == "[colab] run 'colab update' to update."
        || norm.starts_with("[colab] to silence this check, set \"enable_update_check\": false")
}

/// Fail-closed parser for `colab sessions` stdout:
/// - Known harmless `colab-cli` version update notice lines are stripped first.
/// - Known empty marker (`[colab] No active sessions found on server.`) -> `Ok(vec![])`
/// - Valid session lines: `[name] endpoint | Hardware: G4 | Shape: STANDARD | Variant: GPU[ | Status: IDLE]`
///   (endpoint MUST be non-empty; every non-empty line MUST parse validly).
/// - Empty stdout (including notice-only output) or ANY unrecognized/malformed line -> `Err(...)` (NEVER silently returns empty!).
pub fn parse_colab_sessions(stdout: &str) -> Result<Vec<ColabSessionInfo>> {
    let lines: Vec<&str> = stdout
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !is_known_colab_update_notice(l))
        .collect();

    if lines.is_empty() {
        bail!("colab sessions returned empty output (expected session lines or empty marker)");
    }

    if lines.iter().all(|l| is_known_empty_sessions_marker(l)) {
        return Ok(Vec::new());
    }

    let mut out = Vec::new();
    for line in lines {
        if is_known_empty_sessions_marker(line) {
            bail!(
                "colab sessions output mixed empty marker with other output: '{}'",
                line
            );
        }
        if !line.starts_with('[') {
            bail!("unrecognized colab sessions line (missing '[name]'): '{line}'");
        }
        let Some(close_idx) = line.find(']') else {
            bail!("malformed colab sessions line (unclosed '['): '{line}'");
        };
        let name = line[1..close_idx].trim().to_string();
        if name.is_empty() || name.eq_ignore_ascii_case("colab") {
            bail!("unrecognized colab sessions banner/error line: '{line}'");
        }
        let rest = line[close_idx + 1..].trim();
        let mut segments = rest.split('|').map(str::trim);
        let endpoint = segments.next().unwrap_or("").trim().to_string();
        if endpoint.is_empty() || endpoint.contains(char::is_whitespace) {
            bail!("malformed colab sessions line (invalid endpoint): '{line}'");
        }
        let mut hardware = String::new();
        let mut shape = String::new();
        let mut variant = String::new();
        let mut status = None;

        for seg in segments {
            if seg.is_empty() {
                continue;
            }
            let Some((k, v)) = seg.split_once(':') else {
                bail!("malformed colab sessions metadata segment '{seg}' in line: '{line}'");
            };
            let val = v.trim().to_string();
            match k.trim().to_ascii_lowercase().as_str() {
                "hardware" => hardware = val,
                "shape" => shape = val,
                "variant" => variant = val,
                "status" => status = Some(val),
                _ => {}
            }
        }

        out.push(ColabSessionInfo {
            name,
            endpoint,
            hardware,
            shape,
            variant,
            status,
            swarm_owned: false,
            owned_job_id: None,
            config_path: None,
        });
    }
    Ok(out)
}

fn build_colab_args<'a>(config_path: Option<&'a Path>, sub_args: &[&'a str]) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(cfg) = config_path {
        args.push("--config".to_string());
        args.push(cfg.display().to_string());
    }
    for a in sub_args {
        args.push((*a).to_string());
    }
    args
}

/// OpenSSH target host used by `colab_cli` (`colab_cli/commands/ssh.py:_SSH_HOST`).
const COLAB_SSH_TARGET: &str = "root@colab-runtime";

/// Build the provider-supported `colab ssh --proxy-mode` OpenSSH `ProxyCommand` string with
/// every argument shell-quoted cleanly.
fn build_colab_proxy_command(
    colab_bin: &str,
    cfg_path: &Path,
    session_name: &str,
    identity_path: &Path,
) -> String {
    [
        colab_bin.to_string(),
        "--config".to_string(),
        cfg_path.display().to_string(),
        "ssh".to_string(),
        "--proxy-mode".to_string(),
        "-s".to_string(),
        session_name.to_string(),
        "-i".to_string(),
        identity_path.display().to_string(),
    ]
    .into_iter()
    .map(|arg| crate::tmux::shell_quote(&arg))
    .collect::<Vec<_>>()
    .join(" ")
}

/// Build the strict, hermetic OpenSSH policy flags for Colab execution (Item #51 / Review #203):
/// - `-F /dev/null` prevents inheriting `~/.ssh/config` or `/etc/ssh/ssh_config`
/// - `IdentitiesOnly=yes` + `IdentityAgent=none` + `-i <dedicated_key>` ensure ONLY the dedicated
///   Colab Ed25519 key is ever offered
/// - `ForwardAgent=no` + `ForwardX11=no` + `ClearAllForwardings=yes` block all forwarding
/// - `BatchMode=yes`, `StrictHostKeyChecking=no`, `UserKnownHostsFile=/dev/null`,
///   `GlobalKnownHostsFile=/dev/null`, `LogLevel=ERROR` keep non-interactive execution hermetic
/// - `ProxyCommand=<colab --config <cfg> ssh --proxy-mode -s <sess> -i <key>>` bridges stdio over
///   the official `colab_cli` WebSocket proxy.
fn build_colab_openssh_policy_args(proxy_command: &str, identity_path: &Path) -> Vec<String> {
    vec![
        "-F".into(),
        "/dev/null".into(),
        "-o".into(),
        "IdentitiesOnly=yes".into(),
        "-o".into(),
        "IdentityAgent=none".into(),
        "-o".into(),
        "ForwardAgent=no".into(),
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "StrictHostKeyChecking=no".into(),
        "-o".into(),
        "UserKnownHostsFile=/dev/null".into(),
        "-o".into(),
        "GlobalKnownHostsFile=/dev/null".into(),
        "-o".into(),
        "LogLevel=ERROR".into(),
        "-o".into(),
        format!("ProxyCommand={}", proxy_command.replace('%', "%%")),
        "-i".into(),
        identity_path.display().to_string(),
    ]
}

/// Build the complete direct OpenSSH `ssh` invocation for executing a command inside `/content`
/// on a provisioned Colab runtime over `colab ssh --proxy-mode`.
fn build_colab_openssh_args(
    colab_bin: &str,
    cfg_path: &Path,
    session_name: &str,
    identity_path: &Path,
    command: &[String],
) -> Vec<String> {
    let proxy_cmd = build_colab_proxy_command(colab_bin, cfg_path, session_name, identity_path);
    let mut exec_args = build_colab_openssh_policy_args(&proxy_cmd, identity_path);
    exec_args.push("-T".into());
    exec_args.push(COLAB_SSH_TARGET.into());
    let remote_line = if command.len() == 1 {
        command[0].clone()
    } else {
        command
            .iter()
            .map(|a| crate::tmux::shell_quote(a))
            .collect::<Vec<_>>()
            .join(" ")
    };
    exec_args.push(format!("cd /content 2>/dev/null; {remote_line}"));
    exec_args
}

/// Cryptographically verify that `key_path` is a usable, unencrypted Ed25519 private key whose
/// derived public key matches `pub_path` (type + key blob), without logging any key material
/// (Review #203 `[IMPORTANT]`).
fn verify_ed25519_keypair_crypto(key_path: &Path, pub_path: &Path) -> Result<()> {
    let out = Command::new("ssh-keygen")
        .args(["-y", "-P", "", "-f"])
        .arg(key_path)
        .stdin(Stdio::null())
        .output()
        .with_context(|| {
            format!(
                "failed executing `ssh-keygen -y` to validate Colab SSH keypair at {}",
                key_path.display()
            )
        })?;
    if !out.status.success() {
        bail!(
            "dedicated Colab SSH private key at {} is corrupted, unusable, or passphrase-encrypted (ssh-keygen -y exited {:?})",
            key_path.display(),
            out.status.code()
        );
    }
    let derived_str = std::str::from_utf8(&out.stdout).map_err(|_| {
        anyhow::anyhow!(
            "dedicated Colab SSH private key at {} produced non-UTF-8 public key output",
            key_path.display()
        )
    })?;
    let mut derived_parts = derived_str.trim().split_whitespace();
    let derived_type = derived_parts.next().unwrap_or("");
    let derived_blob = derived_parts.next().unwrap_or("");
    if derived_type != "ssh-ed25519" || derived_blob.is_empty() {
        bail!(
            "dedicated Colab SSH private key at {} is not a valid Ed25519 key (expected ssh-ed25519)",
            key_path.display()
        );
    }

    let pub_raw = std::fs::read_to_string(pub_path).with_context(|| {
        format!(
            "failed reading dedicated Colab SSH public key at {}",
            pub_path.display()
        )
    })?;
    // `colab_cli._resolve_pubkey` reads the entire `.pub` file trimmed and transmits it verbatim.
    // Enforce that the complete file is strictly ONE printable-ASCII (`0x20..=0x7e`) ssh-ed25519
    // record (allowing at most a single trailing `\n`), rejecting multi-line files, CRLF, tabs,
    // NUL/ESC, or any other control/non-ASCII characters before `colab new` can allocate a runtime.
    let pub_line = pub_raw.strip_suffix('\n').unwrap_or(&pub_raw);
    if pub_line.is_empty()
        || pub_line != pub_line.trim()
        || pub_line.bytes().any(|b| !(0x20..=0x7e).contains(&b))
    {
        bail!(
            "dedicated Colab SSH public key at {} must be a single printable ASCII ssh-ed25519 line without internal line breaks or control characters",
            pub_path.display()
        );
    }
    let mut pub_parts = pub_line.split(' ').filter(|s| !s.is_empty());
    let pub_type = pub_parts.next().unwrap_or("");
    let pub_blob = pub_parts.next().unwrap_or("");
    if pub_type != "ssh-ed25519" || pub_blob.is_empty() {
        bail!(
            "dedicated Colab SSH public key at {} is not a valid ssh-ed25519 public key",
            pub_path.display()
        );
    }
    if pub_blob != derived_blob {
        bail!(
            "dedicated Colab SSH public key at {} does not match private key at {}",
            pub_path.display(),
            key_path.display()
        );
    }
    Ok(())
}

/// Ensure a dedicated, workspace-isolated Ed25519 SSH keypair exists OUTSIDE `work/` at
/// `<state_dir>/secrets/colab/ssh_ed25519` (and `.pub`) for `colab ssh -i <key_path>`
/// (Item #51 / `#1701` security hardening).
///
/// Security invariants:
/// - Stored under `<state_dir>/secrets/colab/` (never inside `work/` where artifacts/logs live).
/// - Creates `secrets/` and `secrets/colab/` with `0700` permissions (never silently chmods
///   pre-existing unsafe dirs/keys).
/// - Fails closed if `secrets/`, `secrets/colab/`, `ssh_ed25519`, or `ssh_ed25519.pub` is a
///   symlink, owned by another UID (`st_uid != geteuid()`), or has unsafe permissions
///   (`mode & 0o077 != 0` on dirs/private key; `mode & 0o022 != 0` on `.pub`).
/// - Serializes concurrent Colab job launches with an exclusive `flock` on `ssh_ed25519.lock`
///   (`0600`) and runs child `ssh-keygen` under `umask(0o077)` into unique temp files before
///   atomic rename; never overwrites an existing partial keypair.
/// - NEVER reads or writes `~/.ssh/`, and never includes key material in errors or logs.
pub fn ensure_colab_ssh_identity(ws: &Workspace) -> Result<PathBuf> {
    let secrets_dir = ws.state_dir.join("secrets");
    let colab_dir = secrets_dir.join("colab");

    ensure_strict_private_dir(&secrets_dir, "Colab secrets dir")?;
    ensure_strict_private_dir(&colab_dir, "Colab SSH secrets dir")?;

    // Serialize concurrent Colab job launches creating the shared workspace Colab identity.
    let lock_path = colab_dir.join("ssh_ed25519.lock");
    let lock_file = {
        let mut opts = std::fs::OpenOptions::new();
        opts.create(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
            opts.custom_flags(libc::O_NOFOLLOW);
        }
        opts.open(&lock_path)
            .with_context(|| format!("failed opening Colab SSH key lock {}", lock_path.display()))?
    };
    verify_existing_file_strict(&lock_path, 0o077, "Colab SSH key lock")?;

    #[cfg(unix)]
    struct FlockGuard(std::fs::File);
    #[cfg(unix)]
    impl Drop for FlockGuard {
        fn drop(&mut self) {
            use std::os::unix::io::AsRawFd;
            unsafe {
                let _ = libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
            }
        }
    }
    #[cfg(unix)]
    let _lock_guard = {
        use std::os::unix::io::AsRawFd;
        let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX) };
        if rc != 0 {
            bail!(
                "failed locking {}: {}",
                lock_path.display(),
                std::io::Error::last_os_error()
            );
        }
        FlockGuard(lock_file)
    };
    #[cfg(not(unix))]
    let _lock_guard = lock_file;

    let key_path = colab_dir.join("ssh_ed25519");
    let pub_path = colab_dir.join("ssh_ed25519.pub");

    let key_state = inspect_key_file_strict(&key_path, 0o077, "Colab SSH private key")?;
    let pub_state = inspect_key_file_strict(&pub_path, 0o022, "Colab SSH public key")?;

    match (key_state, pub_state) {
        (KeyFileState::ValidNonEmpty, KeyFileState::ValidNonEmpty) => {
            verify_ed25519_keypair_crypto(&key_path, &pub_path)?;
            return Ok(key_path);
        }
        (KeyFileState::Missing, KeyFileState::Missing) => {}
        _ => {
            bail!(
                "refusing to overwrite incomplete/empty Colab SSH keypair at {} (remove incomplete files to regenerate)",
                key_path.display()
            );
        }
    }

    // Generate into unique temporary paths inside `colab_dir` under `umask(0o077)` and rename
    // atomically into place so concurrent readers never observe partial or world-readable files.
    let tmp_name = format!(
        "ssh_ed25519.tmp.{}.{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    );
    let tmp_key = colab_dir.join(&tmp_name);
    let tmp_pub = colab_dir.join(format!("{tmp_name}.pub"));
    struct TmpCleanup(PathBuf, PathBuf);
    impl Drop for TmpCleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
            let _ = std::fs::remove_file(&self.1);
        }
    }
    let _cleanup = TmpCleanup(tmp_key.clone(), tmp_pub.clone());

    let mut keygen_cmd = Command::new("ssh-keygen");
    keygen_cmd
        .args([
            "-q",
            "-t",
            "ed25519",
            "-N",
            "",
            "-C",
            "peerswarm-colab",
            "-f",
        ])
        .arg(&tmp_key)
        .stdin(Stdio::null());
    #[cfg(unix)]
    unsafe {
        keygen_cmd.pre_exec(|| {
            libc::umask(0o077);
            Ok(())
        });
    }
    let out = keygen_cmd
        .output()
        .context("failed executing `ssh-keygen` to create isolated Colab Ed25519 SSH keypair")?;
    if !out.status.success() {
        bail!(
            "`ssh-keygen` failed creating isolated Colab Ed25519 SSH keypair at {} (exit {:?})",
            key_path.display(),
            out.status.code()
        );
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp_key, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed setting 0600 permissions on {}", tmp_key.display()))?;
        std::fs::set_permissions(&tmp_pub, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed setting 0600 permissions on {}", tmp_pub.display()))?;
    }

    if inspect_key_file_strict(&tmp_key, 0o077, "generated Colab SSH private key")?
        != KeyFileState::ValidNonEmpty
        || inspect_key_file_strict(&tmp_pub, 0o022, "generated Colab SSH public key")?
            != KeyFileState::ValidNonEmpty
    {
        bail!(
            "`ssh-keygen` did not produce a valid non-empty keypair at {}",
            key_path.display()
        );
    }

    std::fs::rename(&tmp_pub, &pub_path).with_context(|| {
        format!(
            "failed installing Colab SSH public key at {}",
            pub_path.display()
        )
    })?;
    if let Err(err) = std::fs::rename(&tmp_key, &key_path) {
        let _ = std::fs::remove_file(&pub_path);
        return Err(err).with_context(|| {
            format!(
                "failed installing Colab SSH private key at {}",
                key_path.display()
            )
        });
    }

    // Final structural + cryptographic verification of installed keypair before returning.
    if inspect_key_file_strict(&key_path, 0o077, "Colab SSH private key")?
        != KeyFileState::ValidNonEmpty
        || inspect_key_file_strict(&pub_path, 0o022, "Colab SSH public key")?
            != KeyFileState::ValidNonEmpty
    {
        bail!(
            "installed Colab SSH keypair failed post-install validation at {}",
            key_path.display()
        );
    }
    verify_ed25519_keypair_crypto(&key_path, &pub_path)?;

    Ok(key_path)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyFileState {
    Missing,
    Empty,
    ValidNonEmpty,
}

fn ensure_strict_private_dir(dir: &Path, label: &str) -> Result<()> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                bail!("refusing symlinked or non-directory {label}: {}", dir.display());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let my_uid = unsafe { libc::geteuid() };
                if meta.uid() != my_uid {
                    bail!(
                        "refusing {label} {} owned by uid {} (expected {})",
                        dir.display(),
                        meta.uid(),
                        my_uid
                    );
                }
                let mode = meta.mode() & 0o7777;
                if (mode & 0o077) != 0 {
                    bail!(
                        "refusing {label} {} with unsafe permissions {:04o} (expected 0700)",
                        dir.display(),
                        mode
                    );
                }
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(dir) {
                Ok(()) => {}
                Err(ce) if ce.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(ce) => {
                    return Err(ce)
                        .with_context(|| format!("failed creating {label} {}", dir.display()));
                }
            }
            // Re-verify in case another process raced creation (or parent umask differed).
            let meta = std::fs::symlink_metadata(dir)
                .with_context(|| format!("failed inspecting {label} {}", dir.display()))?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                bail!("refusing symlinked or non-directory {label}: {}", dir.display());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::{MetadataExt, PermissionsExt};
                let my_uid = unsafe { libc::geteuid() };
                if meta.uid() != my_uid {
                    bail!(
                        "refusing {label} {} owned by uid {} (expected {})",
                        dir.display(),
                        meta.uid(),
                        my_uid
                    );
                }
                if (meta.mode() & 0o077) != 0 {
                    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
                        .with_context(|| {
                            format!("failed tightening permissions on {label} {}", dir.display())
                        })?;
                }
            }
            Ok(())
        }
        Err(e) => Err(e).with_context(|| format!("failed inspecting {label} {}", dir.display())),
    }
}

fn verify_existing_file_strict(path: &Path, forbidden_mask: u32, label: &str) -> Result<()> {
    let meta = std::fs::symlink_metadata(path)
        .with_context(|| format!("failed inspecting {label} {}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        bail!("refusing symlinked or non-regular {label}: {}", path.display());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let my_uid = unsafe { libc::geteuid() };
        if meta.uid() != my_uid {
            bail!(
                "refusing {label} {} owned by uid {} (expected {})",
                path.display(),
                meta.uid(),
                my_uid
            );
        }
        let mode = meta.mode() & 0o7777;
        if (mode & forbidden_mask) != 0 {
            bail!(
                "refusing {label} {} with unsafe permissions {:04o} (disallowed mask {:04o})",
                path.display(),
                mode,
                forbidden_mask
            );
        }
    }
    #[cfg(not(unix))]
    let _ = forbidden_mask;
    Ok(())
}

fn inspect_key_file_strict(path: &Path, forbidden_mask: u32, label: &str) -> Result<KeyFileState> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                bail!("refusing symlinked or non-regular {label}: {}", path.display());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let my_uid = unsafe { libc::geteuid() };
                if meta.uid() != my_uid {
                    bail!(
                        "refusing {label} {} owned by uid {} (expected {})",
                        path.display(),
                        meta.uid(),
                        my_uid
                    );
                }
                let mode = meta.mode() & 0o7777;
                if (mode & forbidden_mask) != 0 {
                    bail!(
                        "refusing {label} {} with unsafe permissions {:04o} (disallowed mask {:04o})",
                        path.display(),
                        mode,
                        forbidden_mask
                    );
                }
            }
            #[cfg(not(unix))]
            let _ = forbidden_mask;
            if meta.len() == 0 {
                Ok(KeyFileState::Empty)
            } else {
                Ok(KeyFileState::ValidNonEmpty)
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(KeyFileState::Missing),
        Err(e) => Err(e).with_context(|| format!("failed inspecting {label} {}", path.display())),
    }
}

fn run_colab_cmd(
    ws: &Workspace,
    config_path: Option<&Path>,
    sub_args: &[&str],
    timeout: Duration,
) -> Result<std::process::Output> {
    let bin = ws.config.colab.colab_bin.trim();
    if bin.is_empty() {
        bail!("[colab].colab_bin is empty");
    }
    let owned_args = build_colab_args(config_path, sub_args);
    let arg_refs: Vec<&str> = owned_args.iter().map(String::as_str).collect();
    let deadline = Instant::now() + timeout;
    run_local_cmd_bounded(bin, &arg_refs, Some(deadline)).ok_or_else(|| {
        anyhow::anyhow!(
            "colab command `{} {}` timed out after {}s or failed to spawn",
            bin,
            sub_args.join(" "),
            timeout.as_secs()
        )
    })
}

fn summarize_cmd_error(label: &str, out: &std::process::Output) -> anyhow::Error {
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let detail = if !stderr.is_empty() {
        stderr
    } else if !stdout.is_empty() {
        stdout
    } else {
        format!("exit code {:?}", out.status.code())
    };
    anyhow::anyhow!("{label} failed: {detail}")
}

/// Query `colab usage` using bounded pipe-safe execution.
pub fn query_colab_usage(
    ws: &Workspace,
    config_path: Option<&Path>,
    timeout: Duration,
) -> Result<ColabUsage> {
    let out = run_colab_cmd(ws, config_path, &["usage"], timeout)?;
    if !out.status.success() {
        return Err(summarize_cmd_error("colab usage", &out));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    parse_colab_usage(&stdout).with_context(|| {
        let stderr = String::from_utf8_lossy(&out.stderr);
        format!(
            "failed parsing colab usage output (stdout='{}', stderr='{}')",
            stdout.trim(),
            stderr.trim()
        )
    })
}

/// Query `colab sessions` using bounded pipe-safe execution (fail-closed parser).
pub fn query_colab_sessions(
    ws: &Workspace,
    config_path: Option<&Path>,
    timeout: Duration,
) -> Result<Vec<ColabSessionInfo>> {
    let out = run_colab_cmd(ws, config_path, &["sessions"], timeout)?;
    if !out.status.success() {
        return Err(summarize_cmd_error("colab sessions", &out));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    parse_colab_sessions(&stdout)
}

/// Read the server-assigned `endpoint` strictly for `session_name` from an isolated per-job
/// `sessions.json` file. Never falls back to another key.
pub fn read_endpoint_from_sessions_json(config_path: &Path, session_name: &str) -> Option<String> {
    let raw = std::fs::read_to_string(config_path).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let obj = val.as_object()?;
    obj.get(session_name)
        .and_then(|v| v.get("endpoint"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Build an authoritative map of durable swarm-owned endpoints -> `(session_name, job_id, config_path)`
/// strictly from CURRENT active or teardown-unverified `colab_jobs` rows (and their exact
/// per-job isolated `sessions.json` files). Historical `teardown_verified = 1` rows and arbitrary
/// `work/colab/*` subdirectories (e.g. `probe-*`) are NEVER included!
fn collect_durable_swarm_endpoints(
    conn: &Connection,
) -> HashMap<String, (String, i64, String)> {
    let mut by_endpoint: HashMap<String, (String, i64, String)> = HashMap::new();

    if let Ok(mut stmt) = conn.prepare(
        "SELECT job_id, session_name, endpoint, config_path
           FROM colab_jobs
          WHERE teardown_verified = 0
             OR state IN ('provisioning', 'running', 'tearing_down', 'teardown_unverified')
          ORDER BY job_id DESC
          LIMIT 1000",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
            ))
        }) {
            for row in rows.flatten() {
                let (job_id, sname, ep, cfg) = row;
                if let Some(ep_str) = ep.filter(|s| !s.trim().is_empty()) {
                    by_endpoint
                        .entry(ep_str)
                        .or_insert((sname.clone(), job_id, cfg.clone()));
                }
                let cfg_p = PathBuf::from(&cfg);
                if let Some(ep_str) = read_endpoint_from_sessions_json(&cfg_p, &sname) {
                    by_endpoint
                        .entry(ep_str)
                        .or_insert((sname, job_id, cfg));
                }
            }
        }
    }

    by_endpoint
}

/// Correlate raw server `colab sessions` entries strictly by **current durable endpoint proof**
/// (active or teardown-unverified `colab_jobs` rows + their exact isolated `sessions.json`).
/// NEVER grants `swarm_owned = true` from `session_prefix`, display name, historical verified
/// rows, or arbitrary `work/colab/` directories!
pub fn correlate_sessions(_ws: &Workspace, conn: &Connection, sessions: &mut [ColabSessionInfo]) {
    let by_endpoint = collect_durable_swarm_endpoints(conn);

    for s in sessions.iter_mut() {
        s.swarm_owned = false;
        s.owned_job_id = None;
        s.config_path = None;

        if !s.endpoint.is_empty() {
            if let Some((sname, jid, cfg)) = by_endpoint.get(&s.endpoint) {
                // Always bind to the job's authoritative isolated-config session name (never a
                // server display name that could diverge from `config_path`).
                s.name = sname.clone();
                s.owned_job_id = Some(*jid);
                s.config_path = Some(cfg.clone());
                s.swarm_owned = true;
            }
        }
    }
}

fn is_suspicious_unproven_session(ws: &Workspace, s: &ColabSessionInfo) -> bool {
    if s.swarm_owned {
        return false;
    }
    let prefix = ws.config.colab.session_prefix.trim();
    s.name == "?" || (!prefix.is_empty() && s.name.starts_with(prefix))
}

fn unknown_session_base_sig(s: &ColabSessionInfo) -> String {
    let ep = s.endpoint.trim();
    let name = s.name.trim();
    let hw = s.hardware.trim();
    let shape = s.shape.trim();
    let var = s.variant.trim();
    if !ep.is_empty() && ep != "?" && ep != "-" {
        format!("{ep}|{name}")
    } else {
        format!("noep|{name}|{hw}|{shape}|{var}")
    }
}

struct TargetAlertSpec<'a> {
    seen_key: &'a str,
    session_name: &'a str,
    endpoint: &'a str,
    sampled_at: &'a str,
    from_peer: &'a str,
    to_target: &'a str,
    kind: &'a str,
    subject: &'a str,
    body: &'a str,
    allow_nudge: bool,
    cooldown_secs: Option<i64>,
    existing_msg_subject_like: Option<&'a str>,
}

/// Format an operator-visible automated watchdog alert subject/body routed through the configured
/// master peer's chat thread (`op-<master>`) so TJ sees it in `load_operator_chat_overview`,
/// `load_chat_history`, unread count, and Web Push (`/ #chat/<master>`) while making unmistakably
/// clear it was emitted automatically by Colab Watchdog (not hand-written by the peer).
fn format_operator_watchdog_chat(master_peer: &str, subject: &str, body: &str) -> (String, String) {
    let op_subj = format!("[Colab Watchdog — automated] {subject}");
    let op_body = format!(
        "[Automated alert from PeerSwarm Colab Watchdog — routed via {master_peer} chat thread for operator visibility; not hand-written by {master_peer}]\n\n{body}"
    );
    (op_subj, op_body)
}

/// Deliver a single Colab alert/chat to one target (`master` or `operator`), recording the send in
/// `colab_orphan_seen.reaped_at` ONLY AFTER `mail::send_mail` succeeds (Review #234 I2, #241 I1).
///
/// Retry semantics:
/// - **Retried:** If `mail::send_mail` fails before committing the DB row, `reaped_at` stays unset
///   and the next poll retries both DB persistence and Web Push delivery.
/// - **Not retried by duplicating DB rows:** Once `mail::send_mail` commits the visible operator
///   chat message, `reaped_at` is recorded and the saved chat row stays in TJ's dashboard inbox &
///   unread count even if fire-and-forget `push::notify_async` later fails HTTP delivery (push
///   failures are logged to `swarm.log` and `push_subscriptions.last_error`).
/// - **Visibility guard:** `existing_msg_subject_like` checks BOTH `from_peer` and `to_peer`, so a
///   previously saved invisible `from_peer = 'watchdog'` row in `op-watchdog` is NEVER treated as
///   delivered to TJ's visible chat thread.
fn deliver_colab_alert_target(
    ws: &Workspace,
    conn: &Connection,
    spec: &TargetAlertSpec<'_>,
    dry_run: bool,
) -> bool {
    let prev_sent: Option<String> = conn
        .query_row(
            "SELECT reaped_at FROM colab_orphan_seen WHERE session_key = ?1",
            params![spec.seen_key],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .ok()
        .flatten()
        .flatten();

    let mut already_sent = match (prev_sent.as_deref(), spec.cooldown_secs) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(ts), Some(cd)) => parse_rfc3339_secs_ago(ts) < cd,
    };

    let _ = conn.execute(
        "INSERT INTO colab_orphan_seen (session_key, session_name, endpoint, first_seen_at, last_seen_at, reaped_at)
         VALUES (?1, ?2, ?3, ?4, ?4, NULL)
         ON CONFLICT(session_key) DO UPDATE SET
             session_name = excluded.session_name,
             endpoint = excluded.endpoint,
             last_seen_at = excluded.last_seen_at",
        params![spec.seen_key, spec.session_name, spec.endpoint, spec.sampled_at],
    );

    if !already_sent {
        if let Some(subj_like) = spec.existing_msg_subject_like {
            let recipient_peer = if spec.to_target == "master" {
                ws.config.project.master.as_str()
            } else {
                spec.to_target
            };
            let msg_exists = conn
                .query_row(
                    "SELECT 1 FROM messages WHERE from_peer = ?1 AND to_peer = ?2 AND kind = ?3 AND subject LIKE ?4 LIMIT 1",
                    params![spec.from_peer, recipient_peer, spec.kind, subj_like],
                    |_| Ok(true),
                )
                .optional()
                .ok()
                .flatten()
                .unwrap_or(false);
            if msg_exists {
                already_sent = true;
                let _ = conn.execute(
                    "UPDATE colab_orphan_seen SET reaped_at = COALESCE(reaped_at, ?1) WHERE session_key = ?2",
                    params![spec.sampled_at, spec.seen_key],
                );
            }
        }
    }

    if already_sent || dry_run {
        return false;
    }

    match mail::send_mail(
        ws,
        conn,
        mail::SendMailInput {
            from_peer: spec.from_peer,
            to_target: spec.to_target,
            kind: spec.kind,
            priority: "high",
            subject: spec.subject,
            body: spec.body,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: spec.allow_nudge,
        },
    ) {
        Ok(_) => {
            let now = now_iso();
            if let Err(err) = conn.execute(
                "UPDATE colab_orphan_seen SET reaped_at = ?1 WHERE session_key = ?2",
                params![now, spec.seen_key],
            ) {
                eprintln!(
                    "[peerswarm-colab] WARNING: alert sent to {} ({}) but failed recording sent state: {err:#}",
                    spec.to_target, spec.seen_key
                );
            }
            true
        }
        Err(err) => {
            eprintln!(
                "[peerswarm-colab] WARNING: failed sending {} alert to {} ({}): {err:#}; will retry next poll",
                spec.kind, spec.to_target, spec.seen_key
            );
            false
        }
    }
}

fn endpoint_present(sessions: &[ColabSessionInfo], endpoint: &str) -> bool {
    sessions
        .iter()
        .any(|s| !s.endpoint.is_empty() && s.endpoint == endpoint)
}

/// Verify that `config_path` (`sessions.json`) currently maps `session_name` to the exact
/// `expected_endpoint` before invoking `colab --config <cfg> stop -s <session_name>`.
fn verify_config_maps_to_endpoint(
    config_path: &Path,
    session_name: &str,
    expected_endpoint: &str,
) -> Result<()> {
    let actual = read_endpoint_from_sessions_json(config_path, session_name);
    match actual.as_deref() {
        Some(ep) if ep == expected_endpoint => Ok(()),
        Some(other) => bail!(
            "refusing `colab stop`: isolated config '{}' maps session '{}' to endpoint '{}', expected proven endpoint '{}'",
            config_path.display(),
            session_name,
            other,
            expected_endpoint
        ),
        None => bail!(
            "refusing `colab stop`: isolated config '{}' does not map session '{}' to proven endpoint '{}'",
            config_path.display(),
            session_name,
            expected_endpoint
        ),
    }
}

/// Stop a proven swarm-owned Colab session using its isolated `--config` file and VERIFY
/// via `colab sessions` that its exact `endpoint` is no longer present on the server.
/// Refuses to invoke `colab stop` unless `config_path` maps `session_name` to the exact proven
/// `endpoint`. Bounded to <= 2 attempts (<= ~55s worst case) inside `TimeoutStopSec=90s`.
pub fn stop_and_verify_proven_session(
    ws: &Workspace,
    config_path: &Path,
    session_name: &str,
    endpoint: &str,
) -> Result<bool> {
    if endpoint.trim().is_empty() {
        bail!("cannot verify teardown without a proven endpoint for session '{session_name}'");
    }
    // Strict pre-stop check: isolated config MUST currently map `session_name` -> exact `endpoint`!
    verify_config_maps_to_endpoint(config_path, session_name, endpoint)?;

    let mut last_err: Option<anyhow::Error> = None;
    let stop_timeout = Duration::from_secs(CLI_STOP_TIMEOUT_SECS);
    let query_timeout = Duration::from_secs(CLI_QUERY_TIMEOUT_SECS);

    for attempt in 1..=STOP_VERIFY_MAX_ATTEMPTS {
        if attempt > 1 {
            // Re-verify config before any retry: if a previous `colab stop` already removed the
            // entry from sessions.json, do NOT invoke `colab stop` again without exact mapping.
            verify_config_maps_to_endpoint(config_path, session_name, endpoint)?;
        }

        let stop_err = match run_colab_cmd(
            ws,
            Some(config_path),
            &["stop", "-s", session_name],
            stop_timeout,
        ) {
            Ok(out) if out.status.success() => None,
            Ok(out) => Some(summarize_cmd_error("colab stop", &out)),
            Err(err) => Some(err),
        };

        // Verify disappearance strictly by exact endpoint on the server (fail-closed parser!)
        match query_colab_sessions(ws, Some(config_path), query_timeout) {
            Ok(active) => {
                if !endpoint_present(&active, endpoint) {
                    return Ok(true);
                }
                last_err = Some(match stop_err {
                    Some(e) => anyhow::anyhow!(
                        "endpoint '{endpoint}' (session '{session_name}') still active after stop attempt {attempt}/{STOP_VERIFY_MAX_ATTEMPTS} ({e:#})"
                    ),
                    None => anyhow::anyhow!(
                        "endpoint '{endpoint}' (session '{session_name}') still active after stop attempt {attempt}/{STOP_VERIFY_MAX_ATTEMPTS}"
                    ),
                });
            }
            Err(err) => {
                last_err = Some(match stop_err {
                    Some(e) => anyhow::anyhow!("{e:#}; sessions verify also failed: {err:#}"),
                    None => err,
                });
            }
        }

        if attempt < STOP_VERIFY_MAX_ATTEMPTS {
            thread::sleep(Duration::from_millis(300));
        }
    }

    if let Some(err) = last_err {
        eprintln!(
            "[peerswarm-colab] WARNING: could not verify teardown of session '{session_name}' ({endpoint}): {err:#}"
        );
    }
    Ok(false)
}

/// Sidecar snapshot of active Colab assignment endpoints captured immediately BEFORE `colab new`
/// (stored next to `sessions.json` in `work/colab/job-<id>/pre_endpoints.json`; zero DB schema change).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PreProvisionEndpointsSnapshot {
    sampled_at: String,
    endpoints: Vec<String>,
}

fn pre_endpoints_path(config_path: &Path) -> PathBuf {
    config_path.with_file_name("pre_endpoints.json")
}

pub fn save_pre_endpoints(config_path: &Path, endpoints: &HashSet<String>) -> Result<()> {
    let path = pre_endpoints_path(config_path);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut sorted: Vec<String> = endpoints.iter().cloned().collect();
    sorted.sort();
    let snap = PreProvisionEndpointsSnapshot {
        sampled_at: now_iso(),
        endpoints: sorted,
    };
    let payload = serde_json::to_string_pretty(&snap)?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, payload)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

fn load_pre_endpoints(config_path: &Path) -> Option<HashSet<String>> {
    let path = pre_endpoints_path(config_path);
    let raw = std::fs::read_to_string(&path).ok()?;
    let snap: PreProvisionEndpointsSnapshot = serde_json::from_str(&raw).ok()?;
    Some(
        snap.endpoints
            .into_iter()
            .map(|e| e.trim().to_string())
            .filter(|e| !e.is_empty())
            .collect(),
    )
}

fn has_http_status_code(lower: &str, code: &str) -> bool {
    let patterns = [
        format!("http {code}"),
        format!("http/1.1 {code}"),
        format!("http/1.0 {code}"),
        format!("http/2 {code}"),
        format!("httperror: {code}"),
        format!("http error {code}"),
        format!("status {code}"),
        format!("status: {code}"),
        format!("status={code}"),
        format!("status code {code}"),
        format!("status code: {code}"),
        format!("status_code={code}"),
        format!("status_code: {code}"),
        format!("error {code}"),
        format!("code {code}"),
        format!("code: {code}"),
        format!("{code} service unavailable"),
        format!("{code} precondition failed"),
    ];
    patterns.iter().any(|p| {
        lower.match_indices(p).any(|(idx, _)| {
            let after = idx + p.len();
            !lower
                .as_bytes()
                .get(after)
                .is_some_and(|b| b.is_ascii_digit())
        })
    })
}

/// Classify explicit HTTP `503` / `412` provisioning rejections from `colab new` output so callers
/// see an actionable reason instead of an opaque `provision_failed` or `provision_timeout`.
/// Matches explicit HTTP status syntax or Colab's exact error text (never loose digits in IDs or
/// balances), and is NEVER used alone to skip the two-check absence verification (Review #234 NIT 1).
pub fn classify_provision_error(stdout: &str, stderr: &str) -> Option<&'static str> {
    let combined = format!("{stdout}\n{stderr}").to_ascii_lowercase();
    if has_http_status_code(&combined, "503")
        || combined.contains("service unavailable")
        || combined.contains("no backend available")
        || (combined.contains("unavailable") && combined.contains("capacity"))
    {
        return Some("provision_503_unavailable");
    }
    if has_http_status_code(&combined, "412")
        || combined.contains("precondition failed")
        || combined.contains("cannot assign")
    {
        return Some("provision_412_precondition");
    }
    None
}

fn find_unaccounted_sessions(
    ws: &Workspace,
    conn: &Connection,
    active: &mut [ColabSessionInfo],
    session_name: &str,
    pre_ref: Option<&HashSet<String>>,
) -> Vec<String> {
    correlate_sessions(ws, conn, active);
    active
        .iter()
        .filter(|s| !s.swarm_owned)
        .filter(|s| {
            // Any session carrying THIS job's exact session_name is always treated as potentially leaked.
            if !session_name.is_empty() && s.name == session_name {
                return true;
            }
            match pre_ref {
                // With a pre-provision snapshot, only endpoints that did NOT exist before `colab new`
                // can be a leak from this job's provisioning attempt (Fix 1).
                Some(pre) => s.endpoint.is_empty() || !pre.contains(&s.endpoint),
                // Without a pre-provision snapshot, fail closed on any unaccounted session.
                None => true,
            }
        })
        .map(|s| format!("[{}] {}", s.name, s.endpoint))
        .collect()
}

/// Fail-closed verification when provisioning was interrupted/failed BEFORE `endpoint` was written
/// to the isolated `sessions.json`. Never stops unrelated sessions; requires TWO clean `colab sessions`
/// checks separated by a fixed delay (`ws.config.colab.absent_recheck_delay_secs`, default 15s) to
/// lower the risk of missing a late-starting server session (Review #234 I4).
///
/// Returns `(verified, detail_or_note)`:
/// - When `verified == true`, `detail_or_note` carries an explicit caveat noting that the two-check
///   delay lowers late-start risk without proving no session can start later.
/// - When `verified == false`, `detail_or_note` describes the failure or newly-appeared session(s)
///   that might belong to this job.
fn verify_absent_without_endpoint(
    ws: &Workspace,
    conn: &Connection,
    config_path: &Path,
    session_name: &str,
    pre_existing_endpoints: Option<&HashSet<String>>,
) -> (bool, Option<String>) {
    verify_absent_without_endpoint_with_delay(
        ws,
        conn,
        config_path,
        session_name,
        pre_existing_endpoints,
        Duration::from_secs(ws.config.colab.effective_absent_recheck_delay_secs()),
    )
}

pub fn verify_absent_without_endpoint_with_delay(
    ws: &Workspace,
    conn: &Connection,
    config_path: &Path,
    session_name: &str,
    pre_existing_endpoints: Option<&HashSet<String>>,
    recheck_delay: Duration,
) -> (bool, Option<String>) {
    let query_timeout = Duration::from_secs(CLI_QUERY_TIMEOUT_SECS);
    let loaded_pre = if pre_existing_endpoints.is_none() {
        load_pre_endpoints(config_path)
    } else {
        None
    };
    let pre_ref = pre_existing_endpoints.or(loaded_pre.as_ref());

    // Two clean checks separated by `recheck_delay` (never skipped solely on error classification).
    for pass in 1..=2 {
        // Check if `sessions.json` acquired an endpoint right at the race boundary (or during delay).
        if let Some(ep) = read_endpoint_from_sessions_json(config_path, session_name) {
            let ok = stop_and_verify_proven_session(ws, config_path, session_name, &ep)
                .unwrap_or(false);
            return (
                ok,
                if ok {
                    None
                } else {
                    Some(format!(
                        "failed verifying teardown of raced endpoint {ep} (check {pass}/2)"
                    ))
                },
            );
        }

        // Query live server assignments; fail closed on ANY query/parse error!
        let mut active = match query_colab_sessions(ws, Some(config_path), query_timeout) {
            Ok(list) => list,
            Err(err) => {
                return (
                    false,
                    Some(format!(
                        "cannot rule out provisioning leak (check {pass}/2): colab sessions failed ({err:#})"
                    )),
                );
            }
        };

        if !active.is_empty() {
            let unaccounted =
                find_unaccounted_sessions(ws, conn, &mut active, session_name, pre_ref);
            if !unaccounted.is_empty() {
                let timing = if pass == 2 {
                    "appeared late between check 1 and check 2"
                } else {
                    "remained active on check 1"
                };
                return (
                    false,
                    Some(format!(
                        "provisioning ended before endpoint was recorded and new/unaccounted assignment(s) {timing} (might be ours): {}",
                        unaccounted.join(", ")
                    )),
                );
            }
        }

        if pass == 1 && !recheck_delay.is_zero() {
            thread::sleep(recheck_delay);
        }
    }

    (
        true,
        Some(format!(
            "two clean `colab sessions` checks separated by {}s found no new or matching session; this delay lowers late-start risk but does not prove no session can start later",
            recheck_delay.as_secs()
        )),
    )
}

/// Stop and verify a Colab job's session directly from the DB record (used by `peerswarm job stop`).
/// Returns `Ok(true)` iff remote absence is positively verified; `Ok(false)` marks the job
/// `teardown_unverified` (holding its concurrency slot) so the caller can surface the error!
pub fn stop_and_verify_job_session(ws: &Workspace, conn: &Connection, job_id: i64) -> Result<bool> {
    let row: Option<(String, Option<String>, String, i64)> = conn
        .query_row(
            "SELECT session_name, endpoint, config_path, teardown_verified
               FROM colab_jobs
              WHERE job_id = ?1",
            params![job_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((session_name, mut endpoint, config_path, already_verified)) = row else {
        return Ok(true);
    };
    if already_verified != 0 {
        return Ok(true);
    }
    let cfg_path = PathBuf::from(&config_path);
    if endpoint.as_deref().map(str::trim).unwrap_or("").is_empty() {
        endpoint = read_endpoint_from_sessions_json(&cfg_path, &session_name);
    }

    let mut stop_refusal: Option<anyhow::Error> = None;
    let (verified, _note) = match endpoint.as_deref().map(str::trim).filter(|e| !e.is_empty()) {
        Some(ep) => match stop_and_verify_proven_session(ws, &cfg_path, &session_name, ep) {
            Ok(ok) => (ok, None),
            Err(err) => {
                stop_refusal = Some(err);
                (false, None)
            }
        },
        None => verify_absent_without_endpoint(ws, conn, &cfg_path, &session_name, None),
    };

    let now = now_iso();
    if verified {
        let _ = conn.execute(
            "UPDATE colab_jobs
                SET endpoint = COALESCE(?1, endpoint),
                    state = CASE WHEN state IN ('provisioning', 'running', 'tearing_down', 'teardown_unverified') THEN 'stopped' ELSE state END,
                    stop_reason = COALESCE(stop_reason, 'job_stop'),
                    ended_at = COALESCE(ended_at, ?2),
                    teardown_verified = 1
              WHERE job_id = ?3",
            params![endpoint, now, job_id],
        );
    } else {
        let _ = conn.execute(
            "UPDATE colab_jobs
                SET endpoint = COALESCE(?1, endpoint),
                    state = 'teardown_unverified',
                    stop_reason = COALESCE(stop_reason, 'job_stop'),
                    ended_at = COALESCE(ended_at, ?2),
                    teardown_verified = 0
              WHERE job_id = ?3",
            params![endpoint, now, job_id],
        );
    }
    if let Some(err) = stop_refusal {
        return Err(err);
    }
    Ok(verified)
}

/// Persist a Colab telemetry snapshot and prune old history (>7 days or >2000 rows).
/// Passing `sessions = None` records a usage-only snapshot (`sessions_json = NULL`) so the
/// dashboard preserves the last full `colab sessions` list between full polls.
pub fn record_telemetry(
    conn: &Connection,
    sampled_at: &str,
    usage: Option<&ColabUsage>,
    sessions: Option<&[ColabSessionInfo]>,
    error: Option<&str>,
) -> Result<i64> {
    let sessions_json: Option<String> = match sessions {
        Some(s) => Some(serde_json::to_string(s)?),
        None => None,
    };
    let balance_cu = usage.map(|u| u.balance_cu);
    let usage_rate = usage.map(|u| u.usage_rate_cu_hr);
    let active_assignments = usage
        .map(|u| u.active_assignments)
        .or_else(|| sessions.map(|s| s.len() as i64))
        .unwrap_or(0);

    conn.execute(
        "INSERT INTO colab_telemetry
            (sampled_at, balance_cu, usage_rate_cu_hr, active_assignments, sessions_json, error)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            sampled_at,
            balance_cu,
            usage_rate,
            active_assignments,
            sessions_json,
            error
        ],
    )?;
    let id = conn.last_insert_rowid();

    let cutoff = (Utc::now() - ChronoDuration::days(TELEMETRY_RETENTION_DAYS)).to_rfc3339();
    let _ = conn.execute(
        "DELETE FROM colab_telemetry WHERE sampled_at < ?1",
        params![cutoff],
    );
    let _ = conn.execute(
        "DELETE FROM colab_telemetry
          WHERE id NOT IN (
              SELECT id FROM colab_telemetry ORDER BY id DESC LIMIT ?1
          )",
        params![MAX_TELEMETRY_ROWS],
    );
    Ok(id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GuardAbort {
    Signal,
    MaxRun,
    CuCap,
    TelemetryUnavailable,
}

impl GuardAbort {
    fn exit_code(self) -> i32 {
        match self {
            GuardAbort::Signal => 143,
            GuardAbort::MaxRun => 124,
            GuardAbort::CuCap => 125,
            GuardAbort::TelemetryUnavailable => 127,
        }
    }

    fn reason(self) -> &'static str {
        match self {
            GuardAbort::Signal => "signal",
            GuardAbort::MaxRun => "max_run_exceeded",
            GuardAbort::CuCap => "cu_cap_exceeded",
            GuardAbort::TelemetryUnavailable => "telemetry_unavailable",
        }
    }

    fn final_state(self) -> &'static str {
        match self {
            GuardAbort::TelemetryUnavailable => "failed",
            GuardAbort::Signal | GuardAbort::MaxRun | GuardAbort::CuCap => "stopped",
        }
    }
}

struct BilledGuardState {
    job_id: i64,
    session_name: String,
    cfg_path: PathBuf,
    cu_cap: f64,
    cu_start: Option<f64>,
    live_cu_spent: f64,
    billed_started: Instant,
    max_run_deadline: Instant,
    monitor_interval: Duration,
    stale_limit: Duration,
    next_cu_check: Instant,
    last_usage_ok: Instant,
    consecutive_usage_failures: u32,
    post_alloc: bool,
    had_post_alloc_usage_sample: bool,
}

impl BilledGuardState {
    fn new(
        ws: &Workspace,
        job_id: i64,
        session_name: String,
        cfg_path: PathBuf,
        cu_cap: f64,
        cu_start: Option<f64>,
        max_run_secs: u64,
    ) -> Self {
        let now = Instant::now();
        let monitor_secs = ws.config.colab.monitor_poll_secs.max(1);
        let stale_secs = (monitor_secs.saturating_mul(2)).max(90);
        Self {
            job_id,
            session_name,
            cfg_path,
            cu_cap,
            cu_start,
            live_cu_spent: 0.0,
            billed_started: now,
            max_run_deadline: now + Duration::from_secs(max_run_secs.max(1)),
            monitor_interval: Duration::from_secs(monitor_secs),
            stale_limit: Duration::from_secs(stale_secs),
            next_cu_check: now + Duration::from_secs(monitor_secs),
            last_usage_ok: now,
            consecutive_usage_failures: 0,
            post_alloc: false,
            had_post_alloc_usage_sample: false,
        }
    }

    fn check_now(&mut self, ws: &Workspace, conn: &Connection, force_usage_poll: bool) -> Option<GuardAbort> {
        if COLAB_STOP_REQUESTED.load(Ordering::SeqCst) {
            return Some(GuardAbort::Signal);
        }
        let now = Instant::now();
        if now >= self.max_run_deadline {
            return Some(GuardAbort::MaxRun);
        }
        if !force_usage_poll && now < self.next_cu_check {
            return None;
        }
        self.next_cu_check = now + self.monitor_interval;

        let remaining = self.max_run_deadline.saturating_duration_since(Instant::now());
        let query_timeout = Duration::from_secs(CLI_QUERY_TIMEOUT_SECS)
            .min(remaining.max(Duration::from_secs(1)));

        match query_colab_usage(ws, Some(&self.cfg_path), query_timeout) {
            Ok(u) => {
                self.consecutive_usage_failures = 0;
                self.last_usage_ok = Instant::now();
                if self.post_alloc {
                    self.had_post_alloc_usage_sample = true;
                }
                // Usage-only snapshot: sessions = None preserves last full `colab sessions` list!
                let _ = record_telemetry(conn, &now_iso(), Some(&u), None, None);
                if self.cu_start.is_none() {
                    self.cu_start = Some(u.balance_cu);
                    let _ = conn.execute(
                        "UPDATE colab_jobs SET cu_start = ?1 WHERE job_id = ?2",
                        params![u.balance_cu, self.job_id],
                    );
                }
                // Fix 2: Only attribute account-level CU burn once this job has actually acquired
                // a runtime (`post_alloc == true`); never charge unrelated background CU/hr burn
                // from pre-existing external sessions during provisioning before an endpoint exists!
                if !self.post_alloc {
                    return None;
                }
                let elapsed_hrs = self.billed_started.elapsed().as_secs_f64() / 3600.0;
                let balance_drop = self
                    .cu_start
                    .map(|s| (s - u.balance_cu).max(0.0))
                    .unwrap_or(0.0);
                let rate_est = (u.usage_rate_cu_hr.max(0.0)
                    / u.active_assignments.max(1) as f64)
                    * elapsed_hrs;
                self.live_cu_spent = self.live_cu_spent.max(balance_drop).max(rate_est);
                let _ = conn.execute(
                    "UPDATE colab_jobs SET cu_spent = ?1 WHERE job_id = ?2",
                    params![self.live_cu_spent, self.job_id],
                );
                if self.live_cu_spent >= self.cu_cap {
                    eprintln!(
                        "[peerswarm-colab] CU cap exceeded (account_delta_est={:.2} >= cap={:.2}); terminating job and stopping session '{}'",
                        self.live_cu_spent, self.cu_cap, self.session_name
                    );
                    return Some(GuardAbort::CuCap);
                }
                None
            }
            Err(err) => {
                self.consecutive_usage_failures += 1;
                let err_str = format!("usage: {err:#}");
                let _ = record_telemetry(conn, &now_iso(), None, None, Some(&err_str));
                eprintln!(
                    "[peerswarm-colab] WARNING: colab usage poll failed ({}/{}) for job #{}: {err:#}",
                    self.consecutive_usage_failures, MAX_CONSECUTIVE_USAGE_FAILURES, self.job_id
                );
                if self.consecutive_usage_failures >= MAX_CONSECUTIVE_USAGE_FAILURES
                    || self.last_usage_ok.elapsed() >= self.stale_limit
                {
                    eprintln!(
                        "[peerswarm-colab] telemetry unavailable (failures={}, stale={}s); failing closed and tearing down session '{}'",
                        self.consecutive_usage_failures,
                        self.last_usage_ok.elapsed().as_secs(),
                        self.session_name
                    );
                    return Some(GuardAbort::TelemetryUnavailable);
                }
                None
            }
        }
    }
}

fn spawn_and_wait_provision(
    ws: &Workspace,
    conn: &Connection,
    guard: &mut BilledGuardState,
    program: &str,
    args: &[&str],
    deadline: Instant,
) -> Result<(Option<std::process::ExitStatus>, String, String, bool, Option<GuardAbort>)> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed spawning `{program}`"))?;
    let pgid = child.id() as i32;

    let stdout_handle = child.stdout.take().map(|mut pipe| {
        thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut pipe, &mut buf);
            buf
        })
    });
    let stderr_handle = child.stderr.take().map(|mut pipe| {
        thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut pipe, &mut buf);
            buf
        })
    });

    let mut timed_out = false;
    let mut aborted: Option<GuardAbort> = None;
    let status = loop {
        if let Ok(Some(st)) = child.try_wait() {
            break Some(st);
        }
        // Poll signal, --max-run, --cu-cap, and usage telemetry health DURING provisioning too!
        if let Some(ab) = guard.check_now(ws, conn, false) {
            aborted = Some(ab);
            terminate_pgroup(pgid, &mut child, Duration::from_secs(3));
            break child.try_wait().ok().flatten();
        }
        if Instant::now() >= deadline {
            timed_out = true;
            terminate_pgroup(pgid, &mut child, Duration::from_secs(3));
            break child.try_wait().ok().flatten();
        }
        thread::sleep(Duration::from_millis(100));
    };

    let stdout = stdout_handle
        .and_then(|h| h.join().ok())
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .unwrap_or_default();
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .unwrap_or_default();

    Ok((status, stdout, stderr, timed_out, aborted))
}

/// Run a billed Colab phase (`upload`, `ssh`, or `download`) while continuously enforcing
/// `SIGTERM`, `--max-run` wall-clock deadline, `--cu-cap`, and usage telemetry availability.
fn spawn_and_wait_billed(
    ws: &Workspace,
    conn: &Connection,
    guard: &mut BilledGuardState,
    program: &str,
    args: &[&str],
    inherit_stdio: bool,
    strip_ssh_agent: bool,
) -> Result<(Option<std::process::ExitStatus>, String, String, Option<GuardAbort>)> {
    if let Some(abort) = guard.check_now(ws, conn, false) {
        return Ok((None, String::new(), String::new(), Some(abort)));
    }

    let mut cmd = Command::new(program);
    cmd.args(args).stdin(Stdio::null());
    if strip_ssh_agent {
        // Item #51 / Review #203: defense-in-depth alongside OpenSSH `-F /dev/null` +
        // `IdentitiesOnly=yes` + `IdentityAgent=none` + `ForwardAgent=no` — also strip host agent
        // env vars on the isolated `ssh` subprocess and its `colab ssh --proxy-mode` child.
        cmd.env_remove("SSH_AUTH_SOCK").env_remove("SSH_AGENT_PID");
    }
    if inherit_stdio {
        cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
    } else {
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    }
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed spawning `{program}`"))?;
    let pgid = child.id() as i32;

    let stdout_handle = child.stdout.take().map(|mut pipe| {
        thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut pipe, &mut buf);
            buf
        })
    });
    let stderr_handle = child.stderr.take().map(|mut pipe| {
        thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = std::io::Read::read_to_end(&mut pipe, &mut buf);
            buf
        })
    });

    let mut aborted: Option<GuardAbort> = None;
    let status = loop {
        if let Ok(Some(st)) = child.try_wait() {
            break Some(st);
        }
        if let Some(abort) = guard.check_now(ws, conn, false) {
            aborted = Some(abort);
            terminate_pgroup(pgid, &mut child, Duration::from_secs(3));
            break child.try_wait().ok().flatten();
        }
        thread::sleep(Duration::from_millis(150));
    };

    let stdout = stdout_handle
        .and_then(|h| h.join().ok())
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .unwrap_or_default();
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .unwrap_or_default();

    Ok((status, stdout, stderr, aborted))
}

fn terminate_pgroup(pgid: i32, child: &mut std::process::Child, grace: Duration) {
    if pgid > 0 {
        unsafe {
            libc::kill(-pgid, libc::SIGTERM);
        }
    }
    let _ = unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    let dl = Instant::now() + grace;
    while Instant::now() < dl {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    if pgid > 0 {
        unsafe {
            libc::kill(-pgid, libc::SIGKILL);
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// Durable local supervisor for a `--lane colab` job (`peerswarm colab _supervise`).
/// Enforces `--max-run`, `--cu-cap`, and telemetry fail-closed across ALL billed phases
/// (`sync-in`, remote `ssh`, `sync-out`), fails the job if requested `--sync-out` fails,
/// and guarantees bounded `colab stop -s <session>` + fail-closed `colab sessions` verification
/// within systemd's `TimeoutStopSec=90s`.
pub fn supervise_colab_job(ws: &Workspace, args: SuperviseColabArgs) -> Result<i32> {
    install_stop_signal_handlers();

    let conn = db::open_workspace_db(ws)?;
    let (session_name, config_path_str, gpu_type, high_mem, cu_cap, max_run_secs): (
        String,
        String,
        String,
        bool,
        f64,
        u64,
    ) = conn
        .query_row(
            "SELECT session_name, config_path, gpu_type, high_mem, cu_cap, max_run_secs
               FROM colab_jobs
              WHERE job_id = ?1",
            params![args.job_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get::<_, i64>(3)? != 0,
                    r.get(4)?,
                    r.get::<_, i64>(5)?.max(1) as u64,
                ))
            },
        )
        .with_context(|| format!("colab_jobs row not found for job #{}", args.job_id))?;

    let cfg_path = PathBuf::from(&config_path_str);
    if let Some(parent) = cfg_path.parent() {
        ensure_private_dir(parent)?;
    }

    let sync_in_pairs: Vec<(String, String)> = args
        .sync_in
        .iter()
        .map(|s| parse_sync_spec(s, "--sync-in"))
        .collect::<Result<Vec<_>>>()?;
    let sync_out_pairs: Vec<(String, String)> = args
        .sync_out
        .iter()
        .map(|s| parse_sync_spec(s, "--sync-out"))
        .collect::<Result<Vec<_>>>()?;

    eprintln!(
        "[peerswarm-colab] job #{} session={} gpu={} high_mem={} cu_cap={:.2} max_run={}s provision_timeout={}s",
        args.job_id,
        session_name,
        gpu_type,
        high_mem,
        cu_cap,
        max_run_secs,
        args.provision_timeout_secs
    );

    // 0. Ensure & validate isolated Colab SSH keypair BEFORE baseline usage / `colab new` so any
    //    symlink, bad permissions, wrong owner, or missing `ssh-keygen` fails closed with zero VMs
    //    allocated and 0 CU spent (Item #51 / `#1701`).
    let ssh_identity_path = match ensure_colab_ssh_identity(ws) {
        Ok(p) => p,
        Err(err) => {
            eprintln!(
                "[peerswarm-colab] ERROR: isolated Colab SSH identity check failed before provisioning ({err:#}); refusing to allocate VM"
            );
            let ended_ts = now_iso();
            let _ = conn.execute(
                "UPDATE colab_jobs
                    SET state = 'failed',
                        stop_reason = 'ssh_identity_failed',
                        ended_at = ?1,
                        teardown_verified = 1
                  WHERE job_id = ?2",
                params![ended_ts, args.job_id],
            );
            let _ = db::log_event(
                &conn,
                "colab.job_ended",
                "colab",
                &format!(
                    "Colab job #{} session={} aborted before allocation: ssh_identity_failed ({err:#})",
                    args.job_id, session_name
                ),
                None,
            );
            return Ok(1);
        }
    };

    // 1. Fail-closed initial CU baseline BEFORE allocating any Colab VM!
    //    If baseline `colab usage` fails, exit 127 immediately without calling `colab new`.
    let start_usage = match query_colab_usage(
        ws,
        Some(&cfg_path),
        Duration::from_secs(CLI_QUERY_TIMEOUT_SECS),
    ) {
        Ok(u) => u,
        Err(err) => {
            let err_str = format!("usage: {err:#}");
            let _ = record_telemetry(&conn, &now_iso(), None, None, Some(&err_str));
            eprintln!(
                "[peerswarm-colab] ERROR: baseline `colab usage` failed before provisioning ({err:#}); refusing to allocate VM"
            );
            let ended_ts = now_iso();
            let _ = conn.execute(
                "UPDATE colab_jobs
                    SET state = 'failed',
                        stop_reason = 'telemetry_unavailable',
                        ended_at = ?1,
                        teardown_verified = 1
                  WHERE job_id = ?2",
                params![ended_ts, args.job_id],
            );
            let _ = db::log_event(
                &conn,
                "colab.job_ended",
                "colab",
                &format!(
                    "Colab job #{} session={} aborted before allocation: telemetry_unavailable ({err:#})",
                    args.job_id, session_name
                ),
                None,
            );
            return Ok(127);
        }
    };
    let cu_start = Some(start_usage.balance_cu);
    let _ = conn.execute(
        "UPDATE colab_jobs SET cu_start = ?1 WHERE job_id = ?2",
        params![start_usage.balance_cu, args.job_id],
    );
    // Fix 1: Snapshot pre-existing active assignment endpoints BEFORE `colab new` so if
    // provisioning fails/times out without an endpoint, pre-existing unrelated external sessions
    // never falsely wedge this job into `teardown_unverified` (while ANY new endpoint still fails closed!).
    let pre_existing_endpoints: Option<HashSet<String>> = match query_colab_sessions(
        ws,
        Some(&cfg_path),
        Duration::from_secs(CLI_QUERY_TIMEOUT_SECS),
    ) {
        Ok(mut pre_sessions) => {
            let eps: HashSet<String> = pre_sessions
                .iter()
                .map(|s| s.endpoint.trim().to_string())
                .filter(|e| !e.is_empty())
                .collect();
            if let Err(err) = save_pre_endpoints(&cfg_path, &eps) {
                eprintln!(
                    "[peerswarm-colab] WARNING: failed persisting pre-provision endpoints snapshot for job #{}: {err:#}",
                    args.job_id
                );
            }
            correlate_sessions(ws, &conn, &mut pre_sessions);
            let _ = record_telemetry(&conn, &now_iso(), Some(&start_usage), Some(&pre_sessions), None);
            Some(eps)
        }
        Err(err) => {
            eprintln!(
                "[peerswarm-colab] WARNING: pre-provision `colab sessions` snapshot failed ({err:#}); falling back to conservative teardown check"
            );
            // Usage-only snapshot: sessions = None preserves last full `colab sessions` list!
            let _ = record_telemetry(&conn, &now_iso(), Some(&start_usage), None, None);
            None
        }
    };
    if start_usage.balance_cu < ws.config.colab.warn_low_balance_cu {
        eprintln!(
            "[peerswarm-colab] WARNING: low Colab balance ({:.2} CU < warn threshold {:.2} CU)",
            start_usage.balance_cu, ws.config.colab.warn_low_balance_cu
        );
    }

    // Start billed guard BEFORE `colab new` so provisioning itself counts against `--max-run`
    // and CU/telemetry tracking starts from the first possible billing moment!
    let mut guard = BilledGuardState::new(
        ws,
        args.job_id,
        session_name.clone(),
        cfg_path.clone(),
        cu_cap,
        cu_start,
        max_run_secs,
    );

    let mut exit_code: i32 = 1;
    let mut stop_reason: Option<String> = None;
    let mut final_state = "failed";
    let mut provisioned = false;

    // 2. Provision Colab runtime bounded by BOTH `provision_timeout_secs` and `--max-run`!
    let prov_deadline = guard
        .max_run_deadline
        .min(Instant::now() + Duration::from_secs(args.provision_timeout_secs.max(1)));
    let mut new_sub: Vec<String> = vec!["new".into(), "-s".into(), session_name.clone()];
    let gpu_upper = gpu_type.trim().to_ascii_uppercase();
    if !gpu_upper.is_empty() && gpu_upper != "CPU" && gpu_upper != "NONE" {
        new_sub.push("--gpu".into());
        new_sub.push(gpu_upper);
    }
    if high_mem {
        new_sub.push("--high-mem".into());
    }
    let new_sub_refs: Vec<&str> = new_sub.iter().map(String::as_str).collect();
    let new_args = build_colab_args(Some(&cfg_path), &new_sub_refs);
    let new_arg_refs: Vec<&str> = new_args.iter().map(String::as_str).collect();

    let prov_res = spawn_and_wait_provision(
        ws,
        &conn,
        &mut guard,
        ws.config.colab.colab_bin.trim(),
        &new_arg_refs,
        prov_deadline,
    );

    match prov_res {
        Ok((status, stdout, stderr, timed_out, aborted)) => {
            if !stdout.trim().is_empty() {
                eprintln!("{}", stdout.trim());
            }
            if !stderr.trim().is_empty() {
                eprintln!("{}", stderr.trim());
            }
            if let Some(ab) = aborted {
                stop_reason = Some(ab.reason().to_string());
                final_state = ab.final_state();
                exit_code = ab.exit_code();
            } else if timed_out {
                let hit_max_run = Instant::now() >= guard.max_run_deadline;
                let classified = classify_provision_error(&stdout, &stderr);
                let reason = if hit_max_run {
                    "max_run_exceeded"
                } else {
                    classified.unwrap_or("provision_timeout")
                };
                eprintln!(
                    "[peerswarm-colab] provisioning timed out ({reason}) for session '{session_name}'"
                );
                stop_reason = Some(reason.to_string());
                final_state = "failed";
                exit_code = 124;
            } else if status.map(|s| s.success()).unwrap_or(false) {
                provisioned = true;
            } else {
                let reason = classify_provision_error(&stdout, &stderr)
                    .unwrap_or("provision_failed");
                eprintln!(
                    "[peerswarm-colab] `colab new` failed ({reason}) for session '{}' (status={:?})",
                    session_name,
                    status.and_then(|s| s.code())
                );
                stop_reason = Some(reason.to_string());
                final_state = "failed";
                exit_code = status.and_then(|s| s.code()).unwrap_or(1);
            }
        }
        Err(err) => {
            eprintln!("[peerswarm-colab] failed spawning `colab new`: {err:#}");
            stop_reason = Some("provision_spawn_failed".to_string());
            final_state = "failed";
            exit_code = 1;
        }
    }

    guard.post_alloc = true;

    // Read durable endpoint EXCLUSIVELY from THIS job's isolated `sessions.json` for `session_name`.
    // NEVER infer an endpoint by display name from a server `colab sessions` listing!
    let endpoint = read_endpoint_from_sessions_json(&cfg_path, &session_name);

    if provisioned && endpoint.is_none() {
        eprintln!(
            "[peerswarm-colab] ERROR: `colab new` succeeded but isolated '{}' has no endpoint for '{}'; refusing name-based inference",
            cfg_path.display(),
            session_name
        );
        stop_reason = Some("provision_no_endpoint".to_string());
        final_state = "teardown_unverified";
        exit_code = 1;
        provisioned = false;
    }

    if provisioned {
        let started_ts = now_iso();
        let _ = conn.execute(
            "UPDATE colab_jobs
                SET endpoint = ?1,
                    state = 'running',
                    started_at = ?2
              WHERE job_id = ?3",
            params![endpoint, started_ts, args.job_id],
        );

        // Immediate post-provision CU/telemetry check so short runs always get a real sample
        let mut guard_aborted = guard.check_now(ws, &conn, true);
        let mut sync_in_ok = true;
        if let Some(ab) = guard_aborted {
            stop_reason = Some(ab.reason().to_string());
            final_state = ab.final_state();
            exit_code = ab.exit_code();
            sync_in_ok = false;
        }

        // 3. Upload --sync-in files (bounded by total --max-run + --cu-cap + telemetry guard!)
        if sync_in_ok {
            for (local_p, remote_p) in &sync_in_pairs {
                eprintln!("[peerswarm-colab] sync-in: {local_p} -> {remote_p}");
                let up_args = build_colab_args(
                    Some(&cfg_path),
                    &["upload", "-s", &session_name, local_p, remote_p],
                );
                let up_refs: Vec<&str> = up_args.iter().map(String::as_str).collect();
                match spawn_and_wait_billed(
                    ws,
                    &conn,
                    &mut guard,
                    ws.config.colab.colab_bin.trim(),
                    &up_refs,
                    false,
                    false,
                ) {
                    Ok((st, out, err, aborted)) => {
                        if !out.trim().is_empty() {
                            eprintln!("{}", out.trim());
                        }
                        if !err.trim().is_empty() {
                            eprintln!("{}", err.trim());
                        }
                        if let Some(ab) = aborted {
                            guard_aborted = Some(ab);
                            stop_reason = Some(ab.reason().to_string());
                            final_state = ab.final_state();
                            exit_code = ab.exit_code();
                            sync_in_ok = false;
                            break;
                        }
                        if !st.map(|s| s.success()).unwrap_or(false) {
                            eprintln!("[peerswarm-colab] sync-in failed for {local_p} -> {remote_p}");
                            stop_reason = Some("sync_in_failed".to_string());
                            final_state = "failed";
                            exit_code = st.and_then(|s| s.code()).unwrap_or(1);
                            sync_in_ok = false;
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!("[peerswarm-colab] sync-in spawn error: {e:#}");
                        stop_reason = Some("sync_in_failed".to_string());
                        final_state = "failed";
                        exit_code = 1;
                        sync_in_ok = false;
                        break;
                    }
                }
            }
            // Phase-boundary CU check after sync-in
            if sync_in_ok && !sync_in_pairs.is_empty() {
                if let Some(ab) = guard.check_now(ws, &conn, true) {
                    guard_aborted = Some(ab);
                    stop_reason = Some(ab.reason().to_string());
                    final_state = ab.final_state();
                    exit_code = ab.exit_code();
                    sync_in_ok = false;
                }
            }
        }

        // 4. Execute command on the Colab VM via direct hermetic OpenSSH `ssh` (`-F /dev/null`,
        //    `IdentitiesOnly=yes`, `IdentityAgent=none`, `ForwardAgent=no`, `ForwardX11=no`,
        //    `ClearAllForwardings=yes`, `BatchMode=yes`, `UserKnownHostsFile=/dev/null`,
        //    `GlobalKnownHostsFile=/dev/null`, `-i <isolated_key>`) bridged through the official
        //    `colab --config <cfg> ssh --proxy-mode -s <session> -i <isolated_key>` ProxyCommand.
        if sync_in_ok {
            let exec_args = build_colab_openssh_args(
                ws.config.colab.colab_bin.trim(),
                &cfg_path,
                &session_name,
                &ssh_identity_path,
                &args.command,
            );
            let exec_refs: Vec<&str> = exec_args.iter().map(String::as_str).collect();

            match spawn_and_wait_billed(
                ws,
                &conn,
                &mut guard,
                "ssh",
                &exec_refs,
                true,
                true,
            ) {
                Ok((st, _, _, aborted)) => {
                    if let Some(ab) = aborted {
                        guard_aborted = Some(ab);
                        stop_reason = Some(ab.reason().to_string());
                        final_state = ab.final_state();
                        exit_code = ab.exit_code();
                    } else if let Some(s) = st {
                        exit_code = s.code().unwrap_or(1);
                        final_state = if s.success() { "stopped" } else { "failed" };
                        stop_reason = Some(if s.success() {
                            "completed".to_string()
                        } else {
                            format!("exit_{exit_code}")
                        });
                    } else {
                        exit_code = 1;
                        final_state = "failed";
                        stop_reason = Some("exec_no_status".to_string());
                    }
                }
                Err(e) => {
                    eprintln!("[peerswarm-colab] failed spawning `colab ssh`: {e:#}");
                    stop_reason = Some("exec_spawn_failed".to_string());
                    final_state = "failed";
                    exit_code = 1;
                }
            }
        }

        // Phase-boundary CU check after remote execution (before sync-out or teardown)
        if sync_in_ok && guard_aborted.is_none() {
            if let Some(ab) = guard.check_now(ws, &conn, true) {
                guard_aborted = Some(ab);
                stop_reason = Some(ab.reason().to_string());
                final_state = ab.final_state();
                exit_code = ab.exit_code();
            }
        }

        // 5. Requested --sync-out downloads:
        //    - SKIP immediately on SIGTERM, --max-run, --cu-cap, or telemetry_unavailable!
        //    - Bounded by remaining --max-run + --cu-cap + telemetry guard!
        //    - Any requested --sync-out failure MUST fail the job (exit 126 / stop_reason='sync_out_failed')!
        if sync_in_ok && guard_aborted.is_none() && !sync_out_pairs.is_empty() {
            for (remote_p, local_p) in &sync_out_pairs {
                if let Some(parent) = Path::new(local_p).parent() {
                    if !parent.as_os_str().is_empty() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                }
                eprintln!("[peerswarm-colab] sync-out: {remote_p} -> {local_p}");
                let dl_args = build_colab_args(
                    Some(&cfg_path),
                    &["download", "-s", &session_name, remote_p, local_p],
                );
                let dl_refs: Vec<&str> = dl_args.iter().map(String::as_str).collect();
                match spawn_and_wait_billed(
                    ws,
                    &conn,
                    &mut guard,
                    ws.config.colab.colab_bin.trim(),
                    &dl_refs,
                    false,
                    false,
                ) {
                    Ok((st, out, err, aborted)) => {
                        if !out.trim().is_empty() {
                            eprintln!("{}", out.trim());
                        }
                        if !err.trim().is_empty() {
                            eprintln!("{}", err.trim());
                        }
                        if let Some(ab) = aborted {
                            stop_reason = Some(ab.reason().to_string());
                            final_state = ab.final_state();
                            exit_code = ab.exit_code();
                            break;
                        }
                        if !st.map(|s| s.success()).unwrap_or(false) {
                            eprintln!(
                                "[peerswarm-colab] ERROR: requested --sync-out failed for {remote_p} -> {local_p}"
                            );
                            final_state = "failed";
                            stop_reason = Some("sync_out_failed".to_string());
                            if exit_code == 0 {
                                exit_code = 126;
                            }
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "[peerswarm-colab] ERROR: requested --sync-out spawn error for {remote_p} -> {local_p}: {e:#}"
                        );
                        final_state = "failed";
                        stop_reason = Some("sync_out_failed".to_string());
                        if exit_code == 0 {
                            exit_code = 126;
                        }
                        break;
                    }
                }
            }
        }
    }

    let live_cu_spent = guard.live_cu_spent;

    // 6. UNCONDITIONAL BOUNDED TEARDOWN (`colab stop` + fail-closed `colab sessions` verification)
    let _ = conn.execute(
        "UPDATE colab_jobs SET state = 'tearing_down' WHERE job_id = ?1",
        params![args.job_id],
    );

    let (verified, verify_note) = match endpoint
        .as_deref()
        .map(str::trim)
        .filter(|e| !e.is_empty())
    {
        Some(ep) => match stop_and_verify_proven_session(ws, &cfg_path, &session_name, ep) {
            Ok(true) => (true, None),
            Ok(false) => (
                false,
                Some(format!(
                    "endpoint '{ep}' could not be verified absent in `colab sessions`"
                )),
            ),
            Err(err) => (false, Some(format!("{err:#}"))),
        },
        None => verify_absent_without_endpoint(
            ws,
            &conn,
            &cfg_path,
            &session_name,
            pre_existing_endpoints.as_ref(),
        ),
    };
    let verification_caveat: Option<String> = if verified {
        if let Some(ref note) = verify_note {
            eprintln!(
                "[peerswarm-colab] teardown check note for job #{}: {note}",
                args.job_id
            );
        }
        verify_note.clone()
    } else {
        None
    };

    if !verified {
        final_state = "teardown_unverified";
        if exit_code == 0 {
            exit_code = 1;
        }
        let subj = format!(
            "Colab teardown NOT verified for job #{} ({session_name})",
            args.job_id
        );
        let might_be_ours = if endpoint.is_none() {
            "\nNote: provisioning ended without a recorded endpoint, so any new/unaccounted Colab session observed on the account might be ours."
        } else {
            ""
        };
        let body = format!(
            "Job #{} ended ({}) but remote Colab absence could NOT be positively verified.\n\
             Session: {session_name}\nEndpoint: {}\nConfig: {}\nDetail: {}{}\n\n\
             Concurrency capacity remains held until remote absence is verified.\n\
             Inspect `colab sessions` and stop any leaked assignment manually; never ignore unexplained sessions.",
            args.job_id,
            stop_reason.as_deref().unwrap_or("unknown"),
            endpoint.as_deref().unwrap_or("<not recorded>"),
            cfg_path.display(),
            verify_note.as_deref().unwrap_or("teardown check failed"),
            might_be_ours,
        );
        let _ = mail::send_mail(
            ws,
            &conn,
            mail::SendMailInput {
                from_peer: "watchdog",
                to_target: "master",
                kind: "alert",
                priority: "high",
                subject: &subj,
                body: &body,
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: true,
            },
        );
        // Review #234 I2 + #241 I1: Also send one `--kind chat` message in TJ's visible master chat
        // thread (`op-<master>`) with Web Push enabled (`allow_nudge: true`), clearly labeled as an
        // automated Colab Watchdog alert (NOT hand-written by the peer, and NEVER a decision card).
        let master_peer = ws.config.project.master.as_str();
        let (op_subj, op_body) = format_operator_watchdog_chat(master_peer, &subj, &body);
        let _ = mail::send_mail(
            ws,
            &conn,
            mail::SendMailInput {
                from_peer: master_peer,
                to_target: "operator",
                kind: "chat",
                priority: "high",
                subject: &op_subj,
                body: &op_body,
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: true,
            },
        );
    }

    // Final short-bounded CU snapshot (usage-only: sessions = None preserves last full session list!)
    let end_usage = query_colab_usage(
        ws,
        Some(&cfg_path),
        Duration::from_secs(CLI_FINAL_USAGE_TIMEOUT_SECS),
    )
    .ok();
    let cu_end = end_usage.as_ref().map(|u| u.balance_cu);
    if let Some(ref u) = end_usage {
        guard.had_post_alloc_usage_sample = true;
        let _ = record_telemetry(&conn, &now_iso(), Some(u), None, None);
    }
    // Review #234 I1: Record 0.0 CU ONLY when provisioning never acquired an endpoint AND teardown
    // is positively VERIFIED. When teardown is unverified (possible leaked session!), keep the
    // cautious balance-based figure (or `None` / unknown — NEVER 0.0 — when no usable balance
    // reading exists).
    let final_cu_spent: Option<f64> = if endpoint.is_none() && !provisioned && verified {
        Some(0.0)
    } else {
        match (cu_start, cu_end) {
            (Some(s), Some(e)) => Some(((s - e).max(0.0)).max(live_cu_spent)),
            _ if guard.had_post_alloc_usage_sample => Some(live_cu_spent),
            _ => None,
        }
    };

    // Enforce `--cu-cap` on final sampled spend as well (never return 0 when final spend exceeded cap!)
    if let Some(spent_val) = final_cu_spent {
        if spent_val >= cu_cap && exit_code == 0 {
            eprintln!(
                "[peerswarm-colab] final CU spend exceeded cap ({spent_val:.2} >= {cu_cap:.2}); marking cu_cap_exceeded (exit 125)"
            );
            stop_reason = Some("cu_cap_exceeded".to_string());
            exit_code = 125;
            if verified {
                final_state = "stopped";
            }
        }
    }

    // Fail closed if EVERY post-allocation `colab usage` check (including the final check) failed:
    // never return exit 0 without at least one valid post-allocation usage sample!
    if exit_code == 0 && !guard.had_post_alloc_usage_sample {
        eprintln!(
            "[peerswarm-colab] ERROR: no valid post-allocation `colab usage` sample succeeded for job #{}; failing closed (exit 127)",
            args.job_id
        );
        stop_reason = Some("telemetry_unavailable".to_string());
        exit_code = 127;
        if verified {
            final_state = "failed";
        }
    }

    let ended_ts = now_iso();
    let _ = conn.execute(
        "UPDATE colab_jobs
            SET endpoint = COALESCE(?1, endpoint),
                cu_end = ?2,
                cu_spent = ?3,
                state = ?4,
                stop_reason = ?5,
                ended_at = ?6,
                teardown_verified = ?7
          WHERE job_id = ?8",
        params![
            endpoint,
            cu_end,
            final_cu_spent,
            final_state,
            stop_reason,
            ended_ts,
            if verified { 1 } else { 0 },
            args.job_id,
        ],
    );
    let cu_spent_str = match final_cu_spent {
        Some(v) if !verified => format!("{v:.2} (unverified)"),
        Some(v) => format!("{v:.2}"),
        None => "unknown".to_string(),
    };
    let _ = db::log_event(
        &conn,
        "colab.job_ended",
        "colab",
        &format!(
            "Colab job #{} session={} ended state={} reason={} cu_spent_acct_delta={} teardown_verified={}",
            args.job_id,
            session_name,
            final_state,
            stop_reason.as_deref().unwrap_or("none"),
            cu_spent_str,
            verified
        ),
        Some(&serde_json::json!({
            "job_id": args.job_id,
            "session_name": session_name,
            "endpoint": endpoint,
            "gpu_type": gpu_type,
            "state": final_state,
            "stop_reason": stop_reason,
            "cu_start": cu_start,
            "cu_end": cu_end,
            "cu_spent": final_cu_spent,
            "cu_spent_unverified": !verified,
            "teardown_verified": verified,
            "teardown_verification_note": verification_caveat,
            "exit_code": exit_code,
        })),
    );

    eprintln!(
        "[peerswarm-colab] job #{} state={} teardown_verified={} cu_spent={} reason={} exit={}",
        args.job_id,
        final_state,
        verified,
        cu_spent_str,
        stop_reason.as_deref().unwrap_or("none"),
        exit_code
    );
    Ok(exit_code)
}

fn live_colab_job_endpoints(conn: &Connection) -> (HashSet<i64>, HashSet<String>) {
    let mut live_job_ids = HashSet::new();
    let mut live_endpoints = HashSet::new();

    if let Ok(mut stmt) = conn.prepare(
        "SELECT cj.job_id, cj.endpoint, j.pid, j.pid_start_ticks
           FROM colab_jobs cj
           JOIN jobs j ON j.id = cj.job_id
          WHERE cj.state IN ('provisioning', 'running', 'tearing_down')
            AND j.status IN ('running', 'staging', 'dispatching')",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
            ))
        }) {
            for row in rows.flatten() {
                let (job_id, ep, pid, ticks) = row;
                let alive = match pid {
                    Some(p) if p > 0 => is_process_alive(p, ticks.unwrap_or(0)),
                    _ => true,
                };
                if alive {
                    live_job_ids.insert(job_id);
                    if let Some(e) = ep.filter(|s| !s.trim().is_empty()) {
                        live_endpoints.insert(e);
                    }
                }
            }
        }
    }
    (live_job_ids, live_endpoints)
}

fn parse_rfc3339_secs_ago(ts: &str) -> i64 {
    DateTime::parse_from_rfc3339(ts)
        .map(|dt| (Utc::now() - dt.with_timezone(&Utc)).num_seconds().max(0))
        .unwrap_or(0)
}

fn colab_absent_check1_meta_key(job_id: i64) -> String {
    format!("colab_absent_check1:{job_id}")
}

fn reset_all_pending_absent_check1(conn: &Connection) {
    let _ = conn.execute(
        "DELETE FROM schema_meta WHERE key LIKE 'colab_absent_check1:%'",
        [],
    );
}

/// Poll `colab usage` + `colab sessions`, persist telemetry, reconcile dead/unverified jobs whose
/// endpoints are absent (requiring two clean checks separated by at least
/// `colab.effective_absent_recheck_delay_secs()` for endpointless jobs, persisted across restarts
/// without sleeping inside the poll — Review #241 I2), and run the orphan watchdog ONLY for
/// sessions with exact durable endpoint proof.
pub fn poll_and_reap_once(
    ws: &Workspace,
    conn: &Connection,
    dry_run: bool,
    force_reap: bool,
) -> Result<ColabPollReport> {
    poll_and_reap_once_with_recheck_delay(
        ws,
        conn,
        dry_run,
        force_reap,
        ws.config.colab.effective_absent_recheck_delay_secs(),
    )
}

pub fn poll_and_reap_once_with_recheck_delay(
    ws: &Workspace,
    conn: &Connection,
    dry_run: bool,
    force_reap: bool,
    recheck_delay_secs: u64,
) -> Result<ColabPollReport> {
    let sampled_at = now_iso();
    let timeout = Duration::from_secs(CLI_QUERY_TIMEOUT_SECS);

    let usage_res = query_colab_usage(ws, None, timeout);
    let sessions_res = query_colab_sessions(ws, None, timeout);

    let mut errors: Vec<String> = Vec::new();
    let usage = match usage_res {
        Ok(u) => Some(u),
        Err(e) => {
            errors.push(format!("usage: {e:#}"));
            None
        }
    };
    let (sessions_ok, mut sessions) = match sessions_res {
        Ok(s) => (true, s),
        Err(e) => {
            errors.push(format!("sessions: {e:#}"));
            (false, Vec::new())
        }
    };

    let err_joined = if errors.is_empty() {
        None
    } else {
        Some(errors.join("; "))
    };

    if sessions_ok {
        correlate_sessions(ws, conn, &mut sessions);
        record_telemetry(
            conn,
            &sampled_at,
            usage.as_ref(),
            Some(&sessions),
            err_joined.as_deref(),
        )?;
    } else {
        // Review #241 I2: a failed session check resets any pending first-clean-check timestamps!
        if !dry_run {
            reset_all_pending_absent_check1(conn);
        }
        // Sessions probe failed: pass `None` so last known session list is NOT overwritten with []!
        record_telemetry(conn, &sampled_at, usage.as_ref(), None, err_joined.as_deref())?;
        return Ok(ColabPollReport {
            sampled_at,
            usage,
            sessions: Vec::new(),
            reaped: Vec::new(),
            pending_orphans: Vec::new(),
            unmanaged_sessions: Vec::new(),
            unproven_alerts: Vec::new(),
            external_alerts: Vec::new(),
            reconciled_absent_jobs: Vec::new(),
            error: err_joined,
        });
    }

    // Reconcile dead/unverified `colab_jobs` rows in STRICT causal order:
    //   1. SELECT candidate unverified `colab_jobs` rows (joining `jobs.status`/`pid`)
    //   2. Compute fresh post-SELECT `live_before_query` and confirm each candidate is dead
    //   3. Execute a FRESH authoritative `query_colab_sessions` AFTER confirming death
    //   4. Recheck `live_after` and confirm absence. For endpointless dead jobs, require TWO clean
    //      checks separated by `>= recheck_delay_secs` persisted in `schema_meta` (never sleeping
    //      inside the poll, surviving restarts, and never bypassed by `--force` — Review #241 I2).
    let mut reconciled_absent_jobs = Vec::new();
    if !dry_run {
        let mut raw_candidates: Vec<(i64, Option<String>, String, String, String, Option<i64>, Option<i64>)> =
            Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT cj.job_id, cj.endpoint, cj.session_name, cj.config_path,
                    j.status, j.pid, j.pid_start_ticks
               FROM colab_jobs cj
               JOIN jobs j ON j.id = cj.job_id
              WHERE cj.teardown_verified = 0",
        ) {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, Option<i64>>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                ))
            }) {
                raw_candidates.extend(rows.flatten());
            }
        }

        // Compute liveness strictly AFTER the candidate SELECT!
        let (live_before_query, _) = live_colab_job_endpoints(conn);
        let mut dead_candidates: Vec<(i64, Option<String>, String, PathBuf)> = Vec::new();
        for (jid, ep, sname, cfg_str, jstatus, pid, ticks) in raw_candidates {
            if live_before_query.contains(&jid) {
                let _ = db::delete_meta(conn, &colab_absent_check1_meta_key(jid));
                continue;
            }
            let status_ended = !matches!(jstatus.as_str(), "running" | "staging" | "dispatching");
            let pid_dead = match pid {
                Some(p) if p > 0 => !is_process_alive(p, ticks.unwrap_or(0)),
                _ => false,
            };
            if !status_ended && !pid_dead {
                let _ = db::delete_meta(conn, &colab_absent_check1_meta_key(jid));
                continue;
            }
            let cfg_p = PathBuf::from(&cfg_str);
            let resolved_ep = ep
                .filter(|e| !e.trim().is_empty())
                .or_else(|| read_endpoint_from_sessions_json(&cfg_p, &sname));
            dead_candidates.push((jid, resolved_ep, sname, cfg_p));
        }

        if !dead_candidates.is_empty() {
            // Perform a fresh authoritative `colab sessions` check AFTER confirming candidates are dead!
            match query_colab_sessions(ws, None, timeout) {
                Ok(mut fresh_sessions) => {
                    correlate_sessions(ws, conn, &mut fresh_sessions);
                    let fresh_endpoints: HashSet<String> = fresh_sessions
                        .iter()
                        .filter(|s| !s.endpoint.is_empty())
                        .map(|s| s.endpoint.clone())
                        .collect();
                    let (live_after, _) = live_colab_job_endpoints(conn);

                    for (jid, resolved_ep, sname, cfg_p) in dead_candidates {
                        let meta_key = colab_absent_check1_meta_key(jid);
                        if live_after.contains(&jid) {
                            let _ = db::delete_meta(conn, &meta_key);
                            continue;
                        }
                        let positively_absent = match resolved_ep.as_deref() {
                            Some(e) => {
                                let gone = !fresh_endpoints.contains(e);
                                if gone {
                                    let _ = db::delete_meta(conn, &meta_key);
                                }
                                gone
                            }
                            None => {
                                // Review #234 I3 + #241 I2: use the EXACT same saved pre-endpoint
                                // list & ownership rules as end-of-job verification, and require
                                // TWO clean checks separated by `>= recheck_delay_secs` persisted
                                // in `schema_meta` (empty list = 1 clean check; `--force` does NOT
                                // skip check 2; never sleep inside the poll!).
                                let pre_eps = load_pre_endpoints(&cfg_p);
                                let unaccounted = find_unaccounted_sessions(
                                    ws,
                                    conn,
                                    &mut fresh_sessions,
                                    &sname,
                                    pre_eps.as_ref(),
                                );
                                if !unaccounted.is_empty() {
                                    let _ = db::delete_meta(conn, &meta_key);
                                    false
                                } else {
                                    match db::get_meta(conn, &meta_key) {
                                        Some(first_ts) => match DateTime::parse_from_rfc3339(&first_ts) {
                                            Ok(dt) => {
                                                let elapsed = (Utc::now() - dt.with_timezone(&Utc))
                                                    .num_seconds();
                                                if elapsed >= recheck_delay_secs as i64 {
                                                    let _ = db::delete_meta(conn, &meta_key);
                                                    true
                                                } else {
                                                    false
                                                }
                                            }
                                            Err(_) => {
                                                let _ = db::set_meta(conn, &meta_key, &now_iso());
                                                false
                                            }
                                        },
                                        None => {
                                            let _ = db::set_meta(conn, &meta_key, &now_iso());
                                            false
                                        }
                                    }
                                }
                            }
                        };
                        if positively_absent {
                            let now = now_iso();
                            // Review #234 I1: Reconciling absence does NOT alter `cu_spent` (never zeroes
                            // out an earlier cautious balance delta without proof).
                            let updated = conn
                                .execute(
                                    "UPDATE colab_jobs
                                        SET endpoint = COALESCE(?1, endpoint),
                                            state = CASE WHEN state IN ('provisioning', 'running', 'tearing_down', 'teardown_unverified') THEN 'orphaned' ELSE state END,
                                            ended_at = COALESCE(ended_at, ?2),
                                            teardown_verified = 1
                                      WHERE job_id = ?3 AND teardown_verified = 0",
                                    params![resolved_ep, now, jid],
                                )
                                .unwrap_or(0);
                            if updated > 0 {
                                reconciled_absent_jobs.push(jid);
                            }
                        }
                    }
                }
                Err(_) => {
                    // Review #241 I2: failed second check resets saved first-check state!
                    reset_all_pending_absent_check1(conn);
                }
            }
        }
    }

    let (live_job_ids, live_endpoints) = live_colab_job_endpoints(conn);

    // Review #234 I4: Check for recent endpointless provision failures/timeouts/503/412 or active
    // `teardown_unverified` jobs so unknown-session alerts explicitly warn when a new session might be ours.
    let recent_cutoff = (Utc::now() - ChronoDuration::minutes(30)).to_rfc3339();
    let recent_endpointless_jobs: Vec<String> = conn
        .prepare(
            "SELECT job_id, session_name, COALESCE(stop_reason, state)
               FROM colab_jobs
              WHERE (endpoint IS NULL OR TRIM(endpoint) = '')
                AND (
                    (state = 'teardown_unverified' AND teardown_verified = 0)
                    OR (
                        ended_at >= ?1
                        AND COALESCE(stop_reason, '') IN (
                            'provision_timeout',
                            'provision_503_unavailable',
                            'provision_412_precondition',
                            'provision_failed',
                            'provision_no_endpoint',
                            'max_run_exceeded'
                        )
                    )
                )
              ORDER BY job_id DESC
              LIMIT 5",
        )
        .ok()
        .and_then(|mut stmt| {
            stmt.query_map(params![recent_cutoff], |r| {
                Ok(format!(
                    "#{} ({}: {})",
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?
                ))
            })
            .ok()
            .map(|rows| rows.flatten().collect())
        })
        .unwrap_or_default();
    let might_be_ours_note = if recent_endpointless_jobs.is_empty() {
        String::new()
    } else {
        format!(
            "\nWARNING: This unknown session might be ours — recent PeerSwarm Colab job(s) ended without a recorded endpoint (timeout/503/412/failure): {}.",
            recent_endpointless_jobs.join(", ")
        )
    };

    let grace_secs = ws.config.colab.orphan_grace_secs as i64;
    let mut seen_keys: HashSet<String> = HashSet::new();
    let mut unknown_sig_counts: HashMap<String, usize> = HashMap::new();
    let mut reaped = Vec::new();
    let mut pending_orphans = Vec::new();
    let mut unmanaged_sessions = Vec::new();
    let mut unproven_alerts = Vec::new();
    let mut external_alerts = Vec::new();

    for sess in &sessions {
        if !sess.swarm_owned {
            // NEVER auto-stop non-proven sessions (even if named `ps-j*` or `[?]`)!
            unmanaged_sessions.push(sess.clone());

            // Review #234 NIT 2: Include session name + stable fields in dedup key, and assign
            // per-signature ordinals so indistinguishable empty-endpoint sessions re-alert if count rises.
            let base_sig = unknown_session_base_sig(sess);
            let ord = {
                let c = unknown_sig_counts.entry(base_sig.clone()).or_insert(0);
                *c += 1;
                *c
            };
            let key_suffix = if ord == 1 {
                base_sig
            } else {
                format!("{base_sig}#{ord}")
            };

            if is_suspicious_unproven_session(ws, sess) {
                let master_key = format!("unproven:{key_suffix}");
                let op_key = format!("op:{master_key}");
                seen_keys.insert(master_key.clone());
                seen_keys.insert(op_key.clone());
                let subj = format!(
                    "Unproven Colab session requires manual inspection: [{}] {}",
                    sess.name, sess.endpoint
                );
                let body = format!(
                    "PeerSwarm observed an active Colab session without durable swarm endpoint proof.\n\
                     Session: {}\nEndpoint: {}\nHardware: {}{}\n\n\
                     Per fail-closed safety policy, PeerSwarm will NEVER auto-stop unproven sessions \
                     (even if named with the swarm prefix or shown as `[?]`). Inspect manually and stop \
                     via `colab stop` if this is a leaked assignment.",
                    sess.name, sess.endpoint, sess.hardware, might_be_ours_note
                );
                // Review #234 I2 + #241 I1: Deliver to BOTH master (alert) and TJ's visible master
                // operator chat thread (`op-<master>`, `allow_nudge: true` for Web Push, clearly
                // labeled automated Colab Watchdog, NEVER a decision card), recording each target
                // ONLY AFTER `send_mail` succeeds!
                let master_peer = ws.config.project.master.as_str();
                let (op_subj, op_body) = format_operator_watchdog_chat(master_peer, &subj, &body);
                let sent_master = deliver_colab_alert_target(
                    ws,
                    conn,
                    &TargetAlertSpec {
                        seen_key: &master_key,
                        session_name: &sess.name,
                        endpoint: &sess.endpoint,
                        sampled_at: &sampled_at,
                        from_peer: "watchdog",
                        to_target: "master",
                        kind: "alert",
                        subject: &subj,
                        body: &body,
                        allow_nudge: true,
                        cooldown_secs: Some(UNPROVEN_ALERT_COOLDOWN_SECS),
                        existing_msg_subject_like: None,
                    },
                    dry_run,
                );
                let sent_operator = deliver_colab_alert_target(
                    ws,
                    conn,
                    &TargetAlertSpec {
                        seen_key: &op_key,
                        session_name: &sess.name,
                        endpoint: &sess.endpoint,
                        sampled_at: &sampled_at,
                        from_peer: master_peer,
                        to_target: "operator",
                        kind: "chat",
                        subject: &op_subj,
                        body: &op_body,
                        allow_nudge: true,
                        cooldown_secs: Some(UNPROVEN_ALERT_COOLDOWN_SECS),
                        existing_msg_subject_like: None,
                    },
                    dry_run,
                );
                if sent_master || sent_operator {
                    unproven_alerts.push(sess.clone());
                }
            } else {
                // Fix 3 + Review #234 I2/NIT 2 + #241 I1: Immediately alert BOTH master (alert) and
                // TJ's visible master operator chat thread (`--kind chat`, `allow_nudge: true` for
                // Web Push, clearly labeled automated Colab Watchdog, NEVER a decision card) within
                // 1 poll whenever ANY new non-swarm external session appears!
                let master_key = format!("external:{key_suffix}");
                let op_key = format!("op:{master_key}");
                seen_keys.insert(master_key.clone());
                seen_keys.insert(op_key.clone());
                let rate_line = usage
                    .as_ref()
                    .map(|u| {
                        format!(
                            "\nAccount burn rate: {:.2} CU/hr (balance {:.2} CU)",
                            u.usage_rate_cu_hr, u.balance_cu
                        )
                    })
                    .unwrap_or_default();
                let subj = format!(
                    "External/unmanaged Colab session detected: [{}] {}",
                    sess.name, sess.endpoint
                );
                let body = format!(
                    "PeerSwarm observed a new external/unmanaged Colab session (`swarm_owned=false`).\n\
                     Session: {}\nEndpoint: {}\nHardware: {}{}{}\n\n\
                     PeerSwarm NEVER auto-stops external sessions. Verify whether this assignment is intentional or stop it manually if unexpected.",
                    sess.name, sess.endpoint, sess.hardware, rate_line, might_be_ours_note
                );
                let master_peer = ws.config.project.master.as_str();
                let (op_subj, op_body) = format_operator_watchdog_chat(master_peer, &subj, &body);
                let sent_master = deliver_colab_alert_target(
                    ws,
                    conn,
                    &TargetAlertSpec {
                        seen_key: &master_key,
                        session_name: &sess.name,
                        endpoint: &sess.endpoint,
                        sampled_at: &sampled_at,
                        from_peer: "watchdog",
                        to_target: "master",
                        kind: "alert",
                        subject: &subj,
                        body: &body,
                        allow_nudge: true,
                        cooldown_secs: None,
                        existing_msg_subject_like: None,
                    },
                    dry_run,
                );
                let sent_operator = deliver_colab_alert_target(
                    ws,
                    conn,
                    &TargetAlertSpec {
                        seen_key: &op_key,
                        session_name: &sess.name,
                        endpoint: &sess.endpoint,
                        sampled_at: &sampled_at,
                        from_peer: master_peer,
                        to_target: "operator",
                        kind: "chat",
                        subject: &op_subj,
                        body: &op_body,
                        allow_nudge: true,
                        cooldown_secs: None,
                        existing_msg_subject_like: None,
                    },
                    dry_run,
                );
                if sent_master || sent_operator {
                    external_alerts.push(sess.clone());
                }
            }
            continue;
        }

        // Proven swarm-owned session (matched exact durable endpoint + isolated config_path)
        let is_live = sess
            .owned_job_id
            .map(|jid| live_job_ids.contains(&jid))
            .unwrap_or(false)
            || live_endpoints.contains(&sess.endpoint);
        if is_live {
            continue;
        }

        let Some(ref cfg_str) = sess.config_path else {
            // Defensive fail-closed: never reap without isolated config proof
            unmanaged_sessions.push(sess.clone());
            continue;
        };
        let cfg_path = PathBuf::from(cfg_str);
        if !cfg_path.is_file() {
            unmanaged_sessions.push(sess.clone());
            continue;
        }

        let key = format!("ep:{}", sess.endpoint);
        seen_keys.insert(key.clone());

        let first_seen: String = conn
            .query_row(
                "SELECT first_seen_at FROM colab_orphan_seen WHERE session_key = ?1",
                params![&key],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_else(|| sampled_at.clone());

        let _ = conn.execute(
            "INSERT INTO colab_orphan_seen (session_key, session_name, endpoint, first_seen_at, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(session_key) DO UPDATE SET
                 session_name = excluded.session_name,
                 endpoint = excluded.endpoint,
                 last_seen_at = excluded.last_seen_at",
            params![&key, &sess.name, &sess.endpoint, &first_seen, &sampled_at],
        );

        let age_secs = parse_rfc3339_secs_ago(&first_seen);
        let eligible = force_reap || age_secs >= grace_secs;

        if !eligible {
            pending_orphans.push(ColabReapEntry {
                session_name: sess.name.clone(),
                endpoint: sess.endpoint.clone(),
                owned_job_id: sess.owned_job_id,
                age_secs,
                action: "grace_wait".to_string(),
                verified: false,
                error: None,
            });
            continue;
        }

        if dry_run {
            reaped.push(ColabReapEntry {
                session_name: sess.name.clone(),
                endpoint: sess.endpoint.clone(),
                owned_job_id: sess.owned_job_id,
                age_secs,
                action: "would_reap".to_string(),
                verified: false,
                error: None,
            });
            continue;
        }

        let (verified, stop_refusal_err) =
            match stop_and_verify_proven_session(ws, &cfg_path, &sess.name, &sess.endpoint) {
                Ok(v) => (v, None),
                Err(e) => (false, Some(format!("{e:#}"))),
            };
        let now = now_iso();
        if verified {
            let _ = conn.execute(
                "UPDATE colab_orphan_seen SET reaped_at = ?1 WHERE session_key = ?2",
                params![now, &key],
            );
            if let Some(jid) = sess.owned_job_id {
                let _ = conn.execute(
                    "UPDATE colab_jobs
                        SET state = 'orphaned',
                            stop_reason = COALESCE(stop_reason, 'orphan_reaped'),
                            ended_at = COALESCE(ended_at, ?1),
                            teardown_verified = 1
                      WHERE job_id = ?2",
                    params![now, jid],
                );
            }
        }

        let action = if verified { "reaped" } else { "reap_failed" };
        let err_msg = if verified {
            None
        } else {
            Some(
                stop_refusal_err.unwrap_or_else(|| {
                    "colab stop could not verify endpoint disappearance".to_string()
                }),
            )
        };

        let _ = db::log_event(
            conn,
            if verified {
                "colab.orphan_reaped"
            } else {
                "colab.orphan_reap_failed"
            },
            "watchdog",
            &format!(
                "Colab orphan watchdog {action} proven session '{}' (endpoint='{}', job={:?}, age={}s)",
                sess.name, sess.endpoint, sess.owned_job_id, age_secs
            ),
            Some(&serde_json::json!({
                "session_name": sess.name,
                "endpoint": sess.endpoint,
                "owned_job_id": sess.owned_job_id,
                "age_secs": age_secs,
                "verified": verified,
            })),
        );

        let subj = if verified {
            format!("Colab orphan session reaped: {}", sess.name)
        } else {
            format!("CRITICAL: Colab orphan session reap FAILED: {}", sess.name)
        };
        let body = format!(
            "PeerSwarm Colab orphan watchdog detected a proven swarm-owned session with no live active job.\n\
             Session: {}\nEndpoint: {}\nJob ID: {}\nOrphan age: {}s (grace {}s)\nAction: {}\nVerified gone: {}",
            sess.name,
            sess.endpoint,
            sess.owned_job_id
                .map(|j| format!("#{j}"))
                .unwrap_or_else(|| "none".to_string()),
            age_secs,
            grace_secs,
            action,
            verified
        );
        let _ = mail::send_mail(
            ws,
            conn,
            mail::SendMailInput {
                from_peer: "watchdog",
                to_target: "master",
                kind: "alert",
                priority: "high",
                subject: &subj,
                body: &body,
                item_id: None,
                tier_hint: None,
                thread_id: None,
                artifact_path: None,
                allow_nudge: true,
            },
        );

        reaped.push(ColabReapEntry {
            session_name: sess.name.clone(),
            endpoint: sess.endpoint.clone(),
            owned_job_id: sess.owned_job_id,
            age_secs,
            action: action.to_string(),
            verified,
            error: err_msg,
        });
    }

    // Fix 3 + Review #234 I2 (unverified teardown): ensure any remaining `teardown_unverified` job
    // triggers BOTH a high-priority alert to master AND one `--kind chat` message to `operator` (TJ),
    // recording each target ONLY AFTER `send_mail` succeeds so failed sends are retried on next poll!
    if let Ok(mut stmt) = conn.prepare(
        "SELECT job_id, session_name, endpoint, stop_reason
           FROM colab_jobs
          WHERE state = 'teardown_unverified' AND teardown_verified = 0",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        }) {
            for (jid, sname, ep, reason) in rows.flatten() {
                let master_key = format!("unverified_job:{jid}");
                let op_key = format!("op:{master_key}");
                seen_keys.insert(master_key.clone());
                seen_keys.insert(op_key.clone());
                let subj = format!("Colab teardown NOT verified for job #{jid} ({sname})");
                let subj_like = format!("Colab teardown NOT verified for job #{jid} %");
                let might_be_ours = if ep.as_deref().map(str::trim).unwrap_or("").is_empty() {
                    "\nNote: provisioning ended without a recorded endpoint, so any new/unaccounted Colab session on the account might be ours."
                } else {
                    ""
                };
                let body = format!(
                    "Colab job #{jid} ({sname}) remains in `teardown_unverified` (reason={}, endpoint={}).{}\n\
                     Inspect `colab sessions` and stop any leaked assignment manually before clearing.",
                    reason.as_deref().unwrap_or("unknown"),
                    ep.as_deref().unwrap_or("<not recorded>"),
                    might_be_ours,
                );
                let master_peer = ws.config.project.master.as_str();
                let (op_subj, op_body) = format_operator_watchdog_chat(master_peer, &subj, &body);
                let op_subj_like = format!("[Colab Watchdog — automated] Colab teardown NOT verified for job #{jid} %");
                let _ = deliver_colab_alert_target(
                    ws,
                    conn,
                    &TargetAlertSpec {
                        seen_key: &master_key,
                        session_name: &sname,
                        endpoint: ep.as_deref().unwrap_or(""),
                        sampled_at: &sampled_at,
                        from_peer: "watchdog",
                        to_target: "master",
                        kind: "alert",
                        subject: &subj,
                        body: &body,
                        allow_nudge: true,
                        cooldown_secs: None,
                        existing_msg_subject_like: Some(&subj_like),
                    },
                    dry_run,
                );
                let _ = deliver_colab_alert_target(
                    ws,
                    conn,
                    &TargetAlertSpec {
                        seen_key: &op_key,
                        session_name: &sname,
                        endpoint: ep.as_deref().unwrap_or(""),
                        sampled_at: &sampled_at,
                        from_peer: master_peer,
                        to_target: "operator",
                        kind: "chat",
                        subject: &op_subj,
                        body: &op_body,
                        allow_nudge: true,
                        cooldown_secs: None,
                        existing_msg_subject_like: Some(&op_subj_like),
                    },
                    dry_run,
                );
            }
        }
    }

    // Clear stale orphan_seen rows for sessions that have disappeared
    if let Ok(mut stmt) = conn.prepare("SELECT session_key FROM colab_orphan_seen") {
        if let Ok(keys) = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map(|it| it.flatten().collect::<Vec<_>>())
        {
            for k in keys {
                if !seen_keys.contains(&k) {
                    let _ = conn.execute(
                        "DELETE FROM colab_orphan_seen WHERE session_key = ?1",
                        params![k],
                    );
                }
            }
        }
    }

    // Refresh session snapshot if we reaped anything so telemetry reflects current state
    if !dry_run && reaped.iter().any(|r| r.verified) {
        if let Ok(mut refreshed) = query_colab_sessions(ws, None, timeout) {
            correlate_sessions(ws, conn, &mut refreshed);
            let refreshed_usage = query_colab_usage(ws, None, timeout).ok().or(usage.clone());
            let _ = record_telemetry(
                conn,
                &now_iso(),
                refreshed_usage.as_ref(),
                Some(&refreshed),
                None,
            );
            sessions = refreshed;
        }
    }

    Ok(ColabPollReport {
        sampled_at,
        usage,
        sessions,
        reaped,
        pending_orphans,
        unmanaged_sessions,
        unproven_alerts,
        external_alerts,
        reconciled_absent_jobs,
        error: err_joined,
    })
}

/// Background polling & orphan watchdog thread for `peerswarm serve`.
/// Polls every `active_poll_secs` (default 60s) while any Colab job/assignment is active or
/// unverified, and every `idle_poll_secs` (default 300s) when idle. Never panics or crashes `serve`.
pub fn run_poller_loop(ws: &Workspace, stop: &Arc<AtomicBool>, version: &Arc<AtomicU64>) {
    while !stop.load(Ordering::Relaxed) {
        let mut is_active = false;
        match db::open_workspace_db(ws) {
            Ok(conn) => match poll_and_reap_once(ws, &conn, false, false) {
                Ok(report) => {
                    version.fetch_add(1, Ordering::Relaxed);
                    let active_assigns = report
                        .usage
                        .as_ref()
                        .map(|u| u.active_assignments)
                        .unwrap_or(0);
                    let active_or_unverified_db_jobs: i64 = conn
                        .query_row(
                            "SELECT COUNT(*) FROM colab_jobs
                              WHERE teardown_verified = 0
                                 OR state IN ('provisioning', 'running', 'tearing_down', 'teardown_unverified')",
                            [],
                            |r| r.get(0),
                        )
                        .unwrap_or(0);
                    is_active = active_assigns > 0
                        || active_or_unverified_db_jobs > 0
                        || !report.sessions.is_empty();
                }
                Err(err) => {
                    db::append_swarm_log(
                        ws,
                        "WARN",
                        "colab",
                        &format!("colab poller tick error: {err:#}"),
                    );
                }
            },
            Err(err) => {
                db::append_swarm_log(
                    ws,
                    "WARN",
                    "colab",
                    &format!("colab poller DB open error: {err:#}"),
                );
            }
        }

        let sleep_secs = if is_active {
            ws.config.colab.active_poll_secs.max(5)
        } else {
            ws.config.colab.idle_poll_secs.max(10)
        };
        for _ in 0..sleep_secs {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            thread::sleep(Duration::from_secs(1));
        }
    }
}

fn query_colab_jobs(conn: &Connection, active_only: bool, limit: i64) -> Result<Vec<ColabJobView>> {
    let sql = if active_only {
        "SELECT cj.job_id, j.name, j.peer_id, j.item_id, j.status,
                cj.session_name, cj.endpoint, cj.gpu_type, cj.high_mem,
                cj.cu_cap, cj.max_run_secs, cj.cu_start, cj.cu_end, cj.cu_spent,
                cj.state, cj.stop_reason, cj.created_at, cj.started_at, cj.ended_at,
                cj.teardown_verified
           FROM colab_jobs cj
           JOIN jobs j ON j.id = cj.job_id
          WHERE cj.state IN ('provisioning', 'running', 'tearing_down', 'teardown_unverified')
             OR cj.teardown_verified = 0
          ORDER BY cj.job_id DESC
          LIMIT ?1"
    } else {
        "SELECT cj.job_id, j.name, j.peer_id, j.item_id, j.status,
                cj.session_name, cj.endpoint, cj.gpu_type, cj.high_mem,
                cj.cu_cap, cj.max_run_secs, cj.cu_start, cj.cu_end, cj.cu_spent,
                cj.state, cj.stop_reason, cj.created_at, cj.started_at, cj.ended_at,
                cj.teardown_verified
           FROM colab_jobs cj
           JOIN jobs j ON j.id = cj.job_id
          WHERE cj.state NOT IN ('provisioning', 'running', 'tearing_down', 'teardown_unverified')
            AND cj.teardown_verified = 1
          ORDER BY cj.job_id DESC
          LIMIT ?1"
    };

    let mut stmt = conn.prepare(sql)?;
    let rows = stmt
        .query_map(params![limit], |r| {
            Ok(ColabJobView {
                job_id: r.get(0)?,
                job_name: r.get(1)?,
                peer_id: r.get(2)?,
                item_id: r.get(3)?,
                job_status: r.get(4)?,
                session_name: r.get(5)?,
                endpoint: r.get(6)?,
                gpu_type: r.get(7)?,
                high_mem: r.get::<_, i64>(8)? != 0,
                cu_cap: r.get(9)?,
                max_run_secs: r.get::<_, i64>(10)?.max(0) as u64,
                cu_start: r.get(11)?,
                cu_end: r.get(12)?,
                cu_spent: r.get(13)?,
                cu_spent_unverified: {
                    let st: String = r.get(14)?;
                    let tv: i64 = r.get(19)?;
                    let in_flight = matches!(st.as_str(), "provisioning" | "running" | "tearing_down");
                    st == "teardown_unverified" || (tv == 0 && !in_flight)
                },
                cu_spent_is_running_estimate: {
                    let st: String = r.get(14)?;
                    matches!(st.as_str(), "provisioning" | "running" | "tearing_down")
                },
                state: r.get(14)?,
                stop_reason: r.get(15)?,
                created_at: r.get(16)?,
                started_at: r.get(17)?,
                ended_at: r.get(18)?,
                teardown_verified: r.get::<_, i64>(19)? != 0,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Build the read-only `colab` overview payload from SQLite (never spawns `colab` subprocesses).
/// Preserves the latest non-null `sessions_json` (and its timestamp) across usage-only snapshots!
pub fn build_colab_overview(ws: &Workspace, conn: &Connection) -> Result<ColabOverview> {
    let latest: Option<(String, Option<f64>, Option<f64>, i64, Option<String>, Option<String>)> =
        conn.query_row(
            "SELECT sampled_at, balance_cu, usage_rate_cu_hr, active_assignments, sessions_json, error
               FROM colab_telemetry
              ORDER BY id DESC
              LIMIT 1",
            [],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .optional()?;

    let (
        last_sampled_at,
        mut balance_cu,
        mut usage_rate_cu_hr,
        active_assignments,
        latest_sessions_json,
        error,
    ) = match latest {
        Some((ts, bal, rate, assigns, sjson, err)) => (Some(ts), bal, rate, assigns, sjson, err),
        None => (None, None, None, 0, None, None),
    };

    // Preserve most recent known balance if latest tick errored with NULL balance
    if balance_cu.is_none() {
        if let Ok(Some((bal, rate))) = conn
            .query_row(
                "SELECT balance_cu, usage_rate_cu_hr
                   FROM colab_telemetry
                  WHERE balance_cu IS NOT NULL
                  ORDER BY id DESC
                  LIMIT 1",
                [],
                |r| Ok((r.get::<_, Option<f64>>(0)?, r.get::<_, Option<f64>>(1)?)),
            )
            .optional()
        {
            balance_cu = bal;
            if usage_rate_cu_hr.is_none() {
                usage_rate_cu_hr = rate;
            }
        }
    }

    // Preserve latest non-null `sessions_json` (with its timestamp) across usage-only ticks!
    let (sessions_sampled_at, sessions_json_str) = match latest_sessions_json {
        Some(s) => (last_sampled_at.clone(), Some(s)),
        None => conn
            .query_row(
                "SELECT sampled_at, sessions_json
                   FROM colab_telemetry
                  WHERE sessions_json IS NOT NULL
                  ORDER BY id DESC
                  LIMIT 1",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?
            .map(|(ts, s)| (Some(ts), Some(s)))
            .unwrap_or((None, None)),
    };

    let active_sessions: Vec<ColabSessionInfo> = sessions_json_str
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    let unmanaged_sessions_count = active_sessions.iter().filter(|s| !s.swarm_owned).count();

    let active_jobs = query_colab_jobs(conn, true, 50)?;
    let recent_jobs = query_colab_jobs(conn, false, 20)?;
    let unverified_teardown_count = active_jobs
        .iter()
        .filter(|j| j.state == "teardown_unverified")
        .count();

    let cutoff_24h = (Utc::now() - ChronoDuration::hours(24)).to_rfc3339();
    let cutoff_30d = (Utc::now() - ChronoDuration::days(30)).to_rfc3339();
    let total_cu_spent_24h: f64 = conn
        .query_row(
            "SELECT COALESCE(SUM(cu_spent), 0.0) FROM colab_jobs WHERE created_at >= ?1",
            params![cutoff_24h],
            |r| r.get(0),
        )
        .unwrap_or(0.0);
    let total_cu_spent_30d: f64 = conn
        .query_row(
            "SELECT COALESCE(SUM(cu_spent), 0.0) FROM colab_jobs WHERE created_at >= ?1",
            params![cutoff_30d],
            |r| r.get(0),
        )
        .unwrap_or(0.0);
    let unknown_spend_jobs_24h: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM colab_jobs
              WHERE created_at >= ?1
                AND cu_spent IS NULL
                AND state NOT IN ('provisioning', 'running', 'tearing_down')",
            params![cutoff_24h],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize;
    let unknown_spend_jobs_30d: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM colab_jobs
              WHERE created_at >= ?1
                AND cu_spent IS NULL
                AND state NOT IN ('provisioning', 'running', 'tearing_down')",
            params![cutoff_30d],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize;
    let unverified_spend_jobs_24h: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM colab_jobs
              WHERE created_at >= ?1
                AND (state = 'teardown_unverified'
                     OR (teardown_verified = 0 AND state NOT IN ('provisioning', 'running', 'tearing_down')))",
            params![cutoff_24h],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize;
    let unverified_spend_jobs_30d: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM colab_jobs
              WHERE created_at >= ?1
                AND (state = 'teardown_unverified'
                     OR (teardown_verified = 0 AND state NOT IN ('provisioning', 'running', 'tearing_down')))",
            params![cutoff_30d],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize;
    let running_estimate_jobs_24h: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM colab_jobs
              WHERE created_at >= ?1
                AND state IN ('provisioning', 'running', 'tearing_down')",
            params![cutoff_24h],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize;
    let running_estimate_jobs_30d: usize = conn
        .query_row(
            "SELECT COUNT(*) FROM colab_jobs
              WHERE created_at >= ?1
                AND state IN ('provisioning', 'running', 'tearing_down')",
            params![cutoff_30d],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize;

    let low_balance = balance_cu
        .map(|b| b < ws.config.colab.warn_low_balance_cu)
        .unwrap_or(false);

    Ok(ColabOverview {
        enabled: ws.config.colab.enabled,
        balance_cu,
        usage_rate_cu_hr,
        active_assignments,
        max_concurrent_jobs: ws.config.colab.max_concurrent_jobs,
        warn_low_balance_cu: ws.config.colab.warn_low_balance_cu,
        low_balance,
        default_gpu: ws.config.colab.default_gpu.clone(),
        last_sampled_at,
        sessions_sampled_at,
        error,
        active_sessions,
        active_jobs,
        recent_jobs,
        total_cu_spent_24h,
        total_cu_spent_30d,
        unknown_spend_jobs_24h,
        unknown_spend_jobs_30d,
        unverified_spend_jobs_24h,
        unverified_spend_jobs_30d,
        running_estimate_jobs_24h,
        running_estimate_jobs_30d,
        unmanaged_sessions_count,
        unverified_teardown_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_colab_usage_normal_and_active() {
        let idle = "Current balance: 5000.00 compute units\nUsage rate: 0.00/hr\nActive assignments: 0\n";
        let u = parse_colab_usage(idle).unwrap();
        assert_eq!(u.balance_cu, 5000.0);
        assert_eq!(u.usage_rate_cu_hr, 0.0);
        assert_eq!(u.active_assignments, 0);

        let active = "Current balance: 4,988.80 compute units\nUsage rate: 11.20/hr\nActive assignments: 1\n";
        let u2 = parse_colab_usage(active).unwrap();
        assert!((u2.balance_cu - 4988.80).abs() < 1e-6);
        assert!((u2.usage_rate_cu_hr - 11.20).abs() < 1e-6);
        assert_eq!(u2.active_assignments, 1);

        assert!(
            parse_colab_usage("[colab] Warning: failed to fetch compute-unit info: token expired")
                .is_err()
        );
    }

    #[test]
    fn test_parse_colab_sessions_fail_closed_and_valid() {
        let empty = "[colab] No active sessions found on server.\n";
        assert!(parse_colab_sessions(empty).unwrap().is_empty());

        let sample = "\
[ps-j42-oracle] m-s-abc123 | Hardware: G4 | Shape: STANDARD | Variant: GPU
[?] m-s-orphan99 | Hardware: A100 | Shape: HIGH_RAM | Variant: GPU | Status: IDLE
[tj-notebook] m-s-human77 | Hardware: T4 | Shape: STANDARD | Variant: GPU
";
        let parsed = parse_colab_sessions(sample).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].name, "ps-j42-oracle");
        assert_eq!(parsed[0].endpoint, "m-s-abc123");
        assert_eq!(parsed[0].hardware, "G4");
        assert_eq!(parsed[0].shape, "STANDARD");
        assert_eq!(parsed[0].variant, "GPU");
        assert_eq!(parsed[0].status, None);

        assert_eq!(parsed[1].name, "?");
        assert_eq!(parsed[1].endpoint, "m-s-orphan99");
        assert_eq!(parsed[1].status.as_deref(), Some("IDLE"));

        assert_eq!(parsed[2].name, "tj-notebook");
        assert_eq!(parsed[2].endpoint, "m-s-human77");

        // Fail-closed on empty, banner/warning, malformed, or missing endpoint!
        assert!(parse_colab_sessions("").is_err(), "blank output must fail closed");
        assert!(parse_colab_sessions("   \n\t\n").is_err(), "whitespace must fail closed");
        assert!(
            parse_colab_sessions("[colab] Warning: OAuth token refresh failed").is_err(),
            "warning banner must fail closed, never parse as empty"
        );
        assert!(
            parse_colab_sessions("Traceback (most recent call last):").is_err(),
            "traceback must fail closed"
        );
        assert!(
            parse_colab_sessions("[ps-j1] ").is_err(),
            "missing endpoint must fail closed"
        );
        assert!(
            parse_colab_sessions("[ps-j1] m-s-abc | malformed-no-colon").is_err(),
            "malformed metadata segment must fail closed"
        );

        // Known colab-cli version update notice banner is tolerated alongside a valid marker or sessions,
        // but update-notice-only output with no marker or sessions MUST still fail closed!
        let update_banner = "\
[colab] A new version of Colab CLI is available: 0.8.1 (current: 0.8.0)
[colab] Run 'colab update' to update.
[colab] To silence this check, set \"enable_update_check\": false in ~/.config/colab-cli/settings.json
";
        assert!(
            parse_colab_sessions(update_banner).is_err(),
            "update notice alone without empty marker or sessions must fail closed"
        );
        assert!(
            parse_colab_sessions(&format!("{update_banner}\n{empty}"))
                .unwrap()
                .is_empty()
        );
        let with_banner = parse_colab_sessions(&format!("{update_banner}\n{sample}")).unwrap();
        assert_eq!(with_banner.len(), 3);
        assert_eq!(with_banner[0].name, "ps-j42-oracle");
    }

    #[test]
    fn test_make_session_name_and_sync_spec() {
        assert_eq!(make_session_name("ps-j", 42, "Oracle Test!"), "ps-j42-oracle-test");
        let long = make_session_name("ps-j", 123, &"a".repeat(80));
        assert!(long.len() <= 48);
        assert!(long.starts_with("ps-j123-"));

        assert_eq!(
            parse_sync_spec("/tmp/a.py:/content/a.py", "--sync-in").unwrap(),
            ("/tmp/a.py".to_string(), "/content/a.py".to_string())
        );
        assert!(parse_sync_spec("no-colon", "--sync-in").is_err());
        assert!(parse_sync_spec(":/content/a.py", "--sync-in").is_err());
        assert!(parse_sync_spec("/tmp/a.py:", "--sync-in").is_err());
    }

    #[test]
    fn test_v16_to_v17_migration_and_usage_only_preserves_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"[project]
name = "colab-mig-test"
master = "agy"

[colab]
enabled = true
warn_low_balance_cu = 300.0

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
"#,
        )
        .unwrap();

        let db_path = repo.join("peerswarm.state/work/peerswarm.db");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO schema_meta(key, value) VALUES ('version', '16');",
            )
            .unwrap();
        }

        let conn = db::open_db(&db_path).unwrap();
        assert_eq!(db::get_meta(&conn, "version").as_deref(), Some(db::SCHEMA_VERSION));
        drop(conn);
        let conn = db::open_db(&db_path).unwrap();
        assert_eq!(db::get_meta(&conn, "version").as_deref(), Some(db::SCHEMA_VERSION));

        let expected_state = repo.join("peerswarm.state");
        let ws = Workspace::load_from_root_with_state_dir(repo, Some(expected_state.clone())).unwrap();
        assert_eq!(ws.state_dir, expected_state);
        assert!(ws.db_path.starts_with(tmp.path()));
        let sess = vec![ColabSessionInfo {
            name: "ps-j1-run".to_string(),
            endpoint: "m-s-ep1".to_string(),
            hardware: "G4".to_string(),
            shape: "STANDARD".to_string(),
            variant: "GPU".to_string(),
            status: None,
            swarm_owned: true,
            owned_job_id: Some(1),
            config_path: None,
        }];
        let good = ColabUsage {
            balance_cu: 210.5,
            usage_rate_cu_hr: 11.2,
            active_assignments: 1,
        };
        let ts_full = now_iso();
        record_telemetry(&conn, &ts_full, Some(&good), Some(&sess), None).unwrap();

        // Usage-only snapshot (sessions = None) MUST NOT wipe active_sessions!
        let updated = ColabUsage {
            balance_cu: 208.0,
            usage_rate_cu_hr: 11.2,
            active_assignments: 1,
        };
        record_telemetry(&conn, &now_iso(), Some(&updated), None, None).unwrap();
        // Error snapshot also preserves last known balance AND sessions!
        record_telemetry(&conn, &now_iso(), None, None, Some("usage: oauth expired")).unwrap();

        let ov = build_colab_overview(&ws, &conn).unwrap();
        assert!(ov.enabled);
        assert_eq!(ov.balance_cu, Some(208.0));
        assert!(ov.low_balance, "208.0 < 300.0 warn_low_balance_cu");
        assert_eq!(ov.error.as_deref(), Some("usage: oauth expired"));
        assert_eq!(ov.active_sessions.len(), 1, "usage-only telemetry must not wipe sessions");
        assert_eq!(ov.active_sessions[0].endpoint, "m-s-ep1");
        assert_eq!(ov.sessions_sampled_at.as_deref(), Some(ts_full.as_str()));
        assert_eq!(ov.default_gpu, "G4");
        assert_eq!(ov.max_concurrent_jobs, 2);
    }

    #[test]
    fn test_correlate_sessions_requires_durable_endpoint_proof() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"[project]
name = "colab-proof-test"
master = "agy"

[colab]
enabled = true
session_prefix = "ps-j"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
"#,
        )
        .unwrap();

        let expected_state = repo.join("peerswarm.state");
        let ws = Workspace::load_from_root_with_state_dir(repo, Some(expected_state.clone())).unwrap();
        assert_eq!(ws.state_dir, expected_state);
        assert!(ws.db_path.starts_with(tmp.path()));
        let conn = db::open_workspace_db(&ws).unwrap();
        let now = now_iso();
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, last_checked_at, exec_mode)
             VALUES ('j1', 'u1.service', 'colab', 'agy', '.', '[]', 'true', 'a.log', 'a.exit', 'running', ?1, ?1, 'colab')",
            params![now],
        )
        .unwrap();
        let jid = conn.last_insert_rowid();
        let cfg = job_colab_config_path(&ws, jid);
        conn.execute(
            "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, teardown_verified)
             VALUES (?1, 'ps-j1-j1', 'm-s-real-ep', ?2, 'G4', 0, 10.0, 600, 'running', ?3, 0)",
            params![jid, cfg.display().to_string(), now],
        )
        .unwrap();

        let mut sessions = vec![
            // 1. Exact durable endpoint match (even shown as "?" in default colab sessions) -> PROVEN!
            ColabSessionInfo {
                name: "?".into(),
                endpoint: "m-s-real-ep".into(),
                hardware: "G4".into(),
                shape: "STANDARD".into(),
                variant: "GPU".into(),
                status: None,
                swarm_owned: false,
                owned_job_id: None,
                config_path: None,
            },
            // 2. Human session with SAME NAME as swarm job, DIFFERENT endpoint -> NOT PROVEN!
            ColabSessionInfo {
                name: "ps-j1-j1".into(),
                endpoint: "m-s-human-other".into(),
                hardware: "A100".into(),
                shape: "HIGH_RAM".into(),
                variant: "GPU".into(),
                status: None,
                swarm_owned: false,
                owned_job_id: None,
                config_path: None,
            },
            // 3. Human session matching prefix `ps-j999-mine` -> NOT PROVEN!
            ColabSessionInfo {
                name: "ps-j999-mine".into(),
                endpoint: "m-s-human-prefix".into(),
                hardware: "T4".into(),
                shape: "STANDARD".into(),
                variant: "GPU".into(),
                status: None,
                swarm_owned: false,
                owned_job_id: None,
                config_path: None,
            },
        ];

        correlate_sessions(&ws, &conn, &mut sessions);
        assert!(sessions[0].swarm_owned, "exact durable endpoint must be proven");
        assert_eq!(sessions[0].name, "ps-j1-j1");
        assert_eq!(sessions[0].owned_job_id, Some(jid));

        assert!(!sessions[1].swarm_owned, "same name at different endpoint MUST NOT be swarm_owned");
        assert!(sessions[1].owned_job_id.is_none());

        assert!(!sessions[2].swarm_owned, "prefix-only match MUST NOT be swarm_owned");
        assert!(sessions[2].owned_job_id.is_none());
    }

    #[test]
    fn test_review151_excludes_probe_dirs_historical_verified_and_refuses_mismatched_stop_cfg() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work/colab/probe-xyz")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"[project]
name = "colab-r151-test"
master = "agy"

[colab]
enabled = true
colab_bin = "/bin/false"
session_prefix = "ps-j"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"
"#,
        )
        .unwrap();

        let expected_state = repo.join("peerswarm.state");
        let ws = Workspace::load_from_root_with_state_dir(repo, Some(expected_state.clone())).unwrap();
        assert_eq!(ws.state_dir, expected_state);
        assert!(ws.db_path.starts_with(tmp.path()));
        let conn = db::open_workspace_db(&ws).unwrap();
        let now = now_iso();

        // 1. Arbitrary non-job subdir `work/colab/probe-xyz/sessions.json`
        std::fs::write(
            ws.work_dir.join("colab/probe-xyz/sessions.json"),
            serde_json::json!({
                "ps-j777-probe": { "name": "ps-j777-probe", "endpoint": "m-s-probe-ep" }
            })
            .to_string(),
        )
        .unwrap();

        // 2. Historical verified-ended job (`teardown_verified = 1`, `state = 'stopped'`)
        conn.execute(
            "INSERT INTO jobs (name, unit_name, host, peer_id, workdir, locks_json, command, log_path, exit_file, status, started_at, finished_at, last_checked_at, exec_mode)
             VALUES ('hist', 'uh.service', 'colab', 'agy', '.', '[]', 'true', 'h.log', 'h.exit', 'succeeded', ?1, ?1, ?1, 'colab')",
            params![now],
        )
        .unwrap();
        let hist_jid = conn.last_insert_rowid();
        let hist_cfg = job_colab_config_path(&ws, hist_jid);
        std::fs::create_dir_all(hist_cfg.parent().unwrap()).unwrap();
        std::fs::write(
            &hist_cfg,
            serde_json::json!({
                format!("ps-j{hist_jid}-hist"): { "name": format!("ps-j{hist_jid}-hist"), "endpoint": "m-s-hist-ep" }
            })
            .to_string(),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO colab_jobs (job_id, session_name, endpoint, config_path, gpu_type, high_mem, cu_cap, max_run_secs, state, created_at, ended_at, teardown_verified)
             VALUES (?1, ?2, 'm-s-hist-ep', ?3, 'G4', 0, 10.0, 600, 'stopped', ?4, ?4, 1)",
            params![hist_jid, format!("ps-j{hist_jid}-hist"), hist_cfg.display().to_string(), now],
        )
        .unwrap();

        let mut sessions = vec![
            ColabSessionInfo {
                name: "ps-j777-probe".into(),
                endpoint: "m-s-probe-ep".into(),
                hardware: "G4".into(),
                shape: "STANDARD".into(),
                variant: "GPU".into(),
                status: None,
                swarm_owned: false,
                owned_job_id: None,
                config_path: None,
            },
            ColabSessionInfo {
                name: format!("ps-j{hist_jid}-hist"),
                endpoint: "m-s-hist-ep".into(),
                hardware: "G4".into(),
                shape: "STANDARD".into(),
                variant: "GPU".into(),
                status: None,
                swarm_owned: false,
                owned_job_id: None,
                config_path: None,
            },
        ];

        correlate_sessions(&ws, &conn, &mut sessions);
        assert!(
            !sessions[0].swarm_owned,
            "arbitrary work/colab/probe-* subdir MUST NEVER confer swarm ownership"
        );
        assert!(
            !sessions[1].swarm_owned,
            "historical teardown_verified=1 job MUST NEVER confer swarm ownership"
        );

        // 3. `stop_and_verify_proven_session` MUST REFUSE before invoking `colab stop` when
        //    isolated `sessions.json` maps `session_name` to a DIFFERENT endpoint or lacks it!
        let bad_cfg = ws.work_dir.join("colab/job-999/sessions.json");
        std::fs::create_dir_all(bad_cfg.parent().unwrap()).unwrap();
        std::fs::write(
            &bad_cfg,
            serde_json::json!({
                "ps-j999-test": { "name": "ps-j999-test", "endpoint": "m-s-different-ep" }
            })
            .to_string(),
        )
        .unwrap();
        let err_mismatch =
            stop_and_verify_proven_session(&ws, &bad_cfg, "ps-j999-test", "m-s-expected-ep")
                .unwrap_err();
        assert!(
            err_mismatch.to_string().contains("refusing `colab stop`"),
            "expected config-to-endpoint mismatch refusal, got: {err_mismatch}"
        );

        let err_missing =
            stop_and_verify_proven_session(&ws, &bad_cfg, "ps-j999-other", "m-s-expected-ep")
                .unwrap_err();
        assert!(
            err_missing.to_string().contains("refusing `colab stop`"),
            "expected missing key refusal, got: {err_missing}"
        );
    }

    #[test]
    fn test_ensure_colab_ssh_identity_isolated_permissions_idempotent_and_ssh_args() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work/data")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"colab-ssh-key\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n",
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();

        let home_ssh = std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".ssh"));
        let home_ssh_existed_before = home_ssh.as_ref().map(|p| p.exists()).unwrap_or(false);

        // 1. First call creates 0700 secrets/ + secrets/colab/ (OUTSIDE work/) + 0600 Ed25519 keypair
        let key_path = ensure_colab_ssh_identity(&ws).unwrap();
        let secrets_dir = ws.state_dir.join("secrets");
        let colab_dir = secrets_dir.join("colab");
        let pub_path = colab_dir.join("ssh_ed25519.pub");
        assert_eq!(key_path, colab_dir.join("ssh_ed25519"));
        assert!(!key_path.starts_with(&ws.work_dir), "key must live OUTSIDE work/");
        assert!(key_path.is_file());
        assert!(pub_path.is_file());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let sec_mode = std::fs::metadata(&secrets_dir).unwrap().permissions().mode() & 0o7777;
            let dir_mode = std::fs::metadata(&colab_dir).unwrap().permissions().mode() & 0o7777;
            let key_mode = std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o7777;
            let pub_mode = std::fs::metadata(&pub_path).unwrap().permissions().mode() & 0o7777;
            assert_eq!(sec_mode, 0o700, "secrets/ dir must have 0700 mode");
            assert_eq!(dir_mode, 0o700, "secrets/colab/ dir must have 0700 mode");
            assert_eq!(key_mode, 0o600, "ssh_ed25519 private key must have 0600 mode");
            assert_eq!(pub_mode & 0o022, 0, "ssh_ed25519.pub must not be group/world writable");
        }

        let priv_bytes_1 = std::fs::read(&key_path).unwrap();
        let pub_text_1 = std::fs::read_to_string(&pub_path).unwrap();
        assert!(
            pub_text_1.starts_with("ssh-ed25519 "),
            "expected Ed25519 public key, got: {pub_text_1}"
        );
        assert!(
            pub_text_1.contains("peerswarm-colab"),
            "expected peerswarm-colab comment, got: {pub_text_1}"
        );

        // 2. Idempotent on repeat calls (identical keypair bytes, never regenerated)
        let key_path_2 = ensure_colab_ssh_identity(&ws).unwrap();
        assert_eq!(key_path_2, key_path);
        assert!(
            std::fs::read(&key_path).unwrap() == priv_bytes_1,
            "dedicated Colab private key bytes unexpectedly changed across idempotent call"
        );
        assert_eq!(std::fs::read_to_string(&pub_path).unwrap(), pub_text_1);

        // 3. Artifact path resolver refuses traversal AND symlinks to `secrets/colab/ssh_ed25519`!
        assert!(
            crate::summarizer::resolve_safe_artifact_path(&ws, "../secrets/colab/ssh_ed25519").is_none(),
            "artifact resolver must refuse ../secrets/colab/ssh_ed25519"
        );
        assert!(
            crate::summarizer::resolve_safe_artifact_path(&ws, "../../secrets/colab/ssh_ed25519").is_none(),
            "artifact resolver must refuse ../../secrets/colab/ssh_ed25519"
        );
        #[cfg(unix)]
        {
            let sym_in_data = ws.data_dir.join("leaked-key.txt");
            std::os::unix::fs::symlink(&key_path, &sym_in_data).unwrap();
            assert!(
                crate::summarizer::resolve_safe_artifact_path(&ws, "leaked-key.txt").is_none(),
                "artifact resolver must refuse symlink in work/data pointing to secrets/colab/ssh_ed25519"
            );
            assert!(
                crate::summarizer::resolve_safe_artifact_path(&ws, "data/leaked-key.txt").is_none(),
                "artifact resolver must refuse data/ symlink pointing to secrets/colab/ssh_ed25519"
            );
        }

        // 4. Direct hermetic OpenSSH `ssh` args include strict isolation options + `--proxy-mode` ProxyCommand
        let cfg_path = ws.work_dir.join("colab/job-1/sessions.json");
        let cmd = vec!["python3".to_string(), "-c".to_string(), "print(1)".to_string()];
        let ssh_args = build_colab_openssh_args("colab", &cfg_path, "ps-j1-smoke", &key_path, &cmd);
        assert!(ssh_args.windows(2).any(|w| w == ["-F", "/dev/null"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "IdentitiesOnly=yes"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "IdentityAgent=none"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "ForwardAgent=no"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "ForwardX11=no"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "ClearAllForwardings=yes"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "BatchMode=yes"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "UserKnownHostsFile=/dev/null"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-o", "GlobalKnownHostsFile=/dev/null"]));
        assert!(ssh_args.windows(2).any(|w| w == ["-i", key_path.to_str().unwrap()]));
        let proxy_opt = ssh_args
            .iter()
            .find(|a| a.starts_with("ProxyCommand="))
            .expect("expected ProxyCommand option");
        assert!(proxy_opt.contains("--proxy-mode"), "got: {proxy_opt}");
        assert!(proxy_opt.contains("ps-j1-smoke"), "got: {proxy_opt}");
        assert!(proxy_opt.contains(key_path.to_str().unwrap()), "got: {proxy_opt}");
        assert_eq!(ssh_args[ssh_args.len() - 3], "-T");
        assert_eq!(ssh_args[ssh_args.len() - 2], COLAB_SSH_TARGET);
        assert!(ssh_args[ssh_args.len() - 1].starts_with("cd /content 2>/dev/null; "));

        // 5. Security fail-closed checks: bad permissions, symlinks, and partial keypair MUST fail!
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            // (a) 0644 private key -> refused (and error leaks zero key bytes)
            std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o644)).unwrap();
            let err_priv = ensure_colab_ssh_identity(&ws).unwrap_err();
            let err_priv_s = format!("{err_priv:#}");
            assert!(err_priv_s.contains("unsafe permissions"), "got: {err_priv_s}");
            assert!(!err_priv_s.contains("BEGIN OPENSSH PRIVATE KEY"));
            std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();

            // (b) 0664 .pub -> refused
            std::fs::set_permissions(&pub_path, std::fs::Permissions::from_mode(0o664)).unwrap();
            assert!(ensure_colab_ssh_identity(&ws).is_err());
            std::fs::set_permissions(&pub_path, std::fs::Permissions::from_mode(0o600)).unwrap();

            // (c) 0755 secrets/colab dir -> refused
            std::fs::set_permissions(&colab_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(ensure_colab_ssh_identity(&ws).is_err());
            std::fs::set_permissions(&colab_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

            // (d) Partial keypair (missing .pub) -> refuses rather than overwriting existing private key!
            let saved_pub = std::fs::read(&pub_path).unwrap();
            std::fs::remove_file(&pub_path).unwrap();
            let err_partial = ensure_colab_ssh_identity(&ws).unwrap_err();
            assert!(
                format!("{err_partial:#}").contains("incomplete/empty"),
                "got: {err_partial:#}"
            );
            assert!(
                std::fs::read(&key_path).unwrap() == priv_bytes_1,
                "existing private key must NEVER be overwritten on partial keypair error"
            );
            std::fs::write(&pub_path, &saved_pub).unwrap();
            std::fs::set_permissions(&pub_path, std::fs::Permissions::from_mode(0o600)).unwrap();

            // (e) Symlinked private key -> refused
            let outside_key = tmp.path().join("outside-key");
            std::fs::write(&outside_key, &priv_bytes_1).unwrap();
            std::fs::set_permissions(&outside_key, std::fs::Permissions::from_mode(0o600)).unwrap();
            std::fs::remove_file(&key_path).unwrap();
            std::os::unix::fs::symlink(&outside_key, &key_path).unwrap();
            let err_sym = ensure_colab_ssh_identity(&ws).unwrap_err();
            assert!(format!("{err_sym:#}").contains("symlink"), "got: {err_sym:#}");
        }

        // 6. Never creates or touches `$HOME/.ssh`
        if !home_ssh_existed_before {
            if let Some(p) = home_ssh {
                assert!(
                    !p.exists(),
                    "ensure_colab_ssh_identity must NEVER touch ~/.ssh ({})",
                    p.display()
                );
            }
        }
    }

    #[test]
    fn test_colab_openssh_policy_hermetic_ssh_g_overrides_hostile_ssh_config() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"colab-ssh-g\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n",
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();
        let key_path = ensure_colab_ssh_identity(&ws).unwrap();

        // Hostile SSH config fixture attempting to enable forwarding, host agent, extra identity
        // files, and custom known_hosts. Note: OpenSSH resolves default `~/.ssh/config` via
        // `getpwuid` rather than solely `$HOME`, so we first run an offline positive control
        // (`ssh -G -F <hostile_cfg>`) proving the fixture genuinely enables hostile settings when
        // loaded, and then verify our production policy args explicitly pass `-F /dev/null` plus
        // isolated `-o` flags and produce a hermetic effective policy under `ssh -G`.
        let poison_home = tmp.path().join("poison-home");
        std::fs::create_dir_all(poison_home.join(".ssh")).unwrap();
        let decoy_key = tmp.path().join("decoy_host_key");
        std::fs::write(&decoy_key, "DECOY").unwrap();
        let hostile_cfg = poison_home.join(".ssh/config");
        std::fs::write(
            &hostile_cfg,
            format!(
                "Host *\n  ForwardAgent yes\n  ForwardX11 yes\n  IdentityFile {}\n  IdentityAgent /tmp/decoy-agent.sock\n  IdentitiesOnly no\n  UserKnownHostsFile /tmp/decoy_known_hosts\n",
                decoy_key.display()
            ),
        )
        .unwrap();

        // Offline positive control: verify the hostile fixture actually alters `ssh -G` policy.
        let ctrl = Command::new("ssh")
            .arg("-G")
            .arg("-F")
            .arg(&hostile_cfg)
            .arg(COLAB_SSH_TARGET)
            .stdin(Stdio::null())
            .output()
            .expect("failed running offline positive-control `ssh -G -F <hostile_cfg>`");
        assert!(
            ctrl.status.success(),
            "positive-control `ssh -G` failed: stderr={}",
            String::from_utf8_lossy(&ctrl.stderr)
        );
        let ctrl_text = String::from_utf8_lossy(&ctrl.stdout);
        let ctrl_lines: Vec<&str> = ctrl_text.lines().collect();
        assert!(ctrl_lines.contains(&"forwardagent yes"), "positive control missing `forwardagent yes`");
        assert!(ctrl_lines.contains(&"forwardx11 yes"), "positive control missing `forwardx11 yes`");
        assert!(ctrl_lines.contains(&"identitiesonly no"), "positive control missing `identitiesonly no`");
        assert!(
            ctrl_lines.contains(&"identityagent /tmp/decoy-agent.sock"),
            "positive control missing `identityagent /tmp/decoy-agent.sock`"
        );
        let decoy_id_line = format!("identityfile {}", decoy_key.display());
        assert!(
            ctrl_lines.contains(&decoy_id_line.as_str()),
            "positive control missing `{decoy_id_line}`"
        );
        assert!(
            ctrl_lines.contains(&"userknownhostsfile /tmp/decoy_known_hosts"),
            "positive control missing `userknownhostsfile /tmp/decoy_known_hosts`"
        );

        let cfg_path = ws.work_dir.join("colab/job-1/sessions.json");
        let proxy_cmd = build_colab_proxy_command("/usr/local/bin/colab", &cfg_path, "ps-j1-g", &key_path);
        let policy_args = build_colab_openssh_policy_args(&proxy_cmd, &key_path);
        assert!(
            policy_args.windows(2).any(|w| w == ["-F", "/dev/null"]),
            "production OpenSSH policy args MUST include `-F /dev/null`: {policy_args:?}"
        );
        let mut args = vec!["-G".to_string()];
        args.extend(policy_args);
        args.push(COLAB_SSH_TARGET.to_string());

        let out = Command::new("ssh")
            .env("HOME", &poison_home)
            .env("SSH_AUTH_SOCK", "/tmp/decoy-env-agent.sock")
            .env("SSH_AGENT_PID", "99999")
            .args(&args)
            .stdin(Stdio::null())
            .output()
            .expect("failed running `ssh -G` to verify effective OpenSSH policy");
        assert!(
            out.status.success(),
            "`ssh -G` failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        let lines: Vec<&str> = text.lines().collect();

        assert!(lines.contains(&"user root"), "expected `user root`, got:\n{text}");
        assert!(lines.contains(&"hostname colab-runtime"), "expected `hostname colab-runtime`");
        assert!(lines.contains(&"identitiesonly yes"), "expected `identitiesonly yes`");
        assert!(lines.contains(&"identityagent none"), "expected `identityagent none`");
        assert!(lines.contains(&"forwardagent no"), "expected `forwardagent no`");
        assert!(lines.contains(&"forwardx11 no"), "expected `forwardx11 no`");
        assert!(lines.contains(&"clearallforwardings yes"), "expected `clearallforwardings yes`");
        assert!(lines.contains(&"batchmode yes"), "expected `batchmode yes`");
        assert!(lines.contains(&"userknownhostsfile /dev/null"), "expected `userknownhostsfile /dev/null`");
        assert!(lines.contains(&"globalknownhostsfile /dev/null"), "expected `globalknownhostsfile /dev/null`");

        let expected_proxy_line = format!("proxycommand {proxy_cmd}");
        assert!(
            lines.contains(&expected_proxy_line.as_str()),
            "expected `{expected_proxy_line}` in `ssh -G` output"
        );

        let id_files: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|l| l.starts_with("identityfile "))
            .collect();
        let expected_id = format!("identityfile {}", key_path.display());
        assert_eq!(
            id_files,
            vec![expected_id.as_str()],
            "OpenSSH effective policy MUST contain ONLY our dedicated Colab key, got: {id_files:?}"
        );
    }

    #[test]
    fn test_ensure_colab_ssh_identity_rejects_corrupted_encrypted_rsa_and_mismatched_keys() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            "[project]\nname = \"colab-crypto\"\nmaster = \"agy\"\n\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"neon\"\n",
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();

        // Seed valid keypair first so secrets/colab/ exists with 0700.
        let key_path = ensure_colab_ssh_identity(&ws).unwrap();
        let pub_path = key_path.with_extension("pub");
        let valid_priv = std::fs::read(&key_path).unwrap();
        let valid_pub = std::fs::read(&pub_path).unwrap();

        let write_strict = |p: &Path, bytes: &[u8]| {
            std::fs::write(p, bytes).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
        };

        // 1. Corrupted private key bytes -> rejected without leaking bytes
        write_strict(&key_path, b"NOT_A_VALID_OPENSSH_KEY_SENTINEL_12345\n");
        let err_corrupt = format!("{:#}", ensure_colab_ssh_identity(&ws).unwrap_err());
        assert!(err_corrupt.contains("corrupted, unusable, or passphrase-encrypted"), "got: {err_corrupt}");
        assert!(!err_corrupt.contains("SENTINEL_12345"));

        // 2. Passphrase-encrypted Ed25519 key -> rejected non-interactively without leaking passphrase/key
        let enc_key = tmp.path().join("enc_ed25519");
        let enc_status = Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "test-passphrase-sentinel", "-f"])
            .arg(&enc_key)
            .stdin(Stdio::null())
            .status()
            .unwrap();
        assert!(enc_status.success());
        write_strict(&key_path, &std::fs::read(&enc_key).unwrap());
        write_strict(&pub_path, &std::fs::read(enc_key.with_extension("pub")).unwrap());
        let err_enc = format!("{:#}", ensure_colab_ssh_identity(&ws).unwrap_err());
        assert!(err_enc.contains("corrupted, unusable, or passphrase-encrypted"), "got: {err_enc}");
        assert!(!err_enc.contains("test-passphrase-sentinel"));
        assert!(!err_enc.contains("BEGIN OPENSSH PRIVATE KEY"));

        // 3. Wrong key type (RSA instead of Ed25519) -> rejected
        let rsa_key = tmp.path().join("wrong_rsa");
        let rsa_status = Command::new("ssh-keygen")
            .args(["-q", "-t", "rsa", "-b", "2048", "-N", "", "-f"])
            .arg(&rsa_key)
            .stdin(Stdio::null())
            .status()
            .unwrap();
        assert!(rsa_status.success());
        write_strict(&key_path, &std::fs::read(&rsa_key).unwrap());
        write_strict(&pub_path, &std::fs::read(rsa_key.with_extension("pub")).unwrap());
        let err_rsa = format!("{:#}", ensure_colab_ssh_identity(&ws).unwrap_err());
        assert!(err_rsa.contains("not a valid Ed25519 key"), "got: {err_rsa}");
        assert!(!err_rsa.contains("ssh-rsa "));

        // 4. Mismatched `.pub` (valid Ed25519 private key paired with a DIFFERENT Ed25519 public key) -> rejected
        let other_key = tmp.path().join("other_ed25519");
        let other_status = Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-f"])
            .arg(&other_key)
            .stdin(Stdio::null())
            .status()
            .unwrap();
        assert!(other_status.success());
        write_strict(&key_path, &valid_priv);
        let other_pub = std::fs::read(other_key.with_extension("pub")).unwrap();
        write_strict(&pub_path, &other_pub);
        let err_mismatch = format!("{:#}", ensure_colab_ssh_identity(&ws).unwrap_err());
        assert!(err_mismatch.contains("does not match private key"), "got: {err_mismatch}");
        let other_pub_str = String::from_utf8_lossy(&other_pub);
        let other_blob = other_pub_str.split_whitespace().nth(1).unwrap();
        assert!(!err_mismatch.contains(other_blob), "error must never contain public key blob");

        // 5. Multi-line `.pub` (valid matching first line + extra second line) -> rejected without leaking key/payload
        let valid_pub_str = String::from_utf8(valid_pub.clone()).unwrap();
        let valid_pub_line = valid_pub_str.trim_end_matches('\n');
        let valid_pub_blob = valid_pub_line.split_whitespace().nth(1).unwrap().to_string();
        let multiline_pub = format!("{valid_pub_line}\nssh-ed25519 AAAAEXTRASECONDLINE_SENTINEL extra\n");
        write_strict(&pub_path, multiline_pub.as_bytes());
        let err_multi = format!("{:#}", ensure_colab_ssh_identity(&ws).unwrap_err());
        assert!(
            err_multi.contains("single printable ASCII ssh-ed25519 line"),
            "got: {err_multi}"
        );
        assert!(!err_multi.contains(&valid_pub_blob));
        assert!(!err_multi.contains("AAAAEXTRASECONDLINE_SENTINEL"));

        // 6. Control characters in `.pub` (`\r`, `\x00`, `\x1b`, `\t`, `\x0b`, trailing blank line) -> rejected
        for (label, bad_pub) in [
            ("crlf", format!("{valid_pub_line}\r\n")),
            ("embedded-cr", format!("{valid_pub_line}\rEXTRA_CR_SENTINEL\n")),
            ("embedded-nul", format!("{valid_pub_line}\0NUL_SENTINEL\n")),
            ("embedded-esc", format!("{valid_pub_line}\x1b[31mESC_SENTINEL\n")),
            ("embedded-tab", format!("{valid_pub_line}\tTAB_SENTINEL\n")),
            ("embedded-vt", format!("{valid_pub_line}\x0bVT_SENTINEL\n")),
            ("trailing-blank-line", format!("{valid_pub_line}\n\n")),
            ("leading-blank-line", format!("\n{valid_pub_line}\n")),
        ] {
            write_strict(&pub_path, bad_pub.as_bytes());
            let err_ctl = format!("{:#}", ensure_colab_ssh_identity(&ws).unwrap_err());
            assert!(
                err_ctl.contains("single printable ASCII ssh-ed25519 line"),
                "case {label} should reject control/newline bytes, got: {err_ctl}"
            );
            assert!(!err_ctl.contains(&valid_pub_blob), "case {label} leaked pubkey blob");
            assert!(!err_ctl.contains("SENTINEL"), "case {label} leaked payload sentinel");
        }

        // Restore valid pair -> succeeds again!
        write_strict(&pub_path, &valid_pub);
        assert_eq!(ensure_colab_ssh_identity(&ws).unwrap(), key_path);
    }

    #[test]
    fn test_classify_provision_error_and_pre_endpoints_roundtrip() {
        assert_eq!(
            classify_provision_error("", "HTTPError: 503 Service Unavailable"),
            Some("provision_503_unavailable")
        );
        assert_eq!(
            classify_provision_error("HTTP/1.1 503", ""),
            Some("provision_503_unavailable")
        );
        assert_eq!(
            classify_provision_error("Error 412 Precondition Failed: cannot assign GPU", ""),
            Some("provision_412_precondition")
        );
        assert_eq!(
            classify_provision_error("", "status code: 412"),
            Some("provision_412_precondition")
        );
        // Review #234 NIT 1: loose digits in balances or session IDs must NOT trigger 503/412!
        assert_eq!(
            classify_provision_error("Current balance: 4503.12 compute units", "m-s-41299abc"),
            None
        );
        assert_eq!(
            classify_provision_error("session m-s-503abc status code 5031", "id=4120"),
            None
        );
        assert_eq!(classify_provision_error("", "generic connection reset"), None);

        // Review #234 NIT 2: empty-endpoint sessions differentiate by name + hardware/shape/variant.
        let s1 = ColabSessionInfo {
            name: "alpha".into(),
            endpoint: "".into(),
            hardware: "T4".into(),
            shape: "STANDARD".into(),
            variant: "GPU".into(),
            status: None,
            swarm_owned: false,
            owned_job_id: None,
            config_path: None,
        };
        let s2 = ColabSessionInfo {
            name: "beta".into(),
            ..s1.clone()
        };
        assert_ne!(unknown_session_base_sig(&s1), unknown_session_base_sig(&s2));

        let tmp = tempfile::tempdir().unwrap();
        let cfg = tmp.path().join("job-7/sessions.json");
        let mut eps = HashSet::new();
        eps.insert("m-s-ext-a".to_string());
        eps.insert("m-s-ext-b".to_string());
        save_pre_endpoints(&cfg, &eps).unwrap();
        let loaded = load_pre_endpoints(&cfg).unwrap();
        assert_eq!(loaded, eps);
    }
}
