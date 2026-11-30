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
    sessions_json TEXT NOT NULL DEFAULT '[]',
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
const CLI_QUERY_TIMEOUT_SECS: u64 = 25;
const CLI_STOP_TIMEOUT_SECS: u64 = 25;
const CLI_TRANSFER_TIMEOUT_SECS: u64 = 300;
const CLI_SYNC_OUT_TIMEOUT_SECS: u64 = 120;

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
    #[serde(default)]
    pub swarm_owned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_job_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_path: Option<String>,
}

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
    pub cu_spent: Option<f64>,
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
    pub error: Option<String>,
    pub active_sessions: Vec<ColabSessionInfo>,
    pub active_jobs: Vec<ColabJobView>,
    pub recent_jobs: Vec<ColabJobView>,
    pub total_cu_spent_24h: f64,
    pub total_cu_spent_30d: f64,
    pub unmanaged_sessions_count: usize,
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

    let balance_cu =
        balance_cu.ok_or_else(|| anyhow::anyhow!("missing 'Current balance:' in colab usage output"))?;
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

/// Parse stdout of `colab sessions`:
/// - Empty or `[colab] No active sessions found on server.` -> `Ok(vec![])`
/// - `[name] endpoint | Hardware: G4 | Shape: STANDARD | Variant: GPU[ | Status: IDLE]`
/// - Also tolerates minimal `[name] endpoint` or `[name]` lines.
pub fn parse_colab_sessions(stdout: &str) -> Result<Vec<ColabSessionInfo>> {
    let mut out = Vec::new();
    for raw_line in stdout.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if lower.contains("no active sessions") {
            continue;
        }
        if line.starts_with("[colab]") {
            continue;
        }
        if !line.starts_with('[') {
            continue;
        }
        let Some(close_idx) = line.find(']') else {
            continue;
        };
        let name = line[1..close_idx].trim().to_string();
        if name.is_empty() {
            continue;
        }
        let rest = line[close_idx + 1..].trim();
        let mut segments = rest.split('|').map(str::trim);
        let endpoint = segments.next().unwrap_or("").to_string();
        let mut hardware = String::new();
        let mut shape = String::new();
        let mut variant = String::new();
        let mut status = None;

        for seg in segments {
            if let Some((k, v)) = seg.split_once(':') {
                let val = v.trim().to_string();
                match k.trim().to_ascii_lowercase().as_str() {
                    "hardware" => hardware = val,
                    "shape" => shape = val,
                    "variant" => variant = val,
                    "status" => status = Some(val),
                    _ => {}
                }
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

/// Query `colab sessions` using bounded pipe-safe execution.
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

/// Read the server-assigned `endpoint` from an isolated per-job `sessions.json` file.
pub fn read_endpoint_from_sessions_json(config_path: &Path, session_name: &str) -> Option<String> {
    let raw = std::fs::read_to_string(config_path).ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let obj = val.as_object()?;
    if let Some(ep) = obj
        .get(session_name)
        .and_then(|v| v.get("endpoint"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(ep.to_string());
    }
    // Fallback if a single entry exists in this isolated per-job file
    if obj.len() == 1 {
        if let Some((_, entry)) = obj.iter().next() {
            if let Some(ep) = entry
                .get("endpoint")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(ep.to_string());
            }
        }
    }
    None
}

/// Correlate raw server `colab sessions` entries against `colab_jobs` and per-job
/// `work/colab/job-*/sessions.json` files so swarm-owned sessions are recognized even when
/// default `colab sessions` reports them as `[?] <endpoint>`.
pub fn correlate_sessions(
    ws: &Workspace,
    conn: &Connection,
    sessions: &mut [ColabSessionInfo],
) {
    let prefix = ws.config.colab.session_prefix.trim();
    let mut by_endpoint: HashMap<String, (String, Option<i64>, Option<String>)> = HashMap::new();
    let mut by_name: HashMap<String, (Option<i64>, Option<String>)> = HashMap::new();

    if let Ok(mut stmt) = conn.prepare(
        "SELECT job_id, session_name, endpoint, config_path
           FROM colab_jobs
          ORDER BY job_id DESC
          LIMIT 500",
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
                by_name
                    .entry(sname.clone())
                    .or_insert((Some(job_id), Some(cfg.clone())));
                if let Some(ep_str) = ep.filter(|s| !s.trim().is_empty()) {
                    by_endpoint
                        .entry(ep_str)
                        .or_insert((sname.clone(), Some(job_id), Some(cfg.clone())));
                }
                // Also inspect the job's isolated sessions.json in case endpoint was written
                // before the DB row was updated (e.g. crash/timeout during `colab new`).
                let cfg_p = PathBuf::from(&cfg);
                if let Some(ep_str) = read_endpoint_from_sessions_json(&cfg_p, &sname) {
                    by_endpoint
                        .entry(ep_str)
                        .or_insert((sname, Some(job_id), Some(cfg)));
                }
            }
        }
    }

    // Also scan `<state_dir>/work/colab/job-*/sessions.json` on disk as a fallback for any
    // session created by a crashed supervisor whose endpoint wasn't flushed to SQLite.
    let colab_dir = ws.work_dir.join("colab");
    if let Ok(entries) = std::fs::read_dir(&colab_dir) {
        for ent in entries.flatten() {
            let p = ent.path().join("sessions.json");
            if !p.is_file() {
                continue;
            }
            let dir_job_id = ent
                .file_name()
                .to_str()
                .and_then(|n| n.strip_prefix("job-"))
                .and_then(|s| s.parse::<i64>().ok());
            if let Ok(raw) = std::fs::read_to_string(&p) {
                if let Ok(serde_json::Value::Object(map)) = serde_json::from_str(&raw) {
                    let cfg_str = p.display().to_string();
                    for (sname, val) in map {
                        let ep = val
                            .get("endpoint")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        by_name
                            .entry(sname.clone())
                            .or_insert((dir_job_id, Some(cfg_str.clone())));
                        if let Some(ep_str) = ep {
                            by_endpoint
                                .entry(ep_str)
                                .or_insert((sname, dir_job_id, Some(cfg_str.clone())));
                        }
                    }
                }
            }
        }
    }

    for s in sessions.iter_mut() {
        if (s.name == "?" || s.name.is_empty()) && !s.endpoint.is_empty() {
            if let Some((sname, jid, cfg)) = by_endpoint.get(&s.endpoint) {
                s.name = sname.clone();
                s.owned_job_id = *jid;
                s.config_path = cfg.clone();
                s.swarm_owned = true;
                continue;
            }
        }
        if let Some((jid, cfg)) = by_name.get(&s.name) {
            s.owned_job_id = *jid;
            s.config_path = cfg.clone();
            s.swarm_owned = true;
            continue;
        }
        if !s.endpoint.is_empty() {
            if let Some((sname, jid, cfg)) = by_endpoint.get(&s.endpoint) {
                if s.name == "?" || s.name == *sname {
                    s.name = sname.clone();
                    s.owned_job_id = *jid;
                    s.config_path = cfg.clone();
                    s.swarm_owned = true;
                    continue;
                }
            }
        }
        if !prefix.is_empty() && s.name.starts_with(prefix) {
            s.swarm_owned = true;
        }
    }
}

fn session_matches(s: &ColabSessionInfo, session_name: &str, endpoint: Option<&str>) -> bool {
    if !session_name.is_empty() && session_name != "?" && s.name == session_name {
        return true;
    }
    if let Some(ep) = endpoint.map(str::trim).filter(|e| !e.is_empty()) {
        if !s.endpoint.is_empty() && s.endpoint == ep {
            return true;
        }
    }
    false
}

/// Stop a Colab session and VERIFY via `colab sessions` that it is no longer present on the server.
/// Retries up to 3 times. Returns `Ok(true)` iff absence is verified.
pub fn stop_and_verify_session(
    ws: &Workspace,
    config_path: Option<&Path>,
    session_name: &str,
    endpoint: Option<&str>,
) -> Result<bool> {
    let mut last_err: Option<anyhow::Error> = None;
    let stop_timeout = Duration::from_secs(CLI_STOP_TIMEOUT_SECS);
    let query_timeout = Duration::from_secs(CLI_QUERY_TIMEOUT_SECS);

    for attempt in 1..=3 {
        // Attempt `colab [--config <cfg>] stop -s <session_name>`
        let stop_err = match run_colab_cmd(ws, config_path, &["stop", "-s", session_name], stop_timeout)
        {
            Ok(out) if out.status.success() => None,
            Ok(out) => Some(summarize_cmd_error("colab stop", &out)),
            Err(err) => Some(err),
        };

        // Verify disappearance via `colab [--config <cfg>] sessions`
        match query_colab_sessions(ws, config_path, query_timeout) {
            Ok(active) => {
                let still_present = active
                    .iter()
                    .any(|s| session_matches(s, session_name, endpoint));
                if !still_present {
                    return Ok(true);
                }
                last_err = Some(match stop_err {
                    Some(e) => anyhow::anyhow!(
                        "session '{}' still listed in colab sessions after stop attempt {attempt}/3 ({e:#})",
                        session_name
                    ),
                    None => anyhow::anyhow!(
                        "session '{}' still listed in colab sessions after stop attempt {attempt}/3",
                        session_name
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

        if attempt < 3 {
            thread::sleep(Duration::from_millis(500 * attempt as u64));
        }
    }

    if let Some(err) = last_err {
        eprintln!(
            "[peerswarm-colab] WARNING: could not verify teardown of session '{session_name}': {err:#}"
        );
    }
    Ok(false)
}

/// Stop and verify a Colab job's session directly from the DB record (used as a safety net by
/// `peerswarm job stop` if the local supervisor died before completing teardown).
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
    if endpoint.is_none() {
        endpoint = read_endpoint_from_sessions_json(&cfg_path, &session_name);
    }
    let cfg_opt = if cfg_path.exists() {
        Some(cfg_path.as_path())
    } else {
        None
    };
    let verified = stop_and_verify_session(ws, cfg_opt, &session_name, endpoint.as_deref())?;
    let now = now_iso();
    let _ = conn.execute(
        "UPDATE colab_jobs
            SET state = CASE WHEN state IN ('provisioning', 'running', 'tearing_down') THEN 'stopped' ELSE state END,
                stop_reason = COALESCE(stop_reason, 'job_stop'),
                ended_at = COALESCE(ended_at, ?1),
                teardown_verified = CASE WHEN ?2 != 0 THEN 1 ELSE teardown_verified END
          WHERE job_id = ?3",
        params![now, if verified { 1 } else { 0 }, job_id],
    );
    Ok(verified)
}

/// Persist a Colab telemetry snapshot and prune old history (>7 days or >2000 rows).
pub fn record_telemetry(
    conn: &Connection,
    sampled_at: &str,
    usage: Option<&ColabUsage>,
    sessions: &[ColabSessionInfo],
    error: Option<&str>,
) -> Result<i64> {
    let sessions_json = serde_json::to_string(sessions)?;
    let balance_cu = usage.map(|u| u.balance_cu);
    let usage_rate = usage.map(|u| u.usage_rate_cu_hr);
    let active_assignments = usage
        .map(|u| u.active_assignments)
        .unwrap_or(sessions.len() as i64);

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

    // Prune older than 7 days and cap row count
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

fn spawn_and_wait_cancellable(
    program: &str,
    args: &[&str],
    deadline: Instant,
    inherit_stdio: bool,
) -> Result<(Option<std::process::ExitStatus>, String, String, bool, bool)> {
    let mut cmd = Command::new(program);
    cmd.args(args).stdin(Stdio::null());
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

    let mut timed_out = false;
    let mut signaled = false;
    let status = loop {
        if let Ok(Some(st)) = child.try_wait() {
            break Some(st);
        }
        if COLAB_STOP_REQUESTED.load(Ordering::SeqCst) {
            signaled = true;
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

    Ok((status, stdout, stderr, timed_out, signaled))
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
/// Guarantees unconditional `colab stop -s <session>` + `colab sessions` verification on every
/// exit path: normal completion, child failure, `--max-run`, `--cu-cap`, provisioning timeout,
/// upload/download error, or `SIGTERM`/`SIGINT` (`peerswarm job stop`).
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

    // 1. Sample initial CU balance (best-effort)
    let start_usage = query_colab_usage(
        ws,
        Some(&cfg_path),
        Duration::from_secs(CLI_QUERY_TIMEOUT_SECS),
    )
    .ok();
    let cu_start = start_usage.as_ref().map(|u| u.balance_cu);
    if let Some(ref u) = start_usage {
        let _ = conn.execute(
            "UPDATE colab_jobs SET cu_start = ?1 WHERE job_id = ?2",
            params![u.balance_cu, args.job_id],
        );
        let _ = record_telemetry(&conn, &now_iso(), Some(u), &[], None);
        if u.balance_cu < ws.config.colab.warn_low_balance_cu {
            eprintln!(
                "[peerswarm-colab] WARNING: low Colab balance ({:.2} CU < warn threshold {:.2} CU)",
                u.balance_cu, ws.config.colab.warn_low_balance_cu
            );
        }
    }

    let mut exit_code: i32 = 1;
    let mut stop_reason: Option<String> = None;
    let mut final_state = "failed";
    let mut live_cu_spent: f64 = 0.0;
    let mut provisioned = false;

    // 2. Provision Colab runtime with hard provision_timeout_secs
    let prov_deadline = Instant::now() + Duration::from_secs(args.provision_timeout_secs.max(1));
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

    let prov_res = spawn_and_wait_cancellable(
        ws.config.colab.colab_bin.trim(),
        &new_arg_refs,
        prov_deadline,
        false,
    );

    match prov_res {
        Ok((status, stdout, stderr, timed_out, signaled)) => {
            if !stdout.trim().is_empty() {
                eprintln!("{}", stdout.trim());
            }
            if !stderr.trim().is_empty() {
                eprintln!("{}", stderr.trim());
            }
            if signaled {
                stop_reason = Some("signal".to_string());
                final_state = "stopped";
                exit_code = 143;
            } else if timed_out {
                eprintln!(
                    "[peerswarm-colab] provisioning timed out after {}s for session '{}'",
                    args.provision_timeout_secs, session_name
                );
                stop_reason = Some("provision_timeout".to_string());
                final_state = "failed";
                exit_code = 124;
            } else if status.map(|s| s.success()).unwrap_or(false) {
                provisioned = true;
            } else {
                eprintln!(
                    "[peerswarm-colab] `colab new` failed for session '{}' (status={:?})",
                    session_name,
                    status.and_then(|s| s.code())
                );
                stop_reason = Some("provision_failed".to_string());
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

    // Even if provision failed/timed out, check if an endpoint landed in sessions.json so teardown
    // can clean it up cleanly!
    let mut endpoint = read_endpoint_from_sessions_json(&cfg_path, &session_name);

    if provisioned {
        if endpoint.is_none() {
            if let Ok(active) = query_colab_sessions(
                ws,
                Some(&cfg_path),
                Duration::from_secs(CLI_QUERY_TIMEOUT_SECS),
            ) {
                if let Some(s) = active.into_iter().find(|s| s.name == session_name) {
                    if !s.endpoint.is_empty() {
                        endpoint = Some(s.endpoint);
                    }
                }
            }
        }

        let started_ts = now_iso();
        let _ = conn.execute(
            "UPDATE colab_jobs
                SET endpoint = ?1,
                    state = 'running',
                    started_at = ?2
              WHERE job_id = ?3",
            params![endpoint, started_ts, args.job_id],
        );

        let run_started = Instant::now();
        let max_run_deadline = run_started + Duration::from_secs(max_run_secs);

        // 3. Upload --sync-in files
        let mut sync_in_ok = true;
        for (local_p, remote_p) in &sync_in_pairs {
            if COLAB_STOP_REQUESTED.load(Ordering::SeqCst) {
                stop_reason = Some("signal".to_string());
                final_state = "stopped";
                exit_code = 143;
                sync_in_ok = false;
                break;
            }
            if Instant::now() >= max_run_deadline {
                stop_reason = Some("max_run_exceeded".to_string());
                final_state = "stopped";
                exit_code = 124;
                sync_in_ok = false;
                break;
            }
            eprintln!("[peerswarm-colab] sync-in: {local_p} -> {remote_p}");
            let up_dl = max_run_deadline
                .min(Instant::now() + Duration::from_secs(CLI_TRANSFER_TIMEOUT_SECS));
            let up_args = build_colab_args(
                Some(&cfg_path),
                &["upload", "-s", &session_name, local_p, remote_p],
            );
            let up_refs: Vec<&str> = up_args.iter().map(String::as_str).collect();
            match spawn_and_wait_cancellable(
                ws.config.colab.colab_bin.trim(),
                &up_refs,
                up_dl,
                false,
            ) {
                Ok((st, out, err, timed_out, signaled)) => {
                    if !out.trim().is_empty() {
                        eprintln!("{}", out.trim());
                    }
                    if !err.trim().is_empty() {
                        eprintln!("{}", err.trim());
                    }
                    if signaled {
                        stop_reason = Some("signal".to_string());
                        final_state = "stopped";
                        exit_code = 143;
                        sync_in_ok = false;
                        break;
                    }
                    if timed_out {
                        stop_reason = Some("sync_in_timeout".to_string());
                        final_state = "failed";
                        exit_code = 124;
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

        // 4. Execute command on the Colab VM via `colab --config <cfg> ssh -s <session> -- <cmd...>`
        if sync_in_ok {
            let mut exec_args: Vec<String> = vec![
                "--config".into(),
                cfg_path.display().to_string(),
                "ssh".into(),
                "-s".into(),
                session_name.clone(),
                "--".into(),
            ];
            exec_args.extend(args.command.iter().cloned());

            let mut cmd = Command::new(ws.config.colab.colab_bin.trim());
            cmd.args(&exec_args)
                .stdin(Stdio::null())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
            unsafe {
                cmd.pre_exec(|| {
                    libc::setpgid(0, 0);
                    Ok(())
                });
            }

            match cmd.spawn() {
                Ok(mut child) => {
                    let pgid = child.id() as i32;
                    let monitor_interval =
                        Duration::from_secs(ws.config.colab.monitor_poll_secs.max(1));
                    let mut next_cu_check = Instant::now() + monitor_interval;

                    loop {
                        if let Ok(Some(st)) = child.try_wait() {
                            exit_code = st.code().unwrap_or(1);
                            final_state = if st.success() { "stopped" } else { "failed" };
                            stop_reason = Some(if st.success() {
                                "completed".to_string()
                            } else {
                                format!("exit_{exit_code}")
                            });
                            break;
                        }
                        if COLAB_STOP_REQUESTED.load(Ordering::SeqCst) {
                            eprintln!(
                                "[peerswarm-colab] received stop signal; terminating remote execution and stopping session '{session_name}'"
                            );
                            terminate_pgroup(pgid, &mut child, Duration::from_secs(5));
                            exit_code = 143;
                            final_state = "stopped";
                            stop_reason = Some("signal".to_string());
                            break;
                        }
                        if Instant::now() >= max_run_deadline {
                            eprintln!(
                                "[peerswarm-colab] max-run ({max_run_secs}s) exceeded; terminating job and stopping session '{session_name}'"
                            );
                            terminate_pgroup(pgid, &mut child, Duration::from_secs(5));
                            exit_code = 124;
                            final_state = "stopped";
                            stop_reason = Some("max_run_exceeded".to_string());
                            break;
                        }
                        if Instant::now() >= next_cu_check {
                            next_cu_check = Instant::now() + monitor_interval;
                            if let Ok(u) = query_colab_usage(
                                ws,
                                Some(&cfg_path),
                                Duration::from_secs(CLI_QUERY_TIMEOUT_SECS),
                            ) {
                                let _ = record_telemetry(&conn, &now_iso(), Some(&u), &[], None);
                                let elapsed_hrs = run_started.elapsed().as_secs_f64() / 3600.0;
                                let balance_drop = cu_start
                                    .map(|s| (s - u.balance_cu).max(0.0))
                                    .unwrap_or(0.0);
                                let rate_est = (u.usage_rate_cu_hr.max(0.0)
                                    / u.active_assignments.max(1) as f64)
                                    * elapsed_hrs;
                                live_cu_spent = live_cu_spent.max(balance_drop).max(rate_est);
                                let _ = conn.execute(
                                    "UPDATE colab_jobs SET cu_spent = ?1 WHERE job_id = ?2",
                                    params![live_cu_spent, args.job_id],
                                );
                                if live_cu_spent >= cu_cap {
                                    eprintln!(
                                        "[peerswarm-colab] CU cap exceeded (spent={live_cu_spent:.2} >= cap={cu_cap:.2}); terminating job and stopping session '{session_name}'"
                                    );
                                    terminate_pgroup(pgid, &mut child, Duration::from_secs(5));
                                    exit_code = 125;
                                    final_state = "stopped";
                                    stop_reason = Some("cu_cap_exceeded".to_string());
                                    break;
                                }
                            }
                        }
                        thread::sleep(Duration::from_millis(200));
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

        // 5. Best-effort --sync-out downloads (skip only if interrupted by SIGTERM)
        if !COLAB_STOP_REQUESTED.load(Ordering::SeqCst) {
            for (remote_p, local_p) in &sync_out_pairs {
                if let Some(parent) = Path::new(local_p).parent() {
                    if !parent.as_os_str().is_empty() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                }
                eprintln!("[peerswarm-colab] sync-out: {remote_p} -> {local_p}");
                let dl = Instant::now() + Duration::from_secs(CLI_SYNC_OUT_TIMEOUT_SECS);
                let dl_args = build_colab_args(
                    Some(&cfg_path),
                    &["download", "-s", &session_name, remote_p, local_p],
                );
                let dl_refs: Vec<&str> = dl_args.iter().map(String::as_str).collect();
                match spawn_and_wait_cancellable(
                    ws.config.colab.colab_bin.trim(),
                    &dl_refs,
                    dl,
                    false,
                ) {
                    Ok((st, out, err, timed_out, _)) => {
                        if !out.trim().is_empty() {
                            eprintln!("{}", out.trim());
                        }
                        if !err.trim().is_empty() {
                            eprintln!("{}", err.trim());
                        }
                        if timed_out || !st.map(|s| s.success()).unwrap_or(false) {
                            eprintln!(
                                "[peerswarm-colab] WARNING: sync-out failed for {remote_p} -> {local_p}"
                            );
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "[peerswarm-colab] WARNING: sync-out spawn error for {remote_p} -> {local_p}: {e:#}"
                        );
                    }
                }
            }
        }
    }

    // 6. UNCONDITIONAL GUARANTEED TEARDOWN (`colab stop` + `colab sessions` verification)
    let _ = conn.execute(
        "UPDATE colab_jobs SET state = 'tearing_down' WHERE job_id = ?1",
        params![args.job_id],
    );
    let verified = stop_and_verify_session(
        ws,
        Some(&cfg_path),
        &session_name,
        endpoint.as_deref(),
    )
    .unwrap_or(false);

    if !verified {
        final_state = "failed";
        if exit_code == 0 {
            exit_code = 1;
        }
        let subj = format!(
            "Colab teardown NOT verified for job #{} ({session_name})",
            args.job_id
        );
        let body = format!(
            "Job #{} finished ({}) but `colab stop -s {session_name}` could NOT be verified absent in `colab sessions`.\n\
             Session: {session_name}\nEndpoint: {}\nConfig: {}\n\n\
             Run `peerswarm colab reap --force` or `colab --config {} stop -s {session_name}` immediately to prevent idle CU burn.",
            args.job_id,
            stop_reason.as_deref().unwrap_or("unknown"),
            endpoint.as_deref().unwrap_or("<unknown>"),
            cfg_path.display(),
            cfg_path.display()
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
    }

    // Final CU snapshot
    let end_usage = query_colab_usage(
        ws,
        Some(&cfg_path),
        Duration::from_secs(CLI_QUERY_TIMEOUT_SECS),
    )
    .ok();
    let cu_end = end_usage.as_ref().map(|u| u.balance_cu);
    if let Some(ref u) = end_usage {
        let _ = record_telemetry(&conn, &now_iso(), Some(u), &[], None);
    }
    let final_cu_spent = match (cu_start, cu_end) {
        (Some(s), Some(e)) => ((s - e).max(0.0)).max(live_cu_spent),
        _ => live_cu_spent,
    };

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
    let _ = db::log_event(
        &conn,
        "colab.job_ended",
        "colab",
        &format!(
            "Colab job #{} session={} ended state={} reason={} cu_spent={:.2} teardown_verified={}",
            args.job_id,
            session_name,
            final_state,
            stop_reason.as_deref().unwrap_or("none"),
            final_cu_spent,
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
            "teardown_verified": verified,
            "exit_code": exit_code,
        })),
    );

    eprintln!(
        "[peerswarm-colab] job #{} teardown_verified={} cu_spent={:.2} reason={} exit={}",
        args.job_id,
        verified,
        final_cu_spent,
        stop_reason.as_deref().unwrap_or("none"),
        exit_code
    );
    Ok(exit_code)
}

fn live_colab_job_session_sets(
    conn: &Connection,
) -> (HashSet<String>, HashSet<String>, HashMap<String, i64>) {
    let mut live_names = HashSet::new();
    let mut live_endpoints = HashSet::new();
    let mut session_to_job = HashMap::new();

    if let Ok(mut stmt) = conn.prepare(
        "SELECT cj.job_id, cj.session_name, cj.endpoint, cj.state,
                j.status, j.pid, j.pid_start_ticks
           FROM colab_jobs cj
           JOIN jobs j ON j.id = cj.job_id
          WHERE cj.state IN ('provisioning', 'running', 'tearing_down')
            AND j.status IN ('running', 'staging', 'dispatching')",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, Option<i64>>(6)?,
            ))
        }) {
            for row in rows.flatten() {
                let (job_id, sname, ep, _cstate, _jstatus, pid, ticks) = row;
                session_to_job.insert(sname.clone(), job_id);
                // If we have a recorded local supervisor PID and that process is confirmed dead,
                // do NOT consider this job live so the orphan watchdog can reap its leaked VM!
                let alive = match pid {
                    Some(p) if p > 0 => is_process_alive(p, ticks.unwrap_or(0)),
                    _ => true,
                };
                if alive {
                    live_names.insert(sname);
                    if let Some(e) = ep.filter(|s| !s.trim().is_empty()) {
                        live_endpoints.insert(e);
                    }
                }
            }
        }
    }
    (live_names, live_endpoints, session_to_job)
}

fn parse_rfc3339_secs_ago(ts: &str) -> i64 {
    DateTime::parse_from_rfc3339(ts)
        .map(|dt| (Utc::now() - dt.with_timezone(&Utc)).num_seconds().max(0))
        .unwrap_or(0)
}

/// Poll `colab usage` + `colab sessions`, persist telemetry, and run the orphan watchdog for
/// swarm-owned (`<session_prefix>*`) sessions without live active jobs.
/// NEVER stops non-swarm (human/interactive) sessions!
pub fn poll_and_reap_once(
    ws: &Workspace,
    conn: &Connection,
    dry_run: bool,
    force_reap: bool,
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
    let mut sessions = match sessions_res {
        Ok(s) => s,
        Err(e) => {
            errors.push(format!("sessions: {e:#}"));
            Vec::new()
        }
    };

    let err_joined = if errors.is_empty() {
        None
    } else {
        Some(errors.join("; "))
    };

    correlate_sessions(ws, conn, &mut sessions);
    record_telemetry(conn, &sampled_at, usage.as_ref(), &sessions, err_joined.as_deref())?;

    // If `colab sessions` itself failed, skip orphan reaping so we never make decisions on
    // incomplete session data.
    if err_joined
        .as_deref()
        .map(|e| e.contains("sessions:"))
        .unwrap_or(false)
    {
        return Ok(ColabPollReport {
            sampled_at,
            usage,
            sessions,
            reaped: Vec::new(),
            pending_orphans: Vec::new(),
            unmanaged_sessions: Vec::new(),
            error: err_joined,
        });
    }

    let (live_names, live_endpoints, _) = live_colab_job_session_sets(conn);
    let grace_secs = ws.config.colab.orphan_grace_secs as i64;
    let mut seen_keys: HashSet<String> = HashSet::new();
    let mut reaped = Vec::new();
    let mut pending_orphans = Vec::new();
    let mut unmanaged_sessions = Vec::new();

    for sess in &sessions {
        if !sess.swarm_owned {
            // NEVER touch human/interactive sessions!
            unmanaged_sessions.push(sess.clone());
            continue;
        }
        let is_live = live_names.contains(&sess.name)
            || (!sess.endpoint.is_empty() && live_endpoints.contains(&sess.endpoint));
        if is_live {
            continue;
        }

        let key = if !sess.endpoint.is_empty() {
            format!("ep:{}", sess.endpoint)
        } else {
            format!("name:{}", sess.name)
        };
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

        let cfg_buf = sess.config_path.as_ref().map(PathBuf::from);
        let cfg_opt = cfg_buf.as_deref().filter(|p| p.exists());
        let ep_opt = if sess.endpoint.is_empty() {
            None
        } else {
            Some(sess.endpoint.as_str())
        };

        let verified =
            stop_and_verify_session(ws, cfg_opt, &sess.name, ep_opt).unwrap_or(false);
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
            Some("colab stop could not verify session disappearance".to_string())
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
                "Colab orphan watchdog {action} session '{}' (endpoint='{}', job={:?}, age={}s)",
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
            "PeerSwarm Colab orphan watchdog detected a swarm-owned session with no live active job.\n\
             Session: {}\nEndpoint: {}\nJob ID: {}\nOrphan age: {}s (grace {}s)\nAction: {}\nVerified gone: {}",
            sess.name,
            if sess.endpoint.is_empty() { "<unknown>" } else { &sess.endpoint },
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
                &refreshed,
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
        error: err_joined,
    })
}

/// Background polling & orphan watchdog thread for `peerswarm serve`.
/// Polls every `active_poll_secs` (default 60s) while any Colab job/assignment is active,
/// and every `idle_poll_secs` (default 300s) when idle. Never panics or crashes `serve`.
pub fn run_poller_loop(ws: &Workspace, stop: &Arc<AtomicBool>, version: &Arc<AtomicU64>) {
    while !stop.load(Ordering::Relaxed) {
        let mut is_active = false;
        match db::open_workspace_db(ws) {
            Ok(conn) => {
                match poll_and_reap_once(ws, &conn, false, false) {
                    Ok(report) => {
                        version.fetch_add(1, Ordering::Relaxed);
                        let active_assigns = report
                            .usage
                            .as_ref()
                            .map(|u| u.active_assignments)
                            .unwrap_or(0);
                        let active_db_jobs: i64 = conn
                            .query_row(
                                "SELECT COUNT(*) FROM colab_jobs
                                  WHERE state IN ('provisioning', 'running', 'tearing_down')",
                                [],
                                |r| r.get(0),
                            )
                            .unwrap_or(0);
                        is_active = active_assigns > 0
                            || active_db_jobs > 0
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
                }
            }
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
          WHERE cj.state IN ('provisioning', 'running', 'tearing_down')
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
          WHERE cj.state NOT IN ('provisioning', 'running', 'tearing_down')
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
pub fn build_colab_overview(ws: &Workspace, conn: &Connection) -> Result<ColabOverview> {
    let latest: Option<(String, Option<f64>, Option<f64>, i64, String, Option<String>)> = conn
        .query_row(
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

    let (last_sampled_at, mut balance_cu, mut usage_rate_cu_hr, active_assignments, sessions_json, error) =
        match latest {
            Some((ts, bal, rate, assigns, sjson, err)) => {
                (Some(ts), bal, rate, assigns, sjson, err)
            }
            None => (None, None, None, 0, "[]".to_string(), None),
        };

    // If the latest tick errored with NULL balance, retain the most recent known balance for display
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

    let active_sessions: Vec<ColabSessionInfo> =
        serde_json::from_str(&sessions_json).unwrap_or_default();
    let unmanaged_sessions_count = active_sessions.iter().filter(|s| !s.swarm_owned).count();

    let active_jobs = query_colab_jobs(conn, true, 50)?;
    let recent_jobs = query_colab_jobs(conn, false, 20)?;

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
        error,
        active_sessions,
        active_jobs,
        recent_jobs,
        total_cu_spent_24h,
        total_cu_spent_30d,
        unmanaged_sessions_count,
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

        assert!(parse_colab_usage("[colab] Warning: failed to fetch compute-unit info: token expired").is_err());
    }

    #[test]
    fn test_parse_colab_sessions_empty_active_and_orphan() {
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
    fn test_v16_to_v17_migration_idempotent_and_telemetry_error_fallback() {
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
        // Seed a legacy v16 DB without colab_* tables
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO schema_meta(key, value) VALUES ('version', '16');",
            )
            .unwrap();
        }

        // Open twice via db::open_db to verify idempotent v16 -> v17 migration
        let conn = db::open_db(&db_path).unwrap();
        assert_eq!(db::get_meta(&conn, "version").as_deref(), Some("17"));
        drop(conn);
        let conn = db::open_db(&db_path).unwrap();
        assert_eq!(db::get_meta(&conn, "version").as_deref(), Some("17"));

        let ws = Workspace::load_from_root(repo).unwrap();
        // Record a good low-balance sample, then an auth-error sample
        let good = ColabUsage {
            balance_cu: 210.5,
            usage_rate_cu_hr: 11.2,
            active_assignments: 1,
        };
        record_telemetry(&conn, &now_iso(), Some(&good), &[], None).unwrap();
        record_telemetry(&conn, &now_iso(), None, &[], Some("usage: oauth expired")).unwrap();

        let ov = build_colab_overview(&ws, &conn).unwrap();
        assert!(ov.enabled);
        assert_eq!(ov.balance_cu, Some(210.5));
        assert!(ov.low_balance, "210.5 < 300.0 warn_low_balance_cu");
        assert_eq!(ov.error.as_deref(), Some("usage: oauth expired"));
        assert_eq!(ov.default_gpu, "G4");
        assert_eq!(ov.max_concurrent_jobs, 2);
    }
}
