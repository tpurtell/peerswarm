//! Alibaba OpenCodeReview (`ocr`) integration for PeerSwarm cross-vendor code reviews.
//!
//! Routes `--kind code` reviews preferentially through `ocr review` using each reviewer peer's
//! configured vendor & tier model (via OpenRouter BYOK or direct API key), preserving vendor
//! assignment without silently swapping models. When a specific vendor's API credits/key fail
//! or OCR cannot complete cleanly, that vendor enters an isolated cooldown while the review
//! seamlessly falls back to the normal peer-agent coordinator flow.

use crate::artifact;
use crate::config::{expand_env_value, OcrModelRoute, Workspace};
use crate::db::{self, append_swarm_log, log_event};
use crate::models::{now_iso, ReviewRecord};
use crate::pm;
use crate::proc_util;
use crate::review::{self, SubmitReviewInput};
use crate::sessions;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

pub const META_OCR_ENABLED: &str = "ocr_runtime_enabled";
pub const META_OCR_HEARTBEAT: &str = "ocr_worker_heartbeat_at";
const WORKER_HEARTBEAT_STALE_SECS: i64 = 35;

/// Effective background-file Unicode character ceiling (500-char safety margin below `ocr`'s hard
/// 8,000-char ceiling, matching `c359292`).
pub const MAX_OCR_BACKGROUND_CHARS: usize = 7_500;

/// Maximum scrubbed stderr tail retained in a persisted OCR failure diagnostic file.
const MAX_OCR_DIAG_STDERR_TAIL_CHARS: usize = 4_096;

/// Documented retention note embedded in persisted OCR failure diagnostics under dated `work/data/YYYY/MM/DD/`.
pub const OCR_DIAG_RETENTION_NOTE: &str = "Bounded secret-scrubbed OCR failure diagnostic stored under dated work/data/YYYY/MM/DD/ (0600); retained alongside dated job logs/artifacts and safe to prune after 14 days.";

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn deserialize_optional_string_lossy<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => Some(s),
        Some(other) => Some(other.to_string()),
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrVendorCooldown {
    pub vendor: String,
    pub retry_at: i64,
    pub remaining_secs: i64,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrOverview {
    pub configured: bool,
    pub enabled: bool,
    pub default_enabled: bool,
    pub binary: String,
    pub binary_found: bool,
    pub key_configured: bool,
    pub worker_alive: bool,
    pub queued_count: i64,
    pub running_count: i64,
    pub completed_24h: i64,
    pub fallback_24h: i64,
    pub cooldowns: Vec<OcrVendorCooldown>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OcrFailureKind {
    BillingOrAuth,
    RateLimited,
    LocalOrInput,
}

#[derive(Debug, Clone)]
pub enum OcrRoutingDecision {
    UseOcr {
        vendor: String,
        model: String,
        reasoning_effort: Option<String>,
        ocr_effort: String,
    },
    UsePeer {
        fallback_reason: Option<String>,
        mark_fallback: bool,
    },
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrJsonComment {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub path: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub content: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub suggestion_code: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub existing_code: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub start_line: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub end_line: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub category: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub severity: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrJsonSummary {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub files_reviewed: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub comments: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub total_tokens: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub input_tokens: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub output_tokens: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub cache_read_tokens: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub elapsed: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub budget_exceeded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrJsonWarning {
    #[serde(rename = "type", default, deserialize_with = "deserialize_null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub file: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrManifestFailedItem {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub path: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub classification: String,
    /// `ocr` v1.14+ emits `"reason"`; older/custom mocks may emit `"summary"`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub reason: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub summary: String,
}

impl OcrManifestFailedItem {
    pub fn best_reason(&self) -> &str {
        let r = self.reason.trim();
        if !r.is_empty() {
            r
        } else {
            self.summary.trim()
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrManifestExcludedItem {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub path: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub exclude_reason: String,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrManifestCoverage {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub selected: Vec<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub completed: Vec<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub failed: Vec<OcrManifestFailedItem>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub excluded: Vec<OcrManifestExcludedItem>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrManifest {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub terminal_state: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub failure_class: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub coverage: OcrManifestCoverage,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrAnalysisMeta {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub execution_status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub submission_status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub stop_reason: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub errors: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrRetryAttempt {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attempt: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outcome: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub error_class: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub failure_phase: String,
    #[serde(default)]
    pub status_code: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrRetryRequest {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub model: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub file_path: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub task_type: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outcome: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attempts: Vec<OcrRetryAttempt>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrRetryReport {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub total_requests: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub failed_requests: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub total_retries: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub requests: Vec<OcrRetryRequest>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrJsonOutput {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub review_status: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub message: String,
    #[serde(default)]
    pub error: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_optional_string_lossy")]
    pub analysis: Option<String>,
    #[serde(default)]
    pub analysis_meta: Option<OcrAnalysisMeta>,
    #[serde(default)]
    pub summary: Option<OcrJsonSummary>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub comments: Vec<OcrJsonComment>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub warnings: Vec<OcrJsonWarning>,
    #[serde(default)]
    pub manifest: Option<OcrManifest>,
    #[serde(default)]
    pub retry_report: Option<OcrRetryReport>,
}

#[derive(Debug, Clone)]
pub struct ParsedOcrVerdict {
    pub verdict: String,
    pub blockers: Vec<OcrJsonComment>,
    pub important: Vec<OcrJsonComment>,
    pub nits: Vec<OcrJsonComment>,
    pub summary: OcrJsonSummary,
    pub analysis: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct GitReviewTarget {
    pub repo_dir: PathBuf,
    pub base_ref: Option<String>,
    pub head_ref: String,
    pub single_commit: Option<String>,
}

fn official_api_host(api_base: &str, allowed_hosts: &[&str]) -> bool {
    url::Url::parse(api_base).is_ok_and(|url| {
        url.scheme() == "https"
            && url.username().is_empty()
            && url.password().is_none()
            && url.port_or_known_default() == Some(443)
            && url
                .host_str()
                .is_some_and(|host| allowed_hosts.contains(&host))
    })
}

pub fn is_openrouter_api(api_base: &str) -> bool {
    official_api_host(api_base, &["openrouter.ai", "eu.openrouter.ai"])
}

fn read_api_key_file(raw_path: &str) -> Option<String> {
    let content = fs::read_to_string(expand_env_value(raw_path)).ok()?;
    for line in content.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let val = t
            .split_once('=')
            .map(|(_, rhs)| rhs.trim().trim_matches('"').trim_matches('\''))
            .unwrap_or(t);
        if !val.is_empty() {
            return Some(val.to_string());
        }
    }
    None
}

/// Resolve the OCR API key strictly from `[ocr]` config (never inheriting unrelated providers' keys).
pub fn resolve_api_key(ws: &Workspace) -> Option<String> {
    resolve_api_key_with_env(&ws.config.ocr, |name| std::env::var(name).ok())
}

fn resolve_api_key_with_env(
    cfg: &crate::config::OcrConfig,
    mut read_env: impl FnMut(&str) -> Option<String>,
) -> Option<String> {
    let env_name = cfg
        .api_key_env
        .as_deref()
        .or_else(|| is_openrouter_api(&cfg.api_base).then_some("OPENROUTER_API_KEY"))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(name) = env_name {
        let matches_provider = match name {
            "OPENROUTER_API_KEY" => is_openrouter_api(&cfg.api_base),
            "DEEPSEEK_API_KEY" => official_api_host(&cfg.api_base, &["api.deepseek.com"]),
            _ => true,
        };
        if matches_provider {
            if let Some(v) = read_env(name) {
                let trimmed = v.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
    }
    cfg.api_key_file.as_deref().and_then(read_api_key_file)
}

pub fn resolve_binary(ws: &Workspace) -> Option<PathBuf> {
    let raw = expand_env_value(ws.config.ocr.binary.trim());
    if raw.is_empty() {
        return None;
    }
    let candidate = PathBuf::from(&raw);
    if raw.contains('/') {
        return (candidate.is_file() && is_executable(&candidate)).then_some(candidate);
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let p = dir.join(&raw);
            if p.is_file() && is_executable(&p) {
                return Some(p);
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let local = PathBuf::from(home).join(".local/bin").join(&raw);
        if local.is_file() && is_executable(&local) {
            return Some(local);
        }
    }
    None
}

fn is_executable(path: &Path) -> bool {
    fs::metadata(path)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
        .unwrap_or(false)
}

/// Whether OpenCodeReview is currently enabled at runtime (defaults to `ws.config.ocr.enabled`).
pub fn is_ocr_enabled(ws: &Workspace, conn: &Connection) -> bool {
    if !ws.config.ocr.is_configured() {
        return false;
    }
    match db::get_meta(conn, META_OCR_ENABLED).as_deref() {
        Some("1" | "true" | "on") => true,
        Some("0" | "false" | "off") => false,
        _ => ws.config.ocr.enabled,
    }
}

pub fn set_ocr_enabled(
    ws: &Workspace,
    conn: &Connection,
    enabled: bool,
    actor: &str,
) -> Result<OcrOverview> {
    if enabled && !ws.config.ocr.is_configured() {
        bail!("OpenCodeReview is not configured in peerswarm.toml ([ocr] has no vendor/peer models)");
    }
    db::set_meta(conn, META_OCR_ENABLED, if enabled { "1" } else { "0" })?;
    let state_label = if enabled { "on" } else { "off" };
    log_event(
        conn,
        "ocr.toggle",
        actor,
        &format!("Set OpenCodeReview auto-review -> {state_label}"),
        Some(&serde_json::json!({ "enabled": enabled })),
    )?;
    append_swarm_log(
        ws,
        "INFO",
        "ocr",
        &format!("Operator '{actor}' switched OpenCodeReview -> {state_label}"),
    );
    if !enabled {
        // Immediately drain any still-queued (not yet running) OCR reviews to normal peer review.
        let _ = fallback_all_queued_to_peer(ws, conn, "OpenCodeReview switched off by operator");
    }
    build_ocr_overview(ws, conn)
}

pub fn record_worker_heartbeat(conn: &Connection) {
    let _ = db::set_meta(conn, META_OCR_HEARTBEAT, &now_iso());
}

pub fn is_worker_alive(conn: &Connection) -> bool {
    let Some(raw) = db::get_meta(conn, META_OCR_HEARTBEAT) else {
        return false;
    };
    let Ok(dt) = DateTime::parse_from_rfc3339(&raw) else {
        return false;
    };
    let age = (Utc::now() - dt.with_timezone(&Utc)).num_seconds();
    age <= WORKER_HEARTBEAT_STALE_SECS
}

fn cooldown_until_key(vendor: &str) -> String {
    format!("ocr_cooldown_until_{}", vendor.trim().to_ascii_lowercase())
}

fn cooldown_reason_key(vendor: &str) -> String {
    format!("ocr_cooldown_reason_{}", vendor.trim().to_ascii_lowercase())
}

pub fn vendor_cooldown_remaining(conn: &Connection, vendor: &str) -> Option<OcrVendorCooldown> {
    let retry_at: i64 = db::get_meta(conn, &cooldown_until_key(vendor))?
        .parse()
        .ok()?;
    let now = Utc::now().timestamp();
    if retry_at <= now {
        return None;
    }
    let reason = db::get_meta(conn, &cooldown_reason_key(vendor))
        .unwrap_or_else(|| "API cooldown".to_string());
    Some(OcrVendorCooldown {
        vendor: vendor.to_ascii_lowercase(),
        retry_at,
        remaining_secs: retry_at - now,
        reason,
    })
}

pub fn set_vendor_cooldown(conn: &Connection, vendor: &str, secs: u64, reason: &str) {
    if secs == 0 {
        return;
    }
    let retry_at = Utc::now().timestamp() + secs as i64;
    let _ = db::set_meta(conn, &cooldown_until_key(vendor), &retry_at.to_string());
    let _ = db::set_meta(conn, &cooldown_reason_key(vendor), reason);
}

pub fn clear_vendor_cooldown(conn: &Connection, vendor: &str) {
    let _ = conn.execute(
        "DELETE FROM schema_meta WHERE key IN (?1, ?2)",
        params![cooldown_until_key(vendor), cooldown_reason_key(vendor)],
    );
}

pub fn clear_all_cooldowns(conn: &Connection) -> Result<usize> {
    let n = conn.execute(
        "DELETE FROM schema_meta WHERE key LIKE 'ocr_cooldown_until_%' OR key LIKE 'ocr_cooldown_reason_%'",
        [],
    )?;
    Ok(n / 2)
}

pub fn list_active_cooldowns(ws: &Workspace, conn: &Connection) -> Vec<OcrVendorCooldown> {
    let mut vendors: HashSet<String> = ws.config.ocr.vendors.keys().map(|k| k.to_ascii_lowercase()).collect();
    for p in ws.config.peers.values() {
        vendors.insert(p.vendor.to_ascii_lowercase());
    }
    let mut sorted: Vec<String> = vendors.into_iter().collect();
    sorted.sort();
    sorted
        .into_iter()
        .filter_map(|v| vendor_cooldown_remaining(conn, &v))
        .collect()
}

pub fn build_ocr_overview(ws: &Workspace, conn: &Connection) -> Result<OcrOverview> {
    let configured = ws.config.ocr.is_configured();
    let enabled = is_ocr_enabled(ws, conn);
    let binary_found = resolve_binary(ws).is_some();
    let key_configured = resolve_api_key(ws).is_some();
    let worker_alive = is_worker_alive(conn);

    let queued_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM reviews WHERE review_engine = 'ocr' AND ocr_status = 'queued' AND status IN ('pending', 'in_progress')",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let running_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM reviews WHERE review_engine = 'ocr' AND ocr_status = 'running' AND status IN ('pending', 'in_progress')",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let cutoff = (Utc::now() - chrono::Duration::hours(24)).to_rfc3339();
    let completed_24h: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM reviews WHERE ocr_status = 'completed' AND updated_at >= ?1",
            params![cutoff],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let fallback_24h: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM reviews WHERE ocr_status = 'fallback' AND updated_at >= ?1",
            params![cutoff],
            |r| r.get(0),
        )
        .unwrap_or(0);

    Ok(OcrOverview {
        configured,
        enabled,
        default_enabled: ws.config.ocr.enabled,
        binary: ws.config.ocr.binary.clone(),
        binary_found,
        key_configured,
        worker_alive,
        queued_count,
        running_count,
        completed_24h,
        fallback_24h,
        cooldowns: list_active_cooldowns(ws, conn),
    })
}

/// Decide whether a newly requested `--kind code` review should route through OCR or normal peer mail.
pub fn evaluate_ocr_routing(
    ws: &Workspace,
    conn: &Connection,
    kind: &str,
    engine_pref: &str,
    reviewer_peer: &str,
    requested_tier: &str,
    branch: Option<&str>,
    head_sha: Option<&str>,
) -> Result<OcrRoutingDecision> {
    if kind != "code" || engine_pref == "peer" {
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: None,
            mark_fallback: false,
        });
    }

    let forced_ocr = engine_pref == "ocr";
    if !forced_ocr && !is_ocr_enabled(ws, conn) {
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: None,
            mark_fallback: false,
        });
    }

    let vendor = ws
        .config
        .peers
        .get(reviewer_peer)
        .map(|p| p.vendor.clone())
        .unwrap_or_default();

    let Some(route) = ws.config.ocr.route_for_peer(reviewer_peer, &vendor, requested_tier) else {
        if forced_ocr {
            bail!(
                "no [ocr] model route configured for peer '{}' (vendor='{}', tier='{}')",
                reviewer_peer,
                vendor,
                requested_tier
            );
        }
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: Some(format!(
                "no OCR model configured for vendor '{vendor}' tier '{requested_tier}'"
            )),
            mark_fallback: true,
        });
    };

    if branch.is_none() && head_sha.is_none() {
        if forced_ocr {
            bail!("--engine ocr requires --branch or --sha (or a linked --merge)");
        }
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: Some("no git branch or commit SHA provided for diff".to_string()),
            mark_fallback: true,
        });
    }

    if resolve_binary(ws).is_none() {
        let msg = format!("ocr binary '{}' not found", ws.config.ocr.binary);
        if forced_ocr {
            bail!("{msg}");
        }
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: Some(msg),
            mark_fallback: true,
        });
    }

    if resolve_api_key(ws).is_none() {
        let msg = "OCR API key unavailable".to_string();
        if forced_ocr {
            bail!("{msg}");
        }
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: Some(msg),
            mark_fallback: true,
        });
    }

    if !forced_ocr {
        if let Some(cd) = vendor_cooldown_remaining(conn, &vendor) {
            return Ok(OcrRoutingDecision::UsePeer {
                fallback_reason: Some(format!(
                    "vendor '{}' OCR in cooldown ({}s remaining: {})",
                    vendor, cd.remaining_secs, cd.reason
                )),
                mark_fallback: true,
            });
        }
        if !is_worker_alive(conn) {
            return Ok(OcrRoutingDecision::UsePeer {
                fallback_reason: Some(
                    "OCR background worker not running (start `peerswarm serve` or run `peerswarm review ocr run <id>`)"
                        .to_string(),
                ),
                mark_fallback: true,
            });
        }
    }

    let ocr_effort = route
        .ocr_effort
        .clone()
        .unwrap_or_else(|| ws.config.ocr.default_effort.clone());

    Ok(OcrRoutingDecision::UseOcr {
        vendor,
        model: route.model.clone(),
        reasoning_effort: route.reasoning_effort.clone(),
        ocr_effort,
    })
}

fn is_nonfatal_ocr_stderr_line(trimmed: &str) -> bool {
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("[ocr] warning:")
        || lower.starts_with("warning:")
        || lower.starts_with("[ocr] results written to ")
        || lower.starts_with("[ocr] review session:")
}

fn looks_like_json_fragment_line(trimmed: &str) -> bool {
    trimmed == "{"
        || trimmed == "}"
        || trimmed == "},"
        || trimmed == "["
        || trimmed == "]"
        || trimmed == "],"
        || (trimmed.starts_with('"') && trimmed.contains("\":"))
}

fn format_json_error_value(val: &serde_json::Value) -> Option<String> {
    match val {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => {
            let t = s.trim();
            (!t.is_empty()).then(|| t.to_string())
        }
        serde_json::Value::Object(map) => {
            let msg = map
                .get("message")
                .or_else(|| map.get("error_message"))
                .or_else(|| map.get("error"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let code = map
                .get("code")
                .or_else(|| map.get("status_code"))
                .or_else(|| map.get("error_code"))
                .map(|v| match v {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                });
            match (code, msg) {
                (Some(c), Some(m)) => Some(format!("{c}: {m}")),
                (None, Some(m)) => Some(m.to_string()),
                (Some(c), None) => Some(format!("error code {c}")),
                (None, None) => {
                    let s = val.to_string();
                    (s != "{}").then_some(s)
                }
            }
        }
        other => Some(other.to_string()),
    }
}

fn summarize_retry_failure(rr: &OcrRetryReport) -> Option<String> {
    let mut parts = Vec::new();
    for req in &rr.requests {
        if !req.outcome.eq_ignore_ascii_case("failed") {
            continue;
        }
        if let Some(last) = req.attempts.last() {
            let mut detail = Vec::new();
            if !last.error_class.trim().is_empty() {
                detail.push(last.error_class.trim().to_string());
            }
            if !last.failure_phase.trim().is_empty() {
                detail.push(last.failure_phase.trim().to_string());
            }
            if let Some(sc) = last.status_code {
                detail.push(format!("HTTP {sc}"));
            }
            if !detail.is_empty() {
                parts.push(detail.join("/"));
            }
        }
    }
    if parts.is_empty() {
        return None;
    }
    parts.sort();
    parts.dedup();
    Some(parts.into_iter().take(3).collect::<Vec<_>>().join(", "))
}

fn extract_primary_json_error(j: &OcrJsonOutput) -> Option<String> {
    if let Some(err_val) = &j.error {
        if let Some(s) = format_json_error_value(err_val) {
            return Some(truncate_line(&s, 220));
        }
    }

    let retry_hint = j.retry_report.as_ref().and_then(summarize_retry_failure);

    if let Some(m) = &j.manifest {
        if let Some(first) = m.coverage.failed.first() {
            let cls = first.classification.trim();
            let rsn = first.best_reason();
            let path = first.path.trim();
            let mut msg = match (cls.is_empty(), rsn.is_empty(), path.is_empty()) {
                (false, false, false) => format!("{cls}: {rsn} ({path})"),
                (false, false, true) => format!("{cls}: {rsn}"),
                (false, true, false) => format!("{cls} failure on {path}"),
                (false, true, true) => format!("{cls} failure"),
                (true, false, false) => format!("{rsn} ({path})"),
                (true, false, true) => rsn.to_string(),
                (true, true, false) => format!("review item failed ({path})"),
                (true, true, true) => "review item failed".to_string(),
            };
            if let Some(ref rh) = retry_hint {
                msg.push_str(&format!(" [retry: {rh}]"));
            }
            return Some(truncate_line(&msg, 220));
        }
        if !m.failure_class.trim().is_empty() {
            let mut msg = format!("failure_class={}", m.failure_class.trim());
            if let Some(ref rh) = retry_hint {
                msg.push_str(&format!(" [retry: {rh}]"));
            }
            return Some(truncate_line(&msg, 220));
        }
    }

    if let Some(ref rh) = retry_hint {
        let base = if !j.message.trim().is_empty() {
            format!("{} [retry: {rh}]", j.message.trim())
        } else {
            format!("LLM request failed [retry: {rh}]")
        };
        return Some(truncate_line(&base, 220));
    }

    let status_low = j.status.trim().to_ascii_lowercase();
    let review_status_low = j.review_status.trim().to_ascii_lowercase();
    if matches!(
        status_low.as_str(),
        "failed" | "completed_with_errors" | "empty" | "error" | "skipped"
    ) || matches!(
        review_status_low.as_str(),
        "failed" | "completed_with_errors" | "empty" | "error" | "skipped"
    ) {
        if !j.message.trim().is_empty() {
            return Some(truncate_line(j.message.trim(), 220));
        }
    }

    if let Some(w) = j
        .warnings
        .iter()
        .find(|w| w.kind == "subtask_error" || w.kind == "scan_subtask_error")
    {
        let txt = if w.message.trim().is_empty() {
            w.kind.clone()
        } else {
            format!("{}: {}", w.kind, w.message.trim())
        };
        return Some(truncate_line(&txt, 220));
    }

    None
}

/// Classify failure output to determine whether this vendor should enter billing/rate-limit cooldown
/// and extract the **real primary error** without allowing non-fatal warnings (such as
/// `[ocr] warning: analysis execution failed...`) to mask the actual cause (Item #103).
pub fn classify_ocr_failure(stderr: &str, json_opt: Option<&OcrJsonOutput>) -> (OcrFailureKind, String) {
    // 1. Collect non-warning stderr lines separately from non-fatal warnings so a warning NEVER
    //    hides a real error on a subsequent line or in `result.json`!
    let mut non_warning_stderr_lines: Vec<&str> = Vec::new();
    let mut warning_lines: Vec<&str> = Vec::new();
    for line in stderr.lines() {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        if is_nonfatal_ocr_stderr_line(t) {
            if t.to_ascii_lowercase().contains("warning") {
                warning_lines.push(t);
            }
            continue;
        }
        if looks_like_json_fragment_line(t) {
            continue;
        }
        non_warning_stderr_lines.push(t);
    }

    // 2. Build classification corpus strictly from primary failure evidence (never non-fatal warnings).
    let mut corpus = String::new();
    let mut is_pure_skipped_exclusion = false;
    if let Some(j) = json_opt {
        let st_low = j.status.trim().to_ascii_lowercase();
        let rst_low = j.review_status.trim().to_ascii_lowercase();
        if (st_low == "skipped" || rst_low == "skipped")
            && j.manifest
                .as_ref()
                .is_some_and(|m| m.coverage.failed.is_empty() && !m.coverage.excluded.is_empty())
        {
            is_pure_skipped_exclusion = true;
        }
        if let Some(err_val) = &j.error {
            if let Some(s) = format_json_error_value(err_val) {
                corpus.push_str(&s);
                corpus.push('\n');
            }
        }
        if !j.message.is_empty() {
            corpus.push_str(&j.message);
            corpus.push('\n');
        }
        for w in &j.warnings {
            if w.kind == "subtask_error" || w.kind == "scan_subtask_error" {
                corpus.push_str(&w.kind);
                corpus.push(' ');
                corpus.push_str(&w.message);
                corpus.push('\n');
            }
        }
        if let Some(m) = &j.manifest {
            if !m.failure_class.is_empty() {
                corpus.push_str("failure_class=");
                corpus.push_str(&m.failure_class);
                corpus.push('\n');
            }
            for f in &m.coverage.failed {
                corpus.push_str(&f.classification);
                corpus.push(' ');
                corpus.push_str(f.best_reason());
                corpus.push('\n');
            }
        }
        if let Some(rr) = &j.retry_report {
            if let Some(rh) = summarize_retry_failure(rr) {
                corpus.push_str(&rh);
                corpus.push('\n');
            }
        }
    }
    for line in &non_warning_stderr_lines {
        corpus.push_str(line);
        corpus.push('\n');
    }

    // 3. Extract the real primary error in strict priority order:
    //    (a) Explicit `Error:` / `fatal:` line in non-warning stderr
    //    (b) Structured primary error from `result.json` (error, manifest.coverage.failed, retry_report, message)
    //    (c) Other actionable non-warning stderr line
    //    (d) `analysis_meta.errors` if no review-level error exists
    //    (e) Explicit "no primary error (only warning: ...)" fallback if stderr contained ONLY a warning
    let primary_from_stderr_explicit = non_warning_stderr_lines.iter().copied().find(|l| {
        let low = l.to_ascii_lowercase();
        low.starts_with("error:")
            || low.starts_with("fatal:")
            || low.contains("http 400")
            || low.contains("http 401")
            || low.contains("http 402")
            || low.contains("http 429")
            || low.contains("http 500")
            || low.contains("http 502")
            || low.contains("http 503")
            || low.contains("http 504")
            || low.contains("service_tier")
            || low.contains("high demand")
            || low.contains("exceeding the hard limit")
    });
    let primary_from_json = json_opt.and_then(extract_primary_json_error);

    let short = match (primary_from_json, primary_from_stderr_explicit) {
        (Some(json_err), Some(stderr_err)) => {
            // Combine when stderr has concrete detail not already in JSON (e.g. "Error: review failed..." + retry error_class)
            let s_clean = stderr_err.trim();
            if json_err.to_ascii_lowercase().contains(&s_clean.to_ascii_lowercase()) {
                json_err
            } else if s_clean.to_ascii_lowercase().contains(&json_err.to_ascii_lowercase()) {
                truncate_line(s_clean, 220)
            } else {
                truncate_line(&format!("{s_clean} ({json_err})"), 240)
            }
        }
        (Some(json_err), None) => json_err,
        (None, Some(stderr_err)) => truncate_line(stderr_err, 220),
        (None, None) => {
            if let Some(line) = extract_short_error_from_lines(&non_warning_stderr_lines) {
                line
            } else if let Some(am_err) = json_opt
                .and_then(|j| j.analysis_meta.as_ref())
                .and_then(|am| am.errors.iter().find(|e| !e.trim().is_empty()))
            {
                truncate_line(&format!("analysis_meta: {}", am_err.trim()), 220)
            } else if let Some(first_warn) = warning_lines.first() {
                truncate_line(
                    &format!("no primary error reported (only warning: {first_warn})"),
                    220,
                )
            } else {
                "OCR execution failed (no stderr or result.json error details)".to_string()
            }
        }
    };

    if is_pure_skipped_exclusion {
        return (OcrFailureKind::LocalOrInput, short);
    }

    let lower = corpus.to_ascii_lowercase();
    let billing_markers = [
        "402",
        "payment required",
        "insufficient credits",
        "insufficient_quota",
        "credit balance",
        "out of credits",
        "billing",
        "quota exceeded",
        "key limit exceeded",
        "spending limit",
        "401",
        "unauthorized",
        "invalid api key",
        "invalid_api_key",
        "authentication failed",
        "user not found",
        "no auth credentials",
        "byok",
    ];
    if billing_markers.iter().any(|m| lower.contains(m)) {
        return (OcrFailureKind::BillingOrAuth, short);
    }

    let rate_markers = [
        "429",
        "too many requests",
        "rate limit",
        "rate_limit",
        "overloaded",
        "at capacity",
        "502",
        "503",
        "504",
        "service unavailable",
        "provider",
        "upstream",
        "timeout",
        "deadline exceeded",
        "network/transport",
    ];
    if rate_markers.iter().any(|m| lower.contains(m)) {
        return (OcrFailureKind::RateLimited, short);
    }

    (OcrFailureKind::LocalOrInput, short)
}

fn extract_short_error_from_lines(lines: &[&str]) -> Option<String> {
    // Pass 1: prioritize concrete HTTP / provider / Error lines (non-warning lines already filtered)
    for &t in lines {
        let lower = t.to_ascii_lowercase();
        if lower.contains("400")
            || lower.contains("401")
            || lower.contains("402")
            || lower.contains("429")
            || lower.contains("500")
            || lower.contains("502")
            || lower.contains("503")
            || lower.contains("504")
            || lower.contains("credit")
            || lower.contains("quota")
            || lower.contains("service_tier")
            || lower.contains("unavailable")
            || lower.contains("high demand")
            || lower.contains("exceeding the hard limit")
            || lower.starts_with("error:")
            || lower.contains("timeout")
            || lower.contains("abort")
        {
            return Some(truncate_line(t, 220));
        }
    }
    // Pass 2: any non-warning line mentioning error/failed
    for &t in lines {
        let lower = t.to_ascii_lowercase();
        if lower.contains("error") || lower.contains("failed") {
            return Some(truncate_line(t, 220));
        }
    }
    lines.first().map(|l| truncate_line(l, 220))
}

fn truncate_line(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let cut: String = s.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{}…", cut.trim_end())
    }
}

/// Validate OCR JSON coverage and map comments to PeerSwarm `[BLOCKER]` / `[IMPORTANT]` / `[NIT]`.
///
/// Invariants:
/// - NEVER auto-approves 0 reviewed files (fail-closed -> peer fallback), clearly surfacing
///   `manifest.coverage.excluded` reasons such as `default_path` (e.g. test-only diffs like `#289`).
/// - A non-fatal `analysis_meta.execution_status == "failed"` warning NEVER fails or hides a valid
///   code review that covered `files_reviewed > 0` cleanly.
pub fn parse_and_validate_ocr_output(out: &OcrJsonOutput) -> Result<ParsedOcrVerdict> {
    let status_lower = out.status.trim().to_ascii_lowercase();
    let review_status_lower = out.review_status.trim().to_ascii_lowercase();

    // Fail-closed on skipped / 0-file reviews FIRST with exact exclusion reasons when present!
    let is_skipped = status_lower == "skipped" || review_status_lower == "skipped";
    let is_zero_files = out.summary.as_ref().is_some_and(|s| s.files_reviewed == 0)
        && out.comments.is_empty();
    if is_skipped || is_zero_files {
        if let Some(m) = &out.manifest {
            if !m.coverage.excluded.is_empty() {
                let mut reasons: Vec<&str> = m
                    .coverage
                    .excluded
                    .iter()
                    .map(|e| e.exclude_reason.trim())
                    .filter(|s| !s.is_empty())
                    .collect();
                reasons.sort_unstable();
                reasons.dedup();
                let sample_paths: Vec<&str> = m
                    .coverage
                    .excluded
                    .iter()
                    .take(3)
                    .map(|e| e.path.trim())
                    .filter(|s| !s.is_empty())
                    .collect();
                bail!(
                    "OCR reviewed 0 files (status={}: {} file(s) excluded by [{}], e.g. {}; refusing to auto-approve empty coverage)",
                    if !out.status.is_empty() {
                        out.status.as_str()
                    } else {
                        "skipped"
                    },
                    m.coverage.excluded.len(),
                    if reasons.is_empty() {
                        "excluded".to_string()
                    } else {
                        reasons.join(", ")
                    },
                    if sample_paths.is_empty() {
                        "unknown".to_string()
                    } else {
                        sample_paths.join(", ")
                    }
                );
            }
        }
        bail!("OCR reviewed 0 files with 0 findings (refusing to auto-approve empty coverage)");
    }

    if matches!(
        status_lower.as_str(),
        "failed" | "completed_with_errors" | "empty" | "error"
    ) || matches!(
        review_status_lower.as_str(),
        "failed" | "completed_with_errors" | "empty" | "error"
    ) {
        let primary = extract_primary_json_error(out).unwrap_or_else(|| {
            if out.message.is_empty() {
                "incomplete coverage".to_string()
            } else {
                out.message.clone()
            }
        });
        bail!(
            "OCR reported terminal status '{}' ({})",
            if !out.status.is_empty() {
                out.status.as_str()
            } else {
                out.review_status.as_str()
            },
            primary
        );
    }
    if let Some(m) = &out.manifest {
        let ts = m.terminal_state.trim().to_ascii_lowercase();
        if ts == "failed" {
            let primary = extract_primary_json_error(out)
                .unwrap_or_else(|| format!("failure_class={}", m.failure_class));
            bail!("OCR manifest terminal_state=failed ({primary})");
        }
        let non_budget_failures: Vec<&OcrManifestFailedItem> = m
            .coverage
            .failed
            .iter()
            .filter(|f| !f.classification.eq_ignore_ascii_case("budget"))
            .collect();
        if !non_budget_failures.is_empty() {
            let first = &non_budget_failures[0];
            bail!(
                "OCR incomplete coverage: {} item(s) failed (first: {} - {})",
                non_budget_failures.len(),
                first.classification,
                first.best_reason()
            );
        }
        if ts == "partial" && !m.coverage.failed.is_empty() {
            bail!(
                "OCR partial coverage ({} item(s) uncovered)",
                m.coverage.failed.len()
            );
        }
    }
    if out
        .warnings
        .iter()
        .any(|w| w.kind == "subtask_error" || w.kind == "scan_subtask_error")
    {
        bail!("OCR reported subtask errors");
    }

    let mut blockers = Vec::new();
    let mut important = Vec::new();
    let mut nits = Vec::new();

    for c in &out.comments {
        let sev = c.severity.trim().to_ascii_lowercase();
        let cat = c.category.trim().to_ascii_lowercase();
        match sev.as_str() {
            "critical" => blockers.push(c.clone()),
            "high" => important.push(c.clone()),
            "medium" => {
                if matches!(cat.as_str(), "style" | "documentation" | "doc") {
                    nits.push(c.clone());
                } else {
                    important.push(c.clone());
                }
            }
            _ => nits.push(c.clone()),
        }
    }

    let verdict = if !blockers.is_empty() || !important.is_empty() {
        "changes_requested".to_string()
    } else {
        "approved".to_string()
    };

    Ok(ParsedOcrVerdict {
        verdict,
        blockers,
        important,
        nits,
        summary: out.summary.clone().unwrap_or_default(),
        analysis: out.analysis.clone(),
        message: out.message.clone(),
    })
}

fn short_model_label(model: &str) -> &str {
    model.rsplit('/').next().unwrap_or(model)
}

pub fn format_ocr_markdown_report(
    rv: &ReviewRecord,
    model: &str,
    reasoning_effort: Option<&str>,
    ocr_effort: &str,
    parsed: &ParsedOcrVerdict,
) -> String {
    let mut md = String::new();
    md.push_str(&format!(
        "# OpenCodeReview Report — Review #{} (R{})\n\n",
        rv.id, rv.round
    ));
    md.push_str(&format!("- **Verdict:** `{}`\n", parsed.verdict));
    md.push_str(&format!(
        "- **Author / Reviewer:** `{}` -> `{}`\n",
        rv.author_peer, rv.reviewer_peer
    ));
    if let Some(b) = &rv.branch {
        md.push_str(&format!(
            "- **Branch:** `{}`{}\n",
            b,
            rv.head_sha
                .as_deref()
                .map(|s| format!(" (`{s}`)"))
                .unwrap_or_default()
        ));
    }
    md.push_str(&format!(
        "- **Engine:** Alibaba OpenCodeReview (`{}` · reasoning=`{}` · ocr_effort=`{}`)\n",
        model,
        reasoning_effort.unwrap_or("default"),
        ocr_effort
    ));
    md.push_str(&format!(
        "- **Findings:** {} blocker(s), {} important, {} nit(s)\n",
        parsed.blockers.len(),
        parsed.important.len(),
        parsed.nits.len()
    ));
    md.push_str(&format!(
        "- **Stats:** {} file(s) reviewed · {} tokens (in={} out={} cache_read={}){}\n\n",
        parsed.summary.files_reviewed,
        parsed.summary.total_tokens,
        parsed.summary.input_tokens,
        parsed.summary.output_tokens,
        parsed.summary.cache_read_tokens,
        if parsed.summary.elapsed.is_empty() {
            String::new()
        } else {
            format!(" · elapsed {}", parsed.summary.elapsed)
        }
    ));

    let render_group = |out: &mut String, title: &str, tag: &str, items: &[OcrJsonComment]| {
        if items.is_empty() {
            return;
        }
        out.push_str(&format!("## {title} ({})\n\n", items.len()));
        for (idx, c) in items.iter().enumerate() {
            let loc = if c.start_line > 0 {
                if c.end_line > c.start_line {
                    format!("{}:{}-{}", c.path, c.start_line, c.end_line)
                } else {
                    format!("{}:{}", c.path, c.start_line)
                }
            } else {
                c.path.clone()
            };
            let meta = match (c.severity.is_empty(), c.category.is_empty()) {
                (false, false) => format!(" ({}/{})", c.severity, c.category),
                (false, true) => format!(" ({})", c.severity),
                (true, false) => format!(" ({})", c.category),
                (true, true) => String::new(),
            };
            out.push_str(&format!(
                "### {}. [{}] `{}`{}\n\n{}\n\n",
                idx + 1,
                tag,
                loc,
                meta,
                c.content.trim()
            ));
            if !c.suggestion_code.trim().is_empty() {
                out.push_str("**Suggested fix:**\n```\n");
                out.push_str(c.suggestion_code.trim_end());
                out.push_str("\n```\n\n");
            }
        }
    };

    if parsed.blockers.is_empty() && parsed.important.is_empty() && parsed.nits.is_empty() {
        md.push_str("## Summary\n\nNo issues found by OpenCodeReview. Looks good to merge.\n\n");
    } else {
        render_group(&mut md, "Blockers", "BLOCKER", &parsed.blockers);
        render_group(&mut md, "Important", "IMPORTANT", &parsed.important);
        render_group(&mut md, "Nits", "NIT", &parsed.nits);
    }

    if let Some(analysis) = parsed.analysis.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        md.push_str("## Change Analysis\n\n");
        md.push_str(analysis);
        md.push('\n');
    }

    md
}

pub fn build_ocr_summary(
    model: &str,
    parsed: &ParsedOcrVerdict,
) -> String {
    let label = short_model_label(model);
    if parsed.blockers.is_empty() && parsed.important.is_empty() {
        if parsed.nits.is_empty() {
            return format!(
                "[OCR {label}] Clean review ({} file(s), 0 findings). Approved.",
                parsed.summary.files_reviewed
            );
        }
        let sample = parsed
            .nits
            .iter()
            .take(2)
            .map(|c| format!("[NIT] {}:{}: {}", c.path, c.start_line, truncate_line(c.content.lines().next().unwrap_or(""), 90)))
            .collect::<Vec<_>>()
            .join("; ");
        return format!(
            "[OCR {label}] Approved with {} nit(s) ({} file(s)): {}",
            parsed.nits.len(),
            parsed.summary.files_reviewed,
            sample
        );
    }

    let mut highlights = Vec::new();
    for c in parsed.blockers.iter().take(2) {
        highlights.push(format!(
            "[BLOCKER] {}:{}: {}",
            c.path,
            c.start_line,
            truncate_line(c.content.lines().next().unwrap_or(""), 100)
        ));
    }
    let rem = 3usize.saturating_sub(highlights.len());
    for c in parsed.important.iter().take(rem) {
        highlights.push(format!(
            "[IMPORTANT] {}:{}: {}",
            c.path,
            c.start_line,
            truncate_line(c.content.lines().next().unwrap_or(""), 100)
        ));
    }
    format!(
        "[OCR {label}] {} blocker(s), {} important, {} nit(s) across {} file(s): {}",
        parsed.blockers.len(),
        parsed.important.len(),
        parsed.nits.len(),
        parsed.summary.files_reviewed,
        highlights.join(" | ")
    )
}

fn discover_candidate_repos(ws: &Workspace) -> Vec<(PathBuf, Option<String>)> {
    let mut repos = vec![(
        ws.repo_root.clone(),
        Some(ws.config.project.integration_branch.clone()),
    )];
    let mut seen: HashSet<PathBuf> = HashSet::new();
    seen.insert(
        fs::canonicalize(&ws.repo_root).unwrap_or_else(|_| ws.repo_root.clone()),
    );

    // Extra repos from config
    for raw in &ws.config.ocr.extra_repos {
        let p = PathBuf::from(expand_env_value(raw));
        let full = if p.is_absolute() { p } else { ws.repo_root.join(p) };
        if full.is_dir() {
            let canon = fs::canonicalize(&full).unwrap_or_else(|_| full.clone());
            if seen.insert(canon) {
                repos.push((full, None));
            }
        }
    }

    // Submodules from .gitmodules (e.g. peerswarm, third_party/sparkinfer, etc.)
    let gitmodules = ws.repo_root.join(".gitmodules");
    if let Ok(content) = fs::read_to_string(&gitmodules) {
        for line in content.lines() {
            let t = line.trim();
            if let Some(rest) = t.strip_prefix("path") {
                if let Some((_, val)) = rest.split_once('=') {
                    let sub = ws.repo_root.join(val.trim());
                    if sub.is_dir() && sub.join(".git").exists() {
                        let canon = fs::canonicalize(&sub).unwrap_or_else(|_| sub.clone());
                        if seen.insert(canon) {
                            repos.push((sub, None));
                        }
                    }
                }
            }
        }
    }

    repos
}

fn git_rev_parse_commit(repo: &Path, rev: &str) -> Option<String> {
    let out = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "rev-parse", "--verify", "--quiet", &format!("{rev}^{{commit}}")])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!sha.is_empty()).then_some(sha)
}

fn git_default_base_ref(repo: &Path, hint: Option<&str>) -> Option<String> {
    let mut candidates = Vec::new();
    if let Some(h) = hint {
        candidates.push(format!("origin/{h}"));
        candidates.push(h.to_string());
    }
    if let Ok(out) = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD"])
        .output()
    {
        if out.status.success() {
            let sym = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !sym.is_empty() {
                candidates.push(sym);
            }
        }
    }
    for fallback in ["origin/main", "origin/dev", "main", "dev", "origin/master", "master"] {
        candidates.push(fallback.to_string());
    }
    for c in candidates {
        if git_rev_parse_commit(repo, &c).is_some() {
            return Some(c);
        }
    }
    None
}

fn git_try_fetch_branch(repo: &Path, branch: &str) {
    let _ = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "fetch", "--quiet", "origin", branch])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .output();
}

/// Resolve which local git repository (main repo or submodule) contains the review's branch/SHA
/// and determine the exact merge-base diff range for `ocr review`.
pub fn resolve_git_review_target(ws: &Workspace, rv: &ReviewRecord) -> Result<GitReviewTarget> {
    let repos = discover_candidate_repos(ws);
    let branch = rv.branch.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let sha_hint = rv.head_sha.as_deref().map(str::trim).filter(|s| !s.is_empty());

    // Pass 1: pure local resolution (no network). Pass 2: fetch branch from origin if needed.
    for do_fetch in [false, true] {
        for (repo_dir, base_hint) in &repos {
            if do_fetch {
                if let Some(b) = branch {
                    git_try_fetch_branch(repo_dir, b);
                } else {
                    continue;
                }
            }
            let mut head_commit = sha_hint.and_then(|s| git_rev_parse_commit(repo_dir, s));
            if head_commit.is_none() {
                if let Some(b) = branch {
                    head_commit = git_rev_parse_commit(repo_dir, b)
                        .or_else(|| git_rev_parse_commit(repo_dir, &format!("origin/{b}")))
                        .or_else(|| git_rev_parse_commit(repo_dir, &format!("refs/heads/{b}")));
                }
            }
            let Some(head_sha) = head_commit else {
                continue;
            };

            if let Some(base_ref) = git_default_base_ref(repo_dir, base_hint.as_deref()) {
                let mb_out = Command::new("git")
                    .args(["-C", &repo_dir.to_string_lossy(), "merge-base", &base_ref, &head_sha])
                    .output()
                    .ok();
                if let Some(out) = mb_out.filter(|o| o.status.success()) {
                    let mb = String::from_utf8_lossy(&out.stdout).trim().to_string();
                    if !mb.is_empty() && mb != head_sha {
                        return Ok(GitReviewTarget {
                            repo_dir: repo_dir.clone(),
                            base_ref: Some(mb),
                            head_ref: head_sha,
                            single_commit: None,
                        });
                    }
                }
            }

            // If head_sha is already on base (e.g. single commit review), review that single commit if parent exists
            if git_rev_parse_commit(repo_dir, &format!("{head_sha}~1")).is_some() {
                return Ok(GitReviewTarget {
                    repo_dir: repo_dir.clone(),
                    base_ref: None,
                    head_ref: head_sha.clone(),
                    single_commit: Some(head_sha),
                });
            }
        }
    }

    bail!(
        "could not resolve review git target (branch={:?}, sha={:?}) in main repo or submodules",
        branch,
        sha_hint
    )
}

const SEVERITY_CALIBRATION_INSTRUCTIONS: &str = "\n## Severity Calibration\n\
- `critical`: BLOCKER (crash, data corruption, security vulnerability, broken contract, deadlock).\n\
- `high`: IMPORTANT (real logic bug, race condition, edge-case failure, missing regression guard).\n\
- `medium`: IMPORTANT (meaningful reliability/perf/maintainability issue; style/doc is NIT).\n\
- `low`: NIT (minor cleanup, naming, optional polish).\n\
Focus strictly on high-signal, verifiable bugs in the changed code; avoid speculative noise.\n";

fn take_first_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

fn take_last_chars(s: &str, max_chars: usize) -> String {
    let total = s.chars().count();
    if total <= max_chars {
        return s.to_string();
    }
    s.chars().skip(total - max_chars).collect()
}

/// Truncate a named section's body to fit within `max_chars` (counting Unicode scalar values,
/// NEVER byte offsets), appending an explicit marker reporting how many characters were cut.
fn truncate_section_with_marker(
    heading: &str,
    body: &str,
    label: &str,
    max_chars: usize,
    limit_label: usize,
) -> String {
    let body_trimmed = body.trim();
    if body_trimmed.is_empty() || max_chars == 0 {
        return String::new();
    }
    let full = format!("{heading}{body_trimmed}\n");
    if full.chars().count() <= max_chars {
        return full;
    }

    let orig_chars = body_trimmed.chars().count();
    let heading_chars = heading.chars().count();
    let omitted = format!(
        "{heading}[... {label} omitted ({orig_chars} chars) to stay within {limit_label}-char OCR limit ...]\n"
    );
    if heading_chars + 80 >= max_chars {
        if omitted.chars().count() <= max_chars {
            return omitted;
        }
        return String::new();
    }

    // Estimate worst-case marker length (orig_chars digits are an upper bound on cut_chars digits).
    let sample_marker = format!(
        "\n[... truncated {orig_chars} of {orig_chars} chars from {label} to stay within {limit_label}-char OCR limit ...]\n"
    );
    let marker_budget = sample_marker.chars().count();
    if heading_chars + marker_budget >= max_chars {
        if omitted.chars().count() <= max_chars {
            return omitted;
        }
        return String::new();
    }
    let keep_chars = max_chars - heading_chars - marker_budget;
    let kept = take_first_chars(body_trimmed, keep_chars);
    let cut_chars = orig_chars.saturating_sub(kept.chars().count());
    let marker = format!(
        "\n[... truncated {cut_chars} of {orig_chars} chars from {label} to stay within {limit_label}-char OCR limit ...]\n"
    );
    let mut out = format!("{heading}{kept}{marker}");
    if out.chars().count() > max_chars {
        out = take_first_chars(&out, max_chars);
    }
    out
}

/// Assemble the OCR `--background-file` text strictly bounded to `<= max_chars` Unicode characters
/// (`MAX_OCR_BACKGROUND_CHARS = 7_500`, safely below `ocr`'s hard 8,000-char limit), preserving
/// high-priority sections first:
/// 1. Header (review ID/round, peers, branch, head SHA, exact commit range) + review instructions
/// 2. Author review scope / summary
/// 3. Prior review rounds
/// 4. Linked work item
/// 5. Attached artifact (truncated FIRST with an explicit char-cut marker!)
#[allow(clippy::too_many_arguments)]
pub fn assemble_background_context_bounded(
    header: &str,
    summary: Option<&str>,
    prior_rounds: Option<&str>,
    work_item: Option<&str>,
    artifact_label: Option<&str>,
    artifact_body: Option<&str>,
    instructions: &str,
    max_chars: usize,
) -> String {
    let core_header_chars = header.chars().count();
    let instr_chars = instructions.chars().count();

    // Reserve space for header + instructions first (always kept whenever they fit within max_chars).
    if core_header_chars + instr_chars >= max_chars {
        let mut combined = format!("{header}{instructions}");
        if combined.chars().count() > max_chars {
            combined = take_first_chars(&combined, max_chars);
        }
        return combined;
    }

    let mut remaining = max_chars - core_header_chars - instr_chars;
    let mut middle = String::new();

    // Priority 2: Author review scope (summary)
    if let Some(s) = summary.map(str::trim).filter(|s| !s.is_empty()) {
        let sec = truncate_section_with_marker(
            "\n## Author Review Scope\n\n",
            s,
            "summary",
            remaining,
            max_chars,
        );
        let used = sec.chars().count();
        remaining = remaining.saturating_sub(used);
        middle.push_str(&sec);
    }

    // Priority 3: Prior review rounds
    if let Some(pr) = prior_rounds.map(str::trim).filter(|s| !s.is_empty()) {
        let sec = truncate_section_with_marker(
            "\n## Prior Review Rounds (verify fixes & regressions)\n\n",
            pr,
            "prior review rounds",
            remaining,
            max_chars,
        );
        let used = sec.chars().count();
        remaining = remaining.saturating_sub(used);
        middle.push_str(&sec);
    }

    // Priority 4: Linked work item
    if let Some(wi) = work_item.map(str::trim).filter(|s| !s.is_empty()) {
        let sec = truncate_section_with_marker("\n", wi, "linked work item", remaining, max_chars);
        let used = sec.chars().count();
        remaining = remaining.saturating_sub(used);
        middle.push_str(&sec);
    }

    // Priority 5 (truncated FIRST): Attached artifact
    if let Some(body) = artifact_body.map(str::trim).filter(|s| !s.is_empty()) {
        let label = artifact_label.unwrap_or("artifact");
        let heading = format!("\n## Linked Brief / Artifact (`{label}`)\n\n");
        let sec = truncate_section_with_marker(
            &heading,
            body,
            &format!("artifact '{label}'"),
            remaining,
            max_chars,
        );
        middle.push_str(&sec);
    }

    let mut out = format!("{header}{middle}{instructions}");
    if out.chars().count() > max_chars {
        out = take_first_chars(&out, max_chars);
    }
    out
}

fn build_background_context(
    ws: &Workspace,
    conn: &Connection,
    rv: &ReviewRecord,
    git_target: Option<&GitReviewTarget>,
) -> String {
    let mut header = String::new();
    header.push_str(&format!(
        "# PeerSwarm Code Review Context (Review #{} R{})\n\n",
        rv.id, rv.round
    ));
    header.push_str(&format!(
        "- Author: `{}`\n- Target Reviewer: `{}` (tier: `{}`)\n",
        rv.author_peer, rv.reviewer_peer, rv.requested_tier
    ));
    if let Some(b) = &rv.branch {
        header.push_str(&format!("- Branch: `{b}`\n"));
    }
    if let Some(s) = &rv.head_sha {
        header.push_str(&format!("- Head SHA: `{s}`\n"));
    }
    if let Some(gt) = git_target {
        if let Some(c) = &gt.single_commit {
            header.push_str(&format!("- Commit: `{c}`\n"));
        } else if let Some(base) = &gt.base_ref {
            header.push_str(&format!("- Commit Range: `{base}..{}`\n", gt.head_ref));
        }
    }

    let summary = (!rv.summary.trim().is_empty())
        .then(|| sessions::redact_secrets_for_workspace(ws, rv.summary.trim()));

    let mut prior_rounds = None;
    if rv.round > 1 {
        if let Ok(all) = review::list_reviews(
            conn,
            &review::ReviewFilter {
                kind: Some(&rv.kind),
                include_closed: true,
                limit: 30,
                ..Default::default()
            },
        ) {
            let priors: Vec<&ReviewRecord> = all
                .iter()
                .filter(|r| {
                    r.id != rv.id
                        && r.round < rv.round
                        && ((rv.merge_id.is_some() && r.merge_id == rv.merge_id)
                            || (rv.branch.is_some() && r.branch == rv.branch))
                })
                .collect();
            if !priors.is_empty() {
                let mut pr = String::new();
                for p in priors.iter().take(4) {
                    pr.push_str(&format!(
                        "- R{} (review #{} by `{}` -> `{}`, B={} I={} N={}): {}\n",
                        p.round,
                        p.id,
                        p.reviewer_peer,
                        p.status,
                        p.blockers_count,
                        p.important_count,
                        p.nits_count,
                        truncate_line(&p.summary, 320)
                    ));
                }
                prior_rounds = Some(sessions::redact_secrets_for_workspace(ws, &pr));
            }
        }
    }

    let mut work_item = None;
    if let Some(iid) = rv.item_id {
        if let Ok(item) = pm::get_item(conn, iid) {
            let mut wi = format!(
                "## Linked Work Item #{}: {} ({} | {})\n\n",
                item.id, item.title, item.kind, item.priority
            );
            if !item.body.trim().is_empty() {
                wi.push_str(&truncate_line(item.body.trim(), 2500));
            }
            work_item = Some(sessions::redact_secrets_for_workspace(ws, &wi));
        }
    }

    let mut artifact_body = None;
    if let Some(art_rel) = rv.artifact_path.as_deref() {
        let full = ws.work_dir.join(art_rel);
        if full.is_file() {
            if let Ok(raw) = fs::read_to_string(&full) {
                artifact_body = Some(sessions::redact_secrets_for_workspace(ws, &raw));
            }
        }
    }

    let header_redacted = sessions::redact_secrets_for_workspace(ws, &header);
    let assembled = assemble_background_context_bounded(
        &header_redacted,
        summary.as_deref(),
        prior_rounds.as_deref(),
        work_item.as_deref(),
        rv.artifact_path.as_deref(),
        artifact_body.as_deref(),
        SEVERITY_CALIBRATION_INSTRUCTIONS,
        MAX_OCR_BACKGROUND_CHARS,
    );
    // Final redaction pass + hard char cap guarantee (never > 8,000 Unicode chars!).
    let redacted = sessions::redact_secrets_for_workspace(ws, &assembled);
    if redacted.chars().count() > MAX_OCR_BACKGROUND_CHARS {
        take_first_chars(&redacted, MAX_OCR_BACKGROUND_CHARS)
    } else {
        redacted
    }
}

/// Scrub secrets, auth headers, literal API keys, ANSI CSI escapes, bidi override characters, and
/// stray control characters before persisting any OCR failure diagnostic or review error note.
pub fn scrub_ocr_diagnostic_text(
    ws: &Workspace,
    raw: &str,
    extra_secrets: &[String],
) -> String {
    let mut s = sessions::redact_secrets_for_workspace(ws, raw);
    if !extra_secrets.is_empty() {
        s = sessions::redact_secrets_with_literals(&s, extra_secrets);
    }
    // Strip ANSI escape sequences and bidi override / non-printable control chars (keep \n and \t).
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            if chars.peek() == Some(&'[') {
                chars.next();
                for c2 in chars.by_ref() {
                    if c2.is_ascii_alphabetic() {
                        break;
                    }
                }
            }
            continue;
        }
        let is_bidi = matches!(
            ch,
            '\u{061C}'
                | '\u{200E}'
                | '\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2066}'..='\u{2069}'
        );
        if is_bidi {
            continue;
        }
        if ch.is_control() && ch != '\n' && ch != '\t' {
            if ch == '\r' {
                continue;
            }
            out.push(' ');
            continue;
        }
        out.push(ch);
    }
    out
}

fn git_diff_file_count(target: &GitReviewTarget) -> Option<usize> {
    let out = if let Some(commit) = &target.single_commit {
        Command::new("git")
            .args([
                "-C",
                &target.repo_dir.to_string_lossy(),
                "diff-tree",
                "--no-commit-id",
                "--name-only",
                "-r",
                commit,
            ])
            .output()
            .ok()?
    } else if let Some(base) = &target.base_ref {
        Command::new("git")
            .args([
                "-C",
                &target.repo_dir.to_string_lossy(),
                "diff",
                "--name-only",
                &format!("{base}..{}", target.head_ref),
            ])
            .output()
            .ok()?
    } else {
        return None;
    };
    if !out.status.success() {
        return None;
    }
    Some(
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| !l.trim().is_empty())
            .count(),
    )
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrDiagGitTarget {
    pub repo_dir: String,
    pub base_ref: Option<String>,
    pub head_ref: String,
    pub single_commit: Option<String>,
    pub diff_file_count: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrDiagManifestSummary {
    pub terminal_state: String,
    pub failure_class: String,
    pub selected_count: usize,
    pub completed_count: usize,
    pub failed: Vec<OcrManifestFailedItem>,
    pub excluded: Vec<OcrManifestExcludedItem>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrDiagResultSummary {
    pub status: String,
    pub review_status: String,
    pub message: String,
    pub error: Option<String>,
    pub summary: Option<OcrJsonSummary>,
    pub manifest: Option<OcrDiagManifestSummary>,
    pub warnings: Vec<OcrJsonWarning>,
    pub analysis_diagnostics: Option<OcrAnalysisMeta>,
    pub retry_report: Option<OcrRetryReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrFailureDiagnostic {
    pub schema_version: &'static str,
    pub captured_at: String,
    pub review_id: i64,
    pub round: i64,
    pub item_id: Option<i64>,
    pub author_peer: String,
    pub reviewer_peer: String,
    pub vendor: String,
    pub model: String,
    pub ocr_effort: String,
    pub reasoning_effort: Option<String>,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub cancelled_by_stop: bool,
    pub duration_ms: u64,
    pub command_args: Vec<String>,
    pub git_target: OcrDiagGitTarget,
    pub failure_kind: &'static str,
    pub primary_error: String,
    pub stderr_total_bytes: usize,
    pub stderr_truncated: bool,
    pub stderr_tail: String,
    pub result_parse_error: Option<String>,
    pub result_summary: Option<OcrDiagResultSummary>,
    pub retention_note: &'static str,
}

#[allow(clippy::too_many_arguments)]
fn persist_ocr_failure_diagnostic(
    ws: &Workspace,
    rv: &ReviewRecord,
    vendor: &str,
    route: &OcrModelRoute,
    ocr_effort: &str,
    git_target: &GitReviewTarget,
    diff_file_count: Option<usize>,
    command_args: &[String],
    exit_code: Option<i32>,
    timed_out: bool,
    cancelled_by_stop: bool,
    duration_ms: u64,
    failure_kind: &OcrFailureKind,
    primary_error: &str,
    raw_stderr: &str,
    parsed_json: Option<&OcrJsonOutput>,
    result_parse_error: Option<&str>,
    extra_secrets: &[String],
) -> Option<String> {
    let scrub = |text: &str, max_chars: usize| -> String {
        let cleaned = scrub_ocr_diagnostic_text(ws, text, extra_secrets);
        truncate_line(&cleaned, max_chars)
    };

    let scrubbed_stderr_full = scrub_ocr_diagnostic_text(ws, raw_stderr, extra_secrets);
    let stderr_total_bytes = raw_stderr.len();
    let stderr_truncated = scrubbed_stderr_full.chars().count() > MAX_OCR_DIAG_STDERR_TAIL_CHARS;
    let stderr_tail = take_last_chars(&scrubbed_stderr_full, MAX_OCR_DIAG_STDERR_TAIL_CHARS);

    let result_summary = parsed_json.map(|j| {
        let err_str = j
            .error
            .as_ref()
            .and_then(format_json_error_value)
            .map(|s| scrub(&s, 512));
        let manifest = j.manifest.as_ref().map(|m| OcrDiagManifestSummary {
            terminal_state: scrub(&m.terminal_state, 64),
            failure_class: scrub(&m.failure_class, 64),
            selected_count: m.coverage.selected.len(),
            completed_count: m.coverage.completed.len(),
            failed: m
                .coverage
                .failed
                .iter()
                .take(16)
                .map(|f| OcrManifestFailedItem {
                    path: scrub(&f.path, 200),
                    classification: scrub(&f.classification, 64),
                    reason: scrub(&f.reason, 256),
                    summary: scrub(&f.summary, 256),
                })
                .collect(),
            excluded: m
                .coverage
                .excluded
                .iter()
                .take(16)
                .map(|e| OcrManifestExcludedItem {
                    path: scrub(&e.path, 200),
                    exclude_reason: scrub(&e.exclude_reason, 64),
                })
                .collect(),
        });
        let warnings = j
            .warnings
            .iter()
            .take(16)
            .map(|w| OcrJsonWarning {
                kind: scrub(&w.kind, 64),
                file: scrub(&w.file, 200),
                message: scrub(&w.message, 256),
            })
            .collect();
        let analysis_diagnostics = j.analysis_meta.as_ref().map(|am| OcrAnalysisMeta {
            execution_status: scrub(&am.execution_status, 64),
            submission_status: scrub(&am.submission_status, 64),
            stop_reason: scrub(&am.stop_reason, 64),
            errors: am.errors.iter().take(8).map(|e| scrub(e, 256)).collect(),
            warnings: am.warnings.iter().take(8).map(|w| scrub(w, 256)).collect(),
        });
        let retry_report = j.retry_report.as_ref().map(|rr| OcrRetryReport {
            total_requests: rr.total_requests,
            failed_requests: rr.failed_requests,
            total_retries: rr.total_retries,
            requests: rr
                .requests
                .iter()
                .take(16)
                .map(|req| OcrRetryRequest {
                    model: scrub(&req.model, 128),
                    file_path: scrub(&req.file_path, 200),
                    task_type: scrub(&req.task_type, 64),
                    outcome: scrub(&req.outcome, 64),
                    attempts: req
                        .attempts
                        .iter()
                        .take(10)
                        .map(|a| OcrRetryAttempt {
                            attempt: a.attempt,
                            outcome: scrub(&a.outcome, 64),
                            error_class: scrub(&a.error_class, 64),
                            failure_phase: scrub(&a.failure_phase, 64),
                            status_code: a.status_code,
                        })
                        .collect(),
                })
                .collect(),
        });
        OcrDiagResultSummary {
            status: scrub(&j.status, 64),
            review_status: scrub(&j.review_status, 64),
            message: scrub(&j.message, 320),
            error: err_str,
            summary: j.summary.clone(),
            manifest,
            warnings,
            analysis_diagnostics,
            retry_report,
        }
    });

    let fk_label = match failure_kind {
        OcrFailureKind::BillingOrAuth => "billing_or_auth",
        OcrFailureKind::RateLimited => "rate_limited",
        OcrFailureKind::LocalOrInput => "local_or_input",
    };

    let diag = OcrFailureDiagnostic {
        schema_version: "peerswarm.ocr-diag/v1",
        captured_at: now_iso(),
        review_id: rv.id,
        round: rv.round,
        item_id: rv.item_id,
        author_peer: rv.author_peer.clone(),
        reviewer_peer: rv.reviewer_peer.clone(),
        vendor: vendor.to_string(),
        model: route.model.clone(),
        ocr_effort: ocr_effort.to_string(),
        reasoning_effort: route.reasoning_effort.clone(),
        exit_code,
        timed_out,
        cancelled_by_stop,
        duration_ms,
        command_args: command_args.iter().map(|a| scrub(a, 240)).collect(),
        git_target: OcrDiagGitTarget {
            repo_dir: git_target.repo_dir.display().to_string(),
            base_ref: git_target.base_ref.clone(),
            head_ref: git_target.head_ref.clone(),
            single_commit: git_target.single_commit.clone(),
            diff_file_count,
        },
        failure_kind: fk_label,
        primary_error: scrub(primary_error, 360),
        stderr_total_bytes,
        stderr_truncated,
        stderr_tail,
        result_parse_error: result_parse_error.map(|e| scrub(e, 256)),
        result_summary,
        retention_note: OCR_DIAG_RETENTION_NOTE,
    };

    let today = Utc::now().format("%Y/%m/%d").to_string();
    let dir = ws.data_dir.join(&today);
    if fs::create_dir_all(&dir).is_err() {
        return None;
    }
    let fname = format!(
        "ocr-diag-review-{}-r{}-{}.json",
        rv.id,
        rv.round,
        Utc::now().timestamp_millis()
    );
    let full = dir.join(&fname);
    let json_bytes = serde_json::to_string_pretty(&diag).ok()?;
    fs::write(&full, json_bytes).ok()?;
    let _ = fs::set_permissions(&full, fs::Permissions::from_mode(0o600));
    Some(format!("data/{today}/{fname}"))
}

fn write_ocr_config_json(
    ocr_home: &Path,
    ws: &Workspace,
    route: &OcrModelRoute,
    use_openrouter_preset: bool,
) -> Result<()> {
    let api_base = route
        .api_base
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ws.config.ocr.api_base);
    let protocol = route
        .protocol
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ws.config.ocr.protocol);
    let mut provider_entry = serde_json::Map::new();
    provider_entry.insert("url".into(), serde_json::json!(api_base));
    provider_entry.insert("protocol".into(), serde_json::json!(protocol));
    provider_entry.insert(
        "timeout_sec".into(),
        serde_json::json!(ws.config.ocr.http_timeout_secs),
    );
    if let Some(ref eff) = route.reasoning_effort {
        let trimmed = eff.trim();
        if !trimmed.is_empty() {
            provider_entry.insert(
                "extra_body".into(),
                serde_json::json!({ "reasoning": { "effort": trimmed } }),
            );
        }
    }

    let cfg = if use_openrouter_preset {
        serde_json::json!({
            "provider": "openrouter",
            "model": route.model,
            "providers": {
                "openrouter": serde_json::Value::Object(provider_entry),
            }
        })
    } else {
        // Non-OpenRouter custom endpoint: rely on OCR_LLM_* env vars + optional extra_body in llm section
        let mut llm_obj = serde_json::Map::new();
        llm_obj.insert("timeout_sec".into(), serde_json::json!(ws.config.ocr.http_timeout_secs));
        if let Some(ref eff) = route.reasoning_effort {
            let trimmed = eff.trim();
            if !trimmed.is_empty() {
                llm_obj.insert(
                    "extra_body".into(),
                    serde_json::json!({ "reasoning": { "effort": trimmed } }),
                );
            }
        }
        serde_json::json!({ "llm": serde_json::Value::Object(llm_obj) })
    };

    let cfg_path = ocr_home.join("config.json");
    fs::write(&cfg_path, serde_json::to_string_pretty(&cfg)?)?;
    let _ = fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600));
    Ok(())
}

/// Run an OCR review synchronously for a review ID (used by both the background worker and `review ocr run`).
pub fn execute_ocr_review(
    ws: &Workspace,
    review_id: i64,
    stop: Option<&AtomicBool>,
    version: Option<&AtomicU64>,
) -> Result<ReviewRecord> {
    execute_ocr_review_with_wall_timeout(ws, review_id, stop, version, None)
}

/// Same as `execute_ocr_review`, allowing tests to inject a short wall-clock deadline without any
/// environment-variable bypass in production.
pub fn execute_ocr_review_with_wall_timeout(
    ws: &Workspace,
    review_id: i64,
    stop: Option<&AtomicBool>,
    version: Option<&AtomicU64>,
    wall_timeout_override: Option<Duration>,
) -> Result<ReviewRecord> {
    let conn = db::open_workspace_db(ws)?;
    let rv = review::get_review(&conn, review_id)?;
    if matches!(rv.status.as_str(), "approved" | "changes_requested" | "commented" | "waived" | "cancelled") {
        return Ok(rv);
    }
    if rv.ocr_status.as_deref() == Some("running") {
        let holder_pid: Option<i64> = conn
            .query_row(
                "SELECT ocr_worker_pid FROM reviews WHERE id = ?1",
                params![review_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        let my_pid = std::process::id() as i64;
        if let Some(pid) = holder_pid {
            if pid > 0 && pid != my_pid && proc_util::is_process_alive(pid, 0) {
                bail!("review #{review_id} is already being reviewed by OCR worker PID {pid}");
            }
        }
    }

    let vendor = ws
        .config
        .peers
        .get(&rv.reviewer_peer)
        .map(|p| p.vendor.clone())
        .unwrap_or_default();

    let route = match ws
        .config
        .ocr
        .route_for_peer(&rv.reviewer_peer, &vendor, &rv.requested_tier)
    {
        Some(r) => r.clone(),
        None => {
            return fallback_review_to_peer(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                &format!(
                    "no OCR model configured for vendor '{}' tier '{}'",
                    vendor, rv.requested_tier
                ),
                version,
            );
        }
    };

    let binary = match resolve_binary(ws) {
        Some(b) => b,
        None => {
            return fallback_review_to_peer(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                &format!("ocr binary '{}' not found", ws.config.ocr.binary),
                version,
            );
        }
    };

    let api_key = match resolve_api_key(ws) {
        Some(k) => k,
        None => {
            return fallback_review_to_peer(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::BillingOrAuth,
                "OCR API key missing or unreadable",
                version,
            );
        }
    };

    let git_target = match resolve_git_review_target(ws, &rv) {
        Ok(t) => t,
        Err(e) => {
            return fallback_review_to_peer(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                &e.to_string(),
                version,
            );
        }
    };

    let ocr_effort = route
        .ocr_effort
        .clone()
        .unwrap_or_else(|| ws.config.ocr.default_effort.clone());

    let now = now_iso();
    let pid = std::process::id() as i64;
    conn.execute(
        "UPDATE reviews SET
            status = 'in_progress',
            review_engine = 'ocr',
            ocr_status = 'running',
            ocr_model = ?1,
            ocr_effort = ?2,
            ocr_error = NULL,
            ocr_worker_pid = ?3,
            ocr_started_at = ?4,
            updated_at = ?4
         WHERE id = ?5",
        params![
            route.model,
            route
                .reasoning_effort
                .as_deref()
                .map(|r| format!("{ocr_effort}/{r}"))
                .unwrap_or_else(|| ocr_effort.clone()),
            pid,
            now,
            review_id
        ],
    )?;
    let _ = log_event(
        &conn,
        "review.ocr_start",
        &rv.reviewer_peer,
        &format!(
            "Started OpenCodeReview for review #{} (R{}, model={}, effort={})",
            rv.id, rv.round, route.model, ocr_effort
        ),
        Some(&serde_json::json!({
            "review_id": rv.id,
            "model": route.model,
            "vendor": vendor,
            "ocr_effort": ocr_effort,
            "reasoning_effort": route.reasoning_effort,
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "ocr",
        &format!(
            "Started OCR review #{} (R{}, {} -> {}, model={})",
            rv.id, rv.round, rv.author_peer, rv.reviewer_peer, route.model
        ),
    );
    if let Some(v) = version {
        v.fetch_add(1, Ordering::Relaxed);
    }

    let bg_text = build_background_context(ws, &conn, &rv, Some(&git_target));
    let diff_file_count = git_diff_file_count(&git_target);
    drop(conn); // Release DB connection before long-running subprocess

    // Private 0700 per-run scratch directory under state_dir/caches/ocr-runs/
    let run_dir = ws
        .state_dir
        .join("caches/ocr-runs")
        .join(format!("review-{}-{}", rv.id, Utc::now().timestamp_millis()));
    let ocr_home = run_dir.join("ocr-home");
    fs::create_dir_all(&ocr_home)
        .with_context(|| format!("failed creating OCR run dir {}", ocr_home.display()))?;
    let _ = fs::set_permissions(&run_dir, fs::Permissions::from_mode(0o700));
    let _ = fs::set_permissions(&ocr_home, fs::Permissions::from_mode(0o700));

    let bg_path = run_dir.join("background.md");
    let out_json_path = run_dir.join("result.json");
    let stderr_path = run_dir.join("stderr.log");
    fs::write(&bg_path, &bg_text)?;

    let route_api_base = route
        .api_base
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ws.config.ocr.api_base);
    let route_protocol = route
        .protocol
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ws.config.ocr.protocol);
    let use_openrouter_preset = is_openrouter_api(route_api_base);
    write_ocr_config_json(&ocr_home, ws, &route, use_openrouter_preset)?;

    let mut cli_args: Vec<String> = vec![
        "review".to_string(),
        "--repo".to_string(),
        git_target.repo_dir.display().to_string(),
        "--format".to_string(),
        "json".to_string(),
        "--audience".to_string(),
        "agent".to_string(),
        "--effort".to_string(),
        ocr_effort.clone(),
        "--concurrency".to_string(),
        ws.config.ocr.subtask_concurrency.max(1).to_string(),
        "--timeout".to_string(),
        ws.config.ocr.timeout_mins.max(1).to_string(),
        "--background-file".to_string(),
        bg_path.display().to_string(),
        "--output".to_string(),
        out_json_path.display().to_string(),
    ];

    if let Some(commit) = &git_target.single_commit {
        cli_args.push("--commit".to_string());
        cli_args.push(commit.clone());
    } else if let Some(base) = &git_target.base_ref {
        cli_args.push("--from".to_string());
        cli_args.push(base.clone());
        cli_args.push("--to".to_string());
        cli_args.push(git_target.head_ref.clone());
    }

    if ws.config.ocr.max_tokens_budget > 0 {
        cli_args.push("--max-tokens-budget".to_string());
        cli_args.push(ws.config.ocr.max_tokens_budget.to_string());
    }
    if ws.config.ocr.include_analysis {
        cli_args.push("--analysis".to_string());
    }
    if let Some(excl) = ws
        .config
        .ocr
        .exclude
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cli_args.push("--exclude".to_string());
        cli_args.push(excl.to_string());
    }

    let mut diag_command_args = Vec::with_capacity(cli_args.len() + 1);
    diag_command_args.push(binary.display().to_string());
    diag_command_args.extend(cli_args.iter().cloned());

    let mut cmd = Command::new(&binary);
    cmd.args(&cli_args);

    // Isolate OCR credentials strictly via env vars (never written to disk, never inherited from unrelated providers)
    cmd.env("OCR_HOME", &ocr_home)
        .env_remove("ANTHROPIC_API_KEY")
        .env_remove("ANTHROPIC_AUTH_TOKEN")
        .env_remove("ANTHROPIC_BASE_URL")
        .env_remove("OPENAI_API_KEY")
        .env_remove("DEEPSEEK_API_KEY");

    if use_openrouter_preset {
        cmd.env("OPENROUTER_API_KEY", &api_key)
            .env_remove("OCR_LLM_URL")
            .env_remove("OCR_LLM_TOKEN")
            .env_remove("OCR_LLM_MODEL")
            .env_remove("OCR_LLM_PROTOCOL");
    } else {
        cmd.env("OCR_LLM_URL", route_api_base)
            .env("OCR_LLM_TOKEN", &api_key)
            .env("OCR_LLM_MODEL", &route.model)
            .env("OCR_LLM_PROTOCOL", route_protocol)
            .env_remove("OPENROUTER_API_KEY");
    }

    let stderr_file = fs::File::create(&stderr_path)?;
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file));

    // Put OCR in its own process group so timeouts or shutdown cleanly terminate child git/LLM helpers.
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }

    let extra_secrets = vec![api_key.clone()];
    let run_started = Instant::now();

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let reason = format!("failed spawning ocr: {e}");
            let diag_rel = persist_ocr_failure_diagnostic(
                ws,
                &rv,
                &vendor,
                &route,
                &ocr_effort,
                &git_target,
                diff_file_count,
                &diag_command_args,
                None,
                false,
                false,
                run_started.elapsed().as_millis() as u64,
                &OcrFailureKind::LocalOrInput,
                &reason,
                "",
                None,
                None,
                &extra_secrets,
            );
            let _ = fs::remove_dir_all(&run_dir);
            let conn = db::open_workspace_db(ws)?;
            return fallback_review_to_peer_with_diag(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                &reason,
                diag_rel.as_deref(),
                &extra_secrets,
                version,
            );
        }
    };

    let child_pid = child.id() as i32;
    let effort_mult = match ocr_effort.as_str() {
        "low" => 1u64,
        "high" => 3u64,
        _ => 2u64,
    };
    let wall_budget = wall_timeout_override.unwrap_or_else(|| {
        Duration::from_secs(ws.config.ocr.timeout_mins.max(1) * effort_mult * 60 + 120)
    });
    let hard_deadline = Instant::now() + wall_budget;
    let poll_sleep = if wall_timeout_override.is_some() {
        Duration::from_millis(50)
    } else {
        Duration::from_millis(500)
    };
    let kill_grace = if wall_timeout_override.is_some() {
        Duration::from_millis(200)
    } else {
        Duration::from_secs(2)
    };

    let mut timed_out = false;
    let mut cancelled_by_stop = false;
    let exit_code: i32 = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status.code().unwrap_or(1),
            Ok(None) => {
                if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
                    cancelled_by_stop = true;
                    proc_util::signal_process_group(child_pid, libc::SIGTERM);
                    thread::sleep(Duration::from_millis(250));
                    proc_util::signal_process_group(child_pid, libc::SIGKILL);
                    let _ = child.kill();
                    let _ = child.wait();
                    break 143;
                }
                if Instant::now() >= hard_deadline {
                    timed_out = true;
                    proc_util::signal_process_group(child_pid, libc::SIGTERM);
                    thread::sleep(kill_grace);
                    proc_util::signal_process_group(child_pid, libc::SIGKILL);
                    let _ = child.kill();
                    let _ = child.wait();
                    break 124;
                }
                thread::sleep(poll_sleep);
            }
            Err(_) => break 1,
        }
    };

    let duration_ms = run_started.elapsed().as_millis() as u64;
    let raw_stderr = fs::read_to_string(&stderr_path).unwrap_or_default();
    let (parsed_json, result_parse_error): (Option<OcrJsonOutput>, Option<String>) =
        match fs::read_to_string(&out_json_path) {
            Ok(s) if !s.trim().is_empty() => match serde_json::from_str::<OcrJsonOutput>(&s) {
                Ok(parsed) => (Some(parsed), None),
                Err(err) => (None, Some(format!("failed parsing result.json: {err}"))),
            },
            Ok(_) => (None, Some("result.json was empty".to_string())),
            Err(_) => (None, None),
        };

    // Always clean up temporary OCR_HOME scratch dir (bounded scrubbed diag is persisted separately on failure).
    let _ = fs::remove_dir_all(&run_dir);

    let conn = db::open_workspace_db(ws)?;

    // Check if review was manually submitted/cancelled/waived/rerouted while OCR was running
    let current = review::get_review(&conn, review_id)?;
    if matches!(
        current.status.as_str(),
        "approved" | "changes_requested" | "commented" | "waived" | "cancelled"
    ) || current.review_engine != "ocr"
    {
        return Ok(current);
    }

    let save_diag = |kind: &OcrFailureKind, primary_err: &str| -> Option<String> {
        persist_ocr_failure_diagnostic(
            ws,
            &current,
            &vendor,
            &route,
            &ocr_effort,
            &git_target,
            diff_file_count,
            &diag_command_args,
            Some(exit_code),
            timed_out,
            cancelled_by_stop,
            duration_ms,
            kind,
            primary_err,
            &raw_stderr,
            parsed_json.as_ref(),
            result_parse_error.as_deref(),
            &extra_secrets,
        )
    };

    if cancelled_by_stop {
        let reason = "OCR interrupted by server shutdown";
        let diag_rel = save_diag(&OcrFailureKind::LocalOrInput, reason);
        return fallback_review_to_peer_with_diag(
            ws,
            &conn,
            review_id,
            &vendor,
            OcrFailureKind::LocalOrInput,
            reason,
            diag_rel.as_deref(),
            &extra_secrets,
            version,
        );
    }

    if timed_out {
        let reason = format!(
            "OCR exceeded wall-clock timeout ({}m × {})",
            ws.config.ocr.timeout_mins, effort_mult
        );
        let diag_rel = save_diag(&OcrFailureKind::RateLimited, &reason);
        return fallback_review_to_peer_with_diag(
            ws,
            &conn,
            review_id,
            &vendor,
            OcrFailureKind::RateLimited,
            &reason,
            diag_rel.as_deref(),
            &extra_secrets,
            version,
        );
    }

    if exit_code != 0 {
        let (kind, reason) = classify_ocr_failure(&raw_stderr, parsed_json.as_ref());
        let full_reason = format!("ocr exited {exit_code}: {reason}");
        let diag_rel = save_diag(&kind, &full_reason);
        return fallback_review_to_peer_with_diag(
            ws,
            &conn,
            review_id,
            &vendor,
            kind,
            &full_reason,
            diag_rel.as_deref(),
            &extra_secrets,
            version,
        );
    }

    let Some(ref json_out) = parsed_json else {
        let (kind, reason) = classify_ocr_failure(&raw_stderr, None);
        let full_reason = match result_parse_error.as_deref() {
            Some(pe) => format!("ocr produced no valid JSON output ({pe}): {reason}"),
            None => format!("ocr produced no valid JSON output: {reason}"),
        };
        let diag_rel = save_diag(&kind, &full_reason);
        return fallback_review_to_peer_with_diag(
            ws,
            &conn,
            review_id,
            &vendor,
            kind,
            &full_reason,
            diag_rel.as_deref(),
            &extra_secrets,
            version,
        );
    };

    let validated = match parse_and_validate_ocr_output(json_out) {
        Ok(v) => v,
        Err(e) => {
            let (kind, reason) = classify_ocr_failure(&raw_stderr, Some(json_out));
            let err_str = e.to_string();
            // Do not pollute an explicit empty-coverage/exclusion error with a non-fatal analysis warning!
            let full_reason = if err_str.contains("refusing to auto-approve empty coverage")
                || reason.to_ascii_lowercase().contains("only warning:")
                || err_str
                    .to_ascii_lowercase()
                    .contains(&reason.to_ascii_lowercase())
            {
                err_str
            } else {
                format!("{err_str} ({reason})")
            };
            let diag_rel = save_diag(&kind, &full_reason);
            return fallback_review_to_peer_with_diag(
                ws,
                &conn,
                review_id,
                &vendor,
                kind,
                &full_reason,
                diag_rel.as_deref(),
                &extra_secrets,
                version,
            );
        }
    };

    // Success! Clear vendor cooldown, persist detailed Markdown report artifact, and submit verdict.
    clear_vendor_cooldown(&conn, &vendor);
    let report_md = format_ocr_markdown_report(
        &current,
        &route.model,
        route.reasoning_effort.as_deref(),
        &ocr_effort,
        &validated,
    );
    let art_name = format!("ocr-review-{}-r{}.md", current.id, current.round);
    let art_desc = format!(
        "OpenCodeReview report for review #{} R{} ({}, B={} I={} N={})",
        current.id,
        current.round,
        short_model_label(&route.model),
        validated.blockers.len(),
        validated.important.len(),
        validated.nits.len()
    );
    let report_rel = artifact::put_artifact(
        ws,
        &conn,
        &art_name,
        None,
        Some(&report_md),
        "review",
        current.item_id,
        Some(&current.reviewer_peer),
        &art_desc,
    )
    .ok()
    .map(|(rec, _)| rec.rel_path);

    let summary_text = build_ocr_summary(&route.model, &validated);
    let finished_at = now_iso();
    conn.execute(
        "UPDATE reviews SET
            ocr_status = 'completed',
            ocr_error = NULL,
            ocr_worker_pid = NULL,
            ocr_finished_at = ?1,
            ocr_tokens = ?2,
            updated_at = ?1
         WHERE id = ?3",
        params![finished_at, validated.summary.total_tokens, review_id],
    )?;

    let submitted = review::submit_review(
        ws,
        &conn,
        SubmitReviewInput {
            id: review_id,
            actor: &current.reviewer_peer,
            verdict: &validated.verdict,
            actual_tier: Some(&current.requested_tier),
            blockers_count: validated.blockers.len() as i64,
            important_count: validated.important.len() as i64,
            nits_count: validated.nits.len() as i64,
            summary: &summary_text,
            report_path: report_rel.as_deref(),
            send_mail: true,
        },
    )?;

    append_swarm_log(
        ws,
        "INFO",
        "ocr",
        &format!(
            "Completed OCR review #{} -> {} (B={} I={} N={}, model={}, tokens={})",
            submitted.id,
            submitted.status,
            submitted.blockers_count,
            submitted.important_count,
            submitted.nits_count,
            route.model,
            validated.summary.total_tokens
        ),
    );
    if let Some(v) = version {
        v.fetch_add(1, Ordering::Relaxed);
    }
    Ok(submitted)
}

/// Fall back an OCR review cleanly to the normal peer coordinator flow (with optional per-vendor cooldown).
pub fn fallback_review_to_peer(
    ws: &Workspace,
    conn: &Connection,
    review_id: i64,
    vendor: &str,
    failure_kind: OcrFailureKind,
    raw_reason: &str,
    version: Option<&AtomicU64>,
) -> Result<ReviewRecord> {
    fallback_review_to_peer_with_diag(
        ws,
        conn,
        review_id,
        vendor,
        failure_kind,
        raw_reason,
        None,
        &[],
        version,
    )
}

#[allow(clippy::too_many_arguments)]
fn fallback_review_to_peer_with_diag(
    ws: &Workspace,
    conn: &Connection,
    review_id: i64,
    vendor: &str,
    failure_kind: OcrFailureKind,
    raw_reason: &str,
    diag_rel_path: Option<&str>,
    extra_secrets: &[String],
    version: Option<&AtomicU64>,
) -> Result<ReviewRecord> {
    let reason = scrub_ocr_diagnostic_text(ws, raw_reason, extra_secrets);
    let short_primary = truncate_line(&reason, 240);
    let stored_note = match diag_rel_path {
        Some(p) => truncate_line(&format!("{short_primary} (diag: {p})"), 360),
        None => short_primary.clone(),
    };

    match failure_kind {
        OcrFailureKind::BillingOrAuth => {
            if !vendor.is_empty() {
                set_vendor_cooldown(
                    conn,
                    vendor,
                    ws.config.ocr.billing_cooldown_secs,
                    &short_primary,
                );
            }
        }
        OcrFailureKind::RateLimited => {
            if !vendor.is_empty() {
                set_vendor_cooldown(
                    conn,
                    vendor,
                    ws.config.ocr.transient_cooldown_secs,
                    &short_primary,
                );
            }
        }
        OcrFailureKind::LocalOrInput => {}
    }

    let now = now_iso();
    let changed = conn.execute(
        "UPDATE reviews SET
            status = 'pending',
            review_engine = 'peer',
            ocr_status = 'fallback',
            ocr_error = ?1,
            ocr_worker_pid = NULL,
            ocr_finished_at = ?2,
            updated_at = ?2
         WHERE id = ?3 AND status IN ('pending', 'in_progress') AND review_engine = 'ocr'",
        params![stored_note, now, review_id],
    )?;

    let rv = review::get_review(conn, review_id)?;
    if changed == 0 {
        return Ok(rv);
    }
    let _ = log_event(
        conn,
        "review.ocr_fallback",
        &rv.reviewer_peer,
        &format!(
            "OCR review #{} fell back to peer '{}' ({}): {}",
            rv.id, rv.reviewer_peer, vendor, stored_note
        ),
        Some(&serde_json::json!({
            "review_id": rv.id,
            "vendor": vendor,
            "reviewer": rv.reviewer_peer,
            "reason": short_primary,
            "diag_path": diag_rel_path,
        })),
    );
    append_swarm_log(
        ws,
        "WARN",
        "ocr",
        &format!(
            "OCR review #{} fell back to peer '{}' (vendor={}): {}",
            rv.id, rv.reviewer_peer, vendor, stored_note
        ),
    );

    if rv.status == "pending" {
        let _ = review::dispatch_review_mail(ws, conn, &rv, Some(&stored_note));
    }

    if let Some(v) = version {
        v.fetch_add(1, Ordering::Relaxed);
    }
    Ok(rv)
}

pub fn fallback_all_queued_to_peer(
    ws: &Workspace,
    conn: &Connection,
    reason: &str,
) -> Result<usize> {
    let mut stmt = conn.prepare(
        "SELECT id, reviewer_peer FROM reviews
         WHERE review_engine = 'ocr' AND ocr_status = 'queued' AND status IN ('pending', 'in_progress')
         ORDER BY id ASC",
    )?;
    let queued: Vec<(i64, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .filter_map(|r| r.ok())
        .collect();
    let mut count = 0;
    for (id, reviewer) in queued {
        let vendor = ws
            .config
            .peers
            .get(&reviewer)
            .map(|p| p.vendor.as_str())
            .unwrap_or("");
        if fallback_review_to_peer(
            ws,
            conn,
            id,
            vendor,
            OcrFailureKind::LocalOrInput,
            reason,
            None,
        )
        .is_ok()
        {
            count += 1;
        }
    }
    Ok(count)
}

/// Reclaim any OCR reviews stuck in `running` whose worker PID is no longer alive (e.g., server restart).
pub fn reclaim_orphaned_ocr_runs(
    ws: &Workspace,
    conn: &Connection,
    version: Option<&AtomicU64>,
) -> Result<usize> {
    let mut stmt = conn.prepare(
        "SELECT id, reviewer_peer, ocr_worker_pid FROM reviews
         WHERE review_engine = 'ocr' AND ocr_status = 'running' AND status IN ('pending', 'in_progress')",
    )?;
    let running: Vec<(i64, String, Option<i64>)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .filter_map(|r| r.ok())
        .collect();

    let mut reclaimed = 0;
    for (id, reviewer, pid_opt) in running {
        let alive = pid_opt.is_some_and(|p| p > 0 && proc_util::is_process_alive(p, 0));
        if !alive {
            let vendor = ws
                .config
                .peers
                .get(&reviewer)
                .map(|p| p.vendor.as_str())
                .unwrap_or("");
            if fallback_review_to_peer(
                ws,
                conn,
                id,
                vendor,
                OcrFailureKind::LocalOrInput,
                "OCR worker exited unexpectedly (recovered via peer fallback)",
                version,
            )
            .is_ok()
            {
                reclaimed += 1;
            }
        }
    }
    Ok(reclaimed)
}

fn claim_next_queued_ocr_review(conn: &mut Connection) -> Result<Option<i64>> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let next_id: Option<i64> = tx
        .query_row(
            "SELECT id FROM reviews
             WHERE review_engine = 'ocr' AND ocr_status = 'queued' AND status IN ('pending', 'in_progress')
             ORDER BY id ASC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let Some(id) = next_id else {
        return Ok(None);
    };
    let pid = std::process::id() as i64;
    let now = now_iso();
    let changed = tx.execute(
        "UPDATE reviews SET status = 'in_progress', ocr_status = 'running', ocr_worker_pid = ?1, ocr_started_at = ?2, updated_at = ?2
         WHERE id = ?3 AND ocr_status = 'queued'",
        params![pid, now, id],
    )?;
    tx.commit()?;
    Ok((changed > 0).then_some(id))
}

/// Spawn the background OpenCodeReview worker loop inside `peerswarm serve`.
/// Always runs when `[ocr]` has configured models so live UI toggling works without server restart.
pub fn spawn_ocr_worker_thread(
    ws: Workspace,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) {
    if !ws.config.ocr.is_configured() {
        return;
    }
    let max_concurrent = ws.config.ocr.max_concurrent.max(1);
    let in_flight = Arc::new(AtomicUsize::new(0));

    thread::spawn(move || {
        // Recover any interrupted OCR runs from a prior server process on startup.
        if let Ok(conn) = db::open_workspace_db(&ws) {
            record_worker_heartbeat(&conn);
            let _ = reclaim_orphaned_ocr_runs(&ws, &conn, Some(&version));
        }

        while !stop.load(Ordering::Relaxed) {
            if let Ok(mut conn) = db::open_workspace_db(&ws) {
                record_worker_heartbeat(&conn);

                if !is_ocr_enabled(&ws, &conn) {
                    let _ = fallback_all_queued_to_peer(
                        &ws,
                        &conn,
                        "OpenCodeReview is toggled off",
                    );
                } else {
                    while in_flight.load(Ordering::Relaxed) < max_concurrent {
                        let Ok(Some(review_id)) = claim_next_queued_ocr_review(&mut conn) else {
                            break;
                        };
                        let ws_c = ws.clone();
                        let stop_c = Arc::clone(&stop);
                        let ver_c = Arc::clone(&version);
                        let inflight_c = Arc::clone(&in_flight);
                        inflight_c.fetch_add(1, Ordering::Relaxed);
                        thread::spawn(move || {
                            let res = execute_ocr_review(
                                &ws_c,
                                review_id,
                                Some(&stop_c),
                                Some(&ver_c),
                            );
                            if let Err(err) = res {
                                append_swarm_log(
                                    &ws_c,
                                    "ERROR",
                                    "ocr",
                                    &format!("OCR worker error on review #{review_id}: {err}"),
                                );
                            }
                            inflight_c.fetch_sub(1, Ordering::Relaxed);
                        });
                    }
                }
            }

            for _ in 0..20 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                thread::sleep(Duration::from_millis(250));
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_ocr_failure_billing_rate_and_local() {
        let (k1, _) = classify_ocr_failure("HTTP 402 Payment Required: insufficient credits", None);
        assert_eq!(k1, OcrFailureKind::BillingOrAuth);

        let (k2, _) = classify_ocr_failure("Error: 401 Unauthorized invalid_api_key", None);
        assert_eq!(k2, OcrFailureKind::BillingOrAuth);

        let (k3, _) = classify_ocr_failure("HTTP 429 Too Many Requests: rate limit exceeded", None);
        assert_eq!(k3, OcrFailureKind::RateLimited);

        let (k4, _) = classify_ocr_failure("fatal: bad revision 'nope'", None);
        assert_eq!(k4, OcrFailureKind::LocalOrInput);

        // Noisy analysis warning must not hide the real HTTP/provider error line
        let (k5, msg5) = classify_ocr_failure(
            "[ocr] warning: analysis execution failed; see the Analysis diagnostics in the result\nError: HTTP 503 UNAVAILABLE high demand",
            None,
        );
        assert_eq!(k5, OcrFailureKind::RateLimited);
        assert!(msg5.contains("503"), "expected 503 error, got: {msg5}");
    }

    #[test]
    fn test_parse_and_validate_ocr_output_mapping_and_coverage_guards() {
        let clean = OcrJsonOutput {
            status: "success".into(),
            message: "No comments generated.".into(),
            summary: Some(OcrJsonSummary {
                files_reviewed: 3,
                total_tokens: 12000,
                ..Default::default()
            }),
            comments: vec![OcrJsonComment {
                path: "src/foo.rs".into(),
                content: "Consider naming this helper.".into(),
                start_line: 12,
                end_line: 14,
                category: "style".into(),
                severity: "medium".into(),
                ..Default::default()
            }],
            manifest: Some(OcrManifest {
                terminal_state: "complete".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let parsed = parse_and_validate_ocr_output(&clean).unwrap();
        assert_eq!(parsed.verdict, "approved");
        assert_eq!(parsed.blockers.len(), 0);
        assert_eq!(parsed.important.len(), 0);
        assert_eq!(parsed.nits.len(), 1);

        let findings = OcrJsonOutput {
            status: "complete".into(),
            comments: vec![
                OcrJsonComment {
                    path: "src/a.rs".into(),
                    content: "Use-after-free in unsafe block".into(),
                    start_line: 40,
                    end_line: 44,
                    category: "security".into(),
                    severity: "critical".into(),
                    ..Default::default()
                },
                OcrJsonComment {
                    path: "src/b.rs".into(),
                    content: "Race condition on shared mutex".into(),
                    start_line: 88,
                    end_line: 92,
                    category: "bug".into(),
                    severity: "high".into(),
                    ..Default::default()
                },
                OcrJsonComment {
                    path: "src/c.rs".into(),
                    content: "Missing error check on empty input".into(),
                    start_line: 15,
                    end_line: 16,
                    category: "bug".into(),
                    severity: "medium".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let parsed2 = parse_and_validate_ocr_output(&findings).unwrap();
        assert_eq!(parsed2.verdict, "changes_requested");
        assert_eq!(parsed2.blockers.len(), 1);
        assert_eq!(parsed2.important.len(), 2);
        assert_eq!(parsed2.nits.len(), 0);

        // Partial manifest with provider failure must be rejected (never silently approved!)
        let partial_fail = OcrJsonOutput {
            status: "partial".into(),
            comments: vec![],
            manifest: Some(OcrManifest {
                terminal_state: "partial".into(),
                coverage: OcrManifestCoverage {
                    failed: vec![OcrManifestFailedItem {
                        classification: "provider".into(),
                        summary: "HTTP 402".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(parse_and_validate_ocr_output(&partial_fail).is_err());

        // Zero files reviewed with zero findings must also be rejected (never rubber-stamp empty coverage)
        let empty_cov = OcrJsonOutput {
            status: "complete".into(),
            summary: Some(OcrJsonSummary {
                files_reviewed: 0,
                ..Default::default()
            }),
            comments: vec![],
            ..Default::default()
        };
        assert!(parse_and_validate_ocr_output(&empty_cov).is_err());
    }

    #[test]
    fn test_item103_null_comments_deserialization_and_primary_error_never_masked_by_warning() {
        // Real `ocr` v1.14.5 failure JSON emits `"comments": null`, `"reason"` on manifest.coverage.failed,
        // and `retry_report`, alongside `[ocr] warning: analysis execution failed...` on stderr line 1!
        let raw_json = r#"{
            "schema_version": "ocr.review-with-analysis/v2",
            "review_status": "failed",
            "status": "failed",
            "message": "Review failed: 0 finding(s); 1 of 1 selected item(s) failed.",
            "analysis": "",
            "analysis_meta": {
                "execution_status": "failed",
                "errors": ["analysis failed; inspect the local session for diagnostics"]
            },
            "summary": { "files_reviewed": 1, "comments": 0, "total_tokens": 0 },
            "comments": null,
            "warnings": null,
            "manifest": {
                "terminal_state": "failed",
                "coverage": {
                    "selected": [{"path": "src/foo.rs"}],
                    "completed": [],
                    "failed": [{
                        "path": "src/foo.rs",
                        "classification": "provider",
                        "reason": "upstream request timeout after 300s"
                    }],
                    "excluded": []
                }
            },
            "retry_report": {
                "total_requests": 1,
                "failed_requests": 1,
                "total_retries": 3,
                "requests": [{
                    "model": "google/gemini-4-neon",
                    "file_path": "src/foo.rs",
                    "task_type": "main_task",
                    "outcome": "failed",
                    "attempts": [{"attempt": 1, "outcome": "error", "error_class": "timeout", "failure_phase": "transport"}]
                }]
            }
        }"#;
        let parsed: OcrJsonOutput =
            serde_json::from_str(raw_json).expect("must deserialize JSON with comments: null");
        assert!(parsed.comments.is_empty());

        let stderr_with_warning_first = "\
[ocr] warning: analysis execution failed; see the Analysis diagnostics in the result
[ocr] Results written to /tmp/out.json
{
  \"status\": \"failed\",
  \"comments\": null
}
[ocr] Review session: abc-123 (--analysis requires a fresh run)
Error: review failed: all 1 file review(s) failed — upstream timeout";

        let (kind, primary) = classify_ocr_failure(stderr_with_warning_first, Some(&parsed));
        assert_eq!(kind, OcrFailureKind::RateLimited);
        assert!(
            !primary.contains("analysis execution failed"),
            "non-fatal analysis warning must NEVER hide primary error: {primary}"
        );
        assert!(
            primary.contains("upstream") || primary.contains("timeout"),
            "primary error must surface real failure reason: {primary}"
        );

        // Exit 1 with ONLY a warning on stderr and NO result.json error -> must NOT claim the warning was the crash
        let (k_warn_only, msg_warn_only) = classify_ocr_failure(
            "[ocr] warning: analysis execution failed; see the Analysis diagnostics in the result\n",
            None,
        );
        assert_eq!(k_warn_only, OcrFailureKind::LocalOrInput);
        assert!(
            msg_warn_only.contains("no primary error reported"),
            "expected explicit missing-primary-error note, got: {msg_warn_only}"
        );

        // Skipped test-only diff (#289): `default_path` exclusion must fail closed with clear reason & LocalOrInput!
        let skipped_json = r#"{
            "status": "skipped",
            "review_status": "skipped",
            "message": "Review skipped: no items were selected.",
            "summary": { "files_reviewed": 0, "comments": 0 },
            "comments": [],
            "manifest": {
                "terminal_state": "skipped",
                "coverage": {
                    "selected": [],
                    "completed": [],
                    "failed": [],
                    "excluded": [{ "path": "scripts/tests/test_cpu_gate.py", "exclude_reason": "default_path" }]
                }
            }
        }"#;
        let parsed_skip: OcrJsonOutput = serde_json::from_str(skipped_json).unwrap();
        let err_skip = parse_and_validate_ocr_output(&parsed_skip).unwrap_err().to_string();
        assert!(
            err_skip.contains("default_path")
                && err_skip.contains("scripts/tests/test_cpu_gate.py")
                && err_skip.contains("refusing to auto-approve empty coverage"),
            "unexpected skipped error: {err_skip}"
        );
        let (k_skip, _) = classify_ocr_failure(
            "[ocr] warning: analysis execution failed; see the Analysis diagnostics in the result\n",
            Some(&parsed_skip),
        );
        assert_eq!(k_skip, OcrFailureKind::LocalOrInput);
    }

    #[test]
    fn test_item103_background_context_8000_char_cap_and_priority_preservation() {
        let header = "# PeerSwarm Code Review Context (Review #283 R7)\n\n- Branch: `work/agy/demo`\n- Commit Range: `8bfcf06..91bae1d`\n";
        let instr = SEVERITY_CALIBRATION_INSTRUCTIONS;
        let prior = "- R1 (review #267 by `claude` -> `changes_requested`, B=0 I=6 N=11): fix I1-I6\n";
        let work_item = "## Linked Work Item #36: Worker compat (feature | p1)\n\nVerify protocol version.";

        // 1. Exact production cap (7,500 chars) AND exact ocr hard ceiling (8,000 chars) -> ZERO truncation!
        let base_without_summary = format!("{header}\n## Author Review Scope\n\n\n{instr}");
        for &cap in &[MAX_OCR_BACKGROUND_CHARS, 8_000usize] {
            let exact_pad = cap - base_without_summary.chars().count();
            let exact_summary = "a".repeat(exact_pad);
            let out_exact = assemble_background_context_bounded(
                header,
                Some(&exact_summary),
                None,
                None,
                None,
                None,
                instr,
                cap,
            );
            assert_eq!(out_exact.chars().count(), cap);
            assert!(!out_exact.contains("truncated"));
            assert!(out_exact.contains("8bfcf06..91bae1d"));
            assert!(out_exact.contains("## Severity Calibration"));

            // 2. cap + 1 Unicode chars (7,501 and 8,001) -> truncated cleanly to <= cap with explicit marker!
            let over_by_one = "b".repeat(exact_pad + 1);
            let out_over = assemble_background_context_bounded(
                header,
                Some(&over_by_one),
                None,
                None,
                None,
                None,
                instr,
                cap,
            );
            assert!(
                out_over.chars().count() <= cap,
                "{} input exceeded cap {cap}: {}",
                cap + 1,
                out_over.chars().count()
            );
            assert!(out_over.contains("truncated"));
            assert!(out_over.contains("8bfcf06..91bae1d"));
            assert!(out_over.contains("## Severity Calibration"));
        }

        // 3. Multi-byte UTF-8 (CJK + emoji + em-dashes, byte length >> 8,000, char count checked safely!)
        let multibyte_artifact = "中文测试—🚀".repeat(2500); // 15,000 chars, ~45,000 bytes!
        let out_utf8 = assemble_background_context_bounded(
            header,
            Some("Short summary"),
            Some(prior),
            Some(work_item),
            Some("data/2026/12/01/utf8.log"),
            Some(&multibyte_artifact),
            instr,
            MAX_OCR_BACKGROUND_CHARS,
        );
        assert!(out_utf8.chars().count() <= MAX_OCR_BACKGROUND_CHARS);
        assert!(out_utf8.len() > MAX_OCR_BACKGROUND_CHARS, "byte length should exceed 8,000 while char count stays <= 8,000");
        assert!(out_utf8.contains("8bfcf06..91bae1d"));
        assert!(out_utf8.contains("Short summary"));
        assert!(out_utf8.contains("review #267"));
        assert!(out_utf8.contains("## Severity Calibration"));
        assert!(out_utf8.contains("truncated") && out_utf8.contains("utf8.log"));

        // 4. Very long summary (> 8,000 chars) -> header + commit range + instructions preserved, summary truncated!
        let huge_summary = "S".repeat(12_000);
        let out_huge_sum = assemble_background_context_bounded(
            header,
            Some(&huge_summary),
            Some(prior),
            Some(work_item),
            Some("data/log.txt"),
            Some("artifact body"),
            instr,
            MAX_OCR_BACKGROUND_CHARS,
        );
        assert!(out_huge_sum.chars().count() <= MAX_OCR_BACKGROUND_CHARS);
        assert!(out_huge_sum.contains("8bfcf06..91bae1d"));
        assert!(out_huge_sum.contains("## Severity Calibration"));
        assert!(out_huge_sum.contains("truncated") && out_huge_sum.contains("summary"));

        // 5. Large 50 KB log file as attached artifact -> commit range, instructions, summary, prior rounds,
        //    and work item ALL preserved in full while artifact is truncated FIRST with explicit cut count!
        let log_50kb = (0..1000)
            .map(|i| format!("test case_{i:04} ... ok (0.01s) [gate log line payload padding]\n"))
            .collect::<String>();
        assert!(log_50kb.len() >= 50_000);
        let out_50kb = assemble_background_context_bounded(
            header,
            Some("Verify all 6 IMPORTANT fixes from R1."),
            Some(prior),
            Some(work_item),
            Some("data/2026/12/01/full-gate.log"),
            Some(&log_50kb),
            instr,
            MAX_OCR_BACKGROUND_CHARS,
        );
        assert!(out_50kb.chars().count() <= MAX_OCR_BACKGROUND_CHARS);
        assert!(out_50kb.contains("8bfcf06..91bae1d"));
        assert!(out_50kb.contains("Verify all 6 IMPORTANT fixes from R1."));
        assert!(out_50kb.contains("review #267"));
        assert!(out_50kb.contains("Linked Work Item #36"));
        assert!(out_50kb.contains("## Severity Calibration"));
        assert!(
            out_50kb.contains("truncated") && out_50kb.contains("full-gate.log"),
            "artifact must be truncated with explicit marker"
        );
    }

    #[test]
    fn test_vendor_cooldown_isolation_and_toggle() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("peerswarm.db");
        let conn = db::open_db(&db_path).unwrap();

        set_vendor_cooldown(&conn, "google", 1800, "HTTP 402 credits exhausted");
        assert!(vendor_cooldown_remaining(&conn, "google").is_some());
        assert!(vendor_cooldown_remaining(&conn, "anthropic").is_none());
        assert!(vendor_cooldown_remaining(&conn, "openai").is_none());

        clear_vendor_cooldown(&conn, "google");
        assert!(vendor_cooldown_remaining(&conn, "google").is_none());
    }
}
