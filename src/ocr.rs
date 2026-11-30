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
use std::collections::{HashMap, HashSet};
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
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub suggestion_code: String,
    #[serde(default)]
    pub existing_code: String,
    #[serde(default)]
    pub start_line: i64,
    #[serde(default)]
    pub end_line: i64,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub severity: String,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrJsonSummary {
    #[serde(default)]
    pub files_reviewed: i64,
    #[serde(default)]
    pub comments: i64,
    #[serde(default)]
    pub total_tokens: i64,
    #[serde(default)]
    pub input_tokens: i64,
    #[serde(default)]
    pub output_tokens: i64,
    #[serde(default)]
    pub cache_read_tokens: i64,
    #[serde(default)]
    pub elapsed: String,
    #[serde(default)]
    pub budget_exceeded: bool,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrJsonWarning {
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub file: String,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrManifestFailedItem {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub classification: String,
    #[serde(default, alias = "summary")]
    pub reason: String,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrManifestCoverage {
    #[serde(default)]
    pub failed: Vec<OcrManifestFailedItem>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrManifest {
    #[serde(default)]
    pub terminal_state: String,
    #[serde(default)]
    pub failure_class: String,
    #[serde(default)]
    pub coverage: OcrManifestCoverage,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct OcrJsonOutput {
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub analysis: Option<String>,
    #[serde(default)]
    pub summary: Option<OcrJsonSummary>,
    #[serde(default)]
    pub comments: Vec<OcrJsonComment>,
    #[serde(default)]
    pub warnings: Vec<OcrJsonWarning>,
    #[serde(default)]
    pub manifest: Option<OcrManifest>,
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
    /// Prior completed review ID that this run is delta-narrowed against (R2+ follow-on review).
    pub delta_from_review_id: Option<i64>,
    /// Delta strategy applied: `"ancestor"` (`prev_sha..head_sha`) or `"rebase-exclude"` (rebased branch excluding byte-identical files).
    pub delta_mode: Option<String>,
    /// Additional exact relative paths excluded because they are byte-for-byte identical to the prior completed review.
    pub extra_excludes: Vec<String>,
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

fn contains_http_status(lower: &str, code: &str) -> bool {
    let bytes = lower.as_bytes();
    let needle = code.as_bytes();
    if needle.is_empty() || bytes.len() < needle.len() {
        return false;
    }
    let mut start = 0;
    while let Some(pos) = lower[start..].find(code) {
        let abs = start + pos;
        let end = abs + needle.len();
        let prev_is_digit = abs > 0 && bytes[abs - 1].is_ascii_digit();
        let next_is_digit = end < bytes.len() && bytes[end].is_ascii_digit();
        if !prev_is_digit && !next_is_digit {
            return true;
        }
        start = abs + 1;
    }
    false
}

fn is_echoed_json_metric_line(trimmed: &str) -> bool {
    let t = trimmed.trim();
    if matches!(t, "{" | "}" | "}," | "[" | "]" | "],") {
        return true;
    }
    let lower = t.to_ascii_lowercase();
    let json_noise_prefixes = [
        "\"cache_read_tokens\":",
        "\"cache_write_tokens\":",
        "\"input_tokens\":",
        "\"output_tokens\":",
        "\"total_tokens\":",
        "\"elapsed\":",
        "\"elapsed_ms\":",
        "\"provider\":",
        "\"model\":",
        "\"session_id\":",
        "\"files_reviewed\":",
        "\"comments\":",
        "\"status\":",
        "\"total\":",
        "\"failure\":",
        "\"failure_by_tool\":",
        "\"failure_details\":",
        "\"by_tool\":",
        "\"llm\":",
        "\"summary\":",
        "\"tool_calls\":",
    ];
    json_noise_prefixes.iter().any(|p| lower.starts_with(p))
}

fn strip_json_metric_lines(raw: &str) -> String {
    raw.lines()
        .filter(|l| !is_echoed_json_metric_line(l))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Classify failure output to determine whether this vendor should enter billing/rate-limit cooldown.
pub fn classify_ocr_failure(stderr: &str, json_opt: Option<&OcrJsonOutput>) -> (OcrFailureKind, String) {
    let mut combined = String::new();
    let mut manifest_reason: Option<String> = None;
    if let Some(j) = json_opt {
        if let Some(m) = &j.manifest {
            for f in &m.coverage.failed {
                let r = f.reason.trim();
                if !r.is_empty() && manifest_reason.is_none() {
                    manifest_reason = Some(if f.path.trim().is_empty() {
                        r.to_string()
                    } else {
                        format!("{}: {}", f.path.trim(), r)
                    });
                }
                if !f.classification.trim().is_empty() {
                    combined.push_str("classification=");
                    combined.push_str(f.classification.trim());
                    combined.push(' ');
                }
                combined.push_str(r);
                combined.push('\n');
            }
            if !m.failure_class.is_empty() {
                combined.push_str("failure_class=");
                combined.push_str(&m.failure_class);
                combined.push('\n');
            }
        }
        if !j.message.is_empty() {
            combined.push_str(&j.message);
            combined.push('\n');
        }
        for w in &j.warnings {
            combined.push_str(&w.kind);
            combined.push(' ');
            combined.push_str(&w.message);
            combined.push('\n');
        }
    }
    let clean_stderr = strip_json_metric_lines(stderr);
    combined.push_str(&clean_stderr);
    let lower = combined.to_ascii_lowercase();

    let billing_text_markers = [
        "payment required",
        "insufficient credits",
        "insufficient_quota",
        "credit balance",
        "out of credits",
        "billing",
        "quota exceeded",
        "key limit exceeded",
        "spending limit",
        "unauthorized",
        "invalid api key",
        "invalid_api_key",
        "authentication failed",
        "user not found",
        "no auth credentials",
        "byok",
    ];
    let is_billing = contains_http_status(&lower, "402")
        || contains_http_status(&lower, "401")
        || billing_text_markers.iter().any(|m| lower.contains(m));
    if is_billing {
        let short = extract_short_error(&combined, "API credits/auth rejected");
        return (OcrFailureKind::BillingOrAuth, short);
    }

    let rate_text_markers = [
        "too many requests",
        "rate limit",
        "rate_limit",
        "overloaded",
        "at capacity",
        "high demand",
        "service unavailable",
        "provider returned error",
        "provider error",
        "classification=provider",
        "failure_class=provider",
        "upstream error",
        "upstream timeout",
        "timeout",
        "deadline exceeded",
    ];
    let is_rate = contains_http_status(&lower, "429")
        || contains_http_status(&lower, "502")
        || contains_http_status(&lower, "503")
        || contains_http_status(&lower, "504")
        || rate_text_markers.iter().any(|m| lower.contains(m));
    if is_rate {
        let short = manifest_reason
            .map(|r| truncate_line(&r, 200))
            .unwrap_or_else(|| extract_short_error(&combined, "provider rate-limited or unavailable"));
        return (OcrFailureKind::RateLimited, short);
    }

    let short = manifest_reason
        .map(|r| truncate_line(&r, 200))
        .unwrap_or_else(|| extract_short_error(&combined, "OCR execution failed"));
    (OcrFailureKind::LocalOrInput, short)
}

fn extract_short_error(raw: &str, fallback: &str) -> String {
    let is_noisy = |trimmed: &str, lower: &str| {
        is_echoed_json_metric_line(trimmed)
            || lower.contains("analysis execution failed; see the analysis diagnostics")
    };
    // Pass 1: prioritize concrete HTTP / provider / Error lines (skipping echoed JSON metrics & wrapper warnings)
    for line in raw.lines() {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        let lower = t.to_ascii_lowercase();
        if is_noisy(t, &lower) {
            continue;
        }
        if contains_http_status(&lower, "400")
            || contains_http_status(&lower, "401")
            || contains_http_status(&lower, "402")
            || contains_http_status(&lower, "429")
            || contains_http_status(&lower, "500")
            || contains_http_status(&lower, "502")
            || contains_http_status(&lower, "503")
            || contains_http_status(&lower, "504")
            || lower.contains("credit")
            || lower.contains("quota")
            || lower.contains("service_tier")
            || lower.contains("unavailable")
            || lower.contains("high demand")
            || lower.contains("exceeding the hard limit")
            || lower.contains("context compression")
            || lower.starts_with("error:")
            || lower.contains("timeout")
        {
            return truncate_line(t, 200);
        }
    }
    // Pass 2: any non-noisy line mentioning error/failed
    for line in raw.lines() {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        let lower = t.to_ascii_lowercase();
        if is_noisy(t, &lower) {
            continue;
        }
        if lower.contains("error") || lower.contains("failed") {
            return truncate_line(t, 200);
        }
    }
    raw.lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !is_noisy(l, &l.to_ascii_lowercase()))
        .or_else(|| raw.lines().map(str::trim).find(|l| !l.is_empty()))
        .map(|l| truncate_line(l, 200))
        .unwrap_or_else(|| fallback.to_string())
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
pub fn parse_and_validate_ocr_output(out: &OcrJsonOutput) -> Result<ParsedOcrVerdict> {
    let status_lower = out.status.trim().to_ascii_lowercase();
    if matches!(
        status_lower.as_str(),
        "failed" | "completed_with_errors" | "empty" | "error"
    ) {
        bail!(
            "OCR reported terminal status '{}' ({})",
            out.status,
            if out.message.is_empty() {
                "incomplete coverage"
            } else {
                &out.message
            }
        );
    }
    if out.summary.as_ref().is_some_and(|s| s.files_reviewed == 0) && out.comments.is_empty() {
        bail!("OCR skipped all changed files (default test/generated path filters)");
    }
    if let Some(m) = &out.manifest {
        let ts = m.terminal_state.trim().to_ascii_lowercase();
        if ts == "failed" {
            bail!(
                "OCR manifest terminal_state=failed (failure_class={})",
                m.failure_class
            );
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
                first.reason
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

fn short_sha(sha: &str) -> &str {
    if sha.len() > 10 { &sha[..10] } else { sha }
}

pub fn format_ocr_markdown_report(
    rv: &ReviewRecord,
    model: &str,
    reasoning_effort: Option<&str>,
    ocr_effort: &str,
    target: Option<&GitReviewTarget>,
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
    if let Some(t) = target {
        let range_desc = match (t.delta_mode.as_deref(), t.delta_from_review_id) {
            (Some("ancestor"), Some(prev_id)) => format!(
                "delta `{}..{}` (commits since Review #{prev_id})",
                short_sha(t.base_ref.as_deref().unwrap_or("?")),
                short_sha(&t.head_ref)
            ),
            (Some("rebase-exclude"), Some(prev_id)) => format!(
                "rebase-delta `{}..{}` (skipped {} byte-identical file(s) from Review #{prev_id})",
                short_sha(t.base_ref.as_deref().unwrap_or("?")),
                short_sha(&t.head_ref),
                t.extra_excludes.len()
            ),
            _ => {
                if let Some(c) = &t.single_commit {
                    format!("commit `{}`", short_sha(c))
                } else {
                    format!(
                        "full `{}..{}`",
                        short_sha(t.base_ref.as_deref().unwrap_or("?")),
                        short_sha(&t.head_ref)
                    )
                }
            }
        };
        md.push_str(&format!("- **Diff Scope:** {range_desc}\n"));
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

fn git_is_ancestor(repo: &Path, ancestor: &str, descendant: &str) -> bool {
    Command::new("git")
        .args([
            "-C",
            &repo.to_string_lossy(),
            "merge-base",
            "--is-ancestor",
            ancestor,
            descendant,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn git_merge_base(repo: &Path, a: &str, b: &str) -> Option<String> {
    let out = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "merge-base", a, b])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let mb = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!mb.is_empty()).then_some(mb)
}

fn git_diff_files(repo: &Path, from: &str, to: &str) -> Vec<String> {
    let Ok(out) = Command::new("git")
        .args([
            "-C",
            &repo.to_string_lossy(),
            "diff",
            "--name-only",
            "-z",
            &format!("{from}..{to}"),
        ])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    out.stdout
        .split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).to_string())
        .collect()
}

/// Read blob object IDs for a bounded list of paths at `rev` using a single `git ls-tree -r -z` call.
fn git_ls_tree_blobs(repo: &Path, rev: &str, paths: &[String]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    if paths.is_empty() {
        return map;
    }
    let mut cmd = Command::new("git");
    cmd.args(["-C", &repo.to_string_lossy(), "ls-tree", "-r", "-z", rev, "--"]);
    for p in paths {
        cmd.arg(p);
    }
    let Ok(out) = cmd.output() else {
        return map;
    };
    if !out.status.success() {
        return map;
    }
    // Each entry: "<mode> <type> <sha>\t<path>\0"
    for entry in out.stdout.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let s = String::from_utf8_lossy(entry);
        let Some((meta, path)) = s.split_once('\t') else {
            continue;
        };
        let mut parts = meta.split_whitespace();
        let _mode = parts.next();
        let _kind = parts.next();
        if let Some(sha) = parts.next() {
            map.insert(path.to_string(), sha.to_string());
        }
    }
    map
}

fn is_safe_ocr_exclude_path(path: &str) -> bool {
    !path.is_empty()
        && !path.contains(',')
        && !path.contains('*')
        && !path.contains('?')
        && !path.contains('[')
        && !path.contains(']')
        && !path.contains('\n')
        && !path.contains('\r')
}

/// Find recent completed code reviews that precede `rv` on the same merge, branch, or item.
/// Returns `(prior_review, same_merge_or_branch)` ordered most-recent first (merge/branch matches first).
fn find_prior_completed_code_reviews(
    conn: &Connection,
    rv: &ReviewRecord,
) -> Vec<(ReviewRecord, bool)> {
    let Ok(all) = review::list_reviews(
        conn,
        &review::ReviewFilter {
            kind: Some("code"),
            include_closed: true,
            limit: 80,
            ..Default::default()
        },
    ) else {
        return Vec::new();
    };
    let mut exact_matches = Vec::new();
    let mut item_matches = Vec::new();
    for r in all {
        if r.id >= rv.id {
            continue;
        }
        if !matches!(
            r.status.as_str(),
            "approved" | "changes_requested" | "commented"
        ) {
            continue;
        }
        if r.head_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
        {
            continue;
        }
        let same_merge = rv.merge_id.is_some() && r.merge_id == rv.merge_id;
        let same_branch = rv.branch.is_some() && r.branch == rv.branch;
        if same_merge || same_branch {
            exact_matches.push((r, true));
        } else if rv.item_id.is_some() && r.item_id == rv.item_id {
            item_matches.push((r, false));
        }
    }
    exact_matches.extend(item_matches);
    exact_matches.truncate(12);
    exact_matches
}

fn collect_flagged_text_for_prior(ws: &Workspace, prev: &ReviewRecord) -> String {
    if prev.status != "changes_requested" {
        return String::new();
    }
    let mut hay = prev.summary.clone();
    if let Some(rel) = prev.report_path.as_deref() {
        let full = ws.work_dir.join(rel);
        if let Ok(raw) = fs::read_to_string(&full) {
            hay.push('\n');
            hay.push_str(&raw);
        }
    }
    hay
}

/// Narrow a resolved R2+ `GitReviewTarget` to delta commits when a prior completed code review exists:
/// 1. Direct ancestor (`base_mb <= prev_sha < head_sha`): narrow `--from` to `prev_sha` (`delta_mode = "ancestor"`).
/// 2. Rebased branch (`prev_sha` not ancestor of `head_sha`): keep `--from base_mb --to head_sha` and exclude
///    files whose `(base_blob, head_blob)` pair is byte-for-byte identical to the prior completed review
///    (never excluding files flagged in a prior `changes_requested` report, and never excluding all files).
fn apply_delta_followup(
    ws: &Workspace,
    conn: &Connection,
    rv: &ReviewRecord,
    base_branch_ref: &str,
    target: &mut GitReviewTarget,
) {
    if !ws.config.ocr.delta_followups || rv.kind != "code" || target.single_commit.is_some() {
        return;
    }
    let Some(curr_mb) = target.base_ref.clone() else {
        return;
    };
    let head_sha = target.head_ref.clone();
    let candidates = find_prior_completed_code_reviews(conn, rv);
    if candidates.is_empty() {
        return;
    }

    // Pass 1: clean linear ancestor delta (`curr_mb <= prev_sha < head_sha`)
    for (prev, _exact) in &candidates {
        let Some(prev_hint) = prev.head_sha.as_deref() else {
            continue;
        };
        let Some(prev_sha) = git_rev_parse_commit(&target.repo_dir, prev_hint) else {
            continue;
        };
        if prev_sha == head_sha {
            continue;
        }
        if git_is_ancestor(&target.repo_dir, &prev_sha, &head_sha)
            && git_is_ancestor(&target.repo_dir, &curr_mb, &prev_sha)
        {
            let delta_files = git_diff_files(&target.repo_dir, &prev_sha, &head_sha);
            if !delta_files.is_empty() {
                target.base_ref = Some(prev_sha);
                target.delta_from_review_id = Some(prev.id);
                target.delta_mode = Some("ancestor".to_string());
                return;
            }
        }
    }

    // Pass 2: rebased branch — exclude files whose (base_blob, head_blob) is byte-for-byte identical
    let curr_files = git_diff_files(&target.repo_dir, &curr_mb, &head_sha);
    if curr_files.len() <= 1 || curr_files.len() > 400 {
        return;
    }
    let curr_set: HashSet<&str> = curr_files.iter().map(String::as_str).collect();

    for (prev, same_merge_or_branch) in &candidates {
        let Some(prev_hint) = prev.head_sha.as_deref() else {
            continue;
        };
        let Some(prev_sha) = git_rev_parse_commit(&target.repo_dir, prev_hint) else {
            continue;
        };
        if prev_sha == head_sha {
            continue;
        }
        let Some(prev_mb) = git_merge_base(&target.repo_dir, base_branch_ref, &prev_sha) else {
            continue;
        };
        if prev_mb == prev_sha {
            continue;
        }
        let prev_files = git_diff_files(&target.repo_dir, &prev_mb, &prev_sha);
        if prev_files.is_empty() || prev_files.len() > 400 {
            continue;
        }
        let shared: Vec<String> = prev_files
            .iter()
            .filter(|f| curr_set.contains(f.as_str()))
            .cloned()
            .collect();
        // Guard against unrelated PRs under the same umbrella item
        let min_len = curr_files.len().min(prev_files.len()).max(1);
        if !same_merge_or_branch && shared.len() * 2 < min_len {
            continue;
        }
        if shared.is_empty() {
            continue;
        }

        let prev_mb_blobs = git_ls_tree_blobs(&target.repo_dir, &prev_mb, &shared);
        let curr_mb_blobs = git_ls_tree_blobs(&target.repo_dir, &curr_mb, &shared);
        let prev_head_blobs = git_ls_tree_blobs(&target.repo_dir, &prev_sha, &shared);
        let curr_head_blobs = git_ls_tree_blobs(&target.repo_dir, &head_sha, &shared);
        let flagged_text = collect_flagged_text_for_prior(ws, prev);

        let mut unchanged: Vec<String> = Vec::new();
        for f in &shared {
            if !is_safe_ocr_exclude_path(f) {
                continue;
            }
            if !flagged_text.is_empty() && flagged_text.contains(f.as_str()) {
                // Never skip a file that the prior round flagged for changes
                continue;
            }
            if prev_mb_blobs.get(f) == curr_mb_blobs.get(f)
                && prev_head_blobs.get(f) == curr_head_blobs.get(f)
            {
                unchanged.push(f.clone());
            }
        }
        unchanged.sort();
        // Keep at least 1 changed/flagged file to review, and bound CLI argv length.
        // Always stop after inspecting the most recent matching prior review so an older
        // round can never bypass findings flagged by a newer round.
        if !unchanged.is_empty() && unchanged.len() < curr_files.len() && unchanged.len() <= 200 {
            target.delta_from_review_id = Some(prev.id);
            target.delta_mode = Some("rebase-exclude".to_string());
            target.extra_excludes = unchanged;
        }
        return;
    }
}

/// Resolve which local git repository (main repo or submodule) contains the review's branch/SHA
/// and determine the exact merge-base diff range for `ocr review`.
pub fn resolve_git_review_target(ws: &Workspace, rv: &ReviewRecord) -> Result<GitReviewTarget> {
    resolve_git_review_target_impl(ws, None, rv)
}

pub fn resolve_git_review_target_with_conn(
    ws: &Workspace,
    conn: &Connection,
    rv: &ReviewRecord,
) -> Result<GitReviewTarget> {
    resolve_git_review_target_impl(ws, Some(conn), rv)
}

fn resolve_git_review_target_impl(
    ws: &Workspace,
    conn_opt: Option<&Connection>,
    rv: &ReviewRecord,
) -> Result<GitReviewTarget> {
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
                if let Some(mb) = git_merge_base(repo_dir, &base_ref, &head_sha) {
                    if mb != head_sha {
                        let mut target = GitReviewTarget {
                            repo_dir: repo_dir.clone(),
                            base_ref: Some(mb),
                            head_ref: head_sha,
                            single_commit: None,
                            delta_from_review_id: None,
                            delta_mode: None,
                            extra_excludes: Vec::new(),
                        };
                        if let Some(conn) = conn_opt {
                            apply_delta_followup(ws, conn, rv, &base_ref, &mut target);
                        }
                        return Ok(target);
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
                    delta_from_review_id: None,
                    delta_mode: None,
                    extra_excludes: Vec::new(),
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

const MAX_OCR_BACKGROUND_CHARS: usize = 7_500; // Alibaba ocr enforces a hard 8,000-char limit

fn build_background_context(
    ws: &Workspace,
    conn: &Connection,
    rv: &ReviewRecord,
    target: &GitReviewTarget,
) -> String {
    let mut bg = String::new();
    bg.push_str(&format!(
        "# PeerSwarm Code Review Context (Review #{} R{})\n\n",
        rv.id, rv.round
    ));
    bg.push_str(&format!(
        "- Author: `{}`\n- Target Reviewer: `{}` (tier: `{}`)\n",
        rv.author_peer, rv.reviewer_peer, rv.requested_tier
    ));
    if let Some(b) = &rv.branch {
        bg.push_str(&format!("- Branch: `{b}`\n"));
    }
    if let Some(s) = &rv.head_sha {
        bg.push_str(&format!("- Head SHA: `{s}`\n"));
    }
    match (target.delta_mode.as_deref(), target.delta_from_review_id) {
        (Some("ancestor"), Some(prev_id)) => {
            bg.push_str(&format!(
                "- **Delta Review:** Prior Review #{prev_id} already audited through `{}`. This diff covers ONLY the new delta commits `{}..{}`. Focus on verifying prior findings were properly fixed and catching regressions introduced by these delta commits.\n",
                short_sha(target.base_ref.as_deref().unwrap_or("?")),
                short_sha(target.base_ref.as_deref().unwrap_or("?")),
                short_sha(&target.head_ref),
            ));
        }
        (Some("rebase-exclude"), Some(prev_id)) => {
            bg.push_str(&format!(
                "- **Rebased Delta Review:** Prior Review #{prev_id} already audited this branch; {} byte-for-byte unchanged file(s) were skipped. Focus on the changed/flagged files and verify prior findings and rebase interactions.\n",
                target.extra_excludes.len(),
            ));
        }
        _ => {}
    }
    if !rv.summary.trim().is_empty() {
        bg.push_str(&format!(
            "\n## Author Review Scope\n\n{}\n",
            truncate_line(rv.summary.trim(), 1_400)
        ));
    }

    if let Some(iid) = rv.item_id {
        if let Ok(item) = pm::get_item(conn, iid) {
            bg.push_str(&format!(
                "\n## Linked Work Item #{}: {} ({} | {})\n\n",
                item.id, item.title, item.kind, item.priority
            ));
            if !item.body.trim().is_empty() {
                bg.push_str(&truncate_line(item.body.trim(), 1_400));
                bg.push('\n');
            }
        }
    }

    if let Some(art_rel) = rv.artifact_path.as_deref() {
        let full = ws.work_dir.join(art_rel);
        if full.is_file() {
            if let Ok(raw) = fs::read_to_string(&full) {
                let redacted = sessions::redact_secrets_for_workspace(ws, &raw);
                bg.push_str(&format!(
                    "\n## Linked Brief / Artifact (`{art_rel}`)\n\n{}\n",
                    truncate_line(&redacted, 2_800)
                ));
            }
        }
    }

    // Include prior rounds on this same merge/item/branch so R2+ focuses on verifying fixes & regressions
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
                bg.push_str("\n## Prior Review Rounds (verify fixes & regressions)\n\n");
                for p in priors.iter().take(3) {
                    bg.push_str(&format!(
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
            }
        }
    }

    let rubric = "\n## Severity Calibration\n\
         - `critical`: BLOCKER (crash, data corruption, security vulnerability, broken contract, deadlock).\n\
         - `high`: IMPORTANT (real logic bug, race condition, edge-case failure, missing regression guard).\n\
         - `medium`: IMPORTANT (meaningful reliability/perf/maintainability issue; style/doc is NIT).\n\
         - `low`: NIT (minor cleanup, naming, optional polish).\n\
         Focus strictly on high-signal, verifiable bugs in the changed code; avoid speculative noise.\n";

    let redacted_body = sessions::redact_secrets_for_workspace(ws, &bg);
    let max_body = MAX_OCR_BACKGROUND_CHARS.saturating_sub(rubric.chars().count() + 16);
    let mut final_bg = truncate_line(&redacted_body, max_body);
    final_bg.push_str(rubric);
    truncate_line(&final_bg, MAX_OCR_BACKGROUND_CHARS)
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

    let git_target = match resolve_git_review_target_with_conn(ws, &conn, &rv) {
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
    let delta_tag = match (git_target.delta_mode.as_deref(), git_target.delta_from_review_id) {
        (Some("ancestor"), Some(pid)) => format!(
            ", delta=ancestor(#{pid} {}..{})",
            short_sha(git_target.base_ref.as_deref().unwrap_or("?")),
            short_sha(&git_target.head_ref)
        ),
        (Some("rebase-exclude"), Some(pid)) => format!(
            ", delta=rebase(#{pid} skipped={})",
            git_target.extra_excludes.len()
        ),
        _ => String::new(),
    };
    let _ = log_event(
        &conn,
        "review.ocr_start",
        &rv.reviewer_peer,
        &format!(
            "Started OpenCodeReview for review #{} (R{}, model={}, effort={}{})",
            rv.id, rv.round, route.model, ocr_effort, delta_tag
        ),
        Some(&serde_json::json!({
            "review_id": rv.id,
            "model": route.model,
            "vendor": vendor,
            "ocr_effort": ocr_effort,
            "reasoning_effort": route.reasoning_effort,
            "delta_mode": git_target.delta_mode,
            "delta_from_review_id": git_target.delta_from_review_id,
            "delta_skipped_files": git_target.extra_excludes.len(),
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "ocr",
        &format!(
            "Started OCR review #{} (R{}, {} -> {}, model={}{})",
            rv.id, rv.round, rv.author_peer, rv.reviewer_peer, route.model, delta_tag
        ),
    );
    if let Some(v) = version {
        v.fetch_add(1, Ordering::Relaxed);
    }

    let bg_text = build_background_context(ws, &conn, &rv, &git_target);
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

    let mut cmd = Command::new(&binary);
    cmd.arg("review")
        .arg("--repo")
        .arg(&git_target.repo_dir)
        .arg("--format")
        .arg("json")
        .arg("--audience")
        .arg("agent")
        .arg("--effort")
        .arg(&ocr_effort)
        .arg("--concurrency")
        .arg(ws.config.ocr.subtask_concurrency.max(1).to_string())
        .arg("--timeout")
        .arg(ws.config.ocr.timeout_mins.max(1).to_string())
        .arg("--background-file")
        .arg(&bg_path)
        .arg("--output")
        .arg(&out_json_path);

    if let Some(commit) = &git_target.single_commit {
        cmd.arg("--commit").arg(commit);
    } else if let Some(base) = &git_target.base_ref {
        cmd.arg("--from").arg(base).arg("--to").arg(&git_target.head_ref);
    }

    if ws.config.ocr.max_tokens_budget > 0 {
        cmd.arg("--max-tokens-budget")
            .arg(ws.config.ocr.max_tokens_budget.to_string());
    }
    if ws.config.ocr.include_analysis {
        cmd.arg("--analysis");
    }
    let mut exclude_parts: Vec<String> = Vec::new();
    if let Some(excl) = ws
        .config
        .ocr
        .exclude
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        exclude_parts.push(excl.to_string());
    }
    for p in &git_target.extra_excludes {
        exclude_parts.push(p.clone());
    }
    if !exclude_parts.is_empty() {
        cmd.arg("--exclude").arg(exclude_parts.join(","));
    }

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

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = fs::remove_dir_all(&run_dir);
            let conn = db::open_workspace_db(ws)?;
            return fallback_review_to_peer(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                &format!("failed spawning ocr: {e}"),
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
    let hard_deadline =
        Instant::now() + Duration::from_secs(ws.config.ocr.timeout_mins.max(1) * effort_mult * 60 + 120);

    let mut timed_out = false;
    let mut cancelled_by_stop = false;
    let exit_code: i32 = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status.code().unwrap_or(1),
            Ok(None) => {
                if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
                    cancelled_by_stop = true;
                    proc_util::signal_process_group(child_pid, libc::SIGTERM);
                    thread::sleep(Duration::from_millis(500));
                    let _ = child.kill();
                    let _ = child.wait();
                    break 143;
                }
                if Instant::now() >= hard_deadline {
                    timed_out = true;
                    proc_util::signal_process_group(child_pid, libc::SIGTERM);
                    thread::sleep(Duration::from_secs(2));
                    proc_util::signal_process_group(child_pid, libc::SIGKILL);
                    let _ = child.wait();
                    break 124;
                }
                thread::sleep(Duration::from_millis(500));
            }
            Err(_) => break 1,
        }
    };

    let raw_stderr = fs::read_to_string(&stderr_path).unwrap_or_default();
    let parsed_json: Option<OcrJsonOutput> = fs::read_to_string(&out_json_path)
        .ok()
        .and_then(|s| serde_json::from_str::<OcrJsonOutput>(&s).ok());

    // Clean up temporary OCR_HOME scratch dir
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

    if cancelled_by_stop {
        return fallback_review_to_peer(
            ws,
            &conn,
            review_id,
            &vendor,
            OcrFailureKind::LocalOrInput,
            "OCR interrupted by server shutdown",
            version,
        );
    }

    if timed_out {
        return fallback_review_to_peer(
            ws,
            &conn,
            review_id,
            &vendor,
            OcrFailureKind::RateLimited,
            &format!(
                "OCR exceeded wall-clock timeout ({}m × {})",
                ws.config.ocr.timeout_mins, effort_mult
            ),
            version,
        );
    }

    if exit_code != 0 {
        let (kind, reason) = classify_ocr_failure(&raw_stderr, parsed_json.as_ref());
        return fallback_review_to_peer(
            ws,
            &conn,
            review_id,
            &vendor,
            kind,
            &format!("ocr exited {exit_code}: {reason}"),
            version,
        );
    }

    let Some(json_out) = parsed_json else {
        let (kind, reason) = classify_ocr_failure(&raw_stderr, None);
        return fallback_review_to_peer(
            ws,
            &conn,
            review_id,
            &vendor,
            kind,
            &format!("ocr produced no valid JSON output: {reason}"),
            version,
        );
    };

    let validated = match parse_and_validate_ocr_output(&json_out) {
        Ok(v) => v,
        Err(e) => {
            let (kind, reason) = classify_ocr_failure(&raw_stderr, Some(&json_out));
            let err_str = e.to_string();
            let detail = if reason == "OCR execution failed"
                || reason
                    .to_ascii_lowercase()
                    .contains("analysis execution failed")
            {
                err_str
            } else {
                format!("{err_str} ({reason})")
            };
            return fallback_review_to_peer(
                ws,
                &conn,
                review_id,
                &vendor,
                kind,
                &detail,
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
        Some(&git_target),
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
    let reason = sessions::redact_secrets_for_workspace(ws, raw_reason);
    let short_reason = truncate_line(&reason, 240);

    match failure_kind {
        OcrFailureKind::BillingOrAuth => {
            if !vendor.is_empty() {
                set_vendor_cooldown(
                    conn,
                    vendor,
                    ws.config.ocr.billing_cooldown_secs,
                    &short_reason,
                );
            }
        }
        OcrFailureKind::RateLimited => {
            if !vendor.is_empty() {
                set_vendor_cooldown(
                    conn,
                    vendor,
                    ws.config.ocr.transient_cooldown_secs,
                    &short_reason,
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
        params![short_reason, now, review_id],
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
            rv.id, rv.reviewer_peer, vendor, short_reason
        ),
        Some(&serde_json::json!({
            "review_id": rv.id,
            "vendor": vendor,
            "reviewer": rv.reviewer_peer,
            "reason": short_reason,
        })),
    );
    append_swarm_log(
        ws,
        "WARN",
        "ocr",
        &format!(
            "OCR review #{} fell back to peer '{}' (vendor={}): {}",
            rv.id, rv.reviewer_peer, vendor, short_reason
        ),
    );

    if rv.status == "pending" {
        let _ = review::dispatch_review_mail(ws, conn, &rv, Some(&short_reason));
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

        // Echoed JSON metrics ("cache_read_tokens": 340150, "provider": "openrouter") must NEVER
        // false-match 401 or provider rate limits, and manifest.coverage.failed[].reason must win.
        let echoed_stderr = r#"{
  "llm": {
    "provider": "openrouter",
    "model": "anthropic/claude-opus-5.5"
  },
  "summary": {
    "cache_read_tokens": 340150,
    "input_tokens": 502429
  }
}
Error: review failed: all 1 file review(s) failed — check your LLM configuration and API key"#;
        let json_out = OcrJsonOutput {
            status: "failed".into(),
            message: "Review failed: 0 finding(s); 1 of 1 selected item(s) failed.".into(),
            manifest: Some(OcrManifest {
                terminal_state: "failed".into(),
                coverage: OcrManifestCoverage {
                    failed: vec![OcrManifestFailedItem {
                        path: "rust/crates/cuteafd-daemon/src/families/step5/golden.rs".into(),
                        classification: "unknown".into(),
                        reason: "stopped because context compression exceeded its threshold".into(),
                    }],
                },
                ..Default::default()
            }),
            ..Default::default()
        };
        let (k6, msg6) = classify_ocr_failure(echoed_stderr, Some(&json_out));
        assert_eq!(
            k6,
            OcrFailureKind::LocalOrInput,
            "echoed JSON metrics must not trip vendor cooldown"
        );
        assert!(
            msg6.contains("context compression exceeded its threshold"),
            "expected real manifest failure reason, got: {msg6}"
        );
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
                        path: String::new(),
                        classification: "provider".into(),
                        reason: "HTTP 402".into(),
                    }],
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

    #[test]
    fn test_delta_followup_ancestor_and_rebase_exclude_and_flagged_guard() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let git = |args: &[&str]| -> String {
            let out = Command::new("git")
                .args(args)
                .current_dir(&root)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@local")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        git(&["init", "-b", "dev"]);
        fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "delta-test"
integration_branch = "dev"
master = "agy"

[ocr]
enabled = true
delta_followups = true

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
"#,
        )
        .unwrap();
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(root.join("src/a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 2 }\n").unwrap();
        git(&["add", "."]);
        git(&["commit", "-m", "base"]);

        // Feature branch R1 touches BOTH src/a.rs and src/b.rs
        git(&["checkout", "-b", "work/agy/delta-feat"]);
        fs::write(root.join("src/a.rs"), "pub fn a() -> i32 { 10 }\n").unwrap();
        fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 20 }\n").unwrap();
        git(&["add", "."]);
        git(&["commit", "-m", "r1 changes"]);
        let sha_r1 = git(&["rev-parse", "HEAD"]);

        // R2 adds a follow-on fix touching ONLY src/b.rs (linear ancestor!)
        fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 21 }\n").unwrap();
        git(&["add", "src/b.rs"]);
        git(&["commit", "-m", "r2 fix b"]);
        let sha_r2 = git(&["rev-parse", "HEAD"]);

        let ws = Workspace::load_from_root(root.clone()).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();

        // Insert completed R1 review
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/delta-feat', ?1, 1, 'changes_requested', 'Fix src/b.rs logic', '2026-12-01T00:00:00Z', '2026-12-01T00:01:00Z')",
            params![sha_r1],
        )
        .unwrap();
        let r1_id = conn.last_insert_rowid();

        // Insert pending R2 review -> MUST resolve as ancestor delta sha_r1..sha_r2!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/delta-feat', ?1, 2, 'pending', 'Fixed b.rs', '2026-12-01T00:02:00Z', '2026-12-01T00:02:00Z')",
            params![sha_r2],
        )
        .unwrap();
        let r2_id = conn.last_insert_rowid();
        let r2 = review::get_review(&conn, r2_id).unwrap();
        let t2 = resolve_git_review_target_with_conn(&ws, &conn, &r2).unwrap();
        assert_eq!(t2.delta_mode.as_deref(), Some("ancestor"));
        assert_eq!(t2.delta_from_review_id, Some(r1_id));
        assert_eq!(t2.base_ref.as_deref(), Some(sha_r1.as_str()));
        assert_eq!(t2.head_ref, sha_r2);
        assert!(t2.extra_excludes.is_empty());

        // Mark R2 completed (only mentioning src/b.rs)
        conn.execute(
            "UPDATE reviews SET status = 'changes_requested', summary = 'One more tweak in src/b.rs' WHERE id = ?1",
            params![r2_id],
        )
        .unwrap();

        // Advance dev with an unrelated file src/c.rs, then create a rebased R3 branch editing ONLY src/b.rs
        git(&["checkout", "dev"]);
        fs::write(root.join("src/c.rs"), "pub fn c() -> i32 { 3 }\n").unwrap();
        git(&["add", "src/c.rs"]);
        git(&["commit", "-m", "unrelated dev commit"]);
        let dev_new = git(&["rev-parse", "HEAD"]);

        git(&["checkout", "-b", "work/agy/delta-feat-rebased"]);
        fs::write(root.join("src/a.rs"), "pub fn a() -> i32 { 10 }\n").unwrap(); // byte-identical to R2!
        fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 22 }\n").unwrap(); // changed!
        git(&["add", "src/a.rs", "src/b.rs"]);
        git(&["commit", "-m", "rebased r3 touching b only"]);
        let sha_r3 = git(&["rev-parse", "HEAD"]);

        // Insert R3 on same item_id (even with renamed branch!) -> MUST use rebase-exclude skipping src/a.rs!
        let item = pm::create_item(
            &conn,
            pm::CreateItemInput {
                title: "Delta test item",
                body: "",
                kind: "feature",
                priority: "p1",
                tier: "standard",
                milestone: None,
                parent_id: None,
                owner_peer: Some("agy"),
                created_by: "agy",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        conn.execute(
            "UPDATE reviews SET item_id = ?1 WHERE id IN (?2, ?3)",
            params![item.id, r1_id, r2_id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, item_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', ?1, 'agy', 'claude', 'standard', 'work/agy/delta-feat-rebased', ?2, 3, 'pending', 'Rebased + fixed b.rs', '2026-12-01T00:05:00Z', '2026-12-01T00:05:00Z')",
            params![item.id, sha_r3],
        )
        .unwrap();
        let r3_id = conn.last_insert_rowid();
        let r3 = review::get_review(&conn, r3_id).unwrap();
        let t3 = resolve_git_review_target_with_conn(&ws, &conn, &r3).unwrap();
        assert_eq!(t3.delta_mode.as_deref(), Some("rebase-exclude"));
        assert_eq!(t3.delta_from_review_id, Some(r2_id));
        assert_eq!(t3.base_ref.as_deref(), Some(dev_new.as_str()));
        assert_eq!(t3.extra_excludes, vec!["src/a.rs".to_string()]);

        // Safety guard: if R2 flagged src/a.rs for changes, src/a.rs MUST NOT be excluded!
        conn.execute(
            "UPDATE reviews SET summary = 'Please also fix src/a.rs overflow' WHERE id = ?1",
            params![r2_id],
        )
        .unwrap();
        let t3_flagged = resolve_git_review_target_with_conn(&ws, &conn, &r3).unwrap();
        assert!(
            t3_flagged.extra_excludes.is_empty(),
            "flagged src/a.rs must not be excluded on rebase: {:?}",
            t3_flagged.extra_excludes
        );
    }
}
