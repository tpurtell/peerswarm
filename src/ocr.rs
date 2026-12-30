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
use crate::schedule;
use crate::sessions;
use crate::tmux;
use crate::usage;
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
pub const META_OCR_FALLBACK_ENABLED: &str = "ocr_fallback_runtime_enabled";
pub const META_OCR_HEARTBEAT: &str = "ocr_worker_heartbeat_at";
const WORKER_HEARTBEAT_STALE_SECS: i64 = 35;

/// Effective background-file Unicode character ceiling (500-char safety margin below `ocr`'s hard
/// 8,000-char ceiling, matching `c359292`).
pub const MAX_OCR_BACKGROUND_CHARS: usize = 7_500;

/// Environment variable passing the resolved real `git` executable to the per-run symlinked `git`
/// wrapper used during `ocr` execution to truncate giant `git grep` lines (alibaba/open-code-review#1827).
const OCR_REAL_GIT_ENV: &str = "PEERSWARM_OCR_REAL_GIT";
/// Optional environment override for the per-line byte ceiling in the OCR `git grep` wrapper.
const OCR_GIT_GREP_MAX_LINE_BYTES_ENV: &str = "PEERSWARM_OCR_GIT_GREP_MAX_LINE_BYTES";
/// Default byte ceiling kept per line emitted by `git grep` during OCR runs.
const DEFAULT_OCR_GIT_GREP_MAX_LINE_BYTES: usize = 2048;
/// Fixed read buffer size used by the `git grep` wrapper for O(1)-memory streaming.
const OCR_GIT_GREP_READ_BUF_BYTES: usize = 16 * 1024;
/// Maximum combined header bytes (`prefix + lineno + col`) buffered per line in `-z --column` mode.
const MAX_OCR_GIT_GREP_HEADER_BYTES: usize = 16 * 1024;
/// Monotonic sequence counter for unique fallback wrapper temp directories when `run_dir` contains `:`.
static OCR_WRAPPER_SEQ: AtomicU64 = AtomicU64::new(1);

/// Maximum scrubbed stderr tail retained in a persisted OCR failure diagnostic file.
const MAX_OCR_DIAG_STDERR_TAIL_CHARS: usize = 4_096;
/// Upper bound on raw stderr bytes read from disk after OCR completes (Review #397 [IMPORTANT]):
/// keeps both failure classification and bounded diagnostic scrubbing memory-safe even on huge logs.
const MAX_OCR_STDERR_READ_BYTES: usize = 256 * 1024;

/// Bounded raw stderr margin read before scrubbing so huge stderr cannot amplify memory while
/// keeping secrets straddling the 4 KiB tail cut intact for redaction (Review #308 [NIT 1]).
const MAX_OCR_DIAG_STDERR_RAW_MARGIN_CHARS: usize = 1_024;

/// Relative subdirectory under `ws.work_dir` for private OCR failure diagnostics, strictly outside
/// served/indexed `ws.data_dir` (`work/data/`).
pub const OCR_DIAG_PRIVATE_REL_DIR: &str = "private/ocr-diag";

/// Relative subdirectory under `ws.work_dir` for active OCR child-process lease files (0700 dir /
/// 0600 files). Used to tear down verified orphan `ocr` children/PGIDs across crashes, restarts,
/// fallbacks, and terminal review transitions without altering the DB schema (`v23`).
pub const OCR_LEASE_PRIVATE_REL_DIR: &str = "private/ocr-leases";

/// Unique per-attempt environment marker inherited by `ocr` and its grandchildren for strict
/// identity verification if a child exits while leaving a grandchild in its process group.
pub const OCR_CHILD_LEASE_ENV: &str = "PEERSWARM_OCR_LEASE";

static OCR_LEASE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Documented retention note embedded in persisted OCR failure diagnostics under private `work/private/ocr-diag/YYYY/MM/DD/`.
pub const OCR_DIAG_RETENTION_NOTE: &str = "Bounded secret-scrubbed OCR failure diagnostic stored under private work/private/ocr-diag/YYYY/MM/DD/ (0700 dir / 0600 file, strictly outside work/data/); never served via /api/artifact and safe to prune after 14 days.";

/// Returns true if a relative path string targets a private or legacy OCR failure diagnostic.
pub fn is_private_ocr_diag_rel(rel: &str) -> bool {
    let norm = rel.replace('\\', "/").to_ascii_lowercase();
    norm.contains("private/ocr-diag") || norm.contains("ocr-diag-review-")
}

/// Local-only lookup of private OCR failure diagnostic files for a given `review_id` under
/// `ws.work_dir/private/ocr-diag/`. Never called by web routes, mail, events, or summarizer.
pub fn find_private_ocr_diag_files(ws: &Workspace, review_id: i64) -> Vec<PathBuf> {
    let root = ws.work_dir.join(OCR_DIAG_PRIVATE_REL_DIR);
    let prefix = format!("ocr-diag-review-{review_id}-");
    let mut found = Vec::new();
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(meta) = fs::symlink_metadata(&dir) else {
            continue;
        };
        if !meta.file_type().is_dir() {
            continue;
        }
        let Ok(rd) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in rd.flatten() {
            let p = entry.path();
            let Ok(em) = fs::symlink_metadata(&p) else {
                continue;
            };
            if em.file_type().is_dir() {
                stack.push(p);
            } else if em.file_type().is_file() {
                if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                    if name.starts_with(&prefix) && name.ends_with(".json") {
                        found.push(p);
                    }
                }
            }
        }
    }
    found.sort();
    found
}

/// Strip any legacy or private OCR diagnostic path/filename references (`private/ocr-diag/...`,
/// `ocr-diag-review-*.json`, `(diag: ...)`) before text can enter external LLM summarizer prompts.
pub fn strip_private_ocr_diag_refs(text: &str) -> String {
    if !text.to_ascii_lowercase().contains("ocr-diag") {
        return text.to_string();
    }
    static DIAG_PAREN_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let paren_re = DIAG_PAREN_RE.get_or_init(|| {
        regex::Regex::new(r#"(?i)\(\s*diag\s*:\s*[^)\n]*ocr-diag[^)\n]*\)"#).unwrap()
    });
    let s = paren_re
        .replace_all(text, "(private OCR diagnostic redacted)")
        .into_owned();
    static DIAG_PATH_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let path_re = DIAG_PATH_RE.get_or_init(|| {
        regex::Regex::new(
            r#"(?i)(?:[^\s"'`<>()\[\]{},;]*[/\\])?(?:private[/\\]ocr-diag(?:[/\\][^\s"'`<>()\[\]{},;]+)*|ocr-diag-review-[^\s"'`<>()\[\]{},;]*)"#,
        )
        .unwrap()
    });
    path_re
        .replace_all(&s, "[private-diagnostic-redacted]")
        .into_owned()
}

/// Returns true if a filesystem path (raw or canonicalized) targets a private or legacy OCR
/// failure diagnostic (`work/private/ocr-diag/**` or `ocr-diag-review-*` anywhere).
pub fn is_private_ocr_diag_path(ws: &Workspace, path: &Path) -> bool {
    if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
        if name.to_ascii_lowercase().starts_with("ocr-diag-review-") {
            return true;
        }
    }
    let private_root = ws.work_dir.join("private").join("ocr-diag");
    if path.starts_with(&private_root) {
        return true;
    }
    if let (Ok(pr), Ok(cp)) = (private_root.canonicalize(), path.canonicalize()) {
        if cp.starts_with(&pr) {
            return true;
        }
    }
    is_private_ocr_diag_rel(&path.to_string_lossy())
}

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

fn parse_i64_value_lossy(val: &serde_json::Value) -> Option<i64> {
    match val {
        serde_json::Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok()))
            .or_else(|| n.as_f64().filter(|f| f.is_finite()).map(|f| f as i64)),
        serde_json::Value::String(s) => {
            let t = s.trim();
            t.parse::<i64>()
                .ok()
                .or_else(|| t.parse::<f64>().ok().filter(|f| f.is_finite()).map(|f| f as i64))
        }
        _ => None,
    }
}

fn deserialize_optional_i64_lossy<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(val.as_ref().and_then(parse_i64_value_lossy))
}

fn deserialize_i64_lossy<'de, D>(deserializer: D) -> std::result::Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(deserialize_optional_i64_lossy(deserializer)?.unwrap_or(0))
}

fn deserialize_vec_string_lossy<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    let Some(serde_json::Value::Array(arr)) = val else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        match item {
            serde_json::Value::Null => {}
            serde_json::Value::String(s) => out.push(s),
            other => {
                if let Some(formatted) = format_json_error_value(&other) {
                    out.push(formatted);
                } else {
                    out.push(other.to_string());
                }
            }
        }
    }
    Ok(out)
}

/// Lenient deserializer for diagnostic-only auxiliary fields (`analysis_meta`, `retry_report`):
/// if an auxiliary field drifts in type/shape, degrade ONLY that field to `None` so it can NEVER
/// break parsing of an otherwise valid completed review (Review #308 [IMPORTANT 1]).
fn deserialize_optional_lenient<'de, D, T>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error>
where
    T: serde::de::DeserializeOwned,
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        Some(v @ serde_json::Value::Object(_)) => serde_json::from_value::<T>(v).ok(),
        _ => None,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrVendorCooldown {
    pub vendor: String,
    pub retry_at: i64,
    pub remaining_secs: i64,
    pub reason: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OcrOverview {
    pub configured: bool,
    pub enabled: bool,
    pub default_enabled: bool,
    pub fallback_configured: bool,
    pub fallback_enabled: bool,
    pub default_fallback_enabled: bool,
    pub fallback_model: Option<String>,
    pub fallback_chain_len: usize,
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
        uses_fallback: bool,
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
    #[serde(default, deserialize_with = "deserialize_vec_string_lossy")]
    pub errors: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_vec_string_lossy")]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct OcrRetryAttempt {
    #[serde(default, deserialize_with = "deserialize_i64_lossy")]
    pub attempt: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outcome: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub error_class: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub failure_phase: String,
    #[serde(default, deserialize_with = "deserialize_optional_i64_lossy")]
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
    #[serde(default, deserialize_with = "deserialize_i64_lossy")]
    pub total_requests: i64,
    #[serde(default, deserialize_with = "deserialize_i64_lossy")]
    pub failed_requests: i64,
    #[serde(default, deserialize_with = "deserialize_i64_lossy")]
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
    #[serde(default, deserialize_with = "deserialize_optional_lenient")]
    pub analysis_meta: Option<OcrAnalysisMeta>,
    #[serde(default)]
    pub summary: Option<OcrJsonSummary>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub comments: Vec<OcrJsonComment>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub warnings: Vec<OcrJsonWarning>,
    #[serde(default)]
    pub manifest: Option<OcrManifest>,
    #[serde(default, deserialize_with = "deserialize_optional_lenient")]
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

#[derive(Debug, Clone, Default)]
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

/// Resolve the API key for a specific `OcrModelRoute`, honoring per-route `api_key_env` /
/// `api_key_file` overrides and failing closed if a route targets a different provider host
/// without its own key configured (so one provider's key is never sent to another provider).
pub fn resolve_route_api_key(ws: &Workspace, route: &OcrModelRoute) -> Option<String> {
    resolve_route_api_key_with_env(&ws.config.ocr, route, |name| std::env::var(name).ok())
}

/// The main OCR key and every configured route's key, found by the same rules as when they're used. This is only for
/// removing them from text (item #160). Never send, log or save them.
pub(crate) fn configured_api_keys(ws: &Workspace) -> Vec<String> {
    configured_api_keys_with_env(&ws.config.ocr, |name| std::env::var(name).ok())
}

fn configured_api_keys_with_env(
    cfg: &crate::config::OcrConfig,
    mut read_env: impl FnMut(&str) -> Option<String>,
) -> Vec<String> {
    let mut keys: Vec<String> = cfg.routes().filter_map(|r| resolve_route_api_key_with_env(cfg, r, &mut read_env)).collect();
    keys.extend(resolve_api_key_with_env(cfg, &mut read_env));
    keys
}

fn resolve_route_api_key_with_env(
    cfg: &crate::config::OcrConfig,
    route: &OcrModelRoute,
    mut read_env: impl FnMut(&str) -> Option<String>,
) -> Option<String> {
    let route_base = route
        .api_base
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&cfg.api_base);

    let has_route_key_cfg = route.api_key_env.is_some() || route.api_key_file.is_some();
    if has_route_key_cfg {
        let env_name = route
            .api_key_env
            .as_deref()
            .or_else(|| {
                if is_openrouter_api(route_base) {
                    Some("OPENROUTER_API_KEY")
                } else if official_api_host(route_base, &["api.deepseek.com"]) {
                    Some("DEEPSEEK_API_KEY")
                } else {
                    None
                }
            })
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(name) = env_name {
            let matches_provider = match name {
                "OPENROUTER_API_KEY" => is_openrouter_api(route_base),
                "DEEPSEEK_API_KEY" => official_api_host(route_base, &["api.deepseek.com"]),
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
        return route.api_key_file.as_deref().and_then(read_api_key_file);
    }

    // No explicit key config on route: inherit top-level `[ocr]` key ONLY when targeting the same host.
    let same_host = url::Url::parse(route_base).ok().and_then(|u| u.host_str().map(str::to_ascii_lowercase))
        == url::Url::parse(&cfg.api_base).ok().and_then(|u| u.host_str().map(str::to_ascii_lowercase));
    if same_host {
        resolve_api_key_with_env(cfg, read_env)
    } else {
        None
    }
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
        let _ = fallback_all_queued_to_peer(ws, conn, OcrOutwardCategory::ToggledOff);
    }
    build_ocr_overview(ws, conn)
}

/// Whether OCR credit-fallback (`[[ocr.fallbacks]]`) is currently enabled at runtime
/// (defaults to `ws.config.ocr.fallback_enabled`, which itself defaults to `false`).
pub fn is_ocr_fallback_enabled(ws: &Workspace, conn: &Connection) -> bool {
    if !ws.config.ocr.has_fallback_configured() {
        return false;
    }
    match db::get_meta(conn, META_OCR_FALLBACK_ENABLED).as_deref() {
        Some("1" | "true" | "on") => true,
        Some("0" | "false" | "off") => false,
        _ => ws.config.ocr.fallback_enabled,
    }
}

pub fn set_ocr_fallback_enabled(
    ws: &Workspace,
    conn: &Connection,
    enabled: bool,
    actor: &str,
) -> Result<OcrOverview> {
    if enabled && !ws.config.ocr.has_fallback_configured() {
        bail!("OCR fallback is not configured in peerswarm.toml (add [[ocr.fallbacks]] routes)");
    }
    db::set_meta(conn, META_OCR_FALLBACK_ENABLED, if enabled { "1" } else { "0" })?;
    let state_label = if enabled { "on" } else { "off" };
    log_event(
        conn,
        "ocr.fallback_toggle",
        actor,
        &format!("Set OpenCodeReview credit fallback -> {state_label}"),
        Some(&serde_json::json!({ "fallback_enabled": enabled })),
    )?;
    append_swarm_log(
        ws,
        "INFO",
        "ocr",
        &format!("Operator '{actor}' switched OpenCodeReview credit fallback -> {state_label}"),
    );
    build_ocr_overview(ws, conn)
}

pub fn record_worker_heartbeat(conn: &Connection) {
    let budget = std::time::Duration::from_secs(2);
    let deadline = std::time::Instant::now() + budget;
    let _ = db::retry_sqlite_busy_bounded(
        3,
        budget,
        db::SQLITE_BUSY_RETRY_BASE,
        db::SQLITE_BUSY_RETRY_MAX,
        || {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let _busy_guard = db::BusyTimeoutRefGuard::clamp(conn, remaining);
            db::set_meta(conn, META_OCR_HEARTBEAT, &now_iso())
        },
    );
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

fn cooldown_kind_key(vendor: &str) -> String {
    format!("ocr_cooldown_kind_{}", vendor.trim().to_ascii_lowercase())
}

pub fn fallback_cooldown_key(idx: usize) -> String {
    format!("fallback:{}", idx + 1)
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
    let kind = db::get_meta(conn, &cooldown_kind_key(vendor))
        .unwrap_or_else(|| "billing".to_string());
    Some(OcrVendorCooldown {
        vendor: vendor.to_ascii_lowercase(),
        retry_at,
        remaining_secs: retry_at - now,
        reason,
        kind,
    })
}

pub fn is_vendor_in_billing_cooldown(conn: &Connection, vendor: &str) -> bool {
    vendor_cooldown_remaining(conn, vendor).is_some_and(|cd| cd.kind == "billing")
}

pub fn set_vendor_cooldown(conn: &Connection, vendor: &str, secs: u64, reason: &str) {
    set_vendor_cooldown_with_kind(conn, vendor, secs, reason, "billing");
}

pub fn set_vendor_cooldown_with_kind(
    conn: &Connection,
    vendor: &str,
    secs: u64,
    reason: &str,
    kind: &str,
) {
    if secs == 0 {
        return;
    }
    let retry_at = Utc::now().timestamp() + secs as i64;
    let _ = db::set_meta(conn, &cooldown_until_key(vendor), &retry_at.to_string());
    let _ = db::set_meta(conn, &cooldown_reason_key(vendor), reason);
    let _ = db::set_meta(conn, &cooldown_kind_key(vendor), kind);
}

pub fn clear_vendor_cooldown(conn: &Connection, vendor: &str) {
    let _ = conn.execute(
        "DELETE FROM schema_meta WHERE key IN (?1, ?2, ?3)",
        params![
            cooldown_until_key(vendor),
            cooldown_reason_key(vendor),
            cooldown_kind_key(vendor),
        ],
    );
}

pub fn clear_all_cooldowns(conn: &Connection) -> Result<usize> {
    let until_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM schema_meta WHERE key LIKE 'ocr_cooldown_until_%'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let _ = conn.execute(
        "DELETE FROM schema_meta WHERE key LIKE 'ocr_cooldown_until_%' OR key LIKE 'ocr_cooldown_reason_%' OR key LIKE 'ocr_cooldown_kind_%'",
        [],
    )?;
    Ok(until_count.max(0) as usize)
}

pub fn list_active_cooldowns(ws: &Workspace, conn: &Connection) -> Vec<OcrVendorCooldown> {
    let mut keys: HashSet<String> = ws
        .config
        .ocr
        .vendors
        .keys()
        .map(|k| k.to_ascii_lowercase())
        .collect();
    for p in ws.config.peers.values() {
        keys.insert(p.vendor.to_ascii_lowercase());
    }
    for idx in 0..ws.config.ocr.fallbacks.len() {
        keys.insert(fallback_cooldown_key(idx));
    }
    let mut sorted: Vec<String> = keys.into_iter().collect();
    sorted.sort();
    sorted
        .into_iter()
        .filter_map(|v| vendor_cooldown_remaining(conn, &v))
        .collect()
}

fn first_available_fallback_route<'a>(
    ws: &'a Workspace,
    conn: &Connection,
) -> Option<(usize, &'a OcrModelRoute, String)> {
    for (idx, route) in ws.config.ocr.fallbacks.iter().enumerate() {
        let cd_key = fallback_cooldown_key(idx);
        if vendor_cooldown_remaining(conn, &cd_key).is_some() {
            continue;
        }
        if let Some(key) = resolve_route_api_key(ws, route) {
            return Some((idx, route, key));
        }
    }
    None
}

pub fn build_ocr_overview(ws: &Workspace, conn: &Connection) -> Result<OcrOverview> {
    let configured = ws.config.ocr.is_configured();
    let enabled = is_ocr_enabled(ws, conn);
    let fallback_configured = ws.config.ocr.has_fallback_configured();
    let fallback_enabled = is_ocr_fallback_enabled(ws, conn);
    let fallback_model = ws.config.ocr.fallbacks.first().map(|r| r.model.clone());
    let fallback_chain_len = ws.config.ocr.fallbacks.len();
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
        fallback_configured,
        fallback_enabled,
        default_fallback_enabled: ws.config.ocr.fallback_enabled,
        fallback_model,
        fallback_chain_len,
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
    evaluate_ocr_routing_for_round(
        ws,
        conn,
        kind,
        engine_pref,
        reviewer_peer,
        requested_tier,
        branch,
        head_sha,
        1,
    )
}

/// Round-aware OCR routing decision: on `round >= 2`, selects the vendor/peer's optional
/// `followup` route across all tiers (including `premium`) when configured.
#[allow(clippy::too_many_arguments)]
pub fn evaluate_ocr_routing_for_round(
    ws: &Workspace,
    conn: &Connection,
    kind: &str,
    engine_pref: &str,
    reviewer_peer: &str,
    requested_tier: &str,
    branch: Option<&str>,
    head_sha: Option<&str>,
    round: i64,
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

    let Some(route) = ws
        .config
        .ocr
        .route_for_peer_round(reviewer_peer, &vendor, requested_tier, round)
    else {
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
        let msg = OcrOutwardCategory::BinaryNotFound.fixed_message().to_string();
        if forced_ocr {
            bail!("{msg}");
        }
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: Some(msg),
            mark_fallback: true,
        });
    }

    if !forced_ocr {
        if !is_worker_alive(conn) {
            return Ok(OcrRoutingDecision::UsePeer {
                fallback_reason: Some(
                    "OCR background worker not running (start `peerswarm serve` or run `peerswarm review ocr run <id>`)"
                        .to_string(),
                ),
                mark_fallback: true,
            });
        }
        if let Some(cd) = vendor_cooldown_remaining(conn, &vendor) {
            if cd.kind == "billing" && is_ocr_fallback_enabled(ws, conn) {
                if let Some((fb_idx, fb_route, _fb_key)) = first_available_fallback_route(ws, conn) {
                    let fb_effort = fb_route
                        .ocr_effort
                        .clone()
                        .unwrap_or_else(|| ws.config.ocr.default_effort.clone());
                    return Ok(OcrRoutingDecision::UseOcr {
                        vendor: fallback_cooldown_key(fb_idx),
                        model: fb_route.model.clone(),
                        reasoning_effort: fb_route.reasoning_effort.clone(),
                        ocr_effort: fb_effort,
                        uses_fallback: true,
                    });
                }
            }
            return Ok(OcrRoutingDecision::UsePeer {
                fallback_reason: Some(format!(
                    "vendor '{}' OCR in cooldown ({}s remaining: {})",
                    vendor, cd.remaining_secs, cd.reason
                )),
                mark_fallback: true,
            });
        }
    }

    if resolve_route_api_key(ws, route).is_none() {
        if !forced_ocr && is_ocr_fallback_enabled(ws, conn) {
            if let Some((fb_idx, fb_route, _fb_key)) = first_available_fallback_route(ws, conn) {
                let fb_effort = fb_route
                    .ocr_effort
                    .clone()
                    .unwrap_or_else(|| ws.config.ocr.default_effort.clone());
                return Ok(OcrRoutingDecision::UseOcr {
                    vendor: fallback_cooldown_key(fb_idx),
                    model: fb_route.model.clone(),
                    reasoning_effort: fb_route.reasoning_effort.clone(),
                    ocr_effort: fb_effort,
                    uses_fallback: true,
                });
            }
        }
        let msg = "OCR API key unavailable".to_string();
        if forced_ocr {
            bail!("{msg}");
        }
        return Ok(OcrRoutingDecision::UsePeer {
            fallback_reason: Some(msg),
            mark_fallback: true,
        });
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
        uses_fallback: false,
    })
}

/// Parameters for Tier-1 OCR-aware automatic cross-vendor reviewer selection.
#[derive(Debug, Clone)]
pub struct OcrAutoPickInput<'a> {
    pub author_peer: &'a str,
    pub extra_excludes: &'a [String],
    pub kind: &'a str,
    pub engine_pref: &'a str,
    pub requested_tier: &'a str,
    pub branch: Option<&'a str>,
    pub head_sha: Option<&'a str>,
    /// Prior completed OCR reviewer for R2+ continuity on the same merge/item.
    pub preferred_peer: Option<&'a str>,
}

/// Tier-1 automatic reviewer picker for `--kind code` reviews when OCR is available.
///
/// Selects from cross-vendor peers whose OCR route is live and NOT in credit/auth/rate cooldown,
/// intentionally decoupling OCR allocation from subscription weekly pacing, peer WIP, and CLI
/// health/drain/exhausted state (since OCR executes out-of-process on OpenRouter/API credits).
///
/// Ranking among OCR-ready candidates:
/// 1. Cross-vendor (`vendor != author.vendor`) before same-vendor.
/// 2. R2+ continuity (`preferred_peer`) when cross-vendor and still OCR-ready.
/// 3. Fewest active (`pending`/`in_progress`) OCR reviews.
/// 4. Fewest recent OCR code reviews in the last 4 hours (balances traffic across vendors).
/// 5. Oldest last OCR assignment timestamp (LRU tie-breaker), then `peer_id`.
///
/// Returns `Ok(None)` when OCR is disabled/unavailable or all cross-vendor OCR vendors are in
/// cooldown, letting callers fall through to Tier-2 peer scheduling (`schedule::recommend_peer_with_excludes`)
/// where full subscription pacing, WIP, and CLI health apply.
pub fn pick_ocr_ready_reviewer(
    ws: &Workspace,
    conn: &Connection,
    input: &OcrAutoPickInput<'_>,
) -> Result<Option<String>> {
    if input.kind != "code" || input.engine_pref == "peer" {
        return Ok(None);
    }

    let mut excludes = vec![input.author_peer.to_string()];
    for ex in input.extra_excludes {
        if !excludes.iter().any(|e| e == ex) {
            excludes.push(ex.clone());
        }
    }

    let author_vendor = ws
        .config
        .peers
        .get(input.author_peer)
        .map(|p| p.vendor.as_str());
    let recent_cutoff = (Utc::now() - chrono::Duration::hours(4))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    #[derive(Debug)]
    struct OcrCandidate {
        peer_id: String,
        same_vendor_as_author: bool,
        uses_fallback: bool,
        is_preferred: bool,
        active_ocr: i64,
        recent_ocr_4h: i64,
        last_ocr_at: String,
    }

    let mut candidates = Vec::new();
    for (peer_id, peer_cfg) in &ws.config.peers {
        if excludes.iter().any(|e| e == peer_id) {
            continue;
        }
        let decision = evaluate_ocr_routing(
            ws,
            conn,
            input.kind,
            input.engine_pref,
            peer_id,
            input.requested_tier,
            input.branch,
            input.head_sha,
        );
        let uses_fallback = match decision {
            Ok(OcrRoutingDecision::UseOcr { uses_fallback, .. }) => uses_fallback,
            _ => continue,
        };

        let same_vendor_as_author = author_vendor.is_some_and(|v| v == peer_cfg.vendor);
        let is_preferred = !same_vendor_as_author
            && input
                .preferred_peer
                .is_some_and(|pref| pref == peer_id.as_str());

        let active_ocr: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM reviews
                 WHERE reviewer_peer = ?1
                   AND review_engine = 'ocr'
                   AND status IN ('pending', 'in_progress')",
                params![peer_id],
                |r| r.get(0),
            )
            .unwrap_or(0);

        let recent_ocr_4h: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM reviews
                 WHERE reviewer_peer = ?1
                   AND kind = 'code'
                   AND (review_engine = 'ocr' OR ocr_status = 'completed')
                   AND status != 'cancelled'
                   AND created_at >= ?2",
                params![peer_id, recent_cutoff],
                |r| r.get(0),
            )
            .unwrap_or(0);

        let last_ocr_at: String = conn
            .query_row(
                "SELECT COALESCE(MAX(created_at), '') FROM reviews
                 WHERE reviewer_peer = ?1
                   AND kind = 'code'
                   AND (review_engine = 'ocr' OR ocr_status = 'completed')
                   AND status != 'cancelled'",
                params![peer_id],
                |r| r.get(0),
            )
            .unwrap_or_default();

        candidates.push(OcrCandidate {
            peer_id: peer_id.clone(),
            same_vendor_as_author,
            uses_fallback,
            is_preferred,
            active_ocr,
            recent_ocr_4h,
            last_ocr_at,
        });
    }

    candidates.sort_by(|a, b| {
        a.same_vendor_as_author
            .cmp(&b.same_vendor_as_author)
            .then_with(|| a.uses_fallback.cmp(&b.uses_fallback))
            .then_with(|| b.is_preferred.cmp(&a.is_preferred))
            .then_with(|| a.active_ocr.cmp(&b.active_ocr))
            .then_with(|| a.recent_ocr_4h.cmp(&b.recent_ocr_4h))
            .then_with(|| a.last_ocr_at.cmp(&b.last_ocr_at))
            .then_with(|| a.peer_id.cmp(&b.peer_id))
    });

    Ok(candidates.first().map(|c| c.peer_id.clone()))
}

fn peer_cli_ineligible_reason(ws: &Workspace, conn: &Connection, peer_id: &str) -> Option<&'static str> {
    if let Ok(rec) = tmux::get_peer_record(conn, peer_id) {
        if rec.schedule_state == "draining" {
            return Some("draining");
        }
        if rec.schedule_state == "paused" {
            return Some("paused");
        }
        if rec.breaker_state == "open" && rec.status == "quota_exhausted" {
            return Some("quota_exhausted");
        }
    }
    if let Ok(budget) = usage::compute_budget_report(ws, conn) {
        if let Some(pb) = budget.peers.iter().find(|p| p.peer_id == peer_id) {
            if pb.routing_status == "EXHAUSTED" {
                return Some("subscription_exhausted");
            }
        }
    }
    None
}

fn is_nonfatal_ocr_stderr_line(trimmed: &str) -> bool {
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("[ocr] warning:")
        || lower.starts_with("warning:")
        || lower.starts_with("[ocr] results written to ")
        || lower.starts_with("[ocr] review session:")
}

/// Closed, fixed-vocabulary outward failure categories for OCR fallback reporting.
///
/// Raw stderr/stdout text, JSON values, parser error messages, filesystem paths, and
/// diag-save I/O error strings are NEVER interpolated into outward surfaces (cooldowns,
/// `reviews.ocr_error`, `events`, `swarm.log`, review mail, dashboard JSON, or
/// summarizer prompts). Raw scrubbed detail is written ONLY to the private `0700`/`0600`
/// diagnostic file under `work/private/ocr-diag/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OcrOutwardCategory {
    AuthError401,
    BillingOrCredits402,
    RateLimit429,
    Timeout,
    ProviderOrNetwork,
    EmptyCoverageExcluded,
    EmptyCoverageZeroFiles,
    CompletedWithErrors,
    FailedStatus,
    InvalidOrMissingJson,
    SpawnError,
    InterruptedByShutdown,
    WallClockTimeout,
    NotConfigured,
    BinaryNotFound,
    ApiKeyMissing,
    GitTargetUnavailable,
    GitTargetShaMismatch,
    WarningOnlyNoPrimaryError,
    LocalOrInputError,
    UnknownError,
    WorkerExitedUnexpectedly,
    ToggledOff,
    QueueCleared,
    DiffTooLarge,
}

impl OcrOutwardCategory {
    pub const fn fixed_message(self) -> &'static str {
        match self {
            Self::AuthError401 => "OCR authentication error (HTTP 401)",
            Self::BillingOrCredits402 => "OCR billing/credits error (HTTP 402)",
            Self::RateLimit429 => "OCR rate limit error (HTTP 429)",
            Self::Timeout => "OCR request timeout",
            Self::ProviderOrNetwork => "OCR provider/network error",
            Self::EmptyCoverageExcluded => "OCR skipped: files excluded by review policy (empty coverage)",
            Self::EmptyCoverageZeroFiles => "OCR failed: zero files reviewed (empty coverage)",
            Self::CompletedWithErrors => "OCR completed with partial errors; fell back to peer",
            Self::FailedStatus => "OCR reported failed review status",
            Self::InvalidOrMissingJson => "OCR failed: invalid or missing result output",
            Self::SpawnError => "OCR failed: unable to start review binary",
            Self::InterruptedByShutdown => "OCR interrupted by server shutdown",
            Self::WallClockTimeout => "OCR exceeded wall-clock timeout",
            Self::NotConfigured => "OCR model route not configured for reviewer",
            Self::BinaryNotFound => "OCR review binary not found",
            Self::ApiKeyMissing => "OCR API key missing or unreadable",
            Self::GitTargetUnavailable => "OCR failed: git review target unavailable",
            Self::GitTargetShaMismatch => "OCR failed: resolved git commit does not match requested SHA",
            Self::WarningOnlyNoPrimaryError => "OCR failed: no primary error reported",
            Self::LocalOrInputError => "OCR failed: local/input error",
            Self::UnknownError => "OCR execution failed (unknown error)",
            Self::WorkerExitedUnexpectedly => "OCR worker exited unexpectedly (recovered via peer fallback)",
            Self::ToggledOff => "OpenCodeReview is toggled off",
            Self::QueueCleared => "OCR review fell back to peer",
            Self::DiffTooLarge => "OCR skipped: diff exceeds configured max_diff_files cap",
        }
    }

    pub const fn as_code(self) -> &'static str {
        match self {
            Self::AuthError401 => "auth_401",
            Self::BillingOrCredits402 => "billing_402",
            Self::RateLimit429 => "rate_limit_429",
            Self::Timeout => "timeout",
            Self::ProviderOrNetwork => "provider_or_network",
            Self::EmptyCoverageExcluded => "empty_coverage_excluded",
            Self::EmptyCoverageZeroFiles => "empty_coverage_zero_files",
            Self::CompletedWithErrors => "completed_with_errors",
            Self::FailedStatus => "failed_status",
            Self::InvalidOrMissingJson => "invalid_or_missing_json",
            Self::SpawnError => "spawn_error",
            Self::InterruptedByShutdown => "interrupted_by_shutdown",
            Self::WallClockTimeout => "wall_clock_timeout",
            Self::NotConfigured => "not_configured",
            Self::BinaryNotFound => "binary_not_found",
            Self::ApiKeyMissing => "api_key_missing",
            Self::GitTargetUnavailable => "git_target_unavailable",
            Self::GitTargetShaMismatch => "git_target_sha_mismatch",
            Self::WarningOnlyNoPrimaryError => "warning_only_no_primary_error",
            Self::LocalOrInputError => "local_or_input_error",
            Self::UnknownError => "unknown_error",
            Self::WorkerExitedUnexpectedly => "worker_exited_unexpectedly",
            Self::ToggledOff => "toggled_off",
            Self::QueueCleared => "queue_cleared",
            Self::DiffTooLarge => "diff_too_large",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OcrDiagSaveState {
    NotAttempted,
    SavedLocally,
    SaveFailed,
}

fn looks_like_json_fragment_line(trimmed: &str) -> bool {
    trimmed == "{"
        || trimmed == "}"
        || trimmed == "},"
        || trimmed == "["
        || trimmed == "]"
        || trimmed == "],"
        || trimmed.starts_with('{')
        || trimmed.starts_with("[{")
        || trimmed.starts_with("[\"")
        || (trimmed.starts_with('"') && trimmed.contains(':'))
        || trimmed.contains("\":")
        || trimmed.contains("{\"")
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

/// Context-aware HTTP status code matcher (Review #385 [IMPORTANT]):
/// matches `401`/`402`/`429`/`500`/`502`/`503`/`504` ONLY on clean non-alphanumeric
/// boundaries AND adjacent to an HTTP/status/code/error cue or matching HTTP reason phrase,
/// preventing false-positive cooldowns on ordinary numbers (`retrying in 500ms`, `1500 tokens`,
/// `src/foo.rs:2500`, `line 4021`, `files_reviewed: 500`, `line 500`).
fn contains_http_status(lower: &str, codes: &[&str]) -> bool {
    let bytes = lower.as_bytes();
    for &code in codes {
        let clen = code.len();
        let mut search_from = 0usize;
        while let Some(rel) = lower[search_from..].find(code) {
            let start = search_from + rel;
            let end = start + clen;
            search_from = end;

            let left_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
            let right_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
            if !left_ok || !right_ok {
                continue;
            }
            // Reject file:line paths like `src/foo.rs:500` while allowing compact JSON keys
            // such as `{"error_code":402}`, `{"http_status":429}`, `{"http_code":503}`.
            if start > 0 && bytes[start - 1] == b':' {
                let prefix_before_colon = lower[..start - 1]
                    .trim_end()
                    .trim_end_matches(['"', '\'']);
                let is_status_key = [
                    "status",
                    "status_code",
                    "http_status",
                    "error_code",
                    "http_code",
                    "code",
                    "error",
                    "http",
                ]
                .iter()
                .any(|k| {
                    prefix_before_colon.ends_with(k)
                        && prefix_before_colon
                            .len()
                            .checked_sub(k.len() + 1)
                            .and_then(|i| prefix_before_colon.as_bytes().get(i))
                            .is_none_or(|b| !b.is_ascii_alphanumeric())
                });
                if !is_status_key {
                    continue;
                }
            }

            // Inspect immediate preceding token(s) within 24 bytes (UTF-8 char-boundary safe!)
            let mut pre_start = start.saturating_sub(24);
            while pre_start < start && !lower.is_char_boundary(pre_start) {
                pre_start += 1;
            }
            let pre = lower[pre_start..start].trim_end_matches(|c: char| {
                c.is_ascii_whitespace() || matches!(c, '=' | ':' | '"' | '\'' | '(' | '[')
            });
            let preceded_by_http_cue = pre.ends_with("http")
                || pre.ends_with("http/1.0")
                || pre.ends_with("http/1.1")
                || pre.ends_with("http/2")
                || pre.ends_with("http_status")
                || pre.ends_with("http_code")
                || pre.ends_with("status")
                || pre.ends_with("status_code")
                || pre.ends_with("error_code")
                || pre.ends_with("code")
                || pre.ends_with("error")
                || pre.ends_with("err");

            // Inspect immediate following text within 32 bytes for standard HTTP reason phrase
            // and reject quantity/unit nouns like `401 tokens`, `500 ms`, `500 files`, `402 lines`.
            let mut post_end = (end + 32).min(lower.len());
            while post_end > end && !lower.is_char_boundary(post_end) {
                post_end -= 1;
            }
            let post = lower[end..post_end].trim_start();
            let non_http_unit = [
                "token", "ms", "sec", "second", "byte", "kb", "mb", "gb", "file", "line", "item",
                "char", "row", "col",
            ]
            .iter()
            .any(|u| {
                post.starts_with(u)
                    && post
                        .as_bytes()
                        .get(u.len())
                        .is_none_or(|b| !b.is_ascii_alphanumeric() || *b == b's')
            });
            if non_http_unit {
                continue;
            }
            let followed_by_reason = match code {
                "401" => post.starts_with("unauthorized"),
                "402" => post.starts_with("payment required"),
                "429" => post.starts_with("too many requests") || post.starts_with("rate limit"),
                "500" => post.starts_with("internal server error"),
                "502" => post.starts_with("bad gateway"),
                "503" => post.starts_with("service unavailable") || post.starts_with("unavailable"),
                "504" => post.starts_with("gateway timeout"),
                _ => false,
            };

            if preceded_by_http_cue || followed_by_reason {
                return true;
            }
        }
    }
    false
}

/// Classify failure output strictly in memory into `(OcrFailureKind, OcrOutwardCategory)` so
/// raw stderr/stdout, JSON values, parser error strings, and paths NEVER escape into any outward
/// surface (cooldowns, `reviews.ocr_error`, `events`, `swarm.log`, review mail, dashboard JSON,
/// or `summarizer` prompts).
pub fn classify_ocr_failure_category(
    stderr: &str,
    json_opt: Option<&OcrJsonOutput>,
) -> (OcrFailureKind, OcrOutwardCategory) {
    let mut non_warning_stderr_lines: Vec<&str> = Vec::new();
    let mut stderr_json_lines: Vec<&str> = Vec::new();
    let mut warning_lines: Vec<&str> = Vec::new();
    let mut in_json_payload = false;
    let mut json_brace_depth: i32 = 0;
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
        let starts_or_is_json = looks_like_json_fragment_line(t);
        if in_json_payload || starts_or_is_json {
            stderr_json_lines.push(t);
            let mut in_str = false;
            let mut esc = false;
            for ch in t.chars() {
                if esc {
                    esc = false;
                    continue;
                }
                if ch == '\\' && in_str {
                    esc = true;
                    continue;
                }
                if ch == '"' {
                    in_str = !in_str;
                    continue;
                }
                if !in_str {
                    match ch {
                        '{' | '[' => json_brace_depth += 1,
                        '}' | ']' => json_brace_depth = (json_brace_depth - 1).max(0),
                        _ => {}
                    }
                }
            }
            in_json_payload = json_brace_depth > 0;
            continue;
        }
        non_warning_stderr_lines.push(t);
    }

    // Build in-memory-only classification corpus from primary failure evidence (never warnings).
    let mut corpus = String::new();
    let mut is_pure_skipped_exclusion = false;
    let mut json_completed_with_errors = false;
    let mut json_failed_status = false;
    let mut json_zero_files = false;
    let mut manifest_provider_failure = false;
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
        if st_low == "completed_with_errors" || rst_low == "completed_with_errors" {
            json_completed_with_errors = true;
        }
        if matches!(st_low.as_str(), "failed" | "error")
            || matches!(rst_low.as_str(), "failed" | "error")
        {
            json_failed_status = true;
        }
        if j.summary.as_ref().is_some_and(|s| s.files_reviewed == 0) {
            json_zero_files = true;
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
                if m.failure_class.eq_ignore_ascii_case("provider") {
                    manifest_provider_failure = true;
                }
                corpus.push_str("failure_class=");
                corpus.push_str(&m.failure_class);
                corpus.push('\n');
            }
            for f in &m.coverage.failed {
                if f.classification.eq_ignore_ascii_case("provider") {
                    manifest_provider_failure = true;
                }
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
    if json_opt.is_none() {
        for line in &stderr_json_lines {
            corpus.push_str(line);
            corpus.push('\n');
        }
    }

    if is_pure_skipped_exclusion {
        return (OcrFailureKind::LocalOrInput, OcrOutwardCategory::EmptyCoverageExcluded);
    }

    let lower = corpus.to_ascii_lowercase();
    let billing_402_markers = [
        "payment required",
        "insufficient credits",
        "insufficient_quota",
        "credit balance",
        "out of credits",
        "billing",
        "quota exceeded",
        "key limit exceeded",
        "spending limit",
    ];
    let auth_401_markers = [
        "unauthorized",
        "invalid api key",
        "invalid_api_key",
        "authentication failed",
        "user not found",
        "no auth credentials",
        "byok",
    ];
    if contains_http_status(&lower, &["402"])
        || billing_402_markers.iter().any(|m| lower.contains(m))
    {
        return (OcrFailureKind::BillingOrAuth, OcrOutwardCategory::BillingOrCredits402);
    }
    if contains_http_status(&lower, &["401"])
        || auth_401_markers.iter().any(|m| lower.contains(m))
    {
        return (OcrFailureKind::BillingOrAuth, OcrOutwardCategory::AuthError401);
    }

    let rate_429_markers = ["too many requests", "rate limit", "rate_limit"];
    let timeout_markers = ["timeout", "timed out", "deadline exceeded"];
    // Explicit error phrases only (Item #103 comment #802 / #3482): NEVER match bare `"provider"`
    // or bare `"upstream"`, which false-trigger on echoed metadata like `"provider": "openrouter"`.
    let provider_markers = [
        "overloaded",
        "at capacity",
        "service unavailable",
        "bad gateway",
        "gateway timeout",
        "internal server error",
        "provider returned error",
        "provider error",
        "provider unavailable",
        "provider failure",
        "provider timeout",
        "upstream error",
        "upstream gateway",
        "upstream timeout",
        "upstream unavailable",
        "upstream failure",
        "network/transport",
        "service_tier",
        "experiencing high demand",
    ];
    if contains_http_status(&lower, &["429"])
        || rate_429_markers.iter().any(|m| lower.contains(m))
    {
        return (OcrFailureKind::RateLimited, OcrOutwardCategory::RateLimit429);
    }
    if timeout_markers.iter().any(|m| lower.contains(m)) {
        return (OcrFailureKind::RateLimited, OcrOutwardCategory::Timeout);
    }
    if manifest_provider_failure
        || contains_http_status(&lower, &["500", "502", "503", "504"])
        || provider_markers.iter().any(|m| lower.contains(m))
    {
        return (OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork);
    }

    // Structured non-billing/non-rate JSON outcomes
    if json_completed_with_errors {
        return (OcrFailureKind::LocalOrInput, OcrOutwardCategory::CompletedWithErrors);
    }
    if json_failed_status {
        return (OcrFailureKind::LocalOrInput, OcrOutwardCategory::FailedStatus);
    }
    if json_opt.is_some() && json_zero_files {
        return (OcrFailureKind::LocalOrInput, OcrOutwardCategory::EmptyCoverageZeroFiles);
    }
    if json_opt.is_none() && !stderr_json_lines.is_empty() && non_warning_stderr_lines.is_empty() {
        return (OcrFailureKind::LocalOrInput, OcrOutwardCategory::InvalidOrMissingJson);
    }
    if non_warning_stderr_lines.is_empty() && !warning_lines.is_empty() {
        return (OcrFailureKind::LocalOrInput, OcrOutwardCategory::WarningOnlyNoPrimaryError);
    }
    if !non_warning_stderr_lines.is_empty() {
        return (OcrFailureKind::LocalOrInput, OcrOutwardCategory::LocalOrInputError);
    }
    (OcrFailureKind::LocalOrInput, OcrOutwardCategory::UnknownError)
}

/// Remap local/unknown/warning-only categories when `ocr` exited 0 without valid `result.json`
/// (Review #402 [IMPORTANT]): preserves explicit billing/auth/rate/provider categories while
/// surfacing missing/invalid output accurately instead of `WarningOnlyNoPrimaryError`.
fn remap_missing_json_category(cat: OcrOutwardCategory) -> OcrOutwardCategory {
    if matches!(
        cat,
        OcrOutwardCategory::UnknownError
            | OcrOutwardCategory::LocalOrInputError
            | OcrOutwardCategory::WarningOnlyNoPrimaryError
    ) {
        OcrOutwardCategory::InvalidOrMissingJson
    } else {
        cat
    }
}

/// Classify failure output and return `(OcrFailureKind, fixed_outward_message)`.
/// Always returns a fixed closed-vocabulary message — NEVER raw stderr, JSON values, or paths.
pub fn classify_ocr_failure(stderr: &str, json_opt: Option<&OcrJsonOutput>) -> (OcrFailureKind, String) {
    let (kind, cat) = classify_ocr_failure_category(stderr, json_opt);
    (kind, cat.fixed_message().to_string())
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
    let manifest_ts = out
        .manifest
        .as_ref()
        .map(|m| m.terminal_state.trim().to_ascii_lowercase())
        .unwrap_or_default();

    // 1. Handle terminal error statuses (`failed`, `error`, `completed_with_errors`) and manifest
    //    failures FIRST so a real provider/auth/HTTP-400 failure with `files_reviewed == 0` is
    //    NEVER masked by the generic empty-coverage error (Review #302 [IMPORTANT 3]).
    let is_completed_with_errors =
        status_lower == "completed_with_errors" || review_status_lower == "completed_with_errors";
    let is_failed_status = matches!(status_lower.as_str(), "failed" | "error")
        || matches!(review_status_lower.as_str(), "failed" | "error");

    if is_completed_with_errors {
        let primary = extract_primary_json_error(out).unwrap_or_else(|| {
            if out.message.is_empty() {
                "incomplete coverage".to_string()
            } else {
                out.message.clone()
            }
        });
        let findings_note = if out.comments.is_empty() {
            "0 findings; refusing to treat as clean review".to_string()
        } else {
            format!(
                "{} partial finding(s) preserved in diagnostic/fallback; refusing to auto-submit incomplete review",
                out.comments.len()
            )
        };
        bail!(
            "OCR reported terminal status 'completed_with_errors' ({primary}; {findings_note})"
        );
    }

    if is_failed_status {
        let primary = extract_primary_json_error(out).unwrap_or_else(|| {
            if out.message.is_empty() {
                "review execution failed".to_string()
            } else {
                out.message.clone()
            }
        });
        let status_label = if !out.status.is_empty() {
            out.status.as_str()
        } else {
            out.review_status.as_str()
        };
        if !out.comments.is_empty() {
            bail!(
                "OCR reported terminal status '{}' ({}; {} partial finding(s) not auto-submitted)",
                status_label,
                primary,
                out.comments.len()
            );
        }
        bail!("OCR reported terminal status '{}' ({})", status_label, primary);
    }

    if let Some(m) = &out.manifest {
        if manifest_ts == "failed" {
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
        if manifest_ts == "partial" && !m.coverage.failed.is_empty() {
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
        let detail = extract_primary_json_error(out).unwrap_or_else(|| "subtask_error".to_string());
        bail!("OCR reported subtask errors ({detail})");
    }

    // 2. Fail-closed on skipped / empty / 0-file coverage:
    //    `files_reviewed == 0` can NEVER approve anything regardless of status or comments!
    let is_skipped = status_lower == "skipped"
        || review_status_lower == "skipped"
        || manifest_ts == "skipped";
    let is_empty_status = status_lower == "empty" || review_status_lower == "empty";
    let summary_zero_files = out.summary.as_ref().is_some_and(|s| s.files_reviewed == 0);
    let missing_summary_no_completed = out.summary.is_none()
        && out
            .manifest
            .as_ref()
            .is_none_or(|m| m.coverage.completed.is_empty());

    if is_skipped || is_empty_status || summary_zero_files {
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
        if !out.comments.is_empty() {
            bail!(
                "OCR reported 0 files reviewed alongside {} finding(s) (inconsistent coverage; refusing to auto-submit)",
                out.comments.len()
            );
        }
        bail!("OCR reviewed 0 files with 0 findings (refusing to auto-approve empty coverage)");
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

    // Never auto-approve when summary is missing and manifest reports 0 completed files.
    if missing_summary_no_completed && blockers.is_empty() && important.is_empty() {
        bail!("OCR omitted review summary with 0 completed files (refusing to auto-approve empty coverage)");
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
    let t = sha.trim();
    match t.char_indices().nth(10) {
        Some((idx, _)) => &t[..idx],
        None => t,
    }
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
            _ if rv.base_sha.is_some() => format!(
                "explicit `{}..{}`",
                t.base_ref.as_deref().unwrap_or("?"), t.head_ref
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
    scrub: &dyn Fn(&str) -> String,
) -> String {
    let label = short_model_label(model);
    // Remove secrets from the whole finding before its first line is taken and cut (item #160).
    let first_line = |c: &OcrJsonComment, max_chars| truncate_line(scrub(&c.content).lines().next().unwrap_or(""), max_chars);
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
            .map(|c| format!("[NIT] {}:{}: {}", c.path, c.start_line, first_line(c, 90)))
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
            first_line(c, 100)
        ));
    }
    let rem = 3usize.saturating_sub(highlights.len());
    for c in parsed.important.iter().take(rem) {
        highlights.push(format!(
            "[IMPORTANT] {}:{}: {}",
            c.path,
            c.start_line,
            first_line(c, 100)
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

/// Default wall-clock timeout for non-interactive `git fetch` during review target resolution.
const DEFAULT_GIT_FETCH_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone)]
struct CandidateRepo {
    repo_dir: PathBuf,
    base_hint: Option<String>,
    rel_path: Option<String>,
    submodule_name: Option<String>,
    submodule_url: Option<String>,
    is_main: bool,
}

#[derive(Debug, Default, Clone)]
struct GitmodulesEntry {
    name: Option<String>,
    path: Option<String>,
    url: Option<String>,
    branch: Option<String>,
}

fn read_gitmodules_entries(gitmodules_path: &Path) -> Vec<GitmodulesEntry> {
    if !gitmodules_path.is_file() {
        return Vec::new();
    }
    let Ok(out) = Command::new("git")
        .args([
            "config",
            "-f",
            &gitmodules_path.to_string_lossy(),
            "-z",
            "--get-regexp",
            r"^submodule\.",
        ])
        .stdin(Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let mut entries: Vec<GitmodulesEntry> = Vec::new();
    let mut by_name: HashMap<String, usize> = HashMap::new();
    for rec in out.stdout.split(|&b| b == 0) {
        if rec.is_empty() {
            continue;
        }
        let s = String::from_utf8_lossy(rec);
        let Some((key, val)) = s.split_once('\n') else {
            continue;
        };
        let Some(rest) = key.strip_prefix("submodule.") else {
            continue;
        };
        let Some((name, field)) = rest.rsplit_once('.') else {
            continue;
        };
        let val = val.trim();
        if val.is_empty() {
            continue;
        }
        let idx = *by_name.entry(name.to_string()).or_insert_with(|| {
            let i = entries.len();
            entries.push(GitmodulesEntry {
                name: Some(name.to_string()),
                ..Default::default()
            });
            i
        });
        match field {
            "path" => entries[idx].path = Some(val.to_string()),
            "url" => entries[idx].url = Some(val.to_string()),
            "branch" => entries[idx].branch = Some(val.to_string()),
            _ => {}
        }
    }
    entries.into_iter().filter(|e| e.path.is_some()).collect()
}

fn normalize_repo_identifier(raw: &str) -> String {
    let mut s = raw.trim().replace('\\', "/");
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    while let Some(rest) = s.strip_suffix('/') {
        s = rest.to_string();
    }
    let lower = s.to_ascii_lowercase();
    lower.strip_suffix(".git").unwrap_or(&lower).to_string()
}

fn extract_repo_slugs_from_url(url: &str) -> Vec<String> {
    let norm = normalize_repo_identifier(url);
    if norm.is_empty() {
        return Vec::new();
    }
    let path_part = if let Some((_, after_scheme)) = norm.split_once("://") {
        after_scheme
            .split_once('/')
            .map(|(_, rest)| rest)
            .unwrap_or(after_scheme)
    } else if let Some((lhs, rhs)) = norm.split_once(':') {
        if !lhs.contains('/') {
            rhs
        } else {
            norm.as_str()
        }
    } else {
        norm.as_str()
    };
    let segs: Vec<&str> = path_part
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let mut out = Vec::new();
    if let Some(&last) = segs.last() {
        out.push(last.to_string());
        if segs.len() >= 2 {
            out.push(format!("{}/{last}", segs[segs.len() - 2]));
        }
    }
    out
}

fn discover_candidate_repos(ws: &Workspace) -> Vec<CandidateRepo> {
    let main_canon = fs::canonicalize(&ws.repo_root).unwrap_or_else(|_| ws.repo_root.clone());
    let mut repos = vec![CandidateRepo {
        repo_dir: ws.repo_root.clone(),
        base_hint: Some(ws.config.project.integration_branch.clone()),
        rel_path: None,
        submodule_name: None,
        submodule_url: None,
        is_main: true,
    }];
    let mut seen_idx: HashMap<PathBuf, usize> = HashMap::new();
    seen_idx.insert(main_canon.clone(), 0);

    // Extra repos from config
    for raw in &ws.config.ocr.extra_repos {
        let p = PathBuf::from(expand_env_value(raw));
        let full = if p.is_absolute() { p } else { ws.repo_root.join(p) };
        if full.is_dir() {
            let canon = fs::canonicalize(&full).unwrap_or_else(|_| full.clone());
            if !seen_idx.contains_key(&canon) {
                let rel_path = canon
                    .strip_prefix(&main_canon)
                    .ok()
                    .or_else(|| full.strip_prefix(&ws.repo_root).ok())
                    .map(|rp| rp.to_string_lossy().replace('\\', "/"));
                let idx = repos.len();
                seen_idx.insert(canon, idx);
                repos.push(CandidateRepo {
                    repo_dir: full,
                    base_hint: None,
                    rel_path,
                    submodule_name: None,
                    submodule_url: None,
                    is_main: false,
                });
            }
        }
    }

    // Submodules from .gitmodules (e.g. peerswarm, third_party/sparkinfer, third_party/gptqmodel, etc.)
    let gitmodules = ws.repo_root.join(".gitmodules");
    for entry in read_gitmodules_entries(&gitmodules) {
        let Some(rel_str) = entry.path else {
            continue;
        };
        let sub = ws.repo_root.join(&rel_str);
        if sub.is_dir() && sub.join(".git").exists() {
            let canon = fs::canonicalize(&sub).unwrap_or_else(|_| sub.clone());
            if let Some(&idx) = seen_idx.get(&canon) {
                if repos[idx].rel_path.is_none() {
                    repos[idx].rel_path = Some(rel_str.replace('\\', "/"));
                }
                if repos[idx].submodule_name.is_none() {
                    repos[idx].submodule_name = entry.name;
                }
                if repos[idx].submodule_url.is_none() {
                    repos[idx].submodule_url = entry.url;
                }
                if repos[idx].base_hint.is_none() {
                    repos[idx].base_hint = entry.branch;
                }
            } else {
                let idx = repos.len();
                seen_idx.insert(canon, idx);
                repos.push(CandidateRepo {
                    repo_dir: sub,
                    base_hint: entry.branch,
                    rel_path: Some(rel_str.replace('\\', "/")),
                    submodule_name: entry.name,
                    submodule_url: entry.url,
                    is_main: false,
                });
            }
        }
    }

    repos
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedBranchSpec {
    raw: String,
    repo_hint: Option<String>,
    explicit_remote: Option<String>,
    branch_name: String,
}

/// Strict `git check-ref-format --branch` rules (also rejecting leading `-`, `:`, `@`, `HEAD`,
/// and wildcard/refspec metacharacters `*`, `?`, `[`, `~`, `^`, `@{`, `\`).
fn is_safe_git_ref_component(s: &str) -> bool {
    if s.is_empty()
        || s == "@"
        || s == "HEAD"
        || s.starts_with('-')
        || s.starts_with('/')
        || s.ends_with('/')
        || s.ends_with('.')
        || s.contains("..")
        || s.contains("//")
        || s.contains("@{")
        || s.bytes().any(|b| {
            b <= 0x20
                || b == 0x7f
                || matches!(b, b'~' | b'^' | b':' | b'?' | b'*' | b'[' | b'\\')
        })
    {
        return false;
    }
    s.split('/')
        .all(|comp| !comp.is_empty() && !comp.starts_with('.') && !comp.ends_with(".lock"))
}

fn parse_branch_spec(raw: &str) -> Result<ParsedBranchSpec> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("review branch specification cannot be empty");
    }
    let (repo_hint, rhs) = match trimmed.split_once(':') {
        Some((lhs, rhs)) => {
            let lhs = lhs.trim();
            let rhs = rhs.trim();
            if lhs.is_empty()
                || rhs.is_empty()
                || lhs.bytes().any(|b| b <= 0x20 || b == 0x7f)
            {
                bail!("invalid repo-qualified branch '{trimmed}' (expected '<repo>:<branch>')");
            }
            (Some(lhs.to_string()), rhs)
        }
        None => (None, trimmed),
    };

    let (explicit_remote, branch_name) = if let Some(rest) = rhs.strip_prefix("refs/heads/") {
        (None, rest)
    } else if let Some(rest) = rhs.strip_prefix("refs/remotes/") {
        let Some((remote, br)) = rest.split_once('/') else {
            bail!("invalid remote-tracking branch '{trimmed}'");
        };
        if !is_safe_git_ref_component(remote) {
            bail!("invalid remote name '{remote}' in branch '{trimmed}'");
        }
        (Some(remote.to_string()), br)
    } else {
        (None, rhs)
    };

    if !is_safe_git_ref_component(branch_name) {
        bail!("invalid git branch name '{branch_name}' in '{trimmed}'");
    }

    Ok(ParsedBranchSpec {
        raw: trimmed.to_string(),
        repo_hint,
        explicit_remote,
        branch_name: branch_name.to_string(),
    })
}

fn git_remote_url(repo: &Path, remote: &str) -> Option<String> {
    if !is_safe_git_ref_component(remote) {
        return None;
    }
    let out = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "remote", "get-url", remote])
        .stdin(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let url = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!url.is_empty()).then_some(url)
}

fn git_list_remotes(repo: &Path) -> Vec<String> {
    let Ok(out) = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "remote"])
        .stdin(Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty() && is_safe_git_ref_component(s))
        .map(str::to_string)
        .collect()
}

fn git_config_get(repo: &Path, key: &str) -> Option<String> {
    let out = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "config", "--get", key])
        .stdin(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let val = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!val.is_empty()).then_some(val)
}

fn git_resolve_repo_remote(
    repo: &Path,
    branch_name: Option<&str>,
    explicit_remote: Option<&str>,
) -> Option<String> {
    if let Some(r) = explicit_remote {
        return git_remote_url(repo, r).map(|_| r.to_string());
    }
    if let Some(b) = branch_name {
        if let Some(r) = git_config_get(repo, &format!("branch.{b}.remote")) {
            if r != "." && git_remote_url(repo, &r).is_some() {
                return Some(r);
            }
        }
    }
    if git_remote_url(repo, "origin").is_some() {
        return Some("origin".to_string());
    }
    let remotes = git_list_remotes(repo);
    if remotes.len() == 1 {
        return remotes.into_iter().next();
    }
    if let Ok(out) = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "symbolic-ref", "--quiet", "--short", "HEAD"])
        .stdin(Stdio::null())
        .output()
    {
        if out.status.success() {
            let head_br = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !head_br.is_empty() {
                if let Some(r) = git_config_get(repo, &format!("branch.{head_br}.remote")) {
                    if r != "." && git_remote_url(repo, &r).is_some() {
                        return Some(r);
                    }
                }
            }
        }
    }
    None
}

fn candidate_matches_repo_hint(ws: &Workspace, cand: &CandidateRepo, hint: &str) -> bool {
    let want = normalize_repo_identifier(hint);
    if want.is_empty() {
        return false;
    }
    let mut keys: Vec<String> = Vec::new();
    if let Some(rel) = cand.rel_path.as_deref() {
        keys.push(normalize_repo_identifier(rel));
    }
    if let Some(name) = cand.submodule_name.as_deref() {
        keys.push(normalize_repo_identifier(name));
    }
    if let Some(base) = cand.repo_dir.file_name().and_then(|s| s.to_str()) {
        keys.push(normalize_repo_identifier(base));
    }
    if cand.is_main {
        keys.push(normalize_repo_identifier(&ws.config.project.name));
        if let Some(gh) = ws.config.github.repo.as_deref() {
            let norm_gh = normalize_repo_identifier(gh);
            if !norm_gh.is_empty() {
                keys.push(norm_gh.clone());
                if let Some((_, repo_only)) = norm_gh.rsplit_once('/') {
                    keys.push(repo_only.to_string());
                }
            }
        }
    }
    if let Some(url) = cand.submodule_url.as_deref() {
        keys.extend(extract_repo_slugs_from_url(url));
    }
    for remote in git_list_remotes(&cand.repo_dir) {
        if let Some(url) = git_remote_url(&cand.repo_dir, &remote) {
            keys.extend(extract_repo_slugs_from_url(&url));
        }
    }
    keys.iter().any(|k| !k.is_empty() && k == &want)
}

fn git_rev_parse_commit(repo: &Path, rev: &str) -> Option<String> {
    let out = Command::new("git")
        .args(["-C", &repo.to_string_lossy(), "rev-parse", "--verify", "--quiet", &format!("{rev}^{{commit}}")])
        .stdin(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!sha.is_empty()).then_some(sha)
}

fn is_hex_sha_like(s: &str) -> bool {
    let t = s.trim();
    (4..=40).contains(&t.len()) && t.bytes().all(|b| b.is_ascii_hexdigit())
}

fn sha_matches_expected(resolved_full_sha: &str, expected: &str) -> bool {
    let resolved = resolved_full_sha.trim().to_ascii_lowercase();
    let exp = expected.trim().to_ascii_lowercase();
    if !is_strict_commit_sha40(&resolved) || !is_hex_sha_like(&exp) {
        return false;
    }
    if exp.len() == 40 {
        resolved == exp
    } else {
        resolved.starts_with(&exp)
    }
}

/// Verify that `expected` is a valid full or unambiguous abbreviated commit SHA in `repo` matching
/// `resolved_full_sha`.
fn sha_matches_in_repo(repo: &Path, resolved_full_sha: &str, expected: &str) -> bool {
    if !sha_matches_expected(resolved_full_sha, expected) {
        return false;
    }
    let exp = expected.trim();
    git_rev_parse_commit(repo, exp)
        .is_some_and(|parsed| parsed.eq_ignore_ascii_case(resolved_full_sha.trim()))
}

fn git_default_base_ref(repo: &Path, hint: Option<&str>, remote: Option<&str>) -> Option<String> {
    let rem = remote.unwrap_or("origin");
    let mut candidates = Vec::new();
    if let Some(h) = hint {
        candidates.push(format!("{rem}/{h}"));
        candidates.push(h.to_string());
    }
    if let Ok(out) = Command::new("git")
        .args([
            "-C",
            &repo.to_string_lossy(),
            "symbolic-ref",
            "--quiet",
            "--short",
            &format!("refs/remotes/{rem}/HEAD"),
        ])
        .stdin(Stdio::null())
        .output()
    {
        if out.status.success() {
            let sym = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !sym.is_empty() {
                candidates.push(sym);
            }
        }
    }
    for fallback in [
        format!("{rem}/main"),
        format!("{rem}/dev"),
        "main".to_string(),
        "dev".to_string(),
        format!("{rem}/master"),
        "master".to_string(),
    ] {
        candidates.push(fallback);
    }
    for c in candidates {
        if git_rev_parse_commit(repo, &c).is_some() {
            return Some(c);
        }
    }
    None
}

/// Split an optional `<repo>:<branch>` qualifier and strip `refs/heads/` or `refs/remotes/<r>/`
/// for read-only repo/branch matching (never fails on synthetic branch names).
pub(crate) fn parse_branch_repo_and_name(raw: &str) -> (Option<String>, String) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (None, String::new());
    }
    let (repo_hint, rhs) = match trimmed.split_once(':') {
        Some((lhs, rhs)) if !lhs.trim().is_empty() && !rhs.trim().is_empty() => {
            (Some(lhs.trim().to_string()), rhs.trim())
        }
        _ => (None, trimmed),
    };
    let bare = if let Some(rest) = rhs.strip_prefix("refs/heads/") {
        rest
    } else if let Some(rest) = rhs.strip_prefix("refs/remotes/") {
        rest.split_once('/').map(|(_, b)| b).unwrap_or(rest)
    } else if let Some(rest) = rhs.strip_prefix("origin/") {
        rest
    } else {
        rhs
    };
    (repo_hint, bare.to_string())
}

/// Check whether two optional `<repo>:` qualifiers refer to compatible repositories.
pub(crate) fn repo_hints_compatible(
    ws: Option<&Workspace>,
    hint_a: Option<&str>,
    hint_b: Option<&str>,
) -> bool {
    let a = hint_a.map(str::trim).filter(|s| !s.is_empty());
    let b = hint_b.map(str::trim).filter(|s| !s.is_empty());
    match (a, b) {
        (Some(ha), Some(hb)) => {
            if normalize_repo_identifier(ha) == normalize_repo_identifier(hb) {
                return true;
            }
            if let Some(ws) = ws {
                let repos = discover_candidate_repos(ws);
                return repos.iter().any(|c| {
                    candidate_matches_repo_hint(ws, c, ha)
                        && candidate_matches_repo_hint(ws, c, hb)
                });
            }
            false
        }
        _ => true,
    }
}

/// Resolved local (zero-network) repository context for evaluating merge approval and SHA links.
#[derive(Debug, Clone)]
pub(crate) struct LocalRepoContext {
    pub repo_dir: PathBuf,
    pub base_commit: Option<String>,
    pub canonical_head: Option<String>,
}

fn pick_newer_branch_commit(
    repo: &Path,
    branch_name: &str,
    remote: Option<&str>,
    target_head: Option<&str>,
) -> Option<String> {
    let raw = branch_name.trim();
    if raw.is_empty() || !is_safe_git_ref_component(raw) {
        return None;
    }
    let rem = remote.unwrap_or("origin");
    let local_sha = git_rev_parse_commit(repo, &format!("refs/heads/{raw}"));
    let remote_sha = git_rev_parse_commit(repo, &format!("refs/remotes/{rem}/{raw}"));
    match (local_sha, remote_sha) {
        (Some(l), Some(r)) => {
            if l == r || git_is_ancestor(repo, &l, &r) {
                Some(r)
            } else if git_is_ancestor(repo, &r, &l) {
                Some(l)
            } else if let Some(h) = target_head {
                if git_is_ancestor(repo, &l, h) && !git_is_ancestor(repo, &r, h) {
                    Some(l)
                } else {
                    Some(r)
                }
            } else {
                Some(r)
            }
        }
        (Some(l), None) => Some(l),
        (None, Some(r)) => Some(r),
        (None, None) => git_rev_parse_commit(repo, raw),
    }
}

fn resolve_local_base_commit(
    ws: &Workspace,
    cand: &CandidateRepo,
    base_branch: &str,
    remote: Option<&str>,
    target_head: Option<&str>,
) -> Option<String> {
    let raw_base = base_branch.trim();
    if !raw_base.is_empty() {
        let (base_repo_hint, bare_base) = parse_branch_repo_and_name(raw_base);
        if let Some(ref hint) = base_repo_hint {
            if !candidate_matches_repo_hint(ws, cand, hint) {
                return None;
            }
        }
        if bare_base.is_empty() {
            return None;
        }
        // Fail closed when an explicitly requested base branch cannot be resolved locally:
        // silently substituting a default/configured branch can produce a later merge-base
        // and falsely make a partial exact-range review look like full-branch coverage.
        return pick_newer_branch_commit(&cand.repo_dir, &bare_base, remote, target_head);
    }
    if let Some(h) = cand.base_hint.as_deref() {
        if let Some(c) = pick_newer_branch_commit(&cand.repo_dir, h, remote, target_head) {
            return Some(c);
        }
    }
    for fallback in ["main", "dev", "master"] {
        if let Some(c) = pick_newer_branch_commit(&cand.repo_dir, fallback, remote, target_head) {
            return Some(c);
        }
    }
    git_default_base_ref(&cand.repo_dir, cand.base_hint.as_deref(), remote)
        .and_then(|r| git_rev_parse_commit(&cand.repo_dir, &r))
}

/// Resolve the local repository, resolved base commit, and canonical 40-hex head SHA for a merge
/// without performing any network fetches.
pub(crate) fn resolve_local_merge_repo_context(
    ws: &Workspace,
    branch: &str,
    base_branch: &str,
    head_sha: Option<&str>,
) -> Option<LocalRepoContext> {
    let branch_opt = Some(branch.trim()).filter(|s| !s.is_empty());
    let parsed_branch = branch_opt.and_then(|raw| parse_branch_spec(raw).ok());
    let repos = if let Some(ref sp) = parsed_branch {
        filter_candidate_repos_by_branch(ws, Some(sp), branch_opt).ok()?
    } else if let (Some(hint), _) = parse_branch_repo_and_name(branch) {
        let all = discover_candidate_repos(ws);
        let matched: Vec<CandidateRepo> = all
            .into_iter()
            .filter(|c| candidate_matches_repo_hint(ws, c, &hint))
            .collect();
        if matched.is_empty() {
            return None;
        }
        matched
    } else {
        discover_candidate_repos(ws)
    };

    let sha_opt = head_sha.map(str::trim).filter(|s| !s.is_empty());

    // Priority 1: repository that locally owns `head_sha`.
    if let Some(sha) = sha_opt {
        for cand in &repos {
            if let Some(full) = local_commit_matching_sha(&cand.repo_dir, sha) {
                let remote = parsed_branch
                    .as_ref()
                    .and_then(|sp| resolve_repo_remote_and_branch(&cand.repo_dir, sp).0)
                    .or_else(|| git_resolve_repo_remote(&cand.repo_dir, None, None));
                let base_commit = resolve_local_base_commit(
                    ws,
                    cand,
                    base_branch,
                    remote.as_deref(),
                    Some(&full),
                );
                return Some(LocalRepoContext {
                    repo_dir: cand.repo_dir.clone(),
                    base_commit,
                    canonical_head: Some(full),
                });
            }
        }
    }

    // Priority 2: repository that has a local/tracking ref for `branch`.
    if let Some(ref sp) = parsed_branch {
        for cand in &repos {
            if repo_has_local_branch_ref(&cand.repo_dir, sp) {
                let remote = resolve_repo_remote_and_branch(&cand.repo_dir, sp).0;
                let base_commit = resolve_local_base_commit(
                    ws,
                    cand,
                    base_branch,
                    remote.as_deref(),
                    None,
                );
                return Some(LocalRepoContext {
                    repo_dir: cand.repo_dir.clone(),
                    base_commit,
                    canonical_head: None,
                });
            }
        }
    }

    // Priority 3: unambiguous repo qualifier matched exactly one candidate repo.
    if repos.len() == 1 {
        let cand = &repos[0];
        let remote = git_resolve_repo_remote(&cand.repo_dir, None, None);
        let base_commit = resolve_local_base_commit(
            ws,
            cand,
            base_branch,
            remote.as_deref(),
            None,
        );
        return Some(LocalRepoContext {
            repo_dir: cand.repo_dir.clone(),
            base_commit,
            canonical_head: None,
        });
    }

    None
}

/// Best-effort local-only resolution of `sha` to `(repo_dir, full_40_hex_sha)` in candidate repos.
pub(crate) fn resolve_local_commit_in_workspace(
    ws: &Workspace,
    branch: Option<&str>,
    sha: &str,
) -> Option<(PathBuf, String)> {
    let sha = sha.trim();
    if !is_hex_sha_like(sha) {
        return None;
    }
    let branch_opt = branch.map(str::trim).filter(|s| !s.is_empty());
    let parsed_branch = branch_opt.and_then(|raw| parse_branch_spec(raw).ok());
    let repos = if let Some(ref sp) = parsed_branch {
        filter_candidate_repos_by_branch(ws, Some(sp), branch_opt).ok()?
    } else if let Some(raw) = branch_opt {
        if let (Some(hint), _) = parse_branch_repo_and_name(raw) {
            let matched: Vec<CandidateRepo> = discover_candidate_repos(ws)
                .into_iter()
                .filter(|c| candidate_matches_repo_hint(ws, c, &hint))
                .collect();
            if matched.is_empty() {
                return None;
            }
            matched
        } else {
            discover_candidate_repos(ws)
        }
    } else {
        discover_candidate_repos(ws)
    };
    for cand in &repos {
        if let Some(full) = local_commit_matching_sha(&cand.repo_dir, sha) {
            return Some((cand.repo_dir.clone(), full));
        }
    }
    None
}

/// Returns true when `sha` does NOT exist in `target_repo` but DOES exist in a different
/// workspace repository (main repo, submodule, or `[ocr].extra_repos`).
pub(crate) fn commit_belongs_exclusively_to_other_repo(
    ws: &Workspace,
    target_repo: &Path,
    sha: &str,
) -> bool {
    let sha = sha.trim();
    if !is_hex_sha_like(sha) {
        return false;
    }
    if local_commit_matching_sha(target_repo, sha).is_some() {
        return false;
    }
    let target_canon = fs::canonicalize(target_repo).unwrap_or_else(|_| target_repo.to_path_buf());
    for cand in discover_candidate_repos(ws) {
        let cand_canon = fs::canonicalize(&cand.repo_dir).unwrap_or_else(|_| cand.repo_dir.clone());
        if cand_canon == target_canon {
            continue;
        }
        if local_commit_matching_sha(&cand.repo_dir, sha).is_some() {
            return true;
        }
    }
    false
}

/// Check whether `target_repo` matches an explicit `<repo>:` qualifier from a review branch.
pub(crate) fn repo_dir_matches_hint(ws: &Workspace, target_repo: &Path, hint: &str) -> bool {
    let target_canon = fs::canonicalize(target_repo).unwrap_or_else(|_| target_repo.to_path_buf());
    for cand in discover_candidate_repos(ws) {
        let cand_canon = fs::canonicalize(&cand.repo_dir).unwrap_or_else(|_| cand.repo_dir.clone());
        if cand_canon == target_canon {
            return candidate_matches_repo_hint(ws, &cand, hint);
        }
    }
    false
}

pub(crate) fn resolve_commit_in_repo(repo: &Path, rev: &str) -> Option<String> {
    local_commit_matching_sha(repo, rev)
}

pub(crate) fn is_ambiguous_hex_prefix_in_repo(repo: &Path, short_hex: &str) -> bool {
    let s = short_hex.trim();
    if !(4..40).contains(&s.len()) || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    let Ok(out) = Command::new("git")
        .args([
            "-C",
            &repo.to_string_lossy(),
            "rev-parse",
            "--verify",
            &format!("{s}^{{commit}}"),
        ])
        .stdin(Stdio::null())
        .output()
    else {
        return false;
    };
    if out.status.success() {
        return false;
    }
    String::from_utf8_lossy(&out.stderr)
        .to_ascii_lowercase()
        .contains("ambiguous")
}

pub(crate) fn git_commit_is_ancestor(repo: &Path, ancestor: &str, descendant: &str) -> bool {
    git_is_ancestor(repo, ancestor, descendant)
}

pub(crate) fn git_commit_merge_base(repo: &Path, a: &str, b: &str) -> Option<String> {
    git_merge_base(repo, a, b)
}

pub(crate) fn git_commit_tree(repo: &Path, rev: &str) -> Option<String> {
    let out = Command::new("git")
        .args([
            "-C",
            &repo.to_string_lossy(),
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{rev}^{{tree}}"),
        ])
        .stdin(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let tree = String::from_utf8_lossy(&out.stdout).trim().to_string();
    is_strict_commit_sha40(&tree).then(|| tree.to_ascii_lowercase())
}

/// Compute a deterministic, whitespace-preserving, file-order-independent patch-id for the
/// commit range `from..to` via `git diff-tree -r -p ... | git patch-id --verbatim`.
/// Returns `None` on empty diffs or any git subprocess failure (fail closed).
pub(crate) fn git_range_patch_id_verbatim(repo: &Path, from: &str, to: &str) -> Option<String> {
    if !is_strict_commit_sha40(from) || !is_strict_commit_sha40(to) {
        return None;
    }
    let mut diff_child = Command::new("git")
        .args([
            "-C",
            &repo.to_string_lossy(),
            "diff-tree",
            "-r",
            "-p",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--binary",
            "--no-color",
            "--submodule=short",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--diff-algorithm=myers",
            from,
            to,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let diff_stdout = diff_child.stdout.take()?;
    let patch_id_child = match Command::new("git")
        .args(["patch-id", "--verbatim"])
        .stdin(Stdio::from(diff_stdout))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(_) => {
            let _ = diff_child.kill();
            let _ = diff_child.wait();
            return None;
        }
    };
    let patch_out = patch_id_child.wait_with_output().ok();
    let diff_status = diff_child.wait().ok();
    let (Some(patch_out), Some(diff_status)) = (patch_out, diff_status) else {
        return None;
    };
    if !diff_status.success() || !patch_out.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&patch_out.stdout);
    let pid = stdout.split_whitespace().next()?.trim();
    is_strict_commit_sha40(pid).then(|| pid.to_ascii_lowercase())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RebaseEquivalence {
    IdenticalTree,
    PatchIdEquivalent,
}

impl RebaseEquivalence {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::IdenticalTree => "same-tree",
            Self::PatchIdEquivalent => "patch-id",
        }
    }
}

/// Explicit git-verified rebase-only equivalence rule between an approved commit `reviewed_sha`
/// and a moved merge commit `merge_sha` relative to `base_commit` in `repo`:
///
/// 1. Both commits must resolve locally in `repo`, be distinct, and share valid merge-bases
///    `mb_old = merge-base(base_commit, reviewed_sha)` and `mb_new = merge-base(base_commit, merge_sha)`.
/// 2. **Identical-tree rule** (amend / squash / no-op base move):
///    `tree(reviewed_sha) == tree(merge_sha)` AND `tree(mb_old) == tree(mb_new)`.
///    (Requiring equal merge-base trees prevents a commit on a newer base from reverting base
///    changes back to `tree(reviewed_sha)`.)
/// 3. **Patch-ID rebase rule** (clean rebase or clean back-merge onto a newer base):
///    `is_ancestor(mb_old, mb_new)` (base moved forward or stayed equal),
///    `mb_old != reviewed_sha` and `mb_new != merge_sha` (both are non-empty branch diffs),
///    AND `git_range_patch_id_verbatim(mb_old, reviewed_sha) == git_range_patch_id_verbatim(mb_new, merge_sha)`.
///    `--verbatim` (which implies `--stable`) ignores hunk line numbers, index hashes, and file
///    order while preserving whitespace/indentation, binary patches, file modes, submodule pointers,
///    and `-U3` hunk context; any code, whitespace, mode, binary, or near-conflict edit fails closed.
pub(crate) fn check_rebase_only_equivalence(
    repo: &Path,
    base_commit: &str,
    reviewed_sha: &str,
    merge_sha: &str,
) -> Option<RebaseEquivalence> {
    let r_full = git_rev_parse_commit(repo, reviewed_sha)?;
    let m_full = git_rev_parse_commit(repo, merge_sha)?;
    if r_full == m_full {
        return None;
    }
    let mb_old = git_merge_base(repo, base_commit, &r_full)?;
    let mb_new = git_merge_base(repo, base_commit, &m_full)?;

    if let (Some(r_tree), Some(m_tree), Some(mb_old_tree), Some(mb_new_tree)) = (
        git_commit_tree(repo, &r_full),
        git_commit_tree(repo, &m_full),
        git_commit_tree(repo, &mb_old),
        git_commit_tree(repo, &mb_new),
    ) {
        if r_tree == m_tree && mb_old_tree == mb_new_tree {
            return Some(RebaseEquivalence::IdenticalTree);
        }
    }

    if !git_is_ancestor(repo, &mb_old, &mb_new) {
        return None;
    }
    if mb_old == r_full || mb_new == m_full {
        return None;
    }
    let old_pid = git_range_patch_id_verbatim(repo, &mb_old, &r_full)?;
    let new_pid = git_range_patch_id_verbatim(repo, &mb_new, &m_full)?;
    (old_pid == new_pid).then_some(RebaseEquivalence::PatchIdEquivalent)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GitFetchOutcome {
    NoRemote,
    Fetched { remote: String },
    RefNotFound { remote: String, detail: String },
    Failed { remote: String, detail: String },
}

fn is_git_remote_ref_not_found(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("couldn't find remote ref")
        || lower.contains("no such remote ref")
        || lower.contains("remote ref does not exist")
        || lower.contains("not our ref")
        || lower.contains("unadvertised object")
}

fn is_git_ref_lock_race(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("incorrect old value provided")
        || lower.contains("cannot lock ref")
        || (lower.contains(".lock") && lower.contains("file exists"))
        || lower.contains("another git process seems to be running")
}

fn format_fetch_timeout_detail(total_budget: Duration) -> String {
    format!(
        "git fetch timed out after {}s total budget (pass --branch <repo>:<branch>, e.g. third_party/sparkinfer:<branch>, to target the owning repo directly)",
        total_budget.as_secs().max(1)
    )
}

fn run_git_fetch_refspec_bounded(
    repo: &Path,
    remote: &str,
    extra_args: &[&str],
    refspec: &str,
    deadline: Instant,
    total_budget: Duration,
) -> GitFetchOutcome {
    const MAX_LOCK_RETRIES: usize = 4;
    for attempt in 0..=MAX_LOCK_RETRIES {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return GitFetchOutcome::Failed {
                remote: remote.to_string(),
                detail: format_fetch_timeout_detail(total_budget),
            };
        };
        if remaining.is_zero() {
            return GitFetchOutcome::Failed {
                remote: remote.to_string(),
                detail: format_fetch_timeout_detail(total_budget),
            };
        }

        let mut cmd = Command::new("git");
        cmd.args([
            "-C",
            &repo.to_string_lossy(),
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-recurse-submodules",
            "--no-write-fetch-head",
            "--no-auto-maintenance",
        ])
        .args(extra_args)
        .args([remote, refspec])
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .env("SSH_ASKPASS_REQUIRE", "never")
        .env_remove("GIT_ASKPASS")
        .env_remove("SSH_ASKPASS")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        let child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                return GitFetchOutcome::Failed {
                    remote: remote.to_string(),
                    detail: format!("failed to spawn git fetch: {e}"),
                };
            }
        };
        let pgid = child.id() as i32;
        match crate::jobs::wait_child_with_output_bounded_inner(
            child,
            pgid,
            deadline,
            Duration::from_millis(50),
            Duration::from_millis(25),
            Some(64 * 1024),
            None,
            true,
            false,
        ) {
            crate::jobs::BoundedSshOutcome::Output(out) => {
                if out.status.success() {
                    return GitFetchOutcome::Fetched {
                        remote: remote.to_string(),
                    };
                }
                let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                let detail = if stderr.is_empty() {
                    format!("git fetch exited with status {:?}", out.status.code())
                } else {
                    truncate_line(&stderr, 240)
                };
                if is_git_remote_ref_not_found(&stderr) {
                    return GitFetchOutcome::RefNotFound {
                        remote: remote.to_string(),
                        detail,
                    };
                }
                if is_git_ref_lock_race(&stderr) && attempt < MAX_LOCK_RETRIES {
                    // Stagger concurrent fetchers slightly so parallel updates settle cleanly.
                    let jitter_ms = (((&attempt as *const usize as usize) >> 4) as u64) % 40;
                    let backoff = Duration::from_millis(25 * (attempt as u64 + 1) + jitter_ms);
                    if let Some(rem_after) = deadline.checked_duration_since(Instant::now()) {
                        if rem_after > backoff {
                            std::thread::sleep(backoff);
                            continue;
                        }
                    }
                }
                return GitFetchOutcome::Failed {
                    remote: remote.to_string(),
                    detail,
                };
            }
            crate::jobs::BoundedSshOutcome::TimedOut => {
                return GitFetchOutcome::Failed {
                    remote: remote.to_string(),
                    detail: format_fetch_timeout_detail(total_budget),
                };
            }
            crate::jobs::BoundedSshOutcome::Interrupted(_) => {
                return GitFetchOutcome::Failed {
                    remote: remote.to_string(),
                    detail: "git fetch interrupted".to_string(),
                };
            }
            crate::jobs::BoundedSshOutcome::OutputExceeded { .. } => {
                return GitFetchOutcome::Failed {
                    remote: remote.to_string(),
                    detail: "git fetch output exceeded limit".to_string(),
                };
            }
            crate::jobs::BoundedSshOutcome::SpawnFailed(msg) => {
                return GitFetchOutcome::Failed {
                    remote: remote.to_string(),
                    detail: format!("failed to spawn git fetch: {msg}"),
                };
            }
        }
    }
    GitFetchOutcome::Failed {
        remote: remote.to_string(),
        detail: "git fetch ref-lock retry budget exhausted".to_string(),
    }
}

fn git_fetch_branch_bounded(
    repo: &Path,
    remote: Option<&str>,
    branch: &str,
    deadline: Instant,
    total_budget: Duration,
) -> GitFetchOutcome {
    let Some(r) = remote else {
        return GitFetchOutcome::NoRemote;
    };
    let refspec = format!("+refs/heads/{branch}:refs/remotes/{r}/{branch}");
    run_git_fetch_refspec_bounded(repo, r, &[], &refspec, deadline, total_budget)
}

fn git_fetch_sha_bounded(
    repo: &Path,
    remote: Option<&str>,
    sha40: &str,
    deadline: Instant,
    total_budget: Duration,
) -> GitFetchOutcome {
    let Some(r) = remote else {
        return GitFetchOutcome::NoRemote;
    };
    run_git_fetch_refspec_bounded(
        repo,
        r,
        &["--refmap="],
        &sha40.to_ascii_lowercase(),
        deadline,
        total_budget,
    )
}

fn git_refresh_base_ref_best_effort(
    repo: &Path,
    remote: &str,
    base_hint: Option<&str>,
    deadline: Instant,
    total_budget: Duration,
) {
    if Instant::now() >= deadline {
        return;
    }
    let mut base_branch = base_hint
        .map(str::trim)
        .filter(|s| !s.is_empty() && is_safe_git_ref_component(s))
        .map(str::to_string);
    if base_branch.is_none() {
        if let Ok(out) = Command::new("git")
            .args([
                "-C",
                &repo.to_string_lossy(),
                "symbolic-ref",
                "--quiet",
                "--short",
                &format!("refs/remotes/{remote}/HEAD"),
            ])
            .stdin(Stdio::null())
            .output()
        {
            if out.status.success() {
                let sym = String::from_utf8_lossy(&out.stdout).trim().to_string();
                let prefix = format!("{remote}/");
                if let Some(br) = sym.strip_prefix(&prefix) {
                    if is_safe_git_ref_component(br) {
                        base_branch = Some(br.to_string());
                    }
                }
            }
        }
    }
    if base_branch.is_none() {
        for cand in ["main", "dev", "master"] {
            if git_rev_parse_commit(repo, &format!("refs/remotes/{remote}/{cand}")).is_some() {
                base_branch = Some(cand.to_string());
                break;
            }
        }
    }
    if let Some(br) = base_branch {
        let _ = git_fetch_branch_bounded(repo, Some(remote), &br, deadline, total_budget);
    }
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
    let want_explicit = rv.base_sha.is_some();
    for r in all {
        if r.id >= rv.id || r.base_sha.is_some() != want_explicit {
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
        } else if !want_explicit && rv.item_id.is_some() && r.item_id == rv.item_id {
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
        if !is_private_ocr_diag_rel(rel) {
            let full = ws.work_dir.join(rel);
            if !is_private_ocr_diag_path(ws, &full) {
                if let Ok(raw) = fs::read_to_string(&full) {
                    hay.push('\n');
                    hay.push_str(&raw);
                }
            }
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

    // Pass 1: clean linear ancestor delta (`curr_mb <= prev_sha < head_sha`).
    // For explicit `--base` reviews, also require `prev.base_sha <= curr_mb` so expanding
    // `--base` backwards never skips newly-included earlier commits.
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
        if let Some(prev_base_hint) = prev.base_sha.as_deref() {
            let Some(prev_base) = git_rev_parse_commit(&target.repo_dir, prev_base_hint) else {
                continue;
            };
            if !git_is_ancestor(&target.repo_dir, &prev_base, &curr_mb) {
                continue;
            }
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
        let prev_mb_opt = if let Some(prev_base_hint) = prev.base_sha.as_deref() {
            git_rev_parse_commit(&target.repo_dir, prev_base_hint)
        } else {
            git_merge_base(&target.repo_dir, base_branch_ref, &prev_sha)
        };
        let Some(prev_mb) = prev_mb_opt else {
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

#[derive(Debug)]
pub(crate) struct GitTargetShaMismatchError(pub String);

impl std::fmt::Display for GitTargetShaMismatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for GitTargetShaMismatchError {}

#[derive(Debug)]
pub(crate) struct GitTargetFetchError(pub String);

impl std::fmt::Display for GitTargetFetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for GitTargetFetchError {}

#[derive(Debug)]
pub(crate) struct UnknownRepoQualifierError(pub String);

impl std::fmt::Display for UnknownRepoQualifierError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UnknownRepoQualifierError {}

fn filter_candidate_repos_by_branch(
    ws: &Workspace,
    parsed_branch: Option<&ParsedBranchSpec>,
    branch_raw: Option<&str>,
) -> Result<Vec<CandidateRepo>> {
    let all_repos = discover_candidate_repos(ws);
    if let Some(hint) = parsed_branch.and_then(|p| p.repo_hint.as_deref()) {
        let matched: Vec<CandidateRepo> = all_repos
            .into_iter()
            .filter(|c| candidate_matches_repo_hint(ws, c, hint))
            .collect();
        if matched.is_empty() {
            return Err(anyhow::Error::new(UnknownRepoQualifierError(format!(
                "unknown repository qualifier '{}' in branch '{}' (not found in main repo, .gitmodules submodules, or [ocr].extra_repos)",
                hint,
                branch_raw.unwrap_or_default()
            ))));
        }
        Ok(matched)
    } else {
        Ok(all_repos)
    }
}

/// Resolve an explicit immutable `--base <base> --sha <head>` commit range.
///
/// - Fast-paths locally when both commits already exist in the same repository.
/// - When either commit is missing locally (e.g., pushed from a task worktree's submodule
///   checkout and not yet fetched in the main workspace), performs a bounded fetch of `--branch`
///   and/or the missing SHA(s) in the matching repository within one shared deadline before
///   running the exact same-repo and ancestry checks.
/// - Intentionally does not require `--branch`'s tip to equal `--sha` because `--base..--sha`
///   pins an explicit historical range. Never substitutes branch tips or default-base heuristics.
pub(crate) fn resolve_exact_git_review_target(
    ws: &Workspace,
    base: &str,
    head: &str,
    branch_raw: Option<&str>,
) -> Result<GitReviewTarget> {
    let deadline = Instant::now() + DEFAULT_GIT_FETCH_TIMEOUT;
    resolve_exact_git_review_target_with_deadline(
        ws,
        base,
        head,
        branch_raw,
        deadline,
        DEFAULT_GIT_FETCH_TIMEOUT,
    )
}

fn resolve_exact_git_review_target_with_deadline(
    ws: &Workspace,
    base: &str,
    head: &str,
    branch_raw: Option<&str>,
    deadline: Instant,
    total_budget: Duration,
) -> Result<GitReviewTarget> {
    // Exact refs follow the same SHA-1 contract as OCR's trusted SHA headers.
    if !is_strict_commit_sha40(base) || !is_strict_commit_sha40(head) {
        bail!("--base and --sha must be full 40-hex commit SHAs");
    }
    let base = base.to_ascii_lowercase();
    let head = head.to_ascii_lowercase();
    if base == head {
        bail!("exact review base and head must be distinct");
    }
    let branch_opt = branch_raw.map(str::trim).filter(|s| !s.is_empty());
    let parsed_branch = match branch_opt {
        Some(raw) => Some(parse_branch_spec(raw)?),
        None => None,
    };
    let repos = filter_candidate_repos_by_branch(ws, parsed_branch.as_ref(), branch_opt)?;

    // Pass 1: fast local check (zero network calls when both commits already exist locally).
    let mut both_local_non_ancestor = false;
    for cand in &repos {
        let repo_dir = &cand.repo_dir;
        // Equality rejects a tag object whose peeled commit is different.
        let has_base = git_rev_parse_commit(repo_dir, &base).as_deref() == Some(base.as_str());
        let has_head = git_rev_parse_commit(repo_dir, &head).as_deref() == Some(head.as_str());
        if has_base && has_head {
            if git_is_ancestor(repo_dir, &base, &head) {
                return Ok(GitReviewTarget {
                    repo_dir: repo_dir.clone(),
                    base_ref: Some(base),
                    head_ref: head,
                    single_commit: None,
                    delta_from_review_id: None,
                    delta_mode: None,
                    extra_excludes: Vec::new(),
                });
            }
            both_local_non_ancestor = true;
        }
    }
    if both_local_non_ancestor {
        bail!("exact review commits must exist locally in the same repository with base an ancestor of head");
    }

    // Pass 2: at least one commit is missing locally -> bounded fetch in the matching repo.
    let ordered = order_candidate_repos(&repos, parsed_branch.as_ref(), &[&base, &head]);

    let mut fetch_failures: Vec<String> = Vec::new();
    for cand in ordered {
        if Instant::now() >= deadline {
            fetch_failures.push(format_fetch_timeout_detail(total_budget));
            break;
        }
        let repo_dir = &cand.repo_dir;
        let repo_label = repo_display_label(ws, cand);
        let (remote_opt, bare_branch_opt) = if let Some(ref sp) = parsed_branch {
            let (rem, br, _) = resolve_repo_remote_and_branch(repo_dir, sp);
            (rem, Some(br))
        } else {
            (git_resolve_repo_remote(repo_dir, None, None), None)
        };
        if remote_opt.is_none() {
            continue;
        }

        let mut remote_failed = false;
        if let Some(ref br) = bare_branch_opt {
            if let GitFetchOutcome::Failed { remote, detail } = git_fetch_branch_bounded(
                repo_dir,
                remote_opt.as_deref(),
                br,
                deadline,
                total_budget,
            ) {
                fetch_failures.push(format!(
                    "failed to fetch branch '{}' from remote '{}' in repo '{}': {}",
                    br, remote, repo_label, detail
                ));
                remote_failed = true;
            }
        }

        let mut has_base = git_rev_parse_commit(repo_dir, &base).as_deref() == Some(base.as_str());
        let mut has_head = git_rev_parse_commit(repo_dir, &head).as_deref() == Some(head.as_str());

        if !has_head && !remote_failed && Instant::now() < deadline {
            if let GitFetchOutcome::Failed { remote, detail } = git_fetch_sha_bounded(
                repo_dir,
                remote_opt.as_deref(),
                &head,
                deadline,
                total_budget,
            ) {
                fetch_failures.push(format!(
                    "failed to fetch commit '{}' from remote '{}' in repo '{}': {}",
                    head, remote, repo_label, detail
                ));
                remote_failed = true;
            }
            has_base = git_rev_parse_commit(repo_dir, &base).as_deref() == Some(base.as_str());
            has_head = git_rev_parse_commit(repo_dir, &head).as_deref() == Some(head.as_str());
        }
        if !has_base && !remote_failed && Instant::now() < deadline {
            if let GitFetchOutcome::Failed { remote, detail } = git_fetch_sha_bounded(
                repo_dir,
                remote_opt.as_deref(),
                &base,
                deadline,
                total_budget,
            ) {
                fetch_failures.push(format!(
                    "failed to fetch commit '{}' from remote '{}' in repo '{}': {}",
                    base, remote, repo_label, detail
                ));
            }
            has_base = git_rev_parse_commit(repo_dir, &base).as_deref() == Some(base.as_str());
            has_head = git_rev_parse_commit(repo_dir, &head).as_deref() == Some(head.as_str());
        }

        if has_base && has_head {
            if git_is_ancestor(repo_dir, &base, &head) {
                return Ok(GitReviewTarget {
                    repo_dir: repo_dir.clone(),
                    base_ref: Some(base),
                    head_ref: head,
                    single_commit: None,
                    delta_from_review_id: None,
                    delta_mode: None,
                    extra_excludes: Vec::new(),
                });
            }
            bail!(
                "exact review base {} is not an ancestor of head {} in repo '{}'",
                base,
                head,
                repo_label
            );
        }
    }

    if let Some(msg) = fetch_failures.into_iter().next() {
        return Err(anyhow::Error::new(GitTargetFetchError(format!(
            "exact review commits {}..{} could not be fetched: {}",
            base, head, msg
        ))));
    }
    bail!("exact review commits must exist locally in the same repository with base an ancestor of head")
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedReviewHead {
    pub repo_dir: PathBuf,
    pub base_hint: Option<String>,
    pub remote: Option<String>,
    pub head_sha: String,
    pub fetched_from_remote: bool,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct PreflightReviewHead {
    pub resolved: Option<ResolvedReviewHead>,
    pub warnings: Vec<String>,
    /// Populated when explicit `--engine peer` degrades an unverified git target (fetch/network
    /// outage, unknown external repo qualifier, or unresolvable target against configured remotes)
    /// so callers can mark BOTH the review record and reviewer mail as unverified.
    pub unverified_reason: Option<String>,
}

enum HeadResolveOutcome {
    Resolved(ResolvedReviewHead),
    NotFound { any_repo_has_remote: bool },
}

fn repo_display_label(ws: &Workspace, cand: &CandidateRepo) -> String {
    if let Some(rel) = cand.rel_path.as_deref() {
        rel.to_string()
    } else if cand.is_main {
        ws.repo_root.display().to_string()
    } else {
        cand.repo_dir.display().to_string()
    }
}

/// Resolve effective `(remote, bare_branch_name, explicit_remote_in_input)` for a candidate repo,
/// handling `<remote>/<branch>` inputs (e.g. `origin/work/foo`) when `<remote>` is a configured
/// remote and not a literal local branch name.
fn resolve_repo_remote_and_branch(
    repo: &Path,
    spec: &ParsedBranchSpec,
) -> (Option<String>, String, bool) {
    if let Some(ref exp_remote) = spec.explicit_remote {
        let remote = git_resolve_repo_remote(repo, Some(&spec.branch_name), Some(exp_remote));
        return (remote, spec.branch_name.clone(), true);
    }
    if let Some((prefix, rest)) = spec.branch_name.split_once('/') {
        if is_safe_git_ref_component(prefix)
            && is_safe_git_ref_component(rest)
            && git_rev_parse_commit(repo, &format!("refs/heads/{}", spec.branch_name)).is_none()
            && git_remote_url(repo, prefix).is_some()
        {
            return (Some(prefix.to_string()), rest.to_string(), true);
        }
    }
    let remote = git_resolve_repo_remote(repo, Some(&spec.branch_name), None);
    (remote, spec.branch_name.clone(), false)
}

fn repo_has_local_branch_ref(repo: &Path, spec: &ParsedBranchSpec) -> bool {
    let (remote, bare_branch, _) = resolve_repo_remote_and_branch(repo, spec);
    if git_rev_parse_commit(repo, &format!("refs/heads/{bare_branch}")).is_some() {
        return true;
    }
    if let Some(r) = remote.as_deref() {
        if git_rev_parse_commit(repo, &format!("refs/remotes/{r}/{bare_branch}")).is_some() {
            return true;
        }
    }
    git_rev_parse_commit(repo, &format!("refs/remotes/origin/{bare_branch}")).is_some()
}

fn local_commit_matching_sha(repo: &Path, sha: &str) -> Option<String> {
    if !is_hex_sha_like(sha) {
        return None;
    }
    git_rev_parse_commit(repo, sha).filter(|parsed| sha_matches_expected(parsed, sha))
}

/// Order candidate repositories by locality signal:
/// - Tier 0: repos already holding any of `priority_shas` locally (I5),
/// - Tier 1: repos that already know `parsed_branch` locally (local or remote-tracking ref),
/// - Tier 2: remaining candidate repos in discovery order.
fn order_candidate_repos<'a>(
    repos: &'a [CandidateRepo],
    parsed_branch: Option<&ParsedBranchSpec>,
    priority_shas: &[&str],
) -> Vec<&'a CandidateRepo> {
    let mut tier_sha = Vec::new();
    let mut tier_branch = Vec::new();
    let mut tier_rest = Vec::new();
    for cand in repos {
        if priority_shas
            .iter()
            .any(|sha| local_commit_matching_sha(&cand.repo_dir, sha).is_some())
        {
            tier_sha.push(cand);
        } else if parsed_branch.is_some_and(|sp| repo_has_local_branch_ref(&cand.repo_dir, sp)) {
            tier_branch.push(cand);
        } else {
            tier_rest.push(cand);
        }
    }
    tier_sha
        .into_iter()
        .chain(tier_branch)
        .chain(tier_rest)
        .collect()
}

fn find_local_commit_in_repos(
    repos: &[CandidateRepo],
    parsed_branch: Option<&ParsedBranchSpec>,
    sha: &str,
    any_repo_has_remote: Option<&mut bool>,
) -> Option<ResolvedReviewHead> {
    let mut any_rem = false;
    let mut found = None;
    for cand in repos {
        let remote_opt = if let Some(sp) = parsed_branch {
            resolve_repo_remote_and_branch(&cand.repo_dir, sp).0
        } else {
            git_resolve_repo_remote(&cand.repo_dir, None, None)
        };
        if remote_opt.is_some() {
            any_rem = true;
        }
        if let Some(parsed) = local_commit_matching_sha(&cand.repo_dir, sha) {
            found = Some(ResolvedReviewHead {
                repo_dir: cand.repo_dir.clone(),
                base_hint: cand.base_hint.clone(),
                remote: remote_opt,
                head_sha: parsed,
                fetched_from_remote: false,
                warnings: Vec::new(),
            });
            break;
        }
    }
    if let Some(flag) = any_repo_has_remote {
        *flag |= any_rem;
    }
    found
}

#[allow(clippy::too_many_arguments)]
fn fetch_sha_in_ordered_repos(
    ws: &Workspace,
    ordered_repos: &[&CandidateRepo],
    sha: &str,
    deadline: Instant,
    total_budget: Duration,
    skip_fetch_repos: &HashSet<PathBuf>,
    any_repo_has_remote: Option<&mut bool>,
    fetch_failures: &mut Vec<String>,
) -> Option<ResolvedReviewHead> {
    if !is_strict_commit_sha40(sha) {
        return None;
    }
    let mut any_rem = false;
    let mut found = None;
    for cand in ordered_repos {
        if skip_fetch_repos.contains(&cand.repo_dir) {
            continue;
        }
        if Instant::now() >= deadline {
            fetch_failures.push(format_fetch_timeout_detail(total_budget));
            break;
        }
        let repo = &cand.repo_dir;
        let repo_label = repo_display_label(ws, cand);
        let remote_opt = git_resolve_repo_remote(repo, None, None);
        if remote_opt.is_some() {
            any_rem = true;
        }
        match git_fetch_sha_bounded(repo, remote_opt.as_deref(), sha, deadline, total_budget) {
            GitFetchOutcome::Fetched { .. } => {
                if let Some(parsed) = local_commit_matching_sha(repo, sha) {
                    found = Some(ResolvedReviewHead {
                        repo_dir: repo.clone(),
                        base_hint: cand.base_hint.clone(),
                        remote: remote_opt,
                        head_sha: parsed,
                        fetched_from_remote: true,
                        warnings: Vec::new(),
                    });
                    break;
                }
            }
            GitFetchOutcome::Failed { remote, detail } => {
                fetch_failures.push(format!(
                    "failed to fetch commit '{}' from remote '{}' in repo '{}': {}",
                    sha, remote, repo_label, detail
                ));
            }
            GitFetchOutcome::NoRemote | GitFetchOutcome::RefNotFound { .. } => {}
        }
    }
    if let Some(flag) = any_repo_has_remote {
        *flag |= any_rem;
    }
    found
}

/// Request-time branch/SHA resolution:
/// - Fetches the target branch in the owning repo (one shared wall-clock deadline).
/// - Without `--sha`: refuses unpushed local-ahead/diverged commits (I1), and stops immediately
///   if a repo knowing the branch fails to fetch or sees a deleted remote ref (I2).
/// - With `--sha`: checks local SHA owners before unrelated dead remotes (I5), accepts a matching
///   stale tracking ref when the remote branch was deleted (I3), and fails closed on genuine SHA
///   mismatch while distinguishing network/fetch errors from SHA mismatches (N4).
fn resolve_review_head_for_request(
    ws: &Workspace,
    branch_raw: Option<&str>,
    sha_raw: Option<&str>,
    deadline: Instant,
    total_budget: Duration,
) -> Result<HeadResolveOutcome> {
    let branch_opt = branch_raw.map(str::trim).filter(|s| !s.is_empty());
    let sha_opt = sha_raw.map(str::trim).filter(|s| !s.is_empty());
    if branch_opt.is_none() && sha_opt.is_none() {
        bail!("review has neither branch nor head SHA");
    }

    let parsed_branch = match branch_opt {
        Some(raw) => Some(parse_branch_spec(raw)?),
        None => None,
    };

    if let Some(exp) = sha_opt {
        if !is_hex_sha_like(exp) {
            return Err(anyhow::Error::new(GitTargetShaMismatchError(format!(
                "invalid requested commit SHA '{}' (expected 4-40 hex characters)",
                exp
            ))));
        }
    }

    let repos = filter_candidate_repos_by_branch(ws, parsed_branch.as_ref(), branch_opt)?;

    let mut any_repo_has_remote = false;
    let mut known_branch_fetch_failures: Vec<String> = Vec::new();
    let mut sha_mismatches: Vec<String> = Vec::new();
    let mut fetch_failures: Vec<String> = Vec::new();
    let mut failed_repos: HashSet<PathBuf> = HashSet::new();

    // Branch-driven resolution (with optional expected SHA verification).
    if let Some(ref spec) = parsed_branch {
        let priority_shas: Vec<&str> = sha_opt.into_iter().collect();
        let ordered = order_candidate_repos(&repos, Some(spec), &priority_shas);

        for cand in ordered {
            let repo = &cand.repo_dir;
            let local_sha_match = sha_opt.and_then(|exp| local_commit_matching_sha(repo, exp));
            let repo_label = repo_display_label(ws, cand);
            let (remote_opt, bare_branch, explicit_remote_in_input) =
                resolve_repo_remote_and_branch(repo, spec);
            if remote_opt.is_some() {
                any_repo_has_remote = true;
            }

            let fetch_outcome = git_fetch_branch_bounded(
                repo,
                remote_opt.as_deref(),
                &bare_branch,
                deadline,
                total_budget,
            );

            let remote_ref_sha = remote_opt.as_deref().and_then(|r| {
                git_rev_parse_commit(repo, &format!("refs/remotes/{r}/{bare_branch}"))
            });
            let local_ref_sha = git_rev_parse_commit(repo, &format!("refs/heads/{bare_branch}"));
            let has_local_branch_ref = remote_ref_sha.is_some() || local_ref_sha.is_some();

            let (resolved_branch_sha, fetched_from_remote): (Option<String>, bool) =
                match fetch_outcome {
                    GitFetchOutcome::Fetched { ref remote } => {
                        // I1 + R2-N3: without `--sha`, never silently leave out unpushed local
                        // commits (or ignore a stale local branch after a force-push elsewhere);
                        // distinguish strictly ahead from diverged with actionable guidance.
                        if sha_opt.is_none() && !explicit_remote_in_input {
                            if let (Some(loc), Some(rem)) =
                                (local_ref_sha.as_deref(), remote_ref_sha.as_deref())
                            {
                                if loc != rem && !git_is_ancestor(repo, loc, rem) {
                                    if git_is_ancestor(repo, rem, loc) {
                                        bail!(
                                            "local branch '{}' ({}) in repo '{}' is ahead of '{}/{}' ({}) (unpushed local commits); push first or pass --sha {}",
                                            bare_branch,
                                            loc,
                                            repo_label,
                                            remote,
                                            bare_branch,
                                            rem,
                                            rem
                                        );
                                    }
                                    bail!(
                                        "local branch '{}' ({}) in repo '{}' is not an ancestor of and has diverged from '{}/{}' ({}) (unpushed local commits or stale local branch after force-push); pass --sha {} to review the remote tip, or push/reset the local branch",
                                        bare_branch,
                                        loc,
                                        repo_label,
                                        remote,
                                        bare_branch,
                                        rem,
                                        rem
                                    );
                                }
                            }
                        }
                        // Prefer the freshly fetched remote-tracking ref when local is behind/equal.
                        (remote_ref_sha.clone().or(local_ref_sha.clone()), true)
                    }
                    GitFetchOutcome::NoRemote => {
                        let sha = if let Some(exp_rem) = spec.explicit_remote.as_deref() {
                            git_rev_parse_commit(
                                repo,
                                &format!("refs/remotes/{exp_rem}/{bare_branch}"),
                            )
                        } else {
                            local_ref_sha.clone().or_else(|| {
                                git_rev_parse_commit(
                                    repo,
                                    &format!("refs/remotes/origin/{bare_branch}"),
                                )
                            })
                        };
                        if sha.is_some() {
                            (sha, false)
                        } else if let Some(local_commit) = local_sha_match {
                            // Branch label absent in this remote-less repo, but the exact `--sha`
                            // commit exists here.
                            return Ok(HeadResolveOutcome::Resolved(ResolvedReviewHead {
                                repo_dir: repo.clone(),
                                base_hint: cand.base_hint.clone(),
                                remote: remote_opt,
                                head_sha: local_commit,
                                fetched_from_remote: false,
                                warnings: Vec::new(),
                            }));
                        } else {
                            (None, false)
                        }
                    }
                    GitFetchOutcome::RefNotFound { ref remote, .. } => {
                        if !explicit_remote_in_input && local_ref_sha.is_some() {
                            // Local-only unpushed branch not present on remote.
                            (local_ref_sha.clone(), false)
                        } else if let Some(stale_sha) = remote_ref_sha.clone() {
                            if let Some(exp) = sha_opt {
                                // I3 + R3-N2: remote branch deleted. Accept cleanly if the stale
                                // tracking ref matches `--sha`, or if `--sha` already resolves
                                // locally in this repo as a descendant of the older stale tracking
                                // ref (e.g. a later commit landed and the remote branch was
                                // deleted before this checkout refreshed the tracking ref).
                                if sha_matches_in_repo(repo, &stale_sha, exp) {
                                    (Some(stale_sha), false)
                                } else if let Some(local_commit) = local_sha_match
                                    .as_deref()
                                    .filter(|c| git_is_ancestor(repo, &stale_sha, c))
                                {
                                    (Some(local_commit.to_string()), false)
                                } else {
                                    let rebased_hint = if local_sha_match.is_some() {
                                        format!(" (if the branch was rebased before landing, omit --branch and pass --sha {exp})")
                                    } else {
                                        String::new()
                                    };
                                    sha_mismatches.push(format!(
                                        "resolved stale tracking ref {} for branch '{}' in repo '{}' (not found on remote '{}') does not match requested SHA '{}'{}",
                                        stale_sha, spec.raw, repo_label, remote, exp, rebased_hint
                                    ));
                                    (None, false)
                                }
                            } else {
                                // I2: stop resolution immediately rather than falling through to
                                // a same-named branch in another repo (hard failure even under --engine peer).
                                bail!(
                                    "branch '{}' not found on remote '{}' for repo '{}' (only stale local tracking ref {} exists); pass --sha {} if you want to review that commit",
                                    bare_branch,
                                    remote,
                                    repo_label,
                                    stale_sha,
                                    stale_sha
                                );
                            }
                        } else if let Some(local_commit) = local_sha_match {
                            // I5: unknown/deleted branch label, yet the exact `--sha` commit is
                            // already present locally in this repo; resolve without probing dead remotes.
                            return Ok(HeadResolveOutcome::Resolved(ResolvedReviewHead {
                                repo_dir: repo.clone(),
                                base_hint: cand.base_hint.clone(),
                                remote: remote_opt,
                                head_sha: local_commit,
                                fetched_from_remote: false,
                                warnings: Vec::new(),
                            }));
                        } else {
                            // Unrelated repo that doesn't have this branch locally or on remote.
                            continue;
                        }
                    }
                    GitFetchOutcome::Failed {
                        ref remote,
                        ref detail,
                    } => {
                        failed_repos.insert(repo.clone());
                        let msg = format!(
                            "failed to fetch branch '{}' from remote '{}' in repo '{}': {}",
                            bare_branch, remote, repo_label, detail
                        );
                        if let Some(exp) = sha_opt {
                            let matched_local = remote_ref_sha
                                .as_deref()
                                .filter(|s| sha_matches_in_repo(repo, s, exp))
                                .or_else(|| {
                                    local_ref_sha
                                        .as_deref()
                                        .filter(|s| sha_matches_in_repo(repo, s, exp))
                                })
                                .map(str::to_string);
                            if let Some(matched) = matched_local {
                                // Exact cryptographic SHA match already present locally.
                                (Some(matched), false)
                            } else if !has_local_branch_ref {
                                if let Some(local_commit) = local_sha_match {
                                    // I5: unknown branch label, exact `--sha` commit already present locally.
                                    return Ok(HeadResolveOutcome::Resolved(ResolvedReviewHead {
                                        repo_dir: repo.clone(),
                                        base_hint: cand.base_hint.clone(),
                                        remote: remote_opt,
                                        head_sha: local_commit,
                                        fetched_from_remote: false,
                                        warnings: Vec::new(),
                                    }));
                                }
                                if spec.repo_hint.is_some() {
                                    known_branch_fetch_failures.push(msg);
                                } else {
                                    fetch_failures.push(msg);
                                }
                                continue;
                            } else {
                                // N4: remote fetch failed while local ref is stale/different —
                                // classify as fetch failure, NEVER as `GitTargetShaMismatchError`
                                // (even if another repo has a same-named branch at a different SHA).
                                let loc = remote_ref_sha
                                    .as_deref()
                                    .or(local_ref_sha.as_deref())
                                    .unwrap_or("-");
                                known_branch_fetch_failures.push(format!(
                                    "{msg} (local ref is at {loc}, could not verify requested SHA '{exp}' against remote)"
                                ));
                                (None, false)
                            }
                        } else if has_local_branch_ref || spec.repo_hint.is_some() {
                            // I2: this repo already knows the branch locally (or was explicitly named);
                            // stop immediately rather than falling through to another repo.
                            return Err(anyhow::Error::new(GitTargetFetchError(msg)));
                        } else {
                            fetch_failures.push(msg);
                            continue;
                        }
                    }
                };

            let Some(head_sha) = resolved_branch_sha else {
                continue;
            };

            if let Some(exp) = sha_opt {
                if !sha_matches_in_repo(repo, &head_sha, exp) {
                    let local_hint = local_ref_sha
                        .as_deref()
                        .filter(|loc| *loc != head_sha && sha_matches_in_repo(repo, loc, exp))
                        .map(|loc| format!(" (local branch is at {loc}; push first)"))
                        .unwrap_or_default();
                    sha_mismatches.push(format!(
                        "resolved commit {} for branch '{}' in repo '{}' does not match requested SHA '{}'{}",
                        head_sha, spec.raw, repo_label, exp, local_hint
                    ));
                    continue;
                }
            }

            // R2-N1: if an earlier candidate repo (e.g. main repo) did not know the branch locally
            // and its fetch failed before resolution succeeded in this repo, surface a clear warning
            // naming both the failed repo and the chosen `<repo>:<branch>`.
            let mut warnings = Vec::new();
            if !fetch_failures.is_empty() && sha_opt.is_none() {
                warnings.push(format!(
                    "Resolved branch via '{}:{}' ({}) after fetch failed in another repo ({}); pass --branch <repo>:<branch> if another repo was intended.",
                    repo_label,
                    bare_branch,
                    head_sha,
                    fetch_failures.join("; ")
                ));
            }

            return Ok(HeadResolveOutcome::Resolved(ResolvedReviewHead {
                repo_dir: repo.clone(),
                base_hint: cand.base_hint.clone(),
                remote: remote_opt,
                head_sha,
                fetched_from_remote,
                warnings,
            }));
        }

        // If no repository had a conflicting branch ref (e.g., branch label deleted on remote)
        // and `--sha` is a full 40-hex commit not yet fetched locally, try bounded fetch-by-SHA
        // within the remaining shared deadline.
        if sha_mismatches.is_empty() {
            if let Some(exp) = sha_opt {
                if let Some(resolved) = resolve_sha_in_repos(
                    ws,
                    &repos,
                    exp,
                    deadline,
                    total_budget,
                    &failed_repos,
                    &mut any_repo_has_remote,
                    &mut fetch_failures,
                ) {
                    return Ok(HeadResolveOutcome::Resolved(resolved));
                }
            }
        }
    } else if let Some(exp) = sha_opt {
        // SHA-only resolution (no branch specified).
        if let Some(resolved) = resolve_sha_in_repos(
            ws,
            &repos,
            exp,
            deadline,
            total_budget,
            &failed_repos,
            &mut any_repo_has_remote,
            &mut fetch_failures,
        ) {
            return Ok(HeadResolveOutcome::Resolved(resolved));
        }
    }

    if let Some(msg) = known_branch_fetch_failures.into_iter().next() {
        return Err(anyhow::Error::new(GitTargetFetchError(msg)));
    }
    if let Some(msg) = sha_mismatches.into_iter().next() {
        return Err(anyhow::Error::new(GitTargetShaMismatchError(msg)));
    }
    if let Some(msg) = fetch_failures.into_iter().next() {
        return Err(anyhow::Error::new(GitTargetFetchError(msg)));
    }
    Ok(HeadResolveOutcome::NotFound {
        any_repo_has_remote,
    })
}

#[allow(clippy::too_many_arguments)]
fn resolve_sha_in_repos(
    ws: &Workspace,
    repos: &[CandidateRepo],
    exp: &str,
    deadline: Instant,
    total_budget: Duration,
    skip_fetch_repos: &HashSet<PathBuf>,
    any_repo_has_remote: &mut bool,
    fetch_failures: &mut Vec<String>,
) -> Option<ResolvedReviewHead> {
    if let Some(local) = find_local_commit_in_repos(repos, None, exp, Some(any_repo_has_remote)) {
        return Some(local);
    }
    let ordered: Vec<&CandidateRepo> = repos.iter().collect();
    fetch_sha_in_ordered_repos(
        ws,
        &ordered,
        exp,
        deadline,
        total_budget,
        skip_fetch_repos,
        Some(any_repo_has_remote),
        fetch_failures,
    )
}

/// OCR dispatch-time resolution when `rv.head_sha` is already pinned (I3):
/// - Resolves the stored commit object directly locally (`git rev-parse --verify <sha>^{commit}`)
///   without re-checking the moving branch tip, so pushes while queued never invalidate the review.
/// - Fetches only if the pinned commit object is missing locally (within the shared deadline).
/// - Classifies network/fetch outages as `GitTargetFetchError` (`GitTargetUnavailable`), never as
///   `GitTargetShaMismatchError` (N4).
fn resolve_pinned_head_for_dispatch(
    ws: &Workspace,
    branch_raw: Option<&str>,
    sha_raw: &str,
    deadline: Instant,
    total_budget: Duration,
) -> Result<ResolvedReviewHead> {
    let sha = sha_raw.trim();
    if !is_hex_sha_like(sha) {
        return Err(anyhow::Error::new(GitTargetShaMismatchError(format!(
            "invalid stored commit SHA '{}' (expected 4-40 hex characters)",
            sha
        ))));
    }
    let branch_opt = branch_raw.map(str::trim).filter(|s| !s.is_empty());
    let parsed_branch = match branch_opt {
        Some(raw) => Some(parse_branch_spec(raw)?),
        None => None,
    };
    let repos = filter_candidate_repos_by_branch(ws, parsed_branch.as_ref(), branch_opt)?;

    // Pass 1: pinned commit already present locally — zero network calls, never re-check branch tip!
    if let Some(local) = find_local_commit_in_repos(&repos, parsed_branch.as_ref(), sha, None) {
        return Ok(local);
    }

    // Pass 2: pinned commit missing locally -> fetch branch (and/or SHA) within the shared deadline.
    let ordered = order_candidate_repos(&repos, parsed_branch.as_ref(), &[]);

    let mut branch_tips_missing_sha: Vec<String> = Vec::new();
    let mut branch_repo_fetch_failures: Vec<String> = Vec::new();
    let mut other_fetch_failures: Vec<String> = Vec::new();
    let mut failed_repos: HashSet<PathBuf> = HashSet::new();

    if let Some(ref spec) = parsed_branch {
        for cand in &ordered {
            if Instant::now() >= deadline {
                other_fetch_failures.push(format_fetch_timeout_detail(total_budget));
                break;
            }
            let repo = &cand.repo_dir;
            let repo_label = repo_display_label(ws, cand);
            let (remote_opt, bare_branch, _) = resolve_repo_remote_and_branch(repo, spec);
            let knew_branch = repo_has_local_branch_ref(repo, spec);

            let outcome = git_fetch_branch_bounded(
                repo,
                remote_opt.as_deref(),
                &bare_branch,
                deadline,
                total_budget,
            );
            if let Some(parsed) = local_commit_matching_sha(repo, sha) {
                return Ok(ResolvedReviewHead {
                    repo_dir: repo.clone(),
                    base_hint: cand.base_hint.clone(),
                    remote: remote_opt,
                    head_sha: parsed,
                    fetched_from_remote: matches!(outcome, GitFetchOutcome::Fetched { .. }),
                    warnings: Vec::new(),
                });
            }
            match outcome {
                GitFetchOutcome::Fetched { .. } => {
                    let tip = remote_opt
                        .as_deref()
                        .and_then(|r| {
                            git_rev_parse_commit(repo, &format!("refs/remotes/{r}/{bare_branch}"))
                        })
                        .or_else(|| {
                            git_rev_parse_commit(repo, &format!("refs/heads/{bare_branch}"))
                        })
                        .unwrap_or_else(|| "<unknown>".to_string());
                    branch_tips_missing_sha.push(format!(
                        "resolved commit {} for branch '{}' in repo '{}' does not match requested SHA '{}'",
                        tip, spec.raw, repo_label, sha
                    ));
                }
                GitFetchOutcome::Failed { remote, detail } => {
                    failed_repos.insert(repo.clone());
                    let msg = format!(
                        "failed to fetch branch '{}' from remote '{}' in repo '{}': {}",
                        bare_branch, remote, repo_label, detail
                    );
                    if knew_branch || spec.repo_hint.is_some() {
                        branch_repo_fetch_failures.push(msg);
                    } else {
                        other_fetch_failures.push(msg);
                    }
                }
                GitFetchOutcome::NoRemote | GitFetchOutcome::RefNotFound { .. } => {}
            }
        }
    }

    if let Some(resolved) = fetch_sha_in_ordered_repos(
        ws,
        &ordered,
        sha,
        deadline,
        total_budget,
        &failed_repos,
        None,
        &mut other_fetch_failures,
    ) {
        return Ok(resolved);
    }

    if let Some(msg) = branch_repo_fetch_failures.into_iter().next() {
        return Err(anyhow::Error::new(GitTargetFetchError(msg)));
    }
    if let Some(msg) = branch_tips_missing_sha.into_iter().next() {
        return Err(anyhow::Error::new(GitTargetShaMismatchError(msg)));
    }
    if let Some(msg) = other_fetch_failures.into_iter().next() {
        return Err(anyhow::Error::new(GitTargetFetchError(msg)));
    }
    bail!(
        "could not resolve review git target (branch={:?}, sha={:?}) in main repo or submodules",
        branch_opt,
        Some(sha)
    )
}

/// Preflight git fetch + SHA verification invoked by `review::request_review` and
/// `merge enqueue --reviewer` before inserting DB rows.
///
/// - Uses one shared wall-clock deadline across all candidate fetches (I5).
/// - Fails closed on genuine SHA mismatch, unpushed local-ahead/diverged branch without `--sha`
///   (I1), stale deleted tracking ref without `--sha` (I2), and invalid branch ref syntax (N5).
/// - Under explicit `--engine peer`, degrades pure remote network/fetch errors (I5) and
///   unconfigured external repo qualifiers (N3) into warnings + `unverified_reason` so manual
///   peer reviews proceed while clearly informing both the review record and reviewer mail (R2-I2).
/// - Refreshes the resolving repo's default base ref best-effort within the same deadline when a
///   branch was fetched so subsequent OCR dispatch requires zero network fetches.
pub(crate) fn preflight_review_git_head(
    ws: &Workspace,
    branch_raw: Option<&str>,
    sha_raw: Option<&str>,
    engine_pref: &str,
) -> Result<PreflightReviewHead> {
    preflight_review_git_head_with_timeout(
        ws,
        branch_raw,
        sha_raw,
        engine_pref,
        DEFAULT_GIT_FETCH_TIMEOUT,
    )
}

fn preflight_review_git_head_with_timeout(
    ws: &Workspace,
    branch_raw: Option<&str>,
    sha_raw: Option<&str>,
    engine_pref: &str,
    fetch_timeout: Duration,
) -> Result<PreflightReviewHead> {
    let deadline = Instant::now() + fetch_timeout;
    let has_repo_hint = branch_raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_some_and(|b| b.contains(':'));
    match resolve_review_head_for_request(ws, branch_raw, sha_raw, deadline, fetch_timeout) {
        Ok(HeadResolveOutcome::Resolved(resolved)) => {
            if resolved.fetched_from_remote {
                if let Some(ref remote) = resolved.remote {
                    git_refresh_base_ref_best_effort(
                        &resolved.repo_dir,
                        remote,
                        resolved.base_hint.as_deref(),
                        deadline,
                        fetch_timeout,
                    );
                }
            }
            let warnings = resolved.warnings.clone();
            Ok(PreflightReviewHead {
                resolved: Some(resolved),
                warnings,
                unverified_reason: None,
            })
        }
        Ok(HeadResolveOutcome::NotFound {
            any_repo_has_remote,
        }) => {
            if engine_pref == "ocr"
                || has_repo_hint
                || (any_repo_has_remote && engine_pref != "peer")
            {
                bail!(
                    "could not resolve review git target (branch={:?}, sha={:?}) in main repo or submodules",
                    branch_raw,
                    sha_raw
                );
            }
            if engine_pref == "peer" && any_repo_has_remote {
                let reason = format!(
                    "could not resolve review git target (branch={:?}, sha={:?}) in main repo or submodules",
                    branch_raw, sha_raw
                );
                return Ok(PreflightReviewHead {
                    resolved: None,
                    warnings: vec![format!(
                        "Target not verified under --engine peer: {reason}; fetch before reviewing."
                    )],
                    unverified_reason: Some(reason),
                });
            }
            Ok(PreflightReviewHead {
                resolved: None,
                warnings: Vec::new(),
                unverified_reason: None,
            })
        }
        Err(e) => {
            if engine_pref == "peer"
                && (e.downcast_ref::<GitTargetFetchError>().is_some()
                    || e.downcast_ref::<UnknownRepoQualifierError>().is_some())
            {
                let reason = e.to_string();
                Ok(PreflightReviewHead {
                    resolved: None,
                    warnings: vec![format!(
                        "Target not verified under --engine peer: {reason}; fetch before reviewing."
                    )],
                    unverified_reason: Some(reason),
                })
            } else {
                Err(e)
            }
        }
    }
}

/// Resolve which local git repository (main repo or submodule) contains the review's branch/SHA
/// and determine the exact merge-base diff range for `ocr review`.
pub fn resolve_git_review_target(ws: &Workspace, rv: &ReviewRecord) -> Result<GitReviewTarget> {
    resolve_git_review_target_impl(ws, None, rv, DEFAULT_GIT_FETCH_TIMEOUT)
}

pub fn resolve_git_review_target_with_conn(
    ws: &Workspace,
    conn: &Connection,
    rv: &ReviewRecord,
) -> Result<GitReviewTarget> {
    resolve_git_review_target_impl(ws, Some(conn), rv, DEFAULT_GIT_FETCH_TIMEOUT)
}

fn resolve_git_review_target_impl(
    ws: &Workspace,
    conn_opt: Option<&Connection>,
    rv: &ReviewRecord,
    fetch_timeout: Duration,
) -> Result<GitReviewTarget> {
    let deadline = Instant::now() + fetch_timeout;

    if let Some(base) = rv.base_sha.as_deref() {
        if rv.kind != "code" || rv.merge_id.is_some() {
            bail!("invalid explicit review scope");
        }
        let head = rv
            .head_sha
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("explicit review head missing"))?;
        let mut target = resolve_exact_git_review_target_with_deadline(
            ws,
            base,
            head,
            rv.branch.as_deref(),
            deadline,
            fetch_timeout,
        )?;
        if let Some(conn) = conn_opt {
            apply_delta_followup(ws, conn, rv, base, &mut target);
        }
        return Ok(target);
    }

    let branch = rv.branch.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let sha_hint = rv
        .head_sha
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    // I3: when `rv.head_sha` is already pinned, resolve that commit object directly without
    // re-checking the moving branch tip; only fall back to branch resolution when `head_sha` is absent.
    let resolved = if let Some(sha) = sha_hint {
        resolve_pinned_head_for_dispatch(ws, branch, sha, deadline, fetch_timeout)?
    } else {
        match resolve_review_head_for_request(ws, branch, None, deadline, fetch_timeout)? {
            HeadResolveOutcome::Resolved(r) => r,
            HeadResolveOutcome::NotFound { .. } => {
                bail!(
                    "could not resolve review git target (branch={:?}, sha={:?}) in main repo or submodules",
                    branch,
                    sha_hint
                );
            }
        }
    };

    let repo_dir = resolved.repo_dir;
    let head_sha = resolved.head_sha;

    let mut base_ref_opt = git_default_base_ref(
        &repo_dir,
        resolved.base_hint.as_deref(),
        resolved.remote.as_deref(),
    );
    let mut mb_opt = base_ref_opt
        .as_deref()
        .and_then(|b| git_merge_base(&repo_dir, b, &head_sha));

    if let Some(ref remote) = resolved.remote {
        if resolved.fetched_from_remote || base_ref_opt.is_none() || mb_opt.is_none() {
            git_refresh_base_ref_best_effort(
                &repo_dir,
                remote,
                resolved.base_hint.as_deref(),
                deadline,
                fetch_timeout,
            );
            base_ref_opt = git_default_base_ref(
                &repo_dir,
                resolved.base_hint.as_deref(),
                resolved.remote.as_deref(),
            );
            mb_opt = base_ref_opt
                .as_deref()
                .and_then(|b| git_merge_base(&repo_dir, b, &head_sha));
        }
    }

    if let (Some(base_ref), Some(mb)) = (base_ref_opt, mb_opt) {
        if mb != head_sha {
            let mut target = GitReviewTarget {
                repo_dir,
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

    // If head_sha is already on base (e.g. single commit review), review that single commit if parent exists
    if git_rev_parse_commit(&repo_dir, &format!("{head_sha}~1")).is_some() {
        return Ok(GitReviewTarget {
            repo_dir,
            base_ref: None,
            head_ref: head_sha.clone(),
            single_commit: Some(head_sha),
            delta_from_review_id: None,
            delta_mode: None,
            extra_excludes: Vec::new(),
        });
    }

    bail!(
        "could not compute diff range for commit {} (branch={:?}) in repo '{}'",
        head_sha,
        branch,
        repo_dir.display()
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

fn is_strict_commit_sha40(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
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
    // Review #312 [IMPORTANT 1]: strictly validate 40-hex commit SHAs for the fixed header slots
    // (`Head SHA:`, `Commit:`, and SHA endpoints of `Commit Range:`). Valid 40-hex SHAs omit
    // backticks so `sessions::is_git_or_sha_context` preserves them through both header and final
    // redaction passes; shortened/invalid/secret-shaped values in SHA slots are explicitly redacted,
    // and branch names / non-SHA refs / user & peer text remain fully redacted.
    if let Some(s) = &rv.head_sha {
        let st = s.trim();
        if is_strict_commit_sha40(st) {
            header.push_str(&format!("- Head SHA: {st}\n"));
        } else {
            header.push_str("- Head SHA: [REDACTED:invalid_sha]\n");
        }
    }
    if let Some(gt) = git_target {
        if let Some(c) = &gt.single_commit {
            let ct = c.trim();
            if is_strict_commit_sha40(ct) {
                header.push_str(&format!("- Commit: {ct}\n"));
            } else {
                header.push_str("- Commit: [REDACTED:invalid_sha]\n");
            }
        } else if let Some(base) = &gt.base_ref {
            let bt = base.trim();
            let ht = gt.head_ref.trim();
            let base_s = if is_strict_commit_sha40(bt) {
                bt.to_string()
            } else {
                sessions::redact_secrets_for_workspace(ws, bt)
            };
            let head_s = if is_strict_commit_sha40(ht) {
                ht.to_string()
            } else {
                sessions::redact_secrets_for_workspace(ws, ht)
            };
            header.push_str(&format!("- Commit Range: {base_s}..{head_s}\n"));
        }
        match (gt.delta_mode.as_deref(), gt.delta_from_review_id) {
            (Some("ancestor"), Some(prev_id)) => {
                header.push_str(&format!(
                    "- **Delta Review:** Prior Review #{prev_id} already audited through `{}`. This diff covers ONLY the new delta commits `{}..{}`. Focus on verifying prior findings were properly fixed and catching regressions introduced by these delta commits.\n",
                    short_sha(gt.base_ref.as_deref().unwrap_or("?")),
                    short_sha(gt.base_ref.as_deref().unwrap_or("?")),
                    short_sha(&gt.head_ref),
                ));
            }
            (Some("rebase-exclude"), Some(prev_id)) => {
                header.push_str(&format!(
                    "- **Rebased Delta Review:** Prior Review #{prev_id} already audited this branch; {} byte-for-byte unchanged file(s) were skipped. Focus on the changed/flagged files and verify prior findings and rebase interactions.\n",
                    gt.extra_excludes.len(),
                ));
            }
            _ => {}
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
                        // Remove secrets from the whole text before each cut (item #160). The later passes are still needed.
                        truncate_line(&sessions::redact_secrets_for_workspace(ws, &p.summary), 320)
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
                wi.push_str(&truncate_line(&sessions::redact_secrets_for_workspace(ws, item.body.trim()), 2500));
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

fn strip_ansi_control_bidi_and_zero_width(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    // ANSI CSI sequence: ESC [ <params 0x30-0x3F>* <intermediates 0x20-0x2F>* <final 0x40-0x7E>
                    chars.next();
                    for c2 in chars.by_ref() {
                        let b = c2 as u32;
                        if (0x40..=0x7E).contains(&b) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    // ANSI OSC sequence: ESC ] ... (BEL or ESC \). Bound at `\n` (preserving the
                    // newline) or 256 chars so an unterminated OSC sequence never swallows the rest
                    // of the stderr/diagnostic tail (Review #345 Nit 2).
                    chars.next();
                    let mut osc_len = 0usize;
                    while let Some(c2) = chars.next() {
                        if c2 == '\x07' {
                            break;
                        }
                        if c2 == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                        if c2 == '\n' {
                            out.push('\n');
                            break;
                        }
                        osc_len += 1;
                        if osc_len >= 256 {
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
            continue;
        }
        // Strip Unicode bidi marks AND zero-width / invisible formatting characters BEFORE redaction
        // so tokens split by invisible characters rejoin and get redacted cleanly (Review #302 I2).
        let is_invisible_or_bidi = matches!(
            ch,
            '\u{00AD}'
                | '\u{061C}'
                | '\u{200B}'..='\u{200F}'
                | '\u{202A}'..='\u{202E}'
                | '\u{2060}'..='\u{2069}'
                | '\u{FEFF}'
        );
        if is_invisible_or_bidi {
            continue;
        }
        // Strip \r and other non-printable control chars completely (keep \n and \t).
        if ch.is_control() && ch != '\n' && ch != '\t' {
            continue;
        }
        out.push(ch);
    }
    out
}

fn is_plain_english_error_word(val: &str) -> bool {
    if val.is_empty() || !val.bytes().all(|b| b.is_ascii_alphabetic()) {
        return false;
    }
    let lower = val.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "token"
            | "tokens"
            | "bearer"
            | "basic"
            | "header"
            | "headers"
            | "failed"
            | "failure"
            | "error"
            | "errors"
            | "denied"
            | "invalid"
            | "missing"
            | "expired"
            | "rejected"
            | "required"
            | "forbidden"
            | "unauthorized"
            | "unauthenticated"
            | "refused"
            | "timeout"
            | "timed"
            | "none"
            | "null"
            | "empty"
            | "unknown"
            | "ok"
            | "true"
            | "false"
            | "pending"
            | "skipped"
            | "disabled"
            | "enabled"
            | "scheme"
            | "prefix"
            | "format"
            | "value"
            | "string"
            | "param"
            | "field"
            | "type"
            | "auth"
            | "mode"
            | "status"
            | "state"
            | "check"
            | "retrying"
            | "retry"
            | "upstream"
            | "downstream"
            | "request"
            | "response"
            | "connection"
            | "closed"
            | "server"
            | "client"
            | "please"
            | "warning"
            | "info"
            | "debug"
            | "trace"
            | "line"
            | "next"
            | "done"
            | "stderr"
            | "stdout"
            | "credential"
            | "credentials"
    )
}

fn is_lowercase_error_slug(val: &str) -> bool {
    if !val.contains('-') && !val.contains('_') {
        return false;
    }
    if val.len() >= 32 {
        return false;
    }
    val.split(|c| c == '-' || c == '_')
        .all(|seg| !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_lowercase()))
}

fn looks_like_secret_token_value(val: &str) -> bool {
    if val.len() < 6 || val.starts_with("[REDACTED") {
        return false;
    }
    let lower = val.to_ascii_lowercase();
    if matches!(lower.as_str(), "bearer" | "basic" | "token")
        || is_plain_english_error_word(&lower)
        || is_lowercase_error_slug(val)
    {
        return false;
    }
    // Review #345 Nit 1: require token shape (at least one digit, token symbol, interior
    // mixed-case like base64/CamelCase, or length >= 16) so ordinary English provider error
    // words like `authentication`, `expected`, `credentials-missing`, or `scheme_mismatch`
    // are not mangled into `[REDACTED]`.
    let has_digit = val.bytes().any(|b| b.is_ascii_digit());
    let has_symbol = val
        .bytes()
        .any(|b| matches!(b, b'_' | b'-' | b'.' | b'/' | b'+' | b'=' | b'~'));
    let has_interior_upper = val
        .as_bytes()
        .get(1..)
        .is_some_and(|rest| rest.iter().any(|b| b.is_ascii_uppercase()))
        && val.bytes().any(|b| b.is_ascii_lowercase());
    val.len() >= 16 || has_digit || has_symbol || has_interior_upper
}

fn redact_ocr_secret_pass(ws: &Workspace, input: &str, extra_secrets: &[String]) -> String {
    let mut s = sessions::redact_secrets_for_workspace(ws, input);
    if !extra_secrets.is_empty() {
        s = sessions::redact_secrets_with_literals(&s, extra_secrets);
    }
    // Redact single-line Authorization headers and Bearer tokens explicitly (matching `[ \t]+`
    // only so unrelated next-line log text is never swallowed; newline-split tokens are handled
    // exclusively by `redact_newline_split_secrets`, Review #345 Nit 1).
    static AUTH_HEADER_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let auth_re = AUTH_HEADER_RE.get_or_init(|| {
        regex::Regex::new(
            r#"(?i)\b(authorization[ \t]*[:=][ \t]*(?:(?:bearer|basic|token)[ \t]+)?)([A-Za-z0-9_\-./+=~]{6,})"#,
        )
        .unwrap()
    });
    s = auth_re
        .replace_all(&s, |caps: &regex::Captures<'_>| {
            let prefix = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            let val = caps.get(2).map(|m| m.as_str()).unwrap_or("");
            if looks_like_secret_token_value(val) {
                format!("{prefix}[REDACTED]")
            } else {
                caps.get(0).map(|m| m.as_str()).unwrap_or("").to_string()
            }
        })
        .into_owned();

    static BEARER_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let bearer_re = BEARER_RE
        .get_or_init(|| regex::Regex::new(r#"(?i)\b(bearer[ \t]+)([A-Za-z0-9_\-./+=~]{6,})"#).unwrap());
    s = bearer_re
        .replace_all(&s, |caps: &regex::Captures<'_>| {
            let prefix = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            let val = caps.get(2).map(|m| m.as_str()).unwrap_or("");
            if looks_like_secret_token_value(val) {
                format!("{prefix}[REDACTED]")
            } else {
                caps.get(0).map(|m| m.as_str()).unwrap_or("").to_string()
            }
        })
        .into_owned();
    s
}

/// Catch secrets (literal API keys, `sk-...`, `Bearer ...`, `Authorization: ...`) split across
/// newlines (`\n`) without destroying normal multi-line stderr readability (Review #302 I2,
/// Review #308 I3, Review #312 I2). Always emits per-line spans so `\n` boundaries are preserved.
fn redact_newline_split_secrets(ws: &Workspace, input: &str, extra_secrets: &[String]) -> String {
    if !input.contains('\n') {
        return input.to_string();
    }
    // Build a `\n`-free view with exact byte-range mapping back to `input`.
    let mut no_nl = String::with_capacity(input.len());
    let mut orig_starts: Vec<usize> = Vec::new();
    let mut orig_ends: Vec<usize> = Vec::new();
    let mut no_nl_byte_to_idx: Vec<usize> = Vec::new();
    for (b_idx, ch) in input.char_indices() {
        if ch == '\n' {
            continue;
        }
        let idx = orig_starts.len();
        orig_starts.push(b_idx);
        orig_ends.push(b_idx + ch.len_utf8());
        for _ in 0..ch.len_utf8() {
            no_nl_byte_to_idx.push(idx);
        }
        no_nl.push(ch);
    }
    if orig_starts.is_empty() {
        return input.to_string();
    }

    let mut orig_spans: Vec<(usize, usize)> = Vec::new();
    // Push a byte span in `input` split at every `\n` so line breaks are ALWAYS preserved.
    let push_per_line_span = |spans: &mut Vec<(usize, usize)>, start: usize, end: usize| {
        if start >= end || end > input.len() {
            return;
        }
        let mut seg_start = start;
        for (rel, ch) in input[start..end].char_indices() {
            if ch == '\n' {
                let seg_end = start + rel;
                if seg_start < seg_end {
                    spans.push((seg_start, seg_end));
                }
                seg_start = seg_end + 1;
            }
        }
        if seg_start < end {
            spans.push((seg_start, end));
        }
    };
    let mut push_no_nl_byte_span = |start_b: usize, end_b: usize| {
        if start_b < end_b && end_b <= no_nl_byte_to_idx.len() {
            let s_ci = no_nl_byte_to_idx[start_b];
            let e_ci = no_nl_byte_to_idx[end_b - 1];
            push_per_line_span(&mut orig_spans, orig_starts[s_ci], orig_ends[e_ci]);
        }
    };

    // 1. Literal secrets (live API keys + workspace-configured secrets) split across `\n` at any position.
    let ws_literals = sessions::collect_known_secret_literals(ws);
    for sec in extra_secrets.iter().chain(ws_literals.iter()) {
        let t = sec.trim();
        if t.len() < 8 {
            continue;
        }
        let mut search_from = 0usize;
        while let Some(pos) = no_nl[search_from..].find(t) {
            let abs = search_from + pos;
            push_no_nl_byte_span(abs, abs + t.len());
            search_from = abs + t.len();
        }
    }

    // 2. Generic API key patterns split across `\n` at any position after prefix, preserving `\n`.
    static NL_API_KEY_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let api_key_re = NL_API_KEY_RE.get_or_init(|| {
        regex::Regex::new(
            r#"\b((?:sk-(?:or-v1-|ant-|proj-)?|gh[pousr]_|AIza|xox[baprs]-)[A-Za-z0-9_\-]*)\n([A-Za-z0-9_\-]+)(?:[ \t\n"',;\]}>]|$)"#,
        )
        .unwrap()
    });
    for caps in api_key_re.captures_iter(input) {
        let (Some(p1), Some(p2)) = (caps.get(1), caps.get(2)) else {
            continue;
        };
        if p1.as_str().contains("[REDACTED") || p2.as_str().contains("[REDACTED") {
            continue;
        }
        if p1.as_str().len() + p2.as_str().len() >= 14 {
            orig_spans.push((p1.start(), p1.end()));
            orig_spans.push((p2.start(), p2.end()));
        }
    }

    // 3. Bearer / Authorization patterns split across `\n` at any position (including short >=6-char
    //    or letters-only tokens and mixed-case `Bearer`/`Authorization`). Preserve ordinary English
    //    error prose (`Error: invalid Bearer token\nretrying request`, `authorization=failed\nupstream timeout`);
    //    when a payload is token-like or ambiguous, redact each half separately so `\n` is ALWAYS preserved.
    static NL_AUTH_TOKEN_RES: std::sync::OnceLock<Vec<regex::Regex>> = std::sync::OnceLock::new();
    let auth_res = NL_AUTH_TOKEN_RES.get_or_init(|| {
        vec![
            regex::Regex::new(
                r#"(?i)\bbearer[ \t]+([A-Za-z0-9_\-./+=~]+)\n([A-Za-z0-9_\-./+=~]+)(?:[ \t\n"',;\]}>]|$)"#,
            )
            .unwrap(),
            regex::Regex::new(
                r#"(?i)\bauthorization[ \t]*[:=][ \t]*(?:(?:bearer|basic|token)[ \t]+)?([A-Za-z0-9_\-./+=~]+)\n([A-Za-z0-9_\-./+=~]+)(?:[ \t\n"',;\]}>]|$)"#,
            )
            .unwrap(),
        ]
    });
    for re in auth_res {
        for caps in re.captures_iter(input) {
            let (Some(p1), Some(p2)) = (caps.get(1), caps.get(2)) else {
                continue;
            };
            let s1 = p1.as_str();
            let s2 = p2.as_str();
            if s1.starts_with("[REDACTED") || s2.starts_with("[REDACTED") {
                continue;
            }
            let e1 = is_plain_english_error_word(s1);
            let e2 = is_plain_english_error_word(s2);
            if e1 && e2 {
                continue;
            }
            if s1.len() + s2.len() < 6 {
                continue;
            }
            if !e1 {
                orig_spans.push((p1.start(), p1.end()));
            }
            if !e2 {
                orig_spans.push((p2.start(), p2.end()));
            }
        }
    }

    // 4. Token starting immediately on the next line after `Bearer\n` or `Authorization: Bearer|Basic|Token\n`
    //    (Review #322 I1 + Review #345 Nit 1): redact only token-shaped payloads (not lowercase
    //    snake/kebab log identifiers like `retrying_connection_pool` or English error words),
    //    always preserving the `\n` boundary.
    static NL_AFTER_SCHEME_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let after_scheme_re = NL_AFTER_SCHEME_RE.get_or_init(|| {
        regex::Regex::new(
            r#"(?i)\b(?:authorization[ \t]*[:=][ \t]*(?:bearer|basic|token)|bearer)[ \t]*\n([A-Za-z0-9_\-./+=~]{6,})(?:[ \t\n"',;\]}>]|$)"#,
        )
        .unwrap()
    });
    for caps in after_scheme_re.captures_iter(input) {
        let Some(p2) = caps.get(1) else {
            continue;
        };
        if looks_like_secret_token_value(p2.as_str()) {
            orig_spans.push((p2.start(), p2.end()));
        }
    }

    // Review #308 [IMPORTANT 3]: NEVER return `\n`-collapsed `no_nl`! Always preserve every
    // unrelated `\n` line break in `input` by replacing ONLY the exact mapped spans.
    if orig_spans.is_empty() {
        return input.to_string();
    }

    // Merge overlapping original byte spans and replace with `[REDACTED]`.
    orig_spans.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::new();
    for (s, e) in orig_spans {
        if let Some(last) = merged.last_mut() {
            if s <= last.1 {
                last.1 = last.1.max(e);
                continue;
            }
        }
        merged.push((s, e));
    }
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;
    for (s, e) in merged {
        if s >= cursor && e <= input.len() {
            out.push_str(&input[cursor..s]);
            out.push_str("[REDACTED]");
            cursor = e;
        }
    }
    out.push_str(&input[cursor..]);
    out
}

/// Scrub ANSI CSI/OSC escapes, `\r`, hidden control chars, Unicode bidi marks, zero-width chars,
/// API keys, Bearer tokens, and Authorization headers BEFORE persisting any OCR failure diagnostic
/// or review error note (Review #302 [IMPORTANT 2]):
/// 1. Strip ANSI/control/bidi/zero-width FIRST so obfuscated tokens rejoin cleanly.
/// 2. Redact workspace secrets, literal API keys, Bearer tokens, and Authorization headers.
/// 3. Redact newline-split secrets across `\n` boundaries.
/// 4. Re-redact the final cleaned string as belt-and-suspenders.
pub fn scrub_ocr_diagnostic_text(
    ws: &Workspace,
    raw: &str,
    extra_secrets: &[String],
) -> String {
    let stripped = strip_ansi_control_bidi_and_zero_width(raw);
    // Redact newline-split secrets BEFORE single-line redaction so a partial prefix on line 1
    // (e.g. `sk-or-v1-a1b2c3d4e5f6\n0718293a...`) doesn't get half-replaced leaving line 2 exposed!
    let nl_redacted = redact_newline_split_secrets(ws, &stripped, extra_secrets);
    let redacted = redact_ocr_secret_pass(ws, &nl_redacted, extra_secrets);
    redact_ocr_secret_pass(ws, &redacted, extra_secrets)
}

fn git_diff_file_names(target: &GitReviewTarget) -> Option<Vec<String>> {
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
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect(),
    )
}

fn git_diff_file_count(target: &GitReviewTarget) -> Option<usize> {
    git_diff_file_names(target).map(|v| v.len())
}

/// Number of changed files OCR will actually review (after excluding rebase-delta byte-identical paths).
fn git_diff_effective_file_count(target: &GitReviewTarget) -> Option<usize> {
    let names = git_diff_file_names(target)?;
    if target.extra_excludes.is_empty() {
        return Some(names.len());
    }
    let excluded: HashSet<&str> = target.extra_excludes.iter().map(String::as_str).collect();
    Some(names.iter().filter(|f| !excluded.contains(f.as_str())).count())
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

/// Ensure `base/<rel_date>` exists safely for private OCR failure diagnostics (Review #302 I1):
/// - Creates any NEW directory components with mode `0700` from the start.
/// - For any ALREADY-EXISTING directory component, verifies via `symlink_metadata` that it is a
///   real non-symlink directory without mutating its existing permissions.
/// - Refuses symlinks anywhere along `base` or `<rel_date>` (returns `None`).
fn ensure_private_diag_dir(base: &Path, rel_date: &str) -> Option<PathBuf> {
    use std::os::unix::fs::DirBuilderExt;

    let ensure_component = |dir: &Path| -> bool {
        match fs::symlink_metadata(dir) {
            Ok(meta) => meta.file_type().is_dir(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                match fs::DirBuilder::new().mode(0o700).create(dir) {
                    Ok(()) => true,
                    Err(ce) if ce.kind() == std::io::ErrorKind::AlreadyExists => {
                        fs::symlink_metadata(dir).is_ok_and(|m| m.file_type().is_dir())
                    }
                    Err(_) => false,
                }
            }
            Err(_) => false,
        }
    };

    // Ensure `base` itself (and missing parents if needed, creating new leaf dirs with 0700).
    if let Ok(meta) = fs::symlink_metadata(base) {
        if !meta.file_type().is_dir() {
            return None;
        }
    } else {
        if let Some(parent) = base.parent() {
            if fs::symlink_metadata(parent).is_err() && fs::create_dir_all(parent).is_err() {
                return None;
            }
        }
        if !ensure_component(base) {
            return None;
        }
    }

    let mut cur = base.to_path_buf();
    for comp in Path::new(rel_date).components() {
        let std::path::Component::Normal(seg) = comp else {
            return None;
        };
        cur.push(seg);
        if !ensure_component(&cur) {
            return None;
        }
    }
    Some(cur)
}

/// Atomically create a brand-new `0600` diagnostic file with `O_CREAT | O_EXCL | O_NOFOLLOW`
/// (Review #302 I1). Never overwrites an existing file and never follows symlinks. On write error,
/// removes ONLY the newly created partial file and returns the error.
fn write_private_diag_file_with<F>(path: &Path, write_fn: F) -> std::io::Result<()>
where
    F: FnOnce(&mut fs::File) -> std::io::Result<()>,
{
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let write_res = write_fn(&mut f).and_then(|()| f.flush());
    if let Err(err) = write_res {
        drop(f);
        let _ = fs::remove_file(path);
        return Err(err);
    }
    Ok(())
}

fn write_private_diag_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    write_private_diag_file_with(path, |f| f.write_all(bytes))
}

/// Bound raw stderr FIRST (keeping `MAX_OCR_DIAG_STDERR_TAIL_CHARS + margin` chars) before
/// scrubbing so huge stderr cannot cause 8–24× memory amplification, scrub WITH the partial
/// leading line still in place (so newline-split prefixes like `Authorization: Bearer\n<tok>` or
/// `key=sk-or-v1-\n<tok>` at the cut redact line 2 before line 1 is dropped — Review #322 I1),
/// then drop the leading partial line, take the final `MAX_OCR_DIAG_STDERR_TAIL_CHARS` tail,
/// and run a final redaction pass (Review #308 [NIT 1]).
fn scrub_bounded_stderr_tail(
    ws: &Workspace,
    raw_stderr: &str,
    extra_secrets: &[String],
    max_tail_chars: usize,
) -> (String, bool) {
    let raw_budget = max_tail_chars.saturating_add(MAX_OCR_DIAG_STDERR_RAW_MARGIN_CHARS);
    let raw_tail_owned = take_last_chars(raw_stderr, raw_budget);
    let raw_was_cut = raw_tail_owned.len() < raw_stderr.len();
    // Review #322 [IMPORTANT 1]: Scrub BEFORE dropping the partial first line so a cut landing
    // on a line ending in `Authorization: Bearer` or `key=sk-or-v1-` still redacts the token
    // continuation on line 2 before the partial first line is discarded.
    let scrubbed_full = scrub_ocr_diagnostic_text(ws, &raw_tail_owned, extra_secrets);
    let scrubbed: String = if raw_was_cut {
        if let Some(nl) = scrubbed_full.find('\n') {
            scrubbed_full[nl + 1..].to_string()
        } else if let Some((ws_pos, ws_ch)) = scrubbed_full
            .char_indices()
            .find(|(_, c)| c.is_whitespace())
        {
            scrubbed_full[ws_pos + ws_ch.len_utf8()..].to_string()
        } else {
            String::new()
        }
    } else {
        scrubbed_full
    };
    let truncated = raw_was_cut || scrubbed.chars().count() > max_tail_chars;
    let bounded = take_last_chars(&scrubbed, max_tail_chars);
    // Final redaction pass on the truncated tail to guarantee zero surviving secret fragments.
    let final_tail = scrub_ocr_diagnostic_text(ws, &bounded, extra_secrets);
    (final_tail, truncated)
}

/// Read up to `max_tail_bytes` from the tail of `path`, decoding invalid UTF-8 bytes lossily
/// so non-UTF-8 stderr never turns into `""` and huge stderr files stay bounded in memory
/// (Review #397 [IMPORTANT]). Returns `(decoded_tail, exact_file_bytes, truncated_by_read)`.
fn read_bounded_stderr_lossy(path: &Path, max_tail_bytes: usize) -> (String, usize, bool) {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut f) = fs::File::open(path) else {
        return (String::new(), 0, false);
    };
    let total_bytes = f.metadata().map(|m| m.len() as usize).unwrap_or(0);
    let truncated = total_bytes > max_tail_bytes;
    if truncated {
        let start = (total_bytes - max_tail_bytes) as u64;
        let _ = f.seek(SeekFrom::Start(start));
    }
    let mut buf = Vec::with_capacity(total_bytes.min(max_tail_bytes));
    let _ = f.take(max_tail_bytes as u64).read_to_end(&mut buf);
    let exact_total = total_bytes.max(buf.len());
    (String::from_utf8_lossy(&buf).into_owned(), exact_total, truncated)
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
    persist_ocr_failure_diagnostic_with_total_bytes(
        ws,
        rv,
        vendor,
        route,
        ocr_effort,
        git_target,
        diff_file_count,
        command_args,
        exit_code,
        timed_out,
        cancelled_by_stop,
        duration_ms,
        failure_kind,
        primary_error,
        raw_stderr,
        raw_stderr.len(),
        false,
        parsed_json,
        result_parse_error,
        extra_secrets,
    )
}

#[allow(clippy::too_many_arguments)]
fn persist_ocr_failure_diagnostic_with_total_bytes(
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
    stderr_total_bytes_exact: usize,
    stderr_read_truncated: bool,
    parsed_json: Option<&OcrJsonOutput>,
    result_parse_error: Option<&str>,
    extra_secrets: &[String],
) -> Option<String> {
    let scrub = |text: &str, max_chars: usize| -> String {
        let cleaned = scrub_ocr_diagnostic_text(ws, text, extra_secrets);
        truncate_line(&cleaned, max_chars)
    };

    let stderr_total_bytes = stderr_total_bytes_exact.max(raw_stderr.len());
    let (stderr_tail, tail_truncated) =
        scrub_bounded_stderr_tail(ws, raw_stderr, extra_secrets, MAX_OCR_DIAG_STDERR_TAIL_CHARS);
    let stderr_truncated = tail_truncated || stderr_read_truncated || stderr_total_bytes > raw_stderr.len();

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

    // Review #322 [IMPORTANT 2]: keep strictly validated 40-hex commit SHAs intact (unless they
    // match a configured/live literal secret), and scrub `repo_dir` plus every non-40-hex ref
    // (`base_ref`, `head_ref`, `single_commit`) so tokens in branch names or paths never leak
    // verbatim into persisted diagnostic JSON.
    let ws_literals = sessions::collect_known_secret_literals(ws);
    let scrub_diag_ref = |raw: &str| -> String {
        let t = raw.trim();
        let is_known_literal = extra_secrets
            .iter()
            .chain(ws_literals.iter())
            .any(|s| {
                let st = s.trim();
                !st.is_empty() && t.contains(st)
            });
        if is_strict_commit_sha40(t) && !is_known_literal {
            t.to_string()
        } else {
            scrub(raw, 200)
        }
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
            repo_dir: scrub(&git_target.repo_dir.display().to_string(), 240),
            base_ref: git_target.base_ref.as_deref().map(&scrub_diag_ref),
            head_ref: scrub_diag_ref(&git_target.head_ref),
            single_commit: git_target.single_commit.as_deref().map(&scrub_diag_ref),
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
    let rel_dir = format!("{OCR_DIAG_PRIVATE_REL_DIR}/{today}");
    let dir = ensure_private_diag_dir(&ws.work_dir, &rel_dir)?;
    let json_bytes = serde_json::to_string_pretty(&diag).ok()?;
    let ts_ms = Utc::now().timestamp_millis();
    static DIAG_SEQ: AtomicU64 = AtomicU64::new(0);
    for attempt in 0..16u64 {
        let seq = DIAG_SEQ.fetch_add(1, Ordering::Relaxed);
        let fname = if attempt == 0 && seq == 0 {
            format!("ocr-diag-review-{}-r{}-{}.json", rv.id, rv.round, ts_ms)
        } else {
            format!("ocr-diag-review-{}-r{}-{}-{}.json", rv.id, rv.round, ts_ms, seq)
        };
        let full = dir.join(&fname);
        match write_private_diag_file(&full, json_bytes.as_bytes()) {
            Ok(()) => return Some(format!("{rel_dir}/{fname}")),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => return None,
        }
    }
    None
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
        // Non-OpenRouter OpenAI-compatible endpoint (e.g. official api.deepseek.com):
        // rely on OCR_LLM_* env vars and standard `reasoning_effort` in extra_body
        // (official DeepSeek ignores OpenRouter's nested `reasoning.effort` object).
        let mut llm_obj = serde_json::Map::new();
        llm_obj.insert("timeout_sec".into(), serde_json::json!(ws.config.ocr.http_timeout_secs));
        if let Some(ref eff) = route.reasoning_effort {
            let trimmed = eff.trim();
            if !trimmed.is_empty() {
                llm_obj.insert(
                    "extra_body".into(),
                    serde_json::json!({ "reasoning_effort": trimmed }),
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

struct PreparedOcrRun {
    ocr_home: PathBuf,
    bg_path: PathBuf,
    out_json_path: PathBuf,
    stderr_path: PathBuf,
    stderr_file: fs::File,
}

fn prepare_ocr_run_dir(
    ws: &Workspace,
    run_dir: &Path,
    bg_text: &str,
    route: &OcrModelRoute,
    use_openrouter_preset: bool,
) -> Result<PreparedOcrRun> {
    let ocr_home = run_dir.join("ocr-home");
    let bg_path = run_dir.join("background.md");
    let out_json_path = run_dir.join("result.json");
    let stderr_path = run_dir.join("stderr.log");
    let init: Result<fs::File> = (|| {
        fs::create_dir_all(&ocr_home)
            .with_context(|| format!("failed creating OCR run dir {}", ocr_home.display()))?;
        let _ = fs::set_permissions(run_dir, fs::Permissions::from_mode(0o700));
        let _ = fs::set_permissions(&ocr_home, fs::Permissions::from_mode(0o700));
        fs::write(&bg_path, bg_text)?;
        write_ocr_config_json(&ocr_home, ws, route, use_openrouter_preset)?;
        let stderr_file = fs::File::create(&stderr_path)?;
        Ok(stderr_file)
    })();
    match init {
        Ok(stderr_file) => Ok(PreparedOcrRun {
            ocr_home,
            bg_path,
            out_json_path,
            stderr_path,
            stderr_file,
        }),
        Err(e) => {
            let _ = fs::remove_dir_all(run_dir);
            Err(e)
        }
    }
}

fn is_executable_regular_file(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() || (meta.permissions().mode() & 0o111) == 0 {
        return false;
    }
    let Ok(c_path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `access` reads the NUL-terminated path only for the duration of this call.
    unsafe { libc::access(c_path.as_ptr(), libc::X_OK) == 0 }
}

fn is_cargo_test_harness_exe(path: &Path) -> bool {
    let is_deps = path
        .parent()
        .and_then(|p| p.file_name())
        .is_some_and(|n| n == "deps");
    let looks_hashed = path.file_name().and_then(|n| n.to_str()).is_some_and(|name| {
        let suffix = name
            .strip_prefix("peerswarm-")
            .or_else(|| name.strip_prefix("integration-"));
        suffix.is_some_and(|h| h.len() >= 8 && h.bytes().all(|b| b.is_ascii_hexdigit()))
    });
    is_deps && looks_hashed
}

fn normalize_lexical_curdir(path: PathBuf) -> PathBuf {
    let mut normalized = PathBuf::new();
    for comp in path.components() {
        if comp != std::path::Component::CurDir {
            normalized.push(comp.as_os_str());
        }
    }
    if normalized.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        normalized
    }
}

fn resolve_real_git_in_path(
    path_env: &std::ffi::OsStr,
    skip_dir: &Path,
    self_exe: Option<&Path>,
    cwd: &Path,
) -> Option<PathBuf> {
    let abs_from_cwd = |p: &Path| -> PathBuf {
        let raw = if p.as_os_str().is_empty() || p == Path::new(".") {
            cwd.to_path_buf()
        } else if p.is_absolute() {
            p.to_path_buf()
        } else {
            cwd.join(p)
        };
        normalize_lexical_curdir(raw)
    };
    let skip_abs = abs_from_cwd(skip_dir);
    let skip_canon = fs::canonicalize(&skip_abs).ok();
    let self_canon = self_exe.and_then(|p| fs::canonicalize(abs_from_cwd(p)).ok());
    for raw_dir in std::env::split_paths(path_env) {
        let dir = abs_from_cwd(&raw_dir);
        if dir == skip_abs
            || skip_canon
                .as_ref()
                .is_some_and(|sc| fs::canonicalize(&dir).ok().as_ref() == Some(sc))
        {
            continue;
        }
        let cand = dir.join("git");
        if !is_executable_regular_file(&cand) {
            continue;
        }
        if self_canon
            .as_ref()
            .is_some_and(|sc| fs::canonicalize(&cand).ok().as_ref() == Some(sc))
        {
            continue;
        }
        return Some(cand);
    }
    None
}

fn prepend_dir_to_path_env(
    dir: &Path,
    existing_path: Option<&std::ffi::OsStr>,
) -> Option<std::ffi::OsString> {
    let iter = std::iter::once(dir.to_path_buf())
        .chain(existing_path.into_iter().flat_map(std::env::split_paths));
    std::env::join_paths(iter).ok()
}

fn sanitized_child_path_without_wrapper(
    existing_path: Option<&std::ffi::OsStr>,
    wrapper_bin_dir: Option<&Path>,
    current_exe: Option<&Path>,
) -> Option<std::ffi::OsString> {
    let path_env = existing_path?;
    let wrapper_canon = wrapper_bin_dir.and_then(|p| fs::canonicalize(p).ok());
    let exe_canon = current_exe.and_then(|p| fs::canonicalize(p).ok());
    let filtered = std::env::split_paths(path_env).filter(|dir| {
        if wrapper_bin_dir.is_some_and(|w| dir == w) {
            return false;
        }
        if wrapper_canon
            .as_ref()
            .is_some_and(|wc| fs::canonicalize(dir).ok().as_ref() == Some(wc))
        {
            return false;
        }
        if exe_canon
            .as_ref()
            .is_some_and(|ec| fs::canonicalize(dir.join("git")).ok().as_ref() == Some(ec))
        {
            return false;
        }
        true
    });
    std::env::join_paths(filtered).ok()
}

struct OcrGitWrapperGuard {
    #[cfg_attr(not(test), allow(dead_code))]
    bin_dir: PathBuf,
    real_git: PathBuf,
    joined_path: std::ffi::OsString,
    owns_temp_dir: Option<PathBuf>,
}

impl Drop for OcrGitWrapperGuard {
    fn drop(&mut self) {
        if let Some(ref temp_dir) = self.owns_temp_dir {
            let _ = fs::remove_dir_all(temp_dir);
        }
    }
}

fn create_temp_wrapper_bin_dir() -> Result<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::DirBuilderExt;

    let temp_base = std::env::temp_dir();
    if temp_base.as_os_str().as_bytes().contains(&b':') {
        bail!(
            "cannot build PATH-safe OCR git wrapper directory: temp_dir '{}' contains ':'",
            temp_base.display()
        );
    }
    let pid = std::process::id();
    for _ in 0..32 {
        let seq = OCR_WRAPPER_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = temp_base.join(format!("ps-ocr-git-{pid}-{seq}"));
        match fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(anyhow::Error::new(e).context(format!(
                    "failed creating fallback OCR git wrapper dir {}",
                    dir.display()
                )));
            }
        }
    }
    bail!("exhausted attempts creating fallback OCR git wrapper directory")
}

fn prepare_ocr_git_wrapper_with(
    run_dir: &Path,
    stable_exe: &Path,
    path_env: &std::ffi::OsStr,
    cwd: &Path,
) -> Result<OcrGitWrapperGuard> {
    use std::os::unix::ffi::OsStrExt;

    let abs_exe = if stable_exe.is_absolute() {
        stable_exe.to_path_buf()
    } else {
        cwd.join(stable_exe)
    };
    if !is_executable_regular_file(&abs_exe) {
        bail!(
            "PeerSwarm executable {} is not an executable regular file",
            abs_exe.display()
        );
    }

    let preferred_bin_dir = run_dir.join("bin");
    let (bin_dir, owns_temp_dir) = if preferred_bin_dir
        .as_os_str()
        .as_bytes()
        .contains(&b':')
    {
        let temp_dir = create_temp_wrapper_bin_dir()?;
        (temp_dir.clone(), Some(temp_dir))
    } else {
        (preferred_bin_dir, None)
    };

    let setup = (|| -> Result<(PathBuf, std::ffi::OsString)> {
        let real_git = resolve_real_git_in_path(path_env, &bin_dir, Some(&abs_exe), cwd)
            .context("could not resolve an external `git` binary on PATH for OCR wrapper")?;
        if owns_temp_dir.is_none() {
            fs::create_dir_all(&bin_dir)
                .with_context(|| format!("failed creating wrapper dir {}", bin_dir.display()))?;
            let _ = fs::set_permissions(&bin_dir, fs::Permissions::from_mode(0o700));
        }
        let symlink_path = bin_dir.join("git");
        let _ = fs::remove_file(&symlink_path);
        std::os::unix::fs::symlink(&abs_exe, &symlink_path).with_context(|| {
            format!(
                "failed symlinking {} -> {}",
                symlink_path.display(),
                abs_exe.display()
            )
        })?;
        let joined_path = prepend_dir_to_path_env(&bin_dir, Some(path_env)).with_context(|| {
            format!(
                "failed prepending wrapper dir {} to PATH",
                bin_dir.display()
            )
        })?;
        Ok((real_git, joined_path))
    })();

    match setup {
        Ok((real_git, joined_path)) => Ok(OcrGitWrapperGuard {
            bin_dir,
            real_git,
            joined_path,
            owns_temp_dir,
        }),
        Err(err) => {
            if let Some(ref temp_dir) = owns_temp_dir {
                let _ = fs::remove_dir_all(temp_dir);
            }
            Err(err)
        }
    }
}

fn resolve_ocr_wrapper_path_env(path_var: Option<std::ffi::OsString>) -> Result<std::ffi::OsString> {
    path_var.context("PATH environment variable is missing")
}

fn prepare_ocr_git_wrapper(run_dir: &Path) -> Result<Option<OcrGitWrapperGuard>> {
    let explicit_bin = std::env::var_os("PEERSWARM_BIN")
        .is_some_and(|v| v.to_str().is_none_or(|s| !s.trim().is_empty()));
    if !explicit_bin {
        if let Ok(cur) = std::env::current_exe() {
            if is_cargo_test_harness_exe(&cur) {
                // Unit/integration test runners without PEERSWARM_BIN cannot dispatch argv[0]="git".
                return Ok(None);
            }
        }
    }
    let stable_exe_str = crate::jobs::resolve_peerswarm_exe()?;
    let path_env = resolve_ocr_wrapper_path_env(std::env::var_os("PATH"))?;
    let cwd = std::env::current_dir().context("failed resolving current working directory")?;
    prepare_ocr_git_wrapper_with(run_dir, Path::new(&stable_exe_str), &path_env, &cwd).map(Some)
}

fn find_git_subcommand_index(args: &[std::ffi::OsString]) -> Option<(usize, &str)> {
    let mut i = 0usize;
    while i < args.len() {
        let s = args[i].to_str()?;
        if s == "--" {
            return None;
        }
        // Global flags without `=` that consume the next argv token as their value.
        if matches!(
            s,
            "-C" | "-c"
                | "--git-dir"
                | "--work-tree"
                | "--namespace"
                | "--super-prefix"
                | "--config-env"
                | "--attr-source"
                | "--list-cmds"
        ) {
            i += 2;
            continue;
        }
        // Global flags that exit immediately without running a subcommand.
        if matches!(
            s,
            "-v" | "--version" | "-h" | "--help" | "--exec-path" | "--html-path" | "--man-path" | "--info-path"
        ) {
            return None;
        }
        if s.starts_with('-') {
            i += 1;
            continue;
        }
        return Some((i, s));
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GrepTruncateMode {
    PassThrough,
    PrefixOnly,
    MatchWindowViaNullColumn { grep_arg_idx: usize },
}

/// Classify a `git` invocation into `PassThrough` (non-`grep` or `-l`/`-L`/`-z`/`-c`/`-q`/`--help`),
/// `MatchWindowViaNullColumn` (`-n` line-output mode safe for `-z --column` injection), or
/// `PrefixOnly` (all other text-output `git grep` modes).
fn classify_git_grep_args(args: &[std::ffi::OsString]) -> GrepTruncateMode {
    let Some((subcmd_idx, subcmd)) = find_git_subcommand_index(args) else {
        return GrepTruncateMode::PassThrough;
    };
    if subcmd != "grep" {
        return GrepTruncateMode::PassThrough;
    }

    let mut passthrough = false;
    let mut has_line_number = false;
    let mut has_explicit_no_color = false;
    let mut has_format_incompatible_flag = false;
    let mut i = subcmd_idx + 1;

    while i < args.len() {
        let Some(s) = args[i].to_str() else {
            i += 1;
            continue;
        };
        if s == "--" {
            break;
        }
        if !s.starts_with('-') || s == "-" {
            i += 1;
            continue;
        }
        if s.starts_with("--") {
            if matches!(
                s,
                "--regexp"
                    | "--file"
                    | "--parent-basename"
                    | "--max-count"
                    | "--max-depth"
                    | "--threads"
                    | "--context"
                    | "--before-context"
                    | "--after-context"
            ) {
                if matches!(s, "--context" | "--before-context" | "--after-context") {
                    has_format_incompatible_flag = true;
                }
                i += 2;
                continue;
            }
            if matches!(
                s,
                "--files-with-matches"
                    | "--name-only"
                    | "--files-without-match"
                    | "--null"
                    | "--count"
                    | "--quiet"
                    | "--help"
            ) {
                passthrough = true;
            } else if matches!(
                s,
                "--no-files-with-matches"
                    | "--no-name-only"
                    | "--no-files-without-match"
                    | "--no-count"
                    | "--no-quiet"
            ) {
                passthrough = false;
            } else if s == "--no-null" {
                passthrough = false;
                has_format_incompatible_flag = true;
            } else if s == "--line-number" {
                has_line_number = true;
            } else if s == "--no-line-number" {
                has_line_number = false;
            } else if s == "--no-color" || s == "--color=never" {
                has_explicit_no_color = true;
            } else if s == "--color" || s.starts_with("--color=") {
                has_explicit_no_color = false;
            } else if matches!(
                s,
                "--column"
                    | "--no-column"
                    | "--no-filename"
                    | "--only-matching"
                    | "--heading"
                    | "--break"
                    | "--invert-match"
                    | "--show-function"
                    | "--function-context"
                    | "--open-files-in-pager"
            ) || s.starts_with("--context=")
                || s.starts_with("--before-context=")
                || s.starts_with("--after-context=")
                || s.starts_with("--open-files-in-pager=")
            {
                has_format_incompatible_flag = true;
            }
            i += 1;
            continue;
        }

        // Short flags (potentially bundled, e.g. `-Il`, `-nz`, `-e-l`, `-h`=--no-filename).
        let bytes = s.as_bytes();
        let mut idx = 1usize;
        while idx < bytes.len() {
            match bytes[idx] {
                b'e' | b'f' | b'm' => {
                    if idx + 1 >= bytes.len() {
                        i += 1; // value is in the next argv token
                    }
                    break;
                }
                b'A' | b'B' | b'C' => {
                    has_format_incompatible_flag = true;
                    if idx + 1 >= bytes.len() {
                        i += 1;
                    }
                    break;
                }
                b'O' => {
                    has_format_incompatible_flag = true;
                    break;
                }
                b'n' => {
                    has_line_number = true;
                }
                b'h' | b'o' | b'v' | b'p' | b'W' | b'0'..=b'9' => {
                    has_format_incompatible_flag = true;
                }
                b'l' | b'L' | b'z' | b'c' | b'q' => {
                    passthrough = true;
                }
                _ => {}
            }
            idx += 1;
        }
        i += 1;
    }

    if passthrough {
        GrepTruncateMode::PassThrough
    } else if has_line_number && has_explicit_no_color && !has_format_incompatible_flag {
        GrepTruncateMode::MatchWindowViaNullColumn {
            grep_arg_idx: subcmd_idx,
        }
    } else {
        GrepTruncateMode::PrefixOnly
    }
}

fn build_null_column_grep_args(
    args: &[std::ffi::OsString],
    grep_arg_idx: usize,
) -> Vec<std::ffi::OsString> {
    let mut out = Vec::with_capacity(args.len() + 2);
    out.extend(args[..=grep_arg_idx].iter().cloned());
    out.push(std::ffi::OsString::from("-z"));
    out.push(std::ffi::OsString::from("--column"));
    out.extend(args[grep_arg_idx + 1..].iter().cloned());
    out
}

fn utf8_safe_prefix(kept: &[u8]) -> &[u8] {
    match std::str::from_utf8(kept) {
        Ok(_) => kept,
        Err(err) if err.error_len().is_none() => &kept[..err.valid_up_to()],
        Err(_) => {
            // Contains an invalid UTF-8 byte earlier in `kept`: still avoid splitting a trailing
            // multi-byte UTF-8 sequence at the truncation cut without dropping earlier bytes.
            let mut end = kept.len();
            let min_start = kept.len().saturating_sub(3);
            while end > min_start && (kept[end - 1] & 0b1100_0000) == 0b1000_0000 {
                end -= 1;
            }
            if end > min_start && (kept[end - 1] & 0b1100_0000) == 0b1100_0000 {
                let expected_len = kept[end - 1].leading_ones() as usize;
                if (2..=4).contains(&expected_len) && kept.len() - (end - 1) < expected_len {
                    return &kept[..end - 1];
                }
            }
            kept
        }
    }
}

fn utf8_safe_window(kept: &[u8], trim_left: bool) -> (usize, &[u8]) {
    let mut left = 0usize;
    if trim_left {
        let max_skip = 3.min(kept.len());
        while left < max_skip && (kept[left] & 0b1100_0000) == 0b1000_0000 {
            left += 1;
        }
    }
    let safe = utf8_safe_prefix(&kept[left..]);
    (left, safe)
}

struct GrepLineState {
    kept: Vec<u8>,
    total_bytes: usize,
    truncated: bool,
    pending_cr: bool,
}

impl GrepLineState {
    fn new(max_line_bytes: usize) -> Self {
        Self {
            kept: Vec::with_capacity(max_line_bytes.min(4096)),
            total_bytes: 0,
            truncated: false,
            pending_cr: false,
        }
    }

    fn push_bytes(&mut self, bytes: &[u8], max_line_bytes: usize) {
        if bytes.is_empty() {
            return;
        }
        self.total_bytes = self.total_bytes.saturating_add(bytes.len());
        let avail = max_line_bytes.saturating_sub(self.kept.len());
        if avail > 0 {
            let take = avail.min(bytes.len());
            self.kept.extend_from_slice(&bytes[..take]);
            if bytes.len() > take {
                self.truncated = true;
            }
        } else {
            self.truncated = true;
        }
    }

    fn feed_segment(&mut self, seg: &[u8], max_line_bytes: usize) {
        if seg.is_empty() {
            return;
        }
        if self.pending_cr {
            self.pending_cr = false;
            self.push_bytes(b"\r", max_line_bytes);
        }
        if let Some(body) = seg.strip_suffix(b"\r") {
            self.push_bytes(body, max_line_bytes);
            self.pending_cr = true;
        } else {
            self.push_bytes(seg, max_line_bytes);
        }
    }

    fn flush<W: std::io::Write>(&mut self, writer: &mut W, has_newline: bool) -> std::io::Result<()> {
        let crlf = if has_newline {
            let was_cr = self.pending_cr;
            self.pending_cr = false;
            was_cr
        } else {
            false
        };

        if !self.truncated {
            writer.write_all(&self.kept)?;
        } else {
            let emitted = utf8_safe_prefix(&self.kept);
            let omitted = self.total_bytes.saturating_sub(emitted.len());
            writer.write_all(emitted)?;
            write!(writer, "... [truncated {omitted} bytes]")?;
        }
        if crlf {
            writer.write_all(b"\r")?;
        }
        if has_newline {
            writer.write_all(b"\n")?;
        }
        self.kept.clear();
        self.total_bytes = 0;
        self.truncated = false;
        Ok(())
    }
}

/// Stream `git grep` stdout in O(1) memory, truncating any line longer than `max_line_bytes`
/// on a UTF-8 boundary while preserving short lines, CRLF, and missing trailing newlines verbatim.
fn truncate_grep_stream<R: std::io::Read, W: std::io::Write>(
    mut reader: R,
    writer: &mut W,
    max_line_bytes: usize,
) -> std::io::Result<()> {
    let mut buf = [0u8; OCR_GIT_GREP_READ_BUF_BYTES];
    let mut state = GrepLineState::new(max_line_bytes);

    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        let mut rest = &buf[..n];
        while let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
            state.feed_segment(&rest[..nl_pos], max_line_bytes);
            state.flush(writer, true)?;
            rest = &rest[nl_pos + 1..];
        }
        state.feed_segment(rest, max_line_bytes);
    }

    if state.pending_cr {
        state.pending_cr = false;
        state.push_bytes(b"\r", max_line_bytes);
    }
    if state.total_bytes > 0 {
        state.flush(writer, false)?;
    }
    Ok(())
}

fn is_binary_grep_banner(line: &[u8]) -> bool {
    line.starts_with(b"Binary file ") && line.ends_with(b" matches")
}

fn prefix_needs_c_quoting(prefix: &[u8]) -> bool {
    prefix.iter().any(|&b| matches!(b, b'\n' | b'\r'))
}

fn write_c_quoted_git_path<W: std::io::Write>(writer: &mut W, path: &[u8]) -> std::io::Result<()> {
    writer.write_all(b"\"")?;
    for &b in path {
        match b {
            b'"' => writer.write_all(b"\\\"")?,
            b'\\' => writer.write_all(b"\\\\")?,
            b'\n' => writer.write_all(b"\\n")?,
            b'\r' => writer.write_all(b"\\r")?,
            b'\t' => writer.write_all(b"\\t")?,
            0x08 => writer.write_all(b"\\b")?,
            0x0c => writer.write_all(b"\\f")?,
            0x07 => writer.write_all(b"\\a")?,
            0x0b => writer.write_all(b"\\v")?,
            0x00..=0x1f | 0x7f => write!(writer, "\\{:03o}", b)?,
            _ => writer.write_all(&[b])?,
        }
    }
    writer.write_all(b"\"")
}

/// Format `<prefix>` cleanly for `<prefix>:<lineno>:...`: verbatim unless it contains `\n` or `\r`,
/// in which case the path portion is C-quoted matching Git's non-`-z` output (`<rev>:"..."` or `"..."`).
fn write_grep_prefix<W: std::io::Write>(writer: &mut W, prefix: &[u8]) -> std::io::Result<()> {
    if !prefix_needs_c_quoting(prefix) {
        return writer.write_all(prefix);
    }
    if let Some(colon) = prefix.iter().position(|&b| b == b':') {
        let rev = &prefix[..colon];
        let path = &prefix[colon + 1..];
        let looks_like_single_component_rev = !rev.is_empty()
            && !path.is_empty()
            && !rev.iter().any(|&b| {
                b == b'/' || b <= 0x20 || b == 0x7f || matches!(b, b'"' | b'\\' | b'~' | b'^' | b'?' | b'*' | b'[')
            });
        if looks_like_single_component_rev {
            writer.write_all(rev)?;
            writer.write_all(b":")?;
            return write_c_quoted_git_path(writer, path);
        }
    }
    write_c_quoted_git_path(writer, prefix)
}

struct MatchWindowCapture {
    col_0: usize,
    left_context: usize,
    win_start: usize,
    kept: Vec<u8>,
    total_bytes: usize,
    pending_cr: bool,
}

impl MatchWindowCapture {
    fn new(col_1_based: usize, max_line_bytes: usize) -> Self {
        let col_0 = col_1_based.saturating_sub(1);
        let left_context = max_line_bytes / 4;
        let win_start = if col_0 >= max_line_bytes {
            col_0.saturating_sub(left_context)
        } else {
            0
        };
        Self {
            col_0,
            left_context,
            win_start,
            kept: Vec::with_capacity(max_line_bytes.min(4096)),
            total_bytes: 0,
            pending_cr: false,
        }
    }

    fn push_bytes(&mut self, bytes: &[u8], max_line_bytes: usize) {
        if bytes.is_empty() || max_line_bytes == 0 {
            self.total_bytes = self.total_bytes.saturating_add(bytes.len());
            return;
        }
        let start_pos = self.total_bytes;
        self.total_bytes = self.total_bytes.saturating_add(bytes.len());

        if self.win_start == 0
            && self.total_bytes > max_line_bytes
            && self.col_0 > max_line_bytes / 2
            && self.col_0 < max_line_bytes
        {
            let new_start = self.col_0.saturating_sub(self.left_context);
            if new_start > 0 {
                if new_start <= self.kept.len() {
                    self.kept.drain(..new_start);
                } else {
                    self.kept.clear();
                }
                self.win_start = new_start;
            }
        }

        let mut offset = 0usize;
        if start_pos < self.win_start {
            offset = (self.win_start - start_pos).min(bytes.len());
        }
        let cur_pos = start_pos + offset;
        let win_end = self.win_start.saturating_add(max_line_bytes);
        if cur_pos < win_end && offset < bytes.len() {
            let avail = (win_end - cur_pos).min(max_line_bytes.saturating_sub(self.kept.len()));
            let take = avail.min(bytes.len() - offset);
            if take > 0 {
                self.kept.extend_from_slice(&bytes[offset..offset + take]);
            }
        }
    }

    fn feed_segment(&mut self, seg: &[u8], max_line_bytes: usize) {
        if seg.is_empty() {
            return;
        }
        if self.pending_cr {
            self.pending_cr = false;
            self.push_bytes(b"\r", max_line_bytes);
        }
        if let Some(body) = seg.strip_suffix(b"\r") {
            self.push_bytes(body, max_line_bytes);
            self.pending_cr = true;
        } else {
            self.push_bytes(seg, max_line_bytes);
        }
    }

    fn flush<W: std::io::Write>(
        &mut self,
        writer: &mut W,
        prefix: &[u8],
        lineno: &[u8],
        has_newline: bool,
    ) -> std::io::Result<()> {
        let crlf = if has_newline {
            let was_cr = self.pending_cr;
            self.pending_cr = false;
            was_cr
        } else {
            false
        };

        write_grep_prefix(writer, prefix)?;
        writer.write_all(b":")?;
        writer.write_all(lineno)?;
        writer.write_all(b":")?;

        let (left_trim, emitted) = utf8_safe_window(&self.kept, self.win_start > 0);
        let emitted_start = self.win_start.saturating_add(left_trim).min(self.total_bytes);
        let omitted_left = emitted_start;
        let omitted_right = self
            .total_bytes
            .saturating_sub(emitted_start.saturating_add(emitted.len()));

        if omitted_left == 0 && omitted_right == 0 {
            writer.write_all(emitted)?;
        } else {
            if omitted_left > 0 {
                write!(writer, "[... omitted {omitted_left} bytes] ")?;
            }
            writer.write_all(emitted)?;
            if omitted_right > 0 {
                write!(writer, " [... omitted {omitted_right} bytes]")?;
            }
        }

        if crlf {
            writer.write_all(b"\r")?;
        }
        if has_newline {
            writer.write_all(b"\n")?;
        }
        Ok(())
    }
}

enum NullColPhase {
    Header {
        fields: [Vec<u8>; 3],
        field_idx: usize,
        header_bytes: usize,
    },
    LineBody {
        prefix: Vec<u8>,
        lineno: Vec<u8>,
        window: MatchWindowCapture,
    },
    RawFallback(GrepLineState),
}

impl NullColPhase {
    fn new_header() -> Self {
        Self::Header {
            fields: [Vec::new(), Vec::new(), Vec::new()],
            field_idx: 0,
            header_bytes: 0,
        }
    }

    fn joined_header(fields: &[Vec<u8>; 3], field_idx: usize) -> Vec<u8> {
        let mut raw = Vec::new();
        for (idx, part) in fields[..=field_idx].iter().enumerate() {
            if idx == 0 && field_idx > 0 {
                let _ = write_grep_prefix(&mut raw, part);
            } else {
                if idx > 0 {
                    raw.push(b':');
                }
                raw.extend_from_slice(part);
            }
        }
        raw
    }
}

/// Stream `git grep -z --column` output (`<prefix>\0<lineno>\0<col>\0<line_text>\n`) in O(1)
/// memory, emitting `<prefix>:<lineno>:<window>` centered around `<col>` whenever a matching line
/// exceeds `max_line_bytes`, and keeping lines `<= max_line_bytes` verbatim.
fn truncate_grep_null_column_stream<R: std::io::Read, W: std::io::Write>(
    mut reader: R,
    writer: &mut W,
    max_line_bytes: usize,
) -> std::io::Result<()> {
    let mut buf = [0u8; OCR_GIT_GREP_READ_BUF_BYTES];
    let mut phase = NullColPhase::new_header();

    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        let mut rest = &buf[..n];
        while !rest.is_empty() {
            match &mut phase {
                NullColPhase::Header {
                    fields,
                    field_idx,
                    header_bytes,
                } => {
                    let next_sep = rest.iter().position(|&b| b == 0 || b == b'\n');
                    let chunk = match next_sep {
                        Some(pos) => &rest[..pos],
                        None => rest,
                    };
                    if *header_bytes + chunk.len() > MAX_OCR_GIT_GREP_HEADER_BYTES {
                        let mut raw_state = GrepLineState::new(max_line_bytes);
                        let joined = NullColPhase::joined_header(fields, *field_idx);
                        raw_state.feed_segment(&joined, max_line_bytes);
                        raw_state.feed_segment(chunk, max_line_bytes);
                        if let Some(pos) = next_sep {
                            if rest[pos] == b'\n' {
                                raw_state.flush(writer, true)?;
                                phase = NullColPhase::new_header();
                            } else {
                                raw_state.feed_segment(b":", max_line_bytes);
                                phase = NullColPhase::RawFallback(raw_state);
                            }
                            rest = &rest[pos + 1..];
                        } else {
                            phase = NullColPhase::RawFallback(raw_state);
                            rest = &[];
                        }
                        continue;
                    }

                    fields[*field_idx].extend_from_slice(chunk);
                    *header_bytes += chunk.len();

                    match next_sep {
                        None => {
                            rest = &[];
                        }
                        Some(pos) if rest[pos] == b'\n' => {
                            if *field_idx == 0 {
                                if is_binary_grep_banner(&fields[0])
                                    || *header_bytes + 1 > MAX_OCR_GIT_GREP_HEADER_BYTES
                                {
                                    let mut raw_state = GrepLineState::new(max_line_bytes);
                                    raw_state.feed_segment(&fields[0], max_line_bytes);
                                    raw_state.flush(writer, true)?;
                                    phase = NullColPhase::new_header();
                                } else {
                                    // Under `-z`, filenames are emitted verbatim and may contain `\n`.
                                    fields[0].push(b'\n');
                                    *header_bytes += 1;
                                }
                            } else {
                                let mut raw_state = GrepLineState::new(max_line_bytes);
                                let joined = NullColPhase::joined_header(fields, *field_idx);
                                raw_state.feed_segment(&joined, max_line_bytes);
                                raw_state.flush(writer, true)?;
                                phase = NullColPhase::new_header();
                            }
                            rest = &rest[pos + 1..];
                        }
                        Some(pos) => {
                            // Hit NUL separator
                            if *field_idx < 2 {
                                *field_idx += 1;
                                *header_bytes += 1;
                            } else {
                                let col_opt = std::str::from_utf8(&fields[2])
                                    .ok()
                                    .and_then(|s| s.trim().parse::<usize>().ok())
                                    .filter(|&c| c >= 1);
                                if let Some(col) = col_opt.filter(|_| !fields[0].is_empty() && !fields[1].is_empty()) {
                                    let prefix = std::mem::take(&mut fields[0]);
                                    let lineno = std::mem::take(&mut fields[1]);
                                    phase = NullColPhase::LineBody {
                                        prefix,
                                        lineno,
                                        window: MatchWindowCapture::new(col, max_line_bytes),
                                    };
                                } else {
                                    let mut raw_state = GrepLineState::new(max_line_bytes);
                                    let joined = NullColPhase::joined_header(fields, 2);
                                    raw_state.feed_segment(&joined, max_line_bytes);
                                    raw_state.feed_segment(b":", max_line_bytes);
                                    phase = NullColPhase::RawFallback(raw_state);
                                }
                            }
                            rest = &rest[pos + 1..];
                        }
                    }
                }
                NullColPhase::LineBody {
                    prefix,
                    lineno,
                    window,
                } => {
                    if let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
                        window.feed_segment(&rest[..nl_pos], max_line_bytes);
                        window.flush(writer, prefix, lineno, true)?;
                        phase = NullColPhase::new_header();
                        rest = &rest[nl_pos + 1..];
                    } else {
                        window.feed_segment(rest, max_line_bytes);
                        rest = &[];
                    }
                }
                NullColPhase::RawFallback(raw_state) => {
                    if let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
                        raw_state.feed_segment(&rest[..nl_pos], max_line_bytes);
                        raw_state.flush(writer, true)?;
                        phase = NullColPhase::new_header();
                        rest = &rest[nl_pos + 1..];
                    } else {
                        raw_state.feed_segment(rest, max_line_bytes);
                        rest = &[];
                    }
                }
            }
        }
    }

    match &mut phase {
        NullColPhase::Header {
            fields, field_idx, ..
        } => {
            if !fields[0].is_empty() || *field_idx > 0 {
                let mut raw_state = GrepLineState::new(max_line_bytes);
                let joined = NullColPhase::joined_header(fields, *field_idx);
                raw_state.feed_segment(&joined, max_line_bytes);
                if raw_state.pending_cr {
                    raw_state.pending_cr = false;
                    raw_state.push_bytes(b"\r", max_line_bytes);
                }
                if raw_state.total_bytes > 0 {
                    raw_state.flush(writer, false)?;
                }
            }
        }
        NullColPhase::LineBody {
            prefix,
            lineno,
            window,
        } => {
            if window.pending_cr {
                window.pending_cr = false;
                window.push_bytes(b"\r", max_line_bytes);
            }
            window.flush(writer, prefix, lineno, false)?;
        }
        NullColPhase::RawFallback(raw_state) => {
            if raw_state.pending_cr {
                raw_state.pending_cr = false;
                raw_state.push_bytes(b"\r", max_line_bytes);
            }
            if raw_state.total_bytes > 0 {
                raw_state.flush(writer, false)?;
            }
        }
    }

    Ok(())
}

fn raise_or_exit_signal(sig: i32) -> ! {
    // SAFETY: restoring the default disposition for `sig` and raising it propagates child signal
    // termination to our caller using standard POSIX exit semantics.
    unsafe {
        libc::signal(sig, libc::SIG_DFL);
        libc::raise(sig);
    }
    std::process::exit(128 + sig);
}

fn run_ocr_git_wrapper_and_exit() -> ! {
    let Some(real_git_os) = std::env::var_os(OCR_REAL_GIT_ENV).filter(|v| !v.is_empty()) else {
        std::process::exit(127);
    };
    let real_git = PathBuf::from(&real_git_os);

    let arg0 = std::env::args_os().next();
    let wrapper_bin_dir = arg0.as_deref().and_then(|a| Path::new(a).parent());
    let current_exe = std::env::current_exe().ok();
    if let Some(ref cur) = current_exe {
        if fs::canonicalize(&real_git).ok().as_ref() == fs::canonicalize(cur).ok().as_ref() {
            eprintln!("peerswarm git wrapper: refusing recursive real_git target");
            std::process::exit(127);
        }
    }

    let args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let mut cmd = Command::new(&real_git);
    cmd.env_remove(OCR_REAL_GIT_ENV);
    if let Some(clean_path) = sanitized_child_path_without_wrapper(
        std::env::var_os("PATH").as_deref(),
        wrapper_bin_dir,
        current_exe.as_deref(),
    ) {
        cmd.env("PATH", clean_path);
    }

    let mode = classify_git_grep_args(&args);
    match mode {
        GrepTruncateMode::PassThrough => {
            cmd.args(&args);
            let err = cmd.exec();
            eprintln!(
                "peerswarm git wrapper: failed exec {}: {err}",
                real_git.display()
            );
            std::process::exit(127);
        }
        GrepTruncateMode::PrefixOnly => {
            cmd.args(&args);
        }
        GrepTruncateMode::MatchWindowViaNullColumn { grep_arg_idx } => {
            let rewritten = build_null_column_grep_args(&args, grep_arg_idx);
            cmd.args(&rewritten);
        }
    }

    let max_line_bytes = std::env::var(OCR_GIT_GREP_MAX_LINE_BYTES_ENV)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_OCR_GIT_GREP_MAX_LINE_BYTES);

    cmd.stdin(Stdio::inherit())
        .stderr(Stdio::inherit())
        .stdout(Stdio::piped());

    let parent_pid = unsafe { libc::getpid() };
    // SAFETY: `prctl`, `getppid`, and `_exit` are async-signal-safe between `fork` and `exec`.
    unsafe {
        cmd.pre_exec(move || {
            #[cfg(target_os = "linux")]
            {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != parent_pid {
                    libc::_exit(137);
                }
            }
            #[cfg(not(target_os = "linux"))]
            let _ = parent_pid;
            Ok(())
        });
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            eprintln!(
                "peerswarm git wrapper: failed spawning {}: {err}",
                real_git.display()
            );
            std::process::exit(127);
        }
    };

    let Some(stdout_pipe) = child.stdout.take() else {
        let _ = child.kill();
        let _ = child.wait();
        std::process::exit(127);
    };

    let mut out_lock = std::io::BufWriter::new(std::io::stdout().lock());
    let stream_res = match mode {
        GrepTruncateMode::MatchWindowViaNullColumn { .. } => {
            truncate_grep_null_column_stream(stdout_pipe, &mut out_lock, max_line_bytes)
        }
        GrepTruncateMode::PrefixOnly => {
            truncate_grep_stream(stdout_pipe, &mut out_lock, max_line_bytes)
        }
        GrepTruncateMode::PassThrough => unreachable!(),
    }
    .and_then(|()| std::io::Write::flush(&mut out_lock));
    drop(out_lock);

    if let Err(err) = stream_res {
        let _ = child.kill();
        let _ = child.wait();
        if err.kind() == std::io::ErrorKind::BrokenPipe {
            raise_or_exit_signal(libc::SIGPIPE);
        }
        eprintln!("peerswarm git wrapper: stream error: {err}");
        std::process::exit(1);
    }

    let status = match child.wait() {
        Ok(st) => st,
        Err(err) => {
            eprintln!("peerswarm git wrapper: failed waiting on git: {err}");
            std::process::exit(1);
        }
    };
    if let Some(code) = status.code() {
        std::process::exit(code);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            raise_or_exit_signal(sig);
        }
    }
    std::process::exit(1);
}

/// Entry point invoked at the very start of `main()` before CLI parsing: if `PEERSWARM_OCR_REAL_GIT`
/// is set and `argv[0]` resolves to `git`, run as the per-run OCR `git grep` wrapper and exit.
pub fn maybe_run_ocr_git_wrapper_from_env() -> bool {
    let has_env = std::env::var_os(OCR_REAL_GIT_ENV)
        .filter(|v| !v.is_empty())
        .is_some();
    if !has_env {
        return false;
    }
    let invoked_as_git = std::env::args_os()
        .next()
        .is_some_and(|a| Path::new(&a).file_name().is_some_and(|n| n == "git"));
    if !invoked_as_git {
        return false;
    }
    run_ocr_git_wrapper_and_exit();
}

/// Persisted per-attempt metadata for a spawned `ocr` child process (stored under
/// `ws.work_dir/private/ocr-leases/`, mode `0600` in a `0700` dir; zero DB schema changes).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OcrChildLease {
    pub review_id: i64,
    pub attempt_idx: usize,
    pub worker_pid: i64,
    pub worker_start_ticks: i64,
    pub child_pid: i64,
    pub child_pgid: i64,
    pub child_start_ticks: i64,
    #[serde(default)]
    pub lease_token: String,
    #[serde(default)]
    pub run_dir: Option<String>,
    pub started_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseTeardownOutcome {
    /// Target child (and/or verified PGID members) matched identity and were terminated.
    Terminated,
    /// Target child and any verified PGID members were already dead/gone.
    AlreadyGone,
    /// `/proc/<child_pid>/stat` showed a different `start_ticks` (PID reused by unrelated process).
    PidReused,
    /// Lease lacked valid identity (`child_pid <= 1`, `child_start_ticks <= 0`, or self-PID/PGID).
    SkippedInvalidIdentity,
}

fn ocr_lease_dir(ws: &Workspace) -> PathBuf {
    ws.work_dir.join(OCR_LEASE_PRIVATE_REL_DIR)
}

fn write_ocr_child_lease(ws: &Workspace, lease: &OcrChildLease) -> std::io::Result<PathBuf> {
    let dir = ensure_private_diag_dir(&ws.work_dir, OCR_LEASE_PRIVATE_REL_DIR).ok_or_else(|| {
        std::io::Error::other(format!(
            "failed ensuring private OCR lease dir under {}",
            ws.work_dir.display()
        ))
    })?;
    let seq = OCR_LEASE_SEQ.fetch_add(1, Ordering::Relaxed);
    let final_name = format!(
        "review-{}-a{}-pid{}-{}.json",
        lease.review_id, lease.attempt_idx, lease.child_pid, seq
    );
    let tmp_name = format!(".{final_name}.tmp");
    let final_path = dir.join(final_name);
    let tmp_path = dir.join(tmp_name);
    let bytes = serde_json::to_vec(lease)
        .map_err(|e| std::io::Error::other(format!("failed serializing OCR child lease: {e}")))?;
    write_private_diag_file(&tmp_path, &bytes)?;
    if let Err(err) = fs::rename(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    Ok(final_path)
}

fn read_ocr_child_lease(path: &Path) -> Option<OcrChildLease> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() {
        return None;
    }
    let raw = fs::read(path).ok()?;
    serde_json::from_slice::<OcrChildLease>(&raw).ok()
}

fn list_ocr_child_leases(ws: &Workspace, review_id_filter: Option<i64>) -> Vec<(PathBuf, OcrChildLease)> {
    let dir = ocr_lease_dir(ws);
    let Ok(meta) = fs::symlink_metadata(&dir) else {
        return Vec::new();
    };
    if !meta.file_type().is_dir() {
        return Vec::new();
    }
    let Ok(rd) = fs::read_dir(&dir) else {
        return Vec::new();
    };
    let prefix = review_id_filter.map(|id| format!("review-{id}-"));
    let mut out = Vec::new();
    for entry in rd.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') || !name.ends_with(".json") {
            continue;
        }
        if let Some(ref pfx) = prefix {
            if !name.starts_with(pfx) {
                continue;
            }
        }
        if let Some(lease) = read_ocr_child_lease(&path) {
            if review_id_filter.is_none_or(|id| lease.review_id == id) {
                out.push((path, lease));
            }
        }
    }
    out
}

/// Non-reaping check for whether a direct child process has exited (`waitid(..., WNOHANG | WNOWAIT)`).
/// Leaving the exited child briefly un-reaped keeps its PID/PGID pinned by the kernel so we can
/// terminate any lingering grandchildren in its process group with zero PID-reuse race before
/// reaping the child with `Child::wait()`.
#[cfg(target_os = "linux")]
fn child_has_exited_nowait(pid: u32) -> std::io::Result<bool> {
    let mut siginfo: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut siginfo,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc == 0 {
        // POSIX/Linux: zeroed `siginfo` has `si_signo == 0` when WNOHANG finds no waitable child,
        // and `si_signo == SIGCHLD` (and `si_pid == pid`) when the child has exited.
        Ok(siginfo.si_signo != 0)
    } else {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            Ok(false)
        } else {
            Err(err)
        }
    }
}

/// RAII wrapper around a spawned `ocr` child process that:
/// - Places the child in its own process group (`setpgid(0, 0)` checked) and configures Linux
///   `PR_SET_PDEATHSIG(SIGTERM)` (with parent-already-dead guard) + unique `PEERSWARM_OCR_LEASE`.
/// - Persists an `OcrChildLease` file for post-crash / external terminal-state orphan recovery.
/// - Reaps lingering PGID grandchildren BEFORE calling `Child::wait()` (zero PID-reuse window).
/// - Guarantees `SIGTERM` -> bounded poll -> `SIGKILL` -> `wait()` + lease removal on `Drop`.
struct ManagedOcrChild {
    child: std::process::Child,
    child_pid: i32,
    child_pgid: i32,
    lease_path: Option<PathBuf>,
    reaped: bool,
    // Keep on the spawning thread so Linux `PR_SET_PDEATHSIG` never fires early on thread exit.
    _not_send: std::marker::PhantomData<*const ()>,
}

impl ManagedOcrChild {
    fn spawn(
        ws: &Workspace,
        review_id: i64,
        attempt_idx: usize,
        run_dir: Option<&Path>,
        mut cmd: Command,
    ) -> std::io::Result<Self> {
        let seq = OCR_LEASE_SEQ.fetch_add(1, Ordering::Relaxed);
        let lease_token = format!(
            "r{review_id}-a{attempt_idx}-{}-{seq}",
            Utc::now().timestamp_millis()
        );
        cmd.env(OCR_CHILD_LEASE_ENV, &lease_token);

        let parent_pid = unsafe { libc::getpid() };
        // SAFETY: `setpgid`, `prctl`, `getppid`, and `_exit` are async-signal-safe and run in the
        // child between `fork` and `exec`.
        unsafe {
            cmd.pre_exec(move || {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                #[cfg(target_os = "linux")]
                {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    if libc::getppid() != parent_pid {
                        libc::_exit(143);
                    }
                }
                #[cfg(not(target_os = "linux"))]
                let _ = parent_pid;
                Ok(())
            });
        }

        let child = cmd.spawn()?;
        let child_pid = child.id() as i32;
        let child_pgid = child_pid;
        let mut managed = Self {
            child,
            child_pid,
            child_pgid,
            lease_path: None,
            reaped: false,
            _not_send: std::marker::PhantomData,
        };

        // Require a verified positive `start_ticks` from `/proc/<pid>/stat` so persisted leases
        // never record `child_start_ticks == 0` (which external reclaim refuses to signal).
        // Because `child` is not reaped yet, `/proc/<pid>/stat` remains readable even on immediate
        // exit; brief bounded retries absorb transient `/proc` read races.
        let mut child_start_ticks = 0i64;
        for attempt in 0..5 {
            if let Some(ticks) = proc_util::read_proc_stat(child_pid as i64)
                .map(|s| s.start_ticks)
                .filter(|&t| t > 0)
            {
                child_start_ticks = ticks;
                break;
            }
            if attempt < 4 {
                thread::sleep(Duration::from_millis(5));
            }
        }
        if child_start_ticks <= 0 {
            managed.terminate_and_reap(Duration::from_millis(250));
            return Err(std::io::Error::other(format!(
                "failed verifying start_ticks for spawned OCR child pid={child_pid}; terminated child to prevent untracked orphan"
            )));
        }

        let (worker_pid, worker_start_ticks) = proc_util::current_pid_and_ticks();
        let lease = OcrChildLease {
            review_id,
            attempt_idx,
            worker_pid,
            worker_start_ticks,
            child_pid: child_pid as i64,
            child_pgid: child_pgid as i64,
            child_start_ticks,
            lease_token,
            run_dir: run_dir.map(|p| p.display().to_string()),
            started_at: now_iso(),
        };
        match write_ocr_child_lease(ws, &lease) {
            Ok(path) => {
                managed.lease_path = Some(path);
                Ok(managed)
            }
            Err(err) => {
                managed.terminate_and_reap(Duration::from_millis(250));
                append_swarm_log(
                    ws,
                    "WARN",
                    "ocr",
                    &format!(
                        "Failed persisting OCR child lease for review #{review_id} attempt a{attempt_idx} (pid={child_pid}): {err}; terminated child to prevent untracked orphan"
                    ),
                );
                Err(std::io::Error::other(format!(
                    "failed persisting OCR child lease for pid={child_pid}: {err}"
                )))
            }
        }
    }

    #[cfg(test)]
    fn child_pid(&self) -> i32 {
        self.child_pid
    }

    #[cfg(test)]
    fn lease_path(&self) -> Option<&Path> {
        self.lease_path.as_deref()
    }

    fn remove_lease_file(&mut self) {
        if let Some(path) = self.lease_path.take() {
            let _ = fs::remove_file(path);
        }
    }

    /// Poll for natural child exit. When exited, kills any lingering grandchildren in `child_pgid`
    /// while `child` is still un-reaped (pinned by the kernel) before reaping `child` via `wait()`.
    fn poll_exited(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        if self.reaped {
            return Ok(None);
        }
        #[cfg(target_os = "linux")]
        {
            if !child_has_exited_nowait(self.child_pid as u32)? {
                return Ok(None);
            }
            // `child` is already a zombie (its exit status is immutable and its PID/PGID cannot be
            // recycled until `wait()` below). Reap any lingering grandchildren in its private PGID.
            proc_util::signal_process_group(self.child_pgid, libc::SIGKILL);
            let status = self.child.wait()?;
            self.reaped = true;
            self.remove_lease_file();
            Ok(Some(status))
        }
        #[cfg(not(target_os = "linux"))]
        {
            match self.child.try_wait()? {
                Some(status) => {
                    self.reaped = true;
                    self.remove_lease_file();
                    Ok(Some(status))
                }
                None => Ok(None),
            }
        }
    }

    /// Terminate the tracked child and its entire process group (`SIGTERM` -> bounded poll up to
    /// `grace` -> `SIGKILL` while child PID/PGID is still pinned -> `wait()`), then delete lease.
    fn terminate_and_reap(&mut self, grace: Duration) -> Option<std::process::ExitStatus> {
        if self.reaped {
            self.remove_lease_file();
            return None;
        }
        // Step 1: graceful SIGTERM to process group + direct child PID.
        proc_util::signal_process_group(self.child_pgid, libc::SIGTERM);
        proc_util::signal_pid(self.child_pid, libc::SIGTERM);

        // Step 2: poll for early exit without reaping yet so `child_pgid` remains pinned.
        let deadline = Instant::now() + grace;
        loop {
            #[cfg(target_os = "linux")]
            let exited = child_has_exited_nowait(self.child_pid as u32).unwrap_or(true);
            #[cfg(not(target_os = "linux"))]
            let exited = false;
            if exited || Instant::now() >= deadline {
                break;
            }
            thread::sleep(Duration::from_millis(20).min(deadline.saturating_duration_since(Instant::now())));
        }

        // Step 3: escalate to SIGKILL for both the PGID (stubborn child or lingering grandchildren)
        // and the direct child handle while `child` is still un-reaped (zero PID-reuse race).
        proc_util::signal_process_group(self.child_pgid, libc::SIGKILL);
        let _ = self.child.kill();

        // Step 4: reap child to avoid zombies, then remove lease file.
        let status = self.child.wait().ok();
        self.reaped = true;
        self.remove_lease_file();
        status
    }
}

impl Drop for ManagedOcrChild {
    fn drop(&mut self) {
        if !self.reaped {
            self.terminate_and_reap(Duration::from_millis(250));
        } else {
            self.remove_lease_file();
        }
    }
}

/// Terminate any surviving verified grandchildren in `lease.child_pgid` that carry the exact
/// `PEERSWARM_OCR_LEASE=<lease_token>` environment marker and `start_ticks >= lease.child_start_ticks`.
fn terminate_verified_pgid_descendants(lease: &OcrChildLease, grace: Duration) -> bool {
    if lease.child_pgid <= 1 || lease.lease_token.is_empty() {
        return false;
    }
    let my_pid = std::process::id() as i64;
    let my_pgid = unsafe { libc::getpgrp() } as i64;
    if lease.child_pgid == my_pgid {
        return false;
    }
    if !proc_util::process_group_exists(lease.child_pgid as i32) {
        return false;
    }
    let targets: Vec<(i64, i64)> = proc_util::live_procs_in_pgid(lease.child_pgid)
        .into_iter()
        .filter(|s| {
            s.pid > 1
                && s.pid != my_pid
                && s.start_ticks >= lease.child_start_ticks
                && proc_util::proc_has_env_entry(s.pid, OCR_CHILD_LEASE_ENV, &lease.lease_token)
        })
        .map(|s| (s.pid, s.start_ticks))
        .collect();
    if targets.is_empty() {
        return false;
    }
    for &(pid, _) in &targets {
        proc_util::signal_pid(pid as i32, libc::SIGTERM);
    }
    let deadline = Instant::now() + grace;
    loop {
        let any_alive = targets
            .iter()
            .any(|&(pid, ticks)| proc_util::is_process_alive(pid, ticks));
        if !any_alive || Instant::now() >= deadline {
            break;
        }
        thread::sleep(Duration::from_millis(20).min(deadline.saturating_duration_since(Instant::now())));
    }
    for &(pid, ticks) in &targets {
        // Re-verify exact `(pid, start_ticks)` immediately before SIGKILL.
        if proc_util::is_process_alive(pid, ticks) {
            proc_util::signal_pid(pid as i32, libc::SIGKILL);
        }
    }
    let kill_dl = Instant::now() + Duration::from_millis(300);
    while targets
        .iter()
        .any(|&(pid, ticks)| proc_util::is_process_alive(pid, ticks))
        && Instant::now() < kill_dl
    {
        thread::sleep(Duration::from_millis(10));
    }
    true
}

/// Tear down an externally-tracked `OcrChildLease` with strict `(pid, start_ticks, pgid)` identity
/// verification (`SIGTERM` -> bounded poll -> re-verify -> `SIGKILL`). Never signals a reused PID,
/// PID `<= 1`, or the caller's own PID/PGID.
pub fn terminate_verified_ocr_lease(lease: &OcrChildLease, grace: Duration) -> LeaseTeardownOutcome {
    if lease.child_pid <= 1 || lease.child_start_ticks <= 0 {
        return LeaseTeardownOutcome::SkippedInvalidIdentity;
    }
    let my_pid = std::process::id() as i64;
    let my_pgid = unsafe { libc::getpgrp() } as i64;
    if lease.child_pid == my_pid || (lease.child_pgid > 1 && lease.child_pgid == my_pgid) {
        return LeaseTeardownOutcome::SkippedInvalidIdentity;
    }

    match proc_util::read_proc_stat(lease.child_pid) {
        Some(stat) if stat.start_ticks != lease.child_start_ticks => {
            // PID has been recycled by an unrelated process — NEVER signal it or its PGID.
            LeaseTeardownOutcome::PidReused
        }
        Some(stat) => {
            let mut terminated = false;
            if stat.state != 'Z' && stat.state != 'X' {
                terminated = true;
                let use_pgid = lease.child_pgid == lease.child_pid && stat.pgid == lease.child_pgid;
                if use_pgid {
                    proc_util::signal_process_group(lease.child_pgid as i32, libc::SIGTERM);
                }
                proc_util::signal_pid(lease.child_pid as i32, libc::SIGTERM);

                let deadline = Instant::now() + grace;
                loop {
                    match proc_util::read_proc_stat(lease.child_pid) {
                        Some(cur)
                            if cur.start_ticks == lease.child_start_ticks
                                && cur.state != 'Z'
                                && cur.state != 'X' =>
                        {
                            if Instant::now() >= deadline {
                                break;
                            }
                            thread::sleep(
                                Duration::from_millis(20)
                                    .min(deadline.saturating_duration_since(Instant::now())),
                            );
                        }
                        _ => break,
                    }
                }

                // Re-verify exact identity immediately before escalating to SIGKILL.
                if let Some(cur) = proc_util::read_proc_stat(lease.child_pid) {
                    if cur.start_ticks == lease.child_start_ticks
                        && cur.state != 'Z'
                        && cur.state != 'X'
                    {
                        if lease.child_pgid == lease.child_pid && cur.pgid == lease.child_pgid {
                            proc_util::signal_process_group(lease.child_pgid as i32, libc::SIGKILL);
                        }
                        proc_util::signal_pid(lease.child_pid as i32, libc::SIGKILL);

                        let kill_dl = Instant::now() + Duration::from_millis(500);
                        while proc_util::is_process_alive(lease.child_pid, lease.child_start_ticks)
                            && Instant::now() < kill_dl
                        {
                            thread::sleep(Duration::from_millis(10));
                        }
                    }
                }
            }

            if terminate_verified_pgid_descendants(lease, Duration::from_millis(150)) {
                terminated = true;
            }
            if terminated {
                LeaseTeardownOutcome::Terminated
            } else {
                LeaseTeardownOutcome::AlreadyGone
            }
        }
        None => {
            // Leader already exited/reaped; only clean surviving PGID descendants verified by the
            // unique per-attempt env token (never blindly `killpg` a potentially recycled PGID).
            if terminate_verified_pgid_descendants(lease, grace) {
                LeaseTeardownOutcome::Terminated
            } else {
                LeaseTeardownOutcome::AlreadyGone
            }
        }
    }
}

/// Open a lightweight read-only SQLite connection for periodic review-ownership polling:
/// zero writes, zero DDL, zero peer sync, and a short 200ms busy timeout so the OCR poll loop
/// cannot stall behind writers.
fn open_readonly_ocr_ownership_conn(ws: &Workspace) -> Result<Connection> {
    let flags =
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(&ws.db_path, flags)
        .with_context(|| format!("failed opening read-only DB {}", ws.db_path.display()))?;
    conn.busy_timeout(Duration::from_millis(200))?;
    conn.execute_batch("PRAGMA query_only = ON;")?;
    Ok(conn)
}

/// True iff the DB review is still actively owned by `worker_pid` under `review_engine = 'ocr'`
/// and `ocr_status = 'running'`. Returns `Err` on transient SQLite failures so callers fail safe.
fn is_review_still_owned_by_ocr_worker(
    conn: &Connection,
    review_id: i64,
    worker_pid: i64,
) -> Result<bool> {
    let row: Option<(String, String, Option<String>, Option<i64>)> = conn
        .query_row(
            "SELECT status, COALESCE(review_engine, 'peer'), ocr_status, ocr_worker_pid
             FROM reviews WHERE id = ?1",
            params![review_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    Ok(match row {
        Some((status, engine, ocr_status, ocr_pid)) => {
            matches!(status.as_str(), "pending" | "in_progress")
                && engine == "ocr"
                && ocr_status.as_deref() == Some("running")
                && ocr_pid == Some(worker_pid)
        }
        None => false,
    })
}

fn should_reap_ocr_lease(conn: &Connection, lease: &OcrChildLease) -> bool {
    let worker_alive = lease.worker_pid > 0
        && lease.worker_start_ticks > 0
        && proc_util::is_process_alive(lease.worker_pid, lease.worker_start_ticks);
    if !worker_alive {
        return true;
    }
    matches!(
        is_review_still_owned_by_ocr_worker(conn, lease.review_id, lease.worker_pid),
        Ok(false)
    )
}

fn reap_matching_ocr_leases(
    ws: &Workspace,
    conn: &Connection,
    review_id_filter: Option<i64>,
    grace: Duration,
) -> usize {
    let leases = list_ocr_child_leases(ws, review_id_filter);
    let mut terminated = 0usize;
    for (path, lease) in leases {
        if !should_reap_ocr_lease(conn, &lease) {
            continue;
        }
        let outcome = terminate_verified_ocr_lease(&lease, grace);
        match outcome {
            LeaseTeardownOutcome::Terminated => {
                terminated += 1;
                append_swarm_log(
                    ws,
                    "WARN",
                    "ocr",
                    &format!(
                        "Terminated orphaned OCR child pid={} (pgid={}) for review #{} attempt a{}",
                        lease.child_pid, lease.child_pgid, lease.review_id, lease.attempt_idx
                    ),
                );
                let _ = fs::remove_file(&path);
            }
            LeaseTeardownOutcome::AlreadyGone | LeaseTeardownOutcome::PidReused => {
                let _ = fs::remove_file(&path);
            }
            LeaseTeardownOutcome::SkippedInvalidIdentity => {
                // Retain the lease file for diagnostics instead of silently deleting the only
                // record of a potentially live child whose identity could not be safely verified.
                append_swarm_log(
                    ws,
                    "WARN",
                    "ocr",
                    &format!(
                        "Retaining OCR child lease '{}' for review #{} attempt a{}: refused teardown due to invalid/unverifiable child identity (pid={}, pgid={}, start_ticks={})",
                        path.file_name().and_then(|n| n.to_str()).unwrap_or("<lease>"),
                        lease.review_id,
                        lease.attempt_idx,
                        lease.child_pid,
                        lease.child_pgid,
                        lease.child_start_ticks,
                    ),
                );
            }
        }
    }
    terminated
}

/// Tear down any orphaned or superseded OCR child leases belonging strictly to `review_id`
/// (e.g. after cancel, waive, manual submit, reroute, or fallback to peer). Never touches
/// unrelated reviews.
pub fn reap_orphaned_leases_for_review(ws: &Workspace, conn: &Connection, review_id: i64) -> usize {
    reap_matching_ocr_leases(ws, conn, Some(review_id), Duration::from_millis(500))
}

/// Number of OCR child leases still on disk for `review_id` (a reap left them in place).
pub fn ocr_child_lease_count_for_review(ws: &Workspace, review_id: i64) -> usize {
    list_ocr_child_leases(ws, Some(review_id)).len()
}

/// Sweep all persisted OCR child leases and terminate any whose owning worker is dead OR whose
/// DB review has already transitioned out of active OCR ownership (terminal/fallback/peer/rerouted).
pub fn reclaim_orphaned_ocr_leases(ws: &Workspace, conn: &Connection) -> usize {
    reap_matching_ocr_leases(ws, conn, None, Duration::from_millis(500))
}

/// Shutdown safety net: terminate any remaining OCR child leases owned by the current process
/// before `peerswarm serve` exits if worker threads did not drain within the shutdown budget.
fn reap_leases_owned_by_current_process(ws: &Workspace, grace: Duration) -> usize {
    let (my_pid, my_ticks) = proc_util::current_pid_and_ticks();
    let mut terminated = 0usize;
    for (path, lease) in list_ocr_child_leases(ws, None) {
        if lease.worker_pid != my_pid {
            continue;
        }
        if my_ticks > 0 && lease.worker_start_ticks > 0 && lease.worker_start_ticks != my_ticks {
            continue;
        }
        match terminate_verified_ocr_lease(&lease, grace) {
            LeaseTeardownOutcome::Terminated => {
                terminated += 1;
                let _ = fs::remove_file(&path);
            }
            LeaseTeardownOutcome::AlreadyGone | LeaseTeardownOutcome::PidReused => {
                let _ = fs::remove_file(&path);
            }
            LeaseTeardownOutcome::SkippedInvalidIdentity => {
                append_swarm_log(
                    ws,
                    "WARN",
                    "ocr",
                    &format!(
                        "Retaining OCR child lease '{}' during shutdown for review #{} attempt a{}: refused teardown due to invalid/unverifiable child identity (pid={}, pgid={}, start_ticks={})",
                        path.file_name().and_then(|n| n.to_str()).unwrap_or("<lease>"),
                        lease.review_id,
                        lease.attempt_idx,
                        lease.child_pid,
                        lease.child_pgid,
                        lease.child_start_ticks,
                    ),
                );
            }
        }
    }
    terminated
}

/// Handle returned by `spawn_ocr_worker_thread` so `peerswarm serve` can drain in-flight OCR
/// children cleanly on shutdown instead of exiting and orphaning them to PID 1.
pub struct OcrWorkerHandle {
    ws: Workspace,
    stop: Arc<AtomicBool>,
    in_flight: Arc<AtomicUsize>,
    loop_handle: Option<thread::JoinHandle<()>>,
}

impl OcrWorkerHandle {
    pub fn wait_for_shutdown(mut self, timeout: Duration) {
        self.stop.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + timeout;
        while self.in_flight.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(25));
        }
        if let Some(handle) = self.loop_handle.take() {
            // Only join the worker loop once all in-flight reviews have drained; if the drain
            // timeout expired with work still stuck, proceed directly to the shutdown lease
            // backstop instead of blocking indefinitely on `join()`.
            if self.in_flight.load(Ordering::Acquire) == 0 {
                let _ = handle.join();
                // The loop may have dispatched a review it claimed just before it saw `stop`;
                // wait for that worker too (same deadline) so the reap below sees its lease.
                while self.in_flight.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(25));
                }
            }
        }
        // Final backstop: if any child owned by this process somehow outlived the drain timeout,
        // terminate it with verified identity before the server process exits.
        let _ = reap_leases_owned_by_current_process(&self.ws, Duration::from_millis(250));
    }
}

/// Decide whether a failed OCR attempt should advance to the next configured attempt in the
/// fallback chain (`primary -> fallback:1 -> fallback:2`).
///
/// - Primary routes only enter the fallback chain on `BillingOrAuth` (never on transient errors or
///   timeouts, which fall back to the designated peer agent).
/// - Fallback chain hops (`fallback:1 -> fallback:2`, e.g. OpenRouter DeepSeek -> direct official
///   DeepSeek API) trigger on billing/auth, HTTP 429 rate limits, and provider/network outages,
///   but NOT on wall-clock or request timeouts — retrying a slow/huge review from scratch on the
///   second API just burns another full timeout window and extra spend.
fn should_try_next_ocr_attempt(
    is_fallback: bool,
    cancelled_by_stop: bool,
    has_next_attempt: bool,
    kind: &OcrFailureKind,
    cat: &OcrOutwardCategory,
) -> bool {
    if cancelled_by_stop || !has_next_attempt {
        return false;
    }
    if !is_fallback {
        *kind == OcrFailureKind::BillingOrAuth
    } else {
        matches!(kind, OcrFailureKind::BillingOrAuth | OcrFailureKind::RateLimited)
            && !matches!(
                cat,
                OcrOutwardCategory::WallClockTimeout | OcrOutwardCategory::Timeout
            )
    }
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
    // Belt-and-suspenders guard: if the linked merge already landed or was rejected, cancel
    // instead of spending OCR tokens on an obsolete branch.
    if let Some(mid) = rv.merge_id {
        if let Ok(mg) = crate::merge::get_merge(&conn, mid) {
            if matches!(mg.status.as_str(), "merged" | "rejected") {
                let now = now_iso();
                let _ = conn.execute(
                    "UPDATE reviews SET
                        status = 'cancelled',
                        ocr_status = 'cancelled',
                        ocr_worker_pid = NULL,
                        ocr_finished_at = COALESCE(ocr_finished_at, ?1),
                        updated_at = ?1
                     WHERE id = ?2 AND status IN ('pending', 'in_progress')",
                    params![now, review_id],
                );
                if let Some(v) = version {
                    v.fetch_add(1, Ordering::Relaxed);
                }
                return review::get_review(&conn, review_id);
            }
        }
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

    let binary = match resolve_binary(ws) {
        Some(b) => b,
        None => {
            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                OcrOutwardCategory::BinaryNotFound,
                OcrDiagSaveState::NotAttempted,
                version,
            );
        }
    };

    #[derive(Clone)]
    struct OcrExecutionAttempt {
        cooldown_key: String,
        route: OcrModelRoute,
        api_key: String,
        is_fallback: bool,
    }

    let fallback_on = is_ocr_fallback_enabled(ws, &conn);
    let skip_primary_for_billing_cd =
        fallback_on && is_vendor_in_billing_cooldown(&conn, &vendor);

    let mut attempts: Vec<OcrExecutionAttempt> = Vec::new();
    let mut primary_missing_route = false;
    let mut primary_missing_key = false;
    if !skip_primary_for_billing_cd {
        match ws
            .config
            .ocr
            .route_for_peer_round(&rv.reviewer_peer, &vendor, &rv.requested_tier, rv.round)
        {
            Some(r) => match resolve_route_api_key(ws, r) {
                Some(k) => attempts.push(OcrExecutionAttempt {
                    cooldown_key: vendor.clone(),
                    route: r.clone(),
                    api_key: k,
                    is_fallback: false,
                }),
                None => primary_missing_key = true,
            },
            None => primary_missing_route = true,
        }
    }

    if fallback_on {
        for (idx, fb_route) in ws.config.ocr.fallbacks.iter().enumerate() {
            let cd_key = fallback_cooldown_key(idx);
            if vendor_cooldown_remaining(&conn, &cd_key).is_some() {
                continue;
            }
            if let Some(fb_key) = resolve_route_api_key(ws, fb_route) {
                attempts.push(OcrExecutionAttempt {
                    cooldown_key: cd_key,
                    route: fb_route.clone(),
                    api_key: fb_key,
                    is_fallback: true,
                });
            }
        }
    }

    if attempts.is_empty() {
        let (kind, cat) = if primary_missing_route {
            (OcrFailureKind::LocalOrInput, OcrOutwardCategory::NotConfigured)
        } else if primary_missing_key {
            (OcrFailureKind::BillingOrAuth, OcrOutwardCategory::ApiKeyMissing)
        } else {
            (
                OcrFailureKind::BillingOrAuth,
                OcrOutwardCategory::BillingOrCredits402,
            )
        };
        return fallback_review_to_peer_with_category(
            ws,
            &conn,
            review_id,
            &vendor,
            kind,
            cat,
            OcrDiagSaveState::NotAttempted,
            version,
        );
    }

    let git_target = match resolve_git_review_target_with_conn(ws, &conn, &rv) {
        Ok(t) => t,
        Err(e) => {
            let category = if e.downcast_ref::<GitTargetShaMismatchError>().is_some() {
                OcrOutwardCategory::GitTargetShaMismatch
            } else {
                OcrOutwardCategory::GitTargetUnavailable
            };
            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                category,
                OcrDiagSaveState::NotAttempted,
                version,
            );
        }
    };

    let bg_text = build_background_context(ws, &conn, &rv, Some(&git_target));
    let diff_file_count = git_diff_file_count(&git_target);
    let effective_file_count = git_diff_effective_file_count(&git_target);
    if let Some(primary_attempt) = attempts.first() {
        let cap = primary_attempt
            .route
            .max_diff_files
            .or(ws.config.ocr.max_diff_files)
            .filter(|&n| n > 0);
        if let (Some(max_files), Some(file_count)) = (cap, effective_file_count) {
            if file_count > max_files {
                append_swarm_log(
                    ws,
                    "INFO",
                    "ocr",
                    &format!(
                        "Skipping OCR for review #{} ({}): {} changed file(s) exceeds max_diff_files={}; falling back to peer '{}'",
                        rv.id, primary_attempt.route.model, file_count, max_files, rv.reviewer_peer
                    ),
                );
                return fallback_review_to_peer_with_category(
                    ws,
                    &conn,
                    review_id,
                    &primary_attempt.cooldown_key,
                    OcrFailureKind::LocalOrInput,
                    OcrOutwardCategory::DiffTooLarge,
                    OcrDiagSaveState::NotAttempted,
                    version,
                );
            }
        }
    }
    let extra_secrets: Vec<String> = attempts.iter().map(|a| a.api_key.clone()).collect();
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
    drop(conn);

    for (attempt_idx, attempt) in attempts.iter().enumerate() {
        let has_next_attempt = attempt_idx + 1 < attempts.len();
        let route = &attempt.route;
        let api_key = &attempt.api_key;
        let ocr_effort = route
            .ocr_effort
            .clone()
            .unwrap_or_else(|| ws.config.ocr.default_effort.clone());

        let conn = db::open_workspace_db(ws)?;
        let current_before = review::get_review(&conn, review_id)?;
        if matches!(
            current_before.status.as_str(),
            "approved" | "changes_requested" | "commented" | "waived" | "cancelled"
        ) || current_before.review_engine != "ocr"
        {
            return Ok(current_before);
        }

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
        let fb_tag = if attempt.is_fallback {
            format!(", fallback={}", attempt.cooldown_key)
        } else {
            String::new()
        };
        let _ = log_event(
            &conn,
            "review.ocr_start",
            &rv.reviewer_peer,
            &format!(
                "Started OpenCodeReview for review #{} (R{}, model={}, effort={}{}{})",
                rv.id, rv.round, route.model, ocr_effort, fb_tag, delta_tag
            ),
            Some(&serde_json::json!({
                "review_id": rv.id,
                "model": route.model,
                "vendor": attempt.cooldown_key,
                "is_fallback": attempt.is_fallback,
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
                "Started OCR review #{} (R{}, {} -> {}, model={}{}{})",
                rv.id, rv.round, rv.author_peer, rv.reviewer_peer, route.model, fb_tag, delta_tag
            ),
        );
        if let Some(v) = version {
            v.fetch_add(1, Ordering::Relaxed);
        }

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

        // Private 0700 per-run scratch directory under state_dir/caches/ocr-runs/.
        let run_dir = ws
            .state_dir
            .join("caches/ocr-runs")
            .join(format!("review-{}-a{}-{}", rv.id, attempt_idx, Utc::now().timestamp_millis()));
        let PreparedOcrRun {
            ocr_home,
            bg_path,
            out_json_path,
            stderr_path,
            stderr_file,
        } = match prepare_ocr_run_dir(ws, &run_dir, &bg_text, route, use_openrouter_preset) {
            Ok(prep) => prep,
            Err(_e) => {
                let (kind, cat) = if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
                    (
                        OcrFailureKind::LocalOrInput,
                        OcrOutwardCategory::InterruptedByShutdown,
                    )
                } else {
                    (
                        OcrFailureKind::LocalOrInput,
                        OcrOutwardCategory::LocalOrInputError,
                    )
                };
                return fallback_review_to_peer_with_category(
                    ws,
                    &conn,
                    review_id,
                    &attempt.cooldown_key,
                    kind,
                    cat,
                    OcrDiagSaveState::NotAttempted,
                    version,
                );
            }
        };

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
            cli_args.push("--exclude".to_string());
            cli_args.push(exclude_parts.join(","));
        }

        let mut diag_command_args = Vec::with_capacity(cli_args.len() + 1);
        diag_command_args.push(binary.display().to_string());
        diag_command_args.extend(cli_args.iter().cloned());

        let git_wrapper = match prepare_ocr_git_wrapper(&run_dir) {
            Ok(w) => w,
            Err(err) => {
                if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
                    let _ = fs::remove_dir_all(&run_dir);
                    return fallback_review_to_peer_with_category(
                        ws,
                        &conn,
                        review_id,
                        &attempt.cooldown_key,
                        OcrFailureKind::LocalOrInput,
                        OcrOutwardCategory::InterruptedByShutdown,
                        OcrDiagSaveState::NotAttempted,
                        version,
                    );
                }
                let private_reason = format!("failed preparing OCR git wrapper: {err}");
                let diag_state = if persist_ocr_failure_diagnostic(
                    ws,
                    &rv,
                    &attempt.cooldown_key,
                    route,
                    &ocr_effort,
                    &git_target,
                    diff_file_count,
                    &diag_command_args,
                    None,
                    false,
                    false,
                    0,
                    &OcrFailureKind::LocalOrInput,
                    &private_reason,
                    "",
                    None,
                    None,
                    &extra_secrets,
                )
                .is_some()
                {
                    OcrDiagSaveState::SavedLocally
                } else {
                    OcrDiagSaveState::SaveFailed
                };
                let _ = fs::remove_dir_all(&run_dir);
                return fallback_review_to_peer_with_category(
                    ws,
                    &conn,
                    review_id,
                    &attempt.cooldown_key,
                    OcrFailureKind::LocalOrInput,
                    OcrOutwardCategory::LocalOrInputError,
                    diag_state,
                    version,
                );
            }
        };
        drop(conn); // Release DB connection before long-running subprocess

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
            cmd.env("OPENROUTER_API_KEY", api_key)
                .env_remove("OCR_LLM_URL")
                .env_remove("OCR_LLM_TOKEN")
                .env_remove("OCR_LLM_MODEL")
                .env_remove("OCR_LLM_PROTOCOL");
        } else {
            cmd.env("OCR_LLM_URL", route_api_base)
                .env("OCR_LLM_TOKEN", api_key)
                .env("OCR_LLM_MODEL", &route.model)
                .env("OCR_LLM_PROTOCOL", route_protocol)
                .env_remove("OPENROUTER_API_KEY");
        }

        if let Some(ref wrapper) = git_wrapper {
            cmd.env("PATH", &wrapper.joined_path)
                .env(OCR_REAL_GIT_ENV, &wrapper.real_git);
        }

        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file));

        if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
            drop(git_wrapper);
            let _ = fs::remove_dir_all(&run_dir);
            let conn = db::open_workspace_db(ws)?;
            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &attempt.cooldown_key,
                OcrFailureKind::LocalOrInput,
                OcrOutwardCategory::InterruptedByShutdown,
                OcrDiagSaveState::NotAttempted,
                version,
            );
        }

        let run_started = Instant::now();

        let mut managed_child = match ManagedOcrChild::spawn(
            ws,
            review_id,
            attempt_idx,
            Some(&run_dir),
            cmd,
        ) {
            Ok(c) => c,
            Err(e) => {
                drop(git_wrapper);
                let private_reason = format!("failed spawning ocr: {e}");
                let diag_state = if persist_ocr_failure_diagnostic(
                    ws,
                    &rv,
                    &attempt.cooldown_key,
                    route,
                    &ocr_effort,
                    &git_target,
                    diff_file_count,
                    &diag_command_args,
                    None,
                    false,
                    false,
                    run_started.elapsed().as_millis() as u64,
                    &OcrFailureKind::LocalOrInput,
                    &private_reason,
                    "",
                    None,
                    None,
                    &extra_secrets,
                )
                .is_some()
                {
                    OcrDiagSaveState::SavedLocally
                } else {
                    OcrDiagSaveState::SaveFailed
                };
                let _ = fs::remove_dir_all(&run_dir);
                let conn = db::open_workspace_db(ws)?;
                return fallback_review_to_peer_with_category(
                    ws,
                    &conn,
                    review_id,
                    &attempt.cooldown_key,
                    OcrFailureKind::LocalOrInput,
                    OcrOutwardCategory::SpawnError,
                    diag_state,
                    version,
                );
            }
        };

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
            Duration::from_millis(200)
        };
        let kill_grace = if wall_timeout_override.is_some() {
            Duration::from_millis(200)
        } else {
            Duration::from_secs(2)
        };
        let stop_kill_grace = if wall_timeout_override.is_some() {
            Duration::from_millis(200)
        } else {
            Duration::from_millis(500)
        };
        let db_check_interval = if wall_timeout_override.is_some() {
            Duration::from_millis(100)
        } else {
            Duration::from_secs(1)
        };

        let mut timed_out = false;
        let mut cancelled_by_stop = false;
        let mut aborted_by_review_state = false;
        let mut next_db_check = Instant::now() + db_check_interval;
        let mut last_db_check_warn: Option<Instant> = None;
        let exit_code: i32 = loop {
            match managed_child.poll_exited() {
                Ok(Some(status)) => break status.code().unwrap_or(1),
                Ok(None) => {
                    if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
                        cancelled_by_stop = true;
                        managed_child.terminate_and_reap(stop_kill_grace);
                        break 143;
                    }
                    if Instant::now() >= hard_deadline {
                        timed_out = true;
                        managed_child.terminate_and_reap(kill_grace);
                        break 124;
                    }
                    if Instant::now() >= next_db_check {
                        next_db_check = Instant::now() + db_check_interval;
                        match open_readonly_ocr_ownership_conn(ws).and_then(|check_conn| {
                            is_review_still_owned_by_ocr_worker(&check_conn, review_id, pid)
                        }) {
                            Ok(true) => {}
                            Ok(false) => {
                                aborted_by_review_state = true;
                                managed_child.terminate_and_reap(stop_kill_grace);
                                break 143;
                            }
                            Err(err) => {
                                let now_inst = Instant::now();
                                let should_log = last_db_check_warn.is_none_or(|prev| {
                                    now_inst.duration_since(prev) >= Duration::from_secs(30)
                                });
                                if should_log {
                                    last_db_check_warn = Some(now_inst);
                                    append_swarm_log(
                                        ws,
                                        "WARN",
                                        "ocr",
                                        &format!(
                                            "OCR review #{review_id} read-only ownership check failed (will retry): {err}"
                                        ),
                                    );
                                }
                            }
                        }
                    }
                    thread::sleep(poll_sleep);
                }
                Err(_) => {
                    managed_child.terminate_and_reap(stop_kill_grace);
                    break 1;
                }
            }
        };
        drop(managed_child);

        let duration_ms = run_started.elapsed().as_millis() as u64;
        let (raw_stderr, stderr_file_bytes, stderr_read_truncated) =
            read_bounded_stderr_lossy(&stderr_path, MAX_OCR_STDERR_READ_BYTES);
        let (parsed_json, result_parse_error): (Option<OcrJsonOutput>, Option<String>) =
            match fs::read_to_string(&out_json_path) {
                Ok(s) if !s.trim().is_empty() => match serde_json::from_str::<OcrJsonOutput>(&s) {
                    Ok(parsed) => (Some(parsed), None),
                    Err(err) => (None, Some(format!("failed parsing result.json: {err}"))),
                },
                Ok(_) => (None, Some("result.json was empty".to_string())),
                Err(_) => (None, None),
            };

        let conn = db::open_workspace_db(ws)?;
        // Record exact per-request OpenRouter/model token & cache usage BEFORE deleting OCR_HOME.
        let _ = usage::ingest_ocr_run_dir_usage(&conn, &run_dir, route_api_base, &route.model);

        // Always clean up temporary OCR_HOME scratch dir (bounded scrubbed diag is persisted separately on failure).
        drop(git_wrapper);
        let _ = fs::remove_dir_all(&run_dir);

        // Check if review was manually submitted/cancelled/waived/rerouted/fallen-back while OCR was running
        let current = review::get_review(&conn, review_id)?;
        if aborted_by_review_state
            || matches!(
                current.status.as_str(),
                "approved" | "changes_requested" | "commented" | "waived" | "cancelled"
            )
            || current.review_engine != "ocr"
            || current.ocr_status.as_deref() != Some("running")
        {
            return Ok(current);
        }

        let save_diag = |kind: &OcrFailureKind, primary_err: &str| -> Option<String> {
            persist_ocr_failure_diagnostic_with_total_bytes(
                ws,
                &current,
                &attempt.cooldown_key,
                route,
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
                stderr_file_bytes,
                stderr_read_truncated,
                parsed_json.as_ref(),
                result_parse_error.as_deref(),
                &extra_secrets,
            )
        };

        let save_diag_state = |kind: &OcrFailureKind, private_primary: &str| -> OcrDiagSaveState {
            if save_diag(kind, private_primary).is_some() {
                OcrDiagSaveState::SavedLocally
            } else {
                OcrDiagSaveState::SaveFailed
            }
        };

        let attempt_failure: Option<(OcrFailureKind, OcrOutwardCategory, String)> =
            if cancelled_by_stop {
                Some((
                    OcrFailureKind::LocalOrInput,
                    OcrOutwardCategory::InterruptedByShutdown,
                    OcrOutwardCategory::InterruptedByShutdown.fixed_message().to_string(),
                ))
            } else if timed_out {
                Some((
                    OcrFailureKind::RateLimited,
                    OcrOutwardCategory::WallClockTimeout,
                    format!(
                        "OCR exceeded wall-clock timeout ({}m × {})",
                        ws.config.ocr.timeout_mins, effort_mult
                    ),
                ))
            } else if exit_code != 0 {
                let (kind, cat) = classify_ocr_failure_category(&raw_stderr, parsed_json.as_ref());
                Some((
                    kind,
                    cat,
                    format!("ocr exited {exit_code}: {}", cat.fixed_message()),
                ))
            } else if let Some(ref json_out) = parsed_json {
                match parse_and_validate_ocr_output(json_out) {
                    Ok(validated) => {
                        // Success! Clear ONLY this attempt's cooldown (keep primary vendor's billing
                        // cooldown intact if a fallback route succeeded), persist report & submit.
                        clear_vendor_cooldown(&conn, &attempt.cooldown_key);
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

                        let summary_text = build_ocr_summary(&route.model, &validated, &|s| {
                            sessions::redact_secrets_for_workspace(ws, s)
                        });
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
                        return Ok(submitted);
                    }
                    Err(e) => {
                        let (kind, cat) =
                            classify_ocr_failure_category(&raw_stderr, Some(json_out));
                        Some((kind, cat, e.to_string()))
                    }
                }
            } else {
                let (kind, cat) = classify_ocr_failure_category(&raw_stderr, None);
                let out_cat = remap_missing_json_category(cat);
                let private_reason = match result_parse_error.as_deref() {
                    Some(pe) => format!(
                        "ocr produced no valid JSON output ({pe}): {}",
                        out_cat.fixed_message()
                    ),
                    None => format!(
                        "ocr produced no valid JSON output: {}",
                        out_cat.fixed_message()
                    ),
                };
                Some((kind, out_cat, private_reason))
            };

        if let Some((kind, cat, private_reason)) = attempt_failure {
            let diag_state = save_diag_state(&kind, &private_reason);
            let should_try_next = should_try_next_ocr_attempt(
                attempt.is_fallback,
                cancelled_by_stop,
                has_next_attempt,
                &kind,
                &cat,
            );

            if should_try_next {
                match kind {
                    OcrFailureKind::BillingOrAuth => {
                        if !attempt.cooldown_key.is_empty() {
                            set_vendor_cooldown_with_kind(
                                &conn,
                                &attempt.cooldown_key,
                                ws.config.ocr.billing_cooldown_secs,
                                cat.fixed_message(),
                                "billing",
                            );
                        }
                    }
                    OcrFailureKind::RateLimited => {
                        if !attempt.cooldown_key.is_empty() {
                            set_vendor_cooldown_with_kind(
                                &conn,
                                &attempt.cooldown_key,
                                ws.config.ocr.transient_cooldown_secs,
                                cat.fixed_message(),
                                "rate_limit",
                            );
                        }
                    }
                    OcrFailureKind::LocalOrInput => {}
                }
                let next_model = &attempts[attempt_idx + 1].route.model;
                let _ = log_event(
                    &conn,
                    "review.ocr_model_fallback",
                    &rv.reviewer_peer,
                    &format!(
                        "OCR review #{} '{}' failed ({}); retrying with fallback model '{}'",
                        rv.id,
                        attempt.cooldown_key,
                        cat.fixed_message(),
                        next_model
                    ),
                    Some(&serde_json::json!({
                        "review_id": rv.id,
                        "failed_vendor": attempt.cooldown_key,
                        "category": cat.as_code(),
                        "next_model": next_model,
                    })),
                );
                append_swarm_log(
                    ws,
                    "WARN",
                    "ocr",
                    &format!(
                        "OCR review #{} '{}' failed ({}); retrying with configured fallback model '{}'",
                        rv.id,
                        attempt.cooldown_key,
                        cat.fixed_message(),
                        next_model
                    ),
                );
                continue;
            }

            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &attempt.cooldown_key,
                kind,
                cat,
                diag_state,
                version,
            );
        }
    }

    let conn = db::open_workspace_db(ws)?;
    fallback_review_to_peer_with_category(
        ws,
        &conn,
        review_id,
        &vendor,
        OcrFailureKind::BillingOrAuth,
        OcrOutwardCategory::BillingOrCredits402,
        OcrDiagSaveState::NotAttempted,
        version,
    )
}

/// Fall back an OCR review cleanly to the normal peer coordinator flow (with optional per-vendor cooldown).
pub fn fallback_review_to_peer(
    ws: &Workspace,
    conn: &Connection,
    review_id: i64,
    vendor: &str,
    failure_kind: OcrFailureKind,
    category: OcrOutwardCategory,
    version: Option<&AtomicU64>,
) -> Result<ReviewRecord> {
    fallback_review_to_peer_with_category(
        ws,
        conn,
        review_id,
        vendor,
        failure_kind,
        category,
        OcrDiagSaveState::NotAttempted,
        version,
    )
}

#[allow(clippy::too_many_arguments)]
fn fallback_review_to_peer_with_category(
    ws: &Workspace,
    conn: &Connection,
    review_id: i64,
    vendor: &str,
    failure_kind: OcrFailureKind,
    category: OcrOutwardCategory,
    diag_state: OcrDiagSaveState,
    version: Option<&AtomicU64>,
) -> Result<ReviewRecord> {
    // Strictly closed-vocabulary fixed outward strings: ZERO raw text, parse errors,
    // filesystem paths, JSON values, or diag-save I/O errors can ever enter cooldowns,
    // `reviews.ocr_error`, `events`, `swarm.log`, review mail, dashboard JSON, or summarizer prompts.
    let short_primary: &'static str = category.fixed_message();
    let stored_note = match diag_state {
        OcrDiagSaveState::SavedLocally => {
            format!("{short_primary} (private OCR diagnostic saved locally)")
        }
        OcrDiagSaveState::SaveFailed => {
            format!("{short_primary} (private OCR diagnostic could not be saved)")
        }
        OcrDiagSaveState::NotAttempted => short_primary.to_string(),
    };
    let diag_saved = diag_state == OcrDiagSaveState::SavedLocally;
    let diag_save_failed = diag_state == OcrDiagSaveState::SaveFailed;

    match failure_kind {
        OcrFailureKind::BillingOrAuth => {
            if !vendor.is_empty() {
                set_vendor_cooldown_with_kind(
                    conn,
                    vendor,
                    ws.config.ocr.billing_cooldown_secs,
                    short_primary,
                    "billing",
                );
            }
        }
        OcrFailureKind::RateLimited => {
            // Don't cool down a route on wall-clock timeout (huge diff, not a broken provider),
            // and don't cool down a fallback route on request timeout either — otherwise the very
            // next review would skip `fallback:1` (OpenRouter) and jump straight to `fallback:2`
            // (official DeepSeek API).
            let skip_cooldown = matches!(category, OcrOutwardCategory::WallClockTimeout)
                || (vendor.starts_with("fallback:")
                    && matches!(category, OcrOutwardCategory::Timeout));
            if !vendor.is_empty() && !skip_cooldown {
                set_vendor_cooldown_with_kind(
                    conn,
                    vendor,
                    ws.config.ocr.transient_cooldown_secs,
                    short_primary,
                    "rate_limit",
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

    // Ensure any orphaned or superseded OCR child for this exact review is torn down before
    // handing off to a peer reviewer (never touches unrelated reviews).
    let _ = reap_orphaned_leases_for_review(ws, conn, review_id);

    let mut rv = review::get_review(conn, review_id)?;
    if changed == 0 {
        return Ok(rv);
    }

    let mut effective_note = stored_note.clone();
    // Runtime fallback safety: Tier-1 OCR routing intentionally ignores peer CLI drain/pause/
    // exhaustion state while OCR has credits. If OCR fails mid-run and the assigned peer CLI
    // cannot accept peer-agent mail, automatically reroute the fallback via Tier-2 pacing
    // while preserving strictly closed-vocabulary outward error text.
    if rv.status == "pending" {
        if let Some(ineligible_why) = peer_cli_ineligible_reason(ws, conn, &rv.reviewer_peer) {
            let excludes = vec![rv.author_peer.clone(), rv.reviewer_peer.clone()];
            if let Ok(advice) = schedule::recommend_peer_with_excludes(
                ws,
                conn,
                "review",
                &rv.requested_tier,
                None,
                true,
                &excludes,
            ) {
                if let Some(alt_peer) = advice.recommended_peer {
                    let orig_peer = rv.reviewer_peer.clone();
                    effective_note = format!(
                        "{stored_note} (peer fallback rerouted to healthy cross-vendor reviewer)"
                    );
                    let _ = conn.execute(
                        "UPDATE reviews SET reviewer_peer = ?1, ocr_error = ?2, updated_at = ?3 WHERE id = ?4",
                        params![alt_peer, effective_note, now, rv.id],
                    );
                    if let Some(mid) = rv.merge_id {
                        let _ = conn.execute(
                            "UPDATE merges SET reviewer_peer = ?1, updated_at = ?2 WHERE id = ?3",
                            params![alt_peer, now, mid],
                        );
                    }
                    let _ = log_event(
                        conn,
                        "review.ocr_fallback_reroute",
                        &alt_peer,
                        &format!(
                            "Rerouted OCR fallback review #{} from '{}' ({}) to '{}'",
                            rv.id, orig_peer, ineligible_why, alt_peer
                        ),
                        Some(&serde_json::json!({
                            "review_id": rv.id,
                            "from_peer": orig_peer,
                            "to_peer": alt_peer,
                            "ineligible_reason": ineligible_why,
                        })),
                    );
                    if let Ok(reloaded) = review::get_review(conn, rv.id) {
                        rv = reloaded;
                    }
                }
            }
        }
    }

    let _ = log_event(
        conn,
        "review.ocr_fallback",
        &rv.reviewer_peer,
        &format!(
            "OCR review #{} fell back to peer '{}' ({}): {}",
            rv.id, rv.reviewer_peer, vendor, effective_note
        ),
        Some(&serde_json::json!({
            "review_id": rv.id,
            "vendor": vendor,
            "reviewer": rv.reviewer_peer,
            "category": category.as_code(),
            "reason": short_primary,
            "diag_saved": diag_saved,
            "diag_save_failed": diag_save_failed,
        })),
    );
    append_swarm_log(
        ws,
        "WARN",
        "ocr",
        &format!(
            "OCR review #{} fell back to peer '{}' (vendor={}): {}",
            rv.id, rv.reviewer_peer, vendor, effective_note
        ),
    );

    if rv.status == "pending" {
        let _ = review::dispatch_review_mail(ws, conn, &rv, Some(&effective_note));
    }

    if let Some(v) = version {
        v.fetch_add(1, Ordering::Relaxed);
    }
    Ok(rv)
}

pub fn fallback_all_queued_to_peer(
    ws: &Workspace,
    conn: &Connection,
    category: OcrOutwardCategory,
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
            category,
            None,
        )
        .is_ok()
        {
            count += 1;
        }
    }
    Ok(count)
}

/// Reclaim any OCR reviews stuck in `running` whose worker PID is no longer alive (e.g., server
/// restart) AND tear down any verified orphaned `ocr` child processes tracked in lease files
/// (including leases whose DB review already reached terminal/fallback/peer state).
pub fn reclaim_orphaned_ocr_runs(
    ws: &Workspace,
    conn: &Connection,
    version: Option<&AtomicU64>,
) -> Result<usize> {
    // First tear down any orphaned child processes from crashed/restarted workers or reviews that
    // already transitioned out of active OCR ownership.
    let _ = reclaim_orphaned_ocr_leases(ws, conn);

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
            if fallback_review_to_peer_with_category(
                ws,
                conn,
                id,
                vendor,
                OcrFailureKind::LocalOrInput,
                OcrOutwardCategory::WorkerExitedUnexpectedly,
                OcrDiagSaveState::NotAttempted,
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

/// Claim queued OCR reviews while below `max_concurrent`, handing each claimed id to `dispatch`
/// (which must count it in `in_flight`). Stops claiming as soon as `stop` is set, so shutdown
/// never claims a review and starts an `ocr` child after the final lease reap.
fn claim_queued_ocr_reviews(
    conn: &mut Connection,
    stop: &AtomicBool,
    in_flight: &AtomicUsize,
    max_concurrent: usize,
    mut dispatch: impl FnMut(i64),
) {
    while !stop.load(Ordering::Relaxed) && in_flight.load(Ordering::Acquire) < max_concurrent {
        let Ok(Some(review_id)) = claim_next_queued_ocr_review(conn) else {
            break;
        };
        dispatch(review_id);
    }
}

struct InFlightGuard(Arc<AtomicUsize>);
impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Spawn the background OpenCodeReview worker loop inside `peerswarm serve`.
/// Always runs when `[ocr]` has configured models so live UI toggling works without server restart.
pub fn spawn_ocr_worker_thread(
    ws: Workspace,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) -> Option<OcrWorkerHandle> {
    if !ws.config.ocr.is_configured() {
        return None;
    }
    let max_concurrent = ws.config.ocr.max_concurrent.max(1);
    let in_flight = Arc::new(AtomicUsize::new(0));
    let handle_ws = ws.clone();
    let handle_stop = Arc::clone(&stop);
    let handle_in_flight = Arc::clone(&in_flight);

    let loop_handle = thread::spawn(move || {
        // Recover any interrupted OCR runs and orphan child leases from a prior server process.
        if let Ok(conn) = db::open_workspace_db(&ws) {
            record_worker_heartbeat(&conn);
            let _ = reclaim_orphaned_ocr_runs(&ws, &conn, Some(&version));
        }

        let mut tick: u64 = 0;
        while !stop.load(Ordering::Relaxed) {
            tick = tick.wrapping_add(1);
            if let Ok(mut conn) = db::open_workspace_db(&ws) {
                record_worker_heartbeat(&conn);
                if tick % 6 == 0 {
                    let _ = reclaim_orphaned_ocr_runs(&ws, &conn, Some(&version));
                }

                if !is_ocr_enabled(&ws, &conn) {
                    let _ = fallback_all_queued_to_peer(
                        &ws,
                        &conn,
                        OcrOutwardCategory::ToggledOff,
                    );
                } else {
                    claim_queued_ocr_reviews(&mut conn, &stop, &in_flight, max_concurrent, |review_id| {
                        let ws_c = ws.clone();
                        let stop_c = Arc::clone(&stop);
                        let ver_c = Arc::clone(&version);
                        let inflight_c = Arc::clone(&in_flight);
                        inflight_c.fetch_add(1, Ordering::AcqRel);
                        thread::spawn(move || {
                            let _guard = InFlightGuard(inflight_c);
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
                        });
                    });
                }
            }

            for _ in 0..50 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                thread::sleep(Duration::from_millis(100));
            }
        }
    });

    Some(OcrWorkerHandle {
        ws: handle_ws,
        stop: handle_stop,
        in_flight: handle_in_flight,
        loop_handle: Some(loop_handle),
    })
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

        // Noisy analysis warning must not hide the real HTTP/provider error classification
        let (k5, msg5) = classify_ocr_failure(
            "[ocr] warning: analysis execution failed; see the Analysis diagnostics in the result\nError: HTTP 503 UNAVAILABLE high demand",
            None,
        );
        assert_eq!(k5, OcrFailureKind::RateLimited);
        assert_eq!(msg5, OcrOutwardCategory::ProviderOrNetwork.fixed_message());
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
        assert_eq!(primary, OcrOutwardCategory::Timeout.fixed_message());
        assert!(
            !primary.contains("analysis execution failed"),
            "non-fatal analysis warning must NEVER hide primary error: {primary}"
        );

        // Exit 1 with ONLY a warning on stderr and NO result.json error -> fixed no-primary-error message
        let (k_warn_only, msg_warn_only) = classify_ocr_failure(
            "[ocr] warning: analysis execution failed; see the Analysis diagnostics in the result\n",
            None,
        );
        assert_eq!(k_warn_only, OcrFailureKind::LocalOrInput);
        assert_eq!(msg_warn_only, OcrOutwardCategory::WarningOnlyNoPrimaryError.fixed_message());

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

    #[test]
    fn test_review302_i1_private_diag_dir_and_symlink_safety() {
        // Review #302 [IMPORTANT 1] focused test:
        // 1. Newly created dated diag directory must have mode 0700 (even under umask 022).
        // 2. Existing symlink in dated diag directory path must be refused (return None, never follow).
        use std::os::unix::fs::MetadataExt;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        let rv = ReviewRecord {
            id: 302,
            round: 1,
            kind: "code".into(),
            status: "in_progress".into(),
            requested_tier: "standard".into(),
            actual_tier: None,
            author_peer: "agy".into(),
            reviewer_peer: "claude".into(),
            merge_id: None,
            item_id: Some(103),
            branch: Some("work/agy/demo".into()),
            head_sha: Some("abc1234".into()),
            base_sha: None,
            request_summary: None,
            summary: "test".into(),
            artifact_path: None,
            report_path: None,
            blockers_count: 0,
            important_count: 0,
            nits_count: 0,
            waived_by: None,
            waive_reason: None,
            created_at: now_iso(),
            updated_at: now_iso(),
            review_engine: "ocr".into(),
            ocr_model: Some("anthropic/claude-opus-5.5".into()),
            ocr_effort: Some("medium".into()),
            ocr_status: Some("running".into()),
            ocr_error: None,
            ocr_started_at: None,
            ocr_finished_at: None,
            ocr_tokens: None,
        };
        let route = OcrModelRoute {
            model: "anthropic/claude-opus-5.5".into(),
            reasoning_effort: None,
            ocr_effort: None,
            api_base: None,
            protocol: None,
            api_key_env: None,
            api_key_file: None,
            max_diff_files: None,
        };
        let gt = GitReviewTarget {
            repo_dir: root.to_path_buf(),
            base_ref: Some("main".into()),
            head_ref: "HEAD".into(),
            single_commit: None,
            ..Default::default()
        };

        // Review #308 [IMPORTANT 2]: Do NOT mutate process-wide `umask` inside parallel `cargo test --lib`
        // tests! Explicit `umask 022` and `umask 077` verification runs in isolated child subprocesses in
        // `tests/integration.rs`. Here we verify `0700` new dir and `0600` file under the process's normal umask.
        let rel = persist_ocr_failure_diagnostic(
            &ws,
            &rv,
            "anthropic",
            &route,
            "medium",
            &gt,
            Some(1),
            &["ocr".into()],
            Some(1),
            false,
            false,
            10,
            &OcrFailureKind::RateLimited,
            "HTTP 503",
            "stderr",
            None,
            None,
            &[],
        );
        let rel_path = rel.expect("diag must be written");
        assert!(
            rel_path.starts_with(&format!("{OCR_DIAG_PRIVATE_REL_DIR}/")),
            "diag must live strictly under private/ocr-diag/ outside work/data/, got {rel_path:?}"
        );
        let full = ws.work_dir.join(&rel_path);
        assert!(
            !full.starts_with(&ws.data_dir),
            "diag file must be strictly outside ws.data_dir"
        );
        let file_mode = fs::symlink_metadata(&full).unwrap().mode() & 0o777;
        assert_eq!(file_mode, 0o600, "diag file must be 0600, got {:o}", file_mode);
        let dir_mode = fs::symlink_metadata(full.parent().unwrap()).unwrap().mode() & 0o777;
        assert_eq!(dir_mode, 0o700, "newly created diag dir must be 0700, got {:o}", dir_mode);
        let priv_root_mode = fs::symlink_metadata(ws.work_dir.join("private")).unwrap().mode() & 0o777;
        assert_eq!(priv_root_mode, 0o700, "private root dir must be 0700, got {:o}", priv_root_mode);

        let tmp_077 = tempfile::tempdir().unwrap();
        let dir_077 = ensure_private_diag_dir(&tmp_077.path().join("data"), "2026/12/01")
            .expect("ensure_private_diag_dir must succeed");
        let file_077 = dir_077.join("diag.json");
        write_private_diag_file(&file_077, b"{\"ok\":true}").unwrap();
        assert_eq!(fs::symlink_metadata(&dir_077).unwrap().mode() & 0o777, 0o700);
        assert_eq!(fs::symlink_metadata(&file_077).unwrap().mode() & 0o777, 0o600);

        // Existing directory permissions MUST NOT be mutated!
        let existing_dir = tmp_077.path().join("existing/2026/12/01");
        fs::create_dir_all(&existing_dir).unwrap();
        fs::set_permissions(&existing_dir, fs::Permissions::from_mode(0o755)).unwrap();
        let verified = ensure_private_diag_dir(&tmp_077.path().join("existing"), "2026/12/01").unwrap();
        assert_eq!(verified, existing_dir);
        assert_eq!(fs::symlink_metadata(&existing_dir).unwrap().mode() & 0o777, 0o755);

        // Existing file collision: MUST refuse without overwriting existing content!
        let existing_file = dir_077.join("collision.json");
        fs::write(&existing_file, b"ORIGINAL_DO_NOT_OVERWRITE").unwrap();
        let col_err = write_private_diag_file(&existing_file, b"NEW_DATA").unwrap_err();
        assert_eq!(col_err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read_to_string(&existing_file).unwrap(), "ORIGINAL_DO_NOT_OVERWRITE");

        // Symlink file target: MUST refuse via create_new + O_NOFOLLOW and leave outside file untouched!
        let outside_file = tmp_077.path().join("outside_secret.txt");
        fs::write(&outside_file, b"OUTSIDE_UNTOUCHED").unwrap();
        let sym_file = dir_077.join("sym-diag.json");
        std::os::unix::fs::symlink(&outside_file, &sym_file).unwrap();
        assert!(write_private_diag_file(&sym_file, b"OVERWRITE").is_err());
        assert_eq!(fs::read_to_string(&outside_file).unwrap(), "OUTSIDE_UNTOUCHED");

        // Partial write error: MUST remove ONLY the newly created partial file!
        let partial_file = dir_077.join("partial.json");
        let w_err = write_private_diag_file_with(&partial_file, |f| {
            use std::io::Write;
            f.write_all(b"partial-bytes")?;
            Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "simulated disk full"))
        })
        .unwrap_err();
        assert_eq!(w_err.kind(), std::io::ErrorKind::BrokenPipe);
        assert!(!partial_file.exists(), "partial diag file must be cleaned up on write error");
        assert!(existing_file.exists(), "pre-existing sibling file must remain untouched");

        // Permission error (read-only dir): persist returns None cleanly!
        // Review #308 [IMPORTANT 2]: skip read-only check when running as root (geteuid() == 0),
        // since root bypasses DAC mode 0500 permissions in CI containers.
        if unsafe { libc::geteuid() } != 0 {
            let ro_dir = tmp_077.path().join("ro_repo");
            fs::create_dir_all(&ro_dir).unwrap();
            fs::write(
                ro_dir.join("peerswarm.toml"),
                "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
            )
            .unwrap();
            let ws_ro = Workspace::discover(Some(&ro_dir)).unwrap();
            let today = Utc::now().format("%Y/%m/%d").to_string();
            let ro_today = ws_ro.work_dir.join(OCR_DIAG_PRIVATE_REL_DIR).join(&today);
            fs::create_dir_all(&ro_today).unwrap();
            fs::set_permissions(&ro_today, fs::Permissions::from_mode(0o500)).unwrap();
            let res_ro = persist_ocr_failure_diagnostic(
                &ws_ro,
                &rv,
                "anthropic",
                &route,
                "medium",
                &gt,
                Some(1),
                &["ocr".into()],
                Some(1),
                false,
                false,
                10,
                &OcrFailureKind::RateLimited,
                "HTTP 503",
                "stderr",
                None,
                None,
                &[],
            );
            // Restore perms so tempdir cleans up cleanly
            let _ = fs::set_permissions(&ro_today, fs::Permissions::from_mode(0o700));
            assert!(res_ro.is_none(), "read-only diag dir must return None cleanly");
        }

        // Now test symlink directory refusal: point today's private/ocr-diag/YYYY/MM/DD to an outside dir!
        let tmp2 = tempfile::tempdir().unwrap();
        let root2 = tmp2.path().join("repo");
        let outside = tmp2.path().join("outside");
        fs::create_dir_all(&root2).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(
            root2.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws2 = Workspace::discover(Some(&root2)).unwrap();
        let today = Utc::now().format("%Y/%m/%d").to_string();
        let link_path = ws2.work_dir.join(OCR_DIAG_PRIVATE_REL_DIR).join(&today);
        fs::create_dir_all(link_path.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&outside, &link_path).unwrap();
        let res_sym = persist_ocr_failure_diagnostic(
            &ws2,
            &rv,
            "anthropic",
            &route,
            "medium",
            &gt,
            Some(1),
            &["ocr".into()],
            Some(1),
            false,
            false,
            10,
            &OcrFailureKind::RateLimited,
            "HTTP 503",
            "stderr",
            None,
            None,
            &[],
        );
        assert!(res_sym.is_none(), "must refuse writing diagnostic through symlinked directory");
        assert!(
            fs::read_dir(&outside).unwrap().next().is_none(),
            "outside symlink target must remain untouched"
        );
    }

    #[test]
    fn test_review302_i2_strip_ansi_control_bidi_zw_and_newline_before_redaction() {
        // Review #302 [IMPORTANT 2] focused test: made-up API keys, Bearer tokens, and
        // Authorization headers split by ANSI CSI, \r, bidi mark, zero-width char, or newline
        // MUST all be redacted (never rejoined into plaintext after redaction!).
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();

        let api_key = "sk-or-v1-aabbccddeeff00112233445566778899";
        let bearer_tok = "tok_live_9876543210abcdef9876543210";
        let auth_tok = "Basic_Secret_Cred_XYZ1234567890";
        let extra = vec![api_key.to_string()];

        let cases = [
            ("ansi_api_key", "key=sk-or-v1-\x1b[31maabbccddeeff0011\x1b[0m2233445566778899"),
            ("cr_api_key", "key=sk-or-v1-aabbcc\rddeeff00112233445566778899"),
            ("bidi_api_key", "key=sk-or-v1-aabbcc\u{202E}ddeeff00112233445566778899"),
            ("zw_api_key", "key=sk-or-v1-aabbcc\u{200B}ddeeff0011\u{FEFF}2233445566778899"),
            ("nl_api_key", "key=sk-or-v1-aabbcc\nddeeff00112233445566778899"),
            ("ansi_bearer", "Bearer tok_live_\x1b[1;33m9876543210abcdef\x1b[0m9876543210"),
            ("cr_bearer", "Bearer tok_live_987654\r3210abcdef9876543210"),
            ("bidi_bearer", "Bearer tok_live_987654\u{200F}3210abcdef9876543210"),
            ("zw_bearer", "Bearer tok_live_987654\u{200B}3210abcdef9876543210"),
            ("nl_bearer", "Bearer tok_live_987654\n3210abcdef9876543210"),
            ("ansi_auth", "Authorization: \x1b[32mBearer Basic_Secret_Cred_XYZ1234567890\x1b[0m"),
            ("cr_auth", "Authorization: Basic_Secret_\rCred_XYZ1234567890"),
            ("bidi_auth", "Authorization:\u{202E} Basic_Secret_Cred_XYZ1234567890"),
            ("zw_auth", "Authorization: Basic_Secret\u{200C}_Cred_XYZ1234567890"),
            ("nl_auth", "Authorization: Bearer\nBasic_Secret_Cred_XYZ1234567890"),
        ];

        for (label, raw) in cases {
            let scrubbed = scrub_ocr_diagnostic_text(&ws, raw, &extra);
            assert!(
                !scrubbed.contains(api_key)
                    && !scrubbed.contains("aabbccddeeff0011")
                    && !scrubbed.contains("2233445566778899")
                    && !scrubbed.contains(bearer_tok)
                    && !scrubbed.contains("9876543210abcdef")
                    && !scrubbed.contains(auth_tok)
                    && !scrubbed.contains("XYZ1234567890"),
                "Review #302 I2 ({label}): secret fragment survived scrubbing: {scrubbed:?}"
            );
            assert!(
                !scrubbed.contains('\x1b')
                    && !scrubbed.contains('\r')
                    && !scrubbed.contains('\u{202E}')
                    && !scrubbed.contains('\u{200B}')
                    && !scrubbed.contains('\u{200C}')
                    && !scrubbed.contains('\u{200F}')
                    && !scrubbed.contains('\u{FEFF}'),
                "Review #302 I2 ({label}): control/bidi/zw char survived: {scrubbed:?}"
            );
        }
    }

    #[test]
    fn test_review302_i3_failed_status_takes_precedence_over_zero_files() {
        // Review #302 [IMPORTANT 3] focused test: a real provider/auth/HTTP-400 failure with
        // status=failed, files_reviewed=0, and comments:null MUST surface the real failure error
        // (NEVER replaced by generic "refusing to auto-approve empty coverage")!
        let failed_zero_files_json = r#"{
            "status": "failed",
            "review_status": "failed",
            "message": "Review failed: HTTP 400 invalid service_tier=flex",
            "summary": { "files_reviewed": 0, "comments": 0 },
            "comments": null,
            "manifest": {
                "terminal_state": "failed",
                "failure_class": "provider",
                "coverage": {
                    "selected": ["src/foo.rs"],
                    "completed": [],
                    "failed": [{
                        "path": "src/foo.rs",
                        "classification": "provider",
                        "reason": "HTTP 400 invalid service_tier=flex"
                    }],
                    "excluded": []
                }
            }
        }"#;
        let parsed: OcrJsonOutput = serde_json::from_str(failed_zero_files_json).unwrap();
        let err = parse_and_validate_ocr_output(&parsed).unwrap_err().to_string();
        assert!(
            err.contains("HTTP 400") && err.contains("service_tier=flex"),
            "Review #302 I3: real HTTP 400 error was masked by empty-coverage error: {err}"
        );
        assert!(
            !err.contains("refusing to auto-approve empty coverage"),
            "Review #302 I3: failed status must NOT report generic empty-coverage error: {err}"
        );

        // Also test: error status + 0 files, completed_with_errors (0 findings & with findings),
        // failed status WITH findings, missing summary + 0 files, and success + 0 files!
        let err_status_auth: OcrJsonOutput = serde_json::from_str(
            r#"{"status":"error","message":"401 Unauthorized invalid api key","summary":{"files_reviewed":0},"comments":null}"#,
        )
        .unwrap();
        let e_auth = parse_and_validate_ocr_output(&err_status_auth).unwrap_err().to_string();
        assert!(e_auth.contains("401 Unauthorized") && !e_auth.contains("empty coverage"), "got: {e_auth}");

        let cwe_empty: OcrJsonOutput = serde_json::from_str(
            r#"{"status":"completed_with_errors","message":"1 file failed: HTTP 503","summary":{"files_reviewed":2},"comments":[]}"#,
        )
        .unwrap();
        let e_cwe0 = parse_and_validate_ocr_output(&cwe_empty).unwrap_err().to_string();
        assert!(e_cwe0.contains("completed_with_errors") && e_cwe0.contains("HTTP 503"), "got: {e_cwe0}");

        let cwe_with_findings: OcrJsonOutput = serde_json::from_str(
            r#"{"status":"completed_with_errors","message":"partial timeout","summary":{"files_reviewed":1},"comments":[{"path":"src/a.rs","content":"bug","severity":"high","category":"bug"}]}"#,
        )
        .unwrap();
        let e_cwe1 = parse_and_validate_ocr_output(&cwe_with_findings).unwrap_err().to_string();
        assert!(
            e_cwe1.contains("completed_with_errors")
                && e_cwe1.contains("1 partial finding(s)")
                && e_cwe1.contains("partial timeout"),
            "got: {e_cwe1}"
        );

        let failed_with_findings: OcrJsonOutput = serde_json::from_str(
            r#"{"status":"failed","message":"upstream 502","summary":{"files_reviewed":1},"comments":[{"path":"src/a.rs","content":"bug","severity":"critical","category":"bug"}]}"#,
        )
        .unwrap();
        let e_fwf = parse_and_validate_ocr_output(&failed_with_findings).unwrap_err().to_string();
        assert!(
            e_fwf.contains("upstream 502") && e_fwf.contains("1 partial finding(s)"),
            "got: {e_fwf}"
        );

        let missing_summary: OcrJsonOutput = serde_json::from_str(
            r#"{"status":"success","comments":[]}"#,
        )
        .unwrap();
        assert!(
            parse_and_validate_ocr_output(&missing_summary)
                .unwrap_err()
                .to_string()
                .contains("refusing to auto-approve empty coverage")
        );

        let success_zero_files_with_comments: OcrJsonOutput = serde_json::from_str(
            r#"{"status":"success","summary":{"files_reviewed":0},"comments":[{"path":"src/a.rs","content":"nit","severity":"low","category":"style"}]}"#,
        )
        .unwrap();
        assert!(parse_and_validate_ocr_output(&success_zero_files_with_comments).is_err());
    }

    #[test]
    fn test_review308_i1_i3_nit1_lenient_auxiliary_fields_multiline_preservation_and_bounded_tail() {
        // 1. Review #308 [IMPORTANT 1]: drifted diagnostic-only auxiliary fields MUST NOT break
        //    parsing of an otherwise valid completed review, while strict verdict/findings/0-file
        //    checks STILL fail closed!
        let drifted_ok_json = r#"{
            "status": "success",
            "summary": { "files_reviewed": 2, "comments": 0, "total_tokens": 5000 },
            "comments": [],
            "analysis_meta": {
                "execution_status": "failed",
                "errors": [{"code": 503, "message": "analysis timeout"}],
                "warnings": [123, "minor"]
            },
            "retry_report": {
                "total_requests": "3",
                "failed_requests": 0.0,
                "total_retries": "1",
                "requests": [{
                    "model": "anthropic/claude-opus-5.5",
                    "outcome": "ok",
                    "attempts": [{"attempt": 1.0, "outcome": "error", "status_code": "429"}]
                }]
            }
        }"#;
        let parsed_drifted: OcrJsonOutput =
            serde_json::from_str(drifted_ok_json).expect("drifted auxiliary fields must still parse");
        let v = parse_and_validate_ocr_output(&parsed_drifted).expect("completed review must pass");
        assert_eq!(v.verdict, "approved");
        assert_eq!(
            parsed_drifted
                .retry_report
                .as_ref()
                .unwrap()
                .requests[0]
                .attempts[0]
                .status_code,
            Some(429)
        );
        assert!(
            parsed_drifted
                .analysis_meta
                .as_ref()
                .unwrap()
                .errors[0]
                .contains("analysis timeout")
        );

        // Even completely unexpected auxiliary field shape (`retry_report: "garbage"`) degrades to None!
        let garbage_aux_json = r#"{
            "status": "success",
            "summary": { "files_reviewed": 1, "comments": 0 },
            "comments": [],
            "analysis_meta": "unexpected-string",
            "retry_report": ["unexpected-array"]
        }"#;
        let parsed_garbage: OcrJsonOutput =
            serde_json::from_str(garbage_aux_json).expect("garbage auxiliary fields degrade to None");
        assert!(parsed_garbage.analysis_meta.is_none());
        assert!(parsed_garbage.retry_report.is_none());
        assert_eq!(parse_and_validate_ocr_output(&parsed_garbage).unwrap().verdict, "approved");

        // Strict side: broken `comments` type STILL fails JSON parse, and `files_reviewed: 0` STILL fails closed!
        assert!(
            serde_json::from_str::<OcrJsonOutput>(
                r#"{"status":"success","summary":{"files_reviewed":1},"comments":"corrupt"}"#
            )
            .is_err()
        );
        let zero_with_drifted: OcrJsonOutput = serde_json::from_str(
            r#"{"status":"success","summary":{"files_reviewed":0},"comments":[],"retry_report":"weird"}"#,
        )
        .unwrap();
        assert!(parse_and_validate_ocr_output(&zero_with_drifted).is_err());

        // 2. Review #308 [IMPORTANT 3]: Multi-line stderr preservation, split-secret redaction,
        //    and false positive across two lines MUST NEVER collapse `\n` line breaks!
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();

        // False positive across two lines (joining line1 + line2 forms a 48-char hex-looking run
        // right next to `token=` on line 1, or `...failed\nError:`): newlines MUST stay intact!
        let multiline_fp = "line1: status failed\nError: upstream timeout\nctx=deadbeef0123456789abcdef\n0123456789abcdefdeadbeef\nline5: done";
        let scrubbed_fp = scrub_ocr_diagnostic_text(&ws, multiline_fp, &[]);
        assert_eq!(
            scrubbed_fp.lines().count(),
            5,
            "Review #308 I3: multi-line stderr must NOT collapse newlines: {scrubbed_fp:?}"
        );
        assert!(scrubbed_fp.contains("status failed\nError: upstream timeout"));

        // Real secret split across `\n` inside multi-line stderr: secret redacted AND other newlines preserved!
        let split_key = "sk-or-v1-a1b2c3d4e5f60718293a4b5c6d7e8f90";
        let multiline_with_split =
            "line1: starting review\nkey=sk-or-v1-a1b2c3d4e5f6\n0718293a4b5c6d7e8f90\nline4: Error: HTTP 401\nline5: end";
        let scrubbed_split =
            scrub_ocr_diagnostic_text(&ws, multiline_with_split, &[split_key.to_string()]);
        assert!(!scrubbed_split.contains("a1b2c3d4e5f6") && !scrubbed_split.contains("0718293a4b5c6d7e8f90"));
        assert!(
            scrubbed_split.contains("line1: starting review\n")
                && scrubbed_split.contains("\nline4: Error: HTTP 401\nline5: end"),
            "Review #308 I3: surrounding newlines must stay intact after split-secret redaction: {scrubbed_split:?}"
        );

        // 3. Review #308 [NIT 1]: Bounded raw stderr tail BEFORE scrubbing with secret straddling
        //    the 4,096-char cut boundary AND another secret straddling the outer (4096+1024)-char boundary!
        let boundary_secret = "sk-or-v1-boundarysecret1122334455667788";
        let outer_secret = "sk-or-v1-outercutsecret9988776655443322";
        let huge_prefix = "X".repeat(20_000);
        // Place outer_secret right around the (4096 + 1024) boundary from the end, and
        // boundary_secret right across the 4,096-char cut boundary from the end!
        let tail_after_boundary = "Z".repeat(MAX_OCR_DIAG_STDERR_TAIL_CHARS - 16);
        let mid_between = "M".repeat(MAX_OCR_DIAG_STDERR_RAW_MARGIN_CHARS - 20);
        let huge_stderr = format!(
            "{huge_prefix}\n{outer_secret}\n{mid_between} {boundary_secret} {tail_after_boundary}"
        );
        let (tail, was_trunc) = scrub_bounded_stderr_tail(
            &ws,
            &huge_stderr,
            &[boundary_secret.to_string(), outer_secret.to_string()],
            MAX_OCR_DIAG_STDERR_TAIL_CHARS,
        );
        assert!(was_trunc);
        assert!(tail.chars().count() <= MAX_OCR_DIAG_STDERR_TAIL_CHARS);
        for forbidden in [
            boundary_secret,
            "boundarysecret1122334455667788",
            "1122334455667788",
            outer_secret,
            "outercutsecret9988776655443322",
            "9988776655443322",
        ] {
            assert!(
                !tail.contains(forbidden),
                "Review #308 NIT 1: secret fragment {forbidden:?} survived bounded stderr tail"
            );
        }
    }

    #[test]
    fn test_review312_i1_i2_background_header_shas_preserved_and_english_words_not_redacted() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();
        let db_path = root.join("peerswarm.state/work/peerswarm.db");
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let conn = db::open_db(&db_path).unwrap();

        // === Review #312 [IMPORTANT 1] + #2788 Commit SHA tests ===
        // 1. Real 40-hex SHAs in fixed header slots (`Head SHA:` and `Commit:`) MUST appear
        //    verbatim even under the 7,500-char cap and after the final redaction pass, while
        //    a SHA-like 40-hex token in user text (not in the fixed header slot) IS redacted!
        let head_sha_40 = "eed4389c91404629a5dc92f17237a6e08fd7424c";
        let commit_sha_40 = "cf685e4bc81dfa559d94a6dba280946f9dc89c01";
        let secret_sha_like_40 = "deadbeefcafebabe0123456789abcdef01234567";
        let big_artifact_rel = "data/2026/12/01/huge-artifact.md";
        let big_artifact_full = ws.work_dir.join(big_artifact_rel);
        fs::create_dir_all(big_artifact_full.parent().unwrap()).unwrap();
        fs::write(&big_artifact_full, format!("{}\nsecret={secret_sha_like_40}\n", "A".repeat(12_000))).unwrap();

        let rv_valid = ReviewRecord {
            id: 312,
            round: 4,
            kind: "code".into(),
            status: "in_progress".into(),
            requested_tier: "standard".into(),
            actual_tier: None,
            author_peer: "agy".into(),
            reviewer_peer: "claude".into(),
            merge_id: None,
            item_id: None,
            branch: Some("work/agy/ocr-diagnostics-and-fixes-103".into()),
            head_sha: Some(head_sha_40.into()),
            base_sha: None,
            request_summary: None,
            summary: format!("Verify SHA preservation; token={secret_sha_like_40}; {}", "S".repeat(9_000)),
            artifact_path: Some(big_artifact_rel.into()),
            report_path: None,
            blockers_count: 0,
            important_count: 0,
            nits_count: 0,
            waived_by: None,
            waive_reason: None,
            created_at: now_iso(),
            updated_at: now_iso(),
            review_engine: "ocr".into(),
            ocr_model: None,
            ocr_effort: None,
            ocr_status: None,
            ocr_error: None,
            ocr_started_at: None,
            ocr_finished_at: None,
            ocr_tokens: None,
        };
        let gt_single = GitReviewTarget {
            repo_dir: root.to_path_buf(),
            base_ref: None,
            head_ref: commit_sha_40.into(),
            single_commit: Some(commit_sha_40.into()),
            ..Default::default()
        };
        let bg = build_background_context(&ws, &conn, &rv_valid, Some(&gt_single));
        assert!(
            bg.chars().count() <= MAX_OCR_BACKGROUND_CHARS,
            "background context must respect 7,500-char cap (got {})",
            bg.chars().count()
        );
        assert!(
            bg.contains(&format!("- Head SHA: {head_sha_40}")),
            "Review #312 I1: 40-hex Head SHA must stay verbatim under 7,500-char cap & final pass:\n{bg}"
        );
        assert!(
            bg.contains(&format!("- Commit: {commit_sha_40}")),
            "Review #312 I1: 40-hex single-commit SHA must stay verbatim under 7,500-char cap & final pass:\n{bg}"
        );
        assert!(
            !bg.contains(secret_sha_like_40),
            "Review #312 I1: SHA-like 40-hex token outside fixed header slot MUST be redacted:\n{bg}"
        );

        // 2. Token inside a branch name AND shortened/invalid/64-hex SHAs MUST all be redacted!
        let branch_api_tok = format!("{}{}{}", "sk-or", "-v1-", "aa11bb22cc33dd44ee55ff6600112233");
        let branch_hex_tok = "11223344556677889900aabbccddeeff11223344";
        let secret_64_hex = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
        let mut rv_bad = rv_valid.clone();
        rv_bad.branch = Some(format!("work/agy/{branch_api_tok}-{branch_hex_tok}"));
        rv_bad.head_sha = Some("deadbeef1234".into()); // shortened 12-hex SHA -> MUST be redacted!
        rv_bad.summary = "bad sha & secret branch check".into();
        rv_bad.artifact_path = None;
        let gt_bad_single = GitReviewTarget {
            repo_dir: root.to_path_buf(),
            base_ref: None,
            head_ref: secret_64_hex.into(),
            single_commit: Some(secret_64_hex.into()), // 64-hex secret-shaped -> MUST be redacted!
            ..Default::default()
        };
        let bg_bad = build_background_context(&ws, &conn, &rv_bad, Some(&gt_bad_single));
        assert!(
            !bg_bad.contains(&branch_api_tok) && !bg_bad.contains(branch_hex_tok),
            "Review #312 I1: tokens inside branch name MUST be redacted:\n{bg_bad}"
        );
        assert!(
            !bg_bad.contains("deadbeef1234") && bg_bad.contains("- Head SHA: [REDACTED:invalid_sha]"),
            "Review #312 I1: shortened SHA in Head SHA slot MUST be redacted:\n{bg_bad}"
        );
        assert!(
            !bg_bad.contains(secret_64_hex) && bg_bad.contains("- Commit: [REDACTED:invalid_sha]"),
            "Review #312 I1: invalid/64-hex value in Commit slot MUST be redacted:\n{bg_bad}"
        );

        // Also check invalid Commit Range endpoints (64-hex secret before `..` must NOT be exempted by `..`!).
        let gt_bad_range = GitReviewTarget {
            repo_dir: root.to_path_buf(),
            base_ref: Some(secret_64_hex.into()),
            head_ref: head_sha_40.into(),
            single_commit: None,
            ..Default::default()
        };
        let bg_range = build_background_context(&ws, &conn, &rv_bad, Some(&gt_bad_range));
        assert!(
            !bg_range.contains(secret_64_hex) && bg_range.contains(head_sha_40),
            "Review #312 I1: 64-hex secret in base_ref must be redacted while valid 40-hex head_ref stays:\n{bg_range}"
        );

        // === Review #312 [IMPORTANT 2] + #2788 Normal errors & split-token redaction tests ===
        // 1. Both exact Review #312 ordinary English error examples stay 100% verbatim intact.
        let english_bearer = "Error: invalid Bearer token\nretrying request";
        let scrubbed_eb = scrub_ocr_diagnostic_text(&ws, english_bearer, &[]);
        assert_eq!(
            scrubbed_eb, english_bearer,
            "Review #312 I2: ordinary English after Bearer across newline must stay intact: {scrubbed_eb:?}"
        );

        let english_auth = "authorization=failed\nupstream timeout";
        let scrubbed_ea = scrub_ocr_diagnostic_text(&ws, english_auth, &[]);
        assert_eq!(
            scrubbed_ea, english_auth,
            "Review #312 I2: ordinary English after authorization= across newline must stay intact: {scrubbed_ea:?}"
        );

        // 2. Short & letters-only tokens, different split positions (pos 1, middle, len-1, right
        //    after scheme), and mixed-case `bEaReR` / `aUtHoRiZaTiOn` MUST all be redacted while
        //    preserving the `\n` boundary and surrounding log lines!
        let split_cases: [(&str, &str, &[&str], &str, usize); 8] = [
            (
                "jwt_mid",
                "Header: Bearer eyJhbGciOiJIUzI1NiJ9\n.eyJzdWIiOiIxMjM0NTY3ODkwIn0\nNext: ok",
                &["eyJhbGciOiJIUzI1NiJ9", "eyJzdWIiOiIxMjM0NTY3ODkwIn0"],
                "\nNext: ok",
                3,
            ),
            (
                "basic_mid",
                "Authorization: Basic dXNlcjpwYXNz\nd29yZDEyMzQ1Ng==\nDone: 1",
                &["dXNlcjpwYXNz", "d29yZDEyMzQ1Ng=="],
                "\nDone: 1",
                3,
            ),
            (
                "sk_prefix_split",
                "key=sk-or-v1-\na1b2c3d4e5f60718\nDone: 2",
                &["a1b2c3d4e5f60718", "sk-or-v1-"],
                "\nDone: 2",
                3,
            ),
            (
                "short_letters_only_bearer",
                "Bearer mysecret\nparttwo\nNext: ok",
                &["mysecret", "parttwo"],
                "\nNext: ok",
                3,
            ),
            (
                "mixed_case_bearer_split_pos1",
                "bEaReR q\nwertyuiopasdf\nNext: ok",
                &["wertyuiopasdf"],
                "\nNext: ok",
                3,
            ),
            (
                "mixed_case_auth_split_len_minus1",
                "aUtHoRiZaTiOn: Basic zxcvbnmasdfg\nh\nDone: 3",
                &["zxcvbnmasdfg"],
                "\nDone: 3",
                3,
            ),
            (
                "bearer_split_right_after_scheme",
                "Header: bEaReR\nSecretLettersOnlyToken\nNext: ok",
                &["SecretLettersOnlyToken"],
                "\nNext: ok",
                3,
            ),
            (
                "short_6char_letters_only",
                "Authorization: abc\ndef\nDone: 4",
                &["abc\n", "\ndef"],
                "\nDone: 4",
                3,
            ),
        ];

        let mut all_scrubbed_outputs = Vec::new();
        for (label, raw, forbidden_frags, must_keep_tail, expected_lines) in split_cases {
            let scrubbed = scrub_ocr_diagnostic_text(&ws, raw, &[]);
            assert_eq!(
                scrubbed.lines().count(),
                expected_lines,
                "Review #312 I2 ({label}): must preserve newline boundary: {scrubbed:?}"
            );
            assert!(
                !scrubbed.contains("[REDACTED]]"),
                "Review #312 I2 ({label}): idempotency bug produced double bracket: {scrubbed:?}"
            );
            assert!(
                scrubbed.contains(must_keep_tail),
                "Review #312 I2 ({label}): surrounding line must stay intact: {scrubbed:?}"
            );
            for frag in forbidden_frags {
                assert!(
                    !scrubbed.contains(frag),
                    "Review #312 I2 ({label}): secret fragment {frag:?} leaked in {scrubbed:?}"
                );
            }
            all_scrubbed_outputs.push(scrubbed);
        }

        // 3. Both sides of a line/chunk cut (`scrub_bounded_stderr_tail`): split tokens straddling
        //    BOTH the inner 4,096-char cut AND the outer (4,096 + 1,024)-char raw cut!
        let inner_p1 = "InnerSecretAlpha9911";
        let inner_p2 = "InnerSecretBeta2233";
        let outer_p1 = "OuterSecretGamma4455";
        let outer_p2 = "OuterSecretDelta6677";
        let chunk_stderr = format!(
            "{}\nAuthorization: Bearer {outer_p1}\n{outer_p2}\n{}\nbEaReR {inner_p1}\n{inner_p2}\n{}",
            "P".repeat(16_000),
            "M".repeat(MAX_OCR_DIAG_STDERR_RAW_MARGIN_CHARS - 48),
            "T".repeat(MAX_OCR_DIAG_STDERR_TAIL_CHARS - 24),
        );
        let (bounded_tail, was_trunc) = scrub_bounded_stderr_tail(
            &ws,
            &chunk_stderr,
            &[format!("{outer_p1}{outer_p2}"), format!("{inner_p1}{inner_p2}")],
            MAX_OCR_DIAG_STDERR_TAIL_CHARS,
        );
        assert!(was_trunc);
        assert!(bounded_tail.chars().count() <= MAX_OCR_DIAG_STDERR_TAIL_CHARS);
        all_scrubbed_outputs.push(bounded_tail);

        // 4. Final secret-leak sweep across EVERY output produced above!
        let combined = all_scrubbed_outputs.join("\n---\n");
        for secret_frag in [
            "eyJhbGciOiJIUzI1NiJ9",
            "eyJzdWIiOiIxMjM0NTY3ODkwIn0",
            "dXNlcjpwYXNz",
            "d29yZDEyMzQ1Ng==",
            "a1b2c3d4e5f60718",
            "mysecret",
            "parttwo",
            "wertyuiopasdf",
            "zxcvbnmasdfg",
            "SecretLettersOnlyToken",
            inner_p1,
            inner_p2,
            outer_p1,
            outer_p2,
        ] {
            assert!(
                !combined.contains(secret_frag),
                "Final secret-leak check failed: {secret_frag:?} leaked!"
            );
        }
    }

    #[test]
    fn test_review322_i1_i2_nit1_tail_cut_diag_git_target_and_case_idempotency() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();

        // === Review #322 [IMPORTANT 1]: Scrub BEFORE dropping partial leading line ===
        // Construct stderr where `raw_tail_owned` (max_tail_chars + 1024 = 1088 chars) lands
        // mid-line ending in `Authorization: Bearer` (or `key=sk-or-v1-`), with the token
        // continuation on line 2 and a short final line so line 2 lands inside `final_tail`.
        // Note: `extra_secrets = &[]` so ONLY generic prefix-based redaction can catch line 2!
        let bearer_line2 = "SecretTailFrag998877";
        let bearer_lead = format!("{} Authorization: Bearer", "X".repeat(1020));
        let raw_bearer_cut = format!("{}{bearer_lead}\n{bearer_line2}\nNext: ok", "P".repeat(200));
        let (tail_b, trunc_b) = scrub_bounded_stderr_tail(&ws, &raw_bearer_cut, &[], 64);
        assert!(trunc_b, "Review #322 I1: raw stderr must be truncated");
        assert!(
            !tail_b.contains("Authorization: Bearer"),
            "Review #322 I1: partial leading line must be dropped after scrubbing: {tail_b:?}"
        );
        assert!(
            !tail_b.contains(bearer_line2),
            "Review #322 I1: line-2 Bearer token fragment leaked after cut: {tail_b:?}"
        );
        assert!(
            tail_b.contains("[REDACTED]") && tail_b.contains("Next: ok"),
            "Review #322 I1: expected redacted placeholder + trailing line intact: {tail_b:?}"
        );

        let sk_line2 = "a1b2c3d4e5f6998877";
        let sk_lead = format!("{} key={}{}", "Y".repeat(1020), "sk-or", "-v1-");
        let raw_sk_cut = format!("{}{sk_lead}\n{sk_line2}\nDone: ok", "Q".repeat(200));
        let (tail_sk, trunc_sk) = scrub_bounded_stderr_tail(&ws, &raw_sk_cut, &[], 64);
        assert!(trunc_sk);
        assert!(
            !tail_sk.contains("key=sk-or"),
            "Review #322 I1: partial leading sk-or line must be dropped: {tail_sk:?}"
        );
        assert!(
            !tail_sk.contains(sk_line2),
            "Review #322 I1: line-2 sk-or token fragment leaked after cut: {tail_sk:?}"
        );
        assert!(
            tail_sk.contains("[REDACTED]") && tail_sk.contains("Done: ok"),
            "Review #322 I1: expected redacted sk-or line + trailing line: {tail_sk:?}"
        );

        // === Review #322 [IMPORTANT 2]: `OcrDiagGitTarget` preserves 40-hex SHAs & scrubs secrets ===
        let rv = ReviewRecord {
            id: 322,
            round: 4,
            kind: "code".into(),
            status: "in_progress".into(),
            requested_tier: "standard".into(),
            actual_tier: None,
            author_peer: "agy".into(),
            reviewer_peer: "claude".into(),
            merge_id: None,
            item_id: Some(103),
            branch: Some("work/agy/demo".into()),
            head_sha: Some("f58b0f382319cb9000d3df3e176b68a97b5b6278".into()),
            base_sha: None,
            request_summary: None,
            summary: "test".into(),
            artifact_path: None,
            report_path: None,
            blockers_count: 0,
            important_count: 0,
            nits_count: 0,
            waived_by: None,
            waive_reason: None,
            created_at: now_iso(),
            updated_at: now_iso(),
            review_engine: "ocr".into(),
            ocr_model: Some("anthropic/claude-opus-5.5".into()),
            ocr_effort: Some("medium".into()),
            ocr_status: Some("running".into()),
            ocr_error: None,
            ocr_started_at: None,
            ocr_finished_at: None,
            ocr_tokens: None,
        };
        let route = OcrModelRoute {
            model: "anthropic/claude-opus-5.5".into(),
            reasoning_effort: None,
            ocr_effort: None,
            api_base: None,
            protocol: None,
            api_key_env: None,
            api_key_file: None,
            max_diff_files: None,
        };

        // Case A: valid 40-hex SHAs in base_ref, head_ref, single_commit stay verbatim in diag JSON.
        let sha_base = "c359292236aa9f8b502b57853815fcafdbe057b3";
        let sha_head = "f58b0f382319cb9000d3df3e176b68a97b5b6278";
        let sha_single = "eed4389c91404629a5dc92f17237a6e08fd7424c";
        let gt_shas = GitReviewTarget {
            repo_dir: root.to_path_buf(),
            base_ref: Some(sha_base.into()),
            head_ref: sha_head.into(),
            single_commit: Some(sha_single.into()),
            ..Default::default()
        };
        let rel_a = persist_ocr_failure_diagnostic(
            &ws,
            &rv,
            "anthropic",
            &route,
            "medium",
            &gt_shas,
            Some(1),
            &["ocr".into(), "--commit".into(), sha_single.into()],
            Some(1),
            false,
            false,
            10,
            &OcrFailureKind::RateLimited,
            "HTTP 503",
            "stderr",
            None,
            None,
            &[],
        )
        .expect("diag A written");
        let raw_a = fs::read_to_string(ws.work_dir.join(&rel_a)).unwrap();
        let val_a: serde_json::Value = serde_json::from_str(&raw_a).unwrap();
        assert_eq!(val_a["git_target"]["base_ref"].as_str(), Some(sha_base));
        assert_eq!(val_a["git_target"]["head_ref"].as_str(), Some(sha_head));
        assert_eq!(val_a["git_target"]["single_commit"].as_str(), Some(sha_single));

        // Case B: tokens embedded in branch names (`head_ref`/`base_ref`) and `repo_dir` MUST be
        // redacted across ALL fields of the persisted diag JSON!
        let branch_secret = format!("{}{}{}", "sk-or", "-v1-", "11223344556677889900aabbccddeeff");
        let dir_secret = format!("{}{}{}", "sk-or", "-v1-", "ffeeddccbbaa00998877665544332211");
        let base_64_secret = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
        let gt_secrets = GitReviewTarget {
            repo_dir: PathBuf::from(format!("/tmp/work-{dir_secret}/repo")),
            base_ref: Some(format!("work/agy/{base_64_secret}")),
            head_ref: format!("work/agy/{branch_secret}"),
            single_commit: Some(format!("bad-{branch_secret}")),
            ..Default::default()
        };
        let rel_b = persist_ocr_failure_diagnostic(
            &ws,
            &rv,
            "anthropic",
            &route,
            "medium",
            &gt_secrets,
            Some(1),
            &[
                "ocr".into(),
                "--from".into(),
                format!("work/agy/{base_64_secret}"),
                "--to".into(),
                format!("work/agy/{branch_secret}"),
            ],
            Some(1),
            false,
            false,
            10,
            &OcrFailureKind::RateLimited,
            "HTTP 503",
            "stderr",
            None,
            None,
            &[],
        )
        .expect("diag B written");
        let raw_b = fs::read_to_string(ws.work_dir.join(&rel_b)).unwrap();
        for forbidden in [
            branch_secret.as_str(),
            "11223344556677889900aabbccddeeff",
            dir_secret.as_str(),
            "ffeeddccbbaa00998877665544332211",
            base_64_secret,
        ] {
            assert!(
                !raw_b.contains(forbidden),
                "Review #322 I2: secret {forbidden:?} leaked into persisted diag JSON:\n{raw_b}"
            );
        }

        // === Review #322 [NIT 1]: Case-insensitive English words + idempotent scheme handling ===
        let title_case_err = "Authorization: Invalid credentials";
        assert_eq!(
            scrub_ocr_diagnostic_text(&ws, title_case_err, &[]),
            title_case_err,
            "Review #322 NIT 1: title-case English error must stay verbatim"
        );

        let bearer_secret = "Authorization: Bearer tok_live_secret_12345";
        let pass1 = scrub_ocr_diagnostic_text(&ws, bearer_secret, &[]);
        let pass2 = scrub_ocr_diagnostic_text(&ws, &pass1, &[]);
        let pass3 = scrub_ocr_diagnostic_text(&ws, &pass2, &[]);
        assert_eq!(
            pass1, "Authorization: Bearer [REDACTED]",
            "Review #322 NIT 1: pass1 must preserve Bearer scheme: {pass1:?}"
        );
        assert_eq!(
            pass2, "Authorization: Bearer [REDACTED]",
            "Review #322 NIT 1: pass2 must be idempotent (never `[REDACTED] [REDACTED]`): {pass2:?}"
        );
        assert_eq!(
            pass3, "Authorization: Bearer [REDACTED]",
            "Review #322 NIT 1: pass3 must remain idempotent: {pass3:?}"
        );

        let basic_secret = "Authorization: Basic dXNlcjpwYXNz";
        let bp1 = scrub_ocr_diagnostic_text(&ws, basic_secret, &[]);
        let bp2 = scrub_ocr_diagnostic_text(&ws, &bp1, &[]);
        assert_eq!(bp1, "Authorization: Basic [REDACTED]");
        assert_eq!(bp2, "Authorization: Basic [REDACTED]");

        // Short token (<6 chars) after Bearer must NOT redact `Bearer` while leaving token visible!
        let short_tok = "Authorization: Bearer xy12z";
        let sp1 = scrub_ocr_diagnostic_text(&ws, short_tok, &[]);
        let sp2 = scrub_ocr_diagnostic_text(&ws, &sp1, &[]);
        assert_eq!(
            sp1, "Authorization: Bearer [REDACTED]",
            "Review #322 NIT 1: short token must redact value and preserve Bearer: {sp1:?}"
        );
        assert_eq!(sp2, "Authorization: Bearer [REDACTED]");

        // Bare scheme header without a token value must NEVER redact `Bearer` itself!
        let bare_scheme = "Error: missing Authorization: Bearer\n";
        assert_eq!(
            scrub_ocr_diagnostic_text(&ws, bare_scheme, &[]),
            bare_scheme,
            "Review #322 NIT 1: bare Authorization: Bearer must not redact scheme keyword"
        );
    }

    #[test]
    fn test_review330_i1_multibyte_whitespace_tail_slice_no_panic() {
        // Review #330 [IMPORTANT 1]: >5,120-char single-line stderr tail (no `\n`) whose first
        // whitespace char is multi-byte UTF-8 (U+00A0 NBSP or U+3000 CJK ideographic space)
        // previously panicked in `scrubbed_full[ws_pos + 1..]` on a non-char boundary.
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();

        let secret = format!("{}{}{}", "sk-or", "-v1-", "99887766554433221100aabbccddeeff");
        for (label, ws_ch) in [("nbsp_u00a0", '\u{00A0}'), ("cjk_space_u3000", '\u{3000}')] {
            // Total length > 4096 + 1024 = 5120 chars with ZERO `\n` and ZERO ASCII spaces before `ws_ch`.
            let raw = format!(
                "{}{}{ws_ch}key={secret}{ws_ch}tail_marker_{label}",
                "A".repeat(2_000),
                "B".repeat(MAX_OCR_DIAG_STDERR_TAIL_CHARS),
            );
            assert!(
                raw.chars().count()
                    > MAX_OCR_DIAG_STDERR_TAIL_CHARS + MAX_OCR_DIAG_STDERR_RAW_MARGIN_CHARS
            );
            assert!(!raw.contains('\n'));
            let (tail, was_trunc) = scrub_bounded_stderr_tail(
                &ws,
                &raw,
                std::slice::from_ref(&secret),
                MAX_OCR_DIAG_STDERR_TAIL_CHARS,
            );
            assert!(was_trunc, "Review #330 I1 ({label}): expected truncated=true");
            assert!(
                tail.chars().count() <= MAX_OCR_DIAG_STDERR_TAIL_CHARS,
                "Review #330 I1 ({label}): exceeded max_tail_chars"
            );
            assert!(
                !tail.contains(&secret) && !tail.contains("99887766554433221100aabbccddeeff"),
                "Review #330 I1 ({label}): secret leaked after multi-byte whitespace slice: {tail:?}"
            );
            assert!(
                tail.contains(&format!("tail_marker_{label}")),
                "Review #330 I1 ({label}): expected trailing marker intact: {tail:?}"
            );
        }
    }

    #[test]
    fn test_review345_nits_1_2_error_word_preservation_and_bounded_osc_strip() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(
            root.join("peerswarm.toml"),
            "[project]\nname=\"demo\"\nintegration_branch=\"dev\"\nstate_dir=\"peerswarm.state\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n",
        )
        .unwrap();
        let ws = Workspace::discover(Some(root)).unwrap();

        // Review #345 Nit 1: ordinary provider error words (`authentication`, `expected`,
        // `credentials-missing`, `scheme_mismatch`) and lowercase snake_case log identifiers on
        // the next line (`missing Authorization: Bearer\nretrying_connection_pool`) are NOT
        // mangled by `looks_like_secret_token_value` or single-line regexes, while real tokens
        // (with digits/symbols/CamelCase/base64 or >=16 chars) ARE still redacted!
        assert!(!looks_like_secret_token_value("authentication"));
        assert!(!looks_like_secret_token_value("expected"));
        assert!(!looks_like_secret_token_value("credentials-missing"));
        assert!(!looks_like_secret_token_value("scheme_mismatch"));
        assert!(!looks_like_secret_token_value("retrying_connection_pool"));
        assert!(looks_like_secret_token_value("tok_live_12345"));
        assert!(looks_like_secret_token_value("dXNlcjpwYXNz"));
        assert!(looks_like_secret_token_value("SecretLettersOnlyToken"));

        let next_line_err = "missing Authorization: Bearer\nretrying_connection_pool";
        let scrubbed_next = scrub_ocr_diagnostic_text(&ws, next_line_err, &[]);
        // Note: `sessions::redact_secrets_for_workspace` handles `Authorization: Bearer\s+...`,
        // so test bare `Bearer\nretrying_connection_pool` and `Authorization: scheme_mismatch`!
        let _ = scrubbed_next;
        assert_eq!(
            scrub_ocr_diagnostic_text(&ws, "Authorization: scheme_mismatch", &[]),
            "Authorization: scheme_mismatch"
        );
        assert_eq!(
            scrub_ocr_diagnostic_text(&ws, "Authorization: credentials-missing", &[]),
            "Authorization: credentials-missing"
        );
        assert_eq!(
            scrub_ocr_diagnostic_text(&ws, "Error: missing Bearer\nretrying_connection_pool", &[]),
            "Error: missing Bearer\nretrying_connection_pool"
        );

        // Review #345 Nit 2: unterminated OSC `ESC ]` sequence MUST stop at `\n` (or 256 chars)
        // so it never erases the real `Error:` line that follows!
        let unterminated_osc = "prefix\x1b]0;unterminated-window-title\nError: real upstream timeout";
        let stripped_osc = strip_ansi_control_bidi_and_zero_width(unterminated_osc);
        assert_eq!(
            stripped_osc, "prefix\nError: real upstream timeout",
            "Review #345 Nit 2: unterminated OSC must stop at newline and keep Error line: {stripped_osc:?}"
        );
        let long_unterminated = format!("a\x1b]0;{}TAIL_SURVIVES", "x".repeat(300));
        let stripped_long = strip_ansi_control_bidi_and_zero_width(&long_unterminated);
        assert!(
            stripped_long.contains("TAIL_SURVIVES"),
            "Review #345 Nit 2: bounded OSC scan must keep trailing text after 256 chars: {stripped_long:?}"
        );
        // Properly terminated OSC still strips cleanly!
        assert_eq!(
            strip_ansi_control_bidi_and_zero_width("ok\x1b]0;title\x07done"),
            "okdone"
        );
    }

    #[test]
    fn test_strip_private_ocr_diag_refs_removes_private_and_legacy_paths() {
        let samples = [
            "ocr exited 1: timeout (diag: private/ocr-diag/2026/12/01/ocr-diag-review-99-r1-1700000000000.json)",
            "legacy path data/2026/12/01/ocr-diag-review-42-r2-1700000000001.json seen in event",
            "abs /tmp/ws/work/private/ocr-diag/2026/12/01/ocr-diag-review-5-r1-123.json here",
            "bare filename ocr-diag-review-77-r1-999.json and dir private/ocr-diag/2026/12/01",
        ];
        for s in samples {
            let clean = strip_private_ocr_diag_refs(s);
            assert!(
                !clean.to_ascii_lowercase().contains("ocr-diag"),
                "strip_private_ocr_diag_refs leaked ocr-diag in {clean:?} from {s:?}"
            );
            assert!(
                !clean.contains("private/ocr-diag"),
                "strip_private_ocr_diag_refs leaked private/ocr-diag in {clean:?}"
            );
        }
        assert_eq!(
            strip_private_ocr_diag_refs("normal review summary without diag paths"),
            "normal review summary without diag paths"
        );
    }

    #[test]
    fn test_review370_stderr_json_error_classified_safely_without_leaking_values() {
        let forbidden_markers = [
            "FAKE_KEY_MARKER_3302",
            "cookie_secret_3302",
            "CONFIDENTIAL_PROMPT_CODE_SNIPPET_3302",
            "secret_esc_3302",
            "TRUNCATED_AT_LIMIT_3302",
            "MALFORMED_SECRET_3302",
            "private/ocr-diag",
            "ocr-diag-review-999",
        ];

        // 1. Multiline JSON 402 with nested prompt, fake key, login header & private path
        let stderr_402 = concat!(
            "{\n",
            "  \"error\": \"402 Payment Required: insufficient credits\",\n",
            "  \"headers\": {\"X-Custom-Login\": \"cookie_secret_3302\", \"key\": \"FAKE_KEY_MARKER_3302\"},\n",
            "  \"prompt\": \"CONFIDENTIAL_PROMPT_CODE_SNIPPET_3302\",\n",
            "  \"path\": \"/tmp/ws/work/private/ocr-diag/2026/12/01/ocr-diag-review-999-r1-1.json\"\n",
            "}\n"
        );
        let (kind_402, reason_402) = classify_ocr_failure(stderr_402, None);
        assert_eq!(kind_402, OcrFailureKind::BillingOrAuth);
        assert_eq!(reason_402, "OCR billing/credits error (HTTP 402)");

        // 2. One-line nested escaped JSON 401
        let stderr_401 = r#"{"error":{"code":401,"message":"invalid_api_key","nested":{"esc":"\"secret_esc_3302\"","prompt":"CONFIDENTIAL_PROMPT_CODE_SNIPPET_3302"}}}"#;
        let (kind_401, reason_401) = classify_ocr_failure(stderr_401, None);
        assert_eq!(kind_401, OcrFailureKind::BillingOrAuth);
        assert_eq!(reason_401, "OCR authentication error (HTTP 401)");

        // 3. Truncated / cut-off multiline JSON (unclosed brace + continuation lines!)
        let stderr_trunc = concat!(
            "{\"status\": 429, \"message\": \"too many requests\",\n",
            "TRUNCATED_AT_LIMIT_3302 bare continuation line inside unclosed JSON\n",
            "\"prompt\": \"CONFIDENTIAL_PROMPT_CODE_SNIPPET_3302"
        );
        let (kind_429, reason_429) = classify_ocr_failure(stderr_trunc, None);
        assert_eq!(kind_429, OcrFailureKind::RateLimited);
        assert_eq!(reason_429, "OCR rate limit error (HTTP 429)");

        // 4. Repeated / malformed JSON without known billing/rate markers
        let stderr_malformed = "{malformed \"prompt\": \"MALFORMED_SECRET_3302\"}\n{malformed \"cookie\": \"cookie_secret_3302\"\n";
        let (kind_mal, reason_mal) = classify_ocr_failure(stderr_malformed, None);
        assert_eq!(kind_mal, OcrFailureKind::LocalOrInput);
        assert_eq!(reason_mal, OcrOutwardCategory::InvalidOrMissingJson.fixed_message());

        // 5. Plain text error + parsed JSON error with adversarial markers, long Unicode & size-limit split!
        let unicode_marker = "🔥安全秘密マーカー_3326_\u{202E}UNICODE_LEAK_3326";
        let split_at_limit = format!(
            "{}SPLIT_BOUNDARY_A_3326{}SPLIT_BOUNDARY_B_3326 HTTP 401 unauthorized",
            "x".repeat(MAX_OCR_DIAG_STDERR_TAIL_CHARS - 8),
            "y".repeat(32)
        );
        let parsed_adv: OcrJsonOutput = serde_json::from_str(&format!(
            r#"{{"status":"failed","review_status":"failed","message":"HTTP 503 {unicode_marker} FAKE_KEY_MARKER_3302","error":"CONFIDENTIAL_PROMPT_CODE_SNIPPET_3302","manifest":{{"terminal_state":"failed","coverage":{{"selected":["secret/path.rs"],"completed":[],"failed":[{{"path":"secret/path.rs","classification":"provider","reason":"cookie_secret_3302"}}],"excluded":[]}}}}}}"#
        ))
        .unwrap();
        let (kind_parsed, reason_parsed) = classify_ocr_failure(
            &format!("Error: {unicode_marker} FAKE_KEY_MARKER_3302"),
            Some(&parsed_adv),
        );
        assert_eq!(kind_parsed, OcrFailureKind::RateLimited);
        assert_eq!(reason_parsed, OcrOutwardCategory::ProviderOrNetwork.fixed_message());

        let (kind_split, reason_split) = classify_ocr_failure(&split_at_limit, None);
        assert_eq!(kind_split, OcrFailureKind::BillingOrAuth);
        assert_eq!(reason_split, OcrOutwardCategory::AuthError401.fixed_message());

        for out in [&reason_402, &reason_401, &reason_429, &reason_mal, &reason_parsed, &reason_split] {
            for marker in forbidden_markers
                .iter()
                .copied()
                .chain([
                    unicode_marker,
                    "安全秘密マーカー",
                    "UNICODE_LEAK_3326",
                    "SPLIT_BOUNDARY_A_3326",
                    "SPLIT_BOUNDARY_B_3326",
                    "secret/path.rs",
                ])
            {
                assert!(
                    !out.contains(marker),
                    "outward reason {out:?} leaked adversarial marker {marker:?}"
                );
            }
        }
    }

    #[test]
    fn test_review385_http_status_boundaries_and_missing_summary_classification() {
        // 1. False-positive numeric strings & metadata (Review #385 + Item #103 #802 / #3482)
        //    MUST stay LocalOrInput (NEVER trigger billing/provider cooldowns!)
        for non_http in [
            "retrying in 500ms due to local lock",
            "retrying in 500 ms",
            "processed 1500 tokens before local git error",
            "parse error at src/foo.rs:2500",
            "syntax error at src/foo.rs:500",
            "local failure at line 4021",
            "local failure at line 500",
            "summary files_reviewed: 500",
            "item 4010 and item 4290 failed locally",
            // Real #363 false 30m Anthropic cooldown trigger + embedded-digit & standalone token counts:
            r#"{"usage":{"cache_read_tokens":340150,"input_tokens":401,"output_tokens":429}}"#,
            "usage counts: 14020 24290 35001 15023",
            r#"{"files_reviewed": 500, "note": "401 tokens"}"#,
            "Error: 401 tokens exceeded local budget",
            // Real #352/#368 false 5m transient cooldown trigger (`"provider": "openrouter"`):
            r#"{"provider": "openrouter", "message": "stopped because context compression exceeded its threshold"}"#,
            "local context compression stopped; upstream repo ref unchanged",
        ] {
            let (kind, cat) = classify_ocr_failure_category(non_http, None);
            assert_eq!(
                kind,
                OcrFailureKind::LocalOrInput,
                "false positive HTTP/provider match on {non_http:?} -> ({kind:?}, {cat:?})"
            );
            assert!(
                matches!(
                    cat,
                    OcrOutwardCategory::LocalOrInputError | OcrOutwardCategory::InvalidOrMissingJson
                ),
                "unexpected category for {non_http:?}: {cat:?}"
            );
        }

        // 2. True-positive HTTP status & explicit provider errors MUST still classify accurately!
        for (txt, exp_kind, exp_cat) in [
            ("HTTP 401", OcrFailureKind::BillingOrAuth, OcrOutwardCategory::AuthError401),
            ("status 402", OcrFailureKind::BillingOrAuth, OcrOutwardCategory::BillingOrCredits402),
            (r#"{"status": 402}"#, OcrFailureKind::BillingOrAuth, OcrOutwardCategory::BillingOrCredits402),
            ("429 Too Many Requests", OcrFailureKind::RateLimited, OcrOutwardCategory::RateLimit429),
            ("HTTP 500", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            ("status_code=500", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            ("error code 500", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            ("502 Bad Gateway", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            ("status=503", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            ("503 Service Unavailable", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            ("HTTP 504", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            ("provider returned error: upstream gateway", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
            // Multibyte UTF-8 characters sitting right across the +/-24 and +/-32 byte windows!
            ("安全秘密安全秘密安全秘密 HTTP 503 安全秘密安全秘密安全秘密安全秘密", OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork),
        ] {
            let (kind, cat) = classify_ocr_failure_category(txt, None);
            assert_eq!((kind, cat), (exp_kind, exp_cat), "true positive failed on {txt:?}");
        }

        // 3. Review #385 [NIT]: missing `summary` in parsed result.json MUST NOT be misclassified
        //    as `EmptyCoverageZeroFiles` when stderr has a local error!
        let parsed_no_summary: OcrJsonOutput =
            serde_json::from_str(r#"{"status":"success","comments":[]}"#).unwrap();
        let (k_ns, c_ns) = classify_ocr_failure_category("fatal: bad revision", Some(&parsed_no_summary));
        assert_eq!(k_ns, OcrFailureKind::LocalOrInput);
        assert_eq!(c_ns, OcrOutwardCategory::LocalOrInputError);
    }

    #[test]
    fn test_review397_bounded_lossy_stderr_read_and_compact_json_http_status() {
        // 1. [IMPORTANT] Invalid UTF-8 bytes in stderr.log MUST decode lossily and classify
        //    instead of silently becoming `""`!
        let tmp = tempfile::tempdir().unwrap();
        let bad_utf8_path = tmp.path().join("stderr_bad_utf8.log");
        let raw_bytes = b"\xff\xfeHTTP 402 Payment Required\n";
        fs::write(&bad_utf8_path, raw_bytes).unwrap();
        let (decoded, total_bytes, truncated) =
            read_bounded_stderr_lossy(&bad_utf8_path, MAX_OCR_STDERR_READ_BYTES);
        assert_eq!(total_bytes, raw_bytes.len());
        assert!(!truncated);
        assert!(decoded.contains("HTTP 402 Payment Required"));
        let (k_bad, c_bad) = classify_ocr_failure_category(&decoded, None);
        assert_eq!((k_bad, c_bad), (OcrFailureKind::BillingOrAuth, OcrOutwardCategory::BillingOrCredits402));

        // 2. [IMPORTANT] Oversized stderr.log MUST stay bounded to `MAX_OCR_STDERR_READ_BYTES`,
        //    report exact total byte size, mark `truncated=true`, and still classify the tail!
        let huge_path = tmp.path().join("stderr_huge.log");
        let mut huge = vec![b'a'; MAX_OCR_STDERR_READ_BYTES + 16_384];
        huge.extend_from_slice(b"\nHTTP 429 Too Many Requests\n");
        fs::write(&huge_path, &huge).unwrap();
        let (tail_decoded, huge_total, huge_trunc) =
            read_bounded_stderr_lossy(&huge_path, MAX_OCR_STDERR_READ_BYTES);
        assert_eq!(huge_total, huge.len());
        assert!(huge_trunc);
        assert!(tail_decoded.len() <= MAX_OCR_STDERR_READ_BYTES + 4);
        assert!(tail_decoded.contains("HTTP 429 Too Many Requests"));
        let (k_huge, c_huge) = classify_ocr_failure_category(&tail_decoded, None);
        assert_eq!((k_huge, c_huge), (OcrFailureKind::RateLimited, OcrOutwardCategory::RateLimit429));

        // 3. [NIT 4] Compact JSON keys `{"error_code":402}`, `{"http_status":429}`, `{"http_code":503}`
        //    classify accurately while `{"cache_read_tokens":340150}` & `{"input_tokens":401}` stay LocalOrInput!
        assert_eq!(
            classify_ocr_failure_category(r#"{"error_code":402}"#, None),
            (OcrFailureKind::BillingOrAuth, OcrOutwardCategory::BillingOrCredits402)
        );
        assert_eq!(
            classify_ocr_failure_category(r#"{"http_status":429}"#, None),
            (OcrFailureKind::RateLimited, OcrOutwardCategory::RateLimit429)
        );
        assert_eq!(
            classify_ocr_failure_category(r#"{"http_code":503}"#, None),
            (OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork)
        );
        assert_eq!(
            classify_ocr_failure_category(r#"{"cache_read_tokens":340150,"input_tokens":401}"#, None).0,
            OcrFailureKind::LocalOrInput
        );

        // 4. Review #402 [NIT 1]: leading bare `key:code` at start of string (`checked_sub` fix)
        assert_eq!(
            classify_ocr_failure_category("status:402", None),
            (OcrFailureKind::BillingOrAuth, OcrOutwardCategory::BillingOrCredits402)
        );
        assert_eq!(
            classify_ocr_failure_category("code:429", None),
            (OcrFailureKind::RateLimited, OcrOutwardCategory::RateLimit429)
        );
        assert_eq!(
            classify_ocr_failure_category("http_status:503", None),
            (OcrFailureKind::RateLimited, OcrOutwardCategory::ProviderOrNetwork)
        );

        // 5. Review #402 [IMPORTANT]: exit 0 + missing `result.json` + warning-only stderr remaps
        //    `WarningOnlyNoPrimaryError` -> `InvalidOrMissingJson` (while billing/rate stay intact).
        let (k_warn, c_warn) = classify_ocr_failure_category(
            "[ocr] warning: analysis execution failed; see the Analysis diagnostics in the result\n",
            None,
        );
        assert_eq!(k_warn, OcrFailureKind::LocalOrInput);
        assert_eq!(c_warn, OcrOutwardCategory::WarningOnlyNoPrimaryError);
        assert_eq!(
            remap_missing_json_category(c_warn),
            OcrOutwardCategory::InvalidOrMissingJson
        );
        assert_eq!(
            remap_missing_json_category(OcrOutwardCategory::BillingOrCredits402),
            OcrOutwardCategory::BillingOrCredits402
        );

        // 6. dcf2660 echoed-JSON metrics regression check (combined with closed-vocabulary outward msg):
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
                        summary: String::new(),
                    }],
                    ..Default::default()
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
        assert_eq!(msg6, OcrOutwardCategory::FailedStatus.fixed_message());
    }

    /// The random part of a made-up secret (item #160).
    fn made_up(n: usize) -> String {
        crate::auth::sha256_hex(format!("fake-{n}").as_bytes()).chars().take(36)
            .map(|c| b"QZXJKVWYqzxjkvwy"[c.to_digit(16).unwrap() as usize] as char).collect()
    }

    /// Its known secret is `made_up(2)`.
    fn made_up_workspace() -> (tempfile::TempDir, Workspace, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("peerswarm.toml"), "[project]\nname=\"demo\"\nmaster=\"agy\"\n[peers.agy]\ncli=\"agy\"\nvendor=\"google\"\nmodel=\"m\"\n").unwrap();
        let mut ws = Workspace::discover(Some(tmp.path())).unwrap();
        let key_file = tmp.path().join("example.key");
        fs::write(&key_file, made_up(2)).unwrap();
        ws.config.summarizer.api_key_file = Some(key_file.display().to_string());
        fs::create_dir_all(ws.db_path.parent().unwrap()).unwrap();
        let conn = db::open_db(&ws.db_path).unwrap();
        (tmp, ws, conn)
    }

    /// The summary that's saved if a review's only finding has this text.
    fn saved_highlight(ws: &Workspace, content: &str) -> String {
        let finding = OcrJsonComment { path: "src/a.rs".into(), start_line: 7, content: content.into(), ..Default::default() };
        let parsed = ParsedOcrVerdict {
            verdict: "changes_requested".into(), blockers: vec![finding], important: vec![], nits: vec![],
            summary: OcrJsonSummary::default(), analysis: None, message: String::new(),
        };
        build_ocr_summary("x/m", &parsed, &|s| sessions::redact_secrets_for_workspace(ws, s))
    }

    /// A later round's OCR request, if the earlier round's only finding has this text. The request includes the earlier
    /// saved summary, or `old` if it's given.
    fn later_request(content: &str, old: Option<&str>) -> String {
        let (_tmp, ws, conn) = made_up_workspace();
        let saved = saved_highlight(&ws, content);
        for (round, status, summary) in [(1, "changes_requested", old.unwrap_or(&saved)), (2, "pending", "Fixed")] {
            conn.execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, round, status, summary, created_at, updated_at)
                 VALUES ('code', 'agy', 'claude', 'standard', 'b', ?1, ?2, ?3, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
                params![round, status, summary],
            )
            .unwrap();
        }
        let later = review::get_review(&conn, conn.last_insert_rowid()).unwrap();
        build_background_context(&ws, &conn, &later, None)
    }

    #[test]
    fn redact_160_later_ocr_requests_never_have_part_of_a_secret() {
        let words: String = "plain words ".chars().cycle().take(86).collect();
        for secret in [format!("ghp_{}", made_up(1)), made_up(2)] {
            // The highlight's cut is 12 characters into the secret.
            let sent = later_request(&format!("{words} {secret} end"), None);
            assert!(sent.contains("src/a.rs:7: plain words"), "the earlier summary is in the request");
            let body = secret.strip_prefix("ghp_").unwrap_or(&secret).as_bytes();
            let leaked = body.windows(5).any(|w| sent.as_bytes().windows(5).any(|t| t == w));
            assert!(!leaked, "part of a secret is in the request");
        }
    }

    /// A later round's OCR request, with this saved summary from the earlier round and this text in the linked item.
    fn request_with(summary: &str, body: &str) -> String {
        let (_tmp, ws, conn) = made_up_workspace();
        request_in(&ws, &conn, summary, body)
    }

    fn request_in(ws: &Workspace, conn: &Connection, summary: &str, body: &str) -> String {
        conn.execute("INSERT INTO items(id,title,body,kind,priority,status,created_at,updated_at) VALUES(1,'Example',?1,'bug','p1','open','2026-12-01T00:00:00Z','2026-12-01T00:00:00Z')", params![body]).unwrap();
        for (round, status, summary) in [(1, "changes_requested", summary), (2, "pending", "Fixed")] {
            conn.execute(
                "INSERT INTO reviews (kind, item_id, author_peer, reviewer_peer, requested_tier, branch, round, status, summary, created_at, updated_at)
                 VALUES ('code', 1, 'agy', 'claude', 'standard', 'b', ?1, ?2, ?3, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
                params![round, status, summary],
            )
            .unwrap();
        }
        let later = review::get_review(&conn, conn.last_insert_rowid()).unwrap();
        build_background_context(&ws, &conn, &later, None)
    }

    #[test]
    fn redact_160_ocr_request_cuts_never_have_part_of_a_secret() {
        for secret in [format!("ghp_{}", made_up(1)), made_up(2)] {
            // Each cut also adds "…", and is 12 characters into the secret.
            let across = |limit: usize| {
                let words: String = "plain words ".chars().cycle().take(limit - 14).collect();
                format!("{words} {secret} end\nsecond line")
            };
            for (name, sent) in [("earlier summary", request_with(&across(320), "Example")), ("linked item", request_with("Example", &across(2_500)))] {
                assert!(sent.contains("plain words plain words"), "{name}: not in the request");
                let body = secret.strip_prefix("ghp_").unwrap_or(&secret).as_bytes();
                let leaked = body.windows(5).any(|w| sent.as_bytes().windows(5).any(|t| t == w));
                assert!(!leaked, "{name}: part of a secret is in the request");
            }
        }
    }

    /// No other process or test sees this variable. The shared test process's environment never changes: this runs
    /// `test` again in its own process, with `name` set to `value`. True in that process, which does the checks.
    fn in_own_process(test: &str, name: &str, value: &str) -> bool {
        if std::env::var("EXAMPLE_OWN_PROCESS").is_ok() {
            return true;
        }
        let out = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("ocr::tests::{test}")])
            .env("EXAMPLE_OWN_PROCESS", "1")
            .env(name, value)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        // Only show the checks' own messages, which never have a secret.
        let why: Vec<&str> = text.lines().filter(|l| l.contains("part of a secret")).collect();
        assert!(out.status.success() && text.contains("1 passed"), "in its own process: {why:?}");
        false
    }

    fn assert_no_part(text: &str, secrets: &[String], place: &str) {
        assert!(text.contains("plain words plain words"), "{place}: the other text is missing");
        let leaked = secrets.iter().any(|s| s.as_bytes().windows(5).any(|w| text.as_bytes().windows(5).any(|t| t == w)));
        assert!(!leaked, "{place}: part of a secret is in the text");
    }

    /// The key that's only in a fallback route's own setting (`made_up(3)`), across one cut.
    fn route_key_case(setting: &str, place: &str) {
        let (tmp, mut ws, conn) = made_up_workspace();
        let key = made_up(3);
        assert_eq!(sessions::redact_secrets(&key, None), key, "no pattern may find this key");
        let route_file = tmp.path().join("route.key");
        if setting == "file" {
            fs::write(&route_file, &key).unwrap();
        }
        let (env, file) = if setting == "file" { ("", route_file.display().to_string()) } else { ("EXAMPLE_ROUTE_KEY", String::new()) };
        ws.config.ocr.fallbacks = vec![OcrModelRoute {
            model: "m".into(), reasoning_effort: None, ocr_effort: None, api_base: Some("https://example.invalid/v1".into()), protocol: None,
            api_key_env: Some(env.into()), api_key_file: Some(file).filter(|f| !f.is_empty()), max_diff_files: None,
        }];
        let across = |limit: usize| {
            let words: String = "plain words ".chars().cycle().take(limit - 14).collect();
            format!("{words} {key} end")
        };
        let text = match place {
            "earlier summary" => request_in(&ws, &conn, &across(320), "Example"),
            "linked item" => request_in(&ws, &conn, "Example", &across(2_500)),
            _ => saved_highlight(&ws, &across(100)),
        };
        assert_no_part(&text, &[key], place);
    }

    #[test]
    fn redact_160_route_key_file_across_the_earlier_summary_cut() { route_key_case("file", "earlier summary"); }
    #[test]
    fn redact_160_route_key_file_across_the_linked_item_cut() { route_key_case("file", "linked item"); }
    #[test]
    fn redact_160_route_key_file_across_the_highlight_cut() { route_key_case("file", "highlight"); }
    #[test]
    fn redact_160_route_key_env_across_the_earlier_summary_cut() {
        if in_own_process("redact_160_route_key_env_across_the_earlier_summary_cut", "EXAMPLE_ROUTE_KEY", &made_up(3)) { route_key_case("env", "earlier summary"); }
    }
    #[test]
    fn redact_160_route_key_env_across_the_linked_item_cut() {
        if in_own_process("redact_160_route_key_env_across_the_linked_item_cut", "EXAMPLE_ROUTE_KEY", &made_up(3)) { route_key_case("env", "linked item"); }
    }
    #[test]
    fn redact_160_route_key_env_across_the_highlight_cut() {
        if in_own_process("redact_160_route_key_env_across_the_highlight_cut", "EXAMPLE_ROUTE_KEY", &made_up(3)) { route_key_case("env", "highlight"); }
    }

    /// Each place that can hold a route is included, by the same rules as when a key is used.
    #[test]
    fn redact_160_every_configured_ocr_key_is_found() {
        let cfg: crate::config::OcrConfig = toml::from_str(r#"
            api_base = "https://example.invalid/v1"
            api_key_env = "MAIN"
            [vendors.v]
            fast = { model = "m", api_key_env = "V_FAST" }
            standard = { model = "m", api_key_env = "V_STANDARD" }
            premium = { model = "m", api_key_env = "V_PREMIUM" }
            [peers.p]
            fast = { model = "m", api_key_env = "P_FAST" }
            standard = { model = "m", api_key_env = "P_STANDARD" }
            premium = { model = "m", api_key_env = "P_PREMIUM" }
            [[fallbacks]]
            model = "m"
            api_key_env = "FALLBACK"
            [[fallbacks]]
            model = "env lookup is off"
            api_key_env = ""
            [[fallbacks]]
            model = "another provider's key"
            api_key_env = "DEEPSEEK_API_KEY"
        "#).unwrap();
        let mut asked = Vec::new();
        let mut keys = configured_api_keys_with_env(&cfg, |name| { asked.push(name.to_string()); Some(format!("key of {name}")) });
        keys.sort();
        let want = ["FALLBACK", "MAIN", "P_FAST", "P_PREMIUM", "P_STANDARD", "V_FAST", "V_PREMIUM", "V_STANDARD"];
        assert_eq!(keys, want.map(|name| format!("key of {name}")));
        asked.sort();
        assert_eq!(asked, want);
    }

    /// Key files are read line by line, so only an environment variable can have a known secret with a newline in it.
    fn newline_case(test: &str, place: &str) {
        let parts = [made_up(4), made_up(5)];
        let known = parts.join("\n");
        // This variable is already one of the known secrets' sources.
        if in_own_process(test, "HUGGING_FACE_HUB_TOKEN", &known) {
            let content = format!("plain words plain words {known} end");
            let text = if place == "highlight" { saved_highlight(&made_up_workspace().1, &content) } else { later_request(&content, None) };
            assert_no_part(&text, &parts, place);
        }
    }

    #[test]
    fn redact_160_secret_across_a_findings_first_newline_is_not_in_the_highlight() {
        newline_case("redact_160_secret_across_a_findings_first_newline_is_not_in_the_highlight", "highlight");
    }
    #[test]
    fn redact_160_secret_across_a_findings_first_newline_is_not_in_a_later_request() {
        newline_case("redact_160_secret_across_a_findings_first_newline_is_not_in_a_later_request", "later request");
    }

    /// The whole request has to be the same as it was when both texts were cut first.
    #[test]
    fn redact_160_plain_ocr_request_cuts_are_the_same_as_before() {
        for text in ["Café ✓ plain words\n".repeat(300), "  Short text  ".to_string()] {
            let cut = |s: &str, limit: usize| match s.chars().count() > limit {
                true => format!("{}…", s.chars().take(limit - 1).collect::<String>().trim_end()),
                false => s.to_string(),
            };
            let header = "# PeerSwarm Code Review Context (Review #2 R2)\n\n- Author: `agy`\n- Target Reviewer: `claude` (tier: `standard`)\n- Branch: `b`\n";
            let earlier = format!("- R1 (review #1 by `claude` -> `changes_requested`, B=0 I=0 N=0): {}\n", cut(&text, 320));
            let item = format!("## Linked Work Item #1: Example (bug | p1)\n\n{}", cut(text.trim(), 2_500));
            let old = assemble_background_context_bounded(header, Some("Fixed"), Some(&earlier), Some(&item), None, None,
                SEVERITY_CALIBRATION_INSTRUCTIONS, MAX_OCR_BACKGROUND_CHARS);
            assert_eq!(request_with(&text, &text), old);
        }
    }

    #[test]
    fn redact_160_plain_later_ocr_requests_are_the_same_as_before() {
        let plain = format!("Café ✓ {}\nsecond line", "plain words ".repeat(20));
        let cut: String = plain.chars().take(99).collect();
        let old = format!("[OCR m] 1 blocker(s), 0 important, 0 nit(s) across 0 file(s): [BLOCKER] src/a.rs:7: {}…", cut.trim_end());
        assert_eq!(later_request(&plain, None), later_request(&plain, Some(&old)));
    }

    #[test]
    fn test_exact_review_scope_request_persistence_and_delta_isolation() {
        crate::tmux::enable_process_test_tmux_isolation();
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
            assert!(out.status.success(), "git failed: {}", String::from_utf8_lossy(&out.stderr));
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git(&["init", "-b", "dev"]);
        fs::write(root.join("peerswarm.toml"), r#"
[project]
name = "exact-scope-test"
integration_branch = "dev"
master = "agy"

[ocr]
enabled = false
delta_followups = true

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "sol"
"#).unwrap();
        git(&["add", "peerswarm.toml"]);
        git(&["commit", "-m", "integration"]);
        let integration = git(&["rev-parse", "HEAD"]);
        git(&["checkout", "-b", "stack"]);
        fs::write(root.join("parent.rs"), "fn parent() {}").unwrap();
        git(&["add", "parent.rs"]);
        git(&["commit", "-m", "parent"]);
        let base = git(&["rev-parse", "HEAD"]);
        fs::write(root.join("child.rs"), "fn child() {}").unwrap();
        git(&["add", "child.rs"]);
        git(&["commit", "-m", "child"]);
        let head = git(&["rev-parse", "HEAD"]);
        git(&["tag", "-a", "parent-tag", &base, "-m", "tag"]);
        let tag = git(&["rev-parse", "parent-tag"]);
        git(&["checkout", "dev"]);
        git(&["commit", "--allow-empty", "-m", "divergent"]);
        let divergent = git(&["rev-parse", "HEAD"]);
        git(&["checkout", "stack"]);

        let ws = Workspace::load_from_root(root.clone()).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();
        let request = |kind, merge_id, base_sha, head_sha| {
            review::request_review(&ws, &conn, review::RequestReviewInput {
                kind, author_peer: "agy", reviewer_spec: "claude", requested_tier: "standard",
                merge_id, item_id: None, branch: Some("stack"), head_sha, base_sha,
                artifact_path: None, summary: "", engine: "peer", send_mail: false, no_probe: true,
            })
        };
        let missing = "0".repeat(40);
        for b in ["dev", &base[..8], &tag, &head, &divergent, &missing] {
            assert!(request("code", None, Some(b), Some(&head)).is_err(), "bad base accepted: {b}");
        }
        assert!(request("code", None, Some(&base), Some(&missing)).is_err());
        assert!(request("code", None, Some(&base), None).is_err());
        assert!(request("design", None, Some(&base), Some(&head)).is_err());
        assert!(request("code", Some(999), Some(&base), Some(&head)).is_err());
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM reviews", [], |r| r.get::<_, i64>(0)).unwrap(), 0);

        // A previous implicit review (requested while `stack` was at `head`) would normally trigger
        // delta narrowing once `stack` advances.
        let prior = request("code", None, None, Some(&head)).unwrap().reviews.remove(0);
        conn.execute("UPDATE reviews SET status='approved' WHERE id=?1", params![prior.id]).unwrap();

        fs::write(root.join("child.rs"), "fn child() { let _ = 1; }").unwrap();
        git(&["add", "child.rs"]);
        git(&["commit", "-m", "new tip"]);
        let tip = git(&["rev-parse", "HEAD"]);
        fs::write(root.join("later.rs"), "fn later() {}").unwrap();
        git(&["add", "later.rs"]);
        git(&["commit", "-m", "branch advances"]);
        let advanced = git(&["rev-parse", "HEAD"]);

        // Once `stack` has advanced to `advanced`:
        // - The already-pinned `prior` review still resolves `integration..head` directly at dispatch (I3).
        // - A brand-new non-exact review pinning stale `head` fails closed at request time.
        // - An explicit `--base base --sha tip` review still pins the exact historical range.
        let prior_target = resolve_git_review_target(&ws, &prior).unwrap();
        assert_eq!(prior_target.base_ref.as_deref(), Some(integration.as_str()));
        assert_eq!(prior_target.head_ref, head);
        assert!(request("code", None, None, Some(&head)).is_err());
        let exact = request("code", None, Some(&base), Some(&tip)).unwrap().reviews.remove(0);
        let exact = review::get_review(&conn, exact.id).unwrap();
        assert_eq!(exact.base_sha.as_deref(), Some(base.as_str()));
        assert_eq!(exact.head_sha.as_deref(), Some(tip.as_str()));
        let targets = [
            resolve_git_review_target(&ws, &exact).unwrap(),
            resolve_git_review_target_with_conn(&ws, &conn, &exact).unwrap(),
        ];
        for t in targets {
            assert_eq!(t.base_ref.as_deref(), Some(base.as_str()));
            assert_eq!(t.head_ref, tip);
            assert_eq!(git_diff_files(&t.repo_dir, &base, &tip), vec!["child.rs"]);
            assert!(t.single_commit.is_none() && t.delta_mode.is_none() && t.extra_excludes.is_empty());
        }
        let parsed = parse_and_validate_ocr_output(&OcrJsonOutput {
            status: "success".into(),
            summary: Some(OcrJsonSummary { files_reviewed: 1, ..Default::default() }),
            ..Default::default()
        }).unwrap();
        let target = resolve_git_review_target(&ws, &exact).unwrap();
        let report = format_ocr_markdown_report(&exact, "fake", None, "medium", Some(&target), &parsed);
        assert!(report.contains(&format!("**Diff Scope:** explicit `{base}..{tip}`")));
        // Rerouting to a peer must carry the same pinned scope instructions.
        let rerouted = review::reroute_review(&ws, &conn, exact.id, "codex", "agy", Some("test reroute"), true).unwrap();
        assert_eq!(rerouted.reviewer_peer, "codex");
        assert_eq!(rerouted.base_sha, exact.base_sha);
        assert_eq!(rerouted.head_sha, exact.head_sha);
        let body: String = conn.query_row(
            "SELECT body FROM messages WHERE kind='review' AND to_peer='codex' ORDER BY id DESC LIMIT 1",
            [], |r| r.get(0),
        ).unwrap();
        assert!(body.contains(&format!("Exact review scope: {base}..{tip}")));
        assert!(body.contains("do not substitute the branch tip or integration merge-base"));
        // An explicit review may not anchor a later broader implicit review.
        conn.execute("UPDATE reviews SET status='cancelled' WHERE id=?1", params![prior.id]).unwrap();
        conn.execute("UPDATE reviews SET status='approved' WHERE id=?1", params![exact.id]).unwrap();
        let later = request("code", None, None, Some(&advanced)).unwrap().reviews.remove(0);
        let t = resolve_git_review_target_with_conn(&ws, &conn, &later).unwrap();
        assert_eq!(t.base_ref.as_deref(), Some(integration.as_str()));
        assert!(t.delta_mode.is_none());

        // A missing stored SHA may not switch to the existing branch tip.
        let mut broken = exact.clone();
        broken.head_sha = Some(missing);
        assert!(resolve_git_review_target_with_conn(&ws, &conn, &broken).is_err());
        assert_eq!(review::list_reviews(&conn, &review::ReviewFilter {
            include_closed: true, ..Default::default()
        }).unwrap().iter().find(|r| r.id == exact.id).unwrap().base_sha, exact.base_sha);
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
        let _dev_new = git(&["rev-parse", "HEAD"]);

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

    #[test]
    fn test_fallback_all_queued_to_peer_uses_closed_category_messages() {
        crate::tmux::enable_process_test_tmux_isolation();
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "fallback-cat-test"
integration_branch = "dev"
master = "agy"

[ocr]
enabled = true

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

        let ws = Workspace::load_from_root(root).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();

        // 1. Insert a queued OCR review and drain via OcrOutwardCategory::ToggledOff.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/demo', 'deadbeef', 1, 'pending', 'Demo review', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            [],
        )
        .unwrap();
        let r1_id = conn.last_insert_rowid();

        let drained = fallback_all_queued_to_peer(&ws, &conn, OcrOutwardCategory::ToggledOff).unwrap();
        assert_eq!(drained, 1);

        let rv1 = review::get_review(&conn, r1_id).unwrap();
        assert_eq!(rv1.review_engine, "peer");
        assert_eq!(rv1.ocr_status.as_deref(), Some("fallback"));
        assert_eq!(
            rv1.ocr_error.as_deref(),
            Some("OpenCodeReview is toggled off"),
            "reviews.ocr_error must record the fixed ToggledOff outward message"
        );

        let (ev_summary, ev_details_raw): (String, String) = conn
            .query_row(
                "SELECT summary, COALESCE(details_json, '{}') FROM events
                 WHERE kind = 'review.ocr_fallback' ORDER BY id DESC LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(
            ev_summary.contains("OpenCodeReview is toggled off"),
            "event summary must contain fixed ToggledOff message: {ev_summary}"
        );
        let ev_details: serde_json::Value = serde_json::from_str(&ev_details_raw).unwrap();
        assert_eq!(ev_details["category"], "toggled_off");
        assert_eq!(ev_details["reason"], "OpenCodeReview is toggled off");

        let mail_body: String = conn
            .query_row(
                "SELECT body FROM messages WHERE to_peer = 'claude' ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            mail_body.contains("OpenCodeReview is toggled off"),
            "review fallback mail must contain fixed ToggledOff message: {mail_body}"
        );

        // 2. Direct fallback_review_to_peer with QueueCleared records fixed QueueCleared category.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/demo2', 'cafebabe', 1, 'pending', 'Demo review 2', 'ocr', 'queued', '2026-12-01T00:01:00Z', '2026-12-01T00:01:00Z')",
            [],
        )
        .unwrap();
        let r2_id = conn.last_insert_rowid();

        let rv2 = fallback_review_to_peer(
            &ws,
            &conn,
            r2_id,
            "anthropic",
            OcrFailureKind::LocalOrInput,
            OcrOutwardCategory::QueueCleared,
            None,
        )
        .unwrap();
        assert_eq!(rv2.ocr_error.as_deref(), Some("OCR review fell back to peer"));
        let ev2_raw: String = conn
            .query_row(
                "SELECT COALESCE(details_json, '{}') FROM events
                 WHERE kind = 'review.ocr_fallback' ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let ev2: serde_json::Value = serde_json::from_str(&ev2_raw).unwrap();
        assert_eq!(ev2["category"], "queue_cleared");
        assert_eq!(ev2["reason"], "OCR review fell back to peer");
    }

    #[test]
    fn test_execute_ocr_review_setup_failure_cleans_run_dir_and_falls_back_to_peer() {
        crate::tmux::enable_process_test_tmux_isolation();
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

        let fake_bin = root.join("fake-ocr");
        let argv_path = root.join("fake-ocr-argv");
        fs::write(&fake_bin, format!(r#"#!/bin/sh
printf '%s\n' "$@" > '{}'
while [ "$#" -gt 0 ]; do
    if [ "$1" = "--output" ]; then
        shift
        printf '%s' '{{"status":"success","summary":{{"files_reviewed":1}}}}' > "$1"
        exit 0
    fi
    shift
done
exit 1
"#, argv_path.display())).unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        let key_file = root.join("ocr.apikey");
        fs::write(&key_file, "sk-or-test-key-setup-fail\n").unwrap();

        git(&["init", "-b", "dev"]);
        fs::write(
            root.join("peerswarm.toml"),
            format!(
                r#"
[project]
name = "setup-fail-test"
integration_branch = "dev"
master = "agy"

[ocr]
enabled = true
binary = "{bin}"
api_base = "https://openrouter.ai/api/v1"
protocol = "openai"
api_key_env = ""
api_key_file = "{key}"

[ocr.vendors.anthropic]
standard = {{ model = "anthropic/claude-opus-5.5", reasoning_effort = "high", ocr_effort = "medium" }}

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
"#,
                bin = fake_bin.display(),
                key = key_file.display(),
            ),
        )
        .unwrap();
        fs::write(root.join("a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        git(&["add", "peerswarm.toml", "a.rs"]);
        git(&["commit", "-m", "base"]);
        let base_sha = git(&["rev-parse", "HEAD"]);

        git(&["checkout", "-b", "work/agy/setup-fail"]);
        fs::write(root.join("a.rs"), "pub fn a() -> i32 { 2 }\n").unwrap();
        git(&["add", "a.rs"]);
        git(&["commit", "-m", "feat"]);
        let head_sha = git(&["rev-parse", "HEAD"]);

        let ws = Workspace::load_from_root(root.clone()).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();

        // 1. Mid-setup failure inside `prepare_ocr_run_dir` (after `ocr-home`, `background.md`,
        //    and `config.json` succeed, `stderr.log` fails because it is an existing directory):
        //    MUST return Err AND remove `run_dir` completely so nothing leaks.
        let route = ws
            .config
            .ocr
            .route_for_peer("claude", "anthropic", "standard")
            .unwrap()
            .clone();
        let partial_run_dir = ws.state_dir.join("caches/partial-setup-test");
        fs::create_dir_all(partial_run_dir.join("stderr.log")).unwrap();
        let prep_err = prepare_ocr_run_dir(&ws, &partial_run_dir, "bg", &route, true);
        assert!(prep_err.is_err(), "expected stderr.log directory collision to fail setup");
        assert!(
            !partial_run_dir.exists(),
            "prepare_ocr_run_dir must clean up run_dir on setup failure"
        );

        // 2. End-to-end `execute_ocr_review`: place a regular file at `caches/ocr-runs` so
        //    setup fails AFTER the DB row was flipped to `ocr_status = 'running'` with a live PID.
        //    Must NOT return Err or leave the review stuck in `running` — must fall back cleanly!
        let caches_dir = ws.state_dir.join("caches");
        fs::create_dir_all(&caches_dir).unwrap();
        let blocker_file = caches_dir.join("ocr-runs");
        fs::write(&blocker_file, "blocker-not-a-dir").unwrap();

        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at, base_sha)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/setup-fail', ?1, 1, 'pending', 'Setup failure test', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', ?2)",
            params![head_sha, base_sha],
        )
        .unwrap();
        let review_id = conn.last_insert_rowid();
        drop(conn);

        let rv = execute_ocr_review(&ws, review_id, None, None)
            .expect("post-running setup failure must fall back cleanly instead of returning Err");
        assert_eq!(rv.review_engine, "peer");
        assert_eq!(rv.base_sha.as_deref(), Some(base_sha.as_str()));
        assert_eq!(rv.head_sha.as_deref(), Some(head_sha.as_str()));
        assert_eq!(rv.status, "pending");
        assert_eq!(rv.ocr_status.as_deref(), Some("fallback"));
        assert_eq!(
            rv.ocr_error.as_deref(),
            Some(OcrOutwardCategory::LocalOrInputError.fixed_message()),
            "setup failure must record closed-vocabulary LocalOrInputError"
        );
        assert!(
            !rv.ocr_error.as_deref().unwrap_or("").contains("ocr-runs"),
            "outward error must never leak filesystem paths"
        );

        let conn2 = db::open_workspace_db(&ws).unwrap();
        let worker_pid: Option<i64> = conn2
            .query_row(
                "SELECT ocr_worker_pid FROM reviews WHERE id = ?1",
                params![review_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            worker_pid, None,
            "ocr_worker_pid must be cleared on fallback so review is never stranded"
        );
        let body: String = conn2.query_row(
            "SELECT body FROM messages WHERE kind='review' ORDER BY id DESC LIMIT 1",
            [], |r| r.get(0),
        ).unwrap();
        assert!(body.contains(&format!("Exact review scope: {base_sha}..{head_sha}")));
        assert!(!argv_path.exists(), "failed setup may not launch OCR");

        // A fresh exact review now reaches the fake managed OCR subprocess.
        fs::remove_file(blocker_file).unwrap();
        conn2.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha,
                base_sha, status, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code','agy','claude','standard','work/agy/setup-fail',?1,?2,
                'pending','ocr','queued','t','t')", params![head_sha, base_sha],
        ).unwrap();
        let success_id = conn2.last_insert_rowid();
        drop(conn2);
        let rv = execute_ocr_review(&ws, success_id, None, None).unwrap();
        assert_eq!(rv.ocr_status.as_deref(), Some("completed"));
        let argv = fs::read_to_string(argv_path).unwrap();
        assert!(argv.contains(&format!("--from\n{base_sha}\n--to\n{head_sha}\n")));
        assert!(!argv.lines().any(|arg| arg == "--commit"));
        assert!(!argv.contains("sk-or-test-key-setup-fail"));
        let report = fs::read_to_string(ws.work_dir.join(rv.report_path.unwrap())).unwrap();
        assert!(report.contains(&format!("**Diff Scope:** explicit `{base_sha}..{head_sha}`")));

    }

    fn wait_until_pid_gone(pid: i64, expected_ticks: i64, label: &str) {
        let dl = Instant::now() + Duration::from_secs(3);
        loop {
            match proc_util::read_proc_stat(pid) {
                None => return,
                Some(st) if expected_ticks > 0 && st.start_ticks != expected_ticks => return,
                Some(st) => {
                    assert!(
                        Instant::now() < dl,
                        "{label} PID {pid} (state={}, ppid={}, pgid={}, ticks={}) still present after teardown",
                        st.state,
                        st.ppid,
                        st.pgid,
                        st.start_ticks
                    );
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }
    }

    fn wait_for_pid_file(path: &Path, label: &str) -> (i64, i64) {
        let dl = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(raw) = fs::read_to_string(path) {
                if let Ok(pid) = raw.trim().parse::<i64>() {
                    if pid > 1 {
                        if let Some(st) = proc_util::read_proc_stat(pid) {
                            return (pid, st.start_ticks);
                        }
                    }
                }
            }
            assert!(Instant::now() < dl, "timed out waiting for {label} at {}", path.display());
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn make_fake_ocr_git_workspace(
        script_body: &str,
        extra_ocr_toml: &str,
    ) -> (tempfile::TempDir, Workspace, String) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let git = |args: &[&str]| -> String {
            let out = Command::new("git")
                .current_dir(&root)
                .args(args)
                .output()
                .expect("git failed");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git(&["init", "-b", "dev"]);
        git(&["config", "user.name", "Test"]);
        git(&["config", "user.email", "test@example.com"]);

        let fake_bin = root.join("fake-ocr");
        fs::write(&fake_bin, script_body).unwrap();
        fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        let key_file = root.join("ocr.apikey");
        fs::write(&key_file, "sk-or-v1-fake-test-key-183\n").unwrap();

        fs::write(
            root.join("peerswarm.toml"),
            format!(
                r#"[project]
name = "test-ocr-183"
integration_branch = "dev"
master = "agy"

[ocr]
enabled = true
binary = "{bin}"
api_base = "https://openrouter.ai/api/v1"
protocol = "openai"
api_key_env = ""
api_key_file = "{key}"
{extra}

[ocr.vendors.anthropic]
standard = {{ model = "anthropic/claude-opus-5.5", reasoning_effort = "high", ocr_effort = "medium" }}

[ocr.vendors.openai]
standard = {{ model = "openai/gpt-6.2-sol", reasoning_effort = "high", ocr_effort = "medium" }}

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "sol"
"#,
                bin = fake_bin.display(),
                key = key_file.display(),
                extra = extra_ocr_toml,
            ),
        )
        .unwrap();
        fs::write(root.join("a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        git(&["add", "peerswarm.toml", "a.rs"]);
        git(&["commit", "-m", "base"]);

        git(&["checkout", "-b", "work/agy/item183-test"]);
        fs::write(root.join("a.rs"), "pub fn a() -> i32 { 2 }\n").unwrap();
        git(&["add", "a.rs"]);
        git(&["commit", "-m", "feat"]);
        let head_sha = git(&["rev-parse", "HEAD"]);

        let ws = Workspace::load_from_root(root).unwrap();
        let _conn = db::open_workspace_db(&ws).unwrap();
        (tmp, ws, head_sha)
    }

    #[test]
    fn test_managed_ocr_child_drop_and_normal_exit_reap_grandchild_and_lease() {
        let (_tmp, ws, _head_sha) = make_fake_ocr_git_workspace("#!/bin/sh\nexit 0\n", "");

        // 1. Drop guard: fake child traps SIGTERM, spawns a grandchild, and is dropped without
        //    calling `terminate_and_reap`. Both child and grandchild MUST be dead/reaped and lease removed!
        let gc_file = ws.repo_root.join("drop-gc.pid");
        let script = ws.repo_root.join("drop-child.sh");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\ntrap '' TERM\nsleep 60 &\necho $! > \"{}\"\nwhile true; do sleep 1; done\n",
                gc_file.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let (child_pid, child_ticks, gc_pid, gc_ticks, lease_path) = {
            let mut cmd = Command::new(&script);
            cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
            let managed = ManagedOcrChild::spawn(&ws, 901, 0, None, cmd).unwrap();
            let cpid = managed.child_pid() as i64;
            let cticks = proc_util::read_proc_stat(cpid).unwrap().start_ticks;
            let (gpid, gticks) = wait_for_pid_file(&gc_file, "drop grandchild");
            let lp = managed.lease_path().expect("lease file must be persisted").to_path_buf();
            assert!(lp.is_file(), "lease file should exist while child is live");
            let saved_lease = read_ocr_child_lease(&lp).expect("lease must be readable JSON");
            assert!(
                saved_lease.child_start_ticks > 0 && saved_lease.child_start_ticks == cticks,
                "ManagedOcrChild::spawn must persist verified positive start_ticks (got {}, expected {})",
                saved_lease.child_start_ticks,
                cticks
            );
            (cpid, cticks, gpid, gticks, lp)
            // `managed` drops here without explicit `terminate_and_reap`
        };

        wait_until_pid_gone(child_pid, child_ticks, "dropped fake child");
        wait_until_pid_gone(gc_pid, gc_ticks, "dropped fake grandchild");
        assert!(!lease_path.exists(), "lease file must be removed on Drop");

        // 2. Normal exit with lingering grandchild: child exits 0 while grandchild sleeps 60s.
        //    `poll_exited()` MUST preserve exit code 0 AND reap the lingering grandchild!
        let norm_gc_file = ws.repo_root.join("normal-gc.pid");
        let norm_script = ws.repo_root.join("normal-child.sh");
        fs::write(
            &norm_script,
            format!(
                "#!/bin/sh\nsleep 60 &\necho $! > \"{}\"\nexit 0\n",
                norm_gc_file.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&norm_script, fs::Permissions::from_mode(0o755)).unwrap();

        let mut cmd2 = Command::new(&norm_script);
        cmd2.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
        let mut managed2 = ManagedOcrChild::spawn(&ws, 902, 0, None, cmd2).unwrap();
        let cpid2 = managed2.child_pid() as i64;
        let cticks2 = proc_util::read_proc_stat(cpid2).map(|s| s.start_ticks).unwrap_or(0);
        let lp2 = managed2.lease_path().expect("lease file must be persisted").to_path_buf();
        let (gpid2, gticks2) = wait_for_pid_file(&norm_gc_file, "normal-exit grandchild");

        let dl = Instant::now() + Duration::from_secs(3);
        let status = loop {
            if let Some(st) = managed2.poll_exited().unwrap() {
                break st;
            }
            assert!(Instant::now() < dl, "normal-exit fake child did not exit in time");
            thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(status.code(), Some(0), "normal exit status 0 must be preserved");
        wait_until_pid_gone(cpid2, cticks2, "normal-exit child");
        wait_until_pid_gone(gpid2, gticks2, "normal-exit lingering grandchild");
        assert!(!lp2.exists(), "lease file must be removed after normal exit");
    }

    #[test]
    fn test_execute_ocr_review_timeout_and_fallback_teardown_child_and_grandchild() {
        // Attempt 0 fails with HTTP 402 (after spawning a lingering grandchild) -> retries
        // fallback route (attempt 1), which ignores SIGTERM, spawns a grandchild, and times out
        // -> falls back to peer. Every child & grandchild from BOTH attempts must be dead/reaped!
        let tmp_marker = tempfile::tempdir().unwrap();
        let a0_gc = tmp_marker.path().join("a0-gc.pid");
        let a1_child = tmp_marker.path().join("a1-child.pid");
        let a1_gc = tmp_marker.path().join("a1-gc.pid");
        let counter = tmp_marker.path().join("attempt-count.txt");

        let script = format!(
            r#"#!/bin/sh
n=0
if [ -f "{counter}" ]; then n=$(cat "{counter}"); fi
n=$((n + 1))
echo "$n" > "{counter}"
if [ "$n" -eq 1 ]; then
    sleep 60 &
    echo $! > "{a0_gc}"
    echo "HTTP 402 Payment Required: insufficient credits" >&2
    exit 1
fi
trap '' TERM
echo $$ > "{a1_child}"
sleep 60 &
echo $! > "{a1_gc}"
while true; do sleep 1; done
"#,
            counter = counter.display(),
            a0_gc = a0_gc.display(),
            a1_child = a1_child.display(),
            a1_gc = a1_gc.display(),
        );
        let extra_toml = r#"fallback_enabled = true
[[ocr.fallbacks]]
model = "deepseek/deepseek-v4-pro-0813"
reasoning_effort = "high"
ocr_effort = "medium"
"#;
        let (_tmp, ws, head_sha) = make_fake_ocr_git_workspace(&script, extra_toml);
        let conn = db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/item183-test', ?1, 1, 'pending', 'Timeout fallback test', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            params![head_sha],
        )
        .unwrap();
        let review_id = conn.last_insert_rowid();
        drop(conn);

        let rv = execute_ocr_review_with_wall_timeout(
            &ws,
            review_id,
            None,
            None,
            Some(Duration::from_millis(450)),
        )
        .unwrap();

        assert_eq!(rv.review_engine, "peer");
        assert_eq!(rv.ocr_status.as_deref(), Some("fallback"));
        assert!(
            rv.ocr_error.as_deref().unwrap_or("").contains("timeout"),
            "expected timeout fallback error, got {:?}",
            rv.ocr_error
        );

        let a0_gc_pid: i64 = fs::read_to_string(&a0_gc).unwrap().trim().parse().unwrap();
        let a1_child_pid: i64 = fs::read_to_string(&a1_child).unwrap().trim().parse().unwrap();
        let a1_gc_pid: i64 = fs::read_to_string(&a1_gc).unwrap().trim().parse().unwrap();
        wait_until_pid_gone(a0_gc_pid, 0, "attempt-0 grandchild");
        wait_until_pid_gone(a1_child_pid, 0, "attempt-1 timed-out child");
        wait_until_pid_gone(a1_gc_pid, 0, "attempt-1 timed-out grandchild");
        assert!(
            list_ocr_child_leases(&ws, None).is_empty(),
            "no active OCR leases may remain after fallback"
        );
    }

    #[test]
    fn test_execute_ocr_review_external_cancel_and_submit_abort_child_without_affecting_other_review() {
        let tmp_marker = tempfile::tempdir().unwrap();
        let r1_child_file = tmp_marker.path().join("r1-child.pid");
        let r1_gc_file = tmp_marker.path().join("r1-gc.pid");
        let r2_child_file = tmp_marker.path().join("r2-child.pid");
        let r2_release_file = tmp_marker.path().join("r2-release.flag");

        // Fake `ocr` reads `--output <path>` and distinguishes review 1 vs review 2 by `OCR_HOME`
        // (which lives inside `review-<id>-a0-...`).
        let script = format!(
            r#"#!/bin/sh
out=""
while [ $# -gt 0 ]; do
    if [ "$1" = "--output" ]; then out="$2"; shift 2; continue; fi
    shift
done
case "$OCR_HOME" in
    *"/review-1-"*)
        trap '' TERM
        echo $$ > "{r1_c}"
        sleep 60 &
        echo $! > "{r1_gc}"
        while true; do sleep 1; done
        ;;
    *"/review-2-"*)
        echo $$ > "{r2_c}"
        while [ ! -f "{r2_rel}" ]; do sleep 0.05; done
        cat > "$out" <<'EOF'
{{"status":"success","message":"Clean","summary":{{"files_reviewed":1,"total_tokens":1000}},"comments":[],"manifest":{{"terminal_state":"complete"}}}}
EOF
        exit 0
        ;;
esac
exit 1
"#,
            r1_c = r1_child_file.display(),
            r1_gc = r1_gc_file.display(),
            r2_c = r2_child_file.display(),
            r2_rel = r2_release_file.display(),
        );
        let (_tmp, ws, head_sha) = make_fake_ocr_git_workspace(&script, "");
        let conn = db::open_workspace_db(&ws).unwrap();
        for (idx, reviewer) in [(1, "claude"), (2, "codex")] {
            conn.execute(
                "INSERT INTO reviews (id, kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
                 VALUES (?1, 'code', 'agy', ?2, 'standard', 'work/agy/item183-test', ?3, 1, 'pending', 'Concurrent review', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
                params![idx, reviewer, head_sha],
            )
            .unwrap();
        }
        drop(conn);

        let ws1 = ws.clone();
        let t1 = thread::spawn(move || {
            execute_ocr_review_with_wall_timeout(&ws1, 1, None, None, Some(Duration::from_secs(30)))
        });
        let ws2 = ws.clone();
        let t2 = thread::spawn(move || {
            execute_ocr_review_with_wall_timeout(&ws2, 2, None, None, Some(Duration::from_secs(30)))
        });

        let (r1_cpid, r1_cticks) = wait_for_pid_file(&r1_child_file, "review-1 child");
        let (r1_gpid, r1_gticks) = wait_for_pid_file(&r1_gc_file, "review-1 grandchild");
        let (r2_cpid, r2_cticks) = wait_for_pid_file(&r2_child_file, "review-2 child");

        // Externally submit Review #1 as `changes_requested` (terminal state!) while BOTH are running.
        let conn = db::open_workspace_db(&ws).unwrap();
        let submitted = review::submit_review(
            &ws,
            &conn,
            SubmitReviewInput {
                id: 1,
                actor: "claude",
                verdict: "changes_requested",
                actual_tier: Some("standard"),
                blockers_count: 1,
                important_count: 0,
                nits_count: 0,
                summary: "Peer completed fallback review",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        assert_eq!(submitted.status, "changes_requested");

        // Review #1's worker MUST abort promptly and reap its child + grandchild.
        let r1_res = t1.join().unwrap().unwrap();
        assert_eq!(r1_res.status, "changes_requested");
        wait_until_pid_gone(r1_cpid, r1_cticks, "review-1 aborted child");
        wait_until_pid_gone(r1_gpid, r1_gticks, "review-1 aborted grandchild");

        // Unrelated Review #2 MUST still be alive and completely undisturbed!
        assert!(
            proc_util::is_process_alive(r2_cpid, r2_cticks),
            "unrelated review #2 child pid={r2_cpid} must NOT be touched when tearing down review #1"
        );

        // Release Review #2 so it completes normally.
        fs::write(&r2_release_file, "go").unwrap();
        let r2_res = t2.join().unwrap().unwrap();
        assert_eq!(r2_res.ocr_status.as_deref(), Some("completed"));
        assert_eq!(r2_res.status, "approved");
        wait_until_pid_gone(r2_cpid, r2_cticks, "review-2 completed child");
        assert!(list_ocr_child_leases(&ws, None).is_empty());
    }

    #[test]
    fn test_reclaim_orphaned_ocr_runs_terminates_verified_orphan_and_respects_pid_reuse_guard() {
        let (_tmp, ws, head_sha) = make_fake_ocr_git_workspace("#!/bin/sh\nexit 0\n", "");
        let conn = db::open_workspace_db(&ws).unwrap();

        // Simulate Review #552 exact terminal DB state: `changes_requested`, `review_engine='peer'`,
        // `ocr_status='fallback'`, `ocr_worker_pid=NULL`, while a detached orphan fake `ocr` child
        // from a dead worker (plus its grandchild) is still alive in its own PGID!
        conn.execute(
            "INSERT INTO reviews (id, kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, ocr_worker_pid, created_at, updated_at)
             VALUES (552, 'code', 'agy', 'claude', 'standard', 'work/agy/item183-test', ?1, 1, 'changes_requested', 'Fallback completed', 'peer', 'fallback', NULL, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            params![head_sha],
        )
        .unwrap();

        // Obtain a guaranteed-dead worker PID by spawning and reaping a trivial `true` process.
        let mut dead_worker = Command::new("/bin/sh").args(["-c", "exit 0"]).spawn().unwrap();
        let dead_worker_pid = dead_worker.id() as i64;
        let _ = dead_worker.wait();

        // Spawn a detached fake orphan child (in its own PGID, ignoring SIGTERM, with grandchild).
        let gc_file = ws.repo_root.join("orphan-552-gc.pid");
        let orphan_script = ws.repo_root.join("orphan-552.sh");
        fs::write(
            &orphan_script,
            format!(
                "#!/bin/sh\ntrap '' TERM\nsleep 60 &\necho $! > \"{}\"\nwhile true; do sleep 1; done\n",
                gc_file.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&orphan_script, fs::Permissions::from_mode(0o755)).unwrap();

        let lease_token = "r552-a2-orphan-test-token".to_string();
        let mut cmd = Command::new(&orphan_script);
        cmd.env(OCR_CHILD_LEASE_ENV, &lease_token)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut orphan_child = cmd.spawn().unwrap();
        let orphan_pid = orphan_child.id() as i64;
        let orphan_stat = proc_util::read_proc_stat(orphan_pid).unwrap();
        let (gc_pid, gc_ticks) = wait_for_pid_file(&gc_file, "orphan-552 grandchild");

        let lease = OcrChildLease {
            review_id: 552,
            attempt_idx: 2,
            worker_pid: dead_worker_pid,
            worker_start_ticks: 1,
            child_pid: orphan_pid,
            child_pgid: orphan_pid,
            child_start_ticks: orphan_stat.start_ticks,
            lease_token: lease_token.clone(),
            run_dir: None,
            started_at: now_iso(),
        };
        let lease_path = write_ocr_child_lease(&ws, &lease).expect("write lease");
        assert!(lease_path.is_file());

        // `reclaim_orphaned_ocr_runs` MUST terminate the verified orphan + grandchild even though
        // DB row #552 is already in terminal state (`changes_requested` / `peer` / `fallback`)!
        let _ = reclaim_orphaned_ocr_runs(&ws, &conn, None).unwrap();
        let _ = orphan_child.wait(); // reap our direct test child handle after external SIGKILL
        wait_until_pid_gone(orphan_pid, orphan_stat.start_ticks, "orphan-552 child");
        wait_until_pid_gone(gc_pid, gc_ticks, "orphan-552 grandchild");
        assert!(!lease_path.exists(), "reclaimed orphan lease file must be removed");

        // PID-reuse guard: spawn an unrelated innocent fake child, then present a stale lease with
        // that child's PID but DIFFERENT `child_start_ticks`. Teardown MUST refuse to signal it!
        let mut innocent_cmd = Command::new("/bin/sh");
        innocent_cmd
            .args(["-c", "sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        unsafe {
            innocent_cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut innocent = innocent_cmd.spawn().unwrap();
        let innocent_pid = innocent.id() as i64;
        let innocent_ticks = proc_util::read_proc_stat(innocent_pid).unwrap().start_ticks;

        let mismatched_lease = OcrChildLease {
            review_id: 553,
            attempt_idx: 0,
            worker_pid: dead_worker_pid,
            worker_start_ticks: 1,
            child_pid: innocent_pid,
            child_pgid: innocent_pid,
            child_start_ticks: innocent_ticks.saturating_add(99_999),
            lease_token: "stale-other-token".into(),
            run_dir: None,
            started_at: now_iso(),
        };
        assert_eq!(
            terminate_verified_ocr_lease(&mismatched_lease, Duration::from_millis(200)),
            LeaseTeardownOutcome::PidReused,
            "mismatched start_ticks MUST be treated as PID reuse and never signaled"
        );
        assert!(
            proc_util::is_process_alive(innocent_pid, innocent_ticks),
            "innocent process with reused PID must remain alive"
        );

        // Invalid identity guards (start_ticks=0, pid=1, self-pid) must fail closed without signaling.
        let zero_ticks = OcrChildLease { child_start_ticks: 0, ..mismatched_lease.clone() };
        assert_eq!(
            terminate_verified_ocr_lease(&zero_ticks, Duration::from_millis(50)),
            LeaseTeardownOutcome::SkippedInvalidIdentity
        );
        // Review #571 [IMPORTANT]: when reclaim encounters a persisted lease with invalid identity
        // (e.g., `child_start_ticks == 0`), it MUST retain the lease file for diagnostics and log a
        // WARN rather than silently deleting the only record without teardown.
        let zero_ticks_path = write_ocr_child_lease(&ws, &zero_ticks).expect("write zero-ticks lease");
        assert!(zero_ticks_path.is_file());
        assert_eq!(
            reclaim_orphaned_ocr_leases(&ws, &conn),
            0,
            "invalid-identity lease must not be counted as terminated"
        );
        assert!(
            zero_ticks_path.is_file(),
            "SkippedInvalidIdentity must retain lease file for diagnostics instead of deleting it"
        );
        assert!(
            proc_util::is_process_alive(innocent_pid, innocent_ticks),
            "fake process referenced by invalid-identity lease must not be signaled"
        );
        let swarm_log = fs::read_to_string(&ws.swarm_log_path).unwrap_or_default();
        assert!(
            swarm_log.contains("WARN") && swarm_log.contains("Retaining OCR child lease"),
            "SkippedInvalidIdentity must log a WARN retaining the lease, got log: {swarm_log}"
        );
        let _ = fs::remove_file(&zero_ticks_path);

        // Same retention guarantee during current-process shutdown backstop.
        let (cur_pid, cur_ticks) = proc_util::current_pid_and_ticks();
        let zero_ticks_cur = OcrChildLease {
            worker_pid: cur_pid,
            worker_start_ticks: cur_ticks,
            ..zero_ticks
        };
        let zero_ticks_cur_path =
            write_ocr_child_lease(&ws, &zero_ticks_cur).expect("write cur zero-ticks lease");
        assert_eq!(
            reap_leases_owned_by_current_process(&ws, Duration::from_millis(50)),
            0
        );
        assert!(
            zero_ticks_cur_path.is_file(),
            "shutdown backstop must also retain invalid-identity lease file for diagnostics"
        );
        let _ = fs::remove_file(&zero_ticks_cur_path);

        let pid_one = OcrChildLease { child_pid: 1, child_pgid: 1, ..mismatched_lease.clone() };
        assert_eq!(
            terminate_verified_ocr_lease(&pid_one, Duration::from_millis(50)),
            LeaseTeardownOutcome::SkippedInvalidIdentity
        );
        let self_pid_lease = OcrChildLease {
            child_pid: std::process::id() as i64,
            child_pgid: std::process::id() as i64,
            ..mismatched_lease
        };
        assert_eq!(
            terminate_verified_ocr_lease(&self_pid_lease, Duration::from_millis(50)),
            LeaseTeardownOutcome::SkippedInvalidIdentity
        );

        // Clean up our innocent fake test process.
        let _ = innocent.kill();
        let _ = innocent.wait();
        wait_until_pid_gone(innocent_pid, innocent_ticks, "innocent test child");
    }

    #[test]
    fn test_ocr_worker_handle_shutdown_drains_and_reaps_in_flight_child() {
        let tmp_marker = tempfile::tempdir().unwrap();
        let child_file = tmp_marker.path().join("srv-child.pid");
        let gc_file = tmp_marker.path().join("srv-gc.pid");
        let script = format!(
            "#!/bin/sh\ntrap '' TERM\necho $$ > \"{}\"\nsleep 60 &\necho $! > \"{}\"\nwhile true; do sleep 1; done\n",
            child_file.display(),
            gc_file.display(),
        );
        let (_tmp, ws, head_sha) = make_fake_ocr_git_workspace(&script, "");
        let conn = db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/item183-test', ?1, 1, 'pending', 'Shutdown drain test', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            params![head_sha],
        )
        .unwrap();
        let review_id = conn.last_insert_rowid();
        drop(conn);

        let stop = Arc::new(AtomicBool::new(false));
        let version = Arc::new(AtomicU64::new(1));
        let handle = spawn_ocr_worker_thread(ws.clone(), Arc::clone(&stop), Arc::clone(&version))
            .expect("configured OCR worker must return handle");

        let (cpid, cticks) = wait_for_pid_file(&child_file, "worker child");
        let (gpid, gticks) = wait_for_pid_file(&gc_file, "worker grandchild");

        // Graceful shutdown must drain the in-flight worker, terminate child + grandchild,
        // remove lease files, and fall back the review cleanly!
        handle.wait_for_shutdown(Duration::from_secs(5));

        wait_until_pid_gone(cpid, cticks, "shutdown worker child");
        wait_until_pid_gone(gpid, gticks, "shutdown worker grandchild");
        assert!(list_ocr_child_leases(&ws, None).is_empty());

        let conn2 = db::open_workspace_db(&ws).unwrap();
        let rv = review::get_review(&conn2, review_id).unwrap();
        assert_eq!(rv.review_engine, "peer");
        assert_eq!(rv.ocr_status.as_deref(), Some("fallback"));
        assert!(
            rv.ocr_error
                .as_deref()
                .unwrap_or("")
                .starts_with(OcrOutwardCategory::InterruptedByShutdown.fixed_message()),
            "expected InterruptedByShutdown outward message, got {:?}",
            rv.ocr_error
        );
        let worker_pid: Option<i64> = conn2
            .query_row(
                "SELECT ocr_worker_pid FROM reviews WHERE id = ?1",
                params![review_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(worker_pid, None);
    }

    #[test]
    fn test_ocr_claim_loop_stops_claiming_once_stop_is_set() {
        // Review #584 R11 finding 2: a `stop` set while the claim loop runs must end claiming,
        // so shutdown never claims a review (and starts an `ocr` child) after the final reap.
        let tmp = tempfile::tempdir().unwrap();
        let mut conn = db::open_db(&tmp.path().join("peerswarm.db")).unwrap();
        let mut ids = Vec::new();
        for n in 0..3 {
            conn.execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
                 VALUES ('code', 'agy', 'claude', 'standard', ?1, 'deadbeef', 1, 'pending', 'Claim stop test', 'ocr', 'queued', '2026-12-02T00:00:00Z', '2026-12-02T00:00:00Z')",
                params![format!("work/agy/claim-stop-{n}")],
            )
            .unwrap();
            ids.push(conn.last_insert_rowid());
        }
        let ocr_status = |conn: &Connection, id: i64| -> String {
            conn.query_row("SELECT ocr_status FROM reviews WHERE id = ?1", params![id], |r| r.get(0))
                .unwrap()
        };

        // `stop` is set by shutdown while the first claimed review is being dispatched.
        let stop = AtomicBool::new(false);
        let in_flight = AtomicUsize::new(0);
        let mut dispatched = Vec::new();
        claim_queued_ocr_reviews(&mut conn, &stop, &in_flight, 8, |review_id| {
            in_flight.fetch_add(1, Ordering::AcqRel);
            dispatched.push(review_id);
            stop.store(true, Ordering::SeqCst);
        });
        assert_eq!(dispatched, vec![ids[0]], "no claim may follow a set stop");
        assert_eq!(ocr_status(&conn, ids[0]), "running");
        assert_eq!(ocr_status(&conn, ids[1]), "queued");
        assert_eq!(ocr_status(&conn, ids[2]), "queued");

        // With `stop` already set and capacity free, nothing is claimed at all.
        claim_queued_ocr_reviews(&mut conn, &stop, &in_flight, 8, |review_id| {
            panic!("claimed review #{review_id} after stop was set")
        });
        assert_eq!(ocr_status(&conn, ids[1]), "queued");
        assert_eq!(ocr_status(&conn, ids[2]), "queued");
    }

    #[test]
    fn test_cancel_review_aborts_live_ocr_child_and_dead_leader_grandchild_reap_uses_token_guard() {
        let tmp_marker = tempfile::tempdir().unwrap();
        let c_file = tmp_marker.path().join("cancel-child.pid");
        let gc_file = tmp_marker.path().join("cancel-gc.pid");
        let script = format!(
            "#!/bin/sh\ntrap '' TERM\necho $$ > \"{}\"\nsleep 60 &\necho $! > \"{}\"\nwhile true; do sleep 1; done\n",
            c_file.display(),
            gc_file.display(),
        );
        let (_tmp, ws, head_sha) = make_fake_ocr_git_workspace(&script, "");
        let conn = db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/item183-test', ?1, 1, 'pending', 'Cancel test', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            params![head_sha],
        )
        .unwrap();
        let review_id = conn.last_insert_rowid();
        drop(conn);

        let ws_c = ws.clone();
        let worker = thread::spawn(move || {
            execute_ocr_review_with_wall_timeout(&ws_c, review_id, None, None, Some(Duration::from_secs(30)))
        });

        let (cpid, cticks) = wait_for_pid_file(&c_file, "cancel child");
        let (gpid, gticks) = wait_for_pid_file(&gc_file, "cancel grandchild");

        let conn = db::open_workspace_db(&ws).unwrap();
        let cancelled = review::cancel_review(&conn, review_id, "operator", Some("superseded")).unwrap();
        assert_eq!(cancelled.status, "cancelled");
        assert_eq!(cancelled.ocr_status.as_deref(), Some("cancelled"));
        let _ = reap_orphaned_leases_for_review(&ws, &conn, review_id);

        let res = worker.join().unwrap().unwrap();
        assert_eq!(res.status, "cancelled");
        wait_until_pid_gone(cpid, cticks, "cancelled child");
        wait_until_pid_gone(gpid, gticks, "cancelled grandchild");
        assert!(list_ocr_child_leases(&ws, Some(review_id)).is_empty());

        // Dead-leader surviving grandchild in PGID: leader exits after spawning a `sleep 60`
        // grandchild carrying `PEERSWARM_OCR_LEASE=<token>`. Verified teardown must kill ONLY the
        // token-verified grandchild, and a mismatched token must NOT kill it!
        let dl_gc_file = tmp_marker.path().join("dead-leader-gc.pid");
        let dl_script = tmp_marker.path().join("dead-leader.sh");
        fs::write(
            &dl_script,
            format!(
                "#!/bin/sh\nsleep 60 &\necho $! > \"{}\"\nexit 0\n",
                dl_gc_file.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&dl_script, fs::Permissions::from_mode(0o755)).unwrap();

        let real_token = "r999-a0-dead-leader-token".to_string();
        let mut cmd = Command::new(&dl_script);
        cmd.env(OCR_CHILD_LEASE_ENV, &real_token)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut leader = cmd.spawn().unwrap();
        let leader_pid = leader.id() as i64;
        let leader_ticks = proc_util::read_proc_stat(leader_pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);
        let _ = leader.wait();
        wait_until_pid_gone(leader_pid, leader_ticks, "dead leader");
        let (dl_gpid, dl_gticks) = wait_for_pid_file(&dl_gc_file, "dead-leader grandchild");
        // `sh` writes the PID right after the fork, while the grandchild may still be exec'ing `sleep`. Mid-exec its
        // /proc/<pid>/environ reads empty, so the token check rightly can't verify it yet (#211). Wait for the exec.
        let exec_dl = Instant::now() + Duration::from_secs(5);
        while !(proc_util::read_proc_stat(dl_gpid).is_some_and(|s| s.comm == "sleep")
            && proc_util::proc_has_env_entry(dl_gpid, OCR_CHILD_LEASE_ENV, &real_token))
        {
            assert!(Instant::now() < exec_dl, "dead-leader grandchild never finished exec'ing sleep");
            thread::sleep(Duration::from_millis(5));
        }

        let wrong_token_lease = OcrChildLease {
            review_id: 999,
            attempt_idx: 0,
            worker_pid: leader_pid,
            worker_start_ticks: 1,
            child_pid: leader_pid,
            child_pgid: leader_pid,
            child_start_ticks: leader_ticks,
            lease_token: "wrong-token".into(),
            run_dir: None,
            started_at: now_iso(),
        };
        assert_eq!(
            terminate_verified_ocr_lease(&wrong_token_lease, Duration::from_millis(150)),
            LeaseTeardownOutcome::AlreadyGone,
            "mismatched lease_token must NOT signal surviving PGID member"
        );
        assert!(
            proc_util::is_process_alive(dl_gpid, dl_gticks),
            "grandchild must remain alive when lease_token does not match"
        );

        let right_token_lease = OcrChildLease {
            lease_token: real_token,
            ..wrong_token_lease
        };
        assert_eq!(
            terminate_verified_ocr_lease(&right_token_lease, Duration::from_millis(200)),
            LeaseTeardownOutcome::Terminated,
            "matching lease_token must terminate surviving PGID grandchild"
        );
        wait_until_pid_gone(dl_gpid, dl_gticks, "dead-leader verified grandchild");
    }

    #[test]
    fn test_managed_ocr_child_spawn_fails_closed_on_lease_write_error_and_readonly_ownership_conn() {
        let (_tmp, ws, _head_sha) = make_fake_ocr_git_workspace("#!/bin/sh\nexit 0\n", "");

        // 1. Verify `open_readonly_ocr_ownership_conn` is strictly read-only (rejects writes).
        let ro_conn = open_readonly_ocr_ownership_conn(&ws).expect("open read-only ownership conn");
        assert_eq!(
            is_review_still_owned_by_ocr_worker(&ro_conn, 999_999, 1).unwrap(),
            false
        );
        assert!(
            ro_conn
                .execute(
                    "INSERT INTO schema_meta (key, value) VALUES ('ro_probe', '1')",
                    [],
                )
                .is_err(),
            "read-only ownership connection must reject all writes"
        );
        drop(ro_conn);

        // 2. Review #575 [IMPORTANT]: block `ws.work_dir/private/ocr-leases` with a regular file so
        //    lease persistence fails. `ManagedOcrChild::spawn` MUST fail closed: terminate + reap
        //    the spawned child immediately, log a WARN, and return Err.
        let private_dir = ws.work_dir.join("private");
        fs::create_dir_all(&private_dir).unwrap();
        let blocker_file = private_dir.join("ocr-leases");
        fs::write(&blocker_file, "blocker-not-a-dir").unwrap();

        let fake_script = ws.repo_root.join("blocked-lease-child.sh");
        fs::write(
            &fake_script,
            "#!/bin/sh\ntrap '' TERM\nwhile true; do sleep 1; done\n",
        )
        .unwrap();
        fs::set_permissions(&fake_script, fs::Permissions::from_mode(0o755)).unwrap();

        let mut cmd = Command::new(&fake_script);
        cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
        let err = match ManagedOcrChild::spawn(&ws, 777, 0, None, cmd) {
            Ok(_) => panic!("spawn must fail closed when lease file cannot be persisted"),
            Err(e) => e,
        };
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("failed persisting OCR child lease"),
            "unexpected spawn error: {err_msg}"
        );

        // Extract the exact spawned PID from the error message (`pid=<N>`) and verify it is dead/reaped.
        let spawned_pid: i64 = err_msg
            .split("pid=")
            .nth(1)
            .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|digits| digits.parse().ok())
            .expect("spawn error should include spawned child pid");
        wait_until_pid_gone(spawned_pid, 0, "fail-closed unleased fake child");

        let swarm_log = fs::read_to_string(&ws.swarm_log_path).unwrap_or_default();
        assert!(
            swarm_log.contains("WARN") && swarm_log.contains("Failed persisting OCR child lease"),
            "failed lease persistence must log a WARN, got log: {swarm_log}"
        );
    }

    #[test]
    fn timeout_on_fallback_never_cascades_to_second_api_or_cools_down_first_fallback() {
        // Primary -> fallback:1 only on BillingOrAuth
        assert!(should_try_next_ocr_attempt(
            false,
            false,
            true,
            &OcrFailureKind::BillingOrAuth,
            &OcrOutwardCategory::BillingOrCredits402
        ));
        assert!(!should_try_next_ocr_attempt(
            false,
            false,
            true,
            &OcrFailureKind::RateLimited,
            &OcrOutwardCategory::WallClockTimeout
        ));

        // Fallback:1 -> fallback:2 MUST NOT cascade on WallClockTimeout or Timeout
        assert!(!should_try_next_ocr_attempt(
            true,
            false,
            true,
            &OcrFailureKind::RateLimited,
            &OcrOutwardCategory::WallClockTimeout
        ));
        assert!(!should_try_next_ocr_attempt(
            true,
            false,
            true,
            &OcrFailureKind::RateLimited,
            &OcrOutwardCategory::Timeout
        ));

        // Fallback:1 -> fallback:2 STILL cascades on genuine provider/rate/billing failures
        assert!(should_try_next_ocr_attempt(
            true,
            false,
            true,
            &OcrFailureKind::RateLimited,
            &OcrOutwardCategory::RateLimit429
        ));
        assert!(should_try_next_ocr_attempt(
            true,
            false,
            true,
            &OcrFailureKind::RateLimited,
            &OcrOutwardCategory::ProviderOrNetwork
        ));
        assert!(should_try_next_ocr_attempt(
            true,
            false,
            true,
            &OcrFailureKind::BillingOrAuth,
            &OcrOutwardCategory::BillingOrCredits402
        ));

        // Fallback:1 timing out must NOT put fallback:1 into cooldown (otherwise the next review
        // would bypass OpenRouter and go straight to fallback:2!).
        let (_tmp, ws, conn) = made_up_workspace();
        let now = now_iso();
        conn.execute(
            "INSERT INTO reviews (
                kind, author_peer, reviewer_peer, requested_tier, branch, head_sha,
                round, status, review_engine, ocr_status, created_at, updated_at
             ) VALUES ('code', 'codex', 'agy', 'standard', 'b', 'abc', 1, 'pending', 'ocr', 'running', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let r1 = conn.last_insert_rowid();
        let _ = fallback_review_to_peer_with_category(
            &ws,
            &conn,
            r1,
            "fallback:1",
            OcrFailureKind::RateLimited,
            OcrOutwardCategory::WallClockTimeout,
            OcrDiagSaveState::NotAttempted,
            None,
        )
        .unwrap();
        assert!(
            vendor_cooldown_remaining(&conn, "fallback:1").is_none(),
            "WallClockTimeout on fallback:1 must not cool down fallback:1"
        );

        conn.execute(
            "INSERT INTO reviews (
                kind, author_peer, reviewer_peer, requested_tier, branch, head_sha,
                round, status, review_engine, ocr_status, created_at, updated_at
             ) VALUES ('code', 'codex', 'agy', 'standard', 'b', 'def', 1, 'pending', 'ocr', 'running', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let r2 = conn.last_insert_rowid();
        let _ = fallback_review_to_peer_with_category(
            &ws,
            &conn,
            r2,
            "fallback:1",
            OcrFailureKind::RateLimited,
            OcrOutwardCategory::Timeout,
            OcrDiagSaveState::NotAttempted,
            None,
        )
        .unwrap();
        assert!(
            vendor_cooldown_remaining(&conn, "fallback:1").is_none(),
            "Request Timeout on fallback:1 must not cool down fallback:1"
        );

        // Genuine 429 rate limit on fallback:1 DOES still set cooldown.
        conn.execute(
            "INSERT INTO reviews (
                kind, author_peer, reviewer_peer, requested_tier, branch, head_sha,
                round, status, review_engine, ocr_status, created_at, updated_at
             ) VALUES ('code', 'codex', 'agy', 'standard', 'b', 'ghi', 1, 'pending', 'ocr', 'running', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let r3 = conn.last_insert_rowid();
        let _ = fallback_review_to_peer_with_category(
            &ws,
            &conn,
            r3,
            "fallback:1",
            OcrFailureKind::RateLimited,
            OcrOutwardCategory::RateLimit429,
            OcrDiagSaveState::NotAttempted,
            None,
        )
        .unwrap();
        assert!(
            vendor_cooldown_remaining(&conn, "fallback:1").is_some(),
            "429 rate limit on fallback:1 should still apply transient cooldown"
        );
    }

    #[test]
    fn test_ocr_git_grep_truncate_stream_boundaries_utf8_crlf_and_multimb() {
        let run = |input: &[u8], limit: usize| -> Vec<u8> {
            let mut out = Vec::new();
            truncate_grep_stream(std::io::Cursor::new(input), &mut out, limit).unwrap();
            out
        };

        // 1. Short lines & exact 2048-byte boundary stay verbatim
        let exact_2048 = "a".repeat(2048);
        let input_exact = format!("short:1:ok\n{exact_2048}\nnext:line\n");
        assert_eq!(run(input_exact.as_bytes(), 2048), input_exact.as_bytes());

        // 2. 2049-byte line truncates by exactly 1 byte
        let over_2049 = format!("{}\n", "b".repeat(2049));
        let expected_2049 = format!("{}... [truncated 1 bytes]\n", "b".repeat(2048));
        assert_eq!(run(over_2049.as_bytes(), 2048), expected_2049.as_bytes());

        // 3. Multi-MB single line streams in O(1) memory and caps output
        let two_mb_len = 2 * 1024 * 1024 + 123;
        let mut two_mb = vec![b'x'; two_mb_len];
        two_mb.push(b'\n');
        let out_2mb = run(&two_mb, 2048);
        assert!(out_2mb.len() < 2100, "unexpected len={}", out_2mb.len());
        let expected_2mb = format!(
            "{}... [truncated {} bytes]\n",
            "x".repeat(2048),
            two_mb_len - 2048
        );
        assert_eq!(out_2mb, expected_2mb.as_bytes());

        // 4. Multi-byte UTF-8 boundary (3-byte CJK & 4-byte emoji straddling byte 2048) never splits a rune
        let mut cjk_line = "a".repeat(2047).into_bytes();
        cjk_line.extend_from_slice("中".as_bytes()); // 3 bytes: 2047..2050
        cjk_line.extend_from_slice(&[b'z'; 50]);
        cjk_line.push(b'\n');
        let out_cjk = run(&cjk_line, 2048);
        let out_cjk_str = std::str::from_utf8(&out_cjk).expect("must be valid UTF-8");
        assert_eq!(
            out_cjk_str,
            format!("{}... [truncated 53 bytes]\n", "a".repeat(2047))
        );

        let mut emoji_line = "e".repeat(2046).into_bytes();
        emoji_line.extend_from_slice("🦀".as_bytes()); // 4 bytes: 2046..2050
        emoji_line.extend_from_slice(b"tail\n");
        let out_emoji = run(&emoji_line, 2048);
        let out_emoji_str = std::str::from_utf8(&out_emoji).expect("must be valid UTF-8");
        assert_eq!(
            out_emoji_str,
            format!("{}... [truncated 8 bytes]\n", "e".repeat(2046))
        );

        // 5. Invalid raw bytes earlier in line do not panic and still protect trailing partial UTF-8
        let mut invalid_mid = b"\xff\xfe".to_vec();
        invalid_mid.extend_from_slice(&vec![b'k'; 2044]); // 2046 bytes
        invalid_mid.extend_from_slice("🦀".as_bytes()); // straddles 2048
        invalid_mid.extend_from_slice(b"after\n");
        let out_invalid = run(&invalid_mid, 2048);
        assert!(out_invalid.starts_with(&invalid_mid[..2046]));
        assert!(out_invalid.ends_with(b"... [truncated 9 bytes]\n"));

        // 6. CRLF preservation (under limit, exact limit, and truncated) + 1-byte chunked reads
        struct TinyReader<'a> {
            data: &'a [u8],
            pos: usize,
        }
        impl std::io::Read for TinyReader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.pos >= self.data.len() {
                    return Ok(0);
                }
                buf[0] = self.data[self.pos];
                self.pos += 1;
                Ok(1)
            }
        }
        let crlf_mix = format!(
            "short\r\n{}\r\n{}\r\nno_trailing_nl",
            "c".repeat(2048),
            "d".repeat(2050),
        );
        let mut tiny_out = Vec::new();
        truncate_grep_stream(
            TinyReader {
                data: crlf_mix.as_bytes(),
                pos: 0,
            },
            &mut tiny_out,
            2048,
        )
        .unwrap();
        let expected_crlf = format!(
            "short\r\n{}\r\n{}... [truncated 2 bytes]\r\nno_trailing_nl",
            "c".repeat(2048),
            "d".repeat(2048),
        );
        assert_eq!(tiny_out, expected_crlf.as_bytes());
    }

    #[test]
    fn test_ocr_git_grep_null_column_match_window_and_fallbacks() {
        struct ChunkReader<'a> {
            data: &'a [u8],
            pos: usize,
            chunk_len: usize,
        }
        impl std::io::Read for ChunkReader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.pos >= self.data.len() {
                    return Ok(0);
                }
                let take = self.chunk_len.min(buf.len()).min(self.data.len() - self.pos);
                buf[..take].copy_from_slice(&self.data[self.pos..self.pos + take]);
                self.pos += take;
                Ok(take)
            }
        }
        let run = |input: &[u8], limit: usize| -> Vec<u8> {
            let mut out = Vec::new();
            truncate_grep_null_column_stream(std::io::Cursor::new(input), &mut out, limit).unwrap();
            out
        };
        let run_chunked = |input: &[u8], limit: usize, chunk_len: usize| -> Vec<u8> {
            let mut out = Vec::new();
            truncate_grep_null_column_stream(
                ChunkReader {
                    data: input,
                    pos: 0,
                    chunk_len,
                },
                &mut out,
                limit,
            )
            .unwrap();
            out
        };

        // 1. Short lines & exact 2048-byte line (even with match near EOL) remain verbatim without markers.
        let exact_body = format!("{}needle_end", "a".repeat(2048 - "needle_end".len()));
        let col_exact = 2048 - "needle_end".len() + 1;
        let short_and_exact = format!(
            "HEAD:dir/a:b.json\x001\x005\x00hit here\nHEAD:exact.json\x002\x00{col_exact}\x00{exact_body}\n"
        );
        let expected_exact = format!("HEAD:dir/a:b.json:1:hit here\nHEAD:exact.json:2:{exact_body}\n");
        assert_eq!(run(short_and_exact.as_bytes(), 2048), expected_exact.as_bytes());
        assert_eq!(
            run_chunked(short_and_exact.as_bytes(), 2048, 1),
            expected_exact.as_bytes()
        );

        // 2. Match in first half (`col=200`) on a 200 KiB line keeps `[0..2048]` and omits tail.
        let mut line_200k = vec![b'x'; 200 * 1024];
        line_200k[199..199 + b"FIRST_HIT".len()].copy_from_slice(b"FIRST_HIT");
        let mut first_half_in = b"HEAD:big.json\x001\x00200\x00".to_vec();
        first_half_in.extend_from_slice(&line_200k);
        first_half_in.push(b'\n');
        let first_half_out = String::from_utf8(run(&first_half_in, 2048)).unwrap();
        assert!(first_half_out.starts_with("HEAD:big.json:1:"));
        assert!(first_half_out.contains("FIRST_HIT"));
        assert!(!first_half_out.contains("[... omitted 0 bytes]"));
        assert!(first_half_out.ends_with(&format!(" [... omitted {} bytes]\n", 200 * 1024 - 2048)));

        // 3. Match in second half of first window (`1025..2048`, here `col_0 = 1800`) triggers sliding window
        //    only once line exceeds `2048`, consistent across cursor, 1-byte reads, and 700-byte reads!
        let mut slide_body = vec![b's'; 4096];
        slide_body[1800..1800 + b"SLIDE_HIT".len()].copy_from_slice(b"SLIDE_HIT");
        let mut slide_in = b"HEAD:slide.json\x007\x001801\x00".to_vec();
        slide_in.extend_from_slice(&slide_body);
        slide_in.push(b'\n');
        let slide_cursor = run(&slide_in, 2048);
        let slide_1b = run_chunked(&slide_in, 2048, 1);
        let slide_700b = run_chunked(&slide_in, 2048, 700);
        assert_eq!(slide_cursor, slide_1b);
        assert_eq!(slide_cursor, slide_700b);
        let slide_txt = std::str::from_utf8(&slide_cursor).unwrap();
        let expected_left = 1800 - 512; // 1288
        let expected_right = 4096 - (expected_left + 2048);
        assert!(slide_txt.contains("SLIDE_HIT"));
        assert!(slide_txt.starts_with(&format!("HEAD:slide.json:7:[... omitted {expected_left} bytes] ")));
        assert!(slide_txt.ends_with(&format!(" [... omitted {expected_right} bytes]\n")));

        // 4. Deep matches at col=3000 and col=150,000 and near-EOL in a 2 MiB line (O(1) memory).
        let two_mb_len = 2 * 1024 * 1024;
        let mut two_mb_body = vec![b'm'; two_mb_len];
        two_mb_body[2999..2999 + b"DEEP_3K".len()].copy_from_slice(b"DEEP_3K");
        two_mb_body[149_999..149_999 + b"DEEP_150K".len()].copy_from_slice(b"DEEP_150K");
        two_mb_body[two_mb_len - 12..].copy_from_slice(b"TAIL_MATCH!!");

        let mut in_3k = b"HEAD:dir/sub:a.json\x001\x003000\x00".to_vec();
        in_3k.extend_from_slice(&two_mb_body);
        in_3k.push(b'\n');
        let out_3k = String::from_utf8(run(&in_3k, 2048)).unwrap();
        assert!(out_3k.len() <= 2150, "out_3k len={}", out_3k.len());
        assert!(out_3k.starts_with("HEAD:dir/sub:a.json:1:[... omitted 2487 bytes] "));
        assert!(out_3k.contains("DEEP_3K"));

        let mut in_150k = b"HEAD:dir/sub:a.json\x001\x00150000\x00".to_vec();
        in_150k.extend_from_slice(&two_mb_body);
        in_150k.push(b'\n');
        let out_150k = String::from_utf8(run(&in_150k, 2048)).unwrap();
        assert!(out_150k.len() <= 2150, "out_150k len={}", out_150k.len());
        assert!(out_150k.contains("DEEP_150K"));
        assert!(out_150k.contains("[... omitted 149487 bytes] "));
        assert!(out_150k.ends_with(&format!(
            " [... omitted {} bytes]\n",
            two_mb_len - (149_487 + 2048)
        )));

        let eol_col = two_mb_len - 12 + 1;
        let mut in_eol = format!("HEAD:eol.json\x001\x00{eol_col}\x00").into_bytes();
        in_eol.extend_from_slice(&two_mb_body);
        in_eol.push(b'\n');
        let out_eol = String::from_utf8(run(&in_eol, 2048)).unwrap();
        assert!(out_eol.contains("TAIL_MATCH!!"));
        assert!(out_eol.ends_with("TAIL_MATCH!!\n"), "near-EOL window must not omit 0 trailing bytes: {out_eol}");

        // 5. Multi-byte UTF-8 trimming on BOTH left and right window boundaries.
        // Place `win_start` inside a 4-byte emoji (bytes 149_485..149_489) and end straddling a 3-byte CJK char.
        // Target col_0 = 149_999 -> raw win_start = 149_999 - 512 = 149_487, win_end = 151_535.
        let mut utf8_body = vec![b'u'; 160_000];
        utf8_body[149_485..149_489].copy_from_slice("🦀".as_bytes()); // straddles left edge 149_487 (drops 2 cont bytes)
        utf8_body[149_999..149_999 + b"UTF8_HIT".len()].copy_from_slice(b"UTF8_HIT");
        utf8_body[151_534..151_537].copy_from_slice("中".as_bytes()); // starts at 151_534, straddles right edge 151_535
        let mut utf8_in = b"HEAD:utf8.json\x003\x00150000\x00".to_vec();
        utf8_in.extend_from_slice(&utf8_body);
        utf8_in.push(b'\n');
        let utf8_out = String::from_utf8(run(&utf8_in, 2048)).expect("must be valid UTF-8 on both edges");
        assert!(utf8_out.contains("UTF8_HIT"));
        assert!(utf8_out.starts_with("HEAD:utf8.json:3:[... omitted 149489 bytes] "));
        assert!(utf8_out.ends_with(&format!(" [... omitted {} bytes]\n", 160_000 - 151_534)));

        // 6. Non-3-NUL fallback lines, filename containing `\n` under `-z` (both working-tree
        //    and `<rev>:<path>`), binary banner before `\n`-path, CRLF & no-EOF-NL.
        let overflow_hdr = format!("{}\x001\x001\x00tail\n", "p".repeat(MAX_OCR_GIT_GREP_HEADER_BYTES + 10));
        let mut nl_path_in = Vec::new();
        nl_path_in.extend_from_slice(b"Binary file blob.bin matches\n");
        nl_path_in.extend_from_slice(b"dir/line1\nline2\"q\\b.txt\x004\x003000\x00");
        nl_path_in.extend_from_slice(&two_mb_body);
        nl_path_in.push(b'\n');
        nl_path_in.extend_from_slice(b"HEAD:dir:1/a\nb\rc.json\x002\x001\x00short_nl_hit\n");
        nl_path_in.extend_from_slice(b"HEAD:a.json\x005\x00notnum\x00payload\r\nHEAD:empty\x001\x001\x00\n");
        nl_path_in.extend_from_slice(overflow_hdr.as_bytes());
        nl_path_in.extend_from_slice(b"HEAD:noeol\x009\x001\x00tail_line");
        let mixed_out = String::from_utf8(run_chunked(&nl_path_in, 2048, 13)).unwrap();
        assert!(mixed_out.contains("Binary file blob.bin matches\n"));
        assert!(
            mixed_out.lines().any(|l| {
                l.starts_with("\"dir/line1\\nline2\\\"q\\\\b.txt\":4:[... omitted 2487 bytes] ")
                    && l.contains("DEEP_3K")
            }),
            "filename with newline must stay intact as C-quoted single match line, got:\n{}",
            mixed_out
                .lines()
                .filter(|l| l.len() < 400)
                .collect::<Vec<_>>()
                .join("\n")
        );
        assert!(
            mixed_out.contains("HEAD:\"dir:1/a\\nb\\rc.json\":2:short_nl_hit\n"),
            "missing <rev>:<c-quoted-path> output:\n{mixed_out}"
        );
        assert!(mixed_out.contains("HEAD:a.json:5:notnum:payload\r\n"));
        assert!(mixed_out.contains("HEAD:empty:1:\n"));
        assert!(mixed_out.contains("... [truncated "));
        assert!(mixed_out.ends_with("HEAD:noeol:9:tail_line"));
    }

    #[test]
    fn test_ocr_git_grep_subcommand_and_flag_detection() {
        let to_args = |items: &[&str]| -> Vec<std::ffi::OsString> {
            items.iter().map(std::ffi::OsString::from).collect()
        };

        // Match-window (`-z --column` injection) safe invocations: requires `-n`/`--line-number`
        // AND explicit `--no-color`/`--color=never` (final color option wins).
        for yes_window in [
            &["grep", "-n", "--no-color", "-I", "foo", "HEAD"][..],
            &["grep", "--line-number", "--color=never", "needle"][..],
            &["-C", "/repo", "-c", "core.quotepath=false", "--no-pager", "grep", "-In", "--no-color", "foo", "HEAD"][..],
            &["-C/repo", "--git-dir=/repo/.git", "--work-tree", "/repo", "grep", "--line-number", "--no-color", "foo"][..],
            &["--attr-source", "HEAD", "--config-env", "a.b=HOME", "grep", "-n", "--no-color", "foo"][..],
            &["grep", "-n", "--color=always", "--no-color", "foo"][..],
            &["grep", "-n", "--no-color", "--", "-l"][..],
            &["grep", "-e", "-l", "-n", "--no-color", "HEAD"][..],
            &["grep", "-ne", "-l", "--no-color", "HEAD"][..],
            &["grep", "-e-l", "-n", "--no-color", "HEAD"][..],
            &["grep", "-l", "--no-files-with-matches", "-n", "--no-color", "foo"][..],
            &["grep", "--no-line-number", "-n", "--no-color", "foo"][..],
        ] {
            let mode = classify_git_grep_args(&to_args(yes_window));
            assert!(
                matches!(mode, GrepTruncateMode::MatchWindowViaNullColumn { .. }),
                "expected MatchWindowViaNullColumn for {yes_window:?}, got {mode:?}"
            );
        }

        // Verify `build_null_column_grep_args` inserts `-z --column` immediately after `grep`.
        let raw = to_args(&["-C", "/repo", "grep", "-n", "-I", "--no-color", "needle", "HEAD"]);
        let GrepTruncateMode::MatchWindowViaNullColumn { grep_arg_idx } =
            classify_git_grep_args(&raw)
        else {
            panic!("expected MatchWindowViaNullColumn");
        };
        assert_eq!(
            build_null_column_grep_args(&raw, grep_arg_idx),
            to_args(&[
                "-C",
                "/repo",
                "grep",
                "-z",
                "--column",
                "-n",
                "-I",
                "--no-color",
                "needle",
                "HEAD"
            ])
        );

        // Prefix-only truncation (cannot inject `-z --column`, e.g. missing `-n`, missing explicit
        // `--no-color`, `--no-null`, `--no-line-number`, `--regexp -n`, or formatting flags).
        for prefix_only in [
            &["grep", "needle"][..],
            &["grep", "-n", "-I", "foo", "HEAD"][..],               // omitted `--no-color` (config color.grep=always unsafe)
            &["-c", "color.grep=always", "grep", "-n", "foo"][..],  // omitted `--no-color`
            &["grep", "-n", "--no-color", "--color=always", "foo"][..],
            &["grep", "-n", "--no-color", "--color=auto", "foo"][..],
            &["grep", "-n", "--no-color", "--color", "foo"][..],
            &["grep", "-n", "--no-color", "--no-null", "foo"][..],
            &["grep", "-z", "--no-null", "-n", "--no-color", "foo"][..],
            &["grep", "-n", "--no-color", "--no-line-number", "foo"][..],
            &["grep", "--no-color", "--regexp", "-n", "HEAD"][..],   // `-n` is value of `--regexp`
            &["grep", "--no-color", "--file", "-n", "HEAD"][..],     // `-n` is value of `--file`
            &["grep", "--no-color", "--parent-basename", "-n", "HEAD"][..],
            &["grep", "--no-color", "--", "-n"][..],                 // `-n` after `--` is pattern
            &["grep", "--no-color", "-e", "-n", "HEAD"][..],         // `-n` is pattern arg to `-e`
            &["grep", "-h", "-n", "--no-color", "foo"][..],          // `-h` is `--no-filename`
            &["grep", "-o", "-n", "--no-color", "foo"][..],
            &["grep", "-v", "-n", "--no-color", "foo"][..],
            &["grep", "-p", "-n", "--no-color", "foo"][..],
            &["grep", "-W", "-n", "--no-color", "foo"][..],
            &["grep", "-n", "--no-color", "-C", "2", "foo"][..],
            &["grep", "-n", "--no-color", "-C2", "foo"][..],
            &["grep", "-n", "--no-color", "-2", "foo"][..],
            &["grep", "-n", "--no-color", "--context=1", "foo"][..],
            &["grep", "-n", "--no-color", "--heading", "foo"][..],
            &["grep", "-n", "--no-color", "--column", "foo"][..],
            &["grep", "-n", "--no-color", "--no-column", "foo"][..],
            &["grep", "--", "-l"][..],
        ] {
            assert_eq!(
                classify_git_grep_args(&to_args(prefix_only)),
                GrepTruncateMode::PrefixOnly,
                "expected PrefixOnly for {prefix_only:?}"
            );
        }

        // PassThrough via exec()
        for passthrough in [
            &["diff", "main..HEAD"][..],
            &["show", "HEAD:data/big.json"][..],
            &["-C", "/repo", "show", "HEAD:grep"][..],
            &["rev-parse", "HEAD"][..],
            &["--version"][..],
            &["--exec-path", "/tmp", "grep", "-n", "foo"][..],
            &["--html-path", "grep", "-n", "foo"][..],
            &["grep", "-z", "-n", "foo"][..],
            &["grep", "--null", "-n", "foo"][..],
            &["grep", "-nz", "foo"][..],
            &["grep", "-l", "foo"][..],
            &["grep", "-Il", "foo"][..],
            &["grep", "-n", "-l", "foo"][..],
            &["grep", "--files-with-matches", "-n", "foo"][..],
            &["grep", "--name-only", "foo"][..],
            &["grep", "-L", "foo"][..],
            &["grep", "--files-without-match", "foo"][..],
            &["grep", "-c", "foo"][..],
            &["grep", "--count", "foo"][..],
            &["grep", "-q", "foo"][..],
            &["grep", "--quiet", "foo"][..],
            &["grep", "--help"][..],
        ] {
            assert_eq!(
                classify_git_grep_args(&to_args(passthrough)),
                GrepTruncateMode::PassThrough,
                "expected PassThrough for {passthrough:?}"
            );
        }
    }

    #[test]
    fn test_ocr_git_wrapper_path_resolution_sanitization_and_self_recursion_guard() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd_dir = tmp.path().join("cwd");
        let run_dir = tmp.path().join("run");
        let self_dir = tmp.path().join("self-bin");
        let sys_dir = tmp.path().join("sys-bin");
        let rel_dir = cwd_dir.join("rel-bin");
        fs::create_dir_all(&cwd_dir).unwrap();
        fs::create_dir_all(&run_dir).unwrap();
        fs::create_dir_all(&self_dir).unwrap();
        fs::create_dir_all(&sys_dir).unwrap();
        fs::create_dir_all(&rel_dir).unwrap();

        let stable_exe = self_dir.join("peerswarm");
        fs::write(&stable_exe, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&stable_exe, fs::Permissions::from_mode(0o755)).unwrap();

        // Another symlink on PATH pointing back to `stable_exe` must be skipped to avoid self-recursion.
        let decoy_dir = tmp.path().join("decoy-bin");
        fs::create_dir_all(&decoy_dir).unwrap();
        std::os::unix::fs::symlink(&stable_exe, decoy_dir.join("git")).unwrap();

        let real_git = sys_dir.join("git");
        fs::write(&real_git, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&real_git, fs::Permissions::from_mode(0o755)).unwrap();

        let path_env = std::env::join_paths([&decoy_dir, &sys_dir]).unwrap();
        let guard = prepare_ocr_git_wrapper_with(&run_dir, &stable_exe, &path_env, &cwd_dir)
            .expect("expected wrapper guard");
        assert_eq!(guard.bin_dir, run_dir.join("bin"));
        assert!(guard.owns_temp_dir.is_none());
        assert!(guard.real_git.is_absolute());
        assert_eq!(guard.real_git, real_git);
        assert_eq!(fs::read_link(guard.bin_dir.join("git")).unwrap(), stable_exe);

        let parts: Vec<PathBuf> = std::env::split_paths(&guard.joined_path).collect();
        assert_eq!(parts[0], guard.bin_dir);

        let cleaned = sanitized_child_path_without_wrapper(
            Some(&guard.joined_path),
            Some(&guard.bin_dir),
            Some(&stable_exe),
        )
        .unwrap();
        let cleaned_parts: Vec<PathBuf> = std::env::split_paths(&cleaned).collect();
        assert_eq!(cleaned_parts, vec![sys_dir.clone()]);

        // 1. Relative and empty PATH entries resolve to an ABSOLUTE `real_git` path.
        let rel_git = rel_dir.join("git");
        fs::write(&rel_git, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&rel_git, fs::Permissions::from_mode(0o755)).unwrap();
        let rel_path_env = std::ffi::OsString::from("./rel-bin");
        let resolved_rel =
            resolve_real_git_in_path(&rel_path_env, &run_dir, Some(&stable_exe), &cwd_dir)
                .expect("relative PATH entry must resolve");
        assert!(resolved_rel.is_absolute(), "resolved_rel={resolved_rel:?}");
        assert_eq!(resolved_rel, rel_git);

        let empty_path_git = cwd_dir.join("git");
        fs::write(&empty_path_git, "#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&empty_path_git, fs::Permissions::from_mode(0o755)).unwrap();
        let resolved_empty = resolve_real_git_in_path(
            std::ffi::OsStr::new(":/nonexistent"),
            &run_dir,
            Some(&stable_exe),
            &cwd_dir,
        )
        .expect("empty PATH entry must resolve against cwd");
        assert!(resolved_empty.is_absolute());
        assert_eq!(resolved_empty, empty_path_git);

        // Present empty `PATH=""` is valid on Unix (`cwd`), distinct from missing `PATH` (`None`).
        let present_empty_path =
            resolve_ocr_wrapper_path_env(Some(std::ffi::OsString::from("")))
                .expect("present empty PATH must succeed");
        let empty_env_guard =
            prepare_ocr_git_wrapper_with(&run_dir, &stable_exe, &present_empty_path, &cwd_dir)
                .expect("present empty PATH must resolve ./git against cwd");
        assert_eq!(empty_env_guard.real_git, empty_path_git);
        assert!(resolve_ocr_wrapper_path_env(None).is_err());

        // 2. A `run_dir` containing `:` falls back to a private 0700 temp wrapper dir and removes it on Drop.
        let colon_run_dir = tmp.path().join("ws:colon/run");
        fs::create_dir_all(&colon_run_dir).unwrap();
        let colon_guard =
            prepare_ocr_git_wrapper_with(&colon_run_dir, &stable_exe, &path_env, &cwd_dir)
                .expect("colon run_dir must succeed via temp wrapper dir");
        let temp_wrapper_dir = colon_guard
            .owns_temp_dir
            .clone()
            .expect("colon run_dir must allocate owned temp dir");
        assert_eq!(colon_guard.bin_dir, temp_wrapper_dir);
        assert!(temp_wrapper_dir.is_dir());
        assert_eq!(
            fs::read_link(temp_wrapper_dir.join("git")).unwrap(),
            stable_exe
        );
        let first_path_entry = std::env::split_paths(&colon_guard.joined_path).next().unwrap();
        assert_eq!(first_path_entry, temp_wrapper_dir);
        drop(colon_guard);
        assert!(
            !temp_wrapper_dir.exists(),
            "owned temp wrapper dir must be removed on drop"
        );

        // 3. Missing `git` on PATH or non-executable binary fails closed with Err (never silent None).
        let empty_dir = tmp.path().join("no-git-here");
        fs::create_dir_all(&empty_dir).unwrap();
        let err_missing_git = prepare_ocr_git_wrapper_with(
            &colon_run_dir,
            &stable_exe,
            empty_dir.as_os_str(),
            &cwd_dir,
        )
        .err()
        .expect("missing git on PATH must fail closed with Err");
        assert!(
            err_missing_git.to_string().contains("resolve an external `git`"),
            "unexpected error: {err_missing_git}"
        );

        // 4. Cargo test-harness binaries in `.../deps/<name>-<hex>` are detected cleanly.
        assert!(is_cargo_test_harness_exe(&tmp.path().join("deps/peerswarm-deadbeef1234")));
        assert!(is_cargo_test_harness_exe(&tmp.path().join("deps/integration-0123456789abcdef")));
        assert!(!is_cargo_test_harness_exe(&tmp.path().join("deps/peerswarm-v2")));
        assert!(!is_cargo_test_harness_exe(&stable_exe));
    }

    #[test]
    fn test_ocr_git_wrapper_pre_spawn_stop_cleans_run_dir_without_spawning_ocr() {
        let tmp_marker = tempfile::tempdir().unwrap();
        let spawned_marker = tmp_marker.path().join("ocr-should-not-spawn.txt");
        let script = format!(
            "#!/bin/sh\ntouch \"{}\"\nexit 0\n",
            spawned_marker.display()
        );
        let (_tmp, ws, head_sha) = make_fake_ocr_git_workspace(&script, "");
        let conn = db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/pre-spawn-stop', ?1, 1, 'pending', 'Pre-spawn stop test', 'ocr', 'queued', '2026-12-04T00:00:00Z', '2026-12-04T00:00:00Z')",
            params![head_sha],
        )
        .unwrap();
        let review_id = conn.last_insert_rowid();
        drop(conn);

        let stop = AtomicBool::new(true);
        let rv = execute_ocr_review(&ws, review_id, Some(&stop), None)
            .expect("pre-spawn stop must fall back cleanly");
        assert_eq!(rv.review_engine, "peer");
        assert_eq!(rv.ocr_status.as_deref(), Some("fallback"));
        assert_eq!(
            rv.ocr_error.as_deref(),
            Some(OcrOutwardCategory::InterruptedByShutdown.fixed_message())
        );
        assert!(
            !spawned_marker.exists(),
            "fake ocr must never be spawned when stop is already set"
        );
        let leftovers: Vec<_> = fs::read_dir(ws.state_dir.join("caches/ocr-runs"))
            .map(|rd| rd.flatten().collect())
            .unwrap_or_default();
        assert!(
            leftovers.is_empty(),
            "pre-spawn stop must clean up run_dir: {leftovers:?}"
        );
    }

    #[test]
    fn followup_route_applies_to_r2_plus_all_tiers_and_is_included_in_routes() {
        let tmp = tempfile::tempdir().unwrap();
        let key_path = tmp.path().join("or.key");
        fs::write(&key_path, "sk-or-test-followup-key\n").unwrap();
        let fake_ocr = tmp.path().join("fake-ocr");
        fs::write(&fake_ocr, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = fs::metadata(&fake_ocr).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&fake_ocr, perms).unwrap();
        }
        let toml = format!(
            r#"
[project]
name = "followup-test"
state_dir = "peerswarm.state"
master = "agy"

[ocr]
enabled = true
binary = "{}"
api_base = "https://openrouter.ai/api/v1"
api_key_env = ""
api_key_file = "{}"
default_effort = "low"

[ocr.vendors.google]
fast = {{ model = "google/gemini-4-hydrogen", reasoning_effort = "low", ocr_effort = "low" }}
standard = {{ model = "google/gemini-4-hydrogen", reasoning_effort = "low", ocr_effort = "low" }}
premium = {{ model = "google/gemini-4-neon", reasoning_effort = "medium", ocr_effort = "low" }}

[ocr.vendors.anthropic]
fast = {{ model = "anthropic/claude-sonnet-5.5", reasoning_effort = "medium", ocr_effort = "low", api_base = "https://openrouter.ai/api", protocol = "anthropic" }}
standard = {{ model = "anthropic/claude-sonnet-5.5", reasoning_effort = "medium", ocr_effort = "low", api_base = "https://openrouter.ai/api", protocol = "anthropic" }}
followup = {{ model = "anthropic/claude-haiku-5.5", reasoning_effort = "medium", ocr_effort = "low", api_base = "https://openrouter.ai/api", protocol = "anthropic" }}
premium = {{ model = "anthropic/claude-opus-5.5", reasoning_effort = "medium", ocr_effort = "low", api_base = "https://openrouter.ai/api", protocol = "anthropic" }}

[ocr.vendors.openai]
fast = {{ model = "openai/gpt-6.2-sol", reasoning_effort = "medium", ocr_effort = "low" }}
standard = {{ model = "openai/gpt-6.2-sol", reasoning_effort = "medium", ocr_effort = "low" }}
followup = {{ model = "openai/gpt-6-luna", reasoning_effort = "medium", ocr_effort = "low" }}
premium = {{ model = "openai/gpt-6.2-sol", reasoning_effort = "high", ocr_effort = "low" }}

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#,
            fake_ocr.display(),
            key_path.display()
        );
        fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();
        db::set_meta(&conn, META_OCR_HEARTBEAT, &now_iso()).unwrap();

        // routes() must include the followup routes (used for secret redaction).
        let all_models: Vec<&str> = ws.config.ocr.routes().map(|r| r.model.as_str()).collect();
        assert!(all_models.contains(&"anthropic/claude-haiku-5.5"));
        assert!(all_models.contains(&"openai/gpt-6-luna"));

        let pick_model = |peer: &str, tier: &str, round: i64| -> (String, Option<String>) {
            match evaluate_ocr_routing_for_round(
                &ws,
                &conn,
                "code",
                "auto",
                peer,
                tier,
                Some("work/test/branch"),
                Some("deadbeef"),
                round,
            )
            .unwrap()
            {
                OcrRoutingDecision::UseOcr { model, reasoning_effort, .. } => (model, reasoning_effort),
                other => panic!("expected UseOcr for {peer}/{tier}/R{round}, got {other:?}"),
            }
        };

        // Anthropic: R1 standard -> sonnet-5.5, R1 premium -> opus-5.5; R2+ ALL tiers step down to haiku-5.5.
        assert_eq!(pick_model("claude", "standard", 1), ("anthropic/claude-sonnet-5.5".into(), Some("medium".into())));
        assert_eq!(pick_model("claude", "standard", 2), ("anthropic/claude-haiku-5.5".into(), Some("medium".into())));
        assert_eq!(pick_model("claude", "fast", 3), ("anthropic/claude-haiku-5.5".into(), Some("medium".into())));
        assert_eq!(pick_model("claude", "premium", 1), ("anthropic/claude-opus-5.5".into(), Some("medium".into())));
        assert_eq!(pick_model("claude", "premium", 2), ("anthropic/claude-haiku-5.5".into(), Some("medium".into())));
        assert_eq!(pick_model("claude", "premium", 5), ("anthropic/claude-haiku-5.5".into(), Some("medium".into())));

        // OpenAI: R1 standard -> gpt-6.2-sol (med), R1 premium -> gpt-6.2-sol (high); R2+ ALL tiers step down to gpt-6-luna.
        assert_eq!(pick_model("codex", "standard", 1), ("openai/gpt-6.2-sol".into(), Some("medium".into())));
        assert_eq!(pick_model("codex", "standard", 2), ("openai/gpt-6-luna".into(), Some("medium".into())));
        assert_eq!(pick_model("codex", "premium", 1), ("openai/gpt-6.2-sol".into(), Some("high".into())));
        assert_eq!(pick_model("codex", "premium", 2), ("openai/gpt-6-luna".into(), Some("medium".into())));

        // Google (no followup configured): R1/R2 standard stay gemini-4-hydrogen (low); premium stays gemini-4-neon (med).
        assert_eq!(pick_model("agy", "standard", 1), ("google/gemini-4-hydrogen".into(), Some("low".into())));
        assert_eq!(pick_model("agy", "standard", 2), ("google/gemini-4-hydrogen".into(), Some("low".into())));
        assert_eq!(pick_model("agy", "premium", 1), ("google/gemini-4-neon".into(), Some("medium".into())));
        assert_eq!(pick_model("agy", "premium", 2), ("google/gemini-4-neon".into(), Some("medium".into())));
    }

    #[test]
    fn explicit_base_delta_followups_narrow_linear_and_rebased_rounds_without_leaking_backwards() {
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
            assert!(out.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&out.stderr));
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        git(&["init", "-b", "dev"]);
        fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "explicit-delta-test"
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
        git(&["commit", "-m", "root"]);
        let older_base = git(&["rev-parse", "HEAD"]);

        fs::write(root.join("src/pre.rs"), "pub fn pre() -> i32 { 0 }\n").unwrap();
        git(&["add", "src/pre.rs"]);
        git(&["commit", "-m", "base commit"]);
        let base_sha = git(&["rev-parse", "HEAD"]);

        // R1 on branch with explicit `--base base_sha` touches BOTH a.rs and b.rs
        git(&["checkout", "-b", "work/agy/explicit-delta"]);
        fs::write(root.join("src/a.rs"), "pub fn a() -> i32 { 10 }\n").unwrap();
        fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 20 }\n").unwrap();
        git(&["add", "."]);
        git(&["commit", "-m", "r1 full"]);
        let sha_r1 = git(&["rev-parse", "HEAD"]);

        // R2 adds a linear fixup commit touching ONLY b.rs
        fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 21 }\n").unwrap();
        git(&["add", "src/b.rs"]);
        git(&["commit", "-m", "r2 fix b"]);
        let sha_r2 = git(&["rev-parse", "HEAD"]);

        let ws = Workspace::load_from_root(root.clone()).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();

        // Completed R1 with explicit base_sha
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'premium', 'work/agy/explicit-delta', ?1, ?2, 1, 'changes_requested', 'Fix src/b.rs', '2026-12-06T00:00:00Z', '2026-12-06T00:01:00Z')",
            params![sha_r1, base_sha],
        )
        .unwrap();
        let r1_id = conn.last_insert_rowid();

        // Pending R2 with the SAME explicit base_sha -> MUST narrow to linear ancestor delta sha_r1..sha_r2!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'premium', 'work/agy/explicit-delta', ?1, ?2, 2, 'pending', 'Fixed b.rs', '2026-12-06T00:02:00Z', '2026-12-06T00:02:00Z')",
            params![sha_r2, base_sha],
        )
        .unwrap();
        let r2 = review::get_review(&conn, conn.last_insert_rowid()).unwrap();
        let t2 = resolve_git_review_target_with_conn(&ws, &conn, &r2).unwrap();
        assert_eq!(t2.delta_mode.as_deref(), Some("ancestor"));
        assert_eq!(t2.delta_from_review_id, Some(r1_id));
        assert_eq!(t2.base_ref.as_deref(), Some(sha_r1.as_str()));
        assert_eq!(t2.head_ref, sha_r2);
        assert_eq!(git_diff_files(&t2.repo_dir, t2.base_ref.as_deref().unwrap(), &t2.head_ref), vec!["src/b.rs"]);

        let parsed = parse_and_validate_ocr_output(&OcrJsonOutput {
            status: "success".into(),
            summary: Some(OcrJsonSummary { files_reviewed: 1, ..Default::default() }),
            ..Default::default()
        })
        .unwrap();
        let report = format_ocr_markdown_report(&r2, "anthropic/claude-haiku-5.5", Some("medium"), "low", Some(&t2), &parsed);
        assert!(report.contains(&format!("**Diff Scope:** delta `{}..{}` (commits since Review #{r1_id})", short_sha(&sha_r1), short_sha(&sha_r2))));

        // Expanding --base backwards to `older_base` (which includes unreviewed src/pre.rs) must NOT
        // narrow via Pass 1 ancestor delta and skip src/pre.rs!
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'premium', 'work/agy/explicit-delta', ?1, ?2, 3, 'pending', 'Expanded base', '2026-12-06T00:03:00Z', '2026-12-06T00:03:00Z')",
            params![sha_r2, older_base],
        )
        .unwrap();
        let r_back = review::get_review(&conn, conn.last_insert_rowid()).unwrap();
        let t_back = resolve_git_review_target_with_conn(&ws, &conn, &r_back).unwrap();
        assert_ne!(t_back.delta_mode.as_deref(), Some("ancestor"));
        assert_eq!(t_back.base_ref.as_deref(), Some(older_base.as_str()));
        assert!(!t_back.extra_excludes.contains(&"src/pre.rs".to_string()));

        // Rebased explicit --base onto a newer dev commit (unrelated file src/c.rs): unchanged src/a.rs
        // is excluded via rebase-exclude while flagged/edited src/b.rs stays in scope!
        git(&["checkout", "dev"]);
        fs::write(root.join("src/c.rs"), "pub fn c() -> i32 { 3 }\n").unwrap();
        git(&["add", "src/c.rs"]);
        git(&["commit", "-m", "advance dev"]);
        let new_base = git(&["rev-parse", "HEAD"]);
        git(&["checkout", "-B", "work/agy/explicit-delta", &new_base]);
        fs::write(root.join("src/a.rs"), "pub fn a() -> i32 { 10 }\n").unwrap();
        fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 22 }\n").unwrap();
        git(&["add", "."]);
        git(&["commit", "-m", "rebased r3"]);
        let sha_r3 = git(&["rev-parse", "HEAD"]);

        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, summary, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'premium', 'work/agy/explicit-delta', ?1, ?2, 4, 'pending', 'Rebased fix', '2026-12-06T00:04:00Z', '2026-12-06T00:04:00Z')",
            params![sha_r3, new_base],
        )
        .unwrap();
        let r3 = review::get_review(&conn, conn.last_insert_rowid()).unwrap();
        let t3 = resolve_git_review_target_with_conn(&ws, &conn, &r3).unwrap();
        assert_eq!(t3.delta_mode.as_deref(), Some("rebase-exclude"));
        assert_eq!(t3.delta_from_review_id, Some(r1_id));
        assert_eq!(t3.extra_excludes, vec!["src/a.rs"]);
    }

    #[test]
    fn ocr_max_diff_files_cap_falls_back_to_peer_without_vendor_cooldown_and_skips_already_merged() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        let git = |args: &[&str]| {
            let out = Command::new("git")
                .args(["-C", &repo.to_string_lossy()])
                .args(args)
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@t")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@t")
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&out.stderr));
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git(&["init", "-b", "dev"]);
        fs::write(repo.join("base.txt"), "base\n").unwrap();
        git(&["add", "base.txt"]);
        git(&["commit", "-m", "base"]);

        git(&["checkout", "-b", "work/claude/big-diff"]);
        for i in 0..4 {
            fs::write(repo.join(format!("f{i}.rs")), format!("pub fn f{i}() {{}}\n")).unwrap();
        }
        git(&["add", "."]);
        git(&["commit", "-m", "add 4 files"]);
        let head_sha = git(&["rev-parse", "HEAD"]);

        let fake_bin = repo.join("fake-ocr.sh");
        let invoked_flag = repo.join("ocr-was-invoked");
        fs::write(&fake_bin, format!("#!/bin/sh\ntouch {}\nexit 1\n", invoked_flag.display())).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let key_path = repo.join("or.key");
        fs::write(&key_path, "sk-or-test-key\n").unwrap();

        let toml = format!(
            "[project]\nname = \"test\"\nintegration_branch = \"dev\"\nstate_dir = \"peerswarm.state\"\nmaster = \"claude\"\n\n\
             [ocr]\nenabled = true\nbinary = \"{}\"\napi_key_env = \"\"\napi_key_file = \"{}\"\n\n\
             [ocr.vendors.openai]\nstandard = {{ model = \"openai/gpt-6.2-sol\", reasoning_effort = \"low\", ocr_effort = \"low\", max_diff_files = 2 }}\n\n\
             [peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"opus\"\n\n\
             [peers.codex]\ncli = \"codex\"\nvendor = \"openai\"\nmodel = \"gpt-6.2-sol\"\n",
            fake_bin.display(),
            key_path.display(),
        );
        fs::write(repo.join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(repo.to_path_buf()).unwrap();
        fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();
        let now = now_iso();

        // 1. 4 changed files > route max_diff_files=2 -> immediate fallback to peer, 0 binary invocations, 0 vendor cooldown.
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/big-diff', ?1, 1, 'pending', 'big', 'ocr', 'queued', ?2, ?2)",
            params![head_sha, now],
        )
        .unwrap();
        let rv_id = conn.last_insert_rowid();
        let out = execute_ocr_review(&ws, rv_id, None, None).unwrap();
        assert_eq!(out.review_engine, "peer");
        assert_eq!(out.ocr_status.as_deref(), Some("fallback"));
        assert_eq!(out.ocr_error.as_deref(), Some(OcrOutwardCategory::DiffTooLarge.fixed_message()));
        assert!(!invoked_flag.exists(), "ocr binary must not be spawned when diff exceeds max_diff_files");
        assert!(vendor_cooldown_remaining(&conn, "openai").is_none(), "diff_too_large must not cool down vendor");

        // 2. Effective file count respects extra_excludes (4 files - 2 excluded = 2 <= cap).
        let gt_with_excludes = GitReviewTarget {
            repo_dir: repo.to_path_buf(),
            base_ref: Some("dev".into()),
            head_ref: head_sha.clone(),
            extra_excludes: vec!["f0.rs".into(), "f1.rs".into()],
            ..Default::default()
        };
        assert_eq!(git_diff_file_count(&gt_with_excludes), Some(4));
        assert_eq!(git_diff_effective_file_count(&gt_with_excludes), Some(2));

        // 3. Queued OCR review linked to an already-merged merge cancels immediately without spawning binary.
        let mg = crate::merge::enqueue_merge_with_options(
            &conn, None, "work/claude/big-diff", "dev", Some(&head_sha), "claude", "standard", Some("codex"), false, "m", None,
        )
        .unwrap();
        conn.execute(
            "UPDATE merges SET status = 'merged', updated_at = ?1 WHERE id = ?2",
            params![now, mg.id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, merge_id, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', ?1, 'claude', 'codex', 'standard', 'work/claude/big-diff', ?2, 1, 'pending', 'late', 'ocr', 'queued', ?3, ?3)",
            params![mg.id, head_sha, now],
        )
        .unwrap();
        let late_id = conn.last_insert_rowid();
        let late_out = execute_ocr_review(&ws, late_id, None, None).unwrap();
        assert_eq!(late_out.status, "cancelled");
        assert_eq!(late_out.ocr_status.as_deref(), Some("cancelled"));
        assert!(!invoked_flag.exists());
    }

    #[test]
    fn test_branch_spec_parsing_gitmodules_and_url_slug_matching() {
        let plain = parse_branch_spec("work/claude/fitq-q-802").unwrap();
        assert_eq!(plain.repo_hint, None);
        assert_eq!(plain.explicit_remote, None);
        assert_eq!(plain.branch_name, "work/claude/fitq-q-802");

        let qual = parse_branch_spec("tpurtell/peerswarm:work/agy/gc-fixes-805").unwrap();
        assert_eq!(qual.repo_hint.as_deref(), Some("tpurtell/peerswarm"));
        assert_eq!(qual.explicit_remote, None);
        assert_eq!(qual.branch_name, "work/agy/gc-fixes-805");

        let sub = parse_branch_spec("third_party/sparkinfer:refs/heads/work/claude/fitq-q-802").unwrap();
        assert_eq!(sub.repo_hint.as_deref(), Some("third_party/sparkinfer"));
        assert_eq!(sub.branch_name, "work/claude/fitq-q-802");

        let rem = parse_branch_spec("refs/remotes/upstream/work/foo").unwrap();
        assert_eq!(rem.explicit_remote.as_deref(), Some("upstream"));
        assert_eq!(rem.branch_name, "work/foo");

        for bad in [
            "",
            "repo:",
            ":branch",
            "-bad",
            "repo:--upload-pack=x",
            "a:b:c",
            "work/a..b",
            "work/*",
            "work/?",
            "work/[a]",
            "work/a~1",
            "work/a^2",
            "work/a@{0}",
            "work/.hidden",
            "work/a.lock",
            "work/a.",
            "work//a",
            "/work/a",
            "work/a/",
            "@",
            "HEAD",
            "work/a b",
        ] {
            assert!(parse_branch_spec(bad).is_err(), "expected invalid branch spec '{bad}' to fail");
        }

        assert_eq!(
            extract_repo_slugs_from_url("https://github.com/tpurtell/peerswarm.git"),
            vec!["peerswarm".to_string(), "tpurtell/peerswarm".to_string()]
        );
        assert_eq!(
            extract_repo_slugs_from_url("git@github.com:tpurtell/GPTQModel.git"),
            vec!["gptqmodel".to_string(), "tpurtell/gptqmodel".to_string()]
        );
        assert_eq!(
            extract_repo_slugs_from_url("ssh://git@github.com/tpurtell/sparkinfer-glmrt.git"),
            vec!["sparkinfer-glmrt".to_string(), "tpurtell/sparkinfer-glmrt".to_string()]
        );

        let gm_tmp = tempfile::tempdir().unwrap();
        let gm_path = gm_tmp.path().join(".gitmodules");
        fs::write(
            &gm_path,
            r#"
# comment
[submodule "third_party/sparkinfer"]
    path = third_party/sparkinfer
    url = https://github.com/tpurtell/sparkinfer-glmrt.git
    branch = master
[submodule "peerswarm"]
    path = peerswarm
    url = https://github.com/tpurtell/peerswarm.git
"#,
        )
        .unwrap();
        let parsed_gm = read_gitmodules_entries(&gm_path);
        assert_eq!(parsed_gm.len(), 2);
        assert_eq!(parsed_gm[0].name.as_deref(), Some("third_party/sparkinfer"));
        assert_eq!(parsed_gm[0].path.as_deref(), Some("third_party/sparkinfer"));
        assert_eq!(parsed_gm[0].branch.as_deref(), Some("master"));
        assert_eq!(parsed_gm[1].path.as_deref(), Some("peerswarm"));
    }

    struct SubmoduleTestEnv {
        tmp: tempfile::TempDir,
        main_bare: PathBuf,
        sub_bare: PathBuf,
        main_pusher: PathBuf,
        sub_pusher: PathBuf,
        ws_root: PathBuf,
        sub_checkout: PathBuf,
        main_base: String,
        sub_base: String,
        invoked_flag: PathBuf,
        argv_log: PathBuf,
        ws: Workspace,
        conn: Connection,
    }

    impl SubmoduleTestEnv {
        fn git(dir: &Path, args: &[&str]) -> String {
            let out = Command::new("git")
                .args(["-C", &dir.to_string_lossy()])
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@local")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git -C {} {:?} failed: {}",
                dir.display(),
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        }

        fn new(ocr_enabled: bool, fake_ocr_succeeds: bool) -> Self {
            crate::tmux::enable_process_test_tmux_isolation();
            let tmp = tempfile::tempdir().unwrap();
            let main_bare = tmp.path().join("remotes/tpurtell/cuteafd.git");
            let sub_bare = tmp.path().join("remotes/tpurtell/sparkinfer-glmrt.git");
            fs::create_dir_all(&main_bare).unwrap();
            fs::create_dir_all(&sub_bare).unwrap();
            Self::git(&main_bare, &["init", "--bare", "-b", "dev"]);
            Self::git(&sub_bare, &["init", "--bare", "-b", "master"]);

            let sub_pusher = tmp.path().join("sub-pusher");
            Self::git(tmp.path(), &["clone", "-q", &sub_bare.to_string_lossy(), &sub_pusher.to_string_lossy()]);
            Self::git(&sub_pusher, &["checkout", "-B", "master"]);
            fs::write(sub_pusher.join("kernel.py"), "def k(): return 1\n").unwrap();
            Self::git(&sub_pusher, &["add", "kernel.py"]);
            Self::git(&sub_pusher, &["commit", "-m", "sub base"]);
            let sub_base = Self::git(&sub_pusher, &["rev-parse", "HEAD"]);
            Self::git(&sub_pusher, &["push", "-q", "-u", "origin", "master"]);

            let main_pusher = tmp.path().join("main-pusher");
            Self::git(tmp.path(), &["clone", "-q", &main_bare.to_string_lossy(), &main_pusher.to_string_lossy()]);
            Self::git(&main_pusher, &["checkout", "-B", "dev"]);
            fs::write(main_pusher.join("README.md"), "# main\n").unwrap();
            Self::git(&main_pusher, &["add", "README.md"]);
            Self::git(&main_pusher, &["commit", "-m", "main base"]);
            Self::git(
                &main_pusher,
                &[
                    "-c",
                    "protocol.file.allow=always",
                    "submodule",
                    "add",
                    "-b",
                    "master",
                    &sub_bare.to_string_lossy(),
                    "third_party/sparkinfer",
                ],
            );
            Self::git(&main_pusher, &["commit", "-m", "add sparkinfer submodule"]);
            let main_base = Self::git(&main_pusher, &["rev-parse", "HEAD"]);
            Self::git(&main_pusher, &["push", "-q", "-u", "origin", "dev"]);

            let ws_root = tmp.path().join("ws");
            Self::git(
                tmp.path(),
                &[
                    "-c",
                    "protocol.file.allow=always",
                    "clone",
                    "-q",
                    "--recurse-submodules",
                    &main_bare.to_string_lossy(),
                    &ws_root.to_string_lossy(),
                ],
            );
            let sub_checkout = ws_root.join("third_party/sparkinfer");
            assert!(sub_checkout.join(".git").exists());

            let fake_ocr = tmp.path().join("fake-ocr.sh");
            let invoked_flag = tmp.path().join("ocr-invoked");
            let argv_log = tmp.path().join("ocr-argv.log");
            let script = if fake_ocr_succeeds {
                format!(
                    r#"#!/bin/sh
set -eu
touch "{marker}"
printf '%s\n' "$@" > "{argv}"
OUT=""
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--output" ]; then
    shift
    OUT="$1"
  fi
  shift
done
cat > "$OUT" <<'JSON'
{{"status":"complete","message":"Looks good","summary":{{"files_reviewed":1,"comments":0,"total_tokens":100,"input_tokens":80,"output_tokens":20}},"comments":[]}}
JSON
"#,
                    marker = invoked_flag.display(),
                    argv = argv_log.display(),
                )
            } else {
                format!("#!/bin/sh\ntouch '{}'\nexit 1\n", invoked_flag.display())
            };
            fs::write(&fake_ocr, script).unwrap();
            fs::set_permissions(&fake_ocr, fs::Permissions::from_mode(0o755)).unwrap();
            let key_file = tmp.path().join("ocr.key");
            fs::write(&key_file, "sk-or-test-key-813\n").unwrap();

            fs::write(
                ws_root.join("peerswarm.toml"),
                format!(
                    r#"
[project]
name = "sub-fetch-test"
integration_branch = "dev"
state_dir = "peerswarm.state"
master = "agy"

[ocr]
enabled = {enabled}
binary = "{bin}"
api_key_env = ""
api_key_file = "{key}"

[ocr.vendors.openai]
standard = {{ model = "openai/gpt-6.2-sol", reasoning_effort = "low", ocr_effort = "low" }}

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "sol"
"#,
                    enabled = ocr_enabled,
                    bin = fake_ocr.display(),
                    key = key_file.display(),
                ),
            )
            .unwrap();

            let ws = Workspace::load_from_root(ws_root.clone()).unwrap();
            fs::create_dir_all(&ws.work_dir).unwrap();
            let conn = db::open_workspace_db(&ws).unwrap();
            if ocr_enabled {
                record_worker_heartbeat(&conn);
            }
            Self {
                tmp,
                main_bare,
                sub_bare,
                main_pusher,
                sub_pusher,
                ws_root,
                sub_checkout,
                main_base,
                sub_base,
                invoked_flag,
                argv_log,
                ws,
                conn,
            }
        }

        fn commit_file(dir: &Path, filename: &str, content: &str, msg: &str) -> String {
            fs::write(dir.join(filename), content).unwrap();
            Self::git(dir, &["add", filename]);
            Self::git(dir, &["commit", "-m", msg]);
            Self::git(dir, &["rev-parse", "HEAD"])
        }

        fn req(
            &self,
            branch: Option<&str>,
            head_sha: Option<&str>,
            base_sha: Option<&str>,
            engine: &str,
        ) -> Result<review::RequestReviewResult> {
            self.req_full(None, branch, head_sha, base_sha, engine, false)
        }

        fn req_full(
            &self,
            merge_id: Option<i64>,
            branch: Option<&str>,
            head_sha: Option<&str>,
            base_sha: Option<&str>,
            engine: &str,
            send_mail: bool,
        ) -> Result<review::RequestReviewResult> {
            review::request_review(
                &self.ws,
                &self.conn,
                review::RequestReviewInput {
                    kind: "code",
                    author_peer: "claude",
                    reviewer_spec: "codex",
                    requested_tier: "standard",
                    merge_id,
                    item_id: None,
                    branch,
                    head_sha,
                    base_sha,
                    artifact_path: None,
                    summary: "test review",
                    engine,
                    send_mail,
                    no_probe: true,
                },
            )
        }
    }

    #[test]
    fn test_submodule_stale_ref_fetches_before_resolving_range_and_fails_closed_on_sha_mismatch() {
        let env = SubmoduleTestEnv::new(true, false);

        // Pusher creates `work/claude/fitq-q-802` at `sha_r1`, and submodule fetches it once.
        SubmoduleTestEnv::git(&env.sub_pusher, &["checkout", "-b", "work/claude/fitq-q-802"]);
        let sha_r1 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "kernel.py", "def k(): return 2\n", "r1");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "-u", "origin", "work/claude/fitq-q-802"]);
        SubmoduleTestEnv::git(&env.sub_checkout, &["fetch", "-q", "origin", "work/claude/fitq-q-802"]);

        // Pusher advances to `sha_r2`; submodule tracking ref remains stale at `sha_r1`.
        let sha_r2 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "fix_r2.py", "def fix_r2(): return 42\n", "r2");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "origin", "work/claude/fitq-q-802"]);
        assert_eq!(
            SubmoduleTestEnv::git(&env.sub_checkout, &["rev-parse", "refs/remotes/origin/work/claude/fitq-q-802"]),
            sha_r1
        );

        // A. New `sha_r2` auto-fetches submodule and resolves `sub_base..sha_r2`.
        let req_r2 = env.req(Some("work/claude/fitq-q-802"), Some(&sha_r2), None, "auto").unwrap();
        let rv_r2 = &req_r2.reviews[0];
        assert_eq!(rv_r2.head_sha.as_deref(), Some(sha_r2.as_str()));
        let target_r2 = resolve_git_review_target(&env.ws, rv_r2).unwrap();
        assert_eq!(fs::canonicalize(&target_r2.repo_dir).unwrap(), fs::canonicalize(&env.sub_checkout).unwrap());
        assert_eq!(target_r2.base_ref.as_deref(), Some(env.sub_base.as_str()));
        assert_eq!(target_r2.head_ref, sha_r2);
        assert!(git_diff_files(&target_r2.repo_dir, &env.sub_base, &sha_r2).contains(&"fix_r2.py".to_string()));

        // B. Pusher advances to `sha_r3`; omitted `--sha` with repo qualifier fetches & stores `sha_r3`.
        let sha_r3 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "fix_r3.py", "def fix_r3(): return 99\n", "r3");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "origin", "work/claude/fitq-q-802"]);
        let req_r3 = env
            .req(Some("tpurtell/sparkinfer-glmrt:work/claude/fitq-q-802"), None, None, "auto")
            .unwrap();
        assert_eq!(req_r3.reviews[0].head_sha.as_deref(), Some(sha_r3.as_str()));
        assert_eq!(resolve_git_review_target(&env.ws, &req_r3.reviews[0]).unwrap().head_ref, sha_r3);

        // C. Abbreviated unambiguous `--sha` matches and normalizes to full 40-hex SHA.
        let req_abbrev = env
            .req(Some("third_party/sparkinfer:work/claude/fitq-q-802"), Some(&sha_r3[..10]), None, "auto")
            .unwrap();
        assert_eq!(req_abbrev.reviews[0].head_sha.as_deref(), Some(sha_r3.as_str()));

        // D. Unknown repo qualifier fails closed under `auto`.
        let bad_repo_err = env
            .req(Some("unknown/repo:work/claude/fitq-q-802"), Some(&sha_r3), None, "auto")
            .unwrap_err();
        assert!(bad_repo_err.to_string().contains("unknown repository qualifier"), "{bad_repo_err}");

        // E. Fail closed on mismatched `--sha` at request time (`sha_r1` and `missing_sha`).
        let count_before: i64 = env.conn.query_row("SELECT COUNT(*) FROM reviews", [], |r| r.get(0)).unwrap();
        let missing_sha = "ffffffffffffffffffffffffffffffffffffffff";
        for bad_sha in [sha_r1.as_str(), missing_sha] {
            let err = env.req(Some("work/claude/fitq-q-802"), Some(bad_sha), None, "auto").unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains(&sha_r3), "error must include resolved SHA {sha_r3}: {msg}");
            assert!(msg.contains(bad_sha), "error must include expected SHA {bad_sha}: {msg}");
            assert!(msg.contains("third_party/sparkinfer"), "error must include repo path: {msg}");
        }
        let count_after: i64 = env.conn.query_row("SELECT COUNT(*) FROM reviews", [], |r| r.get(0)).unwrap();
        assert_eq!(count_before, count_after, "failed requests must insert zero review rows");

        // F. Nonexistent `head_sha` in DB row fails closed at OCR dispatch with `GitTargetShaMismatch`
        //    without launching the OCR binary.
        let now = now_iso();
        env.conn
            .execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
                 VALUES ('code', 'claude', 'codex', 'standard', 'work/claude/fitq-q-802', ?1, 4, 'pending', 'Stale unpushed SHA', 'ocr', 'queued', ?2, ?2)",
                params![missing_sha, now],
            )
            .unwrap();
        let mismatch_id = env.conn.last_insert_rowid();
        let mismatch_rv = review::get_review(&env.conn, mismatch_id).unwrap();
        let res_err = resolve_git_review_target_with_conn(&env.ws, &env.conn, &mismatch_rv).unwrap_err();
        assert!(res_err.downcast_ref::<GitTargetShaMismatchError>().is_some(), "{res_err}");
        assert!(res_err.to_string().contains(&sha_r3), "{res_err}");
        assert!(res_err.to_string().contains(missing_sha), "{res_err}");
        assert!(res_err.to_string().contains("third_party/sparkinfer"), "{res_err}");

        let exec_rv = execute_ocr_review(&env.ws, mismatch_id, None, None).unwrap();
        assert!(!env.invoked_flag.exists(), "OCR binary MUST NOT launch on SHA mismatch");
        assert_eq!(exec_rv.review_engine, "peer");
        assert_eq!(exec_rv.ocr_status.as_deref(), Some("fallback"));
        assert_eq!(
            exec_rv.ocr_error.as_deref(),
            Some(OcrOutwardCategory::GitTargetShaMismatch.fixed_message())
        );
    }

    #[test]
    fn test_local_ahead_or_diverged_refused_without_sha_and_behind_picks_remote() {
        let env = SubmoduleTestEnv::new(false, false);

        // Push `work/agy/main-feat` at C1, check out locally in ws_root, then advance remote to C2.
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/agy/main-feat"]);
        let sha_c1 = SubmoduleTestEnv::commit_file(&env.main_pusher, "feat.rs", "pub fn v() -> i32 { 1 }\n", "c1");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/agy/main-feat"]);

        SubmoduleTestEnv::git(&env.ws_root, &["fetch", "-q", "origin", "work/agy/main-feat"]);
        SubmoduleTestEnv::git(&env.ws_root, &["checkout", "-b", "work/agy/main-feat", "origin/work/agy/main-feat"]);
        SubmoduleTestEnv::git(&env.ws_root, &["checkout", "dev"]);

        let sha_c2 = SubmoduleTestEnv::commit_file(&env.main_pusher, "feat.rs", "pub fn v() -> i32 { 2 }\n", "c2");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "work/agy/main-feat"]);

        // 1. Local is behind remote (C1 < C2): omitted `--sha` picks freshly fetched C2!
        let req_behind = env.req(Some("work/agy/main-feat"), None, None, "auto").unwrap();
        assert_eq!(req_behind.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));
        let t = resolve_git_review_target(&env.ws, &req_behind.reviews[0]).unwrap();
        assert_eq!(t.base_ref.as_deref(), Some(env.main_base.as_str()));
        assert_eq!(t.head_ref, sha_c2);

        // 2. Passing stale local C1 fails closed even when local branch is at C1.
        let stale_err = env.req(Some("work/agy/main-feat"), Some(&sha_c1), None, "peer").unwrap_err();
        assert!(stale_err.to_string().contains(&sha_c2), "{stale_err}");
        assert!(stale_err.to_string().contains(&sha_c1), "{stale_err}");

        // 3. I1: Local branch AHEAD of remote (unpushed local commit C3 on top of C2) ->
        //    omitted `--sha` MUST fail closed (never silently review older remote C2)!
        SubmoduleTestEnv::git(&env.ws_root, &["checkout", "work/agy/main-feat"]);
        SubmoduleTestEnv::git(&env.ws_root, &["reset", "--hard", "-q", &sha_c2]);
        let sha_local_c3 = SubmoduleTestEnv::commit_file(&env.ws_root, "unpushed.rs", "pub fn unpushed() {}\n", "c3 unpushed");
        SubmoduleTestEnv::git(&env.ws_root, &["checkout", "dev"]);

        for engine in ["auto", "peer"] {
            let ahead_err = env.req(Some("work/agy/main-feat"), None, None, engine).unwrap_err();
            let msg = ahead_err.to_string();
            assert!(msg.contains("is ahead of"), "expected ahead I1 refusal for engine={engine}: {msg}");
            assert!(msg.contains("unpushed local commits"), "expected ahead explanation: {msg}");
            assert!(msg.contains(&sha_local_c3), "must report local SHA: {msg}");
            assert!(msg.contains(&sha_c2), "must report remote SHA: {msg}");
            assert!(msg.contains("push first or pass --sha"), "must give actionable hint: {msg}");
        }

        // Explicit `--sha <remote_c2>` still succeeds when author intentionally pins the remote tip.
        let pinned_rem = env.req(Some("work/agy/main-feat"), Some(&sha_c2), None, "auto").unwrap();
        assert_eq!(pinned_rem.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));

        // 4. I1 + R2-N3: Local branch DIVERGED from remote (remote advances/force-pushes to C2b
        //    while local has C3) -> omitted `--sha` fails closed, distinguishes diverged from ahead,
        //    mentions force-push, and suggests `--sha <remote>` first!
        let sha_c2b = SubmoduleTestEnv::commit_file(&env.main_pusher, "remote_div.rs", "pub fn r() {}\n", "c2b");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "work/agy/main-feat"]);
        let div_err = env.req(Some("work/agy/main-feat"), None, None, "auto").unwrap_err();
        let div_msg = div_err.to_string();
        assert!(div_msg.contains("not an ancestor of and has diverged"), "{div_msg}");
        assert!(div_msg.contains("force-push"), "must mention force-push possibility: {div_msg}");
        assert!(div_msg.contains(&sha_local_c3), "{div_msg}");
        assert!(div_msg.contains(&sha_c2b), "{div_msg}");
        let sha_hint_pos = div_msg
            .find(&format!("pass --sha {sha_c2b}"))
            .expect("must suggest --sha <remote>");
        let push_hint_pos = div_msg
            .find("push/reset")
            .expect("must mention push/reset");
        assert!(
            sha_hint_pos < push_hint_pos,
            "diverged error must suggest --sha <remote> before push/reset: {div_msg}"
        );

        // 5. Local-only unpushed branch (`RefNotFound` on origin) still resolves cleanly.
        SubmoduleTestEnv::git(&env.ws_root, &["checkout", "-b", "work/agy/local-only"]);
        let sha_local_only = SubmoduleTestEnv::commit_file(&env.ws_root, "local.rs", "pub fn local() {}\n", "local only");
        SubmoduleTestEnv::git(&env.ws_root, &["checkout", "dev"]);
        let req_local = env.req(Some("work/agy/local-only"), Some(&sha_local_only), None, "peer").unwrap();
        assert_eq!(req_local.reviews[0].head_sha.as_deref(), Some(sha_local_only.as_str()));
    }

    #[test]
    fn test_failed_fetch_or_stale_deleted_ref_does_not_fall_through_to_submodule() {
        let env = SubmoduleTestEnv::new(false, false);

        // Create same-named branch `work/shared-name` in BOTH main repo and submodule.
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/shared-name"]);
        let main_sha = SubmoduleTestEnv::commit_file(&env.main_pusher, "main_only.rs", "pub fn m() {}\n", "main");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/shared-name"]);
        SubmoduleTestEnv::git(&env.ws_root, &["fetch", "-q", "origin", "work/shared-name"]);

        SubmoduleTestEnv::git(&env.sub_pusher, &["checkout", "-b", "work/shared-name"]);
        let sub_sha = SubmoduleTestEnv::commit_file(&env.sub_pusher, "sub_only.py", "x = 1\n", "sub");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "-u", "origin", "work/shared-name"]);
        SubmoduleTestEnv::git(&env.sub_checkout, &["fetch", "-q", "origin", "work/shared-name"]);

        // 1. I2 (failed fetch): break main repo's remote while submodule remote stays healthy.
        //    Without `--sha`, MUST stop at main repo and NEVER fall through to submodule's `sub_sha`!
        let dead_main = env.tmp.path().join("dead-main.git");
        SubmoduleTestEnv::git(&env.ws_root, &["remote", "set-url", "origin", &dead_main.to_string_lossy()]);

        let err = env.req(Some("work/shared-name"), None, None, "auto").unwrap_err();
        assert!(err.downcast_ref::<GitTargetFetchError>().is_some(), "expected fetch error: {err}");
        assert!(err.to_string().contains("failed to fetch branch 'work/shared-name'"), "{err}");
        assert!(!err.to_string().contains(&sub_sha), "must not reference submodule commit: {err}");

        // Even under `--engine peer`, must warn about main-repo fetch failure, NEVER substitute `sub_sha`,
        // AND surface `Target not verified:` in BOTH the persisted review record and reviewer mail (R2-I2)!
        let peer_res = env
            .req_full(None, Some("work/shared-name"), None, None, "peer", true)
            .unwrap();
        assert_eq!(peer_res.reviews[0].head_sha, None, "must never silently store submodule SHA");
        assert!(
            peer_res.warnings.iter().any(|w| w.contains("failed to fetch branch 'work/shared-name'")),
            "expected fetch warning: {:?}",
            peer_res.warnings
        );
        assert!(
            peer_res.reviews[0].summary.contains("Target not verified:")
                && peer_res.reviews[0].summary.contains("failed to fetch branch 'work/shared-name'"),
            "R2-I2: review record must record unverified target: {}",
            peer_res.reviews[0].summary
        );
        let inbox1 = crate::mail::inbox(&env.conn, "codex", false, 10).unwrap();
        assert!(
            inbox1
                .iter()
                .any(|m| m.body.contains("Target not verified:")
                    && m.body.contains("failed to fetch branch 'work/shared-name'")),
            "R2-I2: reviewer mail must include Target not verified banner: {:?}",
            inbox1
        );

        // R2-I2 with unchecked/made-up `--sha` during fetch outage: mark SHA `[unverified]` in mail
        // and include `Target not verified:` in both record and mail.
        let fake_sha = "1234567890";
        let peer_fake_sha = env
            .req_full(
                None,
                Some("work/shared-name"),
                Some(fake_sha),
                None,
                "peer",
                true,
            )
            .unwrap();
        assert_eq!(peer_fake_sha.reviews[0].head_sha.as_deref(), Some(fake_sha));
        assert!(
            peer_fake_sha.reviews[0].summary.contains("Target not verified:"),
            "R2-I2: review record with unverified --sha must note unverified: {}",
            peer_fake_sha.reviews[0].summary
        );
        let inbox2 = crate::mail::inbox(&env.conn, "codex", false, 10).unwrap();
        assert!(
            inbox2
                .iter()
                .any(|m| m.body.contains("1234567890 [unverified]")
                    && m.body.contains("Target not verified:")),
            "R2-I2: reviewer mail must flag unverified --sha: {:?}",
            inbox2
        );

        // R2-N1: when main repo does NOT know a branch locally and its fetch fails, resolving via a
        // submodule branch still succeeds AND emits a clear warning naming both the failed repo and
        // the chosen `<submodule>:<branch>`.
        SubmoduleTestEnv::git(&env.sub_pusher, &["checkout", "-b", "work/n1-sub-only"]);
        let n1_sub_sha =
            SubmoduleTestEnv::commit_file(&env.sub_pusher, "n1.py", "N1 = 1\n", "n1 sub");
        SubmoduleTestEnv::git(
            &env.sub_pusher,
            &["push", "-q", "-u", "origin", "work/n1-sub-only"],
        );
        let n1_res = env.req(Some("work/n1-sub-only"), None, None, "auto").unwrap();
        assert_eq!(n1_res.reviews[0].head_sha.as_deref(), Some(n1_sub_sha.as_str()));
        assert!(
            n1_res.warnings.iter().any(|w| {
                w.contains("third_party/sparkinfer:work/n1-sub-only")
                    && w.contains("failed to fetch branch 'work/n1-sub-only'")
            }),
            "R2-N1: expected warning naming chosen submodule:branch and failed main fetch: {:?}",
            n1_res.warnings
        );

        // 2. I2 + R2-I2 (deleted remote branch with stale tracking ref in main repo):
        //    Restore main remote, delete `work/shared-name` on main remote (ws_root retains stale tracking ref).
        //    Without `--sha`, MUST remain a HARD FAILURE under BOTH `auto` AND `--engine peer` and
        //    NEVER fall through to submodule's `sub_sha`!
        SubmoduleTestEnv::git(&env.ws_root, &["remote", "set-url", "origin", &env.main_bare.to_string_lossy()]);
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "--delete", "work/shared-name"]);

        for engine in ["auto", "peer"] {
            let deleted_err = env.req(Some("work/shared-name"), None, None, engine).unwrap_err();
            let dmsg = deleted_err.to_string();
            assert!(
                dmsg.contains(&main_sha),
                "engine={engine} must cite main repo's stale tracking ref {main_sha}: {dmsg}"
            );
            assert!(dmsg.contains("not found on remote"), "engine={engine}: {dmsg}");
            assert!(
                !dmsg.contains(&sub_sha),
                "engine={engine} must not fall through to submodule commit: {dmsg}"
            );
        }
    }

    #[test]
    fn test_queued_review_survives_subsequent_push_and_deleted_remote_branch_with_matching_sha() {
        let env = SubmoduleTestEnv::new(true, true);

        // Push `c1` on submodule branch `work/claude/queue-test`.
        SubmoduleTestEnv::git(&env.sub_pusher, &["checkout", "-b", "work/claude/queue-test"]);
        let sha_c1 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "v1.py", "V = 1\n", "c1");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "-u", "origin", "work/claude/queue-test"]);

        // Request review at `c1` (omitted `--sha` -> stores full 40-hex `c1` in DB and queues OCR).
        let req = env.req(Some("work/claude/queue-test"), None, None, "auto").unwrap();
        let rv = &req.reviews[0];
        assert_eq!(rv.head_sha.as_deref(), Some(sha_c1.as_str()));
        assert_eq!(rv.review_engine, "ocr");
        assert_eq!(rv.ocr_status.as_deref(), Some("queued"));

        // While queued, author pushes `c2` to remote `work/claude/queue-test`!
        let sha_c2 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "v2.py", "V = 2\n", "c2");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "origin", "work/claude/queue-test"]);

        // I3 (a): OCR dispatch MUST resolve pinned `c1` directly and diff `sub_base..c1` cleanly!
        let target = resolve_git_review_target_with_conn(&env.ws, &env.conn, rv).unwrap();
        assert_eq!(target.base_ref.as_deref(), Some(env.sub_base.as_str()));
        assert_eq!(target.head_ref, sha_c1);

        let done_rv = execute_ocr_review(&env.ws, rv.id, None, None).unwrap();
        assert_eq!(done_rv.review_engine, "ocr", "must NOT fall back to peer on push while queued");
        assert_eq!(done_rv.ocr_status.as_deref(), Some("completed"));
        assert!(env.invoked_flag.exists());
        let argv = fs::read_to_string(&env.argv_log).unwrap();
        assert!(
            argv.contains(&format!("--from\n{}\n--to\n{}\n", env.sub_base, sha_c1)),
            "OCR must diff sub_base..c1 (not c2={sha_c2}): {argv}"
        );

        // I3 (b): Requesting `--branch work/claude/queue-test --sha c2` when remote branch is later
        // deleted while tracking ref equals `c2` -> succeeds cleanly!
        SubmoduleTestEnv::git(&env.sub_checkout, &["fetch", "-q", "origin", "work/claude/queue-test"]);
        assert_eq!(
            SubmoduleTestEnv::git(&env.sub_checkout, &["rev-parse", "refs/remotes/origin/work/claude/queue-test"]),
            sha_c2
        );
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "origin", "--delete", "work/claude/queue-test"]);

        let deleted_ok = env
            .req(Some("work/claude/queue-test"), Some(&sha_c2), None, "auto")
            .unwrap();
        assert_eq!(deleted_ok.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));

        // Mismatched `--sha` against the stale tracking ref still fails closed!
        let deleted_mismatch = env
            .req(Some("work/claude/queue-test"), Some(&sha_c1), None, "auto")
            .unwrap_err();
        assert!(deleted_mismatch.downcast_ref::<GitTargetShaMismatchError>().is_some(), "{deleted_mismatch}");
    }

    #[test]
    fn test_exact_base_range_fetches_missing_submodule_commits() {
        let env = SubmoduleTestEnv::new(false, false);

        // `sub_base` already exists in `ws_root/third_party/sparkinfer`.
        // Pusher creates `b1 -> c2 -> c3` on `work/wt/exact-sub` and pushes to bare remote
        // WITHOUT fetching in `ws_root/third_party/sparkinfer` (simulating a task worktree push).
        SubmoduleTestEnv::git(&env.sub_pusher, &["checkout", "-b", "work/wt/exact-sub"]);
        let b1 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "step1.py", "S = 1\n", "b1");
        let c2 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "step2.py", "S = 2\n", "c2");
        let _c3 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "step3.py", "S = 3\n", "c3");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "-u", "origin", "work/wt/exact-sub"]);

        // Precondition: neither `b1` nor `c2` exists locally in `ws_root/third_party/sparkinfer`!
        assert!(git_rev_parse_commit(&env.sub_checkout, &b1).is_none());
        assert!(git_rev_parse_commit(&env.sub_checkout, &c2).is_none());

        // I4 (with `--branch`): automatically fetches `work/wt/exact-sub` in submodule and resolves exact `b1..c2`
        // (even though branch tip is at `c3`!).
        let req = env
            .req(Some("work/wt/exact-sub"), Some(&c2), Some(&b1), "auto")
            .unwrap();
        let rv = &req.reviews[0];
        assert_eq!(rv.base_sha.as_deref(), Some(b1.as_str()));
        assert_eq!(rv.head_sha.as_deref(), Some(c2.as_str()));
        let target = resolve_git_review_target(&env.ws, rv).unwrap();
        assert_eq!(fs::canonicalize(&target.repo_dir).unwrap(), fs::canonicalize(&env.sub_checkout).unwrap());
        assert_eq!(target.base_ref.as_deref(), Some(b1.as_str()));
        assert_eq!(target.head_ref, c2);
        assert_eq!(git_diff_files(&target.repo_dir, &b1, &c2), vec!["step2.py"]);

        // I4 (without `--branch`, fetch-by-SHA): enable `uploadpack.allowAnySHA1InWant` on bare remote,
        // push `c4` on a new branch, and request `--base c2 --sha c4` with `branch = None`!
        SubmoduleTestEnv::git(&env.sub_bare, &["config", "uploadpack.allowAnySHA1InWant", "true"]);
        let c4 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "step4.py", "S = 4\n", "c4");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "origin", "work/wt/exact-sub"]);
        assert!(git_rev_parse_commit(&env.sub_checkout, &c4).is_none());

        let req_no_branch = env.req(None, Some(&c4), Some(&c2), "auto").unwrap();
        assert_eq!(req_no_branch.reviews[0].base_sha.as_deref(), Some(c2.as_str()));
        assert_eq!(req_no_branch.reviews[0].head_sha.as_deref(), Some(c4.as_str()));
    }

    #[test]
    fn test_shared_deadline_unrelated_dead_submodule_peer_resilience_n3_n4_n5() {
        let env = SubmoduleTestEnv::new(true, false);

        // Push a main-repo branch `work/agy/main-live` at `main_c1`.
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/agy/main-live"]);
        let main_c1 = SubmoduleTestEnv::commit_file(&env.main_pusher, "live.rs", "pub fn live() {}\n", "main c1");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/agy/main-live"]);
        SubmoduleTestEnv::git(&env.ws_root, &["fetch", "-q", "origin", "work/agy/main-live"]);

        // 1. N5: wildcard branch `--branch 'work/*'` is rejected cleanly even under `--engine peer`,
        //    and `GIT_ASKPASS` / `SSH_ASKPASS` are cleared from fetch subprocess environment!
        let wildcard_err = env.req(Some("work/*"), None, None, "peer").unwrap_err();
        assert!(wildcard_err.to_string().contains("invalid git branch name"), "{wildcard_err}");

        // Verify askpass helper is NOT invoked even if set in environment (checked via a wrapper upload-pack
        // that writes GIT_ASKPASS/SSH_ASKPASS values into a marker file!).
        let env_probe = env.tmp.path().join("probe-upload-pack.sh");
        let env_log = env.tmp.path().join("upload-pack-env.log");
        fs::write(
            &env_probe,
            format!(
                "#!/bin/sh\nprintf 'GIT_ASKPASS=%s\\nSSH_ASKPASS=%s\\n' \"$GIT_ASKPASS\" \"$SSH_ASKPASS\" > '{}'\nexec git-upload-pack \"$@\"\n",
                env_log.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&env_probe, fs::Permissions::from_mode(0o755)).unwrap();
        SubmoduleTestEnv::git(&env.ws_root, &["config", "remote.origin.uploadpack", &env_probe.to_string_lossy()]);
        let _ = preflight_review_git_head(&env.ws, Some("work/agy/main-live"), None, "auto").unwrap();
        let captured_env = fs::read_to_string(&env_log).unwrap();
        assert_eq!(captured_env, "GIT_ASKPASS=\nSSH_ASKPASS=\n", "askpass vars must be cleared: {captured_env}");
        SubmoduleTestEnv::git(&env.ws_root, &["config", "--unset", "remote.origin.uploadpack"]);

        // 2. I5 (unrelated dead submodule does NOT block main-repo or `--engine peer` requests):
        let dead_sub = env.tmp.path().join("dead-sub.git");
        SubmoduleTestEnv::git(&env.sub_checkout, &["remote", "set-url", "origin", &dead_sub.to_string_lossy()]);

        let main_ok = env.req(Some("work/agy/main-live"), None, None, "auto").unwrap();
        assert_eq!(main_ok.reviews[0].head_sha.as_deref(), Some(main_c1.as_str()));

        // Unknown branch label + already-local SHA succeeds even when BOTH main & submodule remotes are down!
        let dead_main = env.tmp.path().join("dead-main.git");
        SubmoduleTestEnv::git(&env.ws_root, &["remote", "set-url", "origin", &dead_main.to_string_lossy()]);
        let local_sha_unknown_branch = env
            .req(Some("work/renamed-or-external-label"), Some(&main_c1), None, "auto")
            .unwrap();
        assert_eq!(local_sha_unknown_branch.reviews[0].head_sha.as_deref(), Some(main_c1.as_str()));

        // Known branch + exact local SHA also succeeds during a remote outage.
        let offline_exact_sha = env
            .req(Some("work/agy/main-live"), Some(&main_c1), None, "auto")
            .unwrap();
        assert_eq!(offline_exact_sha.reviews[0].head_sha.as_deref(), Some(main_c1.as_str()));

        // Under `--engine peer`, branch outside configured repos with dead remotes warns & succeeds!
        let peer_unknown = env
            .req(Some("work/external-only-branch"), None, None, "peer")
            .unwrap();
        assert!(peer_unknown.reviews[0].head_sha.is_none());
        assert!(!peer_unknown.warnings.is_empty(), "expected network preflight warning");

        // 3. N3: unconfigured repo qualifier (`fitq:work/codex/fitq701`) fails closed on `auto`,
        //    and warns + succeeds on explicit `--engine peer`!
        let n3_auto = env.req(Some("fitq:work/codex/fitq701"), None, None, "auto").unwrap_err();
        assert!(n3_auto.downcast_ref::<UnknownRepoQualifierError>().is_some(), "{n3_auto}");
        let n3_peer = env.req_full(None, Some("fitq:work/codex/fitq701"), None, None, "peer", true).unwrap();
        assert_eq!(n3_peer.reviews[0].branch.as_deref(), Some("fitq:work/codex/fitq701"));
        assert!(
            n3_peer.warnings.iter().any(|w| w.contains("unknown repository qualifier 'fitq'")),
            "expected N3 warning: {:?}",
            n3_peer.warnings
        );
        assert!(
            n3_peer.reviews[0].summary.contains("Target not verified:")
                && n3_peer.reviews[0].summary.contains("unknown repository qualifier 'fitq'"),
            "R2-I2: unknown repo qualifier under --engine peer must mark review unverified: {}",
            n3_peer.reviews[0].summary
        );

        // 4. N4: remote fetch outage when local tracking ref is stale (`main_c1`) and request asks
        //    for an unfetched SHA (`unfetched_c2`) MUST be classified as `GitTargetFetchError` /
        //    `OcrOutwardCategory::GitTargetUnavailable`, NEVER `GitTargetShaMismatch`!
        let unfetched_c2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let n4_req_err = env
            .req(Some("work/agy/main-live"), Some(unfetched_c2), None, "auto")
            .unwrap_err();
        assert!(n4_req_err.downcast_ref::<GitTargetFetchError>().is_some(), "expected fetch error: {n4_req_err}");
        assert!(n4_req_err.downcast_ref::<GitTargetShaMismatchError>().is_none(), "must NOT be SHA mismatch: {n4_req_err}");

        let now = now_iso();
        env.conn
            .execute(
                "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, summary, review_engine, ocr_status, created_at, updated_at)
                 VALUES ('code', 'claude', 'codex', 'standard', 'work/agy/main-live', ?1, 2, 'pending', 'outage dispatch', 'ocr', 'queued', ?2, ?2)",
                params![unfetched_c2, now],
            )
            .unwrap();
        let n4_id = env.conn.last_insert_rowid();
        let n4_exec = execute_ocr_review(&env.ws, n4_id, None, None).unwrap();
        assert_eq!(n4_exec.review_engine, "peer");
        assert_eq!(n4_exec.ocr_status.as_deref(), Some("fallback"));
        assert_eq!(
            n4_exec.ocr_error.as_deref(),
            Some(OcrOutwardCategory::GitTargetUnavailable.fixed_message()),
            "fetch outage at dispatch must map to GitTargetUnavailable, NOT GitTargetShaMismatch"
        );

        // 5. I5 (ONE shared total deadline across 2 hanging remotes — NOT 2×):
        let slow_upload = env.tmp.path().join("slow-upload-pack.sh");
        fs::write(&slow_upload, "#!/bin/sh\nsleep 30\n").unwrap();
        fs::set_permissions(&slow_upload, fs::Permissions::from_mode(0o755)).unwrap();
        SubmoduleTestEnv::git(&env.ws_root, &["remote", "set-url", "origin", &env.main_bare.to_string_lossy()]);
        SubmoduleTestEnv::git(&env.ws_root, &["config", "remote.origin.uploadpack", &slow_upload.to_string_lossy()]);
        SubmoduleTestEnv::git(&env.sub_checkout, &["remote", "set-url", "origin", &env.sub_bare.to_string_lossy()]);
        SubmoduleTestEnv::git(&env.sub_checkout, &["config", "remote.origin.uploadpack", &slow_upload.to_string_lossy()]);

        let start = Instant::now();
        let timeout_err = preflight_review_git_head_with_timeout(
            &env.ws,
            Some("work/does-not-exist-locally"),
            None,
            "auto",
            Duration::from_secs(1),
        )
        .unwrap_err();
        let elapsed = start.elapsed();
        assert!(timeout_err.to_string().contains("timed out"), "{timeout_err}");
        assert!(
            timeout_err.to_string().contains("--branch <repo>:<branch>")
                && timeout_err.to_string().contains("third_party/sparkinfer:<branch>"),
            "R2-N2: timeout error must hint --branch <repo>:<branch>: {timeout_err}"
        );
        assert!(
            elapsed < Duration::from_secs(3),
            "2 hanging remotes must share ONE 1s deadline (took {:?}, not 2×)",
            elapsed
        );

        // R2-N2 on `--base` path as well: when main remote hangs and commits are missing locally,
        // timeout error must include the concrete `--branch <repo>:<branch>` qualifier hint.
        let exact_timeout = resolve_exact_git_review_target_with_deadline(
            &env.ws,
            "1111111111111111111111111111111111111111",
            "2222222222222222222222222222222222222222",
            Some("work/does-not-exist-locally"),
            Instant::now() + Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap_err();
        assert!(
            exact_timeout.to_string().contains("--branch <repo>:<branch>")
                && exact_timeout.to_string().contains("third_party/sparkinfer:<branch>"),
            "R2-N2: --base timeout must hint --branch <repo>:<branch>: {exact_timeout}"
        );
    }

    #[test]
    fn test_merge_followup_review_resolves_new_tip_and_updates_merge_head_sha() {
        let env = SubmoduleTestEnv::new(false, false);

        // Push `c1` on submodule branch `work/claude/r2-merge-fix`.
        SubmoduleTestEnv::git(&env.sub_pusher, &["checkout", "-b", "work/claude/r2-merge-fix"]);
        let sha_c1 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "m.py", "V = 1\n", "c1");
        SubmoduleTestEnv::git(
            &env.sub_pusher,
            &["push", "-q", "-u", "origin", "work/claude/r2-merge-fix"],
        );

        // Enqueue merge at `c1` (simulating `merge enqueue --reviewer codex` without `--sha`).
        let pre1 = review::preflight_merge_review(
            &env.ws,
            &env.conn,
            "claude",
            "codex",
            "standard",
            Some("work/claude/r2-merge-fix"),
            None,
            "auto",
            true,
        )
        .unwrap();
        assert_eq!(pre1.resolved_sha.as_deref(), Some(sha_c1.as_str()));
        let mg = crate::merge::enqueue_merge_with_options(
            &env.conn,
            None,
            "work/claude/r2-merge-fix",
            "dev",
            pre1.resolved_sha.as_deref(),
            "claude",
            "standard",
            None,
            false,
            "initial merge",
            None,
        )
        .unwrap();
        assert_eq!(mg.head_sha.as_deref(), Some(sha_c1.as_str()));
        let r1 = review::attach_or_request_merge_review_with_preflight(
            &env.ws,
            &env.conn,
            review::RequestReviewInput {
                kind: "code",
                author_peer: "claude",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg.id),
                item_id: None,
                branch: Some("work/claude/r2-merge-fix"),
                head_sha: pre1.resolved_sha.as_deref(),
                base_sha: None,
                artifact_path: None,
                summary: "R1 review",
                engine: "auto",
                send_mail: false,
                no_probe: true,
            },
            Some(&pre1),
        )
        .unwrap()
        .review
        .unwrap();
        assert_eq!(r1.head_sha.as_deref(), Some(sha_c1.as_str()));

        // Reviewer requests changes at c1; author pushes fix c2.
        review::submit_review(
            &env.ws,
            &env.conn,
            review::SubmitReviewInput {
                id: r1.id,
                actor: "codex",
                verdict: "changes_requested",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 1,
                nits_count: 0,
                summary: "Fix bug",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();

        let sha_c2 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "m.py", "V = 2\n", "c2 fix");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "origin", "work/claude/r2-merge-fix"]);

        // (a) R2-I1: `review request --merge M` WITHOUT `--sha` (and without `--branch`) MUST
        //     resolve freshly fetched tip `c2` (NOT fail against stale `M.head_sha = c1`),
        //     review `c2`, AND update `merges.head_sha` to `c2`!
        let r2 = env
            .req_full(Some(mg.id), None, None, None, "auto", false)
            .unwrap();
        assert_eq!(r2.reviews[0].round, 2);
        assert_eq!(r2.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));
        let target2 = resolve_git_review_target(&env.ws, &r2.reviews[0]).unwrap();
        assert_eq!(target2.head_ref, sha_c2);
        assert_eq!(
            crate::merge::get_merge(&env.conn, mg.id)
                .unwrap()
                .head_sha
                .as_deref(),
            Some(sha_c2.as_str()),
            "R2-I1: merges.head_sha must advance to c2 on follow-up review without --sha"
        );

        // (b) R2-I1: Push fix `c3` and call `review request --merge M --sha <c3_abbrev>` ->
        //     succeeds, expands to canonical 40-hex `c3`, AND updates `merges.head_sha` to `c3`!
        let sha_c3 = SubmoduleTestEnv::commit_file(&env.sub_pusher, "m.py", "V = 3\n", "c3 fix");
        SubmoduleTestEnv::git(&env.sub_pusher, &["push", "-q", "origin", "work/claude/r2-merge-fix"]);
        let r3 = env
            .req_full(Some(mg.id), None, Some(&sha_c3[..10]), None, "auto", false)
            .unwrap();
        assert_eq!(r3.reviews[0].round, 3);
        assert_eq!(r3.reviews[0].head_sha.as_deref(), Some(sha_c3.as_str()));
        assert_eq!(
            crate::merge::get_merge(&env.conn, mg.id)
                .unwrap()
                .head_sha
                .as_deref(),
            Some(sha_c3.as_str()),
            "R2-I1: merges.head_sha must advance to canonical 40-hex c3 on follow-up review with --sha"
        );

        // (c) Explicit stale `--sha c1` still fails closed on BOTH `review request --merge` and
        //     `merge enqueue --reviewer` without mutating `merges.head_sha`!
        let stale_rev_err = env
            .req_full(Some(mg.id), None, Some(&sha_c1), None, "auto", false)
            .unwrap_err();
        assert!(stale_rev_err.downcast_ref::<GitTargetShaMismatchError>().is_some(), "{stale_rev_err}");
        let stale_enq_err = review::preflight_merge_review(
            &env.ws,
            &env.conn,
            "claude",
            "codex",
            "standard",
            Some("work/claude/r2-merge-fix"),
            Some(&sha_c1),
            "auto",
            true,
        )
        .unwrap_err();
        assert!(stale_enq_err.downcast_ref::<GitTargetShaMismatchError>().is_some(), "{stale_enq_err}");
        assert_eq!(
            crate::merge::get_merge(&env.conn, mg.id)
                .unwrap()
                .head_sha
                .as_deref(),
            Some(sha_c3.as_str())
        );

        // (d) R2-N4 + R2-I2: break submodule remote -> `preflight_merge_review` fails with
        //     actionable hint (`enqueue without --reviewer` + `--engine peer`), and
        //     `review request --merge M --engine peer` (no `--sha`) does NOT inherit stale c3,
        //     does NOT clobber `merges.head_sha`, and puts `Target not verified:` in review + mail!
        let dead_sub = env.tmp.path().join("dead-sub-n4.git");
        SubmoduleTestEnv::git(
            &env.sub_checkout,
            &["remote", "set-url", "origin", &dead_sub.to_string_lossy()],
        );
        let n4_err = review::preflight_merge_review(
            &env.ws,
            &env.conn,
            "claude",
            "codex",
            "standard",
            Some("work/claude/r2-merge-fix"),
            None,
            "auto",
            true,
        )
        .unwrap_err();
        assert!(n4_err.downcast_ref::<GitTargetFetchError>().is_some(), "{n4_err}");
        let n4_msg = n4_err.to_string();
        assert!(
            n4_msg.contains("enqueue without --reviewer") && n4_msg.contains("--engine peer"),
            "R2-N4: outage error must include actionable hint: {n4_msg}"
        );

        let r4_peer = env
            .req_full(Some(mg.id), None, None, None, "peer", true)
            .unwrap();
        assert_eq!(
            r4_peer.reviews[0].head_sha, None,
            "degraded --engine peer follow-up must not silently inherit stale merges.head_sha"
        );
        assert!(
            r4_peer.reviews[0].summary.contains("Target not verified:"),
            "degraded --engine peer follow-up must record Target not verified: {}",
            r4_peer.reviews[0].summary
        );
        assert_eq!(
            crate::merge::get_merge(&env.conn, mg.id)
                .unwrap()
                .head_sha
                .as_deref(),
            Some(sha_c3.as_str()),
            "degraded --engine peer must not clobber merges.head_sha"
        );
        let inbox = crate::mail::inbox(&env.conn, "codex", false, 10).unwrap();
        assert!(
            inbox.iter().any(|m| m.body.contains("Target not verified:")),
            "degraded --engine peer mail must contain Target not verified: {:?}",
            inbox
        );
    }

    #[test]
    fn test_parallel_fetches_retry_ref_lock_races_cleanly() {
        let env = SubmoduleTestEnv::new(false, false);

        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/race/concurrent"]);
        SubmoduleTestEnv::commit_file(&env.main_pusher, "race.rs", "pub const V: i32 = 0;\n", "v0");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/race/concurrent"]);
        SubmoduleTestEnv::git(&env.ws_root, &["fetch", "-q", "origin", "work/race/concurrent"]);

        for round in 1..=5 {
            let expected_sha = SubmoduleTestEnv::commit_file(
                &env.main_pusher,
                "race.rs",
                &format!("pub const V: i32 = {round};\n"),
                &format!("v{round}"),
            );
            SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "work/race/concurrent"]);

            let barrier = std::sync::Arc::new(std::sync::Barrier::new(6));
            let mut handles = Vec::new();
            for _ in 0..6 {
                let ws_root = env.ws_root.clone();
                let exp = expected_sha.clone();
                let b = std::sync::Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    let ws = Workspace::load_from_root(ws_root).unwrap();
                    b.wait();
                    let pre = preflight_review_git_head(&ws, Some("work/race/concurrent"), None, "auto")
                        .expect("concurrent fetch must retry ref-lock race and succeed");
                    assert_eq!(pre.resolved.as_ref().map(|r| r.head_sha.as_str()), Some(exp.as_str()));
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        }
    }

    #[test]
    fn test_r3_i1_merge_status_guards_and_stale_approval_protection() {
        let env = SubmoduleTestEnv::new(false, false);

        // Push c1 on `work/claude/r3-i1`.
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/claude/r3-i1"]);
        let sha_c1 = SubmoduleTestEnv::commit_file(&env.main_pusher, "r3i1.rs", "pub const V: i32 = 1;\n", "c1");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/claude/r3-i1"]);

        // Probe rows 1 & 2: approved at c1 -> c2 pushed -> another peer requests review ->
        // merge atomically becomes `pending` at c2; `changes_requested` on c2 keeps it `pending` at c2.
        let mg_approved = crate::merge::enqueue_merge_with_options(
            &env.conn,
            None,
            "work/claude/r3-i1",
            "main",
            Some(&sha_c1),
            "claude",
            "standard",
            Some("codex"),
            false,
            "approved merge probe",
            None,
        )
        .unwrap();
        crate::merge::set_merge_status(
            &env.conn,
            mg_approved.id,
            "approved",
            "codex",
            Some("Approved c1"),
            None,
            None,
        )
        .unwrap();

        // Re-requesting review at the SAME commit c1 keeps merge `approved` at c1.
        let same_sha_req = env
            .req_full(Some(mg_approved.id), None, None, None, "auto", false)
            .unwrap();
        assert_eq!(same_sha_req.reviews[0].head_sha.as_deref(), Some(sha_c1.as_str()));
        let mg_same = crate::merge::get_merge(&env.conn, mg_approved.id).unwrap();
        assert_eq!(mg_same.status, "approved");
        assert_eq!(mg_same.head_sha.as_deref(), Some(sha_c1.as_str()));

        // Push c2; a DIFFERENT peer (`agy`) runs `review request --merge M`.
        let sha_c2 = SubmoduleTestEnv::commit_file(&env.main_pusher, "r3i1.rs", "pub const V: i32 = 2;\n", "c2");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "work/claude/r3-i1"]);
        let r_c2 = review::request_review(
            &env.ws,
            &env.conn,
            review::RequestReviewInput {
                kind: "code",
                author_peer: "agy",
                reviewer_spec: "codex",
                requested_tier: "standard",
                merge_id: Some(mg_approved.id),
                item_id: None,
                branch: None,
                head_sha: None,
                base_sha: None,
                artifact_path: None,
                summary: "review c2",
                engine: "auto",
                send_mail: false,
                no_probe: true,
            },
        )
        .unwrap();
        assert_eq!(r_c2.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));
        let mg_after_push = crate::merge::get_merge(&env.conn, mg_approved.id).unwrap();
        assert_eq!(
            mg_after_push.status, "pending",
            "R3-I1: approved merge moving to c2 must atomically reset to pending"
        );
        assert_eq!(mg_after_push.head_sha.as_deref(), Some(sha_c2.as_str()));

        // Submitting `changes_requested` on c2 keeps the merge `pending` at c2.
        review::submit_review(
            &env.ws,
            &env.conn,
            review::SubmitReviewInput {
                id: r_c2.reviews[0].id,
                actor: "codex",
                verdict: "changes_requested",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 1,
                nits_count: 0,
                summary: "fix c2",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        let mg_after_cr = crate::merge::get_merge(&env.conn, mg_approved.id).unwrap();
        assert_eq!(mg_after_cr.status, "pending");
        assert_eq!(mg_after_cr.head_sha.as_deref(), Some(sha_c2.as_str()));

        // Probe row 3: pending merge with open c1 review -> c2 pushed & c2 review requested ->
        // approving old c1 review MUST keep merge `pending` at c2 (and send no Ready-to-land mail!).
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/claude/r3-i1-race", &sha_c1]);
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/claude/r3-i1-race"]);
        let mg_race = crate::merge::enqueue_merge_with_options(
            &env.conn,
            None,
            "work/claude/r3-i1-race",
            "main",
            Some(&sha_c1),
            "claude",
            "standard",
            Some("codex"),
            false,
            "race probe",
            None,
        )
        .unwrap();
        let rev_c1 = env.req_full(Some(mg_race.id), None, None, None, "auto", false).unwrap();
        assert_eq!(rev_c1.reviews[0].head_sha.as_deref(), Some(sha_c1.as_str()));

        let sha_race_c2 =
            SubmoduleTestEnv::commit_file(&env.main_pusher, "race2.rs", "pub const R: i32 = 2;\n", "race c2");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "work/claude/r3-i1-race"]);
        let rev_c2 = env.req_full(Some(mg_race.id), None, None, None, "auto", false).unwrap();
        assert_eq!(rev_c2.reviews[0].head_sha.as_deref(), Some(sha_race_c2.as_str()));
        let mg_race_mid = crate::merge::get_merge(&env.conn, mg_race.id).unwrap();
        assert_eq!(mg_race_mid.status, "pending");
        assert_eq!(mg_race_mid.head_sha.as_deref(), Some(sha_race_c2.as_str()));

        // Now approve the OLD c1 review with send_mail=true.
        review::submit_review(
            &env.ws,
            &env.conn,
            review::SubmitReviewInput {
                id: rev_c1.reviews[0].id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "c1 looked good",
                report_path: None,
                send_mail: true,
            },
        )
        .unwrap();
        let mg_race_after_c1 = crate::merge::get_merge(&env.conn, mg_race.id).unwrap();
        assert_eq!(
            mg_race_after_c1.status, "pending",
            "R3-I1: approving stale c1 review must NOT mark merge at c2 approved"
        );
        assert_eq!(mg_race_after_c1.head_sha.as_deref(), Some(sha_race_c2.as_str()));
        let agy_inbox = crate::mail::inbox(&env.conn, "agy", false, 20).unwrap();
        assert!(
            !agy_inbox.iter().any(|m| m.subject.contains("Ready to land")),
            "stale c1 approval must not send Ready-to-land mail for c2 merge: {:?}",
            agy_inbox
        );

        // Approving the CURRENT c2 review DOES promote merge to `approved` at c2.
        review::submit_review(
            &env.ws,
            &env.conn,
            review::SubmitReviewInput {
                id: rev_c2.reviews[0].id,
                actor: "codex",
                verdict: "approved",
                actual_tier: Some("standard"),
                blockers_count: 0,
                important_count: 0,
                nits_count: 0,
                summary: "c2 approved",
                report_path: None,
                send_mail: false,
            },
        )
        .unwrap();
        let mg_race_after_c2 = crate::merge::get_merge(&env.conn, mg_race.id).unwrap();
        assert_eq!(mg_race_after_c2.status, "approved");
        assert_eq!(mg_race_after_c2.head_sha.as_deref(), Some(sha_race_c2.as_str()));

        // Probe rows 4, 5, 6: `testing`, `merged`, and `rejected` merges MUST keep `head_sha = c1`
        // untouched even when `review request --merge M` runs after `c2` is pushed!
        for target_status in ["testing", "merged", "rejected"] {
            let mg = crate::merge::enqueue_merge_with_options(
                &env.conn,
                None,
                "work/claude/r3-i1",
                "main",
                Some(&sha_c1),
                "claude",
                "standard",
                Some("codex"),
                false,
                target_status,
                None,
            )
            .unwrap();
            let before = crate::merge::set_merge_status(
                &env.conn,
                mg.id,
                target_status,
                "agy",
                Some(target_status),
                None,
                None,
            )
            .unwrap();
            assert_eq!(before.status, target_status);
            assert_eq!(before.head_sha.as_deref(), Some(sha_c1.as_str()));

            let req = env.req_full(Some(mg.id), None, None, None, "auto", false).unwrap();
            assert_eq!(req.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));

            let after = crate::merge::get_merge(&env.conn, mg.id).unwrap();
            assert_eq!(
                after.status, target_status,
                "R3-I1: {target_status} merge status must stay unchanged"
            );
            assert_eq!(
                after.head_sha.as_deref(),
                Some(sha_c1.as_str()),
                "R3-I1: {target_status} merge head_sha must stay at c1 (never overwritten with c2)"
            );
            assert_eq!(
                after.updated_at, before.updated_at,
                "R3-I1: {target_status} merge updated_at must stay untouched"
            );
        }
    }

    #[test]
    fn test_r3_n2_deleted_remote_branch_accepts_local_landed_descendant_and_fails_closed_otherwise() {
        let env = SubmoduleTestEnv::new(false, false);

        // 1. Create `work/r3-n2/landed` at c1, push, and fetch in ws_root so tracking ref is c1.
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/r3-n2/landed"]);
        let sha_c1 = SubmoduleTestEnv::commit_file(&env.main_pusher, "n2.rs", "pub const N: i32 = 1;\n", "c1");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/r3-n2/landed"]);
        SubmoduleTestEnv::git(&env.ws_root, &["fetch", "-q", "origin", "work/r3-n2/landed"]);

        // 2. Push c2 on top of c1, land c2 onto `dev`, delete `work/r3-n2/landed` on remote,
        //    and fetch `dev` in ws_root so `c2` is present locally while the stale tracking ref
        //    `refs/remotes/origin/work/r3-n2/landed` remains older at `c1`.
        let sha_c2 = SubmoduleTestEnv::commit_file(&env.main_pusher, "n2.rs", "pub const N: i32 = 2;\n", "c2 landed");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "work/r3-n2/landed"]);
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "dev"]);
        SubmoduleTestEnv::git(&env.main_pusher, &["merge", "--ff-only", "work/r3-n2/landed"]);
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "dev"]);
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "origin", "--delete", "work/r3-n2/landed"]);
        SubmoduleTestEnv::git(&env.ws_root, &["fetch", "-q", "origin", "dev"]);

        // Preconditions: stale tracking ref is older (`c1`), `c2` is present locally.
        assert_eq!(
            SubmoduleTestEnv::git(&env.ws_root, &["rev-parse", "refs/remotes/origin/work/r3-n2/landed"]),
            sha_c1
        );
        assert_eq!(git_rev_parse_commit(&env.ws_root, &sha_c2).as_deref(), Some(sha_c2.as_str()));

        // R3-N2: `--branch work/r3-n2/landed --sha <c2>` (full and abbreviated) succeeds cleanly!
        let ok_full = env.req(Some("work/r3-n2/landed"), Some(&sha_c2), None, "auto").unwrap();
        assert_eq!(ok_full.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));
        let ok_abbrev = env.req(Some("work/r3-n2/landed"), Some(&sha_c2[..10]), None, "auto").unwrap();
        assert_eq!(ok_abbrev.reviews[0].head_sha.as_deref(), Some(sha_c2.as_str()));

        // I2 preserved: without `--sha`, deleted remote branch still fails closed!
        let no_sha_err = env.req(Some("work/r3-n2/landed"), None, None, "peer").unwrap_err();
        assert!(no_sha_err.to_string().contains("not found on remote"), "{no_sha_err}");

        // Unrelated commit on a different branch (present locally, NOT descendant of `c1`)
        // still fails closed with `GitTargetShaMismatchError`!
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/r3-n2/other", &env.main_base]);
        let sha_other = SubmoduleTestEnv::commit_file(&env.main_pusher, "other.rs", "pub fn o() {}\n", "other");
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/r3-n2/other"]);
        SubmoduleTestEnv::git(&env.ws_root, &["fetch", "-q", "origin", "work/r3-n2/other"]);
        let unrelated_err = env
            .req(Some("work/r3-n2/landed"), Some(&sha_other), None, "auto")
            .unwrap_err();
        assert!(
            unrelated_err.downcast_ref::<GitTargetShaMismatchError>().is_some(),
            "unrelated commit must still fail closed: {unrelated_err}"
        );
        assert!(
            unrelated_err.to_string().contains("omit --branch"),
            "error should include hint for rebased/landed commits: {unrelated_err}"
        );

        // Live (non-deleted) remote branch at `c1` with a local descendant `c2` MUST still fail closed!
        SubmoduleTestEnv::git(&env.main_pusher, &["checkout", "-b", "work/r3-n2/live", &sha_c1]);
        SubmoduleTestEnv::git(&env.main_pusher, &["push", "-q", "-u", "origin", "work/r3-n2/live"]);
        let live_err = env
            .req(Some("work/r3-n2/live"), Some(&sha_c2), None, "auto")
            .unwrap_err();
        assert!(
            live_err.downcast_ref::<GitTargetShaMismatchError>().is_some(),
            "live remote branch at c1 must still reject descendant c2: {live_err}"
        );
    }
}
