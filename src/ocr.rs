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
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

pub const META_OCR_ENABLED: &str = "ocr_runtime_enabled";
pub const META_OCR_FALLBACK_ENABLED: &str = "ocr_fallback_runtime_enabled";
pub const META_OCR_HEARTBEAT: &str = "ocr_worker_heartbeat_at";
const WORKER_HEARTBEAT_STALE_SECS: i64 = 35;

/// Effective background-file Unicode character ceiling (500-char safety margin below `ocr`'s hard
/// 8,000-char ceiling, matching `c359292`).
pub const MAX_OCR_BACKGROUND_CHARS: usize = 7_500;

/// Minimum single-line byte length in an untouched text blob to mark `-diff` in a per-run
/// `ocr.gitattributes` file so `ocr`'s `code_search` (`git grep -I`) skips giant single-line blobs.
const OCR_LONG_LINE_THRESHOLD_BYTES: usize = 16 * 1024;
/// Prefix window checked for NUL bytes to match Git's binary-sniffing heuristic (`git grep -I`).
const OCR_BINARY_SNIFF_BYTES: usize = 4096;
/// Bounded read chunk size when streaming blobs via `git cat-file --batch` (O(1) memory).
const OCR_LONG_LINE_READ_CHUNK_BYTES: usize = 16 * 1024;
/// Upper blob size streamed through `git cat-file --batch`; larger blobs use a bounded prefix scan.
const OCR_CAT_FILE_BATCH_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Bounded prefix scanned on oversized (>16 MiB) blobs via `git cat-file blob <oid>` before terminating child.
const OCR_OVERSIZED_SCAN_PREFIX_BYTES: u64 = 256 * 1024;
/// Maximum entries retained in the process-global immutable blob OID long-line cache.
const OCR_LONG_LINE_OID_CACHE_MAX_ENTRIES: usize = 16_384;
/// Wall-clock budget for pre-spawn long-line scanning so slow Git ops never stall an OCR review.
const OCR_LONG_LINE_SCAN_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum size of any global or repository `.gitattributes` file read during rule composition.
const OCR_GITATTRIBUTES_BLOB_MAX_BYTES: u64 = 2 * 1024 * 1024;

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
    WarningOnlyNoPrimaryError,
    LocalOrInputError,
    UnknownError,
    WorkerExitedUnexpectedly,
    ToggledOff,
    QueueCleared,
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
            Self::WarningOnlyNoPrimaryError => "OCR failed: no primary error reported",
            Self::LocalOrInputError => "OCR failed: local/input error",
            Self::UnknownError => "OCR execution failed (unknown error)",
            Self::WorkerExitedUnexpectedly => "OCR worker exited unexpectedly (recovered via peer fallback)",
            Self::ToggledOff => "OpenCodeReview is toggled off",
            Self::QueueCleared => "OCR review fell back to peer",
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
            Self::WarningOnlyNoPrimaryError => "warning_only_no_primary_error",
            Self::LocalOrInputError => "local_or_input_error",
            Self::UnknownError => "unknown_error",
            Self::WorkerExitedUnexpectedly => "worker_exited_unexpectedly",
            Self::ToggledOff => "toggled_off",
            Self::QueueCleared => "queue_cleared",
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
            _ if rv.base_sha.is_some() => format!(
                "explicit `{}..{}`",
                t.base_ref.as_deref().unwrap_or("?"), t.head_ref
            ),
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
        if r.id >= rv.id || r.base_sha.is_some() {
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

/// Resolve only the specified immutable, local commit range. Never fetch, use
/// branch tips, or apply default-base/delta heuristics in this path.
pub(crate) fn resolve_exact_git_review_target(
    ws: &Workspace,
    base: &str,
    head: &str,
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
    for (repo_dir, _) in discover_candidate_repos(ws) {
        // Equality rejects a tag object whose peeled commit is different.
        if git_rev_parse_commit(&repo_dir, &base).as_deref() != Some(base.as_str())
            || git_rev_parse_commit(&repo_dir, &head).as_deref() != Some(head.as_str())
            || !git_is_ancestor(&repo_dir, &base, &head)
        {
            continue;
        }
        return Ok(GitReviewTarget {
            repo_dir,
            base_ref: Some(base),
            head_ref: head,
            single_commit: None,
            delta_from_review_id: None,
            delta_mode: None,
            extra_excludes: Vec::new(),
        });
    }
    bail!("exact review commits must exist locally in the same repository with base an ancestor of head")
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
    if let Some(base) = rv.base_sha.as_deref() {
        if rv.kind != "code" || rv.merge_id.is_some() {
            bail!("invalid explicit review scope");
        }
        let head = rv.head_sha.as_deref().ok_or_else(|| anyhow::anyhow!("explicit review head missing"))?;
        return resolve_exact_git_review_target(ws, base, head);
    }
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

static OCR_LONG_LINE_OID_CACHE: OnceLock<Mutex<HashMap<String, bool>>> = OnceLock::new();

fn long_line_oid_cache() -> &'static Mutex<HashMap<String, bool>> {
    OCR_LONG_LINE_OID_CACHE.get_or_init(Default::default)
}

fn lookup_cached_long_line_oid(oid: &str) -> Option<bool> {
    long_line_oid_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(oid)
        .copied()
}

fn insert_cached_long_line_oids<I>(entries: I)
where
    I: IntoIterator<Item = (String, bool)>,
{
    let mut guard = long_line_oid_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    for (oid, is_long) in entries {
        if guard.len() >= OCR_LONG_LINE_OID_CACHE_MAX_ENTRIES {
            guard.clear();
        }
        guard.insert(oid, is_long);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OcrScanAbortKind {
    Stopped,
    ReviewTimeout,
    ScanTimeout,
}

#[derive(Debug)]
enum OcrScanError {
    Abort(OcrScanAbortKind),
    Other(anyhow::Error),
}

impl From<anyhow::Error> for OcrScanError {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(err)
    }
}

#[derive(Clone, Copy)]
struct OcrScanContext<'a> {
    stop: Option<&'a AtomicBool>,
    scan_deadline: Instant,
    review_deadline: Instant,
}

impl<'a> OcrScanContext<'a> {
    fn check_abort(&self) -> std::result::Result<(), OcrScanAbortKind> {
        if self.stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
            return Err(OcrScanAbortKind::Stopped);
        }
        let now = Instant::now();
        if now >= self.review_deadline {
            return Err(OcrScanAbortKind::ReviewTimeout);
        }
        if now >= self.scan_deadline {
            return Err(OcrScanAbortKind::ScanTimeout);
        }
        Ok(())
    }

    fn effective_deadline(&self) -> Instant {
        self.scan_deadline.min(self.review_deadline)
    }
}

fn kill_process_group_force(pgid: i32) {
    if pgid <= 1 {
        return;
    }
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
        libc::kill(pgid, libc::SIGKILL);
    }
}

fn run_cancellable_git_stream<T, W, R>(
    git_bin: &Path,
    repo_dir: Option<&Path>,
    args: &[&str],
    ctx: &OcrScanContext<'_>,
    write_stdin: Option<W>,
    read_stdout: R,
) -> std::result::Result<(T, std::process::ExitStatus, Vec<u8>, bool), OcrScanError>
where
    W: FnOnce(std::process::ChildStdin) -> std::io::Result<()> + Send,
    R: FnOnce(std::process::ChildStdout) -> Result<(T, bool)>,
{
    if let Err(abort) = ctx.check_abort() {
        return Err(OcrScanError::Abort(abort));
    }

    let mut cmd = Command::new(git_bin);
    cmd.env("GIT_OPTIONAL_LOCKS", "0");
    if let Some(repo) = repo_dir {
        cmd.arg("-C").arg(repo);
    }
    cmd.args(args);
    if write_stdin.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

    let parent_pid = unsafe { libc::getpid() };
    // SAFETY: `setpgid`, `prctl`, `getppid`, and `_exit` are async-signal-safe between `fork` and `exec`.
    unsafe {
        cmd.pre_exec(move || {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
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

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed spawning {} {:?}", git_bin.display(), args))?;
    let pgid = child.id() as i32;
    let stdin = child.stdin.take();
    let Some(stdout) = child.stdout.take() else {
        drop(stdin);
        kill_process_group_force(pgid);
        let _ = child.wait();
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "missing stdout pipe on git command {:?}",
            args
        )));
    };
    let stderr = child.stderr.take();

    let done_pair = (Mutex::new(false), Condvar::new());
    let aborted_reason = Mutex::new(None::<OcrScanAbortKind>);

    let (read_res, writer_res, stderr_tail, wait_res) = std::thread::scope(|s| {
        let watchdog = s.spawn(|| {
            let (lock, cvar) = &done_pair;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*guard {
                if let Err(abort) = ctx.check_abort() {
                    *aborted_reason.lock().unwrap_or_else(|e| e.into_inner()) = Some(abort);
                    kill_process_group_force(pgid);
                    break;
                }
                let wait_dur = ctx
                    .effective_deadline()
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(25));
                if wait_dur.is_zero() {
                    continue;
                }
                let (next_guard, _) = cvar
                    .wait_timeout(guard, wait_dur)
                    .unwrap_or_else(|e| e.into_inner());
                guard = next_guard;
            }
        });

        let stderr_handle = stderr.map(|mut se| {
            s.spawn(move || -> Vec<u8> {
                use std::io::Read;
                let mut buf = Vec::new();
                let _ = (&mut se).take(8192).read_to_end(&mut buf);
                let _ = std::io::copy(&mut se, &mut std::io::sink());
                buf
            })
        });

        let writer_handle = match (stdin, write_stdin) {
            (Some(si), Some(writer_fn)) => Some(s.spawn(move || writer_fn(si))),
            (Some(si), None) => {
                drop(si);
                None
            }
            (None, _) => None,
        };

        let read_res = read_stdout(stdout);
        let intentional_early_stop = matches!(read_res, Ok((_, true)));
        if intentional_early_stop || read_res.is_err() {
            kill_process_group_force(pgid);
        }

        // Stop and join watchdog BEFORE waiting so the child PID/PGID cannot be reused prematurely.
        {
            let (lock, cvar) = &done_pair;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            *guard = true;
            cvar.notify_all();
        }
        let _ = watchdog.join();

        let stderr_tail = stderr_handle
            .and_then(|h| h.join().ok())
            .unwrap_or_default();
        let writer_res = writer_handle
            .map(|h| {
                h.join()
                    .map_err(|_| anyhow::anyhow!("git stdin writer thread panicked"))
            })
            .transpose();
        let wait_res = child.wait();
        (read_res, writer_res, stderr_tail, wait_res)
    });

    if let Some(abort) = *aborted_reason.lock().unwrap_or_else(|e| e.into_inner()) {
        return Err(OcrScanError::Abort(abort));
    }
    if let Err(abort) = ctx.check_abort() {
        return Err(OcrScanError::Abort(abort));
    }

    let (val, intentional_early_stop) = read_res?;
    let status = wait_res.with_context(|| format!("failed waiting on git {:?}", args))?;
    if !intentional_early_stop {
        if let Ok(Some(Err(werr))) = writer_res {
            if status.success() {
                return Err(OcrScanError::Other(
                    anyhow::Error::new(werr).context(format!("failed writing stdin to git {:?}", args)),
                ));
            }
        } else if let Err(jerr) = writer_res {
            return Err(OcrScanError::Other(jerr));
        }
    }
    Ok((val, status, stderr_tail, intentional_early_stop))
}

fn run_cancellable_git_output(
    git_bin: &Path,
    repo_dir: Option<&Path>,
    args: &[&str],
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<std::process::Output, OcrScanError> {
    let dummy_writer: Option<fn(std::process::ChildStdin) -> std::io::Result<()>> = None;
    let (stdout_bytes, status, stderr_bytes, _) = run_cancellable_git_stream(
        git_bin,
        repo_dir,
        args,
        ctx,
        dummy_writer,
        |mut stdout| {
            use std::io::Read;
            let mut buf = Vec::new();
            stdout.read_to_end(&mut buf)?;
            Ok((buf, false))
        },
    )?;
    Ok(std::process::Output {
        status,
        stdout: stdout_bytes,
        stderr: stderr_bytes,
    })
}

fn has_known_binary_extension(path: &str) -> bool {
    const BINARY_EXTS: &[&str] = &[
        "png",
        "jpg",
        "jpeg",
        "gif",
        "webp",
        "pdf",
        "gz",
        "tgz",
        "xz",
        "zst",
        "bz2",
        "7z",
        "zip",
        "tar",
        "wasm",
        "bin",
        "safetensors",
        "pt",
        "gguf",
        "onnx",
        "parquet",
        "arrow",
        "ckpt",
        "npz",
        "npy",
        "h5",
        "hdf5",
        "pb",
        "tflite",
        "db",
        "sqlite",
        "sqlite3",
        "whl",
        "jar",
        "class",
        "pyc",
        "so",
        "dylib",
        "dll",
        "exe",
        "a",
        "o",
        "cubin",
        "fatbin",
    ];
    Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| BINARY_EXTS.iter().any(|b| ext.eq_ignore_ascii_case(b)))
}

fn escape_fnmatch_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 4);
    for ch in s.chars() {
        match ch {
            '\\' | '*' | '?' | '[' | ']' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn needs_gitattributes_c_quoting(pat: &str) -> bool {
    pat.chars().any(|c| matches!(c, ' ' | '\t' | '"'))
}

fn c_quote_gitattributes_pattern(pat: &str) -> String {
    let mut quoted = String::with_capacity(pat.len() + 6);
    quoted.push('"');
    for ch in pat.chars() {
        match ch {
            '\\' => quoted.push_str("\\\\"),
            '"' => quoted.push_str("\\\""),
            '\t' => quoted.push_str("\\t"),
            _ => quoted.push(ch),
        }
    }
    quoted.push('"');
    quoted
}

fn format_gitattributes_pattern(pat: &str) -> String {
    if needs_gitattributes_c_quoting(pat) {
        c_quote_gitattributes_pattern(pat)
    } else {
        pat.to_string()
    }
}

/// Format a repo-relative path as a root-anchored `.gitattributes` `-diff` rule.
///
/// Supports spaces, tabs, and double quotes via Git C-quoted patterns layered over fnmatch
/// escaping (`\`, `*`, `?`, `[`, `]`). Rejects paths with NUL, CR, LF, other non-tab control
/// characters, empty/leading-or-trailing slashes, or `.`/`..` path segments.
fn format_gitattributes_diff_entry(path: &str) -> Option<String> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
        || path
            .chars()
            .any(|c| c == '\0' || c == '\r' || c == '\n' || (c.is_control() && c != '\t'))
    {
        return None;
    }
    let fnmatch_pat = format!("/{}", escape_fnmatch_literal(path));
    Some(format!("{} -diff", format_gitattributes_pattern(&fnmatch_pat)))
}

fn unquote_gitattributes_c_pattern(raw: &str) -> Option<(String, &str)> {
    let inner = raw.strip_prefix('"')?;
    let bytes = inner.as_bytes();
    let mut i = 0usize;
    let mut decoded: Vec<u8> = Vec::with_capacity(inner.len());
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                let pat = String::from_utf8(decoded).ok()?;
                if pat
                    .chars()
                    .any(|c| c == '\0' || c == '\r' || c == '\n' || (c.is_control() && c != '\t'))
                {
                    return None;
                }
                return Some((pat, &inner[i + 1..]));
            }
            b'\\' => {
                i += 1;
                if i >= bytes.len() {
                    return None;
                }
                match bytes[i] {
                    b'\\' => decoded.push(b'\\'),
                    b'"' => decoded.push(b'"'),
                    b't' => decoded.push(b'\t'),
                    b'0'..=b'7' => {
                        let mut val = (bytes[i] - b'0') as u16;
                        for _ in 0..2 {
                            if i + 1 < bytes.len() && matches!(bytes[i + 1], b'0'..=b'7') {
                                i += 1;
                                val = val * 8 + (bytes[i] - b'0') as u16;
                            } else {
                                break;
                            }
                        }
                        let byte = u8::try_from(val).ok()?;
                        decoded.push(byte);
                    }
                    _ => return None,
                }
                i += 1;
            }
            b => {
                decoded.push(b);
                i += 1;
            }
        }
    }
    None
}

/// Rewrite one rule line from `<dir_rel>/.gitattributes` into root-anchored rule(s) so it can live
/// inside our composed `core.attributesFile` alongside `GIT_ATTR_SOURCE=<empty_tree>`.
fn rewrite_nested_gitattributes_line(dir_rel: &str, raw_line: &str) -> Vec<String> {
    let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
    let trimmed = line.trim_start_matches([' ', '\t']);
    if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with("[attr]") {
        return Vec::new();
    }

    let (pat, attrs) = if trimmed.starts_with('"') {
        let Some((pat, rest)) = unquote_gitattributes_c_pattern(trimmed) else {
            return Vec::new();
        };
        if !rest.starts_with([' ', '\t']) {
            return Vec::new();
        }
        let attrs = rest.trim();
        if attrs.is_empty() {
            return Vec::new();
        }
        (pat, attrs)
    } else {
        if trimmed.starts_with('!') {
            return Vec::new();
        }
        let Some(ws_pos) = trimmed.find([' ', '\t']) else {
            return Vec::new();
        };
        let pat = trimmed[..ws_pos].to_string();
        let attrs = trimmed[ws_pos..].trim();
        if pat.is_empty() || attrs.is_empty() {
            return Vec::new();
        }
        (pat, attrs)
    };

    if pat
        .chars()
        .any(|c| c == '\0' || c == '\r' || c == '\n' || (c.is_control() && c != '\t'))
    {
        return Vec::new();
    }
    if pat.ends_with('/') {
        return Vec::new();
    }

    let dir_escaped = escape_fnmatch_literal(dir_rel);
    let anchored_pats = if let Some(stripped) = pat.strip_prefix('/') {
        if stripped.is_empty() {
            return Vec::new();
        }
        vec![format!("/{dir_escaped}/{stripped}")]
    } else if pat.contains('/') {
        vec![format!("/{dir_escaped}/{pat}")]
    } else {
        vec![
            format!("/{dir_escaped}/{pat}"),
            format!("/{dir_escaped}/**/{pat}"),
        ]
    };

    anchored_pats
        .into_iter()
        .map(|p| format!("{} {attrs}", format_gitattributes_pattern(&p)))
        .collect()
}

fn git_target_changed_paths(
    git_bin: &Path,
    target: &GitReviewTarget,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<HashSet<String>, OcrScanError> {
    let args: Vec<String> = if let Some(commit) = &target.single_commit {
        if commit.starts_with('-') {
            return Err(OcrScanError::Other(anyhow::anyhow!(
                "refusing flag-like single_commit ref for diff-tree"
            )));
        }
        vec![
            "diff-tree".into(),
            "--no-commit-id".into(),
            "--name-only".into(),
            "-r".into(),
            "--root".into(),
            "-m".into(),
            "-z".into(),
            commit.clone(),
        ]
    } else if let Some(base) = &target.base_ref {
        if base.starts_with('-') || target.head_ref.starts_with('-') {
            return Err(OcrScanError::Other(anyhow::anyhow!(
                "refusing flag-like base/head ref for diff"
            )));
        }
        vec![
            "diff".into(),
            "--name-only".into(),
            "-z".into(),
            format!("{base}..{}", target.head_ref),
        ]
    } else {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "git review target has neither single_commit nor base_ref"
        )));
    };
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = run_cancellable_git_output(git_bin, Some(&target.repo_dir), &arg_refs, ctx)?;
    if !out.status.success() {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "git diff for ocr.gitattributes exited {:?}: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }

    let mut changed = HashSet::new();
    for raw in out.stdout.split(|&b| b == 0) {
        if raw.is_empty() {
            continue;
        }
        if let Ok(path) = std::str::from_utf8(raw) {
            changed.insert(path.to_string());
        }
    }
    Ok(changed)
}

struct OcrLsTreeInventory {
    long_line_candidates: Vec<(String, u64, String)>,
    repo_attr_files: Vec<(String, String)>,
}

fn list_ocr_long_line_inventory(
    git_bin: &Path,
    target: &GitReviewTarget,
    changed_paths: &HashSet<String>,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<OcrLsTreeInventory, OcrScanError> {
    if target.head_ref.starts_with('-') {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "refusing flag-like head_ref for ls-tree"
        )));
    }
    let out = run_cancellable_git_output(
        git_bin,
        Some(&target.repo_dir),
        &["ls-tree", "-r", "-l", "-z", &target.head_ref],
        ctx,
    )?;
    if !out.status.success() {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "git ls-tree for ocr.gitattributes exited {:?}: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }

    let mut long_line_candidates = Vec::new();
    let mut repo_attr_files = Vec::new();
    for entry in out.stdout.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let Some(tab_pos) = entry.iter().position(|&b| b == b'\t') else {
            continue;
        };
        let Ok(meta) = std::str::from_utf8(&entry[..tab_pos]) else {
            continue;
        };
        let Ok(path) = std::str::from_utf8(&entry[tab_pos + 1..]) else {
            continue;
        };
        let mut parts = meta.split_ascii_whitespace();
        let Some(mode) = parts.next() else { continue };
        let Some(obj_type) = parts.next() else { continue };
        let Some(oid) = parts.next() else { continue };
        let Some(size_str) = parts.next() else { continue };
        if parts.next().is_some() {
            continue;
        }
        if obj_type != "blob" || mode == "120000" {
            continue;
        }
        if oid.is_empty() || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let Ok(size) = size_str.parse::<u64>() else {
            continue;
        };

        if (path == ".gitattributes" || path.ends_with("/.gitattributes"))
            && size <= OCR_GITATTRIBUTES_BLOB_MAX_BYTES
        {
            repo_attr_files.push((path.to_string(), oid.to_string()));
        }

        if size < OCR_LONG_LINE_THRESHOLD_BYTES as u64 {
            continue;
        }
        if changed_paths.contains(path) || has_known_binary_extension(path) {
            continue;
        }
        let Some(attr_entry) = format_gitattributes_diff_entry(path) else {
            continue;
        };
        long_line_candidates.push((oid.to_string(), size, attr_entry));
    }

    repo_attr_files.sort_by(|a, b| {
        a.0.matches('/')
            .count()
            .cmp(&b.0.matches('/').count())
            .then_with(|| a.0.cmp(&b.0))
    });

    Ok(OcrLsTreeInventory {
        long_line_candidates,
        repo_attr_files,
    })
}

fn advance_line_length_check(slice: &[u8], cur_line_len: &mut usize) -> bool {
    let mut rest = slice;
    while let Some(nl_pos) = rest.iter().position(|&b| b == b'\n') {
        *cur_line_len = cur_line_len.saturating_add(nl_pos);
        if *cur_line_len >= OCR_LONG_LINE_THRESHOLD_BYTES {
            return true;
        }
        *cur_line_len = 0;
        rest = &rest[nl_pos + 1..];
    }
    *cur_line_len = cur_line_len.saturating_add(rest.len());
    *cur_line_len >= OCR_LONG_LINE_THRESHOLD_BYTES
}

fn scan_cat_file_batch_long_lines(
    reader: &mut impl std::io::BufRead,
) -> Result<HashMap<String, bool>> {
    let mut scanned = HashMap::new();
    let mut header_buf = Vec::with_capacity(128);
    let mut chunk = [0u8; OCR_LONG_LINE_READ_CHUNK_BYTES];

    loop {
        header_buf.clear();
        let n = reader.read_until(b'\n', &mut header_buf)?;
        if n == 0 {
            break;
        }
        while header_buf.last().is_some_and(|&b| b == b'\n' || b == b'\r') {
            header_buf.pop();
        }
        let header = std::str::from_utf8(&header_buf)
            .context("non-UTF-8 header from git cat-file --batch")?;
        let mut parts = header.split_ascii_whitespace();
        let Some(oid) = parts.next() else {
            bail!("empty header line from git cat-file --batch");
        };
        let Some(kind_or_status) = parts.next() else {
            bail!("malformed header from git cat-file --batch: {header}");
        };
        if matches!(kind_or_status, "missing" | "ambiguous" | "excluded") {
            continue;
        }
        let Some(size_str) = parts.next() else {
            bail!("missing object size from git cat-file --batch: {header}");
        };
        if parts.next().is_some() {
            bail!("unexpected trailing fields from git cat-file --batch: {header}");
        }
        let obj_size = size_str
            .parse::<u64>()
            .with_context(|| format!("invalid object size in git cat-file --batch: {header}"))?;

        let mut remaining = obj_size;
        let mut bytes_seen: u64 = 0;
        let mut cur_line_len: usize = 0;
        let mut is_binary = false;
        let mut has_long_line = false;

        while remaining > 0 {
            let to_read = remaining.min(chunk.len() as u64) as usize;
            reader.read_exact(&mut chunk[..to_read])?;
            remaining -= to_read as u64;
            let slice = &chunk[..to_read];

            if kind_or_status == "blob" && !is_binary && !has_long_line {
                if bytes_seen < OCR_BINARY_SNIFF_BYTES as u64 {
                    let sniff_len = (OCR_BINARY_SNIFF_BYTES as u64 - bytes_seen)
                        .min(slice.len() as u64) as usize;
                    if slice[..sniff_len].contains(&0) {
                        is_binary = true;
                    }
                }
                if !is_binary {
                    has_long_line = advance_line_length_check(slice, &mut cur_line_len);
                }
            }
            bytes_seen = bytes_seen.saturating_add(slice.len() as u64);
        }

        let mut trailer = [0u8; 1];
        reader.read_exact(&mut trailer)?;
        if trailer[0] != b'\n' {
            bail!(
                "unexpected git cat-file --batch object trailer byte 0x{:02x}",
                trailer[0]
            );
        }

        if kind_or_status == "blob" {
            scanned.insert(oid.to_string(), !is_binary && has_long_line);
        }
    }

    Ok(scanned)
}

fn detect_batch_long_line_blobs(
    git_bin: &Path,
    repo_dir: &Path,
    unique_oids: Vec<String>,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<HashMap<String, bool>, OcrScanError> {
    if unique_oids.is_empty() {
        return Ok(HashMap::new());
    }

    let writer = move |stdin: std::process::ChildStdin| -> std::io::Result<()> {
        use std::io::Write;
        let mut w = std::io::BufWriter::new(stdin);
        for oid in &unique_oids {
            w.write_all(oid.as_bytes())?;
            w.write_all(b"\n")?;
        }
        w.flush()?;
        Ok(())
    };

    let (scanned, status, stderr_tail, _) = run_cancellable_git_stream(
        git_bin,
        Some(repo_dir),
        &["cat-file", "--batch"],
        ctx,
        Some(writer),
        |stdout| {
            let mut reader = std::io::BufReader::new(stdout);
            let res = scan_cat_file_batch_long_lines(&mut reader)?;
            Ok((res, false))
        },
    )?;

    if !status.success() {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "git cat-file --batch exited {:?}: {}",
            status.code(),
            String::from_utf8_lossy(&stderr_tail).trim()
        )));
    }
    Ok(scanned)
}

/// Inspect at most `OCR_OVERSIZED_SCAN_PREFIX_BYTES` of an oversized (>16 MiB) blob via
/// `git cat-file blob <oid>`, dropping stdout and killing the child as soon as binary NUL,
/// a >=16 KiB line, or the prefix cap is reached so multi-GB blobs are never read in full.
fn scan_oversized_blob_prefix(
    git_bin: &Path,
    repo_dir: &Path,
    oid: &str,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<bool, OcrScanError> {
    if oid.starts_with('-') {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "refusing flag-like oid for cat-file blob"
        )));
    }
    let dummy_writer: Option<fn(std::process::ChildStdin) -> std::io::Result<()>> = None;
    let (is_long, status, stderr_tail, intentional_early_stop) = run_cancellable_git_stream(
        git_bin,
        Some(repo_dir),
        &["cat-file", "blob", oid],
        ctx,
        dummy_writer,
        |mut stdout| {
            use std::io::Read;
            let mut chunk = [0u8; OCR_LONG_LINE_READ_CHUNK_BYTES];
            let mut bytes_seen: u64 = 0;
            let mut cur_line_len: usize = 0;

            while bytes_seen < OCR_OVERSIZED_SCAN_PREFIX_BYTES {
                let cap = (OCR_OVERSIZED_SCAN_PREFIX_BYTES - bytes_seen)
                    .min(chunk.len() as u64) as usize;
                let n = stdout.read(&mut chunk[..cap])?;
                if n == 0 {
                    return Ok((false, false));
                }
                let slice = &chunk[..n];
                if bytes_seen < OCR_BINARY_SNIFF_BYTES as u64 {
                    let sniff_len = (OCR_BINARY_SNIFF_BYTES as u64 - bytes_seen)
                        .min(slice.len() as u64) as usize;
                    if slice[..sniff_len].contains(&0) {
                        drop(stdout);
                        return Ok((false, true));
                    }
                }
                if advance_line_length_check(slice, &mut cur_line_len) {
                    drop(stdout);
                    return Ok((true, true));
                }
                bytes_seen = bytes_seen.saturating_add(n as u64);
            }
            drop(stdout);
            Ok((false, true))
        },
    )?;

    if !intentional_early_stop && !status.success() {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "git cat-file blob {oid} exited {:?}: {}",
            status.code(),
            String::from_utf8_lossy(&stderr_tail).trim()
        )));
    }
    Ok(is_long)
}

#[derive(Debug, Default, Clone, Copy)]
struct OcrLongLineScanStats {
    cache_hits: usize,
    batch_scanned: usize,
    oversized_scanned: usize,
}

fn resolve_long_line_oids(
    git_bin: &Path,
    repo_dir: &Path,
    candidates: &[(String, u64, String)],
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<(HashSet<String>, OcrLongLineScanStats), OcrScanError> {
    let mut stats = OcrLongLineScanStats::default();
    let mut long_line_oids = HashSet::new();
    let mut seen_oids = HashSet::with_capacity(candidates.len());
    let mut batch_oids = Vec::new();
    let mut oversized_oids = Vec::new();

    for (oid, size, _) in candidates {
        if !seen_oids.insert(oid.as_str()) {
            continue;
        }
        if let Some(cached) = lookup_cached_long_line_oid(oid) {
            stats.cache_hits += 1;
            if cached {
                long_line_oids.insert(oid.clone());
            }
        } else if *size <= OCR_CAT_FILE_BATCH_MAX_BYTES {
            batch_oids.push(oid.clone());
        } else {
            oversized_oids.push(oid.clone());
        }
    }

    if !batch_oids.is_empty() {
        let scanned = detect_batch_long_line_blobs(git_bin, repo_dir, batch_oids, ctx)?;
        stats.batch_scanned = scanned.len();
        for (oid, &is_long) in &scanned {
            if is_long {
                long_line_oids.insert(oid.clone());
            }
        }
        insert_cached_long_line_oids(scanned);
    }

    for oid in oversized_oids {
        let is_long = scan_oversized_blob_prefix(git_bin, repo_dir, &oid, ctx)?;
        stats.oversized_scanned += 1;
        if is_long {
            long_line_oids.insert(oid.clone());
        }
        insert_cached_long_line_oids([(oid, is_long)]);
    }

    Ok((long_line_oids, stats))
}

fn read_bounded_attr_lines_from_path(path: &Path) -> Vec<String> {
    use std::io::Read;
    let Ok(meta) = fs::metadata(path) else {
        return Vec::new();
    };
    if !meta.file_type().is_file() {
        return Vec::new();
    }
    let Ok(file) = fs::File::open(path) else {
        return Vec::new();
    };
    let mut buf = Vec::new();
    if file
        .take(OCR_GITATTRIBUTES_BLOB_MAX_BYTES)
        .read_to_end(&mut buf)
        .is_err()
    {
        return Vec::new();
    }
    String::from_utf8_lossy(&buf)
        .lines()
        .map(|l| l.strip_suffix('\r').unwrap_or(l).to_string())
        .collect()
}

fn read_existing_global_attributes_lines(
    git_bin: &Path,
    repo_dir: &Path,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<Vec<String>, OcrScanError> {
    let out = run_cancellable_git_output(
        git_bin,
        Some(repo_dir),
        &["config", "--path", "--get", "core.attributesFile"],
        ctx,
    )?;

    let global_path: Option<PathBuf> = if out.status.success() {
        let raw = String::from_utf8_lossy(&out.stdout);
        let trimmed = raw.trim_end_matches(['\r', '\n']);
        (!trimmed.is_empty()).then(|| PathBuf::from(trimmed))
    } else if out.status.code() == Some(1) {
        std::env::var_os("XDG_CONFIG_HOME")
            .filter(|v| !v.is_empty())
            .map(|xdg| PathBuf::from(xdg).join("git/attributes"))
            .or_else(|| {
                std::env::var_os("HOME")
                    .filter(|v| !v.is_empty())
                    .map(|home| PathBuf::from(home).join(".config/git/attributes"))
            })
    } else {
        None
    };

    Ok(global_path
        .map(|p| read_bounded_attr_lines_from_path(&p))
        .unwrap_or_default())
}

fn read_repo_gitattributes_blobs(
    git_bin: &Path,
    repo_dir: &Path,
    repo_attr_files: &[(String, String)],
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<HashMap<String, Vec<u8>>, OcrScanError> {
    if repo_attr_files.is_empty() {
        return Ok(HashMap::new());
    }
    let mut seen = HashSet::with_capacity(repo_attr_files.len());
    let mut unique_oids = Vec::with_capacity(repo_attr_files.len());
    for (_, oid) in repo_attr_files {
        if seen.insert(oid.clone()) {
            unique_oids.push(oid.clone());
        }
    }

    let writer = move |stdin: std::process::ChildStdin| -> std::io::Result<()> {
        use std::io::Write;
        let mut w = std::io::BufWriter::new(stdin);
        for oid in &unique_oids {
            w.write_all(oid.as_bytes())?;
            w.write_all(b"\n")?;
        }
        w.flush()?;
        Ok(())
    };

    let (blobs, status, stderr_tail, _) = run_cancellable_git_stream(
        git_bin,
        Some(repo_dir),
        &["cat-file", "--batch"],
        ctx,
        Some(writer),
        |stdout| {
            use std::io::{BufRead, Read};
            let mut reader = std::io::BufReader::new(stdout);
            let mut map = HashMap::new();
            let mut header_buf = Vec::with_capacity(128);
            loop {
                header_buf.clear();
                if reader.read_until(b'\n', &mut header_buf)? == 0 {
                    break;
                }
                while header_buf.last().is_some_and(|&b| b == b'\n' || b == b'\r') {
                    header_buf.pop();
                }
                let header = std::str::from_utf8(&header_buf)
                    .context("non-UTF-8 header from git cat-file --batch (.gitattributes)")?;
                let mut parts = header.split_ascii_whitespace();
                let Some(oid) = parts.next() else {
                    bail!("empty header from git cat-file --batch (.gitattributes)");
                };
                let Some(kind_or_status) = parts.next() else {
                    bail!("malformed header from git cat-file --batch: {header}");
                };
                if matches!(kind_or_status, "missing" | "ambiguous" | "excluded") {
                    continue;
                }
                let Some(size_str) = parts.next() else {
                    bail!("missing size in git cat-file --batch: {header}");
                };
                let obj_size = size_str.parse::<u64>()?;
                if obj_size > OCR_GITATTRIBUTES_BLOB_MAX_BYTES {
                    let mut to_skip = obj_size + 1;
                    let mut sink_buf = [0u8; 8192];
                    while to_skip > 0 {
                        let n = to_skip.min(sink_buf.len() as u64) as usize;
                        reader.read_exact(&mut sink_buf[..n])?;
                        to_skip -= n as u64;
                    }
                    continue;
                }
                let mut payload = vec![0u8; obj_size as usize];
                reader.read_exact(&mut payload)?;
                let mut trailer = [0u8; 1];
                reader.read_exact(&mut trailer)?;
                if trailer[0] != b'\n' {
                    bail!("unexpected trailer byte in git cat-file --batch (.gitattributes)");
                }
                if kind_or_status == "blob" {
                    map.insert(oid.to_string(), payload);
                }
            }
            Ok((map, false))
        },
    )?;

    if !status.success() {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "git cat-file --batch (.gitattributes) exited {:?}: {}",
            status.code(),
            String::from_utf8_lossy(&stderr_tail).trim()
        )));
    }
    Ok(blobs)
}

fn git_empty_tree_oid(
    git_bin: &Path,
    repo_dir: &Path,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<String, OcrScanError> {
    let out = run_cancellable_git_output(
        git_bin,
        Some(repo_dir),
        &["hash-object", "-t", "tree", "/dev/null"],
        ctx,
    )?;
    if !out.status.success() {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "git hash-object -t tree /dev/null exited {:?}: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    let oid = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if oid.is_empty() || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(OcrScanError::Other(anyhow::anyhow!(
            "unexpected empty tree OID from git hash-object: {oid:?}"
        )));
    }
    Ok(oid)
}

struct OcrLongLineAttrPlan {
    empty_tree_oid: String,
    composed_lines: Vec<String>,
    flagged_count: usize,
    stats: OcrLongLineScanStats,
}

/// Collect a composed `ocr.gitattributes` rule set + empty-tree `GIT_ATTR_SOURCE` OID when at
/// least one untouched `>= 16 KiB`-line non-binary blob exists at `git_target.head_ref`.
///
/// Precedence inside `ocr.gitattributes` (with `GIT_ATTR_SOURCE=<empty_tree>` suppressing repo
/// `.gitattributes` while keeping `.git/info/attributes` as local top override):
/// 1. Existing global `core.attributesFile` (or `$XDG_CONFIG_HOME/git/attributes` / `~/.config/git/attributes`).
/// 2. Repository `.gitattributes` rules from `head_ref`, ordered shallowest to deepest.
/// 3. Exact untouched long-line `-diff` entries last, winning over conflicting `diff` rules.
fn collect_ocr_long_line_attr_plan_with_git(
    git_bin: &Path,
    git_target: &GitReviewTarget,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<Option<OcrLongLineAttrPlan>, OcrScanError> {
    let changed_paths = git_target_changed_paths(git_bin, git_target, ctx)?;
    let inventory = list_ocr_long_line_inventory(git_bin, git_target, &changed_paths, ctx)?;
    if inventory.long_line_candidates.is_empty() {
        return Ok(None);
    }

    let (long_line_oids, stats) = resolve_long_line_oids(
        git_bin,
        &git_target.repo_dir,
        &inventory.long_line_candidates,
        ctx,
    )?;
    let mut long_line_entries: Vec<String> = inventory
        .long_line_candidates
        .into_iter()
        .filter_map(|(oid, _, attr_entry)| long_line_oids.contains(&oid).then_some(attr_entry))
        .collect();
    long_line_entries.sort();
    long_line_entries.dedup();
    if long_line_entries.is_empty() {
        return Ok(None);
    }

    let empty_tree_oid = git_empty_tree_oid(git_bin, &git_target.repo_dir, ctx)?;
    let global_lines =
        read_existing_global_attributes_lines(git_bin, &git_target.repo_dir, ctx)?;
    let attr_blobs = read_repo_gitattributes_blobs(
        git_bin,
        &git_target.repo_dir,
        &inventory.repo_attr_files,
        ctx,
    )?;

    let mut composed_lines =
        Vec::with_capacity(global_lines.len() + long_line_entries.len() + 32);
    composed_lines.extend(global_lines);

    for (path, oid) in &inventory.repo_attr_files {
        let Some(bytes) = attr_blobs.get(oid) else {
            continue;
        };
        let text = String::from_utf8_lossy(bytes);
        if path == ".gitattributes" {
            for line in text.lines() {
                composed_lines.push(line.strip_suffix('\r').unwrap_or(line).to_string());
            }
        } else if let Some(dir_rel) = path.strip_suffix("/.gitattributes") {
            for line in text.lines() {
                composed_lines.extend(rewrite_nested_gitattributes_line(dir_rel, line));
            }
        }
    }

    let flagged_count = long_line_entries.len();
    composed_lines.extend(long_line_entries);

    Ok(Some(OcrLongLineAttrPlan {
        empty_tree_oid,
        composed_lines,
        flagged_count,
        stats,
    }))
}

fn collect_ocr_long_line_attr_plan(
    git_target: &GitReviewTarget,
    ctx: &OcrScanContext<'_>,
) -> std::result::Result<Option<OcrLongLineAttrPlan>, OcrScanError> {
    collect_ocr_long_line_attr_plan_with_git(Path::new("git"), git_target, ctx)
}

fn write_gitattributes_entries_file(
    run_dir: &Path,
    entries: &[String],
) -> Result<Option<PathBuf>> {
    if entries.is_empty() {
        return Ok(None);
    }
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let attr_path = run_dir.join("ocr.gitattributes");
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&attr_path)
        .with_context(|| format!("failed creating {}", attr_path.display()))?;
    let write_res = (|| -> std::io::Result<()> {
        let mut w = std::io::BufWriter::new(&mut file);
        for entry in entries {
            w.write_all(entry.as_bytes())?;
            w.write_all(b"\n")?;
        }
        w.flush()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        drop(file);
        let _ = fs::remove_file(&attr_path);
        return Err(err.into());
    }
    let _ = fs::set_permissions(&attr_path, fs::Permissions::from_mode(0o600));
    Ok(Some(attr_path))
}

#[cfg(test)]
fn write_ocr_long_line_gitattributes_with_attr_source(
    run_dir: &Path,
    git_target: &GitReviewTarget,
) -> Option<(PathBuf, String)> {
    let now = Instant::now();
    let ctx = OcrScanContext {
        stop: None,
        scan_deadline: now + OCR_LONG_LINE_SCAN_TIMEOUT,
        review_deadline: now + OCR_LONG_LINE_SCAN_TIMEOUT,
    };
    let plan = collect_ocr_long_line_attr_plan(git_target, &ctx).ok()??;
    let attr_path = write_gitattributes_entries_file(run_dir, &plan.composed_lines)
        .ok()
        .flatten()?;
    Some((attr_path, plan.empty_tree_oid))
}

#[cfg(test)]
fn write_ocr_long_line_gitattributes(
    run_dir: &Path,
    git_target: &GitReviewTarget,
) -> Option<PathBuf> {
    write_ocr_long_line_gitattributes_with_attr_source(run_dir, git_target).map(|(p, _)| p)
}

fn append_git_config_env(cmd: &mut Command, key: &str, value: &std::ffi::OsStr) {
    append_git_config_env_with(cmd, key, value, |name| std::env::var_os(name));
}

fn append_git_config_env_with<F>(
    cmd: &mut Command,
    key: &str,
    value: &std::ffi::OsStr,
    env_lookup: F,
) where
    F: Fn(&str) -> Option<std::ffi::OsString>,
{
    let mut count_override: Option<Option<&std::ffi::OsStr>> = None;
    for (k, v) in cmd.get_envs() {
        if k == "GIT_CONFIG_COUNT" {
            count_override = Some(v);
        }
    }
    let existing_count = match count_override {
        Some(Some(v)) => Some(v.to_os_string()),
        Some(None) => None,
        None => env_lookup("GIT_CONFIG_COUNT"),
    }
    .and_then(|v| v.into_string().ok())
    .and_then(|s| s.trim().parse::<usize>().ok())
    .filter(|&n| n.checked_add(1).is_some())
    .unwrap_or(0);

    let next_count = existing_count + 1;
    cmd.env("GIT_CONFIG_COUNT", next_count.to_string())
        .env(format!("GIT_CONFIG_KEY_{existing_count}"), key)
        .env(format!("GIT_CONFIG_VALUE_{existing_count}"), value);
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
            .route_for_peer(&rv.reviewer_peer, &vendor, &rv.requested_tier)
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
        Err(_e) => {
            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                OcrOutwardCategory::GitTargetUnavailable,
                OcrDiagSaveState::NotAttempted,
                version,
            );
        }
    };

    let bg_text = build_background_context(ws, &conn, &rv, Some(&git_target));
    let diff_file_count = git_diff_file_count(&git_target);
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

    // Compute review deadline BEFORE pre-spawn git scanning so `stop` and timeout budgets bound
    // every git helper subprocess cleanly.
    let first_effort = attempts
        .first()
        .and_then(|a| a.route.ocr_effort.as_deref())
        .unwrap_or(&ws.config.ocr.default_effort);
    let first_effort_mult = match first_effort {
        "low" => 1u64,
        "high" => 3u64,
        _ => 2u64,
    };
    let overall_wall_budget = wall_timeout_override.unwrap_or_else(|| {
        Duration::from_secs(ws.config.ocr.timeout_mins.max(1) * first_effort_mult * 60 + 120)
    });
    let review_deadline = Instant::now() + overall_wall_budget;
    let scan_deadline = review_deadline.min(Instant::now() + OCR_LONG_LINE_SCAN_TIMEOUT);
    let scan_ctx = OcrScanContext {
        stop,
        scan_deadline,
        review_deadline,
    };

    let long_line_attr_plan = match collect_ocr_long_line_attr_plan(&git_target, &scan_ctx) {
        Ok(plan) => {
            if let Some(ref p) = plan {
                append_swarm_log(
                    ws,
                    "INFO",
                    "ocr",
                    &format!(
                        "OCR review #{review_id}: guarding git grep against {} untouched >={}B-line blob(s) (cache_hits={}, batch={}, oversized={})",
                        p.flagged_count,
                        OCR_LONG_LINE_THRESHOLD_BYTES,
                        p.stats.cache_hits,
                        p.stats.batch_scanned,
                        p.stats.oversized_scanned
                    ),
                );
            }
            plan
        }
        Err(OcrScanError::Abort(OcrScanAbortKind::Stopped)) => {
            let conn = db::open_workspace_db(ws)?;
            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::LocalOrInput,
                OcrOutwardCategory::InterruptedByShutdown,
                OcrDiagSaveState::NotAttempted,
                version,
            );
        }
        Err(OcrScanError::Abort(OcrScanAbortKind::ReviewTimeout)) => {
            let conn = db::open_workspace_db(ws)?;
            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &vendor,
                OcrFailureKind::RateLimited,
                OcrOutwardCategory::WallClockTimeout,
                OcrDiagSaveState::NotAttempted,
                version,
            );
        }
        Err(OcrScanError::Abort(OcrScanAbortKind::ScanTimeout)) => {
            append_swarm_log(
                ws,
                "WARN",
                "ocr",
                &format!(
                    "OCR review #{review_id}: long-line gitattributes scan timed out after {}s (failing open)",
                    OCR_LONG_LINE_SCAN_TIMEOUT.as_secs()
                ),
            );
            None
        }
        Err(OcrScanError::Other(err)) => {
            append_swarm_log(
                ws,
                "WARN",
                "ocr",
                &format!(
                    "OCR review #{review_id}: long-line gitattributes scan skipped (failing open): {err}"
                ),
            );
            None
        }
    };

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
                return fallback_review_to_peer_with_category(
                    ws,
                    &conn,
                    review_id,
                    &attempt.cooldown_key,
                    OcrFailureKind::LocalOrInput,
                    OcrOutwardCategory::LocalOrInputError,
                    OcrDiagSaveState::NotAttempted,
                    version,
                );
            }
        };
        let long_line_attr_path = match long_line_attr_plan.as_ref() {
            Some(plan) => match write_gitattributes_entries_file(&run_dir, &plan.composed_lines) {
                Ok(path) => path.map(|p| (p, plan.empty_tree_oid.as_str())),
                Err(err) => {
                    append_swarm_log(
                        ws,
                        "WARN",
                        "ocr",
                        &format!(
                            "OCR review #{review_id}: failed writing ocr.gitattributes (failing open): {err}"
                        ),
                    );
                    None
                }
            },
            None => None,
        };
        drop(conn); // Release DB connection before long-running subprocess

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
        if let Some((ref attr_path, empty_tree_oid)) = long_line_attr_path {
            cmd.env("GIT_ATTR_SOURCE", empty_tree_oid);
            append_git_config_env(&mut cmd, "core.attributesFile", attr_path.as_os_str());
        }

        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file));

        if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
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
        if attempt_idx == 0 && wall_timeout_override.is_some() && Instant::now() >= review_deadline
        {
            let _ = fs::remove_dir_all(&run_dir);
            let conn = db::open_workspace_db(ws)?;
            return fallback_review_to_peer_with_category(
                ws,
                &conn,
                review_id,
                &attempt.cooldown_key,
                OcrFailureKind::RateLimited,
                OcrOutwardCategory::WallClockTimeout,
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
        let hard_deadline = if attempt_idx == 0 && wall_timeout_override.is_some() {
            review_deadline
        } else {
            Instant::now() + wall_budget
        };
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
            api_key_env: Some(env.into()), api_key_file: Some(file).filter(|f| !f.is_empty()),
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
        fs::write(root.join("child.rs"), "fn child() { let _ = 1; }").unwrap();
        git(&["add", "child.rs"]);
        git(&["commit", "-m", "new tip"]);
        let tip = git(&["rev-parse", "HEAD"]);
        fs::write(root.join("later.rs"), "fn later() {}").unwrap();
        git(&["add", "later.rs"]);
        git(&["commit", "-m", "branch advances"]);
        let advanced = git(&["rev-parse", "HEAD"]);

        let ws = Workspace::load_from_root(root).unwrap();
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

        // A previous implicit review would normally trigger delta narrowing.
        let prior = request("code", None, None, Some(&head)).unwrap().reviews.remove(0);
        conn.execute("UPDATE reviews SET status='approved' WHERE id=?1", params![prior.id]).unwrap();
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

    fn run_test_git(repo: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .args(args)
            .current_dir(repo)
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
    }

    #[test]
    fn test_ocr_long_line_gitattributes_filters_untouched_long_lines_preserves_diff_and_show() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let run_dir = tmp.path().join("run");
        fs::create_dir_all(repo.join("src")).unwrap();
        fs::create_dir_all(repo.join("data")).unwrap();
        fs::create_dir_all(&run_dir).unwrap();
        run_test_git(&repo, &["init", "-b", "main"]);

        // Normal multi-line code & JSON (each line well below 16 KiB)
        fs::write(repo.join("src/lib.rs"), "pub fn vision_helper() -> usize { 1 }\nconst TAG: &str = \"needle_token\";\n").unwrap();
        fs::write(repo.join("config.json"), "{\n  \"tag\": \"needle_token\"\n}\n").unwrap();
        let mut multiline_big = String::new();
        for i in 0..400 {
            multiline_big.push_str(&format!("{{\"idx\":{i},\"pad\":\"{}\"}}\n", "x".repeat(60)));
        }
        multiline_big.push_str("{\"tag\":\"needle_token\"}\n");
        fs::write(repo.join("data/multiline_big.json"), &multiline_big).unwrap();

        // Threshold boundary checks:
        // 1) All lines <= 16383 bytes -> NOT marked -diff
        let under_line = "u".repeat(OCR_LONG_LINE_THRESHOLD_BYTES - 1);
        fs::write(
            repo.join("data/under_limit.json"),
            format!("{under_line}\n{under_line}\nneedle_token\n"),
        )
        .unwrap();
        // 2) Short line 1 + exact 16384-byte line 2 crossing chunk boundary -> marked -diff
        let exact_line = "e".repeat(OCR_LONG_LINE_THRESHOLD_BYTES);
        fs::write(
            repo.join("data/exact_limit_second_line.json"),
            format!("hdr\n{exact_line}needle_token\n"),
        )
        .unwrap();

        // Untouched 24 KiB single-line JSON + duplicate blob OID + tricky metachar + whitespace/tab/quote filenames
        let big_payload = format!("{{\"blob\":\"{}\",\"tag\":\"needle_token\"}}\n", "a".repeat(24 * 1024));
        fs::write(repo.join("data/big.json"), &big_payload).unwrap();
        fs::write(repo.join("data/big_copy.json"), &big_payload).unwrap();
        let weird_payload = format!("{{\"weird\":\"{}\",\"tag\":\"needle_token\"}}\n", "w".repeat(24 * 1024));
        fs::write(repo.join("data/#weird[1]?.json"), &weird_payload).unwrap();
        let space_payload = format!("{{\"space\":\"{}\",\"tag\":\"needle_token\"}}\n", "s".repeat(24 * 1024));
        fs::write(repo.join("data/large report.json"), &space_payload).unwrap();
        let tab_payload = format!("{{\"tab\":\"{}\",\"tag\":\"needle_token\"}}\n", "t".repeat(24 * 1024));
        fs::write(repo.join("data/tab\tfile.json"), &tab_payload).unwrap();
        let quote_payload = format!("{{\"quote\":\"{}\",\"tag\":\"needle_token\"}}\n", "q".repeat(24 * 1024));
        fs::write(repo.join("data/quote\"file.json"), &quote_payload).unwrap();

        // Modified 24 KiB single-line JSON (changed in base..head -> MUST stay searchable & text-diffable)
        let changed_v1 = format!("{{\"changed\":\"{}\",\"v\":1,\"tag\":\"needle_token\"}}\n", "c".repeat(24 * 1024));
        fs::write(repo.join("data/changed_big.json"), &changed_v1).unwrap();

        // Binary blob containing NUL within first 4 KiB + known binary extensions >= 16 KiB
        let mut bin_bytes = vec![b'b'; 24 * 1024];
        bin_bytes[128] = 0;
        let tail = b"needle_token";
        bin_bytes[24 * 1024 - tail.len()..].copy_from_slice(tail);
        fs::write(repo.join("data/bin.dat"), &bin_bytes).unwrap();
        fs::write(repo.join("data/image.png"), format!("{}needle_token", "p".repeat(24 * 1024))).unwrap();
        fs::write(repo.join("data/weights.gguf"), format!("{}needle_token", "g".repeat(24 * 1024))).unwrap();
        fs::write(repo.join("data/model.onnx"), format!("{}needle_token", "o".repeat(24 * 1024))).unwrap();

        run_test_git(&repo, &["add", "."]);
        run_test_git(&repo, &["commit", "-m", "base"]);
        let base_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        let changed_v2 = format!("{{\"changed\":\"{}\",\"v\":2,\"tag\":\"needle_token\"}}\n", "c".repeat(24 * 1024));
        fs::write(repo.join("data/changed_big.json"), &changed_v2).unwrap();
        run_test_git(&repo, &["add", "data/changed_big.json"]);
        run_test_git(&repo, &["commit", "-m", "modify changed_big.json"]);
        let head_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        let target = GitReviewTarget {
            repo_dir: repo.clone(),
            base_ref: Some(base_sha.clone()),
            head_ref: head_sha.clone(),
            single_commit: None,
            ..Default::default()
        };

        let (attr_path, empty_tree_oid) =
            write_ocr_long_line_gitattributes_with_attr_source(&run_dir, &target)
                .expect("expected ocr.gitattributes to be generated");
        let mode = fs::metadata(&attr_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "ocr.gitattributes must have 0600 permissions");

        let attr_txt = fs::read_to_string(&attr_path).unwrap();
        let attr_lines: Vec<&str> = attr_txt.lines().collect();
        assert!(attr_lines.contains(&"/data/big.json -diff"), "got: {attr_txt}");
        assert!(attr_lines.contains(&"/data/big_copy.json -diff"), "got: {attr_txt}");
        assert!(attr_lines.contains(&"/data/exact_limit_second_line.json -diff"), "got: {attr_txt}");
        assert!(attr_lines.contains(&r"/data/#weird\[1\]\?.json -diff"), "got: {attr_txt}");
        assert!(attr_lines.contains(&r#""/data/large report.json" -diff"#), "got: {attr_txt}");
        assert!(attr_lines.contains(&r#""/data/tab\tfile.json" -diff"#), "got: {attr_txt}");
        assert!(attr_lines.contains(&r#""/data/quote\"file.json" -diff"#), "got: {attr_txt}");

        for forbidden in [
            "src/lib.rs",
            "config.json",
            "multiline_big.json",
            "under_limit.json",
            "changed_big.json",
            "bin.dat",
            "image.png",
            "weights.gguf",
            "model.onnx",
        ] {
            assert!(
                !attr_txt.contains(forbidden),
                "unexpected entry {forbidden} in ocr.gitattributes:\n{attr_txt}"
            );
        }

        // Real `git grep -I -l needle_token <head>` skips long-line untouched blobs while keeping normal + changed files
        let mut grep_cmd = Command::new("git");
        grep_cmd
            .env_remove("GIT_CONFIG_COUNT")
            .env("GIT_ATTR_SOURCE", &empty_tree_oid)
            .args(["-C", &repo.to_string_lossy(), "grep", "-I", "-l", "needle_token", &head_sha]);
        append_git_config_env(&mut grep_cmd, "core.attributesFile", attr_path.as_os_str());
        let grep_out = grep_cmd.output().unwrap();
        assert!(grep_out.status.success());
        let grep_stdout = String::from_utf8_lossy(&grep_out.stdout);
        let matched: Vec<&str> = grep_stdout
            .lines()
            .filter_map(|line| line.split_once(':').map(|(_, p)| p))
            .collect();
        assert!(matched.contains(&"src/lib.rs"), "matched={matched:?}");
        assert!(matched.contains(&"config.json"), "matched={matched:?}");
        assert!(matched.contains(&"data/multiline_big.json"), "matched={matched:?}");
        assert!(matched.contains(&"data/under_limit.json"), "matched={matched:?}");
        assert!(matched.contains(&"data/changed_big.json"), "matched={matched:?}");
        for skipped in [
            "data/big.json",
            "data/big_copy.json",
            "data/exact_limit_second_line.json",
            "data/#weird[1]?.json",
            "data/large report.json",
            "data/tab\tfile.json",
            "data/quote\"file.json",
            "data/bin.dat",
        ] {
            assert!(!matched.contains(&skipped), "{skipped} should be skipped, matched={matched:?}");
        }

        // Real `git show` still reads full untouched blob verbatim
        let mut show_cmd = Command::new("git");
        show_cmd
            .env_remove("GIT_CONFIG_COUNT")
            .env("GIT_ATTR_SOURCE", &empty_tree_oid)
            .args(["-C", &repo.to_string_lossy(), "show", &format!("{head_sha}:data/big.json")]);
        append_git_config_env(&mut show_cmd, "core.attributesFile", attr_path.as_os_str());
        let show_out = show_cmd.output().unwrap();
        assert!(show_out.status.success());
        assert_eq!(String::from_utf8_lossy(&show_out.stdout), big_payload);

        // Real `git diff` on changed_big.json still renders a text diff (NOT Binary files differ)
        let mut diff_cmd = Command::new("git");
        diff_cmd
            .env_remove("GIT_CONFIG_COUNT")
            .env("GIT_ATTR_SOURCE", &empty_tree_oid)
            .args([
                "-C",
                &repo.to_string_lossy(),
                "diff",
                &format!("{base_sha}..{head_sha}"),
                "--",
                "data/changed_big.json",
            ]);
        append_git_config_env(&mut diff_cmd, "core.attributesFile", attr_path.as_os_str());
        let diff_out = diff_cmd.output().unwrap();
        assert!(diff_out.status.success());
        let diff_txt = String::from_utf8_lossy(&diff_out.stdout);
        assert!(diff_txt.contains("-{\"changed\""));
        assert!(diff_txt.contains("+{\"changed\""));
        assert!(!diff_txt.contains("Binary files"));
    }

    #[test]
    fn test_append_git_config_env_unset_invalid_and_existing_count() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        run_test_git(repo, &["init", "-b", "main"]);
        let attr_path = repo.join("ocr.gitattributes");
        fs::write(&attr_path, "/big.txt -diff\n").unwrap();

        // 1. Unset GIT_CONFIG_COUNT -> index 0, count 1
        let mut cmd_unset = Command::new("git");
        cmd_unset
            .env_remove("GIT_CONFIG_COUNT")
            .args(["-C", &repo.to_string_lossy(), "check-attr", "diff", "--", "big.txt"]);
        append_git_config_env(&mut cmd_unset, "core.attributesFile", attr_path.as_os_str());
        let envs_unset: HashMap<String, String> = cmd_unset
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_string_lossy().into_owned(), v?.to_string_lossy().into_owned())))
            .collect();
        assert_eq!(envs_unset.get("GIT_CONFIG_COUNT").map(String::as_str), Some("1"));
        assert_eq!(envs_unset.get("GIT_CONFIG_KEY_0").map(String::as_str), Some("core.attributesFile"));
        assert_eq!(
            envs_unset.get("GIT_CONFIG_VALUE_0").map(String::as_str),
            Some(attr_path.to_string_lossy().as_ref())
        );
        let out_unset = cmd_unset.output().unwrap();
        assert!(out_unset.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out_unset.stdout).trim(),
            "big.txt: diff: unset"
        );

        // 2. Pre-existing GIT_CONFIG_COUNT=2 -> index 2, count 3, preserving existing entries
        let mut cmd_existing = Command::new("git");
        cmd_existing
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "user.name")
            .env("GIT_CONFIG_VALUE_0", "Preserved User")
            .env("GIT_CONFIG_KEY_1", "core.quotePath")
            .env("GIT_CONFIG_VALUE_1", "false")
            .args(["-C", &repo.to_string_lossy(), "config", "--get-all", "user.name"]);
        append_git_config_env(&mut cmd_existing, "core.attributesFile", attr_path.as_os_str());
        let envs_existing: HashMap<String, String> = cmd_existing
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_string_lossy().into_owned(), v?.to_string_lossy().into_owned())))
            .collect();
        assert_eq!(envs_existing.get("GIT_CONFIG_COUNT").map(String::as_str), Some("3"));
        assert_eq!(envs_existing.get("GIT_CONFIG_KEY_0").map(String::as_str), Some("user.name"));
        assert_eq!(envs_existing.get("GIT_CONFIG_KEY_1").map(String::as_str), Some("core.quotePath"));
        assert_eq!(
            envs_existing.get("GIT_CONFIG_KEY_2").map(String::as_str),
            Some("core.attributesFile")
        );
        assert_eq!(
            envs_existing.get("GIT_CONFIG_VALUE_2").map(String::as_str),
            Some(attr_path.to_string_lossy().as_ref())
        );
        let out_user = cmd_existing.output().unwrap();
        assert!(out_user.status.success());
        assert_eq!(String::from_utf8_lossy(&out_user.stdout).trim(), "Preserved User");

        let mut cmd_get_attr_cfg = Command::new("git");
        cmd_get_attr_cfg
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "user.name")
            .env("GIT_CONFIG_VALUE_0", "Preserved User")
            .env("GIT_CONFIG_KEY_1", "core.quotePath")
            .env("GIT_CONFIG_VALUE_1", "false")
            .args([
                "-C",
                &repo.to_string_lossy(),
                "config",
                "--get-all",
                "core.attributesFile",
            ]);
        append_git_config_env(
            &mut cmd_get_attr_cfg,
            "core.attributesFile",
            attr_path.as_os_str(),
        );
        let out_get_attr_cfg = cmd_get_attr_cfg.output().unwrap();
        assert!(out_get_attr_cfg.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out_get_attr_cfg.stdout).trim(),
            attr_path.to_string_lossy().as_ref()
        );

        let mut cmd_attr = Command::new("git");
        cmd_attr
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "user.name")
            .env("GIT_CONFIG_VALUE_0", "Preserved User")
            .env("GIT_CONFIG_KEY_1", "core.quotePath")
            .env("GIT_CONFIG_VALUE_1", "false")
            .args(["-C", &repo.to_string_lossy(), "check-attr", "diff", "--", "big.txt"]);
        append_git_config_env(&mut cmd_attr, "core.attributesFile", attr_path.as_os_str());
        let out_attr = cmd_attr.output().unwrap();
        assert!(out_attr.status.success());
        assert_eq!(
            String::from_utf8_lossy(&out_attr.stdout).trim(),
            "big.txt: diff: unset"
        );

        // 3. Simulated inherited env closure & invalid/negative GIT_CONFIG_COUNT fallback to index 0
        let mut cmd_inherited = Command::new("git");
        append_git_config_env_with(
            &mut cmd_inherited,
            "core.attributesFile",
            attr_path.as_os_str(),
            |name| (name == "GIT_CONFIG_COUNT").then(|| "2".into()),
        );
        let envs_inh: HashMap<String, String> = cmd_inherited
            .get_envs()
            .filter_map(|(k, v)| Some((k.to_string_lossy().into_owned(), v?.to_string_lossy().into_owned())))
            .collect();
        assert_eq!(envs_inh.get("GIT_CONFIG_COUNT").map(String::as_str), Some("3"));
        assert_eq!(envs_inh.get("GIT_CONFIG_KEY_2").map(String::as_str), Some("core.attributesFile"));

        for bad in ["-1", "not-a-number", ""] {
            let mut cmd_bad = Command::new("git");
            cmd_bad.env("GIT_CONFIG_COUNT", bad);
            append_git_config_env(&mut cmd_bad, "core.attributesFile", attr_path.as_os_str());
            let envs_bad: HashMap<String, String> = cmd_bad
                .get_envs()
                .filter_map(|(k, v)| Some((k.to_string_lossy().into_owned(), v?.to_string_lossy().into_owned())))
                .collect();
            assert_eq!(envs_bad.get("GIT_CONFIG_COUNT").map(String::as_str), Some("1"), "bad={bad}");
            assert_eq!(envs_bad.get("GIT_CONFIG_KEY_0").map(String::as_str), Some("core.attributesFile"), "bad={bad}");
        }
    }

    #[test]
    fn test_format_gitattributes_diff_entry_escaping_and_check_attr() {
        // Rejected hazardous or unrepresentable paths
        for bad in [
            "",
            "/abs.json",
            "dir/",
            "dir//file.json",
            "./file.json",
            "dir/../file.json",
            "dir/with\nnewline.json",
            "dir/with\rcarriage.json",
            "dir/with\0nul.json",
            "dir/with\x0bvt.json",
            "\n",
            "\r",
            "\0",
        ] {
            assert_eq!(
                format_gitattributes_diff_entry(bad),
                None,
                "expected None for hazardous path {bad:?}"
            );
        }

        // Exact escaping, root anchoring, and C-quoted whitespace/tab/quote support
        let cases = [
            ("data/big.json", "/data/big.json -diff"),
            ("data/#weird[1]?.json", r"/data/#weird\[1\]\?.json -diff"),
            ("#leading.json", "/#leading.json -diff"),
            ("!bang.json", "/!bang.json -diff"),
            (r"dir/a*b?c[0]d\e.json", r"/dir/a\*b\?c\[0\]d\\e.json -diff"),
            (r"\", r"/\\ -diff"),
            (r"trailing\", r"/trailing\\ -diff"),
            ("data/large report.json", r#""/data/large report.json" -diff"#),
            ("data/tab\tfile.json", r#""/data/tab\tfile.json" -diff"#),
            (r#"data/a"b.json"#, r#""/data/a\"b.json" -diff"#),
            (
                "data/large report\t\"q\"*?[1]\\x.json",
                r#""/data/large report\t\"q\"\\*\\?\\[1\\]\\\\x.json" -diff"#,
            ),
            (" ", r#""/ " -diff"#),
            ("\t", r#""/\t" -diff"#),
        ];
        for (input, expected) in cases {
            assert_eq!(
                format_gitattributes_diff_entry(input).as_deref(),
                Some(expected),
                "escaping mismatch for {input:?}"
            );
        }

        // Verify with real `git check-attr diff` that each pattern matches ONLY its exact file
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path();
        run_test_git(repo, &["init", "-b", "main"]);
        let attr_path = repo.join("escape.gitattributes");
        let attr_body: String = cases
            .iter()
            .map(|(p, _)| format!("{}\n", format_gitattributes_diff_entry(p).unwrap()))
            .collect();
        fs::write(&attr_path, attr_body).unwrap();

        let exact_targets: Vec<&str> = cases.iter().map(|(p, _)| *p).collect();
        let near_misses = [
            "data/#weirdX1Y.json",
            "dir/aXbYc0d\\e.json",
            "x",
            "trailingX",
            "sub/#leading.json",
            "sub/!bang.json",
            "data/large report\t\"q\"XY1\\x.json",
            "data/tabXfile.json",
        ];

        let mut cmd = Command::new("git");
        cmd.env_remove("GIT_CONFIG_COUNT")
            .args(["-C", &repo.to_string_lossy(), "check-attr", "-z", "diff", "--"])
            .args(&exact_targets)
            .args(near_misses);
        append_git_config_env(&mut cmd, "core.attributesFile", attr_path.as_os_str());
        let out = cmd.output().unwrap();
        assert!(out.status.success());

        // `git check-attr -z` emits 3 NUL-terminated fields per path: path \0 attr \0 value \0
        let fields: Vec<String> = out
            .stdout
            .split(|&b| b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| String::from_utf8_lossy(s).into_owned())
            .collect();
        assert_eq!(fields.len(), (exact_targets.len() + near_misses.len()) * 3);
        let mut attr_map = HashMap::new();
        for chunk in fields.as_chunks::<3>().0 {
            attr_map.insert(chunk[0].clone(), chunk[2].clone());
        }
        for p in exact_targets {
            assert_eq!(
                attr_map.get(p).map(String::as_str),
                Some("unset"),
                "exact target {p:?} must have diff=unset, map={attr_map:?}"
            );
        }
        for p in near_misses {
            assert_eq!(
                attr_map.get(p).map(String::as_str),
                Some("unspecified"),
                "near-miss {p:?} must NOT match (diff=unspecified), map={attr_map:?}"
            );
        }
    }

    #[test]
    fn test_ocr_long_line_gitattributes_single_commit_fail_open_and_cleanup() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let run_dir = tmp.path().join("run");
        fs::create_dir_all(repo.join("data")).unwrap();
        fs::create_dir_all(&run_dir).unwrap();
        run_test_git(&repo, &["init", "-b", "main"]);

        let untouched_payload = format!("{{\"untouched\":\"{}\",\"tag\":\"needle_token\"}}\n", "u".repeat(24 * 1024));
        let edited_v1 = format!("{{\"edited\":\"{}\",\"v\":1,\"tag\":\"needle_token\"}}\n", "e".repeat(24 * 1024));
        fs::write(repo.join("data/untouched_big.json"), &untouched_payload).unwrap();
        fs::write(repo.join("data/edited_big.json"), &edited_v1).unwrap();
        run_test_git(&repo, &["add", "."]);
        run_test_git(&repo, &["commit", "-m", "parent"]);

        let edited_v2 = format!("{{\"edited\":\"{}\",\"v\":2,\"tag\":\"needle_token\"}}\n", "e".repeat(24 * 1024));
        let added_payload = format!("{{\"added\":\"{}\",\"tag\":\"needle_token\"}}\n", "a".repeat(24 * 1024));
        fs::write(repo.join("data/edited_big.json"), &edited_v2).unwrap();
        fs::write(repo.join("data/added_big.json"), &added_payload).unwrap();
        run_test_git(&repo, &["add", "data/edited_big.json", "data/added_big.json"]);
        run_test_git(&repo, &["commit", "-m", "single commit"]);
        let commit_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        let single_target = GitReviewTarget {
            repo_dir: repo.clone(),
            base_ref: None,
            head_ref: commit_sha.clone(),
            single_commit: Some(commit_sha.clone()),
            ..Default::default()
        };
        let attr_path = write_ocr_long_line_gitattributes(&run_dir, &single_target)
            .expect("single_commit target should generate ocr.gitattributes for untouched blob");
        let attr_txt = fs::read_to_string(&attr_path).unwrap();
        assert_eq!(attr_txt.trim(), "/data/untouched_big.json -diff");

        let mut grep_cmd = Command::new("git");
        grep_cmd
            .env_remove("GIT_CONFIG_COUNT")
            .args(["-C", &repo.to_string_lossy(), "grep", "-I", "-l", "needle_token", &commit_sha]);
        append_git_config_env(&mut grep_cmd, "core.attributesFile", attr_path.as_os_str());
        let grep_out = grep_cmd.output().unwrap();
        assert!(grep_out.status.success());
        let grep_stdout = String::from_utf8_lossy(&grep_out.stdout);
        let matched: Vec<&str> = grep_stdout
            .lines()
            .filter_map(|line| line.split_once(':').map(|(_, p)| p))
            .collect();
        assert_eq!(matched, vec!["data/added_big.json", "data/edited_big.json"]);

        // Fail-open on invalid target refs / missing repo
        let bad_run_dir = tmp.path().join("bad-run");
        fs::create_dir_all(&bad_run_dir).unwrap();
        let bad_target = GitReviewTarget {
            repo_dir: repo.clone(),
            base_ref: Some("0000000000000000000000000000000000000000".into()),
            head_ref: commit_sha.clone(),
            single_commit: None,
            ..Default::default()
        };
        assert_eq!(write_ocr_long_line_gitattributes(&bad_run_dir, &bad_target), None);
        assert!(!bad_run_dir.join("ocr.gitattributes").exists());

        // End-to-end `execute_ocr_review`: verify `ocr` sees GIT_CONFIG_COUNT / core.attributesFile,
        // `git grep -I` skips untouched 24 KiB blob, and `run_dir` + `ocr.gitattributes` are cleaned up.
        let fake_script = r#"#!/bin/sh
set -eu
OUT=""
REPO=""
TO=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --output) OUT="$2"; shift 2 ;;
    --repo) REPO="$2"; shift 2 ;;
    --to) TO="$2"; shift 2 ;;
    *) shift ;;
  esac
done
[ -n "${GIT_CONFIG_COUNT:-}" ] || { echo "missing GIT_CONFIG_COUNT" >&2; exit 2; }
[ -n "${GIT_ATTR_SOURCE:-}" ] || { echo "missing GIT_ATTR_SOURCE" >&2; exit 2; }
ATTR_CFG=$(git -C "$REPO" config --get core.attributesFile || true)
case "$ATTR_CFG" in
  */ocr-runs/*/ocr.gitattributes) [ -f "$ATTR_CFG" ] || { echo "missing attr file $ATTR_CFG" >&2; exit 2; } ;;
  *) echo "unexpected core.attributesFile=$ATTR_CFG" >&2; exit 2 ;;
esac
GREP_HITS=$(git -C "$REPO" grep -I -l needle_token "$TO")
case "$GREP_HITS" in
  *data/big.json*) echo "LEAKED_BIG_JSON" >&2; exit 3 ;;
esac
case "$GREP_HITS" in
  *src/lib.rs*) ;;
  *) echo "MISSING_LIB_RS" >&2; exit 4 ;;
esac
printf '%s' '{"status":"complete","summary":{"files_reviewed":1,"comments":0},"manifest":{"terminal_state":"complete","coverage":{"failed":[]}},"comments":[]}' > "$OUT"
"#;
        let (_ws_tmp, ws, _) = make_fake_ocr_git_workspace(fake_script, "");
        let ws_root = &ws.repo_root;
        run_test_git(ws_root, &["checkout", "dev"]);
        fs::create_dir_all(ws_root.join("src")).unwrap();
        fs::create_dir_all(ws_root.join("data")).unwrap();
        fs::write(ws_root.join("src/lib.rs"), "pub fn check() -> &'static str { \"needle_token\" }\n").unwrap();
        fs::write(
            ws_root.join("data/big.json"),
            format!("{{\"big\":\"{}\",\"tag\":\"needle_token\"}}\n", "z".repeat(24 * 1024)),
        )
        .unwrap();
        run_test_git(ws_root, &["add", "src/lib.rs", "data/big.json"]);
        run_test_git(ws_root, &["commit", "-m", "add big untouched json"]);
        let base_sha = run_test_git(ws_root, &["rev-parse", "HEAD"]);
        run_test_git(ws_root, &["checkout", "-b", "work/agy/e2e-longline"]);
        fs::write(ws_root.join("src/lib.rs"), "pub fn check() -> &'static str { \"needle_token_v2\" }\n").unwrap();
        run_test_git(ws_root, &["add", "src/lib.rs"]);
        run_test_git(ws_root, &["commit", "-m", "edit src/lib.rs"]);
        let head_sha = run_test_git(ws_root, &["rev-parse", "HEAD"]);

        let conn = db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, base_sha, round, status, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/e2e-longline', ?1, ?2, 1, 'pending', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            params![head_sha, base_sha],
        )
        .unwrap();
        let review_id = conn.last_insert_rowid();
        drop(conn);

        let rv = execute_ocr_review(&ws, review_id, None, None).unwrap();
        assert_eq!(rv.ocr_status.as_deref(), Some("completed"));
        assert_eq!(rv.status, "approved");

        let swarm_log = fs::read_to_string(&ws.swarm_log_path).unwrap_or_default();
        assert!(
            swarm_log.contains("guarding git grep against 1 untouched >=16384B-line blob(s)"),
            "expected long-line guard log entry, got:\n{swarm_log}"
        );

        let ocr_runs_dir = ws.state_dir.join("caches/ocr-runs");
        let leftovers: Vec<_> = fs::read_dir(&ocr_runs_dir)
            .map(|rd| rd.flatten().collect())
            .unwrap_or_default();
        assert!(
            leftovers.is_empty(),
            "run_dir and ocr.gitattributes must be cleaned up after OCR completes: {leftovers:?}"
        );
    }

    #[test]
    fn test_ocr_long_line_oid_cache_and_oversized_prefix_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        fs::create_dir_all(repo.join("data")).unwrap();
        run_test_git(&repo, &["init", "-b", "main"]);

        // Normal <=16 MiB candidates (distinct unique content so other tests cannot pre-seed OIDs)
        let unique_tag = format!("cache_oversized_{}", std::process::id());
        let small_big = format!("{{\"k\":\"{unique_tag}_{}\"}}\n", "a".repeat(24 * 1024));
        fs::write(repo.join("data/small_big.json"), &small_big).unwrap();
        let mut small_multi = format!("{{\"tag\":\"{unique_tag}\"}}\n");
        for _ in 0..400 {
            small_multi.push_str(&format!("{{\"line\":\"{}\"}}\n", "m".repeat(80)));
        }
        fs::write(repo.join("data/small_multi.json"), &small_multi).unwrap();

        // Oversized (>16 MiB) candidates:
        // 1) 17 MiB single-line text -> prefix hits >=16 KiB line and terminates child early -> flagged true
        let mut over_single = format!("{{\"oversized\":\"{unique_tag}_").into_bytes();
        over_single.resize(17 * 1024 * 1024, b'x');
        over_single.extend_from_slice(b"\"}\n");
        fs::write(repo.join("data/oversized_single.json"), &over_single).unwrap();

        // 2) 17 MiB multi-line short-line text -> prefix has no >=16 KiB line -> false
        let line_100 = format!("{{\"u\":\"{unique_tag}\",\"p\":\"{}\"}}\n", "y".repeat(64));
        let mut over_multi = Vec::with_capacity(17 * 1024 * 1024 + 256);
        while over_multi.len() < 17 * 1024 * 1024 {
            over_multi.extend_from_slice(line_100.as_bytes());
        }
        fs::write(repo.join("data/oversized_multi.json"), &over_multi).unwrap();

        // 3) 17 MiB binary with NUL in first 4 KiB -> stops at first chunk -> false
        let mut over_bin = vec![b'z'; 17 * 1024 * 1024];
        over_bin[0..unique_tag.len()].copy_from_slice(unique_tag.as_bytes());
        over_bin[256] = 0;
        fs::write(repo.join("data/oversized_bin.dat"), &over_bin).unwrap();

        run_test_git(&repo, &["add", "."]);
        run_test_git(&repo, &["commit", "-m", "base"]);
        let base_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);
        fs::write(repo.join("README.md"), "change\n").unwrap();
        run_test_git(&repo, &["add", "README.md"]);
        run_test_git(&repo, &["commit", "-m", "change readme"]);
        let head_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        let target = GitReviewTarget {
            repo_dir: repo.clone(),
            base_ref: Some(base_sha),
            head_ref: head_sha,
            single_commit: None,
            ..Default::default()
        };
        let now = Instant::now();
        let ctx = OcrScanContext {
            stop: None,
            scan_deadline: now + Duration::from_secs(15),
            review_deadline: now + Duration::from_secs(15),
        };

        let plan1 = collect_ocr_long_line_attr_plan(&target, &ctx)
            .expect("scan 1 succeeded")
            .expect("expected flagged entries");
        assert_eq!(plan1.stats.batch_scanned, 2, "stats={:?}", plan1.stats);
        assert_eq!(plan1.stats.oversized_scanned, 3, "stats={:?}", plan1.stats);
        assert!(plan1.composed_lines.contains(&"/data/small_big.json -diff".to_string()));
        assert!(plan1.composed_lines.contains(&"/data/oversized_single.json -diff".to_string()));
        assert!(!plan1.composed_lines.iter().any(|l| {
            l.contains("small_multi") || l.contains("oversized_multi") || l.contains("oversized_bin")
        }));

        // Second scan hits OID cache for all 5 blobs with zero cat-file scans
        let plan2 = collect_ocr_long_line_attr_plan(&target, &ctx)
            .expect("scan 2 succeeded")
            .expect("expected cached flagged entries");
        assert_eq!(plan2.stats.batch_scanned, 0, "stats2={:?}", plan2.stats);
        assert_eq!(plan2.stats.oversized_scanned, 0, "stats2={:?}", plan2.stats);
        assert_eq!(plan2.stats.cache_hits, 5, "stats2={:?}", plan2.stats);
        assert_eq!(plan2.composed_lines, plan1.composed_lines);
    }

    #[test]
    fn test_ocr_long_line_merge_commit_single_commit_excludes_merged_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let run_dir = tmp.path().join("run");
        fs::create_dir_all(repo.join("data")).unwrap();
        fs::create_dir_all(&run_dir).unwrap();
        run_test_git(&repo, &["init", "-b", "main"]);

        let untouched = format!("{{\"untouched\":\"{}\",\"tag\":\"needle_token\"}}\n", "u".repeat(24 * 1024));
        fs::write(repo.join("data/untouched_big.json"), &untouched).unwrap();
        fs::write(repo.join("data/base.txt"), "base\n").unwrap();
        run_test_git(&repo, &["add", "."]);
        run_test_git(&repo, &["commit", "-m", "base"]);

        run_test_git(&repo, &["checkout", "-b", "feat"]);
        let merged_big = format!("{{\"merged\":\"{}\",\"tag\":\"needle_token\"}}\n", "m".repeat(24 * 1024));
        fs::write(repo.join("data/merge_changed_big.json"), &merged_big).unwrap();
        run_test_git(&repo, &["add", "data/merge_changed_big.json"]);
        run_test_git(&repo, &["commit", "-m", "feat adds long-line json"]);

        run_test_git(&repo, &["checkout", "main"]);
        fs::write(repo.join("data/main_note.txt"), "main progress\n").unwrap();
        run_test_git(&repo, &["add", "data/main_note.txt"]);
        run_test_git(&repo, &["commit", "-m", "main progress"]);
        run_test_git(&repo, &["merge", "--no-ff", "feat", "-m", "merge feat into main"]);
        let merge_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        let single_merge_target = GitReviewTarget {
            repo_dir: repo.clone(),
            base_ref: None,
            head_ref: merge_sha.clone(),
            single_commit: Some(merge_sha.clone()),
            ..Default::default()
        };
        let (attr_path, empty_tree_oid) =
            write_ocr_long_line_gitattributes_with_attr_source(&run_dir, &single_merge_target)
                .expect("expected ocr.gitattributes for untouched_big.json");
        let attr_txt = fs::read_to_string(&attr_path).unwrap();
        assert!(attr_txt.lines().any(|l| l == "/data/untouched_big.json -diff"), "attr_txt={attr_txt}");
        assert!(
            !attr_txt.contains("merge_changed_big.json"),
            "merge commit change must NOT be marked -diff:\n{attr_txt}"
        );

        let mut grep_cmd = Command::new("git");
        grep_cmd
            .env_remove("GIT_CONFIG_COUNT")
            .env("GIT_ATTR_SOURCE", &empty_tree_oid)
            .args(["-C", &repo.to_string_lossy(), "grep", "-I", "-l", "needle_token", &merge_sha]);
        append_git_config_env(&mut grep_cmd, "core.attributesFile", attr_path.as_os_str());
        let grep_out = grep_cmd.output().unwrap();
        assert!(grep_out.status.success());
        let matched: Vec<String> = String::from_utf8_lossy(&grep_out.stdout)
            .lines()
            .filter_map(|line| line.split_once(':').map(|(_, p)| p.to_string()))
            .collect();
        assert_eq!(matched, vec!["data/merge_changed_big.json".to_string()]);
    }

    #[test]
    fn test_ocr_long_line_scan_aborts_on_stop_and_deadline_without_leaking_children() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        fs::create_dir_all(&repo).unwrap();
        run_test_git(&repo, &["init", "-b", "main"]);
        fs::write(repo.join("a.rs"), "fn a() {}\n").unwrap();
        run_test_git(&repo, &["add", "a.rs"]);
        run_test_git(&repo, &["commit", "-m", "base"]);
        let base_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);
        fs::write(repo.join("a.rs"), "fn a() { let _ = 1; }\n").unwrap();
        run_test_git(&repo, &["add", "a.rs"]);
        run_test_git(&repo, &["commit", "-m", "head"]);
        let head_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        let target = GitReviewTarget {
            repo_dir: repo.clone(),
            base_ref: Some(base_sha.clone()),
            head_ref: head_sha.clone(),
            single_commit: None,
            ..Default::default()
        };

        let child_pid_file = tmp.path().join("stall-git.pid");
        let gc_pid_file = tmp.path().join("stall-git-gc.pid");
        let fake_git = tmp.path().join("fake-git");
        fs::write(
            &fake_git,
            format!(
                "#!/bin/sh\necho $$ > \"{}\"\nsleep 60 &\necho $! > \"{}\"\nwait\n",
                child_pid_file.display(),
                gc_pid_file.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_git, fs::Permissions::from_mode(0o755)).unwrap();

        // Case A: `stop` flips while fake `git` and its grandchild hold stdout open
        let stop = Arc::new(AtomicBool::new(false));
        let stop_trigger = Arc::clone(&stop);
        let cfile = child_pid_file.clone();
        let gfile = gc_pid_file.clone();
        let watcher = thread::spawn(move || {
            let (cpid, cticks) = wait_for_pid_file(&cfile, "stalled git child");
            let (gpid, gticks) = wait_for_pid_file(&gfile, "stalled git grandchild");
            stop_trigger.store(true, Ordering::Release);
            (cpid, cticks, gpid, gticks)
        });
        let started = Instant::now();
        let ctx_stop = OcrScanContext {
            stop: Some(&stop),
            scan_deadline: Instant::now() + Duration::from_secs(15),
            review_deadline: Instant::now() + Duration::from_secs(15),
        };
        let res_stop = collect_ocr_long_line_attr_plan_with_git(&fake_git, &target, &ctx_stop);
        assert!(started.elapsed() < Duration::from_secs(2), "stop abort took too long");
        assert!(matches!(res_stop, Err(OcrScanError::Abort(OcrScanAbortKind::Stopped))));
        let (cpid, cticks, gpid, gticks) = watcher.join().unwrap();
        wait_until_pid_gone(cpid, cticks, "stalled git child after stop");
        wait_until_pid_gone(gpid, gticks, "stalled git grandchild after stop");

        // Case B: `scan_deadline` expires on stalled fake `git`
        let _ = fs::remove_file(&child_pid_file);
        let _ = fs::remove_file(&gc_pid_file);
        let started_dl = Instant::now();
        let ctx_dl = OcrScanContext {
            stop: None,
            scan_deadline: Instant::now() + Duration::from_millis(80),
            review_deadline: Instant::now() + Duration::from_secs(30),
        };
        let res_dl = collect_ocr_long_line_attr_plan_with_git(&fake_git, &target, &ctx_dl);
        assert!(started_dl.elapsed() < Duration::from_secs(2), "deadline abort took too long");
        assert!(matches!(res_dl, Err(OcrScanError::Abort(OcrScanAbortKind::ScanTimeout))));
        if let Ok(raw) = fs::read_to_string(&child_pid_file) {
            if let Ok(p) = raw.trim().parse::<i64>() {
                wait_until_pid_gone(p, 0, "stalled git child after deadline");
            }
        }
        if let Ok(raw) = fs::read_to_string(&gc_pid_file) {
            if let Ok(p) = raw.trim().parse::<i64>() {
                wait_until_pid_gone(p, 0, "stalled git grandchild after deadline");
            }
        }

        // Case C: pre-stopped `execute_ocr_review` falls back cleanly without spawning `ocr`
        let ocr_called_marker = tmp.path().join("ocr-called.marker");
        let fake_ocr = format!(
            "#!/bin/sh\ntouch \"{}\"\nexit 0\n",
            ocr_called_marker.display()
        );
        let (_ws_tmp, ws, ws_head) = make_fake_ocr_git_workspace(&fake_ocr, "");
        let conn = db::open_workspace_db(&ws).unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, requested_tier, branch, head_sha, round, status, review_engine, ocr_status, created_at, updated_at)
             VALUES ('code', 'agy', 'claude', 'standard', 'work/agy/item183-test', ?1, 1, 'pending', 'ocr', 'queued', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            params![ws_head],
        )
        .unwrap();
        let review_id = conn.last_insert_rowid();
        drop(conn);

        let pre_stop = AtomicBool::new(true);
        let rv = execute_ocr_review(&ws, review_id, Some(&pre_stop), None).unwrap();
        assert_eq!(rv.review_engine, "peer");
        assert_eq!(rv.ocr_status.as_deref(), Some("fallback"));
        assert_eq!(
            rv.ocr_error.as_deref(),
            Some(OcrOutwardCategory::InterruptedByShutdown.fixed_message())
        );
        assert!(!ocr_called_marker.exists(), "ocr binary must not be spawned when stop is set");
    }

    #[test]
    fn test_ocr_long_line_preserves_global_and_repo_gitattributes_while_winning_on_flagged_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        let run_dir = tmp.path().join("run");
        fs::create_dir_all(repo.join("src")).unwrap();
        fs::create_dir_all(repo.join("data")).unwrap();
        fs::create_dir_all(repo.join("sub/deep")).unwrap();
        fs::create_dir_all(repo.join("sub/nested")).unwrap();
        fs::create_dir_all(&run_dir).unwrap();
        run_test_git(&repo, &["init", "-b", "main"]);

        // Global core.attributesFile (configured via local .git/config to isolate from host env)
        let global_attrs = tmp.path().join("global.gitattributes");
        fs::write(&global_attrs, "*.lock -diff\n*.rs diff=globalrust\n").unwrap();
        run_test_git(
            &repo,
            &["config", "core.attributesFile", &global_attrs.to_string_lossy()],
        );

        // Conflicting repo root + nested .gitattributes
        fs::write(
            repo.join(".gitattributes"),
            "*.json diff\n*.svg diff=svg\n*.rs diff=rust\n",
        )
        .unwrap();
        fs::write(
            repo.join("sub/.gitattributes"),
            "/local.txt diff=local\nnested/*.md diff=md\n*.txt diff=custom\n\"my file.txt\" diff=quoted\n",
        )
        .unwrap();

        fs::write(repo.join("Cargo.lock"), "needle_token in lock\n").unwrap();
        fs::write(repo.join("src/lib.rs"), "pub const K: &str = \"needle_token\";\n").unwrap();
        fs::write(
            repo.join("data/big.json"),
            format!("{{\"big\":\"{}\",\"tag\":\"needle_token\"}}\n", "j".repeat(24 * 1024)),
        )
        .unwrap();
        fs::write(
            repo.join("data/big.svg"),
            format!("<svg>{}needle_token</svg>\n", "s".repeat(24 * 1024)),
        )
        .unwrap();
        fs::write(repo.join("data/normal.json"), "{\n  \"tag\": \"needle_token\"\n}\n").unwrap();
        fs::write(repo.join("data/normal.svg"), "<svg>\n  needle_token\n</svg>\n").unwrap();
        fs::write(
            repo.join("data/changed_big.json"),
            format!("{{\"chg\":\"{}\",\"v\":1,\"tag\":\"needle_token\"}}\n", "c".repeat(24 * 1024)),
        )
        .unwrap();
        fs::write(repo.join("sub/a.txt"), "needle_token\n").unwrap();
        fs::write(repo.join("sub/deep/b.txt"), "needle_token\n").unwrap();
        fs::write(repo.join("sub/nested/note.md"), "needle_token\n").unwrap();
        fs::write(repo.join("sub/my file.txt"), "needle_token\n").unwrap();

        run_test_git(&repo, &["add", "."]);
        run_test_git(&repo, &["commit", "-m", "base"]);
        let base_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        fs::write(
            repo.join("data/changed_big.json"),
            format!("{{\"chg\":\"{}\",\"v\":2,\"tag\":\"needle_token\"}}\n", "c".repeat(24 * 1024)),
        )
        .unwrap();
        run_test_git(&repo, &["add", "data/changed_big.json"]);
        run_test_git(&repo, &["commit", "-m", "edit changed_big.json"]);
        let head_sha = run_test_git(&repo, &["rev-parse", "HEAD"]);

        let target = GitReviewTarget {
            repo_dir: repo.clone(),
            base_ref: Some(base_sha),
            head_ref: head_sha.clone(),
            single_commit: None,
            ..Default::default()
        };

        let (attr_path, empty_tree_oid) =
            write_ocr_long_line_gitattributes_with_attr_source(&run_dir, &target)
                .expect("expected composed ocr.gitattributes");

        let paths = [
            "Cargo.lock",
            "src/lib.rs",
            "data/big.json",
            "data/big.svg",
            "data/normal.json",
            "data/normal.svg",
            "data/changed_big.json",
            "sub/a.txt",
            "sub/deep/b.txt",
            "sub/nested/note.md",
            "sub/my file.txt",
        ];
        let mut attr_cmd = Command::new("git");
        attr_cmd
            .env_remove("GIT_CONFIG_COUNT")
            .env("GIT_ATTR_SOURCE", &empty_tree_oid)
            .args(["-C", &repo.to_string_lossy(), "check-attr", "-z", "diff", "--"])
            .args(paths);
        append_git_config_env(&mut attr_cmd, "core.attributesFile", attr_path.as_os_str());
        let attr_out = attr_cmd.output().unwrap();
        assert!(attr_out.status.success());

        let fields: Vec<String> = attr_out
            .stdout
            .split(|&b| b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| String::from_utf8_lossy(s).into_owned())
            .collect();
        let mut attr_map = HashMap::new();
        for chunk in fields.as_chunks::<3>().0 {
            attr_map.insert(chunk[0].clone(), chunk[2].clone());
        }
        assert_eq!(attr_map.get("Cargo.lock").map(String::as_str), Some("unset"));
        assert_eq!(attr_map.get("src/lib.rs").map(String::as_str), Some("rust"));
        assert_eq!(attr_map.get("data/big.json").map(String::as_str), Some("unset"));
        assert_eq!(attr_map.get("data/big.svg").map(String::as_str), Some("unset"));
        assert_eq!(attr_map.get("data/normal.json").map(String::as_str), Some("set"));
        assert_eq!(attr_map.get("data/normal.svg").map(String::as_str), Some("svg"));
        assert_eq!(attr_map.get("data/changed_big.json").map(String::as_str), Some("set"));
        assert_eq!(attr_map.get("sub/a.txt").map(String::as_str), Some("custom"));
        assert_eq!(attr_map.get("sub/deep/b.txt").map(String::as_str), Some("custom"));
        assert_eq!(attr_map.get("sub/nested/note.md").map(String::as_str), Some("md"));
        assert_eq!(attr_map.get("sub/my file.txt").map(String::as_str), Some("quoted"));

        let mut grep_cmd = Command::new("git");
        grep_cmd
            .env_remove("GIT_CONFIG_COUNT")
            .env("GIT_ATTR_SOURCE", &empty_tree_oid)
            .args(["-C", &repo.to_string_lossy(), "grep", "-I", "-l", "needle_token", &head_sha]);
        append_git_config_env(&mut grep_cmd, "core.attributesFile", attr_path.as_os_str());
        let grep_out = grep_cmd.output().unwrap();
        assert!(grep_out.status.success());
        let matched: Vec<String> = String::from_utf8_lossy(&grep_out.stdout)
            .lines()
            .filter_map(|line| line.split_once(':').map(|(_, p)| p.to_string()))
            .collect();
        for expected in [
            "src/lib.rs",
            "data/normal.json",
            "data/normal.svg",
            "data/changed_big.json",
            "sub/a.txt",
            "sub/deep/b.txt",
            "sub/nested/note.md",
            "sub/my file.txt",
        ] {
            assert!(matched.iter().any(|p| p == expected), "missing {expected} in {matched:?}");
        }
        for skipped in ["Cargo.lock", "data/big.json", "data/big.svg"] {
            assert!(!matched.iter().any(|p| p == skipped), "{skipped} must be skipped: {matched:?}");
        }
    }
}
