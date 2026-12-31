use crate::config::{expand_env_value, Workspace};
use crate::db::{self, append_swarm_log};
use crate::models::now_iso;
use crate::sessions;
use crate::situations;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const TAIL_READ_MAX_BYTES: i64 = 64 * 1024;
const ARTIFACT_READ_MAX_BYTES: usize = 32 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct LlmSummary {
    pub entity_type: String,
    pub entity_id: String,
    pub source_hash: String,
    pub short_title: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verdict: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bullets: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub stale: bool,
    pub model: String,
    pub updated_at: String,
    pub generated_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SummarizerHealth {
    pub enabled: bool,
    pub model: String,
    pub calls_1h: i64,
    pub backlog: i64,
    pub last_error_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ParsedLlmSummary {
    pub short_title: String,
    pub summary: String,
    pub verdict: Option<String>,
    pub bullets: Vec<String>,
    pub tags: Vec<String>,
    pub next: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PendingSummaryJob {
    pub priority: u8,
    pub entity_type: String,
    pub entity_id: String,
    pub source_hash: String,
    pub source_label: String,
    pub system_prompt: String,
    pub user_prompt: String,
}

#[derive(Debug, Clone)]
pub enum SummaryLookupOutcome {
    Ready(LlmSummary),
    Pending { kind: String, id: String, last_failure_at: Option<String> },
    Disabled { kind: String, id: String },
    NotFound(String),
    BadRequest(String),
}

pub fn content_hash(input: &str) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    let d = h.finalize();
    d[..8].iter().map(|b| format!("{b:02x}")).collect()
}

// Parse the URL, rather than trusting a provider name embedded in the path or
// username. The default provider credential is never inherited by another host.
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

fn is_deepseek_api(api_base: &str) -> bool {
    official_api_host(api_base, &["api.deepseek.com"])
}

fn is_openrouter_api(api_base: &str) -> bool {
    official_api_host(api_base, &["openrouter.ai", "eu.openrouter.ai"])
}

/// Resolve the credential only for the configured route.
pub fn resolve_api_key(ws: &Workspace) -> Option<String> {
    resolve_primary_key(&ws.config.summarizer, |name| std::env::var(name).ok())
}

fn resolve_primary_key(
    cfg: &crate::config::SummarizerConfig,
    mut read_env: impl FnMut(&str) -> Option<String>,
) -> Option<String> {
    if !cfg.enabled {
        return None;
    }
    let env = cfg
        .api_key_env
        .as_deref()
        .or_else(|| is_deepseek_api(&cfg.api_base).then_some("DEEPSEEK_API_KEY"))
        .map(str::trim)
        .filter(|name| !name.is_empty());
    if let Some(name) = env {
        // Even explicitly copied provider-specific env names cannot cross providers.
        let matches_provider = match name {
            "DEEPSEEK_API_KEY" => is_deepseek_api(&cfg.api_base),
            "OPENROUTER_API_KEY" => is_openrouter_api(&cfg.api_base),
            _ => true,
        };
        if matches_provider {
            if let Some(value) = read_env(name) {
                let value = value.trim();
                if !value.is_empty() {
                    return Some(value.to_string());
                }
            }
        }
    }
    cfg.api_key_file.as_deref().and_then(read_api_key_file)
}

fn read_api_key_file(raw_path: &str) -> Option<String> {
    let content = std::fs::read_to_string(expand_env_value(raw_path)).ok()?;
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

pub(crate) struct SummaryRoute<'a> {
    pub(crate) api_base: &'a str,
    pub(crate) model: &'a str,
    pub(crate) api_key: String,
    reasoning_effort: Option<&'a str>,
}

impl SummaryRoute<'_> {
    fn cooldown_key(&self) -> String {
        format!(
            "summarizer_retry_at_{}",
            content_hash(&format!("{}|{}", self.api_base, self.model))
        )
    }
}

fn available_routes(ws: &Workspace) -> Vec<SummaryRoute<'_>> {
    let cfg = &ws.config.summarizer;
    let mut routes = Vec::new();
    if let Some(api_key) = resolve_api_key(ws) {
        routes.push(SummaryRoute {
            api_base: &cfg.api_base,
            model: &cfg.model,
            api_key,
            reasoning_effort: cfg.reasoning_effort.as_deref(),
        });
    }
    if cfg.enabled {
        for fallback in &cfg.fallbacks {
            if let Some(api_key) = read_api_key_file(&fallback.api_key_file) {
                routes.push(SummaryRoute {
                    api_base: &fallback.api_base,
                    model: &fallback.model,
                    api_key,
                    reasoning_effort: fallback.reasoning_effort.as_deref(),
                });
            }
        }
    }
    routes
}

/// The routes a quick question can use (item #165), in the settings' order: fast ones with a key that are DeepSeek's
/// own API, or a DeepSeek model on OpenRouter. A route's key is read only when the iterator gets to it.
pub(crate) fn question_routes(ws: &Workspace) -> impl Iterator<Item = SummaryRoute<'_>> {
    let cfg = &ws.config.summarizer;
    let main = (cfg.api_base.as_str(), cfg.model.as_str(), &cfg.reasoning_effort, None);
    let fallbacks = cfg.fallbacks.iter().map(|f| (f.api_base.as_str(), f.model.as_str(), &f.reasoning_effort, Some(&f.api_key_file)));
    std::iter::once(main)
        .chain(fallbacks)
        .filter(|(api_base, model, effort, _)| {
            cfg.enabled && effort.is_none() && (is_deepseek_api(api_base) || (is_openrouter_api(api_base) && model.starts_with("deepseek/")))
        })
        .filter_map(|(api_base, model, _, key_file)| {
            let api_key = key_file.map_or_else(|| resolve_api_key(ws), |file| read_api_key_file(file))?;
            Some(SummaryRoute { api_base, model, api_key, reasoning_effort: None })
        })
}

pub fn upsert_summary(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
    source_hash: &str,
    short_title: &str,
    summary: &str,
    model: &str,
) -> Result<()> {
    upsert_summary_v2(
        conn,
        entity_type,
        entity_id,
        source_hash,
        short_title,
        summary,
        None,
        None,
        false,
        model,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_summary_v2(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
    source_hash: &str,
    short_title: &str,
    summary: &str,
    next: Option<&str>,
    source: Option<&str>,
    stale: bool,
    model: &str,
) -> Result<()> {
    upsert_summary_full(
        conn,
        entity_type,
        entity_id,
        source_hash,
        short_title,
        summary,
        &[],
        &[],
        next,
        source,
        stale,
        model,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_summary_full(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
    source_hash: &str,
    short_title: &str,
    summary: &str,
    bullets: &[String],
    tags: &[String],
    next: Option<&str>,
    source: Option<&str>,
    stale: bool,
    model: &str,
) -> Result<()> {
    upsert_summary_full_v2(
        conn,
        entity_type,
        entity_id,
        source_hash,
        short_title,
        summary,
        None,
        bullets,
        tags,
        next,
        source,
        stale,
        model,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_summary_full_v2(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
    source_hash: &str,
    short_title: &str,
    summary: &str,
    verdict: Option<&str>,
    bullets: &[String],
    tags: &[String],
    next: Option<&str>,
    source: Option<&str>,
    stale: bool,
    model: &str,
) -> Result<()> {
    let clean_title = clean_field(short_title, 64);
    let clean_summary = clean_field(summary, 240);
    let clean_verdict = verdict
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| {
            matches!(
                s.as_str(),
                "approved" | "changes_requested" | "commented" | "waived" | "pending"
            )
        });
    let clean_bullets: Vec<String> = bullets
        .iter()
        .map(|b| clean_field(b, 160))
        .filter(|b| !b.is_empty())
        .take(5)
        .collect();
    let bullets_json = if clean_bullets.is_empty() {
        None
    } else {
        Some(serde_json::to_string(&clean_bullets)?)
    };
    let clean_tags = normalize_tags(tags);
    let tags_json = if clean_tags.is_empty() {
        None
    } else {
        Some(serde_json::to_string(&clean_tags)?)
    };
    let clean_next = next.map(|s| clean_field(s, 100)).filter(|s| !s.is_empty());
    let clean_source = source
        .map(|s| clean_field(s, 60))
        .filter(|s| !s.is_empty());
    let now = now_iso();
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    tx.execute(
        "INSERT INTO llm_summaries
            (entity_type, entity_id, source_hash, short_title, summary, verdict, bullets_json, tags_json, next, source, stale, model, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(entity_type, entity_id) DO UPDATE SET
           source_hash = excluded.source_hash,
           short_title = excluded.short_title,
           summary = excluded.summary,
           verdict = excluded.verdict,
           bullets_json = excluded.bullets_json,
           tags_json = excluded.tags_json,
           next = excluded.next,
           source = excluded.source,
           stale = excluded.stale,
           model = excluded.model,
           updated_at = excluded.updated_at",
        params![
            entity_type,
            entity_id,
            source_hash,
            clean_title,
            clean_summary,
            clean_verdict,
            bullets_json,
            tags_json,
            clean_next,
            clean_source,
            if stale { 1 } else { 0 },
            model,
            now
        ],
    )?;
    tx.execute(
        "DELETE FROM summary_requests WHERE entity_type=?1 AND entity_id=?2
         AND (entity_type!='artifact' OR source_hash IS NULL OR source_hash=?3)",
        params![entity_type, entity_id, source_hash],
    )?;
    tx.execute(
        "DELETE FROM summarizer_retries WHERE entity_type=?1 AND entity_id=?2
         AND (source_hash=?3 OR NOT EXISTS(SELECT 1 FROM summary_requests
              WHERE entity_type=?1 AND entity_id=?2))",
        params![entity_type, entity_id, source_hash],
    )?;
    tx.commit()?;
    Ok(())
}

fn normalize_tags(raw: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for t in raw {
        let cleaned: String = t
            .trim()
            .to_ascii_lowercase()
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                    c
                } else if c.is_whitespace() {
                    '-'
                } else {
                    '\0'
                }
            })
            .filter(|&c| c != '\0')
            .take(32)
            .collect();
        let trimmed = cleaned.trim_matches('-').to_string();
        if !trimmed.is_empty() && !out.contains(&trimmed) {
            out.push(trimmed);
            if out.len() >= 5 {
                break;
            }
        }
    }
    out
}

pub fn enqueue_summary_request(conn: &Connection, entity_type: &str, entity_id: &str) -> Result<()> {
    enqueue_summary_request_for_hash(conn, entity_type, entity_id, None)
}

fn enqueue_summary_request_for_hash(
    conn: &Connection, entity_type: &str, entity_id: &str, source_hash: Option<&str>,
) -> Result<()> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    tx.execute(
        "INSERT INTO summary_requests (entity_type, entity_id, priority, requested_at, source_hash)
         VALUES (?1, ?2, 0, ?3, ?4)
         ON CONFLICT(entity_type, entity_id) DO UPDATE SET priority=0,
           requested_at=CASE WHEN summary_requests.source_hash IS NOT NULL
               AND excluded.source_hash IS NOT NULL
               AND summary_requests.source_hash!=excluded.source_hash
               THEN excluded.requested_at ELSE summary_requests.requested_at END,
           source_hash=COALESCE(excluded.source_hash, summary_requests.source_hash)",
        params![entity_type, entity_id, now_iso(), source_hash],
    )?;
    if let Some(hash) = source_hash {
        tx.execute(
            "DELETE FROM summarizer_retries WHERE entity_type=?1 AND entity_id=?2 AND source_hash!=?3",
            params![entity_type,entity_id,hash],
        )?;
    }
    tx.commit()?;
    Ok(())
}

// The overall HTTP deadline bounds the longest normal attempt, including body
// reads. Allow a further 45s for DB finalization and scheduler delays. DNS may
// still exceed a ureq deadline; an aged reservation is treated as interrupted.
const SUMMARY_CONNECT_TIMEOUT_SECS: i64 = 5;
const SUMMARY_WRITE_TIMEOUT_SECS: i64 = 10;
const SUMMARY_FAST_READ_TIMEOUT_SECS: i64 = 20;
const SUMMARY_REASONING_READ_TIMEOUT_SECS: i64 = 120;
const SUMMARY_INTERRUPTED_SECS: i64 = SUMMARY_CONNECT_TIMEOUT_SECS + SUMMARY_WRITE_TIMEOUT_SECS
    + SUMMARY_REASONING_READ_TIMEOUT_SECS + 45;
const SUMMARY_FAILURE_MIN_BACKOFF_SECS: i64 = 60;
const SUMMARY_FAILURE_MAX_BACKOFF_SECS: i64 = 3600;

fn cutoff_at(now: DateTime<Utc>, secs: i64) -> String {
    (now - ChronoDuration::seconds(secs)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Last completed (or aged/interrupted) attempt, not a running reservation.
/// Empty finished_at is the legacy completed-row marker, NULL is in-flight.
pub fn last_failed_attempt_at(conn: &Connection, entity_type: &str, entity_id: &str) -> Result<Option<String>> {
    visible_failed_attempt_at(conn, entity_type, entity_id, None, Utc::now())
}

fn visible_failed_attempt_at(conn: &Connection, kind: &str, id: &str, hash: Option<&str>, now: DateTime<Utc>) -> Result<Option<String>> {
    let attempt: Option<(bool, String)> = conn.query_row(
        "SELECT ok, COALESCE(NULLIF(finished_at,''),created_at) FROM summarizer_calls
         WHERE entity_type=?1 AND entity_id=?2 AND (?3 IS NULL OR source_hash=?3)
           AND (finished_at IS NOT NULL OR created_at<=?4) ORDER BY id DESC LIMIT 1",
        params![kind, id, hash, cutoff_at(now, SUMMARY_INTERRUPTED_SECS)],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    Ok(attempt.and_then(|(ok, at)| (!ok).then_some(at)))
}

fn summary_failure_cutoff() -> String {
    cutoff_at(Utc::now(), SUMMARY_FAILURE_MIN_BACKOFF_SECS)
}

pub(crate) fn retry_delay_secs(failures: u32) -> i64 {
    (SUMMARY_FAILURE_MIN_BACKOFF_SECS << failures.saturating_sub(1).min(6)).min(SUMMARY_FAILURE_MAX_BACKOFF_SECS)
}

/// A retry is one logical summary attempt, regardless of how many configured
/// provider routes were tried. Persist exponential backoff by content hash.
fn record_summary_failure(conn: &Connection, job: &PendingSummaryJob, now: DateTime<Utc>) -> Result<()> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if job.entity_type == "artifact" {
        let still_requested: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM summary_requests WHERE entity_type='artifact'
             AND entity_id=?1 AND source_hash=?2)",
            params![job.entity_id,job.source_hash], |r| r.get(0),
        )?;
        if !still_requested {
            // An earlier in-flight attempt must not penalize a newer version.
            return Ok(());
        }
    }
    let previous: Option<u32> = tx.query_row(
        "SELECT failures FROM summarizer_retries WHERE entity_type=?1 AND entity_id=?2 AND source_hash=?3",
        params![job.entity_type, job.entity_id, job.source_hash], |r| r.get(0),
    ).optional()?;
    let failures = previous.unwrap_or(0).saturating_add(1).min(7);
    let at = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let retry = (now + ChronoDuration::seconds(retry_delay_secs(failures)))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    tx.execute(
        "INSERT INTO summarizer_retries(entity_type,entity_id,source_hash,failures,last_failure_at,retry_at)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(entity_type,entity_id) DO UPDATE SET source_hash=excluded.source_hash,
           failures=excluded.failures,last_failure_at=excluded.last_failure_at,retry_at=excluded.retry_at",
        params![job.entity_type, job.entity_id, job.source_hash, failures, at, retry],
    )?;
    tx.commit()?;
    Ok(())
}

fn summary_failure_in_backoff(conn: &Connection, job: &PendingSummaryJob) -> Result<bool> {
    summary_failure_in_backoff_at(conn, job, Utc::now())
}

fn summary_failure_in_backoff_at(conn: &Connection, job: &PendingSummaryJob, now: DateTime<Utc>) -> Result<bool> {
    // A live reservation blocks another worker until the bounded stale horizon.
    // Completed failures keep the minimum delay even when content changes.
    let blocked: bool = conn.query_row(
        "SELECT COALESCE((SELECT CASE WHEN finished_at IS NULL THEN created_at>?3
           ELSE NOT ok AND COALESCE(NULLIF(finished_at,''),created_at)>?4 END
         FROM summarizer_calls WHERE entity_type=?1 AND entity_id=?2 ORDER BY id DESC LIMIT 1),0)",
        params![job.entity_type, job.entity_id, cutoff_at(now, SUMMARY_INTERRUPTED_SECS),
            cutoff_at(now, SUMMARY_FAILURE_MIN_BACKOFF_SECS)], |r| r.get(0),
    )?;
    if blocked { return Ok(true); }
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM summarizer_retries WHERE entity_type=?1
         AND entity_id=?2 AND source_hash=?3 AND retry_at>?4)",
        params![job.entity_type, job.entity_id, job.source_hash, now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)], |r| r.get(0),
    )?)
}

fn pending_failure_at(conn: &Connection, kind: &str, id: &str, hash: Option<&str>) -> Result<Option<String>> {
    let visible = visible_failed_attempt_at(conn, kind, id, hash, Utc::now())?;
    if let Some(hash) = hash {
        let retry: Option<String> = conn.query_row(
            "SELECT last_failure_at FROM summarizer_retries
             WHERE entity_type=?1 AND entity_id=?2 AND source_hash=?3",
            params![kind,id,hash], |r| r.get(0),
        ).optional()?;
        return Ok(visible.max(retry));
    }
    Ok(visible)
}

pub fn mark_summary_stale(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
    stale: bool,
) -> Result<()> {
    conn.execute(
        "UPDATE llm_summaries SET stale = ?1 WHERE entity_type = ?2 AND entity_id = ?3",
        params![if stale { 1 } else { 0 }, entity_type, entity_id],
    )?;
    Ok(())
}

fn map_summary_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<LlmSummary> {
    let verdict: Option<String> = r.get(5)?;
    let bullets_raw: Option<String> = r.get(6)?;
    let bullets: Vec<String> = bullets_raw
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    let tags_raw: Option<String> = r.get(7)?;
    let tags: Vec<String> = tags_raw
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    let stale_i: i64 = r.get(10)?;
    let updated_at: String = r.get(12)?;
    Ok(LlmSummary {
        entity_type: r.get(0)?,
        entity_id: r.get(1)?,
        source_hash: r.get(2)?,
        short_title: r.get(3)?,
        summary: r.get(4)?,
        verdict,
        bullets,
        tags,
        next: r.get(8)?,
        source: r.get(9)?,
        stale: stale_i != 0,
        model: r.get(11)?,
        generated_at: updated_at.clone(),
        updated_at,
    })
}

pub fn get_summary(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
) -> Result<Option<LlmSummary>> {
    conn.query_row(
        "SELECT entity_type, entity_id, source_hash, short_title, summary,
                verdict, bullets_json, tags_json, next, source, COALESCE(stale, 0), model, updated_at
         FROM llm_summaries WHERE entity_type = ?1 AND entity_id = ?2",
        params![entity_type, entity_id],
        map_summary_row,
    )
    .optional()
    .map_err(Into::into)
}

/// Build an immediate `LlmSummary` from a first-class link/author-summarized artifact (§9.3),
/// redacting secret patterns and known workspace secret literals before serving (Review #43 N3).
/// Never hits DeepSeek or `summary_requests`.
pub fn author_summary_from_artifact_redacted(
    a: &crate::models::ArtifactRecord,
    secret_literals: &[String],
) -> LlmSummary {
    let raw_title = a
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&a.rel_path);
    let raw_summary = a
        .author_summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&a.description);
    let short_title = sessions::redact_secrets_with_literals(raw_title, secret_literals);
    let summary = sessions::redact_secrets_with_literals(raw_summary, secret_literals);
    let bullets: Vec<String> = a
        .bullets
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(|b| sessions::redact_secrets_with_literals(&b, secret_literals))
        .collect();
    let tags = a.tags.clone().unwrap_or_default();
    let src_hash = content_hash(&format!(
        "author|{}|{}|{}|{:?}|{:?}",
        a.url.as_deref().unwrap_or(""),
        short_title,
        summary,
        bullets,
        tags
    ));
    LlmSummary {
        entity_type: "artifact".to_string(),
        entity_id: a.rel_path.clone(),
        source_hash: src_hash,
        short_title,
        summary,
        verdict: None,
        bullets,
        tags,
        next: None,
        source: Some("author".to_string()),
        stale: false,
        model: "author".to_string(),
        updated_at: a.created_at.clone(),
        generated_at: a.created_at.clone(),
    }
}

pub fn author_summary_from_artifact(a: &crate::models::ArtifactRecord) -> LlmSummary {
    author_summary_from_artifact_redacted(a, &[])
}

/// Entity IDs included in a slim dashboard snapshot or item detail payload so
/// `load_summary_map_for_workspace_scoped` queries only needed rows via SQLite's
/// `(entity_type, entity_id)` primary key instead of scanning all historical summaries.
#[derive(Debug, Default)]
pub struct SummaryScope {
    pub include_globals: bool,
    pub include_all_link_artifacts: bool,
    pub items: HashSet<String>,
    pub merges: HashSet<String>,
    pub reviews: HashSet<String>,
    pub jobs: HashSet<String>,
    pub subagents: HashSet<String>,
    pub mail: HashSet<String>,
    pub threads: HashSet<String>,
    pub asks: HashSet<String>,
    pub artifacts: HashSet<String>,
}

impl SummaryScope {
    pub fn includes(&self, entity_type: &str, entity_id: &str) -> bool {
        match entity_type {
            "pulse" | "peer" | "chat" => self.include_globals,
            "item" => self.items.contains(entity_id),
            "merge" => self.merges.contains(entity_id),
            "review" => self.reviews.contains(entity_id),
            "job" => self.jobs.contains(entity_id),
            "subagent" => self.subagents.contains(entity_id),
            "mail" => self.mail.contains(entity_id),
            "thread" => self.threads.contains(entity_id),
            "ask" => self.asks.contains(entity_id),
            "artifact" => self.artifacts.contains(entity_id),
            _ => false,
        }
    }
}

/// Load all cached summaries grouped by `entity_type -> entity_id` for O(1) dashboard & CLI lookup.
pub fn load_summary_map(conn: &Connection) -> Result<BTreeMap<String, BTreeMap<String, LlmSummary>>> {
    load_summary_map_with_literals(conn, &[], None)
}

/// Load all cached summaries, redacting author-provided link artifact fields against known
/// workspace secret literals as well as regex secret patterns (Review #43 N3).
pub fn load_summary_map_for_workspace(
    ws: &Workspace,
    conn: &Connection,
) -> Result<BTreeMap<String, BTreeMap<String, LlmSummary>>> {
    let literals = sessions::collect_known_secret_literals(ws);
    load_summary_map_with_literals(conn, &literals, None)
}

/// Load only the summaries referenced by `scope` using SQLite's `(entity_type, entity_id)`
/// primary key index (plus global singleton types / link artifacts when requested).
pub fn load_summary_map_for_workspace_scoped(
    ws: &Workspace,
    conn: &Connection,
    scope: &SummaryScope,
) -> Result<BTreeMap<String, BTreeMap<String, LlmSummary>>> {
    let literals = sessions::collect_known_secret_literals(ws);
    load_summary_map_with_literals(conn, &literals, Some(scope))
}

/// Best-effort variant of `load_summary_map_for_workspace_scoped` for on-demand detail endpoints
/// (e.g. `/api/item`): preserves all successfully loaded summaries while returning any SQL/decode
/// errors so callers can log diagnostics instead of silently collapsing the entire map to `{}`.
pub fn load_summary_map_for_workspace_scoped_best_effort(
    ws: &Workspace,
    conn: &Connection,
    scope: &SummaryScope,
) -> (BTreeMap<String, BTreeMap<String, LlmSummary>>, Vec<String>) {
    let literals = sessions::collect_known_secret_literals(ws);
    load_summary_map_scoped_best_effort_with_literals(conn, &literals, scope)
}

const SUMMARY_SELECT_COLS: &str =
    "entity_type, entity_id, source_hash, short_title, summary,
     verdict, bullets_json, tags_json, next, source, COALESCE(stale, 0), model, updated_at";

fn scoped_summary_select_sql(id_count: usize) -> String {
    let mut placeholders = String::with_capacity(id_count * 4);
    for i in 0..id_count {
        if i > 0 {
            placeholders.push(',');
        }
        placeholders.push('?');
        placeholders.push_str(&(i + 2).to_string());
    }
    format!(
        "SELECT {SUMMARY_SELECT_COLS}
         FROM llm_summaries
         WHERE entity_type = ?1 AND entity_id IN ({placeholders})"
    )
}

fn insert_scoped_summaries(
    conn: &Connection,
    entity_type: &str,
    ids: &HashSet<String>,
    map: &mut BTreeMap<String, BTreeMap<String, LlmSummary>>,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let id_vec: Vec<&str> = ids.iter().map(String::as_str).collect();
    // Chunk well below SQLite's historical 999 bind-parameter limit while using
    // PRIMARY KEY (entity_type, entity_id) index seeks.
    for chunk in id_vec.chunks(400) {
        let sql = scoped_summary_select_sql(chunk.len());
        let mut stmt = conn.prepare(&sql)?;
        let mut bind_vals: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() + 1);
        bind_vals.push(rusqlite::types::Value::Text(entity_type.to_string()));
        for id in chunk {
            bind_vals.push(rusqlite::types::Value::Text((*id).to_string()));
        }
        let rows = stmt.query_map(rusqlite::params_from_iter(bind_vals), map_summary_row)?;
        for r in rows {
            let s = r?;
            map.entry(s.entity_type.clone())
                .or_default()
                .insert(s.entity_id.clone(), s);
        }
    }
    Ok(())
}

fn insert_scoped_summaries_best_effort(
    conn: &Connection,
    entity_type: &str,
    ids: &HashSet<String>,
    map: &mut BTreeMap<String, BTreeMap<String, LlmSummary>>,
    errors: &mut Vec<String>,
) {
    if ids.is_empty() {
        return;
    }
    let id_vec: Vec<&str> = ids.iter().map(String::as_str).collect();
    for chunk in id_vec.chunks(400) {
        let sql = scoped_summary_select_sql(chunk.len());
        let mut stmt = match conn.prepare(&sql) {
            Ok(s) => s,
            Err(e) => {
                errors.push(format!("{entity_type} prepare failed: {e}"));
                continue;
            }
        };
        let mut bind_vals: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() + 1);
        bind_vals.push(rusqlite::types::Value::Text(entity_type.to_string()));
        for id in chunk {
            bind_vals.push(rusqlite::types::Value::Text((*id).to_string()));
        }
        let rows = match stmt.query_map(rusqlite::params_from_iter(bind_vals), map_summary_row) {
            Ok(r) => r,
            Err(e) => {
                errors.push(format!("{entity_type} query failed: {e}"));
                continue;
            }
        };
        for r in rows {
            match r {
                Ok(s) => {
                    map.entry(s.entity_type.clone())
                        .or_default()
                        .insert(s.entity_id.clone(), s);
                }
                Err(e) => errors.push(format!("{entity_type} row decode failed: {e}")),
            }
        }
    }
}

fn append_author_artifact_summaries(
    conn: &Connection,
    secret_literals: &[String],
    scope: Option<&SummaryScope>,
    map: &mut BTreeMap<String, BTreeMap<String, LlmSummary>>,
) -> Result<()> {
    let artifacts = match scope {
        Some(sc) if !sc.include_all_link_artifacts => {
            // Path-scoped callers (e.g. /api/item) fetch their exact artifact paths directly
            // without being truncated behind a workspace-wide LIMIT 200.
            crate::artifact::list_artifacts_by_rel_paths(conn, &sc.artifacts)?
        }
        _ => crate::artifact::list_artifacts(conn, None, 200)?,
    };
    for a in artifacts {
        if a.url.is_some() || a.author_summary.is_some() {
            map.entry("artifact".to_string()).or_default().insert(
                a.rel_path.clone(),
                author_summary_from_artifact_redacted(&a, secret_literals),
            );
        }
    }
    Ok(())
}

fn load_summary_map_scoped_best_effort_with_literals(
    conn: &Connection,
    secret_literals: &[String],
    sc: &SummaryScope,
) -> (BTreeMap<String, BTreeMap<String, LlmSummary>>, Vec<String>) {
    let mut map: BTreeMap<String, BTreeMap<String, LlmSummary>> = BTreeMap::new();
    let mut errors: Vec<String> = Vec::new();
    if sc.include_globals {
        let sql = format!(
            "SELECT {SUMMARY_SELECT_COLS}
             FROM llm_summaries
             WHERE entity_type IN ('pulse', 'peer', 'chat')"
        );
        match conn.prepare(&sql) {
            Ok(mut stmt) => match stmt.query_map([], map_summary_row) {
                Ok(rows) => {
                    for r in rows {
                        match r {
                            Ok(s) => {
                                map.entry(s.entity_type.clone())
                                    .or_default()
                                    .insert(s.entity_id.clone(), s);
                            }
                            Err(e) => errors.push(format!("globals row decode failed: {e}")),
                        }
                    }
                }
                Err(e) => errors.push(format!("globals query failed: {e}")),
            },
            Err(e) => errors.push(format!("globals prepare failed: {e}")),
        }
    }
    for (entity_type, ids) in [
        ("item", &sc.items),
        ("merge", &sc.merges),
        ("review", &sc.reviews),
        ("job", &sc.jobs),
        ("subagent", &sc.subagents),
        ("mail", &sc.mail),
        ("thread", &sc.threads),
        ("ask", &sc.asks),
        ("artifact", &sc.artifacts),
    ] {
        insert_scoped_summaries_best_effort(conn, entity_type, ids, &mut map, &mut errors);
    }
    drop_media_artifact_rows(&mut map);
    if let Err(e) = append_author_artifact_summaries(conn, secret_literals, Some(sc), &mut map) {
        errors.push(format!("artifact author summaries failed: {e}"));
    }
    (map, errors)
}

fn load_summary_map_with_literals(
    conn: &Connection,
    secret_literals: &[String],
    scope: Option<&SummaryScope>,
) -> Result<BTreeMap<String, BTreeMap<String, LlmSummary>>> {
    let mut map: BTreeMap<String, BTreeMap<String, LlmSummary>> = BTreeMap::new();
    if let Some(sc) = scope {
        if sc.include_globals {
            let sql = format!(
                "SELECT {SUMMARY_SELECT_COLS}
                 FROM llm_summaries
                 WHERE entity_type IN ('pulse', 'peer', 'chat')"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map([], map_summary_row)?;
            for r in rows {
                let s = r?;
                map.entry(s.entity_type.clone())
                    .or_default()
                    .insert(s.entity_id.clone(), s);
            }
        }
        for (entity_type, ids) in [
            ("item", &sc.items),
            ("merge", &sc.merges),
            ("review", &sc.reviews),
            ("job", &sc.jobs),
            ("subagent", &sc.subagents),
            ("mail", &sc.mail),
            ("thread", &sc.threads),
            ("ask", &sc.asks),
            ("artifact", &sc.artifacts),
        ] {
            insert_scoped_summaries(conn, entity_type, ids, &mut map)?;
        }
    } else {
        // Not here: ticker lines, which travel in the snapshot's `completions` (as with `?slim=1`), and the row of
        // the removed digest, which a database from before may still hold until it is deleted by hand.
        let sql = format!("SELECT {SUMMARY_SELECT_COLS} FROM llm_summaries WHERE entity_type NOT IN ('digest', 'completion')");
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], map_summary_row)?;
        for r in rows {
            let s = r?;
            map.entry(s.entity_type.clone())
                .or_default()
                .insert(s.entity_id.clone(), s);
        }
    }
    drop_media_artifact_rows(&mut map);
    // Also surface redacted author-provided summaries for link artifacts (§9.3) without LLM calls.
    let _ = append_author_artifact_summaries(conn, secret_literals, scope, &mut map);
    Ok(map)
}

/// Insert a completed historical call (used by fixtures and diagnostics).
pub fn record_summarizer_call(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
    ok: bool,
) -> Result<()> {
    let now = now_iso();
    conn.execute(
        "INSERT INTO summarizer_calls (entity_type, entity_id, ok, created_at, finished_at)
         VALUES (?1, ?2, ?3, ?4, ?4)",
        params![entity_type, entity_id, ok, now],
    )?;
    if !ok {
        let _ = db::set_meta(conn, "summarizer_last_error_at", &now);
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum AttemptReservation {
    Reserved(i64),
    MinuteFull,
    ReasoningFull,
    EntityBlocked,
}

/// Serialize count and reservation across all workers. A durable fail-closed
/// row is charged before dispatch; never hold a SQLite transaction over I/O.
fn reserve_summary_attempt(
    conn: &Connection, job: &PendingSummaryJob, limit: i64,
    reasoning_limit: Option<usize>, check_entity: bool, clock: impl FnOnce() -> DateTime<Utc>,
) -> Result<AttemptReservation> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let now = clock();
    let cutoff = (now - ChronoDuration::seconds(60)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let count: i64 = tx.query_row(
        "SELECT COUNT(*) FROM summarizer_calls WHERE created_at >= ?1", [&cutoff], |r| r.get(0),
    )?;
    if count >= limit { return Ok(AttemptReservation::MinuteFull); }
    if check_entity && summary_failure_in_backoff_at(&tx, job, now)? {
        return Ok(AttemptReservation::EntityBlocked);
    }
    if let Some(limit) = reasoning_limit {
        if !reserve_reasoning_in_transaction(&tx, limit, now.timestamp())? {
            return Ok(AttemptReservation::ReasoningFull);
        }
    }
    let at = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    tx.execute(
        "INSERT INTO summarizer_calls (entity_type, entity_id, ok, created_at, finished_at, source_hash) VALUES (?1, ?2, 0, ?3, NULL, ?4)",
        params![job.entity_type, job.entity_id, at, job.source_hash],
    )?;
    let id = tx.last_insert_rowid();
    let old = (now - ChronoDuration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    tx.execute("DELETE FROM summarizer_calls WHERE created_at < ?1", [&old])?;
    tx.commit()?;
    Ok(AttemptReservation::Reserved(id))
}

fn finish_summary_attempt(conn: &Connection, id: i64, ok: bool) -> Result<()> {
    let now = now_iso();
    let changed = conn.execute(
        "UPDATE summarizer_calls SET ok=?1, finished_at=?2 WHERE id=?3 AND finished_at IS NULL",
        params![ok, now, id],
    )?;
    anyhow::ensure!(changed == 1, "attempt reservation missing or already finalized");
    if !ok { let _ = db::set_meta(conn, "summarizer_last_error_at", &now); }
    Ok(())
}

/// Reserve an expensive attempt before issuing the request, even if it later
/// times out or the process exits. Store only timestamps, never prompts or keys.
#[cfg(test)]
fn reserve_reasoning_attempt(conn: &Connection, limit: usize, now: i64) -> Result<bool> {
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let allowed = reserve_reasoning_in_transaction(&tx, limit, now)?;
    tx.commit()?;
    Ok(allowed)
}

fn reserve_reasoning_in_transaction(tx: &Transaction<'_>, limit: usize, now: i64) -> Result<bool> {
    if limit == 0 {
        return Ok(false);
    }
    const KEY: &str = "summarizer_reasoning_attempts";
    let raw: Option<String> = tx
        .query_row(
            "SELECT value FROM schema_meta WHERE key = ?1",
            [KEY],
            |row| row.get(0),
        )
        .optional()?;
    let mut attempts: Vec<i64> = raw
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?
        .unwrap_or_default();
    attempts.retain(|ts| *ts > now.saturating_sub(3600));
    if attempts.len() >= limit {
        return Ok(false);
    }
    attempts.push(now);
    db::set_meta(tx, KEY, &serde_json::to_string(&attempts)?)?;
    Ok(true)
}

/// Best-effort health-display metric only. Dispatch uses the strict atomic reservation.
pub fn calls_in_last_secs(conn: &Connection, secs: i64) -> i64 {
    let since = (Utc::now() - ChronoDuration::seconds(secs))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    conn.query_row(
        "SELECT COUNT(*) FROM summarizer_calls WHERE created_at >= ?1",
        params![since],
        |r| r.get(0),
    )
    .unwrap_or(0)
}

pub fn summarizer_health(ws: &Workspace, conn: &Connection) -> SummarizerHealth {
    let enabled = !available_routes(ws).is_empty();
    let calls_1h = calls_in_last_secs(conn, 3600);
    let backlog = db::get_meta(conn, "summarizer_backlog")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);
    let last_error_at = db::get_meta(conn, "summarizer_last_error_at").filter(|s| !s.is_empty());
    SummarizerHealth {
        enabled,
        model: ws.config.summarizer.model.clone(),
        calls_1h,
        backlog,
        last_error_at,
    }
}

fn clean_field(raw: &str, max_chars: usize) -> String {
    let collapsed: String = raw
        .replace('\r', " ")
        .replace('\n', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let trimmed = collapsed.trim().trim_matches('"').trim_matches('`').trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let cut: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{}…", cut.trim_end())
    }
}

fn truncate_input(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}

/// Redact the complete text, then shorten it. Cutting first can split a secret, or remove what shows that it's one, so
/// the rest of it is sent. Don't redact again after the cut: the result only starts the redacted text, so it has
/// nothing that was removed, and a second pass could change a marker that was cut short. Upload paths are cleaned
/// last, as before, so text that the redactor doesn't change keeps its result and hash.
fn redact_then_shorten(text: &str, max_chars: usize, scrub: &dyn Fn(&str) -> String) -> String {
    let clean = redact_before_cleanup(text, &sanitize_upload_paths_for_prompt, scrub);
    sanitize_upload_paths_for_prompt(&truncate_input(&clean, max_chars))
}

/// Redact text that `cleanup` will later remove lines from. A removed line can have the start of a secret, or split
/// one, so redacting only before or only after the cleanup can miss part of it. Do both, and compare the results line
/// by line, by position. (The same line can be in two secrets, with one found by each pass, so it isn't enough for a
/// line to be somewhere in both results.) Where they agree, returns the redacted text, not cleaned up yet. Otherwise,
/// returns only what both passes kept, already cleaned up.
///
/// `cleanup` must look at one line at a time, and never add or join lines.
fn redact_before_cleanup(text: &str, cleanup: &dyn Fn(&str) -> String, scrub: &dyn Fn(&str) -> String) -> String {
    const HIDDEN: &str = "[REDACTED:secret]";
    let before = scrub(text);
    let removed = cleanup(text);
    if removed.lines().eq(text.lines()) {
        return before; // Nothing to clean up
    }
    let after = scrub(&removed);
    if before == text && after == removed {
        return before; // Nothing to redact
    }
    let before_cleaned = cleanup(&before);
    let (original, first_pass): (Vec<&str>, Vec<&str>) = (text.lines().collect(), before.lines().collect());
    let (kept, second_pass): (Vec<&str>, Vec<&str>) = (removed.lines().collect(), after.lines().collect());
    let first_cleaned: Vec<&str> = before_cleaned.lines().collect();
    // The redactor never adds lines. So if no line count changed, each line is still in its own place.
    if first_pass.len() == original.len() && second_pass.len() == kept.len() && first_cleaned.len() == kept.len() {
        if first_cleaned == second_pass {
            return before;
        }
        return first_cleaned.iter().zip(&second_pass).map(|(a, b)| if a == b { *a } else { HIDDEN }).collect::<Vec<_>>().join("\n");
    }
    // A redaction joined lines, so the lines after it have moved. Only the lines before the first change and after the
    // last one are sure to be in the same place. Keep the ones that neither pass changed, and hide everything between.
    let (start, end) = unchanged_ends(&original, &first_pass);
    let count = |lines: &[&str]| cleanup(&lines.join("\n")).lines().count();
    let (first_start, first_end) = (count(&original[..start]), count(&original[original.len() - end..]));
    let (second_start, second_end) = unchanged_ends(&kept, &second_pass);
    let start = first_start.min(second_start).min(kept.len());
    let end = first_end.min(second_end).min(kept.len() - start);
    let mut out = kept[..start].to_vec();
    if start + end < kept.len() {
        out.push(HIDDEN);
    }
    out.extend(&kept[kept.len() - end..]);
    out.join("\n")
}

/// How many lines at the start and at the end a redaction didn't change. Both are every line if it changed nothing.
fn unchanged_ends(original: &[&str], redacted: &[&str]) -> (usize, usize) {
    if original == redacted {
        return (original.len(), original.len());
    }
    let same = |a: &mut dyn Iterator<Item = bool>| a.take_while(|same| *same).count();
    let start = same(&mut original.iter().zip(redacted).map(|(a, b)| a == b));
    let end = same(&mut original.iter().rev().zip(redacted.iter().rev()).map(|(a, b)| a == b));
    (start, end.min(original.len().min(redacted.len()) - start))
}

/// Redact text that won't be shortened by characters (item #153's screen). It uses the same shared redaction.
pub(crate) fn redact_for_prompt(text: &str, scrub: &dyn Fn(&str) -> String) -> String {
    sanitize_upload_paths_for_prompt(&redact_before_cleanup(text, &sanitize_upload_paths_for_prompt, scrub))
}

/// `strip_attachment_lines_for_summary`, with secrets redacted first.
fn redact_and_strip_attachments(text: &str, attachment_count: usize, scrub: &dyn Fn(&str) -> String) -> String {
    let strip = |s: &str| strip_attachment_lines_for_summary(s, 0);
    strip_attachment_lines_for_summary(&redact_before_cleanup(text, &strip, scrub), attachment_count)
}

/// The end of some text, without blank lines. All its lines are redacted together before any are left out, so a secret
/// that starts above the lines we keep is still found. `skip_first` leaves out a first line that may be cut off.
fn redacted_tail(
    text: &str,
    skip_first: bool,
    max_lines: usize,
    max_chars: usize,
    scrub: &dyn Fn(&str) -> String,
) -> String {
    let lines: Vec<&str> = text.lines().map(str::trim_end).filter(|l| !l.trim().is_empty()).collect();
    let skip = (skip_first && lines.len() > 1) as usize;
    let clean = redact_before_cleanup(&lines.join("\n"), &sanitize_upload_paths_for_prompt, scrub);
    let lines: Vec<&str> = clean.lines().skip(skip).collect();
    let start = lines.len().saturating_sub(max_lines);
    sanitize_upload_paths_for_prompt(&truncate_input(&lines[start..].join("\n"), max_chars))
}

fn age_secs(iso_ts: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(iso_ts)
        .ok()
        .map(|dt| (Utc::now() - dt.with_timezone(&Utc)).num_seconds().max(0))
}

/// Availability failure: safe to retry the same redacted summary on the opted-in fallback.
/// Configuration/authentication errors and invalid completions intentionally do not qualify.
#[derive(Debug)]
struct RetryableLlmError(String);
impl std::fmt::Display for RetryableLlmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for RetryableLlmError {}

fn retryable_http_status(status: u16) -> bool {
    status == 429 || (500..=599).contains(&status)
}

fn retryable_http_status_for_api(api_base: &str, status: u16) -> bool {
    // OpenRouter returns 404 when the requested model has no endpoint under
    // the configured provider/key selection. This is route availability,
    // not authorization to change that provider policy. Only try separately
    // configured fallback routes; 400/401/403/422 remain permanent.
    retryable_http_status(status) || (status == 404 && is_openrouter_api(api_base))
}

fn retryable_request_failure(api_base: &str, err: &ureq::Error) -> bool {
    match err {
        ureq::Error::Status(status, _) => retryable_http_status_for_api(api_base, *status),
        ureq::Error::Transport(transport) => matches!(
            transport.kind(),
            ureq::ErrorKind::Dns | ureq::ErrorKind::ConnectionFailed | ureq::ErrorKind::Io
        ),
    }
}

fn summary_payload(
    api_base: &str,
    model: &str,
    reasoning_effort: Option<&str>,
    system_prompt: &str,
    user_prompt: &str,
) -> serde_json::Value {
    let mut payload = serde_json::json!({
        "model": model,
        "messages": [
            { "role": "system", "content": system_prompt },
            { "role": "user", "content": user_prompt }
        ],
        "response_format": { "type": "json_object" },
        "max_tokens": 360,
        "temperature": 0.1
    });
    if is_openrouter_api(api_base) {
        if let Some(effort) = reasoning_effort {
            payload["reasoning"] = serde_json::json!({ "effort": effort, "exclude": true });
            payload["max_tokens"] = serde_json::json!(8192);
            // Reasoning models may reject temperature; omit it rather than rely on routing translation.
            payload.as_object_mut().unwrap().remove("temperature");
        } else {
            payload["reasoning"] = serde_json::json!({ "enabled": false });
        }
        // The operator configures provider/BYOK and data-policy guardrails on
        // the dedicated OpenRouter key. Do not override those preferences in
        // the request (an extra data_collection constraint can exclude the
        // operator's explicitly selected BYOK provider).
    } else if is_deepseek_api(api_base) || model.contains("deepseek") {
        payload["thinking"] = serde_json::json!({ "type": "disabled" });
    }

    payload
}

/// Call the chosen chat-completions route in JSON mode; high-effort models receive
/// a larger reasoning budget and read timeout than fast summary models.
pub fn call_fast_llm(
    api_base: &str,
    model: &str,
    api_key: &str,
    reasoning_effort: Option<&str>,
    system_prompt: &str,
    user_prompt: &str,
) -> Result<ParsedLlmSummary> {
    call_llm(api_base, model, api_key, reasoning_effort, system_prompt, user_prompt, false)?.summary
}

/// Token and cost metrics extracted from a chat-completions JSON response.
#[derive(Debug, Clone, Default)]
pub struct ChatCallUsage {
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_write_tokens: i64,
    pub output_tokens: i64,
    pub cost_usd: Option<f64>,
    pub generation_id: Option<String>,
}

/// Map a granular summarizer / utility `entity_type` into a broad UI attribution area.
pub fn map_entity_to_utility_area(entity_type: &str) -> &'static str {
    match entity_type.trim().to_ascii_lowercase().as_str() {
        "mail" | "thread" | "chat" => "mail_chat",
        "item" | "review" | "merge" | "ask" | "artifact" => "work_reviews",
        "peer" | "subagent" | "job" | "pulse" | "completion" => "status_pulse",
        "screen_check" | "screen" | "situation" => "screen_check",
        "question" | "questions" => "questions",
        "followup" | "followups" | "dependency" => "followups",
        "ocr" | "ocr_review" => "ocr_review",
        _ => "other",
    }
}

/// Human-readable label for a broad utility attribution area.
pub fn utility_area_label(area: &str) -> &'static str {
    match area {
        "mail_chat" => "Mail & Chat",
        "work_reviews" => "Work & Reviews",
        "status_pulse" => "Status & Pulse",
        "screen_check" => "Screen Checks",
        "questions" => "Quick Questions",
        "followups" => "Dep Follow-ups",
        "ocr_fallback" => "OCR Fallback",
        "ocr_review" => "OCR Reviews",
        _ => "Other",
    }
}

pub fn provider_name_for_api(api_base: &str) -> &'static str {
    if is_openrouter_api(api_base) {
        "openrouter"
    } else if is_deepseek_api(api_base) {
        "deepseek"
    } else {
        "custom"
    }
}

/// Parse token and cost usage from an OpenRouter / DeepSeek / OpenAI chat-completions JSON body.
pub fn extract_chat_usage_from_value(outer: &serde_json::Value) -> ChatCallUsage {
    let usage = outer.get("usage");
    let count = |v: Option<&serde_json::Value>| -> i64 {
        v.and_then(|x| x.as_i64())
            .filter(|n| (0..=100_000_000).contains(n))
            .unwrap_or(0)
    };
    let raw_prompt = count(usage.and_then(|u| u.get("prompt_tokens").or_else(|| u.get("input_tokens"))));
    let output_tokens = count(usage.and_then(|u| u.get("completion_tokens").or_else(|| u.get("output_tokens"))));
    let raw_cached = count(
        usage.and_then(|u| {
            u.get("prompt_cache_hit_tokens")
                .or_else(|| u.get("cache_read_tokens"))
                .or_else(|| u.get("prompt_tokens_details").and_then(|d| d.get("cached_tokens")))
        }),
    )
    .min(raw_prompt);
    let cache_write_tokens = count(usage.and_then(|u| {
        u.get("cache_write_tokens")
            .or_else(|| u.get("prompt_tokens_details").and_then(|d| d.get("cache_write_tokens")))
    }));
    let input_tokens = raw_prompt.saturating_sub(raw_cached);
    let direct_cost = usage
        .and_then(|u| u.get("cost"))
        .and_then(|c| c.as_f64())
        .filter(|c| c.is_finite() && *c > 0.0 && *c <= 1000.0);
    let upstream_cost = usage
        .and_then(|u| {
            u.get("cost_details")
                .and_then(|d| d.get("upstream_inference_cost"))
                .and_then(|c| c.as_f64())
        })
        .filter(|c| c.is_finite() && *c > 0.0 && *c <= 1000.0);
    let cost_usd = direct_cost.or(upstream_cost);
    let generation_id = outer
        .get("id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(str::to_string);
    ChatCallUsage {
        input_tokens,
        cache_read_tokens: raw_cached,
        cache_write_tokens,
        output_tokens,
        cost_usd,
        generation_id,
    }
}

/// Persist one internal utility or OpenRouter model call into `llm_utility_usage` for
/// broad-area pie attribution and 24h per-model cost/cache reporting.
#[allow(clippy::too_many_arguments)]
pub fn record_utility_usage(
    conn: &Connection,
    source: &str,
    area: &str,
    sub_kind: &str,
    api_base: &str,
    model: &str,
    usage: &ChatCallUsage,
    ok: bool,
    ref_id: Option<&str>,
    created_at_opt: Option<&str>,
) -> Result<()> {
    let via_openrouter = if is_openrouter_api(api_base) || api_base.eq_ignore_ascii_case("openrouter") {
        1i64
    } else {
        0i64
    };
    let provider = if via_openrouter == 1 {
        "openrouter"
    } else if api_base.eq_ignore_ascii_case("deepseek") || is_deepseek_api(api_base) {
        "deepseek"
    } else {
        provider_name_for_api(api_base)
    };
    let computed_cost = usage.cost_usd.unwrap_or_else(|| {
        crate::usage::token_cost_usd(
            source,
            model,
            None,
            usage.input_tokens,
            usage.cache_read_tokens,
            usage.cache_write_tokens,
            usage.output_tokens,
        )
    });
    let ts = created_at_opt
        .map(str::to_string)
        .unwrap_or_else(now_iso);
    let ref_val = ref_id.unwrap_or("");
    conn.execute(
        "INSERT OR IGNORE INTO llm_utility_usage (
            source, area, sub_kind, provider, model, via_openrouter,
            input_tokens, cache_read_tokens, cache_write_tokens, output_tokens,
            cost_usd, ok, ref_id, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            source,
            area,
            sub_kind,
            provider,
            model,
            via_openrouter,
            usage.input_tokens.max(0),
            usage.cache_read_tokens.max(0),
            usage.cache_write_tokens.max(0),
            usage.output_tokens.max(0),
            computed_cost,
            if ok { 1i64 } else { 0i64 },
            ref_val,
            ts,
        ],
    )?;
    // Opportunistic 8-day retention cleanup (fast indexed range delete).
    let prune_before = (Utc::now() - ChronoDuration::days(8))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let _ = conn.execute(
        "DELETE FROM llm_utility_usage WHERE created_at < ?1",
        params![prune_before],
    );
    Ok(())
}

/// Shared internal DeepSeek utility engine call: uses configured primary + fallback routes
/// (OpenRouter primary -> direct DeepSeek fallback), respects route cooldowns, applies
/// workspace secret redaction, disables reasoning, and attributes usage to `llm_utility_usage`.
pub fn call_utility_json_with_fallback(
    ws: &Workspace,
    conn: &Connection,
    area: &str,
    sub_kind: &str,
    system_prompt: &str,
    user_prompt: &str,
    max_tokens: u32,
    timeout_secs: u64,
) -> Result<serde_json::Value> {
    call_utility_json_with_fallback_with_model(
        ws,
        conn,
        area,
        sub_kind,
        system_prompt,
        user_prompt,
        max_tokens,
        timeout_secs,
    )
    .map(|(v, _)| v)
}

/// Same as `call_utility_json_with_fallback`, also returning the exact model identifier that succeeded.
pub fn call_utility_json_with_fallback_with_model(
    ws: &Workspace,
    conn: &Connection,
    area: &str,
    sub_kind: &str,
    system_prompt: &str,
    user_prompt: &str,
    max_tokens: u32,
    timeout_secs: u64,
) -> Result<(serde_json::Value, String)> {
    let routes = available_routes(ws);
    if routes.is_empty() {
        bail!("no DeepSeek utility LLM routes configured");
    }
    let scrub = |s: &str| sessions::redact_secrets_for_workspace(ws, s);
    let clean_sys = redact_for_prompt(system_prompt, &scrub);
    let clean_usr = redact_for_prompt(user_prompt, &scrub);

    let has_alternates = routes.len() > 1;
    let timeout = Duration::from_secs(timeout_secs.clamp(4, 30));
    let limits = HttpLimits {
        connect: Duration::from_secs(SUMMARY_CONNECT_TIMEOUT_SECS as u64).min(timeout),
        read: timeout,
        write: Duration::from_secs(SUMMARY_WRITE_TIMEOUT_SECS as u64).min(timeout),
        total: timeout,
        max_reply_bytes: Some(256 * 1024),
    };

    let mut last_err: Option<anyhow::Error> = None;
    for route in &routes {
        if route.reasoning_effort.is_some() {
            continue; // utility calls use fast non-reasoning routes
        }
        let retry_at = if has_alternates {
            db::get_meta(conn, &route.cooldown_key())
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(0)
        } else {
            0
        };
        if Utc::now().timestamp() < retry_at {
            continue;
        }
        let mut payload = serde_json::json!({
            "model": route.model,
            "messages": [
                { "role": "system", "content": clean_sys },
                { "role": "user", "content": clean_usr }
            ],
            "response_format": { "type": "json_object" },
            "max_tokens": max_tokens.clamp(64, 1024),
            "temperature": 0.1
        });
        turn_off_reasoning(route.api_base, &mut payload);
        if is_openrouter_api(route.api_base) {
            payload["usage"] = serde_json::json!({ "include": true });
        }
        match post_chat(route.api_base, &route.api_key, &payload, &limits) {
            Ok(raw) => {
                let outer: serde_json::Value = match serde_json::from_str(&raw) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = record_utility_usage(
                            conn,
                            "utility",
                            area,
                            sub_kind,
                            route.api_base,
                            route.model,
                            &ChatCallUsage::default(),
                            false,
                            None,
                            None,
                        );
                        last_err = Some(anyhow::anyhow!("invalid utility LLM HTTP JSON: {e}"));
                        continue;
                    }
                };
                let usage = extract_chat_usage_from_value(&outer);
                match llm_reply_json_from_outer(&outer) {
                    Ok(parsed) => {
                        let _ = record_utility_usage(
                            conn,
                            "utility",
                            area,
                            sub_kind,
                            route.api_base,
                            route.model,
                            &usage,
                            true,
                            None,
                            None,
                        );
                        return Ok((parsed, route.model.to_string()));
                    }
                    Err(err) => {
                        let _ = record_utility_usage(
                            conn,
                            "utility",
                            area,
                            sub_kind,
                            route.api_base,
                            route.model,
                            &usage,
                            false,
                            None,
                            None,
                        );
                        last_err = Some(err);
                        break;
                    }
                }
            }
            Err((why, err)) => {
                let _ = record_utility_usage(
                    conn,
                    "utility",
                    area,
                    sub_kind,
                    route.api_base,
                    route.model,
                    &ChatCallUsage::default(),
                    false,
                    None,
                    None,
                );
                let safe = sanitize_err(&err.to_string(), &route.api_key);
                last_err = Some(anyhow::anyhow!(safe));
                if !has_alternates || !why.can_switch(route.api_base) {
                    break;
                }
                let retry_at = Utc::now().timestamp() + 300;
                let _ = db::set_meta(conn, &route.cooldown_key(), &retry_at.to_string());
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("all DeepSeek utility routes unavailable or cooling down")))
}

/// A combined reply's two parts. One can be bad without losing the other, unless the whole reply isn't JSON.
pub struct LlmReply {
    pub summary: Result<ParsedLlmSummary>,
    /// The model's `screen` part, not checked yet.
    pub screen: Option<serde_json::Value>,
    /// Extracted token/cost usage from the raw provider JSON body (if present).
    pub usage: ChatCallUsage,
}

/// Only a combined request gets more tokens, for the screen part.
const COMBINED_MAX_TOKENS: u32 = 480;

/// The exact request body for a summary and screen check together. The screen goes last.
pub fn combined_payload(api_base: &str, model: &str, system_prompt: &str, user_prompt: &str, screen: &str) -> serde_json::Value {
    let (system, user) = combined_prompts(system_prompt, user_prompt, screen);
    let mut payload = summary_payload(api_base, model, None, &system, &user);
    payload["max_tokens"] = serde_json::json!(COMBINED_MAX_TOKENS);
    payload
}

fn combined_prompts(system_prompt: &str, user_prompt: &str, screen: &str) -> (String, String) {
    (format!("{system_prompt}\n\n{}", situations::SCREEN_PROMPT),
        format!("{user_prompt}\n\n{}\n{screen}", situations::SCREEN_HEADING))
}

fn call_llm(
    api_base: &str,
    model: &str,
    api_key: &str,
    reasoning_effort: Option<&str>,
    system_prompt: &str,
    user_prompt: &str,
    combined: bool,
) -> Result<LlmReply> {
    let mut payload = summary_payload(
        api_base,
        model,
        reasoning_effort,
        system_prompt,
        user_prompt,
    );
    if combined {
        payload["max_tokens"] = serde_json::json!(COMBINED_MAX_TOKENS);
    }
    let read_secs = if reasoning_effort.is_some() { SUMMARY_REASONING_READ_TIMEOUT_SECS } else { SUMMARY_FAST_READ_TIMEOUT_SECS };
    let limits = HttpLimits {
        connect: Duration::from_secs(SUMMARY_CONNECT_TIMEOUT_SECS as u64),
        read: Duration::from_secs(read_secs as u64),
        write: Duration::from_secs(SUMMARY_WRITE_TIMEOUT_SECS as u64),
        total: Duration::from_secs((SUMMARY_CONNECT_TIMEOUT_SECS + SUMMARY_WRITE_TIMEOUT_SECS + read_secs) as u64),
        max_reply_bytes: None,
    };
    parse_llm_reply(&post_chat(api_base, api_key, &payload, &limits).map_err(|(_, e)| e)?)
}

/// Why a request failed. It never has any of the provider's text, so a quick question can use and log it (item #165).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallFailure {
    /// A DNS or connection failure, or a timeout.
    NoReply,
    CutOff,
    /// Any status that isn't 200.
    Status(u16),
    NotText,
    Other,
}

impl CallFailure {
    /// The provider failed, rather than refusing this request, so a quick question's fallback may work.
    pub(crate) fn can_switch(self, api_base: &str) -> bool {
        match self {
            Self::NoReply | Self::CutOff | Self::NotText => true,
            Self::Status(status) => matches!(status, 401 | 402 | 408) || retryable_http_status_for_api(api_base, status),
            Self::Other => false,
        }
    }
}

impl std::fmt::Display for CallFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoReply => f.write_str("no reply"),
            Self::CutOff => f.write_str("the reply was cut off"),
            Self::Status(status) => write!(f, "HTTP {status}"),
            Self::NotText => f.write_str("the reply wasn't JSON"),
            Self::Other => f.write_str("the request failed"),
        }
    }
}
impl std::error::Error for CallFailure {}

/// The limits for one chat-completions request.
pub(crate) struct HttpLimits {
    connect: Duration,
    read: Duration,
    write: Duration,
    total: Duration,
    /// None keeps ureq's own limit.
    max_reply_bytes: Option<u64>,
}

impl HttpLimits {
    /// A quick question's call (item #165) takes at most `total`.
    pub(crate) fn for_question(total: Duration, max_reply_bytes: u64) -> Self {
        let connect = Duration::from_secs(SUMMARY_CONNECT_TIMEOUT_SECS as u64).min(total);
        HttpLimits { connect, read: total, write: total, total, max_reply_bytes: Some(max_reply_bytes) }
    }
}

/// Send one chat-completions request, with no retry, and return its raw reply. Summaries, screen checks and quick
/// questions share only this. Summaries and screen checks only use the second part of an error.
pub(crate) fn post_chat(
    api_base: &str,
    api_key: &str,
    payload: &serde_json::Value,
    limits: &HttpLimits,
) -> std::result::Result<String, (CallFailure, anyhow::Error)> {
    let url = format!("{}/chat/completions", api_base.trim_end_matches('/'));
    let agent = ureq::AgentBuilder::new()
        .redirects(0)
        .timeout_connect(limits.connect)
        .timeout_read(limits.read)
        .timeout_write(limits.write)
        .timeout(limits.total)
        .build();

    let resp = agent
        .post(&url)
        .set("Authorization", &format!("Bearer {api_key}"))
        .set("Content-Type", "application/json")
        .send_string(&payload.to_string())
        .map_err(|e| {
            let message = format!(
                "LLM summarizer request failed ({url}): {}",
                sanitize_err(&e.to_string(), api_key)
            );
            let retryable = retryable_request_failure(api_base, &e);
            let why = match e {
                ureq::Error::Status(status, _) => CallFailure::Status(status),
                _ if retryable => CallFailure::NoReply,
                _ => CallFailure::Other,
            };
            if retryable {
                (why, anyhow::Error::new(RetryableLlmError(message)))
            } else {
                (why, anyhow::anyhow!(message))
            }
        })?;

    let cut_off = |e: std::io::Error| {
        let message = sanitize_err(&e.to_string(), api_key);
        let error = if matches!(
            e.kind(),
            std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::WouldBlock
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::UnexpectedEof
        ) {
            anyhow::Error::new(RetryableLlmError(message))
        } else {
            anyhow::anyhow!(message)
        };
        (CallFailure::CutOff, error)
    };
    let Some(max) = limits.max_reply_bytes else {
        return resp.into_string().map_err(cut_off);
    };
    if resp.status() != 200 {
        return Err((CallFailure::Status(resp.status()), anyhow::anyhow!("the status isn't 200")));
    }
    let mut body = Vec::new();
    resp.into_reader().take(max + 1).read_to_end(&mut body).map_err(cut_off)?;
    if body.len() as u64 > max {
        return Err((CallFailure::Other, anyhow::anyhow!("the reply is too long")));
    }
    String::from_utf8(body).map_err(|_| (CallFailure::NotText, anyhow::anyhow!("the reply isn't text")))
}

/// Turn off reasoning for a quick question's route (item #165), the same way as for fast summaries.
pub(crate) fn turn_off_reasoning(api_base: &str, payload: &mut serde_json::Value) {
    if is_openrouter_api(api_base) {
        payload["reasoning"] = serde_json::json!({ "enabled": false });
    } else {
        payload["thinking"] = serde_json::json!({ "type": "disabled" });
    }
}

fn sanitize_err(err: &str, api_key: &str) -> String {
    if api_key.is_empty() {
        err.to_string()
    } else {
        err.replace(api_key, "[REDACTED]")
    }
}

pub fn parse_llm_json_response(raw_http_body: &str) -> Result<(String, String)> {
    let parsed = parse_llm_json_response_v2(raw_http_body)?;
    Ok((parsed.short_title, parsed.summary))
}

pub fn parse_llm_json_response_v2(raw_http_body: &str) -> Result<ParsedLlmSummary> {
    parse_llm_reply(raw_http_body)?.summary
}

/// Fails only if the reply has no JSON. Otherwise, each part is read on its own.
pub fn parse_llm_reply(raw_http_body: &str) -> Result<LlmReply> {
    let outer: serde_json::Value =
        serde_json::from_str(raw_http_body).context("invalid LLM HTTP JSON")?;
    let usage = extract_chat_usage_from_value(&outer);
    let parsed = llm_reply_json_from_outer(&outer)?;
    Ok(LlmReply {
        summary: summary_from_json(&parsed),
        screen: parsed.get("screen").cloned(),
        usage,
    })
}

fn llm_reply_json_from_outer(outer: &serde_json::Value) -> Result<serde_json::Value> {
    let content = outer
        .get("choices")
        .and_then(|c| c.as_array())
        .and_then(|a| a.first())
        .and_then(|c| c.get("message"))
        .and_then(|m| m.get("content"))
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .trim();
    if content.is_empty() {
        bail!("LLM returned empty message content");
    }
    let stripped = content
        .strip_prefix("```json")
        .or_else(|| content.strip_prefix("```"))
        .unwrap_or(content)
        .strip_suffix("```")
        .unwrap_or(content)
        .trim();
    serde_json::from_str(stripped)
        .with_context(|| format!("LLM content was not valid JSON ({} bytes)", stripped.len()))
}

fn summary_from_json(parsed: &serde_json::Value) -> Result<ParsedLlmSummary> {
    let short_title = parsed
        .get("short_title")
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow::anyhow!("missing short_title in LLM JSON"))?;
    let summary = parsed
        .get("summary")
        .and_then(|x| x.as_str())
        .map(str::trim)
        .unwrap_or("");
    let bullets: Vec<String> = parsed
        .get("bullets")
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .take(5)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let raw_tags: Vec<String> = parsed
        .get("tags")
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let tags = normalize_tags(&raw_tags);
    let verdict = parsed
        .get("verdict")
        .and_then(|x| x.as_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| {
            matches!(
                s.as_str(),
                "approved" | "changes_requested" | "commented" | "waived" | "pending"
            )
        });
    let next = parsed
        .get("next")
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok(ParsedLlmSummary {
        short_title: short_title.to_string(),
        summary: summary.to_string(),
        verdict,
        bullets,
        tags,
        next,
    })
}

const SYS_ENTITY_PROMPT: &str = r#"You condense developer swarm telemetry into crisp UI labels for a mobile dashboard.
Return ONLY valid JSON: {"short_title":"...","summary":"...","tags":["..."],"next":"..."}
Rules:
- short_title: 2-6 plain words (<= 44 chars), scannable, preserves key codes like F1/E2/M0/#2942 if central, drops prompt boilerplate like "You are a...".
- summary: 1 crisp plain-English sentence (<= 160 chars) describing what it is, where it stands, or the verdict. No markdown fences or filler.
- tags: 3 to 5 short lowercase topical keywords (e.g. ["kv-cache","mla","hy4","smem"]).
- next: optional short next step (<= 90 chars) when there is a concrete next action; omit or empty string if done/none."#;

const SYS_REVIEW_PROMPT: &str = r#"You distill a code/design review report into a plain-English mobile summary card.
Return ONLY valid JSON: {"short_title":"...","summary":"...","verdict":"approved|changes_requested|commented|waived|pending","bullets":["...","...","..."],"tags":["..."],"next":"..."}
Rules:
- short_title: 3-6 words (<= 48 chars), e.g. "Changes requested: 3 security blockers".
- summary: 1 crisp plain-English sentence (<= 180 chars) stating the verdict and core risk/outcome without [BLOCKER]/[IMPORTANT]/[NIT] tags.
- verdict: one of "approved", "changes_requested", "commented", "waived", or "pending".
- bullets: 3 to 5 concise plain-English bullets (<= 160 chars each) distilling the key findings so an operator can grasp the review without reading raw diffs.
- tags: 3 to 5 short lowercase topical keywords (e.g. ["auth","cors","fts5","redaction"]).
- next: 1 short concrete next action (<= 90 chars)."#;

const SYS_ARTIFACT_PROMPT: &str = r#"You distill an engineering report, RFC, benchmark note, or brief into a plain-English mobile summary card.
Return ONLY valid JSON: {"short_title":"...","summary":"...","bullets":["...","...","..."],"tags":["..."],"next":"..."}
Rules:
- short_title: 3-6 words (<= 48 chars) naming the document's main topic/outcome.
- summary: 1 crisp plain-English sentence (<= 180 chars) giving the bottom line.
- bullets: 3 to 5 concise plain-English bullets (<= 130 chars each) capturing the key findings, numbers, decisions, or risks.
- tags: 3 to 5 short lowercase topical keywords (e.g. ["kv-cache","mla","hy4","smem"]).
- next: optional short next step (<= 90 chars) if an action is implied; omit if informational."#;

const SYS_PULSE_PROMPT: &str = r#"You write a live executive Mission Control pulse for a multi-agent engineering cluster.
Return ONLY valid JSON: {"short_title":"...","summary":"...","next":"..."}
Rules:
- short_title: 3-6 words headline (<= 44 chars), e.g. "F1 Gate & ERNIE RFC Active" or "GPUs Saturated on M0/BF16".
- summary: 1-2 crisp sentences (<= 200 chars) summarizing what the coordinators, active jobs, and GPUs are accomplishing right now in plain English.
- next: optional concise next milestone or blocker (<= 90 chars)."#;

const SYS_COMPLETION_PROMPT: &str = r#"You write one ticker line for a phone dashboard about the latest change to one thing (a work item, a merge or a milestone) in a multi-agent engineering swarm.
Return ONLY valid JSON: {"short_title":"...","summary":"..."}
Rules:
- summary: one line in two parts, "Title: detail". Example: "Mail unread fix: chat read marks now count for mail sent to you".
- Title: 2 to 5 plain words that name the piece of work clearly, as a person would call it. Then a colon and one space.
- Detail: a short sentence fragment with the concrete thing to know. No full stop at the end.
- The whole line is at most 100 characters. Use exactly one ": ", between the title and the detail.
- Detail if it succeeded: what it delivers, proves or unblocks. If a merge landed: what landed. If it failed or was rejected: what went wrong and what it holds up. If it was stopped or cancelled: why, when known.
- Detail if it is a new work item: what it is for. It has no outcome yet, so do not invent one.
- Detail if a work item became blocked: what it is waiting on.
- Detail if a milestone closed: that is a release. What shipped.
- Do not repeat the kind, the number or the status word, in the title or the detail; a chip beside the line already shows them. No markdown, no quotes.
- short_title: the same title as in the summary, without the colon."#;

fn path_has_operator_uploads_component(path: &Path) -> bool {
    path.components().any(|c| match c {
        std::path::Component::Normal(seg) => {
            seg.to_string_lossy().eq_ignore_ascii_case("operator-uploads")
        }
        _ => false,
    })
}

/// Extensions whose files are binary whatever is in them: never read as text for a summary or for the page.
pub fn is_binary_artifact_ext(path: &Path) -> bool {
    is_binary_upload_ext(path) || crate::media::media_type_for_path(path).is_some()
}

/// Whether the file's head is binary (#1643): a NUL byte in its first few KiB. A file that cannot be read is not.
fn file_head_is_binary(path: &Path) -> bool {
    let mut head = Vec::new();
    File::open(path)
        .and_then(|f| f.take(crate::media::BINARY_SNIFF_BYTES as u64).read_to_end(&mut head))
        .is_ok_and(|_| crate::media::looks_binary(&head))
}

/// #1643: a stored summary of a video or audio file was written from its bytes read as text. Rows that an author
/// wrote are added after this and stay.
fn drop_media_artifact_rows(map: &mut BTreeMap<String, BTreeMap<String, LlmSummary>>) {
    if let Some(rows) = map.get_mut("artifact") {
        rows.retain(|id, _| crate::media::media_type_for_path(Path::new(id)).is_none());
    }
}

/// Deletes what is stored, queued and waiting for a retry for an artifact that must have no model-written summary (#1643).
fn forget_artifact_summary(conn: &Connection, rel: &str) {
    for table in ["llm_summaries", "summary_requests", "summarizer_retries"] {
        let _ = conn.execute(&format!("DELETE FROM {table} WHERE entity_type='artifact' AND entity_id=?1"), params![rel]);
    }
}

/// The summary of a video or audio artifact (#1643), or (`mt` absent) of another binary file: what the file is, from
/// its name, size and container header. Nothing of it is sent to a model.
fn local_summary_for_file(rel: &str, resolved: &Path, mt: Option<&crate::media::MediaType>) -> LlmSummary {
    let meta = std::fs::metadata(resolved).ok();
    let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
    let at = meta
        .and_then(|m| m.modified().ok())
        .map(|t| chrono::DateTime::<Utc>::from(t).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(now_iso);
    let name = Path::new(rel).file_name().and_then(|n| n.to_str()).unwrap_or(rel);
    LlmSummary {
        entity_type: "artifact".to_string(),
        entity_id: rel.to_string(),
        short_title: name.chars().take(64).collect(),
        summary: match mt {
            Some(mt) => crate::media::describe(mt, size, &crate::media::probe_path(resolved)),
            None => format!("Binary file, {}", crate::artifact::format_human_bytes(size)),
        },
        source_hash: String::new(),
        generated_at: at.clone(),
        model: "local".to_string(),
        updated_at: at,
        stale: false,
        bullets: Vec::new(),
        tags: mt.map(|mt| vec![mt.kind.as_str().to_string()]).unwrap_or_default(),
        verdict: None,
        next: None,
        source: Some("local".to_string()),
    }
}

fn is_binary_upload_ext(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(|e| {
            matches!(
                e.to_ascii_lowercase().as_str(),
                "png" | "jpg" | "jpeg" | "webp" | "gif" | "pdf" | "zip" | "gz" | "tgz"
            )
        })
        .unwrap_or(false)
}

/// Canonical exclusion check: returns `true` if `path` (raw or after resolving symlinks)
/// lives inside any `operator-uploads` directory (Review #85 I4 / §9.7).
pub fn is_operator_upload_path(ws: &Workspace, path: &Path) -> bool {
    if path_has_operator_uploads_component(path) {
        return true;
    }
    let resolved = if path.is_absolute() {
        path.to_path_buf()
    } else if path.starts_with("data") {
        ws.work_dir.join(path)
    } else {
        ws.data_dir.join(path)
    };
    if path_has_operator_uploads_component(&resolved) {
        return true;
    }
    if let Ok(canon) = resolved.canonicalize() {
        if path_has_operator_uploads_component(&canon) {
            return true;
        }
    }
    if let Ok(canon) = path.canonicalize() {
        if path_has_operator_uploads_component(&canon) {
            return true;
        }
    }
    false
}

/// Strip `Attachment:` delivery lines and redact any inline `operator-uploads/...` path strings
/// from text before sending to external LLMs (DeepSeek) (Review #85 I4 / §9.7).
pub fn sanitize_upload_paths_for_prompt(text: &str) -> String {
    let mut out_lines = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("Attachment:") {
            continue;
        }
        if line.to_ascii_lowercase().contains("operator-uploads") {
            let sanitized_line = line
                .split_whitespace()
                .map(|tok| {
                    if tok.to_ascii_lowercase().contains("operator-uploads") {
                        "[operator-upload-redacted]"
                    } else {
                        tok
                    }
                })
                .collect::<Vec<_>>()
                .join(" ");
            out_lines.push(sanitized_line);
        } else {
            out_lines.push(line.to_string());
        }
    }
    out_lines
        .into_iter()
        .map(|l| crate::ocr::strip_private_ocr_diag_refs(&l))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Bounded tail reader using `SeekFrom::End` (`I1`): never reads multi-GB logs into memory
/// and never reads files inside `operator-uploads/` (§9.7).
fn read_tail_lines(
    ws: &Workspace,
    path: &Path,
    max_lines: usize,
    max_chars: usize,
    scrub: &dyn Fn(&str) -> String,
) -> Option<String> {
    if is_operator_upload_path(ws, path)
        || is_binary_upload_ext(path)
        || crate::ocr::is_private_ocr_diag_path(ws, path)
    {
        return None;
    }
    let mut f = File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    if len == 0 {
        return None;
    }
    let start_pos = if len > TAIL_READ_MAX_BYTES as u64 {
        len - TAIL_READ_MAX_BYTES as u64
    } else {
        0
    };
    f.seek(SeekFrom::Start(start_pos)).ok()?;
    let mut buf = Vec::with_capacity((len - start_pos).min(TAIL_READ_MAX_BYTES as u64) as usize);
    f.read_to_end(&mut buf).ok()?;
    let raw = String::from_utf8_lossy(&buf);
    if raw.trim().is_empty() {
        return None;
    }
    // Leave out a first line that may be cut off
    Some(redacted_tail(&raw, start_pos > 0, max_lines, max_chars, scrub))
}

fn read_bounded_head(
    ws: &Workspace,
    path: &Path,
    max_bytes: usize,
    max_chars: usize,
    scrub: &dyn Fn(&str) -> String,
) -> Option<String> {
    if is_operator_upload_path(ws, path)
        || is_binary_artifact_ext(path)
        || crate::ocr::is_private_ocr_diag_path(ws, path)
    {
        return None;
    }
    let mut f = File::open(path).ok()?;
    let mut buf = vec![0u8; max_bytes];
    let n = f.read(&mut buf).ok()?;
    buf.truncate(n);
    let more = f.metadata().ok()?.len() > n as u64;
    let raw = String::from_utf8_lossy(&buf);
    let mut clean = redact_before_cleanup(&raw, &sanitize_upload_paths_for_prompt, scrub);
    // If the read ended inside a line, always leave that line out, even if the redactor changed nothing. Some secrets
    // are only recognised by what comes later (a JWT's second dot, or the @ after a password in a URL), so a long one
    // can start well before the character limit and not be found.
    if more && !buf.ends_with(b"\n") {
        clean.truncate(clean.rfind('\n').unwrap_or(0));
    }
    Some(sanitize_upload_paths_for_prompt(&truncate_input(&clean, max_chars)))
}

fn read_report_head(
    ws: &Workspace,
    rel_or_abs: &str,
    max_chars: usize,
    scrub: &dyn Fn(&str) -> String,
) -> Option<String> {
    if crate::ocr::is_private_ocr_diag_rel(rel_or_abs) {
        return None;
    }
    let p = Path::new(rel_or_abs);
    if is_operator_upload_path(ws, p) || is_binary_artifact_ext(p) || crate::ocr::is_private_ocr_diag_path(ws, p) {
        return None;
    }
    let candidate = if p.is_absolute() {
        p.to_path_buf()
    } else if rel_or_abs.starts_with("data/") {
        ws.work_dir.join(rel_or_abs)
    } else {
        ws.data_dir.join(rel_or_abs)
    };
    if is_operator_upload_path(ws, &candidate)
        || is_binary_artifact_ext(&candidate)
        || crate::ocr::is_private_ocr_diag_path(ws, &candidate)
    {
        return None;
    }
    read_bounded_head(ws, &candidate, ARTIFACT_READ_MAX_BYTES, max_chars, scrub)
}

/// Safely resolve an artifact path strictly under `ws.data_dir` (blocks `..`, leading `/`, and symlinks outside `data_dir`).
pub fn resolve_safe_artifact_path(ws: &Workspace, rel: &str) -> Option<PathBuf> {
    let clean = rel.trim();
    if clean.is_empty()
        || clean.contains("..")
        || clean.starts_with('/')
        || crate::ocr::is_private_ocr_diag_rel(clean)
        || crate::jobs::is_raw_job_file_rel(clean)
    {
        return None;
    }
    let candidate = if clean.starts_with("data/") {
        ws.work_dir.join(clean)
    } else {
        ws.data_dir.join(clean)
    };
    let base = ws.data_dir.canonicalize().ok()?;
    let resolved = candidate.canonicalize().ok()?;
    if crate::ocr::is_private_ocr_diag_path(ws, &resolved) || crate::jobs::is_raw_job_file_path(ws, &resolved) {
        return None;
    }
    if resolved.starts_with(&base) && resolved.is_file() {
        Some(resolved)
    } else {
        None
    }
}

/// Strip `Attachment: ...` delivery lines and any `/operator-uploads/` host paths before
/// sending chat/mail text to DeepSeek or rendering previews (§9.7).
pub fn strip_attachment_lines_for_summary(text: &str, attachment_count: usize) -> String {
    let kept: Vec<&str> = text
        .lines()
        .filter(|line| {
            let t = line.trim();
            !t.starts_with("Attachment:") && !t.contains("operator-uploads/")
        })
        .collect();
    let joined = kept.join("\n").trim().to_string();
    if joined.is_empty() && attachment_count > 0 {
        if attachment_count == 1 {
            "[1 attachment]".to_string()
        } else {
            format!("[{attachment_count} attachments]")
        }
    } else {
        joined
    }
}

fn is_operator_upload_artifact(art: &crate::models::ArtifactRecord) -> bool {
    art.category.is_some()
        || matches!(art.kind.as_str(), "image" | "file")
        || art.rel_path.contains("operator-uploads/")
}

fn local_summary_for_upload_artifact(art: &crate::models::ArtifactRecord) -> LlmSummary {
    let cat = art.category.as_deref().unwrap_or(art.kind.as_str());
    let name = art
        .original_name
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("attachment");
    let size_str = crate::artifact::format_human_bytes(
        art.bytes.unwrap_or_else(|| art.size_bytes.max(0) as u64),
    );
    let summary = if cat == "image" {
        if let (Some(w), Some(h)) = (art.width, art.height) {
            format!("Screenshot ({w}x{h}, {size_str}): {name}")
        } else {
            format!("Screenshot ({size_str}): {name}")
        }
    } else {
        format!("Uploaded {cat} file ({size_str}): {name}")
    };
    LlmSummary {
        entity_type: "artifact".to_string(),
        entity_id: art.rel_path.clone(),
        short_title: name.chars().take(64).collect(),
        summary,
        source_hash: art.sha256.clone().unwrap_or_default(),
        generated_at: art.created_at.clone(),
        model: "local".to_string(),
        updated_at: art.created_at.clone(),
        stale: false,
        bullets: Vec::new(),
        tags: vec![cat.to_string()],
        verdict: None,
        next: None,
        source: Some("local".to_string()),
    }
}

fn build_artifact_job(ws: &Workspace, rel: &str) -> Option<PendingSummaryJob> {
    // §9.7 / §7.3(b): Never send operator upload bytes, symlinks into operator-uploads/,
    // private/legacy OCR diagnostics, raw job files (#123), or binary files to external summary providers!
    let rel_path = Path::new(rel);
    if is_operator_upload_path(ws, rel_path)
        || is_binary_upload_ext(rel_path)
        || crate::ocr::is_private_ocr_diag_rel(rel)
        || crate::ocr::is_private_ocr_diag_path(ws, rel_path)
        || crate::jobs::is_raw_job_file_rel(rel)
    {
        return None;
    }
    if crate::media::media_type_for_path(rel_path).is_some() {
        return None;
    }
    let resolved = resolve_safe_artifact_path(ws, rel)?;
    if is_operator_upload_path(ws, &resolved)
        || is_binary_artifact_ext(&resolved)
        || crate::ocr::is_private_ocr_diag_path(ws, &resolved)
        || crate::jobs::is_raw_job_file_path(ws, &resolved)
        || file_head_is_binary(&resolved)
    {
        return None;
    }
    let redacted = read_bounded_head(ws, &resolved, ARTIFACT_READ_MAX_BYTES, 4_000, &|s| {
        sessions::redact_secrets_for_workspace(ws, s)
    })?;
    let h = content_hash(&format!("artifact|{rel}|{redacted}"));
    Some(PendingSummaryJob {
        priority: 0,
        entity_type: "artifact".into(),
        entity_id: rel.to_string(),
        source_hash: h,
        source_label: "artifact document".into(),
        system_prompt: SYS_ARTIFACT_PROMPT.into(),
        user_prompt: format!(
            "Summarize this engineering artifact for a mobile card:\nPath: {}\nContent:\n{redacted}",
            sessions::redact_secrets_for_workspace(ws, rel)
        ),
    })
}

/// Handle `GET /api/summary?kind=<kind>&id=<id>` (Batch 1 lazy artifact & rich review summaries).
pub fn lookup_or_request_summary(
    ws: &Workspace,
    conn: &Connection,
    kind: &str,
    id: &str,
) -> Result<SummaryLookupOutcome> {
    let kind_clean = kind.trim();
    let id_clean = id.trim();
    if id_clean.is_empty() {
        return Ok(SummaryLookupOutcome::BadRequest("missing ?id= parameter".into()));
    }
    if !matches!(
        kind_clean,
        "item" | "peer" | "job" | "review" | "thread" | "artifact" | "completion"
    ) {
        return Ok(SummaryLookupOutcome::BadRequest(format!(
            "unsupported summary kind '{kind_clean}' (expected item|peer|job|review|thread|artifact|completion)"
        )));
    }

    // Validate that the requested entity actually exists (return 404 on unknown or out-of-tree paths!)
    let current_hash: Option<String> = match kind_clean {
        "artifact" => {
            // §9.3: First-class link artifacts carry author-provided summaries; return immediately
            // with source="author" / model="author" (redacted, Review #43 N3) and NEVER enqueue summary_requests.
            if let Ok(Some(art)) = crate::artifact::get_artifact_by_rel_path(conn, id_clean) {
                if art.url.is_some() || art.author_summary.is_some() {
                    let literals = sessions::collect_known_secret_literals(ws);
                    return Ok(SummaryLookupOutcome::Ready(
                        author_summary_from_artifact_redacted(&art, &literals),
                    ));
                }
            }
            // #1643: a video or audio file gets a line of facts, at once and from this machine only. What was
            // stored for it before was written from its bytes read as text, and goes.
            if let Some(resolved) = resolve_safe_artifact_path(ws, id_clean) {
                let named = crate::media::media_type_for_path(Path::new(id_clean));
                if let Some(mt) = crate::media::media_type_for_path(&resolved).or(named) {
                    forget_artifact_summary(conn, id_clean);
                    return Ok(SummaryLookupOutcome::Ready(local_summary_for_file(id_clean, &resolved, Some(&mt))));
                }
            }
            if let Ok(Some(art)) = crate::artifact::get_artifact_by_rel_path(conn, id_clean) {
                if is_operator_upload_artifact(&art) {
                    return Ok(SummaryLookupOutcome::Ready(
                        local_summary_for_upload_artifact(&art),
                    ));
                }
            }
            let Some(job) = build_artifact_job(ws, id_clean) else {
                // Nothing here may be summarized by a model (binary, private or gone), so nothing stays stored.
                forget_artifact_summary(conn, id_clean);
                // A file that turned out to be binary by its bytes (not by its name) gets a line of facts, like media.
                if let Some(resolved) = resolve_safe_artifact_path(ws, id_clean) {
                    if !is_operator_upload_path(ws, &resolved) && !is_binary_artifact_ext(&resolved) && file_head_is_binary(&resolved) {
                        return Ok(SummaryLookupOutcome::Ready(local_summary_for_file(id_clean, &resolved, None)));
                    }
                }
                return Ok(SummaryLookupOutcome::NotFound(format!(
                    "artifact '{id_clean}' not found"
                )));
            };
            Some(job.source_hash)
        }
        "peer" => {
            if !ws.config.peers.contains_key(id_clean) {
                return Ok(SummaryLookupOutcome::NotFound(format!(
                    "peer '{id_clean}' not found"
                )));
            }
            None
        }
        "item" => {
            let Ok(iid) = id_clean.parse::<i64>() else {
                return Ok(SummaryLookupOutcome::BadRequest("invalid integer item id".into()));
            };
            let exists: i64 = conn
                .query_row("SELECT COUNT(*) FROM items WHERE id = ?1", params![iid], |r| r.get(0))
                .unwrap_or(0);
            if exists == 0 {
                return Ok(SummaryLookupOutcome::NotFound(format!("item #{iid} not found")));
            }
            None
        }
        "job" => {
            let Ok(jid) = id_clean.parse::<i64>() else {
                return Ok(SummaryLookupOutcome::BadRequest("invalid integer job id".into()));
            };
            let exists: i64 = conn
                .query_row("SELECT COUNT(*) FROM jobs WHERE id = ?1", params![jid], |r| r.get(0))
                .unwrap_or(0);
            if exists == 0 {
                return Ok(SummaryLookupOutcome::NotFound(format!("job #{jid} not found")));
            }
            None
        }
        "review" => {
            let Ok(rid) = id_clean.parse::<i64>() else {
                return Ok(SummaryLookupOutcome::BadRequest("invalid integer review id".into()));
            };
            let exists: i64 = conn
                .query_row("SELECT COUNT(*) FROM reviews WHERE id = ?1", params![rid], |r| r.get(0))
                .unwrap_or(0);
            if exists == 0 {
                return Ok(SummaryLookupOutcome::NotFound(format!("review #{rid} not found")));
            }
            None
        }
        "completion" => {
            // `item:N`, `merge:N` or `milestone:N`, and only while it has a row: one line is written per change.
            match crate::completions::lookup(conn, id_clean)? {
                Some(c) => Some(c.source_hash()),
                None => {
                    return Ok(SummaryLookupOutcome::NotFound(format!(
                        "completion '{id_clean}' not found"
                    )))
                }
            }
        }
        "thread" => {
            let exists: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE thread_id = ?1",
                    params![id_clean],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            if exists == 0 {
                return Ok(SummaryLookupOutcome::NotFound(format!(
                    "thread '{id_clean}' not found"
                )));
            }
            None
        }
        _ => unreachable!(),
    };

    if let Some(existing) = get_summary(conn, kind_clean, id_clean)? {
        let hash_matches = current_hash
            .as_deref()
            .map(|h| existing.source_hash == h)
            .unwrap_or(!existing.stale);
        if hash_matches {
            return Ok(SummaryLookupOutcome::Ready(existing));
        }
        let _ = mark_summary_stale(conn, kind_clean, id_clean, true);
    }

    if !available_routes(ws).is_empty() {
        enqueue_summary_request_for_hash(conn, kind_clean, id_clean, current_hash.as_deref())?;
        if kind_clean == "completion" {
            crate::completions::cap_requests(conn)?;
        }
        Ok(SummaryLookupOutcome::Pending {
            kind: kind_clean.to_string(),
            id: id_clean.to_string(),
            last_failure_at: pending_failure_at(conn, kind_clean, id_clean, current_hash.as_deref())?,
        })
    } else {
        Ok(SummaryLookupOutcome::Disabled {
            kind: kind_clean.to_string(),
            id: id_clean.to_string(),
        })
    }
}

const ITEM_COMMENT_AUTHOR_MAX_CHARS: usize = 40;
const ITEM_COMMENT_BODY_MAX_CHARS: usize = 240;
const ITEM_COMMENT_MAX_PER_ITEM: usize = 3;

/// Fetch up to the latest 3 usable comments per item in one SQL pass, stopping as soon as every
/// requested item reaches the cap and returning each item's comments in chronological order.
/// Propagates prepare/query/decode errors so callers can fail closed instead of replacing valid
/// cached summaries with partial comment data.
fn fetch_recent_item_comments(
    conn: &Connection,
    item_ids: &[i64],
    scrub: &dyn Fn(&str) -> String,
    redact: &dyn Fn(&str) -> String,
) -> Result<BTreeMap<i64, Vec<String>>> {
    let mut by_item: BTreeMap<i64, Vec<String>> = BTreeMap::new();
    let unique_ids: Vec<i64> = item_ids
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    if unique_ids.is_empty() {
        return Ok(by_item);
    }
    let placeholders = (1..=unique_ids.len())
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT item_id, author, body FROM item_comments WHERE item_id IN ({placeholders}) ORDER BY id DESC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(unique_ids.iter().copied()))?;
    let mut remaining = unique_ids.len();
    while let Some(row) = rows.next()? {
        let item_id: i64 = row.get(0)?;
        let entry = by_item.entry(item_id).or_default();
        if entry.len() >= ITEM_COMMENT_MAX_PER_ITEM {
            continue;
        }
        let raw_author: String = row.get(1)?;
        let raw_body: String = row.get(2)?;
        let clean_body = redact_and_strip_attachments(&raw_body, 0, scrub);
        let red_body = redact(&clean_body);
        let compact_body: String = red_body.split_whitespace().collect::<Vec<_>>().join(" ");
        if compact_body.is_empty() {
            continue;
        }
        let snippet = truncate_input(&compact_body, ITEM_COMMENT_BODY_MAX_CHARS);
        let red_author = redact(&raw_author);
        let compact_author: String = red_author.split_whitespace().collect::<Vec<_>>().join(" ");
        let bounded_author = if compact_author.is_empty() {
            "unknown".to_string()
        } else {
            truncate_input(&compact_author, ITEM_COMMENT_AUTHOR_MAX_CHARS)
        };
        entry.push(format!("{bounded_author}: {snippet}"));
        if entry.len() == ITEM_COMMENT_MAX_PER_ITEM {
            remaining -= 1;
            if remaining == 0 {
                break;
            }
        }
    }
    for comments in by_item.values_mut() {
        comments.reverse();
    }
    Ok(by_item)
}

/// Collect ALL pending summarization jobs across all entity types, ordered by priority:
///   0: explicit on-demand `summary_requests` (artifacts/reviews, ticker lines), open asks & failed/stopped jobs
///   1: peers
///   2: reviews, merges, enriched items, subagents, running/succeeded jobs, chat, threads, mail, pulse
/// ALL inputs are redacted with `sessions::redact_secrets_for_workspace` (`I1`) before hashing or sending!
pub fn collect_all_pending_jobs(
    ws: &Workspace,
    conn: &Connection,
    existing: &BTreeMap<String, BTreeMap<String, LlmSummary>>,
    include_pulse: bool,
) -> Result<Vec<PendingSummaryJob>> {
    let literals = sessions::collect_known_secret_literals(ws);
    let scrub = |s: &str| sessions::redact_secrets_with_literals(s, &literals);
    let redact = |s: &str| sanitize_upload_paths_for_prompt(&scrub(s));
    let shorten = |s: &str, max_chars: usize| redact_then_shorten(s, max_chars, &scrub);

    let mut jobs = Vec::new();
    let get_existing = |et: &str, eid: &str| -> Option<&LlmSummary> {
        existing.get(et).and_then(|m| m.get(eid))
    };

    let mut maybe_enqueue = |priority: u8,
                             et: &str,
                             eid: String,
                             h: String,
                             source_label: String,
                             system_prompt: &str,
                             user_prompt: String,
                             min_interval_secs: Option<i64>| {
        if let Some(prev) = get_existing(et, &eid) {
            if prev.source_hash == h {
                if prev.stale {
                    let _ = mark_summary_stale(conn, et, &eid, false);
                }
                return;
            }
            if !prev.stale {
                let _ = mark_summary_stale(conn, et, &eid, true);
            }
            if let Some(min_s) = min_interval_secs {
                if let Some(age) = age_secs(&prev.updated_at) {
                    if age < min_s {
                        return;
                    }
                }
            }
        }
        jobs.push(PendingSummaryJob {
            priority,
            entity_type: et.to_string(),
            entity_id: eid,
            source_hash: h,
            source_label,
            system_prompt: system_prompt.to_string(),
            user_prompt: sanitize_upload_paths_for_prompt(&user_prompt),
        });
    };

    // --- Priority 0a: On-demand artifact requests. Other entity kinds are
    // collected by their own scans and must not take these 20 document slots.
    {
        let mut stmt = conn.prepare(
            "SELECT r.entity_id, r.source_hash FROM summary_requests r
             LEFT JOIN summarizer_retries f ON f.entity_type=r.entity_type AND f.entity_id=r.entity_id
                 AND f.source_hash=r.source_hash
             WHERE r.entity_type='artifact'
             ORDER BY (COALESCE(f.retry_at>?1,0) OR COALESCE(
                 (SELECT CASE WHEN c.finished_at IS NULL THEN c.created_at>?3
                   ELSE NOT c.ok AND COALESCE(NULLIF(c.finished_at,''),c.created_at)>?2 END FROM summarizer_calls c
                  WHERE c.entity_type=r.entity_type AND c.entity_id=r.entity_id
                  ORDER BY c.id DESC LIMIT 1),0)), r.priority, r.requested_at LIMIT 20",
        )?;
        let reqs: Vec<(String, Option<String>)> = stmt
            .query_map([now_iso(), summary_failure_cutoff(), cutoff_at(Utc::now(), SUMMARY_INTERRUPTED_SECS)], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (eid, requested_hash) in reqs {
            // A request may be superseded by a GET for changed content while
            // we read the file. Compare against the selected hash before
            // adopting or deleting its queue row.
            let delete_selected = || conn.execute(
                "DELETE FROM summary_requests WHERE entity_type='artifact' AND entity_id=?1
                 AND source_hash IS ?2", params![eid, requested_hash],
            );
            if let Some(art) = crate::artifact::get_artifact_by_rel_path(conn, &eid)? {
                if art.url.is_some() || art.author_summary.is_some() || is_operator_upload_artifact(&art) {
                    delete_selected()?;
                    continue;
                }
            }
            let Some(job) = build_artifact_job(ws, &eid) else {
                delete_selected()?;
                continue;
            };
            let adopted = conn.execute(
                "UPDATE summary_requests SET source_hash=?1
                 WHERE entity_type='artifact' AND entity_id=?2 AND source_hash IS ?3",
                params![job.source_hash, eid, requested_hash],
            )?;
            if adopted == 0 {
                continue;
            }
            conn.execute(
                "DELETE FROM summarizer_retries WHERE entity_type='artifact' AND entity_id=?1
                 AND source_hash!=?2 AND EXISTS(SELECT 1 FROM summary_requests
                     WHERE entity_type='artifact' AND entity_id=?1 AND source_hash=?2)",
                params![eid,job.source_hash],
            )?;
            // A concurrent successful save can leave a duplicate queue row.
            // Remove it only if this exact document version is cached and the
            // queue still names it; a newer GET cannot be erased.
            let cached: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM llm_summaries WHERE entity_type='artifact'
                 AND entity_id=?1 AND source_hash=?2)",
                params![eid, job.source_hash], |r| r.get(0),
            )?;
            if cached {
                conn.execute(
                    "UPDATE llm_summaries SET stale=0 WHERE entity_type='artifact'
                     AND entity_id=?1 AND source_hash=?2",
                    params![eid, job.source_hash],
                )?;
                conn.execute(
                    "DELETE FROM summary_requests WHERE entity_type='artifact' AND entity_id=?1
                     AND source_hash=?2 AND EXISTS(SELECT 1 FROM llm_summaries
                     WHERE entity_type='artifact' AND entity_id=?1 AND source_hash=?2 AND stale=0)",
                    params![eid, job.source_hash],
                )?;
                continue;
            }
            maybe_enqueue(
                0, "artifact", job.entity_id, job.source_hash, job.source_label,
                &job.system_prompt, job.user_prompt, None,
            );
        }
    }

    // --- Priority 0b: Operator Asks (open first) ---
    {
        let mut stmt = conn.prepare(
            "SELECT id, from_peer, priority, subject, body, COALESCE(recommendation, ''), status
             FROM operator_asks
             ORDER BY CASE status WHEN 'open' THEN 0 ELSE 1 END, id DESC
             LIMIT 15",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        })?;
        for r in rows.flatten() {
            let (id, from, prio, subj, body, rec, status) = r;
            let eid = id.to_string();
            let from = scrub(&from);
            let red_subj = redact(&subj);
            let red_body = shorten(&body, 700);
            let red_rec = redact(&rec);
            let src = format!("ask|{from}|{status}|{red_subj}|{red_body}|{red_rec}");
            let h = content_hash(&src);
            let q_prio = if status == "open" { 0 } else { 2 };
            maybe_enqueue(
                q_prio,
                "ask",
                eid,
                h,
                "operator ask".into(),
                SYS_ENTITY_PROMPT,
                format!(
                    "Condense this operator decision request:\nFrom: {from} | Priority: {prio} | Status: {status}\nSubject: {red_subj}\nRecommendation: {red_rec}\nDetails: {red_body}"
                ),
                None,
            );
        }
    }

    // --- Priority 0: Home ticker lines, only for completions the dashboard asked for (`/api/summary?kind=completion`).
    // One line is written per change. Requests for things that no longer have a row are dropped.
    {
        let mut stmt = conn.prepare(
            "SELECT entity_id FROM summary_requests WHERE entity_type = 'completion'
             ORDER BY requested_at DESC, entity_id LIMIT ?1",
        )?;
        let keys: Vec<String> = stmt
            .query_map(params![crate::completions::LIMIT as i64], |r| r.get::<_, String>(0))?
            .flatten()
            .collect();
        for key in keys {
            let done = crate::completions::lookup(conn, &key)
                .ok()
                .flatten()
                .filter(|c| !matches!(get_summary(conn, "completion", &key), Ok(Some(p)) if p.source_hash == c.source_hash()));   // already written for this change
            let Some(c) = done else {
                let _ = conn.execute(
                    "DELETE FROM summary_requests WHERE entity_type = 'completion' AND entity_id = ?1",
                    params![key],
                );
                continue;
            };
            let comments = if crate::completions::wants_comments(&c) {
                fetch_recent_item_comments(conn, &[c.id], &scrub, &redact)
                    .ok()
                    .and_then(|mut m| m.remove(&c.id))
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let prompt = crate::completions::prompt(&c, &comments, &scrub, &shorten);
            maybe_enqueue(
                0,
                "completion",
                key,
                c.source_hash(),
                "its latest change".into(),
                SYS_COMPLETION_PROMPT,
                prompt,
                None,
            );
        }
        let _ = crate::completions::prune_lines(conn);
    }

    // --- Priority 0c & 2: Jobs (failed/stopped -> P0; running >10m -> P2 every 5m; succeeded -> P3) ---
    {
        let mut stmt = conn.prepare(
            "SELECT id, name, command, status, exit_code, log_path, started_at, COALESCE(peer_id, '')
             FROM jobs
             ORDER BY CASE status WHEN 'failed' THEN 0 WHEN 'stopped' THEN 1 WHEN 'running' THEN 2 ELSE 3 END, id DESC
             LIMIT 25",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
            ))
        })?;
        for r in rows.flatten() {
            let (id, name, cmd, status, exit_code, log_path, started_at, peer_id) = r;
            let eid = id.to_string();
            let (q_prio, min_interval) = match status.as_str() {
                "failed" | "stopped" => (0u8, None),
                "running" => {
                    if age_secs(&started_at).unwrap_or(0) < 600 {
                        continue;
                    }
                    (2u8, Some(300))
                }
                "succeeded" => (3u8, None),
                _ => continue,
            };
            // Item #123 / TJ #5015: job summaries send only the command and status today. Local `log_path`s are
            // relative to `work/`, and `Path::new` reads them from the server's own folder, so no log is found. Anyone
            // who later resolves the path must first make the tail cut redaction-safe (redact before cutting) and get
            // TJ's explicit approval before job log text goes to an external AI service.
            let log_tail = if !log_path.is_empty() {
                read_tail_lines(ws, Path::new(&log_path), 60, 2000, &scrub)
            } else {
                None
            };
            let source_label = if log_tail.is_some() {
                if exit_code.is_some() {
                    "log tail, 60 lines + exit code".to_string()
                } else {
                    "log tail, 60 lines".to_string()
                }
            } else {
                "job command + status".to_string()
            };
            let (name, peer_id) = (scrub(&name), scrub(&peer_id));
            let red_cmd = shorten(&cmd, 300);
            let tail_str = log_tail.unwrap_or_default();
            let src = format!("job|{name}|{status}|{:?}|{red_cmd}|{tail_str}", exit_code);
            let h = content_hash(&src);
            maybe_enqueue(
                q_prio,
                "job",
                eid,
                h,
                source_label,
                SYS_ENTITY_PROMPT,
                format!(
                    "Summarize this durable job:\nJob #{id} '{name}' | Peer: {peer_id} | Status: {status} | Exit: {:?}\nCommand: {red_cmd}\nLog tail:\n{tail_str}",
                    exit_code
                ),
                min_interval,
            );
        }
    }

    // --- Priority 1: Peers (pane tail + last 5 mails + active item + running subagents & jobs; >= 120s) ---
    for peer_id in ws.config.peers.keys() {
        let shown_peer = scrub(peer_id); // Only for the prompt. Lookups and the job use the real ID.
        let pane_plain: String = conn
            .query_row(
                "SELECT plain_content FROM pane_snapshots WHERE peer_id = ?1",
                params![peer_id],
                |r| r.get(0),
            )
            .unwrap_or_default();
        let pane_tail = redacted_tail(&pane_plain, false, 60, 1800, &scrub);
        let active_item_title: String = conn
            .query_row(
                "SELECT i.title FROM peers p JOIN items i ON p.active_item_id = i.id WHERE p.id = ?1",
                params![peer_id],
                |r| r.get(0),
            )
            .unwrap_or_default();
        let active_item_title = scrub(&active_item_title);
        let mut recent_mails = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT from_peer, to_peer, kind, subject FROM messages
             WHERE from_peer = ?1 OR to_peer = ?1 ORDER BY id DESC LIMIT 5",
        ) {
            if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
                Ok(format!(
                    "{}->{}: [{}] {}",
                    scrub(&r.get::<_, String>(0)?),
                    scrub(&r.get::<_, String>(1)?),
                    r.get::<_, String>(2)?,
                    redact(&r.get::<_, String>(3)?)
                ))
            }) {
                recent_mails.extend(rows.flatten());
            }
        }
        let mut running_subs = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT name, role FROM subagents WHERE peer_id = ?1 AND status = 'running' LIMIT 8",
        ) {
            if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
                Ok(format!("{} ({})", scrub(&r.get::<_, String>(0)?), scrub(&r.get::<_, String>(1)?)))
            }) {
                running_subs.extend(rows.flatten());
            }
        }
        let mut running_jobs = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT name, host FROM jobs WHERE peer_id = ?1 AND status = 'running' LIMIT 8",
        ) {
            if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
                Ok(format!("{}@{}", scrub(&r.get::<_, String>(0)?), scrub(&r.get::<_, String>(1)?)))
            }) {
                running_jobs.extend(rows.flatten());
            }
        }
        if pane_tail.is_empty()
            && recent_mails.is_empty()
            && active_item_title.is_empty()
            && running_subs.is_empty()
            && running_jobs.is_empty()
        {
            continue;
        }
        let src = format!(
            "peer|{peer_id}|item:{active_item_title}|subs:{}|jobs:{}|mail:{}|pane:{}",
            running_subs.join(","),
            running_jobs.join(","),
            recent_mails.join(";"),
            pane_tail
        );
        let h = content_hash(&src);
        maybe_enqueue(
            1,
            "peer",
            peer_id.clone(),
            h,
            "pane tail, 60 lines + active work".into(),
            SYS_ENTITY_PROMPT,
            format!(
                "Summarize what coordinator '{shown_peer}' is doing right now:\nActive item: {active_item_title}\nRunning subagents: {}\nRunning jobs: {}\nRecent mail:\n{}\nPane tail:\n{}",
                running_subs.join(", "),
                running_jobs.join(", "),
                recent_mails.join("\n"),
                pane_tail
            ),
            Some(120),
        );
    }

    // --- Priority 2: Reviews (rich prompt with 3-5 bullets + redacted report excerpt) ---
    {
        let mut stmt = conn.prepare(
            "SELECT id, kind, status, round, blockers_count, important_count, nits_count,
                    summary, COALESCE(report_path, ''), author_peer, reviewer_peer
             FROM reviews
             ORDER BY CASE status WHEN 'pending' THEN 0 WHEN 'in_progress' THEN 1 ELSE 2 END, id DESC
             LIMIT 20",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, String>(10)?,
            ))
        })?;
        for r in rows.flatten() {
            let (id, kind, status, round, b, i_cnt, n, summary, report_path, author, reviewer) = r;
            let report_head = if !report_path.is_empty() {
                read_report_head(ws, &report_path, 3000, &scrub).unwrap_or_default()
            } else {
                String::new()
            };
            let (author, reviewer) = (scrub(&author), scrub(&reviewer));
            let red_summary = shorten(&summary, 500);
            let src = format!(
                "review|{id}|{kind}|{status}|r{round}|B{b}I{i_cnt}N{n}|{red_summary}|{report_head}"
            );
            let h = content_hash(&src);
            let source_label = if !report_head.is_empty() {
                "review verdict + report".into()
            } else {
                "review status + counts".into()
            };
            let is_requested: bool = conn
                .query_row(
                    "SELECT COUNT(*) FROM summary_requests WHERE entity_type = 'review' AND entity_id = ?1",
                    params![id.to_string()],
                    |rr| rr.get::<_, i64>(0),
                )
                .unwrap_or(0)
                > 0;
            maybe_enqueue(
                if is_requested { 0 } else { 2 },
                "review",
                id.to_string(),
                h,
                source_label,
                SYS_REVIEW_PROMPT,
                format!(
                    "Summarize review #{id} ({kind}, {author} -> {reviewer}):\nStatus: {status} | Round: {round} | B={b} I={i_cnt} N={n}\nSummary: {red_summary}\nReport excerpt:\n{report_head}"
                ),
                None,
            );
        }
    }

    // --- Priority 2: Merges ---
    {
        let mut stmt = conn.prepare(
            "SELECT id, branch, status, submitted_by, COALESCE(claimed_by, ''), summary, COALESCE(note, '')
             FROM merges
             ORDER BY CASE status WHEN 'pending' THEN 0 WHEN 'approved' THEN 1 WHEN 'claimed' THEN 2 ELSE 3 END, id DESC
             LIMIT 20",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        })?;
        for r in rows.flatten() {
            let (id, branch, status, submitted_by, claimed_by, summary, note) = r;
            let (branch, submitted_by, claimed_by) = (scrub(&branch), scrub(&submitted_by), scrub(&claimed_by));
            let mut verdicts = Vec::new();
            if let Ok(mut rv_stmt) = conn.prepare(
                "SELECT reviewer_peer, status, blockers_count, important_count FROM reviews WHERE merge_id = ?1 ORDER BY id DESC LIMIT 4",
            ) {
                if let Ok(rv_rows) = rv_stmt.query_map(params![id], |rr| {
                    Ok(format!(
                        "{}:{} (B={} I={})",
                        scrub(&rr.get::<_, String>(0)?),
                        rr.get::<_, String>(1)?,
                        rr.get::<_, i64>(2)?,
                        rr.get::<_, i64>(3)?
                    ))
                }) {
                    verdicts.extend(rv_rows.flatten());
                }
            }
            let red_sum = shorten(&summary, 400);
            let red_note = shorten(&note, 300);
            let src = format!(
                "merge|{id}|{branch}|{status}|{red_sum}|{red_note}|{}",
                verdicts.join(",")
            );
            let h = content_hash(&src);
            maybe_enqueue(
                2,
                "merge",
                id.to_string(),
                h,
                "merge status + reviews".into(),
                SYS_ENTITY_PROMPT,
                format!(
                    "Summarize merge #{id} ({branch}):\nStatus: {status} | By: {submitted_by} | Claimed: {claimed_by}\nLinked reviews: {}\nSummary: {red_sum}\nNote: {red_note}",
                    verdicts.join(", ")
                ),
                None,
            );
        }
    }

    // --- Priority 2: Enriched Work Items ---
    {
        let mut stmt = conn.prepare(
            "SELECT id, kind, priority, status, COALESCE(owner_peer, ''), title, body
             FROM items
             WHERE status != 'done'
             ORDER BY CASE status WHEN 'in_progress' THEN 0 WHEN 'review' THEN 1 WHEN 'blocked' THEN 2 ELSE 3 END, id DESC
             LIMIT 35",
        )?;
        let items: Vec<_> = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                ))
            })?
            .flatten()
            .collect();
        if !items.is_empty() {
            let item_ids: Vec<i64> = items.iter().map(|r| r.0).collect();
            match fetch_recent_item_comments(conn, &item_ids, &scrub, &redact) {
                Err(e) => {
                    append_swarm_log(
                        ws,
                        "WARN",
                        "summarizer",
                        &format!(
                            "skipping item summary scan: failed to load item comments: {e}"
                        ),
                    );
                }
                Ok(mut comments_by_item) => {
                    for (id, kind, prio, status, owner, title, body) in items {
                        let eid = id.to_string();
                        let mut blockers = Vec::new();
                        if let Ok(mut b_stmt) = conn.prepare(
                            "SELECT d.blocker_id, i.status, i.title FROM item_deps d JOIN items i ON d.blocker_id = i.id WHERE d.blocked_id = ?1",
                        ) {
                            if let Ok(b_rows) = b_stmt.query_map(params![id], |br| {
                                Ok(format!(
                                    "#{} ({}) {}",
                                    br.get::<_, i64>(0)?,
                                    br.get::<_, String>(1)?,
                                    redact(&br.get::<_, String>(2)?)
                                ))
                            }) {
                                blockers.extend(b_rows.flatten());
                            }
                        }
                        let comments = comments_by_item.remove(&id).unwrap_or_default();
                        let merge_st: Option<String> = conn
                            .query_row(
                                "SELECT status FROM merges WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                                params![id],
                                |rr| rr.get(0),
                            )
                            .ok();
                        let review_st: Option<String> = conn
                            .query_row(
                                "SELECT status FROM reviews WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                                params![id],
                                |rr| rr.get(0),
                            )
                            .ok();
                        let owner = scrub(&owner);
                        let red_title = redact(&title);
                        let red_body = shorten(&body, 700);
                        let mut src = format!(
                            "item|{kind}|{status}|{owner}|{red_title}|{red_body}|m:{:?}|r:{:?}|b:{}",
                            merge_st,
                            review_st,
                            blockers.join(",")
                        );
                        if status == "blocked" {
                            src.push_str("|blocked_v2");
                        }
                        if !comments.is_empty() {
                            src.push_str("|c:");
                            src.push_str(&comments.join("\n"));
                        }
                        let h = content_hash(&src);
                        let source_label = if comments.is_empty() {
                            "item + status + blockers".to_string()
                        } else {
                            "item + status + blockers + comments".to_string()
                        };
                        let blocked_guidance = if status == "blocked" {
                            "\nIMPORTANT: Status is blocked — lead `summary` with the exact current blocker reason established by `Blockers`, `Body`, or `Recent comments`. If the supplied text does not establish a current blocker, lead `summary` with \"Blocked; reason not recorded\"."
                        } else {
                            ""
                        };
                        let recent_comments = if comments.is_empty() {
                            "Recent comments: (none)".to_string()
                        } else {
                            format!(
                                "Recent comments:\n{}",
                                comments
                                    .iter()
                                    .map(|c| format!("- {c}"))
                                    .collect::<Vec<_>>()
                                    .join("\n")
                            )
                        };
                        maybe_enqueue(
                            2,
                            "item",
                            eid,
                            h,
                            source_label,
                            SYS_ENTITY_PROMPT,
                            format!(
                                "Condense this work item for a compact mobile card (what it is, where it stands, and next step):{blocked_guidance}\nItem #{id} [{kind}|{prio}|{status}] Owner: {owner}\nMerge: {:?} | Review: {:?}\nBlockers: {}\nTitle: {red_title}\nBody: {red_body}\n{recent_comments}",
                                merge_st,
                                review_st,
                                blockers.join("; ")
                            ),
                            None,
                        );
                    }
                }
            }
        }
    }

    // --- Priority 2: Subagents ---
    {
        let mut stmt = conn.prepare(
            "SELECT id, peer_id, role, name, brief, status
             FROM subagents
             ORDER BY CASE status WHEN 'running' THEN 0 ELSE 1 END, last_seen_at DESC
             LIMIT 25",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        for r in rows.flatten() {
            let (id, peer, role, name, brief, status) = r;
            let (peer, role, name) = (scrub(&peer), scrub(&role), scrub(&name));
            let red_brief = shorten(&brief, 1100);
            let src = format!("subagent|{peer}|{status}|{name}|{role}|{red_brief}");
            let h = content_hash(&src);
            maybe_enqueue(
                2,
                "subagent",
                id,
                h,
                "subagent brief".into(),
                SYS_ENTITY_PROMPT,
                format!(
                    "Condense this subagent for a small orbiting satellite badge & card:\nPeer: {peer} | Role: {role} | Status: {status}\nRaw name: {name}\nBrief/Update:\n{red_brief}"
                ),
                None,
            );
        }
    }

    // --- Priority 2: Operator Chat Threads (> 8 messages; refresh every >= 4 new messages) ---
    for peer_id in ws.config.peers.keys() {
        let shown_peer = scrub(peer_id);
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages
                 WHERE (from_peer IN ('operator', 'system') AND to_peer = ?1)
                    OR (from_peer = ?1 AND to_peer = 'operator')",
                params![peer_id],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if count <= 8 {
            continue;
        }
        let bucket = (count - 9) / 4;
        let mut msgs = Vec::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT from_peer, subject, body, attachments_json FROM messages
             WHERE (from_peer IN ('operator', 'system') AND to_peer = ?1)
                OR (from_peer = ?1 AND to_peer = 'operator')
             ORDER BY id DESC LIMIT 16",
        ) {
            if let Ok(rows) = stmt.query_map(params![peer_id], |r| {
                let from: String = r.get(0)?;
                let subj: String = r.get(1)?;
                let body: String = r.get(2)?;
                let att_json: Option<String> = r.get(3)?;
                let att_cnt = crate::artifact::parse_attachment_ids_json(att_json.as_deref()).len();
                let clean_body = redact_and_strip_attachments(&body, 0, &scrub);
                let snippet = if clean_body.trim().is_empty() {
                    if !subj.trim().is_empty() {
                        shorten(&subj, 200)
                    } else {
                        strip_attachment_lines_for_summary("", att_cnt)
                    }
                } else {
                    shorten(&clean_body, 260)
                };
                Ok(format!("{}: {snippet}", scrub(&from)))
            }) {
                msgs.extend(rows.flatten());
            }
        }
        msgs.reverse();
        let src = format!("chat|{peer_id}|bucket:{bucket}");
        let h = content_hash(&src);
        maybe_enqueue(
            2,
            "chat",
            peer_id.clone(),
            h,
            format!("chat thread, {count} messages"),
            SYS_ENTITY_PROMPT,
            format!(
                "Summarize the operator<->{shown_peer} chat thread ({count} messages total, latest shown):\n{}",
                msgs.join("\n")
            ),
            None,
        );
    }

    // --- Priority 2: Mail Threads (>= 3 messages) ---
    {
        let mut stmt = conn.prepare(
            "SELECT thread_id, COUNT(*) AS cnt, MAX(id) AS last_id
             FROM messages
             GROUP BY thread_id
             HAVING cnt >= 3
             ORDER BY last_id DESC
             LIMIT 12",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
        for r in rows.flatten() {
            let (thread_id, cnt) = r;
            let mut parts = Vec::new();
            if let Ok(mut m_stmt) = conn.prepare(
                "SELECT from_peer, to_peer, subject, body, attachments_json FROM messages
                 WHERE thread_id = ?1 ORDER BY id ASC LIMIT 12",
            ) {
                if let Ok(m_rows) = m_stmt.query_map(params![thread_id], |mr| {
                    let from: String = mr.get(0)?;
                    let to: String = mr.get(1)?;
                    let subj: String = mr.get(2)?;
                    let body: String = mr.get(3)?;
                    let att_json: Option<String> = mr.get(4)?;
                    let att_cnt =
                        crate::artifact::parse_attachment_ids_json(att_json.as_deref()).len();
                    let clean_body = redact_and_strip_attachments(&body, att_cnt, &scrub);
                    Ok(format!(
                        "{}->{} ({}): {}",
                        scrub(&from),
                        scrub(&to),
                        redact(&subj),
                        shorten(&clean_body, 400)
                    ))
                }) {
                    parts.extend(m_rows.flatten());
                }
            }
            let src = format!("thread|{thread_id}|cnt:{cnt}");
            let h = content_hash(&src);
            maybe_enqueue(
                2,
                "thread",
                thread_id,
                h,
                format!("thread, {cnt} messages"),
                SYS_ENTITY_PROMPT,
                format!(
                    "Summarize this mail thread ({cnt} messages):\n{}",
                    truncate_input(&parts.join("\n"), 2200)
                ),
                None,
            );
        }
    }

    // --- Priority 3: Recent Individual Mail Messages ---
    {
        let mut stmt = conn.prepare(
            "SELECT id, from_peer, to_peer, kind, subject, body, attachments_json
             FROM messages
             ORDER BY id DESC
             LIMIT 18",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, Option<String>>(6)?,
            ))
        })?;
        for r in rows.flatten() {
            let (id, from, to, kind, subj, body, att_json) = r;
            let att_ids = crate::artifact::parse_attachment_ids_json(att_json.as_deref());
            let clean_body = redact_and_strip_attachments(&body, 0, &scrub);
            // §9.7: Attachment-only messages synthesize their label locally without an LLM call!
            if clean_body.trim().is_empty() && !att_ids.is_empty() {
                continue;
            }
            let eid = id.to_string();
            let (from, to) = (scrub(&from), scrub(&to));
            let red_subj = redact(&subj);
            let red_body = shorten(&clean_body, 600);
            let src = format!("mail|{from}|{to}|{kind}|{red_subj}|{red_body}");
            let h = content_hash(&src);
            maybe_enqueue(
                3,
                "mail",
                eid,
                h,
                "mail message".into(),
                SYS_ENTITY_PROMPT,
                format!(
                    "Condense this peer mail for a live ticker & comms feed:\n{from} -> {to} [{kind}]\nSubject: {red_subj}\nBody: {red_body}"
                ),
                None,
            );
        }
    }

    // --- Priority 2: Executive Live Swarm Pulse ---
    if include_pulse {
        if let Ok(pulse_prompt) = build_pulse_context(conn, &scrub, &redact) {
            let h = content_hash(&pulse_prompt);
            maybe_enqueue(
                2,
                "pulse",
                "live".into(),
                h,
                "active items, jobs, events".into(),
                SYS_PULSE_PROMPT,
                pulse_prompt,
                None,
            );
        }
    }

    jobs.sort_by_key(|j| j.priority);
    Ok(jobs)
}

fn build_pulse_context(
    conn: &Connection,
    scrub: &dyn Fn(&str) -> String,
    redact: &dyn Fn(&str) -> String,
) -> Result<String> {
    let mut lines = Vec::new();
    {
        let mut stmt = conn.prepare(
            "SELECT id, status, COALESCE(owner_peer, '-'), title FROM items
             WHERE status IN ('in_progress', 'review') ORDER BY id DESC LIMIT 10",
        )?;
        let items: Vec<String> = stmt
            .query_map([], |r| {
                Ok(format!(
                    "#{} [{}|{}] {}",
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    scrub(&r.get::<_, String>(2)?),
                    redact(&r.get::<_, String>(3)?)
                ))
            })?
            .flatten()
            .collect();
        lines.push(format!("Active WIP items ({}): {}", items.len(), items.join("; ")));
    }
    {
        let mut stmt = conn.prepare(
            "SELECT name, COALESCE(peer_id, '-'), host FROM jobs WHERE status = 'running' ORDER BY id DESC LIMIT 8",
        )?;
        let jobs: Vec<String> = stmt
            .query_map([], |r| {
                Ok(format!(
                    "{} ({}@{})",
                    scrub(&r.get::<_, String>(0)?),
                    scrub(&r.get::<_, String>(1)?),
                    scrub(&r.get::<_, String>(2)?)
                ))
            })?
            .flatten()
            .collect();
        lines.push(format!("Running durable jobs ({}): {}", jobs.len(), jobs.join(", ")));
    }
    {
        let mut stmt = conn.prepare(
            "SELECT peer_id, name FROM subagents WHERE status = 'running' ORDER BY last_seen_at DESC LIMIT 8",
        )?;
        let subs: Vec<String> = stmt
            .query_map([], |r| Ok(format!("{}:{}", scrub(&r.get::<_, String>(0)?), scrub(&r.get::<_, String>(1)?))))?
            .flatten()
            .collect();
        lines.push(format!("Running subagents ({}): {}", subs.len(), subs.join(", ")));
    }
    {
        let mut stmt = conn.prepare(
            "SELECT kind, actor, summary FROM events ORDER BY id DESC LIMIT 8",
        )?;
        let evs: Vec<String> = stmt
            .query_map([], |r| {
                Ok(format!(
                    "[{}|{}] {}",
                    r.get::<_, String>(0)?,
                    scrub(&r.get::<_, String>(1)?),
                    redact(&r.get::<_, String>(2)?)
                ))
            })?
            .flatten()
            .collect();
        lines.push(format!("Latest events: {}", evs.join(" | ")));
    }
    Ok(lines.join("\n"))
}

/// Run one bounded batch of background LLM summarizations, returning how many new summaries were cached.
pub fn run_summarizer_pass(
    ws: &Workspace,
    conn: &Connection,
    include_pulse: bool,
) -> Result<usize> {
    run_summarizer_pass_with(ws, conn, include_pulse, call_fast_llm)
}

/// The screen check only uses the route it was tested with. Other routes still make the summary, without the screen.
fn screen_route(route: &SummaryRoute) -> bool {
    is_openrouter_api(route.api_base) && route.model == situations::TESTED_MODEL && route.reasoning_effort.is_none()
}

fn run_summarizer_pass_with(
    ws: &Workspace,
    conn: &Connection,
    include_pulse: bool,
    mut call: impl FnMut(&str, &str, &str, Option<&str>, &str, &str) -> Result<ParsedLlmSummary>,
) -> Result<usize> {
    let call = |base: &str, model: &str, key: &str, effort: Option<&str>, system: &str, user: &str, _: bool| {
        call(base, model, key, effort, system, user).map(|s| LlmReply {
            summary: Ok(s),
            screen: None,
            usage: ChatCallUsage::default(),
        })
    };
    run_pass(ws, conn, include_pulse, &mut situations::Watcher::default(), &[], call)
}

/// One pass. Each settled screen in `checks` goes in the same call as its coordinator's summary.
fn run_pass(
    ws: &Workspace,
    conn: &Connection,
    include_pulse: bool,
    watcher: &mut situations::Watcher,
    checks: &[situations::Check],
    mut call: impl FnMut(&str, &str, &str, Option<&str>, &str, &str, bool) -> Result<LlmReply>,
) -> Result<usize> {
    let routes = available_routes(ws);
    if routes.is_empty() {
        return Ok(0);
    }
    let cfg = &ws.config.summarizer;
    let mut existing = load_summary_map(conn)?;
    let check_for = |job: &PendingSummaryJob| checks.iter().find(|c| job.entity_type == "peer" && c.peer_id == job.entity_id);
    // A settled screen is checked now, even if its summary is recent or hasn't changed. Those checks go first.
    if let Some(peers) = existing.get_mut("peer") {
        peers.retain(|peer_id, _| !checks.iter().any(|c| c.peer_id == *peer_id));
    }
    let mut all_pending = collect_all_pending_jobs(ws, conn, &existing, include_pulse)?;
    all_pending.sort_by_key(|job| check_for(job).is_none());
    let total_pending = all_pending.len();
    let _ = db::set_meta(conn, "summarizer_backlog", &total_pending.to_string());
    if all_pending.is_empty() {
        return Ok(0);
    }

    let max_per_min = cfg.max_calls_per_min.max(1) as i64;
    let batch_cap = cfg.batch_per_tick.max(1);
    let mut saved = 0usize;
    let has_alternates = routes.len() > 1;

    let mut attempted_jobs = 0usize;
    'jobs: for job in all_pending {
        if attempted_jobs >= batch_cap {
            break;
        }
        // A failing entity must not monopolize the first queue position or
        // retry every sweep. A successful fallback clears this backoff.
        if summary_failure_in_backoff(conn, &job)? {
            continue;
        }
        let mut attempted = false;
        let mut completed = false;
        let check = check_for(&job);
        let mut check_done = false;
        for route in &routes {
            let retry_at = if has_alternates {
                db::get_meta(conn, &route.cooldown_key())
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(0)
            } else {
                0
            };
            if Utc::now().timestamp() < retry_at {
                continue;
            }
            let id = match reserve_summary_attempt(conn, &job, max_per_min,
                route.reasoning_effort.map(|_| cfg.max_reasoning_calls_per_hour), !attempted, Utc::now)? {
                AttemptReservation::Reserved(id) => id,
                AttemptReservation::MinuteFull => break,
                AttemptReservation::EntityBlocked => continue 'jobs,
                // Keep the queue moving on the explicitly configured fast route.
                AttemptReservation::ReasoningFull => continue,
            };
            let finish = |ok| {
                if finish_summary_attempt(conn, id, ok).is_err() {
                    append_swarm_log(ws, "WARN", "summarizer", &format!(
                        "Could not finalize summary attempt for {}:{}", job.entity_type, job.entity_id));
                }
            };
            if !attempted {
                attempted = true;
                attempted_jobs += 1;
            }
            let with_screen = check.filter(|_| screen_route(route));
            let (system, user) = match with_screen {
                Some(check) => combined_prompts(&job.system_prompt, &job.user_prompt, &check.text),
                None => (job.system_prompt.clone(), job.user_prompt.clone()),
            };
            let result = call(route.api_base, route.model, &route.api_key, route.reasoning_effort, &system, &user, with_screen.is_some());
            if let Some(check) = with_screen {
                check_done = true;
                let part = result.as_ref().map(|r| r.screen.as_ref()).map_err(|_| "the call failed");
                save_check(ws, conn, watcher, check, part);
            }
            let call_area = if with_screen.is_some() {
                "screen_check"
            } else {
                map_entity_to_utility_area(&job.entity_type)
            };
            let call_sub = if with_screen.is_some() {
                "screen_check"
            } else {
                job.entity_type.as_str()
            };
            let call_usage = result
                .as_ref()
                .map(|r| r.usage.clone())
                .unwrap_or_default();
            match result.and_then(|reply| reply.summary) {
                Ok(parsed) => {
                    let _ = record_utility_usage(
                        conn,
                        "utility",
                        call_area,
                        call_sub,
                        route.api_base,
                        route.model,
                        &call_usage,
                        true,
                        None,
                        None,
                    );
                    let persisted = upsert_summary_full_v2(
                        conn,
                        &job.entity_type,
                        &job.entity_id,
                        &job.source_hash,
                        &parsed.short_title,
                        &parsed.summary,
                        parsed.verdict.as_deref(),
                        &parsed.bullets,
                        &parsed.tags,
                        parsed.next.as_deref(),
                        Some(&job.source_label),
                        false,
                        route.model,
                    );
                    finish(persisted.is_ok());
                    if persisted.is_ok() {
                        saved += 1;
                        completed = true;
                    } else {
                        // A successful provider call can still fail to persist.
                        // Do not spend another route call or block unrelated jobs.
                        append_swarm_log(ws, "WARN", "summarizer",
                            &format!("Could not save LLM summary for {}:{} (model={})",
                                job.entity_type, job.entity_id, route.model));
                    }
                    break;
                }
                Err(err) => {
                    let _ = record_utility_usage(
                        conn,
                        "utility",
                        call_area,
                        call_sub,
                        route.api_base,
                        route.model,
                        &call_usage,
                        false,
                        None,
                        None,
                    );
                    finish(false);
                    let mut safe = err.to_string();
                    for known in &routes {
                        safe = sanitize_err(&safe, &known.api_key);
                    }
                    append_swarm_log(
                        ws,
                        "WARN",
                        "summarizer",
                        &format!(
                            "LLM summary failed for {}:{} (model={}): {}",
                            job.entity_type, job.entity_id, route.model, safe
                        ),
                    );
                    if !has_alternates || err.downcast_ref::<RetryableLlmError>().is_none() {
                        // Do not transfer a rejected request or hide bad credentials/configuration.
                        break;
                    }
                    // One cooldown per route, persisted across sweeps: avoid repeatedly
                    // probing unavailable rich models while keeping exact priority on recovery.
                    let retry_at = Utc::now().timestamp() + 300;
                    db::set_meta(conn, &route.cooldown_key(), &retry_at.to_string())?;
                }
            }
        }
        if let Some(check) = check.filter(|_| attempted && !check_done) {
            save_check(ws, conn, watcher, check, Err("only an untested route was available"));
        }
        // All routes are cooling down or outside their budgets: no other
        // entity can proceed on this sweep. Otherwise skip failed entities.
        if !attempted {
            break;
        }
        if !completed {
            if record_summary_failure(conn, &job, Utc::now()).is_err() {
                // The pre-dispatch charge and failed outcome remain durable.
                // Do not strand unrelated jobs if exponential retry storage fails.
                append_swarm_log(ws, "WARN", "summarizer", &format!(
                    "Could not save summary retry for {}:{}", job.entity_type, job.entity_id));
            }
        }
    }
    let remaining = total_pending.saturating_sub(saved);
    let _ = db::set_meta(conn, "summarizer_backlog", &remaining.to_string());
    Ok(saved)
}

fn save_check(ws: &Workspace, conn: &Connection, watcher: &mut situations::Watcher, check: &situations::Check,
    part: std::result::Result<Option<&serde_json::Value>, &'static str>) {
    if watcher.finish(ws, conn, check, part).is_err() {
        append_swarm_log(ws, "WARN", "screen-check", &format!("Could not save the screen check for {}", check.peer_id));
    }
}

/// Spawn the detached background summarizer thread alongside `peerswarm serve`.
pub fn spawn_summarizer_thread(ws: Workspace, stop: Arc<AtomicBool>, version: Arc<AtomicU64>) {
    if available_routes(&ws).is_empty() {
        return;
    }
    let pulse_every = Duration::from_secs(ws.config.summarizer.pulse_interval_secs.max(30));
    append_swarm_log(
        &ws,
        "INFO",
        "summarizer",
        &format!(
            "Background LLM summarizer enabled (model={} api_base={} batch={} max_calls_per_min={})",
            ws.config.summarizer.model,
            ws.config.summarizer.api_base,
            ws.config.summarizer.batch_per_tick,
            ws.config.summarizer.max_calls_per_min
        ),
    );
    thread::spawn(move || {
        let mut last_pulse = Instant::now() - pulse_every;
        let mut watcher = situations::Watcher::default();
        while !stop.load(Ordering::Relaxed) {
            let do_pulse = last_pulse.elapsed() >= pulse_every;
            if let Ok(conn) = db::open_workspace_db(&ws) {
                let checks = watcher.look(&ws, &conn);
                match run_pass(&ws, &conn, do_pulse, &mut watcher, &checks, call_llm) {
                    Ok(n) if n > 0 => {
                        if do_pulse {
                            last_pulse = Instant::now();
                        }
                        version.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(_) => {
                        if do_pulse {
                            last_pulse = Instant::now();
                        }
                    }
                    Err(e) => {
                        append_swarm_log(&ws, "WARN", "summarizer", &format!("pass error: {e}"));
                    }
                }
            }
            let wait_until = Instant::now() + Duration::from_secs(6);
            while Instant::now() < wait_until && !stop.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(300));
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_workspace() -> (tempfile::TempDir, Workspace, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        std::fs::create_dir_all(root.join("peerswarm.state/work/data")).unwrap();
        let cfg = "[project]\nname = \"test\"\nmaster = \"agy\"\n";
        let ws = Workspace {
            repo_root: root.clone(),
            config_path: root.join("peerswarm.toml"),
            config: toml::from_str(cfg).unwrap(),
            host_role: crate::config::HostRole::Coordinator,
            canonical_host_name: None,
            coordinator_host: None,
            state_dir: root.join("peerswarm.state"),
            work_dir: root.join("peerswarm.state/work"),
            db_path: root.join("peerswarm.state/work/peerswarm.db"),
            caches_dir: root.join("peerswarm.state/caches"),
            data_dir: root.join("peerswarm.state/work/data"),
            peers_dir: root.join("peerswarm.state/peers"),
            sessions_path: root.join("peerswarm.state/work/sessions.json"),
            swarm_log_path: root.join("peerswarm.state/work/swarm.log"),
        };
        let conn = db::open_db(&ws.db_path).unwrap();
        (tmp, ws, conn)
    }

    fn fallback_test_workspace(
        primary_available: bool,
        cap: usize,
    ) -> (tempfile::TempDir, Workspace, Connection) {
        let (tmp, mut ws, conn) = temp_workspace();
        let primary_file = ws.repo_root.join("primary.key");
        let fallback_file = ws.repo_root.join("fallback.key");
        if primary_available {
            std::fs::write(&primary_file, "test-primary-key").unwrap();
        }
        std::fs::write(&fallback_file, "test-fallback-key").unwrap();
        let cfg = &mut ws.config.summarizer;
        cfg.enabled = true;
        cfg.api_key_env = Some(String::new());
        cfg.api_key_file = Some(primary_file.display().to_string());
        cfg.api_base = "https://primary.example".into();
        cfg.model = "primary".into();
        cfg.max_calls_per_min = cap;
        cfg.batch_per_tick = 1;
        cfg.fallbacks = vec![crate::config::SummarizerFallbackConfig {
            api_base: "https://fallback.example".into(),
            model: "fallback".into(),
            api_key_file: fallback_file.display().to_string(),
            reasoning_effort: None,
        }];
        (tmp, ws, conn)
    }

    fn mock_summary() -> Result<ParsedLlmSummary> {
        parse_llm_json_response_v2(
            r#"{"choices":[{"message":{"content":"{\"short_title\":\"Test title\",\"summary\":\"Test summary\"}"}}]}"#,
        )
    }

    #[test]
    fn provider_credentials_are_not_inherited_across_hosts() {
        let (_tmp, ws, _) = fallback_test_workspace(true, 20);
        let cfg = &mut ws.config.summarizer.clone();
        cfg.api_key_env = None;
        cfg.api_base = "https://openrouter.ai/api/v1".into();
        // A missing env config must not consult any ambient paid DeepSeek key.
        assert_eq!(
            resolve_primary_key(cfg, |_| panic!("unexpected environment lookup")),
            Some("test-primary-key".into())
        );
        cfg.api_key_env = Some("DEEPSEEK_API_KEY".into());
        assert_eq!(
            resolve_primary_key(cfg, |_| panic!("wrong provider lookup")),
            Some("test-primary-key".into())
        );
        cfg.api_key_file = None;
        assert_eq!(
            resolve_primary_key(cfg, |_| panic!("wrong provider lookup")),
            None
        );
        cfg.api_key_env = Some("OPENROUTER_API_KEY".into());
        assert_eq!(
            resolve_primary_key(cfg, |name| {
                assert_eq!(name, "OPENROUTER_API_KEY");
                Some("test-openrouter-env".into())
            }),
            Some("test-openrouter-env".into())
        );
        cfg.api_base = "https://api.deepseek.com".into();
        cfg.api_key_env = None;
        assert_eq!(
            resolve_primary_key(cfg, |name| {
                assert_eq!(name, "DEEPSEEK_API_KEY");
                Some("test-deepseek-env".into())
            }),
            Some("test-deepseek-env".into())
        );
        cfg.api_key_env = Some("OPENROUTER_API_KEY".into());
        assert_eq!(
            resolve_primary_key(cfg, |_| panic!("wrong provider lookup")),
            None
        );
        cfg.api_key_env = Some(String::new());
        assert_eq!(
            resolve_primary_key(cfg, |_| panic!("disabled environment lookup")),
            None
        );
        cfg.api_key_env = None;
        for base in [
            "https://api.deepseek.com.invalid",
            "https://api.deepseek.com@invalid.example",
            "http://api.deepseek.com",
            "https://api.deepseek.com:8443",
        ] {
            cfg.api_base = base.into();
            assert_eq!(
                resolve_primary_key(cfg, |_| panic!("non-official host lookup")),
                None
            );
        }
        assert!(is_openrouter_api("https://OPENROUTER.AI/api/v1/"));
        assert!(!is_openrouter_api("https://openrouter.ai.invalid/api/v1"));
    }

    #[test]
    fn reasoning_attempt_budget_is_rolling_persistent_and_pre_reserved() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 20);
        let now = Utc::now().timestamp();
        assert!(reserve_reasoning_attempt(&conn, 2, now).unwrap());
        assert!(reserve_reasoning_attempt(&conn, 2, now + 1).unwrap());
        assert!(!reserve_reasoning_attempt(&conn, 2, now + 2).unwrap());
        assert!(reserve_reasoning_attempt(&conn, 2, now + 3600).unwrap());
        assert!(!reserve_reasoning_attempt(&conn, 0, now + 3601).unwrap());
        // A historic/capped budget is still shared after restarting a pass.
        db::set_meta(
            &conn,
            "summarizer_reasoning_attempts",
            &serde_json::to_string(&vec![now]).unwrap(),
        )
        .unwrap();
        ws.config.summarizer.reasoning_effort = Some("high".into());
        ws.config.summarizer.max_reasoning_calls_per_hour = 1;
        let saved = run_summarizer_pass_with(&ws, &conn, true, |_, model, _, effort, _, _| {
            assert_eq!(model, "fallback");
            assert!(effort.is_none());
            mock_summary()
        })
        .unwrap();
        assert_eq!(saved, 1);
        assert_eq!(calls_in_last_secs(&conn, 60), 1);
        // An outbound attempt observes its own reservation before any response.
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 20);
        ws.config.summarizer.reasoning_effort = Some("high".into());
        ws.config.summarizer.max_reasoning_calls_per_hour = 1;
        let saved = run_summarizer_pass_with(&ws, &conn, true, |_, model, _, _, _, _| {
            if model == "primary" {
                assert!(!reserve_reasoning_attempt(&conn, 1, Utc::now().timestamp()).unwrap());
                return Err(RetryableLlmError("timeout".into()).into());
            }
            mock_summary()
        })
        .unwrap();
        assert_eq!(saved, 1);
        assert_eq!(calls_in_last_secs(&conn, 60), 2);
    }

    #[test]
    fn summarizer_fallback_uses_separate_credentials_and_counts_each_attempt() {
        for (
            primary_available,
            primary_result,
            fallback_ok,
            cap,
            expected_models,
            expected_saved,
        ) in [
            (true, "ok", true, 2, vec!["primary"], 1),
            (true, "retryable", true, 2, vec!["primary", "fallback"], 1),
            (true, "retryable", true, 1, vec!["primary"], 0),
            (true, "permanent", true, 2, vec!["primary"], 0),
            (true, "retryable", false, 2, vec!["primary", "fallback"], 0),
            (false, "permanent", true, 2, vec!["fallback"], 1),
        ] {
            let (_tmp, ws, conn) = fallback_test_workspace(primary_available, cap);
            let or_marker = "sk-or-v1-INVALID_TEST_FIXTURE_NOT_A_REAL_API_KEY";
            db::log_event(
                &conn,
                "test",
                "test",
                &format!("redaction-marker test-fallback-key {or_marker}"),
                None,
            )
            .unwrap();
            let pending = collect_all_pending_jobs(&ws, &conn, &BTreeMap::new(), true).unwrap();
            assert!(pending
                .iter()
                .any(|job| job.user_prompt.contains("redaction-marker")));
            let mut attempted = Vec::new();
            let saved =
                run_summarizer_pass_with(&ws, &conn, true, |base, model, key, _, system, user| {
                    attempted.push(model.to_string());
                    assert_eq!(base, format!("https://{model}.example"));
                    assert_eq!(key, format!("test-{model}-key"));
                    assert!(user.contains("redaction-marker"));
                    for prompt in [system, user] {
                        assert!(!prompt.contains("test-fallback-key"));
                        assert!(!prompt.contains(or_marker));
                    }
                    if model == "primary" {
                        match primary_result {
                            "retryable" => {
                                return Err(
                                    RetryableLlmError(format!("temporary failure: {key}")).into()
                                )
                            }
                            "permanent" => bail!("permanent failure: {key}"),
                            _ => {}
                        }
                    } else if !fallback_ok {
                        bail!("fallback failure: {key}");
                    }
                    mock_summary()
                })
                .unwrap();
            assert_eq!(saved, expected_saved);
            assert_eq!(attempted, expected_models);
            assert_eq!(calls_in_last_secs(&conn, 60), attempted.len() as i64);
            if saved == 1 {
                let model: String = conn
                    .query_row("SELECT model FROM llm_summaries LIMIT 1", [], |r| r.get(0))
                    .unwrap();
                assert_eq!(&model, attempted.last().unwrap());
            }
            let log = std::fs::read_to_string(&ws.swarm_log_path).unwrap_or_default();
            assert!(!log.contains("test-primary-key"));
            assert!(!log.contains("test-fallback-key"));
        }
    }

    #[test]
    fn summarizer_cooldown_skips_primary_until_expiry() {
        let (_tmp, ws, conn) = fallback_test_workspace(true, 20);
        let mut attempted = Vec::new();
        let saved = run_summarizer_pass_with(&ws, &conn, true, |_, model, _, _, _, _| {
            attempted.push(model.to_string());
            if model == "primary" {
                return Err(RetryableLlmError("temporary failure".into()).into());
            }
            bail!("permanent fallback failure")
        })
        .unwrap();
        assert_eq!(saved, 0);
        assert_eq!(attempted, ["primary", "fallback"]);
        attempted.clear();
        // No calls at all while the entity is in backoff.
        assert_eq!(run_summarizer_pass_with(&ws, &conn, true, |_, _, _, _, _, _| {
            panic!("recently failed entity was retried")
        }).unwrap(), 0);
        conn.execute("UPDATE summarizer_retries SET retry_at='2000-01-01T00:00:00Z'", []).unwrap();
        conn.execute("UPDATE summarizer_calls SET created_at='2000-01-01T00:00:00Z',finished_at='2000-01-01T00:00:00Z'", []).unwrap();
        let saved = run_summarizer_pass_with(&ws, &conn, true, |_, model, _, _, _, _| {
            attempted.push(model.to_string());
            Err(RetryableLlmError("temporary failure".into()).into())
        })
        .unwrap();
        assert_eq!(saved, 0);
        assert_eq!(attempted, ["fallback"]);
        for route in available_routes(&ws) {
            db::set_meta(&conn, &route.cooldown_key(), "0").unwrap();
        }
        attempted.clear();
        conn.execute("UPDATE summarizer_retries SET retry_at='2000-01-01T00:00:00Z'", []).unwrap();
        conn.execute("UPDATE summarizer_calls SET created_at='2000-01-01T00:00:00Z',finished_at='2000-01-01T00:00:00Z'", []).unwrap();
        let saved = run_summarizer_pass_with(&ws, &conn, true, |_, model, _, _, _, _| {
            attempted.push(model.to_string());
            mock_summary()
        })
        .unwrap();
        assert_eq!(saved, 1);
        assert_eq!(attempted, ["primary"]);
        for status in [400, 401, 403, 404, 422] {
            assert!(!retryable_http_status(status));
        }
        for status in [429, 500, 503, 599] {
            assert!(retryable_http_status(status));
        }
        assert!(retryable_http_status_for_api("https://openrouter.ai/api/v1", 404));
        assert!(!retryable_http_status_for_api("https://api.deepseek.com", 404));
        for status in [400, 401, 403, 422] {
            assert!(!retryable_http_status_for_api("https://openrouter.ai/api/v1", status));
        }
    }

    #[test]
    fn failed_summary_does_not_block_other_requests_or_move_fifo() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 20);
        ws.config.summarizer.batch_per_tick = 2;
        let a = "data/first.md";
        let b = "data/second.md";
        std::fs::write(ws.data_dir.join("first.md"), "Fixture first artifact").unwrap();
        std::fs::write(ws.data_dir.join("second.md"), "Fixture second artifact").unwrap();
        enqueue_summary_request(&conn, "artifact", a).unwrap();
        conn.execute("UPDATE summary_requests SET requested_at='2000-01-01T00:00:00Z'", []).unwrap();
        enqueue_summary_request(&conn, "artifact", b).unwrap();
        // The repeated GET preserves the old queue position.
        let pending = lookup_or_request_summary(&ws, &conn, "artifact", a).unwrap();
        assert!(matches!(pending, SummaryLookupOutcome::Pending { last_failure_at: None, .. }));
        assert_eq!(conn.query_row("SELECT requested_at FROM summary_requests WHERE entity_id=?1", [a],
            |r| r.get::<_, String>(0)).unwrap(), "2000-01-01T00:00:00Z");

        let mut attempts = Vec::new();
        let saved = run_summarizer_pass_with(&ws, &conn, false, |_, model, _, _, _, user| {
            assert_eq!(model, "primary", "permanent errors do not transfer to fallback");
            if user.contains("Fixture first artifact") {
                attempts.push(a);
                bail!("fixture permanent rejection")
            }
            assert!(user.contains("Fixture second artifact"));
            attempts.push(b);
            mock_summary()
        }).unwrap();
        assert_eq!(attempts, [a,b]);
        assert_eq!(saved, 1);
        assert!(get_summary(&conn, "artifact", a).unwrap().is_none());
        assert!(get_summary(&conn, "artifact", b).unwrap().is_some());
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "artifact", a).unwrap(),
            SummaryLookupOutcome::Pending { last_failure_at: Some(_), .. }));
        assert!(last_failed_attempt_at(&conn, "artifact", b).unwrap().is_none());
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
            panic!("failed artifact retried inside backoff")
        }).unwrap(), 0);

        conn.execute("UPDATE summarizer_retries SET retry_at='2000-01-01T00:00:00Z' WHERE entity_id=?1", [a]).unwrap();
        let two_minutes_ago = (Utc::now() - ChronoDuration::minutes(2))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute("UPDATE summarizer_calls SET created_at=?1,finished_at=?1 WHERE entity_id=?2",
            params![two_minutes_ago, a]).unwrap();
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, model, _, _, _, user| {
            assert_eq!(model, "primary");
            assert!(user.contains("Fixture first artifact"));
            mock_summary()
        }).unwrap(), 1);
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "artifact", a).unwrap(), SummaryLookupOutcome::Ready(_)));
        assert!(last_failed_attempt_at(&conn, "artifact", a).unwrap().is_none());
        // The previous failure is still retained in the 24-hour call history.
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM summarizer_calls WHERE entity_id=?1 AND ok=0",
            [a], |r| r.get::<_, i64>(0)).unwrap(), 1);
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM summarizer_retries WHERE entity_id=?1",
            [a], |r| r.get::<_, i64>(0)).unwrap(), 0);
    }

    #[test]
    fn changing_content_does_not_bypass_entity_minimum_backoff() {
        let (_tmp, ws, conn) = fallback_test_workspace(true, 20);
        let path = "data/changing.md";
        let file = ws.data_dir.join("changing.md");
        std::fs::write(&file, "Initial content").unwrap();
        lookup_or_request_summary(&ws, &conn, "artifact", path).unwrap();
        let saved = run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
            bail!("fixture permanent rejection")
        }).unwrap();
        assert_eq!(saved, 0);
        for version in 1..=10 {
            std::fs::write(&file, format!("Changed content {version}")).unwrap();
            lookup_or_request_summary(&ws, &conn, "artifact", path).unwrap();
            assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
                panic!("changing content bypassed minimum delay")
            }).unwrap(), 0);
        }
        assert_eq!(calls_in_last_secs(&conn, 60), 1);
        conn.execute("UPDATE summarizer_calls SET created_at='2000-01-01T00:00:00Z',finished_at='2000-01-01T00:00:00Z'", []).unwrap();
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, user| {
            assert!(user.contains("Changed content 10"));
            mock_summary()
        }).unwrap(), 1);
        assert!(get_summary(&conn, "artifact", path).unwrap().is_some());
    }

    #[test]
    fn failed_save_does_not_block_another_artifact() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 20);
        ws.config.summarizer.batch_per_tick = 2;
        for (path, content) in [("first.md", "First fixture"), ("second.md", "Second fixture")] {
            std::fs::write(ws.data_dir.join(path), content).unwrap();
            lookup_or_request_summary(&ws, &conn, "artifact", &format!("data/{path}")).unwrap();
        }
        conn.execute("UPDATE summary_requests SET requested_at='2000-01-01T00:00:00Z' WHERE entity_id='data/first.md'", []).unwrap();
        conn.execute_batch("CREATE TRIGGER fail_first_summary BEFORE INSERT ON llm_summaries
            WHEN NEW.entity_type='artifact' AND NEW.entity_id='data/first.md'
            BEGIN SELECT RAISE(ABORT,'fixture rejected save'); END;").unwrap();
        let mut calls = 0;
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
            calls += 1;
            mock_summary()
        }).unwrap(), 1);
        assert_eq!(calls, 2);
        assert!(get_summary(&conn, "artifact", "data/first.md").unwrap().is_none());
        assert!(get_summary(&conn, "artifact", "data/second.md").unwrap().is_some());
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
            panic!("failed save retried without backoff")
        }).unwrap(), 0);
    }

    #[test]
    fn minute_attempt_reservation_is_atomic_and_charged_before_dispatch() {
        let (_tmp, ws, conn) = fallback_test_workspace(true, 1);
        std::fs::write(ws.data_dir.join("atomic.md"), "Fixture atomic attempt").unwrap();
        lookup_or_request_summary(&ws, &conn, "artifact", "data/atomic.md").unwrap();
        let job = build_artifact_job(&ws, "data/atomic.md").unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let handles: Vec<_> = (0..2).map(|_| {
            let path = ws.db_path.clone();
            let barrier = barrier.clone();
            let job = job.clone();
            std::thread::spawn(move || {
                let c = Connection::open(&path).unwrap();
                c.busy_timeout(Duration::from_secs(5)).unwrap();
                barrier.wait();
                reserve_summary_attempt(&c, &job, 1, Some(2), true, Utc::now).unwrap()
            })
        }).collect();
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|r| matches!(r, AttemptReservation::Reserved(_))).count(), 1);
        assert_eq!(results.iter().filter(|r| **r == AttemptReservation::MinuteFull).count(), 1);
        assert_eq!(calls_in_last_secs(&conn, 60), 1);
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM summarizer_calls WHERE ok=0 AND finished_at IS NULL", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
        let reasoning: Vec<i64> = serde_json::from_str(&db::get_meta(&conn, "summarizer_reasoning_attempts").unwrap()).unwrap();
        assert_eq!(reasoning.len(), 1, "a minute-denied route must not consume hourly reasoning budget");
    }

    #[test]
    fn in_flight_attempt_is_not_failure_but_blocks_other_workers_until_interrupted() {
        let (_tmp, ws, conn) = fallback_test_workspace(true, 20);
        conn.execute("INSERT INTO items(title,created_at,updated_at) VALUES('Fixture item',?1,?1)", [now_iso()]).unwrap();
        let job = PendingSummaryJob { priority: 0, entity_type: "item".into(), entity_id: "1".into(),
            source_hash: "fixture-hash".into(), source_label: "fixture".into(),
            system_prompt: String::new(), user_prompt: String::new() };
        let start = Utc::now();
        let AttemptReservation::Reserved(id) = reserve_summary_attempt(&conn, &job, 20, None, true, || start).unwrap() else { panic!("not reserved") };
        let pending = || lookup_or_request_summary(&ws, &conn, "item", "1").unwrap();
        assert!(matches!(pending(), SummaryLookupOutcome::Pending { last_failure_at: None, .. }));
        let second = db::open_db(&ws.db_path).unwrap();
        assert_eq!(reserve_summary_attempt(&second, &job, 20, None, true, || start + ChronoDuration::seconds(61)).unwrap(), AttemptReservation::EntityBlocked);
        assert!(visible_failed_attempt_at(&conn, "item", "1", None, start + ChronoDuration::seconds(SUMMARY_INTERRUPTED_SECS - 1)).unwrap().is_none());
        assert!(visible_failed_attempt_at(&conn, "item", "1", None, start + ChronoDuration::seconds(SUMMARY_INTERRUPTED_SECS + 1)).unwrap().is_some());
        assert!(!summary_failure_in_backoff_at(&conn, &job, start + ChronoDuration::seconds(SUMMARY_INTERRUPTED_SECS + 1)).unwrap());
        finish_summary_attempt(&conn, id, false).unwrap();
        assert!(matches!(pending(), SummaryLookupOutcome::Pending { last_failure_at: Some(_), .. }));
        // A fallback reservation does not pretend its prior failure disappeared yet.
        let AttemptReservation::Reserved(next) = reserve_summary_attempt(&conn, &job, 20, None, false, Utc::now).unwrap() else { panic!("fallback denied") };
        assert!(matches!(pending(), SummaryLookupOutcome::Pending { last_failure_at: Some(_), .. }));
        finish_summary_attempt(&conn, next, true).unwrap();
        assert!(matches!(pending(), SummaryLookupOutcome::Pending { last_failure_at: None, .. }));
        assert_eq!(calls_in_last_secs(&conn, 60), 2);
    }

    /// Item `id`, moved to `status` the way `item update --status` does it.
    fn moved_item(conn: &Connection, id: i64, status: &str, at: &str) {
        conn.execute("INSERT OR IGNORE INTO items(id,title,created_at,updated_at) VALUES(?1,?2,'2026-11-20T00:00:00Z','2026-11-20T00:00:00Z')", params![id, format!("Item {id}")]).unwrap();
        conn.execute("UPDATE items SET status=?1 WHERE id=?2", params![status, id]).unwrap();
        conn.execute("INSERT INTO events(kind,actor,summary,details_json,created_at) VALUES('item.update','agy','Updated item',?1,?2)",
            params![serde_json::json!({"item_id": id, "status": status}).to_string(), at]).unwrap();
    }

    #[test]
    fn ticker_line_is_written_once_on_request_through_the_normal_route_and_limits() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 20);
        ws.config.summarizer.batch_per_tick = 4;
        moved_item(&conn, 1, "done", "2026-12-02T02:01:00Z");

        // Nothing is generated until the dashboard asks for a row it is showing.
        let mut calls = 0;
        run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, system, _| {
            assert_ne!(system, SYS_COMPLETION_PROMPT, "a ticker line was generated without being asked for");
            mock_summary()
        }).unwrap();
        assert!(get_summary(&conn, "completion", "item:1").unwrap().is_none());

        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "job:1").unwrap(), SummaryLookupOutcome::NotFound(_)),
            "a job has no ticker line of its own");
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "review:1").unwrap(), SummaryLookupOutcome::NotFound(_)));
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "item:1").unwrap(), SummaryLookupOutcome::Pending { .. }));
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "item:1").unwrap(), SummaryLookupOutcome::Pending { .. }));
        let queued: i64 = conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_type='completion'", [], |r| r.get(0)).unwrap();
        assert_eq!(queued, 1, "asking twice queues once");

        let before = calls_in_last_secs(&conn, 60);
        run_summarizer_pass_with(&ws, &conn, false, |api_base, _, _, _, system, user| {
            if system == SYS_COMPLETION_PROMPT {
                calls += 1;
                assert_eq!(api_base, "https://primary.example", "the existing summarizer route");
                assert!(user.contains("Name: Item 1") && user.contains("How it ended: done"), "{user}");
            }
            mock_summary()
        }).unwrap();
        assert_eq!(calls, 1);
        assert!(calls_in_last_secs(&conn, 60) > before, "the call is charged to the shared per-minute limit");
        let SummaryLookupOutcome::Ready(line) = lookup_or_request_summary(&ws, &conn, "completion", "item:1").unwrap() else { panic!("not ready") };
        assert_eq!(line.summary, "Test summary");
        assert_eq!(crate::completions::lookup(&conn, "item:1").unwrap().unwrap().line.as_deref(), Some("Test summary"));
        let queued: i64 = conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_type='completion'", [], |r| r.get(0)).unwrap();
        assert_eq!(queued, 0);

        // Written once: later passes and later asks never call again.
        run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, system, _| {
            assert_ne!(system, SYS_COMPLETION_PROMPT, "a ticker line was generated twice");
            mock_summary()
        }).unwrap();
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "item:1").unwrap(), SummaryLookupOutcome::Ready(_)));

        // The item changes again (reopened and stuck): the row needs a new sentence, asked for and written once more.
        moved_item(&conn, 1, "blocked", "2026-12-02T03:30:00Z");
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "item:1").unwrap(), SummaryLookupOutcome::Pending { .. }));
        let mut again = 0;
        run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, system, user| {
            if system == SYS_COMPLETION_PROMPT { again += 1; assert!(user.contains("just became blocked"), "{user}"); }
            mock_summary()
        }).unwrap();
        assert_eq!(again, 1);
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "item:1").unwrap(), SummaryLookupOutcome::Ready(_)));
        assert!(!load_summary_map_for_workspace_scoped(&ws, &conn, &SummaryScope { include_globals: true, ..Default::default() })
            .unwrap().contains_key("completion"), "ticker lines travel in `completions`, not in the snapshot's summaries");
        assert!(!load_summary_map_for_workspace(&ws, &conn).unwrap().contains_key("completion"), "nor in the full snapshot's");
        assert!(get_summary(&conn, "completion", "item:1").unwrap().is_some());
    }

    #[test]
    fn ticker_line_request_is_dropped_when_its_completion_is_gone_and_capped_at_eight() {
        let (_tmp, ws, conn) = fallback_test_workspace(true, 20);
        for id in 1..=10 { moved_item(&conn, id, "done", "2026-12-02T02:00:00Z"); }
        for id in 1..=10 {
            assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", &format!("item:{id}")).unwrap(), SummaryLookupOutcome::Pending { .. }));
        }
        let queued: i64 = conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_type='completion'", [], |r| r.get(0)).unwrap();
        assert_eq!(queued, 8);
        conn.execute("DELETE FROM items", []).unwrap();
        let pending = collect_all_pending_jobs(&ws, &conn, &BTreeMap::new(), false).unwrap();
        assert!(!pending.iter().any(|j| j.entity_type == "completion"));
        let queued: i64 = conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_type='completion'", [], |r| r.get(0)).unwrap();
        assert_eq!(queued, 0);
    }

    #[test]
    fn ticker_line_rules_ask_for_a_short_title_then_a_fragment() {
        let p = SYS_COMPLETION_PROMPT;
        for rule in ["\"Title: detail\"", "Title: 2 to 5 plain words", "a colon and one space", "No full stop at the end", "at most 100 characters",
            "exactly one \": \"", "new work item: what it is for", "became blocked: what it is waiting on", "milestone closed: that is a release. What shipped",
            "If a merge landed: what landed", "Do not repeat the kind, the number or the status word", "Mail unread fix: chat read marks now count for mail sent to you"] {
            assert!(p.contains(rule), "the ticker rules no longer say: {rule}");
        }
        assert!(!p.contains("exactly one plain sentence"), "the one-sentence rule is gone");
        // The reply is still the JSON every summary uses, so nothing else about parsing or storing changes.
        assert!(p.contains(r#"Return ONLY valid JSON: {"short_title":"...","summary":"..."}"#));
        let parsed = parse_llm_json_response_v2(
            r#"{"choices":[{"message":{"content":"{\"short_title\":\"Mail unread fix\",\"summary\":\"Mail unread fix: chat read marks now count for mail sent to you\"}"}}]}"#,
        ).unwrap();
        assert_eq!(parsed.summary, "Mail unread fix: chat read marks now count for mail sent to you");
    }

    #[test]
    fn ticker_line_is_off_when_the_summarizer_is_off() {
        let (_tmp, ws, conn) = temp_workspace();
        moved_item(&conn, 1, "done", "2026-12-02T02:00:00Z");
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", "item:1").unwrap(), SummaryLookupOutcome::Disabled { .. }));
        let queued: i64 = conn.query_row("SELECT COUNT(*) FROM summary_requests", [], |r| r.get(0)).unwrap();
        assert_eq!(queued, 0);
    }

    #[test]
    fn reservation_failure_never_dispatches_and_rolls_back_reasoning_budget() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 3);
        ws.config.summarizer.reasoning_effort = Some("high".into());
        ws.config.summarizer.max_reasoning_calls_per_hour = 3;
        std::fs::write(ws.data_dir.join("reserve.md"), "Fixture reserve attempt").unwrap();
        lookup_or_request_summary(&ws, &conn, "artifact", "data/reserve.md").unwrap();
        conn.execute_batch("CREATE TRIGGER fail_attempt BEFORE INSERT ON summarizer_calls
            BEGIN SELECT RAISE(ABORT,'fixture rejected reservation'); END;").unwrap();
        assert!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
            panic!("dispatched without durable reservation")
        }).is_err());
        assert_eq!(calls_in_last_secs(&conn, 60), 0);
        assert!(db::get_meta(&conn, "summarizer_reasoning_attempts").is_none());
        let job = build_artifact_job(&ws, "data/reserve.md").unwrap();
        conn.execute_batch("DROP TRIGGER fail_attempt; DROP TABLE summarizer_calls;").unwrap();
        assert!(reserve_summary_attempt(&conn, &job, 3, None, true, Utc::now).is_err());
        assert!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
            panic!("dispatched despite invalid call table")
        }).is_err());
    }

    #[test]
    fn failed_save_and_failed_retry_write_delay_only_the_failed_entities() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 100);
        ws.config.summarizer.batch_per_tick = 20;
        for n in 0..20 {
            let filename = format!("bad-{n:02}.md");
            std::fs::write(ws.data_dir.join(&filename), "Fixture failing save").unwrap();
            lookup_or_request_summary(&ws, &conn, "artifact", &format!("data/{filename}")).unwrap();
        }
        conn.execute("UPDATE summary_requests SET requested_at='2000-01-01T00:00:00Z'", []).unwrap();
        conn.execute_batch("CREATE TRIGGER fail_bad_summary BEFORE INSERT ON llm_summaries
            WHEN NEW.entity_id LIKE 'data/bad-%' BEGIN SELECT RAISE(ABORT,'fixture rejected save'); END;
            CREATE TRIGGER fail_retry BEFORE INSERT ON summarizer_retries
            BEGIN SELECT RAISE(ABORT,'fixture rejected retry'); END;").unwrap();
        let mut called = 0;
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| {
            called += 1;
            // All calls are visible and pessimistically charged before I/O.
            assert_eq!(calls_in_last_secs(&conn, 60), called);
            mock_summary()
        }).unwrap(), 0);
        assert_eq!(called, 20);
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM summarizer_calls WHERE ok=0 AND finished_at IS NOT NULL", [], |r| r.get::<_, i64>(0)).unwrap(), 20);
        std::fs::write(ws.data_dir.join("good.md"), "Fixture good save").unwrap();
        lookup_or_request_summary(&ws, &conn, "artifact", "data/good.md").unwrap();
        // Simulate long-running calls: reservation time is old, failure time recent.
        let old_start = (Utc::now() - ChronoDuration::minutes(2)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute("UPDATE summarizer_calls SET created_at=?1", [&old_start]).unwrap();
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, user| {
            assert!(user.contains("Fixture good save"));
            mock_summary()
        }).unwrap(), 1);
        assert!(get_summary(&conn, "artifact", "data/good.md").unwrap().is_some());
        assert!(last_failed_attempt_at(&conn, "artifact", "data/bad-00.md").unwrap().unwrap() > summary_failure_cutoff());
        assert_eq!(run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, _| panic!("premature retry")).unwrap(), 0);
    }

    #[test]
    fn schema_v20_preserves_legacy_call_history() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("old.db");
        {
            let c = db::open_db(&path).unwrap();
            c.execute_batch("DROP TRIGGER IF EXISTS trg_schema_meta_no_downgrade_insert;
                DROP TRIGGER IF EXISTS trg_schema_meta_no_downgrade_update;
                ALTER TABLE summarizer_calls DROP COLUMN finished_at;
                ALTER TABLE summarizer_calls DROP COLUMN source_hash;
                UPDATE schema_meta SET value='20' WHERE key='version';
                INSERT INTO summarizer_calls(entity_type,entity_id,ok,created_at)
                VALUES('artifact','old.md',0,'2026-11-30T01:01:00Z');").unwrap();
        }
        for _ in 0..2 {
            let c = db::open_db(&path).unwrap();
            assert_eq!(last_failed_attempt_at(&c, "artifact", "old.md").unwrap().as_deref(), Some("2026-11-30T01:01:00Z"));
            assert_eq!(db::get_meta(&c, "version").as_deref(), Some(db::SCHEMA_VERSION));
        }
    }

    #[test]
    fn artifact_queue_skips_other_kinds_and_cooling_documents() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 20);
        ws.config.summarizer.batch_per_tick = 2;
        // Non-artifact rows can live forever; they must never occupy document slots.
        for n in 0..20 {
            enqueue_summary_request(&conn, "item", &n.to_string()).unwrap();
        }
        for n in 0..20 {
            let path = format!("data/wait-{n:02}.md");
            std::fs::write(ws.data_dir.join(format!("wait-{n:02}.md")), "Fixture waiting artifact").unwrap();
            assert!(matches!(lookup_or_request_summary(&ws, &conn, "artifact", &path).unwrap(),
                SummaryLookupOutcome::Pending { .. }));
            let job = build_artifact_job(&ws, &path).unwrap();
            record_summary_failure(&conn, &job, Utc::now()).unwrap();
        }
        conn.execute("UPDATE summary_requests SET requested_at='2000-01-01T00:00:00Z'", []).unwrap();
        let good = "data/good.md";
        std::fs::write(ws.data_dir.join("good.md"), "Fixture ready artifact").unwrap();
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "artifact", good).unwrap(),
            SummaryLookupOutcome::Pending { .. }));
        // The new request must be among the first 20 documents despite 20
        // older requests waiting on retries and 20 permanently queued items.
        let jobs = collect_all_pending_jobs(&ws, &conn, &BTreeMap::new(), false).unwrap();
        assert!(jobs.iter().any(|j| j.entity_id == good));
        let mut calls = 0;
        let saved = run_summarizer_pass_with(&ws, &conn, false, |_, _, _, _, _, user| {
            calls += 1;
            assert!(user.contains("Fixture ready artifact"));
            mock_summary()
        }).unwrap();
        assert_eq!((saved,calls), (1,1));
        // Backoff is exponential and bounded for unchanged failed content.
        let job = build_artifact_job(&ws, "data/wait-00.md").unwrap();
        for count in 2..=8 {
            let at = Utc::now();
            record_summary_failure(&conn, &job, at).unwrap();
            let (failures, last, next): (u32,String,String) = conn.query_row(
                "SELECT failures,last_failure_at,retry_at FROM summarizer_retries WHERE entity_id=?1",
                [&job.entity_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
            ).unwrap();
            assert_eq!(failures,count.min(7));
            let delta = DateTime::parse_from_rfc3339(&next).unwrap()
                .signed_duration_since(DateTime::parse_from_rfc3339(&last).unwrap()).num_seconds();
            assert_eq!(delta, retry_delay_secs(count));
        }
        assert_eq!(retry_delay_secs(1),60);
        assert_eq!(retry_delay_secs(2),120);
        assert_eq!(retry_delay_secs(8),3600);
        // A changed artifact resets waiting and failure display immediately.
        std::fs::write(ws.data_dir.join("wait-00.md"), "Fixture changed artifact").unwrap();
        assert!(matches!(lookup_or_request_summary(&ws, &conn, "artifact", &job.entity_id).unwrap(),
            SummaryLookupOutcome::Pending { last_failure_at: None, .. }));
        let changed = build_artifact_job(&ws, &job.entity_id).unwrap();
        assert_ne!(changed.source_hash,job.source_hash);
        assert!(!summary_failure_in_backoff(&conn,&changed).unwrap());
        record_summary_failure(&conn, &changed, Utc::now()).unwrap();
        assert_eq!(conn.query_row("SELECT failures FROM summarizer_retries WHERE entity_id=?1",
            [&job.entity_id], |r| r.get::<_,u32>(0)).unwrap(),1);
    }

    #[test]
    fn artifact_cache_cleanup_preserves_newer_queued_hash() {
        let (_tmp, ws, conn) = fallback_test_workspace(true, 20);
        let path = "data/doc.md";
        let file = ws.data_dir.join("doc.md");
        std::fs::write(&file, "Version one").unwrap();
        let old = build_artifact_job(&ws,path).unwrap();
        let save = |job: &PendingSummaryJob| upsert_summary_full_v2(&conn,"artifact",path,
            &job.source_hash, "Fixture", "Summary", None, &[], &[], None,None,false,"fixture");
        save(&old).unwrap();
        // Simulate a GET's insert after a matching summary was cached.
        enqueue_summary_request_for_hash(&conn,"artifact",path,Some(&old.source_hash)).unwrap();
        let existing = load_summary_map(&conn).unwrap();
        assert!(!collect_all_pending_jobs(&ws,&conn,&existing,false).unwrap()
            .iter().any(|j| j.entity_id==path));
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_id=?1",
            [path], |r| r.get::<_,i64>(0)).unwrap(),0);
        std::fs::write(&file,"Version two").unwrap();
        assert!(matches!(lookup_or_request_summary(&ws,&conn,"artifact",path).unwrap(),
            SummaryLookupOutcome::Pending { .. }));
        let new = build_artifact_job(&ws,path).unwrap();
        assert_ne!(new.source_hash,old.source_hash);
        // An in-flight result for the older hash cannot clear the new request.
        save(&old).unwrap();
        assert_eq!(conn.query_row("SELECT source_hash FROM summary_requests WHERE entity_id=?1",
            [path], |r| r.get::<_,String>(0)).unwrap(),new.source_hash);
        let existing = load_summary_map(&conn).unwrap();
        assert!(collect_all_pending_jobs(&ws,&conn,&existing,false).unwrap()
            .iter().any(|j| j.entity_id==path && j.source_hash==new.source_hash));
        save(&new).unwrap();
        assert_eq!(conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_id=?1",
            [path], |r| r.get::<_,i64>(0)).unwrap(),0);
    }

    #[test]
    fn summary_request_error_classifier_and_index() {
        let response = ureq::Response::new(404, "Not Found", "{}").unwrap();
        let err = ureq::Error::Status(404,response);
        assert!(retryable_request_failure("https://openrouter.ai/api/v1",&err));
        assert!(!retryable_request_failure("https://api.deepseek.com",&err));
        let (_tmp,_ws,conn)=temp_workspace();
        let index: i64 = conn.query_row(
            "SELECT COUNT(*) FROM pragma_index_list('summarizer_calls') WHERE name='idx_summarizer_calls_entity'",
            [], |r| r.get(0)).unwrap();
        assert_eq!(index,1);
        let bad = r#"{"choices":[{"message":{"content":"PRIVATE_FIXTURE_MARKER is not JSON"}}]}"#;
        let message = parse_llm_json_response_v2(bad).unwrap_err().to_string();
        assert!(message.contains("not valid JSON"));
        assert!(!message.contains("PRIVATE_FIXTURE_MARKER"));
    }

    #[test]
    fn retry_schema_upgrades_legacy_queue_without_losing_requests() {
        let tmp=tempfile::tempdir().unwrap();
        let path=tmp.path().join("legacy.db");
        {
            let conn=Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE summary_requests(entity_type TEXT NOT NULL, entity_id TEXT NOT NULL,
                   priority INTEGER NOT NULL DEFAULT 0, requested_at TEXT NOT NULL,
                   PRIMARY KEY(entity_type,entity_id));
                 INSERT INTO summary_requests VALUES('artifact','data/legacy.md',0,'2026-11-30T00:00:00Z');"
            ).unwrap();
        }
        let conn=db::open_db(&path).unwrap();
        let (at,hash):(String,Option<String>)=conn.query_row(
            "SELECT requested_at,source_hash FROM summary_requests WHERE entity_id='data/legacy.md'",
            [], |r| Ok((r.get(0)?,r.get(1)?)),
        ).unwrap();
        assert_eq!(at,"2026-11-30T00:00:00Z");
        assert!(hash.is_none());
        assert_eq!(db::get_meta(&conn,"version").as_deref(),Some(db::SCHEMA_VERSION));
        let retries:i64=conn.query_row("SELECT COUNT(*) FROM summarizer_retries",[],|r|r.get(0)).unwrap();
        assert_eq!(retries,0);
    }

    #[test]
    fn summarizer_four_route_order_and_high_reasoning_payload() {
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 20);
        let cfg = &mut ws.config.summarizer;
        cfg.api_base = "https://openrouter.ai/api/v1".into();
        cfg.model = "openai/gpt-6.2-astra".into();
        cfg.reasoning_effort = Some("high".into());
        let shared_key = cfg.api_key_file.clone().unwrap();
        let direct_key = cfg.fallbacks[0].api_key_file.clone();
        cfg.fallbacks = vec![
            crate::config::SummarizerFallbackConfig {
                api_base: cfg.api_base.clone(),
                model: "anthropic/claude-opus-5.5".into(),
                api_key_file: shared_key.clone(),
                reasoning_effort: Some("high".into()),
            },
            crate::config::SummarizerFallbackConfig {
                api_base: cfg.api_base.clone(),
                model: "deepseek/deepseek-v4.1-flash-1017".into(),
                api_key_file: shared_key,
                reasoning_effort: None,
            },
            crate::config::SummarizerFallbackConfig {
                api_base: "https://api.deepseek.com".into(),
                model: "deepseek-flash".into(),
                api_key_file: direct_key,
                reasoning_effort: None,
            },
        ];
        let or_marker = "sk-or-v1-INVALID_FOUR_ROUTE_TEST_FIXTURE";
        db::log_event(
            &conn,
            "test",
            "test",
            &format!("four-route-marker test-primary-key test-fallback-key {or_marker}"),
            None,
        )
        .unwrap();
        let mut attempted = Vec::new();
        let saved = run_summarizer_pass_with(
            &ws,
            &conn,
            true,
            |base, model, key, effort, system, user| {
                attempted.push(model.to_string());
                assert!(user.contains("four-route-marker"));
                for prompt in [system, user] {
                    assert!(!prompt.contains("test-primary-key"));
                    assert!(!prompt.contains("test-fallback-key"));
                    assert!(!prompt.contains(or_marker));
                }
                let payload = summary_payload(base, model, effort, system, user);
                if base.contains("openrouter.ai") {
                    assert_eq!(key, "test-primary-key");
                    assert!(payload.get("provider").is_none(), "defer provider routing to the operator key");
                    if model.starts_with("openai/") || model.starts_with("anthropic/") {
                        assert_eq!(payload["reasoning"]["effort"], "high");
                        assert_eq!(payload["max_tokens"], 8192);
                        assert!(payload.get("temperature").is_none());
                    } else {
                        assert_eq!(payload["reasoning"]["enabled"], false);
                    }
                    return Err(RetryableLlmError("upstream unavailable".into()).into());
                }
                assert_eq!(key, "test-fallback-key");
                assert_eq!(payload["thinking"]["type"], "disabled");
                assert!(payload.get("provider").is_none());
                mock_summary()
            },
        )
        .unwrap();
        assert_eq!(saved, 1);
        assert_eq!(
            attempted,
            [
                "openai/gpt-6.2-astra",
                "anthropic/claude-opus-5.5",
                "deepseek/deepseek-v4.1-flash-1017",
                "deepseek-flash"
            ]
        );
        assert_eq!(calls_in_last_secs(&conn, 60), 4);
    }

    #[test]
    fn test_operator_uploads_excluded_from_review_reports_symlinks_and_prompts() {
        let (_tmp, ws, conn) = temp_workspace();
        let upload_dir = ws.data_dir.join("2026/11/30/operator-uploads");
        std::fs::create_dir_all(&upload_dir).unwrap();
        let secret_upload = upload_dir.join("deadbeef.txt");
        let secret_marker = "TOP_SECRET_OPERATOR_UPLOAD_CONTENT_8842";
        std::fs::write(&secret_upload, format!("private upload: {secret_marker}\n")).unwrap();

        // Also create a symlink outside operator-uploads pointing INTO operator-uploads
        let link_path = ws.data_dir.join("2026/11/30/sneaky-review-report.md");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&secret_upload, &link_path).unwrap();

        assert!(is_operator_upload_path(&ws, &secret_upload));
        assert!(is_operator_upload_path(
            &ws,
            Path::new("data/2026/11/30/operator-uploads/deadbeef.txt")
        ));
        #[cfg(unix)]
        assert!(is_operator_upload_path(&ws, &link_path));

        // Direct report & artifact readers must refuse operator-uploads (direct + symlink)
        assert!(read_report_head(&ws, "data/2026/11/30/operator-uploads/deadbeef.txt", 1000, &|s| s.to_string()).is_none());
        assert!(read_report_head(&ws, secret_upload.to_str().unwrap(), 1000, &|s| s.to_string()).is_none());
        #[cfg(unix)]
        {
            assert!(read_report_head(&ws, "data/2026/11/30/sneaky-review-report.md", 1000, &|s| s.to_string()).is_none());
            assert!(build_artifact_job(&ws, "data/2026/11/30/sneaky-review-report.md").is_none());
        }

        // Insert a review whose report_path points into operator-uploads AND summary embeds the path
        let now = crate::models::now_iso();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, status, summary, report_path, created_at, updated_at)
             VALUES ('code', 'agy', 'codex', 'changes_requested',
                     'See /tmp/work/data/2026/11/30/operator-uploads/deadbeef.txt for screenshot',
                     ?1, ?2, ?2)",
            params![secret_upload.to_str().unwrap(), now],
        )
        .unwrap();

        let existing = BTreeMap::new();
        let pending = collect_all_pending_jobs(&ws, &conn, &existing, false).unwrap();
        let rv_job = pending
            .iter()
            .find(|j| j.entity_type == "review")
            .expect("review job should still exist for review metadata");
        assert!(
            !rv_job.user_prompt.contains(secret_marker),
            "operator upload file contents MUST NEVER leak into review summarizer prompt: {}",
            rv_job.user_prompt
        );
        assert!(
            !rv_job.user_prompt.contains("operator-uploads/"),
            "operator upload path MUST be sanitized in external prompts: {}",
            rv_job.user_prompt
        );
        assert_eq!(
            rv_job.source_label, "review status + counts",
            "excluded report must not be labeled as report excerpt"
        );
    }

    #[test]
    fn test_private_and_legacy_ocr_diag_paths_stripped_from_all_llm_prompts() {
        let (_tmp, ws, conn) = temp_workspace();
        let priv_dir = ws.work_dir.join("private/ocr-diag/2026/12/01");
        std::fs::create_dir_all(&priv_dir).unwrap();
        let priv_file = priv_dir.join("ocr-diag-review-701-r1-1700000000001.json");
        let priv_marker = "PRIVATE_OCR_DIAG_BODY_SHOULD_NEVER_LEAK_701";
        std::fs::write(&priv_file, format!("{{\"secret\":\"{priv_marker}\"}}\n")).unwrap();

        let leg_dir = ws.data_dir.join("2026/12/01");
        std::fs::create_dir_all(&leg_dir).unwrap();
        let leg_file = leg_dir.join("ocr-diag-review-702-r1-1700000000002.json");
        let leg_marker = "LEGACY_OCR_DIAG_BODY_SHOULD_NEVER_LEAK_702";
        std::fs::write(&leg_file, format!("{{\"legacy\":\"{leg_marker}\"}}\n")).unwrap();

        // Direct readers must refuse both private and legacy OCR diag files
        assert!(read_report_head(&ws, "private/ocr-diag/2026/12/01/ocr-diag-review-701-r1-1700000000001.json", 1000, &|s| s.to_string()).is_none());
        assert!(read_report_head(&ws, "data/2026/12/01/ocr-diag-review-702-r1-1700000000002.json", 1000, &|s| s.to_string()).is_none());
        assert!(build_artifact_job(&ws, "data/2026/12/01/ocr-diag-review-702-r1-1700000000002.json").is_none());

        // Seed historical DB rows (events, reviews, messages) carrying both private & legacy diag paths
        let now = crate::models::now_iso();
        conn.execute(
            "INSERT INTO events (kind, actor, summary, details_json, created_at)
             VALUES ('review.ocr_fallback', 'claude',
                     'OCR review #701 fell back (diag: private/ocr-diag/2026/12/01/ocr-diag-review-701-r1-1700000000001.json)',
                     '{\"diag_path\":\"private/ocr-diag/2026/12/01/ocr-diag-review-701-r1-1700000000001.json\"}', ?1)",
            params![now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO events (kind, actor, summary, details_json, created_at)
             VALUES ('review.ocr_fallback', 'codex',
                     'Legacy event referencing data/2026/12/01/ocr-diag-review-702-r1-1700000000002.json directly',
                     NULL, ?1)",
            params![now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reviews (kind, author_peer, reviewer_peer, status, summary, report_path, ocr_error, created_at, updated_at)
             VALUES ('code', 'agy', 'codex', 'pending',
                     'Fallback summary mentioning private/ocr-diag/2026/12/01/ocr-diag-review-701-r1-1700000000001.json',
                     ?1,
                     'timeout (diag: private/ocr-diag/2026/12/01/ocr-diag-review-701-r1-1700000000001.json)',
                     ?2, ?2)",
            params![priv_file.to_str().unwrap(), now],
        )
        .unwrap();

        let existing = BTreeMap::new();
        let pending = collect_all_pending_jobs(&ws, &conn, &existing, true).unwrap();
        assert!(
            !pending.iter().any(|j| j.entity_type == "digest"),
            "the since-you-last-looked digest is gone and must never be summarized"
        );
        assert!(
            pending.iter().any(|j| j.entity_type == "pulse"),
            "expected pulse summary job covering events"
        );
        assert!(
            pending.iter().any(|j| j.entity_type == "review"),
            "expected review summary job"
        );
        for job in &pending {
            for forbidden in [
                "private/ocr-diag",
                "ocr-diag-review-",
                "ocr-diag-review-701",
                "ocr-diag-review-702",
                priv_marker,
                leg_marker,
            ] {
                assert!(
                    !job.user_prompt.contains(forbidden),
                    "job {}/{} leaked {forbidden:?} in LLM prompt: {}",
                    job.entity_type,
                    job.entity_id,
                    job.user_prompt
                );
            }
        }
    }

    #[test]
    fn item_comments_invalidate_hash_and_require_blocked_reason_on_blocked_items() {
        let (_tmp, ws, conn) = temp_workspace();
        let now = crate::models::now_iso();
        conn.execute(
            "INSERT INTO items (kind, priority, status, owner_peer, title, body, created_at, updated_at)
             VALUES ('task', 'p1', 'blocked', 'agy', 'Ship blocked card summaries', 'Needs blocker surfaced', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let blocked_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (kind, priority, status, owner_peer, title, body, created_at, updated_at)
             VALUES ('task', 'p2', 'in_progress', 'codex', 'Normal active item', 'Steady progress', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let active_id = conn.last_insert_rowid();

        let existing = BTreeMap::new();
        let jobs_before = collect_all_pending_jobs(&ws, &conn, &existing, false).unwrap();
        let blocked_before = jobs_before
            .iter()
            .find(|j| j.entity_type == "item" && j.entity_id == blocked_id.to_string())
            .expect("blocked item job expected")
            .clone();
        let active_job = jobs_before
            .iter()
            .find(|j| j.entity_type == "item" && j.entity_id == active_id.to_string())
            .expect("active item job expected");

        // Non-blocked commentless items must preserve the exact legacy source_hash so upgrading
        // does not churn cached summaries for active/open items.
        let legacy_active_hash = content_hash(
            "item|task|in_progress|codex|Normal active item|Steady progress|m:None|r:None|b:",
        );
        assert_eq!(
            active_job.source_hash, legacy_active_hash,
            "non-blocked item without comments must preserve legacy source_hash"
        );
        let legacy_blocked_hash = content_hash(
            "item|task|blocked|agy|Ship blocked card summaries|Needs blocker surfaced|m:None|r:None|b:",
        );
        assert_ne!(
            blocked_before.source_hash, legacy_blocked_hash,
            "blocked item hash must refresh for the blocked-reason instruction"
        );

        assert_eq!(blocked_before.source_label, "item + status + blockers");
        assert!(blocked_before.user_prompt.contains("Recent comments: (none)"));
        assert!(
            blocked_before.user_prompt.contains("Status is blocked")
                && blocked_before
                    .user_prompt
                    .contains("`Blockers`, `Body`, or `Recent comments`")
                && blocked_before
                    .user_prompt
                    .contains("\"Blocked; reason not recorded\""),
            "blocked item prompt must cite Blockers/Body/Recent comments and fallback text: {}",
            blocked_before.user_prompt
        );
        assert!(
            !active_job.user_prompt.contains("Status is blocked"),
            "non-blocked item should not carry blocked-only instruction: {}",
            active_job.user_prompt
        );

        // Cache the pre-comment summary so we can verify comment addition marks it stale and re-enqueues.
        upsert_summary_full_v2(
            &conn,
            "item",
            &blocked_id.to_string(),
            &blocked_before.source_hash,
            "Blocked summary card",
            "Old summary without comment.",
            None,
            &[],
            &[],
            None,
            Some(&blocked_before.source_label),
            false,
            "fixture",
        )
        .unwrap();

        // Add a "Blocked on: ..." comment and collect again.
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, 'agy', ?2, ?3)",
            params![blocked_id, "Blocked on: waiting for upstream tokenizer PR #42", now],
        )
        .unwrap();

        let existing_after = load_summary_map(&conn).unwrap();
        let jobs_after = collect_all_pending_jobs(&ws, &conn, &existing_after, false).unwrap();
        let blocked_after = jobs_after
            .iter()
            .find(|j| j.entity_type == "item" && j.entity_id == blocked_id.to_string())
            .expect("adding comment must re-enqueue item summary job");

        assert_ne!(
            blocked_after.source_hash, blocked_before.source_hash,
            "adding a comment must invalidate source_hash"
        );
        assert_eq!(
            blocked_after.source_label,
            "item + status + blockers + comments"
        );
        assert!(
            blocked_after
                .user_prompt
                .contains("Recent comments:\n- agy: Blocked on: waiting for upstream tokenizer PR #42"),
            "prompt must include latest comment: {}",
            blocked_after.user_prompt
        );
        assert!(
            blocked_after.user_prompt.contains("Status is blocked")
                && blocked_after
                    .user_prompt
                    .contains("`Blockers`, `Body`, or `Recent comments`")
                && blocked_after
                    .user_prompt
                    .contains("\"Blocked; reason not recorded\""),
            "blocked instruction must remain present after comments added"
        );
        assert!(
            get_summary(&conn, "item", &blocked_id.to_string())
                .unwrap()
                .expect("cached summary should exist")
                .stale,
            "existing summary must be marked stale when a new comment invalidates source_hash"
        );
    }

    #[test]
    fn item_comments_are_redacted_chronological_and_bounded_to_latest_three() {
        let (_tmp, ws, conn) = fallback_test_workspace(true, 20);
        let now = crate::models::now_iso();
        conn.execute(
            "INSERT INTO items (kind, priority, status, owner_peer, title, body, created_at, updated_at)
             VALUES ('bug', 'p1', 'blocked', 'claude', 'Redaction and bounds check', 'Body', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let item_id = conn.last_insert_rowid();

        let secret_token = "sk-or-v1-INVALID_ITEM_COMMENT_SECRET_FIXTURE_99";
        let long_author = format!("alice\n  bob\t{}AUTHOR_TAIL_CLAMPED", "z".repeat(50));
        let long_comment = format!(
            "comment-5-latest {} TAIL_MUST_BE_TRUNCATED_OUT",
            "x".repeat(300)
        );
        let fixtures = [
            ("agy", "comment-1-oldest-dropped"),
            ("codex", "comment-2-also-dropped"),
            (
                "claude",
                &format!("comment-3-kept leaked {secret_token} and test-primary-key"),
            ),
            (
                "operator\n  line2",
                "comment-4-kept\n  multiline\nAttachment: /tmp/work/data/2026/12/01/operator-uploads/img.png\nstill visible",
            ),
            (&long_author, &long_comment),
        ];
        for (author, body) in fixtures {
            conn.execute(
                "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![item_id, author, body, now],
            )
            .unwrap();
        }

        let existing = BTreeMap::new();
        let jobs = collect_all_pending_jobs(&ws, &conn, &existing, false).unwrap();
        let job = jobs
            .iter()
            .find(|j| j.entity_type == "item" && j.entity_id == item_id.to_string())
            .expect("item job expected");

        assert!(!job.user_prompt.contains("comment-1-oldest-dropped"));
        assert!(!job.user_prompt.contains("comment-2-also-dropped"));
        assert!(!job.user_prompt.contains(secret_token));
        assert!(!job.user_prompt.contains("test-primary-key"));
        assert!(!job.user_prompt.contains("operator-uploads/"));
        assert!(!job.user_prompt.contains("TAIL_MUST_BE_TRUNCATED_OUT"));
        assert!(!job.user_prompt.contains("AUTHOR_TAIL_CLAMPED"));

        let pos3 = job
            .user_prompt
            .find("- claude: comment-3-kept")
            .expect("comment 3 should be included");
        let pos4 = job
            .user_prompt
            .find("- operator line2: comment-4-kept multiline still visible")
            .expect("comment 4 should collapse author & body newlines onto one line");
        let expected_author5 = truncate_input(&format!("alice bob {}", "z".repeat(50)), 40);
        assert_eq!(expected_author5.chars().count(), 40);
        let comment5_prefix = format!("- {expected_author5}: ");
        let pos5 = job
            .user_prompt
            .find(&format!("{comment5_prefix}comment-5-latest "))
            .expect("comment 5 should clamp author to 40 chars on one line");
        assert!(
            pos3 < pos4 && pos4 < pos5,
            "latest 3 comments must be rendered in chronological order: {}",
            job.user_prompt
        );

        let comment5_line = job
            .user_prompt
            .lines()
            .find(|l| l.starts_with(&comment5_prefix))
            .expect("comment 5 line expected");
        let snippet5 = comment5_line
            .strip_prefix(&comment5_prefix)
            .expect("author prefix expected");
        assert_eq!(
            snippet5.chars().count(),
            240,
            "overlong comment body should be truncated cleanly to 240 chars"
        );
    }

    #[test]
    fn item_comments_single_pass_grouping_and_fail_closed_on_query_error() {
        let (_tmp, ws, conn) = temp_workspace();
        let now = crate::models::now_iso();
        conn.execute(
            "INSERT INTO items (kind, priority, status, owner_peer, title, body, created_at, updated_at)
             VALUES ('task', 'p1', 'in_progress', 'agy', 'Item Alpha', 'Alpha body', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let item_a = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO items (kind, priority, status, owner_peer, title, body, created_at, updated_at)
             VALUES ('task', 'p1', 'blocked', 'codex', 'Item Beta', 'Beta body', ?1, ?1)",
            params![now],
        )
        .unwrap();
        let item_b = conn.last_insert_rowid();

        // Interleave comments across both items (>3 on A, 2 usable + 1 attachment-only on B).
        let interleaved = [
            (item_a, "agy", "alpha-1-dropped"),
            (item_b, "codex", "beta-1-kept"),
            (item_a, "agy", "alpha-2-kept"),
            (item_b, "codex", "Blocked on: beta-2-kept"),
            (item_a, "claude", "alpha-3-kept"),
            (item_b, "   \n\t ", "Attachment: /tmp/work/data/2026/12/01/operator-uploads/a.png"),
            (item_a, "   ", "alpha-4-latest"),
        ];
        for (iid, author, body) in interleaved {
            conn.execute(
                "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![iid, author, body, now],
            )
            .unwrap();
        }

        let jobs = collect_all_pending_jobs(&ws, &conn, &BTreeMap::new(), false).unwrap();
        let job_a = jobs
            .iter()
            .find(|j| j.entity_type == "item" && j.entity_id == item_a.to_string())
            .expect("item A job expected");
        let job_b = jobs
            .iter()
            .find(|j| j.entity_type == "item" && j.entity_id == item_b.to_string())
            .expect("item B job expected");

        assert!(!job_a.user_prompt.contains("alpha-1-dropped"));
        assert!(!job_a.user_prompt.contains("beta-"));
        assert!(job_a.user_prompt.contains(
            "Recent comments:\n- agy: alpha-2-kept\n- claude: alpha-3-kept\n- unknown: alpha-4-latest"
        ));

        assert!(!job_b.user_prompt.contains("alpha-"));
        assert!(job_b
            .user_prompt
            .contains("Recent comments:\n- codex: beta-1-kept\n- codex: Blocked on: beta-2-kept"));

        // Cache valid summaries for both items, then test fail-closed on BOTH row-decode error and
        // query/prepare error: neither may emit item jobs or mark cached summaries stale.
        for job in [job_a, job_b] {
            upsert_summary_full_v2(
                &conn,
                "item",
                &job.entity_id,
                &job.source_hash,
                "Cached title",
                "Cached summary",
                None,
                &[],
                &[],
                None,
                Some(&job.source_label),
                false,
                "fixture",
            )
            .unwrap();
        }

        // Case 1: row-decode error (NULL body in item_comments) must fail closed.
        conn.execute_batch(
            "DROP TABLE item_comments;
             CREATE TABLE item_comments (id INTEGER PRIMARY KEY AUTOINCREMENT, item_id INTEGER, author TEXT, body TEXT, created_at TEXT);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, 'agy', NULL, ?2)",
            params![item_a, now],
        )
        .unwrap();
        let existing_cached = load_summary_map(&conn).unwrap();
        let jobs_decode_err = collect_all_pending_jobs(&ws, &conn, &existing_cached, false).unwrap();
        assert!(
            !jobs_decode_err.iter().any(|j| j.entity_type == "item"),
            "row-decode failure must skip item summaries instead of emitting partial comment data"
        );
        assert!(
            !get_summary(&conn, "item", &item_a.to_string()).unwrap().unwrap().stale,
            "cached summary must remain fresh on comment decode failure"
        );
        assert!(
            !get_summary(&conn, "item", &item_b.to_string()).unwrap().unwrap().stale,
            "cached summary for sibling item must remain fresh on comment decode failure"
        );

        // Early-exit check: once every requested item hits 3 usable comments, scanning stops
        // before stepping into older rows (even with duplicate item_ids in the input slice).
        for label in ["newer-1", "newer-2", "newer-3"] {
            conn.execute(
                "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, 'agy', ?2, ?3)",
                params![item_a, label, now],
            )
            .unwrap();
        }
        let early = fetch_recent_item_comments(&conn, &[item_a, item_a], &|s| s.to_string(), &|s| s.to_string())
            .expect("early exit must stop after 3 usable comments without stepping older NULL row");
        assert_eq!(
            early.get(&item_a).map(Vec::as_slice),
            Some(
                &[
                    "agy: newer-1".to_string(),
                    "agy: newer-2".to_string(),
                    "agy: newer-3".to_string(),
                ][..]
            )
        );

        // Case 2: prepare/missing-table error must also fail closed and log a warning.
        conn.execute_batch("DROP TABLE item_comments;").unwrap();
        let jobs_drop_err = collect_all_pending_jobs(&ws, &conn, &existing_cached, false).unwrap();
        assert!(
            !jobs_drop_err.iter().any(|j| j.entity_type == "item"),
            "query failure must skip item summaries"
        );
        assert!(
            !get_summary(&conn, "item", &item_a.to_string()).unwrap().unwrap().stale,
            "cached summary must remain fresh when item_comments query fails"
        );
        let log_text = std::fs::read_to_string(&ws.swarm_log_path).unwrap_or_default();
        assert!(
            log_text.contains("skipping item summary scan: failed to load item comments"),
            "expected warning logged to swarm.log, got: {log_text}"
        );
    }

    fn http_reply(content: &str) -> String {
        serde_json::json!({"choices": [{"message": {"content": content}}]}).to_string()
    }

    /// Item #153: one call for both parts. A bad part never loses the other, unless the whole reply isn't JSON.
    #[test]
    fn combined_replies_keep_each_good_part_and_other_routes_get_no_screen() {
        crate::tmux::enable_process_test_tmux_isolation(); // no live pane, so a good screen part is saved as outdated
        let summary = r#""short_title":"Title","summary":"Summary","tags":["a"],"next":"Go""#;
        let screen = r#""screen":{"state":"question","confidence":"high","evidence":["Which one"],"reason":"It asks"}"#;
        let (both, no_title) = (format!("{{{summary},{screen}}}"), format!("{{{screen}}}"));
        let bad_screen = format!(r#"{{{summary},"screen":{{"state":"sure","keys":["Enter"]}}}}"#);
        let (none, cut) = (format!("{{{summary}}}"), both[..both.len() - 9].to_string());
        // (reply, summary saved, screen result). The first route is always the tested one, unless `base` changes it.
        for (why, base, content, summary_ok, result) in [
            ("both good", "https://openrouter.ai/api/v1", &both, true, "outdated"),
            ("bad screen part", "https://openrouter.ai/api/v1", &bad_screen, true, "failed"),
            ("no screen part", "https://openrouter.ai/api/v1", &none, true, "failed"),
            ("bad summary", "https://openrouter.ai/api/v1", &no_title, false, "outdated"),
            ("cut off, so not JSON", "https://openrouter.ai/api/v1", &cut, false, "failed"),
            ("DeepSeek's own API", "https://api.deepseek.com", &both, true, "failed"),
            ("another model", "other-model", &both, true, "failed"),
        ] {
            let (_tmp, mut ws, conn) = fallback_test_workspace(true, 1000);
            let peers = "[project]\nname = \"test\"\nmaster = \"claude\"\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"m\"\n";
            ws.config.peers = toml::from_str::<crate::config::Config>(peers).unwrap().peers;
            ws.config.summarizer.fallbacks.clear();
            let tested = base.starts_with("https://openrouter");
            ws.config.summarizer.api_base = if base == "other-model" { "https://openrouter.ai/api/v1" } else { base }.into();
            ws.config.summarizer.model = if base == "other-model" { base } else { situations::TESTED_MODEL }.into();
            db::sync_configured_peers(&conn, &ws).unwrap();
            conn.execute("INSERT INTO pane_snapshots(peer_id,plain_content,updated_at) VALUES('claude','pane text',?1)", [now_iso()]).unwrap();
            // Its summary is new and unchanged, so only the settled screen asks for another call.
            let job = collect_all_pending_jobs(&ws, &conn, &BTreeMap::new(), false).unwrap().into_iter().find(|j| j.entity_type == "peer").unwrap();
            upsert_summary(&conn, "peer", "claude", &job.source_hash, "Old title", "Old", "m").unwrap();
            let check = crate::situations::tests::settled_check(&ws, "SCREENTEXT Which one?");
            let mut watcher = situations::Watcher::default();
            let mut calls = 0;
            let mut pass = |checks: &[situations::Check]| {
                let mut seen = Vec::new();
                run_pass(&ws, &conn, false, &mut watcher, checks, |_, _, _, _, system, user, combined| {
                    calls += 1;
                    seen.push((system.to_string(), user.to_string(), combined));
                    parse_llm_reply(&http_reply(content))
                }).unwrap();
                (seen, calls)
            };
            assert!(pass(&[]).0.is_empty(), "{why}: there's nothing to summarize without a check");
            let (seen, _) = pass(std::slice::from_ref(&check));
            let [(system, user, combined)] = &seen[..] else { panic!("{why}: {} calls", seen.len()) };
            assert_eq!(*combined, tested, "{why}");
            if tested {
                assert!(user.starts_with(&job.user_prompt) && user.ends_with(&check.text) && system.starts_with(&job.system_prompt), "{why}");
                assert!(user.contains(situations::SCREEN_HEADING));
            } else {
                assert_eq!((system, user), (&job.system_prompt, &job.user_prompt), "{why}: today's request, and no screen text");
            }
            assert_eq!(get_summary(&conn, "peer", "claude").unwrap().unwrap().short_title, if summary_ok { "Title" } else { "Old title" }, "{why}");
            let row = situations::load_screen_state(&conn, "claude").unwrap().unwrap();
            assert_eq!((row.result.as_str(), row.state, row.needs_person), (result, None, None), "{why}");
            assert!(!db::get_meta(&conn, "screen_state.claude").unwrap().contains("SCREENTEXT"));
            // A lost summary uses the normal retry wait: at least a minute, and no second try before then.
            let retries: i64 = conn.query_row("SELECT COUNT(*) FROM summarizer_retries WHERE entity_type='peer'", [], |r| r.get(0)).unwrap();
            assert_eq!(retries, i64::from(!summary_ok), "{why}");
            if !summary_ok {
                assert!(pass(std::slice::from_ref(&check)).0.is_empty(), "{why}: it must wait first");
            }
        }
        // Only a combined request has the bigger token limit.
        let combined = combined_payload("https://openrouter.ai/api/v1", situations::TESTED_MODEL, "s", "u", "screen");
        let normal = summary_payload("https://openrouter.ai/api/v1", situations::TESTED_MODEL, None, "s", "u");
        assert_eq!((combined["max_tokens"].as_i64(), normal["max_tokens"].as_i64()), (Some(480), Some(360)));
    }

    /// A loopback provider for one request: returns the request's first line, the headers we set, and its exact body.
    fn one_request(status: &str, reply: String, call: impl FnOnce(&str) -> Result<LlmReply>) -> (Result<LlmReply>, Vec<String>, String) {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1/", listener.local_addr().unwrap());
        let head = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", reply.len());
        let provider = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (mut lines, mut length) = (Vec::new(), 0);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.trim_end().to_string();
                if line.is_empty() {
                    break;
                }
                let lower = line.to_ascii_lowercase();
                if let Some(n) = lower.strip_prefix("content-length: ") {
                    length = n.parse().unwrap();
                } else if lines.is_empty() || lower.starts_with("authorization:") || lower.starts_with("content-type:") {
                    lines.push(line);
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let _ = stream.write_all(head.as_bytes()).and_then(|()| stream.write_all(reply.as_bytes()));
            (lines, String::from_utf8(body).unwrap())
        });
        let result = call(&base);
        let (lines, body) = provider.join().unwrap();
        (result, lines, body)
    }

    /// Item #165 moved the HTTP part of `call_llm` into a shared function. This test was also run on the code before
    /// that, so summaries and screen checks still send exactly the same requests and treat every reply the same way.
    #[test]
    fn summary_and_screen_check_requests_and_failures_are_exactly_as_before() {
        let ok = || http_reply(r#"{"short_title":"T","summary":"S","screen":{"state":"idle"}}"#);
        let body = |max: u32, model: &str, thinking: &str| format!(
            r#"{{"max_tokens":{max},"messages":[{{"content":"SYS","role":"system"}},{{"content":"USER \"q\"","role":"user"}}],"model":"{model}","response_format":{{"type":"json_object"}},"temperature":0.1{thinking}}}"#);
        let off = r#","thinking":{"type":"disabled"}"#;
        for (model, effort, combined, want) in [
            ("deepseek-test", None, false, body(360, "deepseek-test", off)),
            ("deepseek-test", None, true, body(480, "deepseek-test", off)),
            ("other", Some("high"), false, body(360, "other", "")),
        ] {
            let (reply, lines, sent) = one_request("200 OK", ok(), |base| call_llm(base, model, "KEY", effort, "SYS", "USER \"q\"", combined));
            assert_eq!(sent, want);
            assert_eq!(lines, ["POST /v1/chat/completions HTTP/1.1", "Authorization: Bearer KEY", "Content-Type: application/json"]);
            let reply = reply.unwrap();
            assert_eq!((reply.summary.unwrap().short_title, reply.screen.unwrap()["state"].clone()), ("T".into(), "idle".into()));
        }
        // OpenRouter's address can't be a loopback one, so compare its bodies.
        let or = "https://openrouter.ai/api/v1";
        assert_eq!(summary_payload(or, "m", None, "SYS", "USER \"q\"").to_string(),
            body(360, "m", "").replace(r#","response_format""#, r#","reasoning":{"enabled":false},"response_format""#));
        assert_eq!(summary_payload(or, "m", Some("high"), "SYS", "USER \"q\"").to_string(),
            body(8192, "m", "").replace(r#","response_format""#, r#","reasoning":{"effort":"high","exclude":true},"response_format""#).replace(r#","temperature":0.1"#, ""));
        // A reply much longer than a question's limit is still read.
        let long = http_reply(&format!(r#"{{"short_title":"T","summary":"{}"}}"#, "x".repeat(400_000)));
        let (reply, ..) = one_request("200 OK", long, |base| call_llm(base, "m", "KEY", None, "S", "U", false));
        assert_eq!(reply.unwrap().summary.unwrap().summary.len(), 400_000);
        // The same failures can try another route, and no error has the key.
        for (status, reply, retryable, text) in [
            ("429 Too Many Requests", "KEY", true, "LLM summarizer request failed (http://127.0.0.1:"),
            ("503 Service Unavailable", "", true, "LLM summarizer request failed (http://127.0.0.1:"),
            ("400 Bad Request", "KEY", false, "LLM summarizer request failed (http://127.0.0.1:"),
            ("401 Unauthorized", "", false, "LLM summarizer request failed (http://127.0.0.1:"),
            ("302 Found", "moved", false, "invalid LLM HTTP JSON"),
            ("200 OK", "not JSON", false, "invalid LLM HTTP JSON"),
            ("200 OK", r#"{"choices":[]}"#, false, "LLM returned empty message content"),
        ] {
            let (result, ..) = one_request(status, reply.into(), |base| call_llm(base, "m", "KEY", None, "S", "U", false));
            let err = result.err().unwrap_or_else(|| panic!("{status}: no error"));
            assert_eq!(err.downcast_ref::<RetryableLlmError>().is_some(), retryable, "{status}: {err}");
            assert!(err.to_string().starts_with(text) && !err.to_string().contains("KEY"), "{status}: {err}");
        }
        let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let err = call_llm(&format!("http://{gone}"), "m", "KEY", None, "S", "U", false).err().unwrap();
        assert!(err.downcast_ref::<RetryableLlmError>().is_some(), "a refused connection: {err}");
    }

    /// A made-up GitHub token. Its letters don't appear together in normal text.
    fn fake_secret(n: usize) -> String {
        let hex = crate::auth::sha256_hex(format!("fake-{n}").as_bytes());
        let body: String = hex.chars().take(36).map(|c| b"QZXJKVWYqzxjkvwy"[c.to_digit(16).unwrap() as usize] as char).collect();
        format!("ghp_{body}")
    }

    /// True if `text` has more than 4 characters in a row from a secret's random part. Never prints the secret.
    fn leaks(text: &str, secret: &str) -> bool {
        let body = secret.strip_prefix("ghp_").unwrap_or(secret).as_bytes();
        body.windows(5).any(|w| text.as_bytes().windows(5).any(|t| t == w))
    }

    /// Each field's tag, then its secret. `at` puts 12 characters of the secret before that limit.
    struct Fields(Vec<(&'static str, String, String)>);
    impl Fields {
        fn add(&mut self, field: &'static str) -> String {
            let n = self.0.len();
            self.0.push((field, format!("TAG{n:03}"), fake_secret(n)));
            format!("{} {}", self.0[n].1, self.0[n].2)
        }
        fn at(&mut self, field: &'static str, limit: usize) -> String {
            let text = self.add(field);
            let (tag, secret) = text.split_once(' ').unwrap();
            let start = format!("{tag} {}", "word ".repeat(limit));
            let start: String = start.chars().take(limit - 13).collect();
            format!("{start} {secret} end of the text")
        }
    }

    fn fake_private_key(lines: usize, n: usize) -> (String, Vec<String>) {
        let body: Vec<String> = (0..lines).map(|i| fake_secret(n + i)[4..].to_string()).collect();
        // Split, so that no tool mistakes this source line for a key.
        (format!("-----BEGIN {0}-----\n{1}\n-----END {0}-----", "PRIVATE KEY", body.join("\n")), body)
    }

    /// The final HTTP requests for every type of summary, with a different fake secret in every free-text field.
    #[test]
    fn no_part_of_a_secret_is_in_any_summary_request() {
        use std::io::{Read, Write};
        let (_tmp, mut ws, conn) = fallback_test_workspace(true, 1000);
        let peers = "[project]\nname = \"test\"\nmaster = \"agy\"\n[peers.agy]\ncli = \"agy\"\nvendor = \"google\"\nmodel = \"m\"\n[peers.claude]\ncli = \"claude\"\nvendor = \"anthropic\"\nmodel = \"m\"\n";
        ws.config.peers = toml::from_str::<crate::config::Config>(peers).unwrap().peers;
        ws.config.summarizer.batch_per_tick = 1000;
        db::sync_configured_peers(&conn, &ws).unwrap();
        let now = now_iso();
        let mut f = Fields(Vec::new());
        // Nothing limits what a configured peer ID can be.
        let secret_peer = f.add("configured peer ID");
        let peer = ws.config.peers["claude"].clone();
        ws.config.peers.insert(secret_peer.clone(), peer);
        db::sync_configured_peers(&conn, &ws).unwrap();
        conn.execute("INSERT INTO pane_snapshots(peer_id,ansi_content,plain_content,width,height,content_hash,updated_at) VALUES(?1,'','screen',80,24,'',?2)", params![secret_peer, now]).unwrap();
        for _ in 0..9 {
            conn.execute("INSERT INTO messages(thread_id,from_peer,to_peer,kind,priority,subject,body,created_at) VALUES('z',?1,'operator','chat','normal','s','b',?2)", params![secret_peer, now]).unwrap();
        }
        let (pane_key, pane_body) = fake_private_key(70, 1000);
        let (log_key, log_body) = fake_private_key(70, 2000);

        conn.execute("INSERT INTO operator_asks(from_peer,subject,body,recommendation,status,created_at,updated_at) VALUES(?1,?2,?3,?4,'open',?5,?5)",
            params![f.add("ask from"), f.add("ask subject"), f.at("ask body", 700), f.add("ask recommendation"), now]).unwrap();
        let log = |name: &str, text: &str| { let p = ws.data_dir.join(name); std::fs::write(&p, text).unwrap(); p.display().to_string() };
        let log_cut = log("cut.log", &f.at("job log", 2000));
        let log_lines = log("lines.log", &format!("start\n{log_key}\nLOGEND\n"));
        for (id, name, peer, cmd, path, status) in [
            (1, f.add("job name"), f.add("job peer"), f.at("job command", 300), log_cut, "failed"),
            (2, "key".into(), "agy".into(), "true".into(), log_lines, "failed"),
            (3, f.add("pulse job name"), f.add("pulse job peer"), "true".into(), String::new(), "running"),
            (4, f.add("peer job name"), "claude".into(), "true".into(), String::new(), "running"),
        ] {
            let host = match id { 3 => f.add("pulse job host"), 4 => f.add("peer job host"), _ => "local".into() };
            conn.execute("INSERT INTO jobs(id,name,unit_name,host,peer_id,workdir,command,log_path,exit_file,status,started_at) VALUES(?1,?2,?1,?3,?4,'',?5,?6,'',?7,?8)",
                params![id, name, host, peer, cmd, path, status, now]).unwrap();
        }
        conn.execute("INSERT INTO items(id,title,body,owner_peer,kind,priority,status,created_at,updated_at) VALUES(1,?1,?2,?3,'bug','p1','in_progress',?4,?4)",
            params![f.add("item title"), f.at("item body", 700), f.add("item owner"), now]).unwrap();
        conn.execute("INSERT INTO items(id,title,kind,priority,status,created_at,updated_at) VALUES(2,?1,'bug','p1','done',?2,?2)", params![f.add("blocker title"), now]).unwrap();
        conn.execute("INSERT INTO items(id,title,kind,priority,status,created_at,updated_at) VALUES(3,?1,'bug','p1','done',?2,?2)", params![f.add("active item title"), now]).unwrap();
        conn.execute("INSERT INTO item_deps(blocker_id,blocked_id) VALUES(2,1)", []).unwrap();
        conn.execute("INSERT INTO item_comments(item_id,author,body,created_at) VALUES(1,?1,?2,?3)", params![f.add("comment author"), f.at("comment", 240), now]).unwrap();
        conn.execute("UPDATE peers SET active_item_id=3 WHERE id='claude'", []).unwrap();
        // Home ticker lines, each asked for by the dashboard: a landed merge, a closed item, a new item and a closed milestone.
        conn.execute("INSERT INTO items(id,title,body,kind,priority,status,created_at,updated_at) VALUES(5,?1,?2,'bug','p1','done',?3,?3)",
            params![f.add("ticker item title"), f.at("ticker item body", 700 - "Kind: bug\nPriority: p1\nDescription: ".len()), now]).unwrap();
        conn.execute("INSERT INTO items(id,title,kind,priority,status,created_at,updated_at) VALUES(6,?1,'bug','p1','review',?2,?2)", params![f.add("ticker merge item title"), now]).unwrap();
        conn.execute("INSERT INTO items(id,title,body,kind,priority,status,created_at,updated_at) VALUES(7,?1,?2,'bug','p1','open',?3,?3)",
            params![f.add("ticker new item title"), f.add("ticker new item body"), now]).unwrap();
        conn.execute("INSERT INTO milestones(id,title,description,status,created_at,updated_at) VALUES(1,?1,?2,'closed',?3,?3)",
            params![f.add("ticker milestone title"), f.add("ticker milestone description"), now]).unwrap();
        conn.execute("UPDATE items SET milestone_id=1 WHERE id=5", []).unwrap();
        conn.execute("INSERT INTO item_comments(item_id,author,body,created_at) VALUES(5,?1,?2,?3)", params![f.add("ticker comment author"), f.at("ticker comment", 240), now]).unwrap();
        conn.execute("INSERT INTO events(kind,actor,summary,details_json,created_at) VALUES('item.update','claude','Updated item #5','{\"item_id\":5,\"status\":\"done\"}',?1)", params![now]).unwrap();
        conn.execute("INSERT INTO merges(id,item_id,branch,status,submitted_by,summary,note,created_at,updated_at) VALUES(2,6,?1,'merged','agy',?2,?3,?4,?4)",
            params![f.add("ticker merge branch"), f.add("ticker merge summary"), f.add("ticker merge note"), now]).unwrap();
        for key in ["merge:2", "item:5", "item:7", "milestone:1"] {
            assert!(matches!(lookup_or_request_summary(&ws, &conn, "completion", key).unwrap(), SummaryLookupOutcome::Pending { .. }), "{key}");
        }
        for (peer, screen) in [("claude", f.at("screen", 1800)), ("agy", format!("top\n{pane_key}\nSCREENEND"))] {
            conn.execute("INSERT INTO pane_snapshots(peer_id,ansi_content,plain_content,width,height,content_hash,updated_at) VALUES(?1,'',?2,80,24,'',?3)", params![peer, screen, now]).unwrap();
        }
        conn.execute("INSERT INTO subagents(id,peer_id,name,role,brief,status,started_at,last_seen_at) VALUES('s1','claude',?1,?2,?3,'running',?4,?4)",
            params![f.add("subagent name"), f.add("subagent role"), f.at("subagent brief", 1100), now]).unwrap();
        conn.execute("INSERT INTO subagents(id,peer_id,name,role,brief,status,started_at,last_seen_at) VALUES('s2',?1,'n','r','b','running',?2,?2)", params![f.add("subagent peer"), now]).unwrap();
        conn.execute("INSERT INTO merges(id,branch,status,submitted_by,claimed_by,summary,note,created_at,updated_at) VALUES(1,?1,'pending',?2,?3,?4,?5,?6,?6)",
            params![f.add("merge branch"), f.add("merge by"), f.add("merge claimed by"), f.at("merge summary", 400), f.at("merge note", 300), now]).unwrap();
        let report = ws.data_dir.join("report.md");
        std::fs::write(&report, f.at("review report", 3000)).unwrap();
        conn.execute("INSERT INTO reviews(merge_id,kind,status,author_peer,reviewer_peer,summary,report_path,created_at,updated_at) VALUES(1,'code','pending',?1,?2,?3,?4,?5,?5)",
            params![f.add("review author"), f.add("review reviewer"), f.at("review summary", 500), report.display().to_string(), now]).unwrap();
        let mail = |thread: &str, from: &str, to: &str, subject: &str, body: &str| {
            conn.execute("INSERT INTO messages(thread_id,from_peer,to_peer,kind,priority,subject,body,created_at) VALUES(?1,?2,?3,'status','normal',?4,?5,?6)",
                params![thread, from, to, subject, body, now]).unwrap();
        };
        mail("a", "operator", "claude", "s", &f.at("thread body", 400));
        mail("a", "operator", "claude", "s", &f.at("chat body", 260));
        mail("a", "operator", "claude", "s", &f.at("mail body", 600));
        mail("a", "operator", "claude", &f.at("chat subject", 200), "");
        for _ in 0..8 { mail("a", "claude", "operator", "s", "b"); }
        mail("b", &f.add("mail from"), "claude", &f.add("mail subject"), "b");
        mail("b", "claude", &f.add("mail to"), "s", "b");
        mail("b", "claude", "agy", "s", "b");
        let artifact = format!("{}.md", f.add("artifact path").replace(' ', "-"));
        std::fs::write(ws.data_dir.join(&artifact), f.at("artifact", 4000)).unwrap();
        enqueue_summary_request(&conn, "artifact", &format!("data/{artifact}")).unwrap();
        db::log_event(&conn, "test", &f.add("event actor"), &f.add("event summary"), None).unwrap();

        // A fake provider on this machine, called by the real request code
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let requests: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let seen = std::sync::Arc::clone(&requests);
        std::thread::spawn(move || for mut stream in listener.incoming().flatten() {
            let (mut data, mut buf) = (Vec::new(), [0u8; 8192]);
            loop {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 { break; }
                data.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&data);
                let Some((head, body)) = text.split_once("\r\n\r\n") else { continue };
                let size = head.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length: ").map(|v| v.parse::<usize>().unwrap()));
                if size.is_some_and(|n| body.len() >= n) { break; }
            }
            seen.lock().unwrap().push(String::from_utf8_lossy(&data).to_string());
            let answer = r#"{"choices":[{"message":{"content":"{\"short_title\":\"T\",\"summary\":\"S\"}"}}]}"#;
            let _ = write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}", answer.len());
        });
        run_summarizer_pass_with(&ws, &conn, true, |_, model, _, effort, system, user| {
            call_fast_llm(&base, model, "example-key", effort, system, user)
        }).unwrap();

        let requests = requests.lock().unwrap();
        for start in ["Condense this operator decision", "Summarize this durable job", "Summarize what coordinator 'claude'", "Summarize what coordinator 'agy'",
            "Summarize what coordinator 'TAG000", "Summarize the operator<->TAG000",
            "Summarize review #", "Summarize merge #", "Condense this work item", "Condense this subagent", "Summarize the operator<->claude chat",
            "Summarize this mail thread", "Condense this peer mail", "Summarize this engineering artifact", "Active WIP items",
            "no full stop, for this merge that just finished", "no full stop, for this item that just finished",
            "no full stop, for this new work item", "no full stop, for this milestone"] {
            assert!(requests.iter().any(|r| r.contains(start)), "no request: {start}");
        }
        let (mut missing, mut leaked) = (Vec::new(), Vec::new());
        for (field, tag, secret) in &f.0 {
            if !requests.iter().any(|r| r.contains(tag.as_str())) { missing.push(*field); }
            if requests.iter().any(|r| leaks(r, secret)) { leaked.push(*field); }
        }
        for (name, end, body) in [("screen key lines", "SCREENEND", &pane_body), ("log key lines", "LOGEND", &log_body)] {
            if !requests.iter().any(|r| r.contains(end)) { missing.push(name); }
            if body.iter().any(|line| requests.iter().any(|r| leaks(r, line))) { leaked.push(name); }
        }
        assert!(missing.is_empty() && leaked.is_empty(), "fields not in any request: {missing:?}; fields with part of a secret in a request: {leaked:?}");
    }

    /// Text that the redactor doesn't change must give the same result, and so the same hash, as the old order did.
    #[test]
    fn text_without_secrets_keeps_its_summary_text() {
        let scrub = |s: &str| sessions::redact_secrets_with_literals(s, &[]);
        let long = "Plain words, café ✓ and numbers 123.\n".repeat(300);
        let cases = [
            String::new(), "short".into(), "ends with a newline\n".into(), long.clone(), long.replace('\n', "\r\n"), "x\n\n  \n y  \n".repeat(400),
            format!("Attachment: /tmp/a.png\n{long}"), format!("see /x/operator-uploads/a.png  now\n{long}"), format!("{long}Attachment: b\n(diag: private/ocr-diag/x.json) end"),
            "word operator-uploads/a.png ocr-diag-review-1.json\nAttachment: c\n".repeat(120), "é".repeat(5000),
        ];
        for text in &cases {
            assert_eq!(&scrub(text), text, "this test needs text without secrets");
            for limit in [200, 260, 300, 400, 500, 600, 700, 1100, 1800, 2000, 3000, 4000] {
                let old = sanitize_upload_paths_for_prompt(&scrub(&truncate_input(text, limit)));
                assert_eq!(redact_then_shorten(text, limit, &scrub), old);
                let lines: Vec<&str> = text.lines().map(str::trim_end).filter(|l| !l.trim().is_empty()).collect();
                for skip in [false, true] {
                    let kept = if skip && lines.len() > 1 { &lines[1..] } else { &lines[..] };
                    let old = truncate_input(&kept[kept.len().saturating_sub(60)..].join("\n"), limit);
                    assert_eq!(redacted_tail(text, skip, 60, limit, &scrub), sanitize_upload_paths_for_prompt(&scrub(&old)));
                }
            }
            for files in [0, 1, 2] {
                assert_eq!(redact_and_strip_attachments(text, files, &scrub), strip_attachment_lines_for_summary(text, files));
            }
        }
    }

    /// Every possible cut, with lines and upload paths that the cleanup removes in, around and next to a secret.
    #[test]
    fn removed_lines_and_upload_paths_never_show_part_of_a_secret() {
        let scrub = |s: &str| sessions::redact_secrets_with_literals(s, &[]);
        let token = fake_secret(1);
        let (key, key_lines) = fake_private_key(4, 10);
        let openssh: Vec<String> = (0..4).map(|n| fake_secret(20 + n)[4..].to_string()).collect();
        let openssh_start = format!("{}{}", "b3BlbnNzaC1rZXktdjE", openssh[0]);
        let cases = [
            ("the key starts in a removed line", format!("a\nAttachment: {key}\nz"), key_lines.clone()),
            ("the key starts beside a path", format!("a\n/operator-uploads/a.png {key}\nz"), key_lines.clone()),
            ("a removed line is inside a key", format!("a\n{}\nz", key.replacen('\n', "\nAttachment: b\n", 2)), key_lines),
            ("a removed line splits a bare key", format!("a\n{openssh_start}\n{}\nAttachment: b\n{}\n{}\nz", openssh[1], openssh[2], openssh[3]), openssh),
            ("a secret in a path", format!("a operator-uploads/{token} and operator-uploads/{token}/b.png z"), vec![token.clone()]),
            ("a secret beside a path", format!("a {token} operator-uploads/b.png {token} z"), vec![token.clone()]),
            ("a secret in a diagnostic path", format!("a (diag: private/ocr-diag/{token}.json) private/ocr-diag/{token} {token} z"), vec![token]),
        ];
        for (name, text, secrets) in &cases {
            let strip = redact_and_strip_attachments(text, 0, &scrub);
            for limit in 0..=text.len() {
                for out in [redact_then_shorten(text, limit, &scrub), redact_then_shorten(&strip, limit, &scrub), redacted_tail(text, false, 60, limit, &scrub),
                    redacted_tail(text, false, 3, limit, &scrub)] {
                    assert!(!secrets.iter().any(|s| leaks(&out, s)), "{name}: part of a secret at limit {limit}");
                }
            }
        }
    }

    /// A partly read file can end inside a secret, and redaction can make what was read short enough to send its end.
    #[test]
    fn a_partly_read_file_never_shows_the_start_of_a_secret() {
        let (_tmp, ws, _conn) = temp_workspace();
        let scrub = |s: &str| sessions::redact_secrets_with_literals(s, &[]);
        let (secret, path) = (fake_secret(1), ws.data_dir.join("report.md"));
        let start = "Example report\ndata:image/png;base64,";
        let payload = "QUJDREVGR0hJ+kxN".repeat(ARTIFACT_READ_MAX_BYTES / 16);
        let end = "\nlast line ";
        let payload = &payload[..ARTIFACT_READ_MAX_BYTES - start.len() - end.len() - 12];
        std::fs::write(&path, format!("{start}{payload}{end}{secret}\nmore\n")).unwrap();
        let head = read_bounded_head(&ws, &path, ARTIFACT_READ_MAX_BYTES, 4_000, &scrub).unwrap();
        assert!(head.starts_with("Example report") && !head.contains("last line") && !leaks(&head, &secret));
        // A long log starts inside a line, which is left out.
        let log = format!("{secret}{}\nlast\n", " word".repeat(TAIL_READ_MAX_BYTES as usize / 5));
        let log = format!("{}{log}", "x ".repeat(10));
        std::fs::write(&path, &log).unwrap();
        let tail = read_tail_lines(&ws, &path, 60, 2000, &scrub).unwrap();
        assert_eq!(tail, "last");
    }

    /// The same, when the text is only a little longer than the character limit.
    #[test]
    fn a_partly_read_file_just_over_the_character_limit_never_shows_part_of_a_secret() {
        let (_tmp, ws, _conn) = temp_workspace();
        let scrub = |s: &str| sessions::redact_secrets_with_literals(s, &[]);
        let (secret, path) = (fake_secret(1), ws.data_dir.join("report.md"));
        for shown in [9, 12, 15, 19, 23] {
            // After the payload is removed, `shown` characters of the unfinished token fit inside the limit.
            let start = "Example report\ndata:image/png;base64,";
            let omitted = scrub(&format!("{start}{}", "QUJDREVGR0hJ+kxN".repeat(60))).chars().count();
            let words: String = " word".chars().cycle().take(4_000 - omitted - shown - 2).collect();
            let end = format!("\n{words} ");
            let payload = "QUJDREVGR0hJ+kxN".repeat(ARTIFACT_READ_MAX_BYTES / 16);
            let payload = &payload[..ARTIFACT_READ_MAX_BYTES - start.len() - end.len() - 23];
            std::fs::write(&path, format!("{start}{payload}{end}{secret}\nmore\n")).unwrap();
            let head = read_bounded_head(&ws, &path, ARTIFACT_READ_MAX_BYTES, 4_000, &scrub).unwrap();
            assert!(head.starts_with("Example report") && !leaks(&head, &secret), "{shown} characters fit");
        }
        // Text keeps its old result if its unfinished last line starts after what's sent. If not, only that line goes.
        for (text, whole) in [("Plain words.\n".repeat(5_000), true), (format!("{}{}", "é ✓ 𝒳 words\n".repeat(400), "𝒳".repeat(20_000)), true),
            (format!("Title\n{}", "word ".repeat(10_000)), false), ("word ".repeat(10_000), false)] {
            std::fs::write(&path, &text).unwrap();
            let read = String::from_utf8_lossy(&text.as_bytes()[..ARTIFACT_READ_MAX_BYTES]).to_string();
            assert_eq!(scrub(&read), read, "this test needs text without secrets");
            let lines = &read[..read.rfind('\n').unwrap_or(0)];
            let old = sanitize_upload_paths_for_prompt(&truncate_input(if whole { &read } else { lines }, 4_000));
            assert_eq!(read_bounded_head(&ws, &path, ARTIFACT_READ_MAX_BYTES, 4_000, &scrub).unwrap(), old);
        }
    }

    /// Long secrets that start before the character limit and go past the end of what's read.
    #[test]
    fn a_long_secret_cut_by_the_read_limit_is_never_shown() {
        let (_tmp, ws, _conn) = temp_workspace();
        let scrub = |s: &str| sessions::redact_secrets_with_literals(s, &[]);
        let path = ws.data_dir.join("report.md");
        // Letters only, so that the rule for long base64 text doesn't hide a token that its own rule missed.
        let parts: Vec<String> = (0..1_200).map(|n| fake_secret(n)[4..].to_string()).collect();
        let (long, many_lines) = (parts.concat(), parts.join("\n"));
        for (name, secret) in [
            ("unfinished key", format!("-----BEGIN {}-----\n{many_lines}", "PRIVATE KEY")),
            ("unfinished bare key", format!("{}{many_lines}", "b3BlbnNzaC1rZXktdjE")),
            ("one-line key", format!("-----BEGIN {}-----{long}", "PRIVATE KEY")),
            ("API token", format!("sk-{long}")),
            ("JWT cut before its second dot", format!("eyJ{}.{long}.{}", parts[0], parts[1])),
            ("password cut before the @ in its URL", format!("https://user:{long}@example.invalid/x")),
            ("data URI", format!("data:image/png;base64,{long}")),
        ] {
            assert!(secret.len() > ARTIFACT_READ_MAX_BYTES);
            for before in ["", "Title\n", "Title\nmore words ", "é ✓ 𝒳\n𝒳𝒳𝒳 "] {
                std::fs::write(&path, format!("{before}{secret}\nend\n")).unwrap();
                for limit in [3_000, 4_000] {
                    let head = read_bounded_head(&ws, &path, ARTIFACT_READ_MAX_BYTES, limit, &scrub).unwrap();
                    assert!(!parts.iter().take(120).any(|p| leaks(&head, p)), "{name} after {} bytes", before.len());
                }
            }
        }
    }

    /// One line can be in two secrets, each found only before or only after the cleanup. Seeing it in both results
    /// doesn't mean either copy is safe.
    #[test]
    fn a_line_in_two_secrets_is_never_shown_and_normal_text_is_kept() {
        let scrub = |s: &str| sessions::redact_secrets_with_literals(s, &[]);
        let line = fake_secret(1)[4..].to_string();
        let open = format!("{}{}", "b3BlbnNzaC1rZXktdjE", &fake_secret(2)[4..]);
        let (begin, end) = ("-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----");
        let bare = format!("{open}\nAttachment: b\n{line}");
        let headed = format!("Attachment: {begin}\n{line}\n{end}");
        for text in [
            format!("a\n{bare}\nmiddle words\n{headed}\nz"), format!("a\n{headed}\nmiddle words\n{bare}\nz"), format!("a\n{bare}\n\n{headed}\nz"),
            format!("a\n{bare}\nmiddle words\n{headed}\nmore words\n{bare}\nz"), format!("{line}x\n{bare}\nx\n{headed}"),
        ] {
            for out in [redact_then_shorten(&text, 4_000, &scrub), redact_then_shorten(&redact_and_strip_attachments(&text, 0, &scrub), 4_000, &scrub), redacted_tail(&text, false, 60, 4_000, &scrub)] {
                // "{line}x" in the last text isn't part of a secret, so look for the whole line.
                assert!(!out.lines().any(|l| l == line), "part of a secret was kept");
                assert!(text.starts_with(&line) || (out.starts_with('a') && out.ends_with('z')), "the text around the secrets is kept");
            }
        }
        // Where the results agree, nothing else is lost.
        let (token, key) = (fake_secret(3), fake_private_key(4, 30).0);
        let kept = [
            (format!("one\nAttachment: a\n{key}\ntwo\nthree"), "one\n[REDACTED:private_key]\ntwo\nthree"),
            (format!("one\nAttachment: {token}\ntwo\nthree"), "one\ntwo\nthree"),
            (format!("one {token} two\nAttachment: a\nthree {token} four\nfive"), "one [REDACTED:github_token] two\nthree [REDACTED:github_token] four\nfive"),
        ];
        for (text, want) in &kept {
            let out = redact_then_shorten(text, 4_000, &scrub);
            assert_eq!(out.replace("[REDACTED:secret]", "[REDACTED:private_key]"), *want);
            assert_eq!(redact_and_strip_attachments(text, 0, &scrub).replace("[REDACTED:secret]", "[REDACTED:private_key]"), *want);
        }
    }

    #[test]
    fn test_scoped_summary_loader_uses_pk_index_and_chunks_over_400() {
        let (_tmp, ws, conn) = temp_workspace();
        for i in 0..450 {
            upsert_summary_v2(
                &conn,
                "mail",
                &i.to_string(),
                &format!("h{i}"),
                &format!("Mail {i}"),
                &format!("Body {i}"),
                None,
                None,
                false,
                "m",
            )
            .unwrap();
        }
        upsert_summary_v2(&conn, "pulse", "live", "hp", "Pulse", "Live", None, None, false, "m")
            .unwrap();

        // Confirm SQLite uses the (entity_type, entity_id) primary key index on the EXACT production
        // SQL built by `scoped_summary_select_sql`, not a separate covering query.
        let prod_sql = format!("EXPLAIN QUERY PLAN {}", scoped_summary_select_sql(2));
        let plan: Vec<String> = conn
            .prepare(&prod_sql)
            .unwrap()
            .query_map(params!["mail", "1", "449"], |r| r.get::<_, String>(3))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        let plan_joined = plan.join(" | ");
        assert!(
            plan_joined.contains("SEARCH llm_summaries USING") && !plan_joined.contains("SCAN llm_summaries"),
            "expected PK index seek on production scoped_summary_select_sql, got query plan: {plan_joined}"
        );

        // Request 410 IDs (crossing the 400-param chunk boundary) and exclude the remaining 40.
        let mut scope = SummaryScope {
            include_globals: true,
            include_all_link_artifacts: false,
            ..Default::default()
        };
        for i in 40..450 {
            scope.mail.insert(i.to_string());
        }
        let scoped = load_summary_map_for_workspace_scoped(&ws, &conn, &scope).unwrap();
        assert_eq!(scoped.get("mail").map(|m| m.len()), Some(410));
        assert!(scoped["mail"].contains_key("40"));
        assert!(scoped["mail"].contains_key("449"));
        assert!(!scoped["mail"].contains_key("0"));
        assert!(!scoped["mail"].contains_key("39"));
        assert!(scoped.get("pulse").and_then(|m| m.get("live")).is_some());

        // With include_globals = false (used by /api/item), global pulse is omitted.
        scope.include_globals = false;
        let scoped_no_glob = load_summary_map_for_workspace_scoped(&ws, &conn, &scope).unwrap();
        assert!(scoped_no_glob.get("pulse").is_none());

        // Path-scoped link artifact older than 200 unrelated artifacts MUST NOT be dropped behind LIMIT 200!
        let mut conn_mut = conn;
        let old_link = crate::artifact::link_artifact(
            &mut conn_mut,
            "https://claude.ai/artifact/older-than-200",
            "Old In-Scope Link",
            "Author summary older than 205 newer artifacts",
            None,
            None,
            "report",
            None,
            Some("agy"),
            &[],
        )
        .unwrap();
        let now_s = now_iso();
        for n in 0..205 {
            conn_mut
                .execute(
                    "INSERT INTO artifacts (rel_path, kind, description, size_bytes, created_at)
                     VALUES (?1, 'report', 'newer unrelated artifact', 10, ?2)",
                    params![format!("2026/12/01/unrelated-{n}.md"), now_s],
                )
                .unwrap();
        }
        let mut art_scope = SummaryScope::default();
        art_scope.artifacts.insert(old_link.rel_path.clone());
        let (art_map, art_errs) =
            load_summary_map_for_workspace_scoped_best_effort(&ws, &conn_mut, &art_scope);
        assert!(art_errs.is_empty(), "unexpected errors: {art_errs:?}");
        assert_eq!(
            art_map
                .get("artifact")
                .and_then(|m| m.get(&old_link.rel_path))
                .map(|s| s.short_title.as_str()),
            Some("Old In-Scope Link"),
            "path-scoped artifact author summary older than 200 unrelated rows must be returned"
        );

        // Best-effort loader preserves already-loaded llm_summaries even if artifacts query fails.
        let mut partial_scope = SummaryScope::default();
        partial_scope.mail.insert("40".to_string());
        partial_scope.artifacts.insert(old_link.rel_path.clone());
        conn_mut.execute_batch("DROP TABLE artifacts;").unwrap();
        let (partial_map, partial_errs) =
            load_summary_map_for_workspace_scoped_best_effort(&ws, &conn_mut, &partial_scope);
        assert!(
            partial_map.get("mail").and_then(|m| m.get("40")).is_some(),
            "best-effort loader must preserve successfully loaded summaries when another query fails"
        );
        assert!(
            !partial_errs.is_empty(),
            "best-effort loader must report query errors for diagnostic logging"
        );
    }
}
