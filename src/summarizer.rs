use crate::config::{expand_env_value, Workspace};
use crate::db::{self, append_swarm_log};
use crate::models::now_iso;
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Serialize)]
pub struct LlmSummary {
    pub entity_type: String,
    pub entity_id: String,
    pub source_hash: String,
    pub short_title: String,
    pub summary: String,
    pub model: String,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
struct PendingSummaryJob {
    entity_type: String,
    entity_id: String,
    source_hash: String,
    system_prompt: String,
    user_prompt: String,
}

pub fn content_hash(input: &str) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    let d = h.finalize();
    d[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// Resolve API key from configured env var first, then optional 0600 secret file.
pub fn resolve_api_key(ws: &Workspace) -> Option<String> {
    let cfg = &ws.config.summarizer;
    if !cfg.enabled {
        return None;
    }
    if !cfg.api_key_env.trim().is_empty() {
        if let Ok(v) = std::env::var(&cfg.api_key_env) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    if let Some(ref raw_path) = cfg.api_key_file {
        let expanded = expand_env_value(raw_path);
        if let Ok(content) = std::fs::read_to_string(&expanded) {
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
        }
    }
    None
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
    let clean_title = clean_field(short_title, 56);
    let clean_summary = clean_field(summary, 220);
    conn.execute(
        "INSERT INTO llm_summaries
            (entity_type, entity_id, source_hash, short_title, summary, model, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(entity_type, entity_id) DO UPDATE SET
           source_hash = excluded.source_hash,
           short_title = excluded.short_title,
           summary = excluded.summary,
           model = excluded.model,
           updated_at = excluded.updated_at",
        params![
            entity_type,
            entity_id,
            source_hash,
            clean_title,
            clean_summary,
            model,
            now_iso()
        ],
    )?;
    Ok(())
}

pub fn get_summary(
    conn: &Connection,
    entity_type: &str,
    entity_id: &str,
) -> Result<Option<LlmSummary>> {
    conn.query_row(
        "SELECT entity_type, entity_id, source_hash, short_title, summary, model, updated_at
         FROM llm_summaries WHERE entity_type = ?1 AND entity_id = ?2",
        params![entity_type, entity_id],
        |r| {
            Ok(LlmSummary {
                entity_type: r.get(0)?,
                entity_id: r.get(1)?,
                source_hash: r.get(2)?,
                short_title: r.get(3)?,
                summary: r.get(4)?,
                model: r.get(5)?,
                updated_at: r.get(6)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

/// Load all cached summaries grouped by `entity_type -> entity_id` for O(1) dashboard & CLI lookup.
pub fn load_summary_map(conn: &Connection) -> Result<BTreeMap<String, BTreeMap<String, LlmSummary>>> {
    let mut stmt = conn.prepare(
        "SELECT entity_type, entity_id, source_hash, short_title, summary, model, updated_at
         FROM llm_summaries",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(LlmSummary {
            entity_type: r.get(0)?,
            entity_id: r.get(1)?,
            source_hash: r.get(2)?,
            short_title: r.get(3)?,
            summary: r.get(4)?,
            model: r.get(5)?,
            updated_at: r.get(6)?,
        })
    })?;
    let mut map: BTreeMap<String, BTreeMap<String, LlmSummary>> = BTreeMap::new();
    for r in rows {
        let s = r?;
        map.entry(s.entity_type.clone())
            .or_default()
            .insert(s.entity_id.clone(), s);
    }
    Ok(map)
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

/// Call DeepSeek / OpenAI-compatible chat completions endpoint with thinking disabled + JSON mode.
pub fn call_fast_llm(
    api_base: &str,
    model: &str,
    api_key: &str,
    system_prompt: &str,
    user_prompt: &str,
) -> Result<(String, String)> {
    let url = format!("{}/chat/completions", api_base.trim_end_matches('/'));
    let mut payload = serde_json::json!({
        "model": model,
        "messages": [
            { "role": "system", "content": system_prompt },
            { "role": "user", "content": user_prompt }
        ],
        "response_format": { "type": "json_object" },
        "max_tokens": 180,
        "temperature": 0.1
    });
    if api_base.contains("deepseek.com") || model.contains("deepseek") {
        payload["thinking"] = serde_json::json!({ "type": "disabled" });
    }

    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(5))
        .timeout_read(Duration::from_secs(20))
        .timeout_write(Duration::from_secs(10))
        .build();

    let resp = agent
        .post(&url)
        .set("Authorization", &format!("Bearer {api_key}"))
        .set("Content-Type", "application/json")
        .send_string(&payload.to_string())
        .with_context(|| format!("LLM summarizer request failed ({url})"))?;

    let body = resp.into_string()?;
    parse_llm_json_response(&body)
}

pub fn parse_llm_json_response(raw_http_body: &str) -> Result<(String, String)> {
    let outer: serde_json::Value =
        serde_json::from_str(raw_http_body).context("invalid LLM HTTP JSON")?;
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
    let parsed: serde_json::Value = serde_json::from_str(stripped)
        .with_context(|| format!("LLM content was not valid JSON: {stripped}"))?;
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
    Ok((short_title.to_string(), summary.to_string()))
}

const SYS_ENTITY_PROMPT: &str = r#"You condense developer swarm telemetry into crisp UI labels for a mobile dashboard.
Return ONLY valid JSON: {"short_title":"...","summary":"..."}
Rules:
- short_title: 2-6 plain words (<= 44 chars), scannable, preserves key codes like F1/E2/M0/#2942 if central, drops prompt boilerplate like "You are a...".
- summary: 1 crisp plain-English sentence (<= 140 chars) describing the concrete goal, progress, or verdict. No markdown fences or filler."#;

const SYS_PULSE_PROMPT: &str = r#"You write a live executive Mission Control pulse for a multi-agent engineering cluster.
Return ONLY valid JSON: {"short_title":"...","summary":"..."}
Rules:
- short_title: 3-6 words headline (<= 44 chars), e.g. "F1 Gate & ERNIE RFC Active" or "GPUs Saturated on M0/BF16".
- summary: 1-2 crisp sentences (<= 200 chars) summarizing what the coordinators, active jobs, and GPUs are accomplishing right now in plain English."#;

fn collect_pending_jobs(
    conn: &Connection,
    existing: &BTreeMap<String, BTreeMap<String, LlmSummary>>,
    limit: usize,
    include_pulse: bool,
) -> Result<Vec<PendingSummaryJob>> {
    let mut jobs = Vec::new();
    let is_fresh = |et: &str, eid: &str, h: &str| -> bool {
        existing
            .get(et)
            .and_then(|m| m.get(eid))
            .map(|s| s.source_hash == h)
            .unwrap_or(false)
    };

    // 1. Subagents (running first, then newest completed — fixes raw prompt snippets & slug names)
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
            if jobs.len() >= limit {
                break;
            }
            let (id, peer, role, name, brief, status) = r;
            let src = format!(
                "subagent|{}|{}|{}|{}|{}",
                peer,
                status,
                name,
                role,
                truncate_input(&brief, 1100)
            );
            let h = content_hash(&src);
            if !is_fresh("subagent", &id, &h) {
                jobs.push(PendingSummaryJob {
                    entity_type: "subagent".into(),
                    entity_id: id,
                    source_hash: h,
                    system_prompt: SYS_ENTITY_PROMPT.into(),
                    user_prompt: format!(
                        "Condense this subagent for a small orbiting satellite badge & card:\nPeer: {peer} | Role: {role} | Status: {status}\nRaw name: {name}\nBrief/Update:\n{}",
                        truncate_input(&brief, 1100)
                    ),
                });
            }
        }
    }

    // 2. Open Operator Asks
    if jobs.len() < limit {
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
            if jobs.len() >= limit {
                break;
            }
            let (id, from, prio, subj, body, rec, status) = r;
            let eid = id.to_string();
            let src = format!("ask|{from}|{status}|{subj}|{}|{rec}", truncate_input(&body, 700));
            let h = content_hash(&src);
            if !is_fresh("ask", &eid, &h) {
                jobs.push(PendingSummaryJob {
                    entity_type: "ask".into(),
                    entity_id: eid,
                    source_hash: h,
                    system_prompt: SYS_ENTITY_PROMPT.into(),
                    user_prompt: format!(
                        "Condense this operator decision request:\nFrom: {from} | Priority: {prio}\nSubject: {subj}\nRecommendation: {rec}\nDetails: {}",
                        truncate_input(&body, 700)
                    ),
                });
            }
        }
    }

    // 3. Open & in-progress Work Items
    if jobs.len() < limit {
        let mut stmt = conn.prepare(
            "SELECT id, kind, priority, status, title, body
             FROM items
             WHERE status != 'done'
             ORDER BY CASE status WHEN 'in_progress' THEN 0 WHEN 'review' THEN 1 WHEN 'blocked' THEN 2 ELSE 3 END, id DESC
             LIMIT 35",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        for r in rows.flatten() {
            if jobs.len() >= limit {
                break;
            }
            let (id, kind, prio, status, title, body) = r;
            let eid = id.to_string();
            let src = format!("item|{kind}|{title}|{}", truncate_input(&body, 700));
            let h = content_hash(&src);
            if !is_fresh("item", &eid, &h) {
                jobs.push(PendingSummaryJob {
                    entity_type: "item".into(),
                    entity_id: eid,
                    source_hash: h,
                    system_prompt: SYS_ENTITY_PROMPT.into(),
                    user_prompt: format!(
                        "Condense this work item for a compact mobile Kanban card:\nItem #{id} [{kind}|{prio}|{status}]\nTitle: {title}\nBody: {}",
                        truncate_input(&body, 700)
                    ),
                });
            }
        }
    }

    // 4. Recent Mail Messages
    if jobs.len() < limit {
        let mut stmt = conn.prepare(
            "SELECT id, from_peer, to_peer, kind, subject, body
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
            ))
        })?;
        for r in rows.flatten() {
            if jobs.len() >= limit {
                break;
            }
            let (id, from, to, kind, subj, body) = r;
            let eid = id.to_string();
            let src = format!("mail|{from}|{to}|{kind}|{subj}|{}", truncate_input(&body, 600));
            let h = content_hash(&src);
            if !is_fresh("mail", &eid, &h) {
                jobs.push(PendingSummaryJob {
                    entity_type: "mail".into(),
                    entity_id: eid,
                    source_hash: h,
                    system_prompt: SYS_ENTITY_PROMPT.into(),
                    user_prompt: format!(
                        "Condense this peer mail for a live ticker & comms feed:\n{from} -> {to} [{kind}]\nSubject: {subj}\nBody: {}",
                        truncate_input(&body, 600)
                    ),
                });
            }
        }
    }

    // 5. Executive Live Swarm Pulse (synthesized from live active items, jobs, subagents, events)
    if include_pulse && jobs.len() < limit {
        if let Ok(pulse_prompt) = build_pulse_context(conn) {
            let h = content_hash(&pulse_prompt);
            if !is_fresh("pulse", "live", &h) {
                jobs.push(PendingSummaryJob {
                    entity_type: "pulse".into(),
                    entity_id: "live".into(),
                    source_hash: h,
                    system_prompt: SYS_PULSE_PROMPT.into(),
                    user_prompt: pulse_prompt,
                });
            }
        }
    }

    Ok(jobs)
}

fn build_pulse_context(conn: &Connection) -> Result<String> {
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
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?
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
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?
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
            .query_map([], |r| Ok(format!("{}:{}", r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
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
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?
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
    let Some(api_key) = resolve_api_key(ws) else {
        return Ok(0);
    };
    let cfg = &ws.config.summarizer;
    let existing = load_summary_map(conn)?;
    let pending = collect_pending_jobs(conn, &existing, cfg.batch_per_tick.max(1), include_pulse)?;
    if pending.is_empty() {
        return Ok(0);
    }

    let mut saved = 0usize;
    for job in pending {
        match call_fast_llm(
            &cfg.api_base,
            &cfg.model,
            &api_key,
            &job.system_prompt,
            &job.user_prompt,
        ) {
            Ok((short_title, summary)) => {
                if upsert_summary(
                    conn,
                    &job.entity_type,
                    &job.entity_id,
                    &job.source_hash,
                    &short_title,
                    &summary,
                    &cfg.model,
                )
                .is_ok()
                {
                    saved += 1;
                }
            }
            Err(err) => {
                append_swarm_log(
                    ws,
                    "WARN",
                    "summarizer",
                    &format!(
                        "LLM summary failed for {}:{}: {}",
                        job.entity_type, job.entity_id, err
                    ),
                );
                // Back off the rest of this tick on API/network error
                break;
            }
        }
    }
    Ok(saved)
}

/// Spawn the detached background summarizer thread alongside `peerswarm serve` so HTTP/SSE
/// and the 3s telemetry collector never block on DeepSeek API latency.
pub fn spawn_summarizer_thread(
    ws: Workspace,
    stop: Arc<AtomicBool>,
    version: Arc<AtomicU64>,
) {
    if resolve_api_key(&ws).is_none() {
        return;
    }
    let pulse_every = Duration::from_secs(ws.config.summarizer.pulse_interval_secs.max(30));
    append_swarm_log(
        &ws,
        "INFO",
        "summarizer",
        &format!(
            "Background LLM summarizer enabled (model={} api_base={} batch={})",
            ws.config.summarizer.model,
            ws.config.summarizer.api_base,
            ws.config.summarizer.batch_per_tick
        ),
    );
    thread::spawn(move || {
        let mut last_pulse = Instant::now() - pulse_every;
        while !stop.load(Ordering::Relaxed) {
            let do_pulse = last_pulse.elapsed() >= pulse_every;
            if let Ok(conn) = db::open_workspace_db(&ws) {
                match run_summarizer_pass(&ws, &conn, do_pulse) {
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
