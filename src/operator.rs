use crate::config::Workspace;
use crate::db::{append_swarm_log, log_event};
use crate::mail::{self, SendMailInput};
use crate::models::now_iso;
use crate::pm;
use crate::push;
use anyhow::{bail, Result};
use regex::Regex;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::process::Command;
use std::sync::OnceLock;

pub const VALID_ASK_PRIORITIES: &[&str] = &["normal", "high", "urgent"];

#[derive(Debug, Clone, Serialize)]
pub struct OperatorAsk {
    pub id: i64,
    pub from_peer: String,
    pub item_id: Option<i64>,
    pub gh_issue_number: Option<i64>,
    pub priority: String,
    pub subject: String,
    pub body: String,
    pub recommendation: Option<String>,
    pub options: Vec<String>,
    pub artifact_path: Option<String>,
    pub status: String,
    pub answer: Option<String>,
    pub answered_by: Option<String>,
    pub answered_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub struct CreateAskInput<'a> {
    pub from_peer: &'a str,
    pub subject: &'a str,
    pub body: &'a str,
    pub recommendation: Option<&'a str>,
    pub options: Vec<String>,
    pub item_id: Option<i64>,
    pub gh_issue_number: Option<i64>,
    pub priority: &'a str,
    pub artifact_path: Option<&'a str>,
    pub mirror_github: bool,
    pub send_push: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReplyAskResult {
    pub ask: OperatorAsk,
    pub notified_peers: Vec<String>,
}

fn row_to_ask(r: &rusqlite::Row<'_>) -> rusqlite::Result<OperatorAsk> {
    let opts_raw: String = r.get(8)?;
    let options: Vec<String> = serde_json::from_str(&opts_raw).unwrap_or_default();
    Ok(OperatorAsk {
        id: r.get(0)?,
        from_peer: r.get(1)?,
        item_id: r.get(2)?,
        gh_issue_number: r.get(3)?,
        priority: r.get(4)?,
        subject: r.get(5)?,
        body: r.get(6)?,
        recommendation: r.get(7)?,
        options,
        artifact_path: r.get(9)?,
        status: r.get(10)?,
        answer: r.get(11)?,
        answered_by: r.get(12)?,
        answered_at: r.get(13)?,
        created_at: r.get(14)?,
        updated_at: r.get(15)?,
    })
}

pub fn get_ask(conn: &Connection, id: i64) -> Result<OperatorAsk> {
    conn.query_row(
        "SELECT id, from_peer, item_id, gh_issue_number, priority, subject, body,
                recommendation, options_json, artifact_path, status, answer,
                answered_by, answered_at, created_at, updated_at
         FROM operator_asks WHERE id = ?1",
        params![id],
        row_to_ask,
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("operator ask #{id} not found"))
}

pub fn list_asks(
    conn: &Connection,
    status_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<OperatorAsk>> {
    let lim = limit.max(1) as i64;
    let mut out = Vec::new();
    if let Some(st) = status_filter {
        let mut stmt = conn.prepare(
            "SELECT id, from_peer, item_id, gh_issue_number, priority, subject, body,
                    recommendation, options_json, artifact_path, status, answer,
                    answered_by, answered_at, created_at, updated_at
             FROM operator_asks WHERE status = ?1 ORDER BY id DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![st, lim], row_to_ask)?;
        for r in rows {
            out.push(r?);
        }
    } else {
        let mut stmt = conn.prepare(
            "SELECT id, from_peer, item_id, gh_issue_number, priority, subject, body,
                    recommendation, options_json, artifact_path, status, answer,
                    answered_by, answered_at, created_at, updated_at
             FROM operator_asks
             ORDER BY CASE status WHEN 'open' THEN 0 ELSE 1 END, id DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![lim], row_to_ask)?;
        for r in rows {
            out.push(r?);
        }
    }
    Ok(out)
}

/// Detect an explicit GitHub issue/PR reference (`https://github.com/<repo>/(issues|pull)/<N>`
/// or `GH #N` / `GitHub #N` / `PR #N`) from ask text without misinterpreting bare local `#N` IDs.
fn detect_gh_issue_from_text(text: &str, repo: Option<&str>) -> Option<i64> {
    static GH_URL_RE: OnceLock<Regex> = OnceLock::new();
    static GH_TAG_RE: OnceLock<Regex> = OnceLock::new();
    let url_re = GH_URL_RE.get_or_init(|| {
        Regex::new(
            r"(?i)https?://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/(?:issues|pull)/(\d+)",
        )
        .unwrap()
    });
    for cap in url_re.captures_iter(text) {
        let cap_repo = cap.get(1).map(|m| m.as_str()).unwrap_or("");
        if repo.is_none_or(|r| r.eq_ignore_ascii_case(cap_repo)) {
            if let Some(n) = cap.get(2).and_then(|m| m.as_str().parse::<i64>().ok()) {
                return Some(n);
            }
        }
    }
    let tag_re = GH_TAG_RE.get_or_init(|| {
        Regex::new(r"(?i)\b(?:gh|github|pr)\s*#(\d+)\b").unwrap()
    });
    if let Some(cap) = tag_re.captures(text) {
        if let Some(n) = cap.get(1).and_then(|m| m.as_str().parse::<i64>().ok()) {
            return Some(n);
        }
    }
    None
}

/// Ensure the ask body includes the full clickable GitHub URL whenever a repo and issue/PR number
/// are known, avoiding duplication if an issue or pull URL for that number is already present.
fn ensure_gh_url_in_body(body: &str, repo: Option<&str>, gh_num: Option<i64>) -> String {
    let trimmed = body.trim();
    let (Some(repo), Some(num)) = (repo.map(str::trim).filter(|r| !r.is_empty()), gh_num) else {
        return trimmed.to_string();
    };
    let lower = trimmed.to_ascii_lowercase();
    let repo_lower = repo.to_ascii_lowercase();
    let issue_needle = format!("github.com/{repo_lower}/issues/{num}");
    let pull_needle = format!("github.com/{repo_lower}/pull/{num}");
    if lower.contains(&issue_needle) || lower.contains(&pull_needle) {
        return trimmed.to_string();
    }
    let url = format!("https://github.com/{repo}/issues/{num}");
    if trimmed.is_empty() {
        format!("GitHub: {url}")
    } else {
        format!("{trimmed}\n\nGitHub: {url}")
    }
}

/// Create a structured Operator Inbox ask, mirror details onto the linked local item and
/// (best-effort) GitHub issue, and dispatch an iOS/browser Web Push notification.
pub fn create_ask(
    ws: &Workspace,
    conn: &Connection,
    input: CreateAskInput<'_>,
) -> Result<OperatorAsk> {
    if !VALID_ASK_PRIORITIES.contains(&input.priority) {
        bail!(
            "invalid priority '{}' (expected: {})",
            input.priority,
            VALID_ASK_PRIORITIES.join(", ")
        );
    }
    if input.subject.trim().is_empty() {
        bail!("operator ask subject cannot be empty");
    }

    let gh_repo = ws
        .config
        .github
        .repo
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty());

    // Resolve GitHub issue number from explicit flag, linked local PM item, or explicit GH/PR text
    let mut explicit_gh_num = input.gh_issue_number;
    if explicit_gh_num.is_none() {
        if let Some(iid) = input.item_id {
            if let Ok(item) = pm::get_item(conn, iid) {
                explicit_gh_num = item.gh_issue_number;
            }
        }
    }
    let gh_num = explicit_gh_num
        .or_else(|| detect_gh_issue_from_text(input.subject, gh_repo))
        .or_else(|| detect_gh_issue_from_text(input.body, gh_repo));

    let raw_body = input.body.trim();
    let enriched_body = ensure_gh_url_in_body(raw_body, gh_repo, gh_num);

    let cleaned_opts: Vec<String> = input
        .options
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let opts_json = serde_json::to_string(&cleaned_opts)?;
    let now = now_iso();

    conn.execute(
        "INSERT INTO operator_asks (
            from_peer, item_id, gh_issue_number, priority, subject, body,
            recommendation, options_json, artifact_path, status, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'open', ?10, ?10)",
        params![
            input.from_peer,
            input.item_id,
            gh_num,
            input.priority,
            input.subject.trim(),
            enriched_body,
            input.recommendation.map(str::trim).filter(|s| !s.is_empty()),
            opts_json,
            input.artifact_path.map(str::trim).filter(|s| !s.is_empty()),
            now
        ],
    )?;
    let id = conn.last_insert_rowid();
    let ask = get_ask(conn, id)?;

    // Mirror onto the linked local item's comment thread so the ticket holds full context
    if let Some(iid) = ask.item_id {
        let mut ticket_md = format!(
            "### [Operator Ask #{id}] {}\n**From:** `{}` | **Priority:** `{}`\n\n{}",
            ask.subject, ask.from_peer, ask.priority, ask.body
        );
        if let Some(rec) = &ask.recommendation {
            ticket_md.push_str(&format!("\n\n**Recommendation:** {rec}"));
        }
        if !ask.options.is_empty() {
            ticket_md.push_str(&format!("\n**Options:** {}", ask.options.join(" | ")));
        }
        if let Some(art) = &ask.artifact_path {
            ticket_md.push_str(&format!("\n**Artifact:** `{art}`"));
        }
        let _ = pm::add_comment(conn, iid, &ask.from_peer, &ticket_md);
    }

    // Best-effort mirror onto GitHub issue (only when explicitly linked via --gh-issue or --item)
    if input.mirror_github && ws.config.github.enabled {
        if let Some(num) = explicit_gh_num {
            if let Some(repo) = gh_repo.map(str::to_string) {
                let mut gh_body = format!(
                    "### PeerSwarm Operator Decision Needed (#{id})\n**From:** `{}` | **Priority:** `{}`\n\n**{}**\n\n{}",
                    ask.from_peer, ask.priority, ask.subject, raw_body
                );
                if let Some(rec) = &ask.recommendation {
                    gh_body.push_str(&format!("\n\n**Recommendation:** {rec}"));
                }
                if !ask.options.is_empty() {
                    gh_body.push_str(&format!("\n**Options:** {}", ask.options.join(" · ")));
                }
                if let Some(art) = &ask.artifact_path {
                    gh_body.push_str(&format!("\n**Artifact:** `{art}`"));
                }
                let ws_c = ws.clone();
                std::thread::spawn(move || {
                    let out = Command::new("gh")
                        .args(["issue", "comment", &num.to_string(), "-R", &repo, "--body", &gh_body])
                        .current_dir(&ws_c.repo_root)
                        .output();
                    if let Err(e) = out {
                        append_swarm_log(&ws_c, "WARN", "gh-ask", &format!("failed commenting GH #{num}: {e}"));
                    } else if let Ok(o) = out {
                        if !o.status.success() {
                            append_swarm_log(
                                &ws_c,
                                "WARN",
                                "gh-ask",
                                &format!(
                                    "gh issue comment #{num} failed: {}",
                                    String::from_utf8_lossy(&o.stderr).trim()
                                ),
                            );
                        }
                    }
                });
            }
        }
    }

    log_event(
        conn,
        "operator.ask",
        &ask.from_peer,
        &format!(
            "Ask #{id} ({}) from {}: {}",
            ask.priority, ask.from_peer, ask.subject
        ),
        Some(&serde_json::json!({
            "ask_id": id,
            "from_peer": ask.from_peer,
            "item_id": ask.item_id,
            "gh_issue_number": ask.gh_issue_number,
            "priority": ask.priority,
        })),
    )?;

    if input.send_push {
        let payload = push::build_ask_push_payload(
            &ask.from_peer,
            &ask.subject,
            ask.recommendation.as_deref(),
            id,
        );
        push::notify_async(
            ws,
            payload["title"].as_str().unwrap_or("Decision needed").to_string(),
            payload["body"].as_str().unwrap_or("").to_string(),
            payload["url"].as_str().unwrap_or("/#ask").to_string(),
            payload["tag"].as_str().unwrap_or("peerswarm-ask").to_string(),
            Some(id),
        );
    }

    Ok(ask)
}

/// Record the operator's decision, mirror to the linked ticket, and mail + nudge the requesting
/// peer (and master coordinator) immediately.
pub fn reply_ask(
    ws: &Workspace,
    conn: &Connection,
    ask_id: i64,
    answer: &str,
    answered_by: &str,
) -> Result<ReplyAskResult> {
    let ans = answer.trim();
    if ans.is_empty() {
        bail!("reply answer cannot be empty");
    }
    let existing = get_ask(conn, ask_id)?;
    let now = now_iso();
    conn.execute(
        "UPDATE operator_asks
         SET status = 'answered', answer = ?1, answered_by = ?2, answered_at = ?3, updated_at = ?3
         WHERE id = ?4",
        params![ans, answered_by, now, ask_id],
    )?;
    let updated = get_ask(conn, ask_id)?;

    if let Some(iid) = updated.item_id {
        let md = format!(
            "### [Operator Decision #{ask_id}] {}\n**Answered by:** `{answered_by}`\n\n{}",
            updated.subject, ans
        );
        let _ = pm::add_comment(conn, iid, answered_by, &md);
    }

    let mut targets = Vec::new();
    if ws.config.peers.contains_key(&existing.from_peer) {
        targets.push(existing.from_peer.clone());
    }
    let master = ws.config.project.master.clone();
    if !targets.contains(&master) && ws.config.peers.contains_key(&master) {
        targets.push(master);
    }

    let mail_subject = format!("Operator decision (#{ask_id}): {}", existing.subject);
    let mail_body = format!(
        "Operator ({answered_by}) answered Ask #{ask_id} ('{}'):\n\n{}\n\nOriginal ask from `{}`.",
        existing.subject, ans, existing.from_peer
    );
    let mut notified_peers = Vec::new();
    for target in &targets {
        if mail::send_mail(
            ws,
            conn,
            SendMailInput {
                from_peer: "operator",
                to_target: target,
                kind: "decision",
                priority: "high",
                subject: &mail_subject,
                body: &mail_body,
                item_id: existing.item_id,
                tier_hint: None,
                thread_id: None,
                artifact_path: existing.artifact_path.as_deref(),
                allow_nudge: true,
            },
        )
        .is_ok()
        {
            notified_peers.push(target.clone());
        }
    }

    log_event(
        conn,
        "operator.reply",
        answered_by,
        &format!("Answered Ask #{ask_id} ('{}'): {ans}", existing.subject),
        Some(&serde_json::json!({
            "ask_id": ask_id,
            "notified_peers": notified_peers,
        })),
    )?;

    Ok(ReplyAskResult {
        ask: updated,
        notified_peers,
    })
}

pub fn dismiss_ask(
    conn: &Connection,
    ask_id: i64,
    reason: Option<&str>,
    actor: &str,
) -> Result<OperatorAsk> {
    let existing = get_ask(conn, ask_id)?;
    let now = now_iso();
    conn.execute(
        "UPDATE operator_asks
         SET status = 'dismissed',
             answer = COALESCE(?1, answer),
             answered_by = ?2,
             answered_at = ?3,
             updated_at = ?3
         WHERE id = ?4",
        params![reason.map(str::trim).filter(|s| !s.is_empty()), actor, now, ask_id],
    )?;
    log_event(
        conn,
        "operator.dismiss",
        actor,
        &format!("Dismissed Ask #{ask_id}: {}", existing.subject),
        None,
    )?;
    get_ask(conn, ask_id)
}

// ---------------------------------------------------------------------------
// §2.1 Read watermarks (`operator_read_marks`), §2.2 Digest, §3 Chat & Dedupe
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct DigestReadMark {
    pub event_id: i64,
    pub at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChatReadMark {
    pub message_id: i64,
    pub at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperatorReadState {
    pub digest: Option<DigestReadMark>,
    pub chat: std::collections::BTreeMap<String, ChatReadMark>,
}

/// Monotonic forward-only read watermark update (`N1`):
/// - Caps `digest` at `MAX(events.id)` and `chat` at `MAX(messages.id)` so a bogus huge value
///   cannot hide future digests/messages.
/// - Validates `peer` for `chat` (`"all"` or configured peer).
/// - Marking `chat` for `"all"` advances every configured peer's chat watermark up to
///   `min(up_to, peer's max message id)` so `unread_total` drops cleanly.
/// Returns `(current_watermark, current_at, moved_forward)`.
pub fn advance_read_mark(
    ws: &Workspace,
    conn: &Connection,
    scope: &str,
    peer: &str,
    up_to: i64,
) -> Result<(i64, String, bool)> {
    let cap_max: i64 = match scope {
        "digest" => conn
            .query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |r| r.get(0))
            .unwrap_or(0),
        "chat" => {
            if peer != "all" && !ws.config.peers.contains_key(peer) {
                bail!("unknown chat peer '{peer}'");
            }
            conn.query_row("SELECT COALESCE(MAX(id), 0) FROM messages", [], |r| r.get(0))
                .unwrap_or(0)
        }
        other => bail!("invalid read-mark scope '{other}'"),
    };

    let bounded = up_to.clamp(0, cap_max);
    let now = now_iso();

    if scope == "chat" && peer == "all" {
        let mut any_moved = false;
        for pid in ws.config.peers.keys() {
            let peer_max: i64 = conn
                .query_row(
                    "SELECT COALESCE(MAX(id), 0) FROM messages
                     WHERE (from_peer = 'operator' AND to_peer = ?1)
                        OR (from_peer = ?1 AND to_peer = 'operator')",
                    params![pid],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            let target = bounded.min(peer_max);
            let (_, _, moved) = upsert_single_read_mark(conn, "chat", pid, target, &now)?;
            if moved {
                any_moved = true;
            }
        }
        let (wm, at, moved_all) = upsert_single_read_mark(conn, "chat", "all", bounded, &now)?;
        return Ok((wm, at, any_moved || moved_all));
    }

    upsert_single_read_mark(conn, scope, peer, bounded, &now)
}

fn upsert_single_read_mark(
    conn: &Connection,
    scope: &str,
    peer: &str,
    target: i64,
    now: &str,
) -> Result<(i64, String, bool)> {
    let existing: Option<(i64, String)> = conn
        .query_row(
            "SELECT watermark, updated_at FROM operator_read_marks WHERE scope = ?1 AND peer = ?2",
            params![scope, peer],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((cur, cur_at)) = existing {
        if target <= cur {
            return Ok((cur, cur_at, false));
        }
    }
    conn.execute(
        "INSERT INTO operator_read_marks (scope, peer, watermark, updated_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(scope, peer) DO UPDATE SET
           watermark = excluded.watermark,
           updated_at = excluded.updated_at",
        params![scope, peer, target, now],
    )?;
    Ok((target, now.to_string(), true))
}

pub fn load_operator_read_state(conn: &Connection) -> Result<OperatorReadState> {
    let mut stmt = conn.prepare(
        "SELECT scope, peer, watermark, updated_at FROM operator_read_marks ORDER BY scope, peer",
    )?;
    let mut digest = None;
    let mut chat = std::collections::BTreeMap::new();
    let rows = stmt.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
            r.get::<_, String>(3)?,
        ))
    })?;
    for r in rows {
        let (scope, peer, wm, at) = r?;
        match scope.as_str() {
            "digest" => {
                digest = Some(DigestReadMark { event_id: wm, at });
            }
            "chat" if !peer.is_empty() => {
                chat.insert(peer, ChatReadMark { message_id: wm, at });
            }
            _ => {}
        }
    }
    Ok(OperatorReadState { digest, chat })
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DigestCounts {
    pub asks_opened: i64,
    pub asks_answered: i64,
    pub merges_landed: i64,
    pub merges_rejected: i64,
    pub reviews_changes_requested: i64,
    pub reviews_approved: i64,
    pub jobs_failed: i64,
    pub jobs_succeeded: i64,
    pub items_done: i64,
    pub items_created: i64,
    pub mail: i64,
    pub peer_restarts: i64,
    pub account_switches: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DigestRef {
    #[serde(rename = "type")]
    pub ref_type: String,
    pub id: serde_json::Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct DigestHighlight {
    pub kind: String,
    pub text: String,
    #[serde(rename = "ref", skip_serializing_if = "Option::is_none")]
    pub target_ref: Option<DigestRef>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DigestSummarySnippet {
    pub short_title: String,
    pub summary: String,
    pub model: String,
    pub updated_at: String,
    pub stale: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct DigestPayload {
    pub since_event_id: i64,
    pub since: String,
    pub counts: DigestCounts,
    pub highlights: Vec<DigestHighlight>,
    pub summary: Option<DigestSummarySnippet>,
}

fn extract_first_hash_int(s: &str) -> Option<i64> {
    let idx = s.find('#')?;
    let digits: String = s[idx + 1..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse::<i64>().ok()
    }
}

pub fn compute_digest(conn: &Connection) -> Result<DigestPayload> {
    let read_state = load_operator_read_state(conn)?;
    let (since_event_id, since): (i64, String) = if let Some(dm) = read_state.digest {
        (dm.event_id, dm.at)
    } else {
        let since_dt = chrono::Utc::now() - chrono::Duration::hours(6);
        let since_iso = since_dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let base_id: i64 = conn
            .query_row(
                "SELECT COALESCE(MAX(id), 0) FROM events WHERE created_at < ?1",
                params![since_iso],
                |r| r.get(0),
            )
            .unwrap_or(0);
        (base_id, since_iso)
    };

    // N4: Aggregate all 13 digest counts directly in SQL instead of loading every event row!
    let (counts, total_events): (DigestCounts, i64) = conn.query_row(
        "SELECT
            COALESCE(SUM(CASE WHEN kind = 'operator.ask' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'operator.reply' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'merge.status' AND (
                COALESCE(details_json, '') LIKE '%\"status\":\"merged\"%' OR summary LIKE '%-> merged%'
            ) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'merge.status' AND (
                COALESCE(details_json, '') LIKE '%\"status\":\"rejected\"%' OR summary LIKE '%-> rejected%'
            ) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'review.submit' AND (
                COALESCE(details_json, '') LIKE '%\"verdict\":\"changes_requested\"%' OR summary LIKE '%changes_requested%'
            ) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'review.submit' AND (
                COALESCE(details_json, '') LIKE '%\"verdict\":\"approved\"%' OR summary LIKE '%-> approved%'
            ) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'job.failed' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'job.succeeded' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'item.update' AND (
                COALESCE(details_json, '') LIKE '%\"status\":\"done\"%'
            ) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'item.create' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'mail.send' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind IN ('peer.restart', 'peer.auto_restart') THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN kind = 'account.switch' THEN 1 ELSE 0 END), 0),
            COUNT(*)
         FROM events
         WHERE id > ?1",
        params![since_event_id],
        |r| {
            Ok((
                DigestCounts {
                    asks_opened: r.get(0)?,
                    asks_answered: r.get(1)?,
                    merges_landed: r.get(2)?,
                    merges_rejected: r.get(3)?,
                    reviews_changes_requested: r.get(4)?,
                    reviews_approved: r.get(5)?,
                    jobs_failed: r.get(6)?,
                    jobs_succeeded: r.get(7)?,
                    items_done: r.get(8)?,
                    items_created: r.get(9)?,
                    mail: r.get(10)?,
                    peer_restarts: r.get(11)?,
                    account_switches: r.get(12)?,
                },
                r.get(13)?,
            ))
        },
    )?;

    // N4: Bounded highlight query (at most 60 highlight-eligible events instead of full table)
    let mut scored_highlights: Vec<(u8, i64, DigestHighlight)> = Vec::new();
    {
        let mut stmt = conn.prepare(
            "SELECT id, kind, actor, summary, details_json, created_at
             FROM events
             WHERE id > ?1
               AND kind IN (
                 'operator.ask', 'job.failed', 'peer.crash_loop', 'peer.breaker_open',
                 'merge.status', 'review.submit', 'peer.restart', 'peer.auto_restart',
                 'account.switch', 'item.update'
               )
             ORDER BY id DESC
             LIMIT 60",
        )?;
        let rows = stmt.query_map(params![since_event_id], |r| {
            Ok(crate::models::EventRecord {
                id: r.get(0)?,
                kind: r.get(1)?,
                actor: r.get(2)?,
                summary: r.get(3)?,
                details_json: r.get(4)?,
                created_at: r.get(5)?,
            })
        })?;
        for ev_res in rows {
            let ev = ev_res?;
            let details: Option<serde_json::Value> = ev
                .details_json
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok());
            match ev.kind.as_str() {
                "operator.ask" => {
                    let aid = details
                        .as_ref()
                        .and_then(|d| d.get("ask_id").and_then(|v| v.as_i64()))
                        .or_else(|| extract_first_hash_int(&ev.summary));
                    scored_highlights.push((
                        0,
                        ev.id,
                        DigestHighlight {
                            kind: "ask".into(),
                            text: ev.summary,
                            target_ref: aid.map(|id| DigestRef {
                                ref_type: "ask".into(),
                                id: serde_json::json!(id),
                            }),
                        },
                    ));
                }
                "job.failed" => {
                    let jid = details
                        .as_ref()
                        .and_then(|d| d.get("job_id").and_then(|v| v.as_i64()))
                        .or_else(|| extract_first_hash_int(&ev.summary));
                    scored_highlights.push((
                        1,
                        ev.id,
                        DigestHighlight {
                            kind: "job".into(),
                            text: ev.summary,
                            target_ref: jid.map(|id| DigestRef {
                                ref_type: "job".into(),
                                id: serde_json::json!(id),
                            }),
                        },
                    ));
                }
                "peer.crash_loop" | "peer.breaker_open" => {
                    scored_highlights.push((
                        1,
                        ev.id,
                        DigestHighlight {
                            kind: "peer".into(),
                            text: ev.summary,
                            target_ref: Some(DigestRef {
                                ref_type: "peer".into(),
                                id: serde_json::json!(ev.actor),
                            }),
                        },
                    ));
                }
                "merge.status" => {
                    let st = details
                        .as_ref()
                        .and_then(|d| d.get("status").and_then(|v| v.as_str()))
                        .unwrap_or_else(|| {
                            if ev.summary.contains("-> merged") {
                                "merged"
                            } else if ev.summary.contains("-> rejected") {
                                "rejected"
                            } else {
                                ""
                            }
                        });
                    if st == "merged" || st == "rejected" {
                        let mid = details
                            .as_ref()
                            .and_then(|d| d.get("merge_id").and_then(|v| v.as_i64()))
                            .or_else(|| extract_first_hash_int(&ev.summary));
                        scored_highlights.push((
                            2,
                            ev.id,
                            DigestHighlight {
                                kind: "merge".into(),
                                text: ev.summary,
                                target_ref: mid.map(|id| DigestRef {
                                    ref_type: "merge".into(),
                                    id: serde_json::json!(id),
                                }),
                            },
                        ));
                    }
                }
                "review.submit" => {
                    let verdict = details
                        .as_ref()
                        .and_then(|d| d.get("verdict").and_then(|v| v.as_str()))
                        .unwrap_or_else(|| {
                            if ev.summary.contains("changes_requested") {
                                "changes_requested"
                            } else if ev.summary.contains("approved") {
                                "approved"
                            } else {
                                ""
                            }
                        });
                    let rid = details
                        .as_ref()
                        .and_then(|d| d.get("review_id").and_then(|v| v.as_i64()))
                        .or_else(|| extract_first_hash_int(&ev.summary));
                    if verdict == "changes_requested" || verdict == "approved" {
                        let prio = if verdict == "changes_requested" { 3 } else { 4 };
                        scored_highlights.push((
                            prio,
                            ev.id,
                            DigestHighlight {
                                kind: "review".into(),
                                text: ev.summary,
                                target_ref: rid.map(|id| DigestRef {
                                    ref_type: "review".into(),
                                    id: serde_json::json!(id),
                                }),
                            },
                        ));
                    }
                }
                "peer.restart" | "peer.auto_restart" => {
                    scored_highlights.push((
                        3,
                        ev.id,
                        DigestHighlight {
                            kind: "peer".into(),
                            text: ev.summary,
                            target_ref: Some(DigestRef {
                                ref_type: "peer".into(),
                                id: serde_json::json!(ev.actor),
                            }),
                        },
                    ));
                }
                "account.switch" => {
                    scored_highlights.push((
                        4,
                        ev.id,
                        DigestHighlight {
                            kind: "peer".into(),
                            text: ev.summary,
                            target_ref: Some(DigestRef {
                                ref_type: "peer".into(),
                                id: serde_json::json!(ev.actor),
                            }),
                        },
                    ));
                }
                "item.update" => {
                    let st = details
                        .as_ref()
                        .and_then(|d| d.get("status").and_then(|v| v.as_str()))
                        .unwrap_or("");
                    if st == "done" {
                        let iid = details
                            .as_ref()
                            .and_then(|d| d.get("item_id").and_then(|v| v.as_i64()))
                            .or_else(|| extract_first_hash_int(&ev.summary));
                        scored_highlights.push((
                            5,
                            ev.id,
                            DigestHighlight {
                                kind: "item".into(),
                                text: ev.summary,
                                target_ref: iid.map(|id| DigestRef {
                                    ref_type: "item".into(),
                                    id: serde_json::json!(id),
                                }),
                            },
                        ));
                    }
                }
                _ => {}
            }
        }
    }

    scored_highlights.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    let highlights: Vec<DigestHighlight> = scored_highlights
        .into_iter()
        .take(6)
        .map(|(_, _, h)| h)
        .collect();

    let summary = if total_events == 0 {
        None
    } else {
        crate::summarizer::get_summary(conn, "digest", "current")
            .ok()
            .flatten()
            .map(|s| DigestSummarySnippet {
                short_title: s.short_title,
                summary: s.summary,
                model: s.model,
                updated_at: s.updated_at,
                stale: s.stale,
            })
    };

    Ok(DigestPayload {
        since_event_id,
        since,
        counts,
        highlights,
        summary,
    })
}

// ---------------------------------------------------------------------------
// §3 Operator Chat History, Overview & Idempotent Send Dedupe
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct OperatorChatMessage {
    pub id: i64,
    pub from: String,
    pub to: String,
    pub kind: String,
    pub priority: String,
    pub subject: String,
    pub body: String,
    pub created_at: String,
    pub delivered_at: Option<String>,
    pub read_at: Option<String>,
    pub item_id: Option<i64>,
    pub ask_id: Option<i64>,
    pub artifact_path: Option<String>,
    pub reply_to: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<crate::models::ChatAttachmentView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_refs: Vec<crate::models::ContextRefView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperatorChatHistoryResponse {
    pub peer: String,
    pub thread_id: String,
    pub messages: Vec<OperatorChatMessage>,
    pub asks: Vec<OperatorAsk>,
    pub has_more: bool,
    pub unread: i64,
    pub read_up_to: i64,
    pub summary: Option<crate::summarizer::LlmSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperatorChatThreadSummary {
    pub thread_id: String,
    pub last_message_id: Option<i64>,
    pub last_from: Option<String>,
    pub last_at: Option<String>,
    pub last_preview: Option<String>,
    pub unread: i64,
    pub awaiting_reply: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct OperatorChatOverview {
    pub unread_total: i64,
    pub threads: std::collections::BTreeMap<String, OperatorChatThreadSummary>,
}

fn preview_text(
    body: &str,
    subject: &str,
    stored_context_refs: &[crate::models::ContextRef],
    max_chars: usize,
) -> String {
    let no_ctx = crate::context::strip_context_header_for_preview(body, stored_context_refs);
    let stripped = crate::summarizer::strip_attachment_lines_for_summary(&no_ctx, 0);
    let raw = if stripped.trim().is_empty() {
        subject
    } else {
        stripped.as_str()
    };
    let clean: String = raw
        .replace('\r', " ")
        .replace('\n', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if clean.chars().count() <= max_chars {
        clean
    } else {
        let cut: String = clean.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{}…", cut.trim_end())
    }
}

pub fn load_chat_history(
    ws: &Workspace,
    conn: &Connection,
    peer: &str,
    limit: usize,
    before: Option<i64>,
) -> Result<OperatorChatHistoryResponse> {
    let lim = limit.clamp(1, 200) as i64;
    let fetch_lim = lim + 1;
    let read_state = load_operator_read_state(conn)?;

    let (read_up_to, read_at_mark): (i64, Option<String>) = if peer == "all" {
        read_state
            .chat
            .get("all")
            .map(|m| (m.message_id, Some(m.at.clone())))
            .unwrap_or((0, None))
    } else {
        read_state
            .chat
            .get(peer)
            .map(|m| (m.message_id, Some(m.at.clone())))
            .unwrap_or((0, None))
    };

    let mut raw_rows: Vec<(crate::models::MailMessage, Option<String>, Option<String>)> = Vec::new();
    if peer == "all" {
        // Broadcasts sent by operator (thread_id = 'op-all' or sent to multiple peers in one thread)
        let before_clause = if before.is_some() { "AND m.id < ?1" } else { "" };
        let sql = format!(
            "SELECT m.id, m.thread_id, m.from_peer, m.to_peer, m.kind, m.priority, m.subject, m.body,
                    m.item_id, m.tier_hint, m.artifact_path, m.created_at, m.read_at, m.acked_at,
                    m.delivered_at, m.reply_to, m.client_id, m.attachments_json, m.context_refs_json
             FROM messages m
             WHERE m.id IN (
               SELECT MIN(id) FROM messages
               WHERE thread_id = 'op-all'
                  OR (from_peer = 'operator' AND thread_id IN (
                      SELECT thread_id FROM messages WHERE from_peer = 'operator'
                      GROUP BY thread_id HAVING COUNT(DISTINCT to_peer) > 1
                  ))
               GROUP BY CASE
                   WHEN send_group_id IS NOT NULL AND send_group_id != '' THEN 'sg:' || send_group_id
                   ELSE 'legacy:' || thread_id || '|' || from_peer || '|' || created_at || '|' || body
               END
             )
             {before_clause}
             ORDER BY m.id DESC
             LIMIT ?{}",
            if before.is_some() { 2 } else { 1 }
        );
        let mut stmt = conn.prepare(&sql)?;
        let map_fn = |r: &rusqlite::Row<'_>| {
            let from: String = r.get(2)?;
            let to = if from == "operator" {
                "all".to_string()
            } else {
                r.get(3)?
            };
            let att_json: Option<String> = r.get(17)?;
            let ctx_json: Option<String> = r.get(18)?;
            Ok((
                crate::models::MailMessage {
                    id: r.get(0)?,
                    thread_id: r.get(1)?,
                    from_peer: from,
                    to_peer: to,
                    kind: r.get(4)?,
                    priority: r.get(5)?,
                    subject: r.get(6)?,
                    body: r.get(7)?,
                    item_id: r.get(8)?,
                    tier_hint: r.get(9)?,
                    artifact_path: r.get(10)?,
                    created_at: r.get(11)?,
                    read_at: r.get(12)?,
                    acked_at: r.get(13)?,
                    delivered_at: r.get(14)?,
                    reply_to: r.get(15)?,
                    client_id: r.get(16)?,
                    attachments: Vec::new(),
                    context_refs: Vec::new(),
                },
                att_json,
                ctx_json,
            ))
        };
        if let Some(b) = before {
            for r in stmt.query_map(params![b, fetch_lim], map_fn)? {
                raw_rows.push(r?);
            }
        } else {
            for r in stmt.query_map(params![fetch_lim], map_fn)? {
                raw_rows.push(r?);
            }
        }
    } else {
        let sql = if before.is_some() {
            "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                    item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                    delivered_at, reply_to, client_id, attachments_json, context_refs_json
             FROM messages
             WHERE ((from_peer = 'operator' AND to_peer = ?1)
                 OR (from_peer = ?1 AND to_peer = 'operator'))
               AND id < ?2
             ORDER BY id DESC
             LIMIT ?3"
        } else {
            "SELECT id, thread_id, from_peer, to_peer, kind, priority, subject, body,
                    item_id, tier_hint, artifact_path, created_at, read_at, acked_at,
                    delivered_at, reply_to, client_id, attachments_json, context_refs_json
             FROM messages
             WHERE ((from_peer = 'operator' AND to_peer = ?1)
                 OR (from_peer = ?1 AND to_peer = 'operator'))
             ORDER BY id DESC
             LIMIT ?2"
        };
        let mut stmt = conn.prepare(sql)?;
        let map_fn = |r: &rusqlite::Row<'_>| {
            let att_json: Option<String> = r.get(17)?;
            let ctx_json: Option<String> = r.get(18)?;
            Ok((
                crate::models::MailMessage {
                    id: r.get(0)?,
                    thread_id: r.get(1)?,
                    from_peer: r.get(2)?,
                    to_peer: r.get(3)?,
                    kind: r.get(4)?,
                    priority: r.get(5)?,
                    subject: r.get(6)?,
                    body: r.get(7)?,
                    item_id: r.get(8)?,
                    tier_hint: r.get(9)?,
                    artifact_path: r.get(10)?,
                    created_at: r.get(11)?,
                    read_at: r.get(12)?,
                    acked_at: r.get(13)?,
                    delivered_at: r.get(14)?,
                    reply_to: r.get(15)?,
                    client_id: r.get(16)?,
                    attachments: Vec::new(),
                    context_refs: Vec::new(),
                },
                att_json,
                ctx_json,
            ))
        };
        if let Some(b) = before {
            for r in stmt.query_map(params![peer, b, fetch_lim], map_fn)? {
                raw_rows.push(r?);
            }
        } else {
            for r in stmt.query_map(params![peer, fetch_lim], map_fn)? {
                raw_rows.push(r?);
            }
        }
    }

    let has_more = raw_rows.len() as i64 > lim;
    raw_rows.truncate(lim as usize);
    // Contract §3.1: messages are oldest first
    raw_rows.reverse();

    let messages: Vec<OperatorChatMessage> = raw_rows
        .into_iter()
        .map(|(m, att_json, ctx_json)| {
            let effective_read_at = if m.to_peer == "operator" {
                if m.id <= read_up_to {
                    read_at_mark.clone()
                } else {
                    None
                }
            } else {
                m.read_at.or(m.acked_at)
            };
            let att_ids = crate::artifact::parse_attachment_ids_json(att_json.as_deref());
            let attachments = if att_ids.is_empty() {
                Vec::new()
            } else {
                crate::artifact::load_attachments_by_ids(conn, &att_ids)
            };
            let context_refs = crate::context::hydrate_context_refs_json(conn, ctx_json.as_deref());
            OperatorChatMessage {
                id: m.id,
                from: m.from_peer,
                to: m.to_peer,
                kind: m.kind,
                priority: m.priority,
                subject: m.subject,
                body: m.body,
                created_at: m.created_at,
                delivered_at: m.delivered_at,
                read_at: effective_read_at,
                item_id: m.item_id,
                ask_id: None,
                artifact_path: m.artifact_path,
                reply_to: m.reply_to,
                attachments,
                context_refs,
            }
        })
        .collect();

    let asks: Vec<OperatorAsk> = if peer == "all" {
        list_asks(conn, None, 40)?
    } else {
        let mut stmt = conn.prepare(
            "SELECT id, from_peer, item_id, gh_issue_number, priority, subject, body,
                    recommendation, options_json, artifact_path, status, answer,
                    answered_by, answered_at, created_at, updated_at
             FROM operator_asks WHERE from_peer = ?1
             ORDER BY id DESC LIMIT 40",
        )?;
        let rows = stmt
            .query_map(params![peer], row_to_ask)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };

    let unread: i64 = if peer == "all" {
        load_operator_chat_overview(ws, conn)?.unread_total
    } else {
        conn.query_row(
            "SELECT COUNT(*) FROM messages
             WHERE from_peer = ?1 AND to_peer = 'operator' AND id > ?2",
            params![peer, read_up_to],
            |r| r.get(0),
        )
        .unwrap_or(0)
    };

    let summary = crate::summarizer::get_summary(conn, "chat", peer)
        .ok()
        .flatten();

    Ok(OperatorChatHistoryResponse {
        peer: peer.to_string(),
        thread_id: format!("op-{peer}"),
        messages,
        asks,
        has_more,
        unread,
        read_up_to,
        summary,
    })
}

pub fn load_operator_chat_overview(
    ws: &Workspace,
    conn: &Connection,
) -> Result<OperatorChatOverview> {
    let read_state = load_operator_read_state(conn)?;
    let mut threads = std::collections::BTreeMap::new();
    let mut unread_total = 0i64;

    for peer_id in ws.config.peers.keys() {
        let wm = read_state
            .chat
            .get(peer_id)
            .map(|m| m.message_id)
            .unwrap_or(0);
        let unread: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messages
                 WHERE from_peer = ?1 AND to_peer = 'operator' AND id > ?2",
                params![peer_id, wm],
                |r| r.get(0),
            )
            .unwrap_or(0);
        unread_total += unread;

        let last: Option<(i64, String, String, String, String, Option<String>)> = conn
            .query_row(
                "SELECT id, from_peer, created_at, subject, body, context_refs_json
                 FROM messages
                 WHERE (from_peer = 'operator' AND to_peer = ?1)
                    OR (from_peer = ?1 AND to_peer = 'operator')
                 ORDER BY id DESC LIMIT 1",
                params![peer_id],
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

        let summary = if let Some((mid, from, created_at, subj, body, ctx_json)) = last {
            let awaiting_reply = from == "operator";
            let stored_ctx = crate::context::parse_context_refs_json(ctx_json.as_deref());
            OperatorChatThreadSummary {
                thread_id: format!("op-{peer_id}"),
                last_message_id: Some(mid),
                last_from: Some(from),
                last_at: Some(created_at),
                last_preview: Some(preview_text(&body, &subj, &stored_ctx, 120)),
                unread,
                awaiting_reply,
            }
        } else {
            OperatorChatThreadSummary {
                thread_id: format!("op-{peer_id}"),
                last_message_id: None,
                last_from: None,
                last_at: None,
                last_preview: None,
                unread,
                awaiting_reply: false,
            }
        };
        threads.insert(peer_id.clone(), summary);
    }

    Ok(OperatorChatOverview {
        unread_total,
        threads,
    })
}

#[derive(Debug, Clone)]
pub enum SendDedupeClaim {
    /// We won the atomic insert-first claim and must send + call `complete_send_dedupe` (or `abort_send_dedupe`).
    Acquired,
    /// Same `client_id` + same payload already completed — return cached response JSON.
    Cached(String),
    /// Same `client_id` reused with a DIFFERENT payload — return 409 Conflict (`I7`).
    Conflict,
}

/// Atomic insert-first `client_id` claim inside `BEGIN IMMEDIATE` (`I7`).
/// Prunes dedupe entries older than 7 days, detects payload mismatches (`Conflict`), and
/// serializes concurrent retries so only ONE send executes!
pub fn claim_send_dedupe(
    conn: &mut Connection,
    client_id: &str,
    request_hash: &str,
) -> Result<SendDedupeClaim> {
    let cid = client_id.trim();
    if cid.is_empty() {
        return Ok(SendDedupeClaim::Acquired);
    }

    // Prune entries older than 7 days
    let cutoff = (chrono::Utc::now() - chrono::Duration::days(7))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let _ = conn.execute(
        "DELETE FROM operator_send_dedupe WHERE created_at < ?1",
        params![cutoff],
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO operator_send_dedupe (client_id, request_hash, status, response_json, created_at)
             VALUES (?1, ?2, 'pending', '', ?3)",
            params![cid, request_hash, now_iso()],
        )?;
        if inserted == 1 {
            tx.commit()?;
            return Ok(SendDedupeClaim::Acquired);
        }
        let existing: Option<(String, String, String)> = tx
            .query_row(
                "SELECT request_hash, status, response_json FROM operator_send_dedupe WHERE client_id = ?1",
                params![cid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        tx.commit()?;

        match existing {
            Some((existing_hash, status, resp_json)) => {
                if !existing_hash.is_empty() && existing_hash != request_hash {
                    return Ok(SendDedupeClaim::Conflict);
                }
                if status == "done" {
                    return Ok(SendDedupeClaim::Cached(resp_json));
                }
                if std::time::Instant::now() >= deadline {
                    return Ok(SendDedupeClaim::Conflict);
                }
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            None => {
                // Winner aborted/deleted right between INSERT OR IGNORE and SELECT; retry claim
                if std::time::Instant::now() >= deadline {
                    return Ok(SendDedupeClaim::Conflict);
                }
            }
        }
    }
}

pub fn complete_send_dedupe(conn: &Connection, client_id: &str, response_json: &str) -> Result<()> {
    let cid = client_id.trim();
    if cid.is_empty() {
        return Ok(());
    }
    conn.execute(
        "UPDATE operator_send_dedupe SET status = 'done', response_json = ?2 WHERE client_id = ?1",
        params![cid, response_json],
    )?;
    Ok(())
}

pub fn abort_send_dedupe(conn: &Connection, client_id: &str) {
    let cid = client_id.trim();
    if cid.is_empty() {
        return;
    }
    let _ = conn.execute(
        "DELETE FROM operator_send_dedupe WHERE client_id = ?1 AND status = 'pending'",
        params![cid],
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ensure_gh_url_in_body_appends_once() {
        let got = ensure_gh_url_in_body("Ready to close?", Some("tpurtell/cuteafd"), Some(2943));
        assert_eq!(
            got,
            "Ready to close?\n\nGitHub: https://github.com/tpurtell/cuteafd/issues/2943"
        );

        let empty = ensure_gh_url_in_body("", Some("tpurtell/cuteafd"), Some(2943));
        assert_eq!(empty, "GitHub: https://github.com/tpurtell/cuteafd/issues/2943");

        let already_issue = ensure_gh_url_in_body(
            "See https://github.com/tpurtell/cuteafd/issues/2943 for logs.",
            Some("tpurtell/cuteafd"),
            Some(2943),
        );
        assert_eq!(
            already_issue,
            "See https://github.com/tpurtell/cuteafd/issues/2943 for logs."
        );

        let already_pr = ensure_gh_url_in_body(
            "Review https://github.com/tpurtell/cuteafd/pull/2943 before merge.",
            Some("tpurtell/cuteafd"),
            Some(2943),
        );
        assert_eq!(
            already_pr,
            "Review https://github.com/tpurtell/cuteafd/pull/2943 before merge."
        );

        let no_repo = ensure_gh_url_in_body("Hello", None, Some(2943));
        assert_eq!(no_repo, "Hello");
    }

    #[test]
    fn test_detect_gh_issue_from_text() {
        assert_eq!(
            detect_gh_issue_from_text("Close GH #2943?", Some("tpurtell/cuteafd")),
            Some(2943)
        );
        assert_eq!(
            detect_gh_issue_from_text("Check PR #2950 please", Some("tpurtell/cuteafd")),
            Some(2950)
        );
        assert_eq!(
            detect_gh_issue_from_text(
                "See https://github.com/tpurtell/cuteafd/pull/2955#discussion_r1",
                Some("tpurtell/cuteafd")
            ),
            Some(2955)
        );
        // Bare local ticket IDs like #1 must not be misinterpreted as GitHub issues
        assert_eq!(
            detect_gh_issue_from_text("Update item #1 and ask #5", Some("tpurtell/cuteafd")),
            None
        );
        // Different repo URL must not match configured repo
        assert_eq!(
            detect_gh_issue_from_text(
                "Upstream https://github.com/other/repo/issues/99",
                Some("tpurtell/cuteafd")
            ),
            None
        );
    }
}
