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
        let push_title = format!("PeerSwarm Decision Needed (#{id})");
        let mut push_body = format!("[{}] {}", ask.from_peer, ask.subject);
        if let Some(rec) = &ask.recommendation {
            push_body.push_str(&format!(" — Rec: {rec}"));
        }
        push::notify_async(
            ws,
            push_title,
            push_body,
            format!("/?inbox={id}"),
            format!("peerswarm-ask-{id}"),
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
