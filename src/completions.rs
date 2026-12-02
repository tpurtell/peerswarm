//! Home "Just finished": the last few jobs, merges and items that reached an end state, and items just created.
//!
//! One row per finished thing, newest first. Each row may carry one AI sentence (`line`), written once on demand
//! through `/api/summary?kind=completion&id=<key>` and stored in `llm_summaries` as `completion` / `<key>`.

use crate::jobs;
use crate::models::JobRecord;
use crate::summarizer::content_hash;
use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::collections::HashSet;

/// Rows on the home page, and the most ticker lines that can wait in the summarizer queue.
pub const LIMIT: usize = 8;
/// A stored line for a completion that is no longer shown is deleted after this long.
const LINE_KEEP_DAYS: i64 = 7;
/// An item closed by hand within this long of its own merge landing is shown as the merge only.
const ITEM_MERGE_WINDOW_SECS: i64 = 600;
/// How far back item closes are looked for, in events.
const ITEM_EVENT_WINDOW: i64 = 5000;

#[derive(Debug, Clone, Serialize)]
pub struct Completion {
    /// `job:N`, `merge:N`, `item:N` (an item that was closed) or `new:N` (an item that was created).
    pub key: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub id: i64,
    /// succeeded | failed | stopped | merged | rejected | done | cancelled | created
    pub status: String,
    /// good | warn | crit | neutral | info. `warn` is a job that passed as a retry of a failed one; `info` is a new item.
    pub tone: &'static str,
    pub title: String,
    pub at: String,
    pub peer: Option<String>,
    pub item_id: Option<i64>,
    /// For a job that retried another: the job it retried.
    pub retry_of: Option<i64>,
    pub line: Option<String>,
    pub line_at: Option<String>,
    #[serde(skip)]
    pub log_path: Option<String>,
    /// Facts for the prompt only.
    #[serde(skip)]
    pub detail: String,
}

impl Completion {
    /// A completion is terminal, so this only changes if the thing finishes again (an item reopened and closed).
    pub fn source_hash(&self) -> String {
        content_hash(&format!("completion|{}|{}|{}", self.key, self.status, self.at))
    }
}

fn when(at: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(at.trim())
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

fn item_title(conn: &Connection, item_id: Option<i64>) -> String {
    item_id
        .and_then(|id| {
            conn.query_row("SELECT title FROM items WHERE id = ?1", params![id], |r| r.get::<_, String>(0))
                .optional()
                .ok()
                .flatten()
        })
        .unwrap_or_default()
}

/// A finished job as a row, or `None` when it has not finished or a later retry stands in for it.
fn from_job(conn: &Connection, j: &JobRecord) -> Option<Completion> {
    let at = j.finished_at.clone().filter(|s| !s.is_empty())?;
    if j.effective_state == "retried" {
        return None;
    }
    let tone = match j.status.as_str() {
        "succeeded" if j.retried_from_job_id.is_some() => "warn",
        "succeeded" => "good",
        "failed" => "crit",
        "stopped" => "neutral",
        _ => return None,
    };
    let linked = item_title(conn, j.item_id);
    let mut detail = format!("Exit code: {:?}", j.exit_code);
    if let Some(prev) = j.retried_from_job_id {
        detail.push_str(&format!("\nThis job is a retry of job #{prev}, which did not pass."));
    }
    if !linked.is_empty() {
        detail.push_str(&format!("\nWork item it belongs to: {linked}"));
    }
    Some(Completion {
        key: format!("job:{}", j.id),
        kind: "job".into(),
        id: j.id,
        status: j.status.clone(),
        tone,
        title: j.name.clone(),
        at,
        peer: j.peer_id.clone(),
        item_id: j.item_id,
        retry_of: j.retried_from_job_id,
        line: None,
        line_at: None,
        log_path: Some(j.log_path.clone()),
        detail,
    })
}

const MERGE_COLS: &str = "id, item_id, branch, base_branch, submitted_by, status, summary, COALESCE(note, ''), updated_at";

fn map_merge(conn: &Connection, r: &rusqlite::Row<'_>) -> rusqlite::Result<Completion> {
    let (id, item_id, branch, base, by, status, summary, note, at): (i64, Option<i64>, String, String, String, String, String, String, String) =
        (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?, r.get(8)?);
    let linked = item_title(conn, item_id);
    let mut detail = format!("Branch: {branch} into {base}\nSummary: {summary}");
    if !note.is_empty() {
        detail.push_str(&format!("\nNote: {note}"));
    }
    if !linked.is_empty() {
        detail.push_str(&format!("\nWork item it belongs to: {linked}"));
    }
    Ok(Completion {
        key: format!("merge:{id}"),
        kind: "merge".into(),
        id,
        tone: if status == "merged" { "good" } else { "crit" },
        status,
        title: if summary.trim().is_empty() { branch } else { summary },
        at,
        peer: Some(by),
        item_id,
        retry_of: None,
        line: None,
        line_at: None,
        log_path: None,
        detail,
    })
}

fn merges(conn: &Connection, only: Option<i64>, limit: usize) -> Result<Vec<Completion>> {
    let sql = format!(
        "SELECT {MERGE_COLS} FROM merges WHERE status IN ('merged', 'rejected') AND (?1 IS NULL OR id = ?1)
         ORDER BY updated_at DESC, id DESC LIMIT ?2"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params![only, limit as i64], |r| map_merge(conn, r))?;
    Ok(rows.flatten().collect())
}

/// Items closed by hand (`item update --status done|cancelled`). An item closed by its own merge logs no such event
/// and is shown as that merge; one closed by hand right after its merge landed is left to the merge row too.
fn items(conn: &Connection, only: Option<i64>, limit: usize) -> Result<Vec<Completion>> {
    let mut stmt = conn.prepare(
        "SELECT CAST(json_extract(details_json, '$.item_id') AS INTEGER), json_extract(details_json, '$.status'), created_at, actor
         FROM events
         WHERE kind = 'item.update' AND json_extract(details_json, '$.status') IN ('done', 'cancelled')
           AND id > (SELECT COALESCE(MAX(id), 0) FROM events) - ?1
           AND (?2 IS NULL OR CAST(json_extract(details_json, '$.item_id') AS INTEGER) = ?2)
         ORDER BY id DESC",
    )?;
    let rows = stmt.query_map(params![ITEM_EVENT_WINDOW, only], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?))
    })?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (id, status, at, actor) in rows.flatten() {
        if out.len() >= limit {
            break;
        }
        if !seen.insert(id) {
            continue; // only an item's latest close counts
        }
        let Some((title, now_status, kind, body)) = conn
            .query_row("SELECT title, status, kind, body FROM items WHERE id = ?1", params![id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?))
            })
            .optional()?
        else {
            continue;
        };
        if now_status != status {
            continue; // reopened since
        }
        let by_merge: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM merges WHERE item_id = ?1 AND status = 'merged'
                 AND ABS(CAST(strftime('%s', updated_at) AS INTEGER) - CAST(strftime('%s', ?2) AS INTEGER)) <= ?3)",
            params![id, at, ITEM_MERGE_WINDOW_SECS],
            |r| r.get(0),
        )?;
        if by_merge {
            continue;
        }
        out.push(Completion {
            key: format!("item:{id}"),
            kind: "item".into(),
            id,
            tone: if status == "done" { "good" } else { "neutral" },
            status,
            title,
            at,
            peer: Some(actor).filter(|a| !a.is_empty()),
            item_id: Some(id),
            retry_of: None,
            line: None,
            line_at: None,
            log_path: None,
            detail: format!("Kind: {kind}\nDescription: {body}"),
        });
    }
    Ok(out)
}

/// Items just created: a status update, not an outcome. `items.created_at` never changes, so it is the event time.
fn created(conn: &Connection, only: Option<i64>, limit: usize) -> Result<Vec<Completion>> {
    let mut stmt = conn.prepare(
        "SELECT id, title, kind, priority, body, created_by, created_at FROM items WHERE (?1 IS NULL OR id = ?1)
         ORDER BY created_at DESC, id DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![only, limit as i64], |r| {
        let (id, title, kind, priority, body, by, at): (i64, String, String, String, String, String, String) =
            (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?);
        Ok(Completion {
            key: format!("new:{id}"),
            kind: "item".into(),
            id,
            status: "created".into(),
            tone: "info",
            title,
            at,
            peer: Some(by).filter(|a| !a.is_empty()),
            item_id: Some(id),
            retry_of: None,
            line: None,
            line_at: None,
            log_path: None,
            detail: format!("Kind: {kind}\nPriority: {priority}\nDescription: {body}"),
        })
    })?;
    Ok(rows.flatten().collect())
}

fn attach_lines(conn: &Connection, rows: &mut [Completion]) {
    for c in rows {
        let stored: Option<(String, String, String)> = conn
            .query_row(
                "SELECT source_hash, summary, updated_at FROM llm_summaries WHERE entity_type = 'completion' AND entity_id = ?1",
                params![c.key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .ok()
            .flatten();
        if let Some((hash, line, at)) = stored {
            if hash == c.source_hash() && !line.trim().is_empty() {
                c.line = Some(line);
                c.line_at = Some(at);
            }
        }
    }
}

/// The last `limit` completions, newest first, from jobs that already carry their retry-chain fields.
pub fn recent_from(conn: &Connection, limit: usize, enriched_jobs: &[JobRecord]) -> Result<Vec<Completion>> {
    let mut all: Vec<Completion> = enriched_jobs.iter().filter_map(|j| from_job(conn, j)).collect();
    all.extend(merges(conn, None, limit)?);
    all.extend(items(conn, None, limit)?);
    all.extend(created(conn, None, limit)?);
    all.sort_by(|a, b| when(&b.at).cmp(&when(&a.at)).then_with(|| b.key.cmp(&a.key)));
    all.truncate(limit);
    attach_lines(conn, &mut all);
    Ok(all)
}

/// The last `limit` completions, newest first.
pub fn recent(conn: &Connection, limit: usize) -> Result<Vec<Completion>> {
    let mut finished = jobs::list_recent_finished_jobs(conn, (limit * 4) as i64)?;
    jobs::enrich_jobs_from_db(conn, &mut finished);
    recent_from(conn, limit, &finished)
}

/// One completion by key, or `None` when the key is malformed, unknown, not finished, or stood in for by a retry.
pub fn lookup(conn: &Connection, key: &str) -> Result<Option<Completion>> {
    let Some((kind, raw)) = key.split_once(':') else {
        return Ok(None);
    };
    let Some(id) = raw.parse::<i64>().ok().filter(|n| *n > 0 && n.to_string() == raw) else {
        return Ok(None);
    };
    let mut found: Vec<Completion> = match kind {
        "job" => match jobs::get_job(conn, id) {
            Ok(mut j) => {
                jobs::enrich_single_job(conn, &mut j);
                from_job(conn, &j).into_iter().collect()
            }
            Err(_) => Vec::new(),
        },
        "merge" => merges(conn, Some(id), 1)?,
        "item" => items(conn, Some(id), 1)?,
        "new" => created(conn, Some(id), 1)?,
        _ => Vec::new(),
    };
    attach_lines(conn, &mut found);
    Ok(found.pop())
}

/// The prompt for one ticker line. `log_tail` and `comments` arrive already redacted; the rest is redacted here.
pub fn prompt(
    c: &Completion,
    log_tail: Option<&str>,
    comments: &[String],
    scrub: &dyn Fn(&str) -> String,
    shorten: &dyn Fn(&str, usize) -> String,
) -> String {
    let mut p = if c.status == "created" {
        format!(
            "Write the ticker line for this new work item. It was just created and has no outcome yet: say what it is for.\nName: {}\n{}",
            scrub(&c.title),
            shorten(&c.detail, 700),
        )
    } else {
        format!(
            "Write the ticker line for this {} that just finished.\nName: {}\nHow it ended: {}{}\n{}",
            c.kind,
            scrub(&c.title),
            c.status,
            if c.tone == "warn" { " (passed as a retry)" } else { "" },
            shorten(&c.detail, 700),
        )
    };
    if !comments.is_empty() {
        p.push_str("\nLatest comments:\n");
        p.push_str(&comments.join("\n"));
    }
    if let Some(tail) = log_tail.filter(|t| !t.trim().is_empty()) {
        p.push_str("\nEnd of its log:\n");
        p.push_str(tail);
    }
    p
}

/// Keep only the newest `LIMIT` ticker-line requests: the list has that many rows, and older asks are off screen.
pub fn cap_requests(conn: &Connection) -> Result<()> {
    conn.execute(
        "DELETE FROM summary_requests WHERE entity_type = 'completion' AND entity_id NOT IN (
             SELECT entity_id FROM summary_requests WHERE entity_type = 'completion'
             ORDER BY requested_at DESC, entity_id LIMIT ?1)",
        params![LIMIT as i64],
    )?;
    Ok(())
}

/// Delete stored lines older than a week, except for completions still on the home page.
pub fn prune_lines(conn: &Connection) -> Result<usize> {
    let cutoff = (Utc::now() - Duration::days(LINE_KEEP_DAYS)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let mut stmt =
        conn.prepare("SELECT entity_id FROM llm_summaries WHERE entity_type = 'completion' AND updated_at < ?1")?;
    let old: Vec<String> = stmt.query_map(params![cutoff], |r| r.get(0))?.flatten().collect();
    if old.is_empty() {
        return Ok(0);
    }
    let shown: HashSet<String> = recent(conn, LIMIT)?.into_iter().map(|c| c.key).collect();
    let mut gone = 0;
    for key in old.iter().filter(|k| !shown.contains(*k)) {
        gone += conn.execute(
            "DELETE FROM llm_summaries WHERE entity_type = 'completion' AND entity_id = ?1",
            params![key],
        )?;
    }
    Ok(gone)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    fn open() -> (tempfile::TempDir, Connection) {
        let tmp = tempfile::tempdir().unwrap();
        let conn = db::open_db(&tmp.path().join("t.db")).unwrap();
        (tmp, conn)
    }
    fn job(conn: &Connection, id: i64, name: &str, status: &str, finished: Option<&str>, retries: Option<i64>, workdir: &str) {
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, peer_id, workdir, command, log_path, exit_file, status, exit_code, started_at, finished_at, retried_from_job_id)
             VALUES (?1, ?2, ?3, 'codex', ?4, 'true', '', '', ?5, ?6, '2026-12-02T01:00:00Z', ?7, ?8)",
            params![id, name, format!("unit-{id}"), workdir, status, if status == "succeeded" { 0 } else { 1 }, finished, retries],
        )
        .unwrap();
    }
    fn item(conn: &Connection, id: i64, title: &str, status: &str) {
        conn.execute(
            "INSERT INTO items (id, title, status, created_at, updated_at) VALUES (?1, ?2, ?3, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')",
            params![id, title, status],
        )
        .unwrap();
    }
    fn closed(conn: &Connection, id: i64, status: &str, at: &str) {
        conn.execute(
            "INSERT INTO events (kind, actor, summary, details_json, created_at) VALUES ('item.update', 'claude', 'Updated item', ?1, ?2)",
            params![serde_json::json!({ "item_id": id, "status": status, "owner_peer": null }).to_string(), at],
        )
        .unwrap();
    }
    fn merge(conn: &Connection, id: i64, item_id: Option<i64>, status: &str, at: &str) {
        conn.execute(
            "INSERT INTO merges (id, item_id, branch, submitted_by, status, summary, created_at, updated_at)
             VALUES (?1, ?2, ?3, 'agy', ?4, ?5, '2026-12-02T00:00:00Z', ?6)",
            params![id, item_id, format!("work/agy/b{id}"), status, format!("Change {id}"), at],
        )
        .unwrap();
    }
    /// Every row except new-item rows, which each test's seed items would add at the end.
    fn keys(rows: &[Completion]) -> Vec<&str> {
        rows.iter().filter(|c| c.status != "created").map(|c| c.key.as_str()).collect()
    }
    fn item_at(conn: &Connection, id: i64, title: &str, created: &str) {
        conn.execute(
            "INSERT INTO items (id, title, body, kind, priority, created_by, created_at, updated_at) VALUES (?1, ?2, 'Why it exists', 'feature', 'p1', 'codex', ?3, ?3)",
            params![id, title, created],
        )
        .unwrap();
    }

    #[test]
    fn a_new_item_is_one_of_the_rows_with_its_own_tone_and_a_prompt_without_an_outcome() {
        let (_t, conn) = open();
        job(&conn, 1, "gate", "succeeded", Some("2026-12-02T02:00:00Z"), None, "/w/a");
        item_at(&conn, 70, "Ticker shows new items", "2026-12-02T02:30:00Z");
        merge(&conn, 3, None, "merged", "2026-12-02T02:10:00Z");
        item_at(&conn, 71, "Older idea", "2026-12-02T01:00:00Z");
        closed(&conn, 71, "done", "2026-12-02T02:20:00Z");
        // edits and comments move updated_at; a new-item row keeps the time the item was created
        conn.execute("UPDATE items SET status = 'done', updated_at = '2026-12-02T09:00:00Z' WHERE id = 71", []).unwrap();

        let rows = recent(&conn, LIMIT).unwrap();
        let all: Vec<&str> = rows.iter().map(|c| c.key.as_str()).collect();
        assert_eq!(all, ["new:70", "item:71", "merge:3", "job:1", "new:71"], "one recency order across every kind of row");
        let new = &rows[0];
        assert_eq!((new.kind.as_str(), new.status.as_str(), new.tone, new.id), ("item", "created", "info", 70));
        assert_eq!(new.peer.as_deref(), Some("codex"));
        assert_eq!(rows[4].at, "2026-12-02T01:00:00Z");
        assert_ne!(lookup(&conn, "new:71").unwrap().unwrap().source_hash(), lookup(&conn, "item:71").unwrap().unwrap().source_hash(),
            "created and closed are two rows with two sentences");
        assert!(lookup(&conn, "new:99").unwrap().is_none());

        let same = |s: &str| s.to_string();
        let cut = |s: &str, n: usize| s.chars().take(n).collect::<String>();
        let p = prompt(new, None, &[], &same, &cut);
        assert!(p.contains("new work item") && p.contains("say what it is for") && p.contains("Name: Ticker shows new items") && p.contains("Description: Why it exists"), "{p}");
        assert!(!p.contains("How it ended") && !p.contains("just finished"), "a new item has no outcome: {p}");

        // the eight-row cut is shared: nine newer jobs push every new-item row out
        for i in 10..19 {
            job(&conn, i, &format!("j{i}"), "succeeded", Some(&format!("2026-12-02T03:{i:02}:00Z")), None, &format!("/w/{i}"));
        }
        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(rows.len(), LIMIT);
        assert!(rows.iter().all(|c| c.kind == "job"));
    }

    #[test]
    fn completions_are_newest_first_across_jobs_merges_and_items() {
        let (_t, conn) = open();
        job(&conn, 1, "gate", "succeeded", Some("2026-12-02T02:00:00Z"), None, "/w/a");
        job(&conn, 2, "bench", "failed", Some("2026-12-02T02:30:00Z"), None, "/w/b");
        job(&conn, 3, "hold", "stopped", Some("2026-12-02T02:10:00Z"), None, "/w/c");
        job(&conn, 4, "still-going", "running", None, None, "/w/d");
        merge(&conn, 7, None, "merged", "2026-12-02T02:20:00Z");
        merge(&conn, 8, None, "rejected", "2026-12-02T02:40:00Z");
        merge(&conn, 9, None, "pending", "2026-12-02T02:50:00Z");
        item(&conn, 20, "Triage tests", "done");
        closed(&conn, 20, "done", "2026-12-02T02:25:00Z");
        item(&conn, 21, "Dropped idea", "cancelled");
        closed(&conn, 21, "cancelled", "2026-12-02T02:05:00Z");

        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&rows), ["merge:8", "job:2", "item:20", "merge:7", "job:3", "item:21", "job:1"]);
        let tone = |k: &str| rows.iter().find(|c| c.key == k).unwrap().tone;
        assert_eq!(tone("job:1"), "good");
        assert_eq!(tone("job:2"), "crit");
        assert_eq!(tone("job:3"), "neutral");
        assert_eq!(tone("merge:7"), "good");
        assert_eq!(tone("merge:8"), "crit");
        assert_eq!(tone("item:20"), "good");
        assert_eq!(tone("item:21"), "neutral");
        assert_eq!(rows.iter().find(|c| c.key == "merge:7").unwrap().title, "Change 7");
        let json = serde_json::to_value(&rows[0]).unwrap();
        assert_eq!(json["type"], "merge");
        assert!(json.get("detail").is_none() && json.get("log_path").is_none(), "prompt-only fields stay on the server");
    }

    #[test]
    fn the_list_is_strictly_the_last_eight() {
        let (_t, conn) = open();
        for i in 1..=12 {
            job(&conn, i, &format!("j{i}"), "succeeded", Some(&format!("2026-12-02T03:{i:02}:00Z")), None, &format!("/w/{i}"));
        }
        merge(&conn, 1, None, "merged", "2026-12-02T03:00:30Z");
        item_at(&conn, 1, "Older than all of them", "2026-12-01T00:00:00Z");
        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(rows.len(), LIMIT);
        assert_eq!(keys(&rows), ["job:12", "job:11", "job:10", "job:9", "job:8", "job:7", "job:6", "job:5"]);
    }

    #[test]
    fn a_retried_failure_shows_once_as_the_retry() {
        let (_t, conn) = open();
        job(&conn, 10, "fidelity", "failed", Some("2026-12-02T02:00:00Z"), None, "/w/a");
        job(&conn, 11, "fidelity", "succeeded", Some("2026-12-02T02:30:00Z"), Some(10), "/w/a");
        job(&conn, 12, "other", "failed", Some("2026-12-02T02:10:00Z"), None, "/w/b");
        job(&conn, 13, "other", "failed", Some("2026-12-02T02:40:00Z"), Some(12), "/w/b");
        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&rows), ["job:13", "job:11"]);
        assert_eq!(rows[1].tone, "warn", "passed on retry");
        assert_eq!(rows[1].retry_of, Some(10));
        assert_eq!(rows[0].tone, "crit", "a chain that still fails shows its latest failure");
        assert!(lookup(&conn, "job:10").unwrap().is_none(), "the retried failure is not a row of its own");
        assert_eq!(lookup(&conn, "job:11").unwrap().unwrap().tone, "warn");
    }

    #[test]
    fn items_count_only_while_closed_and_not_twice_with_their_merge() {
        let (_t, conn) = open();
        item(&conn, 30, "Reopened", "in_progress");
        closed(&conn, 30, "done", "2026-12-02T02:00:00Z");
        item(&conn, 31, "Closed twice", "done");
        closed(&conn, 31, "done", "2026-12-02T01:00:00Z");
        closed(&conn, 31, "done", "2026-12-02T02:10:00Z");
        item(&conn, 32, "Closed with its merge", "done");
        merge(&conn, 5, Some(32), "merged", "2026-12-02T02:20:00Z");
        closed(&conn, 32, "done", "2026-12-02T02:24:00Z");
        item(&conn, 33, "Closed long after a merge", "done");
        merge(&conn, 6, Some(33), "merged", "2026-12-02T00:00:00Z");
        closed(&conn, 33, "done", "2026-12-02T02:30:00Z");
        // a comment bumps items.updated_at; it must not make an old item look just finished
        conn.execute("UPDATE items SET updated_at = '2026-12-02T09:00:00Z' WHERE id = 31", []).unwrap();

        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&rows), ["item:33", "merge:5", "item:31", "merge:6"]);
        assert_eq!(rows[2].at, "2026-12-02T02:10:00Z", "an item's latest close, not its last edit");
        assert!(lookup(&conn, "item:30").unwrap().is_none());
        assert!(lookup(&conn, "item:32").unwrap().is_none());
    }

    #[test]
    fn lookup_refuses_unknown_unfinished_and_malformed_keys() {
        let (_t, conn) = open();
        job(&conn, 1, "going", "running", None, None, "/w/a");
        merge(&conn, 2, None, "testing", "2026-12-02T02:00:00Z");
        for key in ["job:1", "merge:2", "job:99", "item:5", "new:5", "review:1", "job", "job:", "new:", "job:01", "job:-1", "job:1 OR 1=1", ""] {
            assert!(lookup(&conn, key).unwrap().is_none(), "{key:?}");
        }
    }

    #[test]
    fn a_stored_line_is_shown_only_for_the_ending_it_was_written_for() {
        let (_t, conn) = open();
        item(&conn, 40, "Port the kernel", "done");
        closed(&conn, 40, "done", "2026-12-02T02:00:00Z");
        let c = lookup(&conn, "item:40").unwrap().unwrap();
        assert!(c.line.is_none());
        crate::summarizer::upsert_summary(&conn, "completion", "item:40", &c.source_hash(), "Kernel port", "Kernel port landed and unblocks the bench.", "m").unwrap();
        let c = lookup(&conn, "item:40").unwrap().unwrap();
        assert_eq!(c.line.as_deref(), Some("Kernel port landed and unblocks the bench."));
        assert!(c.line_at.is_some());
        assert_eq!(recent(&conn, LIMIT).unwrap()[0].line, c.line);

        // reopened and closed again: a different ending, so the old sentence is not reused
        closed(&conn, 40, "done", "2026-12-02T05:00:00Z");
        let again = lookup(&conn, "item:40").unwrap().unwrap();
        assert_ne!(again.source_hash(), c.source_hash());
        assert!(again.line.is_none());
    }

    #[test]
    fn requests_are_capped_and_old_lines_pruned_unless_still_shown() {
        let (_t, conn) = open();
        for i in 1..=11 {
            conn.execute(
                "INSERT INTO summary_requests (entity_type, entity_id, priority, requested_at) VALUES ('completion', ?1, 0, ?2)",
                params![format!("job:{i}"), format!("2026-12-02T03:{i:02}:00Z")],
            )
            .unwrap();
        }
        conn.execute("INSERT INTO summary_requests (entity_type, entity_id, priority, requested_at) VALUES ('artifact', 'data/a.md', 0, '2020-01-01T00:00:00Z')", []).unwrap();
        cap_requests(&conn).unwrap();
        let left: Vec<String> = conn
            .prepare("SELECT entity_id FROM summary_requests WHERE entity_type = 'completion' ORDER BY requested_at")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .flatten()
            .collect();
        assert_eq!(left, ["job:4", "job:5", "job:6", "job:7", "job:8", "job:9", "job:10", "job:11"]);
        let other: i64 = conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_type = 'artifact'", [], |r| r.get(0)).unwrap();
        assert_eq!(other, 1, "other kinds of request are untouched");

        job(&conn, 1, "shown", "succeeded", Some("2026-11-01T00:00:00Z"), None, "/w/a");
        for key in ["job:1", "job:77"] {
            crate::summarizer::upsert_summary(&conn, "completion", key, "h", "t", "line", "m").unwrap();
        }
        crate::summarizer::upsert_summary(&conn, "job", "77", "h", "t", "an ordinary job summary", "m").unwrap();
        conn.execute("UPDATE llm_summaries SET updated_at = '2026-11-01T00:00:00Z'", []).unwrap();
        assert_eq!(prune_lines(&conn).unwrap(), 1);
        let kept: Vec<String> = conn
            .prepare("SELECT entity_type || '/' || entity_id FROM llm_summaries ORDER BY 1")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .flatten()
            .collect();
        assert_eq!(kept, ["completion/job:1", "job/77"]);
    }

    #[test]
    fn the_prompt_redacts_names_and_carries_the_ending() {
        let (_t, conn) = open();
        item(&conn, 50, "Rotate sk-live-abc", "done");
        job(&conn, 60, "gate sk-live-abc", "failed", Some("2026-12-02T02:00:00Z"), None, "/w/a");
        conn.execute("UPDATE jobs SET item_id = 50 WHERE id = 60", []).unwrap();
        let c = lookup(&conn, "job:60").unwrap().unwrap();
        let scrub = |s: &str| s.replace("sk-live-abc", "[redacted]");
        let shorten = |s: &str, n: usize| scrub(s).chars().take(n).collect::<String>();
        let p = prompt(&c, Some("error: test failed"), &[], &scrub, &shorten);
        assert!(!p.contains("sk-live-abc"), "{p}");
        assert!(p.contains("How it ended: failed") && p.contains("Exit code: Some(1)") && p.contains("error: test failed"), "{p}");
        assert!(p.contains("Work item it belongs to: Rotate [redacted]"), "{p}");
    }
}
