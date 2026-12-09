//! Home "Just finished": the last few things that changed in a way worth one line.
//!
//! A row is one thing (an item, a merge or a milestone) and shows its latest change:
//! - an item: created, became blocked, or was marked done or cancelled;
//! - a merge: landed or was rejected. Once it has, it stands in for its item's earlier row;
//! - a milestone: closed, which is a release.
//! Jobs have no rows here. `job_events` is the plain list for the line under the rows: the last job launches and
//! endings, with no sentence.
//!
//! Each row may carry one AI sentence (`line`), written once per change on demand through
//! `/api/summary?kind=completion&id=<key>` and stored in `llm_summaries` as `completion` / `<key>`.

use crate::summarizer::content_hash;
use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use std::collections::{BTreeMap, HashSet};

/// Rows on the home page, and the most ticker lines that can wait in the summarizer queue.
pub const LIMIT: usize = 8;
/// A stored line for a row that is no longer shown is deleted after this long.
const LINE_KEEP_DAYS: i64 = 7;
/// An item closed by hand within this long of its own merge landing is part of that merge.
const ITEM_MERGE_WINDOW_SECS: i64 = 600;
/// How far back item status changes are looked for, in events.
const ITEM_EVENT_WINDOW: i64 = 5000;
/// The format of a ticker line. v2: "Title: detail" (a short work title, then a fragment). v1 was one sentence.
const LINE_FORMAT: &str = "v2";
/// Events on the jobs line.
pub const JOB_EVENTS: usize = 30;

#[derive(Debug, Clone, Serialize)]
pub struct Completion {
    /// `item:N`, `merge:N` or `milestone:N`: one row per thing.
    pub key: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub id: i64,
    /// item: created | blocked | done | cancelled.
    /// merge: merged | rejected. milestone: closed.
    pub status: String,
    /// good | crit | neutral | info | hold. `info` is a new item, `hold` an item that became blocked.
    pub tone: &'static str,
    pub title: String,
    pub at: String,
    pub peer: Option<String>,
    pub item_id: Option<i64>,
    pub line: Option<String>,
    pub line_at: Option<String>,
    /// Facts for the prompt only.
    #[serde(skip)]
    pub detail: String,
}

impl Completion {
    /// One line per change: the hash moves when the thing changes again. It also carries the line's format, so lines
    /// written in an older format stop matching and are written again when the page next asks.
    pub fn source_hash(&self) -> String {
        content_hash(&format!("completion|{LINE_FORMAT}|{}|{}|{}", self.key, self.status, self.at))
    }
}

fn when(at: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(at.trim())
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

/// One change to an item, before the item's own text is attached.
struct Change {
    at: String,
    status: String,
    tone: &'static str,
    peer: Option<String>,
}

/// Keep the later change. At the same second the one offered later wins: a status change over created.
fn newer(slot: &mut BTreeMap<i64, Change>, item: i64, c: Change) {
    let keep = slot.get(&item).map(|old| when(&old.at) > when(&c.at)).unwrap_or(false);
    if !keep {
        slot.insert(item, c);
    }
}

/// The latest change of each item that has one in view: created, or a status change that still holds.
/// `only`: just that item.
fn item_changes(conn: &Connection, only: Option<i64>, limit: usize) -> Result<BTreeMap<i64, Change>> {
    let mut latest: BTreeMap<i64, Change> = BTreeMap::new();

    // created: `items.created_at` never changes, so it is the time of the event
    let mut stmt = conn.prepare(
        "SELECT id, created_by, created_at FROM items WHERE (?1 IS NULL OR id = ?1) ORDER BY created_at DESC, id DESC LIMIT ?2",
    )?;
    let made = stmt.query_map(params![only, limit as i64], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)))?;
    for (id, by, at) in made.flatten() {
        newer(&mut latest, id, Change { at, status: "created".into(), tone: "info", peer: Some(by).filter(|a| !a.is_empty()) });
    }

    // blocked, done, cancelled: an item's latest such event, and only while the item is still in that state.
    // `items.updated_at` is not used: a comment moves it.
    let mut stmt = conn.prepare(
        "SELECT CAST(json_extract(details_json, '$.item_id') AS INTEGER), json_extract(details_json, '$.status'), created_at, actor
         FROM events
         WHERE kind = 'item.update' AND json_extract(details_json, '$.status') IN ('blocked', 'done', 'cancelled')
           AND id > (SELECT COALESCE(MAX(id), 0) FROM events) - ?1
           AND (?2 IS NULL OR CAST(json_extract(details_json, '$.item_id') AS INTEGER) = ?2)
         ORDER BY id DESC",
    )?;
    let moved = stmt.query_map(params![ITEM_EVENT_WINDOW, only], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?))
    })?;
    let mut seen = HashSet::new();
    for (id, status, at, actor) in moved.flatten() {
        if !seen.insert(id) {
            continue;
        }
        let now: Option<String> = conn.query_row("SELECT status FROM items WHERE id = ?1", params![id], |r| r.get(0)).optional()?;
        if now.as_deref() != Some(status.as_str()) {
            continue; // unblocked or reopened since
        }
        if status != "blocked" {
            // closed by hand right after its own merge landed: that is the merge's news
            let by_merge: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM merges WHERE item_id = ?1 AND status = 'merged'
                     AND ABS(CAST(strftime('%s', updated_at) AS INTEGER) - CAST(strftime('%s', ?2) AS INTEGER)) <= ?3)",
                params![id, at, ITEM_MERGE_WINDOW_SECS],
                |r| r.get(0),
            )?;
            if by_merge {
                continue;
            }
        }
        let tone = match status.as_str() {
            "blocked" => "hold",
            "done" => "good",
            _ => "neutral",
        };
        newer(&mut latest, id, Change { at, status, tone, peer: Some(actor).filter(|a| !a.is_empty()) });
    }

    // a merge that landed or was rejected at or after the item's change stands in for the item
    let mut gone = Vec::new();
    for (id, c) in &latest {
        let merged_at: Option<String> = conn.query_row(
            "SELECT MAX(updated_at) FROM merges WHERE item_id = ?1 AND status IN ('merged', 'rejected')",
            params![id],
            |r| r.get(0),
        )?;
        if merged_at.map(|m| when(&m) >= when(&c.at)).unwrap_or(false) {
            gone.push(*id);
        }
    }
    for id in gone {
        latest.remove(&id);
    }
    Ok(latest)
}

/// `for_prompt`: also load what only the prompt needs. The list on the page never does.
fn item_row(conn: &Connection, id: i64, c: Change, for_prompt: bool) -> Result<Option<Completion>> {
    let Some(title) = conn.query_row("SELECT title FROM items WHERE id = ?1", params![id], |r| r.get::<_, String>(0)).optional()? else {
        return Ok(None);
    };
    let detail = if for_prompt {
        conn.query_row("SELECT kind, priority, body FROM items WHERE id = ?1", params![id], |r| {
            Ok(format!("Kind: {}\nPriority: {}\nDescription: {}", r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
        })?
    } else {
        String::new()
    };
    Ok(Some(Completion {
        key: format!("item:{id}"),
        kind: "item".into(),
        id,
        status: c.status,
        tone: c.tone,
        title,
        at: c.at,
        peer: c.peer,
        item_id: Some(id),
        line: None,
        line_at: None,
        detail,
    }))
}

fn merges(conn: &Connection, only: Option<i64>, limit: usize) -> Result<Vec<Completion>> {
    let mut stmt = conn.prepare(
        "SELECT m.id, m.item_id, m.branch, m.base_branch, m.submitted_by, m.status, m.summary, COALESCE(m.note, ''), m.updated_at,
                COALESCE((SELECT title FROM items WHERE id = m.item_id), '')
         FROM merges m WHERE m.status IN ('merged', 'rejected') AND (?1 IS NULL OR m.id = ?1)
         ORDER BY m.updated_at DESC, m.id DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![only, limit as i64], |r| {
        let (id, item_id, branch, base, by, status, summary, note, at, linked): (i64, Option<i64>, String, String, String, String, String, String, String, String) =
            (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?, r.get(8)?, r.get(9)?);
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
            line: None,
            line_at: None,
            detail,
        })
    })?;
    Ok(rows.flatten().collect())
}

/// A milestone that was closed: a release. `updated_at` is set when it closes.
fn milestones(conn: &Connection, only: Option<i64>, limit: usize, for_prompt: bool) -> Result<Vec<Completion>> {
    let mut stmt = conn.prepare(
        "SELECT id, title, description, updated_at FROM milestones WHERE status = 'closed' AND (?1 IS NULL OR id = ?1)
         ORDER BY updated_at DESC, id DESC LIMIT ?2",
    )?;
    let found: Vec<(i64, String, String, String)> =
        stmt.query_map(params![only, limit as i64], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?.flatten().collect();
    let mut out = Vec::new();
    for (id, title, description, at) in found {
        let detail = if for_prompt {
            let mut stmt = conn.prepare("SELECT title FROM items WHERE milestone_id = ?1 AND status = 'done' ORDER BY updated_at DESC LIMIT 12")?;
            let shipped: Vec<String> = stmt.query_map(params![id], |r| r.get(0))?.flatten().collect();
            let count: i64 = conn.query_row("SELECT COUNT(*) FROM items WHERE milestone_id = ?1 AND status = 'done'", params![id], |r| r.get(0))?;
            format!("Description: {description}\nItems done in it: {count}\nSome of them:\n- {}", shipped.join("\n- "))
        } else {
            String::new()
        };
        out.push(Completion {
            key: format!("milestone:{id}"),
            kind: "milestone".into(),
            id,
            status: "closed".into(),
            tone: "good",
            title,
            at,
            peer: None,
            item_id: None,
            line: None,
            line_at: None,
            detail,
        });
    }
    Ok(out)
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

/// The last `limit` rows, newest first.
pub fn recent(conn: &Connection, limit: usize) -> Result<Vec<Completion>> {
    let mut all = Vec::new();
    for (id, c) in item_changes(conn, None, limit * 2)? {
        all.extend(item_row(conn, id, c, false)?);
    }
    all.extend(merges(conn, None, limit)?);
    all.extend(milestones(conn, None, limit, false)?);
    all.sort_by(|a, b| when(&b.at).cmp(&when(&a.at)).then_with(|| b.key.cmp(&a.key)));
    all.truncate(limit);
    attach_lines(conn, &mut all);
    Ok(all)
}

/// One row by key, with what its prompt needs, or `None` when the key is malformed or unknown, or the thing has no row (an item whose merge
/// stands in for it, a merge still in the queue, an open milestone).
pub fn lookup(conn: &Connection, key: &str) -> Result<Option<Completion>> {
    let Some((kind, raw)) = key.split_once(':') else {
        return Ok(None);
    };
    let Some(id) = raw.parse::<i64>().ok().filter(|n| *n > 0 && n.to_string() == raw) else {
        return Ok(None);
    };
    let mut found: Vec<Completion> = match kind {
        "item" => match item_changes(conn, Some(id), 1)?.remove(&id) {
            Some(c) => item_row(conn, id, c, true)?.into_iter().collect(),
            None => Vec::new(),
        },
        "merge" => merges(conn, Some(id), 1)?,
        "milestone" => milestones(conn, Some(id), 1, true)?,
        _ => Vec::new(),
    };
    attach_lines(conn, &mut found);
    Ok(found.pop())
}

/// One event on the jobs line: a job was launched, or it ended.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct JobEvent {
    pub job: i64,
    pub name: String,
    pub item: Option<i64>,
    /// launched | passed | failed | cancelled
    pub kind: &'static str,
    pub at: String,
}

/// The last `limit` job launches and endings, newest first. Each half is read in its own time order, so a job that
/// ran for days still shows when it ends. At the same second a job's end comes before its own launch.
pub fn job_events(conn: &Connection, limit: usize) -> Result<Vec<JobEvent>> {
    let mut all = Vec::new();
    let mut stmt = conn.prepare("SELECT id, name, item_id, started_at FROM jobs WHERE started_at != '' ORDER BY started_at DESC, id DESC LIMIT ?1")?;
    for r in stmt.query_map(params![limit as i64], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<i64>>(2)?, r.get::<_, String>(3)?)))? {
        let (job, name, item, at) = r?;
        all.push(JobEvent { job, name, item, kind: "launched", at });
    }
    let mut stmt = conn.prepare(
        "SELECT id, name, item_id, status, finished_at FROM jobs
         WHERE status IN ('succeeded', 'failed', 'stopped') AND finished_at IS NOT NULL AND finished_at != ''
         ORDER BY finished_at DESC, id DESC LIMIT ?1",
    )?;
    let ended = stmt.query_map(params![limit as i64], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<i64>>(2)?, r.get::<_, String>(3)?, r.get::<_, String>(4)?))
    })?;
    for r in ended {
        let (job, name, item, status, at) = r?;
        let kind = match status.as_str() {
            "succeeded" => "passed",
            "failed" => "failed",
            _ => "cancelled",
        };
        all.push(JobEvent { job, name, item, kind, at });
    }
    let rank = |e: &JobEvent| u8::from(e.kind != "launched");
    all.sort_by(|a, b| when(&b.at).cmp(&when(&a.at)).then_with(|| b.job.cmp(&a.job)).then_with(|| rank(b).cmp(&rank(a))));
    all.truncate(limit);
    Ok(all)
}

/// Whether the item's own comments help the sentence: they do when it was blocked or closed.
pub fn wants_comments(c: &Completion) -> bool {
    c.kind == "item" && matches!(c.status.as_str(), "blocked" | "done" | "cancelled")
}

/// The prompt for one ticker line. `comments` arrive already redacted; the rest is redacted here.
pub fn prompt(
    c: &Completion,
    comments: &[String],
    scrub: &dyn Fn(&str) -> String,
    shorten: &dyn Fn(&str, usize) -> String,
) -> String {
    let what = match (c.kind.as_str(), c.status.as_str()) {
        ("item", "created") => "this new work item. It was just created and has no outcome yet: the detail says what it is for.".to_string(),
        ("item", "blocked") => "this work item, which just became blocked: the detail says what it is waiting on.".to_string(),
        ("milestone", _) => "this milestone, which was just closed. That is a release: the detail says what shipped.".to_string(),
        ("merge", "merged") => "this merge that just finished: the detail says what landed.\nHow it ended: merged".to_string(),
        (kind, status) => format!("this {kind} that just finished.\nHow it ended: {status}"),
    };
    let mut p = format!(
        "Write the ticker line, as a 2 to 5 word title, a colon, then a short fragment with no full stop, for {what}\nName: {}\n{}",
        scrub(&c.title),
        shorten(&c.detail, 700)
    );
    if !comments.is_empty() {
        p.push_str("\nLatest comments:\n");
        p.push_str(&comments.join("\n"));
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

/// Delete stored lines older than a week, except for rows still on the home page.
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
    /// An item created at `created` by codex.
    fn item(conn: &Connection, id: i64, title: &str, status: &str, created: &str) {
        conn.execute(
            "INSERT INTO items (id, title, body, kind, priority, status, created_by, created_at, updated_at)
             VALUES (?1, ?2, 'Why it exists', 'feature', 'p1', ?3, 'codex', ?4, ?4)",
            params![id, title, status, created],
        )
        .unwrap();
    }
    fn job(conn: &Connection, id: i64, item_id: Option<i64>, status: &str, finished: Option<&str>) {
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, peer_id, item_id, workdir, command, log_path, exit_file, status, exit_code, started_at, finished_at)
             VALUES (?1, ?2, ?3, 'claude', ?4, '/w', 'true', '', '', ?5, 1, '2026-12-02T01:00:00Z', ?6)",
            params![id, format!("job-{id}"), format!("unit-{id}"), item_id, status, finished],
        )
        .unwrap();
    }
    /// The item's status is set, with the event `item update --status` writes.
    fn moved(conn: &Connection, id: i64, status: &str, at: &str) {
        conn.execute("UPDATE items SET status = ?1 WHERE id = ?2", params![status, id]).unwrap();
        conn.execute(
            "INSERT INTO events (kind, actor, summary, details_json, created_at) VALUES ('item.update', 'agy', 'Updated item', ?1, ?2)",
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
    fn keys(rows: &[Completion]) -> Vec<&str> {
        rows.iter().map(|c| c.key.as_str()).collect()
    }
    fn row<'a>(rows: &'a [Completion], key: &str) -> &'a Completion {
        rows.iter().find(|c| c.key == key).unwrap_or_else(|| panic!("no row {key}: {:?}", keys(rows)))
    }
    const OLD: &str = "2026-11-20T00:00:00Z";

    #[test]
    fn one_row_per_thing_newest_first_across_items_merges_and_milestones() {
        let (_t, conn) = open();
        item(&conn, 1, "New idea", "open", "2026-12-02T02:50:00Z");
        item(&conn, 2, "Waiting on a checkpoint", "in_progress", OLD);
        moved(&conn, 2, "blocked", "2026-12-02T02:40:00Z");
        item(&conn, 4, "Triage tests", "in_progress", OLD);
        moved(&conn, 4, "done", "2026-12-02T02:20:00Z");
        item(&conn, 5, "Dropped idea", "open", OLD);
        moved(&conn, 5, "cancelled", "2026-12-02T02:10:00Z");
        merge(&conn, 7, None, "merged", "2026-12-02T02:45:00Z");
        merge(&conn, 8, None, "rejected", "2026-12-02T02:35:00Z");
        merge(&conn, 9, None, "pending", "2026-12-02T02:55:00Z");
        conn.execute("INSERT INTO milestones (id, title, status, created_at, updated_at) VALUES (1, 'v8', 'closed', ?1, '2026-12-02T02:25:00Z')", [OLD]).unwrap();
        conn.execute("INSERT INTO milestones (id, title, status, created_at, updated_at) VALUES (2, 'v9', 'open', ?1, '2026-12-02T02:59:00Z')", [OLD]).unwrap();
        conn.execute("UPDATE items SET milestone_id = 1 WHERE id = 4", []).unwrap();

        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&rows), ["item:1", "merge:7", "item:2", "merge:8", "milestone:1", "item:4", "item:5"]);
        let seen: Vec<(&str, &str)> = rows.iter().map(|c| (c.status.as_str(), c.tone)).collect();
        assert_eq!(seen, [("created", "info"), ("merged", "good"), ("blocked", "hold"), ("rejected", "crit"), ("closed", "good"), ("done", "good"), ("cancelled", "neutral")]);
        assert_eq!(row(&rows, "item:1").peer.as_deref(), Some("codex"), "who created it");
        assert_eq!(row(&rows, "merge:7").title, "Change 7");
        assert!(rows.iter().filter(|c| c.kind != "merge").all(|c| c.detail.is_empty()),
            "the list runs no extra query for what only a prompt needs (a merge's comes with its own row)");
        let m = lookup(&conn, "milestone:1").unwrap().unwrap();
        assert!(m.detail.contains("Items done in it: 1") && m.detail.contains("Triage tests"), "asked for by key, it does");
        assert!(lookup(&conn, "item:2").unwrap().unwrap().detail.contains("Description: Why it exists"));
        let json = serde_json::to_value(row(&rows, "item:2")).unwrap();
        assert_eq!((json["type"].as_str(), json["id"].as_i64(), json["status"].as_str()), (Some("item"), Some(2), Some("blocked")));
        assert!(json.get("detail").is_none(), "prompt-only fields stay on the server");
    }

    #[test]
    fn jobs_never_make_or_move_a_row() {
        let (_t, conn) = open();
        item(&conn, 190, "Dashboard home", "in_progress", "2026-12-02T01:00:00Z");
        let before = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&before), ["item:190"]);
        job(&conn, 1, Some(190), "failed", Some("2026-12-02T02:00:00Z"));
        job(&conn, 2, Some(190), "succeeded", Some("2026-12-02T02:30:00Z"));
        job(&conn, 3, Some(190), "running", None);
        job(&conn, 4, None, "failed", Some("2026-12-02T02:40:00Z"));
        let after = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&after), ["item:190"], "no job rows, with or without an item");
        assert_eq!((after[0].status.as_str(), after[0].at.as_str()), ("created", "2026-12-02T01:00:00Z"));
        assert_eq!(after[0].source_hash(), before[0].source_hash(), "a job ending asks for no new sentence");
        assert!(lookup(&conn, "job:2").unwrap().is_none() && lookup(&conn, "job:4").unwrap().is_none());
    }

    fn job_at(conn: &Connection, id: i64, item_id: Option<i64>, status: &str, started: &str, finished: Option<&str>) {
        conn.execute(
            "INSERT INTO jobs (id, name, unit_name, item_id, workdir, command, log_path, exit_file, status, started_at, finished_at)
             VALUES (?1, ?2, ?3, ?4, '/w', 'true', '', '', ?5, ?6, ?7)",
            params![id, format!("job-{id}"), format!("unit-{id}"), item_id, status, started, finished],
        )
        .unwrap();
    }

    #[test]
    fn job_events_are_launches_and_endings_newest_first_capped_and_never_miss_a_long_job() {
        let (_t, conn) = open();
        assert!(job_events(&conn, JOB_EVENTS).unwrap().is_empty());
        item(&conn, 190, "Dashboard home", "in_progress", OLD);
        job_at(&conn, 1, Some(190), "succeeded", "2026-12-02T01:00:00Z", Some("2026-12-02T01:30:00Z"));
        job_at(&conn, 2, Some(190), "failed", "2026-12-02T01:10:00Z", Some("2026-12-02T01:20:00Z"));
        job_at(&conn, 3, None, "stopped", "2026-12-02T01:40:00Z", Some("2026-12-02T01:50:00Z"));
        job_at(&conn, 4, Some(190), "running", "2026-12-02T01:45:00Z", None);
        job_at(&conn, 6, Some(190), "failed", "2026-12-02T02:00:00Z", Some("2026-12-02T02:00:00Z"));
        let seen: Vec<String> = job_events(&conn, JOB_EVENTS).unwrap().iter().map(|e| format!("{}:{}", e.job, e.kind)).collect();
        assert_eq!(seen, ["6:failed", "6:launched", "3:cancelled", "4:launched", "3:launched", "1:passed", "2:failed", "2:launched", "1:launched"]);
        let ev = job_events(&conn, JOB_EVENTS).unwrap();
        assert_eq!((ev[2].item, ev[2].name.as_str(), ev[2].at.as_str()), (None, "job-3", "2026-12-02T01:50:00Z"), "a job with no item");
        assert_eq!(ev[0].item, Some(190));
        let json = serde_json::to_value(&ev[0]).unwrap();
        assert_eq!(json, serde_json::json!({ "job": 6, "name": "job-6", "item": 190, "kind": "failed", "at": "2026-12-02T02:00:00Z" }));

        // 150 newer jobs, then job 1 from long ago... a job launched before all of them ends last
        job_at(&conn, 7, Some(190), "running", "2026-12-01T00:00:00Z", None);
        for i in 0..150 {
            let (h, m) = (3 + i / 60, i % 60);
            job_at(&conn, 100 + i, None, "succeeded", &format!("2026-12-02T{h:02}:{m:02}:00Z"), Some(&format!("2026-12-02T{h:02}:{m:02}:30Z")));
        }
        conn.execute("UPDATE jobs SET status = 'succeeded', finished_at = '2026-12-02T09:00:00Z' WHERE id = 7", []).unwrap();
        let ev = job_events(&conn, JOB_EVENTS).unwrap();
        assert_eq!(ev.len(), JOB_EVENTS, "strictly the last 30 events");
        assert_eq!((ev[0].job, ev[0].kind), (7, "passed"), "its end is the newest event, however old the job is");
        assert_eq!((ev[1].job, ev[1].kind, ev[2].job, ev[2].kind), (249, "passed", 249, "launched"));
        assert_eq!((ev[29].job, ev[29].kind), (235, "passed"));
        assert!(recent(&conn, LIMIT).unwrap().iter().all(|c| c.kind != "job"), "and none of it is a row above the line");
    }

    #[test]
    fn an_items_latest_change_replaces_its_earlier_row() {
        let (_t, conn) = open();
        item(&conn, 7, "One thing", "open", "2026-12-02T01:00:00Z");
        let step = |want: &str| {
            let rows = recent(&conn, LIMIT).unwrap();
            assert_eq!(keys(&rows), ["item:7"], "never two rows for one item");
            assert_eq!(rows[0].status, want);
            rows[0].source_hash()
        };
        let mut hashes = vec![step("created")];
        moved(&conn, 7, "blocked", "2026-12-02T02:00:00Z");
        hashes.push(step("blocked"));
        moved(&conn, 7, "in_progress", "2026-12-02T02:10:00Z");
        hashes.push(step("created"));
        assert_eq!(hashes[2], hashes[0], "unblocked: the blocked row goes, and nothing new is claimed");
        moved(&conn, 7, "done", "2026-12-02T02:30:00Z");
        hashes.push(step("done"));
        // a comment moves items.updated_at; it must not look like a change
        conn.execute("UPDATE items SET updated_at = '2026-12-02T09:00:00Z' WHERE id = 7", []).unwrap();
        assert_eq!(step("done"), hashes[3]);
        assert_eq!(recent(&conn, LIMIT).unwrap()[0].at, "2026-12-02T02:30:00Z");
        let distinct: HashSet<&String> = hashes.iter().collect();
        assert_eq!(distinct.len(), 3, "each change has its own sentence");

        // created and closed in the same second: the close is the news
        item(&conn, 8, "Opened and shut", "open", "2026-12-02T03:00:00Z");
        moved(&conn, 8, "cancelled", "2026-12-02T03:00:00Z");
        assert_eq!(row(&recent(&conn, LIMIT).unwrap(), "item:8").status, "cancelled");
    }

    #[test]
    fn a_merge_stands_in_for_its_item_until_the_item_changes_again() {
        let (_t, conn) = open();
        item(&conn, 20, "Feature", "review", "2026-12-02T01:00:00Z");
        assert_eq!(keys(&recent(&conn, LIMIT).unwrap()), ["item:20"]);
        merge(&conn, 5, Some(20), "merged", "2026-12-02T02:20:00Z");
        moved(&conn, 20, "done", "2026-12-02T02:24:00Z");             // closed by hand right after: part of the merge
        assert_eq!(keys(&recent(&conn, LIMIT).unwrap()), ["merge:5"], "the item's earlier row goes");
        assert!(lookup(&conn, "item:20").unwrap().is_none());
        assert!(lookup(&conn, "merge:5").unwrap().is_some());

        moved(&conn, 20, "blocked", "2026-12-02T03:00:00Z");          // reopened and stuck
        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&rows), ["item:20", "merge:5"], "it changed again, so it has a row again");
        assert_eq!(rows[0].status, "blocked");

        item(&conn, 21, "Bounced", "review", OLD);
        merge(&conn, 6, Some(21), "rejected", "2026-12-02T02:50:00Z");
        item(&conn, 22, "Closed long after its merge", "in_progress", OLD);
        merge(&conn, 7, Some(22), "merged", "2026-12-01T00:00:00Z");
        moved(&conn, 22, "done", "2026-12-02T02:40:00Z");
        assert_eq!(keys(&recent(&conn, LIMIT).unwrap()), ["item:20", "merge:6", "item:22", "merge:5", "merge:7"]);
    }

    #[test]
    fn the_list_is_strictly_the_last_eight_things() {
        let (_t, conn) = open();
        for i in 1..=12 {
            item(&conn, i, &format!("Item {i}"), "open", &format!("2026-12-02T03:{i:02}:00Z"));
        }
        merge(&conn, 1, None, "merged", "2026-12-02T03:09:30Z");
        merge(&conn, 2, None, "merged", "2026-12-02T03:00:30Z");
        let rows = recent(&conn, LIMIT).unwrap();
        assert_eq!(keys(&rows), ["item:12", "item:11", "item:10", "merge:1", "item:9", "item:8", "item:7", "item:6"]);
    }

    #[test]
    fn lookup_refuses_unknown_unfinished_and_malformed_keys() {
        let (_t, conn) = open();
        merge(&conn, 2, None, "testing", "2026-12-02T02:00:00Z");
        conn.execute("INSERT INTO milestones (id, title, status, created_at, updated_at) VALUES (2, 'v9', 'open', ?1, ?1)", [OLD]).unwrap();
        for key in ["merge:2", "milestone:2", "milestone:9", "item:5", "job:1", "new:1", "review:1", "item", "item:", "item:01", "item:-1", "item:1 OR 1=1", ""] {
            assert!(lookup(&conn, key).unwrap().is_none(), "{key:?}");
        }
    }

    #[test]
    fn a_stored_line_is_shown_only_for_the_change_it_was_written_for() {
        let (_t, conn) = open();
        item(&conn, 40, "Port the kernel", "in_progress", OLD);
        moved(&conn, 40, "done", "2026-12-02T02:00:00Z");
        let c = lookup(&conn, "item:40").unwrap().unwrap();
        assert!(c.line.is_none());
        crate::summarizer::upsert_summary(&conn, "completion", "item:40", &c.source_hash(), "Kernel port", "Kernel port landed and unblocks the bench.", "m").unwrap();
        let c = lookup(&conn, "item:40").unwrap().unwrap();
        assert_eq!(c.line.as_deref(), Some("Kernel port landed and unblocks the bench."));
        assert!(c.line_at.is_some());
        assert_eq!(recent(&conn, LIMIT).unwrap()[0].line, c.line);

        // a line written before the "Title: detail" format has the old hash: it is not shown, so it gets written again
        let old_format = content_hash(&format!("completion|{}|{}|{}", c.key, c.status, c.at));
        assert_ne!(old_format, c.source_hash());
        assert_eq!(c.source_hash(), content_hash(&format!("completion|v2|{}|{}|{}", c.key, c.status, c.at)));
        crate::summarizer::upsert_summary(&conn, "completion", "item:40", &old_format, "Kernel port", "An old one-sentence line.", "m").unwrap();
        assert!(lookup(&conn, "item:40").unwrap().unwrap().line.is_none(), "an old-format line stops matching");
        assert!(recent(&conn, LIMIT).unwrap()[0].line.is_none());
        crate::summarizer::upsert_summary(&conn, "completion", "item:40", &c.source_hash(), "Kernel port", "Kernel port: landed and unblocks the bench", "m").unwrap();
        assert_eq!(lookup(&conn, "item:40").unwrap().unwrap().line.as_deref(), Some("Kernel port: landed and unblocks the bench"));
        // other kinds of summary are not touched by the format change
        crate::summarizer::upsert_summary(&conn, "item", "40", "h", "t", "an ordinary item summary", "m").unwrap();
        assert_eq!(crate::summarizer::get_summary(&conn, "item", "40").unwrap().unwrap().source_hash, "h");

        moved(&conn, 40, "blocked", "2026-12-02T05:00:00Z");
        let again = lookup(&conn, "item:40").unwrap().unwrap();
        assert_ne!(again.source_hash(), c.source_hash());
        assert!(again.line.is_none(), "the old sentence is not shown for a new change");
    }

    #[test]
    fn requests_are_capped_and_old_lines_pruned_unless_still_shown() {
        let (_t, conn) = open();
        for i in 1..=11 {
            conn.execute(
                "INSERT INTO summary_requests (entity_type, entity_id, priority, requested_at) VALUES ('completion', ?1, 0, ?2)",
                params![format!("item:{i}"), format!("2026-12-02T03:{i:02}:00Z")],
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
        assert_eq!(left, ["item:4", "item:5", "item:6", "item:7", "item:8", "item:9", "item:10", "item:11"]);
        let other: i64 = conn.query_row("SELECT COUNT(*) FROM summary_requests WHERE entity_type = 'artifact'", [], |r| r.get(0)).unwrap();
        assert_eq!(other, 1, "other kinds of request are untouched");

        item(&conn, 1, "Shown", "open", OLD);
        for key in ["item:1", "item:77"] {
            crate::summarizer::upsert_summary(&conn, "completion", key, "h", "t", "line", "m").unwrap();
        }
        crate::summarizer::upsert_summary(&conn, "item", "77", "h", "t", "an ordinary item summary", "m").unwrap();
        conn.execute("UPDATE llm_summaries SET updated_at = '2026-11-01T00:00:00Z'", []).unwrap();
        assert_eq!(prune_lines(&conn).unwrap(), 1);
        let kept: Vec<String> = conn
            .prepare("SELECT entity_type || '/' || entity_id FROM llm_summaries ORDER BY 1")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .flatten()
            .collect();
        assert_eq!(kept, ["completion/item:1", "item/77"]);
    }

    #[test]
    fn each_kind_of_change_has_its_own_prompt_and_names_are_redacted() {
        let (_t, conn) = open();
        let scrub = |s: &str| s.replace("sk-live-abc", "[redacted]");
        let shorten = |s: &str, n: usize| scrub(s).chars().take(n).collect::<String>();
        let ask = |key: &str| prompt(&lookup(&conn, key).unwrap().unwrap(), &["agy: waiting on K2".to_string()], &scrub, &shorten);

        item(&conn, 50, "Rotate sk-live-abc", "open", "2026-12-02T01:00:00Z");
        assert!(!wants_comments(&lookup(&conn, "item:50").unwrap().unwrap()));
        let p = ask("item:50");
        assert!(p.contains("new work item") && p.contains("the detail says what it is for") && p.contains("Name: Rotate [redacted]") && p.contains("Description: Why it exists"), "{p}");
        assert!(p.starts_with("Write the ticker line, as a 2 to 5 word title, a colon, then a short fragment with no full stop, for this new work item."), "{p}");
        assert!(!p.contains("How it ended") && !p.contains("sk-live-abc"), "{p}");

        moved(&conn, 50, "blocked", "2026-12-02T02:00:00Z");
        assert!(wants_comments(&lookup(&conn, "item:50").unwrap().unwrap()));
        let p = ask("item:50");
        assert!(p.contains("just became blocked: the detail says what it is waiting on") && p.contains("agy: waiting on K2"), "{p}");

        moved(&conn, 50, "done", "2026-12-02T04:00:00Z");
        assert!(ask("item:50").contains("this item that just finished.\nHow it ended: done"));
        merge(&conn, 3, None, "rejected", "2026-12-02T04:00:00Z");
        assert!(ask("merge:3").contains("this merge that just finished.\nHow it ended: rejected"));
        merge(&conn, 4, None, "merged", "2026-12-02T04:00:00Z");
        let p = ask("merge:4");
        assert!(p.contains("this merge that just finished: the detail says what landed.\nHow it ended: merged") && p.contains("a 2 to 5 word title, a colon"), "{p}");
        conn.execute("INSERT INTO milestones (id, title, description, status, created_at, updated_at) VALUES (1, 'v8', 'KV formats', 'closed', ?1, ?1)", [OLD]).unwrap();
        let p = ask("milestone:1");
        assert!(p.contains("That is a release: the detail says what shipped") && p.contains("Name: v8") && p.contains("Description: KV formats"), "{p}");
    }
}
