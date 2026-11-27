use crate::db::log_event;
use crate::models::{now_iso, MergeEntry};
use anyhow::{bail, Result};
use rusqlite::{params, Connection, OptionalExtension};

pub const VALID_MERGE_STATUSES: &[&str] = &["pending", "testing", "approved", "merged", "rejected"];

pub fn enqueue_merge(
    conn: &Connection,
    item_id: Option<i64>,
    branch: &str,
    base_branch: &str,
    head_sha: Option<&str>,
    submitted_by: &str,
    summary: &str,
    gh_pr_number: Option<i64>,
) -> Result<MergeEntry> {
    let now = now_iso();
    conn.execute(
        "INSERT INTO merges (
            item_id, branch, base_branch, head_sha, submitted_by, status,
            summary, gh_pr_number, created_at, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, 'pending', ?6, ?7, ?8, ?8)",
        params![item_id, branch, base_branch, head_sha, submitted_by, summary, gh_pr_number, now],
    )?;
    let id = conn.last_insert_rowid();
    if let Some(iid) = item_id {
        let _ = conn.execute(
            "UPDATE items SET status = 'review', branch = ?1, gh_pr_number = COALESCE(?2, gh_pr_number), updated_at = ?3 WHERE id = ?4",
            params![branch, gh_pr_number, now, iid],
        );
    }
    log_event(
        conn,
        "merge.enqueue",
        submitted_by,
        &format!("Enqueued merge #{id} for branch '{branch}' -> '{base_branch}'"),
        None,
    )?;
    get_merge(conn, id)
}

pub fn get_merge(conn: &Connection, id: i64) -> Result<MergeEntry> {
    conn.query_row(
        "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                status, summary, note, gh_pr_number, created_at, updated_at
         FROM merges WHERE id = ?1",
        params![id],
        map_merge,
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("merge entry #{id} not found"))
}

pub fn list_merges(conn: &Connection, status_filter: Option<&str>) -> Result<Vec<MergeEntry>> {
    let mut out = Vec::new();
    match status_filter {
        Some("all") => {
            let mut stmt = conn.prepare(
                "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                        status, summary, note, gh_pr_number, created_at, updated_at
                 FROM merges ORDER BY id DESC",
            )?;
            for r in stmt.query_map([], map_merge)? {
                out.push(r?);
            }
        }
        Some(s) => {
            if !VALID_MERGE_STATUSES.contains(&s) {
                bail!("invalid merge status '{}'", s);
            }
            let mut stmt = conn.prepare(
                "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                        status, summary, note, gh_pr_number, created_at, updated_at
                 FROM merges WHERE status = ?1 ORDER BY id ASC",
            )?;
            for r in stmt.query_map(params![s], map_merge)? {
                out.push(r?);
            }
        }
        None => {
            let mut stmt = conn.prepare(
                "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                        status, summary, note, gh_pr_number, created_at, updated_at
                 FROM merges WHERE status IN ('pending', 'testing', 'approved') ORDER BY id ASC",
            )?;
            for r in stmt.query_map([], map_merge)? {
                out.push(r?);
            }
        }
    }
    Ok(out)
}

pub fn claim_merge(conn: &Connection, id: i64, peer: &str) -> Result<MergeEntry> {
    let existing = get_merge(conn, id)?;
    if matches!(existing.status.as_str(), "merged" | "rejected") {
        bail!("merge #{id} is already {}", existing.status);
    }
    let now = now_iso();
    conn.execute(
        "UPDATE merges SET claimed_by = ?1, status = 'testing', updated_at = ?2 WHERE id = ?3",
        params![peer, now, id],
    )?;
    log_event(
        conn,
        "merge.claim",
        peer,
        &format!("Claimed merge #{id} ({})", existing.branch),
        None,
    )?;
    get_merge(conn, id)
}

pub fn set_merge_status(
    conn: &Connection,
    id: i64,
    status: &str,
    actor: &str,
    note: Option<&str>,
    head_sha: Option<&str>,
    gh_pr_number: Option<i64>,
) -> Result<MergeEntry> {
    if !VALID_MERGE_STATUSES.contains(&status) {
        bail!(
            "invalid merge status '{}' (expected one of: {})",
            status,
            VALID_MERGE_STATUSES.join(", ")
        );
    }
    let existing = get_merge(conn, id)?;
    let now = now_iso();
    conn.execute(
        "UPDATE merges SET
            status = ?1,
            note = COALESCE(?2, note),
            head_sha = COALESCE(?3, head_sha),
            gh_pr_number = COALESCE(?4, gh_pr_number),
            updated_at = ?5
         WHERE id = ?6",
        params![status, note, head_sha, gh_pr_number, now, id],
    )?;
    if let Some(iid) = existing.item_id {
        if status == "merged" {
            let _ = conn.execute(
                "UPDATE items SET status = 'done', gh_pr_number = COALESCE(?1, gh_pr_number), updated_at = ?2 WHERE id = ?3",
                params![gh_pr_number, now, iid],
            );
        } else if status == "rejected" {
            let _ = conn.execute(
                "UPDATE items SET status = 'in_progress', updated_at = ?1 WHERE id = ?2",
                params![now, iid],
            );
        }
    }
    log_event(
        conn,
        "merge.status",
        actor,
        &format!("Set merge #{id} ({}) -> {status}", existing.branch),
        None,
    )?;
    get_merge(conn, id)
}

fn map_merge(r: &rusqlite::Row<'_>) -> rusqlite::Result<MergeEntry> {
    Ok(MergeEntry {
        id: r.get(0)?,
        item_id: r.get(1)?,
        branch: r.get(2)?,
        base_branch: r.get(3)?,
        head_sha: r.get(4)?,
        submitted_by: r.get(5)?,
        claimed_by: r.get(6)?,
        status: r.get(7)?,
        summary: r.get(8)?,
        note: r.get(9)?,
        gh_pr_number: r.get(10)?,
        created_at: r.get(11)?,
        updated_at: r.get(12)?,
    })
}
