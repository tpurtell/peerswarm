use crate::config::Workspace;
use crate::db::log_event;
use crate::models::{now_iso, MergeEntry};
use crate::own_pr::LandingRecord;
use anyhow::{bail, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::atomic::{AtomicU64, Ordering};

static SAVEPOINT_SEQ: AtomicU64 = AtomicU64::new(1);

/// RAII write transaction guard that works cleanly both at top-level (`BEGIN IMMEDIATE`)
/// and nested inside an active transaction (`SAVEPOINT`).
pub(crate) struct WriteTx<'a> {
    conn: &'a Connection,
    savepoint: Option<String>,
    committed: bool,
}

impl<'a> WriteTx<'a> {
    pub(crate) fn begin(conn: &'a Connection) -> Result<Self> {
        if conn.is_autocommit() {
            conn.execute_batch("BEGIN IMMEDIATE")?;
            Ok(Self {
                conn,
                savepoint: None,
                committed: false,
            })
        } else {
            let seq = SAVEPOINT_SEQ.fetch_add(1, Ordering::Relaxed);
            let name = format!("peerswarm_write_tx_{seq}");
            conn.execute_batch(&format!("SAVEPOINT {name}"))?;
            Ok(Self {
                conn,
                savepoint: Some(name),
                committed: false,
            })
        }
    }

    pub(crate) fn commit(mut self) -> Result<()> {
        match &self.savepoint {
            None => self.conn.execute_batch("COMMIT")?,
            Some(name) => self.conn.execute_batch(&format!("RELEASE SAVEPOINT {name}"))?,
        }
        self.committed = true;
        Ok(())
    }
}

impl Drop for WriteTx<'_> {
    fn drop(&mut self) {
        if !self.committed {
            match &self.savepoint {
                None => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                }
                Some(name) => {
                    let _ = self.conn.execute_batch(&format!(
                        "ROLLBACK TO SAVEPOINT {name}; RELEASE SAVEPOINT {name}"
                    ));
                }
            }
        }
    }
}

pub const VALID_MERGE_STATUSES: &[&str] = &["pending", "testing", "approved", "merged", "rejected"];
pub const VALID_MERGE_REVIEW_TIERS: &[&str] = &["fast", "standard"];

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
    enqueue_merge_with_review(
        conn,
        item_id,
        branch,
        base_branch,
        head_sha,
        submitted_by,
        "standard",
        None,
        summary,
        gh_pr_number,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn enqueue_merge_with_review(
    conn: &Connection,
    item_id: Option<i64>,
    branch: &str,
    base_branch: &str,
    head_sha: Option<&str>,
    submitted_by: &str,
    review_tier: &str,
    reviewer_peer: Option<&str>,
    summary: &str,
    gh_pr_number: Option<i64>,
) -> Result<MergeEntry> {
    enqueue_merge_with_options(
        conn,
        item_id,
        branch,
        base_branch,
        head_sha,
        submitted_by,
        review_tier,
        reviewer_peer,
        false,
        summary,
        gh_pr_number,
    )
}

pub fn validate_enqueue_options(
    review_tier: &str,
    item_id: Option<i64>,
    closes_item: bool,
) -> Result<()> {
    if !VALID_MERGE_REVIEW_TIERS.contains(&review_tier) {
        bail!(
            "invalid review tier '{}' (expected one of: {})",
            review_tier,
            VALID_MERGE_REVIEW_TIERS.join(", ")
        );
    }
    if closes_item && item_id.is_none() {
        bail!("--closes-item requires --item <id>");
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn enqueue_merge_with_options(
    conn: &Connection,
    item_id: Option<i64>,
    branch: &str,
    base_branch: &str,
    head_sha: Option<&str>,
    submitted_by: &str,
    review_tier: &str,
    reviewer_peer: Option<&str>,
    closes_item: bool,
    summary: &str,
    gh_pr_number: Option<i64>,
) -> Result<MergeEntry> {
    enqueue_merge_with_options_inner(
        None,
        conn,
        item_id,
        branch,
        base_branch,
        head_sha,
        submitted_by,
        review_tier,
        reviewer_peer,
        closes_item,
        summary,
        gh_pr_number,
        reviewer_peer.is_none(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn enqueue_merge_with_workspace(
    ws: &Workspace,
    conn: &Connection,
    item_id: Option<i64>,
    branch: &str,
    base_branch: &str,
    head_sha: Option<&str>,
    submitted_by: &str,
    review_tier: &str,
    reviewer_peer: Option<&str>,
    closes_item: bool,
    summary: &str,
    gh_pr_number: Option<i64>,
) -> Result<MergeEntry> {
    enqueue_merge_with_options_inner(
        Some(ws),
        conn,
        item_id,
        branch,
        base_branch,
        head_sha,
        submitted_by,
        review_tier,
        reviewer_peer,
        closes_item,
        summary,
        gh_pr_number,
        reviewer_peer.is_none(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn enqueue_merge_with_options_inner(
    ws: Option<&Workspace>,
    conn: &Connection,
    item_id: Option<i64>,
    branch: &str,
    base_branch: &str,
    head_sha: Option<&str>,
    submitted_by: &str,
    review_tier: &str,
    reviewer_peer: Option<&str>,
    closes_item: bool,
    summary: &str,
    gh_pr_number: Option<i64>,
    auto_link_existing_reviews: bool,
) -> Result<MergeEntry> {
    validate_enqueue_options(review_tier, item_id, closes_item)?;
    let now = now_iso();
    let id = {
        let tx = WriteTx::begin(conn)?;
        conn.execute(
            "INSERT INTO merges (
                item_id, branch, base_branch, head_sha, submitted_by, status,
                review_tier, reviewer_peer, closes_item, summary, gh_pr_number, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, 'pending', ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
            params![
                item_id,
                branch,
                base_branch,
                head_sha,
                submitted_by,
                review_tier,
                reviewer_peer,
                if closes_item { 1 } else { 0 },
                summary,
                gh_pr_number,
                now
            ],
        )?;
        let id = conn.last_insert_rowid();
        if let Some(iid) = item_id {
            conn.execute(
                "UPDATE items
                 SET status = CASE WHEN status IN ('done', 'cancelled') THEN status ELSE 'review' END,
                     branch = ?1,
                     gh_pr_number = COALESCE(?2, gh_pr_number),
                     updated_at = ?3
                 WHERE id = ?4",
                params![branch, gh_pr_number, now, iid],
            )?;
        }
        tx.commit()?;
        id
    };
    let item_tag = item_id
        .map(|iid| format!(" item=#{iid}"))
        .unwrap_or_default();
    log_event(
        conn,
        "merge.enqueue",
        submitted_by,
        &format!(
            "Enqueued merge #{id} [{review_tier}{}] for branch '{branch}' -> '{base_branch}'{item_tag} closes_item={closes_item}",
            reviewer_peer
                .map(|r| format!(" rev={r}"))
                .unwrap_or_default()
        ),
        Some(&serde_json::json!({
            "merge_id": id,
            "item_id": item_id,
            "branch": branch,
            "base_branch": base_branch,
            "closes_item": closes_item,
        })),
    )?;
    if auto_link_existing_reviews && head_sha.is_some() {
        let _ = crate::review::auto_link_matching_reviews_for_merge(ws, conn, id, true)?;
    }
    get_merge(conn, id)
}

pub(crate) fn get_merge_optional(conn: &Connection, id: i64) -> Result<Option<MergeEntry>> {
    conn.query_row(
        "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                status, review_tier, reviewer_peer, closes_item, summary, note, gh_pr_number, created_at, updated_at
         FROM merges WHERE id = ?1",
        params![id],
        map_merge,
    )
    .optional()
    .map_err(Into::into)
}

pub fn get_merge(conn: &Connection, id: i64) -> Result<MergeEntry> {
    get_merge_optional(conn, id)?.ok_or_else(|| anyhow::anyhow!("merge entry #{id} not found"))
}

pub fn list_merges(conn: &Connection, status_filter: Option<&str>) -> Result<Vec<MergeEntry>> {
    let mut out = Vec::new();
    match status_filter {
        Some("all") => {
            let mut stmt = conn.prepare(
                "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                        status, review_tier, reviewer_peer, closes_item, summary, note, gh_pr_number, created_at, updated_at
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
                        status, review_tier, reviewer_peer, closes_item, summary, note, gh_pr_number, created_at, updated_at
                 FROM merges WHERE status = ?1 ORDER BY id ASC",
            )?;
            for r in stmt.query_map(params![s], map_merge)? {
                out.push(r?);
            }
        }
        None => {
            let mut stmt = conn.prepare(
                "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                        status, review_tier, reviewer_peer, closes_item, summary, note, gh_pr_number, created_at, updated_at
                 FROM merges WHERE status IN ('pending', 'testing', 'approved') ORDER BY id ASC",
            )?;
            for r in stmt.query_map([], map_merge)? {
                out.push(r?);
            }
        }
    }
    Ok(out)
}

/// One `/api/history` page of merges (#543): status in `statuses`, `(updated_at, id)` below `before`, newest first, at
/// most `limit`; filtered, ordered and limited by SQLite (see [`crate::db::history_page_sql`]).
pub fn list_merges_page(
    conn: &Connection,
    statuses: &[&str],
    before: Option<(&str, i64)>,
    limit: usize,
) -> Result<Vec<MergeEntry>> {
    let (tail, values) = crate::db::history_page_sql("merges", "", statuses, before, limit);
    let sql = format!(
        "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                status, review_tier, reviewer_peer, closes_item, summary, note, gh_pr_number, created_at, updated_at
         FROM merges {tail}"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(values), map_merge)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn list_merges_for_item(conn: &Connection, item_id: i64, limit: i64) -> Result<Vec<MergeEntry>> {
    let mut stmt = conn.prepare(
        "SELECT id, item_id, branch, base_branch, head_sha, submitted_by, claimed_by,
                status, review_tier, reviewer_peer, closes_item, summary, note, gh_pr_number, created_at, updated_at
         FROM merges WHERE item_id = ?1 ORDER BY id DESC LIMIT ?2",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map(params![item_id, limit], map_merge)? {
        out.push(r?);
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
    set_merge_status_with_record(conn, id, status, actor, note, head_sha, gh_pr_number, None)
}

/// Same as `set_merge_status`. A landing record is only added to the event saved after the update.
#[allow(clippy::too_many_arguments)]
pub fn set_merge_status_with_record(
    conn: &Connection,
    id: i64,
    status: &str,
    actor: &str,
    note: Option<&str>,
    head_sha: Option<&str>,
    gh_pr_number: Option<i64>,
    landing_record: Option<&LandingRecord>,
) -> Result<MergeEntry> {
    set_merge_status_inner(
        None,
        conn,
        id,
        status,
        actor,
        note,
        head_sha,
        gh_pr_number,
        landing_record,
        true,
    )
}

/// Workspace-aware variant of `set_merge_status_with_record` that performs at most one
/// workspace-aware auto-link pass (avoiding any prior context-free DB-only pass).
#[allow(clippy::too_many_arguments)]
pub fn set_merge_status_with_record_in_workspace(
    ws: &Workspace,
    conn: &Connection,
    id: i64,
    status: &str,
    actor: &str,
    note: Option<&str>,
    head_sha: Option<&str>,
    gh_pr_number: Option<i64>,
    landing_record: Option<&LandingRecord>,
) -> Result<MergeEntry> {
    set_merge_status_inner(
        Some(ws),
        conn,
        id,
        status,
        actor,
        note,
        head_sha,
        gh_pr_number,
        landing_record,
        true,
    )
}

/// Apply the merge status update (and linked review/item side-effects) inside an active caller
/// transaction so callers can combine link/metadata writes and status promotion atomically.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_merge_status_in_tx(
    conn: &Connection,
    id: i64,
    status: &str,
    note: Option<&str>,
    head_sha: Option<&str>,
    gh_pr_number: Option<i64>,
    now: &str,
) -> Result<MergeEntry> {
    if !VALID_MERGE_STATUSES.contains(&status) {
        bail!(
            "invalid merge status '{}' (expected one of: {})",
            status,
            VALID_MERGE_STATUSES.join(", ")
        );
    }
    let existing = get_merge(conn, id)?;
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
    // Once a merge lands or is rejected, any still-open pre-merge reviews attached to it
    // are obsolete — cancel them immediately so in-flight OCR workers terminate within 1s
    // instead of burning tokens on an already-landed branch.
    if matches!(status, "merged" | "rejected") {
        conn.execute(
            "UPDATE reviews SET
                status = 'cancelled',
                ocr_status = CASE
                    WHEN review_engine = 'ocr' AND ocr_status IN ('queued', 'running') THEN 'cancelled'
                    ELSE ocr_status
                END,
                ocr_worker_pid = NULL,
                ocr_finished_at = CASE
                    WHEN review_engine = 'ocr' AND ocr_finished_at IS NULL THEN ?1
                    ELSE ocr_finished_at
                END,
                updated_at = ?1
             WHERE merge_id = ?2 AND status IN ('pending', 'in_progress')",
            params![now, id],
        )?;
    }
    if let Some(iid) = existing.item_id {
        if status == "merged" {
            if existing.closes_item {
                conn.execute(
                    "UPDATE items
                     SET status = 'done',
                         gh_pr_number = COALESCE(?1, gh_pr_number),
                         updated_at = ?2
                     WHERE id = ?3",
                    params![gh_pr_number, now, iid],
                )?;
            } else {
                conn.execute(
                    "UPDATE items
                     SET status = CASE
                             WHEN status = 'review' AND NOT EXISTS (
                                 SELECT 1 FROM merges
                                 WHERE item_id = ?1 AND id != ?2
                                   AND status IN ('pending', 'testing', 'approved')
                             ) THEN 'in_progress'
                             ELSE status
                         END,
                         gh_pr_number = COALESCE(?3, gh_pr_number),
                         updated_at = ?4
                     WHERE id = ?1",
                    params![iid, id, gh_pr_number, now],
                )?;
            }
        } else if status == "rejected" {
            conn.execute(
                "UPDATE items
                 SET status = 'in_progress', updated_at = ?1
                 WHERE id = ?2
                   AND status = 'review'
                   AND NOT EXISTS (
                       SELECT 1 FROM merges
                       WHERE item_id = ?2 AND id != ?3
                         AND status IN ('pending', 'testing', 'approved')
                   )",
                params![now, iid, id],
            )?;
        }
    }
    Ok(existing)
}

pub(crate) fn log_merge_status_event(
    conn: &Connection,
    existing: &MergeEntry,
    status: &str,
    actor: &str,
    head_sha: Option<&str>,
    landing_record: Option<&LandingRecord>,
    now: &str,
) -> Result<()> {
    let mut details = serde_json::json!({
        "merge_id": existing.id,
        "item_id": existing.item_id,
        "branch": existing.branch,
        "status": status,
        "head_sha": head_sha,
        "closes_item": existing.closes_item,
    });
    if let Some(record) = landing_record.and_then(|r| serde_json::to_value(r).ok()) {
        details["landing_record"] = record;
        // Ties this event to its own status write: the row must still have exactly this time.
        details["row_updated_at"] = serde_json::json!(now);
    }
    log_event(
        conn,
        "merge.status",
        actor,
        &format!(
            "Set merge #{} ({}) -> {status}{} closes_item={}",
            existing.id,
            existing.branch,
            existing
                .item_id
                .map(|iid| format!(" item=#{iid}"))
                .unwrap_or_default(),
            existing.closes_item
        ),
        Some(&details),
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn set_merge_status_inner(
    ws: Option<&Workspace>,
    conn: &Connection,
    id: i64,
    status: &str,
    actor: &str,
    note: Option<&str>,
    head_sha: Option<&str>,
    gh_pr_number: Option<i64>,
    landing_record: Option<&LandingRecord>,
    auto_link_existing_reviews: bool,
) -> Result<MergeEntry> {
    if !VALID_MERGE_STATUSES.contains(&status) {
        bail!(
            "invalid merge status '{}' (expected one of: {})",
            status,
            VALID_MERGE_STATUSES.join(", ")
        );
    }
    let now = now_iso();
    // Review #240 I1 + I2: Wrap merge + linked-item mutations in one `BEGIN IMMEDIATE` transaction
    // with a correlated `NOT EXISTS` predicate (propagating SQL errors, zero stale count window)
    // and strictly guard rejection transitions to `status = 'review'` so `blocked`/`open`/`done`/`cancelled`
    // items are never overwritten.
    let existing = {
        let tx = WriteTx::begin(conn)?;
        let existing =
            apply_merge_status_in_tx(conn, id, status, note, head_sha, gh_pr_number, &now)?;
        tx.commit()?;
        existing
    };
    log_merge_status_event(conn, &existing, status, actor, head_sha, landing_record, &now)?;
    if auto_link_existing_reviews && head_sha.is_some() && matches!(status, "pending" | "testing") {
        let _ = crate::review::auto_link_matching_reviews_for_merge(ws, conn, id, false)?;
    }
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
        review_tier: r.get(8)?,
        reviewer_peer: r.get(9)?,
        closes_item: r.get::<_, i64>(10)? != 0,
        summary: r.get(11)?,
        note: r.get(12)?,
        gh_pr_number: r.get(13)?,
        created_at: r.get(14)?,
        updated_at: r.get(15)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{self, open_db};
    use crate::pm::{self, CreateItemInput, UpdateItemInput};
    use tempfile::tempdir;

    #[test]
    fn test_merge_closes_item_schema_v22_migration_and_status_transitions() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("peerswarm.db");

        // Create a pre-v22 DB (schema version 21) where `merges` has no `closes_item` column.
        {
            let raw = Connection::open(&db_path).unwrap();
            raw.execute_batch(
                "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO schema_meta(key, value) VALUES ('version', '21');
                 CREATE TABLE items (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     title TEXT NOT NULL,
                     body TEXT NOT NULL DEFAULT '',
                     kind TEXT NOT NULL DEFAULT 'task',
                     status TEXT NOT NULL DEFAULT 'open',
                     priority TEXT NOT NULL DEFAULT 'p2',
                     tier TEXT NOT NULL DEFAULT 'standard',
                     milestone_id INTEGER,
                     parent_id INTEGER,
                     owner_peer TEXT,
                     created_by TEXT NOT NULL DEFAULT 'operator',
                     branch TEXT,
                     worktree_path TEXT,
                     labels TEXT NOT NULL DEFAULT '',
                     gh_issue_number INTEGER,
                     gh_pr_number INTEGER,
                     created_at TEXT NOT NULL,
                     updated_at TEXT NOT NULL
                 );
                 CREATE TABLE merges (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
                     branch TEXT NOT NULL,
                     base_branch TEXT NOT NULL DEFAULT 'dev',
                     head_sha TEXT,
                     submitted_by TEXT NOT NULL,
                     claimed_by TEXT,
                     status TEXT NOT NULL DEFAULT 'pending',
                     review_tier TEXT NOT NULL DEFAULT 'standard',
                     reviewer_peer TEXT,
                     summary TEXT NOT NULL DEFAULT '',
                     note TEXT,
                     gh_pr_number INTEGER,
                     created_at TEXT NOT NULL,
                     updated_at TEXT NOT NULL
                 );
                 INSERT INTO items (id, title, status, created_by, created_at, updated_at)
                 VALUES (68, 'Integer MLA serving', 'in_progress', 'claude', '2026-11-30T10:00:00Z', '2026-11-30T10:00:00Z');
                 INSERT INTO merges (id, item_id, branch, base_branch, submitted_by, status, summary, created_at, updated_at)
                 VALUES (45, 68, 'work/claude/kv-names', 'dev', 'claude', 'approved', 'KV names partial PR', '2026-11-30T11:00:00Z', '2026-11-30T11:00:00Z');",
            )
            .unwrap();
        }

        // Open via open_db -> migrates 21 -> current additively, defaulting existing rows to closes_item = false.
        let conn = open_db(&db_path).unwrap();
        assert_eq!(db::get_meta(&conn, "version").as_deref(), Some(db::SCHEMA_VERSION));
        let legacy = get_merge(&conn, 45).unwrap();
        assert!(!legacy.closes_item);

        // Landing legacy partial merge #45 must NOT close item #68 (stays in_progress).
        let landed = set_merge_status(&conn, 45, "merged", "agy", Some("partial"), None, Some(101)).unwrap();
        assert_eq!(landed.status, "merged");
        assert!(!landed.closes_item);
        let it68 = pm::get_item(&conn, 68).unwrap();
        assert_eq!(it68.status, "in_progress");
        assert_eq!(it68.gh_pr_number, Some(101));

        // --closes-item without --item must fail closed.
        let err = enqueue_merge_with_options(
            &conn,
            None,
            "work/agy/orphan",
            "dev",
            None,
            "agy",
            "fast",
            None,
            true,
            "invalid",
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("--closes-item requires --item"));

        // Closing merge (closes_item = true) transitions item #68 -> review -> done.
        let closing = enqueue_merge_with_options(
            &conn,
            Some(68),
            "work/claude/mla-final",
            "dev",
            Some("deadbeef"),
            "claude",
            "standard",
            Some("codex"),
            true,
            "Final integer MLA landing",
            None,
        )
        .unwrap();
        assert!(closing.closes_item);
        assert_eq!(pm::get_item(&conn, 68).unwrap().status, "review");
        set_merge_status(&conn, closing.id, "merged", "agy", Some("landed"), None, Some(102)).unwrap();
        let it68_done = pm::get_item(&conn, 68).unwrap();
        assert_eq!(it68_done.status, "done");
        assert_eq!(it68_done.gh_pr_number, Some(102));

        // Rejecting a merge on an already-done or already-cancelled item must NOT reopen it.
        let late_on_done = enqueue_merge_with_options(
            &conn,
            Some(68),
            "work/claude/late-stale",
            "dev",
            None,
            "claude",
            "fast",
            None,
            false,
            "stale branch",
            None,
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, 68).unwrap().status, "done");
        set_merge_status(&conn, late_on_done.id, "rejected", "agy", Some("superseded"), None, None).unwrap();
        assert_eq!(pm::get_item(&conn, 68).unwrap().status, "done");

        let cancelled_it = pm::create_item(
            &conn,
            CreateItemInput {
                title: "Cancelled experiment",
                body: "",
                kind: "task",
                priority: "p3",
                tier: "fast",
                milestone: None,
                parent_id: None,
                owner_peer: Some("codex"),
                created_by: "codex",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        pm::update_item(
            &conn,
            cancelled_it.id,
            UpdateItemInput {
                status: Some("cancelled"),
                actor: "agy",
                ..Default::default()
            },
        )
        .unwrap();
        let on_cancelled = enqueue_merge_with_options(
            &conn,
            Some(cancelled_it.id),
            "work/codex/abandoned",
            "dev",
            None,
            "codex",
            "fast",
            None,
            false,
            "abandoned",
            None,
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, cancelled_it.id).unwrap().status, "cancelled");
        set_merge_status(&conn, on_cancelled.id, "rejected", "agy", Some("drop"), None, None).unwrap();
        assert_eq!(pm::get_item(&conn, cancelled_it.id).unwrap().status, "cancelled");

        // Rejecting a merge on a review item returns it to in_progress.
        let active_it = pm::create_item(
            &conn,
            CreateItemInput {
                title: "Needs rework",
                body: "",
                kind: "bug",
                priority: "p2",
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
        let active_mg = enqueue_merge_with_options(
            &conn,
            Some(active_it.id),
            "work/agy/fix",
            "dev",
            None,
            "agy",
            "standard",
            None,
            false,
            "attempt 1",
            None,
        )
        .unwrap();
        assert_eq!(pm::get_item(&conn, active_it.id).unwrap().status, "review");
        set_merge_status(&conn, active_mg.id, "rejected", "agy", Some("needs rework"), None, None).unwrap();
        assert_eq!(pm::get_item(&conn, active_it.id).unwrap().status, "in_progress");

        // Review #240 I2: Rejecting a merge MUST NOT overwrite `blocked` or `open` items!
        for preserved_status in ["blocked", "open"] {
            let it_keep = pm::create_item(
                &conn,
                CreateItemInput {
                    title: &format!("Keep {preserved_status} on reject"),
                    body: "",
                    kind: "bug",
                    priority: "p2",
                    tier: "standard",
                    milestone: None,
                    parent_id: None,
                    owner_peer: Some("claude"),
                    created_by: "claude",
                    branch: None,
                    labels: "",
                    gh_issue_number: None,
                    gh_pr_number: None,
                },
            )
            .unwrap();
            let mg_keep = enqueue_merge_with_options(
                &conn,
                Some(it_keep.id),
                &format!("work/claude/keep-{preserved_status}"),
                "dev",
                None,
                "claude",
                "standard",
                None,
                false,
                "partial",
                None,
            )
            .unwrap();
            assert_eq!(pm::get_item(&conn, it_keep.id).unwrap().status, "review");
            // Operator/peer moves item to `blocked` or `open` before merge is rejected.
            pm::update_item(
                &conn,
                it_keep.id,
                UpdateItemInput {
                    status: Some(preserved_status),
                    actor: "agy",
                    ..Default::default()
                },
            )
            .unwrap();
            set_merge_status(&conn, mg_keep.id, "rejected", "agy", Some("drop"), None, None).unwrap();
            assert_eq!(
                pm::get_item(&conn, it_keep.id).unwrap().status,
                preserved_status,
                "rejecting a merge must NOT overwrite `{preserved_status}` status"
            );
        }

        // Review #240 I1: Two-connection concurrent interleaving proves `ImmediateTx` + correlated
        // `NOT EXISTS` keeps the linked item in `review` whenever another merge is concurrently enqueued.
        let conc_it = pm::create_item(
            &conn,
            CreateItemInput {
                title: "Concurrent multi-merge item",
                body: "",
                kind: "feature",
                priority: "p1",
                tier: "standard",
                milestone: None,
                parent_id: None,
                owner_peer: Some("claude"),
                created_by: "claude",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        let m1 = enqueue_merge_with_options(
            &conn,
            Some(conc_it.id),
            "work/claude/conc-m1",
            "dev",
            None,
            "claude",
            "fast",
            None,
            false,
            "part 1",
            None,
        )
        .unwrap();
        let db_path_c = db_path.clone();
        let conc_item_id = conc_it.id;
        let m1_id = m1.id;

        // Connection 2 holds an IMMEDIATE write lock while inserting M2, while Connection 1 concurrently
        // tries to land M1 (`closes_item = false`). Under `ImmediateTx` + correlated `NOT EXISTS`,
        // Connection 1 serializes cleanly behind Connection 2, sees M2 active, and keeps item in `review`!
        let conn2 = open_db(&db_path).unwrap();
        let tx2 = WriteTx::begin(&conn2).unwrap();
        let t1 = std::thread::spawn(move || {
            let conn1 = open_db(&db_path_c).unwrap();
            set_merge_status(&conn1, m1_id, "merged", "agy", Some("landed m1"), None, None).unwrap();
        });
        std::thread::sleep(std::time::Duration::from_millis(80));
        conn2
            .execute(
                "INSERT INTO merges (
                    item_id, branch, base_branch, submitted_by, status,
                    review_tier, closes_item, summary, created_at, updated_at
                 ) VALUES (?1, 'work/claude/conc-m2', 'dev', 'claude', 'pending', 'fast', 0, 'part 2', ?2, ?2)",
                params![conc_item_id, now_iso()],
            )
            .unwrap();
        conn2
            .execute(
                "UPDATE items SET status = 'review', updated_at = ?1 WHERE id = ?2",
                params![now_iso(), conc_item_id],
            )
            .unwrap();
        tx2.commit().unwrap();
        t1.join().unwrap();
        assert_eq!(
            pm::get_item(&conn, conc_item_id).unwrap().status,
            "review",
            "I1: concurrent enqueue of M2 during M1 landing MUST keep item in `review` (never clobbered to `in_progress`)"
        );
    }

    #[test]
    fn landing_or_rejecting_merge_cancels_open_linked_reviews_but_preserves_closed_ones() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("peerswarm.db");
        let conn = open_db(&db_path).unwrap();
        let now = now_iso();

        let mg = enqueue_merge_with_options(
            &conn,
            None,
            "work/agy/v8-pin",
            "dev",
            Some("34795a8fce2dd4b7aff072a55de143042b890382"),
            "agy",
            "standard",
            Some("codex"),
            false,
            "pin bump",
            None,
        )
        .unwrap();

        // One running OCR review + one already-approved historical review on the same merge.
        conn.execute(
            "INSERT INTO reviews (
                kind, merge_id, author_peer, reviewer_peer, requested_tier, round, status,
                summary, review_engine, ocr_status, ocr_worker_pid, created_at, updated_at
             ) VALUES ('code', ?1, 'agy', 'codex', 'standard', 1, 'in_progress', 'running ocr', 'ocr', 'running', 99999, ?2, ?2)",
            params![mg.id, now],
        )
        .unwrap();
        let open_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO reviews (
                kind, merge_id, author_peer, reviewer_peer, requested_tier, round, status,
                summary, review_engine, ocr_status, created_at, updated_at
             ) VALUES ('code', ?1, 'agy', 'claude', 'standard', 1, 'approved', 'done', 'ocr', 'completed', ?2, ?2)",
            params![mg.id, now],
        )
        .unwrap();
        let closed_id = conn.last_insert_rowid();

        set_merge_status(&conn, mg.id, "merged", "agy", Some("landed"), None, None).unwrap();

        let (open_st, open_ocr, open_pid): (String, Option<String>, Option<i64>) = conn
            .query_row(
                "SELECT status, ocr_status, ocr_worker_pid FROM reviews WHERE id = ?1",
                params![open_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(open_st, "cancelled");
        assert_eq!(open_ocr.as_deref(), Some("cancelled"));
        assert_eq!(open_pid, None);

        let (closed_st, closed_ocr): (String, Option<String>) = conn
            .query_row(
                "SELECT status, ocr_status FROM reviews WHERE id = ?1",
                params![closed_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(closed_st, "approved");
        assert_eq!(closed_ocr.as_deref(), Some("completed"));
    }
}
