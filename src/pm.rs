use crate::db::log_event;
use crate::models::{now_iso, ItemComment, Milestone, WorkItem};
use anyhow::{bail, Result};
use rusqlite::{params, Connection, OptionalExtension};

pub const VALID_KINDS: &[&str] = &["feature", "task", "bug", "perf", "infra", "duel", "research"];
pub const VALID_STATUSES: &[&str] = &["open", "in_progress", "review", "blocked", "done", "cancelled"];
pub const VALID_PRIORITIES: &[&str] = &["p0", "p1", "p2", "p3"];
pub const VALID_TIERS: &[&str] = &["fast", "standard", "premium"];

pub fn create_milestone(
    conn: &Connection,
    title: &str,
    description: &str,
    activate: bool,
    due_on: Option<&str>,
    gh_number: Option<i64>,
) -> Result<Milestone> {
    let now = now_iso();
    if activate {
        conn.execute("UPDATE milestones SET is_active = 0", [])?;
    }
    conn.execute(
        "INSERT INTO milestones (title, description, status, is_active, due_on, gh_number, created_at, updated_at)
         VALUES (?1, ?2, 'open', ?3, ?4, ?5, ?6, ?6)",
        params![title, description, if activate { 1 } else { 0 }, due_on, gh_number, now],
    )?;
    let id = conn.last_insert_rowid();
    log_event(
        conn,
        "milestone.create",
        "operator",
        &format!("Created milestone #{id} '{title}'"),
        None,
    )?;
    get_milestone(conn, &id.to_string())
}

pub fn list_milestones(conn: &Connection, include_closed: bool) -> Result<Vec<Milestone>> {
    let sql = if include_closed {
        "SELECT id, title, description, status, is_active, due_on, gh_number, created_at, updated_at
         FROM milestones ORDER BY is_active DESC, id ASC"
    } else {
        "SELECT id, title, description, status, is_active, due_on, gh_number, created_at, updated_at
         FROM milestones WHERE status = 'open' ORDER BY is_active DESC, id ASC"
    };
    let mut stmt = conn.prepare(sql)?;
    let mut out = Vec::new();
    for r in stmt.query_map([], map_milestone)? {
        out.push(r?);
    }
    Ok(out)
}

pub fn active_milestone(conn: &Connection) -> Result<Option<Milestone>> {
    let mut stmt = conn.prepare(
        "SELECT id, title, description, status, is_active, due_on, gh_number, created_at, updated_at
         FROM milestones WHERE is_active = 1 LIMIT 1",
    )?;
    Ok(stmt.query_row([], map_milestone).optional()?)
}

pub fn get_milestone(conn: &Connection, id_or_title: &str) -> Result<Milestone> {
    let by_id = id_or_title.parse::<i64>().ok();
    let row = if let Some(id) = by_id {
        conn.query_row(
            "SELECT id, title, description, status, is_active, due_on, gh_number, created_at, updated_at
             FROM milestones WHERE id = ?1",
            params![id],
            map_milestone,
        )
        .optional()?
    } else {
        None
    };
    if let Some(m) = row {
        return Ok(m);
    }
    conn.query_row(
        "SELECT id, title, description, status, is_active, due_on, gh_number, created_at, updated_at
         FROM milestones WHERE title = ?1",
        params![id_or_title],
        map_milestone,
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("milestone '{}' not found", id_or_title))
}

pub fn activate_milestone(conn: &Connection, id_or_title: &str) -> Result<Milestone> {
    let m = get_milestone(conn, id_or_title)?;
    conn.execute("UPDATE milestones SET is_active = 0", [])?;
    conn.execute(
        "UPDATE milestones SET is_active = 1, status = 'open', updated_at = ?1 WHERE id = ?2",
        params![now_iso(), m.id],
    )?;
    log_event(
        conn,
        "milestone.activate",
        "operator",
        &format!("Activated milestone #{} '{}'", m.id, m.title),
        None,
    )?;
    get_milestone(conn, &m.id.to_string())
}

pub fn close_milestone(conn: &Connection, id_or_title: &str) -> Result<Milestone> {
    let m = get_milestone(conn, id_or_title)?;
    conn.execute(
        "UPDATE milestones SET status = 'closed', is_active = 0, updated_at = ?1 WHERE id = ?2",
        params![now_iso(), m.id],
    )?;
    log_event(
        conn,
        "milestone.close",
        "operator",
        &format!("Closed milestone #{} '{}'", m.id, m.title),
        None,
    )?;
    get_milestone(conn, &m.id.to_string())
}

#[derive(Debug, Clone)]
pub struct CreateItemInput<'a> {
    pub title: &'a str,
    pub body: &'a str,
    pub kind: &'a str,
    pub priority: &'a str,
    pub tier: &'a str,
    pub milestone: Option<&'a str>,
    pub parent_id: Option<i64>,
    pub owner_peer: Option<&'a str>,
    pub created_by: &'a str,
    pub branch: Option<&'a str>,
    pub labels: &'a str,
    pub gh_issue_number: Option<i64>,
    pub gh_pr_number: Option<i64>,
}

pub fn create_item(conn: &Connection, input: CreateItemInput<'_>) -> Result<WorkItem> {
    validate_enum("kind", input.kind, VALID_KINDS)?;
    validate_enum("priority", input.priority, VALID_PRIORITIES)?;
    validate_enum("tier", input.tier, VALID_TIERS)?;

    let milestone_id = match input.milestone {
        Some(m) => Some(get_milestone(conn, m)?.id),
        None => active_milestone(conn)?.map(|m| m.id),
    };
    let now = now_iso();
    conn.execute(
        "INSERT INTO items (
            title, body, kind, status, priority, tier, milestone_id, parent_id,
            owner_peer, created_by, branch, labels, gh_issue_number, gh_pr_number,
            created_at, updated_at
        ) VALUES (?1, ?2, ?3, 'open', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?14)",
        params![
            input.title,
            input.body,
            input.kind,
            input.priority,
            input.tier,
            milestone_id,
            input.parent_id,
            input.owner_peer,
            input.created_by,
            input.branch,
            input.labels,
            input.gh_issue_number,
            input.gh_pr_number,
            now
        ],
    )?;
    let id = conn.last_insert_rowid();
    log_event(
        conn,
        "item.create",
        input.created_by,
        &format!("Created item #{id} [{}|{}|{}] {}", input.kind, input.priority, input.tier, input.title),
        None,
    )?;
    get_item(conn, id)
}

pub fn get_item(conn: &Connection, id: i64) -> Result<WorkItem> {
    conn.query_row(
        "SELECT i.id, i.title, i.body, i.kind, i.status, i.priority, i.tier,
                i.milestone_id, m.title, i.parent_id, i.owner_peer, i.created_by,
                i.branch, i.worktree_path, i.labels, i.gh_issue_number, i.gh_pr_number,
                i.created_at, i.updated_at
         FROM items i
         LEFT JOIN milestones m ON m.id = i.milestone_id
         WHERE i.id = ?1",
        params![id],
        map_item,
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("work item #{id} not found"))
}

#[derive(Debug, Default)]
pub struct ItemFilter<'a> {
    pub milestone: Option<&'a str>,
    pub owner: Option<&'a str>,
    pub status: Option<&'a str>,
    pub kind: Option<&'a str>,
    pub tier: Option<&'a str>,
    pub include_closed: bool,
}

pub fn list_items(conn: &Connection, filter: &ItemFilter<'_>) -> Result<Vec<WorkItem>> {
    let mut clauses: Vec<String> = Vec::new();
    let mut values: Vec<rusqlite::types::Value> = Vec::new();

    if let Some(m) = filter.milestone {
        let mid = get_milestone(conn, m)?.id;
        clauses.push(format!("i.milestone_id = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Integer(mid));
    }
    if let Some(o) = filter.owner {
        clauses.push(format!("i.owner_peer = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Text(o.to_string()));
    }
    if let Some(s) = filter.status {
        if s != "all" {
            validate_enum("status", s, VALID_STATUSES)?;
            clauses.push(format!("i.status = ?{}", values.len() + 1));
            values.push(rusqlite::types::Value::Text(s.to_string()));
        }
    } else if !filter.include_closed {
        clauses.push("i.status NOT IN ('done', 'cancelled')".to_string());
    }
    if let Some(k) = filter.kind {
        validate_enum("kind", k, VALID_KINDS)?;
        clauses.push(format!("i.kind = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Text(k.to_string()));
    }
    if let Some(t) = filter.tier {
        validate_enum("tier", t, VALID_TIERS)?;
        clauses.push(format!("i.tier = ?{}", values.len() + 1));
        values.push(rusqlite::types::Value::Text(t.to_string()));
    }

    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    };
    let sql = format!(
        "SELECT i.id, i.title, i.body, i.kind, i.status, i.priority, i.tier,
                i.milestone_id, m.title, i.parent_id, i.owner_peer, i.created_by,
                i.branch, i.worktree_path, i.labels, i.gh_issue_number, i.gh_pr_number,
                i.created_at, i.updated_at
         FROM items i
         LEFT JOIN milestones m ON m.id = i.milestone_id
         {where_sql}
         ORDER BY
           CASE i.priority WHEN 'p0' THEN 0 WHEN 'p1' THEN 1 WHEN 'p2' THEN 2 ELSE 3 END ASC,
           i.id ASC"
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(values.iter()), map_item)?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

/// One `/api/history` page of items (#543): status in `statuses`, `(updated_at, id)` below `before`, newest first, at
/// most `limit`; filtered, ordered and limited by SQLite (see [`crate::db::history_page_sql`]).
pub fn list_items_page(
    conn: &Connection,
    statuses: &[&str],
    before: Option<(&str, i64)>,
    limit: usize,
) -> Result<Vec<WorkItem>> {
    let (tail, values) = crate::db::history_page_sql("items", "i.", statuses, before, limit);
    let sql = format!(
        "SELECT i.id, i.title, i.body, i.kind, i.status, i.priority, i.tier,
                i.milestone_id, m.title, i.parent_id, i.owner_peer, i.created_by,
                i.branch, i.worktree_path, i.labels, i.gh_issue_number, i.gh_pr_number,
                i.created_at, i.updated_at
         FROM items i
         LEFT JOIN milestones m ON m.id = i.milestone_id
         {tail}"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(rusqlite::params_from_iter(values), map_item)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

#[derive(Debug, Default)]
pub struct UpdateItemInput<'a> {
    pub title: Option<&'a str>,
    pub body: Option<&'a str>,
    pub status: Option<&'a str>,
    pub priority: Option<&'a str>,
    pub tier: Option<&'a str>,
    pub owner_peer: Option<&'a str>,
    pub milestone: Option<&'a str>,
    pub branch: Option<&'a str>,
    pub worktree_path: Option<&'a str>,
    pub labels: Option<&'a str>,
    pub gh_issue_number: Option<i64>,
    pub gh_pr_number: Option<i64>,
    pub actor: &'a str,
}

pub fn update_item(conn: &Connection, id: i64, upd: UpdateItemInput<'_>) -> Result<WorkItem> {
    let existing = get_item(conn, id)?;
    if let Some(s) = upd.status {
        validate_enum("status", s, VALID_STATUSES)?;
    }
    if let Some(p) = upd.priority {
        validate_enum("priority", p, VALID_PRIORITIES)?;
    }
    if let Some(t) = upd.tier {
        validate_enum("tier", t, VALID_TIERS)?;
    }
    let milestone_id = match upd.milestone {
        Some("none") | Some("-") => None,
        Some(m) => Some(get_milestone(conn, m)?.id),
        None => existing.milestone_id,
    };
    let owner_peer = match upd.owner_peer {
        Some("none") | Some("-") => None,
        Some(o) => Some(o.to_string()),
        None => existing.owner_peer.clone(),
    };
    let now = now_iso();
    conn.execute(
        "UPDATE items SET
            title = ?1,
            body = ?2,
            status = ?3,
            priority = ?4,
            tier = ?5,
            owner_peer = ?6,
            milestone_id = ?7,
            branch = ?8,
            worktree_path = ?9,
            labels = ?10,
            gh_issue_number = ?11,
            gh_pr_number = ?12,
            updated_at = ?13
         WHERE id = ?14",
        params![
            upd.title.unwrap_or(&existing.title),
            upd.body.unwrap_or(&existing.body),
            upd.status.unwrap_or(&existing.status),
            upd.priority.unwrap_or(&existing.priority),
            upd.tier.unwrap_or(&existing.tier),
            owner_peer,
            milestone_id,
            upd.branch.map(str::to_string).or(existing.branch),
            upd.worktree_path.map(str::to_string).or(existing.worktree_path),
            upd.labels.unwrap_or(&existing.labels),
            upd.gh_issue_number.or(existing.gh_issue_number),
            upd.gh_pr_number.or(existing.gh_pr_number),
            now,
            id,
        ],
    )?;
    if let (Some(peer), Some(status)) = (&owner_peer, upd.status) {
        if status == "in_progress" {
            let _ = conn.execute(
                "UPDATE peers SET active_item_id = ?1 WHERE id = ?2",
                params![id, peer],
            );
        } else if matches!(status, "done" | "cancelled") {
            let _ = conn.execute(
                "UPDATE peers SET active_item_id = NULL WHERE id = ?1 AND active_item_id = ?2",
                params![peer, id],
            );
        }
    }
    log_event(
        conn,
        "item.update",
        if upd.actor.is_empty() { "operator" } else { upd.actor },
        &format!("Updated item #{id}"),
        Some(&serde_json::json!({
            "item_id": id,
            "status": upd.status,
            "owner_peer": upd.owner_peer,
        })),
    )?;
    if let Some(st) = upd.status {
        if matches!(st, "done" | "cancelled") {
            crate::watch::auto_resolve_watches_for_item_action(conn, None, id, st, true);
        } else if st == "in_progress" {
            let actor = owner_peer
                .as_deref()
                .or((!upd.actor.is_empty()).then_some(upd.actor));
            crate::watch::auto_resolve_watches_for_item_action(
                conn,
                actor,
                id,
                "item in_progress",
                false,
            );
        }
    } else if upd.owner_peer.is_some() {
        if let Some(ref new_owner) = owner_peer {
            crate::watch::auto_resolve_watches_for_item_action(
                conn,
                Some(new_owner.as_str()),
                id,
                "item claimed",
                false,
            );
        }
    }
    get_item(conn, id)
}

pub fn claim_item(conn: &Connection, id: i64, peer: &str) -> Result<WorkItem> {
    update_item(
        conn,
        id,
        UpdateItemInput {
            status: Some("in_progress"),
            owner_peer: Some(peer),
            actor: peer,
            ..Default::default()
        },
    )
}

pub fn add_comment(conn: &Connection, item_id: i64, author: &str, body: &str) -> Result<ItemComment> {
    let _ = get_item(conn, item_id)?;
    let now = now_iso();
    conn.execute(
        "INSERT INTO item_comments (item_id, author, body, created_at) VALUES (?1, ?2, ?3, ?4)",
        params![item_id, author, body, now],
    )?;
    let id = conn.last_insert_rowid();
    conn.execute("UPDATE items SET updated_at = ?1 WHERE id = ?2", params![now, item_id])?;
    Ok(ItemComment {
        id,
        item_id,
        author: author.to_string(),
        body: body.to_string(),
        created_at: now,
    })
}

pub fn list_comments(conn: &Connection, item_id: i64) -> Result<Vec<ItemComment>> {
    let mut stmt = conn.prepare(
        "SELECT id, item_id, author, body, created_at FROM item_comments WHERE item_id = ?1 ORDER BY id ASC",
    )?;
    let mut out = Vec::new();
    for r in stmt.query_map(params![item_id], |r| {
        Ok(ItemComment {
            id: r.get(0)?,
            item_id: r.get(1)?,
            author: r.get(2)?,
            body: r.get(3)?,
            created_at: r.get(4)?,
        })
    })? {
        out.push(r?);
    }
    Ok(out)
}

pub fn add_dep(conn: &Connection, blocker_id: i64, blocked_id: i64) -> Result<()> {
    if blocker_id == blocked_id {
        bail!("an item cannot block itself");
    }
    let _ = get_item(conn, blocker_id)?;
    let _ = get_item(conn, blocked_id)?;
    conn.execute(
        "INSERT OR IGNORE INTO item_deps (blocker_id, blocked_id) VALUES (?1, ?2)",
        params![blocker_id, blocked_id],
    )?;
    Ok(())
}

pub fn remove_dep(conn: &Connection, blocker_id: i64, blocked_id: i64) -> Result<()> {
    conn.execute(
        "DELETE FROM item_deps WHERE blocker_id = ?1 AND blocked_id = ?2",
        params![blocker_id, blocked_id],
    )?;
    Ok(())
}

pub fn item_deps(conn: &Connection, item_id: i64) -> Result<(Vec<i64>, Vec<i64>)> {
    let mut blocked_by = Vec::new();
    let mut blocks = Vec::new();
    let mut s1 = conn.prepare("SELECT blocker_id FROM item_deps WHERE blocked_id = ?1 ORDER BY blocker_id")?;
    for r in s1.query_map(params![item_id], |r| r.get::<_, i64>(0))? {
        blocked_by.push(r?);
    }
    let mut s2 = conn.prepare("SELECT blocked_id FROM item_deps WHERE blocker_id = ?1 ORDER BY blocked_id")?;
    for r in s2.query_map(params![item_id], |r| r.get::<_, i64>(0))? {
        blocks.push(r?);
    }
    Ok((blocked_by, blocks))
}

fn map_milestone(r: &rusqlite::Row<'_>) -> rusqlite::Result<Milestone> {
    Ok(Milestone {
        id: r.get(0)?,
        title: r.get(1)?,
        description: r.get(2)?,
        status: r.get(3)?,
        is_active: r.get::<_, i64>(4)? != 0,
        due_on: r.get(5)?,
        gh_number: r.get(6)?,
        created_at: r.get(7)?,
        updated_at: r.get(8)?,
    })
}

fn map_item(r: &rusqlite::Row<'_>) -> rusqlite::Result<WorkItem> {
    Ok(WorkItem {
        id: r.get(0)?,
        title: r.get(1)?,
        body: r.get(2)?,
        kind: r.get(3)?,
        status: r.get(4)?,
        priority: r.get(5)?,
        tier: r.get(6)?,
        milestone_id: r.get(7)?,
        milestone_title: r.get(8)?,
        parent_id: r.get(9)?,
        owner_peer: r.get(10)?,
        created_by: r.get(11)?,
        branch: r.get(12)?,
        worktree_path: r.get(13)?,
        labels: r.get(14)?,
        gh_issue_number: r.get(15)?,
        gh_pr_number: r.get(16)?,
        created_at: r.get(17)?,
        updated_at: r.get(18)?,
    })
}

fn validate_enum(field: &str, val: &str, allowed: &[&str]) -> Result<()> {
    if !allowed.contains(&val) {
        bail!(
            "invalid {} '{}' (expected one of: {})",
            field,
            val,
            allowed.join(", ")
        );
    }
    Ok(())
}
