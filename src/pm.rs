use crate::config::Workspace;
use crate::db::log_event;
use crate::mail::{self, SendMailInput};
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

/// Refuse assigning or claiming new work onto a peer whose `schedule_state` is `draining` or
/// `paused`, unless `force` is explicitly set. Updating/releasing an item already owned by that
/// peer is always permitted.
pub fn ensure_peer_accepts_new_item(conn: &Connection, peer_id: &str, force: bool) -> Result<()> {
    if force {
        return Ok(());
    }
    let state_row: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT schedule_state, schedule_note FROM peers WHERE id = ?1",
            params![peer_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((state, note)) = state_row {
        if matches!(state.as_str(), "draining" | "paused") {
            let reason_suffix = note
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!(" ({s})"))
                .unwrap_or_default();
            bail!(
                "refusing to assign/claim item for '{}' while schedule_state='{}'{} — pick an active peer or pass --force to override",
                peer_id,
                state,
                reason_suffix
            );
        }
    }
    Ok(())
}

pub fn claim_item(conn: &Connection, id: i64, peer: &str) -> Result<WorkItem> {
    claim_item_with_force(conn, id, peer, false)
}

pub fn claim_item_with_force(
    conn: &Connection,
    id: i64,
    peer: &str,
    force: bool,
) -> Result<WorkItem> {
    let existing = get_item(conn, id)?;
    let already_in_progress_by_peer =
        existing.owner_peer.as_deref() == Some(peer) && existing.status == "in_progress";
    if !already_in_progress_by_peer {
        ensure_peer_accepts_new_item(conn, peer, force)?;
    }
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemNotification {
    pub peer_id: String,
    pub mail_id: i64,
    pub kind: String,
    pub waking: bool,
}

fn clip_item_excerpt(body: &str, max_chars: usize) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut chars = trimmed.chars();
    let clipped: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{clipped}…")
    } else {
        clipped
    }
}

/// Automatically notify the assigned peer when a new work item is created with `--owner <peer>`
/// by another actor (`actor != owner`). Never sends self-mail or wakes on already-closed items.
pub fn notify_item_created(
    ws: &Workspace,
    conn: &Connection,
    item: &WorkItem,
    actor: &str,
) -> Vec<ItemNotification> {
    let Some(owner) = item.owner_peer.as_deref() else {
        return Vec::new();
    };
    if owner == actor
        || !ws.config.peers.contains_key(owner)
        || matches!(item.status.as_str(), "done" | "cancelled")
    {
        return Vec::new();
    }
    let priority = if matches!(item.priority.as_str(), "p0" | "p1") {
        "high"
    } else {
        "normal"
    };
    let ms = item.milestone_title.as_deref().unwrap_or("-");
    let subject = format!(
        "Assigned item #{} [{}|{}|tier={}]: {}",
        item.id, item.priority, item.kind, item.tier, item.title
    );
    let excerpt = clip_item_excerpt(&item.body, 400);
    let mut body = format!(
        "Item #{} was created and assigned to you by {}.\n\
         Title: {}\n\
         Status: {} | Priority: {} | Kind: {} | Tier: {} | Milestone: {}",
        item.id, actor, item.title, item.status, item.priority, item.kind, item.tier, ms
    );
    if !excerpt.is_empty() {
        body.push_str(&format!("\n\nDetails:\n{excerpt}"));
    }
    body.push_str(&format!("\n\nInspect with: `peerswarm item show {}`", item.id));

    match mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: actor,
            to_target: owner,
            kind: "assign",
            priority,
            subject: &subject,
            body: &body,
            item_id: Some(item.id),
            tier_hint: Some(&item.tier),
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    ) {
        Ok(res) => res
            .messages
            .into_iter()
            .map(|m| ItemNotification {
                peer_id: m.to_peer,
                mail_id: m.id,
                kind: m.kind,
                waking: true,
            })
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// Automatically notify affected peers when another actor (`actor != owner`) reassigns an item
/// or changes the status of an assigned item.
/// - Reassignment to a new owner sends a waking `assign` mail (combining any simultaneous status
///   change into that single mail) and notifies the displaced prior owner (waking if `in_progress`,
///   otherwise quiet `status`).
/// - Cross-actor status changes on an unchanged owner send a waking `request` mail when the item
///   becomes `open` from a non-`in_progress` state (e.g. `blocked`/`review`/`done` -> `open`), when
///   an `in_progress` item is moved to `blocked`/`cancelled`, or when updated by `operator`;
///   otherwise (including board-drift un-parking `in_progress -> open`) a quiet `status` FYI mail.
pub fn notify_item_updated(
    ws: &Workspace,
    conn: &Connection,
    prev: &WorkItem,
    updated: &WorkItem,
    actor: &str,
) -> Vec<ItemNotification> {
    let owner_changed = prev.owner_peer != updated.owner_peer;
    let status_changed = prev.status != updated.status;
    if !owner_changed && !status_changed {
        return Vec::new();
    }

    let mut out = Vec::new();
    let ms = updated.milestone_title.as_deref().unwrap_or("-");

    if owner_changed {
        if let Some(new_owner) = updated.owner_peer.as_deref() {
            if new_owner != actor
                && ws.config.peers.contains_key(new_owner)
                && !matches!(updated.status.as_str(), "done" | "cancelled")
            {
                let priority = if matches!(updated.priority.as_str(), "p0" | "p1") {
                    "high"
                } else {
                    "normal"
                };
                let prev_owner_label = prev.owner_peer.as_deref().unwrap_or("unassigned");
                let status_line = if status_changed {
                    format!("{} -> {}", prev.status, updated.status)
                } else {
                    updated.status.clone()
                };
                let subject = format!(
                    "Assigned item #{} [{}|{}|tier={}]: {}",
                    updated.id, updated.priority, updated.status, updated.tier, updated.title
                );
                let excerpt = clip_item_excerpt(&updated.body, 400);
                let mut body = format!(
                    "Item #{} was assigned to you by {} (previous owner: {}).\n\
                     Title: {}\n\
                     Status: {} | Priority: {} | Kind: {} | Tier: {} | Milestone: {}",
                    updated.id,
                    actor,
                    prev_owner_label,
                    updated.title,
                    status_line,
                    updated.priority,
                    updated.kind,
                    updated.tier,
                    ms
                );
                if !excerpt.is_empty() {
                    body.push_str(&format!("\n\nDetails:\n{excerpt}"));
                }
                body.push_str(&format!(
                    "\n\nInspect with: `peerswarm item show {}`",
                    updated.id
                ));
                if let Ok(res) = mail::send_mail(
                    ws,
                    conn,
                    SendMailInput {
                        from_peer: actor,
                        to_target: new_owner,
                        kind: "assign",
                        priority,
                        subject: &subject,
                        body: &body,
                        item_id: Some(updated.id),
                        tier_hint: Some(&updated.tier),
                        thread_id: None,
                        artifact_path: None,
                        allow_nudge: true,
                    },
                ) {
                    for m in res.messages {
                        out.push(ItemNotification {
                            peer_id: m.to_peer,
                            mail_id: m.id,
                            kind: m.kind,
                            waking: true,
                        });
                    }
                }
            }
        }

        if let Some(old_owner) = prev.owner_peer.as_deref() {
            if old_owner != actor
                && ws.config.peers.contains_key(old_owner)
                && !matches!(prev.status.as_str(), "done" | "cancelled")
            {
                let new_owner_label = updated.owner_peer.as_deref().unwrap_or("unassigned");
                let was_active = prev.status == "in_progress";
                let (kind, priority, allow_nudge) = if was_active {
                    ("request", "high", true)
                } else {
                    ("status", "low", false)
                };
                let waking = mail::mail_is_waking(actor, kind, priority);
                let subject = format!(
                    "Item #{} reassigned: {} -> {} ({})",
                    updated.id, old_owner, new_owner_label, updated.title
                );
                let mut body = format!(
                    "Item #{} ('{}') was reassigned from {} to {} by {} (status: {}).",
                    updated.id, updated.title, old_owner, new_owner_label, actor, updated.status
                );
                if was_active {
                    body.push_str(
                        "\nThis item was previously in_progress under you — stop active work on it unless coordinated.",
                    );
                }
                if let Ok(res) = mail::send_mail(
                    ws,
                    conn,
                    SendMailInput {
                        from_peer: actor,
                        to_target: old_owner,
                        kind,
                        priority,
                        subject: &subject,
                        body: &body,
                        item_id: Some(updated.id),
                        tier_hint: None,
                        thread_id: None,
                        artifact_path: None,
                        allow_nudge,
                    },
                ) {
                    for m in res.messages {
                        out.push(ItemNotification {
                            peer_id: m.to_peer,
                            mail_id: m.id,
                            kind: m.kind,
                            waking,
                        });
                    }
                }
            }
        }
    } else if status_changed {
        if let Some(owner) = updated.owner_peer.as_deref() {
            if owner != actor && ws.config.peers.contains_key(owner) {
                let became_open = updated.status == "open" && prev.status != "in_progress";
                let halted_active = prev.status == "in_progress"
                    && matches!(updated.status.as_str(), "blocked" | "cancelled");
                let waking_change = became_open || halted_active || actor == "operator";
                let (kind, priority, allow_nudge) = if waking_change {
                    let prio = if halted_active || matches!(updated.priority.as_str(), "p0" | "p1")
                    {
                        "high"
                    } else {
                        "normal"
                    };
                    ("request", prio, true)
                } else {
                    ("status", "normal", false)
                };
                let waking = mail::mail_is_waking(actor, kind, priority);
                let subject = format!(
                    "Item #{} status: {} -> {} ({})",
                    updated.id, prev.status, updated.status, updated.title
                );
                let mut body = format!(
                    "Item #{} ('{}') status changed from `{}` to `{}` by {}.\n\
                     Priority: {} | Kind: {} | Tier: {} | Milestone: {}",
                    updated.id,
                    updated.title,
                    prev.status,
                    updated.status,
                    actor,
                    updated.priority,
                    updated.kind,
                    updated.tier,
                    ms
                );
                if halted_active {
                    body.push_str(
                        "\nThis item was previously `in_progress` — halt or pause active work on it.",
                    );
                } else if became_open {
                    body.push_str("\nThis item is now `open` and ready for action.");
                } else if updated.status == "open" && prev.status == "in_progress" {
                    body.push_str("\nThis item was returned from `in_progress` to `open`.");
                }
                body.push_str(&format!(
                    "\n\nInspect with: `peerswarm item show {}`",
                    updated.id
                ));
                if let Ok(res) = mail::send_mail(
                    ws,
                    conn,
                    SendMailInput {
                        from_peer: actor,
                        to_target: owner,
                        kind,
                        priority,
                        subject: &subject,
                        body: &body,
                        item_id: Some(updated.id),
                        tier_hint: Some(&updated.tier),
                        thread_id: None,
                        artifact_path: None,
                        allow_nudge,
                    },
                ) {
                    for m in res.messages {
                        out.push(ItemNotification {
                            peer_id: m.to_peer,
                            mail_id: m.id,
                            kind: m.kind,
                            waking,
                        });
                    }
                }
            }
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    fn test_ws() -> (tempfile::TempDir, Workspace, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "pm-notify"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.3-astra"
"#;
        std::fs::write(dir.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(dir.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = db::open_workspace_db(&ws).unwrap();
        (dir, ws, conn)
    }

    #[test]
    fn item_assignment_and_status_change_notifications_route_cleanly_without_self_spam() {
        let (_dir, ws, conn) = test_ws();

        // 1. Self-assigned item creation must NOT notify self.
        let self_item = create_item(
            &conn,
            CreateItemInput {
                title: "Codex own task",
                body: "internal",
                kind: "task",
                priority: "p1",
                tier: "standard",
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
        assert!(notify_item_created(&ws, &conn, &self_item, "codex").is_empty());

        // 2. Cross-actor item creation with --owner notifies the assignee with waking assign mail.
        let it = create_item(
            &conn,
            CreateItemInput {
                title: "Design placement redesign",
                body: "Content-addressed shard split",
                kind: "feature",
                priority: "p1",
                tier: "premium",
                milestone: None,
                parent_id: None,
                owner_peer: Some("claude"),
                created_by: "agy",
                branch: None,
                labels: "",
                gh_issue_number: None,
                gh_pr_number: None,
            },
        )
        .unwrap();
        let created_notifs = notify_item_created(&ws, &conn, &it, "agy");
        assert_eq!(created_notifs.len(), 1);
        assert_eq!(created_notifs[0].peer_id, "claude");
        assert_eq!(created_notifs[0].kind, "assign");
        assert!(created_notifs[0].waking);

        // 3. Cross-actor status change `blocked -> open` sends waking `request` mail to owner.
        let blocked = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                status: Some("blocked"),
                actor: "claude",
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            notify_item_updated(&ws, &conn, &it, &blocked, "claude").is_empty(),
            "self status change must not mail self"
        );
        let reopened = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                status: Some("open"),
                actor: "agy",
                ..Default::default()
            },
        )
        .unwrap();
        let reopen_notifs = notify_item_updated(&ws, &conn, &blocked, &reopened, "agy");
        assert_eq!(reopen_notifs.len(), 1);
        assert_eq!(reopen_notifs[0].peer_id, "claude");
        assert_eq!(reopen_notifs[0].kind, "request");
        assert!(reopen_notifs[0].waking);

        // 4. Reassigning an `in_progress` item notifies new owner (`assign`, waking) AND old owner (`request`, waking).
        let active = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                status: Some("in_progress"),
                actor: "claude",
                ..Default::default()
            },
        )
        .unwrap();
        let reassigned = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                owner_peer: Some("codex"),
                status: Some("open"),
                actor: "agy",
                ..Default::default()
            },
        )
        .unwrap();
        let reass_notifs = notify_item_updated(&ws, &conn, &active, &reassigned, "agy");
        assert_eq!(reass_notifs.len(), 2);
        let to_codex = reass_notifs.iter().find(|n| n.peer_id == "codex").unwrap();
        let to_claude = reass_notifs.iter().find(|n| n.peer_id == "claude").unwrap();
        assert_eq!(to_codex.kind, "assign");
        assert!(to_codex.waking);
        assert_eq!(to_claude.kind, "request");
        assert!(to_claude.waking);

        // 5. Cross-actor non-urgent completion (`review -> done`) sends quiet non-waking `status` mail.
        let in_rev = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                status: Some("review"),
                actor: "codex",
                ..Default::default()
            },
        )
        .unwrap();
        let done_it = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                status: Some("done"),
                actor: "agy",
                ..Default::default()
            },
        )
        .unwrap();
        let done_notifs = notify_item_updated(&ws, &conn, &in_rev, &done_it, "agy");
        assert_eq!(done_notifs.len(), 1);
        assert_eq!(done_notifs[0].peer_id, "codex");
        assert_eq!(done_notifs[0].kind, "status");
        assert!(!done_notifs[0].waking);

        // 6. Cross-peer un-parking (`in_progress -> open`, e.g. board drift audit) sends quiet non-waking
        //    `status` mail so bulk hygiene cannot trip the owner's waking inbox circuit breaker, whereas
        //    operator `in_progress -> open` remains waking.
        let active_codex = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                status: Some("in_progress"),
                actor: "codex",
                ..Default::default()
            },
        )
        .unwrap();
        let unparked = update_item(
            &conn,
            it.id,
            UpdateItemInput {
                status: Some("open"),
                actor: "agy",
                ..Default::default()
            },
        )
        .unwrap();
        let unpark_notifs = notify_item_updated(&ws, &conn, &active_codex, &unparked, "agy");
        assert_eq!(unpark_notifs.len(), 1);
        assert_eq!(unpark_notifs[0].peer_id, "codex");
        assert_eq!(unpark_notifs[0].kind, "status");
        assert!(!unpark_notifs[0].waking);

        let op_unpark = notify_item_updated(&ws, &conn, &active_codex, &unparked, "operator");
        assert_eq!(op_unpark.len(), 1);
        assert_eq!(op_unpark[0].kind, "request");
        assert!(op_unpark[0].waking);
    }
}
