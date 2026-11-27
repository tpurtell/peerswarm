use crate::config::Workspace;
use crate::models::{now_iso, EventRecord};
use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use std::path::Path;
use std::time::Duration;

pub const SCHEMA_VERSION: &str = "1";

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS peers (
    id TEXT PRIMARY KEY,
    vendor TEXT NOT NULL,
    role TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'unknown',
    breaker_state TEXT NOT NULL DEFAULT 'closed',
    breaker_reason TEXT,
    breaker_tripped_at TEXT,
    session_id TEXT,
    tmux_target TEXT,
    pane_pid INTEGER,
    waiter_pid INTEGER,
    waiter_start_ticks INTEGER,
    last_heartbeat_at TEXT,
    last_seen_at TEXT,
    last_nudge_at TEXT,
    nudge_count INTEGER NOT NULL DEFAULT 0,
    active_item_id INTEGER,
    note TEXT
);

CREATE TABLE IF NOT EXISTS milestones (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open',
    is_active INTEGER NOT NULL DEFAULT 0,
    due_on TEXT,
    gh_number INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'task',
    status TEXT NOT NULL DEFAULT 'open',
    priority TEXT NOT NULL DEFAULT 'p2',
    tier TEXT NOT NULL DEFAULT 'standard',
    milestone_id INTEGER REFERENCES milestones(id) ON DELETE SET NULL,
    parent_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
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

CREATE TABLE IF NOT EXISTS item_deps (
    blocker_id INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    blocked_id INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    PRIMARY KEY (blocker_id, blocked_id)
);

CREATE TABLE IF NOT EXISTS item_comments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    author TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id TEXT NOT NULL,
    from_peer TEXT NOT NULL,
    to_peer TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'request',
    priority TEXT NOT NULL DEFAULT 'normal',
    subject TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
    tier_hint TEXT,
    artifact_path TEXT,
    created_at TEXT NOT NULL,
    read_at TEXT,
    acked_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_messages_to_acked ON messages(to_peer, acked_at, id);
CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id, id);

CREATE TABLE IF NOT EXISTS merges (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
    branch TEXT NOT NULL,
    base_branch TEXT NOT NULL DEFAULT 'dev',
    head_sha TEXT,
    submitted_by TEXT NOT NULL,
    claimed_by TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    summary TEXT NOT NULL DEFAULT '',
    note TEXT,
    gh_pr_number INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS resource_tickets (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    resources_json TEXT NOT NULL,
    exclusive INTEGER NOT NULL DEFAULT 0,
    is_gate INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL,
    pid INTEGER NOT NULL,
    pid_start_ticks INTEGER NOT NULL,
    owner TEXT NOT NULL DEFAULT '',
    command TEXT NOT NULL DEFAULT '',
    max_run_secs INTEGER,
    stop_grace_secs INTEGER NOT NULL DEFAULT 80,
    release_by_epoch REAL,
    backfilled_ahead_of INTEGER,
    enclosing_gate_seq INTEGER,
    created_at TEXT NOT NULL,
    granted_at TEXT,
    released_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_resource_tickets_state ON resource_tickets(state, seq);

CREATE TABLE IF NOT EXISTS resource_allocations (
    ticket_seq INTEGER NOT NULL REFERENCES resource_tickets(seq) ON DELETE CASCADE,
    resource TEXT NOT NULL,
    slot_index INTEGER NOT NULL,
    PRIMARY KEY (resource, slot_index)
);

CREATE INDEX IF NOT EXISTS idx_resource_alloc_ticket ON resource_allocations(ticket_seq);

CREATE TABLE IF NOT EXISTS artifacts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rel_path TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL DEFAULT 'note',
    item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
    peer_id TEXT,
    description TEXT NOT NULL DEFAULT '',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS worktrees (
    path TEXT PRIMARY KEY,
    peer_id TEXT NOT NULL,
    task_slug TEXT NOT NULL,
    branch TEXT NOT NULL,
    item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    actor TEXT NOT NULL,
    summary TEXT NOT NULL,
    details_json TEXT,
    created_at TEXT NOT NULL
);
"#;

pub fn open_db(path: &Path) -> Result<Connection> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed creating DB directory {}", parent.display()))?;
    }
    let conn = Connection::open(path)
        .with_context(|| format!("failed opening sqlite DB {}", path.display()))?;
    conn.busy_timeout(Duration::from_secs(15))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA temp_store = MEMORY;",
    )?;
    conn.execute_batch(SCHEMA_SQL)?;
    conn.execute(
        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', ?1)",
        params![SCHEMA_VERSION],
    )?;
    Ok(conn)
}

pub fn open_workspace_db(ws: &Workspace) -> Result<Connection> {
    let conn = open_db(&ws.db_path)?;
    sync_configured_peers(&conn, ws)?;
    Ok(conn)
}

pub fn sync_configured_peers(conn: &Connection, ws: &Workspace) -> Result<()> {
    for (id, peer) in &ws.config.peers {
        let role = if id == &ws.config.project.master {
            "master"
        } else {
            "coordinator"
        };
        let target = ws.tmux_target_for(id);
        conn.execute(
            "INSERT INTO peers (id, vendor, role, tmux_target, session_id)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(id) DO UPDATE SET
               vendor = excluded.vendor,
               role = excluded.role,
               tmux_target = excluded.tmux_target,
               session_id = COALESCE(peers.session_id, excluded.session_id)",
            params![id, peer.vendor, role, target, peer.session_id],
        )?;
    }
    Ok(())
}

pub fn log_event(
    conn: &Connection,
    kind: &str,
    actor: &str,
    summary: &str,
    details: Option<&serde_json::Value>,
) -> Result<()> {
    let details_json = details.map(|v| v.to_string());
    conn.execute(
        "INSERT INTO events (kind, actor, summary, details_json, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![kind, actor, summary, details_json, now_iso()],
    )?;
    Ok(())
}

pub fn recent_events(conn: &Connection, limit: i64) -> Result<Vec<EventRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id, kind, actor, summary, details_json, created_at
         FROM events ORDER BY id DESC LIMIT ?1",
    )?;
    let rows = stmt.query_map(params![limit], |row| {
        Ok(EventRecord {
            id: row.get(0)?,
            kind: row.get(1)?,
            actor: row.get(2)?,
            summary: row.get(3)?,
            details_json: row.get(4)?,
            created_at: row.get(5)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}
