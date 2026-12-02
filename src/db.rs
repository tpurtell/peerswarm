use crate::config::{ensure_not_worker_for_db_path, Workspace};
use crate::models::{now_iso, EventRecord};
use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use std::path::Path;
use std::time::Duration;

pub const SCHEMA_VERSION: &str = "23";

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
    active_account_id TEXT,
    desired_state TEXT NOT NULL DEFAULT 'stopped',
    schedule_state TEXT NOT NULL DEFAULT 'active',
    schedule_note TEXT,
    restart_count INTEGER NOT NULL DEFAULT 0,
    last_restart_at TEXT,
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

CREATE TABLE IF NOT EXISTS message_context_refs (
    message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    ref_kind TEXT NOT NULL,
    ref_id TEXT NOT NULL,
    PRIMARY KEY (message_id, ref_kind, ref_id)
);

CREATE INDEX IF NOT EXISTS idx_mcr_ref ON message_context_refs(ref_kind, ref_id, message_id DESC);

CREATE TABLE IF NOT EXISTS merges (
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
    closes_item INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL DEFAULT '',
    note TEXT,
    gh_pr_number INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS reviews (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL DEFAULT 'code',
    merge_id INTEGER REFERENCES merges(id) ON DELETE SET NULL,
    item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
    author_peer TEXT NOT NULL,
    reviewer_peer TEXT NOT NULL,
    requested_tier TEXT NOT NULL DEFAULT 'standard',
    actual_tier TEXT,
    branch TEXT,
    head_sha TEXT,
    artifact_path TEXT,
    round INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL DEFAULT 'pending',
    blockers_count INTEGER NOT NULL DEFAULT 0,
    important_count INTEGER NOT NULL DEFAULT 0,
    nits_count INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL DEFAULT '',
    report_path TEXT,
    waived_by TEXT,
    waive_reason TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_reviews_reviewer_status ON reviews(reviewer_peer, status, id);
CREATE INDEX IF NOT EXISTS idx_reviews_merge ON reviews(merge_id, id);
CREATE INDEX IF NOT EXISTS idx_reviews_item ON reviews(item_id, id);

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
    fenced_job_id INTEGER,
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

CREATE TABLE IF NOT EXISTS chat_attachments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rel_path TEXT NOT NULL,
    category TEXT NOT NULL,
    original_name TEXT NOT NULL,
    mime TEXT NOT NULL,
    width INTEGER,
    height INTEGER,
    bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chat_attachments_sha256 ON chat_attachments(sha256);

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

CREATE TABLE IF NOT EXISTS accounts (
    peer_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    plan_usd REAL NOT NULL DEFAULT 0.0,
    is_active INTEGER NOT NULL DEFAULT 0,
    five_hour_remaining_pct REAL,
    five_hour_resets_at TEXT,
    weekly_remaining_pct REAL,
    weekly_resets_at TEXT,
    secondary_pool_remaining_pct REAL,
    credits_balance REAL,
    exhausted INTEGER NOT NULL DEFAULT 0,
    exhausted_at TEXT,
    last_checked_at TEXT,
    last_switched_at TEXT,
    source TEXT,
    raw_note TEXT,
    PRIMARY KEY (peer_id, account_id)
);

CREATE TABLE IF NOT EXISTS usage_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    peer_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    five_hour_remaining_pct REAL,
    weekly_remaining_pct REAL,
    five_hour_resets_at TEXT,
    weekly_resets_at TEXT,
    secondary_pool_remaining_pct REAL,
    credits_balance REAL,
    source TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_usage_snapshots_peer_time
    ON usage_snapshots(peer_id, account_id, created_at);

CREATE TABLE IF NOT EXISTS token_cursors (
    file_path TEXT PRIMARY KEY,
    peer_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    cli TEXT NOT NULL,
    byte_offset INTEGER NOT NULL DEFAULT 0,
    last_total_tokens INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS token_deltas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    peer_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    model TEXT NOT NULL DEFAULT '',
    session_id TEXT NOT NULL DEFAULT '',
    is_subagent INTEGER NOT NULL DEFAULT 0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    thinking_tokens INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_token_deltas_time ON token_deltas(created_at);
CREATE INDEX IF NOT EXISTS idx_token_deltas_peer_time ON token_deltas(peer_id, account_id, created_at);

CREATE TABLE IF NOT EXISTS gpu_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    host TEXT NOT NULL DEFAULT 'local',
    gpu_index INTEGER NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    util_pct REAL NOT NULL DEFAULT 0.0,
    mem_used_mb INTEGER NOT NULL DEFAULT 0,
    mem_total_mb INTEGER NOT NULL DEFAULT 0,
    temp_c REAL NOT NULL DEFAULT 0.0,
    power_w REAL NOT NULL DEFAULT 0.0,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_gpu_snapshots_time ON gpu_snapshots(created_at);

CREATE TABLE IF NOT EXISTS pane_snapshots (
    peer_id TEXT PRIMARY KEY,
    ansi_content TEXT NOT NULL DEFAULT '',
    plain_content TEXT NOT NULL DEFAULT '',
    width INTEGER NOT NULL DEFAULT 120,
    height INTEGER NOT NULL DEFAULT 40,
    content_hash TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    unit_name TEXT NOT NULL UNIQUE,
    host TEXT NOT NULL DEFAULT 'local',
    peer_id TEXT,
    item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
    workdir TEXT NOT NULL,
    locks_json TEXT NOT NULL DEFAULT '[]',
    command TEXT NOT NULL,
    brief_path TEXT,
    log_path TEXT NOT NULL,
    exit_file TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'running',
    exit_code INTEGER,
    pid INTEGER,
    pid_start_ticks INTEGER,
    notify_master INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    last_checked_at TEXT,
    exec_mode TEXT NOT NULL DEFAULT '',
    ticket_seq INTEGER,
    remote_phase TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    terminate_requested INTEGER NOT NULL DEFAULT 0,
    launcher_pid INTEGER,
    launcher_pid_start_ticks INTEGER,
    remote_units_dir TEXT
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status, id);

CREATE TABLE IF NOT EXISTS subagents (
    id TEXT PRIMARY KEY,
    peer_id TEXT NOT NULL,
    parent_session_id TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL DEFAULT '',
    role TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    brief TEXT NOT NULL DEFAULT '',
    worktree_path TEXT,
    status TEXT NOT NULL DEFAULT 'running',
    started_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    ended_at TEXT,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    source_path TEXT
);

CREATE INDEX IF NOT EXISTS idx_subagents_peer_time ON subagents(peer_id, last_seen_at);

CREATE TABLE IF NOT EXISTS operator_asks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    from_peer TEXT NOT NULL,
    item_id INTEGER REFERENCES items(id) ON DELETE SET NULL,
    gh_issue_number INTEGER,
    priority TEXT NOT NULL DEFAULT 'high',
    subject TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    recommendation TEXT,
    options_json TEXT NOT NULL DEFAULT '[]',
    artifact_path TEXT,
    status TEXT NOT NULL DEFAULT 'open',
    answer TEXT,
    answered_by TEXT,
    answered_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_operator_asks_status ON operator_asks(status, id);

CREATE TABLE IF NOT EXISTS push_subscriptions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint TEXT NOT NULL UNIQUE,
    p256dh TEXT NOT NULL,
    auth TEXT NOT NULL,
    user_agent TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    last_sent_at TEXT,
    last_error TEXT
);

CREATE TABLE IF NOT EXISTS llm_summaries (
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    source_hash TEXT NOT NULL,
    short_title TEXT NOT NULL,
    summary TEXT NOT NULL,
    bullets_json TEXT,
    tags_json TEXT,
    next TEXT,
    source TEXT,
    stale INTEGER NOT NULL DEFAULT 0,
    model TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (entity_type, entity_id)
);

CREATE INDEX IF NOT EXISTS idx_llm_summaries_type ON llm_summaries(entity_type, updated_at);

CREATE TABLE IF NOT EXISTS summary_requests (
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    requested_at TEXT NOT NULL,
    source_hash TEXT,
    PRIMARY KEY (entity_type, entity_id)
);

CREATE TABLE IF NOT EXISTS summarizer_retries (
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    source_hash TEXT NOT NULL,
    failures INTEGER NOT NULL CHECK (failures > 0),
    last_failure_at TEXT NOT NULL,
    retry_at TEXT NOT NULL,
    PRIMARY KEY (entity_type, entity_id)
);

CREATE TABLE IF NOT EXISTS summarizer_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    ok INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    finished_at TEXT DEFAULT '',
    source_hash TEXT
);

CREATE INDEX IF NOT EXISTS idx_summarizer_calls_time ON summarizer_calls(created_at);
CREATE INDEX IF NOT EXISTS idx_summarizer_calls_entity ON summarizer_calls(entity_type, entity_id, id DESC);

CREATE TABLE IF NOT EXISTS operator_read_marks (
    scope TEXT NOT NULL,
    peer TEXT NOT NULL DEFAULT '',
    watermark INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (scope, peer)
);

CREATE TABLE IF NOT EXISTS operator_send_dedupe (
    client_id TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'done',
    response_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"#;

fn ensure_column(conn: &Connection, table: &str, column: &str, col_def: &str) -> Result<()> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let existing: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .filter_map(|r| r.ok())
        .collect();
    if !existing.iter().any(|c| c.eq_ignore_ascii_case(column)) {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {col_def}"),
            [],
        )?;
    }
    Ok(())
}

pub fn open_db(path: &Path) -> Result<Connection> {
    // Review #178 `[I2]`: enforce test-only DB path confinement BEFORE creating any parent
    // directory or opening SQLite so low-level `open_db` callers cannot bypass isolation.
    crate::config::ensure_test_db_path_is_isolated(path)?;
    ensure_not_worker_for_db_path(path)?;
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
    conn.execute_batch(crate::github_intake::SCHEMA)?;
    conn.execute_batch(crate::colab::SCHEMA)?;
    ensure_column(&conn, "peers", "active_account_id", "TEXT")?;
    ensure_column(&conn, "peers", "desired_state", "TEXT NOT NULL DEFAULT 'stopped'")?;
    ensure_column(&conn, "peers", "schedule_state", "TEXT NOT NULL DEFAULT 'active'")?;
    ensure_column(&conn, "peers", "schedule_note", "TEXT")?;
    ensure_column(&conn, "peers", "restart_count", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_column(&conn, "peers", "last_restart_at", "TEXT")?;
    ensure_column(&conn, "peers", "status_evidence", "TEXT")?;
    ensure_column(&conn, "peers", "status_dismissed_status", "TEXT")?;
    ensure_column(&conn, "peers", "status_dismissed_hash", "TEXT")?;
    ensure_column(&conn, "peers", "status_dismissed_at", "TEXT")?;
    ensure_column(&conn, "merges", "review_tier", "TEXT NOT NULL DEFAULT 'standard'")?;
    ensure_column(&conn, "merges", "reviewer_peer", "TEXT")?;
    ensure_column(&conn, "merges", "closes_item", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_column(&conn, "resource_tickets", "fenced_job_id", "INTEGER")?;
    ensure_column(&conn, "resource_tickets", "job_id", "INTEGER")?;
    ensure_column(&conn, "resource_tickets", "task", "TEXT")?;
    ensure_column(&conn, "resource_tickets", "branch", "TEXT")?;
    ensure_column(&conn, "resource_tickets", "sha", "TEXT")?;
    ensure_column(&conn, "jobs", "exec_mode", "TEXT NOT NULL DEFAULT ''")?;
    ensure_column(&conn, "jobs", "ticket_seq", "INTEGER")?;
    ensure_column(&conn, "jobs", "remote_phase", "TEXT")?;
    ensure_column(&conn, "jobs", "cancel_requested", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_column(&conn, "jobs", "terminate_requested", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_column(&conn, "jobs", "launcher_pid", "INTEGER")?;
    ensure_column(&conn, "jobs", "launcher_pid_start_ticks", "INTEGER")?;
    ensure_column(&conn, "jobs", "pid_start_ticks", "INTEGER")?;
    ensure_column(&conn, "jobs", "remote_units_dir", "TEXT")?;
    ensure_column(&conn, "jobs", "retried_from_job_id", "INTEGER")?;
    ensure_column(&conn, "summary_requests", "source_hash", "TEXT")?;
    ensure_column(&conn, "summarizer_calls", "finished_at", "TEXT DEFAULT ''")?;
    ensure_column(&conn, "summarizer_calls", "source_hash", "TEXT")?;
    ensure_column(&conn, "llm_summaries", "bullets_json", "TEXT")?;
    ensure_column(&conn, "llm_summaries", "tags_json", "TEXT")?;
    ensure_column(&conn, "llm_summaries", "verdict", "TEXT")?;
    ensure_column(&conn, "llm_summaries", "next", "TEXT")?;
    ensure_column(&conn, "llm_summaries", "source", "TEXT")?;
    ensure_column(&conn, "llm_summaries", "stale", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_column(&conn, "operator_send_dedupe", "request_hash", "TEXT NOT NULL DEFAULT ''")?;
    ensure_column(&conn, "operator_send_dedupe", "status", "TEXT NOT NULL DEFAULT 'done'")?;
    ensure_column(&conn, "messages", "delivered_at", "TEXT")?;
    ensure_column(&conn, "messages", "reply_to", "INTEGER")?;
    ensure_column(&conn, "messages", "client_id", "TEXT")?;
    ensure_column(&conn, "messages", "attachments_json", "TEXT")?;
    ensure_column(&conn, "messages", "context_refs_json", "TEXT")?;
    ensure_column(&conn, "messages", "send_group_id", "TEXT")?;
    ensure_column(&conn, "artifacts", "external_url", "TEXT")?;
    ensure_column(&conn, "artifacts", "title", "TEXT")?;
    ensure_column(&conn, "artifacts", "author_summary", "TEXT")?;
    ensure_column(&conn, "artifacts", "author_bullets_json", "TEXT")?;
    ensure_column(&conn, "artifacts", "author_tags_json", "TEXT")?;
    ensure_column(&conn, "artifacts", "category", "TEXT")?;
    ensure_column(&conn, "artifacts", "original_name", "TEXT")?;
    ensure_column(&conn, "artifacts", "mime", "TEXT")?;
    ensure_column(&conn, "artifacts", "width", "INTEGER")?;
    ensure_column(&conn, "artifacts", "height", "INTEGER")?;
    ensure_column(&conn, "artifacts", "bytes", "INTEGER")?;
    ensure_column(&conn, "artifacts", "sha256", "TEXT")?;
    ensure_column(&conn, "reviews", "review_engine", "TEXT NOT NULL DEFAULT 'peer'")?;
    ensure_column(&conn, "reviews", "ocr_status", "TEXT")?;
    ensure_column(&conn, "reviews", "ocr_model", "TEXT")?;
    ensure_column(&conn, "reviews", "ocr_effort", "TEXT")?;
    ensure_column(&conn, "reviews", "ocr_error", "TEXT")?;
    ensure_column(&conn, "reviews", "ocr_worker_pid", "INTEGER")?;
    ensure_column(&conn, "reviews", "ocr_started_at", "TEXT")?;
    ensure_column(&conn, "reviews", "ocr_finished_at", "TEXT")?;
    ensure_column(&conn, "reviews", "ocr_tokens", "INTEGER")?;
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_messages_client_id ON messages(client_id) WHERE client_id IS NOT NULL;
         CREATE INDEX IF NOT EXISTS idx_jobs_retried_from ON jobs(retried_from_job_id) WHERE retried_from_job_id IS NOT NULL;
         CREATE INDEX IF NOT EXISTS idx_artifacts_sha256 ON artifacts(sha256) WHERE sha256 IS NOT NULL;
         CREATE TABLE IF NOT EXISTS chat_attachments (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             rel_path TEXT NOT NULL,
             category TEXT NOT NULL,
             original_name TEXT NOT NULL,
             mime TEXT NOT NULL,
             width INTEGER,
             height INTEGER,
             bytes INTEGER NOT NULL,
             sha256 TEXT NOT NULL,
             created_at TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_chat_attachments_sha256 ON chat_attachments(sha256);
         CREATE TABLE IF NOT EXISTS message_context_refs (
             message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
             ref_kind TEXT NOT NULL,
             ref_id TEXT NOT NULL,
             PRIMARY KEY (message_id, ref_kind, ref_id)
         );
         CREATE INDEX IF NOT EXISTS idx_mcr_ref ON message_context_refs(ref_kind, ref_id, message_id DESC);
         CREATE INDEX IF NOT EXISTS idx_messages_send_group ON messages(send_group_id) WHERE send_group_id IS NOT NULL;
         CREATE TABLE IF NOT EXISTS operator_sessions (
             id TEXT PRIMARY KEY,
             token_hash TEXT NOT NULL UNIQUE,
             op_token_hash TEXT NOT NULL DEFAULT '',
             via TEXT NOT NULL,
             passkey_id TEXT,
             label TEXT NOT NULL DEFAULT '',
             created_at TEXT NOT NULL,
             last_used_at TEXT NOT NULL,
             renewed_at TEXT NOT NULL,
             user_agent TEXT NOT NULL DEFAULT '',
             device_label TEXT NOT NULL DEFAULT '',
             tailscale_login TEXT,
             tailscale_name TEXT,
             revoked_at TEXT
         );
         CREATE INDEX IF NOT EXISTS idx_operator_sessions_active
             ON operator_sessions(revoked_at, last_used_at DESC);
         CREATE INDEX IF NOT EXISTS idx_operator_sessions_passkey
             ON operator_sessions(passkey_id);
         CREATE TABLE IF NOT EXISTS operator_passkeys (
             id TEXT PRIMARY KEY,
             label TEXT NOT NULL,
             credential_id TEXT NOT NULL UNIQUE,
             public_key_spki TEXT NOT NULL,
             public_key_sec1 TEXT NOT NULL,
             sign_count INTEGER NOT NULL DEFAULT 0,
             transports_json TEXT NOT NULL DEFAULT '[]',
             backup_eligible INTEGER NOT NULL DEFAULT 0,
             backed_up INTEGER NOT NULL DEFAULT 0,
             created_at TEXT NOT NULL,
             last_used_at TEXT,
             last_used_from TEXT
         );
         CREATE TABLE IF NOT EXISTS operator_notices (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             kind TEXT NOT NULL,
             severity TEXT NOT NULL,
             peer_id TEXT NOT NULL,
             vendor TEXT NOT NULL DEFAULT '',
             account TEXT NOT NULL DEFAULT 'default',
             transition TEXT NOT NULL,
             old_state TEXT NOT NULL DEFAULT '',
             new_state TEXT NOT NULL DEFAULT '',
             title TEXT NOT NULL,
             body TEXT NOT NULL,
             url TEXT NOT NULL DEFAULT '',
             details_json TEXT,
             created_at TEXT NOT NULL,
             read_at TEXT
         );
         CREATE INDEX IF NOT EXISTS idx_operator_notices_created
             ON operator_notices(id DESC);
         CREATE TABLE IF NOT EXISTS budget_notice_state (
             peer_id TEXT NOT NULL,
             account_id TEXT NOT NULL,
             initialized INTEGER NOT NULL DEFAULT 0,
             credits_active INTEGER NOT NULL DEFAULT 0,
             credits_last_drop_at TEXT,
             credits_last_seen_balance REAL,
             throttled_active INTEGER NOT NULL DEFAULT 0,
             exhausted_active INTEGER NOT NULL DEFAULT 0,
             last_active_account TEXT,
             primary_account TEXT,
             updated_at TEXT NOT NULL,
             PRIMARY KEY (peer_id, account_id)
         );
         CREATE TABLE IF NOT EXISTS llm_utility_usage (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             source TEXT NOT NULL,
             area TEXT NOT NULL,
             sub_kind TEXT NOT NULL DEFAULT '',
             provider TEXT NOT NULL,
             model TEXT NOT NULL,
             via_openrouter INTEGER NOT NULL DEFAULT 0,
             input_tokens INTEGER NOT NULL DEFAULT 0,
             cache_read_tokens INTEGER NOT NULL DEFAULT 0,
             cache_write_tokens INTEGER NOT NULL DEFAULT 0,
             output_tokens INTEGER NOT NULL DEFAULT 0,
             cost_usd REAL,
             ok INTEGER NOT NULL DEFAULT 1,
             ref_id TEXT NOT NULL DEFAULT '',
             created_at TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_llm_utility_usage_time
             ON llm_utility_usage(created_at);
         CREATE INDEX IF NOT EXISTS idx_llm_utility_usage_source_time
             ON llm_utility_usage(source, created_at);
         CREATE UNIQUE INDEX IF NOT EXISTS idx_llm_utility_usage_ref
             ON llm_utility_usage(ref_id) WHERE ref_id != '';
         CREATE TABLE IF NOT EXISTS openrouter_hourly_snapshots (
             hour_bucket TEXT PRIMARY KEY,
             usage_total_usd REAL,
             usage_daily_usd REAL,
             byok_total_usd REAL,
             byok_daily_usd REAL,
             byok_weekly_usd REAL,
             byok_monthly_usd REAL,
             credits_total_usd REAL,
             credits_used_usd REAL,
             raw_json TEXT,
             fetched_at TEXT NOT NULL
         );",
    )?;
    conn.execute(
        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', ?1)",
        params![SCHEMA_VERSION],
    )?;
    Ok(conn)
}

pub fn open_workspace_db(ws: &Workspace) -> Result<Connection> {
    crate::config::ensure_test_workspace_paths_isolated(
        &ws.repo_root,
        &ws.state_dir,
        &ws.work_dir,
        &ws.db_path,
    )?;
    ws.ensure_coordinator("open workspace database")?;
    let conn = open_db(&ws.db_path)?;
    sync_configured_peers(&conn, ws)?;
    Ok(conn)
}

/// Open the database without `open_workspace_db`'s setup writes, so an alert never waits for another writer before it's
/// sent. Fails if the database doesn't exist.
pub fn open_existing_workspace_db(ws: &Workspace) -> Result<Connection> {
    crate::config::ensure_test_workspace_paths_isolated(
        &ws.repo_root,
        &ws.state_dir,
        &ws.work_dir,
        &ws.db_path,
    )?;
    ws.ensure_coordinator("open workspace database")?;
    ensure_not_worker_for_db_path(&ws.db_path)?;
    let conn = Connection::open_with_flags(&ws.db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.busy_timeout(Duration::from_secs(15))?;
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
        let accounts = peer.effective_accounts();
        let default_acc_id = accounts
            .first()
            .map(|a| a.id.clone())
            .unwrap_or_else(|| "default".to_string());

        conn.execute(
            "INSERT INTO peers (id, vendor, role, tmux_target, session_id, active_account_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
               vendor = excluded.vendor,
               role = excluded.role,
               tmux_target = excluded.tmux_target,
               session_id = COALESCE(peers.session_id, excluded.session_id),
               active_account_id = COALESCE(peers.active_account_id, excluded.active_account_id)",
            params![id, peer.vendor, role, target, peer.session_id, default_acc_id],
        )?;

        for acc in &accounts {
            let plan_usd = acc.plan_usd.or(peer.plan_usd).unwrap_or(0.0);
            conn.execute(
                "INSERT INTO accounts (peer_id, account_id, plan_usd, is_active)
                 VALUES (?1, ?2, ?3, 0)
                 ON CONFLICT(peer_id, account_id) DO UPDATE SET
                   plan_usd = excluded.plan_usd",
                params![id, acc.id, plan_usd],
            )?;
        }

        // Remove stale synthetic "default" account if real named accounts were added later
        if !peer.accounts.is_empty() && !peer.accounts.iter().any(|a| a.id == "default") {
            conn.execute(
                "DELETE FROM accounts WHERE peer_id = ?1 AND account_id = 'default'",
                params![id],
            )?;
        }

        // Ensure exactly one configured account is active for this peer
        let active_valid: Option<String> = conn
            .query_row(
                "SELECT account_id FROM accounts WHERE peer_id = ?1 AND is_active = 1 LIMIT 1",
                params![id],
                |r| r.get(0),
            )
            .ok()
            .filter(|a| accounts.iter().any(|cfg| &cfg.id == a));

        let chosen = active_valid.unwrap_or(default_acc_id);
        conn.execute(
            "UPDATE accounts SET is_active = CASE WHEN account_id = ?2 THEN 1 ELSE 0 END WHERE peer_id = ?1",
            params![id, chosen],
        )?;
        conn.execute(
            "UPDATE peers SET active_account_id = ?1 WHERE id = ?2",
            params![chosen, id],
        )?;
    }
    Ok(())
}

pub fn get_meta(conn: &Connection, key: &str) -> Option<String> {
    conn.query_row(
        "SELECT value FROM schema_meta WHERE key = ?1",
        params![key],
        |r| r.get::<_, String>(0),
    )
    .ok()
}

pub fn set_meta(conn: &Connection, key: &str, value: &str) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES (?1, ?2)",
        params![key, value],
    )?;
    Ok(())
}

pub fn delete_meta(conn: &Connection, key: &str) -> Result<()> {
    conn.execute("DELETE FROM schema_meta WHERE key = ?1", params![key])?;
    Ok(())
}

/// Append a single timestamped structured line to `peerswarm.state/work/swarm.log`,
/// rotating cleanly at 20 MiB so the logging console and external debuggers stay bounded.
pub fn append_swarm_log(ws: &Workspace, level: &str, component: &str, msg: &str) {
    use std::io::Write;
    let path = &ws.swarm_log_path;
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(meta) = std::fs::metadata(path) {
        if meta.len() >= 20 * 1024 * 1024 {
            let rotated = path.with_extension("log.1");
            let _ = std::fs::rename(path, rotated);
        }
    }
    let clean = msg.replace('\n', " | ");
    let line = format!("{} [{:<5}] [{}] {}\n", now_iso(), level, component, clean);
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = f.write_all(line.as_bytes());
    }
}

pub fn read_swarm_log_tail(ws: &Workspace, max_lines: usize) -> Vec<String> {
    let Ok(text) = std::fs::read_to_string(&ws.swarm_log_path) else {
        return Vec::new();
    };
    let all: Vec<&str> = text.lines().collect();
    let start = all.len().saturating_sub(max_lines);
    all[start..].iter().map(|s| (*s).to_string()).collect()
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
