use crate::config::{ensure_not_worker_for_db_path, Workspace};
use crate::models::{now_iso, EventRecord};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

pub const DEFAULT_SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(15);
pub const SQLITE_BUSY_RETRY_BASE: Duration = Duration::from_millis(100);
pub const SQLITE_BUSY_RETRY_MAX: Duration = Duration::from_secs(2);

/// True when `err` is SQLite's transient busy/locked status (`SQLITE_BUSY` / `SQLITE_LOCKED`,
/// including extended codes such as `SQLITE_BUSY_RECOVERY`, `SQLITE_BUSY_SNAPSHOT`, and
/// `SQLITE_LOCKED_SHAREDCACHE`).
pub fn is_rusqlite_busy_or_locked(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked,
                ..
            },
            _,
        )
    )
}

/// True when `err` or any wrapped cause in its `anyhow` chain is SQLite's transient
/// `SQLITE_BUSY` or `SQLITE_LOCKED` error. Non-busy errors (constraint violations, trigger
/// aborts, corrupt DBs, I/O errors) return `false` so callers fail closed.
pub fn is_sqlite_busy_or_locked(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<rusqlite::Error>()
            .is_some_and(is_rusqlite_busy_or_locked)
    })
}

/// Compute bounded jittered exponential backoff for 0-based retry `attempt`.
/// Always stays within `[base.min(max_delay), max_delay]`, doubling each attempt
/// with uniform jitter to desynchronize concurrent waiters.
pub fn sqlite_busy_backoff_delay(
    attempt: u32,
    base: Duration,
    max_delay: Duration,
) -> Duration {
    if max_delay.is_zero() {
        return Duration::ZERO;
    }
    let min_floor = base.min(max_delay);
    let shift = attempt.min(16);
    let high = min_floor
        .saturating_mul(2u32.saturating_pow(shift.saturating_add(1)))
        .min(max_delay);
    let low = (high / 2).max(min_floor);
    let low_ms = low.as_millis().min(u128::from(u64::MAX)) as u64;
    let high_ms = high.as_millis().min(u128::from(u64::MAX)) as u64;
    if high_ms <= low_ms {
        return Duration::from_millis(low_ms);
    }
    let chosen_ms = rand::Rng::gen_range(&mut rand::thread_rng(), low_ms..=high_ms);
    Duration::from_millis(chosen_ms)
}

/// Read the current SQLite `PRAGMA busy_timeout` on `conn`.
/// Propagates PRAGMA read failures (or negative values) instead of silently fabricating a default.
pub fn current_busy_timeout(conn: &Connection) -> Result<Duration> {
    let ms: i64 = conn
        .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
        .context("failed reading SQLite PRAGMA busy_timeout")?;
    if ms < 0 {
        bail!("invalid negative SQLite PRAGMA busy_timeout: {ms}");
    }
    Ok(Duration::from_millis(ms as u64))
}

fn clamp_connection_busy_timeout(
    conn: &Connection,
    prior_res: Result<Duration>,
    max_timeout: Duration,
) -> Option<Duration> {
    let prior = match prior_res {
        Ok(d) => d,
        Err(err) => {
            eprintln!(
                "peerswarm db: warning: failed reading SQLite busy_timeout before clamping to {:?}; leaving timeout unchanged ({err:#})",
                max_timeout
            );
            return None;
        }
    };
    let effective = prior.min(max_timeout);
    if effective == prior {
        return None;
    }
    match conn.busy_timeout(effective) {
        Ok(()) => Some(prior),
        Err(err) => {
            eprintln!(
                "peerswarm db: warning: failed clamping SQLite busy_timeout from {:?} to {:?} ({err})",
                prior, effective
            );
            None
        }
    }
}

/// RAII scope guard that temporarily clamps `&mut Connection`'s SQLite `busy_timeout` to
/// `prior.min(max_timeout)` (never raising a shorter timeout) and restores `prior` on drop.
/// If reading the prior timeout fails, logs a warning and leaves the connection's timeout
/// unchanged rather than guessing a default or panicking in `Drop`.
pub struct BusyTimeoutGuard<'a> {
    conn: &'a mut Connection,
    restore: Option<Duration>,
}

impl<'a> BusyTimeoutGuard<'a> {
    pub fn clamp(conn: &'a mut Connection, max_timeout: Duration) -> Self {
        let prior_res = current_busy_timeout(conn);
        Self::clamp_with_prior(conn, prior_res, max_timeout)
    }

    fn clamp_with_prior(
        conn: &'a mut Connection,
        prior_res: Result<Duration>,
        max_timeout: Duration,
    ) -> Self {
        let restore = clamp_connection_busy_timeout(conn, prior_res, max_timeout);
        Self { conn, restore }
    }

    pub fn conn(&mut self) -> &mut Connection {
        self.conn
    }
}

impl Drop for BusyTimeoutGuard<'_> {
    fn drop(&mut self) {
        if let Some(prior) = self.restore {
            if let Err(err) = self.conn.busy_timeout(prior) {
                eprintln!(
                    "peerswarm db: warning: failed restoring SQLite busy_timeout to {:?} ({err})",
                    prior
                );
            }
        }
    }
}

/// Shared-reference variant of [`BusyTimeoutGuard`] for `&Connection` call sites (e.g. `ImmediateTx`).
pub struct BusyTimeoutRefGuard<'a> {
    conn: &'a Connection,
    restore: Option<Duration>,
}

impl<'a> BusyTimeoutRefGuard<'a> {
    pub fn clamp(conn: &'a Connection, max_timeout: Duration) -> Self {
        let prior_res = current_busy_timeout(conn);
        Self::clamp_with_prior(conn, prior_res, max_timeout)
    }

    fn clamp_with_prior(
        conn: &'a Connection,
        prior_res: Result<Duration>,
        max_timeout: Duration,
    ) -> Self {
        let restore = clamp_connection_busy_timeout(conn, prior_res, max_timeout);
        Self { conn, restore }
    }
}

impl Drop for BusyTimeoutRefGuard<'_> {
    fn drop(&mut self) {
        if let Some(prior) = self.restore {
            if let Err(err) = self.conn.busy_timeout(prior) {
                eprintln!(
                    "peerswarm db: warning: failed restoring SQLite busy_timeout to {:?} ({err})",
                    prior
                );
            }
        }
    }
}

/// Sleep up to `dur` in short increments, returning `true` immediately if `stop_flag` becomes
/// non-zero (e.g., SIGTERM/SIGINT/SIGHUP received).
pub fn sleep_interruptible_flag(dur: Duration, stop_flag: &AtomicI32) -> bool {
    let end = Instant::now() + dur;
    loop {
        if stop_flag.load(Ordering::SeqCst) != 0 {
            return true;
        }
        let remaining = end.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return false;
        }
        std::thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

/// Retry `op` on transient `SQLITE_BUSY`/`SQLITE_LOCKED` with bounded jittered exponential
/// backoff up to `max_retries` retries and `max_total_wait` wall time. Non-busy errors fail
/// immediately without retrying.
///
/// `sleep_fn(dur)` sleeps for `dur` and returns `true` to abort further retries immediately
/// (for example when a stop signal such as SIGTERM/SIGINT is received).
pub fn retry_sqlite_busy_bounded_with_sleep<T, F, S>(
    max_retries: u32,
    max_total_wait: Duration,
    base_delay: Duration,
    max_delay: Duration,
    mut sleep_fn: S,
    mut op: F,
) -> Result<T>
where
    F: FnMut() -> Result<T>,
    S: FnMut(Duration) -> bool,
{
    let deadline = Instant::now() + max_total_wait;
    let mut attempt: u32 = 0;
    loop {
        match op() {
            Ok(val) => return Ok(val),
            Err(err) => {
                if !is_sqlite_busy_or_locked(&err) || attempt >= max_retries {
                    return Err(err);
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(err);
                }
                let sleep_dur =
                    sqlite_busy_backoff_delay(attempt, base_delay, max_delay).min(remaining);
                if sleep_fn(sleep_dur) {
                    return Err(err);
                }
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

/// Retry `op` on transient `SQLITE_BUSY`/`SQLITE_LOCKED` with bounded jittered exponential
/// backoff up to `max_retries` retries and `max_total_wait` wall time. Non-busy errors fail
/// immediately without retrying.
pub fn retry_sqlite_busy_bounded<T, F>(
    max_retries: u32,
    max_total_wait: Duration,
    base_delay: Duration,
    max_delay: Duration,
    op: F,
) -> Result<T>
where
    F: FnMut() -> Result<T>,
{
    retry_sqlite_busy_bounded_with_sleep(
        max_retries,
        max_total_wait,
        base_delay,
        max_delay,
        |dur| {
            if !dur.is_zero() {
                std::thread::sleep(dur);
            }
            false
        },
        op,
    )
}

/// Sleep with jittered exponential backoff inside a poll loop that hit `SQLITE_BUSY`/`SQLITE_LOCKED`.
/// Returns `Ok(())` when the caller should retry the next poll iteration, or `Err(err.context(...))`
/// when `deadline` has already expired.
pub fn sleep_poll_loop_sqlite_busy(
    deadline: Option<Instant>,
    busy_attempt: &mut u32,
    err: anyhow::Error,
    timeout_context: impl FnOnce() -> String,
) -> Result<()> {
    let backoff = if let Some(dl) = deadline {
        let remaining = dl.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(err.context(timeout_context()));
        }
        sqlite_busy_backoff_delay(*busy_attempt, SQLITE_BUSY_RETRY_BASE, SQLITE_BUSY_RETRY_MAX)
            .min(remaining)
    } else {
        sqlite_busy_backoff_delay(*busy_attempt, SQLITE_BUSY_RETRY_BASE, SQLITE_BUSY_RETRY_MAX)
    };
    *busy_attempt = busy_attempt.saturating_add(1);
    if !backoff.is_zero() {
        std::thread::sleep(backoff);
    }
    Ok(())
}

// Forward-only schema rule: every schema or column change (including any ensure_column) MUST bump SCHEMA_VERSION.
// Keep migrations strictly additive while pre-guard v23 binaries may still open the DB: pre-guard v23 runs
// CREATE/ALTER in autocommit before writing schema_meta.version, so destructive drops require retiring pre-guard binaries first.
pub const SCHEMA_VERSION: &str = "35";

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
    granted_resources_json TEXT,
    exclusive INTEGER NOT NULL DEFAULT 0,
    is_gate INTEGER NOT NULL DEFAULT 0,
    no_backfill INTEGER NOT NULL DEFAULT 0,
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
    fence_reason TEXT,
    pool_prefer_json TEXT,
    pool_allow_json TEXT,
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

CREATE TABLE IF NOT EXISTS resource_partial_releases (
    ticket_seq INTEGER PRIMARY KEY REFERENCES resource_tickets(seq) ON DELETE CASCADE,
    token TEXT NOT NULL,
    dropping_resources_json TEXT NOT NULL,
    caller_pid INTEGER NOT NULL,
    caller_pid_start_ticks INTEGER NOT NULL,
    started_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS resource_drains (
    resource TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    drained_by TEXT NOT NULL,
    drained_at TEXT NOT NULL
);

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

CREATE TABLE IF NOT EXISTS job_wip_slots (
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    instance TEXT NOT NULL,
    slot TEXT NOT NULL,
    root_path TEXT NOT NULL,
    PRIMARY KEY (job_id, instance, slot, root_path)
);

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

const ENSURED_COLUMNS: &[(&str, &str, &str)] = &[
    ("peers", "active_account_id", "TEXT"),
    ("peers", "desired_state", "TEXT NOT NULL DEFAULT 'stopped'"),
    ("peers", "schedule_state", "TEXT NOT NULL DEFAULT 'active'"),
    ("peers", "schedule_note", "TEXT"),
    ("peers", "restart_count", "INTEGER NOT NULL DEFAULT 0"),
    ("peers", "last_restart_at", "TEXT"),
    ("peers", "status_evidence", "TEXT"),
    ("peers", "status_dismissed_status", "TEXT"),
    ("peers", "status_dismissed_hash", "TEXT"),
    ("peers", "status_dismissed_at", "TEXT"),
    ("merges", "review_tier", "TEXT NOT NULL DEFAULT 'standard'"),
    ("merges", "reviewer_peer", "TEXT"),
    ("merges", "closes_item", "INTEGER NOT NULL DEFAULT 0"),
    ("resource_tickets", "no_backfill", "INTEGER NOT NULL DEFAULT 0"),
    ("resource_tickets", "granted_resources_json", "TEXT"),
    ("resource_tickets", "fenced_job_id", "INTEGER"),
    ("resource_tickets", "fence_reason", "TEXT"),
    ("resource_tickets", "pool_prefer_json", "TEXT"),
    ("resource_tickets", "pool_allow_json", "TEXT"),
    ("resource_tickets", "job_id", "INTEGER"),
    ("resource_tickets", "task", "TEXT"),
    ("resource_tickets", "branch", "TEXT"),
    ("resource_tickets", "sha", "TEXT"),
    ("jobs", "exec_mode", "TEXT NOT NULL DEFAULT ''"),
    ("jobs", "ticket_seq", "INTEGER"),
    ("jobs", "remote_phase", "TEXT"),
    ("jobs", "cancel_requested", "INTEGER NOT NULL DEFAULT 0"),
    ("jobs", "terminate_requested", "INTEGER NOT NULL DEFAULT 0"),
    ("jobs", "launcher_pid", "INTEGER"),
    ("jobs", "launcher_pid_start_ticks", "INTEGER"),
    ("jobs", "pid_start_ticks", "INTEGER"),
    ("jobs", "remote_units_dir", "TEXT"),
    ("jobs", "retried_from_job_id", "INTEGER"),
    ("summary_requests", "source_hash", "TEXT"),
    ("summarizer_calls", "finished_at", "TEXT DEFAULT ''"),
    ("summarizer_calls", "source_hash", "TEXT"),
    ("llm_summaries", "bullets_json", "TEXT"),
    ("llm_summaries", "tags_json", "TEXT"),
    ("llm_summaries", "verdict", "TEXT"),
    ("llm_summaries", "next", "TEXT"),
    ("llm_summaries", "source", "TEXT"),
    ("llm_summaries", "stale", "INTEGER NOT NULL DEFAULT 0"),
    ("operator_send_dedupe", "request_hash", "TEXT NOT NULL DEFAULT ''"),
    ("operator_send_dedupe", "status", "TEXT NOT NULL DEFAULT 'done'"),
    ("messages", "delivered_at", "TEXT"),
    ("messages", "reply_to", "INTEGER"),
    ("messages", "client_id", "TEXT"),
    ("messages", "attachments_json", "TEXT"),
    ("messages", "context_refs_json", "TEXT"),
    ("messages", "send_group_id", "TEXT"),
    ("artifacts", "external_url", "TEXT"),
    ("artifacts", "title", "TEXT"),
    ("artifacts", "author_summary", "TEXT"),
    ("artifacts", "author_bullets_json", "TEXT"),
    ("artifacts", "author_tags_json", "TEXT"),
    ("artifacts", "category", "TEXT"),
    ("artifacts", "original_name", "TEXT"),
    ("artifacts", "mime", "TEXT"),
    ("artifacts", "width", "INTEGER"),
    ("artifacts", "height", "INTEGER"),
    ("artifacts", "bytes", "INTEGER"),
    ("artifacts", "sha256", "TEXT"),
    ("reviews", "review_engine", "TEXT NOT NULL DEFAULT 'peer'"),
    ("reviews", "ocr_status", "TEXT"),
    ("reviews", "ocr_model", "TEXT"),
    ("reviews", "ocr_effort", "TEXT"),
    ("reviews", "ocr_error", "TEXT"),
    ("reviews", "base_sha", "TEXT"),
    ("reviews", "request_summary", "TEXT"),
    ("reviews", "ocr_worker_pid", "INTEGER"),
    ("reviews", "ocr_started_at", "TEXT"),
    ("reviews", "ocr_finished_at", "TEXT"),
    ("reviews", "ocr_tokens", "INTEGER"),
];

const TRAILING_SCHEMA_SQL: &str = r#"
CREATE INDEX IF NOT EXISTS idx_messages_client_id ON messages(client_id) WHERE client_id IS NOT NULL;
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
);
"#;

// v26 (#531): hourly rollup of `token_deltas`, kept equal to the raw rows by triggers, so budget windows read whole
// hours from about 6k rollup rows instead of up to 320k raw rows. `hour` is `substr(created_at, 1, 13)`
// ("YYYY-MM-DDTHH"); readers take whole hours from here and the partial first hour from `token_deltas` (see
// `usage::rollup_hour_bounds`), which keeps the exact `created_at >= since` string semantics. The triggers cover
// INSERT, DELETE and the UPDATE of `sync_configured_peers`' default-account migration. The table is filled from
// `token_deltas` once, in the migration transaction that creates it (`run_schema_migrations`).
const TOKEN_ROLLUP_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS token_rollup_hourly (
    peer_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    hour TEXT NOT NULL,
    model TEXT NOT NULL,
    is_subagent INTEGER NOT NULL,
    input_tokens INTEGER NOT NULL,
    cache_read_tokens INTEGER NOT NULL,
    cache_write_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    row_count INTEGER NOT NULL,
    PRIMARY KEY (peer_id, account_id, hour, model, is_subagent)
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS trg_token_rollup_insert
AFTER INSERT ON token_deltas
BEGIN
    INSERT INTO token_rollup_hourly
        (peer_id, account_id, hour, model, is_subagent,
         input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, row_count)
    VALUES (NEW.peer_id, NEW.account_id, substr(NEW.created_at, 1, 13), NEW.model, NEW.is_subagent,
            NEW.input_tokens, NEW.cache_read_tokens, NEW.cache_write_tokens, NEW.output_tokens, 1)
    ON CONFLICT (peer_id, account_id, hour, model, is_subagent) DO UPDATE SET
        input_tokens = input_tokens + excluded.input_tokens,
        cache_read_tokens = cache_read_tokens + excluded.cache_read_tokens,
        cache_write_tokens = cache_write_tokens + excluded.cache_write_tokens,
        output_tokens = output_tokens + excluded.output_tokens,
        row_count = row_count + 1;
END;

CREATE TRIGGER IF NOT EXISTS trg_token_rollup_delete
AFTER DELETE ON token_deltas
BEGIN
    UPDATE token_rollup_hourly SET
        input_tokens = input_tokens - OLD.input_tokens,
        cache_read_tokens = cache_read_tokens - OLD.cache_read_tokens,
        cache_write_tokens = cache_write_tokens - OLD.cache_write_tokens,
        output_tokens = output_tokens - OLD.output_tokens,
        row_count = row_count - 1
    WHERE peer_id = OLD.peer_id AND account_id = OLD.account_id AND hour = substr(OLD.created_at, 1, 13)
      AND model = OLD.model AND is_subagent = OLD.is_subagent;
    DELETE FROM token_rollup_hourly
    WHERE peer_id = OLD.peer_id AND account_id = OLD.account_id AND hour = substr(OLD.created_at, 1, 13)
      AND model = OLD.model AND is_subagent = OLD.is_subagent AND row_count <= 0;
END;

CREATE TRIGGER IF NOT EXISTS trg_token_rollup_update
AFTER UPDATE OF peer_id, account_id, model, is_subagent, input_tokens, cache_read_tokens, cache_write_tokens,
    output_tokens, created_at ON token_deltas
BEGIN
    UPDATE token_rollup_hourly SET
        input_tokens = input_tokens - OLD.input_tokens,
        cache_read_tokens = cache_read_tokens - OLD.cache_read_tokens,
        cache_write_tokens = cache_write_tokens - OLD.cache_write_tokens,
        output_tokens = output_tokens - OLD.output_tokens,
        row_count = row_count - 1
    WHERE peer_id = OLD.peer_id AND account_id = OLD.account_id AND hour = substr(OLD.created_at, 1, 13)
      AND model = OLD.model AND is_subagent = OLD.is_subagent;
    DELETE FROM token_rollup_hourly
    WHERE peer_id = OLD.peer_id AND account_id = OLD.account_id AND hour = substr(OLD.created_at, 1, 13)
      AND model = OLD.model AND is_subagent = OLD.is_subagent AND row_count <= 0;
    INSERT INTO token_rollup_hourly
        (peer_id, account_id, hour, model, is_subagent,
         input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, row_count)
    VALUES (NEW.peer_id, NEW.account_id, substr(NEW.created_at, 1, 13), NEW.model, NEW.is_subagent,
            NEW.input_tokens, NEW.cache_read_tokens, NEW.cache_write_tokens, NEW.output_tokens, 1)
    ON CONFLICT (peer_id, account_id, hour, model, is_subagent) DO UPDATE SET
        input_tokens = input_tokens + excluded.input_tokens,
        cache_read_tokens = cache_read_tokens + excluded.cache_read_tokens,
        cache_write_tokens = cache_write_tokens + excluded.cache_write_tokens,
        output_tokens = output_tokens + excluded.output_tokens,
        row_count = row_count + 1;
END;

CREATE INDEX IF NOT EXISTS idx_jobs_started ON jobs(started_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_subagents_seen ON subagents(last_seen_at DESC, status);
CREATE INDEX IF NOT EXISTS idx_subagents_running ON subagents(last_seen_at DESC) WHERE status = 'running';
CREATE INDEX IF NOT EXISTS idx_messages_from_to ON messages(from_peer, to_peer, id);
"#;

/// The rollup triggers a v26+ database must have; a same-version open refuses a database that lacks one, because the
/// rollup would drift from `token_deltas` without it.
const TOKEN_ROLLUP_TRIGGERS: [&str; 3] = ["trg_token_rollup_insert", "trg_token_rollup_delete", "trg_token_rollup_update"];

/// Fill `token_rollup_hourly` from every `token_deltas` row. Runs once, inside the migration transaction that creates
/// the table (so no insert can fall between the fill and the triggers). One pass with an upsert into the small rollup
/// keeps memory flat (about 7 MB peak, against about 110 MB for a GROUP BY sort): on the 845k-row live copy it took
/// 0.5 s with a warm page cache and 3.3 s cold.
const TOKEN_ROLLUP_BACKFILL_SQL: &str = "
INSERT INTO token_rollup_hourly
    (peer_id, account_id, hour, model, is_subagent,
     input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, row_count)
SELECT peer_id, account_id, substr(created_at, 1, 13), model, is_subagent,
       input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, 1
FROM token_deltas WHERE true
ON CONFLICT (peer_id, account_id, hour, model, is_subagent) DO UPDATE SET
    input_tokens = input_tokens + excluded.input_tokens,
    cache_read_tokens = cache_read_tokens + excluded.cache_read_tokens,
    cache_write_tokens = cache_write_tokens + excluded.cache_write_tokens,
    output_tokens = output_tokens + excluded.output_tokens,
    row_count = row_count + 1";

// v30 (#1285): SQLite-enforced pool mode guards preventing even paused pre-v30 binaries with
// open DB connections from inserting legacy `"sparks"` tickets/allocations while `pools_active='1'`,
// or inserting counted `<pool>:<N>` tickets while `pools_active!='1'`.
// Uses `CASE WHEN json_valid(...)` so tests exercising malformed `resources_json` resilience do
// not abort inside `json_each`.
const POOL_MODE_TRIGGERS_SQL: &str = r#"
CREATE TRIGGER IF NOT EXISTS trg_pools_mode_block_legacy_alloc
BEFORE INSERT ON resource_allocations
WHEN NEW.resource = 'sparks'
  AND EXISTS (SELECT 1 FROM schema_meta WHERE key = 'pools_active' AND value = '1')
BEGIN
    SELECT RAISE(ABORT, 'pools_active=1 forbids legacy sparks allocation');
END;

CREATE TRIGGER IF NOT EXISTS trg_pools_mode_block_legacy_ticket
BEFORE INSERT ON resource_tickets
WHEN CASE WHEN json_valid(NEW.resources_json)
          THEN EXISTS (SELECT 1 FROM json_each(NEW.resources_json) WHERE value = 'sparks')
          ELSE 0 END
  AND EXISTS (SELECT 1 FROM schema_meta WHERE key = 'pools_active' AND value = '1')
BEGIN
    SELECT RAISE(ABORT, 'pools_active=1 forbids legacy sparks ticket');
END;

CREATE TRIGGER IF NOT EXISTS trg_pools_mode_block_pool_ticket
BEFORE INSERT ON resource_tickets
WHEN CASE WHEN json_valid(NEW.resources_json)
          THEN EXISTS (SELECT 1 FROM json_each(NEW.resources_json) WHERE value LIKE '%:%')
          ELSE 0 END
  AND NOT EXISTS (SELECT 1 FROM schema_meta WHERE key = 'pools_active' AND value = '1')
BEGIN
    SELECT RAISE(ABORT, 'pools_active=0 forbids counted pool ticket');
END;
"#;

const POOL_MODE_TRIGGERS: [&str; 3] = [
    "trg_pools_mode_block_legacy_alloc",
    "trg_pools_mode_block_legacy_ticket",
    "trg_pools_mode_block_pool_ticket",
];

// Version-marker protection under the forward-only additive rule: blocks older binaries from
// downgrading schema_meta('version') via INSERT OR REPLACE or UPDATE. Because pre-guard v23
// binaries execute CREATE/ALTER in autocommit before writing schema_meta.version, these triggers
// protect the version marker only; retire pre-guard binaries before any destructive drop.
const VERSION_GUARD_TRIGGERS_SQL: &str = r#"
CREATE TRIGGER IF NOT EXISTS trg_schema_meta_no_downgrade_insert
BEFORE INSERT ON schema_meta
WHEN NEW.key = 'version'
  AND EXISTS (
      SELECT 1 FROM schema_meta
      WHERE key = 'version'
        AND CAST(value AS INTEGER) > CAST(NEW.value AS INTEGER)
  )
BEGIN
    SELECT RAISE(ABORT, 'peerswarm schema downgrade refused (forward-only DB)');
END;

CREATE TRIGGER IF NOT EXISTS trg_schema_meta_no_downgrade_update
BEFORE UPDATE ON schema_meta
WHEN NEW.key = 'version'
  AND EXISTS (
      SELECT 1 FROM schema_meta
      WHERE key = 'version'
        AND CAST(value AS INTEGER) > CAST(NEW.value AS INTEGER)
  )
BEGIN
    SELECT RAISE(ABORT, 'peerswarm schema downgrade refused (forward-only DB)');
END;
"#;

fn parse_target_schema_version(version: &str) -> u64 {
    version
        .parse::<u64>()
        .expect("SCHEMA_VERSION must be a valid unsigned integer")
}

fn read_schema_version(conn: &Connection) -> Result<Option<u64>> {
    let has_meta: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta')",
            [],
            |r| r.get(0),
        )
        .context("failed checking schema_meta table existence")?;
    if !has_meta {
        return Ok(None);
    }
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'version'",
            [],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .context("corrupt database schema version in schema_meta (non-text value); refusing to open (forward-only DB)")?;
    match raw {
        None => Ok(None),
        Some(v) => {
            let parsed = v.parse::<u64>().map_err(|_| {
                anyhow::anyhow!(
                    "corrupt database schema version {v:?} in schema_meta; expected unsigned integer (forward-only DB)"
                )
            })?;
            Ok(Some(parsed))
        }
    }
}

fn declared_table_names() -> Vec<&'static str> {
    let mut tables = Vec::new();
    for sql in [
        SCHEMA_SQL,
        crate::github_intake::SCHEMA,
        crate::github_inbox::SCHEMA,
        crate::colab::SCHEMA,
        crate::watch::SCHEMA,
        TRAILING_SCHEMA_SQL,
        TOKEN_ROLLUP_SQL,
    ] {
        for line in sql.lines() {
            if let Some(rest) = line.trim().strip_prefix("CREATE TABLE IF NOT EXISTS ") {
                if let Some(name) = rest
                    .split(|c: char| c.is_whitespace() || c == '(')
                    .find(|s| !s.is_empty())
                {
                    if !tables.contains(&name) {
                        tables.push(name);
                    }
                }
            }
        }
    }
    tables
}

fn verify_same_version_schema(conn: &Connection, target_version: &str) -> Result<()> {
    let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table'")?;
    let existing_tables: HashSet<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    for table in declared_table_names() {
        if !existing_tables.contains(&table.to_ascii_lowercase()) {
            bail!(
                "database schema v{target_version} is missing expected table '{table}'; refusing to skip migration (bump SCHEMA_VERSION for schema changes)"
            );
        }
    }
    let mut table_cols: HashMap<&str, HashSet<String>> = HashMap::new();
    for &(table, column, _) in ENSURED_COLUMNS {
        let cols = match table_cols.get(table) {
            Some(c) => c,
            None => {
                let mut col_stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
                let names: HashSet<String> = col_stmt
                    .query_map([], |r| r.get::<_, String>(1))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .into_iter()
                    .map(|s| s.to_ascii_lowercase())
                    .collect();
                table_cols.insert(table, names);
                table_cols.get(table).expect("just inserted")
            }
        };
        if !cols.contains(&column.to_ascii_lowercase()) {
            bail!(
                "database schema v{target_version} is missing expected column '{table}.{column}'; refusing to skip migration (bump SCHEMA_VERSION for schema changes)"
            );
        }
    }
    for trigger in TOKEN_ROLLUP_TRIGGERS {
        let present: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = ?1)",
            params![trigger],
            |r| r.get(0),
        )?;
        if !present {
            bail!(
                "database schema v{target_version} is missing expected trigger '{trigger}'; refusing to open (the token rollup would drift)"
            );
        }
    }
    for trigger in POOL_MODE_TRIGGERS {
        let present: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'trigger' AND name = ?1)",
            params![trigger],
            |r| r.get(0),
        )?;
        if !present {
            bail!(
                "database schema v{target_version} is missing expected trigger '{trigger}'; refusing to open (pool mode guard missing)"
            );
        }
    }
    crate::github_intake::verify_receipt_schema(conn)?;
    Ok(())
}

/// Apply connection-local pragmas only (zero DB header writes or exclusive locks).
fn apply_connection_pragmas(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;
         PRAGMA temp_store = MEMORY;
         PRAGMA journal_size_limit = 67108864;",
    )?;
    Ok(())
}

/// Enable persistent WAL mode on fresh or migrating databases only (never on the same-version fast path).
fn ensure_wal_journal_mode(conn: &Connection) -> Result<()> {
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        conn.execute_batch("PRAGMA journal_mode = WAL;")?;
    }
    Ok(())
}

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

fn run_schema_migrations(conn: &Connection) -> Result<()> {
    conn.execute_batch(SCHEMA_SQL)?;
    conn.execute_batch(crate::github_intake::SCHEMA)?;
    crate::github_intake::verify_receipt_schema(conn)?;
    conn.execute_batch(crate::github_inbox::SCHEMA)?;
    conn.execute_batch(crate::colab::SCHEMA)?;
    conn.execute_batch(crate::watch::SCHEMA)?;
    for &(table, column, col_def) in ENSURED_COLUMNS {
        ensure_column(conn, table, column, col_def)?;
    }
    // Only open reviews still reliably hold the request in the legacy summary.
    // A completed review may already contain the verdict instead.
    {
        let mut stmt = conn.prepare(
            "SELECT id, summary FROM reviews
             WHERE request_summary IS NULL AND status IN ('pending', 'in_progress')",
        )?;
        let requests = stmt
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (id, summary) in requests {
            let (_, request) = crate::review::split_unverified_target_note(&summary);
            conn.execute(
                "UPDATE reviews SET request_summary = ?1 WHERE id = ?2",
                params![request, id],
            )?;
        }
    }
    conn.execute_batch("CREATE INDEX IF NOT EXISTS idx_items_gh_issue ON items(gh_issue_number);
        CREATE INDEX IF NOT EXISTS idx_items_gh_pr ON items(gh_pr_number);
        CREATE INDEX IF NOT EXISTS idx_merges_gh_pr ON merges(gh_pr_number);")?;
    conn.execute_batch(TRAILING_SCHEMA_SQL)?;
    let had_rollup: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'token_rollup_hourly')",
        [],
        |r| r.get(0),
    )?;
    conn.execute_batch(TOKEN_ROLLUP_SQL)?;
    if !had_rollup {
        conn.execute(TOKEN_ROLLUP_BACKFILL_SQL, [])?;
    }
    conn.execute_batch(POOL_MODE_TRIGGERS_SQL)?;
    conn.execute(
        "INSERT OR IGNORE INTO schema_meta(key, value) VALUES ('pools_active', '0')",
        [],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO schema_meta(key, value) VALUES ('v30_migrated_at', ?1)",
        params![crate::models::now_iso()],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO schema_meta(key, value) VALUES ('v30_migrated_ticks', ?1)",
        params![crate::proc_util::current_boot_ticks().to_string()],
    )?;
    if let Some(boot_id) = crate::proc_util::current_boot_id() {
        conn.execute(
            "INSERT OR IGNORE INTO schema_meta(key, value) VALUES ('v30_migrated_boot_id', ?1)",
            params![boot_id],
        )?;
    }
    conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL)?;
    Ok(())
}

pub fn open_db(path: &Path) -> Result<Connection> {
    open_db_for_version(path, SCHEMA_VERSION)
}

pub(crate) fn open_db_for_version(path: &Path, target_version: &str) -> Result<Connection> {
    open_db_for_version_with_busy_timeout(path, target_version, DEFAULT_SQLITE_BUSY_TIMEOUT)
}

fn open_db_for_version_with_busy_timeout(
    path: &Path,
    target_version: &str,
    open_busy_timeout: Duration,
) -> Result<Connection> {
    // Review #178 `[I2]`: enforce test-only DB path confinement BEFORE creating any parent
    // directory or opening SQLite so low-level `open_db` callers cannot bypass isolation.
    crate::config::ensure_test_db_path_is_isolated(path)?;
    ensure_not_worker_for_db_path(path)?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed creating DB directory {}", parent.display()))?;
    }
    let mut conn = Connection::open(path)
        .with_context(|| format!("failed opening sqlite DB {}", path.display()))?;
    conn.busy_timeout(open_busy_timeout)?;

    let expected_ver = parse_target_schema_version(target_version);
    if let Some(db_ver) = read_schema_version(&conn)? {
        if db_ver > expected_ver {
            bail!(
                "database schema v{db_ver} is newer than this peerswarm binary (v{expected_ver}); upgrade peerswarm (forward-only DB)"
            );
        }
        // Same-version opens perform no DDL or writes. A version bump takes
        // the migration path below and installs the non-downgrade triggers.
        if db_ver == expected_ver {
            verify_same_version_schema(&conn, target_version)?;
            apply_connection_pragmas(&conn)?;
            if expected_ver >= 30 {
                let has_ticks: bool = conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM schema_meta WHERE key = 'v30_migrated_ticks' AND TRIM(value) != '')",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or(false);
                if !has_ticks {
                    conn.execute(
                        "INSERT OR IGNORE INTO schema_meta(key, value) VALUES ('v30_migrated_ticks', ?1)",
                        params![crate::proc_util::current_boot_ticks().to_string()],
                    )?;
                }
                if let Some(boot_id) = crate::proc_util::current_boot_id() {
                    let has_boot_id: bool = conn
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM schema_meta WHERE key = 'v30_migrated_boot_id' AND TRIM(value) != '')",
                            [],
                            |r| r.get(0),
                        )
                        .unwrap_or(false);
                    if !has_boot_id {
                        conn.execute(
                            "INSERT OR IGNORE INTO schema_meta(key, value) VALUES ('v30_migrated_boot_id', ?1)",
                            params![boot_id],
                        )?;
                    }
                }
            }
            return Ok(conn);
        }
    }

    ensure_wal_journal_mode(&conn)?;
    apply_connection_pragmas(&conn)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    match read_schema_version(&tx)? {
        Some(db_ver) if db_ver > expected_ver => {
            bail!(
                "database schema v{db_ver} is newer than this peerswarm binary (v{expected_ver}); upgrade peerswarm (forward-only DB)"
            );
        }
        Some(db_ver) if db_ver == expected_ver => {
            verify_same_version_schema(&tx, target_version)?;
            drop(tx);
            return Ok(conn);
        }
        _ => {}
    }
    run_schema_migrations(&tx)?;
    tx.execute(
        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', ?1)",
        params![target_version],
    )?;
    tx.commit()?;
    Ok(conn)
}

pub fn open_workspace_db(ws: &Workspace) -> Result<Connection> {
    open_workspace_db_with_busy_cap(ws, DEFAULT_SQLITE_BUSY_TIMEOUT)
}

/// Open the workspace database while clamping SQLite's `busy_timeout` during open/migration/peer-sync
/// to `DEFAULT_SQLITE_BUSY_TIMEOUT.min(max_busy)` so callers with a tight deadline never stall 15s
/// inside SQLite on a single open attempt. Restores [`DEFAULT_SQLITE_BUSY_TIMEOUT`] before returning.
pub fn open_workspace_db_with_busy_cap(ws: &Workspace, max_busy: Duration) -> Result<Connection> {
    crate::config::ensure_test_workspace_paths_isolated(
        &ws.repo_root,
        &ws.state_dir,
        &ws.work_dir,
        &ws.db_path,
    )?;
    ws.ensure_coordinator("open workspace database")?;
    let clamped = DEFAULT_SQLITE_BUSY_TIMEOUT.min(max_busy);
    let conn = open_db_for_version_with_busy_timeout(&ws.db_path, SCHEMA_VERSION, clamped)?;
    sync_configured_peers(&conn, ws)?;
    if clamped != DEFAULT_SQLITE_BUSY_TIMEOUT {
        conn.busy_timeout(DEFAULT_SQLITE_BUSY_TIMEOUT)?;
    }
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
    conn.busy_timeout(DEFAULT_SQLITE_BUSY_TIMEOUT)?;
    let expected_ver = parse_target_schema_version(SCHEMA_VERSION);
    if let Some(db_ver) = read_schema_version(&conn)? {
        if db_ver > expected_ver {
            bail!(
                "database schema v{db_ver} is newer than this peerswarm binary (v{expected_ver}); upgrade peerswarm (forward-only DB)"
            );
        }
    }
    Ok(conn)
}

fn configured_peers_in_sync(conn: &Connection, ws: &Workspace) -> Result<bool> {
    for (id, peer) in &ws.config.peers {
        let role = if id == &ws.config.project.master {
            "master"
        } else {
            "coordinator"
        };
        let target = ws.tmux_target_for(id);
        let accounts = peer.effective_accounts();

        let peer_row: Option<(String, String, Option<String>, Option<String>, Option<String>)> = conn
            .query_row(
                "SELECT vendor, role, tmux_target, session_id, active_account_id
                 FROM peers WHERE id = ?1",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;
        let Some((db_vendor, db_role, db_target, db_session_id, db_active_acc)) = peer_row else {
            return Ok(false);
        };
        if db_vendor != peer.vendor
            || db_role != role
            || db_target.as_deref() != Some(target.as_str())
        {
            return Ok(false);
        }
        if db_session_id.is_none() && peer.session_id.is_some() {
            return Ok(false);
        }

        let mut stmt = conn.prepare(
            "SELECT account_id, plan_usd, is_active FROM accounts WHERE peer_id = ?1",
        )?;
        let db_accounts: Vec<(String, f64, i64)> = stmt
            .query_map(params![id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        if !peer.accounts.is_empty()
            && !peer.accounts.iter().any(|a| a.id == "default")
            && db_accounts.iter().any(|(aid, _, _)| aid == "default")
        {
            return Ok(false);
        }

        for acc in &accounts {
            let expected_plan = acc.plan_usd.or(peer.plan_usd).unwrap_or(0.0);
            let Some((_, db_plan, _)) = db_accounts.iter().find(|(aid, _, _)| aid == &acc.id)
            else {
                return Ok(false);
            };
            if *db_plan != expected_plan {
                return Ok(false);
            }
        }

        let mut active_id: Option<&str> = None;
        for (aid, _, is_active) in &db_accounts {
            if *is_active == 1 {
                if active_id.is_some() {
                    return Ok(false);
                }
                active_id = Some(aid.as_str());
            } else if *is_active != 0 {
                return Ok(false);
            }
        }
        let Some(chosen) = active_id else {
            return Ok(false);
        };
        if !accounts.iter().any(|cfg| cfg.id == chosen) {
            return Ok(false);
        }
        if db_active_acc.as_deref() != Some(chosen) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub fn sync_configured_peers(conn: &Connection, ws: &Workspace) -> Result<()> {
    // Fast read-only path: when peers and accounts already match peerswarm.toml, skip all writes
    // so read-heavy callers (dashboard snapshots, resource status/exec, mail wait) take zero
    // write locks on open.
    if configured_peers_in_sync(conn, ws)? {
        return Ok(());
    }
    let tx = if conn.is_autocommit() {
        Some(rusqlite::Transaction::new_unchecked(
            conn,
            TransactionBehavior::Immediate,
        )?)
    } else {
        None
    };
    let db_conn: &Connection = match tx.as_ref() {
        Some(t) => t,
        None => conn,
    };
    if configured_peers_in_sync(db_conn, ws)? {
        return Ok(());
    }
    sync_configured_peers_writes(db_conn, ws)?;
    if let Some(t) = tx {
        t.commit()?;
    }
    Ok(())
}

fn sync_configured_peers_writes(conn: &Connection, ws: &Workspace) -> Result<()> {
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

        // Migrate and remove stale synthetic "default" account if real named accounts were added later,
        // preserving quota readings, empirical spend/token history, and observed/paid metadata.
        if !peer.accounts.is_empty() && !peer.accounts.iter().any(|a| a.id == "default") {
            #[allow(clippy::type_complexity)]
            let default_row: Option<(
                i64,
                Option<f64>,
                Option<String>,
                Option<f64>,
                Option<String>,
                Option<f64>,
                Option<f64>,
                i64,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
            )> = conn
                .query_row(
                    "SELECT is_active, five_hour_remaining_pct, five_hour_resets_at,
                            weekly_remaining_pct, weekly_resets_at, secondary_pool_remaining_pct,
                            credits_balance, exhausted, exhausted_at, last_checked_at,
                            last_switched_at, source, raw_note
                     FROM accounts WHERE peer_id = ?1 AND account_id = 'default'",
                    params![id],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                            r.get(8)?,
                            r.get(9)?,
                            r.get(10)?,
                            r.get(11)?,
                            r.get(12)?,
                        ))
                    },
                )
                .optional()?;
            if let Some((
                def_active,
                def_5h,
                def_5h_reset,
                def_weekly,
                def_weekly_reset,
                def_sec_pool,
                def_credits,
                def_exhausted,
                def_exhausted_at,
                def_last_checked,
                def_last_switched,
                def_source,
                def_raw_note,
            )) = default_row
            {
                let has_data = def_5h.is_some()
                    || def_weekly.is_some()
                    || def_credits.is_some()
                    || def_last_checked.is_some()
                    || def_raw_note.is_some();
                let target_id = def_raw_note
                    .as_deref()
                    .and_then(|note| {
                        peer.accounts
                            .iter()
                            .find(|a| crate::usage::account_label_matches_account_id(note, &a.id))
                            .map(|a| a.id.clone())
                    })
                    .unwrap_or_else(|| default_acc_id.clone());
                let target_empty: bool = conn
                    .query_row(
                        "SELECT last_checked_at IS NULL AND weekly_remaining_pct IS NULL AND five_hour_remaining_pct IS NULL
                         FROM accounts WHERE peer_id = ?1 AND account_id = ?2",
                        params![id, target_id],
                        |r| r.get::<_, i64>(0),
                    )
                    .optional()?
                    .unwrap_or(0)
                    != 0;
                if has_data && target_empty {
                    conn.execute(
                        "UPDATE accounts
                         SET is_active = CASE WHEN ?3 != 0 THEN 1 ELSE is_active END,
                             five_hour_remaining_pct = ?4,
                             five_hour_resets_at = ?5,
                             weekly_remaining_pct = ?6,
                             weekly_resets_at = ?7,
                             secondary_pool_remaining_pct = ?8,
                             credits_balance = ?9,
                             exhausted = ?10,
                             exhausted_at = ?11,
                             last_checked_at = ?12,
                             last_switched_at = ?13,
                             source = ?14,
                             raw_note = ?15
                         WHERE peer_id = ?1 AND account_id = ?2",
                        params![
                            id,
                            target_id,
                            def_active,
                            def_5h,
                            def_5h_reset,
                            def_weekly,
                            def_weekly_reset,
                            def_sec_pool,
                            def_credits,
                            def_exhausted,
                            def_exhausted_at,
                            def_last_checked,
                            def_last_switched,
                            def_source,
                            def_raw_note,
                        ],
                    )?;
                    let _ = conn.execute(
                        "UPDATE usage_snapshots SET account_id = ?2 WHERE peer_id = ?1 AND account_id = 'default'",
                        params![id, target_id],
                    );
                    let _ = conn.execute(
                        "UPDATE token_deltas SET account_id = ?2 WHERE peer_id = ?1 AND account_id = 'default'",
                        params![id, target_id],
                    );
                    let _ = conn.execute(
                        "UPDATE token_cursors SET account_id = ?2 WHERE peer_id = ?1 AND account_id = 'default'",
                        params![id, target_id],
                    );
                    for (old_k, new_k) in [
                        (format!("paid.{id}.default"), format!("paid.{id}.{target_id}")),
                        (
                            format!("usage.paid.v1:{}", serde_json::json!([id, "default"])),
                            format!("usage.paid.v1:{}", serde_json::json!([id, &target_id])),
                        ),
                        (
                            format!("usage.observed.{id}.default.weekly"),
                            format!("usage.observed.{id}.{target_id}.weekly"),
                        ),
                        (
                            format!("usage.observed.{id}.default.five_hour"),
                            format!("usage.observed.{id}.{target_id}.five_hour"),
                        ),
                        (
                            format!("usage.observed.{id}.default.credits"),
                            format!("usage.observed.{id}.{target_id}.credits"),
                        ),
                        (
                            format!("usage.observed.v1:{}", serde_json::json!([id, "default", "weekly"])),
                            format!("usage.observed.v1:{}", serde_json::json!([id, &target_id, "weekly"])),
                        ),
                        (
                            format!("usage.observed.v1:{}", serde_json::json!([id, "default", "five_hour"])),
                            format!("usage.observed.v1:{}", serde_json::json!([id, &target_id, "five_hour"])),
                        ),
                        (
                            format!("usage.observed.v1:{}", serde_json::json!([id, "default", "credits"])),
                            format!("usage.observed.v1:{}", serde_json::json!([id, &target_id, "credits"])),
                        ),
                        (
                            format!("budget.notice_reset_track.{id}.default"),
                            format!("budget.notice_reset_track.{id}.{target_id}"),
                        ),
                    ] {
                        if let Some(val) = get_meta(conn, &old_k) {
                            if get_meta(conn, &new_k).is_none() {
                                let _ = set_meta(conn, &new_k, &val);
                            }
                            let _ = delete_meta(conn, &old_k);
                        }
                    }
                }
                conn.execute(
                    "DELETE FROM accounts WHERE peer_id = ?1 AND account_id = 'default'",
                    params![id],
                )?;
            }
        }

        // Normalize both account pointers in one short write transaction. A
        // concurrent account switch must not be undone by this configuring
        // connection reading an old selection and writing it back later.
        // A caller may already own a transaction (e.g. synchronizing changed
        // configuration atomically). Use that transaction without starting or
        // committing a nested one.
        let tx = if conn.is_autocommit() {
            Some(rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?)
        } else {
            None
        };
        let db_conn = tx.as_deref().unwrap_or(conn);
        let active_valid: Option<String> = db_conn
            .query_row(
                "SELECT account_id FROM accounts WHERE peer_id = ?1 AND is_active = 1 LIMIT 1",
                params![id],
                |r| r.get(0),
            )
            .optional()?
            .filter(|a| accounts.iter().any(|cfg| &cfg.id == a));

        let chosen = active_valid.unwrap_or(default_acc_id);
        db_conn.execute(
            "UPDATE accounts SET is_active = CASE WHEN account_id = ?2 THEN 1 ELSE 0 END WHERE peer_id = ?1",
            params![id, chosen],
        )?;
        db_conn.execute(
            "UPDATE peers SET active_account_id = ?1 WHERE id = ?2",
            params![chosen, id],
        )?;
        if let Some(tx) = tx {
            tx.commit()?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod configured_account_transaction_tests {
    use super::*;

    fn selected(conn: &Connection) -> (String, String) {
        let from_accounts = conn.query_row(
            "SELECT account_id FROM accounts WHERE peer_id='claude' AND is_active=1",
            [], |r| r.get(0),
        ).unwrap();
        let from_peer = conn.query_row(
            "SELECT active_account_id FROM peers WHERE id='claude'",
            [], |r| r.get(0),
        ).unwrap();
        (from_accounts, from_peer)
    }

    #[test]
    fn configured_account_sync_respects_caller_immediate_transaction() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(root.join("peerswarm.state/work")).unwrap();
        std::fs::write(root.join("peerswarm.toml"), r#"
[project]
name = "account-tx-test"
master = "claude"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
accounts = [{ id = "one", plan_usd = 100.0 }, { id = "two", plan_usd = 200.0 }]
"#).unwrap();
        let ws = Workspace::load_from_root(root).unwrap();
        let conn = open_db(&ws.db_path).unwrap();
        let observer = Connection::open(&ws.db_path).unwrap();
        let first = ("one".to_string(), "one".to_string());
        let second = ("two".to_string(), "two".to_string());

        // Fresh initialization inside a caller-owned transaction must not
        // create a nested transaction or commit the caller's changes.
        let tx = rusqlite::Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).unwrap();
        sync_configured_peers(&tx, &ws).unwrap();
        assert!(!conn.is_autocommit());
        assert_eq!(selected(&conn), first);
        let seen: i64 = observer.query_row("SELECT COUNT(*) FROM peers", [], |r| r.get(0)).unwrap();
        assert_eq!(seen, 0);
        tx.rollback().unwrap();
        let rows: (i64,i64) = conn.query_row(
            "SELECT (SELECT COUNT(*) FROM peers),(SELECT COUNT(*) FROM accounts)",
            [], |r| Ok((r.get(0)?,r.get(1)?)),
        ).unwrap();
        assert_eq!(rows,(0,0));

        // Ordinary autocommit callers still publish the pair.
        sync_configured_peers(&conn, &ws).unwrap();
        assert!(conn.is_autocommit());
        assert_eq!(selected(&observer), first);

        // Changed configuration/state in another caller-owned transaction:
        // repair the peer pointer to agree with the selected account, but do
        // not prematurely commit it. Exercise both rollback and commit.
        for commit in [false, true] {
            let tx = rusqlite::Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).unwrap();
            tx.execute("UPDATE accounts SET is_active=(account_id='two') WHERE peer_id='claude'", []).unwrap();
            sync_configured_peers(&tx, &ws).unwrap();
            assert!(!conn.is_autocommit());
            assert_eq!(selected(&conn), second);
            assert_eq!(selected(&observer), first);
            if commit {
                tx.commit().unwrap();
                assert_eq!(selected(&observer), second);
            } else {
                tx.rollback().unwrap();
                assert_eq!(selected(&observer), first);
            }
        }
    }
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

/// The `WHERE … ORDER BY …` tail of one `/api/history` page (#543) of `table`: rows whose `status` is one of
/// `statuses` and whose `(updated_at, id)` is below `before`, newest first by that pair, at most `limit`. `alias` is
/// the outer query's alias of `table` with its dot (or ""). The page is picked by id first, so SQLite sorts only the
/// keys, not whole rows (bodies included), and reads whole rows for the page alone. Text compares bytewise in SQLite as
/// in Rust, so the pages are those the old in-memory filter made.
pub fn history_page_sql(
    table: &str,
    alias: &str,
    statuses: &[&str],
    before: Option<(&str, i64)>,
    limit: usize,
) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value;
    let mut vals: Vec<Value> = statuses.iter().map(|s| Value::Text(s.to_string())).collect();
    let marks = (1..=statuses.len()).map(|n| format!("?{n}")).collect::<Vec<_>>().join(", ");
    let mut page = format!("SELECT id FROM {table} WHERE status IN ({marks})");
    if let Some((at, id)) = before {
        page.push_str(&format!(" AND (updated_at, id) < (?{}, ?{})", vals.len() + 1, vals.len() + 2));
        vals.push(Value::Text(at.to_string()));
        vals.push(Value::Integer(id));
    }
    page.push_str(&format!(" ORDER BY updated_at DESC, id DESC LIMIT ?{}", vals.len() + 1));
    vals.push(Value::Integer(i64::try_from(limit).unwrap_or(i64::MAX)));
    (format!("WHERE {alias}id IN ({page}) ORDER BY {alias}updated_at DESC, {alias}id DESC"), vals)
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

#[cfg(test)]
mod forward_only_guard_tests {
    use super::*;
    use std::process::Command;

    fn schema_cookie(conn: &Connection) -> i64 {
        conn.query_row("PRAGMA schema_version", [], |r| r.get(0)).unwrap()
    }

    fn data_version(conn: &Connection) -> i64 {
        conn.query_row("PRAGMA data_version", [], |r| r.get(0)).unwrap()
    }

    fn object_exists(conn: &Connection, kind: &str, name: &str) -> bool {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = ?1 AND name = ?2)",
            params![kind, name],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn column_exists(conn: &Connection, table: &str, col: &str) -> bool {
        let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})")).unwrap();
        let cols: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .filter_map(|r| r.ok())
            .collect();
        cols.iter().any(|c| c.eq_ignore_ascii_case(col))
    }

    #[test]
    fn same_version_open_runs_zero_ddl_and_zero_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("same_ver.db");
        {
            let conn = open_db(&path).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
            // Drop an index created by run_schema_migrations and attach sentinel triggers
            // that abort ANY insert/update on schema_meta.
            conn.execute_batch(
                "DROP INDEX idx_messages_send_group;
                 CREATE TRIGGER fail_meta_insert BEFORE INSERT ON schema_meta
                 BEGIN SELECT RAISE(ABORT, 'unexpected schema_meta insert on same-version open'); END;
                 CREATE TRIGGER fail_meta_update BEFORE UPDATE ON schema_meta
                 BEGIN SELECT RAISE(ABORT, 'unexpected schema_meta update on same-version open'); END;",
            )
            .unwrap();
        }

        let observer = Connection::open(&path).unwrap();
        let schema_before = schema_cookie(&observer);
        let data_before = data_version(&observer);

        // Hold an active BEGIN IMMEDIATE write lock on another connection to prove
        // same-version open_db never even attempts a write lock or DDL.
        let mut lock_holder = Connection::open(&path).unwrap();
        let tx = lock_holder
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();

        let reopened = open_db(&path).unwrap();
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some(SCHEMA_VERSION));
        drop(reopened);
        drop(tx);
        drop(lock_holder);

        assert_eq!(
            schema_cookie(&observer),
            schema_before,
            "same-version open_db must not bump PRAGMA schema_version"
        );
        assert_eq!(
            data_version(&observer),
            data_before,
            "same-version open_db must not commit any write transaction"
        );
        assert!(
            !object_exists(&observer, "index", "idx_messages_send_group"),
            "same-version open_db must not execute DDL"
        );
    }

    #[test]
    fn same_version_delete_mode_open_stays_write_free_and_keeps_delete_mode() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("same_ver_delete.db");
        {
            let conn = open_db(&path).unwrap();
            let mode: String = conn
                .query_row("PRAGMA journal_mode = DELETE;", [], |r| r.get(0))
                .unwrap();
            assert_eq!(mode.to_ascii_lowercase(), "delete");
            conn.execute_batch(
                "DROP INDEX idx_messages_send_group;
                 CREATE TRIGGER fail_meta_insert BEFORE INSERT ON schema_meta
                 BEGIN SELECT RAISE(ABORT, 'unexpected schema_meta insert on DELETE-mode open'); END;
                 CREATE TRIGGER fail_meta_update BEFORE UPDATE ON schema_meta
                 BEGIN SELECT RAISE(ABORT, 'unexpected schema_meta update on DELETE-mode open'); END;",
            )
            .unwrap();
        }

        let observer = Connection::open(&path).unwrap();
        let schema_before = schema_cookie(&observer);
        let data_before = data_version(&observer);

        // Hold an active BEGIN IMMEDIATE (RESERVED) lock in DELETE journal mode.
        // Converting DELETE -> WAL or writing would require an EXCLUSIVE lock and fail.
        let mut lock_holder = Connection::open(&path).unwrap();
        let tx = lock_holder
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();

        let reopened = open_db(&path).unwrap();
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some(SCHEMA_VERSION));
        let reopened_mode: String = reopened
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            reopened_mode.to_ascii_lowercase(),
            "delete",
            "same-version open_db must not convert DELETE journal mode to WAL"
        );
        let fk_on: i64 = reopened
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fk_on, 1, "connection-local pragmas must still be applied");
        drop(reopened);
        drop(tx);
        drop(lock_holder);

        let mode_after: String = observer
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode_after.to_ascii_lowercase(), "delete");
        assert_eq!(schema_cookie(&observer), schema_before);
        assert_eq!(data_version(&observer), data_before);
        assert!(!object_exists(&observer, "index", "idx_messages_send_group"));
    }

    #[test]
    fn upgrading_triggerless_v23_fixture_to_v24_installs_triggers_atomically() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("triggerless_v23.db");
        {
            let conn = open_db_for_version(&path, "23").unwrap();
            conn.execute(
                "INSERT INTO items (title, created_at, updated_at) VALUES ('live-v23-row', '2026-12-02T00:00:00Z', '2026-12-02T00:00:00Z')",
                [],
            )
            .unwrap();
            // Reproduce a pre-guard complete v23 DB without either downgrade trigger.
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;",
            )
            .unwrap();
        }

        // Staying on v23 runs zero DDL/writes (triggers stay absent until the first version bump).
        {
            let conn = open_db_for_version(&path, "23").unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("23"));
            assert!(!object_exists(&conn, "trigger", "trg_schema_meta_no_downgrade_insert"));
            assert!(!object_exists(&conn, "trigger", "trg_schema_meta_no_downgrade_update"));
            // Inject a failure on the v24 version write to prove upgrade atomicity.
            conn.execute_batch(
                "CREATE TRIGGER fail_v24_bump BEFORE INSERT ON schema_meta
                 WHEN NEW.key = 'version' AND NEW.value = '24'
                 BEGIN SELECT RAISE(ABORT, 'injected v24 failure'); END;",
            )
            .unwrap();
        }

        assert!(open_db_for_version(&path, "24").is_err());
        {
            let raw = Connection::open(&path).unwrap();
            assert_eq!(get_meta(&raw, "version").as_deref(), Some("23"));
            assert!(!object_exists(&raw, "trigger", "trg_schema_meta_no_downgrade_insert"));
            assert!(!object_exists(&raw, "trigger", "trg_schema_meta_no_downgrade_update"));
            raw.execute_batch("DROP TRIGGER fail_v24_bump;").unwrap();
        }

        // First version bump (v23 -> v24) installs both triggers atomically and preserves data.
        let upgraded = open_db_for_version(&path, "24").unwrap();
        assert_eq!(get_meta(&upgraded, "version").as_deref(), Some("24"));
        assert!(object_exists(&upgraded, "trigger", "trg_schema_meta_no_downgrade_insert"));
        assert!(object_exists(&upgraded, "trigger", "trg_schema_meta_no_downgrade_update"));
        let title: String = upgraded
            .query_row("SELECT title FROM items LIMIT 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "live-v23-row");

        // Simulated pre-guard v23 version write is now refused by the installed trigger.
        let err = upgraded
            .execute(
                "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', '23')",
                [],
            )
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("schema downgrade refused"),
            "expected downgrade refusal after v23->v24 trigger install, got: {err}"
        );
        assert_eq!(get_meta(&upgraded, "version").as_deref(), Some("24"));
    }

    #[test]
    fn same_version_partial_db_missing_column_or_table_refuses_to_skip() {
        // Subcase A: v23 DB missing an expected ensured column -> refused, never silently skipped.
        let tmp = tempfile::tempdir().unwrap();
        let col_db = tmp.path().join("partial_col.db");
        {
            let conn = open_db(&col_db).unwrap();
            conn.execute(
                "INSERT INTO items (title, created_at, updated_at) VALUES ('made-up-item', '2026-12-02T00:00:00Z', '2026-12-02T00:00:00Z')",
                [],
            )
            .unwrap();
            conn.execute_batch("ALTER TABLE reviews DROP COLUMN ocr_tokens;").unwrap();
        }
        let err = open_db(&col_db).unwrap_err().to_string();
        assert!(
            err.contains("missing expected column 'reviews.ocr_tokens'"),
            "unexpected error for partial v23 missing column: {err}"
        );

        // Subcase B: v23 DB missing an expected table -> refused, never silently skipped.
        for tbl in [
            "budget_notice_state",
            "llm_utility_usage",
            "openrouter_hourly_snapshots",
        ] {
            let tbl_db = tmp.path().join(format!("partial_tbl_{tbl}.db"));
            {
                let conn = open_db(&tbl_db).unwrap();
                conn.execute_batch(&format!("DROP TABLE {tbl};")).unwrap();
            }
            let err = open_db(&tbl_db).unwrap_err().to_string();
            assert!(
                err.contains(&format!("missing expected table '{tbl}'")),
                "unexpected error for partial v23 missing table {tbl}: {err}"
            );
        }
    }

    #[test]
    fn lower_version_open_runs_migration_atomically() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("v22.db");
        {
            let conn = open_db(&path).unwrap();
            conn.execute(
                "INSERT INTO items (title, created_at, updated_at) VALUES ('preserve-me', '2026-12-02T00:00:00Z', '2026-12-02T00:00:00Z')",
                [],
            )
            .unwrap();
            // Simulate a pre-guard v22 DB missing a table, a column, and the guard triggers.
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 DROP TABLE budget_notice_state;
                 ALTER TABLE reviews DROP COLUMN ocr_tokens;
                 UPDATE schema_meta SET value = '22' WHERE key = 'version';",
            )
            .unwrap();
            // Inject a failure on the version bump to verify rollback atomicity.
            conn.execute_batch(
                &format!("CREATE TRIGGER fail_version_bump BEFORE INSERT ON schema_meta
                 WHEN NEW.key = 'version' AND NEW.value = '{SCHEMA_VERSION}'
                 BEGIN SELECT RAISE(ABORT, 'injected migration failure'); END;"),
            )
            .unwrap();
        }

        // Injected failure must roll back the entire migration atomically.
        assert!(open_db(&path).is_err());
        {
            let raw = Connection::open(&path).unwrap();
            assert_eq!(get_meta(&raw, "version").as_deref(), Some("22"));
            assert!(!object_exists(&raw, "table", "budget_notice_state"));
            assert!(!column_exists(&raw, "reviews", "ocr_tokens"));
            assert!(!object_exists(&raw, "trigger", "trg_schema_meta_no_downgrade_insert"));
            raw.execute_batch("DROP TRIGGER fail_version_bump;").unwrap();
        }

        // Now open_db migrates cleanly v22 -> this version.
        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        assert!(object_exists(&conn, "table", "budget_notice_state"));
        assert!(column_exists(&conn, "reviews", "ocr_tokens"));
        assert!(object_exists(&conn, "trigger", "trg_schema_meta_no_downgrade_insert"));
        assert!(object_exists(&conn, "trigger", "trg_schema_meta_no_downgrade_update"));
        let title: String = conn
            .query_row("SELECT title FROM items LIMIT 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(title, "preserve-me");
    }

    #[test]
    fn higher_version_open_fails_closed_without_mutation() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("future_v99.db");
        {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE future_sentinel (val TEXT NOT NULL);
                 INSERT INTO future_sentinel(val) VALUES ('keep-future-row');
                 UPDATE schema_meta SET value = '99' WHERE key = 'version';",
            )
            .unwrap();
        }

        let observer = Connection::open(&path).unwrap();
        let schema_before = schema_cookie(&observer);
        let data_before = data_version(&observer);

        let err = open_db(&path).unwrap_err().to_string();
        assert!(
            err.contains(&format!("database schema v99 is newer than this peerswarm binary (v{SCHEMA_VERSION})"))
                && err.contains("forward-only DB"),
            "unexpected higher-version error: {err}"
        );

        assert_eq!(get_meta(&observer, "version").as_deref(), Some("99"));
        let val: String = observer
            .query_row("SELECT val FROM future_sentinel LIMIT 1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val, "keep-future-row");
        assert_eq!(schema_cookie(&observer), schema_before);
        assert_eq!(data_version(&observer), data_before);
    }

    #[test]
    fn non_downgrade_triggers_block_old_binary_writes_and_allow_sqlite3_readonly() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("trigger_guard.db");
        let conn = open_db(&path).unwrap();
        // A version newer than this binary's, so the bump below is always a forward one.
        let next = (parse_target_schema_version(SCHEMA_VERSION) + 1).to_string();

        // Forward upgrade to SCHEMA_VERSION + 1 succeeds.
        conn.execute(
            "UPDATE schema_meta SET value = ?1 WHERE key = 'version'",
            params![next],
        )
        .unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(next.as_str()));

        // Exact legacy v23 statement (INSERT OR REPLACE) must fail with SQLITE_ABORT.
        let err_insert = conn
            .execute(
                "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('version', '23')",
                [],
            )
            .unwrap_err()
            .to_string();
        assert!(
            err_insert.contains("schema downgrade refused"),
            "expected downgrade refusal on INSERT OR REPLACE, got: {err_insert}"
        );
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(next.as_str()));

        // Direct UPDATE downgrade must also fail with SQLITE_ABORT.
        let err_update = conn
            .execute(
                "UPDATE schema_meta SET value = '23' WHERE key = 'version'",
                [],
            )
            .unwrap_err()
            .to_string();
        assert!(
            err_update.contains("schema downgrade refused"),
            "expected downgrade refusal on UPDATE, got: {err_update}"
        );
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(next.as_str()));

        // Non-version keys in schema_meta remain freely writable.
        set_meta(&conn, "other_counter", "10").unwrap();
        set_meta(&conn, "other_counter", "2").unwrap();
        assert_eq!(get_meta(&conn, "other_counter").as_deref(), Some("2"));
        drop(conn);

        // Bundled SQLite read-only inspection must always work (no external sqlite3 CLI dependency).
        let ro = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("SQLITE_OPEN_READ_ONLY connection must succeed");
        let check: String = ro
            .query_row("PRAGMA quick_check", [], |r| r.get(0))
            .expect("PRAGMA quick_check on read-only connection");
        assert_eq!(check, "ok");
        assert_eq!(get_meta(&ro, "version").as_deref(), Some(next.as_str()));
        drop(ro);

        // Opportunistic external CLI smoke check when `sqlite3` happens to be installed.
        if Command::new("sqlite3")
            .arg("--version")
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
        {
            let out = Command::new("sqlite3")
                .arg("-readonly")
                .arg(&path)
                .arg("PRAGMA quick_check; SELECT value FROM schema_meta WHERE key='version';")
                .output()
                .expect("sqlite3 CLI invocation");
            assert!(
                out.status.success(),
                "sqlite3 -readonly failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let stdout = String::from_utf8_lossy(&out.stdout);
            let lines: Vec<&str> = stdout.lines().collect();
            assert_eq!(lines, vec!["ok", next.as_str()]);
        }
    }

    #[test]
    fn corrupt_schema_version_fails_closed() {
        for bad in ["abc", "", "-1", "23.5", "23 "] {
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path().join("corrupt.db");
            {
                let raw = Connection::open(&path).unwrap();
                raw.execute_batch(
                    "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);",
                )
                .unwrap();
                raw.execute(
                    "INSERT INTO schema_meta(key, value) VALUES ('version', ?1)",
                    params![bad],
                )
                .unwrap();
            }
            let err = open_db(&path).unwrap_err().to_string();
            assert!(
                err.contains("corrupt database schema version"),
                "expected corrupt version error for {bad:?}, got: {err}"
            );
        }

        // BLOB value in schema_meta.version must also fail closed.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("corrupt_blob.db");
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(
                "CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO schema_meta(key, value) VALUES ('version', X'deadbeef');",
            )
            .unwrap();
        }
        let err = open_db(&path).unwrap_err().to_string();
        assert!(
            err.contains("corrupt database schema version"),
            "expected corrupt version error for BLOB, got: {err}"
        );
    }
}

#[cfg(test)]
mod exact_review_scope_migration_tests {
    use super::*;

    // An isolated synthetic v24 fixture; remove only v25's review column and version.
    // No production DB copy or live schema access. The already guarded v24 case follows the normal migration; the triggerless
    // fixture also checks migration installs the central guard atomically.
    fn fake_v24(conn: &Connection, guarded: bool) {
        conn.execute_batch(
            "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
             DROP TRIGGER trg_schema_meta_no_downgrade_update;
             ALTER TABLE reviews DROP COLUMN base_sha;
             UPDATE schema_meta SET value='24' WHERE key='version';",
        ).unwrap();
        if guarded {
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
        }
    }

    #[test]
    fn exact_review_scope_v25_waits_for_writer_before_schema_migration() {
        use std::sync::mpsc;
        use std::thread;

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("test.db");
        let conn = open_db(&path).unwrap();
        fake_v24(&conn, true);
        let writer = rusqlite::Transaction::new_unchecked(
            &conn, TransactionBehavior::Immediate,
        ).unwrap();
        writer.execute(
            "INSERT OR REPLACE INTO schema_meta(key,value) VALUES ('test_writer','24')",
            [],
        ).unwrap();

        let (started_tx, started_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            result_tx.send(open_db(&path).map(|_| ())).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let early_result = result_rx.recv_timeout(Duration::from_millis(250));
        writer.commit().unwrap();
        assert!(matches!(early_result, Err(mpsc::RecvTimeoutError::Timeout)),
            "central migration should wait for the active writer: {early_result:?}");
        result_rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        worker.join().unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        assert_eq!(get_meta(&conn, "test_writer").as_deref(), Some("24"));
        assert!(conn.prepare("SELECT base_sha FROM reviews").is_ok());
    }

    #[test]
    fn exact_review_scope_v25_migrates_atomically_and_preserves_old_rows() {
        for guarded in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("test.db");
            let conn = open_db(&path).unwrap();
            fake_v24(&conn, guarded);
            conn.execute_batch(&format!(
                "INSERT INTO reviews (author_peer, reviewer_peer, head_sha, created_at, updated_at)
                   VALUES ('agy', 'codex', 'legacy-head', 't', 't');
                 CREATE TRIGGER reject_test_migration BEFORE INSERT ON schema_meta
                   WHEN NEW.key='version' AND NEW.value='{SCHEMA_VERSION}'
                   BEGIN SELECT RAISE(ABORT, 'injected migration failure'); END;",
            )).unwrap();
            drop(conn);
            assert!(open_db(&path).is_err());
            let conn = Connection::open(&path).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("24"));
            assert!(conn.prepare("SELECT base_sha FROM reviews").is_err());
            conn.execute_batch("DROP TRIGGER reject_test_migration;").unwrap();
            drop(conn);

            let conn = open_db(&path).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
            let row = crate::review::get_review(&conn, 1).unwrap();
            assert!(row.base_sha.is_none());
            assert_eq!(row.head_sha.as_deref(), Some("legacy-head"));
            drop(conn);
            assert!(crate::review::get_review(&open_db(&path).unwrap(), 1).unwrap().base_sha.is_none());
        }
    }

    #[test]
    fn exact_review_scope_v25_rejects_missing_base_column() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("test.db");
        let conn = open_db(&path).unwrap();
        conn.execute_batch("ALTER TABLE reviews DROP COLUMN base_sha;").unwrap();
        drop(conn);
        assert!(open_db(&path).unwrap_err().to_string().contains("missing expected column 'reviews.base_sha'"));
    }
}

#[cfg(test)]
mod token_rollup_migration_tests {
    //! #531 (v26): the rollup table, its triggers and four read indexes arrive in one migration transaction, filled
    //! once from the existing `token_deltas` rows. Window sums against raw rows are tested in `usage::token_rollup_tests`.
    use super::*;

    const V26_OBJECTS: [(&str, &str); 8] = [
        ("table", "token_rollup_hourly"),
        ("trigger", "trg_token_rollup_insert"),
        ("trigger", "trg_token_rollup_delete"),
        ("trigger", "trg_token_rollup_update"),
        ("index", "idx_jobs_started"),
        ("index", "idx_subagents_seen"),
        ("index", "idx_subagents_running"),
        ("index", "idx_messages_from_to"),
    ];

    fn object_exists(conn: &Connection, kind: &str, name: &str) -> bool {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = ?1 AND name = ?2)",
            params![kind, name],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn insert_rows(conn: &Connection, n: i64, offset: i64) {
        for i in offset..offset + n {
            conn.execute(
                "INSERT INTO token_deltas (peer_id, account_id, model, is_subagent, input_tokens, cache_read_tokens,
                                           cache_write_tokens, output_tokens, created_at)
                 VALUES (?1, 'acc', ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    ["claude", "codex", "agy"][(i % 3) as usize],
                    ["opus", ""][(i % 2) as usize],
                    i % 4 / 3,
                    i * 11,
                    i * 101,
                    i % 13,
                    i * 3,
                    format!("2026-12-{:02}T{:02}:{:02}:{:02}.{:03}Z", 1 + i % 9, i % 24, i % 60, (i * 7) % 60, i % 1000),
                ],
            )
            .unwrap();
        }
    }

    fn rollup_matches_raw(conn: &Connection) -> bool {
        let diff: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM (
                     SELECT * FROM (SELECT peer_id, account_id, substr(created_at, 1, 13), model, is_subagent,
                                           SUM(input_tokens), SUM(cache_read_tokens), SUM(cache_write_tokens),
                                           SUM(output_tokens), COUNT(*)
                                    FROM token_deltas GROUP BY 1, 2, 3, 4, 5)
                     EXCEPT SELECT * FROM token_rollup_hourly
                     UNION ALL
                     SELECT * FROM (SELECT * FROM token_rollup_hourly
                                    EXCEPT SELECT peer_id, account_id, substr(created_at, 1, 13), model, is_subagent,
                                                  SUM(input_tokens), SUM(cache_read_tokens), SUM(cache_write_tokens),
                                                  SUM(output_tokens), COUNT(*)
                                           FROM token_deltas GROUP BY 1, 2, 3, 4, 5))",
                [],
                |r| r.get(0),
            )
            .unwrap();
        diff == 0
    }

    /// Turn a fresh database back into v25: no rollup, no rollup triggers, no v26 indexes. With `keep_rollup`, the
    /// rollup table and its triggers stay (a later migration must not fill it a second time).
    fn fake_v25(conn: &Connection, keep_rollup: bool) {
        conn.execute_batch(
            "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
             DROP TRIGGER trg_schema_meta_no_downgrade_update;
             DROP INDEX idx_jobs_started;
             DROP INDEX idx_subagents_seen;
             DROP INDEX idx_subagents_running;
             DROP INDEX idx_messages_from_to;
             UPDATE schema_meta SET value = '25' WHERE key = 'version';",
        )
        .unwrap();
        if !keep_rollup {
            conn.execute_batch(
                "DROP TRIGGER trg_token_rollup_insert;
                 DROP TRIGGER trg_token_rollup_delete;
                 DROP TRIGGER trg_token_rollup_update;
                 DROP TABLE token_rollup_hourly;",
            )
            .unwrap();
        }
        conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
    }

    #[test]
    fn v26_migration_fills_the_rollup_from_existing_rows_and_adds_the_indexes() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("v25.db");
        let conn = open_db(&path).unwrap();
        insert_rows(&conn, 400, 0);
        fake_v25(&conn, false);
        // v25 writers keep adding rows with no trigger.
        insert_rows(&conn, 300, 400);
        for (kind, name) in V26_OBJECTS {
            assert!(!object_exists(&conn, kind, name), "{kind} {name} should be gone in the v25 fixture");
        }
        drop(conn);

        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        for (kind, name) in V26_OBJECTS {
            assert!(object_exists(&conn, kind, name), "{kind} {name} missing after the v26 migration");
        }
        let rolled: i64 = conn.query_row("SELECT SUM(row_count) FROM token_rollup_hourly", [], |r| r.get(0)).unwrap();
        assert_eq!(rolled, 700);
        assert!(rollup_matches_raw(&conn));
        insert_rows(&conn, 50, 700);
        assert!(rollup_matches_raw(&conn));
    }

    #[test]
    fn a_later_migration_does_not_fill_an_existing_rollup_twice() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("again.db");
        let conn = open_db(&path).unwrap();
        insert_rows(&conn, 200, 0);
        fake_v25(&conn, true);
        drop(conn);
        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        let rolled: i64 = conn.query_row("SELECT SUM(row_count) FROM token_rollup_hourly", [], |r| r.get(0)).unwrap();
        assert_eq!(rolled, 200);
        assert!(rollup_matches_raw(&conn));
    }

    #[test]
    fn a_failed_v26_migration_leaves_no_rollup_behind() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("fail.db");
        let conn = open_db(&path).unwrap();
        insert_rows(&conn, 100, 0);
        fake_v25(&conn, false);
        conn.execute_batch(&format!(
            "CREATE TRIGGER reject_test_migration BEFORE INSERT ON schema_meta
               WHEN NEW.key = 'version' AND NEW.value = '{SCHEMA_VERSION}'
               BEGIN SELECT RAISE(ABORT, 'injected migration failure'); END;"
        ))
        .unwrap();
        drop(conn);
        assert!(open_db(&path).is_err());
        let conn = Connection::open(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some("25"));
        for (kind, name) in V26_OBJECTS {
            assert!(!object_exists(&conn, kind, name), "{kind} {name} survived a rolled-back migration");
        }
        conn.execute_batch("DROP TRIGGER reject_test_migration;").unwrap();
        drop(conn);
        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        assert!(rollup_matches_raw(&conn));
    }

    #[test]
    fn same_version_open_refuses_a_missing_rollup_trigger() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("notrigger.db");
        let conn = open_db(&path).unwrap();
        conn.execute_batch("DROP TRIGGER trg_token_rollup_update;").unwrap();
        drop(conn);
        let err = open_db(&path).unwrap_err().to_string();
        assert!(err.contains("missing expected trigger 'trg_token_rollup_update'"), "{err}");
    }

    fn ticket_upgrade_workspace() -> (tempfile::TempDir, Workspace) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("repo");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("peerswarm.toml"),
            r#"
[project]
name = "ticket-upgrade-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"

[resources]
order = ["gpu1"]

[resources.definitions.gpu1]
capacity = 1
"#,
        )
        .unwrap();
        let ws = Workspace::discover(Some(&root)).unwrap();
        (tmp, ws)
    }

    #[test]
    fn v29_migration_preserves_legacy_backfill_policy() {
        let (_tmp, ws) = ticket_upgrade_workspace();
        let path = ws.db_path.clone();
        {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 ALTER TABLE resource_tickets DROP COLUMN no_backfill;
                 UPDATE schema_meta SET value = '28' WHERE key = 'version';",
            )
            .unwrap();
            let pid = std::process::id() as i64;
            let ticks = crate::proc_util::read_proc_stat(pid).unwrap().start_ticks;
            conn.execute(
                r#"INSERT INTO resource_tickets (resources_json, state, pid, pid_start_ticks, created_at)
                   VALUES ('["gpu1"]', 'queued', ?1, ?2, CURRENT_TIMESTAMP)"#,
                params![pid, ticks],
            )
            .unwrap();
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
        }
        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        let disabled: bool = conn
            .query_row("SELECT no_backfill FROM resource_tickets", [], |r| r.get(0))
            .unwrap();
        assert!(!disabled);
        drop(conn);
        let mut reopened = open_db(&path).unwrap();
        let status = crate::resource::resource_status(&ws, &mut reopened).unwrap();
        let queue = &status.resources.iter().find(|r| r.name == "gpu1").unwrap().queued;
        assert_eq!(queue.len(), 1);
        assert!(!queue[0].no_backfill);
    }

    #[test]
    fn v28_migration_adds_resource_tickets_fence_reason_to_v27_db() {
        let (_tmp, ws) = ticket_upgrade_workspace();
        let path = ws.db_path.clone();

        // Build a genuine v27 database: schema_meta.version = '27', resource_tickets has NO
        // `fence_reason` column, and an existing held ticket row is already present.
        let pid = std::process::id() as i64;
        let ticks = crate::proc_util::read_proc_stat(pid)
            .map(|s| s.start_ticks)
            .unwrap_or(1);
        let seq: i64 = {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 ALTER TABLE resource_tickets DROP COLUMN fence_reason;
                 UPDATE schema_meta SET value = '27' WHERE key = 'version';",
            )
            .unwrap();
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();

            let has_fence_reason = {
                let mut stmt = conn.prepare("PRAGMA table_info(resource_tickets)").unwrap();
                let found = stmt
                    .query_map([], |r| r.get::<_, String>(1))
                    .unwrap()
                    .filter_map(|r| r.ok())
                    .any(|c| c.eq_ignore_ascii_case("fence_reason"));
                found
            };
            assert!(
                !has_fence_reason,
                "v27 fixture must not have resource_tickets.fence_reason"
            );
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("27"));

            conn.execute(
                "INSERT INTO resource_tickets (
                    resources_json, exclusive, is_gate, state, pid, pid_start_ticks,
                    owner, command, created_at, granted_at
                 ) VALUES ('[\"gpu1\"]', 0, 0, 'held', ?1, ?2, 'agy', 'existing-v27-job', '2026-12-15T00:00:00Z', '2026-12-15T00:00:00Z')",
                params![pid, ticks],
            )
            .unwrap();
            let seq = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (?1, 'gpu1', 0)",
                params![seq],
            )
            .unwrap();
            seq
        };

        // Reopening must migrate cleanly from v27 through the v28 fence_reason change.
        let mut conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));

        let has_fence_reason = {
            let mut stmt = conn.prepare("PRAGMA table_info(resource_tickets)").unwrap();
            let found = stmt
                .query_map([], |r| r.get::<_, String>(1))
                .unwrap()
                .filter_map(|r| r.ok())
                .any(|c| c.eq_ignore_ascii_case("fence_reason"));
            found
        };
        assert!(
            has_fence_reason,
            "v28 migration must add resource_tickets.fence_reason"
        );

        let migrated_fence_reason: Option<String> = conn
            .query_row(
                "SELECT fence_reason FROM resource_tickets WHERE seq = ?1",
                params![seq],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            migrated_fence_reason, None,
            "existing v27 held row must have NULL fence_reason after migration"
        );

        // `resource status` must read the migrated DB and existing held ticket cleanly.
        let status = crate::resource::resource_status(&ws, &mut conn).unwrap();
        let gpu1 = status
            .resources
            .iter()
            .find(|r| r.name == "gpu1")
            .expect("gpu1 resource entry");
        assert_eq!(gpu1.held_slots, 1);
        assert_eq!(gpu1.holders.len(), 1);
        assert_eq!(gpu1.holders[0].seq, seq);
        assert_eq!(gpu1.holders[0].owner, "agy");
        assert_eq!(gpu1.holders[0].fence_reason, None);
        drop(conn);

        // Subsequent same-version open must pass verify_same_version_schema cleanly.
        let reopened = open_db(&path).unwrap();
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some(SCHEMA_VERSION));
    }

    #[test]
    fn review_request_summary_v31_only_recovers_open_requests() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("test.db");
        let conn = open_db(&path).unwrap();
        conn.execute_batch(
            "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
             DROP TRIGGER trg_schema_meta_no_downgrade_update;
             ALTER TABLE reviews DROP COLUMN request_summary;
             UPDATE schema_meta SET value = '30' WHERE key = 'version';
             INSERT INTO reviews(id, author_peer, reviewer_peer, status, summary, created_at, updated_at)
             VALUES (1, 'a', 'b', 'pending', 'First question', '', ''),
                    (2, 'a', 'b', 'in_progress', 'Target not verified: offline; fetch before reviewing.' || char(10) || char(10) || 'Second question', '', ''),
                    (3, 'a', 'b', 'approved', 'Verdict', '', '');",
        ).unwrap();
        drop(conn);

        let conn = open_db(&path).unwrap();
        let review = |id| crate::review::get_review(&conn, id).unwrap();
        assert_eq!(review(1).request_summary.as_deref(), Some("First question"));
        assert_eq!(review(2).request_summary.as_deref(), Some("\nSecond question"));
        assert_eq!(review(3).request_summary, None);
        assert_eq!(review(3).summary, "Verdict");
    }

    #[test]
    fn v31_to_v32_migration_adds_github_inbox_v2_tables_and_preserves_legacy_intake() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("v31.db");
        {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 DROP TABLE github_agent_posts;
                 DROP TABLE github_inbox_pending;
                 DROP TABLE github_inbox;
                 DROP TABLE github_inbox_rules;
                 INSERT INTO gh_intake_poll(repo, feed, last_attempt, last_error)
                 VALUES ('demo/project', 'issues', '2026-12-30T00:00:00Z', '');
                 UPDATE schema_meta SET value = '31' WHERE key = 'version';",
            )
            .unwrap();
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("31"));
        }

        // Reopening migrates cleanly 31 -> 32, creates all 4 tables, keeps legacy gh_intake* intact.
        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        for table in [
            "github_inbox",
            "github_inbox_pending",
            "github_inbox_rules",
            "github_agent_posts",
        ] {
            let exists: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
                    params![table],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(exists, "v32 migration must create table '{table}'");
        }
        let legacy_rows: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM gh_intake_poll WHERE repo = 'demo/project'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(legacy_rows, 1, "legacy gh_intake_poll row must stay intact");
        drop(conn);

        // Subsequent same-version open must pass verify_same_version_schema cleanly.
        let reopened = open_db(&path).unwrap();
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some(SCHEMA_VERSION));
    }

    #[test]
    fn v32_to_v33_migration_adds_resource_partial_releases() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("v32.db");
        {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 DROP TABLE resource_partial_releases;
                 INSERT INTO resource_tickets (resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, created_at)
                 VALUES ('[\"build\",\"ostrich\"]', '[\"build\",\"ostrich\"]', 'held', 42, 100, 'grok', 'test', '2026-12-31T00:00:00Z');
                 INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'build', 0), (1, 'ostrich', 0);
                 UPDATE schema_meta SET value = '32' WHERE key = 'version';",
            )
            .unwrap();
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("32"));
        }

        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'resource_partial_releases')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(exists, "v33 migration must create table 'resource_partial_releases'");
        let allocs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM resource_allocations WHERE ticket_seq = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(allocs, 2, "existing v32 allocations must survive v33 migration");
        drop(conn);

        assert!(
            open_db_for_version(&path, "32").is_err(),
            "v32 binary must refuse v33 database"
        );
        let reopened = open_db(&path).unwrap();
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some(SCHEMA_VERSION));
    }

    #[test]
    fn v34_to_v35_job_wip_slots() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("v34.db");
        let conn = open_db(&path).unwrap();
        conn.execute_batch(
            "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
             DROP TRIGGER trg_schema_meta_no_downgrade_update;
             DROP TABLE job_wip_slots;
             INSERT INTO jobs(name, unit_name, workdir, command, log_path, exit_file, started_at)
             VALUES ('test', 'u.service', '.', 'true', '', '', '2027-01-01T00:00:00Z');
             UPDATE schema_meta SET value='34' WHERE key='version';",
        ).unwrap();
        conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
        drop(conn);

        let conn = open_db(&path).unwrap();
        let register = |unit: &str, slots: &[&str]| {
            let values: Vec<_> = slots.iter().map(|s| s.to_string()).collect();
            crate::jobs::register_wip(&conn, 1, unit, &values, Some(Path::new("/builds/wip")))
        };
        register("u.service", &["old", "inst/new"]).unwrap();
        register("u.service", &["inst/new", "inst/new-abcdef01"]).unwrap();
        assert!(register("u.service", &["extra", "../bad"]).is_err());
        assert!(register("wrong.service", &["unrelated"]).is_err());
        for bad in ["/a/../b", "/a/./b", "/bad\0", "/bad\r", "/bad\n", "relative"] {
            assert!(crate::jobs::register_wip(
                &conn, 1, "u.service", &["bad".into()], Some(Path::new(bad)),
            ).is_err());
        }
        conn.execute("UPDATE jobs SET host='seed-a'", []).unwrap();
        assert!(register("u.service", &["wrong-host"]).is_err());
        conn.execute("UPDATE jobs SET status='completed', host='local'", []).unwrap();
        assert!(register("u.service", &["late"]).is_err());
        let count = |sql| conn.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
        assert_eq!(count("SELECT count(*) FROM job_wip_slots"), 3);
        assert_eq!(count("SELECT count(*) FROM job_wip_slots WHERE instance='inst'"), 2);
        conn.execute("DELETE FROM jobs", []).unwrap();
        assert_eq!(count("SELECT count(*) FROM job_wip_slots"), 0);
        drop(conn);
        assert!(open_db_for_version(&path, "34").is_err());
    }

    #[test]
    fn v33_to_v34_migration_adds_pool_prefer_and_allow_columns() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("v33.db");
        {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 ALTER TABLE resource_tickets DROP COLUMN pool_prefer_json;
                 ALTER TABLE resource_tickets DROP COLUMN pool_allow_json;
                 INSERT INTO resource_tickets (resources_json, granted_resources_json, state, pid, pid_start_ticks, owner, command, created_at)
                 VALUES ('[\"ostrich\"]', '[\"ostrich\"]', 'held', 42, 100, 'grok', 'test', '2027-01-01T00:00:00Z');
                 INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (1, 'ostrich', 0);
                 UPDATE schema_meta SET value = '33' WHERE key = 'version';",
            )
            .unwrap();
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("33"));
        }

        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        let cols: Vec<String> = {
            let mut stmt = conn.prepare("PRAGMA table_info(resource_tickets)").unwrap();
            stmt.query_map([], |r| r.get::<_, String>(1))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        assert!(
            cols.iter().any(|c| c == "pool_prefer_json"),
            "v34 migration must add resource_tickets.pool_prefer_json"
        );
        assert!(
            cols.iter().any(|c| c == "pool_allow_json"),
            "v34 migration must add resource_tickets.pool_allow_json"
        );
        let (prefer, allow): (Option<String>, Option<String>) = conn
            .query_row(
                "SELECT pool_prefer_json, pool_allow_json FROM resource_tickets WHERE seq = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert!(prefer.is_none());
        assert!(allow.is_none());
        let allocs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM resource_allocations WHERE ticket_seq = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(allocs, 1, "existing v33 allocations must survive v34 migration");
        drop(conn);

        assert!(
            open_db_for_version(&path, "33").is_err(),
            "v33 binary must refuse v34 database"
        );
        let reopened = open_db(&path).unwrap();
        assert_eq!(get_meta(&reopened, "version").as_deref(), Some(SCHEMA_VERSION));
    }

    #[test]
    fn v30_to_v31_to_v32_migration_succeeds_cleanly() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("v30.db");
        {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 DROP TABLE github_agent_posts;
                 DROP TABLE github_inbox_pending;
                 DROP TABLE github_inbox;
                 DROP TABLE github_inbox_rules;
                 ALTER TABLE reviews DROP COLUMN request_summary;
                 INSERT INTO reviews(id, author_peer, reviewer_peer, status, summary, created_at, updated_at)
                 VALUES (10, 'agy', 'claude', 'pending', 'Please review v32', '', '');
                 UPDATE schema_meta SET value = '30' WHERE key = 'version';",
            )
            .unwrap();
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("30"));
        }

        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        assert_eq!(
            crate::review::get_review(&conn, 10).unwrap().request_summary.as_deref(),
            Some("Please review v32")
        );
        let has_inbox: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'github_inbox')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(has_inbox);
    }

    #[test]
    fn v30_migration_adds_pool_schema_metadata_and_triggers_and_enforces_mode_guards() {
        let (_tmp, ws) = ticket_upgrade_workspace();
        let path = ws.db_path.clone();

        // Build a v29 database without v30's column, table, metadata keys, or triggers.
        {
            let conn = open_db(&path).unwrap();
            conn.execute_batch(
                "DROP TRIGGER trg_schema_meta_no_downgrade_insert;
                 DROP TRIGGER trg_schema_meta_no_downgrade_update;
                 DROP TRIGGER trg_pools_mode_block_legacy_alloc;
                 DROP TRIGGER trg_pools_mode_block_legacy_ticket;
                 DROP TRIGGER trg_pools_mode_block_pool_ticket;
                 DROP TABLE resource_drains;
                 ALTER TABLE resource_tickets DROP COLUMN granted_resources_json;
                 DELETE FROM schema_meta WHERE key IN ('pools_active', 'v30_migrated_at', 'v30_migrated_ticks', 'v30_migrated_boot_id');
                 UPDATE schema_meta SET value = '29' WHERE key = 'version';",
            )
            .unwrap();
            conn.execute_batch(VERSION_GUARD_TRIGGERS_SQL).unwrap();
            assert_eq!(get_meta(&conn, "version").as_deref(), Some("29"));
        }

        // Reopen: migrates cleanly v29 -> v30 with pools_active='0' and v30_migrated_at populated.
        let conn = open_db(&path).unwrap();
        assert_eq!(get_meta(&conn, "version").as_deref(), Some(SCHEMA_VERSION));
        assert_eq!(get_meta(&conn, "pools_active").as_deref(), Some("0"));
        assert!(
            get_meta(&conn, "v30_migrated_at")
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            "v30 migration must seed schema_meta('v30_migrated_at')"
        );
        assert!(
            get_meta(&conn, "v30_migrated_ticks")
                .as_deref()
                .and_then(|s| s.parse::<i64>().ok())
                .is_some_and(|t| t > 0),
            "v30 migration must seed positive schema_meta('v30_migrated_ticks')"
        );
        if let Some(expected_boot_id) = crate::proc_util::current_boot_id() {
            assert_eq!(
                get_meta(&conn, "v30_migrated_boot_id").as_deref(),
                Some(expected_boot_id.as_str()),
                "v30 migration must seed schema_meta('v30_migrated_boot_id')"
            );
        }
        assert!(object_exists(&conn, "table", "resource_drains"));
        let has_granted_col = {
            let mut stmt = conn.prepare("PRAGMA table_info(resource_tickets)").unwrap();
            let found = stmt
                .query_map([], |r| r.get::<_, String>(1))
                .unwrap()
                .filter_map(|r| r.ok())
                .any(|c| c.eq_ignore_ascii_case("granted_resources_json"));
            found
        };
        assert!(has_granted_col, "v30 migration must add resource_tickets.granted_resources_json");
        for trg in POOL_MODE_TRIGGERS {
            assert!(
                object_exists(&conn, "trigger", trg),
                "v30 migration must create trigger {trg}"
            );
        }

        // In legacy mode (pools_active='0'): counted pool tickets MUST be aborted by SQLite trigger,
        // while legacy 'sparks' tickets/allocations remain allowed.
        let err_pool_in_legacy = conn
            .execute(
                "INSERT INTO resource_tickets (resources_json, state, pid, pid_start_ticks, created_at)
                 VALUES ('[\"gpu:1\"]', 'queued', 1, 1, '2026-12-25T00:00:00Z')",
                [],
            )
            .unwrap_err()
            .to_string();
        assert!(
            err_pool_in_legacy.contains("pools_active=0 forbids counted pool ticket"),
            "unexpected error: {err_pool_in_legacy}"
        );

        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, created_at)
             VALUES (10, '[\"sparks\"]', 'held', 1, 1, '2026-12-25T00:00:00Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (10, 'sparks', 0)",
            [],
        )
        .unwrap();
        conn.execute("DELETE FROM resource_allocations WHERE ticket_seq = 10", [])
            .unwrap();
        conn.execute("DELETE FROM resource_tickets WHERE seq = 10", [])
            .unwrap();

        // Flip pools_active='1': raw SQL INSERT of legacy 'sparks' ticket OR allocation MUST abort
        // (protects even against paused pre-v30 zombie binaries with open DB connections!).
        set_meta(&conn, "pools_active", "1").unwrap();
        let err_legacy_ticket = conn
            .execute(
                "INSERT INTO resource_tickets (resources_json, state, pid, pid_start_ticks, created_at)
                 VALUES ('[\"sparks\"]', 'queued', 1, 1, '2026-12-25T00:00:00Z')",
                [],
            )
            .unwrap_err()
            .to_string();
        assert!(
            err_legacy_ticket.contains("pools_active=1 forbids legacy sparks ticket"),
            "unexpected error: {err_legacy_ticket}"
        );

        // Expanded concrete post-3b legacy bare sparks + counted pool tickets MUST succeed!
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, created_at)
             VALUES (20, '[\"dodo\",\"emu\",\"kiwi\",\"ostrich\"]', 'held', 1, 1, '2026-12-25T00:00:00Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO resource_tickets (seq, resources_json, state, pid, pid_start_ticks, created_at)
             VALUES (21, '[\"gpu:1\",\"sparks:2\"]', 'queued', 1, 1, '2026-12-25T00:00:00Z')",
            [],
        )
        .unwrap();
        let err_legacy_alloc = conn
            .execute(
                "INSERT INTO resource_allocations (ticket_seq, resource, slot_index) VALUES (20, 'sparks', 0)",
                [],
            )
            .unwrap_err()
            .to_string();
        assert!(
            err_legacy_alloc.contains("pools_active=1 forbids legacy sparks allocation"),
            "unexpected error: {err_legacy_alloc}"
        );
    }
}

#[cfg(test)]
mod sqlite_busy_retry_tests {
    use super::*;

    #[test]
    fn sqlite_busy_or_locked_detection_and_backoff_bounds() {
        let busy = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
            Some("database is locked".into()),
        );
        let busy_snapshot = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY_SNAPSHOT),
            None,
        );
        let locked = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_LOCKED),
            Some("database table is locked".into()),
        );
        let constraint = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT),
            None,
        );
        let full = rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_FULL),
            None,
        );

        assert!(is_rusqlite_busy_or_locked(&busy));
        assert!(is_rusqlite_busy_or_locked(&busy_snapshot));
        assert!(is_rusqlite_busy_or_locked(&locked));
        assert!(!is_rusqlite_busy_or_locked(&constraint));
        assert!(!is_rusqlite_busy_or_locked(&full));

        let wrapped_busy: anyhow::Error = Err::<(), _>(busy)
            .context("outer layer")
            .context("top layer")
            .unwrap_err();
        let wrapped_locked: anyhow::Error = Err::<(), _>(locked)
            .context("outer layer")
            .unwrap_err();
        let wrapped_constraint: anyhow::Error = Err::<(), _>(constraint)
            .context("outer layer")
            .unwrap_err();
        let plain_str = anyhow::anyhow!("database is locked");

        assert!(is_sqlite_busy_or_locked(&wrapped_busy));
        assert!(is_sqlite_busy_or_locked(&wrapped_locked));
        assert!(!is_sqlite_busy_or_locked(&wrapped_constraint));
        assert!(!is_sqlite_busy_or_locked(&plain_str));

        for attempt in 0..=20 {
            let d = sqlite_busy_backoff_delay(
                attempt,
                SQLITE_BUSY_RETRY_BASE,
                SQLITE_BUSY_RETRY_MAX,
            );
            assert!(
                d >= SQLITE_BUSY_RETRY_BASE && d <= SQLITE_BUSY_RETRY_MAX,
                "attempt {attempt}: delay {d:?} outside [{:?}, {:?}]",
                SQLITE_BUSY_RETRY_BASE,
                SQLITE_BUSY_RETRY_MAX
            );
        }
    }

    #[test]
    fn open_workspace_db_is_write_free_when_peers_already_in_sync() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join("peerswarm.state/work")).unwrap();
        std::fs::write(
            repo.join("peerswarm.toml"),
            r#"
[project]
name = "sync-ro-test"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-xhigh"
accounts = [{ id = "acc1", plan_usd = 250.0 }, { id = "acc2", plan_usd = 250.0 }]
"#,
        )
        .unwrap();
        let ws = Workspace::load_from_root(repo).unwrap();

        // First open initializes schema and syncs configured peers.
        let first = open_workspace_db(&ws).unwrap();
        let dv_before: i64 = first
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap();

        // Hold an active BEGIN IMMEDIATE write lock on a separate connection.
        // A repeat open_workspace_db must do ZERO writes and return immediately without blocking.
        let mut lock_holder = Connection::open(&ws.db_path).unwrap();
        let tx = lock_holder
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();

        let started = Instant::now();
        let second = open_workspace_db(&ws).unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "repeat open_workspace_db blocked behind active writer: {:?}",
            started.elapsed()
        );
        drop(second);
        drop(tx);
        drop(lock_holder);

        let dv_after: i64 = first
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            dv_after, dv_before,
            "repeat open_workspace_db must not commit any write transaction when peers match config"
        );
    }

    #[test]
    fn retry_sqlite_busy_bounded_with_sleep_respects_stop_flag() {
        let stop = std::sync::Arc::new(AtomicI32::new(0));
        let stop_setter = stop.clone();
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(80));
            stop_setter.store(libc::SIGTERM, Ordering::SeqCst);
        });
        let started = Instant::now();
        let mut attempts = 0u32;
        let err = retry_sqlite_busy_bounded_with_sleep(
            10,
            Duration::from_secs(10),
            Duration::from_secs(2),
            Duration::from_secs(2),
            |dur| sleep_interruptible_flag(dur, &stop),
            || -> Result<()> {
                attempts += 1;
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    Some("database is locked".into()),
                )
                .into())
            },
        )
        .unwrap_err();
        setter.join().unwrap();
        assert!(is_sqlite_busy_or_locked(&err));
        assert_eq!(attempts, 1, "stop flag must abort before sleeping full backoff");
        assert!(
            started.elapsed() < Duration::from_millis(600),
            "interruptible retry sleep took too long: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn busy_timeout_guards_clamp_and_restore() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("guard.db");
        let mut conn = open_db(&path).unwrap();
        assert_eq!(current_busy_timeout(&conn).unwrap(), DEFAULT_SQLITE_BUSY_TIMEOUT);

        {
            let mut g = BusyTimeoutGuard::clamp(&mut conn, Duration::from_millis(350));
            assert_eq!(
                current_busy_timeout(g.conn()).unwrap(),
                Duration::from_millis(350)
            );
        }
        assert_eq!(current_busy_timeout(&conn).unwrap(), DEFAULT_SQLITE_BUSY_TIMEOUT);

        // Must never raise an already-shorter busy_timeout.
        conn.busy_timeout(Duration::from_millis(25)).unwrap();
        {
            let _g = BusyTimeoutRefGuard::clamp(&conn, Duration::from_secs(5));
            assert_eq!(
                current_busy_timeout(&conn).unwrap(),
                Duration::from_millis(25)
            );
        }
        assert_eq!(
            current_busy_timeout(&conn).unwrap(),
            Duration::from_millis(25)
        );

        {
            let _g = BusyTimeoutRefGuard::clamp(&conn, Duration::from_millis(10));
            assert_eq!(
                current_busy_timeout(&conn).unwrap(),
                Duration::from_millis(10)
            );
        }
        assert_eq!(
            current_busy_timeout(&conn).unwrap(),
            Duration::from_millis(25)
        );

        // If reading PRAGMA busy_timeout fails, guards must leave a custom shorter timeout
        // untouched rather than assuming 15s and overwriting it on clamp or Drop.
        {
            let mut g = BusyTimeoutGuard::clamp_with_prior(
                &mut conn,
                Err(anyhow::anyhow!("simulated PRAGMA read failure")),
                Duration::from_secs(1),
            );
            assert_eq!(
                current_busy_timeout(g.conn()).unwrap(),
                Duration::from_millis(25)
            );
        }
        assert_eq!(
            current_busy_timeout(&conn).unwrap(),
            Duration::from_millis(25)
        );
        {
            let _g = BusyTimeoutRefGuard::clamp_with_prior(
                &conn,
                Err(anyhow::anyhow!("simulated PRAGMA read failure")),
                Duration::from_secs(1),
            );
            assert_eq!(
                current_busy_timeout(&conn).unwrap(),
                Duration::from_millis(25)
            );
        }
        assert_eq!(
            current_busy_timeout(&conn).unwrap(),
            Duration::from_millis(25)
        );
    }
}
