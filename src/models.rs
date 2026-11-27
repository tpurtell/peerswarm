use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerRecord {
    pub id: String,
    pub vendor: String,
    pub role: String,
    pub status: String,
    pub breaker_state: String,
    pub breaker_reason: Option<String>,
    pub breaker_tripped_at: Option<String>,
    pub session_id: Option<String>,
    pub tmux_target: Option<String>,
    pub pane_pid: Option<i64>,
    pub waiter_pid: Option<i64>,
    pub waiter_start_ticks: Option<i64>,
    pub last_heartbeat_at: Option<String>,
    pub last_seen_at: Option<String>,
    pub last_nudge_at: Option<String>,
    pub nudge_count: i64,
    pub active_item_id: Option<i64>,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Milestone {
    pub id: i64,
    pub title: String,
    pub description: String,
    pub status: String,
    pub is_active: bool,
    pub due_on: Option<String>,
    pub gh_number: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItem {
    pub id: i64,
    pub title: String,
    pub body: String,
    pub kind: String,
    pub status: String,
    pub priority: String,
    pub tier: String,
    pub milestone_id: Option<i64>,
    pub milestone_title: Option<String>,
    pub parent_id: Option<i64>,
    pub owner_peer: Option<String>,
    pub created_by: String,
    pub branch: Option<String>,
    pub worktree_path: Option<String>,
    pub labels: String,
    pub gh_issue_number: Option<i64>,
    pub gh_pr_number: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItemComment {
    pub id: i64,
    pub item_id: i64,
    pub author: String,
    pub body: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MailMessage {
    pub id: i64,
    pub thread_id: String,
    pub from_peer: String,
    pub to_peer: String,
    pub kind: String,
    pub priority: String,
    pub subject: String,
    pub body: String,
    pub item_id: Option<i64>,
    pub tier_hint: Option<String>,
    pub artifact_path: Option<String>,
    pub created_at: String,
    pub read_at: Option<String>,
    pub acked_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeEntry {
    pub id: i64,
    pub item_id: Option<i64>,
    pub branch: String,
    pub base_branch: String,
    pub head_sha: Option<String>,
    pub submitted_by: String,
    pub claimed_by: Option<String>,
    pub status: String,
    pub summary: String,
    pub note: Option<String>,
    pub gh_pr_number: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceTicket {
    pub seq: i64,
    pub resources: Vec<String>,
    pub exclusive: bool,
    pub is_gate: bool,
    pub state: String,
    pub pid: i64,
    pub pid_start_ticks: i64,
    pub owner: String,
    pub command: String,
    pub max_run_secs: Option<i64>,
    pub stop_grace_secs: i64,
    pub release_by_epoch: Option<f64>,
    pub backfilled_ahead_of: Option<i64>,
    pub enclosing_gate_seq: Option<i64>,
    pub created_at: String,
    pub granted_at: Option<String>,
    pub released_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub id: i64,
    pub rel_path: String,
    pub kind: String,
    pub item_id: Option<i64>,
    pub peer_id: Option<String>,
    pub description: String,
    pub size_bytes: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorktreeRecord {
    pub path: String,
    pub peer_id: String,
    pub task_slug: String,
    pub branch: String,
    pub item_id: Option<i64>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventRecord {
    pub id: i64,
    pub kind: String,
    pub actor: String,
    pub summary: String,
    pub details_json: Option<String>,
    pub created_at: String,
}

pub fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

pub fn now_epoch() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}
