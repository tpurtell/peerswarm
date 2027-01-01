use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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
    #[serde(default)]
    pub active_account_id: Option<String>,
    #[serde(default = "default_desired_stopped")]
    pub desired_state: String,
    #[serde(default = "default_schedule_active")]
    pub schedule_state: String,
    #[serde(default)]
    pub schedule_note: Option<String>,
    #[serde(default)]
    pub restart_count: i64,
    #[serde(default)]
    pub last_restart_at: Option<String>,
    #[serde(default)]
    pub status_evidence: Option<String>,
    #[serde(default)]
    pub status_dismissed_status: Option<String>,
    #[serde(default)]
    pub status_dismissed_hash: Option<String>,
    #[serde(default)]
    pub status_dismissed_at: Option<String>,
    pub note: Option<String>,
}

fn default_desired_stopped() -> String {
    "stopped".to_string()
}

fn default_schedule_active() -> String {
    "active".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub id: i64,
    pub name: String,
    pub unit_name: String,
    pub host: String,
    pub peer_id: Option<String>,
    pub item_id: Option<i64>,
    pub workdir: String,
    pub locks_json: String,
    pub command: String,
    pub brief_path: Option<String>,
    pub log_path: String,
    pub exit_file: String,
    pub status: String,
    pub exit_code: Option<i64>,
    pub pid: Option<i64>,
    #[serde(default)]
    pub pid_start_ticks: Option<i64>,
    pub notify_master: bool,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub last_checked_at: Option<String>,
    #[serde(default)]
    pub exec_mode: String,
    #[serde(default)]
    pub ticket_seq: Option<i64>,
    #[serde(default)]
    pub remote_phase: Option<String>,
    #[serde(default)]
    pub cancel_requested: bool,
    #[serde(default)]
    pub terminate_requested: bool,
    #[serde(default)]
    pub launcher_pid: Option<i64>,
    #[serde(default)]
    pub launcher_pid_start_ticks: Option<i64>,
    #[serde(default)]
    pub remote_units_dir: Option<String>,
    /// §9.6 (`job.retry_chain`): direct predecessor job ID (explicitly recorded or inferred).
    #[serde(default)]
    pub retried_from_job_id: Option<i64>,
    /// §9.6 (`job.retry_chain`): direct successor retry job ID (explicit or inferred).
    #[serde(default)]
    pub superseded_by_job_id: Option<i64>,
    /// §9.6 (`job.retry_chain`): terminal head of the retry chain when superseded.
    #[serde(default)]
    pub latest_job_id: Option<i64>,
    /// §9.6 (`job.retry_chain`): status of `latest_job_id`.
    #[serde(default)]
    pub latest_job_status: Option<String>,
    /// §9.6 (`job.retry_chain`): `"explicit"` or `"inferred"` when superseded; `None` otherwise.
    #[serde(default)]
    pub retry_link_source: Option<String>,
    /// §9.6 (`job.retry_chain`): `"retried"` when `status` is failed/stopped and superseded; else `status`.
    #[serde(default)]
    pub effective_state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubagentRecord {
    pub id: String,
    pub peer_id: String,
    pub parent_session_id: String,
    pub name: String,
    pub role: String,
    pub model: String,
    pub brief: String,
    pub worktree_path: Option<String>,
    pub status: String,
    pub started_at: String,
    pub last_seen_at: String,
    pub ended_at: Option<String>,
    pub total_tokens: i64,
    pub source_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountRecord {
    pub peer_id: String,
    pub account_id: String,
    pub plan_usd: f64,
    pub is_active: bool,
    pub five_hour_remaining_pct: Option<f64>,
    pub five_hour_resets_at: Option<String>,
    pub weekly_remaining_pct: Option<f64>,
    pub weekly_resets_at: Option<String>,
    pub secondary_pool_remaining_pct: Option<f64>,
    pub credits_balance: Option<f64>,
    pub exhausted: bool,
    pub exhausted_at: Option<String>,
    pub last_checked_at: Option<String>,
    pub last_switched_at: Option<String>,
    pub source: Option<String>,
    pub raw_note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageSnapshotRecord {
    pub id: i64,
    pub peer_id: String,
    pub account_id: String,
    pub five_hour_remaining_pct: Option<f64>,
    pub weekly_remaining_pct: Option<f64>,
    pub five_hour_resets_at: Option<String>,
    pub weekly_resets_at: Option<String>,
    pub secondary_pool_remaining_pct: Option<f64>,
    pub credits_balance: Option<f64>,
    pub source: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenDeltaRecord {
    pub id: i64,
    pub peer_id: String,
    pub account_id: String,
    pub model: String,
    pub session_id: String,
    pub is_subagent: bool,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_write_tokens: i64,
    pub output_tokens: i64,
    pub thinking_tokens: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpuSnapshotRecord {
    pub id: i64,
    pub host: String,
    pub gpu_index: i64,
    pub name: String,
    pub util_pct: f64,
    pub mem_used_mb: i64,
    pub mem_total_mb: i64,
    pub temp_c: f64,
    pub power_w: f64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaneSnapshotRecord {
    pub peer_id: String,
    pub ansi_content: String,
    pub plain_content: String,
    pub width: i64,
    pub height: i64,
    pub content_hash: String,
    pub updated_at: String,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChatAttachmentView {
    pub id: i64,
    pub category: String,
    pub name: String,
    pub mime: String,
    pub bytes: u64,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub path: String,
    pub url: String,
    pub thumb_url: Option<String>,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct ContextRef {
    pub kind: String,
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextRefView {
    pub kind: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<ChatAttachmentView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_refs: Vec<ContextRefView>,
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
    #[serde(default = "default_review_tier")]
    pub review_tier: String,
    #[serde(default)]
    pub reviewer_peer: Option<String>,
    #[serde(default)]
    pub closes_item: bool,
    pub summary: String,
    pub note: Option<String>,
    pub gh_pr_number: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
}

fn default_review_tier() -> String {
    "standard".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewRecord {
    pub id: i64,
    pub kind: String,
    pub merge_id: Option<i64>,
    pub item_id: Option<i64>,
    pub author_peer: String,
    pub reviewer_peer: String,
    pub requested_tier: String,
    pub actual_tier: Option<String>,
    pub branch: Option<String>,
    pub head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha: Option<String>,
    pub artifact_path: Option<String>,
    pub round: i64,
    pub status: String,
    pub blockers_count: i64,
    pub important_count: i64,
    pub nits_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_summary: Option<String>,
    pub summary: String,
    pub report_path: Option<String>,
    pub waived_by: Option<String>,
    pub waive_reason: Option<String>,
    #[serde(default = "default_review_engine")]
    pub review_engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr_started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr_finished_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ocr_tokens: Option<i64>,
    pub created_at: String,
    pub updated_at: String,
}

fn default_review_engine() -> String {
    "peer".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceTicket {
    pub seq: i64,
    #[serde(default)]
    pub no_backfill: bool,
    pub resources: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_resources: Option<Vec<String>>,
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
    #[serde(default)]
    pub fenced_job_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pool_prefer: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pool_allow: BTreeMap<String, Vec<String>>,
    /// Populated on load when `pool_allow_json` is corrupt so only this ticket fails closed
    /// (marked infeasible, never granted, never blocking other tickets or global loads).
    #[serde(skip)]
    pub pool_allow_corrupt_reason: Option<String>,
    #[serde(default)]
    pub job_id: Option<i64>,
    #[serde(default)]
    pub task: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub sha: Option<String>,
    pub created_at: String,
    pub granted_at: Option<String>,
    pub released_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub id: i64,
    pub rel_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub kind: String,
    pub item_id: Option<i64>,
    pub peer_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bullets: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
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
