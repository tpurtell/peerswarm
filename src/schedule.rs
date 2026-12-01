use crate::config::Workspace;
use crate::db::{append_swarm_log, delete_meta, get_meta, log_event, set_meta};
use crate::mail::{self, SendMailInput};
use crate::sessions;
use crate::tmux;
use crate::usage;
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

pub const VALID_SCHEDULE_STATES: &[&str] = &["active", "draining", "paused"];

/// Budget-only contribution to an otherwise eligible candidate's execution
/// score. Higher is more favorable; 50 is neutral. Task, tier, workload,
/// health and other eligibility/affinity adjustments are intentionally absent.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct BudgetExecutionBias {
    pub routing_weight: f64,
    pub base_score: f64,
    pub pace_bonus: f64,
    pub standby_bonus: f64,
    pub total_score: f64,
    pub neutral_score: f64,
    pub delta: f64,
}

pub fn budget_execution_bias(routing_weight: f64, pace_delta_pct: Option<f64>, standby_accounts_ready: usize) -> BudgetExecutionBias {
    let neutral_score = 50.0;
    let base_score = neutral_score * routing_weight;
    let pace_bonus = pace_delta_pct.map(|delta| (delta * 0.25).clamp(-12.0, 15.0)).unwrap_or(0.0);
    let standby_bonus = if standby_accounts_ready > 0 { 8.0 } else { 0.0 };
    let total_score = base_score + pace_bonus + standby_bonus;
    BudgetExecutionBias { routing_weight, base_score, pace_bonus, standby_bonus, total_score, neutral_score, delta: total_score - neutral_score }
}

#[derive(Debug, Clone, Serialize)]
pub struct ScheduleCandidate {
    pub peer_id: String,
    pub vendor: String,
    pub model: String,
    pub tier_model: String,
    pub eligible: bool,
    pub score: f64,
    pub schedule_state: String,
    pub health_status: String,
    pub breaker_state: String,
    pub routing_status: String,
    pub aggregate_remaining_pct: Option<f64>,
    pub active_wip: usize,
    pub max_wip: usize,
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScheduleAdvice {
    pub kind: String,
    pub tier: String,
    pub title: Option<String>,
    pub recommended_peer: Option<String>,
    pub hw_queue_warning: Option<String>,
    pub merge_queue_warning: Option<String>,
    pub gpu_advisory: Option<String>,
    pub candidates: Vec<ScheduleCandidate>,
}

/// Set a peer's scheduling state: `active` (normal), `draining` (finish existing work, no new tasks),
/// or `paused` (out of service for scheduling).
pub fn set_schedule_state(
    ws: &Workspace,
    conn: &Connection,
    peer_id: &str,
    state: &str,
    reason: Option<&str>,
) -> Result<()> {
    if !ws.config.peers.contains_key(peer_id) {
        bail!("unknown peer '{peer_id}'");
    }
    if !VALID_SCHEDULE_STATES.contains(&state) {
        bail!(
            "invalid schedule_state '{}' (expected one of: {})",
            state,
            VALID_SCHEDULE_STATES.join(", ")
        );
    }
    let note = if state == "active" {
        None
    } else {
        reason.map(str::to_string)
    };
    conn.execute(
        "UPDATE peers SET schedule_state = ?1, schedule_note = ?2 WHERE id = ?3",
        params![state, note, peer_id],
    )?;
    log_event(
        conn,
        "peer.schedule_state",
        peer_id,
        &format!(
            "Set scheduling for {peer_id} -> {state}{}",
            reason.map(|r| format!(" ({r})")).unwrap_or_default()
        ),
        Some(&serde_json::json!({
            "peer_id": peer_id,
            "schedule_state": state,
            "reason": reason,
        })),
    )?;
    Ok(())
}

/// Auto-scheduling helper consulted by the master coordinator (e.g. Neon) before assigning a new task.
/// Weighs: drain/pause state, live health & circuit breaker, multi-account budget headroom & weekly
/// pacing, WIP load vs cap, task-kind affinity, and cluster merge-queue/GPU state.
pub fn recommend_peer(
    ws: &Workspace,
    conn: &Connection,
    kind: &str,
    tier: &str,
    title: Option<&str>,
    no_probe: bool,
) -> Result<ScheduleAdvice> {
    recommend_peer_with_excludes(ws, conn, kind, tier, title, no_probe, &[])
}

pub fn recommend_peer_with_excludes(
    ws: &Workspace,
    conn: &Connection,
    kind: &str,
    tier: &str,
    title: Option<&str>,
    no_probe: bool,
    exclude_peers: &[String],
) -> Result<ScheduleAdvice> {
    let budget = usage::compute_budget_report(ws, conn)?;
    let max_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1);
    let excluded_vendors: Vec<String> = exclude_peers
        .iter()
        .filter_map(|p| ws.config.peers.get(p).map(|c| c.vendor.clone()))
        .collect();

    let mut candidates = Vec::new();
    for (peer_id, peer_cfg) in &ws.config.peers {
        let rec = tmux::get_peer_record(conn, peer_id)?;
        let health = if no_probe {
            None
        } else {
            tmux::probe_peer_health(ws, conn, peer_id).ok()
        };
        let health_status = health
            .as_ref()
            .map(|h| h.status.clone())
            .unwrap_or_else(|| rec.status.clone());
        let breaker_state = health
            .as_ref()
            .map(|h| h.breaker_state.clone())
            .unwrap_or_else(|| rec.breaker_state.clone());
        let peer_budget = budget.peers.iter().find(|p| &p.peer_id == peer_id);

        let routing_status = peer_budget
            .map(|b| b.routing_status.clone())
            .unwrap_or_else(|| "FULL".to_string());
        let routing_weight = peer_budget.map(|b| b.routing_weight).unwrap_or(1.0);
        let agg_rem = peer_budget.and_then(|b| b.aggregate_remaining_pct);
        let wip = *budget.cluster.active_wip_by_peer.get(peer_id).unwrap_or(&0);

        let tier_model = match tier {
            "fast" => peer_cfg
                .tiers
                .fast
                .clone()
                .unwrap_or_else(|| peer_cfg.model.clone()),
            "premium" => peer_cfg
                .tiers
                .premium
                .clone()
                .unwrap_or_else(|| peer_cfg.model.clone()),
            _ => peer_cfg
                .tiers
                .standard
                .clone()
                .unwrap_or_else(|| peer_cfg.model.clone()),
        };

        let mut eligible = true;
        let mut reasons = Vec::new();

        // Hard exclusions
        if exclude_peers.iter().any(|e| e == peer_id) {
            eligible = false;
            reasons.push("EXCLUDED (author/excluded peer)".to_string());
        }
        if rec.schedule_state == "draining" {
            eligible = false;
            reasons.push(format!(
                "DRAINING (no new assignments{})",
                rec.schedule_note
                    .as_deref()
                    .map(|n| format!(": {n}"))
                    .unwrap_or_default()
            ));
        } else if rec.schedule_state == "paused" {
            eligible = false;
            reasons.push(format!(
                "PAUSED (out of service{})",
                rec.schedule_note
                    .as_deref()
                    .map(|n| format!(": {n}"))
                    .unwrap_or_default()
            ));
        }
        if routing_status == "EXHAUSTED" {
            eligible = false;
            reasons.push("all accounts exhausted".to_string());
        }
        if breaker_state == "open" && health_status == "quota_exhausted" {
            eligible = false;
            reasons.push("quota exhausted (breaker open)".to_string());
        } else if breaker_state == "open" && !no_probe {
            eligible = false;
            reasons.push(format!(
                "breaker OPEN ({})",
                rec.breaker_reason.as_deref().unwrap_or("unhealthy")
            ));
        }

        // Compute dynamic scheduling score (0..100+)
        let execution_bias = peer_budget.map(|b| b.execution_bias)
            .unwrap_or_else(|| budget_execution_bias(1.0, None, 0));
        let mut score = if eligible { execution_bias.base_score } else { 0.0 };

        if eligible {
            reasons.push(format!("budget={routing_status} (w={routing_weight:.2})"));

            // Prefer true cross-vendor diversity when excluding an author peer
            if excluded_vendors.iter().any(|v| v == &peer_cfg.vendor) {
                score -= 25.0;
                reasons.push("same vendor as excluded (-25)".to_string());
            }

            // Weekly pacing bonus: prefer vendors that are under-burning relative to reset clock
            if let Some(b) = peer_budget {
                if let Some(active_acc) = b.accounts.iter().find(|a| a.is_active) {
                    if let Some(delta) = active_acc.pace_delta_pct {
                        let pace_bonus = execution_bias.pace_bonus;
                        score += pace_bonus;
                        reasons.push(format!("pace={delta:+.1}% ({pace_bonus:+.1})"));
                    }
                }
                // Extra capacity bonus when multi-account standby is still fresh
                if b.standby_accounts_ready > 0 {
                    score += execution_bias.standby_bonus;
                    reasons.push(format!("+{} standby acct", b.standby_accounts_ready));
                }
            }

            // WIP balance penalty
            let wip_ratio = wip as f64 / max_wip as f64;
            let wip_penalty = wip_ratio * 24.0;
            score -= wip_penalty;
            reasons.push(format!("wip={wip}/{max_wip} (-{wip_penalty:.1})"));

            // Pending review load penalty when choosing a reviewer
            if matches!(kind, "review" | "design") {
                let open_reviews: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM reviews WHERE reviewer_peer = ?1 AND status IN ('pending', 'in_progress')",
                        params![peer_id],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                if open_reviews > 0 {
                    let rev_pen = (open_reviews as f64) * 10.0;
                    score -= rev_pen;
                    reasons.push(format!("open_reviews={open_reviews} (-{rev_pen:.0})"));
                }
            }

            // Idle/waiting availability bonus vs busy/rate_limited
            match health_status.as_str() {
                "idle" | "waiting" => {
                    score += 6.0;
                    reasons.push("ready now (+6)".to_string());
                }
                "rate_limited" => {
                    score -= 18.0;
                    reasons.push("transient rate_limited (-18)".to_string());
                }
                _ => {}
            }

            // Task-kind affinity (explicit config or sensible defaults)
            let affinity_match = if matches!(kind, "review") {
                false
            } else if !peer_cfg.affinity_kinds.is_empty() {
                peer_cfg
                    .affinity_kinds
                    .iter()
                    .any(|k| k.eq_ignore_ascii_case(kind))
            } else {
                default_kind_affinity(&peer_cfg.vendor, kind, tier)
            };
            if affinity_match {
                score += 10.0;
                reasons.push(format!("affinity({kind}/{tier}) (+10)"));
            }

            // Slight preference to keep master coordinator lighter on routine/fast work so it
            // retains context budget for orchestration, reviews, and merges
            if peer_id == &ws.config.project.master && matches!(kind, "task" | "infra") && tier != "premium" {
                score -= 5.0;
                reasons.push("master reserve (-5)".to_string());
            }

            score = (score * 10.0).round() / 10.0;
        }

        candidates.push(ScheduleCandidate {
            peer_id: peer_id.clone(),
            vendor: peer_cfg.vendor.clone(),
            model: peer_cfg.model.clone(),
            tier_model,
            eligible,
            score,
            schedule_state: rec.schedule_state,
            health_status,
            breaker_state,
            routing_status,
            aggregate_remaining_pct: agg_rem,
            active_wip: wip,
            max_wip,
            reasons,
        });
    }

    candidates.sort_by(|a, b| {
        b.eligible
            .cmp(&a.eligible)
            .then_with(|| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal))
            .then_with(|| a.peer_id.cmp(&b.peer_id))
    });

    let recommended_peer = candidates
        .iter()
        .find(|c| c.eligible)
        .map(|c| c.peer_id.clone());

    let hw_queue_warning = if budget.cluster.hw_queue_pressure == "high" {
        Some(format!(
            "HIGH hardware/gate queue backlog: {} waiter(s) queued (oldest {}m). Avoid spawning more GPU/gate-bound tasks until the queue drains.",
            budget.cluster.queued_hw_tickets,
            budget.cluster.oldest_queued_hw_mins.unwrap_or(0)
        ))
    } else if budget.cluster.hw_queue_pressure == "elevated" {
        Some(format!(
            "Elevated hardware/gate queue backlog: {} waiter(s) queued (oldest {}m).",
            budget.cluster.queued_hw_tickets,
            budget.cluster.oldest_queued_hw_mins.unwrap_or(0)
        ))
    } else {
        None
    };

    let merge_queue_warning = if budget.cluster.rebase_risk == "high" {
        Some(format!(
            "HIGH rebase risk: {} merges pending (oldest {}m). Drain merges before starting overlapping branches.",
            budget.cluster.pending_merges,
            budget.cluster.oldest_pending_merge_mins.unwrap_or(0)
        ))
    } else if budget.cluster.rebase_risk == "elevated" {
        Some(format!(
            "Elevated rebase risk: {} merges pending.",
            budget.cluster.pending_merges
        ))
    } else {
        None
    };

    let gpu_advisory = if budget.cluster.gpu_feed_status == "underutilized"
        && budget.cluster.queued_hw_tickets == 0
    {
        Some(format!(
            "GPUs underutilized ({:.0}% avg) — prioritize GPU-bound benchmarks/duels/goldens.",
            budget
                .cluster
                .gpu_1h_avg_util_pct
                .or(budget.cluster.gpu_avg_util_pct)
                .unwrap_or(0.0)
        ))
    } else {
        None
    };

    Ok(ScheduleAdvice {
        kind: kind.to_string(),
        tier: tier.to_string(),
        title: title.map(str::to_string),
        recommended_peer,
        hw_queue_warning,
        merge_queue_warning,
        gpu_advisory,
        candidates,
    })
}

fn default_kind_affinity(vendor: &str, kind: &str, tier: &str) -> bool {
    match vendor {
        "google" => matches!(kind, "perf" | "duel" | "research") || tier == "premium",
        "openai" => matches!(kind, "feature" | "bug" | "infra" | "perf"),
        "anthropic" => matches!(kind, "feature" | "bug" | "task"),
        _ => false,
    }
}

/// CPU-only resource lock names that do NOT occupy GPU/compute hardware.
pub fn is_cpu_only_resource_lock(resource: &str) -> bool {
    matches!(
        resource.trim().to_ascii_lowercase().as_str(),
        "build" | "cpu-gate" | "maxq-build"
    )
}

/// Count currently held non-CPU hardware locks plus any running durable jobs declaring
/// non-CPU locks in `locks_json` (preventing CPU-only compiles/tests from masking GPU idle).
pub fn count_active_gpu_or_hw_work(conn: &Connection) -> (i64, i64) {
    let held_hw: i64 = conn
        .query_row(
            "SELECT COUNT(DISTINCT resource) FROM resource_allocations
             WHERE LOWER(resource) NOT IN ('build', 'cpu-gate', 'maxq-build')",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);

    let mut running_gpu_jobs: i64 = 0;
    if let Ok(mut stmt) = conn.prepare("SELECT locks_json FROM jobs WHERE status = 'running'") {
        if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
            for raw in rows.flatten() {
                if let Ok(locks) = serde_json::from_str::<Vec<String>>(&raw) {
                    if locks.iter().any(|l| !l.trim().is_empty() && !is_cpu_only_resource_lock(l)) {
                        running_gpu_jobs += 1;
                    }
                }
            }
        }
    }
    (held_hw, running_gpu_jobs)
}

/// Split comma- or whitespace-separated item labels into normalized lowercase tokens.
pub fn parse_item_labels(raw: &str) -> Vec<String> {
    raw.split(|c: char| c == ',' || c.is_whitespace())
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Extract an explicit vendor/peer pin from an item's labels (`pin:<peer|vendor>`,
/// or canonical vendor-exclusive shorthands `fable`/`fable-ux` -> `anthropic`, `astra` -> `openai`).
pub fn item_pinned_target(labels: &str) -> Option<String> {
    let tokens = parse_item_labels(labels);
    for tok in &tokens {
        if let Some(target) = tok.strip_prefix("pin:") {
            let trimmed = target.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    for tok in &tokens {
        match tok.as_str() {
            "fable" | "fable-ux" => return Some("anthropic".to_string()),
            "astra" => return Some("openai".to_string()),
            _ => {}
        }
    }
    None
}

/// Whether an extracted pin target matches a peer's ID or configured vendor.
pub fn item_matches_peer_pin(pin: &str, peer_id: &str, peer_vendor: &str) -> bool {
    pin.eq_ignore_ascii_case(peer_id) || pin.eq_ignore_ascii_case(peer_vendor)
}

/// Whether an item carries an explicit hold label (`hold`, `paused`, `do-not-schedule`).
pub fn item_is_held(labels: &str) -> bool {
    parse_item_labels(labels)
        .iter()
        .any(|t| matches!(t.as_str(), "hold" | "paused" | "do-not-schedule"))
}

/// Whether an item has GPU/hardware affinity for GPU-idle scheduling pokes.
pub fn item_has_gpu_affinity(kind: &str, labels: &str) -> bool {
    if matches!(kind.trim().to_ascii_lowercase().as_str(), "perf" | "duel") {
        return true;
    }
    parse_item_labels(labels)
        .iter()
        .any(|t| matches!(t.as_str(), "gpu" | "duel" | "bench" | "kernel" | "quant" | "cuda"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SchedulingPokeKind {
    PacingSurplus,
    GpuIdle,
    Burst,
}

#[derive(Debug, Clone, Serialize)]
pub struct BurstDispatchOutcome {
    pub peer_id: String,
    pub mail_id: i64,
    pub subject: String,
    pub throttle_override: bool,
    pub candidates_count: usize,
    pub nudged: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct PeerPacingSnapshot {
    pub peer_id: String,
    pub vendor: String,
    pub status: String,
    pub schedule_state: String,
    pub routing_status: String,
    pub active_wip: usize,
    pub max_wip: usize,
    pub running_subagents: i64,
    pub running_jobs: i64,
    pub weekly_remaining_pct: Option<f64>,
    pub hours_to_reset: Option<f64>,
    pub pace_delta_pct: Option<f64>,
    pub target_pct_per_hr: Option<f64>,
    pub actual_pct_per_hr: Option<f64>,
    pub projected_leftover_pct: Option<f64>,
    pub standby_accounts_ready: usize,
    pub surplus_score: f64,
    /// `"surplus"` | `"donor"` | `"balanced"` | `"ineligible"`
    pub role: String,
    pub note: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PokeCandidateItem {
    pub id: i64,
    pub priority: String,
    pub kind: String,
    pub tier: String,
    pub owner_peer: Option<String>,
    pub pinned_target: Option<String>,
    pub gpu_affinity: bool,
    pub donor_owned: bool,
    pub active_worktrees: i64,
    pub title: String,
    pub latest_comment: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PokeBlockedItem {
    pub id: i64,
    pub priority: String,
    pub owner_peer: Option<String>,
    pub open_sql_deps: Vec<i64>,
    pub title: String,
    pub latest_comment: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SchedulingPokePlan {
    pub kind: SchedulingPokeKind,
    pub selector_peer: Option<String>,
    pub surplus_peers: Vec<String>,
    pub donor_peers: Vec<String>,
    pub peers: Vec<PeerPacingSnapshot>,
    pub held_hw_locks: i64,
    pub running_gpu_jobs: i64,
    pub gpu_avg_util_pct: Option<f64>,
    pub rebase_risk: String,
    pub candidates: Vec<PokeCandidateItem>,
    pub blocked_items: Vec<PokeBlockedItem>,
    pub subject: String,
    pub body: String,
}

fn compact_snippet(ws: &Workspace, raw: &str, max_chars: usize) -> String {
    let scrubbed = sessions::redact_secrets_for_workspace(ws, raw);
    let collapsed = scrubbed.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = collapsed.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{head}...")
    } else {
        head
    }
}

fn priority_rank(p: &str) -> u8 {
    match p.trim().to_ascii_lowercase().as_str() {
        "p0" => 0,
        "p1" => 1,
        "p2" => 2,
        "p3" => 3,
        _ => 4,
    }
}

/// Returns true if any peer currently has an unacknowledged scheduling or GPU-idle poke in inbox.
pub fn has_unread_scheduling_poke(conn: &Connection) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM messages
         WHERE acked_at IS NULL
           AND kind = 'alert'
           AND (subject LIKE 'Scheduling poke:%' OR subject LIKE 'GPU idle alert%')",
        [],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
        > 0
}

/// Returns true if a scheduling poke (pacing or GPU) was sent more recently than `cooldown_mins`.
pub fn recent_poke_cooldown_active(conn: &Connection, now: DateTime<Utc>, cooldown_mins: u64) -> bool {
    if cooldown_mins == 0 {
        return false;
    }
    let Some(last_dt) = get_meta(conn, "scheduling_poke_last_sent_at")
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
    else {
        return false;
    };
    (now - last_dt).num_minutes() < cooldown_mins as i64
}

/// Build a zero-token scheduling poke plan (selector peer, pacing surplus/donor table,
/// pre-filtered unblocked open candidates with latest comments, and blocked items).
pub fn build_scheduling_poke_plan(
    ws: &Workspace,
    conn: &Connection,
    kind: SchedulingPokeKind,
    gpu_idle_mins: Option<i64>,
) -> Result<SchedulingPokePlan> {
    build_scheduling_poke_plan_at(ws, conn, kind, Utc::now(), gpu_idle_mins)
}

pub fn build_scheduling_poke_plan_at(
    ws: &Workspace,
    conn: &Connection,
    kind: SchedulingPokeKind,
    now: DateTime<Utc>,
    gpu_idle_mins: Option<i64>,
) -> Result<SchedulingPokePlan> {
    let budget = usage::compute_budget_report(ws, conn)?;
    let max_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1);
    let min_surplus = ws.config.budget.pacing_poke_min_surplus_pct.max(1.0);
    let conserve_below = ws.config.budget.conserve_below_pct;
    let max_candidates = ws.config.budget.pacing_poke_max_candidates.max(1);
    let (held_hw_locks, running_gpu_jobs) = count_active_gpu_or_hw_work(conn);

    let cutoff_3h = (now - chrono::Duration::hours(3))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let mut peers = Vec::new();
    for (peer_id, peer_cfg) in &ws.config.peers {
        let rec = tmux::get_peer_record(conn, peer_id)?;
        let peer_budget = budget.peers.iter().find(|p| &p.peer_id == peer_id);
        let routing_status = peer_budget
            .map(|b| b.routing_status.clone())
            .unwrap_or_else(|| "FULL".to_string());
        let standby_ready = peer_budget.map(|b| b.standby_accounts_ready).unwrap_or(0);
        let active_wip = *budget.cluster.active_wip_by_peer.get(peer_id).unwrap_or(&0);
        let running_subagents: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM subagents WHERE peer_id = ?1 AND status = 'running'",
                params![peer_id],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let running_jobs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM jobs WHERE peer_id = ?1 AND status = 'running'",
                params![peer_id],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let tokens_3h: i64 = conn
            .query_row(
                "SELECT COALESCE(SUM(input_tokens + cache_read_tokens + output_tokens), 0)
                 FROM token_deltas
                 WHERE peer_id = ?1 AND created_at >= ?2",
                params![peer_id, cutoff_3h],
                |r| r.get(0),
            )
            .unwrap_or(0);

        let active_acc = peer_budget.and_then(|b| b.accounts.iter().find(|a| a.is_active));
        let weekly_rem = active_acc.and_then(|a| a.weekly_remaining_pct);
        let pace_delta = active_acc.and_then(|a| a.pace_delta_pct);
        let pool_pacing = peer_budget.and_then(|b| b.pacing.as_ref());
        let routing_weight = peer_budget.map(|b| b.routing_weight).unwrap_or(1.0);
        let target_reserve = ws.config.budget.target_reserve_pct.clamp(0.0, 40.0);

        // Pull pool-wide EDF staggered-reset pacing directly from `usage::compute_budget_report`
        // so throttling and auto-scheduling always share ONE unified 5%-reserve calculation.
        let hours_to_reset = pool_pacing
            .and_then(|p| p.next_reset_hours)
            .filter(|h| *h > 0.25)
            .or_else(|| {
                active_acc
                    .and_then(|a| a.weekly_resets_at.as_deref())
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| (dt.with_timezone(&Utc) - now).num_seconds() as f64 / 3600.0)
                    .filter(|h| *h > 0.25)
            });

        let target_pct_per_hr = pool_pacing
            .and_then(|p| p.target_rate_pct_per_hr)
            .or_else(|| match (weekly_rem, hours_to_reset) {
                (Some(rem), Some(hrs)) if hrs > 0.25 => {
                    Some(((rem - target_reserve).max(0.0)) / hrs)
                }
                _ => None,
            });

        let actual_pct_per_hr = pool_pacing
            .and_then(|p| p.actual_rate_pct_per_hr)
            .or_else(|| {
                if tokens_3h == 0 && running_subagents == 0 && running_jobs == 0 {
                    Some(0.0)
                } else {
                    None
                }
            });

        // Excess % projected ABOVE `target_reserve` (~5%) at the binding reset checkpoint.
        let projected_leftover = pool_pacing
            .and_then(|p| p.projected_excess_above_reserve_pct)
            .or_else(|| match (weekly_rem, actual_pct_per_hr, hours_to_reset) {
                (Some(rem), Some(rate), Some(hrs)) => {
                    Some(((rem - target_reserve) - rate * hrs).clamp(-200.0, 200.0))
                }
                _ => None,
            });
        let projected_waste = pool_pacing
            .and_then(|p| p.projected_waste_at_next_reset_pct)
            .unwrap_or(0.0);

        let ineligible_reason = if rec.schedule_state != "active" {
            Some(format!("schedule_state={}", rec.schedule_state))
        } else if rec.breaker_state == "open" {
            Some("breaker open".to_string())
        } else {
            None
        };

        // Strictly aligned with budget throttling: any throttled/exhausted/hard-floor peer
        // (MODERATE/CONSERVE/EXHAUSTED) is a DONOR (non-pinned open items reclaimable by SURPLUS
        // peers), never a SURPLUS or selector target — unless the operator enabled throttle override.
        let throttle_override = peer_budget.map(|b| b.throttle_override).unwrap_or(false);
        let at_hard_floor =
            !throttle_override && weekly_rem.is_some_and(|w| w <= conserve_below) && standby_ready == 0;
        let is_donor = ineligible_reason.is_none()
            && !throttle_override
            && (matches!(routing_status.as_str(), "MODERATE" | "CONSERVE" | "EXHAUSTED")
                || at_hard_floor
                || (standby_ready == 0 && projected_leftover.is_some_and(|l| l <= -min_surplus)));

        let under_target_rate = match (actual_pct_per_hr, target_pct_per_hr) {
            (Some(act), Some(tgt)) if tgt > 0.0 => act < tgt * 0.85,
            _ => false,
        };

        // Closed-loop reset-projection rule targeting `target_reserve` (~5% remaining at reset):
        // qualify as surplus when projected excess above reserve (or expiring waste on the soonest
        // staggered account) >= `min_surplus` AND current burn rate is below 85% of target rate.
        let will_outlast_reset = match projected_leftover {
            Some(excess) => (excess >= min_surplus || projected_waste >= min_surplus) && under_target_rate,
            None => pace_delta.is_some_and(|d| d >= min_surplus),
        };

        let urgent_expiring = hours_to_reset.is_some_and(|h| h <= 12.0)
            && (projected_leftover.is_some_and(|l| l >= min_surplus) || projected_waste >= min_surplus);
        let eff_max_wip = if urgent_expiring { max_wip + 2 } else { max_wip };

        let is_surplus = ineligible_reason.is_none()
            && !is_donor
            && active_wip < eff_max_wip
            && (will_outlast_reset
                || (standby_ready > 0 && running_subagents == 0 && running_jobs == 0));

        let (role, note) = if let Some(why) = ineligible_reason {
            ("ineligible".to_string(), why)
        } else if is_donor {
            let donor_why = if routing_status == "EXHAUSTED" {
                "exhausted — non-pinned open items reclaimable".to_string()
            } else if at_hard_floor {
                format!(
                    "{} (w={:.2}) — <= {:.0}% hard floor; non-pinned open items reclaimable",
                    routing_status, routing_weight, conserve_below
                )
            } else {
                format!(
                    "{} (w={:.2}) — over-burning vs {:.0}% reserve target; non-pinned open items reclaimable",
                    routing_status, routing_weight, target_reserve
                )
            };
            ("donor".to_string(), donor_why)
        } else if is_surplus {
            let rate_str = match (actual_pct_per_hr, target_pct_per_hr) {
                (Some(a), Some(t)) => format!("burn {a:.2}%/h vs {t:.2}%/h target"),
                _ => "idle/under-burning".to_string(),
            };
            let urgent_tag = if urgent_expiring { "URGENT <12h reset: " } else { "" };
            let reason = if let (Some(rem), Some(hrs)) = (weekly_rem, hours_to_reset) {
                format!(
                    "{urgent_tag}will waste above {:.0}% reserve ({:.1}% left, {:.1}h to next reset, {}, wip={}/{}, subs={}, jobs={})",
                    target_reserve, rem, hrs, rate_str, active_wip, eff_max_wip, running_subagents, running_jobs
                )
            } else {
                format!(
                    "spare capacity (standby={}, {}, wip={}/{}, subs={}, jobs={})",
                    standby_ready, rate_str, active_wip, eff_max_wip, running_subagents, running_jobs
                )
            };
            ("surplus".to_string(), reason)
        } else {
            (
                "balanced".to_string(),
                format!("{} (w={:.2}) wip={}/{}, subs={}, jobs={}", routing_status, routing_weight, active_wip, max_wip, running_subagents, running_jobs),
            )
        };

        let urgency_bonus = match (hours_to_reset, projected_leftover) {
            (Some(hrs), Some(left)) if (left >= min_surplus || projected_waste >= min_surplus) && hrs <= 12.0 => 15.0,
            (Some(hrs), Some(left)) if (left >= min_surplus || projected_waste >= min_surplus) && hrs <= 24.0 => 10.0,
            (Some(hrs), Some(left)) if (left >= min_surplus || projected_waste >= min_surplus) && hrs <= 48.0 => 5.0,
            _ => 0.0,
        };
        let standby_bonus = if standby_ready > 0 { 8.0 } else { 0.0 };
        let wip_pen = (active_wip as f64 / eff_max_wip as f64) * 10.0;
        let surplus_score = pace_delta.unwrap_or(0.0)
            + (projected_leftover.unwrap_or(0.0).max(projected_waste) * 0.25).clamp(-10.0, 20.0)
            + urgency_bonus
            + standby_bonus
            - wip_pen;

        peers.push(PeerPacingSnapshot {
            peer_id: peer_id.clone(),
            vendor: peer_cfg.vendor.clone(),
            status: rec.status,
            schedule_state: rec.schedule_state,
            routing_status,
            active_wip,
            max_wip: eff_max_wip,
            running_subagents,
            running_jobs,
            weekly_remaining_pct: weekly_rem,
            hours_to_reset,
            pace_delta_pct: pace_delta,
            target_pct_per_hr,
            actual_pct_per_hr,
            projected_leftover_pct: projected_leftover,
            standby_accounts_ready: standby_ready,
            surplus_score: (surplus_score * 10.0).round() / 10.0,
            role,
            note,
        });
    }

    peers.sort_by(|a, b| {
        b.surplus_score
            .partial_cmp(&a.surplus_score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.peer_id.cmp(&b.peer_id))
    });

    let surplus_peers: Vec<String> = peers
        .iter()
        .filter(|p| p.role == "surplus")
        .map(|p| p.peer_id.clone())
        .collect();
    let donor_peers: Vec<String> = peers
        .iter()
        .filter(|p| p.role == "donor")
        .map(|p| p.peer_id.clone())
        .collect();

    // Pick selector peer: largest pacing surplus (preferring idle/waiting over busy),
    // never choosing an over-burning donor or ineligible peer. For GPU-idle pokes when
    // no peer has a positive pacing reading yet, fall back to master if eligible.
    let selector_peer = {
        let mut surplus_ranked: Vec<&PeerPacingSnapshot> =
            peers.iter().filter(|p| p.role == "surplus").collect();
        surplus_ranked.sort_by(|a, b| {
            let a_busy = !matches!(a.status.as_str(), "idle" | "waiting");
            let b_busy = !matches!(b.status.as_str(), "idle" | "waiting");
            a_busy
                .cmp(&b_busy)
                .then_with(|| {
                    b.surplus_score
                        .partial_cmp(&a.surplus_score)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .then_with(|| a.peer_id.cmp(&b.peer_id))
        });
        if let Some(best) = surplus_ranked.first() {
            Some(best.peer_id.clone())
        } else if kind == SchedulingPokeKind::GpuIdle {
            let master_ok = peers
                .iter()
                .find(|p| p.peer_id == ws.config.project.master && p.role != "ineligible");
            master_ok
                .map(|p| p.peer_id.clone())
                .or_else(|| {
                    peers
                        .iter()
                        .find(|p| p.role == "balanced")
                        .map(|p| p.peer_id.clone())
                })
                .or_else(|| Some(ws.config.project.master.clone()))
        } else {
            None
        }
    };

    // Active milestone filter (prefer the active open milestone if one exists).
    let active_milestone_id: Option<i64> = conn
        .query_row(
            "SELECT id FROM milestones WHERE status = 'open' ORDER BY is_active DESC, id ASC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()
        .unwrap_or(None);

    // Pre-filter unblocked `open` items from SQLite (zero LLM tokens).
    let mut raw_candidates = Vec::new();
    let sql = if active_milestone_id.is_some() {
        "SELECT id, priority, kind, tier, owner_peer, labels, title, body
         FROM items
         WHERE status = 'open'
           AND (milestone_id = ?1 OR milestone_id IS NULL)
           AND NOT EXISTS (
               SELECT 1 FROM item_deps d
               JOIN items b ON b.id = d.blocker_id
               WHERE d.blocked_id = items.id AND b.status != 'done'
           )
         ORDER BY id ASC"
    } else {
        "SELECT id, priority, kind, tier, owner_peer, labels, title, body
         FROM items
         WHERE status = 'open'
           AND NOT EXISTS (
               SELECT 1 FROM item_deps d
               JOIN items b ON b.id = d.blocker_id
               WHERE d.blocked_id = items.id AND b.status != 'done'
           )
         ORDER BY id ASC"
    };

    let mut stmt = conn.prepare(sql)?;
    let rows_iter = if let Some(ms_id) = active_milestone_id {
        stmt.query_map(params![ms_id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
            ))
        })?
        .filter_map(|r| r.ok())
        .collect::<Vec<_>>()
    } else {
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
            ))
        })?
        .filter_map(|r| r.ok())
        .collect::<Vec<_>>()
    };

    for (id, priority, item_kind, tier, owner_peer, labels, title, body) in rows_iter {
        if item_is_held(&labels) {
            continue;
        }
        let pinned_target = item_pinned_target(&labels);
        // For pacing pokes, skip items pinned exclusively to a peer/vendor that is NOT in surplus.
        if kind == SchedulingPokeKind::PacingSurplus {
            if let Some(ref pin) = pinned_target {
                let any_surplus_matches = peers
                    .iter()
                    .filter(|p| p.role == "surplus")
                    .any(|p| item_matches_peer_pin(pin, &p.peer_id, &p.vendor));
                if !any_surplus_matches {
                    continue;
                }
            }
        }
        let donor_owned = owner_peer
            .as_deref()
            .is_some_and(|o| donor_peers.iter().any(|d| d == o));
        let gpu_affinity = item_has_gpu_affinity(&item_kind, &labels);
        let active_worktrees: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM worktrees WHERE item_id = ?1",
                params![id],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let latest_cmt: Option<(String, String)> = conn
            .query_row(
                "SELECT author, body FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .unwrap_or(None);
        let latest_comment = match latest_cmt {
            Some((author, cbody)) => Some(format!("{author}: {}", compact_snippet(ws, &cbody, 150))),
            None if !body.trim().is_empty() => Some(compact_snippet(ws, &body, 140)),
            None => None,
        };

        raw_candidates.push(PokeCandidateItem {
            id,
            priority,
            kind: item_kind,
            tier,
            owner_peer,
            pinned_target,
            gpu_affinity,
            donor_owned,
            active_worktrees,
            title: compact_snippet(ws, &title, 96),
            latest_comment,
        });
    }

    raw_candidates.sort_by(|a, b| {
        let gpu_cmp = if kind == SchedulingPokeKind::GpuIdle {
            b.gpu_affinity.cmp(&a.gpu_affinity)
        } else {
            std::cmp::Ordering::Equal
        };
        let a_pref = a.owner_peer.is_none()
            || a.donor_owned
            || a.owner_peer
                .as_deref()
                .is_some_and(|o| surplus_peers.iter().any(|s| s == o));
        let b_pref = b.owner_peer.is_none()
            || b.donor_owned
            || b.owner_peer
                .as_deref()
                .is_some_and(|o| surplus_peers.iter().any(|s| s == o));

        gpu_cmp
            .then_with(|| priority_rank(&a.priority).cmp(&priority_rank(&b.priority)))
            .then_with(|| b_pref.cmp(&a_pref))
            .then_with(|| a.active_worktrees.cmp(&b.active_worktrees))
            .then_with(|| a.id.cmp(&b.id))
    });
    raw_candidates.truncate(max_candidates);

    // Fetch up to 8 blocked items so the selector can release any whose real blocker cleared.
    let mut blocked_items = Vec::new();
    let blocked_sql = if active_milestone_id.is_some() {
        "SELECT id, priority, owner_peer, title FROM items
         WHERE status = 'blocked' AND (milestone_id = ?1 OR milestone_id IS NULL)
         ORDER BY id ASC LIMIT 8"
    } else {
        "SELECT id, priority, owner_peer, title FROM items
         WHERE status = 'blocked'
         ORDER BY id ASC LIMIT 8"
    };
    let mut bstmt = conn.prepare(blocked_sql)?;
    let blocked_rows = if let Some(ms_id) = active_milestone_id {
        bstmt
            .query_map(params![ms_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .filter_map(|r| r.ok())
            .collect::<Vec<_>>()
    } else {
        bstmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })?
            .filter_map(|r| r.ok())
            .collect::<Vec<_>>()
    };

    for (id, priority, owner_peer, title) in blocked_rows {
        let mut dstmt = conn.prepare(
            "SELECT b.id FROM item_deps d JOIN items b ON b.id = d.blocker_id
             WHERE d.blocked_id = ?1 AND b.status != 'done' ORDER BY b.id ASC",
        )?;
        let open_sql_deps: Vec<i64> = dstmt
            .query_map(params![id], |r| r.get(0))?
            .filter_map(|r| r.ok())
            .collect();
        let latest_comment = conn
            .query_row(
                "SELECT author, body FROM item_comments WHERE item_id = ?1 ORDER BY id DESC LIMIT 1",
                params![id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()
            .unwrap_or(None)
            .map(|(a, b)| format!("{a}: {}", compact_snippet(ws, &b, 160)));
        blocked_items.push(PokeBlockedItem {
            id,
            priority,
            owner_peer,
            open_sql_deps,
            title: compact_snippet(ws, &title, 90),
            latest_comment,
        });
    }

    let gpu_avg = budget.cluster.gpu_avg_util_pct;
    let subject = match kind {
        SchedulingPokeKind::GpuIdle => format!(
            "GPU idle alert (scheduling poke): {}m idle ({} ready candidates, {} blocked)",
            gpu_idle_mins.unwrap_or(0),
            raw_candidates.len(),
            blocked_items.len()
        ),
        SchedulingPokeKind::PacingSurplus | SchedulingPokeKind::Burst => format!(
            "Scheduling poke: pacing surplus on [{}] ({} ready candidates)",
            if surplus_peers.is_empty() {
                "none".to_string()
            } else {
                surplus_peers.join(",")
            },
            raw_candidates.len()
        ),
    };

    // Build compact, high-signal selector digest
    let mut body = String::new();
    match kind {
        SchedulingPokeKind::GpuIdle => {
            body.push_str(&format!(
                "Zero-token GPU-idle scheduling poke (GPUs idle {}m, avg util={}, held_hw_locks={}, running_gpu_jobs={}, rebase_risk={}).\n\n",
                gpu_idle_mins.unwrap_or(0),
                gpu_avg.map(|u| format!("{u:.0}%")).unwrap_or_else(|| "?".to_string()),
                held_hw_locks,
                running_gpu_jobs,
                budget.cluster.rebase_risk
            ));
        }
        SchedulingPokeKind::PacingSurplus | SchedulingPokeKind::Burst => {
            body.push_str(&format!(
                "Zero-token pacing-surplus scheduling poke (held_hw_locks={}, running_gpu_jobs={}, gpu_avg={}, rebase_risk={}).\n\n",
                held_hw_locks,
                running_gpu_jobs,
                gpu_avg.map(|u| format!("{u:.0}%")).unwrap_or_else(|| "?".to_string()),
                budget.cluster.rebase_risk
            ));
        }
    }

    body.push_str("### Peer Pacing & Capacity (target: ~5% remaining at reset)\n");
    for p in &peers {
        let w = p
            .weekly_remaining_pct
            .map(|v| format!("{v:.1}%"))
            .unwrap_or_else(|| "-".to_string());
        let hrs = p
            .hours_to_reset
            .map(|h| format!("{h:.1}h"))
            .unwrap_or_else(|| "-".to_string());
        let pace = p
            .pace_delta_pct
            .map(|d| format!("{d:+.1}%"))
            .unwrap_or_else(|| "-".to_string());
        let left = p
            .projected_leftover_pct
            .map(|l| format!("{l:+.0}%"))
            .unwrap_or_else(|| "-".to_string());
        let rates = match (p.actual_pct_per_hr, p.target_pct_per_hr) {
            (Some(a), Some(t)) => format!(" rate={a:.2}/{t:.2}%/h"),
            _ => String::new(),
        };
        body.push_str(&format!(
            "- **{}** [{}|{}|{}]: weekly={} next_reset={} pace={} excess_above_reserve={}{} wip={}/{} subs={} jobs={} ({})\n",
            p.peer_id,
            p.role.to_ascii_uppercase(),
            p.status,
            p.routing_status,
            w,
            hrs,
            pace,
            left,
            rates,
            p.active_wip,
            p.max_wip,
            p.running_subagents,
            p.running_jobs,
            p.note
        ));
    }

    body.push_str("\n### Unblocked Open Candidates\n");
    if raw_candidates.is_empty() {
        body.push_str("- (none)\n");
    } else {
        for c in &raw_candidates {
            let mut tags = Vec::new();
            if c.gpu_affinity {
                tags.push("GPU".to_string());
            }
            if let Some(ref pin) = c.pinned_target {
                tags.push(format!("pin:{pin}"));
            }
            if c.donor_owned {
                tags.push(format!(
                    "reclaimable-from-donor:{}",
                    c.owner_peer.as_deref().unwrap_or("-")
                ));
            }
            let tag_str = if tags.is_empty() {
                String::new()
            } else {
                format!(" [{}]", tags.join(", "))
            };
            body.push_str(&format!(
                "- #{} [{}|{}|{}|owner={}]{}: {}\n",
                c.id,
                c.priority,
                c.kind,
                c.tier,
                c.owner_peer.as_deref().unwrap_or("-"),
                tag_str,
                c.title
            ));
            if let Some(ref cmt) = c.latest_comment {
                body.push_str(&format!("  latest: {cmt}\n"));
            }
        }
    }

    if !blocked_items.is_empty() {
        body.push_str("\n### Blocked Items (check if any blocker cleared)\n");
        for b in &blocked_items {
            body.push_str(&format!(
                "- #{} [{}|owner={}|sql_deps={:?}]: {}\n",
                b.id,
                b.priority,
                b.owner_peer.as_deref().unwrap_or("-"),
                b.open_sql_deps,
                b.title
            ));
            if let Some(ref cmt) = b.latest_comment {
                body.push_str(&format!("  latest: {cmt}\n"));
            }
        }
    }

    body.push_str("\n### Selector Playbook (batch decisions in one turn, then let rates settle)\n");
    body.push_str("1. Make a small batch of high-value decisions in this single turn: pick **1-2 clean items per SURPLUS peer** (or **2-4 non-overlapping lanes** for any `URGENT <12h reset` surplus peer about to lose expiring quota; prioritize GPU-ready work if GPUs are idle), then stop so burn rates can climb and settle before the next poke.\n");
    body.push_str("2. You may reassign non-executing `open` items away from `DONOR` (over-burning) peers via `peerswarm item update <id> --owner <peer>` + a 1-line comment + `peerswarm mail send --kind assign` — **except** items pinned to a specific vendor (`pin:<peer>`, Fable UX -> `claude`, Astra kernels -> `codex`, duels/RFCs).\n");
    body.push_str("3. Skip items whose latest comment shows a soft-hold, pause, or already-landed state (tag them with `--labels hold` or close stale items so future pokes stay clean); never disturb `DONOR` peers.\n");
    body.push_str("4. If any `blocked` item's blocker has cleared, move it back to `open` (or claim/assign it).\n");

    Ok(SchedulingPokePlan {
        kind,
        selector_peer,
        surplus_peers,
        donor_peers,
        peers,
        held_hw_locks,
        running_gpu_jobs,
        gpu_avg_util_pct: gpu_avg,
        rebase_risk: budget.cluster.rebase_risk,
        candidates: raw_candidates,
        blocked_items,
        subject,
        body,
    })
}

/// Dispatch a built scheduling poke plan to `plan.selector_peer`, recording shared settle cooldown.
pub fn dispatch_scheduling_poke(
    ws: &Workspace,
    conn: &Connection,
    plan: &SchedulingPokePlan,
    now: DateTime<Utc>,
) -> Result<bool> {
    let Some(ref target) = plan.selector_peer else {
        return Ok(false);
    };
    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let priority = match plan.kind {
        SchedulingPokeKind::GpuIdle | SchedulingPokeKind::Burst => "high",
        SchedulingPokeKind::PacingSurplus => "normal",
    };
    let mail_kind = match plan.kind {
        SchedulingPokeKind::Burst => "assign",
        _ => "alert",
    };
    let _ = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: "operator",
            to_target: target,
            kind: mail_kind,
            priority,
            subject: &plan.subject,
            body: &plan.body,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    )?;
    if plan.kind != SchedulingPokeKind::Burst {
        set_meta(conn, "scheduling_poke_last_sent_at", &now_s)?;
    }
    match plan.kind {
        SchedulingPokeKind::Burst => {
            let _ = log_event(
                conn,
                "schedule.burst_poke",
                "operator",
                &format!("{} -> {}", plan.subject, target),
                Some(&serde_json::json!({
                    "target_peer": target,
                    "candidates": plan.candidates.len(),
                })),
            );
            append_swarm_log(
                ws,
                "INFO",
                "schedule-burst",
                &format!("{} -> target '{}'", plan.subject, target),
            );
        }
        SchedulingPokeKind::GpuIdle => {
            set_meta(conn, "gpu_idle_last_alert", &now_s)?;
            let _ = log_event(
                conn,
                "telemetry.gpu_idle_alert",
                "operator",
                &format!("{} -> {}", plan.subject, target),
                Some(&serde_json::json!({
                    "selector_peer": target,
                    "surplus_peers": plan.surplus_peers,
                    "candidates": plan.candidates.len(),
                })),
            );
            append_swarm_log(
                ws,
                "WARN",
                "gpu-idle",
                &format!("{} -> selector '{}'", plan.subject, target),
            );
        }
        SchedulingPokeKind::PacingSurplus => {
            let _ = delete_meta(conn, "pacing_surplus_since");
            let _ = log_event(
                conn,
                "schedule.pacing_poke",
                "operator",
                &format!("{} -> {}", plan.subject, target),
                Some(&serde_json::json!({
                    "selector_peer": target,
                    "surplus_peers": plan.surplus_peers,
                    "donor_peers": plan.donor_peers,
                    "candidates": plan.candidates.len(),
                })),
            );
            append_swarm_log(
                ws,
                "INFO",
                "pacing-poke",
                &format!("{} -> selector '{}'", plan.subject, target),
            );
        }
    }
    Ok(true)
}

/// Build an operator-initiated Burst Mode scheduling directive targeting `target_peer`.
/// Raises concurrency guidance explicitly (up to `max_wip + 4`) and optionally incorporates
/// free-text operator `goal` instructions to steer how the coordinator uses `peerswarm schedule`
/// and spawns parallel subagents/lanes to burn available quota productively.
pub fn build_burst_poke_plan_at(
    ws: &Workspace,
    conn: &Connection,
    target_peer: &str,
    goal: Option<&str>,
    now: DateTime<Utc>,
) -> Result<SchedulingPokePlan> {
    if !ws.config.peers.contains_key(target_peer) {
        anyhow::bail!("unknown peer '{target_peer}'");
    }
    let rec = tmux::get_peer_record(conn, target_peer)?;
    if rec.desired_state == "stopped" || rec.status == "dead" {
        anyhow::bail!(
            "peer '{target_peer}' is {} (desired_state={}); start it before sending a burst directive",
            rec.status,
            rec.desired_state
        );
    }

    let mut plan = build_scheduling_poke_plan_at(ws, conn, SchedulingPokeKind::PacingSurplus, now, None)?;
    plan.kind = SchedulingPokeKind::Burst;
    plan.selector_peer = Some(target_peer.to_string());

    let burst_wip = ws.config.budget.max_concurrent_wip_per_peer.max(1) + 4;
    let override_on = usage::is_throttle_override_enabled(conn, target_peer);
    let mut target_summary = String::new();
    for p in &mut plan.peers {
        if p.peer_id == target_peer {
            p.max_wip = burst_wip;
            p.role = "burst".to_string();
            let rem_s = p
                .weekly_remaining_pct
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| "-".to_string());
            let hrs_s = p
                .hours_to_reset
                .map(|h| format!("{h:.1}h"))
                .unwrap_or_else(|| "-".to_string());
            let rate_s = match (p.actual_pct_per_hr, p.target_pct_per_hr) {
                (Some(a), Some(t)) => format!("burn {a:.2}%/h vs {t:.2}%/h target"),
                _ => "rate calibrating".to_string(),
            };
            target_summary = format!(
                "weekly={rem_s}, next_reset={hrs_s}, {rate_s}, wip={}/{burst_wip}, throttle_override={}",
                p.active_wip,
                if override_on { "ON" } else { "off" }
            );
            p.note = format!("OPERATOR BURST TARGET ({target_summary})");
        }
    }

    let clean_goal: Option<String> = goal
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(1200).collect());

    let subject = match &clean_goal {
        Some(g) => {
            let short: String = g.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(64).collect();
            format!("Burst mode for {target_peer}: {short}")
        }
        None => format!(
            "Burst mode for {target_peer}: raise concurrency ({} ready candidates)",
            plan.candidates.len()
        ),
    };

    let mut body = String::new();
    body.push_str(&format!(
        "### Operator BURST Directive for `{target_peer}` (raise concurrency)\n\
         The operator manually triggered **Burst Mode** on `{target_peer}` to accelerate quota usage and throughput ({target_summary}; held_hw_locks={}, running_gpu_jobs={}, gpu_avg={}, rebase_risk={}).\n\n",
        plan.held_hw_locks,
        plan.running_gpu_jobs,
        plan.gpu_avg_util_pct
            .map(|u| format!("{u:.0}%"))
            .unwrap_or_else(|| "?".to_string()),
        plan.rebase_risk
    ));

    if let Some(ref g) = clean_goal {
        body.push_str("### Operator Burst Goal (HIGHEST PRIORITY)\n");
        for line in g.lines() {
            body.push_str(&format!("> {line}\n"));
        }
        body.push_str(&format!(
            "\nPrioritize work that directly advances the goal above FIRST (split into parallel non-overlapping subagents/worktrees or create/claim sub-items as needed), then fill any remaining concurrency headroom up to `wip={burst_wip}` using `peerswarm schedule` and the candidates below.\n\n"
        ));
    } else {
        body.push_str(&format!(
            "No specific goal was restricted — raise active concurrency aggressively on `{target_peer}` (launch **2–4+ parallel non-overlapping lanes/subagents**, up to `wip={burst_wip}`) using `peerswarm schedule` and the highest-priority candidates below.\n\n"
        ));
    }

    // Re-embed the pacing, candidates, and blocked sections from the base plan (dropping its header/default playbook).
    if let Some(idx) = plan.body.find("### Peer Pacing & Capacity") {
        let mid = &plan.body[idx..];
        let trimmed = match mid.find("\n### Selector Playbook") {
            Some(pidx) => &mid[..pidx],
            None => mid,
        };
        body.push_str(trimmed);
        body.push('\n');
    }

    body.push_str("\n### Burst Playbook\n");
    body.push_str(&format!(
        "1. **Raise concurrency now** on `{target_peer}`: launch **2–4 parallel non-overlapping worktrees/subagents** (up to `wip={burst_wip}`) in this single turn so token burn climbs quickly and productively.\n"
    ));
    body.push_str(
        "2. Use `peerswarm schedule --kind <kind> --tier <tier>` if delegating across peers, or claim/reassign unblocked open items directly onto yourself (`peerswarm item update <id> --owner <peer> --status in_progress`) — including non-pinned items from `DONOR` peers — respecting vendor pins (`pin:<peer>`, Fable UX -> `claude`, Astra kernels -> `codex`, duels/RFCs).\n",
    );
    body.push_str(
        "3. Parallelize large in-progress items into independent read-only audits, test harnesses, benchmarks, or disjoint file slices (separate worktrees; respect hardware locks).\n",
    );
    body.push_str(
        "4. Check the Blocked Items list for any cleared blockers, skip items whose latest comment indicates hold/paused, and report back briefly with the lanes you launched.\n",
    );

    plan.subject = subject;
    plan.body = body;
    Ok(plan)
}

/// Optionally enable throttle override and immediately dispatch an operator Burst Mode directive
/// to `target_peer` (nudging it via tmux).
pub fn dispatch_burst_poke(
    ws: &Workspace,
    conn: &Connection,
    target_peer: &str,
    goal: Option<&str>,
    enable_ignore_throttle: bool,
) -> Result<BurstDispatchOutcome> {
    if !ws.config.peers.contains_key(target_peer) {
        anyhow::bail!("unknown peer '{target_peer}'");
    }
    let rec = tmux::get_peer_record(conn, target_peer)?;
    if rec.desired_state == "stopped" || rec.status == "dead" {
        anyhow::bail!(
            "peer '{target_peer}' is {} (desired_state={}); start it before sending a burst directive",
            rec.status,
            rec.desired_state
        );
    }
    if enable_ignore_throttle {
        usage::set_throttle_override(ws, conn, target_peer, true, Some("burst mode"))?;
    }
    let now = Utc::now();
    let plan = build_burst_poke_plan_at(ws, conn, target_peer, goal, now)?;
    let sent = mail::send_mail(
        ws,
        conn,
        SendMailInput {
            from_peer: "operator",
            to_target: target_peer,
            kind: "assign",
            priority: "high",
            subject: &plan.subject,
            body: &plan.body,
            item_id: None,
            tier_hint: None,
            thread_id: None,
            artifact_path: None,
            allow_nudge: true,
        },
    )?;
    let mail_id = sent.messages.first().map(|m| m.id).unwrap_or(0);
    let nudged = sent.nudges.iter().any(|n| n.nudged);
    let throttle_override = usage::is_throttle_override_enabled(conn, target_peer);
    let _ = log_event(
        conn,
        "schedule.burst_poke",
        "operator",
        &format!("{} -> {} (mail #{mail_id})", plan.subject, target_peer),
        Some(&serde_json::json!({
            "target_peer": target_peer,
            "mail_id": mail_id,
            "throttle_override": throttle_override,
            "has_goal": goal.map(str::trim).is_some_and(|s| !s.is_empty()),
            "candidates": plan.candidates.len(),
        })),
    );
    append_swarm_log(
        ws,
        "INFO",
        "schedule-burst",
        &format!(
            "Operator burst sent to '{target_peer}' (mail #{mail_id}, override={throttle_override}, nudged={nudged})"
        ),
    );
    Ok(BurstDispatchOutcome {
        peer_id: target_peer.to_string(),
        mail_id,
        subject: plan.subject,
        throttle_override,
        candidates_count: plan.candidates.len(),
        nudged,
    })
}

/// Zero-token pacing-surplus watchdog called from `peerswarm serve`.
///
/// Fires at most once per `budget.pacing_poke_cooldown_mins` after a pacing surplus persists for
/// `budget.pacing_poke_idle_mins`, routing the batch selection digest to the peer with the largest
/// pacing surplus. Skips cleanly if an unread poke already exists or merge rebase risk is high.
pub fn evaluate_pacing_poke(ws: &Workspace, conn: &Connection) -> Result<Option<SchedulingPokePlan>> {
    evaluate_pacing_poke_at(ws, conn, Utc::now())
}

pub fn evaluate_pacing_poke_at(
    ws: &Workspace,
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<Option<SchedulingPokePlan>> {
    let cfg = &ws.config.budget;
    if cfg.pacing_poke_cooldown_mins == 0 {
        return Ok(None);
    }

    let plan = build_scheduling_poke_plan_at(ws, conn, SchedulingPokeKind::PacingSurplus, now, None)?;
    if plan.surplus_peers.is_empty()
        || plan.selector_peer.is_none()
        || plan.rebase_risk == "high"
        || (plan.candidates.is_empty() && plan.blocked_items.is_empty())
    {
        let _ = delete_meta(conn, "pacing_surplus_since");
        return Ok(None);
    }

    // Never pile up duplicate unread pokes or violate the settle cooldown window.
    if has_unread_scheduling_poke(conn)
        || recent_poke_cooldown_active(conn, now, cfg.pacing_poke_cooldown_mins)
    {
        return Ok(None);
    }

    let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let since_dt = match get_meta(conn, "pacing_surplus_since")
        .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
        .map(|dt| dt.with_timezone(&Utc))
    {
        Some(dt) => dt,
        None => {
            set_meta(conn, "pacing_surplus_since", &now_s)?;
            return Ok(None);
        }
    };

    let surplus_mins = (now - since_dt).num_minutes();
    if surplus_mins < cfg.pacing_poke_idle_mins as i64 {
        return Ok(None);
    }

    if dispatch_scheduling_poke(ws, conn, &plan, now)? {
        Ok(Some(plan))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_execution_bias_preserves_scheduler_terms() {
        let neutral = budget_execution_bias(1.0, None, 0);
        assert_eq!(neutral.total_score, 50.0);
        assert_eq!(neutral.delta, 0.0);
        let favorable = budget_execution_bias(1.0, Some(100.0), 2);
        assert_eq!(favorable.pace_bonus, 15.0);
        assert_eq!(favorable.standby_bonus, 8.0); // one capacity bonus, not per account
        assert_eq!(favorable.total_score, 73.0);
        let constrained = budget_execution_bias(0.5, Some(-100.0), 0);
        assert_eq!(constrained.base_score, 25.0);
        assert_eq!(constrained.pace_bonus, -12.0);
        assert_eq!(constrained.total_score, 13.0);
        assert_eq!(constrained.delta, -37.0);
    }

    #[test]
    fn scheduling_label_helpers_handle_pins_holds_and_gpu_affinity() {
        assert_eq!(item_pinned_target("ui, pin:claude, dashboard").as_deref(), Some("claude"));
        assert_eq!(item_pinned_target("fable-ux, dashboard").as_deref(), Some("anthropic"));
        assert_eq!(item_pinned_target("astra, kernel").as_deref(), Some("openai"));
        assert_eq!(item_pinned_target("bug, rust"), None);

        assert!(item_matches_peer_pin("claude", "claude", "anthropic"));
        assert!(item_matches_peer_pin("anthropic", "claude", "anthropic"));
        assert!(!item_matches_peer_pin("claude", "codex", "openai"));

        assert!(item_is_held("p1, hold"));
        assert!(item_is_held("paused"));
        assert!(item_is_held("do-not-schedule"));
        assert!(!item_is_held("bug, gpu"));

        assert!(item_has_gpu_affinity("perf", ""));
        assert!(item_has_gpu_affinity("duel", ""));
        assert!(item_has_gpu_affinity("feature", "gpu, kv"));
        assert!(!item_has_gpu_affinity("bug", "peerswarm, rust"));

        assert!(is_cpu_only_resource_lock("build"));
        assert!(is_cpu_only_resource_lock("cpu-gate"));
        assert!(is_cpu_only_resource_lock("maxq-build"));
        assert!(!is_cpu_only_resource_lock("gpu0"));
        assert!(!is_cpu_only_resource_lock("sparks"));
        assert!(!is_cpu_only_resource_lock("maxq"));
    }

    #[test]
    fn pacing_poke_aligned_with_5pct_reserve_and_urgent_expiring_quota() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"

[peers.codex]
cli = "codex"
vendor = "openai"
model = "gpt-6.2-sol"
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let soon_reset = (now + chrono::Duration::hours(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let long_reset = (now + chrono::Duration::hours(100)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        // Codex: 18% left, resets in 5h (previously falsely throttled at <= 20%!) -> FULL + URGENT SURPLUS!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 18.0, five_hour_remaining_pct = 90.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'codex' AND account_id = 'default'",
            params![soon_reset, now_s],
        ).unwrap();
        // Claude: 4% left, resets in 100h -> CONSERVE + DONOR!
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, five_hour_remaining_pct = 80.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'claude' AND account_id = 'default'",
            params![long_reset, now_s],
        ).unwrap();
        // Agy: 60% left, resets in 100h (ideal 61.5%) -> balanced, neither surplus nor donor.
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 60.0, five_hour_remaining_pct = 90.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'agy' AND account_id = 'default'",
            params![long_reset, now_s],
        ).unwrap();
        // Mark all peers healthy/idle and add one open candidate item so poke plan builds cleanly.
        for peer in ["agy", "claude", "codex"] {
            conn.execute(
                "UPDATE peers SET status = 'idle', desired_state = 'running', schedule_state = 'active', last_seen_at = ?2 WHERE id = ?1",
                params![peer, now_s],
            ).unwrap();
        }
        conn.execute(
            "INSERT INTO items (title, kind, status, priority, tier, owner_peer, created_at, updated_at) VALUES ('Urgent kernel task', 'perf', 'open', 'p1', 'standard', 'claude', ?1, ?1)",
            params![now_s],
        ).unwrap();

        let plan = build_scheduling_poke_plan_at(&ws, &conn, SchedulingPokeKind::PacingSurplus, now, None).unwrap();
        assert!(
            plan.surplus_peers.contains(&"codex".to_string()),
            "codex at 18% / 5h left must be SURPLUS: {:?}",
            plan.peers
        );
        assert!(
            !plan.donor_peers.contains(&"codex".to_string()),
            "codex must NOT be DONOR while SURPLUS"
        );
        assert!(
            plan.donor_peers.contains(&"claude".to_string()),
            "claude at 4% hard floor must be DONOR: {:?}",
            plan.peers
        );
        assert!(
            !plan.surplus_peers.contains(&"claude".to_string()),
            "DONOR peer can never also be SURPLUS"
        );
        assert_eq!(plan.selector_peer.as_deref(), Some("codex"));
        assert!(
            plan.body.contains("URGENT <12h reset"),
            "poke digest should flag expiring <12h quota: {}",
            plan.body
        );
    }

    #[test]
    fn burst_mode_dispatches_high_concurrency_directive_with_optional_goal_and_override() {
        let tmp = tempfile::tempdir().unwrap();
        let toml = r#"[project]
name = "test"
state_dir = "peerswarm.state"
master = "agy"

[peers.agy]
cli = "agy"
vendor = "google"
model = "gemini-4-neon-high"

[peers.claude]
cli = "claude"
vendor = "anthropic"
model = "opus"
"#;
        std::fs::write(tmp.path().join("peerswarm.toml"), toml).unwrap();
        let ws = Workspace::load_from_root(tmp.path().to_path_buf()).unwrap();
        std::fs::create_dir_all(&ws.work_dir).unwrap();
        let conn = crate::db::open_workspace_db(&ws).unwrap();

        let now = Utc::now();
        let now_s = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let reset = (now + chrono::Duration::hours(24)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        conn.execute(
            "UPDATE accounts SET weekly_remaining_pct = 4.0, five_hour_remaining_pct = 80.0, weekly_resets_at = ?1, last_checked_at = ?2 WHERE peer_id = 'claude' AND account_id = 'default'",
            params![reset, now_s],
        ).unwrap();
        conn.execute(
            "UPDATE peers SET status = 'idle', desired_state = 'running', schedule_state = 'active', last_seen_at = ?1 WHERE id = 'claude'",
            params![now_s],
        ).unwrap();
        conn.execute(
            "UPDATE peers SET status = 'dead', desired_state = 'stopped', schedule_state = 'active', last_seen_at = ?1 WHERE id = 'agy'",
            params![now_s],
        ).unwrap();

        // Refuses dead/stopped peer cleanly without mutating throttle_override.
        assert!(dispatch_burst_poke(&ws, &conn, "agy", Some("test"), true).is_err());
        assert!(!usage::is_throttle_override_enabled(&conn, "agy"));

        // Without goal: builds default burst directive raising WIP ceiling (+4 => 10).
        let no_goal = build_burst_poke_plan_at(&ws, &conn, "claude", None, now).unwrap();
        assert_eq!(no_goal.kind, SchedulingPokeKind::Burst);
        assert_eq!(no_goal.selector_peer.as_deref(), Some("claude"));
        assert!(no_goal.body.contains("wip=10"));
        assert!(!no_goal.body.contains("Operator Burst Goal"));

        // With goal + ignore_throttle: enables override and sends high-priority assign mail.
        let out = dispatch_burst_poke(
            &ws,
            &conn,
            "claude",
            Some("Burn remaining quota on #69 Hy4-flash audit and P1 bug queue"),
            true,
        )
        .unwrap();
        assert_eq!(out.peer_id, "claude");
        assert!(out.mail_id > 0);
        assert!(out.throttle_override);
        assert!(usage::is_throttle_override_enabled(&conn, "claude"));

        let (kind, priority, subject, body): (String, String, String, String) = conn
            .query_row(
                "SELECT kind, priority, subject, body FROM messages WHERE id = ?1",
                params![out.mail_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(kind, "assign");
        assert_eq!(priority, "high");
        assert!(subject.contains("Burst mode for claude"));
        assert!(body.contains("Operator Burst Goal (HIGHEST PRIORITY)"));
        assert!(body.contains("#69 Hy4-flash audit"));
        assert!(body.contains("throttle_override=ON"));
    }
}
