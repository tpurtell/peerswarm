use crate::config::Workspace;
use crate::db::log_event;
use crate::tmux;
use crate::usage;
use anyhow::{bail, Result};
use rusqlite::{params, Connection};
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
}
